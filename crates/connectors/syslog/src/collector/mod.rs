//! Syslog emitter transport.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The Syslog sender a client's transport configures, DNS-backed UDP, TCP and TLS
//!   connections opened within the client's `connect_timeout_ms`, frame writes bounded by its
//!   `timeout_ms`, RFC 6587 stream framing, and the payload limits each transport enforces.
//! - **Depends on.** The connector contract, this crate's shared client configuration,
//!   the node resolver, `error-stack`, Tokio, `rustls` and `tokio-rustls`.
//! - **Must not know.** Runtime batches, relays, branches, schedules, registry state, or another
//!   connector implementation.

#![cfg_attr(
    nervix_lint,
    nervix::input(plans, reason = "connector host supplies validated plans")
)]
#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::host_services(
        dns,
        tls_policy,
        reason = "the Syslog collector emitter dials through its node's resolver under the node's \
                  outward TLS policy"
    )
)]

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

use arch_into::ArchInto as _;
use async_trait::async_trait;
use error_stack::{Report, ResultExt as _};
use meticulous::OptionExt as _;
use nervix_connector::{
    ConfiguredDeadline, EmitterFinish, EmitterFinishResult, EmitterHost, EmitterLifecycle,
    EmitterOpenError, EmitterRecord, EmitterRecordId, EmitterStartResult, EmitterWriteError,
    EmitterWriteResult, PerRecordOutcome, RecordEmitter, RejectedEmitterMember,
};
use nervix_dns::{DnsResolver, LookupShare, OperationBudget};
use nervix_models::{
    ClientConfigEntry, SYSLOG_FRAME_LIMITS, SyslogCollectorClient, SyslogCollectorTransport,
    SyslogFraming,
};
use nervix_primitives::{
    net::{TcpStream, UdpSocket},
    time::{Instant, timeout},
};
use rustls_pki_types::ServerName;
use thiserror::Error;
use tokio::io::AsyncWriteExt;
use tokio_rustls::{TlsConnector, client::TlsStream};

use crate::config::{SyslogConfigError, tls_client_config};

const SYSLOG: &str = "syslog";

/// What one Syslog emitter sends through: the entries its client declares its transport with.
///
/// The node resolver every connection resolves the collector's host through, and the outward TLS
/// policy a TLS transport's handshakes take, reach the emitter through its host handle.
pub struct SyslogCollectorEmitterConfig {
    pub config: Vec<ClientConfigEntry>,
}

pub struct SyslogCollectorEmitter {
    sender: Option<SyslogSender>,
    client: SyslogCollectorClient,
    dns: DnsResolver,
    connect_timeout: ConfiguredDeadline,
    tls: Option<(TlsConnector, ServerName<'static>)>,
    /// The client's `timeout_ms`, which bounds writing and flushing each frame, where it sets one.
    write_timeout: Option<ConfiguredDeadline>,
}

enum SyslogSender {
    Udp(UdpSocket),
    Tcp {
        stream: TcpStream,
        framing: SyslogFraming,
    },
    Tls(Box<TlsStream<TcpStream>>),
}

#[derive(Debug, Error)]
enum SyslogPayloadError {
    #[error("encoded Syslog UDP payload is {size} bytes; maximum is {maximum}")]
    OversizedUdp { size: u64, maximum: u64 },
    #[error(
        "encoded Syslog payload is {size} bytes; RFC 6587 octet count permits at most {maximum}"
    )]
    OversizedOctetCount { size: u64, maximum: u64 },
    #[error(
        "encoded Syslog payload contains LF, which is not allowed with non-transparent framing"
    )]
    NonTransparentLf,
}

impl SyslogPayloadError {
    /// The rejection of `record`, whose payload `error` refuses before it is written: a frame
    /// larger than its transport carries is over the destination's limit, and an LF that
    /// non-transparent framing would read as the frame's end is a value the frame cannot hold.
    fn rejected(
        error: &Report<Self>,
        record: &EmitterRecord,
    ) -> RejectedEmitterMember<EmitterRecordId> {
        let message = format!("{error:#}");
        match error.current_context() {
            Self::OversizedUdp { .. } | Self::OversizedOctetCount { .. } => {
                record.over_destination_limit(message, None)
            }
            Self::NonTransparentLf => record.unrepresentable(message),
        }
    }
}

impl SyslogCollectorEmitter {
    async fn prepare(
        config: SyslogCollectorEmitterConfig,
        host: EmitterHost,
    ) -> EmitterStartResult<Self> {
        // A node without its resolver cannot open the emitter at all, so that is reported before
        // anything its configuration says.
        let dns = host
            .dns()
            .change_context(EmitterOpenError::Initialize { connector: SYSLOG })?;
        let tls_policy = host.tls_policy();
        let client = Self::client_config(&config.config)?;
        let connect_timeout = Self::connect_timeout(&config.config)?;
        let write_timeout = Self::write_timeout(&config.config)?;
        let tls = if client.transport == SyslogCollectorTransport::Tls {
            let server_name = client.target.host();
            let name = match ServerName::try_from(server_name.clone()) {
                Ok(name) => name,
                Err(error) => {
                    let description = format!(
                        "invalid Syslog client config key 'addr' TLS server name '{server_name}': \
                         {error}"
                    );
                    return Err(Report::new(error)
                        .change_context(EmitterOpenError::InvalidConfiguration {
                            connector: SYSLOG,
                        })
                        .attach_printable(description));
                }
            };
            Some((
                TlsConnector::from(
                    tls_client_config(&config.config, &tls_policy).map_err(Self::config_error)?,
                ),
                name,
            ))
        } else {
            None
        };
        Ok(Self {
            sender: None,
            client,
            dns,
            connect_timeout,
            tls,
            write_timeout,
        })
    }

    /// The deadline the client's `connect_timeout_ms` sets on opening the emitter's connection.
    fn connect_timeout(config: &[ClientConfigEntry]) -> EmitterStartResult<ConfiguredDeadline> {
        ConfiguredDeadline::connect(config)
            .change_context(EmitterOpenError::InvalidConfiguration { connector: SYSLOG })
    }

    /// The deadline the client's `timeout_ms` sets on writing and flushing each frame, where it
    /// sets one.
    fn write_timeout(
        config: &[ClientConfigEntry],
    ) -> EmitterStartResult<Option<ConfiguredDeadline>> {
        ConfiguredDeadline::timeout(config)
            .change_context(EmitterOpenError::InvalidConfiguration { connector: SYSLOG })
    }

    /// Why no connection was opened, with each address attempt's failure. When the attempts ran
    /// out of the client's `connect_timeout_ms`, the failure names it beneath the emitter's, and its
    /// message is attached last, so it leads the report the emitter shows.
    fn unconnected(
        budget: &OperationBudget,
        connect_timeout: ConfiguredDeadline,
        step: &'static str,
        failures: Vec<String>,
    ) -> Report<EmitterOpenError> {
        let initialize = EmitterOpenError::Initialize { connector: SYSLOG };
        let elapsed = if budget.remaining().is_zero() {
            Some(connect_timeout.elapsed(step))
        } else {
            None
        };
        let mut report = match elapsed {
            Some(elapsed) => Report::new(elapsed).change_context(initialize),
            None => Report::new(initialize),
        };
        for failure in failures {
            report = report.attach_printable(failure);
        }
        if let Some(elapsed) = elapsed {
            report = report.attach_printable(elapsed.to_string());
        }
        report
    }

    /// The Syslog transport a resolved client configuration declares.
    fn client_config(config: &[ClientConfigEntry]) -> EmitterStartResult<SyslogCollectorClient> {
        SyslogCollectorClient::read(config)
            .change_context(SyslogConfigError::Client)
            .map_err(Self::config_error)
    }

    async fn connect(
        client: &SyslogCollectorClient,
        tls: &Option<(TlsConnector, ServerName<'static>)>,
        connect_timeout: ConfiguredDeadline,
        dns: &DnsResolver,
    ) -> EmitterStartResult<SyslogSender> {
        let budget = OperationBudget::start(connect_timeout.bound(), LookupShare::Whole);
        let server_name = client.target.host();
        let addresses = {
            let mapping_input = dns
                .resolve(&server_name, client.target.port(), budget.lookup())
                .await;
            match mapping_input {
                Ok(mapped_value) => Ok(mapped_value),
                Err(error) => Err({
                    let reason = error.current_context().to_string();
                    error
                        .change_context(EmitterOpenError::Initialize { connector: SYSLOG })
                        .attach_printable(reason)
                }),
            }
        }?;
        match client.transport {
            SyslogCollectorTransport::Udp => {
                let mut failures = Vec::new();
                for attempt in budget.attempts(&addresses) {
                    nervix_primitives::task::consume_budget().await;
                    let local = SocketAddr::new(
                        match attempt.address.ip() {
                            IpAddr::V4(_) => IpAddr::V4(Ipv4Addr::UNSPECIFIED),
                            IpAddr::V6(_) => IpAddr::V6(Ipv6Addr::UNSPECIFIED),
                        },
                        0,
                    );
                    let connected = timeout(attempt.budget, async {
                        let socket = UdpSocket::bind(local).await?;
                        socket.connect(attempt.address).await?;
                        Ok::<UdpSocket, std::io::Error>(socket)
                    })
                    .await;
                    match connected {
                        Ok(Ok(socket)) => return Ok(SyslogSender::Udp(socket)),
                        Ok(Err(error)) => failures.push(format!("{}: {error}", attempt.address)),
                        Err(_) => failures.push(format!(
                            "{}: no UDP setup within {:?}",
                            attempt.address, attempt.budget
                        )),
                    }
                }
                Err(Self::unconnected(
                    &budget,
                    connect_timeout,
                    "setting up the Syslog UDP socket",
                    failures,
                ))
            }
            SyslogCollectorTransport::Tcp { framing } => {
                let mut failures = Vec::new();
                for attempt in budget.attempts(&addresses) {
                    nervix_primitives::task::consume_budget().await;
                    let stream = timeout(attempt.budget, TcpStream::connect(attempt.address)).await;
                    match stream {
                        Ok(Ok(stream)) => {
                            stream.set_nodelay(true).map_err(Self::start_error)?;
                            return Ok(SyslogSender::Tcp { stream, framing });
                        }
                        Ok(Err(error)) => failures.push(format!("{}: {error}", attempt.address)),
                        Err(_) => failures.push(format!(
                            "{}: no connection within {:?}",
                            attempt.address, attempt.budget
                        )),
                    }
                }
                Err(Self::unconnected(
                    &budget,
                    connect_timeout,
                    "connecting to the Syslog server",
                    failures,
                ))
            }
            SyslogCollectorTransport::Tls => {
                let (connector, verified_name) = tls
                    .as_ref()
                    .verified("TLS configuration is prepared during open");
                let mut failures = Vec::new();
                for attempt in budget.attempts(&addresses) {
                    nervix_primitives::task::consume_budget().await;
                    let connected = timeout(attempt.budget, async {
                        let stream = TcpStream::connect(attempt.address).await?;
                        stream.set_nodelay(true)?;
                        connector.connect(verified_name.clone(), stream).await
                    })
                    .await;
                    match connected {
                        Ok(Ok(stream)) => return Ok(SyslogSender::Tls(Box::new(stream))),
                        Ok(Err(error)) => failures.push(format!("{}: {error}", attempt.address)),
                        Err(_) => failures.push(format!(
                            "{}: no TLS connection within {:?}",
                            attempt.address, attempt.budget
                        )),
                    }
                }
                Err(Self::unconnected(
                    &budget,
                    connect_timeout,
                    "the TLS connection to the Syslog server",
                    failures,
                ))
            }
        }
    }

    /// Refuses a payload no frame of the client's transport carries, as the declared frame limits
    /// state them.
    fn validate_payload(&self, payload: &[u8]) -> error_stack::Result<(), SyslogPayloadError> {
        let size: u64 = payload.len().arch_into();
        match &self.client.transport {
            SyslogCollectorTransport::Udp => {
                let datagram_payload = SYSLOG_FRAME_LIMITS.datagram_payload();
                if size > datagram_payload {
                    return Err(Report::new(SyslogPayloadError::OversizedUdp {
                        size,
                        maximum: datagram_payload,
                    }));
                }
                Ok(())
            }
            SyslogCollectorTransport::Tcp {
                framing: SyslogFraming::NonTransparent,
            } => {
                if payload.contains(&SYSLOG_FRAME_LIMITS.non_transparent_trailer()) {
                    return Err(Report::new(SyslogPayloadError::NonTransparentLf));
                }
                Ok(())
            }
            SyslogCollectorTransport::Tcp {
                framing: SyslogFraming::OctetCounting,
            }
            | SyslogCollectorTransport::Tls => Self::validate_octet_count_size(size),
        }
    }

    fn validate_octet_count_size(size: u64) -> error_stack::Result<(), SyslogPayloadError> {
        let maximum = SYSLOG_FRAME_LIMITS.largest_octet_count();
        if size > maximum {
            return Err(Report::new(SyslogPayloadError::OversizedOctetCount {
                size,
                maximum,
            }));
        }
        Ok(())
    }

    /// Writes one frame, and fails the write once it has taken longer than the client's
    /// `timeout_ms`: a server that stops reading fills the connection's buffers and holds the
    /// write. The retained emitter replaces a failed connection before retrying, so the frame a timed-out
    /// write left partly written is never continued.
    async fn publish_payload(&mut self, payload: &[u8]) -> EmitterWriteResult<()> {
        let Some(mut sender) = self.sender.take() else {
            return Err(Report::new(EmitterWriteError::NotInitialized {
                connector: SYSLOG,
            }));
        };
        let write = Self::write_frame(&mut sender, payload);
        let written = match self.write_timeout {
            None => write.await,
            Some(deadline) => match timeout(deadline.bound(), write).await {
                Ok(written) => written,
                Err(_) => Err(Self::write_elapsed(deadline)),
            },
        };
        if written.is_ok() {
            self.sender = Some(sender);
        }
        written
    }

    /// The failure of a frame write that ran out of the client's `timeout_ms`, with the elapsed
    /// deadline beneath it. Its message is attached last, so it leads the report the emitter shows.
    fn write_elapsed(deadline: ConfiguredDeadline) -> Report<EmitterWriteError> {
        let elapsed = deadline.elapsed("writing a frame to the Syslog server");
        let message = elapsed.to_string();
        Report::new(elapsed)
            .change_context(EmitterWriteError::Publish { connector: SYSLOG })
            .attach_printable(message)
    }

    async fn write_frame(sender: &mut SyslogSender, payload: &[u8]) -> EmitterWriteResult<()> {
        match sender {
            SyslogSender::Udp(socket) => {
                let written = socket.send(payload).await.map_err(Self::publish_error)?;
                if written != payload.len() {
                    return Err(Self::publish_error(format!(
                        "Syslog UDP socket accepted {written} of {} bytes",
                        payload.len()
                    )));
                }
            }
            SyslogSender::Tcp { stream, framing } => {
                write_stream_frame(stream, *framing, payload).await?;
            }
            SyslogSender::Tls(stream) => {
                write_stream_frame(stream.as_mut(), SyslogFraming::OctetCounting, payload).await?;
            }
        }
        Ok(())
    }

    fn config_error(error: Report<crate::config::SyslogConfigError>) -> Report<EmitterOpenError> {
        // A configuration value that does not parse keeps its parser's error as the frame beneath
        // it, so the reason is the whole chain.
        let reason = format!("{error:#}");
        error
            .change_context(EmitterOpenError::InvalidConfiguration { connector: SYSLOG })
            .attach_printable(reason)
    }

    fn start_error(error: std::io::Error) -> Report<EmitterOpenError> {
        let description = error.to_string();
        Report::new(error)
            .change_context(EmitterOpenError::Initialize { connector: SYSLOG })
            .attach_printable(description)
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the generic external writer and driver error formatter own \
                                   their effects; local callbacks remain analyzed")
    )]
    fn publish_error(error: impl std::fmt::Display) -> Report<EmitterWriteError> {
        Report::new(EmitterWriteError::Publish { connector: SYSLOG })
            .attach_printable(error.to_string())
    }
}

impl SyslogCollectorEmitter {
    pub const KIND: nervix_models::EmitterEntityKind =
        nervix_models::EmitterEntityKind::Syslog(nervix_models::SyslogEmitterEntity::Collector);
}

#[async_trait]
impl EmitterLifecycle for SyslogCollectorEmitter {
    fn kind(&self) -> nervix_models::EmitterEntityKind {
        Self::KIND
    }

    fn needs_resume(&mut self) -> bool {
        self.sender.is_none()
    }

    fn resume(
        &mut self,
    ) -> nervix_connector::EmitterLifecycleStep<'_, nervix_connector::EmitterResume> {
        if !self.needs_resume() {
            return nervix_connector::EmitterLifecycleStep::ready(Ok(
                nervix_connector::EmitterResume::Ready,
            ));
        }
        nervix_connector::EmitterLifecycleStep::run(async move {
            if self.sender.is_none() {
                self.sender = Some(
                    Self::connect(&self.client, &self.tls, self.connect_timeout, &self.dns)
                        .await
                        .change_context(nervix_connector::EmitterLifecycleError::Resume {
                            connector: SYSLOG,
                        })?,
                );
            }
            Ok(nervix_connector::EmitterResume::Ready)
        })
    }

    fn close(&mut self) -> nervix_connector::EmitterLifecycleStep<'_, ()> {
        self.sender = None;
        nervix_connector::EmitterLifecycleStep::ready(Ok(()))
    }

    /// Each frame is written and flushed to the socket before the publish returns, so the
    /// sender holds nothing.
    async fn finish(&mut self, _deadline: Instant) -> EmitterFinishResult {
        Ok(EmitterFinish::NothingHeld)
    }
}

#[async_trait]
impl RecordEmitter for SyslogCollectorEmitter {
    async fn publish(&mut self, records: Vec<EmitterRecord>) -> PerRecordOutcome<EmitterRecordId> {
        let mut outcome = PerRecordOutcome::with_capacity(records.len());
        // A socket that accepted a frame has not delivered it, so a write failure leaves every
        // record of this write for retry, including records whose frames were already accepted
        // and may therefore be delivered twice.
        let mut staged_deliveries = Vec::with_capacity(records.len());
        for record in records {
            nervix_primitives::task::consume_budget().await;
            // The emitter refused the payload itself; a syslog collector answers no record, so no
            // record carries a code.
            if let Err(reason) = self.validate_payload(&record.payload) {
                outcome.reject(SyslogPayloadError::rejected(&reason, &record));
                continue;
            }
            match self.publish_payload(&record.payload).await {
                Ok(()) => staged_deliveries.push(record.id),
                Err(error) => {
                    outcome.fail(error);
                    return outcome;
                }
            }
        }
        for record in staged_deliveries {
            outcome.deliver(record);
        }
        outcome
    }
}

#[cfg_attr(
    nervix_lint,
    nervix::dispatch(
        reason = "the generic external writer and driver error formatter own their effects; local \
                  callbacks remain analyzed"
    )
)]
async fn write_stream_frame(
    stream: &mut (impl tokio::io::AsyncWrite + Unpin),
    framing: SyslogFraming,
    payload: &[u8],
) -> EmitterWriteResult<()> {
    match framing {
        SyslogFraming::OctetCounting => {
            let prefix = format!("{} ", payload.len());
            stream
                .write_all(prefix.as_bytes())
                .await
                .map_err(SyslogCollectorEmitter::publish_error)?;
            stream
                .write_all(payload)
                .await
                .map_err(SyslogCollectorEmitter::publish_error)?;
        }
        SyslogFraming::NonTransparent => {
            stream
                .write_all(payload)
                .await
                .map_err(SyslogCollectorEmitter::publish_error)?;
            stream
                .write_all(b"\n")
                .await
                .map_err(SyslogCollectorEmitter::publish_error)?;
        }
    }
    stream
        .flush()
        .await
        .map_err(SyslogCollectorEmitter::publish_error)
}

impl nervix_connector::EmitterConnector for SyslogCollectorEmitter {
    const KIND: nervix_models::EmitterEntityKind = Self::KIND;
    type Plan = SyslogCollectorEmitterConfig;
    async fn open(plan: Self::Plan, host: EmitterHost) -> EmitterStartResult<Self> {
        Self::prepare(plan, host).await
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::{net::Ipv6Addr, time::Duration};

    use error_stack::{AttachmentKind, FrameKind};
    use meticulous::ResultExt as _;
    use nervix_connector::DeadlineElapsed;
    use nervix_dns::{DnsConfiguration, NameServers};
    use nervix_models::{ClientConfigSchemaError, DeadlineKey};
    use nervix_test_environment::dns_authority::{DnsAnswer, DnsAuthority};
    use tempfile::TempDir;
    use tokio::io::AsyncReadExt as _;

    use super::*;

    #[test]
    fn startup_keeps_the_typed_syslog_configuration_failure() {
        let report = SyslogCollectorEmitter::client_config(&[])
            .err()
            .assured("a client needs a protocol");
        assert!(report.contains::<SyslogConfigError>());
        assert_eq!(
            report.downcast_ref::<ClientConfigSchemaError>(),
            Some(&ClientConfigSchemaError::MissingRequired { key: "addr" })
        );
        assert_eq!(
            report.current_context(),
            &EmitterOpenError::InvalidConfiguration { connector: SYSLOG }
        );
    }

    #[test]
    fn startup_describes_a_value_that_does_not_parse_with_its_parser_error() {
        let entries = [("protocol", "tcp"), ("addr", "127.0.0.1:port")]
            .into_iter()
            .map(|(key, value)| ClientConfigEntry {
                key: key.to_string(),
                value: value.to_string(),
            })
            .collect::<Vec<_>>();
        let report = SyslogCollectorEmitter::client_config(&entries)
            .err()
            .assured("an address must name a port");

        let mut descriptions = Vec::new();
        for frame in report.frames() {
            if let FrameKind::Attachment(AttachmentKind::Printable(attachment)) = frame.kind() {
                descriptions.push(attachment.to_string());
            }
        }
        assert_eq!(
            descriptions,
            [
                "invalid Syslog client configuration: invalid client config key 'addr': expected \
                 host:port: the address does not parse: invalid port number"
            ]
        );
    }

    async fn sender_fixture(
        sender: SyslogSender,
        write_timeout: Option<ConfiguredDeadline>,
    ) -> SyslogCollectorEmitter {
        let (address, transport) = match &sender {
            SyslogSender::Udp(socket) => (socket.peer_addr(), SyslogCollectorTransport::Udp),
            SyslogSender::Tcp { stream, framing } => (
                stream.peer_addr(),
                SyslogCollectorTransport::Tcp { framing: *framing },
            ),
            SyslogSender::Tls(stream) => (
                stream.get_ref().0.peer_addr(),
                SyslogCollectorTransport::Tls,
            ),
        };
        let address = address.assured("the test sender is connected");
        let mut client = endpoint_config("udp", &address.to_string());
        client.transport = transport;
        SyslogCollectorEmitter {
            sender: Some(sender),
            client,
            dns: DnsResolver::load(
                DnsConfiguration::system(),
                nervix_dns::DnsSettings::default(),
            )
            .await
            .assured("the host resolver loads"),
            connect_timeout: default_connect_timeout(),
            tls: None,
            write_timeout,
        }
    }

    async fn udp_connector() -> SyslogCollectorEmitter {
        let receiver = UdpSocket::bind("127.0.0.1:0")
            .await
            .expect("test UDP receiver must bind");
        let sender = UdpSocket::bind("127.0.0.1:0")
            .await
            .expect("test UDP sender must bind");
        sender
            .connect(
                receiver
                    .local_addr()
                    .expect("receiver must have an address"),
            )
            .await
            .expect("test UDP sender must connect");
        sender_fixture(SyslogSender::Udp(sender), None).await
    }

    /// An emitter connected to a listener nothing reads, holding `framing` on its stream.
    async fn tcp_connector(
        framing: SyslogFraming,
    ) -> (SyslogCollectorEmitter, nervix_primitives::net::TcpListener) {
        let listener = nervix_primitives::net::TcpListener::bind("127.0.0.1:0")
            .await
            .assured("a loopback TCP port is available");
        let address = listener.local_addr().assured("the listener is bound");
        let stream = TcpStream::connect(address)
            .await
            .assured("the listener accepts connections");
        let connector = sender_fixture(SyslogSender::Tcp { stream, framing }, None).await;
        (connector, listener)
    }

    struct DnsFixture {
        authority: DnsAuthority,
        resolver: DnsResolver,
        _files: TempDir,
    }

    impl DnsFixture {
        async fn start(hosts: &str) -> Self {
            let authority = DnsAuthority::start_on_loopback()
                .await
                .assured("a loopback UDP port is available");
            let files = tempfile::tempdir().assured("a temporary directory can be created");
            let resolver_configuration = files.path().join("resolv.conf");
            let hosts_file = files.path().join("hosts");
            std::fs::write(
                &resolver_configuration,
                "search --\noptions ndots:1 timeout:1 attempts:1\n",
            )
            .assured("the fixture resolver configuration can be written");
            std::fs::write(&hosts_file, hosts).assured("the fixture hosts file can be written");
            let resolver = DnsResolver::load(
                DnsConfiguration {
                    resolver_configuration,
                    hosts_file,
                    name_servers: NameServers::Explicit(vec![authority.address()]),
                },
                nervix_dns::DnsSettings::default(),
            )
            .await
            .assured("the fixture resolver configuration is valid");
            Self {
                authority,
                resolver,
                _files: files,
            }
        }
    }

    /// The deadline an emitter's client that leaves `connect_timeout_ms` out connects within.
    fn default_connect_timeout() -> ConfiguredDeadline {
        ConfiguredDeadline::connect(&[]).assured("a client without the key takes the default")
    }

    fn endpoint_config(protocol: &str, addr: &str) -> SyslogCollectorClient {
        SyslogCollectorClient::read(&[
            ClientConfigEntry {
                key: "protocol".to_string(),
                value: protocol.to_string(),
            },
            ClientConfigEntry {
                key: "addr".to_string(),
                value: addr.to_string(),
            },
        ])
        .assured("the test endpoint is a valid Syslog client")
    }

    #[nervix_primitives::test]
    async fn tcp_tries_dns_answers_in_order_and_writes_to_the_reachable_address() {
        let fixture = DnsFixture::start("").await;
        let listener = nervix_primitives::net::TcpListener::bind("127.0.7.2:0")
            .await
            .assured("a loopback TCP port is available");
        let port = listener
            .local_addr()
            .assured("a bound listener has a local address")
            .port();
        fixture.authority.set(
            "syslog.nervix.test",
            DnsAnswer::Addresses {
                addresses: vec![
                    "127.0.7.1".parse().assured("literal IPv4 address"),
                    "127.0.7.2".parse().assured("literal IPv4 address"),
                ],
                ttl: Duration::from_secs(1),
            },
        );
        let config = endpoint_config("tcp", &format!("syslog.nervix.test:{port}"));
        let SyslogSender::Tcp {
            stream: mut sender, ..
        } = SyslogCollectorEmitter::connect(
            &config,
            &None,
            default_connect_timeout(),
            &fixture.resolver,
        )
        .await
        .assured("the second DNS answer has a listener")
        else {
            panic!("the TCP configuration must open a TCP stream");
        };
        write_stream_frame(&mut sender, SyslogFraming::OctetCounting, b"hello")
            .await
            .assured("the connected Syslog stream accepts the frame");
        let (mut received, _) = listener
            .accept()
            .await
            .assured("the second address was dialled");
        let mut frame = [0_u8; 7];
        received
            .read_exact(&mut frame)
            .await
            .assured("the entire Syslog frame arrives");
        assert_eq!(&frame, b"5 hello");
    }

    #[nervix_primitives::test]
    async fn udp_literal_ipv6_uses_an_ipv6_socket() {
        let fixture = DnsFixture::start("").await;
        let receiver = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0))
            .await
            .assured("the IPv6 loopback address is available");
        let address = receiver.local_addr().assured("the UDP receiver is bound");
        let config = endpoint_config("udp", &address.to_string());
        let SyslogSender::Udp(sender) = SyslogCollectorEmitter::connect(
            &config,
            &None,
            default_connect_timeout(),
            &fixture.resolver,
        )
        .await
        .assured("the literal IPv6 address can be connected") else {
            panic!("the UDP configuration must open a UDP socket");
        };
        assert!(
            sender
                .local_addr()
                .assured("the UDP sender is bound")
                .is_ipv6()
        );
        sender
            .send(b"ipv6")
            .await
            .assured("the UDP payload can be sent");
        let mut payload = [0_u8; 4];
        let count = receiver
            .recv(&mut payload)
            .await
            .assured("the receiver gets the payload");
        assert_eq!(count, payload.len());
        assert_eq!(&payload, b"ipv6");
    }

    #[nervix_primitives::test]
    async fn tcp_uses_the_hosts_file_before_dns() {
        let fixture = DnsFixture::start("127.0.7.2 listed.nervix.test\n").await;
        let listener = nervix_primitives::net::TcpListener::bind("127.0.7.2:0")
            .await
            .assured("a loopback TCP port is available");
        let port = listener
            .local_addr()
            .assured("the listener is bound")
            .port();
        let config = endpoint_config("tcp", &format!("listed.nervix.test:{port}"));
        let sender = SyslogCollectorEmitter::connect(
            &config,
            &None,
            default_connect_timeout(),
            &fixture.resolver,
        )
        .await
        .assured("the hosts-file address has a listener");
        assert!(matches!(sender, SyslogSender::Tcp { .. }));
        listener
            .accept()
            .await
            .assured("the hosts-file address was dialled");
        assert_eq!(fixture.authority.questions_for("listed.nervix.test"), 0);
    }

    /// A node without its resolver cannot open the emitter, and says so before anything the
    /// emitter's configuration says: these entries declare no transport at all.
    #[nervix_primitives::test]
    async fn an_emitter_on_a_node_without_its_resolver_fails_to_open_and_names_the_resolver() {
        let opened = <SyslogCollectorEmitter as nervix_connector::EmitterConnector>::open(
            SyslogCollectorEmitterConfig { config: Vec::new() },
            nervix_connector_fake::FakeEmitterHost::default().host(),
        )
        .await;
        let error = match opened {
            Ok(_) => panic!("an emitter that dials by name needs its node's resolver"),
            Err(error) => error,
        };

        // The failure is the node's, not the configuration's, so the host opens the emitter again.
        assert_eq!(
            *error.current_context(),
            EmitterOpenError::Initialize { connector: SYSLOG }
        );
        assert_eq!(
            error.downcast_ref::<nervix_connector::HostServiceError>(),
            Some(&nervix_connector::HostServiceError::DnsNotInstalled)
        );
    }

    #[nervix_primitives::test]
    async fn an_emitter_dials_through_the_resolver_of_the_handle_it_is_opened_with() {
        // Only the fixture's resolver knows this name, so a connection proves whose resolver the
        // emitter kept.
        let fixture = DnsFixture::start("127.0.7.2 handle.nervix.test\n").await;
        let listener = nervix_primitives::net::TcpListener::bind("127.0.7.2:0")
            .await
            .assured("a loopback TCP port is available");
        let port = listener
            .local_addr()
            .assured("the listener is bound")
            .port();
        let config = vec![
            ClientConfigEntry {
                key: "protocol".to_string(),
                value: "tcp".to_string(),
            },
            ClientConfigEntry {
                key: "addr".to_string(),
                value: format!("handle.nervix.test:{port}"),
            },
        ];
        let mut emitter = <SyslogCollectorEmitter as nervix_connector::EmitterConnector>::open(
            SyslogCollectorEmitterConfig { config },
            nervix_connector_fake::FakeEmitterHost::default()
                .with_dns(fixture.resolver.clone())
                .host(),
        )
        .await
        .assured("the node provides the resolver the emitter dials through");

        emitter
            .resume()
            .await
            .assured("the name the handle's resolver lists has a listener");

        listener
            .accept()
            .await
            .assured("the address the handle's resolver listed was dialled");
        assert!(!emitter.needs_resume());
    }

    #[nervix_primitives::test]
    async fn missing_name_is_an_initialization_failure_with_the_dns_cause() {
        let fixture = DnsFixture::start("").await;
        fixture.authority.set(
            "missing.nervix.test",
            DnsAnswer::NameNotFound {
                negative_ttl: Duration::from_secs(1),
            },
        );
        let config = endpoint_config("tcp", "missing.nervix.test:6514");
        let failure = SyslogCollectorEmitter::connect(
            &config,
            &None,
            default_connect_timeout(),
            &fixture.resolver,
        )
        .await
        .err()
        .assured("the fixture name has no address");
        assert!(matches!(
            failure.current_context(),
            EmitterOpenError::Initialize { connector: SYSLOG }
        ));
        assert!(format!("{failure:?}").contains("the name does not exist"));
    }

    #[nervix_primitives::test]
    async fn a_tls_server_that_never_answers_is_reported_within_connect_timeout() {
        let fixture = DnsFixture::start("").await;
        let listener = nervix_primitives::net::TcpListener::bind("127.0.0.1:0")
            .await
            .assured("a loopback TCP port is available");
        let address = listener.local_addr().assured("the listener is bound");
        // Accepts the connection and never answers the TLS client hello.
        let silent = nervix_primitives::task::spawn(async move {
            let (held, _) = listener.accept().await.assured("the listener accepts it");
            std::future::pending::<()>().await;
            drop(held);
        });
        let entries = [
            ClientConfigEntry {
                key: "protocol".to_string(),
                value: "tls".to_string(),
            },
            ClientConfigEntry {
                key: "addr".to_string(),
                value: address.to_string(),
            },
            ClientConfigEntry {
                key: "connect_timeout_ms".to_string(),
                value: "200".to_string(),
            },
        ];
        let config =
            SyslogCollectorClient::read(&entries).assured("the test endpoint is a valid client");
        let connect_timeout =
            SyslogCollectorEmitter::connect_timeout(&entries).assured("200 ms is a valid deadline");
        let tls = Some((
            TlsConnector::from(
                tls_client_config(&entries, &Default::default()).assured("fixture TLS prepares"),
            ),
            ServerName::try_from(config.target.host()).assured("fixture server name is valid"),
        ));
        let failure = nervix_primitives::time::timeout(
            Duration::from_secs(10),
            SyslogCollectorEmitter::connect(&config, &tls, connect_timeout, &fixture.resolver),
        )
        .await
        .assured("connect_timeout_ms bounds the connection")
        .err()
        .assured("a server that never answers cannot be connected");
        assert!(matches!(
            failure.current_context(),
            EmitterOpenError::Initialize { connector: SYSLOG }
        ));
        let elapsed = failure
            .frames()
            .find_map(|frame| frame.downcast_ref::<DeadlineElapsed>())
            .assured("the elapsed deadline stays beneath the start failure");
        assert_eq!(elapsed.key, DeadlineKey::ConnectTimeout);
        assert_eq!(elapsed.bound, Duration::from_millis(200));
        assert!(format!("{failure:#}").contains("within connect_timeout_ms 200ms"));
        // The emitter shows the last message an emitter attached, and the deadline leads.
        let leading = failure
            .frames()
            .find_map(|frame| frame.downcast_ref::<String>())
            .assured("the start failure carries a message");
        assert_eq!(
            leading,
            "the TLS connection to the Syslog server did not finish within connect_timeout_ms \
             200ms"
        );
        silent.abort();
    }

    /// Opens a collector for `config` as its host does, on a node with a resolver.
    async fn opened(config: Vec<ClientConfigEntry>) -> EmitterStartResult<SyslogCollectorEmitter> {
        let fixture = DnsFixture::start("").await;
        let host = nervix_connector_fake::FakeEmitterHost::default()
            .with_dns(fixture.resolver.clone())
            .host();
        <SyslogCollectorEmitter as nervix_connector::EmitterConnector>::open(
            SyslogCollectorEmitterConfig { config },
            host,
        )
        .await
    }

    #[nervix_primitives::test]
    async fn an_invalid_deadline_fails_the_open() {
        for key in ["connect_timeout_ms", "timeout_ms"] {
            for value in ["0", "1s", ""] {
                let entries = [
                    ClientConfigEntry {
                        key: "protocol".to_string(),
                        value: "tcp".to_string(),
                    },
                    ClientConfigEntry {
                        key: "addr".to_string(),
                        value: "127.0.0.1:6514".to_string(),
                    },
                    ClientConfigEntry {
                        key: key.to_string(),
                        value: value.to_string(),
                    },
                ];
                let failure = opened(entries.to_vec())
                    .await
                    .err()
                    .assured("an invalid deadline fails the open");
                assert!(
                    matches!(
                        failure.current_context(),
                        EmitterOpenError::InvalidConfiguration { connector: SYSLOG }
                    ),
                    "{key} {value:?}: {failure:?}"
                );
            }
        }
    }

    /// A TLS collector's client that trusts the authority in `authority`.
    fn tls_collector(authority: &str) -> Vec<ClientConfigEntry> {
        [
            ("protocol", "tls"),
            ("addr", "127.0.0.1:6514"),
            ("tls_ca_file", authority),
        ]
        .into_iter()
        .map(|(key, value)| ClientConfigEntry {
            key: key.to_string(),
            value: value.to_string(),
        })
        .collect()
    }

    /// Opening prepares the TLS material and dials nothing, so an unusable file is the open's
    /// failure and a usable one leaves a collector that still has to resume.
    #[nervix_primitives::test]
    async fn opening_a_tls_collector_loads_the_trust_root_it_names() {
        let identity = rcgen::generate_simple_self_signed(vec!["localhost".to_string()])
            .assured("a self-signed identity for a fixed name can be generated");
        let root = TempDir::new().assured("a temporary directory opens");
        let authority = root.path().join("authority.pem");
        std::fs::write(&authority, identity.cert.pem()).assured("the authority is writable");
        let mut collector = opened(tls_collector(&authority.to_string_lossy()))
            .await
            .assured("a readable trust root opens");
        assert!(collector.needs_resume());
        let failure = opened(tls_collector("/definitely/missing.pem"))
            .await
            .err()
            .assured("an unreadable trust root fails the open");
        assert_eq!(
            failure.current_context(),
            &EmitterOpenError::InvalidConfiguration { connector: SYSLOG }
        );
    }

    #[nervix_primitives::test(start_paused = true)]
    async fn a_server_that_stops_reading_fails_the_frame_write_at_timeout_ms() {
        let server = nervix_primitives::net::TcpSocket::new_v4()
            .assured("an IPv4 TCP socket can be created");
        server
            .set_recv_buffer_size(4_096)
            .assured("a TCP socket takes a receive buffer size");
        server
            .bind("127.0.0.1:0".parse().assured("literal socket address"))
            .assured("a loopback TCP port is available");
        let server = server.listen(1).assured("a bound socket listens");
        let address = server.local_addr().assured("the listener is bound");
        let client = nervix_primitives::net::TcpSocket::new_v4()
            .assured("an IPv4 TCP socket can be created");
        client
            .set_send_buffer_size(4_096)
            .assured("a TCP socket takes a send buffer size");
        let stream = client
            .connect(address)
            .await
            .assured("the listener accepts connections");
        // The server accepts the connection and never reads from it.
        let (_unread, _) = server.accept().await.assured("the connection arrives");
        let write_timeout = ConfiguredDeadline::timeout(&[ClientConfigEntry {
            key: "timeout_ms".to_string(),
            value: "2000".to_string(),
        }])
        .assured("two seconds is a valid deadline")
        .assured("the entry sets timeout_ms");
        let mut connector = sender_fixture(
            SyslogSender::Tcp {
                stream,
                framing: SyslogFraming::OctetCounting,
            },
            Some(write_timeout),
        )
        .await;
        let started = Instant::now();

        let failure = connector
            .publish_payload(&vec![b'x'; 4 * 1024 * 1024])
            .await
            .err()
            .assured("a server that reads nothing never takes the whole frame");

        assert_eq!(started.elapsed(), Duration::from_secs(2));
        assert!(matches!(
            failure.current_context(),
            EmitterWriteError::Publish { connector: SYSLOG }
        ));
        let elapsed = failure
            .frames()
            .find_map(|frame| frame.downcast_ref::<DeadlineElapsed>())
            .assured("the elapsed deadline stays beneath the publish failure");
        assert_eq!(elapsed.key, DeadlineKey::Timeout);
        assert_eq!(elapsed.bound, Duration::from_secs(2));
        // The emitter shows the last message an emitter attached, and the deadline leads.
        let leading = failure
            .frames()
            .find_map(|frame| frame.downcast_ref::<String>())
            .assured("the publish failure carries a message");
        assert_eq!(
            leading,
            "writing a frame to the Syslog server did not finish within timeout_ms 2s"
        );
    }

    #[nervix_primitives::test(start_paused = true)]
    async fn a_client_without_timeout_ms_waits_for_its_server_to_read() {
        let listener = nervix_primitives::net::TcpListener::bind("127.0.0.1:0")
            .await
            .assured("a loopback TCP port is available");
        let address = listener.local_addr().assured("the listener is bound");
        let stream = TcpStream::connect(address)
            .await
            .assured("the listener accepts connections");
        let (mut server, _) = listener.accept().await.assured("the connection arrives");
        let mut connector = sender_fixture(
            SyslogSender::Tcp {
                stream,
                framing: SyslogFraming::OctetCounting,
            },
            None,
        )
        .await;
        let frame = vec![b'x'; 4 * 1024 * 1024];
        let reader = nervix_primitives::task::spawn(async move {
            // The server reads nothing for an hour, then all of the frame.
            nervix_primitives::time::sleep(Duration::from_secs(3_600)).await;
            let mut received = Vec::new();
            server
                .read_to_end(&mut received)
                .await
                .assured("the server reads the frame");
            received.len()
        });

        connector
            .publish_payload(&frame)
            .await
            .assured("a write without a deadline waits for the server");
        drop(connector);

        let prefix = format!("{} ", frame.len());
        assert_eq!(
            reader.await.assured("the server task does not panic"),
            prefix.len() + frame.len()
        );
    }

    #[nervix_primitives::test]
    async fn a_frame_written_within_timeout_ms_reaches_its_server() {
        let listener = nervix_primitives::net::TcpListener::bind("127.0.0.1:0")
            .await
            .assured("a loopback TCP port is available");
        let address = listener.local_addr().assured("the listener is bound");
        let stream = TcpStream::connect(address)
            .await
            .assured("the listener accepts connections");
        let (mut server, _) = listener.accept().await.assured("the connection arrives");
        let write_timeout = ConfiguredDeadline::timeout(&[ClientConfigEntry {
            key: "timeout_ms".to_string(),
            value: "30000".to_string(),
        }])
        .assured("thirty seconds is a valid deadline")
        .assured("the entry sets timeout_ms");
        let mut connector = sender_fixture(
            SyslogSender::Tcp {
                stream,
                framing: SyslogFraming::OctetCounting,
            },
            Some(write_timeout),
        )
        .await;
        let payload = b"<13>1 - - - - - - within the deadline";

        connector
            .publish_payload(payload)
            .await
            .assured("a server that reads takes the frame within the deadline");
        drop(connector);

        let mut received = Vec::new();
        server
            .read_to_end(&mut received)
            .await
            .assured("the server reads the frame");
        let mut expected = format!("{} ", payload.len()).into_bytes();
        expected.extend_from_slice(payload);
        assert_eq!(received, expected);
    }

    #[nervix_primitives::test]
    async fn stream_writer_emits_both_rfc6587_framings() {
        for (framing, expected) in [
            (SyslogFraming::OctetCounting, b"5 hello".as_slice()),
            (SyslogFraming::NonTransparent, b"hello\n".as_slice()),
        ] {
            let (mut writer, mut reader) = tokio::io::duplex(64);
            write_stream_frame(&mut writer, framing, b"hello")
                .await
                .expect("Syslog stream frame must write");
            drop(writer);
            let mut actual = Vec::new();
            reader
                .read_to_end(&mut actual)
                .await
                .expect("Syslog stream frame must be readable");
            assert_eq!(actual, expected);
        }
    }

    #[nervix_primitives::test]
    async fn emitter_rejects_udp_oversize_and_non_transparent_lf() {
        let udp = udp_connector().await;
        let datagram_payload = usize::try_from(SYSLOG_FRAME_LIMITS.datagram_payload())
            .assured("a datagram payload fits a 64-bit usize");
        let oversized = vec![
            0_u8;
            datagram_payload
                .checked_add(1)
                .assured("a datagram payload is far below usize::MAX")
        ];
        let maximum = vec![0_u8; datagram_payload];
        assert!(udp.validate_payload(&oversized).is_err());
        assert!(udp.validate_payload(&maximum).is_ok());

        let (tcp, _listener) = tcp_connector(SyslogFraming::NonTransparent).await;
        assert!(tcp.validate_payload(b"line one\nline two").is_err());
        assert!(tcp.validate_payload(b"one line").is_ok());
    }

    /// A frame larger than its transport carries is over the destination's limit; an LF that
    /// non-transparent framing would end the frame at is a value the frame cannot hold. Neither
    /// reached a collector, so neither carries a code.
    #[nervix_primitives::test]
    async fn an_oversized_frame_is_over_the_destination_limit_and_an_lf_is_unrepresentable() {
        let udp = udp_connector().await;
        let datagram_payload = usize::try_from(SYSLOG_FRAME_LIMITS.datagram_payload())
            .assured("a datagram payload fits a 64-bit usize");
        let oversized = EmitterRecord::new(
            EmitterRecordId::new(0),
            None,
            vec![
                0_u8;
                datagram_payload
                    .checked_add(1)
                    .assured("a datagram payload is far below usize::MAX")
            ],
            Vec::new(),
            nervix_models::Timestamp::from_unix_nanos(0),
        );
        let refusal = udp
            .validate_payload(&oversized.payload)
            .err()
            .assured("a payload above the datagram limit is refused");
        let rejected = SyslogPayloadError::rejected(&refusal, &oversized);
        assert_eq!(
            rejected.error.class,
            nervix_models::RejectedErrorClass::DestinationLimit
        );
        assert_eq!(
            rejected.error.operation,
            nervix_models::MessageErrorOperation::Publish
        );
        assert_eq!(rejected.error.external_code, None);
        assert_eq!(
            rejected.error.message,
            format!(
                "encoded Syslog UDP payload is {} bytes; maximum is {datagram_payload}",
                oversized.payload.len()
            )
        );

        let (tcp, _listener) = tcp_connector(SyslogFraming::NonTransparent).await;
        let framed = EmitterRecord::new(
            EmitterRecordId::new(1),
            None,
            b"line one\nline two".to_vec(),
            Vec::new(),
            nervix_models::Timestamp::from_unix_nanos(0),
        );
        let refusal = tcp
            .validate_payload(&framed.payload)
            .err()
            .assured("an LF is refused under non-transparent framing");
        let rejected = SyslogPayloadError::rejected(&refusal, &framed);
        assert_eq!(
            rejected.error.class,
            nervix_models::RejectedErrorClass::Validation
        );
        assert_eq!(rejected.error.external_code, None);
    }

    #[nervix_primitives::test]
    async fn octet_counting_carries_a_payload_that_contains_lf() {
        let (tcp, _listener) = tcp_connector(SyslogFraming::OctetCounting).await;
        assert!(tcp.validate_payload(b"line one\nline two").is_ok());
    }

    #[test]
    fn octet_count_prefix_has_at_most_ten_digits() {
        assert!(SyslogCollectorEmitter::validate_octet_count_size(9_999_999_999).is_ok());
        assert!(SyslogCollectorEmitter::validate_octet_count_size(10_000_000_000).is_err());
    }
}
