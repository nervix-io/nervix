//! Syslog emitter transport.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Reading a collector's configuration at `open` and setting up its UDP, TCP or TLS
//!   sender at `resume` within `connect_timeout_ms`. It owns RFC 6587 framing, the payload bounds,
//!   writes bounded by `timeout_ms`, and the frames a broken stream leaves lost in flight.
//! - **Depends on.** The emitter contract and its DNS and TLS host services, typed vocabulary
//!   configuration, this crate's TLS configuration, `nervix-dns`, `nervix-primitives`, `bytes`,
//!   `tokio` I/O traits, `rustls-pki-types`, `tokio-rustls`, `arch-into`, `async-trait`,
//!   `error-stack`, `meticulous` and `thiserror`.
//! - **Must not know.** Host retry policy, runtime batches, relays, branches, schedules, registry
//!   state, or another connector implementation.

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

use std::{
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    time::Duration,
};

use arch_into::ArchInto as _;
use async_trait::async_trait;
use bytes::Buf as _;
use error_stack::{Context, Report, ResultExt as _};
use meticulous::OptionExt as _;
use nervix_connector::{
    ClientConfigReader, ConfiguredDeadline, ConnectorDeclarations, ConnectorDefinedNames,
    EmitterFinish, EmitterFinishResult, EmitterHost, EmitterLifecycle, EmitterOpenError,
    EmitterRecord, EmitterRecordId, EmitterStartResult, EmitterWriteError, EmitterWriteResult,
    PerRecordOutcome, RecordEmitter, RejectedEmitterMember,
};
use nervix_connector_syslog_declarations as syslog_decl;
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
    #[cfg(not(feature = "turmoil"))]
    Udp(UdpSocket),
    #[cfg(feature = "turmoil")]
    Udp {
        socket: UdpSocket,
        peer: SocketAddr,
    },
    Tcp {
        stream: TcpStream,
        framing: SyslogFraming,
    },
    Tls(Box<TlsStream<TcpStream>>),
}

/// Why one frame write failed, and what the failure leaves in doubt.
#[derive(Debug)]
struct FrameWriteFailure {
    error: Report<EmitterWriteError>,
    transfer: FrameTransfer,
}

/// How a failed frame relates to the frames written before it in the same write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FrameTransfer {
    /// The frame went to no connection, or as a UDP datagram of its own: its failure breaks no
    /// transfer of earlier frames, and none of it was sent.
    Separate,
    /// The frame was written on a TCP or TLS connection that broke. Every frame the write put on
    /// that connection before it may or may not have reached the server, and so may this one once
    /// the socket accepted any byte of it.
    Stream { partly_written: bool },
}

/// Why one address of the collector's server took no connection.
///
/// The failure names its address, because a host can resolve to several and each fails for a
/// reason of its own.
#[derive(Debug, Error)]
enum AddressAttemptFailure {
    /// The address refused the connection, or the connection broke while it opened. A TLS
    /// handshake that failed is one of these: its I/O error holds the error of rustls.
    #[error("{address}: {failure}")]
    Failed {
        address: SocketAddr,
        failure: std::io::Error,
    },
    /// The address opened no connection, a TLS client's handshake included, within its share of the
    /// client's `connect_timeout_ms`.
    #[error("{address}: no connection within {share:?}")]
    Silent {
        address: SocketAddr,
        share: Duration,
    },
}

/// The step a frame's write failed at. The error the socket answered the step with stays beneath
/// it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
enum SyslogWriteError {
    #[error("failed to send the datagram")]
    Send,
    /// A server reads a datagram as one whole frame, so one the socket took in part carries another
    /// frame than the record's.
    #[error("the UDP socket accepted {accepted} of {size} bytes")]
    ShortDatagram { accepted: usize, size: usize },
    #[error("failed to write the frame")]
    Write,
    #[error("failed to flush the frame")]
    Flush,
}

/// One frame a stream connection carries: the RFC 6587 framing the client's `framing` wraps the
/// payload in, around the payload, exactly as the server reads it back.
struct StreamFrame<'a> {
    /// The octet count and space that lead an octet-counted frame, empty otherwise.
    prefix: String,
    payload: &'a [u8],
    /// The newline that ends a non-transparently framed frame, empty otherwise.
    trailer: &'static [u8],
}

impl<'a> StreamFrame<'a> {
    fn new(framing: SyslogFraming, payload: &'a [u8]) -> Self {
        match framing {
            SyslogFraming::OctetCounting => Self {
                prefix: format!("{} ", payload.len()),
                payload,
                trailer: b"",
            },
            SyslogFraming::NonTransparent => Self {
                prefix: String::new(),
                payload,
                trailer: b"\n",
            },
        }
    }

    /// The frame's bytes in the order the connection carries them, which a write advances past
    /// every byte the socket accepts.
    fn bytes(&self) -> impl bytes::Buf + '_ {
        self.prefix
            .as_bytes()
            .chain(self.payload)
            .chain(self.trailer)
    }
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
        let dns = host.dns().change_context(EmitterOpenError::Initialize {
            connector: Self::connector_name(),
        })?;
        let tls_policy = host.tls_policy();
        let reader =
            ClientConfigReader::for_connector::<syslog_decl::SyslogDeclarations>(&config.config);
        let client = Self::client_config(&config.config)?;
        let connect_timeout = Self::connect_timeout(reader)?;
        let write_timeout = Self::write_timeout(reader)?;
        let tls = if client.transport == SyslogCollectorTransport::Tls {
            let host = client.target.host();
            let name = ServerName::try_from(host.clone())
                .change_context_lazy(|| SyslogConfigError::ServerName { name: host })
                .map_err(Self::config_error)?;
            let tls_client = tls_client_config(reader, &tls_policy).map_err(Self::config_error)?;
            Some((TlsConnector::from(tls_client), name))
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
    fn connect_timeout(reader: ClientConfigReader<'_>) -> EmitterStartResult<ConfiguredDeadline> {
        ConfiguredDeadline::connect(reader).change_context(EmitterOpenError::InvalidConfiguration {
            connector: Self::connector_name(),
        })
    }

    /// The deadline the client's `timeout_ms` sets on writing and flushing each frame, where it
    /// sets one.
    fn write_timeout(
        reader: ClientConfigReader<'_>,
    ) -> EmitterStartResult<Option<ConfiguredDeadline>> {
        ConfiguredDeadline::timeout(reader).change_context(EmitterOpenError::InvalidConfiguration {
            connector: Self::connector_name(),
        })
    }

    /// Why no address of the server took a connection. The client's `connect_timeout_ms` is the
    /// cause once the attempts ran out of it, and the last attempt's failure otherwise. The other
    /// attempts stay attached to that cause in the order they were made.
    fn unconnected(
        budget: &OperationBudget,
        connect_timeout: ConfiguredDeadline,
        step: &'static str,
        mut attempts: Vec<AddressAttemptFailure>,
    ) -> Report<EmitterOpenError> {
        if budget.remaining().is_zero() {
            let elapsed = Report::new(connect_timeout.elapsed(step));
            return Self::start_error(Self::beside(elapsed, attempts));
        }
        let last = attempts
            .pop()
            .assured("a lookup answers at least one address, and every address tried here failed");
        Self::start_error(Self::beside(Report::new(last), attempts))
    }

    /// `cause` with the failures of the other `attempts` attached.
    fn beside<C>(mut cause: Report<C>, attempts: Vec<AddressAttemptFailure>) -> Report<C> {
        for attempt in attempts {
            cause = cause.attach_printable(attempt);
        }
        cause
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
        let addresses = dns
            .resolve(&server_name, client.target.port(), budget.lookup())
            .await
            .map_err(Self::start_error)?;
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
                    let connected = nervix_primitives::declare_timer!(
                        deadline,
                        "Bounds the wait by the operation's deadline",
                        timeout(attempt.budget, async {
                            let socket = UdpSocket::bind(local).await?;
                            socket.connect(attempt.address).await?;
                            Ok::<UdpSocket, std::io::Error>(socket)
                        })
                    )
                    .await;
                    match connected {
                        #[cfg(not(feature = "turmoil"))]
                        Ok(Ok(socket)) => return Ok(SyslogSender::Udp(socket)),
                        #[cfg(feature = "turmoil")]
                        Ok(Ok(socket)) => {
                            return Ok(SyslogSender::Udp {
                                socket,
                                peer: attempt.address,
                            });
                        }
                        Ok(Err(failure)) => failures.push(AddressAttemptFailure::Failed {
                            address: attempt.address,
                            failure,
                        }),
                        Err(_) => failures.push(AddressAttemptFailure::Silent {
                            address: attempt.address,
                            share: attempt.budget,
                        }),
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
                    let connected = nervix_primitives::declare_timer!(
                        deadline,
                        "Bounds the wait by the operation's deadline",
                        timeout(attempt.budget, async {
                            let stream = TcpStream::connect(attempt.address).await?;
                            stream.set_nodelay(true)?;
                            Ok::<TcpStream, std::io::Error>(stream)
                        })
                    )
                    .await;
                    match connected {
                        Ok(Ok(stream)) => return Ok(SyslogSender::Tcp { stream, framing }),
                        Ok(Err(failure)) => failures.push(AddressAttemptFailure::Failed {
                            address: attempt.address,
                            failure,
                        }),
                        Err(_) => failures.push(AddressAttemptFailure::Silent {
                            address: attempt.address,
                            share: attempt.budget,
                        }),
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
                    let connected = nervix_primitives::declare_timer!(
                        deadline,
                        "Bounds the wait by the operation's deadline",
                        timeout(attempt.budget, async {
                            let stream = TcpStream::connect(attempt.address).await?;
                            stream.set_nodelay(true)?;
                            connector.connect(verified_name.clone(), stream).await
                        })
                    )
                    .await;
                    match connected {
                        Ok(Ok(stream)) => return Ok(SyslogSender::Tls(Box::new(stream))),
                        Ok(Err(failure)) => failures.push(AddressAttemptFailure::Failed {
                            address: attempt.address,
                            failure,
                        }),
                        Err(_) => failures.push(AddressAttemptFailure::Silent {
                            address: attempt.address,
                            share: attempt.budget,
                        }),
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
    /// write left partly written is never continued. A failure on a TCP or TLS connection says
    /// whether the socket had accepted any byte of the frame.
    async fn publish_payload(&mut self, payload: &[u8]) -> Result<(), FrameWriteFailure> {
        let Some(mut sender) = self.sender.take() else {
            return Err(FrameWriteFailure {
                error: Report::new(EmitterWriteError::NotInitialized {
                    connector: Self::connector_name(),
                }),
                transfer: FrameTransfer::Separate,
            });
        };
        let written = match &mut sender {
            #[cfg(not(feature = "turmoil"))]
            SyslogSender::Udp(socket) => self.write_datagram(payload, socket.send(payload)).await,
            #[cfg(feature = "turmoil")]
            SyslogSender::Udp { socket, peer } => {
                self.write_datagram(payload, socket.send_to(payload, *peer))
                    .await
            }
            SyslogSender::Tcp { stream, framing } => {
                self.write_stream(stream, StreamFrame::new(*framing, payload))
                    .await
            }
            SyslogSender::Tls(stream) => {
                self.write_stream(
                    stream.as_mut(),
                    StreamFrame::new(SyslogFraming::OctetCounting, payload),
                )
                .await
            }
        };
        if written.is_ok() {
            self.sender = Some(sender);
        }
        written
    }

    /// Writes and flushes `frame` on a stream connection within the client's `timeout_ms`. The
    /// frame's unwritten bytes live outside the write, so a write the deadline cuts short still
    /// tells whether the socket accepted any of them.
    async fn write_stream(
        &self,
        stream: &mut (impl tokio::io::AsyncWrite + Unpin),
        frame: StreamFrame<'_>,
    ) -> Result<(), FrameWriteFailure> {
        let mut unwritten = frame.bytes();
        let length = unwritten.remaining();
        let written = self
            .bounded(write_stream_frame(stream, &mut unwritten))
            .await;
        match written {
            Ok(()) => Ok(()),
            Err(error) => Err(FrameWriteFailure {
                error,
                transfer: FrameTransfer::Stream {
                    partly_written: unwritten.remaining() < length,
                },
            }),
        }
    }

    /// `write`, failed once it has taken longer than the client's `timeout_ms` where it sets one.
    async fn bounded(
        &self,
        write: impl std::future::Future<Output = error_stack::Result<(), SyslogWriteError>>,
    ) -> EmitterWriteResult<()> {
        let Some(deadline) = self.write_timeout else {
            return write.await.map_err(Self::publish_error);
        };
        match nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            timeout(deadline.bound(), write)
        )
        .await
        {
            Ok(written) => written.map_err(Self::publish_error),
            Err(_) => {
                let elapsed = deadline.elapsed("writing a frame to the Syslog server");
                Err(Self::publish_error(Report::new(elapsed)))
            }
        }
    }

    async fn write_datagram(
        &self,
        payload: &[u8],
        send: impl std::future::Future<Output = std::io::Result<usize>>,
    ) -> Result<(), FrameWriteFailure> {
        self.bounded(async {
            let accepted = send.await.change_context(SyslogWriteError::Send)?;
            if accepted != payload.len() {
                return Err(Report::new(SyslogWriteError::ShortDatagram {
                    accepted,
                    size: payload.len(),
                }));
            }
            Ok(())
        })
        .await
        .map_err(|error| FrameWriteFailure {
            error,
            transfer: FrameTransfer::Separate,
        })
    }

    /// A client configuration that makes no collector, which only an operator repairs.
    fn config_error(failure: Report<SyslogConfigError>) -> Report<EmitterOpenError> {
        Self::reported(
            failure,
            EmitterOpenError::InvalidConfiguration {
                connector: Self::connector_name(),
            },
        )
    }

    /// A connection that did not open, which the host tries again.
    fn start_error<C: Context>(failure: Report<C>) -> Report<EmitterOpenError> {
        Self::reported(
            failure,
            EmitterOpenError::Initialize {
                connector: Self::connector_name(),
            },
        )
    }

    /// A frame that was not written whole, which the host settles by the emitter's statement.
    fn publish_error<C: Context>(failure: Report<C>) -> Report<EmitterWriteError> {
        Self::reported(
            failure,
            EmitterWriteError::Publish {
                connector: Self::connector_name(),
            },
        )
    }

    /// `failure` beneath `outcome`, the contract's failure its host acts on. The host shows the
    /// message attached last, so that is the chain of `failure`: what failed, and then its cause.
    fn reported<C: Context, O: Context>(failure: Report<C>, outcome: O) -> Report<O> {
        let message = format!("{failure:#}");
        failure.change_context(outcome).attach_printable(message)
    }
}

impl SyslogCollectorEmitter {
    pub const KIND: nervix_models::EmitterEntityKind =
        nervix_models::EmitterEntityKind::Syslog(nervix_models::SyslogEmitterEntity::Collector);

    /// The one name every failure of this emitter carries, as the vocabulary displays the
    /// connector of its entity.
    fn connector_name() -> &'static str {
        Self::KIND.connector().keyword()
    }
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
                            connector: Self::connector_name(),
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
        // A socket that accepted a frame has not delivered it, so a record is delivered only once
        // every frame of this write was written. A failed UDP datagram leaves every record of this
        // write for retry, records whose datagrams were already sent included. A broken TCP or TLS
        // connection leaves the frames this write put on it, and the one it broke in once the
        // socket accepted any byte of it, lost in flight: the server may or may not have read them,
        // so the host settles them by the emitter's `ON LOST IN FLIGHT`. Records after the broken
        // frame were never written and stay for retry.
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
                Err(FrameWriteFailure { error, transfer }) => {
                    match transfer {
                        FrameTransfer::Separate => outcome.fail(error),
                        FrameTransfer::Stream { partly_written } => {
                            if partly_written {
                                staged_deliveries.push(record.id);
                            }
                            outcome.fail_in_flight(error, staged_deliveries);
                        }
                    }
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
        reason = "the generic external writer owns its effects; local callbacks remain analyzed"
    )
)]
/// Writes every byte of a frame `unwritten` holds and flushes the stream. Each byte the socket
/// accepts leaves `unwritten` as it is written, a write cut short included, so its caller reads
/// how far the frame got.
async fn write_stream_frame(
    stream: &mut (impl tokio::io::AsyncWrite + Unpin),
    unwritten: &mut impl bytes::Buf,
) -> error_stack::Result<(), SyslogWriteError> {
    stream
        .write_all_buf(unwritten)
        .await
        .change_context(SyslogWriteError::Write)?;
    stream.flush().await.change_context(SyslogWriteError::Flush)
}

impl ConnectorDeclarations for SyslogCollectorEmitter {
    const DEFINED_NAMES: ConnectorDefinedNames = syslog_decl::SyslogDeclarations::DEFINED_NAMES;
}

impl nervix_connector::EmitterConnector for SyslogCollectorEmitter {
    const KIND: nervix_models::EmitterEntityKind = Self::KIND;
    type Plan = SyslogCollectorEmitterConfig;
    async fn open(plan: Self::Plan, host: EmitterHost) -> EmitterStartResult<Self> {
        Self::prepare(plan, host).await
    }
}

#[cfg(all(test, not(feature = "turmoil")))]
mod failure_tests;
#[cfg(all(test, not(feature = "turmoil")))]
mod framing_tests;
#[cfg(all(test, not(feature = "turmoil")))]
mod publish_tests;

#[cfg(all(test, not(feature = "turmoil")))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::{net::Ipv6Addr, path::PathBuf};

    use error_stack::{AttachmentKind, FrameKind};
    use meticulous::ResultExt as _;
    use nervix_connector::{ClientConfigKey, DeadlineElapsed};
    use nervix_dns::{DnsConfiguration, NameServers};
    use nervix_models::{ClientConfigSchemaError, SyslogListenerTls};
    use nervix_test_environment::dns_authority::{DnsAnswer, DnsAuthority};
    use tempfile::TempDir;
    use tokio::io::AsyncReadExt as _;
    use tokio_rustls::TlsAcceptor;

    use super::*;
    use crate::config::tls_server_config;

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
        // The refusal names the connector as the vocabulary spells it, as every connector does.
        let syslog = nervix_models::ConnectorKind::Syslog.keyword();
        assert_eq!(
            report.current_context(),
            &EmitterOpenError::InvalidConfiguration { connector: syslog }
        );
        assert_eq!(
            report.current_context().to_string(),
            format!("invalid {syslog} emitter configuration")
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
                "invalid SYSLOG client configuration: invalid client config key 'addr': expected \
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

    pub(super) async fn udp_connector() -> SyslogCollectorEmitter {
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

    pub(super) struct DnsFixture {
        pub(super) authority: DnsAuthority,
        pub(super) resolver: DnsResolver,
        _files: TempDir,
    }

    impl DnsFixture {
        pub(super) async fn start(hosts: &str) -> Self {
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

    /// A TLS server for `127.0.0.1` whose certificate only a client that names it trusts.
    pub(super) struct SelfSignedServer {
        pub(super) acceptor: TlsAcceptor,
        /// The PEM file of its certificate, for a client's `tls_ca_file`.
        pub(super) certificate: PathBuf,
        _files: TempDir,
    }

    impl SelfSignedServer {
        pub(super) fn generate() -> Self {
            let identity = rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_string()])
                .assured("a self-signed identity for a fixed address can be generated");
            let files = TempDir::new().assured("a temporary directory opens");
            let certificate = files.path().join("server.crt");
            let key = files.path().join("server.key");
            std::fs::write(&certificate, identity.cert.pem())
                .assured("the certificate is writable");
            std::fs::write(&key, identity.key_pair.serialize_pem()).assured("the key is writable");
            let config = tls_server_config(
                &SyslogListenerTls {
                    cert_file: certificate.clone(),
                    key_file: key,
                    client_ca_file: None,
                },
                &Default::default(),
            )
            .assured("a generated identity serves");
            Self {
                acceptor: TlsAcceptor::from(config),
                certificate,
                _files: files,
            }
        }
    }

    /// A client's entries as its declaration renders them.
    pub(super) fn entries(pairs: &[(&str, &str)]) -> Vec<ClientConfigEntry> {
        let mut entries = Vec::with_capacity(pairs.len());
        for (key, value) in pairs {
            entries.push(ClientConfigEntry {
                key: (*key).to_string(),
                value: (*value).to_string(),
            });
        }
        entries
    }

    fn reader(entries: &[ClientConfigEntry]) -> ClientConfigReader<'_> {
        ClientConfigReader::for_connector::<syslog_decl::SyslogDeclarations>(entries)
    }

    /// The deadline an emitter's client that leaves `connect_timeout_ms` out connects within.
    fn default_connect_timeout() -> ConfiguredDeadline {
        ConfiguredDeadline::connect(reader(&[]))
            .assured("a client without the key takes the default")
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
        let frame = StreamFrame::new(SyslogFraming::OctetCounting, b"hello");
        write_stream_frame(&mut sender, &mut frame.bytes())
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
            EmitterOpenError::Initialize {
                connector: SyslogCollectorEmitter::connector_name()
            }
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
        assert_eq!(
            failure.current_context(),
            &EmitterOpenError::Initialize {
                connector: SyslogCollectorEmitter::connector_name()
            }
        );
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
        let connect_timeout = SyslogCollectorEmitter::connect_timeout(reader(&entries))
            .assured("200 ms is a valid deadline");
        let tls = Some((
            TlsConnector::from(
                tls_client_config(reader(&entries), &Default::default())
                    .assured("fixture TLS prepares"),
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
        assert_eq!(
            failure.current_context(),
            &EmitterOpenError::Initialize {
                connector: SyslogCollectorEmitter::connector_name()
            }
        );
        let elapsed = failure
            .frames()
            .find_map(|frame| frame.downcast_ref::<DeadlineElapsed>())
            .assured("the elapsed deadline stays beneath the start failure");
        assert_eq!(elapsed.key, &ClientConfigKey::CONNECT_TIMEOUT);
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
    pub(super) async fn opened(
        config: Vec<ClientConfigEntry>,
    ) -> EmitterStartResult<SyslogCollectorEmitter> {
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
                assert_eq!(
                    failure.current_context(),
                    &EmitterOpenError::InvalidConfiguration {
                        connector: SyslogCollectorEmitter::connector_name()
                    },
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
            &EmitterOpenError::InvalidConfiguration {
                connector: SyslogCollectorEmitter::connector_name()
            }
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
        let timeout_entries = [ClientConfigEntry {
            key: "timeout_ms".to_string(),
            value: "2000".to_string(),
        }];
        let write_timeout = ConfiguredDeadline::timeout(reader(&timeout_entries))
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

        let FrameWriteFailure {
            error: failure,
            transfer,
        } = connector
            .publish_payload(&vec![b'x'; 4 * 1024 * 1024])
            .await
            .err()
            .assured("a server that reads nothing never takes the whole frame");

        assert_eq!(started.elapsed(), Duration::from_secs(2));
        // The socket took what its buffers hold before the server stopped reading.
        assert_eq!(
            transfer,
            FrameTransfer::Stream {
                partly_written: true
            }
        );
        assert_eq!(
            failure.current_context(),
            &EmitterWriteError::Publish {
                connector: SyslogCollectorEmitter::connector_name()
            }
        );
        let elapsed = failure
            .frames()
            .find_map(|frame| frame.downcast_ref::<DeadlineElapsed>())
            .assured("the elapsed deadline stays beneath the publish failure");
        assert_eq!(elapsed.key, &ClientConfigKey::TIMEOUT);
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

    /// A server that stops reading in the middle of a write's second frame breaks the transfer:
    /// the first frame and the part of the second the socket took are lost in flight, and the
    /// third frame, never written, is left unanswered for retry.
    #[nervix_primitives::test(start_paused = true)]
    async fn a_broken_stream_reports_the_frames_it_wrote_lost_in_flight() {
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
        let timeout_entries = [ClientConfigEntry {
            key: "timeout_ms".to_string(),
            value: "2000".to_string(),
        }];
        let write_timeout = ConfiguredDeadline::timeout(reader(&timeout_entries))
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
        let record = |id, payload: Vec<u8>| {
            EmitterRecord::new(
                EmitterRecordId::new(id),
                None,
                payload,
                Vec::new(),
                nervix_models::Timestamp::from_unix_nanos(0),
            )
        };

        let outcome = connector
            .publish(vec![
                record(0, b"<13>1 - - - - - - first".to_vec()),
                record(1, vec![b'x'; 4 * 1024 * 1024]),
                record(2, b"<13>1 - - - - - - last".to_vec()),
            ])
            .await
            .into_parts();

        assert!(outcome.delivered.is_empty());
        assert!(outcome.rejected.is_empty());
        assert_eq!(
            outcome.lost_in_flight,
            vec![EmitterRecordId::new(0), EmitterRecordId::new(1)]
        );
        assert!(outcome.infrastructure_error.is_some());
        assert!(
            connector.needs_resume(),
            "a broken connection is replaced before the next write"
        );
    }

    /// A stream connection that broke reports whether the socket took any byte of the frame: none,
    /// some, or every byte with the flush failing after them.
    #[nervix_primitives::test]
    async fn a_broken_stream_says_whether_the_frame_was_partly_written() {
        for (accepted, flushes, partly_written) in
            [(0, true, false), (3, true, true), (64, false, true)]
        {
            let connector = udp_connector().await;
            let mut writer = BreakingWriter { accepted, flushes };
            let failure = connector
                .write_stream(
                    &mut writer,
                    StreamFrame::new(SyslogFraming::OctetCounting, b"hello"),
                )
                .await
                .err()
                .assured("a stream that breaks fails the frame");
            assert_eq!(
                failure.transfer,
                FrameTransfer::Stream { partly_written },
                "{accepted} bytes accepted, flush succeeds: {flushes}"
            );
        }
    }

    /// A collector with no open connection writes no byte, so its failure leaves nothing in doubt.
    #[nervix_primitives::test]
    async fn a_write_without_a_connection_leaves_nothing_lost_in_flight() {
        let mut connector = udp_connector().await;
        connector.sender = None;

        let outcome = connector
            .publish(vec![EmitterRecord::new(
                EmitterRecordId::new(0),
                None,
                b"<13>1 - - - - - - unsent".to_vec(),
                Vec::new(),
                nervix_models::Timestamp::from_unix_nanos(0),
            )])
            .await
            .into_parts();

        assert!(outcome.lost_in_flight.is_empty());
        assert!(outcome.infrastructure_error.is_some());
    }

    /// A stream that takes `accepted` bytes and then refuses every write, and whose flush fails
    /// unless `flushes`.
    pub(super) struct BreakingWriter {
        pub(super) accepted: usize,
        pub(super) flushes: bool,
    }

    impl tokio::io::AsyncWrite for BreakingWriter {
        fn poll_write(
            mut self: std::pin::Pin<&mut Self>,
            _context: &mut std::task::Context<'_>,
            buffer: &[u8],
        ) -> std::task::Poll<std::io::Result<usize>> {
            if self.accepted == 0 {
                return std::task::Poll::Ready(Err(std::io::ErrorKind::ConnectionReset.into()));
            }
            let taken = buffer.len().min(self.accepted);
            self.accepted = self
                .accepted
                .checked_sub(taken)
                .assured("the writer takes no more than it has left to accept");
            std::task::Poll::Ready(Ok(taken))
        }

        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            _context: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            if self.flushes {
                return std::task::Poll::Ready(Ok(()));
            }
            std::task::Poll::Ready(Err(std::io::ErrorKind::ConnectionReset.into()))
        }

        fn poll_shutdown(
            self: std::pin::Pin<&mut Self>,
            _context: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }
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
        let timeout_entries = [ClientConfigEntry {
            key: "timeout_ms".to_string(),
            value: "30000".to_string(),
        }];
        let write_timeout = ConfiguredDeadline::timeout(reader(&timeout_entries))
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
            let frame = StreamFrame::new(framing, b"hello");
            write_stream_frame(&mut writer, &mut frame.bytes())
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
