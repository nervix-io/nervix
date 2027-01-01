//! WebSocket client ingestor transport.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Outbound transport requirements and configuration, the outgoing buffer's write
//!   buffer and cap, DNS-backed resume within the client's `connect_timeout_ms`, the typed refusal
//!   of an upgrade answer that contradicts the request's subprotocol offer, signaling before
//!   readiness and the ending of a connection whose handshake fails, accepted-frame storage,
//!   payload delivery, and suspend and close operations. The `opening` module owns why a connection
//!   could not be opened, and the `outcomes` module what a server's answers mean.
//! - **Depends on.** The ingestor contract, typed plans and host services, compiled signaling engine,
//!   vocabulary values, execution primitives, TLS configuration, and WebSocket transport.
//! - **Must not know.** Configuration Models, Plexus, runtime collectors, relays, branches,
//!   schedules, registry state, endpoint listeners, or host intake, admission and retry loops. Its
//!   entity declares how the host buffers and flushes what it reads.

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
        signaling,
        tls_policy,
        reason = "the WebSockets connection ingestor dials through its node's resolver under the \
                  node's outward TLS policy and runs the signaling protocol its host compiled for \
                  it"
    )
)]

use std::time::Duration;

use async_trait::async_trait;
use error_stack::{Report, ResultExt as _};
use futures_util::StreamExt as _;
use meticulous::OptionExt as _;
#[cfg(test)]
use meticulous::ResultExt as _;
use nervix_connector::{
    BrokerIngestorConnector, ClientConfigReader, ConfiguredDeadline, ConnectorDeclarations,
    ConnectorDefinedNames, DeadlineElapsed, IngestMessageHeaders, IngestMessageMetadata,
    IngestMetadataRow, IngestMetadataValues, IngestRowHeaders, IngestorBatch, IngestorBatchRequest,
    IngestorConnector, IngestorError, IngestorHost, IngestorMessage, IngestorReadCancellation,
    IngestorReadHold, IngestorResult, IngestorResume, RetainedIngestHeaders,
    RustlsClientConfigProvider, WebsocketDataFrame, WebsocketSignalingHost,
};
use nervix_connector_websockets_declarations as ws_decl;
use nervix_dns::{DnsResolver, LookupShare, OperationBudget};
use nervix_models::{
    ClientConfigEntry, ConnectorKind, WEBSOCKETS_CONTROL_FRAME_BUDGET, WebsocketsClientConfig,
    WebsocketsUpgradeHeaders,
};
use nervix_primitives::{
    net::TcpStream,
    sync::Arc,
    time::{Instant, error::Elapsed, timeout},
};
use thiserror::Error;
use tokio_tungstenite::{
    Connector, client_async_tls_with_config,
    tungstenite::{
        Message,
        client::IntoClientRequest as _,
        error::{ProtocolError, SubProtocolError},
        protocol::{CloseFrame, WebSocketConfig},
    },
};

use crate::{CompiledSignalingProtocol, WebsocketSignalingError, WebsocketSignalingSession};

const WEBSOCKETS: ConnectorKind = ConnectorKind::Websockets;

/// The largest payload of a control frame, which a pong and the reply to a peer's Close echo.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "RFC 6455 section 5.5 limits every control frame's payload to 125 bytes"
    )
)]
const CONTROL_FRAME_PAYLOAD_BYTES: usize = 125;

/// The largest header of a frame this client writes: two bytes, an eight-byte payload length and
/// the four-byte masking key.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "RFC 6455 section 5.2 gives a payload above 65535 bytes a 64-bit length after \
                  the two header bytes, and section 5.3 masks every frame a client sends with a \
                  4-byte key"
    )
)]
const LARGEST_FRAME_HEADER_BYTES: usize = 14;

/// What the transport may hold of the frames this client writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct WebsocketOutgoingBuffer {
    /// The bytes the transport collects before it writes them out, the client's
    /// `write_buffer_size`.
    write_buffer: usize,
    /// The largest message the client writes: its `max_message_size`, or a control frame's
    /// payload when that is larger.
    largest_message: usize,
}

impl WebsocketOutgoingBuffer {
    fn new(config: &WebsocketsClientConfig) -> Self {
        Self {
            write_buffer: config.write_buffer_size(),
            largest_message: config.max_message_size().max(CONTROL_FRAME_PAYLOAD_BYTES),
        }
    }

    /// The most the transport holds: its write buffer, which it writes out as soon as it holds
    /// more, and one frame of the largest message with the largest header. While the peer reads,
    /// a frame finds at most the write buffer already held, so every frame within that size fits.
    /// None when that sum exceeds the address space.
    fn capacity(self) -> Option<usize> {
        let largest_frame = self
            .largest_message
            .checked_add(LARGEST_FRAME_HEADER_BYTES)?;
        self.write_buffer.checked_add(largest_frame)
    }
}

#[derive(Debug, Error)]
enum WebsocketsConnectionIngestorFailure {
    #[error("WebSocket peer sent no frame within the {budget:?} idle read deadline")]
    IdleTimeout { budget: Duration },
    #[error("WebSocket ping could not be written within {budget:?}")]
    PingTimeout { budget: Duration },
    #[error("WebSocket peer closed with code {code}: {reason}")]
    PeerClosed { code: u16, reason: String },
    #[error("WebSocket peer closed without a status")]
    PeerClosedWithoutStatus,
    #[error("WebSocket peer ended its connection")]
    Ended,
    #[error("WebSocket close handshake failed")]
    CloseTransport,
    #[error("WebSocket close handshake did not finish within {budget:?}")]
    CloseTimeout { budget: Duration },
    #[error("WebSocket peer selected none of the subprotocols the upgrade offered")]
    SubprotocolNotSelected,
    #[error("WebSocket peer selected a subprotocol the upgrade did not offer")]
    SubprotocolNotOffered,
    #[error("WebSocket peer selected a subprotocol although the upgrade offered none")]
    SubprotocolNotRequested,
}

impl WebsocketsConnectionIngestorFailure {
    /// The report of one of this client's own bounded steps that ran out of its budget. The
    /// timer's expiry is a fieldless signal: it stays attached for typed inspection, and this
    /// failure, which names the budget, stays the deepest context a status shows.
    fn expired(self, elapsed: Elapsed) -> Report<Self> {
        Report::new(self).attach(elapsed)
    }
}

/// The transport fails an upgrade whose answer contradicts the request's subprotocol offer (RFC
/// 6455 section 4.1), and its refusal already distinguishes how. A refusal names no subprotocol:
/// an offer can carry a credential.
impl From<SubProtocolError> for WebsocketsConnectionIngestorFailure {
    fn from(refusal: SubProtocolError) -> Self {
        match refusal {
            SubProtocolError::NoSubProtocol => Self::SubprotocolNotSelected,
            SubProtocolError::InvalidSubProtocol => Self::SubprotocolNotOffered,
            SubProtocolError::ServerSentSubProtocolNoneRequested => Self::SubprotocolNotRequested,
        }
    }
}

#[derive(Debug, Error)]
pub enum WebsocketsConnectionIngestorPlanError {
    #[error("invalid WebSockets client configuration")]
    Configuration,
    #[error(
        "write_buffer_size plus one frame of max_message_size exceeds this platform's address \
         space"
    )]
    OutgoingBuffer,
}

/// What one WebSockets connection ingestor connects with, from its typed plan.
///
/// The node resolver it dials through, the outward TLS policy its handshakes take and the
/// signaling protocol its host compiled for it, where its client names one, reach the ingestor
/// through its host handle.
#[derive(Clone)]
pub struct WebsocketsConnectionIngestorPlan {
    endpoint: WebsocketEndpoint,
    entries: Vec<ClientConfigEntry>,
    headers: WebsocketsUpgradeHeaders,
    ping_interval: Option<Duration>,
    idle_deadline: connection::WebsocketIdleDeadline,
    handshake_capacity: usize,
    transport_config: WebSocketConfig,
    /// The largest signaling message the client sends, its `max_message_size`.
    largest_signaling_message: usize,
    /// How long opening one connection may take: name resolution, the address attempts, TLS and
    /// the upgrade handshake.
    connect_timeout: ConfiguredDeadline,
}

/// The configured request authority and the socket target it names. The request itself always
/// uses `raw`, leaving Host, SNI, path, query, and upgrade headers with the original URL.
#[derive(Clone)]
struct WebsocketEndpoint {
    raw: String,
    host: String,
    port: u16,
    requires_tls: bool,
}

impl WebsocketsConnectionIngestorPlan {
    pub fn new(
        entries: Vec<ClientConfigEntry>,
        headers: WebsocketsUpgradeHeaders,
    ) -> Result<Self, Report<WebsocketsConnectionIngestorPlanError>> {
        let config = WebsocketsClientConfig::parse(&entries)
            .change_context(WebsocketsConnectionIngestorPlanError::Configuration)?;
        let reader = ClientConfigReader::for_connector::<ws_decl::WebsocketsDeclarations>(&entries);
        let connect_timeout = ConfiguredDeadline::connect(reader)
            .change_context(WebsocketsConnectionIngestorPlanError::Configuration)?;
        let parsed = config.endpoint();
        let endpoint_requires_tls = parsed.scheme() == "wss";
        let host = parsed
            .host_str()
            .verified("the client schema requires an endpoint host");
        let port = parsed
            .port_or_known_default()
            .verified("ws and wss have known default ports, and explicit ports were parsed");
        let idle_deadline = connection::WebsocketIdleDeadline::new(reader, config.idle_timeout())
            .change_context(WebsocketsConnectionIngestorPlanError::Configuration)?;
        let transport_config = Self::transport_config(&config)?;
        Ok(Self {
            endpoint: WebsocketEndpoint {
                raw: parsed.to_string(),
                host: host.to_string(),
                port,
                requires_tls: endpoint_requires_tls,
            },
            entries,
            headers,
            connect_timeout,
            ping_interval: config.ping_interval(),
            idle_deadline,
            handshake_capacity: config.handshake_buffer_capacity(),
            transport_config,
            largest_signaling_message: config.max_message_size(),
        })
    }

    /// The transport's limits: the incoming message and frame limits as declared, and an outgoing
    /// buffer of the client's write buffer and one frame of the largest message it sends.
    fn transport_config(
        config: &WebsocketsClientConfig,
    ) -> Result<WebSocketConfig, Report<WebsocketsConnectionIngestorPlanError>> {
        let outgoing = WebsocketOutgoingBuffer::new(config);
        let Some(max_write_buffer_size) = outgoing.capacity() else {
            return Err(Report::new(
                WebsocketsConnectionIngestorPlanError::OutgoingBuffer,
            ));
        };
        Ok(WebSocketConfig {
            write_buffer_size: outgoing.write_buffer,
            max_write_buffer_size,
            max_message_size: Some(config.max_message_size()),
            max_frame_size: Some(config.max_frame_size()),
            ..WebSocketConfig::default()
        })
    }

    pub fn endpoint(&self) -> &str {
        &self.endpoint.raw
    }
}

pub struct WebsocketsConnectionIngestorMessage {
    frame: WebsocketDataFrame,
    position: (),
    // Messages and quiesce buffers may outlive the connection that supplied its upgrade headers.
    headers: Arc<RetainedIngestHeaders>,
}

impl WebsocketsConnectionIngestorMessage {
    fn new(frame: WebsocketDataFrame, headers: Arc<RetainedIngestHeaders>) -> Self {
        Self {
            frame,
            position: (),
            headers,
        }
    }
}

impl IngestorMessage for WebsocketsConnectionIngestorMessage {
    type Position = ();

    fn payload(&self) -> &[u8] {
        self.frame.payload()
    }

    fn position(&self) -> &Self::Position {
        &self.position
    }

    fn headers(&self) -> &dyn IngestMessageHeaders {
        self.headers.as_ref()
    }

    fn metadata(&self) -> IngestMetadataRow<'_> {
        IngestMetadataRow {
            fields: self,
            headers: IngestRowHeaders::Shared(&self.headers),
            position: None,
        }
    }
}

/// The value of the metadata `WEBSOCKETS CONNECTION` declares: the text or binary kind of the data
/// frame.
impl IngestMessageMetadata for WebsocketsConnectionIngestorMessage {
    fn payload_bytes(&self) -> usize {
        nervix_connector::IngestorMessage::payload(self).len()
    }

    fn visit_metadata(&self, values: &mut dyn IngestMetadataValues) {
        values.string(self.frame.frame_type().as_ref());
    }
}

/// The signaling protocol of a connection ingestor as its host hands it over: the shared value the
/// domain compiled. A host puts a value of exactly this type behind the ingestor's handle, and the
/// ingestor asks its handle for this type, so a host that named another would not compile.
pub type WebsocketsSignalingProtocol = Arc<CompiledSignalingProtocol>;

pub struct WebsocketsConnectionIngestor {
    endpoint: WebsocketEndpoint,
    dns: DnsResolver,
    connect_timeout: ConfiguredDeadline,
    tls_connector: Option<Connector>,
    signaling_protocol: Option<WebsocketsSignalingProtocol>,
    connection: Option<WebsocketConnection>,
    pending: handshake::HandshakeFrames,
    /// One data frame read while the host held the loop, which the next read hands over before it
    /// reads the connection again. While it waits nothing further is read.
    read_ahead: Option<WebsocketsConnectionIngestorMessage>,
    headers: WebsocketsUpgradeHeaders,
    ping_interval: Option<Duration>,
    idle_deadline: connection::WebsocketIdleDeadline,
    transport_config: WebSocketConfig,
    largest_signaling_message: usize,
}

mod connection;
mod handshake;
mod opening;
mod outcomes;
mod pings;
use connection::{ConnectionEnding, OwnFrames as _, WebsocketConnection, WebsocketRead};
use opening::{AttemptFailure, FailedAttempts};
use outcomes::ServerAnswer;

enum WebsocketPingOutcome {
    Sent,
    Interrupted,
}

impl WebsocketsConnectionIngestor {
    async fn send_ping(
        &mut self,
        cancellation: &IngestorReadCancellation,
    ) -> IngestorResult<WebsocketPingOutcome> {
        let connection = self
            .connection
            .as_mut()
            .verified("the installed connection requested its ping above");
        let write = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            timeout(
                WEBSOCKETS_CONTROL_FRAME_BUDGET,
                connection.relay.send_own(Message::Ping(Vec::new())),
            )
        );
        let Some(outcome) = cancellation.unless_cancelled(write).await else {
            return Ok(WebsocketPingOutcome::Interrupted);
        };
        match outcome {
            Ok(Ok(())) => {
                connection.ping_written();
                Ok(WebsocketPingOutcome::Sent)
            }
            Ok(Err(error)) => {
                self.connection = None;
                Err(Report::new(error).change_context(IngestorError::Read {
                    connector: WEBSOCKETS.keyword(),
                }))
            }
            Err(elapsed) => {
                self.connection = None;
                Err(Self::ping_timed_out(elapsed))
            }
        }
    }

    /// The read failure of a ping the transport did not take within its control-frame budget.
    fn ping_timed_out(elapsed: Elapsed) -> Report<IngestorError> {
        WebsocketsConnectionIngestorFailure::PingTimeout {
            budget: WEBSOCKETS_CONTROL_FRAME_BUDGET,
        }
        .expired(elapsed)
        .change_context(IngestorError::Read {
            connector: WEBSOCKETS.keyword(),
        })
    }

    /// The deadline the attempts of one opening ran out of, if they did.
    fn elapsed_opening(&self, budget: &OperationBudget) -> Option<DeadlineElapsed> {
        if !budget.remaining().is_zero() {
            return None;
        }
        let elapsed = self
            .connect_timeout
            .elapsed("opening the WebSocket connection");
        Some(elapsed)
    }

    async fn close_transport(
        &mut self,
    ) -> error_stack::Result<(), WebsocketsConnectionIngestorFailure> {
        // Detach before the first await: cancelling the handshake drops this exact socket and
        // leaves the ingestor needing a resume, without attaching to another transport.
        let Some(mut connection) = self.connection.take() else {
            return Ok(());
        };
        let relay = &mut connection.relay;
        let closing = async {
            relay
                .send_own(Message::Close(None))
                .await
                .change_context(WebsocketsConnectionIngestorFailure::CloseTransport)?;
            loop {
                nervix_primitives::task::consume_budget().await;
                match relay.next().await {
                    Some(Ok(Message::Close(_))) | None => return Ok(()),
                    Some(Ok(_)) => {}
                    Some(Err(tokio_tungstenite::tungstenite::Error::ConnectionClosed)) => {
                        return Ok(());
                    }
                    Some(Err(error)) => {
                        return Err(Report::new(error)
                            .change_context(WebsocketsConnectionIngestorFailure::CloseTransport));
                    }
                }
            }
        };
        nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            timeout(WEBSOCKETS_CONTROL_FRAME_BUDGET, closing)
        )
        .await
        .map_err(|elapsed| {
            WebsocketsConnectionIngestorFailure::CloseTimeout {
                budget: WEBSOCKETS_CONTROL_FRAME_BUDGET,
            }
            .expired(elapsed)
        })?
    }

    /// The read failure of a connection whose peer sent Close, after the reply the transport
    /// queued has had its bounded chance to reach the peer.
    async fn peer_closed(&mut self, frame: Option<CloseFrame<'_>>) -> Report<IngestorError> {
        let answer = frame.as_ref().map(|frame| ServerAnswer::Closed(frame.code));
        let failure = match frame {
            Some(frame) => WebsocketsConnectionIngestorFailure::PeerClosed {
                code: u16::from(frame.code),
                reason: frame.reason.into_owned(),
            },
            None => WebsocketsConnectionIngestorFailure::PeerClosedWithoutStatus,
        };
        let mut connection = self
            .connection
            .take()
            .verified("the installed transport yielded the Close");
        let answered = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            timeout(
                WEBSOCKETS_CONTROL_FRAME_BUDGET,
                connection.relay.flush_reply(),
            )
        )
        .await;
        let report = Report::new(failure);
        let report = match answered {
            Ok(Ok(())) => report,
            Ok(Err(error)) => report.attach_printable(error),
            Err(error) => report.attach_printable(error),
        };
        let read = IngestorError::Read {
            connector: WEBSOCKETS.keyword(),
        };
        report.change_context(match answer {
            Some(answer) => answer.failure_of(read),
            None => read,
        })
    }

    /// The read failure of a connection whose stream ended without a Close.
    fn ended() -> Report<IngestorError> {
        Report::new(WebsocketsConnectionIngestorFailure::Ended).change_context(
            IngestorError::Read {
                connector: WEBSOCKETS.keyword(),
            },
        )
    }

    /// The data frame `frame` carried, with the upgrade headers of the connection that read it.
    fn data_message(&self, frame: WebsocketDataFrame) -> WebsocketsConnectionIngestorMessage {
        let headers = self
            .connection
            .as_ref()
            .verified("the installed connection delivered this frame")
            .headers
            .clone();
        WebsocketsConnectionIngestorMessage::new(frame, headers)
    }
}

/// While the loop waits for its host, such as while a payload it took waits for a permit of the
/// node's data-path semaphore or its row for a relay whose readers are behind, the connection keeps
/// reading, so the client answers the server's pings and writes its own on their cadence. The first
/// data frame it reads is parked for the next read to hand over, and once one is parked nothing
/// further is read, which leaves what the server sends with the transport.
#[async_trait]
impl IngestorReadHold for WebsocketsConnectionIngestor {
    async fn maintain(&mut self, _until: Option<Instant>) -> Report<IngestorError> {
        // A parked frame or a missing connection leaves nothing to service until the hold ends.
        let never_cancelled = IngestorReadCancellation::new();
        loop {
            nervix_primitives::task::consume_budget().await;
            if self.read_ahead.is_some() {
                return std::future::pending().await;
            }
            let Some(connection) = self.connection.as_mut() else {
                return std::future::pending().await;
            };
            let read = match connection.next().await {
                Ok(read) => read,
                Err(report) => {
                    self.connection = None;
                    return report;
                }
            };
            match read {
                WebsocketRead::Ping => {
                    if let Err(report) = self.send_ping(&never_cancelled).await {
                        return report;
                    }
                }
                // Parking a frame takes no await after the read, so dropping the hold never loses
                // one.
                WebsocketRead::Frame(Some(Message::Text(text))) => {
                    self.read_ahead = Some(self.data_message(WebsocketDataFrame::Text(text)));
                }
                WebsocketRead::Frame(Some(Message::Binary(bytes))) => {
                    self.read_ahead = Some(self.data_message(WebsocketDataFrame::Binary(bytes)));
                }
                WebsocketRead::Frame(Some(Message::Close(frame))) => {
                    return self.peer_closed(frame).await;
                }
                WebsocketRead::Frame(None) => {
                    self.connection = None;
                    return Self::ended();
                }
                WebsocketRead::Frame(Some(
                    Message::Ping(_) | Message::Pong(_) | Message::Frame(_),
                )) => {}
            }
        }
    }
}

impl ConnectorDeclarations for WebsocketsConnectionIngestor {
    const DEFINED_NAMES: ConnectorDefinedNames = ws_decl::WebsocketsDeclarations::DEFINED_NAMES;
}

#[async_trait]
impl IngestorConnector for WebsocketsConnectionIngestor {
    const KIND: nervix_models::IngestorEntityKind = nervix_models::IngestorEntityKind::Websockets(
        nervix_models::WebsocketsIngestorEntity::Connection,
    );

    type Plan = WebsocketsConnectionIngestorPlan;

    #[expect(
        clippy::manual_async_fn,
        reason = "async_trait boxes the other lifecycle methods"
    )]
    fn open(
        plan: Self::Plan,
        host: &IngestorHost,
        _instance_index: u64,
    ) -> impl Future<Output = IngestorResult<Self>> + Send {
        async move {
            let tls_connector = if plan.endpoint.requires_tls {
                let reader = ClientConfigReader::for_connector::<ws_decl::WebsocketsDeclarations>(
                    &plan.entries,
                );
                let config = RustlsClientConfigProvider::new(reader, &host.tls_policy())
                    .build_with_default_roots()
                    .change_context(IngestorError::Open {
                        connector: WEBSOCKETS.keyword(),
                    })?;
                Some(Connector::Rustls(config))
            } else {
                None
            };
            let dns = host.dns().change_context(IngestorError::Open {
                connector: WEBSOCKETS.keyword(),
            })?;
            // The host hands the protocol over as the shared value it compiled, and nothing for an
            // ingestor whose client names no protocol.
            let signaling_protocol = host
                .signaling_protocol::<WebsocketsSignalingProtocol>()
                .change_context(IngestorError::Open {
                    connector: WEBSOCKETS.keyword(),
                })?;
            Ok(Self {
                endpoint: plan.endpoint,
                dns,
                connect_timeout: plan.connect_timeout,
                tls_connector,
                signaling_protocol,
                connection: None,
                pending: handshake::HandshakeFrames::new(plan.handshake_capacity),
                read_ahead: None,
                headers: plan.headers,
                ping_interval: plan.ping_interval,
                idle_deadline: plan.idle_deadline,
                transport_config: plan.transport_config,
                largest_signaling_message: plan.largest_signaling_message,
            })
        }
    }

    fn needs_resume(&mut self) -> bool {
        self.connection.is_none() && self.pending.is_empty() && self.read_ahead.is_none()
    }

    async fn suspend(&mut self) -> IngestorResult<()> {
        self.close_transport()
            .await
            .change_context(IngestorError::Suspend {
                connector: WEBSOCKETS.keyword(),
            })
    }

    async fn resume(&mut self, _host: &IngestorHost) -> IngestorResult<IngestorResume> {
        if self.connection.is_some() || !self.pending.is_empty() || self.read_ahead.is_some() {
            return Ok(IngestorResume::Ready);
        }
        let budget = OperationBudget::start(self.connect_timeout.bound(), LookupShare::Whole);
        let mut request = self
            .endpoint
            .raw
            .as_str()
            .into_client_request()
            .change_context(IngestorError::Resume {
                connector: WEBSOCKETS.keyword(),
            })?;
        WebsocketConnection::install_request_headers(&mut request, &self.headers);
        let addresses = self
            .dns
            .resolve(&self.endpoint.host, self.endpoint.port, budget.lookup())
            .await
            .change_context(IngestorError::Resume {
                connector: WEBSOCKETS.keyword(),
            })?;
        let mut failures = FailedAttempts::default();
        let mut connected = None;
        for attempt in budget.attempts(&addresses) {
            nervix_primitives::task::consume_budget().await;
            let result = nervix_primitives::declare_timer!(
                deadline,
                "Bounds the wait by the operation's deadline",
                timeout(attempt.budget, async {
                    let stream = TcpStream::connect(attempt.address)
                        .await
                        .map_err(tokio_tungstenite::tungstenite::Error::Io)?;
                    client_async_tls_with_config(
                        request.clone(),
                        stream,
                        Some(self.transport_config),
                        self.tls_connector.clone(),
                    )
                    .await
                })
            )
            .await;
            match result {
                Ok(Ok(connection)) => {
                    connected = Some(connection);
                    break;
                }
                Ok(Err(tokio_tungstenite::tungstenite::Error::Protocol(
                    ProtocolError::SecWebSocketSubProtocolError(refusal),
                ))) => {
                    // The endpoint answered the upgrade and refused its offer. Another address of
                    // the same endpoint answers the same offer, so no further address is tried.
                    return Err(
                        Report::new(WebsocketsConnectionIngestorFailure::from(refusal))
                            .attach(refusal)
                            .attach_printable(attempt.address)
                            .change_context(IngestorError::Resume {
                                connector: WEBSOCKETS.keyword(),
                            }),
                    );
                }
                Ok(Err(error)) => failures.push(AttemptFailure::of(attempt.address, error)),
                Err(_) => failures.push(AttemptFailure::TimedOut {
                    address: attempt.address,
                    budget: attempt.budget,
                }),
            }
        }
        let Some((mut relay, response)) = connected else {
            return Err(failures.into_report(self.elapsed_opening(&budget)));
        };
        let headers = WebsocketConnection::capture_headers(response.headers());
        if let Some(protocol) = self.signaling_protocol.as_ref() {
            let mut pending = self.pending.for_handshake();
            let delivery = pending.delivery(headers.clone());
            let host = WebsocketSignalingHost::new(&delivery);
            let session = WebsocketSignalingSession::sending_at_most(
                protocol.clone(),
                self.largest_signaling_message,
            );
            let handshake = pending.complete(session.run(&mut relay, &host)).await;
            match handshake {
                Ok(completed) => self.pending = completed,
                Err(mut failure) => {
                    // The attempt's handoff went with the failed handshake. A peer Close has
                    // already queued its exact reply; give it the same bounded flush as a Close
                    // after readiness. Every other failure keeps its immediate Close offer.
                    if let WebsocketSignalingError::PeerClosed { .. }
                    | WebsocketSignalingError::PeerClosedWithoutStatus =
                        failure.current_context()
                    {
                        let answered = nervix_primitives::declare_timer!(
                            deadline,
                            "Bounds the wait by the operation's deadline",
                            timeout(WEBSOCKETS_CONTROL_FRAME_BUDGET, relay.flush_reply())
                        )
                        .await;
                        failure = match answered {
                            Ok(Ok(())) => failure,
                            Ok(Err(error)) => failure.attach_printable(error),
                            Err(error) => failure.attach_printable(error),
                        };
                    } else {
                        let ending = ConnectionEnding::from(failure.current_context());
                        ending.offer(
                            &mut relay,
                            "offering a WebSocket peer whose signaling handshake failed a Close",
                        );
                    }
                    let resume = IngestorError::Resume {
                        connector: WEBSOCKETS.keyword(),
                    };
                    let answer = ServerAnswer::of_signaling(failure.current_context());
                    return Err(failure.change_context(match answer {
                        Some(answer) => answer.failure_of(resume),
                        None => resume,
                    }));
                }
            }
        }
        self.connection = Some(WebsocketConnection::new(
            relay,
            headers,
            self.ping_interval,
            self.idle_deadline,
        ));
        Ok(IngestorResume::Ready)
    }

    async fn close(&mut self) -> IngestorResult<()> {
        self.pending.clear();
        self.read_ahead = None;
        self.close_transport()
            .await
            .change_context(IngestorError::Close {
                connector: WEBSOCKETS.keyword(),
            })
    }
}

#[async_trait]
impl BrokerIngestorConnector for WebsocketsConnectionIngestor {
    type Message = WebsocketsConnectionIngestorMessage;
    type Position = ();

    fn hold_maintenance(&mut self) -> Option<&mut dyn IngestorReadHold> {
        Some(self)
    }

    async fn next_batch(
        &mut self,
        _host: &IngestorHost,
        _request: IngestorBatchRequest,
        cancellation: &IngestorReadCancellation,
    ) -> IngestorResult<IngestorBatch<Self::Message>> {
        if let Some(message) = self.pending.pop_front() {
            return Ok(IngestorBatch::Messages(vec![message]));
        }
        if let Some(message) = self.read_ahead.take() {
            // The host held the loop with this frame parked, and the time it read nothing is not
            // the peer's silence.
            if let Some(connection) = self.connection.as_mut() {
                connection.resume_reading();
            }
            return Ok(IngestorBatch::Messages(vec![message]));
        }
        loop {
            nervix_primitives::task::consume_budget().await;
            let Some(connection) = self.connection.as_mut() else {
                return Ok(IngestorBatch::ResumeRequired);
            };
            let Some(read) = cancellation.unless_cancelled(connection.next()).await else {
                return Ok(IngestorBatch::Interrupted {
                    gathered: Vec::new(),
                });
            };
            let read = match read {
                Ok(read) => read,
                Err(report) => {
                    self.connection = None;
                    return Err(report);
                }
            };
            match read {
                WebsocketRead::Ping => match self.send_ping(cancellation).await? {
                    WebsocketPingOutcome::Sent => {}
                    WebsocketPingOutcome::Interrupted => {
                        return Ok(IngestorBatch::Interrupted {
                            gathered: Vec::new(),
                        });
                    }
                },
                WebsocketRead::Frame(Some(Message::Text(text))) => {
                    let headers = self
                        .connection
                        .as_ref()
                        .verified("the installed connection delivered this frame")
                        .headers
                        .clone();
                    return Ok(IngestorBatch::Messages(vec![
                        WebsocketsConnectionIngestorMessage::new(
                            WebsocketDataFrame::Text(text),
                            headers,
                        ),
                    ]));
                }
                WebsocketRead::Frame(Some(Message::Binary(bytes))) => {
                    let headers = self
                        .connection
                        .as_ref()
                        .verified("the installed connection delivered this frame")
                        .headers
                        .clone();
                    return Ok(IngestorBatch::Messages(vec![
                        WebsocketsConnectionIngestorMessage::new(
                            WebsocketDataFrame::Binary(bytes),
                            headers,
                        ),
                    ]));
                }
                WebsocketRead::Frame(Some(Message::Close(frame))) => {
                    return Err(self.peer_closed(frame).await);
                }
                WebsocketRead::Frame(None) => {
                    self.connection = None;
                    return Err(Self::ended());
                }
                WebsocketRead::Frame(Some(
                    Message::Ping(_) | Message::Pong(_) | Message::Frame(_),
                )) => {}
            }
        }
    }

    async fn acknowledge(&mut self, _positions: &[Self::Position]) -> IngestorResult<()> {
        Ok(())
    }

    async fn reject(&mut self, _positions: &[Self::Position]) -> IngestorResult<()> {
        Ok(())
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::{net::IpAddr, time::Duration};

    use error_stack::FrameKind;
    use nervix_connector::{HostServiceError, NoIngestHeaders};
    use nervix_connector_fake::FakeIngestorHost;
    use nervix_dns::{DnsConfiguration, NameServers};
    use nervix_primitives::net::TcpListener;
    use nervix_test_environment::dns_authority::{DnsAnswer, DnsAuthority};
    use tempfile::TempDir;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use tokio_tungstenite::{WebSocketStream, tungstenite::handshake::derive_accept_key};

    use super::*;

    /// The handle a test resumes and reads an opened ingestor with. An instance takes its node's
    /// resolver, outward TLS policy and signaling protocol when it opens, and nothing after that,
    /// so this node provides none of them.
    pub(super) fn host() -> IngestorHost {
        FakeIngestorHost::default().host()
    }

    #[nervix_primitives::test]
    async fn a_server_that_never_answers_the_upgrade_is_reported_within_connect_timeout() {
        let fixture = DnsFixture::start().await;
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .assured("a loopback TCP port is available");
        let address = listener.local_addr().assured("the listener is bound");
        // Accepts the connection and never answers the upgrade request.
        let silent = nervix_primitives::task::spawn(async move {
            let (held, _) = listener.accept().await.assured("the ingestor connects");
            std::future::pending::<()>().await;
            drop(held);
        });
        let mut entries = endpoint(format!("ws://{address}/socket"));
        entries.push(ClientConfigEntry {
            key: "connect_timeout_ms".to_string(),
            value: "200".to_string(),
        });
        let plan =
            WebsocketsConnectionIngestorPlan::new(entries, WebsocketsUpgradeHeaders::default())
                .assured("the endpoint and deadline are valid");
        let host = fixture.host();
        let mut ingestor = WebsocketsConnectionIngestor::open(plan, &host, 0)
            .await
            .assured("the ingestor opens");
        let failure = timeout(Duration::from_secs(10), ingestor.resume(&host))
            .await
            .assured("connect_timeout_ms bounds the resume")
            .err()
            .assured("a server that never answers cannot be connected");
        let elapsed = failure
            .frames()
            .find_map(|frame| frame.downcast_ref::<nervix_connector::DeadlineElapsed>())
            .assured("the elapsed deadline is the innermost cause");
        assert_eq!(
            elapsed.key,
            &nervix_connector::ClientConfigKey::CONNECT_TIMEOUT
        );
        assert_eq!(elapsed.bound, Duration::from_millis(200));
        assert!(format!("{failure:#}").contains("within connect_timeout_ms 200ms"));
        silent.abort();
    }

    #[nervix_primitives::test]
    async fn an_invalid_connect_timeout_refuses_the_plan() {
        let mut entries = endpoint("ws://127.0.0.1:9/socket".to_string());
        entries.push(ClientConfigEntry {
            key: "connect_timeout_ms".to_string(),
            value: "0".to_string(),
        });
        let error =
            WebsocketsConnectionIngestorPlan::new(entries, WebsocketsUpgradeHeaders::default())
                .err()
                .assured("a zero deadline cannot plan a connection");
        assert!(matches!(
            error.current_context(),
            WebsocketsConnectionIngestorPlanError::Configuration
        ));
    }

    #[nervix_primitives::test]
    async fn an_endpoint_with_user_information_refuses_the_plan() {
        let error = WebsocketsConnectionIngestorPlan::new(
            endpoint("wss://operator:private-password@websocket.nervix.test/events".to_string()),
            WebsocketsUpgradeHeaders::default(),
        )
        .err()
        .assured("the upgrade never sends user information");
        assert!(matches!(
            error.current_context(),
            WebsocketsConnectionIngestorPlanError::Configuration
        ));
        assert_eq!(
            error.downcast_ref::<nervix_models::WebsocketsClientConfigError>(),
            Some(&nervix_models::WebsocketsClientConfigError::EndpointUserInformation)
        );
        assert!(!format!("{error:#}").contains("private-password"));
    }

    #[nervix_primitives::test]
    async fn a_certificate_section_it_cannot_parse_passes_the_statement_and_refuses_the_open() {
        let fixture = DnsFixture::start().await;
        let directory = tempfile::tempdir().assured("a temporary directory can be created");
        let ca_file = directory.path().join("ca.pem");
        std::fs::write(
            &ca_file,
            "-----BEGIN CERTIFICATE-----\n!!!\n-----END CERTIFICATE-----\n",
        )
        .assured("the fixture CA file can be written");
        let mut entries = endpoint("wss://websocket.nervix.test/events".to_string());
        entries.push(ClientConfigEntry {
            key: "tls_ca_file".to_string(),
            value: ca_file.display().to_string(),
        });
        crate::validate_client_configuration(&entries)
            .assured("the file holds a certificate section");
        let plan =
            WebsocketsConnectionIngestorPlan::new(entries, WebsocketsUpgradeHeaders::default())
                .assured("a plan reads no file");
        let failure = WebsocketsConnectionIngestor::open(plan, &fixture.host(), 0)
            .await
            .err()
            .assured("the ingestor cannot add a section it cannot parse to its roots");
        assert!(matches!(
            failure.current_context(),
            IngestorError::Open { .. }
        ));
        assert!(matches!(
            failure.downcast_ref::<nervix_connector::TlsClientConfigError>(),
            Some(nervix_connector::TlsClientConfigError::ParseCaCertificate)
        ));
    }

    #[nervix_primitives::test]
    async fn an_ingestor_on_a_node_without_its_resolver_fails_to_open_and_names_the_resolver() {
        let plan = WebsocketsConnectionIngestorPlan::new(
            endpoint("ws://websocket.nervix.test/events".to_string()),
            WebsocketsUpgradeHeaders::default(),
        )
        .assured("the endpoint is valid");
        let failure = WebsocketsConnectionIngestor::open(plan, &host(), 0)
            .await
            .err()
            .assured("an ingestor that dials by name needs its node's resolver");
        assert_eq!(
            *failure.current_context(),
            IngestorError::Open {
                connector: WEBSOCKETS.keyword()
            }
        );
        assert_eq!(
            failure.downcast_ref::<HostServiceError>(),
            Some(&HostServiceError::DnsNotInstalled)
        );
    }

    /// The host hands a signaling protocol over as the shared value this connector reads. One it
    /// compiled in another representation is refused when the ingestor opens.
    #[nervix_primitives::test]
    async fn a_signaling_protocol_of_another_representation_fails_the_open_with_its_refusal() {
        let fixture = DnsFixture::start().await;
        let plan = WebsocketsConnectionIngestorPlan::new(
            endpoint("ws://websocket.nervix.test/events".to_string()),
            WebsocketsUpgradeHeaders::default(),
        )
        .assured("the endpoint is valid");
        let host = FakeIngestorHost::default()
            .with_dns(fixture.resolver)
            .with_signaling_protocol("a protocol this connector does not read")
            .host();
        let failure = WebsocketsConnectionIngestor::open(plan, &host, 0)
            .await
            .err()
            .assured("the connector reads only the protocol representation it compiles");
        assert_eq!(
            *failure.current_context(),
            IngestorError::Open {
                connector: WEBSOCKETS.keyword()
            }
        );
        assert_eq!(
            failure.downcast_ref::<HostServiceError>(),
            Some(&HostServiceError::SignalingProtocolOfOtherConnector)
        );
    }

    async fn connected_pair() -> (WebsocketsConnectionIngestor, WebSocketStream<TcpStream>) {
        connected_pair_with(Vec::new(), WebsocketsUpgradeHeaders::default()).await
    }

    pub(super) async fn connected_pair_with(
        mut config: Vec<ClientConfigEntry>,
        headers: WebsocketsUpgradeHeaders,
    ) -> (WebsocketsConnectionIngestor, WebSocketStream<TcpStream>) {
        let fixture = DnsFixture::start().await;
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .assured("a loopback TCP port is available");
        let address = listener.local_addr().assured("the listener is bound");
        config.extend(endpoint(format!("ws://{address}/socket")));
        let expected: Vec<_> = headers
            .iter()
            .map(|(name, value)| (name.as_str().to_string(), value.as_str().to_string()))
            .collect();
        let plan =
            WebsocketsConnectionIngestorPlan::new(config, headers).assured("the endpoint is valid");
        let host = fixture.host();
        let mut ingestor = WebsocketsConnectionIngestor::open(plan, &host, 0)
            .await
            .assured("the ingestor opens");
        let server = async {
            let (stream, _) = listener.accept().await.assured("the ingestor connects");
            let verify_upgrade = |request: &tokio_tungstenite::tungstenite::handshake::server::Request, mut response: tokio_tungstenite::tungstenite::handshake::server::Response| {
                for (name, value) in &expected {
                    assert_eq!(request.headers().get(name).assured("the request contains every declared application field").as_bytes(), value.as_bytes());
                }
                response.headers_mut().insert("x-nervix-upgrade", "fixture".parse().assured("fixture is a valid header value"));
                Ok(response)
            };
            tokio_tungstenite::accept_hdr_async(stream, verify_upgrade)
                .await
                .assured("the upgrade succeeds")
        };
        let (resumed, peer) = tokio::join!(ingestor.resume(&host), server);
        assert!(matches!(
            resumed.assured("the ingestor resumes"),
            IngestorResume::Ready
        ));
        (ingestor, peer)
    }

    /// An ingestor whose client runs `signaling` against a loopback listener that has accepted
    /// nothing yet, so the caller plays the peer of the upgrade and of the handshake.
    pub(super) async fn signaling_ingestor(
        mut config: Vec<ClientConfigEntry>,
        signaling: Arc<CompiledSignalingProtocol>,
    ) -> (WebsocketsConnectionIngestor, TcpListener) {
        let fixture = DnsFixture::start().await;
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .assured("a loopback TCP port is available");
        let address = listener.local_addr().assured("the listener is bound");
        config.extend(endpoint(format!("ws://{address}/socket")));
        let plan =
            WebsocketsConnectionIngestorPlan::new(config, WebsocketsUpgradeHeaders::default())
                .assured("the endpoint is valid");
        // The host hands the compiled protocol over as the shared value the connector reads.
        let host = FakeIngestorHost::default()
            .with_dns(fixture.resolver)
            .with_signaling_protocol(signaling)
            .host();
        let ingestor = WebsocketsConnectionIngestor::open(plan, &host, 0)
            .await
            .assured("the ingestor opens");
        (ingestor, listener)
    }

    #[nervix_primitives::test]
    async fn suspension_and_close_exchange_close_frames() {
        use futures_util::{SinkExt as _, StreamExt as _};

        for suspend in [true, false] {
            let (mut ingestor, mut peer) = connected_pair().await;
            let headers = ingestor
                .connection
                .as_ref()
                .assured("the pair is connected")
                .headers
                .clone();
            ingestor
                .pending
                .push_back(WebsocketsConnectionIngestorMessage::new(
                    WebsocketDataFrame::Binary(b"retained".to_vec()),
                    headers,
                ));
            let ending = async {
                if suspend {
                    ingestor.suspend().await
                } else {
                    ingestor.close().await
                }
            };
            let observe = async {
                let frame = peer
                    .next()
                    .await
                    .assured("the peer receives a frame")
                    .assured("the frame is valid");
                assert!(
                    matches!(frame, Message::Close(_)),
                    "expected Close, got {frame:?}"
                );
                match peer.flush().await {
                    Ok(()) | Err(tokio_tungstenite::tungstenite::Error::ConnectionClosed) => {}
                    Err(error) => panic!("the peer could not answer the Close: {error}"),
                }
            };
            let (closed, ()) = tokio::join!(ending, observe);
            closed.assured("the close handshake succeeds");
            assert_eq!(ingestor.pending.len(), usize::from(suspend));
            if suspend {
                let batch = ingestor
                    .next_batch(
                        &host(),
                        IngestorBatchRequest {
                            max_messages: std::num::NonZeroUsize::MIN,
                            batch_timeout: None,
                        },
                        &IngestorReadCancellation::new(),
                    )
                    .await
                    .assured("the suspended ingestor retains its accepted frame");
                let IngestorBatch::Messages(messages) = batch else {
                    panic!("the retained frame is ready before another connection");
                };
                assert_eq!(messages[0].payload(), b"retained");
            }
            assert!(ingestor.needs_resume());
        }
    }

    #[nervix_primitives::test]
    async fn a_cancelled_read_takes_no_frame_and_leaves_the_next_one_to_the_next_read() {
        use futures_util::SinkExt as _;

        let (mut ingestor, mut peer) = connected_pair().await;
        let request = IngestorBatchRequest {
            max_messages: std::num::NonZeroUsize::MIN,
            batch_timeout: None,
        };
        let cancellation = IngestorReadCancellation::new();
        cancellation.cancel();
        let interrupted = ingestor
            .next_batch(&host(), request, &cancellation)
            .await
            .assured("a cancelled read is not a failure");
        let IngestorBatch::Interrupted { gathered } = interrupted else {
            panic!("a read the host cancelled ends as interrupted");
        };
        assert!(gathered.is_empty(), "the peer sent nothing to take");

        peer.send(Message::Text("sent after the cancelled read".into()))
            .await
            .assured("the peer sends a frame");
        let batch = ingestor
            .next_batch(&host(), request, &IngestorReadCancellation::new())
            .await
            .assured("the frame is read");
        let IngestorBatch::Messages(messages) = batch else {
            panic!("the ingestor reads the frame as a batch");
        };
        let message = messages.first().assured("the read returned the frame");
        assert_eq!(message.payload(), b"sent after the cancelled read");
        assert_eq!(messages.len(), 1);
    }

    #[nervix_primitives::test]
    async fn a_peer_close_is_a_transient_read_failure_with_its_status() {
        use futures_util::StreamExt as _;
        use tokio_tungstenite::tungstenite::protocol::{CloseFrame, frame::coding::CloseCode};

        let (mut ingestor, mut peer) = connected_pair().await;
        peer.close(Some(CloseFrame {
            code: CloseCode::Again,
            reason: "fixture restart".into(),
        }))
        .await
        .assured("the peer sends its close");
        let error = ingestor
            .next_batch(
                &host(),
                IngestorBatchRequest {
                    max_messages: std::num::NonZeroUsize::MIN,
                    batch_timeout: None,
                },
                &IngestorReadCancellation::new(),
            )
            .await
            .err()
            .assured("a peer close must reach the host's transient failure path");
        assert!(matches!(
            error.current_context(),
            IngestorError::Read { .. }
        ));
        assert!(format!("{error:#}").contains("1013"));
        assert!(format!("{error:#}").contains("fixture restart"));
        assert!(ingestor.needs_resume());
        let answer = peer
            .next()
            .await
            .assured("the client answers the peer's Close")
            .assured("the closing frame is valid");
        let Message::Close(Some(frame)) = answer else {
            panic!("expected the client's closing answer, got {answer:?}");
        };
        assert_eq!(u16::from(frame.code), 1013);
        assert_eq!(frame.reason, "fixture restart");
    }

    #[nervix_primitives::test]
    async fn a_close_without_a_status_is_a_transient_read_failure() {
        let (mut ingestor, mut peer) = connected_pair().await;
        peer.close(None)
            .await
            .assured("the peer sends an empty Close");
        let error = ingestor
            .next_batch(
                &host(),
                IngestorBatchRequest {
                    max_messages: std::num::NonZeroUsize::MIN,
                    batch_timeout: None,
                },
                &IngestorReadCancellation::new(),
            )
            .await
            .err()
            .assured("an empty Close still requires a paced reconnect");
        assert!(format!("{error:#}").contains("without a status"));
        assert!(ingestor.needs_resume());
    }

    #[nervix_primitives::test]
    async fn a_peer_that_never_answers_close_releases_the_transport_with_a_timeout() {
        for suspend in [true, false] {
            let (mut ingestor, _peer) = connected_pair().await;
            let headers = ingestor
                .connection
                .as_ref()
                .assured("the pair is connected")
                .headers
                .clone();
            ingestor
                .pending
                .push_back(WebsocketsConnectionIngestorMessage::new(
                    WebsocketDataFrame::Binary(b"retained".to_vec()),
                    headers,
                ));
            let result = if suspend {
                timeout(Duration::from_secs(60), ingestor.suspend()).await
            } else {
                timeout(Duration::from_secs(60), ingestor.close()).await
            };
            let error = result
                .assured("ingestor teardown has its own bounded close wait")
                .err()
                .assured("a peer that never reads cannot answer the Close");
            assert!(format!("{error:#}").contains("close handshake"));
            let failure = error
                .downcast_ref::<WebsocketsConnectionIngestorFailure>()
                .assured("the close keeps its typed failure");
            assert!(
                matches!(
                    failure,
                    WebsocketsConnectionIngestorFailure::CloseTimeout { budget }
                        if *budget == WEBSOCKETS_CONTROL_FRAME_BUDGET
                ),
                "unexpected close failure: {failure}"
            );
            assert!(
                error.contains::<Elapsed>(),
                "the timer's expiry stays attached"
            );
            assert_eq!(
                deepest_context(&error),
                Some(failure.to_string()),
                "the budget, not the bare expiry, is the deepest cause"
            );
            assert_eq!(ingestor.pending.len(), usize::from(suspend));
            if suspend {
                let batch = ingestor
                    .next_batch(
                        &host(),
                        IngestorBatchRequest {
                            max_messages: std::num::NonZeroUsize::MIN,
                            batch_timeout: None,
                        },
                        &IngestorReadCancellation::new(),
                    )
                    .await
                    .assured("a failed closing wait keeps the suspended ingestor's accepted frame");
                let IngestorBatch::Messages(messages) = batch else {
                    panic!("the retained frame is ready before another connection");
                };
                assert_eq!(messages[0].payload(), b"retained");
            }
            assert!(ingestor.needs_resume());
        }
    }

    #[nervix_primitives::test]
    async fn a_cancelled_close_releases_the_transport_and_clears_pending_payloads() {
        let (mut ingestor, _peer) = connected_pair().await;
        let headers = ingestor
            .connection
            .as_ref()
            .assured("the pair is connected")
            .headers
            .clone();
        ingestor
            .pending
            .push_back(WebsocketsConnectionIngestorMessage::new(
                WebsocketDataFrame::Binary(b"retained".to_vec()),
                headers,
            ));
        assert!(
            timeout(Duration::from_millis(1), ingestor.close())
                .await
                .is_err()
        );
        assert!(ingestor.needs_resume());
        assert!(ingestor.pending.is_empty());
    }

    #[nervix_primitives::test]
    async fn a_failed_read_preserves_its_typed_transport_cause() {
        let (mut ingestor, peer) = connected_pair().await;
        drop(peer);
        let error = ingestor
            .next_batch(
                &host(),
                IngestorBatchRequest {
                    max_messages: std::num::NonZeroUsize::MIN,
                    batch_timeout: None,
                },
                &IngestorReadCancellation::new(),
            )
            .await
            .err()
            .assured("TCP ended without the closing handshake");
        assert!(
            error
                .downcast_ref::<tokio_tungstenite::tungstenite::Error>()
                .is_some()
        );
        assert!(ingestor.needs_resume());
    }

    /// The deepest context of `error`: the cause an ingestor's status shows.
    fn deepest_context<C>(error: &Report<C>) -> Option<String> {
        let mut deepest = None;
        for frame in error.frames() {
            if let FrameKind::Context(context) = frame.kind() {
                deepest = Some(context.to_string());
            }
        }
        deepest
    }

    /// An ingestor opened against an endpoint it has not connected to.
    async fn unconnected() -> (WebsocketsConnectionIngestor, DnsFixture) {
        let fixture = DnsFixture::start().await;
        let plan = WebsocketsConnectionIngestorPlan::new(
            endpoint("ws://websocket.nervix.test/events".to_string()),
            WebsocketsUpgradeHeaders::default(),
        )
        .assured("the endpoint is valid");
        let ingestor = WebsocketsConnectionIngestor::open(plan, &fixture.host(), 0)
            .await
            .assured("the ingestor opens");
        (ingestor, fixture)
    }

    fn one_message() -> IngestorBatchRequest {
        IngestorBatchRequest {
            max_messages: std::num::NonZeroUsize::MIN,
            batch_timeout: None,
        }
    }

    #[nervix_primitives::test]
    async fn a_ping_the_transport_did_not_take_in_time_names_its_budget_as_the_deepest_cause() {
        let elapsed = timeout(Duration::ZERO, std::future::pending::<()>())
            .await
            .err()
            .assured("a future that never finishes outlasts no time at all");

        let error = WebsocketsConnectionIngestor::ping_timed_out(elapsed);

        assert!(matches!(
            error.current_context(),
            IngestorError::Read { .. }
        ));
        assert!(
            error.contains::<Elapsed>(),
            "the timer's expiry stays attached"
        );
        assert_eq!(
            deepest_context(&error),
            Some(format!(
                "WebSocket ping could not be written within {WEBSOCKETS_CONTROL_FRAME_BUDGET:?}"
            )),
            "the budget, not the bare expiry, is the deepest cause"
        );
    }

    #[nervix_primitives::test]
    async fn a_read_before_any_connection_asks_the_host_for_a_resume() {
        let (mut ingestor, _fixture) = unconnected().await;

        let batch = ingestor
            .next_batch(&host(), one_message(), &IngestorReadCancellation::new())
            .await
            .assured("a read without a connection is no failure");

        assert!(
            matches!(batch, IngestorBatch::ResumeRequired),
            "the host resumes an ingestor that holds no connection before it reads"
        );
    }

    #[nervix_primitives::test]
    async fn closing_an_ingestor_without_a_connection_drops_what_it_held() {
        let (mut ingestor, _fixture) = unconnected().await;
        let headers = Arc::new(RetainedIngestHeaders::capture(&NoIngestHeaders));
        ingestor
            .pending
            .push_back(WebsocketsConnectionIngestorMessage::new(
                WebsocketDataFrame::Text("accepted while signaling".to_string()),
                headers,
            ));

        ingestor
            .close()
            .await
            .assured("a close without a connection has no handshake to fail");

        assert!(ingestor.pending.is_empty());
        assert!(ingestor.needs_resume());
    }

    #[nervix_primitives::test]
    async fn a_close_whose_transport_failed_keeps_the_drivers_cause() {
        let (mut ingestor, peer) = connected_pair().await;
        drop(peer);

        let error = ingestor
            .close()
            .await
            .err()
            .assured("a peer that is gone cannot finish the close handshake");

        assert!(matches!(
            error.current_context(),
            IngestorError::Close { .. }
        ));
        assert!(
            matches!(
                error.downcast_ref::<WebsocketsConnectionIngestorFailure>(),
                Some(WebsocketsConnectionIngestorFailure::CloseTransport)
            ),
            "unexpected close failure: {error:#}"
        );
        assert!(
            error
                .downcast_ref::<tokio_tungstenite::tungstenite::Error>()
                .is_some(),
            "the driver's failure is the cause beneath: {error:#}"
        );
        assert!(ingestor.needs_resume());
    }

    #[nervix_primitives::test]
    async fn a_read_passes_over_a_pong_to_the_data_frame_after_it() {
        use futures_util::SinkExt as _;

        let (mut ingestor, mut peer) = connected_pair().await;
        peer.send(Message::Pong(b"unsolicited".to_vec()))
            .await
            .assured("the peer sends a pong");
        peer.send(Message::Text("after the pong".into()))
            .await
            .assured("the peer sends a frame");

        let batch = ingestor
            .next_batch(&host(), one_message(), &IngestorReadCancellation::new())
            .await
            .assured("a pong is no failure");

        let IngestorBatch::Messages(messages) = batch else {
            panic!("the read returns the data frame after the pong");
        };
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].payload(), b"after the pong");
    }

    pub(super) struct DnsFixture {
        authority: DnsAuthority,
        resolver: DnsResolver,
        _files: TempDir,
    }

    impl DnsFixture {
        pub(super) async fn start() -> Self {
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
            std::fs::write(&hosts_file, "").assured("the fixture hosts file can be written");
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

        pub(super) fn answer(&self, addresses: Vec<IpAddr>) {
            self.authority.set(
                "websocket.nervix.test",
                DnsAnswer::Addresses {
                    addresses,
                    ttl: Duration::from_secs(1),
                },
            );
        }

        /// The handle of one ingestor on a node whose resolver is this fixture's, with the default
        /// outward TLS policy and no signaling protocol.
        pub(super) fn host(&self) -> IngestorHost {
            FakeIngestorHost::default()
                .with_dns(self.resolver.clone())
                .host()
        }
    }

    pub(super) fn endpoint(value: String) -> Vec<ClientConfigEntry> {
        vec![ClientConfigEntry {
            key: "endpoint".to_string(),
            value,
        }]
    }

    #[nervix_primitives::test]
    async fn resume_tries_the_next_address_and_preserves_host_path_and_query() {
        let fixture = DnsFixture::start().await;
        let listener = TcpListener::bind("127.0.8.2:0")
            .await
            .assured("a loopback TCP port is available");
        let port = listener
            .local_addr()
            .assured("the listener is bound")
            .port();
        fixture.answer(vec![
            "127.0.8.1".parse().assured("literal IPv4 address"),
            "127.0.8.2".parse().assured("literal IPv4 address"),
        ]);
        let endpoint_url = format!("ws://websocket.nervix.test:{port}/socket/path?item=42");
        let plan = WebsocketsConnectionIngestorPlan::new(
            endpoint(endpoint_url),
            WebsocketsUpgradeHeaders::default(),
        )
        .assured("the WebSocket endpoint is valid");
        let host = fixture.host();
        let server = nervix_primitives::task::spawn(async move {
            let (mut stream, _) = listener
                .accept()
                .await
                .assured("the second DNS answer was dialled");
            let mut bytes = Vec::new();
            while !bytes.windows(4).any(|window| window == b"\r\n\r\n") {
                let mut chunk = [0_u8; 4096];
                let count = stream
                    .read(&mut chunk)
                    .await
                    .assured("the client sends an upgrade request");
                assert!(count > 0 && bytes.len() < 8192);
                bytes.extend_from_slice(&chunk[..count]);
            }
            let request = std::str::from_utf8(&bytes).assured("HTTP headers are ASCII");
            let path = request
                .lines()
                .next()
                .assured("the request has a start line")
                .split_whitespace()
                .nth(1)
                .assured("the start line includes a path")
                .to_string();
            let header = |name: &str| {
                request
                    .lines()
                    .find_map(|line| {
                        line.split_once(':').and_then(|(key, value)| {
                            key.eq_ignore_ascii_case(name).then_some(value.trim())
                        })
                    })
                    .assured("the upgrade request includes the required header")
            };
            let authority = header("Host").to_string();
            let accept = derive_accept_key(header("Sec-WebSocket-Key").as_bytes());
            stream
                .write_all(
                    format!(
                        "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: \
                         Upgrade\r\nSec-WebSocket-Accept: {accept}\r\n\r\n"
                    )
                    .as_bytes(),
                )
                .await
                .assured("the upgrade response is sent");
            (authority, path)
        });
        let mut ingestor = WebsocketsConnectionIngestor::open(plan, &host, 0)
            .await
            .assured("the ingestor can open");
        assert!(matches!(
            ingestor
                .resume(&host)
                .await
                .assured("the second address is reachable"),
            IngestorResume::Ready
        ));
        let (authority, path) = server.await.assured("the server task completes");
        assert_eq!(authority, format!("websocket.nervix.test:{port}"));
        assert_eq!(path, "/socket/path?item=42");
        assert!(fixture.authority.questions_for("websocket.nervix.test") > 0);
    }

    /// Accepts one upgrade and answers its subprotocol offer with `answer`, reporting the offer
    /// it read and the server side of the upgrade, which a refusing client ends at once.
    async fn answer_subprotocol(
        listener: &TcpListener,
        answer: Option<&'static str>,
    ) -> (
        Option<String>,
        Result<WebSocketStream<TcpStream>, tokio_tungstenite::tungstenite::Error>,
    ) {
        let (stream, _) = listener.accept().await.assured("the ingestor connects");
        let mut offer = None;
        let answer_upgrade = |request: &tokio_tungstenite::tungstenite::handshake::server::Request,
                              mut response: tokio_tungstenite::tungstenite::handshake::server::Response| {
            if let Some(value) = request.headers().get("sec-websocket-protocol") {
                let value = value.to_str().assured("the validated offer is visible ASCII");
                offer = Some(value.to_string());
            }
            if let Some(protocol) = answer {
                response.headers_mut().insert(
                    "sec-websocket-protocol",
                    protocol.parse().assured("the scripted answer is a header value"),
                );
            }
            Ok(response)
        };
        let upgraded = tokio_tungstenite::accept_hdr_async(stream, answer_upgrade).await;
        (offer, upgraded)
    }

    fn offering(offer: &str) -> WebsocketsUpgradeHeaders {
        WebsocketsUpgradeHeaders::parse(&[nervix_models::WebsocketsUpgradeHeader {
            name: "Sec-WebSocket-Protocol".to_string(),
            value: offer.to_string(),
        }])
        .assured("the offer lists unique subprotocol tokens")
    }

    #[nervix_primitives::test]
    async fn the_selected_subprotocol_reaches_every_message_header_snapshot() {
        use futures_util::SinkExt as _;

        let fixture = DnsFixture::start().await;
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .assured("a loopback TCP port is available");
        let address = listener.local_addr().assured("the listener is bound");
        let plan = WebsocketsConnectionIngestorPlan::new(
            endpoint(format!("ws://{address}/socket")),
            offering("v2.events, v1.events"),
        )
        .assured("the endpoint is valid");
        let host = fixture.host();
        let mut ingestor = WebsocketsConnectionIngestor::open(plan, &host, 0)
            .await
            .assured("the ingestor opens");
        let (resumed, (offer, upgraded)) = tokio::join!(
            ingestor.resume(&host),
            answer_subprotocol(&listener, Some("v1.events"))
        );
        assert!(matches!(
            resumed.assured("the peer selected an offered subprotocol"),
            IngestorResume::Ready
        ));
        // The offer is written as its tokens joined by commas alone.
        assert_eq!(offer.as_deref(), Some("v2.events,v1.events"));
        let mut peer = upgraded.assured("the upgrade succeeds");
        peer.send(Message::Text("payload".to_string()))
            .await
            .assured("the peer sends a data frame");
        let batch = ingestor
            .next_batch(
                &host,
                IngestorBatchRequest {
                    max_messages: std::num::NonZeroUsize::MIN,
                    batch_timeout: None,
                },
                &IngestorReadCancellation::new(),
            )
            .await
            .assured("the data frame is read");
        let IngestorBatch::Messages(messages) = batch else {
            panic!("the peer delivered a data frame");
        };
        let message = messages.first().assured("the read returned the frame");
        let mut selected = Vec::new();
        message.headers().visit(&mut |name, value| {
            if name == "sec-websocket-protocol" {
                selected.push(value.to_string());
            }
        });
        assert_eq!(selected, ["v1.events"]);
    }

    #[nervix_primitives::test]
    async fn an_answer_that_contradicts_the_offer_fails_resume_with_its_typed_refusal() {
        struct Case {
            offer: Option<&'static str>,
            answer: Option<&'static str>,
            refusal: SubProtocolError,
        }
        for case in [
            Case {
                offer: Some("v2.events, v1.events"),
                answer: Some("v3.events"),
                refusal: SubProtocolError::InvalidSubProtocol,
            },
            Case {
                offer: Some("v2.events, v1.events"),
                answer: None,
                refusal: SubProtocolError::NoSubProtocol,
            },
            Case {
                offer: None,
                answer: Some("v1.events"),
                refusal: SubProtocolError::ServerSentSubProtocolNoneRequested,
            },
        ] {
            let fixture = DnsFixture::start().await;
            let listener = TcpListener::bind("127.0.0.1:0")
                .await
                .assured("a loopback TCP port is available");
            let address = listener.local_addr().assured("the listener is bound");
            let headers = match case.offer {
                Some(offer) => offering(offer),
                None => WebsocketsUpgradeHeaders::default(),
            };
            let plan = WebsocketsConnectionIngestorPlan::new(
                endpoint(format!("ws://{address}/socket")),
                headers,
            )
            .assured("the endpoint is valid");
            let host = fixture.host();
            let mut ingestor = WebsocketsConnectionIngestor::open(plan, &host, 0)
                .await
                .assured("the ingestor opens");
            let (resumed, _) = tokio::join!(
                ingestor.resume(&host),
                answer_subprotocol(&listener, case.answer)
            );
            let failure = resumed
                .err()
                .assured("an answer that contradicts the request fails the connection");
            assert!(matches!(
                failure.current_context(),
                IngestorError::Resume { .. }
            ));
            let reported = failure
                .frames()
                .find_map(|frame| frame.downcast_ref::<WebsocketsConnectionIngestorFailure>())
                .assured("the typed refusal is the resume failure's cause");
            let expected = WebsocketsConnectionIngestorFailure::from(case.refusal);
            assert_eq!(
                std::mem::discriminant(reported),
                std::mem::discriminant(&expected)
            );
            assert_eq!(
                failure
                    .frames()
                    .find_map(|frame| frame.downcast_ref::<SubProtocolError>()),
                Some(&case.refusal),
                "the transport's refusal stays attached for typed inspection"
            );
            // An offer can carry a credential, so the refusal never prints it.
            assert!(!format!("{failure:#}").contains("events"));
            assert!(
                ingestor.needs_resume(),
                "a refused upgrade installs no connection"
            );
        }
    }

    #[nervix_primitives::test]
    async fn a_refused_offer_tries_no_further_address() {
        let fixture = DnsFixture::start().await;
        let refusing = TcpListener::bind("127.0.8.3:0")
            .await
            .assured("a loopback TCP port is available");
        let port = refusing
            .local_addr()
            .assured("the listener is bound")
            .port();
        // The second address would select an offered subprotocol, so dialling it would connect.
        let accepting = TcpListener::bind(std::net::SocketAddr::from(([127, 0, 8, 4], port)))
            .await
            .assured("the same port is available on a second loopback address");
        fixture.answer(vec![
            "127.0.8.3".parse().assured("literal IPv4 address"),
            "127.0.8.4".parse().assured("literal IPv4 address"),
        ]);
        let plan = WebsocketsConnectionIngestorPlan::new(
            endpoint(format!("ws://websocket.nervix.test:{port}/socket")),
            offering("v1.events"),
        )
        .assured("the WebSocket endpoint is valid");
        let host = fixture.host();
        let mut ingestor = WebsocketsConnectionIngestor::open(plan, &host, 0)
            .await
            .assured("the ingestor opens");
        let (resumed, _) = tokio::join!(
            ingestor.resume(&host),
            answer_subprotocol(&refusing, Some("v2.events"))
        );
        let failure = resumed.err().assured("the first address refused the offer");
        assert!(matches!(
            failure
                .frames()
                .find_map(|frame| frame.downcast_ref::<WebsocketsConnectionIngestorFailure>()),
            Some(WebsocketsConnectionIngestorFailure::SubprotocolNotOffered)
        ));
        let dialled = timeout(Duration::from_millis(200), accepting.accept()).await;
        assert!(
            dialled.is_err(),
            "the endpoint refused the offer, so the second address is never dialled"
        );
    }

    #[nervix_primitives::test]
    async fn resume_connects_to_a_literal_ipv6_endpoint_without_a_dns_question() {
        let fixture = DnsFixture::start().await;
        let listener = TcpListener::bind("[::1]:0")
            .await
            .assured("the IPv6 loopback address is available");
        let address = listener.local_addr().assured("the listener is bound");
        let plan = WebsocketsConnectionIngestorPlan::new(
            endpoint(format!("ws://{address}/socket")),
            WebsocketsUpgradeHeaders::default(),
        )
        .assured("the literal IPv6 endpoint is valid");
        let host = fixture.host();
        let server = nervix_primitives::task::spawn(async move {
            let (stream, _) = listener
                .accept()
                .await
                .assured("the literal address was dialled");
            let socket = tokio_tungstenite::accept_async(stream)
                .await
                .assured("the WebSocket upgrade succeeds");
            drop(socket);
        });
        let mut ingestor = WebsocketsConnectionIngestor::open(plan, &host, 0)
            .await
            .assured("the ingestor can open");
        assert!(matches!(
            ingestor
                .resume(&host)
                .await
                .assured("the IPv6 endpoint is reachable"),
            IngestorResume::Ready
        ));
        server.await.assured("the server task completes");
        assert_eq!(fixture.authority.total_questions(), 0);
    }

    #[nervix_primitives::test]
    async fn ingestor_plan_uses_url_default_ports_and_rejects_other_schemes() {
        for (url, port, requires_tls) in [
            ("ws://websocket.nervix.test/path", 80, false),
            ("wss://websocket.nervix.test/path", 443, true),
        ] {
            let plan = WebsocketsConnectionIngestorPlan::new(
                endpoint(url.to_string()),
                WebsocketsUpgradeHeaders::default(),
            )
            .assured("the WebSocket URL is valid");
            assert_eq!(plan.endpoint.port, port);
            assert_eq!(plan.endpoint.requires_tls, requires_tls);
            assert_eq!(plan.endpoint.raw, url);
        }
        let error = WebsocketsConnectionIngestorPlan::new(
            endpoint("http://websocket.nervix.test/path".to_string()),
            WebsocketsUpgradeHeaders::default(),
        )
        .err()
        .assured("HTTP is not a WebSocket endpoint");
        assert!(matches!(
            error.current_context(),
            WebsocketsConnectionIngestorPlanError::Configuration
        ));
    }
}

#[cfg(test)]
mod connection_tests;

#[cfg(test)]
mod failed_handshake_tests;

#[cfg(test)]
mod opening_tests;

#[cfg(test)]
mod outcomes_tests;

#[cfg(test)]
mod outgoing_tests;
