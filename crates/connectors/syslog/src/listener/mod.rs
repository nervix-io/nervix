//! Syslog listener ingestor transport.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Binding and rebinding UDP, TCP and TLS sockets during `resume`, accepted connection
//!   deadlines, bounded frame intake, RFC 6587 stream framing, peer metadata, and reporting an
//!   oversized datagram to the host.
//! - **Depends on.** The ingestor contract for the node's bind address, buffer accounting and TLS
//!   policy, typed Syslog vocabulary and local settings, this crate's TLS and peer metadata helpers,
//!   `nervix-primitives` for sockets and execution primitives, `tokio` I/O traits, `tokio-rustls`,
//!   `bytes`, `memchr`, `async-trait`, `error-stack`, `meticulous`, `thiserror` and `tracing`.
//!   The test harness can also supply an accept fault channel.
//! - **Must not know.** Host placement, retry or quiesce policy, runtime collectors, relays,
//!   branches, registry state, or Plexus.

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
        executor,
        listener,
        tls_policy,
        reason = "the Syslog listener binds its node's address, uses its TLS policy and reports \
                  the framing allocations it owns"
    )
)]

use std::{net::SocketAddr, num::NonZeroUsize};

use async_trait::async_trait;
use bytes::{BufMut as _, buf::Limit};
use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector::{
    BrokerIngestorConnector, ClientConfigReader, ConfiguredDeadline, ConnectorDeclarations,
    ConnectorDefinedNames, HeldBytes, HeldLine, IngestMessageHeaders, IngestMetadataRow,
    IngestRowHeaders, IngestTransportPosition, IngestorBatch, IngestorBatchRequest,
    IngestorConnector, IngestorError, IngestorHost, IngestorMessage, IngestorReadCancellation,
    IngestorResult, IngestorResume, NoIngestHeaders,
};
use nervix_connector_syslog_declarations as syslog_decl;
use nervix_models::{
    ClientConfigEntry, SYSLOG_COMPLETED_FRAMES, SYSLOG_DATAGRAMS, SYSLOG_FRAME_ASSEMBLY,
    SYSLOG_FRAME_LIMITS, SyslogFraming, SyslogListenerClient, SyslogListenerTransport,
};
use nervix_primitives::{
    net::{TcpListener, TcpStream, UdpSocket},
    sync::{Semaphore, StdArc, mpsc, watch},
    task::JoinSet,
    time::timeout,
};
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio_rustls::{TlsAcceptor, server::TlsStream};
use tracing::debug;

use crate::config::{SyslogConfigError, tls_server_config};

mod metadata;
use metadata::SyslogPeer;

#[cfg(feature = "testing")]
mod listener_faults;
#[cfg(feature = "testing")]
pub use listener_faults::SyslogListenerFault;
#[cfg(feature = "testing")]
use listener_faults::{ConfiguredListenerFaults, ConfiguredStreamAccept};

/// The listener fault capability has a stable slot in plans and ingestors. Ordinary builds keep
/// only this zero-sized marker; testing builds own the injector in the testing module.
#[cfg(not(feature = "testing"))]
#[derive(Clone, Default)]
struct ConfiguredListenerFaults {
    _marker: (),
}

#[cfg(not(feature = "testing"))]
impl ConfiguredListenerFaults {
    fn stream_accept(&self, _bind_addr: SocketAddr) -> ConfiguredStreamAccept {
        ConfiguredStreamAccept { _marker: () }
    }
}

#[cfg(not(feature = "testing"))]
struct ConfiguredStreamAccept {
    _marker: (),
}

#[cfg(not(feature = "testing"))]
impl ConfiguredStreamAccept {
    async fn accept(
        &mut self,
        listener: &TcpListener,
    ) -> error_stack::Result<(TcpStream, std::net::SocketAddr), SyslogListenerError> {
        listener
            .accept()
            .await
            .map_err(|source| Report::new(SyslogListenerError::StreamAccept { source }))
    }
}

mod settings;
pub use settings::{
    SyslogIntakeQueueCapacity, SyslogListenerSettings, SyslogListenerSettingsError,
    SyslogReadChunkBytes,
};

/// What one Syslog listener ingestor binds and reads with, from its typed plan.
///
/// The address the listener binds on its node and the outward TLS policy a TLS listener's
/// handshakes take reach the ingestor through its host handle.
#[derive(Clone)]
pub struct SyslogListenerIngestorPlan {
    settings: SyslogListenerSettings,
    client: SyslogListenerClient,
    listener_faults: ConfiguredListenerFaults,
    connections: ConnectionDeadlines,
}

impl SyslogListenerIngestorPlan {
    pub fn new(
        entries: Vec<ClientConfigEntry>,
        settings: SyslogListenerSettings,
    ) -> error_stack::Result<Self, SyslogConfigError> {
        let client =
            SyslogListenerClient::read(&entries).change_context(SyslogConfigError::Client)?;
        let reader = ClientConfigReader::for_connector::<syslog_decl::SyslogDeclarations>(&entries);
        let connections = ConnectionDeadlines::read(reader)?;
        Ok(Self {
            settings,
            client,
            listener_faults: ConfiguredListenerFaults::default(),
            connections,
        })
    }

    #[cfg(feature = "testing")]
    pub fn with_listener_faults(
        mut self,
        faults: watch::Sender<Option<SyslogListenerFault>>,
    ) -> Self {
        self.listener_faults = ConfiguredListenerFaults::new(faults);
        self
    }
}

/// What ends the waits of a connection a stream listener accepted, as the listener's client sets
/// them.
#[derive(Debug, Clone, Copy)]
struct ConnectionDeadlines {
    /// The client's `connect_timeout_ms`, 30 seconds where it leaves the key out. A TLS listener
    /// bounds its handshake with each connection by it; a TCP listener performs no handshake, and
    /// its client cannot set the key.
    handshake: ConfiguredDeadline,
    /// The client's `idle_timeout_ms`, which closes a connection that sends nothing for that long
    /// while the listener waits to read from it, where the client sets one.
    idle: Option<ConfiguredDeadline>,
}

impl ConnectionDeadlines {
    fn read(reader: ClientConfigReader<'_>) -> error_stack::Result<Self, SyslogConfigError> {
        let handshake = ConfiguredDeadline::connect(reader)
            .change_context(SyslogConfigError::InvalidDeadline)?;
        let idle =
            ConfiguredDeadline::idle(reader).change_context(SyslogConfigError::InvalidDeadline)?;
        Ok(Self { handshake, idle })
    }
}

pub struct SyslogListenerIngestorMessage {
    payload: Vec<u8>,
    peer: SyslogPeer,
    position: (),
    headers: NoIngestHeaders,
}

impl SyslogListenerIngestorMessage {
    fn new(payload: Vec<u8>, peer: SyslogPeer) -> Self {
        Self {
            payload,
            peer,
            position: (),
            headers: NoIngestHeaders,
        }
    }
}

impl IngestorMessage for SyslogListenerIngestorMessage {
    type Position = ();

    fn payload(&self) -> &[u8] {
        &self.payload
    }

    fn position(&self) -> &Self::Position {
        &self.position
    }

    fn headers(&self) -> &dyn IngestMessageHeaders {
        &self.headers
    }

    fn metadata(&self) -> IngestMetadataRow<'_> {
        IngestMetadataRow {
            fields: self,
            headers: IngestRowHeaders::NONE,
            position: Some(IngestTransportPosition::Syslog {
                peer: self.peer.address(),
            }),
        }
    }
}

impl nervix_connector::IngestMessageMetadata for SyslogListenerIngestorMessage {
    fn payload_bytes(&self) -> usize {
        self.payload.len()
    }

    fn visit_metadata(&self, values: &mut dyn nervix_connector::IngestMetadataValues) {
        self.peer.visit_metadata(values);
    }
}

struct ReceivedSyslogFrame {
    payload: Vec<u8>,
    peer: SyslogPeer,
    _held: Option<HeldBytes>,
}

impl ReceivedSyslogFrame {
    /// The queue's charge ends here. The host counts the payload after handoff.
    fn into_message(self) -> SyslogListenerIngestorMessage {
        SyslogListenerIngestorMessage::new(self.payload, self.peer)
    }
}

/// What one receive took from a listener's transport.
enum SyslogReceived {
    Message(SyslogListenerIngestorMessage),
    /// A datagram larger than `max_message_size`, which the listener dropped.
    OversizedDatagram,
}

enum SyslogListener {
    Udp(SyslogUdpListener),
    Stream(SyslogStreamListener),
}

struct SyslogUdpListener {
    socket: UdpSocket,
    datagram: Vec<u8>,
    _datagram_held: Option<HeldBytes>,
}

/// Where the listener counts each buffer its entity declares as measured.
#[derive(Debug, Clone, Default)]
struct SyslogBufferMemory {
    datagrams: Option<HeldLine>,
    frame_assembly: Option<HeldLine>,
    completed_frames: Option<HeldLine>,
}

impl SyslogBufferMemory {
    fn of(host: &IngestorHost) -> Self {
        Self {
            datagrams: host.held_buffer_line(SYSLOG_DATAGRAMS),
            frame_assembly: host.held_buffer_line(SYSLOG_FRAME_ASSEMBLY),
            completed_frames: host.held_buffer_line(SYSLOG_COMPLETED_FRAMES),
        }
    }
}

struct SyslogStreamListener {
    read_chunk_bytes: usize,
    buffer_memory: SyslogBufferMemory,
    /// An accept failure retires only this socket; established connection tasks and queued
    /// frames remain owned by the same ingestor until resume rebinds it.
    listener: Option<TcpListener>,
    frame_tx: mpsc::Sender<ReceivedSyslogFrame>,
    frame_rx: mpsc::Receiver<ReceivedSyslogFrame>,
    connections: JoinSet<error_stack::Result<(), SyslogConnectionError>>,
    /// One permit for each connection the listener holds, as many as its client's
    /// `max_connections`. A connection beyond them is accepted and closed at once.
    connection_permits: StdArc<Semaphore>,
    paused: watch::Sender<bool>,
    accept: ConfiguredStreamAccept,
}

pub struct SyslogListenerIngestor {
    settings: SyslogListenerSettings,
    buffer_memory: SyslogBufferMemory,
    client: SyslogListenerClient,
    bind_addr: SocketAddr,
    connections: ConnectionDeadlines,
    tls_acceptor: Option<TlsAcceptor>,
    listener: Option<SyslogListener>,
    listener_faults: ConfiguredListenerFaults,
}

#[derive(Debug, Error)]
enum SyslogListenerError {
    #[error("Syslog {transport} bind '{addr}' failed")]
    Bind {
        transport: &'static str,
        addr: SocketAddr,
        #[source]
        source: std::io::Error,
    },
    #[error("Syslog UDP listener receive failed")]
    UdpReceive {
        #[source]
        source: std::io::Error,
    },
    #[error("Syslog stream listener accept failed")]
    StreamAccept {
        #[source]
        source: std::io::Error,
    },
    #[error("Syslog stream intake queue closed")]
    IntakeQueueClosed,
}

#[derive(Debug, Error)]
enum SyslogConnectionError {
    #[error("TLS handshake failed")]
    TlsHandshake {
        #[source]
        source: std::io::Error,
    },
    #[error("verified TLS client certificate subject cannot be decoded")]
    TlsPeerCertificate,
    /// A wait of the connection ran out of the deadline a client key sets, which the frame beneath
    /// names: its TLS handshake, or its next bytes.
    #[error("connection ran out of its deadline")]
    Deadline,
    #[error("stream read failed")]
    StreamRead {
        #[source]
        source: std::io::Error,
    },
    #[error("connection ended with an incomplete Syslog frame")]
    IncompleteFrame,
    #[error("invalid Syslog stream frame")]
    Frame,
}

/// Why a connection's byte stream is not RFC 6587 framing the listener accepts.
#[derive(Debug, Error)]
pub enum SyslogFrameError {
    #[error("malformed Syslog octet-counting length prefix")]
    MalformedOctetCount,
    #[error("malformed Syslog octet count")]
    InvalidOctetCount {
        #[source]
        source: std::num::ParseIntError,
    },
    #[error("Syslog octet count {length} exceeds max_message_size {maximum}")]
    OversizedOctetCount {
        length: usize,
        maximum: NonZeroUsize,
    },
    #[error("Syslog non-transparent frame exceeds max_message_size {maximum}")]
    OversizedNonTransparentFrame { maximum: NonZeroUsize },
    #[error("Syslog stream frame exceeds max_message_size {maximum}")]
    OversizedBufferedFrame { maximum: NonZeroUsize },
    #[error("Syslog stream frame is not octet-counted")]
    NonOctetFrame,
}

impl ConnectorDeclarations for SyslogListenerIngestor {
    const DEFINED_NAMES: ConnectorDefinedNames = syslog_decl::SyslogDeclarations::DEFINED_NAMES;
}

#[async_trait]
impl IngestorConnector for SyslogListenerIngestor {
    const KIND: nervix_models::IngestorEntityKind =
        nervix_models::IngestorEntityKind::Syslog(nervix_models::SyslogIngestorEntity::Listener);

    type Plan = SyslogListenerIngestorPlan;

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
            let tls_acceptor = match &plan.client.transport {
                SyslogListenerTransport::Tls { files, .. } => {
                    let config = tls_server_config(files, &host.tls_policy()).change_context(
                        IngestorError::Open {
                            connector: Self::connector_name(),
                        },
                    )?;
                    Some(TlsAcceptor::from(config))
                }
                SyslogListenerTransport::Udp | SyslogListenerTransport::Tcp { .. } => None,
            };
            let bind_addr = host.listener_bind_addr(plan.client.bind);
            Ok(Self {
                client: plan.client,
                bind_addr,
                settings: plan.settings,
                buffer_memory: SyslogBufferMemory::of(host),
                connections: plan.connections,
                tls_acceptor,
                listener: None,
                listener_faults: plan.listener_faults,
            })
        }
    }

    fn needs_resume(&mut self) -> bool {
        match self.listener.as_ref() {
            None => true,
            Some(SyslogListener::Stream(listener)) => listener.listener.is_none(),
            Some(SyslogListener::Udp(_)) => false,
        }
    }

    async fn suspend(&mut self) -> IngestorResult<()> {
        if let Some(SyslogListener::Stream(listener)) = self.listener.as_mut() {
            listener.paused.send_replace(true);
        }
        Ok(())
    }

    async fn resume(&mut self, _host: &IngestorHost) -> IngestorResult<IngestorResume> {
        if let Some(listener) = self.listener.as_mut() {
            if let SyslogListener::Stream(listener) = listener {
                if listener.listener.is_none() {
                    let socket = TcpListener::bind(self.bind_addr).await.map_err(|source| {
                        Report::new(SyslogListenerError::Bind {
                            transport: "stream",
                            addr: self.bind_addr,
                            source,
                        })
                        .change_context(IngestorError::Resume {
                            connector: Self::connector_name(),
                        })
                    })?;
                    listener.listener = Some(socket);
                }
                listener.paused.send_replace(false);
            }
            return Ok(IngestorResume::Ready);
        }
        let listener = self
            .bind_listener()
            .await
            .change_context(IngestorError::Resume {
                connector: Self::connector_name(),
            })?;
        self.listener = Some(listener);
        Ok(IngestorResume::Ready)
    }

    async fn close(&mut self) -> IngestorResult<()> {
        self.drop_listener();
        Ok(())
    }
}

#[async_trait]
impl BrokerIngestorConnector for SyslogListenerIngestor {
    type Message = SyslogListenerIngestorMessage;
    type Position = ();

    async fn next_batch(
        &mut self,
        _host: &IngestorHost,
        _request: IngestorBatchRequest,
        cancellation: &IngestorReadCancellation,
    ) -> IngestorResult<IngestorBatch<Self::Message>> {
        let received = match self.listener.as_mut() {
            Some(SyslogListener::Udp(listener)) => {
                let receive = listener.receive(self.client.max_message_size);
                cancellation.unless_cancelled(receive).await
            }
            Some(SyslogListener::Stream(listener)) => {
                if listener.listener.is_none() {
                    return Ok(IngestorBatch::ResumeRequired);
                }
                let receive = listener.receive(
                    self.client.max_message_size,
                    self.client.transport.stream_framing(),
                    self.tls_acceptor.clone(),
                    self.connections,
                );
                cancellation.unless_cancelled(receive).await
            }
            None => return Ok(IngestorBatch::ResumeRequired),
        };
        let Some(result) = received else {
            return Ok(IngestorBatch::Interrupted {
                gathered: Vec::new(),
            });
        };
        match result {
            Ok(SyslogReceived::Message(message)) => Ok(IngestorBatch::Messages(vec![message])),
            Ok(SyslogReceived::OversizedDatagram) => Ok(IngestorBatch::Oversized {
                payloads: NonZeroUsize::MIN,
            }),
            Err(error) => Err(self.on_listener_error(error)),
        }
    }

    async fn acknowledge(&mut self, _positions: &[Self::Position]) -> IngestorResult<()> {
        Ok(())
    }

    async fn reject(&mut self, _positions: &[Self::Position]) -> IngestorResult<()> {
        Ok(())
    }
}

impl SyslogListenerIngestor {
    /// The one name every failure of this ingestor carries, as the vocabulary displays the
    /// connector of its entity.
    fn connector_name() -> &'static str {
        Self::KIND.connector().keyword()
    }

    fn on_listener_error(&mut self, error: Report<SyslogListenerError>) -> Report<IngestorError> {
        if matches!(
            error.current_context(),
            SyslogListenerError::StreamAccept { .. }
        ) {
            if let Some(SyslogListener::Stream(listener)) = self.listener.as_mut() {
                listener.listener = None;
            }
        } else {
            self.drop_listener();
        }
        error.change_context(IngestorError::Read {
            connector: Self::connector_name(),
        })
    }

    async fn bind_listener(&self) -> error_stack::Result<SyslogListener, SyslogListenerError> {
        match self.client.transport {
            SyslogListenerTransport::Udp => {
                let socket = UdpSocket::bind(self.bind_addr).await.map_err(|source| {
                    Report::new(SyslogListenerError::Bind {
                        transport: "UDP",
                        addr: self.bind_addr,
                        source,
                    })
                })?;
                let datagram = vec![0_u8; 65_535];
                let held = self
                    .buffer_memory
                    .datagrams
                    .as_ref()
                    .map(|line| line.hold(buffer_bytes(datagram.capacity())));
                Ok(SyslogListener::Udp(SyslogUdpListener {
                    socket,
                    datagram,
                    _datagram_held: held,
                }))
            }
            SyslogListenerTransport::Tcp { .. } | SyslogListenerTransport::Tls { .. } => {
                let max_connections = self
                    .client
                    .transport
                    .max_connections()
                    .verified("a stream listener's client declares max_connections");
                let max_connections = usize::try_from(max_connections.get())
                    .assured("a u32 connection ceiling fits the native semaphore's permits");
                let listener = TcpListener::bind(self.bind_addr).await.map_err(|source| {
                    Report::new(SyslogListenerError::Bind {
                        transport: "stream",
                        addr: self.bind_addr,
                        source,
                    })
                })?;
                let (frame_tx, frame_rx) = mpsc::channel(self.settings.queue_capacity());
                let (paused, _) = watch::channel(false);
                Ok(SyslogListener::Stream(SyslogStreamListener {
                    read_chunk_bytes: self.settings.read_chunk_bytes(),
                    buffer_memory: self.buffer_memory.clone(),
                    listener: Some(listener),
                    frame_tx,
                    frame_rx,
                    connections: JoinSet::new(),
                    connection_permits: StdArc::new(Semaphore::new(max_connections)),
                    paused,
                    accept: self.listener_faults.stream_accept(self.bind_addr),
                }))
            }
        }
    }

    fn drop_listener(&mut self) {
        if let Some(SyslogListener::Stream(listener)) = self.listener.as_mut() {
            listener.connections.abort_all();
        }
        self.listener = None;
    }
}

impl SyslogUdpListener {
    /// Receives one datagram. One larger than `max_message_size` is dropped and answered as such,
    /// so the host counts it; the next datagram is intact.
    async fn receive(
        &mut self,
        max_message_size: NonZeroUsize,
    ) -> error_stack::Result<SyslogReceived, SyslogListenerError> {
        let (size, peer_addr) = self
            .socket
            .recv_from(&mut self.datagram)
            .await
            .map_err(|source| Report::new(SyslogListenerError::UdpReceive { source }))?;
        if size > max_message_size.get() {
            debug!(
                peer_addr = %peer_addr,
                size,
                max_message_size,
                "dropped oversized syslog UDP datagram"
            );
            return Ok(SyslogReceived::OversizedDatagram);
        }
        Ok(SyslogReceived::Message(SyslogListenerIngestorMessage::new(
            self.datagram[..size].to_vec(),
            SyslogPeer::Udp(peer_addr),
        )))
    }
}

impl SyslogStreamListener {
    async fn receive(
        &mut self,
        max_message_size: NonZeroUsize,
        framing: Option<SyslogFraming>,
        tls_acceptor: Option<TlsAcceptor>,
        deadlines: ConnectionDeadlines,
    ) -> error_stack::Result<SyslogReceived, SyslogListenerError> {
        loop {
            nervix_primitives::task::consume_budget().await;
            let accept = self.accept.accept(
                self.listener
                    .as_ref()
                    .assured("receive is called only with a bound listener"),
            );
            nervix_primitives::select! {
                accepted = accept => {
                    let (stream, peer_addr) = accepted?;
                    let Ok(permit) = StdArc::clone(&self.connection_permits).try_acquire_owned()
                    else {
                        debug!(
                            peer_addr = %peer_addr,
                            "closing a syslog connection beyond the client's max_connections"
                        );
                        drop(stream);
                        continue;
                    };
                    if let Err(error) = stream.set_nodelay(true) {
                        debug!(
                            peer_addr = %peer_addr,
                            error = %error,
                            "failed to configure accepted syslog connection"
                        );
                        continue;
                    }
                    let tx = self.frame_tx.clone();
                    let paused = self.paused.subscribe();
                    let connection_tls = tls_acceptor.clone();
                    let limits = StreamReadLimits {
                        max_message_size,
                        read_chunk_bytes: self.read_chunk_bytes,
                        buffer_memory: self.buffer_memory.clone(),
                    };
                    self.connections.spawn(async move {
                        // The connection holds its place until its task ends.
                        let _permit = permit;
                        if let Some(acceptor) = connection_tls {
                            let stream =
                                accept_tls(&acceptor, stream, deadlines.handshake).await?;
                            let peer = SyslogPeer::verified_tls(peer_addr, stream.get_ref().1)?;
                            read_stream_connection(
                                stream,
                                peer,
                                limits,
                                framing,
                                deadlines.idle,
                                tx,
                                paused,
                            )
                            .await
                        } else {
                            read_stream_connection(
                                stream,
                                SyslogPeer::Tcp(peer_addr),
                                limits,
                                framing,
                                deadlines.idle,
                                tx,
                                paused,
                            )
                            .await
                        }
                    });
                }
                frame = self.frame_rx.recv() => {
                    let Some(frame) = frame else {
                        return Err(Report::new(SyslogListenerError::IntakeQueueClosed));
                    };
                    return Ok(SyslogReceived::Message(frame.into_message()));
                }
                joined = self.connections.join_next(), if !self.connections.is_empty() => {
                    // A connection task's panic re-raises in this join, where no panic endpoint
                    // ended the process first; a cancellation is the stop's, and a connection
                    // that closed cleanly leaves nothing to record.
                    if let Some(Ok(Err(error))) = joined {
                        debug!(error = ?error, "closed malformed or failed syslog connection");
                    }
                }
            }
        }
    }
}

/// Completes the TLS handshake of an accepted connection, closing the connection once the
/// handshake has taken longer than the client's `connect_timeout_ms`.
async fn accept_tls(
    acceptor: &TlsAcceptor,
    stream: TcpStream,
    handshake: ConfiguredDeadline,
) -> error_stack::Result<TlsStream<TcpStream>, SyslogConnectionError> {
    let accepted = nervix_primitives::declare_timer!(
        deadline,
        "Bounds the wait by the operation's deadline",
        timeout(handshake.bound(), acceptor.accept(stream))
    )
    .await;
    match accepted {
        Ok(Ok(stream)) => Ok(stream),
        Ok(Err(source)) => Err(Report::new(SyslogConnectionError::TlsHandshake { source })),
        Err(_) => Err(Report::new(handshake.elapsed("the TLS handshake"))
            .change_context(SyslogConnectionError::Deadline)),
    }
}

/// The frame limits a connection reads with, and where it counts its buffers.
struct StreamReadLimits {
    max_message_size: NonZeroUsize,
    read_chunk_bytes: usize,
    buffer_memory: SyslogBufferMemory,
}

fn buffer_bytes(capacity: usize) -> u64 {
    u64::try_from(capacity).assured("a buffer allocation fits u64 on supported targets")
}

#[cfg_attr(
    nervix_lint,
    nervix::dispatch(
        reason = "the generic external stream reader owns its I/O effects; local callbacks remain \
                  analyzed"
    )
)]
async fn read_stream_connection(
    mut stream: impl AsyncRead + Unpin,
    peer: SyslogPeer,
    limits: StreamReadLimits,
    framing: Option<SyslogFraming>,
    idle: Option<ConfiguredDeadline>,
    tx: mpsc::Sender<ReceivedSyslogFrame>,
    mut paused: watch::Receiver<bool>,
) -> error_stack::Result<(), SyslogConnectionError> {
    let StreamReadLimits {
        max_message_size,
        read_chunk_bytes,
        buffer_memory,
    } = limits;
    let mut decoder = StreamFrameDecoder::new(max_message_size, framing, read_chunk_bytes);
    let mut held = buffer_memory
        .frame_assembly
        .as_ref()
        .map(|line| line.hold(0));
    loop {
        nervix_primitives::task::consume_budget().await;
        if *paused.borrow() {
            if paused.changed().await.is_err() {
                return Ok(());
            }
            continue;
        }
        if let Some(frame) = decoder
            .next_frame()
            .change_context(SyslogConnectionError::Frame)?
        {
            let frame_held = buffer_memory
                .completed_frames
                .as_ref()
                .map(|line| line.hold(buffer_bytes(frame.capacity())));
            // Once decoded, this frame belongs to the intake handoff. A pause may stop the
            // following read, but must not cancel a send already waiting on the bounded queue.
            if tx
                .send(ReceivedSyslogFrame {
                    payload: frame,
                    peer: peer.clone(),
                    _held: frame_held,
                })
                .await
                .is_err()
            {
                return Ok(());
            }
            continue;
        }
        let mut buffer = decoder
            .read_buffer()
            .change_context(SyslogConnectionError::Frame)?;
        if let Some(held) = held.as_mut() {
            held.resize(buffer_bytes(buffer.get_ref().capacity()));
        }
        let read = nervix_primitives::select! {
            changed = paused.changed() => {
                if changed.is_err() {
                    return Ok(());
                }
                continue;
            }
            read = read_unless_idle(&mut stream, &mut buffer, idle) => read,
        }?;
        if read == 0 {
            return if decoder.is_empty() {
                Ok(())
            } else {
                Err(Report::new(SyslogConnectionError::IncompleteFrame))
            };
        }
    }
}

/// Reads a connection's next bytes into `buffer`, failing once the read has waited for them longer
/// than the client's `idle_timeout_ms`. Each read starts its own wait, so only a connection that
/// sends nothing while the listener reads it runs out of the deadline.
#[cfg_attr(
    nervix_lint,
    nervix::dispatch(
        reason = "the generic external stream reader owns its I/O effects; local callbacks remain \
                  analyzed"
    )
)]
async fn read_unless_idle(
    stream: &mut (impl AsyncRead + Unpin),
    buffer: &mut Limit<&mut Vec<u8>>,
    idle: Option<ConfiguredDeadline>,
) -> error_stack::Result<usize, SyslogConnectionError> {
    let read = stream.read_buf(buffer);
    let read = match idle {
        None => read.await,
        Some(idle) => {
            let Ok(read) = nervix_primitives::declare_timer!(
                deadline,
                "Bounds the wait by the operation's deadline",
                timeout(idle.bound(), read)
            )
            .await
            else {
                let elapsed = idle.elapsed("waiting for the connection's next bytes");
                return Err(Report::new(elapsed).change_context(SyslogConnectionError::Deadline));
            };
            read
        }
    };
    read.map_err(|source| Report::new(SyslogConnectionError::StreamRead { source }))
}

/// How far the frame at the read cursor has been examined, in bytes past the cursor, so that a
/// frame split across reads is not examined again from its start.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FrameProgress {
    /// Only the frame's first byte decides its framing. An octet count, at most ten digits and a
    /// space, is read whole again when a read splits it.
    Unread,
    /// An octet-counted frame whose count was read: its payload is the bytes
    /// `payload_start..frame_end`.
    OctetCounted {
        payload_start: usize,
        frame_end: usize,
    },
    /// A non-transparent frame whose first `searched` bytes hold no LF.
    NonTransparent { searched: usize },
}

/// RFC 6587 framing of one connection's byte stream.
///
/// Reads append to one buffer, and framing moves a cursor through it, copying each payload out.
/// The bytes before the cursor are discarded once, when the next read needs room, so the bytes
/// a read delivers are moved at most once however many frames they hold. Delimiters are found
/// with `memchr`, from where the previous search of the same frame stopped.
pub(crate) struct StreamFrameDecoder {
    read_chunk_bytes: usize,
    /// Framed bytes before `cursor`, then the bytes of the frames not yet complete.
    buffer: Vec<u8>,
    /// The first byte of the next frame.
    cursor: usize,
    progress: FrameProgress,
    max_message_size: NonZeroUsize,
    /// The framing every frame of the connection keeps to. Without one, each frame's first byte
    /// states its own: a digit opens an octet count.
    framing: Option<SyslogFraming>,
}

impl StreamFrameDecoder {
    pub(crate) fn new(
        max_message_size: NonZeroUsize,
        framing: Option<SyslogFraming>,
        read_chunk_bytes: usize,
    ) -> Self {
        Self {
            buffer: Vec::new(),
            cursor: 0,
            progress: FrameProgress::Unread,
            read_chunk_bytes,
            max_message_size,
            framing,
        }
    }

    fn is_empty(&self) -> bool {
        self.cursor == self.buffer.len()
    }

    /// Discards the framed bytes and returns the buffer the next read appends to, limited to what
    /// the frame bound still admits and to one read chunk.
    pub(crate) fn read_buffer(
        &mut self,
    ) -> error_stack::Result<Limit<&mut Vec<u8>>, SyslogFrameError> {
        let cap = self
            .max_message_size
            .get()
            .checked_add(SYSLOG_FRAME_LIMITS.octet_count_prefix())
            .ok_or_else(|| {
                Report::new(SyslogFrameError::OversizedBufferedFrame {
                    maximum: self.max_message_size,
                })
            })?;
        self.buffer.drain(..self.cursor);
        self.cursor = 0;
        // The buffer is filled to at most `cap` bytes, so a longer one has no room left.
        let remaining = nervix_primitives::expect_lint!(
            nervix::clamped_arithmetic,
            "a full or oversized framing buffer has zero remaining capacity",
            cap.saturating_sub(self.buffer.len())
        );
        if remaining == 0 {
            return Err(Report::new(SyslogFrameError::OversizedBufferedFrame {
                maximum: self.max_message_size,
            }));
        }
        let limit = remaining.min(self.read_chunk_bytes);
        self.buffer.reserve(limit);
        Ok((&mut self.buffer).limit(limit))
    }

    pub(crate) fn next_frame(&mut self) -> error_stack::Result<Option<Vec<u8>>, SyslogFrameError> {
        let Some(first) = self.buffer.get(self.cursor).copied() else {
            return Ok(None);
        };
        match self.progress {
            FrameProgress::Unread => match self.framing {
                Some(SyslogFraming::NonTransparent) => self.next_non_transparent_frame(0),
                Some(SyslogFraming::OctetCounting) if !first.is_ascii_digit() => {
                    Err(Report::new(SyslogFrameError::NonOctetFrame))
                }
                None if !first.is_ascii_digit() => self.next_non_transparent_frame(0),
                Some(SyslogFraming::OctetCounting) | None => self.read_octet_count(),
            },
            FrameProgress::OctetCounted {
                payload_start,
                frame_end,
            } => Ok(self.take_octet_counted_frame(payload_start, frame_end)),
            FrameProgress::NonTransparent { searched } => self.next_non_transparent_frame(searched),
        }
    }

    /// Reads the octet count at the cursor. The count and its space are at most eleven bytes, so
    /// the search for the space looks no further.
    fn read_octet_count(&mut self) -> error_stack::Result<Option<Vec<u8>>, SyslogFrameError> {
        let pending = &self.buffer[self.cursor..];
        let window = &pending[..pending.len().min(SYSLOG_FRAME_LIMITS.octet_count_prefix())];
        let Some(delimiter) = memchr::memchr(b' ', window) else {
            if pending.len() > SYSLOG_FRAME_LIMITS.octet_count_digits()
                || pending.iter().any(|byte| !byte.is_ascii_digit())
            {
                return Err(Report::new(SyslogFrameError::MalformedOctetCount));
            }
            return Ok(None);
        };
        let prefix = &pending[..delimiter];
        if prefix.first() == Some(&b'0') || !prefix.iter().all(|byte| byte.is_ascii_digit()) {
            return Err(Report::new(SyslogFrameError::MalformedOctetCount));
        }
        let prefix = std::str::from_utf8(prefix)
            .verified("the check above rejected every prefix that is not made of ASCII digits");
        let length = prefix
            .parse::<usize>()
            .map_err(|source| Report::new(SyslogFrameError::InvalidOctetCount { source }))?;
        if length > self.max_message_size.get() {
            return Err(Report::new(SyslogFrameError::OversizedOctetCount {
                length,
                maximum: self.max_message_size,
            }));
        }
        let payload_start = delimiter
            .checked_add(1)
            .verified("the delimiter position is an index into the buffered bytes");
        let frame_end = payload_start
            .checked_add(length)
            .verified("the octet count checked above is at most the maximum message size");
        self.progress = FrameProgress::OctetCounted {
            payload_start,
            frame_end,
        };
        Ok(self.take_octet_counted_frame(payload_start, frame_end))
    }

    fn take_octet_counted_frame(
        &mut self,
        payload_start: usize,
        frame_end: usize,
    ) -> Option<Vec<u8>> {
        let pending = &self.buffer[self.cursor..];
        let payload = pending.get(payload_start..frame_end)?;
        let frame = payload.to_vec();
        self.consume(frame_end);
        Some(frame)
    }

    /// Searches the frame at the cursor for its LF from byte `searched`, which earlier searches
    /// already covered.
    fn next_non_transparent_frame(
        &mut self,
        searched: usize,
    ) -> error_stack::Result<Option<Vec<u8>>, SyslogFrameError> {
        let pending = &self.buffer[self.cursor..];
        let trailer = SYSLOG_FRAME_LIMITS.non_transparent_trailer();
        let Some(offset) = memchr::memchr(trailer, &pending[searched..]) else {
            let pending_payload_size = pending
                .len()
                .checked_sub(usize::from(pending.last() == Some(&b'\r')))
                .verified("a trailing carriage return means the buffer holds at least one byte");
            if pending_payload_size > self.max_message_size.get() {
                return Err(Report::new(
                    SyslogFrameError::OversizedNonTransparentFrame {
                        maximum: self.max_message_size,
                    },
                ));
            }
            self.progress = FrameProgress::NonTransparent {
                searched: pending.len(),
            };
            return Ok(None);
        };
        let delimiter = searched
            .checked_add(offset)
            .verified("the offset indexes the bytes after the searched ones");
        let payload_end = if delimiter > 0 && pending[delimiter - 1] == b'\r' {
            delimiter - 1
        } else {
            delimiter
        };
        if payload_end > self.max_message_size.get() {
            return Err(Report::new(
                SyslogFrameError::OversizedNonTransparentFrame {
                    maximum: self.max_message_size,
                },
            ));
        }
        let frame = pending[..payload_end].to_vec();
        self.consume(delimiter + 1);
        Ok(Some(frame))
    }

    /// Moves the cursor past a complete frame of `length` bytes.
    fn consume(&mut self, length: usize) {
        self.cursor = self
            .cursor
            .checked_add(length)
            .verified("a complete frame lies inside the buffered bytes");
        self.progress = FrameProgress::Unread;
    }
}

/// Frames one connection's whole byte stream through the production decoder, reading it into the
/// decoder's buffer at most `read_size` bytes at a time as a connection does, and answers how many
/// payload bytes its frames held. Criterion measures the framer through it.
#[cfg(feature = "benchmarks")]
pub fn frame_stream(
    stream: &[u8],
    read_size: usize,
    max_message_size: NonZeroUsize,
) -> error_stack::Result<usize, SyslogFrameError> {
    const IN_MEMORY: &str = "every count is a length of the stream this call holds in memory";

    let mut decoder = StreamFrameDecoder::new(
        max_message_size,
        None,
        SyslogListenerSettings::default().read_chunk_bytes(),
    );
    let mut position = 0_usize;
    let mut payload_bytes = 0_usize;
    loop {
        while let Some(frame) = decoder.next_frame()? {
            payload_bytes = payload_bytes.checked_add(frame.len()).assured(IN_MEMORY);
        }
        if position == stream.len() {
            return Ok(payload_bytes);
        }
        let mut buffer = decoder.read_buffer()?;
        let read = read_size.min(buffer.remaining_mut());
        let end = stream
            .len()
            .min(position.checked_add(read).assured(IN_MEMORY));
        buffer.put_slice(&stream[position..end]);
        position = end;
    }
}

#[cfg(test)]
mod tests;
