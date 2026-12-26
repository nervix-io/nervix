//! ZeroMQ ingestor transport.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Binding the PULL socket on resume for at most the client's `max_connections` peers,
//!   each with the client's `handshake_timeout_ms` to complete its handshake and the node's accept
//!   retry delay after a failed accept, or connecting it, with the client's `max_message_size` on
//!   every frame its peers send, reading the first frame as the payload, and dropping the socket
//!   after a receive failure.
//! - **Depends on.** The connector contract, typed client configuration, `error-stack`,
//!   `nervix-primitives` for cooperative scheduling, and the ZeroMQ driver.
//! - **Must not know.** Host retry cadence, runtime collectors, relays, branches, schedules,
//!   registry state, or Plexus.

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

use std::time::Duration;

use async_trait::async_trait;
use error_stack::{Report, ResultExt as _};
use nervix_connector::{
    BrokerIngestorConnector, ClientConfigReader, ClientConfigReaderExt as _, ConnectorDeclarations,
    ConnectorDefinedNames, IngestMessageHeaders, IngestMetadataRow, IngestorBatch,
    IngestorBatchRequest, IngestorConnector, IngestorError, IngestorHost, IngestorMessage,
    IngestorReadCancellation, IngestorResult, IngestorResume, NoIngestHeaders,
};
use nervix_connector_zeromq_declarations::{ADDR, ZeroMqDeclarations};
use nervix_models::{ClientConfigEntry, ConnectorKind};
use thiserror::Error;
use zeromq::{PullSocket, Socket, SocketRecv, ZmqError, ZmqMessage};

use crate::{attachment::ZeroMqAttachment, message_size::ZeroMqMessageSize};

const ZEROMQ: ConnectorKind = ConnectorKind::ZeroMq;

/// Why a ZeroMQ ingestor could not open or read its socket. Each driver failure stays the ingestor of
/// its variant, so a rendered report carries the cause, such as another socket holding the address.
#[derive(Debug, Error)]
pub enum ZeroMqPullIngestorError {
    #[error("invalid {connector} client configuration", connector = ConnectorKind::ZeroMq)]
    ClientConfig,
    #[error("failed to bind {connector} client to '{addr}'", connector = ConnectorKind::ZeroMq)]
    Bind {
        addr: String,
        #[source]
        source: ZmqError,
    },
    #[error(
        "failed to connect {connector} client to '{addr}'",
        connector = ConnectorKind::ZeroMq
    )]
    Connect {
        addr: String,
        #[source]
        source: ZmqError,
    },
    #[error("failed to receive a {connector} message", connector = ConnectorKind::ZeroMq)]
    Receive {
        #[source]
        source: ZmqError,
    },
}

type ZeroMqPullIngestorResult<T> = Result<T, Report<ZeroMqPullIngestorError>>;

/// The client entries one ZeroMQ ingestor opens its PULL socket from, and the node's accept retry
/// delay.
#[derive(Clone)]
pub struct ZeroMqPullIngestorPlan {
    config: Vec<ClientConfigEntry>,
    /// How long a listening socket waits after an accept failed for a reason of its own, the
    /// node's `listener-accept-retry-delay`.
    accept_retry_delay: Duration,
}

impl ZeroMqPullIngestorPlan {
    pub fn new(config: Vec<ClientConfigEntry>, accept_retry_delay: Duration) -> Self {
        Self {
            config,
            accept_retry_delay,
        }
    }

    /// Opens the PULL socket. A peer that announces a frame taking its message past the client's
    /// `max_message_size` loses its connection before anything is reserved for the frame, and the
    /// socket keeps reading its other peers. A listening socket holds at most the client's
    /// `max_connections` connections and closes one beyond them at once, closes a peer that has
    /// not completed its handshake within the client's `handshake_timeout_ms`, and waits the
    /// node's accept retry delay after an accept fails for a reason of its own.
    async fn pull_socket(&self) -> ZeroMqPullIngestorResult<PullSocket> {
        let reader = ClientConfigReader::for_connector::<ZeroMqDeclarations>(&self.config);
        let addr = Self::addr_from_config(reader)?;
        let attachment = ZeroMqAttachment::from_config(reader)
            .change_context(ZeroMqPullIngestorError::ClientConfig)?;
        let message_size = ZeroMqMessageSize::from_config(reader)
            .change_context(ZeroMqPullIngestorError::ClientConfig)?;
        let mut socket = PullSocket::with_options(
            attachment.socket_options(message_size, self.accept_retry_delay),
        );
        match attachment {
            ZeroMqAttachment::Listen { .. } => {
                socket.bind(&addr).await.map_err(|source| {
                    Report::new(ZeroMqPullIngestorError::Bind {
                        addr: addr.clone(),
                        source,
                    })
                })?;
            }
            ZeroMqAttachment::Connect => {
                socket.connect(&addr).await.map_err(|source| {
                    Report::new(ZeroMqPullIngestorError::Connect {
                        addr: addr.clone(),
                        source,
                    })
                })?;
            }
        }
        Ok(socket)
    }

    fn addr_from_config(reader: ClientConfigReader<'_>) -> ZeroMqPullIngestorResult<String> {
        reader
            .required_config(&ADDR)
            .map(str::to_owned)
            .change_context(ZeroMqPullIngestorError::ClientConfig)
    }
}

/// One received message, whose first frame is the payload. ZeroMQ carries no headers.
pub struct ZeroMqPullIngestorMessage {
    message: ZmqMessage,
    position: (),
    headers: NoIngestHeaders,
}

impl IngestorMessage for ZeroMqPullIngestorMessage {
    type Position = ();

    fn payload(&self) -> &[u8] {
        match self.message.get(0) {
            Some(frame) => frame,
            None => &[],
        }
    }

    fn position(&self) -> &Self::Position {
        &self.position
    }

    fn headers(&self) -> &dyn IngestMessageHeaders {
        &self.headers
    }

    fn metadata(&self) -> IngestMetadataRow<'_> {
        IngestMetadataRow::headers(&self.headers, self)
    }
}

impl nervix_connector::IngestMessageMetadata for ZeroMqPullIngestorMessage {
    fn payload_bytes(&self) -> usize {
        self.payload().len()
    }

    fn visit_metadata(&self, _values: &mut dyn nervix_connector::IngestMetadataValues) {}
}

/// One ZeroMQ ingestor instance: its PULL socket, absent until it opens or after a receive failure.
pub struct ZeroMqPullIngestor {
    plan: ZeroMqPullIngestorPlan,
    socket: Option<PullSocket>,
}

impl ConnectorDeclarations for ZeroMqPullIngestor {
    const DEFINED_NAMES: ConnectorDefinedNames = ZeroMqDeclarations::DEFINED_NAMES;
}

#[async_trait]
impl IngestorConnector for ZeroMqPullIngestor {
    const KIND: nervix_models::IngestorEntityKind =
        nervix_models::IngestorEntityKind::ZeroMq(nervix_models::ZeroMqIngestorEntity::Pull);

    type Plan = ZeroMqPullIngestorPlan;

    #[expect(
        clippy::manual_async_fn,
        reason = "async_trait boxes the other lifecycle methods"
    )]
    fn open(
        plan: Self::Plan,
        _host: &IngestorHost,
        _instance_index: u64,
    ) -> impl Future<Output = IngestorResult<Self>> + Send {
        async move { Ok(Self { plan, socket: None }) }
    }

    fn needs_resume(&mut self) -> bool {
        self.socket.is_none()
    }

    /// Suspension keeps the socket open and stops reading it, so transport flow control and the
    /// peer's high-water marks govern the backlog.
    async fn suspend(&mut self) -> IngestorResult<()> {
        Ok(())
    }

    async fn resume(&mut self, _host: &IngestorHost) -> IngestorResult<IngestorResume> {
        if self.socket.is_none() {
            let socket = self
                .plan
                .pull_socket()
                .await
                .change_context(IngestorError::Resume {
                    connector: ZEROMQ.keyword(),
                })?;
            self.socket = Some(socket);
        }
        Ok(IngestorResume::Ready)
    }

    async fn close(&mut self) -> IngestorResult<()> {
        self.socket = None;
        Ok(())
    }
}

#[async_trait]
impl BrokerIngestorConnector for ZeroMqPullIngestor {
    type Message = ZeroMqPullIngestorMessage;
    type Position = ();

    /// Reads until a message with a first frame arrives; a message without frames carries nothing
    /// to ingest and is skipped.
    async fn next_batch(
        &mut self,
        _host: &IngestorHost,
        _request: IngestorBatchRequest,
        cancellation: &IngestorReadCancellation,
    ) -> IngestorResult<IngestorBatch<Self::Message>> {
        loop {
            nervix_primitives::task::consume_budget().await;
            let Some(socket) = self.socket.as_mut() else {
                return Ok(IngestorBatch::ResumeRequired);
            };
            let Some(received) = cancellation.unless_cancelled(socket.recv()).await else {
                return Ok(IngestorBatch::Interrupted {
                    gathered: Vec::new(),
                });
            };
            let message = match received {
                Ok(message) => message,
                Err(source) => {
                    self.socket = None;
                    return Err(Report::new(ZeroMqPullIngestorError::Receive { source })
                        .change_context(IngestorError::Read {
                            connector: ZEROMQ.keyword(),
                        }));
                }
            };
            if message.get(0).is_none() {
                continue;
            }
            return Ok(IngestorBatch::Messages(vec![ZeroMqPullIngestorMessage {
                message,
                position: (),
                headers: NoIngestHeaders,
            }]));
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
mod announced_length_tests;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod peer_frame_tests;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod property_ingestor;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::{
        net::{Ipv4Addr, SocketAddr},
        time::Duration,
    };

    use meticulous::ResultExt as _;
    use nervix_connector_fake::FakeIngestorHost;
    use nervix_primitives::{
        net::TcpListener,
        select,
        time::{Instant, timeout},
    };
    use zeromq::{PushSocket, SocketSend as _};

    use super::*;
    use crate::scripted_peer::{AnnouncedFrame, ScriptedPeer, TERABYTE};

    /// How long a test waits for the socket to close a peer's connection, or for a message to
    /// arrive. Generous, because each wait ends as soon as it is met.
    const PEER_BOUND: Duration = Duration::from_secs(60);

    /// How long a listening socket of these tests waits after an accept fails for a reason of its
    /// own, the node's default. No accept of theirs fails that way.
    const ACCEPT_RETRY_DELAY: Duration = Duration::from_millis(100);

    /// A `handshake_timeout_ms` no peer of these tests reaches unless it means to.
    const PEERS_GREET_WITHIN: &str = "60000";

    /// A client's `max_message_size` with room for 8,192 empty frames, since each frame counts 32
    /// bytes beyond its own: thousands of frames, more than one read of the socket holds.
    const ROOM_FOR_8192_EMPTY_FRAMES: &str = "262144";

    fn entry(key: &str, value: &str) -> ClientConfigEntry {
        ClientConfigEntry {
            key: key.to_string(),
            value: value.to_string(),
        }
    }

    /// A loopback address no socket holds when it is returned, for a PULL socket to bind.
    async fn free_loopback_address() -> SocketAddr {
        let Ok(holder) = TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).await else {
            panic!("loopback has no free ephemeral port");
        };
        holder
            .local_addr()
            .assured("a bound listener has an address")
    }

    fn one_message() -> IngestorBatchRequest {
        IngestorBatchRequest {
            max_messages: std::num::NonZeroUsize::MIN,
            batch_timeout: None,
        }
    }

    /// A PULL ingestor bound on a free loopback port, with its host and the address its peers
    /// connect to.
    struct BoundIngestor {
        ingestor: ZeroMqPullIngestor,
        host: IngestorHost,
        address: SocketAddr,
    }

    impl BoundIngestor {
        /// Binds a PULL ingestor whose client admits messages of `max_message_size` and holds
        /// more connections than any test opens.
        async fn bind(max_message_size: &str) -> Self {
            Self::bind_holding(max_message_size, "16").await
        }

        /// Binds a PULL ingestor whose client admits messages of `max_message_size` and holds at
        /// most `max_connections` connections.
        async fn bind_holding(max_message_size: &str, max_connections: &str) -> Self {
            Self::bind_greeted_within(max_message_size, max_connections, PEERS_GREET_WITHIN).await
        }

        /// Binds a PULL ingestor whose client admits messages of `max_message_size`, holds at most
        /// `max_connections` connections and gives each peer `handshake_timeout_ms` to complete
        /// its handshake.
        async fn bind_greeted_within(
            max_message_size: &str,
            max_connections: &str,
            handshake_timeout_ms: &str,
        ) -> Self {
            let address = free_loopback_address().await;
            let plan = ZeroMqPullIngestorPlan::new(
                vec![
                    entry("addr", &format!("tcp://{address}")),
                    entry("bind", "true"),
                    entry("handshake_timeout_ms", handshake_timeout_ms),
                    entry("max_connections", max_connections),
                    entry("max_message_size", max_message_size),
                ],
                ACCEPT_RETRY_DELAY,
            );
            let host = FakeIngestorHost::default().host();
            let mut ingestor = timeout(PEER_BOUND, ZeroMqPullIngestor::open(plan, &host, 0))
                .await
                .assured("opening a plan completes without waiting for the socket")
                .assured("the plan is valid");
            timeout(PEER_BOUND, ingestor.resume(&host))
                .await
                .assured("a loopback bind completes")
                .assured("the free loopback port binds");
            Self {
                ingestor,
                host,
                address,
            }
        }

        /// Connects a scripted peer that completes its handshake as a PUSH socket.
        async fn handshaken_peer(&self) -> ScriptedPeer {
            let mut peer = ScriptedPeer::connect(self.address).await;
            peer.greet().await;
            peer.ready("PUSH").await;
            peer
        }

        /// Reads until the socket closes the connection of `hostile`, which `sent` describes, then
        /// checks that a well-behaved peer's message arrives: the socket drops only the peer whose
        /// frames it refused, and keeps reading the others.
        async fn assert_drops_the_peer_and_reads_the_next(
            &mut self,
            hostile: &mut ScriptedPeer,
            sent: &str,
        ) {
            // The socket decodes a peer's frames only while the ingestor reads.
            let cancellation = IngestorReadCancellation::new();
            let mut read = self
                .ingestor
                .next_batch(&self.host, one_message(), &cancellation);
            select! {
                _ = &mut read => panic!("a read completed before any well-behaved peer sent a message"),
                closed = hostile.closed_within(PEER_BOUND) => assert!(
                    closed,
                    "the socket keeps the connection of a peer that sent {sent}"
                ),
            }
            let mut well_behaved = PushSocket::new();
            timeout(
                PEER_BOUND,
                well_behaved.connect(&format!("tcp://{}", self.address)),
            )
            .await
            .assured("a loopback connect completes")
            .assured("a well-behaved peer connects");
            well_behaved
                .send(ZmqMessage::from("kept"))
                .await
                .assured("a well-behaved peer sends");

            let batch = timeout(PEER_BOUND, read)
                .await
                .assured("the well-behaved peer's message arrives")
                .assured("the read succeeds");
            let IngestorBatch::Messages(messages) = batch else {
                panic!("the read returns the well-behaved peer's message");
            };
            let payloads: Vec<&[u8]> = messages.iter().map(IngestorMessage::payload).collect();
            assert_eq!(
                payloads,
                vec![b"kept".as_slice()],
                "the message after a peer that sent {sent}"
            );
        }
    }

    #[test]
    fn client_config_extractors_handle_defaults_and_missing_keys() {
        let config = [entry("addr", "tcp://127.0.0.1:5555"), entry("bind", "TRUE")];
        assert_eq!(
            ZeroMqPullIngestorPlan::addr_from_config(ClientConfigReader::for_connector::<
                ZeroMqDeclarations,
            >(&config))
            .expect("addr"),
            "tcp://127.0.0.1:5555"
        );

        let error = ZeroMqPullIngestorPlan::addr_from_config(ClientConfigReader::for_connector::<
            ZeroMqDeclarations,
        >(&[]))
        .expect_err("missing zeromq addr");
        assert!(matches!(
            error.current_context(),
            ZeroMqPullIngestorError::ClientConfig
        ));
        assert!(
            format!("{error:?}").contains("missing ZEROMQ client config key 'addr'"),
            "the cause names the missing key: {error:?}"
        );
    }

    /// Reads one message from `ingestor` and returns its payload.
    async fn read_one(bound: &mut BoundIngestor) -> Vec<u8> {
        let cancellation = IngestorReadCancellation::new();
        let batch = timeout(
            PEER_BOUND,
            bound
                .ingestor
                .next_batch(&bound.host, one_message(), &cancellation),
        )
        .await
        .assured("a message arrives")
        .assured("the read succeeds");
        let IngestorBatch::Messages(messages) = batch else {
            panic!("the read returns a message");
        };
        messages
            .iter()
            .map(|message| message.payload().to_vec())
            .collect::<Vec<_>>()
            .concat()
    }

    /// Connects a well-behaved PUSH peer to `address`, connecting again while the socket closes
    /// its connections at once, as a ZeroMQ peer does by itself.
    async fn admitted_pusher(address: SocketAddr) -> PushSocket {
        timeout(PEER_BOUND, async {
            loop {
                nervix_primitives::task::consume_budget().await;
                let mut pusher = PushSocket::new();
                if pusher.connect(&format!("tcp://{address}")).await.is_ok() {
                    return pusher;
                }
            }
        })
        .await
        .assured("the socket admits the peer once it has room")
    }

    /// A listening ingestor holds at most its client's `max_connections`: one beyond them is
    /// closed before the socket sends anything, and the peer it holds keeps delivering.
    #[nervix_primitives::test]
    async fn a_listening_ingestor_closes_a_connection_beyond_max_connections_and_reads_its_peer() {
        let mut bound = BoundIngestor::bind_holding("1024", "1").await;
        let mut held = admitted_pusher(bound.address).await;

        let mut extra = ScriptedPeer::connect(bound.address).await;

        assert_eq!(
            extra.bytes_until_closed(PEER_BOUND).await,
            Some(0),
            "the socket answered a connection beyond its max_connections"
        );
        held.send(ZmqMessage::from("kept"))
            .await
            .assured("the held peer sends");
        assert_eq!(read_one(&mut bound).await, b"kept");
    }

    /// A peer that connects and never sends its greeting is closed once the client's
    /// `handshake_timeout_ms` has passed since its accept, having taken only the socket's own
    /// greeting, and its place frees: a well-behaved peer then connects and delivers.
    #[nervix_primitives::test]
    async fn a_listening_ingestor_closes_a_peer_that_never_greets_at_its_handshake_timeout() {
        const HANDSHAKE_TIMEOUT: Duration = Duration::from_millis(300);
        /// The length of the ZMTP 3.0 greeting the socket sends first (RFC 23).
        const GREETING_BYTES: usize = 64;
        let mut bound = BoundIngestor::bind_greeted_within("1024", "1", "300").await;

        let connected = Instant::now();
        let mut silent = ScriptedPeer::connect(bound.address).await;
        assert_eq!(
            silent.bytes_until_closed(PEER_BOUND).await,
            Some(GREETING_BYTES),
            "the socket keeps the connection of a peer that never greets"
        );
        assert!(
            connected.elapsed() >= HANDSHAKE_TIMEOUT,
            "the socket closed the connection after {:?}, before its handshake timeout",
            connected.elapsed()
        );

        let mut pusher = admitted_pusher(bound.address).await;
        pusher
            .send(ZmqMessage::from("after the silent peer"))
            .await
            .assured("the admitted peer sends");
        assert_eq!(read_one(&mut bound).await, b"after the silent peer");
    }

    /// A peer that disconnects gives its place back while the ingestor reads, so the next peer
    /// connects and delivers.
    #[nervix_primitives::test]
    async fn a_listening_ingestor_admits_a_new_peer_once_one_disconnects() {
        let mut bound = BoundIngestor::bind_holding("1024", "1").await;
        let mut first = admitted_pusher(bound.address).await;
        first
            .send(ZmqMessage::from("first"))
            .await
            .assured("the first peer sends");
        assert_eq!(read_one(&mut bound).await, b"first");
        drop(first);

        // The socket notices the first peer's end while the ingestor reads.
        let address = bound.address;
        let second = nervix_primitives::task::spawn(async move {
            let mut second = admitted_pusher(address).await;
            second
                .send(ZmqMessage::from("second"))
                .await
                .assured("the second peer sends");
            second
        });
        assert_eq!(read_one(&mut bound).await, b"second");
        drop(second.await.assured("the second peer's task completes"));
    }

    #[nervix_primitives::test]
    async fn invalid_bind_is_a_configuration_refusal_before_the_socket_opens() {
        let plan = ZeroMqPullIngestorPlan::new(
            vec![
                entry("addr", "tcp://127.0.0.1:not-a-port"),
                entry("bind", "yes"),
            ],
            ACCEPT_RETRY_DELAY,
        );
        let error = match plan.pull_socket().await {
            Ok(_) => panic!("an invalid bind value cannot open a socket"),
            Err(error) => error,
        };
        assert!(matches!(
            error.current_context(),
            ZeroMqPullIngestorError::ClientConfig
        ));
        assert!(error.contains::<nervix_connector::ClientConfigError>());
    }

    #[nervix_primitives::test]
    async fn a_pull_ingestor_binds_on_resume_and_recovers_on_the_same_owner() {
        const BIND_BOUND: Duration = Duration::from_secs(60);
        let Ok(holder) = TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).await else {
            panic!("loopback has no free ephemeral port");
        };
        let Ok(taken) = holder.local_addr() else {
            panic!("a bound listener has no address");
        };
        // The refusal any second listener on the address meets, which the report must carry.
        let refusal = match TcpListener::bind(taken).await {
            Ok(_) => panic!("a second listener bound {taken} while the first listens on it"),
            Err(refusal) => refusal,
        };
        let addr = format!("tcp://{taken}");
        let plan = ZeroMqPullIngestorPlan::new(
            vec![
                entry("addr", &addr),
                entry("bind", "true"),
                entry("handshake_timeout_ms", PEERS_GREET_WITHIN),
                entry("max_connections", "16"),
                entry("max_message_size", "1024"),
            ],
            ACCEPT_RETRY_DELAY,
        );
        let host = FakeIngestorHost::default().host();
        let mut ingestor = timeout(BIND_BOUND, ZeroMqPullIngestor::open(plan, &host, 0))
            .await
            .assured("opening a plan completes without waiting for the socket")
            .assured("opening a plan needs no free port");
        assert!(ingestor.needs_resume());

        let error = timeout(BIND_BOUND, ingestor.resume(&host))
            .await
            .assured("a bind to an occupied loopback port returns")
            .expect_err("the first listener still holds the port");
        assert_eq!(
            error.current_context(),
            &IngestorError::Resume {
                connector: ZEROMQ.keyword()
            }
        );
        let Some(ZeroMqPullIngestorError::Bind { addr: refused, .. }) =
            error.downcast_ref::<ZeroMqPullIngestorError>()
        else {
            panic!("a refused resume carries the typed bind failure: {error:?}");
        };
        assert_eq!(refused, &addr);
        let rendered = format!("{error:#}");
        assert!(
            rendered.contains(&refusal.to_string()),
            "the rendered chain carries the refusal '{refusal}': {rendered}"
        );
        assert!(ingestor.needs_resume());
        drop(holder);

        let resumed = timeout(BIND_BOUND, ingestor.resume(&host))
            .await
            .assured("a loopback bind completes")
            .assured("the retained ingestor can bind once the port is free");
        assert!(matches!(resumed, IngestorResume::Ready));
        assert!(!ingestor.needs_resume());

        ingestor
            .suspend()
            .await
            .assured("suspension keeps the socket");
        assert!(!ingestor.needs_resume());
        assert!(
            TcpListener::bind(taken).await.is_err(),
            "the suspended ingestor still owns the port"
        );
        ingestor
            .close()
            .await
            .assured("the ingestor can close its socket");
        assert!(ingestor.needs_resume());
    }

    #[nervix_primitives::test]
    async fn a_connect_the_driver_refuses_names_the_address_and_keeps_the_cause() {
        // The driver refuses an endpoint whose port it cannot read before it dials anything.
        let addr = "tcp://127.0.0.1:not-a-port".to_string();
        let plan = ZeroMqPullIngestorPlan::new(
            vec![entry("addr", &addr), entry("max_message_size", "1024")],
            ACCEPT_RETRY_DELAY,
        );

        let error = match plan.pull_socket().await {
            Ok(_) => panic!("the PULL socket connected to {addr}"),
            Err(error) => error,
        };

        let ZeroMqPullIngestorError::Connect {
            addr: refused,
            source,
        } = error.current_context()
        else {
            panic!("a refused connect reports a connect failure: {error:?}");
        };
        assert_eq!(refused, &addr);
        let rendered = format!("{error:#}");
        assert!(
            rendered.contains(&source.to_string()),
            "the rendered chain carries the driver's cause '{source}': {rendered}"
        );
    }

    /// The entity declares that its peers answer nothing, which the ingestor keeps: a bind its
    /// address refuses is a transient failure, and once its socket is ready the host's verification
    /// hook has no entity to look up.
    #[nervix_primitives::test]
    async fn a_pull_ingestor_whose_peers_answer_nothing_fails_transiently_and_verifies_nothing() {
        const BIND_BOUND: Duration = Duration::from_secs(60);
        assert_eq!(
            nervix_models::IngestorEntityCapabilities::external_answers_of(
                <ZeroMqPullIngestor as IngestorConnector>::KIND
            ),
            nervix_models::ExternalAnswers::None
        );
        let Ok(holder) = TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).await else {
            panic!("loopback has no free ephemeral port");
        };
        let Ok(taken) = holder.local_addr() else {
            panic!("a bound listener has no address");
        };
        let plan = ZeroMqPullIngestorPlan::new(
            vec![
                entry("addr", &format!("tcp://{taken}")),
                entry("bind", "true"),
                entry("handshake_timeout_ms", PEERS_GREET_WITHIN),
                entry("max_connections", "16"),
                entry("max_message_size", "1024"),
            ],
            ACCEPT_RETRY_DELAY,
        );
        let host = FakeIngestorHost::default().host();
        let mut ingestor = timeout(BIND_BOUND, ZeroMqPullIngestor::open(plan, &host, 0))
            .await
            .assured("opening a plan completes without waiting for the socket")
            .assured("opening a plan needs no free port");

        let refused = timeout(BIND_BOUND, ingestor.resume(&host))
            .await
            .assured("a bind to an occupied loopback port returns")
            .expect_err("the first listener still holds the port");
        assert_eq!(
            refused.current_context().outcome(),
            nervix_models::ConnectorOutcome::Transient
        );

        drop(holder);
        let resumed = timeout(BIND_BOUND, ingestor.resume(&host))
            .await
            .assured("a loopback bind completes")
            .assured("the retained ingestor can bind once the port is free");
        assert!(matches!(resumed, IngestorResume::Ready));
        assert!(
            ingestor.verify_entity(&host).is_none(),
            "a socket address names no entity the ingestor could look up"
        );
        ingestor
            .close()
            .await
            .assured("the ingestor can close its socket");
    }

    /// A peer that announces a frame larger than the client's `max_message_size` loses its
    /// connection before anything is reserved for the frame: a terabyte announced in a nine-byte
    /// header would abort the process if it were reserved. The ingestor keeps reading its other
    /// peers.
    #[nervix_primitives::test]
    async fn a_peer_announcing_more_than_max_message_size_loses_its_connection_and_other_peers_keep_arriving()
     {
        let mut bound = BoundIngestor::bind("1024").await;
        let mut hostile = bound.handshaken_peer().await;
        hostile.announce(AnnouncedFrame::Message, TERABYTE).await;

        bound
            .assert_drops_the_peer_and_reads_the_next(&mut hostile, "a frame announcing a terabyte")
            .await;
    }

    /// A peer that sends a second `READY` once its handshake is done loses its connection, since a
    /// command after the handshake breaks the protocol, and the ingestor keeps reading its other
    /// peers.
    #[nervix_primitives::test]
    async fn a_peer_that_sends_a_second_ready_loses_its_connection_and_other_peers_keep_arriving() {
        let mut bound = BoundIngestor::bind("1024").await;
        let mut hostile = bound.handshaken_peer().await;
        hostile.ready("PUSH").await;

        bound
            .assert_drops_the_peer_and_reads_the_next(&mut hostile, "a second READY")
            .await;
    }

    /// A peer that sends an empty command frame, a command without even its name's length, loses
    /// its connection, and the ingestor keeps reading its other peers.
    #[nervix_primitives::test]
    async fn a_peer_that_sends_an_empty_command_loses_its_connection_and_other_peers_keep_arriving()
    {
        let mut bound = BoundIngestor::bind("1024").await;
        let mut hostile = bound.handshaken_peer().await;
        hostile.send_command_frame(&[]).await;

        bound
            .assert_drops_the_peer_and_reads_the_next(&mut hostile, "an empty command")
            .await;
    }

    /// A peer whose command says its property holds more bytes than the frame has left loses its
    /// connection, and the ingestor keeps reading its other peers.
    #[nervix_primitives::test]
    async fn a_peer_whose_command_property_overruns_its_frame_loses_its_connection_and_other_peers_keep_arriving()
     {
        let mut bound = BoundIngestor::bind("1024").await;
        let mut hostile = bound.handshaken_peer().await;
        let mut overrun = vec![5];
        overrun.extend_from_slice(b"READY");
        overrun.push(11);
        overrun.extend_from_slice(b"Socket-Type");
        // The value claims 200 bytes, and the frame ends four bytes later.
        overrun.extend_from_slice(&200u32.to_be_bytes());
        overrun.extend_from_slice(b"PUSH");
        hostile.send_command_frame(&overrun).await;

        bound
            .assert_drops_the_peer_and_reads_the_next(
                &mut hostile,
                "a command whose property overruns its frame",
            )
            .await;
    }

    /// A peer that sends, in one write, twice as many empty frames as the client's
    /// `max_message_size` admits loses its connection at the first frame past the limit, and the
    /// ingestor keeps reading its other peers. The socket decodes the frames one after another, so
    /// the thousands of frames one read holds never deepen the stack of the task that reads them.
    #[nervix_primitives::test]
    async fn a_burst_of_empty_frames_past_max_message_size_loses_its_connection_and_other_peers_keep_arriving()
     {
        let mut bound = BoundIngestor::bind(ROOM_FOR_8192_EMPTY_FRAMES).await;
        let mut hostile = bound.handshaken_peer().await;
        hostile.send_empty_frames(16_384).await;

        bound
            .assert_drops_the_peer_and_reads_the_next(&mut hostile, "16,384 empty frames")
            .await;
    }

    /// A message of thousands of empty frames within the client's `max_message_size` arrives, its
    /// first frame as the payload, however many of its frames one read of the socket holds.
    #[nervix_primitives::test]
    async fn a_message_of_thousands_of_empty_frames_within_max_message_size_arrives() {
        let mut bound = BoundIngestor::bind(ROOM_FOR_8192_EMPTY_FRAMES).await;
        let mut peer = bound.handshaken_peer().await;
        // 8,000 empty frames and the two frames around them count 256,073 bytes, within 262,144.
        peer.send_message_frame(true, b"first").await;
        peer.send_empty_frames(8_000).await;
        peer.send_message_frame(false, b"last").await;

        let cancellation = IngestorReadCancellation::new();
        let batch = timeout(
            PEER_BOUND,
            bound
                .ingestor
                .next_batch(&bound.host, one_message(), &cancellation),
        )
        .await
        .assured("a message within the limit arrives")
        .assured("the read succeeds");
        let IngestorBatch::Messages(messages) = batch else {
            panic!("the read returns the message of thousands of frames");
        };
        let payloads: Vec<&[u8]> = messages.iter().map(IngestorMessage::payload).collect();
        assert_eq!(payloads, vec![b"first".as_slice()]);
    }
}
