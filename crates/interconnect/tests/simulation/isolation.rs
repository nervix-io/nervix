//! Pool isolation, bounded admission and resource release around a stalled peer.
//!
//! Layer: test harness outside the product layer order.
//!
//! - **Owns.** The three-host stalled-peer plan, including an occupied connector permit during
//!   replication, its bounded request fixtures and the capacity bounds it checks.
//! - **Depends on.** The transport fixture, the production request, stream and relay APIs, the
//!   transport and executor snapshots, and Turmoil link holds.
//! - **Must not know.** Runtime graphs, persistent stores, or connector behavior.

use std::{
    future::{Future, poll_fn},
    pin::Pin,
    task::Poll,
};

use error_stack::Report;
use futures_util::{StreamExt as _, future::join_all, stream};
use nervix_execution::{CpuPermitCounts, ExecutionConfig, ExecutorSnapshot, MemoryBudgets};
use nervix_interconnect::{
    ConnectionDirection, IncomingByteStream, InterconnectStreamRequest, ReceivedEnvelope,
    RelayAdmissionDecision, RelayAdmissionStatus, StreamHandlerError, StreamingResponse,
    TransferDirection, TransportSnapshot,
};
use nervix_models::{RemoteAckOutcome, RemoteAckResolution};
use nervix_primitives::{
    sync::{blocking::Mutex, mpsc, oneshot},
    task::JoinHandle,
};
use strum::EnumCount as _;
use ubyte::ByteUnit;

use super::*;

const HUB: &str = "hub";
const STALLED: &str = "stalled";
const HEALTHY: &str = "healthy";

/// Unanswered shared management operations the stalled peer holds concurrently on one joint
/// stream — more than the entire management connection's stream ceiling.
const HELD_MANAGEMENT_OPERATIONS: usize = 34;
/// The single joint stream carrying all held shared management operations to the stalled peer.
const SHARED_MANAGEMENT_STREAMS: usize = 1;
/// The acknowledgement stream the hub keeps open to the healthy peer once it has answered that
/// peer's relay delivery, in a management slot of its own subquota, for as long as the peer lives.
const ACKNOWLEDGEMENT_STREAMS_TO_THE_HEALTHY_PEER: usize = 1;
/// The management streams the hub leases once it has answered the healthy peer's relay delivery:
/// the stalled peer's shared stream and the acknowledgement stream to the healthy peer.
const MANAGEMENT_STREAMS_AFTER_HEALTHY_EXCHANGE: usize =
    SHARED_MANAGEMENT_STREAMS + ACKNOWLEDGEMENT_STREAMS_TO_THE_HEALTHY_PEER;
/// How many bulk receive windows the stalled peer's budget backs, bounding its concurrent
/// `Bulk::Transfer` streams to two so a third resource stream must wait.
const STALLED_BULK_TRANSFER_STREAMS: usize = 2;
/// Shared bulk requests one burst sends to a peer whose bulk connection has one shared stream.
const BURST_REQUESTS: usize = 11;
const STREAM_CHUNK_BYTES: usize = 16 * 1024;
/// Twice the default bulk receive window, so an unread stream stops at its window with as much
/// again left to send.
const STREAM_BYTES: u64 = 2 * 1024 * 1024;
/// The current serialized grant for this fixture's names, unit, decoded-size claim, empty row
/// metadata, original routed message position, captured acknowledgement timing group, optional
/// branch and one registrar.
const HELD_RELAY_METADATA_BYTES: u64 = 256;
/// How long one more shared management request waits for a stream on the saturated connection,
/// and one more resource stream for a reserved stream, before its caller stops waiting.
const SLOT_WAIT: Duration = Duration::from_millis(250);
/// The interval between reads inside a condition wait: one simulation tick.
const POLL: Duration = Duration::from_millis(1);
/// How long the hub watches two unread streams on a live connection before their reader reads
/// them: far longer than any per-stream timer could have held them.
const STALLED_STREAM_HOLD: Duration = Duration::from_secs(30);

/// A shared management operation the stalled peer accepts and never answers.
#[derive(Debug, Archive, Serialize, Deserialize)]
struct StalledOperation;

#[derive(Debug, Archive, Serialize, Deserialize, PartialEq, Eq)]
struct StalledOperationResponse;

impl InterconnectRequest for StalledOperation {
    type Response = StalledOperationResponse;

    const NAME: &'static str = "simulation_stalled_operation";
    const CLASS: PoolClass = PoolClass::Management;
}

/// A shared management operation answered at once.
#[derive(Debug, Archive, Serialize, Deserialize)]
struct ManagementProbe;

#[derive(Debug, Archive, Serialize, Deserialize, PartialEq, Eq)]
struct ManagementProbeResponse {
    peer: ClusterNodeName,
}

impl InterconnectRequest for ManagementProbe {
    type Response = ManagementProbeResponse;

    const NAME: &'static str = "simulation_management_probe";
    const CLASS: PoolClass = PoolClass::Management;
}

/// A management operation on the reserved relay-cancellation streams.
#[derive(Debug, Archive, Serialize, Deserialize)]
struct CancellationProbe;

#[derive(Debug, Archive, Serialize, Deserialize, PartialEq, Eq)]
struct CancellationProbeResponse;

impl InterconnectRequest for CancellationProbe {
    type Response = CancellationProbeResponse;

    const NAME: &'static str = "simulation_cancellation_probe";
    const CLASS: PoolClass = PoolClass::Management;
    const SUBQUOTA: RequestSubquota = RequestSubquota::Cancellation;
}

/// A management operation on the reserved discovery streams gossip uses.
#[derive(Debug, Archive, Serialize, Deserialize)]
struct DiscoveryProbe;

#[derive(Debug, Archive, Serialize, Deserialize, PartialEq, Eq)]
struct DiscoveryProbeResponse;

impl InterconnectRequest for DiscoveryProbe {
    type Response = DiscoveryProbeResponse;

    const NAME: &'static str = "simulation_discovery_probe";
    const CLASS: PoolClass = PoolClass::Management;
    const SUBQUOTA: RequestSubquota = RequestSubquota::Discovery;
}

/// A small typed request on the bulk pool, encoded and decoded in the poll that handles it.
#[derive(Debug, Archive, Serialize, Deserialize)]
struct BulkProbe;

#[derive(Debug, Archive, Serialize, Deserialize, PartialEq, Eq)]
struct BulkProbeResponse;

impl InterconnectRequest for BulkProbe {
    type Response = BulkProbeResponse;

    const NAME: &'static str = "simulation_bulk_probe";
    const CLASS: PoolClass = PoolClass::Bulk;
}

/// One follower append in the transport's consensus replication subquota.
#[derive(Debug, Archive, Serialize, Deserialize)]
struct AppendProbe {
    last_index: u64,
}

#[derive(Debug, Archive, Serialize, Deserialize, PartialEq, Eq)]
struct AppendReceipt {
    last_index: u64,
}

impl InterconnectRequest for AppendProbe {
    type Response = AppendReceipt;

    const NAME: &'static str = "simulation_consensus_append";
    const CLASS: PoolClass = PoolClass::Replication;
    const SUBQUOTA: RequestSubquota = RequestSubquota::Append;
}

/// A management operation on the reserved consensus lane.
#[derive(Debug, Archive, Serialize, Deserialize)]
struct ConsensusProbe;

#[derive(Debug, Archive, Serialize, Deserialize, PartialEq, Eq)]
struct ConsensusProbeResponse;

impl InterconnectRequest for ConsensusProbe {
    type Response = ConsensusProbeResponse;

    const NAME: &'static str = "simulation_consensus_probe";
    const CLASS: PoolClass = PoolClass::Management;
    const SUBQUOTA: RequestSubquota = RequestSubquota::Consensus;
}

/// A flow-controlled resource stream the hub produces in charged chunks.
#[derive(Debug, Archive, Serialize, Deserialize)]
struct ResourceStream;

impl InterconnectStreamRequest for ResourceStream {
    const NAME: &'static str = "simulation_resource_stream";
}

/// Permit counts fixed independently of the machine, so every replay admits the same jobs.
fn executor(bulk_window: Option<ByteUnit>) -> Executor {
    let mut budgets = MemoryBudgets::default();
    if let Some(bulk_window) = bulk_window {
        budgets.bulk_window = bulk_window;
    }
    Executor::new(ExecutionConfig {
        permits: CpuPermitCounts {
            data_path: NonZeroUsize::MIN,
            password: NonZeroUsize::MIN,
            control: NonZeroUsize::MIN,
        },
        connector_blocking_permits: Some(NonZeroUsize::MIN),
        budgets,
        ..ExecutionConfig::default()
    })
    .assured("the fixture keeps valid budgets and operation limits")
}

async fn bind_host(
    name: &'static str,
    credentials: Credentials,
    seed: u64,
    executor: Executor,
) -> (Transport, IncomingEnvelopes) {
    let mut options = TransportOptions::default();
    let entropy = SimulatedEntropy::new(seed, name);
    options.entropy = TransportEntropy::from_source(move || entropy.next_u64());
    Transport::bind(
        SocketAddr::from((Ipv4Addr::UNSPECIFIED, PORT)),
        TransportIdentity {
            cluster_id: CLUSTER.to_string(),
            node_id: node(name),
            advertised_host: name.to_string(),
            join_terms: fixture_join_terms(),
        },
        credentials.bundle(),
        options,
        executor,
        PeerResolver::simulated(),
    )
    .await
    .assured("fixture transport binds on its simulated host")
}

fn node(name: &str) -> ClusterNodeName {
    ClusterNodeName::parse(name).assured("fixture node names are valid")
}

fn live(names: &[&str]) -> BTreeSet<ClusterNodeName> {
    names.iter().map(|name| node(name)).collect()
}

/// Poll `future` exactly once, so the caller can observe what that first poll admitted.
async fn poll_once<F: Future>(future: Pin<&mut F>) -> Poll<F::Output> {
    let mut future = Some(future);
    poll_fn(|context| {
        let future = future.take().assured("the poll function runs once");
        Poll::Ready(future.poll(context))
    })
    .await
}

/// The ceilings every observation of one host is checked against.
#[derive(Debug, Clone, Copy)]
struct HostBounds {
    peers: usize,
}

impl HostBounds {
    /// No pool, stream partition or memory budget exceeds its configured bound, and no CPU
    /// semaphore runs more jobs than it has permits.
    fn check(self, host: &str, transport: &Transport, observation: &Observation) {
        for class in PoolClass::ALL {
            let connection_limit = self
                .peers
                .checked_mul(class.connections_per_peer())
                .assured("fixture peer counts are small");
            for direction in [ConnectionDirection::Outbound, ConnectionDirection::Inbound] {
                let connections = observation.connections(direction, class);
                assert!(
                    connections <= connection_limit,
                    "{host} holds {connections} {direction:?} {class:?} connections for {} peers: \
                     {observation:?}",
                    self.peers
                );
            }
            let slot_limit = observation
                .connections(ConnectionDirection::Outbound, class)
                .checked_mul(transport.stream_slots_per_connection(class))
                .assured("fixture connection counts are small");
            assert!(
                observation.leased(class) <= slot_limit,
                "{host} leased more {class:?} streams than its connections carry: {observation:?}"
            );
        }
        let executor = &observation.executor;
        for (_, permits) in executor.semaphores() {
            assert!(
                permits.running <= permits.permits,
                "{host}: {observation:?}"
            );
        }
        for budget in [
            executor.management_memory,
            executor.commands_memory,
            executor.bulk_memory,
            executor.bulk_window_memory,
            executor.credentials_memory,
        ] {
            assert!(
                budget.reserved_bytes <= budget.capacity_bytes,
                "{host}: {observation:?}"
            );
        }
        // No extra lets its kind of work past Data by more than its allowance.
        for extra in nervix_execution::DataExtra::ALL {
            assert!(
                executor.data.extra_used(extra) <= executor.data.limits.extra(extra).as_u64(),
                "{host}: {observation:?}"
            );
        }
    }
}

/// One read of everything a host's transport and executor hold.
#[derive(Debug)]
struct Observation {
    transport: TransportSnapshot,
    executor: ExecutorSnapshot,
}

impl Observation {
    fn read(transport: &Transport, executor: &Executor) -> Self {
        Self {
            transport: transport.snapshot(),
            executor: executor.snapshot(),
        }
    }

    fn connections(&self, direction: ConnectionDirection, class: PoolClass) -> usize {
        self.transport.connections[direction.index()][class.index()]
    }

    fn connections_by_class(&self, direction: ConnectionDirection) -> [usize; PoolClass::COUNT] {
        self.transport.connections[direction.index()]
    }

    fn leased(&self, class: PoolClass) -> usize {
        self.transport.leased_streams[class.index()]
    }

    /// The memory in the node's total charged for the channel watermarks this host retains, and
    /// for `pending` more whose charge an outstanding relay attempt holds until its outcome is
    /// recorded.
    fn watermark_bytes(&self, pending: usize) -> u64 {
        let watermarks = self
            .transport
            .relay_channel_watermarks
            .checked_add(pending)
            .assured("a fixture host retains a handful of watermarks");
        u64::try_from(watermarks)
            .assured("a handful of watermarks fits u64")
            .checked_mul(Transport::relay_channel_watermark_bytes())
            .assured("a handful of watermark charges fits u64")
    }

    fn pending(&self, direction: ConnectionDirection, subquota: RequestSubquota) -> usize {
        self.transport.pending_operations[direction.index()][subquota.index()]
    }

    fn bulk_sent(&self) -> u64 {
        self.transport.counters.bulk_bytes[PoolClass::Bulk.index()][TransferDirection::Sent.index()]
    }

    /// Nothing is leased, admitted, waiting, running or charged.
    fn assert_released(&self, host: &str) {
        assert!(
            self.transport
                .leased_streams
                .iter()
                .all(|leased| *leased == 0),
            "{host}: {self:?}"
        );
        assert!(
            self.transport
                .pending_operations
                .iter()
                .flatten()
                .all(|pending| *pending == 0),
            "{host}: {self:?}"
        );
        assert_eq!(self.transport.relay_attempts, 0, "{host}: {self:?}");
        assert_eq!(self.transport.relay_grants, 0, "{host}: {self:?}");
        let executor = &self.executor;
        for (_, permits) in executor.semaphores() {
            assert_eq!(permits.running, 0, "{host}: {self:?}");
            assert_eq!(permits.waiting, 0, "{host}: {self:?}");
        }
        assert_eq!(executor.data.total_bytes, 0, "{host}: {self:?}");
        for budget in [
            executor.management_memory,
            executor.commands_memory,
            executor.bulk_memory,
            executor.bulk_window_memory,
            executor.credentials_memory,
        ] {
            assert_eq!(budget.reserved_bytes, 0, "{host}: {self:?}");
        }
    }
}

/// The pools one peer holds to another once every preconnected class is ready: management,
/// commands, replication and relay open with the peer, bulk only once it is leased.
fn peer_pools(with_bulk: bool) -> [usize; PoolClass::COUNT] {
    let mut pools = [0; PoolClass::COUNT];
    for class in PoolClass::ALL {
        if class == PoolClass::Bulk && !with_bulk {
            continue;
        }
        pools[class.index()] = class.connections_per_peer();
    }
    pools
}

fn add_pools(
    left: [usize; PoolClass::COUNT],
    right: [usize; PoolClass::COUNT],
) -> [usize; PoolClass::COUNT] {
    std::array::from_fn(|index| {
        left[index]
            .checked_add(right[index])
            .assured("fixture pool counts are small")
    })
}

/// What the hub asks a peer host to do next, and where the answer goes.
#[derive(Debug)]
enum PeerCommand {
    /// Register the hub and wait until every preconnected pool to it is ready.
    Connect(oneshot::Sender<()>),
    /// Exchange shared management work, liveness, a typed Arrow batch and an admitted relay batch.
    Exchange(oneshot::Sender<()>),
    /// Read one complete resource stream.
    ReadStream(oneshot::Sender<u64>),
    /// Open one resource stream and leave it unread.
    StallStream(oneshot::Sender<()>),
    /// Open one resource stream beyond the connection's reserved streams, and report its wait.
    OverflowResourceSlots(oneshot::Sender<Duration>),
    /// Read what the unread streams let through before their reset, then drop them.
    ReleaseStreams(oneshot::Sender<u64>),
    /// Send one relay batch the hub holds without admitting.
    SendHeldRelay(oneshot::Sender<RelayDelivery>),
    CancelRelay {
        delivery: RelayDelivery,
        reply: oneshot::Sender<RelayAdmissionStatus>,
    },
    /// Shut the transport down and report how long that took.
    Shutdown(oneshot::Sender<Duration>),
}

/// The hub's end of one peer host's command channel.
struct PeerLink {
    node: ClusterNodeName,
    commands: mpsc::Sender<PeerCommand>,
}

impl PeerLink {
    async fn call<T>(&self, command: impl FnOnce(oneshot::Sender<T>) -> PeerCommand) -> T {
        let (reply, answer) = oneshot::channel();
        self.commands
            .send(command(reply))
            .await
            .assured("peer hosts serve commands until the hub drops its link");
        answer
            .await
            .assured("peer hosts answer every command they accept")
    }
}

/// One peer host's transport and the work it holds between commands.
struct PeerHost {
    name: &'static str,
    transport: Transport,
    incoming: IncomingEnvelopes,
    executor: Executor,
    hub: ClusterNodeName,
    trace: SemanticTrace,
    streams: Vec<IncomingByteStream>,
    next_delivery: RelayDelivery,
    next_ack_id: u64,
}

impl PeerHost {
    const BOUNDS: HostBounds = HostBounds { peers: 1 };

    async fn serve(mut self, mut commands: mpsc::Receiver<PeerCommand>) -> Result<(), io::Error> {
        while let Some(command) = commands.recv().await {
            nervix_primitives::task::consume_budget().await;
            match command {
                PeerCommand::Connect(reply) => {
                    self.connect().await;
                    Self::answer(reply, ());
                }
                PeerCommand::Exchange(reply) => {
                    self.exchange().await;
                    Self::answer(reply, ());
                }
                PeerCommand::ReadStream(reply) => {
                    let bytes = self.read_stream().await;
                    Self::answer(reply, bytes);
                }
                PeerCommand::StallStream(reply) => {
                    self.stall_stream().await;
                    Self::answer(reply, ());
                }
                PeerCommand::OverflowResourceSlots(reply) => {
                    let waited = self.overflow_resource_slots().await;
                    Self::answer(reply, waited);
                }
                PeerCommand::ReleaseStreams(reply) => {
                    let received = self.release_streams().await;
                    Self::answer(reply, received);
                }
                PeerCommand::SendHeldRelay(reply) => {
                    let delivery = self.send_held_relay().await;
                    Self::answer(reply, delivery);
                }
                PeerCommand::CancelRelay { delivery, reply } => {
                    let status = self
                        .transport
                        .cancel_relay(
                            &self.hub,
                            delivery,
                            nervix_models::RemoteAckTiming::default(),
                        )
                        .await
                        .assured("the hub answers relay cancellation");
                    self.trace.record(
                        self.name,
                        format!("cancelled relay {delivery:?}: {status:?}"),
                    );
                    Self::answer(reply, status);
                }
                PeerCommand::Shutdown(reply) => {
                    let took = self.shut_down().await;
                    Self::answer(reply, took);
                }
            }
        }
        Ok(())
    }

    fn answer<T: std::fmt::Debug>(reply: oneshot::Sender<T>, value: T) {
        reply
            .send(value)
            .assured("the hub awaits every command answer");
    }

    fn observe(&self) -> Observation {
        let observation = Observation::read(&self.transport, &self.executor);
        Self::BOUNDS.check(self.name, &self.transport, &observation);
        observation
    }

    async fn connect(&mut self) {
        register_peer(&self.transport, HUB).await;
        wait_for_connection(&self.transport, &self.hub).await;
        self.observe();
        self.trace.record(self.name, "pools to the hub ready");
    }

    async fn exchange(&mut self) {
        let probe = self
            .transport
            .request(&self.hub, ManagementProbe)
            .await
            .assured("the hub answers shared management work");
        assert_eq!(probe.peer, *self.transport.node_id());
        assert_liveness(&self.transport, &self.hub).await;
        let append = self
            .transport
            .request(&self.hub, AppendProbe { last_index: 2 })
            .await
            .assured("the hub answers replication while its connector permit is occupied");
        assert_eq!(append.last_index, 2);
        let batch = self
            .transport
            .request(&self.hub, BatchRequest { ipc: arrow_batch() })
            .await
            .assured("the hub answers a typed Arrow batch on the commands pool");
        assert_eq!(batch.rows, 3);
        let payload = self.next_relay();
        let delivery = payload.delivery;
        let registration = payload
            .admission
            .clone()
            .assured("fixture relays register an admission");
        self.transport
            .send(&self.hub, Envelope::RelayPayload(payload))
            .await
            .assured("the hub grants and receives the relay body");
        let resolved = nervix_primitives::time::timeout(HOST_DEADLINE, async {
            loop {
                let received = self
                    .incoming
                    .recv()
                    .await
                    .assured("the peer's incoming queue stays open");
                let Envelope::Ack(RemoteAckResolution {
                    registration: resolved,
                    outcome,
                }) = received.envelope
                else {
                    panic!("only relay outcomes reach a peer's application queue");
                };
                assert_eq!(resolved, registration);
                // The hub reports progress while admission is unresolved; it changes no outcome.
                if let RemoteAckOutcome::Alive = outcome {
                    continue;
                }
                return outcome;
            }
        })
        .await
        .assured("the hub admits the relay within the simulated deadline");
        assert!(matches!(resolved, RemoteAckOutcome::Ack), "{resolved:?}");
        self.observe();
        self.trace.record(
            self.name,
            format!("management, liveness, replication, commands and relay {delivery:?} completed"),
        );
    }

    async fn read_stream(&mut self) -> u64 {
        let mut stream = self
            .transport
            .request_stream(&self.hub, ResourceStream)
            .await
            .assured("the hub opens a resource stream for the healthy peer");
        let mut received = 0_u64;
        while let Some(chunk) = stream
            .next_chunk()
            .await
            .assured("the healthy peer reads the whole stream")
        {
            nervix_primitives::task::consume_budget().await;
            let length = u64::try_from(chunk.len()).assured("chunk lengths fit in u64");
            received = received
                .checked_add(length)
                .assured("the stream is bounded by its declared length");
        }
        drop(stream);
        let observation = self.observe();
        assert_eq!(observation.leased(PoolClass::Bulk), 0);
        self.trace
            .record(self.name, format!("read {received} streamed bytes"));
        received
    }

    async fn stall_stream(&mut self) {
        let stream = self
            .transport
            .request_stream(&self.hub, ResourceStream)
            .await
            .assured("the hub opens a resource stream");
        assert_eq!(stream.content_length(), STREAM_BYTES);
        self.streams.push(stream);
        let observation = self.observe();
        assert_eq!(observation.leased(PoolClass::Bulk), self.streams.len());
        let streams = u64::try_from(self.streams.len()).assured("fixture stream counts are small");
        let windows = TransportOptions::default()
            .peer_receive
            .unwrap_or_default()
            .bulk_window_bytes
            .value()
            .as_u64()
            .checked_mul(streams)
            .assured("fixture stream windows are small");
        assert_eq!(
            observation.executor.bulk_window_memory.reserved_bytes, windows,
            "every unread stream backs exactly its one window"
        );
        assert_eq!(
            observation.pending(ConnectionDirection::Outbound, RequestSubquota::Transfer),
            self.streams.len()
        );
        self.trace.record(
            self.name,
            format!(
                "resource stream {} opened and left unread",
                self.streams.len()
            ),
        );
    }

    async fn overflow_resource_slots(&mut self) -> Duration {
        let started = turmoil::elapsed();
        let error = match self
            .transport
            .request_stream_waiting_until(
                &self.hub,
                nervix_interconnect::ExchangeDeadline::Caller(
                    nervix_primitives::time::Instant::now() + SLOT_WAIT,
                ),
                || ResourceStream,
            )
            .await
        {
            Ok(_) => panic!("both reserved resource streams are leased"),
            Err(error) => error,
        };
        assert!(
            matches!(
                error.current_context(),
                RequestError::DeadlinePassed {
                    deadline: nervix_interconnect::ExchangeDeadlineKind::Caller,
                    ..
                }
            ),
            "the third stream ends at its caller's deadline: {error:?}"
        );
        let waited = turmoil::elapsed()
            .checked_sub(started)
            .assured("simulated time does not run backwards");
        let observation = self.observe();
        assert_eq!(observation.leased(PoolClass::Bulk), self.streams.len());
        assert_eq!(
            observation.pending(ConnectionDirection::Outbound, RequestSubquota::Transfer),
            self.streams.len()
        );
        self.trace.record(
            self.name,
            format!("a third resource stream waited {waited:?} for a reserved stream"),
        );
        waited
    }

    async fn release_streams(&mut self) -> u64 {
        let mut received = 0_u64;
        for mut stream in self.streams.drain(..) {
            loop {
                nervix_primitives::task::consume_budget().await;
                match stream.next_chunk().await {
                    Ok(Some(chunk)) => {
                        let length = u64::try_from(chunk.len()).assured("chunk lengths fit in u64");
                        received = received
                            .checked_add(length)
                            .assured("streams are bounded by their declared length");
                    }
                    Ok(None) => break,
                    Err(error) => {
                        panic!("a held stream on a live connection completes: {error:?}")
                    }
                }
            }
        }
        let observation = self.observe();
        assert_eq!(observation.leased(PoolClass::Bulk), 0);
        assert_eq!(
            observation.pending(ConnectionDirection::Outbound, RequestSubquota::Transfer),
            0
        );
        assert_eq!(observation.executor.bulk_memory.reserved_bytes, 0);
        assert_eq!(observation.executor.bulk_window_memory.reserved_bytes, 0);
        self.trace.record(
            self.name,
            format!(
                "held streams read to their end, {received} bytes; leases and windows returned"
            ),
        );
        received
    }

    async fn send_held_relay(&mut self) -> RelayDelivery {
        let payload = self.next_relay();
        let delivery = payload.delivery;
        self.transport
            .send(&self.hub, Envelope::RelayPayload(payload))
            .await
            .assured("the hub grants and receives the relay body");
        self.trace.record(
            self.name,
            format!("relay {delivery:?} body received by the hub"),
        );
        delivery
    }

    fn next_relay(&mut self) -> RelayPayload {
        let delivery = self.next_delivery;
        self.next_delivery.sequence = delivery
            .sequence
            .checked_add(1)
            .assured("the fixture sends a handful of batches per channel");
        let ack_id = self.next_ack_id;
        self.next_ack_id = ack_id
            .checked_add(1)
            .assured("the fixture registers a handful of acknowledgements");
        let batch_ipc = self
            .executor
            .try_charge_owned(DataKind::Transfer, arrow_batch())
            .assured("the Arrow fixture fits the node's total");
        RelayPayload {
            ack_timing: nervix_models::RemoteAckTiming::default(),
            decoded_bytes: 0,
            delivery,
            route: nervix_interconnect::RelayPayloadRoute::Routed(
                nervix_interconnect::RelayMessagePosition::new([1; 16], 0),
            ),
            domain: DomainName::parse("simulated").assured("fixture domain is valid"),
            relay: RelayName::parse("records").assured("fixture relay is valid"),
            unit: nervix_models::Unit::SINGLE,
            branch: None,
            key: nervix_models::RemoteBranchKey::Unparametrized,
            batch_ipc,
            metadata: Vec::new(),
            acks: Vec::new(),
            admission: Some(fixture_registration(ack_id, &self.transport)),
        }
    }

    async fn shut_down(&mut self) -> Duration {
        let started = turmoil::elapsed();
        self.transport.shutdown(super::teardown_ceiling()).await;
        let took = turmoil::elapsed()
            .checked_sub(started)
            .assured("simulated time does not run backwards");
        while self.incoming.try_recv().is_ok() {
            nervix_primitives::task::consume_budget().await;
        }
        let observation = self.observe();
        observation.assert_released(self.name);
        assert!(
            observation
                .transport
                .connections
                .iter()
                .flatten()
                .all(|connections| *connections == 0),
            "{}: {observation:?}",
            self.name
        );
        self.trace
            .record(self.name, format!("transport shut down after {took:?}"));
        took
    }
}

/// The hub's application side of relay delivery: it admits a batch and sends its terminal outcome,
/// or holds it unadmitted.
struct RelayIngress {
    incoming: IncomingEnvelopes,
    transport: Transport,
}

impl RelayIngress {
    async fn next_from(&mut self, peer: &ClusterNodeName) -> ReceivedEnvelope {
        let received = nervix_primitives::time::timeout(HOST_DEADLINE, self.incoming.recv())
            .await
            .assured("the relay reaches the hub within the simulated deadline")
            .assured("the hub's incoming queue stays open");
        assert_eq!(&received.peer_node_id, peer);
        let Envelope::RelayPayload(ref body) = received.envelope else {
            panic!("only relay batches reach the hub's application queue");
        };
        assert_eq!(decode_arrow(&body.batch_ipc), 3);
        received
    }

    async fn admit_next(&mut self, peer: &ClusterNodeName) -> RelayDelivery {
        let received = self.next_from(peer).await;
        let Envelope::RelayPayload(ref body) = received.envelope else {
            panic!("next_from returns relay batches only");
        };
        let delivery = body.delivery;
        let registration = body
            .admission
            .clone()
            .assured("fixture relays register an admission");
        assert_eq!(
            received
                .relay_admission
                .as_ref()
                .assured("a received relay carries its admission")
                .admit(),
            RelayAdmissionDecision::Admitted
        );
        drop(received);
        self.transport
            .send(
                peer,
                Envelope::Ack(registration.resolution(RemoteAckOutcome::Ack)),
            )
            .await
            .assured("the terminal outcome reaches the sender over reserved capacity");
        delivery
    }
}

/// How many handlers of the never-answered operation the stalled peer started and dropped.
struct StalledHandlers {
    started: watch::Receiver<usize>,
    dropped: watch::Receiver<usize>,
}

/// Counts one dropped handler of the never-answered operation.
struct HandlerDropProbe {
    dropped: watch::Sender<usize>,
}

impl Drop for HandlerDropProbe {
    fn drop(&mut self) {
        self.dropped.send_modify(|count| {
            *count = count
                .checked_add(1)
                .assured("the hub sends a bounded number of operations");
        });
    }
}

/// The hub: the node whose capacity the plan observes, and the host that drives both peers.
struct HubHost {
    transport: Transport,
    ingress: RelayIngress,
    executor: Executor,
    trace: SemanticTrace,
    stalled: PeerLink,
    healthy: PeerLink,
    handlers: StalledHandlers,
    held: Vec<JoinHandle<Result<StalledOperationResponse, Report<RequestError>>>>,
}

impl HubHost {
    const BOUNDS: HostBounds = HostBounds { peers: 2 };

    async fn run(mut self) -> Result<(), io::Error> {
        self.connect().await;
        self.saturate_stalled_management().await;
        self.burst_bulk_requests().await;
        self.stall_bulk_flow_control().await;
        self.isolate_relay_channels().await;
        self.hold_stalled_link().await;
        self.retire_stalled_peer().await;
        self.tear_down_stalled_host().await;
        self.release_stalled_link().await;
        self.finish().await;
        Ok(())
    }

    fn observe(&self) -> Observation {
        let observation = Observation::read(&self.transport, &self.executor);
        Self::BOUNDS.check(HUB, &self.transport, &observation);
        observation
    }

    /// Read the hub every tick until `condition` holds; every read is checked against the bounds.
    async fn wait_until(
        &self,
        what: &str,
        condition: impl Fn(&Observation) -> bool,
    ) -> Observation {
        let waited = nervix_primitives::time::timeout(HOST_DEADLINE, async {
            loop {
                nervix_primitives::task::consume_budget().await;
                let observation = self.observe();
                if condition(&observation) {
                    return observation;
                }
                nervix_primitives::time::sleep(POLL).await;
            }
        })
        .await;
        match waited {
            Ok(observation) => observation,
            Err(_) => panic!("the hub never observed {what}: {:?}", self.observe()),
        }
    }

    /// Poll `future` once per tick until `condition` holds of the hub, and return that reading:
    /// the future is not polled again, so the reading stays what the poll that met it left.
    async fn poll_until<F: Future>(
        &self,
        what: &str,
        mut future: Pin<&mut F>,
        condition: impl Fn(&Observation) -> bool,
    ) -> Observation {
        let waited = nervix_primitives::time::timeout(HOST_DEADLINE, async {
            loop {
                assert!(
                    poll_once(future.as_mut()).await.is_pending(),
                    "the future finished before the hub observed {what}"
                );
                let observation = self.observe();
                if condition(&observation) {
                    return observation;
                }
                nervix_primitives::time::sleep(POLL).await;
            }
        })
        .await;
        match waited {
            Ok(observation) => observation,
            Err(_) => panic!("the hub never observed {what}: {:?}", self.observe()),
        }
    }

    /// The same wait, also returning the simulated time the condition was first observed.
    async fn wait_until_at(
        &self,
        what: &str,
        condition: impl Fn(&Observation) -> bool,
    ) -> (Observation, Duration) {
        let observation = self.wait_until(what, condition).await;
        (observation, turmoil::elapsed())
    }

    fn since(started: Duration) -> Duration {
        turmoil::elapsed()
            .checked_sub(started)
            .assured("simulated time does not run backwards")
    }

    async fn exchange_with_healthy(&mut self) {
        let Self {
            ingress,
            healthy,
            trace,
            ..
        } = self;
        let ((), delivery) = tokio::join!(
            healthy.call(PeerCommand::Exchange),
            ingress.admit_next(&healthy.node)
        );
        trace.record(
            HUB,
            format!("admitted the healthy peer's relay {delivery:?}"),
        );
    }

    async fn connect(&mut self) {
        for peer in [STALLED, HEALTHY] {
            register_peer(&self.transport, peer).await;
        }
        tokio::join!(
            self.stalled.call(PeerCommand::Connect),
            self.healthy.call(PeerCommand::Connect)
        );
        wait_for_connection(&self.transport, &self.stalled.node).await;
        wait_for_connection(&self.transport, &self.healthy.node).await;
        let ready = self.observe();
        ready.assert_released(HUB);
        let expected = add_pools(peer_pools(false), peer_pools(false));
        assert_eq!(
            ready.connections_by_class(ConnectionDirection::Outbound),
            expected
        );
        self.trace.record(HUB, "pools ready to both peers");
    }

    /// A slow peer holds many shared management operations concurrently on one joint stream.
    /// Every independent management lane on that same connection and every pool to the other peer
    /// stay usable, and a caller whose deadline passes withdraws its own operation without
    /// disturbing the rest.
    async fn saturate_stalled_management(&mut self) {
        for sequence in 1..=HELD_MANAGEMENT_OPERATIONS {
            nervix_primitives::task::consume_budget().await;
            let transport = self.transport.clone();
            let peer = self.stalled.node.clone();
            self.held.push(nervix_primitives::task::spawn(async move {
                transport.request(&peer, StalledOperation).await
            }));
            wait_for_count(&mut self.handlers.started, sequence).await;
        }
        let saturated = self.observe();
        assert_eq!(
            saturated.leased(PoolClass::Management),
            SHARED_MANAGEMENT_STREAMS
        );
        assert_eq!(
            saturated.pending(ConnectionDirection::Outbound, RequestSubquota::Shared),
            HELD_MANAGEMENT_OPERATIONS
        );
        self.trace.record(
            HUB,
            format!(
                "{HELD_MANAGEMENT_OPERATIONS} shared management operations held on \
                 {SHARED_MANAGEMENT_STREAMS} stream by the stalled peer"
            ),
        );

        let started = turmoil::elapsed();
        let error = match self
            .transport
            .request_by(
                &self.stalled.node,
                StalledOperation,
                nervix_interconnect::ExchangeDeadline::Caller(
                    nervix_primitives::time::Instant::now() + SLOT_WAIT,
                ),
            )
            .await
        {
            Ok(_) => panic!("the stalled peer never answers"),
            Err(error) => error,
        };
        assert!(
            matches!(
                error.current_context(),
                RequestError::DeadlinePassed {
                    deadline: nervix_interconnect::ExchangeDeadlineKind::Caller,
                    ..
                }
            ),
            "{error:?}"
        );
        let waited = Self::since(started);
        assert!(waited >= SLOT_WAIT, "{waited:?}");
        wait_for_count(&mut self.handlers.dropped, 1).await;
        let after_wait = self.observe();
        assert_eq!(
            after_wait.leased(PoolClass::Management),
            SHARED_MANAGEMENT_STREAMS
        );
        assert_eq!(
            after_wait.pending(ConnectionDirection::Outbound, RequestSubquota::Shared),
            HELD_MANAGEMENT_OPERATIONS
        );
        self.trace.record(
            HUB,
            format!(
                "one more shared operation expired after {waited:?} and withdrew cleanly at the \
                 stalled peer"
            ),
        );

        assert_liveness(&self.transport, &self.stalled.node).await;
        assert_eq!(
            self.transport
                .request(&self.stalled.node, ConsensusProbe)
                .await
                .assured("the consensus lane remains isolated"),
            ConsensusProbeResponse
        );
        assert_eq!(
            self.transport
                .request(&self.stalled.node, CancellationProbe)
                .await
                .assured("the cancellation lane remains isolated"),
            CancellationProbeResponse
        );
        assert_eq!(
            self.transport
                .request(&self.stalled.node, DiscoveryProbe)
                .await
                .assured("the discovery lane remains isolated"),
            DiscoveryProbeResponse
        );
        self.trace.record(
            HUB,
            "liveness, consensus, cancellation and discovery reached the stalled peer on \
             independent lanes",
        );

        let probe = self
            .transport
            .request(&self.healthy.node, ManagementProbe)
            .await
            .assured("the healthy peer's management pool is separate");
        assert_eq!(probe.peer, *self.transport.node_id());
        self.exchange_with_healthy().await;
        self.wait_until(
            "isolated management lanes to close after their probes returned",
            |observation| {
                observation.leased(PoolClass::Management)
                    == MANAGEMENT_STREAMS_AFTER_HEALTHY_EXCHANGE
            },
        )
        .await;
        self.trace
            .record(HUB, "the healthy peer's pools served the hub and the peer");
    }

    /// A burst of shared bulk requests to one peer shares one joint bulk stream while a liveness
    /// request in the same pass runs on its own management lane. The requests and their answers
    /// are small, so each is encoded and decoded in the poll that handles it and none takes a
    /// data-path permit; every request of the burst is answered and the bulk class drains.
    async fn burst_bulk_requests(&mut self) {
        let before = self.observe();
        let in_flight_before =
            before.pending(ConnectionDirection::Outbound, RequestSubquota::Shared);
        self.transport
            .request(&self.healthy.node, BulkProbe)
            .await
            .assured("an uncontended bulk request completes");
        self.wait_until("the warm-up bulk stream to close", |observation| {
            observation.leased(PoolClass::Bulk) == 0
                && observation.executor.bulk_memory.reserved_bytes
                    == before.executor.bulk_memory.reserved_bytes
        })
        .await;

        let requests =
            (0..BURST_REQUESTS).map(|_| self.transport.request(&self.healthy.node, BulkProbe));
        let mut burst = Box::pin(join_all(requests));
        let mut control = Box::pin(self.transport.request(&self.healthy.node, LivenessRequest));
        let in_flight = self
            .poll_until(
                "the burst of shared bulk requests in flight on one stream",
                burst.as_mut(),
                |observation| {
                    observation.pending(ConnectionDirection::Outbound, RequestSubquota::Shared)
                        == in_flight_before
                            .checked_add(BURST_REQUESTS)
                            .assured("the burst is small")
                },
            )
            .await;
        assert!(poll_once(control.as_mut()).await.is_pending());
        assert!(
            in_flight.leased(PoolClass::Bulk) <= 1,
            "every shared bulk request shares at most one joint stream: {in_flight:?}"
        );
        assert_eq!(
            in_flight.executor.data_path.admitted, before.executor.data_path.admitted,
            "neither the burst nor the liveness request waits for a data-path permit: \
             {in_flight:?}"
        );
        self.trace.record(
            HUB,
            format!(
                "{BURST_REQUESTS} bulk requests in flight on one stream; liveness request sent"
            ),
        );

        let (results, liveness) = tokio::join!(burst, control);
        let liveness = liveness.assured("liveness runs beside a burst of bulk requests");
        assert_eq!(liveness.peer, *self.transport.node_id());
        for (index, result) in results.iter().enumerate() {
            if let Err(error) = result {
                panic!("bulk request {index} of the burst is answered: {error:?}");
            }
        }
        let answered = self.observe();
        assert_eq!(
            answered.executor.data_path.admitted, before.executor.data_path.admitted,
            "small requests and their answers take no data-path permit: {answered:?}"
        );
        let bulk_before = before.executor.bulk_memory.reserved_bytes;
        self.wait_until("the bulk class drained", |observation| {
            observation.leased(PoolClass::Bulk) == 0
                && observation.executor.bulk_memory.reserved_bytes == bulk_before
        })
        .await;
        self.trace.record(
            HUB,
            format!(
                "{BURST_REQUESTS} bulk requests and a liveness request answered without a \
                 data-path permit; drained"
            ),
        );
    }

    /// The stalled peer opens resource streams and reads nothing of them for a long time. HTTP/2
    /// flow control stops the hub after one bulk receive window each, and the streams keep their
    /// admissions and the chunks their windows refused for as long as their live reader holds them
    /// back. The healthy peer's stream is unaffected throughout, and the stalled streams complete
    /// once their reader reads them.
    async fn stall_bulk_flow_control(&mut self) {
        let options = TransportOptions::default();
        let window = options
            .peer_receive
            .unwrap_or_default()
            .bulk_window_bytes
            .value()
            .as_u64();
        assert!(
            window < STREAM_BYTES,
            "the fixture stream outlasts one bulk receive window"
        );
        let before = self.observe();
        let sent_before = before.bulk_sent();
        let bulk_before = before.executor.bulk_memory.reserved_bytes;
        let sent_after = |streams: u64| {
            let windows = window
                .checked_mul(streams)
                .assured("fixture stream windows are small");
            windows
                .checked_add(sent_before)
                .assured("fixture byte counters are small")
        };

        // The hub is read every tick from before each stream opens, so the moment its window runs
        // out is observed within one tick.
        let ((), _) = tokio::join!(
            self.stalled.call(PeerCommand::StallStream),
            self.wait_until_at(
                "the first unread stream to fill its window",
                |observation| {
                    observation.bulk_sent() == sent_after(1)
                        && observation
                            .pending(ConnectionDirection::Inbound, RequestSubquota::Transfer)
                            == 1
                }
            )
        );
        // The frames a window admitted can still be leaving the hub when its producer stops on
        // the chunk the window refused, up to two more chunks per stream. Once they have left, an
        // unread stream holds that chunk beside its request's own charge, however large its
        // window is.
        let chunk = u64::try_from(STREAM_CHUNK_BYTES).assured("the chunk size fits in u64");
        let unsettled = |streams: u64| {
            let pair = chunk
                .checked_mul(2)
                .assured("fixture stream charges are small");
            let chunks = pair
                .checked_mul(streams)
                .assured("fixture stream charges are small");
            chunks
                .checked_add(bulk_before)
                .assured("fixture stream charges are small")
        };
        let first = self
            .wait_until(
                "the first unread stream to hold only the chunk its window refused",
                |observation| observation.executor.bulk_memory.reserved_bytes < unsettled(1),
            )
            .await;
        let per_stream = first
            .executor
            .bulk_memory
            .reserved_bytes
            .checked_sub(bulk_before)
            .assured("the stalled stream adds its charge");
        assert!(
            per_stream >= chunk,
            "the hub holds the chunk the window refused: {first:?}"
        );

        let ((), _) = tokio::join!(
            self.stalled.call(PeerCommand::StallStream),
            self.wait_until_at(
                "the second unread stream to fill its window",
                |observation| {
                    observation.bulk_sent() == sent_after(2)
                        && observation
                            .pending(ConnectionDirection::Inbound, RequestSubquota::Transfer)
                            == 2
                }
            )
        );
        let charges = per_stream
            .checked_mul(2)
            .assured("two stream charges are small");
        let both_streams = charges
            .checked_add(bulk_before)
            .assured("two stream charges are small");
        self.wait_until(
            "both unread streams to hold only the chunks their windows refused",
            |observation| observation.executor.bulk_memory.reserved_bytes == both_streams,
        )
        .await;
        self.trace.record(
            HUB,
            format!("two unread resource streams stopped at {window} bytes each"),
        );

        let waited = self.stalled.call(PeerCommand::OverflowResourceSlots).await;
        assert!(waited >= SLOT_WAIT, "{waited:?}");
        let read = self.healthy.call(PeerCommand::ReadStream).await;
        assert_eq!(read, STREAM_BYTES);
        let during = self.observe();
        assert_eq!(
            during.bulk_sent(),
            sent_after(2)
                .checked_add(STREAM_BYTES)
                .assured("fixture streams are small"),
            "the stalled streams sent nothing beyond their windows: {during:?}"
        );
        assert_eq!(
            during.pending(ConnectionDirection::Inbound, RequestSubquota::Transfer),
            2
        );
        self.trace.record(
            HUB,
            "the healthy peer read a whole stream while both stalled streams were held",
        );

        // A reader on a live connection that reads nothing holds its streams back, however long
        // it reads nothing: each keeps its admission and the chunk its window refused.
        nervix_primitives::time::sleep(STALLED_STREAM_HOLD).await;
        let held = self.observe();
        assert_eq!(
            held.pending(ConnectionDirection::Inbound, RequestSubquota::Transfer),
            2,
            "a stalled stream ended on a live connection: {held:?}"
        );
        assert_eq!(
            held.executor.bulk_memory.reserved_bytes, both_streams,
            "a stalled stream returned its memory on a live connection: {held:?}"
        );
        self.trace.record(
            HUB,
            format!("both stalled streams stay held after {STALLED_STREAM_HOLD:?}"),
        );

        let received = self.stalled.call(PeerCommand::ReleaseStreams).await;
        assert_eq!(
            received,
            STREAM_BYTES
                .checked_mul(2)
                .assured("two fixture streams are small"),
            "the stalled peer receives both whole streams once it reads them"
        );
        self.wait_until(
            "both read streams to return their admission and memory",
            |observation| {
                observation.pending(ConnectionDirection::Inbound, RequestSubquota::Transfer) == 0
                    && observation.executor.bulk_memory.reserved_bytes == bulk_before
            },
        )
        .await;
        self.trace.record(
            HUB,
            "the read streams completed and returned their admissions and memory",
        );
    }

    /// A relay batch the hub holds unadmitted keeps its reservation, with the charge of the watermark
    /// its outcome records. Another peer's channel still receives grants and admission, and
    /// cancelling the held batch returns every byte but the watermarks the hub keeps for the
    /// channels it admitted, charged for their retention.
    async fn isolate_relay_channels(&mut self) {
        let limits = *self.executor.limits();
        let overlap = limits
            .relay_decoded_bytes
            .as_u64()
            .checked_add(limits.relay_scratch_bytes.as_u64())
            .assured("default relay limits are addressable");
        let (delivery, held) = {
            let Self {
                ingress, stalled, ..
            } = self;
            tokio::join!(
                stalled.call(PeerCommand::SendHeldRelay),
                ingress.next_from(&stalled.node)
            )
        };
        let Envelope::RelayPayload(ref body) = held.envelope else {
            panic!("next_from returns relay batches only");
        };
        assert_eq!(body.delivery, delivery);
        let reservation = u64::try_from(body.batch_ipc.len())
            .assured("the fixture batch length fits in u64")
            .checked_add(overlap)
            .and_then(|bytes| bytes.checked_add(HELD_RELAY_METADATA_BYTES))
            .assured("one relay operation is addressable");
        let reserved = self.observe();
        let expected = reservation
            .checked_add(reserved.watermark_bytes(1))
            .assured("one relay operation and a handful of watermarks are addressable");
        assert_eq!(
            reserved.executor.data.total_bytes, expected,
            "the grant reserved the exact body, retained metadata, largest decoded batch, scratch \
             and its channel watermark, beside the watermarks the hub keeps: {reserved:?}"
        );
        assert_eq!(reserved.transport.relay_attempts, 1);
        self.trace.record(
            HUB,
            format!(
                "holding the stalled peer's relay {delivery:?} with {reservation} bytes reserved"
            ),
        );

        self.exchange_with_healthy().await;
        self.wait_until("the healthy relay retired", |observation| {
            let held = reservation
                .checked_add(observation.watermark_bytes(1))
                .assured("one relay operation and a handful of watermarks are addressable");
            observation.transport.relay_attempts == 1
                && observation.executor.data.total_bytes == held
        })
        .await;

        let status = self
            .stalled
            .call(|reply| PeerCommand::CancelRelay { delivery, reply })
            .await;
        assert_eq!(status, RelayAdmissionStatus::Cancelled);
        assert_eq!(
            held.relay_admission
                .as_ref()
                .assured("a received relay carries its admission")
                .admit(),
            RelayAdmissionDecision::Cancelled
        );
        drop(held);
        self.wait_until(
            "the cancelled relay returned its reservation",
            |observation| {
                observation.transport.relay_attempts == 0
                    && observation.transport.relay_grants == 0
                    && observation.executor.data.total_bytes == observation.watermark_bytes(0)
            },
        )
        .await;
        self.trace.record(
            HUB,
            "cancellation fenced the held relay and returned its reservation; the hub keeps its \
             channel watermarks charged",
        );
    }

    /// With the stalled link held, the hub's own deadline ends its probe, and the healthy peer
    /// keeps exchanging every traffic class.
    async fn hold_stalled_link(&mut self) {
        turmoil::hold(HUB, STALLED);
        self.trace.record(HUB, "link to the stalled peer held");
        // Beside the shared streams the stalled peer's operations hold, a progress report the hub
        // sent that peer while it held the peer's relay can still wait for its answer: a report
        // waits for as long as its peer lives, and the stalled peer never drains what it receives.
        // Whatever else the hub holds, the expired probe gives back exactly its own stream.
        let held = self.observe().leased(PoolClass::Management);
        assert!(
            held >= SHARED_MANAGEMENT_STREAMS,
            "the stalled peer's operations hold the shared management stream: {held}"
        );
        assert_liveness_timeout(&self.transport, &self.stalled.node).await;
        self.wait_until(
            "the expired probe to return its liveness stream",
            |observation| {
                observation.pending(ConnectionDirection::Outbound, RequestSubquota::Liveness) == 0
                    && observation.leased(PoolClass::Management) == held
            },
        )
        .await;
        self.exchange_with_healthy().await;
        self.trace.record(
            HUB,
            "the healthy peer stayed live while the stalled link was held",
        );
    }

    /// Membership removal ends every operation to the departed peer and closes its pools without
    /// that peer's cooperation.
    async fn retire_stalled_peer(&mut self) {
        let started = turmoil::elapsed();
        self.transport.replace_live_nodes(&live(&[HUB, HEALTHY]));
        for request in self.held.drain(..) {
            nervix_primitives::task::consume_budget().await;
            let result = request.await.assured("held request tasks join");
            let Err(error) = result else {
                panic!("the stalled peer never answers");
            };
            assert!(
                matches!(error.current_context(), RequestError::TargetLeft { .. }),
                "{error:?}"
            );
        }
        let ended = Self::since(started);
        assert!(
            ended.is_zero(),
            "membership removal waited {ended:?} for the departed peer"
        );
        self.wait_until(
            "the departed peer's shared management stream to close",
            |observation| {
                observation.leased(PoolClass::Management)
                    == ACKNOWLEDGEMENT_STREAMS_TO_THE_HEALTHY_PEER
                    && observation.pending(ConnectionDirection::Outbound, RequestSubquota::Shared)
                        == 0
            },
        )
        .await;
        self.trace.record(
            HUB,
            format!(
                "membership removal ended {HELD_MANAGEMENT_OPERATIONS} operations after {ended:?}"
            ),
        );
        let healthy_only = peer_pools(true);
        self.wait_until(
            "the departed peer's outbound pools to close",
            |observation| {
                observation.connections_by_class(ConnectionDirection::Outbound) == healthy_only
            },
        )
        .await;
        let closed = Self::since(started);
        assert!(
            closed.is_zero(),
            "the departed peer's pools closed after {closed:?}"
        );
        assert_eq!(
            *self.handlers.dropped.borrow(),
            1,
            "the held link keeps the hub's cancellations from the stalled peer"
        );
        self.trace.record(
            HUB,
            "the departed peer's outbound pools closed; its handlers are still running",
        );
    }

    /// The stalled host tears its transport down while its link is still held. Teardown closes the
    /// connections the hub opened to it at once, with the handlers the hub's operations left behind.
    async fn tear_down_stalled_host(&mut self) {
        let took = self.stalled.call(PeerCommand::Shutdown).await;
        assert!(
            took.is_zero(),
            "the stalled host's teardown waited {took:?}"
        );
        assert_eq!(
            *self.handlers.dropped.borrow(),
            HELD_MANAGEMENT_OPERATIONS + 1,
            "teardown drops every handler the stalled peer was running"
        );
        self.trace.record(
            HUB,
            format!(
                "the stalled host's teardown dropped {HELD_MANAGEMENT_OPERATIONS} remaining \
                 handlers at once"
            ),
        );
    }

    /// Once the held segments are delivered, the torn-down peer's inbound connections close.
    async fn release_stalled_link(&mut self) {
        let started = turmoil::elapsed();
        turmoil::release(HUB, STALLED);
        let healthy_only = peer_pools(true);
        self.wait_until(
            "the torn-down peer's inbound connections to close",
            |observation| {
                observation.connections_by_class(ConnectionDirection::Inbound) == healthy_only
            },
        )
        .await;
        let closed = Self::since(started);
        self.trace.record(
            HUB,
            format!("the torn-down peer's inbound connections closed {closed:?} after release"),
        );
    }

    async fn finish(&mut self) {
        self.exchange_with_healthy().await;
        let took = self.healthy.call(PeerCommand::Shutdown).await;
        assert!(
            took < HOST_DEADLINE,
            "the healthy peer's teardown ended without its ceiling forcing it: {took:?}"
        );
        self.transport.shutdown(super::teardown_ceiling()).await;
        while self.ingress.incoming.try_recv().is_ok() {
            nervix_primitives::task::consume_budget().await;
        }
        let stopped = self.observe();
        stopped.assert_released(HUB);
        assert_stopped(&self.transport).await;
        self.trace.record(
            HUB,
            "transport shut down; every permit and reservation returned",
        );
    }
}

/// The stalled host's ends of its handler counters.
#[derive(Clone)]
struct StalledHandlerSignals {
    started: watch::Sender<usize>,
    dropped: watch::Sender<usize>,
}

/// One peer host's part of the plan, taken once when Turmoil first starts the host.
struct PeerPlan {
    name: &'static str,
    credentials: Credentials,
    seed: u64,
    commands: mpsc::Receiver<PeerCommand>,
    handlers: Option<StalledHandlerSignals>,
    delivery: RelayDelivery,
    first_ack_id: u64,
    trace: SemanticTrace,
}

impl PeerPlan {
    async fn start(self) -> Result<(), io::Error> {
        let bulk_window = (self.name == STALLED).then(|| {
            let window = TransportOptions::default()
                .peer_receive
                .unwrap_or_default()
                .bulk_window_bytes
                .value()
                .as_u64();
            let streams = u64::try_from(STALLED_BULK_TRANSFER_STREAMS)
                .assured("fixture stream counts fit u64");
            ByteUnit::Byte(
                window
                    .checked_mul(streams)
                    .assured("fixture bulk window budget fits u64"),
            )
        });
        let executor = executor(bulk_window);
        let (transport, incoming) =
            bind_host(self.name, self.credentials, self.seed, executor.clone()).await;
        transport
            .register_handler::<LivenessRequest, _, _>(|context, _| async move {
                LivenessResponse {
                    peer: context.peer_node_id().clone(),
                }
            })
            .assured("each handler is registered once per transport");
        transport
            .register_handler::<ConsensusProbe, _, _>(|_, _| async move { ConsensusProbeResponse })
            .assured("each handler is registered once per transport");
        transport
            .register_handler::<ManagementProbe, _, _>(|context, _| async move {
                ManagementProbeResponse {
                    peer: context.peer_node_id().clone(),
                }
            })
            .assured("each handler is registered once per transport");
        transport
            .register_handler::<BulkProbe, _, _>(|_, _| async move { BulkProbeResponse })
            .assured("each handler is registered once per transport");
        transport
            .register_handler::<CancellationProbe, _, _>(
                |_, _| async move { CancellationProbeResponse },
            )
            .assured("each handler is registered once per transport");
        transport
            .register_handler::<DiscoveryProbe, _, _>(|_, _| async move { DiscoveryProbeResponse })
            .assured("each handler is registered once per transport");
        if let Some(signals) = self.handlers {
            transport
                .register_handler::<StalledOperation, _, _>(move |_, _| {
                    let started = signals.started.clone();
                    let probe = HandlerDropProbe {
                        dropped: signals.dropped.clone(),
                    };
                    async move {
                        let _probe = probe;
                        started.send_modify(|count| {
                            *count = count
                                .checked_add(1)
                                .assured("the hub sends a bounded number of operations");
                        });
                        std::future::pending::<StalledOperationResponse>().await
                    }
                })
                .assured("each handler is registered once per transport");
        }
        transport.replace_live_nodes(&live(&[HUB, STALLED, HEALTHY]));
        let host = PeerHost {
            name: self.name,
            transport,
            incoming,
            executor,
            hub: node(HUB),
            trace: self.trace,
            streams: Vec::new(),
            next_delivery: self.delivery,
            next_ack_id: self.first_ack_id,
        };
        host.serve(self.commands).await
    }
}

/// The hub host's part of the plan, taken once when Turmoil first starts the host.
struct HubPlan {
    credentials: Credentials,
    seed: u64,
    stalled: mpsc::Sender<PeerCommand>,
    healthy: mpsc::Sender<PeerCommand>,
    handlers: StalledHandlers,
    trace: SemanticTrace,
}

impl HubPlan {
    async fn start(self) -> Result<(), io::Error> {
        let executor = executor(None);
        let (transport, incoming) =
            bind_host(HUB, self.credentials, self.seed, executor.clone()).await;
        let stalled_connector = executor.connector_blocking_permit().await;
        let lane = executor.ordered_consensus_io();
        let append_executor = executor.clone();
        transport
            .register_handler::<AppendProbe, _, _>(move |_, append| {
                let io = lane.clone();
                let executor = append_executor.clone();
                async move {
                    assert_eq!(executor.connector_blocking().available, 0);
                    io.run(
                        executor.charge_nothing(MemoryClass::Commands),
                        move |_, _| AppendReceipt {
                            last_index: append.last_index,
                        },
                    )
                    .await
                    .assured("the ordered I/O lane runs during the stalled connector call")
                }
            })
            .assured("each handler is registered once per transport");
        transport
            .register_handler::<LivenessRequest, _, _>(|context, _| async move {
                LivenessResponse {
                    peer: context.peer_node_id().clone(),
                }
            })
            .assured("each handler is registered once per transport");
        transport
            .register_handler::<ManagementProbe, _, _>(|context, _| async move {
                ManagementProbeResponse {
                    peer: context.peer_node_id().clone(),
                }
            })
            .assured("each handler is registered once per transport");
        transport
            .register_handler::<BatchRequest, _, _>(|context, request| async move {
                BatchResponse {
                    rows: decode_arrow(&request.ipc),
                    peer: context.peer_node_id().clone(),
                }
            })
            .assured("each handler is registered once per transport");
        let chunks = executor.clone();
        transport
            .register_stream_handler::<ResourceStream, _, _>(move |_, _| {
                let executor = chunks.clone();
                async move {
                    let chunk_bytes =
                        u64::try_from(STREAM_CHUNK_BYTES).assured("the chunk size fits in u64");
                    let count = STREAM_BYTES / chunk_bytes;
                    // Each chunk is charged only when the producer is polled for it, so the hub's
                    // bulk memory shows exactly what the stream holds in flight.
                    let produced = stream::iter(0..count).map(move |_| {
                        executor
                            .try_charge_owned(MemoryClass::Bulk, vec![7_u8; STREAM_CHUNK_BYTES])
                            .map_err(StreamHandlerError::with_cause)
                    });
                    Ok(StreamingResponse::new(STREAM_BYTES, produced))
                }
            })
            .assured("each handler is registered once per transport");
        transport.replace_live_nodes(&live(&[HUB, STALLED, HEALTHY]));
        let ingress = RelayIngress {
            incoming,
            transport: transport.clone(),
        };
        let hub = HubHost {
            transport,
            ingress,
            executor,
            trace: self.trace,
            stalled: PeerLink {
                node: node(STALLED),
                commands: self.stalled,
            },
            healthy: PeerLink {
                node: node(HEALTHY),
                commands: self.healthy,
            },
            handlers: self.handlers,
            held: Vec::new(),
        };
        let outcome = hub.run().await;
        drop(stalled_connector);
        outcome
    }
}

/// Start a host whose plan is taken on its first start, and count it finished whatever it returns.
fn start_once<P, F, S>(
    plan: &StdArc<Mutex<Option<P>>>,
    finished: &watch::Sender<usize>,
    start: S,
) -> impl Future<Output = turmoil::Result> + use<P, F, S>
where
    F: Future<Output = Result<(), io::Error>> + Send + 'static,
    S: FnOnce(P) -> F,
{
    let plan = plan
        .lock()
        .take()
        .assured("each host starts once; the plan never bounces a host");
    let running = start(plan);
    let finished = finished.clone();
    async move {
        let result = HostSupervisor::run(running).await;
        finished.send_modify(|count| {
            *count = count.checked_add(1).assured("three fixture hosts finish");
        });
        result
    }
}

fn isolation_config(seed: u64) -> SimulationConfig {
    let mut configuration = config(seed);
    configuration.bounds = SimulationBounds {
        simulated_duration: Duration::from_secs(120),
        tick: POLL,
        max_steps: NonZeroUsize::new(120_000).assured("the fixture step limit is nonzero"),
        wall_duration: Duration::from_secs(120),
    };
    configuration
}

fn stalled_peer_plan(run: ScenarioRun) -> Result<(), SimulationError> {
    let seed = run.seed();
    let trace = run.trace();
    let authority = Authority::new();
    let (finished_tx, finished_rx) = watch::channel(0_usize);
    let (stalled_commands, stalled_receiver) = mpsc::channel(1);
    let (healthy_commands, healthy_receiver) = mpsc::channel(1);
    let (started_tx, started_rx) = watch::channel(0_usize);
    let (dropped_tx, dropped_rx) = watch::channel(0_usize);
    let hub = StdArc::new(Mutex::new(Some(HubPlan {
        credentials: authority.issue(HUB),
        seed,
        stalled: stalled_commands,
        healthy: healthy_commands,
        handlers: StalledHandlers {
            started: started_rx,
            dropped: dropped_rx,
        },
        trace: trace.clone(),
    })));
    let peers = [
        PeerPlan {
            name: STALLED,
            credentials: authority.issue(STALLED),
            seed: seed.checked_add(1).assured("fixture seeds are small"),
            commands: stalled_receiver,
            handlers: Some(StalledHandlerSignals {
                started: started_tx,
                dropped: dropped_tx,
            }),
            delivery: RelayDelivery {
                channel_incarnation: [81; 16],
                sequence: 0,
            },
            first_ack_id: 81_000,
            trace: trace.clone(),
        },
        PeerPlan {
            name: HEALTHY,
            credentials: authority.issue(HEALTHY),
            seed: seed.checked_add(2).assured("fixture seeds are small"),
            commands: healthy_receiver,
            handlers: None,
            delivery: RelayDelivery {
                channel_incarnation: [82; 16],
                sequence: 0,
            },
            first_ack_id: 82_000,
            trace: trace.clone(),
        },
    ];
    run.simulate(move |simulation| {
        for peer in peers {
            let name = peer.name;
            let plan = StdArc::new(Mutex::new(Some(peer)));
            let finished = finished_tx.clone();
            simulation.host(name, move || start_once(&plan, &finished, PeerPlan::start));
        }
        let finished = finished_tx.clone();
        simulation.host(HUB, move || start_once(&hub, &finished, HubPlan::start));
        simulation.client("observer", async move {
            let mut finished = finished_rx;
            nervix_primitives::time::timeout(Duration::from_secs(110), async {
                while *finished.borrow() < 3 {
                    nervix_primitives::task::consume_budget().await;
                    finished
                        .changed()
                        .await
                        .assured("the fixture hosts remain alive");
                }
            })
            .await
            .assured("the stalled-peer plan finishes within its simulated budget");
            Ok(())
        });
    })
}

#[test]
fn stalled_peer_cannot_consume_unrelated_capacity_or_leak_reservations() {
    let scenario = Scenario {
        name: "stalled peer isolation",
        fault_plan: "one peer accepts shared management work and never answers while another \
                     keeps exchanging every traffic class with the hub, whose connector admission \
                     is occupied; the hub then holds the stalled link and tears down the departed \
                     peer",
        seeds: &[91, 92, 93],
    };
    scenario.check(isolation_config, stalled_peer_plan);
}
