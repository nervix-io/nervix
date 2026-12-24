//! HTTP/2 connection pools and stream-level operation dispatch.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** TLS/H2 connection lifetime, pool isolation, stream leases, flow control, and relay
//!   grant, admission, reconciliation, and cancellation handling.
//! - **Depends on.** Certificate identity, bounded rkyv codecs, and execution admission.
//! - **Must not know.** Runtime graphs, scheduling decisions, or connector behavior.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "connection and peer registration install or retire concrete transport \
                  lifetimes; recurring transport operations override this default"
    )
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    future::{Future, poll_fn},
    hash::RandomState,
    net::SocketAddr,
    ops::Deref,
    time::Duration,
};

use bytes::Bytes;
use error_stack::Report;
use futures_util::stream::FuturesUnordered;
use h2::{Ping, PingPong, Reason, RecvStream, client, server};
use http::{Method, Request, StatusCode, Version};
use imbl::{GenericHashMap, shared_ptr::DefaultSharedPtr};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_dns::{LookupShare, OperationBudget};
use nervix_execution::{BudgetedBuffer, ChargedBytes, Executor, MemoryClass, Reservation};
use nervix_models::{
    ClusterNodeName, CoordinationIdentity, NodeEndpoint, RemoteAckOutcome, RemoteAckRegistration,
};
use nervix_primitives::{
    collections::{DashMap, dash_map::Entry},
    net::{TcpListener, TcpStream},
    publication::{ArcSwap, ArcSwapOption},
    sync::{
        Arc, CancellationToken, Notify, OwnedSemaphorePermit, Semaphore, StdArc, StdWeak,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        watch,
    },
    task::TaskTracker,
    time::{Instant, sleep, sleep_until, timeout},
};
use strum::EnumCount as _;
use tracing::{Instrument as _, debug, warn};

pub(crate) use self::control::PeerProcessFence;
use self::{
    inbound_slots::{InboundConnectionRegistration, InboundSlot, InboundSlotKey},
    join::InboundBindingAnswer,
    published_tls::{ActiveTls, PublishedTls},
    stream_releases::StreamReleases,
};
use super::{
    BootstrapExpectation, ControlEnvelope, CoordinationIdentityAllocationError, Envelope,
    JoinProgress, JoinTerms, PeerTarget, PoolClass, ReceivedEnvelope, RelayAdmissionDecision,
    RelayAdmissionStatus, RelayChannelRetention, RelayDelivery, RelayGrantRefusal, RelayPayload,
    RemoteAckWatchCharge, RequestSubquota, TlsConfigBundle, TransportError, TransportIdentity,
    TransportOptions, wire,
};
use crate::{
    identity::CertificateIdentity,
    observation::{
        ConnectionDirection, ConnectionFailureReason, RelayAdmissionOutcome, StreamResetReason,
        TransportObservations, TransportSnapshot,
    },
    peer_resolver::PeerResolver,
    request::RequestAdmission,
    retry::RetryBackoff,
    wire::{
        AnswerEncoding, ConnectionAccepted, ConnectionAnswer, ConnectionHello,
        RelayAdmissionRequest, RelayAdmissionResponse, RelayGrantDisposition, RelayGrantRequest,
        RelayGrantResponse,
    },
};

mod body;
mod client_requests;
mod control;
mod dial;
mod duplex;
mod inbound_control;
mod inbound_slots;
mod incoming;
mod join;
mod joint;
mod links;
mod published_tls;
mod receive_window;
mod relay;
mod relay_admission_choice;
mod relay_delivery_charge;
mod relay_owner;
mod relay_watermarks;
use relay_admission_choice::{AdmissionChoice, ChosenAdmission};
mod stream;
mod stream_releases;
pub(crate) mod stream_slots;
mod targets;

use body::{
    ReceivedBody, declared_bytes, declared_length, exchange_reset, read_body, read_body_into,
    read_body_to_decode, read_error_response, send_body, send_decode_refusal, send_response,
    send_static_error, until_reset,
};
use dial::{DialedStream, OutboundDial};
pub(crate) use duplex::FrameReader;
pub use duplex::{
    ChargedItem, DuplexCodec, DuplexItems, DuplexReceiver, DuplexResponses, DuplexSendProgress,
    DuplexSender, EncodedMessage,
};
pub use incoming::{IncomingEnvelopes, IncomingQueue};
use joint::JointStreams;
#[cfg(feature = "testing")]
pub(crate) use links::ACKNOWLEDGEMENT_LINK_BREAK;
pub use links::MemberLink;
#[cfg(all(test, not(any(feature = "shuttle", feature = "turmoil"))))]
pub(crate) use links::MemberLinks;
pub use relay::RelaySendProgress;
use relay_owner::{
    PeerRuns, RelayControl, RelayGrantPosition, RelayOwnersPublication, RelayPeerOwner,
};
pub(crate) use relay_watermarks::RelayChannelWatermarks;
pub use stream::IncomingByteStream;
pub(crate) use stream::OutboundByteStreamRequest;
use stream_slots::{StreamSlotQuotas, configure_client_builder, configure_server_builder};

#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "this path selects a message of the current interconnect wire contract"
    )
)]
const CONNECT_PATH: &str = "/v1/connect";
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "this path selects a message of the current interconnect wire contract"
    )
)]
const CONTROL_PATH: &str = "/v1/control";
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "this path selects a message of the current interconnect wire contract"
    )
)]
const STREAM_PATH: &str = "/v1/stream";
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "this path selects a bulk stream that waits for receiver admission"
    )
)]
const WAITING_STREAM_PATH: &str = "/v1/stream/wait";
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "this path selects a message of the current interconnect wire contract"
    )
)]
const DUPLEX_PATH: &str = "/v1/duplex";
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "this path selects a message of the current interconnect wire contract"
    )
)]
const JOINT_PATH: &str = "/v1/joint";
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "this path selects a message of the current interconnect wire contract"
    )
)]
const ACK_PATH: &str = "/v1/ack";
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "this path selects a message of the current interconnect wire contract"
    )
)]
const RELAY_GRANT_PATH: &str = "/v1/relay-grants";
/// How long, in nanoseconds, a grant's receiver may hold it back for room before it answers the
/// capacity refusal its sender holds the delivery back on.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "this header names a field of the current interconnect wire contract"
    )
)]
const GRANT_WAIT_HEADER: &str = "x-nervix-grant-wait-nanos";
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "this path selects a message of the current interconnect wire contract"
    )
)]
const RELAY_CANCEL_PATH: &str = "/v1/relay-admissions/cancel";
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "this path selects a message of the current interconnect wire contract"
    )
)]
const RELAY_STATUS_PATH: &str = "/v1/relay-admissions/status";
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "this path selects a message of the current interconnect wire contract"
    )
)]
const RELAY_PATH_PREFIX: &str = "/v1/relay/";
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the current relay/ack response envelope has a one-mebibyte wire ceiling"
    )
)]
const RESPONSE_LIMIT: u64 = 1024 * 1024;
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "RFC 9113 section 4.2 defines the 16384-byte initial DATA frame; Nervix uses one \
                  such frame per socket submission"
    )
)]
const BODY_CHUNK_BYTES: usize = 16 * 1024;
/// How many times over a peer may cancel every stream it has open before this node accepts any.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the interconnect chapter's Declared Transport Policy lets a peer cancel \
                  everything it has open twice over, which bounds rapid-reset work"
    )
)]
const RESET_ROUNDS: usize = 2;
/// The streams a peer may cancel before this node accepts them, and those this node may reset over
/// its peer's errors, before the connection ends. h2 reads every frame that has arrived before it
/// hands out a stream, so a live peer that cancels all its requests at once can reach as many
/// cancelled streams as its connection carries.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "a peer that cancels everything it has open keeps its connection, as the \
                  interconnect chapter's Declared Transport Policy states"
    )
)]
const RESET_LIMIT: usize = RESET_ROUNDS * PoolClass::MOST_STREAM_SLOTS_PER_CONNECTION;
#[derive(Debug, Clone, Hash, PartialEq, Eq, PartialOrd, Ord)]
struct ConnectionSlotKey {
    node_id: ClusterNodeName,
    endpoint: NodeEndpoint,
    class: PoolClass,
    slot: usize,
}

#[derive(Clone)]
struct InboundPeer {
    addr: SocketAddr,
    node_id: ClusterNodeName,
    advertised_host: String,
    process_epoch: u64,
    class: PoolClass,
    relay_owner: StdArc<RelayPeerOwner>,
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        reason = "one concrete pool slot claims its own worker and publishes authenticated \
                  connections",
        key = "endpoint, pool class, slot and cancellation lifetime",
        bound = "one worker claim per lifetime and one current connection publication"
    )
)]
struct SlotControl {
    key: ConnectionSlotKey,
    cancel: CancellationToken,
    started: AtomicBool,
    /// The slot worker publishes each authenticated connection here. A stream lease retains that
    /// exact connection, including its cancellation and peer incarnation, after the load ends.
    connection: ArcSwapOption<ClientConnection>,
    /// Ends the slot worker's present wait for its next dial, or its next one, at the first delay
    /// after that wait began.
    redial: Notify,
}

impl SlotControl {
    /// Dials as soon as the first delay after the slot's previous dial allows, instead of waiting
    /// out the rest of the back-off, unless the slot is connected.
    fn redial(&self) {
        if self.connection.load().is_none() {
            self.redial.notify_one();
        }
    }

    fn claim_worker(&self) -> bool {
        if self.cancel.is_cancelled() || self.started.load(Ordering::Relaxed) {
            return false;
        }
        self.started
            .compare_exchange(false, true, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
    }
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "this retained transport value services relay frames and their terminal outcomes"
    )
)]
struct CancelOnDrop {
    token: CancellationToken,
    armed: bool,
}

impl CancelOnDrop {
    fn new(token: CancellationToken) -> Self {
        Self { token, armed: true }
    }

    fn disarm(mut self) {
        self.armed = false;
    }
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if self.armed {
            self.token.cancel();
        }
    }
}

/// One published outbound endpoint of a peer, retaining every connection slot it can hold.
///
/// The slot handles are built once when the endpoint is registered. Leasing a stream reads their
/// connection publications without acquiring a discovery map. Slot identities name the
/// endpoint, not an address, so a new DNS answer for the same endpoint changes only where the next
/// connection is dialled and never retires a connection that is already established.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "this retained transport value services relay frames and their terminal outcomes"
    )
)]
struct OutboundTarget {
    endpoint: NodeEndpoint,
    dial: OutboundDial,
    pool: Arc<OutboundPool>,
}

type OutboundTargetMap =
    GenericHashMap<ClusterNodeName, Arc<OutboundTarget>, RandomState, DefaultSharedPtr>;

/// The targets and the last committed claims share a publication. A target created concurrently
/// with a claim update is either in the update's preceding table or seeded from the new claims.
#[derive(Clone, Default)]
struct OutboundTargets {
    peers: OutboundTargetMap,
    claims: StdArc<BTreeMap<ClusterNodeName, nervix_models::NodeCapabilityRecord>>,
}

impl Deref for OutboundTargets {
    type Target = OutboundTargetMap;

    fn deref(&self) -> &Self::Target {
        &self.peers
    }
}

impl OutboundTargets {
    fn new_target(
        &self,
        node: &ClusterNodeName,
        endpoint: NodeEndpoint,
        dial: OutboundDial,
    ) -> Arc<OutboundTarget> {
        let target = OutboundTarget::new(node, endpoint, dial);
        target.pool.capabilities.publish(self.claims.get(node));
        Arc::new(target)
    }
}

impl OutboundTarget {
    fn new(node_id: &ClusterNodeName, endpoint: NodeEndpoint, dial: OutboundDial) -> Self {
        let slots = PoolClass::ALL.map(|class| Self::class_slots(node_id, &endpoint, class));
        Self {
            endpoint,
            dial,
            pool: Arc::new(OutboundPool {
                capabilities: crate::capability_publication::CapabilityPublication::default(),
                slots,
                releases: StreamReleases::new(),
            }),
        }
    }

    /// The same endpoint and slots, dialled through `dial`.
    fn with_dial(&self, dial: OutboundDial) -> Self {
        Self {
            endpoint: self.endpoint.clone(),
            dial,
            pool: Arc::clone(&self.pool),
        }
    }

    fn class_slots(
        node_id: &ClusterNodeName,
        endpoint: &NodeEndpoint,
        class: PoolClass,
    ) -> Box<[Arc<SlotControl>]> {
        let mut keys = Vec::with_capacity(class.connections_per_peer());
        for slot in 0..class.connections_per_peer() {
            keys.push(Arc::new(SlotControl {
                key: ConnectionSlotKey {
                    node_id: node_id.clone(),
                    endpoint: endpoint.clone(),
                    class,
                    slot,
                },
                cancel: CancellationToken::new(),
                started: AtomicBool::new(false),
                connection: ArcSwapOption::empty(),
                redial: Notify::new(),
            }));
        }
        keys.into_boxed_slice()
    }

    /// The retained connection slots in `class`, in slot order.
    fn slots(&self, class: PoolClass) -> &[Arc<SlotControl>] {
        &self.pool.slots[class.index()]
    }

    /// Dials every slot that is not connected as soon as the first delay after its previous dial
    /// allows, instead of waiting out the rest of its back-off.
    fn redial(&self) {
        for slots in &self.pool.slots {
            for slot in slots {
                slot.redial();
            }
        }
    }
}

/// What every dial of one registered endpoint shares: its connection slots, and the wakeups of the
/// operations waiting for one of their streams. The same endpoint dialled another way keeps both,
/// so a waiter of the earlier target still hears a later release.
struct OutboundPool {
    capabilities: crate::capability_publication::CapabilityPublication,
    slots: [Box<[Arc<SlotControl>]>; PoolClass::COUNT],
    releases: StreamReleases,
}

struct ClientConnection {
    key: ConnectionSlotKey,
    /// The address this connection reached, one of the answers its endpoint resolved to.
    peer_addr: SocketAddr,
    /// The endpoint's host as the authority of every request on this connection writes it.
    request_host: String,
    sender: client::SendRequest<Bytes>,
    stream_slots: StreamSlotQuotas,
    peer_epoch: u64,
    /// The authenticated connection retains the peer's protocol owner for all of its frames.
    relay_owner: Option<StdArc<RelayPeerOwner>>,
    /// A relay lease signals this when the retained binding can no longer take a delivery.
    relay_rebind: CancellationToken,
    /// The first request the peer took no stream for signals this. The peer still finishes the
    /// streams the connection carries.
    refused: CancellationToken,
    retiring: CancellationToken,
    cancel: CancellationToken,
    closed: CancellationToken,
}

/// Why a slot no longer offers its connection for new streams.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum OutboundConnectionEnd {
    /// The peer takes no new stream on it, as after it replaced its credentials, and finishes the
    /// ones it carries.
    Refused,
    /// This node retires it, or it closed.
    Retired,
}

/// Waits until a slot has to stop offering its connection, and says why. A kept connection still
/// carries health probes. Refresh its relay binding once a delivery needs it and membership lists
/// the peer again.
async fn wait_for_outbound_connection_end(
    relay_rebind: &CancellationToken,
    peer_returned: impl Future<Output = ()>,
    slot_retired: &CancellationToken,
    admission_closed: &CancellationToken,
    connection_closed: &CancellationToken,
    streams_refused: &CancellationToken,
) -> OutboundConnectionEnd {
    let relay_binding_ended = async {
        relay_rebind.cancelled().await;
        peer_returned.await;
    };
    nervix_primitives::select! {
        biased;
        () = relay_binding_ended => OutboundConnectionEnd::Retired,
        _ = slot_retired.cancelled() => OutboundConnectionEnd::Retired,
        _ = admission_closed.cancelled() => OutboundConnectionEnd::Retired,
        _ = connection_closed.cancelled() => OutboundConnectionEnd::Retired,
        _ = streams_refused.cancelled() => OutboundConnectionEnd::Refused,
    }
}

/// Add one bounded count to a running total of connections, streams or slots. Every operand is
/// bounded by a configured limit that is itself far inside `usize`.
fn increment(total: usize, addition: usize) -> usize {
    total
        .checked_add(addition)
        .assured("configured connection, stream and slot limits are far inside usize")
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "this retained transport value services relay frames and their terminal outcomes"
    )
)]
pub(crate) struct StreamLease {
    connection: StdArc<ClientConnection>,
    slot: Option<OwnedSemaphorePermit>,
    /// The receive window a bulk stream grants its sender, reserved before its request leaves and
    /// returned when the stream ends. A stream of any other pool grants the initial window, which
    /// no reservation backs.
    _receive_window: Option<Reservation>,
    state: TransportState,
    released: StreamRelease,
}

impl Drop for StreamLease {
    fn drop(&mut self) {
        drop(self.slot.take());
        let StreamRelease {
            pool,
            class,
            subquota,
        } = &self.released;
        pool.releases.of(*class, *subquota).notify_one();
    }
}

/// Where a stream lease reports its release: the pool it leased from, and its class and subquota.
struct StreamRelease {
    pool: Arc<OutboundPool>,
    class: PoolClass,
    subquota: RequestSubquota,
}

/// What one attempt to lease a stream found.
enum StreamLeaseAttempt {
    Leased(StreamLease),
    /// Every stream the peer has in the class and subquota is leased; a release wakes a waiter
    /// through the pool's releases.
    Busy(Arc<OutboundPool>),
    /// The peer has no target to lease from.
    NoTarget,
}

struct RawRequest<'a> {
    path: &'a str,
    body: Option<ChargedBytes>,
    response_class: PoolClass,
    response_limit: u64,
    /// What may end the exchange besides its connection's liveness: only a deadline its caller
    /// named.
    deadline: Option<crate::ExchangeDeadline>,
    headers: &'a [(&'a str, &'a str)],
}

pub(crate) struct RawDuplexRequest {
    pub(crate) class: PoolClass,
    pub(crate) subquota: RequestSubquota,
    pub(crate) body: ChargedBytes,
    pub(crate) end_with_opening: bool,
    /// The connection-setup budget that bounds opening the stream, when its link is bound to
    /// dialing; none when only the liveness of its peer bounds it.
    pub(crate) setup: Option<Duration>,
    pub(crate) admission: RequestAdmission,
}

/// The connections one peer holds with this transport, in both directions.
struct PeerConnections {
    count: usize,
}

struct InboundBinding {
    peer_addr: SocketAddr,
    peer_identity: CertificateIdentity,
    handshake_permit: OwnedSemaphorePermit,
    binding_sequence: u64,
}

struct BoundInboundConnection {
    peer: InboundPeer,
    _registration: InboundConnectionRegistration,
}

struct RelayGrant {
    expires_at: Instant,
    reservation: Reservation,
    /// The charge of the acknowledgement watches of the rows the delivery registers, if any does.
    ack_watches: Option<RemoteAckWatchCharge>,
    admission: StdArc<RelayAdmissionRecord>,
    _expiry: CancelOnDrop,
}

#[derive(Debug, Clone, Hash, PartialEq, Eq)]
struct RelayAdmissionKey {
    peer_node_id: ClusterNodeName,
    /// The whole registration, whose registrar run keeps an admission that an earlier run of the
    /// same node numbered alike from naming this one.
    registration: RemoteAckRegistration,
}

#[derive(Debug, Clone, Hash, PartialEq, Eq)]
struct OutboundRelayKey {
    peer_node_id: ClusterNodeName,
    delivery: RelayDelivery,
}

/// One delivery attempt: a position in the receiver's view of a sender's relay channel.
///
/// The attempt holds its channel's key, so the channel bookkeeping an attempt touches never
/// rebuilds that key.
#[derive(Debug, Clone, Hash, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "this retained transport value services relay frames and their terminal outcomes"
    )
)]
struct RelayAttemptKey {
    channel: RelayChannelKey,
    sequence: u64,
}

impl RelayAttemptKey {
    fn delivery(&self) -> RelayDelivery {
        RelayDelivery {
            channel_incarnation: self.channel.channel_incarnation,
            sequence: self.sequence,
        }
    }
}

#[derive(Debug, Clone, Hash, PartialEq, Eq, PartialOrd, Ord)]
struct RelayChannelKey {
    peer_node_id: ClusterNodeName,
    sender_epoch: u64,
    receiver_epoch: u64,
    channel_incarnation: [u8; 16],
}

#[derive(Debug)]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "this retained transport value services relay frames and their terminal outcomes"
    )
)]
struct RelayChannelWatermark {
    sequence: u64,
    status: RelayAdmissionStatus,
}

impl RelayChannelWatermark {
    fn new(sequence: u64, status: RelayAdmissionStatus) -> Self {
        Self { sequence, status }
    }
}

enum RelayGrantRegistration {
    /// The attempt took its channel's position. `shortens_sweep` says that its retention is
    /// shorter than any its owner retained at the last sweep, so the sweep must pass sooner.
    Registered {
        shortens_sweep: bool,
    },
    Existing(StdArc<RelayAdmissionRecord>),
    Retired(RelayGrantDisposition),
    InvalidSequence,
    ChannelBusy,
    AdmissionBusy,
}

#[derive(Debug, Clone)]
enum RelayBodyPhase {
    Reserved { grant_id: u64 },
    BodyReceived,
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        key = "one inbound admission record",
        bound = "one terminal transition per reserved grant and retained admission permit",
        reason = "admission records own the exact grant and its terminal resolution"
    )
)]
struct RelayAdmissionRecord {
    attempt: RelayAttemptKey,
    admission_key: RelayAdmissionKey,
    body_bytes: u64,
    metadata: wire::RelayMetadata,
    /// Decoded metadata stays allocated until the last intake or protocol owner releases it.
    _metadata_memory: Reservation,
    choice: AdmissionChoice,
    state: nervix_primitives::sync::blocking::Mutex<RelayAdmissionProtocol>,
    cancellation: CancellationToken,
    /// When the receiver accepted this attempt's reservation. Progress and admission latency are
    /// both measured from here, because that is when the sender's wait begins.
    reserved_at: Instant,
    /// Also held by the transport, which outlives every attempt it reserved. The record resolves
    /// long after the call that created it returned, so it records its own outcome.
    observations: Arc<TransportObservations>,
    /// Records borrow the transport owner weakly; the owner retains unresolved records.
    owner: StdWeak<RelayPeerOwner>,
}

struct RelayAdmissionProtocol {
    next_progress_at: Instant,
    progress_reporting: bool,
    phase: RelayBodyPhase,
    rejection: Option<RelayAdmissionRejection>,
    capacity: Option<RelayAdmissionCapacity>,
    /// The relay memory charge of the channel watermark this attempt's outcome records, reserved
    /// with its grant. Recording the outcome hands it to the channel's watermarks, and ending the
    /// attempt any other way returns it.
    note: Option<Reservation>,
    last_progress: Instant,
}

enum RelayAdmissionRejection {
    Refused(String),
    BodyInterrupted,
}

struct RelayAdmissionCapacity {
    _item: OwnedSemaphorePermit,
    _terminal: OwnedSemaphorePermit,
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "this retained transport value services relay frames and their terminal outcomes"
    )
)]
struct RelayBodyCompletionGuard {
    admission: StdArc<RelayAdmissionRecord>,
    complete: bool,
    reading: bool,
}

impl RelayBodyCompletionGuard {
    fn new(admission: StdArc<RelayAdmissionRecord>) -> Self {
        Self {
            admission,
            complete: false,
            reading: false,
        }
    }

    fn start_read(&mut self) {
        self.reading = true;
    }

    fn finish_read(&mut self, result: &Result<(), Report<TransportError>>) {
        self.reading = matches!(
            result,
            Err(error)
                if matches!(
                    error.current_context(),
                    TransportError::Http2(_) | TransportError::Io(_) | TransportError::Closed(_)
                )
        );
    }

    fn mark_interrupted(&mut self) {
        self.reading = true;
    }

    fn complete(&mut self) {
        self.complete = true;
    }
}

impl Drop for RelayBodyCompletionGuard {
    fn drop(&mut self) {
        if !self.complete {
            if self.reading {
                self.admission.reject_body_interrupted();
            } else {
                self.admission
                    .reject("relay body transfer did not complete".to_string());
            }
        }
    }
}

/// What the transport hands the application beside the body of a granted relay delivery: the
/// delivery's admission, which the application decides once, and what its grant charged for the
/// acknowledgement watches of the rows it registers.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        reason = "the intake retains its exact grant record through the terminal transition",
        key = "one admitted relay grant",
        bound = "one synchronous status transition under its retained record; no guard crosses \
                 await"
    )
)]
pub struct RelayAdmission {
    record: StdArc<RelayAdmissionRecord>,
    ack_watches: Option<RemoteAckWatchCharge>,
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "the transport services each admitted body and resolves its exact cancellation \
                  guard"
    )
)]
pub struct RelayCancellationGuard {
    state: TransportState,
    peer_node_id: ClusterNodeName,
    delivery: RelayDelivery,
    /// The timing the delivery captured, which bounds how long a dropped guard asks for its
    /// cancellation and which the cancellation carries.
    timing: nervix_models::RemoteAckTiming,
    armed: bool,
}

impl RelayCancellationGuard {
    pub(crate) fn new(
        state: TransportState,
        peer_node_id: ClusterNodeName,
        delivery: RelayDelivery,
        timing: nervix_models::RemoteAckTiming,
    ) -> Self {
        Self {
            state,
            peer_node_id,
            delivery,
            timing,
            armed: true,
        }
    }

    pub fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for RelayCancellationGuard {
    fn drop(&mut self) {
        if !self.armed || self.state.is_shutting_down() {
            return;
        }
        let state = self.state.clone();
        let peer_node_id = self.peer_node_id.clone();
        let delivery = self.delivery;
        let timing = self.timing;
        self.state.tasks.spawn(async move {
            state
                .cancel_relay_until_resolved(peer_node_id, delivery, timing)
                .await;
        });
    }
}

impl std::fmt::Debug for RelayAdmission {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RelayAdmission")
            .field("delivery", &self.record.attempt.delivery())
            .finish_non_exhaustive()
    }
}

impl RelayAdmission {
    /// Resolves once this attempt can no longer be admitted: its sender cancelled it, its peer
    /// ended or changed process, or the transport rejected it. An application that holds the
    /// received batch back before it decides admission stops holding it then; [`Self::admit`]
    /// reports the same verdict.
    pub async fn cancelled(&self) {
        self.record.cancellation.cancelled().await;
    }

    pub fn admit(&self) -> RelayAdmissionDecision {
        self.record.mark_admitted();
        match self.record.choice.current() {
            ChosenAdmission::Admitted => RelayAdmissionDecision::Admitted,
            ChosenAdmission::Cancelled => RelayAdmissionDecision::Cancelled,
            ChosenAdmission::Pending => {
                unreachable!("admission selected or observed an irreversible verdict")
            }
        }
    }

    /// Take the charge of the acknowledgement watches of the rows this delivery registers, which
    /// its grant took together with everything else the delivery needs. `None` for a delivery that
    /// registers no row, and once it was taken. A charge the application never takes returns to its
    /// class with this admission.
    pub fn take_ack_watches(&mut self) -> Option<RemoteAckWatchCharge> {
        self.ack_watches.take()
    }
}

impl RelayAdmissionRecord {
    /// Return the transport capacity this attempt holds: its queue item and terminal outcome
    /// permits, and its watermark's charge unless recording its outcome already took it.
    fn release_capacity(&self) {
        let mut state = self.state.lock();
        state.capacity.take();
        state.note.take();
    }

    /// The charge of the watermark this attempt's outcome records, which its owner takes once,
    /// when it retires the attempt.
    fn take_note(&self) -> Option<Reservation> {
        self.state.lock().note.take()
    }

    /// How long its owner keeps this attempt after its last progress, and its channel's watermark
    /// once its outcome is recorded: the retention of the timing its sender captured.
    fn retention(&self) -> RelayChannelRetention {
        RelayChannelRetention::captured_by(self.metadata.ack_timing)
    }
    fn report_progress(&self) {
        self.state.lock().last_progress = Instant::now();
    }
    fn last_progress(&self) -> Instant {
        self.state.lock().last_progress
    }

    fn is_unadmitted(&self) -> bool {
        self.choice.current() == ChosenAdmission::Pending
    }

    /// Reserve one progress report under this delivery's captured policy. A report in flight never
    /// delays another delivery's report.
    fn take_progress_report(
        &self,
        now: Instant,
    ) -> (Option<RemoteAckRegistration>, Option<Instant>) {
        if !self.is_unadmitted() {
            return (None, None);
        }
        let Some(registration) = self.metadata.admission.as_ref() else {
            return (None, None);
        };
        let mut state = self.state.lock();
        if state.progress_reporting {
            return (None, None);
        }
        if now < state.next_progress_at {
            return (None, Some(state.next_progress_at));
        }
        state.progress_reporting = true;
        (Some(registration.clone()), None)
    }

    fn finish_progress_report(&self, now: Instant) -> Option<Instant> {
        let mut state = self.state.lock();
        state.progress_reporting = false;
        state.next_progress_at = now + self.metadata.ack_timing.remote_ack_alive_interval;
        self.is_unadmitted().then_some(state.next_progress_at)
    }

    fn reserved_grant_id(&self) -> Option<u64> {
        let state = self.state.lock();
        if !self.is_unadmitted() {
            return None;
        }
        match state.phase {
            RelayBodyPhase::Reserved { grant_id } => Some(grant_id),
            RelayBodyPhase::BodyReceived => None,
        }
    }

    fn status_under_guard(&self, state: &RelayAdmissionProtocol) -> RelayAdmissionStatus {
        match self.choice.current() {
            ChosenAdmission::Pending => match state.phase {
                RelayBodyPhase::Reserved { .. } => RelayAdmissionStatus::Reserved,
                RelayBodyPhase::BodyReceived => RelayAdmissionStatus::BodyReceived,
            },
            ChosenAdmission::Admitted => RelayAdmissionStatus::Admitted,
            ChosenAdmission::Cancelled => match &state.rejection {
                Some(RelayAdmissionRejection::Refused(reason)) => {
                    RelayAdmissionStatus::Rejected(reason.clone())
                }
                Some(RelayAdmissionRejection::BodyInterrupted) => {
                    RelayAdmissionStatus::BodyInterrupted
                }
                None => RelayAdmissionStatus::Cancelled,
            },
        }
    }

    fn status(&self) -> RelayAdmissionStatus {
        self.status_under_guard(&self.state.lock())
    }

    fn grant_disposition(&self) -> RelayGrantDisposition {
        let state = self.state.lock();
        match self.status_under_guard(&state) {
            RelayAdmissionStatus::Reserved => {
                let RelayBodyPhase::Reserved { grant_id } = state.phase else {
                    unreachable!("the guarded body phase is reserved");
                };
                RelayGrantDisposition::SendBody { grant_id }
            }
            RelayAdmissionStatus::BodyReceived => RelayGrantDisposition::BodyReceived,
            RelayAdmissionStatus::Admitted => RelayGrantDisposition::Admitted,
            RelayAdmissionStatus::Rejected(reason) => RelayGrantDisposition::Rejected(reason),
            RelayAdmissionStatus::BodyInterrupted => RelayGrantDisposition::BodyInterrupted,
            RelayAdmissionStatus::Cancelled => RelayGrantDisposition::Cancelled,
            RelayAdmissionStatus::Retired
            | RelayAdmissionStatus::Unknown
            | RelayAdmissionStatus::Indeterminate => {
                unreachable!("a live record has a concrete admission phase or verdict")
            }
        }
    }

    fn mark_body_received(&self) -> bool {
        let mut state = self.state.lock();
        if self.is_unadmitted() && matches!(state.phase, RelayBodyPhase::Reserved { .. }) {
            state.phase = RelayBodyPhase::BodyReceived;
            true
        } else {
            false
        }
    }

    fn mark_admitted(&self) {
        if self.choice.admit() {
            self.observe(RelayAdmissionOutcome::Admitted);
        }
    }

    fn reject(&self, reason: String) {
        self.reject_with(RelayAdmissionRejection::Refused(reason));
    }

    fn reject_body_interrupted(&self) {
        self.reject_with(RelayAdmissionRejection::BodyInterrupted);
    }

    fn reject_with(&self, rejection: RelayAdmissionRejection) {
        let mut state = self.state.lock();
        if self.choice.cancel() {
            state.rejection = Some(rejection);
            self.observe(RelayAdmissionOutcome::Rejected);
            self.cancellation.cancel();
        }
    }

    fn cancel(&self) -> RelayAdmissionStatus {
        let state = self.state.lock();
        if self.choice.cancel() {
            self.observe(RelayAdmissionOutcome::Cancelled);
            self.cancellation.cancel();
        }
        self.status_under_guard(&state)
    }

    fn observe(&self, outcome: RelayAdmissionOutcome) {
        self.observations
            .relay_resolved(outcome, self.reserved_at.elapsed());
    }
}

#[derive(Clone)]
pub(crate) struct TransportState {
    inner: Arc<TransportStateInner>,
}

#[cfg(feature = "testing")]
pub(crate) struct RelayBodyFaults {
    pub(crate) interrupt_domain:
        nervix_primitives::sync::blocking::Mutex<Option<nervix_models::DomainName>>,
    pub(crate) interruptions: AtomicUsize,
    pub(crate) cancel_domain:
        nervix_primitives::sync::blocking::Mutex<Option<nervix_models::DomainName>>,
    pub(crate) cancellations: AtomicUsize,
}

#[cfg(feature = "testing")]
impl Default for RelayBodyFaults {
    fn default() -> Self {
        Self {
            interrupt_domain: nervix_primitives::sync::blocking::Mutex::new(None),
            interruptions: AtomicUsize::new(0),
            cancel_domain: nervix_primitives::sync::blocking::Mutex::new(None),
            cancellations: AtomicUsize::new(0),
        }
    }
}

#[cfg(not(feature = "testing"))]
#[derive(Default)]
pub(crate) struct RelayBodyFaults {}

pub(crate) struct TransportStateInner {
    peer_receive: crate::PeerReceiveSettings,
    executor: Executor,
    /// The node's line for deliveries between nodes, which a relay grant's charge shows in for as
    /// long as the delivery holds it.
    held_deliveries: nervix_execution::HeldLine,
    options: TransportOptions,
    liveness: watch::Sender<crate::InterconnectLiveness>,
    cluster_id: String,
    node_id: ClusterNodeName,
    advertised_host: String,
    join_terms: JoinTerms,
    /// Written only by outbound connection attempts, and only while it still reads `Joining`.
    join_progress: watch::Sender<JoinProgress>,
    process_epoch: u64,
    next_coordination_sequence: AtomicU64,
    next_binding_sequence: AtomicU64,
    local_addr: SocketAddr,
    resolver: PeerResolver,
    tls: PublishedTls,
    tls_changed: Notify,
    targets: ArcSwap<OutboundTargets>,
    /// The nodes whose target stays although membership does not hold them live. A replaced live
    /// set and a replaced set of targets read it, so neither is a recurring path.
    kept_targets: ArcSwap<BTreeSet<ClusterNodeName>>,
    connections: DashMap<ConnectionSlotKey, StdArc<ClientConnection>, RandomState>,
    peer_connections: DashMap<ClusterNodeName, PeerConnections, RandomState>,
    inbound_slots: DashMap<InboundSlotKey, InboundSlot, RandomState>,
    next_connection: AtomicUsize,
    connection_changed: Notify,
    handshake_permits: StdArc<Semaphore>,
    incoming: IncomingQueue,
    requests: super::RequestState,
    joint_streams: JointStreams,
    /// Immutable routing only. Connections and attempts retain their peer owner before recurring
    /// protocol work, and only peer installation and withdrawal replace this publication.
    relay_owners: ArcSwap<RelayOwnersPublication>,
    /// The run each peer's relay protocol is bound to, which a reader takes without an owner's
    /// lock, and the wait for one to end.
    peer_runs: PeerRuns,
    relay_progress_changed: Notify,
    pub(crate) _relay_body_faults: RelayBodyFaults,
    /// A test transport's armed link break; nothing in an ordinary build.
    pub(crate) _link_faults: links::LinkFaults,
    /// The link to each member someone waits on, published at every connection a slot
    /// establishes or loses and at every change of the member's target.
    links: links::MemberLinks,
    /// The relay channel retention the installed committed parameters give a delivery that starts
    /// now: an owner still awaiting membership ends after it, and the sweep passes at least once a
    /// tenth of it.
    relay_retention: watch::Sender<RelayChannelRetention>,
    /// Wakes the sweep when an installed retention or a registered item needs it to pass sooner.
    relay_retention_changed: Notify,
    relay_items: StdArc<Semaphore>,
    terminal_outcomes: StdArc<Semaphore>,
    admission_closed: CancellationToken,
    force_close: CancellationToken,
    tasks: TaskTracker,
    observations: Arc<TransportObservations>,
}

impl Deref for TransportState {
    type Target = TransportStateInner;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl TransportState {
    pub(crate) async fn bind(
        listen_addr: SocketAddr,
        identity: TransportIdentity,
        tls: TlsConfigBundle,
        options: TransportOptions,
        executor: Executor,
        resolver: PeerResolver,
    ) -> Result<(Self, IncomingEnvelopes), Report<TransportError>> {
        let TransportIdentity {
            cluster_id,
            node_id,
            advertised_host,
            join_terms,
        } = identity;
        options.validate()?;
        let peer_receive = match options.peer_receive {
            Some(receive) => crate::PeerReceiveSettings::resolve(
                Some(*receive.relay_batch_bytes.value()),
                Some(*receive.relay_decoded_bytes.value()),
                Some(*receive.bulk_chunk_bytes.value()),
                Some(*receive.bulk_window_bytes.value()),
                executor.limits(),
            ),
            None => crate::PeerReceiveSettings::resolve(None, None, None, None, executor.limits()),
        }
        .map_err(|error| {
            error.change_context(TransportError::InvalidOptions {
                reason: "peer receive bounds exceed the supplied executor".to_string(),
            })
        })?;
        Self::validate_bulk_receive_window(&peer_receive, &executor)?;
        tls.validate_local_as(&cluster_id, &node_id, &advertised_host)
            .map_err(|error| TransportError::with_cause(error, TransportError::InvalidHandshake))?;

        let listener = TcpListener::bind(listen_addr)
            .await
            .map_err(TransportError::from)?;
        let local_addr = listener.local_addr().map_err(TransportError::from)?;
        let (incoming, incoming_envelopes) =
            IncomingQueue::with_capacity(options.incoming_queue_capacity);
        let process_epoch = options.entropy.next_u64();
        let observations = Arc::new(TransportObservations::default());
        let admission_closed = CancellationToken::new();
        let tasks = TaskTracker::new();
        let state = Self {
            inner: Arc::new(TransportStateInner {
                peer_receive,
                held_deliveries: executor
                    .held_memory()
                    .line(nervix_models::HeldMemoryHolder::Deliveries),
                joint_streams: JointStreams::new(
                    executor.clone(),
                    tasks.clone(),
                    admission_closed.clone(),
                ),
                executor,
                cluster_id,
                node_id,
                advertised_host,
                join_terms,
                join_progress: watch::channel(JoinProgress::Joining).0,
                process_epoch,
                next_coordination_sequence: AtomicU64::new(1),
                next_binding_sequence: AtomicU64::new(1),
                local_addr,
                resolver,
                tls: PublishedTls::new(tls),
                tls_changed: Notify::new(),
                targets: ArcSwap::from_pointee(OutboundTargets::default()),
                kept_targets: ArcSwap::from_pointee(BTreeSet::new()),
                connections: DashMap::default(),
                peer_connections: DashMap::default(),
                inbound_slots: DashMap::default(),
                next_connection: AtomicUsize::new(0),
                connection_changed: Notify::new(),
                handshake_permits: StdArc::new(Semaphore::new(options.max_concurrent_handshakes)),
                requests: super::RequestState::new(Arc::clone(&observations)),
                relay_owners: ArcSwap::from_pointee(RelayOwnersPublication::default()),
                peer_runs: PeerRuns::default(),
                relay_progress_changed: Notify::new(),
                _relay_body_faults: RelayBodyFaults::default(),
                _link_faults: links::LinkFaults::default(),
                links: links::MemberLinks::default(),
                relay_retention: watch::channel(RelayChannelRetention::default()).0,
                relay_retention_changed: Notify::new(),
                relay_items: StdArc::new(Semaphore::new(options.incoming_queue_capacity)),
                terminal_outcomes: StdArc::new(Semaphore::new(options.incoming_queue_capacity)),
                admission_closed,
                force_close: CancellationToken::new(),
                tasks,
                observations: Arc::clone(&observations),
                liveness: watch::channel(crate::InterconnectLiveness::default()).0,
                options,
                incoming,
            }),
        };
        let accept_state = state.clone();
        state.tasks.spawn(async move {
            accept_state.accept_loop(listener).await;
        });
        let progress_state = state.clone();
        state.tasks.spawn(async move {
            progress_state.report_relay_progress().await;
        });
        let retirement_state = state.clone();
        state.tasks.spawn(async move {
            retirement_state.retire_idle_relay_channels().await;
        });
        Ok((state, incoming_envelopes))
    }

    pub(crate) fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub(crate) fn resolver(&self) -> &PeerResolver {
        &self.resolver
    }

    pub(crate) fn connection_setup_timeout(&self) -> Duration {
        self.options.connection_setup_timeout
    }

    pub(crate) fn options(&self) -> &TransportOptions {
        &self.options
    }

    pub(crate) fn node_id(&self) -> &ClusterNodeName {
        &self.node_id
    }

    #[allow(deprecated)] // until try_update is stabilized
    pub(crate) fn next_coordination_identity(
        &self,
    ) -> Result<CoordinationIdentity, Report<CoordinationIdentityAllocationError>> {
        #[allow(deprecated)] // until try_update is stabilized
        let sequence = self
            .next_coordination_sequence
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                current.checked_add(1)
            })
            .map_err(|_| Report::new(CoordinationIdentityAllocationError))?;
        Ok(CoordinationIdentity::new(
            self.node_id.clone(),
            self.process_epoch,
            sequence,
        ))
    }

    pub(crate) fn requests(&self) -> &super::RequestState {
        &self.requests
    }

    pub(crate) fn executor(&self) -> &Executor {
        &self.executor
    }

    pub(crate) fn is_shutting_down(&self) -> bool {
        self.admission_closed.is_cancelled()
    }

    pub(crate) fn shutdown_token(&self) -> CancellationToken {
        self.admission_closed.clone()
    }

    pub(crate) fn active_outbound_connections(&self) -> usize {
        self.connections.len()
    }

    /// Read every level the transport holds, then its counters, so a scrape reports one node's
    /// pools and the work that produced them together.
    ///
    /// The walks here are bounded by the configured connection cap and the unresolved relay
    /// channel and attempt limits, which is what makes them a scrape-time read rather than a scan.
    pub(crate) fn snapshot(&self) -> TransportSnapshot {
        let mut connections = [[0_usize; PoolClass::COUNT]; ConnectionDirection::COUNT];
        let mut leased_streams = [0_usize; PoolClass::COUNT];
        let outbound = ConnectionDirection::Outbound.index();
        for entry in self.connections.iter() {
            let class = entry.key().class;
            connections[outbound][class.index()] =
                increment(connections[outbound][class.index()], 1);
            leased_streams[class.index()] = increment(
                leased_streams[class.index()],
                entry.value().stream_slots.leased(),
            );
        }
        let inbound = ConnectionDirection::Inbound.index();
        for entry in self.inbound_slots.iter() {
            let class = entry.key().class;
            connections[inbound][class.index()] = increment(
                connections[inbound][class.index()],
                entry.value().connection_count(),
            );
        }

        let mut oldest_unresolved_outcome = Duration::ZERO;
        let mut relay_channels = 0;
        let mut relay_attempts = 0;
        let mut relay_grants = 0;
        let mut relay_channel_watermarks = 0;
        for owner in self.relay_owners.load().owners.values() {
            let snapshot = owner.snapshot();
            relay_channels = increment(relay_channels, snapshot.channels);
            relay_attempts = increment(relay_attempts, snapshot.attempts);
            relay_grants = increment(relay_grants, snapshot.grants);
            relay_channel_watermarks = increment(relay_channel_watermarks, snapshot.watermarks);
            oldest_unresolved_outcome = oldest_unresolved_outcome.max(snapshot.oldest);
        }

        TransportSnapshot {
            counters: self.observations.counters(),
            connections,
            leased_streams,
            pending_operations: self.requests.pending_operations(),
            relay_channels,
            relay_attempts,
            relay_grants,
            relay_channel_watermarks,
            oldest_unresolved_outcome,
        }
    }

    pub(crate) fn is_connected_to(&self, node_id: &ClusterNodeName) -> bool {
        let Some(target) = self.targets.load().get(node_id).cloned() else {
            return false;
        };
        for class in PoolClass::PRECONNECTED {
            for slot in target.slots(class) {
                if slot.cancel.is_cancelled() || slot.connection.load().is_none() {
                    return false;
                }
            }
        }
        true
    }

    pub(crate) fn connection_changes(&self) -> impl Future<Output = ()> + '_ {
        self.connection_changed.notified()
    }

    pub(crate) async fn bootstrap_target(
        &self,
        target: PeerTarget,
        expectation: BootstrapExpectation,
    ) -> Result<ClusterNodeName, Report<TransportError>> {
        if self.admission_closed.is_cancelled() {
            return Err(Report::new(TransportError::ShuttingDown));
        }
        let peer_addr = target.addr;
        let setup = async {
            let _handshake_permit = nervix_primitives::select! {
                _ = self.admission_closed.cancelled() => {
                    return Err(Report::new(TransportError::ShuttingDown));
                }
                permit = StdArc::clone(&self.handshake_permits).acquire_owned() => {
                    permit.map_err(|_| TransportError::ShuttingDown)?
                }
            };
            let tcp = TcpStream::connect(target.addr)
                .await
                .map_err(TransportError::from)?;
            tcp.set_nodelay(true).map_err(TransportError::from)?;
            let tls = self.tls.current().bundle;
            let session = tls
                .connect(tcp, &target.server_name, &self.cluster_id, None)
                .await
                .map_err(|error| expectation.judge_handshake_failure(target.endpoint(), error))?;
            let identity = session.peer;
            if !identity.matches_endpoint(&target.server_name) {
                return Err(Report::new(TransportError::InvalidHandshake(format!(
                    "peer certificate does not identify bootstrap endpoint '{}'",
                    target.server_name
                ))));
            }
            let node_id = identity.node_id;
            let outbound = self.install_authenticated_target(node_id.clone(), target);
            self.ensure_preconnected_slots(&outbound);
            Ok::<_, Report<TransportError>>(node_id)
        };
        let bootstrapped = match nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            timeout(self.options.connection_setup_timeout, setup)
        )
        .await
        {
            Ok(result) => result,
            Err(_) => Err(Report::new(TransportError::ConnectionSetupTimeout {
                peer: NodeEndpoint::from(peer_addr),
                timeout: self.options.connection_setup_timeout,
            })),
        };
        if let Err(error) = &bootstrapped {
            self.note_join_failure(error.current_context());
        }
        bootstrapped
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "this operation installs, snapshots or retires retained execution state at \
                      an explicit lifetime boundary"
        )
    )]
    fn ensure_class_slots(&self, target: &OutboundTarget, class: PoolClass) {
        for slot in target.slots(class) {
            self.ensure_slot(slot);
        }
    }

    fn ensure_preconnected_slots(&self, target: &OutboundTarget) {
        for class in PoolClass::PRECONNECTED {
            self.ensure_class_slots(target, class);
        }
    }

    /// Claims the one worker belonging to this slot's lifetime. Established requests only read
    /// the claimed bit; replacement constructs different slots and never resets this bit.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "one retained pool slot admits its worker once per endpoint and TLS \
                      generation",
            key = "peer endpoint, pool class, slot and cancellation lifetime",
            bound = "one atomic claim and at most one supervised worker per retained slot"
        )
    )]
    fn ensure_slot(&self, slot: &Arc<SlotControl>) {
        if self.admission_closed.is_cancelled() || !slot.claim_worker() {
            return;
        }
        let state = self.clone();
        let slot = slot.clone();
        #[cfg_attr(
            nervix_lint,
            nervix::context(
                lifecycle,
                reason = "only the successful first-use claim constructs this retained slot's \
                          reconnect worker"
            )
        )]
        #[cfg_attr(
            nervix_lint,
            expect(
                nervix::lifecycle_call,
                reason = "constructing this reconnect task is a first-use installation: the \
                          retained slot's atomic claim has one winner and is never reset"
            )
        )]
        let worker = async move {
            state.run_slot(slot).await;
        };
        self.tasks.spawn(worker);
    }

    fn retire_slot(&self, slot: &SlotControl) {
        slot.cancel.cancel();
        slot.connection.store(None);
        let connection = self.connections.remove_if(&slot.key, |_, connection| {
            connection.retiring == slot.cancel
        });
        if connection.is_some() {
            self.decrement_peer(&slot.key.node_id);
        }
        self.publish_link(&slot.key.node_id, None);
        self.connection_changed.notify_waiters();
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "this operation installs, snapshots or retires retained execution state at \
                      an explicit lifetime boundary"
        )
    )]
    async fn run_slot(self, slot: Arc<SlotControl>) {
        let key = slot.key.clone();
        let slot_cancel = slot.cancel.clone();
        let mut backoff = crate::retry::RetryBackoff::new(&self.options);
        loop {
            nervix_primitives::task::consume_budget().await;
            if slot_cancel.is_cancelled() || self.admission_closed.is_cancelled() {
                break;
            }
            let connected = nervix_primitives::select! {
                _ = slot_cancel.cancelled() => break,
                _ = self.admission_closed.cancelled() => break,
                connected = self.connect(&key, &slot_cancel) => connected,
            };
            match connected {
                Ok(connection) => {
                    backoff.reset();
                    match self.register_connection(&slot, connection.clone()) {
                        Ok(()) => {
                            self.observations.connection_established(key.class);
                            self.note_joined(&key.node_id);
                            let end = wait_for_outbound_connection_end(
                                &connection.relay_rebind,
                                self.requests().target_returned(&key.node_id),
                                &slot_cancel,
                                &self.admission_closed,
                                &connection.closed,
                                &connection.refused,
                            )
                            .await;
                            self.observations
                                .connection_failed(key.class, ConnectionFailureReason::Closed);
                            slot.connection.store(None);
                            self.unregister_connection(&key, &connection);
                            match end {
                                OutboundConnectionEnd::Retired => {
                                    self.finish_outbound_connection(&connection).await;
                                }
                                // An answer the peer still owes on this connection may wait for
                                // a request only the next one can carry, so the slot does not
                                // wait for these streams to end. The peer keeps one connection
                                // that finishes beside the one that serves the slot.
                                OutboundConnectionEnd::Refused => {
                                    let state = self.clone();
                                    self.tasks.spawn(async move {
                                        state.finish_outbound_connection(&connection).await;
                                    });
                                }
                            }
                        }
                        Err(error) => {
                            self.observations
                                .connection_failed(key.class, ConnectionFailureReason::Capacity);
                            debug!(
                                ?error,
                                node = %key.node_id,
                                class = ?key.class,
                                "interconnect peer capacity refused an outbound connection"
                            );
                            connection.cancel.cancel();
                        }
                    }
                }
                Err(error) => {
                    self.observations.connection_failed(
                        key.class,
                        ConnectionFailureReason::of(error.current_context()),
                    );
                    self.note_join_failure(error.current_context());
                    debug!(
                        ?error,
                        node = %key.node_id,
                        endpoint = %key.endpoint,
                        class = ?key.class,
                        slot = key.slot,
                        "interconnect pool connection failed"
                    );
                }
            }
            if !self.pause_before_redial(&slot, &mut backoff).await {
                break;
            }
        }
        slot.connection.store(None);
    }

    /// Waits before the slot dials again: the next pause of `backoff`, which a member reported
    /// live again ends at the first delay after the pause began, so the first delay stays the
    /// least spacing between two dials of the slot. Returns `false` once the slot is retired or
    /// the transport stops admitting.
    async fn pause_before_redial(&self, slot: &SlotControl, backoff: &mut RetryBackoff) -> bool {
        let paused_at = Instant::now();
        let earliest = paused_at
            .checked_add(backoff.first())
            .assured("a validated reconnect delay fits the monotonic clock");
        let mut redial_at = paused_at
            .checked_add(backoff.next_pause(&self.options))
            .assured("a validated reconnect delay fits the monotonic clock");
        loop {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::select! {
                _ = slot.cancel.cancelled() => return false,
                _ = self.admission_closed.cancelled() => return false,
                () = nervix_primitives::declare_timer!(
                    retry,
                    "Waits before a pool slot dials again. A member reported live again ends the \
                     wait at the first delay after the previous dial",
                    setting = "interconnect-reconnect-backoff, \
                               interconnect-max-reconnect-backoff, \
                               interconnect-reconnect-jitter-permille" => sleep_until(redial_at)
                ) => return true,
                () = slot.redial.notified() => {
                    redial_at = redial_at.min(earliest);
                }
            }
        }
    }

    /// End a blackholed HTTP/2 connection without waiting for the kernel's TCP retransmission
    /// timeout. Both ends monitor it, so a stale inbound class slot also releases its capacity.
    async fn monitor_http2_connection(
        mut ping_pong: PingPong,
        mut policy: watch::Receiver<crate::InterconnectLiveness>,
    ) {
        loop {
            nervix_primitives::task::consume_budget().await;
            let interval = policy.borrow_and_update().ping_interval();
            nervix_primitives::select! {
                _ = nervix_primitives::declare_timer!(silence, "HTTP/2 ping of every connection, both ends", sleep(interval)) => {},
                changed = policy.changed() => {
                    if changed.is_err() { return; }
                    continue;
                }
            }
            // Keep the same in-flight ping when a live update changes its deadline. Cancelling
            // the timeout wrapper must not create a second outstanding HTTP/2 ping.
            let ping = ping_pong.ping(Ping::opaque());
            tokio::pin!(ping);
            let started = Instant::now();
            loop {
                let budget = policy.borrow_and_update().ping_timeout();
                let elapsed = started.elapsed();
                let remaining = match budget.checked_sub(elapsed) {
                    Some(remaining) => remaining,
                    None => {
                        debug!("interconnect HTTP/2 ping timed out after policy change");
                        return;
                    }
                };
                nervix_primitives::select! {
                    result = nervix_primitives::declare_timer!(silence, "HTTP/2 ping of every connection, both ends", timeout(remaining, &mut ping)) => {
                        match result {
                            Ok(Ok(_)) => break,
                            Ok(Err(error)) => { debug!(?error, "interconnect HTTP/2 ping failed"); return; }
                            Err(_) => { debug!("interconnect HTTP/2 ping timed out"); return; }
                        }
                    }
                    changed = policy.changed() => { if changed.is_err() { return; } }
                }
            }
        }
    }

    pub(crate) fn install_liveness(&self, policy: crate::InterconnectLiveness) {
        self.liveness.send_if_modified(|current| {
            if *current == policy {
                return false;
            }
            *current = policy;
            true
        });
    }

    pub(crate) fn liveness(&self) -> crate::InterconnectLiveness {
        *self.liveness.borrow()
    }

    fn register_connection(
        &self,
        slot: &SlotControl,
        connection: StdArc<ClientConnection>,
    ) -> Result<(), Report<TransportError>> {
        let key = connection.key.clone();
        let Entry::Vacant(entry) = self.connections.entry(key.clone()) else {
            return Err(Report::new(TransportError::PoolExhausted));
        };
        self.increment_peer(&key.node_id);
        entry.insert(connection.clone());
        slot.connection.store(Some(connection));
        self.publish_link(&key.node_id, Some(key.class));
        self.connection_changed.notify_waiters();
        Ok(())
    }

    fn unregister_connection(
        &self,
        key: &ConnectionSlotKey,
        connection: &StdArc<ClientConnection>,
    ) {
        if self
            .connections
            .remove_if(key, |_, current| StdArc::ptr_eq(current, connection))
            .is_none()
        {
            return;
        }
        self.decrement_peer(&key.node_id);
        self.publish_link(&key.node_id, None);
        self.connection_changed.notify_waiters();
    }

    /// Closes a connection its slot no longer offers, once every stream it still carries has ended.
    async fn finish_outbound_connection(&self, connection: &ClientConnection) {
        self.drain_outbound_connection(connection).await;
        connection.cancel.cancel();
    }

    /// Wait until every stream a retired connection still carries has ended: its retirement, a
    /// rotation or a departure, costs those streams nothing. Only a forced close, at the end of
    /// the shutdown budget, cuts them.
    async fn drain_outbound_connection(&self, connection: &ClientConnection) {
        if connection.closed.is_cancelled() {
            return;
        }
        let drain_span = tracing::debug_span!(
            "interconnect_connection_drain",
            node = %connection.key.node_id,
            class = ?connection.key.class,
            slot = connection.key.slot,
        );
        let drained = connection.stream_slots.drain().instrument(drain_span);
        nervix_primitives::select! {
            _ = self.force_close.cancelled() => {}
            _ = connection.closed.cancelled() => {}
            _ = drained => {}
        }
    }

    fn allocate_binding_sequence(&self) -> u64 {
        loop {
            let current = self.next_binding_sequence.load(Ordering::Relaxed);
            let next = current
                .checked_add(1)
                .assured("a process cannot start u64::MAX connection bindings");
            if self
                .next_binding_sequence
                .compare_exchange_weak(current, next, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
            {
                return current;
            }
        }
    }

    async fn connect(
        &self,
        key: &ConnectionSlotKey,
        slot_cancel: &CancellationToken,
    ) -> Result<StdArc<ClientConnection>, Report<TransportError>> {
        let binding_sequence = self.allocate_binding_sequence();
        let budget =
            OperationBudget::start(self.options.connection_setup_timeout, LookupShare::Whole);
        let setup = async {
            let DialedStream {
                stream: tcp,
                addr: peer_addr,
            } = self.dial(key, &budget).await?;
            tcp.set_nodelay(true).map_err(TransportError::from)?;
            let ActiveTls {
                generation,
                bundle: tls,
            } = self.tls.current();
            let session = tls
                .connect(
                    tcp,
                    key.endpoint.host(),
                    &self.cluster_id,
                    Some(&key.node_id),
                )
                .await?;
            let stream = session.stream;
            let certificate_expires_at = session.expires_at;

            let mut builder = client::Builder::new();
            configure_client_builder(&mut builder, self, key.class)?;
            let (sender, mut connection) = builder
                .handshake(stream)
                .await
                .map_err(TransportError::from)?;
            let ping_pong = connection
                .ping_pong()
                .assured("a newly handshaken HTTP/2 connection has not lent out its ping handle");
            let cancel = CancellationToken::new();
            let closed = CancellationToken::new();
            let driver_cancel = cancel.clone();
            let driver_closed = closed.clone();
            let force_close = self.force_close.clone();
            let liveness = self.liveness.subscribe();
            self.tasks.spawn(async move {
                nervix_primitives::select! {
                    result = connection => {
                        if let Err(error) = result {
                            debug!(?error, "outbound HTTP/2 connection closed");
                        }
                    }
                    () = Self::monitor_http2_connection(ping_pong, liveness) => {}
                    _ = driver_cancel.cancelled() => {}
                    _ = force_close.cancelled() => {}
                    _ = nervix_primitives::declare_timer!(deadline, "A connection ends or drains when either certificate expires", sleep_until(certificate_expires_at)) => {}
                }
                driver_closed.cancel();
            });
            let driver_setup_guard = CancelOnDrop::new(cancel.clone());
            let mut connection = StdArc::new(ClientConnection {
                key: key.clone(),
                peer_addr,
                request_host: key.endpoint.url_host(),
                sender,
                stream_slots: StreamSlotQuotas::new(key.class),
                peer_epoch: 0,
                relay_owner: None,
                relay_rebind: CancellationToken::new(),
                refused: CancellationToken::new(),
                retiring: slot_cancel.clone(),
                cancel,
                closed,
            });
            let local_prerequisites = self.prerequisites_with(&tls);
            let hello = ConnectionHello {
                class: key.class,
                slot: key.slot,
                binding_sequence,
                process_epoch: self.process_epoch,
                node_id: self.node_id.clone(),
                advertised_host: self.advertised_host.clone(),
                prerequisites: local_prerequisites.clone(),
            };
            let body = wire::encode_rkyv(
                &self.executor,
                MemoryClass::Management,
                self.executor.limits().management_event_bytes.as_u64(),
                hello,
            )
            .await?;
            let binding_window = self.reserve_binding_receive_window(key).await?;
            let accepted = connection
                .request_raw(
                    self,
                    RawRequest {
                        path: CONNECT_PATH,
                        body: Some(body),
                        response_class: PoolClass::Management,
                        response_limit: self.executor.limits().management_event_bytes.as_u64(),
                        // Binding a new connection is part of dialing it: the connection-setup
                        // budget, the liveness of dialing, bounds it.
                        deadline: Some(crate::ExchangeDeadline::Protocol(
                            Instant::now()
                                .checked_add(self.options.connection_setup_timeout)
                                .assured("a validated connection-setup budget fits the clock"),
                        )),
                        headers: &[],
                    },
                )
                .await?;
            drop(binding_window);
            // The answer carries the binding the accepting node already validated and registered,
            // so a full class holds its decoding back rather than setting the connection up again.
            // It was read with the room its decoding takes, and the setup deadline around this
            // exchange bounds the wait.
            let answer = wire::decode_rkyv_within::<ConnectionAnswer>(
                &self.executor,
                accepted.bytes,
                accepted.decoding,
            )
            .await?
            .into_value();
            let accepted = Self::accepted_answer(&key.node_id, &local_prerequisites, answer)?;
            let peer_streams = connection.sender.current_max_send_streams();
            StdArc::get_mut(&mut connection)
                .verified("the binding connection has not been published or cloned")
                .stream_slots
                .negotiate(key.class, peer_streams)?;
            let connection = StdArc::new(ClientConnection {
                key: connection.key.clone(),
                peer_addr: connection.peer_addr,
                request_host: connection.request_host.clone(),
                sender: connection.sender.clone(),
                stream_slots: connection.stream_slots.clone(),
                peer_epoch: accepted.process_epoch,
                relay_owner: Some(self.bind_relay_owner(
                    &key.node_id,
                    accepted.process_epoch,
                    binding_sequence,
                )?),
                relay_rebind: connection.relay_rebind.clone(),
                refused: connection.refused.clone(),
                retiring: connection.retiring.clone(),
                cancel: connection.cancel.clone(),
                closed: connection.closed.clone(),
            });
            let current_generation = self.tls.generation();
            if current_generation != generation || slot_cancel.is_cancelled() {
                connection.cancel.cancel();
                return Err(Report::new(TransportError::Closed(key.endpoint.clone())));
            }
            driver_setup_guard.disarm();
            Ok::<_, Report<TransportError>>(connection)
        };
        match nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            timeout(self.options.connection_setup_timeout, setup)
        )
        .await
        {
            Ok(result) => result,
            Err(_) => Err(Report::new(TransportError::ConnectionSetupTimeout {
                peer: key.endpoint.clone(),
                timeout: self.options.connection_setup_timeout,
            })),
        }
    }

    /// Lease a stream of `class` to `node_id` before `deadline`. A bulk stream also reserves the
    /// receive window its connection grants it before the caller sends anything on it, so the
    /// sender can never put more on the wire toward this node than the node has room for.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "the transport performs this operation for each admitted frame or stream \
                      request"
        )
    )]
    /// Lease a stream of `class` to `node_id`, waiting for one while the peer lives: only the
    /// shutdown of this transport or `deadline`, when its caller named one, ends the wait.
    pub(crate) async fn lease(
        &self,
        node_id: &ClusterNodeName,
        class: PoolClass,
        subquota: RequestSubquota,
        deadline: Option<crate::ExchangeDeadline>,
    ) -> Result<StreamLease, Report<TransportError>> {
        let mut lease = self.lease_slot(node_id, class, subquota, deadline).await?;
        if class.grants_bulk_receive_window() {
            lease._receive_window =
                Some(self.reserve_bulk_receive_window(node_id, deadline).await?);
        }
        Ok(lease)
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "the transport performs this operation for each admitted frame or stream \
                      request"
        )
    )]
    async fn lease_slot(
        &self,
        node_id: &ClusterNodeName,
        class: PoolClass,
        subquota: RequestSubquota,
        deadline: Option<crate::ExchangeDeadline>,
    ) -> Result<StreamLease, Report<TransportError>> {
        loop {
            nervix_primitives::task::consume_budget().await;
            if self.admission_closed.is_cancelled() {
                return Err(Report::new(TransportError::ShuttingDown));
            }
            let busy_pool = match self.try_lease(node_id, class, subquota) {
                StreamLeaseAttempt::Leased(lease) => return Ok(lease),
                StreamLeaseAttempt::Busy(pool) => Some(pool),
                StreamLeaseAttempt::NoTarget => None,
            };
            // Only an operation that found no free stream registers to wait: for a stream of its
            // own class and subquota to be released, and for any change of the peer's connections.
            // It checks the pools again once registered, so a change between the two checks still
            // wakes it.
            let changed = self.connection_changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let released = async {
                match &busy_pool {
                    Some(pool) => pool.releases.of(class, subquota).notified().await,
                    None => std::future::pending::<()>().await,
                }
            };
            tokio::pin!(released);
            // Polled once so the release wait registers before the second check.
            if let std::task::Poll::Ready(()) = futures_util::poll!(released.as_mut()) {
                continue;
            }
            if let StreamLeaseAttempt::Leased(lease) = self.try_lease(node_id, class, subquota) {
                return Ok(lease);
            }

            nervix_primitives::select! {
                _ = self.admission_closed.cancelled() => {
                    return Err(Report::new(TransportError::ShuttingDown));
                }
                deadline = crate::settings::passed(deadline) => {
                    return Err(Report::new(TransportError::DeadlinePassed {
                        peer: node_id.clone(),
                        deadline,
                    }));
                }
                _ = &mut changed => {}
                () = &mut released => {}
            }
        }
    }

    /// Select from the peer's atomically published slot handles. The publication changes only
    /// with topology or credentials; connection workers replace their own connection publication.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "stream requests select a retained peer pool and lease one bounded stream"
        )
    )]
    fn try_lease(
        &self,
        node_id: &ClusterNodeName,
        class: PoolClass,
        subquota: RequestSubquota,
    ) -> StreamLeaseAttempt {
        let targets = self.targets.load();
        let Some(target) = targets.get(node_id) else {
            return StreamLeaseAttempt::NoTarget;
        };
        let requires_relay_owner =
            class == PoolClass::Relay || subquota == RequestSubquota::Admission;
        let slots = target.slots(class);
        let start = self.next_connection.fetch_add(1, Ordering::Relaxed) % slots.len();
        let (before_start, from_start) = slots.split_at(start);
        for slot in from_start.iter().chain(before_start) {
            self.ensure_slot(slot);
            let Some(connection) = slot.connection.load_full() else {
                continue;
            };
            let Some(permit) = connection.stream_slots.try_lease(subquota) else {
                continue;
            };
            if connection.closed.is_cancelled()
                || connection.retiring.is_cancelled()
                || connection.refused.is_cancelled()
            {
                continue;
            }
            if requires_relay_owner
                && connection
                    .relay_owner
                    .as_ref()
                    .is_some_and(|owner| owner.closed.is_cancelled())
            {
                connection.relay_rebind.cancel();
                continue;
            }
            return StreamLeaseAttempt::Leased(StreamLease {
                connection,
                slot: Some(permit),
                _receive_window: None,
                state: self.clone(),
                released: StreamRelease {
                    pool: Arc::clone(&target.pool),
                    class,
                    subquota,
                },
            });
        }
        StreamLeaseAttempt::Busy(Arc::clone(&target.pool))
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "this owner is reached by recurring record, frame, acknowledgement or \
                      state-poll work"
        )
    )]
    pub(crate) async fn send(
        &self,
        node_id: &ClusterNodeName,
        envelope: Envelope,
    ) -> Result<(), Report<TransportError>> {
        if let Envelope::RelayPayload(payload) = envelope {
            return self
                .send_relay(node_id, payload, &RelaySendProgress::default())
                .await;
        }
        let mut completed_admission = None;
        let result = async {
            let class = envelope.pool_class();
            let subquota = match &envelope {
                Envelope::Ack(ack) => {
                    if ack.outcome.is_progress() {
                        RequestSubquota::Progress
                    } else {
                        RequestSubquota::Terminal
                    }
                }
                Envelope::Control(_) => RequestSubquota::Shared,
                Envelope::RelayPayload(_) => RequestSubquota::Admission,
            };
            // An envelope waits for its stream, its encoding and its answer for as long as its peer
            // and connection live: their liveness, or this transport's shutdown, ends it.
            let lease = self.lease(node_id, class, subquota, None).await?;
            match envelope {
                Envelope::Ack(ack) => {
                    #[cfg(feature = "testing")]
                    self.break_armed_link_for_test(node_id, ACKNOWLEDGEMENT_LINK_BREAK, &lease)
                        .await;
                    {
                        let owner = lease
                            .connection
                            .relay_owner
                            .as_ref()
                            .assured("a leased connection completed its authenticated binding");
                        completed_admission = owner.completed_admission(
                            &RelayAdmissionKey {
                                peer_node_id: node_id.clone(),
                                registration: ack.registration.clone(),
                            },
                            &ack.outcome,
                        );
                    }
                    // An ack carries the outcome of a delivery this node already resolved, which
                    // nothing presents again if it is lost. A full class therefore holds the
                    // encoding back.
                    let bytes = wire::encode_rkyv(
                        &self.executor,
                        class.memory_class(),
                        class.control_body_limit(&self.executor),
                        ack,
                    )
                    .await?;
                    lease
                        .request_raw(
                            self,
                            RawRequest {
                                path: ACK_PATH,
                                body: Some(bytes),
                                response_class: class,
                                response_limit: RESPONSE_LIMIT,
                                deadline: None,
                                headers: &[],
                            },
                        )
                        .await?;
                }
                Envelope::Control(control) => {
                    if let ControlEnvelope::Request(_) | ControlEnvelope::Response(_) = &control {
                        return Err(Report::new(TransportError::Decode(
                            "typed request envelopes cannot be sent as one-way controls"
                                .to_string(),
                        )));
                    }
                    let bytes = wire::encode_rkyv(
                        &self.executor,
                        class.memory_class(),
                        class.control_body_limit(&self.executor),
                        control,
                    )
                    .await?;
                    lease
                        .request_raw(
                            self,
                            RawRequest {
                                path: CONTROL_PATH,
                                body: Some(bytes),
                                response_class: class,
                                response_limit: class.control_body_limit(&self.executor),
                                deadline: None,
                                headers: &[],
                            },
                        )
                        .await?;
                }
                Envelope::RelayPayload(_) => {
                    return Err(Report::new(TransportError::RelayGrant(
                        "relay payload escaped relay admission".to_string(),
                    )));
                }
            }
            Ok(())
        }
        .await;
        if result.is_ok()
            && let Some(record) = completed_admission
        {
            self.retire_relay_record(&record, record.status());
        }
        result
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "the transport performs this operation for each admitted frame or stream \
                      request"
        )
    )]
    /// Hands one received envelope to the application, waiting for room in its incoming queue: the
    /// application drains that queue without waiting on the transport, and the stream that carried
    /// the envelope holds its sender back meanwhile. A queue the application closed, or a node that
    /// stops admitting, is a definite refusal.
    async fn deliver_incoming(
        &self,
        peer_addr: SocketAddr,
        peer_node_id: ClusterNodeName,
        envelope: Envelope,
        decoded: Option<Reservation>,
    ) -> Result<(), Report<TransportError>> {
        let received = ReceivedEnvelope::new(peer_addr, peer_node_id, envelope, decoded);
        nervix_primitives::select! {
            _ = self.admission_closed.cancelled() => Err(Report::new(TransportError::ShuttingDown)),
            queued = self.incoming.send(received) => queued,
        }
    }

    /// Waits until the application applied everything peers were told had arrived before this call.
    pub(crate) async fn wait_until_incoming_applied(&self) {
        self.incoming.wait_until_applied().await;
    }

    async fn accept_loop(self, listener: TcpListener) {
        loop {
            nervix_primitives::task::consume_budget().await;
            let accepted = nervix_primitives::select! {
                _ = self.admission_closed.cancelled() => break,
                accepted = listener.accept() => accepted,
            };
            let (tcp, peer_addr) = match accepted {
                Ok(accepted) => accepted,
                Err(error) => {
                    warn!(?error, "interconnect listener accept failed");
                    if !crate::is_connection_accept_failure(&error) {
                        nervix_primitives::select! {
                            _ = self.admission_closed.cancelled() => break,
                            () = nervix_primitives::declare_timer!(retry, "Pause after a node-local accept failure", setting = "listener-accept-retry-delay" => sleep(*self.options.accept_retry_delay.value())) => (),
                        }
                    }
                    continue;
                }
            };
            let handshake_permit = match StdArc::clone(&self.handshake_permits).try_acquire_owned()
            {
                Ok(permit) => permit,
                Err(_) => {
                    debug!(%peer_addr, "interconnect handshake quota is full");
                    continue;
                }
            };
            let binding_sequence = self.allocate_binding_sequence();
            let state = self.clone();
            self.tasks.spawn(async move {
                nervix_primitives::select! {
                    _ = state.admission_closed.cancelled() => {}
                    _ = state.force_close.cancelled() => {}
                    result = state.clone().accept_connection(
                        tcp,
                        peer_addr,
                        handshake_permit,
                        binding_sequence,
                    ) => {
                        if let Err(error) = result {
                            match error.current_context() {
                                TransportError::IncompatiblePeer { peer, mismatch } => warn!(
                                    %peer,
                                    %peer_addr,
                                    prerequisite = %mismatch.prerequisite(),
                                    refusal = %mismatch,
                                    "refused an interconnect peer that cannot run beside this node"
                                ),
                                _ => debug!(?error, %peer_addr, "interconnect connection rejected"),
                            }
                        }
                    }
                }
            });
        }
    }

    async fn accept_connection(
        self,
        tcp: TcpStream,
        peer_addr: SocketAddr,
        handshake_permit: OwnedSemaphorePermit,
        binding_sequence: u64,
    ) -> Result<(), Report<TransportError>> {
        tcp.set_nodelay(true).map_err(TransportError::from)?;
        let ActiveTls {
            generation,
            bundle: tls,
        } = self.tls.current();
        let session = tls
            .accept(
                tcp,
                peer_addr,
                self.options.connection_setup_timeout,
                &self.cluster_id,
            )
            .await?;
        let stream = session.stream;
        let peer_identity = session.peer;
        let certificate_expires_at = session.expires_at;
        let mut builder = server::Builder::new();
        configure_server_builder(&mut builder, &self.options)?;
        let mut connection = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            timeout(
                self.options.connection_setup_timeout,
                builder.handshake(stream),
            )
        )
        .await
        .map_err(|_| TransportError::ConnectionSetupTimeout {
            peer: NodeEndpoint::from(peer_addr),
            timeout: self.options.connection_setup_timeout,
        })?
        .map_err(TransportError::from)?;
        let first = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            timeout(self.options.connection_setup_timeout, connection.accept())
        )
        .await
        .map_err(|_| TransportError::ConnectionSetupTimeout {
            peer: NodeEndpoint::from(peer_addr),
            timeout: self.options.connection_setup_timeout,
        })?
        .ok_or_else(|| {
            TransportError::InvalidHandshake(
                "connection closed before its class binding".to_string(),
            )
        })?
        .map_err(TransportError::from)?;
        let (request, respond) = first;
        let bound = self
            .complete_inbound_binding(
                &mut connection,
                request,
                respond,
                InboundBinding {
                    peer_addr,
                    peer_identity,
                    handshake_permit,
                    binding_sequence,
                },
            )
            .await?;

        self.drive_inbound(
            connection,
            bound.peer.clone(),
            generation,
            certificate_expires_at,
        )
        .await?;
        Ok(())
    }

    async fn complete_inbound_binding<T>(
        &self,
        connection: &mut server::Connection<T, Bytes>,
        request: Request<RecvStream>,
        mut respond: server::SendResponse<Bytes>,
        binding: InboundBinding,
    ) -> Result<BoundInboundConnection, Report<TransportError>>
    where
        T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    {
        let InboundBinding {
            peer_addr,
            peer_identity,
            handshake_permit,
            binding_sequence,
        } = binding;
        let binding = async {
            if request.method() != Method::POST || request.uri().path() != CONNECT_PATH {
                return Err(Report::new(TransportError::InvalidHandshake(
                    "first HTTP/2 stream must POST the connection binding".to_string(),
                )));
            }
            let declared = declared_length(
                request.headers(),
                self.executor.limits().management_event_bytes.as_u64(),
            )?;
            let hello = read_body_to_decode(
                &self.executor,
                MemoryClass::Management,
                declared,
                request.into_body(),
            )
            .await?;
            let hello = wire::decode_rkyv_within::<ConnectionHello>(
                &self.executor,
                hello.bytes,
                hello.decoding,
            )
            .await?
            .into_value();
            if hello.node_id != peer_identity.node_id
                || !peer_identity.matches_endpoint(&hello.advertised_host)
            {
                return Err(Report::new(TransportError::InvalidHandshake(
                    "certificate identity or advertised endpoint differs".to_string(),
                )));
            }
            let local_prerequisites = self.local_prerequisites();
            if let Err(mismatch) = local_prerequisites.verify_peer(&hello.prerequisites) {
                return self
                    .refuse_binding(respond, &peer_identity.node_id, mismatch)
                    .await;
            }
            let registration = self.register_inbound_slot(&hello)?;
            drop(handshake_permit);
            let accepted = ConnectionAnswer::Accepted(ConnectionAccepted {
                process_epoch: self.process_epoch,
                node_id: self.node_id.clone(),
                prerequisites: local_prerequisites,
            });
            // The answer carries the binding this node already validated and registered, and
            // losing it would make the dialing node set up its connection again from the TLS
            // handshake. A full control queue therefore holds it back, and the dialing node bounds
            // the wait: at its setup deadline it closes the connection, which ends this binding.
            let accepted = wire::encode_answer(
                &self.executor,
                MemoryClass::Management,
                self.executor.limits().management_event_bytes.as_u64(),
                accepted,
                exchange_reset(&mut respond),
            )
            .await?;
            let accepted = match accepted {
                AnswerEncoding::Encoded(accepted) => accepted,
                AnswerEncoding::Ended => {
                    return Err(Report::new(TransportError::Closed(NodeEndpoint::from(
                        peer_addr,
                    ))));
                }
            };
            let relay_owner =
                self.bind_relay_owner(&hello.node_id, hello.process_epoch, binding_sequence)?;
            send_response(respond, StatusCode::OK, Some(accepted)).await?;
            Ok(InboundBindingAnswer::Bound(BoundInboundConnection {
                peer: InboundPeer {
                    addr: peer_addr,
                    node_id: peer_identity.node_id.clone(),
                    advertised_host: hello.advertised_host,
                    process_epoch: hello.process_epoch,
                    class: hello.class,
                    relay_owner,
                },
                _registration: registration,
            }))
        };

        let answer = {
            // Request and response flow-control windows advance only while the h2 connection is
            // polled.
            let connection_closed = poll_fn(|context| connection.poll_closed(context));
            tokio::pin!(binding);
            tokio::pin!(connection_closed);
            nervix_primitives::select! {
                result = &mut binding => result,
                result = &mut connection_closed => {
                    result.map_err(TransportError::from)?;
                    Err(Report::new(TransportError::InvalidHandshake(
                        "connection closed before its class binding completed".to_string(),
                    )))
                }
            }
        };
        match answer? {
            InboundBindingAnswer::Bound(bound) => Ok(bound),
            InboundBindingAnswer::Refused(refusal) => {
                self.flush_refusal(connection).await;
                Err(refusal)
            }
        }
    }

    async fn drive_inbound<T>(
        &self,
        mut connection: server::Connection<T, Bytes>,
        peer: InboundPeer,
        generation: u64,
        certificate_expires_at: Instant,
    ) -> Result<(), Report<TransportError>>
    where
        T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    {
        let stream_slots = StdArc::new(Semaphore::new(peer.class.stream_slots_per_connection()));
        let ping_pong = connection
            .ping_pong()
            .assured("a newly bound HTTP/2 connection has not lent out its ping handle");
        let health_probe = Self::monitor_http2_connection(ping_pong, self.liveness.subscribe());
        tokio::pin!(health_probe);
        let connection_force_close = CancellationToken::new();
        let _connection_force_close_guard = CancelOnDrop::new(connection_force_close.clone());
        // A draining connection takes no new stream and keeps the ones it carries until they end:
        // a rotation, an expired certificate or this node's shutdown costs them nothing. Only the
        // peer's liveness or a forced close at the end of the shutdown ceiling cuts them.
        let mut draining = false;
        loop {
            nervix_primitives::task::consume_budget().await;
            let accepted = if draining {
                nervix_primitives::select! {
                    _ = peer.relay_owner.closed.cancelled() => break,
                    _ = self.force_close.cancelled() => break,
                    () = &mut health_probe => break,
                    accepted = connection.accept() => accepted,
                }
            } else {
                let changed = self.tls_changed.notified();
                tokio::pin!(changed);
                changed.as_mut().enable();
                if self.tls.generation() != generation {
                    connection.graceful_shutdown();
                    draining = true;
                    continue;
                }
                nervix_primitives::select! {
                    _ = self.admission_closed.cancelled() => {
                        connection.graceful_shutdown();
                        draining = true;
                        continue;
                    }
                    _ = peer.relay_owner.closed.cancelled() => break,
                    _ = self.force_close.cancelled() => break,
                    () = &mut health_probe => break,
                    _ = nervix_primitives::declare_timer!(deadline, "A connection ends or drains when either certificate expires", sleep_until(certificate_expires_at)) => {
                        connection.graceful_shutdown();
                        draining = true;
                        continue;
                    }
                    _ = &mut changed => {
                        if self.tls.generation() != generation {
                            connection.graceful_shutdown();
                            draining = true;
                        }
                        continue;
                    }
                    accepted = connection.accept() => accepted,
                }
            };
            let Some(accepted) = accepted else {
                break;
            };
            let (request, mut response) = accepted.map_err(TransportError::from)?;
            let waits_for_stream_slot =
                peer.class == PoolClass::Bulk && request.uri().path() == WAITING_STREAM_PATH;
            let admission = match StdArc::clone(&stream_slots).try_acquire_owned() {
                Ok(stream_slot) => Ok(stream_slot),
                Err(_) if waits_for_stream_slot || control::wants_capacity_notice(&request) => {
                    Err(StdArc::clone(&stream_slots))
                }
                Err(_) => {
                    response.send_reset(Reason::REFUSED_STREAM);
                    continue;
                }
            };
            let state = self.clone();
            let peer = peer.clone();
            let stream_force_close = connection_force_close.clone();
            let transport_force_close = self.force_close.clone();
            self.tasks.spawn(async move {
                let handled = async {
                    match admission {
                        Ok(_stream_slot) => {
                            state.clone().handle_stream(peer.clone(), request, response).await
                        }
                        Err(slots) if waits_for_stream_slot => {
                            state.clone().handle_waiting_byte_stream(peer.clone(), request, response, slots).await
                        }
                        Err(slots) => control::notify_capacity(&slots, request, response).await,
                    }
                };
                nervix_primitives::select! {
                    _ = stream_force_close.cancelled() => {}
                    _ = transport_force_close.cancelled() => {}
                    result = handled => {
                        if let Err(error) = result {
                            debug!(?error, peer_addr = %peer.addr, class = ?peer.class, "HTTP/2 operation failed");
                        }
                    }
                }
            });
        }
        Ok(())
    }

    async fn handle_stream(
        self,
        peer: InboundPeer,
        request: Request<RecvStream>,
        mut respond: server::SendResponse<Bytes>,
    ) -> Result<(), Report<TransportError>> {
        if request.method() != Method::POST {
            send_static_error(
                &mut respond,
                StatusCode::METHOD_NOT_ALLOWED,
                "POST required",
            )
            .await?;
            return Ok(());
        }
        let path = request.uri().path().to_string();
        if path == STREAM_PATH || (path == WAITING_STREAM_PATH && peer.class == PoolClass::Bulk) {
            self.handle_stream_request(
                peer.node_id,
                peer.advertised_host,
                peer.process_epoch,
                peer.class,
                request,
                respond,
            )
            .await?;
            return Ok(());
        }
        if path == DUPLEX_PATH {
            self.handle_duplex_request(
                peer.node_id,
                peer.advertised_host,
                peer.process_epoch,
                peer.class,
                request.into_body(),
                respond,
            )
            .await?;
            return Ok(());
        }
        if path == JOINT_PATH {
            return self
                .handle_joint_requests(peer, request.into_body(), respond)
                .await;
        }
        if path == CONTROL_PATH {
            self.handle_control(peer, request, respond).await?;
            return Ok(());
        }
        if path == ACK_PATH {
            if peer.class != PoolClass::Management {
                send_static_error(&mut respond, StatusCode::FORBIDDEN, "wrong pool class").await?;
                return Ok(());
            }
            let declared = declared_length(
                request.headers(),
                peer.class.control_body_limit(&self.executor),
            )?;
            // An ack carries the outcome of a delivery the peer already resolved, so a full class
            // holds it back rather than losing that outcome, until the peer gives up on it.
            let reading = read_body_to_decode(
                &self.executor,
                MemoryClass::Management,
                declared,
                request.into_body(),
            );
            let Some(received) = until_reset(&mut respond, reading).await? else {
                return Ok(());
            };
            let Some(decoded) = until_reset(
                &mut respond,
                wire::decode_rkyv_within::<nervix_models::RemoteAckResolution>(
                    &self.executor,
                    received.bytes,
                    received.decoding,
                ),
            )
            .await?
            else {
                return Ok(());
            };
            let (ack, reservation) = decoded.into_parts();
            let terminal_admission = if ack.outcome.is_progress() {
                None
            } else {
                Some(RelayAdmissionKey {
                    peer_node_id: peer.node_id.clone(),
                    registration: ack.registration.clone(),
                })
            };
            if ack.outcome.is_progress() {
                // A progress report waits for room in the application's queue until its sender
                // resets the stream.
                let delivered = until_reset(
                    &mut respond,
                    self.deliver_incoming(
                        peer.addr,
                        peer.node_id,
                        Envelope::Ack(ack),
                        Some(reservation),
                    ),
                )
                .await?;
                if delivered.is_none() {
                    return Ok(());
                }
            } else {
                self.deliver_incoming(
                    peer.addr,
                    peer.node_id,
                    Envelope::Ack(ack),
                    Some(reservation),
                )
                .await?;
            }
            if let Some(admission_key) = terminal_admission {
                peer.relay_owner.retire_outbound_admission(&admission_key);
            }
            send_response(respond, StatusCode::NO_CONTENT, None).await?;
            return Ok(());
        }
        if path == RELAY_CANCEL_PATH || path == RELAY_STATUS_PATH {
            if peer.class != PoolClass::Management {
                send_static_error(&mut respond, StatusCode::FORBIDDEN, "wrong pool class").await?;
                return Ok(());
            }
            return self
                .handle_relay_admission_control(
                    peer.node_id,
                    peer.process_epoch,
                    peer.relay_owner,
                    path == RELAY_CANCEL_PATH,
                    request,
                    respond,
                )
                .await;
        }
        if path == RELAY_GRANT_PATH {
            if peer.class != PoolClass::Management {
                send_static_error(&mut respond, StatusCode::FORBIDDEN, "wrong pool class").await?;
                return Ok(());
            }
            return self
                .handle_relay_grant(
                    peer.node_id,
                    peer.process_epoch,
                    peer.relay_owner,
                    request,
                    respond,
                )
                .await;
        }
        if let Some(grant_id) = path.strip_prefix(RELAY_PATH_PREFIX) {
            if peer.class != PoolClass::Relay {
                respond.send_reset(Reason::REFUSED_STREAM);
                return Ok(());
            }
            let grant_id = grant_id.parse::<u64>().map_err(|error| {
                TransportError::RelayGrant(format!("invalid grant id: {error}"))
            })?;
            self.handle_relay_body(peer, grant_id, request, respond)
                .await?;
            return Ok(());
        }

        send_static_error(
            &mut respond,
            StatusCode::NOT_FOUND,
            "unknown interconnect operation",
        )
        .await?;
        Ok(())
    }

    /// Counts one more connection of `node_id`.
    fn increment_peer(&self, node_id: &ClusterNodeName) {
        match self.peer_connections.entry(node_id.clone()) {
            Entry::Occupied(mut entry) => {
                entry.get_mut().count = entry
                    .get()
                    .count
                    .checked_add(1)
                    .assured("a peer has a bounded number of inbound and outbound connections");
            }
            Entry::Vacant(entry) => {
                entry.insert(PeerConnections { count: 1 });
            }
        }
        self.connection_changed.notify_waiters();
    }

    /// Counts one connection of `node_id` fewer. The count and its removal change under one entry,
    /// so a connection registering meanwhile never loses its peer's entry.
    fn decrement_peer(&self, node_id: &ClusterNodeName) {
        if let Entry::Occupied(mut entry) = self.peer_connections.entry(node_id.clone()) {
            if entry.get().count <= 1 {
                entry.remove();
            } else {
                entry.get_mut().count = entry
                    .get()
                    .count
                    .checked_sub(1)
                    .verified("the branch above handled the final peer connection");
            }
        }
        self.connection_changed.notify_waiters();
    }

    pub(crate) async fn replace_tls(
        &self,
        tls: TlsConfigBundle,
    ) -> Result<(), Report<TransportError>> {
        // Every fallible check precedes the publication below, which is the only point a
        // replacement becomes visible: a refused candidate leaves the working credentials, their
        // connections and the published trust root untouched.
        tls.validate_local_as(&self.cluster_id, &self.node_id, &self.advertised_host)
            .map_err(|error| TransportError::with_cause(error, TransportError::InvalidHandshake))?;
        // Published before the slots are retired. An outbound connection set up from the replaced
        // credentials checks the generation once it is established: one that checks after this
        // publication is refused, and one that checked before it was registered on a slot that
        // existed before it, which the retirement below ends.
        self.tls.replace(tls);
        self.cancel_all_slots();
        self.tls_changed.notify_waiters();
        self.targets.rcu(|current| {
            let mut next = (**current).clone();
            // Node order, not the table's hash order, so every process retires in one sequence.
            let ordered: BTreeMap<&ClusterNodeName, &Arc<OutboundTarget>> =
                current.iter().collect();
            for (node, target) in ordered {
                self.retire_target(target);
                next.peers.insert(
                    node.clone(),
                    current.new_target(node, target.endpoint.clone(), target.dial),
                );
            }
            next
        });
        for target in self.targets_in_node_order().values() {
            self.ensure_preconnected_slots(target);
        }
        Ok(())
    }

    fn cancel_all_slots(&self) {
        for target in self.targets_in_node_order().values() {
            self.retire_target(target);
        }
    }

    #[cfg(feature = "turmoil")]
    pub(crate) fn release_host_registrations(&self) {
        self.requests.release_handlers();
        self.relay_owners
            .store(StdArc::new(RelayOwnersPublication::default()));
    }

    /// Stop admitting, retire every connection and wait for every task this transport runs to
    /// end. The streams in flight finish first. Only `ceiling`, the shutdown budget its caller
    /// passes, if any, forces the rest closed.
    pub(crate) async fn shutdown(&self, ceiling: Option<crate::ExchangeDeadline>) {
        self.admission_closed.cancel();
        self.requests.shutdown();
        self.cancel_all_slots();
        loop {
            let current = self.relay_owners.load_full();
            let observed = self
                .relay_owners
                .compare_and_swap(&current, StdArc::new(RelayOwnersPublication::default()));
            if StdArc::ptr_eq(&current, &observed) {
                for owner in current.owners.values() {
                    owner.end();
                }
                break;
            }
        }
        self.tasks.close();
        if crate::settings::within(ceiling, self.tasks.wait())
            .await
            .is_err()
        {
            self.force_close.cancel();
            self.tasks.wait().await;
        }
    }
}

impl StreamLease {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "the transport performs this operation for each admitted frame or stream \
                      request"
        )
    )]
    async fn request_raw(
        &self,
        state: &TransportState,
        request: RawRequest<'_>,
    ) -> Result<ReceivedBody, Report<TransportError>> {
        self.connection.request_raw(state, request).await
    }
}

#[cfg(test)]
#[path = "connection/retained_slots_tests.rs"]
mod retained_slots_tests;

#[cfg(all(test, not(any(feature = "shuttle", feature = "turmoil"))))]
#[path = "connection/redial_tests.rs"]
mod redial_tests;
