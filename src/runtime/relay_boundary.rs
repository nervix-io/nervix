//! Per-relay execution boundaries and branch-local runtime ownership.
//!
//! Layer: data plane.
//!
//! - **Owns.** Relay fan-out, branch-local ingress and outbound ordering, branch
//!   retention, owner tasks, and materialized relay state.
//! - **Depends on.** Validated execution graphs, compiled schemas, execution admission, and the
//!   interconnect dispatcher.
//! - **Must not know.** Plexus text, transactions, consensus operations, or connector internals.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "relay membership and channel installation establish retained branch and \
                  delivery handles"
    )
)]

use std::collections::VecDeque;

use nervix_primitives::{task::JoinSet, time::uuid_v7};

use super::{
    domain_clock::DomainStopping,
    reconnect_backoff::AcknowledgementKeepalive,
    relay_channel::{
        RelayAudience, RelayConsumerBacklog, RelayConsumerSelection, RelayPublication,
        RelayTryBroadcast,
    },
    relay_held_messages::{RelayHeldMessages, RelayMessageHold},
    *,
};

#[path = "relay_channels.rs"]
mod channels;
#[path = "relay_sizing_position.rs"]
mod sizing_position;
use channels::{RelayBranchChannels, RelayChannels};
pub(super) use sizing_position::UnusedRelayPosition;
#[path = "relay_owner_routes.rs"]
mod owner_routes;
pub(super) use owner_routes::{RelayOwnerRoutes, RelayUnitOwner};

#[path = "relay_boundary_remote_consumers.rs"]
mod remote_consumers;
use remote_consumers::RemoteDeliveryChannels;
#[path = "relay_boundary_routed.rs"]
mod routed;
pub(super) use routed::{
    RemoteRuntimeConsumer, RoutedDelivery, UnplacedRuntimeConsumers, routed_payload,
};

#[path = "relay_boundary_owner_delivery.rs"]
mod owner_delivery;
pub(super) use owner_delivery::{OwnerDelivery, OwnerEntry};
#[path = "relay_boundary_hand_on.rs"]
mod hand_on;
use hand_on::{RelayOwnerBatchHandOn, RelayOwnerDelivery};

#[cfg(all(test, feature = "shuttle"))]
#[path = "relay_boundary_shuttle_tests.rs"]
mod shuttle_tests;

/// The permits an owner's fan-out holds through route selection and acknowledgement attachment.
struct OwnerHandOnPermits {
    _unit: Option<OwnedRelayDispatchPermit>,
    _relay: OwnedRelayDispatchPermit,
}

/// How one attempt to admit a batch to an owner buffer under the relay's gates ended.
enum OwnerBatchAdmission {
    /// The buffer admitted the batch, the batch counts as done, or it was refused; the delivery
    /// answers this.
    Done(RelayDispatchResult),
    /// The owner's buffer was full, so the batch waits for room in it outside the gates.
    Full(StdArc<RelayOwnerBuffer>),
}

pub(super) const RELAY_BUFFER_DIRECTION_CONCRETE: &str = "concrete";

/// The idle rotation of a delivery under the default timing, which the tests' deliveries capture.
#[cfg(test)]
fn default_idle_rotation() -> Duration {
    nervix_models::RemoteAckTiming::default().relay_channel_idle_rotation()
}

/// A count Plexus configures, narrowed to the width this node addresses memory with.
///
/// Both halves of the narrowing hold before it runs: the Models keep these counts non-zero, and
/// the supported targets address memory at least as wide as the `u64` they are written as.
pub(super) fn addressable_count(configured: NonZeroU64) -> NonZeroUsize {
    NonZeroUsize::new(configured.get().arch_into())
        .assured("a non-zero configured count is still non-zero at this target's pointer width")
}

pub(super) struct ConcreteRelayRuntime {
    pub(super) key: Option<BranchKey>,
    pub(super) runtime: Runtime,
    pub(super) domain: DomainName,
    pub(super) relay: RelayName,
    pub(super) services: Arc<RelayBoundaryServices>,
    /// The unit of the relay that owns this producer's branch, resolved once when the producer is
    /// bound, or why the branch names none.
    unit: Result<Unit, RelayPartitionError>,
    channels: RelayProducerChannels,
    delivery_lifetime: CancellationToken,
}

enum RelayProducerChannels {
    Bound(StdArc<RelayBranchChannels>),
    Ended,
}

pub(super) struct ConcreteRelayRuntimeBuild {
    pub(super) key: Option<BranchKey>,
    pub(super) runtime: Runtime,
    pub(super) domain: DomainName,
    pub(super) relay: RelayName,
    pub(super) services: Arc<RelayBoundaryServices>,
    pub(super) delivery_lifetime: CancellationToken,
}

#[derive(Debug)]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "retained relay handles route each admitted record and keep channel ordering and \
                  fences"
    )
)]
pub(super) struct RelayBoundaryServices {
    pub(super) fanout: RelayBoundaryFanout,
    pub(super) attached_runtime_consumer_count: AtomicUsize,
    pub(super) detached_runtime_consumer_count: AtomicUsize,
    unit_runtime_consumers: BTreeMap<Unit, UnitRuntimeConsumers>,
    pub(super) remote_runtime_consumers: ArcSwap<Vec<RemoteRuntimeConsumer>>,
    pub(super) remote_dispatcher: Option<StdArc<RemoteDispatcher>>,
    /// The remote acknowledgement timing the node installed, kept from the dispatcher when these
    /// services are built. A delivery that waits reports its records alive at its alive interval.
    pub(super) remote_ack_timing: SharedRemoteAckTiming,
    /// How the relay's concrete keys are divided among its units, as its parametrizer declares.
    pub(super) partitioning: RelayPartitioning,
    /// Where each unit's owner runs, published whole whenever the committed schedule moves one.
    pub(super) owners: ArcSwap<RelayOwnerRoutes>,
    /// Record ACK roots retain this domain drain tracker after the relay service's borrow ends.
    pub(super) domain_ack_tracker: Arc<AckRootTracker>,
    channels: RelayChannels,
    /// Whether the last change to this node's attached consumers of the relay was a drop that
    /// removed some. A batch the relay's owner on another node routed here for a consumer the drop
    /// destroyed, before that owner applied the drop, finds no attached consumer: its share is
    /// released as done, as the dropped consumer's share of every message is. Any later
    /// registration or removal clears it.
    attached_consumers_dropped: AtomicBool,
    /// Whether a drop removed the relay itself. Its services stay registered in the domain's
    /// routing until the domain's execution is rebuilt, so a batch another node sent before it
    /// applied the drop, to the relay's owner here or routed to its consumers here, finds them and
    /// counts as done instead of being refused.
    dropped: AtomicBool,
}

#[derive(Debug, Clone, Hash, PartialEq, Eq)]
pub(super) struct RelayOutboundChannel {
    node_id: ClusterNodeName,
    relay: RelayName,
    kind: RelayPayloadKind,
}

#[derive(Debug)]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "retained relay handles route each admitted record and keep channel ordering and \
                  fences"
    )
)]
pub(super) struct RelayOutboundSlot {
    /// Lets one delivery of the channel through at a time. Shared, so a delivery that goes on on a
    /// task of its own owns its turn: Tokio's owned guard needs the standard `Arc`.
    pub(super) gate: StdArc<Mutex<()>>,
    sequence: nervix_primitives::sync::blocking::Mutex<RelayOutboundSequence>,
    cancellation: CancellationToken,
    /// Cancelled when a forced swap withdraws this slot's route from the receiver it names.
    withdrawn: CancellationToken,
}

#[derive(Debug)]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "retained relay handles route each admitted record and keep channel ordering and \
                  fences"
    )
)]
struct RelayOutboundSequence {
    idle_rotation: Duration,
    /// A version 7 UUID. Every one this process creates sorts after the ones it created before,
    /// because uuid orders them through one process-wide context, and a receiver relies on that
    /// order to refuse a channel it forgot.
    channel_incarnation: [u8; 16],
    next_sequence: u64,
    /// When the incarnation opened or last carried a batch. Idleness counts from the opening too,
    /// so a channel that opened and carried nothing never sends its first batch under an
    /// incarnation older than the idle rotation.
    last_active_at: Instant,
}

impl RelayOutboundSequence {
    fn opened_at(now: Instant) -> Self {
        Self {
            idle_rotation: Duration::MAX,
            channel_incarnation: uuid_v7().into_bytes(),
            next_sequence: 0,
            last_active_at: now,
        }
    }

    fn reopen(&mut self, now: Instant) {
        *self = Self::opened_at(now);
    }
}

impl RelayOutboundSlot {
    #[cfg(test)]
    pub(super) fn new() -> Self {
        Self::withdrawn_by(CancellationToken::new())
    }

    /// A slot that learns through `withdrawn` that failover replaced the receiver it delivers to.
    #[cfg(test)]
    pub(super) fn withdrawn_by(withdrawn: CancellationToken) -> Self {
        Self::with_route_withdrawal(CancellationToken::new(), withdrawn)
    }

    /// A slot whose route ends with `cancellation`. A forced swap signals `withdrawn` if it also
    /// replaces the receiver that route names.
    fn with_route_withdrawal(
        cancellation: CancellationToken,
        withdrawn: CancellationToken,
    ) -> Self {
        Self {
            gate: StdArc::new(Mutex::new(())),
            sequence: nervix_primitives::sync::blocking::Mutex::new(
                RelayOutboundSequence::opened_at(Instant::now()),
            ),
            cancellation,
            withdrawn,
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "one retained channel serializes an admitted delivery until completion or \
                      retirement",
            key = "delivery channel lifetime",
            bound = "one gate holder; queued delivery is cancelled when that exact lifetime ends"
        )
    )]
    pub(super) async fn lock_for_delivery(
        &self,
    ) -> Option<nervix_primitives::sync::MutexGuard<'_, ()>> {
        nervix_primitives::select! {
            biased;
            _ = self.cancellation.cancelled() => None,
            guard = self.gate.lock() => {
                if self.cancellation.is_cancelled() { None } else { Some(guard) }
            }
        }
    }

    /// Takes the channel's turn as [`Self::lock_for_delivery`] does, for a delivery that goes on
    /// on a task of its own once the caller has taken it: the guard owns its share of the gate.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "one retained channel serializes an admitted delivery until completion or \
                      retirement",
            key = "delivery channel lifetime",
            bound = "one gate holder; queued delivery is cancelled when that exact lifetime ends"
        )
    )]
    pub(super) async fn lock_for_delivery_owned(
        &self,
    ) -> Option<nervix_primitives::sync::OwnedMutexGuard<()>> {
        nervix_primitives::select! {
            biased;
            _ = self.cancellation.cancelled() => None,
            guard = StdArc::clone(&self.gate).lock_owned() => {
                if self.cancellation.is_cancelled() { None } else { Some(guard) }
            }
        }
    }

    pub(super) fn cancellation(&self) -> &CancellationToken {
        &self.cancellation
    }

    /// Resolves when a forced swap withdraws this route from its receiver.
    pub(super) async fn route_withdrawn(&self) {
        self.withdrawn.cancelled().await;
    }

    /// Whether a forced swap has withdrawn this route from its receiver.
    pub(super) fn is_withdrawn(&self) -> bool {
        self.withdrawn.is_cancelled()
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the retained channel serializes sequence and publication changes",
            key = "delivery channel incarnation and sequence",
            bound = "one admitted delivery is serialized against channel replacement and its \
                     dispatch gate"
        )
    )]
    pub(super) fn reopen_delivery_channel(&self) {
        let mut channel = self.sequence.lock();
        channel.reopen(Instant::now());
    }

    /// The position of the channel's next batch for a delivery that captured `timing`. A channel
    /// that carried no batch for that delivery's idle rotation, counted from its opening or its
    /// last batch, first opens a fresh incarnation. The rotation stays below the retention the
    /// receiver keeps the channel's watermark for, so a channel its sender resumes still finds its
    /// watermark there, and a receiver's sweep of watermarks unreconciled for their whole retention
    /// raises its retired-channel floor over a live channel's next batch only when that batch is
    /// delayed for longer than the difference.
    pub(super) fn next_delivery_with_policy(
        &self,
        timing: nervix_models::RemoteAckTiming,
    ) -> RelayDelivery {
        self.next_delivery_at_with_rotation(Instant::now(), timing.relay_channel_idle_rotation())
    }
    #[cfg(test)]
    pub(super) fn next_delivery(&self) -> RelayDelivery {
        self.next_delivery_at(Instant::now())
    }
    #[cfg(test)]
    fn next_delivery_at(&self, now: Instant) -> RelayDelivery {
        self.next_delivery_at_with_rotation(now, default_idle_rotation())
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "the retained channel serializes sequence and publication changes",
            key = "delivery channel incarnation and sequence",
            bound = "one admitted delivery is serialized against channel replacement and its \
                     dispatch gate"
        )
    )]
    fn next_delivery_at_with_rotation(&self, now: Instant, rotation: Duration) -> RelayDelivery {
        let mut channel = self.sequence.lock();
        // Activity recorded after `now` was read, such as a reopening, leaves no idle time.
        if let Some(idle) = now.checked_duration_since(channel.last_active_at)
            && idle >= channel.idle_rotation.min(rotation)
        {
            channel.reopen(now);
        }
        channel.idle_rotation = channel.idle_rotation.min(rotation);
        let sequence = channel.next_sequence;
        channel.next_sequence = sequence
            .checked_add(1)
            .assured("a process cannot deliver u64::MAX batches before a channel rotates");
        channel.last_active_at = channel.last_active_at.max(now);
        RelayDelivery {
            channel_incarnation: channel.channel_incarnation,
            sequence,
        }
    }
}

impl std::fmt::Debug for ConcreteRelayRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConcreteStreamRuntime")
            .field("domain", &self.domain)
            .field("relay", &self.relay)
            .field("key", &self.key)
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
pub(super) struct RelayBoundaryBuilder {
    pub(super) fanout: RelayBoundaryFanout,
    pub(super) attached_runtime_consumer_count: usize,
    pub(super) detached_runtime_consumer_count: usize,
    pub(super) unit_runtime_consumer_counts: BTreeMap<Unit, (usize, usize)>,
    pub(super) partitioning: RelayPartitioning,
    pub(super) remote_runtime_consumers: Vec<RemoteRuntimeConsumer>,
}

#[derive(Debug)]
pub(super) struct RelayConsumerFanout {
    pub(super) dispatch_gate: Arc<RelayDispatchGate>,
    /// Holds back what owners on other nodes route to this node's consumers while a swap here
    /// replaces those consumers.
    ///
    /// The swap closes it later than `dispatch_gate`. A batch waiting here can hold back the owner
    /// that routed it, and the swap of that owner's node waits for the owner to hand on what it
    /// holds. So this gate closes only once this node's own owners of the relay have done the same,
    /// right before the first of the consumers stops.
    routed_gate: Arc<RelayDispatchGate>,
    /// Branch-scoped fences published under a short whole-relay fence. Dispatch reads one immutable
    /// set and takes permits only from entries selecting its branch.
    branch_dispatch_gates: Arc<BranchRelayDispatchGates>,
    /// The owner buffer of every unit of this relay this node owns. Each owner task publishes its
    /// unit's buffer when it starts and withdraws it when it ends, and producers read the buffer of
    /// their unit from the published table.
    pub(super) owner_buffers: ArcSwap<RelayOwnerBuffers>,
    pub(super) owner_capacity: AtomicUsize,
    pub(super) transit: Arc<RelayTransit>,
    held_messages: Arc<RelayHeldMessages>,
    pub(super) subscriptions: RelaySubscriptions,
    pub(super) attached_runtime_consumers: RelayBroadcast<RelayRecordBatch>,
    pub(super) detached_runtime_consumers: RelayBroadcast<RelayRecordBatch>,
    /// Lifecycle-only registration. Delivery retains the selected audience in its services.
    unit_audiences:
        nervix_primitives::sync::blocking::Mutex<BTreeMap<Unit, Arc<UnitRuntimeAudiences>>>,
    /// Relay units whose active, non-dropped consumer currently has no assigned cluster node.
    /// Published when schedule installation or drop withdrawal updates consumer routes.
    unplaced_consumers: watch::Sender<UnplacedRuntimeConsumers>,
}

#[derive(Debug)]
struct UnitRuntimeAudiences {
    dispatch_gate: Arc<RelayDispatchGate>,
    transit: Arc<RelayTransit>,
    attached: RelayAudience<RelayRecordBatch>,
    detached: RelayAudience<RelayRecordBatch>,
}

#[derive(Debug)]
struct UnitRuntimeConsumers {
    audiences: Arc<UnitRuntimeAudiences>,
    attached: AtomicUsize,
    detached: AtomicUsize,
}

#[derive(Debug, Clone)]
pub(super) struct BranchRelayDispatchGate {
    id: u64,
    scope: WasmStateResetScope,
    gate: Arc<RelayDispatchGate>,
}

#[derive(Debug)]
struct BranchRelayDispatchGates {
    entries: ArcSwap<Vec<BranchRelayDispatchGate>>,
    next_id: AtomicU64,
}

impl BranchRelayDispatchGates {
    fn remove(&self, id: u64) {
        self.entries.rcu(|current| {
            current
                .iter()
                .filter(|entry| entry.id != id)
                .cloned()
                .collect::<Vec<_>>()
        });
    }
}

/// One branch-scoped relay fence. Removing its immutable registry entry and releasing its gate
/// admits the selected branch again; sibling branches never wait on this lease after publication.
#[derive(Debug)]
pub(in crate::runtime) struct BranchRelayDispatchGateLease {
    gates: Arc<BranchRelayDispatchGates>,
    id: u64,
    gate: Option<RelayDispatchGateLease>,
}

impl Drop for BranchRelayDispatchGateLease {
    fn drop(&mut self) {
        self.gates.remove(self.id);
        self.gate.take();
    }
}

#[derive(Debug)]
pub(super) struct RelayOwnerBuffer {
    batches: RelayBroadcast<RelayRecordBatch>,
    metrics: RelayMetricsHandle,
}

impl RelayOwnerBuffer {
    fn with_capacity(capacity: NonZeroUsize, metrics: RelayMetricsHandle) -> Self {
        Self {
            batches: RelayBroadcast::with_capacity(capacity),
            metrics,
        }
    }

    fn new_receiver(&self) -> RelayRuntimeConsumerReceiver {
        self.batches.new_receiver()
    }

    fn len(&self) -> usize {
        self.batches.len()
    }

    fn capacity(&self) -> usize {
        self.batches.capacity()
    }

    fn set_capacity(&self, capacity: NonZeroUsize) {
        self.batches.set_capacity(capacity);
    }

    fn observe_length(&self) {
        self.metrics.observe_buffer(self.len(), self.capacity());
    }
}

/// The owner buffers one node holds for the units of a relay it owns, keyed by unit and published
/// whole. A relay without partitions holds at most its `Single` unit's buffer; a partitioned relay
/// holds one buffer, of the relay's whole `CAPACITY`, for each partition this node owns.
#[derive(Debug, Default)]
pub(super) struct RelayOwnerBuffers {
    by_unit: BTreeMap<Unit, StdArc<RelayOwnerBuffer>>,
}

impl RelayOwnerBuffers {
    fn get(&self, unit: Unit) -> Option<&StdArc<RelayOwnerBuffer>> {
        self.by_unit.get(&unit)
    }

    fn with(&self, unit: Unit, buffer: StdArc<RelayOwnerBuffer>) -> Self {
        let mut by_unit = self.by_unit.clone();
        by_unit.insert(unit, buffer);
        Self { by_unit }
    }

    /// This table without `unit`'s buffer, when the published buffer is still `buffer`.
    fn without(&self, unit: Unit, buffer: &StdArc<RelayOwnerBuffer>) -> Self {
        let mut by_unit = self.by_unit.clone();
        if by_unit
            .get(&unit)
            .is_some_and(|published| StdArc::ptr_eq(published, buffer))
        {
            by_unit.remove(&unit);
        }
        Self { by_unit }
    }

    fn buffers(&self) -> std::collections::btree_map::Values<'_, Unit, StdArc<RelayOwnerBuffer>> {
        self.by_unit.values()
    }
}

#[derive(Debug)]
pub(super) struct BranchCollapseNode {
    pub(super) fanout: RelayConsumerFanout,
}

#[derive(Debug, Clone)]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "retained relay handles route each admitted record and keep channel ordering and \
                  fences"
    )
)]
pub(super) enum RelayBoundaryFanout {
    Direct(Arc<RelayConsumerFanout>),
    BranchCollapse(Arc<BranchCollapseNode>),
}

pub(super) struct RelayOwnerTask {
    /// What the owner does with the batches it holds.
    pub(super) orders: watch::Sender<RelayOwnerOrder>,
    /// What the owner knows of the state its rows end in here: the relay's own materialized state,
    /// or that of a `DETACHED` reader beside it.
    pub(super) tenure: watch::Sender<UnitTenure>,
    pub(super) task: JoinHandle<()>,
}

/// One branch's part in a relay owner: the metric series its batches record into, and the
/// incarnation of the branch the parametrizer partition's table held when the part was created, or
/// `None` when this node could not read that table then.
pub(super) struct RelayOwnerBranch {
    incarnation: Option<u64>,
    recorders: Arc<RelayMetricRecorders>,
}

pub(super) struct RelayOwnerBranchState {
    /// The parts of the branches this owner delivers, each with its metric series. The
    /// parametrizer partition alone decides which branches exist: the owner creates a part on a
    /// branch's first batch, and removes it, retiring the branch's channels on this node, once the
    /// partition's table no longer holds the incarnation the part follows.
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::branch_inversion,
            reason = "relay membership or channel routing keeps its own branch collection; use the branch's relay channel in https://app.clickup.com/t/86bd1z226"
        )
    )]
    pub(super) instances: HashMap<BranchKey, RelayOwnerBranch>,
    pub(super) global_metrics: RelayMetricsHandle,
    pub(super) physical_node_id: Option<ClusterNodeName>,
    /// The parametrizer whose partitions decide the relay's branches; `None` for an
    /// unparametrized relay, whose one instance lives as long as the relay.
    pub(super) parametrizer: Option<ParametrizerName>,
    /// The orders this owner follows; a fan-out a swap holds back stops waiting once they have the
    /// owner hand on in spite of that hold.
    pub(super) orders: watch::Receiver<RelayOwnerOrder>,
    /// Whether the state the relay's rows end in here is left behind, asked for each batch.
    pub(super) tenure: watch::Receiver<UnitTenure>,
}

impl RelayOwnerBranchState {
    /// Removes every part whose branch the parametrizer partition's table on this node no longer
    /// holds in the incarnation the part follows, and retires that branch's channels here. A
    /// part created while the table could not be read follows the incarnation the table holds
    /// now. A table this node cannot read authorizes no removal.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a published removal of the partition ends the relay parts it names"
        )
    )]
    fn follow_partition(
        &mut self,
        runtime: &Runtime,
        domain: &DomainName,
        unit: Unit,
        services: &RelayBoundaryServices,
    ) {
        let Some(parametrizer) = self.parametrizer.as_ref() else {
            return;
        };
        let Ok(view) = runtime.branch_partition_view_for_unit(domain, parametrizer, unit) else {
            return;
        };
        self.instances.retain(|key, part| {
            let held = view.entry(key).map(|entry| entry.incarnation);
            let keep = match (part.incarnation, held) {
                (_, None) => false,
                (Some(followed), Some(held)) => followed == held,
                (None, Some(held)) => {
                    part.incarnation = Some(held);
                    true
                }
            };
            if !keep {
                services.remove_branch_slots(&Some(key.clone()));
            }
            keep
        });
    }
}

/// The branch one batch reaching a relay owner belongs to.
pub(super) enum RelayOwnerBatchBranch {
    /// A branch whose part the owner holds, with the metric series of that part.
    Held(Arc<RelayMetricRecorders>),
    /// A branch the parametrizer partition's table on this node no longer holds. Its batch is
    /// still delivered, as a removed branch's buffered batches always are.
    Removed,
    /// Unparametrized work, which belongs to no branch.
    Unparametrized,
}

#[derive(Debug, Clone, Copy, strum::Display)]
pub(super) enum RelayTaskKind {
    #[strum(serialize = "relay state")]
    State,
    #[strum(serialize = "relay owner")]
    Owner,
}

#[derive(Debug, Error)]
pub(super) enum RelayTaskStopError {
    /// The task was cancelled before it ended. Its panic is never a stop's outcome: it ends the
    /// process.
    #[error("{task} task was cancelled before it ended")]
    Join { task: RelayTaskKind },
    #[error(
        "{task} task was still finishing the work it holds when the limit of its stop passed, and \
         was ended"
    )]
    LimitPassed { task: RelayTaskKind },
}

impl RelayOwnerTask {
    /// Gives the owner `order`, which replaces the one it follows.
    pub(super) fn follow(&self, order: RelayOwnerOrder) {
        self.orders.send_replace(order);
    }

    /// Stops the owner task as `wait` asks: a graceful stop waits for it to hand on what its buffer
    /// still holds and end, and an enforced stop ends it at once. A task the limit of a graceful
    /// stop ended is a stop that did not end cleanly.
    pub(super) async fn stop(
        mut self,
        wait: TaskStopWait,
    ) -> error_stack::Result<(), RelayTaskStopError> {
        self.follow(RelayOwnerOrder::End);
        let stopped = wait
            .wait(&mut self.task, |waited| {
                warn!(
                    waited = %humantime::format_duration(waited),
                    "relay owner task is still finishing the work it holds; waiting for it"
                );
            })
            .await;
        let joined = match stopped {
            TaskStopOutcome::Finished(joined) => joined,
            // The enforced stop ends it at once, as it asked, and reports what it cut.
            TaskStopOutcome::Enforced => {
                self.task.abort();
                self.task.join_after_shutdown("relay owner").await;
                return Ok(());
            }
            TaskStopOutcome::LimitPassed => {
                self.task.abort();
                self.task.join_after_shutdown("relay owner").await;
                return Err(Report::new(RelayTaskStopError::LimitPassed {
                    task: RelayTaskKind::Owner,
                }));
            }
        };
        joined.map_err(|error| {
            Report::new(error).change_context(RelayTaskStopError::Join {
                task: RelayTaskKind::Owner,
            })
        })
    }
}

pub(super) type RelayBoundaryFanoutMap = DashMap<DomainNodeRef, RelayBoundaryFanout, RandomState>;

pub(super) type RelayRuntimeConsumerReceiver = RelaySubscriptionReceiver<RelayRecordBatch>;

pub(super) struct RelayRuntimeFanIn {
    pub(super) receiver: RelayRuntimeConsumerReceiver,
}

/// Held memory that no node shows, for a relay a test builds on its own.
#[cfg(test)]
pub(super) fn test_held_memory() -> nervix_execution::HeldMemory {
    nervix_execution::HeldMemory::new()
}

impl RelayConsumerFanout {
    /// A relay's fan-out of `capacity` owner places, whose content counts in `held`, the node's
    /// held memory.
    pub(super) fn new(capacity: NonZeroUsize, held: &nervix_execution::HeldMemory) -> Self {
        let dispatch_capacity = NonZeroUsize::MIN;
        Self {
            dispatch_gate: Arc::new(RelayDispatchGate::new()),
            routed_gate: Arc::new(RelayDispatchGate::new()),
            branch_dispatch_gates: Arc::new(BranchRelayDispatchGates {
                entries: ArcSwap::from_pointee(Vec::new()),
                next_id: AtomicU64::new(0),
            }),
            owner_buffers: ArcSwap::from_pointee(RelayOwnerBuffers::default()),
            owner_capacity: AtomicUsize::new(capacity.get()),
            transit: Arc::new(RelayTransit::default()),
            held_messages: Arc::new(RelayHeldMessages::new(held)),
            subscriptions: RelaySubscriptions::new(),
            attached_runtime_consumers: RelayBroadcast::with_capacity(dispatch_capacity),
            detached_runtime_consumers: RelayBroadcast::with_capacity(dispatch_capacity),
            unit_audiences: Default::default(),
            unplaced_consumers: watch::channel(UnplacedRuntimeConsumers::default()).0,
        }
    }

    #[cfg(test)]
    pub(super) fn subscription_receiver(&self) -> RelaySubscriptionReceiver<RelayRecordBatch> {
        self.subscriptions.receivers().new_receiver()
    }

    pub(super) fn set_capacity(&self, capacity: NonZeroUsize) {
        self.owner_capacity.store(capacity.get(), Ordering::Release);
        let owner_buffers = self.owner_buffers.load();
        for buffer in owner_buffers.buffers() {
            buffer.set_capacity(capacity);
        }
    }

    /// Publishes a buffer for `unit`, of the relay's current capacity, and returns the receiver its
    /// owner task drains together with the buffer it withdraws when it ends.
    pub(super) fn activate_owner_buffer(
        &self,
        unit: Unit,
        metrics: RelayMetricsHandle,
    ) -> (RelayRuntimeConsumerReceiver, StdArc<RelayOwnerBuffer>) {
        let capacity = NonZeroUsize::new(self.owner_capacity.load(Ordering::Acquire))
            .verified("relay capacity is validated as nonzero before it is stored");
        let buffer = StdArc::new(RelayOwnerBuffer::with_capacity(capacity, metrics));
        let receiver = buffer.new_receiver();
        self.owner_buffers
            .rcu(|current| current.with(unit, buffer.clone()));
        (receiver, buffer)
    }

    /// Withdraws `unit`'s buffer while it is still `buffer`, so an ending owner never withdraws the
    /// buffer a successor of the same unit already published.
    pub(super) fn deactivate_owner_buffer(&self, unit: Unit, buffer: &StdArc<RelayOwnerBuffer>) {
        self.owner_buffers
            .rcu(|current| current.without(unit, buffer));
    }

    /// The owner buffer of `unit` held in full, for a caller that keeps it across an await.
    pub(super) fn owner_buffer(&self, unit: Unit) -> Option<StdArc<RelayOwnerBuffer>> {
        self.owner_buffers.load().get(unit).cloned()
    }

    pub(super) fn owner_buffer_len(&self, unit: Unit) -> Option<(usize, usize)> {
        let owner_buffers = self.owner_buffers.load();
        owner_buffers
            .get(unit)
            .map(|buffer| (buffer.len(), buffer.capacity()))
    }

    #[cfg(test)]
    pub(super) fn begin_owner_admission(&self) -> RelayOwnerAdmission {
        RelayOwnerAdmission::new(self.transit.clone())
    }

    #[cfg(test)]
    pub(super) fn begin_owner_batch_completion(&self) -> RelayOwnerBatchCompletion {
        RelayOwnerBatchCompletion::new(self.transit.clone())
    }

    pub(super) fn runtime_consumer_receiver_for_mode(
        &self,
        mode: AckMode,
    ) -> RelayRuntimeConsumerReceiver {
        self.runtime_consumer_broadcast_for_mode(mode)
            .new_receiver()
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "unit registration retains its audiences before delivery starts"
        )
    )]
    fn unit_audiences(&self, unit: Unit) -> Arc<UnitRuntimeAudiences> {
        let mut audiences = self.unit_audiences.lock();
        audiences
            .entry(unit)
            .or_insert_with(|| {
                Arc::new(UnitRuntimeAudiences {
                    dispatch_gate: Arc::new(RelayDispatchGate::new()),
                    transit: Arc::new(RelayTransit::within(self.transit.clone())),
                    attached: self.attached_runtime_consumers.new_audience().assured(
                        "each audience is retained in memory before another identity is allocated",
                    ),
                    detached: self.detached_runtime_consumers.new_audience().assured(
                        "each audience is retained in memory before another identity is allocated",
                    ),
                })
            })
            .clone()
    }

    pub(super) fn dispatch_gate(&self) -> Arc<RelayDispatchGate> {
        self.dispatch_gate.clone()
    }

    async fn acquire_branch_dispatch_gates(
        &self,
        key: &Option<BranchKey>,
    ) -> Vec<OwnedRelayDispatchPermit> {
        let fingerprint = key.as_ref().map(BranchKey::fingerprint);
        let gates = self.branch_dispatch_gates.entries.load_full();
        let mut permits = Vec::new();
        for scoped in gates.iter() {
            nervix_primitives::task::consume_budget().await;
            if scoped.scope.contains(fingerprint.as_ref()) {
                permits.push(RelayDispatchGate::acquire_owned(&scoped.gate).await);
            }
        }
        permits
    }

    #[allow(deprecated)] // until try_update is stabilized
    async fn engage_branch_dispatch_gate(
        &self,
        scope: WasmStateResetScope,
        deadline: Instant,
        reason: &str,
    ) -> Option<BranchRelayDispatchGateLease> {
        let branch_gate = Arc::new(RelayDispatchGate::new());
        let mut branch_lease =
            RelayDispatchGateLease::engage(branch_gate.clone(), deadline, reason.to_string());
        let mut publication_fence = RelayDispatchGateLease::engage(
            self.dispatch_gate.clone(),
            deadline,
            reason.to_string(),
        );
        if !publication_fence.wait_quiescent().await {
            return None;
        }
        #[allow(deprecated)] // until try_update is stabilized
        let id = self
            .branch_dispatch_gates
            .next_id
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                current.checked_add(1)
            })
            .assured("a relay cannot publish 2^64 branch-scoped gate leases");
        self.branch_dispatch_gates.entries.rcu(|current| {
            let engaged = [BranchRelayDispatchGate {
                id,
                scope,
                gate: branch_gate.clone(),
            }];
            let mut next = Vec::with_capacity(
                current
                    .len()
                    .checked_add(engaged.len())
                    .assured("a process cannot hold usize::MAX branch-scoped relay gates"),
            );
            next.extend(current.iter().cloned());
            next.extend(engaged);
            next
        });
        drop(publication_fence);
        if !branch_lease.wait_quiescent().await {
            self.remove_branch_dispatch_gate(id);
            return None;
        }
        Some(BranchRelayDispatchGateLease {
            gates: self.branch_dispatch_gates.clone(),
            id,
            gate: Some(branch_lease),
        })
    }

    fn remove_branch_dispatch_gate(&self, id: u64) {
        self.branch_dispatch_gates.remove(id);
    }

    pub(super) fn dispatch_is_fenced(&self) -> bool {
        self.dispatch_gate.is_engaged()
    }

    pub(super) fn runtime_consumer_buffer_len(&self) -> usize {
        self.attached_runtime_consumers
            .len()
            .checked_add(self.detached_runtime_consumers.len())
            .assured("both counts are lengths of collections this node holds in memory")
    }

    pub(super) fn outstanding_work_len(&self) -> usize {
        self.transit
            .held()
            .checked_add(self.runtime_consumer_buffer_len())
            .assured("both counts total batches this node already holds in memory")
    }

    /// Splits this relay's outstanding batches for a domain stop or local save into `(in_motion,
    /// held)`: batches queued behind a unit with an unplaced consumer cannot move on during a
    /// stop and count as held so the stop finishes cleanly rather than hanging, while batches of
    /// placed units stay in motion and drain normally.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "a stop drain reads the map of unit audiences once per pass to split paused \
                      unplaced-partition transit from active work",
            key = "one relay's scheduled units",
            bound = "one short lock reading atomic transit counters; released before returning"
        )
    )]
    pub(super) fn outstanding_work_for_stop(&self) -> (usize, usize) {
        let unplaced = self.unplaced_consumers.borrow().clone();
        let runtime_buffers = self.runtime_consumer_buffer_len();
        let transit_held = self.transit.held();
        if unplaced.is_empty() {
            return (
                transit_held
                    .checked_add(runtime_buffers)
                    .assured("both counts total batches this node already holds in memory"),
                0,
            );
        }
        if unplaced.whole_relay {
            return (runtime_buffers, transit_held);
        }
        let paused_transit = {
            let audiences = self.unit_audiences.lock();
            unplaced
                .units
                .iter()
                .filter_map(|unit| audiences.get(unit))
                .fold(0_usize, |acc, audience| {
                    acc.checked_add(audience.transit.held())
                        .assured("partition transits total batches this node already holds")
                })
        };
        let held = paused_transit.min(transit_held);
        let in_motion = transit_held
            .checked_sub(held)
            .verified("held is bounded by transit_held")
            .checked_add(runtime_buffers)
            .assured("both counts total batches this node already holds in memory");
        (in_motion, held)
    }

    pub(super) fn has_unplaced_consumer(&self, unit: Unit) -> bool {
        self.unplaced_consumers.borrow().covers(unit)
    }

    pub(super) fn subscribe_unplaced_consumers(&self) -> watch::Receiver<UnplacedRuntimeConsumers> {
        self.unplaced_consumers.subscribe()
    }

    pub(super) fn replace_unplaced_consumers(&self, next: UnplacedRuntimeConsumers) {
        self.unplaced_consumers.send_if_modified(|current| {
            if *current == next {
                false
            } else {
                *current = next;
                true
            }
        });
    }

    pub(super) fn withdraw_dropped_unplaced_consumers(&self, remaining: UnplacedRuntimeConsumers) {
        self.unplaced_consumers.send_if_modified(|current| {
            if *current == remaining || !remaining.is_subset_of(current) {
                false
            } else {
                *current = remaining;
                true
            }
        });
    }

    pub(super) fn clear_unplaced_consumers(&self) {
        self.replace_unplaced_consumers(UnplacedRuntimeConsumers::default());
    }

    pub(super) fn runtime_consumer_broadcast_for_mode(
        &self,
        mode: AckMode,
    ) -> &RelayBroadcast<RelayRecordBatch> {
        match mode {
            AckMode::Attached => &self.attached_runtime_consumers,
            AckMode::Detached => &self.detached_runtime_consumers,
        }
    }

    pub(super) async fn fanout_subscriptions(&self, batch: &RelayRecordBatch) {
        if self.subscriptions.receiver_count() == 0 {
            return;
        }
        self.subscriptions.broadcast(batch.detached()).await;
    }
}

impl BranchCollapseNode {
    pub(super) fn new(capacity: NonZeroUsize, held: &nervix_execution::HeldMemory) -> Self {
        Self {
            fanout: RelayConsumerFanout::new(capacity, held),
        }
    }

    #[cfg(test)]
    pub(super) fn subscription_receiver(&self) -> RelaySubscriptionReceiver<RelayRecordBatch> {
        self.fanout.subscription_receiver()
    }

    pub(super) fn set_capacity(&self, capacity: NonZeroUsize) {
        self.fanout.set_capacity(capacity);
    }

    pub(super) fn runtime_consumer_receiver_for_mode(
        &self,
        mode: AckMode,
    ) -> RelayRuntimeConsumerReceiver {
        self.fanout.runtime_consumer_receiver_for_mode(mode)
    }

    pub(super) async fn fanout_subscriptions(&self, batch: &RelayRecordBatch) {
        self.fanout.fanout_subscriptions(batch).await;
    }
}

impl RelayBoundaryFanout {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            observer,
            reason = "a selected-unit drain observes retained transit and dedicated consumer \
                      queues"
        )
    )]
    pub(super) fn unit_outstanding_work_len(&self, units: &BTreeSet<Unit>) -> usize {
        let audiences = self.consumers().unit_audiences.lock();
        units
            .iter()
            .filter_map(|unit| audiences.get(unit))
            .map(|audience| {
                audience
                    .transit
                    .held()
                    .checked_add(audience.attached.dedicated_len())
                    .and_then(|count| count.checked_add(audience.detached.dedicated_len()))
                    .assured("the counts total batches retained in memory")
            })
            .sum()
    }

    /// What the partitions `units` names hold in transit on this node, or the whole relay without a
    /// selection.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            observer,
            reason = "a planned move's drain observes the retained transit of the relays it \
                      leaves open"
        )
    )]
    pub(super) fn transits(&self, units: Option<&BTreeSet<Unit>>) -> Vec<Arc<RelayTransit>> {
        let Some(units) = units else {
            return vec![self.transit().clone()];
        };
        let audiences = self.consumers().unit_audiences.lock();
        units
            .iter()
            .filter_map(|unit| audiences.get(unit))
            .map(|audience| audience.transit.clone())
            .collect()
    }

    /// The transit of the whole relay on this node and that of each of its partitions here.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            observer,
            reason = "a swap that waits for a part to empty observes the retained transit of the \
                      relays further down"
        )
    )]
    pub(super) fn every_transit(&self) -> Vec<Arc<RelayTransit>> {
        let mut transits = vec![self.transit().clone()];
        let audiences = self.consumers().unit_audiences.lock();
        for audience in audiences.values() {
            transits.push(audience.transit.clone());
        }
        transits
    }

    pub(super) fn consumers(&self) -> &RelayConsumerFanout {
        match self {
            Self::Direct(fanout) => fanout,
            Self::BranchCollapse(collapse) => &collapse.fanout,
        }
    }

    /// The `CAPACITY` of each unit owner's buffer, in batches.
    pub(super) fn owner_capacity(&self) -> usize {
        self.consumers().owner_capacity.load(Ordering::Acquire)
    }

    /// Lifecycle binding of the fixed dispatch fence for one partition. Record delivery retains
    /// this gate through its services and never returns to the audience registry.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "installation and handoff retain the partition dispatch gate before use"
        )
    )]
    pub(super) fn unit_dispatch_gate(&self, unit: Unit) -> Option<Arc<RelayDispatchGate>> {
        if unit == Unit::SINGLE {
            return None;
        }
        Some(self.consumers().unit_audiences(unit).dispatch_gate.clone())
    }
    /// A relay's fan-out that delivers each batch as its producer sent it, its content counting in
    /// `held`, the node's held memory.
    pub(super) fn direct(capacity: NonZeroUsize, held: &nervix_execution::HeldMemory) -> Self {
        Self::Direct(Arc::new(RelayConsumerFanout::new(capacity, held)))
    }

    /// A relay's fan-out that collapses its branches, its content counting in `held`, the node's
    /// held memory.
    pub(super) fn branch_collapse(
        capacity: NonZeroUsize,
        held: &nervix_execution::HeldMemory,
    ) -> Self {
        Self::BranchCollapse(Arc::new(BranchCollapseNode::new(capacity, held)))
    }

    pub(super) fn uses_branch_collapse(&self) -> bool {
        match self {
            Self::Direct(_) => false,
            Self::BranchCollapse(_) => true,
        }
    }

    pub(super) fn set_capacity(&self, capacity: NonZeroUsize) {
        match self {
            Self::Direct(fanout) => fanout.set_capacity(capacity),
            Self::BranchCollapse(branch_collapse) => branch_collapse.set_capacity(capacity),
        }
    }

    pub(super) fn activate_owner_buffer(
        &self,
        unit: Unit,
        metrics: RelayMetricsHandle,
    ) -> (RelayRuntimeConsumerReceiver, StdArc<RelayOwnerBuffer>) {
        match self {
            Self::Direct(fanout) => fanout.activate_owner_buffer(unit, metrics),
            Self::BranchCollapse(branch_collapse) => {
                branch_collapse.fanout.activate_owner_buffer(unit, metrics)
            }
        }
    }

    pub(super) fn deactivate_owner_buffer(&self, unit: Unit, buffer: &StdArc<RelayOwnerBuffer>) {
        match self {
            Self::Direct(fanout) => fanout.deactivate_owner_buffer(unit, buffer),
            Self::BranchCollapse(branch_collapse) => {
                branch_collapse.fanout.deactivate_owner_buffer(unit, buffer);
            }
        }
    }

    pub(super) fn owner_buffer(&self, unit: Unit) -> Option<StdArc<RelayOwnerBuffer>> {
        match self {
            Self::Direct(fanout) => fanout.owner_buffer(unit),
            Self::BranchCollapse(branch_collapse) => branch_collapse.fanout.owner_buffer(unit),
        }
    }

    pub(super) fn owner_buffer_len(&self, unit: Unit) -> Option<(usize, usize)> {
        match self {
            Self::Direct(fanout) => fanout.owner_buffer_len(unit),
            Self::BranchCollapse(branch_collapse) => branch_collapse.fanout.owner_buffer_len(unit),
        }
    }

    /// The batches this relay holds in transit on this node.
    pub(super) fn transit(&self) -> &Arc<RelayTransit> {
        match self {
            Self::Direct(fanout) => &fanout.transit,
            Self::BranchCollapse(branch_collapse) => &branch_collapse.fanout.transit,
        }
    }

    pub(super) fn held_messages(&self) -> &Arc<RelayHeldMessages> {
        &self.consumers().held_messages
    }

    pub(super) fn dispatch_gate(&self) -> Arc<RelayDispatchGate> {
        match self {
            Self::Direct(fanout) => fanout.dispatch_gate(),
            Self::BranchCollapse(branch_collapse) => branch_collapse.fanout.dispatch_gate(),
        }
    }

    /// The gate a batch another node's owner routed here passes on its way to this node's
    /// consumers of the relay.
    pub(super) fn routed_gate(&self) -> &Arc<RelayDispatchGate> {
        &self.consumers().routed_gate
    }

    pub(super) async fn engage_branch_dispatch_gate(
        &self,
        scope: WasmStateResetScope,
        deadline: Instant,
        reason: &str,
    ) -> Option<BranchRelayDispatchGateLease> {
        match self {
            Self::Direct(fanout) => {
                fanout
                    .engage_branch_dispatch_gate(scope, deadline, reason)
                    .await
            }
            Self::BranchCollapse(branch_collapse) => {
                branch_collapse
                    .fanout
                    .engage_branch_dispatch_gate(scope, deadline, reason)
                    .await
            }
        }
    }

    async fn acquire_branch_dispatch_gates(
        &self,
        key: &Option<BranchKey>,
    ) -> Vec<OwnedRelayDispatchPermit> {
        match self {
            Self::Direct(fanout) => fanout.acquire_branch_dispatch_gates(key).await,
            Self::BranchCollapse(branch_collapse) => {
                branch_collapse
                    .fanout
                    .acquire_branch_dispatch_gates(key)
                    .await
            }
        }
    }

    pub(super) fn dispatch_is_fenced(&self) -> bool {
        match self {
            Self::Direct(fanout) => fanout.dispatch_is_fenced(),
            Self::BranchCollapse(branch_collapse) => branch_collapse.fanout.dispatch_is_fenced(),
        }
    }

    pub(super) fn outstanding_work_len(&self) -> usize {
        match self {
            Self::Direct(fanout) => fanout.outstanding_work_len(),
            Self::BranchCollapse(branch_collapse) => branch_collapse.fanout.outstanding_work_len(),
        }
    }

    pub(super) fn outstanding_work_for_stop(&self) -> (usize, usize) {
        self.consumers().outstanding_work_for_stop()
    }

    pub(super) fn has_unplaced_consumer(&self, unit: Unit) -> bool {
        self.consumers().has_unplaced_consumer(unit)
    }

    pub(super) fn subscribe_unplaced_consumers(&self) -> watch::Receiver<UnplacedRuntimeConsumers> {
        self.consumers().subscribe_unplaced_consumers()
    }

    pub(super) fn replace_unplaced_consumers(&self, next: UnplacedRuntimeConsumers) {
        self.consumers().replace_unplaced_consumers(next);
    }

    pub(super) fn withdraw_dropped_unplaced_consumers(&self, remaining: UnplacedRuntimeConsumers) {
        self.consumers()
            .withdraw_dropped_unplaced_consumers(remaining);
    }

    pub(super) fn clear_unplaced_consumers(&self) {
        self.consumers().clear_unplaced_consumers();
    }

    #[cfg(test)]
    pub(super) fn subscription_receiver(&self) -> RelaySubscriptionReceiver<RelayRecordBatch> {
        match self {
            Self::Direct(fanout) => fanout.subscription_receiver(),
            Self::BranchCollapse(branch_collapse) => branch_collapse.subscription_receiver(),
        }
    }

    /// The session subscribers of this relay.
    pub(super) fn subscriptions(&self) -> &RelaySubscriptions {
        match self {
            Self::Direct(fanout) => &fanout.subscriptions,
            Self::BranchCollapse(branch_collapse) => &branch_collapse.fanout.subscriptions,
        }
    }

    pub(super) fn runtime_consumer_receiver_for_mode(
        &self,
        mode: AckMode,
    ) -> RelayRuntimeConsumerReceiver {
        match self {
            Self::Direct(fanout) => fanout.runtime_consumer_receiver_for_mode(mode),
            Self::BranchCollapse(branch_collapse) => {
                branch_collapse.runtime_consumer_receiver_for_mode(mode)
            }
        }
    }

    pub(super) async fn fanout_subscriptions(&self, batch: &RelayRecordBatch) {
        match self {
            Self::Direct(fanout) => fanout.fanout_subscriptions(batch).await,
            Self::BranchCollapse(branch_collapse) => {
                branch_collapse.fanout_subscriptions(batch).await;
            }
        }
    }
}

impl RelayRuntimeFanIn {
    pub(super) fn new(receiver: RelayRuntimeConsumerReceiver) -> Self {
        Self { receiver }
    }

    #[cfg(any(test, feature = "benchmarks"))]
    pub(super) async fn recv(&mut self) -> Option<RelayRecordBatch> {
        self.recv_held().await.map(RelayRecordBatch::leave_relay)
    }

    async fn recv_held(&mut self) -> Option<RelayRecordBatch> {
        nervix_primitives::task::consume_budget().await;
        self.receiver.recv().await
    }

    pub(super) fn try_recv(&mut self) -> RelayTryRecv<RelayRecordBatch> {
        match self.receiver.try_recv() {
            RelayTryRecv::Batch(batch) => RelayTryRecv::Batch(batch.leave_relay()),
            RelayTryRecv::Empty => RelayTryRecv::Empty,
            RelayTryRecv::Closed => RelayTryRecv::Closed,
        }
    }

    /// Leaves the relay's fan-out as the drop that destroys this consumer does, answering the
    /// batches delivered here that it has not taken; the caller releases their shares as done.
    pub(super) fn depart_releasing(&mut self) -> Vec<RelayRecordBatch> {
        let mut batches = self.receiver.depart_releasing();
        for batch in &mut batches {
            if let Some(hold) = batch.relay_hold.take() {
                hold.record_departure();
            }
        }
        batches
    }

    pub(super) fn poll_recv(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<RelayRecordBatch>> {
        self.receiver
            .poll_recv(cx)
            .map(|batch| batch.map(RelayRecordBatch::leave_relay))
    }

    pub(super) fn pending_len(&self) -> usize {
        self.receiver.len()
    }

    /// This consumer's backlog, for the drain of the graph node that reads it.
    pub(super) fn backlog(&self) -> RelayConsumerBacklog<RelayRecordBatch> {
        self.receiver.backlog()
    }

    /// Polls one relay batch while keeping quiesce accounting continuous across dequeue.
    pub(super) fn poll_recv_with_quiesce(
        &mut self,
        cx: &mut std::task::Context<'_>,
        counters: Option<&Arc<NodeQuiesceCounters>>,
    ) -> std::task::Poll<Option<(RelayRecordBatch, Option<NodeQuiesceWorkGuard>)>> {
        let work = counters.map(|counters| NodeQuiesceWorkGuard::begin(counters.clone()));
        match self.poll_recv(cx) {
            std::task::Poll::Ready(Some(batch)) => {
                let work = work.map(NodeQuiesceWorkGuard::for_taken_in_batch);
                std::task::Poll::Ready(Some((batch, work)))
            }
            std::task::Poll::Ready(None) => std::task::Poll::Ready(None),
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }

    /// Tries one relay batch while keeping quiesce accounting continuous across dequeue.
    pub(super) fn try_recv_with_quiesce(
        &mut self,
        counters: Option<&Arc<NodeQuiesceCounters>>,
    ) -> RelayTryRecv<(RelayRecordBatch, Option<NodeQuiesceWorkGuard>)> {
        let work = counters.map(|counters| NodeQuiesceWorkGuard::begin(counters.clone()));
        match self.try_recv() {
            RelayTryRecv::Batch(batch) => {
                let work = work.map(NodeQuiesceWorkGuard::for_taken_in_batch);
                RelayTryRecv::Batch((batch, work))
            }
            RelayTryRecv::Empty => RelayTryRecv::Empty,
            RelayTryRecv::Closed => RelayTryRecv::Closed,
        }
    }
}

impl RelayBoundaryServices {
    pub(super) fn transit_for_unit(&self, unit: Unit) -> &Arc<RelayTransit> {
        match self.unit_runtime_consumers.get(&unit) {
            Some(consumers) => &consumers.audiences.transit,
            None => self.fanout.transit(),
        }
    }
    fn unit_dispatch_gate(&self, unit: Unit) -> Option<&Arc<RelayDispatchGate>> {
        self.unit_runtime_consumers
            .get(&unit)
            .map(|consumers| &consumers.audiences.dispatch_gate)
    }
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "execution binding retains all declared unit audiences and gates once"
        )
    )]
    pub(super) fn new(
        fanout: RelayBoundaryFanout,
        attached_runtime_consumer_count: usize,
        detached_runtime_consumer_count: usize,
        remote_runtime_consumers: Vec<RemoteRuntimeConsumer>,
        remote_dispatcher: Option<StdArc<RemoteDispatcher>>,
        partitioning: RelayPartitioning,
        domain_ack_tracker: Arc<AckRootTracker>,
    ) -> Self {
        let unit_runtime_consumers = partitioning
            .units()
            .into_iter()
            .filter(|unit| *unit != Unit::SINGLE)
            .map(|unit| {
                (
                    unit,
                    UnitRuntimeConsumers {
                        audiences: fanout.consumers().unit_audiences(unit),
                        attached: AtomicUsize::new(0),
                        detached: AtomicUsize::new(0),
                    },
                )
            })
            .collect();
        // The dispatcher carries the timing its node installs. Services built without one reach no
        // other node, so their deliveries keep the default timing a node holds before it installs
        // its committed parameters.
        let remote_ack_timing = match &remote_dispatcher {
            Some(dispatcher) => dispatcher.registry.ack_timing().clone(),
            None => SharedRemoteAckTiming::default(),
        };
        Self {
            fanout,
            attached_runtime_consumer_count: AtomicUsize::new(attached_runtime_consumer_count),
            detached_runtime_consumer_count: AtomicUsize::new(detached_runtime_consumer_count),
            unit_runtime_consumers,
            remote_runtime_consumers: ArcSwap::from_pointee(remote_runtime_consumers),
            remote_dispatcher,
            remote_ack_timing,
            partitioning,
            owners: ArcSwap::from_pointee(RelayOwnerRoutes::default()),
            domain_ack_tracker,
            channels: RelayChannels::for_units(&partitioning.units()),
            attached_consumers_dropped: AtomicBool::new(false),
            dropped: AtomicBool::new(false),
        }
    }

    /// Records that a drop removed the relay. The drop marks the relay before it stops the owner
    /// tasks whose exit removes and closes their buffers, so a delivery that finds its owner buffer
    /// gone or closed reads the mark set.
    pub(super) fn mark_dropped(&self) {
        self.dropped.store(true, Ordering::SeqCst);
        self.fanout.clear_unplaced_consumers();
    }

    /// Publishes which units of this relay currently have an active, non-dropped consumer assigned
    /// to no cluster node, waking any owner fan-out paused on those units when placement returns.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "schedule publication updates which relay units wait for unplaced consumers"
        )
    )]
    pub(in crate::runtime) fn replace_unplaced_runtime_consumers(
        &self,
        unplaced: UnplacedRuntimeConsumers,
    ) {
        self.fanout.replace_unplaced_consumers(unplaced);
    }

    /// Withdraws unplaced-consumer entries for consumers a drop destroyed, waking any paused
    /// owner fan-out once no active consumer of its unit remains unplaced.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a drop withdraws unplaced-consumer holds for the consumers it destroyed"
        )
    )]
    pub(in crate::runtime) fn withdraw_dropped_unplaced_runtime_consumers(
        &self,
        remaining: UnplacedRuntimeConsumers,
    ) {
        self.fanout.withdraw_dropped_unplaced_consumers(remaining);
    }

    /// Whether a drop removed the relay, so a batch that still reaches it counts as done.
    pub(super) fn is_dropped(&self) -> bool {
        self.dropped.load(Ordering::SeqCst)
    }

    /// The unit that owns the branch `key` names, refusing a keyless batch of a partitioned relay.
    pub(super) fn unit_of(
        &self,
        key: &Option<BranchKey>,
    ) -> error_stack::Result<Unit, RelayPartitionError> {
        self.partitioning.unit_of(key)
    }

    /// The `CAPACITY` of each unit owner's buffer, in batches.
    pub(super) fn owner_capacity(&self) -> usize {
        self.fanout.owner_capacity()
    }

    /// Whether the partition count these services place keys by schedules `unit`.
    pub(super) fn declares_unit(&self, unit: Unit) -> bool {
        self.partitioning.units().contains(&unit)
    }

    /// The input of a consumer unit that holds only keys the parametrizer's previous partition
    /// count placed there: an audience of the relay's fan-out no producer dispatches to, since the
    /// current count places no key in `unit`. Delivery counts no such consumer.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a holding unit's consumer takes its dormant input once when it is installed"
        )
    )]
    pub(super) fn dormant_unit_fan_in(&self, mode: AckMode, unit: Unit) -> RelayRuntimeFanIn {
        let audiences = self.fanout.consumers().unit_audiences(unit);
        let audience = match mode {
            AckMode::Attached => &audiences.attached,
            AckMode::Detached => &audiences.detached,
        };
        RelayRuntimeFanIn::new(audience.new_receiver())
    }

    /// Services of the same relay on the same fan-out, for the partition count `partitioning`
    /// places keys by. The fan-out keeps its subscribers, common consumers and the audiences of the units
    /// both counts share; every runtime consumer registers with the new services afresh.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a partition count change replaces the relay's services once per activation"
        )
    )]
    pub(super) fn repartitioned(&self, partitioning: RelayPartitioning) -> Self {
        let services = Self::new(
            self.fanout.clone(),
            0,
            0,
            self.remote_runtime_consumers.load().as_ref().clone(),
            self.remote_dispatcher.clone(),
            partitioning,
            self.domain_ack_tracker.clone(),
        );
        services.replace_owner_routes(self.owners.load().as_ref().clone());
        services
    }

    #[cfg(test)]
    pub(super) fn subscription_receiver(&self) -> RelaySubscriptionReceiver<RelayRecordBatch> {
        self.fanout.subscription_receiver()
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "schedule publication replaces the relay's owner route"
        )
    )]
    pub(super) fn replace_owner_routes(&self, routes: RelayOwnerRoutes) {
        let changed = self.owners.load().changed_units(&routes);
        if !changed.is_empty() {
            // Only the branches of a unit whose owner moved retire their channels; every other
            // unit's producers keep delivering to the owner they already reach.
            self.channels.replace_owner_of(&changed);
        }
        // Routes that keep every owner still take the revision that confirmed them, which the
        // deliveries that follow them name.
        self.owners.store(StdArc::new(routes));
    }

    /// A committed forced move cannot drain through its fenced former owner. Retire only a
    /// changed route's preceding channels while its dispatch gate is closed; normal publication
    /// creates the successor generation after the swap has installed its consumers. A unit whose
    /// owner moves is withdrawn from that owner first, as are the routes to removed remote
    /// consumers. A delivery to one of those receivers stops waiting for its answer once this
    /// node cannot reach it, and gives the gate back.
    ///
    /// The channels of the units `leaving` names stay: their owner on this node ends with the swap,
    /// and hands on what its buffer holds along them first. The swap withdrew the receivers of such
    /// a unit as it began, through [`Self::withdraw_receivers_of`].
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "forced schedule installation fences changed routes"
        )
    )]
    pub(super) fn fence_routing_change(
        &self,
        routes: &RelayOwnerRoutes,
        consumers: &[RemoteRuntimeConsumer],
        leaving: &BTreeSet<Unit>,
    ) {
        let mut moved_owners = self.owners.load().changed_units(routes);
        moved_owners.retain(|unit| !leaving.contains(unit));
        let installed_consumers = self.remote_runtime_consumers.load();
        let mut changed_consumers = self.changed_consumer_units(&installed_consumers, consumers);
        changed_consumers.retain(|unit| !leaving.contains(unit));
        let mut changed = moved_owners.clone();
        changed.extend(changed_consumers.iter().copied());
        changed.sort_unstable();
        changed.dedup();
        // A new relay owner publishes its own fan-out table. Where the owner stays, compare the
        // two tables to find the exact receiver that left.
        let removed_consumers = Self::removed_consumer_routes(
            &installed_consumers,
            consumers,
            &changed_consumers,
            &moved_owners,
        );
        self.channels
            .fence_routing_of(&changed, &moved_owners, &removed_consumers);
    }

    /// Withdraws every consumer and subscriber node of the units `leaving` names from their owners
    /// on this node, which a forced swap ends, before that swap stops or holds anything. No owner
    /// here delivers to them after it, and until then each such owner hands on what it holds and
    /// what still reaches it. By this its deliveries know that nothing but the receiver itself can
    /// end them, so they wait for one that may still answer and give up one that stays silent.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a forced schedule installation tells the owners it ends here once"
        )
    )]
    pub(super) fn withdraw_receivers_of(&self, leaving: &BTreeSet<Unit>) {
        self.channels.withdraw_receivers_of(leaving);
    }

    pub(super) fn dispatch_is_fenced(&self, unit: Unit) -> bool {
        self.fanout.dispatch_is_fenced()
            || self
                .unit_dispatch_gate(unit)
                .is_some_and(|gate| gate.is_engaged())
    }

    /// Whether reads of the materialized state of `unit` are held back now. Such a read finds
    /// nothing.
    pub(super) fn holds_state_reads(&self, unit: Unit) -> bool {
        self.fanout.consumers().dispatch_gate.holds_state_reads()
            || self
                .unit_dispatch_gate(unit)
                .is_some_and(|gate| gate.holds_state_reads())
    }

    /// The gates of [`Self::holds_state_reads`] that hold reads of `unit` back now: a dependency
    /// read of the unit's materialized state stays parked until each of them lets reads go on.
    pub(super) fn gates_holding_state_reads(&self, unit: Unit) -> Vec<Arc<RelayDispatchGate>> {
        [
            Some(self.fanout.dispatch_gate()),
            self.unit_dispatch_gate(unit).cloned(),
        ]
        .into_iter()
        .flatten()
        .filter(|gate| gate.holds_state_reads())
        .collect()
    }

    /// Whether `node_id` owns `unit`. Only a standalone runtime owns an unplaced unit.
    pub(super) fn is_owned_by(&self, node_id: Option<&ClusterNodeName>, unit: Unit) -> bool {
        let owners = self.owners.load();
        match (owners.owner_of(unit), node_id) {
            (Some(owner), Some(local)) => owner == local,
            (None, None) => true,
            (Some(_), None) | (None, Some(_)) => false,
        }
    }

    /// The owner of `unit` on the installed route, when a schedule places it.
    pub(super) fn owner_of(&self, unit: Unit) -> Option<RelayUnitOwner> {
        self.owners.load().route_to(unit)
    }

    pub(super) fn activate_owner_buffer(
        &self,
        unit: Unit,
        metrics: RelayMetricsHandle,
    ) -> (RelayRuntimeFanIn, StdArc<RelayOwnerBuffer>) {
        let (receiver, buffer) = self.fanout.activate_owner_buffer(unit, metrics);
        (RelayRuntimeFanIn::new(receiver), buffer)
    }

    pub(super) fn deactivate_owner_buffer(&self, unit: Unit, buffer: &StdArc<RelayOwnerBuffer>) {
        self.fanout.deactivate_owner_buffer(unit, buffer);
    }

    /// The ingress channel of `branch` on the current route, which an owner delivery of the relay
    /// itself takes once it holds its dispatch permits.
    #[cfg(test)]
    pub(super) fn ingress_slot(
        &self,
        branch: &Option<BranchKey>,
        unit: Unit,
    ) -> StdArc<RelayOutboundSlot> {
        self.channels.bind_relay(branch, unit).ingress()
    }

    pub(super) fn outbound_slot(
        &self,
        node_id: &ClusterNodeName,
        relay: &RelayName,
        kind: RelayPayloadKind,
        branch: &Option<BranchKey>,
        unit: Unit,
    ) -> StdArc<RelayOutboundSlot> {
        self.channels
            .bind_relay(branch, unit)
            .outbound(RelayOutboundChannel {
                node_id: node_id.clone(),
                relay: relay.clone(),
                kind,
            })
    }

    pub(super) fn subscription_channels(
        &self,
        branch: &Option<BranchKey>,
        unit: Unit,
        snapshot: StdArc<crate::runtime::SubscriptionInterestIndex>,
        domain: &DomainName,
        relay: &RelayName,
    ) -> StdArc<channels::SubscriptionChannels> {
        self.channels
            .bind_relay(branch, unit)
            .subscriptions(snapshot, domain, relay)
    }

    pub(super) fn retire_channels(&self) {
        self.channels.retire_all();
    }

    pub(super) fn remove_branch_slots(&self, branch: &Option<BranchKey>) {
        self.channels.retire_branch(branch);
    }

    /// Admits `batch` to this node's owner buffer of `unit`.
    ///
    /// Inside the relay's gates the batch never waits for room in the owner's buffer. The owner
    /// frees room by taking its next batch, which waits while a swap holds the owner's hand-on back,
    /// and the swap waits for every dispatch inside the gates: a dispatch waiting there for the owner
    /// would wait for the swap that waits for it. A batch that finds the buffer full leaves the gates,
    /// waits for room outside them and enters again.
    pub(super) async fn enqueue_owner_batch(
        &self,
        batch: &RelayRecordBatch,
        unit: Unit,
    ) -> RelayDispatchResult {
        self.enqueue_owner_batch_as(batch, unit, OwnerEntry::Produced)
            .await
    }

    /// Admits `batch` to this node's owner buffer of `unit` as `entry` passes the relay's gates,
    /// as [`Self::enqueue_owner_batch`] does for a producer's batch.
    pub(super) async fn enqueue_owner_batch_as(
        &self,
        batch: &RelayRecordBatch,
        unit: Unit,
        entry: OwnerEntry,
    ) -> RelayDispatchResult {
        // Counted from the first time the batch finds no room until the relay takes it or the
        // attempt ends.
        let mut waiting = None;
        loop {
            nervix_primitives::task::consume_budget().await;
            let full = match self
                .admit_owner_batch_without_waiting(batch, unit, entry)
                .await
            {
                OwnerBatchAdmission::Done(result) => return result,
                OwnerBatchAdmission::Full(buffer) => buffer,
            };
            waiting.get_or_insert_with(|| self.fanout.held_messages().wait_for_room(batch));
            // The gates are left: the room this batch waits for is freed by an owner that may be
            // waiting for a swap holding those gates.
            full.batches.publication().wait_for_room().await;
        }
    }

    /// One attempt at [`Self::enqueue_owner_batch`] under the relay's gates, which admits the batch
    /// when the owner's buffer has room for it now and never waits for that room.
    async fn admit_owner_batch_without_waiting(
        &self,
        batch: &RelayRecordBatch,
        unit: Unit,
        entry: OwnerEntry,
    ) -> OwnerBatchAdmission {
        let dispatch_gate = self.fanout.dispatch_gate();
        let _permits = self
            .pass_owner_gates(&dispatch_gate, unit, &batch.key, entry)
            .await;
        let Some(buffer) = self.fanout.owner_buffer(unit) else {
            // A drop that removed the relay stopped its owner after this delivery last read the
            // mark: the batch counts as done, as everything the owner held does.
            if self.is_dropped() {
                return OwnerBatchAdmission::Done(Ok(()));
            }
            return OwnerBatchAdmission::Done(RelayRejection::refuse(
                batch,
                RelayRefusal::OwnerBufferUnavailable,
            ));
        };
        let admission = RelayOwnerAdmission::new(self.transit_for_unit(unit).clone());
        // The batch's acknowledgement share is built only once the buffer has room for it, so a
        // batch that finds the buffer full leaves no share behind.
        // Claimed and measured before the buffer is entered, so the entry is built without either.
        let held_messages = self.fanout.held_messages();
        held_messages.claim_borrowed(batch);
        let held_bytes = batch.held_bytes();
        match buffer.batches.publication().try_broadcast_with(|| {
            let mut held = batch.attached();
            held.claimed = true;
            held.relay_hold =
                RelayHeldMessages::admit_local(held_messages, held.message_count(), held_bytes);
            held
        }) {
            Ok(_departures) => {}
            Err(RelayTryBroadcast::Full) => return OwnerBatchAdmission::Full(buffer),
            Err(RelayTryBroadcast::Closed(closed)) => {
                if self.is_dropped() {
                    closed.batch.ack_success();
                    return OwnerBatchAdmission::Done(Ok(()));
                }
                return OwnerBatchAdmission::Done(Err(RelayRejection::returned(
                    batch,
                    &closed.batch,
                    RelayRefusal::OwnerBufferUnavailable,
                )));
            }
        }
        admission.accept();
        buffer.observe_length();
        OwnerBatchAdmission::Done(Ok(()))
    }

    #[cfg(test)]
    pub(super) fn begin_owner_admission(&self, unit: Unit) -> RelayOwnerAdmission {
        RelayOwnerAdmission::new(self.transit_for_unit(unit).clone())
    }

    pub(super) fn begin_owner_batch_completion(&self, unit: Unit) -> RelayOwnerBatchCompletion {
        RelayOwnerBatchCompletion::new(self.transit_for_unit(unit).clone())
    }

    pub(super) fn observe_owner_buffer_length(&self, unit: Unit, metrics: &RelayMetricsHandle) {
        let Some((len, capacity)) = self.fanout.owner_buffer_len(unit) else {
            return;
        };
        metrics.observe_buffer(len, capacity);
    }

    pub(super) async fn fanout_local_subscriptions(&self, batch: &RelayRecordBatch) {
        self.fanout.fanout_subscriptions(batch).await;
    }

    pub(super) async fn fanout_remote_subscriptions(
        &self,
        domain: &DomainName,
        relay: &RelayName,
        unit: Unit,
        batch: &RelayRecordBatch,
    ) {
        let Some(dispatcher) = &self.remote_dispatcher else {
            return;
        };
        let remote_runtime_consumers = self.remote_runtime_consumers.load_full();
        let excluded_nodes = remote_runtime_consumers
            .iter()
            .filter(|consumer| consumer.mode_for(unit).is_some())
            .map(|consumer| consumer.node_id.clone())
            .collect::<BTreeSet<_>>();
        dispatcher
            .dispatch_subscription_fanout(
                self,
                domain,
                relay,
                unit,
                &batch.detached(),
                &excluded_nodes,
            )
            .await;
    }

    /// Hands a batch the owner of `unit` here fans out to the runtime consumers this node runs for
    /// it, waiting for room at each. Its consumers on other nodes can take what no consumer here
    /// does, and a relay no attached consumer reads leaves nothing to wait for.
    pub(super) async fn dispatch_local_runtime_consumers(
        &self,
        unit: Unit,
        batch: &RelayRecordBatch,
    ) -> RelayDispatchResult {
        match self.unit_runtime_consumers.get(&unit) {
            Some(of_unit) => {
                let audiences = &of_unit.audiences;
                self.hand_to_attached(Some(of_unit), || audiences.attached.publication(), batch)
                    .await?;
                self.hand_to_detached(Some(of_unit), || audiences.detached.publication(), batch)
                    .await;
            }
            None => {
                let consumers = self.fanout.consumers();
                let attached = || consumers.attached_runtime_consumers.publication();
                let detached = || consumers.detached_runtime_consumers.publication();
                self.hand_to_attached(None, attached, batch).await?;
                self.hand_to_detached(None, detached, batch).await;
            }
        }
        Ok(())
    }

    /// Hands `batch` to every attached runtime consumer `publication` selects, each with a share of
    /// its own, and answers how many those are.
    ///
    /// It waits until all of them have room. Given up before then, it has handed the batch to none
    /// of them and left its shares as they were.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the local publication callback borrows its retained common \
                                   or unit fan-out and only reads its immutable registration \
                                   snapshot")
    )]
    async fn hand_to_attached<'a, Selection: RelayConsumerSelection<RelayRecordBatch>>(
        &self,
        of_unit: Option<&UnitRuntimeConsumers>,
        publication: impl Fn() -> RelayPublication<'a, RelayRecordBatch, Selection>,
        batch: &RelayRecordBatch,
    ) -> Result<usize, Box<RelayRejection>> {
        let counted = self.counted_runtime_consumers(AckMode::Attached, of_unit);
        // The shares reserved for the attached consumers and the deliveries to them come from the
        // same registration snapshot, so a consumer that registers meanwhile never receives the
        // batch without a share of its own.
        let publication = publication();
        let found = publication.receivers();
        if found < counted {
            return Err(RelayRejection::refused(
                batch,
                RelayRefusal::AttachedConsumerUnavailable,
            ));
        }
        if found > 0 {
            let shares = || batch.attached_for_receivers(found);
            match publication.broadcast_with(shares).await {
                // A consumer a drop destroyed after this publication selected it leaves its share
                // to the publisher, which releases it as done.
                Ok(departures) => batch.release_shares_as_done(departures.released),
                Err(closed) => {
                    return Err(RelayRejection::returned(
                        batch,
                        &closed.batch,
                        RelayRefusal::AttachedConsumerUnavailable,
                    ));
                }
            }
        }
        Ok(found)
    }

    /// Hands `batch` to every detached runtime consumer `publication` selects, once all of them
    /// have room, and answers how many those are. Given up before then, it has handed the batch to
    /// none of them.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the local publication callback borrows its retained common \
                                   or unit fan-out and only reads its immutable registration \
                                   snapshot")
    )]
    async fn hand_to_detached<'a, Selection: RelayConsumerSelection<RelayRecordBatch>>(
        &self,
        of_unit: Option<&UnitRuntimeConsumers>,
        publication: impl Fn() -> RelayPublication<'a, RelayRecordBatch, Selection>,
        batch: &RelayRecordBatch,
    ) -> usize {
        let counted = self.counted_runtime_consumers(AckMode::Detached, of_unit);
        // Observation and publication are separate reads, so a consumer joining between the count
        // and the broadcast receives the batch.
        let found = publication().receivers();
        if found < counted {
            warn!("detached runtime consumer receiver is unavailable");
        }
        if found > 0 {
            let copy = || batch.detached_for_consumers();
            if let Err(error) = publication().broadcast_with(copy).await {
                warn!(
                    error = %error,
                    "detached runtime consumer relay broadcast failed"
                );
            }
        }
        found
    }

    pub(super) fn add_local_runtime_consumer(&self, mode: AckMode) -> RelayRuntimeFanIn {
        match mode {
            AckMode::Attached => {
                self.attached_consumers_dropped
                    .store(false, Ordering::Release);
                self.attached_runtime_consumer_count
                    .fetch_add(1, Ordering::AcqRel);
            }
            AckMode::Detached => {
                self.detached_runtime_consumer_count
                    .fetch_add(1, Ordering::AcqRel);
            }
        }
        RelayRuntimeFanIn::new(self.fanout.runtime_consumer_receiver_for_mode(mode))
    }

    pub(super) fn with_unit_runtime_consumer_counts(
        self,
        counts: BTreeMap<Unit, (usize, usize)>,
    ) -> Self {
        for (unit, (attached, detached)) in counts {
            let consumers = self
                .unit_runtime_consumers
                .get(&unit)
                .verified("scoped registrations name a unit declared by the relay");
            consumers.attached.store(attached, Ordering::Release);
            consumers.detached.store(detached, Ordering::Release);
        }
        self
    }

    pub(super) fn add_local_unit_runtime_consumer(
        &self,
        mode: AckMode,
        unit: Unit,
    ) -> RelayRuntimeFanIn {
        if unit == Unit::SINGLE {
            return self.add_local_runtime_consumer(mode);
        }
        let consumers = self
            .unit_runtime_consumers
            .get(&unit)
            .verified("the validated processor and its input share partition units");
        let (count, audience) = match mode {
            AckMode::Attached => (&consumers.attached, &consumers.audiences.attached),
            AckMode::Detached => (&consumers.detached, &consumers.audiences.detached),
        };
        if let AckMode::Attached = mode {
            self.attached_consumers_dropped
                .store(false, Ordering::Release);
        }
        count
            .fetch_add(1, Ordering::AcqRel)
            .checked_add(1)
            .assured("registered consumers occupy memory");
        RelayRuntimeFanIn::new(audience.new_receiver())
    }

    /// A receiver for a runtime consumer of `unit` that this relay already counts, such as the
    /// input of a task a failed swap starts again while its registration stayed in place. It
    /// reads from the same audience a counted registration does and changes no count.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a failed swap's restore takes a restarted task's input once, before the \
                      task runs"
        )
    )]
    pub(super) fn registered_unit_runtime_fan_in(
        &self,
        mode: AckMode,
        unit: Unit,
    ) -> RelayRuntimeFanIn {
        if unit == Unit::SINGLE {
            return RelayRuntimeFanIn::new(self.fanout.runtime_consumer_receiver_for_mode(mode));
        }
        self.dormant_unit_fan_in(mode, unit)
    }

    /// The runtime consumers of `mode` a publication to `unit` counts on.
    #[cfg(all(test, feature = "testing"))]
    pub(super) fn counted_unit_runtime_consumers(&self, mode: AckMode, unit: Unit) -> usize {
        self.counted_runtime_consumers(mode, self.unit_runtime_consumers.get(&unit))
    }

    /// The runtime consumers of `mode` a publication counts on: those of the whole relay and, where
    /// it is one to a single partition, those of that partition in `of_unit`.
    fn counted_runtime_consumers(
        &self,
        mode: AckMode,
        of_unit: Option<&UnitRuntimeConsumers>,
    ) -> usize {
        let whole = match mode {
            AckMode::Attached => &self.attached_runtime_consumer_count,
            AckMode::Detached => &self.detached_runtime_consumer_count,
        }
        .load(Ordering::Acquire);
        let Some(consumers) = of_unit else {
            return whole;
        };
        let of_unit = match mode {
            AckMode::Attached => &consumers.attached,
            AckMode::Detached => &consumers.detached,
        }
        .load(Ordering::Acquire);
        whole
            .checked_add(of_unit)
            .assured("registered consumers are held in memory")
    }

    /// Removes the registration of a runtime consumer of `unit` that a drop destroys, before the
    /// consumer leaves the fan-out, so no publication counts a consumer it can no longer find.
    pub(super) fn remove_dropped_unit_runtime_consumer(&self, mode: AckMode, unit: Unit) {
        self.remove_local_unit_runtime_consumer(mode, unit);
        if let AckMode::Attached = mode {
            self.attached_consumers_dropped
                .store(true, Ordering::Release);
        }
    }

    pub(super) fn remove_local_unit_runtime_consumer(&self, mode: AckMode, unit: Unit) {
        if let AckMode::Attached = mode {
            self.attached_consumers_dropped
                .store(false, Ordering::Release);
        }
        if unit == Unit::SINGLE {
            self.remove_local_runtime_consumer(mode);
            return;
        }
        let consumers = self
            .unit_runtime_consumers
            .get(&unit)
            .verified("the installed consumer belongs to a declared partition");
        let count = match mode {
            AckMode::Attached => &consumers.attached,
            AckMode::Detached => &consumers.detached,
        };
        count
            .fetch_sub(1, Ordering::AcqRel)
            .checked_sub(1)
            .verified("an installed consumer is removed once");
    }

    pub(super) fn remove_local_runtime_consumer(&self, mode: AckMode) {
        if let AckMode::Attached = mode {
            self.attached_consumers_dropped
                .store(false, Ordering::Release);
        }
        let counter = match mode {
            AckMode::Attached => &self.attached_runtime_consumer_count,
            AckMode::Detached => &self.detached_runtime_consumer_count,
        };
        let previous = counter.fetch_sub(1, Ordering::AcqRel);
        debug_assert!(previous > 0, "relay runtime consumer count underflow");
    }

    /// Takes the hand-on permits of `unit`'s gate and of the relay's gate together. It holds
    /// neither while it waits, so a fence on one of them never waits for a fan-out that waits at
    /// the other.
    async fn acquire_owner_hand_on(&self, unit: Unit) -> OwnerHandOnPermits {
        let unit_gate = self.unit_dispatch_gate(unit).cloned();
        let relay_gate = self.fanout.dispatch_gate();
        loop {
            nervix_primitives::task::consume_budget().await;
            let unit_permit = match &unit_gate {
                Some(gate) => match RelayDispatchGate::try_acquire_hand_on_owned(gate) {
                    Some(permit) => Some(permit),
                    None => {
                        gate.wait_hand_on_open().await;
                        continue;
                    }
                },
                None => None,
            };
            if let Some(relay_permit) = RelayDispatchGate::try_acquire_hand_on_owned(&relay_gate) {
                return OwnerHandOnPermits {
                    _unit: unit_permit,
                    _relay: relay_permit,
                };
            }
            drop(unit_permit);
            relay_gate.wait_hand_on_open().await;
        }
    }

    /// Takes the hand-on permits of `unit`'s gate and of the relay's gate for an owner whose
    /// `orders` have it hand on in spite of a hold, once they do.
    ///
    /// The permits count like any other, so whoever holds these gates next waits for this fan-out.
    /// They are taken before the orders are read again: either that later fence counts them, or the
    /// orders read here are those given before it, which had the owner serve again.
    async fn acquire_ordered_hand_on(
        &self,
        unit: Unit,
        orders: &watch::Receiver<RelayOwnerOrder>,
    ) -> OwnerHandOnPermits {
        loop {
            nervix_primitives::task::consume_budget().await;
            RelayOwnerOrder::until_hand_on_under_a_hold(orders).await;
            let permits = OwnerHandOnPermits {
                _unit: self
                    .unit_dispatch_gate(unit)
                    .map(RelayDispatchGate::enter_ordered_hand_on),
                _relay: RelayDispatchGate::enter_ordered_hand_on(&self.fanout.dispatch_gate()),
            };
            if RelayOwnerOrder::hand_on_under_a_hold(orders) {
                return permits;
            }
        }
    }

    /// Waits until the relay's unplaced-consumer set changes, the domain begins stopping on this
    /// node, or the owner is told to end, while keeping the batch's acknowledgements alive so
    /// sources do not expire during backpressure.
    pub(super) async fn wait_unplaced_consumer_or_stop(
        &self,
        unplaced_changes: &mut watch::Receiver<UnplacedRuntimeConsumers>,
        orders: &watch::Receiver<RelayOwnerOrder>,
        domain_stopping: Option<&mut watch::Receiver<DomainStopping>>,
        batch: &RelayRecordBatch,
    ) -> UnplacedWaitOutcome {
        if matches!(&*orders.borrow(), RelayOwnerOrder::End) {
            return UnplacedWaitOutcome::OwnerStopped;
        }
        if domain_stopping
            .as_deref()
            .is_some_and(|stopping| *stopping.borrow() != DomainStopping::Nowhere)
        {
            return UnplacedWaitOutcome::DomainStopping;
        }
        let mut stop = orders.clone();
        self.remote_ack_timing
            .keep_alive_while_pending(batch, async {
                match domain_stopping {
                    Some(stopping) => {
                        nervix_primitives::select! {
                            biased;
                            stopped = stop.wait_for(|order| matches!(order, RelayOwnerOrder::End)) => match stopped {
                                Ok(_) | Err(_) => UnplacedWaitOutcome::OwnerStopped,
                            },
                            domain_stop = stopping.wait_for(|state| *state != DomainStopping::Nowhere) => {
                                match domain_stop {
                                    Ok(_) => UnplacedWaitOutcome::DomainStopping,
                                    Err(_) => UnplacedWaitOutcome::ConsumersChanged,
                                }
                            },
                            changed = unplaced_changes.changed() => {
                                if changed.is_err() {
                                    UnplacedWaitOutcome::OwnerStopped
                                } else {
                                    UnplacedWaitOutcome::ConsumersChanged
                                }
                            }
                        }
                    }
                    None => {
                        nervix_primitives::select! {
                            biased;
                            stopped = stop.wait_for(|order| matches!(order, RelayOwnerOrder::End)) => match stopped {
                                Ok(_) | Err(_) => UnplacedWaitOutcome::OwnerStopped,
                            },
                            changed = unplaced_changes.changed() => {
                                if changed.is_err() {
                                    UnplacedWaitOutcome::OwnerStopped
                                } else {
                                    UnplacedWaitOutcome::ConsumersChanged
                                }
                            }
                        }
                    }
                }
            })
            .await
    }

    /// Hands a batch the owner accepted on to the relay's consumers.
    ///
    /// A swap that changes the routes this reads holds hand-on back, and the batch waits for the
    /// swap to end and then goes on with the routes the swap published: an accepted batch is never
    /// refused because the relay is being changed. When an active, non-dropped consumer of `unit`
    /// currently has no assigned cluster node, the owner releases its hand-on permits and pauses
    /// via backpressure until placement is restored (or the consumer or relay is dropped), so
    /// schedule installation is never deadlocked and accepted records are never lost or falsely
    /// confirmed. An owner told to hand on what it holds, or to end, does so without waiting on a
    /// swap hold; if told to end while a consumer is unplaced, it refuses the batch with
    /// [`RelayRefusal::ConsumerUnplaced`].
    ///
    /// Hands `batch` on to every audience and waits until its remote consumers admitted all of it:
    /// the whole fan-out of one batch, which the owner's own loop splits at the remote delivery.
    #[cfg(test)]
    pub(super) async fn fanout_owner_batch(
        &self,
        domain: &DomainName,
        relay: &RelayName,
        unit: Unit,
        batch: &RelayRecordBatch,
        fault_injection: &ConfiguredFaultInjection,
        orders: &watch::Receiver<RelayOwnerOrder>,
    ) -> RelayDispatchResult {
        match self
            .fanout_owner_batch_with_stopping(
                OwnerFanoutTarget {
                    domain,
                    relay,
                    unit,
                },
                batch,
                fault_injection,
                orders,
                None,
            )
            .await
        {
            OwnerFanoutOutcome::Completed(result) => result,
            OwnerFanoutOutcome::HoldWhileStopping => {
                unreachable!("without a domain stopping watcher, fan-out never yields to hold")
            }
        }
    }

    #[cfg(test)]
    pub(super) async fn fanout_owner_batch_with_stopping(
        &self,
        target: OwnerFanoutTarget<'_>,
        batch: &RelayRecordBatch,
        fault_injection: &ConfiguredFaultInjection,
        orders: &watch::Receiver<RelayOwnerOrder>,
        domain_stopping: Option<&mut watch::Receiver<DomainStopping>>,
    ) -> OwnerFanoutOutcome {
        let tenure = crate::runtime::test_fixtures::staying_unit();
        let told = hand_on::ToldOwner {
            orders,
            tenure: &tenure,
        };
        let batch = hand_on::RowsToHandOn::Batch(batch.clone());
        let hand_on = self
            .hand_owner_batch_on_with_stopping(
                target,
                batch,
                fault_injection,
                told,
                domain_stopping,
            )
            .await;
        if matches!(hand_on.part, hand_on::PartHandOn::HoldWhileStopping(_)) {
            return OwnerFanoutOutcome::HoldWhileStopping;
        }
        OwnerFanoutOutcome::Completed(
            self.finish_owner_hand_on(
                target.domain,
                target.relay,
                target.unit,
                hand_on,
                fault_injection,
                told,
            )
            .await,
        )
    }

    /// Retains a routed batch before its transport admission is acknowledged. Creating this
    /// future counts the batch immediately; completing or dropping it hands the batch on.
    #[cfg(test)]
    pub(super) fn inject_remote_message<'a>(
        &'a self,
        unit: Unit,
        batch: &'a RelayRecordBatch,
    ) -> impl std::future::Future<Output = RelayDispatchResult> + 'a {
        let received = self.begin_received_admission(unit);
        async move {
            let _received = received;
            self.dispatch_routed_message(unit, batch).await
        }
    }

    /// Counts a batch another node handed to this relay here, before this node reports its
    /// admission. See [`RelayReceivedAdmission`].
    pub(super) fn begin_received_admission(&self, unit: Unit) -> RelayReceivedAdmission<'_> {
        RelayReceivedAdmission::new(self.transit_for_unit(unit))
    }
}

impl ConcreteRelayRuntime {
    pub(super) fn new(build: ConcreteRelayRuntimeBuild) -> Self {
        let ConcreteRelayRuntimeBuild {
            key,
            runtime,
            domain,
            relay,
            services,
            delivery_lifetime,
        } = build;
        let unit = services
            .partitioning
            .unit_of(&key)
            .map_err(|refusal| refusal.current_context().clone());
        let channels = match &unit {
            Ok(unit) => RelayProducerChannels::Bound(services.channels.bind_producer(&key, *unit)),
            Err(_) => RelayProducerChannels::Ended,
        };
        Self {
            runtime,
            domain,
            relay,
            services,
            key,
            unit,
            channels,
            delivery_lifetime,
        }
    }

    pub(super) fn rebind_key(&mut self, key: Option<BranchKey>) {
        let unit = self
            .services
            .partitioning
            .unit_of(&key)
            .map_err(|error| error.current_context().clone());
        if self.unit != unit {
            let channels = match &unit {
                Ok(unit) if !self.delivery_lifetime.is_cancelled() => {
                    RelayProducerChannels::Bound(self.services.channels.bind_producer(&key, *unit))
                }
                _ => RelayProducerChannels::Ended,
            };
            self.release_channels();
            self.channels = channels;
            self.unit = unit;
        }
        self.key = key;
    }

    pub(super) fn retire(&mut self) {
        self.delivery_lifetime.cancel();
        self.release_channels();
    }

    fn release_channels(&mut self) {
        if let RelayProducerChannels::Bound(channels) =
            std::mem::replace(&mut self.channels, RelayProducerChannels::Ended)
        {
            self.services
                .channels
                .release_producer(&self.key, &channels);
        }
    }

    #[cfg(test)]
    pub(super) fn retained_ingress(&self) -> Option<StdArc<RelayOutboundSlot>> {
        match &self.channels {
            RelayProducerChannels::Bound(channels) => Some(channels.ingress()),
            RelayProducerChannels::Ended => None,
        }
    }

    pub(super) async fn dispatch_boundary(
        &mut self,
        batch: &RelayRecordBatch,
    ) -> RelayDispatchResult {
        debug_assert_eq!(&self.key, &batch.key);
        let unit = match &self.unit {
            Ok(unit) => *unit,
            Err(refusal) => {
                let reason = refusal.to_string();
                for ack in batch.acks.iter() {
                    ack.no_ack(reason.clone());
                }
                let cause = Report::new(refusal.clone()).change_context(RelayRefusal::Partition);
                return Err(RelayRejection::new(batch.clone(), cause));
            }
        };
        if self.delivery_lifetime.is_cancelled() {
            return RelayRejection::refuse(batch, RelayRefusal::ProducerLifetimeEnded);
        }
        let RelayProducerChannels::Bound(channels) = &mut self.channels else {
            return RelayRejection::refuse(batch, RelayRefusal::ProducerLifetimeEnded);
        };
        // The receiver's relay branch may expire independently of this producer. Its explicit
        // invalidation is a cold rebind; ending this producer never permits such a rebind. A
        // branch whose route alone changed is still live: its delivery waits at the unit's
        // dispatch gate for the route that change installs.
        if !channels.is_live() {
            let successor = self.services.channels.bind_producer(&self.key, unit);
            self.services.channels.release_producer(&self.key, channels);
            *channels = successor;
            if !channels.is_live() {
                return RelayRejection::refuse(batch, RelayRefusal::ServiceLifetimeEnded);
            }
        }
        // As Runtime::ingest_stream_boundary_message does, the rows a route change moved away from
        // their former owner before it admitted them follow the unit to its new owner, and from
        // then on every row of the batch is reported alive here.
        let mut rerouted: Option<Box<RelayRecordBatch>> = None;
        loop {
            nervix_primitives::task::consume_budget().await;
            let (pending, reported): (&RelayRecordBatch, &[AckSet]) = match &rerouted {
                Some(rows) => (rows, &batch.acks),
                None => (batch, &[]),
            };
            let delivery = {
                let delivery = std::pin::pin!(async {
                    if self.runtime.owns_relay_unit(&self.services, unit) {
                        let enqueued = self
                            .delivery_lifetime
                            .run_until_cancelled(self.services.enqueue_owner_batch(pending, unit))
                            .await;
                        return match enqueued {
                            Some(result) => OwnerDelivery::from(result),
                            None => OwnerDelivery::Failed(RelayRejection::refused(
                                pending,
                                RelayRefusal::ProducerLifetimeEnded,
                            )),
                        };
                    }
                    self.services
                        .dispatch_to_owner_through(
                            &self.domain,
                            &self.relay,
                            unit,
                            pending,
                            channels,
                            Some(&self.delivery_lifetime),
                        )
                        .await
                });
                self.services
                    .remote_ack_timing
                    .keep_alive_while_pending(reported, delivery)
                    .await
            };
            match delivery {
                OwnerDelivery::Admitted => return Ok(()),
                OwnerDelivery::Failed(rejection) => return Err(rejection),
                OwnerDelivery::Rerouted(rows) => rerouted = Some(rows),
            }
        }
    }
}

impl RelayBoundaryBuilder {
    /// The `CAPACITY` of each unit owner's buffer, in batches.
    pub(super) fn owner_capacity(&self) -> usize {
        self.fanout.owner_capacity()
    }

    /// The input of a consumer unit that holds only keys its parametrizer's previous partition
    /// count placed there: an audience no producer dispatches to, counted by no delivery.
    pub(super) fn dormant_unit_fan_in(&self, mode: AckMode, unit: Unit) -> RelayRuntimeFanIn {
        let audiences = self.fanout.consumers().unit_audiences(unit);
        let audience = match mode {
            AckMode::Attached => &audiences.attached,
            AckMode::Detached => &audiences.detached,
        };
        RelayRuntimeFanIn::new(audience.new_receiver())
    }

    pub(super) fn runtime_consumer_fan_in_for_unit(
        &mut self,
        mode: AckMode,
        unit: Unit,
    ) -> RelayRuntimeFanIn {
        if unit == Unit::SINGLE {
            return self.runtime_consumer_fan_in_for_mode(mode);
        }
        let counts = self.unit_runtime_consumer_counts.entry(unit).or_default();
        let audiences = self.fanout.consumers().unit_audiences(unit);
        let (count, audience) = match mode {
            AckMode::Attached => (&mut counts.0, &audiences.attached),
            AckMode::Detached => (&mut counts.1, &audiences.detached),
        };
        *count = count
            .checked_add(1)
            .assured("registered consumers occupy memory");
        RelayRuntimeFanIn::new(audience.new_receiver())
    }
    pub(super) fn runtime_consumer_receiver_for_mode(
        &mut self,
        mode: AckMode,
    ) -> RelayRuntimeConsumerReceiver {
        match mode {
            AckMode::Attached => {
                self.attached_runtime_consumer_count += 1;
            }
            AckMode::Detached => {
                self.detached_runtime_consumer_count += 1;
            }
        }
        self.fanout.runtime_consumer_receiver_for_mode(mode)
    }

    pub(super) fn runtime_consumer_fan_in_for_mode(&mut self, mode: AckMode) -> RelayRuntimeFanIn {
        RelayRuntimeFanIn::new(self.runtime_consumer_receiver_for_mode(mode))
    }
}

impl Runtime {
    /// Whether this node owns `unit` of the relay `services` serve. A runtime attached to a cluster
    /// needs a scheduled owner; only a standalone runtime owns an unplaced unit.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "retained relay handles route each admitted record and keep channel ordering \
                      and fences"
        )
    )]
    pub(in crate::runtime) fn owns_relay_unit(
        &self,
        services: &RelayBoundaryServices,
        unit: Unit,
    ) -> bool {
        let dispatcher = self.inner.remote_dispatcher.load();
        services.is_owned_by(
            dispatcher.as_deref().map(RemoteDispatcher::local_node_id),
            unit,
        )
    }

    #[cfg(test)]
    pub(super) async fn fanout_relay_owner_batch(
        &self,
        domain: &DomainName,
        relay: &RelayName,
        unit: Unit,
        services: &RelayBoundaryServices,
        branches: &mut RelayOwnerBranchState,
        batch: RelayRecordBatch,
    ) -> RelayDispatchResult {
        let hand_on = self
            .hand_relay_owner_batch_on(domain, relay, unit, services, branches, batch)
            .await;
        match hand_on {
            RelayOwnerBatchHandOn::Done(result) => result,
            RelayOwnerBatchHandOn::Remote(remote) => remote.deliver(self, services).await,
            RelayOwnerBatchHandOn::HoldWhileStopping(_) => {
                unreachable!("without a domain stopping watcher, fan-out never yields to hold")
            }
        }
    }

    /// The part of `key`'s branch in this relay owner: the part it holds, or, on the branch's
    /// first batch, a new part for the incarnation the table of the unit's parametrizer partition
    /// on this node holds. Reading that table never waits for the network: a table that does not
    /// hold the key makes the batch one of a removed branch, and a table this node cannot read
    /// leaves the new part to learn its incarnation at the partition's next change.
    pub(super) fn follow_relay_owner_branch(
        &self,
        domain: &DomainName,
        relay: &RelayName,
        unit: Unit,
        branches: &mut RelayOwnerBranchState,
        key: &BranchKey,
    ) -> RelayOwnerBatchBranch {
        if let Some(part) = branches.instances.get(key) {
            return RelayOwnerBatchBranch::Held(part.recorders.clone());
        }
        let incarnation = match branches.parametrizer.as_ref() {
            Some(parametrizer) => {
                match self.branch_partition_view_for_unit(domain, parametrizer, unit) {
                    Ok(view) => match view.entry(key) {
                        Some(entry) => Some(entry.incarnation),
                        None => return RelayOwnerBatchBranch::Removed,
                    },
                    Err(_) => None,
                }
            }
            None => None,
        };
        let recorders = Arc::new(self.inner.metrics.resolve_relay_metric_recorders(
            domain,
            relay,
            unit,
            branches.physical_node_id.as_ref(),
            RELAY_BUFFER_DIRECTION_CONCRETE,
            Some(key.fingerprint()),
        ));
        branches.instances.insert(
            key.clone(),
            RelayOwnerBranch {
                incarnation,
                recorders: recorders.clone(),
            },
        );
        RelayOwnerBatchBranch::Held(recorders)
    }

    /// Whether `key`'s branch of a relay parametrized by `parametrizer` exists, as the
    /// parametrizer partition's table on this node holds it, draining or not. The partition alone
    /// decides which branches exist, so a relay's branch is present exactly while that table holds
    /// it, and a table this node cannot read holds none. An unparametrized relay's one instance
    /// exists for as long as the relay does.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            observer,
            reason = "DESCRIBE and materialized reads observe one key in the published branch \
                      table"
        )
    )]
    pub(super) fn relay_holds_branch(
        &self,
        domain: &DomainName,
        parametrizer: Option<&ParametrizerName>,
        key: &Option<BranchKey>,
    ) -> bool {
        match (parametrizer, key) {
            (Some(parametrizer), Some(key)) => matches!(
                self.followed_branch_incarnation(domain, parametrizer, key),
                Ok(Some(_))
            ),
            (None, None) => true,
            _ => false,
        }
    }

    /// Attaches a session subscriber to `relay`, provided this node executes the relay with the
    /// definition the subscriber describes its rows by. The receiver ends as soon as the relay is
    /// redefined or withdrawn, before any batch of another definition could reach it.
    pub(crate) async fn subscribe_stream(
        &self,
        domain: &DomainName,
        relay: &RelayName,
        expected: &RelaySubscriptionDefinition,
    ) -> error_stack::Result<RelaySubscriptionReceiver<RelayRecordBatch>, RuntimeError> {
        let Some(routing) = self.domain_routing(domain) else {
            return Err(Report::new(RuntimeError::relay_not_instantiated(
                domain, relay,
            )));
        };
        let routing = routing.load();
        let Some(services) = routing.relay_services.get(relay) else {
            return Err(Report::new(RuntimeError::relay_not_instantiated(
                domain, relay,
            )));
        };
        match services.fanout.subscriptions().attach(expected) {
            Ok(receiver) => Ok(receiver),
            Err(RelaySubscriptionRefusal::NotDeclared) => Err(Report::new(
                RuntimeError::relay_not_instantiated(domain, relay),
            )),
            Err(RelaySubscriptionRefusal::Redefined) => {
                Err(Report::new(RuntimeError::RelayRedefined {
                    domain: domain.clone(),
                    relay: relay.clone(),
                }))
            }
        }
    }

    /// Starts the owner task of `unit` of `relay` on this node: its buffer, its metric series, its
    /// fan-out and the parts of the branches it delivers. A partitioned relay has one such task for
    /// each partition this node owns, and each enforces `CAPACITY` on the batches of its own
    /// partition only. Which branches exist is the parametrizer partition's decision alone: the
    /// task follows the partition `parametrizer` names for `unit`, and decides no branch's
    /// lifetime itself.
    pub(in crate::runtime) fn spawn_relay_owner_task(
        &self,
        domain: &DomainName,
        relay: &RelayName,
        unit: Unit,
        services: Arc<RelayBoundaryServices>,
        parametrizer: Option<ParametrizerName>,
    ) -> error_stack::Result<RelayOwnerTask, ExecutionBuildError> {
        if !services.declares_unit(unit) {
            return Err(Report::new(ExecutionBuildError::RelayUnitNotScheduled {
                relay: relay.clone(),
                unit,
            }));
        }
        let (orders, mut followed) = watch::channel(RelayOwnerOrder::Serve);
        let (tenure, tenure_rx) = watch::channel(UnitTenure::Stays);
        let dispatcher = self.inner.remote_dispatcher.load();
        let physical_node_id = dispatcher
            .as_deref()
            .map(RemoteDispatcher::local_node_id)
            .cloned();
        let global_metrics = self.inner.metrics.resolve_relay_metrics(
            domain,
            relay,
            unit,
            physical_node_id.as_ref(),
            RELAY_BUFFER_DIRECTION_CONCRETE,
            None,
        );
        let (mut receiver, owner_buffer) =
            services.activate_owner_buffer(unit, global_metrics.clone());
        let runtime = self.clone();
        let domain = domain.clone();
        let relay = relay.clone();
        // The owner subscribes before it reads the table on any batch, so no removal published
        // after that read goes unseen.
        let mut partition_changes = parametrizer
            .as_ref()
            .and_then(|parametrizer| self.branch_partition_changes(&domain, parametrizer, unit));
        let followed_parametrizer = parametrizer.clone();
        let release = RelayOwnerRelease {
            runtime: runtime.clone(),
            domain: domain.clone(),
            relay: relay.clone(),
            unit,
            services: services.clone(),
            owner_buffer: owner_buffer.clone(),
            armed: true,
        };
        let mut domain_stopping = self
            .domain_clock_lifecycle(&domain)
            .ok()
            .map(|clock| clock.follow_stopping());
        let owned = RelayUnitRef::new(relay.clone(), unit);
        let task = nervix_primitives::task::spawn(async move {
            let mut release = release;
            let mut branches = RelayOwnerBranchState {
                instances: HashMap::default(),
                global_metrics,
                physical_node_id,
                parametrizer,
                orders: followed.clone(),
                tenure: tenure_rx,
            };
            let mut held_unplaced =
                VecDeque::<(RelayRecordBatch, RelayOwnerBatchCompletion)>::new();
            let target = OwnerFanoutTarget {
                domain: &domain,
                relay: &relay,
                unit,
            };
            // The order to hand on that this owner has yet to answer in full.
            let mut hand_on = None::<Arc<RelayOwnerHandOn>>;
            // The deliveries to remote consumers still on their way, each on a task of its own, so
            // the owner takes the next batch while earlier ones wait for their consumers. Each
            // holds its batch's delivery channels, so a branch keeps one delivery in order on each
            // channel. Dropping the set with the owner task ends them with it.
            let mut deliveries = JoinSet::new();
            // Following a change of the partition can retire a removed branch's channels, which a
            // delivery on its way must not find ended. The owner follows it once its deliveries
            // ended, as it did when it delivered one batch at a time, and takes no batch meanwhile.
            let mut partition_changed = false;
            loop {
                nervix_primitives::task::consume_budget().await;
                if partition_changed && deliveries.is_empty() {
                    branches.follow_partition(&runtime, &domain, unit, &services);
                    partition_changed = false;
                }
                // An owner told to hand on holds nothing once its buffer is empty, no batch waits
                // in its held-unplaced queue, and every delivery it began has reached its consumers.
                if let Some(order) = &hand_on
                    && owner_buffer.len() == 0
                    && held_unplaced.is_empty()
                    && deliveries.is_empty()
                {
                    order.emptied(&owned);
                    hand_on = None;
                }
                if !held_unplaced.is_empty() {
                    let mut held_context = HeldUnplacedContext {
                        runtime: &runtime,
                        target,
                        services: &services,
                        branches: &mut branches,
                        followed_parametrizer: followed_parametrizer.as_ref(),
                        partition_changes: &mut partition_changes,
                        partition_changed: &mut partition_changed,
                        followed: &mut followed,
                        hand_on: &mut hand_on,
                        deliveries: &mut deliveries,
                        receiver: &mut receiver,
                        domain_stopping: &mut domain_stopping,
                        held_unplaced: &mut held_unplaced,
                    };
                    if matches!(held_context.step().await, HeldUnplacedLoop::Stop) {
                        break;
                    }
                    continue;
                }
                nervix_primitives::select! {
                    biased;
                    changed = followed.changed() => {
                        if changed.is_err() {
                            break;
                        }
                        match &*followed.borrow_and_update() {
                            RelayOwnerOrder::Serve => hand_on = None,
                            RelayOwnerOrder::HandOn(order) => {
                                // The batch it was handing on when the order came has left it.
                                order.batch_left();
                                hand_on = Some(order.clone());
                            }
                            RelayOwnerOrder::End => break,
                        }
                    }
                    () = until_branch_partition_change(
                        &runtime,
                        &domain,
                        followed_parametrizer.as_ref(),
                        unit,
                        &mut partition_changes,
                    ), if !partition_changed => {
                        partition_changed = true;
                    }
                    Some(delivered) = deliveries.join_next() => {
                        delivered.discarded(
                            "a delivery's panic ends the process, and only the runtime's \
                             shutdown, which ends the owner with it, cancels a delivery",
                        );
                        // Every reader the relay hands that batch to has it now.
                        if let Some(order) = &hand_on {
                            order.batch_left();
                        }
                    }
                    batch = receiver.recv_held(), if !partition_changed => {
                        let Some(batch) = batch else {
                            break;
                        };
                        let completion = services.begin_owner_batch_completion(unit);
                        let handed = runtime
                            .hand_relay_owner_batch_on_with_stopping(
                                target,
                                &services,
                                &mut branches,
                                batch,
                                domain_stopping.as_mut(),
                            )
                            .await;
                        match handed {
                            RelayOwnerBatchHandOn::Done(result) => {
                                result.discarded(
                                    "the batch is acknowledged inside the fanout, and the owner \
                                     task has no second consumer for a rejected copy",
                                );
                                drop(completion);
                                if let Some(order) = &hand_on {
                                    order.batch_left();
                                }
                            }
                            RelayOwnerBatchHandOn::Remote(remote) => {
                                deliveries.spawn(RelayOwnerDelivery::run(
                                    remote,
                                    runtime.clone(),
                                    services.clone(),
                                    completion,
                                ));
                            }
                            RelayOwnerBatchHandOn::HoldWhileStopping(held) => {
                                held_unplaced.push_back((held, completion));
                            }
                        }
                    }
                }
            }

            #[cfg(feature = "testing")]
            runtime
                .inner
                .fault_injection
                .delay_relay_owner_end_if_armed(&domain, &relay)
                .await;
            #[cfg(feature = "testing")]
            runtime
                .inner
                .fault_injection
                .delay_relay_owner_end_if_armed(&domain, &relay)
                .await;
            release_held_unplaced_batches(&services, &mut held_unplaced, &hand_on);
            loop {
                nervix_primitives::task::consume_budget().await;
                let batch = match receiver.receiver.try_recv() {
                    RelayTryRecv::Batch(batch) => batch,
                    RelayTryRecv::Empty | RelayTryRecv::Closed => {
                        break;
                    }
                };
                let completion = services.begin_owner_batch_completion(unit);
                match runtime
                    .hand_relay_owner_batch_on(
                        &domain,
                        &relay,
                        unit,
                        &services,
                        &mut branches,
                        batch,
                    )
                    .await
                {
                    RelayOwnerBatchHandOn::Done(result) => {
                        result.discarded(
                            "the batch is acknowledged inside the fanout, and the owner task has \
                             no second consumer for a rejected copy",
                        );
                        drop(completion);
                        if let Some(order) = &hand_on {
                            order.batch_left();
                        }
                    }
                    RelayOwnerBatchHandOn::Remote(remote) => {
                        deliveries.spawn(RelayOwnerDelivery::run(
                            remote,
                            runtime.clone(),
                            services.clone(),
                            completion,
                        ));
                    }
                    RelayOwnerBatchHandOn::HoldWhileStopping(_) => {
                        unreachable!(
                            "teardown hand-on passes no stopping watcher and never yields to hold"
                        )
                    }
                }
            }
            // The buffer and the unit's metrics end only once every delivery still on its way has
            // reached its consumers.
            while let Some(delivered) = deliveries.join_next().await {
                nervix_primitives::task::consume_budget().await;
                delivered.discarded(
                    "a delivery's panic ends the process, and only the runtime's shutdown, which \
                     ends the owner with it, cancels a delivery",
                );
                if let Some(order) = &hand_on {
                    order.batch_left();
                }
            }
            if let Some(order) = hand_on {
                order.emptied(&owned);
            }
            services.observe_owner_buffer_length(unit, &branches.global_metrics);
            services.deactivate_owner_buffer(unit, &owner_buffer);
            // The parts' metric series end before the unit's metrics are removed.
            drop(branches);
            runtime
                .inner
                .metrics
                .remove_relay_unit(&domain, &relay, unit);
            release.armed = false;
        });
        Ok(RelayOwnerTask {
            orders,
            tenure,
            task,
        })
    }
}

#[derive(Clone, Copy)]
pub(super) struct OwnerFanoutTarget<'a> {
    domain: &'a DomainName,
    relay: &'a RelayName,
    unit: Unit,
}

#[cfg(test)]
impl<'a> OwnerFanoutTarget<'a> {
    pub(super) const fn new(domain: &'a DomainName, relay: &'a RelayName, unit: Unit) -> Self {
        Self {
            domain,
            relay,
            unit,
        }
    }
}

#[cfg(test)]
pub(super) enum OwnerFanoutOutcome {
    Completed(RelayDispatchResult),
    /// An active consumer of the unit is unplaced while the domain is stopping on this node, so
    /// the owner task holds the batch (and drains remaining in-flight batches behind its buffer)
    /// so upstream routes rest and teardown can cut them cleanly.
    HoldWhileStopping,
}

pub(super) enum UnplacedWaitOutcome {
    ConsumersChanged,
    OwnerStopped,
    DomainStopping,
}

enum HeldUnplacedLoop {
    Continue,
    Stop,
}

enum HeldUnplacedWait {
    Continue,
    Stop,
    Admit(RelayRecordBatch),
}

struct HeldUnplacedAcks<'a>(&'a VecDeque<(RelayRecordBatch, RelayOwnerBatchCompletion)>);

impl AcknowledgementKeepalive for HeldUnplacedAcks<'_> {
    fn keep_alive(&self) {
        for (batch, _) in self.0 {
            batch.keep_alive();
        }
    }

    fn needs_keepalive(&self) -> bool {
        self.0.iter().any(|(batch, _)| batch.needs_keepalive())
    }
}

fn release_held_unplaced_batches(
    services: &RelayBoundaryServices,
    held: &mut VecDeque<(RelayRecordBatch, RelayOwnerBatchCompletion)>,
    hand_on: &Option<Arc<RelayOwnerHandOn>>,
) {
    while let Some((batch, _completion)) = held.pop_front() {
        if services.is_dropped() {
            batch.ack_success();
        } else {
            RelayRejection::refuse(&batch, RelayRefusal::ConsumerUnplaced).discarded(
                "the batch is acknowledged here, and the owner task has no second consumer for a \
                 rejected copy",
            );
            batch.ack_success();
        }
        if let Some(order) = hand_on {
            order.batch_left();
        }
    }
}

async fn wait_domain_stopping_change(
    domain_stopping: Option<&mut watch::Receiver<DomainStopping>>,
) {
    match domain_stopping {
        Some(stopping) => {
            stopping.changed().await.means_peer_left(
                "the domain clock lifecycle ended while the relay owner held unplaced batches",
            );
        }
        None => std::future::pending::<()>().await,
    }
}

struct HeldUnplacedContext<'a> {
    runtime: &'a Runtime,
    target: OwnerFanoutTarget<'a>,
    services: &'a Arc<RelayBoundaryServices>,
    branches: &'a mut RelayOwnerBranchState,
    followed_parametrizer: Option<&'a ParametrizerName>,
    partition_changes: &'a mut Option<watch::Receiver<u64>>,
    partition_changed: &'a mut bool,
    followed: &'a mut watch::Receiver<RelayOwnerOrder>,
    hand_on: &'a mut Option<Arc<RelayOwnerHandOn>>,
    deliveries: &'a mut JoinSet<()>,
    receiver: &'a mut RelayRuntimeFanIn,
    domain_stopping: &'a mut Option<watch::Receiver<DomainStopping>>,
    held_unplaced: &'a mut VecDeque<(RelayRecordBatch, RelayOwnerBatchCompletion)>,
}

impl HeldUnplacedContext<'_> {
    async fn step(&mut self) -> HeldUnplacedLoop {
        let Self {
            runtime,
            target,
            services,
            branches,
            followed_parametrizer,
            partition_changes,
            partition_changed,
            followed,
            hand_on,
            deliveries,
            receiver,
            domain_stopping,
            held_unplaced,
        } = self;
        let OwnerFanoutTarget { domain, unit, .. } = *target;
        if services.is_dropped() {
            release_held_unplaced_batches(services, held_unplaced, hand_on);
            return HeldUnplacedLoop::Continue;
        }
        if !services.fanout.has_unplaced_consumer(unit) {
            if let Some((batch, completion)) = held_unplaced.pop_front() {
                match runtime
                    .hand_relay_owner_batch_on_with_stopping(
                        *target,
                        services,
                        branches,
                        batch,
                        domain_stopping.as_mut(),
                    )
                    .await
                {
                    RelayOwnerBatchHandOn::Done(result) => {
                        result.discarded(
                            "the batch is acknowledged inside the fanout, and the owner task has \
                             no second consumer for a rejected copy",
                        );
                        drop(completion);
                        if let Some(order) = hand_on.as_ref() {
                            order.batch_left();
                        }
                    }
                    RelayOwnerBatchHandOn::Remote(remote) => {
                        deliveries.spawn(RelayOwnerDelivery::run(
                            remote,
                            (*runtime).clone(),
                            (*services).clone(),
                            completion,
                        ));
                    }
                    RelayOwnerBatchHandOn::HoldWhileStopping(held) => {
                        held_unplaced.push_front((held, completion));
                    }
                }
            }
            return HeldUnplacedLoop::Continue;
        }
        let mut unplaced_changes = services.fanout.subscribe_unplaced_consumers();
        unplaced_changes.mark_unchanged();
        if services.is_dropped() || !services.fanout.has_unplaced_consumer(unit) {
            return HeldUnplacedLoop::Continue;
        }
        if matches!(&*followed.borrow(), RelayOwnerOrder::End) {
            return HeldUnplacedLoop::Stop;
        }
        let is_stopping = domain_stopping
            .as_ref()
            .is_some_and(|stopping| *stopping.borrow() != DomainStopping::Nowhere);
        let step = services
            .remote_ack_timing
            .keep_alive_while_pending(&HeldUnplacedAcks(held_unplaced), async {
                nervix_primitives::select! {
                    biased;
                    changed = followed.changed() => {
                        if changed.is_err() {
                            return HeldUnplacedWait::Stop;
                        }
                        match &*followed.borrow_and_update() {
                            RelayOwnerOrder::Serve => {
                                **hand_on = None;
                                HeldUnplacedWait::Continue
                            }
                            RelayOwnerOrder::HandOn(order) => {
                                order.batch_left();
                                **hand_on = Some(order.clone());
                                HeldUnplacedWait::Continue
                            }
                            RelayOwnerOrder::End => HeldUnplacedWait::Stop,
                        }
                    }
                    changed = unplaced_changes.changed() => {
                        if changed.is_err() {
                            HeldUnplacedWait::Stop
                        } else {
                            HeldUnplacedWait::Continue
                        }
                    }
                    () = until_branch_partition_change(
                        runtime,
                        domain,
                        *followed_parametrizer,
                        unit,
                        partition_changes,
                    ), if !**partition_changed => {
                        **partition_changed = true;
                        HeldUnplacedWait::Continue
                    }
                    Some(delivered) = deliveries.join_next() => {
                        delivered.discarded(
                            "a delivery's panic ends the process, and only the runtime's \
                             shutdown, which ends the owner with it, cancels a delivery",
                        );
                        if let Some(order) = hand_on.as_ref() {
                            order.batch_left();
                        }
                        HeldUnplacedWait::Continue
                    }
                    batch = receiver.recv_held(), if is_stopping && !**partition_changed => match batch {
                        Some(batch) => HeldUnplacedWait::Admit(batch),
                        None => HeldUnplacedWait::Stop,
                    },
                    () = wait_domain_stopping_change(domain_stopping.as_mut()) => {
                        HeldUnplacedWait::Continue
                    }
                }
            })
            .await;
        match step {
            HeldUnplacedWait::Admit(batch) => {
                let completion = services.begin_owner_batch_completion(unit);
                services.observe_owner_buffer_length(unit, &branches.global_metrics);
                held_unplaced.push_back((batch, completion));
                HeldUnplacedLoop::Continue
            }
            HeldUnplacedWait::Continue => HeldUnplacedLoop::Continue,
            HeldUnplacedWait::Stop => HeldUnplacedLoop::Stop,
        }
    }
}

/// Waits for the parametrizer partition of `unit` to publish a removal or a drain, or to replace
/// this node's view of its table. A schedule change can replace the partition's service while the
/// relay unit's task keeps running; the task then follows the service that replaced it, and acts
/// on the replacement as on a change. An unparametrized relay follows nothing.
pub(super) async fn until_branch_partition_change(
    runtime: &Runtime,
    domain: &DomainName,
    parametrizer: Option<&ParametrizerName>,
    unit: Unit,
    changes: &mut Option<watch::Receiver<u64>>,
) {
    let Some(receiver) = changes.as_mut() else {
        std::future::pending::<()>().await;
        return;
    };
    if receiver.changed().await.is_ok() {
        return;
    }
    *changes = parametrizer
        .and_then(|parametrizer| runtime.branch_partition_changes(domain, parametrizer, unit));
    if changes.is_none() {
        std::future::pending::<()>().await;
    }
}

/// What a relay owner task releases if it ends before the end of its loop, as an enforced stop
/// ends it, at once and wherever it is: the owner buffer it activated and its unit's metrics. A
/// task that reaches the end of its loop releases them there, in order, and disarms this.
struct RelayOwnerRelease {
    runtime: Runtime,
    domain: DomainName,
    relay: RelayName,
    unit: Unit,
    services: Arc<RelayBoundaryServices>,
    owner_buffer: StdArc<RelayOwnerBuffer>,
    armed: bool,
}

impl Drop for RelayOwnerRelease {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        self.services
            .deactivate_owner_buffer(self.unit, &self.owner_buffer);
        self.runtime
            .inner
            .metrics
            .remove_relay_unit(&self.domain, &self.relay, self.unit);
    }
}

/// The ordered channel shared by senders and the optional lifetime of this particular sender.
#[derive(Clone, Copy)]
pub(super) struct RelayDeliveryChannel<'a> {
    pub(super) slot: &'a RelayOutboundSlot,
    producer_lifetime: Option<&'a CancellationToken>,
}

impl<'a> RelayDeliveryChannel<'a> {
    pub(super) fn new(
        slot: &'a RelayOutboundSlot,
        producer_lifetime: Option<&'a CancellationToken>,
    ) -> Self {
        Self {
            slot,
            producer_lifetime,
        }
    }

    pub(super) fn producer_ended(self) -> bool {
        self.producer_lifetime
            .is_some_and(|token| token.is_cancelled())
    }

    pub(super) fn has_producer(self) -> bool {
        self.producer_lifetime.is_some()
    }

    fn cancellation_refusal(self) -> RelayRefusal {
        if self.producer_ended() {
            RelayRefusal::ProducerLifetimeEnded
        } else {
            RelayRefusal::ChannelRetired
        }
    }

    pub(super) async fn while_producer_lives<T>(
        self,
        work: impl std::future::Future<Output = T>,
    ) -> Option<T> {
        match self.producer_lifetime {
            Some(lifetime) => lifetime.run_until_cancelled(work).await,
            None => Some(work.await),
        }
    }

    pub(super) async fn cancelled(self) {
        if let Some(lifetime) = self.producer_lifetime {
            nervix_primitives::select! {
                () = lifetime.cancelled() => {},
                () = self.slot.cancellation().cancelled() => {},
            }
        } else {
            self.slot.cancellation().cancelled().await;
        }
    }
}

impl Drop for ConcreteRelayRuntime {
    fn drop(&mut self) {
        self.release_channels();
    }
}

#[cfg(test)]
#[path = "relay_boundary_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "relay_boundary_hand_on_tests.rs"]
mod hand_on_tests;
#[cfg(test)]
#[path = "relay_boundary_keepalive_tests.rs"]
mod keepalive_tests;

#[cfg(test)]
#[path = "relay_task_stop_tests.rs"]
mod task_stop_tests;

#[cfg(all(test, feature = "testing"))]
#[path = "relay_boundary_parts_tests.rs"]
mod parts_tests;

#[cfg(all(test, feature = "testing"))]
#[path = "relay_boundary_shared_memory_tests.rs"]
mod shared_memory_tests;

#[cfg(all(test, feature = "testing"))]
#[path = "relay_boundary_reroute_tests.rs"]
mod reroute_tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "relay_branch_following_shuttle_tests.rs"]
mod branch_following_shuttle_tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "relay_boundary_hold_shuttle_tests.rs"]
mod hold_shuttle_tests;
