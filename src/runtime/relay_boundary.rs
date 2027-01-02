//! A relay on this node: what its units and branches share, what the installed graph gives it, and
//! how a producer holds on to its branch's part.
//!
//! Layer: data plane.
//!
//! - **Owns.** A relay's gates, capacity, counts and registrations on this node, the units it is
//!   divided into, what one version of the graph installs for it, a producer's hold on the part of
//!   its branch, and the ordered delivery channel to another node.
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

use error_stack::ResultExt as _;
use nervix_primitives::{sync::blocking, time::uuid_v7};

use super::{
    relay_binding::BranchesOwner,
    relay_branch_readers::{ReaderBranches, RelayBranchReaders},
    relay_held_messages::RelayHeldMessages,
    relay_part::{PartUse, RelayEnd, RelayPart},
    relay_readers::{KeptReaders, ReaderEnd, RelayRuntimeFanIn, UnreadBatch},
    relay_sending::{Departure, Sending},
    relay_unit::{
        LocalReaders, OwnedUnitMetrics, ReaderIntake, RelayGates, RelayHold, RelayUnit, RouteChange,
    },
    *,
};
use crate::runtime_drain_count::DrainCount;

#[path = "relay_sizing_position.rs"]
mod sizing_position;
pub(super) use sizing_position::UnusedRelayPosition;

pub(in crate::runtime) fn payload_branch(batch: &RelayRecordBatch) -> Option<RelayPayloadBranch> {
    Some(RelayPayloadBranch {
        incarnation: batch.acks.branch()?.incarnation(),
        origin: match batch.acks.origin() {
            WorkOrigin::Accepted => RelayRowsOrigin::Accepted,
            WorkOrigin::Generated => RelayRowsOrigin::Generated,
        },
    })
}

impl From<RelayRowsOrigin> for WorkOrigin {
    fn from(origin: RelayRowsOrigin) -> Self {
        match origin {
            RelayRowsOrigin::Accepted => Self::Accepted,
            RelayRowsOrigin::Generated => Self::Generated,
        }
    }
}
#[path = "relay_owner_routes.rs"]
mod owner_routes;
pub(super) use owner_routes::RelayOwnerRoutes;

#[path = "relay_boundary_remote_consumers.rs"]
mod remote_consumers;
pub(super) use remote_consumers::{ReadUnits, RemoteRuntimeConsumers};

#[path = "relay_boundary_delivery_channel.rs"]
mod delivery_channel;
pub(in crate::runtime) use delivery_channel::RelayDeliveryChannel;

#[path = "relay_boundary_owner_delivery.rs"]
mod owner_delivery;
pub(super) use owner_delivery::{OwnerDelivery, StandstillEnd};

#[path = "relay_boundary_swap_handoff.rs"]
mod swap_handoff;
pub(in crate::runtime) use swap_handoff::{
    DeferredLocalAdmission, DeferredOwnerDeliveries, PlannedHoldRelease, SwapHandoffGuard,
};

#[cfg(all(test, feature = "shuttle"))]
#[path = "relay_boundary_shuttle_tests.rs"]
mod shuttle_tests;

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
    pub(super) gate: StdArc<Mutex<()>>,
    sequence: nervix_primitives::sync::blocking::Mutex<RelayOutboundSequence>,
    cancellation: CancellationToken,
    /// Cancelled when a forced swap withdraws this ingress or routed consumer slot's route from
    /// the receiver it names.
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
        Self::with_cancellation(CancellationToken::new())
    }

    #[cfg(test)]
    pub(super) fn with_cancellation(cancellation: CancellationToken) -> Self {
        Self::with_route_withdrawal(cancellation, CancellationToken::new())
    }

    /// A slot that learns through `withdrawn` that failover replaced the receiver it delivers to.
    #[cfg(test)]
    pub(super) fn withdrawn_by(withdrawn: CancellationToken) -> Self {
        Self::with_route_withdrawal(CancellationToken::new(), withdrawn)
    }

    /// A slot whose route ends with `cancellation`. A forced swap signals `withdrawn` if it also
    /// replaces the receiver that route names.
    pub(super) fn with_route_withdrawal(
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

    /// The turn on this channel, if no delivery has it now.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "an admitted delivery tries its retained channel once before it waits for it",
            key = "delivery channel lifetime",
            bound = "one attempt that never waits; the guard it gives is the channel's one gate \
                     holder"
        )
    )]
    pub(super) fn try_lock_for_delivery(
        &self,
    ) -> Option<nervix_primitives::sync::MutexGuard<'_, ()>> {
        self.gate.try_lock().ok()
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

impl BranchRelayDispatchGate {
    /// Whether this gate holds back the batches of the branch `branch` names, or of no branch.
    pub(super) fn holds(&self, branch: Option<BranchKeyFingerprint>) -> bool {
        self.scope.contains(branch.as_ref())
    }

    pub(super) fn gate(&self) -> &Arc<RelayDispatchGate> {
        &self.gate
    }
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

pub(super) type RelayBoundaryFanoutMap = DashMap<DomainNodeRef, RelayBoundaryFanout, RandomState>;

/// Held memory that no node shows, for a relay a test builds on its own.
#[cfg(test)]
pub(super) fn test_held_memory() -> nervix_execution::HeldMemory {
    nervix_execution::HeldMemory::new()
}

/// What every unit and every branch's part of one relay shares on this node, whatever version of
/// the graph runs.
#[derive(Debug)]
pub(in crate::runtime) struct RelayShared {
    gates: RelayGates,
    /// Branch-scoped fences published under a short whole-relay fence. A sender reads one immutable
    /// set and takes permits only from the entries selecting its branch.
    branch_dispatch_gates: Arc<BranchRelayDispatchGates>,
    /// How many batches the part of each branch has a place for.
    capacity: AtomicUsize,
    transit: Arc<RelayTransit>,
    /// What the relay's runtime readers on this node have not taken, over all their inboxes.
    unread: Arc<DrainCount>,
    /// Batches parked in parts because an active consumer of their unit has no assigned node.
    held_unplaced: AtomicUsize,
    held_messages: Arc<RelayHeldMessages>,
    subscriptions: RelaySubscriptions,
    /// The runtime readers that read the relay whole. The one unit of a relay that is not divided
    /// is the whole relay, so every reader of such a relay is here.
    readers: LocalReaders,
    /// The runs that hand the relay's batches to other nodes.
    forwards: TaskTracker,
    /// Set once a drop removed the relay, so that whatever still reaches it counts as done.
    dropped: AtomicBool,
}

impl RelayShared {
    fn new(capacity: NonZeroUsize, held: &nervix_execution::HeldMemory) -> Arc<Self> {
        Arc::new(Self {
            gates: RelayGates::new(),
            branch_dispatch_gates: Arc::new(BranchRelayDispatchGates {
                entries: ArcSwap::from_pointee(Vec::new()),
                next_id: AtomicU64::new(0),
            }),
            capacity: AtomicUsize::new(capacity.get()),
            transit: Arc::new(RelayTransit::default()),
            unread: Arc::new(DrainCount::default()),
            held_unplaced: AtomicUsize::new(0),
            held_messages: Arc::new(RelayHeldMessages::new(held)),
            subscriptions: RelaySubscriptions::new(),
            readers: LocalReaders::default(),
            forwards: TaskTracker::new(),
            dropped: AtomicBool::new(false),
        })
    }

    pub(super) fn gates(&self) -> &RelayGates {
        &self.gates
    }

    /// The gates of single branches that are closed now.
    pub(super) fn branch_gates(&self) -> StdArc<Vec<BranchRelayDispatchGate>> {
        self.branch_dispatch_gates.entries.load_full()
    }

    /// The relay's `CAPACITY`: how many batches the part of each branch has a place for.
    pub(super) fn capacity(&self) -> NonZeroUsize {
        NonZeroUsize::new(self.capacity.load(Ordering::SeqCst))
            .assured("only non-zero capacities are ever stored")
    }

    pub(super) fn transit(&self) -> &Arc<RelayTransit> {
        &self.transit
    }

    /// The batches the relay's runtime readers on this node have not taken. A reader's own
    /// backlog moves with it.
    pub(super) fn unread(&self) -> &Arc<DrainCount> {
        &self.unread
    }

    pub(super) fn held_messages(&self) -> &Arc<RelayHeldMessages> {
        &self.held_messages
    }

    pub(super) fn subscriptions(&self) -> &RelaySubscriptions {
        &self.subscriptions
    }

    pub(super) fn readers(&self) -> &LocalReaders {
        &self.readers
    }

    pub(super) fn forwards(&self) -> &TaskTracker {
        &self.forwards
    }

    /// The batches the relay holds on this node for a drain: those on their way through it, and
    /// those its runtime readers have not taken. A batch counts as unread before it stops counting
    /// as on its way, so they are read in that order. What a session has not taken never counts.
    pub(super) fn outstanding_len(&self) -> usize {
        self.transit
            .held()
            .checked_add(self.unread.load(Ordering::Acquire))
            .assured("both counts total batches this node already holds in memory")
    }

    pub(super) fn add_held_unplaced(&self, count: usize) {
        if count > 0 {
            self.held_unplaced.fetch_add(count, Ordering::AcqRel);
        }
    }

    pub(super) fn remove_held_unplaced(&self, count: usize) {
        if count > 0 {
            self.held_unplaced.fetch_sub(count, Ordering::AcqRel);
        }
    }

    pub(super) fn held_unplaced_len(&self) -> usize {
        self.held_unplaced.load(Ordering::Acquire)
    }

    /// Splits this relay's outstanding batches for a domain stop or local save into `(in_motion,
    /// held)`: batches parked behind an unplaced consumer cannot move on during a stop and count as
    /// held so the stop finishes cleanly rather than hanging, while batches of placed units stay in
    /// motion and drain normally.
    pub(super) fn outstanding_work_for_stop(&self) -> (usize, usize) {
        (self.outstanding_len(), self.held_unplaced_len())
    }

    /// Records that a drop removed the relay. The drop says so before it goes over the parts of the
    /// relay's branches, so a part it does not find there is made by a sender that reads this.
    fn mark_dropped(&self) {
        self.dropped.store(true, Ordering::SeqCst);
    }

    pub(super) fn is_dropped(&self) -> bool {
        self.dropped.load(Ordering::SeqCst)
    }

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
            self.gates.entries().clone(),
            deadline,
            reason.to_string(),
        );
        if !publication_fence.wait_quiescent().await {
            return None;
        }
        let id = self
            .branch_dispatch_gates
            .next_id
            .try_update(Ordering::AcqRel, Ordering::Acquire, |current| {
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

    #[cfg(all(test, feature = "shuttle"))]
    pub(super) fn dispatch_is_fenced(&self) -> bool {
        self.gates.entries().is_engaged()
    }
}

/// One relay on this node, kept across swaps, moves and rebuilds: its gates stay closed for whoever
/// holds them, its session subscribers stay attached, and what its parts hold waits for the
/// readers the next version of the graph brings.
#[derive(Debug, Clone)]
pub(super) struct RelayBoundaryFanout(Arc<NodeRelay>);

#[derive(Debug)]
struct NodeRelay {
    shared: Arc<RelayShared>,
    units: RelayUnits,
}

#[derive(Debug)]
enum RelayUnits {
    /// An unparametrized relay is one unit with one part, which belongs to no branch.
    Unparametrized {
        unit: Arc<RelayUnit>,
        /// Replaced when an execution stops, so that the next one starts with a part that takes
        /// batches.
        part: ArcSwap<RelayPart>,
    },
    /// A parametrized relay has a part in every branch, and is divided as its parametrizer is.
    Parametrized {
        branches: BranchesOwner,
        /// Every unit a schedule named so far. A partition count change adds units, and those it
        /// leaves behind keep what they hold.
        units: blocking::Mutex<BTreeMap<Unit, Arc<RelayUnit>>>,
    },
}

impl RelayBoundaryFanout {
    /// An unparametrized relay whose part has `capacity` places, its content counting in `held`,
    /// the node's held memory.
    pub(super) fn unparametrized(
        capacity: NonZeroUsize,
        held: &nervix_execution::HeldMemory,
    ) -> Self {
        let shared = RelayShared::new(capacity, held);
        let unit = RelayUnit::new(shared.clone(), Unit::SINGLE, None);
        let part = ArcSwap::from_pointee(RelayPart::of_relay(unit.clone()));
        Self(Arc::new(NodeRelay {
            shared,
            units: RelayUnits::Unparametrized { unit, part },
        }))
    }

    /// A relay with a part of `capacity` places in every branch of `branches`, its content counting
    /// in `held`, the node's held memory.
    pub(super) fn parametrized(
        capacity: NonZeroUsize,
        held: &nervix_execution::HeldMemory,
        branches: BranchesOwner,
    ) -> Self {
        Self(Arc::new(NodeRelay {
            shared: RelayShared::new(capacity, held),
            units: RelayUnits::Parametrized {
                branches,
                units: Default::default(),
            },
        }))
    }

    /// The parametrizer whose branches have parts of this relay, or `None` for an unparametrized
    /// relay.
    pub(super) fn parametrizer(&self) -> Option<&ParametrizerName> {
        match &self.0.units {
            RelayUnits::Unparametrized { .. } => None,
            RelayUnits::Parametrized { branches, .. } => Some(branches.parametrizer()),
        }
    }

    pub(super) fn shared(&self) -> &Arc<RelayShared> {
        &self.0.shared
    }

    /// The unit `unit` of the relay. Whoever installs or observes a unit first makes it.
    pub(super) fn unit(&self, unit: Unit) -> Arc<RelayUnit> {
        match &self.0.units {
            RelayUnits::Unparametrized { unit, .. } => unit.clone(),
            RelayUnits::Parametrized { branches, units } => units
                .lock()
                .entry(unit)
                .or_insert_with(|| {
                    RelayUnit::new(
                        self.0.shared.clone(),
                        unit,
                        Some(branches.branches_of(unit)),
                    )
                })
                .clone(),
        }
    }

    /// Every unit the relay has had on this node.
    pub(super) fn units(&self) -> Vec<Arc<RelayUnit>> {
        match &self.0.units {
            RelayUnits::Unparametrized { unit, .. } => vec![unit.clone()],
            RelayUnits::Parametrized { units, .. } => units.lock().values().cloned().collect(),
        }
    }

    /// Goes over the parts of `unit` on this node.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "a graph change goes over the parts of one relay unit")
    )]
    pub(super) fn visit_parts(&self, unit: &Arc<RelayUnit>, mut visit: impl FnMut(&RelayPart)) {
        match &self.0.units {
            RelayUnits::Unparametrized { part, .. } => visit(part.load().as_ref()),
            RelayUnits::Parametrized { .. } => {
                if let Some(branches) = unit.branches() {
                    branches.visit_parts(unit, visit);
                }
            }
        }
    }

    /// Uses the part of `unit` that takes the batches of `key`, in the lifetime `incarnation` of its
    /// branch. Without one, it is the lifetime this node knows of.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "a delivery from another node binds to its branch's part once"
        )
    )]
    pub(super) fn bind_part(
        &self,
        unit: &Arc<RelayUnit>,
        key: &Option<BranchKey>,
        incarnation: Option<u64>,
    ) -> error_stack::Result<PartUse, RelayRefusal> {
        let branches = match &self.0.units {
            RelayUnits::Unparametrized { part, .. } => {
                return Ok(part.load().begin_use().assured(
                    "the part of an unparametrized relay belongs to no branch, so it never leaves \
                     one",
                ));
            }
            RelayUnits::Parametrized { .. } => unit
                .branches()
                .ok_or_else(|| Report::new(RelayRefusal::Branch))?,
        };
        let Some(key) = key else {
            return Err(Report::new(RelayRefusal::Branch));
        };
        branches.bind(unit, key, incarnation)
    }

    /// Applies `capacity` in place, to every part there is and every one made from now on. A part
    /// that holds more batches than that keeps them, and takes the next one once it has room.
    pub(super) fn set_capacity(&self, capacity: NonZeroUsize) {
        self.0
            .shared
            .capacity
            .store(capacity.get(), Ordering::SeqCst);
        for unit in self.units() {
            self.visit_parts(&unit, RelayPart::adopt_capacity);
        }
    }

    pub(super) fn transit(&self) -> &Arc<RelayTransit> {
        self.0.shared.transit()
    }

    /// What the partitions `units` names have in transit on this node, or the whole relay without a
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
        let mut transits = Vec::with_capacity(units.len());
        for unit in units {
            transits.push(self.unit(*unit).transit().clone());
        }
        transits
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
        for unit in self.units() {
            if unit.unit() != Unit::SINGLE {
                transits.push(unit.transit().clone());
            }
        }
        transits
    }

    /// The batches the partitions `units` names hold on this node: those on their way through them,
    /// and those the readers registered for them have not taken.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            observer,
            reason = "a selected-unit drain observes retained transit and dedicated consumer \
                      queues"
        )
    )]
    pub(super) fn unit_outstanding_work_len(&self, units: &BTreeSet<Unit>) -> usize {
        let mut outstanding = 0_usize;
        for unit in units {
            outstanding = outstanding
                .checked_add(self.unit(*unit).outstanding_len())
                .assured("the counts total batches retained in memory");
        }
        outstanding
    }

    pub(super) fn outstanding_work_len(&self) -> usize {
        self.0.shared.outstanding_len()
    }

    pub(super) fn held_unplaced_len(&self) -> usize {
        self.0.shared.held_unplaced_len()
    }

    pub(super) fn outstanding_work_for_stop(&self) -> (usize, usize) {
        self.0.shared.outstanding_work_for_stop()
    }

    /// Resolves once the relay handed on every batch it had taken in as this wait began, and its
    /// runtime readers here took theirs, although the relay keeps taking more in.
    ///
    /// A batch can stand here for its readers alone for as long as a slow reader needs. Those that
    /// the relay handed to its readers while this wait stood for the older ones count as well: they
    /// are known only by then, and nothing that comes later adds to them. A session's subscription
    /// holds this wait up no more than it holds up a drain.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a coordinator's question about what the relay holds registers with its \
                      transit and with its unread batches"
        )
    )]
    pub(super) async fn finishes_what_it_holds(&self) {
        self.0.shared.transit().hands_on_what_it_holds().await;
        let unread = TaskTracker::new();
        // A batch moves from a reader's registration to its branch when a task comes to read the
        // branch, and back when that task goes. So the registrations are asked on both sides of the
        // branches.
        self.hold_up_until_readers_took(&unread);
        for unit in self.units() {
            self.visit_parts(&unit, |part| part.hold_up_until_read(&unread));
        }
        self.hold_up_until_readers_took(&unread);
        unread.close();
        unread.wait().await;
    }

    /// Keeps `wait` from ending until what waits with the relay's readers here now was taken or given
    /// up.
    fn hold_up_until_readers_took(&self, wait: &TaskTracker) {
        self.0.shared.readers().hold_up_until_read(wait);
        for unit in self.units() {
            unit.readers().hold_up_until_read(wait);
        }
    }

    /// Closes this node's gates before the whole relay, or before `unit` alone, for what `hold`
    /// keeps back.
    pub(super) fn engage_hold(
        &self,
        unit: Option<Unit>,
        hold: RelayHold,
        deadline: Instant,
        reason: &str,
    ) -> Vec<RelayDispatchGateLease> {
        let Some(unit) = unit else {
            return self.0.shared.gates().engage(hold, deadline, reason);
        };
        self.unit(unit)
            .gates()
            .verified("a hold selects a single unit only of a relay that is divided")
            .engage(hold, deadline, reason)
    }

    /// The gate that every batch entering the relay on this node passes.
    pub(super) fn dispatch_gate(&self) -> Arc<RelayDispatchGate> {
        self.0.shared.gates().entries().clone()
    }

    /// The gate that every batch entering one partition of the relay on this node passes. The one
    /// unit of a relay that is not divided has none of its own.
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
        Some(self.unit(unit).gates()?.entries().clone())
    }

    pub(super) async fn engage_branch_dispatch_gate(
        &self,
        scope: WasmStateResetScope,
        deadline: Instant,
        reason: &str,
    ) -> Option<BranchRelayDispatchGateLease> {
        self.0
            .shared
            .engage_branch_dispatch_gate(scope, deadline, reason)
            .await
    }

    #[cfg(all(test, feature = "shuttle"))]
    pub(super) fn dispatch_is_fenced(&self) -> bool {
        self.0.shared.dispatch_is_fenced()
    }

    pub(super) fn held_messages(&self) -> &Arc<RelayHeldMessages> {
        self.0.shared.held_messages()
    }

    pub(super) fn subscriptions(&self) -> &RelaySubscriptions {
        self.0.shared.subscriptions()
    }

    /// Registers the graph node `reader` for every unit of the relay, or attaches to the
    /// registration it has. The task that reads next finds there what the one before it left, when
    /// the change that replaces it holds the registration meanwhile.
    pub(super) fn register_reader(&self, reader: &NodeRef, mode: AckMode) -> RelayRuntimeFanIn {
        self.0
            .shared
            .readers
            .register(reader, mode, &self.0.shared.unread)
    }

    /// As [`Self::register_reader`], for one unit of the relay.
    pub(super) fn register_unit_reader(
        &self,
        reader: &NodeRef,
        mode: AckMode,
        unit: Unit,
    ) -> RelayRuntimeFanIn {
        if unit == Unit::SINGLE {
            return self.register_reader(reader, mode);
        }
        self.unit(unit)
            .readers()
            .register(reader, mode, &self.0.shared.unread)
    }

    /// Registers the graph node `reader` for `unit` of the relay as [`Self::register_unit_reader`]
    /// does. Each of its branches reads for itself, from its own part of the relay.
    pub(super) fn register_branch_readers(
        &self,
        reader: &NodeRef,
        mode: AckMode,
        unit: Unit,
    ) -> RelayBranchReaders {
        let branches = self.reader_branches(reader, unit);
        let unread = &self.0.shared.unread;
        if unit == Unit::SINGLE {
            return self
                .0
                .shared
                .readers
                .register_branches(reader, mode, branches, unread);
        }
        self.unit(unit)
            .readers()
            .register_branches(reader, mode, branches, unread)
    }

    /// Where the branches of `reader` in `unit` of the relay keep what each reads for itself.
    fn reader_branches(&self, reader: &NodeRef, unit: Unit) -> Arc<ReaderBranches> {
        Arc::new(ReaderBranches::new(
            reader.clone(),
            self.clone(),
            self.unit(unit),
        ))
    }

    /// The graph nodes that read `unit` of the relay on this node, with how each answers.
    #[cfg(test)]
    pub(super) fn registered_readers(&self, unit: Unit) -> BTreeMap<NodeRef, AckMode> {
        if unit == Unit::SINGLE {
            return self.0.shared.readers.load().modes();
        }
        self.unit(unit).readers().load().modes()
    }

    /// Holds the registration of every reader of the relay on this node in `kept`, for a change that
    /// replaces some of them.
    pub(super) fn keep_readers(&self, kept: &mut KeptReaders) {
        self.0
            .shared
            .readers
            .keep(kept, |reader| self.reader_branches(reader, Unit::SINGLE));
        for unit in self.units() {
            unit.readers()
                .keep(kept, |reader| self.reader_branches(reader, unit.unit()));
        }
    }

    /// Withdraws `reader` from `unit` of the relay. What it has not taken is refused, because no
    /// reader comes after it here.
    pub(super) fn withdraw_unit_reader(&self, reader: &NodeRef, unit: Unit) {
        self.end_reader(reader, unit, ReaderEnd::Gone);
    }

    /// Withdraws `reader`, which a drop destroys, from `unit` of the relay. What it has not taken
    /// counts as done, and so does every batch another node still sends it.
    pub(super) fn withdraw_dropped_unit_reader(&self, reader: &NodeRef, unit: Unit) {
        self.end_reader(reader, unit, ReaderEnd::Dropped);
    }

    /// As [`Self::withdraw_unit_reader`], for a reader of the whole relay.
    #[cfg(test)]
    pub(super) fn withdraw_reader(&self, reader: &NodeRef) {
        self.withdraw_unit_reader(reader, Unit::SINGLE);
    }

    /// As [`Self::withdraw_dropped_unit_reader`], for a reader of the whole relay.
    #[cfg(test)]
    pub(super) fn withdraw_dropped_reader(&self, reader: &NodeRef) {
        self.withdraw_dropped_unit_reader(reader, Unit::SINGLE);
    }

    /// Withdraws `reader` from `unit` as `end` says, and answers what it has not taken, in each of
    /// its branches when they read for themselves.
    fn end_reader(&self, reader: &NodeRef, unit: Unit, end: ReaderEnd) {
        let withdrawn = if unit == Unit::SINGLE {
            self.0.shared.readers.withdraw(reader, end)
        } else {
            self.unit(unit).readers().withdraw(reader, end)
        };
        let Some(withdrawn) = withdrawn else {
            return;
        };
        for unread in withdrawn.registration.give_back() {
            end.answer(unread);
        }
        match withdrawn.intake {
            ReaderIntake::Together => {}
            ReaderIntake::EachBranch => self
                .reader_branches(reader, unit)
                .give_back(&withdrawn.registration, |unread| end.answer(unread)),
        }
    }

    /// The input of a reader unit that holds only keys the parametrizer's previous partition count
    /// placed there. No sender finds its registration, so no batch ever comes.
    pub(super) fn dormant_fan_in(&self) -> RelayRuntimeFanIn {
        RelayRuntimeFanIn::unlisted(self.0.shared.unread.clone())
    }

    /// Withdraws every runtime reader as `end` says, and gives back what waits for them outside the
    /// parts, which ended before.
    fn clear_readers(&self, end: ReaderEnd) -> Vec<UnreadBatch> {
        let mut unread = self.0.shared.readers.clear(end);
        for unit in self.units() {
            unread.extend(unit.readers().clear(end));
        }
        unread
    }

    /// Lets nothing more into the relay on this node, whose name is `local`, because the relay's
    /// execution stops here. What the relay holds still goes to its readers, here and on other nodes.
    ///
    /// The route of a unit this node owns ends first. A sender that binds a part made after this
    /// went over the parts therefore finds its route ended. The routes to owners elsewhere stay,
    /// for what the tasks here send there as they end.
    pub(super) fn stop_taking(&self, local: Option<&ClusterNodeName>) {
        for unit in self.units() {
            if unit.is_owned_by(local) {
                unit.end_owner_route();
            }
            self.visit_parts(&unit, RelayPart::stop_taking);
        }
    }

    /// Ends the relay's execution on this node, for the stop or the drop that `end` names.
    ///
    /// The parts end first, and answer what the branches that read for themselves have not taken: a
    /// sender that still comes learns how the relay ended, instead of storing a batch for which no
    /// reader is left. What the other readers here have not taken is answered next. The routes to
    /// other nodes end last, and each batch that is still on its way along one is answered as it
    /// comes back.
    pub(super) fn end_execution(&self, end: RelayEnd) {
        let units = self.units();
        match &self.0.units {
            RelayUnits::Unparametrized { unit, part } => match end {
                RelayEnd::Stopped => {
                    // A capacity change says so first and then goes to the part. The pointer to the
                    // part and the capacity share one order of all their accesses, so either the
                    // change finds the new part or the new part reads the change.
                    let next = StdArc::new(RelayPart::of_relay(unit.clone()));
                    let ended = part.rcu(|_| next.clone());
                    part.load().adopt_capacity();
                    ended.end(end);
                }
                // Nothing runs after a drop. A sender that still comes finds the part that ended.
                RelayEnd::Dropped => part.load().end(end),
            },
            RelayUnits::Parametrized { .. } => {
                for unit in &units {
                    if let Some(branches) = unit.branches() {
                        branches.end_parts(unit, end);
                    }
                }
            }
        }
        match end {
            RelayEnd::Stopped => {
                for unread in self.clear_readers(ReaderEnd::Gone) {
                    unread.refuse(&RelayRefusal::ServiceLifetimeEnded);
                }
            }
            RelayEnd::Dropped => {
                for unread in self.clear_readers(ReaderEnd::Dropped) {
                    unread.release_as_done();
                }
            }
        }
        for unit in &units {
            unit.end_routes();
        }
    }

    /// Waits until every batch this relay had for another node was taken there or came back for good.
    /// After [`Self::stop_taking`] no other batch follows them, and after [`Self::end_execution`]
    /// each waits only for the other node to say which it was.
    pub(super) async fn settle_forwards(&self) {
        let forwards = self.0.shared.forwards();
        forwards.close();
        forwards.wait().await;
        forwards.reopen();
    }
}

/// What one version of the graph installs for one relay on this node.
#[derive(Debug)]
pub(super) struct RelayBoundaryServices {
    pub(super) fanout: RelayBoundaryFanout,
    /// The units the partition count these services place keys by schedules, resolved once so that
    /// no record goes through the relay's own table of units.
    units: BTreeMap<Unit, Arc<RelayUnit>>,
    pub(super) remote_dispatcher: Option<StdArc<RemoteDispatcher>>,
    /// Shared with the dispatcher, so the deliveries of these services follow the timing the node
    /// installs.
    pub(super) remote_ack_timing: SharedRemoteAckTiming,
    pub(super) partitioning: RelayPartitioning,
    /// Roots the acknowledgements of batches this relay admits from other nodes.
    pub(super) domain_ack_tracker: Arc<AckRootTracker>,
    /// The bound clock of the domain execution generation that instantiated this relay, so remote
    /// acknowledgement watchers know when that generation has stopped on this node.
    pub(super) domain_clock: Option<DomainClock>,
    /// Coordinates batches deferred during forced-recovery or planned-move swaps.
    pub(super) deferred_owner_deliveries: Arc<DeferredOwnerDeliveries>,
    /// Epoch of this `RelayBoundaryServices` instance within `deferred_owner_deliveries`.
    pub(super) deferred_services_epoch: u64,
}

impl RelayBoundaryServices {
    /// The services of an execution that begins with the relay's readers registered and nothing on
    /// its way to another node.
    pub(super) fn new(
        fanout: RelayBoundaryFanout,
        remote_runtime_consumers: &RemoteRuntimeConsumers,
        remote_dispatcher: Option<StdArc<RemoteDispatcher>>,
        partitioning: RelayPartitioning,
        domain_ack_tracker: Arc<AckRootTracker>,
    ) -> Self {
        let services = Self::on(
            fanout,
            remote_dispatcher,
            partitioning,
            domain_ack_tracker,
            Arc::new(DeferredOwnerDeliveries::default()),
            0,
        );
        for (unit, installed) in &services.units {
            installed.begin_execution(remote_runtime_consumers.of_unit(*unit));
        }
        services
    }

    fn on(
        fanout: RelayBoundaryFanout,
        remote_dispatcher: Option<StdArc<RemoteDispatcher>>,
        partitioning: RelayPartitioning,
        domain_ack_tracker: Arc<AckRootTracker>,
        deferred_owner_deliveries: Arc<DeferredOwnerDeliveries>,
        deferred_services_epoch: u64,
    ) -> Self {
        let mut units = BTreeMap::new();
        for unit in partitioning.units() {
            units.insert(unit, fanout.unit(unit));
        }
        // The dispatcher carries the timing its node installs. Services built without one reach no
        // other node, so their deliveries keep the default timing a node holds before it installs
        // its committed parameters.
        let remote_ack_timing = match &remote_dispatcher {
            Some(dispatcher) => dispatcher.registry.ack_timing().clone(),
            None => SharedRemoteAckTiming::default(),
        };
        Self {
            fanout,
            units,
            remote_dispatcher,
            remote_ack_timing,
            partitioning,
            domain_ack_tracker,
            domain_clock: None,
            deferred_owner_deliveries,
            deferred_services_epoch,
        }
    }

    pub(super) fn with_domain_clock(mut self, domain_clock: DomainClock) -> Self {
        self.domain_clock = Some(domain_clock);
        self
    }

    /// Services of the same relay for the partition count `partitioning` places keys by. The units
    /// both counts share keep their routes, their readers and what they hold.
    pub(super) fn repartitioned(&self, partitioning: RelayPartitioning) -> Self {
        let epoch = self.deferred_owner_deliveries.allocate_repartition_epoch();
        let mut services = Self::on(
            self.fanout.clone(),
            self.remote_dispatcher.clone(),
            partitioning,
            self.domain_ack_tracker.clone(),
            self.deferred_owner_deliveries.clone(),
            epoch,
        );
        if let Some(domain_clock) = self.domain_clock.clone() {
            services = services.with_domain_clock(domain_clock);
        }
        services
    }

    /// Records that a drop removed the relay, before the drop ends the parts of its branches.
    pub(super) fn mark_dropped(&self) {
        self.fanout.shared().mark_dropped();
        self.deferred_owner_deliveries.mark_dropped();
    }

    /// Retires any deferred swap-handoff queues still owned by this services epoch.
    pub(super) fn retire_channels(&self) {
        self.deferred_owner_deliveries
            .retire_if_current(self.deferred_services_epoch);
    }

    /// Whether a drop removed the relay, so a batch that still reaches it counts as done.
    pub(super) fn is_dropped(&self) -> bool {
        self.fanout.shared().is_dropped()
    }

    pub(super) fn shared(&self) -> &Arc<RelayShared> {
        self.fanout.shared()
    }

    /// The unit that owns the branch `key` names, refusing a keyless batch of a partitioned relay.
    pub(super) fn unit_of(
        &self,
        key: &Option<BranchKey>,
    ) -> error_stack::Result<Unit, RelayPartitionError> {
        self.partitioning.unit_of(key)
    }

    /// The unit `unit`, if the partition count these services place keys by schedules it.
    pub(super) fn unit(&self, unit: Unit) -> Option<&Arc<RelayUnit>> {
        self.units.get(&unit)
    }

    /// Whether the partition count these services place keys by schedules `unit`.
    pub(super) fn declares_unit(&self, unit: Unit) -> bool {
        self.units.contains_key(&unit)
    }

    /// The `CAPACITY` of the part of each branch, in batches.
    pub(super) fn capacity(&self) -> NonZeroUsize {
        self.shared().capacity()
    }

    /// Uses the part that takes the batches of `key`, in the lifetime `incarnation` of its branch or
    /// in the one its partition holds now. A sender binds once and keeps the use.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "a delivery from another node binds to its branch's part once"
        )
    )]
    pub(super) fn bind_part(
        &self,
        key: &Option<BranchKey>,
        incarnation: Option<u64>,
    ) -> error_stack::Result<PartUse, RelayRefusal> {
        let unit = self.unit_of(key).change_context(RelayRefusal::Partition)?;
        let unit = self
            .units
            .get(&unit)
            .assured("the units are those of the partitioning that placed the key");
        self.fanout.bind_part(unit, key, incarnation)
    }

    /// Installs where the owner of every unit runs. Whoever waits for the owner a unit had, or has a
    /// batch on its way there, goes on to the one it has now.
    pub(super) fn replace_owner_routes(&self, routes: &RelayOwnerRoutes, change: RouteChange) {
        for unit in self.fanout.units() {
            // A unit an earlier partition count had is owned nowhere.
            let owner = if self.declares_unit(unit.unit()) {
                routes.owner_of(unit.unit()).cloned()
            } else {
                None
            };
            unit.replace_owner(owner, routes.installed_by(), change);
        }
        self.deferred_owner_deliveries.notify_routes_changed();
    }

    /// Withdraws every receiver of the units in `leaving` without ending their routes, so in-flight
    /// deliveries give up on unreachable peers while a forced swap finishes what it holds.
    pub(super) fn withdraw_receivers_of(&self, leaving: &BTreeSet<Unit>) {
        for unit in leaving {
            self.fanout.unit(*unit).withdraw_receivers();
        }
    }

    pub(super) fn transit_for_unit(&self, unit: Unit) -> &Arc<RelayTransit> {
        match self.units.get(&unit) {
            Some(unit) => unit.transit(),
            None => self.fanout.transit(),
        }
    }

    #[cfg(all(test, feature = "shuttle"))]
    pub(super) fn dispatch_is_fenced(&self, unit: Unit) -> bool {
        if self.fanout.dispatch_is_fenced() {
            return true;
        }
        match self.units.get(&unit).and_then(|unit| unit.gates()) {
            Some(gates) => gates.entries().is_engaged(),
            None => false,
        }
    }

    /// Whether reads of `unit`'s materialized state are currently held back by an engaged gate.
    pub(super) fn holds_state_reads(&self, unit: Unit) -> bool {
        match self.units.get(&unit) {
            Some(unit) => unit.holds_state_reads(),
            None => self.fanout.shared().gates().entries().holds_state_reads(),
        }
    }

    /// The gates of [`Self::holds_state_reads`] that hold reads of `unit` back now: a dependency
    /// read of the unit's materialized state stays parked until each of them opens.
    pub(super) fn gates_holding_state_reads(&self, unit: Unit) -> Vec<Arc<RelayDispatchGate>> {
        match self.units.get(&unit) {
            Some(unit) => unit.gates_holding_state_reads(),
            None => {
                let gate = self.fanout.shared().gates().entries();
                if gate.holds_state_reads() {
                    vec![gate.clone()]
                } else {
                    Vec::new()
                }
            }
        }
    }

    /// Lets nothing more into the relay on this node, because its execution stops here. See
    /// [`RelayBoundaryFanout::stop_taking`].
    pub(super) fn stop_taking(&self) {
        self.fanout.stop_taking(self.local_node());
    }

    /// Whether `node_id` owns `unit`. Only a standalone runtime owns an unplaced unit.
    pub(super) fn is_owned_by(&self, node_id: Option<&ClusterNodeName>, unit: Unit) -> bool {
        match self.units.get(&unit) {
            Some(unit) => unit.is_owned_by(node_id),
            None => false,
        }
    }

    /// Whether this node owns `unit` under the installed owner routes.
    pub(super) fn is_owned_locally(&self, unit: Unit) -> bool {
        self.is_owned_by(self.local_node(), unit)
    }

    /// The cluster node that currently owns `unit`, if any schedule places it.
    pub(super) fn owner_of(&self, unit: Unit) -> Option<ClusterNodeName> {
        self.units
            .get(&unit)
            .and_then(|unit| unit.owner_route().owner().cloned())
    }
}

impl Drop for RelayBoundaryServices {
    fn drop(&mut self) {
        self.deferred_owner_deliveries
            .retire_if_current(self.deferred_services_epoch);
    }
}

/// Resolves once the branch table of `parametrizer`'s `unit` changes, or once the service backing
/// `changes` is replaced during a swap. When a swap replaces the partition service while a
/// materialized relay unit's task keeps running, the task follows the service that replaced it and
/// acts on the replacement as on a change. An unparametrized relay follows nothing.
pub(in crate::runtime) async fn until_branch_partition_change(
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

/// One relay of a graph that is being built, while its readers register.
#[derive(Debug)]
pub(super) struct RelayBoundaryBuilder {
    fanout: RelayBoundaryFanout,
    partitioning: RelayPartitioning,
    pub(super) remote_runtime_consumers: RemoteRuntimeConsumers,
}

impl RelayBoundaryBuilder {
    /// Begins with no reader. A build that failed before may have left some listed, and a batch
    /// would be refused for one that no task reads.
    pub(super) fn new(fanout: RelayBoundaryFanout, partitioning: RelayPartitioning) -> Self {
        for unread in fanout.clear_readers(ReaderEnd::Gone) {
            unread.refuse(&RelayRefusal::ReaderEnded);
        }
        Self {
            fanout,
            partitioning,
            remote_runtime_consumers: RemoteRuntimeConsumers::default(),
        }
    }

    pub(super) fn fanout(&self) -> &RelayBoundaryFanout {
        &self.fanout
    }

    pub(super) fn partitioning(&self) -> RelayPartitioning {
        self.partitioning
    }

    pub(super) fn build(
        self,
        remote_dispatcher: Option<StdArc<RemoteDispatcher>>,
        domain_ack_tracker: Arc<AckRootTracker>,
    ) -> RelayBoundaryServices {
        RelayBoundaryServices::new(
            self.fanout,
            &self.remote_runtime_consumers,
            remote_dispatcher,
            self.partitioning,
            domain_ack_tracker,
        )
    }
}

/// This node's ownership of one relay unit. What the unit's parts take in records into the owner's
/// metric series for as long as this lives, and the series go with it.
pub(super) struct RelayUnitOwner {
    fanout: RelayBoundaryFanout,
    metrics: RuntimeMetrics,
    unit: Arc<RelayUnit>,
    owned: StdArc<OwnedUnitMetrics>,
}

impl std::fmt::Debug for RelayUnitOwner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RelayUnitOwner")
            .field("domain", &self.owned.domain)
            .field("relay", &self.owned.relay)
            .field("unit", &self.unit.unit())
            .finish_non_exhaustive()
    }
}

impl RelayUnitOwner {
    pub(super) fn unit(&self) -> Unit {
        self.unit.unit()
    }
}

impl Drop for RelayUnitOwner {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "releasing relay unit ownership clears its cached per-branch metrics once"
        )
    )]
    fn drop(&mut self) {
        // The series stay with whoever began to own the unit on this node since.
        if self.unit.end_ownership(&self.owned) {
            self.fanout
                .visit_parts(&self.unit, RelayPart::clear_metrics);
            self.metrics
                .remove_relay_unit(&self.owned.domain, &self.owned.relay, self.unit.unit());
        }
    }
}

/// A producer's hold on the part of one relay that its branch has, for as long as the producer
/// lives. The producer finds the part once and then sends every batch into it.
pub(super) struct ConcreteRelayRuntime {
    pub(super) key: Option<BranchKey>,
    /// The lifetime of the branch the producer works in. A producer that does not know it takes the
    /// one the branch's partition holds when the producer binds.
    incarnation: Option<u64>,
    pub(super) runtime: Runtime,
    pub(super) domain: DomainName,
    pub(super) relay: RelayName,
    pub(super) services: Arc<RelayBoundaryServices>,
    /// Nothing while the part could not be found, and after the producer ended.
    part: Option<PartUse>,
    delivery_lifetime: CancellationToken,
}

pub(super) struct ConcreteRelayRuntimeBuild {
    pub(super) key: Option<BranchKey>,
    pub(super) incarnation: Option<u64>,
    pub(super) runtime: Runtime,
    pub(super) domain: DomainName,
    pub(super) relay: RelayName,
    pub(super) services: Arc<RelayBoundaryServices>,
    pub(super) delivery_lifetime: CancellationToken,
}

impl std::fmt::Debug for ConcreteRelayRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConcreteRelayRuntime")
            .field("domain", &self.domain)
            .field("relay", &self.relay)
            .field("key", &self.key)
            .finish_non_exhaustive()
    }
}

impl ConcreteRelayRuntime {
    pub(super) fn new(build: ConcreteRelayRuntimeBuild) -> Self {
        let ConcreteRelayRuntimeBuild {
            key,
            incarnation,
            runtime,
            domain,
            relay,
            services,
            delivery_lifetime,
        } = build;
        let mut producer = Self {
            key,
            incarnation,
            runtime,
            domain,
            relay,
            services,
            part: None,
            delivery_lifetime,
        };
        producer.bind();
        producer
    }

    /// Finds the part the producer's batches go into. A producer that cannot find it yet, or whose
    /// branch this node does not know yet, looks again when it has a batch, and reports then why it
    /// finds none.
    fn bind(&mut self) {
        if let Ok(part) = self.services.bind_part(&self.key, self.incarnation)
            && part.part().is_dedicated_to(&self.key)
        {
            self.part = Some(part);
        }
    }

    /// Follows the producer's branch to where `key` places it. The key's fields are the same, but
    /// the external partition it came from may have changed, and with it the relay unit.
    pub(super) fn rebind_key(&mut self, key: Option<BranchKey>) {
        let moved = match (&self.part, self.services.unit_of(&key)) {
            (Some(part), Ok(unit)) => part.part().unit().unit() != unit,
            (Some(_), Err(_)) | (None, _) => true,
        };
        self.key = key;
        if !moved {
            return;
        }
        self.part = None;
        // The other partition counts the branch's lifetimes for itself.
        self.incarnation = None;
        if !self.delivery_lifetime.is_cancelled() {
            self.bind();
        }
    }

    /// Ends the producer. A batch it is still sending is refused, and it sends no more.
    pub(super) fn retire(&mut self) {
        self.delivery_lifetime.cancel();
        self.part = None;
    }

    /// Sends `batch` into the producer's part of the relay, and tells `departure` once the batch
    /// waits here no longer.
    #[cfg(any(test, feature = "benchmarks"))]
    pub(super) async fn dispatch_boundary(
        &mut self,
        batch: &RelayRecordBatch,
        departure: Option<&Departure>,
    ) -> RelayDispatchResult {
        let executor = self.runtime.executor().clone();
        self.dispatch_boundary_with_executor(&executor, batch, departure)
            .await
    }

    /// Sends `batch` into the producer's part of the relay through `executor`, and tells
    /// `departure` once the batch waits here no longer.
    pub(super) async fn dispatch_boundary_with_executor(
        &mut self,
        executor: &Executor,
        batch: &RelayRecordBatch,
        departure: Option<&Departure>,
    ) -> RelayDispatchResult {
        debug_assert_eq!(&self.key, &batch.key);
        if self.delivery_lifetime.is_cancelled() {
            return RelayRejection::refuse(batch, RelayRefusal::ProducerLifetimeEnded);
        }
        let part = match self.part.take() {
            Some(part) => part,
            None => match self.services.bind_part(&self.key, self.incarnation) {
                Ok(part) => part,
                Err(cause) => return Err(RelayRejection::unplaced(batch, cause)),
            },
        };
        let part = self.part.insert(part);
        let dispatched = self
            .services
            .send(Sending {
                runtime: &self.runtime,
                domain: &self.domain,
                relay: &self.relay,
                part: part.part(),
                batch,
                executor,
                producer: Some(&self.delivery_lifetime),
                departure,
            })
            .await;
        if !part.part().is_dedicated_to(&self.key) {
            self.part = None;
        }
        dispatched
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

    /// Records that this node owns `unit` of `relay`, from now until the returned value is dropped.
    /// Whatever the unit's parts take in meanwhile shows in the owner's metric series.
    pub(in crate::runtime) fn own_relay_unit(
        &self,
        domain: &DomainName,
        relay: &RelayName,
        unit: Unit,
        services: &RelayBoundaryServices,
    ) -> error_stack::Result<RelayUnitOwner, ExecutionBuildError> {
        let Some(owned_unit) = services.unit(unit) else {
            return Err(Report::new(ExecutionBuildError::RelayUnitNotScheduled {
                relay: relay.clone(),
                unit,
            }));
        };
        let dispatcher = self.inner.remote_dispatcher.load();
        let node = dispatcher
            .as_deref()
            .map(RemoteDispatcher::local_node_id)
            .cloned();
        let executor = self.unit_executor(&self.unit_quiesce_counters(
            domain,
            NodeUnitRef::new(NodeRef::new(ModelKind::Relay, relay), unit),
        ));
        let session_executor = executor.outside_quiesce();
        let metrics = self.inner.metrics.clone();
        let owned = StdArc::new(OwnedUnitMetrics {
            metrics: metrics.clone(),
            domain: domain.clone(),
            relay: relay.clone(),
            unit: metrics.resolve_relay_metrics(
                domain,
                relay,
                unit,
                node.as_ref(),
                RELAY_BUFFER_DIRECTION_CONCRETE,
                None,
            ),
            node,
            executor,
            session_executor,
        });
        owned_unit.begin_ownership(owned.clone());
        // The unit's owner says that nobody waits, also before the first batch comes.
        self.relay_unit_waits(domain, relay, owned_unit);
        Ok(RelayUnitOwner {
            fanout: services.fanout.clone(),
            metrics,
            unit: owned_unit.clone(),
            owned,
        })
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
    ) -> error_stack::Result<RelaySubscriptionReceiver, RuntimeError> {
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
}

#[cfg(test)]
#[path = "relay_boundary_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "relay_boundary_keepalive_tests.rs"]
mod keepalive_tests;

#[cfg(test)]
#[path = "relay_boundary_waits_tests.rs"]
mod waits_tests;

#[cfg(all(test, feature = "testing"))]
#[path = "relay_boundary_reroute_tests.rs"]
mod reroute_tests;

#[cfg(all(test, feature = "testing"))]
#[path = "relay_boundary_parts_tests.rs"]
mod parts_tests;

#[cfg(all(test, feature = "testing"))]
#[path = "relay_boundary_shared_memory_tests.rs"]
mod shared_memory_tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "relay_branch_following_shuttle_tests.rs"]
mod branch_following_shuttle_tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "relay_branch_readers_shuttle_tests.rs"]
mod branch_readers_shuttle_tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "relay_boundary_hold_shuttle_tests.rs"]
mod hold_shuttle_tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "relay_boundary_waits_shuttle_tests.rs"]
mod waits_shuttle_tests;
