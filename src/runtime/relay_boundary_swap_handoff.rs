//! Deferred handoff of batches during a schedule swap (forced recovery off a departed relay owner
//! or a planned move whose pre-commit `OwnershipHandoff` hold closed a relay's producers gate).
//!
//! Layer: data plane.
//!
//! - **Owns.** The active swap-handoff set of one relay (both lost-owner forced recoveries and
//!   planned-move holds), the per-unit FIFO queues of unadmitted batches handed off by producers
//!   during the swap, the event-driven drainer tasks that deliver those batches to the newly
//!   published owner (local or remote) once publication and any matching planned hold release
//!   complete, the FIFO ordering wait for subsequent post-swap producer batches, and clean
//!   settlement on relay drop, channel retirement, or node shutdown.
//! - **Depends on.** The relay boundary's owner routes, owner buffer, remote owner delivery,
//!   transit accounting, held-memory tracking, remote acknowledgement keepalive timing, and
//!   primitive synchronization and tasks.
//! - **Must not know.** Consensus, placement policy, Plexus syntax, or graph swap ordering.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::{
    collections::{BTreeMap, VecDeque},
    fmt,
};

use nervix_execution::HeldBytes;

use super::{
    owner_delivery::{OwnerDeliveryRoute, OwnerDeliverySource},
    *,
};

/// Lock-free handle that resolves once a planned move's coordinated `OwnershipHandoff` gate hold
/// has ended (meaning every participant installed the committed revision and activated moved units).
#[derive(Clone)]
pub(in crate::runtime) struct PlannedHoldRelease {
    ended: watch::Receiver<bool>,
}

impl PlannedHoldRelease {
    pub(in crate::runtime) fn new(ended: watch::Receiver<bool>) -> Self {
        Self { ended }
    }

    pub(super) fn is_ended(&self) -> bool {
        *self.ended.borrow()
    }

    pub(super) async fn wait_until_ended(&mut self) {
        while !*self.ended.borrow_and_update() {
            nervix_primitives::task::consume_budget().await;
            if self.ended.changed().await.is_err() {
                return;
            }
        }
    }
}

/// Why a deferred batch was handed off and what must finish before the drainer delivers it.
#[derive(Clone)]
enum DeferredBatchTarget {
    /// Handed off away from a departed remote owner during forced recovery. If the swap fails and
    /// rolls back so the installed route still points at `replaced_owner` while it is down, the
    /// drainer parks on membership and route changes rather than refusing the batch or spinning.
    LostOwner { replaced_owner: ClusterNodeName },
    /// Handed off because a planned move's `OwnershipHandoff` hold closed this relay's producers
    /// gate during the swap. The drainer waits until a succeeding swap advances `route_generation`
    /// past `armed_route_generation` AND every matching `OwnershipHandoff` hold in `hold_releases`
    /// has ended before delivering the batch onto the newly published owner.
    PlannedMove {
        armed_route_generation: u64,
        hold_releases: Vec<PlannedHoldRelease>,
    },
}

/// One unadmitted batch held by the relay's services on this node until the swap publishes the
/// replacement owner (and, for planned moves, the coordinated hold ends).
struct DeferredOwnerBatch {
    domain: DomainName,
    relay: RelayName,
    target: DeferredBatchTarget,
    batch: RelayRecordBatch,
    /// Counts this batch in the relay's transit totals for `STOP` and domain drains without
    /// making the current swap's own downstream-progress monitor mistake it for a stuck relay.
    admission: RelayDeferredAdmission,
    /// Keeps the batch's bytes accounted in the node's waiting-for-room held-memory line until
    /// the replacement owner admits it or teardown ends it.
    _held: HeldBytes,
}

/// Active forced-recovery lost-owner handoff state for one relay unit.
struct LostOwnerHandoff {
    replaced_owner: ClusterNodeName,
    count: usize,
}

/// Active planned-move handoff state for one relay unit.
struct PlannedMoveHandoff {
    armed_route_generation: u64,
    hold_releases: Vec<PlannedHoldRelease>,
    count: usize,
}

/// Active swap handoff state for one relay unit.
#[derive(Default)]
struct ActiveHandoff {
    lost_owner: Option<LostOwnerHandoff>,
    planned_move: Option<PlannedMoveHandoff>,
}

impl ActiveHandoff {
    fn is_empty(&self) -> bool {
        self.lost_owner.is_none() && self.planned_move.is_none()
    }
}

/// One unit's FIFO queue of deferred batches and whether a drainer task is currently running it.
#[derive(Default)]
struct UnitDeferredQueue {
    batches: VecDeque<DeferredOwnerBatch>,
    drainer_running: bool,
}

struct DeferredOwnerState {
    /// Monotonic epoch of the installed `RelayBoundaryServices` sharing this handoff state.
    /// Increased on repartition and restored on rollback so retiring superseded services never
    /// tears down deferred batches still owned by their successor.
    current_epoch: u64,
    next_epoch: u64,
    /// Incremented whenever a succeeding swap publishes routes (`replace_owner_routes` or
    /// `notify_swap_published`). Planned-move deferred batches wait until `route_generation`
    /// advances past the generation observed when their handoff was armed so a failed swap
    /// rollback never delivers them onto stale pre-move routes.
    route_generation: u64,
    /// Retained only while a handoff is armed or at least one deferred batch waits to drain;
    /// cleared as soon as idle so `RelayBoundaryServices` and `DeferredOwnerDeliveries` form no
    /// reference cycle at rest.
    target_services: Option<Arc<RelayBoundaryServices>>,
    handoff_units: BTreeMap<Unit, ActiveHandoff>,
    queues: BTreeMap<Unit, UnitDeferredQueue>,
    dropped: bool,
    retired: bool,
}

impl Default for DeferredOwnerState {
    fn default() -> Self {
        Self {
            current_epoch: 0,
            next_epoch: 1,
            route_generation: 0,
            target_services: None,
            handoff_units: BTreeMap::new(),
            queues: BTreeMap::new(),
            dropped: false,
            retired: false,
        }
    }
}

impl DeferredOwnerState {
    fn is_active(&self) -> bool {
        !self.handoff_units.is_empty() || !self.queues.is_empty()
    }

    fn matches_lost_owner_handoff(&self, unit: Unit, owner: &ClusterNodeName) -> bool {
        self.handoff_units
            .get(&unit)
            .and_then(|handoff| handoff.lost_owner.as_ref())
            .is_some_and(|handoff| &handoff.replaced_owner == owner)
    }

    fn has_planned_move_handoff(&self, unit: Unit) -> bool {
        self.handoff_units
            .get(&unit)
            .is_some_and(|handoff| handoff.planned_move.is_some())
    }

    fn has_batch_for(&self, key: &Option<BranchKey>) -> bool {
        self.queues
            .values()
            .any(|queue| queue.batches.iter().any(|entry| entry.batch.key == *key))
    }

    fn clear_services_if_idle(&mut self) {
        if !self.is_active() {
            self.target_services = None;
        }
    }
}

/// Shared across repartitions of the same relay on this node so batches deferred during a swap
/// that moves (and optionally repartitions) a relay off a dead owner reach the replacement owner
/// once, in per-branch FIFO order, without stalling the swap.
pub(in crate::runtime) struct DeferredOwnerDeliveries {
    /// Fast-path lock-free flag: true whenever any unit has an active lost-owner handoff or any
    /// deferred batch is still draining.
    active: AtomicBool,
    state: nervix_primitives::sync::blocking::Mutex<DeferredOwnerState>,
    changes: watch::Sender<u64>,
}

impl Default for DeferredOwnerDeliveries {
    fn default() -> Self {
        let (changes, _) = watch::channel(0_u64);
        Self {
            active: AtomicBool::new(false),
            state: nervix_primitives::sync::blocking::Mutex::new(DeferredOwnerState::default()),
            changes,
        }
    }
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        key = "one relay's deferred lost-owner swap handoffs",
        bound = "short in-memory read of queued handoff counts; takes no other lock and never \
                 crosses await",
        reason = "diagnostic formatting inspects deferred handoff state"
    )
)]
impl fmt::Debug for DeferredOwnerDeliveries {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.state.lock();
        let queued_batches: usize = state.queues.values().map(|queue| queue.batches.len()).sum();
        f.debug_struct("DeferredOwnerDeliveries")
            .field("active", &self.active.load(Ordering::Acquire))
            .field("current_epoch", &state.current_epoch)
            .field("handoff_units", &state.handoff_units.len())
            .field("queued_batches", &queued_batches)
            .field("dropped", &state.dropped)
            .field("retired", &state.retired)
            .finish()
    }
}

/// Which swap handoff kind a [`SwapHandoffGuard`] armed.
#[derive(Clone, Copy)]
enum HandoffGuardKind {
    LostOwner,
    PlannedMove,
}

/// Keeps a swap's deferred handoff armed for the listed units until dropped.
///
/// Dropping the guard disarms the handoff and wakes any drainer tasks so they immediately deliver
/// deferred batches onto the newly published owner (or park cleanly if the swap rolled back).
pub(in crate::runtime) struct SwapHandoffGuard {
    deferred: Arc<DeferredOwnerDeliveries>,
    kind: HandoffGuardKind,
    units: Vec<Unit>,
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        key = "one relay's deferred lost-owner swap handoffs",
        bound = "short in-memory decrement of armed handoff units; takes no other lock and never \
                 crosses await",
        reason = "releasing a swap's deferred handoff guard disarms its units and wakes drainers"
    )
)]
impl Drop for SwapHandoffGuard {
    fn drop(&mut self) {
        if self.units.is_empty() {
            return;
        }
        let mut state = self.deferred.state.lock();
        for unit in &self.units {
            let remove = match state.handoff_units.get_mut(unit) {
                Some(handoff) => {
                    match self.kind {
                        HandoffGuardKind::LostOwner => {
                            if let Some(lost) = handoff.lost_owner.as_mut() {
                                lost.count = lost
                                    .count
                                    .checked_sub(1)
                                    .assured("each guard decrements its own armed unit count");
                                if lost.count == 0 {
                                    handoff.lost_owner = None;
                                }
                            }
                        }
                        HandoffGuardKind::PlannedMove => {
                            if let Some(planned) = handoff.planned_move.as_mut() {
                                planned.count = planned
                                    .count
                                    .checked_sub(1)
                                    .assured("each guard decrements its own armed unit count");
                                if planned.count == 0 {
                                    handoff.planned_move = None;
                                }
                            }
                        }
                    }
                    handoff.is_empty()
                }
                None => false,
            };
            if remove {
                state.handoff_units.remove(unit);
            }
        }
        state.clear_services_if_idle();
        self.deferred.publish_state_locked(&state);
    }
}

/// Outcome of one drainer attempt to admit a deferred batch into a local owner buffer.
pub(in crate::runtime) enum DeferredLocalAdmission {
    Admitted,
    Dropped,
    /// A concurrent swap moved this unit away from this node before the buffer took the batch.
    MovedElsewhere,
    Failed,
}

/// What woke a drainer parked behind a dead owner after a failed swap rolled back.
enum DeferredWaitOutcome {
    StateChanged,
    OwnerReturned,
    NodeStopping,
}

/// Keeps every acknowledgement still queued for one deferred unit alive while the drainer waits
/// or delivers.
struct DeferredQueueKeepalive<'a> {
    deferred: &'a DeferredOwnerDeliveries,
    queue_unit: Unit,
}

impl AcknowledgementKeepalive for DeferredQueueKeepalive<'_> {
    fn keep_alive(&self) {
        self.deferred.keep_alive_unit(self.queue_unit);
    }

    fn needs_keepalive(&self) -> bool {
        self.deferred.unit_needs_keepalive(self.queue_unit)
    }
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        key = "one relay's deferred lost-owner swap handoffs",
        bound = "short in-memory read or update of active handoff units and per-unit FIFO queues; \
                 the guard takes no other lock and never crosses an await",
        reason = "forced-recovery swaps, relay producers, and deferred drainers coordinate active \
                  handoffs and per-unit FIFO queues"
    )
)]
impl DeferredOwnerDeliveries {
    fn keep_alive_unit(&self, queue_unit: Unit) {
        let state = self.state.lock();
        if let Some(queue) = state.queues.get(&queue_unit) {
            for entry in &queue.batches {
                entry.batch.keep_alive();
            }
        }
    }

    fn unit_needs_keepalive(&self, queue_unit: Unit) -> bool {
        let state = self.state.lock();
        state.queues.get(&queue_unit).is_some_and(|queue| {
            queue
                .batches
                .iter()
                .any(|entry| entry.batch.needs_keepalive())
        })
    }

    fn publish_state_locked(&self, state: &DeferredOwnerState) {
        self.active.store(state.is_active(), Ordering::Release);
        self.changes.send_modify(|generation| {
            *generation = generation
                .checked_add(1)
                .assured("state change generations cannot reach u64::MAX");
        });
    }

    pub(super) fn is_active(&self) -> bool {
        self.active.load(Ordering::Acquire)
    }

    pub(super) fn allocate_repartition_epoch(&self) -> u64 {
        let mut state = self.state.lock();
        let epoch = state.next_epoch;
        state.next_epoch = epoch
            .checked_add(1)
            .assured("repartition epochs cannot reach u64::MAX");
        epoch
    }

    /// Installs `services` (with `epoch`) as the active boundary services for draining deferred
    /// batches and wakes any waiting drainers.
    pub(super) fn adopt_services(&self, services: &Arc<RelayBoundaryServices>, epoch: u64) {
        let mut state = self.state.lock();
        state.current_epoch = epoch;
        if state.is_active() {
            state.target_services = Some(services.clone());
        }
        self.publish_state_locked(&state);
    }

    /// Advances `route_generation` and wakes waiting drainers after a succeeding swap publishes
    /// new owner routes (or finishes a single-node swap).
    pub(super) fn notify_routes_changed(&self) {
        if !self.is_active() {
            return;
        }
        let mut state = self.state.lock();
        state.route_generation = state
            .route_generation
            .checked_add(1)
            .assured("route publication generations cannot reach u64::MAX");
        self.publish_state_locked(&state);
    }

    pub(super) fn mark_dropped(&self) {
        let mut state = self.state.lock();
        state.dropped = true;
        self.publish_state_locked(&state);
    }

    /// Marks deferred deliveries retired only if `epoch` is still the current services epoch
    /// (preventing a superseded pre-repartition `RelayBoundaryServices` from cancelling its
    /// successor's deferred deliveries).
    pub(super) fn retire_if_current(&self, epoch: u64) {
        let mut state = self.state.lock();
        if state.current_epoch != epoch {
            return;
        }
        state.retired = true;
        self.publish_state_locked(&state);
    }

    /// Arms lost-owner handoff for every `(unit, replaced_owner)` pair in `units`, waking any
    /// delivery already parked in `wait_for_departed_owner` for those units.
    pub(super) fn arm_handoff(
        deferred: &Arc<Self>,
        services: &Arc<RelayBoundaryServices>,
        epoch: u64,
        units: &[(Unit, ClusterNodeName)],
    ) -> SwapHandoffGuard {
        let mut armed = Vec::with_capacity(units.len());
        if units.is_empty() {
            return SwapHandoffGuard {
                deferred: deferred.clone(),
                kind: HandoffGuardKind::LostOwner,
                units: armed,
            };
        }
        let mut state = deferred.state.lock();
        state.current_epoch = epoch;
        state.target_services = Some(services.clone());
        for (unit, replaced_owner) in units {
            let entry = state.handoff_units.entry(*unit).or_default();
            match entry.lost_owner.as_mut() {
                Some(lost) => {
                    lost.replaced_owner = replaced_owner.clone();
                    lost.count = lost
                        .count
                        .checked_add(1)
                        .assured("concurrent handoff guards fit in usize");
                }
                None => {
                    entry.lost_owner = Some(LostOwnerHandoff {
                        replaced_owner: replaced_owner.clone(),
                        count: 1,
                    });
                }
            }
            armed.push(*unit);
        }
        deferred.publish_state_locked(&state);
        SwapHandoffGuard {
            deferred: deferred.clone(),
            kind: HandoffGuardKind::LostOwner,
            units: armed,
        }
    }

    /// Arms planned-move handoff for every unit in `units` held closed by an active
    /// `OwnershipHandoff` gate whose release signal(s) are `hold_releases`.
    pub(super) fn arm_planned_move_handoff(
        deferred: &Arc<Self>,
        services: &Arc<RelayBoundaryServices>,
        epoch: u64,
        units: &[Unit],
        hold_releases: Vec<PlannedHoldRelease>,
    ) -> SwapHandoffGuard {
        let mut armed = Vec::with_capacity(units.len());
        if units.is_empty() {
            return SwapHandoffGuard {
                deferred: deferred.clone(),
                kind: HandoffGuardKind::PlannedMove,
                units: armed,
            };
        }
        let mut state = deferred.state.lock();
        state.current_epoch = epoch;
        state.target_services = Some(services.clone());
        let armed_route_generation = state.route_generation;
        for unit in units {
            let entry = state.handoff_units.entry(*unit).or_default();
            match entry.planned_move.as_mut() {
                Some(planned) => {
                    planned.armed_route_generation = armed_route_generation;
                    planned.hold_releases.extend(hold_releases.iter().cloned());
                    planned.count = planned
                        .count
                        .checked_add(1)
                        .assured("concurrent handoff guards fit in usize");
                }
                None => {
                    entry.planned_move = Some(PlannedMoveHandoff {
                        armed_route_generation,
                        hold_releases: hold_releases.clone(),
                        count: 1,
                    });
                }
            }
            armed.push(*unit);
        }
        deferred.publish_state_locked(&state);
        SwapHandoffGuard {
            deferred: deferred.clone(),
            kind: HandoffGuardKind::PlannedMove,
            units: armed,
        }
    }

    pub(super) fn matches_active_handoff(&self, unit: Unit, owner: &ClusterNodeName) -> bool {
        if !self.is_active() {
            return false;
        }
        self.state.lock().matches_lost_owner_handoff(unit, owner)
    }

    pub(super) fn has_planned_move_handoff(&self, unit: Unit) -> bool {
        if !self.is_active() {
            return false;
        }
        self.state.lock().has_planned_move_handoff(unit)
    }

    pub(super) fn has_active_handoff(&self, unit: Unit) -> bool {
        if !self.is_active() {
            return false;
        }
        self.state.lock().handoff_units.contains_key(&unit)
    }

    pub(super) fn has_batch_for(&self, key: &Option<BranchKey>) -> bool {
        if !self.is_active() {
            return false;
        }
        self.state.lock().has_batch_for(key)
    }

    /// Resolves once a forced-recovery swap arms lost-owner handoff for `unit` away from `owner`.
    pub(super) async fn until_handoff_for(&self, unit: Unit, owner: &ClusterNodeName) {
        let mut changes = self.changes.subscribe();
        loop {
            nervix_primitives::task::consume_budget().await;
            changes.borrow_and_update();
            if self.state.lock().matches_lost_owner_handoff(unit, owner) {
                return;
            }
            if changes.changed().await.is_err() {
                std::future::pending::<()>().await;
            }
        }
    }

    /// Waits until either no deferred batch for `key` remains queued OR `unit` has an active
    /// swap handoff (so a producer during a retry swap appends in FIFO order behind earlier
    /// deferred batches instead of stalling the swap).
    pub(super) async fn wait_until_drained_or_handoff(&self, unit: Unit, key: &Option<BranchKey>) {
        if !self.is_active() {
            return;
        }
        let mut changes = self.changes.subscribe();
        loop {
            nervix_primitives::task::consume_budget().await;
            changes.borrow_and_update();
            {
                let state = self.state.lock();
                if state.dropped
                    || state.retired
                    || state.handoff_units.contains_key(&unit)
                    || !state.has_batch_for(key)
                {
                    return;
                }
            }
            if changes.changed().await.is_err() {
                return;
            }
        }
    }

    /// Waits until neither a handoff guard nor any deferred batch queue remains active.
    #[cfg(all(test, feature = "shuttle"))]
    pub(super) async fn wait_until_idle(&self) {
        if !self.is_active() {
            return;
        }
        let mut changes = self.changes.subscribe();
        loop {
            nervix_primitives::task::consume_budget().await;
            changes.borrow_and_update();
            if !self.state.lock().is_active() {
                return;
            }
            if changes.changed().await.is_err() {
                return;
            }
        }
    }

    /// Attempts to defer `batch` for `unit` away from `owner` during an active lost-owner handoff.
    ///
    /// Returns `true` if the batch was accepted into the deferred queue (taking its own attached
    /// acknowledgement share, transit admission, and held-memory accounting before returning);
    /// returns `false` if the handoff for `(unit, owner)` is no longer active.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn try_defer(
        deferred: &Arc<Self>,
        domain: &DomainName,
        relay: &RelayName,
        unit: Unit,
        owner: &ClusterNodeName,
        batch: &RelayRecordBatch,
        transit: &Arc<RelayTransit>,
        held: HeldBytes,
    ) -> bool {
        let mut state = deferred.state.lock();
        if state.dropped || state.retired || !state.matches_lost_owner_handoff(unit, owner) {
            return false;
        }
        let target = DeferredBatchTarget::LostOwner {
            replaced_owner: owner.clone(),
        };
        Self::enqueue_deferred_locked(
            deferred, &mut state, domain, relay, unit, target, batch, transit, held,
        )
    }

    /// Attempts to defer `batch` for `unit` during an active planned-move handoff whose
    /// `OwnershipHandoff` hold closed this relay's producers gate.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn try_defer_planned_move(
        deferred: &Arc<Self>,
        domain: &DomainName,
        relay: &RelayName,
        unit: Unit,
        batch: &RelayRecordBatch,
        transit: &Arc<RelayTransit>,
        held: HeldBytes,
    ) -> bool {
        let mut state = deferred.state.lock();
        if state.dropped || state.retired {
            return false;
        }
        let Some(planned) = state
            .handoff_units
            .get(&unit)
            .and_then(|handoff| handoff.planned_move.as_ref())
        else {
            return false;
        };
        let target = DeferredBatchTarget::PlannedMove {
            armed_route_generation: planned.armed_route_generation,
            hold_releases: planned.hold_releases.clone(),
        };
        Self::enqueue_deferred_locked(
            deferred, &mut state, domain, relay, unit, target, batch, transit, held,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn enqueue_deferred_locked(
        deferred: &Arc<Self>,
        state: &mut nervix_primitives::sync::blocking::MutexGuard<'_, DeferredOwnerState>,
        domain: &DomainName,
        relay: &RelayName,
        unit: Unit,
        target: DeferredBatchTarget,
        batch: &RelayRecordBatch,
        transit: &Arc<RelayTransit>,
        held: HeldBytes,
    ) -> bool {
        let Some(services) = state.target_services.clone() else {
            return false;
        };
        let attached = batch.attached();
        let admission = RelayDeferredAdmission::new(transit.clone());
        let queue = state.queues.entry(unit).or_default();
        queue.batches.push_back(DeferredOwnerBatch {
            domain: domain.clone(),
            relay: relay.clone(),
            target,
            batch: attached,
            admission,
            _held: held,
        });
        let spawn_drainer = !queue.drainer_running;
        if spawn_drainer {
            queue.drainer_running = true;
        }
        deferred.publish_state_locked(state);
        if spawn_drainer {
            let deferred = deferred.clone();
            let _task =
                nervix_primitives::task::spawn(drain_deferred_queue(deferred, unit, services));
        }
        true
    }

    /// Drains and removes all queued batches for `queue_unit`, resolving their shares as either
    /// acknowledged (`dropped == true`) or refused (`dropped == false`, with `reason`).
    fn settle_queue(&self, queue_unit: Unit, dropped: bool, reason: Option<&str>) {
        let settled = {
            let mut state = self.state.lock();
            state
                .queues
                .get_mut(&queue_unit)
                .map(|queue| std::mem::take(&mut queue.batches))
        };
        if let Some(batches) = settled {
            for entry in batches {
                drop(entry.admission);
                if dropped {
                    entry.batch.ack_success();
                } else {
                    let message = reason.unwrap_or("relay channel was retired").to_owned();
                    for ack in &entry.batch.acks {
                        ack.no_ack(message.clone());
                    }
                }
            }
        }
        let mut state = self.state.lock();
        if state
            .queues
            .get(&queue_unit)
            .is_some_and(|queue| queue.batches.is_empty())
        {
            state.queues.remove(&queue_unit);
        }
        state.clear_services_if_idle();
        self.publish_state_locked(&state);
    }

    /// Pops and finishes the front batch of `queue_unit`. Drops the transit admission before
    /// releasing the entry's acknowledgement shares and notifying waiters, so any waiter woken by
    /// the acknowledgement or watch update observes settled transit accounting.
    fn pop_front(&self, queue_unit: Unit, ack_success: bool) {
        let popped = {
            let mut state = self.state.lock();
            state
                .queues
                .get_mut(&queue_unit)
                .and_then(|queue| queue.batches.pop_front())
        };
        if let Some(entry) = popped {
            drop(entry.admission);
            if ack_success {
                entry.batch.ack_success();
            }
        }
        let state = self.state.lock();
        self.publish_state_locked(&state);
    }

    /// Records partial remote admission on the front batch of `queue_unit`, acknowledging the
    /// admitted prefix and keeping the unadmitted suffix at the front of the FIFO queue.
    fn replace_front_unadmitted(
        &self,
        queue_unit: Unit,
        unadmitted: RelayRecordBatch,
        unit: Unit,
        owner_node: &ClusterNodeName,
    ) {
        let admitted_acks = {
            let mut state = self.state.lock();
            let next_target = if state.matches_lost_owner_handoff(unit, owner_node) {
                Some(DeferredBatchTarget::LostOwner {
                    replaced_owner: owner_node.clone(),
                })
            } else if let Some(handoff) = state.handoff_units.get(&unit)
                && let Some(planned) = &handoff.planned_move
            {
                Some(DeferredBatchTarget::PlannedMove {
                    armed_route_generation: planned.armed_route_generation,
                    hold_releases: planned.hold_releases.clone(),
                })
            } else {
                None
            };
            let Some(front) = state
                .queues
                .get_mut(&queue_unit)
                .and_then(|queue| queue.batches.front_mut())
            else {
                return;
            };
            let admitted = front
                .batch
                .acks
                .len()
                .checked_sub(unadmitted.acks.len())
                .verified("an unadmitted suffix cannot have more rows than its batch");
            let acks = front.batch.acks[..admitted].to_vec();
            front.batch = unadmitted;
            if let Some(target) = next_target {
                front.target = target;
            }
            acks
        };
        for ack in admitted_acks {
            ack.ack_success();
        }
    }
}

/// Snapshot of the front deferred batch inspected by one iteration of [`drain_deferred_queue`].
enum FrontStep {
    Done,
    Dropped,
    Retired,
    WaitForStateChange,
    /// Planned-move batch whose swap rolled back before publishing new routes; waits for route
    /// publication, teardown, or node stop without contacting stale pre-move owners.
    WaitForRoutePublication {
        services: Arc<RelayBoundaryServices>,
    },
    /// Planned-move batch whose swap published new routes while the coordinated `OwnershipHandoff`
    /// hold has not yet ended across all participants.
    WaitForPlannedHoldRelease {
        services: Arc<RelayBoundaryServices>,
        release: PlannedHoldRelease,
    },
    Deliver {
        services: Arc<RelayBoundaryServices>,
        domain: DomainName,
        relay: RelayName,
        replaced_owner: Option<ClusterNodeName>,
        batch: RelayRecordBatch,
    },
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        key = "one relay's deferred lost-owner swap handoffs",
        bound = "short in-memory snapshot of the unit's front deferred batch; takes no other lock \
                 and never crosses await",
        reason = "the deferred drainer inspects the front queued batch before attempting delivery"
    )
)]
fn inspect_front(
    deferred: &DeferredOwnerDeliveries,
    queue_unit: Unit,
    fallback_services: &Arc<RelayBoundaryServices>,
) -> FrontStep {
    let mut state = deferred.state.lock();
    let services = state
        .target_services
        .clone()
        .unwrap_or_else(|| fallback_services.clone());
    if state.dropped || services.is_dropped() {
        return FrontStep::Dropped;
    }
    if state.retired {
        return FrontStep::Retired;
    }
    let Some(front) = state
        .queues
        .get(&queue_unit)
        .and_then(|queue| queue.batches.front())
    else {
        state.queues.remove(&queue_unit);
        state.clear_services_if_idle();
        deferred.publish_state_locked(&state);
        return FrontStep::Done;
    };
    // While the swap that armed this handoff is still running, keep holding the batch until the
    // guard drops (either after publishing replacement routes or after rolling back).
    if state.handoff_units.contains_key(&queue_unit) {
        return FrontStep::WaitForStateChange;
    }
    if let Ok(current_unit) = services.unit_of(&front.batch.key) {
        if state.has_planned_move_handoff(current_unit) {
            return FrontStep::WaitForStateChange;
        }
        if let Some(current_owner) = services.owner_of(current_unit)
            && state.matches_lost_owner_handoff(current_unit, &current_owner.node)
        {
            return FrontStep::WaitForStateChange;
        }
    }
    let replaced_owner = match &front.target {
        DeferredBatchTarget::LostOwner { replaced_owner } => Some(replaced_owner.clone()),
        DeferredBatchTarget::PlannedMove {
            armed_route_generation,
            hold_releases,
        } => {
            if state.route_generation <= *armed_route_generation {
                return FrontStep::WaitForRoutePublication { services };
            }
            if let Some(release) = hold_releases.iter().find(|release| !release.is_ended()) {
                return FrontStep::WaitForPlannedHoldRelease {
                    services,
                    release: release.clone(),
                };
            }
            None
        }
    };
    FrontStep::Deliver {
        services,
        domain: front.domain.clone(),
        relay: front.relay.clone(),
        replaced_owner,
        batch: front.batch.clone(),
    }
}

/// Waits without any timer until either deferred handoff state changes (route publication, drop,
/// retirement) or this node begins stopping.
async fn wait_for_route_publication_or_stop(
    changes: &mut watch::Receiver<u64>,
    dispatcher: Option<&RemoteDispatcher>,
) -> DeferredWaitOutcome {
    match dispatcher {
        Some(dispatcher) => {
            nervix_primitives::select! {
                biased;
                changed = changes.changed() => {
                    if changed.is_ok() {
                        DeferredWaitOutcome::StateChanged
                    } else {
                        DeferredWaitOutcome::NodeStopping
                    }
                }
                () = dispatcher.node_stops() => DeferredWaitOutcome::NodeStopping,
            }
        }
        None => match changes.changed().await {
            Ok(()) => DeferredWaitOutcome::StateChanged,
            Err(_) => DeferredWaitOutcome::NodeStopping,
        },
    }
}

/// Waits without any timer until the planned move's coordinated hold ends, deferred handoff state
/// changes (drop/retire), or this node begins stopping.
async fn wait_for_planned_hold_release_or_stop(
    changes: &mut watch::Receiver<u64>,
    release: &mut PlannedHoldRelease,
    dispatcher: Option<&RemoteDispatcher>,
) -> DeferredWaitOutcome {
    match dispatcher {
        Some(dispatcher) => {
            nervix_primitives::select! {
                biased;
                () = release.wait_until_ended() => DeferredWaitOutcome::StateChanged,
                changed = changes.changed() => {
                    if changed.is_ok() {
                        DeferredWaitOutcome::StateChanged
                    } else {
                        DeferredWaitOutcome::NodeStopping
                    }
                }
                () = dispatcher.node_stops() => DeferredWaitOutcome::NodeStopping,
            }
        }
        None => {
            nervix_primitives::select! {
                biased;
                () = release.wait_until_ended() => DeferredWaitOutcome::StateChanged,
                changed = changes.changed() => {
                    if changed.is_ok() {
                        DeferredWaitOutcome::StateChanged
                    } else {
                        DeferredWaitOutcome::NodeStopping
                    }
                }
            }
        }
    }
}

/// Waits without any timer until either deferred handoff state changes (route publication, drop,
/// retirement), a departed owner returns to cluster membership, or this node begins stopping.
async fn wait_behind_departed_owner(
    changes: &mut watch::Receiver<u64>,
    dispatcher: &RemoteDispatcher,
    departed_owner: &ClusterNodeName,
) -> DeferredWaitOutcome {
    nervix_primitives::select! {
        biased;
        changed = changes.changed() => {
            if changed.is_ok() {
                DeferredWaitOutcome::StateChanged
            } else {
                DeferredWaitOutcome::NodeStopping
            }
        }
        () = dispatcher.target_returned(departed_owner) => DeferredWaitOutcome::OwnerReturned,
        () = dispatcher.node_stops() => DeferredWaitOutcome::NodeStopping,
    }
}

/// Outcome of one delivery attempt for the front deferred batch of `queue_unit`.
enum FrontDeliveryStep {
    Continue,
    Stop,
}

/// Attempts one delivery of the front deferred batch `batch` onto the current owner of its unit
/// (local or remote), or parks without any timer if a rolled-back swap left routes pointing at
/// `replaced_owner` while that node is still down.
#[allow(clippy::too_many_arguments)]
async fn deliver_front_batch(
    deferred: &DeferredOwnerDeliveries,
    queue_unit: Unit,
    services: &Arc<RelayBoundaryServices>,
    domain: &DomainName,
    relay: &RelayName,
    replaced_owner: Option<&ClusterNodeName>,
    batch: &RelayRecordBatch,
    keepalive: &DeferredQueueKeepalive<'_>,
    changes: &mut watch::Receiver<u64>,
) -> FrontDeliveryStep {
    let unit = match services.unit_of(&batch.key) {
        Ok(unit) => unit,
        Err(refusal) => {
            let reason = format!("{refusal:#}");
            for ack in &batch.acks {
                ack.no_ack(reason.clone());
            }
            deferred.pop_front(queue_unit, false);
            return FrontDeliveryStep::Continue;
        }
    };

    if services.is_owned_locally(unit) {
        let outcome = services
            .remote_ack_timing
            .keep_alive_while_pending(
                keepalive,
                services.enqueue_deferred_owner_batch(batch, unit),
            )
            .await;
        match outcome {
            DeferredLocalAdmission::Admitted | DeferredLocalAdmission::Dropped => {
                deferred.pop_front(queue_unit, true);
            }
            DeferredLocalAdmission::MovedElsewhere => {}
            DeferredLocalAdmission::Failed => {
                deferred.pop_front(queue_unit, false);
            }
        }
        return FrontDeliveryStep::Continue;
    }

    let Some(RelayUnitOwner {
        node: owner_node, ..
    }) = services.owner_of(unit)
    else {
        if services.is_dropped() {
            deferred.settle_queue(queue_unit, true, None);
            return FrontDeliveryStep::Stop;
        }
        let wait = services
            .remote_ack_timing
            .keep_alive_while_pending(keepalive, changes.changed())
            .await;
        if wait.is_err() {
            deferred.settle_queue(
                queue_unit,
                false,
                Some(&RelayRefusal::ServiceLifetimeEnded.to_string()),
            );
            return FrontDeliveryStep::Stop;
        }
        return FrontDeliveryStep::Continue;
    };

    // If the forced-recovery swap that deferred this batch failed and rolled back so routes still
    // point at the departed owner, wait without any timer for the next swap's route publication,
    // the departed owner's return, drop/retire, or node shutdown.
    let dispatcher = services.remote_dispatcher.clone();
    if replaced_owner.is_some_and(|replaced| owner_node == *replaced)
        && dispatcher
            .as_ref()
            .is_none_or(|dispatcher| !dispatcher.target_is_live(&owner_node))
    {
        return park_behind_departed_owner(
            deferred,
            queue_unit,
            services,
            dispatcher.as_deref(),
            &owner_node,
            keepalive,
            changes,
        )
        .await;
    }

    let Some(dispatcher) = dispatcher.as_deref() else {
        let reason = RelayRefusal::OwnerDispatcherUnavailable.to_string();
        for ack in &batch.acks {
            ack.no_ack(reason.clone());
        }
        deferred.pop_front(queue_unit, false);
        return FrontDeliveryStep::Continue;
    };

    let executor = services.executor_for_relay(dispatcher.executor());
    let delivery = services
        .remote_ack_timing
        .keep_alive_while_pending(
            keepalive,
            services.deliver_deferred_to_owner(domain, relay, unit, batch, &executor),
        )
        .await;
    match delivery {
        OwnerDelivery::Admitted => {
            deferred.pop_front(queue_unit, true);
        }
        OwnerDelivery::Rerouted(unadmitted) => {
            deferred.replace_front_unadmitted(queue_unit, *unadmitted, unit, &owner_node);
        }
        OwnerDelivery::Failed(rejection) => {
            let admitted = batch
                .acks
                .len()
                .checked_sub(rejection.rows.acks.len())
                .verified("a rejected suffix cannot have more rows than its batch");
            for ack in &batch.acks[..admitted] {
                ack.ack_success();
            }
            deferred.pop_front(queue_unit, false);
        }
    }
    FrontDeliveryStep::Continue
}

async fn park_behind_departed_owner(
    deferred: &DeferredOwnerDeliveries,
    queue_unit: Unit,
    services: &RelayBoundaryServices,
    dispatcher: Option<&RemoteDispatcher>,
    owner_node: &ClusterNodeName,
    keepalive: &DeferredQueueKeepalive<'_>,
    changes: &mut watch::Receiver<u64>,
) -> FrontDeliveryStep {
    let waited = match dispatcher {
        Some(dispatcher) => {
            services
                .remote_ack_timing
                .keep_alive_while_pending(
                    keepalive,
                    wait_behind_departed_owner(changes, dispatcher, owner_node),
                )
                .await
        }
        None => {
            match services
                .remote_ack_timing
                .keep_alive_while_pending(keepalive, changes.changed())
                .await
            {
                Ok(()) => DeferredWaitOutcome::StateChanged,
                Err(_) => DeferredWaitOutcome::NodeStopping,
            }
        }
    };
    if matches!(waited, DeferredWaitOutcome::NodeStopping) {
        let reason = format!(
            "{}",
            crate::runtime::remote_dispatch::RemoteDispatchError::ReceiverLeftWhileStopping {
                target: owner_node.clone(),
            }
        );
        deferred.settle_queue(queue_unit, false, Some(&reason));
        return FrontDeliveryStep::Stop;
    }
    FrontDeliveryStep::Continue
}

/// Drains one unit's deferred batches strictly in FIFO order onto whichever owner (local or
/// remote) the relay's installed routes publish.
async fn drain_deferred_queue(
    deferred: Arc<DeferredOwnerDeliveries>,
    queue_unit: Unit,
    mut current_services: Arc<RelayBoundaryServices>,
) {
    let mut changes = deferred.changes.subscribe();
    let keepalive = DeferredQueueKeepalive {
        deferred: &deferred,
        queue_unit,
    };
    loop {
        nervix_primitives::task::consume_budget().await;
        changes.borrow_and_update();
        let (services, domain, relay, replaced_owner, batch) =
            match inspect_front(&deferred, queue_unit, &current_services) {
                FrontStep::Done => return,
                FrontStep::Dropped => {
                    deferred.settle_queue(queue_unit, true, None);
                    return;
                }
                FrontStep::Retired => {
                    deferred.settle_queue(
                        queue_unit,
                        false,
                        Some(&RelayRefusal::ServiceLifetimeEnded.to_string()),
                    );
                    return;
                }
                FrontStep::WaitForStateChange => {
                    let wait = current_services
                        .remote_ack_timing
                        .keep_alive_while_pending(&keepalive, changes.changed())
                        .await;
                    if wait.is_err() {
                        deferred.settle_queue(
                            queue_unit,
                            false,
                            Some(&RelayRefusal::ServiceLifetimeEnded.to_string()),
                        );
                        return;
                    }
                    continue;
                }
                FrontStep::WaitForRoutePublication { services } => {
                    current_services = services;
                    let dispatcher = current_services.remote_dispatcher.clone();
                    let waited = current_services
                        .remote_ack_timing
                        .keep_alive_while_pending(
                            &keepalive,
                            wait_for_route_publication_or_stop(&mut changes, dispatcher.as_deref()),
                        )
                        .await;
                    if matches!(waited, DeferredWaitOutcome::NodeStopping) {
                        deferred.settle_queue(
                            queue_unit,
                            false,
                            Some(&RelayRefusal::ServiceLifetimeEnded.to_string()),
                        );
                        return;
                    }
                    continue;
                }
                FrontStep::WaitForPlannedHoldRelease {
                    services,
                    mut release,
                } => {
                    current_services = services;
                    let dispatcher = current_services.remote_dispatcher.clone();
                    let waited = current_services
                        .remote_ack_timing
                        .keep_alive_while_pending(
                            &keepalive,
                            wait_for_planned_hold_release_or_stop(
                                &mut changes,
                                &mut release,
                                dispatcher.as_deref(),
                            ),
                        )
                        .await;
                    if matches!(waited, DeferredWaitOutcome::NodeStopping) {
                        deferred.settle_queue(
                            queue_unit,
                            false,
                            Some(&RelayRefusal::ServiceLifetimeEnded.to_string()),
                        );
                        return;
                    }
                    continue;
                }
                FrontStep::Deliver {
                    services,
                    domain,
                    relay,
                    replaced_owner,
                    batch,
                } => {
                    current_services = services.clone();
                    (services, domain, relay, replaced_owner, batch)
                }
            };

        if matches!(
            deliver_front_batch(
                &deferred,
                queue_unit,
                &services,
                &domain,
                &relay,
                replaced_owner.as_ref(),
                &batch,
                &keepalive,
                &mut changes,
            )
            .await,
            FrontDeliveryStep::Stop
        ) {
            return;
        }
    }
}

impl RelayBoundaryServices {
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "execution binding retains all declared unit audiences and gates once"
        )
    )]
    pub(in crate::runtime) fn new(
        fanout: RelayBoundaryFanout,
        attached_runtime_consumer_count: usize,
        detached_runtime_consumer_count: usize,
        remote_runtime_consumers: Vec<RemoteRuntimeConsumer>,
        remote_dispatcher: Option<StdArc<RemoteDispatcher>>,
        partitioning: RelayPartitioning,
        domain_ack_tracker: Arc<AckRootTracker>,
    ) -> Self {
        Self::with_deferred_handoff(
            fanout,
            attached_runtime_consumer_count,
            detached_runtime_consumer_count,
            remote_runtime_consumers,
            remote_dispatcher,
            partitioning,
            domain_ack_tracker,
            Arc::new(DeferredOwnerDeliveries::default()),
            0,
        )
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "relay setup and repartition construct per-unit audience handles"
        )
    )]
    #[allow(clippy::too_many_arguments)]
    pub(super) fn with_deferred_handoff(
        fanout: RelayBoundaryFanout,
        attached_runtime_consumer_count: usize,
        detached_runtime_consumer_count: usize,
        remote_runtime_consumers: Vec<RemoteRuntimeConsumer>,
        remote_dispatcher: Option<StdArc<RemoteDispatcher>>,
        partitioning: RelayPartitioning,
        domain_ack_tracker: Arc<AckRootTracker>,
        deferred_owner_deliveries: Arc<DeferredOwnerDeliveries>,
        deferred_services_epoch: u64,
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
            domain_clock: None,
            channels: RelayChannels::for_units(&partitioning.units()),
            deferred_owner_deliveries,
            deferred_services_epoch,
            attached_consumers_dropped: AtomicBool::new(false),
            dropped: AtomicBool::new(false),
        }
    }

    /// The remote-owned units of this relay whose owners change under `routes` (excluding units
    /// `leaving` this node).
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "forced swap preparation collects moved remote owners once"
        )
    )]
    pub(in crate::runtime) fn moved_remote_owners(
        &self,
        routes: &RelayOwnerRoutes,
        leaving: &BTreeSet<Unit>,
        local_node_id: &ClusterNodeName,
    ) -> Vec<(Unit, ClusterNodeName)> {
        let mut moved = Vec::new();
        for unit in self.owners.load().changed_units(routes) {
            if leaving.contains(&unit) {
                continue;
            }
            if let Some(current_owner) = self.owner_of(unit)
                && current_owner.node != *local_node_id
            {
                moved.push((unit, current_owner.node));
            }
        }
        moved
    }

    /// Reopens fresh routing generations for units whose preceding generations were fenced during
    /// a forced-recovery swap that later failed and rolled back, while the swap's gates are still
    /// held closed.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "failed swap rollback restores live channels for previously fenced units"
        )
    )]
    pub(in crate::runtime) fn reopen_fenced_routes(&self, units: &[Unit]) {
        if units.is_empty() {
            return;
        }
        self.channels.replace_owner_of(units);
    }

    /// Arms lost-owner handoff for the remote-owned units `units` that a forced-recovery swap is
    /// moving away from their departed owners.
    pub(in crate::runtime) fn begin_lost_owner_handoff(
        services: &Arc<Self>,
        units: &[(Unit, ClusterNodeName)],
    ) -> SwapHandoffGuard {
        DeferredOwnerDeliveries::arm_handoff(
            &services.deferred_owner_deliveries,
            services,
            services.deferred_services_epoch,
            units,
        )
    }

    /// Arms planned-move handoff for `units` held closed by an active `OwnershipHandoff` gate
    /// whose release signal(s) are `hold_releases`.
    pub(in crate::runtime) fn begin_planned_move_handoff(
        services: &Arc<Self>,
        units: &[Unit],
        hold_releases: Vec<PlannedHoldRelease>,
    ) -> SwapHandoffGuard {
        DeferredOwnerDeliveries::arm_planned_move_handoff(
            &services.deferred_owner_deliveries,
            services,
            services.deferred_services_epoch,
            units,
            hold_releases,
        )
    }

    /// Registers `services` as the active boundary services for any deferred batches shared with a
    /// previous partition count's services.
    pub(in crate::runtime) fn adopt_deferred_owner_deliveries(services: &Arc<Self>) {
        services
            .deferred_owner_deliveries
            .adopt_services(services, services.deferred_services_epoch);
    }

    /// Records that a succeeding swap published its updated execution on a standalone node that
    /// does not install cluster owner routes via `replace_owner_routes`.
    pub(in crate::runtime) fn notify_swap_published(&self) {
        self.deferred_owner_deliveries.notify_routes_changed();
    }

    /// Defers `batch` into [`DeferredOwnerDeliveries`] if `unit` currently has an active
    /// lost-owner handoff away from `owner`.
    pub(super) fn try_defer_for_lost_owner(
        &self,
        domain: &DomainName,
        relay: &RelayName,
        unit: Unit,
        owner: &ClusterNodeName,
        batch: &RelayRecordBatch,
    ) -> bool {
        if !self
            .deferred_owner_deliveries
            .matches_active_handoff(unit, owner)
        {
            return false;
        }
        let held = self.fanout.held_messages().wait_for_room(batch);
        DeferredOwnerDeliveries::try_defer(
            &self.deferred_owner_deliveries,
            domain,
            relay,
            unit,
            owner,
            batch,
            self.transit_for_unit(unit),
            held,
        )
    }

    /// Defers `batch` into [`DeferredOwnerDeliveries`] if `unit` currently has an active
    /// planned-move handoff (because an `OwnershipHandoff` gate closed this relay's producers gate
    /// before the swap began).
    pub(super) fn try_defer_for_planned_move(
        &self,
        domain: &DomainName,
        relay: &RelayName,
        unit: Unit,
        batch: &RelayRecordBatch,
    ) -> bool {
        if !self
            .deferred_owner_deliveries
            .has_planned_move_handoff(unit)
        {
            return false;
        }
        let held = self.fanout.held_messages().wait_for_room(batch);
        DeferredOwnerDeliveries::try_defer_planned_move(
            &self.deferred_owner_deliveries,
            domain,
            relay,
            unit,
            batch,
            self.transit_for_unit(unit),
            held,
        )
    }

    /// Delivers a deferred batch to a remote owner on the current route without adding a nested
    /// keepalive loop (the drainer already keeps the entire queue alive) and without re-deferring
    /// onto the back of the queue.
    pub(super) async fn deliver_deferred_to_owner(
        &self,
        domain: &DomainName,
        relay: &RelayName,
        unit: Unit,
        batch: &RelayRecordBatch,
        executor: &Executor,
    ) -> OwnerDelivery {
        let branch = self.channels.bind_relay(&batch.key, unit);
        let route = OwnerDeliveryRoute {
            domain,
            relay,
            unit,
            branch: &branch,
            source: OwnerDeliverySource::Deferred { executor },
        };
        self.deliver_rounds_to_owner(route, batch).await
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[path = "relay_boundary_swap_handoff_shuttle_tests.rs"]
mod shuttle_tests;
