//! Layer: data plane.
//! - **Owns.** Retained entity and partition dispatch gates, drain observation and branch freezes.
//! - **Depends on.** Typed execution revisions, relay boundaries and the operations holds are kept
//!   for: a coordinator's operation or a step of a recorded move.
//! - **Must not know.** Plexus Models, consensus publication or placement decisions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "entity registration and transaction engagement resolve retained freeze, gate \
                  and quiesce owners"
    )
)]

use nervix_interconnect::{EntityDrainStep, HandoffRelease};
use nervix_primitives::sync::blocking::Mutex;

use super::{handoff_releases::HandoffReleases, *};
use crate::runtime_drain_count::DrainCount;

mod drain;
mod move_relays;
mod reset_gate;

pub(in crate::runtime) use move_relays::NodeQuiesceInputs;
use move_relays::{MoveRelays, QuiesceInputs};
pub(in crate::runtime) use reset_gate::WasmStateResetGate;

/// How the owner of a task it stops waits for that task. A task has no time limit of its own: only
/// the operation that stops it has one, set by whoever started that operation, and the operation
/// decides how the task ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum TaskStopWait {
    /// A graceful stop, such as a move, a swap, an eviction, a reset, an alteration, a drop or a
    /// completed domain stop, waits for the task to finish the work in its hands, however long
    /// that takes: the stop costs latency, never the work. A task still stopping after
    /// `report_after`, the node's `--runtime-stop-report-after`, is reported at `warn` once, as a
    /// stop that never ends is a defect to surface, and waited for further.
    Finish { report_after: Duration },
    /// A graceful stop inside an operation whose own time limit is `limit`, such as a node's
    /// terminal teardown, which the node's shutdown timeout bounds: the task is waited for as a
    /// graceful stop waits for it until `limit` passes, and ended at once then, with what it holds,
    /// which the operation's limit cuts.
    FinishWithin {
        report_after: Duration,
        limit: nervix_primitives::time::Instant,
    },
    /// An enforced stop ends the task at once with what it holds, which the operation reports as
    /// cut.
    Now,
}

/// How a stop that waited for a task as [`TaskStopWait`] asks came out.
#[derive(Debug)]
pub(in crate::runtime) enum TaskStopOutcome<T> {
    /// The task finished the work in its hands and ended, with its output.
    Finished(T),
    /// An enforced stop ends the task at once, with what it holds. Its caller ends the task now,
    /// and the enforced operation reports what it cut.
    Enforced,
    /// The limit of the whole operation passed while the task was still finishing the work in its
    /// hands. Its caller ends the task now, with what it holds, and reports that it did.
    LimitPassed,
}

impl TaskStopWait {
    /// Waits for `stopping` as this stop asks. A graceful stop answers its output once it ends,
    /// and reports through `on_slow`, once, a stop that takes longer than its report threshold; one
    /// within a limit answers [`TaskStopOutcome::LimitPassed`] once the limit passes first. An
    /// enforced stop waits for nothing and answers [`TaskStopOutcome::Enforced`].
    pub(in crate::runtime) async fn wait<F: std::future::Future>(
        self,
        stopping: F,
        on_slow: impl FnOnce(Duration),
    ) -> TaskStopOutcome<F::Output> {
        let (report_after, limit) = match self {
            Self::Finish { report_after } => (report_after, None),
            Self::FinishWithin {
                report_after,
                limit,
            } => (report_after, Some(limit)),
            Self::Now => return TaskStopOutcome::Enforced,
        };
        tokio::pin!(stopping);
        let limit_passes = async move {
            match limit {
                Some(limit) => {
                    nervix_primitives::declare_timer!(
                        deadline,
                        "Bounds the wait by the operation's deadline",
                        nervix_primitives::time::sleep_until(limit)
                    )
                    .await
                }
                None => std::future::pending::<()>().await,
            }
        };
        tokio::pin!(limit_passes);
        nervix_primitives::select! {
            biased;
            output = &mut stopping => return TaskStopOutcome::Finished(output),
            () = &mut limit_passes => return TaskStopOutcome::LimitPassed,
            () = nervix_primitives::declare_timer!(measurement, "One-time report of a slow stop", nervix_primitives::time::sleep(report_after)) => on_slow(report_after),
        }
        nervix_primitives::select! {
            biased;
            output = &mut stopping => TaskStopOutcome::Finished(output),
            () = &mut limit_passes => TaskStopOutcome::LimitPassed,
        }
    }
}

/// The complete logical scope one held_for operation fenced. A retry must name this exact
/// scope before it can reuse the completed hold, apart from a planned move's phases: a move's hold
/// grows by the relays and units of each phase it engages.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct EntityGateScope {
    domain: DomainName,
    relays: SortedSet<RelayName>,
    targets: EntityGateTargets,
    purpose: EntityGatePurpose,
}

/// What an engagement does with the hold it found or created for its operation.
enum ExistingHold {
    /// It waits until the hold is held: a new engagement, or a repeated one.
    Observed(Arc<EntityGateOperation>),
    /// It extends the hold by a planned move's next phase.
    Extended(Arc<EntityGateOperation>),
}

/// How a scope an engagement asks for relates to the scope a hold keeps.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ScopeRelation {
    /// The same scope: a repeated engagement, which observes the hold.
    Same,
    /// A planned move's earlier phase, which the hold already covers: a repeated engagement of that
    /// phase, which observes the hold.
    EarlierPhase,
    /// A planned move's next phase, which extends the hold by the relays and units it adds.
    LaterPhase,
    /// Any other scope, which a hold kept for the same operation cannot take.
    Conflicting,
}

impl EntityGateScope {
    fn new(
        domain: &DomainName,
        relays: &[RelayName],
        targets: &EntityGateTargets,
        purpose: EntityGatePurpose,
    ) -> Self {
        Self {
            domain: domain.clone(),
            relays: SortedSet::from_unsorted(relays.to_vec()),
            targets: targets.normalized(),
            purpose,
        }
    }

    /// How `requested` relates to this scope, the one a hold keeps. Only a planned move's hold has
    /// phases, and every phase of a move holds the units and relays of the phases before it.
    fn relation_to(&self, requested: &Self) -> ScopeRelation {
        if self == requested {
            return ScopeRelation::Same;
        }
        if self.domain != requested.domain
            || self.purpose != requested.purpose
            || self.purpose != EntityGatePurpose::OwnershipHandoff
        {
            return ScopeRelation::Conflicting;
        }
        let (EntityGateTargets::Units(kept), EntityGateTargets::Units(asked)) =
            (&self.targets, &requested.targets)
        else {
            return ScopeRelation::Conflicting;
        };
        if Self::covers(&self.relays, kept, &requested.relays, asked) {
            return ScopeRelation::EarlierPhase;
        }
        if Self::covers(&requested.relays, asked, &self.relays, kept) {
            return ScopeRelation::LaterPhase;
        }
        ScopeRelation::Conflicting
    }

    /// Whether the relays and units of one scope include every relay and unit of another. Both
    /// sides are sorted: the relays as a sorted set, and the units as normalized targets.
    fn covers(
        relays: &SortedSet<RelayName>,
        units: &[NodeUnitRef],
        other_relays: &SortedSet<RelayName>,
        other_units: &[NodeUnitRef],
    ) -> bool {
        for relay in other_relays.iter() {
            if relays.binary_search(relay).is_err() {
                return false;
            }
        }
        for unit in other_units {
            if units.binary_search(unit).is_err() {
                return false;
            }
        }
        true
    }
}

#[derive(Debug, Clone, Error)]
pub(crate) enum EntityGateOperationError {
    #[error("the entity gate hold kept for {held_for} is bound to a different scope")]
    ScopeConflict { held_for: GateOperation },
    #[error("entity gate operation was already released")]
    Released,
    #[error("the receiver-owned entity gate release task terminated before cleanup completed")]
    ReleaseTaskTerminated,
    #[error("relay dispatch gate fence for domain '{domain}' did not complete before its deadline")]
    RelayFenceDeadline { domain: DomainName },
    #[error("entity gate for domain '{domain}' expired while it was being engaged")]
    EngagementExpired { domain: DomainName },
    #[error("entity gate for domain '{domain}' ended because the node's runtime stopped")]
    RuntimeStopped { domain: DomainName },
    #[error("the entity gate hold kept for {held_for} reached the end of its lease")]
    LeaseEnded { held_for: GateOperation },
    #[error("no entity gate hold is kept for {held_for}")]
    NotHeld { held_for: GateOperation },
    #[cfg(test)]
    #[error("the entity gate hold kept for {held_for} does not own the requested scope")]
    ScopeMismatch { held_for: GateOperation },
    #[error("the entity gate hold kept for {held_for} has not completed engagement")]
    EngagementIncomplete { held_for: GateOperation },
    #[error(
        "the entity gate hold kept for {held_for} belongs to domain '{actual}', not '{requested}'"
    )]
    DomainMismatch {
        held_for: GateOperation,
        actual: DomainName,
        requested: DomainName,
    },
}

impl EntityGateOperationError {
    /// How a node that could not serve this gate operation reports it to the node that asked.
    ///
    /// A held_for identity this node never held, or holds for another scope or domain, is a
    /// rejection: the asking node addressed a hold that is not here, and retrying against this
    /// node cannot help. Everything else ran against a hold this node does own and lost, so the
    /// caller can only report it.
    pub(crate) fn as_remote_failure(
        &self,
        subject: nervix_interconnect::RemoteOperationSubject,
    ) -> nervix_interconnect::RemoteOperationFailure {
        match self {
            Self::NotHeld { .. } | Self::ScopeConflict { .. } | Self::DomainMismatch { .. } => {
                nervix_interconnect::RemoteOperationFailure::Rejected { subject }
            }
            #[cfg(test)]
            Self::ScopeMismatch { .. } => {
                nervix_interconnect::RemoteOperationFailure::Rejected { subject }
            }
            Self::EngagementIncomplete { .. } => {
                nervix_interconnect::RemoteOperationFailure::NotReady { subject }
            }
            Self::Released
            | Self::ReleaseTaskTerminated
            | Self::RelayFenceDeadline { .. }
            | Self::EngagementExpired { .. }
            | Self::RuntimeStopped { .. }
            | Self::LeaseEnded { .. } => nervix_interconnect::RemoteOperationFailure::Failed {
                subject,
                reason: self.to_string(),
            },
        }
    }
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        key = "entity gate held_for identity",
        bound = "one engagement state and one retained hold per operation; mutex guards never \
                 cross await",
        reason = "the transaction retains the exact engagement whose hold it observes or releases"
    )
)]
pub(super) struct EntityGateOperation {
    /// What the hold keeps. A planned move's hold grows by the relays and units of each phase the
    /// move engages, and is never replaced by a smaller one.
    scope: ArcSwap<EntityGateScope>,
    state: Mutex<EntityGateOperationState>,
    state_changed: Notify,
    /// How long the hold may last, and who ends it.
    lease: Mutex<EntityGateLeaseState>,
    lease_changed: Notify,
    /// Taken while a planned move's next phase extends the hold, so a repeated engagement of that
    /// phase finds the hold extended and never fences the phase's relays a second time.
    extension: nervix_primitives::sync::Mutex<()>,
}

/// The exact local operation identified by a drain question, and the step the question asks for.
/// Retaining it adds no second scope to the runtime, and it does not keep the hold active after
/// release.
pub(crate) struct HeldEntityDrain {
    held_for: GateOperation,
    operation: Arc<EntityGateOperation>,
    step: EntityDrainStep,
}

enum EntityGateOperationState {
    Engaging,
    Held(EntityAlterHold),
    Failed(EntityGateOperationError),
    Released,
}

/// Whether a hold still lasts, and what ends it.
#[derive(Debug, Clone, Copy)]
enum EntityGateLeaseState {
    /// The hold lasts until this instant, unless the coordinator of a planned move takes it up
    /// first.
    Runs { until: Instant },
    /// The coordinator of a planned move found the hold drained and took it up, so it lasts until
    /// its coordinator, or the coordinator that succeeds it, ends it, however long the move takes.
    TakenUp,
    /// The end of the hold was asked for, and it lasts until this node runs what is committed of
    /// the move it was taken up for. No coordinator takes it up again.
    Ending,
    /// The hold ended: it was released, or it reached its deadline or the end of its runtime.
    Ended,
}

impl EntityGateOperation {
    fn new(scope: EntityGateScope, lease_deadline: Instant) -> Self {
        Self {
            scope: ArcSwap::from_pointee(scope),
            state: Mutex::new(EntityGateOperationState::Engaging),
            state_changed: Notify::new(),
            lease: Mutex::new(EntityGateLeaseState::Runs {
                until: lease_deadline,
            }),
            lease_changed: Notify::new(),
            extension: nervix_primitives::sync::Mutex::new(()),
        }
    }

    /// Takes the hold up for the coordinator of its planned move, whose state may be captured from
    /// now on: no deadline ends it any more.
    ///
    /// Answers whether the coordinator has the hold. One that ended, or whose end was asked for, is
    /// never taken up, so a coordinator that races the deadline of a hold it did not take up yet
    /// either keeps the hold or is refused, never both.
    fn take_up(&self) -> bool {
        {
            let mut lease = self.lease.lock();
            match *lease {
                EntityGateLeaseState::Runs { .. } => *lease = EntityGateLeaseState::TakenUp,
                EntityGateLeaseState::TakenUp => return true,
                EntityGateLeaseState::Ending | EntityGateLeaseState::Ended => return false,
            }
        }
        self.lease_changed.notify_waiters();
        true
    }

    /// Asks for the end of the hold, which lasts until this node runs what is committed of its
    /// move. Answers whether this call asked for it: one that ended, or whose end was already
    /// asked for, is not asked for again.
    fn begin_end(&self) -> bool {
        {
            let mut lease = self.lease.lock();
            match *lease {
                EntityGateLeaseState::Runs { .. } | EntityGateLeaseState::TakenUp => {
                    *lease = EntityGateLeaseState::Ending;
                }
                EntityGateLeaseState::Ending | EntityGateLeaseState::Ended => return false,
            }
        }
        self.lease_changed.notify_waiters();
        true
    }

    /// Whether the hold already ended.
    fn has_ended(&self) -> bool {
        matches!(*self.lease.lock(), EntityGateLeaseState::Ended)
    }

    /// Waits until the hold ended.
    async fn wait_until_ended(&self) {
        loop {
            nervix_primitives::task::consume_budget().await;
            // Registered before the read, so an end after the read wakes this wait.
            let changed = self.lease_changed.notified();
            if self.has_ended() {
                return;
            }
            changed.await;
        }
    }

    /// Whether the lease runs at `now`.
    fn lease_runs_at(&self, now: Instant) -> bool {
        match *self.lease.lock() {
            EntityGateLeaseState::Runs { until } => now < until,
            EntityGateLeaseState::TakenUp | EntityGateLeaseState::Ending => true,
            EntityGateLeaseState::Ended => false,
        }
    }

    /// Ends the lease now, as a release, the runtime stopping or an engagement failing does.
    fn end_lease(&self) {
        *self.lease.lock() = EntityGateLeaseState::Ended;
        self.lease_changed.notify_waiters();
    }

    /// Waits until the hold ended, and ends one that reaches its deadline before its coordinator
    /// took it up.
    async fn run_lease_to_its_end(&self) {
        loop {
            nervix_primitives::task::consume_budget().await;
            // Registered before the read, so a change after the read wakes this wait.
            let changed = self.lease_changed.notified();
            let until = {
                let mut lease = self.lease.lock();
                match *lease {
                    EntityGateLeaseState::Ended => return,
                    EntityGateLeaseState::TakenUp | EntityGateLeaseState::Ending => None,
                    EntityGateLeaseState::Runs { until } => {
                        if Instant::now() >= until {
                            *lease = EntityGateLeaseState::Ended;
                            return;
                        }
                        Some(until)
                    }
                }
            };
            match until {
                Some(until) => {
                    nervix_primitives::select! {
                        _ = nervix_primitives::declare_timer!(deadline, "Bounds the wait by the operation's deadline", nervix_primitives::time::sleep_until(until)) => {}
                        _ = changed => {}
                    }
                }
                None => changed.await,
            }
        }
    }

    fn scope(&self) -> StdArc<EntityGateScope> {
        self.scope.load_full()
    }

    #[cfg(test)]
    fn scope_matches(&self, scope: &EntityGateScope) -> bool {
        *self.scope.load_full() == *scope
    }

    /// Adds a planned move's next phase to the hold: the relay gates it engaged, the ingestors it
    /// quiesced and the scope it now keeps. A hold that is no longer held, because it was released
    /// or its lease ended while the phase engaged, refuses the phase and hands it back, for the
    /// caller to release.
    fn extend(
        &self,
        scope: EntityGateScope,
        phase: EntityAlterHoldPhase,
    ) -> Result<(), EntityAlterHoldPhase> {
        {
            let mut state = self.state.lock();
            let EntityGateOperationState::Held(hold) = &mut *state else {
                return Err(phase);
            };
            let EntityAlterHoldPhase {
                gates,
                quiesced_ingestors,
            } = phase;
            hold.gates.absorb(gates);
            hold.quiesced_ingestors.extend(quiesced_ingestors);
            hold.targets = scope.targets.clone();
            self.scope.store(StdArc::new(scope));
        }
        Ok(())
    }

    fn complete(&self, hold: EntityAlterHold) {
        *self.state.lock() = EntityGateOperationState::Held(hold);
        self.state_changed.notify_waiters();
    }

    fn fail(&self, error: EntityGateOperationError) {
        *self.state.lock() = EntityGateOperationState::Failed(error);
        self.state_changed.notify_waiters();
    }

    async fn wait_until_held(&self) -> Result<(), Report<EntityGateOperationError>> {
        loop {
            let changed = self.state_changed.notified();
            let result = match &*self.state.lock() {
                EntityGateOperationState::Engaging => None,
                EntityGateOperationState::Held(_) => Some(Ok(())),
                EntityGateOperationState::Failed(error) => Some(Err(Report::new(error.clone()))),
                EntityGateOperationState::Released => {
                    Some(Err(Report::new(EntityGateOperationError::Released)))
                }
            };
            if let Some(result) = result {
                return result;
            }
            changed.await;
        }
    }

    async fn take_hold(&self) -> Option<EntityAlterHold> {
        loop {
            let changed = self.state_changed.notified();
            let ready = {
                let mut state = self.state.lock();
                let current = std::mem::replace(&mut *state, EntityGateOperationState::Released);
                match current {
                    EntityGateOperationState::Engaging => {
                        *state = EntityGateOperationState::Engaging;
                        None
                    }
                    EntityGateOperationState::Held(hold) => Some(Some(hold)),
                    EntityGateOperationState::Failed(error) => {
                        *state = EntityGateOperationState::Failed(error);
                        Some(None)
                    }
                    EntityGateOperationState::Released => Some(None),
                }
            };
            if let Some(hold) = ready {
                self.state_changed.notify_waiters();
                return hold;
            }
            changed.await;
        }
    }

    fn is_held(&self) -> bool {
        matches!(&*self.state.lock(), EntityGateOperationState::Held(_))
    }
}

/// The tasks that finish this node's entity-gate engagements and releases and end each lease.
///
/// A lease outlives the call that engaged it, and the hold of a planned move keeps its relay gates,
/// freezes and ingestor quiesce controls for as long as the move needs them, which can lie past
/// this node's stop. No caller can own these tasks to their end, so the runtime does: closing the
/// owner ends every lease this node holds and stops every engagement still waiting for its relays,
/// and waiting for it returns once each of them has finished, so none outlives the runtime with
/// what it retains.
#[derive(Default)]
pub(in crate::runtime) struct EntityGateTasks {
    tracker: TaskTracker,
    stopping: CancellationToken,
}

impl EntityGateTasks {
    fn spawn(
        &self,
        task: impl std::future::Future<Output = ()> + Send + 'static,
    ) -> JoinHandle<()> {
        nervix_primitives::task::spawn(self.tracker.track_future(task))
    }

    /// Whether the runtime has stopped, after which this node engages no new gate.
    fn is_stopping(&self) -> bool {
        self.stopping.is_cancelled()
    }

    /// The signal an engagement or a lease waits for beside its relays and its deadline.
    fn stopping(&self) -> CancellationToken {
        self.stopping.clone()
    }

    pub(in crate::runtime) fn close(&self) {
        self.stopping.cancel();
        self.tracker.close();
    }

    pub(in crate::runtime) async fn wait(&self) {
        self.tracker.wait().await;
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EmitterPublishingDrainState {
    AwaitingConfirmation,
    RetryingInfrastructure,
    RetryingCommit,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct EmitterPublishingDrainStatus {
    pub(crate) emitter: EmitterName,
    /// The unit of the emitter that publishes: its single unit, or one of its instances.
    pub(crate) unit: Unit,
    pub(crate) state: EmitterPublishingDrainState,
    pub(crate) pending_messages: usize,
    pub(crate) retry_backoff: Option<Duration>,
    pub(crate) retry_wait: Option<Duration>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DomainDrainStatus {
    pub(crate) active_ingestors: usize,
    pub(crate) active_generators: usize,
    pub(crate) outstanding_acks: usize,
    pub(crate) buffered_emitter_messages: usize,
    pub(crate) emitter_publishing: Vec<EmitterPublishingDrainStatus>,
    /// What else the node reads while the domain's units rest; none before they do.
    pub(crate) rest: Option<DomainRestStatus>,
}

impl DomainDrainStatus {
    /// Whether the paused domain's work in flight on this node is gone: no ingestor admits or has
    /// rows it took in left to hand on, no generator produces, no acknowledgement root is
    /// unresolved and no emitter holds a message.
    /// The coordinator judges this from the reading each node announces, and the checks of the
    /// node's question judge it here.
    #[cfg(all(test, feature = "shuttle"))]
    pub(crate) fn is_drained(&self) -> bool {
        self.active_ingestors == 0
            && self.active_generators == 0
            && self.outstanding_acks == 0
            && self.buffered_emitter_messages == 0
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct EntityDrainStatus {
    pub(crate) buffered_relay_batches: usize,
    pub(crate) node_work_items: usize,
    pub(crate) outstanding_acks: usize,
    pub(crate) emitter_publishing: Vec<EmitterPublishingDrainStatus>,
}

impl EntityDrainStatus {
    pub(in crate::runtime) fn is_drained(&self) -> bool {
        self.buffered_relay_batches == 0 && self.node_work_items == 0 && self.outstanding_acks == 0
    }
}

pub(in crate::runtime) struct EntityGateHold {
    pub(super) gates: Vec<RelayDispatchGateLease>,
    pub(super) branch_gates: Vec<BranchRelayDispatchGateLease>,
}

#[derive(Clone, Copy)]
pub(crate) struct EntityGateLease<'a> {
    /// How long the engagement may take to fence its relays, and when the hold ends unless the
    /// coordinator of a planned move takes it up first.
    pub(crate) deadline: Instant,
    pub(crate) reason: &'a str,
}

/// The hold a planned move keeps on this node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OwnershipHold {
    pub(crate) held_for: GateOperation,
    pub(crate) domain: DomainName,
    /// What the hold freezes and fences.
    pub(crate) targets: EntityGateTargets,
}

pub(super) struct EntityAlterHold {
    pub(super) held_for: GateOperation,
    pub(super) gates: EntityGateHold,
    pub(super) targets: EntityGateTargets,
    pub(super) purpose: EntityGatePurpose,
    /// The quiesce this hold engaged, holding the control it engaged rather than a name to look
    /// up again. An ingestor that is dropped and rebuilt gets a fresh control with zero counts,
    /// so releasing by name could decrement a control that was never engaged.
    pub(super) quiesced_ingestors: Vec<QuiescedIngestorHold>,
}

/// What one phase of a planned move adds to the hold it extends: the gates of the relays it adds and
/// the ingestors among the units it adds, quiesced.
pub(super) struct EntityAlterHoldPhase {
    gates: EntityGateHold,
    quiesced_ingestors: Vec<QuiescedIngestorHold>,
}

pub(super) struct QuiescedIngestorHold {
    pub(super) ingestor: IngestorName,
    pub(super) cause: IngestorQuiesceCause,
    pub(super) control: Arc<IngestorQuiesceControl>,
}

/// One node's quiesce accounting.
///
/// A drain reads these counts while work moves between the kinds of work the node holds, so each
/// total it reads is a counter of its own rather than a sum taken across several. A sum can miss an
/// item that is between two counters at the moment they are read, and a drain that misses the last
/// item reports a node holding no work while it still holds one.
#[derive(Debug, Default)]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "the retained quiesce owner counts each admitted or parked unit of work"
    )
)]
pub(super) struct NodeQuiesceCounters {
    /// Every work item this node holds in memory.
    outstanding: DrainCount,
    /// Everything in `outstanding` apart from messages parked on `REQUIRED WAIT` and outstanding
    /// force-flush obligations, which a local drain weighs on their own.
    admitted: DrainCount,
    /// Messages parked on `REQUIRED WAIT`, which a drain that ran out of time reports separately.
    parked: AtomicUsize,
    /// Force-flush obligations this node has not completed, reported the same way.
    force_flushes: AtomicUsize,
    /// Rows or records the node's processors hold until their time or their partner, which no
    /// drain or handoff waits for and a stop cuts.
    held: AtomicUsize,
    /// The node's branches whose WASM guest took input in since it was last asked to flush. A guest
    /// can keep that input where no other count shows it. The drain of a planned move waits for it,
    /// because the copy of a guest's state never holds it, and so does a swap that ends the unit.
    unflushed_guests: DrainCount,
    /// The node's branches that hold a record which waits for what only other input brings, while its
    /// source waits for the answer. Only the drain of a paused domain reads it, while the domain's
    /// units rest: one of them can have left that input. A record parked on `REQUIRED WAIT` waits like
    /// this too, and the domain's acknowledgement roots count it.
    waiting_records: AtomicUsize,
    /// The relay queues the node's tasks read. A queued batch is none of the node's work until the
    /// node takes it, and only the drain of a planned move tells one reader's backlog from another's.
    inputs: QuiesceInputs,
    /// How often work arrived where this node keeps it until a force flush releases it, while a
    /// drain observed this node's admitted work: when it entered a route's flush buffer, or what a
    /// processor collects or buffers for its routes, and when a batch the node took in from a relay
    /// left the node's hands. The second shows what no buffer here announces: a batch a reingestor
    /// or an emitter collects, the messages an emitter counts apart, and a row a WASM guest keeps.
    /// It only rises, and a drain that releases work with force flushes compares it across its
    /// flushes: work that arrived after its flush ran waits for another one, even when its arrival
    /// left every count of work where it was, as a batch an ingestor handed its route or a batch its
    /// relay handed a processor that had already taken the flush does. Work that arrived before the
    /// drain registered is in the work its first reading holds.
    buffered_admissions: AtomicU64,
}

/// What one publisher of processor depths contributes to its node's quiesce accounting.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct NodeQuiesceContribution {
    /// Work items the node has admitted and has to finish.
    admitted: usize,
    /// Messages parked on required materialized state.
    parked: usize,
    /// Rows or records a processor holds until their time or their partner; no drain or handoff
    /// waits for them, and only a stop's view and report read them.
    held: usize,
    /// WASM guests that took input in since they were last asked to flush, which only the drain of a
    /// planned move and a swap that ends their unit wait for.
    unflushed_guests: usize,
    /// Branches that hold a record which waits for what only other input brings.
    waiting_records: usize,
}

impl NodeQuiesceContribution {
    fn total(self) -> usize {
        self.admitted
            .checked_add(self.parked)
            .assured("both counts total work items this node already holds in memory")
    }
}

impl From<BranchQuiesceDepths> for NodeQuiesceContribution {
    fn from(depths: BranchQuiesceDepths) -> Self {
        Self {
            admitted: depths
                .collected_inputs
                .checked_add(depths.output_buffers)
                .assured("both counts total batches this processor already holds in memory"),
            parked: depths.pending_materialized,
            held: depths.held_rows,
            unflushed_guests: usize::from(depths.unflushed_guest),
            waiting_records: usize::from(depths.waiting_record),
        }
    }
}

impl NodeQuiesceCounters {
    pub(super) fn outstanding_work(&self) -> usize {
        self.outstanding.load(Ordering::Acquire)
    }

    /// The admitted work this node holds, apart from messages parked on `REQUIRED WAIT` and
    /// outstanding force-flush obligations, which a local drain weighs on their own.
    pub(super) fn admitted_work(&self) -> usize {
        self.admitted.load(Ordering::Acquire)
    }

    /// The admitted work this node holds, for an observation that has just read the intake as
    /// quiesced.
    ///
    /// An ingestor counts what it admits before it reads whether it may. Read-modify-writes of one
    /// count are totally ordered, and each reads what the one before it left. So what was counted
    /// before this read is in it, and what is counted after it acquires this read, observes the
    /// quiesce and is not admitted. A plain load would leave a gap: it may return a count from
    /// before an increment that preceded it, although that admission read the intake as still open.
    /// A drain that joins the count with [`DrainCount::synchronize`] once its side quiesced the
    /// intake has closed that gap, and reads [`Self::admitted_work`].
    pub(super) fn admitted_work_after_quiesce(&self) -> usize {
        self.admitted.read()
    }

    /// Messages this node holds parked on required materialized state.
    pub(super) fn parked_work(&self) -> usize {
        self.parked.load(Ordering::Acquire)
    }

    /// Rows or records this node's processors hold until their time or their partner.
    pub(super) fn held_rows(&self) -> usize {
        self.held.load(Ordering::Acquire)
    }

    /// Force-flush obligations this node has taken on and not completed.
    pub(super) fn force_flush_obligations(&self) -> usize {
        self.force_flushes.load(Ordering::Acquire)
    }

    /// The force-flush obligations this node has taken on and not completed, for an observation that
    /// has just told the node's units what becomes of them. A unit reads that as it begins the flush
    /// it owes, so an obligation this read misses belongs to a flush that sees it, for the reason
    /// [`Self::admitted_work_after_quiesce`] gives.
    pub(super) fn force_flush_obligations_after_quiesce(&self) -> usize {
        self.force_flushes.fetch_add(0, Ordering::AcqRel)
    }

    /// This node's branches whose WASM guest took input in since it was last asked to flush.
    pub(super) fn unflushed_guests(&self) -> usize {
        self.unflushed_guests.load(Ordering::Acquire)
    }

    /// The count of `unflushed_guests`, which wakes a drain registered with it when one is flushed or
    /// ends.
    pub(super) fn unflushed_guest_count(&self) -> &DrainCount {
        &self.unflushed_guests
    }

    /// Whether a branch of this node holds a record that waits for what only other input brings. The
    /// branch counts it before it lets go of the turn that left the record waiting.
    pub(super) fn holds_waiting_record(&self) -> bool {
        self.waiting_records.load(Ordering::Acquire) != 0
    }

    /// How often work arrived where this node keeps it until a force flush releases it, while a
    /// drain observed this node's admitted work.
    pub(super) fn buffered_admissions(&self) -> u64 {
        self.buffered_admissions.load(Ordering::Relaxed)
    }

    pub(super) fn outstanding_work_for(&self, purpose: EntityGatePurpose) -> usize {
        match purpose {
            EntityGatePurpose::OwnershipHandoff => self.work_before_a_copy(),
            // A partition change carries parked messages to the unit's next supervisor.
            EntityGatePurpose::PartitionChange => self.owed_flushes_and_admitted_work(),
            EntityGatePurpose::ModelAlteration | EntityGatePurpose::WasmStateReset(_) => {
                self.outstanding_work()
            }
        }
    }

    /// The flushes this node owes and the work it admitted. The flushes are read first: acquiring a
    /// completed one also observes the work it resumed from parking.
    fn owed_flushes_and_admitted_work(&self) -> usize {
        self.force_flush_obligations()
            .checked_add(self.admitted_work())
            .assured("both counts total work items this node already holds in memory")
    }

    /// The work a planned move waits for before it copies what this node's units save, and a swap
    /// before it ends them. Parked messages are none of it, since the unit's next owner gets them.
    ///
    /// A row goes from the node's hands to its guest, and a flush brings what the guest makes of it
    /// into a route's buffer, which is admitted work again. So the admitted work is read before the
    /// guests and once more after them. Whoever moves the row counts it at its next place before it
    /// leaves the last one, and each read acquires the update it reads, so one of the reads finds it.
    fn work_before_a_copy(&self) -> usize {
        let held = self
            .owed_flushes_and_admitted_work()
            .checked_add(self.unflushed_guests())
            .assured("every count totals items or branches this node already holds in memory");
        if held != 0 {
            return held;
        }
        self.admitted_work()
    }

    /// The count of `admitted_work`, which wakes a drain registered with it when work leaves.
    pub(super) fn admitted_count(&self) -> &DrainCount {
        &self.admitted
    }

    pub(super) fn drain_count(&self, purpose: EntityGatePurpose) -> &DrainCount {
        if purpose.keeps_parked_work() {
            &self.admitted
        } else {
            &self.outstanding
        }
    }

    /// Whether a drain waits for this node's work, so that whoever keeps some of it until a flush
    /// sends it on at once.
    pub(super) fn is_drain_observed(&self) -> bool {
        self.admitted.is_observed() || self.outstanding.is_observed()
    }

    /// Waits until no drain waits for this node's work. Every drain registers with the admitted
    /// work, whatever else it reads.
    pub(super) async fn undrained(&self) {
        self.admitted.unobserved().await;
    }

    /// Counts `items` of work this node has admitted.
    pub(super) fn admit(&self, items: usize) {
        self.outstanding.add(items);
        self.admitted.add(items);
    }

    /// Counts `items` of admitted work that entered a buffer a force flush releases. While a drain
    /// observes this node's admitted work, the arrival also counts in
    /// [`Self::buffered_admissions`] and wakes the drain: one whose flush ran before the work
    /// arrived flushes again.
    fn admit_buffered(&self, items: usize) {
        self.outstanding.add(items);
        self.admitted
            .add_announced(items, &self.buffered_admissions);
    }

    /// Withdraws `items` of admitted work this node has finished.
    pub(super) fn withdraw_admitted(&self, items: usize) {
        self.admitted.subtract(items);
        self.outstanding.subtract(items);
    }

    /// Withdraws one batch this node took in from a relay, once the node has put what it keeps of the
    /// batch where a force flush finds it. While a drain observes this node's admitted work, that
    /// counts in [`Self::buffered_admissions`] and wakes the drain like an entry in a buffer: no
    /// count shows a row a WASM guest keeps, and an emitter counts its messages apart.
    fn withdraw_taken_in(&self) {
        self.admitted
            .subtract_announced(1, &self.buffered_admissions);
        self.outstanding.subtract(1);
    }

    /// Parks `items` of admitted work on required materialized state, which leaves the node
    /// holding them and a local drain no longer waiting for them.
    fn park(&self, items: usize) {
        self.parked.fetch_add(items, Ordering::AcqRel);
        self.admitted.subtract(items);
    }

    /// Returns `items` parked on required materialized state to admitted work.
    fn resume(&self, items: usize) {
        self.admitted.add(items);
        self.parked.fetch_sub(items, Ordering::AcqRel);
    }

    /// Withdraws `items` this node parked on required materialized state and will not resume.
    fn withdraw_parked(&self, items: usize) {
        self.parked.fetch_sub(items, Ordering::AcqRel);
        self.outstanding.subtract(items);
    }

    /// Counts one force-flush obligation this node has taken on.
    pub(super) fn begin_force_flush_obligation(&self) {
        self.outstanding.add(1);
        self.force_flushes.fetch_add(1, Ordering::AcqRel);
    }

    /// Withdraws one force-flush obligation, answering how many this node held before it.
    pub(super) fn complete_force_flush_obligation(&self) -> usize {
        let held = self.force_flushes.fetch_sub(1, Ordering::AcqRel);
        self.outstanding.complete_flush();
        held
    }

    /// Replaces `previous` with `next` as one publisher's contribution to these counts.
    ///
    /// Every count that rises is raised before any count falls, so a drain that reads while the
    /// replacement is underway sees at least the work the publisher holds and never less.
    fn replace_contribution(
        &self,
        previous: NodeQuiesceContribution,
        next: NodeQuiesceContribution,
    ) {
        let held = previous.total();
        let holding = next.total();
        if holding > held {
            self.outstanding.add(holding - held);
        }
        if next.admitted > previous.admitted {
            // What a processor collects or buffers for its routes is released by a force flush.
            self.admitted
                .add_announced(next.admitted - previous.admitted, &self.buffered_admissions);
        }
        if next.unflushed_guests > previous.unflushed_guests {
            self.unflushed_guests
                .add(next.unflushed_guests - previous.unflushed_guests);
        }
        Self::raise(&self.parked, previous.parked, next.parked);
        Self::raise(
            &self.waiting_records,
            previous.waiting_records,
            next.waiting_records,
        );
        if previous.admitted > next.admitted {
            self.admitted.subtract(previous.admitted - next.admitted);
        }
        if previous.unflushed_guests > next.unflushed_guests {
            self.unflushed_guests
                .subtract(previous.unflushed_guests - next.unflushed_guests);
        }
        Self::lower(&self.parked, previous.parked, next.parked);
        Self::lower(
            &self.waiting_records,
            previous.waiting_records,
            next.waiting_records,
        );
        if held > holding {
            self.outstanding.subtract(held - holding);
        }
        Self::raise(&self.held, previous.held, next.held);
        Self::lower(&self.held, previous.held, next.held);
    }

    fn raise(count: &AtomicUsize, previous: usize, next: usize) {
        if next <= previous {
            return;
        }
        let rise = next
            .checked_sub(previous)
            .verified("the branch above returned unless next is above previous");
        count.fetch_add(rise, Ordering::AcqRel);
    }

    fn lower(count: &AtomicUsize, previous: usize, next: usize) {
        if next >= previous {
            return;
        }
        let fall = previous
            .checked_sub(next)
            .verified("the branch above returned unless next is below previous");
        count.fetch_sub(fall, Ordering::AcqRel);
    }
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "the retained quiesce owner counts each admitted or parked unit of work"
    )
)]
pub(super) struct NodeQuiesceWorkGuard {
    pub(super) counters: Arc<NodeQuiesceCounters>,
    pub(super) required_materialized_wait: bool,
    /// Whether the work is a batch the node took in from a relay, so that the end of this guard is
    /// the batch's arrival in whatever the node keeps until a flush.
    taken_in: bool,
}

impl NodeQuiesceWorkGuard {
    pub(super) fn begin(counters: Arc<NodeQuiesceCounters>) -> Self {
        counters.admit(1);
        Self {
            counters,
            required_materialized_wait: false,
            taken_in: false,
        }
    }

    /// The same work, which is a batch the node took in from a relay.
    pub(super) fn for_taken_in_batch(mut self) -> Self {
        self.taken_in = true;
        self
    }

    pub(super) fn park_for_required_materialized_state(&mut self) {
        if self.required_materialized_wait {
            return;
        }
        self.counters.park(1);
        self.required_materialized_wait = true;
    }

    pub(super) fn resume_from_required_materialized_state(&mut self) {
        if !self.required_materialized_wait {
            return;
        }
        self.counters.resume(1);
        self.required_materialized_wait = false;
    }
}

impl Drop for NodeQuiesceWorkGuard {
    fn drop(&mut self) {
        if self.required_materialized_wait {
            self.counters.withdraw_parked(1);
            return;
        }
        if self.taken_in {
            self.counters.withdraw_taken_in();
            return;
        }
        self.counters.withdraw_admitted(1);
    }
}

/// Publishes the depth of one task's output buffers into its node's quiesce accounting.
///
/// A batch that a node has accepted but not yet released to its destination is work that node
/// holds in memory, so an entity gate or an ownership handoff has to be able to see it. The gauge
/// owns the count it contributed, so dropping the task that owns the buffers withdraws exactly
/// that contribution and nothing else.
pub(super) struct OutputBufferQuiesceGauge {
    counters: Arc<NodeQuiesceCounters>,
    output_buffers: usize,
}

impl OutputBufferQuiesceGauge {
    pub(super) fn new(counters: Arc<NodeQuiesceCounters>) -> Self {
        Self {
            counters,
            output_buffers: 0,
        }
    }

    pub(super) fn counters(&self) -> Arc<NodeQuiesceCounters> {
        self.counters.clone()
    }

    pub(super) fn add_batch(&mut self) {
        self.output_buffers = self
            .output_buffers
            .checked_add(1)
            .assured("the count cannot exceed the batches this task holds in memory");
        self.counters.admit_buffered(1);
    }

    pub(super) fn remove_batches(&mut self, count: usize) {
        self.output_buffers = self
            .output_buffers
            .checked_sub(count)
            .verified("only batches counted when they entered this buffer can be removed");
        self.counters.withdraw_admitted(count);
    }
}

impl Drop for OutputBufferQuiesceGauge {
    fn drop(&mut self) {
        self.counters.withdraw_admitted(self.output_buffers);
    }
}

pub(super) struct BranchQuiesceGauges {
    counters: Arc<NodeQuiesceCounters>,
    published: NodeQuiesceContribution,
}

/// The depths a processor contributes to its node's quiesce accounting, read together so one
/// observation reports a single consistent view of the processor.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct BranchQuiesceDepths {
    pub(super) collected_inputs: usize,
    pub(super) pending_materialized: usize,
    pub(super) output_buffers: usize,
    /// Rows a reorderer holds until their time, records a correlator holds until their partner,
    /// or rows a window retains whose acknowledgements stay pending, which no drain waits for and
    /// a stop cuts.
    pub(super) held_rows: usize,
    /// Whether the processor's WASM guest took input in since it was last asked to flush. It can
    /// keep those rows where no other depth shows them, and only the drain of a planned move waits
    /// until it was asked again.
    pub(super) unflushed_guest: bool,
    /// Whether the processor holds a record that waits for what only other input brings, while its
    /// source waits for the answer. A paused domain's units rest only while no branch holds one.
    pub(super) waiting_record: bool,
}

impl BranchQuiesceGauges {
    pub(super) fn new(counters: Arc<NodeQuiesceCounters>) -> Self {
        Self {
            counters,
            published: NodeQuiesceContribution::default(),
        }
    }

    /// Publishes what the branch's `processor` holds, in a unit on `course`.
    pub(super) fn observe(
        &mut self,
        branch: &BranchRuntime,
        processor: &ModelName,
        course: UnitCourse,
    ) {
        let depths = match branch.processors.get(processor) {
            Some(processor) => BranchQuiesceDepths {
                collected_inputs: processor
                    .input_collectors
                    .values()
                    .map(|collector| collector.pending_len())
                    .sum(),
                pending_materialized: processor.pending_materialized.len(),
                output_buffers: processor
                    .operation
                    .output_routes()
                    .routes
                    .iter()
                    .map(|output| output.pending.len())
                    .sum(),
                held_rows: processor.operation.held_rows(),
                unflushed_guest: processor.operation.has_unflushed_guest(),
                waiting_record: processor.operation.holds_waiting_record(course),
            },
            None => BranchQuiesceDepths::default(),
        };
        self.publish(depths);
    }

    /// Whether the branch held nothing when its last event ended: no batch it has to finish, no
    /// message parked on required materialized state, and no row that waits for its time or its
    /// partner.
    pub(super) fn holds_nothing(&self) -> bool {
        self.published.total() == 0 && self.published.held == 0
    }

    /// Replaces this processor's contribution to its node's quiesce accounting with `depths`.
    ///
    /// The depths are published together because a batch that left an input collector for an
    /// output buffer is admitted work throughout the move, and one that left for the materialized
    /// queue is work the node holds throughout it. Publishing each depth on its own would open a
    /// gap in the totals a drain reads.
    pub(super) fn publish(&mut self, depths: BranchQuiesceDepths) {
        let publishing = NodeQuiesceContribution::from(depths);
        self.counters
            .replace_contribution(self.published, publishing);
        self.published = publishing;
    }
}

impl Drop for BranchQuiesceGauges {
    fn drop(&mut self) {
        self.counters
            .replace_contribution(self.published, NodeQuiesceContribution::default());
    }
}

impl EntityGateHold {
    pub(super) async fn wait_quiescent(&mut self) -> bool {
        for gate in &mut self.gates {
            nervix_primitives::task::consume_budget().await;
            if !gate.wait_quiescent().await {
                return false;
            }
        }
        true
    }

    pub(in crate::runtime) fn release(mut self) {
        self.release_all();
    }

    pub(super) fn release_all(&mut self) {
        self.gates.clear();
        self.branch_gates.clear();
    }

    /// Takes over every lease `phase` holds, so this hold releases them with its own.
    fn absorb(&mut self, mut phase: Self) {
        self.gates.append(&mut phase.gates);
        self.branch_gates.append(&mut phase.branch_gates);
    }
}

impl Drop for EntityGateHold {
    fn drop(&mut self) {
        self.release_all();
    }
}

/// Watches one entity's ownership-handoff freeze for a task that must not publish while it is held.
///
/// The watch registers for the next freeze change before it reads the freeze, because a release
/// that lands between a read and a registration wakes nothing: the waiter did not exist yet. A task
/// that missed one keeps a stale freeze, and a stale freeze disables exactly the arms that would
/// wake it again, so its force-flush obligation can outlive the handoff that raised it.
/// Coordination owners mutate only on handoff engagement, copy and release. Tasks retain this slot.
#[derive(Debug)]
pub(in crate::runtime) struct OwnershipHandoffFreezeState {
    /// The moves that freeze the unit, each with how far it has come with it.
    published: ArcSwap<BTreeMap<GateOperation, FrozenUnit>>,
    changed: Notify,
}

/// How far a move has come with a unit it froze.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FrozenUnit {
    /// The unit starts no work of its own, and its state can be copied.
    Drained,
    /// The unit's state was copied for its next owner. An owner that answers other nodes, as a
    /// parametrizer partition's does, rests from here on: a move holds back no relay for it.
    Copied,
}

impl Default for OwnershipHandoffFreezeState {
    fn default() -> Self {
        Self {
            published: ArcSwap::from_pointee(BTreeMap::new()),
            changed: Notify::new(),
        }
    }
}

impl OwnershipHandoffFreezeState {
    /// The freeze of `unit` on this node. It stays the same for as long as this node knows the
    /// unit's domain, whatever moves the unit and whatever runs it.
    pub(in crate::runtime) fn of_unit(runtime: &Runtime, unit: DomainNodeUnitRef) -> Arc<Self> {
        runtime
            .inner
            .frozen_ownership_handoff_entities
            .entry(unit)
            .or_default()
            .clone()
    }

    pub(in crate::runtime) fn insert(&self, held_for: GateOperation) {
        if self.published.load().contains_key(&held_for) {
            return;
        }
        let preceding = self.published.rcu(|current| {
            if current.contains_key(&held_for) {
                return current.clone();
            }
            let mut moves = (**current).clone();
            moves.insert(held_for.clone(), FrozenUnit::Drained);
            StdArc::new(moves)
        });
        if !preceding.contains_key(&held_for) {
            self.changed.notify_waiters();
        }
    }

    /// Records that the move `held_for` copied the unit's state for its next owner. Answers
    /// whether the move still freezes the unit: one that ended has nothing to copy it for.
    #[must_use]
    pub(in crate::runtime) fn mark_copied(&self, held_for: &GateOperation) -> bool {
        let preceding = self.published.rcu(|current| match current.get(held_for) {
            Some(FrozenUnit::Drained) => {
                let mut moves = (**current).clone();
                moves.insert(held_for.clone(), FrozenUnit::Copied);
                StdArc::new(moves)
            }
            Some(FrozenUnit::Copied) | None => current.clone(),
        });
        match preceding.get(held_for) {
            Some(FrozenUnit::Drained) => {
                self.changed.notify_waiters();
                true
            }
            Some(FrozenUnit::Copied) => true,
            None => false,
        }
    }

    pub(in crate::runtime) fn remove(&self, held_for: &GateOperation) {
        if !self.published.load().contains_key(held_for) {
            return;
        }
        let preceding = self.published.rcu(|current| {
            if !current.contains_key(held_for) {
                return current.clone();
            }
            let mut moves = (**current).clone();
            moves.remove(held_for);
            StdArc::new(moves)
        });
        if preceding.contains_key(held_for) {
            self.changed.notify_waiters();
        }
    }

    pub(in crate::runtime) fn is_frozen(&self) -> bool {
        !self.published.load().is_empty()
    }

    pub(in crate::runtime) fn contains(&self, held_for: &GateOperation) -> bool {
        self.published.load().contains_key(held_for)
    }

    /// Whether a move copied the unit's state for its next owner and has not ended.
    pub(in crate::runtime) fn is_copied(&self) -> bool {
        self.published
            .load()
            .values()
            .any(|unit| *unit == FrozenUnit::Copied)
    }
}

#[derive(Clone)]
pub(in crate::runtime) struct OwnershipHandoffFreezeWatch {
    state: Arc<OwnershipHandoffFreezeState>,
}

/// One observation of an entity's ownership-handoff freeze, with the wait that outlives it.
pub(in crate::runtime) struct OwnershipHandoffFreeze<'watch> {
    frozen: bool,
    changed: nervix_primitives::sync::futures::Notified<'watch>,
}

impl OwnershipHandoffFreezeWatch {
    #[cfg(any(test, feature = "benchmarks"))]
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "resolve the entity freeze watch before admitted execution"
        )
    )]
    pub(in crate::runtime) fn new(runtime: &Runtime, entity: DomainNodeRef) -> Self {
        Self::for_unit(runtime, DomainNodeUnitRef::single(entity))
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "resolve the exact unit freeze watch before admitted execution"
        )
    )]
    pub(in crate::runtime) fn for_unit(runtime: &Runtime, unit: DomainNodeUnitRef) -> Self {
        Self::over(OwnershipHandoffFreezeState::of_unit(runtime, unit))
    }

    fn over(state: Arc<OwnershipHandoffFreezeState>) -> Self {
        Self { state }
    }

    /// Counts work the unit starts by itself, such as a timer that fell due, unless the unit is
    /// frozen. The count is raised before the freeze is read, and a drain that freezes the unit reads
    /// the count once more after it published the freeze, so one of the two sees the other.
    pub(in crate::runtime) fn begin_own_work(
        &self,
        counters: &Arc<NodeQuiesceCounters>,
    ) -> Option<NodeQuiesceWorkGuard> {
        let work = NodeQuiesceWorkGuard::begin(counters.clone());
        if self.state.is_frozen() {
            return None;
        }
        Some(work)
    }

    /// One observation of the entity's freeze, with its wait registered before the read.
    pub(in crate::runtime) fn observe(&self) -> OwnershipHandoffFreeze<'_> {
        let changed = self.state.changed.notified();
        let frozen = self.state.is_frozen();
        OwnershipHandoffFreeze { frozen, changed }
    }

    /// Waits until the unit is not frozen.
    pub(in crate::runtime) async fn thawed(&self) {
        loop {
            nervix_primitives::task::consume_budget().await;
            let freeze = self.observe();
            if !freeze.is_frozen() {
                return;
            }
            freeze.changed().await;
        }
    }
}

impl<'watch> OwnershipHandoffFreeze<'watch> {
    pub(in crate::runtime) fn is_frozen(&self) -> bool {
        self.frozen
    }

    /// The wait for the next freeze change, registered before the freeze above was read.
    pub(in crate::runtime) fn changed(self) -> nervix_primitives::sync::futures::Notified<'watch> {
        self.changed
    }
}

pub(super) struct DomainActivityGuard {
    /// The domain's count of active generators, which wakes a drain registered with it when a
    /// generator stops.
    pub(super) counter: Arc<DrainCount>,
    pub(super) active: bool,
}

impl DomainActivityGuard {
    pub(super) fn new(counter: Arc<DrainCount>) -> Self {
        Self {
            counter,
            active: false,
        }
    }

    pub(super) fn set_active(&mut self, active: bool) {
        if self.active == active {
            return;
        }
        if active {
            self.counter.add(1);
        } else {
            self.counter.subtract(1);
        }
        self.active = active;
    }
}

impl Drop for DomainActivityGuard {
    fn drop(&mut self) {
        self.set_active(false);
    }
}

#[derive(Debug, Default)]
struct ActiveDomainAlter {
    /// Created only on contention. The guard owns the sender until its entry is removed.
    released: Option<watch::Sender<()>>,
}

#[derive(Clone, Default)]
pub(super) struct DomainAlterations {
    active: Arc<DashMap<DomainName, ActiveDomainAlter, RandomState>>,
}

impl DomainAlterations {
    fn try_begin(&self, domain: &DomainName) -> Option<DomainAlterGuard> {
        match self.active.entry(domain.clone()) {
            nervix_primitives::collections::dash_map::Entry::Occupied(_) => None,
            nervix_primitives::collections::dash_map::Entry::Vacant(entry) => {
                entry.insert(ActiveDomainAlter::default());
                Some(DomainAlterGuard {
                    domain: domain.clone(),
                    alterations: self.clone(),
                })
            }
        }
    }

    async fn wait_for_release(&self, domain: &DomainName) {
        // Find the live guard and subscribe in its map entry. If it already left, the caller can
        // proceed immediately. The watch closes after the entry has been removed.
        let release = self.active.get_mut(domain).map(|mut active| {
            active
                .released
                .get_or_insert_with(|| watch::channel(()).0)
                .subscribe()
        });
        if let Some(mut release) = release {
            let _closed = release.changed().await;
        }
    }

    fn is_active(&self, domain: &DomainName) -> bool {
        self.active.contains_key(domain)
    }
}

pub(crate) struct DomainAlterGuard {
    domain: DomainName,
    alterations: DomainAlterations,
}

impl Drop for DomainAlterGuard {
    fn drop(&mut self) {
        drop(self.alterations.active.remove(&self.domain));
    }
}

impl Runtime {
    pub(crate) fn entity_pause_relays(
        &self,
        domain: &DomainName,
        targets: &EntityGateTargets,
    ) -> Vec<RelayName> {
        let Some(execution) = self.inner.executions.get(domain) else {
            return Vec::new();
        };
        let mut relays = targets
            .entities()
            .iter()
            .filter_map(|entity| execution.revision.nodes.get(entity))
            .flat_map(|node| node.gate_relays.iter().cloned())
            .collect::<Vec<_>>();
        relays.sort();
        relays.dedup();
        relays
    }

    /// Engages the whole-relay gate of every relay in `relays`, holding back what `hold` names.
    pub(in crate::runtime) fn engage_entity_gates(
        &self,
        domain: &DomainName,
        relays: &[RelayName],
        lease: EntityGateLease<'_>,
        hold: RelayDispatchGateHold,
    ) -> EntityGateHold {
        let EntityGateLease { deadline, reason } = lease;
        let mut gates = Vec::with_capacity(relays.len());
        for relay in relays {
            let key = DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, relay.clone());
            let Some(fanout) = self
                .inner
                .relay_boundary_fanouts
                .get(&key)
                .map(|fanout| fanout.clone())
            else {
                continue;
            };
            let gate = fanout.dispatch_gate();
            gates.push(Self::engage_relay_gate(gate, deadline, reason, hold));
        }
        EntityGateHold {
            gates,
            branch_gates: Vec::new(),
        }
    }

    /// Engages, for every relay in `relays`, the gate that a batch another node's owner routed here
    /// passes on its way to this node's runtime consumers. It holds back nothing else: neither
    /// producers nor what an owner here hands on.
    pub(in crate::runtime) fn engage_routed_gates(
        &self,
        domain: &DomainName,
        relays: &[RelayName],
        lease: EntityGateLease<'_>,
    ) -> EntityGateHold {
        let EntityGateLease { deadline, reason } = lease;
        let mut gates = Vec::with_capacity(relays.len());
        for relay in relays {
            let key = DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, relay.clone());
            let Some(fanout) = self
                .inner
                .relay_boundary_fanouts
                .get(&key)
                .map(|fanout| fanout.clone())
            else {
                continue;
            };
            gates.push(RelayDispatchGateLease::engage_producers(
                fanout.routed_gate().clone(),
                deadline,
                reason,
            ));
        }
        EntityGateHold {
            gates,
            branch_gates: Vec::new(),
        }
    }

    /// Ownership moves of partition units fence only those input partitions. A logical selection
    /// and an instance whose intake can produce every branch keep the whole-relay boundary.
    pub(in crate::runtime) fn engage_entity_unit_gates(
        &self,
        domain: &DomainName,
        relays: &[RelayName],
        targets: &EntityGateTargets,
        lease: EntityGateLease<'_>,
        hold: RelayDispatchGateHold,
    ) -> EntityGateHold {
        let EntityGateTargets::Units(_) = targets else {
            return self.engage_entity_gates(domain, relays, lease, hold);
        };
        let EntityGateLease { deadline, reason } = lease;
        let revision = self
            .inner
            .executions
            .get(domain)
            .map(|execution| execution.revision.clone());
        let mut gates = Vec::new();
        for relay in relays {
            let selected = Self::relay_partition_targets(revision.as_deref(), relay, targets);
            let key = DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, relay.clone());
            let Some(fanout) = self
                .inner
                .relay_boundary_fanouts
                .get(&key)
                .map(|fanout| fanout.clone())
            else {
                continue;
            };
            if let Some(selected) = selected {
                for unit in selected {
                    let gate = fanout
                        .unit_dispatch_gate(unit)
                        .verified("a partition has its own dispatch gate");
                    gates.push(Self::engage_relay_gate(gate, deadline, reason, hold));
                }
            } else {
                gates.push(Self::engage_relay_gate(
                    fanout.dispatch_gate(),
                    deadline,
                    reason,
                    hold,
                ));
            }
        }
        EntityGateHold {
            gates,
            branch_gates: Vec::new(),
        }
    }

    fn engage_relay_gate(
        gate: Arc<RelayDispatchGate>,
        deadline: Instant,
        reason: &str,
        hold: RelayDispatchGateHold,
    ) -> RelayDispatchGateLease {
        match hold {
            RelayDispatchGateHold::Producers => {
                RelayDispatchGateLease::engage_producers(gate, deadline, reason)
            }
            RelayDispatchGateHold::ProducersAndHandOn => {
                RelayDispatchGateLease::engage(gate, deadline, reason)
            }
            // Nothing is on its way through a hold of reads, so it has no fence to bound.
            RelayDispatchGateHold::StateReads => {
                RelayDispatchGateLease::engage_state_reads(gate, reason)
            }
        }
    }

    fn relay_partition_targets(
        revision: Option<&ExecutionRevision>,
        relay: &RelayName,
        targets: &EntityGateTargets,
    ) -> Option<BTreeSet<Unit>> {
        let EntityGateTargets::Units(members) = targets else {
            return None;
        };
        let mut selected = BTreeSet::new();
        for member in members {
            let affects = revision
                .and_then(|revision| revision.nodes.get(&member.node))
                .is_some_and(|node| node.gate_relays.contains(relay))
                || (member.node.kind == ModelKind::Relay
                    && member.node.identifier == ModelName::from(relay));
            if !affects {
                continue;
            }
            match member.unit.kind() {
                nervix_models::UnitKind::Partition(_) => {
                    selected.insert(member.unit);
                }
                nervix_models::UnitKind::Single | nervix_models::UnitKind::Instance(_) => {
                    return None;
                }
            }
        }
        (!selected.is_empty()).then_some(selected)
    }

    async fn engage_wasm_state_reset_gates(
        &self,
        domain: &DomainName,
        relays: &[RelayName],
        scope: WasmStateResetScope,
        deadline: Instant,
        reason: &str,
    ) -> Option<EntityGateHold> {
        let mut branch_gates = Vec::with_capacity(relays.len());
        for relay in relays {
            nervix_primitives::task::consume_budget().await;
            let key = DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, relay.clone());
            let Some(fanout) = self
                .inner
                .relay_boundary_fanouts
                .get(&key)
                .map(|fanout| fanout.clone())
            else {
                continue;
            };
            let gate = fanout
                .engage_branch_dispatch_gate(scope, deadline, reason)
                .await?;
            branch_gates.push(gate);
        }
        Some(EntityGateHold {
            gates: Vec::new(),
            branch_gates,
        })
    }

    pub(crate) async fn engage_entity_gate_operation(
        &self,
        held_for: &GateOperation,
        domain: &DomainName,
        relays: &[RelayName],
        targets: &EntityGateTargets,
        purpose: EntityGatePurpose,
        lease: EntityGateLease<'_>,
    ) -> Result<(), Report<EntityGateOperationError>> {
        let EntityGateLease { deadline, reason } = lease;
        // A stopped runtime has no domain left to fence, and the tasks that would keep a new
        // engagement were already waited for.
        if self.inner.entity_gate_tasks.is_stopping() {
            return Err(Report::new(EntityGateOperationError::RuntimeStopped {
                domain: domain.clone(),
            }));
        }
        let scope = EntityGateScope::new(domain, relays, targets, purpose);
        // The registry entry is decided and dropped before anything awaits, so no engagement holds
        // its shard while it waits.
        let existing = match self.inner.entity_gate_holds.entry(held_for.clone()) {
            nervix_primitives::collections::dash_map::Entry::Occupied(entry) => {
                let operation = entry.get().clone();
                match operation.scope().relation_to(&scope) {
                    // Another engagement of the same identity and scope, or of a phase the hold
                    // already covers, is a retry: it observes the operation, and moves nothing of
                    // it.
                    ScopeRelation::Same | ScopeRelation::EarlierPhase => {
                        if operation.has_ended() {
                            return Err(Report::new(EntityGateOperationError::LeaseEnded {
                                held_for: held_for.clone(),
                            }));
                        }
                        ExistingHold::Observed(operation)
                    }
                    ScopeRelation::LaterPhase => ExistingHold::Extended(operation),
                    ScopeRelation::Conflicting => {
                        return Err(Report::new(EntityGateOperationError::ScopeConflict {
                            held_for: held_for.clone(),
                        }));
                    }
                }
            }
            nervix_primitives::collections::dash_map::Entry::Vacant(entry) => {
                let operation = Arc::new(EntityGateOperation::new(scope.clone(), deadline));
                entry.insert(operation.clone());
                let runtime = self.clone();
                let held_for = held_for.clone();
                let reason = reason.to_string();
                let engagement = operation.clone();
                let engaged_scope = scope.clone();
                let stopping = self.inner.entity_gate_tasks.stopping();
                drop(self.inner.entity_gate_tasks.spawn(async move {
                    // What the domain runs on only for a hostname it gave up ends before a relay
                    // closes for a statement that rewires the domain. It ends whole, also when this
                    // runtime stops meanwhile.
                    match engaged_scope.purpose {
                        EntityGatePurpose::ModelAlteration | EntityGatePurpose::PartitionChange => {
                            runtime.end_released_ingestors(&engaged_scope.domain).await;
                        }
                        EntityGatePurpose::OwnershipHandoff
                        | EntityGatePurpose::WasmStateReset(_) => {}
                    }
                    let completion = runtime.clone().complete_entity_gate_engagement(
                        held_for.clone(),
                        engaged_scope,
                        deadline,
                        reason,
                        engagement.clone(),
                    );
                    nervix_primitives::select! {
                        biased;
                        _ = stopping.cancelled() => {
                            runtime.end_interrupted_entity_gate_engagement(&held_for, &engagement);
                        }
                        _ = completion => {}
                    }
                }));
                ExistingHold::Observed(operation)
            }
        };
        match existing {
            ExistingHold::Observed(operation) => operation.wait_until_held().await,
            ExistingHold::Extended(operation) => {
                self.extend_ownership_hold(held_for, &operation, scope, lease)
                    .await
            }
        }
    }

    /// Extends the hold `operation` keeps for a planned move by the move's next phase: fences the
    /// phase's relays, quiesces the ingestors among its units and asks the domain to flush, as the
    /// move's first phase did, once the hold of the phases before it is held.
    ///
    /// Phases are taken one at a time, so a repeated engagement of a phase waits for the one under
    /// way and then finds the hold already extended.
    async fn extend_ownership_hold(
        &self,
        held_for: &GateOperation,
        operation: &Arc<EntityGateOperation>,
        scope: EntityGateScope,
        lease: EntityGateLease<'_>,
    ) -> Result<(), Report<EntityGateOperationError>> {
        operation.wait_until_held().await?;
        let _extending = operation.extension.lock().await;
        let kept = operation.scope();
        match kept.relation_to(&scope) {
            ScopeRelation::Same | ScopeRelation::EarlierPhase => return Ok(()),
            ScopeRelation::LaterPhase => {}
            ScopeRelation::Conflicting => {
                return Err(Report::new(EntityGateOperationError::ScopeConflict {
                    held_for: held_for.clone(),
                }));
            }
        }
        if operation.has_ended() {
            return Err(Report::new(EntityGateOperationError::LeaseEnded {
                held_for: held_for.clone(),
            }));
        }
        let mut added_relays = Vec::new();
        for relay in scope.relays.iter() {
            if kept.relays.binary_search(relay).is_err() {
                added_relays.push(relay.clone());
            }
        }
        let mut gates = self.engage_entity_unit_gates(
            &scope.domain,
            &added_relays,
            &scope.targets,
            lease,
            RelayDispatchGateHold::Producers,
        );
        if !gates.wait_quiescent().await {
            gates.release();
            return Err(Report::new(EntityGateOperationError::RelayFenceDeadline {
                domain: scope.domain.clone(),
            }));
        }
        let quiesced_ingestors = self
            .quiesce_held_ingestors(
                &scope.domain,
                &scope.targets,
                Some(&kept.targets),
                IngestorQuiesceCause::OwnershipHandoff,
            )
            .await;
        let domain = scope.domain.clone();
        let phase = EntityAlterHoldPhase {
            gates,
            quiesced_ingestors,
        };
        if let Err(phase) = operation.extend(scope, phase) {
            let EntityAlterHoldPhase {
                gates,
                quiesced_ingestors,
            } = phase;
            // The hold this phase would have joined has ended, so the phase ends at once. It froze
            // nothing, so it names no unit whose freeze to lift.
            Self::release_entity_alter_hold(
                &self.inner.frozen_ownership_handoff_entities,
                &self.inner.handoff_releases,
                &domain,
                EntityAlterHold {
                    held_for: held_for.clone(),
                    gates,
                    targets: EntityGateTargets::Units(Vec::new()),
                    purpose: EntityGatePurpose::OwnershipHandoff,
                    quiesced_ingestors,
                },
            )
            .await;
            return Err(Report::new(EntityGateOperationError::LeaseEnded {
                held_for: held_for.clone(),
            }));
        }
        self.force_flush_domain(&domain);
        Ok(())
    }

    /// Quiesces the intake of every ingestor unit of `domain` among `targets`, apart from the units
    /// `already` names, which the hold quiesced when an earlier phase engaged them.
    async fn quiesce_held_ingestors(
        &self,
        domain: &DomainName,
        targets: &EntityGateTargets,
        already: Option<&EntityGateTargets>,
        cause: IngestorQuiesceCause,
    ) -> Vec<QuiescedIngestorHold> {
        let mut keys = Vec::new();
        for entry in self.inner.ingestors.iter() {
            let key = entry.key();
            if key.entity.domain != *domain {
                continue;
            }
            let unit = NodeUnitRef::new(key.entity.node.clone(), key.unit);
            if !targets.contains(&unit) {
                continue;
            }
            if let Some(already) = already
                && already.contains(&unit)
            {
                continue;
            }
            keys.push(key.clone());
        }
        let mut quiesced_ingestors = Vec::new();
        for key in &keys {
            nervix_primitives::task::consume_budget().await;
            let ingestor = IngestorName::from(key.entity.identifier());
            if let Some(control) = self.engage_ingestor_quiesce(domain, &ingestor, key.unit, cause)
            {
                quiesced_ingestors.push(QuiescedIngestorHold {
                    ingestor,
                    cause,
                    control,
                });
            }
        }
        quiesced_ingestors
    }

    /// Ends an engagement this runtime's stop interrupted before it was held. Dropping the
    /// unfinished engagement has already reopened the relays it fenced; its waiters now wake with
    /// the stop, and the exact operation leaves the registry, so no later request observes a hold
    /// that will never exist.
    fn end_interrupted_entity_gate_engagement(
        &self,
        held_for: &GateOperation,
        operation: &Arc<EntityGateOperation>,
    ) {
        operation.end_lease();
        operation.fail(EntityGateOperationError::RuntimeStopped {
            domain: operation.scope().domain.clone(),
        });
        self.inner
            .entity_gate_holds
            .remove_if(held_for, |_, current| Arc::ptr_eq(current, operation));
    }

    async fn complete_entity_gate_engagement(
        self,
        held_for: GateOperation,
        scope: EntityGateScope,
        deadline: Instant,
        reason: String,
        operation: Arc<EntityGateOperation>,
    ) {
        let domain = &scope.domain;
        let purpose = scope.purpose;
        let mut gates = match purpose {
            EntityGatePurpose::WasmStateReset(reset_scope) => {
                let Some(gates) = self
                    .engage_wasm_state_reset_gates(
                        domain,
                        &scope.relays,
                        reset_scope,
                        deadline,
                        &reason,
                    )
                    .await
                else {
                    operation.end_lease();
                    let failure = EntityGateOperationError::RelayFenceDeadline {
                        domain: domain.clone(),
                    };
                    operation.fail(failure);
                    self.inner
                        .entity_gate_holds
                        .remove_if(&held_for, |_, current| Arc::ptr_eq(current, &operation));
                    return;
                };
                gates
            }
            // A coordinated hold waits for the relays to empty before any node changes a route,
            // so it holds producers only: what the relays accepted goes on to its consumers.
            EntityGatePurpose::OwnershipHandoff => self.engage_entity_unit_gates(
                domain,
                &scope.relays,
                &scope.targets,
                EntityGateLease {
                    deadline,
                    reason: &reason,
                },
                RelayDispatchGateHold::Producers,
            ),
            EntityGatePurpose::ModelAlteration | EntityGatePurpose::PartitionChange => self
                .engage_entity_gates(
                    domain,
                    &scope.relays,
                    EntityGateLease {
                        deadline,
                        reason: &reason,
                    },
                    RelayDispatchGateHold::Producers,
                ),
        };
        if !gates.wait_quiescent().await {
            operation.end_lease();
            gates.release();
            let failure = EntityGateOperationError::RelayFenceDeadline {
                domain: domain.clone(),
            };
            operation.fail(failure);
            self.inner
                .entity_gate_holds
                .remove_if(&held_for, |_, current| Arc::ptr_eq(current, &operation));
            return;
        }
        let quiesce_cause = match purpose {
            EntityGatePurpose::ModelAlteration | EntityGatePurpose::PartitionChange => {
                IngestorQuiesceCause::EntityHold
            }
            EntityGatePurpose::OwnershipHandoff => IngestorQuiesceCause::OwnershipHandoff,
            EntityGatePurpose::WasmStateReset(_) => IngestorQuiesceCause::EntityHold,
        };
        let quiesced_ingestors = self
            .quiesce_held_ingestors(domain, &scope.targets, None, quiesce_cause)
            .await;
        let hold = EntityAlterHold {
            held_for: held_for.clone(),
            gates,
            targets: scope.targets.clone(),
            purpose,
            quiesced_ingestors,
        };
        if !matches!(purpose, EntityGatePurpose::WasmStateReset(_)) {
            self.force_flush_domain(domain);
        }
        if purpose == EntityGatePurpose::OwnershipHandoff {
            self.inner
                .fault_injection
                .pause_ownership_handoff_flush_if_armed(domain)
                .await;
        }
        if !operation.lease_runs_at(Instant::now()) {
            operation.end_lease();
            Self::release_entity_alter_hold(
                &self.inner.frozen_ownership_handoff_entities,
                &self.inner.handoff_releases,
                domain,
                hold,
            )
            .await;
            let failure = EntityGateOperationError::EngagementExpired {
                domain: domain.clone(),
            };
            operation.fail(failure);
            self.inner
                .entity_gate_holds
                .remove_if(&held_for, |_, current| Arc::ptr_eq(current, &operation));
            return;
        }
        operation.complete(hold);
        let stopping = self.inner.entity_gate_tasks.stopping();
        let entity_gate_holds = self.inner.entity_gate_holds.clone();
        let frozen_ownership_handoff_entities =
            self.inner.frozen_ownership_handoff_entities.clone();
        let handoff_releases = self.inner.handoff_releases.clone();
        let expiring_operation = operation.clone();
        // The hold ends once it is released, at the deadline it reaches before its coordinator took
        // it up, or with this runtime when the node stops first.
        drop(self.inner.entity_gate_tasks.spawn(async move {
            nervix_primitives::select! {
                biased;
                _ = stopping.cancelled() => {
                    expiring_operation.end_lease();
                    debug!(
                        domain = expiring_operation.scope().domain.as_str(),
                        %held_for,
                        "entity gate lease ended with its runtime"
                    );
                }
                () = expiring_operation.run_lease_to_its_end() => {
                    debug!(
                        domain = expiring_operation.scope().domain.as_str(),
                        %held_for,
                        "entity gate lease reached its end"
                    );
                }
            }
            Self::release_entity_gate_operation_from_state(
                &entity_gate_holds,
                &frozen_ownership_handoff_entities,
                &handoff_releases,
                &held_for,
                &expiring_operation,
            )
            .await;
        }));
    }

    /// Publishes the capture freeze only after this participant's affected work has drained.
    /// The caller already owns closed intake and boundary gates, and every participant handed on
    /// what it held, so nothing reaches the units any more from outside this node.
    ///
    /// A unit can still start work of its own, when a timer falls due. It counts that work before it
    /// looks at its freeze, and this drain updates the same count after it published the freeze. So
    /// either the readings that follow show the work, or the unit saw the freeze and left the timer
    /// alone. What the work sends on can be meant for another unit this hold has just frozen, so a
    /// second reading that finds any lifts the freeze again and the drain goes on.
    pub(in crate::runtime) fn freeze_drained_ownership_handoff(
        &self,
        held_for: &GateOperation,
        domain: &DomainName,
        relays: &[RelayName],
        targets: &EntityGateTargets,
    ) -> EntityDrainStatus {
        let purpose = EntityGatePurpose::OwnershipHandoff;
        let status = self.entity_drain_status(domain, relays, targets, purpose);
        if !status.is_drained() {
            return status;
        }
        let units = self.entity_gate_units(domain, targets);
        let mut freezes = Vec::with_capacity(units.len());
        for member in units {
            let key = DomainNodeUnitRef::new(member.node.in_domain(domain), member.unit);
            let freeze = self
                .inner
                .frozen_ownership_handoff_entities
                .entry(key.clone())
                .or_default()
                .clone();
            freeze.insert(held_for.clone());
            freezes.push(freeze);
            if let Some(counters) = self.inner.node_quiesce_counters.get(&key) {
                counters.admitted.synchronize();
            }
        }
        let status = self.entity_drain_status(domain, relays, targets, purpose);
        if !status.is_drained() {
            for freeze in &freezes {
                freeze.remove(held_for);
            }
        }
        status
    }

    /// Takes one reading of `step` of the hold kept for `held_for` on this node.
    #[cfg(test)]
    pub(crate) fn entity_gate_operation_drain_status(
        &self,
        held_for: &GateOperation,
        domain: &DomainName,
        relays: &[RelayName],
        targets: &EntityGateTargets,
        purpose: EntityGatePurpose,
        step: EntityDrainStep,
    ) -> Result<EntityDrainStatus, Report<EntityGateOperationError>> {
        let requested_scope = EntityGateScope::new(domain, relays, targets, purpose);
        let Some(operation) = self.inner.entity_gate_holds.get(held_for) else {
            return Err(Report::new(EntityGateOperationError::NotHeld {
                held_for: held_for.clone(),
            }));
        };
        if !operation.scope_matches(&requested_scope) {
            return Err(Report::new(EntityGateOperationError::ScopeMismatch {
                held_for: held_for.clone(),
            }));
        }
        self.read_held_entity_gate(held_for, operation.value(), step)
    }

    /// What the relays a planned move's hold closed still have to hand on here, whatever the units
    /// that read them hold.
    fn closed_relay_drain_status(&self, scope: &EntityGateScope) -> EntityDrainStatus {
        let revision = self
            .inner
            .executions
            .get(&scope.domain)
            .map(|execution| execution.revision.clone());
        let closed = self.closed_move_relays(
            &scope.domain,
            &scope.relays,
            &scope.targets,
            revision.as_deref(),
        );
        EntityDrainStatus {
            buffered_relay_batches: closed.held(),
            node_work_items: 0,
            outstanding_acks: 0,
            emitter_publishing: Vec::new(),
        }
    }

    /// What this node's share of the hold `held_for` keeps still holds, as `step` of its drain
    /// counts it. The reading that finds a planned move's share settled freezes what the move takes
    /// from this node and takes the hold up.
    fn read_held_entity_gate(
        &self,
        held_for: &GateOperation,
        operation: &EntityGateOperation,
        step: EntityDrainStep,
    ) -> Result<EntityDrainStatus, Report<EntityGateOperationError>> {
        if !operation.is_held() {
            return Err(Report::new(
                EntityGateOperationError::EngagementIncomplete {
                    held_for: held_for.clone(),
                },
            ));
        }
        let scope = operation.scope();
        match step {
            EntityDrainStep::EmptyRelays => return Ok(self.closed_relay_drain_status(&scope)),
            EntityDrainStep::HandOn => {
                let mut status = self.entity_drain_status(
                    &scope.domain,
                    &scope.relays,
                    &scope.targets,
                    scope.purpose,
                );
                // Other nodes settle these, some of them only in a later step of the same hold.
                status.outstanding_acks = 0;
                return Ok(status);
            }
            EntityDrainStep::Settle => {}
        }
        // The caller keeps the exact operation registered while publishing its freeze. Its
        // release cannot remove the hold between this drained observation and capture readiness.
        let status = if scope.purpose == EntityGatePurpose::OwnershipHandoff {
            let status = self.freeze_drained_ownership_handoff(
                held_for,
                &scope.domain,
                &scope.relays,
                &scope.targets,
            );
            // The state may be captured from here on, so no deadline ends the hold any more. A hold
            // whose end won against this reading lifts its freeze with its release.
            if status.is_drained() && !operation.take_up() {
                return Err(Report::new(EntityGateOperationError::LeaseEnded {
                    held_for: held_for.clone(),
                }));
            }
            status
        } else {
            self.entity_drain_status(&scope.domain, &scope.relays, &scope.targets, scope.purpose)
        };
        Ok(status)
    }

    /// The holds planned moves keep on this node.
    pub(crate) fn ownership_holds(&self) -> Vec<OwnershipHold> {
        let mut holds = Vec::new();
        for entry in self.inner.entity_gate_holds.iter() {
            let scope = entry.value().scope();
            if scope.purpose == EntityGatePurpose::OwnershipHandoff {
                holds.push(OwnershipHold {
                    held_for: entry.key().clone(),
                    domain: scope.domain.clone(),
                    targets: scope.targets.clone(),
                });
            }
        }
        holds
    }

    /// Whether an operation keeps a gate in front of `unit` of `domain` on this node: a planned
    /// move, a change of the model or a WASM state reset. The operation is registered before it
    /// drains, so a unit that counts its work first and reads this afterwards starts nothing the
    /// drain does not see.
    pub(super) fn gates_unit(&self, domain: &DomainName, unit: &NodeUnitRef) -> bool {
        let mut holds = nervix_primitives::expect_lint!(
            nervix::sync_acquisition,
            "one offered key reads the operations that keep a gate on this node, at most twice \
             per expiry scan, and releases the map before it goes on",
            self.inner.entity_gate_holds.iter()
        );
        holds.any(|entry| {
            let scope = entry.value().scope();
            scope.domain == *domain && scope.targets.contains(unit)
        })
    }

    /// The hold the planned move of `held_for` keeps on this node, when it keeps one.
    pub(crate) fn ownership_hold(&self, held_for: &GateOperation) -> Option<OwnershipHold> {
        let operation = self.inner.entity_gate_holds.get(held_for)?;
        let scope = operation.scope();
        if scope.purpose != EntityGatePurpose::OwnershipHandoff {
            return None;
        }
        Some(OwnershipHold {
            held_for: held_for.clone(),
            domain: scope.domain.clone(),
            targets: scope.targets.clone(),
        })
    }

    /// Resolves once no operation holds `unit` on this node: no change of the graph that replaces
    /// the unit, and no planned move of it.
    ///
    /// Such an operation drains the unit once. What it does to the unit after that, the unit's own
    /// counts no longer show, so work that must not meet it waits for the end of the hold.
    pub(in crate::runtime) async fn until_no_operation_holds(&self, unit: &DomainNodeUnitRef) {
        loop {
            nervix_primitives::task::consume_budget().await;
            let Some(operation) = self.operation_holding(unit) else {
                return;
            };
            operation.wait_until_ended().await;
        }
    }

    /// Whether an operation holds `unit` on this node.
    ///
    /// A hold is registered before anything reads the counts of its units. So work that was counted
    /// before this read finds no hold is seen by the drain of every hold that follows.
    pub(in crate::runtime) fn is_held_by_an_operation(&self, unit: &DomainNodeUnitRef) -> bool {
        self.operation_holding(unit).is_some()
    }

    /// An operation that holds `unit` on this node, if one does.
    fn operation_holding(&self, unit: &DomainNodeUnitRef) -> Option<Arc<EntityGateOperation>> {
        self.operation_over(unit, |_| true)
    }

    /// An operation that holds `unit` on this node and whose scope `applies` accepts, if one does.
    /// A node has one hold for each change, each planned move and each WASM state reset in flight
    /// that it takes part in, and none of them reads this on the path of a message.
    fn operation_over(
        &self,
        unit: &DomainNodeUnitRef,
        applies: impl Fn(&EntityGateScope) -> bool,
    ) -> Option<Arc<EntityGateOperation>> {
        let member = NodeUnitRef::new(unit.entity.node.clone(), unit.unit);
        for entry in self.inner.entity_gate_holds.iter() {
            let operation = entry.value();
            let scope = operation.scope();
            // A hold whose lease ended is on its way out of the registry and holds nothing up.
            if scope.domain == unit.entity.domain
                && scope.targets.contains(&member)
                && applies(&scope)
                && !operation.has_ended()
            {
                return Some(operation.clone());
            }
        }
        None
    }

    /// Asks for the end of the hold `held_for` keeps on this node, which lasts until
    /// [`Self::release_entity_gate_operation`]. Answers whether this call asked for it, rather than
    /// one before it.
    pub(crate) fn begin_ownership_hold_end(&self, held_for: &GateOperation) -> bool {
        let Some(operation) = self.inner.entity_gate_holds.get(held_for) else {
            return false;
        };
        operation.begin_end()
    }

    /// Where this node's execution of `domain` runs each unit `targets` names, or nothing when this
    /// node has no execution of the domain.
    pub(crate) fn running_unit_owners(
        &self,
        domain: &DomainName,
        targets: &EntityGateTargets,
    ) -> Option<BTreeMap<NodeUnitRef, Option<ClusterNodeName>>> {
        let revision = {
            let execution = self.inner.executions.get(domain)?;
            execution.revision.clone()
        };
        Some(revision.unit_owners(targets))
    }

    pub(crate) fn entity_gate_operation_owns_unit(
        &self,
        held_for: &GateOperation,
        domain: &DomainName,
        member: &NodeUnitRef,
        purpose: EntityGatePurpose,
    ) -> bool {
        let Some(operation) = self.inner.entity_gate_holds.get(held_for) else {
            return false;
        };
        let scope = operation.scope();
        operation.is_held()
            && &scope.domain == domain
            && scope.purpose == purpose
            && scope.targets.contains(member)
            && (purpose != EntityGatePurpose::OwnershipHandoff
                || self
                    .inner
                    .frozen_ownership_handoff_entities
                    .get(&DomainNodeUnitRef::new(
                        member.node.in_domain(domain),
                        member.unit,
                    ))
                    .is_some_and(|freeze| freeze.contains(held_for)))
    }

    fn entity_gate_units(
        &self,
        domain: &DomainName,
        targets: &EntityGateTargets,
    ) -> Vec<NodeUnitRef> {
        let entities = match targets {
            EntityGateTargets::Entities(entities) => entities,
            EntityGateTargets::Units(units) => return units.clone(),
        };
        let mut units = BTreeSet::new();
        if let Some(execution) = self.inner.executions.get(domain) {
            for entity in entities {
                if let Some(node) = execution.revision.nodes.get(entity) {
                    units.extend(
                        node.units
                            .keys()
                            .map(|unit| NodeUnitRef::new(entity.clone(), *unit)),
                    );
                }
            }
        }
        for key in self
            .inner
            .node_quiesce_counters
            .iter()
            .map(|entry| entry.key().clone())
            .chain(
                self.inner
                    .in_flight_by_ingestor
                    .iter()
                    .map(|entry| entry.key().clone()),
            )
            .chain(self.inner.ingestors.iter().map(|entry| entry.key().clone()))
        {
            if key.entity.domain == *domain && entities.contains(&key.entity.node) {
                units.insert(NodeUnitRef::new(key.entity.node, key.unit));
            }
        }
        for entry in self.inner.emitter_buffers.iter() {
            let key = entry.key();
            if key.entity.domain == *domain && entities.contains(&key.entity.node) {
                units.insert(NodeUnitRef::new(key.entity.node.clone(), key.unit));
            }
        }
        units.into_iter().collect()
    }

    pub(crate) async fn release_entity_gate_operation(
        &self,
        held_for: &GateOperation,
        domain: &DomainName,
    ) -> Result<(), Report<EntityGateOperationError>> {
        let Some(operation) = self
            .inner
            .entity_gate_holds
            .get(held_for)
            .map(|entry| entry.value().clone())
        else {
            return Ok(());
        };
        if &operation.scope().domain != domain {
            return Err(Report::new(EntityGateOperationError::DomainMismatch {
                held_for: held_for.clone(),
                actual: operation.scope().domain.clone(),
                requested: domain.clone(),
            }));
        }
        let entity_gate_holds = self.inner.entity_gate_holds.clone();
        let frozen_ownership_handoff_entities =
            self.inner.frozen_ownership_handoff_entities.clone();
        let handoff_releases = self.inner.handoff_releases.clone();
        let held_for = held_for.clone();
        let release = self.inner.entity_gate_tasks.spawn(async move {
            Self::release_entity_gate_operation_from_state(
                &entity_gate_holds,
                &frozen_ownership_handoff_entities,
                &handoff_releases,
                &held_for,
                &operation,
            )
            .await;
        });
        release.await.map_err(|cause| {
            Report::new(cause).change_context(EntityGateOperationError::ReleaseTaskTerminated)
        })?;
        Ok(())
    }

    async fn release_entity_gate_operation_from_state(
        entity_gate_holds: &DashMap<GateOperation, Arc<EntityGateOperation>, RandomState>,
        frozen_ownership_handoff_entities: &DashMap<
            DomainNodeUnitRef,
            Arc<OwnershipHandoffFreezeState>,
            RandomState,
        >,
        handoff_releases: &HandoffReleases,
        held_for: &GateOperation,
        expected_operation: &Arc<EntityGateOperation>,
    ) {
        // The pointer comparison binds this removal to the exact lease instance captured by its
        // deadline task. A delayed deadline cannot take a replacement out of the map.
        let removed = entity_gate_holds.remove_if(held_for, |_, current| {
            Arc::ptr_eq(current, expected_operation)
        });
        let Some((_, operation)) = removed else {
            return;
        };
        // The task that waits for the hold's end goes with it: a hold without a deadline would
        // otherwise keep that task until this node stops.
        operation.end_lease();
        let Some(hold) = operation.take_hold().await else {
            return;
        };
        Self::release_entity_alter_hold(
            frozen_ownership_handoff_entities,
            handoff_releases,
            &operation.scope().domain,
            hold,
        )
        .await;
    }

    /// Ends the freeze that the move `held_for` put on the units of `domain` that `targets`
    /// names, then wakes whoever waits for one of them, here or on another node.
    ///
    /// The freeze is lifted before the wakes, because a waiter that rereads a freeze this release
    /// has not lifted yet parks again on a change that has already happened.
    pub(in crate::runtime) fn lift_ownership_freeze(
        frozen_ownership_handoff_entities: &DashMap<
            DomainNodeUnitRef,
            Arc<OwnershipHandoffFreezeState>,
            RandomState,
        >,
        handoff_releases: &HandoffReleases,
        domain: &DomainName,
        targets: &EntityGateTargets,
        held_for: &GateOperation,
    ) {
        for entry in frozen_ownership_handoff_entities.iter() {
            if entry.key().entity.domain == *domain
                && targets.contains(&NodeUnitRef::new(
                    entry.key().entity.node.clone(),
                    entry.key().unit,
                ))
            {
                // Each retained entity slot publishes and wakes its own observers.
                entry.value().remove(held_for);
            }
        }
        handoff_releases.announce(HandoffRelease::HoldEnded);
    }

    async fn release_entity_alter_hold(
        frozen_ownership_handoff_entities: &DashMap<
            DomainNodeUnitRef,
            Arc<OwnershipHandoffFreezeState>,
            RandomState,
        >,
        handoff_releases: &HandoffReleases,
        domain: &DomainName,
        hold: EntityAlterHold,
    ) {
        if hold.purpose == EntityGatePurpose::OwnershipHandoff {
            Self::lift_ownership_freeze(
                frozen_ownership_handoff_entities,
                handoff_releases,
                domain,
                &hold.targets,
                &hold.held_for,
            );
        }
        for quiesced in &hold.quiesced_ingestors {
            nervix_primitives::task::consume_budget().await;
            // The hold can end between two copies of the ingestor, at its deadline for example. It
            // ends only the pause then: what the quiesce kept is the next copy's to deliver.
            quiesced.control.release(quiesced.cause);
            info!(
                domain = domain.as_str(),
                ingestor = quiesced.ingestor.as_str(),
                cause = quiesced.cause.as_str(),
                "ingestor left quiesce"
            );
        }
        hold.gates.release();
    }

    #[cfg(test)]
    pub(crate) fn entity_gate_operation_is_held(&self, held_for: &GateOperation) -> bool {
        self.inner
            .entity_gate_holds
            .get(held_for)
            .is_some_and(|operation| operation.is_held())
    }

    /// The work counters of `units` on this node, and after them those of their graph nodes as a
    /// whole. The task that buffers what a graph node's error arms send serves every unit of it and
    /// counts there. A row passes from the unit to that task, so the counts are read in this order.
    fn quiesce_counters_of(
        &self,
        domain: &DomainName,
        units: &[NodeUnitRef],
    ) -> Vec<Arc<NodeQuiesceCounters>> {
        let own = units
            .iter()
            .filter(|member| member.unit != Unit::SINGLE)
            .map(|member| DomainNodeUnitRef::new(member.node.in_domain(domain), member.unit));
        let whole = units
            .iter()
            .map(|member| DomainNodeUnitRef::single(member.node.in_domain(domain)));
        let mut taken = BTreeSet::new();
        let mut counters = Vec::new();
        for key in own.chain(whole) {
            if let Some(unit) = self.inner.node_quiesce_counters.get(&key)
                && taken.insert(key)
            {
                counters.push(unit.value().clone());
            }
        }
        counters
    }

    /// The quiesce controls of the ingestors among `units` that run on this node.
    fn ingestor_controls_of(
        &self,
        domain: &DomainName,
        units: &[NodeUnitRef],
    ) -> Vec<Arc<IngestorQuiesceControl>> {
        let mut controls = Vec::new();
        for member in units {
            if member.node.kind != ModelKind::Ingestor {
                continue;
            }
            let key = DomainNodeUnitRef::new(member.node.in_domain(domain), member.unit);
            if let Some(control) = self.inner.ingestor_quiescence.get(&key) {
                controls.push(control.value().clone());
            }
        }
        controls
    }

    /// The batches `relays` hold on this node, in transit and queued for any of their readers, in the
    /// partitions `targets` names units of.
    fn batches_held_by(
        &self,
        domain: &DomainName,
        relays: &[RelayName],
        targets: &EntityGateTargets,
        revision: Option<&ExecutionRevision>,
    ) -> usize {
        relays
            .iter()
            .filter_map(|relay| {
                let key = DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, relay.clone());
                let fanout = self.inner.relay_boundary_fanouts.get(&key)?;
                Some(
                    match Self::relay_partition_targets(revision, relay, targets) {
                        Some(units) => fanout.unit_outstanding_work_len(&units),
                        None => fanout.outstanding_work_len(),
                    },
                )
            })
            .sum()
    }

    pub(crate) fn entity_drain_status(
        &self,
        domain: &DomainName,
        relays: &[RelayName],
        targets: &EntityGateTargets,
        purpose: EntityGatePurpose,
    ) -> EntityDrainStatus {
        let revision = match targets {
            EntityGateTargets::Units(_) => self
                .inner
                .executions
                .get(domain)
                .map(|execution| execution.revision.clone()),
            EntityGateTargets::Entities(_) => None,
        };
        // A planned move follows the rows of its own units, also through the relays it leaves open.
        // Any other hold empties the relays it closed. The order of these reads is the order in which
        // a batch is counted: in its relay, in its reader's queue, then as the reader's work.
        let (moving, held_by_relays) = match purpose {
            EntityGatePurpose::OwnershipHandoff => {
                let moving = self.move_relays(domain, relays, targets, revision.as_deref());
                (moving, 0)
            }
            EntityGatePurpose::ModelAlteration
            | EntityGatePurpose::PartitionChange
            | EntityGatePurpose::WasmStateReset(_) => (
                MoveRelays::default(),
                self.batches_held_by(domain, relays, targets, revision.as_deref()),
            ),
        };
        let admissions = moving.admissions();
        let held_for_move = moving.held();
        let units = self.entity_gate_units(domain, targets);
        let queued = self.queued_for_moved_units(domain, &units, &moving);
        // What a read returns counts as its ingestor's work before the read ends, so the reads come
        // before that work.
        let finishing_reads = self
            .ingestor_controls_of(domain, &units)
            .iter()
            .map(|control| control.finishing_reads())
            .sum::<usize>();
        let counted_work = self
            .quiesce_counters_of(domain, &units)
            .iter()
            .map(|counters| counters.outstanding_work_for(purpose))
            .sum::<usize>();
        let emitter_messages = units
            .iter()
            .filter(|member| member.node.kind == ModelKind::Emitter)
            .filter_map(|member| {
                let key = DomainNodeUnitRef::new(member.node.in_domain(domain), member.unit);
                self.inner.emitter_buffers.get(&key)
            })
            .map(|messages| messages.held())
            .sum::<usize>();
        let node_work_items = finishing_reads
            .checked_add(counted_work)
            .and_then(|items| items.checked_add(emitter_messages))
            .assured("every count totals reads and work this node already holds in memory");
        let outstanding_acks = units
            .iter()
            .filter(|member| member.node.kind == ModelKind::Ingestor)
            .filter_map(|member| {
                self.inner
                    .in_flight_by_ingestor
                    .get(&DomainNodeUnitRef::new(
                        member.node.in_domain(domain),
                        member.unit,
                    ))
            })
            .map(|tracker| {
                if purpose.keeps_parked_work() {
                    tracker.outstanding_for_ownership_handoff()
                } else {
                    tracker.outstanding()
                }
            })
            .sum();
        let mut emitter_publishing = Vec::new();
        for member in &units {
            if member.node.kind != ModelKind::Emitter {
                continue;
            }
            let key = DomainNodeUnitRef::new(member.node.in_domain(domain), member.unit);
            if let Some(status) = self.emitter_publishing_drain_status(&key) {
                emitter_publishing.push(status);
            }
        }
        emitter_publishing.sort_by(|left, right| {
            left.emitter
                .cmp(&right.emitter)
                .then(left.unit.cmp(&right.unit))
        });
        let buffered_relay_batches = [
            held_by_relays,
            held_for_move,
            queued,
            moving.admitting_since(&admissions),
        ]
        .iter()
        .sum();
        #[cfg(feature = "testing")]
        let buffered_relay_batches =
            if self
                .inner
                .remote_dispatcher
                .load()
                .as_deref()
                .is_some_and(|dispatcher| {
                    self.inner
                        .fault_injection
                        .report_no_owner_buffered_batches(domain, dispatcher.local_node_id())
                })
            {
                0
            } else {
                buffered_relay_batches
            };
        EntityDrainStatus {
            buffered_relay_batches,
            node_work_items,
            outstanding_acks,
            emitter_publishing,
        }
    }

    pub(super) fn emitter_publishing_drain_status(
        &self,
        key: &DomainNodeUnitRef,
    ) -> Option<EmitterPublishingDrainStatus> {
        let pending_messages = match self.inner.emitter_buffers.get(key) {
            Some(messages) => messages.held(),
            None => 0,
        };
        let awaiting_confirmation = self
            .inner
            .emitter_confirmation_waits
            .get(key)
            .is_some_and(|waits| waits.load(Ordering::Acquire) > 0);
        if awaiting_confirmation {
            return Some(EmitterPublishingDrainStatus {
                emitter: EmitterName::from(key.entity.identifier()),
                unit: key.unit,
                state: EmitterPublishingDrainState::AwaitingConfirmation,
                pending_messages,
                retry_backoff: None,
                retry_wait: None,
            });
        }
        let failure = self.inner.emitter_statuses.get(key)?.snapshot()?;
        let retry = failure.retry.as_ref()?;
        // A destination refusing writes as it is configured holds the drain the way an outage
        // does: the emitter retries until it is repaired or gives the work up.
        let state = match retry.kind {
            EmitterRetryKind::Infrastructure | EmitterRetryKind::Misconfigured => {
                EmitterPublishingDrainState::RetryingInfrastructure
            }
            EmitterRetryKind::Commit => EmitterPublishingDrainState::RetryingCommit,
        };
        Some(EmitterPublishingDrainStatus {
            emitter: EmitterName::from(key.entity.identifier()),
            unit: key.unit,
            state,
            pending_messages,
            retry_backoff: Some(retry.reconnect.backoff),
            retry_wait: Some(
                retry
                    .reconnect
                    .retry_at
                    .saturating_duration_since(Instant::now()),
            ),
        })
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "this operation installs or retires the exact retained task or branch \
                      lifetime"
        )
    )]
    pub(super) fn node_quiesce_counters(
        &self,
        domain: &DomainName,
        node: NodeRef,
    ) -> Arc<NodeQuiesceCounters> {
        self.unit_quiesce_counters(domain, NodeUnitRef::new(node, Unit::SINGLE))
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "task startup retains the exact unit counters before processing input"
        )
    )]
    pub(super) fn unit_quiesce_counters(
        &self,
        domain: &DomainName,
        member: NodeUnitRef,
    ) -> Arc<NodeQuiesceCounters> {
        self.inner
            .node_quiesce_counters
            .entry(DomainNodeUnitRef::new(
                member.node.in_domain(domain),
                member.unit,
            ))
            .or_insert_with(|| Arc::new(NodeQuiesceCounters::default()))
            .clone()
    }

    pub(crate) fn try_begin_domain_alter(&self, domain: &DomainName) -> Option<DomainAlterGuard> {
        self.inner.active_domain_alters.try_begin(domain)
    }

    /// Resolves when the domain's current alteration guard is released, or immediately if free.
    pub(crate) async fn wait_for_domain_alter_release(&self, domain: &DomainName) {
        self.inner
            .active_domain_alters
            .wait_for_release(domain)
            .await;
    }

    /// The scenario holds the real alteration guard independently of the cluster's mutation lease.
    #[cfg(feature = "testing")]
    pub(crate) fn hold_backup_alteration_guard_if_armed(&self, domain: &DomainName) {
        let injection = &self.inner.fault_injection;
        if !injection.backup_alteration_is_armed(domain) {
            return;
        }
        let Some(guard) = self.try_begin_domain_alter(domain) else {
            return;
        };
        let injection = injection.clone();
        let domain = domain.clone();
        nervix_primitives::task::spawn(async move {
            injection
                .pause_backup_cut_if_armed(
                    &domain,
                    crate::fault_injection::BackupCutBoundary::AlterationGuard,
                )
                .await;
            drop(guard);
            tracing::info!(%domain, "the test alteration released its guard");
        });
    }

    pub(crate) fn domain_alter_is_active(&self, domain: &DomainName) -> bool {
        self.inner.active_domain_alters.is_active(domain)
    }

    #[cfg(feature = "testing")]
    pub(crate) async fn pause_entity_gate_if_armed(&self, domain: &DomainName) {
        self.inner
            .fault_injection
            .pause_entity_gate_if_armed(domain)
            .await;
    }

    #[cfg(feature = "testing")]
    pub(crate) async fn pause_entity_gate_response_if_armed(
        &self,
        node: &ClusterNodeName,
        domain: &DomainName,
    ) {
        self.inner
            .fault_injection
            .pause_entity_gate_response_if_armed(node, domain)
            .await;
    }

    /// Whether a paused domain still waits for `ingestor`: until it stopped admitting, and then
    /// until the rows it took in left its open group. No acknowledgement root shows those rows
    /// before.
    fn ingestor_is_active(&self, ingestor: &DomainNodeUnitRef) -> bool {
        if !self.ingestor_has_stopped_admitting(ingestor) {
            return true;
        }
        match self.inner.node_quiesce_counters.get(ingestor) {
            Some(counters) => counters.admitted_work() != 0,
            None => false,
        }
    }

    pub(crate) fn domain_drain_status(&self, domain: &DomainName) -> DomainDrainStatus {
        let active_ingestors = self
            .inner
            .ingestors
            .iter()
            .filter(|entry| {
                &entry.key().entity.domain == domain && self.ingestor_is_active(entry.key())
            })
            .count();
        let active_generators = match self.inner.generator_activity_by_domain.get(domain) {
            Some(counter) => counter.load(Ordering::Acquire),
            None => 0,
        };
        let buffered_emitter_messages = self
            .inner
            .emitter_buffers
            .iter()
            .filter(|entry| &entry.key().entity.domain == domain)
            .map(|entry| entry.value().held())
            .sum();
        let mut publishing_keys = self
            .inner
            .emitter_confirmation_waits
            .iter()
            .filter(|entry| {
                &entry.key().entity.domain == domain && entry.value().load(Ordering::Acquire) > 0
            })
            .map(|entry| entry.key().clone())
            .collect::<HashSet<_>>();
        for entry in self.inner.emitter_statuses.iter() {
            if &entry.key().entity.domain == domain
                && let Some(failure) = entry.value().snapshot()
                && failure.retry.is_some()
            {
                publishing_keys.insert(entry.key().clone());
            }
        }
        let mut emitter_publishing = Vec::new();
        for key in publishing_keys {
            let pending_messages = match self.inner.emitter_buffers.get(&key) {
                Some(messages) => messages.held(),
                None => 0,
            };
            let awaiting_confirmation = self
                .inner
                .emitter_confirmation_waits
                .get(&key)
                .is_some_and(|waits| waits.load(Ordering::Acquire) > 0);
            if awaiting_confirmation {
                emitter_publishing.push(EmitterPublishingDrainStatus {
                    emitter: EmitterName::from(key.entity.identifier()),
                    unit: key.unit,
                    state: EmitterPublishingDrainState::AwaitingConfirmation,
                    pending_messages,
                    retry_backoff: None,
                    retry_wait: None,
                });
                continue;
            }
            let Some(status) = self.inner.emitter_statuses.get(&key) else {
                continue;
            };
            let Some(failure) = status.snapshot() else {
                continue;
            };
            let Some(retry) = failure.retry.as_ref() else {
                continue;
            };
            let state = match retry.kind {
                EmitterRetryKind::Infrastructure | EmitterRetryKind::Misconfigured => {
                    EmitterPublishingDrainState::RetryingInfrastructure
                }
                EmitterRetryKind::Commit => EmitterPublishingDrainState::RetryingCommit,
            };
            emitter_publishing.push(EmitterPublishingDrainStatus {
                emitter: EmitterName::from(key.entity.identifier()),
                unit: key.unit,
                state,
                pending_messages,
                retry_backoff: Some(retry.reconnect.backoff),
                retry_wait: Some(
                    retry
                        .reconnect
                        .retry_at
                        .saturating_duration_since(Instant::now()),
                ),
            });
        }
        emitter_publishing.sort_by(|left, right| {
            left.emitter
                .cmp(&right.emitter)
                .then(left.unit.cmp(&right.unit))
        });
        DomainDrainStatus {
            active_ingestors,
            active_generators,
            outstanding_acks: self.domain_outstanding_work(domain),
            buffered_emitter_messages,
            emitter_publishing,
            rest: None,
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "entity_gate_tests.rs"]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "entity_gate_shuttle_tests.rs"]
pub(in crate::runtime) mod shuttle_tests;
