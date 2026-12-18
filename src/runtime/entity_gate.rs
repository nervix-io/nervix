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

use nervix_primitives::sync::blocking::Mutex;

use super::*;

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
/// scope before it can reuse the completed hold, apart from a planned move's waves: a move's hold
/// grows by the relays and units of each wave it engages.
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
    /// It extends the hold by a planned move's next wave.
    Extended(Arc<EntityGateOperation>),
}

/// How a scope an engagement asks for relates to the scope a hold keeps.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ScopeRelation {
    /// The same scope: a repeated engagement, which observes the hold.
    Same,
    /// A planned move's earlier wave, which the hold already covers: a repeated engagement of that
    /// wave, which observes the hold.
    EarlierWave,
    /// A planned move's next wave, which extends the hold by the relays and units it adds.
    LaterWave,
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
    /// waves, and every wave of a move holds the units and relays of the waves before it.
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
            return ScopeRelation::EarlierWave;
        }
        if Self::covers(&requested.relays, asked, &self.relays, kept) {
            return ScopeRelation::LaterWave;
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
            Self::NotHeld { .. }
            | Self::ScopeConflict { .. }
            | Self::ScopeMismatch { .. }
            | Self::DomainMismatch { .. } => {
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
    /// What the hold keeps. A planned move's hold grows by the relays and units of each wave the
    /// move engages, and is never replaced by a smaller one.
    scope: ArcSwap<EntityGateScope>,
    state: Mutex<EntityGateOperationState>,
    state_changed: Notify,
    /// How long the hold may last, and who ends it.
    lease: Mutex<EntityGateLeaseState>,
    lease_changed: Notify,
    /// Taken while a planned move's next wave extends the hold, so a repeated engagement of that
    /// wave finds the hold extended and never fences the wave's relays a second time.
    extension: nervix_primitives::sync::Mutex<()>,
    /// The drained reading this node last took of a planned move's hold, which the coordinator's
    /// next round confirms.
    drained_reading: Mutex<Option<DrainedReading>>,
}

/// One drained reading of a planned move's hold: the coordinator's round that asked for it, and
/// the admission sequence of every relay the hold drains as the reading ended.
struct DrainedReading {
    round: u64,
    admissions: RelayAdmissions,
}

/// Whether a reading of a planned move's drain confirms the drained reading this node took in the
/// coordinator's previous round.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DrainConfirmation {
    /// The node read the hold drained in the previous round too, its units stayed frozen since,
    /// and none of the relays the hold drains admitted a batch in between: nothing moved on this
    /// node between the two readings.
    Confirmed,
    /// The node has no drained reading of the previous round, or a relay the hold drains admitted
    /// a batch since it.
    Unconfirmed,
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
            drained_reading: Mutex::new(None),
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

    fn scope_matches(&self, scope: &EntityGateScope) -> bool {
        *self.scope.load_full() == *scope
    }

    /// Adds a planned move's next wave to the hold: the relay gates it engaged, the ingestors it
    /// quiesced and the scope it now keeps. A hold that is no longer held, because it was released
    /// or its lease ended while the wave engaged, refuses the wave and hands it back, for the
    /// caller to release.
    fn extend(
        &self,
        scope: EntityGateScope,
        wave: EntityAlterHoldWave,
    ) -> Result<(), EntityAlterHoldWave> {
        {
            let mut state = self.state.lock();
            let EntityGateOperationState::Held(hold) = &mut *state else {
                return Err(wave);
            };
            let EntityAlterHoldWave {
                gates,
                quiesced_ingestors,
            } = wave;
            hold.gates.absorb(gates);
            hold.quiesced_ingestors.extend(quiesced_ingestors);
            hold.targets = scope.targets.clone();
            self.scope.store(StdArc::new(scope));
        }
        // What the previous wave read drained says nothing of the relays and units this wave adds.
        *self.drained_reading.lock() = None;
        Ok(())
    }

    /// Records a drained reading of the coordinator's `round`, and answers whether it confirms the
    /// drained reading of the round before: the units stayed frozen since that reading, because only
    /// a reading that is not drained lifts the freeze and every such reading forgets the drained
    /// one, so nothing moved on this node in between unless a relay the hold drains admitted a
    /// batch.
    fn confirm_drained_reading(
        &self,
        round: u64,
        admissions: RelayAdmissions,
    ) -> DrainConfirmation {
        let mut drained_reading = self.drained_reading.lock();
        let confirmation = match drained_reading.as_ref() {
            Some(previous)
                if previous.round.checked_add(1) == Some(round)
                    && admissions.relays_admitting_since(&previous.admissions) == 0 =>
            {
                DrainConfirmation::Confirmed
            }
            Some(_) | None => DrainConfirmation::Unconfirmed,
        };
        *drained_reading = Some(DrainedReading { round, admissions });
        confirmation
    }

    /// Forgets the drained reading, as a reading that found the hold not drained does.
    fn forget_drained_reading(&self) {
        *self.drained_reading.lock() = None;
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
        self.tracker.spawn(task)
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
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct EntityDrainStatus {
    pub(crate) buffered_relay_batches: usize,
    pub(crate) node_work_items: usize,
    pub(crate) outstanding_acks: usize,
    pub(crate) emitter_publishing: Vec<EmitterPublishingDrainStatus>,
    /// Relays the reading drains that admitted a batch while it read them. A batch that moved
    /// between two of the counts the reading took can be in neither, so a reading that saw a relay
    /// admit one is not drained.
    pub(crate) admitting_relays: usize,
    /// For a planned move's hold, whether this reading confirms the drained reading of the
    /// coordinator's previous round. Nothing for a hold one reading decides.
    pub(crate) confirmation: Option<DrainConfirmation>,
}

impl EntityDrainStatus {
    pub(in crate::runtime) fn is_drained(&self) -> bool {
        self.buffered_relay_batches == 0
            && self.node_work_items == 0
            && self.outstanding_acks == 0
            && self.admitting_relays == 0
    }
}

/// One reading of the drain a planned move's hold waits for on this node, with the admission
/// sequence of every relay the hold drains as the reading ended.
pub(in crate::runtime) struct OwnershipDrainReading {
    status: EntityDrainStatus,
    admissions: RelayAdmissions,
}

impl OwnershipDrainReading {
    #[cfg(test)]
    pub(in crate::runtime) fn is_drained(&self) -> bool {
        self.status.is_drained()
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

/// What one wave of a planned move adds to the hold it extends: the gates of the relays it adds and
/// the ingestors among the units it adds, quiesced.
pub(super) struct EntityAlterHoldWave {
    gates: EntityGateHold,
    quiesced_ingestors: Vec<QuiescedIngestorHold>,
}

pub(super) struct QuiescedIngestorHold {
    pub(super) unit: Unit,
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
    outstanding: AtomicUsize,
    /// Everything in `outstanding` apart from messages parked on `REQUIRED WAIT` and outstanding
    /// force-flush obligations, which a local drain weighs on their own.
    admitted: AtomicUsize,
    /// Messages parked on `REQUIRED WAIT`, which a drain that ran out of time reports separately.
    parked: AtomicUsize,
    /// Force-flush obligations this node has not completed, reported the same way.
    force_flushes: AtomicUsize,
    /// Rows or records the node's processors hold until their time or their partner, which no
    /// drain or handoff waits for and a stop cuts.
    held: AtomicUsize,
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

    pub(super) fn outstanding_work_for(&self, purpose: EntityGatePurpose) -> usize {
        if purpose.keeps_parked_work() {
            // A handoff carries parked messages to the destination, and a partition change to the
            // unit's next supervisor. Read flush obligations first: acquiring a completed flush
            // also observes work it resumed from parking.
            return self
                .force_flush_obligations()
                .checked_add(self.admitted_work())
                .assured("both counts total work items this node already holds in memory");
        }
        self.outstanding_work()
    }

    /// Counts `items` of work this node has admitted.
    pub(super) fn admit(&self, items: usize) {
        self.outstanding.fetch_add(items, Ordering::AcqRel);
        self.admitted.fetch_add(items, Ordering::AcqRel);
    }

    /// Withdraws `items` of admitted work this node has finished.
    pub(super) fn withdraw_admitted(&self, items: usize) {
        self.admitted.fetch_sub(items, Ordering::AcqRel);
        self.outstanding.fetch_sub(items, Ordering::AcqRel);
    }

    /// Parks `items` of admitted work on required materialized state, which leaves the node
    /// holding them and a local drain no longer waiting for them.
    fn park(&self, items: usize) {
        self.parked.fetch_add(items, Ordering::AcqRel);
        self.admitted.fetch_sub(items, Ordering::AcqRel);
    }

    /// Returns `items` parked on required materialized state to admitted work.
    fn resume(&self, items: usize) {
        self.admitted.fetch_add(items, Ordering::AcqRel);
        self.parked.fetch_sub(items, Ordering::AcqRel);
    }

    /// Withdraws `items` this node parked on required materialized state and will not resume.
    fn withdraw_parked(&self, items: usize) {
        self.parked.fetch_sub(items, Ordering::AcqRel);
        self.outstanding.fetch_sub(items, Ordering::AcqRel);
    }

    /// Counts one force-flush obligation this node has taken on.
    pub(super) fn begin_force_flush_obligation(&self) {
        self.outstanding.fetch_add(1, Ordering::AcqRel);
        self.force_flushes.fetch_add(1, Ordering::AcqRel);
    }

    /// Withdraws one force-flush obligation, answering how many this node held before it.
    pub(super) fn complete_force_flush_obligation(&self) -> usize {
        let held = self.force_flushes.fetch_sub(1, Ordering::AcqRel);
        self.outstanding.fetch_sub(1, Ordering::AcqRel);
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
        Self::raise(&self.outstanding, held, holding);
        Self::raise(&self.admitted, previous.admitted, next.admitted);
        Self::raise(&self.parked, previous.parked, next.parked);
        Self::lower(&self.admitted, previous.admitted, next.admitted);
        Self::lower(&self.parked, previous.parked, next.parked);
        Self::lower(&self.outstanding, held, holding);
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
}

impl NodeQuiesceWorkGuard {
    pub(super) fn begin(counters: Arc<NodeQuiesceCounters>) -> Self {
        counters.admit(1);
        Self {
            counters,
            required_materialized_wait: false,
        }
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
        self.counters.admit(1);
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

/// The three depths a processor contributes to its node's quiesce accounting, read together so
/// one observation reports a single consistent view of the processor.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct BranchQuiesceDepths {
    pub(super) collected_inputs: usize,
    pub(super) pending_materialized: usize,
    pub(super) output_buffers: usize,
    /// Rows a reorderer holds until their time, records a correlator holds until their partner,
    /// or rows a window retains whose acknowledgements stay pending, which no drain waits for and
    /// a stop cuts.
    pub(super) held_rows: usize,
}

impl BranchQuiesceGauges {
    pub(super) fn new(counters: Arc<NodeQuiesceCounters>) -> Self {
        Self {
            counters,
            published: NodeQuiesceContribution::default(),
        }
    }

    pub(super) fn observe(&mut self, branch: &BranchRuntime, processor: &ModelName) {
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
            },
            None => BranchQuiesceDepths::default(),
        };
        self.publish(depths);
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

    /// Takes over every lease `wave` holds, so this hold releases them with its own.
    fn absorb(&mut self, mut wave: Self) {
        self.gates.append(&mut wave.gates);
        self.branch_gates.append(&mut wave.branch_gates);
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
/// Coordination owners mutate only on handoff engagement and release. Tasks retain this slot.
#[derive(Debug)]
pub(in crate::runtime) struct OwnershipHandoffFreezeState {
    published: ArcSwap<BTreeSet<GateOperation>>,
    changed: Notify,
}

impl Default for OwnershipHandoffFreezeState {
    fn default() -> Self {
        Self {
            published: ArcSwap::from_pointee(BTreeSet::new()),
            changed: Notify::new(),
        }
    }
}

impl OwnershipHandoffFreezeState {
    pub(in crate::runtime) fn insert(&self, held_for: GateOperation) {
        if self.published.load().contains(&held_for) {
            return;
        }
        let preceding = self.published.rcu(|current| {
            if current.contains(&held_for) {
                return current.clone();
            }
            let mut owners = (**current).clone();
            owners.insert(held_for.clone());
            StdArc::new(owners)
        });
        if !preceding.contains(&held_for) {
            self.changed.notify_waiters();
        }
    }

    fn remove(&self, held_for: &GateOperation) {
        if !self.published.load().contains(held_for) {
            return;
        }
        let preceding = self.published.rcu(|current| {
            if !current.contains(held_for) {
                return current.clone();
            }
            let mut owners = (**current).clone();
            owners.remove(held_for);
            StdArc::new(owners)
        });
        if preceding.contains(held_for) {
            self.changed.notify_waiters();
        }
    }

    pub(in crate::runtime) fn is_frozen(&self) -> bool {
        !self.published.load().is_empty()
    }

    pub(in crate::runtime) fn contains(&self, held_for: &GateOperation) -> bool {
        self.published.load().contains(held_for)
    }
}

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
        let state = runtime
            .inner
            .frozen_ownership_handoff_entities
            .entry(unit)
            .or_default()
            .clone();
        Self::over(state)
    }

    fn over(state: Arc<OwnershipHandoffFreezeState>) -> Self {
        Self { state }
    }

    /// One observation of the entity's freeze, with its wait registered before the read.
    pub(in crate::runtime) fn observe(&self) -> OwnershipHandoffFreeze<'_> {
        let changed = self.state.changed.notified();
        let frozen = self.state.is_frozen();
        OwnershipHandoffFreeze { frozen, changed }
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
    pub(super) counter: Arc<AtomicUsize>,
    pub(super) active: bool,
}

impl DomainActivityGuard {
    pub(super) fn new(counter: Arc<AtomicUsize>) -> Self {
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
            self.counter.fetch_add(1, Ordering::AcqRel);
        } else {
            self.counter.fetch_sub(1, Ordering::AcqRel);
        }
        self.active = active;
    }
}

impl Drop for DomainActivityGuard {
    fn drop(&mut self) {
        self.set_active(false);
    }
}

#[derive(Debug, Clone)]
pub(super) struct ActiveDomainAlter;

pub(crate) struct DomainAlterGuard {
    pub(super) domain: DomainName,
    pub(super) active_domain_alters: Arc<DashMap<DomainName, ActiveDomainAlter, RandomState>>,
}

impl Drop for DomainAlterGuard {
    fn drop(&mut self) {
        self.active_domain_alters.remove(&self.domain);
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
                    // Another engagement of the same identity and scope, or of a wave the hold
                    // already covers, is a retry: it observes the operation, and moves nothing of
                    // it.
                    ScopeRelation::Same | ScopeRelation::EarlierWave => {
                        if operation.has_ended() {
                            return Err(Report::new(EntityGateOperationError::LeaseEnded {
                                held_for: held_for.clone(),
                            }));
                        }
                        ExistingHold::Observed(operation)
                    }
                    ScopeRelation::LaterWave => ExistingHold::Extended(operation),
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

    /// Extends the hold `operation` keeps for a planned move by the move's next wave: fences the
    /// wave's relays, quiesces the ingestors among its units and asks the domain to flush, as the
    /// move's first wave did, once the hold of the waves before it is held.
    ///
    /// Waves are taken one at a time, so a repeated engagement of a wave waits for the one under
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
            ScopeRelation::Same | ScopeRelation::EarlierWave => return Ok(()),
            ScopeRelation::LaterWave => {}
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
        let wave = EntityAlterHoldWave {
            gates,
            quiesced_ingestors,
        };
        if let Err(wave) = operation.extend(scope, wave) {
            let EntityAlterHoldWave {
                gates,
                quiesced_ingestors,
            } = wave;
            // The hold this wave would have joined has ended, so the wave ends at once. It froze
            // nothing, so it names no unit whose freeze to lift.
            Self::release_entity_alter_hold(
                &self.inner.ingestors,
                &self.inner.ingestor_quiescence,
                &self.inner.frozen_ownership_handoff_entities,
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
    /// `already` names, which the hold quiesced when an earlier wave engaged them.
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
                    unit: key.unit,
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
                &self.inner.ingestors,
                &self.inner.ingestor_quiescence,
                &self.inner.frozen_ownership_handoff_entities,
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
        let ingestors = self.inner.ingestors.clone();
        let ingestor_quiescence = self.inner.ingestor_quiescence.clone();
        let frozen_ownership_handoff_entities =
            self.inner.frozen_ownership_handoff_entities.clone();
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
                &ingestors,
                &ingestor_quiescence,
                &frozen_ownership_handoff_entities,
                &held_for,
                &expiring_operation,
            )
            .await;
        }));
    }

    /// Reads the drain of the planned move `held_for` on this node, freezing its units once the
    /// reading finds them drained, and lifting the freeze of a unit that holds work again.
    ///
    /// The reading counts what the move's held relays and the relays its units read hold, among
    /// them the relays only moved units write, which the hold leaves open so the work in them can
    /// drain. It reads those relays' admission sequences before and after everything else: a batch
    /// that moved between two counts while they were read entered a relay in between, so the
    /// reading is not drained.
    ///
    /// A frozen unit takes nothing more in, so work that reaches it after it froze, as a batch
    /// another node was still handing on does, stays put until the freeze is lifted. A reading that
    /// finds a unit holding work lifts this hold's freeze of that unit, which then takes the work
    /// in, and a later drained reading freezes it again. The caller already owns closed intake and
    /// boundary gates, so no new admission can race between a drained reading and its freeze.
    pub(in crate::runtime) fn freeze_drained_ownership_handoff(
        &self,
        held_for: &GateOperation,
        domain: &DomainName,
        relays: &[RelayName],
        targets: &EntityGateTargets,
    ) -> OwnershipDrainReading {
        let revision = self
            .inner
            .executions
            .get(domain)
            .map(|execution| execution.revision.clone());
        let drained_relays = self.ownership_drain_relays(domain, relays, targets);
        let before =
            self.drain_relay_admissions(domain, revision.as_deref(), &drained_relays, targets);
        let mut status =
            self.entity_drain_status(domain, relays, targets, EntityGatePurpose::OwnershipHandoff);
        let admissions =
            self.drain_relay_admissions(domain, revision.as_deref(), &drained_relays, targets);
        status.admitting_relays = admissions.relays_admitting_since(&before);
        if status.is_drained() {
            for member in self.entity_gate_units(domain, targets) {
                self.inner
                    .frozen_ownership_handoff_entities
                    .entry(DomainNodeUnitRef::new(
                        member.node.in_domain(domain),
                        member.unit,
                    ))
                    .or_default()
                    .insert(held_for.clone());
            }
        } else {
            self.lift_ownership_freeze_of_busy_units(held_for, domain, targets);
        }
        OwnershipDrainReading { status, admissions }
    }

    /// Lifts the freeze `held_for` keeps on each of its units on this node that holds work, so the
    /// unit takes that work in.
    fn lift_ownership_freeze_of_busy_units(
        &self,
        held_for: &GateOperation,
        domain: &DomainName,
        targets: &EntityGateTargets,
    ) {
        for member in self.entity_gate_units(domain, targets) {
            if self.unit_drain_work(domain, &member, EntityGatePurpose::OwnershipHandoff) == 0 {
                continue;
            }
            let key = DomainNodeUnitRef::new(member.node.in_domain(domain), member.unit);
            if let Some(freeze) = self.inner.frozen_ownership_handoff_entities.get(&key) {
                freeze.remove(held_for);
            }
        }
    }

    /// The relays a planned move's hold drains on this node: the relays it holds and every relay
    /// its units read, the relays only moved units write among them.
    fn ownership_drain_relays(
        &self,
        domain: &DomainName,
        relays: &[RelayName],
        targets: &EntityGateTargets,
    ) -> Vec<RelayName> {
        let mut drained = relays.to_vec();
        drained.extend(self.entity_pause_relays(domain, targets));
        drained.sort();
        drained.dedup();
        drained
    }

    /// The admission sequence of each relay in `relays` on this node, read for the units of
    /// `targets` that read it: the transit of each partition a moved unit reads, or the relay's
    /// whole transit.
    fn drain_relay_admissions(
        &self,
        domain: &DomainName,
        revision: Option<&ExecutionRevision>,
        relays: &[RelayName],
        targets: &EntityGateTargets,
    ) -> RelayAdmissions {
        let mut admissions = RelayAdmissions::default();
        for relay in relays {
            let key = DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, relay.clone());
            let Some(fanout) = self.inner.relay_boundary_fanouts.get(&key) else {
                continue;
            };
            match Self::relay_partition_targets(revision, relay, targets) {
                Some(units) => fanout.record_unit_admissions(&key, &units, &mut admissions),
                None => admissions.record(key.clone(), fanout.transit().clone()),
            }
        }
        admissions
    }

    /// Reads the drain of the hold kept for `held_for` on this node, for the coordinator's `round`
    /// of readings, which confirms a planned move's drained reading of the round before.
    pub(crate) fn entity_gate_operation_drain_status(
        &self,
        held_for: &GateOperation,
        domain: &DomainName,
        relays: &[RelayName],
        targets: &EntityGateTargets,
        purpose: EntityGatePurpose,
        round: u64,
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
        if !operation.is_held() {
            return Err(Report::new(
                EntityGateOperationError::EngagementIncomplete {
                    held_for: held_for.clone(),
                },
            ));
        }
        let scope = operation.scope();
        // Keep the exact operation registered while publishing its freeze. Its release cannot
        // remove the hold between this drained observation and capture readiness.
        let status = if scope.purpose == EntityGatePurpose::OwnershipHandoff {
            let OwnershipDrainReading {
                mut status,
                admissions,
            } = self.freeze_drained_ownership_handoff(
                held_for,
                &scope.domain,
                &scope.relays,
                &scope.targets,
            );
            if status.is_drained() {
                // The state may be captured from here on, so no deadline ends the hold any more.
                // A hold whose end won against this reading lifts its freeze with its release.
                if !operation.take_up() {
                    return Err(Report::new(EntityGateOperationError::LeaseEnded {
                        held_for: held_for.clone(),
                    }));
                }
                status.confirmation = Some(operation.confirm_drained_reading(round, admissions));
            } else {
                operation.forget_drained_reading();
                status.confirmation = Some(DrainConfirmation::Unconfirmed);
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
        let ingestors = self.inner.ingestors.clone();
        let ingestor_quiescence = self.inner.ingestor_quiescence.clone();
        let frozen_ownership_handoff_entities =
            self.inner.frozen_ownership_handoff_entities.clone();
        let held_for = held_for.clone();
        let release = self.inner.entity_gate_tasks.spawn(async move {
            Self::release_entity_gate_operation_from_state(
                &entity_gate_holds,
                &ingestors,
                &ingestor_quiescence,
                &frozen_ownership_handoff_entities,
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
        ingestors: &DashMap<DomainNodeUnitRef, IngestorRuntime, RandomState>,
        ingestor_quiescence: &DashMap<DomainNodeUnitRef, Arc<IngestorQuiesceControl>, RandomState>,
        frozen_ownership_handoff_entities: &DashMap<
            DomainNodeUnitRef,
            Arc<OwnershipHandoffFreezeState>,
            RandomState,
        >,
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
            ingestors,
            ingestor_quiescence,
            frozen_ownership_handoff_entities,
            &operation.scope().domain,
            hold,
        )
        .await;
    }

    async fn release_entity_alter_hold(
        ingestors: &DashMap<DomainNodeUnitRef, IngestorRuntime, RandomState>,
        ingestor_quiescence: &DashMap<DomainNodeUnitRef, Arc<IngestorQuiesceControl>, RandomState>,
        frozen_ownership_handoff_entities: &DashMap<
            DomainNodeUnitRef,
            Arc<OwnershipHandoffFreezeState>,
            RandomState,
        >,
        domain: &DomainName,
        hold: EntityAlterHold,
    ) {
        if hold.purpose == EntityGatePurpose::OwnershipHandoff {
            // The freeze is lifted before the wake, because a waiter that rereads a freeze this
            // release has not lifted yet parks again on a change that has already happened.
            for entry in frozen_ownership_handoff_entities.iter() {
                if entry.key().entity.domain == *domain
                    && hold.targets.contains(&NodeUnitRef::new(
                        entry.key().entity.node.clone(),
                        entry.key().unit,
                    ))
                {
                    entry.value().remove(&hold.held_for);
                }
            }
            // Each retained entity slot publishes and wakes its own observers.
        }
        for quiesced in &hold.quiesced_ingestors {
            nervix_primitives::task::consume_budget().await;
            quiesced.control.release(quiesced.cause);
            info!(
                domain = domain.as_str(),
                ingestor = quiesced.ingestor.as_str(),
                cause = quiesced.cause.as_str(),
                "ingestor left quiesce"
            );
            let key = DomainNodeUnitRef::new(
                DomainNodeRef::node_in(
                    domain.clone(),
                    ModelKind::Ingestor,
                    quiesced.ingestor.clone(),
                ),
                quiesced.unit,
            );
            if !ingestors.contains_key(&key)
                && let Some((_, control)) = ingestor_quiescence
                    .remove_if(&key, |_, current| Arc::ptr_eq(current, &quiesced.control))
            {
                control.terminate();
            }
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
        let counted_relays = match purpose {
            EntityGatePurpose::OwnershipHandoff => {
                self.ownership_drain_relays(domain, relays, targets)
            }
            EntityGatePurpose::ModelAlteration
            | EntityGatePurpose::PartitionChange
            | EntityGatePurpose::WasmStateReset(_) => relays.to_vec(),
        };
        let buffered_relay_batches = counted_relays
            .iter()
            .filter_map(|relay| {
                self.inner
                    .relay_boundary_fanouts
                    .get(&DomainNodeRef::node_in(
                        domain.clone(),
                        ModelKind::Relay,
                        relay.clone(),
                    ))
                    .map(|fanout| {
                        match Self::relay_partition_targets(revision.as_deref(), relay, targets) {
                            Some(units) => fanout.unit_outstanding_work_len(&units),
                            None => fanout.outstanding_work_len(),
                        }
                    })
            })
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
        let units = self.entity_gate_units(domain, targets);
        let node_work_items = units
            .iter()
            .map(|member| self.unit_drain_work(domain, member, purpose))
            .sum();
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
        EntityDrainStatus {
            buffered_relay_batches,
            node_work_items,
            outstanding_acks,
            emitter_publishing,
            admitting_relays: 0,
            confirmation: None,
        }
    }

    /// The work one held unit holds on this node: what its quiesce counters count for `purpose`,
    /// and for an emitter the messages its buffer holds.
    fn unit_drain_work(
        &self,
        domain: &DomainName,
        member: &NodeUnitRef,
        purpose: EntityGatePurpose,
    ) -> usize {
        let key = DomainNodeUnitRef::new(member.node.in_domain(domain), member.unit);
        let work = match self.inner.node_quiesce_counters.get(&key) {
            Some(counters) => counters.outstanding_work_for(purpose),
            None => 0,
        };
        let emitter_work = if member.node.kind == ModelKind::Emitter {
            match self.inner.emitter_buffers.get(&key) {
                Some(messages) => messages.held(),
                None => 0,
            }
        } else {
            0
        };
        work.checked_add(emitter_work)
            .assured("counts total work held in memory")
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
        match self.inner.active_domain_alters.entry(domain.clone()) {
            nervix_primitives::collections::dash_map::Entry::Occupied(_) => None,
            nervix_primitives::collections::dash_map::Entry::Vacant(entry) => {
                entry.insert(ActiveDomainAlter);
                Some(DomainAlterGuard {
                    domain: domain.clone(),
                    active_domain_alters: self.inner.active_domain_alters.clone(),
                })
            }
        }
    }

    pub(crate) fn domain_alter_is_active(&self, domain: &DomainName) -> bool {
        self.inner.active_domain_alters.contains_key(domain)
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

    pub(crate) fn domain_drain_status(&self, domain: &DomainName) -> DomainDrainStatus {
        let active_ingestors = self
            .inner
            .ingestors
            .iter()
            .filter(|entry| {
                &entry.key().entity.domain == domain
                    && self
                        .inner
                        .ingestor_quiescence
                        .get(entry.key())
                        .is_none_or(|control| !control.is_quiesced())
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
mod shuttle_tests;
