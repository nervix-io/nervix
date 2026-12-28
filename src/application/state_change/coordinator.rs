//! Carrying one statement that changes a state table out in every unit that keeps its rows.
//!
//! Layer: control plane.
//! - **Owns.** The plan of the statement against one committed schedule; the parts of the units,
//!   each of which follows its unit to whichever node runs it and counts what was done there; the
//!   one cause for which the statement ends early; and the report it ends with.
//! - **Depends on.** The statement's target and the columns it reads and sets, the order in which
//!   its units take their turns, whether a unit's state came along to its next owner, a run on this
//!   node and a run asked of another node, and the committed runtime state.
//! - **Must not know.** How a node changes a unit's rows, how a run on another node is asked for,
//!   why units take turns, or how the report is told to anybody.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::{collections::BTreeMap, time::Duration};

use error_stack::{Report, ResultExt as _};
use futures_util::{StreamExt as _, stream::FuturesUnordered};
use nervix_consensus::ConsensusRuntimeState;
use nervix_interconnect::state_change::{
    ConfirmedBranchTables, ConfirmedPartitions, HolderVisit, StartStateChangeRequest,
    StateChangeRunEnding, StateChangeScope, StateTableChange, UnitTaskId, VISITED_BYTES_MAX,
    VISITED_KEYS_MAX, VisitedKey,
};
use nervix_models::{
    BranchKeyFingerprint, BranchKeyPosition, ChangeState, CheckpointLineage, ClusterNodeName,
    CoordinationIdentity, DomainName, FailedBranchChanges, HolderStart, KeyVisit,
    PartitionChangeOutcome, PartitionStateChange, StateChangeCancellation, StateChangeCounts,
    StateChangeFailure, StateChangeReport, Unit,
};
use nervix_primitives::{
    sync::{Arc, CancellationToken, watch},
    time::{Instant, sleep_until},
};
use tracing::warn;

use super::{
    columns::TableColumns,
    owner::revision_after,
    owners::UnitOwners,
    peer::{AskedRun, PeerRun},
    rounds::{ChangeRounds, UnitRun},
    target::{StateChangeRefusal, StateChangeTarget, TargetIdentity, TargetUnit, TargetUnits},
};
use crate::application::{session::admission::CallingOff, session_service::SessionServiceImpl};

/// What ends a statement early although its target stands: whoever sent it, or its own limit.
#[derive(Clone, Copy)]
pub(super) struct EarlyEnd<'a> {
    calling_off: CallingOff<'a>,
    /// When the statement's own limit passes, or nothing when it has none.
    deadline: Option<Instant>,
}

impl<'a> EarlyEnd<'a> {
    /// The early end of a statement that begins now.
    pub(super) fn of(calling_off: CallingOff<'a>, cancel_after: Option<Duration>) -> Self {
        // A limit that lies past the clock's last instant never passes.
        let deadline = match cancel_after {
            Some(limit) => Instant::now().checked_add(limit),
            None => None,
        };
        Self {
            calling_off,
            deadline,
        }
    }

    /// Resolves with the cause that comes first, and never when none comes.
    pub(super) async fn cause(self) -> StateChangeCancellation {
        let limit = async {
            match self.deadline {
                Some(deadline) => {
                    // A timer ends at a tick after its instant, so a limit that has passed already
                    // would still let a page begin.
                    if Instant::now() < deadline {
                        nervix_primitives::declare_timer!(
                            deadline,
                            "Ends the statement once the CANCEL AFTER its text gives has passed",
                            sleep_until(deadline)
                        )
                        .await;
                    }
                }
                None => std::future::pending().await,
            }
        };
        nervix_primitives::select! {
            biased;
            () = self.calling_off.called_off() => StateChangeCancellation::Requested,
            () = limit => StateChangeCancellation::LimitPassed,
        }
    }
}

/// A statement that passed every check: what it changes, and in which units.
pub(super) struct PlannedChange {
    /// The committed state the statement was planned against.
    state: Arc<ConsensusRuntimeState>,
    change: StateTableChange,
    units: TargetUnits,
}

impl SessionServiceImpl {
    /// Checks `statement` against the newest committed schedule and plans where it runs. Nothing
    /// changed yet when it is refused.
    pub(super) async fn plan_state_change(
        &self,
        domain: &DomainName,
        statement: ChangeState,
    ) -> error_stack::Result<PlannedChange, StateChangeRefusal> {
        let ChangeState {
            target: named,
            table,
            change: row_change,
            where_clause: condition,
            cancel_after: _,
        } = statement;
        let state = Arc::new(self.inner.consensus.current_runtime_state().await);
        if !state.domains.contains_key(domain) {
            return Err(Report::new(StateChangeRefusal::UnknownDomain {
                domain: domain.clone(),
            }));
        }
        let Some(scheduled) = state.schedule.domain(domain) else {
            return Err(Report::new(StateChangeRefusal::UnknownTarget {
                target: named.node_ref(),
            }));
        };
        let target = StateChangeTarget::named(scheduled, &named, &table, row_change.operation())?;
        TableColumns::of(&target).validate(&row_change, condition.as_ref(), &scheduled.schedule)?;
        let units = target.units(scheduled, condition.as_ref());
        let change = StateTableChange {
            domain: domain.clone(),
            target: named,
            table: target.table,
            row_change,
            condition,
            revision: state.revision,
            definition: target.identity.definition,
            partition_epoch: target.identity.partition_epoch,
        };
        self.check_change_fits(&change, &units)?;
        Ok(PlannedChange {
            state,
            change,
            units,
        })
    }

    /// Refuses a change that no request to another node can carry, wherever its units run today:
    /// they may move while the statement goes on.
    fn check_change_fits(
        &self,
        change: &StateTableChange,
        units: &TargetUnits,
    ) -> error_stack::Result<(), StateChangeRefusal> {
        #[cfg_attr(
            nervix_lint,
            nervix::constant(
                fixed,
                reason = "worst-case cursor reserve checked alongside the statement before it runs"
            )
        )]
        const CURSOR_RESERVE_BYTES: usize = 64;
        let last_key = BranchKeyFingerprint::new([u8::MAX; 32]);
        let cursor = BranchKeyPosition::new(vec![u8::MAX; CURSOR_RESERVE_BYTES]);
        let mut visits = Vec::new();
        if units.moving.is_some() {
            // One visit per key up to the step's byte bound takes the most header overhead.
            let sample = VisitedKey {
                position: BranchKeyPosition::new(Vec::new()),
                fingerprint: last_key,
                visit: KeyVisit::Settled,
            };
            let count = (VISITED_BYTES_MAX / sample.budget_bytes()).min(VISITED_KEYS_MAX);
            visits.resize(
                count,
                HolderVisit {
                    holder: Unit::SINGLE,
                    start: HolderStart {
                        lineage: CheckpointLineage::new(u64::MAX),
                        sequence: u64::MAX,
                    },
                    keys: vec![sample],
                },
            );
        }
        let request = StartStateChangeRequest {
            run: CoordinationIdentity::new(
                self.inner.consensus.local_node_id().clone(),
                u64::MAX,
                u64::MAX,
            ),
            unit: Unit::SINGLE,
            change: change.clone(),
            scope: StateChangeScope::Placed {
                after: Some(cursor.clone()),
                through: Some(cursor),
                visits,
                confirmed: Some(ConfirmedBranchTables {
                    task: UnitTaskId::new([u8::MAX; 16]),
                    partitions: ConfirmedPartitions::EachInChange,
                }),
            },
        };
        self.inner
            .interconnect
            .check_request_fits(&request)
            .change_context(StateChangeRefusal::TooLarge)
    }

    /// Has the units of `planned` do their parts, and reports what each of them did. The statement
    /// ends early at `early_end`, or when a commit changes its target.
    pub(super) async fn carry_out_state_change(
        &self,
        planned: PlannedChange,
        early_end: EarlyEnd<'_>,
    ) -> StateChangeReport {
        let PlannedChange {
            state,
            change,
            units,
        } = planned;
        let mut tallies = BTreeMap::new();
        for unit in units.selected() {
            tallies.insert(unit, UnitTally::default());
        }
        let mut report = StateChangeReport {
            target: change.target.node_ref(),
            table: change.table,
            operation: change.row_change.operation(),
            partitions: Vec::with_capacity(tallies.len()),
            failed_branches: FailedBranchChanges::default(),
        };
        for unit in &units.excluded {
            // The condition itself says that no row of the unit matches.
            report.partitions.push(PartitionStateChange {
                unit: *unit,
                counts: StateChangeCounts::default(),
                outcome: PartitionChangeOutcome::Applied,
            });
        }
        let mut rounds = ChangeRounds::over(&units, VISITED_KEYS_MAX, VISITED_BYTES_MAX);
        let committed = watch::Sender::new(SeenState::first(state, &change));
        let mut statement = RunningStatement {
            service: self,
            change,
            early_end,
            cancellation: Cancellation::default(),
            committed,
        };
        while !statement.cancellation.is_cancelled()
            && let Some(runs) = rounds.next_step()
        {
            nervix_primitives::task::consume_budget().await;
            for part in statement.carry_out(runs).await {
                report.failed_branches.merge(&part.progress.failed);
                if let Some(tally) = tallies.get_mut(&part.unit) {
                    tally.add(&part);
                }
                if let Some(tables) = part.progress.left.confirmed() {
                    rounds.confirmed(part.unit, tables);
                }
                match part.ending {
                    PartEnding::Finished => rounds.finished(part.unit),
                    PartEnding::Visited { visit, through } => {
                        rounds.visited(part.unit, visit, through);
                    }
                    PartEnding::Refused => rounds.refused(part.unit),
                    PartEnding::CutShort => {}
                }
            }
        }
        for (unit, tally) in tallies {
            let outcome = match tally.failure {
                Some(StateChangeFailure::Refused) => {
                    PartitionChangeOutcome::Failed(StateChangeFailure::Refused)
                }
                // Only a statement that was cancelled leaves work in a unit.
                _ if !rounds.is_done_in(unit) => PartitionChangeOutcome::Cancelled(
                    statement
                        .cancellation
                        .cancel(StateChangeCancellation::TargetChanged),
                ),
                Some(failure) => PartitionChangeOutcome::Failed(failure),
                None => PartitionChangeOutcome::Applied,
            };
            report.partitions.push(PartitionStateChange {
                unit,
                counts: tally.counts,
                outcome,
            });
        }
        report
            .partitions
            .sort_unstable_by_key(|partition| partition.unit);
        report
    }
}

/// What one unit did for a statement, in all the parts it had until now.
#[derive(Default)]
struct UnitTally {
    counts: StateChangeCounts,
    /// Why the unit's part of the statement failed: its node refused the change, or else the reason
    /// of the first branch that could not be changed.
    failure: Option<StateChangeFailure>,
}

impl UnitTally {
    fn add(&mut self, part: &SettledPart) {
        self.counts.add(part.progress.counts);
        if let PartEnding::Refused = part.ending {
            self.failure = Some(StateChangeFailure::Refused);
        } else if self.failure.is_none()
            && let Some(failed) = part.progress.failed.shown().first()
        {
            self.failure = Some(failed.failure);
        }
    }
}

/// A statement in progress, as all its parts share it.
struct RunningStatement<'a> {
    service: &'a SessionServiceImpl,
    change: StateTableChange,
    early_end: EarlyEnd<'a>,
    cancellation: Cancellation,
    /// The newest committed state the statement has seen, which its parts follow.
    committed: watch::Sender<SeenState>,
}

/// The newest committed state a statement has seen, with what became of its target's units on the
/// way there.
struct SeenState {
    state: Arc<ConsensusRuntimeState>,
    owners: UnitOwners,
}

impl SeenState {
    /// The state `change` was planned against, which is the first one its statement sees.
    fn first(state: Arc<ConsensusRuntimeState>, change: &StateTableChange) -> Self {
        let mut seen = Self {
            state,
            owners: UnitOwners::default(),
        };
        seen.follow_owners(change);
        seen
    }

    fn go_on_to(&mut self, state: Arc<ConsensusRuntimeState>, change: &StateTableChange) {
        self.state = state;
        self.follow_owners(change);
    }

    fn follow_owners(&mut self, change: &StateTableChange) {
        let Some(domain) = self.state.schedule.domain(&change.domain) else {
            return;
        };
        let placement = domain.placement.of(&change.target.node_ref());
        self.owners.follow(self.state.revision, placement);
    }
}

impl<'a> RunningStatement<'a> {
    /// Has every unit of `runs` do its part at once, and waits until each part is over. A
    /// cancellation cuts them short.
    async fn carry_out(&mut self, runs: Vec<UnitRun>) -> Vec<SettledPart> {
        let mut settled = Vec::with_capacity(runs.len());
        let mut parts = FuturesUnordered::new();
        for run in runs {
            parts.push(self.part(run).finish());
        }
        let ended_early = self.early_end.cause();
        tokio::pin!(ended_early);
        loop {
            nervix_primitives::task::consume_budget().await;
            let goes_on = !self.cancellation.is_cancelled();
            let revision = self.committed.borrow().state.revision;
            let event = nervix_primitives::select! {
                biased;
                cause = &mut ended_early, if goes_on => Event::Cancelled(cause),
                state = self.service.committed_state_from(revision_after(revision)), if goes_on => {
                    Event::Committed(state)
                }
                part = parts.next() => match part {
                    Some(part) => Event::Settled(part),
                    None => return settled,
                },
            };
            match event {
                Event::Cancelled(cause) => {
                    self.cancellation.cancel(cause);
                }
                Event::Committed(state) => self.observe(state),
                Event::Settled(part) => {
                    // A part reads a changed target from the schedule too, and may be first.
                    if let PartEnding::CutShort = part.ending {
                        self.cancellation
                            .cancel(StateChangeCancellation::TargetChanged);
                    }
                    settled.push(part);
                }
            }
        }
    }

    fn part(&self, run: UnitRun) -> UnitPart<'a> {
        let UnitRun { unit, scope } = run;
        UnitPart {
            service: self.service,
            change: self.change.clone(),
            unit,
            schedule: FollowedSchedule {
                newest: self.committed.subscribe(),
            },
            stop: self.cancellation.stop.clone(),
            progress: Progress::before(scope.clone()),
            scope,
        }
    }

    /// Publishes `state` to the parts, and ends the statement when it changes the target.
    fn observe(&mut self, state: ConsensusRuntimeState) {
        // A part that reads a schedule it cannot take its target from refuses the change itself, so
        // only a target that reads otherwise counts here.
        if let Ok(false) = TargetIdentity::stands_in(&state.schedule, &self.change) {
            self.cancellation
                .cancel(StateChangeCancellation::TargetChanged);
        }
        let state = Arc::new(state);
        self.committed
            .send_modify(|seen| seen.go_on_to(state, &self.change));
    }
}

/// What a statement in progress goes on with.
enum Event {
    Cancelled(StateChangeCancellation),
    Committed(ConsensusRuntimeState),
    Settled(SettledPart),
}

/// Whether a statement ends early and why. The first cause stands.
#[derive(Default)]
struct Cancellation {
    cause: Option<StateChangeCancellation>,
    /// Tells every part to begin nothing more.
    stop: CancellationToken,
}

impl Cancellation {
    fn is_cancelled(&self) -> bool {
        self.cause.is_some()
    }

    /// Ends the statement for `cause` unless another one already did, and returns the one that
    /// stands.
    fn cancel(&mut self, cause: StateChangeCancellation) -> StateChangeCancellation {
        self.stop.cancel();
        *self.cause.get_or_insert(cause)
    }
}

/// The committed runtime state a part follows, as its statement publishes it.
#[derive(Clone)]
pub(super) struct FollowedSchedule {
    newest: watch::Receiver<SeenState>,
}

impl FollowedSchedule {
    fn newest(&mut self) -> Arc<ConsensusRuntimeState> {
        self.newest.borrow_and_update().state.clone()
    }

    /// Whether `unit` runs on without the state it had under the schedule of `revision`.
    fn lost_state_since(&self, unit: Unit, revision: u64) -> bool {
        self.newest.borrow().owners.lost_state_since(unit, revision)
    }

    /// Waits until the statement publishes a state that [`Self::newest`] has not returned.
    async fn published(&mut self) {
        if self.newest.changed().await.is_err() {
            // A statement outlives its parts, and their waits end with them.
            std::future::pending::<()>().await;
        }
    }

    /// Waits for a state of `revision` or a later one.
    async fn reaches(&mut self, revision: u64) {
        loop {
            nervix_primitives::task::consume_budget().await;
            if self.newest().revision >= revision {
                return;
            }
            self.published().await;
        }
    }

    /// Waits for a schedule that has `unit` run on without the state it had under the schedule of
    /// `revision`.
    pub(super) async fn loses_state_since(&mut self, unit: Unit, revision: u64) {
        loop {
            nervix_primitives::task::consume_budget().await;
            let lost = {
                let newest = self.newest.borrow_and_update();
                newest.owners.lost_state_since(unit, revision)
            };
            if lost {
                return;
            }
            self.published().await;
        }
    }

    /// Waits for a schedule in which `node` does not run `unit` of the target of `change`.
    pub(super) async fn runs_no_more_on(
        &mut self,
        node: &ClusterNodeName,
        change: &StateTableChange,
        unit: Unit,
    ) {
        loop {
            nervix_primitives::task::consume_budget().await;
            match TargetUnit::read(&self.newest().schedule, change, unit) {
                Ok(TargetUnit::RunsOn(Some(owner))) if owner == node => {}
                _ => return,
            }
            self.published().await;
        }
    }
}

/// One part of a statement: what one unit does in one step, wherever the unit runs.
struct UnitPart<'a> {
    service: &'a SessionServiceImpl,
    /// The change, under the revision whose schedule the part's last run was asked by.
    change: StateTableChange,
    unit: Unit,
    scope: StateChangeScope,
    schedule: FollowedSchedule,
    stop: CancellationToken,
    progress: Progress,
}

/// How far a part came in its unit, and what it counted on the way.
struct Progress {
    /// What the part has yet to do.
    left: StateChangeScope,
    counts: StateChangeCounts,
    failed: FailedBranchChanges,
}

impl Progress {
    /// The progress of a part that did nothing of `scope` yet.
    fn before(scope: StateChangeScope) -> Self {
        Self {
            left: scope,
            counts: StateChangeCounts::default(),
            failed: FailedBranchChanges::default(),
        }
    }

    /// Records that every branch up to `position` is done, wherever the unit runs next.
    fn go_on_behind(&mut self, position: Option<BranchKeyPosition>) {
        match &mut self.left {
            StateChangeScope::Placed { after, .. } | StateChangeScope::Misplaced { after } => {
                *after = position;
            }
        }
    }

    /// Records that a run of the part had the branch tables `tables` confirmed, so the next one in
    /// the same task of the unit need not ask their owners again.
    fn go_by(&mut self, tables: ConfirmedBranchTables) {
        if let StateChangeScope::Placed { confirmed, .. } = &mut self.left {
            *confirmed = Some(tables);
        }
    }
}

/// A part that is over.
struct SettledPart {
    unit: Unit,
    progress: Progress,
    ending: PartEnding,
}

enum PartEnding {
    /// The unit did all of the part.
    Finished,
    /// The unit visited the next keys it holds outside their partition, up to `through`, or its
    /// last ones when nothing follows.
    Visited {
        visit: HolderVisit,
        through: Option<BranchKeyPosition>,
    },
    /// The statement was cancelled, or a commit changed its target.
    CutShort,
    /// The unit's node cannot carry the change out, or cannot be asked to.
    Refused,
}

/// What a part does after one run in its unit.
enum AfterRun {
    /// The unit left the node. The part goes on from where the run came, under a schedule of this
    /// revision or a later one.
    GoesOn {
        revision: u64,
    },
    /// What the part's runs changed is unknown, or the unit runs from an earlier state.
    StartOver,
    Settled(PartEnding),
}

impl UnitPart<'_> {
    async fn finish(mut self) -> SettledPart {
        let ending = self.follow_unit().await;
        SettledPart {
            unit: self.unit,
            progress: self.progress,
            ending,
        }
    }

    /// Has one node after another carry the change out, as the committed schedule moves the unit.
    async fn follow_unit(&mut self) -> PartEnding {
        let stop = self.stop.clone();
        loop {
            nervix_primitives::task::consume_budget().await;
            if stop.is_cancelled() {
                return PartEnding::CutShort;
            }
            let state = self.schedule.newest();
            if self.lost_its_state() {
                self.progress = Progress::before(self.scope.clone());
            }
            let owner = match TargetUnit::read(&state.schedule, &self.change, self.unit) {
                Ok(TargetUnit::RunsOn(owner)) => owner,
                Ok(TargetUnit::Retired) => return PartEnding::Finished,
                Ok(TargetUnit::Changed) => return PartEnding::CutShort,
                Err(error) => {
                    self.warn(&format_args!("{error:#}"));
                    return PartEnding::Refused;
                }
            };
            let awaited = match owner {
                Some(owner) => {
                    self.change.revision = state.revision;
                    match self.run_on(owner).await {
                        AfterRun::GoesOn { revision } => revision,
                        // A part that ends here reports what its runs were seen to do.
                        AfterRun::StartOver if stop.is_cancelled() => return PartEnding::CutShort,
                        AfterRun::StartOver => {
                            self.progress = Progress::before(self.scope.clone());
                            continue;
                        }
                        AfterRun::Settled(ending) => return ending,
                    }
                }
                None => revision_after(state.revision),
            };
            nervix_primitives::select! {
                biased;
                () = stop.cancelled() => {}
                () = self.schedule.reaches(awaited) => {}
            }
        }
    }

    /// Has `owner` carry the change out in the unit from where the part came.
    async fn run_on(&mut self, owner: &ClusterNodeName) -> AfterRun {
        let scope = self.progress.left.clone();
        let end = if owner == self.service.inner.consensus.local_node_id() {
            self.service
                .run_state_change(&self.change, self.unit, scope, &self.stop)
                .await
        } else {
            let run = PeerRun {
                service: self.service,
                node: owner,
                change: &self.change,
                unit: self.unit,
                schedule: &mut self.schedule,
                stop: &self.stop,
            };
            match run.carry_out(scope).await {
                AskedRun::Ended(end) => end,
                AskedRun::Lost => return AfterRun::StartOver,
                AskedRun::Unaskable => return AfterRun::Settled(PartEnding::Refused),
            }
        };
        self.progress.counts.add(end.counts);
        self.progress.failed.merge(&end.failed);
        if let Some(tables) = end.confirmed {
            self.progress.go_by(tables);
        }
        match end.ending {
            StateChangeRunEnding::Finished | StateChangeRunEnding::Visited { .. }
                if self.lost_its_state() =>
            {
                AfterRun::StartOver
            }
            StateChangeRunEnding::Finished => AfterRun::Settled(PartEnding::Finished),
            StateChangeRunEnding::Visited { visit, through } => {
                AfterRun::Settled(PartEnding::Visited { visit, through })
            }
            StateChangeRunEnding::TargetChanged => AfterRun::Settled(PartEnding::CutShort),
            StateChangeRunEnding::Moved { revision, after } => {
                self.progress.go_on_behind(after);
                AfterRun::GoesOn { revision }
            }
            // The node asked for the run is gone by now, or the schedule has another one run the
            // unit already.
            StateChangeRunEnding::NodeTurnsOff { after } => {
                self.progress.go_on_behind(after);
                AfterRun::GoesOn {
                    revision: self.change.revision,
                }
            }
            StateChangeRunEnding::Stopped if self.stop.is_cancelled() => {
                AfterRun::Settled(PartEnding::CutShort)
            }
            // A node stops a run by itself only when it lost sight of this process, and then it
            // knows nothing of the run any more.
            StateChangeRunEnding::Stopped => AfterRun::StartOver,
            StateChangeRunEnding::Refused(failure) => {
                self.warn(&format_args!("{failure}"));
                AfterRun::Settled(PartEnding::Refused)
            }
        }
    }

    /// Whether the unit runs on without the state the part's last run changed. Another node took the
    /// unit over after a failure then, and has an older copy of its state or none.
    fn lost_its_state(&self) -> bool {
        self.schedule
            .lost_state_since(self.unit, self.change.revision)
    }

    fn warn(&self, error: &std::fmt::Arguments<'_>) {
        let target = self.change.target.node_ref();
        warn!(
            domain = self.change.domain.as_str(),
            kind = target.kind.as_str(),
            target = target.identifier.as_str(),
            unit = ?self.unit,
            %error,
            "a state change was refused in one unit of its target"
        );
    }
}
