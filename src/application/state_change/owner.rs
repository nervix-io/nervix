//! One run of a state change in one unit, on the node that runs the unit.
//!
//! Layer: control plane.
//! - **Owns.** Following the committed schedule for as long as the run lasts: whether the
//!   statement's target still stands, whether this node still runs the unit, and under which of the
//!   unit's tasks the next page is carried out. It also keeps which of the unit's branches the run
//!   still has to visit, which branch tables the statement had confirmed for that and what the run
//!   counted, and adds the rows it changed to this node's metrics.
//! - **Depends on.** The committed runtime state, the revision this node applied, the compiled
//!   change, and the data plane's handle of a running unit.
//! - **Must not know.** How a page finds or changes rows, who asked for the run, how its end
//!   travels, or what the statement answers.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::future::Future;

use error_stack::Report;
use meticulous::OptionExt as _;
use nervix_consensus::ConsensusRuntimeState;
use nervix_interconnect::{
    RemoteOperationFailure, RemoteOperationSubject,
    state_change::{
        ConfirmedBranchTables, StateChangeRunEnd, StateChangeRunEnding, StateChangeScope,
        StateTableChange,
    },
};
use nervix_models::{
    BranchKeyPosition, FailedBranchChanges, OwnershipTransition, StateChangeCounts, Unit,
};
use nervix_primitives::sync::{Arc, CancellationToken};
use tracing::warn;

use super::{
    columns::TableColumns,
    target::{StateChangeTarget, TargetUnit},
};
use crate::{
    application::session_service::SessionServiceImpl,
    metrics::{ChangedRows, ChangedRowsOutcome},
    runtime::state_change::{
        ChangedTable, KeyRange, NextPage, NextVisit, RangeVisits, SelectedRows, StateChangeUnit,
        TablesConfirmation, UnitStateChange,
    },
};

impl SessionServiceImpl {
    /// Carries `change` out in `unit` on this node: in the branches of `scope`, under every task
    /// the unit runs here, until the scope is done, `stop` is cancelled, the committed schedule
    /// takes the unit or the statement's target away, or the node turns off.
    pub(super) async fn run_state_change(
        &self,
        change: &StateTableChange,
        unit: Unit,
        scope: StateChangeScope,
        stop: &CancellationToken,
    ) -> StateChangeRunEnd {
        let mut run = UnitRun {
            service: self,
            change,
            unit,
            stop,
            branches: RunBranches::of(scope),
            counts: StateChangeCounts::default(),
            failed: FailedBranchChanges::default(),
        };
        let ending = run.follow_schedule().await;
        run.count_changed_rows(&ending);
        StateChangeRunEnd {
            counts: run.counts,
            failed: run.failed,
            confirmed: run.branches.confirmed(),
            ending,
        }
    }

    /// The committed runtime state, once it is `revision` or a later one. It never resolves once
    /// this node observes no more commits, which it stops to do only as it turns off.
    pub(super) async fn committed_state_from(&self, revision: u64) -> ConsensusRuntimeState {
        let consensus = &self.inner.consensus;
        if let Some(earlier) = revision.checked_sub(1)
            && consensus
                .wait_for_runtime_revision_after(earlier)
                .await
                .is_none()
        {
            return std::future::pending().await;
        }
        consensus.current_runtime_state().await
    }
}

/// The revision that follows `revision`. Revisions are positions in the consensus log.
pub(super) fn revision_after(revision: u64) -> u64 {
    revision
        .checked_add(1)
        .assured("the consensus log ends before its positions leave u64")
}

/// A run in progress.
struct UnitRun<'a> {
    service: &'a SessionServiceImpl,
    change: &'a StateTableChange,
    unit: Unit,
    stop: &'a CancellationToken,
    branches: RunBranches,
    counts: StateChangeCounts,
    failed: FailedBranchChanges,
}

/// The branches of its unit a run has yet to visit.
enum RunBranches {
    /// The ones the current partition count places in the unit, in the rest of a range, with what
    /// the units that held keys of the range outside their partition did with them.
    Placed {
        range: KeyRange,
        visits: Arc<RangeVisits>,
        /// The branch tables that the statement had confirmed in the unit last, in this run or an
        /// earlier one.
        confirmed: Option<ConfirmedBranchTables>,
    },
    /// The next page of the keys the unit holds outside their partition, behind `after`.
    Misplaced { after: Option<BranchKeyPosition> },
}

impl RunBranches {
    fn of(scope: StateChangeScope) -> Self {
        match scope {
            StateChangeScope::Placed {
                after,
                through,
                visits,
                confirmed,
            } => Self::Placed {
                range: KeyRange { after, through },
                visits: Arc::new(RangeVisits::of(&visits)),
                confirmed,
            },
            StateChangeScope::Misplaced { after } => Self::Misplaced { after },
        }
    }

    /// The position behind which the run goes on.
    fn after(&self) -> Option<BranchKeyPosition> {
        match self {
            Self::Placed { range, .. } => range.after.clone(),
            Self::Misplaced { after } => after.clone(),
        }
    }

    /// The branch tables that the statement's next run in the unit can go by.
    fn confirmed(&self) -> Option<ConfirmedBranchTables> {
        match self {
            Self::Placed { confirmed, .. } => *confirmed,
            Self::Misplaced { .. } => None,
        }
    }
}

/// What a run reads the unit's rows by, resolved once: a schedule that would resolve it otherwise
/// ends the run.
struct ResolvedRun {
    target: StateChangeTarget,
    /// The takeover of the unit that the schedule had recorded last.
    takeover: Option<OwnershipTransition>,
    /// The change compiled for the unit, once the unit's first task was found. Every task of the
    /// unit carries out the same one, at the domain's time of that moment.
    compiled: Option<UnitStateChange>,
}

impl UnitRun<'_> {
    /// Hands the change to one task of the unit after another, each found under the newest
    /// committed schedule, until the run ends.
    async fn follow_schedule(&mut self) -> StateChangeRunEnding {
        let mut revision = self.change.revision;
        let mut resolved = None;
        loop {
            nervix_primitives::task::consume_budget().await;
            let service = self.service;
            let committed = service.committed_state_from(revision);
            let state = match self.unless_ended(committed).await {
                Ok(state) => state,
                Err(ending) => return ending,
            };
            revision = state.revision;
            if let Some(ending) = self.ended_by(&state) {
                return ending;
            }
            let resolved = match &mut resolved {
                Some(resolved) => resolved,
                empty => match self.resolve(&state) {
                    Ok(run) => empty.insert(run),
                    Err(ending) => return ending,
                },
            };
            if resolved.takeover.as_ref() != self.recorded_takeover(&state) {
                // The unit left this node since the run began and came back. Only the statement
                // knows whether the state that came back is the one the run changed.
                return StateChangeRunEnding::Moved {
                    revision,
                    after: self.branches.after(),
                };
            }
            // The unit runs here as `state` declares it once this node applied that revision to the
            // domain. A domain that gave a hostname up can be rebuilt once more until then.
            let runtime = &service.inner.runtime;
            let applied = runtime.wait_until_applied(&self.change.domain, revision);
            if let Err(ending) = self.unless_ended(applied).await {
                return ending;
            }
            let task = match self.running_task(resolved) {
                Ok(task) => task,
                Err(ending) => return ending,
            };
            let (Some(task), Some(compiled)) = (task, &resolved.compiled) else {
                // The node applied the revision and runs no task of the unit, so only a later
                // revision brings one.
                revision = revision_after(revision);
                continue;
            };
            if let Some(ending) = self.change_under(&task, &compiled.rows, revision).await {
                return ending;
            }
        }
    }

    /// Why `state` ends the run, or nothing while it has this node run the unit of the target the
    /// statement was planned against.
    fn ended_by(&self, state: &ConsensusRuntimeState) -> Option<StateChangeRunEnding> {
        match TargetUnit::read(&state.schedule, self.change, self.unit) {
            Ok(TargetUnit::RunsOn(Some(node)))
                if node == self.service.inner.consensus.local_node_id() =>
            {
                None
            }
            Ok(TargetUnit::RunsOn(_)) => Some(StateChangeRunEnding::Moved {
                revision: state.revision,
                after: self.branches.after(),
            }),
            Ok(TargetUnit::Changed) => Some(StateChangeRunEnding::TargetChanged),
            Ok(TargetUnit::Retired) => Some(StateChangeRunEnding::Finished),
            Err(error) => Some(self.refused(&error, "the committed schedule cannot be read")),
        }
    }

    fn resolve(&self, state: &ConsensusRuntimeState) -> Result<ResolvedRun, StateChangeRunEnding> {
        let Some(domain) = state.schedule.domain(&self.change.domain) else {
            return Err(StateChangeRunEnding::TargetChanged);
        };
        match StateChangeTarget::of_change(domain, self.change) {
            Ok(target) => Ok(ResolvedRun {
                target,
                takeover: self.recorded_takeover(state).cloned(),
                compiled: None,
            }),
            Err(error) => Err(self.refused(&error, "the committed schedule cannot be read")),
        }
    }

    /// The takeover of the unit that the schedule of `state` records last.
    fn recorded_takeover<'s>(
        &self,
        state: &'s ConsensusRuntimeState,
    ) -> Option<&'s OwnershipTransition> {
        let domain = state.schedule.domain(&self.change.domain)?;
        let placement = domain.placement.of(&self.change.target.node_ref());
        placement.unit(self.unit)?.ownership_transition.as_ref()
    }

    /// The task that runs the unit on this node, or nothing while there is none. The change is
    /// compiled for the unit once its first task is found.
    fn running_task(
        &self,
        resolved: &mut ResolvedRun,
    ) -> Result<Option<StateChangeUnit>, StateChangeRunEnding> {
        if let Some(compiled) = &resolved.compiled {
            return Ok(self.task_that_runs(&compiled.table, &resolved.target));
        }
        let Some(compiled) = self.compile(&resolved.target)? else {
            return Ok(None);
        };
        let task = self.task_that_runs(&compiled.table, &resolved.target);
        if task.is_some() {
            resolved.compiled = Some(compiled);
        }
        Ok(task)
    }

    fn task_that_runs(
        &self,
        table: &ChangedTable,
        target: &StateChangeTarget,
    ) -> Option<StateChangeUnit> {
        self.service.inner.runtime.state_change_unit(
            &self.change.domain,
            table,
            self.unit,
            target.parametrizer.as_ref(),
        )
    }

    /// Compiles the change for the unit, or returns nothing when this node does not run the domain
    /// now, as while the domain is stopped.
    fn compile(
        &self,
        target: &StateChangeTarget,
    ) -> Result<Option<UnitStateChange>, StateChangeRunEnding> {
        let runtime = &self.service.inner.runtime;
        let domain = &self.change.domain;
        let Some(functions) = runtime.udf_executor(domain) else {
            return Ok(None);
        };
        let now = match runtime.state_inspection_domain_time(domain) {
            Ok(now) => now,
            Err(error) => {
                if error.current_context().ends_with_a_later_revision() {
                    return Ok(None);
                }
                return Err(self.refused(&error, "the domain's time cannot be read"));
            }
        };
        let compiled = TableColumns::of(target).compile(
            self.change,
            self.unit,
            &functions,
            runtime.vm_settings(),
            now,
        );
        match compiled {
            Ok(change) => Ok(Some(change)),
            Err(error) => {
                let reason = error.current_context().to_string();
                Err(self.refused(&error, &reason))
            }
        }
    }

    /// Changes `rows` under one task of the unit, page by page. Returns how the run ended, or
    /// nothing when the schedule has to be read again: it was committed anew, or the task ended.
    async fn change_under(
        &mut self,
        task: &StateChangeUnit,
        rows: &SelectedRows,
        revision: u64,
    ) -> Option<StateChangeRunEnding> {
        loop {
            nervix_primitives::task::consume_budget().await;
            // A node commits a revision before it applies it. While `revision` is the newest one
            // committed, the task therefore still runs what that revision declares.
            let committed = self
                .service
                .inner
                .consensus
                .current_runtime_revision()
                .await;
            if committed != revision {
                return None;
            }
            match &mut self.branches {
                RunBranches::Placed {
                    range,
                    visits,
                    confirmed,
                } => {
                    let page = task
                        .change_placed_page(rows, range, visits, confirmed.as_ref(), self.stop)
                        .await;
                    self.counts.add(page.counts);
                    self.failed.merge(&page.failed);
                    match page.next {
                        NextPage::Unconfirmed => {
                            match task.confirm_branch_tables(self.stop).await {
                                TablesConfirmation::Confirmed(tables) => *confirmed = Some(tables),
                                TablesConfirmation::Stopped => {
                                    return Some(StateChangeRunEnding::Stopped);
                                }
                                TablesConfirmation::UnitEnded => return None,
                            }
                        }
                        NextPage::After(after) => range.after = Some(after),
                        NextPage::Finished => return Some(StateChangeRunEnding::Finished),
                        NextPage::Stopped => return Some(StateChangeRunEnding::Stopped),
                        NextPage::UnitEnded { after } => {
                            range.after = after;
                            return None;
                        }
                    }
                }
                RunBranches::Misplaced { after } => {
                    let page = task
                        .change_misplaced_page(rows, after.as_ref(), self.stop)
                        .await;
                    self.counts.add(page.counts);
                    self.failed.merge(&page.failed);
                    return match page.next {
                        NextVisit::Visited { visit, through } => {
                            Some(StateChangeRunEnding::Visited { visit, through })
                        }
                        NextVisit::Finished => Some(StateChangeRunEnding::Finished),
                        NextVisit::Stopped => Some(StateChangeRunEnding::Stopped),
                        NextVisit::UnitEnded => None,
                    };
                }
            }
        }
    }

    /// Adds the rows the run changed to the metrics of this node, where it changed them, under how
    /// it ended.
    fn count_changed_rows(&self, ending: &StateChangeRunEnding) {
        let outcome = match ending {
            StateChangeRunEnding::Stopped | StateChangeRunEnding::TargetChanged => {
                ChangedRowsOutcome::Cancelled
            }
            StateChangeRunEnding::Refused(_) => ChangedRowsOutcome::Failed,
            StateChangeRunEnding::Finished
            | StateChangeRunEnding::Visited { .. }
            | StateChangeRunEnding::Moved { .. }
            | StateChangeRunEnding::NodeTurnsOff { .. } => {
                if self.failed.is_empty() {
                    ChangedRowsOutcome::Applied
                } else {
                    ChangedRowsOutcome::Failed
                }
            }
        };
        self.service.inner.runtime.count_state_change(
            &self.change.domain,
            &self.change.target.node_ref(),
            ChangedRows {
                table: self.change.table.clone(),
                operation: self.change.row_change.operation(),
                outcome,
                rows: self.counts.rows_changed,
            },
        );
    }

    /// Waits for `event`, which brings the unit's next task, unless the run ends first: it is
    /// stopped, or this node turns off and runs no unit any more.
    async fn unless_ended<T>(
        &self,
        event: impl Future<Output = T>,
    ) -> Result<T, StateChangeRunEnding> {
        nervix_primitives::select! {
            biased;
            () = self.stop.cancelled() => Err(StateChangeRunEnding::Stopped),
            () = self.service.inner.state_change_runs.units_ended() => {
                Err(StateChangeRunEnding::NodeTurnsOff {
                    after: self.branches.after(),
                })
            }
            outcome = event => Ok(outcome),
        }
    }

    /// Reports `error` here, where its causes are known, and ends the run with a refusal that
    /// says what failed in `reason`.
    fn refused<C>(&self, error: &Report<C>, reason: &str) -> StateChangeRunEnding {
        let node = self.change.target.node_ref();
        warn!(
            domain = self.change.domain.as_str(),
            kind = node.kind.as_str(),
            node = node.identifier.as_str(),
            unit = ?self.unit,
            error = %format_args!("{error:#}"),
            "a state change was refused on the unit's node"
        );
        let subject =
            RemoteOperationSubject::entity(&self.change.domain, node.kind, node.identifier);
        StateChangeRunEnding::Refused(RemoteOperationFailure::failed(subject, reason))
    }
}
