//! One page of a change of the keys a deduplicator's branches remember.
//!
//! Layer: data plane.
//! - **Owns.** The order in which a page's branches are found, asked for their keys, judged and
//!   told what to forget; and what a branch comes to whose task ended before it was done.
//! - **Depends on.** The unit's supervisor and branch tasks through their commands, the condition's
//!   judgement, and the page's record of what became of each branch.
//! - **Must not know.** How the page's branches were chosen, who asked for the change, or how a
//!   branch keeps its keys.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::ops::Range;

use arrow_schema::FieldRef;
use futures_util::{StreamExt as _, stream::FuturesUnordered};
use nervix_branches::BranchLifetime;
use nervix_models::StateChangeFailure;
use nervix_primitives::sync::{Arc, CancellationToken, mpsc, oneshot};
use nervix_vm::TypedArray;

use super::{
    StateChangeUnit,
    branch::{
        BranchStateChange, CapturedKeys, ChangeEnd, ForgottenKeys, SelectedKeys, change_ticket,
    },
    judge::{BranchVerdict, NumberedRows, RowsToJudge, UnitCondition},
    lookup::{BranchLookup, StatePlace, UnitBranch},
    moves::VisitedKeys,
    page::{ChangePage, PageCut},
};
use crate::runtime::{
    BranchKey, ProcessorUnitRead,
    entity_gate::NodeQuiesceWorkGuard,
    processor_branch_task::ProcessorBranchCommand,
    processor_partition_moves::ProcessorBranchSlot,
    state_table_filter::{CompiledStateTableFilter, StateTableFilterError},
};

/// A change of the keys one unit of a deduplicator remembers.
pub(super) struct KeysChange<'a> {
    pub(super) unit: &'a StateChangeUnit,
    /// Which branch keys of the unit the page visits.
    pub(super) visited: VisitedKeys,
    /// Where the unit's supervisor takes its reads.
    pub(super) reads: &'a mpsc::Sender<ProcessorUnitRead>,
    /// The fields of the deduplicator's key, in its order.
    pub(super) key: &'a [FieldRef],
    /// Which keys go, or nothing when every key does.
    pub(super) condition: Option<&'a UnitCondition>,
    pub(super) stop: &'a CancellationToken,
}

/// A branch of the page in the slot it was found in.
struct FoundBranch {
    position: usize,
    slot: Arc<ProcessorBranchSlot>,
    lifetime: BranchLifetime,
}

/// A branch of the page with the keys it held when its task answered.
struct CapturedBranch {
    found: FoundBranch,
    keys: CapturedKeys,
}

/// What asking a branch for its keys came to.
enum Capture {
    Taken(CapturedBranch),
    /// The branch's task ended, or the statement was called off, before the branch answered.
    Missed(FoundBranch),
}

/// A branch of the page with the keys it forgets.
struct SelectedBranch {
    found: FoundBranch,
    keys: ForgottenKeys,
}

/// How forgetting keys ended in one branch.
struct ForgottenBranch {
    found: FoundBranch,
    end: ChangeEnd<u64>,
}

/// The open branches of a page as rows, for a condition that reads only the branch key.
struct BranchesAsRows<'a> {
    page: &'a ChangePage,
    positions: Vec<usize>,
    numbered: NumberedRows,
}

impl RowsToJudge for BranchesAsRows<'_> {
    fn numbered(&self) -> &NumberedRows {
        &self.numbered
    }

    fn key(&self, branch: usize) -> Option<&BranchKey> {
        self.page.key(self.positions[branch]).as_ref()
    }

    fn state_columns(
        &self,
        _filter: &CompiledStateTableFilter,
        _rows: Range<usize>,
    ) -> error_stack::Result<Vec<TypedArray>, StateTableFilterError> {
        Ok(Vec::new())
    }
}

/// The keys of a page's captured branches as rows of the deduplicator's table.
struct KeysAsRows<'a> {
    page: &'a ChangePage,
    key: &'a [FieldRef],
    branches: &'a [CapturedBranch],
    numbered: NumberedRows,
}

impl RowsToJudge for KeysAsRows<'_> {
    fn numbered(&self) -> &NumberedRows {
        &self.numbered
    }

    fn key(&self, branch: usize) -> Option<&BranchKey> {
        self.page.key(self.branches[branch].found.position).as_ref()
    }

    fn state_columns(
        &self,
        filter: &CompiledStateTableFilter,
        rows: Range<usize>,
    ) -> error_stack::Result<Vec<TypedArray>, StateTableFilterError> {
        let count = rows.len();
        let keys = self
            .numbered
            .within(rows)
            .flat_map(|part| self.branches[part.branch].keys.value.keys[part.rows].iter());
        filter.project_deduplicator_keys(self.key, keys, count)
    }
}

impl KeysChange<'_> {
    /// Changes every branch of `page`, each of them once.
    pub(super) async fn change(&self, page: &mut ChangePage) -> Result<(), PageCut> {
        let condition = match self.condition {
            Some(condition) if condition.reads_only_the_branch() => {
                self.settle_unselected_branches(condition, page).await?;
                None
            }
            condition => condition,
        };
        let positions = page.open().collect::<Vec<_>>();
        let places = self.locate(page, &positions).await?;
        let mut found = Vec::with_capacity(positions.len());
        for (position, place) in positions.into_iter().zip(places) {
            match place {
                StatePlace::Here {
                    state: UnitBranch::Running { slot, lifetime },
                    own,
                } => {
                    if own {
                        page.has_own_rows(position);
                    }
                    found.push(FoundBranch {
                        position,
                        slot,
                        lifetime,
                    });
                }
                // Only the branch's task changes its keys, and none runs before its next record.
                StatePlace::Here {
                    state: UnitBranch::Unattended,
                    ..
                } => {
                    page.failed(position, StateChangeFailure::Interrupted);
                }
                StatePlace::Absent => page.absent(position),
                StatePlace::Elsewhere => page.elsewhere(position),
            }
        }
        let mut missed = Vec::new();
        let selected = match condition {
            Some(condition) => self.select(condition, found, page, &mut missed).await?,
            None => found
                .into_iter()
                .map(|found| SelectedBranch {
                    found,
                    keys: ForgottenKeys::Every,
                })
                .collect(),
        };
        self.forget(selected, page, &mut missed).await?;
        self.settle_missed(missed, page).await
    }

    /// Settles the branches `missed`, whose tasks ended before the change was done with them.
    ///
    /// Whatever ends the unit in order waits for the step a page is at, so such a branch was
    /// removed or given away meanwhile, or its task ended by itself.
    ///
    /// A removed branch took its keys with it. One that runs in its place by now is a later lifetime
    /// of the key, and began without them after the change had come to the branch. A branch whose
    /// task ended by itself is in the same lifetime still. Its keys stay as that task published
    /// them, and its next task goes on with them, so it is interrupted. None of them is changed
    /// again: the change never waits here for another step while the page's other branches, which
    /// it has changed, go on learning keys.
    ///
    /// When the unit ends before it says which of these happened, the branch is interrupted. The
    /// page is done with all the same: the unit's next task goes on behind it, and changes none of
    /// its other branches a second time.
    async fn settle_missed(
        &self,
        missed: Vec<FoundBranch>,
        page: &mut ChangePage,
    ) -> Result<(), PageCut> {
        let positions = missed
            .iter()
            .map(|missed| missed.position)
            .collect::<Vec<_>>();
        let places = match self.locate(page, &positions).await {
            Ok(places) => places,
            Err(PageCut::UnitEnded) => {
                for position in positions {
                    page.failed(position, StateChangeFailure::Interrupted);
                }
                return Err(PageCut::UnitEnded);
            }
            Err(PageCut::Stopped) => return Err(PageCut::Stopped),
        };
        for (missed, place) in missed.into_iter().zip(places) {
            let position = missed.position;
            match place {
                // It keeps the slot of the ended task until its next record.
                StatePlace::Here {
                    state: UnitBranch::Running { lifetime, .. },
                    ..
                } if lifetime == missed.lifetime => {
                    page.failed(position, StateChangeFailure::Interrupted);
                }
                StatePlace::Here {
                    state: UnitBranch::Unattended,
                    ..
                } => {
                    page.failed(position, StateChangeFailure::Interrupted);
                }
                StatePlace::Here {
                    state: UnitBranch::Running { .. },
                    ..
                }
                | StatePlace::Absent => page.absent(position),
                StatePlace::Elsewhere => page.elsewhere(position),
            }
        }
        Ok(())
    }

    /// Settles every open branch of `page` that `condition`, which reads only the branch key, does
    /// not hold for or cannot be evaluated on. The branches left open forget every key.
    async fn settle_unselected_branches(
        &self,
        condition: &UnitCondition,
        page: &mut ChangePage,
    ) -> Result<(), PageCut> {
        let positions = page.open().collect::<Vec<_>>();
        let rows = BranchesAsRows {
            page,
            numbered: NumberedRows::of(positions.iter().map(|_| 1)),
            positions,
        };
        let judged = self.unit.judge(condition, &rows, self.stop).await?;
        let BranchesAsRows {
            positions,
            numbered,
            ..
        } = rows;
        for (branch, position) in positions.into_iter().enumerate() {
            let verdict = judged.of_branch(&numbered, branch);
            if let BranchVerdict::Decided { matched, .. } = &verdict
                && matched.count_set_bits() > 0
            {
                continue;
            }
            // The condition says the same of the branch wherever it was read, and the branch counts
            // once.
            if self.visited.counted(page.key(position)) {
                page.elsewhere(position);
                continue;
            }
            match verdict {
                BranchVerdict::Decided { .. } => page.changed(position, 0),
                BranchVerdict::Failed(failure) => page.failed(position, failure),
            }
        }
        Ok(())
    }

    /// Asks the unit's supervisor where it has the branches at `positions` of `page`.
    async fn locate(
        &self,
        page: &ChangePage,
        positions: &[usize],
    ) -> Result<Vec<StatePlace<UnitBranch>>, PageCut> {
        if positions.is_empty() {
            return Ok(Vec::new());
        }
        let (response, located) = oneshot::channel();
        let keys = positions.iter().map(|position| page.key(*position).clone());
        let lookup = BranchLookup::new(self.visited.clone(), keys, response);
        let answered = async {
            // A supervisor that took no more reads, or dropped this one, is ending its unit.
            if self
                .reads
                .send(ProcessorUnitRead::LocateBranches(lookup))
                .await
                .is_err()
            {
                return None;
            }
            located.await.ok()
        };
        match self.unit.until(answered, self.stop).await? {
            Some(located) => Ok(located),
            None => Err(self.unit.cut(self.stop).await),
        }
    }

    /// Asks the branches `found` for their keys and keeps the ones `condition` selects. A branch
    /// without a selected key is settled, and one that did not answer joins `missed`.
    async fn select(
        &self,
        condition: &UnitCondition,
        found: Vec<FoundBranch>,
        page: &mut ChangePage,
        missed: &mut Vec<FoundBranch>,
    ) -> Result<Vec<SelectedBranch>, PageCut> {
        if found.is_empty() {
            return Ok(Vec::new());
        }
        let work = self.unit.admit(self.stop).await?;
        let mut captures = found
            .into_iter()
            .map(|branch| self.capture(branch, work.clone()))
            .collect::<FuturesUnordered<_>>();
        // From here each request holds the page's admission until its branch is done with it.
        drop(work);
        let mut branches = Vec::with_capacity(captures.len());
        while let Some(capture) = captures.next().await {
            nervix_primitives::task::consume_budget().await;
            match capture {
                Capture::Taken(branch) => branches.push(branch),
                Capture::Missed(branch) => missed.push(branch),
            }
        }
        drop(captures);
        let rows = KeysAsRows {
            page,
            key: self.key,
            numbered: NumberedRows::of(branches.iter().map(|branch| branch.keys.value.keys.len())),
            branches: &branches,
        };
        let judged = self.unit.judge(condition, &rows, self.stop).await?;
        let KeysAsRows { numbered, .. } = rows;
        let mut selected = Vec::new();
        for (index, branch) in branches.into_iter().enumerate() {
            let CapturedBranch { found, keys } = branch;
            match judged.of_branch(&numbered, index) {
                BranchVerdict::Decided { matched, held } => {
                    match SelectedKeys::of(keys, matched, held) {
                        Some(keys) => selected.push(SelectedBranch {
                            found,
                            keys: ForgottenKeys::Selected(keys),
                        }),
                        None => page.changed(found.position, 0),
                    }
                }
                BranchVerdict::Failed(failure) => page.failed(found.position, failure),
            }
        }
        Ok(selected)
    }

    /// Asks one branch for the keys it holds.
    async fn capture(&self, found: FoundBranch, work: Arc<NodeQuiesceWorkGuard>) -> Capture {
        let (response, captured) = oneshot::channel();
        self.ask(&found, BranchStateChange::CaptureKeys { work, response })
            .await;
        let keys = nervix_primitives::select! {
            biased;
            () = self.stop.cancelled() => None,
            keys = captured => keys.ok(),
        };
        match keys {
            Some(keys) => Capture::Taken(CapturedBranch { found, keys }),
            None => Capture::Missed(found),
        }
    }

    /// Has every branch of `selected` forget its keys and settles it. A branch that did not finish
    /// joins `missed`.
    async fn forget(
        &self,
        selected: Vec<SelectedBranch>,
        page: &mut ChangePage,
        missed: &mut Vec<FoundBranch>,
    ) -> Result<(), PageCut> {
        if selected.is_empty() {
            return Ok(());
        }
        let work = self.unit.admit(self.stop).await?;
        let mut changes = selected
            .into_iter()
            .map(|branch| self.forget_in(branch, work.clone()))
            .collect::<FuturesUnordered<_>>();
        // From here each change holds the page's admission until its branch is done with it.
        drop(work);
        while let Some(ForgottenBranch { found, end }) = changes.next().await {
            nervix_primitives::task::consume_budget().await;
            match end {
                ChangeEnd::Applied(rows) => page.changed(found.position, rows),
                ChangeEnd::Withdrawn | ChangeEnd::NotBegun | ChangeEnd::Interrupted => {
                    missed.push(found);
                }
            }
        }
        Ok(())
    }

    /// Has one branch forget its keys. Once the statement is called off, a change the branch has
    /// not begun is withdrawn, and one it began is waited for.
    async fn forget_in(
        &self,
        branch: SelectedBranch,
        work: Arc<NodeQuiesceWorkGuard>,
    ) -> ForgottenBranch {
        let SelectedBranch { found, keys } = branch;
        let (ticket, change) = change_ticket();
        self.ask(&found, BranchStateChange::ForgetKeys { work, keys, ticket })
            .await;
        ForgottenBranch {
            found,
            end: change.end(self.stop).await,
        }
    }

    /// Hands `change` to the task of the branch `found`, unless the statement is called off first.
    /// A change that was not handed over is dropped, which its other side sees.
    async fn ask(&self, found: &FoundBranch, change: BranchStateChange) {
        let Some(task) = found.slot.live() else {
            return;
        };
        let change = ProcessorBranchCommand::ChangeState(Box::new(change));
        nervix_primitives::select! {
            biased;
            () = self.stop.cancelled() => {}
            // A task that takes no more commands has ended or is ending, and dropped the change.
            _sent = task.commands.send(change) => {}
        }
    }
}

#[cfg(test)]
#[path = "keys_tests.rs"]
pub(super) mod tests;
