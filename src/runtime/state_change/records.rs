//! One page of a change of the records a materialized relay's branches keep.
//!
//! Layer: data plane.
//! - **Owns.** What a statement can ask the state task of a relay's unit, the order in which a
//!   page's records are found, judged and then dropped or corrected, and what becomes of each record
//!   the task is to change.
//! - **Depends on.** The unit's state task through its commands, the state and the moves that task
//!   has, the condition's judgement, the records the `SET` list makes, and the page's record of what
//!   became of each branch.
//! - **Must not know.** How the page's branches were chosen, who asked for the change, or how the
//!   state task saves its records or moves them.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::ops::Range;

use nervix_execution::CooperativeUnits;
use nervix_models::StateChangeFailure;
use nervix_primitives::sync::{Arc, CancellationToken, mpsc, oneshot};
use nervix_vm::TypedArray;

use super::{
    RecordChange, StateChangeUnit,
    branch::{ChangeEnd, ChangeTicket, change_ticket},
    judge::{BranchVerdict, ExecutorClosed, NumberedRows, RowsToJudge, UnitCondition},
    lookup::{RecordLookup, StatePlace},
    moves::VisitedKeys,
    page::{ChangePage, PageCut},
    record_update::RecordUpdate,
};
use crate::runtime::{
    BranchKey, Runtime, StateAuthorityError,
    entity_gate::NodeQuiesceWorkGuard,
    materialized_partition_moves::{MaterializedPartitionMoves, RelayStateCommand},
    materialized_state::{
        CorrectedRecord, MaterializedRelayStateOriginator, PublishedMaterializedRow,
    },
    state_table_filter::{CompiledStateTableFilter, StateTableFilterError},
};

/// What a statement asks the state task of one unit of a materialized relay.
pub(in crate::runtime) enum RecordsChange {
    /// Find the records of a page's branches, once each has settled in the unit or elsewhere.
    Find(RecordLookup),
    /// Change records the statement selected, and answer for each what became of it.
    ///
    /// The request carries the admission of its page, so the unit counts it as its work until the
    /// task is done with it, whatever became of the statement.
    Apply {
        work: Arc<NodeQuiesceWorkGuard>,
        records: SelectedRecords,
        ticket: ChangeTicket<Vec<RecordEnd>>,
    },
}

/// Records a statement selected, as its page read them, and what the state task does with them.
pub(in crate::runtime) enum SelectedRecords {
    Drop(Vec<PublishedMaterializedRow>),
    Correct(Vec<CorrectedRecord>),
}

/// What became of one record a statement had a unit change.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum RecordEnd {
    /// The record is gone from its branch, or its branch has the corrected one.
    Changed,
    /// The unit had no record of the branch any more: the branch lost it, or the unit forgot it
    /// because the unit the branch's key moved to has it now.
    Absent,
    /// The unit had given the record to the unit the branch's key moved to, and left it alone.
    GivenAway,
}

impl Runtime {
    /// Changes the records `selected` in materialized relay state as the statement that selected
    /// them has it, and answers for each what became of it.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a statement changes the records it selected a chunk at a time"
        )
    )]
    pub(in crate::runtime) async fn change_materialized_records(
        &self,
        state: &mut MaterializedRelayStateOriginator,
        moves: Option<&MaterializedPartitionMoves>,
        selected: SelectedRecords,
    ) -> Result<Vec<RecordEnd>, error_stack::Report<StateAuthorityError>> {
        match selected {
            SelectedRecords::Drop(selected) => {
                self.drop_materialized_records(state, moves, &selected)
                    .await
            }
            SelectedRecords::Correct(corrected) => {
                Self::correct_materialized_records(state, moves, corrected)
            }
        }
    }

    /// Puts the records `corrected` in place of the ones they were computed from.
    ///
    /// All of them are stored at once or, when the unit lost its authority over the state, none is,
    /// and the unit's task cannot be ended in between. A statement that goes on with the unit's next
    /// task therefore never computes new values from ones it stored itself.
    ///
    /// A branch that took in a newer record since its own was read keeps that record, as if it had
    /// arrived right after the correction. A branch that lost its record gets none, and a record the
    /// unit gave away in its `moves` stays as it is. No branch begins or ends to hold a record, so
    /// no reader that waits for one is woken.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a statement corrects the records it selected a chunk at a time"
        )
    )]
    fn correct_materialized_records(
        state: &mut MaterializedRelayStateOriginator,
        moves: Option<&MaterializedPartitionMoves>,
        corrected: Vec<CorrectedRecord>,
    ) -> Result<Vec<RecordEnd>, error_stack::Report<StateAuthorityError>> {
        let mut ends = Vec::with_capacity(corrected.len());
        let mut stored = Vec::with_capacity(corrected.len());
        for corrected in corrected {
            let branch = corrected.of.branch();
            if !state.read().holds_row(branch) {
                ends.push(RecordEnd::Absent);
            } else if moves.is_some_and(|moves| moves.gave_away(state, branch)) {
                ends.push(RecordEnd::GivenAway);
            } else {
                ends.push(RecordEnd::Changed);
                stored.push(corrected);
            }
        }
        state.correct(stored)?;
        Ok(ends)
    }

    /// Drops the records `selected` from materialized relay state, which wakes the readers that wait
    /// on the branches the state holds. Answers for each what became of it.
    ///
    /// A branch that took in a newer record since `selected` was read keeps that record, as if it
    /// had arrived right after the drop. A branch that already lost its record loses nothing, and
    /// a record the unit gave away in its `moves` stays as it is.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a statement drops the records it selected once for each page"
        )
    )]
    async fn drop_materialized_records(
        &self,
        state: &mut MaterializedRelayStateOriginator,
        moves: Option<&MaterializedPartitionMoves>,
        selected: &[PublishedMaterializedRow],
    ) -> Result<Vec<RecordEnd>, error_stack::Report<StateAuthorityError>> {
        let mut ends = Vec::with_capacity(selected.len());
        let mut units = CooperativeUnits::new();
        let mut outcome = Ok(());
        for selected in selected {
            units.item().await;
            let Some(held) = state.read().published_record(selected.branch()) else {
                ends.push(RecordEnd::Absent);
                continue;
            };
            if moves.is_some_and(|moves| moves.gave_away(state, selected.branch())) {
                ends.push(RecordEnd::GivenAway);
                continue;
            }
            if held.same_record(selected)
                && let Err(error) = state.remove_key(selected.branch())
            {
                outcome = Err(error);
                break;
            }
            ends.push(RecordEnd::Changed);
        }
        outcome.map(|()| ends)
    }
}

/// A change of the records one unit of a materialized relay keeps.
pub(super) struct RelayRecordsChange<'a> {
    pub(super) unit: &'a StateChangeUnit,
    /// Which branch keys of the unit the page visits.
    pub(super) visited: VisitedKeys,
    pub(super) commands: &'a mpsc::Sender<RelayStateCommand>,
    /// How many fields the relay's record has.
    pub(super) fields: usize,
    /// Which records change, or nothing when every record does.
    pub(super) condition: Option<&'a UnitCondition>,
    /// What becomes of them.
    pub(super) change: &'a RecordChange,
    pub(super) stop: &'a CancellationToken,
}

/// A branch of the page with the record it keeps.
pub(super) struct FoundRecord {
    pub(super) position: usize,
    pub(super) record: PublishedMaterializedRow,
}

/// The records of a page's branches as rows of the relay's table, one for each branch.
struct RecordsAsRows<'a> {
    records: &'a [FoundRecord],
    fields: usize,
    numbered: NumberedRows,
}

impl RowsToJudge for RecordsAsRows<'_> {
    fn numbered(&self) -> &NumberedRows {
        &self.numbered
    }

    fn key(&self, branch: usize) -> Option<&BranchKey> {
        self.records[branch].record.branch().as_ref()
    }

    fn state_columns(
        &self,
        filter: &CompiledStateTableFilter,
        rows: Range<usize>,
    ) -> error_stack::Result<Vec<TypedArray>, StateTableFilterError> {
        let rows = self.records[rows]
            .iter()
            .map(|found| found.record.row())
            .collect::<Vec<_>>();
        filter.project_materialized_rows(self.fields, &rows)
    }
}

impl RelayRecordsChange<'_> {
    /// Changes every branch of `page`. The state task changes the records it is handed together, so
    /// the branches it has not changed a record of when it ends are all left to its successor.
    pub(super) async fn change(&self, page: &mut ChangePage) -> Result<(), PageCut> {
        let found = self.find(page).await?;
        let selected = match self.condition {
            Some(condition) => self.select(condition, found, page).await?,
            None => found,
        };
        match self.change {
            RecordChange::Drop => {
                let mut positions = Vec::with_capacity(selected.len());
                let mut records = Vec::with_capacity(selected.len());
                for FoundRecord { position, record } in selected {
                    positions.push(position);
                    records.push(record);
                }
                self.apply(positions, SelectedRecords::Drop(records), page)
                    .await
            }
            RecordChange::Update(update) => self.correct(update, selected, page).await,
        }
    }

    /// Has `update` correct the records of `selected`, chunk after chunk in the page's order.
    ///
    /// A record whose new values cannot be computed stays as it is, and its branch failed. The new
    /// values of a chunk are computed outside the unit's admitted work, since they may wait for
    /// memory or for processor time as long as the statement does. They are in place before the next
    /// chunk is computed, so a page needs memory for the new values of one chunk only.
    async fn correct(
        &self,
        update: &RecordUpdate,
        mut selected: Vec<FoundRecord>,
        page: &mut ChangePage,
    ) -> Result<(), PageCut> {
        while !selected.is_empty() {
            nervix_primitives::task::consume_budget().await;
            let executor = self.unit.runtime.executor();
            let computed = update.compute_first(executor, self.fields, &selected);
            let rows = match self.unit.until(computed, self.stop).await? {
                Ok(rows) => rows,
                Err(ExecutorClosed) => return Err(self.unit.cut(self.stop).await),
            };
            let following = selected.split_off(rows.len());
            let mut positions = Vec::with_capacity(rows.len());
            let mut corrected = Vec::with_capacity(rows.len());
            for (FoundRecord { position, record }, row) in selected.into_iter().zip(rows) {
                match row {
                    Some(row) => {
                        positions.push(position);
                        corrected.push(CorrectedRecord { of: record, row });
                    }
                    None => page.failed(position, StateChangeFailure::AssignmentFailed),
                }
            }
            self.apply(positions, SelectedRecords::Correct(corrected), page)
                .await?;
            selected = following;
        }
        Ok(())
    }

    /// Hands `records`, the ones of the branches at `positions` of `page`, to the unit's state task
    /// as admitted work of the unit, and settles each branch by what the task did with its record.
    async fn apply(
        &self,
        positions: Vec<usize>,
        records: SelectedRecords,
        page: &mut ChangePage,
    ) -> Result<(), PageCut> {
        if positions.is_empty() {
            return Ok(());
        }
        let work = self.unit.admit(self.stop).await?;
        let (ticket, change) = change_ticket();
        self.ask(RecordsChange::Apply {
            work,
            records,
            ticket,
        })
        .await;
        match change.end(self.stop).await {
            ChangeEnd::Applied(ends) => {
                for (position, end) in positions.into_iter().zip(ends) {
                    match end {
                        RecordEnd::Changed => page.changed(position, 1),
                        RecordEnd::Absent => match self.visited {
                            VisitedKeys::Placed(_) => page.absent(position),
                            // The unit the key belongs to may have taken the record since the page
                            // found it here, and is asked for the key next.
                            VisitedKeys::Misplaced => page.elsewhere(position),
                        },
                        RecordEnd::GivenAway => page.elsewhere(position),
                    }
                }
                Ok(())
            }
            ChangeEnd::Withdrawn | ChangeEnd::NotBegun | ChangeEnd::Interrupted => {
                Err(self.unit.cut(self.stop).await)
            }
        }
    }

    /// Asks the unit's state task for the record of every branch of `page`. A branch without a
    /// record, or whose record is another unit's to change, is settled.
    async fn find(&self, page: &mut ChangePage) -> Result<Vec<FoundRecord>, PageCut> {
        let (response, places) = oneshot::channel();
        let positions = page.open().collect::<Vec<_>>();
        let keys = positions.iter().map(|position| page.key(*position).clone());
        let lookup = RecordLookup::new(self.visited.clone(), keys, response);
        let answered = async {
            self.ask(RecordsChange::Find(lookup)).await;
            places.await.ok()
        };
        let Some(places) = self.unit.until(answered, self.stop).await? else {
            return Err(self.unit.cut(self.stop).await);
        };
        let mut found = Vec::with_capacity(positions.len());
        for (position, place) in positions.into_iter().zip(places) {
            match place {
                StatePlace::Here { state, own } => {
                    if own {
                        page.has_own_rows(position);
                    }
                    found.push(FoundRecord {
                        position,
                        record: state,
                    });
                }
                StatePlace::Absent => page.absent(position),
                StatePlace::Elsewhere => page.elsewhere(position),
            }
        }
        Ok(found)
    }

    /// Keeps the records of `found` that `condition` selects. The other branches are settled.
    async fn select(
        &self,
        condition: &UnitCondition,
        found: Vec<FoundRecord>,
        page: &mut ChangePage,
    ) -> Result<Vec<FoundRecord>, PageCut> {
        let rows = RecordsAsRows {
            records: &found,
            fields: self.fields,
            numbered: NumberedRows::of(found.iter().map(|_| 1)),
        };
        let judged = self.unit.judge(condition, &rows, self.stop).await?;
        let RecordsAsRows { numbered, .. } = rows;
        let mut selected = Vec::new();
        for (branch, found) in found.into_iter().enumerate() {
            match judged.of_branch(&numbered, branch) {
                BranchVerdict::Decided { matched, .. } => {
                    if matched.count_set_bits() == 0 {
                        page.changed(found.position, 0);
                    } else {
                        selected.push(found);
                    }
                }
                BranchVerdict::Failed(failure) => page.failed(found.position, failure),
            }
        }
        Ok(selected)
    }

    /// Hands `change` to the unit's state task, unless the statement is called off first. A change
    /// that was not handed over is dropped, which its other side sees.
    async fn ask(&self, change: RecordsChange) {
        nervix_primitives::select! {
            biased;
            () = self.stop.cancelled() => {}
            // A task that takes no more commands has ended, and dropped the change.
            _sent = self.commands.send(RelayStateCommand::ChangeRecords(change)) => {}
        }
    }
}
