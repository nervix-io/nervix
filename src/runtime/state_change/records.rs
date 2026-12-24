//! One page of a change of the records a materialized relay's branches keep.
//!
//! Layer: data plane.
//! - **Owns.** What a statement can ask the state task of a relay's unit, the order in which a
//!   page's records are found, judged and dropped, and what becomes of each record the task is to
//!   drop.
//! - **Depends on.** The unit's state task through its commands, the state and the moves that task
//!   has, the condition's judgement, and the page's record of what became of each branch.
//! - **Must not know.** How the page's branches were chosen, who asked for the change, or how the
//!   state task saves its records or moves them.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::ops::Range;

use nervix_execution::CooperativeUnits;
use nervix_primitives::sync::{Arc, CancellationToken, mpsc, oneshot};
use nervix_vm::TypedArray;

use super::{
    StateChangeUnit,
    branch::{ChangeEnd, ChangeTicket, change_ticket},
    judge::{BranchVerdict, NumberedRows, RowsToJudge, UnitCondition},
    lookup::{RecordLookup, StatePlace},
    moves::VisitedKeys,
    page::{ChangePage, PageCut},
};
use crate::runtime::{
    BranchKey, Runtime, StateAuthorityError,
    entity_gate::NodeQuiesceWorkGuard,
    materialized_partition_moves::{MaterializedPartitionMoves, RelayStateCommand},
    materialized_state::{MaterializedRelayStateOriginator, PublishedMaterializedRow},
    state_table_filter::{CompiledStateTableFilter, StateTableFilterError},
};

/// What a statement asks the state task of one unit of a materialized relay.
pub(in crate::runtime) enum RecordsChange {
    /// Find the records of a page's branches, once each has settled in the unit or elsewhere.
    Find(RecordLookup),
    /// Drop records the statement selected, and answer for each what became of it.
    ///
    /// The request carries the admission of its page, so the unit counts it as its work until the
    /// task is done with it, whatever became of the statement.
    Drop {
        work: Arc<NodeQuiesceWorkGuard>,
        records: Vec<PublishedMaterializedRow>,
        ticket: ChangeTicket<Vec<RecordEnd>>,
    },
}

/// What became of one record a statement had a unit drop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum RecordEnd {
    /// The record is gone from its branch.
    Dropped,
    /// The unit had no record of the branch any more: the branch lost it, or the unit forgot it
    /// because the unit the branch's key moved to has it now.
    Absent,
    /// The unit had given the record to the unit the branch's key moved to, and left it alone.
    GivenAway,
}

impl Runtime {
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
    pub(in crate::runtime) async fn drop_materialized_records(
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
            ends.push(RecordEnd::Dropped);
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
    /// Which records go, or nothing when every record does.
    pub(super) condition: Option<&'a UnitCondition>,
    pub(super) stop: &'a CancellationToken,
}

/// A branch of the page with the record it keeps.
struct FoundRecord {
    position: usize,
    record: PublishedMaterializedRow,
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
    /// Changes every branch of `page`. The state task drops the page's records together, so the
    /// branches it has not dropped a record of when it ends are all left to its successor.
    pub(super) async fn change(&self, page: &mut ChangePage) -> Result<(), PageCut> {
        let found = self.find(page).await?;
        let selected = match self.condition {
            Some(condition) => self.select(condition, found, page).await?,
            None => found,
        };
        if selected.is_empty() {
            return Ok(());
        }
        let work = self.unit.admit(self.stop).await?;
        let mut positions = Vec::with_capacity(selected.len());
        let mut records = Vec::with_capacity(selected.len());
        for FoundRecord { position, record } in selected {
            positions.push(position);
            records.push(record);
        }
        let (ticket, change) = change_ticket();
        self.ask(RecordsChange::Drop {
            work,
            records,
            ticket,
        })
        .await;
        match change.end(self.stop).await {
            ChangeEnd::Applied(ends) => {
                for (position, end) in positions.into_iter().zip(ends) {
                    match end {
                        RecordEnd::Dropped => page.changed(position, 1),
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
