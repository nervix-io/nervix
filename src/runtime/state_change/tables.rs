//! By which branch tables a statement goes over a unit, and their owners' word that they lack none
//! of its branches.
//!
//! A page changes the branches that the tables on its node name, and says that it is done with the
//! unit. A table that missed a branch, because the node was out of reach when the branch began or
//! moved, would have it say so too early. So the statement first has the tables' owners confirm
//! them, for as long as that takes. Its own wait is all that takes: records, reads and other
//! statements go on.
//!
//! Layer: data plane.
//! - **Owns.** Which partitions' tables name the branches of one unit, while the partition count
//!   changes and while it does not; a statement's question to the owners, which counts for as long
//!   as the unit's task runs; and whether a page can go by the tables on this node as they are now.
//! - **Depends on.** The partitions' branch tables with their owners' confirmation, the unit's part
//!   in a partition transition, and whether the unit's task restored its branches.
//! - **Must not know.** Which of the branches a page covers, what state they keep, how a statement
//!   passes the owners' word on to its next run, or who asked for the change.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_interconnect::state_change::{ConfirmedBranchTables, ConfirmedPartitions};
use nervix_models::ParametrizerName;
use nervix_primitives::sync::CancellationToken;

use super::{
    StateChangeUnit,
    page::{PageCut, UnitTables},
};
use crate::runtime::parametrizer_partition::ChangeConfirmation;

/// How a statement's question to the owners of a unit's branch tables ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TablesConfirmation {
    /// The owners confirmed the tables, so the unit's pages can go by them.
    Confirmed(ConfirmedBranchTables),
    /// The statement was called off.
    Stopped,
    /// The unit's task ended.
    UnitEnded,
}

impl StateChangeUnit {
    /// Has the owners of the tables that name the unit's branches confirm them, after this call
    /// began. It waits for as long as one of them is away, and leaves the unit to other statements
    /// meanwhile.
    pub(crate) async fn confirm_branch_tables(
        &self,
        stop: &CancellationToken,
    ) -> TablesConfirmation {
        match self.confirmed_partitions(stop).await {
            Ok(partitions) => TablesConfirmation::Confirmed(ConfirmedBranchTables {
                task: self.turn.task(),
                partitions,
            }),
            Err(PageCut::Stopped) => TablesConfirmation::Stopped,
            Err(PageCut::UnitEnded) => TablesConfirmation::UnitEnded,
        }
    }

    /// Of which partitions the owners confirmed their tables, once they did.
    async fn confirmed_partitions(
        &self,
        stop: &CancellationToken,
    ) -> Result<ConfirmedPartitions, PageCut> {
        // The unit answers for no branch before it restored them, and only then it knows whether a
        // table here may lack one.
        self.until(self.owner.restored(), stop).await?;
        let domain = &self.unit.entity.domain;
        if let Some(transition) = &self.transition {
            let located = self.runtime.locate_branches(domain, transition);
            match self.until(located, stop).await? {
                ChangeConfirmation::Confirmed => {
                    if !transition.needs_key_lookup() || !transition.is_current_unit() {
                        return Ok(ConfirmedPartitions::EachInChange);
                    }
                    let given = self.runtime.confirm_given_branches(domain, transition);
                    match self.until(given, stop).await? {
                        ChangeConfirmation::Confirmed => {
                            return Ok(ConfirmedPartitions::EachInChange);
                        }
                        // The unit's own table names all of its branches again.
                        ChangeConfirmation::Over => {}
                    }
                }
                // The unit's own table names all of its branches again.
                ChangeConfirmation::Over => {}
            }
        }
        if let Some(parametrizer) = &self.parametrizer {
            let own = self
                .runtime
                .confirm_partition_table(domain, parametrizer, self.unit.unit);
            if self.until(own, stop).await?.is_err() {
                // The node drops the unit's own partition only as it ends the unit's task.
                return Err(self.cut(stop).await);
            }
        }
        Ok(ConfirmedPartitions::Own)
    }

    /// Whether the statement has yet to have the tables confirmed in the unit's present task, going
    /// by `confirmed`, what their owners confirmed for it last. A unit without branches needs none.
    pub(super) fn lacks_confirmation(&self, confirmed: Option<&ConfirmedBranchTables>) -> bool {
        self.parametrizer.is_some() && self.confirmed_in_task(confirmed).is_none()
    }

    /// Of which partitions the owners confirmed their tables while the unit's present task ran.
    /// What they confirmed under another task says nothing about the tables here.
    fn confirmed_in_task(
        &self,
        confirmed: Option<&ConfirmedBranchTables>,
    ) -> Option<ConfirmedPartitions> {
        let confirmed = confirmed?;
        if confirmed.task != self.turn.task() {
            return None;
        }
        Some(confirmed.partitions)
    }

    /// The tables that name the unit's branches, as this node knows them now, or nothing while a
    /// page cannot go by them: `confirmed` does not cover them, or this node learned since that one
    /// of them may lack a branch.
    ///
    /// Until a key's entry has moved to its partition, the table of the partition the previous
    /// count placed it in names it. A key whose external partition was inherited has its partition
    /// decided by the records that arrive: until one does, only the unit that holds the key can
    /// answer for it, so its own table names every branch a unit has under such a count. When a
    /// replacement owner of that partition starts without a branch another partition already gave
    /// it, [`Self::confirm_branch_tables`] waits until the new owner has taken that branch over
    /// again and confirmed its table before any page goes by it.
    pub(super) fn confirmed_tables(
        &self,
        parametrizer: &ParametrizerName,
        confirmed: Option<&ConfirmedBranchTables>,
    ) -> Option<UnitTables<'_>> {
        let confirmed = self.confirmed_in_task(confirmed)?;
        let domain = &self.unit.entity.domain;
        let own = self.unit.unit;
        let transition = match confirmed {
            ConfirmedPartitions::Own => {
                let table = self
                    .runtime
                    .branch_table_to_change(domain, parametrizer, own)?;
                return Some(UnitTables {
                    tables: vec![table],
                    moving: None,
                });
            }
            ConfirmedPartitions::EachInChange => self.transition.as_ref()?,
        };
        let mut partitions = Vec::new();
        let mut moving = None;
        if !transition.needs_key_lookup() {
            partitions.extend(transition.catalog_peers());
            moving = Some(transition);
        }
        partitions.push(own);
        let mut tables = Vec::with_capacity(partitions.len());
        for partition in partitions {
            let table = self
                .runtime
                .moving_branch_table_to_change(domain, transition, partition)?;
            tables.push(table);
        }
        Some(UnitTables { tables, moving })
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[path = "tables_shuttle_tests.rs"]
mod shuttle_tests;
#[cfg(test)]
#[path = "tables_tests.rs"]
mod tests;
