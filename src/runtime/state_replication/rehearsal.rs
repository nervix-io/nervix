//! Writing to a node's store what a planned handoff would write to it, while every unit keeps
//! running, and leaving the store as it was.
//!
//! Layer: data plane.
//! - **Owns.** The reads and the writes that stand in for a handoff of one unit's state, which
//!   placements they cover, and the writes that stand in for the records of units taken over.
//! - **Depends on.** The placements a handoff of the unit carries, and the checkpoints this node's
//!   store selects for them.
//! - **Must not know.** Who asks, how long the writes may take, or what follows from them.
//!
//! A handoff captures a paused unit and copies what it captured. A running unit has no such capture,
//! so this copies the checkpoints the unit saved last. They cost what the captured ones would: the
//! same placements, read from the same store and written to one like it.
//!
//! What a handoff takes on a slow disk is mostly the number of its writes, because it waits until
//! each one is on stable storage. It writes a share of every checkpoint for every unit that takes
//! state over, also where the share or the whole checkpoint is empty. So a copy writes the empty
//! ones too.
//!
//! The store names the chunks of a copy after its placement, its revision and its digest. A
//! checkpoint that is stored in chunks is therefore copied onto itself, byte for byte. One that is
//! stored in its header, or not at all, gets chunks nothing selects, and the store removes them
//! once the copy is let go.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a coordinator's question goes through the checkpoints of one unit, as its \
                  handoff does"
    )
)]

use std::num::NonZeroU32;

use futures_util::stream::FuturesUnordered;

use super::{super::state_store::RuntimeStateStore, *};

/// The share one reader of a rehearsed copy writes of each checkpoint it reads. The shares of all
/// readers together are the checkpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RehearsedShare {
    Whole,
    Empty,
}

impl Runtime {
    /// Copies what this node saved of `unit` as `readers` units that divide it among them would, all
    /// at the same time: each reads one checkpoint after another, and has its share of it on stable
    /// storage before it reads the next.
    ///
    /// Resolves once that is done. A copy that fails ends early and is logged: what the failure means
    /// for a real handoff is that handoff's to report.
    pub(crate) async fn rehearse_state_copy(
        &self,
        domain: &DomainName,
        unit: &NodeUnitRef,
        readers: NonZeroU32,
    ) {
        if let Err(error) = self.copy_saved_state(domain, unit, readers).await {
            tracing::warn!(
                domain = domain.as_str(),
                kind = unit.node.kind.as_str(),
                identifier = unit.node.identifier.as_str(),
                unit = ?unit.unit,
                error = %format_args!("{error:#}"),
                "the rehearsed copy of a unit's saved state failed"
            );
        }
    }

    async fn copy_saved_state(
        &self,
        domain: &DomainName,
        unit: &NodeUnitRef,
        readers: NonZeroU32,
    ) -> OwnershipHandoffResult<()> {
        let Some(store) = self.inner.state_store.as_ref() else {
            return Ok(());
        };
        let scheduled = self.ownership_handoff_scheduled_node(domain, &unit.node)?;
        let lifecycle = self
            .saved_branch_lifecycle(domain, &scheduled, unit)
            .await?;
        let placements = self.expected_ownership_handoff_placements(
            domain,
            &scheduled,
            unit.unit,
            lifecycle.as_ref().map(|saved| &saved.entry),
        )?;
        // Nothing holds the lifecycle in memory while the checkpoints it names are copied.
        drop(lifecycle);
        let mut copies = FuturesUnordered::new();
        copies.push(self.copy_checkpoints(store, &placements, RehearsedShare::Whole));
        for _ in 1..readers.get() {
            copies.push(self.copy_checkpoints(store, &placements, RehearsedShare::Empty));
        }
        while let Some(copied) = copies.next().await {
            nervix_primitives::task::consume_budget().await;
            copied?;
        }
        Ok(())
    }

    /// The branch lifecycle this node saved for `unit`, which names the branches whose state a
    /// handoff carries, or one that names none when the unit saved none yet. `None` for a unit that
    /// keeps no lifecycle.
    async fn saved_branch_lifecycle(
        &self,
        domain: &DomainName,
        scheduled: &ExecutionNode,
        unit: &NodeUnitRef,
    ) -> OwnershipHandoffResult<Option<ResumedCopy>> {
        if !scheduled.keeps(OwnershipStateComponent::BranchLifecycle) {
            return Ok(None);
        }
        let placement = self
            .state_placement_for_unit(
                domain,
                RuntimeStateKind::BranchLru,
                unit.node.kind,
                unit.node.identifier.clone(),
                unit.unit,
                None,
            )
            .change_context_lazy(|| OwnershipHandoffError::StatePlacement {
                kind: unit.node.kind,
                identifier: unit.node.identifier.clone(),
            })?;
        let saved = self
            .read_stored_copy(&placement)
            .await
            .change_context(OwnershipHandoffError::Persistence)?;
        let lifecycle = match saved {
            Some(saved) => saved,
            None => ResumedCopy {
                entry: self.empty_ownership_handoff_snapshot(&placement)?,
                charge: self
                    .inner
                    .executor
                    .charge_nothing(MemoryClass::RestoreMetadata),
            },
        };
        Ok(Some(lifecycle))
    }

    /// Reads the checkpoints this node's store selects for `placements`, one after another, and
    /// writes `share` of each. State of the whole unit that was never saved is handed over as empty
    /// state, so it is written as that. State of a branch that was never saved costs only the look:
    /// there is no such state without its branch.
    async fn copy_checkpoints(
        &self,
        store: &Arc<RuntimeStateStore>,
        placements: &HashSet<RuntimeStatePlacement>,
        share: RehearsedShare,
    ) -> OwnershipHandoffResult<()> {
        for placement in placements {
            nervix_primitives::task::consume_budget().await;
            self.inner
                .fault_injection
                .delay_ownership_handoff_checkpoint_read_if_armed(&placement.domain)
                .await;
            let selected = store
                .selected_copy(placement)
                .change_context(OwnershipHandoffError::Persistence)?;
            let Some(selected) = selected else {
                if !placement.state.kind().is_branch_local() {
                    self.write_empty_state(store, placement).await?;
                }
                continue;
            };
            let metadata = selected.metadata;
            let source = CheckpointSource::stored(selected);
            match share {
                RehearsedShare::Empty => {
                    self.read_held_source(source)
                        .await
                        .change_context(OwnershipHandoffError::Persistence)?;
                    self.write_empty_state(store, placement).await?;
                }
                RehearsedShare::Whole => {
                    let written = self
                        .copy_held_source(store, source, placement, metadata)
                        .await
                        .change_context(OwnershipHandoffError::Persistence)?
                        .finish()
                        .await
                        .change_context(OwnershipHandoffError::Persistence)?
                        .into_held()
                        .await
                        .change_context(OwnershipHandoffError::Persistence)?;
                    // Letting the copy go removes its chunks, unless the unit's checkpoint selects
                    // the same ones.
                    drop(written);
                }
            }
        }
        Ok(())
    }

    /// Writes as many records as this node would keep of `units` if it took them over, each on
    /// stable storage before the next one, and keeps none.
    ///
    /// Resolves once that is done. A write that fails ends it early and is logged, as the copy of a
    /// unit's state is.
    pub(crate) async fn rehearse_unit_records(&self, domain: &DomainName, units: &[NodeUnitRef]) {
        let Some(store) = self.inner.state_store.as_ref() else {
            return;
        };
        for unit in units {
            nervix_primitives::task::consume_budget().await;
            // This node may not run the unit yet, so nothing here places state for it. Any small
            // write under a name of the unit's own costs what its record would.
            let record = RuntimeStatePlacement {
                checkpoint_lineage: CheckpointLineage::new(0).into(),
                domain: domain.clone(),
                state: RuntimeState::BranchAggregated,
                kind: unit.node.kind,
                identifier: unit.node.identifier.clone(),
                unit: unit.unit,
                branch_key: None,
            };
            if let Err(error) = self.write_empty_state(store, &record).await {
                tracing::warn!(
                    domain = domain.as_str(),
                    kind = unit.node.kind.as_str(),
                    identifier = unit.node.identifier.as_str(),
                    unit = ?unit.unit,
                    error = %format_args!("{error:#}"),
                    "the rehearsed record of a unit this node would take over failed"
                );
                return;
            }
        }
    }

    /// Writes the empty state of `placement` to `store`, waits until it is on stable storage, and
    /// lets it go.
    async fn write_empty_state(
        &self,
        store: &Arc<RuntimeStateStore>,
        placement: &RuntimeStatePlacement,
    ) -> OwnershipHandoffResult<()> {
        let charge = self
            .inner
            .executor
            .reserve_admission(MemoryClass::Bulk)
            .await
            .change_context(OwnershipHandoffError::Persistence)?;
        let empty = self.empty_ownership_handoff_snapshot(placement)?;
        let written = store
            .write_held_copy(placement, empty, charge)
            .await
            .change_context(OwnershipHandoffError::Persistence)?;
        drop(written);
        Ok(())
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests;
