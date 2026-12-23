//! Copying the saved state of a running unit as its planned handoff would, and leaving the store as
//! it was.
//!
//! Layer: data plane.
//! - **Owns.** The reads and the write that stand in for a handoff of one unit's state, and which
//!   placements they cover.
//! - **Depends on.** The placements a handoff of the unit carries, and the checkpoints this node's
//!   store selects for them.
//! - **Must not know.** Who asks, how long the copy may take, or what follows from it.
//!
//! A handoff captures a paused unit and copies what it captured. A running unit has no such capture,
//! so this copies the checkpoints the unit saved last. They cost what the captured ones would: the
//! same placements, read from the same store and written to one like it.
//!
//! The store names the chunks of a copy after its placement, its revision and its digest. A
//! checkpoint that is stored in chunks is therefore copied onto itself, byte for byte. One that is
//! stored in its header gets chunks nothing selects, and the store removes them once the copy is
//! let go.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a coordinator's question reads the checkpoints of one unit, as its handoff does"
    )
)]

use std::num::NonZeroU32;

use futures_util::stream::FuturesUnordered;

use super::{super::state_store::RuntimeStateStore, *};

/// What one reader of a rehearsed copy does with the checkpoints it reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RehearsedReader {
    /// Writes them to this node's store, as the node that takes the unit over does.
    Receives,
    /// Only reads them, as each further new unit does that takes a share of them.
    Reads,
}

impl Runtime {
    /// Copies what this node saved of `unit` as `readers` units that take it over at the same time
    /// would: each reads every checkpoint, one after another, and one of them writes them too.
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
            lifecycle.as_ref(),
        )?;
        // Nothing holds the lifecycle in memory while the checkpoints it names are copied.
        drop(lifecycle);
        let mut copies = FuturesUnordered::new();
        copies.push(self.copy_checkpoints(store, &placements, RehearsedReader::Receives));
        for _ in 1..readers.get() {
            copies.push(self.copy_checkpoints(store, &placements, RehearsedReader::Reads));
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
    ) -> OwnershipHandoffResult<Option<PersistedRuntimeStateEntry>> {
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
        match saved {
            Some(ResumedCopy { entry, .. }) => Ok(Some(entry)),
            None => self.empty_ownership_handoff_snapshot(&placement).map(Some),
        }
    }

    /// Copies the checkpoints this node's store selects for `placements`, one after another. A
    /// placement that saved none costs only the look.
    async fn copy_checkpoints(
        &self,
        store: &Arc<RuntimeStateStore>,
        placements: &HashSet<RuntimeStatePlacement>,
        reader: RehearsedReader,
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
                continue;
            };
            let metadata = selected.metadata;
            let source = CheckpointSource::stored(selected);
            match reader {
                RehearsedReader::Reads => self
                    .read_held_source(source)
                    .await
                    .change_context(OwnershipHandoffError::Persistence)?,
                RehearsedReader::Receives => {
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
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests;
