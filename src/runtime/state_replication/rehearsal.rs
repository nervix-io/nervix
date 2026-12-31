//! Reading and writing in a node's store what a planned handoff would read and write there, while
//! every unit keeps running, and leaving the store as it was.
//!
//! Layer: data plane.
//! - **Owns.** The reads and the writes that stand in for a handoff of one unit's state, which
//!   placements they cover, and the writes that stand in for a unit this node would take over.
//! - **Depends on.** The placements a handoff of the unit carries, the checkpoints this node's store
//!   selects for them, and which reorderer and correlator branches it
//!   runs.
//! - **Must not know.** Who asks, how long the writes may take, or what follows from them.
//!
//! A handoff captures a paused unit and copies what it captured. A running unit has no such capture,
//! so this copies the checkpoints the unit saved last. They cost what the captured ones would: the
//! same placements, read from the same store and written to one like it.
//!
//! A reorderer and a correlator are the exception. A branch of them gives the rows it holds back to
//! their sources as the handoff pauses it, and hands over that it holds none. So a copy writes that
//! for each such branch this node runs, and leaves the rows the branch saved alone.
//!
//! What a handoff takes on a slow disk is mostly the number of its writes, because it waits until
//! each one is on stable storage. It writes a share of every checkpoint for every unit that takes
//! state over, also where the share or the whole checkpoint is empty. So a copy writes the empty
//! ones too.
//!
//! The node that takes over a unit of a regrouped ingestor reads such shares, writes what it merged
//! from them, one checkpoint after another, and then writes a record of the unit. It reads its own
//! shares side by side, but from another node it fetches only so many checkpoints at a time. The
//! shares of running units were never made, so a read takes as many bytes of the saved checkpoint as
//! a share has on average. This node does not know what it would merge, so a small write stands in
//! for each merged checkpoint and for the record.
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
use nervix_interconnect::RehearsedShare;
use nervix_primitives::sync::Semaphore;

use super::{super::state_store::RuntimeStateStore, *};

impl Runtime {
    /// Reads what this node saved of `unit`, one checkpoint after another, and has `share` of each
    /// on stable storage before it reads the next, as a handoff does for one unit that takes that
    /// share over.
    ///
    /// Resolves once that is done. A copy that fails ends early and is logged: what the failure means
    /// for a real handoff is that handoff's to report.
    pub(crate) async fn rehearse_state_copy(
        &self,
        domain: &DomainName,
        unit: &NodeUnitRef,
        share: RehearsedShare,
    ) {
        if let Err(error) = self.copy_saved_state(domain, unit, share).await {
            log_failed_step(domain, unit, &error);
        }
    }

    /// Reads one of `shares` equal shares of what this node saved of each of `units`, for the node
    /// that would merge them: one checkpoint after another for each unit, the units side by side,
    /// and no more than `at_once` checkpoints at the same time.
    ///
    /// Resolves once that is done. The reads of a unit end early when one fails, which is logged.
    pub(crate) async fn rehearse_state_reads(
        &self,
        domain: &DomainName,
        units: &[NodeUnitRef],
        shares: NonZeroU32,
        at_once: usize,
    ) {
        self.read_saved_shares(domain, units, shares, &Semaphore::new(at_once))
            .await;
    }

    /// Reads one of `shares` equal shares of what this node saved of each of `units`, the units side
    /// by side, and each checkpoint once there is `room` for it.
    async fn read_saved_shares(
        &self,
        domain: &DomainName,
        units: &[NodeUnitRef],
        shares: NonZeroU32,
        room: &Semaphore,
    ) {
        let mut reads = FuturesUnordered::new();
        for unit in units {
            reads.push(async move {
                if let Err(error) = self.read_saved_share(domain, unit, shares, room).await {
                    log_failed_step(domain, unit, &error);
                }
            });
        }
        while let Some(()) = reads.next().await {
            nervix_primitives::task::consume_budget().await;
        }
    }

    /// Writes as many checkpoints as this node would merge for `unit` if it took it over, each on
    /// stable storage before the next one, and keeps none.
    ///
    /// Resolves once that is done. A write that fails ends it early and is logged.
    pub(crate) async fn rehearse_merged_state(&self, domain: &DomainName, unit: &NodeUnitRef) {
        if let Err(error) = self.write_merged_state(domain, unit).await {
            log_failed_step(domain, unit, &error);
        }
    }

    /// Writes one record, as this node would keep it of `unit` if it took it over, waits until it
    /// is on stable storage, and does not keep it.
    ///
    /// Resolves once that is done. A write that fails is logged.
    pub(crate) async fn rehearse_unit_record(&self, domain: &DomainName, unit: &NodeUnitRef) {
        if let Err(error) = self.write_for_unit_taken_over(domain, unit).await {
            log_failed_step(domain, unit, &error);
        }
    }

    async fn copy_saved_state(
        &self,
        domain: &DomainName,
        unit: &NodeUnitRef,
        share: RehearsedShare,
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
        self.copy_checkpoints(store, &placements, share).await
    }

    /// Reads one of `shares` equal shares of each checkpoint this node saved of `unit`, one after
    /// another, each once there is `room` for it. A checkpoint that was never saved costs only the
    /// look.
    async fn read_saved_share(
        &self,
        domain: &DomainName,
        unit: &NodeUnitRef,
        shares: NonZeroU32,
        room: &Semaphore,
    ) -> OwnershipHandoffResult<()> {
        let Some(store) = self.inner.state_store.as_ref() else {
            return Ok(());
        };
        let scheduled = self.ownership_handoff_scheduled_node(domain, &unit.node)?;
        for state in Self::states_of_a_whole_unit(&scheduled) {
            nervix_primitives::task::consume_budget().await;
            let placement = self.placement_of_a_whole_unit(domain, unit, state)?;
            self.inner
                .fault_injection
                .delay_ownership_handoff_checkpoint_read_if_armed(domain)
                .await;
            let _room = room
                .acquire()
                .await
                .assured("nothing closes the room for rehearsed reads");
            let selected = store
                .selected_copy(&placement)
                .change_context(OwnershipHandoffError::Persistence)?;
            let Some(selected) = selected else {
                continue;
            };
            let source = CheckpointSource::stored(selected);
            let share = source.length().div_ceil(u64::from(shares.get()));
            self.read_held_source(source, share)
                .await
                .change_context(OwnershipHandoffError::Persistence)?;
        }
        Ok(())
    }

    async fn write_merged_state(
        &self,
        domain: &DomainName,
        unit: &NodeUnitRef,
    ) -> OwnershipHandoffResult<()> {
        let scheduled = self.ownership_handoff_scheduled_node(domain, &unit.node)?;
        for _ in Self::states_of_a_whole_unit(&scheduled) {
            nervix_primitives::task::consume_budget().await;
            self.write_for_unit_taken_over(domain, unit).await?;
        }
        Ok(())
    }

    /// The states `scheduled` keeps of a whole unit and hands over with it. An ingestor keeps no
    /// others.
    fn states_of_a_whole_unit(scheduled: &ExecutionNode) -> Vec<RuntimeStateKind> {
        let mut states = Vec::new();
        for (_, state) in Self::replicated_states(scheduled) {
            if !state.is_branch_local() {
                states.push(state);
            }
        }
        states
    }

    /// Where this node saves `state` of the whole `unit`, which it runs.
    fn placement_of_a_whole_unit(
        &self,
        domain: &DomainName,
        unit: &NodeUnitRef,
        state: RuntimeStateKind,
    ) -> OwnershipHandoffResult<RuntimeStatePlacement> {
        self.run_state_placement_for_unit(
            domain,
            state,
            unit.node.kind,
            unit.node.identifier.clone(),
            unit.unit,
            None,
        )
        .change_context_lazy(|| OwnershipHandoffError::StatePlacement {
            kind: unit.node.kind,
            identifier: unit.node.identifier.clone(),
        })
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
        let placement =
            self.placement_of_a_whole_unit(domain, unit, RuntimeStateKind::BranchLru)?;
        let saved = self
            .read_selected_copy(&placement)
            .await
            .change_context(OwnershipHandoffError::Persistence)?;
        let lifecycle = match saved {
            Some(saved) => saved,
            None => ResumedCopy {
                entry: self.empty_ownership_handoff_snapshot(&placement)?,
                charge: self
                    .inner
                    .executor
                    .charge_nothing(nervix_execution::DataKind::Quiesce),
            },
        };
        Ok(Some(lifecycle))
    }

    /// Reads the checkpoints this node's store selects for `placements`, one after another, and
    /// writes `share` of each. State of the whole unit that was never saved is handed over as empty
    /// state, so it is written as that. State of a branch that was never saved costs only the look:
    /// there is no such state without its branch. A reorderer or correlator branch this node
    /// runs hands over that it holds no rows, whatever it saved, so that is written for it.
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
            if let Some(held) = self.routed_held_rows(placement) {
                let no_rows = held
                    .empty_checkpoint(&self.inner.executor)
                    .await
                    .change_context(OwnershipHandoffError::Persistence)?;
                self.write_and_let_go(store, placement, no_rows).await?;
                continue;
            }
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
                    let length = source.length();
                    self.read_held_source(source, length)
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

    /// Writes something small under a name of `unit`'s own, waits until it is on stable storage,
    /// and lets it go. This node may not run the unit yet, so nothing here places state for it.
    async fn write_for_unit_taken_over(
        &self,
        domain: &DomainName,
        unit: &NodeUnitRef,
    ) -> OwnershipHandoffResult<()> {
        let Some(store) = self.inner.state_store.as_ref() else {
            return Ok(());
        };
        let placement = RuntimeStatePlacement {
            checkpoint_lineage: CheckpointLineage::new(0).into(),
            domain: domain.clone(),
            state: RuntimeState::BranchAggregated,
            kind: unit.node.kind,
            identifier: unit.node.identifier.clone(),
            unit: unit.unit,
            branch_key: None,
        };
        self.write_empty_state(store, &placement).await
    }

    /// Writes the empty state of `placement`, which belongs to a whole unit, to `store`, waits until
    /// it is on stable storage, and lets it go.
    async fn write_empty_state(
        &self,
        store: &Arc<RuntimeStateStore>,
        placement: &RuntimeStatePlacement,
    ) -> OwnershipHandoffResult<()> {
        let empty = self.empty_ownership_handoff_snapshot(placement)?;
        self.write_and_let_go(store, placement, empty).await
    }

    /// Writes `state`, a small copy of `placement`, to `store`, waits until it is on stable storage,
    /// and lets it go.
    async fn write_and_let_go(
        &self,
        store: &Arc<RuntimeStateStore>,
        placement: &RuntimeStatePlacement,
        state: PersistedRuntimeStateEntry,
    ) -> OwnershipHandoffResult<()> {
        let charge = self
            .inner
            .executor
            .reserve_admission(nervix_execution::DataKind::Quiesce)
            .await
            .change_context(OwnershipHandoffError::Persistence)?;
        let written = store
            .write_held_copy(placement, state, charge)
            .await
            .change_context(OwnershipHandoffError::Persistence)?;
        drop(written);
        Ok(())
    }
}

/// Logs that this node could not go through what a handoff of `unit` would do here.
fn log_failed_step(domain: &DomainName, unit: &NodeUnitRef, error: &Report<OwnershipHandoffError>) {
    tracing::warn!(
        domain = domain.as_str(),
        kind = unit.node.kind.as_str(),
        identifier = unit.node.identifier.as_str(),
        unit = ?unit.unit,
        error = %format_args!("{error:#}"),
        "a step of a rehearsed handoff failed on this node"
    );
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests;
