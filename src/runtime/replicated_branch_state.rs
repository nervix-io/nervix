//! Layer: data plane.
//! Owns: one branch's published generations, replica progress, checkpoint-catalog registration,
//! publication requests, and persistence through its snapshot codec.
//! May depend on: typed state placement, generation publication, checkpoint replication, the
//! state store, and processor snapshot requests.
//! Must not know: live processor state, snapshot encoding or restore rules, control-plane
//! transactions, or Plexus parsing.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "branch tasks publish immutable state through this owner; checkpoint waits \
                  declare their lifecycle context"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::input(
        plans,
        reason = "state is installed from typed placements and snapshots, never configuration \
                  Models"
    )
)]

use std::{fmt::Debug, future::Future};

use nervix_checkpoint_replication::CheckpointReplication;
use nervix_execution::{Executor, HeldBytes, HeldLine};
use nervix_primitives::sync::{Arc, mpsc, oneshot};

use super::{
    ProcessorSnapshotRequest, RuntimeStateOperationError, RuntimeStatePlacement,
    RuntimeStateResult, RuntimeStateStore,
    branch_checkpoint_catalog::{BranchCheckpointCatalog, CatalogRegistration},
    published_generation::PublishedGenerations,
    snapshot_staging::SnapshotStaging,
};

/// The state-specific persistence boundary for an immutable branch generation.
///
/// The codec owns its published representation and how it writes that representation, including
/// bounded sealing when needed. Each branch's state holds one value of the codec, which keeps what
/// writing that branch needs besides its generations; a codec that needs nothing takes no space and
/// is its own default.
/// The branch-state owner records persistence only after it succeeds.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "snapshot codecs write immutable generations at periodic and final checkpoint \
                  boundaries"
    )
)]
pub(super) trait BranchSnapshotCodec: Debug + Send + Sync + Sized + 'static {
    type Published: Debug + Send + Sync + 'static;

    /// Writes the generation published after `after_lsm` and returns its revision, or nothing when
    /// there is none. A generation too large to encode in memory goes through a file of `staging`
    /// where that has room now, and otherwise straight into the store, so no save waits for room.
    fn persist_after(
        state: &ReplicatedBranchState<Self>,
        after_lsm: u64,
        store: &Arc<RuntimeStateStore>,
        executor: &Executor,
        staging: &SnapshotStaging,
    ) -> impl Future<Output = RuntimeStateResult<Option<u64>>> + Send;
}

/// The state one branch keeps beyond the task that alone changes its live processor state.
///
/// The task publishes immutable generations here; snapshots, replicas, handoff and replacement
/// tasks never borrow its live state. The carrier keeps the same placement, generation, progress
/// and catalog lifetimes for every snapshot codec, without another allocation or shared handle.
#[derive(Debug)]
pub(super) struct ReplicatedBranchState<C: BranchSnapshotCodec> {
    pub(super) placement: RuntimeStatePlacement,
    pub(super) generations: PublishedGenerations<C::Published>,
    pub(super) codec: C,
    replication: CheckpointReplication,
    /// Absent for a state that only encodes or checks a checkpoint.
    catalog: Option<CatalogRegistration>,
    pub(super) held_state: Option<HeldLine>,
    state_memory: Option<super::state_memory::ObserveStateMemory>,
    pub(super) state_observations: Option<super::state_memory::UnitStateObservations>,
}

impl<C: BranchSnapshotCodec> ReplicatedBranchState<C> {
    /// Retain the initial publication of a codec that needs nothing under its exact placement.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "builds the codec's own initial value once, as its branch's \
                                   state is installed")
    )]
    pub(super) fn from_generations(
        placement: RuntimeStatePlacement,
        generations: PublishedGenerations<C::Published>,
    ) -> Self
    where
        C: Default,
    {
        Self::with_codec(placement, generations, C::default())
    }

    /// Retain the initial publication `codec` writes under its exact placement.
    pub(super) fn with_codec(
        placement: RuntimeStatePlacement,
        generations: PublishedGenerations<C::Published>,
        codec: C,
    ) -> Self {
        Self {
            placement,
            generations,
            codec,
            replication: CheckpointReplication::new(),
            catalog: None,
            held_state: None,
            state_memory: None,
            state_observations: None,
        }
    }

    /// Register an owned branch's current generation and every later publication with its entity.
    pub(super) fn cataloged(mut self, catalog: &BranchCheckpointCatalog) -> Self {
        let revision = self.generations.load().revision;
        self.catalog = Some(catalog.register_in_line(
            self.placement.branch_key.clone(),
            self.placement.state,
            self.placement.checkpoint_lineage.current(),
            revision,
        ));
        self
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a state owner takes the line of its unit once, as it is opened"
        ),
        nervix::dispatch(reason = "the reader measures one immutable, published branch generation")
    )]
    pub(super) fn account(
        mut self,
        runtime: &super::Runtime,
        measure: fn(
            &super::published_generation::Generation<C::Published>,
            &mut super::state_memory::StateMemoryMeasure,
        ),
    ) -> Self {
        let read = self.generations.reader();
        let unit = self.placement.unit_ref();
        self.held_state = Some(runtime.state_line(&unit));
        let observations = runtime.unit_state_observations(unit);
        self.state_memory = Some(
            observations.observe(super::state_memory::StateReading::Kept, move |memory| {
                measure(&read.load_full(), memory)
            }),
        );
        self.state_observations = Some(observations);
        self
    }

    pub(super) fn replication(&self) -> &CheckpointReplication {
        &self.replication
    }

    /// Publish the branch task's current value before recording its revision in the catalog.
    pub(super) fn publish(&self, value: C::Published) {
        self.publish_with_memory(value, None, 0);
    }

    pub(super) fn publish_with_memory(
        &self,
        value: C::Published,
        private: Option<HeldBytes>,
        owner_bytes: u64,
    ) {
        let revision = self
            .generations
            .publish_accounted(value, private, owner_bytes);
        if let Some(catalog) = &self.catalog {
            catalog.record_in_line(self.placement.checkpoint_lineage.current(), revision);
        }
    }

    /// Offer the newest generation the branch task published ahead of its offer: from now on the
    /// catalog names it to the entity's replicas and the next periodic write owes it to the disk.
    /// Does nothing when the branch task published none since the last offer.
    pub(super) fn offer_newest(&self) {
        let Some(revision) = self.generations.offer_newest() else {
            return;
        };
        if let Some(catalog) = &self.catalog {
            catalog.record_in_line(self.placement.checkpoint_lineage.current(), revision);
        }
    }

    /// Ask the branch task to publish only when its live state changed since its last publication.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "periodic and stopping checkpoint tasks request publication outside record \
                      execution"
        )
    )]
    pub(super) async fn request_publication(
        &self,
        snapshot_requests: &mpsc::Sender<ProcessorSnapshotRequest>,
    ) -> RuntimeStateResult<()> {
        if !self.generations.is_live_dirty() {
            return Ok(());
        }
        self.ask_branch(snapshot_requests).await
    }

    /// Ask the branch task to publish, and wait for its answer. It answers between two of its
    /// events, so what it has published by then holds the whole of the event it runs now.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "periodic and stopping checkpoint tasks request publication outside record \
                      execution"
        )
    )]
    pub(super) async fn ask_branch(
        &self,
        snapshot_requests: &mpsc::Sender<ProcessorSnapshotRequest>,
    ) -> RuntimeStateResult<()> {
        let placement = &self.placement;
        let (response_tx, response_rx) = oneshot::channel();
        snapshot_requests.send(response_tx).await.map_err(|_| {
            RuntimeStateOperationError::checkpoint(format!(
                "{} '{}' snapshot owner is unavailable",
                placement.kind.as_str(),
                placement.identifier.as_str()
            ))
        })?;
        let response = response_rx.await.map_err(|_| {
            RuntimeStateOperationError::checkpoint(format!(
                "{} '{}' snapshot owner dropped its response",
                placement.kind.as_str(),
                placement.identifier.as_str()
            ))
        })?;
        response.map_err(|error| RuntimeStateOperationError::checkpoint(format!("{error:#}")))
    }

    /// Persist a generation newer than the last successful write, without borrowing live state.
    ///
    /// This remains usable after the branch task has ended. An unsuccessful write never advances
    /// persistence progress, and writing an earlier captured generation cannot move it backwards.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "periodic and final checkpoint tasks persist an immutable generation through \
                      its codec"
        )
    )]
    pub(super) async fn persist_published(
        &self,
        store: &Arc<RuntimeStateStore>,
        executor: &Executor,
        staging: &SnapshotStaging,
    ) -> RuntimeStateResult<Option<u64>> {
        let after_lsm = self.generations.last_persisted_lsm();
        let persisted = C::persist_after(self, after_lsm, store, executor, staging).await?;
        if let Some(revision) = persisted {
            self.generations.record_persisted(revision);
        }
        Ok(persisted)
    }
}
