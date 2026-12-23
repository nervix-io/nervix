//! The held rows of a reorderer branch on the node that runs it: opening its copy, and storing the
//! newest one for a replica or a handoff to read.
//!
//! Layer: data plane.
//! - **Owns.** Which stored or transferred copy a starting branch continues from, the charge that
//!   covers reading it, and storing the newest publication before another node is offered it.
//! - **Depends on.** Replicated held rows, the state store, snapshot staging and the replication
//!   routing.
//! - **Must not know.** How a copy is encoded, when a branch publishes or releases its rows, or
//!   where a unit is placed.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use super::*;
use crate::runtime::reorderer_state::HeldRowSchemas;

impl Runtime {
    /// The held rows of `placement`, for the branch task that starts for it: the state its previous
    /// task on this node left, or the copy a transfer or an earlier run left in this node's store.
    ///
    /// A copy is read whole under one charge of its exact length, whatever the branch held, and is
    /// opened before the state is routed.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "installs the held rows a branch continues with when it is created"
        )
    )]
    pub(in crate::runtime) async fn replicated_reorderer_state(
        &self,
        placement: RuntimeStatePlacement,
        schemas: &Arc<HeldRowSchemas>,
        executor: &Executor,
    ) -> error_stack::Result<Arc<ReplicatedReordererState>, RuntimePersistenceError> {
        if !self.holds_transferred_copy(&placement)
            && let Some(state) = self.routed_reorderer_state(&placement)
        {
            return Ok(state);
        }
        let resumed = self.read_selected_copy(&placement).await?;
        // The record of a transfer goes with the copy the branch read for it.
        self.take_transferred_runtime_state_copy(&placement);
        let initial = resumed.map(|resumed| (resumed.entry, resumed.charge));
        let catalog = self.branch_checkpoint_catalog(&placement);
        let state = Arc::new(
            ReplicatedReordererState::new(placement.clone(), initial, schemas, executor)
                .await?
                .counted(self)
                .cataloged(&catalog),
        );
        self.publish_state_replication_route(&placement, ReplicatedState::Reorderer(state.clone()));
        Ok(state)
    }

    /// The held rows this node's replication route for `placement` leads to, whether or not the
    /// unit's assignment still names them. A handoff that missed them would carry the last saved
    /// copy, with rows the freeze has just given back to their sources.
    fn routed_reorderer_state(
        &self,
        placement: &RuntimeStatePlacement,
    ) -> Option<Arc<ReplicatedReordererState>> {
        let route = self.inner.state_replication_routing.resolve(placement)?;
        let routed = route.state()?;
        match routed.as_ref() {
            ReplicatedState::Reorderer(state) => Some(Arc::clone(state)),
            _ => None,
        }
    }

    /// Answer a replica that asks for the held rows of `state` after `after`, from this node's
    /// store, which holds the newest publication before another node is offered it.
    ///
    /// The copy is saved as the snapshot task saves it, through a file when it is large, so it never
    /// has to fit one memory class for the sake of a replica. Where that file would have to wait for
    /// staging room, the replica is answered with the copy saved before it, if that is new to the
    /// replica, and is offered the newest one once the branch's snapshot task has saved it.
    pub(super) async fn answer_held_rows_request(
        &self,
        state: &ReplicatedReordererState,
        store: &RuntimeStateStore,
        after: Option<nervix_models::CheckpointRevision>,
    ) -> error_stack::Result<Option<CheckpointSource>, StateReplicationError> {
        let placement = &state.placement;
        let capture = || StateReplicationError::Capture {
            placement: placement.clone(),
        };
        let published = state.generations.load().revision;
        let lineage = placement.checkpoint_lineage.current();
        if after.is_some_and(|after| {
            nervix_models::CheckpointRevision::new(lineage, published) <= after
        }) {
            return Ok(None);
        }
        let revision = nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "the explicit state-snapshot response stores one branch's newest generation outside \
             record execution",
            state.store_newest_now(store, &self.inner.executor, &self.inner.snapshot_staging)
        )
        .await
        .change_context_lazy(capture)?;
        if after.is_some_and(|after| revision <= after) {
            return Ok(None);
        }
        // Only a revision the live state stored answers the request.
        let selected = store
            .selected_copy(placement)
            .change_context_lazy(capture)?;
        match selected {
            Some(copy) if copy.metadata.revision() == revision => {
                Ok(Some(CheckpointSource::stored(copy)))
            }
            Some(_) | None => Ok(None),
        }
    }

    /// The copy a handoff carries of a reorderer branch's held rows.
    ///
    /// The freeze has just made its newest publication the empty one: the rows the branch still
    /// holds are cut as it stops, and their sources send them again. A copy whose branch this node
    /// never built travels as it was stored, because nobody was told anything about its rows.
    pub(super) async fn held_rows_handoff_checkpoint(
        &self,
        placement: &RuntimeStatePlacement,
        store: &RuntimeStateStore,
    ) -> OwnershipHandoffResult<Option<PersistedRuntimeStateEntry>> {
        if let Some(state) = self.routed_reorderer_state(placement) {
            state
                .store_newest(store, &self.inner.executor, &self.inner.snapshot_staging)
                .await
                .change_context(OwnershipHandoffError::Persistence)?;
        }
        store
            .latest_snapshot(placement)
            .change_context(OwnershipHandoffError::Persistence)
    }
}
