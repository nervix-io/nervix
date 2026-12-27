//! The held rows of a reorderer branch and the waiting records of a correlator branch on the node
//! that runs it: opening its copy, and storing the newest one for a replica or a handoff to read.
//!
//! Layer: data plane.
//! - **Owns.** Which stored or transferred copy a starting branch continues from, the charge that
//!   covers reading it, and storing the newest publication before another node is offered it.
//! - **Depends on.** Replicated held rows and waiting records, the state store, snapshot staging and
//!   the replication routing.
//! - **Must not know.** How a copy is encoded, when a branch publishes or releases its rows, or
//!   where a unit is placed.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use super::*;
use crate::runtime::reorderer_state::HeldRowSchemas;

/// The state of a branch whose rows can exceed what one memory class holds, so another node reads
/// its copies from this node's store alone.
pub(super) enum HeldRowsState {
    Correlator(Arc<ReplicatedCorrelatorState>),
    Reorderer(Arc<ReplicatedReordererState>),
}

/// The waiting records of a starting correlator branch, with the charge that covers the bytes of
/// their copy while the branch reads them.
pub(in crate::runtime) struct OpenedCorrelatorState {
    pub(in crate::runtime) state: Arc<ReplicatedCorrelatorState>,
    pub(in crate::runtime) charge: Option<nervix_execution::Reservation>,
}

impl HeldRowsState {
    /// The held rows or waiting records `state` publishes, or none for a state of another kind.
    pub(super) fn of(state: &ReplicatedState) -> Option<Self> {
        match state {
            ReplicatedState::Correlator(state) => Some(Self::Correlator(Arc::clone(state))),
            ReplicatedState::Reorderer(state) => Some(Self::Reorderer(Arc::clone(state))),
            _ => None,
        }
    }

    fn placement(&self) -> &RuntimeStatePlacement {
        match self {
            Self::Correlator(state) => &state.placement,
            Self::Reorderer(state) => &state.placement,
        }
    }

    /// The copy a handoff of the branch carries: it holds no row, because the freeze gives every row
    /// the branch holds back to its source.
    pub(super) async fn empty_checkpoint(
        &self,
        executor: &Executor,
    ) -> error_stack::Result<PersistedRuntimeStateEntry, RuntimePersistenceError> {
        match self {
            Self::Correlator(state) => {
                let payload = ReplicatedCorrelatorState::empty_copy(0, executor)
                    .change_context(RuntimePersistenceError::CorrelatorSnapshot)?;
                Ok(PersistedRuntimeStateEntry {
                    lineage: state.placement.checkpoint_lineage.current(),
                    lsm: 0,
                    payload,
                })
            }
            Self::Reorderer(state) => {
                ReplicatedReordererState::empty_snapshot(&state.placement, executor).await
            }
        }
    }

    /// The revision of the copy the branch published last.
    fn published_revision(&self) -> nervix_models::CheckpointRevision {
        let revision = match self {
            Self::Correlator(state) => state.generations.load().revision,
            Self::Reorderer(state) => state.generations.load().revision,
        };
        let lineage = self.placement().checkpoint_lineage.current();
        nervix_models::CheckpointRevision::new(lineage, revision)
    }

    /// Makes `store` hold the copy published last, and returns its revision.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a replica's request and a handoff persist an immutable generation before \
                      they read it back"
        )
    )]
    async fn store_newest(
        &self,
        store: &Arc<RuntimeStateStore>,
        executor: &Executor,
        staging: &SnapshotStaging,
    ) -> RuntimeStateResult<nervix_models::CheckpointRevision> {
        match self {
            Self::Correlator(state) => state.store_newest(store, executor, staging).await,
            Self::Reorderer(state) => state.store_newest(store, executor, staging).await,
        }
    }
}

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
            && let Some(HeldRowsState::Reorderer(state)) = self.routed_held_rows(&placement)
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

    /// The waiting records of `placement`, for the branch task that starts for it, found as
    /// [`Self::replicated_reorderer_state`] finds held rows.
    ///
    /// The branch opens the copy itself, under the charge that covers its bytes until then.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "installs the waiting records a branch continues with when it is created"
        )
    )]
    pub(in crate::runtime) async fn replicated_correlator_state(
        &self,
        placement: RuntimeStatePlacement,
    ) -> error_stack::Result<OpenedCorrelatorState, RuntimePersistenceError> {
        if !self.holds_transferred_copy(&placement)
            && let Some(HeldRowsState::Correlator(state)) = self.routed_held_rows(&placement)
        {
            return Ok(OpenedCorrelatorState {
                state,
                charge: None,
            });
        }
        let resumed = self.read_selected_copy(&placement).await?;
        // The record of a transfer goes with the copy the branch read for it.
        self.take_transferred_runtime_state_copy(&placement);
        let (initial, charge) = ResumedCopy::into_parts(resumed);
        let catalog = self.branch_checkpoint_catalog(&placement);
        let state = ReplicatedCorrelatorState::counted(placement.clone(), initial, self)
            .change_context(RuntimePersistenceError::CorrelatorSnapshot)?;
        let state = Arc::new(state.cataloged(&catalog));
        self.publish_state_replication_route(
            &placement,
            ReplicatedState::Correlator(state.clone()),
        );
        Ok(OpenedCorrelatorState { state, charge })
    }

    /// The held rows or waiting records this node's replication route for `placement` leads to,
    /// whether or not the unit's assignment still names them. A handoff that missed them would carry
    /// the last saved copy, with rows the freeze has just given back to their sources.
    pub(super) fn routed_held_rows(
        &self,
        placement: &RuntimeStatePlacement,
    ) -> Option<HeldRowsState> {
        let route = self.inner.state_replication_routing.resolve(placement)?;
        let routed = route.state()?;
        HeldRowsState::of(routed.as_ref())
    }

    /// Answer a replica that asks for the held rows of `state` after `after`, from this node's
    /// store, which holds the newest publication before another node is offered it.
    ///
    /// The copy is saved as the snapshot task saves it, part by part when it is large, so it never
    /// has to fit one memory class for the sake of a replica.
    pub(super) async fn answer_held_rows_request(
        &self,
        state: &HeldRowsState,
        store: &Arc<RuntimeStateStore>,
        after: Option<nervix_models::CheckpointRevision>,
    ) -> error_stack::Result<Option<CheckpointSource>, StateReplicationError> {
        let placement = state.placement();
        let capture = || StateReplicationError::Capture {
            placement: placement.clone(),
        };
        if after.is_some_and(|after| state.published_revision() <= after) {
            return Ok(None);
        }
        let revision = nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "the explicit state-snapshot response stores one branch's newest generation outside \
             record execution",
            state.store_newest(store, &self.inner.executor, &self.inner.snapshot_staging)
        )
        .await
        .change_context_lazy(capture)?;
        // Only the revision the live state holds answers the request.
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

    /// The copy a handoff carries of a reorderer branch's held rows or a correlator branch's waiting
    /// records.
    ///
    /// The freeze has just made its newest publication the empty one: the rows the branch still
    /// holds are cut as it stops, and their sources send them again. A copy whose branch this node
    /// never built travels as it was stored, because nobody was told anything about its rows.
    pub(super) async fn held_rows_handoff_checkpoint(
        &self,
        placement: &RuntimeStatePlacement,
        store: &Arc<RuntimeStateStore>,
    ) -> OwnershipHandoffResult<Option<PersistedRuntimeStateEntry>> {
        if let Some(state) = self.routed_held_rows(placement) {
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
