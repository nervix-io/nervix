//! Layer: data plane.
//! Owns: answering a replica's state synchronization request with a correctly sourced revision.
//! May depend on: installed state handles, checkpoint storage and transfer sources.
//! Must not know: transport delivery or scheduling decisions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use super::{held_rows_state::HeldRowsState, *};

impl Runtime {
    /// Complete the request through the exact handle selected at admission: with the newest
    /// checkpoint after `after` that this node holds, read from where it is already held.
    ///
    /// A guest save is the save the WASM state holds, which is on stable storage before it is
    /// published. Every other kind is answered from this node's store: when the live state the
    /// handle publishes is newer than what the store holds, that revision is stored first, so no
    /// revision is offered to another node before it is stored.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "state synchronization frames capture through their admitted state handle"
        )
    )]
    pub(crate) async fn answer_state_sync_request(
        &self,
        request: StateReplicationRequest,
        after: Option<nervix_models::CheckpointRevision>,
    ) -> error_stack::Result<Option<CheckpointSource>, StateReplicationError> {
        let placement = &request.placement;
        let capture = || StateReplicationError::Capture {
            placement: placement.clone(),
        };
        if !request.owner {
            // A returning former owner can be assigned as a replica while its disk still holds
            // the old owner's high-numbered copy. Serve the stored identity, never relabel that
            // copy with the currently admitted owner's history.
            let Some(store) = self.inner.state_store.as_ref() else {
                return Ok(None);
            };
            let Some(copy) = store
                .selected_copy(placement)
                .change_context_lazy(capture)?
            else {
                return Ok(None);
            };
            if after.is_some_and(|after| copy.metadata.revision() <= after) {
                return Ok(None);
            }
            return Ok(Some(CheckpointSource::stored(copy)));
        }
        let after_lsm = match after {
            Some(revision) if revision.lineage == placement.checkpoint_lineage.current() => {
                Some(revision.lsm)
            }
            _ => None,
        };
        if let Some(state) = request.state.as_ref()
            && let ReplicatedState::WasmProcessor(state) = state.as_ref()
        {
            let Some(save) = state.published_save_after(after_lsm) else {
                return Ok(None);
            };
            let lineage = placement.checkpoint_lineage.current();
            let revision = nervix_models::CheckpointRevision::new(lineage, save.revision());
            if after.is_some_and(|after| revision <= after) {
                return Ok(None);
            }
            return Ok(Some(CheckpointSource::saved(save, lineage)));
        }
        let Some(store) = self.inner.state_store.as_ref() else {
            return Ok(None);
        };
        if let Some(state) = request.state.as_ref()
            && let Some(held) = HeldRowsState::of(state)
        {
            return self.answer_held_rows_request(&held, store, after).await;
        }
        // A placement with live state is answered with that state's revision only, never with
        // another revision the store happens to hold; the revision is stored first when the store
        // does not hold it yet.
        if let Some(state) = request.state.as_ref()
            && !matches!(state.as_ref(), ReplicatedState::MaterializedRelay(_))
        {
            let Some(live) = self
                .live_state_snapshot(placement, state, after_lsm)
                .await?
            else {
                return Ok(None);
            };
            let revision = live.revision();
            if after.is_some_and(|after| revision <= after) {
                return Ok(None);
            }
            if store
                .latest_checkpoint_revision(placement)
                .change_context_lazy(capture)?
                != Some(revision)
            {
                store
                    .persist_captured_snapshot(placement, &live)
                    .change_context_lazy(capture)?;
            }
            drop(live);
            // Only the revision the live state holds answers the request.
            let selected = store
                .selected_copy(placement)
                .change_context_lazy(capture)?;
            return match selected {
                Some(copy) if copy.metadata.revision() == revision => {
                    Ok(Some(CheckpointSource::stored(copy)))
                }
                _ => Ok(None),
            };
        }
        let selected = store
            .selected_copy(placement)
            .change_context_lazy(capture)?;
        let Some(copy) = selected else {
            return Ok(None);
        };
        if let Some(after) = after
            && copy.metadata.revision() <= after
        {
            return Ok(None);
        }
        Ok(Some(CheckpointSource::stored(copy)))
    }
}
