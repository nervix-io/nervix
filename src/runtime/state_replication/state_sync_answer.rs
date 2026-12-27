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
    /// checkpoint after `after` that this node offers, read from its store.
    ///
    /// When the live state the handle publishes is newer than what the store holds, that revision
    /// is stored first, so no revision is offered to another node before it is stored. Only a unit's
    /// lifecycle can be answered from memory instead, while the store keeps a later one that the
    /// unit saved for this node alone.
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
        let Some(store) = self.inner.state_store.as_ref() else {
            return Ok(None);
        };
        if let Some(state) = request.state.as_ref()
            && let Some(held) = HeldRowsState::of(state)
        {
            return self.answer_held_rows_request(&held, store, after).await;
        }
        if let Some(state) = request.state.as_ref()
            && let ReplicatedState::BranchLru(lifecycle) = state.as_ref()
        {
            return Self::answer_lifecycle_request(placement, lifecycle, store, after);
        }
        if let Some(state) = request.state.as_ref()
            && let ReplicatedState::Inferencer(state) = state.as_ref()
        {
            // An inferencer publishes after every batch that advanced its tensors, so its newest
            // generation moves on while its replicas ask. Each is told of a copy as new as its own
            // question, and the state keeps that copy until the replica has fetched it.
            self.inner
                .fault_injection
                .wait_for_held_branch_state_writes()
                .await;
            let described = state
                .describe_newest(
                    request.asked_by.as_ref(),
                    after,
                    store,
                    &self.inner.executor,
                )
                .await
                .change_context_lazy(capture)?;
            return Ok(described.map(CheckpointSource::stored));
        }
        if let Some(state) = request.state.as_ref()
            && let ReplicatedState::WasmProcessor(state) = state.as_ref()
        {
            // A guest saves after every callback, so its newest save moves on while its replicas
            // ask. The stored copy covers what was offered last and then stays until the next
            // offer, so each replica finds the revision it was described.
            self.inner
                .fault_injection
                .wait_for_held_branch_state_writes()
                .await;
            state
                .store_offered(store)
                .await
                .change_context_lazy(capture)?;
        } else if let Some(state) = request.state.as_ref()
            && !matches!(state.as_ref(), ReplicatedState::MaterializedRelay(_))
        {
            // A placement with live state is answered with that state's revision only, never with
            // another revision the store happens to hold; the revision is stored first when the
            // store does not hold it yet.
            let after_lsm = match after {
                Some(revision) if revision.lineage == placement.checkpoint_lineage.current() => {
                    Some(revision.lsm)
                }
                _ => None,
            };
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
                self.inner
                    .fault_injection
                    .wait_for_held_branch_state_writes()
                    .await;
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

    /// Answer a replica that asks for the lifecycle of the unit `placement` places after `after`,
    /// with the one this node tells the unit's replicas of.
    ///
    /// The store keeps that one, or a later one the unit saved for this node alone. In the second
    /// case the answer is read from memory, where this node holds it for the replicas. It is not
    /// stored again: the unit's owner history may have gone on since, and in the later history it
    /// would replace the later lifecycle, so that a crash brought back keys whose forget the unit
    /// has confirmed.
    fn answer_lifecycle_request(
        placement: &RuntimeStatePlacement,
        lifecycle: &ReplicatedBranchLifecycle,
        store: &RuntimeStateStore,
        after: Option<nervix_models::CheckpointRevision>,
    ) -> error_stack::Result<Option<CheckpointSource>, StateReplicationError> {
        let capture = || StateReplicationError::Capture {
            placement: placement.clone(),
        };
        let Some(held) = lifecycle.held() else {
            return Ok(None);
        };
        let Some(offered) = held.offered.as_ref() else {
            return Ok(None);
        };
        let revision = offered.revision();
        if after.is_some_and(|after| revision <= after) {
            return Ok(None);
        }
        let stored = store
            .latest_checkpoint_revision(placement)
            .change_context_lazy(capture)?;
        if stored < Some(held.newest.revision()) {
            store
                .persist_captured_snapshot(placement, held.newest.snapshot())
                .change_context_lazy(capture)?;
        }
        let selected = store
            .selected_copy(placement)
            .change_context_lazy(capture)?;
        let Some(copy) = selected else {
            return Ok(None);
        };
        let kept = copy.metadata.revision();
        if kept == revision {
            return Ok(Some(CheckpointSource::stored(copy)));
        }
        if kept.lineage == revision.lineage && kept > revision {
            return Ok(Some(CheckpointSource::offered(StdArc::clone(offered))));
        }
        // The store keeps the lifecycle of a later owner history. Those in memory go on in it, or
        // give way to it, before the replicas are told of one again.
        Ok(None)
    }
}
