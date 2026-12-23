//! Layer: data plane.
//! Owns: selecting the typed published state of a deduplicator, inferencer, reorderer or window
//! branch.
//! May depend on: the shared replicated branch-state owner, the state store, and snapshot requests.
//! Must not know: how a branch task changes its live state, control-plane transactions, or edge
//! protocols.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use super::*;

/// A branch-local runtime state whose branch task publishes what everything outside that task
/// reads.
#[derive(Debug, Clone)]
pub(in crate::runtime) enum PublishedBranchState {
    Deduplicator(Arc<ReplicatedDeduplicatorState>),
    Inferencer(Arc<ReplicatedInferencerState>),
    Reorderer(Arc<ReplicatedReordererState>),
    WindowProcessor(Arc<ReplicatedWindowProcessorState>),
}

impl PublishedBranchState {
    pub(super) fn placement(&self) -> &RuntimeStatePlacement {
        match self {
            Self::Deduplicator(state) => &state.placement,
            Self::Inferencer(state) => &state.placement,
            Self::Reorderer(state) => &state.placement,
            Self::WindowProcessor(state) => &state.placement,
        }
    }

    pub(super) fn replication(&self) -> &CheckpointReplication {
        match self {
            Self::Deduplicator(state) => state.replication(),
            Self::Inferencer(state) => state.replication(),
            Self::Reorderer(state) => state.replication(),
            Self::WindowProcessor(state) => state.replication(),
        }
    }

    /// Signals the first change of the branch's live state after each publication, every
    /// publication, and every save another node wants.
    pub(super) fn changed(&self) -> &Notify {
        match self {
            Self::Deduplicator(state) => state.generations.changed(),
            Self::Inferencer(state) => state.generations.changed(),
            Self::Reorderer(state) => state.generations.changed(),
            Self::WindowProcessor(state) => state.generations.changed(),
        }
    }

    /// Whether the branch task changed its live state after its last publication.
    pub(super) fn is_live_dirty(&self) -> bool {
        match self {
            Self::Deduplicator(state) => state.generations.is_live_dirty(),
            Self::Inferencer(state) => state.generations.is_live_dirty(),
            Self::Reorderer(state) => state.generations.is_live_dirty(),
            Self::WindowProcessor(state) => state.generations.is_live_dirty(),
        }
    }

    /// Whether the branch published a generation it has not saved yet.
    pub(super) fn holds_unsaved_publication(&self) -> bool {
        match self {
            Self::Deduplicator(state) => state.generations.holds_unsaved_publication(),
            Self::Inferencer(state) => state.generations.holds_unsaved_publication(),
            Self::Reorderer(state) => state.generations.holds_unsaved_publication(),
            Self::WindowProcessor(state) => state.generations.holds_unsaved_publication(),
        }
    }

    /// The revision of the generation the branch published last.
    pub(super) fn published_revision(&self) -> u64 {
        match self {
            Self::Deduplicator(state) => state.generations.load().revision,
            Self::Inferencer(state) => state.generations.load().revision,
            Self::Reorderer(state) => state.generations.load().revision,
            Self::WindowProcessor(state) => state.generations.load().revision,
        }
    }

    /// Publish that nothing of the branch is left, unless the last publication already says so, and
    /// return whether it had to.
    pub(super) fn withdraw(&self) -> bool {
        match self {
            Self::Deduplicator(state) => state.withdraw_keys(),
            Self::Inferencer(state) => state.withdraw_tensors(),
            Self::Reorderer(state) => state.withdraw_rows(),
            Self::WindowProcessor(state) => state.withdraw_window(),
        }
    }

    /// Whether the state published last asks to be persisted at the snapshot task's next poll
    /// rather than on its interval: a window's first running copy after a final one, and held rows a
    /// replica asked for while this node had no staging room to save them.
    pub(super) fn persists_promptly(&self) -> bool {
        match self {
            Self::Deduplicator(_) | Self::Inferencer(_) => false,
            Self::Reorderer(state) => state.generations.is_persistence_wanted(),
            Self::WindowProcessor(state) => state.persists_promptly(),
        }
    }

    /// Ask the selected state owner to publish its branch task's changed live state.
    pub(super) async fn request_publication(
        &self,
        snapshot_requests: &mpsc::Sender<ProcessorSnapshotRequest>,
    ) -> RuntimeStateResult<()> {
        match self {
            Self::Deduplicator(state) => state.request_publication(snapshot_requests).await,
            Self::Inferencer(state) => state.request_publication(snapshot_requests).await,
            Self::Reorderer(state) => state.request_publication(snapshot_requests).await,
            Self::WindowProcessor(state) => state.request_publication(snapshot_requests).await,
        }
    }

    /// Persist the selected owner's latest publication, including after its branch task ends, in
    /// `room` where an earlier attempt waited for it.
    pub(super) async fn persist_published(
        &self,
        store: &RuntimeStateStore,
        executor: &Executor,
        staging: &SnapshotStaging,
        room: Option<StagingReservation>,
    ) -> RuntimeStateResult<StagingAttempt<Option<u64>>> {
        match self {
            Self::Deduplicator(state) => {
                state
                    .persist_published(store, executor, staging, room)
                    .await
            }
            Self::Inferencer(state) => {
                state
                    .persist_published(store, executor, staging, room)
                    .await
            }
            Self::Reorderer(state) => {
                state
                    .persist_published(store, executor, staging, room)
                    .await
            }
            Self::WindowProcessor(state) => {
                state
                    .persist_published(store, executor, staging, room)
                    .await
            }
        }
    }
}
