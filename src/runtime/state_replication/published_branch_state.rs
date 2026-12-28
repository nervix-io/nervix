//! Layer: data plane.
//! Owns: selecting the typed published state of a deduplicator, inferencer, reorderer, correlator,
//! window or WASM processor branch.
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
    Correlator(Arc<ReplicatedCorrelatorState>),
    Reorderer(Arc<ReplicatedReordererState>),
    WindowProcessor(Arc<ReplicatedWindowProcessorState>),
    WasmProcessor(Arc<ReplicatedWasmProcessorState>),
}

impl PublishedBranchState {
    pub(super) fn placement(&self) -> &RuntimeStatePlacement {
        match self {
            Self::Deduplicator(state) => &state.placement,
            Self::Inferencer(state) => &state.placement,
            Self::Correlator(state) => &state.placement,
            Self::Reorderer(state) => &state.placement,
            Self::WindowProcessor(state) => &state.placement,
            Self::WasmProcessor(state) => state.placement(),
        }
    }

    pub(super) fn replication(&self) -> &CheckpointReplication {
        match self {
            Self::Deduplicator(state) => state.replication(),
            Self::Inferencer(state) => state.replication(),
            Self::Correlator(state) => state.replication(),
            Self::Reorderer(state) => state.replication(),
            Self::WindowProcessor(state) => state.replication(),
            Self::WasmProcessor(state) => state.replication(),
        }
    }

    /// Signals the first change of the branch's state after each offer to its replicas and the
    /// disk, and every offer.
    pub(super) fn changed(&self) -> &Notify {
        match self {
            Self::Deduplicator(state) => state.generations.changed(),
            Self::Inferencer(state) => state.generations.changed(),
            Self::Correlator(state) => state.generations.changed(),
            Self::Reorderer(state) => state.generations.changed(),
            Self::WindowProcessor(state) => state.generations.changed(),
            Self::WasmProcessor(state) => state.saves.generations.changed(),
        }
    }

    /// Whether the branch's state is ahead of what was offered last: its task changed its live
    /// state after its last publication, or its guest saved again after the last offer.
    pub(super) fn is_live_dirty(&self) -> bool {
        match self {
            Self::Deduplicator(state) => state.generations.is_live_dirty(),
            Self::Inferencer(state) => state.generations.is_live_dirty(),
            Self::Correlator(state) => state.generations.is_live_dirty(),
            Self::Reorderer(state) => state.generations.is_live_dirty(),
            Self::WindowProcessor(state) => state.generations.is_live_dirty(),
            Self::WasmProcessor(state) => state.saves.generations.is_live_dirty(),
        }
    }

    /// Whether the generation offered last is not on this node's disk yet.
    pub(super) fn holds_unsaved_publication(&self) -> bool {
        match self {
            Self::Deduplicator(state) => state.generations.holds_unsaved_publication(),
            Self::Inferencer(state) => state.generations.holds_unsaved_publication(),
            Self::Correlator(state) => state.generations.holds_unsaved_publication(),
            Self::Reorderer(state) => state.generations.holds_unsaved_publication(),
            Self::WindowProcessor(state) => state.generations.holds_unsaved_publication(),
            Self::WasmProcessor(state) => state.saves.generations.holds_unsaved_publication(),
        }
    }

    /// The revision of the generation the branch published last.
    pub(super) fn published_revision(&self) -> u64 {
        match self {
            Self::Deduplicator(state) => state.generations.load().revision,
            Self::Inferencer(state) => state.generations.load().revision,
            Self::Correlator(state) => state.generations.load().revision,
            Self::Reorderer(state) => state.generations.load().revision,
            Self::WindowProcessor(state) => state.generations.load().revision,
            Self::WasmProcessor(state) => state.saves.generations.load().revision,
        }
    }

    /// Publish that nothing of the branch is left, unless the last publication already says so, and
    /// return whether it had to. A guest's state outlives its branch, so nothing of it is
    /// withdrawn.
    pub(super) fn withdraw(&self) -> bool {
        match self {
            Self::Deduplicator(state) => state.withdraw_keys(),
            Self::Inferencer(state) => state.withdraw_tensors(),
            Self::Correlator(state) => state.withdraw_records(),
            Self::Reorderer(state) => state.withdraw_rows(),
            Self::WindowProcessor(state) => state.withdraw_window(),
            Self::WasmProcessor(_) => false,
        }
    }

    /// Whether the state published last asks to be persisted at the snapshot task's next poll
    /// rather than on its interval: a window's first running copy after a final one.
    pub(super) fn persists_promptly(&self) -> bool {
        match self {
            Self::Correlator(_)
            | Self::Deduplicator(_)
            | Self::Inferencer(_)
            | Self::Reorderer(_)
            | Self::WasmProcessor(_) => false,
            Self::WindowProcessor(state) => state.persists_promptly(),
        }
    }

    /// Get the branch's newest state offered to its replicas and the disk.
    ///
    /// A branch task that publishes its live state when it is asked to is asked through
    /// `snapshot_requests`. A guest's branch publishes every save by itself, so the newest one is
    /// offered here without asking it.
    pub(super) async fn request_publication(
        &self,
        snapshot_requests: &mpsc::Sender<ProcessorSnapshotRequest>,
    ) -> RuntimeStateResult<()> {
        match self {
            Self::Deduplicator(state) => state.request_publication(snapshot_requests).await,
            Self::Inferencer(state) => state.request_publication(snapshot_requests).await,
            Self::Correlator(state) => state.request_publication(snapshot_requests).await,
            Self::Reorderer(state) => state.request_publication(snapshot_requests).await,
            Self::WindowProcessor(state) => state.request_publication(snapshot_requests).await,
            Self::WasmProcessor(state) => {
                state.offer_newest();
                Ok(())
            }
        }
    }

    /// Offer the newest save of a branch that publishes every save by itself, and say whether this
    /// is one.
    pub(super) fn offer_own_save(&self) -> bool {
        match self {
            Self::Correlator(_)
            | Self::Deduplicator(_)
            | Self::Inferencer(_)
            | Self::Reorderer(_)
            | Self::WindowProcessor(_) => false,
            Self::WasmProcessor(state) => {
                state.offer_newest();
                true
            }
        }
    }

    /// Get the state offered to the replicas and the disk that holds every change whose rows have
    /// left the branch or were acknowledged by now.
    ///
    /// Every other branch says that its state changed before that happens, so one that says nothing
    /// has published it all. The rows of a guest's callback leave before the guest saves what the
    /// callback changed, and nothing outside the branch task shows that this save is still to come.
    /// The task is therefore asked in any case, and answers between two callbacks.
    pub(super) async fn request_complete_publication(
        &self,
        snapshot_requests: &mpsc::Sender<ProcessorSnapshotRequest>,
    ) -> RuntimeStateResult<()> {
        match self {
            Self::Correlator(_)
            | Self::Deduplicator(_)
            | Self::Inferencer(_)
            | Self::Reorderer(_)
            | Self::WindowProcessor(_) => self.request_publication(snapshot_requests).await,
            Self::WasmProcessor(state) => {
                state.saves.ask_branch(snapshot_requests).await?;
                state.offer_newest();
                Ok(())
            }
        }
    }

    /// Persist the selected owner's latest publication, including after its branch task ends.
    pub(super) async fn persist_published(
        &self,
        store: &Arc<RuntimeStateStore>,
        executor: &Executor,
        staging: &SnapshotStaging,
    ) -> RuntimeStateResult<Option<u64>> {
        match self {
            Self::Deduplicator(state) => state.persist_published(store, executor, staging).await,
            Self::Inferencer(state) => state.persist_published(store, executor, staging).await,
            Self::Correlator(state) => state.persist_published(store, executor, staging).await,
            Self::Reorderer(state) => state.persist_published(store, executor, staging).await,
            Self::WindowProcessor(state) => state.persist_published(store, executor, staging).await,
            Self::WasmProcessor(state) => {
                state
                    .saves
                    .persist_published(store, executor, staging)
                    .await
            }
        }
    }
}
