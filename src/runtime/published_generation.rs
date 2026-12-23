//! Immutable generations a branch task publishes for the branch-local state it alone changes.
//!
//! Layer: data plane.
//! - **Owns.** Publishing a generation by pointer replacement, the revision each generation is
//!   stamped with, and whether the live state is ahead of the published generation or the
//!   published generation is ahead of the persisted one.
//! - **Depends on.** `arc-swap` and the runtime state sequence.
//! - **Must not know.** What a generation holds, how it is encoded, or where it is persisted.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use nervix_primitives::{
    publication::ArcSwap,
    sync::{
        Notify, StdArc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

use super::lsm_sequence::LsmSequence;

/// One value a branch task published, and the revision it stands at.
#[derive(Debug)]
pub(super) struct Generation<T> {
    pub(super) revision: u64,
    pub(super) value: T,
    /// Private live storage that cannot be read from the immutable value itself.
    pub(super) owner_bytes: u64,
    /// Kept by every reader sharing the allocation of this generation.
    pub(super) _private: Option<nervix_execution::HeldBytes>,
}

/// The generations one branch task publishes for branch-local state that only it changes.
///
/// The task changes its live state without a lock and marks it dirty, and publishing replaces one
/// pointer. A reader keeps the generation it loaded for as long as it needs, so a snapshot encodes,
/// a replica receives, and a later task restores a value the owning task no longer touches while
/// that task goes on changing its live state.
#[derive(Debug)]
pub(super) struct PublishedGenerations<T> {
    published: StdArc<ArcSwap<Generation<T>>>,
    /// Allocates the revision each published generation is stamped with.
    revisions: LsmSequence,
    last_persisted_lsm: AtomicU64,
    /// The newest revision another node asked for while this node could not save it. It is saved
    /// ahead of the snapshot interval, and nothing is wanted once the persisted revision is there.
    wanted_lsm: AtomicU64,
    /// Whether the owning task changed its live state after its last publication.
    live_dirty: AtomicBool,
    /// Signals the task that keeps the state current for replicas and on disk: once when the live
    /// state turns dirty after a publication, at every publication, and when another node wants a
    /// save this node has yet to make. One that arrives while that task is busy is kept as its
    /// permit.
    changed: Notify,
}

impl<T> PublishedGenerations<T> {
    /// Start from `value` as the generation at `revision`, which is taken as already persisted.
    pub(super) fn restored(revision: u64, value: T) -> Self {
        Self::restored_with_memory(revision, value, None)
    }

    pub(super) fn restored_with_memory(
        revision: u64,
        value: T,
        private: Option<nervix_execution::HeldBytes>,
    ) -> Self {
        Self {
            published: StdArc::new(ArcSwap::from_pointee(Generation {
                revision,
                value,
                _private: private,
                owner_bytes: 0,
            })),
            revisions: LsmSequence::restored(revision),
            last_persisted_lsm: AtomicU64::new(revision),
            wanted_lsm: AtomicU64::new(revision),
            live_dirty: AtomicBool::new(false),
            changed: Notify::new(),
        }
    }

    /// Record that the owning task changed its live state after its last publication, and wake the
    /// task that keeps the state current when this is the first change since then.
    ///
    /// Only the owning task marks its live state dirty and clears the mark as it publishes, so the
    /// mark it reads is the one it wrote last, and a change while the state is dirty already costs
    /// one load. The wake's own synchronization orders the mark before the woken task's read.
    pub(super) fn mark_live_dirty(&self) {
        if self.live_dirty.load(Ordering::Relaxed) {
            return;
        }
        self.live_dirty.store(true, Ordering::SeqCst);
        self.changed.notify_one();
    }

    /// Signals the first change of the live state after each publication, every publication, and
    /// every save another node wants. A waiter registers for the next signal before it reads the
    /// state, so a change in between is not missed.
    pub(super) fn changed(&self) -> &Notify {
        &self.changed
    }

    /// Whether the generation published last is newer than the one persisted last.
    pub(super) fn holds_unsaved_publication(&self) -> bool {
        self.published.load().revision > self.last_persisted_lsm()
    }

    /// Whether the owning task changed its live state after its last publication.
    pub(super) fn is_live_dirty(&self) -> bool {
        self.live_dirty.load(Ordering::SeqCst)
    }

    /// Record that the owning task gave up the live state it had not published, so nothing of it is
    /// left to publish.
    pub(super) fn discard_live_changes(&self) {
        self.live_dirty.store(false, Ordering::SeqCst);
    }

    /// Publish `value`, everything the owning task's live state holds, as the next generation, and
    /// return the revision it is stamped with.
    ///
    /// Only the owning task publishes and marks its live state dirty, so no change can land between
    /// stamping this generation and clearing the mark.
    #[cfg(test)]
    pub(super) fn publish(&self, value: T) -> u64 {
        self.publish_accounted(value, None, 0)
    }

    pub(super) fn publish_accounted(
        &self,
        value: T,
        private: Option<nervix_execution::HeldBytes>,
        owner_bytes: u64,
    ) -> u64 {
        let revision = self.revisions.advance();
        self.published.store(StdArc::new(Generation {
            revision,
            value,
            _private: private,
            owner_bytes,
        }));
        self.live_dirty.store(false, Ordering::SeqCst);
        self.changed.notify_one();
        revision
    }

    /// Replace a restored generation with an updated representation at the same revision. The
    /// persisted revision stands, and a later publication always wins.
    pub(super) fn update_restored(&self, restored: &StdArc<Generation<T>>, value: T) {
        let opened = StdArc::new(Generation {
            revision: restored.revision,
            value,
            _private: None,
            owner_bytes: restored.owner_bytes,
        });
        self.published.compare_and_swap(restored, opened);
    }

    /// A read handle for an observer that never changes this publication.
    pub(super) fn reader(&self) -> StdArc<ArcSwap<Generation<T>>> {
        self.published.clone()
    }

    /// The generation published last.
    pub(super) fn load(&self) -> StdArc<Generation<T>> {
        self.published.load_full()
    }

    /// The generation published last, when its revision is after `after_lsm`.
    pub(super) fn load_after(&self, after_lsm: Option<u64>) -> Option<StdArc<Generation<T>>> {
        let published = self.published.load_full();
        if let Some(after_lsm) = after_lsm
            && published.revision <= after_lsm
        {
            return None;
        }
        Some(published)
    }

    pub(super) fn last_persisted_lsm(&self) -> u64 {
        self.last_persisted_lsm.load(Ordering::SeqCst)
    }

    /// Record that the generation at `lsm` is persisted. Persisting an older generation afterwards
    /// never moves this back.
    pub(super) fn record_persisted(&self, lsm: u64) {
        self.last_persisted_lsm.fetch_max(lsm, Ordering::SeqCst);
    }

    /// Ask the task that saves this state to save the generation at `lsm`, which another node wants
    /// and could not be given, as soon as it can rather than on its interval.
    pub(super) fn want_persisted(&self, lsm: u64) {
        self.wanted_lsm.fetch_max(lsm, Ordering::SeqCst);
        self.changed.notify_one();
    }

    /// Whether another node wants a generation that is not persisted yet.
    pub(super) fn is_persistence_wanted(&self) -> bool {
        self.wanted_lsm.load(Ordering::SeqCst) > self.last_persisted_lsm()
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[path = "published_generation_shuttle_tests.rs"]
mod shuttle_tests;
