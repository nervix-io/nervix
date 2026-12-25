//! Immutable generations a branch task publishes for the branch-local state it alone changes.
//!
//! Layer: data plane.
//! - **Owns.** Publishing a generation by pointer replacement, the revision each generation is
//!   stamped with, the newest revision offered to replicas and the disk, and whether the owning
//!   task's state is ahead of that offer or the offer is ahead of the persisted generation.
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
///
/// Replicas and the disk are owed the generation offered last. A task that publishes when it is
/// asked to offers each generation as it publishes it. A task whose state is only ever a finished
/// value publishes one after every step, ahead of its offer: this node reads it at once, and the
/// task that keeps the state current offers the newest one when the next offer is due, so the
/// generations between two offers are never copied anywhere.
#[derive(Debug)]
pub(super) struct PublishedGenerations<T> {
    published: StdArc<ArcSwap<Generation<T>>>,
    /// Allocates the revision each published generation is stamped with.
    revisions: LsmSequence,
    /// The newest revision offered: what replicas are told of and the disk still has to receive. A
    /// generation the disk received counts as offered too, because its write announces it.
    offered_lsm: AtomicU64,
    last_persisted_lsm: AtomicU64,
    /// Whether the owning task's state is ahead of what was offered last: it changed its live state
    /// after its last publication, or published a generation ahead of its offer.
    live_dirty: AtomicBool,
    /// Signals the task that keeps the state current for replicas and on disk: once when the state
    /// gets ahead of what was offered last, and at every offer, which the disk is then owed. One
    /// that arrives while that task is busy is kept as its permit.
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
            offered_lsm: AtomicU64::new(revision),
            last_persisted_lsm: AtomicU64::new(revision),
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

    /// Signals the first change of the state after each offer, and every offer. A waiter registers
    /// for the next signal before it reads the state, so a change in between is not missed.
    pub(super) fn changed(&self) -> &Notify {
        &self.changed
    }

    /// Whether the generation offered last is newer than the one persisted last.
    pub(super) fn holds_unsaved_publication(&self) -> bool {
        self.offered_lsm() > self.last_persisted_lsm()
    }

    /// Whether the owning task's state is ahead of what was offered last.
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
        self.offered_lsm.fetch_max(revision, Ordering::SeqCst);
        self.live_dirty.store(false, Ordering::SeqCst);
        self.changed.notify_one();
        revision
    }

    /// Publish `value`, the owning task's whole state after a step, as the next generation ahead of
    /// its offer, and return the revision it is stamped with.
    ///
    /// Every reader on this node finds the generation at once. The task that keeps the state current
    /// is woken only by the first generation after each offer, and offers the newest one through
    /// [`Self::offer_newest`].
    pub(super) fn publish_ahead(&self, value: T) -> u64 {
        let revision = self.revisions.advance();
        self.published.store(StdArc::new(Generation {
            revision,
            value,
            _private: None,
            owner_bytes: 0,
        }));
        // Another task clears this mark, in `offer_newest`. Both sides exchange it, so either the
        // offer that clears it has loaded this generation or a newer one, or this exchange finds the
        // mark cleared and wakes that task again.
        if !self.live_dirty.swap(true, Ordering::AcqRel) {
            self.changed.notify_one();
        }
        revision
    }

    /// Offer the newest of the generations published ahead of their offer, and return its revision,
    /// or `None` when an earlier offer covers it.
    ///
    /// The task that keeps the state current offers, and so does a reader that needs everything
    /// published so far, such as an ownership move. The one that finds the mark cleared may be
    /// ahead of the other's offer, so it raises the offer itself: whoever returns from here, the
    /// offer covers every generation published before the call.
    pub(super) fn offer_newest(&self) -> Option<u64> {
        // The mark is cleared before the generation is loaded. One published after the load finds
        // the mark cleared, and so brings another offer.
        let ahead = self.live_dirty.swap(false, Ordering::AcqRel);
        let newest = self.published.load().revision;
        let offered_before = self.offered_lsm.fetch_max(newest, Ordering::SeqCst);
        if !ahead && offered_before >= newest {
            return None;
        }
        self.changed.notify_one();
        Some(newest)
    }

    /// The newest revision offered to replicas and the disk.
    pub(super) fn offered_lsm(&self) -> u64 {
        self.offered_lsm.load(Ordering::SeqCst)
    }

    /// Replace `current` with another representation of the same state at the same revision, such
    /// as a restored generation once it is opened. The persisted revision stands, and a later
    /// publication always wins.
    pub(super) fn replace_at_revision(&self, current: &StdArc<Generation<T>>, value: T) {
        let replacement = StdArc::new(Generation {
            revision: current.revision,
            value,
            _private: None,
            owner_bytes: current.owner_bytes,
        });
        self.published.compare_and_swap(current, replacement);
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

    /// Record that the generation at `lsm` is persisted, which offers it as well when it was
    /// published ahead of its offer. Persisting an older generation afterwards never moves this
    /// back.
    pub(super) fn record_persisted(&self, lsm: u64) {
        self.offered_lsm.fetch_max(lsm, Ordering::SeqCst);
        self.last_persisted_lsm.fetch_max(lsm, Ordering::SeqCst);
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[path = "published_generation_shuttle_tests.rs"]
mod shuttle_tests;
