//! Retained Raft log bytes and the announcement after a durable removal.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The current retained size and the wake-up a removal publishes.
//! - **Depends on.** The ordered store writes and the in-process watch primitive.
//! - **Must not know.** Which proposal waits or how retention chooses entries to remove.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use meticulous::ResultExt as _;
use nervix_primitives::sync::{
    atomic::{AtomicU64, Ordering},
    watch,
};

/// The ordered storage worker is the only writer. Appends still update only the byte counter.
pub(crate) struct RetainedLogSize {
    bytes: AtomicU64,
    removals: watch::Sender<()>,
}

impl RetainedLogSize {
    pub(super) fn new(bytes: u64) -> Self {
        Self {
            bytes: AtomicU64::new(bytes),
            removals: watch::Sender::new(()),
        }
    }

    pub(crate) fn bytes(&self) -> u64 {
        self.bytes.load(Ordering::Relaxed)
    }

    pub(super) fn append_committed(&self, bytes: u64) {
        self.bytes.store(bytes, Ordering::Relaxed);
    }

    pub(super) fn removal_committed(&self, bytes: u64, removed: u64) {
        self.bytes.store(bytes, Ordering::Relaxed);
        if removed > 0 {
            self.removals.send_replace(());
        }
    }

    /// The notification prompts a new read. The byte counter also includes appends.
    pub(crate) fn subscribe_removals(&self) -> watch::Receiver<()> {
        self.removals.subscribe()
    }

    /// Waits until a durable removal leaves the log no bigger than the write-admission cap.
    /// A later append can fill it again, so a caller still goes through write admission.
    pub(crate) async fn wait_for_room(&self, cap: u64) {
        let mut removals = self.subscribe_removals();
        loop {
            nervix_primitives::task::consume_budget().await;
            if self.bytes() <= cap {
                return;
            }
            removals
                .changed()
                .await
                .assured("the borrowed log size owns the removal sender throughout the wait");
        }
    }
}

/// What a model outside the store needs to stand in for its removals. The store's ordered worker
/// stays the only writer in a running node.
#[cfg(test)]
impl RetainedLogSize {
    /// A retained log of `bytes` that a model commits its removals to.
    pub(crate) fn modeled(bytes: u64) -> Self {
        Self::new(bytes)
    }

    /// A durable removal of `removed` bytes that left `bytes`, as a model commits it.
    pub(crate) fn modeled_removal(&self, bytes: u64, removed: u64) {
        self.removal_committed(bytes, removed);
    }
}

#[cfg(test)]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
mod shuttle_tests;
