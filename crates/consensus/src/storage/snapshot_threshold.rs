//! The bytes the consensus log appended since its completed snapshot, and the announcement that
//! they crossed the snapshot byte threshold.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The bytes appended since the completed snapshot, and the announcement an append
//!   makes when they cross the snapshot byte threshold.
//! - **Depends on.** The boundary's atomics and watches.
//! - **Must not know.** How entries are stored, when a snapshot is taken, or what retention does
//!   once the threshold is reached.
//!
//! The ordered consensus storage lane makes every append, so it alone raises the appended bytes;
//! sealing a snapshot generation lowers them. An append announces nothing unless its bytes cross
//! the threshold, and it reads the crossing from the previous value its one atomic addition
//! returns, so an append that crosses nothing takes no lock. The counter stays the value every
//! reader reads, and the announcement only wakes a waiter to read it again.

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

/// The appended bytes retention compares with the snapshot byte threshold.
pub(crate) struct SnapshotThreshold {
    /// The bytes appended since the completed snapshot at which the next snapshot starts.
    snapshot_byte_threshold: u64,
    /// Appended entry bytes since the last completed snapshot, which is what the byte-based
    /// snapshot cadence watches. Truncation leaves it high, so the cadence only ever fires early.
    since_snapshot: AtomicU64,
    /// Announces each time an append takes the appended bytes from below the threshold to it.
    threshold_crossings: watch::Sender<()>,
}

impl SnapshotThreshold {
    /// The appended bytes of a log that has appended nothing since this process opened it.
    pub(crate) fn opened(snapshot_byte_threshold: u64) -> Self {
        Self {
            snapshot_byte_threshold,
            since_snapshot: AtomicU64::new(0),
            threshold_crossings: watch::channel(()).0,
        }
    }

    /// Appended entry bytes since the last completed snapshot.
    pub(crate) fn since_snapshot(&self) -> u64 {
        self.since_snapshot.load(Ordering::Relaxed)
    }

    /// Whether the appended bytes since the completed snapshot have reached the threshold.
    pub(crate) fn reached_snapshot_threshold(&self) -> bool {
        self.since_snapshot() >= self.snapshot_byte_threshold
    }

    /// Count a durable append of `bytes`, and announce it when it took the appended bytes across
    /// the snapshot byte threshold.
    pub(crate) fn appended(&self, bytes: u64) {
        // The bytes appended between two snapshots never approach the counter's range: a log that
        // large could not be stored.
        let before = self.since_snapshot.fetch_add(bytes, Ordering::Relaxed);
        if self.crosses_snapshot_threshold(before, bytes) {
            self.threshold_crossings.send_replace(());
        }
    }

    /// Discount the bytes a sealed snapshot generation covers: those appended before the seal
    /// opened its view of the state machine.
    pub(crate) fn sealed(&self, appended_before_seal: u64) {
        #[allow(deprecated)] // until try_update is stabilized
        let discounted =
            self.since_snapshot
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                    current.checked_sub(appended_before_seal)
                });
        discounted.assured(
            "one snapshot build runs at a time and appended-byte accounting only grows while it \
             seals",
        );
    }

    /// Whether adding `bytes` to `before` appended bytes takes them from below the threshold to it.
    fn crosses_snapshot_threshold(&self, before: u64, bytes: u64) -> bool {
        // The bytes the threshold still lacked before this batch. There are none when it was
        // already reached, so only the batch that reaches it crosses it.
        match self.snapshot_byte_threshold.checked_sub(before) {
            Some(0) | None => false,
            Some(missing) => bytes >= missing,
        }
    }

    /// Announcements of the appended bytes crossing the snapshot byte threshold, from now on.
    pub(crate) fn threshold_crossings(&self) -> watch::Receiver<()> {
        self.threshold_crossings.subscribe()
    }
}

#[cfg(test)]
mod tests;
