//! The consensus log's size, and what the store announces about it.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The bytes appended since the completed snapshot, the bytes the current log retains,
//!   and the two announcements the commits that change them make: that the appended bytes crossed
//!   the snapshot byte threshold, and that a removal changed the retained bytes.
//! - **Depends on.** The boundary's atomics and watches.
//! - **Must not know.** How entries are stored, when a snapshot is taken, or what a mutation that
//!   waits for room proposes.
//!
//! The ordered consensus storage lane makes every append and removal, so it alone writes the
//! retained bytes and raises the appended bytes; sealing a snapshot generation lowers them. An
//! append announces nothing unless its bytes cross the threshold, and it reads the crossing from
//! the previous value its one atomic addition returns, so an append that crosses nothing takes no
//! lock. The counters stay the values every reader reads, and the announcements only wake a waiter
//! to read them again.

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

/// The consensus log's size, which retention, a mutation waiting for room and inspection read.
pub(crate) struct LogSize {
    /// The bytes appended since the completed snapshot at which the next snapshot starts.
    snapshot_byte_threshold: u64,
    /// Appended entry bytes since the last completed snapshot, which is what the byte-based
    /// snapshot cadence watches. Truncation leaves it high, so the cadence only ever fires early.
    since_snapshot: AtomicU64,
    /// Encoded value bytes held by the current Raft log. Opening the store rebuilds it from the log.
    retained: AtomicU64,
    /// Announces each time an append takes the appended bytes from below the threshold to it.
    threshold_crossings: watch::Sender<()>,
    /// The retained bytes each finished removal, a purge or a truncation, left. Appends grow the
    /// log without announcing it, because nothing waits for the log to grow.
    removals: watch::Sender<u64>,
}

impl LogSize {
    /// The size of a log that holds `retained` bytes and has appended nothing since this process
    /// opened it.
    pub(crate) fn opened(retained: u64, snapshot_byte_threshold: u64) -> Self {
        Self {
            snapshot_byte_threshold,
            since_snapshot: AtomicU64::new(0),
            retained: AtomicU64::new(retained),
            threshold_crossings: watch::channel(()).0,
            removals: watch::channel(retained).0,
        }
    }

    /// Appended entry bytes since the last completed snapshot.
    pub(crate) fn since_snapshot(&self) -> u64 {
        self.since_snapshot.load(Ordering::Relaxed)
    }

    /// Encoded value bytes held by the current log.
    pub(crate) fn retained(&self) -> u64 {
        self.retained.load(Ordering::Relaxed)
    }

    /// The bytes the log retains once an append of `bytes` commits, or `None` when they would not
    /// fit the counter. It is counted before the append commits, so an append it refuses stores
    /// nothing.
    pub(crate) fn retained_after_append(&self, bytes: u64) -> Option<u64> {
        self.retained().checked_add(bytes)
    }

    /// The bytes the log retains once a removal of `bytes` commits, or `None` when the log does
    /// not hold that many. It is counted before the removal commits, so a removal it refuses stores
    /// nothing.
    pub(crate) fn retained_after_removal(&self, bytes: u64) -> Option<u64> {
        self.retained().checked_sub(bytes)
    }

    /// Whether the appended bytes since the completed snapshot have reached the threshold.
    pub(crate) fn reached_snapshot_threshold(&self) -> bool {
        self.since_snapshot() >= self.snapshot_byte_threshold
    }

    /// Count a durable append of `bytes` that left `retained` bytes in the log, and announce it when
    /// it took the appended bytes across the snapshot byte threshold.
    pub(crate) fn appended(&self, retained: u64, bytes: u64) {
        self.retained.store(retained, Ordering::Relaxed);
        // The bytes appended between two snapshots never approach the counter's range: a log that
        // large could not be stored.
        let before = self.since_snapshot.fetch_add(bytes, Ordering::Relaxed);
        if self.crosses_snapshot_threshold(before, bytes) {
            self.threshold_crossings.send_replace(());
        }
    }

    /// Count a durable removal that left `retained` bytes in the log, and announce them.
    pub(crate) fn removed(&self, retained: u64) {
        self.retained.store(retained, Ordering::Relaxed);
        self.removals.send_replace(retained);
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

    /// Announcements of finished removals, from now on.
    pub(crate) fn removals(&self) -> watch::Receiver<u64> {
        self.removals.subscribe()
    }

    /// Wait until the log retains at most `cap` bytes.
    ///
    /// The wait subscribes to removals before it reads the retained bytes, so a removal between the
    /// read and the wait still ends it. It has no limit of its own: its caller bounds it.
    pub(crate) async fn retains_at_most(&self, cap: u64) {
        let mut removals = self.removals();
        loop {
            nervix_primitives::task::consume_budget().await;
            if self.retained() <= cap {
                return;
            }
            removals
                .changed()
                .await
                .assured("the log size keeps the sender of every receiver it hands out");
        }
    }
}

#[cfg(test)]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
mod shuttle_tests;
