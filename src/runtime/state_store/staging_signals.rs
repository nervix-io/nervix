//! What this node's state store announces to its restore staging maintenance.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The announcement that something in the store may have become reclaimable, the
//!   chunk sets whose last hold was released or whose header was purged since the maintenance last
//!   took them, and whether a whole sweep is owed.
//! - **Depends on.** Governed watch channels and thread-blocking locks.
//! - **Must not know.** Consensus retention, memory admission or how the maintenance waits.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::collections::BTreeSet;

use meticulous::OptionExt as _;
use nervix_primitives::sync::{blocking::Mutex, watch};

/// What the restore staging maintenance takes from the store for one round.
#[derive(Debug, Default)]
pub(crate) struct RestoreStagingWork {
    /// A restore staged or published state since the last round, so a whole sweep is owed.
    pub(crate) sweep: bool,
    /// The chunk sets whose last hold was released, whose write was cut short or whose header a
    /// purge removed, since the last round.
    pub(crate) released: BTreeSet<Vec<u8>>,
}

/// The store's announcements to its restore staging maintenance. Every announcement records what
/// it is about under the lock first and changes the watch after, so a maintenance round that
/// subscribed before it took the recorded work either takes the work or sees the change.
#[derive(Debug)]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        reason = "a restore publication or staging, a released copy hold, a purge and a header \
                  switch record what they made reclaimable, and the maintenance round takes it",
        key = "one node's state store",
        bound = "one guard for one record or take; the released set holds at most the chunk sets \
                 whose holds were released, whose writes were cut short or whose headers a purge \
                 removed between two rounds"
    )
)]
pub(in crate::runtime) struct RestoreStagingSignals {
    changed: watch::Sender<u64>,
    recorded: Mutex<RestoreStagingWork>,
}

impl Default for RestoreStagingSignals {
    fn default() -> Self {
        Self {
            changed: watch::channel(0).0,
            recorded: Mutex::new(RestoreStagingWork::default()),
        }
    }
}

impl RestoreStagingSignals {
    pub(in crate::runtime) fn subscribe(&self) -> watch::Receiver<u64> {
        self.changed.subscribe()
    }

    /// A restore staged or published state: what nothing retains any more may lie anywhere in its
    /// namespaces, so a whole sweep is owed.
    pub(in crate::runtime) fn sweep_owed(&self) {
        self.recorded.lock().sweep = true;
        self.announce();
    }

    /// The last hold on the chunk set at `address` was released, or its write was cut short:
    /// unless a header selects it, it is reclaimable.
    pub(in crate::runtime) fn copy_released(&self, address: Vec<u8>) {
        self.recorded.lock().released.insert(address);
        self.announce();
    }

    /// A purge removed the headers that selected the chunk sets at `addresses`: unless something
    /// still holds one, it is reclaimable.
    pub(in crate::runtime) fn headers_purged(&self, addresses: Vec<Vec<u8>>) {
        if addresses.is_empty() {
            return;
        }
        self.recorded.lock().released.extend(addresses);
        self.announce();
    }

    /// A header switch removed the chunks it replaced: they are reported as reclaimed.
    pub(in crate::runtime) fn chunks_replaced(&self) {
        self.announce();
    }

    /// The work recorded since the last take.
    pub(in crate::runtime) fn take(&self) -> RestoreStagingWork {
        std::mem::take(&mut *self.recorded.lock())
    }

    fn announce(&self) {
        // The value only marks a change: a waiter compares versions, never the count.
        self.changed.send_modify(|version| {
            *version = version
                .checked_add(1)
                .assured("the store cannot record u64::MAX reclaimable changes");
        });
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[path = "staging_signals_shuttle_tests.rs"]
mod shuttle_tests;
