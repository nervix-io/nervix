//! What this node's state store announces to its restore staging maintenance.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The announcement that something in the store may have become reclaimable, the
//!   chunk sets whose last hold was released since the maintenance last took them, and whether a
//!   whole sweep is owed.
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

use nervix_primitives::sync::{
    atomic::{AtomicBool, Ordering},
    blocking::Mutex,
    watch,
};

/// What the restore staging maintenance takes from the store for one round.
#[derive(Debug, Default)]
pub(crate) struct RestoreStagingWork {
    /// A restore staged or published state since the last round, so a whole sweep is owed.
    pub(crate) sweep: bool,
    /// The chunk sets whose last hold was released since the last round.
    pub(crate) released: BTreeSet<Vec<u8>>,
}

/// The store's announcements to its restore staging maintenance. Every announcement records what
/// it is about first and changes the watch after, so a maintenance round that subscribed before it
/// took the recorded work either takes the work or sees the change.
#[derive(Debug)]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        reason = "a restore publication or staging, a released copy hold and a header switch \
                  record what they made reclaimable, and the maintenance round takes it",
        key = "one node's state store",
        bound = "one guard for one insertion or take; the released set holds at most the chunk \
                 sets whose holds were released between two rounds, each of which a hold \
                 registered"
    )
)]
pub(in crate::runtime) struct RestoreStagingSignals {
    changed: watch::Sender<u64>,
    sweep: AtomicBool,
    released: Mutex<BTreeSet<Vec<u8>>>,
}

impl Default for RestoreStagingSignals {
    fn default() -> Self {
        Self {
            changed: watch::channel(0).0,
            sweep: AtomicBool::new(false),
            released: Mutex::new(BTreeSet::new()),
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
        self.sweep.store(true, Ordering::Release);
        self.announce();
    }

    /// The last hold on the chunk set at `address` was released: unless a header selects it, it
    /// is reclaimable.
    pub(in crate::runtime) fn copy_released(&self, address: Vec<u8>) {
        self.released.lock().insert(address);
        self.announce();
    }

    /// A header switch removed the chunks it replaced: they are reported as reclaimed.
    pub(in crate::runtime) fn chunks_replaced(&self) {
        self.announce();
    }

    /// The work recorded since the last take.
    pub(in crate::runtime) fn take(&self) -> RestoreStagingWork {
        let released = std::mem::take(&mut *self.released.lock());
        RestoreStagingWork {
            sweep: self.sweep.swap(false, Ordering::AcqRel),
            released,
        }
    }

    fn announce(&self) {
        // The value only marks a change: a waiter compares versions, never the count, so wrapping
        // past the end is its meaning.
        self.changed
            .send_modify(|version| *version = version.wrapping_add(1));
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[path = "staging_signals_shuttle_tests.rs"]
mod shuttle_tests;
