//! Counts live buffer owners independently of their bytes or capacity.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** One scalar host observation and the leases that contribute to it.
//! - **Depends on.** Shared ownership and atomics from the primitives boundary.
//! - **Must not know.** Which driver owns the buffers or how a report describes them.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "hosts a connector buffer observation")
)]

use meticulous::ResultExt as _;
use nervix_primitives::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU64, Ordering},
};

/// One unit's count of the live owners of a declared buffer.
#[derive(Debug, Default, Clone)]
pub struct BufferOwnerTally {
    observation: Arc<OwnerObservation>,
}

#[derive(Debug, Default)]
struct OwnerObservation {
    owners: AtomicU64,
    sample_requested: AtomicBool,
}

impl BufferOwnerTally {
    /// Read the last observation and ask for a fresh count on the driver's next normal poll.
    /// Sampling only sets a flag and never wakes the driver.
    pub fn sample(&self) -> u64 {
        self.observation
            .sample_requested
            .store(true, Ordering::Relaxed);
        self.observation.owners.load(Ordering::Relaxed)
    }

    /// Count the owners for as long as their driver holds this lease.
    pub fn lease(&self, owners: u64) -> BufferOwnerLease {
        self.observation
            .owners
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                current.checked_add(owners)
            })
            .assured("one physical server holds fewer than 2^64 buffer owners");
        BufferOwnerLease {
            tally: self.clone(),
            owners,
        }
    }
}

/// A contribution to an owner count. It retires on close, replacement or cancellation.
pub struct BufferOwnerLease {
    tally: BufferOwnerTally,
    owners: u64,
}

impl BufferOwnerLease {
    /// Refresh the count if a report requested it. The callback runs inside the driver that
    /// already owns the resources, only while it is being polled for its own work.
    pub fn refresh(&mut self, count: impl FnOnce() -> u64) {
        let requested = &self.tally.observation.sample_requested;
        if requested.load(Ordering::Relaxed) && requested.swap(false, Ordering::Relaxed) {
            let owners = count();
            self.tally
                .observation
                .owners
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                    current.checked_sub(self.owners)?.checked_add(owners)
                })
                .assured("the lease replaces its own contribution and the new count fits u64");
            self.owners = owners;
        }
    }
}

impl Drop for BufferOwnerLease {
    fn drop(&mut self) {
        self.tally
            .observation
            .owners
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                current.checked_sub(self.owners)
            })
            .assured("a lease takes back one contribution it added");
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "tests the real host observation")
)]
mod shuttle_checks {
    use nervix_model_harness::shuttle::check_interleavings;
    use nervix_primitives::thread;

    use super::BufferOwnerTally;

    #[test]
    fn shuttle_replacing_buffer_owners_preserves_each_live_contribution() {
        check_interleavings(|| {
            let tally = BufferOwnerTally::default();
            let retiring = tally.lease(2);
            let ending = thread::spawn(move || drop(retiring));
            let opening = tally.clone();
            let replacement = thread::spawn(move || opening.lease(3));
            assert!([0, 2, 3, 5].contains(&tally.sample()));
            ending.join().expect("the retiring lease returns its count");
            let mut replacement = replacement
                .join()
                .expect("the new lease publishes its count");
            assert_eq!(tally.sample(), 3);
            replacement.refresh(|| 4);
            assert_eq!(tally.sample(), 4);
            drop(replacement);
            assert_eq!(tally.sample(), 0);
        });
    }
}
