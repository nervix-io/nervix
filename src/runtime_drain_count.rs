//! Work counts that wake a drain only while the drain observes them.
//!
//! Layer: data plane.
//! - **Owns.** The wake registration published in the same word as a work count.
//! - **Depends on.** Primitive atomics, a cold registration lock, and notification.
//! - **Must not know.** The owners of the work or the operation waiting for it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "counts the data plane's retained work")
)]

use arch_into::ArchInto as _;
use nervix_primitives::sync::{
    Notify,
    atomic::{AtomicU64, Ordering},
    blocking::Mutex,
};

/// The high bit indicates an observer. Each count totals in-memory objects, or, in a relay's
/// handed-on sequence and a tracker's sequence of confirmed roots, admits a billion a second for
/// over 290 years.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the high bit of the atomic word holds the observer flag"
    )
)]
const OBSERVED: u64 = 1 << (u64::BITS - 1);

#[derive(Debug, Default)]
pub(crate) struct DrainCount {
    word: AtomicU64,
    /// Registration state stays out of the cache lines that hold the owner's work counts.
    observers: Box<Observers>,
}

#[derive(Debug, Default)]
struct Observers {
    registrations: Mutex<usize>,
    changed: Notify,
}

impl DrainCount {
    /// A read-modify-write for intake observations that must pair with the admission fence.
    pub(crate) fn read(&self) -> usize {
        (self.word.fetch_add(0, Ordering::AcqRel) & !OBSERVED).arch_into()
    }

    /// Relay sequence numbers remain wide even when the number of simultaneously held batches
    /// is bounded by the size of the process.
    pub(crate) fn load_sequence(&self, ordering: Ordering) -> u64 {
        self.word.load(ordering) & !OBSERVED
    }

    pub(crate) fn load(&self, ordering: Ordering) -> usize {
        self.load_sequence(ordering).arch_into()
    }

    /// Whether a drain is registered with this count.
    pub(crate) fn is_observed(&self) -> bool {
        self.word.load(Ordering::Acquire) & OBSERVED != 0
    }

    /// Waits until no drain is registered with this count.
    ///
    /// An owner that has more work to start, none of which anybody waits for, starts it after this
    /// wait. A drain then waits for the work it found and never for what the owner had yet to start.
    pub(crate) async fn unobserved(&self) {
        loop {
            nervix_primitives::task::consume_budget().await;
            // Registered before the read, so a drain that ends after it wakes this wait.
            let changed = self.observers.changed.notified();
            if !self.is_observed() {
                return;
            }
            changed.await;
        }
    }

    /// Orders what this thread did before with every update of the count: an update that came first
    /// shows in the loads that follow, and one that comes later acquires what this thread did.
    pub(crate) fn synchronize(&self) {
        self.word.fetch_add(0, Ordering::AcqRel);
    }

    pub(crate) fn add(&self, items: usize) {
        self.word.fetch_add(items.arch_into(), Ordering::AcqRel);
    }

    /// Adds `items` that entered a buffer a force flush releases, and announces the arrival. With no
    /// drain observing, it costs what [`Self::add`] costs, and work that arrived before a drain
    /// registered is in the work its first reading holds.
    pub(crate) fn add_announced(&self, items: usize, arrivals: &AtomicU64) {
        let previous = self.word.fetch_add(items.arch_into(), Ordering::AcqRel);
        self.announce_arrival(previous, arrivals);
    }

    /// Subtracts `items` that leave their owner's hands for a place where a force flush finds them,
    /// and announces the arrival there. With no drain observing, it costs what [`Self::subtract`]
    /// costs, and what left before a drain registered is in place for the drain's first flush.
    pub(crate) fn subtract_announced(&self, items: usize, arrivals: &AtomicU64) {
        let previous = self.withdraw(items);
        self.announce_arrival(previous, arrivals);
    }

    /// Counts an arrival in `arrivals` and wakes the drain when one observed the count at the update
    /// that found `previous`. A drain whose flush ran before the work arrived tells the arrival by
    /// the change of `arrivals`, and flushes again.
    fn announce_arrival(&self, previous: u64, arrivals: &AtomicU64) {
        if previous & OBSERVED == 0 {
            return;
        }
        // A standalone count of arrivals while a drain observes: a billion arrivals a second take
        // over five centuries to reach its limit.
        arrivals.fetch_add(1, Ordering::Relaxed);
        // Publishes the arrival in this word: a drain whose synchronized reading reaches this
        // update reads the arrival's count too, and a drain whose reading precedes it registered
        // its wake before this update, which the notification below then reaches.
        self.synchronize();
        self.announce();
    }

    pub(crate) fn subtract(&self, items: usize) {
        if self.subtract_unannounced(items) {
            self.announce();
        }
    }

    /// Subtracts as [`Self::subtract`] does, and answers whether the count is observed. The caller
    /// then owes its observers [`Self::announce`], which it can put off until it let go of a lock.
    pub(crate) fn subtract_unannounced(&self, items: usize) -> bool {
        self.withdraw(items) & OBSERVED != 0
    }

    /// Wakes whoever observes the count, for a release that found it observed.
    pub(crate) fn announce(&self) {
        self.observers.changed.notify_waiters();
    }

    fn withdraw(&self, items: usize) -> u64 {
        let items: u64 = items.arch_into();
        let previous = self.word.fetch_sub(items, Ordering::AcqRel);
        debug_assert!((previous & !OBSERVED) >= items);
        previous
    }

    /// The force-flush coordinator wakes its observers for completed obligations. Treating that
    /// completion as ordinary work progress would make a drain request its own flush again.
    pub(crate) fn complete_flush(&self) {
        self.word.fetch_sub(1, Ordering::AcqRel);
    }

    /// A sequence of work that left its owner increases: the batches a relay handed on, or the
    /// resolved roots whose owner confirmed the outcome.
    pub(crate) fn hand_on(&self, ordering: Ordering) {
        let previous = self.word.fetch_add(1, ordering);
        if previous & OBSERVED != 0 {
            self.announce();
        }
    }

    /// Arm before registering the notification and reading the owners. A decrease preceding the
    /// arm is visible to the subsequent observation. A decrease after the arm either precedes
    /// the observation or wakes the registered waiter. The publisher needs no extra atomic
    /// operation, since its work-count update tells it whether the count is observed.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a held entity gate registers with its work owners"
        )
    )]
    pub(crate) fn observe(&self) -> DrainCountObserver<'_> {
        let mut observers = self.observers.registrations.lock();
        *observers += 1;
        if *observers == 1 {
            self.word.fetch_or(OBSERVED, Ordering::AcqRel);
        }
        DrainCountObserver(self)
    }
}

pub(crate) struct DrainCountObserver<'a>(&'a DrainCount);

impl DrainCountObserver<'_> {
    pub(crate) fn signal(&self) -> &Notify {
        &self.0.observers.changed
    }

    /// After registering for the next wake, acquire any release that came before the wait's
    /// observation. The following count load can then use the owner's ordinary read order.
    pub(crate) fn synchronize(&self) {
        self.0.synchronize();
    }
}

impl Drop for DrainCountObserver<'_> {
    #[cfg_attr(
        nervix_lint,
        nervix::context(lifecycle, reason = "the held gate's drain removes its registration")
    )]
    fn drop(&mut self) {
        let mut observers = self.0.observers.registrations.lock();
        *observers -= 1;
        if *observers > 0 {
            return;
        }
        self.0.word.fetch_and(!OBSERVED, Ordering::AcqRel);
        drop(observers);
        // Whoever waits in `DrainCount::unobserved` goes on now.
        self.0.observers.changed.notify_waiters();
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "exercises the work owner's wake")
)]
mod shuttle_tests;

#[cfg(all(test, feature = "loom"))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "models the packed registration word")
)]
mod loom_models;
