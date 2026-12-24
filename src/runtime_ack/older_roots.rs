//! Telling when every root a tracker counted at one moment has finished, while its ingestor keeps
//! beginning new ones.
//!
//! Layer: data plane.
//! - **Owns.** The wait for the roots that began before it, and the roots that began since, which
//!   join it as they begin.
//! - **Depends on.** The tracker's counts, and the word that tells a release that someone observes
//!   them.
//! - **Must not know.** Who waits, or what a root acknowledges.
//!
//! A tracker keeps current counts, so on its own it tells only when nothing is outstanding, which
//! the tracker of a running ingestor may never show. While a wait is open, every root the ingestor
//! begins joins it, and the older roots are those the tracker counts beyond the joined ones.
//!
//! A joined root changes the tracker's count and the wait's own count of it under the wait's lock,
//! so a reading under that lock finds the exact number of older roots, however many new ones begin
//! and finish at that moment. An older root takes no lock: its release finds the count observed and
//! wakes the wait, which reads again. With no wait open, a root that begins reads one word nobody
//! writes, and a release costs what it cost before.

use std::fmt;

use meticulous::OptionExt as _;
use nervix_primitives::sync::{
    Arc, Mutex as AsyncMutex, MutexGuard as AsyncMutexGuard, Notify,
    atomic::{AtomicBool, Ordering},
    blocking::Mutex,
};

use super::AckRootTracker;
use crate::runtime_drain_count::{DrainCount, DrainCountObserver};

const JOINED_ROOTS_FIT_IN_MEMORY: &str =
    "every joined root has an in-memory owner, so their count fits in usize";
const JOINED_ROOT_COUNTED: &str = "a joined root leaves a count only after it joined it";

/// Whether a wait asks for the older roots to finish, or also accepts one whose every pending share
/// is parked, which an ownership handoff does not wait for either.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ParkedRoots {
    Awaited,
    LeftParked,
}

impl ParkedRoots {
    /// The count of `tracker` that holds the roots a wait asks about.
    fn counted_by(self, tracker: &AckRootTracker) -> &DrainCount {
        tracker.drain_count(matches!(self, Self::LeftParked))
    }
}

/// Where the wait for a tracker's older roots registers, and where its ingestor's tasks look for it.
///
/// The ingestor's tasks keep their own reference to it beside the tracker's, because every root they
/// begin reads it while every root also writes the tracker's counts.
#[derive(Debug, Default)]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        key = "one ingestor unit's tracker of acknowledgement roots",
        bound = "one load for a root that begins with no wait open; while one is open, one \
                 reference cloned under a guard that never crosses await",
        reason = "a root that begins while a wait is open has to find the wait it joins"
    )
)]
pub(crate) struct OlderRootsWaits {
    /// Whether a wait is open. It orders nothing: a root that misses a wait that just opened counts
    /// as one of the older roots.
    open: AtomicBool,
    joining: Mutex<Option<Arc<JoinedRoots>>>,
    /// Admits one wait at a time, in arrival order.
    turn: AsyncMutex<()>,
    /// An older root finished, or parked its last active share.
    older_left: Notify,
}

impl OlderRootsWaits {
    /// The wait a root that begins now joins, if one is open.
    pub(super) fn joining(&self) -> Option<Arc<JoinedRoots>> {
        if !self.open.load(Ordering::Relaxed) {
            return None;
        }
        self.joining.lock().clone()
    }

    /// Wakes the open wait, if any, to count its older roots again.
    pub(super) fn wake(&self) {
        self.older_left.notify_waiters();
    }
}

/// The roots that began while one wait was open and still count on its tracker.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        key = "the wait for one ingestor unit's older acknowledgement roots",
        bound = "two counts changed under one lock, only by roots that began while the wait was \
                 open; the guard never crosses await",
        reason = "a reading must find the tracker's count and the joined roots' share of it at \
                  one moment"
    )
)]
pub(crate) struct JoinedRoots {
    tracker: Arc<AckRootTracker>,
    counts: Mutex<JoinedCounts>,
}

#[derive(Debug, Default)]
struct JoinedCounts {
    outstanding: usize,
    ownership_handoff: usize,
    /// The wait ended. To a wait opened since, its roots are older ones.
    ended: bool,
}

/// Names the counts alone: the tracker names its open wait in turn.
impl fmt::Debug for JoinedRoots {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("JoinedRoots")
            .field("counts", &self.counts)
            .finish_non_exhaustive()
    }
}

/// What a joined root that left a count owes once the wait's lock is released.
#[derive(Debug, Clone, Copy)]
struct JoinedRelease {
    /// Someone observes the tracker's count.
    observed: bool,
    /// The root counts as an older one to whoever waits now.
    older: bool,
}

impl JoinedRoots {
    /// Counts a root that begins, with its own share active.
    pub(super) fn begin(&self) {
        let mut counts = self.counts.lock();
        self.tracker.outstanding.add(1);
        self.tracker.ownership_handoff_outstanding.add(1);
        counts.outstanding = Self::one_more(counts.outstanding);
        counts.ownership_handoff = Self::one_more(counts.ownership_handoff);
    }

    /// Counts a root whose shares were all parked and that holds an active one again.
    pub(super) fn activate(&self) {
        let mut counts = self.counts.lock();
        self.tracker.ownership_handoff_outstanding.add(1);
        counts.ownership_handoff = Self::one_more(counts.ownership_handoff);
    }

    /// Stops counting a root that holds no active share any more.
    pub(super) fn idle(&self) {
        let count = &self.tracker.ownership_handoff_outstanding;
        let release = {
            let mut counts = self.counts.lock();
            counts.ownership_handoff = Self::one_less(counts.ownership_handoff);
            JoinedRelease {
                observed: count.subtract_unannounced(1),
                older: counts.ended,
            }
        };
        if release.observed {
            count.announce();
        }
        self.wake_a_newer_wait(release);
    }

    /// Stops counting a root that finished.
    pub(super) fn finish(&self) {
        let count = &self.tracker.outstanding;
        let release = {
            let mut counts = self.counts.lock();
            counts.outstanding = Self::one_less(counts.outstanding);
            JoinedRelease {
                observed: count.subtract_unannounced(1),
                older: counts.ended,
            }
        };
        if release.observed {
            count.announce();
        }
        self.wake_a_newer_wait(release);
    }

    pub(super) fn begin_confirming(&self) {
        self.tracker.begin_confirming();
    }

    pub(super) fn end_confirming(&self) {
        self.tracker.end_confirming();
    }

    fn wake_a_newer_wait(&self, release: JoinedRelease) {
        if release.observed && release.older {
            self.tracker.older_roots.wake();
        }
    }

    fn one_more(count: usize) -> usize {
        count.checked_add(1).assured(JOINED_ROOTS_FIT_IN_MEMORY)
    }

    fn one_less(count: usize) -> usize {
        count.checked_sub(1).assured(JOINED_ROOT_COUNTED)
    }

    /// How many of the roots `tracker` counts did not join.
    fn older(&self, parked: ParkedRoots) -> usize {
        let counts = self.counts.lock();
        let joined = match parked {
            ParkedRoots::Awaited => counts.outstanding,
            ParkedRoots::LeftParked => counts.ownership_handoff,
        };
        parked
            .counted_by(&self.tracker)
            .read()
            .checked_sub(joined)
            .verified("this lock holds back every joined root, and each counts on the tracker too")
    }
}

/// An open wait. Every root its ingestor begins joins it until it drops.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a coordinator's question about the records an ingestor holds opens the wait"
    )
)]
struct OlderRoots<'tracker> {
    tracker: &'tracker Arc<AckRootTracker>,
    joined: Arc<JoinedRoots>,
    parked: ParkedRoots,
    /// Has every release tell that the count is observed, so that it wakes this wait.
    _observed: DrainCountObserver<'tracker>,
    _turn: AsyncMutexGuard<'tracker, ()>,
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a coordinator's question about the records an ingestor holds opens the wait"
    )
)]
impl<'tracker> OlderRoots<'tracker> {
    async fn open(tracker: &'tracker Arc<AckRootTracker>, parked: ParkedRoots) -> Self {
        let turn = tracker.older_roots.turn.lock().await;
        let joined = Arc::new(JoinedRoots {
            tracker: tracker.clone(),
            counts: Mutex::new(JoinedCounts::default()),
        });
        *tracker.older_roots.joining.lock() = Some(joined.clone());
        tracker.older_roots.open.store(true, Ordering::Relaxed);
        Self {
            tracker,
            joined,
            parked,
            _observed: parked.counted_by(tracker).observe(),
            _turn: turn,
        }
    }
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "the end of the question that opened the wait closes it"
    )
)]
impl Drop for OlderRoots<'_> {
    fn drop(&mut self) {
        self.tracker
            .older_roots
            .open
            .store(false, Ordering::Relaxed);
        *self.tracker.older_roots.joining.lock() = None;
        self.joined.counts.lock().ended = true;
    }
}

/// Waits until every root `tracker` counts as this wait opens has finished, or holds only parked
/// shares when `parked` accepts that. The ingestor keeps beginning roots meanwhile, and none of
/// those holds the wait up. Dropping the wait closes it.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a coordinator's question about the records an ingestor holds opens the wait"
    )
)]
pub(crate) async fn finished(tracker: &Arc<AckRootTracker>, parked: ParkedRoots) {
    let older = OlderRoots::open(tracker, parked).await;
    loop {
        nervix_primitives::task::consume_budget().await;
        // Registered before the count is read, so a release after the reading ends this wait.
        let left = tracker.older_roots.older_left.notified();
        if older.joined.older(older.parked) == 0 {
            return;
        }
        left.await;
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "explores the wait beside older and joining roots")
)]
mod shuttle_tests;
