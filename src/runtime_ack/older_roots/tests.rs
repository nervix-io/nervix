//! The wait for an ingestor's older roots, while the ingestor keeps beginning new ones.

use meticulous::ResultExt as _;
use nervix_primitives::sync::Arc;

use super::{super::RootCounts, *};
use crate::runtime_ack::{AckCompletion, AckOutcome, AckParkGuard, AckSet};

/// The trackers of one ingestor as the tasks that begin its roots hold them.
pub(super) struct Ingestor {
    pub(super) domain: Arc<AckRootTracker>,
    pub(super) roots: Arc<AckRootTracker>,
    waits: Arc<OlderRootsWaits>,
}

impl Ingestor {
    pub(super) fn new() -> Self {
        let roots = Arc::new(AckRootTracker::default());
        Self {
            domain: Arc::new(AckRootTracker::default()),
            waits: roots.older_roots(),
            roots,
        }
    }

    pub(super) fn begin(&self) -> (AckSet, AckCompletion) {
        AckSet::tracked_roots(self.counts())
    }

    pub(super) fn begin_confirmed(&self) -> (AckSet, AckCompletion) {
        AckSet::confirmed_roots(self.counts())
    }

    fn counts(&self) -> RootCounts {
        RootCounts::of_ingestor(&self.domain, &self.roots, &self.waits)
    }

    pub(super) fn assert_counts(&self, outstanding: usize, ownership_handoff: usize) {
        for tracker in [&self.domain, &self.roots] {
            assert_eq!(tracker.outstanding(), outstanding);
            assert_eq!(
                tracker.outstanding_for_ownership_handoff(),
                ownership_handoff
            );
        }
    }

    /// Whether no wait is registered any more, so a root that begins counts on the trackers alone.
    pub(super) fn assert_no_wait_is_open(&self) {
        assert!(self.waits.joining().is_none());
        assert!(!self.roots.outstanding.is_observed());
        assert!(!self.roots.ownership_handoff_outstanding.is_observed());
    }
}

#[nervix_primitives::test]
async fn an_ingestor_with_nothing_outstanding_has_no_older_roots() {
    let ingestor = Ingestor::new();

    finished(&ingestor.roots, ParkedRoots::Awaited).await;
    finished(&ingestor.roots, ParkedRoots::LeftParked).await;

    ingestor.assert_no_wait_is_open();
}

#[nervix_primitives::test]
async fn roots_that_begin_during_the_wait_do_not_hold_it_up() {
    let ingestor = Ingestor::new();
    let (first, _first_completion) = ingestor.begin();
    let (second, _second_completion) = ingestor.begin();
    let mut wait = std::pin::pin!(finished(&ingestor.roots, ParkedRoots::Awaited));
    assert!(futures_util::poll!(wait.as_mut()).is_pending());

    let (newer, newer_completion) = ingestor.begin();
    let (passing, _passing_completion) = ingestor.begin();
    ingestor.assert_counts(4, 4);
    passing.ack_success();
    first.ack_success();
    assert!(
        futures_util::poll!(wait.as_mut()).is_pending(),
        "one of the roots that began before the wait is still outstanding"
    );

    second.no_ack("the older record failed");
    wait.await;

    ingestor.assert_no_wait_is_open();
    ingestor.assert_counts(1, 1);
    newer.ack_success();
    assert_eq!(newer_completion.wait().await, AckOutcome::Ack);
    ingestor.assert_counts(0, 0);
}

#[nervix_primitives::test]
async fn a_parked_older_root_holds_up_only_a_wait_that_asks_for_parked_roots() {
    let ingestor = Ingestor::new();
    let (older, _completion) = ingestor.begin();
    let parked = AckParkGuard::new([&older]);

    finished(&ingestor.roots, ParkedRoots::LeftParked).await;

    let mut wait = std::pin::pin!(finished(&ingestor.roots, ParkedRoots::Awaited));
    assert!(futures_util::poll!(wait.as_mut()).is_pending());
    drop(parked);
    assert!(futures_util::poll!(wait.as_mut()).is_pending());
    older.ack_success();
    wait.await;
    ingestor.assert_counts(0, 0);
}

#[nervix_primitives::test]
async fn an_older_root_that_parks_during_the_wait_ends_one_that_leaves_roots_parked() {
    let ingestor = Ingestor::new();
    let (older, _older_completion) = ingestor.begin();
    let mut wait = std::pin::pin!(finished(&ingestor.roots, ParkedRoots::LeftParked));
    assert!(futures_util::poll!(wait.as_mut()).is_pending());

    // A newer root that parks and becomes active again changes neither share of the count.
    let (newer, _newer_completion) = ingestor.begin();
    drop(AckParkGuard::new([&newer]));
    ingestor.assert_counts(2, 2);
    assert!(futures_util::poll!(wait.as_mut()).is_pending());

    let _parked = AckParkGuard::new([&older]);
    wait.await;
    ingestor.assert_counts(2, 1);
}

#[nervix_primitives::test]
async fn an_older_root_counts_until_its_source_confirmed_it() {
    let ingestor = Ingestor::new();
    let (older, mut confirming) = ingestor.begin_confirmed();
    let mut wait = std::pin::pin!(finished(&ingestor.roots, ParkedRoots::LeftParked));
    assert!(futures_util::poll!(wait.as_mut()).is_pending());

    older.ack_success();
    let (newer, mut newer_confirming) = ingestor.begin_confirmed();
    newer.ack_success();
    assert_eq!(ingestor.roots.confirmations().confirming, 2);
    assert_eq!(
        newer_confirming.wait_for_progress().await,
        crate::runtime_ack::AckProgress::Complete(AckOutcome::Ack)
    );
    drop(newer_confirming);
    assert!(
        futures_util::poll!(wait.as_mut()).is_pending(),
        "the source has not confirmed the older record yet"
    );

    assert_eq!(
        confirming.wait_for_progress().await,
        crate::runtime_ack::AckProgress::Complete(AckOutcome::Ack)
    );
    drop(confirming);
    wait.await;
    assert_eq!(ingestor.roots.confirmations().confirming, 0);
    ingestor.assert_counts(0, 0);
}

#[nervix_primitives::test]
async fn the_roots_of_an_ended_wait_are_older_ones_for_the_next() {
    let ingestor = Ingestor::new();
    let (older, _older_completion) = ingestor.begin();
    let (joined, _joined_completion) = {
        let mut withdrawn = std::pin::pin!(finished(&ingestor.roots, ParkedRoots::Awaited));
        assert!(futures_util::poll!(withdrawn.as_mut()).is_pending());
        ingestor.begin()
    };
    ingestor.assert_no_wait_is_open();
    ingestor.assert_counts(2, 2);

    let mut wait = std::pin::pin!(finished(&ingestor.roots, ParkedRoots::Awaited));
    assert!(futures_util::poll!(wait.as_mut()).is_pending());
    older.ack_success();
    assert!(
        futures_util::poll!(wait.as_mut()).is_pending(),
        "the root that joined the withdrawn wait began before this one"
    );
    joined.ack_success();
    wait.await;
    ingestor.assert_counts(0, 0);
}

#[nervix_primitives::test]
async fn waits_for_one_ingestor_take_turns() {
    let ingestor = Ingestor::new();
    let (older, _older_completion) = ingestor.begin();
    let mut first = std::pin::pin!(finished(&ingestor.roots, ParkedRoots::Awaited));
    assert!(futures_util::poll!(first.as_mut()).is_pending());
    let mut second = std::pin::pin!(finished(&ingestor.roots, ParkedRoots::LeftParked));
    assert!(futures_util::poll!(second.as_mut()).is_pending());
    let (between, _between_completion) = ingestor.begin();

    older.ack_success();
    first.await;
    assert!(
        futures_util::poll!(second.as_mut()).is_pending(),
        "the second wait opened as the first ended, and a root had begun by then"
    );
    between.ack_success();
    second.await;
    ingestor.assert_no_wait_is_open();
}

#[nervix_primitives::test]
async fn a_root_dropped_unanswered_leaves_the_wait_it_joined() {
    let ingestor = Ingestor::new();
    let (older, _older_completion) = ingestor.begin();
    let mut wait = std::pin::pin!(finished(&ingestor.roots, ParkedRoots::Awaited));
    assert!(futures_util::poll!(wait.as_mut()).is_pending());

    let (abandoned, _abandoned_completion) = ingestor.begin();
    drop(abandoned);
    ingestor.assert_counts(1, 1);
    assert!(futures_util::poll!(wait.as_mut()).is_pending());

    drop(older);
    wait.await;
    ingestor.assert_counts(0, 0);
}

/// Tasks on two threads keep beginning, parking and finishing roots while waits open and close beside
/// them. Every wait ends, and in the end no root counts anywhere.
#[nervix_primitives::test(flavor = "multi_thread", worker_threads = 2)]
async fn waits_open_and_close_beside_tasks_that_keep_beginning_roots() {
    const INGESTING_TASKS: usize = 4;
    const ROOTS_OF_A_TASK: usize = 500;

    let ingestor = Arc::new(Ingestor::new());
    let mut ingesting = Vec::with_capacity(INGESTING_TASKS);
    for _ in 0..INGESTING_TASKS {
        let ingestor = ingestor.clone();
        ingesting.push(nervix_primitives::task::spawn(async move {
            for _ in 0..ROOTS_OF_A_TASK {
                nervix_primitives::task::consume_budget().await;
                let (root, completion) = ingestor.begin();
                let parked = AckParkGuard::new([&root]);
                nervix_primitives::task::yield_now().await;
                drop(parked);
                root.ack_success();
                assert_eq!(completion.wait().await, AckOutcome::Ack);
            }
        }));
    }
    while ingesting.iter().any(|task| !task.is_finished()) {
        nervix_primitives::task::consume_budget().await;
        finished(&ingestor.roots, ParkedRoots::Awaited).await;
        finished(&ingestor.roots, ParkedRoots::LeftParked).await;
    }
    for task in ingesting {
        task.await.assured("every root of the task is acknowledged");
    }

    ingestor.assert_no_wait_is_open();
    ingestor.assert_counts(0, 0);
}

/// One fresh diagnostic process installs its detector before any tracked lock exists, then has
/// several threads meet at the locks of the wait.
#[cfg(feature = "deloxide")]
#[test]
fn deloxide_older_roots_beside_new_ones() {
    let directory = std::env::var_os("NERVIX_DEADLOCK_EVIDENCE_DIRECTORY")
        .map(nervix_deadlock::EvidenceDirectory::new);
    nervix_deadlock::DiagnosticRun::start(directory)
        .assured("the older roots diagnostic process starts its detector once");
    waits_open_and_close_beside_tasks_that_keep_beginning_roots();
}

#[test]
fn an_open_wait_and_its_tracker_print_without_naming_each_other_forever() {
    let tracker = Arc::new(AckRootTracker::default());
    let joined = Arc::new(JoinedRoots {
        tracker: tracker.clone(),
        counts: Mutex::new(JoinedCounts::default()),
    });
    *tracker.older_roots.joining.lock() = Some(joined.clone());

    let printed = format!("{tracker:?}");

    assert!(printed.contains("JoinedRoots"), "{printed}");
    *tracker.older_roots.joining.lock() = None;
}
