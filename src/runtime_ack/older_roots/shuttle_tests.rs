//! Interleavings of a wait for an ingestor's older roots with the roots that finish and begin
//! beside it.

use meticulous::ResultExt as _;
use nervix_model_harness::shuttle::{check_pct, check_random};
use nervix_primitives::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::spawn,
};

use super::{ParkedRoots, finished, tests::Ingestor};
use crate::runtime_ack::AckParkGuard;

const JOINED: &str = "a modeled task's panic fails the Shuttle execution before its joiner resumes";

fn explore(check: impl Fn() + Send + Sync + Clone + 'static) {
    check_random(check.clone(), 1_000);
    check_pct(check, 1_000, 3);
}

/// The wait ends exactly once the roots counted before it finished: never while one of them is
/// outstanding, and always once they all left, although a root that began since still counts.
#[test]
fn shuttle_the_wait_ends_with_the_last_older_root_while_newer_ones_begin() {
    explore(|| {
        shuttle::future::block_on(async {
            let ingestor = Arc::new(Ingestor::new());
            let (older, _older_completion) = ingestor.begin();
            let older_left = Arc::new(AtomicBool::new(false));

            let finishing = {
                let older_left = older_left.clone();
                spawn(async move {
                    older_left.store(true, Ordering::Release);
                    older.ack_success();
                })
            };
            let mut wait = std::pin::pin!(finished(&ingestor.roots, ParkedRoots::Awaited));
            // The first poll opens the wait, so every root that begins from here on is a newer one.
            let opened = futures_util::poll!(wait.as_mut());
            let beginning = {
                let ingestor = ingestor.clone();
                spawn(async move {
                    let (passing, _passing_completion) = ingestor.begin();
                    passing.ack_success();
                    ingestor.begin()
                })
            };
            if opened.is_pending() {
                // The kept root would leave this wait without an end if it counted.
                wait.await;
            }
            assert!(
                older_left.load(Ordering::Acquire),
                "the wait ended while a root that began before it was outstanding"
            );

            finishing.await.assured(JOINED);
            let (kept, _kept_completion) = beginning.await.assured(JOINED);
            ingestor.assert_no_wait_is_open();
            ingestor.assert_counts(1, 1);
            kept.ack_success();
            ingestor.assert_counts(0, 0);
        });
    });
}

/// A root that joined a wait which ended meanwhile is an older one for the next wait, and wakes it
/// as it leaves, wherever its beginning and its end fall against the change of waits. It leaves
/// after the root that joined none, whose own end would wake that wait too.
#[test]
fn shuttle_a_root_of_an_ended_wait_wakes_the_next_one() {
    explore(|| {
        shuttle::future::block_on(async {
            let ingestor = Arc::new(Ingestor::new());
            let (older, _older_completion) = ingestor.begin();
            let withdrawn = {
                let ingestor = ingestor.clone();
                spawn(async move {
                    let mut wait =
                        std::pin::pin!(finished(&ingestor.roots, ParkedRoots::LeftParked));
                    // Opened and polled once, then withdrawn at any later moment.
                    let _pending = futures_util::poll!(wait.as_mut());
                    nervix_primitives::task::yield_now().await;
                })
            };
            let passing = {
                let ingestor = ingestor.clone();
                spawn(async move {
                    let (joined, _joined_completion) = ingestor.begin();
                    nervix_primitives::task::yield_now().await;
                    older.ack_success();
                    joined.ack_success();
                })
            };

            finished(&ingestor.roots, ParkedRoots::LeftParked).await;

            withdrawn.await.assured(JOINED);
            passing.await.assured(JOINED);
            // Nothing begins any more, so a wait that opens now has nothing to wait for.
            finished(&ingestor.roots, ParkedRoots::Awaited).await;
            ingestor.assert_no_wait_is_open();
            ingestor.assert_counts(0, 0);
        });
    });
}

/// Parking and activating roots on both sides of a wait leaves both trackers exact, and the wait
/// ends once each older root finished or holds only parked shares.
#[test]
fn shuttle_roots_that_park_beside_a_wait_keep_every_count_exact() {
    explore(|| {
        shuttle::future::block_on(async {
            let ingestor = Arc::new(Ingestor::new());
            let (older, _older_completion) = ingestor.begin();
            let parking = {
                let older = older.clone();
                spawn(async move { AckParkGuard::new([&older]) })
            };
            let beginning = {
                let ingestor = ingestor.clone();
                spawn(async move {
                    let (newer, _newer_completion) = ingestor.begin();
                    drop(AckParkGuard::new([&newer]));
                    newer.ack_success();
                })
            };

            finished(&ingestor.roots, ParkedRoots::LeftParked).await;

            let parked = parking.await.assured(JOINED);
            beginning.await.assured(JOINED);
            ingestor.assert_no_wait_is_open();
            ingestor.assert_counts(1, 0);
            drop(parked);
            ingestor.assert_counts(1, 1);
            older.ack_success();
            ingestor.assert_counts(0, 0);
        });
    });
}
