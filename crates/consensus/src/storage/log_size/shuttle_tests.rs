//! A mutation's wait for room in the consensus log, explored under Shuttle.
//!
//! Layer: test harness.
//!
//! - **Owns.** The invariants of the wait for room, however removals and the callers interleave
//!   with it: it subscribes to removals before it reads the retained bytes, so a removal racing its
//!   read still ends it; one removal wakes every waiter it makes room for; and a waiter its caller
//!   drops leaves no subscription behind.
//! - **Depends on.** The production log size and the model harness's Shuttle runner.
//! - **Must not know.** Raft, durable storage, or what a waiting mutation proposes.
//!
//! The model has no clock. A wait that missed the removal it waits for would stay blocked after the
//! model's last step, and Shuttle reports that as a deadlock.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::ResultExt as _;
use nervix_model_harness::shuttle::check_random_and_pct;
use nervix_primitives::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task,
};

use super::LogSize;

const MODEL_TASKS_JOIN: &str =
    "Shuttle fails the whole execution when a model task panics, so no join observes one";

/// A threshold these checks never reach: they append nothing.
const SNAPSHOT_THRESHOLD: u64 = 1 << 20;

/// The retained bytes above which a mutation waits, and what the log holds when a check starts.
const CAP: u64 = 100;
const FULL: u64 = 200;

/// Explores `model` on the modeled runtime.
fn explore<Model>(model: impl Fn() -> Model + Send + Sync + 'static)
where
    Model: Future<Output = ()>,
{
    check_random_and_pct(move || {
        nervix_primitives::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .assured("the modeled runtime needs no external resources")
            .block_on(model());
    });
}

/// A log that holds more than the cap.
fn full_log() -> Arc<LogSize> {
    Arc::new(LogSize::opened(FULL, SNAPSHOT_THRESHOLD))
}

fn waiting_for_room(size: &Arc<LogSize>) -> task::JoinHandle<()> {
    let size = size.clone();
    task::spawn(async move { size.retains_at_most(CAP).await })
}

#[test]
fn shuttle_a_removal_racing_the_read_of_a_waiting_mutation_ends_its_wait() {
    explore(|| async {
        let size = full_log();
        let waiting = waiting_for_room(&size);
        size.removed(CAP);
        waiting.await.assured(MODEL_TASKS_JOIN);
        assert!(size.retained() <= CAP);
    });
}

#[test]
fn shuttle_one_removal_wakes_every_mutation_waiting_for_the_room_it_makes() {
    explore(|| async {
        let size = full_log();
        let waiters = [
            waiting_for_room(&size),
            waiting_for_room(&size),
            waiting_for_room(&size),
        ];
        size.removed(CAP / 2);
        for waiting in waiters {
            waiting.await.assured(MODEL_TASKS_JOIN);
        }
    });
}

#[test]
fn shuttle_a_removal_that_leaves_the_log_above_the_cap_keeps_its_mutation_waiting() {
    explore(|| async {
        let size = full_log();
        let room = Arc::new(AtomicBool::new(false));
        let waiting = {
            let size = size.clone();
            let room = room.clone();
            task::spawn(async move {
                size.retains_at_most(CAP).await;
                room.store(true, Ordering::SeqCst);
            })
        };
        size.removed(FULL - 10);
        task::yield_now().await;
        assert!(
            !room.load(Ordering::SeqCst),
            "a removal that leaves the log above the cap makes no room"
        );
        size.removed(CAP);
        waiting.await.assured(MODEL_TASKS_JOIN);
        assert!(room.load(Ordering::SeqCst));
    });
}

#[test]
fn shuttle_a_waiting_mutation_its_caller_drops_leaves_no_subscription() {
    explore(|| async {
        let size = full_log();
        let waiting = waiting_for_room(&size);
        task::yield_now().await;
        waiting.abort();
        assert!(
            waiting.await.is_err(),
            "a wait no removal ended ends only with its caller"
        );
        assert_eq!(
            size.removals.receiver_count(),
            0,
            "the dropped wait's subscription to removals is gone"
        );
    });
}
