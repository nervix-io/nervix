//! The production retained-log wait under racing durable removals.
//!
//! Layer: test harness.
//!
//! - **Owns.** The orderings of a size check and notifications from a removal: a removal racing
//!   the read wakes every waiter, a removal that leaves the log above the cap keeps its waiter
//!   waiting, and a waiter its caller drops leaves no subscription behind.
//! - **Depends on.** The production retained-log owner and Shuttle.
//! - **Must not know.** How Fjall deletes entries and makes them durable.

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

use super::RetainedLogSize;

#[test]
fn shuttle_a_log_removal_racing_the_size_read_wakes_all_waiters() {
    check_random_and_pct(|| {
        nervix_primitives::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .assured("the modeled runtime needs no external resources")
            .block_on(race_removals());
    });
}

async fn race_removals() {
    let size = Arc::new(RetainedLogSize::new(100));
    let first = size.clone();
    let first_waiter = task::spawn(async move {
        first.wait_for_room(50).await;
        assert!(first.bytes() <= 50);
    });
    let second = size.clone();
    let second_waiter = task::spawn(async move {
        second.wait_for_room(50).await;
        assert!(second.bytes() <= 50);
    });
    size.removal_committed(75, 25);
    task::yield_now().await;
    size.removal_committed(50, 25);
    first_waiter
        .await
        .assured("the first waiter reached the cap");
    second_waiter
        .await
        .assured("the second waiter reached the cap");
}

const MODEL_TASKS_JOIN: &str =
    "Shuttle fails the whole execution when a model task panics, so no join observes one";

/// The retained bytes above which a waiter waits, and what the log holds when a check starts.
const CAP: u64 = 100;
const FULL: u64 = 200;

/// Explores `model` on the modeled runtime.
fn explore<Model>(model: impl Fn() -> Model + Send + Sync + 'static)
where
    Model: std::future::Future<Output = ()>,
{
    check_random_and_pct(move || {
        nervix_primitives::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .assured("the modeled runtime needs no external resources")
            .block_on(model());
    });
}

#[test]
fn shuttle_a_removal_that_leaves_the_log_above_the_cap_keeps_its_waiter_waiting() {
    explore(|| async {
        let size = Arc::new(RetainedLogSize::new(FULL));
        let room = Arc::new(AtomicBool::new(false));
        let waiting = {
            let size = size.clone();
            let room = room.clone();
            task::spawn(async move {
                size.wait_for_room(CAP).await;
                room.store(true, Ordering::SeqCst);
            })
        };
        size.removal_committed(FULL - 10, 10);
        task::yield_now().await;
        assert!(
            !room.load(Ordering::SeqCst),
            "a removal that leaves the log above the cap makes no room"
        );
        size.removal_committed(CAP, FULL - 10 - CAP);
        waiting.await.assured(MODEL_TASKS_JOIN);
        assert!(room.load(Ordering::SeqCst));
    });
}

#[test]
fn shuttle_a_waiter_its_caller_drops_leaves_no_subscription() {
    explore(|| async {
        let size = Arc::new(RetainedLogSize::new(FULL));
        let waiting = {
            let size = size.clone();
            task::spawn(async move { size.wait_for_room(CAP).await })
        };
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
