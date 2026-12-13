//! The production retained-log wait under racing durable removals.
//!
//! Layer: test harness.
//!
//! - **Owns.** The orderings of a size check and notifications from a removal.
//! - **Depends on.** The production retained-log owner and Shuttle.
//! - **Must not know.** How Fjall deletes entries and makes them durable.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::ResultExt as _;
use nervix_model_harness::shuttle::check_random_and_pct;
use nervix_primitives::{sync::Arc, task};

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
