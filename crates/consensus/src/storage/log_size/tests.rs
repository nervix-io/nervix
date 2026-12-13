//! The log size counts what the store's commits do, and announces only what a waiter needs.

use meticulous::ResultExt as _;
use nervix_primitives::{sync::Arc, task};

use super::LogSize;

const THRESHOLD: u64 = 100;

const SENDER_KEPT: &str = "the log size keeps the sender of every receiver it hands out";

#[test]
fn only_the_append_that_reaches_the_threshold_announces_a_crossing() {
    let size = LogSize::opened(0, THRESHOLD);
    let mut crossings = size.threshold_crossings();
    size.appended(40, 40);
    size.appended(80, 40);
    assert!(!crossings.has_changed().assured(SENDER_KEPT));
    assert!(!size.reached_snapshot_threshold());

    size.appended(110, 30);
    assert!(crossings.has_changed().assured(SENDER_KEPT));
    assert!(size.reached_snapshot_threshold());

    crossings.mark_unchanged();
    size.appended(160, 50);
    assert!(
        !crossings.has_changed().assured(SENDER_KEPT),
        "appends past the threshold announce nothing more"
    );
    assert_eq!(size.retained(), 160);
    assert_eq!(size.since_snapshot(), 160);
}

#[test]
fn an_append_that_lands_exactly_on_the_threshold_crosses_it() {
    let size = LogSize::opened(0, THRESHOLD);
    let crossings = size.threshold_crossings();
    size.appended(THRESHOLD, THRESHOLD);
    assert!(crossings.has_changed().assured(SENDER_KEPT));
    assert!(size.reached_snapshot_threshold());
}

#[test]
fn a_batch_crosses_the_threshold_only_from_below_it_however_large_the_batch() {
    let size = LogSize::opened(0, THRESHOLD);
    assert!(size.crosses_snapshot_threshold(THRESHOLD - 1, u64::MAX));
    assert!(size.crosses_snapshot_threshold(0, THRESHOLD));
    assert!(!size.crosses_snapshot_threshold(0, THRESHOLD - 1));
    assert!(!size.crosses_snapshot_threshold(THRESHOLD, u64::MAX));
    assert!(!size.crosses_snapshot_threshold(u64::MAX, 1));
}

#[test]
fn a_seal_that_leaves_the_appended_bytes_below_the_threshold_lets_the_next_crossing_announce() {
    let size = LogSize::opened(0, THRESHOLD);
    size.appended(120, 120);
    let mut crossings = size.threshold_crossings();

    size.sealed(100);
    assert_eq!(size.since_snapshot(), 20);
    assert!(!size.reached_snapshot_threshold());
    assert!(
        !crossings.has_changed().assured(SENDER_KEPT),
        "a seal announces nothing: the completed snapshot does"
    );

    size.appended(210, 90);
    assert!(crossings.has_changed().assured(SENDER_KEPT));
    crossings.mark_unchanged();

    // The seal opened its view after 5 of the 110 bytes; the 105 appended during it stay counted.
    size.sealed(5);
    assert!(
        size.reached_snapshot_threshold(),
        "appends during the seal can leave the threshold reached"
    );
    size.appended(220, 10);
    assert!(
        !crossings.has_changed().assured(SENDER_KEPT),
        "an append above the threshold crosses nothing"
    );
}

#[test]
fn a_threshold_of_zero_is_always_reached_and_never_crossed() {
    let size = LogSize::opened(0, 0);
    let crossings = size.threshold_crossings();
    assert!(size.reached_snapshot_threshold());
    size.appended(10, 10);
    assert!(!crossings.has_changed().assured(SENDER_KEPT));
}

#[test]
fn a_removal_announces_the_retained_bytes_it_left_and_an_append_announces_none() {
    let size = LogSize::opened(300, THRESHOLD);
    let mut removals = size.removals();
    size.appended(400, 100);
    assert!(
        !removals.has_changed().assured(SENDER_KEPT),
        "nothing waits for the log to grow"
    );
    size.removed(150);
    assert!(removals.has_changed().assured(SENDER_KEPT));
    assert_eq!(*removals.borrow_and_update(), 150);
    assert_eq!(size.retained(), 150);
    assert_eq!(
        size.since_snapshot(),
        100,
        "a removal leaves the appended bytes as they were"
    );
}

#[test]
fn the_retained_bytes_after_a_change_are_counted_before_it_commits() {
    let size = LogSize::opened(u64::MAX - 1, THRESHOLD);
    assert_eq!(size.retained_after_append(1), Some(u64::MAX));
    assert_eq!(size.retained_after_append(2), None);
    assert_eq!(size.retained_after_removal(u64::MAX - 1), Some(0));
    assert_eq!(size.retained_after_removal(u64::MAX), None);
}

#[nervix_primitives::test]
async fn a_wait_for_room_ends_at_once_at_the_cap_and_otherwise_with_the_removal_that_makes_it() {
    let size = Arc::new(LogSize::opened(200, THRESHOLD));
    size.retains_at_most(200).await;

    let waiting = task::spawn({
        let size = size.clone();
        async move { size.retains_at_most(100).await }
    });
    size.removed(150);
    task::yield_now().await;
    assert!(
        !waiting.is_finished(),
        "150 retained bytes are above the cap"
    );
    size.removed(100);
    waiting
        .await
        .assured("the wait returns once a removal leaves the log at its cap");
    assert_eq!(size.removals.receiver_count(), 0);
}
