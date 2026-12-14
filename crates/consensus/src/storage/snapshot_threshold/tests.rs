//! The appended bytes count what the store's appends and seals do, and only the append that
//! reaches the snapshot byte threshold announces it.

use meticulous::ResultExt as _;

use super::SnapshotThreshold;

const THRESHOLD: u64 = 100;

const SENDER_KEPT: &str = "the threshold keeps the sender of every receiver it hands out";

#[test]
fn only_the_append_that_reaches_the_threshold_announces_a_crossing() {
    let threshold = SnapshotThreshold::opened(THRESHOLD);
    let mut crossings = threshold.threshold_crossings();
    threshold.appended(40);
    threshold.appended(40);
    assert!(!crossings.has_changed().assured(SENDER_KEPT));
    assert!(!threshold.reached_snapshot_threshold());

    threshold.appended(30);
    assert!(crossings.has_changed().assured(SENDER_KEPT));
    assert!(threshold.reached_snapshot_threshold());

    crossings.mark_unchanged();
    threshold.appended(50);
    assert!(
        !crossings.has_changed().assured(SENDER_KEPT),
        "appends past the threshold announce nothing more"
    );
    assert_eq!(threshold.since_snapshot(), 160);
}

#[test]
fn an_append_that_lands_exactly_on_the_threshold_crosses_it() {
    let threshold = SnapshotThreshold::opened(THRESHOLD);
    let crossings = threshold.threshold_crossings();
    threshold.appended(THRESHOLD);
    assert!(crossings.has_changed().assured(SENDER_KEPT));
    assert!(threshold.reached_snapshot_threshold());
}

#[test]
fn a_batch_crosses_the_threshold_only_from_below_it_however_large_the_batch() {
    let threshold = SnapshotThreshold::opened(THRESHOLD);
    assert!(threshold.crosses_snapshot_threshold(THRESHOLD - 1, u64::MAX));
    assert!(threshold.crosses_snapshot_threshold(0, THRESHOLD));
    assert!(!threshold.crosses_snapshot_threshold(0, THRESHOLD - 1));
    assert!(!threshold.crosses_snapshot_threshold(THRESHOLD, u64::MAX));
    assert!(!threshold.crosses_snapshot_threshold(u64::MAX, 1));
}

#[test]
fn a_seal_that_leaves_the_appended_bytes_below_the_threshold_lets_the_next_crossing_announce() {
    let threshold = SnapshotThreshold::opened(THRESHOLD);
    threshold.appended(120);
    let mut crossings = threshold.threshold_crossings();

    threshold.sealed(100);
    assert_eq!(threshold.since_snapshot(), 20);
    assert!(!threshold.reached_snapshot_threshold());
    assert!(
        !crossings.has_changed().assured(SENDER_KEPT),
        "a seal announces nothing: the completed snapshot does"
    );

    threshold.appended(90);
    assert!(crossings.has_changed().assured(SENDER_KEPT));
    crossings.mark_unchanged();

    // The seal opened its view after 5 of the 110 bytes; the 105 appended during it stay counted.
    threshold.sealed(5);
    assert!(
        threshold.reached_snapshot_threshold(),
        "appends during the seal can leave the threshold reached"
    );
    threshold.appended(10);
    assert!(
        !crossings.has_changed().assured(SENDER_KEPT),
        "an append above the threshold crosses nothing"
    );
}

#[test]
fn a_threshold_of_zero_is_always_reached_and_never_crossed() {
    let threshold = SnapshotThreshold::opened(0);
    let crossings = threshold.threshold_crossings();
    assert!(threshold.reached_snapshot_threshold());
    threshold.appended(10);
    assert!(!crossings.has_changed().assured(SENDER_KEPT));
}
