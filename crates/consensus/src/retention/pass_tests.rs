//! What the retention pass asks of Raft and the stored log, on the ordinary runtime.
//!
//! The model node drives the production pass and observations; only Raft and the store's scan are
//! modeled. Each test waits for the step it expects rather than for a time, so a missed
//! announcement shows as a test that never finishes.

use nervix_primitives::sync::watch;

use super::model::{Answers, Node, Running, SNAPSHOT_THRESHOLD};

#[nervix_primitives::test]
async fn a_crossing_asks_for_one_snapshot_per_completed_snapshot_and_each_snapshot_is_measured() {
    let node = Node::with_snapshot(None);
    let mut running = Running::start(&node, Answers::default());
    node.log.appended(SNAPSHOT_THRESHOLD, SNAPSHOT_THRESHOLD);
    running.until(|steps| steps.snapshot_requests == 1).await;

    // The build completed while the threshold is still reached, so the next one is asked for.
    node.complete_snapshot(1);
    let steps = running
        .until(|steps| steps.snapshot_requests == 2 && steps.measurements == [1])
        .await;
    assert!(
        steps.purges.is_empty(),
        "the covered log is inside its bounds"
    );

    // A seal that left the appended bytes below the threshold asks for nothing more.
    node.log.sealed(SNAPSHOT_THRESHOLD);
    node.complete_snapshot(2);
    running.until(|steps| steps.measurements == [1, 2]).await;
    let steps = running.stop(&node).await;
    assert_eq!(steps.snapshot_requests, 2);
}

#[nervix_primitives::test]
async fn a_failed_measurement_is_not_retried_until_a_removal_or_a_snapshot_changes_the_log() {
    let node = Node::with_snapshot(Some(5));
    let mut running = Running::start(
        &node,
        Answers {
            boundary: Some(3),
            failing_first_measurement: true,
            ..Answers::default()
        },
    );
    let failed = running.until(|steps| steps.measurements == [5]).await;
    assert!(
        failed.purges.is_empty(),
        "a failed measurement purges nothing"
    );

    node.log.removed(0);
    let steps = running
        .until(|steps| steps.measurements == [5, 5] && steps.purges == [3])
        .await;
    assert_eq!(steps.snapshot_requests, 0);
    let steps = running.stop(&node).await;
    assert_eq!(steps.purges, [3]);
}

#[nervix_primitives::test]
async fn a_snapshot_and_a_removal_announced_during_a_pass_cost_one_more_measurement() {
    let node = Node::with_snapshot(Some(10));
    let (gate, held) = watch::channel(false);
    let mut running = Running::start(
        &node,
        Answers {
            boundary: Some(5),
            first_measurement: Some(held),
            ..Answers::default()
        },
    );
    running.until(|steps| steps.measurements == [10]).await;
    node.complete_snapshot(20);
    node.log.removed(0);
    gate.send_replace(true);
    running.until(|steps| steps.measurements.len() == 2).await;
    let steps = running.stop(&node).await;
    assert_eq!(steps.measurements, [10, 20]);
    assert_eq!(steps.purges, [5, 5]);
}

#[nervix_primitives::test]
async fn a_snapshot_request_a_stopped_raft_refuses_ends_retention() {
    let node = Node::with_snapshot(None);
    node.log.appended(SNAPSHOT_THRESHOLD, SNAPSHOT_THRESHOLD);
    let running = Running::start(
        &node,
        Answers {
            raft_stopped: true,
            ..Answers::default()
        },
    );
    let steps = running.ended().await;
    assert_eq!(steps.snapshot_requests, 1);
    assert!(steps.measurements.is_empty());
}

#[nervix_primitives::test]
async fn a_purge_a_stopped_raft_refuses_ends_retention() {
    let node = Node::with_snapshot(Some(4));
    let running = Running::start(
        &node,
        Answers {
            boundary: Some(2),
            raft_stopped: true,
            ..Answers::default()
        },
    );
    let steps = running.ended().await;
    assert_eq!(steps.measurements, [4]);
    assert_eq!(steps.purges, [2]);
}

#[nervix_primitives::test]
async fn retention_ends_when_raft_stops() {
    let node = Node::with_snapshot(None);
    let running = Running::start(&node, Answers::default());
    let steps = running.stop(&node).await;
    assert!(steps.measurements.is_empty());
    assert_eq!(steps.snapshot_requests, 0);
}
