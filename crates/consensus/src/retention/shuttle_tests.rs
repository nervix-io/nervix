//! Retention's wait for the log to change, explored under Shuttle.
//!
//! Layer: test harness.
//!
//! - **Owns.** The invariants of the retention wait, however appends, removals, completed
//!   snapshots and the end of Raft interleave with it: it subscribes before it reads, so a change
//!   racing a read still wakes it; a burst of appends costs at most one more pass and one snapshot
//!   request; what is announced while a pass runs costs exactly one more pass and one more
//!   measurement of the covered log; and it ends when Raft stops.
//! - **Depends on.** The model node, which drives the production retention pass and
//!   observations, and the model harness's Shuttle runner.
//! - **Must not know.** Raft, durable storage, or how the covered suffix is measured.
//!
//! The model has no clock. A wait that missed a change would stay blocked after the model's last
//! step, and Shuttle reports that as a deadlock.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::ResultExt as _;
use nervix_model_harness::shuttle::check_random_and_pct;
use nervix_primitives::sync::watch;

use super::model::{Answers, Node, Running, SNAPSHOT_THRESHOLD};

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

#[test]
fn shuttle_a_crossing_racing_the_first_read_still_asks_for_a_snapshot() {
    explore(|| async {
        let node = Node::with_snapshot(None);
        let mut running = Running::start(&node, Answers::default());
        node.log.appended(SNAPSHOT_THRESHOLD, SNAPSHOT_THRESHOLD);
        running.until(|steps| steps.snapshot_requests == 1).await;
        let steps = running.stop(&node).await;
        assert_eq!(steps.snapshot_requests, 1);
    });
}

#[test]
fn shuttle_a_burst_of_appends_asks_for_one_snapshot_in_at_most_one_more_pass() {
    explore(|| async {
        let node = Node::with_snapshot(Some(1));
        let mut running = Running::start(&node, Answers::default());
        let mut retained = 0;
        for _ in 0..5 {
            retained += SNAPSHOT_THRESHOLD / 4;
            node.log.appended(retained, SNAPSHOT_THRESHOLD / 4);
        }
        running.until(|steps| steps.snapshot_requests == 1).await;
        let steps = running.stop(&node).await;
        assert_eq!(
            steps.snapshot_requests, 1,
            "a build already asked for is not asked for again"
        );
        assert!(
            steps.passes <= 2,
            "the burst crossed the threshold once, so it costs at most one more pass: {steps:?}"
        );
    });
}

#[test]
fn shuttle_a_snapshot_and_a_removal_during_a_pass_cost_exactly_one_more_measurement() {
    explore(|| async {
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
        assert_eq!(
            steps.measurements,
            [10, 20],
            "the snapshot and the removal announced during the first pass cost one measurement, \
             against the newer snapshot"
        );
        assert_eq!(steps.purges, [5, 5]);
    });
}

#[test]
fn shuttle_a_snapshot_completed_racing_the_first_read_is_measured() {
    explore(|| async {
        let node = Node::with_snapshot(None);
        let mut running = Running::start(&node, Answers::default());
        node.complete_snapshot(7);
        running.until(|steps| steps.measurements.contains(&7)).await;
        let steps = running.stop(&node).await;
        assert_eq!(steps.measurements, [7]);
    });
}

#[test]
fn shuttle_retention_ends_when_raft_stops() {
    explore(|| async {
        let node = Node::with_snapshot(Some(3));
        let running = Running::start(&node, Answers::default());
        let steps = running.stop(&node).await;
        assert!(steps.measurements.len() <= 1);
        assert_eq!(steps.snapshot_requests, 0);
    });
}
