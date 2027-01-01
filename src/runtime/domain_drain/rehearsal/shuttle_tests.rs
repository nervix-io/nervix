//! The wait for everything a node holds, explored beside the owners that release it and the ones
//! that take more in.

use std::future::Future;

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_model_harness::shuttle::{check_pct, check_random};
use nervix_primitives::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{JoinHandle, spawn},
};

use super::tests::RunningNode;
use crate::runtime::{
    AckMode,
    relay_transit::RelayTransitStay,
    test_fixtures::{let_the_raced_work_go_on, test_reader},
};

const JOINED: &str = "a modeled task's panic fails the Shuttle execution before its joiner resumes";
const FLUSHES_OPEN: &str = "the domain's flush coordinator stays open while the check runs";

fn explore(check: impl Fn() + Send + Sync + Clone + 'static) {
    check_random(check.clone(), 1_000);
    check_pct(check, 1_000, 3);
}

/// What the node held as the check began and has not let go of yet.
#[derive(Clone)]
struct Held(Arc<AtomicUsize>);

impl Held {
    fn of(items: usize) -> Self {
        Self(Arc::new(AtomicUsize::new(items)))
    }

    /// Lets one item go in a task of its own, at any moment around the wait. A release that always
    /// went first would hide a wait that leaves its item out. The item counts as gone just before
    /// `release` runs, so a wait that ends after the last release finds none left.
    fn release(&self, release: impl Future<Output = ()> + Send + 'static) -> JoinHandle<()> {
        let held = self.0.clone();
        spawn(async move {
            let_the_raced_work_go_on().await;
            held.fetch_sub(1, Ordering::AcqRel);
            release.await;
        })
    }

    fn assert_none_is_left(&self) {
        assert_eq!(
            self.0.load(Ordering::Acquire),
            0,
            "the wait ended while the node held something from before it"
        );
    }
}

/// A record, a relay's batch and an emitter's message leave at any moment around the wait's
/// registrations and readings. The wait ends once all three left, and never before, although the
/// reader and the relay keep what they took in since.
#[test]
fn shuttle_the_wait_ends_with_the_last_of_what_the_node_held_while_it_keeps_newer_work() {
    explore(|| {
        shuttle::future::block_on(async {
            let mut node = RunningNode::new();
            let (reader, roots) = node.ingestor("reader");
            let (events, fanout) = node.relay("events");
            let (out, messages) = node.failing_emitter("out", 1);
            for asked in [&reader, &events, &out] {
                node.ask(asked);
            }
            let (older, _older_completion) = roots.tracked_root();
            let batch = RelayTransitStay::begin(fanout.transit().clone());
            let held = Held::of(3);
            let releases = [
                held.release(async move { older.ack_success() }),
                held.release(async move { drop(batch) }),
                held.release(async move { messages.drain_count().subtract(1) }),
            ];

            let mut wait = std::pin::pin!(node.finish());
            // The first poll registers with every owner, so what arrives from here on is newer.
            let began = futures_util::poll!(wait.as_mut());
            let arriving = spawn(async move {
                let batch = RelayTransitStay::begin(fanout.transit().clone());
                (batch, roots.tracked_root())
            });
            if began.is_pending() {
                wait.await;
            }
            held.assert_none_is_left();

            for release in releases {
                release.await.assured(JOINED);
            }
            let _newer = arriving.await.assured(JOINED);
        });
    });
}

/// Two readers take a relay's batch, or end without it, at any moment around the wait's readings.
/// The wait ends once neither has it before it any more, and never before.
#[test]
fn shuttle_the_wait_outlasts_every_reader_that_has_not_taken_a_batch() {
    explore(|| {
        shuttle::future::block_on(async {
            let mut node = RunningNode::new();
            let (events, fanout) = node.relay("events");
            node.ask(&events);
            let producer = node.producer("events", &fanout);
            let mut reads = fanout.register_reader(&test_reader("reads"), AckMode::Attached);
            let ends = fanout.register_reader(&test_reader("ends"), AckMode::Attached);
            producer.send().await;
            let held = Held::of(2);
            let taken = held.release(async move {
                let batch = reads.recv().await.assured("the reader is registered");
                batch.ack_success();
            });
            let ended = held.release(async move { drop(ends) });

            node.finish().await;
            held.assert_none_is_left();

            taken.await.assured(JOINED);
            ended.await.assured(JOINED);
        });
    });
}

/// Two planned moves let go of the units they hold at any moment around the wait's readings, and a
/// unit finishes the record its move paused only after that. The wait ends once both moves let go
/// and the record is finished, and never before.
#[test]
fn shuttle_the_wait_outlasts_every_planned_move_and_what_it_paused() {
    explore(|| {
        shuttle::future::block_on(async {
            let mut node = RunningNode::new();
            let (reader, roots) = node.ingestor("reader");
            let (events, _fanout) = node.relay("events");
            node.ask(&reader);
            node.ask(&events);
            let (paused, _completion) = roots.tracked_root();
            let held = Held::of(3);
            let moves_the_reader = node.hold_for_a_planned_move(&reader).await;
            let moves_the_relay = node.hold_for_a_planned_move(&events).await;
            let reader_released = held.release(moves_the_reader.let_go());
            let resumed = {
                let held = held.clone();
                spawn(async move {
                    reader_released.await.assured(JOINED);
                    held.release(async move { paused.ack_success() })
                        .await
                        .assured(JOINED);
                })
            };
            let events_released = held.release(moves_the_relay.let_go());

            node.finish().await;
            held.assert_none_is_left();

            resumed.await.assured(JOINED);
            events_released.await.assured(JOINED);
        });
    });
}

/// The flush the wait asks an emitter for finds its destination down, so the emitter records a retry
/// and finishes the flush with its message still in hand. The destination comes back at any moment
/// after that. The wait reads the retry only once the flush is finished, so it ends once the retry
/// is over, and never before.
#[test]
fn shuttle_a_failed_publish_holds_the_wait_up_from_the_flush_to_the_end_of_the_retry() {
    explore(|| {
        shuttle::future::block_on(async {
            let mut node = RunningNode::new();
            let (out, _messages) = node.emitter("out", 1);
            let mut flushes = node.flushes_of(&out);
            node.ask(&out);
            let held = Held::of(2);
            let failed_publish = node.failed_publish("out");
            let status = node.runtime.emitter_status(&node.unit(&out));
            let publishing = {
                let held = held.clone();
                spawn(async move {
                    let flush = flushes.changed().await.assured(FLUSHES_OPEN);
                    failed_publish();
                    let finished = held.release(async move { assert!(flush.complete()) });
                    finished.await.assured(JOINED);
                    let recovered = held.release(async move { status.clear() });
                    recovered.await.assured(JOINED);
                    // A participant that ends counts as flushed, so it stays until the check ends.
                    flushes
                })
            };

            node.finish().await;
            held.assert_none_is_left();

            let mut flushes = publishing.await.assured(JOINED);
            assert!(
                flushes.pending_completion().assured(FLUSHES_OPEN).is_none(),
                "one wait asks each unit for one flush"
            );
        });
    });
}
