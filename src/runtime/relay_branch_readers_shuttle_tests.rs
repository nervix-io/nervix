//! Batches of a relay whose reader runs a task for each branch, explored under Shuttle.
//!
//! Layer: test harness.
//!
//! - **Owns.** The invariants that each batch is read once and in its sender's order, however the tasks
//!   of its branch and the reader itself come and go, and that a batch nobody reads is answered for once.
//! - **Depends on.** The production relay boundary, the branch table test partition and the model
//!   harness's Shuttle runner.
//! - **Must not know.** What a processor does with a batch, or how its unit decides that a branch needs a
//!   task.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "the test harness creates and ends independent production owners"
    )
)]

use std::ops::RangeInclusive;

use nervix_model_harness::shuttle::check_interleavings;
use nervix_primitives::task::{AbortOnDropHandle, JoinHandle, spawn};
use nonzero_ext::nonzero;

use super::{
    tests::{
        branch_readers_tests::{branch_reading, part_read, put, unit_reading},
        following_tests::{TenantRelays, bound, concrete, tenant},
    },
    *,
};
use crate::{
    runtime::{
        relay_branch_readers::RelayBranchFanIn,
        relay_readers::{KeptReaders, RelayTryRecv},
    },
    runtime_ack::{AckCompletion, AckOutcome},
};

const JOINS: &str = "Shuttle fails an execution when a model task panics";

/// Relays with two places for the branch acme, which its partition's table names in its first
/// lifetime.
fn relays_with_two_places() -> Arc<TenantRelays> {
    let relays = TenantRelays::following([("acme", 1)]);
    relays.orders.fanout.set_capacity(nonzero!(2usize));
    Arc::new(relays)
}

/// A producer that sends acme's batches `values` one after another, each once the one before it is in
/// the relay, and answers its own share of each. It returns what will tell each batch's source how the
/// batch ended.
fn producer(
    relays: &Arc<TenantRelays>,
    values: RangeInclusive<i64>,
) -> JoinHandle<Vec<AckCompletion>> {
    let relays = relays.clone();
    spawn(async move {
        let mut sources = Vec::new();
        for value in values {
            nervix_primitives::task::consume_budget().await;
            let (acks, source) = AckSet::root();
            let batch = valued_batch(tenant("acme"), value, acks);
            match relays.send(&batch).await {
                Ok(()) => batch.ack_success(),
                Err(_) => {
                    for ack in batch.acks.iter() {
                        ack.no_ack("the relay refused the producer's batch");
                    }
                }
            }
            sources.push(source);
        }
        sources
    })
}

/// Waits for the batch the branch reads next, and answers it as done. There is none any more once the
/// reader is gone.
async fn read_next(branch: &mut RelayBranchFanIn) -> Option<i64> {
    loop {
        nervix_primitives::task::consume_budget().await;
        std::future::poll_fn(|cx| branch.poll_unread(cx)).await?;
        match branch.try_recv_with_quiesce(None) {
            RelayTryRecv::Batch((batch, _)) => {
                batch.ack_success();
                return Some(value_of(&batch));
            }
            // A drop of the reader took the batch the branch found.
            RelayTryRecv::Empty => {}
            RelayTryRecv::Closed => return None,
        }
    }
}

/// The batches of a branch wait with the unit until a task of the branch attaches, and again once that
/// task let go, until the next one attaches. Whenever that happens relative to a sender's batches, the
/// tasks together read each batch once, in the order it was sent.
#[test]
fn shuttle_the_tasks_of_a_branch_read_each_batch_once_and_in_order() {
    check_interleavings(|| {
        shuttle::future::block_on(async {
            let relays = relays_with_two_places();
            let unit = unit_reading(&relays);
            let sending = producer(&relays, 1..=4);

            let mut read = Vec::new();
            let mut first = branch_reading(&unit, "acme", 1);
            read.extend(read_next(&mut first).await);
            drop(first);
            let mut second = branch_reading(&unit, "acme", 1);
            while read.len() < 4 {
                nervix_primitives::task::consume_budget().await;
                read.extend(read_next(&mut second).await);
            }

            assert_eq!(read, [1, 2, 3, 4]);
            for source in sending.await.assured(JOINS) {
                assert_eq!(source.wait().await, AckOutcome::Ack);
            }
            assert_eq!(relays.orders.fanout.outstanding_work_len(), 0);
        });
    });
}

/// A sender still bound to a lifetime that ended puts its last batch there, and the ones after it into
/// the key's next lifetime. Whenever the unit hands the late batch on to the task of that lifetime, the
/// task reads all of them in the order they were sent.
#[test]
fn shuttle_a_late_batch_of_an_earlier_lifetime_is_read_before_those_sent_after_it() {
    check_interleavings(|| {
        shuttle::future::block_on(async {
            let relays = relays_with_two_places();
            let unit = Arc::new(unit_reading(&relays));
            let late_sender = bound(&relays.orders, "acme", Some(1));
            relays.partition.replace(2, [(concrete("acme"), 2)]);
            let to_acme = bound(&relays.orders, "acme", Some(2));
            let mut acme = branch_reading(&unit, "acme", 2);

            // The unit hands on whatever begins to wait with it, as its loop does.
            let looking = AbortOnDropHandle::new(spawn({
                let part = part_read(&unit, "acme", 2);
                let unit = unit.clone();
                async move {
                    let mut seen = None;
                    while let Some(found) =
                        std::future::poll_fn(|cx| unit.poll_waiting(seen, cx)).await
                    {
                        nervix_primitives::task::consume_budget().await;
                        seen = Some(found.ticket);
                        assert!(unit.hand_on(&part), "a task reads the branch");
                    }
                }
            }));
            let sending = spawn(async move {
                let late = put(&late_sender, "acme", 1);
                drop(late_sender);
                let next = put(&to_acme, "acme", 2);
                let last = put(&to_acme, "acme", 3);
                [late, next, last]
            });

            for expected in 1..=3 {
                assert_eq!(read_next(&mut acme).await, Some(expected));
            }
            for source in sending.await.assured(JOINS) {
                assert_eq!(source.wait().await, AckOutcome::Ack);
            }
            drop(looking);
        });
    });
}

/// A change of the graph holds a reader while it replaces the reader's unit and its branch's task.
/// Whenever the former ones let go relative to a sender's batches, the next ones read what the former
/// left before anything that came later, and no batch is refused.
#[test]
fn shuttle_a_reader_that_a_change_replaces_loses_none_of_its_batches() {
    check_interleavings(|| {
        shuttle::future::block_on(async {
            let relays = relays_with_two_places();
            let former_unit = unit_reading(&relays);
            let mut former_task = branch_reading(&former_unit, "acme", 1);
            let sending = producer(&relays, 1..=4);
            let mut read = Vec::new();
            read.extend(read_next(&mut former_task).await);

            let mut kept = KeptReaders::default();
            relays.orders.fanout.keep_readers(&mut kept);
            let ending = spawn(async move {
                drop(former_unit);
                drop(former_task);
            });
            ending.await.assured(JOINS);
            let unit = unit_reading(&relays);
            let mut task = branch_reading(&unit, "acme", 1);
            drop(kept);
            while read.len() < 4 {
                nervix_primitives::task::consume_budget().await;
                read.extend(read_next(&mut task).await);
            }

            assert_eq!(read, [1, 2, 3, 4]);
            for source in sending.await.assured(JOINS) {
                assert_eq!(source.wait().await, AckOutcome::Ack);
            }
        });
    });
}

/// A reader is gone once its unit and its branch's task let go of it. Whenever that happens relative to
/// a sender's batches, the source of each batch hears once whether the batch was read, and the relay
/// holds none of them any more.
#[test]
fn shuttle_a_reader_that_is_gone_answers_for_each_batch_it_did_not_read() {
    check_interleavings(|| {
        shuttle::future::block_on(async {
            let relays = relays_with_two_places();
            let unit = unit_reading(&relays);
            let mut acme = branch_reading(&unit, "acme", 1);
            let sending = producer(&relays, 1..=3);
            let reading = spawn(async move {
                let read = read_next(&mut acme).await;
                drop(acme);
                read
            });
            drop(unit);

            assert_eq!(reading.await.assured(JOINS), Some(1));
            let mut sources = sending.await.assured(JOINS).into_iter();
            let of_the_read = sources.next().assured("the producer sent three batches");
            assert_eq!(of_the_read.wait().await, AckOutcome::Ack);
            for source in sources {
                assert!(
                    matches!(source.wait().await, AckOutcome::NoAck(_)),
                    "a batch nobody read goes back to its source"
                );
            }
            assert_eq!(relays.orders.fanout.outstanding_work_len(), 0);
        });
    });
}

/// A drop destroys a reader. Whenever that happens relative to a sender's batches, each batch is read
/// by its branch, given back to the drop, or released as it comes. So no batch is counted twice, each
/// source hears that its batch is done, and the relay holds none of them any more.
#[test]
fn shuttle_a_dropped_reader_gives_back_each_batch_its_branch_did_not_read() {
    check_interleavings(|| {
        shuttle::future::block_on(async {
            let relays = relays_with_two_places();
            let unit = unit_reading(&relays);
            let mut acme = branch_reading(&unit, "acme", 1);
            let sending = producer(&relays, 1..=3);
            let reading = spawn(async move {
                let mut read = Vec::new();
                while let Some(value) = read_next(&mut acme).await {
                    nervix_primitives::task::consume_budget().await;
                    read.push(value);
                }
                read
            });

            let mut given_back = Vec::new();
            for batch in unit.depart_releasing() {
                given_back.push(value_of(&batch));
                batch.ack_success();
            }
            let mut accounted = reading.await.assured(JOINS);
            assert!(
                accounted.is_sorted(),
                "the branch reads its batches in the order they were sent"
            );
            accounted.extend(given_back);
            accounted.sort_unstable();
            let batches = accounted.len();
            accounted.dedup();
            assert_eq!(accounted.len(), batches, "a batch is accounted for once");

            for source in sending.await.assured(JOINS) {
                assert_eq!(source.wait().await, AckOutcome::Ack);
            }
            assert_eq!(relays.orders.fanout.outstanding_work_len(), 0);
        });
    });
}
