//! A batch another node's owner routed here, at this node's consumers while a swap replaces them.
//!
//! Layer: test harness.
//! - **Owns.** Tests that a routed batch never keeps the relay's routed gate from closing, waits
//!   while the gate is closed, and then reaches each consumer that reads the relay exactly once.
//! - **Depends on.** The production relay boundary and its gates, and the runtime's test fixtures.
//! - **Must not know.** What a swap replaces, placement policy or connector internals.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use nervix_models::ParseAsType;
use nervix_primitives::{
    task::JoinHandle,
    time::{Instant, timeout},
};
use nonzero_ext::nonzero;

use super::*;
use crate::{
    runtime_ack::{AckCompletion, AckOutcome, AckSet},
    runtime_schema::{RuntimeValue, test_runtime_row},
};

/// A relay whose consumers here each have room for one batch.
fn narrow_relay() -> Arc<RelayBoundaryServices> {
    Arc::new(RelayBoundaryServices::new(
        RelayBoundaryFanout::direct_with_capacity(nonzero!(1usize)),
        0,
        0,
        Vec::new(),
        None,
        RelayPartitioning::Whole,
        Arc::new(crate::runtime_ack::AckRootTracker::default()),
    ))
}

/// A batch of the one record `value`, whose source waits for its acknowledgement.
struct RoutedRecord {
    batch: RelayRecordBatch,
    /// The share of whoever receives the batch from its owner.
    received: AckSet,
    completion: AckCompletion,
}

fn routed_record(value: i64) -> RoutedRecord {
    let (received, completion) = AckSet::root();
    let batch = RelayRecordBatch::single(
        test_schema(&[("value", ParseAsType::I64)]),
        None,
        test_runtime_row([("value".to_string(), RuntimeValue::I64(value))]),
        received.clone(),
    )
    .assured("the record matches the relay's schema");
    RoutedRecord {
        batch,
        received,
        completion,
    }
}

/// A batch of the one record `value`, whose source waits for no acknowledgement.
fn unacknowledged_record(value: i64) -> RelayRecordBatch {
    RelayRecordBatch::single(
        test_schema(&[("value", ParseAsType::I64)]),
        None,
        test_runtime_row([("value".to_string(), RuntimeValue::I64(value))]),
        AckSet::empty(),
    )
    .assured("the record matches the relay's schema")
}

/// Hands `record` to the consumers of `relay` on this node on a task of its own, as its delivery
/// from another node does, and resolves the received share once they have it.
fn deliver(
    relay: &Arc<RelayBoundaryServices>,
    batch: RelayRecordBatch,
    received: AckSet,
) -> JoinHandle<bool> {
    let relay = relay.clone();
    nervix_primitives::task::spawn(async move {
        let handed_on = relay.inject_remote_message(Unit::SINGLE, &batch).await;
        if handed_on.is_ok() {
            received.ack_success();
        }
        handed_on.is_ok()
    })
}

/// Lets every task that can go on do so.
async fn let_others_run() {
    for _ in 0..16 {
        nervix_primitives::task::yield_now().await;
    }
}

/// Closes the routed gate of `relay` as a swap does before it stops a reader here, and answers once
/// nothing is on its way through the gate any more.
async fn begin_replacing_readers(relay: &RelayBoundaryServices) -> RelayDispatchGateLease {
    let mut hold = RelayDispatchGateLease::engage_producers(
        relay.fanout.routed_gate().clone(),
        Instant::now() + Duration::from_secs(5),
        "a swap replaces a reader",
    );
    assert!(
        hold.wait_quiescent().await,
        "no routed batch keeps the gate from closing"
    );
    hold
}

/// The value of the one record in the batch `consumer` has, acknowledged, or `None` where it has
/// none.
fn taken(consumer: &mut RelayRuntimeFanIn) -> Option<RuntimeValue> {
    match consumer.try_recv() {
        RelayTryRecv::Batch(batch) => {
            let value = batch
                .batch
                .value(0, "value")
                .assured("the fixture's schema has the field");
            batch.ack_success();
            value
        }
        RelayTryRecv::Empty | RelayTryRecv::Closed => None,
    }
}

async fn acknowledged(completion: AckCompletion) -> AckOutcome {
    timeout(Duration::from_secs(5), completion.wait())
        .await
        .assured("nothing holds a share of the record any more")
}

/// The batch reaches the relay before the swap closes its gate and finds the reader full, or it
/// arrives while the gate is closed. Either way the swap goes on, and the replacement gets the
/// batch once the swap has ended.
#[rstest::rstest]
#[case::waiting_for_room_as_the_gate_closes(true)]
#[case::arriving_at_the_closed_gate(false)]
#[nervix_primitives::test]
async fn a_routed_batch_that_meets_a_swap_reaches_the_replacement_of_its_reader(
    #[case] arrives_first: bool,
) {
    let relay = narrow_relay();
    let mut previous = relay.add_local_runtime_consumer(AckMode::Attached);
    let first = routed_record(1);
    let second = routed_record(2);
    assert!(
        deliver(&relay, first.batch, first.received)
            .await
            .assured("the delivery finishes")
    );

    let mut early = None;
    if arrives_first {
        early = Some(deliver(
            &relay,
            second.batch.clone(),
            second.received.clone(),
        ));
        let_others_run().await;
    }
    let hold = begin_replacing_readers(&relay).await;
    let delivery = match early {
        Some(delivery) => delivery,
        None => deliver(&relay, second.batch, second.received),
    };

    // The reader finishes what it took before the gate closed, and its replacement takes its place.
    assert_eq!(taken(&mut previous), Some(RuntimeValue::I64(1)));
    let_others_run().await;
    assert_eq!(
        taken(&mut previous),
        None,
        "a stopping reader gets nothing new"
    );
    drop(previous);
    relay.remove_local_runtime_consumer(AckMode::Attached);
    let mut replacement = relay.add_local_runtime_consumer(AckMode::Attached);
    let_others_run().await;
    assert!(!delivery.is_finished(), "the batch waits for the swap");
    drop(hold);

    assert!(delivery.await.assured("the delivery finishes"));
    assert_eq!(taken(&mut replacement), Some(RuntimeValue::I64(2)));
    assert_eq!(taken(&mut replacement), None);
    assert_eq!(acknowledged(first.completion).await, AckOutcome::Ack);
    assert_eq!(acknowledged(second.completion).await, AckOutcome::Ack);
}

/// The batch is with the attached reader already and waits for room at the detached one. The swap
/// replaces the detached reader, and the attached one, which stays, does not get the batch again.
#[nervix_primitives::test]
async fn a_routed_batch_reaches_a_reader_that_stays_once_when_a_swap_comes_in_between() {
    let relay = narrow_relay();
    let mut staying = relay.add_local_runtime_consumer(AckMode::Attached);
    let mut previous = relay.add_local_runtime_consumer(AckMode::Detached);
    let first = routed_record(1);
    let second = routed_record(2);
    assert!(
        deliver(&relay, first.batch, first.received)
            .await
            .assured("the delivery finishes")
    );
    assert_eq!(taken(&mut staying), Some(RuntimeValue::I64(1)));

    let delivery = deliver(&relay, second.batch, second.received);
    let_others_run().await;
    assert_eq!(taken(&mut staying), Some(RuntimeValue::I64(2)));
    let hold = begin_replacing_readers(&relay).await;
    assert_eq!(taken(&mut previous), Some(RuntimeValue::I64(1)));
    drop(previous);
    relay.remove_local_runtime_consumer(AckMode::Detached);
    let mut replacement = relay.add_local_runtime_consumer(AckMode::Detached);
    drop(hold);

    assert!(delivery.await.assured("the delivery finishes"));
    assert_eq!(taken(&mut replacement), Some(RuntimeValue::I64(2)));
    assert_eq!(taken(&mut replacement), None);
    assert_eq!(taken(&mut staying), None, "a reader gets a batch once");
    assert_eq!(acknowledged(second.completion).await, AckOutcome::Ack);
}

/// The one reader is detached and full. The swap that replaces it attaches the replacement, which
/// gets the batch even though the relay had no attached reader when the batch arrived.
#[nervix_primitives::test]
async fn a_routed_batch_reaches_a_reader_that_a_swap_attaches_while_the_batch_waits() {
    let relay = narrow_relay();
    let mut previous = relay.add_local_runtime_consumer(AckMode::Detached);
    assert!(
        deliver(&relay, unacknowledged_record(1), AckSet::empty())
            .await
            .assured("the delivery finishes")
    );
    let delivery = deliver(&relay, unacknowledged_record(2), AckSet::empty());
    let_others_run().await;

    let hold = begin_replacing_readers(&relay).await;
    assert_eq!(taken(&mut previous), Some(RuntimeValue::I64(1)));
    drop(previous);
    relay.remove_local_runtime_consumer(AckMode::Detached);
    let mut replacement = relay.add_local_runtime_consumer(AckMode::Attached);
    let_others_run().await;
    assert!(!delivery.is_finished(), "the batch waits for the swap");
    drop(hold);

    assert!(delivery.await.assured("the delivery finishes"));
    assert_eq!(taken(&mut replacement), Some(RuntimeValue::I64(2)));
    assert_eq!(taken(&mut replacement), None, "a reader gets a batch once");
}

/// Nobody here takes the batch's place any more, so its source has to deliver the record again
/// along the routes its owner has by then.
#[nervix_primitives::test]
async fn a_routed_batch_that_waited_for_a_swap_is_refused_where_no_reader_is_left() {
    let relay = narrow_relay();
    let previous = relay.add_local_runtime_consumer(AckMode::Attached);
    let hold = begin_replacing_readers(&relay).await;
    let record = routed_record(1);
    let delivery = deliver(&relay, record.batch, record.received);
    drop(previous);
    relay.remove_local_runtime_consumer(AckMode::Attached);
    let_others_run().await;
    assert!(!delivery.is_finished(), "the batch waits for the swap");
    drop(hold);

    assert!(!delivery.await.assured("the delivery finishes"));
    assert!(matches!(
        acknowledged(record.completion).await,
        AckOutcome::NoAck(_)
    ));
}

#[nervix_primitives::test]
async fn a_routed_batch_counts_as_done_where_a_drop_removed_the_relay_it_waited_at() {
    let relay = narrow_relay();
    let previous = relay.add_local_runtime_consumer(AckMode::Attached);
    let hold = begin_replacing_readers(&relay).await;
    let record = routed_record(1);
    let delivery = deliver(&relay, record.batch, record.received);
    let_others_run().await;
    assert!(!delivery.is_finished(), "the batch waits for the swap");
    relay.mark_dropped();
    drop(previous);
    drop(hold);

    assert!(delivery.await.assured("the delivery finishes"));
    assert_eq!(acknowledged(record.completion).await, AckOutcome::Ack);
}
