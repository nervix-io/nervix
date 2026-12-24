//! Tests of what an ask takes, in which order it takes it, and that it goes back whole.
//!
//! Layer: test harness.
//!
//! - **Owns.** Focused tests of the one charge of relay memory behind an ask, of what an ask that
//!   waits holds and does not hold, of the encoded batch that overlapping asks share, and of what an
//!   ask gives back when it ends undecided.
//! - **Depends on.** A delivering node over loopback transports and the runtime's fixtures.
//! - **Must not know.** When a delivery asks again, which its own tests cover.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::pin::pin;

use futures_util::{FutureExt as _, poll};
use nervix_execution::Executor;
use nervix_interconnect::TransportOptions;
use nervix_models::ParseAsType;
use nervix_primitives::time::timeout;

use super::*;
use crate::{
    runtime::{
        relay_boundary::RelayOutboundSlot,
        remote_ack_owner::PositionsInUse,
        test_fixtures::{
            delivering_nodes::{
                DeliveringNode, HANG_GUARD, LeavingBatch, ReceivingRun, small_relay_memory,
            },
            named,
        },
    },
    runtime_schema::{RuntimeValue, granted_relay_body},
};

/// The text of each row of a test batch. Two of them take more than any request or record.
const ROW_BYTES: usize = 64 * 1024;

/// A delivering node, and a receiver that it can reach.
async fn delivering() -> (DeliveringNode, ClusterNodeName, ReceivingRun) {
    delivering_with(Executor::default()).await
}

/// A delivering node over `executor`, and a receiver that it can reach.
async fn delivering_with(executor: Executor) -> (DeliveringNode, ClusterNodeName, ReceivingRun) {
    let node = DeliveringNode::start_with(executor).await;
    let receiver = named("node-2");
    let run = node.run_of(&receiver, TransportOptions::default()).await;
    (node, receiver, run)
}

/// Prepares the ask for the rows of `batch` from `first` on, as the first of a channel.
async fn prepare(
    node: &DeliveringNode,
    receiver: &ClusterNodeName,
    batch: &LeavingBatch,
    rows: std::ops::Range<usize>,
) -> error_stack::Result<PreparedAsk, RemoteDispatchError> {
    let outbound = batch.outbound();
    let asked = AskedRows::of(&outbound, rows.start, rows.len());
    let position = RelayOutboundSlot::new().next_delivery();
    node.dispatcher
        .prepare_ask(receiver, &outbound, &asked, position)
        .await
}

fn grants(executor: &Executor) -> u64 {
    executor.memory(MemoryClass::Relay).granted
}

fn positions(node: &DeliveringNode) -> PositionsInUse {
    node.dispatcher.registry.positions_in_use()
}

const NO_POSITIONS: PositionsInUse = PositionsInUse {
    records: 0,
    admissions: 0,
};

/// Everything an ask needs comes from one charge, so no part of it can wait for memory while it
/// holds another. That holds for a whole batch and for a part of one, whose rows share the columns
/// of the whole.
#[nervix_primitives::test]
async fn an_ask_takes_its_relay_memory_in_one_charge() {
    let (node, receiver, _run) = delivering().await;
    let (batch, _answers) = LeavingBatch::acknowledged(4, ROW_BYTES);
    let executor = node.dispatcher.executor();
    for rows in [0..4, 0..2, 2..4, 3..4] {
        let before = grants(executor);
        let ask = prepare(&node, &receiver, &batch, rows.clone())
            .await
            .expect("an idle node prepares an ask");
        assert_eq!(
            grants(executor).checked_sub(before),
            Some(1),
            "rows {rows:?} took one charge"
        );
        let body_bytes: u64 = ask.body_bytes().arch_into();
        assert!(node.relay_memory() > body_bytes);
        ask.take_back();
        assert_eq!(node.relay_memory(), 0, "the ask for {rows:?} went back");
        assert_eq!(positions(&node), NO_POSITIONS);
    }
}

/// An ask that finds no room waits with its places and its turn, which nobody needs to free memory,
/// and without any memory that others could be waiting for.
#[nervix_primitives::test]
async fn an_ask_that_waits_for_relay_memory_holds_none() {
    let (node, receiver, _run) = delivering().await;
    let (batch, _answers) = LeavingBatch::acknowledged(2, ROW_BYTES);
    let others = node.leave_relay_memory(1024);
    let charged = grants(node.dispatcher.executor());

    let mut preparing = pin!(prepare(&node, &receiver, &batch, 0..2));
    nervix_primitives::task::yield_now().await;
    assert!(poll!(preparing.as_mut()).is_pending());
    assert_eq!(
        positions(&node),
        PositionsInUse {
            records: 1,
            admissions: 1,
        }
    );
    assert_eq!(
        grants(node.dispatcher.executor()),
        charged,
        "the ask holds no charge of relay memory"
    );

    drop(others);
    let ask = timeout(HANG_GUARD, preparing)
        .await
        .expect("the ask goes on once there is room")
        .expect("the ask finds room");
    ask.take_back();
}

/// A delivery that is dropped while its ask waits for memory leaves nothing behind, and its rows
/// still wait for an answer from whoever has them.
#[nervix_primitives::test]
async fn an_ask_given_up_while_it_waits_for_relay_memory_leaves_nothing() {
    let (node, receiver, _run) = delivering().await;
    let (batch, answers) = LeavingBatch::acknowledged(2, ROW_BYTES);
    let _others = node.leave_relay_memory(1024);
    let held = node.relay_memory();
    {
        let mut preparing = pin!(prepare(&node, &receiver, &batch, 0..2));
        nervix_primitives::task::yield_now().await;
        assert!(poll!(preparing.as_mut()).is_pending());
    }
    assert_eq!(positions(&node), NO_POSITIONS);
    assert_eq!(node.relay_memory(), held);
    for answer in answers {
        assert!(
            answer.wait().now_or_never().is_none(),
            "the row was neither admitted nor refused"
        );
    }
}

/// Rows nobody waits for take no place among the records and leave none.
#[nervix_primitives::test]
async fn an_ask_for_rows_nobody_waits_for_keeps_no_records() {
    let (node, receiver, _run) = delivering().await;
    let batch = LeavingBatch::unanswered(2, ROW_BYTES);
    let ask = prepare(&node, &receiver, &batch, 0..2)
        .await
        .expect("an idle node prepares an ask");
    assert_eq!(
        positions(&node),
        PositionsInUse {
            records: 0,
            admissions: 1,
        }
    );
    let undecided = ask.taken();
    assert!(undecided.records.is_none());
    assert_eq!(
        node.relay_memory(),
        0,
        "the receiver has everything that took memory here"
    );
    drop(undecided);
    assert_eq!(positions(&node), NO_POSITIONS);
}

/// Once the receiver has the rows, only their records stay here, whose answers can take long.
#[nervix_primitives::test]
async fn an_undecided_ask_keeps_only_its_records() {
    let (node, receiver, _run) = delivering().await;
    let (batch, _answers) = LeavingBatch::acknowledged(2, ROW_BYTES);
    let undecided = prepare(&node, &receiver, &batch, 0..2)
        .await
        .expect("an idle node prepares an ask")
        .taken();
    let records = RemoteDispatchRegistry::record_storage_bytes(&receiver, &batch.records.acks)
        .expect("two rows are few enough for one delivery")
        .expect("both rows wait for an answer");
    assert_eq!(node.relay_memory(), records);
    undecided.take_back();
    assert_eq!(node.relay_memory(), 0);
}

/// An ask that ends before its receiver decided it, because its delivery was dropped in the middle
/// of it, answers its rows as not processed. Nobody else would.
#[nervix_primitives::test]
async fn an_ask_dropped_undecided_answers_its_rows_as_not_processed() {
    let (node, receiver, _run) = delivering().await;
    let (batch, answers) = LeavingBatch::acknowledged(2, 1);
    let ask = prepare(&node, &receiver, &batch, 0..2)
        .await
        .expect("an idle node prepares an ask");
    drop(ask);
    for answer in answers {
        assert_eq!(
            answer.wait().await,
            AckOutcome::NoAck("remote delivery ended before admission".to_string())
        );
    }
    assert_eq!(positions(&node), NO_POSITIONS);
    assert_eq!(node.relay_memory(), 0);
}

/// A batch that goes on to its relay's owner keeps its own shares with its producer here. Its
/// source hears of a row only once both have answered: the producer, and the owner's graph.
#[nervix_primitives::test]
async fn a_forwarded_row_waits_for_its_producer_and_for_its_receiver() {
    const RECEIVER_RUN: u64 = 7;
    let (node, receiver, _run) = delivering().await;
    let (batch, mut answers) = LeavingBatch::acknowledged(1, 1);
    let own = &batch.records.acks[0];
    let forwarded = OutboundBatch {
        shares: OutboundShares::Forwarded(&batch.records.acks),
        ..batch.outbound()
    };
    let asked = AskedRows::of(&forwarded, 0, 1);
    let channel = RelayOutboundSlot::new();
    let mut answer = pin!(answers.pop().expect("the row has a source").wait());

    // A receiver that takes nothing leaves the row as it was: with its producer alone.
    node.dispatcher
        .prepare_ask(&receiver, &forwarded, &asked, channel.next_delivery())
        .await
        .expect("an idle node prepares an ask")
        .take_back();
    assert!(poll!(answer.as_mut()).is_pending());

    let records = node
        .dispatcher
        .prepare_ask(&receiver, &forwarded, &asked, channel.next_delivery())
        .await
        .expect("an idle node prepares an ask")
        .taken()
        .records
        .expect("the row waits for an answer");
    let row = records.rows.start;
    records.admitted(RECEIVER_RUN);
    own.ack_success();
    assert!(
        poll!(answer.as_mut()).is_pending(),
        "the producer's answer alone does not tell what became of the row"
    );
    assert!(node.dispatcher.registry.resolve_ack(row, AckOutcome::Ack));
    assert_eq!(answer.await, AckOutcome::Ack);
}

/// A receiver that takes nothing ties up its own turns, and an ask for it that has none holds
/// neither memory nor a place for a decision. An ask for another receiver goes past it.
#[nervix_primitives::test]
async fn an_ask_without_a_turn_holds_up_no_other_receiver() {
    let (node, stalled, _run) = delivering().await;
    let other = named("node-3");
    let _other_run = node.run_of(&other, TransportOptions::default()).await;
    let mut turns = Vec::new();
    loop {
        nervix_primitives::task::consume_budget().await;
        nervix_primitives::task::yield_now().await;
        match node
            .dispatcher
            .interconnect
            .relay_turn(&stalled)
            .now_or_never()
        {
            Some(turn) => turns.push(turn.expect("the transport is running")),
            None => break,
        }
    }
    assert!(!turns.is_empty());

    let waiting = LeavingBatch::unanswered(2, ROW_BYTES);
    let mut waiting = pin!(prepare(&node, &stalled, &waiting, 0..2));
    nervix_primitives::task::yield_now().await;
    assert!(poll!(waiting.as_mut()).is_pending());
    assert_eq!(positions(&node), NO_POSITIONS);
    assert_eq!(node.relay_memory(), 0);

    let passing = LeavingBatch::unanswered(2, ROW_BYTES);
    let passing = timeout(HANG_GUARD, prepare(&node, &other, &passing, 0..2))
        .await
        .expect("another receiver's ask does not wait for a turn towards this one")
        .expect("an idle node prepares an ask");
    passing.take_back();

    drop(turns.pop());
    let ask = timeout(HANG_GUARD, waiting)
        .await
        .expect("the ask goes on with the turn that came back")
        .expect("an idle node prepares an ask");
    ask.take_back();
}

/// Rows that take more relay memory than the node has altogether could wait for ever, so the
/// preparation says so and the delivery can ask for fewer.
#[nervix_primitives::test]
async fn rows_above_the_whole_relay_memory_are_told_apart() {
    let (node, receiver, _run) = delivering_with(small_relay_memory()).await;
    let (batch, _answers) = LeavingBatch::acknowledged(2_000, 1);
    let error = prepare(&node, &receiver, &batch, 0..2_000)
        .await
        .err()
        .expect("what describes and records this many rows does not fit the relay memory");
    assert_eq!(
        *error.current_context(),
        RemoteDispatchError::ExceedsRelayMemory {
            target: receiver.clone(),
        }
    );
    assert_eq!(positions(&node), NO_POSITIONS);
    assert_eq!(node.relay_memory(), 0);
    prepare(&node, &receiver, &batch, 0..100)
        .await
        .expect("some of the rows fit")
        .take_back();
}

/// The asks that carry a batch to several nodes at the same time carry one allocation, and it
/// decodes back to exactly the fields and nulls the batch had. Once they are over, nothing keeps the
/// encoded batch, and an ask that comes later encodes it again.
#[nervix_primitives::test]
async fn asks_of_one_batch_that_overlap_carry_one_encoded_body() {
    let (node, receiver, _run) = delivering().await;
    let other = named("node-3");
    let _other_run = node.run_of(&other, TransportOptions::default()).await;
    let schema = test_optional_schema(&[
        OptionalTestField {
            name: "user_id",
            ty: ParseAsType::U32,
            optional: false,
        },
        OptionalTestField {
            name: "note",
            ty: ParseAsType::String,
            optional: true,
        },
    ]);
    // The optional field is left out, so it is a typed null that the body has to preserve.
    let row = schema
        .batch_from_test_rows([[("user_id".to_string(), RuntimeValue::U32(7))]])
        .expect("the row fits its schema");
    let records = RelayRecordBatch::from_runtime_batch(
        schema.clone(),
        None,
        row,
        RecordMetadataColumns::from_nanos(vec![0], vec![0]),
        vec![AckSet::empty()],
    )
    .expect("the row has its share and its watermarks");
    let batch = LeavingBatch::new(records);

    let first = prepare(&node, &receiver, &batch, 0..1)
        .await
        .expect("an idle node prepares an ask");
    let beside = prepare(&node, &other, &batch, 0..1)
        .await
        .expect("an idle node prepares an ask");
    assert!(
        StdArc::ptr_eq(&first.body, &beside.body),
        "the second ask carries what the first one encoded"
    );

    let executor = node.dispatcher.executor();
    let decoded = schema
        .decode_arrow_body(
            executor,
            &mut granted_relay_body(executor, first.body.to_vec()),
            executor.limits().relay_decoded_bytes.as_u64(),
        )
        .await
        .expect("the body decodes");
    assert_eq!(decoded.batch(), batch.records.batch.batch());
    assert!(
        decoded.batch().column(1).is_null(0),
        "the optional field stays a typed null"
    );
    drop(decoded);

    first.take_back();
    assert!(node.relay_memory() > 0, "the second ask still has the body");
    beside.take_back();
    assert_eq!(node.relay_memory(), 0, "nothing keeps the encoded batch");
    prepare(&node, &receiver, &batch, 0..1)
        .await
        .expect("a later ask encodes the batch again")
        .take_back();
}
