//! Tests of one delivery from its first ask to its end.
//!
//! Layer: test harness.
//!
//! - **Owns.** Focused tests of a delivery that its receiver takes in parts, holds back, leaves
//!   undecided or never answers, of a batch its own node does not write at once, of deliveries that
//!   compete for relay memory, and of a delivery that is dropped in the middle of an ask.
//! - **Depends on.** Production transports between two nodes over loopback and the runtime's
//!   fixtures.
//! - **Must not know.** Relay graphs, placement or connector behavior.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "tests exact row admission ownership")
)]

use std::{
    pin::{Pin, pin},
    time::Duration,
};

use futures_util::FutureExt as _;
use nervix_execution::{ExecutionConfig, Executor, OperationLimits};
use nervix_interconnect::{
    ConnectionDirection, PeerReceiveSettings, RelayGrantRefusal, RelayPayload, TransportOptions,
};
use nervix_models::RemoteAckOutcome;
use nervix_primitives::{
    sync::Arc,
    task::spawn,
    time::{sleep, sleep_until, timeout},
};
use ubyte::ByteUnit;

use super::*;
use crate::{
    runtime::{
        relay_boundary::RelayOutboundSlot,
        remote_ack_owner::RemoteDispatchRegistry,
        test_fixtures::{
            delivering_nodes::{
                DeliveringNode, HANG_GUARD, LeavingBatch, ReceivingRun, small_relay_memory,
            },
            named,
        },
    },
    runtime_ack::{AckCompletion, AckOutcome},
};

/// The text of each row of a test batch.
const ROW_BYTES: usize = 64 * 1024;

/// More rows than a node with [`small_relay_memory`] has room for altogether, however little text
/// each of them has.
const ROWS_ABOVE_ALL_MEMORY: usize = 2_000;

/// How long a delivery that waits is watched to show that it waits.
const WATCHED: Duration = Duration::from_millis(200);

/// A run whose peers send it no more than `relay_batch` in one body.
fn taking_at_most(relay_batch: ByteUnit) -> TransportOptions {
    let peer_receive = PeerReceiveSettings::resolve(
        Some(relay_batch),
        None,
        None,
        None,
        &OperationLimits::default(),
    )
    .expect("a bound below the operation limit is valid");
    TransportOptions {
        peer_receive: Some(peer_receive),
        ..TransportOptions::default()
    }
}

/// Waits until `run` refused an ask because its application takes no more batches.
async fn until_refused(run: &ReceivingRun) {
    timeout(HANG_GUARD, async {
        loop {
            let refusals = run.transport.snapshot().counters.relay_grant_refusals
                [ConnectionDirection::Inbound.index()];
            if refusals[RelayGrantRefusal::QueueItem.index()] > 0 {
                return;
            }
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the receiver refuses the ask");
}

/// The error and the admitted rows of a delivery that did not reach its end.
fn undelivered(end: DeliveryEnd) -> (usize, Report<RemoteDispatchError>) {
    match end {
        DeliveryEnd::Admitted => panic!("the receiver admitted every row"),
        DeliveryEnd::Undelivered {
            admitted_rows,
            error,
            ..
        } => (admitted_rows, error),
    }
}

/// A batch of [`ROWS_ABOVE_ALL_MEMORY`] rows, whose sources wait for their answers, the node that
/// delivers it in parts, and the run that receives them.
struct AboveAllMemory {
    node: DeliveringNode,
    receiver: ClusterNodeName,
    run: ReceivingRun,
    slot: RelayOutboundSlot,
    batch: LeavingBatch,
    answers: Vec<AckCompletion>,
}

impl AboveAllMemory {
    async fn start() -> Self {
        let node = DeliveringNode::start_with(small_relay_memory()).await;
        let receiver = named("node-2");
        let run = node.run_of(&receiver, TransportOptions::default()).await;
        let (batch, answers) = LeavingBatch::acknowledged(ROWS_ABOVE_ALL_MEMORY, 1);
        Self {
            node,
            receiver,
            run,
            slot: RelayOutboundSlot::new(),
            batch,
            answers,
        }
    }
}

/// The next part that `delivery` takes to `run`, which admits it.
async fn next_part(
    delivery: &mut Pin<&mut impl Future<Output = DeliveryEnd>>,
    run: &mut ReceivingRun,
) -> RelayPayload {
    nervix_primitives::select! {
        biased;
        end = delivery.as_mut() => panic!("the delivery has rows left: {end:?}"),
        part = run.admit_next() => part,
    }
}

/// Watches `delivery` wait: it asks `run` for nothing, and it does not end either.
async fn assert_waits(
    delivery: &mut Pin<&mut impl Future<Output = DeliveryEnd>>,
    run: &mut ReceivingRun,
) {
    nervix_primitives::select! {
        biased;
        end = delivery.as_mut() => panic!("the delivery ended instead of waiting: {end:?}"),
        _ = run.take_next() => panic!("the delivery sent a part instead of waiting"),
        () = sleep(WATCHED) => {}
    }
}

/// A receiver asks for a batch above its receive bound in parts. An ask for a part waits for relay
/// memory of its own, so the ask for the whole batch gives everything back first: here the part
/// finds room only where the whole was. A delivery that kept it would wait for room only it could
/// free.
#[nervix_primitives::test]
async fn a_delivery_in_parts_gives_its_whole_ask_back_before_a_part_waits_for_memory() {
    let node = DeliveringNode::start().await;
    let receiver = named("node-2");
    // Seven rows of 64 KiB exceed the bound together, and three of them fit it.
    let mut run = node
        .run_of(&receiver, taking_at_most(ByteUnit::Kibibyte(256)))
        .await;
    let batch = LeavingBatch::unanswered(7, ROW_BYTES);
    // The column of seven such rows has allocated eight of them, and the ask starts from that. So
    // the whole ask fits into the room, but three rows do not fit beside it.
    let others = node.leave_relay_memory(8 * 64 * 1024 + 32 * 1024);
    let held = node.relay_memory();
    let slot = RelayOutboundSlot::new();

    let taking = async {
        let mut parts = Vec::new();
        for _ in 0..3 {
            parts.push(run.admit_next().await.metadata.len());
        }
        parts
    };
    let (end, parts) = timeout(HANG_GUARD, async {
        tokio::join!(node.deliver(&receiver, &slot, &batch), taking)
    })
    .await
    .expect("a part takes the room its whole batch gave back");
    assert!(matches!(end, DeliveryEnd::Admitted), "{end:?}");
    assert_eq!(parts, [3, 3, 1]);
    assert_eq!(node.relay_memory(), held);
    drop(others);
    run.stop().await;
}

/// A batch whose ask takes more relay memory than its node has altogether would wait for room that
/// never comes, so it goes in parts that fit. The records of the rows a part delivered keep their
/// memory until the receiver answers them.
#[nervix_primitives::test]
async fn a_delivery_above_the_whole_relay_memory_arrives_in_parts() {
    let AboveAllMemory {
        node,
        receiver,
        mut run,
        slot,
        batch,
        answers,
    } = AboveAllMemory::start().await;
    let taking = async {
        let mut parts = 0_usize;
        let mut rows = 0_usize;
        while rows < ROWS_ABOVE_ALL_MEMORY {
            nervix_primitives::task::consume_budget().await;
            let part = run.admit_next().await;
            node.complete_rows(&part.acks);
            rows += part.metadata.len();
            parts += 1;
        }
        parts
    };
    let (end, parts) = timeout(HANG_GUARD, async {
        tokio::join!(node.deliver(&receiver, &slot, &batch), taking)
    })
    .await
    .expect("every part finds room");
    assert!(matches!(end, DeliveryEnd::Admitted), "{end:?}");
    assert!(parts > 1, "the whole batch never fits");
    for answer in answers {
        assert_eq!(answer.wait().await, AckOutcome::Ack);
    }
    assert_eq!(node.relay_memory(), 0);
    run.stop().await;
}

/// Each part of a batch above the whole relay memory follows the last answer to the one before it.
/// Until then the delivery keeps the records of that part and nothing else. It has no place in the
/// line for relay memory either, where it would hold up the work behind it.
#[nervix_primitives::test]
async fn a_part_follows_the_last_answer_to_the_one_before_it() {
    let AboveAllMemory {
        node,
        receiver,
        mut run,
        slot,
        batch,
        answers,
    } = AboveAllMemory::start().await;
    let mut delivery = pin!(node.deliver(&receiver, &slot, &batch));
    let first = next_part(&mut delivery, &mut run).await;
    let rows = first.metadata.len();
    assert!(rows <= node.dispatcher.rows_in_a_part(&receiver));
    assert_waits(&mut delivery, &mut run).await;
    let records =
        RemoteDispatchRegistry::record_storage_bytes(&receiver, &batch.records.acks[..rows])
            .expect("one part numbers its rows")
            .expect("the source of every row waits for its answer");
    // A charge that waited in the line would hold everything else.
    assert_eq!(node.relay_memory(), records);

    let (last, others) = first
        .acks
        .split_last()
        .expect("a part of the batch has rows");
    node.complete_rows(others);
    assert_waits(&mut delivery, &mut run).await;

    node.complete_rows(std::slice::from_ref(last));
    let second = next_part(&mut delivery, &mut run).await;
    let mut answers = answers.into_iter();
    for answer in answers.by_ref().take(rows) {
        assert_eq!(answer.wait().await, AckOutcome::Ack);
    }
    // The second part begins with the row after the first one.
    node.complete_rows(&second.acks[..1]);
    let next = answers.next().expect("the batch has more than one part");
    assert_eq!(next.wait().await, AckOutcome::Ack);
    run.stop().await;
}

/// A channel that ends while its delivery waits for the answers to a part ends that wait. The rows
/// after the part stay with whoever has the batch, and those of the part keep their records.
#[nervix_primitives::test]
async fn the_end_of_its_channel_ends_the_wait_of_a_delivery_for_answers() {
    let AboveAllMemory {
        node,
        receiver,
        mut run,
        slot,
        batch,
        answers,
    } = AboveAllMemory::start().await;
    let mut delivery = pin!(node.deliver(&receiver, &slot, &batch));
    let first = next_part(&mut delivery, &mut run).await;
    assert_waits(&mut delivery, &mut run).await;

    slot.cancellation().cancel();
    let end = timeout(HANG_GUARD, delivery)
        .await
        .expect("the end of its channel ends the delivery");
    let (admitted, error) = undelivered(end);
    assert_eq!(admitted, first.metadata.len());
    assert!(
        matches!(
            error.current_context(),
            RemoteDispatchError::BranchEvicted { .. }
        ),
        "{error:?}"
    );
    node.complete_rows(&first.acks);
    let mut answers = answers.into_iter();
    for answer in answers.by_ref().take(admitted) {
        assert_eq!(answer.wait().await, AckOutcome::Ack);
    }
    for answer in answers {
        assert!(
            answer.wait().now_or_never().is_none(),
            "the delivery answers no row it leaves"
        );
    }
    assert_eq!(node.relay_memory(), 0);
    run.stop().await;
}

/// The bound of a delivery covers what it waits for on its way to the receiver. How long the
/// receiver's graph takes to answer a part is not among that, so the part that follows has a bound
/// of its own.
#[nervix_primitives::test]
async fn a_part_that_follows_late_answers_has_a_bound_of_its_own() {
    let AboveAllMemory {
        node,
        receiver,
        mut run,
        slot,
        batch,
        answers: _answers,
    } = AboveAllMemory::start().await;
    let _turn = slot
        .lock_for_delivery()
        .await
        .expect("the channel stays open");
    let bound = Instant::now()
        .checked_add(Duration::from_secs(3))
        .expect("a short bound fits the clock");
    let mut delivery = pin!(node.dispatcher.deliver(OutboundDelivery {
        node: &receiver,
        batch: batch.outbound(),
        channel: RelayDeliveryChannel::new(&slot, None),
        admitted: None,
        deadline: bound,
    }));
    let first = next_part(&mut delivery, &mut run).await;
    nervix_primitives::select! {
        biased;
        end = delivery.as_mut() => panic!("the bound ended the wait for answers: {end:?}"),
        () = sleep_until(bound) => {}
    }
    assert_waits(&mut delivery, &mut run).await;

    node.complete_rows(&first.acks);
    next_part(&mut delivery, &mut run).await;
    run.stop().await;
}

/// Several rows that need more relay memory than a node takes to decode a batch have no place in the
/// line for it. When there is no room for all of them at once they go in smaller parts. Their node
/// could keep the records of them all, so no part waits for the answers to another.
#[nervix_primitives::test]
async fn rows_that_find_no_room_at_once_go_in_parts_that_wait_for_no_answer() {
    const ROWS: usize = 1_000;
    let node = DeliveringNode::start_with(small_relay_memory()).await;
    let receiver = named("node-2");
    let mut run = node.run_of(&receiver, TransportOptions::default()).await;
    let (batch, answers) = LeavingBatch::acknowledged(ROWS, 1);
    let whole = {
        let outbound = batch.outbound();
        let ask = node
            .dispatcher
            .prepare_ask(
                &receiver,
                &outbound,
                &AskedRows::of(&outbound, 0, ROWS),
                RelayOutboundSlot::new().next_delivery(),
            )
            .await
            .expect("an idle node has room for the whole batch");
        let whole = node.relay_memory();
        ask.take_back();
        whole
    };
    let others = node.leave_relay_memory(
        whole
            .checked_sub(1)
            .expect("the ask for a batch takes some memory"),
    );
    let held = node.relay_memory();
    let slot = RelayOutboundSlot::new();

    let taking = async {
        let mut parts = Vec::new();
        let mut rows = 0_usize;
        while rows < ROWS {
            nervix_primitives::task::consume_budget().await;
            let part = run.admit_next().await;
            rows += part.metadata.len();
            parts.push(part);
        }
        parts
    };
    let (end, parts) = timeout(HANG_GUARD, async {
        tokio::join!(node.deliver(&receiver, &slot, &batch), taking)
    })
    .await
    .expect("no part waits for an answer");
    assert!(matches!(end, DeliveryEnd::Admitted), "{end:?}");
    assert!(parts.len() > 1, "the whole batch found no room");
    for part in &parts {
        node.complete_rows(&part.acks);
    }
    for answer in answers {
        assert_eq!(answer.wait().await, AckOutcome::Ack);
    }
    assert_eq!(node.relay_memory(), held);
    drop(others);
    run.stop().await;
}

/// A node that writes no more than 64 KiB for one relay operation.
fn writing_little() -> Executor {
    Executor::new(ExecutionConfig {
        limits: OperationLimits {
            relay_encoded_bytes: ByteUnit::Kibibyte(64),
            ..OperationLimits::default()
        },
        ..ExecutionConfig::default()
    })
    .expect("a smaller relay operation fits the default budgets")
}

/// A batch that is longer encoded than its own node writes for one relay operation goes in parts
/// the node writes, whatever its receiver would take at once.
#[nervix_primitives::test]
async fn a_batch_longer_than_its_node_writes_at_once_arrives_in_parts() {
    let node = DeliveringNode::start_under(writing_little(), TransportOptions::default()).await;
    let receiver = named("node-2");
    let mut run = node.run_of(&receiver, TransportOptions::default()).await;
    // Two rows of 24 KiB fit the limit together, and four of them do not.
    let batch = LeavingBatch::unanswered(4, 24 * 1024);
    let slot = RelayOutboundSlot::new();

    let taking = async { [run.admit_next().await, run.admit_next().await] };
    let (end, parts) = timeout(HANG_GUARD, async {
        tokio::join!(node.deliver(&receiver, &slot, &batch), taking)
    })
    .await
    .expect("the receiver takes both parts");
    assert!(matches!(end, DeliveryEnd::Admitted), "{end:?}");
    assert_eq!(
        parts.map(|part| (part.delivery.sequence, part.metadata.len())),
        [(0, 2), (1, 2)]
    );
    assert_eq!(node.relay_memory(), 0);
    run.stop().await;
}

/// A single row that is longer encoded than its node writes at once has no smaller part, so its
/// delivery fails. It asked the receiver for nothing, and the channel's next batch has its position.
#[nervix_primitives::test]
async fn a_row_longer_than_its_node_writes_at_once_fails_and_leaves_its_position() {
    let node = DeliveringNode::start_under(writing_little(), TransportOptions::default()).await;
    let receiver = named("node-2");
    let mut run = node.run_of(&receiver, TransportOptions::default()).await;
    let slot = RelayOutboundSlot::new();

    let end = node
        .deliver(&receiver, &slot, &LeavingBatch::unanswered(2, 96 * 1024))
        .await;
    let (admitted, error) = undelivered(end);
    assert_eq!(admitted, 0);
    assert!(
        matches!(
            error.current_context(),
            RemoteDispatchError::ExceedsEncodedLimit { target } if *target == receiver
        ),
        "{error:?}"
    );
    assert_eq!(node.relay_memory(), 0);

    let small = LeavingBatch::unanswered(1, 1024);
    let (end, next) = timeout(HANG_GUARD, async {
        tokio::join!(node.deliver(&receiver, &slot, &small), run.admit_next())
    })
    .await
    .expect("the receiver takes the next batch");
    assert!(matches!(end, DeliveryEnd::Admitted), "{end:?}");
    assert_eq!(
        next.delivery.sequence, 0,
        "the refused row used no position"
    );
    run.stop().await;
}

/// Each row's share goes with the part that carries the row, and the receiver's answer to a row
/// resolves that row alone.
#[nervix_primitives::test]
async fn the_rows_of_every_part_wait_for_their_own_answers() {
    let node = DeliveringNode::start().await;
    let receiver = named("node-2");
    let mut run = node
        .run_of(&receiver, taking_at_most(ByteUnit::Kibibyte(192)))
        .await;
    let (batch, answers) = LeavingBatch::acknowledged(4, ROW_BYTES);
    let slot = RelayOutboundSlot::new();
    let taking = async { [run.admit_next().await, run.admit_next().await] };
    let (end, parts) = timeout(HANG_GUARD, async {
        tokio::join!(node.deliver(&receiver, &slot, &batch), taking)
    })
    .await
    .expect("the receiver takes both parts");
    assert!(matches!(end, DeliveryEnd::Admitted), "{end:?}");

    let registrations = parts
        .iter()
        .flat_map(|part: &RelayPayload| part.acks.iter().flatten())
        .collect::<Vec<_>>();
    assert_eq!(registrations.len(), 4, "every row waits for an answer");
    let mut answers = answers.into_iter().map(|answer| answer.wait().boxed());
    for (row, registration) in registrations.into_iter().enumerate() {
        let mut answer = answers.next().expect("every row has a source");
        assert!(
            answer.as_mut().now_or_never().is_none(),
            "row {row} waits for its own answer"
        );
        node.runtime
            .handle_remote_ack_resolution(registration.resolution(RemoteAckOutcome::Ack));
        assert_eq!(answer.await, AckOutcome::Ack);
    }
    assert_eq!(node.relay_memory(), 0);
    run.stop().await;
}

/// A delivery that ends after its receiver admitted some of its rows leaves the others to whoever
/// has the batch, neither answered nor recorded here.
#[nervix_primitives::test]
async fn a_delivery_that_ends_between_its_parts_leaves_the_rows_nobody_admitted() {
    let node = DeliveringNode::start().await;
    let receiver = named("node-2");
    let mut run = node
        .run_of(&receiver, taking_at_most(ByteUnit::Kibibyte(192)))
        .await;
    let (batch, answers) = LeavingBatch::acknowledged(4, ROW_BYTES);
    let slot = RelayOutboundSlot::new();
    let taking = async {
        let first = run.admit_next().await;
        // The channel ends while the receiver has the second part and has not decided it.
        let _second = run.take_next().await;
        slot.cancellation().cancel();
        first
    };
    let (end, first) = timeout(HANG_GUARD, async {
        tokio::join!(node.deliver(&receiver, &slot, &batch), taking)
    })
    .await
    .expect("the end of its channel ends the delivery");
    let (admitted, error) = undelivered(end);
    assert_eq!(admitted, 2, "{error:?}");

    let mut answers = answers.into_iter().map(|answer| answer.wait().boxed());
    for registration in first.acks.iter().flatten() {
        assert!(node.dispatcher.registry.holds_ack(registration.ack_id));
        node.runtime
            .handle_remote_ack_resolution(registration.resolution(RemoteAckOutcome::Ack));
        let answer = answers.next().expect("every row has a source");
        assert_eq!(answer.await, AckOutcome::Ack);
    }
    for mut answer in answers {
        assert!(
            answer.as_mut().now_or_never().is_none(),
            "the delivery answers no row it leaves"
        );
    }
    assert_eq!(node.relay_memory(), 0, "nothing of the rows is recorded");
    run.stop().await;
}

/// A receiver without room holds the delivery back. Until the delivery asks again it keeps its rows
/// and its turn on the channel, and neither relay memory nor a place that another delivery could use.
#[nervix_primitives::test]
async fn a_delivery_that_is_held_back_keeps_only_its_rows() {
    let node = Arc::new(DeliveringNode::start().await);
    let receiver = named::<ClusterNodeName>("node-2");
    let mut run = node.run_of(&receiver, TransportOptions::default()).await;
    // A node that stops ends its application before its transport, which takes no batch from then
    // on and says so.
    run.received.close();
    let (batch, answers) = LeavingBatch::acknowledged(2, ROW_BYTES);
    let slot = Arc::new(RelayOutboundSlot::new());
    let delivery = spawn({
        let (node, receiver, slot) = (node.clone(), receiver.clone(), slot.clone());
        async move { node.deliver(&receiver, &slot, &batch).await }
    });
    until_refused(&run).await;
    timeout(HANG_GUARD, async {
        loop {
            nervix_primitives::task::consume_budget().await;
            let positions = node.dispatcher.registry.positions_in_use();
            if node.relay_memory() == 0 && positions.records == 0 && positions.admissions == 0 {
                return;
            }
            sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("a delivery that is held back gave everything back");
    assert!(!delivery.is_finished());

    slot.cancellation().cancel();
    let (admitted, error) = undelivered(
        timeout(HANG_GUARD, delivery)
            .await
            .expect("the end of its channel ends the delivery")
            .expect("the delivery joins"),
    );
    assert_eq!(admitted, 0);
    assert!(
        matches!(
            error.current_context(),
            RemoteDispatchError::BranchEvicted { .. }
        ),
        "{error:?}"
    );
    for answer in answers {
        assert_eq!(
            answer.wait().await,
            AckOutcome::NoAck("ack completion sender dropped".to_string()),
            "only the drop of the batch ended the wait"
        );
    }
    run.stop().await;
}

/// More deliveries than relay memory has room for take it one after the other. None of them holds
/// some of it while it waits for more, so there is always one that can go on.
#[nervix_primitives::test]
async fn deliveries_that_exceed_the_relay_memory_together_all_arrive() {
    const DELIVERIES: usize = 24;
    let node = Arc::new(DeliveringNode::start().await);
    let receiver = named::<ClusterNodeName>("node-2");
    let mut run = node.run_of(&receiver, TransportOptions::default()).await;
    // Room for the asks of two or three batches of two rows.
    let others = node.leave_relay_memory(6 * 64 * 1024);
    let held = node.relay_memory();
    let mut deliveries = Vec::new();
    let mut answers = Vec::new();
    for _ in 0..DELIVERIES {
        let (batch, waiting) = LeavingBatch::acknowledged(2, ROW_BYTES);
        answers.extend(waiting);
        let (node, receiver) = (node.clone(), receiver.clone());
        deliveries.push(spawn(async move {
            let slot = RelayOutboundSlot::new();
            node.deliver(&receiver, &slot, &batch).await
        }));
    }
    timeout(HANG_GUARD, async {
        for _ in 0..DELIVERIES {
            let payload = run.admit_next().await;
            for registration in payload.acks.iter().flatten() {
                node.runtime
                    .handle_remote_ack_resolution(registration.resolution(RemoteAckOutcome::Ack));
            }
        }
        for delivery in deliveries {
            let end = delivery.await.expect("the delivery joins");
            assert!(matches!(end, DeliveryEnd::Admitted), "{end:?}");
        }
    })
    .await
    .expect("every delivery finds its turn at the relay memory");
    for answer in answers {
        assert_eq!(answer.wait().await, AckOutcome::Ack);
    }
    assert_eq!(node.relay_memory(), held);
    drop(others);
    run.stop().await;
}

/// While the receiver has a batch and has not decided it, the sender keeps nothing of the encoded
/// batch, however long that takes.
#[nervix_primitives::test]
async fn a_batch_its_receiver_has_not_decided_is_not_kept_encoded() {
    let node = DeliveringNode::start().await;
    let receiver = named("node-2");
    let mut run = node.run_of(&receiver, TransportOptions::default()).await;
    let batch = LeavingBatch::unanswered(2, ROW_BYTES);
    let slot = RelayOutboundSlot::new();
    let deciding = async {
        let taken = run.take_next().await;
        node.until_relay_memory_is(0, "the receiver has the batch")
            .await;
        run.admit(taken).await
    };
    let (end, _payload) = timeout(HANG_GUARD, async {
        tokio::join!(node.deliver(&receiver, &slot, &batch), deciding)
    })
    .await
    .expect("the receiver's decision ends the delivery");
    assert!(matches!(end, DeliveryEnd::Admitted), "{end:?}");
    run.stop().await;
}

/// The bound of a delivery covers what its ask waits for on this node too. It ends the delivery with
/// the same reason wherever it was, and the rows stay with whoever has the batch.
#[nervix_primitives::test]
async fn a_delivery_that_finds_no_memory_ends_at_its_bound() {
    let node = DeliveringNode::start().await;
    let receiver = named("node-2");
    let run = node.run_of(&receiver, TransportOptions::default()).await;
    let _others = node.leave_relay_memory(1024);
    let held = node.relay_memory();
    let (batch, answers) = LeavingBatch::acknowledged(1, ROW_BYTES);
    let slot = RelayOutboundSlot::new();
    let _turn = slot
        .lock_for_delivery()
        .await
        .expect("the channel stays open");
    let bound = Duration::from_millis(50);
    let end = timeout(
        HANG_GUARD,
        node.dispatcher.deliver(OutboundDelivery {
            node: &receiver,
            batch: batch.outbound(),
            channel: RelayDeliveryChannel::new(&slot, None),
            admitted: None,
            deadline: Instant::now()
                .checked_add(bound)
                .expect("a short bound fits the clock"),
        }),
    )
    .await
    .expect("the bound ends the delivery");
    let (admitted, error) = undelivered(end);
    assert_eq!(admitted, 0);
    assert!(
        matches!(
            error.current_context(),
            RemoteDispatchError::AdmissionTotalTimeout { target, .. } if *target == receiver
        ),
        "{error:?}"
    );
    assert_eq!(node.relay_memory(), held);
    for answer in answers {
        assert!(
            answer.wait().now_or_never().is_none(),
            "the delivery answers no row it leaves"
        );
    }
    assert_eq!(
        slot.next_delivery().sequence,
        0,
        "no ask used the channel's position"
    );
    run.stop().await;
}

/// A session's delivery is dropped as soon as nobody reads it any more, possibly in the middle of an
/// ask. The channel's next batch then starts a fresh channel, because nobody waited to learn whether
/// the receiver took the ask's position.
#[nervix_primitives::test]
async fn a_delivery_dropped_in_the_middle_of_an_ask_reopens_its_channel() {
    let node = DeliveringNode::start().await;
    let receiver = named("node-2");
    let mut run = node.run_of(&receiver, TransportOptions::default()).await;
    let batch = LeavingBatch::unanswered(1, 1);
    let slot = RelayOutboundSlot::new();
    let dropped = {
        let mut delivery = pin!(node.deliver(&receiver, &slot, &batch));
        let taken = nervix_primitives::select! {
            end = &mut delivery => panic!("nobody decided the batch: {end:?}"),
            taken = run.take_next() => taken,
        };
        taken.payload.delivery
    };
    let next = slot.next_delivery();
    assert_ne!(next.channel_incarnation, dropped.channel_incarnation);
    assert_eq!(next.sequence, 0);
    run.stop().await;
}
