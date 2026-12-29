//! The one charge of relay memory each delivery to another node takes, over its production owner.
//!
//! Layer: test harness.
//! - **Owns.** Fixture deliveries, their charges and the waits that compete for relay memory.
//! - **Depends on.** The remote dispatcher, a loopback cluster and a two-node transport.
//! - **Must not know.** Branches, routes or connectors.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{net::SocketAddr, ops::Range, time::Duration};

use nervix_execution::{
    AdmissionError, DataKind, DataLimits, ExecutionConfig, Executor, OperationLimits,
};
use nervix_interconnect::{
    ConnectionDirection, RelayDelivery, RelayGrantRefusal, RelayMessagePosition, RelayPayloadRoute,
    TransportOptions,
};
use nervix_models::{
    HeldMemoryHolder, NodeEndpoint, ParseAsType, RemoteAckRegistration, RemoteAckTiming, Unit,
};
use nervix_primitives::{
    sync::StdArc,
    time::{Instant, timeout},
};
use ubyte::ByteUnit;

use super::*;
use crate::{
    application::test_fixtures::{TestCertificateAuthority, test_teardown_ceiling},
    runtime::{
        Runtime,
        record_metadata::RecordMetadataColumns,
        relay_boundary::RelayOutboundSlot,
        test_fixtures::{
            attach_loopback_cluster, attach_loopback_cluster_over, named, test_schema,
        },
    },
    runtime_ack::{AckOutcome, AckSet},
    runtime_schema::{RuntimeRecordBatch, RuntimeValue},
};

/// Scheduler-independent hang guard for event-driven observations.
pub(in crate::runtime) const HANG_GUARD: Duration = Duration::from_secs(30);

/// How long a delivery that waits for its charge is watched to show that it waits.
const WAITING: Duration = Duration::from_millis(200);

/// The payload a fixture delivery carries, whose first message is at the position of its first row.
pub(in crate::runtime) fn fixture_payload(
    timing: RemoteAckTiming,
) -> impl Fn(
    Range<usize>,
    EncodedRelayBody,
    Vec<Option<RemoteAckRegistration>>,
    RelayDelivery,
) -> RelayPayload
+ Send
+ Sync {
    move |rows, encoded, acks, delivery| {
        let first_row = u64::try_from(rows.start).expect("a fixture's rows fit u64");
        let nanos = vec![0; rows.len()];
        RelayPayload {
            ack_timing: timing,
            decoded_bytes: encoded.decoded_bytes,
            delivery,
            route: RelayPayloadRoute::Routed(Box::new(nervix_interconnect::RoutedRelayBatch {
                first: RelayMessagePosition::new([1; 16], first_row),
                readers: Vec::new(),
                sessions: nervix_interconnect::RoutedSessions::Served,
            })),
            domain: named("default"),
            relay: named("orders"),
            unit: Unit::SINGLE,
            branch: None,
            key: nervix_models::RemoteBranchKey::Unparametrized,
            batch_ipc: encoded.batch_ipc,
            metadata: RecordMetadataColumns::from_nanos(nanos.clone(), nanos).to_remote(),
            acks,
            admission: None,
        }
    }
}

/// The course of a fixture delivery to `node` on `slot`, bounded by the delivery bound
/// `dispatcher` gives.
pub(in crate::runtime) fn course<'a>(
    dispatcher: &'a RemoteDispatcher,
    node: &'a ClusterNodeName,
    slot: &'a RelayOutboundSlot,
) -> DeliveryCourse<'a> {
    let timing = RemoteAckTiming::default();
    DeliveryCourse {
        node,
        channel: RelayDeliveryChannel::new(slot, None, dispatcher.executor()),
        deadline: dispatcher.delivery_deadline(timing),
        timing,
        parts_memory: None,
    }
}

/// Prepares a delivery of `outbound`'s rows along `course`, reporting the acknowledgements of
/// `acks` when given, as the dispatcher's delivery owners do.
pub(in crate::runtime) async fn preparation(
    dispatcher: &RemoteDispatcher,
    course: DeliveryCourse<'_>,
    outbound: &mut OutboundRelayBody<'_>,
    acks: Option<Vec<AckSet>>,
) -> DeliveryPreparation {
    let payload_of = fixture_payload(course.timing);
    dispatcher
        .prepare_delivery(course, outbound, acks, &payload_of)
        .await
}

/// Prepares a delivery that the fixture expects to be prepared.
pub(in crate::runtime) async fn prepare(
    dispatcher: &RemoteDispatcher,
    course: DeliveryCourse<'_>,
    outbound: &mut OutboundRelayBody<'_>,
    acks: Option<Vec<AckSet>>,
) -> PreparedDelivery {
    match preparation(dispatcher, course, outbound, acks).await {
        DeliveryPreparation::Prepared(prepared) => *prepared,
        DeliveryPreparation::Cancelled { .. } => panic!("the fixture's channel stays open"),
        DeliveryPreparation::TooMuchAtOnce { .. } => {
            panic!("the fixture's delivery finds room or waits for it")
        }
        DeliveryPreparation::Failed { failure, .. } => {
            panic!("the fixture's delivery prepares: {failure:#}")
        }
    }
}

/// One acknowledgement share for each of `rows` rows.
pub(in crate::runtime) fn shares(rows: usize) -> Vec<AckSet> {
    (0..rows).map(|_| AckSet::root().0).collect()
}

/// A dispatcher attached to a loopback cluster, and the runtime that holds it.
struct LoopbackDispatcher {
    runtime: Runtime,
    dispatcher: StdArc<RemoteDispatcher>,
}

impl LoopbackDispatcher {
    async fn attached() -> Self {
        Self::attached_to(Runtime::default()).await
    }

    async fn attached_to(runtime: Runtime) -> Self {
        let local = ClusterNodeName::parse("sender").expect("node name");
        attach_loopback_cluster(&runtime, &local).await;
        let dispatcher = runtime
            .inner
            .remote_dispatcher
            .load_full()
            .expect("attached dispatcher");
        Self {
            runtime,
            dispatcher,
        }
    }

    fn executor(&self) -> &Executor {
        self.dispatcher.executor()
    }

    fn reserved(&self) -> u64 {
        self.executor().data_memory().total_bytes
    }

    fn available(&self) -> u64 {
        self.executor()
            .data_limits()
            .ceiling(DataKind::Transfer)
            .expect("Data and Transfer Extra add up to a byte count")
            .saturating_sub(self.reserved())
    }

    /// What the node shows its deliveries hold: their encoded bodies.
    fn held_by_deliveries(&self) -> u64 {
        let report = self.executor().held_memory().report();
        for line in report.lines {
            if line.holder == HeldMemoryHolder::Deliveries {
                return line.bytes;
            }
        }
        panic!("the node shows what its deliveries hold");
    }

    /// What a delivery of `rows` to `node` along a fresh channel holds once prepared on an idle
    /// budget, reporting the acknowledgements of `acks` rows when given.
    async fn measure(
        &self,
        node: &ClusterNodeName,
        rows: &RuntimeRecordBatch,
        acks: Option<usize>,
    ) -> MeasuredDelivery {
        let slot = RelayOutboundSlot::new();
        let _gate = slot
            .lock_for_delivery()
            .await
            .expect("the channel stays open");
        let before = self.reserved();
        let mut outbound = OutboundRelayBody::new(rows);
        let prepared = prepare(
            &self.dispatcher,
            course(&self.dispatcher, node, &slot),
            &mut outbound,
            acks.map(shares),
        )
        .await;
        let held = self.reserved() - before;
        let estimate = outbound.estimate(self.executor());
        drop(prepared);
        drop(outbound);
        assert_eq!(
            self.reserved(),
            before,
            "a delivery gives its whole charge back"
        );
        MeasuredDelivery { held, estimate }
    }

    async fn shutdown(self) {
        drop(self.dispatcher);
        self.runtime.shutdown().await;
    }
}

/// What a prepared delivery holds of the relay class, and the estimate its body's share starts from.
struct MeasuredDelivery {
    /// Its body, the records of its rows and its question.
    held: u64,
    estimate: u64,
}

impl MeasuredDelivery {
    /// Room in which one such delivery always fits and two never do: its body may need a little
    /// more than its estimate, which an encoding takes at once from what the class has free, and
    /// its charge holds the estimate beside everything else before it encodes.
    fn room_for_one(&self) -> u64 {
        self.held + self.estimate
    }
}

/// Rows of `count` short strings.
fn short_rows(count: usize) -> RuntimeRecordBatch {
    test_schema(&[("value", ParseAsType::String)])
        .batch_from_test_rows(
            (0..count).map(|_| [("value".to_string(), RuntimeValue::String("x".repeat(16)))]),
        )
        .expect("batch should build")
}

/// Node Memory 37, the first place: a delivery stored its records and then waited for room to
/// encode its body, so two deliveries that each fit alone waited for each other for good. A
/// delivery now takes its body, its records and its question as one charge while it holds none:
/// the first takes all of it, the second waits holding nothing, and takes its own as soon as the
/// first gives its charge back, with no cadence of its own.
#[nervix_primitives::test]
async fn a_delivery_takes_its_body_records_and_question_in_one_charge_while_it_holds_none() {
    let fixture = LoopbackDispatcher::attached().await;
    let receiver = named::<ClusterNodeName>("receiver");
    let batch_rows = 2_000;
    let rows = short_rows(batch_rows);
    let measured = fixture.measure(&receiver, &rows, Some(batch_rows)).await;

    // Room for one delivery: each delivery alone fits, the two together do not.
    let others = fixture
        .executor()
        .try_reserve(
            DataKind::Transfer,
            fixture.available() - measured.room_for_one(),
        )
        .expect("other work takes the rest");
    let first_slot = RelayOutboundSlot::new();
    let _first_gate = first_slot
        .lock_for_delivery()
        .await
        .expect("the channel stays open");
    let second_slot = RelayOutboundSlot::new();
    let _second_gate = second_slot
        .lock_for_delivery()
        .await
        .expect("the channel stays open");
    let mut first_body = OutboundRelayBody::new(&rows);
    let mut second_body = OutboundRelayBody::new(&rows);
    let first = timeout(
        HANG_GUARD,
        prepare(
            &fixture.dispatcher,
            course(&fixture.dispatcher, &receiver, &first_slot),
            &mut first_body,
            Some(shares(batch_rows)),
        ),
    )
    .await
    .expect("a delivery that fits takes its charge at once");
    let held_bodies = fixture.held_by_deliveries();
    let (second_acks, second_completions): (Vec<_>, Vec<_>) =
        (0..batch_rows).map(|_| AckSet::root()).unzip();
    let mut second = Box::pin(prepare(
        &fixture.dispatcher,
        course(&fixture.dispatcher, &receiver, &second_slot),
        &mut second_body,
        Some(second_acks),
    ));
    assert!(
        timeout(WAITING, second.as_mut()).await.is_err(),
        "the second delivery waits for its charge"
    );
    // A queued charge takes what the class frees as part of itself, but the delivery has encoded
    // and stored nothing while it waits.
    assert_eq!(
        fixture.held_by_deliveries(),
        held_bodies,
        "the waiting delivery holds no encoded body"
    );

    drop(first);
    drop(first_body);
    let second = timeout(HANG_GUARD, second)
        .await
        .expect("the second delivery takes its charge once the first gave it back");
    let stored = second
        .records
        .as_ref()
        .expect("the delivery reports its rows' acknowledgements");
    assert_eq!(stored.registrations().len(), batch_rows);
    drop(second);
    for completion in second_completions {
        assert_eq!(
            completion.wait().await,
            AckOutcome::NoAck("remote delivery ended before admission".to_string()),
            "a prepared delivery that ends unsent fails each row it stored"
        );
    }
    // The second batch keeps its body for a next destination until it is dropped.
    drop(second_body);
    drop(others);
    assert_eq!(fixture.reserved(), 0);
    fixture.shutdown().await;
}

/// A part of a batch in parts counts all it takes of its node's relay memory from before it asks for
/// it, since what comes free goes to no delivery that asks later. It counts its body and its
/// question until its delivery ends, and its records until its rows are answered.
#[nervix_primitives::test]
async fn a_part_counts_what_it_takes_from_before_it_has_room_until_its_rows_are_answered() {
    let fixture = LoopbackDispatcher::attached().await;
    let receiver = named::<ClusterNodeName>("receiver");
    let batch_rows = 200;
    let rows = short_rows(batch_rows);
    let parts_memory = fixture.dispatcher.interconnect.relay_parts_memory();
    let slot = RelayOutboundSlot::new();
    let _gate = slot
        .lock_for_delivery()
        .await
        .expect("the channel stays open");
    let others = fixture
        .executor()
        .try_reserve(DataKind::Transfer, fixture.available())
        .expect("other work takes all of the transfer room");

    let part = DeliveryCourse {
        parts_memory: Some(parts_memory),
        ..course(&fixture.dispatcher, &receiver, &slot)
    };
    let mut body = OutboundRelayBody::new(&rows);
    let mut preparing = Box::pin(prepare(
        &fixture.dispatcher,
        part,
        &mut body,
        Some(shares(batch_rows)),
    ));
    assert!(
        timeout(WAITING, preparing.as_mut()).await.is_err(),
        "the part waits for its charge"
    );
    let records = RemoteDispatchRegistry::record_storage_bytes(&receiver, &shares(batch_rows))
        .expect("one delivery can name the fixture's rows")
        .expect("the fixture's rows carry acknowledgements");
    let waiting = parts_memory.held_bytes();
    assert!(
        waiting > records,
        "a part that waits counts {waiting} bytes, and its records alone take {records}"
    );
    drop(others);
    let prepared = timeout(HANG_GUARD, preparing)
        .await
        .expect("the part takes its charge once the other work gave it back");
    assert_eq!(parts_memory.held_bytes(), fixture.reserved());
    assert!(fixture.reserved() > records);

    let PreparedDelivery {
        payload,
        records: stored,
        question,
        on_its_way,
    } = prepared;
    drop(payload);
    drop(question);
    drop(on_its_way);
    drop(body);
    assert_eq!(parts_memory.held_bytes(), records);
    assert_eq!(fixture.reserved(), records);
    drop(stored);
    assert_eq!(parts_memory.held_bytes(), 0);
    assert_eq!(fixture.reserved(), 0);
    fixture.shutdown().await;
}

/// Node Memory 37, the second place: a fan-out that kept its body for its next destination waited
/// for that destination's records while another delivery waited for room its body held, and
/// neither got on. A kept body is now an extra: the next destination keeps it only while the rest
/// of its charge finds room at once, and gives it back before it waits.
#[nervix_primitives::test]
async fn a_fanned_out_delivery_gives_its_kept_body_back_before_it_waits_for_its_next_charge() {
    let fixture = LoopbackDispatcher::attached().await;
    let first_destination = named::<ClusterNodeName>("first");
    let next_destination = named::<ClusterNodeName>("next");
    let batch_rows = 200;
    let rows = test_schema(&[("value", ParseAsType::String)])
        .batch_from_test_rows((0..batch_rows).map(|_| {
            [(
                "value".to_string(),
                RuntimeValue::String("x".repeat(10_000)),
            )]
        }))
        .expect("batch should build");
    let slots: Vec<_> = (0..2).map(|_| RelayOutboundSlot::new()).collect();
    let mut gates = Vec::new();
    for slot in &slots {
        gates.push(
            slot.lock_for_delivery()
                .await
                .expect("the channel stays open"),
        );
    }

    // The fan-out went to its first destination and keeps the body for the next one.
    let mut fanout = OutboundRelayBody::new(&rows);
    drop(
        prepare(
            &fixture.dispatcher,
            course(&fixture.dispatcher, &first_destination, &slots[0]),
            &mut fanout,
            Some(shares(batch_rows)),
        )
        .await,
    );
    assert!(fanout.held().is_some(), "the fan-out keeps its body");

    // Other work takes everything else, so the next destination's records find no room at once.
    let others = fixture
        .executor()
        .try_reserve(DataKind::Transfer, fixture.available())
        .expect("other work takes the rest");
    let others_bytes = others.bytes();
    let mut next = Box::pin(prepare(
        &fixture.dispatcher,
        course(&fixture.dispatcher, &next_destination, &slots[1]),
        &mut fanout,
        Some(shares(batch_rows)),
    ));
    assert!(
        timeout(WAITING, next.as_mut()).await.is_err(),
        "the next destination waits for its charge"
    );
    drop(next);
    assert!(
        fanout.held().is_none(),
        "the fan-out gave its kept body back before it waited"
    );
    assert_eq!(
        fixture.reserved(),
        others_bytes,
        "nothing of the body stays charged while the next destination waits"
    );

    // Once room returns, the next destination takes its whole charge and encodes the body again.
    drop(others);
    let next = timeout(
        HANG_GUARD,
        prepare(
            &fixture.dispatcher,
            course(&fixture.dispatcher, &next_destination, &slots[1]),
            &mut fanout,
            Some(shares(batch_rows)),
        ),
    )
    .await
    .expect("the next destination takes its charge once room returns");
    assert!(
        fanout.held().is_some(),
        "the body is encoded again and kept"
    );
    drop(next);
    drop(fanout);
    drop(gates);
    assert_eq!(fixture.reserved(), 0);
    fixture.shutdown().await;
}

/// Node Memory 37, the third place: a delivery its receiver held back wrote its question again for
/// every ask, waiting for room behind another delivery's body, and so never asked again. A delivery
/// now asks every time with the question its charge holds: once its receiver has room again, it
/// asks at once and arrives while the other delivery still waits.
#[nervix_primitives::test]
async fn a_held_back_delivery_asks_again_once_its_receiver_has_room_while_another_delivery_waits() {
    let runtime = Runtime::default();
    let authority = TestCertificateAuthority::generate();
    let loopback = SocketAddr::from(([127, 0, 0, 1], 0));
    let sending = named::<ClusterNodeName>("node-1");
    let receiving = named::<ClusterNodeName>("node-2");
    // As in the product, the node and its transport charge one executor.
    let (sender, _outcomes) = authority
        .interconnect_at(
            "test",
            &sending,
            loopback,
            TransportOptions::default(),
            runtime.executor().clone(),
        )
        .await;
    let receiving_executor = Executor::default();
    let (receiver, mut received) = authority
        .interconnect_at(
            "test",
            &receiving,
            loopback,
            TransportOptions::default(),
            receiving_executor.clone(),
        )
        .await;
    sender.register_outbound_target(receiving.clone(), NodeEndpoint::from(receiver.local_addr()));
    receiver.register_outbound_target(sending.clone(), NodeEndpoint::from(sender.local_addr()));
    attach_loopback_cluster_over(&runtime, &sending, sender).await;
    let dispatcher = runtime
        .inner
        .remote_dispatcher
        .load_full()
        .expect("attached dispatcher");
    let rows = test_schema(&[("value", ParseAsType::String)])
        .batch_from_test_rows(["a", "b", "c", "d"].map(|letter| {
            [(
                "value".to_string(),
                RuntimeValue::String(letter.repeat(64 * 1024)),
            )]
        }))
        .expect("batch should build");
    let slot = RelayOutboundSlot::new();
    let _gate = slot
        .lock_for_delivery()
        .await
        .expect("the channel stays open");
    let held_course = course(&dispatcher, &receiving, &slot);
    let mut outbound = OutboundRelayBody::new(&rows);
    let PreparedDelivery {
        payload,
        mut question,
        ..
    } = prepare(&dispatcher, held_course, &mut outbound, None).await;

    // Other deliveries fill the receiver's Data total, so it holds this one back.
    let receiving_room = receiving_executor
        .data_limits()
        .ceiling(DataKind::Arriving)
        .expect("Data fits u64")
        .saturating_sub(receiving_executor.data_memory().total_bytes);
    let busy = receiving_executor
        .try_reserve(DataKind::Arriving, receiving_room)
        .expect("other deliveries fill the receiver");
    let held_back = || {
        receiver.snapshot().counters.relay_grant_refusals[ConnectionDirection::Inbound.index()]
            [RelayGrantRefusal::Memory.index()]
    };
    let mut sending_whole = Box::pin(dispatcher.dispatch_sliced_relay_payload(
        held_course,
        payload,
        &mut outbound,
        &mut question,
        None,
    ));
    timeout(HANG_GUARD, async {
        while held_back() == 0 {
            let ended = timeout(Duration::from_millis(20), sending_whole.as_mut()).await;
            assert!(ended.is_err(), "the receiver holds the delivery back");
        }
    })
    .await
    .expect("a full receiver holds the delivery back");

    // The sender's next delivery waits for its charge, one byte short of it.
    let executor = dispatcher.executor();
    let next_slot = RelayOutboundSlot::new();
    let _next_gate = next_slot
        .lock_for_delivery()
        .await
        .expect("the channel stays open");
    let mut next_body = OutboundRelayBody::new(&rows);
    let next_charge = next_body.estimate(executor);
    let available = executor
        .data_limits()
        .ceiling(DataKind::Transfer)
        .expect("Data and Transfer Extra fit u64")
        .saturating_sub(executor.data_memory().total_bytes);
    let others = executor
        .try_reserve(DataKind::Transfer, available - (next_charge - 1))
        .expect("other work takes the rest");
    let mut next = Box::pin(preparation(
        &dispatcher,
        course(&dispatcher, &receiving, &next_slot),
        &mut next_body,
        None,
    ));
    assert!(
        timeout(WAITING, next.as_mut()).await.is_err(),
        "the next delivery waits for room"
    );

    // The receiver has all its room again.
    drop(busy);
    let arrived = timeout(HANG_GUARD, async {
        nervix_primitives::select! {
            biased;
            part = received.recv() => part.is_some(),
            _ = sending_whole.as_mut() => panic!("the delivery ends only once it arrived"),
            _ = next.as_mut() => panic!("the next delivery finds no room meanwhile"),
        }
    })
    .await
    .expect("the held-back delivery asks again once its receiver has room");
    assert!(arrived, "the delivery reaches the receiver's application");

    drop(next);
    drop(sending_whole);
    drop(others);
    receiver.shutdown(test_teardown_ceiling()).await;
    runtime.shutdown().await;
}

/// A delivery still without room for its charge when its bound passes fails, with the relay
/// budget's refusal beneath the bound, holds nothing of the class, and hands back, undecided, the
/// shares it was given.
#[nervix_primitives::test]
async fn a_delivery_still_without_its_charge_at_its_bound_fails_and_holds_nothing() {
    let fixture = LoopbackDispatcher::attached().await;
    let receiver = named::<ClusterNodeName>("receiver");
    let rows = short_rows(4);
    let occupied = fixture
        .executor()
        .try_reserve(DataKind::Transfer, fixture.available())
        .expect("the fixture reserves the whole free transfer room");
    let slot = RelayOutboundSlot::new();
    let _gate = slot
        .lock_for_delivery()
        .await
        .expect("the channel stays open");
    let bounded = DeliveryCourse {
        deadline: Instant::now()
            .checked_add(WAITING)
            .expect("a short bound fits the monotonic clock"),
        ..course(&fixture.dispatcher, &receiver, &slot)
    };
    let (acks, completion) = AckSet::root();
    let mut outbound = OutboundRelayBody::new(&rows);
    let ended = timeout(
        HANG_GUARD,
        preparation(
            &fixture.dispatcher,
            bounded,
            &mut outbound,
            Some(vec![
                acks,
                AckSet::empty(),
                AckSet::empty(),
                AckSet::empty(),
            ]),
        ),
    )
    .await
    .expect("the bound ends the wait");
    let DeliveryPreparation::Failed {
        unstored,
        failure,
        step,
    } = ended
    else {
        panic!("a delivery without room at its bound fails");
    };
    assert_eq!(step, PreparationStep::Charge);
    assert!(matches!(
        failure.current_context(),
        RemoteDispatchError::AdmissionTotalTimeout { .. }
    ));
    assert!(matches!(
        failure.downcast_ref::<AdmissionError>(),
        Some(AdmissionError::BudgetExhausted { .. })
    ));
    drop(occupied);
    assert_eq!(fixture.reserved(), 0, "the failed delivery holds nothing");
    assert_eq!(
        unstored.len(),
        4,
        "the delivery hands back the shares it was given"
    );
    for acks in unstored {
        acks.no_ack("the delivery decides the share it handed over");
    }
    assert_eq!(
        completion.wait().await,
        AckOutcome::NoAck("the delivery decides the share it handed over".to_string()),
        "the failed preparation left the share undecided"
    );
    fixture.shutdown().await;
}

/// A delivery whose channel ends while it waits for its charge stores nothing, holds nothing of the
/// class and hands back, undecided, the shares it was given.
#[nervix_primitives::test]
async fn a_delivery_whose_channel_ends_while_it_waits_for_its_charge_stores_nothing() {
    let fixture = LoopbackDispatcher::attached().await;
    let receiver = named::<ClusterNodeName>("receiver");
    let rows = short_rows(4);
    let occupied = fixture
        .executor()
        .try_reserve(DataKind::Transfer, fixture.available())
        .expect("the fixture reserves the whole free transfer room");
    let slot = RelayOutboundSlot::new();
    let _gate = slot
        .lock_for_delivery()
        .await
        .expect("the channel stays open");
    let (acks, completion) = AckSet::root();
    let mut outbound = OutboundRelayBody::new(&rows);
    let mut waiting = Box::pin(preparation(
        &fixture.dispatcher,
        course(&fixture.dispatcher, &receiver, &slot),
        &mut outbound,
        Some(vec![
            acks,
            AckSet::empty(),
            AckSet::empty(),
            AckSet::empty(),
        ]),
    ));
    assert!(
        timeout(WAITING, waiting.as_mut()).await.is_err(),
        "the delivery waits for its charge"
    );
    slot.cancellation().cancel();
    let ended = timeout(HANG_GUARD, waiting)
        .await
        .expect("the channel's end ends the wait at once");
    let DeliveryPreparation::Cancelled { unstored } = ended else {
        panic!("a delivery whose channel ended is cancelled");
    };
    drop(occupied);
    assert_eq!(
        fixture.reserved(),
        0,
        "the cancelled delivery holds nothing"
    );
    assert_eq!(
        unstored.len(),
        4,
        "the delivery hands back the shares it was given"
    );
    for acks in unstored {
        acks.no_ack("the delivery decides the share it handed over");
    }
    assert_eq!(
        completion.wait().await,
        AckOutcome::NoAck("the delivery decides the share it handed over".to_string()),
        "the cancelled preparation left the share undecided"
    );
    fixture.shutdown().await;
}

/// A delivery whose rows carry no acknowledgement takes no room for records: it holds exactly what
/// a delivery that reports nothing holds, and its rows carry no registration.
#[nervix_primitives::test]
async fn a_delivery_without_acknowledgements_takes_no_room_for_records() {
    let fixture = LoopbackDispatcher::attached().await;
    let rows = short_rows(3);
    let receiver = named::<ClusterNodeName>("receiver");
    let reporting_nothing = fixture.measure(&receiver, &rows, None).await;
    let slot = RelayOutboundSlot::new();
    let _gate = slot
        .lock_for_delivery()
        .await
        .expect("the channel stays open");
    let before = fixture.reserved();
    let mut outbound = OutboundRelayBody::new(&rows);
    let prepared = prepare(
        &fixture.dispatcher,
        course(&fixture.dispatcher, &receiver, &slot),
        &mut outbound,
        Some(vec![AckSet::empty(); 3]),
    )
    .await;
    assert_eq!(fixture.reserved() - before, reporting_nothing.held);
    assert_eq!(prepared.payload.acks, vec![None; 3]);
    drop(prepared);
    drop(outbound);
    assert_eq!(fixture.reserved(), before);
    fixture.shutdown().await;
}

/// The longest message a node of [`node_with`] writes. The question about the rows of each test
/// that uses it is shorter, and the records of a batch that goes in parts are longer.
const LONGEST_MESSAGE: ByteUnit = ByteUnit::Kibibyte(24);

/// What a node of [`a_batch_goes_whole_up_to_the_last_byte_its_node_has_room_for`] needs to decode
/// a batch.
const DECODING: ByteUnit = ByteUnit::Kibibyte(2);

/// A node whose relay memory holds `relay` bytes, which writes no longer message than
/// [`LONGEST_MESSAGE`] and which needs `decoding` bytes to decode a batch it takes in, beside the
/// batch's body.
fn node_with(transfer: u64, decoding: u64) -> Runtime {
    let scratch = 1;
    let extra = 1;
    let defaults = ExecutionConfig::default();
    let executor = Executor::new(ExecutionConfig {
        data: DataLimits {
            data: ByteUnit::Byte(transfer - extra),
            transfer_extra: ByteUnit::Byte(extra),
            ..defaults.data
        },
        limits: OperationLimits {
            relay_encoded_bytes: LONGEST_MESSAGE,
            relay_decoded_bytes: ByteUnit::Byte(decoding - scratch),
            relay_scratch_bytes: ByteUnit::Byte(scratch),
            ..defaults.limits
        },
        ..defaults
    })
    .expect("Data holds two operations of the smaller limits");
    Runtime::with_executor(executor)
}

/// What a delivery of `rows` rows of [`short_rows`] to `receiver` asks an idle node for that writes
/// no longer message than [`LONGEST_MESSAGE`].
async fn charge_of_short_rows(receiver: &ClusterNodeName, rows: usize) -> u64 {
    let roomy = node_with(ByteUnit::Mebibyte(1).as_u64(), DECODING.as_u64());
    let counting = LoopbackDispatcher::attached_to(roomy).await;
    let batch = short_rows(rows);
    let sized = counting
        .dispatcher
        .size_charge(
            receiver,
            &OutboundRelayBody::new(&batch),
            &shares(rows),
            &fixture_payload(RemoteAckTiming::default()),
        )
        .await;
    let Ok(parts) = sized else {
        panic!("a roomy node holds the fixture's delivery");
    };
    counting.shutdown().await;
    parts.total().expect("the fixture's charge fits u64")
}

/// A delivery of several rows waits for its charge as long as that is no more than its node needs
/// to decode a batch, beside the batch's body. That much comes free again however much the node has
/// yet to work through. One byte more is taken only when it is free at once: otherwise the rows
/// come back without a wait, undecided, for smaller deliveries. A single row goes in no smaller
/// delivery, so it waits for its charge whatever that is. None of this counts as refused.
#[nervix_primitives::test]
async fn a_delivery_of_several_rows_waits_for_no_more_than_its_node_needs_to_decode_a_batch() {
    struct Case {
        rows: usize,
        /// How many bytes the charge is above what the node needs to decode a batch.
        above: u64,
        waits: bool,
    }
    let receiver = named::<ClusterNodeName>("receiver");
    for Case { rows, above, waits } in [
        Case {
            rows: 100,
            above: 0,
            waits: true,
        },
        Case {
            rows: 100,
            above: 1,
            waits: false,
        },
        Case {
            rows: 1,
            above: 1,
            waits: true,
        },
    ] {
        nervix_primitives::task::consume_budget().await;
        let charge = charge_of_short_rows(&receiver, rows).await;
        let relay = 4 * (LONGEST_MESSAGE.as_u64() + charge);
        let node = LoopbackDispatcher::attached_to(node_with(relay, charge - above)).await;
        let slot = RelayOutboundSlot::new();
        let _gate = slot
            .lock_for_delivery()
            .await
            .expect("the channel stays open");
        let batch = short_rows(rows);
        let mut outbound = OutboundRelayBody::new(&batch);
        let others = node
            .executor()
            .try_reserve(DataKind::Transfer, node.available())
            .expect("other work takes all transfer room");

        let mut preparing = Box::pin(preparation(
            &node.dispatcher,
            course(&node.dispatcher, &receiver, &slot),
            &mut outbound,
            Some(shares(rows)),
        ));
        let prepared = match timeout(WAITING, preparing.as_mut()).await {
            Err(_) => {
                assert!(waits, "{rows} rows wait for {above} bytes too many");
                drop(others);
                timeout(HANG_GUARD, preparing)
                    .await
                    .expect("the delivery takes its charge once it is free")
            }
            Ok(DeliveryPreparation::TooMuchAtOnce { unstored }) => {
                assert!(!waits, "{rows} rows do not wait for their charge");
                assert_eq!(unstored.len(), rows);
                drop(preparing);
                drop(others);
                // Free at once, the same charge is taken.
                preparation(
                    &node.dispatcher,
                    course(&node.dispatcher, &receiver, &slot),
                    &mut outbound,
                    Some(unstored),
                )
                .await
            }
            Ok(_) => panic!("a node without room prepares no delivery"),
        };
        let DeliveryPreparation::Prepared(prepared) = prepared else {
            panic!("the delivery of {rows} rows has its whole charge");
        };
        assert_eq!(prepared.payload.acks.len(), rows);
        drop(prepared);
        drop(outbound);
        let memory = node.executor().data_memory();
        assert_eq!(memory.refused, 0);
        assert_eq!(memory.total_bytes, 0);
        node.shutdown().await;
    }
}

/// A part of a batch shares the buffers of the whole batch. A charge too large to wait for counts
/// the part's own rows only, as if they were a batch of their own, so the part is not cut further
/// for the rows it left behind.
#[nervix_primitives::test]
async fn a_large_charge_for_a_part_of_a_batch_counts_the_rows_of_the_part_alone() {
    const PART: usize = 100;
    let receiver = named::<ClusterNodeName>("receiver");
    let roomy = node_with(ByteUnit::Mebibyte(1).as_u64(), DECODING.as_u64());
    let node = LoopbackDispatcher::attached_to(roomy).await;
    let batch = short_rows(10 * PART);
    let cut = batch
        .slice(PART, PART)
        .expect("the part lies within the batch");
    let part = OutboundRelayBody::of_part(&cut, PART);
    let alone = short_rows(PART);
    let own_rows = OutboundRelayBody::new(&alone)
        .bound(node.executor())
        .expect("the fixture's rows are counted");
    assert!(part.estimate(node.executor()) > own_rows);

    let sized = node
        .dispatcher
        .size_charge(
            &receiver,
            &part,
            &shares(PART),
            &fixture_payload(RemoteAckTiming::default()),
        )
        .await;

    let Ok(parts) = sized else {
        panic!("a roomy node holds the fixture's delivery");
    };
    let total = parts.total().expect("the fixture's charge fits u64");
    assert!(total > DECODING.as_u64(), "the charge is too large to wait");
    assert_eq!(parts.body, own_rows);
    node.shutdown().await;
}

/// A batch goes to its receiver whole as long as its node's relay memory holds everything the
/// delivery takes, down to the last byte. With one byte less it goes in parts, each of as many rows
/// as have their records in half of what the node needs to decode a batch, since two parts are out
/// at once. The node knows it before it asks its memory for any of it, so nothing counts as
/// refused.
#[nervix_primitives::test]
async fn a_batch_goes_whole_up_to_the_last_byte_its_node_has_room_for() {
    const ROWS: usize = 400;
    let receiver = named::<ClusterNodeName>("receiver");
    let rows = short_rows(ROWS);
    let acks = shares(ROWS);
    let payload_of = fixture_payload(RemoteAckTiming::default());
    let roomy = node_with(ByteUnit::Mebibyte(1).as_u64(), DECODING.as_u64());
    let counting = LoopbackDispatcher::attached_to(roomy).await;
    let whole = OutboundRelayBody::new(&rows);
    let parts = ChargeParts {
        body: whole
            .bound(counting.executor())
            .expect("the fixture's rows are counted"),
        records: RemoteDispatchRegistry::record_storage_bytes(&receiver, &acks)
            .expect("one delivery numbers the fixture's rows")
            .expect("every row waits for its acknowledgement"),
        question: counting
            .dispatcher
            .question_len(&whole, &acks, &payload_of)
            .await
            .expect("the fixture's question is counted"),
    };
    counting.shutdown().await;
    let everything = parts.total().expect("the fixture's charge fits u64");
    let without_its_body = parts.rest().expect("the fixture's charge fits u64");

    for (relay, goes_whole) in [
        (everything, true),
        (everything - 1, false),
        (without_its_body, false),
        (without_its_body - 1, false),
    ] {
        nervix_primitives::task::consume_budget().await;
        let node = LoopbackDispatcher::attached_to(node_with(relay, DECODING.as_u64())).await;
        let delivers_whole = node
            .dispatcher
            .delivers_whole(&receiver, &whole, &acks, &payload_of)
            .await;
        assert_eq!(
            delivers_whole, goes_whole,
            "a node with {relay} bytes for a charge of {everything}"
        );
        let part = node.dispatcher.rows_in_a_part([&receiver]);
        assert!((1..ROWS).contains(&part), "{part} rows");
        let records_of = |rows: usize| {
            RemoteDispatchRegistry::record_storage_bytes(&receiver, &acks[..rows])
                .expect("one delivery numbers the fixture's rows")
                .expect("every row waits for its acknowledgement")
        };
        assert!(2 * records_of(part) <= DECODING.as_u64());
        assert!(2 * records_of(part + 1) > DECODING.as_u64());
        let delivered = if goes_whole { ROWS } else { part };

        let slot = RelayOutboundSlot::new();
        let _gate = slot
            .lock_for_delivery()
            .await
            .expect("the channel stays open");
        let first = rows
            .slice(0, delivered)
            .expect("the first rows lie within the batch");
        let mut first_body = OutboundRelayBody::new(&first);
        let prepared = prepare(
            &node.dispatcher,
            course(&node.dispatcher, &receiver, &slot),
            &mut first_body,
            Some(shares(delivered)),
        )
        .await;
        drop(prepared);
        drop(first_body);

        if !goes_whole {
            // Asked for in one delivery all the same, the rows come back at once.
            let mut body = OutboundRelayBody::new(&rows);
            let ended = preparation(
                &node.dispatcher,
                course(&node.dispatcher, &receiver, &slot),
                &mut body,
                Some(shares(ROWS)),
            )
            .await;
            let DeliveryPreparation::Failed {
                unstored,
                failure,
                step: PreparationStep::Charge,
            } = ended
            else {
                panic!("no node takes a charge above its whole relay memory");
            };
            assert_eq!(unstored.len(), ROWS);
            assert!(matches!(
                failure.downcast_ref::<AdmissionError>(),
                Some(AdmissionError::ExceedsBudget { capacity, .. }) if *capacity == relay
            ));
        }
        let memory = node.executor().data_memory();
        assert_eq!(
            memory.refused, 0,
            "the node asked for nothing it cannot have"
        );
        assert_eq!(memory.total_bytes, 0);
        node.shutdown().await;
    }
}
