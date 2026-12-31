//! Relay boundary tests for a batch whose node shares its relay memory with other work.
//!
//! Layer: test harness.
//!
//! - **Owns.** Focused tests that a batch on its way to another node never waits for so much relay
//!   memory that work on its own node, which holds memory and needs a little more to finish, waits
//!   behind it for good: for a batch its node can never hold whole and for one that goes whole on
//!   an idle node, to its relay's owner, to consumers of either mode and to subscribers on another
//!   node. That such a batch arrives once and in order in several deliveries, and that a failure,
//!   the end of its producer, its bound and a route change in one of them reach only the rows no
//!   node admitted yet. That a batch whose body is longer than its node encodes at once goes in
//!   several deliveries too, whether or not the node has room. That a consumer that answers for
//!   no row and gets none of them fails none either, and keeps none from the consumer after it. And
//!   that a quiesce, which adds room for the work it holds, adds none for what sessions read or for
//!   the records of an error route.
//! - **Depends on.** The runtime relay boundary, authenticated loopback transports between two
//!   nodes and the fixtures of the tests for a batch in parts.
//! - **Must not know.** Production control-plane orchestration or external connector behavior.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::ops::Range;

use nervix_execution::{
    DataExtra, DataKind, DataLimits, ExecutionConfig, Executor, OperationLimits, QuiesceEngagement,
    Reservation,
};
use nervix_models::{RemoteRuntimeRecordMetadata, StopCuts};
use nervix_primitives::{
    task::{JoinHandle, spawn},
    time::{sleep, timeout},
};
use ubyte::ByteUnit;

use super::{
    parts_tests::{
        ArrivedPart, NO_ROW, NumberedRows, ROWS, WAITING, assert_consumes_the_rest,
        assert_relay_memory_is_back, assert_waits, carried, commit_body_bound, delivery_bound,
        dispatcher_of, end_of, enqueue, let_time_pass, numbers, orders_consumed_by, small_node,
        spawn_hand_on, start_owner, stop_gracefully,
    },
    reroute_tests::{
        FailoverInstallation, HANG_GUARD, HeldBatch, LiveFormerOwner,
        node_forwarding_to_a_live_owner, relay_producer, spawn_forward,
    },
    *,
};
use crate::runtime::{
    message_error_delivery::{MessageErrorDelivery, MessageErrorRouteTarget, tests::test_plan},
    remote_dispatch::RemoteDispatchError,
    test_fixtures::start_loopback_member,
};

/// Rows a [`small_node`] sends in one delivery while nothing else needs its relay memory. While
/// [`UnfinishedWork`] does, they go in two, and the second finds no room before the records of the
/// first returned.
const WHOLE: usize = 300;

/// The letters of a note that make the body of [`WHOLE`] rows longer than a [`small_node`] encodes
/// at once, while the node has room for everything one delivery of them takes.
const NOTED: usize = 64;

/// The row of [`rows_with_one_too_long`] its node cannot encode.
const TOO_LONG: usize = 100;

/// A node that needs less relay memory to decode a batch than it takes to send [`WHOLE`] rows
/// nobody answers for.
fn node_decoding_little() -> Executor {
    let defaults = ExecutionConfig::default();
    Executor::new(ExecutionConfig {
        data: DataLimits {
            data: ByteUnit::Kibibyte(109),
            transfer_extra: ByteUnit::Kibibyte(1),
            ..defaults.data
        },
        limits: OperationLimits {
            relay_encoded_bytes: ByteUnit::Kibibyte(16),
            relay_decoded_bytes: ByteUnit::Kibibyte(3),
            relay_scratch_bytes: ByteUnit::Kibibyte(3),
            ..defaults.limits
        },
        ..defaults
    })
    .expect("Data holds two operations of the smaller limits")
}

/// Work on a node that holds relay memory and needs a little more of it before it ends and gives
/// everything back. The rows a node took in from others are such work: the node keeps memory for
/// each of them until it has worked out and written what becomes of it. What it needed to decode
/// them is free again.
struct UnfinishedWork {
    executor: Executor,
    holds: Reservation,
}

/// What `executor` still has free for transfer work (Data plus its Transfer Extra).
fn free_transfer(executor: &Executor) -> u64 {
    executor
        .data_limits()
        .ceiling(DataKind::Transfer)
        .expect("Data and the Transfer Extra fit in u64")
        .saturating_sub(executor.data_memory().total_bytes)
}

impl UnfinishedWork {
    /// Work that leaves of the transfer room of `runtime`, which nothing else holds, just what the
    /// node needs to decode a batch.
    fn begin(runtime: &Runtime) -> Self {
        let executor = runtime.executor().clone();
        let decoding = executor
            .limits()
            .relay_decoding_bytes()
            .expect("the fixture's limits fit u64");
        let free = free_transfer(&executor);
        let holds = executor
            .try_reserve(DataKind::Transfer, free - decoding)
            .expect("an idle node has room for the work");
        Self { executor, holds }
    }

    /// Finishes the work, which first needs as much memory as one batch decodes into.
    async fn finish(self) {
        let Self { executor, holds } = self;
        let last = executor.limits().relay_decoded_bytes.as_u64();
        let last = timeout(HANG_GUARD, executor.reserve(DataKind::Transfer, last))
            .await
            .expect("a batch that waits for memory holds up no work that has to finish first")
            .expect("the work needs less than the whole transfer room");
        drop(last);
        drop(holds);
    }
}

/// What one delivery took to its receiver, which holds no memory for it any more.
struct TakenDelivery {
    relay: RelayName,
    position: RelayDelivery,
    route: RelayPayloadRoute,
    metadata: Vec<RemoteRuntimeRecordMetadata>,
    /// The number each row carries, in the delivery's order.
    numbers: Vec<i64>,
    /// Whether a row asks its receiver what became of it.
    asks_for_answers: bool,
}

impl TakenDelivery {
    /// Takes `arrived` in and succeeds every row of it that asks `sender`'s node for an answer. The
    /// memory `arrived` holds goes back, as a node gives it back once it took a batch in.
    fn of(arrived: ArrivedPart, sender: &Runtime) -> Self {
        arrived.admit(sender);
        let asks_for_answers = arrived.held.payload.acks.iter().any(Option::is_some);
        if asks_for_answers {
            arrived.acknowledge_all(sender);
        }
        let ArrivedPart { held, numbers } = arrived;
        let RelayPayload {
            relay,
            delivery,
            route,
            metadata,
            ..
        } = held.payload;
        Self {
            relay,
            position: delivery,
            route,
            metadata,
            numbers,
            asks_for_answers,
        }
    }
}

/// The boundary of relay `orders` on `runtime`, which owns it, with a consumer on the other node for
/// each of `consumers`: the relay it consumes `orders` as, and whether it answers for the rows.
fn orders_consumed_as(
    runtime: &Runtime,
    consumers: &[(&str, AckMode)],
) -> Arc<RelayBoundaryServices> {
    let services = orders_consumed_by(runtime, &[]);
    let consumers = consumers
        .iter()
        .map(|(relay, mode)| RemoteRuntimeConsumer {
            node_id: named("node-2"),
            relay: named(relay),
            mode: Some(*mode),
            unit_modes: BTreeMap::new(),
        })
        .collect();
    services.replace_remote_runtime_consumers(consumers);
    services
}

/// Has the node of `subscriber` show relay `orders` to a session, and returns that node's membership
/// once the node of `runtime` learned of it.
async fn subscribe_elsewhere(
    runtime: &Runtime,
    subscriber: &LiveFormerOwner,
) -> crate::cluster::ClusterHandle {
    let dispatcher = dispatcher_of(runtime);
    let seed = dispatcher.interconnect.local_addr();
    let member = start_loopback_member(&named("node-2"), &subscriber.transport, Some(seed)).await;
    member
        .reconcile_local_subscription_interest("default", "orders", || true)
        .await;
    let subscribing = member.local_node_identity().await;
    let learned =
        dispatcher
            .cluster
            .wait_for_subscription_interest(&subscribing, "default", "orders", 1);
    timeout(HANG_GUARD, learned)
        .await
        .expect("the owner's node learns that the other one has a subscriber");
    member
}

/// Holds the unit of `node` on `runtime` as a quiesce does until the returned engagement is
/// dropped, which adds room for the work of that unit.
fn quiesce(runtime: &Runtime, node: NodeRef) -> QuiesceEngagement {
    runtime
        .node_quiesce_counters(&domain("default"), node)
        .engage_quiesce()
}

/// Everything that is free of the transfer room of `runtime`, for work that takes all of it.
fn take_all_that_is_free(runtime: &Runtime) -> Reservation {
    let executor = runtime.executor();
    let free = free_transfer(executor);
    executor
        .try_reserve(DataKind::Transfer, free)
        .expect("nothing else asks for the memory of an idle node")
}

/// Lets the bound of every delivery of `runtime` that waits by now pass.
async fn let_the_bound_pass(runtime: &Runtime) {
    let_time_pass(delivery_bound(runtime)).await;
}

/// Asserts that `refused` says its rows found no room within the bound of their delivery.
fn assert_found_no_room(refused: &RelayRejection) {
    let cause = &refused.cause;
    assert!(
        matches!(
            cause.current_context(),
            RelayRefusal::RemoteAcknowledgements
        ),
        "{cause:#}"
    );
    assert!(
        matches!(
            cause.downcast_ref::<RemoteDispatchError>(),
            Some(RemoteDispatchError::AdmissionTotalTimeout { .. })
        ),
        "{cause:#}"
    );
}

/// A batch of [`WHOLE`] rows of which row [`TOO_LONG`] alone is longer than `runtime` encodes for
/// one delivery.
fn rows_with_one_too_long(runtime: &Runtime) -> NumberedRows {
    let encoded = runtime.executor().limits().relay_encoded_bytes.as_u64();
    let too_long = numbers(TOO_LONG..TOO_LONG + 1);
    NumberedRows::with_notes(0..WHOLE, |number| {
        if too_long.contains(&number) {
            encoded.arch_into()
        } else {
            0
        }
    })
}

/// What a delivery that ended had sent by then, in the order it arrived, and how it ended.
struct EndedDelivery {
    taken: Vec<TakenDelivery>,
    result: RelayDispatchResult,
}

/// Takes in everything `delivery` sends `receiver`, which admits all of it, and succeeds every row
/// that asks what became of it. Returns what arrived, in the order it did.
async fn take_everything(
    sender: &Runtime,
    receiver: &mut LiveFormerOwner,
    delivery: &mut JoinHandle<RelayDispatchResult>,
) -> Vec<TakenDelivery> {
    let EndedDelivery { taken, result } = take_until_it_ends(sender, receiver, delivery).await;
    result.expect("the receiver admits every row");
    taken
}

/// Takes in what `delivery` sends `receiver`, as [`take_everything`] does, until it ends in either
/// way.
async fn take_until_it_ends(
    sender: &Runtime,
    receiver: &mut LiveFormerOwner,
    delivery: &mut JoinHandle<RelayDispatchResult>,
) -> EndedDelivery {
    let mut taken = Vec::new();
    loop {
        nervix_primitives::task::consume_budget().await;
        nervix_primitives::select! {
            biased;
            received = receiver.received.recv() => {
                let received = received.expect("the transport keeps its application queue");
                let arrived = ArrivedPart::of(HeldBatch::of(received)).await;
                taken.push(TakenDelivery::of(arrived, sender));
            }
            ended = &mut *delivery => {
                let result = ended.expect("the delivery's task joins");
                return EndedDelivery { taken, result };
            }
            () = sleep(HANG_GUARD) => panic!("the delivery neither sends its next rows nor ends"),
        }
    }
}

/// Takes in everything `delivery` sends `receiver`, as [`take_everything`] does, while `work`, which
/// began before the delivery asked for memory, finishes on the sending node.
async fn take_everything_beside(
    work: UnfinishedWork,
    sender: &Runtime,
    receiver: &mut LiveFormerOwner,
    delivery: &mut JoinHandle<RelayDispatchResult>,
) -> Vec<TakenDelivery> {
    // By then the delivery asked for its memory, so whatever it waits for is ahead of the work.
    sleep(WAITING).await;
    let (taken, ()) = tokio::join!(take_everything(sender, receiver, delivery), work.finish());
    taken
}

/// The deliveries of `taken` that were sent to `relay`.
fn sent_to<'a>(taken: &'a [TakenDelivery], relay: &str) -> Vec<&'a TakenDelivery> {
    taken
        .iter()
        .filter(|delivery| delivery.relay.as_str() == relay)
        .collect()
}

/// Asserts that `deliveries` took the rows `0..rows` of one numbered batch to their receiver, once
/// and in order: each delivery the metadata and, when it routes them, the message positions of its
/// own rows, on the next position of one channel.
fn assert_carry_every_row_in_order(deliveries: &[&TakenDelivery], rows: usize) {
    let first = deliveries
        .first()
        .expect("a batch with rows takes at least one delivery");
    let mut carried = Vec::new();
    for (later, delivery) in (0..).zip(deliveries) {
        assert_eq!(
            delivery.position.channel_incarnation,
            first.position.channel_incarnation
        );
        assert_eq!(delivery.position.sequence, first.position.sequence + later);
        let ingested =
            RecordMetadataColumns::from_nanos(delivery.numbers.clone(), delivery.numbers.clone());
        assert_eq!(delivery.metadata, ingested.to_remote());
        if let RelayPayloadRoute::Routed(message) = delivery.route {
            let RelayPayloadRoute::Routed(first_message) = first.route else {
                panic!("one batch goes to one receiver along one route");
            };
            assert_eq!(
                first_message.offset(carried.len().arch_into()),
                Some(message)
            );
        }
        carried.extend(delivery.numbers.iter().copied());
    }
    assert_eq!(carried, numbers(0..rows));
}

/// The first delivery of a batch of [`WHOLE`] rows from a node whose relay memory other work holds:
/// the rows it carries, which are fewer than the batch has.
async fn first_delivery(
    receiver: &mut LiveFormerOwner,
    delivery: &mut JoinHandle<RelayDispatchResult>,
) -> (ArrivedPart, Range<usize>) {
    let first = ArrivedPart::next(receiver, delivery).await;
    let rows = 0..first.numbers.len();
    assert!(rows.end < WHOLE, "the node had no room for the whole batch");
    assert_eq!(first.numbers, numbers(rows.clone()));
    (first, rows)
}

/// A batch goes to its relay's owner in parts, since its node can never hold all of it. Other work
/// holds most of the node's relay memory, and needs a little more of it to finish. The batch waits
/// for no part so large that this work would wait behind it, so the work finishes and every row
/// arrives.
#[nervix_primitives::test]
async fn a_batch_in_parts_holds_up_no_work_that_has_to_finish_before_it_finds_room() {
    let (runtime, services, mut owner) = node_forwarding_to_a_live_owner(small_node()).await;
    let work = UnfinishedWork::begin(&runtime);
    let mut rows = NumberedRows::new(0..ROWS);
    let mut forward = spawn_forward(&runtime, &services, rows.batch.clone());

    let arrived = take_everything_beside(work, &runtime, &mut owner, &mut forward).await;

    assert_carry_every_row_in_order(&sent_to(&arrived, "orders"), ROWS);
    rows.assert_each_answered_once(0..ROWS).await;
    assert_relay_memory_is_back(&runtime).await;
    owner.stop_with_nothing_more().await;
}

/// The relay's owner hands such a batch on to a consumer on another node in the same way.
#[nervix_primitives::test]
async fn an_owner_handing_a_batch_on_in_parts_holds_up_no_work_that_has_to_finish_first() {
    let (runtime, _, mut consumer) = node_forwarding_to_a_live_owner(small_node()).await;
    let services = orders_consumed_by(&runtime, &["orders"]);
    let work = UnfinishedWork::begin(&runtime);
    let mut rows = NumberedRows::new(0..ROWS);
    let mut hand_on = spawn_hand_on(&services, &rows.batch);

    let arrived = take_everything_beside(work, &runtime, &mut consumer, &mut hand_on).await;

    assert_carry_every_row_in_order(&sent_to(&arrived, "orders"), ROWS);
    rows.assert_each_answered_once(0..ROWS).await;
    assert_relay_memory_is_back(&runtime).await;
    consumer.stop_with_nothing_more().await;
}

/// A batch its node can hold whole goes to its relay's owner in one delivery while the node has
/// room for it. While other work holds that room and needs a little more to finish, the batch does
/// not wait for all of it: it goes in several deliveries, each of which finds its room at once or
/// waits for no more than the node needs to decode a batch.
#[nervix_primitives::test]
async fn a_batch_without_room_for_all_of_it_goes_to_its_owner_in_several_deliveries() {
    let (runtime, services, mut owner) = node_forwarding_to_a_live_owner(small_node()).await;
    let mut idle = NumberedRows::new(0..WHOLE);
    let mut forward = spawn_forward(&runtime, &services, idle.batch.clone());
    let whole = ArrivedPart::next(&mut owner, &mut forward).await;
    assert_eq!(whole.numbers, numbers(0..WHOLE));
    whole.admit(&runtime);
    whole.acknowledge_all(&runtime);
    end_of(&mut forward)
        .await
        .expect("the owner admitted the whole batch");
    idle.assert_each_answered_once(0..WHOLE).await;
    assert_relay_memory_is_back(&runtime).await;

    let work = UnfinishedWork::begin(&runtime);
    let mut rows = NumberedRows::new(0..WHOLE);
    let mut forward = spawn_forward(&runtime, &services, rows.batch.clone());
    let arrived = take_everything_beside(work, &runtime, &mut owner, &mut forward).await;

    let deliveries = sent_to(&arrived, "orders");
    assert!(deliveries.len() > 1, "the node had no room for the batch");
    assert_carry_every_row_in_order(&deliveries, WHOLE);
    rows.assert_each_answered_once(0..WHOLE).await;
    assert_relay_memory_is_back(&runtime).await;
    owner.stop_with_nothing_more().await;
}

/// The relay's owner hands such a batch on to two consumers on another node. Each of them gets
/// every row once and in order, in as many deliveries as the node's room asks for.
#[nervix_primitives::test]
async fn a_batch_without_room_for_all_of_it_goes_to_each_consumer_in_several_deliveries() {
    let (runtime, _, mut consumer) = node_forwarding_to_a_live_owner(small_node()).await;
    let relays = ["orders", "orders_again"];
    let services = orders_consumed_by(&runtime, &relays);
    let work = UnfinishedWork::begin(&runtime);
    let mut rows = NumberedRows::new(0..WHOLE);
    let mut hand_on = spawn_hand_on(&services, &rows.batch);

    let arrived = take_everything_beside(work, &runtime, &mut consumer, &mut hand_on).await;

    assert!(
        sent_to(&arrived, "orders").len() > 1,
        "the node had no room for the batch"
    );
    for relay in relays {
        assert_carry_every_row_in_order(&sent_to(&arrived, relay), WHOLE);
    }
    rows.assert_each_answered_once(0..WHOLE).await;
    assert_relay_memory_is_back(&runtime).await;
    consumer.stop_with_nothing_more().await;
}

/// The body of a batch is longer than its node encodes for one delivery, though the node has room
/// for everything else the batch takes. The batch goes in several deliveries, each with a body the
/// node encodes.
#[nervix_primitives::test]
async fn a_batch_whose_body_is_too_long_for_one_delivery_goes_to_its_owner_in_several() {
    let (runtime, services, mut owner) = node_forwarding_to_a_live_owner(small_node()).await;
    let mut rows = NumberedRows::with_notes(0..WHOLE, |_| NOTED);
    let mut forward = spawn_forward(&runtime, &services, rows.batch.clone());

    let arrived = take_everything(&runtime, &mut owner, &mut forward).await;

    let deliveries = sent_to(&arrived, "orders");
    assert!(
        deliveries.len() > 1,
        "the node encodes the whole body at once"
    );
    assert_carry_every_row_in_order(&deliveries, WHOLE);
    rows.assert_each_answered_once(0..WHOLE).await;
    assert_relay_memory_is_back(&runtime).await;
    owner.stop_with_nothing_more().await;
}

/// Such a batch goes to two consumers. Its node has no room for all of it at the first one's turn,
/// and has room again at the second one's. Each consumer gets every row. The owner would otherwise
/// fail rows the first consumer took, and their source would send them to it again.
#[nervix_primitives::test]
async fn each_consumer_gets_a_batch_with_too_long_a_body_whether_its_node_has_room_or_not() {
    let (runtime, _, mut consumer) = node_forwarding_to_a_live_owner(small_node()).await;
    let relays = ["orders", "orders_again"];
    let services = orders_consumed_by(&runtime, &relays);
    let work = UnfinishedWork::begin(&runtime);
    let mut rows = NumberedRows::with_notes(0..WHOLE, |_| NOTED);
    let mut hand_on = spawn_hand_on(&services, &rows.batch);

    let mut arrived = Vec::new();
    let last_row = numbers(WHOLE - 1..WHOLE);
    let last = loop {
        nervix_primitives::task::consume_budget().await;
        let delivery = ArrivedPart::next(&mut consumer, &mut hand_on).await;
        if delivery.numbers.ends_with(&last_row) {
            break delivery;
        }
        arrived.push(TakenDelivery::of(delivery, &runtime));
    };
    drop(work);
    arrived.push(TakenDelivery::of(last, &runtime));
    arrived.extend(take_everything(&runtime, &mut consumer, &mut hand_on).await);

    for relay in relays {
        assert_carry_every_row_in_order(&sent_to(&arrived, relay), WHOLE);
    }
    rows.assert_each_answered_once(0..WHOLE).await;
    assert_relay_memory_is_back(&runtime).await;
    consumer.stop_with_nothing_more().await;
}

/// One row of a batch is longer on its own than its node encodes. The rows before it go. The
/// delivery ends at it, and fails it with the rows after it for their source to send again.
#[nervix_primitives::test]
async fn a_row_its_node_cannot_encode_fails_with_the_rows_after_it_and_none_before_it() {
    let (runtime, services, mut owner) = node_forwarding_to_a_live_owner(small_node()).await;
    let mut rows = rows_with_one_too_long(&runtime);
    let mut forward = spawn_forward(&runtime, &services, rows.batch.clone());

    let ended = take_until_it_ends(&runtime, &mut owner, &mut forward).await;

    let refused = ended
        .result
        .expect_err("no delivery carries a row its node cannot encode");
    assert_carry_every_row_in_order(&sent_to(&ended.taken, "orders"), TOO_LONG);
    assert_eq!(carried(&refused.rows.batch), numbers(TOO_LONG..WHOLE));
    assert!(matches!(
        refused.cause.current_context(),
        RelayRefusal::RemoteEncoding
    ));
    rows.assert_each_refused(TOO_LONG..WHOLE).await;
    rows.assert_each_answered_once(0..TOO_LONG).await;
    assert_relay_memory_is_back(&runtime).await;
    owner.stop_with_nothing_more().await;
}

/// Such a batch goes to a consumer that answers for no row first. What ends its delivery there
/// decides about none of the rows, so the consumer after it gets the ones before the long row too,
/// and only those neither of them got fail.
#[nervix_primitives::test]
async fn a_row_its_node_cannot_encode_fails_no_row_that_went_to_a_detached_consumer_first() {
    let (runtime, _, mut consumer) = node_forwarding_to_a_live_owner(small_node()).await;
    let relays = [
        ("orders", AckMode::Detached),
        ("orders_again", AckMode::Attached),
    ];
    let services = orders_consumed_as(&runtime, &relays);
    let mut rows = rows_with_one_too_long(&runtime);
    let mut hand_on = spawn_hand_on(&services, &rows.batch);

    let ended = take_until_it_ends(&runtime, &mut consumer, &mut hand_on).await;

    let refused = ended
        .result
        .expect_err("no delivery carries a row its node cannot encode");
    for (relay, _) in relays {
        assert_carry_every_row_in_order(&sent_to(&ended.taken, relay), TOO_LONG);
    }
    assert_eq!(carried(&refused.rows.batch), numbers(TOO_LONG..WHOLE));
    rows.assert_each_refused(TOO_LONG..WHOLE).await;
    rows.assert_each_answered_once(0..TOO_LONG).await;
    assert_relay_memory_is_back(&runtime).await;
    consumer.stop_with_nothing_more().await;
}

/// A consumer that answers for no row gets every one of them all the same, in several deliveries
/// while the node has no room for the whole batch.
#[nervix_primitives::test]
async fn a_batch_without_room_for_all_of_it_reaches_a_detached_consumer_in_several_deliveries() {
    let (runtime, _, mut consumer) = node_forwarding_to_a_live_owner(node_decoding_little()).await;
    let services = orders_consumed_as(&runtime, &[("orders", AckMode::Detached)]);
    let work = UnfinishedWork::begin(&runtime);
    let mut rows = NumberedRows::new(0..WHOLE);
    let mut hand_on = spawn_hand_on(&services, &rows.batch);

    let arrived = take_everything_beside(work, &runtime, &mut consumer, &mut hand_on).await;

    let deliveries = sent_to(&arrived, "orders");
    assert!(deliveries.len() > 1, "the node had no room for the batch");
    assert_carry_every_row_in_order(&deliveries, WHOLE);
    for delivery in deliveries {
        assert!(!delivery.asks_for_answers);
    }
    rows.assert_each_answered_once(0..WHOLE).await;
    assert_relay_memory_is_back(&runtime).await;
    consumer.stop_with_nothing_more().await;
}

/// The subscribers of the relay on another node get every row once and in order too. Nobody answers
/// for a row a subscription shows.
#[nervix_primitives::test]
async fn a_batch_without_room_for_all_of_it_reaches_another_nodes_subscribers_in_several_deliveries()
 {
    let (runtime, services, mut subscriber) =
        node_forwarding_to_a_live_owner(node_decoding_little()).await;
    let _member = subscribe_elsewhere(&runtime, &subscriber).await;
    let dispatcher = dispatcher_of(&runtime);
    let work = UnfinishedWork::begin(&runtime);
    let rows = NumberedRows::new(0..WHOLE);
    let batch = rows.batch.clone();
    let mut fan_out = spawn(async move {
        let domain = domain("default");
        let relay = named::<RelayName>("orders");
        let nodes = SubscribedNodes {
            domain: &domain,
            relay: &relay,
            channels: services.subscription_channels(
                &batch.key,
                Unit::SINGLE,
                dispatcher.subscription_interests(),
                &domain,
                &relay,
            ),
            executor: dispatcher.executor(),
        };
        dispatcher
            .dispatch_subscription_fanout(&nodes, Unit::SINGLE, &batch, &BTreeSet::new())
            .await;
        Ok(())
    });

    let arrived = take_everything_beside(work, &runtime, &mut subscriber, &mut fan_out).await;

    let deliveries = sent_to(&arrived, "orders");
    assert!(deliveries.len() > 1, "the node had no room for the batch");
    assert_carry_every_row_in_order(&deliveries, WHOLE);
    for delivery in deliveries {
        assert!(!delivery.asks_for_answers);
    }
    assert_relay_memory_is_back(&runtime).await;
    subscriber.stop_with_nothing_more().await;
}

/// A quiesce of the relay adds room for what its owner sends the relay's consumers. The rows that
/// sessions on another node read take none of it, so they go in several deliveries as before.
#[nervix_primitives::test]
async fn a_quiesce_of_the_relay_adds_no_room_for_sessions_on_another_node() {
    let (runtime, _, mut subscriber) =
        node_forwarding_to_a_live_owner(node_decoding_little()).await;
    let _member = subscribe_elsewhere(&runtime, &subscriber).await;
    let services = orders_consumed_by(&runtime, &[]);
    let owner = start_owner(&runtime, &services);
    let _quiesce = quiesce(
        &runtime,
        NodeRef::new(ModelKind::Relay, named::<ModelName>("orders")),
    );
    let work = UnfinishedWork::begin(&runtime);
    let mut rows = NumberedRows::new(0..WHOLE);
    enqueue(&services, &rows.batch).await;
    let mut handed_on = spawn(async move {
        stop_gracefully(owner).await;
        Ok(())
    });

    let arrived = take_everything_beside(work, &runtime, &mut subscriber, &mut handed_on).await;

    let deliveries = sent_to(&arrived, "orders");
    assert!(deliveries.len() > 1, "the node had no room for the batch");
    assert_carry_every_row_in_order(&deliveries, WHOLE);
    rows.assert_each_answered_once(0..WHOLE).await;
    let memory = runtime.executor().data_memory();
    assert_eq!(memory.extra_grants_of(DataExtra::Quiesce), 0);
    assert_relay_memory_is_back(&runtime).await;
    subscriber.stop_with_nothing_more().await;
}

/// The records an error route batches wait for room as the node's own work does, also while a
/// quiesce holds the graph node whose messages failed.
#[nervix_primitives::test]
async fn a_quiesce_of_the_failing_node_adds_no_room_for_the_records_of_its_error_route() {
    let (runtime, services, mut owner) =
        node_forwarding_to_a_live_owner(node_decoding_little()).await;
    let failing = NodeRef::new(ModelKind::Emitter, named::<ModelName>("notifications"));
    let route = test_plan(
        MessageErrorRouteKey {
            domain: domain("default"),
            node: failing.clone(),
            site: ErrorArmsSite::Node,
            arm: ErrorArmPosition::of_index(0),
            action: 0,
            error_relay: named("orders"),
        },
        MessageErrorRouteTarget { services },
        RuntimeFlushPolicy::Each {
            interval: Duration::from_secs(3_600),
            max_batch_size: u64::MAX,
        },
    );
    let worker = runtime.install_message_error_route(&route);
    let mut rows = NumberedRows::new(0..WHOLE);
    for (row, failed) in rows.batch.acks.iter().enumerate() {
        nervix_primitives::task::consume_budget().await;
        let delivery = MessageErrorDelivery {
            batch: NumberedRows::new(row..row + 1).batch.detached(),
            source_acks: vec![failed.attached()],
            work: None,
        };
        runtime
            .buffer_message_error_delivery(runtime.executor(), &route, &worker, delivery)
            .await
            .expect("the route takes the record");
    }
    let _quiesce = quiesce(&runtime, failing);
    let work = UnfinishedWork::begin(&runtime);
    // The teardown has the route send what it buffered.
    let mut flushed = {
        let runtime = runtime.clone();
        spawn(async move {
            let cut = runtime
                .stop_message_error_routes_for_domain(&domain("default"))
                .await;
            assert_eq!(cut, StopCuts::default(), "the route delivers every record");
            Ok(())
        })
    };

    let arrived = take_everything_beside(work, &runtime, &mut owner, &mut flushed).await;

    let deliveries = sent_to(&arrived, "orders");
    assert!(deliveries.len() > 1, "the node had no room for the batch");
    assert_carry_every_row_in_order(&deliveries, WHOLE);
    rows.assert_each_answered_once(0..WHOLE).await;
    let memory = runtime.executor().data_memory();
    assert_eq!(memory.extra_grants_of(DataExtra::Quiesce), 0);
    assert_relay_memory_is_back(&runtime).await;
    owner.stop_with_nothing_more().await;
}

/// The owner's node takes nothing more of the batch once it admitted the first delivery of it. The
/// rows after that delivery come back, and those it took keep what became of them.
#[nervix_primitives::test]
async fn a_delivery_that_fails_after_the_first_gives_back_only_the_rows_the_owner_did_not_admit() {
    let (runtime, services, mut owner) = node_forwarding_to_a_live_owner(small_node()).await;
    let work = UnfinishedWork::begin(&runtime);
    let mut rows = NumberedRows::new(0..WHOLE);
    let mut forward = spawn_forward(&runtime, &services, rows.batch.clone());

    let (first, admitted) = first_delivery(&mut owner, &mut forward).await;
    commit_body_bound(&runtime, &owner, NO_ROW);
    first.admit(&runtime);
    first.acknowledge_all(&runtime);
    let refused = end_of(&mut forward)
        .await
        .expect_err("the owner's node takes no further row");

    assert_eq!(carried(&refused.rows.batch), numbers(admitted.end..WHOLE));
    rows.assert_each_refused(admitted.end..WHOLE).await;
    rows.assert_each_answered_once(admitted).await;
    work.finish().await;
    assert_relay_memory_is_back(&runtime).await;
    owner.stop_with_nothing_more().await;
}

/// A consumer's node takes nothing more of the batch once it admitted the first delivery of it. The
/// rows after that delivery come back to the relay's owner, and no others.
#[nervix_primitives::test]
async fn a_hand_on_that_fails_after_the_first_delivery_refuses_only_the_rows_not_admitted() {
    let (runtime, _, mut consumer) = node_forwarding_to_a_live_owner(small_node()).await;
    let services = orders_consumed_by(&runtime, &["orders"]);
    let work = UnfinishedWork::begin(&runtime);
    let mut rows = NumberedRows::new(0..WHOLE);
    let mut hand_on = spawn_hand_on(&services, &rows.batch);

    let (first, admitted) = first_delivery(&mut consumer, &mut hand_on).await;
    commit_body_bound(&runtime, &consumer, NO_ROW);
    first.admit(&runtime);
    first.acknowledge_all(&runtime);
    let refused = end_of(&mut hand_on)
        .await
        .expect_err("the consumer's node takes no further row");

    assert_eq!(carried(&refused.rows.batch), numbers(admitted.end..WHOLE));
    rows.assert_each_refused(admitted.end..WHOLE).await;
    rows.assert_each_answered_once(admitted).await;
    work.finish().await;
    assert_relay_memory_is_back(&runtime).await;
    consumer.stop_with_nothing_more().await;
}

/// The first of two consumers admitted a delivery and gets nothing more, and the second got nothing
/// at all. The owner fails every row for its source to send again. It would otherwise succeed the
/// rows the first consumer took, and the second would never get them.
#[nervix_primitives::test]
async fn rows_a_later_consumer_never_got_fail_with_the_delivery_that_failed() {
    let (runtime, _, mut consumer) = node_forwarding_to_a_live_owner(small_node()).await;
    let services = orders_consumed_by(&runtime, &["orders", "orders_again"]);
    let work = UnfinishedWork::begin(&runtime);
    let mut rows = NumberedRows::new(0..WHOLE);
    let mut hand_on = spawn_hand_on(&services, &rows.batch);
    for ack in &rows.batch.acks {
        ack.ack_success();
    }

    let (first, _) = first_delivery(&mut consumer, &mut hand_on).await;
    assert_eq!(first.held.payload.relay.as_str(), "orders");
    commit_body_bound(&runtime, &consumer, NO_ROW);
    first.admit(&runtime);
    first.acknowledge_all(&runtime);
    let refused = end_of(&mut hand_on)
        .await
        .expect_err("the first consumer's node takes no further row");

    assert_eq!(carried(&refused.rows.batch), numbers(0..WHOLE));
    rows.assert_each_refused(0..WHOLE).await;
    work.finish().await;
    assert_relay_memory_is_back(&runtime).await;
    consumer.stop_with_nothing_more().await;
}

/// The batch's producer ends while its second delivery waits for its room. The rows after the first
/// delivery fail for their source to send again, and the owner goes on answering for the rows it
/// admitted.
#[nervix_primitives::test]
async fn a_producer_that_ends_between_two_deliveries_fails_only_the_rows_it_has_not_sent() {
    let (runtime, services, mut owner) = node_forwarding_to_a_live_owner(small_node()).await;
    let work = UnfinishedWork::begin(&runtime);
    let mut rows = NumberedRows::new(0..WHOLE);
    let lifetime = CancellationToken::new();
    let mut producer = relay_producer(&runtime, &services, &lifetime);
    let batch = rows.batch.clone();
    let mut forward = spawn(async move { producer.dispatch_boundary(&batch).await });
    let (first, admitted) = first_delivery(&mut owner, &mut forward).await;
    first.admit(&runtime);
    assert_waits(&mut owner, &mut forward).await;

    lifetime.cancel();
    let unsent = end_of(&mut forward)
        .await
        .expect_err("a producer that ended sends nothing more");

    assert_eq!(carried(&unsent.rows.batch), numbers(admitted.end..WHOLE));
    assert!(matches!(
        unsent.cause.current_context(),
        RelayRefusal::ProducerLifetimeEnded
    ));
    rows.assert_each_refused(admitted.end..WHOLE).await;
    first.acknowledge_all(&runtime);
    rows.assert_each_answered_once(admitted).await;
    work.finish().await;
    assert_relay_memory_is_back(&runtime).await;
    owner.stop_with_nothing_more().await;
}

/// The second delivery of the batch still has no room when the batch's bound passes. The rows after
/// the first delivery fail for their source to send again, and the owner goes on answering for the
/// rows it admitted.
#[nervix_primitives::test]
async fn a_batch_without_room_until_its_bound_passes_fails_only_the_rows_it_has_not_sent() {
    let (runtime, services, mut owner) = node_forwarding_to_a_live_owner(small_node()).await;
    let work = UnfinishedWork::begin(&runtime);
    let mut rows = NumberedRows::new(0..WHOLE);
    let mut forward = spawn_forward(&runtime, &services, rows.batch.clone());
    let (first, admitted) = first_delivery(&mut owner, &mut forward).await;
    first.admit(&runtime);
    assert_waits(&mut owner, &mut forward).await;

    let_the_bound_pass(&runtime).await;
    let refused = end_of(&mut forward)
        .await
        .expect_err("a batch waits for its room no longer than its bound");

    assert_eq!(carried(&refused.rows.batch), numbers(admitted.end..WHOLE));
    assert_found_no_room(&refused);
    rows.assert_each_refused(admitted.end..WHOLE).await;
    first.acknowledge_all(&runtime);
    rows.assert_each_answered_once(admitted).await;
    work.finish().await;
    assert_relay_memory_is_back(&runtime).await;
    owner.stop_with_nothing_more().await;
}

/// The second delivery of the batch to a consumer still has no room when the delivery's bound
/// passes. The rows after the first delivery come back to the relay's owner, and no others.
#[nervix_primitives::test]
async fn a_hand_on_without_room_until_its_bound_passes_refuses_only_the_rows_not_sent() {
    let (runtime, _, mut consumer) = node_forwarding_to_a_live_owner(small_node()).await;
    let services = orders_consumed_by(&runtime, &["orders"]);
    let work = UnfinishedWork::begin(&runtime);
    let mut rows = NumberedRows::new(0..WHOLE);
    let mut hand_on = spawn_hand_on(&services, &rows.batch);
    let (first, admitted) = first_delivery(&mut consumer, &mut hand_on).await;
    first.admit(&runtime);
    assert_waits(&mut consumer, &mut hand_on).await;

    let_the_bound_pass(&runtime).await;
    let refused = end_of(&mut hand_on)
        .await
        .expect_err("a batch waits for its room no longer than its bound");

    assert_eq!(carried(&refused.rows.batch), numbers(admitted.end..WHOLE));
    assert_found_no_room(&refused);
    rows.assert_each_refused(admitted.end..WHOLE).await;
    first.acknowledge_all(&runtime);
    rows.assert_each_answered_once(admitted).await;
    work.finish().await;
    assert_relay_memory_is_back(&runtime).await;
    consumer.stop_with_nothing_more().await;
}

/// A forced change takes the consumer away while the second delivery of the batch waits for its
/// room. The rows after the first delivery come back to the relay's owner, and the consumer goes on
/// answering for the rows it admitted.
#[nervix_primitives::test]
async fn a_consumer_taken_away_between_two_deliveries_leaves_only_the_rows_not_sent() {
    let (runtime, _, mut consumer) = node_forwarding_to_a_live_owner(small_node()).await;
    let services = orders_consumed_by(&runtime, &["orders"]);
    let work = UnfinishedWork::begin(&runtime);
    let mut rows = NumberedRows::new(0..WHOLE);
    let mut hand_on = spawn_hand_on(&services, &rows.batch);
    let (first, admitted) = first_delivery(&mut consumer, &mut hand_on).await;
    first.admit(&runtime);
    assert_waits(&mut consumer, &mut hand_on).await;

    services.fence_routing_change(&services.owners.load_full(), &[], &BTreeSet::new());
    let refused = end_of(&mut hand_on)
        .await
        .expect_err("nothing more goes to a consumer that was taken away");

    assert_eq!(carried(&refused.rows.batch), numbers(admitted.end..WHOLE));
    assert!(matches!(
        refused.cause.current_context(),
        RelayRefusal::ChannelLifetimeEnded
    ));
    rows.assert_each_refused(admitted.end..WHOLE).await;
    first.acknowledge_all(&runtime);
    rows.assert_each_answered_once(admitted).await;
    work.finish().await;
    assert_relay_memory_is_back(&runtime).await;
    consumer.stop_with_nothing_more().await;
}

/// A forced change takes a consumer that answers for no row away before the batch had room on its
/// way there. The consumer decides about none of the rows, so none of them fails.
#[nervix_primitives::test]
async fn a_detached_consumer_taken_away_before_it_got_the_batch_fails_no_row() {
    let (runtime, _, mut consumer) = node_forwarding_to_a_live_owner(small_node()).await;
    let services = orders_consumed_as(&runtime, &[("orders", AckMode::Detached)]);
    let occupied = take_all_that_is_free(&runtime);
    let mut rows = NumberedRows::new(0..WHOLE);
    let mut hand_on = spawn_hand_on(&services, &rows.batch);
    assert_waits(&mut consumer, &mut hand_on).await;

    services.fence_routing_change(&services.owners.load_full(), &[], &BTreeSet::new());
    end_of(&mut hand_on)
        .await
        .expect("a consumer that answers for no row refuses none");

    rows.assert_each_answered_once(0..WHOLE).await;
    drop(occupied);
    assert_relay_memory_is_back(&runtime).await;
    consumer.stop_with_nothing_more().await;
}

/// The batch finds no room on its way to a consumer that answers for no row until that delivery's
/// bound passes. The consumer after it has a delivery with a bound of its own, so it gets every row
/// once there is room, and no row fails for the consumer that got none.
#[nervix_primitives::test]
async fn a_consumer_gets_every_row_after_a_detached_one_found_no_room_for_any() {
    let (runtime, _, mut consumer) = node_forwarding_to_a_live_owner(small_node()).await;
    let relays = [
        ("orders", AckMode::Detached),
        ("orders_again", AckMode::Attached),
    ];
    let services = orders_consumed_as(&runtime, &relays);
    let occupied = take_all_that_is_free(&runtime);
    let mut rows = NumberedRows::new(0..WHOLE);
    let mut hand_on = spawn_hand_on(&services, &rows.batch);
    assert_waits(&mut consumer, &mut hand_on).await;

    let_the_bound_pass(&runtime).await;
    drop(occupied);
    let arrived = take_everything(&runtime, &mut consumer, &mut hand_on).await;

    assert!(sent_to(&arrived, "orders").is_empty());
    assert_carry_every_row_in_order(&sent_to(&arrived, "orders_again"), WHOLE);
    rows.assert_each_answered_once(0..WHOLE).await;
    assert_relay_memory_is_back(&runtime).await;
    consumer.stop_with_nothing_more().await;
}

/// A change moves the relay's unit while the second delivery of the batch waits for its room. The
/// delivery lets the change pass, and the rows after the first delivery go to the unit's new owner,
/// once. The former owner goes on answering for the rows it admitted.
#[nervix_primitives::test]
async fn rows_that_wait_for_their_room_follow_their_unit_to_its_new_owner() {
    let (runtime, services, mut former) = node_forwarding_to_a_live_owner(small_node()).await;
    let work = UnfinishedWork::begin(&runtime);
    let mut rows = NumberedRows::new(0..WHOLE);
    let mut forward = spawn_forward(&runtime, &services, rows.batch.clone());
    let (first, admitted) = first_delivery(&mut former, &mut forward).await;
    first.admit(&runtime);
    assert_waits(&mut former, &mut forward).await;

    let mut installation = FailoverInstallation::begin(&services);
    installation
        .wait_quiescent("a delivery that waits for its room lets a route change pass")
        .await;
    let mut new_owner = installation.complete(&runtime, &services);
    assert_consumes_the_rest(&mut new_owner.consumer, admitted.end..WHOLE).await;
    end_of(&mut forward)
        .await
        .expect("the unit's new owner took the rest");

    first.acknowledge_all(&runtime);
    rows.assert_each_answered_once(0..WHOLE).await;
    new_owner
        .assert_receives_nothing_more("the rest reaches the new owner's consumer once")
        .await;
    work.finish().await;
    assert_relay_memory_is_back(&runtime).await;
    new_owner.stop().await;
    former.stop_with_nothing_more().await;
}
