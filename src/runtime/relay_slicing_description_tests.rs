//! Relay batches with more rows than one of their two nodes describes in one message or than their
//! receiver has relay memory to follow, or with more data than their receiver decodes at once.
//!
//! Layer: test harness.
//!
//! - **Owns.** Focused tests that such a batch reaches its receiver in parts, whichever of the two
//!   nodes has the smaller limit: every row once and in order, on contiguous positions of its
//!   channel, with its own acknowledgement. A part of a batch with lists is as long as the lists of
//!   its own rows allow, and a part for a receiver that follows few rows at once is as long as that
//!   allows, however long one of its rows is. A single row no part can make smaller fails with an
//!   error that names the node whose limit it met, and gives its position back. A refusal for size
//!   leads to parts even when an earlier send of the batch failed before it asked anybody. When the
//!   earlier send reached the receiver and its answer was lost, the sender first learns what became
//!   of it: rows the receiver admitted are not sent again, and the parts of others follow behind it.
//! - **Depends on.** Production relay slicing and remote dispatch over authenticated loopback
//!   transports, and the runtime test fixtures.
//! - **Must not know.** Relay graphs, placement or connector behavior.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{future::Future, net::SocketAddr, pin::pin, time::Duration};

use arrow_array::RecordBatch;
use nervix_execution::{DataLimits, ExecutionConfig, Executor, OperationLimits};
use nervix_interconnect::{
    ConnectionDirection, Envelope, IncomingEnvelopes, PoolClass, ReceivedEnvelope,
    RelayAdmissionDecision, RelayGrantRefusal, RelayMessagePosition, RelayPayloadRoute, Transport,
    TransportOptions,
};
use nervix_models::{
    NodeEndpoint, ParseAsType, RemoteAckOutcome, RemoteAckRegistration, RemoteAckTiming,
    RemoteBranchKey, RemoteRuntimeField, RemoteRuntimeValue, Unit,
};
use nervix_primitives::{
    net::{TcpListener, TcpStream},
    sync::{StdArc, watch},
    task::{AbortOnDropHandle, JoinSet, spawn},
    time::{sleep, timeout},
};
use ubyte::ByteUnit;

use super::*;
use crate::{
    application::test_fixtures::{TestCertificateAuthority, test_teardown_ceiling},
    runtime::{
        Runtime,
        record_metadata::RecordMetadataColumns,
        relay_boundary::{RelayDeliveryChannel, RelayOutboundSlot},
        relay_delivery_charge::{DeliveryCourse, DeliveryPreparation, PreparedDelivery},
        test_fixtures::{
            attach_loopback_cluster_over, commit_relay_batch_bound, named, test_schema,
        },
    },
    runtime_ack::AckSet,
    runtime_schema::RuntimeValue,
};

/// Scheduler-independent hang guard for event-driven observations.
const HANG_GUARD: Duration = Duration::from_secs(30);

/// What the node with the smaller limit allows one message, and one batch's body.
const SMALL_LIMIT: ByteUnit = ByteUnit::Kibibyte(16);

/// Rows whose values take half of [`SMALL_LIMIT`] and whose descriptions take almost three times
/// that limit, so only the descriptions decide how the batch travels.
const ROWS: usize = 1000;

/// The longest part of [`ROWS`] rows, halved from the whole batch, whose description fits
/// [`SMALL_LIMIT`].
const PART_ROWS: usize = 250;

/// How many rows a batch of [`rows_with_lists`] has.
const LIST_ROWS: usize = 64;

/// How many numbers each of these rows lists. A row takes a little more than 1 KiB with them.
const LISTED: usize = 128;

/// The longest part of [`LIST_ROWS`] rows, halved from the whole batch, whose lists fit
/// [`SMALL_LIMIT`].
const LIST_PART_ROWS: usize = 8;

/// Where the long row of [`rows_with_one_long_row`] lies among the short ones.
const LONG_ROW: i64 = 600;

/// How long that row's note is: far longer than everything else the batch carries.
const LONG_NOTE: usize = 40 * 1024;

/// The longest part of [`ROWS`] rows, halved from the whole batch, whose acknowledgements
/// [`node_following_few_rows`] has room to follow.
const FOLLOWED_ROWS: usize = 250;

/// A node with `limits` for its operations and otherwise default capacities.
fn node_limited_to(limits: OperationLimits) -> Executor {
    Executor::new(ExecutionConfig {
        limits,
        ..ExecutionConfig::default()
    })
    .expect("a smaller relay operation fits the default budgets")
}

/// A node with [`SMALL_LIMIT`] for one message and one batch's body.
fn small_node() -> Executor {
    node_limited_to(OperationLimits {
        relay_encoded_bytes: SMALL_LIMIT,
        ..OperationLimits::default()
    })
}

/// A node that describes and decodes [`ROWS`] rows at once, and whose relay memory has no room to
/// follow the acknowledgements of half of them.
fn node_following_few_rows() -> Executor {
    let defaults = ExecutionConfig::default();
    Executor::new(ExecutionConfig {
        data: DataLimits {
            data: ByteUnit::Kibibyte(512),
            ..defaults.data
        },
        limits: OperationLimits {
            relay_encoded_bytes: ByteUnit::Kibibyte(96),
            relay_decoded_bytes: ByteUnit::Kibibyte(96),
            relay_scratch_bytes: ByteUnit::Kibibyte(32),
            ..defaults.limits
        },
        ..defaults
    })
    .expect("Data holds two of the smaller relay operations")
}

/// `rows` rows that each carry their own number.
fn numbered_rows(rows: usize) -> RuntimeRecordBatch {
    let numbers = 0..i64::try_from(rows).expect("a test batch's rows fit i64");
    test_schema(&[("number", ParseAsType::I64)])
        .batch_from_test_rows(
            numbers.map(|number| [("number".to_string(), RuntimeValue::I64(number))]),
        )
        .expect("batch should build")
}

/// [`LIST_ROWS`] rows that each carry their own number and [`LISTED`] numbers no other row lists.
fn rows_with_lists() -> RuntimeRecordBatch {
    let listed = 0..i64::try_from(LIST_ROWS * LISTED).expect("a test batch's numbers fit i64");
    let listed = listed.map(RuntimeValue::I64).collect::<Vec<_>>();
    let mut rows = Vec::with_capacity(LIST_ROWS);
    for (number, list) in (0_i64..).zip(listed.chunks(LISTED)) {
        rows.push([
            ("number".to_string(), RuntimeValue::I64(number)),
            ("history".to_string(), RuntimeValue::Vec(list.to_vec())),
        ]);
    }
    let history = ParseAsType::Vec {
        element: Box::new(ParseAsType::I64),
    };
    test_schema(&[("number", ParseAsType::I64), ("history", history)])
        .batch_from_test_rows(rows)
        .expect("batch should build")
}

/// [`ROWS`] rows that each carry their own number and a note, which is empty in every row but
/// [`LONG_ROW`].
fn rows_with_one_long_row() -> RuntimeRecordBatch {
    let numbers = 0..i64::try_from(ROWS).expect("a test batch's rows fit i64");
    let mut rows = Vec::with_capacity(ROWS);
    for number in numbers {
        let letters = if number == LONG_ROW { LONG_NOTE } else { 0 };
        rows.push([
            ("number".to_string(), RuntimeValue::I64(number)),
            (
                "note".to_string(),
                RuntimeValue::String("x".repeat(letters)),
            ),
        ]);
    }
    test_schema(&[("number", ParseAsType::I64), ("note", ParseAsType::String)])
        .batch_from_test_rows(rows)
        .expect("batch should build")
}

/// The key of a branch whose one field takes `bytes`.
fn branch_key_of(bytes: usize) -> RemoteBranchKey {
    RemoteBranchKey::Direct(Box::new([RemoteRuntimeField {
        name: "device".to_string(),
        value: RemoteRuntimeValue::String("d".repeat(bytes)),
    }]))
}

/// One part of a batch, as its receiver admitted it.
#[derive(Debug, PartialEq)]
struct AdmittedPart {
    /// The position the part took on its channel.
    sequence: u64,
    /// Where the part's first row lies among the positions of the whole batch.
    first: RelayPayloadRoute,
    /// The number of every row the part describes, which is also when the row was ingested.
    described: Vec<i64>,
    /// The rows the part's body carries.
    carried: RecordBatch,
    /// The acknowledgement registered for every row the part describes.
    acknowledgements: Vec<Option<u64>>,
}

/// How one delivery ended, every part its receiver admitted, in the order they arrived, and the
/// records of its rows when it reported their acknowledgements.
struct Delivered {
    outcome: Result<(), Report<RemoteDispatchError>>,
    parts: Vec<AdmittedPart>,
    records: Option<PendingRemoteAckDelivery>,
}

/// A node that sends relay batches on one channel, and the node it sends them to.
struct TwoNodes {
    runtime: Runtime,
    dispatcher: StdArc<RemoteDispatcher>,
    sender: Transport,
    /// What the sending node's application receives: how its deliveries ended.
    outcomes: IncomingEnvelopes,
    receiver: Transport,
    received: IncomingEnvelopes,
    slot: RelayOutboundSlot,
}

impl TwoNodes {
    /// Connects a node that sends with the capacities of `sending` and under `options` to one that
    /// receives with the capacities of `receiving`.
    async fn connect(sending: Executor, options: TransportOptions, receiving: Executor) -> Self {
        let authority = TestCertificateAuthority::generate();
        let loopback = SocketAddr::from(([127, 0, 0, 1], 0));
        let sending_node = named::<ClusterNodeName>("node-1");
        let receiving_node = named::<ClusterNodeName>("node-2");
        let (sender, outcomes) = authority
            .interconnect_at("test", &sending_node, loopback, options, sending)
            .await;
        let (receiver, received) = authority
            .interconnect_at(
                "test",
                &receiving_node,
                loopback,
                TransportOptions::default(),
                receiving,
            )
            .await;
        sender.register_outbound_target(
            receiving_node.clone(),
            NodeEndpoint::from(receiver.local_addr()),
        );
        receiver.register_outbound_target(
            sending_node.clone(),
            NodeEndpoint::from(sender.local_addr()),
        );
        let runtime = Runtime::default();
        attach_loopback_cluster_over(&runtime, &sending_node, sender.clone()).await;
        let dispatcher = runtime
            .inner
            .remote_dispatcher
            .load_full()
            .expect("attached dispatcher");
        Self {
            runtime,
            dispatcher,
            sender,
            outcomes,
            receiver,
            received,
            slot: RelayOutboundSlot::new(),
        }
    }

    /// The course of a delivery to the receiver on `slot`, bounded as the dispatcher bounds one.
    fn course<'a>(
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

    /// The next delivery on `slot`, prepared as the dispatcher prepares one: every row of
    /// `outbound` under `key`, reporting the acknowledgements of `shares` when given.
    async fn prepare(
        &self,
        slot: &RelayOutboundSlot,
        outbound: &mut OutboundRelayBody<'_>,
        key: RemoteBranchKey,
        shares: Option<Vec<AckSet>>,
    ) -> PreparedDelivery {
        let rows = outbound.rows().batch().num_rows();
        let numbers = 0..i64::try_from(rows).expect("a test batch's rows fit i64");
        let ingested = numbers.collect::<Vec<_>>();
        let node = self.receiver.node_id().clone();
        let course = Self::course(&self.dispatcher, &node, slot);
        let payload_of = |_rows, encoded: EncodedRelayBody, acks, delivery| RelayPayload {
            ack_timing: course.timing,
            decoded_bytes: encoded.decoded_bytes,
            delivery,
            route: RelayPayloadRoute::Routed(Box::new(nervix_interconnect::RoutedRelayBatch {
                first: RelayMessagePosition::new([1; 16], 0),
                readers: Vec::new(),
                sessions: nervix_interconnect::RoutedSessions::Served,
            })),
            domain: named("default"),
            relay: named("orders"),
            unit: Unit::SINGLE,
            branch: nervix_interconnect::RelayPayloadBranch::new(key.clone(), None),
            batch_ipc: encoded.batch_ipc,
            metadata: RecordMetadataColumns::from_nanos(ingested.clone(), ingested.clone())
                .to_remote(),
            acks,
            admission: None,
        };
        match self
            .dispatcher
            .prepare_delivery(course, outbound, shares, &payload_of)
            .await
        {
            DeliveryPreparation::Prepared(prepared) => *prepared,
            DeliveryPreparation::Cancelled { .. } => panic!("the test's channel stays open"),
            DeliveryPreparation::TooMuchAtOnce { .. } => {
                panic!("an idle relay budget has room for the whole batch, which is short")
            }
            DeliveryPreparation::Failed { failure, .. } => {
                panic!("an idle relay budget prepares the batch: {failure:#}")
            }
        }
    }

    /// Delivers the rows of `batch` under `key`, reporting the acknowledgements of `shares` when
    /// given, while the receiver admits every part it gets.
    async fn deliver(
        &mut self,
        batch: &RuntimeRecordBatch,
        key: RemoteBranchKey,
        shares: Option<Vec<AckSet>>,
    ) -> Delivered {
        let mut outbound = OutboundRelayBody::new(batch);
        let node = self.receiver.node_id().clone();
        let _gate = self
            .slot
            .lock_for_delivery()
            .await
            .expect("the channel stays open");
        let PreparedDelivery {
            payload,
            mut records,
            mut question,
            ..
        } = self.prepare(&self.slot, &mut outbound, key, shares).await;
        let course = Self::course(&self.dispatcher, &node, &self.slot);
        let sending = self.dispatcher.dispatch_sliced_relay_payload(
            course,
            payload,
            &mut outbound,
            &mut question,
            records.as_mut(),
        );
        let arriving = while_outcomes_arrive(&self.runtime, &mut self.outcomes, sending);
        let mut delivered = delivered_to(&self.receiver, &mut self.received, arriving).await;
        delivered.records = records;
        delivered
    }

    /// Tells the sending node that the receiver's committed record takes no batch whose body is
    /// longer than `relay_batch_bytes`.
    fn commit_batch_bound(&self, relay_batch_bytes: u64) {
        commit_relay_batch_bound(&self.sender, &self.receiver, relay_batch_bytes);
    }

    /// How many grants the receiver refused because they were for too many rows at once.
    fn refused_descriptions(&self) -> u64 {
        let refusals = self.receiver.snapshot().counters.relay_grant_refusals;
        refusals[ConnectionDirection::Inbound.index()][RelayGrantRefusal::RowDescriptions.index()]
    }

    async fn stop(self) {
        self.receiver.shutdown(test_teardown_ceiling()).await;
        self.runtime.shutdown().await;
    }
}

/// Waits for `delivery` while the sending node's application gives each outcome its receiver returns
/// to the delivery it belongs to.
async fn while_outcomes_arrive<T>(
    runtime: &Runtime,
    outcomes: &mut IncomingEnvelopes,
    delivery: impl Future<Output = T>,
) -> T {
    let mut delivery = pin!(delivery);
    loop {
        nervix_primitives::task::consume_budget().await;
        nervix_primitives::select! {
            biased;
            delivered = &mut delivery => return delivered,
            Some(outcome) = outcomes.recv() => {
                if let Envelope::Ack(resolution) = outcome.envelope {
                    runtime.handle_remote_ack_resolution(resolution);
                }
            }
        }
    }
}

/// Drives `sending` to its end while `receiver` admits every part it gets.
async fn delivered_to(
    receiver: &Transport,
    received: &mut IncomingEnvelopes,
    sending: impl Future<Output = Result<(), Report<RemoteDispatchError>>>,
) -> Delivered {
    let mut parts = Vec::new();
    let outcome = timeout(HANG_GUARD, async {
        nervix_primitives::select! {
            biased;
            outcome = sending => outcome,
            () = admit_arriving(receiver, received, &mut parts) => {
                panic!("the receiver runs until the test stops it")
            }
        }
    })
    .await
    .expect("a delivery to a live node that takes every part ends");
    Delivered {
        outcome,
        parts,
        records: None,
    }
}

/// Admits every part that arrives at `receiver`, for as long as it runs.
async fn admit_arriving(
    receiver: &Transport,
    received: &mut IncomingEnvelopes,
    parts: &mut Vec<AdmittedPart>,
) {
    while let Some(part) = received.recv().await {
        nervix_primitives::task::consume_budget().await;
        admit(receiver, part, parts).await;
    }
}

/// Admits `part` and returns the outcome to its sender, as the receiving node's application does.
/// What the part carried is in `parts` before its sender hears of the admission.
async fn admit(receiver: &Transport, part: ReceivedEnvelope, parts: &mut Vec<AdmittedPart>) {
    let Envelope::RelayPayload(payload) = part.envelope else {
        panic!("only relay batches reach the receiver's application");
    };
    // The receiver's relay memory holds the body, and decoding waits for more of the same memory.
    // Another node's memory decodes it.
    let rows = RuntimeRecordBatch::decode_arrow_ipc(&Executor::default(), payload.batch_ipc)
        .await
        .expect("the part's body decodes");
    let mut described = Vec::with_capacity(payload.metadata.len());
    for row in &payload.metadata {
        assert_eq!(
            row.ingested_at_low_watermark, row.ingested_at_high_watermark,
            "a row was ingested at one instant"
        );
        described.push(row.ingested_at_high_watermark.unix_nanos());
    }
    parts.push(AdmittedPart {
        sequence: payload.delivery.sequence,
        first: payload.route,
        described,
        carried: rows.batch().clone(),
        acknowledgements: registered_acknowledgements(&payload.acks),
    });
    let admission = part
        .relay_admission
        .expect("a relay batch arrives with its admission");
    assert_eq!(admission.admit(), RelayAdmissionDecision::Admitted);
    let registration = payload
        .admission
        .expect("a relay batch carries its admission registration");
    receiver
        .send(
            &part.peer_node_id,
            Envelope::Ack(registration.resolution(RemoteAckOutcome::Ack)),
        )
        .await
        .expect("the admission outcome reaches the sender");
}

/// The identity of the acknowledgement registered for each row.
fn registered_acknowledgements(rows: &[Option<RemoteAckRegistration>]) -> Vec<Option<u64>> {
    let mut registered = Vec::with_capacity(rows.len());
    for row in rows {
        registered.push(row.as_ref().map(|registration| registration.ack_id));
    }
    registered
}

/// Asserts that `parts` hold every row of `batch` once and in order, `part_rows` in each part, on
/// contiguous positions of the channel from `position` on, each row with its own of `acks`.
fn assert_every_row_arrived_once(
    parts: &[AdmittedPart],
    batch: &RuntimeRecordBatch,
    position: u64,
    part_rows: usize,
    acks: &[Option<u64>],
) {
    let rows = i64::try_from(acks.len()).expect("a test batch's rows fit i64");
    let numbers = (0..rows).collect::<Vec<_>>();
    let mut expected = Vec::new();
    for (index, rows) in numbers.chunks(part_rows).enumerate() {
        let first = index * part_rows;
        let offset = u64::try_from(first).expect("a row's place fits u64");
        expected.push(AdmittedPart {
            sequence: position + u64::try_from(index).expect("a part's place fits u64"),
            first: RelayPayloadRoute::Routed(Box::new(nervix_interconnect::RoutedRelayBatch {
                first: RelayMessagePosition::new([1; 16], offset),
                readers: Vec::new(),
                sessions: nervix_interconnect::RoutedSessions::Served,
            })),
            described: rows.to_vec(),
            carried: batch.batch().slice(first, rows.len()),
            acknowledgements: acks[first..first + rows.len()].to_vec(),
        });
    }
    assert_eq!(parts, expected);
}

/// A node that cannot describe every row of a batch in one message sends the batch in parts it can
/// describe. It asks its receiver for nothing before, so no refusal reaches either node, and the
/// first part takes the first position of the channel.
#[nervix_primitives::test]
async fn a_batch_its_sender_cannot_describe_at_once_arrives_in_parts() {
    let mut nodes = TwoNodes::connect(
        small_node(),
        TransportOptions::default(),
        Executor::default(),
    )
    .await;
    let batch = numbered_rows(ROWS);

    let delivered = nodes
        .deliver(&batch, RemoteBranchKey::Unparametrized, None)
        .await;

    delivered.outcome.expect("the receiver admits every part");
    assert_every_row_arrived_once(&delivered.parts, &batch, 0, PART_ROWS, &vec![None; ROWS]);
    assert_eq!(nodes.refused_descriptions(), 0);
    nodes.stop().await;
}

/// A receiver that will not read about every row of a batch in one message refuses the batch, and
/// its sender goes on in parts the receiver takes. Every row arrives with its own acknowledgement,
/// which the sender follows from the admission of the row's part on.
#[nervix_primitives::test]
async fn a_batch_its_receiver_will_not_read_about_at_once_arrives_in_parts() {
    let mut nodes = TwoNodes::connect(
        Executor::default(),
        TransportOptions::default(),
        small_node(),
    )
    .await;
    let mut acks = Vec::with_capacity(ROWS);
    let mut completions = Vec::with_capacity(ROWS);
    for _ in 0..ROWS {
        let (ack, completion) = AckSet::root();
        acks.push(ack);
        completions.push(completion);
    }
    let batch = numbered_rows(ROWS);

    let Delivered {
        outcome,
        parts,
        records,
    } = nodes
        .deliver(&batch, RemoteBranchKey::Unparametrized, Some(acks))
        .await;

    let acknowledgements = records.expect("the delivery stores the records of every row");
    let registered = registered_acknowledgements(acknowledgements.registrations());
    assert!(registered.iter().all(Option::is_some));
    outcome.expect("the receiver admits every part");
    assert_every_row_arrived_once(&parts, &batch, 0, PART_ROWS, &registered);
    assert_eq!(acknowledgements.admitted_rows(), ROWS);
    assert_eq!(
        nodes.refused_descriptions(),
        2,
        "the receiver refuses the whole batch and its half, and reads about every part after that"
    );
    drop(acknowledgements);
    drop(completions);
    nodes.stop().await;
}

/// A receiver decodes only so much data at once. A batch whose lists decode into more goes on in
/// parts, and each part is judged by the lists of its own rows, however many lists the batch it is
/// cut from holds. So the parts are as long as the receiver has room for, and every row arrives
/// with its own list.
#[nervix_primitives::test]
async fn a_batch_with_lists_its_receiver_cannot_decode_at_once_arrives_in_parts() {
    let receiving = node_limited_to(OperationLimits {
        relay_decoded_bytes: SMALL_LIMIT,
        ..OperationLimits::default()
    });
    let options = TransportOptions::default();
    let mut nodes = TwoNodes::connect(Executor::default(), options, receiving).await;
    let batch = rows_with_lists();

    let delivered = nodes
        .deliver(&batch, RemoteBranchKey::Unparametrized, None)
        .await;

    delivered.outcome.expect("the receiver admits every part");
    let acks = [None; LIST_ROWS];
    assert_every_row_arrived_once(&delivered.parts, &batch, 0, LIST_PART_ROWS, &acks);
    nodes.stop().await;
}

/// A receiver follows the acknowledgement of every row it takes in, and has room for only so many.
/// It asks for a batch with more rows in parts of fewer rows, and says nothing about how much a part
/// may carry. So a row that is longer than all the others together arrives too, in a part beside
/// short rows, and so does every row after it.
#[nervix_primitives::test]
async fn a_batch_with_one_long_row_and_more_rows_than_its_receiver_follows_arrives_in_parts() {
    let options = TransportOptions::default();
    let receiving = node_following_few_rows();
    let mut nodes = TwoNodes::connect(Executor::default(), options, receiving).await;
    let (acks, completions): (Vec<_>, Vec<_>) = (0..ROWS).map(|_| AckSet::root()).unzip();
    let batch = rows_with_one_long_row();

    let Delivered {
        outcome,
        parts,
        records,
    } = nodes
        .deliver(&batch, RemoteBranchKey::Unparametrized, Some(acks))
        .await;

    outcome.expect("the receiver admits every part");
    let acknowledgements = records.expect("the delivery stores the records of every row");
    let registered = registered_acknowledgements(acknowledgements.registrations());
    assert_every_row_arrived_once(&parts, &batch, 0, FOLLOWED_ROWS, &registered);
    assert_eq!(
        nodes.refused_descriptions(),
        2,
        "the receiver refuses the whole batch and its half, and follows the rows of every part \
         after that"
    );
    drop(acknowledgements);
    drop(completions);
    nodes.stop().await;
}

/// Describing a row also names the branch it belongs to, so one row under a very long key can take
/// more than a small node allows one message. No part of the batch is smaller, so the delivery
/// fails with an error that names `limited_by`, the node whose limit it met. Nothing of it reached
/// the receiver, and the channel's next batch takes its position.
async fn assert_a_row_too_long_to_describe_fails(
    sending: Executor,
    receiving: Executor,
    limited_by: ClusterNodeName,
) {
    let mut nodes = TwoNodes::connect(sending, TransportOptions::default(), receiving).await;
    let one_message: usize = SMALL_LIMIT.as_u64().arch_into();
    let long_key = branch_key_of(2 * one_message);
    let batch = numbered_rows(4);

    let refused = nodes.deliver(&batch, long_key, None).await;

    let error = refused
        .outcome
        .expect_err("a single row under the key outgrows the limit");
    let RemoteDispatchError::RowAboveDescriptionLimit {
        target,
        limited_by: named_by_the_error,
    } = error.current_context()
    else {
        panic!("the error says that one row is too long to describe: {error:?}");
    };
    assert_eq!(target, nodes.receiver.node_id());
    assert_eq!(*named_by_the_error, limited_by);
    assert!(refused.parts.is_empty());

    let next = nodes.deliver(&batch, branch_key_of(8), None).await;
    next.outcome
        .expect("a batch under a short key is described at once");
    let [part] = next.parts.as_slice() else {
        panic!("the batch arrives whole, not as {:?}", next.parts);
    };
    assert_eq!(part.sequence, 0, "the refused rows used no position");
    assert_eq!(part.carried, *batch.batch());
    nodes.stop().await;
}

#[nervix_primitives::test]
async fn a_row_its_sender_cannot_describe_fails_naming_the_sender() {
    assert_a_row_too_long_to_describe_fails(small_node(), Executor::default(), named("node-1"))
        .await;
}

#[nervix_primitives::test]
async fn a_row_its_receiver_will_not_read_about_fails_naming_the_receiver() {
    assert_a_row_too_long_to_describe_fails(Executor::default(), small_node(), named("node-2"))
        .await;
}

/// A node keeps a bounded table of the deliveries it has under way with one peer. A send that finds
/// no place in it fails before it asks the receiver for anything and is tried again. It leaves
/// nothing to resolve there, so when the receiver's committed bounds turn out too small for the
/// batch meanwhile, the batch still goes on in parts.
#[nervix_primitives::test]
async fn a_batch_too_large_after_a_send_that_asked_nobody_arrives_in_parts() {
    // The table holds two deliveries for each place in the node's application queue.
    let options = TransportOptions {
        incoming_queue_capacity: 1,
        ..TransportOptions::default()
    };
    let mut nodes = TwoNodes::connect(Executor::default(), options, Executor::default()).await;
    let node = nodes.receiver.node_id().clone();
    let timing = RemoteAckTiming::default();
    let deadline = nodes.dispatcher.delivery_deadline(timing);

    let delivered = {
        // Two deliveries on channels of their own, received and not decided, fill the table.
        let one_row = numbered_rows(1);
        let slots = [RelayOutboundSlot::new(), RelayOutboundSlot::new()];
        let mut occupying = Vec::new();
        for slot in &slots {
            let mut outbound = OutboundRelayBody::new(&one_row);
            let key = RemoteBranchKey::Unparametrized;
            let PreparedDelivery {
                mut payload,
                mut question,
                ..
            } = nodes.prepare(slot, &mut outbound, key, None).await;
            let dispatcher = &nodes.dispatcher;
            let node = &node;
            occupying.push(async move {
                dispatcher
                    .dispatch_admitted_relay_payload(
                        node,
                        &mut payload,
                        &mut question,
                        RelayDeliveryChannel::new(slot, None, dispatcher.executor()),
                        deadline,
                    )
                    .await
            });
        }
        let mut occupying = pin!(futures_util::future::try_join_all(occupying));
        let mut undecided = Vec::new();
        timeout(HANG_GUARD, async {
            while undecided.len() < slots.len() {
                nervix_primitives::task::consume_budget().await;
                nervix_primitives::select! {
                    biased;
                    ended = &mut occupying => {
                        panic!("no delivery ends undecided: {:?}", ended.err());
                    }
                    Some(received) = nodes.received.recv() => undecided.push(received),
                }
            }
        })
        .await
        .expect("the receiver takes both deliveries");

        let batch = numbered_rows(ROWS);
        let mut outbound = OutboundRelayBody::new(&batch);
        let key = RemoteBranchKey::Unparametrized;
        let PreparedDelivery {
            payload,
            mut question,
            ..
        } = nodes.prepare(&nodes.slot, &mut outbound, key, None).await;
        let whole_bytes: u64 = payload.batch_ipc.len().arch_into();
        let mut sending = pin!(nodes.dispatcher.dispatch_sliced_relay_payload(
            TwoNodes::course(&nodes.dispatcher, &node, &nodes.slot),
            payload,
            &mut outbound,
            &mut question,
            None,
        ));
        // A send holds a stream of the relay pool from its first step until it ends. The two
        // undecided deliveries were answered and hold none, so no stream is held once the batch's
        // first send failed.
        timeout(HANG_GUARD, async {
            loop {
                nervix_primitives::task::consume_budget().await;
                nervix_primitives::select! {
                    biased;
                    ended = &mut occupying => {
                        panic!("no delivery ends undecided: {:?}", ended.err());
                    }
                    ended = &mut sending => panic!("the batch finds no place: {ended:?}"),
                    () = sleep(Duration::from_millis(1)) => {}
                }
                let leased = nodes.sender.snapshot().leased_streams;
                if leased[PoolClass::Relay.index()] == 0 {
                    return;
                }
            }
        })
        .await
        .expect("the batch's first send ends without a place in the table");
        assert!(
            nodes.received.try_recv().is_err(),
            "nothing of the batch reached the receiver"
        );

        // The receiver's committed record now names a bound that half of the batch fits.
        nodes.commit_batch_bound(whole_bytes * 3 / 4);

        let mut occupied = Vec::new();
        let mut parts = Vec::new();
        let receiving = async {
            for received in undecided {
                admit(&nodes.receiver, received, &mut occupied).await;
            }
            admit_arriving(&nodes.receiver, &mut nodes.received, &mut parts).await;
        };
        let deliveries = async { tokio::join!(&mut occupying, &mut sending) };
        let (ended, outcome) = timeout(HANG_GUARD, async {
            nervix_primitives::select! {
                biased;
                ended = while_outcomes_arrive(&nodes.runtime, &mut nodes.outcomes, deliveries) => {
                    ended
                }
                () = receiving => panic!("the receiver runs until the test stops it"),
            }
        })
        .await
        .expect("a delivery to a live node that takes every part ends");
        ended.expect("the receiver admitted both deliveries");
        Delivered {
            outcome,
            parts,
            records: None,
        }
    };

    delivered.outcome.expect("the receiver admits every part");
    let batch = numbered_rows(ROWS);
    assert_every_row_arrived_once(&delivered.parts, &batch, 0, ROWS / 2, &vec![None; ROWS]);
    nodes.stop().await;
}

/// The network between a sender and one node. It passes everything on until it is cut, which loses
/// what is on its way. The connections made after that pass again.
struct Network {
    entry: SocketAddr,
    cuts: watch::Sender<u64>,
    _passing: AbortOnDropHandle<()>,
}

impl Network {
    async fn to(node: SocketAddr) -> Self {
        let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
            .await
            .expect("loopback has a free port");
        let entry = listener
            .local_addr()
            .expect("a bound listener has an address");
        let cuts = watch::Sender::new(0);
        let cut_connections = cuts.clone();
        let passing = spawn(async move {
            let mut connections = JoinSet::new();
            loop {
                nervix_primitives::task::consume_budget().await;
                let (mut near, _) = listener
                    .accept()
                    .await
                    .expect("a loopback listener accepts connections");
                let mut cut = cut_connections.subscribe();
                connections.spawn(async move {
                    let connection = async {
                        let mut far = TcpStream::connect(node).await?;
                        tokio::io::copy_bidirectional(&mut near, &mut far).await
                    };
                    nervix_primitives::select! {
                        biased;
                        _ = cut.changed() => {}
                        _ = connection => {}
                    }
                });
            }
        });
        Self {
            entry,
            cuts,
            _passing: AbortOnDropHandle::new(passing),
        }
    }

    fn cut(&self) {
        self.cuts.send_modify(|cuts| *cuts += 1);
    }
}

/// What the receiving node's application did with a batch by the time the batch's sender asks.
#[derive(Debug, Clone, Copy)]
enum Application {
    Admitted,
    Undecided,
}

/// Delivers [`ROWS`] rows whose body reaches the receiver while the receiver's answer to it is
/// lost. Before the batch is sent again, the receiver's committed record names a bound that only
/// half of the batch fits.
async fn deliver_while_the_answer_is_lost(application: Application) -> Delivered {
    let mut nodes = TwoNodes::connect(
        Executor::default(),
        TransportOptions::default(),
        Executor::default(),
    )
    .await;
    let node = nodes.receiver.node_id().clone();
    let network = Network::to(nodes.receiver.local_addr()).await;
    nodes
        .sender
        .register_outbound_target(node.clone(), NodeEndpoint::from(network.entry));

    let delivered = {
        let batch = numbered_rows(ROWS);
        let mut outbound = OutboundRelayBody::new(&batch);
        let key = RemoteBranchKey::Unparametrized;
        let PreparedDelivery {
            payload,
            mut question,
            ..
        } = nodes.prepare(&nodes.slot, &mut outbound, key, None).await;
        let whole_bytes: u64 = payload.batch_ipc.len().arch_into();
        let mut sending = pin!(nodes.dispatcher.dispatch_sliced_relay_payload(
            TwoNodes::course(&nodes.dispatcher, &node, &nodes.slot),
            payload,
            &mut outbound,
            &mut question,
            None,
        ));
        let whole = timeout(HANG_GUARD, async {
            nervix_primitives::select! {
                biased;
                received = nodes.received.recv() => received,
                ended = &mut sending => panic!("no batch ends undecided: {ended:?}"),
            }
        })
        .await
        .expect("the batch reaches the receiver")
        .expect("the receiver runs until the test stops it");

        // The receiver answers a body once its application has it, so the answer is on its way.
        network.cut();
        nodes.commit_batch_bound(whole_bytes * 3 / 4);

        let mut parts = Vec::new();
        let undecided = match application {
            Application::Admitted => {
                admit(&nodes.receiver, whole, &mut parts).await;
                None
            }
            Application::Undecided => Some(whole),
        };
        let arriving = while_outcomes_arrive(&nodes.runtime, &mut nodes.outcomes, sending);
        let delivered = delivered_to(&nodes.receiver, &mut nodes.received, arriving).await;
        parts.extend(delivered.parts);
        if let Some(whole) = undecided {
            let admission = whole
                .relay_admission
                .expect("a relay batch arrives with its admission");
            assert_eq!(
                admission.admit(),
                RelayAdmissionDecision::Cancelled,
                "the batch's own attempt ended before any part was sent"
            );
        }
        Delivered {
            outcome: delivered.outcome,
            parts,
            records: None,
        }
    };

    let counters = nodes.sender.snapshot().counters;
    let lost_answers: u64 = counters.stream_resets[PoolClass::Relay.index()]
        .iter()
        .sum();
    assert_eq!(lost_answers, 1, "only the whole batch's answer was lost");
    nodes.stop().await;
    delivered
}

/// The answer to a batch can be lost after the receiver admitted the batch. When the receiver's
/// committed bounds turn out too small for the batch meanwhile, the sender first asks what became
/// of it, and sends no row a second time.
#[nervix_primitives::test]
async fn a_batch_too_large_after_its_admission_was_not_heard_of_is_not_sent_again() {
    let delivered = deliver_while_the_answer_is_lost(Application::Admitted).await;

    delivered.outcome.expect("the receiver admitted the batch");
    let batch = numbered_rows(ROWS);
    assert_every_row_arrived_once(&delivered.parts, &batch, 0, ROWS, &vec![None; ROWS]);
}

/// While the receiver has not decided about such a batch, the sender's question ends the attempt.
/// Its position stays with the rows it was granted for, so the parts take the positions behind it.
#[nervix_primitives::test]
async fn a_batch_too_large_after_a_send_that_ended_undecided_arrives_in_parts() {
    let delivered = deliver_while_the_answer_is_lost(Application::Undecided).await;

    delivered.outcome.expect("the receiver admits every part");
    let batch = numbered_rows(ROWS);
    assert_every_row_arrived_once(&delivered.parts, &batch, 1, ROWS / 2, &vec![None; ROWS]);
}
