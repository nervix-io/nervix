//! Relay batches with more rows than one of their two nodes describes in one message.
//!
//! Layer: test harness.
//!
//! - **Owns.** Focused tests that such a batch reaches its receiver in parts, whichever of the two
//!   nodes has the smaller limit: every row once and in order, on contiguous positions of its
//!   channel, with its own acknowledgement. A single row no part can make smaller fails with an
//!   error that names the node whose limit it met, and gives its position back. A refusal for size
//!   leads to parts even when an earlier send of the batch failed before it asked anybody. When the
//!   earlier send reached the receiver and its answer was lost, the sender first learns what became
//!   of it: rows the receiver admitted are not sent again, and the parts of others follow behind it.
//! - **Depends on.** Production deliveries over authenticated loopback transports, and the runtime
//!   test fixtures.
//! - **Must not know.** Relay graphs, placement or connector behavior.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{
    collections::BTreeMap, future::Future, net::SocketAddr, num::NonZeroU64, pin::pin,
    time::Duration,
};

use arch_into::ArchInto as _;
use arrow_array::{cast::AsArray as _, types::Int64Type};
use futures_util::FutureExt as _;
use nervix_execution::{ExecutionConfig, Executor, MemoryClass, OperationLimits};
use nervix_interconnect::{
    ConnectionDirection, PoolClass, RelayAdmissionDecision, RelayGrantRefusal,
    RelayMessagePosition, RelayPayloadRoute, TransportOptions,
};
use nervix_models::{
    ClusterNodeIdentity, ClusterNodeIncarnation, NodeEndpoint, ParseAsType, RemoteAckOutcome,
    RemoteAckRegistration,
};
use nervix_primitives::{
    net::{TcpListener, TcpStream},
    sync::{Arc, watch},
    task::{AbortOnDropHandle, JoinHandle, JoinSet, spawn},
    time::{sleep, timeout},
};
use ubyte::ByteUnit;

use super::*;
use crate::{
    runtime::{
        BranchKey,
        record_metadata::RecordMetadataColumns,
        relay_batch::RelayRecordBatch,
        relay_boundary::RelayOutboundSlot,
        test_fixtures::{
            delivering_nodes::{
                DeliveringNode, HANG_GUARD, LeavingBatch, ReceivingRun, TakenBatch,
            },
            named, string_branch_key, test_schema,
        },
    },
    runtime_ack::{AckOutcome, AckSet},
    runtime_schema::{RuntimeRecordBatch, RuntimeValue},
};

/// What the node with the smaller limit allows one message, and one batch's body.
const SMALL_LIMIT: ByteUnit = ByteUnit::Kibibyte(16);

/// Rows whose values take half of [`SMALL_LIMIT`] and whose descriptions take almost three times
/// that limit, so only the descriptions decide how the batch travels.
const ROWS: usize = 1000;

/// The longest part of [`ROWS`] rows, halved from the whole batch, whose description fits
/// [`SMALL_LIMIT`].
const PART_ROWS: usize = 250;

/// A node with [`SMALL_LIMIT`] for one relay operation and otherwise default capacities.
fn small_node() -> Executor {
    Executor::new(ExecutionConfig {
        limits: OperationLimits {
            relay_encoded_bytes: SMALL_LIMIT,
            ..OperationLimits::default()
        },
        ..ExecutionConfig::default()
    })
    .expect("a smaller relay operation fits the default budgets")
}

/// A batch of the branch `key` with one row for each of `acks`, which holds the row's share. Each
/// row carries its own number, which is also when it was ingested.
fn numbered_rows(key: Option<BranchKey>, acks: Vec<AckSet>) -> LeavingBatch {
    let numbers = 0..i64::try_from(acks.len()).expect("a test batch's rows fit i64");
    let schema = test_schema(&[("number", ParseAsType::I64)]);
    let batch = schema
        .batch_from_test_rows(
            numbers
                .clone()
                .map(|number| [("number".to_string(), RuntimeValue::I64(number))]),
        )
        .expect("batch should build");
    let ingested = numbers.collect::<Vec<_>>();
    let watermarks = RecordMetadataColumns::from_nanos(ingested.clone(), ingested);
    LeavingBatch::new(
        RelayRecordBatch::from_runtime_batch(schema, key, batch, watermarks, acks)
            .expect("every row has its share and its watermarks"),
    )
}

/// An unparametrized batch of `rows` numbered rows for whose answers nobody waits.
fn unanswered_rows(rows: usize) -> LeavingBatch {
    numbered_rows(None, vec![AckSet::empty(); rows])
}

/// The key of a branch whose one field takes `bytes`.
fn branch_key_of(bytes: usize) -> Option<BranchKey> {
    string_branch_key("device", &"d".repeat(bytes))
}

/// Which rows a part holds, and where it lies on its channel and in its batch.
#[derive(Debug, PartialEq, Eq)]
struct PartRows {
    /// The position the part took on its channel.
    sequence: u64,
    /// Where the part's first row lies among the positions of the whole batch.
    first: RelayMessagePosition,
    /// The number of every row the part describes, which is also when the row was ingested.
    described: Vec<i64>,
    /// The number of every row the part's body carries.
    carried: Vec<i64>,
}

/// One part of a batch, as its receiver admitted it.
struct AdmittedPart {
    rows: PartRows,
    /// The acknowledgement registered for every row the part describes.
    acks: Vec<Option<RemoteAckRegistration>>,
}

/// How one delivery ended, and every part its receiver admitted, in the order they arrived.
struct Delivered {
    end: DeliveryEnd,
    parts: Vec<AdmittedPart>,
}

/// How the [`ROWS`] rows of a batch are expected to arrive.
struct Arrival {
    /// The position the first part takes on the channel.
    position: u64,
    part_rows: usize,
    /// How many of the rows wait for an answer.
    awaited: usize,
}

impl Arrival {
    /// Asserts that `delivered` came to its end with every row admitted once and in order, on
    /// contiguous positions of the channel.
    fn assert_of(self, delivered: &Delivered) {
        assert!(
            matches!(delivered.end, DeliveryEnd::Admitted),
            "the receiver admits every part: {:?}",
            delivered.end
        );
        let numbers =
            (0..i64::try_from(ROWS).expect("a test batch's rows fit i64")).collect::<Vec<_>>();
        let mut expected = Vec::new();
        for (index, rows) in numbers.chunks(self.part_rows).enumerate() {
            let offset = u64::try_from(index * self.part_rows).expect("a row's place fits u64");
            expected.push(PartRows {
                sequence: self.position + u64::try_from(index).expect("a part's place fits u64"),
                first: RelayMessagePosition::new([1; 16], offset),
                described: rows.to_vec(),
                carried: rows.to_vec(),
            });
        }
        let mut arrived = Vec::with_capacity(delivered.parts.len());
        let mut awaited = 0;
        for part in &delivered.parts {
            assert_eq!(part.acks.len(), part.rows.described.len());
            awaited += part.acks.iter().flatten().count();
            arrived.push(&part.rows);
        }
        assert_eq!(arrived, expected.iter().collect::<Vec<_>>());
        assert_eq!(awaited, self.awaited);
    }
}

/// A node that delivers relay batches, and the run of the node it delivers them to.
struct TwoNodes {
    node: Arc<DeliveringNode>,
    receiver: ClusterNodeName,
    run: ReceivingRun,
}

impl TwoNodes {
    /// Connects a node that delivers with the capacities of `sending` and under `options` to one
    /// that receives with the capacities of `receiving`.
    async fn connect(sending: Executor, options: TransportOptions, receiving: Executor) -> Self {
        let node = Arc::new(DeliveringNode::start_under(sending, options).await);
        let receiver = named("node-2");
        let run = node
            .run_over(&receiver, receiving, TransportOptions::default())
            .await;
        Self {
            node,
            receiver,
            run,
        }
    }

    /// Delivers `batch` on the channel `slot` while the receiver admits every part it gets.
    async fn deliver(&mut self, slot: &RelayOutboundSlot, batch: &LeavingBatch) -> Delivered {
        let delivery = self.node.deliver(&self.receiver, slot, batch);
        delivered_to(&mut self.run, delivery).await
    }

    /// Delivers `batch` on a channel of its own, beside the test.
    fn deliver_beside(&self, batch: LeavingBatch) -> JoinHandle<DeliveryEnd> {
        let node = self.node.clone();
        let receiver = self.receiver.clone();
        spawn(async move {
            node.deliver(&receiver, &RelayOutboundSlot::new(), &batch)
                .await
        })
    }

    /// Tells the delivering node that the receiver's committed record takes no batch whose body is
    /// longer than `relay_batch_bytes`.
    fn commit_batch_bound(&self, relay_batch_bytes: usize) {
        let mut bounds = self.run.transport.local_receive_bounds();
        bounds.relay_batch_bytes =
            NonZeroU64::new(relay_batch_bytes.arch_into()).expect("a committed bound is not zero");
        let mut record =
            nervix_arbitrary::Arbitrary::new(&[], nervix_arbitrary::Domain::Vocabulary)
                .node_capability_record();
        record.identity =
            ClusterNodeIdentity::new(self.receiver.clone(), ClusterNodeIncarnation::new(1));
        record.capabilities.receive = bounds;
        self.node
            .dispatcher
            .interconnect
            .publish_peer_capabilities(&BTreeMap::from([(self.receiver.clone(), record)]));
    }

    /// How many grants the receiver refused because they described too many rows.
    fn refused_descriptions(&self) -> u64 {
        let refusals = self.run.transport.snapshot().counters.relay_grant_refusals;
        refusals[ConnectionDirection::Inbound.index()][RelayGrantRefusal::RowDescriptions.index()]
    }

    async fn stop(self) {
        self.run.stop().await;
    }
}

/// Drives `delivery` to its end while `run` admits every part it gets.
async fn delivered_to(
    run: &mut ReceivingRun,
    delivery: impl Future<Output = DeliveryEnd>,
) -> Delivered {
    let mut delivery = pin!(delivery);
    let mut parts = Vec::new();
    let end = timeout(HANG_GUARD, async {
        loop {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::select! {
                biased;
                end = &mut delivery => return end,
                part = run.take_next() => parts.push(admitted(run, part).await),
            }
        }
    })
    .await
    .expect("a delivery to a live node that takes every part ends");
    Delivered { end, parts }
}

/// Admits `part` at `run` and tells its sender, and reads what the part carried.
async fn admitted(run: &ReceivingRun, part: TakenBatch) -> AdmittedPart {
    let payload = run.admit(part).await;
    // The receiver's relay memory holds the body, and decoding waits for more of the same memory.
    // Another node's memory decodes it.
    let rows = RuntimeRecordBatch::decode_arrow_ipc(&Executor::default(), payload.batch_ipc)
        .await
        .expect("the part's body decodes");
    let carried = rows.batch().column(0).as_primitive::<Int64Type>();
    let mut described = Vec::with_capacity(payload.metadata.len());
    for row in &payload.metadata {
        assert_eq!(
            row.ingested_at_low_watermark, row.ingested_at_high_watermark,
            "a row was ingested at one instant"
        );
        described.push(row.ingested_at_high_watermark.unix_nanos());
    }
    let RelayPayloadRoute::Routed(routed) = payload.route else {
        panic!("the batch was routed to a reader: {:?}", payload.route);
    };
    AdmittedPart {
        rows: PartRows {
            sequence: payload.delivery.sequence,
            first: routed.first,
            described,
            carried: carried.values().to_vec(),
        },
        acks: payload.acks,
    }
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

    let delivered = nodes
        .deliver(&RelayOutboundSlot::new(), &unanswered_rows(ROWS))
        .await;

    Arrival {
        position: 0,
        part_rows: PART_ROWS,
        awaited: 0,
    }
    .assert_of(&delivered);
    assert_eq!(nodes.refused_descriptions(), 0);
    assert_eq!(nodes.node.relay_memory(), 0, "every ask went back whole");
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
    let mut answers = Vec::with_capacity(ROWS);
    for _ in 0..ROWS {
        let (ack, answer) = AckSet::root();
        acks.push(ack);
        answers.push(answer.wait().boxed());
    }
    let batch = numbered_rows(None, acks);

    let delivered = nodes.deliver(&RelayOutboundSlot::new(), &batch).await;

    Arrival {
        position: 0,
        part_rows: PART_ROWS,
        awaited: ROWS,
    }
    .assert_of(&delivered);
    assert_eq!(
        nodes.refused_descriptions(),
        2,
        "the receiver refuses the whole batch and its half, and reads about every part after that"
    );
    let registrations = delivered
        .parts
        .iter()
        .flat_map(|part| part.acks.iter().flatten());
    for (row, (registration, mut answer)) in registrations.zip(answers).enumerate() {
        assert!(
            answer.as_mut().now_or_never().is_none(),
            "row {row} waits for its own answer"
        );
        nodes
            .node
            .runtime
            .handle_remote_ack_resolution(registration.resolution(RemoteAckOutcome::Ack));
        assert_eq!(answer.await, AckOutcome::Ack, "row {row}");
    }
    assert_eq!(nodes.node.relay_memory(), 0, "no record is left behind");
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
    let slot = RelayOutboundSlot::new();
    let few_rows = |key| numbered_rows(key, vec![AckSet::empty(); 4]);

    let refused = nodes
        .deliver(&slot, &few_rows(branch_key_of(2 * one_message)))
        .await;

    let DeliveryEnd::Undelivered {
        admitted_rows: 0,
        error,
        ..
    } = refused.end
    else {
        panic!("a single row under the key outgrows the limit");
    };
    let RemoteDispatchError::RowAboveDescriptionLimit {
        target,
        limited_by: named_by_the_error,
    } = error.current_context()
    else {
        panic!("the error says that one row is too long to describe: {error:?}");
    };
    assert_eq!(*target, nodes.receiver);
    assert_eq!(*named_by_the_error, limited_by);
    assert!(refused.parts.is_empty());

    let next = nodes.deliver(&slot, &few_rows(branch_key_of(8))).await;
    assert!(
        matches!(next.end, DeliveryEnd::Admitted),
        "a batch under a short key is described at once: {:?}",
        next.end
    );
    let [part] = next.parts.as_slice() else {
        panic!("the batch arrives whole, not in {} parts", next.parts.len());
    };
    assert_eq!(part.rows.sequence, 0, "the refused rows used no position");
    assert_eq!(part.rows.carried, [0, 1, 2, 3]);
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
    let batch = unanswered_rows(ROWS);
    let whole = batch
        .records
        .batch
        .encode_arrow_ipc(&Executor::default())
        .await
        .expect("an idle relay budget encodes the batch");
    let whole_bytes = whole.len();

    // Two deliveries on channels of their own, received and not decided, fill the table.
    let mut occupying = Vec::new();
    let mut undecided = Vec::new();
    for _ in 0..2 {
        occupying.push(nodes.deliver_beside(unanswered_rows(1)));
        undecided.push(nodes.run.take_next().await);
    }

    let delivered = {
        let asks_granted = |node: &DeliveringNode| {
            let memory = node.dispatcher.executor().memory(MemoryClass::Relay);
            memory.granted
        };
        let granted_before = asks_granted(&nodes.node);
        let node = nodes.node.clone();
        let receiver = nodes.receiver.clone();
        let slot = RelayOutboundSlot::new();
        let mut sending = pin!(node.deliver(&receiver, &slot, &batch));
        // The batch's ask was prepared once relay memory was granted for it, and its positions are
        // back once its send failed. The two undecided deliveries keep theirs.
        timeout(HANG_GUARD, async {
            loop {
                nervix_primitives::task::consume_budget().await;
                nervix_primitives::select! {
                    biased;
                    ended = &mut sending => panic!("the batch finds no place: {ended:?}"),
                    () = sleep(Duration::from_millis(1)) => {}
                }
                let waiting = node.dispatcher.registry.positions_in_use().admissions;
                if asks_granted(&node) > granted_before && waiting == occupying.len() {
                    return;
                }
            }
        })
        .await
        .expect("the batch's first send ends without a place in the table");
        assert!(
            nodes.run.received.try_recv().is_err(),
            "nothing of the batch reached the receiver"
        );

        // The receiver's committed record now names a bound that half of the batch fits.
        nodes.commit_batch_bound(whole_bytes * 3 / 4);
        for taken in undecided {
            nodes.run.admit(taken).await;
        }
        delivered_to(&mut nodes.run, sending).await
    };

    for delivery in occupying {
        let end = delivery.await.expect("the delivery's task runs to its end");
        assert!(matches!(end, DeliveryEnd::Admitted), "{end:?}");
    }
    Arrival {
        position: 0,
        part_rows: ROWS / 2,
        awaited: 0,
    }
    .assert_of(&delivered);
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
    let network = Network::to(nodes.run.transport.local_addr()).await;
    let sender = &nodes.node.dispatcher.interconnect;
    sender.register_outbound_target(nodes.receiver.clone(), NodeEndpoint::from(network.entry));

    let delivered = {
        let batch = unanswered_rows(ROWS);
        let node = nodes.node.clone();
        let receiver = nodes.receiver.clone();
        let slot = RelayOutboundSlot::new();
        let mut sending = pin!(node.deliver(&receiver, &slot, &batch));
        let whole = nervix_primitives::select! {
            biased;
            whole = nodes.run.take_next() => whole,
            ended = &mut sending => panic!("no batch ends undecided: {ended:?}"),
        };

        // The receiver answers a body once its application has it, so the answer is on its way.
        network.cut();
        nodes.commit_batch_bound(whole.payload.batch_ipc.len() * 3 / 4);

        let mut parts = Vec::new();
        let undecided = match application {
            Application::Admitted => {
                parts.push(admitted(&nodes.run, whole).await);
                None
            }
            Application::Undecided => Some(whole),
        };
        let delivered = delivered_to(&mut nodes.run, sending).await;
        parts.extend(delivered.parts);
        if let Some(whole) = undecided {
            assert_eq!(
                whole.decide(),
                RelayAdmissionDecision::Cancelled,
                "the batch's own attempt ended before any part was sent"
            );
        }
        Delivered {
            end: delivered.end,
            parts,
        }
    };

    let counters = nodes.node.dispatcher.interconnect.snapshot().counters;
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

    Arrival {
        position: 0,
        part_rows: ROWS,
        awaited: 0,
    }
    .assert_of(&delivered);
}

/// While the receiver has not decided about such a batch, the sender's question ends the attempt.
/// Its position stays with the rows it was granted for, so the parts take the positions behind it.
#[nervix_primitives::test]
async fn a_batch_too_large_after_a_send_that_ended_undecided_arrives_in_parts() {
    let delivered = deliver_while_the_answer_is_lost(Application::Undecided).await;

    Arrival {
        position: 1,
        part_rows: ROWS / 2,
        awaited: 0,
    }
    .assert_of(&delivered);
}
