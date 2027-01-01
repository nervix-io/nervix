//! Which of two nodes counts a row that one of them sent to the other.
//!
//! Layer: test harness.
//!
//! - **Owns.** Focused tests that a sending node counts a row in its branch no longer once another
//!   node admitted it, and that the node which took the row in counts it until the sending node has
//!   the row's answer.
//! - **Depends on.** The relay boundary's deliveries and the path that takes them in, over
//!   authenticated loopback transports, and the two nodes of the receiver restart tests.
//! - **Must not know.** How a partition ends a branch.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_primitives::time::timeout;

use super::{
    receiver_restart_tests::{HANG_GUARD, RestartingReceiver},
    *,
};
use crate::{
    runtime::{
        relay_boundary::{ReadUnits, RemoteRuntimeConsumers},
        relay_unit::RouteChange,
        test_fixtures::{
            counted_branch, domain, install_test_domain_execution, install_unpaced_test_domain,
            named, quiesce_test_batch, receiver_run::ReceiverRun, string_branch_key,
            tenant_parametrizer_schedule, test_parametrization, test_reader,
            test_relay_boundary_services, test_schema,
        },
    },
    runtime_ack::{AckCompletion, AckOutcome, AckRootTracker, AckSet},
    runtime_schema::{RuntimeValue, test_runtime_row},
};

/// The lifetime of the branch whose rows [`AnsweringNode`] takes in.
const INCARNATION: u64 = 7;

/// The sending node's boundary of relay `orders`, whose consumers `consumers` names.
fn orders(
    receiver: &RestartingReceiver,
    consumers: &RemoteRuntimeConsumers,
) -> Arc<RelayBoundaryServices> {
    Arc::new(RelayBoundaryServices::new(
        RelayBoundaryFanout::unparametrized_with_capacity(NonZeroUsize::MIN),
        consumers,
        Some(receiver.dispatcher()),
        RelayPartitioning::Whole,
        Arc::new(AckRootTracker::default()),
    ))
}

/// One row that `branch` accepted, and what its source hears of it.
fn accepted_row(branch: &BranchWork) -> (RelayRecordBatch, AckCompletion) {
    let (acks, source) = AckSet::root();
    let mut batch = quiesce_test_batch();
    batch.acks = RowAcks::new(vec![acks], branch.start(WorkOrigin::Accepted));
    (batch, source)
}

/// Asserts that the sending node counts nothing of `branch` for the row of `delivered`, which `run`
/// admitted, although the row's source hears of it only once `run` answers it.
async fn answer_an_uncounted_row(
    run: &ReceiverRun,
    delivered: &RelayPayload,
    source: AckCompletion,
    branch: &BranchWork,
) {
    assert!(
        !branch.read().accepted,
        "the node that admitted the row counts it"
    );
    assert_eq!(
        delivered.branch,
        Some(RelayPayloadBranch {
            incarnation: branch.incarnation(),
            origin: RelayRowsOrigin::Accepted,
        })
    );
    let mut heard = std::pin::pin!(source.wait());
    assert!(
        futures_util::poll!(heard.as_mut()).is_pending(),
        "the row has no answer yet"
    );
    let row = delivered.acks[0]
        .as_ref()
        .assured("the row was delivered with its acknowledgement");
    run.answer(row, RemoteAckOutcome::Ack).await;
    let heard = timeout(HANG_GUARD, heard)
        .await
        .assured("the answer reaches the row's source");
    assert_eq!(heard, AckOutcome::Ack);
}

/// A delivery ends for its producer once the relay's owner on another node admitted it. That owner
/// can keep the row unanswered for as long as a blocking session reads nothing, which keeps no
/// branch alive, so the producer's node must not count the row for want of an answer.
#[nervix_primitives::test]
async fn a_row_the_relays_owner_admitted_is_counted_by_the_owner_alone() {
    let (receiver, mut run) = RestartingReceiver::start(8).await;
    let domain = domain("default");
    install_unpaced_test_domain(receiver.runtime(), &domain);
    let services = orders(&receiver, &RemoteRuntimeConsumers::default());
    services.replace_owner_routes(
        &RelayOwnerRoutes::single(named("node-2")),
        RouteChange::Planned,
    );
    let acme = counted_branch("acme");
    let (batch, source) = accepted_row(&acme);

    let relay = named("orders");
    let (delivery, delivered) = tokio::join!(
        receiver
            .runtime()
            .ingest_stream_boundary_message(&domain, &relay, &services, &batch),
        run.admit_next_batch(),
    );
    delivery.assured("the relay's owner admits the batch");
    batch.ack_success();
    drop(batch);

    answer_an_uncounted_row(&run, &delivered, source, &acme).await;
    run.stop().await;
}

/// The relay's owner is through with a batch once it handed the batch on to every consumer.
#[nervix_primitives::test]
async fn a_row_a_consumer_elsewhere_admitted_is_counted_by_the_consumer_alone() {
    let (receiver, mut run) = RestartingReceiver::start(8).await;
    let domain = domain("default");
    install_unpaced_test_domain(receiver.runtime(), &domain);
    let relay = named::<RelayName>("orders");
    let mut consumers = RemoteRuntimeConsumers::default();
    consumers.add(
        Some(&named("node-2")),
        &test_reader("consumer"),
        AckMode::Attached,
        ReadUnits::Every,
    );
    let services = orders(&receiver, &consumers);
    services.replace_owner_routes(
        &RelayOwnerRoutes::single(named("node-1")),
        RouteChange::Planned,
    );
    let acme = counted_branch("acme");
    let (batch, source) = accepted_row(&acme);

    let (handed_on, delivered) = tokio::join!(
        receiver
            .runtime()
            .ingest_stream_boundary_message(&domain, &relay, &services, &batch),
        run.admit_next_batch(),
    );
    handed_on.assured("the owner accepts the batch and starts its forwarder");
    batch.ack_success();
    drop(batch);
    timeout(HANG_GUARD, async {
        while acme.read().accepted {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .assured("the owner stops counting the row once the consumer's node admitted it");

    answer_an_uncounted_row(&run, &delivered, source, &acme).await;
    run.stop().await;
}

/// A node that takes rows of `orders` in for the relay's one consumer. The node `node-2` sent them
/// and waits for their answers, but its application queue is full, so what is sent to it waits
/// until it takes something out.
struct AnsweringNode {
    nodes: RestartingReceiver,
    waiting: ReceiverRun,
    schema: Arc<CompiledSchema>,
    consumer: RelayRuntimeFanIn,
    /// The branch of the rows, as this node counts it.
    acme: BranchWork,
}

impl AnsweringNode {
    async fn start() -> Self {
        let (nodes, waiting) = RestartingReceiver::start(1).await;
        let runtime = nodes.runtime();
        let domain = domain("default");
        let relay = named::<RelayName>("orders");
        let parametrizer = named::<ParametrizerName>("test_branch");
        let key = Self::key();
        // Its clock dates when the branch finished a row, which the branch counts until then.
        install_unpaced_test_domain(runtime, &domain);
        runtime.install_test_branch_partition(
            &domain,
            &parametrizer,
            Unit::SINGLE,
            named("node-1"),
            [(key.clone(), INCARNATION)],
        );
        let schema = test_schema(&[("value", ParseAsType::I64)]);
        let services = test_relay_boundary_services();
        let consumer = services
            .fanout
            .register_reader(&test_reader("consumer"), AckMode::Attached);
        install_test_domain_execution(
            runtime,
            &domain,
            tenant_parametrizer_schedule(),
            DomainRoutingSnapshot {
                relay_schemas: HashMap::from_iter([(relay.clone(), schema.clone())]),
                relay_services: HashMap::from_iter([(relay.clone(), services)]),
                relay_parametrizations: HashMap::from_iter([(
                    relay,
                    test_parametrization(&[("tenant", ParseAsType::String)]),
                )]),
                ..DomainRoutingSnapshot::default()
            },
        );
        let acme = runtime
            .received_branch_work(&domain, &parametrizer, Unit::SINGLE, &key, INCARNATION)
            .await
            .assured("the partition's table holds the branch");
        nodes.fill_queue_of(&waiting).await;
        Self {
            nodes,
            waiting,
            schema,
            consumer,
            acme,
        }
    }

    fn key() -> BranchKey {
        string_branch_key("tenant", "acme").assured("one string field forms a concrete key")
    }

    /// Takes in one row whose answer the other node waits for, and returns what the consumer got.
    async fn take_in_a_row(&mut self) -> RelayRecordBatch {
        let runtime = self.nodes.runtime();
        let row = || [("value".to_string(), RuntimeValue::I64(1))];
        let batch_ipc = self
            .schema
            .batch_from_test_rows([row()])
            .assured("the row fits its schema")
            .encode_arrow_ipc(runtime.executor())
            .await
            .assured("one row encodes");
        let payload = RelayPayload {
            ack_timing: nervix_models::RemoteAckTiming::default(),
            decoded_bytes: 0,
            delivery: RelayDelivery {
                channel_incarnation: [5; 16],
                sequence: 0,
            },
            route: RelayPayloadRoute::Routed(Box::new(nervix_interconnect::RoutedRelayBatch {
                first: RelayMessagePosition::new([1; 16], 0),
                readers: vec![nervix_interconnect::RoutedReader {
                    node: test_reader("consumer"),
                    mode: AckMode::Attached,
                }],
                sessions: nervix_interconnect::RoutedSessions::Served,
            })),
            domain: domain("default"),
            relay: named("orders"),
            unit: Unit::SINGLE,
            branch: Some(RelayPayloadBranch {
                incarnation: INCARNATION,
                origin: RelayRowsOrigin::Accepted,
            }),
            key: BranchKey::to_remote_key(&Some(Self::key())),
            batch_ipc,
            metadata: vec![test_runtime_row(row()).metadata().to_remote()],
            acks: vec![Some(RemoteAckRegistration {
                ack_id: 1,
                registrar: ClusterNodeIdentity::new(
                    named("node-2"),
                    ClusterNodeIncarnation::new(1),
                ),
            })],
            admission: None,
        };
        runtime
            .receive_from_test(payload)
            .await
            .assured("the relay's consumer runs on this node");
        timeout(HANG_GUARD, self.consumer.recv())
            .await
            .assured("the consumer gets the row")
            .assured("the relay keeps its consumer's channel open")
    }

    async fn wait_until_idle(&self) {
        timeout(HANG_GUARD, async {
            while self.acme.read().accepted {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .assured("the answered row is counted no longer");
    }
}

/// The consumer answers the row after it worked on it for `worked`. The branch then waits with the
/// answer until the node that waits for it takes it.
async fn assert_an_answer_keeps_its_branch(worked: Duration) {
    let mut node = AnsweringNode::start().await;
    let row = node.take_in_a_row().await;
    assert!(node.acme.read().accepted, "the consumer has the row");
    sleep(worked).await;
    row.ack_success();
    drop(row);
    assert!(
        node.acme.read().accepted,
        "nobody has the row any more, and its answer is still to be sent"
    );
    sleep(Duration::from_millis(200)).await;
    assert!(node.acme.read().accepted, "the answer is on its way");

    assert_eq!(node.waiting.next_answer().await, RemoteAckOutcome::Ack);
    node.wait_until_idle().await;
    node.waiting.stop().await;
}

#[nervix_primitives::test]
async fn an_answer_keeps_its_branch_until_the_node_that_waits_for_it_has_it() {
    assert_an_answer_keeps_its_branch(Duration::ZERO).await;
}

/// A node reports on the rows of a batch one report after the other. A report that a row is still
/// worked on can wait at the other node when the row is finished, and its answer waits behind it.
#[nervix_primitives::test]
async fn an_answer_behind_an_earlier_report_keeps_its_branch_too() {
    let reports_every = nervix_models::RemoteAckTiming::default().remote_ack_alive_interval;
    assert_an_answer_keeps_its_branch(reports_every * 3).await;
}

/// Nobody waits for the answer once membership does not list the other node any more.
#[nervix_primitives::test]
async fn an_answer_for_a_node_that_left_the_cluster_keeps_no_branch() {
    let mut node = AnsweringNode::start().await;
    let row = node.take_in_a_row().await;
    row.ack_success();
    drop(row);
    assert!(
        node.acme.read().accepted,
        "the row's answer is still to be sent"
    );

    let staying = named::<ClusterNodeName>("node-1");
    node.nodes
        .dispatcher()
        .interconnect
        .replace_live_nodes(&BTreeSet::from([staying]));
    node.wait_until_idle().await;
    node.waiting.stop().await;
}
