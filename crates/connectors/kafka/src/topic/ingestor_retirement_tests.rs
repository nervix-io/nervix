//! A Kafka consumer is destroyed on a connector worker, whoever lets its last handle go.
//!
//! Outside the layer order: a harness.
//! - **Owns.** Causal regressions for each owner that can hold a consumer's last handle (the ingestor
//!   its host drops, a partition inspector, a control job that outlives its caller, a commit
//!   refused or answered after its ingestor is gone), for a retirement that meets a busy connector
//!   worker, and for the charge a consumer holds for its own retirement.
//! - **Depends on.** The connector contract, the bounded executor and librdkafka's mock broker.
//! - **Must not know.** Runtime graph ownership, registry Models or cluster placement.

use std::{
    future::{Future as _, poll_fn},
    task::Poll,
    time::Duration,
};

use meticulous::ResultExt as _;
use nervix_connector::{IngestorConnector as _, OutwardTlsPolicy, PartitionInspectorHost};
use nervix_execution::{Executor, MemoryClass};
use nervix_models::ClientConfigEntry;
use nervix_primitives::{sync::oneshot, time::sleep};
use rdkafka::{mocking::MockCluster, producer::DefaultProducerContext};

use super::{
    DomainOffsetPosition, GroupCommitRequest, KafkaConsumer, KafkaGroupCommit, KafkaTopicIngestor,
    KafkaTopicIngestorPlan, TopicPartitionInspector,
    commit_tests::{
        GROUP, HELD_ROUND_TRIP, cluster, host_on, plan, publish, read_positions, short_session_plan,
    },
};
use crate::topic::retirement_tests::{
    BusyConnectorWorker, connector_workers_reach, single_connector_worker,
};

/// The plan of an ingestor in the test group, which runs its driver jobs on the executor the host
/// that opens it hands over.
fn group_plan(broker: &MockCluster<'static, DefaultProducerContext>) -> KafkaTopicIngestorPlan {
    plan(broker, KafkaGroupCommit::EachAcknowledgedBatch)
}

#[nervix_primitives::test]
async fn opening_a_consumer_waits_for_a_connector_worker() {
    let broker = cluster();
    let executor = single_connector_worker();
    let host = host_on(&executor);
    let busy = BusyConnectorWorker::fill(&executor).await;
    let mut opening = Box::pin(KafkaTopicIngestor::open(group_plan(&broker), &host, 0));

    let first_poll = poll_fn(|context| Poll::Ready(opening.as_mut().poll(context))).await;
    busy.release().await;

    assert!(first_poll.is_pending(), "the only connector worker is busy");
    opening
        .await
        .assured("the consumer opens when a worker is available");
}

/// An ingestor's own drop, at the end of its host's loop, lets the last handle go. Its consumer joined
/// the group, so destroying it waits for the coordinator to answer its LeaveGroup request, which
/// the held broker never does: that wait occupies a connector worker, not the dropping task.
#[nervix_primitives::test]
async fn a_dropped_ingestor_destroys_its_joined_consumer_on_a_connector_worker() {
    let broker = cluster();
    publish(&broker).await;
    let executor = Executor::default();
    let host = host_on(&executor);
    let mut ingestor = KafkaTopicIngestor::open(group_plan(&broker), &host, 0)
        .await
        .assured("the ingestor accepts its group and broker configuration");
    ingestor
        .resume(&host)
        .await
        .assured("the ingestor subscribes to its topic");
    read_positions(&mut ingestor, &host).await;
    ingestor
        .close()
        .await
        .assured("the ingestor unsubscribes before its host drops it");
    broker
        .broker_round_trip_time(1, HELD_ROUND_TRIP)
        .assured("the test broker can hold its replies");
    let before = executor.connector_blocking();

    drop(ingestor);

    connector_workers_reach(
        &executor,
        "the dropped consumer's destruction waits for its LeaveGroup answer on a connector worker",
        |workers| workers.submitted == before.submitted + 1 && workers.active == 1,
    )
    .await;
    broker
        .broker_round_trip_time(1, Duration::ZERO)
        .assured("the test releases its broker's later replies");
    connector_workers_reach(
        &executor,
        "the destruction ends once its LeaveGroup request times out",
        |workers| workers.completed == before.completed + 1 && workers.active == 0,
    )
    .await;
}

/// A partition inspector lets the last handle go when its watch ends, and its consumer is
/// destroyed on the executor its host handle handed over.
#[nervix_primitives::test]
async fn a_dropped_partition_inspector_destroys_its_consumer_on_a_connector_worker() {
    let broker = cluster();
    let executor = Executor::default();
    let inspector = TopicPartitionInspector::new(
        &[ClientConfigEntry {
            key: "bootstrap.servers".to_string(),
            value: broker.bootstrap_servers(),
        }],
        "orders-inspector".to_string(),
        &PartitionInspectorHost::new(executor.clone(), OutwardTlsPolicy::default()),
    )
    .await
    .assured("the inspector accepts the test broker's configuration");
    inspector
        .partitions("orders")
        .await
        .assured("the mock broker serves the test topic's metadata");
    let before = executor.connector_blocking();

    drop(inspector);

    connector_workers_reach(
        &executor,
        "the dropped inspector's consumer is destroyed by a connector job",
        |workers| {
            workers.submitted == before.submitted + 1 && workers.completed == before.completed + 1
        },
    )
    .await;
}

/// A consumer whose last handle is gone is work the node already holds, which nothing can present
/// again, so a busy connector worker keeps its destruction waiting instead of refusing it.
#[nervix_primitives::test]
async fn a_destruction_waits_for_the_busy_connector_worker() {
    let broker = cluster();
    let executor = single_connector_worker();
    let host = host_on(&executor);
    let ingestor = KafkaTopicIngestor::open(group_plan(&broker), &host, 0)
        .await
        .assured("the ingestor accepts its group and broker configuration");
    let full = BusyConnectorWorker::fill(&executor).await;
    let before = executor.connector_blocking();

    drop(ingestor);
    full.release().await;

    connector_workers_reach(
        &executor,
        "the consumer is destroyed by a connector job once the worker frees",
        |workers| {
            workers.submitted == before.submitted + 1 && workers.completed == before.completed + 3
        },
    )
    .await;
}

/// A commit's job carries a handle of its own. When the busy connector worker holds that job back
/// after the commit's caller and its ingestor are gone, the job waits for it rather than being
/// refused, runs once it frees, and then lets the last handle go, which a connector job destroys.
#[nervix_primitives::test]
async fn a_commit_waiting_for_a_place_after_its_ingestor_was_dropped_runs_and_then_destroys_the_consumer()
 {
    let broker = cluster();
    let executor = single_connector_worker();
    let host = host_on(&executor);
    let mut ingestor = KafkaTopicIngestor::open(group_plan(&broker), &host, 0)
        .await
        .assured("the ingestor accepts its group and broker configuration");
    let full = BusyConnectorWorker::fill(&executor).await;
    let before = executor.connector_blocking();
    let request = GroupCommitRequest::positions(&[DomainOffsetPosition {
        topic: "orders".to_string(),
        partition: 0,
        offset: 1,
    }])
    .assured("the position has a valid next offset");
    let mut commit = Box::pin(ingestor.commits.commit(
        &ingestor.control,
        &ingestor.consumer,
        GROUP,
        request,
    ));
    let first_poll = poll_fn(|context| Poll::Ready(commit.as_mut().poll(context))).await;
    assert!(
        first_poll.is_pending(),
        "the commit waits for its job, which waits for the busy connector worker"
    );
    drop(commit);

    drop(ingestor);
    full.release().await;
    connector_workers_reach(
        &executor,
        "the commit's job runs once a place frees, and the consumer it held last is destroyed by \
         a connector job",
        |workers| {
            workers.submitted == before.submitted + 2 && workers.completed == before.completed + 4
        },
    )
    .await;
}

/// A commit outlives its ingestor when its answer comes late. Its job keeps the consumer for as long
/// as the commit waits, and the consumer is destroyed by a job of its own once the commit's job
/// lets the last handle go.
#[nervix_primitives::test]
async fn a_commit_answered_after_its_ingestor_was_dropped_keeps_the_consumer_until_it_ends() {
    let broker = cluster();
    publish(&broker).await;
    let executor = Executor::default();
    let host = host_on(&executor);
    let mut ingestor = KafkaTopicIngestor::open(group_plan(&broker), &host, 0)
        .await
        .assured("the ingestor accepts its group and broker configuration");
    ingestor
        .resume(&host)
        .await
        .assured("the ingestor subscribes to its topic");
    let positions = read_positions(&mut ingestor, &host).await;
    broker
        .broker_round_trip_time(1, HELD_ROUND_TRIP)
        .assured("the test broker can hold its replies");
    let before = executor.connector_blocking();
    let request = GroupCommitRequest::positions(&positions)
        .assured("the delivered record has a valid next offset");
    let mut commit = Box::pin(ingestor.commits.commit(
        &ingestor.control,
        &ingestor.consumer,
        GROUP,
        request,
    ));
    let first_poll = poll_fn(|context| Poll::Ready(commit.as_mut().poll(context))).await;
    assert!(first_poll.is_pending(), "the held broker has not answered");
    connector_workers_reach(
        &executor,
        "the held commit runs on a connector worker",
        |workers| workers.submitted == before.submitted + 1 && workers.active == 1,
    )
    .await;
    drop(commit);

    drop(ingestor);
    // The commit's job now holds the last handle. Closing the broker's connections ends the held
    // request, and the broker answers whatever librdkafka sends it next at once.
    broker
        .broker_down(1)
        .assured("the test broker can close its connections");
    broker
        .broker_round_trip_time(1, Duration::ZERO)
        .assured("the test releases its broker's later replies");
    broker
        .broker_up(1)
        .assured("the test broker accepts connections again");

    connector_workers_reach(
        &executor,
        "the consumer is destroyed by a connector job once its late commit ends",
        |workers| {
            workers.submitted == before.submitted + 2
                && workers.completed == before.completed + 2
                && workers.active == 0
        },
    )
    .await;
}

/// A commit whose broker never returns ends with its group's session: it waits no longer for a
/// coordinator, its job gives its connector worker back, and the consumer is destroyed.
#[nervix_primitives::test]
async fn a_commit_whose_broker_never_returns_ends_with_its_group_session() {
    let broker = cluster();
    publish(&broker).await;
    let executor = Executor::default();
    let host = host_on(&executor);
    let plan = short_session_plan(&broker, KafkaGroupCommit::EachAcknowledgedBatch);
    let mut ingestor = KafkaTopicIngestor::open(plan, &host, 0)
        .await
        .assured("the ingestor accepts its group and broker configuration");
    ingestor
        .resume(&host)
        .await
        .assured("the ingestor subscribes to its topic");
    let positions = read_positions(&mut ingestor, &host).await;
    broker
        .broker_round_trip_time(1, HELD_ROUND_TRIP)
        .assured("the test broker can hold its replies");
    let before = executor.connector_blocking();
    let request = GroupCommitRequest::positions(&positions)
        .assured("the delivered record has a valid next offset");
    let mut commit = Box::pin(ingestor.commits.commit(
        &ingestor.control,
        &ingestor.consumer,
        GROUP,
        request,
    ));
    let first_poll = poll_fn(|context| Poll::Ready(commit.as_mut().poll(context))).await;
    assert!(first_poll.is_pending(), "the held broker has not answered");
    connector_workers_reach(
        &executor,
        "the held commit runs on a connector worker",
        |workers| workers.submitted == before.submitted + 1 && workers.active == 1,
    )
    .await;
    drop(commit);
    drop(ingestor);

    broker
        .broker_down(1)
        .assured("the test broker can close its connections for good");

    connector_workers_reach(
        &executor,
        "the commit ends without a coordinator, and then a connector job destroys the consumer",
        |workers| {
            workers.submitted == before.submitted + 2
                && workers.completed == before.completed + 2
                && workers.active == 0
        },
    )
    .await;
}

/// A consumer under the driver's cadence commits once more as it closes. A broker lost during that
/// commit holds its destruction back for at most its group's session.
#[nervix_primitives::test]
async fn a_consumer_whose_broker_is_lost_during_its_last_commit_is_destroyed() {
    let broker = cluster();
    publish(&broker).await;
    let executor = Executor::default();
    let host = host_on(&executor);
    let plan = short_session_plan(&broker, KafkaGroupCommit::DriverCadence);
    let mut ingestor = KafkaTopicIngestor::open(plan, &host, 0)
        .await
        .assured("the ingestor accepts its group and broker configuration");
    ingestor
        .resume(&host)
        .await
        .assured("the ingestor subscribes to its topic");
    read_positions(&mut ingestor, &host).await;
    broker
        .broker_round_trip_time(1, HELD_ROUND_TRIP)
        .assured("the test broker can hold its replies");
    let before = executor.connector_blocking();

    drop(ingestor);
    connector_workers_reach(
        &executor,
        "a connector job closes the consumer",
        |workers| workers.submitted == before.submitted + 1 && workers.active == 1,
    )
    .await;
    // The consumer sends its last commit as soon as it closes, and the broker holds the answer. A
    // broker lost any earlier only leaves the commit without a coordinator from the start.
    sleep(Duration::from_millis(500)).await;
    broker
        .broker_down(1)
        .assured("the test broker can close its connections for good");

    connector_workers_reach(
        &executor,
        "the consumer is destroyed although its broker never answers its last commit",
        |workers| workers.completed == before.completed + 1 && workers.active == 0,
    )
    .await;
}

/// A control job keeps running when its caller stops waiting for it. Once its ingestor is gone, the
/// job holds the last handle until its native operation returns.
#[nervix_primitives::test]
async fn a_control_job_that_outlives_its_ingestor_destroys_the_consumer_on_a_connector_worker() {
    let broker = cluster();
    let executor = Executor::default();
    let host = host_on(&executor);
    let ingestor = KafkaTopicIngestor::open(group_plan(&broker), &host, 0)
        .await
        .assured("the ingestor accepts its group and broker configuration");
    let before = executor.connector_blocking();
    let (started, has_started) = oneshot::channel();
    let (release, released) = oneshot::channel::<()>();
    let mut running = Box::pin(ingestor.control.run(&ingestor.consumer, move |_, _| {
        started
            .send(())
            .assured("the test awaits the native operation");
        released
            .blocking_recv()
            .assured("the test releases the operation that outlives its caller");
        Ok(())
    }));
    let first_poll = poll_fn(|context| Poll::Ready(running.as_mut().poll(context))).await;
    assert!(first_poll.is_pending(), "the native operation is held");
    has_started
        .await
        .assured("the control job runs on a connector worker");
    drop(running);

    drop(ingestor);
    release
        .send(())
        .assured("the control job waits for its release");

    connector_workers_reach(
        &executor,
        "the consumer the outliving control job held last is destroyed by a connector job",
        |workers| {
            workers.submitted == before.submitted + 2 && workers.completed == before.completed + 2
        },
    )
    .await;
}

/// A consumer takes the charge of the job that will destroy it before it exists, so a node whose
/// commands budget has no room holds its creation back until it has, and its retirement gives
/// that charge back.
#[nervix_primitives::test]
async fn a_consumer_holds_the_charge_of_its_retirement_from_its_creation() {
    let broker = cluster();
    let executor = Executor::default();
    let capacity = executor.snapshot().commands_memory.capacity_bytes;
    let occupied = executor
        .try_reserve(MemoryClass::Commands, capacity)
        .assured("the test occupies the command budget before opening");

    let plan = group_plan(&broker);
    let host = host_on(&executor);
    let mut opening = Box::pin(KafkaTopicIngestor::open(plan, &host, 0));
    let first_poll = poll_fn(|context| Poll::Ready(opening.as_mut().poll(context))).await;
    assert!(
        first_poll.is_pending(),
        "a full commands budget holds the consumer's creation back instead of refusing it"
    );
    drop(occupied);
    let ingestor = opening
        .await
        .assured("the ingestor opens once the budget has room");
    let charge = u64::try_from(std::mem::size_of::<KafkaConsumer>())
        .assured("a consumer handle's size fits in u64");
    assert_eq!(executor.snapshot().commands_memory.reserved_bytes, charge);
    let before = executor.connector_blocking();

    drop(ingestor);

    connector_workers_reach(
        &executor,
        "the consumer is destroyed by a connector job",
        |workers| workers.completed == before.completed + 1,
    )
    .await;
    assert_eq!(executor.snapshot().commands_memory.reserved_bytes, 0);
}
