//! The Kafka ingestor's consumer-group commits against librdkafka's in-process mock cluster.
//!
//! Each test drives the production ingestor through a real librdkafka consumer that joins a group on
//! the mock broker, and reads the group's committed offset back through a second consumer, so a
//! commit counts only once the broker stored it. The broker answers at once unless a test makes it
//! refuse a commit or hold its answers.

use std::{
    future::{Future as _, poll_fn},
    num::NonZeroUsize,
    task::Poll,
    time::Duration,
};

use futures_util::future::join_all;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector::{
    BrokerIngestorConnector, IngestorAckPolicy, IngestorBatch, IngestorBatchRequest,
    IngestorConnector, IngestorHost, IngestorMessage, IngestorReadCancellation, IngestorResume,
    ParsedRetryPolicy,
};
use nervix_connector_fake::FakeIngestorHost;
use nervix_execution::Executor;
use nervix_models::{ClientConfigEntry, IngestStartPosition, KafkaTopicName};
use nervix_primitives::time::{sleep, timeout};
use rdkafka::{
    config::ClientConfig,
    consumer::{BaseConsumer, Consumer},
    error::{KafkaError, RDKafkaErrorCode},
    mocking::MockCluster,
    producer::{DefaultProducerContext, FutureProducer, FutureRecord},
    topic_partition_list::{Offset, TopicPartitionList},
    types::{RDKafkaApiKey, RDKafkaRespErr},
};

use super::{
    DomainOffsetPosition, GroupCommitRequest, GroupCommits, KafkaGroupCommit, KafkaTopicIngestor,
    KafkaTopicIngestorError, KafkaTopicIngestorOffsetMode, KafkaTopicIngestorPlan,
};
use crate::topic::retirement_tests::connector_workers_reach;

const TOPIC: &str = "orders";
pub(super) const GROUP: &str = "orders-ingestor";

/// An auto-commit interval no test outlasts, so the driver's own cadence never commits during one.
const DRIVER_CADENCE_MS: &str = "3600000";

/// A round-trip time no test outlasts, so the broker holds the answer to every request it receives
/// until the test sets its round-trip time back to zero.
pub(super) const HELD_ROUND_TRIP: Duration = Duration::from_secs(3600);

/// How long a test waits for its ingestor to join the group and read the published record. The mock
/// coordinator holds a new group's first rebalance for three seconds.
pub(super) const READ_DEADLINE: Duration = Duration::from_secs(60);

/// A mock cluster of one broker holding the test topic with one partition.
pub(super) fn cluster() -> MockCluster<'static, DefaultProducerContext> {
    let cluster = MockCluster::new(1).assured("librdkafka builds an in-process mock cluster");
    cluster
        .create_topic(TOPIC, 1, 1)
        .assured("the mock cluster creates the test topic");
    cluster
}

/// The plan of an ingestor in the test group declared `START AT EARLIEST`, whose offsets `commit`
/// commits.
pub(super) fn plan(
    cluster: &MockCluster<'static, DefaultProducerContext>,
    commit: KafkaGroupCommit,
) -> KafkaTopicIngestorPlan {
    let entries = [
        ("bootstrap.servers", cluster.bootstrap_servers()),
        ("auto.commit.interval.ms", DRIVER_CADENCE_MS.to_string()),
    ];
    let config = entries
        .into_iter()
        .map(|(key, value)| ClientConfigEntry {
            key: key.to_string(),
            value,
        })
        .collect();
    KafkaTopicIngestorPlan {
        config,
        topic: KafkaTopicName::parse(TOPIC).assured("the test topic is a valid Kafka topic"),
        offset_mode: KafkaTopicIngestorOffsetMode::ConsumerGroup {
            group_id: GROUP.to_string(),
            commit,
            start_at: IngestStartPosition::Earliest,
            committed_partitions: None,
        },
    }
}

/// The plan of [`plan`] with the shortest group session a broker grants. A commit waits no longer
/// for a coordinator, a request its broker does not answer ends as soon, and the mock coordinator
/// hands a group over to its next member a second earlier.
pub(super) fn short_session_plan(
    cluster: &MockCluster<'static, DefaultProducerContext>,
    commit: KafkaGroupCommit,
) -> KafkaTopicIngestorPlan {
    let mut plan = plan(cluster, commit);
    for key in ["session.timeout.ms", "socket.timeout.ms"] {
        plan.config.push(ClientConfigEntry {
            key: key.to_string(),
            value: "6000".to_string(),
        });
    }
    plan
}

/// The handle of a node that hands the ingestor it opens `executor` for its driver jobs, which is
/// all a consumer-group ingestor takes from its node.
pub(super) fn host_on(executor: &Executor) -> IngestorHost {
    FakeIngestorHost::on(executor.clone()).host()
}

/// Publishes one record to the test topic and returns once the broker stored it.
pub(super) async fn publish(cluster: &MockCluster<'static, DefaultProducerContext>) {
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", cluster.bootstrap_servers())
        .create()
        .assured("librdkafka accepts the test producer configuration");
    let record = FutureRecord::<(), str>::to(TOPIC).payload("order");
    let delivered = producer.send(record, Duration::from_secs(10)).await;
    delivered
        .map_err(|(error, _record)| error)
        .assured("the mock broker stores the test record");
}

/// An ingestor whose offsets `commit` commits, opened on the node of `host` and subscribed to the
/// test topic in the test group.
pub(super) async fn subscribed_ingestor(
    cluster: &MockCluster<'static, DefaultProducerContext>,
    host: &IngestorHost,
    commit: KafkaGroupCommit,
) -> KafkaTopicIngestor {
    let mut ingestor = KafkaTopicIngestor::open(plan(cluster, commit), host, 0)
        .await
        .assured("librdkafka accepts the test consumer configuration");
    let resumed = ingestor
        .resume(host)
        .await
        .assured("a consumer subscribes to a topic its broker serves");
    assert!(matches!(resumed, IngestorResume::Ready));
    ingestor
}

/// Reads the next record from `ingestor`, which `host` opened, once it joined its group, and
/// returns its position.
pub(super) async fn read_positions(
    ingestor: &mut KafkaTopicIngestor,
    host: &IngestorHost,
) -> Vec<DomainOffsetPosition> {
    let request = IngestorBatchRequest {
        max_messages: NonZeroUsize::MIN,
        batch_timeout: None,
    };
    let batch = timeout(
        READ_DEADLINE,
        ingestor.next_batch(host, request, &IngestorReadCancellation::new()),
    )
    .await
    .assured("the ingestor joins its group and reads the published record within its deadline")
    .assured("the ingestor reads the record its broker serves");
    let IngestorBatch::Messages(messages) = batch else {
        panic!("a subscribed ingestor reads a batch of messages");
    };
    messages
        .iter()
        .map(|message| message.position().clone())
        .collect()
}

/// Drops `ingestor` and returns once a connector job of `executor` destroyed its consumer.
///
/// A consumer under the driver's cadence commits once more as it closes. A test that let its mock
/// broker go first would leave that commit to wait for a coordinator until its group's session
/// ends, and the test's runtime with it.
pub(super) async fn retire(ingestor: KafkaTopicIngestor, executor: &Executor) {
    let before = executor.connector_blocking();
    drop(ingestor);
    connector_workers_reach(
        executor,
        "a connector job destroys the dropped ingestor's consumer",
        |workers| workers.completed == before.completed + 1 && workers.active == 0,
    )
    .await;
}

/// The next offset the test group committed for the test topic's partition, absent while it
/// committed none.
fn committed_offset(cluster: &MockCluster<'static, DefaultProducerContext>) -> Option<i64> {
    let consumer: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", cluster.bootstrap_servers())
        .set("group.id", GROUP)
        .set("enable.auto.commit", "false")
        .create()
        .assured("librdkafka accepts the offset reader's configuration");
    let mut partitions = TopicPartitionList::new();
    partitions.add_partition(TOPIC, 0);
    let committed = consumer
        .committed_offsets(partitions, Duration::from_secs(10))
        .assured("the mock coordinator answers an offset fetch");
    let element = committed
        .find_partition(TOPIC, 0)
        .assured("an offset fetch answers every partition it asked for");
    match element.offset() {
        Offset::Offset(offset) => Some(offset),
        Offset::Beginning
        | Offset::End
        | Offset::Stored
        | Offset::Invalid
        | Offset::OffsetTail(_) => None,
    }
}

#[nervix_primitives::test]
async fn an_acknowledged_batch_returns_once_its_group_committed_it() {
    let cluster = cluster();
    publish(&cluster).await;
    let host = host_on(&Executor::default());
    let mut ingestor =
        subscribed_ingestor(&cluster, &host, KafkaGroupCommit::EachAcknowledgedBatch).await;
    let positions = read_positions(&mut ingestor, &host).await;

    // librdkafka retries this answer, so the broker stores the commit on its third attempt.
    cluster.request_errors(
        RDKafkaApiKey::OffsetCommit,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_COORDINATOR_LOAD_IN_PROGRESS; 2],
    );
    ingestor
        .acknowledge(&positions)
        .await
        .assured("the broker stores the commit's third attempt");

    assert_eq!(committed_offset(&cluster), Some(1));
}

#[nervix_primitives::test]
async fn a_commit_its_group_refuses_fails_the_acknowledgement() {
    let cluster = cluster();
    publish(&cluster).await;
    let host = host_on(&Executor::default());
    let mut ingestor =
        subscribed_ingestor(&cluster, &host, KafkaGroupCommit::EachAcknowledgedBatch).await;
    let positions = read_positions(&mut ingestor, &host).await;

    cluster.request_errors(
        RDKafkaApiKey::OffsetCommit,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_GROUP_AUTHORIZATION_FAILED],
    );
    let acknowledged = ingestor.acknowledge(&positions).await;

    let Err(report) = acknowledged else {
        panic!("a commit the broker refuses fails the acknowledgement");
    };
    let failure = report
        .downcast_ref::<KafkaTopicIngestorError>()
        .assured("the acknowledgement failure names the commit that failed");
    assert!(
        matches!(failure, KafkaTopicIngestorError::CommitOffset { group } if group == GROUP),
        "unexpected Kafka ingestor failure {failure:?}"
    );
    let cause = report
        .downcast_ref::<KafkaError>()
        .assured("the commit failure keeps the driver's typed cause");
    assert_eq!(
        cause,
        &KafkaError::ConsumerCommit(RDKafkaErrorCode::GroupAuthorizationFailed)
    );
    assert_eq!(committed_offset(&cluster), None);
}

#[nervix_primitives::test]
async fn a_commit_its_coordinator_does_not_answer_fails_at_its_deadline_and_holds_the_next() {
    let cluster = cluster();
    publish(&cluster).await;
    publish(&cluster).await;
    let host = host_on(&Executor::default());
    let mut ingestor =
        subscribed_ingestor(&cluster, &host, KafkaGroupCommit::EachAcknowledgedBatch).await;
    let first_positions = read_positions(&mut ingestor, &host).await;
    let second_positions = read_positions(&mut ingestor, &host).await;
    let short_deadline = Duration::from_secs(1);
    let mut commits = GroupCommits::new(short_deadline);

    // The coordinator holds its answers, so a commit stays unanswered until the test releases
    // them. Its broker stays up: an outage can outlast the member's session, after which the
    // coordinator refuses the commits of a member it no longer knows.
    cluster
        .broker_round_trip_time(1, HELD_ROUND_TRIP)
        .assured("the mock cluster delays the answers of a broker it has");
    for _attempt in 0..2 {
        let request = GroupCommitRequest::positions(&first_positions)
            .assured("the read position is a valid offset");
        let committed = commits
            .commit(&ingestor.control, &ingestor.consumer, GROUP, request)
            .await;
        let Err(report) = committed else {
            panic!("a commit no coordinator answers fails at its deadline");
        };
        assert!(
            matches!(
                report.current_context(),
                KafkaTopicIngestorError::CommitUnanswered { group, deadline }
                    if group == GROUP && *deadline == short_deadline
            ),
            "unexpected Kafka ingestor failure {report:?}"
        );
        assert!(commits.unanswered.is_some());
    }

    // Once the coordinator answers again, the next commit waits for the unanswered one and then
    // commits its own, later offset: the unanswered commit's late answer is not the next one's.
    cluster
        .broker_round_trip_time(1, Duration::ZERO)
        .assured("the mock cluster releases the answers of a broker it has");
    commits.deadline = READ_DEADLINE;
    let request = GroupCommitRequest::positions(&second_positions)
        .assured("the read position is a valid offset");
    commits
        .commit(&ingestor.control, &ingestor.consumer, GROUP, request)
        .await
        .assured("the group's coordinator answers once it releases its answers");
    assert!(commits.unanswered.is_none());
    assert_eq!(committed_offset(&cluster), Some(2));
}

/// How many consumer groups meet the broker restart of
/// [`commits_their_broker_dropped_are_answered_once_it_returns`].
const RESTARTED_GROUPS: usize = 8;

/// How long a commit of that test may take. Each needs one coordinator lookup, which waits behind
/// the fetch its broker holds for up to half a second, and one new connection.
const RESTART_DEADLINE: Duration = Duration::from_secs(15);

/// A broker restart that catches commits in flight costs each of them one more coordinator lookup,
/// not its answer. librdkafka queues such a commit again at once and looks its group's coordinator
/// up, and a commit it could not send yet must not condemn the coordinator the lookup finds. That
/// would start the next lookup, round after round, until the group's session times out.
///
/// A single commit can slip out of any round, when its coordinator's thread reads the address
/// before it is told of the change. On a busy host eight groups rarely all do so in time, on a quiet
/// one they often do. A driver that repeats such a commit without end also fails
/// `a_commit_whose_broker_never_returns_ends_with_its_group_session`, and that in every run.
#[nervix_primitives::test]
async fn commits_their_broker_dropped_are_answered_once_it_returns() {
    let cluster = cluster();
    publish(&cluster).await;
    let executor = Executor::default();
    let host = host_on(&executor);
    let mut groups = Vec::new();
    for index in 0..RESTARTED_GROUPS {
        let mut plan = plan(&cluster, KafkaGroupCommit::EachAcknowledgedBatch);
        let KafkaTopicIngestorOffsetMode::ConsumerGroup { group_id, .. } = &mut plan.offset_mode
        else {
            unreachable!("this fixture reads through a consumer group");
        };
        *group_id = format!("{GROUP}-{index}");
        let mut ingestor = KafkaTopicIngestor::open(plan, &host, 0)
            .await
            .assured("librdkafka accepts the test consumer configuration");
        ingestor
            .resume(&host)
            .await
            .assured("a consumer subscribes to a topic its broker serves");
        ingestor.commits.deadline = RESTART_DEADLINE;
        groups.push(ingestor);
    }
    let reads = join_all(groups.into_iter().map(async |mut ingestor| {
        let positions = read_positions(&mut ingestor, &host).await;
        (ingestor, positions)
    }));
    let mut groups = reads.await;
    cluster
        .broker_round_trip_time(1, HELD_ROUND_TRIP)
        .assured("the mock cluster delays the answers of a broker it has");
    let mut acknowledgements = Box::pin(join_all(
        groups
            .iter_mut()
            .map(|(ingestor, positions)| ingestor.acknowledge(positions)),
    ));
    let first_poll = poll_fn(|context| Poll::Ready(acknowledgements.as_mut().poll(context))).await;
    assert!(first_poll.is_pending(), "the held broker has not answered");
    connector_workers_reach(
        &executor,
        "every group's commit runs on a connector worker",
        |workers| workers.active == RESTARTED_GROUPS,
    )
    .await;
    // A commit must be on its way when the broker drops it: one that finds no coordinator to begin
    // with waits for it outside the coordinator's queue. The broker holds every answer meanwhile.
    sleep(Duration::from_millis(500)).await;

    cluster
        .broker_down(1)
        .assured("the mock cluster closes the connections of a broker it has");
    cluster
        .broker_round_trip_time(1, Duration::ZERO)
        .assured("the mock cluster answers the later requests at once");
    cluster
        .broker_up(1)
        .assured("the mock broker accepts connections again");

    for acknowledged in acknowledgements.await {
        acknowledged.assured(
            "the coordinator answers each commit within its deadline once its broker returned",
        );
    }
}

#[nervix_primitives::test]
async fn suspending_commits_what_the_driver_delivered_since_its_last_commit() {
    let cluster = cluster();
    publish(&cluster).await;
    let executor = Executor::default();
    let host = host_on(&executor);
    let mut ingestor = subscribed_ingestor(&cluster, &host, KafkaGroupCommit::DriverCadence).await;
    let positions = read_positions(&mut ingestor, &host).await;

    ingestor
        .acknowledge(&positions)
        .await
        .assured("acknowledging under the driver's cadence commits nothing itself");
    assert_eq!(committed_offset(&cluster), None);

    ingestor
        .suspend()
        .await
        .assured("the broker stores the commit of what the driver delivered");
    assert_eq!(committed_offset(&cluster), Some(1));
    retire(ingestor, &executor).await;
}

#[nervix_primitives::test]
async fn closing_commits_what_the_driver_delivered_since_its_last_commit() {
    let cluster = cluster();
    publish(&cluster).await;
    let executor = Executor::default();
    let host = host_on(&executor);
    let mut ingestor = subscribed_ingestor(&cluster, &host, KafkaGroupCommit::DriverCadence).await;
    let positions = read_positions(&mut ingestor, &host).await;

    ingestor
        .acknowledge(&positions)
        .await
        .assured("acknowledging under the driver's cadence stores the accepted offset");

    ingestor
        .close()
        .await
        .assured("the broker stores the commit of what the driver delivered");
    assert_eq!(committed_offset(&cluster), Some(1));
    retire(ingestor, &executor).await;
}

#[nervix_primitives::test]
async fn closing_an_acknowledged_group_commits_nothing_it_did_not_acknowledge() {
    let cluster = cluster();
    publish(&cluster).await;
    let host = host_on(&Executor::default());
    let mut ingestor =
        subscribed_ingestor(&cluster, &host, KafkaGroupCommit::EachAcknowledgedBatch).await;
    read_positions(&mut ingestor, &host).await;

    ingestor
        .close()
        .await
        .assured("an acknowledged group has nothing outstanding to commit");
    assert_eq!(committed_offset(&cluster), None);
}

#[test]
fn only_no_ack_leaves_the_commits_to_the_driver() {
    let retry = ParsedRetryPolicy {
        backoff: Duration::from_millis(100),
        max_backoff: Duration::from_secs(1),
    };
    let sequential = IngestorAckPolicy::Sequential {
        timeout: Duration::from_secs(30),
        retry,
    };
    let parallel = IngestorAckPolicy::Parallel {
        max_in_flight: NonZeroUsize::MIN,
        batch_timeout: Duration::from_millis(10),
        timeout: Duration::from_secs(30),
        retry,
    };

    assert_eq!(
        KafkaGroupCommit::for_acknowledgement(IngestorAckPolicy::None),
        KafkaGroupCommit::DriverCadence
    );
    assert_eq!(
        KafkaGroupCommit::for_acknowledgement(sequential),
        KafkaGroupCommit::EachAcknowledgedBatch
    );
    assert_eq!(
        KafkaGroupCommit::for_acknowledgement(parallel),
        KafkaGroupCommit::EachAcknowledgedBatch
    );
}
