//! Kafka ingestor reads and their failures against librdkafka's in-process mock cluster.
//!
//! A read the host has already cancelled takes only the records its consumer holds and then ends,
//! so a test repeats such reads until the consumer has fetched what the broker stores.

use std::{num::NonZeroUsize, time::Duration};

use error_stack::{FrameKind, Report};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector::{
    BrokerIngestorConnector, IngestorBatch, IngestorBatchRequest, IngestorConnector, IngestorError,
    IngestorMessage, IngestorReadCancellation, IngestorResume, RetainedIngestMetadata,
    RetainedIngestMetadataValue as Value,
};
use nervix_execution::Executor;
use nervix_models::{ClientConfigEntry, ConnectorKind, IngestorMetadataType, Timestamp};
use nervix_primitives::time::{Instant, sleep, timeout};
use rdkafka::{
    config::ClientConfig,
    consumer::{Consumer as _, RebalanceProtocol},
    error::{KafkaError, RDKafkaErrorCode},
    producer::{FutureProducer, FutureRecord},
    types::{RDKafkaApiKey, RDKafkaRespErr},
};

use super::{
    DomainOffsetPosition, KafkaGroupCommit, KafkaTopicIngestorError,
    commit_tests::{
        READ_DEADLINE, cluster, host_on, plan, publish, read_positions, subscribed_ingestor,
    },
    earliest_message_offsets,
};
use crate::topic::retirement_tests::{
    BusyConnectorWorker, connector_workers_reach, single_connector_worker,
};

/// How long a test lets the consumer fetch before it reads again.
const FETCH_INTERVAL: Duration = Duration::from_millis(10);

/// How often a test polls a held consumer, each time after it could have fetched for
/// [`FETCH_INTERVAL`].
const HELD_POLLS: usize = 50;

#[nervix_primitives::test]
async fn a_group_assignment_uses_a_connector_worker_before_the_first_read() {
    for (strategy, expected_protocol) in [
        ("range", RebalanceProtocol::Eager),
        ("cooperative-sticky", RebalanceProtocol::Cooperative),
    ] {
        let broker = cluster();
        publish(&broker).await;
        let executor = Executor::default();
        let host = host_on(&executor);
        let mut plan = plan(&broker, KafkaGroupCommit::EachAcknowledgedBatch);
        plan.config.push(ClientConfigEntry {
            key: "partition.assignment.strategy".to_owned(),
            value: strategy.to_owned(),
        });
        let mut ingestor = super::KafkaTopicIngestor::open(plan, &host, 0)
            .await
            .assured("the consumer accepts its group strategy");
        ingestor.resume(&host).await.assured("the group subscribes");
        let before = executor.connector_blocking();

        let positions = read_positions(&mut ingestor, &host).await;

        assert_eq!(positions.len(), 1);
        assert_eq!(
            executor.connector_blocking().completed,
            before.completed + 1
        );
        let protocol = ingestor
            .control
            .run(&ingestor.consumer, |consumer, _| {
                Ok(consumer.rebalance_protocol())
            })
            .await
            .assured("the driver reports the protocol it negotiated");
        assert!(
            matches!(
                (protocol, expected_protocol),
                (RebalanceProtocol::Eager, RebalanceProtocol::Eager)
                    | (
                        RebalanceProtocol::Cooperative,
                        RebalanceProtocol::Cooperative
                    )
            ),
            "the group uses {strategy}"
        );
        ingestor
            .close()
            .await
            .assured("the consumer leaves its group");
        let before = executor.connector_blocking().completed;
        drop(ingestor);
        connector_workers_reach(&executor, "the group consumer retires", |workers| {
            workers.completed == before + 1
        })
        .await;
    }
}

#[nervix_primitives::test]
async fn a_read_cancelled_while_a_rebalance_waits_leaves_the_record_for_the_next_read() {
    let broker = cluster();
    publish(&broker).await;
    let executor = single_connector_worker();
    let host = host_on(&executor);
    let mut ingestor =
        subscribed_ingestor(&broker, &host, KafkaGroupCommit::EachAcknowledgedBatch).await;
    let busy = BusyConnectorWorker::fill(&executor).await;
    let cancellation = IngestorReadCancellation::new();
    let request = IngestorBatchRequest {
        max_messages: NonZeroUsize::MIN,
        batch_timeout: None,
    };
    let mut reading = Box::pin(ingestor.next_batch(&host, request, &cancellation));
    nervix_primitives::select! {
        _ = &mut reading => panic!("the first read waits for its assignment"),
        () = connector_workers_reach(&executor, "the rebalance waits behind the fixture job", |workers| workers.waiting == 2) => {},
    }

    cancellation.cancel();
    let interrupted = reading
        .await
        .assured("the host can interrupt the read while it waits");
    let IngestorBatch::Interrupted { gathered } = interrupted else {
        panic!("the cancelled read reports its gathered records");
    };
    assert!(gathered.is_empty());
    busy.release().await;

    let before = executor.connector_blocking().completed;
    let positions = read_positions(&mut ingestor, &host).await;
    assert_eq!(positions[0].offset, 1, "the first record's next offset");
    assert_eq!(executor.connector_blocking().completed, before + 1);
}

#[nervix_primitives::test]
async fn a_failed_first_fetch_keeps_the_kafka_receive_context_and_driver_error() {
    let broker = cluster();
    publish(&broker).await;
    broker.request_errors(
        RDKafkaApiKey::Fetch,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_MSG_SIZE_TOO_LARGE],
    );
    let host = host_on(&Executor::default());
    let mut ingestor =
        subscribed_ingestor(&broker, &host, KafkaGroupCommit::EachAcknowledgedBatch).await;
    let request = IngestorBatchRequest {
        max_messages: NonZeroUsize::MIN,
        batch_timeout: None,
    };
    let cancellation = IngestorReadCancellation::new();
    let result = timeout(
        READ_DEADLINE,
        ingestor.next_batch(&host, request, &cancellation),
    )
    .await
    .assured("the group joins and receives the broker's fetch error");
    let Err(report) = result else {
        panic!("a failed fetch before any record must fail the read");
    };
    assert_eq!(
        report.current_context(),
        &IngestorError::Read {
            connector: ConnectorKind::Kafka.keyword()
        }
    );
    assert_eq!(
        report.downcast_ref::<KafkaError>(),
        Some(&KafkaError::MessageConsumption(
            RDKafkaErrorCode::MessageSizeTooLarge
        ))
    );
    let operation = report
        .downcast_ref::<KafkaTopicIngestorError>()
        .assured("the driver error names the Kafka operation that failed");
    assert!(matches!(operation, KafkaTopicIngestorError::Receive { topic } if topic == "orders"));
}

#[nervix_primitives::test]
async fn a_failed_fetch_after_one_record_returns_the_record_then_reports_the_driver_error() {
    let broker = cluster();
    // Separate publishes give the mock broker two record batches. The second fetch still has
    // unread data, so librdkafka passes on its error instead of treating it as end of partition.
    publish(&broker).await;
    publish(&broker).await;
    broker.request_errors(
        RDKafkaApiKey::Fetch,
        &[
            RDKafkaRespErr::RD_KAFKA_RESP_ERR_NO_ERROR,
            RDKafkaRespErr::RD_KAFKA_RESP_ERR_MSG_SIZE_TOO_LARGE,
        ],
    );
    let host = host_on(&Executor::default());
    let mut ingestor =
        subscribed_ingestor(&broker, &host, KafkaGroupCommit::EachAcknowledgedBatch).await;
    let request = IngestorBatchRequest {
        max_messages: NonZeroUsize::new(2).assured("gather at most two records"),
        batch_timeout: Some(Duration::from_secs(2)),
    };
    let cancellation = IngestorReadCancellation::new();
    let first = timeout(
        READ_DEADLINE,
        ingestor.next_batch(&host, request, &cancellation),
    )
    .await
    .assured("the group joins and reads from the broker in time")
    .assured("the gathered record is handed over before reporting the failure");
    let IngestorBatch::Messages(messages) = first else {
        panic!("the first read hands over the already gathered record");
    };
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].position().offset, 1);
    ingestor
        .acknowledge(std::slice::from_ref(messages[0].position()))
        .await
        .assured("the broker commits the record already handed over");

    let result = timeout(
        Duration::from_secs(2),
        ingestor.next_batch(&host, request, &cancellation),
    )
    .await
    .assured("the next read surfaces the stored driver error without waiting for new records");
    let Err(report) = result else {
        panic!("the next read reports the broker's fetch failure");
    };
    assert_eq!(
        report.current_context(),
        &IngestorError::Read {
            connector: ConnectorKind::Kafka.keyword()
        }
    );
    assert_eq!(
        report.downcast_ref::<KafkaError>(),
        Some(&KafkaError::MessageConsumption(
            RDKafkaErrorCode::MessageSizeTooLarge
        ))
    );
    let positions = read_positions(&mut ingestor, &host).await;
    assert_eq!(positions[0].offset, 2);
}

#[nervix_primitives::test]
async fn an_unrepresentable_batch_deadline_keeps_the_first_record_and_reports_a_context() {
    let broker = cluster();
    publish(&broker).await;
    let host = host_on(&Executor::default());
    let mut ingestor =
        subscribed_ingestor(&broker, &host, KafkaGroupCommit::EachAcknowledgedBatch).await;
    let request = IngestorBatchRequest {
        max_messages: NonZeroUsize::new(2).assured("gather at most two records"),
        batch_timeout: Some(Duration::MAX),
    };
    let cancellation = IngestorReadCancellation::new();
    let read = timeout(
        READ_DEADLINE,
        ingestor.next_batch(&host, request, &cancellation),
    )
    .await
    .assured("the group joins and fetches the first record")
    .assured("the first record is handed over even when the deadline does not fit");
    let IngestorBatch::Messages(messages) = read else {
        panic!("the first read hands over its record");
    };
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].position().offset, 1);

    let result = timeout(
        READ_DEADLINE,
        ingestor.next_batch(&host, request, &cancellation),
    )
    .await
    .assured("the next read surfaces the deadline error without needing another record");
    let Err(report) = result else {
        panic!("the next read reports the deadline that did not fit");
    };
    assert_eq!(
        report.current_context(),
        &IngestorError::Read {
            connector: ConnectorKind::Kafka.keyword()
        }
    );
    assert!(report.frames().any(|frame| {
        matches!(frame.kind(), FrameKind::Context(_))
            && matches!(
                frame.downcast_ref::<KafkaTopicIngestorError>(),
                Some(KafkaTopicIngestorError::BatchDeadline)
            )
    }));
}

#[test]
fn a_rejected_position_without_a_previous_offset_reports_underflow() {
    let positions = [DomainOffsetPosition {
        topic: "orders".to_string(),
        partition: 3,
        offset: i64::MIN,
    }];
    let Err(report) = earliest_message_offsets(&positions) else {
        panic!("the smallest signed offset has no previous offset");
    };
    assert!(matches!(
        report.current_context(),
        KafkaTopicIngestorError::OffsetUnderflow { topic, partition: 3 } if topic == "orders"
    ));
}

#[nervix_primitives::test]
async fn a_held_group_poll_preserves_the_next_position_until_an_admitted_read() {
    let broker = cluster();
    publish(&broker).await;
    publish(&broker).await;
    let mut plan = plan(&broker, KafkaGroupCommit::EachAcknowledgedBatch);
    for key in ["session.timeout.ms", "max.poll.interval.ms"] {
        plan.config.push(ClientConfigEntry {
            key: key.to_owned(),
            value: "6000".to_owned(),
        });
    }
    let executor = Executor::default();
    let host = host_on(&executor);
    let mut ingestor = super::KafkaTopicIngestor::open(plan, &host, 0)
        .await
        .assured("the limited consumer accepts its group configuration");
    let resumed = ingestor
        .resume(&host)
        .await
        .assured("the group subscribes to the broker's topic");
    assert!(matches!(resumed, IngestorResume::Ready));
    let first = read_positions(&mut ingestor, &host).await;
    assert_eq!(first[0].offset, 1);
    ingestor
        .acknowledge(&first)
        .await
        .assured("the broker commits the first read");

    let before_hold = executor.connector_blocking().submitted;
    let held = ingestor
        .hold_maintenance()
        .assured("a limited group consumer services its membership during a hold");
    let hold_deadline = Instant::now()
        .checked_add(READ_DEADLINE)
        .assured("the test's short hold fits the monotonic clock");
    // Each of these waits wakes the task that also polls the service, which then polls the driver.
    let observe_hold = async {
        connector_workers_reach(&executor, "the service pauses the consumer", |workers| {
            workers.submitted > before_hold && workers.active == 0
        })
        .await;
        for _ in 0..HELD_POLLS {
            nervix_primitives::task::consume_budget().await;
            sleep(FETCH_INTERVAL).await;
        }
    };
    nervix_primitives::select! {
        failed = held.maintain(Some(hold_deadline)) => {
            panic!("servicing the held group should continue without taking a record: {failed:?}");
        }
        observed = timeout(READ_DEADLINE, observe_hold) => {
            observed.assured("the service pauses the consumer and polls it");
        }
    }
    assert_eq!(
        executor.connector_blocking().submitted,
        before_hold + 1,
        "the service pauses the consumer in one job, and its polls take none"
    );

    let second = read_positions(&mut ingestor, &host).await;
    assert_eq!(
        second[0].offset, 2,
        "the held poll left the next record unread"
    );
    ingestor
        .acknowledge(&second)
        .await
        .assured("the broker commits the next admitted read");
}

#[nervix_primitives::test]
async fn a_record_whose_timestamp_no_datetime_holds_is_read_between_its_neighbours() {
    let cluster = cluster();
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", cluster.bootstrap_servers())
        .create()
        .assured("the producer connects to the in-process broker");
    for millis in [1_234, i64::MAX, 5_678] {
        producer
            .send(
                FutureRecord::<(), str>::to("orders")
                    .partition(0)
                    .payload("order")
                    .timestamp(millis),
                READ_DEADLINE,
            )
            .await
            .map_err(|(error, _)| error)
            .assured("the mock broker stores every current Kafka record");
    }
    let host = host_on(&Executor::default());
    let mut ingestor =
        subscribed_ingestor(&cluster, &host, KafkaGroupCommit::EachAcknowledgedBatch).await;
    let request = IngestorBatchRequest {
        max_messages: NonZeroUsize::new(8).assured("eight is a nonzero batch bound"),
        batch_timeout: Some(Duration::from_secs(1)),
    };
    let cancellation = IngestorReadCancellation::new();
    let mut messages = Vec::new();
    while messages.len() < 3 {
        let batch = nervix_primitives::time::timeout(
            READ_DEADLINE,
            ingestor.next_batch(&host, request, &cancellation),
        )
        .await
        .assured("the group forms within the test observation deadline")
        .assured("a record whose timestamp no DATETIME holds does not fail the read");
        let IngestorBatch::Messages(batch) = batch else {
            panic!("an uncancelled read returns its gathered messages");
        };
        messages.extend(batch);
    }

    let mut readings = Vec::with_capacity(messages.len());
    for message in &messages {
        let retained = RetainedIngestMetadata::capture(message.metadata().fields);
        let [_topic, _partition, offset, _key, time, kind, _tombstone] = retained.values() else {
            panic!("a KAFKA TOPIC record hands over the seven fields its entity declares");
        };
        readings.push([offset.clone(), time.clone(), kind.clone()]);
    }
    let create_time = Value::String("create_time".to_string());
    assert_eq!(
        readings,
        [
            [
                Value::I64(0),
                Value::Datetime(Timestamp::from_unix_nanos(1_234_000_000)),
                create_time.clone(),
            ],
            [
                Value::I64(1),
                Value::Unrepresentable {
                    ty: IngestorMetadataType::Datetime,
                    value: "the KAFKA timestamp 9223372036854775807 milliseconds after the Unix \
                            epoch"
                        .to_string(),
                },
                create_time.clone(),
            ],
            [
                Value::I64(2),
                Value::Datetime(Timestamp::from_unix_nanos(5_678_000_000)),
                create_time,
            ],
        ],
        "every record is read in order, its timestamp handed over as its kind and value"
    );
}

#[nervix_primitives::test]
async fn a_failure_retained_after_a_gathered_prefix_is_reported_by_the_next_admitted_read() {
    let cluster = cluster();
    publish(&cluster).await;
    let host = host_on(&Executor::default());
    let mut ingestor =
        subscribed_ingestor(&cluster, &host, KafkaGroupCommit::EachAcknowledgedBatch).await;
    // What a collected read retains when a record after its gathered prefix has no position to
    // acknowledge, which only a record at the last offset Kafka's signed offsets reach has.
    ingestor.pending_read_error = Some(Report::new(KafkaTopicIngestorError::OffsetOverflow {
        topic: "orders".to_string(),
        partition: 0,
    }));
    let request = IngestorBatchRequest {
        max_messages: NonZeroUsize::new(8).assured("eight is a nonzero batch bound"),
        batch_timeout: Some(Duration::from_secs(1)),
    };

    let cancelled = IngestorReadCancellation::new();
    cancelled.cancel();
    let stopped = nervix_primitives::time::timeout(
        READ_DEADLINE,
        ingestor.next_batch(&host, request, &cancelled),
    )
    .await
    .assured("a cancelled read ends within the test observation deadline")
    .assured("cancellation ends intake");
    assert!(matches!(stopped, IngestorBatch::Interrupted { gathered } if gathered.is_empty()));

    let cancellation = IngestorReadCancellation::new();
    let next = nervix_primitives::time::timeout(
        READ_DEADLINE,
        ingestor.next_batch(&host, request, &cancellation),
    )
    .await
    .assured("the retained failure is reported within the test observation deadline");
    let Err(error) = next else {
        panic!("the next admitted read reports the retained failure");
    };
    assert!(matches!(
        error.downcast_ref::<KafkaTopicIngestorError>(),
        Some(KafkaTopicIngestorError::OffsetOverflow { partition: 0, .. })
    ));
    let positions = read_positions(&mut ingestor, &host).await;
    assert_eq!(positions.len(), 1);
    assert_eq!(positions[0].offset, 1);
}

#[nervix_primitives::test]
async fn a_cancelled_parallel_read_returns_every_record_it_gathered() {
    let cluster = cluster();
    for _record in 0..4 {
        publish(&cluster).await;
    }
    let host = host_on(&Executor::default());
    let mut ingestor =
        subscribed_ingestor(&cluster, &host, KafkaGroupCommit::EachAcknowledgedBatch).await;
    // The first read waits until the group has formed and the consumer has fetched. A position
    // names the next unread offset, so the records at offsets 0 to 3 have positions 1 to 4.
    let first = read_positions(&mut ingestor, &host).await;
    let mut next_offsets = Vec::new();
    for position in &first {
        next_offsets.push(position.offset);
    }

    let cancellation = IngestorReadCancellation::new();
    cancellation.cancel();
    let request = IngestorBatchRequest {
        max_messages: NonZeroUsize::new(8).assured("eight is a nonzero batch bound"),
        batch_timeout: Some(Duration::from_secs(3600)),
    };
    let deadline = Instant::now()
        .checked_add(READ_DEADLINE)
        .assured("a minute after now fits the monotonic clock");
    while next_offsets.len() < 4 {
        let batch = ingestor
            .next_batch(&host, request, &cancellation)
            .await
            .assured("the ingestor reads the records its broker serves");
        let IngestorBatch::Interrupted { gathered } = batch else {
            panic!("a read the host cancelled ends as interrupted");
        };
        if gathered.is_empty() {
            assert!(
                Instant::now() < deadline,
                "the consumer fetched the stored records within the read deadline"
            );
            sleep(FETCH_INTERVAL).await;
            continue;
        }
        for message in &gathered {
            next_offsets.push(message.position().offset);
        }
    }

    assert_eq!(
        next_offsets,
        [1, 2, 3, 4],
        "the interrupted reads returned every record they took, each exactly once"
    );
}
