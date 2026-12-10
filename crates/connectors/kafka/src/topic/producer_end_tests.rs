//! What a Kafka emitter does once librdkafka ended its producer for good.
//!
//! Outside the layer order: a harness.
//! - **Owns.** Regressions for each way a broker ends an idempotent producer (it answers a record
//!   out of sequence, or refuses the producer an id), for the producer a resume opens in its place,
//!   for the answers and the destruction of the ended one that the resume waits for, for what the
//!   emitter reports of the end, and for what a `NO ACK` publish hands the new one.
//! - **Depends on.** The connector contract and its scripted host, the bounded executor and
//!   librdkafka's mock broker.
//! - **Must not know.** Runtime graph ownership, registry Models or cluster placement.

use std::{
    future::{Future as _, poll_fn},
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

use error_stack::{AttachmentKind, FrameKind, Report};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector::{
    BrokerPublishingMode, EmitterConnector as _, EmitterFinish, EmitterLifecycle as _,
    EmitterLifecycleError, EmitterRecord, EmitterRecordId, EmitterResume, EmitterWriteError,
    RecordDestination, RecordEmitter as _,
};
use nervix_connector_fake::FakeEmitterHost;
use nervix_execution::Executor;
use nervix_models::{ConnectorKind, ExternalErrorCode, Timestamp};
use nervix_primitives::{
    sync::Arc,
    time::{Instant, sleep, timeout},
};
use rdkafka::{
    error::{KafkaError, RDKafkaErrorCode},
    mocking::MockCluster,
    producer::DefaultProducerContext,
    types::{RDKafkaApiKey, RDKafkaRespErr},
};

use super::{
    KafkaProducer, KafkaProducerEnd, KafkaProducerEnded, KafkaProducerUnanswered,
    KafkaTopicEmitter,
    publish_tests::{
        PARTITION_ZERO_KEYS, PollingThreadHold, awaited_hand_over, cluster, confirmed,
        emitter_config, emitter_on, record, small_payload, stored_records,
    },
};
use crate::topic::retirement_tests::{
    BusyConnectorWorker, connector_workers_reach, single_connector_worker,
};

/// The `ACK TIMEOUT` of a test that expects its broker to answer.
const ANSWERED: Duration = Duration::from_secs(30);

/// How long a test waits for librdkafka to end a producer its broker refused.
const END_DEADLINE: Duration = Duration::from_secs(30);

/// A broker round trip no test outlives, so a broker given it holds every answer.
const HELD_ROUND_TRIP: Duration = Duration::from_secs(3600);

/// How many requests for a producer id a refusing broker answers with
/// `CLUSTER_AUTHORIZATION_FAILED` at most: far more than a test's producers send.
const REFUSED_PRODUCER_IDS: usize = 10_000;

/// A client that asks for a producer whose records Kafka never stores twice, and that reconnects to
/// a broker within a tenth of a second of its return.
const IDEMPOTENT: [(&str, &str); 3] = [
    ("enable.idempotence", "true"),
    ("reconnect.backoff.ms", "10"),
    ("reconnect.backoff.max.ms", "100"),
];

/// An emitter publishing in `mode` to the test topic of `cluster` through an idempotent producer.
async fn idempotent_emitter(
    cluster: &MockCluster<'static, DefaultProducerContext>,
    mode: BrokerPublishingMode,
) -> KafkaTopicEmitter {
    emitter_on(cluster, &IDEMPOTENT, mode, Executor::default()).await
}

/// Makes the broker answer the next write out of sequence, as one that lost the records it had
/// confirmed does: librdkafka then ends the producer for good.
fn answer_next_write_out_of_sequence(cluster: &MockCluster<'static, DefaultProducerContext>) {
    cluster.request_errors(
        RDKafkaApiKey::Produce,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_OUT_OF_ORDER_SEQUENCE_NUMBER],
    );
}

/// Makes the broker refuse every producer its id until it grants them again.
fn refuse_producer_ids(cluster: &MockCluster<'static, DefaultProducerContext>) {
    cluster.request_errors(
        RDKafkaApiKey::InitProducerId,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_CLUSTER_AUTHORIZATION_FAILED; REFUSED_PRODUCER_IDS],
    );
}

/// Suspends and resumes `emitter` as its host does before the next attempt.
async fn resume(emitter: &mut KafkaTopicEmitter) {
    emitter
        .suspend()
        .await
        .assured("a Kafka emitter has nothing to suspend");
    let resumed = emitter
        .resume()
        .await
        .assured("a resume opens another producer in place of an ended one");
    assert_eq!(resumed, EmitterResume::Ready);
}

/// Ends the producer of `emitter`, which publishes under `NO ACK`: its broker answers a record the
/// producer took out of sequence, and the emitter's host then resumes it once the producer's
/// polling thread served that answer.
async fn replace_ended_producer(
    cluster: &MockCluster<'static, DefaultProducerContext>,
    emitter: &mut KafkaTopicEmitter,
) {
    answer_next_write_out_of_sequence(cluster);
    let taken = emitter
        .publish(vec![record(9, PARTITION_ZERO_KEYS[0], small_payload(9))])
        .await
        .into_parts();
    assert_eq!(taken.delivered, vec![EmitterRecordId::new(9)]);
    producer_ended(emitter).await;
    answers_served(emitter).await;
    resume(emitter).await;
}

/// Waits until the producer of `emitter` holds no record whose report its polling thread has not
/// served.
async fn answers_served(emitter: &KafkaTopicEmitter) {
    let deadline = Instant::now() + END_DEADLINE;
    while emitter.retained_records() > 0 {
        nervix_primitives::task::consume_budget().await;
        assert!(
            Instant::now() < deadline,
            "the polling thread serves the report of every record the ended producer held"
        );
        sleep(Duration::from_millis(10)).await;
    }
}

/// Makes every answer of the broker wait for `round_trip`.
fn answer_after(cluster: &MockCluster<'static, DefaultProducerContext>, round_trip: Duration) {
    cluster
        .broker_round_trip_time(1, round_trip)
        .assured("the mock cluster's one broker can hold its answers");
}

/// How an emitter describes `report`: its first printable attachment.
fn description<C: error_stack::Context>(report: &Report<C>) -> Option<String> {
    report.frames().find_map(|frame| match frame.kind() {
        FrameKind::Attachment(AttachmentKind::Printable(attachment)) => {
            Some(attachment.to_string())
        }
        FrameKind::Context(_) | FrameKind::Attachment(_) => None,
    })
}

/// Waits until `emitter` has to acquire a producer again.
async fn producer_ended(emitter: &mut KafkaTopicEmitter) {
    let deadline = Instant::now() + END_DEADLINE;
    while !emitter.needs_resume() {
        nervix_primitives::task::consume_budget().await;
        assert!(
            Instant::now() < deadline,
            "the emitter notices that librdkafka ended its producer"
        );
        sleep(Duration::from_millis(10)).await;
    }
}

/// A broker that lost records it had confirmed answers an idempotent producer's next record out of
/// sequence, which ends the producer. The emitter's next attempt publishes through another one.
#[nervix_primitives::test]
async fn an_emitter_opens_another_producer_once_its_broker_ended_the_one_it_had() {
    let cluster = cluster(1, 1);
    let mut emitter = idempotent_emitter(&cluster, confirmed(1, ANSWERED)).await;
    let first = emitter
        .publish(vec![record(0, PARTITION_ZERO_KEYS[0], small_payload(0))])
        .await
        .into_parts();
    assert_eq!(first.delivered, vec![EmitterRecordId::new(0)]);

    answer_next_write_out_of_sequence(&cluster);
    let refused = emitter
        .publish(vec![record(1, PARTITION_ZERO_KEYS[0], small_payload(1))])
        .await
        .into_parts();
    assert!(refused.delivered.is_empty());
    assert!(refused.rejected.is_empty());
    let failure = refused
        .infrastructure_error
        .assured("the record its broker answered out of sequence stays unresolved");
    assert_eq!(
        failure.current_context(),
        &EmitterWriteError::Publish {
            connector: ConnectorKind::Kafka.keyword()
        }
    );
    assert_eq!(
        failure.downcast_ref::<KafkaProducerEnded>(),
        Some(&KafkaProducerEnded {
            code: RDKafkaErrorCode::OutOfOrderSequenceNumber
        })
    );
    assert_eq!(
        failure.downcast_ref::<KafkaError>(),
        Some(&KafkaError::MessageProduction(
            RDKafkaErrorCode::OutOfOrderSequenceNumber
        )),
        "the delivery error stays beneath the end of the producer"
    );
    assert_eq!(
        failure.downcast_ref::<ExternalErrorCode>(),
        ExternalErrorCode::new("OUT_OF_ORDER_SEQUENCE_NUMBER").as_ref()
    );
    let described = description(&failure).assured("the emitter describes its failure");
    assert!(
        described.starts_with("KAFKA producer ended for good: ProduceRequest for orders [0]"),
        "{described}"
    );
    assert!(
        emitter.needs_resume(),
        "a producer librdkafka ended takes no record any more"
    );

    resume(&mut emitter).await;
    assert!(
        !emitter.needs_resume(),
        "the emitter publishes through the producer its resume opened"
    );
    let retried = emitter
        .publish(vec![
            record(1, PARTITION_ZERO_KEYS[0], small_payload(1)),
            record(2, PARTITION_ZERO_KEYS[0], small_payload(2)),
        ])
        .await
        .into_parts();
    assert!(
        retried.infrastructure_error.is_none(),
        "the broker takes the records another producer sends: {:?}",
        retried.infrastructure_error
    );
    assert_eq!(
        retried.delivered,
        vec![EmitterRecordId::new(1), EmitterRecordId::new(2)]
    );
    assert_eq!(
        stored_records(&cluster),
        3,
        "the broker stored each record once and nothing of the write it refused"
    );
}

/// A broker that does not let the client write idempotently refuses its producer an id, which ends
/// the producer before it sends a record. The emitter reports that its setup is at fault, and opens
/// a producer at each attempt until the broker grants one its id.
#[nervix_primitives::test]
async fn an_emitter_whose_broker_refuses_its_producer_an_id_is_misconfigured_until_it_grants_one() {
    let cluster = cluster(1, 1);
    refuse_producer_ids(&cluster);
    let mut emitter = idempotent_emitter(&cluster, confirmed(1, ANSWERED)).await;

    for attempt in 0..3 {
        if attempt > 0 {
            resume(&mut emitter).await;
        }
        let refused = emitter
            .publish(vec![record(0, PARTITION_ZERO_KEYS[0], small_payload(0))])
            .await
            .into_parts();
        assert!(refused.delivered.is_empty());
        assert!(refused.rejected.is_empty());
        let Some(failure) = refused.infrastructure_error else {
            panic!("a record no producer could send stays unresolved");
        };
        assert_eq!(
            failure.current_context(),
            &EmitterWriteError::Misconfigured {
                connector: ConnectorKind::Kafka.keyword()
            },
            "{failure:?}"
        );
        assert_eq!(
            failure.downcast_ref::<ExternalErrorCode>(),
            ExternalErrorCode::new("CLUSTER_AUTHORIZATION_FAILED").as_ref()
        );
        let described = description(&failure).assured("the emitter describes its failure");
        assert!(
            described.starts_with(
                "KAFKA producer ended for good: Failed to acquire idempotence PID from broker"
            ) && described.ends_with("Cluster authorization failed"),
            "{described}"
        );
        assert!(emitter.needs_resume());
    }

    cluster.clear_request_errors(RDKafkaApiKey::InitProducerId);
    resume(&mut emitter).await;
    let granted = emitter
        .publish(vec![record(0, PARTITION_ZERO_KEYS[0], small_payload(0))])
        .await
        .into_parts();
    assert!(
        granted.infrastructure_error.is_none(),
        "the broker takes the record once it granted a producer its id: {:?}",
        granted.infrastructure_error
    );
    assert_eq!(granted.delivered, vec![EmitterRecordId::new(0)]);
    assert_eq!(stored_records(&cluster), 1);
}

/// A producer takes a `NO ACK` record into its queue before its broker refuses it an id, and gives
/// the record up once it did. A producer that replaced an ended one is therefore handed no record
/// the emitter lets go before the broker answered one, so a broker that refuses every producer
/// costs none of the records the emitter publishes meanwhile.
#[nervix_primitives::test]
async fn a_no_ack_emitter_keeps_its_records_while_its_broker_refuses_every_producer() {
    let cluster = cluster(1, 1);
    refuse_producer_ids(&cluster);
    let mut emitter = idempotent_emitter(&cluster, BrokerPublishingMode::NoAck).await;
    producer_ended(&mut emitter).await;

    for _attempt in 0..3 {
        answers_served(&emitter).await;
        resume(&mut emitter).await;
        let refused = emitter
            .publish(vec![
                record(0, PARTITION_ZERO_KEYS[0], small_payload(0)),
                record(1, PARTITION_ZERO_KEYS[0], small_payload(1)),
            ])
            .await
            .into_parts();
        assert!(
            refused.delivered.is_empty(),
            "a record the broker never saw is not delivered"
        );
        assert!(refused.rejected.is_empty());
        let Some(failure) = refused.infrastructure_error else {
            panic!("records no producer could send stay unresolved");
        };
        assert_eq!(
            failure.current_context(),
            &EmitterWriteError::Misconfigured {
                connector: ConnectorKind::Kafka.keyword()
            },
            "{failure:?}"
        );
        assert!(emitter.needs_resume());
    }

    cluster.clear_request_errors(RDKafkaApiKey::InitProducerId);
    answers_served(&emitter).await;
    resume(&mut emitter).await;
    let granted = emitter
        .publish(vec![
            record(0, PARTITION_ZERO_KEYS[0], small_payload(0)),
            record(1, PARTITION_ZERO_KEYS[0], small_payload(1)),
        ])
        .await
        .into_parts();
    assert!(
        granted.infrastructure_error.is_none(),
        "the broker takes the records once it granted a producer its id: {:?}",
        granted.infrastructure_error
    );
    assert_eq!(
        granted.delivered,
        vec![EmitterRecordId::new(0), EmitterRecordId::new(1)]
    );
    let finished = emitter.finish(Instant::now() + ANSWERED).await;
    assert!(
        finished.is_ok(),
        "the producer sends what it queues: {finished:?}"
    );
    assert_eq!(
        stored_records(&cluster),
        2,
        "the broker stored each record the emitter kept, once"
    );
}

/// A `NO ACK` publish hands a producer that replaced an ended one a single record and waits for its
/// answer. The answer shows that the broker takes what the producer sends, so the rest follow as
/// the mode promises, without waiting for theirs.
#[nervix_primitives::test]
async fn a_no_ack_publish_waits_for_the_first_answer_through_a_producer_that_replaced_an_ended_one()
{
    let cluster = cluster(1, 1);
    let mut emitter = idempotent_emitter(&cluster, BrokerPublishingMode::NoAck).await;
    replace_ended_producer(&cluster, &mut emitter).await;

    answer_after(&cluster, HELD_ROUND_TRIP);
    {
        let mut publishing = emitter.publish(vec![
            record(0, PARTITION_ZERO_KEYS[0], small_payload(0)),
            record(1, PARTITION_ZERO_KEYS[0], small_payload(1)),
        ]);
        let waited = timeout(Duration::from_millis(500), &mut publishing).await;
        assert!(
            waited.is_err(),
            "the publish keeps the first record until the broker answers it"
        );
        answer_after(&cluster, Duration::ZERO);
        let answered = timeout(ANSWERED, publishing)
            .await
            .assured("the broker answers once it is let go")
            .into_parts();
        assert!(answered.infrastructure_error.is_none());
        assert_eq!(
            answered.delivered,
            vec![EmitterRecordId::new(0), EmitterRecordId::new(1)]
        );
    }

    // The producer is trusted from now on: a broker that answers nothing holds no publish back.
    answer_after(&cluster, HELD_ROUND_TRIP);
    let unanswered = timeout(
        ANSWERED,
        emitter.publish(vec![record(2, PARTITION_ZERO_KEYS[0], small_payload(2))]),
    )
    .await
    .assured("a trusted producer's publish waits for no answer")
    .into_parts();
    assert_eq!(unanswered.delivered, vec![EmitterRecordId::new(2)]);
    answer_after(&cluster, Duration::ZERO);
}

/// A lingering producer holds its records back to batch them. The one record a producer on trial is
/// handed is all the others wait for, so it leaves at once.
#[nervix_primitives::test]
async fn a_lingering_producer_on_trial_sends_its_record_at_once() {
    let cluster = cluster(1, 1);
    refuse_producer_ids(&cluster);
    let mut entries = IDEMPOTENT.to_vec();
    entries.push(("linger.ms", "120000"));
    let mut emitter = emitter_on(
        &cluster,
        &entries,
        BrokerPublishingMode::NoAck,
        Executor::default(),
    )
    .await;
    producer_ended(&mut emitter).await;
    cluster.clear_request_errors(RDKafkaApiKey::InitProducerId);
    resume(&mut emitter).await;

    let outcome = timeout(
        ANSWERED,
        emitter.publish(vec![
            record(0, PARTITION_ZERO_KEYS[0], small_payload(0)),
            record(1, PARTITION_ZERO_KEYS[0], small_payload(1)),
        ]),
    )
    .await
    .assured("the record on trial does not linger for two minutes")
    .into_parts();

    assert!(outcome.infrastructure_error.is_none());
    assert_eq!(
        outcome.delivered,
        vec![EmitterRecordId::new(0), EmitterRecordId::new(1)]
    );
    assert_eq!(stored_records(&cluster), 1);
    assert_eq!(emitter.retained_records(), 1, "the second record lingers");
}

/// A broker that refuses the record on trial for good answered through the producer, so the trial
/// is over: that record is rejected and the ones after it are handed over.
#[nervix_primitives::test]
async fn a_record_its_broker_refuses_for_good_ends_the_trial_of_its_producer() {
    let cluster = cluster(1, 1);
    let mut emitter = idempotent_emitter(&cluster, BrokerPublishingMode::NoAck).await;
    replace_ended_producer(&cluster, &mut emitter).await;

    cluster.request_errors(
        RDKafkaApiKey::Produce,
        &[RDKafkaRespErr::RD_KAFKA_RESP_ERR_MSG_SIZE_TOO_LARGE],
    );
    let outcome = emitter
        .publish(vec![
            record(0, PARTITION_ZERO_KEYS[0], small_payload(0)),
            record(1, PARTITION_ZERO_KEYS[0], small_payload(1)),
        ])
        .await
        .into_parts();

    assert!(outcome.infrastructure_error.is_none());
    assert_eq!(outcome.delivered, vec![EmitterRecordId::new(1)]);
    let rejected = outcome
        .rejected
        .iter()
        .map(|rejected| rejected.id)
        .collect::<Vec<_>>();
    assert_eq!(rejected, vec![EmitterRecordId::new(0)]);
    let finished = emitter
        .finish(Instant::now() + ANSWERED)
        .await
        .assured("the broker takes the record handed over after the trial");
    assert_eq!(finished, EmitterFinish::Flushed);
    assert_eq!(stored_records(&cluster), 1);
}

/// An emitter has one producer at a time. A resume waits for the ended producer's blocking
/// retirement. The next resume continues that wait if the host stops the first one.
#[nervix_primitives::test]
async fn a_resume_opens_another_producer_once_the_ended_one_is_destroyed() {
    let cluster = cluster(1, 1);
    let executor = single_connector_worker();
    let mut emitter = emitter_on(
        &cluster,
        &IDEMPOTENT,
        confirmed(1, ANSWERED),
        executor.clone(),
    )
    .await;
    answer_next_write_out_of_sequence(&cluster);
    let refused = emitter
        .publish(vec![record(0, PARTITION_ZERO_KEYS[0], small_payload(0))])
        .await
        .into_parts();
    assert!(refused.infrastructure_error.is_some());
    let busy = BusyConnectorWorker::fill(&executor).await;
    let before = executor.connector_blocking();

    {
        let mut resuming = emitter.resume();
        let first_poll =
            poll_fn(|context| Poll::Ready(Pin::new(&mut resuming).poll(context))).await;
        assert!(
            first_poll.is_pending(),
            "the ended producer's retirement waits for a connector permit"
        );
    }
    assert!(emitter.needs_resume(), "no producer is opened meanwhile");
    let unpublished = emitter
        .publish(vec![record(0, PARTITION_ZERO_KEYS[0], small_payload(0))])
        .await
        .into_parts();
    let failure = unpublished
        .infrastructure_error
        .assured("an emitter without a producer publishes nothing");
    assert_eq!(
        failure.current_context(),
        &EmitterWriteError::NotInitialized {
            connector: ConnectorKind::Kafka.keyword()
        }
    );
    let finished = emitter
        .finish(Instant::now() + ANSWERED)
        .await
        .assured("an emitter without a producer holds nothing to send");
    assert_eq!(finished, EmitterFinish::NothingHeld);
    busy.release().await;
    resume(&mut emitter).await;

    let completed = before.completed + 3;
    connector_workers_reach(
        &executor,
        "both fixture operations and the producer's retirement have finished",
        |calls| calls.completed >= completed,
    )
    .await;
    assert_eq!(executor.connector_blocking().completed, completed);
    let charge = u64::try_from(std::mem::size_of::<KafkaProducer>())
        .assured("a producer handle's size fits in u64");
    assert_eq!(
        executor.snapshot().commands_memory.reserved_bytes,
        charge,
        "only the producer the resume opened holds the charge of its retirement"
    );
    let retried = emitter
        .publish(vec![record(0, PARTITION_ZERO_KEYS[0], small_payload(0))])
        .await
        .into_parts();
    assert_eq!(retried.delivered, vec![EmitterRecordId::new(0)]);
}

/// Destroying a producer gives up the records it sent and waits for, so a resume replaces an ended
/// one only once every record it holds has been answered. A held polling thread keeps the answer to
/// one of them here.
#[nervix_primitives::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_resume_keeps_an_ended_producer_until_the_records_it_sent_are_answered() {
    let cluster = cluster(1, 1);
    // The broker stays down until the probe's answer is awaited, so the probe's report cannot
    // arrive before the hold's waker is registered for it.
    cluster
        .broker_down(1)
        .assured("the mock cluster takes broker 1 down");
    let executor = Executor::default();
    let mut emitter = emitter_on(
        &cluster,
        &IDEMPOTENT,
        BrokerPublishingMode::NoAck,
        executor.clone(),
    )
    .await;
    let hold = PollingThreadHold::waker();
    let mut probe = awaited_hand_over(
        &emitter,
        record(0, PARTITION_ZERO_KEYS[0], small_payload(0)),
    );
    let polled = Pin::new(&mut probe).poll(&mut Context::from_waker(&hold.waker));
    assert!(polled.is_pending(), "no broker is up to answer the probe");
    cluster
        .broker_up(1)
        .assured("the mock cluster brings broker 1 up");
    timeout(ANSWERED, hold.held)
        .await
        .assured("the polling thread serves the probe's delivery report in time")
        .assured("the hold tells the test the thread it holds");
    answer_next_write_out_of_sequence(&cluster);
    let taken = emitter
        .publish(vec![record(1, PARTITION_ZERO_KEYS[0], small_payload(1))])
        .await
        .into_parts();
    assert_eq!(taken.delivered, vec![EmitterRecordId::new(1)]);
    producer_ended(&mut emitter).await;
    let before = executor.connector_blocking();

    let resumed = timeout(ANSWERED, emitter.resume())
        .await
        .assured("a resume that keeps the ended producer waits for nothing");
    let Err(refused) = resumed else {
        panic!("a producer with an unanswered record is not replaced");
    };

    assert_eq!(
        refused.current_context(),
        &EmitterLifecycleError::Resume {
            connector: ConnectorKind::Kafka.keyword()
        }
    );
    assert_eq!(
        refused.downcast_ref::<KafkaProducerUnanswered>(),
        Some(&KafkaProducerUnanswered { records: 1 })
    );
    assert_eq!(
        refused.downcast_ref::<KafkaProducerEnded>(),
        Some(&KafkaProducerEnded {
            code: RDKafkaErrorCode::OutOfOrderSequenceNumber
        })
    );
    let described = description(&refused).assured("the emitter describes its failure");
    assert!(
        described.starts_with("KAFKA producer ended for good: ")
            && described.ends_with("; the broker has not answered 1 of the records it sent"),
        "{described}"
    );
    assert_eq!(
        executor.connector_blocking().submitted,
        before.submitted,
        "the ended producer is kept"
    );
    drop(hold.release);
    answers_served(&emitter).await;
    resume(&mut emitter).await;
    let published = emitter
        .publish(vec![record(2, PARTITION_ZERO_KEYS[0], small_payload(2))])
        .await
        .into_parts();
    assert_eq!(published.delivered, vec![EmitterRecordId::new(2)]);
    assert_eq!(
        stored_records(&cluster),
        2,
        "the broker stored the probe and the record sent through the producer opened last"
    );
}

/// An emitter whose records name their partition looks its topic's partitions up through its
/// producer before every publish, and through the one opened in place of an ended one like through
/// its first.
#[nervix_primitives::test]
async fn an_emitter_that_names_partitions_looks_them_up_through_the_producer_that_replaced_an_ended_one()
 {
    let cluster = cluster(1, 2);
    let mut config = emitter_config(&cluster, &IDEMPOTENT, confirmed(1, ANSWERED));
    config.partition_from_branch = true;
    let mut emitter =
        KafkaTopicEmitter::open(config, FakeEmitterHost::on(Executor::default()).host())
            .await
            .assured("librdkafka accepts the test producer configuration");
    resume(&mut emitter).await;
    let to_partition_one = |index: usize| {
        EmitterRecord::new(
            EmitterRecordId::new(index),
            Some(Arc::new(RecordDestination {
                key: None,
                source_partition: Some(1),
            })),
            small_payload(index),
            Vec::new(),
            Timestamp::from_unix_nanos(0),
        )
    };
    let first = emitter
        .publish(vec![to_partition_one(0)])
        .await
        .into_parts();
    assert_eq!(first.delivered, vec![EmitterRecordId::new(0)]);

    answer_next_write_out_of_sequence(&cluster);
    let refused = emitter
        .publish(vec![to_partition_one(1)])
        .await
        .into_parts();
    assert!(refused.infrastructure_error.is_some());
    resume(&mut emitter).await;
    let retried = emitter
        .publish(vec![to_partition_one(1)])
        .await
        .into_parts();

    assert_eq!(retried.delivered, vec![EmitterRecordId::new(1)]);
    assert_eq!(
        stored_records(&cluster),
        0,
        "every record went to the partition it names"
    );
}

/// A broker that refuses the client is the operator's to repair, also while the ended producer
/// still awaits answers, and any other end is the producer's alone.
#[test]
fn an_unanswered_end_is_misconfigured_where_the_broker_refuses_the_client() {
    for (code, failed) in [
        (
            RDKafkaErrorCode::ClusterAuthorizationFailed,
            EmitterLifecycleError::ResumeMisconfigured {
                connector: ConnectorKind::Kafka.keyword(),
            },
        ),
        (
            RDKafkaErrorCode::UnsupportedFeature,
            EmitterLifecycleError::Resume {
                connector: ConnectorKind::Kafka.keyword(),
            },
        ),
    ] {
        let end = KafkaProducerEnd {
            ended: KafkaProducerEnded { code },
            reason: "librdkafka's account".to_owned(),
        };

        let refused = end.unanswered(2);

        assert_eq!(refused.current_context(), &failed);
        assert_eq!(
            refused.downcast_ref::<KafkaProducerUnanswered>(),
            Some(&KafkaProducerUnanswered { records: 2 })
        );
        assert_eq!(
            description(&refused),
            Some(
                "KAFKA producer ended for good: librdkafka's account; the broker has not answered \
                 2 of the records it sent"
                    .to_owned()
            )
        );
    }
}
