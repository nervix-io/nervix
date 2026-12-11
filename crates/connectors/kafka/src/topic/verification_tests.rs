//! How a Kafka emitter's check of its topic reads each answer its lookup gets.
//!
//! Outside the layer order: a harness.
//! - **Owns.** Regressions for the topic check the host runs before it marks the emitter ready, and
//!   for the partition lookup a publish makes for records that name their partition, each through
//!   the production emitter and a real librdkafka producer: a topic the broker does not have, one
//!   the broker refuses the client access to, a lookup refused for the client's credentials, and a
//!   lookup the broker cannot answer.
//! - **Depends on.** The connector contract and its scripted host, the bounded executor and
//!   librdkafka's mock broker.
//! - **Must not know.** Runtime graph ownership, registry Models or cluster placement.

use std::time::Duration;

use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector::{
    BrokerPublishingMode, EmitterConnector as _, EmitterLifecycle as _, EmitterRecord,
    EmitterRecordId, EmitterWriteError, EntityVerificationError, MissingExternalEntity,
    RecordDestination, RecordEmitter as _,
};
use nervix_connector_fake::FakeEmitterHost;
use nervix_execution::Executor;
use nervix_models::{ConnectorKind, ExternalErrorCode, Timestamp};
use nervix_primitives::{sync::Arc, time::Instant};
use rdkafka::{
    error::{KafkaError, RDKafkaErrorCode},
    mocking::MockCluster,
    producer::DefaultProducerContext,
    types::RDKafkaRespErr,
};

use super::{
    KafkaTopicEmitter,
    publish_tests::{TOPIC, cluster, emitter_config, emitter_on, small_payload},
};

/// A client that never asks its broker to create the topic it looks up, so a broker answers a
/// lookup of a topic it does not have with `UNKNOWN_TOPIC_OR_PART`.
const NO_TOPIC_CREATION: [(&str, &str); 1] = [("allow.auto.create.topics", "false")];

/// How long a lookup that gets no answer waits before it ends: half a second, so a test whose
/// lookup cannot reach a broker ends soon.
const SHORT_LOOKUP: (&str, &str) = ("socket.timeout.ms", "500");

/// A client whose credentials librdkafka refuses itself before it connects. It signs in with the
/// unsecured OAUTHBEARER token librdkafka builds from `sasl.oauthbearer.config`, which names no
/// principal here, so librdkafka cannot build the token and reports `_AUTHENTICATION` on the
/// client's event queue, as it reports a broker's SASL refusal. The client never connects, so a
/// lookup it makes ends with no answer.
const REFUSED_CREDENTIALS: [(&str, &str); 5] = [
    ("security.protocol", "SASL_PLAINTEXT"),
    ("sasl.mechanism", "OAUTHBEARER"),
    ("enable.sasl.oauthbearer.unsecure.jwt", "true"),
    ("sasl.oauthbearer.config", "lifeSeconds=60"),
    SHORT_LOOKUP,
];

/// How long a test waits for librdkafka's polling thread to have reported the refusal of the
/// client's credentials before the emitter's lookup ends.
const REFUSAL_DEADLINE: Duration = Duration::from_secs(30);

/// An emitter publishing without awaiting delivery reports to the test topic of `cluster`, through
/// a client whose entries add `entries` to the cluster's bootstrap servers.
async fn emitter(
    cluster: &MockCluster<'static, DefaultProducerContext>,
    entries: &[(&str, &str)],
) -> KafkaTopicEmitter {
    emitter_on(
        cluster,
        entries,
        BrokerPublishingMode::NoAck,
        Executor::default(),
    )
    .await
}

/// The failure of `emitter`'s check of its topic, which every test here expects to fail.
async fn failed_check(emitter: &mut KafkaTopicEmitter) -> Report<EntityVerificationError> {
    let check = emitter
        .verify_entity()
        .assured("a Kafka emitter checks its topic before it is marked ready");
    let Err(failure) = check.await else {
        panic!("the test's broker gives the topic check no usable answer");
    };
    failure
}

/// The test topic, as the entity a check names.
fn test_topic() -> String {
    TOPIC.to_string()
}

/// A broker that does not have the topic and does not create it answers the lookup with
/// `UNKNOWN_TOPIC_OR_PART`: the topic is missing, and the broker's code stays beside it.
#[nervix_primitives::test]
async fn a_topic_its_broker_does_not_have_is_missing_with_the_brokers_code() {
    let cluster = MockCluster::new(1).assured("librdkafka builds an in-process mock cluster");
    let mut emitter = emitter(&cluster, &NO_TOPIC_CREATION).await;

    let failure = failed_check(&mut emitter).await;

    assert_eq!(
        failure.current_context(),
        &EntityVerificationError::Missing(MissingExternalEntity {
            kind: "topic",
            name: test_topic(),
        })
    );
    assert_eq!(
        failure.downcast_ref::<ExternalErrorCode>(),
        ExternalErrorCode::new("UNKNOWN_TOPIC_OR_PART").as_ref()
    );
    assert_eq!(
        failure.downcast_ref::<KafkaError>(),
        Some(&KafkaError::MetadataFetch(
            RDKafkaErrorCode::UnknownTopicOrPartition
        ))
    );
}

/// A broker that refuses the client's role the topic answers the lookup with
/// `TOPIC_AUTHORIZATION_FAILED`: access to the topic was refused, which says nothing of whether it
/// exists, and the broker's code stays beside it.
#[nervix_primitives::test]
async fn a_topic_its_broker_refuses_access_to_is_refused_with_the_brokers_code() {
    let cluster = cluster(1, 1);
    cluster
        .topic_error(
            TOPIC,
            RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED,
        )
        .assured("the test topic's name holds no NUL byte");
    let mut emitter = emitter(&cluster, &[]).await;

    let failure = failed_check(&mut emitter).await;

    assert_eq!(
        failure.current_context(),
        &EntityVerificationError::Refused {
            kind: "topic",
            name: test_topic(),
        }
    );
    assert_eq!(
        failure.downcast_ref::<ExternalErrorCode>(),
        ExternalErrorCode::new("TOPIC_AUTHORIZATION_FAILED").as_ref()
    );
}

/// A lookup the client cannot send because its credentials were refused ends without an answer of
/// its own. The refusal librdkafka reported on the client's event queue explains it: access to the
/// topic was refused, with the refusal above the interrupted lookup. librdkafka raised the refusal
/// itself, so no broker code stays beside it.
///
/// librdkafka's polling thread reports the refusal while the first lookup waits, so a lookup that
/// ended before the thread did is unavailable, and the next one is refused.
#[nervix_primitives::test]
async fn a_lookup_its_client_cannot_send_for_refused_credentials_is_refused() {
    let cluster = cluster(1, 1);
    let mut emitter = emitter(&cluster, &REFUSED_CREDENTIALS).await;
    let deadline = Instant::now() + REFUSAL_DEADLINE;

    let failure = loop {
        let failure = failed_check(&mut emitter).await;
        match failure.current_context() {
            EntityVerificationError::Refused { .. } => break failure,
            EntityVerificationError::Unavailable { .. } => {
                assert!(
                    Instant::now() < deadline,
                    "librdkafka reports the refusal of the client's credentials within {}s",
                    REFUSAL_DEADLINE.as_secs()
                );
            }
            other => panic!("a lookup without an answer is never {other:?}"),
        }
    };

    assert_eq!(
        failure.current_context(),
        &EntityVerificationError::Refused {
            kind: "topic",
            name: test_topic(),
        }
    );
    let mut causes = failure
        .frames()
        .filter_map(|frame| frame.downcast_ref::<KafkaError>());
    assert_eq!(
        causes.next(),
        Some(&KafkaError::Global(RDKafkaErrorCode::Authentication)),
        "the refusal of the client's credentials explains the lookup"
    );
    let interrupted = causes
        .next()
        .assured("the interrupted lookup stays beneath the refusal");
    assert!(
        matches!(
            interrupted,
            KafkaError::MetadataFetch(
                RDKafkaErrorCode::BrokerTransportFailure | RDKafkaErrorCode::OperationTimedOut
            )
        ),
        "the lookup ended without an answer: {interrupted:?}"
    );
    assert_eq!(failure.downcast_ref::<ExternalErrorCode>(), None);
}

/// A broker that answers that the topic has no leader leaves its existence unknown: the topic is
/// unavailable for now, and the broker's code stays beside it.
#[nervix_primitives::test]
async fn a_lookup_its_broker_cannot_serve_for_now_is_unavailable_with_the_brokers_code() {
    let cluster = cluster(1, 1);
    cluster
        .topic_error(
            TOPIC,
            RDKafkaRespErr::RD_KAFKA_RESP_ERR_LEADER_NOT_AVAILABLE,
        )
        .assured("the test topic's name holds no NUL byte");
    let mut emitter = emitter(&cluster, &[]).await;

    let failure = failed_check(&mut emitter).await;

    assert_eq!(
        failure.current_context(),
        &EntityVerificationError::Unavailable {
            kind: "topic",
            name: test_topic(),
        }
    );
    assert_eq!(
        failure.downcast_ref::<ExternalErrorCode>(),
        ExternalErrorCode::new("LEADER_NOT_AVAILABLE").as_ref()
    );
}

/// A lookup that reaches no broker ends without an answer. Nothing refused the client, so the
/// failures librdkafka reports while it cannot connect explain nothing: the topic is unavailable,
/// and no broker code stays beside it.
#[nervix_primitives::test]
async fn a_lookup_that_reaches_no_broker_is_unavailable() {
    let cluster = cluster(1, 1);
    cluster
        .broker_down(1)
        .assured("broker 1 belongs to the single-broker mock cluster");
    let mut emitter = emitter(&cluster, &[SHORT_LOOKUP]).await;

    let failure = failed_check(&mut emitter).await;

    assert_eq!(
        failure.current_context(),
        &EntityVerificationError::Unavailable {
            kind: "topic",
            name: test_topic(),
        }
    );
    assert_eq!(failure.downcast_ref::<ExternalErrorCode>(), None);
    assert_eq!(
        failure
            .frames()
            .filter_map(|frame| frame.downcast_ref::<KafkaError>())
            .count(),
        1,
        "no refusal reported on the client's event queue explains the lookup"
    );
}

/// A publish of records that name their partition looks the topic's partitions up first. When the
/// lookup finds no topic, the publish ends under a misconfigured write, with the missing topic and
/// the broker's code beneath it, and no record is delivered or rejected.
#[nervix_primitives::test]
async fn a_partition_lookup_that_finds_no_topic_ends_the_publish_as_misconfigured() {
    let cluster = MockCluster::new(1).assured("librdkafka builds an in-process mock cluster");
    let mut config = emitter_config(&cluster, &NO_TOPIC_CREATION, BrokerPublishingMode::NoAck);
    config.partition_from_branch = true;
    let mut emitter =
        KafkaTopicEmitter::open(config, FakeEmitterHost::on(Executor::default()).host())
            .await
            .assured("librdkafka accepts the test producer configuration");
    emitter.resume().await.assured("the native producer starts");
    let record = EmitterRecord::new(
        EmitterRecordId::new(0),
        Some(Arc::new(RecordDestination {
            key: None,
            source_partition: Some(0),
        })),
        small_payload(0),
        Vec::new(),
        Timestamp::from_unix_nanos(0),
    );

    let parts = emitter.publish(vec![record]).await.into_parts();

    let failure = parts
        .infrastructure_error
        .assured("a publish whose partitions cannot be looked up fails");
    assert_eq!(
        failure.current_context(),
        &EmitterWriteError::Misconfigured {
            connector: ConnectorKind::Kafka.keyword(),
        }
    );
    assert_eq!(
        failure.downcast_ref::<EntityVerificationError>(),
        Some(&EntityVerificationError::Missing(MissingExternalEntity {
            kind: "topic",
            name: test_topic(),
        }))
    );
    assert_eq!(
        failure.downcast_ref::<ExternalErrorCode>(),
        ExternalErrorCode::new("UNKNOWN_TOPIC_OR_PART").as_ref()
    );
    assert!(parts.delivered.is_empty());
    assert!(parts.rejected.is_empty());
}
