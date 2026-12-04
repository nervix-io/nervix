//! Kafka outcome contract evidence from librdkafka's typed codes.
//!
//! Layer: test harness.
//! - **Owns.** The correspondence between the native code, its name, and its declared outcome.
//! - **Depends on.** The production classifier and librdkafka error vocabulary.
//! - **Must not know.** Nervix retry schedules or graph placement.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "checks the Kafka outcome table against librdkafka")
)]

use nervix_models::{
    ConnectorOutcome::{self, Misconfiguration, RecordRejection, Transient},
    EmitterDeclaration, ExternalErrorCode, IngestorDeclaration,
};
use rdkafka::error::RDKafkaErrorCode::{self, *};

use super::{
    KafkaTopicEmitter,
    outcomes::{emitter_outcome, ingestor_outcome},
};

struct Case {
    code: RDKafkaErrorCode,
    name: &'static str,
    outcome: ConnectorOutcome,
}

const fn case(code: RDKafkaErrorCode, name: &'static str, outcome: ConnectorOutcome) -> Case {
    Case {
        code,
        name,
        outcome,
    }
}

const CASES: &[Case] = &[
    case(InvalidMessage, "INVALID_MSG", RecordRejection),
    case(InvalidMessageSize, "INVALID_MSG_SIZE", RecordRejection),
    case(MessageSizeTooLarge, "MSG_SIZE_TOO_LARGE", RecordRejection),
    case(InvalidTimestamp, "INVALID_TIMESTAMP", RecordRejection),
    case(InvalidRecord, "INVALID_RECORD", RecordRejection),
    case(
        SaslAuthenticationFailed,
        "SASL_AUTHENTICATION_FAILED",
        Misconfiguration,
    ),
    case(Authentication, "_AUTHENTICATION", Misconfiguration),
    case(
        UnsupportedSASLMechanism,
        "UNSUPPORTED_SASL_MECHANISM",
        Misconfiguration,
    ),
    case(IllegalSASLState, "ILLEGAL_SASL_STATE", Misconfiguration),
    case(
        TopicAuthorizationFailed,
        "TOPIC_AUTHORIZATION_FAILED",
        Misconfiguration,
    ),
    case(
        GroupAuthorizationFailed,
        "GROUP_AUTHORIZATION_FAILED",
        Misconfiguration,
    ),
    case(
        ClusterAuthorizationFailed,
        "CLUSTER_AUTHORIZATION_FAILED",
        Misconfiguration,
    ),
    case(
        TransactionalIdAuthorizationFailed,
        "TRANSACTIONAL_ID_AUTHORIZATION_FAILED",
        Misconfiguration,
    ),
    case(
        DelegationTokenAuthorizationFailed,
        "DELEGATION_TOKEN_AUTHORIZATION_FAILED",
        Misconfiguration,
    ),
    case(
        UnknownTopicOrPartition,
        "UNKNOWN_TOPIC_OR_PART",
        Misconfiguration,
    ),
    case(UnknownTopicId, "UNKNOWN_TOPIC_ID", Misconfiguration),
    case(UnknownTopic, "_UNKNOWN_TOPIC", Misconfiguration),
    case(UnknownPartition, "_UNKNOWN_PARTITION", Misconfiguration),
    case(LeaderNotAvailable, "LEADER_NOT_AVAILABLE", Transient),
    case(BrokerTransportFailure, "_TRANSPORT", Transient),
    case(QueueFull, "_QUEUE_FULL", Transient),
    case(MessageTimedOut, "_MSG_TIMED_OUT", Transient),
];

fn assert_case(case: &Case) {
    assert_eq!(case.code.name().as_deref(), Some(case.name));
    assert_eq!(
        emitter_outcome(Some(case.code)),
        case.outcome,
        "{}",
        case.name
    );
    let ingestor = match case.outcome {
        RecordRejection => Transient,
        outcome => outcome,
    };
    assert_eq!(ingestor_outcome(Some(case.code)), ingestor, "{}", case.name);
    let broker_code = if case.name.starts_with('_') {
        None
    } else {
        ExternalErrorCode::new(case.name)
    };
    assert_eq!(KafkaTopicEmitter::broker_code_name(case.code), broker_code);
}

#[test]
fn each_declared_kafka_code_matches_the_driver_name_and_outcome() {
    for case in CASES {
        assert_case(case);
    }
    let emitter = nervix_models::KafkaTopicEmitter::CAPABILITIES
        .external_code
        .expect("the emitter declares its response codes");
    assert_eq!(
        emitter.outcomes.len(),
        CASES
            .iter()
            .filter(|case| case.outcome != Transient)
            .count()
    );
    assert_eq!(
        nervix_models::KafkaTopicIngestor::EXTERNAL_OUTCOMES.len(),
        CASES
            .iter()
            .filter(|case| case.outcome == Misconfiguration)
            .count()
    );
    assert_eq!(emitter_outcome(None), Transient);
    assert_eq!(ingestor_outcome(None), Transient);
}

#[test]
fn bolero_kafka_driver_codes_keep_their_declared_outcomes() {
    bolero::check!()
        .with_iterations(128)
        .with_max_len(32)
        .for_each(|bytes: &[u8]| {
            for &byte in bytes {
                assert_case(&CASES[usize::from(byte) % CASES.len()]);
            }
        });
}
