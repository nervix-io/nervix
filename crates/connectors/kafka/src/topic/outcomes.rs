//! The Kafka driver's typed reply codes as connector outcomes.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Reading and classifying driver codes through the Kafka entity declarations.
//! - **Depends on.** The Kafka topic declarations and librdkafka's error vocabulary.
//! - **Must not know.** How the host schedules a retry or completes a record.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "classifies the Kafka driver's typed replies")
)]

use nervix_connector::IngestorConnector as _;
use nervix_models::{
    ConnectorOutcome, EmitterEntityCapabilities, ExternalOutcomeDeclaration, ExternalResponseCode,
    IngestorEntityCapabilities, KAFKA_AUTHENTICATION_REFUSALS,
};
use rdkafka::error::RDKafkaErrorCode;

use super::{KafkaTopicEmitter, KafkaTopicIngestor};

fn classify(
    declared: &[ExternalOutcomeDeclaration],
    code: Option<RDKafkaErrorCode>,
) -> ConnectorOutcome {
    let Some(code) = code else {
        return ConnectorOutcome::Transient;
    };
    let Some(name) = code.name() else {
        return ConnectorOutcome::Transient;
    };
    ExternalOutcomeDeclaration::outcome_of(declared, ExternalResponseCode::Code(&name))
        .unwrap_or(ConnectorOutcome::Transient)
}

pub(super) fn emitter_outcome(code: Option<RDKafkaErrorCode>) -> ConnectorOutcome {
    let Some(declaration) = EmitterEntityCapabilities::of(KafkaTopicEmitter::KIND).external_code
    else {
        return ConnectorOutcome::Transient;
    };
    classify(declaration.outcomes, code)
}

pub(super) fn ingestor_outcome(code: Option<RDKafkaErrorCode>) -> ConnectorOutcome {
    classify(
        IngestorEntityCapabilities::external_outcomes_of(KafkaTopicIngestor::KIND),
        code,
    )
}

/// An error on a named metadata request or subscription that confirms absence of that topic.
pub(super) fn names_missing_topic(code: RDKafkaErrorCode) -> bool {
    matches!(
        code,
        RDKafkaErrorCode::UnknownTopicOrPartition | RDKafkaErrorCode::UnknownTopic
    )
}

/// Whether `code` refuses the client's credentials, as the authentication section of the Kafka
/// outcome table declares it.
///
/// SASL may fail before a metadata request can be sent. librdkafka publishes that failure on
/// the client's event queue separately from the interrupted metadata call.
pub(super) fn is_authentication_refusal(code: RDKafkaErrorCode) -> bool {
    let Some(name) = code.name() else {
        return false;
    };
    let answer = ExternalResponseCode::Code(&name);
    ExternalOutcomeDeclaration::outcome_of(KAFKA_AUTHENTICATION_REFUSALS, answer).is_some()
}
