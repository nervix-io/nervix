//! What the answers of a Pulsar broker mean for the Pulsar entities.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** The outcomes the Pulsar entities declare: a broker's refusal of a client's
//!   credential and of a role that may not use a topic, its answer that a topic or a subscription
//!   does not exist where it creates none, the two reasons of its `NotAllowedError` that refuse one
//!   message for good, and a message larger than the maximum message size its broker announced.
//! - **Depends on.** The shared outcome declarations.
//! - **Must not know.** The Pulsar driver, how an answer is read, or how the host waits after one.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use crate::{
    ConnectorOutcome, ExternalCodeDeclaration, ExternalOutcomeDeclaration, ExternalResponseCode,
};

/// The `ServerError` a Pulsar broker answers a credential it does not accept with, when the client
/// connects.
pub const PULSAR_AUTHENTICATION_ERROR: &str = "AuthenticationError";

/// The `ServerError` a Pulsar broker answers with when the client's role may not do what it asked
/// on a topic, such as producing to it, consuming from it or looking it up.
pub const PULSAR_AUTHORIZATION_ERROR: &str = "AuthorizationError";

/// The `ServerError` a Pulsar broker answers with when a topic does not exist and its namespace's
/// policy lets the broker create none.
pub const PULSAR_TOPIC_NOT_FOUND: &str = "TopicNotFound";

/// The `ServerError` a Pulsar broker answers a consumer's join with when its subscription does not
/// exist and the namespace's policy lets the broker create none.
pub const PULSAR_SUBSCRIPTION_NOT_FOUND: &str = "SubscriptionNotFound";

/// The `ServerError` a Pulsar broker refuses one message with. The reason the broker gives beside
/// it tells why, and only the reasons the emitter declares refuse the message for good.
pub const PULSAR_NOT_ALLOWED_ERROR: &str = "NotAllowedError";

/// What the reason of a Pulsar broker's `NotAllowedError` begins with when a message is larger than
/// its topic's `maxMessageSize` policy allows. The protocol gives that refusal no code of its own.
pub const PULSAR_TOPIC_SIZE_REFUSAL: &str = "Exceed maximum message size";

/// What the reason of a Pulsar broker's `NotAllowedError` begins with when a message is due further
/// ahead than its namespace's or topic's maximum delivery delay allows.
pub const PULSAR_DELIVERY_DELAY_REFUSAL: &str = "Exceeds max allowed delivery delay";

/// What the Pulsar outcomes call a message larger than the maximum message size its broker
/// announced when the client connected. The client refuses it before it writes it, so no answer of
/// the broker names it and none carries a code.
pub const PULSAR_MAX_MESSAGE_SIZE_EXCEEDED: &str = "maxMessageSize exceeded";

const CREDENTIAL_REFUSED: ExternalOutcomeDeclaration = ExternalOutcomeDeclaration {
    answer: ExternalResponseCode::Code(PULSAR_AUTHENTICATION_ERROR),
    outcome: ConnectorOutcome::Misconfiguration,
};

const ROLE_REFUSED: ExternalOutcomeDeclaration = ExternalOutcomeDeclaration {
    answer: ExternalResponseCode::Code(PULSAR_AUTHORIZATION_ERROR),
    outcome: ConnectorOutcome::Misconfiguration,
};

const TOPIC_MISSING: ExternalOutcomeDeclaration = ExternalOutcomeDeclaration {
    answer: ExternalResponseCode::Code(PULSAR_TOPIC_NOT_FOUND),
    outcome: ConnectorOutcome::Misconfiguration,
};

const SUBSCRIPTION_MISSING: ExternalOutcomeDeclaration = ExternalOutcomeDeclaration {
    answer: ExternalResponseCode::Code(PULSAR_SUBSCRIPTION_NOT_FOUND),
    outcome: ConnectorOutcome::Misconfiguration,
};

const OVER_TOPIC_MAXIMUM: ExternalOutcomeDeclaration = ExternalOutcomeDeclaration {
    answer: ExternalResponseCode::CodeWithText {
        code: PULSAR_NOT_ALLOWED_ERROR,
        text: PULSAR_TOPIC_SIZE_REFUSAL,
    },
    outcome: ConnectorOutcome::RecordRejection,
};

const OVER_DELIVERY_DELAY: ExternalOutcomeDeclaration = ExternalOutcomeDeclaration {
    answer: ExternalResponseCode::CodeWithText {
        code: PULSAR_NOT_ALLOWED_ERROR,
        text: PULSAR_DELIVERY_DELAY_REFUSAL,
    },
    outcome: ConnectorOutcome::RecordRejection,
};

const OVER_ANNOUNCED_MAXIMUM: ExternalOutcomeDeclaration = ExternalOutcomeDeclaration {
    answer: ExternalResponseCode::Code(PULSAR_MAX_MESSAGE_SIZE_EXCEEDED),
    outcome: ConnectorOutcome::RecordRejection,
};

/// What a PULSAR TOPIC ingestor's broker answers mean: a refused credential, a role that may not
/// consume from or look up the topic, and a topic or a subscription the broker does not have and
/// creates none of are the ingestor's setup's. Every other answer, an ended connection and a busy
/// subscription included, is transient.
pub(super) const TOPIC_INGESTOR_OUTCOMES: &[ExternalOutcomeDeclaration] = &[
    CREDENTIAL_REFUSED,
    ROLE_REFUSED,
    TOPIC_MISSING,
    SUBSCRIPTION_MISSING,
];

/// What a PULSAR TOPIC emitter's broker answers mean, beside the `ServerError` an error route
/// reads.
///
/// A refused credential, a role that may not produce to or look up the topic, and a topic the
/// broker does not have and creates none of are the emitter's setup's: its topic is the same for
/// every message, so no message of it could be taken. A message larger than the topic's
/// `maxMessageSize`, one due further ahead than the topic's maximum delivery delay, and one larger
/// than the maximum message size the broker announced reject that message. Every other answer,
/// a `NotAllowedError` with another reason included, is transient.
pub const PULSAR_TOPIC_EMITTER_CODES: ExternalCodeDeclaration = ExternalCodeDeclaration {
    space: "Pulsar protocol ServerError",
    form: "the name of the ServerError value the broker answered with",
    example: "NotAllowedError",
    outcomes: &[
        CREDENTIAL_REFUSED,
        ROLE_REFUSED,
        TOPIC_MISSING,
        OVER_TOPIC_MAXIMUM,
        OVER_DELIVERY_DELAY,
        OVER_ANNOUNCED_MAXIMUM,
    ],
};
