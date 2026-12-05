//! What the answers of a NATS server mean for the NATS entities.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** The outcomes the NATS entities declare: a server's refusal of a client's login, its
//!   notice that it refused one publish or one subscription on a subject the client may not use,
//!   the JetStream API error codes of a missing stream or consumer, of a subject another stream
//!   captures and of a message larger than its stream takes, a JetStream publish no stream
//!   answered, and a message larger than the `max_payload` its server announced.
//! - **Depends on.** The shared outcome declarations.
//! - **Must not know.** The NATS driver, how an answer is read, or how the host waits after one.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use crate::{
    ConnectorOutcome, ExternalCodeDeclaration, ExternalOutcomeDeclaration, ExternalResponseCode,
};

/// What a NATS server answers a client whose login it refuses: the text of its `-ERR`, which
/// ends the connection before the client is connected.
pub const NATS_AUTHORIZATION_VIOLATION: &str = "Authorization Violation";

/// What begins a NATS server's notice that it refused one publish of a client that is logged in,
/// on a subject that client may not publish to. The subject follows it in quotes. The server
/// answers the publish with nothing else: it drops the message, and a request the message carried
/// waits for an answer that never comes.
pub const NATS_PUBLISH_PERMISSION_VIOLATION: &str = "Permissions Violation for Publish to";

/// What begins a NATS server's notice that it refused one subscription of a client that is logged
/// in, on a subject that client may not subscribe to. The subject follows it in quotes, with the
/// queue group the subscription joins, where it joins one. The server delivers nothing to that
/// subscription.
pub const NATS_SUBSCRIPTION_PERMISSION_VIOLATION: &str =
    "Permissions Violation for Subscription to";

/// What the NATS outcomes call a JetStream publish no stream answered: no stream captures the
/// subject, so the server answers with its no-responders status, which carries no JetStream error
/// code.
pub const NATS_NO_RESPONDERS: &str = "no responders";

/// What the NATS outcomes call a message larger than the `max_payload` its server announced. The
/// client refuses it before it writes it, so no answer of the server names it and none carries a
/// code.
pub const NATS_MAX_PAYLOAD_EXCEEDED: &str = "max_payload exceeded";

const LOGIN_REFUSED: ExternalOutcomeDeclaration = ExternalOutcomeDeclaration {
    answer: ExternalResponseCode::Code(NATS_AUTHORIZATION_VIOLATION),
    outcome: ConnectorOutcome::Misconfiguration,
};

const PUBLISH_REFUSED: ExternalOutcomeDeclaration = ExternalOutcomeDeclaration {
    answer: ExternalResponseCode::Text(NATS_PUBLISH_PERMISSION_VIOLATION),
    outcome: ConnectorOutcome::Misconfiguration,
};

const SUBSCRIPTION_REFUSED: ExternalOutcomeDeclaration = ExternalOutcomeDeclaration {
    answer: ExternalResponseCode::Text(NATS_SUBSCRIPTION_PERMISSION_VIOLATION),
    outcome: ConnectorOutcome::Misconfiguration,
};

/// `JSStreamNotFoundErr`: JetStream has no stream of the name it was asked for.
const STREAM_MISSING: ExternalOutcomeDeclaration = ExternalOutcomeDeclaration {
    answer: ExternalResponseCode::Number(10059),
    outcome: ConnectorOutcome::Misconfiguration,
};

/// `JSConsumerNotFoundErr`: the stream has no consumer of the name it was asked for.
const CONSUMER_MISSING: ExternalOutcomeDeclaration = ExternalOutcomeDeclaration {
    answer: ExternalResponseCode::Number(10014),
    outcome: ConnectorOutcome::Misconfiguration,
};

const NO_STREAM_ANSWERED: ExternalOutcomeDeclaration = ExternalOutcomeDeclaration {
    answer: ExternalResponseCode::Code(NATS_NO_RESPONDERS),
    outcome: ConnectorOutcome::Misconfiguration,
};

/// `JSStreamNotMatchErr`: the stream that captures the subject is not the stream a message names.
const STREAM_MISMATCH: ExternalOutcomeDeclaration = ExternalOutcomeDeclaration {
    answer: ExternalResponseCode::Number(10060),
    outcome: ConnectorOutcome::Misconfiguration,
};

/// `JSStreamMessageExceedsMaximumErr`: the message is larger than its stream's maximum message
/// size.
const OVER_STREAM_MAXIMUM: ExternalOutcomeDeclaration = ExternalOutcomeDeclaration {
    answer: ExternalResponseCode::Number(10054),
    outcome: ConnectorOutcome::RecordRejection,
};

const OVER_MAX_PAYLOAD: ExternalOutcomeDeclaration = ExternalOutcomeDeclaration {
    answer: ExternalResponseCode::Code(NATS_MAX_PAYLOAD_EXCEEDED),
    outcome: ConnectorOutcome::RecordRejection,
};

/// What a NATS SUBJECT ingestor's server answers mean: a refused login, and a refused
/// subscription to the ingestor's subject, are its setup's. Every other failure, an ended
/// connection included, is transient.
pub(super) const SUBJECT_INGESTOR_OUTCOMES: &[ExternalOutcomeDeclaration] =
    &[LOGIN_REFUSED, SUBSCRIPTION_REFUSED];

/// What a NATS STREAM ingestor's server answers mean: a refused login, a refused publish of a
/// JetStream request or an acknowledgement, a refused subscription to the inbox its deliveries
/// arrive on, and a stream or consumer JetStream does not have are its setup's. Every other
/// failure, an ended connection and an unanswered request included, is transient.
pub(super) const STREAM_INGESTOR_OUTCOMES: &[ExternalOutcomeDeclaration] = &[
    LOGIN_REFUSED,
    PUBLISH_REFUSED,
    SUBSCRIPTION_REFUSED,
    STREAM_MISSING,
    CONSUMER_MISSING,
];

/// What a NATS SUBJECT emitter's server answers mean. A Core NATS server answers no publish with a
/// code, so these are declared apart from any code an error route reads: a refused login and a
/// refused publish are the emitter's setup's, and a message above the server's `max_payload`
/// rejects that message. Every other failure is transient.
pub(super) const SUBJECT_EMITTER_OUTCOMES: &[ExternalOutcomeDeclaration] =
    &[LOGIN_REFUSED, PUBLISH_REFUSED, OVER_MAX_PAYLOAD];

/// What a NATS STREAM emitter's server answers mean, beside the JetStream error code an error
/// route reads.
///
/// A refused login, a refused publish or subscription, a stream JetStream does not have, a
/// publish no stream answered and one another stream captured are the emitter's setup's: its
/// stream and its subject are the same for every message, so no message of it could be taken. A
/// message larger than its stream's maximum message size, or than the server's `max_payload`,
/// rejects that message. Every other answer is transient.
pub const NATS_STREAM_EMITTER_CODES: ExternalCodeDeclaration = ExternalCodeDeclaration {
    space: "JetStream API error code",
    form: "a decimal number, the err_code of the server's JetStream error",
    example: "10060",
    outcomes: &[
        LOGIN_REFUSED,
        PUBLISH_REFUSED,
        SUBSCRIPTION_REFUSED,
        STREAM_MISSING,
        NO_STREAM_ANSWERED,
        STREAM_MISMATCH,
        OVER_STREAM_MAXIMUM,
        OVER_MAX_PAYLOAD,
    ],
};
