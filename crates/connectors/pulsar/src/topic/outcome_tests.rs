//! Every answer of a Pulsar broker against the outcomes the Pulsar entities declare.
//!
//! Layer: test harness.
//! - **Owns.** Every server error of the Pulsar protocol with a reason the emitter declares, one it
//!   does not, generated text or none, and the outcome each must take on the emitter and the
//!   ingestor, written out apart from their declarations.
//! - **Depends on.** The emitter's and the ingestor's classification of a broker's answer and the
//!   driver's error types.
//! - **Must not know.** A broker's wire protocol or how the host waits after an outcome.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_connector::{EntityVerificationError, IngestorConnector as _};
use nervix_models::ConnectorOutcome;

use super::{
    PulsarConnectionError, PulsarError, PulsarProducerError, PulsarRefusal, PulsarSendFailure,
    PulsarServerError, PulsarSetupRefusal, PulsarTopicIngestor, answered_server_error,
};

/// The topic the classification names.
const TOPIC: &str = "persistent://public/default/orders";

/// The answers that are the emitter's setup, as the Pulsar manuals state them.
const EMITTER_SETUP: [PulsarServerError; 3] = [
    PulsarServerError::AuthenticationError,
    PulsarServerError::AuthorizationError,
    PulsarServerError::TopicNotFound,
];

/// The answers that are the ingestor's setup, as the Pulsar manuals state them.
const INGESTOR_SETUP: [PulsarServerError; 4] = [
    PulsarServerError::AuthenticationError,
    PulsarServerError::AuthorizationError,
    PulsarServerError::TopicNotFound,
    PulsarServerError::SubscriptionNotFound,
];

/// The beginnings of the two reasons of a `NotAllowedError` that refuse one message for good, as
/// Pulsar's broker writes them.
const MESSAGE_REFUSALS: [&str; 2] = [
    "Exceed maximum message size",
    "Exceeds max allowed delivery delay",
];

/// A reason the broker gives: one of the two that refuse a message, a shadow topic's refusal of
/// every message, text the input generates, an empty one, or none.
fn reason(choice: u8, generated: &[u8]) -> Option<String> {
    match choice % 6 {
        0 => None,
        1 => Some(format!(
            "Exceed maximum message size: {} > 1048576",
            u16::from_le_bytes([generated[0], generated[1]])
        )),
        2 => Some(format!(
            "Exceeds max allowed delivery delay of {} milliseconds",
            u16::from_le_bytes([generated[0], generated[1]])
        )),
        3 => Some("Cannot send messages to a shadow topic".to_string()),
        4 => Some(String::from_utf8_lossy(generated).into_owned()),
        _ => Some(String::new()),
    }
}

#[test]
fn bolero_broker_answers_keep_the_outcome_their_entity_declares() {
    bolero::check!()
        .with_type::<[u8; 40]>()
        .with_iterations(256)
        .for_each(|data| {
            let Ok(kind) = PulsarServerError::try_from(i32::from(data[0] % 32)) else {
                return;
            };
            let reason = reason(data[1], &data[2..]);
            let error = PulsarError::Producer(PulsarProducerError::Connection(
                PulsarConnectionError::PulsarError(Some(kind), reason.clone()),
            ));

            let external = answered_server_error(&error).map(|code| code.as_str().to_owned());
            assert_eq!(
                external.as_deref(),
                Some(kind.as_str_name()),
                "the external code reads back as the server error's name"
            );

            let setup = PulsarSetupRefusal::of(&error, TOPIC);
            assert_eq!(
                setup.is_some(),
                EMITTER_SETUP.contains(&kind),
                "{kind:?} {reason:?}"
            );
            if let Some(setup) = setup {
                let named = match setup.verification {
                    Some(EntityVerificationError::Missing(_)) => {
                        Some(PulsarServerError::TopicNotFound)
                    }
                    Some(EntityVerificationError::Refused { .. }) => {
                        Some(PulsarServerError::AuthorizationError)
                    }
                    Some(
                        EntityVerificationError::Incompatible { .. }
                        | EntityVerificationError::Unavailable { .. },
                    ) => panic!("{kind:?} is no lookup the emitter could not decide"),
                    None => None,
                };
                let expected = match kind {
                    PulsarServerError::TopicNotFound | PulsarServerError::AuthorizationError => {
                        Some(kind)
                    }
                    _ => None,
                };
                assert_eq!(named, expected, "only a topic's answers name the topic");
            }

            let refusal = PulsarRefusal {
                error: Some(kind),
                reason: reason.clone(),
            };
            let expected = if INGESTOR_SETUP.contains(&kind) {
                ConnectorOutcome::Misconfiguration
            } else {
                ConnectorOutcome::Transient
            };
            assert_eq!(
                refusal.outcome(
                    nervix_models::IngestorEntityCapabilities::external_outcomes_of(
                        PulsarTopicIngestor::KIND,
                    ),
                ),
                expected,
                "{kind:?} {reason:?}"
            );

            let refuses_the_message = kind == PulsarServerError::NotAllowedError
                && reason.as_deref().is_some_and(|reason| {
                    MESSAGE_REFUSALS
                        .iter()
                        .any(|refusal| reason.starts_with(refusal))
                });
            assert_eq!(
                matches!(
                    PulsarSendFailure::from(error),
                    PulsarSendFailure::Rejected(_)
                ),
                refuses_the_message,
                "{kind:?} {reason:?}"
            );
        });
}
