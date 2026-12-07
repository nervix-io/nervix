//! Owner checks for what each broker answer means.
//!
//! Layer: test harness.
//! - **Owns.** Bounded current AMQP closes, and an outcome oracle that reads no declaration.
//! - **Depends on.** The answer owner, the channel-closure owner, the RabbitMQ declarations and the
//!   AMQP method codec.
//! - **Must not know.** Live brokers, records, consumers or the host's retry policy.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns broker answer evidence")
)]

use std::io;

use error_stack::Report;
use lapin::{
    ChannelState,
    protocol::{AMQPClass, AMQPError, channel, connection, gen_class, parse_class},
    types::ShortString,
};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{IngestorDeclaration as _, RABBITMQ_REPLY_CODES, RabbitMqQueueIngestor};
use thiserror::Error;

use super::*;
use crate::channel_closure::ChannelClosure;

/// What an emitter of either entity declares, and what a queue ingestor declares.
const EMITTER: &[ExternalOutcomeDeclaration] = RABBITMQ_REPLY_CODES.outcomes;
const INGESTOR: &[ExternalOutcomeDeclaration] = RabbitMqQueueIngestor::EXTERNAL_OUTCOMES;

/// Every reply code AMQP 0-9-1 defines for a close.
const REPLY_CODES: [u16; 18] = [
    311, 312, 313, 320, 402, 403, 404, 405, 406, 501, 502, 503, 504, 505, 506, 530, 540, 541,
];

/// The method a broker closes with.
#[derive(Debug, Clone, Copy)]
enum Closing {
    Channel,
    Connection,
}

impl Closing {
    /// The close with `code` and `text`, written by the AMQP codec and read back as Lapin reads it:
    /// nothing for a code AMQP defines no error for.
    fn received(self, code: u16, text: &str) -> Option<lapin::Error> {
        let reply_text = ShortString::from(text);
        let sent = match self {
            Self::Channel => AMQPClass::Channel(channel::AMQPMethod::Close(channel::Close {
                reply_code: code,
                reply_text,
                class_id: 60,
                method_id: 40,
            })),
            Self::Connection => {
                AMQPClass::Connection(connection::AMQPMethod::Close(connection::Close {
                    reply_code: code,
                    reply_text,
                    class_id: 0,
                    method_id: 0,
                }))
            }
        };
        let written = gen_class(&sent)(Vec::new().into())
            .assured("the codec writes every close whose reply text is a short string");
        let (rest, received) =
            parse_class(written.write.as_slice()).assured("the codec reads the close it wrote");
        assert!(rest.is_empty(), "{rest:?} follows the close");
        assert_eq!(received, sent);
        let error = match received {
            AMQPClass::Channel(channel::AMQPMethod::Close(close)) => AMQPError::try_from(close),
            AMQPClass::Connection(connection::AMQPMethod::Close(close)) => {
                AMQPError::try_from(close)
            }
            other => panic!("the codec read another method: {other:?}"),
        };
        match error {
            Ok(error) => Some(lapin::Error::from(ErrorKind::ProtocolError(error))),
            Err(_) => None,
        }
    }
}

/// What an answer means to an emitter, written from the alignment's table.
fn expected_for_an_emitter(code: u16, text: &str) -> ConnectorOutcome {
    match code {
        311 | 312 => ConnectorOutcome::RecordRejection,
        403 | 404 => ConnectorOutcome::Misconfiguration,
        _ if text.contains("PRECONDITION_FAILED - message size") => {
            ConnectorOutcome::RecordRejection
        }
        _ => ConnectorOutcome::Transient,
    }
}

/// What an answer means to an ingestor, which publishes nothing.
fn expected_for_an_ingestor(code: u16) -> ConnectorOutcome {
    match code {
        403 | 404 => ConnectorOutcome::Misconfiguration,
        _ => ConnectorOutcome::Transient,
    }
}

/// The reply text of one generated close, and the limit it names when it is the broker's refusal of
/// a message above its `max_message_size`.
struct ReplyText {
    text: String,
    refused_limit: Option<usize>,
}

impl ReplyText {
    fn generated(selector: u8, size: u32, limit: u32, spelled: &[u8]) -> Self {
        match selector % 4 {
            0 => Self {
                text: format!(
                    "PRECONDITION_FAILED - message size {size} is larger than configured max size \
                     {limit}"
                ),
                refused_limit: Some(usize::try_from(limit).assured("a u32 fits a usize")),
            },
            1 => Self {
                text: format!(
                    "PRECONDITION_FAILED - message size {size} is larger than max size {limit}"
                ),
                refused_limit: Some(usize::try_from(limit).assured("a u32 fits a usize")),
            },
            2 => Self {
                text: format!(
                    "PRECONDITION_FAILED - inequivalent arg 'x-max-length' for queue '{size}': \
                     received '{limit}'"
                ),
                refused_limit: None,
            },
            _ => {
                let mut text = String::new();
                for byte in spelled {
                    // AMQP writes no NUL into a short string, so the text holds printable ASCII.
                    text.push(char::from(b' '.saturating_add(byte % 95)));
                }
                Self {
                    text,
                    refused_limit: None,
                }
            }
        }
    }
}

#[test]
fn bolero_broker_closes_keep_their_reply_and_the_outcome_declared_for_it() {
    bolero::check!()
        .with_type::<[u8; 48]>()
        .with_iterations(256)
        .for_each(|data| {
            let closing = if data[0] & 1 == 0 {
                Closing::Channel
            } else {
                Closing::Connection
            };
            let drawn = u16::from_le_bytes([data[1], data[2]]);
            let code = if data[0] & 2 == 0 {
                REPLY_CODES[usize::from(drawn) % REPLY_CODES.len()]
            } else {
                drawn
            };
            let size = u32::from_le_bytes([data[4], data[5], data[6], data[7]]);
            let limit = u32::from_le_bytes([data[8], data[9], data[10], data[11]]);
            let reply = ReplyText::generated(data[3], size, limit, &data[12..]);

            let Some(error) = closing.received(code, &reply.text) else {
                assert!(
                    !REPLY_CODES.contains(&code),
                    "AMQP defines an error for {code}"
                );
                return;
            };

            let answer = BrokerAnswer::of(&error).assured("a close the broker sent is its answer");
            assert_eq!(answer.code(), code);
            assert_eq!(answer.text(), reply.text);
            let external = answer
                .external_code()
                .assured("a decimal number is an external code");
            assert_eq!(external.as_str().parse(), Ok(code));
            assert_eq!(
                answer.outcome(EMITTER),
                expected_for_an_emitter(code, &reply.text),
                "{code} {}",
                reply.text
            );
            assert_eq!(answer.outcome(INGESTOR), expected_for_an_ingestor(code));
            let refused_limit = match ChannelClosure::from(error) {
                ChannelClosure::MessageTooLarge { limit, .. } => Some(limit),
                ChannelClosure::Unattributed(_) => None,
            };
            let expected_limit = if code == 406 {
                reply.refused_limit
            } else {
                None
            };
            assert_eq!(refused_limit, expected_limit, "{code} {}", reply.text);
        });
}

/// The close with `code` and `text`, as Lapin hands it to the step it ended.
fn closed(code: u16, text: &str) -> lapin::Error {
    Closing::Channel
        .received(code, text)
        .assured("AMQP defines an error for the code")
}

/// The answers the alignment names, and neighbours of them it leaves to the transient schedule.
#[test]
fn each_answer_has_the_outcome_its_entity_declares() {
    use ConnectorOutcome::{Misconfiguration, RecordRejection, Transient};

    for (code, text, emitter, ingestor) in [
        (311, "CONTENT_TOO_LARGE", RecordRejection, Transient),
        (312, "NO_ROUTE", RecordRejection, Transient),
        (
            403,
            "ACCESS_REFUSED - write access to exchange 'events' in vhost '/' refused for user \
             'orders'",
            Misconfiguration,
            Misconfiguration,
        ),
        (
            404,
            "NOT_FOUND - no queue 'orders' in vhost '/'",
            Misconfiguration,
            Misconfiguration,
        ),
        (
            406,
            "PRECONDITION_FAILED - message size 17 is larger than configured max size 16",
            RecordRejection,
            Transient,
        ),
        (
            406,
            "PRECONDITION_FAILED - message size 134217729 is larger than max size 134217728",
            RecordRejection,
            Transient,
        ),
        (
            406,
            "PRECONDITION_FAILED - invalid expiration 'soon'",
            Transient,
            Transient,
        ),
        (
            405,
            "RESOURCE_LOCKED - cannot obtain exclusive access to locked queue 'orders'",
            Transient,
            Transient,
        ),
        (
            320,
            "CONNECTION_FORCED - broker forced connection closure with reason 'shutdown'",
            Transient,
            Transient,
        ),
        (
            530,
            "NOT_ALLOWED - vhost orders not found",
            Transient,
            Transient,
        ),
    ] {
        let error = closed(code, text);
        let answer = BrokerAnswer::of(&error).assured("a close the broker sent is its answer");
        assert_eq!(answer.outcome(EMITTER), emitter, "{code} {text}");
        assert_eq!(answer.outcome(INGESTOR), ingestor, "{code} {text}");
    }
}

#[test]
fn an_answered_lookup_says_whether_its_entity_is_missing_refused_or_undecided() {
    let entity = || MissingExternalEntity {
        kind: "RABBITMQ QUEUE",
        name: "orders".to_string(),
    };
    for (code, expected) in [
        (404, EntityVerificationError::Missing(entity())),
        (
            403,
            EntityVerificationError::Refused {
                kind: "RABBITMQ QUEUE",
                name: "orders".to_string(),
            },
        ),
        (
            405,
            EntityVerificationError::Unavailable {
                kind: "RABBITMQ QUEUE",
                name: "orders".to_string(),
            },
        ),
        (
            // A declared record rejection says nothing about the entity a lookup asked for.
            311,
            EntityVerificationError::Unavailable {
                kind: "RABBITMQ QUEUE",
                name: "orders".to_string(),
            },
        ),
    ] {
        let error = closed(code, "the broker's reply text");
        let answer = BrokerAnswer::of(&error).assured("a close the broker sent is its answer");
        for declared in [EMITTER, INGESTOR] {
            assert_eq!(answer.verification(entity(), declared), expected, "{code}");
        }
    }
}

#[derive(Debug, Error)]
#[error("an operation of the check failed")]
struct OperationFailed;

/// A failure no broker answered is no answer. An operation keeps the answer itself as its typed
/// cause, found beneath every context its owners put above it, and a failure no broker answered
/// keeps the driver's error there instead.
#[test]
fn only_a_close_the_broker_sent_is_an_answer() {
    for unanswered in [
        lapin::Error::from(io::Error::other("the connection was reset")),
        lapin::Error::from(ErrorKind::InvalidChannelState(
            ChannelState::Closed,
            "basic.publish",
        )),
    ] {
        assert!(BrokerAnswer::of(&unanswered).is_none(), "{unanswered}");
        let described = unanswered.to_string();
        let kept = BrokerAnswer::cause_beneath(unanswered, OperationFailed);
        assert!(BrokerAnswer::beneath(&kept).is_none());
        assert_eq!(
            kept.downcast_ref::<lapin::Error>().map(ToString::to_string),
            Some(described)
        );
    }
    assert!(BrokerAnswer::beneath(&Report::new(OperationFailed)).is_none());

    let refused = closed(403, "ACCESS_REFUSED - refused");
    let answer = BrokerAnswer::of(&refused).assured("a close the broker sent is its answer");
    assert_eq!(
        answer.to_string(),
        "RABBITMQ answered 403: ACCESS_REFUSED - refused"
    );
    let kept = BrokerAnswer::cause_beneath(refused, OperationFailed)
        .change_context(io::Error::other("the step failed"));
    assert_eq!(BrokerAnswer::beneath(&kept), Some(answer));
    // The driver's error that carried the answer prints it again, so it is not kept beside it.
    assert!(kept.downcast_ref::<lapin::Error>().is_none());
    assert_eq!(
        format!("{kept:#}"),
        "the step failed: an operation of the check failed: RABBITMQ answered 403: ACCESS_REFUSED \
         - refused"
    );
}
