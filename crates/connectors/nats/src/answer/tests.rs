//! Tests of how a NATS entity reads its server's refusals.
//!
//! Layer: test harness.
//! - **Owns.** Checks of a refused login, of the notices that refuse a publish or a subscription,
//!   of the outcome each NATS entity declares for them, and of the watch they reach an entity
//!   through.
//! - **Depends on.** The answer module, the NATS vocabulary's declared outcomes, the driver's
//!   connection errors, server errors and events, and Bolero.
//! - **Must not know.** Subscriptions, pulls, publishing or the host.

use async_nats::{ConnectError, ConnectErrorKind, Event, ServerError};
use futures_util::FutureExt as _;
use meticulous::ResultExt as _;
use nervix_models::{
    EmitterEntityCapabilities, EmitterEntityKind, IngestorEntityCapabilities, IngestorEntityKind,
    NATS_PUBLISH_PERMISSION_VIOLATION, NATS_SUBSCRIPTION_PERMISSION_VIOLATION, NatsEmitterEntity,
    NatsIngestorEntity,
};
use nervix_primitives::time::timeout;

use super::*;

/// How long a check waits for a refusal it already sent to reach the watch. It bounds a wait for
/// an event that follows at once, so only a watch that never observes it reaches the bound.
const OBSERVATION_BOUND: std::time::Duration = std::time::Duration::from_secs(30);

fn subject_ingestor() -> &'static [ExternalOutcomeDeclaration] {
    IngestorEntityCapabilities::external_outcomes_of(IngestorEntityKind::Nats(
        NatsIngestorEntity::Subject,
    ))
}

fn stream_ingestor() -> &'static [ExternalOutcomeDeclaration] {
    IngestorEntityCapabilities::external_outcomes_of(IngestorEntityKind::Nats(
        NatsIngestorEntity::Stream,
    ))
}

fn subject_emitter() -> &'static [ExternalOutcomeDeclaration] {
    EmitterEntityCapabilities::external_outcomes_of(EmitterEntityKind::Nats(
        NatsEmitterEntity::Subject,
    ))
}

fn stream_emitter() -> &'static [ExternalOutcomeDeclaration] {
    EmitterEntityCapabilities::external_outcomes_of(EmitterEntityKind::Nats(
        NatsEmitterEntity::Stream,
    ))
}

/// The notice a NATS server writes when it refuses a publish to `subject`.
fn publish_notice(subject: &str) -> String {
    format!("{NATS_PUBLISH_PERMISSION_VIOLATION} \"{subject}\"")
}

/// The notice a NATS server writes when it refuses a subscription to `subject`, joining `queue`
/// where the subscription joins a queue group.
fn subscription_notice(subject: &str, queue: Option<&str>) -> String {
    match queue {
        Some(queue) => format!(
            "{NATS_SUBSCRIPTION_PERMISSION_VIOLATION} \"{subject}\" using queue \"{queue}\""
        ),
        None => format!("{NATS_SUBSCRIPTION_PERMISSION_VIOLATION} \"{subject}\""),
    }
}

#[test]
fn only_a_refused_login_is_the_servers_answer_to_a_failed_connection() {
    let refused = ConnectError::new(ConnectErrorKind::AuthorizationViolation);
    assert_eq!(
        NatsAnswer::of_connection(&refused),
        Some(NatsAnswer::LoginRefused)
    );
    for kind in [
        ConnectErrorKind::ServerParse,
        ConnectErrorKind::Dns,
        ConnectErrorKind::Authentication,
        ConnectErrorKind::TimedOut,
        ConnectErrorKind::Tls,
        ConnectErrorKind::Io,
        ConnectErrorKind::MaxReconnects,
    ] {
        assert_eq!(
            NatsAnswer::of_connection(&ConnectError::new(kind)),
            None,
            "{kind:?} says nothing of the client's setup"
        );
    }
    assert_eq!(
        NatsAnswer::LoginRefused.to_string(),
        "NATS answered: Authorization Violation"
    );
}

#[test]
fn every_nats_entity_reads_a_refused_login_as_its_setup_s_failure() {
    for declared in [
        subject_ingestor(),
        stream_ingestor(),
        subject_emitter(),
        stream_emitter(),
    ] {
        assert_eq!(
            NatsAnswer::LoginRefused.outcome(declared),
            ConnectorOutcome::Misconfiguration
        );
    }
}

#[test]
fn a_notice_refuses_only_what_an_entity_does() {
    let publish = ServerError::Other(publish_notice("orders.created"));
    let subscription = ServerError::Other(subscription_notice("orders.>", Some("workers")));
    let slow = ServerError::Other("Slow Consumer Detected".to_owned());

    // A SUBJECT ingestor only subscribes, and a SUBJECT emitter only publishes.
    assert_eq!(NatsAnswer::of_notice(&publish, subject_ingestor()), None);
    assert_eq!(
        NatsAnswer::of_notice(&subscription, subject_ingestor()),
        Some(NatsAnswer::Refused {
            notice: subscription_notice("orders.>", Some("workers")),
        })
    );
    assert_eq!(
        NatsAnswer::of_notice(&publish, subject_emitter()),
        Some(NatsAnswer::Refused {
            notice: publish_notice("orders.created"),
        })
    );
    assert_eq!(
        NatsAnswer::of_notice(&subscription, subject_emitter()),
        None
    );
    // A STREAM entity publishes JetStream requests and subscribes to the inbox answers arrive on.
    for declared in [stream_ingestor(), stream_emitter()] {
        assert!(NatsAnswer::of_notice(&publish, declared).is_some());
        assert!(NatsAnswer::of_notice(&subscription, declared).is_some());
    }
    // A notice that refuses nothing of an entity's is none of its answers.
    for declared in [
        subject_ingestor(),
        stream_ingestor(),
        subject_emitter(),
        stream_emitter(),
    ] {
        assert_eq!(NatsAnswer::of_notice(&slow, declared), None);
        assert_eq!(
            NatsAnswer::of_notice(&ServerError::AuthorizationViolation, declared),
            None
        );
    }
}

#[test]
fn a_refusal_names_the_server_s_notice_as_it_wrote_it() {
    let notice = subscription_notice("orders.>", Some("workers"));
    let refused = NatsAnswer::Refused {
        notice: notice.clone(),
    };
    assert_eq!(refused.to_string(), format!("NATS answered: {notice}"));
    let report = error_stack::Report::new(refused).change_context(ReportedStep);
    assert!(NatsAnswer::misconfigures(&report, subject_ingestor()));
    assert!(!NatsAnswer::misconfigures(&report, subject_emitter()));
    let unrelated = error_stack::Report::new(ReportedStep);
    assert!(!NatsAnswer::misconfigures(&unrelated, subject_ingestor()));
}

#[test]
fn a_refused_lookup_names_the_entity_and_says_nothing_of_whether_it_exists() {
    let refused = NatsAnswer::refused_lookup(MissingExternalEntity {
        kind: "NATS stream",
        name: "orders".to_owned(),
    });
    assert_eq!(
        refused,
        EntityVerificationError::Refused {
            kind: "NATS stream",
            name: "orders".to_owned(),
        }
    );
    assert_eq!(refused.outcome(), ConnectorOutcome::Misconfiguration);
}

#[nervix_primitives::test]
async fn the_watch_hands_an_entity_each_refusal_it_declares_once() {
    let (refusals, mut refused) = NatsRefusals::channel(subject_emitter());
    assert_eq!(refused.take(), None, "nothing arrived yet");

    refusals.observe(&Event::Connected);
    refusals.observe(&Event::ServerError(ServerError::Other(
        subscription_notice("orders.created", None),
    )));
    assert_eq!(
        refused.take(),
        None,
        "a subscription notice refuses nothing a SUBJECT emitter does"
    );

    let notice = publish_notice("orders.created");
    refusals.observe(&Event::ServerError(ServerError::Other(notice.clone())));
    let expected = NatsAnswer::Refused { notice };
    assert_eq!(refused.take(), Some(expected.clone()));
    assert_eq!(refused.take(), None, "an entity reads each refusal once");

    // A fork sees only what arrives after it, as each answer of one publish does.
    let mut fork = refused.fork();
    refusals.observe(&Event::ServerError(ServerError::Other(publish_notice(
        "orders.created",
    ))));
    let forked = timeout(OBSERVATION_BOUND, fork.next())
        .await
        .assured("the fork sees the refusal that arrived after it");
    assert_eq!(forked, expected);
    let waited = timeout(OBSERVATION_BOUND, refused.next())
        .await
        .assured("the entity's own view sees it too");
    assert_eq!(waited, expected);
}

#[nervix_primitives::test]
async fn a_watch_whose_client_is_gone_waits_without_end_and_takes_nothing() {
    let (refusals, mut refused) = NatsRefusals::channel(subject_ingestor());
    drop(refusals);
    assert_eq!(refused.take(), None);
    assert_eq!(
        refused.next().now_or_never(),
        None,
        "a watch nothing can send to again resolves nothing"
    );
}

#[nervix_primitives::test]
async fn a_refusal_that_arrived_before_the_client_was_gone_is_still_read() {
    let (refusals, mut refused) = NatsRefusals::channel(subject_emitter());
    let notice = publish_notice("orders.created");
    refusals.observe(&Event::ServerError(ServerError::Other(notice.clone())));
    drop(refusals);
    let expected = NatsAnswer::Refused { notice };
    let mut waiting = refused.fork();
    assert_eq!(
        waiting.next().now_or_never(),
        Some(expected.clone()),
        "a view that waits for a refusal reads the one left before the client was gone"
    );
    assert_eq!(refused.take(), Some(expected));
    assert_eq!(refused.take(), None, "an entity reads each refusal once");
}

#[nervix_primitives::test]
async fn a_refusal_another_view_answered_for_is_not_read_again_once_marked_read() {
    let (refusals, mut refused) = NatsRefusals::channel(stream_emitter());
    let mut fork = refused.fork();
    let notice = publish_notice("orders.created");
    refusals.observe(&Event::ServerError(ServerError::Other(notice.clone())));
    let forked = timeout(OBSERVATION_BOUND, fork.next())
        .await
        .assured("the fork sees the refusal that arrived after it");
    let expected = NatsAnswer::Refused { notice };
    assert_eq!(forked, expected);

    refused.mark_read();
    assert_eq!(
        refused.take(),
        None,
        "the refusal the fork answered for is read"
    );
    let mut later = refused.fork();
    assert_eq!(
        later.next().now_or_never(),
        None,
        "a view made once it was read does not see it either"
    );

    refusals.observe(&Event::ServerError(ServerError::Other(publish_notice(
        "orders.created",
    ))));
    assert_eq!(
        refused.take(),
        Some(expected),
        "a refusal that arrives later is read"
    );
}

/// A step a check reports a refusal beneath.
#[derive(Debug, thiserror::Error)]
#[error("a step of the check")]
struct ReportedStep;

/// Subjects as a server names them in its notices: one to four tokens of printable ASCII.
fn generated_subject(data: &[u8]) -> String {
    let tokens = usize::from(data[0] % 4) + 1;
    let mut subject = String::new();
    for token in 0..tokens {
        if token > 0 {
            subject.push('.');
        }
        let length = usize::from(data[token + 1] % 8) + 1;
        for offset in 0..length {
            let byte = data[(token * 8 + offset + 5) % data.len()];
            // Printable ASCII without the separator, whitespace or a quote.
            let ch = char::from(b'!' + byte % 94);
            let ch = match ch {
                '.' | '"' | '\'' => 'x',
                ch => ch,
            };
            subject.push(ch);
        }
    }
    subject
}

#[test]
fn bolero_refusal_notices_keep_their_text_and_the_outcome_each_entity_declares() {
    bolero::check!()
        .with_type::<[u8; 40]>()
        .with_iterations(256)
        .for_each(|data| {
            let subject = generated_subject(&data[..]);
            let queue = if data[39] & 1 == 0 {
                None
            } else {
                Some(generated_subject(&data[8..]))
            };
            let publish = publish_notice(&subject);
            let subscription = subscription_notice(&subject, queue.as_deref());

            for (notice, publishes) in [(publish, true), (subscription, false)] {
                let error = ServerError::Other(notice.clone());
                let refused = NatsAnswer::Refused {
                    notice: notice.clone(),
                };
                let declared_by = [
                    (subject_ingestor(), !publishes),
                    (stream_ingestor(), true),
                    (subject_emitter(), publishes),
                    (stream_emitter(), true),
                ];
                for (declared, refuses) in declared_by {
                    let read = NatsAnswer::of_notice(&error, declared);
                    if refuses {
                        assert_eq!(read.as_ref(), Some(&refused), "{notice}");
                        assert_eq!(
                            refused.outcome(declared),
                            ConnectorOutcome::Misconfiguration
                        );
                    } else {
                        assert_eq!(read, None, "{notice}");
                        assert_eq!(refused.outcome(declared), ConnectorOutcome::Transient);
                    }
                }
                assert_eq!(refused.to_string(), format!("NATS answered: {notice}"));
            }
        });
}
