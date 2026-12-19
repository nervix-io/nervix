//! Parsing and completion of `ON RESPONSE` arms through the composed statement grammar.
//!
//! Layer: test harness.
//!
//! - **Owns.** Positive and negative parses of the arms on both HTTP statements that write them,
//!   their canonical read-back and their `ALTER` change, and completion expectations that guard
//!   against grammar-branch leakage.
//! - **Depends on.** The composed statement grammar and the vocabulary Models.
//! - **Must not know.** Validation beyond the arms, persistence or runtime execution.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_models::{
    EmitterEntity, HttpEmitter, HttpRequestEmitterChange, HttpRequestIngestorChange,
    HttpResponseArm, HttpResponseOutcome, HttpResponseRules, HttpStatusPattern, IngestorEntity,
    Model,
};

use crate::{
    conformance_support::{
        assert_offers_exactly, assert_reads_back_canonically, created_model, refused,
    },
    statement::parse_statement,
};

/// A statement that writes arms, around the place it writes them.
struct Writer {
    before: &'static str,
    after: &'static str,
}

const EMITTER: Writer = Writer {
    before: "CREATE HTTP REQUEST EMITTER deliver FROM outgoing TO api METHOD 'POST' PATH \
             '/events' ",
    after: " MODE ACK RETRY POLICY BACKOFF 1s MAX 30s WITHOUT BODY FLUSH IMMEDIATE;",
};

const POLLER: Writer = Writer {
    before: "CREATE HTTP REQUEST INGESTOR poll FROM api METHOD 'GET' ",
    after: " EVERY 1s MODE NO ACK ON QUIESCE SUSPEND DECODE USING codec TO events UNPARAMETRIZED \
            FLUSH IMMEDIATE;",
};

const WRITERS: [Writer; 2] = [EMITTER, POLLER];

impl Writer {
    fn statement(&self, arms: &str) -> String {
        format!("{}{arms}{}", self.before, self.after)
    }

    /// The arms of the entity `arms` creates.
    fn rules(&self, arms: &str) -> HttpResponseRules {
        let statement = self.statement(arms);
        let model = created_model(&statement).unwrap_or_else(|| panic!("parses: {statement}"));
        match model {
            Model::Emitter(emitter) => match *emitter.connector {
                EmitterEntity::Http(HttpEmitter::Request(request)) => request.responses,
                other => panic!("an HTTP request emitter: {other:?}"),
            },
            Model::Ingestor(ingestor) => match ingestor.input.transport_entity() {
                Some(IngestorEntity::Http(nervix_models::HttpIngestor::Request(request))) => {
                    request.responses.clone()
                }
                other => panic!("an HTTP polling ingestor: {other:?}"),
            },
            other => panic!("an HTTP request: {other:?}"),
        }
    }
}

fn listed(patterns: &[HttpStatusPattern], outcome: HttpResponseOutcome) -> HttpResponseArm {
    HttpResponseArm {
        statuses: patterns.to_vec(),
        outcome,
    }
}

#[test]
fn every_http_request_reads_its_arms_in_written_order() {
    let arms = "ON RESPONSE 2xx OK ON RESPONSE 409 OK ON RESPONSE 401, 403, 407 MISCONFIGURED ON \
                RESPONSE 408, 429, 5XX RETRY ON RESPONSE 413 REFUSED AS DESTINATION LIMIT ON \
                RESPONSE ANY REFUSED";
    let expected = HttpResponseRules {
        arms: vec![
            listed(&[HttpStatusPattern::Hundred(2)], HttpResponseOutcome::Ok),
            listed(&[HttpStatusPattern::Status(409)], HttpResponseOutcome::Ok),
            listed(
                &[
                    HttpStatusPattern::Status(401),
                    HttpStatusPattern::Status(403),
                    HttpStatusPattern::Status(407),
                ],
                HttpResponseOutcome::Misconfigured,
            ),
            listed(
                &[
                    HttpStatusPattern::Status(408),
                    HttpStatusPattern::Status(429),
                    HttpStatusPattern::Hundred(5),
                ],
                HttpResponseOutcome::Retry,
            ),
            listed(
                &[HttpStatusPattern::Status(413)],
                HttpResponseOutcome::RefusedAsDestinationLimit,
            ),
        ],
        any: HttpResponseOutcome::Refused,
    };
    for writer in WRITERS {
        assert_eq!(writer.rules(arms), expected, "{}", writer.statement(arms));
    }
}

#[test]
fn the_arms_are_required_and_the_last_one_names_any() {
    for writer in WRITERS {
        for arms in [
            "",
            "ON RESPONSE 2xx OK",
            "ON RESPONSE ANY RETRY ON RESPONSE 2xx OK",
            "ON RESPONSE ANY RETRY ON RESPONSE ANY OK",
            "ON RESPONSE OK",
            "ON RESPONSE 2xx",
            "ON RESPONSE 2xx, OK ON RESPONSE ANY RETRY",
            "ON RESPONSE 2xx DELIVERED ON RESPONSE ANY RETRY",
            "ON RESPONSE 2xx REFUSED AS LIMIT ON RESPONSE ANY RETRY",
        ] {
            let statement = writer.statement(arms);
            assert!(refused(&statement), "{statement}");
        }
    }
}

#[test]
fn a_status_or_hundred_that_no_service_answers_with_is_refused() {
    for writer in WRITERS {
        for arms in [
            "ON RESPONSE 99 OK ON RESPONSE ANY RETRY",
            "ON RESPONSE 600 RETRY ON RESPONSE ANY OK",
            "ON RESPONSE 0200 OK ON RESPONSE ANY RETRY",
            "ON RESPONSE 2.5 OK ON RESPONSE ANY RETRY",
            "ON RESPONSE 6xx RETRY ON RESPONSE ANY OK",
            "ON RESPONSE 0xx RETRY ON RESPONSE ANY OK",
            "ON RESPONSE 20xx OK ON RESPONSE ANY RETRY",
        ] {
            let statement = writer.statement(arms);
            assert!(refused(&statement), "{statement}");
        }
    }
}

#[test]
fn an_arm_that_can_never_match_is_refused() {
    for writer in WRITERS {
        for arms in [
            "ON RESPONSE 4xx REFUSED ON RESPONSE 409 OK ON RESPONSE ANY RETRY",
            "ON RESPONSE 429, 429 RETRY ON RESPONSE ANY OK",
            "ON RESPONSE 5xx RETRY ON RESPONSE 5xx REFUSED ON RESPONSE ANY OK",
        ] {
            let statement = writer.statement(arms);
            assert!(refused(&statement), "{statement}");
        }
        // A status before its hundred narrows it.
        let narrowed = "ON RESPONSE 409 OK ON RESPONSE 4xx REFUSED ON RESPONSE ANY RETRY";
        assert_eq!(writer.rules(narrowed).arms.len(), 2);
    }
}

#[test]
fn completion_offers_each_next_word_of_an_arm() {
    for writer in WRITERS {
        assert_offers_exactly(
            &format!("{}ON RESPONSE ", writer.before),
            &["ANY", "http_status"],
        );
        assert_offers_exactly(
            &format!("{}ON RESPONSE 409 ", writer.before),
            &[
                ",",
                "MISCONFIGURED",
                "OK",
                "REFUSED",
                "REFUSED AS DESTINATION LIMIT",
                "RETRY",
            ],
        );
        assert_offers_exactly(
            &format!("{}ON RESPONSE 409 OK ", writer.before),
            &["ON RESPONSE"],
        );
    }
}

#[test]
fn alter_restates_the_whole_list_of_arms() {
    let rules = HttpResponseRules {
        arms: vec![listed(
            &[HttpStatusPattern::Status(423)],
            HttpResponseOutcome::Retry,
        )],
        any: HttpResponseOutcome::Refused,
    };
    let emitter_change = HttpRequestEmitterChange::Responses(rules.clone());
    let poller_change = HttpRequestIngestorChange::Responses(rules);
    for (statement, change) in [
        (
            "ALTER HTTP REQUEST EMITTER deliver SET ON RESPONSE 423 RETRY ON RESPONSE ANY REFUSED;",
            format!("{emitter_change:?}"),
        ),
        (
            "ALTER HTTP REQUEST INGESTOR poll SET ON RESPONSE 423 RETRY ON RESPONSE ANY REFUSED;",
            format!("{poller_change:?}"),
        ),
    ] {
        let parsed =
            parse_statement(statement).unwrap_or_else(|error| panic!("{statement}: {error:?}"));
        assert!(format!("{parsed:?}").contains(&change), "{parsed:?}");
        assert_reads_back_canonically(&parsed);
    }
    for statement in [
        "ALTER HTTP REQUEST EMITTER deliver SET ON RESPONSE 2xx OK;",
        "ALTER HTTP REQUEST INGESTOR poll SET ON RESPONSE 2xx OK;",
    ] {
        assert!(parse_statement(statement).is_err(), "{statement}");
    }
}

/// Every valid arm list, written into either HTTP statement as its canonical text, reads back as
/// the same list, and judges every status a service can answer with by the first arm naming it,
/// or by the `ANY` arm where none does.
#[test]
fn bolero_arm_lists_read_back_and_judge_each_status_by_the_first_arm_naming_it() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(256)
        .for_each(|bytes: &[u8]| {
            let mut arbitrary =
                nervix_arbitrary::Arbitrary::new(bytes, nervix_arbitrary::Domain::Plexus);
            let rules = arbitrary.http_response_rules();
            assert_eq!(rules.validate().ok(), Some(()), "{rules:?}");
            let canonical = rules.to_canonical_plexus();
            for writer in &WRITERS {
                assert_eq!(writer.rules(&canonical), rules, "{canonical}");
            }
            for status in nervix_models::HTTP_LOWEST_STATUS..=nervix_models::HTTP_HIGHEST_STATUS {
                let first = rules
                    .arms
                    .iter()
                    .find(|arm| arm.statuses.iter().any(|pattern| pattern.matches(status)));
                let expected = match first {
                    Some(arm) => arm.outcome,
                    None => rules.any,
                };
                assert_eq!(
                    rules.outcome_of(status),
                    expected,
                    "{status} under {canonical}"
                );
            }
        });
}
