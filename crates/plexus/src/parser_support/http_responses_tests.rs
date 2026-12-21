//! Parsing and completion of `ON RESPONSE` arms through the composed statement grammar.
//!
//! Layer: test harness.
//!
//! - **Owns.** Positive and negative parses of the arms on both HTTP statements that write them,
//!   with and without conditions on the body, what a refused list is told, their canonical read-back
//!   and their `ALTER` change, and completion expectations that guard against grammar-branch leakage.
//! - **Depends on.** The composed statement grammar and the vocabulary Models.
//! - **Must not know.** Validation beyond the arms, persistence or runtime execution.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::ResultExt as _;
use nervix_models::{
    EmitterEntity, HttpBodyCondition, HttpEmitter, HttpJudgedBody, HttpRequestEmitterChange,
    HttpRequestIngestorChange, HttpResponseArm, HttpResponseFormat, HttpResponseOutcome,
    HttpResponseReader, HttpResponseRules, HttpStatusPattern, IngestorEntity, Model,
};

use crate::{
    conformance_support::{
        assert_offers_exactly, assert_reads_back_canonically, created_model, refused,
    },
    statement::parse_statement,
};

/// A statement that writes arms, around the place it writes them.
struct Writer {
    reader: HttpResponseReader,
    before: &'static str,
    after: &'static str,
    /// The operations of an `ALTER` on the same entity, up to the arms it sets.
    alter: &'static str,
    /// What the statement writes after `RESPONSE FORMAT <format>` to bound the body: an emitter's
    /// `MAX RESPONSE SIZE`, and nothing for a poll, whose `MAX BODY SIZE` already does.
    size: &'static str,
}

const EMITTER: Writer = Writer {
    reader: HttpResponseReader::Emitter,
    before: "CREATE HTTP REQUEST EMITTER deliver FROM outgoing TO api METHOD 'POST' PATH \
             '/events' ",
    after: " MODE ACK RETRY POLICY BACKOFF 1s MAX 30s WITHOUT BODY FLUSH IMMEDIATE;",
    alter: "ALTER HTTP REQUEST EMITTER deliver SET ",
    size: " MAX RESPONSE SIZE 64KiB",
};

const POLLER: Writer = Writer {
    reader: HttpResponseReader::PollingIngestor,
    before: "CREATE HTTP REQUEST INGESTOR poll FROM api METHOD 'GET' ",
    after: " EVERY 1s MODE NO ACK ON QUIESCE SUSPEND DECODE USING codec TO events UNPARAMETRIZED \
            FLUSH IMMEDIATE;",
    alter: "ALTER HTTP REQUEST INGESTOR poll SET ",
    size: "",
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

    /// `RESPONSE FORMAT <format>` as this statement writes it before `arms`.
    fn reading(&self, format: &str, arms: &str) -> String {
        format!("RESPONSE FORMAT {format}{} {arms}", self.size)
    }

    /// What this statement says a body its arms read is: one value of `format`.
    fn body(&self, format: HttpResponseFormat) -> HttpJudgedBody {
        HttpJudgedBody {
            format,
            max_size: match self.reader {
                HttpResponseReader::Emitter => Some("64KiB".parse().assured("a valid size")),
                HttpResponseReader::PollingIngestor => None,
            },
        }
    }

    /// Checks that the statement that creates the entity with `arms` and the one that sets them on
    /// it are both refused, and that each refusal says `expected`. The second can also set error
    /// arms, which open with `ON` as these do, so it has a second reading of the list to refuse.
    fn assert_refused_with(&self, arms: &str, expected: &str) {
        for statement in [self.statement(arms), format!("{}{arms};", self.alter)] {
            let error = parse_statement(&statement).expect_err(&statement);
            let message = format!("{error:#}");
            assert!(
                message.contains(expected),
                "{statement}\nis refused with: {message}\nwhich misses: {expected}"
            );
        }
    }
}

fn listed(patterns: &[HttpStatusPattern], outcome: HttpResponseOutcome) -> HttpResponseArm {
    HttpResponseArm {
        statuses: patterns.to_vec(),
        condition: None,
        outcome,
    }
}

/// An arm for 200 answers whose body satisfies `matcher`, with the program that takes its code.
fn testing_body(
    matcher: &str,
    outcome: HttpResponseOutcome,
    code: Option<&str>,
) -> HttpResponseArm {
    HttpResponseArm {
        condition: Some(HttpBodyCondition {
            matcher: matcher.to_owned(),
            code: code.map(str::to_owned),
        }),
        ..listed(&[HttpStatusPattern::Status(200)], outcome)
    }
}

#[test]
fn every_http_request_reads_its_arms_in_written_order() {
    let arms = "ON RESPONSE 2xx OK ON RESPONSE 409 OK ON RESPONSE 401, 403, 407 MISCONFIGURED ON \
                RESPONSE 408, 429, 5XX RETRY ON RESPONSE 413 REFUSED AS DESTINATION LIMIT ON \
                RESPONSE ANY REFUSED";
    let expected = HttpResponseRules {
        body: None,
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

/// The ticket's own example: a service that answers 200 to every request and says in the body
/// whether it failed.
const SLACK_ARMS: &str = "ON RESPONSE 502, 503 RETRY ON RESPONSE 200 WHERE JAQ '.ok == false and \
                          .error == \"ratelimited\"' RETRY ON RESPONSE 200 WHERE JAQ '.ok == \
                          false' REFUSED CODE JAQ '.error' ON RESPONSE 2xx OK ON RESPONSE ANY \
                          REFUSED";

fn slack_rules(writer: &Writer, format: HttpResponseFormat) -> HttpResponseRules {
    HttpResponseRules {
        body: Some(writer.body(format)),
        arms: vec![
            listed(
                &[
                    HttpStatusPattern::Status(502),
                    HttpStatusPattern::Status(503),
                ],
                HttpResponseOutcome::Retry,
            ),
            testing_body(
                ".ok == false and .error == \"ratelimited\"",
                HttpResponseOutcome::Retry,
                None,
            ),
            testing_body(".ok == false", HttpResponseOutcome::Refused, Some(".error")),
            listed(&[HttpStatusPattern::Hundred(2)], HttpResponseOutcome::Ok),
        ],
        any: HttpResponseOutcome::Refused,
    }
}

#[test]
fn an_arm_tests_the_body_in_the_one_format_the_statement_declares() {
    for writer in &WRITERS {
        for format in HttpResponseFormat::ALL {
            let arms = writer.reading(format.keyword(), SLACK_ARMS);
            let rules = writer.rules(&arms);
            assert_eq!(rules, slack_rules(writer, format), "{arms}");
            assert_eq!(rules.to_canonical_plexus(), arms);
            let statement = parse_statement(&writer.statement(&arms))
                .unwrap_or_else(|error| panic!("{arms}: {error:?}"));
            assert_reads_back_canonically(&statement);
        }
    }
}

#[test]
fn every_outcome_takes_a_condition_and_every_error_a_code() {
    for writer in &WRITERS {
        for outcome in HttpResponseOutcome::ALL {
            let arms = writer.reading(
                "JSON",
                &format!("ON RESPONSE 200 WHERE JAQ '.state' {outcome} ON RESPONSE ANY RETRY"),
            );
            assert_eq!(
                writer.rules(&arms).arms,
                [testing_body(".state", outcome, None)],
                "{arms}"
            );
            let with_code = writer.reading(
                "JSON",
                &format!(
                    "ON RESPONSE 200 WHERE JAQ '.state' {outcome} CODE JAQ '.code' ON RESPONSE \
                     ANY RETRY"
                ),
            );
            if outcome == HttpResponseOutcome::Ok {
                writer.assert_refused_with(
                    &with_code,
                    "ON RESPONSE arm 1 takes an error's code from the body with CODE JAQ, but an \
                     OK answer is no error",
                );
                continue;
            }
            assert_eq!(
                writer.rules(&with_code).arms,
                [testing_body(".state", outcome, Some(".code"))],
                "{with_code}"
            );
        }
    }
}

/// A clause written where the list cannot hold it is told what is missing, in the arm's own
/// position where one is at fault.
#[test]
fn clauses_that_read_the_body_are_refused_apart() {
    let unread =
        "ON RESPONSE 5xx RETRY ON RESPONSE 200 WHERE JAQ '.ok == false' REFUSED ON RESPONSE ANY OK";
    for writer in &WRITERS {
        writer.assert_refused_with(
            unread,
            "ON RESPONSE arm 2 tests the body, but the statement does not say how to read it: \
             WHERE JAQ reads the body, so write RESPONSE FORMAT before the arms",
        );
        writer.assert_refused_with(
            &writer.reading("JSON", "ON RESPONSE 2xx OK ON RESPONSE ANY RETRY"),
            "RESPONSE FORMAT says how the arms read the body, but no ON RESPONSE arm reads it \
             with WHERE JAQ",
        );
        writer.assert_refused_with(
            "ON RESPONSE 4xx REFUSED CODE JAQ '.error' ON RESPONSE ANY OK",
            "CODE JAQ takes the code from the body the arm tests, so write WHERE JAQ before the \
             arm's outcome",
        );
        writer.assert_refused_with(
            &writer.reading(
                "JSON",
                "ON RESPONSE 2xx OK ON RESPONSE 200 WHERE JAQ '.ok == false' REFUSED ON RESPONSE \
                 ANY RETRY",
            ),
            "'200' in ON RESPONSE arm 2 can never match: arm 1 already names it",
        );
        for arms in [
            "RESPONSE FORMAT ON RESPONSE 200 WHERE JAQ '.a' OK ON RESPONSE ANY RETRY".to_owned(),
            writer.reading(
                "PROTOBUF",
                "ON RESPONSE 200 WHERE JAQ '.a' OK ON RESPONSE ANY RETRY",
            ),
            writer.reading("JSON", "ON RESPONSE ANY WHERE JAQ '.a' OK"),
            writer.reading(
                "JSON",
                "ON RESPONSE 200 WHERE '.a' OK ON RESPONSE ANY RETRY",
            ),
            writer.reading("JSON", "ON RESPONSE 200 WHERE JAQ OK ON RESPONSE ANY RETRY"),
            writer.reading(
                "JSON",
                "ON RESPONSE 200 OK WHERE JAQ '.a' ON RESPONSE ANY RETRY",
            ),
        ] {
            let statement = writer.statement(&arms);
            assert!(refused(&statement), "{statement}");
        }
    }
}

/// An emitter reads a body only for its arms, so it always says how much of one; a poll already
/// bounds every body it reads.
#[test]
fn only_an_emitter_writes_max_response_size_and_it_always_does() {
    let tested = "ON RESPONSE 200 WHERE JAQ '.ok == false' REFUSED ON RESPONSE ANY OK";
    assert!(refused(
        &EMITTER.statement(&format!("RESPONSE FORMAT JSON {tested}"))
    ));
    EMITTER.assert_refused_with(
        &format!("RESPONSE FORMAT JSON MAX RESPONSE SIZE 0B {tested}"),
        "MAX RESPONSE SIZE",
    );
    assert!(refused(&EMITTER.statement(&format!(
        "MAX RESPONSE SIZE 1KiB RESPONSE FORMAT JSON {tested}"
    ))));
    POLLER.assert_refused_with(
        &format!("RESPONSE FORMAT JSON MAX RESPONSE SIZE 64KiB {tested}"),
        "a polling ingestor writes no MAX RESPONSE SIZE: its MAX BODY SIZE bounds every body it \
         reads",
    );
    let bounded = format!("MAX BODY SIZE 1MiB RESPONSE FORMAT JSON {tested}");
    assert!(POLLER.rules(&bounded).read_bodies());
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
        for (arms, refusal) in [
            (
                "ON RESPONSE 4xx REFUSED ON RESPONSE 409 OK ON RESPONSE ANY RETRY",
                "'409' in ON RESPONSE arm 2 can never match: arm 1 already names it",
            ),
            (
                "ON RESPONSE 429, 429 RETRY ON RESPONSE ANY OK",
                "'429' in ON RESPONSE arm 1 can never match: arm 1 already names it",
            ),
            (
                "ON RESPONSE 5xx RETRY ON RESPONSE 5xx REFUSED ON RESPONSE ANY REFUSED",
                "'5xx' in ON RESPONSE arm 2 can never match: arm 1 already names it",
            ),
        ] {
            writer.assert_refused_with(arms, refusal);
        }
        // A status before its hundred narrows it.
        let narrowed = "ON RESPONSE 409 OK ON RESPONSE 4xx REFUSED ON RESPONSE ANY RETRY";
        assert_eq!(writer.rules(narrowed).arms.len(), 2);
    }
}

/// A refused list is marked from its first word to its last, whichever statement writes it, also
/// where its last outcome could have gone on.
#[test]
fn a_refused_list_is_marked_where_the_statement_writes_it() {
    let arms = "ON RESPONSE 4xx RETRY ON RESPONSE 409 OK ON RESPONSE ANY REFUSED";
    for writer in &WRITERS {
        for statement in [writer.statement(arms), format!("{}{arms};", writer.alter)] {
            let error = parse_statement(&statement).expect_err(&statement);
            let [diagnostic] = error.current_context().diagnostics() else {
                panic!("one thing is wrong with {statement}: {error:#}");
            };
            assert_eq!(&statement[diagnostic.span.clone()], arms, "{statement}");
        }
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

/// Once the statement says how a body is read, an arm is offered its condition, and the arm that
/// names `ANY` is offered only after an arm with one: without any, the format would be unused.
#[test]
fn completion_offers_a_condition_where_the_statement_says_how_a_body_is_read() {
    let outcomes = [
        "MISCONFIGURED",
        "OK",
        "REFUSED",
        "REFUSED AS DESTINATION LIMIT",
        "RETRY",
    ];
    for writer in WRITERS {
        assert_offers_exactly(
            &format!("{}RESPONSE FORMAT ", writer.before),
            &["JSON", "YAML", "TOML", "XML", "CBOR", "RAW"],
        );
        let reading = format!("{}RESPONSE FORMAT JSON{} ", writer.before, writer.size);
        assert_offers_exactly(&reading, &["ON RESPONSE"]);
        assert_offers_exactly(&format!("{reading}ON RESPONSE "), &["http_status"]);
        let mut after_status = vec![",", "WHERE JAQ"];
        after_status.extend(outcomes);
        assert_offers_exactly(&format!("{reading}ON RESPONSE 200 "), &after_status);
        assert_offers_exactly(
            &format!("{reading}ON RESPONSE 5xx RETRY ON RESPONSE "),
            &["http_status"],
        );
        assert_offers_exactly(
            &format!("{reading}ON RESPONSE 200 WHERE JAQ "),
            &["jaq_matcher"],
        );
        let tested = format!("{reading}ON RESPONSE 200 WHERE JAQ '.ok == false' ");
        assert_offers_exactly(&tested, &outcomes);
        assert_offers_exactly(&format!("{tested}OK "), &["ON RESPONSE"]);
        assert_offers_exactly(&format!("{tested}RETRY "), &["CODE JAQ", "ON RESPONSE"]);
        assert_offers_exactly(
            &format!("{tested}MISCONFIGURED CODE JAQ "),
            &["jaq_program"],
        );
        assert_offers_exactly(&format!("{tested}OK ON RESPONSE "), &["ANY", "http_status"]);
        assert_offers_exactly(
            &format!("{tested}OK ON RESPONSE 5xx RETRY ON RESPONSE "),
            &["ANY", "http_status"],
        );
    }
    assert_offers_exactly(
        &format!("{}RESPONSE FORMAT JSON ", EMITTER.before),
        &["MAX RESPONSE SIZE"],
    );
}

/// `ALTER` restates the arms with the clauses that say how they read a body, so one statement
/// starts reading bodies and another stops.
#[test]
fn alter_restates_the_arms_with_how_they_read_a_body() {
    for writer in &WRITERS {
        let arms = writer.reading("XML", SLACK_ARMS);
        let statement = format!("{}{arms};", writer.alter);
        let parsed =
            parse_statement(&statement).unwrap_or_else(|error| panic!("{statement}: {error:?}"));
        let rules = slack_rules(writer, HttpResponseFormat::Xml);
        assert!(
            format!("{parsed:?}").contains(&format!("{rules:?}")),
            "{parsed:?}"
        );
        assert_reads_back_canonically(&parsed);
        for refused_alone in [
            format!("{}RESPONSE FORMAT XML{};", writer.alter, writer.size),
            format!(
                "{}ON RESPONSE 200 WHERE JAQ '.a' OK ON RESPONSE ANY RETRY;",
                writer.alter
            ),
        ] {
            assert!(refused(&refused_alone), "{refused_alone}");
        }
    }
    assert!(refused(&format!(
        "{}MAX RESPONSE SIZE 1KiB;",
        EMITTER.alter
    )));
}

#[test]
fn alter_restates_the_whole_list_of_arms() {
    let rules = HttpResponseRules {
        body: None,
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

/// Every valid list, with and without conditions on the body, reads back from its canonical text as
/// the same list, in the statement whose arms it is.
#[test]
fn bolero_arm_lists_read_back_from_their_canonical_text() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(256)
        .for_each(|bytes: &[u8]| {
            let mut arbitrary =
                nervix_arbitrary::Arbitrary::new(bytes, nervix_arbitrary::Domain::Plexus);
            for writer in &WRITERS {
                let rules = arbitrary.http_response_rules(writer.reader);
                assert_eq!(rules.validate(writer.reader).ok(), Some(()), "{rules:?}");
                let canonical = rules.to_canonical_plexus();
                assert_eq!(writer.rules(&canonical), rules, "{canonical}");
            }
        });
}
