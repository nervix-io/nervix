use meticulous::ResultExt as _;

use super::*;

fn arm(patterns: &[HttpStatusPattern], outcome: HttpResponseOutcome) -> HttpResponseArm {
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
            matcher: matcher.to_string(),
            code: code.map(str::to_string),
        }),
        ..arm(&[HttpStatusPattern::Status(200)], outcome)
    }
}

fn rules(arms: Vec<HttpResponseArm>, any: HttpResponseOutcome) -> HttpResponseRules {
    HttpResponseRules {
        body: None,
        arms,
        any,
    }
}

/// What the arms of a statement `reader` describes read a body as: JSON, within the bound only an
/// emitter writes.
fn json_body(reader: HttpResponseReader) -> HttpJudgedBody {
    HttpJudgedBody {
        format: HttpResponseFormat::Json,
        max_size: match reader {
            HttpResponseReader::Emitter => Some("64KiB".parse().assured("a valid size")),
            HttpResponseReader::PollingIngestor => None,
        },
    }
}

const READERS: [HttpResponseReader; 2] = [
    HttpResponseReader::Emitter,
    HttpResponseReader::PollingIngestor,
];

/// The one reason a statement of either kind refuses `rules`.
fn refusal(rules: &HttpResponseRules) -> HttpResponseRulesError {
    let [emitter, ingestor] = READERS.map(|reader| refusal_of(rules, reader));
    assert_eq!(emitter, ingestor, "both statements hold the arms alike");
    emitter
}

fn refusal_of(rules: &HttpResponseRules, reader: HttpResponseReader) -> HttpResponseRulesError {
    rules
        .validate(reader)
        .expect_err("the arms are refused")
        .current_context()
        .clone()
}

fn assert_valid(rules: &HttpResponseRules) {
    for reader in READERS {
        assert_eq!(rules.validate(reader).ok(), Some(()), "{reader:?}");
    }
}

/// A service that answers 409 for a record it already has, written as the second arm.
fn delivering_conflicts() -> HttpResponseRules {
    rules(
        vec![
            arm(&[HttpStatusPattern::Hundred(2)], HttpResponseOutcome::Ok),
            arm(&[HttpStatusPattern::Status(409)], HttpResponseOutcome::Ok),
            arm(
                &[
                    HttpStatusPattern::Status(401),
                    HttpStatusPattern::Status(403),
                ],
                HttpResponseOutcome::Misconfigured,
            ),
            arm(
                &[
                    HttpStatusPattern::Status(429),
                    HttpStatusPattern::Hundred(5),
                ],
                HttpResponseOutcome::Retry,
            ),
            arm(
                &[HttpStatusPattern::Status(413)],
                HttpResponseOutcome::RefusedAsDestinationLimit,
            ),
        ],
        HttpResponseOutcome::Refused,
    )
}

/// A service that answers 200 to every request and says in the body whether it failed, for a
/// statement `reader` describes.
fn reading_bodies(reader: HttpResponseReader) -> HttpResponseRules {
    HttpResponseRules {
        body: Some(json_body(reader)),
        ..rules(
            vec![
                arm(
                    &[
                        HttpStatusPattern::Status(502),
                        HttpStatusPattern::Status(503),
                    ],
                    HttpResponseOutcome::Retry,
                ),
                testing_body(
                    ".error == \"ratelimited\"",
                    HttpResponseOutcome::Retry,
                    None,
                ),
                testing_body(".ok == false", HttpResponseOutcome::Refused, Some(".error")),
                arm(&[HttpStatusPattern::Hundred(2)], HttpResponseOutcome::Ok),
            ],
            HttpResponseOutcome::Refused,
        )
    }
}

#[test]
fn arms_that_name_every_status_once_are_valid() {
    assert_valid(&delivering_conflicts());
    let every = HttpResponseRules::every_status(HttpResponseOutcome::Retry);
    assert_valid(&every);
    assert_eq!(every.to_canonical_plexus(), "ON RESPONSE ANY RETRY");
}

#[test]
fn the_arms_render_as_a_statement_writes_them() {
    assert_eq!(
        delivering_conflicts().to_canonical_plexus(),
        "ON RESPONSE 2xx OK ON RESPONSE 409 OK ON RESPONSE 401, 403 MISCONFIGURED ON RESPONSE \
         429, 5xx RETRY ON RESPONSE 413 REFUSED AS DESTINATION LIMIT ON RESPONSE ANY REFUSED"
    );
}

/// The clauses that say how a body is read come once, before the first arm, and a condition's
/// program is quoted in the form that holds its text.
#[test]
fn arms_that_test_the_body_render_after_the_clauses_that_say_how_it_is_read() {
    let arms = "ON RESPONSE 502, 503 RETRY ON RESPONSE 200 WHERE JAQ '.error == \"ratelimited\"' \
                RETRY ON RESPONSE 200 WHERE JAQ '.ok == false' REFUSED CODE JAQ '.error' ON \
                RESPONSE 2xx OK ON RESPONSE ANY REFUSED";
    assert_eq!(
        reading_bodies(HttpResponseReader::Emitter).to_canonical_plexus(),
        format!("RESPONSE FORMAT JSON MAX RESPONSE SIZE 64KiB {arms}")
    );
    assert_eq!(
        reading_bodies(HttpResponseReader::PollingIngestor).to_canonical_plexus(),
        format!("RESPONSE FORMAT JSON {arms}")
    );
    let quoting = rules(
        vec![testing_body(
            ".state == 'late'",
            HttpResponseOutcome::Misconfigured,
            Some("\"a\" + 'b'"),
        )],
        HttpResponseOutcome::Ok,
    );
    assert_eq!(
        quoting.to_canonical_plexus(),
        "ON RESPONSE 200 WHERE JAQ \".state == 'late'\" MISCONFIGURED CODE JAQ $s$\"a\" + 'b'$s$ \
         ON RESPONSE ANY OK"
    );
}

#[test]
fn every_format_is_written_as_its_own_word() {
    let mut written = Vec::new();
    for format in HttpResponseFormat::ALL {
        written.push(format.to_string());
    }
    assert_eq!(written, ["JSON", "YAML", "TOML", "XML", "CBOR", "RAW"]);
}

#[test]
fn an_arm_names_at_least_one_status() {
    assert_eq!(
        refusal(&rules(
            vec![arm(&[], HttpResponseOutcome::Ok)],
            HttpResponseOutcome::Refused
        )),
        HttpResponseRulesError::NoStatus { arm: 1 }
    );
}

#[test]
fn a_pattern_names_a_final_status_a_service_can_answer_with() {
    for pattern in [
        HttpStatusPattern::Status(99),
        HttpStatusPattern::Status(600),
        HttpStatusPattern::Hundred(0),
        HttpStatusPattern::Hundred(6),
    ] {
        assert_eq!(
            refusal(&rules(
                vec![arm(&[pattern], HttpResponseOutcome::Ok)],
                HttpResponseOutcome::Refused
            )),
            HttpResponseRulesError::NotAStatus {
                pattern: pattern.to_string()
            }
        );
    }
    let edges = rules(
        vec![
            arm(
                &[
                    HttpStatusPattern::Status(100),
                    HttpStatusPattern::Status(599),
                ],
                HttpResponseOutcome::Ok,
            ),
            arm(
                &[HttpStatusPattern::Hundred(1), HttpStatusPattern::Hundred(5)],
                HttpResponseOutcome::Retry,
            ),
        ],
        HttpResponseOutcome::Refused,
    );
    assert_valid(&edges);
}

#[test]
fn a_pattern_an_earlier_pattern_already_names_is_refused_as_unreachable() {
    assert_eq!(
        refusal(&rules(
            vec![
                arm(
                    &[HttpStatusPattern::Hundred(4)],
                    HttpResponseOutcome::Refused
                ),
                arm(&[HttpStatusPattern::Status(409)], HttpResponseOutcome::Ok),
            ],
            HttpResponseOutcome::Retry
        )),
        HttpResponseRulesError::Unreachable {
            pattern: "409".to_string(),
            arm: 2,
            covered_by: 1
        }
    );
    assert_eq!(
        refusal(&rules(
            vec![arm(
                &[
                    HttpStatusPattern::Status(429),
                    HttpStatusPattern::Status(429)
                ],
                HttpResponseOutcome::Retry
            )],
            HttpResponseOutcome::Refused
        )),
        HttpResponseRulesError::Unreachable {
            pattern: "429".to_string(),
            arm: 1,
            covered_by: 1
        }
    );
    // A status written before its hundred narrows it, so both stay reachable.
    let narrowed = rules(
        vec![
            arm(&[HttpStatusPattern::Status(409)], HttpResponseOutcome::Ok),
            arm(
                &[HttpStatusPattern::Hundred(4)],
                HttpResponseOutcome::Refused,
            ),
        ],
        HttpResponseOutcome::Retry,
    );
    assert_valid(&narrowed);
}

/// An arm with a condition leaves the answers it does not match to the arms after it, so the same
/// status stays reachable there; an arm without one leaves none, to conditions either.
#[test]
fn a_condition_leaves_its_statuses_reachable_for_the_arms_after_it() {
    for reader in READERS {
        assert_eq!(reading_bodies(reader).validate(reader).ok(), Some(()));
    }

    let mut decided = reading_bodies(HttpResponseReader::Emitter);
    decided.arms.swap(1, 3);
    assert_eq!(
        refusal_of(&decided, HttpResponseReader::Emitter),
        HttpResponseRulesError::Unreachable {
            pattern: "200".to_string(),
            arm: 3,
            covered_by: 2,
        },
        "the arm for 2xx answers decides every 200 before any condition sees its body"
    );

    let mut repeated = reading_bodies(HttpResponseReader::Emitter);
    repeated.arms[1]
        .statuses
        .push(HttpStatusPattern::Status(200));
    assert_eq!(
        refusal_of(&repeated, HttpResponseReader::Emitter),
        HttpResponseRulesError::Unreachable {
            pattern: "200".to_string(),
            arm: 2,
            covered_by: 2,
        },
        "one arm names a status once"
    );
}

#[test]
fn a_statement_says_how_a_body_is_read_exactly_when_an_arm_tests_one() {
    for reader in READERS {
        let mut unread = reading_bodies(reader);
        assert!(unread.read_bodies());
        unread.body = None;
        assert!(!unread.read_bodies());
        let refused = refusal_of(&unread, reader);
        assert_eq!(refused, HttpResponseRulesError::FormatRequired { arm: 2 });
        assert!(
            refused
                .to_string()
                .contains("WHERE JAQ reads the body, so write RESPONSE FORMAT before the arms"),
            "{refused}"
        );

        let unused = HttpResponseRules {
            body: Some(json_body(reader)),
            ..delivering_conflicts()
        };
        assert_eq!(
            refusal_of(&unused, reader),
            HttpResponseRulesError::FormatUnused
        );
    }
}

/// An emitter reads a body for its arms alone, so it bounds that body itself; a polling ingestor
/// bounds every body it reads already.
#[test]
fn only_an_emitter_bounds_the_body_its_arms_read_beside_their_format() {
    let of_emitter = reading_bodies(HttpResponseReader::Emitter);
    assert_eq!(
        refusal_of(&of_emitter, HttpResponseReader::PollingIngestor),
        HttpResponseRulesError::SizeRefused
    );
    let of_ingestor = reading_bodies(HttpResponseReader::PollingIngestor);
    assert_eq!(
        refusal_of(&of_ingestor, HttpResponseReader::Emitter),
        HttpResponseRulesError::SizeRequired
    );
}

#[test]
fn an_ok_arm_takes_no_code_from_the_body() {
    for reader in READERS {
        let mut accepting = reading_bodies(reader);
        accepting.arms[2].outcome = HttpResponseOutcome::Ok;
        assert_eq!(
            refusal_of(&accepting, reader),
            HttpResponseRulesError::CodeWithoutError { arm: 3 }
        );
        for outcome in [
            HttpResponseOutcome::Retry,
            HttpResponseOutcome::Misconfigured,
            HttpResponseOutcome::Refused,
            HttpResponseOutcome::RefusedAsDestinationLimit,
        ] {
            accepting.arms[2].outcome = outcome;
            assert_eq!(accepting.validate(reader).ok(), Some(()), "{outcome}");
        }
    }
}

#[test]
fn a_pattern_reads_back_from_the_text_it_writes() {
    for pattern in [
        HttpStatusPattern::Status(100),
        HttpStatusPattern::Status(409),
        HttpStatusPattern::Hundred(4),
        HttpStatusPattern::Hundred(5),
    ] {
        assert_eq!(
            pattern.to_string().parse::<HttpStatusPattern>().ok(),
            Some(pattern)
        );
    }
    assert_eq!(
        "5XX".parse::<HttpStatusPattern>().ok(),
        Some(HttpStatusPattern::Hundred(5))
    );
    for text in ["", "40", "4090", "4x", "xx", "40x", " 409", "4.0", "+409"] {
        assert!(text.parse::<HttpStatusPattern>().is_err(), "{text:?}");
    }
}
