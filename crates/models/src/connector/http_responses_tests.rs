use super::*;

fn arm(patterns: &[HttpStatusPattern], outcome: HttpResponseOutcome) -> HttpResponseArm {
    HttpResponseArm {
        statuses: patterns.to_vec(),
        outcome,
    }
}

fn rules(arms: Vec<HttpResponseArm>, any: HttpResponseOutcome) -> HttpResponseRules {
    HttpResponseRules { arms, any }
}

fn refusal(rules: &HttpResponseRules) -> HttpResponseRulesError {
    rules
        .validate()
        .expect_err("the arms are refused")
        .current_context()
        .clone()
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

#[test]
fn the_first_arm_that_names_a_status_decides_and_any_takes_the_rest() {
    let rules = delivering_conflicts();
    assert_eq!(rules.validate().ok(), Some(()));
    for (status, outcome) in [
        (200, HttpResponseOutcome::Ok),
        (204, HttpResponseOutcome::Ok),
        (299, HttpResponseOutcome::Ok),
        (409, HttpResponseOutcome::Ok),
        (401, HttpResponseOutcome::Misconfigured),
        (403, HttpResponseOutcome::Misconfigured),
        (429, HttpResponseOutcome::Retry),
        (500, HttpResponseOutcome::Retry),
        (599, HttpResponseOutcome::Retry),
        (413, HttpResponseOutcome::RefusedAsDestinationLimit),
        (422, HttpResponseOutcome::Refused),
        (304, HttpResponseOutcome::Refused),
        (100, HttpResponseOutcome::Refused),
    ] {
        assert_eq!(rules.outcome_of(status), outcome, "status {status}");
    }
}

#[test]
fn a_list_of_only_the_any_arm_gives_every_status_its_outcome() {
    let every = HttpResponseRules::every_status(HttpResponseOutcome::Retry);
    assert_eq!(every.validate().ok(), Some(()));
    for status in [100, 200, 404, 599] {
        assert_eq!(every.outcome_of(status), HttpResponseOutcome::Retry);
    }
    assert_eq!(every.to_canonical_plexus(), "ON RESPONSE ANY RETRY");
    assert_eq!(every.option_value(), "ANY RETRY");
}

#[test]
fn the_arms_render_as_a_statement_writes_them() {
    let rules = delivering_conflicts();
    assert_eq!(
        rules.to_canonical_plexus(),
        "ON RESPONSE 2xx OK ON RESPONSE 409 OK ON RESPONSE 401, 403 MISCONFIGURED ON RESPONSE \
         429, 5xx RETRY ON RESPONSE 413 REFUSED AS DESTINATION LIMIT ON RESPONSE ANY REFUSED"
    );
    assert_eq!(
        format!("ON RESPONSE {}", rules.option_value()),
        rules.to_canonical_plexus()
    );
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
    assert_eq!(edges.validate().ok(), Some(()));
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
    assert_eq!(narrowed.validate().ok(), Some(()));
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
