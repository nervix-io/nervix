use super::*;

fn arm(patterns: &[HttpStatusPattern], outcome: HttpResponseOutcome) -> HttpResponseArm {
    HttpResponseArm {
        statuses: HttpResponseStatuses::Listed(patterns.to_vec()),
        outcome,
    }
}

fn any(outcome: HttpResponseOutcome) -> HttpResponseArm {
    HttpResponseArm {
        statuses: HttpResponseStatuses::Any,
        outcome,
    }
}

fn rules(arms: Vec<HttpResponseArm>) -> HttpResponseRules {
    HttpResponseRules { arms }
}

fn refusal(rules: &HttpResponseRules) -> HttpResponseRulesError {
    rules
        .validate()
        .expect_err("the arms are refused")
        .current_context()
        .clone()
}

/// A service that answers 409 for a record it already has, written as the first arm.
fn delivering_conflicts() -> HttpResponseRules {
    rules(vec![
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
        any(HttpResponseOutcome::Refused),
    ])
}

#[test]
fn the_first_arm_that_names_a_status_decides_and_any_takes_the_rest() {
    let rules = delivering_conflicts();
    assert_eq!(rules.validate().ok(), Some(()));
    for (status, outcome) in [
        (200, HttpResponseOutcome::Ok),
        (204, HttpResponseOutcome::Ok),
        (409, HttpResponseOutcome::Ok),
        (401, HttpResponseOutcome::Misconfigured),
        (403, HttpResponseOutcome::Misconfigured),
        (429, HttpResponseOutcome::Retry),
        (503, HttpResponseOutcome::Retry),
        (413, HttpResponseOutcome::RefusedAsDestinationLimit),
        (422, HttpResponseOutcome::Refused),
        (304, HttpResponseOutcome::Refused),
        (101, HttpResponseOutcome::Refused),
    ] {
        assert_eq!(rules.outcome_of(status), Some(outcome), "status {status}");
    }
}

#[test]
fn the_arms_render_as_a_statement_writes_them() {
    assert_eq!(
        delivering_conflicts().to_canonical_plexus(),
        "ON RESPONSE 2xx OK ON RESPONSE 409 OK ON RESPONSE 401, 403 MISCONFIGURED ON RESPONSE \
         429, 5xx RETRY ON RESPONSE 413 REFUSED AS DESTINATION LIMIT ON RESPONSE ANY REFUSED"
    );
}

#[test]
fn a_list_must_end_with_any_and_name_it_nowhere_else() {
    assert_eq!(refusal(&rules(Vec::new())), HttpResponseRulesError::Empty);
    assert_eq!(
        refusal(&rules(vec![arm(
            &[HttpStatusPattern::Hundred(2)],
            HttpResponseOutcome::Ok
        )])),
        HttpResponseRulesError::MissingFinalAny
    );
    assert_eq!(
        refusal(&rules(vec![
            any(HttpResponseOutcome::Retry),
            any(HttpResponseOutcome::Refused)
        ])),
        HttpResponseRulesError::AnyBeforeLast { arm: 1 }
    );
    assert_eq!(
        refusal(&rules(vec![
            arm(&[], HttpResponseOutcome::Ok),
            any(HttpResponseOutcome::Refused)
        ])),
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
            refusal(&rules(vec![
                arm(&[pattern], HttpResponseOutcome::Ok),
                any(HttpResponseOutcome::Refused)
            ])),
            HttpResponseRulesError::NotAStatus {
                pattern: pattern.to_string()
            }
        );
    }
    let edges = rules(vec![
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
        any(HttpResponseOutcome::Refused),
    ]);
    assert_eq!(edges.validate().ok(), Some(()));
}

#[test]
fn a_pattern_an_earlier_pattern_already_names_is_refused_as_unreachable() {
    assert_eq!(
        refusal(&rules(vec![
            arm(
                &[HttpStatusPattern::Hundred(4)],
                HttpResponseOutcome::Refused
            ),
            arm(&[HttpStatusPattern::Status(409)], HttpResponseOutcome::Ok),
            any(HttpResponseOutcome::Retry)
        ])),
        HttpResponseRulesError::Unreachable {
            pattern: "409".to_string(),
            arm: 2,
            covered_by: 1
        }
    );
    assert_eq!(
        refusal(&rules(vec![
            arm(
                &[
                    HttpStatusPattern::Status(429),
                    HttpStatusPattern::Status(429)
                ],
                HttpResponseOutcome::Retry
            ),
            any(HttpResponseOutcome::Refused)
        ])),
        HttpResponseRulesError::Unreachable {
            pattern: "429".to_string(),
            arm: 1,
            covered_by: 1
        }
    );
    // A status written before its hundred narrows it, so both stay reachable.
    let narrowed = rules(vec![
        arm(&[HttpStatusPattern::Status(409)], HttpResponseOutcome::Ok),
        arm(
            &[HttpStatusPattern::Hundred(4)],
            HttpResponseOutcome::Refused,
        ),
        any(HttpResponseOutcome::Retry),
    ]);
    assert_eq!(narrowed.validate().ok(), Some(()));
}
