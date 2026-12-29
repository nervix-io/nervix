//! How a statement's arms judge an answer by its status and by its body.
//!
//! Layer: test harness.
//!
//! - **Owns.** The order in which arms are tried, what a condition accepts, the codes taken from a
//!   body, how each format and an empty body are read, what the node runs and holds while a body is
//!   judged, and the plans that cannot be opened.
//! - **Depends on.** The compiled arms, the vocabulary's Models, the JAQ engine, the Model
//!   generators and a default bounded executor.
//! - **Must not know.** How an answer arrives, or what either entity does with a verdict.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector::BodyChunk;
use nervix_models::{HeldMemoryHolder, HttpJudgedBody, HttpResponseArm, HttpResponseReader};

use super::*;

/// An arm for `statuses` with the condition and code its JAQ programs say.
fn arm(
    statuses: &[HttpStatusPattern],
    matcher: Option<&str>,
    outcome: HttpResponseOutcome,
    code: Option<&str>,
) -> HttpResponseArm {
    HttpResponseArm {
        statuses: statuses.to_vec(),
        condition: matcher.map(|matcher| HttpBodyCondition {
            matcher: matcher.to_string(),
            code: code.map(str::to_string),
        }),
        outcome,
    }
}

const OK: HttpStatusPattern = HttpStatusPattern::Status(200);

fn limit() -> PayloadSizeLimit {
    "64KiB".parse().assured("a valid size")
}

/// The arms of an emitter that reads a body as `format`.
fn rules(
    format: HttpResponseFormat,
    arms: Vec<HttpResponseArm>,
    any: HttpResponseOutcome,
) -> HttpResponseRules {
    let rules = HttpResponseRules {
        body: Some(HttpJudgedBody {
            format,
            max_size: Some(limit()),
        }),
        arms,
        any,
    };
    rules
        .validate(HttpResponseReader::Emitter)
        .assured("the tests write only arms a statement can");
    rules
}

/// A service that answers 200 to every request and says in the body whether it failed.
fn slack() -> HttpResponseRules {
    rules(
        HttpResponseFormat::Json,
        vec![
            arm(
                &[
                    HttpStatusPattern::Status(502),
                    HttpStatusPattern::Status(503),
                ],
                None,
                HttpResponseOutcome::Retry,
                None,
            ),
            arm(
                &[OK],
                Some(".ok == false and .error == \"ratelimited\""),
                HttpResponseOutcome::Retry,
                None,
            ),
            arm(
                &[OK],
                Some(".ok == false"),
                HttpResponseOutcome::Refused,
                Some(".error"),
            ),
            arm(
                &[HttpStatusPattern::Hundred(2)],
                None,
                HttpResponseOutcome::Ok,
                None,
            ),
        ],
        HttpResponseOutcome::Misconfigured,
    )
}

fn opened(rules: HttpResponseRules, executor: &Executor) -> ResponseArms {
    ResponseArms::open(rules, None, executor.clone()).assured("the tests' programs compile")
}

/// `bytes` as an entity that counts what it holds on `executor` read them.
fn read(bytes: &[u8], executor: &Executor) -> BoundedBody {
    let line = executor.held_memory().line(HeldMemoryHolder::Emitters);
    let mut body = BoundedBody::empty(limit().bytes().get(), Some(&line));
    assert_eq!(body.take(bytes), BodyChunk::Taken);
    body
}

/// What `arms` make of a 200 answer that carries `body`, whose first arm tests it.
async fn judged(arms: &ResponseArms, body: &[u8]) -> JudgedAnswer {
    let ByStatus::Undecided(test) = arms.by_status(200) else {
        panic!("the first arm of every list below that names 200 tests the body");
    };
    test.judge(read(body, &arms.executor))
        .await
        .assured("a running node runs the arms' programs")
}

/// The verdict `arms` give a 200 answer that carries `body`.
async fn verdict(arms: &ResponseArms, body: &[u8]) -> Verdict {
    judged(arms, body)
        .await
        .verdict
        .assured("the body is one value of the declared format")
}

fn code(text: &str) -> Option<ExternalErrorCode> {
    Some(ExternalErrorCode::new(text).assured("the tests name no empty code"))
}

/// What `arms` decide by `status` alone, or `None` where they read the body first.
fn by_status(arms: &ResponseArms, status: u16) -> Option<HttpResponseOutcome> {
    match arms.by_status(status) {
        ByStatus::Decided(outcome) => Some(outcome),
        ByStatus::Undecided(test) => {
            assert_eq!(
                test.reading(),
                BodyReading {
                    format: HttpResponseFormat::Json,
                    limit: limit(),
                }
            );
            None
        }
    }
}

#[nervix_primitives::test]
async fn the_first_arm_that_names_a_status_decides_unless_it_tests_the_body() {
    let arms = opened(slack(), &Executor::default());
    assert!(arms.read_bodies());
    for (status, decided) in [
        (200, None),
        (201, Some(HttpResponseOutcome::Ok)),
        (299, Some(HttpResponseOutcome::Ok)),
        (502, Some(HttpResponseOutcome::Retry)),
        (500, Some(HttpResponseOutcome::Misconfigured)),
        (404, Some(HttpResponseOutcome::Misconfigured)),
        (100, Some(HttpResponseOutcome::Misconfigured)),
    ] {
        assert_eq!(by_status(&arms, status), decided, "status {status}");
    }

    // An arm without a condition decides before a later condition sees the body.
    let statuses_first = rules(
        HttpResponseFormat::Json,
        vec![
            arm(&[OK], None, HttpResponseOutcome::Ok, None),
            arm(
                &[HttpStatusPattern::Hundred(2)],
                Some(".ok"),
                HttpResponseOutcome::Refused,
                None,
            ),
        ],
        HttpResponseOutcome::Retry,
    );
    let arms = opened(statuses_first, &Executor::default());
    assert_eq!(by_status(&arms, 200), Some(HttpResponseOutcome::Ok));
    assert_eq!(by_status(&arms, 202), None);

    let every = HttpResponseRules::every_status(HttpResponseOutcome::Retry);
    let arms = opened(every, &Executor::default());
    assert!(!arms.read_bodies());
    assert_eq!(by_status(&arms, 200), Some(HttpResponseOutcome::Retry));
}

#[nervix_primitives::test]
async fn the_first_arm_whose_condition_the_body_satisfies_judges_it() {
    let arms = opened(slack(), &Executor::default());
    for (body, outcome, service) in [
        (
            r#"{"ok": false, "error": "ratelimited"}"#,
            HttpResponseOutcome::Retry,
            None,
        ),
        (
            r#"{"ok": false, "error": "channel_not_found"}"#,
            HttpResponseOutcome::Refused,
            code("channel_not_found"),
        ),
        (r#"{"ok": false}"#, HttpResponseOutcome::Refused, None),
        (r#"{"ok": true}"#, HttpResponseOutcome::Ok, None),
        // A body the conditions were not written for satisfies none of them.
        (r#"["ok", false]"#, HttpResponseOutcome::Ok, None),
        ("", HttpResponseOutcome::Ok, None),
    ] {
        assert_eq!(
            verdict(&arms, body.as_bytes()).await,
            Verdict {
                outcome,
                code: service
            },
            "{body}"
        );
    }

    // No arm is left for a 200 the one condition does not accept, so `ANY` judges it.
    let only_failures = rules(
        HttpResponseFormat::Json,
        vec![arm(
            &[OK],
            Some(".ok == false"),
            HttpResponseOutcome::Refused,
            None,
        )],
        HttpResponseOutcome::Ok,
    );
    let arms = opened(only_failures, &Executor::default());
    assert_eq!(
        verdict(&arms, br#"{"ok": true}"#).await,
        Verdict::by_status(HttpResponseOutcome::Ok)
    );
}

/// A matcher accepts a body when the first value it yields is neither `null` nor `false`; one that
/// yields nothing, or fails, does not.
#[nervix_primitives::test]
async fn a_condition_accepts_every_first_value_but_null_and_false() {
    for (matcher, accepts) in [
        ("true", true),
        ("0", true),
        ("\"\"", true),
        ("[]", true),
        ("{}", true),
        (".present", true),
        ("true, false", true),
        ("false, true", false),
        ("false", false),
        ("null", false),
        (".absent", false),
        ("empty", false),
        ("error(\"no\")", false),
        (".present.deeper", false),
    ] {
        let tested = rules(
            HttpResponseFormat::Json,
            vec![arm(
                &[OK],
                Some(matcher),
                HttpResponseOutcome::Refused,
                None,
            )],
            HttpResponseOutcome::Ok,
        );
        let arms = opened(tested, &Executor::default());
        let expected = if accepts {
            HttpResponseOutcome::Refused
        } else {
            HttpResponseOutcome::Ok
        };
        assert_eq!(
            verdict(&arms, br#"{"present": "here"}"#).await.outcome,
            expected,
            "{matcher}"
        );
    }
}

/// A code is a string or a number of at most 128 bytes. Anything else a program yields leaves the
/// answer its status.
#[nervix_primitives::test]
async fn a_code_is_a_short_string_or_number_and_nothing_else() {
    let longest = "c".repeat(MAX_CODE_BYTES);
    let body = serde_json::json!({
        "error": "invalid_auth",
        "number": 40012,
        "longest": longest,
        "too_long": format!("{longest}c"),
        "too_long_in_bytes": "ü".repeat(65),
        "blank": "",
        "flag": false,
        "nested": { "code": "inner" },
        "absent": null,
    })
    .to_string();
    for (program, expected) in [
        (".error", code("invalid_auth")),
        (".number", code("40012")),
        (".nested.code", code("inner")),
        (".error, .number", code("invalid_auth")),
        (".longest", code(&longest)),
        (".too_long", None),
        (".too_long_in_bytes", None),
        (".blank", None),
        (".flag", None),
        (".nested", None),
        (".absent", None),
        ("[.error]", None),
        ("empty", None),
        ("error(.error)", None),
    ] {
        let tested = rules(
            HttpResponseFormat::Json,
            vec![arm(
                &[OK],
                Some("true"),
                HttpResponseOutcome::Refused,
                Some(program),
            )],
            HttpResponseOutcome::Ok,
        );
        let arms = opened(tested, &Executor::default());
        assert_eq!(
            verdict(&arms, body.as_bytes()).await,
            Verdict {
                outcome: HttpResponseOutcome::Refused,
                code: expected
            },
            "{program}"
        );
    }
}

/// Each format reads the one value a service's own error report holds in it, and gives the arms
/// `null` for an answer without a body; `RAW` gives every body as one string.
#[nervix_primitives::test]
async fn every_format_reads_the_body_for_its_arms() {
    let cbor = {
        let mut body = vec![0xa1, 0x65];
        body.extend_from_slice(b"error");
        body.push(0x64);
        body.extend_from_slice(b"full");
        body
    };
    for (format, body, matcher, program) in [
        (
            HttpResponseFormat::Json,
            br#"{"error": "full"}"#.to_vec(),
            ".error",
            ".error",
        ),
        (
            HttpResponseFormat::Yaml,
            b"error: full\n".to_vec(),
            ".error",
            ".error",
        ),
        (
            HttpResponseFormat::Toml,
            b"error = \"full\"\n".to_vec(),
            ".error",
            ".error",
        ),
        (
            HttpResponseFormat::Xml,
            b"<?xml version=\"1.0\"?><error>full</error>".to_vec(),
            ".t == \"error\"",
            ".c[0]",
        ),
        (HttpResponseFormat::Cbor, cbor, ".error", ".error"),
        (
            HttpResponseFormat::Raw,
            b"error: full".to_vec(),
            "startswith(\"error\")",
            "split(\": \")[1]",
        ),
    ] {
        let tested = rules(
            format,
            vec![
                arm(&[OK], Some(". == null"), HttpResponseOutcome::Retry, None),
                arm(
                    &[OK],
                    Some(". == \"\""),
                    HttpResponseOutcome::Misconfigured,
                    None,
                ),
                arm(
                    &[OK],
                    Some(matcher),
                    HttpResponseOutcome::Refused,
                    Some(program),
                ),
            ],
            HttpResponseOutcome::Ok,
        );
        let arms = opened(tested, &Executor::default());
        assert_eq!(
            verdict(&arms, &body).await,
            Verdict {
                outcome: HttpResponseOutcome::Refused,
                code: code("full")
            },
            "{format}"
        );
        let without_a_body = if format == HttpResponseFormat::Raw {
            HttpResponseOutcome::Misconfigured
        } else {
            HttpResponseOutcome::Retry
        };
        assert_eq!(
            verdict(&arms, b"").await,
            Verdict::by_status(without_a_body),
            "{format}"
        );
    }
}

/// A body that is not one value of the declared format gets no verdict, and the reason names the
/// format without quoting the body. `RAW` reads every body.
#[nervix_primitives::test]
async fn a_body_that_is_not_one_value_of_its_format_gets_no_verdict() {
    let arms = opened(slack(), &Executor::default());
    for (body, reason) in [
        ("<html>private-body</html>", "failed to decode JSON payload"),
        (
            "{\"ok\": false, \"error\": \"private-body",
            "failed to decode JSON payload",
        ),
        (
            "{\"ok\": true} {\"error\": \"private-body\"}",
            "failed to decode JSON payload: it holds more than one value",
        ),
        (" \n", "failed to decode JSON payload: it holds no value"),
    ] {
        let judged = judged(&arms, body.as_bytes()).await;
        let unreadable = judged
            .verdict
            .expect_err("the body is not one JSON value")
            .to_string();
        assert_eq!(unreadable, reason, "{body}");
        assert!(!unreadable.contains("private-body"), "{unreadable}");
        assert_eq!(
            judged.body.bytes,
            body.as_bytes(),
            "a poll still hands the body on"
        );
    }

    let raw = rules(
        HttpResponseFormat::Raw,
        vec![arm(
            &[OK],
            Some("contains(\"private-body\")"),
            HttpResponseOutcome::Refused,
            Some("."),
        )],
        HttpResponseOutcome::Ok,
    );
    let arms = opened(raw, &Executor::default());
    for (body, expected) in [
        (b"private-body: full".as_slice(), code("private-body: full")),
        // Bytes that are not text still match, but no text code can hold them.
        (b"\xff\xfe private-body", None),
    ] {
        assert_eq!(
            verdict(&arms, body).await,
            Verdict {
                outcome: HttpResponseOutcome::Refused,
                code: expected
            }
        );
    }
}

/// One body is one job behind the data-path semaphore, charged what it reads, and the body stays
/// counted as the entity's own until the entity lets it go, in the allocation it arrived in.
#[nervix_primitives::test]
async fn judging_a_body_is_one_data_path_job_and_keeps_the_body_counted() {
    let executor = Executor::default();
    let arms = opened(slack(), &executor);
    let held = || {
        executor
            .held_memory()
            .report()
            .bytes_of(HeldMemoryHolder::Emitters)
            .assured("every node reports its emitters' line")
    };
    let admitted = || {
        executor
            .snapshot()
            .semaphore(CpuSemaphore::DataPath)
            .admitted
    };
    let before = admitted();

    let body = read(br#"{"ok": false, "error": "full"}"#, &executor);
    let arrived_at = body.bytes().as_ptr();
    let counted = held();
    assert!(counted >= 30, "the body is counted: {counted}");
    let ByStatus::Undecided(test) = arms.by_status(200) else {
        panic!("a 200 answer's body is tested");
    };
    let judged = test
        .judge(body)
        .await
        .assured("a running node runs the arms' programs");

    assert_eq!(
        judged.verdict.assured("the body is JSON").code,
        code("full")
    );
    assert_eq!(admitted(), before + 1);
    assert_eq!(judged.body.bytes.as_ptr(), arrived_at);
    assert_eq!(held(), counted);
    assert_eq!(
        executor.data_memory().total_bytes,
        counted,
        "the job returned its charge"
    );
    drop(judged.body);
    assert_eq!(held(), 0);
    assert_eq!(executor.data_memory().total_bytes, 0);
}

/// The registry compiles every program at `CREATE` and holds every condition to a format, so a plan
/// that keeps neither promise fails to open, naming the arm.
#[nervix_primitives::test]
async fn a_plan_whose_arms_cannot_judge_fails_to_open_and_names_the_arm() {
    let broken = |matcher: &str, program: Option<&str>| {
        let tested = rules(
            HttpResponseFormat::Json,
            vec![
                arm(
                    &[HttpStatusPattern::Hundred(5)],
                    None,
                    HttpResponseOutcome::Retry,
                    None,
                ),
                arm(&[OK], Some(matcher), HttpResponseOutcome::Refused, program),
            ],
            HttpResponseOutcome::Ok,
        );
        let Err(error) = ResponseArms::open(tested, None, Executor::default()) else {
            panic!("a program that does not compile judges nothing");
        };
        assert!(
            error
                .downcast_ref::<nervix_jaq::JaqProgramError>()
                .is_some(),
            "{error:?}"
        );
        error.current_context().to_string()
    };
    assert_eq!(
        broken(".ok ==", None),
        "the WHERE JAQ program of ON RESPONSE arm 2 does not compile"
    );
    assert_eq!(
        broken(".ok", Some(".error | nope")),
        "the CODE JAQ program of ON RESPONSE arm 2 does not compile"
    );

    let mut unread = slack();
    unread.body = None;
    let Err(error) = ResponseArms::open(unread, Some(limit()), Executor::default()) else {
        panic!("no format says how the arms read a body");
    };
    assert!(matches!(
        error.current_context(),
        ResponseArmsError::UnreadBody { arm: 2 }
    ));

    let mut unbounded = slack();
    unbounded.body = Some(HttpJudgedBody {
        format: HttpResponseFormat::Json,
        max_size: None,
    });
    let arms = ResponseArms::open(unbounded.clone(), Some(limit()), Executor::default())
        .assured("a polling ingestor's own bound stands in for the one its arms do not write");
    assert_eq!(by_status(&arms, 200), None);
    assert!(
        ResponseArms::open(unbounded, None, Executor::default()).is_err(),
        "an emitter's arms write their own bound"
    );
}

/// For every list a statement can write and every status a service can answer with, the arms give
/// the verdict of the first arm that names the status and has no condition, or one whose matcher's
/// first output on the body is neither `null` nor `false`, read here through the engine's JSON
/// values; the `ANY` arm's where there is none. They read the body exactly when the first arm that
/// names the status has a condition.
#[test]
fn bolero_the_first_matching_arm_judges_every_answer() {
    const BODIES: [&str; 4] = [
        r#"{"ok": false, "error": "ratelimited", "items": [1, 2]}"#,
        r#"{"ok": true, "items": []}"#,
        "\"busy\"",
        "",
    ];
    let truth = |matcher: &str, body: &str| {
        let value = if body.is_empty() {
            JsonValue::Null
        } else {
            serde_json::from_str(body).assured("the bodies above are JSON")
        };
        let program =
            CompiledJaqProgram::compile(matcher).assured("the generators write valid programs");
        match program.run_first(value) {
            Ok(Some(JsonValue::Null | JsonValue::Bool(false))) | Ok(None) | Err(_) => false,
            Ok(Some(_)) => true,
        }
    };
    bolero::check!()
        .with_iterations(64)
        .with_max_len(128)
        .for_each(|bytes: &[u8]| {
            let mut arbitrary =
                nervix_arbitrary::Arbitrary::new(bytes, nervix_arbitrary::Domain::Plexus);
            let rules = arbitrary.http_response_rules(HttpResponseReader::Emitter);
            let body = BODIES[bytes.len() % BODIES.len()];
            let arms = opened(rules.clone(), &Executor::default());
            let value = read_body(
                HttpResponseFormat::Json,
                &Bytes::from_static(body.as_bytes()),
            )
            .assured("the bodies above are JSON, or no body at all");
            let mut accepts = Vec::with_capacity(rules.arms.len());
            for arm in &rules.arms {
                accepts.push(match &arm.condition {
                    Some(condition) => truth(&condition.matcher, body),
                    None => true,
                });
            }
            for status in nervix_models::HTTP_LOWEST_STATUS..=nervix_models::HTTP_HIGHEST_STATUS {
                let naming = || {
                    rules.arms.iter().zip(&accepts).filter(|(arm, _)| {
                        arm.statuses.iter().any(|pattern| pattern.matches(status))
                    })
                };
                let tests_body = naming()
                    .next()
                    .is_some_and(|(arm, _)| arm.condition.is_some());
                let expected = match naming().find(|(_, accepts)| **accepts) {
                    Some((arm, _)) => arm.outcome,
                    None => rules.any,
                };
                let reads_body = match arms.by_status(status) {
                    ByStatus::Decided(outcome) => {
                        assert_eq!(outcome, expected, "{status} under {rules:?}");
                        false
                    }
                    ByStatus::Undecided(_) => true,
                };
                assert_eq!(reads_body, tests_body, "{status} under {rules:?}");
                let verdict = arms
                    .compiled
                    .verdict(status, &value, &Cancellation::cooperative());
                assert_eq!(verdict.outcome, expected, "{status} under {rules:?}");
            }
        });
}
