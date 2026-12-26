//! Validation of what an HTTP REQUEST emitter sends and how either HTTP request judges its answers.
//!
//! Layer: test harness.
//!
//! - **Owns.** Assertions that an HTTP emitter's method, path and declared headers are held, before
//!   anything opens, to what its body, its client's origin and its client's secrets allow, with
//!   the typed cause beneath each refusal and no secret value in it; and that the response arms of
//!   an emitter and of a polled request are held to ones that can judge every answer, with programs
//!   that compile.
//! - **Depends on.** The connector validation and the registry test fixtures.
//! - **Must not know.** How the HTTP connector opens or sends a request.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_models::{
    ClientConfigEntry, CreateClientHttp, EmitterBody, HttpBodyCondition, HttpEmitter,
    HttpJudgedBody, HttpRequestEmitter, HttpRequestFieldError, HttpRequestHeader,
    HttpRequestHeaderValue as Value, HttpRequestHeadersError, HttpRequestIngestMode,
    HttpRequestPublishingMode, HttpResponseArm, HttpResponseFormat, HttpResponseOutcome,
    HttpResponseRulesError, HttpStatusPattern,
};

use super::*;
use crate::registry::test_fixtures::{emitter, emitter_retry_policy, named};

/// The HTTP emitter's fixed request head is held, before anything opens, to what every request can
/// carry: its method for the body it selects, its path on its client's origin and its headers
/// against its client's secrets.
#[test]
fn an_http_request_head_is_checked_against_its_body_origin_and_client() {
    let domain: DomainName = named("default");
    let identifier: ModelName = named("emit");
    let entry = |key: &str, value: &str| ClientConfigEntry {
        key: key.to_string(),
        value: value.to_string(),
    };
    let client = CreateClientHttp {
        labels: Default::default(),
        max_requests: None,
        name: named("api"),
        mount: None,
        config: vec![
            entry("endpoint", "https://api.example.com"),
            entry("timeout_ms", "5000"),
            entry("secret.api_token", "Bearer token"),
        ]
        .into(),
    };
    let origin = super::validate_http_emitter_client(&domain, &identifier, &client)
        .expect("the client names an origin and a timeout");
    let header = |name: &str, value| HttpRequestHeader {
        name: name.to_string(),
        value,
    };
    let literal = |value: &str| Value::Literal(value.to_string());
    let secret = |key: &str| Value::ClientSecret(key.to_string());
    let emitter_with = |method: &str, path: &str, headers, body| {
        let Model::Emitter(mut emitter) = emitter("emit", "events", "event_codec", "api") else {
            panic!("the emitter fixture constructs an emitter model");
        };
        emitter.body = body;
        *emitter.connector = EmitterEntity::Http(HttpEmitter::Request(HttpRequestEmitter {
            mode: HttpRequestPublishingMode::Ack {
                retry_policy: emitter_retry_policy("250ms", "30s", None),
            },
            client: named("api"),
            method: method.to_string(),
            path: path.to_string(),
            headers,
            responses: nervix_models::HttpResponseRules::every_status(
                nervix_models::HttpResponseOutcome::Retry,
            ),
        }));
        emitter
    };
    let codec = || EmitterBody::Codec {
        codec: named("event_codec"),
    };
    let check = |emitter: &CreateEmitter| {
        super::validate_http_request_head(&domain, &identifier, &origin, &client, emitter)
    };

    let declared = vec![
        header("content-type", literal("application/json")),
        header("authorization", secret("secret.api_token")),
    ];
    check(&emitter_with(
        "POST",
        "/v1/a/../events?tag=a",
        declared,
        codec(),
    ))
    .expect("a valid method, path and headers pass");
    check(&emitter_with(
        "GET",
        "/health",
        Vec::new(),
        EmitterBody::WithoutBody,
    ))
    .expect("GET without a body passes");

    let method = "HTTP publish method is invalid";
    for (emitter, reason, cause) in [
        (
            emitter_with("GET", "/events", Vec::new(), codec()),
            method,
            Some(HttpRequestFieldError::MethodRequiresNoBody),
        ),
        (
            emitter_with("TRACE", "/events", Vec::new(), codec()),
            method,
            Some(HttpRequestFieldError::Method),
        ),
        (
            emitter_with("POST", "//other.example/events", Vec::new(), codec()),
            "HTTP publish path is invalid",
            Some(HttpRequestFieldError::Target),
        ),
        (
            emitter_with("POST", "/events", Vec::new(), EmitterBody::Values),
            "HTTP publish method requires ENCODE USING or WITHOUT BODY",
            None,
        ),
        (
            emitter_with("POST", "/events", Vec::new(), EmitterBody::Client),
            "HTTP publish method cannot use native CLIENT output",
            None,
        ),
    ] {
        let error = check(&emitter).expect_err("the head is refused");
        assert!(
            matches!(
                error.current_context(),
                RegistryError::InvalidModel { reason: found, .. } if found == reason
            ),
            "{error:?}"
        );
        assert_eq!(
            error.downcast_ref::<HttpRequestFieldError>(),
            cause.as_ref()
        );
    }

    let repeated = vec![
        header("x-route", literal("a")),
        header("X-Route", literal("b")),
    ];
    let undeclared = vec![header("authorization", secret("secret.absent"))];
    for (headers, expected) in [
        (
            repeated,
            HttpRequestHeadersError::RepeatedName {
                name: "X-Route".to_string(),
            },
        ),
        (
            undeclared,
            HttpRequestHeadersError::UndeclaredSecret {
                name: "authorization".to_string(),
                key: "secret.absent".to_string(),
                client: named("api"),
            },
        ),
    ] {
        let error = check(&emitter_with("POST", "/events", headers, codec()))
            .expect_err("the headers are refused");
        assert_eq!(
            error.current_context(),
            &RegistryError::InvalidHttpEmitterHeaders {
                domain: domain.clone(),
                emitter: identifier.clone(),
            }
        );
        assert_eq!(
            error.downcast_ref::<HttpRequestHeadersError>(),
            Some(&expected)
        );
        assert!(!format!("{error:?}").contains("Bearer token"));
    }
}

/// The client every request below sends through: an origin, a timeout and no idle deadline.
fn client_without_an_idle_deadline() -> CreateClientHttp {
    let entry = |key: &str, value: &str| ClientConfigEntry {
        key: key.to_string(),
        value: value.to_string(),
    };
    CreateClientHttp {
        labels: Default::default(),
        max_requests: None,
        name: named("api"),
        mount: None,
        config: vec![
            entry("endpoint", "https://api.example.com"),
            entry("timeout_ms", "5000"),
        ]
        .into(),
    }
}

/// Arms that refuse a 200 answer whose body satisfies `matcher`, with the code `code` takes from
/// it, after an arm that reads no body.
fn arms_testing(
    matcher: &str,
    code: Option<&str>,
    reader: HttpResponseReader,
) -> HttpResponseRules {
    HttpResponseRules {
        body: Some(HttpJudgedBody {
            format: HttpResponseFormat::Json,
            max_size: match reader {
                HttpResponseReader::Emitter => Some("64KiB".parse().assured("a valid size")),
                HttpResponseReader::PollingIngestor => None,
            },
        }),
        arms: vec![
            HttpResponseArm {
                statuses: vec![HttpStatusPattern::Hundred(5)],
                condition: None,
                outcome: HttpResponseOutcome::Retry,
            },
            HttpResponseArm {
                statuses: vec![HttpStatusPattern::Status(200)],
                condition: Some(HttpBodyCondition {
                    matcher: matcher.to_string(),
                    code: code.map(str::to_string),
                }),
                outcome: HttpResponseOutcome::Refused,
            },
        ],
        any: HttpResponseOutcome::Ok,
    }
}

/// What the registry says of an emitter whose arms are `responses`.
fn check_emitter(responses: HttpResponseRules) -> Result<(), Report<RegistryError>> {
    let (domain, identifier) = (named("default"), named("published"));
    let client = client_without_an_idle_deadline();
    let origin = super::validate_http_emitter_client(&domain, &identifier, &client)
        .assured("the client names an origin and a timeout");
    let Model::Emitter(mut emitter) = emitter("published", "events", "event_codec", "api") else {
        panic!("the emitter fixture constructs an emitter model");
    };
    *emitter.connector = EmitterEntity::Http(HttpEmitter::Request(HttpRequestEmitter {
        mode: HttpRequestPublishingMode::Ack {
            retry_policy: emitter_retry_policy("250ms", "30s", None),
        },
        client: named("api"),
        method: "POST".to_string(),
        path: "/events".to_string(),
        headers: Vec::new(),
        responses,
    }));
    super::validate_http_request_head(&domain, &identifier, &origin, &client, &emitter)
}

/// What the registry says of an ingestor whose arms are `responses` and whose codec can read each
/// answer value by value.
fn check_poll(responses: HttpResponseRules) -> Result<(), Report<RegistryError>> {
    let polled = HttpRequestIngestor {
        client: named("api"),
        method: "GET".to_string(),
        headers: Vec::new(),
        max_body_size: None,
        responses,
        every: "1s".parse().assured("a valid period"),
        mode: HttpRequestIngestMode::NoAck,
        quiesce: nervix_models::IngestQuiesceMode::Suspend,
    };
    let codec = CreateCodec {
        labels: Default::default(),
        name: named("event_codec"),
        wire_format: nervix_models::CodecWireFormat::JaqNative {
            format: nervix_models::CodecJaqFormat::Json,
            transformations: nervix_models::CodecJaqTransformations {
                on_ingestion: Some(".".to_string()),
                on_emitting: None,
                on_emitting_batch: None,
            },
        },
        schema: named("events"),
        encoding_rules: Vec::new(),
    };
    super::ensure_http_poll_is_valid(
        &named("default"),
        &named("polled"),
        &polled,
        &client_without_an_idle_deadline(),
        &codec,
    )
}

/// The registry compiles every program an arm writes, for either request, and a refusal names the
/// clause and the arm above the compile error, which quotes nothing but the program.
#[test]
fn a_program_that_does_not_compile_is_refused_by_its_clause_and_arm() {
    let emitter = HttpResponseReader::Emitter;
    let ingestor = HttpResponseReader::PollingIngestor;
    check_emitter(arms_testing(".ok == false", Some(".error"), emitter))
        .assured("both programs compile");
    check_poll(arms_testing(".ok == false", Some(".error"), ingestor))
        .assured("both programs compile");
    for (matcher, code, clause) in [
        (".ok ==", Some(".error"), "WHERE JAQ"),
        (".ok", Some(".error | nope"), "CODE JAQ"),
    ] {
        for (checked, refused) in [
            (
                check_emitter(arms_testing(matcher, code, emitter)),
                format!(
                    "emitter 'published' in domain 'default' cannot run the {clause} program of \
                     its ON RESPONSE arm 2"
                ),
            ),
            (
                check_poll(arms_testing(matcher, code, ingestor)),
                format!(
                    "ingestor 'polled' in domain 'default' cannot run the {clause} program of its \
                     ON RESPONSE arm 2"
                ),
            ),
        ] {
            let error = checked.expect_err("the program does not compile");
            assert_eq!(error.current_context().to_string(), refused);
            assert!(
                error
                    .downcast_ref::<nervix_jaq::JaqProgramError>()
                    .is_some(),
                "{error:?}"
            );
        }
    }
}

/// Each request is held to the arms its own statement can write: an emitter bounds the body its
/// arms read, and a polled request's `MAX BODY SIZE` already does.
#[test]
fn arms_one_request_writes_are_refused_on_the_other() {
    let emitter = check_emitter(arms_testing(
        ".ok",
        None,
        HttpResponseReader::PollingIngestor,
    ))
    .expect_err("nothing bounds what the emitter reads");
    assert!(matches!(
        emitter.current_context(),
        RegistryError::InvalidHttpEmitterResponseArms { .. }
    ));
    assert_eq!(
        emitter.downcast_ref::<HttpResponseRulesError>(),
        Some(&HttpResponseRulesError::SizeRequired)
    );
    let poll = check_poll(arms_testing(".ok", None, HttpResponseReader::Emitter))
        .expect_err("the poll is bounded twice");
    assert!(matches!(
        poll.current_context(),
        RegistryError::InvalidHttpIngestorResponseArms { .. }
    ));
    assert_eq!(
        poll.downcast_ref::<HttpResponseRulesError>(),
        Some(&HttpResponseRulesError::SizeRefused)
    );
}

/// Arms that test the body have it read whole, so a codec that would read it value by value no
/// longer needs the client to bound its silences.
#[test]
fn a_poll_needs_an_idle_deadline_only_while_its_answers_are_read_value_by_value() {
    let by_status = HttpResponseRules::every_status(HttpResponseOutcome::Ok);
    let refused = check_poll(by_status).expect_err("a silent answer would never end");
    assert!(matches!(
        refused.current_context(),
        RegistryError::InvalidHttpRequestAnswers { .. }
    ));
    assert!(
        format!("{refused:#}").contains("does not set idle_timeout_ms"),
        "{refused:#}"
    );
    check_poll(arms_testing(
        ".ok == false",
        None,
        HttpResponseReader::PollingIngestor,
    ))
    .assured("the whole answer ends at timeout_ms");
}
