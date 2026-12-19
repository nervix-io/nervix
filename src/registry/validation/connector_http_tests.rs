//! Validation of the HTTP REQUEST emitter's fixed request head.
//!
//! Layer: test harness.
//!
//! - **Owns.** Assertions that an HTTP emitter's method, path and declared headers are held, before
//!   anything opens, to what its body, its client's origin and its client's secrets allow, with
//!   the typed cause beneath each refusal and no secret value in it.
//! - **Depends on.** The connector validation and the registry test fixtures.
//! - **Must not know.** How the HTTP connector opens or sends a request.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_models::{
    ClientConfigEntry, CreateClientHttp, EmitterBody, HttpEmitter, HttpRequestEmitter,
    HttpRequestFieldError, HttpRequestHeader, HttpRequestHeaderValue as Value,
    HttpRequestHeadersError, HttpRequestPublishingMode,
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
