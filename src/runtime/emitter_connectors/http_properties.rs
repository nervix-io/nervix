//! What an HTTP request emitter's connector opens with, against what its statement declares.
//!
//! Layer: test harness.
//!
//! - **Owns.** The property that the request head a connector opens with, read back, is the head
//!   its statement fixes: the method, the path normalized on its client's origin and the declared
//!   headers in written order, beside the arms that judge its answers, its client's settings and
//!   the cluster's header bounds.
//! - **Depends on.** Generated statements and client settings, the emitter decision and the plan's
//!   conversion at the composition root.
//! - **Must not know.** Connectors at work, HTTP endpoints, tasks, or how a client's mounts are
//!   resolved.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::convert::Infallible;

use nervix_arbitrary::{Arbitrary, Domain};
use nervix_connector::ResolvedClientConfig;
use nervix_models::{
    ClientConfigEntry, CreateClientHttp, EmitterBody, EmitterEntity, EmitterEntityKind,
    EmitterRetryPolicy, HttpEmitter, HttpEmitterEntity, HttpRequestHeader, HttpRequestHeaderValue,
    HttpRequestPublishingMode, Model, ParseAsType, RetryPolicy,
};

use super::{
    super::{super::*, composition::EncodedRequests},
    EmitterComposition as _, EmitterUnit,
};
use crate::runtime::test_fixtures::{emitter_context, test_schema};

/// The bytes one case reads its statement and its client from.
const CASE_BYTES: usize = 1024;

/// The origins a generated client's `endpoint` names: by name and by IPv4 and IPv6 address, with
/// and without a default port.
const ORIGINS: [&str; 4] = [
    "http://api.example.com",
    "https://api.example.com:8443",
    "http://127.0.0.1:8080",
    "https://[::1]:9443",
];

/// The characters a generated path segment, query or header name is written with, none of which a
/// target or a field name changes.
const PLAIN: [char; 38] = [
    'a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'i', 'j', 'k', 'l', 'm', 'n', 'o', 'p', 'q', 'r', 's',
    't', 'u', 'v', 'w', 'x', 'y', 'z', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9', '-', '_',
];

/// The characters a generated literal header value is written with, beside letters and digits.
const VALUE_PUNCTUATION: [char; 6] = ['/', ';', '=', '.', ',', ' '];

/// At most this many characters in one generated part.
const PART_CHARACTERS: u64 = 10;

/// At most this many declared headers.
const HEADERS: u64 = 4;

/// A plain part of one to [`PART_CHARACTERS`] characters.
fn part(arbitrary: &mut Arbitrary<'_>) -> String {
    let length = arbitrary.entropy().up_to(PART_CHARACTERS - 1) + 1;
    (0..length)
        .map(|_| {
            let last = u64::try_from(PLAIN.len() - 1).assured("a short table's length fits u64");
            let index = arbitrary.entropy().up_to(last);
            PLAIN[usize::try_from(index).assured("an index into a short table fits usize")]
        })
        .collect()
}

/// A literal value a header can carry: plain characters with punctuation and inner spaces, never
/// beginning or ending with a space.
fn value(arbitrary: &mut Arbitrary<'_>) -> String {
    let mut value = part(arbitrary);
    for _ in 0..arbitrary.entropy().up_to(2) {
        value.push(arbitrary.entropy().pick(VALUE_PUNCTUATION));
        value.push_str(&part(arbitrary));
    }
    value
}

/// One generated request head, as a statement declares it and as its connector must open it.
struct Head {
    origin: &'static str,
    method: &'static str,
    body: EmitterBody,
    /// The `PATH` the statement writes, which may climb out of a segment it named before.
    path: String,
    /// The normalized path and query every request names.
    target: String,
    headers: Vec<HttpRequestHeader>,
    /// The client's settings, its secrets among them, in the order the client declares them.
    config: Vec<ClientConfigEntry>,
}

impl Head {
    fn draw(arbitrary: &mut Arbitrary<'_>) -> Self {
        let origin = arbitrary.entropy().pick(ORIGINS);
        let method = arbitrary.entropy().pick([
            "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "purge", "GET", "HEAD",
        ]);
        let encoded = !method.eq_ignore_ascii_case("GET")
            && !method.eq_ignore_ascii_case("HEAD")
            && arbitrary.entropy().flag();
        let body = if encoded {
            EmitterBody::Codec {
                codec: nervix_models::CodecName::parse("body_codec")
                    .assured("the fixture codec name is valid"),
            }
        } else {
            EmitterBody::WithoutBody
        };
        let mut target = String::new();
        for _ in 0..arbitrary.entropy().up_to(3) {
            target.push('/');
            target.push_str(&part(arbitrary));
        }
        if target.is_empty() {
            target.push('/');
        }
        if arbitrary.entropy().flag() {
            target.push_str("?q=");
            target.push_str(&part(arbitrary));
        }
        // A dot segment the origin normalizes away: `/detour/..` names the root again.
        let path = if arbitrary.entropy().flag() {
            format!("/{}/..{target}", part(arbitrary))
        } else {
            target.clone()
        };
        let mut config = vec![
            ClientConfigEntry {
                key: "endpoint".to_owned(),
                value: origin.to_owned(),
            },
            ClientConfigEntry {
                key: "timeout_ms".to_owned(),
                value: "5000".to_owned(),
            },
        ];
        let mut headers = Vec::new();
        for index in 0..arbitrary.entropy().up_to(HEADERS) {
            let name = format!("x-{index}-{}", part(arbitrary));
            let value = if arbitrary.entropy().flag() {
                let key = format!("secret.header_{index}");
                config.push(ClientConfigEntry {
                    key: key.clone(),
                    value: value(arbitrary),
                });
                HttpRequestHeaderValue::ClientSecret(key)
            } else {
                HttpRequestHeaderValue::Literal(value(arbitrary))
            };
            headers.push(HttpRequestHeader { name, value });
        }
        Self {
            origin,
            method,
            body,
            path,
            target,
            headers,
            config,
        }
    }
}

#[test]
fn bolero_the_head_an_http_connector_opens_with_reads_back_as_its_declaration() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(CASE_BYTES)
        .for_each(|input| {
            let mut arbitrary = Arbitrary::new(input, Domain::Vocabulary);
            let head = Head::draw(&mut arbitrary);
            let mut emitter =
                arbitrary.create_emitter_to(EmitterEntityKind::Http(HttpEmitterEntity::Request));
            emitter.body = head.body.clone();
            let EmitterEntity::Http(HttpEmitter::Request(declared)) = emitter.connector.as_mut()
            else {
                panic!("the generator was asked for an HTTP request emitter");
            };
            declared.method = head.method.to_owned();
            declared.path = head.path.clone();
            declared.headers = head.headers.clone();
            let responses = declared.responses.clone();
            // A retry policy is not part of what the property compares, and a generated one may be
            // one a statement is refused for.
            declared.mode = HttpRequestPublishingMode::Ack {
                retry_policy: EmitterRetryPolicy {
                    pacing: RetryPolicy {
                        backoff: "1ms".to_owned(),
                        max_backoff: "1s".to_owned(),
                    },
                    give_up_after: None,
                    lost_in_flight: None,
                },
            };
            let client = Model::ClientHttp(CreateClientHttp {
                labels: Default::default(),
                max_requests: None,
                name: declared.client.clone(),
                mount: None,
                config: head.config.clone().into(),
            });

            let plan = EmitterStartPlan::decide(
                &emitter,
                EmitterClientModels {
                    client: Some(&client),
                    catalog_client: None,
                },
            )
            .assured("a valid request head over its own client is planned")
            .resolve_clients(|client| {
                Ok::<_, Infallible>(ResolvedClientConfig {
                    entries: client.config.entries.clone(),
                    mounts: None,
                })
            })
            .assured("the resolution above cannot fail");
            let EmitterConnectorPlan::Http(HttpEmitterPlan::Request(request)) = &plan.connector
            else {
                panic!("an HTTP request emitter is planned as one");
            };
            let context = emitter_context();
            let schema = test_schema(&[("value", ParseAsType::I64)]);
            let unit = EmitterUnit {
                plan: &plan,
                context: &context,
                input_schema: &schema,
                output_schema: &schema,
                codec: None,
            };
            let opened = request
                .connector_plan(&unit, &EncodedRequests)
                .assured("a planned head converts to its connector's plan");

            assert_eq!(opened.config, head.config);
            assert_eq!(opened.head.method.as_str(), head.method);
            assert_eq!(opened.head.target.as_str(), head.target);
            assert_eq!(
                opened.head.target.url().as_str(),
                format!("{}{}", head.origin, head.target)
            );
            assert_eq!(opened.head.headers, head.headers);
            assert_eq!(opened.responses, responses);
            assert_eq!(
                opened.header_limits,
                context.runtime.cluster_parameters().http_header_limits()
            );
        });
}
