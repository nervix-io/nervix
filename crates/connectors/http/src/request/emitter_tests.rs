//! The outbound HTTP emitter's transport against loopback endpoints and proxies.
//!
//! Layer: test harness.
//! - **Owns.** Loopback endpoints and proxies that answer with exact bytes, an HTTP/2 endpoint
//!   served by hyper, resolvers with chosen answers, and the assertions that hold the emitter's
//!   requests, routes, redirects, budgets, judgement of response bodies and descriptions to its
//!   contract, and that it opens only on a node that provides its resolver.
//! - **Depends on.** The emitter, the scripted host handle it is opened with, hyper's server,
//!   rustls and rcgen, and the node resolver.
//! - **Must not know.** The server's emitter host, relays, branches or acknowledgements.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]

use std::{collections::BTreeSet, net::SocketAddr};

use base64::Engine as _;
use error_stack::{AttachmentKind, FrameKind};
use meticulous::ResultExt as _;
use nervix_connector::{BackoffHint, BackoffHintSource};
use nervix_models::{
    EmitterEntityCapabilities, HttpBodyMode, HttpOrigin, HttpRequestHeaderValue,
    MessageErrorOperation, RejectedErrorClass, Timestamp,
};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

use super::{response::ResponseHeadError, *};

/// The head of a `method` request to `/v1/a/../events?q=a+b` on `https://api.example.com:8443`
/// declaring `fields` as literal headers, as the emitter opens it.
fn head_declaring(method: &str, body: HttpBodyMode, fields: &[(&str, &str)]) -> SentHead {
    let origin = HttpOrigin::parse("https://api.example.com:8443")
        .assured("the test origin has a valid HTTPS scheme, host and port");
    let mut headers = Vec::with_capacity(fields.len());
    for (name, value) in fields {
        headers.push(HttpRequestHeader {
            name: (*name).to_string(),
            value: HttpRequestHeaderValue::Literal((*value).to_string()),
        });
    }
    SentHead::open(
        HttpRequestHead {
            method: HttpMethod::parse(method, body)
                .assured("the test method is a valid HTTP token"),
            target: origin
                .target("/v1/a/../events?q=a+b")
                .assured("the test target is origin-relative"),
            headers,
        },
        ClientConfigReader::for_connector::<http_decl::HttpDeclarations>(&[]),
        HttpHeaderLimits::default(),
    )
    .assured("the test head declares valid fields")
}

/// The head of a `method` request declaring `X-Tenant: north`.
fn head(method: &str, body: HttpBodyMode) -> SentHead {
    head_declaring(method, body, &[("X-Tenant", "north")])
}

/// Every field of `request`, by name and value, in order.
fn fields(request: &Request<Full<Bytes>>) -> Vec<(String, String)> {
    let mut fields = Vec::new();
    for (name, value) in request.headers() {
        let value = value
            .to_str()
            .assured("the test fields are visible ASCII")
            .to_string();
        fields.push((name.as_str().to_string(), value));
    }
    fields
}

fn field(name: &str, value: &str) -> (String, String) {
    (name.to_string(), value.to_string())
}

#[test]
fn an_http1_request_names_its_target_in_origin_form_with_the_transport_fields() {
    let head = head("PATCH", HttpBodyMode::Codec);
    let sent = HttpRequestEmitter::http_request(
        &head,
        Some(br#"{"id":1}"#),
        head.target.url(),
        HttpVersion::Http1,
        RequestForm::Direct,
    )
    .assured("a valid head converts");
    assert_eq!(sent.method().as_str(), "PATCH");
    assert_eq!(sent.uri().to_string(), "/v1/events?q=a+b");
    assert_eq!(
        fields(&sent),
        vec![
            field("host", "api.example.com:8443"),
            field("connection", "close"),
            field("accept", "*/*"),
            field("x-tenant", "north"),
        ]
    );
}

#[test]
fn an_http2_request_names_its_absolute_target_and_leaves_connection_fields_to_the_protocol() {
    let head = head("purge", HttpBodyMode::WithoutBody);
    let sent = HttpRequestEmitter::http_request(
        &head,
        None,
        head.target.url(),
        HttpVersion::Http2,
        RequestForm::Direct,
    )
    .assured("a valid head converts");
    assert_eq!(sent.method().as_str(), "purge");
    assert_eq!(
        sent.uri().to_string(),
        "https://api.example.com:8443/v1/events?q=a+b"
    );
    assert_eq!(
        fields(&sent),
        vec![field("accept", "*/*"), field("x-tenant", "north")]
    );
}

#[test]
fn a_forwarded_request_names_its_absolute_target_and_carries_the_proxy_credentials() {
    let head = head("POST", HttpBodyMode::Codec);
    let sent = HttpRequestEmitter::http_request(
        &head,
        Some(b"{}"),
        head.target.url(),
        HttpVersion::Http1,
        RequestForm::Forwarded {
            authorization: Some("Basic c2NlbmFyaW86c2VjcmV0"),
        },
    )
    .assured("a valid head converts");
    assert_eq!(
        sent.uri().to_string(),
        "https://api.example.com:8443/v1/events?q=a+b"
    );
    assert_eq!(
        fields(&sent),
        vec![
            field("host", "api.example.com:8443"),
            field("connection", "close"),
            field("proxy-authorization", "Basic c2NlbmFyaW86c2VjcmV0"),
            field("accept", "*/*"),
            field("x-tenant", "north"),
        ]
    );
    let credentials = sent
        .headers()
        .get(PROXY_AUTHORIZATION)
        .assured("the forwarded request carries the proxy's credentials");
    assert!(credentials.is_sensitive());
}

#[test]
fn a_bodyless_request_declares_an_empty_length_only_when_its_method_defines_content() {
    for method in ["POST", "PUT", "PATCH", "post", "Patch"] {
        let head = head(method, HttpBodyMode::WithoutBody);
        let sent = HttpRequestEmitter::http_request(
            &head,
            None,
            head.target.url(),
            HttpVersion::Http1,
            RequestForm::Direct,
        )
        .assured("a valid head converts");
        assert_eq!(
            sent.headers()
                .get(CONTENT_LENGTH)
                .map(HeaderValue::as_bytes),
            Some(&b"0"[..]),
            "{method} defines its request content, so its absence is declared"
        );
    }
    for method in ["DELETE", "OPTIONS", "GET", "purge"] {
        let head = head(method, HttpBodyMode::WithoutBody);
        let sent = HttpRequestEmitter::http_request(
            &head,
            None,
            head.target.url(),
            HttpVersion::Http1,
            RequestForm::Direct,
        )
        .assured("a valid head converts");
        assert!(
            sent.headers().get(CONTENT_LENGTH).is_none(),
            "{method} defines no request content, so no length is declared"
        );
    }
}

#[test]
fn a_declared_accept_replaces_the_default() {
    let head = head_declaring(
        "GET",
        HttpBodyMode::WithoutBody,
        &[("X-Tenant", "north"), ("Accept", "application/json")],
    );
    let sent = HttpRequestEmitter::http_request(
        &head,
        None,
        head.target.url(),
        HttpVersion::Http1,
        RequestForm::Direct,
    )
    .assured("a valid head converts");
    let accepts: Vec<&[u8]> = sent
        .headers()
        .get_all(ACCEPT)
        .iter()
        .map(HeaderValue::as_bytes)
        .collect();
    assert_eq!(accepts, vec![&b"application/json"[..]]);
}

#[test]
fn a_tunnel_request_names_the_target_authority_with_its_port_and_the_proxy_credentials() {
    for (target, authority) in [
        ("https://api.example.com", "api.example.com:443"),
        ("https://[::1]:9443", "[::1]:9443"),
    ] {
        let url = Url::parse(target).assured("the test targets are valid URLs");
        let request = HttpRequestEmitter::tunnel_request(&url, Some("Basic c2NlbmFyaW86c2VjcmV0"))
            .assured("a target with a host and port has a tunnel");
        assert_eq!(request.method(), Method::CONNECT);
        assert_eq!(request.uri().to_string(), authority);
        assert_eq!(
            fields(&request),
            vec![
                field("host", authority),
                field("proxy-authorization", "Basic c2NlbmFyaW86c2VjcmV0"),
            ]
        );
    }
}

/// The final head of a response with `status` and `fields`, as it arrives at a fixed instant: the
/// heads these tests read state their `Retry-After` in seconds, which no arrival changes.
fn final_response(status: u16, fields: &[(&'static str, &'static str)]) -> FinalResponse {
    let mut response = Response::new(());
    *response.status_mut() = http::StatusCode::from_u16(status).assured("the test status is valid");
    for (name, value) in fields {
        response
            .headers_mut()
            .append(*name, HeaderValue::from_static(value));
    }
    let received_at = nervix_models::Timestamp::from_unix_nanos(1_800_000_000_000_000_000);
    FinalResponse::read(&response, received_at).assured("the test status is in range")
}

#[test]
fn a_retryable_status_carries_only_the_delay_its_retry_after_asks_for() {
    let limited = final_response(429, &[("retry-after", "30")]);
    let error = HttpRequestEmitter::retryable(
        AnswerCode {
            status: 429,
            service: None,
        },
        &limited,
    );
    assert_eq!(
        error.downcast_ref::<BackoffHint>(),
        BackoffHint::new(Duration::from_secs(30), BackoffHintSource::RetryAfter).as_ref()
    );
    assert_eq!(
        *error.current_context(),
        EmitterWriteError::Publish {
            connector: HTTP.keyword()
        }
    );

    assert_eq!(
        error.downcast_ref::<ExternalErrorCode>(),
        ExternalErrorCode::new("429").as_ref(),
        "a retried status is the code a request the emitter gives up on reports"
    );

    let unstated = final_response(401, &[]);
    let error = HttpRequestEmitter::retryable(
        AnswerCode {
            status: 401,
            service: None,
        },
        &unstated,
    );
    assert!(error.downcast_ref::<BackoffHint>().is_none());
    assert_eq!(
        error.downcast_ref::<ExternalErrorCode>(),
        ExternalErrorCode::new("401").as_ref()
    );

    let unanswered = HttpRequestEmitter::publish_error(Report::new(HttpAttemptError::Timeout));
    assert_eq!(unanswered.downcast_ref::<ExternalErrorCode>(), None);
}

#[test]
fn tls_server_name_uses_the_origin_host() {
    let origin = HttpOrigin::parse("https://127.0.0.1:8443")
        .assured("the test origin has a valid IP address");
    let target = origin
        .target("/")
        .assured("the root path is a valid target");
    let name = HttpRequestEmitter::server_name(target.url())
        .assured("a parsed HTTP target has a TLS server name");
    assert_eq!(name, ServerName::from(std::net::Ipv4Addr::LOCALHOST));
}

/// A URL's host can be longer in one label than DNS allows, which no certificate can name. The
/// attempt then keeps rustls's refusal beneath its own error, and neither names the host.
#[test]
fn a_host_no_certificate_can_name_keeps_the_refusal_of_its_tls_name() {
    let label = "a".repeat(64);
    let url = Url::parse(&format!("https://{label}.example/events"))
        .assured("a URL bounds no label of its host");

    let error =
        HttpRequestEmitter::server_name(&url).expect_err("a label of 64 characters is no DNS name");

    assert!(matches!(
        error.current_context(),
        HttpAttemptError::Destination
    ));
    assert!(
        error
            .downcast_ref::<rustls_pki_types::InvalidDnsNameError>()
            .is_some(),
        "the refusal of the TLS name stays beneath: {error:?}"
    );
    assert!(!format!("{error:?}").contains(&label), "{error:?}");
}

/// The description a failed attempt carries, which the emitter reports as its transient error.
fn description(error: &Report<EmitterWriteError>) -> Option<String> {
    for frame in error.frames() {
        if let FrameKind::Attachment(AttachmentKind::Printable(attachment)) = frame.kind() {
            return Some(attachment.to_string());
        }
    }
    None
}

#[test]
fn a_failed_attempt_describes_its_status_or_every_cause_beneath_it() {
    let status = HttpRequestEmitter::publish_error(Report::new(HttpAttemptError::Retryable {
        code: AnswerCode {
            status: 503,
            service: None,
        },
    }));
    assert_eq!(
        *status.current_context(),
        EmitterWriteError::Publish {
            connector: HTTP.keyword()
        }
    );
    assert_eq!(
        description(&status).as_deref(),
        Some("HTTP endpoint answered with retryable status 503")
    );

    // The service wrote this code, so a line break in it cannot break the status line.
    let coded = HttpRequestEmitter::publish_error(Report::new(HttpAttemptError::Misconfigured {
        code: AnswerCode {
            status: 200,
            service: ExternalErrorCode::new("invalid\nauth"),
        },
    }));
    assert_eq!(
        description(&coded).as_deref(),
        Some("HTTP endpoint answered with misconfigured status 200 and code 'invalid\\nauth'")
    );
    assert_eq!(
        coded.downcast_ref::<ExternalErrorCode>(),
        ExternalErrorCode::new("invalid\nauth").as_ref()
    );

    let handshake = HttpRequestEmitter::publish_error(
        Report::new(std::io::Error::other(
            "invalid peer certificate: UnknownIssuer",
        ))
        .change_context(HttpAttemptError::Tls),
    );
    assert_eq!(
        description(&handshake).as_deref(),
        Some("HTTP TLS handshake failed: invalid peer certificate: UnknownIssuer")
    );

    let status = HttpRequestEmitter::publish_error(
        Report::new(ResponseHeadError::StatusOutOfRange { status: 600 })
            .change_context(HttpAttemptError::Response),
    );
    assert_eq!(
        description(&status).as_deref(),
        Some(
            "HTTP response header exchange failed: HTTP response status 600 is outside the range \
             HTTP defines"
        )
    );
}

/// Arms a statement could write for a service that reads its statuses as HTTP describes them:
/// success delivers, a refused login is a wrong setup, a busy or failing server is retried, a
/// request too large is refused as such, and every other status refuses the record.
fn status_rules() -> HttpResponseRules {
    use nervix_models::{
        HttpResponseArm,
        HttpStatusPattern::{Hundred, Status},
    };
    let arm = |statuses: Vec<nervix_models::HttpStatusPattern>, outcome| HttpResponseArm {
        statuses,
        condition: None,
        outcome,
    };
    HttpResponseRules {
        body: None,
        arms: vec![
            arm(vec![Hundred(2)], HttpResponseOutcome::Ok),
            arm(vec![Status(403)], HttpResponseOutcome::Misconfigured),
            arm(
                vec![
                    Status(401),
                    Status(407),
                    Status(408),
                    Status(425),
                    Status(429),
                    Hundred(5),
                ],
                HttpResponseOutcome::Retry,
            ),
            arm(
                vec![Status(413)],
                HttpResponseOutcome::RefusedAsDestinationLimit,
            ),
        ],
        any: HttpResponseOutcome::Refused,
    }
}

/// The handle of a node that provides `dns` as its resolver and a bounded executor, with the
/// default outward TLS policy.
fn host_resolving_through(dns: DnsResolver) -> EmitterHost {
    nervix_connector_fake::FakeEmitterHost::default()
        .with_dns(dns)
        .with_executor(Executor::default())
        .host()
}

/// An emitter sending `head` whose client follows `redirects` and sends through `proxy`, trusting
/// `ca` beside the platform's roots, resolving through the host's own resolver; the tests below
/// dial only literal loopback addresses.
async fn emitter_with(
    head: HttpRequestHead,
    redirects: Redirects,
    proxy: Option<&str>,
    ca: Option<&std::path::Path>,
) -> HttpRequestEmitter {
    let dns = DnsResolver::load(
        nervix_dns::DnsConfiguration::system(),
        nervix_dns::DnsSettings::default(),
    )
    .await
    .assured("the host resolver configuration loads in tests");
    let mut declared = vec![ClientConfigEntry {
        key: "timeout_ms".to_string(),
        value: "10000".to_string(),
    }];
    if let Some(proxy) = proxy {
        declared.push(ClientConfigEntry {
            key: "proxy".to_string(),
            value: proxy.to_string(),
        });
    }
    if let Some(ca) = ca {
        declared.push(ClientConfigEntry {
            key: "tls_ca_file".to_string(),
            value: ca.display().to_string(),
        });
    }
    if let Redirects::Followed { .. } = redirects {
        declared.push(ClientConfigEntry {
            key: "follow_redirects".to_string(),
            value: "true".to_string(),
        });
    }
    HttpRequestEmitter::prepare(
        HttpRequestEmitterConfig {
            config: declared,
            head,
            responses: status_rules(),
            header_limits: HttpHeaderLimits::default(),
        },
        host_resolving_through(dns),
    )
    .assured("the tests declare only valid clients")
}

/// A node without its resolver cannot open the emitter, and says so before anything the emitter's
/// configuration says: this client lacks the `timeout_ms` every HTTP client declares.
#[nervix_primitives::test]
async fn an_emitter_on_a_node_without_its_resolver_fails_to_open_and_names_the_resolver() {
    let opened = <HttpRequestEmitter as nervix_connector::EmitterConnector>::open(
        HttpRequestEmitterConfig {
            config: Vec::new(),
            head: post_to("https://api.example.com", "/events"),
            responses: status_rules(),
            header_limits: HttpHeaderLimits::default(),
        },
        nervix_connector_fake::FakeEmitterHost::default().host(),
    )
    .await;
    let error = match opened {
        Ok(_) => panic!("an emitter that dials by name needs its node's resolver"),
        Err(error) => error,
    };

    // The failure is the node's, not the configuration's, so the host opens the emitter again.
    assert_eq!(
        *error.current_context(),
        EmitterOpenError::Initialize {
            connector: HTTP.keyword()
        }
    );
    assert_eq!(
        error.downcast_ref::<nervix_connector::HostServiceError>(),
        Some(&nervix_connector::HostServiceError::DnsNotInstalled)
    );
}

/// The head of a `POST` with a body to `target` on `origin`, declaring no header.
fn post_to(origin: &str, target: &str) -> HttpRequestHead {
    let origin = HttpOrigin::parse(origin).assured("the test origin is an HTTP origin");
    HttpRequestHead {
        method: HttpMethod::parse("POST", HttpBodyMode::Codec)
            .assured("POST is a valid HTTP token"),
        target: origin
            .target(target)
            .assured("the test target is origin-relative"),
        headers: Vec::new(),
    }
}

/// A request carrying `body`.
fn carrying(body: &[u8]) -> EmitterHttpRequest {
    EmitterHttpRequest {
        id: EmitterRecordId::new(4),
        body: Some(body.to_vec()),
        occurred_at: Timestamp::from_unix_nanos(1),
    }
}

/// Answers the first connections `listener` accepts, one for each of `answers`, in order, and
/// returns what each carried: its request head and the body its `content-length` declares.
async fn serve_connections(
    listener: nervix_primitives::net::TcpListener,
    answers: Vec<&'static [u8]>,
) -> Vec<String> {
    let mut carried = Vec::new();
    for answer in answers {
        nervix_primitives::task::consume_budget().await;
        let (mut stream, _) = listener
            .accept()
            .await
            .assured("the emitter connects for every answer");
        let mut head = Vec::new();
        let mut byte = [0_u8; 1];
        while !head.ends_with(b"\r\n\r\n") {
            nervix_primitives::task::consume_budget().await;
            stream
                .read_exact(&mut byte)
                .await
                .assured("the emitter writes its whole request head");
            head.push(byte[0]);
        }
        let head = String::from_utf8(head).assured("the test request heads are UTF-8");
        let mut length = 0_usize;
        for line in head.lines() {
            if let Some(value) = line.strip_prefix("content-length: ") {
                length = value
                    .parse()
                    .assured("the emitter declares a decimal length");
            }
        }
        let mut body = vec![0_u8; length];
        stream
            .read_exact(&mut body)
            .await
            .assured("the emitter writes the body it declares");
        stream
            .write_all(answer)
            .await
            .assured("the emitter reads the final head it waits for");
        let body = String::from_utf8(body).assured("the test bodies are UTF-8");
        carried.push(format!("{head}{body}"));
    }
    carried
}

async fn loopback_listener() -> (nervix_primitives::net::TcpListener, SocketAddr) {
    let listener = nervix_primitives::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .await
        .assured("the test host has a free loopback port");
    let address = listener
        .local_addr()
        .assured("a bound listener has a local address");
    (listener, address)
}

#[nervix_primitives::test]
async fn hyper_sends_the_prepared_request_byte_for_byte_and_the_head_delivers_it() {
    let (listener, address) = loopback_listener().await;
    let served = nervix_primitives::task::spawn(serve_connections(
        listener,
        vec![b"HTTP/1.1 202 Accepted\r\nContent-Length: 1048576\r\n\r\npartial"],
    ));
    let mut connector = emitter_with(
        post_to(&format!("http://{address}"), "/events?tenant=north"),
        Redirects::Refused,
        None,
        None,
    )
    .await;

    let outcome = connector
        .publish(vec![carrying(b"{\"id\":1}")])
        .await
        .into_parts();

    assert_eq!(outcome.delivered, vec![EmitterRecordId::new(4)]);
    let carried = served.await.assured("the endpoint served the request");
    assert_eq!(
        carried,
        vec![format!(
            "POST /events?tenant=north HTTP/1.1\r\nhost: {address}\r\nconnection: \
             close\r\naccept: */*\r\ncontent-length: 8\r\n\r\n{{\"id\":1}}"
        )]
    );
}

#[nervix_primitives::test]
async fn a_followed_redirect_repeats_the_prepared_request_at_its_location() {
    let (listener, address) = loopback_listener().await;
    let served = nervix_primitives::task::spawn(serve_connections(
        listener,
        vec![
            b"HTTP/1.1 307 Temporary Redirect\r\nLocation: /moved?attempt=2#part\r\nContent-Length: \
              0\r\n\r\n",
            b"HTTP/1.1 204 No Content\r\n\r\n",
        ],
    ));
    let mut connector = emitter_with(
        post_to(&format!("http://{address}"), "/events"),
        Redirects::Followed { limit: 10 },
        None,
        None,
    )
    .await;

    let outcome = connector
        .publish(vec![carrying(b"{\"id\":1}")])
        .await
        .into_parts();

    assert_eq!(outcome.delivered, vec![EmitterRecordId::new(4)]);
    let carried = served.await.assured("the endpoint served both requests");
    let expected = |target: &str| {
        format!(
            "POST {target} HTTP/1.1\r\nhost: {address}\r\nconnection: close\r\naccept: \
             */*\r\ncontent-length: 8\r\n\r\n{{\"id\":1}}"
        )
    };
    assert_eq!(
        carried,
        vec![expected("/events"), expected("/moved?attempt=2")]
    );
}

#[nervix_primitives::test]
async fn a_declared_proxy_forwards_a_plain_request_in_absolute_form_with_its_credentials() {
    let (listener, proxy) = loopback_listener().await;
    let served = nervix_primitives::task::spawn(serve_connections(
        listener,
        vec![b"HTTP/1.1 204 No Content\r\n\r\n"],
    ));
    let mut connector = emitter_with(
        post_to("http://origin.invalid:8080", "/events"),
        Redirects::Refused,
        Some(&format!("http://scenario:p%40ss@{proxy}")),
        None,
    )
    .await;

    // Only the proxy could resolve this host, so its answer proves the request went through it.
    let outcome = connector.publish(vec![carrying(b"{}")]).await.into_parts();

    assert_eq!(outcome.delivered, vec![EmitterRecordId::new(4)]);
    let carried = served.await.assured("the proxy served the request");
    let credentials = format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode("scenario:p@ss")
    );
    assert_eq!(
        carried,
        vec![format!(
            "POST http://origin.invalid:8080/events HTTP/1.1\r\nhost: \
             origin.invalid:8080\r\nconnection: close\r\nproxy-authorization: \
             {credentials}\r\naccept: */*\r\ncontent-length: 2\r\n\r\n{{}}"
        )]
    );
}

#[nervix_primitives::test]
async fn a_tunnel_the_proxy_refuses_keeps_the_request_pending_without_its_credentials() {
    let (listener, proxy) = loopback_listener().await;
    let served = nervix_primitives::task::spawn(serve_connections(
        listener,
        vec![b"HTTP/1.1 407 Proxy Authentication Required\r\nContent-Length: 0\r\n\r\n"],
    ));
    let mut connector = emitter_with(
        post_to("https://origin.invalid:8443", "/events/secret-7"),
        Redirects::Refused,
        Some(&format!("http://scenario:hidden-secret@{proxy}")),
        None,
    )
    .await;

    let outcome = connector.publish(vec![carrying(b"{}")]).await.into_parts();

    assert!(outcome.delivered.is_empty() && outcome.rejected.is_empty());
    let failure = outcome
        .infrastructure_error
        .assured("a refused tunnel leaves its request unresolved");
    assert_eq!(
        description(&failure).as_deref(),
        Some("HTTP proxy refused the tunnel with status 407")
    );
    let carried = served
        .await
        .assured("the proxy answered the tunnel request");
    let credentials = format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode("scenario:hidden-secret")
    );
    assert_eq!(
        carried,
        vec![format!(
            "CONNECT origin.invalid:8443 HTTP/1.1\r\nhost: \
             origin.invalid:8443\r\nproxy-authorization: {credentials}\r\n\r\n"
        )]
    );
}

#[nervix_primitives::test]
async fn a_proxy_that_cannot_be_reached_is_described_beneath_its_own_failure() {
    let (unused, proxy) = loopback_listener().await;
    drop(unused);
    let mut connector = emitter_with(
        post_to("http://origin.invalid:8080", "/events/secret-7"),
        Redirects::Refused,
        Some(&format!("http://scenario:hidden-secret@{proxy}")),
        None,
    )
    .await;

    let outcome = connector.publish(vec![carrying(b"{}")]).await.into_parts();

    let failure = outcome
        .infrastructure_error
        .assured("an unreachable proxy leaves its request unresolved");
    let described = description(&failure).assured("a failed attempt is always described");
    assert!(
        described.starts_with("HTTP proxy could not be reached: HTTP connection failed: ")
            && !described.contains("secret"),
        "the proxy's own failure follows, and neither its credentials nor the target: {described}"
    );
}

#[nervix_primitives::test]
async fn a_response_head_hyper_refuses_fails_the_attempt_with_hyper_s_cause() {
    let (listener, address) = loopback_listener().await;
    let served = nervix_primitives::task::spawn(serve_connections(
        listener,
        vec![b"HTTP/1.1 200 OK\r\nContent-Length: nonsense\r\n\r\n"],
    ));
    let mut connector = emitter_with(
        post_to(&format!("http://{address}"), "/events"),
        Redirects::Refused,
        None,
        None,
    )
    .await;

    let outcome = connector.publish(vec![carrying(b"{}")]).await.into_parts();

    assert!(outcome.delivered.is_empty() && outcome.rejected.is_empty());
    let failure = outcome
        .infrastructure_error
        .assured("a refused head leaves its request unresolved");
    assert_eq!(
        description(&failure).as_deref(),
        Some("HTTP response header exchange failed: invalid content-length parsed")
    );
    served.await.assured("the endpoint answered the request");
}

/// A certificate authority and a server certificate it issued for `127.0.0.1`, written beside each
/// other: the authority's certificate for the client to trust, and the server's chain and key.
struct TestTls {
    _files: tempfile::TempDir,
    ca: std::path::PathBuf,
    server: StdArc<rustls::ServerConfig>,
}

impl TestTls {
    fn issue() -> Self {
        let authority_key = rcgen::KeyPair::generate().assured("rcgen generates keys");
        let mut authority = rcgen::CertificateParams::new(Vec::<String>::new())
            .assured("an authority needs no name");
        authority.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let authority = authority
            .self_signed(&authority_key)
            .assured("an authority signs itself");
        let server_key = rcgen::KeyPair::generate().assured("rcgen generates keys");
        let server = rcgen::CertificateParams::new(vec!["127.0.0.1".to_string()])
            .assured("a loopback address is a valid subject name")
            .signed_by(&server_key, &authority, &authority_key)
            .assured("the authority issues the server certificate");
        let files = tempfile::tempdir().assured("the test host has a temporary directory");
        let ca = files.path().join("ca.pem");
        std::fs::write(&ca, authority.pem()).assured("the temporary directory is writable");
        let chain = vec![server.der().clone()];
        let key = rustls_pki_types::PrivateKeyDer::Pkcs8(
            rustls_pki_types::PrivatePkcs8KeyDer::from(server_key.serialize_der()),
        );
        nervix_crypto::tls::install_default_provider();
        let mut config = rustls::ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(chain, key)
            .assured("the issued chain matches its key");
        config.alpn_protocols = vec![HTTP2_PROTOCOL.to_vec(), HTTP1_PROTOCOL.to_vec()];
        Self {
            _files: files,
            ca,
            server: StdArc::new(config),
        }
    }
}

/// Serves one HTTPS connection with hyper's HTTP/2 server, answering `204`, and returns the version
/// and target of the one request it answered.
async fn serve_http2(
    listener: nervix_primitives::net::TcpListener,
    tls: StdArc<rustls::ServerConfig>,
) -> (http::Version, String) {
    serve_http2_with(listener, tls, http::StatusCode::NO_CONTENT, b"").await
}

/// As [`serve_http2`], answering `status` with `body`.
async fn serve_http2_with(
    listener: nervix_primitives::net::TcpListener,
    tls: StdArc<rustls::ServerConfig>,
    status: http::StatusCode,
    body: &'static [u8],
) -> (http::Version, String) {
    let (stream, _) = listener
        .accept()
        .await
        .assured("the emitter connects to the endpoint");
    let stream = tokio_rustls::TlsAcceptor::from(tls)
        .accept(stream)
        .await
        .assured("the emitter completes TLS");
    let (seen_sender, seen) = nervix_primitives::sync::oneshot::channel();
    let seen_sender = nervix_primitives::sync::blocking::Mutex::new(Some(seen_sender));
    let service = hyper::service::service_fn(move |request: Request<hyper::body::Incoming>| {
        let sent = seen_sender.lock().take();
        if let Some(sent) = sent {
            sent.send((request.version(), request.uri().to_string()))
                .discarded("the test reads what the server saw after the request completes");
        }
        async move {
            let mut answer = Response::new(Full::new(Bytes::from_static(body)));
            *answer.status_mut() = status;
            Ok::<_, std::convert::Infallible>(answer)
        }
    });
    let serving = hyper::server::conn::http2::Builder::new(ConnectionTasks::default())
        .serve_connection(TokioIo::new(stream), service);
    serving
        .await
        .discarded("the emitter drops its connection once it has the answer it waits for");
    seen.await.assured("the server saw the request")
}

#[nervix_primitives::test]
async fn an_endpoint_whose_tls_offers_http2_receives_the_request_over_http2() {
    let tls = TestTls::issue();
    let (listener, address) = loopback_listener().await;
    let served = nervix_primitives::task::spawn(serve_http2(listener, tls.server.clone()));
    let mut connector = emitter_with(
        post_to(&format!("https://{address}"), "/events?tenant=north"),
        Redirects::Refused,
        None,
        Some(&tls.ca),
    )
    .await;

    let outcome = connector.publish(vec![carrying(b"{}")]).await.into_parts();

    assert_eq!(
        outcome.delivered,
        vec![EmitterRecordId::new(4)],
        "{:?}",
        outcome.infrastructure_error
    );
    let (version, target) = served.await.assured("the endpoint served the request");
    assert_eq!(version, http::Version::HTTP_2);
    assert_eq!(target, format!("https://{address}/events?tenant=north"));
}

/// The bytes every HTTP/2 connection from a client opens with, RFC 9113 section 3.4.
const HTTP2_CLIENT_PREFACE: &[u8; 24] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
/// The type of an HTTP/2 DATA frame, RFC 9113 section 6.1.
const HTTP2_DATA_FRAME: u8 = 0x0;

/// Reads what the client writes on `connection`, as an endpoint that then stops reading, up to the
/// head of its first DATA frame: the preface and every frame before it, whose payloads it discards.
/// The rest of that frame does not fit what `connection` holds, so the client's writes stay blocked
/// for as long as nothing reads them.
async fn read_until_the_first_body_frame(connection: &mut tokio::io::DuplexStream) {
    let mut preface = [0_u8; 24];
    connection
        .read_exact(&mut preface)
        .await
        .assured("the client writes the HTTP/2 preface");
    assert_eq!(&preface, HTTP2_CLIENT_PREFACE);
    loop {
        nervix_primitives::task::consume_budget().await;
        let mut head = [0_u8; 9];
        connection
            .read_exact(&mut head)
            .await
            .assured("the client writes whole frame heads");
        if head[3] == HTTP2_DATA_FRAME {
            return;
        }
        let length = u32::from_be_bytes([0, head[0], head[1], head[2]]);
        let length = usize::try_from(length).assured("a 24-bit frame length fits in usize");
        let mut payload = vec![0_u8; length];
        connection
            .read_exact(&mut payload)
            .await
            .assured("the client writes whole frames");
    }
}

#[nervix_primitives::test]
async fn an_http2_exchange_ends_its_connection_even_while_its_writes_are_blocked() {
    // Smaller than one DATA frame, so a client in the middle of one can write nothing more until
    // the endpoint reads.
    let (client, mut endpoint) = tokio::io::duplex(1024);
    let url = Url::parse("https://endpoint.example/events").assured("the test URL is valid");
    let head = SentHead::open(
        post_to("https://endpoint.example", "/events"),
        ClientConfigReader::for_connector::<http_decl::HttpDeclarations>(&[]),
        HttpHeaderLimits::default(),
    )
    .assured("the test head is valid");
    let body = vec![b'x'; 1 << 20];
    let prepared = HttpRequestEmitter::http_request(
        &head,
        Some(&body),
        &url,
        HttpVersion::Http2,
        RequestForm::Direct,
    )
    .assured("the test request is valid");
    let established = Established {
        stream: Box::new(client),
        version: HttpVersion::Http2,
    };
    let connector = emitter_with(
        post_to("https://endpoint.example", "/events"),
        Redirects::Refused,
        None,
        None,
    )
    .await;
    let turn = RequestTurn {
        url: &url,
        followed: 0,
    };
    let mut reads_body = false;

    // The exchange ends unanswered here, as an attempt's timeout ends one: its future is dropped.
    nervix_primitives::select! {
        _ = connector.exchange(established, prepared, turn, &mut reads_body) => {
            panic!("an endpoint that never answers settles no exchange")
        }
        () = read_until_the_first_body_frame(&mut endpoint) => {}
    }

    // Writing nothing tells whether the client's end of the connection still exists.
    let ended = nervix_primitives::time::timeout(Duration::from_secs(30), async {
        loop {
            nervix_primitives::task::consume_budget().await;
            match endpoint.write(&[]).await {
                Err(error) if error.kind() == std::io::ErrorKind::BrokenPipe => return,
                Err(error) => panic!("probing the connection failed: {error}"),
                Ok(_) => nervix_primitives::time::sleep(Duration::from_millis(10)).await,
            }
        }
    })
    .await;
    assert!(
        ended.is_ok(),
        "the HTTP/2 connection outlived its exchange while its writes were blocked"
    );
}

#[nervix_primitives::test]
async fn a_refused_connection_keeps_its_cause_and_the_emitter_keeps_its_client() {
    let (unused, address) = loopback_listener().await;
    drop(unused);
    let origin = HttpOrigin::parse(&format!("http://{address}"))
        .assured("a loopback address and port form an HTTP origin");
    let head = HttpRequestHead {
        method: HttpMethod::parse("POST", HttpBodyMode::WithoutBody)
            .assured("POST is a valid HTTP token"),
        target: origin
            .target("/events/secret-7")
            .assured("the test target is origin-relative"),
        headers: vec![HttpRequestHeader {
            name: "Authorization".to_string(),
            value: HttpRequestHeaderValue::Literal("Bearer s3cr3t".to_string()),
        }],
    };
    let request = EmitterHttpRequest {
        id: EmitterRecordId::new(0),
        body: None,
        occurred_at: Timestamp::from_unix_nanos(1),
    };
    let mut connector = emitter_with(head, Redirects::Refused, None, None).await;

    let outcome = connector.publish(vec![request]).await.into_parts();

    assert!(outcome.delivered.is_empty());
    assert!(outcome.rejected.is_empty());
    let failure = outcome
        .infrastructure_error
        .assured("a refused connection leaves its request unresolved");
    let described = description(&failure).assured("a failed attempt is always described");
    assert!(
        described.starts_with("HTTP connection failed: ") && !described.contains("secret"),
        "the refusal's own cause follows, and neither the target nor a header value: {described}"
    );
}

/// The head of a bodyless `POST` to `/events` on `origin`, the request every budget test below
/// sends.
fn bodyless_post_to(origin: &str) -> HttpRequestHead {
    let origin = HttpOrigin::parse(origin).assured("the test origin is an HTTP origin");
    HttpRequestHead {
        method: HttpMethod::parse("POST", HttpBodyMode::WithoutBody)
            .assured("POST is a valid HTTP token"),
        target: origin
            .target("/events")
            .assured("the test target is origin-relative"),
        headers: Vec::new(),
    }
}

/// A request without a body.
fn bodyless() -> EmitterHttpRequest {
    EmitterHttpRequest {
        id: EmitterRecordId::new(0),
        body: None,
        occurred_at: Timestamp::from_unix_nanos(1),
    }
}

/// An emitter sending `head` whose requests resolve through a resolver that reads `hosts` and asks
/// only `server`.
///
/// Each try of the resolver outlasts every budget below, so a lookup against a server that never
/// answers ends exactly when the emitter's budget for it does. The returned directory holds the
/// resolver's files for as long as the emitter lives.
async fn emitter_resolving_through(
    head: HttpRequestHead,
    server: SocketAddr,
    hosts: &str,
    timeout: Duration,
) -> (HttpRequestEmitter, tempfile::TempDir) {
    let files = tempfile::tempdir().assured("the test host has a temporary directory");
    let resolver_configuration = files.path().join("resolv.conf");
    let hosts_file = files.path().join("hosts");
    std::fs::write(
        &resolver_configuration,
        "search --\noptions timeout:30 attempts:1\n",
    )
    .assured("the temporary directory is writable");
    std::fs::write(&hosts_file, hosts).assured("the temporary directory is writable");
    let dns = DnsResolver::load(
        nervix_dns::DnsConfiguration {
            resolver_configuration,
            hosts_file,
            name_servers: nervix_dns::NameServers::Explicit(vec![server]),
        },
        nervix_dns::DnsSettings::default(),
    )
    .await
    .assured("the test's resolver configuration is valid");
    let timeout_ms = timeout.as_millis().to_string();
    let connector = HttpRequestEmitter::prepare(
        HttpRequestEmitterConfig {
            config: vec![ClientConfigEntry {
                key: "timeout_ms".to_string(),
                value: timeout_ms,
            }],
            head,
            responses: status_rules(),
            header_limits: HttpHeaderLimits::default(),
        },
        host_resolving_through(dns),
    )
    .assured("a client with a timeout is valid");
    (connector, files)
}

/// A name server that never answers holds the lookup for the lookup's share of `timeout_ms`,
/// and no longer: the attempt fails as a lookup, and the rest of the timeout, which the address
/// attempts and the request would have used, is never spent on it.
#[nervix_primitives::test(start_paused = true)]
async fn a_silent_name_server_holds_the_lookup_for_its_share_of_the_timeout() {
    let silent = nervix_primitives::net::UdpSocket::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .await
        .assured("the test host has a free loopback UDP port");
    let server = silent
        .local_addr()
        .assured("a bound socket has a local address");
    let timeout = Duration::from_secs(8);
    let (mut connector, _files) = emitter_resolving_through(
        bodyless_post_to("http://silent.nervix.test:8080"),
        server,
        "",
        timeout,
    )
    .await;
    let share = timeout
        .checked_div(2)
        .assured("dividing by a nonzero constant cannot fail");

    let started = Instant::now();
    let outcome = connector.publish(vec![bodyless()]).await.into_parts();
    let elapsed = started.elapsed();

    assert!(
        elapsed >= share && elapsed < timeout,
        "the lookup ended {elapsed:?} into a {timeout:?} timeout, not at its {share:?} share"
    );
    let failure = outcome
        .infrastructure_error
        .assured("a name that never resolves leaves its request unresolved");
    assert_eq!(
        description(&failure).as_deref(),
        Some(
            "HTTP DNS resolution failed: resolving 'silent.nervix.test' failed: no answer arrived \
             in time"
        )
    );
}

/// Answers the request of the first connection `listener` accepts with `204 No Content`.
async fn answer_one_request(listener: nervix_primitives::net::TcpListener) {
    let (mut stream, _) = listener
        .accept()
        .await
        .assured("the emitter connects to the answering address");
    let mut head = Vec::new();
    let mut byte = [0_u8; 1];
    while !head.ends_with(b"\r\n\r\n") {
        nervix_primitives::task::consume_budget().await;
        stream
            .read_exact(&mut byte)
            .await
            .assured("the emitter writes its whole request head");
        head.push(byte[0]);
    }
    stream
        .write_all(b"HTTP/1.1 204 No Content\r\n\r\n")
        .await
        .assured("the emitter reads the final head it waits for");
}

/// A listener at `address` whose accept queue one connection holds full, so the kernel drops
/// every later handshake. The returned listener and connection keep the queue full while held.
async fn held_address(
    address: SocketAddr,
) -> (
    nervix_primitives::net::TcpListener,
    nervix_primitives::net::TcpStream,
) {
    let socket =
        nervix_primitives::net::TcpSocket::new_v4().assured("the test host has TCP sockets");
    socket
        .bind(address)
        .assured("every 127.0.0.0/8 address is local, so another one can take the same port");
    let listener = socket.listen(0).assured("a bound socket can listen");
    let queued = TcpStream::connect(address)
        .await
        .assured("an empty accept queue admits one connection");
    (listener, queued)
}

/// When the only answer never completes its handshake, its attempt ends with its share, the
/// whole of what the lookup left, and the attempt's description names that share rather than a
/// request timeout, because no request was ever sent.
#[nervix_primitives::test(start_paused = true)]
async fn an_answer_that_never_connects_ends_its_attempt_with_its_share() {
    let held = SocketAddr::from((std::net::Ipv4Addr::new(127, 0, 7, 2), 8080));
    let (_listener, _queued) = held_address(held).await;
    let silent = nervix_primitives::net::UdpSocket::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .await
        .assured("the test host has a free loopback UDP port");
    let timeout = Duration::from_secs(6);
    let (mut connector, _files) = emitter_resolving_through(
        bodyless_post_to("http://one.nervix.test:8080"),
        silent
            .local_addr()
            .assured("a bound socket has a local address"),
        &format!("{} one.nervix.test\n", held.ip()),
        timeout,
    )
    .await;

    let started = Instant::now();
    let outcome = connector.publish(vec![bodyless()]).await.into_parts();
    let elapsed = started.elapsed();

    assert!(
        elapsed >= timeout,
        "the only answer's share is the whole timeout, but the attempt ended after {elapsed:?}"
    );
    let failure = outcome
        .infrastructure_error
        .assured("an answer that never connects leaves its request unresolved");
    assert_eq!(
        description(&failure).as_deref(),
        Some(
            "HTTP connection failed: no connection was accepted within the address's share of \
             timeout_ms"
        )
    );
}

/// An answer whose handshake never completes holds its attempt for its share of what the lookup
/// left, and no longer, so the next answer still connects and the request is delivered within
/// the same `timeout_ms`.
#[nervix_primitives::test]
async fn an_answer_that_never_connects_leaves_the_next_answer_its_share() {
    let serving = nervix_primitives::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .await
        .assured("the test host has a free loopback port");
    let port = serving
        .local_addr()
        .assured("a bound listener has a local address")
        .port();
    let held = SocketAddr::from((std::net::Ipv4Addr::new(127, 0, 7, 1), port));
    let (_held_listener, _queued) = held_address(held).await;
    let answering = nervix_primitives::task::spawn(answer_one_request(serving));
    let silent = nervix_primitives::net::UdpSocket::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .await
        .assured("the test host has a free loopback UDP port");
    let hosts = format!("{} two.nervix.test\n127.0.0.1 two.nervix.test\n", held.ip());
    let (mut connector, _files) = emitter_resolving_through(
        bodyless_post_to(&format!("http://two.nervix.test:{port}")),
        silent
            .local_addr()
            .assured("a bound socket has a local address"),
        &hosts,
        Duration::from_secs(4),
    )
    .await;

    let outcome = connector.publish(vec![bodyless()]).await.into_parts();

    assert!(
        outcome.infrastructure_error.is_none(),
        "the held answer consumed the whole timeout: {:?}",
        outcome.infrastructure_error
    );
    assert_eq!(outcome.delivered, vec![EmitterRecordId::new(0)]);
    answering
        .await
        .assured("the answering task completes once it has answered");
}

/// Arms for a service that answers 200 to every request and says in the body, at most 64 bytes of
/// JSON, whether it failed. A 502 is a failure of its gateway, which no arm reads a body of.
fn body_rules() -> HttpResponseRules {
    use nervix_models::{
        HttpBodyCondition, HttpJudgedBody, HttpResponseArm, HttpResponseFormat, HttpStatusPattern,
    };
    let testing = |matcher: &str, outcome| HttpResponseArm {
        statuses: vec![HttpStatusPattern::Status(200)],
        condition: Some(HttpBodyCondition {
            matcher: matcher.to_string(),
            code: Some(".error".to_string()),
        }),
        outcome,
    };
    let by_status = |status, outcome| HttpResponseArm {
        statuses: vec![status],
        condition: None,
        outcome,
    };
    let rules = HttpResponseRules {
        body: Some(HttpJudgedBody {
            format: HttpResponseFormat::Json,
            max_size: Some("64B".parse().assured("a valid size")),
        }),
        arms: vec![
            by_status(HttpStatusPattern::Status(502), HttpResponseOutcome::Retry),
            testing(".error == \"ratelimited\"", HttpResponseOutcome::Retry),
            testing(
                ".error == \"invalid_auth\"",
                HttpResponseOutcome::Misconfigured,
            ),
            testing(
                ".error == \"too_large\"",
                HttpResponseOutcome::RefusedAsDestinationLimit,
            ),
            testing(".ok == false", HttpResponseOutcome::Refused),
            by_status(HttpStatusPattern::Hundred(2), HttpResponseOutcome::Ok),
        ],
        any: HttpResponseOutcome::Refused,
    };
    rules
        .validate(nervix_models::HttpResponseReader::Emitter)
        .assured("a statement can write these arms");
    rules
}

/// An emitter posting to `origin` whose [`body_rules`] judge each answer, whose client follows
/// redirects and sets `settings` beside a `timeout_ms` of ten seconds, on a node that runs its
/// programs and counts its bodies through `executor`.
async fn emitter_judging_bodies(
    origin: &str,
    settings: &[(&str, &str)],
    executor: &Executor,
    ca: Option<&std::path::Path>,
) -> HttpRequestEmitter {
    let dns = DnsResolver::load(
        nervix_dns::DnsConfiguration::system(),
        nervix_dns::DnsSettings::default(),
    )
    .await
    .assured("the host resolver configuration loads in tests");
    let mut config = vec![ClientConfigEntry {
        key: "follow_redirects".to_string(),
        value: "true".to_string(),
    }];
    for (key, value) in settings {
        config.push(ClientConfigEntry {
            key: (*key).to_string(),
            value: (*value).to_string(),
        });
    }
    if !settings.iter().any(|(key, _)| *key == "timeout_ms") {
        config.push(ClientConfigEntry {
            key: "timeout_ms".to_string(),
            value: "10000".to_string(),
        });
    }
    if let Some(ca) = ca {
        config.push(ClientConfigEntry {
            key: "tls_ca_file".to_string(),
            value: ca.display().to_string(),
        });
    }
    HttpRequestEmitter::prepare(
        HttpRequestEmitterConfig {
            config,
            head: post_to(origin, "/events"),
            responses: body_rules(),
            header_limits: HttpHeaderLimits::default(),
        },
        nervix_connector_fake::FakeEmitterHost::default()
            .with_dns(dns)
            .with_executor(executor.clone())
            .host(),
    )
    .assured("the tests declare only valid clients")
}

/// What one publish of as many records as `answers` made of them, each record answered on its own
/// connection, in order.
async fn published(
    answers: Vec<&'static [u8]>,
) -> nervix_connector::PerRecordOutcomeParts<EmitterRecordId> {
    let records = answers.len();
    let (listener, address) = loopback_listener().await;
    let served = nervix_primitives::task::spawn(serve_connections(listener, answers));
    let mut connector = emitter_judging_bodies(
        &format!("http://{address}"),
        &[],
        &Executor::default(),
        None,
    )
    .await;
    let requests = (0..records)
        .map(|id| EmitterHttpRequest {
            id: EmitterRecordId::new(id),
            ..carrying(b"{}")
        })
        .collect();
    let outcome = connector.publish(requests).await.into_parts();
    served.abort();
    outcome
}

/// One publish sends every record whose answer is final, whatever the body says of the ones before
/// it, and each rejection keeps the service's own code.
#[nervix_primitives::test]
async fn a_body_the_arms_test_decides_its_record_and_gives_its_code() {
    let outcome = published(vec![
        b"HTTP/1.1 200 OK\r\nContent-Length: 11\r\n\r\n{\"ok\":true}",
        b"HTTP/1.1 200 OK\r\nContent-Length: 30\r\n\r\n{\"ok\":false,\"error\":\"no_room\"}",
        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n\
          c\r\n{\"ok\":false,\r\n14\r\n\"error\":\"too_large\"}\r\n0\r\nX-Trailer: a\r\n\r\n",
        b"HTTP/1.1 200 OK\r\nContent-Length: 12\r\n\r\n{\"ok\":false}",
        b"HTTP/1.1 204 No Content\r\n\r\n",
    ])
    .await;

    assert!(outcome.infrastructure_error.is_none());
    assert_eq!(
        outcome.delivered,
        [EmitterRecordId::new(0), EmitterRecordId::new(4)]
    );
    let rejected: Vec<_> = outcome
        .rejected
        .iter()
        .map(|member| {
            (
                member.id,
                member.error.class,
                member.error.operation,
                member.error.message.as_str(),
                member
                    .error
                    .external_code
                    .as_ref()
                    .map(|code| code.as_str()),
            )
        })
        .collect();
    let message = "HTTP endpoint answered with status 200";
    assert_eq!(
        rejected,
        [
            (
                EmitterRecordId::new(1),
                RejectedErrorClass::Refused,
                MessageErrorOperation::Publish,
                message,
                Some("no_room")
            ),
            (
                EmitterRecordId::new(2),
                RejectedErrorClass::DestinationLimit,
                MessageErrorOperation::Publish,
                message,
                Some("too_large")
            ),
            (
                EmitterRecordId::new(3),
                RejectedErrorClass::Refused,
                MessageErrorOperation::Publish,
                message,
                Some("200")
            ),
        ]
    );
}

/// The endpoint answered, so a body the arms cannot read rejects its record rather than sending it
/// again, with the answer's status, and the records after it are sent.
#[nervix_primitives::test]
async fn a_body_above_its_bound_or_not_in_its_format_rejects_only_its_record() {
    let outcome = published(vec![
        // The announced length alone is past the bound: the body is never awaited.
        b"HTTP/1.1 200 OK\r\nContent-Length: 65\r\n\r\n",
        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n\
          22\r\n{\"ok\":false,\"error\":\"private-body\"\r\n\
          21\r\n,\"rest\":\"private-body-private-bod\r\n0\r\n\r\n",
        b"HTTP/1.1 200 OK\r\nContent-Length: 25\r\n\r\n<html>private-body</html>",
        b"HTTP/1.1 200 OK\r\nContent-Length: 11\r\n\r\n{\"ok\":true}",
    ])
    .await;

    assert!(outcome.infrastructure_error.is_none());
    assert_eq!(outcome.delivered, [EmitterRecordId::new(3)]);
    let [announced, carried, unreadable] = outcome.rejected.as_slice() else {
        panic!("three answers cannot be judged: {:?}", outcome.rejected);
    };
    for oversized in [announced, carried] {
        assert_eq!(oversized.error.class, RejectedErrorClass::Limit);
        assert_eq!(
            oversized.error.message,
            "HTTP endpoint answered with status 200 and a body above MAX RESPONSE SIZE 64B"
        );
    }
    assert_eq!(unreadable.error.class, RejectedErrorClass::Codec);
    assert!(
        unreadable.error.message.starts_with(
            "HTTP endpoint answered with status 200 and a body RESPONSE FORMAT JSON cannot read: \
             failed to decode JSON payload"
        ),
        "{}",
        unreadable.error.message
    );
    for member in &outcome.rejected {
        assert_eq!(member.error.operation, MessageErrorOperation::Publish);
        assert_eq!(
            member.error.external_code,
            ExternalErrorCode::new("200"),
            "nothing but the status is known of the answer"
        );
        assert!(
            !member.error.message.contains("private-body"),
            "{}",
            member.error.message
        );
    }
}

/// An answer that settles nothing keeps its record and every one after it, described with the
/// service's own code, which a record the emitter gives up on reports. Only a retry takes the wait
/// the answer asks for.
#[nervix_primitives::test]
async fn a_body_that_asks_for_another_attempt_keeps_its_record_with_the_services_code() {
    for (answer, context, wait, described, code) in [
        (
            b"HTTP/1.1 200 OK\r\nRetry-After: 30\r\nContent-Length: 34\r\n\r\n\
              {\"ok\":false,\"error\":\"ratelimited\"}"
                .as_slice(),
            EmitterWriteError::Publish {
                connector: HTTP.keyword(),
            },
            Some(Duration::from_secs(30)),
            "HTTP endpoint answered with retryable status 200 and code 'ratelimited'",
            "ratelimited",
        ),
        (
            b"HTTP/1.1 200 OK\r\nRetry-After: 30\r\nContent-Length: 35\r\n\r\n\
              {\"ok\":false,\"error\":\"invalid_auth\"}",
            EmitterWriteError::Misconfigured {
                connector: HTTP.keyword(),
            },
            None,
            "HTTP endpoint answered with misconfigured status 200 and code 'invalid_auth'",
            "invalid_auth",
        ),
    ] {
        let outcome = published(vec![
            answer,
            b"HTTP/1.1 200 OK\r\nContent-Length: 11\r\n\r\n{\"ok\":true}",
        ])
        .await;
        assert!(outcome.delivered.is_empty(), "{code}");
        assert!(outcome.rejected.is_empty(), "{code}");
        let failure = outcome
            .infrastructure_error
            .assured("the answer settles nothing");
        assert_eq!(*failure.current_context(), context);
        assert_eq!(
            failure
                .downcast_ref::<BackoffHint>()
                .map(|hint| hint.delay()),
            wait,
            "{code}"
        );
        assert_eq!(description(&failure).as_deref(), Some(described));
        assert_eq!(
            failure.downcast_ref::<ExternalErrorCode>(),
            ExternalErrorCode::new(code).as_ref()
        );
    }
}

/// Answers one request on `listener` with `first`, then, once `release` resolves, with `rest`. A
/// `release` whose sender is gone closes the connection instead.
async fn answer_in_two_parts(
    listener: nervix_primitives::net::TcpListener,
    first: &'static [u8],
    release: nervix_primitives::sync::oneshot::Receiver<()>,
    rest: &'static [u8],
) {
    let (mut stream, _) = listener
        .accept()
        .await
        .assured("the emitter connects to the endpoint");
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        nervix_primitives::task::consume_budget().await;
        let byte = stream
            .read_u8()
            .await
            .assured("the emitter writes its whole request head");
        head.push(byte);
    }
    stream
        .write_all(first)
        .await
        .assured("the emitter reads the answer");
    if release.await.is_ok() {
        stream
            .write_all(rest)
            .await
            .assured("the emitter waits for the rest of the answer");
    }
}

/// What a publish of one record made of an answer whose first part is `first` and which then goes
/// on no further, for a client that sets `settings`.
async fn published_to_a_silent_endpoint(
    first: &'static [u8],
    settings: &[(&str, &str)],
) -> nervix_connector::PerRecordOutcomeParts<EmitterRecordId> {
    let (listener, address) = loopback_listener().await;
    let (_held, release) = nervix_primitives::sync::oneshot::channel();
    let served = nervix_primitives::task::spawn(answer_in_two_parts(listener, first, release, b""));
    let mut connector = emitter_judging_bodies(
        &format!("http://{address}"),
        settings,
        &Executor::default(),
        None,
    )
    .await;
    let outcome = connector.publish(vec![bodyless()]).await.into_parts();
    served.abort();
    outcome
}

/// Only an answer whose first matching arm tests the body waits for one: an endpoint that never
/// sends it holds up no other answer.
#[nervix_primitives::test]
async fn an_answer_its_status_decides_is_final_without_its_body() {
    let created =
        published_to_a_silent_endpoint(b"HTTP/1.1 201 Created\r\nContent-Length: 10\r\n\r\n", &[])
            .await;
    assert_eq!(created.delivered.len(), 1);
    let gateway = published_to_a_silent_endpoint(
        b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 10\r\n\r\n<",
        &[],
    )
    .await;
    let failure = gateway
        .infrastructure_error
        .assured("the arms retry a failing gateway");
    assert_eq!(
        description(&failure).as_deref(),
        Some("HTTP endpoint answered with retryable status 502")
    );

    // A redirect its client follows is followed without its body, which no arm judges.
    let (listener, address) = loopback_listener().await;
    let served = nervix_primitives::task::spawn(serve_connections(
        listener,
        vec![
            b"HTTP/1.1 307 Temporary Redirect\r\nLocation: /moved\r\nContent-Length: 10\r\n\r\n",
            b"HTTP/1.1 200 OK\r\nContent-Length: 11\r\n\r\n{\"ok\":true}",
        ],
    ));
    let mut connector = emitter_judging_bodies(
        &format!("http://{address}"),
        &[],
        &Executor::default(),
        None,
    )
    .await;
    let outcome = connector.publish(vec![carrying(b"{}")]).await.into_parts();
    assert_eq!(outcome.delivered.len(), 1);
    served.await.assured("the endpoint served both requests");
}

/// A body the arms test that never completes keeps its record: it ends at the client's
/// `idle_timeout_ms` where it sets one, at what is left of `timeout_ms` otherwise, and at once when
/// the connection closes. None of these has a code, because the answer never completed.
#[nervix_primitives::test]
async fn a_body_that_never_completes_keeps_its_record_within_the_clients_deadlines() {
    const PARTIAL: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Length: 20\r\n\r\n{\"ok\":";
    let idle = published_to_a_silent_endpoint(PARTIAL, &[("idle_timeout_ms", "100")]).await;
    let whole = published_to_a_silent_endpoint(
        PARTIAL,
        &[("timeout_ms", "300"), ("idle_timeout_ms", "60000")],
    )
    .await;
    let broken = published(vec![PARTIAL]).await;
    for (outcome, described) in [
        (
            idle,
            "HTTP response body could not be read: waiting for the next bytes of the response \
             body did not finish within idle_timeout_ms 100ms",
        ),
        (
            whole,
            "HTTP request timed out before its complete response body",
        ),
        (broken, "HTTP response body could not be read: "),
    ] {
        assert!(outcome.delivered.is_empty(), "{described}");
        assert!(outcome.rejected.is_empty(), "{described}");
        let failure = outcome
            .infrastructure_error
            .assured("an incomplete answer settles nothing");
        assert_eq!(
            *failure.current_context(),
            EmitterWriteError::Publish {
                connector: HTTP.keyword()
            }
        );
        let text = description(&failure).assured("a failed attempt is always described");
        assert!(text.starts_with(described), "{text}");
        assert_eq!(failure.downcast_ref::<ExternalErrorCode>(), None);
    }
}

/// The emitter counts exactly the buffers its entity declares as measured, so a memory report shows
/// each of them by itself.
#[nervix_primitives::test]
async fn the_emitter_counts_the_buffers_its_entity_declares_as_measured() {
    let dns = DnsResolver::load(
        nervix_dns::DnsConfiguration::system(),
        nervix_dns::DnsSettings::default(),
    )
    .await
    .assured("the host resolver configuration loads in tests");
    let host = nervix_connector_fake::FakeEmitterHost::on(Executor::default()).with_dns(dns);
    let _emitter = HttpRequestEmitter::prepare(
        HttpRequestEmitterConfig {
            config: vec![ClientConfigEntry {
                key: "timeout_ms".to_string(),
                value: "10000".to_string(),
            }],
            head: post_to("http://127.0.0.1:9", "/events"),
            responses: body_rules(),
            header_limits: HttpHeaderLimits::default(),
        },
        host.host(),
    )
    .assured("the client declares its deadline");
    let counted: BTreeSet<_> = host.observations().counted_buffers.into_keys().collect();
    let entity = EmitterEntityCapabilities::of(HttpRequestEmitter::KIND);
    assert_eq!(counted, entity.bounds.measured_buffers());
}

/// What the emitter holds of a body is counted on its held-memory line from the first bytes until
/// the arms judged it.
#[nervix_primitives::test]
async fn a_body_is_counted_from_its_first_bytes_until_it_is_judged() {
    let executor = Executor::default();
    let held = || {
        executor
            .held_memory()
            .report()
            .bytes_of(nervix_models::HeldMemoryHolder::Emitters)
            .assured("every node reports its emitters' line")
    };
    let (listener, address) = loopback_listener().await;
    let (release, released) = nervix_primitives::sync::oneshot::channel();
    let served = nervix_primitives::task::spawn(answer_in_two_parts(
        listener,
        b"HTTP/1.1 200 OK\r\nContent-Length: 11\r\n\r\n{\"ok\":",
        released,
        b"true}",
    ));
    let mut connector =
        emitter_judging_bodies(&format!("http://{address}"), &[], &executor, None).await;
    let publishing =
        nervix_primitives::task::spawn(async move { connector.publish(vec![bodyless()]).await });

    let counted = nervix_primitives::time::timeout(Duration::from_secs(30), async {
        loop {
            nervix_primitives::task::consume_budget().await;
            let counted = held();
            if counted > 0 {
                return counted;
            }
            nervix_primitives::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .assured("the first part arrives and is counted");
    assert!(
        (6..=64).contains(&counted),
        "at least the part, at most the bound: {counted}"
    );
    release
        .send(())
        .assured("the endpoint waits for its release");
    let outcome = publishing
        .await
        .assured("the publish ends with its answer")
        .into_parts();
    assert_eq!(outcome.delivered.len(), 1);
    assert_eq!(held(), 0);
    served.await.assured("the endpoint answered");
}

/// Over HTTP/2 the connection's own tasks deliver the body, and end with the exchange that read it.
#[nervix_primitives::test]
async fn a_body_over_http2_decides_its_record() {
    let tls = TestTls::issue();
    let (listener, address) = loopback_listener().await;
    let served = nervix_primitives::task::spawn(serve_http2_with(
        listener,
        tls.server.clone(),
        http::StatusCode::OK,
        br#"{"ok":false,"error":"no_room"}"#,
    ));
    let mut connector = emitter_judging_bodies(
        &format!("https://{address}"),
        &[],
        &Executor::default(),
        Some(&tls.ca),
    )
    .await;

    let outcome = connector.publish(vec![carrying(b"{}")]).await.into_parts();

    assert!(
        outcome.infrastructure_error.is_none(),
        "{:?}",
        outcome.infrastructure_error
    );
    let [rejected] = outcome.rejected.as_slice() else {
        panic!("the service refused the one record");
    };
    assert_eq!(
        rejected.error.external_code,
        ExternalErrorCode::new("no_room")
    );
    let (version, _) = served.await.assured("the endpoint served the request");
    assert_eq!(version, http::Version::HTTP_2);
}
