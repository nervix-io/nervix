//! HTTP paced ingestor and request emitter connectors.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** HTTP client configuration interpretation, polling and the redirects a poll follows,
//!   response bodies, response-header semantics, the back-off hint a poll answer asking to slow
//!   down states, and ingestor-boundary arrival observation for the ingestor; sending prepared
//!   requests and answering for each of them for the emitter.
//! - **Depends on.** The connector contract, HTTP client settings, the client transport both
//!   entities share, the node DNS resolver's operation budget, vocabulary configuration and request
//!   fields, and `reqwest`.
//! - **Must not know.** Domain clocks, runtime collectors, relays, branches, schedules, registry
//!   state, or placement computation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::input(plans, reason = "the host supplies a validated connector plan")
)]
#![cfg_attr(
    nervix_lint,
    nervix::host_services(
        dns,
        tls_policy,
        reason = "the HTTP request ingestor dials through its node's resolver under the node's \
                  outward TLS policy"
    )
)]

mod emitter;
mod transport;

use std::{borrow::Cow, time::Duration};

use async_trait::async_trait;
pub use emitter::{HttpRequestEmitter, HttpRequestEmitterConfig};
use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector::{
    BackoffHint, ClientConfigResult, HttpClientConfig, IngestorConnector, IngestorError,
    IngestorHost, IngestorPoll, IngestorPollMessage, IngestorResult, PacedIngestorConnector,
    RetainedIngestHeaders, RetainedIngestMetadata, RetainedIngestMetadataValue,
    client_config_value, physical_time::actual_utc_now,
};
use nervix_dns::{LookupShare, OperationBudget};
use nervix_models::{
    ClientConfigEntry, ConnectorKind, HttpRequestHeader, HttpRequestHeaderValue, PayloadSizeLimit,
    Timestamp,
};
use reqwest::{
    Client as HttpClient, Method, StatusCode,
    header::{HeaderMap, HeaderName, HeaderValue, LOCATION},
};
use thiserror::Error;
use url::Url;

use self::transport::{ClientTransport, RedirectAnswer, Redirects};

const HTTP: &str = "http";

/// What one HTTP request ingestor polls, from its typed plan.
///
/// The node resolver its client dials through and the outward TLS policy its handshakes take
/// reach the ingestor through its host handle.
pub struct HttpRequestIngestorPlan {
    pub config: Vec<ClientConfigEntry>,
    pub method: String,
    pub headers: Vec<HttpRequestHeader>,
    pub header_limits: nervix_models::HttpHeaderLimits,
    pub max_body_size: PayloadSizeLimit,
}

pub struct HttpRequestIngestor {
    client: HttpClient,
    endpoint: Url,
    method: Method,
    headers: HeaderMap,
    max_body_size: PayloadSizeLimit,
    /// The one deadline of a poll's request and the redirects it follows.
    timeout: Duration,
    redirects: Redirects,
}

#[derive(Debug, Error)]
pub enum HttpRequestIngestorError {
    /// The endpoint is not a URL. The value itself is never quoted: its path and query can carry
    /// what only the client should know.
    #[error("invalid HTTP endpoint")]
    InvalidEndpoint,
    #[error("invalid HTTP method")]
    InvalidMethod,
    /// The header's value is never quoted: it can be a client secret.
    #[error("invalid HTTP request header")]
    InvalidHeader,
    #[error("failed to send HTTP ingestor request")]
    Request,
    #[error("HTTP ingestor returned status {status}")]
    ResponseStatus { status: StatusCode },
    #[error("failed to read HTTP ingestor response body")]
    ResponseBody,
    #[error("HTTP ingestor response exceeds MAX BODY SIZE {limit}")]
    ResponseTooLarge { limit: PayloadSizeLimit },
}

impl IngestorConnector for HttpRequestIngestor {
    const KIND: nervix_models::IngestorEntityKind =
        nervix_models::IngestorEntityKind::Http(nervix_models::HttpIngestorEntity::Request);

    type Plan = HttpRequestIngestorPlan;

    async fn open(
        plan: Self::Plan,
        host: &IngestorHost,
        _instance_index: u64,
    ) -> IngestorResult<Self> {
        let endpoint = Self::endpoint_from_config(&plan.config)
            .change_context(IngestorError::Open { connector: HTTP })?;
        let endpoint = Self::endpoint_url(&endpoint)
            .change_context(IngestorError::Open { connector: HTTP })?;
        let method = Method::from_bytes(plan.method.as_bytes())
            .map_err(|source| {
                Report::new(source).change_context(HttpRequestIngestorError::InvalidMethod)
            })
            .change_context(IngestorError::Open { connector: HTTP })?;
        let headers = Self::request_headers(&plan.headers, &plan.config, plan.header_limits)
            .change_context(IngestorError::Open { connector: HTTP })?;
        let transport = ClientTransport::declared(&plan.config)
            .change_context(IngestorError::Open { connector: HTTP })?;
        let dns = host
            .dns()
            .change_context(IngestorError::Open { connector: HTTP })?;
        let client = HttpClientConfig::new(
            &plan.config,
            ConnectorKind::Http.keyword(),
            &dns,
            &host.tls_policy(),
        )
        .build()
        .change_context(IngestorError::Open { connector: HTTP })?;
        Ok(Self {
            client,
            endpoint,
            method,
            headers,
            max_body_size: plan.max_body_size,
            timeout: transport.timeout,
            redirects: transport.redirects,
        })
    }
}

#[async_trait]
impl PacedIngestorConnector for HttpRequestIngestor {
    async fn poll(
        &mut self,
        _host: &IngestorHost,
        scheduled_at: Timestamp,
    ) -> IngestorResult<IngestorPoll> {
        let response = self
            .send()
            .await
            .change_context(IngestorError::Read { connector: HTTP })?;
        if response.status() == StatusCode::NO_CONTENT {
            return Ok(IngestorPoll {
                messages: Vec::new(),
                undecodable: Vec::new(),
                dropped_header_values: 0,
                observed_at: actual_utc_now(),
            });
        }
        let status = response.status();
        if !status.is_success() {
            let failure = Report::new(HttpRequestIngestorError::ResponseStatus { status })
                .change_context(IngestorError::Read { connector: HTTP });
            // An endpoint asking to slow down states how long in its Retry-After; the host
            // decides when the next poll runs.
            return Err(
                match BackoffHint::slow_down(status, response.headers(), actual_utc_now()) {
                    Some(hint) => failure.attach(hint),
                    None => failure,
                },
            );
        }

        let (headers, dropped_header_values) = Self::retained_response_headers(response.headers());
        let status = response.status().as_u16();
        let payload = Self::bounded_body(response, self.max_body_size)
            .await
            .change_context(IngestorError::Read { connector: HTTP })?;
        let metadata = Self::poll_metadata(status, scheduled_at, payload.len());
        Ok(IngestorPoll {
            messages: vec![IngestorPollMessage {
                payload,
                headers,
                metadata,
            }],
            undecodable: Vec::new(),
            dropped_header_values,
            observed_at: actual_utc_now(),
        })
    }
}

impl HttpRequestIngestor {
    /// Retains valid UTF-8 response headers in their transport order and counts only invalid
    /// values. A bad value never discards the response or its other headers.
    fn retained_response_headers(headers: &HeaderMap) -> (RetainedIngestHeaders, usize) {
        let mut pairs = Vec::with_capacity(headers.len());
        let mut dropped = 0;
        for (name, value) in headers {
            match std::str::from_utf8(value.as_bytes()) {
                Ok(value) => pairs.push((name.as_str().to_string(), value.to_string())),
                Err(_) => dropped += 1,
            }
        }
        (RetainedIngestHeaders::from_pairs(pairs), dropped)
    }

    /// The metadata HTTP REQUEST declares for one answered poll, in its order: the response status,
    /// then the poll's scheduled instant.
    fn poll_metadata(
        status: u16,
        scheduled_at: Timestamp,
        payload_bytes: usize,
    ) -> RetainedIngestMetadata {
        RetainedIngestMetadata::from_values(
            payload_bytes,
            vec![
                RetainedIngestMetadataValue::U16(status),
                RetainedIngestMetadataValue::Datetime(scheduled_at),
            ],
        )
    }

    /// The fields every poll sends. A client secret takes its value from the resolved `config`,
    /// which holds it rendered, and is marked sensitive so that no rendering of a request prints it.
    fn request_headers(
        declared: &[HttpRequestHeader],
        config: &[ClientConfigEntry],
        limits: nervix_models::HttpHeaderLimits,
    ) -> Result<HeaderMap, Report<HttpRequestIngestorError>> {
        let mut headers = HeaderMap::new();
        let mut checked = nervix_models::HttpApplicationHeaders::with_limits(limits);
        for header in declared {
            let name = HeaderName::from_bytes(header.name.as_bytes()).map_err(|source| {
                Report::new(source).change_context(HttpRequestIngestorError::InvalidHeader)
            })?;
            let text = match &header.value {
                HttpRequestHeaderValue::Literal(value) => Cow::Borrowed(value.as_str()),
                HttpRequestHeaderValue::ClientSecret(key) => Cow::Owned(
                    client_config_value(config, key, ConnectorKind::Http)
                        .change_context(HttpRequestIngestorError::InvalidHeader)?,
                ),
            };
            checked
                .insert(
                    nervix_models::HttpHeaderName::parse(&header.name)
                        .change_context(HttpRequestIngestorError::InvalidHeader)?,
                    nervix_models::HttpHeaderValue::parse(&text)
                        .change_context(HttpRequestIngestorError::InvalidHeader)?,
                )
                .change_context(HttpRequestIngestorError::InvalidHeader)?;
            let mut value = Self::header_value(&text)?;
            value.set_sensitive(matches!(
                header.value,
                HttpRequestHeaderValue::ClientSecret(_)
            ));
            headers.insert(name, value);
        }
        checked
            .validate_total()
            .change_context(HttpRequestIngestorError::InvalidHeader)?;
        Ok(headers)
    }

    /// The field `value` writes. It takes the bytes `HttpHeaderValue` admits at `CREATE`, UTF-8
    /// included, so a value the registry accepted does not fail here.
    fn header_value(value: &str) -> Result<HeaderValue, Report<HttpRequestIngestorError>> {
        HeaderValue::from_bytes(value.as_bytes()).map_err(|source| {
            Report::new(source).change_context(HttpRequestIngestorError::InvalidHeader)
        })
    }

    fn endpoint_from_config(config: &[ClientConfigEntry]) -> ClientConfigResult<String> {
        client_config_value(config, "endpoint", ConnectorKind::Http)
    }

    fn endpoint_url(endpoint: &str) -> Result<Url, Report<HttpRequestIngestorError>> {
        Url::parse(endpoint).map_err(|source| {
            Report::new(source).change_context(HttpRequestIngestorError::InvalidEndpoint)
        })
    }

    /// The response that ends a poll's request: its endpoint's answer, or the answer at the end of
    /// the redirects its client follows. The request and every redirect it follows share one
    /// `timeout_ms`, so each one is sent with what is left of it, and each carries the poll's
    /// method and headers unchanged.
    async fn send(&self) -> Result<reqwest::Response, Report<HttpRequestIngestorError>> {
        let deadline = OperationBudget::start(self.timeout, LookupShare::Whole);
        let mut url = Cow::Borrowed(&self.endpoint);
        let mut followed = 0_usize;
        loop {
            nervix_primitives::task::consume_budget().await;
            let response = self
                .client
                .request(self.method.clone(), url.as_ref().clone())
                .headers(self.headers.clone())
                .timeout(deadline.remaining())
                .send()
                .await
                .map_err(|source| {
                    Report::new(source.without_url())
                        .change_context(HttpRequestIngestorError::Request)
                })?;
            let answer = RedirectAnswer {
                url: &url,
                method: self.method.as_str(),
                followed,
                status: response.status().as_u16(),
                location: Self::location(response.headers()),
            };
            let Some(next) = self.redirects.next(&answer) else {
                return Ok(response);
            };
            url = Cow::Owned(next);
            followed = followed
                .checked_add(1)
                .verified("a followed redirect is below the declared limit");
        }
    }

    /// The one `Location` a response carries, when it carries exactly one in visible ASCII.
    fn location(headers: &HeaderMap) -> Option<&str> {
        let mut locations = headers.get_all(LOCATION).iter();
        let location = locations.next()?;
        if locations.next().is_some() {
            return None;
        }
        location.to_str().ok()
    }

    async fn bounded_body(
        mut response: reqwest::Response,
        limit: PayloadSizeLimit,
    ) -> Result<Vec<u8>, Report<HttpRequestIngestorError>> {
        let limit_bytes = limit.bytes().get();
        if response
            .content_length()
            .is_some_and(|size| size > limit_bytes)
        {
            return Err(Report::new(HttpRequestIngestorError::ResponseTooLarge {
                limit,
            }));
        }
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|source| {
            Report::new(source.without_url()).change_context(HttpRequestIngestorError::ResponseBody)
        })? {
            nervix_primitives::task::consume_budget().await;
            let read = u64::try_from(body.len())
                .assured("a length held in memory fits u64 on every supported target");
            let remaining = limit_bytes
                .checked_sub(read)
                .verified("every chunk taken so far kept the body within the limit");
            let chunk_bytes = u64::try_from(chunk.len())
                .assured("a length held in memory fits u64 on every supported target");
            if chunk_bytes > remaining {
                return Err(Report::new(HttpRequestIngestorError::ResponseTooLarge {
                    limit,
                }));
            }
            body.extend_from_slice(&chunk);
        }
        Ok(body)
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use nervix_connector::IngestMessageHeaders as _;
    use reqwest::header::{HeaderName, HeaderValue};
    use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _};

    use super::*;

    /// HTTP REQUEST ingestors declare repeats by name with lowercase names: a polled response's
    /// fields are visited under their lowercase names, every value of a repeated field together
    /// and in the order the response carried them.
    #[test]
    fn response_fields_are_visited_lowercase_with_every_value_of_a_field_together() {
        let mut fields = HeaderMap::new();
        for (name, value) in [
            ("X-Trace", "a"),
            ("Tenant", "x"),
            ("x-trace", "b"),
            ("TENANT", "y"),
        ] {
            fields.append(
                HeaderName::from_bytes(name.as_bytes()).expect("each name is a valid field name"),
                HeaderValue::from_static(value),
            );
        }
        let mut visited: Vec<(String, String)> = Vec::new();
        let (retained, dropped) = HttpRequestIngestor::retained_response_headers(&fields);
        retained.visit(&mut |name, value| visited.push((name.to_string(), value.to_string())));
        assert_eq!(dropped, 0);

        // The order of different names is not declared, so only each name's values are compared,
        // after checking that a name's values arrive together.
        let mut finished = std::collections::BTreeSet::new();
        let mut current: Option<&str> = None;
        let mut values: std::collections::BTreeMap<&str, Vec<&str>> =
            std::collections::BTreeMap::new();
        for (name, value) in &visited {
            if current != Some(name.as_str()) {
                if let Some(previous) = current {
                    finished.insert(previous);
                }
                assert!(
                    !finished.contains(name.as_str()),
                    "every value of {name} is visited together: {visited:?}"
                );
                current = Some(name);
            }
            values
                .entry(name.as_str())
                .or_default()
                .push(value.as_str());
        }
        let expected = std::collections::BTreeMap::from([
            ("tenant", vec!["x", "y"]),
            ("x-trace", vec!["a", "b"]),
        ]);
        assert_eq!(values, expected);
    }

    #[test]
    fn response_headers_keep_utf8_and_count_invalid_values() {
        let mut fields = HeaderMap::new();
        fields.append(
            "x-city",
            HeaderValue::from_bytes("Zürich".as_bytes()).unwrap(),
        );
        fields.append("x-city", HeaderValue::from_bytes(b"\xff").unwrap());
        fields.append("x-city", HeaderValue::from_bytes(b"\xc3(").unwrap());
        fields.append("x-city", HeaderValue::from_static("Oslo"));
        let (retained, dropped) = HttpRequestIngestor::retained_response_headers(&fields);
        let mut values = Vec::new();
        retained.visit(&mut |name, value| values.push((name.to_string(), value.to_string())));
        assert_eq!(
            values,
            [
                ("x-city".into(), "Zürich".into()),
                ("x-city".into(), "Oslo".into())
            ]
        );
        assert_eq!(dropped, 2);
    }

    #[test]
    fn bolero_response_headers_preserve_utf8_and_count_invalid_values() {
        const VALUE_CHARS: &[char] = &['a', 'Z', '0', '-', 'ü', '雪', 'é'];
        const INVALID_VALUES: [&[u8]; 3] = [b"\xff", b"\xc3(", b"\xf0\x9f\x92"];
        bolero::check!()
            .with_iterations(256)
            .with_max_len(128)
            .with_type::<Vec<u8>>()
            .for_each(|seed| {
                let value = std::iter::once('ü')
                    .chain(
                        seed.iter()
                            .take(32)
                            .map(|byte| VALUE_CHARS[usize::from(*byte) % VALUE_CHARS.len()]),
                    )
                    .collect::<String>();
                let invalid = INVALID_VALUES
                    [usize::from(seed.first().copied().unwrap_or_default()) % INVALID_VALUES.len()];
                let mut fields = HeaderMap::new();
                fields.append("x-city", HeaderValue::from_bytes(value.as_bytes()).unwrap());
                fields.append("x-city", HeaderValue::from_bytes(invalid).unwrap());
                fields.append("x-city", HeaderValue::from_static("Oslo"));

                let (retained, dropped) = HttpRequestIngestor::retained_response_headers(&fields);
                let mut visited = Vec::new();
                retained.visit(&mut |name, value| {
                    visited.push((name.to_string(), value.to_string()));
                });

                assert_eq!(
                    visited,
                    [("x-city".into(), value), ("x-city".into(), "Oslo".into())]
                );
                assert_eq!(dropped, 1);
            });
    }

    /// An answered poll hands over the values of the metadata HTTP REQUEST declares, of the
    /// declared types and in the declared order.
    #[test]
    fn an_answered_poll_carries_its_declared_status_and_scheduled_instant() {
        use nervix_models::{HttpIngestorEntity, IngestorEntityKind};

        let scheduled_at = Timestamp::from_unix_nanos(1_234_567_890);
        let metadata = HttpRequestIngestor::poll_metadata(206, scheduled_at, 29);
        assert_eq!(
            nervix_connector::IngestMessageMetadata::payload_bytes(&metadata),
            29
        );

        assert_eq!(
            metadata.values(),
            [
                RetainedIngestMetadataValue::U16(206),
                RetainedIngestMetadataValue::Datetime(scheduled_at),
            ]
        );
        let declared = IngestorEntityKind::Http(HttpIngestorEntity::Request)
            .capabilities()
            .metadata;
        let declared_types = declared
            .fields()
            .iter()
            .map(|field| Some(field.ty()))
            .collect::<Vec<_>>();
        let handed_types = metadata
            .values()
            .iter()
            .map(RetainedIngestMetadataValue::ty)
            .collect::<Vec<_>>();
        assert_eq!(handed_types, declared_types);
    }

    #[test]
    fn http_ingestor_reads_endpoint_configuration() {
        let config = vec![ClientConfigEntry {
            key: "endpoint".to_string(),
            value: "https://example.com/api".to_string(),
        }];
        assert_eq!(
            HttpRequestIngestor::endpoint_from_config(&config).expect("endpoint"),
            "https://example.com/api"
        );
        assert!(
            HttpRequestIngestor::endpoint_from_config(&[])
                .expect_err("missing HTTP endpoint")
                .to_string()
                .contains("missing HTTP client config key 'endpoint'")
        );
    }

    /// Answers one request on each of the first connections `listener` accepts, in order, and
    /// returns each request's line.
    async fn answer_requests(
        listener: nervix_primitives::net::TcpListener,
        answers: Vec<&'static [u8]>,
    ) -> Vec<String> {
        let mut lines = Vec::new();
        for answer in answers {
            nervix_primitives::task::consume_budget().await;
            let (mut stream, _) = listener.accept().await.expect("the poll connects");
            let mut request = tokio::io::BufReader::new(&mut stream);
            let mut request_line = String::new();
            let mut line = String::new();
            loop {
                line.clear();
                let read = request
                    .read_line(&mut line)
                    .await
                    .expect("the request head is readable");
                assert!(read > 0, "the request ends with a complete head");
                if request_line.is_empty() {
                    request_line = line.trim_end().to_string();
                }
                if line == "\r\n" {
                    break;
                }
            }
            drop(request);
            stream
                .write_all(answer)
                .await
                .expect("the answer is writable");
            lines.push(request_line);
        }
        lines
    }

    /// The plan of a polling ingestor of `endpoint` whose client declares `follow_redirects` as
    /// given.
    fn polling_plan(endpoint: String, follow_redirects: &str) -> HttpRequestIngestorPlan {
        let config = vec![
            ClientConfigEntry {
                key: "endpoint".to_string(),
                value: endpoint,
            },
            ClientConfigEntry {
                key: "timeout_ms".to_string(),
                value: "5000".to_string(),
            },
            ClientConfigEntry {
                key: "follow_redirects".to_string(),
                value: follow_redirects.to_string(),
            },
        ];
        HttpRequestIngestorPlan {
            config,
            method: "GET".to_string(),
            headers: vec![HttpRequestHeader {
                name: "x-tenant".to_string(),
                value: HttpRequestHeaderValue::Literal("north".to_string()),
            }],
            header_limits: nervix_models::HttpHeaderLimits::default(),
            max_body_size: "1KiB".parse().expect("a byte size"),
        }
    }

    /// A polling ingestor of `endpoint` whose client declares `follow_redirects` as given, opened
    /// on a node that provides its resolver.
    async fn ingestor(endpoint: String, follow_redirects: &str) -> HttpRequestIngestor {
        let plan = polling_plan(endpoint, follow_redirects);
        let dns = nervix_dns::DnsResolver::load(
            nervix_dns::DnsConfiguration::system(),
            nervix_dns::DnsSettings::default(),
        )
        .await
        .expect("the host resolver configuration loads in tests");
        let host = nervix_connector_fake::FakeIngestorHost::default()
            .with_dns(dns)
            .host();
        HttpRequestIngestor::open(plan, &host, 0)
            .await
            .expect("a valid polling plan opens")
    }

    #[nervix_primitives::test]
    async fn an_ingestor_on_a_node_without_its_resolver_fails_to_open_and_names_the_resolver() {
        let plan = polling_plan("http://127.0.0.1:9/events".to_string(), "false");
        let opened = HttpRequestIngestor::open(
            plan,
            &nervix_connector_fake::FakeIngestorHost::default().host(),
            0,
        )
        .await;
        let Err(error) = opened else {
            panic!("an ingestor that dials by name needs its node's resolver");
        };

        assert_eq!(
            *error.current_context(),
            IngestorError::Open { connector: HTTP }
        );
        assert_eq!(
            error.downcast_ref::<nervix_connector::HostServiceError>(),
            Some(&nervix_connector::HostServiceError::DnsNotInstalled)
        );
    }

    #[nervix_primitives::test]
    async fn a_poll_follows_a_redirect_on_its_origin_only_when_its_client_opts_in() {
        let listener =
            nervix_primitives::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
                .await
                .expect("a loopback listener binds");
        let origin = listener.local_addr().expect("the listener has an address");
        let served = nervix_primitives::task::spawn(answer_requests(
            listener,
            vec![
                b"HTTP/1.1 302 Found\r\nLocation: /moved?page=2\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}",
                b"HTTP/1.1 302 Found\r\nLocation: /moved?page=2\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            ],
        ));
        let following = ingestor(format!("http://{origin}/events"), "true").await;
        let response = following.send().await.expect("the redirect is followed");
        assert_eq!(response.status(), StatusCode::OK);
        drop(response);
        let refusing = ingestor(format!("http://{origin}/events"), "false").await;
        let response = refusing.send().await.expect("the redirect is the answer");
        assert_eq!(response.status(), StatusCode::FOUND);
        drop(response);
        assert_eq!(
            served.await.expect("the origin answered every request"),
            vec![
                "GET /events HTTP/1.1".to_string(),
                "GET /moved?page=2 HTTP/1.1".to_string(),
                "GET /events HTTP/1.1".to_string(),
            ]
        );
    }

    #[nervix_primitives::test]
    async fn a_redirect_off_the_poll_origin_is_its_answer() {
        let listener =
            nervix_primitives::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
                .await
                .expect("a loopback listener binds");
        let origin = listener.local_addr().expect("the listener has an address");
        let served = nervix_primitives::task::spawn(answer_requests(
            listener,
            vec![
                b"HTTP/1.1 307 Temporary Redirect\r\nLocation: http://other.invalid/moved\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            ],
        ));
        let following = ingestor(format!("http://{origin}/events"), "true").await;
        let response = following.send().await.expect("the redirect is the answer");
        assert_eq!(response.status(), StatusCode::TEMPORARY_REDIRECT);
        assert_eq!(
            served.await.expect("the origin answered its request"),
            vec!["GET /events HTTP/1.1".to_string()]
        );
    }

    /// A client secret reaches the wire as the value its resolved key holds, beside literals, and
    /// nothing that renders the request can print it.
    #[test]
    fn a_client_secret_header_sends_its_resolved_value_and_renders_as_sensitive() {
        let config = vec![ClientConfigEntry {
            key: "secret.api_token".to_string(),
            value: "Bearer fixture-token".to_string(),
        }];
        let headers = HttpRequestIngestor::request_headers(
            &[
                HttpRequestHeader {
                    name: "accept".to_string(),
                    value: HttpRequestHeaderValue::Literal("application/json".to_string()),
                },
                HttpRequestHeader {
                    name: "authorization".to_string(),
                    value: HttpRequestHeaderValue::ClientSecret("secret.api_token".to_string()),
                },
            ],
            &config,
            nervix_models::HttpHeaderLimits::default(),
        )
        .expect("both fields are valid");

        assert_eq!(headers["accept"], "application/json");
        assert!(!headers["accept"].is_sensitive());
        assert_eq!(headers["authorization"], "Bearer fixture-token");
        assert!(headers["authorization"].is_sensitive());
        assert!(!format!("{headers:?}").contains("fixture-token"));
    }

    /// The host's captured caps apply to complete fields after resolving client-secret values.
    #[test]
    fn resolved_polling_headers_obey_the_captured_parameter_caps() {
        use nervix_models::{
            ClusterParameterChange, ClusterParameterUpdates, ClusterParameterValues,
        };

        let value = "unpublished-credential";
        let config = vec![ClientConfigEntry {
            key: "secret.payload".to_string(),
            value: value.to_string(),
        }];
        let bytes = u64::try_from("x-key".len() + value.len()).expect("fixture fits");
        let policy = |maximum| {
            let changes = ClusterParameterUpdates::try_from(vec![
                ClusterParameterChange::HttpHeaderBytes(maximum),
                ClusterParameterChange::HttpHeaderFields(1),
            ])
            .expect("distinct settings");
            ClusterParameterValues::default()
                .changed(&changes)
                .expect("positive limits")
                .http_header_limits()
        };
        for source in [
            HttpRequestHeaderValue::Literal(value.to_string()),
            HttpRequestHeaderValue::ClientSecret("secret.payload".to_string()),
        ] {
            let declared = [HttpRequestHeader {
                name: "x-key".to_string(),
                value: source,
            }];
            HttpRequestIngestor::request_headers(&declared, &config, policy(bytes))
                .expect("the complete field fits exactly");
            let error = HttpRequestIngestor::request_headers(&declared, &config, policy(bytes - 1))
                .expect_err("the resolved value exceeds the captured byte cap");
            assert!(matches!(
                error.current_context(),
                HttpRequestIngestorError::InvalidHeader
            ));
            assert!(!format!("{error:?}").contains(value));
        }
    }

    /// `CREATE` admits a UTF-8 header value, literal or secret, so open sends its bytes unchanged.
    #[test]
    fn a_utf8_header_value_the_registry_admits_opens() {
        let config = vec![ClientConfigEntry {
            key: "secret.city".to_string(),
            value: "Zürich".to_string(),
        }];
        let headers = HttpRequestIngestor::request_headers(
            &[
                HttpRequestHeader {
                    name: "x-literal-city".to_string(),
                    value: HttpRequestHeaderValue::Literal("Zürich".to_string()),
                },
                HttpRequestHeader {
                    name: "x-secret-city".to_string(),
                    value: HttpRequestHeaderValue::ClientSecret("secret.city".to_string()),
                },
            ],
            &config,
            nervix_models::HttpHeaderLimits::default(),
        )
        .expect("the registry admits both values");

        assert_eq!(headers["x-literal-city"].as_bytes(), "Zürich".as_bytes());
        assert_eq!(headers["x-secret-city"].as_bytes(), "Zürich".as_bytes());
    }

    /// What a template-bearing secret renders to is known only at open, and a value that cannot be
    /// a header is refused there without being quoted.
    #[test]
    fn a_client_secret_a_header_cannot_carry_is_refused_without_being_quoted() {
        let config = vec![ClientConfigEntry {
            key: "secret.api_token".to_string(),
            value: "fixture\ntoken".to_string(),
        }];
        let declared = [HttpRequestHeader {
            name: "authorization".to_string(),
            value: HttpRequestHeaderValue::ClientSecret("secret.api_token".to_string()),
        }];
        let error = HttpRequestIngestor::request_headers(
            &declared,
            &config,
            nervix_models::HttpHeaderLimits::default(),
        )
        .expect_err("a line break cannot be a header value");
        assert!(matches!(
            error.current_context(),
            HttpRequestIngestorError::InvalidHeader
        ));
        assert!(!format!("{error:?}").contains("fixture"));
    }

    /// The registry refuses a reference its client does not hold, so a plan that names one is a
    /// failure at open rather than a request without its credential.
    #[test]
    fn a_client_secret_the_resolved_config_lacks_is_refused() {
        let declared = [HttpRequestHeader {
            name: "authorization".to_string(),
            value: HttpRequestHeaderValue::ClientSecret("secret.api_token".to_string()),
        }];
        let error = HttpRequestIngestor::request_headers(
            &declared,
            &[],
            nervix_models::HttpHeaderLimits::default(),
        )
        .expect_err("the configuration holds no such key");
        assert!(matches!(
            error.current_context(),
            HttpRequestIngestorError::InvalidHeader
        ));
    }

    #[test]
    fn an_endpoint_that_is_not_a_url_is_refused_without_being_quoted() {
        let error = HttpRequestIngestor::endpoint_url("not a url?token=secret")
            .expect_err("a relative reference is not an endpoint");
        assert!(matches!(
            error.current_context(),
            HttpRequestIngestorError::InvalidEndpoint
        ));
        assert!(!format!("{error:?}").contains("secret"));
    }

    async fn response_from_wire(wire: &'static [u8]) -> reqwest::Response {
        let listener =
            nervix_primitives::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
                .await
                .expect("loopback listener");
        let address = listener.local_addr().expect("listener address");
        let server = nervix_primitives::task::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("request connection");
            let mut request = tokio::io::BufReader::new(&mut stream);
            let mut line = Vec::new();
            loop {
                line.clear();
                assert!(
                    request
                        .read_until(b'\n', &mut line)
                        .await
                        .expect("request line")
                        > 0,
                    "request ends with an HTTP head"
                );
                if line == b"\r\n" {
                    break;
                }
            }
            drop(request);
            stream.write_all(wire).await.expect("response bytes");
        });
        let response = reqwest::Client::builder()
            .no_proxy()
            .build()
            .expect("test client")
            .get(format!("http://{address}/"))
            .send()
            .await
            .expect("response headers");
        server.await.expect("response server");
        response
    }

    #[nervix_primitives::test]
    async fn response_body_limit_checks_both_declared_and_streamed_lengths() {
        let limit = "4B".parse().expect("body limit");
        for wire in [
            &b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello"[..],
            &b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n0\r\n\r\n"[..],
        ] {
            let response = response_from_wire(wire).await;
            let error = HttpRequestIngestor::bounded_body(response, limit)
                .await
                .expect_err("five bytes exceed the four-byte limit");
            assert!(matches!(
                error.current_context(),
                HttpRequestIngestorError::ResponseTooLarge { limit: found } if *found == limit
            ));
        }
        let response =
            response_from_wire(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nbody").await;
        assert_eq!(
            HttpRequestIngestor::bounded_body(response, limit)
                .await
                .expect("body at the bound"),
            b"body"
        );
    }
}
