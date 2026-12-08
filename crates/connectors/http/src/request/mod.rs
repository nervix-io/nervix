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
use bytes::Bytes;
pub use emitter::{HttpRequestEmitter, HttpRequestEmitterConfig};
use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector::{
    ArrivingIngestMetadata, ArrivingPollMessage, BackoffHint, ClientConfigError,
    ClientConfigResult, ConfiguredDeadline, HttpClientConfig, IngestorConnector, IngestorError,
    IngestorHost, IngestorPoll, IngestorPollAnswer, IngestorPollBody, IngestorPollMessage,
    IngestorResult, PacedIngestorConnector, RetainedIngestHeaders, RetainedIngestMetadata,
    RetainedIngestMetadataValue, client_config_value, physical_time::actual_utc_now,
};
use nervix_dns::{LookupShare, OperationBudget};
use nervix_models::{
    ClientConfigEntry, ConnectorKind, HttpRequestHeader, HttpRequestHeaderValue, PayloadSizeLimit,
    Timestamp,
};
use nervix_primitives::time::Instant;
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
    pub response: HttpPollResponse,
}

/// How a poll reads its response body, as the ingestor's codec reads it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HttpPollResponse {
    /// The codec reads the body whole: the poll reads all of it, at most `max_body_size` bytes,
    /// within the request's `timeout_ms`.
    Whole { max_body_size: PayloadSizeLimit },
    /// The codec reads the body value by value as it arrives: the poll answers with the body as
    /// soon as the final response head arrived within `timeout_ms`, and the host reads the body
    /// to its end, each wait for its next bytes bounded by the client's `idle_timeout_ms`.
    ValueByValue,
}

/// How an opened ingestor reads each response, with the deadlines that reading takes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ResponseReading {
    /// The whole body, at most `max_body_size` bytes, before the poll answers.
    Whole { max_body_size: PayloadSizeLimit },
    /// The body as it arrives: `head` bounds the wait for the final response head, and `idle`
    /// each wait for the body's next bytes.
    Arriving {
        head: ConfiguredDeadline,
        idle: ConfiguredDeadline,
    },
}

pub struct HttpRequestIngestor {
    client: HttpClient,
    endpoint: Url,
    method: Method,
    headers: HeaderMap,
    reading: ResponseReading,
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

/// The wait the client's `timeout_ms` bounds for a response read as it arrives.
const FINAL_HEAD: &str = "receiving the final response head";
/// The wait the client's `idle_timeout_ms` bounds while a response arrives.
const NEXT_BODY_BYTES: &str = "waiting for the next bytes of the response body";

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
        let reading = Self::reading(&plan.config, plan.response)
            .change_context(IngestorError::Open { connector: HTTP })?;
        let dns = host
            .dns()
            .change_context(IngestorError::Open { connector: HTTP })?;
        let tls_policy = host.tls_policy();
        let client_config = HttpClientConfig::new(
            &plan.config,
            ConnectorKind::Http.keyword(),
            &dns,
            &tls_policy,
        );
        // A body read as it arrives may go on for as long as its peer keeps sending, so its
        // client takes no deadline for the whole exchange: the poll bounds each wait itself.
        let client = match reading {
            ResponseReading::Whole { .. } => client_config.build(),
            ResponseReading::Arriving { .. } => client_config.build_for_arriving_bodies(),
        }
        .change_context(IngestorError::Open { connector: HTTP })?;
        Ok(Self {
            client,
            endpoint,
            method,
            headers,
            reading,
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
                answer: IngestorPollAnswer::Messages(Vec::new()),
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
        let values = Self::poll_metadata_values(status, scheduled_at);
        let answer = match self.reading {
            ResponseReading::Whole { max_body_size } => {
                let payload = Self::bounded_body(response, max_body_size)
                    .await
                    .change_context(IngestorError::Read { connector: HTTP })?;
                let metadata = RetainedIngestMetadata::from_values(payload.len(), values);
                IngestorPollAnswer::Messages(vec![IngestorPollMessage {
                    payload,
                    headers,
                    metadata,
                }])
            }
            ResponseReading::Arriving { idle, .. } => {
                IngestorPollAnswer::Arriving(ArrivingPollMessage {
                    headers,
                    metadata: ArrivingIngestMetadata::from_values(values),
                    body: Box::new(ArrivingResponseBody {
                        response,
                        idle,
                        silent_for: Duration::ZERO,
                    }),
                })
            }
        };
        Ok(IngestorPoll {
            answer,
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

    /// The metadata values HTTP REQUEST declares for one answered poll, in its order: the response
    /// status, then the poll's scheduled instant.
    fn poll_metadata_values(
        status: u16,
        scheduled_at: Timestamp,
    ) -> Vec<RetainedIngestMetadataValue> {
        vec![
            RetainedIngestMetadataValue::U16(status),
            RetainedIngestMetadataValue::Datetime(scheduled_at),
        ]
    }

    /// How an ingestor opened with `config` reads each response, as its plan says. A body read as
    /// it arrives requires the client's `idle_timeout_ms`, which the registry already holds every
    /// such ingestor's client to.
    fn reading(
        config: &[ClientConfigEntry],
        response: HttpPollResponse,
    ) -> ClientConfigResult<ResponseReading> {
        match response {
            HttpPollResponse::Whole { max_body_size } => {
                Ok(ResponseReading::Whole { max_body_size })
            }
            HttpPollResponse::ValueByValue => {
                let head = ConfiguredDeadline::timeout(config)?.ok_or_else(|| {
                    Report::new(ClientConfigError::MissingRequired {
                        connector: ConnectorKind::Http,
                        key: nervix_models::DeadlineKey::Timeout.key().to_string(),
                    })
                })?;
                let idle = ConfiguredDeadline::idle(config)?.ok_or_else(|| {
                    Report::new(ClientConfigError::MissingRequired {
                        connector: ConnectorKind::Http,
                        key: nervix_models::DeadlineKey::IdleTimeout.key().to_string(),
                    })
                })?;
                Ok(ResponseReading::Arriving { head, idle })
            }
        }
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
    ///
    /// For a body read whole, the deadline covers each response's body too, which reqwest reads
    /// before the poll answers. For a body read as it arrives it ends with the final response head,
    /// and the host reads the body under the client's `idle_timeout_ms`.
    async fn send(&self) -> Result<reqwest::Response, Report<HttpRequestIngestorError>> {
        let deadline = OperationBudget::start(self.timeout, LookupShare::Whole);
        let mut url = Cow::Borrowed(&self.endpoint);
        let mut followed = 0_usize;
        loop {
            nervix_primitives::task::consume_budget().await;
            let request = self
                .client
                .request(self.method.clone(), url.as_ref().clone())
                .headers(self.headers.clone());
            let sent = match self.reading {
                ResponseReading::Whole { .. } => request.timeout(deadline.remaining()).send().await,
                ResponseReading::Arriving { head, .. } => {
                    let sent =
                        nervix_primitives::time::timeout(deadline.remaining(), request.send())
                            .await;
                    let Ok(sent) = sent else {
                        return Err(Report::new(head.elapsed(FINAL_HEAD))
                            .change_context(HttpRequestIngestorError::Request));
                    };
                    sent
                }
            };
            let response = sent.map_err(|source| {
                Report::new(source.without_url()).change_context(HttpRequestIngestorError::Request)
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

/// The body of a poll's final response, which the host reads as it arrives.
struct ArrivingResponseBody {
    response: reqwest::Response,
    /// The client's `idle_timeout_ms`: how long the body may be silent while the host waits for it.
    idle: ConfiguredDeadline,
    /// How long the body has been silent since its last bytes, counted only while the host waited.
    silent_for: Duration,
}

#[async_trait]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "the host reads a polled response's body for as long as it arrives"
    )
)]
impl IngestorPollBody for ArrivingResponseBody {
    async fn next_bytes(&mut self) -> IngestorResult<Option<Bytes>> {
        let Self {
            response,
            idle,
            silent_for,
        } = self;
        // What is left of the silence the body may keep: the waits before this one, which the host
        // stopped awaiting before bytes arrived, already spent part of it. Spent in full, it is
        // zero, and the wait ends at once.
        let left = nervix_primitives::expect_lint!(
            nervix::clamped_arithmetic,
            "what is left of a silence the body already spent in full is nothing, so the next \
             wait ends at once",
            idle.bound().saturating_sub(*silent_for)
        );
        let mut silence = SilenceWait::start(silent_for);
        let read = nervix_primitives::time::timeout(left, response.chunk()).await;
        let Ok(read) = read else {
            return Err(Report::new(idle.elapsed(NEXT_BODY_BYTES))
                .change_context(HttpRequestIngestorError::ResponseBody)
                .change_context(IngestorError::Read { connector: HTTP }));
        };
        let chunk = read.map_err(|source| {
            Report::new(source.without_url())
                .change_context(HttpRequestIngestorError::ResponseBody)
                .change_context(IngestorError::Read { connector: HTTP })
        })?;
        silence.heard();
        Ok(chunk)
    }
}

/// One wait for the next bytes of a body, which counts its time as silence of the body unless
/// bytes end it, even when the host stops awaiting it first.
struct SilenceWait<'a> {
    silent_for: &'a mut Duration,
    started: Option<Instant>,
}

impl<'a> SilenceWait<'a> {
    fn start(silent_for: &'a mut Duration) -> Self {
        Self {
            silent_for,
            started: Some(Instant::now()),
        }
    }

    /// The body answered: its silence starts again from nothing.
    fn heard(&mut self) {
        self.started = None;
        *self.silent_for = Duration::ZERO;
    }
}

impl Drop for SilenceWait<'_> {
    fn drop(&mut self) {
        let Some(started) = self.started else {
            return;
        };
        // Saturating: the silence a body kept never matters beyond its whole idle deadline, which
        // a later wait then finds spent.
        *self.silent_for = nervix_primitives::expect_lint!(
            nervix::clamped_arithmetic,
            "silence past the whole idle deadline matters no more, as a later wait finds it spent",
            self.silent_for.saturating_add(started.elapsed())
        );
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
        let metadata = RetainedIngestMetadata::from_values(
            29,
            HttpRequestIngestor::poll_metadata_values(206, scheduled_at),
        );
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
            response: HttpPollResponse::Whole {
                max_body_size: "1KiB".parse().expect("a byte size"),
            },
        }
    }

    /// A polling ingestor of `endpoint` whose client declares `follow_redirects` as given, opened
    /// on a node that provides its resolver.
    async fn ingestor(endpoint: String, follow_redirects: &str) -> HttpRequestIngestor {
        opened(polling_plan(endpoint, follow_redirects)).await
    }

    /// The plan of a polling ingestor of `endpoint` whose codec reads each answer value by value,
    /// with each silence of an answer bounded by `idle_timeout_ms`.
    fn arriving_plan(endpoint: String, idle_timeout_ms: &str) -> HttpRequestIngestorPlan {
        let mut plan = polling_plan(endpoint, "false");
        plan.config.push(ClientConfigEntry {
            key: "idle_timeout_ms".to_string(),
            value: idle_timeout_ms.to_string(),
        });
        plan.response = HttpPollResponse::ValueByValue;
        plan
    }

    /// `plan`'s ingestor, opened on a node that provides its resolver.
    async fn opened(plan: HttpRequestIngestorPlan) -> HttpRequestIngestor {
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

    /// Answers one request on `listener` with a chunked `200` whose first part is `first`, and,
    /// once `release` resolves, with `rest` and the end of the body. A `release` whose sender is
    /// gone closes the connection mid-body instead.
    async fn answer_in_parts(
        listener: nervix_primitives::net::TcpListener,
        first: &'static [u8],
        release: nervix_primitives::sync::oneshot::Receiver<()>,
        rest: &'static [u8],
    ) {
        let (mut stream, _) = listener.accept().await.expect("the poll connects");
        let mut request = tokio::io::BufReader::new(&mut stream);
        let mut line = String::new();
        loop {
            line.clear();
            let read = request
                .read_line(&mut line)
                .await
                .expect("the request head is readable");
            assert!(read > 0, "the request ends with a complete head");
            if line == "\r\n" {
                break;
            }
        }
        drop(request);
        let head = format!(
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n{:x}\r\n",
            first.len()
        );
        stream
            .write_all(head.as_bytes())
            .await
            .expect("the answer's head is writable");
        stream
            .write_all(first)
            .await
            .expect("the first part is writable");
        stream
            .write_all(b"\r\n")
            .await
            .expect("the first part ends");
        stream.flush().await.expect("the first part is sent");
        if release.await.is_err() {
            return;
        }
        let tail = format!("{:x}\r\n", rest.len());
        stream
            .write_all(tail.as_bytes())
            .await
            .expect("the last part is writable");
        stream
            .write_all(rest)
            .await
            .expect("the last part is writable");
        stream
            .write_all(b"\r\n0\r\n\r\n")
            .await
            .expect("the body's end is writable");
    }

    /// Polls `endpoint` through an ingestor whose codec reads each answer value by value, and
    /// returns the answer's body, which is still arriving.
    async fn arriving_body(endpoint: String, idle_timeout_ms: &str) -> Box<dyn IngestorPollBody> {
        let mut ingestor = opened(arriving_plan(endpoint, idle_timeout_ms)).await;
        let host = nervix_connector_fake::FakeIngestorHost::default().host();
        let poll = ingestor
            .poll(&host, Timestamp::from_unix_nanos(1))
            .await
            .expect("the answer's head arrives");
        let IngestorPollAnswer::Arriving(answer) = poll.answer else {
            panic!("an answer read value by value arrives as it is read");
        };
        answer.body
    }

    #[nervix_primitives::test]
    async fn an_answer_read_value_by_value_returns_at_its_head_and_arrives_part_by_part() {
        let listener =
            nervix_primitives::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
                .await
                .expect("a loopback listener binds");
        let origin = listener.local_addr().expect("the listener has an address");
        let (release, released) = nervix_primitives::sync::oneshot::channel();
        let served = nervix_primitives::task::spawn(answer_in_parts(
            listener,
            b"{\"id\":1}\n",
            released,
            b"{\"id\":2}\n",
        ));

        let mut body = arriving_body(format!("http://{origin}/events"), "5000").await;
        let first = body
            .next_bytes()
            .await
            .expect("the first part arrives")
            .expect("the body goes on");
        assert_eq!(&first[..], b"{\"id\":1}\n");
        release.send(()).expect("the server waits for its release");
        let mut rest = Vec::new();
        while let Some(part) = body.next_bytes().await.expect("the rest arrives") {
            rest.extend_from_slice(&part);
        }
        assert_eq!(rest, b"{\"id\":2}\n");
        served.await.expect("the server answered");
    }

    #[nervix_primitives::test]
    async fn an_arriving_body_fails_once_silent_for_idle_timeout_ms_while_awaited() {
        let listener =
            nervix_primitives::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
                .await
                .expect("a loopback listener binds");
        let origin = listener.local_addr().expect("the listener has an address");
        let (release, released) = nervix_primitives::sync::oneshot::channel::<()>();
        let served = nervix_primitives::task::spawn(answer_in_parts(
            listener,
            b"{\"id\":1}\n",
            released,
            b"",
        ));
        let idle = Duration::from_millis(1000);

        let mut body = arriving_body(format!("http://{origin}/events"), "1000").await;
        body.next_bytes()
            .await
            .expect("the first part arrives")
            .expect("the body goes on");
        // Time the host spends not reading is no silence of the body.
        nervix_primitives::time::sleep(idle * 2).await;
        // A wait the host gives up early counts its time, so the next one finds the rest left.
        let cancelled = nervix_primitives::time::timeout(idle / 2, body.next_bytes()).await;
        assert!(cancelled.is_err(), "the body is silent");
        let started = Instant::now();
        let failed = body
            .next_bytes()
            .await
            .expect_err("the body stays silent past idle_timeout_ms");
        let waited = started.elapsed();
        assert!(
            waited >= idle / 4,
            "the time the host did not read never counted: failed after {waited:?}"
        );
        assert!(
            waited < idle,
            "the cancelled wait counted toward the silence: failed after {waited:?}"
        );
        assert_eq!(
            *failed.current_context(),
            IngestorError::Read { connector: HTTP }
        );
        let message = format!("{failed:#}");
        assert!(
            message.contains(NEXT_BODY_BYTES) && message.contains("idle_timeout_ms"),
            "{message}"
        );
        drop(release);
        served.await.expect("the server stopped answering");
    }

    #[nervix_primitives::test]
    async fn a_poll_read_value_by_value_needs_its_clients_idle_timeout_ms() {
        let mut plan = polling_plan("http://127.0.0.1:9/events".to_string(), "false");
        plan.response = HttpPollResponse::ValueByValue;
        let dns = nervix_dns::DnsResolver::load(
            nervix_dns::DnsConfiguration::system(),
            nervix_dns::DnsSettings::default(),
        )
        .await
        .expect("the host resolver configuration loads in tests");
        let host = nervix_connector_fake::FakeIngestorHost::default()
            .with_dns(dns)
            .host();
        let Err(error) = HttpRequestIngestor::open(plan, &host, 0).await else {
            panic!("an answer read value by value needs a bound on each silence");
        };
        assert!(
            matches!(
                error.downcast_ref::<ClientConfigError>(),
                Some(ClientConfigError::MissingRequired { key, .. }) if key == "idle_timeout_ms"
            ),
            "{error:?}"
        );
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
