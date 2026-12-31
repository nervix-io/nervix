//! The HTTP request ingestor, outbound request emitter and their shared request rules.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The paced ingestor's HTTP polling, response-body and response-header semantics,
//!   redirect handling, back-off hints and ingestor-boundary arrival observation; the emitter's
//!   physical request and per-request outcome; and the declared headers, client-transport rules and
//!   response arms both entities use.
//! - **Depends on.** The connector host handles and shared HTTP client settings, the vocabulary's
//!   connector name, typed plans and request fields, the node DNS resolver's operation budget, the
//!   JAQ engine and bounded executor the arms' programs run through, Reqwest for ingestor polling,
//!   and Hyper, Tokio and rustls for outbound emission.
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
        executor,
        tls_policy,
        reason = "the HTTP request ingestor dials through its node's resolver under the node's \
                  outward TLS policy, runs its response arms' programs on the node's bounded \
                  executor and reports the response allocations it owns"
    )
)]

mod arms;
mod emitter;
mod headers;
mod transport;

use std::{borrow::Cow, time::Duration};

use async_trait::async_trait;
use bytes::Bytes;
pub use emitter::{HttpRequestEmitter, HttpRequestEmitterConfig, HttpRequestHead};
use error_stack::{Report, ResultExt as _};
use meticulous::OptionExt as _;
use nervix_connector::{
    ArrivingIngestMetadata, ArrivingPollMessage, BackoffHint, BodyChunk, BoundedBody,
    ClientConfigError, ClientConfigKey, ClientConfigReader, ClientConfigReaderExt as _,
    ClientConfigResult, ConfiguredDeadline, ConnectorDeclarations, ConnectorDefinedNames, HeldLine,
    HttpClientConfig, IngestorConnector, IngestorError, IngestorHost, IngestorPoll,
    IngestorPollAnswer, IngestorPollBody, IngestorPollMessage, IngestorResult,
    PacedIngestorConnector, ReadBody, RefusedPollAnswer, RetainedIngestHeaders,
    RetainedIngestMetadata, RetainedIngestMetadataValue, physical_time::actual_utc_now,
};
use nervix_connector_http_declarations as http_decl;
use nervix_dns::{LookupShare, OperationBudget};
use nervix_models::{
    ClientConfigEntry, ConnectorKind, ExternalErrorCode, HTTP_RESPONSE_BODY, HttpRequestHeader,
    HttpResponseOutcome, HttpResponseRules, PayloadSizeLimit, RejectedErrorClass, Timestamp,
};
use nervix_primitives::time::Instant;
use nervix_recovery::Reported as _;
use reqwest::{
    Client as HttpClient, Method, StatusCode,
    header::{HeaderMap, LOCATION},
};
use thiserror::Error;
use url::Url;

use self::{
    arms::{ByStatus, ResponseArms, Verdict},
    headers::declared_headers,
    transport::{ClientTransport, RedirectAnswer, Redirects},
};

/// The connector both entities of this crate belong to, as the vocabulary declares it.
///
/// Every report and client setting of the crate names the connector by this kind, so no spelling
/// of it is written here a second time.
const HTTP: ConnectorKind = ConnectorKind::Http;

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
    /// The statement's `ON RESPONSE` arms, which give every answer its outcome, with the format
    /// those that test a body read it in.
    pub responses: HttpResponseRules,
}

/// How a poll reads its response body, as the ingestor's codec and arms read it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HttpPollResponse {
    /// The codec reads the body whole, or an arm tests it: the poll reads all of it, at most
    /// `max_body_size` bytes, within the request's `timeout_ms`.
    Whole { max_body_size: PayloadSizeLimit },
    /// The codec reads the body value by value as it arrives: the poll answers with the body as
    /// soon as the final response head arrived within `timeout_ms`, and the host reads the body
    /// to its end, each wait for its next bytes bounded by the client's `idle_timeout_ms`.
    /// `max_value_size` bounds each value, and the whole body of an answer the arms refuse.
    ValueByValue { max_value_size: PayloadSizeLimit },
}

impl HttpPollResponse {
    /// The most of an answer's body the poll reads whole: the whole response's bound, or, for a
    /// body read value by value, the bound of one value.
    fn whole_body_limit(self) -> PayloadSizeLimit {
        match self {
            Self::Whole { max_body_size } => max_body_size,
            Self::ValueByValue { max_value_size } => max_value_size,
        }
    }
}

/// How an opened ingestor reads each response, with the deadlines that reading takes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ResponseReading {
    /// The whole body before the poll answers.
    Whole,
    /// The body as it arrives: `head` bounds the wait for the final response head, and `idle`
    /// each wait for the body's next bytes.
    Arriving {
        head: ConfiguredDeadline,
        idle: ConfiguredDeadline,
    },
}

pub struct HttpRequestIngestor {
    client: HttpClient,
    buffer_memory: Option<HeldLine>,
    endpoint: Url,
    method: Method,
    headers: HeaderMap,
    reading: ResponseReading,
    /// What each answer means, as the statement's arms say.
    arms: ResponseArms,
    /// The most of a body the poll reads whole: to decode it, to test it, or to keep it as the
    /// payload of the error an answer the arms refuse raises.
    whole_body_limit: PayloadSizeLimit,
    /// How long a body read whole may stay silent, where the client says.
    idle: Option<ConfiguredDeadline>,
    /// The one deadline of a poll's request and the redirects it follows.
    timeout: Duration,
    redirects: Redirects,
}

#[derive(Debug, PartialEq, Eq, Error)]
pub enum HttpRequestIngestorError {
    /// The endpoint is not a URL. The value itself is never quoted: its path and query can carry
    /// what only the client should know.
    #[error("invalid HTTP endpoint")]
    InvalidEndpoint,
    /// A method HTTP's own type refuses, which the registry's rule already excludes.
    #[error("HTTP cannot send METHOD '{method}'")]
    InvalidMethod { method: String },
    #[error("failed to send {HTTP} ingestor request")]
    Request,
    #[error("{HTTP} ingestor returned status {status}")]
    ResponseStatus { status: StatusCode },
    /// An answer whose body states the service's own code, which the arm that judged it took. The
    /// service wrote it, so a character a status line cannot show is escaped.
    #[error(
        "{HTTP} ingestor returned status {status} and code '{}'",
        .code.as_str().escape_debug()
    )]
    ResponseCode {
        status: StatusCode,
        code: ExternalErrorCode,
    },
    #[error("failed to read {HTTP} ingestor response body")]
    ResponseBody,
    #[error("{HTTP} ingestor response exceeds MAX BODY SIZE {limit}")]
    ResponseTooLarge { limit: PayloadSizeLimit },
}

/// The wait the client's `timeout_ms` bounds for a response read as it arrives.
const FINAL_HEAD: &str = "receiving the final response head";
/// The wait the client's `idle_timeout_ms` bounds while a response arrives.
const NEXT_BODY_BYTES: &str = "waiting for the next bytes of the response body";

impl ConnectorDeclarations for HttpRequestIngestor {
    const DEFINED_NAMES: ConnectorDefinedNames = http_decl::HttpDeclarations::DEFINED_NAMES;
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
        let failed_open = IngestorError::Open {
            connector: HTTP.keyword(),
        };
        let reader = ClientConfigReader::for_connector::<http_decl::HttpDeclarations>(&plan.config);
        let endpoint = Self::endpoint_from_config(reader).change_context(failed_open)?;
        let endpoint = Self::endpoint_url(endpoint).change_context(failed_open)?;
        let method = Method::from_bytes(plan.method.as_bytes())
            .map_err(|source| {
                Report::new(source).change_context(HttpRequestIngestorError::InvalidMethod {
                    method: plan.method.clone(),
                })
            })
            .change_context(failed_open)?;
        let headers = declared_headers(&plan.headers, reader, plan.header_limits)
            .change_context(failed_open)?;
        let transport = ClientTransport::declared(reader).change_context(failed_open)?;
        let reading = Self::reading(reader, plan.response).change_context(failed_open)?;
        let idle = ConfiguredDeadline::idle(reader).change_context(failed_open)?;
        let whole_body_limit = plan.response.whole_body_limit();
        let dns = host.dns().change_context(failed_open)?;
        let arms = ResponseArms::open(plan.responses, Some(whole_body_limit), host.executor())
            .change_context(failed_open)?;
        let tls_policy = host.tls_policy();
        let client_config = HttpClientConfig::new(reader, HTTP.keyword(), &dns, &tls_policy)
            .with_proxy(&http_decl::PROXY);
        // A body read as it arrives may go on for as long as its peer keeps sending, so its
        // client takes no deadline for the whole exchange: the poll bounds each wait itself.
        let client = match reading {
            ResponseReading::Whole => client_config.build(),
            ResponseReading::Arriving { .. } => client_config.build_for_arriving_bodies(),
        }
        .change_context(failed_open)?;
        Ok(Self {
            client,
            buffer_memory: host.held_buffer_line(HTTP_RESPONSE_BODY),
            endpoint,
            method,
            headers,
            reading,
            arms,
            whole_body_limit,
            idle,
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
        let failed_read = IngestorError::Read {
            connector: HTTP.keyword(),
        };
        let response = self.send().await.change_context(failed_read)?;
        let answer = PollAnswer::of(&response, scheduled_at);
        let test = match self.arms.by_status(answer.status.as_u16()) {
            ByStatus::Decided(outcome) => {
                return self
                    .settled(
                        answer,
                        AnswerBody::Unread(response),
                        Verdict::by_status(outcome),
                    )
                    .await;
            }
            ByStatus::Undecided(test) => test,
        };
        let body = match self.whole_body(response).await {
            Ok(body) => body,
            Err(error) if error.current_context().is_oversized_body() => {
                return Ok(answer.over_limit(error));
            }
            Err(error) => return Err(error.change_context(failed_read)),
        };
        let judged = test.judge(body).await.change_context(failed_read)?;
        match judged.verdict {
            Ok(verdict) => {
                self.settled(answer, AnswerBody::Read(judged.body), verdict)
                    .await
            }
            Err(unreadable) => Ok(answer.unreadable(unreadable, judged.body)),
        }
    }
}

/// The head of a poll's final answer, with what the poll hands on of it.
struct PollAnswer {
    status: StatusCode,
    headers: RetainedIngestHeaders,
    dropped_header_values: usize,
    /// The values of the metadata HTTP REQUEST declares, in its order.
    metadata: Vec<RetainedIngestMetadataValue>,
    /// How long the answer's one valid `Retry-After` asks its poller to wait, from its arrival.
    backoff_hint: Option<BackoffHint>,
}

/// The body of a poll's final answer.
enum AnswerBody {
    /// Not read yet: the answer's status alone decided its outcome.
    Unread(reqwest::Response),
    /// Read whole for the arms that tested it.
    Read(ReadBody),
}

impl PollAnswer {
    /// The answer whose final head just arrived as `response`, to the poll due at `scheduled_at`.
    fn of(response: &reqwest::Response, scheduled_at: Timestamp) -> Self {
        let status = response.status();
        let (headers, dropped_header_values) =
            HttpRequestIngestor::retained_response_headers(response.headers());
        Self {
            status,
            headers,
            dropped_header_values,
            metadata: HttpRequestIngestor::poll_metadata_values(status.as_u16(), scheduled_at),
            backoff_hint: BackoffHint::retry_after(response.headers(), actual_utc_now()),
        }
    }

    /// The failure an answer the arms do not accept is: its status, and the service's own `code`
    /// where the arm that judged it took one from the body.
    fn failure(&self, code: Option<ExternalErrorCode>) -> Report<HttpRequestIngestorError> {
        let status = self.status;
        Report::new(match code {
            Some(code) => HttpRequestIngestorError::ResponseCode { status, code },
            None => HttpRequestIngestorError::ResponseStatus { status },
        })
    }

    /// The poll that took in nothing of this answer and raises an error of `class` on the
    /// ingestor's own arms, with `code`, or else the answer's status, as its code and what the poll
    /// kept of the body as its payload.
    fn refused(
        self,
        class: RejectedErrorClass,
        cause: Report<IngestorError>,
        code: Option<ExternalErrorCode>,
        payload: Option<ReadBody>,
    ) -> IngestorPoll {
        let payload = payload.map(|body| body.bytes);
        let bytes = match &payload {
            Some(body) => body.len(),
            None => 0,
        };
        let external_code = match code {
            Some(code) => Some(code),
            None => ExternalErrorCode::new(self.status.as_str()),
        };
        IngestorPoll {
            answer: IngestorPollAnswer::Refused(RefusedPollAnswer {
                class,
                cause,
                external_code,
                payload,
                headers: self.headers,
                metadata: RetainedIngestMetadata::from_values(bytes, self.metadata),
            }),
            undecodable: Vec::new(),
            dropped_header_values: self.dropped_header_values,
            observed_at: actual_utc_now(),
        }
    }

    /// The poll whose answer the arms have no room to read, as `oversized` says: a `limit` error
    /// with no payload, because none of the body was kept.
    fn over_limit(self, oversized: Report<HttpRequestIngestorError>) -> IngestorPoll {
        let cause = oversized.change_context(IngestorError::Unjudged {
            connector: HTTP.keyword(),
        });
        self.refused(RejectedErrorClass::Limit, cause, None, None)
    }

    /// The poll whose answer is not in the format its arms read, as `unreadable` says: a `codec`
    /// error with the body as its payload.
    fn unreadable(
        self,
        unreadable: Report<nervix_jaq::JaqFormatError>,
        body: ReadBody,
    ) -> IngestorPoll {
        let cause = unreadable.change_context(IngestorError::Unjudged {
            connector: HTTP.keyword(),
        });
        self.refused(RejectedErrorClass::Codec, cause, None, Some(body))
    }
}

impl HttpRequestIngestorError {
    /// Whether this is a body larger than the ingestor reads.
    fn is_oversized_body(&self) -> bool {
        matches!(self, Self::ResponseTooLarge { .. })
    }
}

impl HttpRequestIngestor {
    /// The poll `answer` answered, whose arms gave it `verdict`.
    async fn settled(
        &self,
        answer: PollAnswer,
        body: AnswerBody,
        verdict: Verdict,
    ) -> IngestorResult<IngestorPoll> {
        let class = match verdict.outcome {
            HttpResponseOutcome::Ok => return self.accepted(answer, body).await,
            HttpResponseOutcome::Retry => {
                let failure = answer
                    .failure(verdict.code)
                    .change_context(IngestorError::Read {
                        connector: HTTP.keyword(),
                    });
                // An endpoint asking for a wait states how long in its Retry-After; the host
                // decides when the next poll runs.
                return Err(match answer.backoff_hint {
                    Some(hint) => failure.attach(hint),
                    None => failure,
                });
            }
            HttpResponseOutcome::Misconfigured => {
                // A wrong setup is polled again on the host's retry cadence alone, whatever the
                // endpoint asks.
                return Err(answer.failure(verdict.code).change_context(
                    IngestorError::Misconfigured {
                        connector: HTTP.keyword(),
                    },
                ));
            }
            HttpResponseOutcome::Refused => RejectedErrorClass::Refused,
            HttpResponseOutcome::RefusedAsDestinationLimit => RejectedErrorClass::DestinationLimit,
        };
        let payload = match body {
            AnswerBody::Read(read) => Some(read),
            // A body the bound or the transport keeps from being read whole leaves the error
            // without a payload; the error itself still reaches the arms.
            AnswerBody::Unread(response) => match self.whole_body(response).await {
                Ok(body) => Some(body.into_read()),
                Err(error) => {
                    Err::<(), _>(error)
                        .reported("keeping a refused HTTP poll's body as its payload");
                    None
                }
            },
        };
        let cause = answer.failure(None).change_context(IngestorError::Refused {
            connector: HTTP.keyword(),
        });
        Ok(answer.refused(class, cause, verdict.code, payload))
    }

    /// The poll whose answer the arms call `OK`: its body is the ingestor's data, handed over whole
    /// or as it arrives, as the ingestor reads it.
    async fn accepted(&self, answer: PollAnswer, body: AnswerBody) -> IngestorResult<IngestorPoll> {
        // A 204 answer has no content, so it delivers nothing.
        if answer.status == StatusCode::NO_CONTENT {
            return Ok(IngestorPoll {
                answer: IngestorPollAnswer::Messages(Vec::new()),
                undecodable: Vec::new(),
                dropped_header_values: 0,
                observed_at: actual_utc_now(),
            });
        }
        // The body's count stays on the ingest line until the poll is answered.
        let read = match (body, self.reading) {
            (AnswerBody::Read(read), _) => read,
            (AnswerBody::Unread(response), ResponseReading::Whole) => {
                match self.whole_body(response).await {
                    Ok(body) => body.into_read(),
                    // Arms that test bodies bound every body they could have read alike, whichever
                    // arm accepted this answer.
                    Err(error)
                        if self.arms.read_bodies()
                            && error.current_context().is_oversized_body() =>
                    {
                        return Ok(answer.over_limit(error));
                    }
                    Err(error) => {
                        return Err(error.change_context(IngestorError::Read {
                            connector: HTTP.keyword(),
                        }));
                    }
                }
            }
            (AnswerBody::Unread(response), ResponseReading::Arriving { idle, .. }) => {
                return Ok(IngestorPoll {
                    answer: IngestorPollAnswer::Arriving(ArrivingPollMessage {
                        headers: answer.headers,
                        metadata: ArrivingIngestMetadata::from_values(answer.metadata),
                        body: Box::new(ArrivingResponseBody {
                            response,
                            idle,
                            silent_for: Duration::ZERO,
                        }),
                    }),
                    undecodable: Vec::new(),
                    dropped_header_values: answer.dropped_header_values,
                    observed_at: actual_utc_now(),
                });
            }
        };
        let metadata = RetainedIngestMetadata::from_values(read.bytes.len(), answer.metadata);
        Ok(IngestorPoll {
            answer: IngestorPollAnswer::Messages(vec![IngestorPollMessage {
                payload: read.bytes,
                headers: answer.headers,
                metadata,
            }]),
            undecodable: Vec::new(),
            dropped_header_values: answer.dropped_header_values,
            observed_at: actual_utc_now(),
        })
    }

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

    /// How an ingestor opened with `reader` reads each response, as its plan says. A body read as
    /// it arrives requires the client's `idle_timeout_ms`, which the registry already holds every
    /// such ingestor's client to.
    fn reading(
        reader: ClientConfigReader<'_>,
        response: HttpPollResponse,
    ) -> ClientConfigResult<ResponseReading> {
        match response {
            HttpPollResponse::Whole { .. } => Ok(ResponseReading::Whole),
            HttpPollResponse::ValueByValue { .. } => {
                let head = ConfiguredDeadline::timeout(reader)?.ok_or_else(|| {
                    Report::new(ClientConfigError::MissingRequired {
                        connector: HTTP,
                        key: ClientConfigKey::TIMEOUT.name.to_string(),
                    })
                })?;
                let idle = ConfiguredDeadline::idle(reader)?.ok_or_else(|| {
                    Report::new(ClientConfigError::MissingRequired {
                        connector: HTTP,
                        key: ClientConfigKey::IDLE_TIMEOUT.name.to_string(),
                    })
                })?;
                Ok(ResponseReading::Arriving { head, idle })
            }
        }
    }

    fn endpoint_from_config<'a>(reader: ClientConfigReader<'a>) -> ClientConfigResult<&'a str> {
        reader.required_config(&http_decl::ENDPOINT)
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
                ResponseReading::Whole => request.timeout(deadline.remaining()).send().await,
                ResponseReading::Arriving { head, .. } => {
                    let sent = nervix_primitives::declare_timer!(
                        deadline,
                        "Bounds the wait by the operation's deadline",
                        nervix_primitives::time::timeout(deadline.remaining(), request.send())
                    )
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

    /// The body of `response`, read whole only while it stays within the ingestor's bound, its
    /// allocation counted on the ingestor's held-memory line.
    ///
    /// A response that announces a longer body fails before any of it is read, and one that
    /// carries more than it announced, or announces nothing, fails at the first chunk that takes it
    /// past the bound. The body's allocation never passes the bound either, so a poll never holds
    /// more than its bound of it.
    ///
    /// Each wait for the body's next bytes lasts at most the client's `idle_timeout_ms`, where it
    /// sets one. An ingestor that reads its answers whole also bounds the read by what is left of
    /// `timeout_ms`; one that reads them as they arrive has only the idle deadline for a body it
    /// reads whole, and always sets it.
    async fn whole_body(
        &self,
        mut response: reqwest::Response,
    ) -> Result<BoundedBody, Report<HttpRequestIngestorError>> {
        let limit = self.whole_body_limit;
        let limit_bytes = limit.bytes().get();
        if response
            .content_length()
            .is_some_and(|size| size > limit_bytes)
        {
            return Err(Report::new(HttpRequestIngestorError::ResponseTooLarge {
                limit,
            }));
        }
        let mut body = BoundedBody::empty(limit_bytes, self.buffer_memory.as_ref());
        loop {
            nervix_primitives::task::consume_budget().await;
            let Some(chunk) = self.next_chunk(&mut response).await? else {
                return Ok(body);
            };
            match body.take(&chunk) {
                BodyChunk::Taken => {}
                BodyChunk::PastBound => {
                    return Err(Report::new(HttpRequestIngestorError::ResponseTooLarge {
                        limit,
                    }));
                }
            }
        }
    }

    /// The next bytes of a body read whole, or `None` at its end, waited for at most the client's
    /// `idle_timeout_ms`, where it sets one.
    async fn next_chunk(
        &self,
        response: &mut reqwest::Response,
    ) -> Result<Option<Bytes>, Report<HttpRequestIngestorError>> {
        let read = match self.idle {
            None => response.chunk().await,
            Some(idle) => {
                let waited = nervix_primitives::declare_timer!(
                    deadline,
                    "Bounds the wait by the operation's deadline",
                    nervix_primitives::time::timeout(idle.bound(), response.chunk())
                )
                .await;
                let Ok(read) = waited else {
                    return Err(Report::new(idle.elapsed(NEXT_BODY_BYTES))
                        .change_context(HttpRequestIngestorError::ResponseBody));
                };
                read
            }
        };
        read.map_err(|source| {
            Report::new(source.without_url()).change_context(HttpRequestIngestorError::ResponseBody)
        })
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
        let read = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            nervix_primitives::time::timeout(left, response.chunk())
        )
        .await;
        let Ok(read) = read else {
            return Err(Report::new(idle.elapsed(NEXT_BODY_BYTES))
                .change_context(HttpRequestIngestorError::ResponseBody)
                .change_context(IngestorError::Read {
                    connector: HTTP.keyword(),
                }));
        };
        let chunk = read.map_err(|source| {
            Report::new(source.without_url())
                .change_context(HttpRequestIngestorError::ResponseBody)
                .change_context(IngestorError::Read {
                    connector: HTTP.keyword(),
                })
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
    mod bodies;

    use meticulous::ResultExt as _;
    use nervix_connector::IngestMessageHeaders as _;
    use nervix_models::{HttpRequestHeaderValue, HttpResponseArm, HttpStatusPattern};
    use reqwest::header::{HeaderName, HeaderValue};
    use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _};

    use super::*;

    /// The connector the crate's reports name is the one each of its entities declares.
    #[test]
    fn both_entities_belong_to_the_connector_the_crate_names() {
        assert_eq!(HttpRequestIngestor::KIND.connector(), HTTP);
        assert_eq!(HttpRequestEmitter::KIND.connector(), HTTP);
        assert_eq!(HTTP.keyword(), "HTTP");
    }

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
        use nervix_models::{HttpIngestorEntity, IngestorEntityCapabilities, IngestorEntityKind};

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
        let declared =
            IngestorEntityCapabilities::of(IngestorEntityKind::Http(HttpIngestorEntity::Request))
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
        let reader = ClientConfigReader::for_connector::<http_decl::HttpDeclarations>(&config);
        assert_eq!(
            HttpRequestIngestor::endpoint_from_config(reader).expect("endpoint"),
            "https://example.com/api"
        );
        let empty = ClientConfigReader::for_connector::<http_decl::HttpDeclarations>(&[]);
        assert!(
            HttpRequestIngestor::endpoint_from_config(empty)
                .expect_err("missing HTTP endpoint")
                .to_string()
                .contains("missing HTTP client config key 'endpoint'")
        );
    }

    /// The lines of the head of the request `stream` carries, the request line first.
    async fn request_head(stream: &mut nervix_primitives::net::TcpStream) -> Vec<String> {
        let mut request = tokio::io::BufReader::new(stream);
        let mut head = Vec::new();
        loop {
            nervix_primitives::task::consume_budget().await;
            let mut line = String::new();
            let read = request
                .read_line(&mut line)
                .await
                .expect("the request head is readable");
            assert!(read > 0, "the request ends with a complete head");
            let line = line.trim_end();
            if line.is_empty() {
                return head;
            }
            head.push(line.to_string());
        }
    }

    /// Answers one request on each of the first connections `listener` accepts, in order, and
    /// returns the lines of each request's head.
    async fn answer_requests(
        listener: nervix_primitives::net::TcpListener,
        answers: Vec<&'static [u8]>,
    ) -> Vec<Vec<String>> {
        let mut heads = Vec::new();
        for answer in answers {
            nervix_primitives::task::consume_budget().await;
            let (mut stream, _) = listener.accept().await.expect("the poll connects");
            heads.push(request_head(&mut stream).await);
            stream
                .write_all(answer)
                .await
                .expect("the answer is writable");
        }
        heads
    }

    /// The request line of each of `heads`.
    fn request_lines(heads: &[Vec<String>]) -> Vec<&str> {
        heads
            .iter()
            .map(|head| head.first().expect("a head begins with its line").as_str())
            .collect()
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
            responses: HttpResponseRules {
                body: None,
                arms: vec![nervix_models::HttpResponseArm {
                    statuses: vec![nervix_models::HttpStatusPattern::Hundred(2)],
                    condition: None,
                    outcome: HttpResponseOutcome::Ok,
                }],
                any: HttpResponseOutcome::Retry,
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
        plan.response = HttpPollResponse::ValueByValue {
            max_value_size: "1MiB".parse().assured("a valid size"),
        };
        plan
    }

    /// `plan`'s ingestor, opened on a node that provides its resolver.
    async fn opened(plan: HttpRequestIngestorPlan) -> HttpRequestIngestor {
        opened_on(plan, nervix_execution::Executor::default()).await
    }

    /// `plan`'s ingestor, opened on a node that provides its resolver and runs and counts its work
    /// through `executor`.
    async fn opened_on(
        plan: HttpRequestIngestorPlan,
        executor: nervix_execution::Executor,
    ) -> HttpRequestIngestor {
        opened_through(plan, nervix_connector_fake::FakeIngestorHost::on(executor)).await
    }

    /// The ingestor `plan` describes, opened through `host` with this machine's resolver.
    async fn opened_through(
        plan: HttpRequestIngestorPlan,
        host: nervix_connector_fake::FakeIngestorHost,
    ) -> HttpRequestIngestor {
        let dns = nervix_dns::DnsResolver::load(
            nervix_dns::DnsConfiguration::system(),
            nervix_dns::DnsSettings::default(),
        )
        .await
        .expect("the host resolver configuration loads in tests");
        HttpRequestIngestor::open(plan, &host.with_dns(dns).host(), 0)
            .await
            .expect("a valid polling plan opens")
    }

    /// The ingestor counts exactly the buffers its entity declares as measured, so a memory report
    /// shows each of them by itself.
    #[nervix_primitives::test]
    async fn the_ingestor_counts_the_buffers_its_entity_declares_as_measured() {
        use std::collections::BTreeSet;

        use nervix_models::IngestorEntityCapabilities;

        let host = nervix_connector_fake::FakeIngestorHost::on(Default::default());
        let plan = polling_plan("http://127.0.0.1:9/events".to_string(), "false");
        let _ingestor = opened_through(plan, host.clone()).await;
        let counted: BTreeSet<_> = host.observations().counted_buffers.into_keys().collect();
        let entity = IngestorEntityCapabilities::of(HttpRequestIngestor::KIND);
        assert_eq!(counted, entity.bounds.measured_buffers());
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
            IngestorError::Open {
                connector: HTTP.keyword()
            }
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
        let heads = served.await.expect("the origin answered every request");
        assert_eq!(
            request_lines(&heads),
            [
                "GET /events HTTP/1.1",
                "GET /moved?page=2 HTTP/1.1",
                "GET /events HTTP/1.1",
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
        let heads = served.await.expect("the origin answered its request");
        assert_eq!(request_lines(&heads), ["GET /events HTTP/1.1"]);
    }

    /// The beat every poll below is due at.
    fn beat() -> Timestamp {
        Timestamp::from_unix_nanos(1_234_567_890)
    }

    /// Arms that give each outcome an answer of its own: a `2xx` is data, a `401` a wrong setup, a
    /// `404` refused, a `413` refused as past the destination's limit, and any other is retried.
    fn arms_for_every_outcome() -> HttpResponseRules {
        let arm = |status, outcome| HttpResponseArm {
            statuses: vec![status],
            condition: None,
            outcome,
        };
        HttpResponseRules {
            body: None,
            arms: vec![
                arm(HttpStatusPattern::Hundred(2), HttpResponseOutcome::Ok),
                arm(
                    HttpStatusPattern::Status(401),
                    HttpResponseOutcome::Misconfigured,
                ),
                arm(HttpStatusPattern::Status(404), HttpResponseOutcome::Refused),
                arm(
                    HttpStatusPattern::Status(413),
                    HttpResponseOutcome::RefusedAsDestinationLimit,
                ),
            ],
            any: HttpResponseOutcome::Retry,
        }
    }

    /// One poll of a loopback endpoint: what it gave the host, and the request head it sent.
    struct Polled {
        answered: IngestorResult<IngestorPoll>,
        request: Vec<String>,
    }

    /// Polls, for one beat, an endpoint whose one answer is `answer` and which then closes the
    /// connection. Its statement gives every outcome an answer and keeps at most 16 bytes of a
    /// body, and its endpoint's query holds a secret.
    async fn poll_answered(answer: &'static [u8]) -> Polled {
        let listener =
            nervix_primitives::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
                .await
                .expect("a loopback listener binds");
        let origin = listener.local_addr().expect("the listener has an address");
        let served = nervix_primitives::task::spawn(answer_requests(listener, vec![answer]));
        let mut plan = polling_plan(format!("http://{origin}/events?token=hidden"), "false");
        plan.response = HttpPollResponse::Whole {
            max_body_size: "16B".parse().expect("a byte size"),
        };
        plan.responses = arms_for_every_outcome();
        let mut ingestor = opened(plan).await;
        let host = nervix_connector_fake::FakeIngestorHost::default().host();
        let answered = ingestor.poll(&host, beat()).await;
        let mut heads = served.await.expect("the endpoint answered its request");
        Polled {
            answered,
            request: heads.pop().expect("the endpoint read one request"),
        }
    }

    /// Every value `headers` hold for `name`, in the order the answer carried them.
    fn values_of(headers: &RetainedIngestHeaders, name: &str) -> Vec<String> {
        let mut values = Vec::new();
        headers.visit(&mut |field, value| {
            if field == name {
                values.push(value.to_string());
            }
        });
        values
    }

    #[nervix_primitives::test]
    async fn a_poll_sends_its_declared_request_and_delivers_the_answer_as_one_message() {
        let polled = poll_answered(
            b"HTTP/1.1 206 Partial Content\r\nX-Trace: a\r\nX-City: \xff\r\nX-Trace: b\r\n\
              Content-Length: 8\r\nConnection: close\r\n\r\n{\"id\":1}",
        )
        .await;

        assert_eq!(
            polled.request.first().map(String::as_str),
            Some("GET /events?token=hidden HTTP/1.1")
        );
        assert!(
            polled.request.iter().any(|line| line == "x-tenant: north"),
            "the request carries the declared header: {:?}",
            polled.request
        );
        let poll = polled.answered.expect("a 206 the arms call OK is data");
        assert!(poll.undecodable.is_empty());
        assert_eq!(
            poll.dropped_header_values, 1,
            "one header value is no UTF-8"
        );
        let IngestorPollAnswer::Messages(messages) = poll.answer else {
            panic!("a body read whole arrives as a message");
        };
        let [message] = messages.as_slice() else {
            panic!("one answer is one message");
        };
        assert_eq!(message.payload, b"{\"id\":1}");
        assert_eq!(values_of(&message.headers, "x-trace"), ["a", "b"]);
        assert_eq!(
            message.metadata.values(),
            [
                RetainedIngestMetadataValue::U16(206),
                RetainedIngestMetadataValue::Datetime(beat()),
            ]
        );
    }

    #[nervix_primitives::test]
    async fn a_poll_answered_without_content_delivers_nothing() {
        let polled = poll_answered(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n").await;

        let poll = polled.answered.expect("a 204 the arms call OK succeeds");
        assert!(poll.undecodable.is_empty());
        let IngestorPollAnswer::Messages(messages) = poll.answer else {
            panic!("an answer without content is no refusal and nothing to read");
        };
        assert!(messages.is_empty());
    }

    /// An answer its arms fail ends the poll: as a read the next poll tries again, with the wait
    /// the answer asks for, or as the external setup's failure, which takes no such wait. Either
    /// names the connector as the vocabulary displays it, above the answer's status.
    #[nervix_primitives::test]
    async fn an_answer_its_arms_fail_keeps_its_status_and_only_a_retry_keeps_its_wait() {
        struct Failed {
            answer: &'static [u8],
            context: IngestorError,
            status: StatusCode,
            wait: Option<Duration>,
            rendered: &'static str,
        }
        let connector = ConnectorKind::Http.keyword();
        for expected in [
            Failed {
                answer: b"HTTP/1.1 503 Service Unavailable\r\nRetry-After: 30\r\n\
                          Content-Length: 0\r\nConnection: close\r\n\r\n",
                context: IngestorError::Read { connector },
                status: StatusCode::SERVICE_UNAVAILABLE,
                wait: Some(Duration::from_secs(30)),
                rendered: "failed to read from HTTP ingestor: HTTP ingestor returned status 503 \
                           Service Unavailable",
            },
            Failed {
                answer: b"HTTP/1.1 401 Unauthorized\r\nRetry-After: 30\r\n\
                          Content-Length: 0\r\nConnection: close\r\n\r\n",
                context: IngestorError::Misconfigured { connector },
                status: StatusCode::UNAUTHORIZED,
                wait: None,
                rendered: "the external setup for the HTTP ingestor prevents this operation: HTTP \
                           ingestor returned status 401 Unauthorized",
            },
        ] {
            let status = expected.status;
            let Err(failure) = poll_answered(expected.answer).await.answered else {
                panic!("{status} must fail its poll");
            };
            assert_eq!(*failure.current_context(), expected.context, "{status}");
            assert_eq!(
                failure.downcast_ref::<HttpRequestIngestorError>(),
                Some(&HttpRequestIngestorError::ResponseStatus { status })
            );
            let stated = failure.downcast_ref::<BackoffHint>();
            assert_eq!(stated.map(|hint| hint.delay()), expected.wait, "{status}");
            assert_eq!(format!("{failure:#}"), expected.rendered);
        }
    }

    /// An answer its arms refuse is an error for the ingestor's own arms, not a failed poll: it
    /// keeps the class its arm names, the status, the answer's headers and metadata, and the body
    /// unless that is longer than the ingestor's bound.
    #[nervix_primitives::test]
    async fn an_answer_its_arms_refuse_keeps_its_class_status_and_the_body_its_bound_admits() {
        struct Refusal {
            answer: &'static [u8],
            class: RejectedErrorClass,
            status: StatusCode,
            payload: Option<&'static [u8]>,
            rendered: &'static str,
        }
        for expected in [
            Refusal {
                answer: b"HTTP/1.1 404 Not Found\r\nX-Trace: a\r\nContent-Length: 16\r\n\
                          Connection: close\r\n\r\n{\"error\":\"gone\"}",
                class: RejectedErrorClass::Refused,
                status: StatusCode::NOT_FOUND,
                payload: Some(b"{\"error\":\"gone\"}"),
                rendered: "the source of the HTTP ingestor refused its poll: HTTP ingestor \
                           returned status 404 Not Found",
            },
            Refusal {
                answer: b"HTTP/1.1 413 Payload Too Large\r\nX-Trace: a\r\n\
                          Content-Length: 17\r\nConnection: close\r\n\r\n{\"error\":\"large\"}",
                class: RejectedErrorClass::DestinationLimit,
                status: StatusCode::PAYLOAD_TOO_LARGE,
                payload: None,
                rendered: "the source of the HTTP ingestor refused its poll: HTTP ingestor \
                           returned status 413 Payload Too Large",
            },
        ] {
            let status = expected.status;
            let poll = poll_answered(expected.answer)
                .await
                .answered
                .expect("a refused answer is for the ingestor's own arms");
            let IngestorPollAnswer::Refused(refused) = poll.answer else {
                panic!("{status} must be refused");
            };
            assert_eq!(refused.class, expected.class, "{status}");
            assert_eq!(
                refused.external_code,
                ExternalErrorCode::new(status.as_str())
            );
            assert_eq!(refused.payload.as_deref(), expected.payload, "{status}");
            assert_eq!(values_of(&refused.headers, "x-trace"), ["a"]);
            assert_eq!(
                refused.metadata.values(),
                [
                    RetainedIngestMetadataValue::U16(status.as_u16()),
                    RetainedIngestMetadataValue::Datetime(beat()),
                ]
            );
            let connector = ConnectorKind::Http.keyword();
            assert_eq!(
                *refused.cause.current_context(),
                IngestorError::Refused { connector }
            );
            assert_eq!(
                refused.cause.downcast_ref::<HttpRequestIngestorError>(),
                Some(&HttpRequestIngestorError::ResponseStatus { status })
            );
            assert_eq!(format!("{:#}", refused.cause), expected.rendered);
        }
    }

    /// A poll that gets no answer it can read is a read the next poll tries again. What the
    /// transport met stays typed beneath the step it ended, and nothing names the endpoint's URL,
    /// whose query can hold a secret.
    #[nervix_primitives::test]
    async fn a_poll_the_transport_fails_keeps_its_typed_error_and_never_names_the_url() {
        let listener =
            nervix_primitives::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
                .await
                .expect("a loopback listener binds");
        let origin = listener.local_addr().expect("the listener has an address");
        drop(listener);
        let endpoint = format!("http://{origin}/events?token=hidden");
        let mut unreachable = opened(polling_plan(endpoint, "false")).await;
        let host = nervix_connector_fake::FakeIngestorHost::default().host();
        let refused = unreachable.poll(&host, beat()).await;
        let cut_short = poll_answered(
            b"HTTP/1.1 200 OK\r\nContent-Length: 8\r\nConnection: close\r\n\r\n{\"id\"",
        )
        .await
        .answered;

        for (polled, step) in [
            (refused, HttpRequestIngestorError::Request),
            (cut_short, HttpRequestIngestorError::ResponseBody),
        ] {
            let Err(failure) = polled else {
                panic!("a poll must fail: {step}");
            };
            let connector = ConnectorKind::Http.keyword();
            assert_eq!(
                *failure.current_context(),
                IngestorError::Read { connector }
            );
            assert_eq!(
                failure.downcast_ref::<HttpRequestIngestorError>(),
                Some(&step)
            );
            assert!(
                failure.downcast_ref::<reqwest::Error>().is_some(),
                "the transport's error stays beneath the poll's: {failure:?}"
            );
            let rendered = format!("{failure:#}");
            assert!(
                rendered.starts_with(&format!("failed to read from HTTP ingestor: {step}: ")),
                "{rendered}"
            );
            assert!(!format!("{failure:?}").contains("hidden"), "{failure:?}");
        }
    }

    /// The registry refuses such a method at `CREATE`, so a plan that names one fails to open
    /// rather than polling with another method.
    #[nervix_primitives::test]
    async fn a_method_http_cannot_send_fails_the_open_with_its_value_and_cause() {
        let mut plan = polling_plan("http://127.0.0.1:9/events".to_string(), "false");
        plan.method = "GE T".to_string();
        let host = nervix_connector_fake::FakeIngestorHost::default().host();
        let Err(error) = HttpRequestIngestor::open(plan, &host, 0).await else {
            panic!("a method with a space is no HTTP token");
        };

        let connector = ConnectorKind::Http.keyword();
        assert_eq!(*error.current_context(), IngestorError::Open { connector });
        assert_eq!(
            error.downcast_ref::<HttpRequestIngestorError>(),
            Some(&HttpRequestIngestorError::InvalidMethod {
                method: "GE T".to_string()
            })
        );
        assert!(
            error
                .downcast_ref::<http::method::InvalidMethod>()
                .is_some(),
            "the refusal of HTTP's own method type stays beneath: {error:?}"
        );
        assert_eq!(
            format!("{error:#}"),
            "failed to open HTTP ingestor: HTTP cannot send METHOD 'GE T': invalid HTTP method"
        );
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
            IngestorError::Read {
                connector: HTTP.keyword()
            }
        );
        let message = format!("{failed:#}");
        assert!(
            message.contains(NEXT_BODY_BYTES) && message.contains("idle_timeout_ms"),
            "{message}"
        );
        drop(release);
        served.await.expect("the server stopped answering");
    }

    /// An endpoint that closes its connection before its answer ends fails the read of that answer,
    /// with the transport's own error typed beneath the step it ended.
    #[nervix_primitives::test]
    async fn an_arriving_body_cut_short_keeps_the_transports_typed_error() {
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
        let mut body = arriving_body(format!("http://{origin}/events"), "5000").await;
        body.next_bytes()
            .await
            .expect("the first part arrives")
            .expect("the body goes on");
        drop(release);
        served.await.expect("the server closed its connection");

        let failure = body
            .next_bytes()
            .await
            .expect_err("the body ends before its last part");

        let connector = ConnectorKind::Http.keyword();
        assert_eq!(
            *failure.current_context(),
            IngestorError::Read { connector }
        );
        assert_eq!(
            failure.downcast_ref::<HttpRequestIngestorError>(),
            Some(&HttpRequestIngestorError::ResponseBody)
        );
        assert!(
            failure.downcast_ref::<reqwest::Error>().is_some(),
            "the transport's error stays beneath the read's: {failure:?}"
        );
    }

    #[nervix_primitives::test]
    async fn a_poll_read_value_by_value_needs_its_clients_idle_timeout_ms() {
        let mut plan = polling_plan("http://127.0.0.1:9/events".to_string(), "false");
        plan.response = HttpPollResponse::ValueByValue {
            max_value_size: "1MiB".parse().assured("a valid size"),
        };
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

    async fn response_from_wire(wire: Vec<u8>) -> reqwest::Response {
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
            stream.write_all(&wire).await.expect("response bytes");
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

    /// An ingestor that reads at most `limit` of a body whole, counted through `executor`.
    async fn reading_at_most(
        limit: PayloadSizeLimit,
        executor: &nervix_execution::Executor,
    ) -> HttpRequestIngestor {
        let mut plan = polling_plan("http://127.0.0.1:9/events".to_string(), "false");
        plan.response = HttpPollResponse::Whole {
            max_body_size: limit,
        };
        opened_on(plan, executor.clone()).await
    }

    #[nervix_primitives::test]
    async fn response_body_limit_checks_both_declared_and_streamed_lengths() {
        let limit = "4B".parse().expect("body limit");
        let executor = nervix_execution::Executor::default();
        let ingestor = reading_at_most(limit, &executor).await;
        for wire in [
            &b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello"[..],
            &b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n0\r\n\r\n"[..],
        ] {
            let response = response_from_wire(wire.to_vec()).await;
            let error = ingestor
                .whole_body(response)
                .await
                .expect_err("five bytes exceed the four-byte limit");
            assert!(matches!(
                error.current_context(),
                HttpRequestIngestorError::ResponseTooLarge { limit: found } if *found == limit
            ));
        }
        let response =
            response_from_wire(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nbody".to_vec()).await;
        let read = ingestor
            .whole_body(response)
            .await
            .assured("the body fits the four-byte limit")
            .into_read();
        assert_eq!(read.bytes, b"body");
        let capacity = u64::try_from(read.bytes.capacity()).assured("the test body fits u64");
        assert_eq!(executor.held_memory().report().total_bytes, capacity);
        drop(read);
        assert_eq!(executor.held_memory().report().total_bytes, 0);
    }

    /// A body exactly as long as its bound, arriving in chunks of at most seven bytes with no
    /// announced length, is read whole, and neither its allocation nor what the ingest line counts
    /// for it passes the bound. The bound is 65 bytes, just above a power of two: a vector that
    /// doubled as these chunks arrived would hold 128 bytes, almost twice the bound.
    #[nervix_primitives::test]
    async fn a_body_read_whole_holds_no_more_than_its_bound_however_its_chunks_arrive() {
        let limit: PayloadSizeLimit = "65B".parse().expect("body limit");
        let body = [b'b'; 65];
        let mut wire = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n".to_vec();
        for piece in body.chunks(7) {
            wire.extend_from_slice(format!("{:x}\r\n", piece.len()).as_bytes());
            wire.extend_from_slice(piece);
            wire.extend_from_slice(b"\r\n");
        }
        wire.extend_from_slice(b"0\r\n\r\n");
        let response = response_from_wire(wire).await;
        let executor = nervix_execution::Executor::default();
        let ingestor = reading_at_most(limit, &executor).await;

        let read = ingestor
            .whole_body(response)
            .await
            .assured("the body is exactly as long as its bound")
            .into_read();

        assert_eq!(read.bytes, body);
        let held = executor.held_memory().report().total_bytes;
        assert_eq!(
            held,
            u64::try_from(read.bytes.capacity()).assured("the test body fits u64"),
            "the ingest line counts the body's allocation"
        );
        assert!(
            held <= limit.bytes().get(),
            "the body's allocation of {held} bytes passes its 65-byte bound"
        );
    }
}
