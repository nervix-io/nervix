//! The HTTP connector's vocabulary.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** The HTTP client Model and transport declaration, the polled request ingestor with its delivery mode, the ingestor
//!   that reads an HTTP endpoint this cluster serves, the request emitter Model with the request it
//!   fixes, and what each entity declares.
//!   Client declarations also own public configuration keys, types and confidentiality, and a
//!   request's declared headers own how they read them.
//! - **Depends on.** The shared ingestor and emitter declarations, expressions, the domain clock's
//!   period and the names a body references.
//! - **Must not know.** The HTTP client library, how a request is built,
//!   sent or classified, or how an endpoint is published, routed to or served.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::collections::BTreeSet;

use error_stack::{Report, ResultExt as _};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use super::{
    bounds::{
        BufferBound, BufferCapacity, BufferCounting, BufferName, BufferOverflow, DeclaredBounds,
        DeclaredBuffer, DeclaredWait, OmittedDeadline, WaitBound,
    },
    configured_client::configured_client,
    entity_union::{connector_emitters, connector_ingestors},
    http_responses::{
        HTTP_BODY_CONDITION_CLAUSE, HTTP_MAX_RESPONSE_SIZE_CLAUSE, HTTP_RESPONSE_ARM_CLAUSE,
        HttpResponseRules,
    },
};
use crate::{
    AcknowledgementConfirmation, BatchUnavailability, ByteSizeUnit, ClientConfigKey, ClientName,
    ConnectorKind, DeclaredDelivery, DeclaredPolls, DeclaredQuiesce, DomainClockPeriod,
    EmitterBatchLegality, EmitterBodyForm, EmitterClientReference, EmitterDeclaration,
    EmitterEntityBody, EmitterEntityCapabilities, EmitterReference, EmitterReferenceKind,
    EndpointIngestMode, EndpointName, EndpointType, FirstPoll, HeaderLayout, HeaderModel,
    HttpApplicationHeaders, HttpHeaderName, HttpHeaderValue, IngestAcknowledgement,
    IngestQuiesceMode, IngestorDeclaration, IngestorDrive, IngestorEntityBody,
    IngestorEntityCapabilities, IngestorExecution, IngestorHostPolicy, IngestorMetadataDeclaration,
    IngestorMetadataField, IngestorMetadataType, IngestorReference, IngestorReferenceKind,
    NodeResolverUse, OptionChoice, OptionDeclaration, OptionForm, OptionPresence, OptionValue,
    PayloadSizeLimit, PollIntakeBatch, PositionClass,
};

configured_client!(Http: request_limit, CreateClientHttp => HttpConfigEntry);

/// The HTTP client's declared transport rules. The CONFIG schema names the settings that opt into
/// redirects or a proxy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HttpTransportContract {
    pub timeout: ClientConfigKey,
    pub redirect_limit_without_opt_in: usize,
    pub redirect_limit_with_opt_in: usize,
    pub reads_environment_proxy: bool,
    pub redacts_targets_and_headers: bool,
    pub tls_identity_requires_pair: bool,
}

impl CreateClientHttp {
    pub const TRANSPORT: HttpTransportContract = HttpTransportContract {
        timeout: ClientConfigKey::TIMEOUT,
        redirect_limit_without_opt_in: 0,
        redirect_limit_with_opt_in: 10,
        reads_environment_proxy: false,
        redacts_targets_and_headers: true,
        tls_identity_requires_pair: true,
    };
}

/// The clause that bounds what a polling request reads of its response body.
pub const HTTP_MAX_BODY_SIZE_CLAUSE: &str = "MAX BODY SIZE";

/// The most bytes a polling request reads when its statement omits `MAX BODY SIZE`.
pub const HTTP_DEFAULT_MAX_BODY_SIZE: PayloadSizeLimit =
    match PayloadSizeLimit::new(nonzero_ext::nonzero!(16u64), ByteSizeUnit::MiB) {
        Some(limit) => limit,
        None => panic!("16 MiB fits in a 64-bit byte count"),
    };

/// One request header, in the statement's written order.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct HttpRequestHeader {
    pub name: String,
    pub value: HttpRequestHeaderValue,
}

/// Where a request header takes its value from.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum HttpRequestHeaderValue {
    /// The value itself, which the statement states and so every inspection prints.
    Literal(String),
    /// The whole key of a secret on the statement's client. The statement holds only this name, so
    /// inspection prints the name and never the value.
    ClientSecret(String),
}

/// Why a request cannot carry the `HEADERS` its statement declares.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "pure validation of a request's declared headers against its client's keys"
    )
)]
pub enum HttpRequestHeadersError {
    #[error("header '{name}' is invalid or reserved")]
    InvalidName { name: String },
    #[error("header '{name}' has an invalid value")]
    InvalidValue { name: String },
    #[error("header '{name}' is set more than once")]
    RepeatedName { name: String },
    #[error("headers exceed the HTTP application-header bounds")]
    Limit,
    #[error(
        "header '{name}' reads client secret '{key}', which client '{client}' does not declare"
    )]
    UndeclaredSecret {
        name: String,
        key: String,
        client: ClientName,
    },
    #[error("header '{name}' reads client key '{key}', which is not a secret")]
    NotSecret { name: String, key: String },
    #[error("client secret '{key}' of header '{name}' is not a valid header value")]
    InvalidSecret { name: String, key: String },
}

/// Why a polling ingestor cannot read its answers the way its codec reads them.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "pure validation of a polled request's client against the codec that reads its \
                  answers"
    )
)]
pub enum HttpRequestAnswerError {
    #[error(
        "codec '{codec}' reads each answer value by value, but client '{client}' does not set \
         idle_timeout_ms, which bounds each silence while such an answer is read"
    )]
    IdleTimeoutRequired {
        client: ClientName,
        codec: crate::CodecName,
    },
}

/// The request an HTTP client sends on a cadence of domain time, whose response is the payload.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct HttpRequestIngestor {
    pub client: ClientName,
    pub method: String,
    pub headers: Vec<HttpRequestHeader>,
    pub max_body_size: Option<PayloadSizeLimit>,
    /// What each answer means, the `ON RESPONSE` arms in written order.
    pub responses: HttpResponseRules,
    pub every: DomainClockPeriod,
    pub mode: HttpRequestIngestMode,
    pub quiesce: IngestQuiesceMode,
}

/// How a polling request reads its response body, which its codec and its arms decide, and so what
/// its `MAX BODY SIZE` bounds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HttpBodyReading {
    /// The codec reads the body whole, or the statement's arms test it, so a poll reads all of it
    /// first: `MAX BODY SIZE` bounds the whole response.
    Whole { max_body_size: PayloadSizeLimit },
    /// The codec reads the body value by value as it arrives: `MAX BODY SIZE` bounds each value.
    ValueByValue { max_value_size: PayloadSizeLimit },
}

impl HttpBodyReading {
    /// How a body bounded by `max_body_size` is read for `responses`, the arms that judge its
    /// answer, by a codec that reads its payloads value by value when `decodes_value_by_value` says
    /// so. Arms that test a body need all of it before any of it is decoded.
    pub fn of(
        max_body_size: PayloadSizeLimit,
        responses: &HttpResponseRules,
        decodes_value_by_value: bool,
    ) -> Self {
        if decodes_value_by_value && !responses.read_bodies() {
            return Self::ValueByValue {
                max_value_size: max_body_size,
            };
        }
        Self::Whole { max_body_size }
    }

    /// Whether the body is decoded value by value as it arrives.
    pub fn is_value_by_value(self) -> bool {
        match self {
            Self::ValueByValue { .. } => true,
            Self::Whole { .. } => false,
        }
    }
}

impl std::fmt::Display for HttpBodyReading {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Whole { max_body_size } => write!(
                formatter,
                "read whole, {HTTP_MAX_BODY_SIZE_CLAUSE} {max_body_size} for the whole response"
            ),
            Self::ValueByValue { max_value_size } => write!(
                formatter,
                "read value by value, {HTTP_MAX_BODY_SIZE_CLAUSE} {max_value_size} for each value"
            ),
        }
    }
}

impl HttpRequestIngestor {
    pub fn max_body_size_in_effect(&self) -> PayloadSizeLimit {
        self.max_body_size.unwrap_or(HTTP_DEFAULT_MAX_BODY_SIZE)
    }

    /// How this request reads its response body through `codec`.
    pub fn body_reading(&self, codec: &crate::CreateCodec) -> HttpBodyReading {
        HttpBodyReading::of(
            self.max_body_size_in_effect(),
            &self.responses,
            codec.wire_format.decodes_value_by_value(),
        )
    }

    /// Holds a polled request whose answers are decoded value by value through `codec` to a
    /// `client` that bounds each silence of such an answer, which its `idle_timeout_ms` does. An
    /// answer read whole ends at the client's `timeout_ms`, so it needs no idle deadline.
    pub fn validate_answer_reading(
        &self,
        client: &CreateClientHttp,
        codec: &crate::CreateCodec,
    ) -> error_stack::Result<(), HttpRequestAnswerError> {
        if !self.body_reading(codec).is_value_by_value() {
            return Ok(());
        }
        // A client configuration holds a few keys, each of them written in its statement.
        let idle = ClientConfigKey::IDLE_TIMEOUT.name;
        if client.config.global.iter().any(|entry| entry.key == idle) {
            return Ok(());
        }
        Err(Report::new(HttpRequestAnswerError::IdleTimeoutRequired {
            client: client.name.clone(),
            codec: codec.name.clone(),
        }))
    }

    /// Holds `HEADERS` to the fields a request can carry, reading each client secret from `client`.
    pub fn validate_headers(
        &self,
        client: &CreateClientHttp,
    ) -> error_stack::Result<(), HttpRequestHeadersError> {
        validate_request_headers(&self.headers, client)
    }
}

/// Holds `headers`, a statement's `HEADERS`, to the fields a request can carry, reading each
/// client secret from `client`.
///
/// A refusal names keys and headers and never quotes a secret's value. A secret that keeps a mount
/// or instance template has its value only where the connector opens, so here it is held only to
/// being declared, and the connector refuses at open what it renders to.
fn validate_request_headers(
    headers: &[HttpRequestHeader],
    client: &CreateClientHttp,
) -> error_stack::Result<(), HttpRequestHeadersError> {
    let mut names = BTreeSet::new();
    let mut validated =
        HttpApplicationHeaders::with_limits(crate::HttpHeaderLimits::representable());
    for header in headers {
        let name = HttpHeaderName::parse(&header.name).change_context_lazy(|| {
            HttpRequestHeadersError::InvalidName {
                name: header.name.clone(),
            }
        })?;
        if !names.insert(name.clone()) {
            return Err(Report::new(HttpRequestHeadersError::RepeatedName {
                name: header.name.clone(),
            }));
        }
        let Some(value) = header.value_from(client)? else {
            continue;
        };
        validated
            .insert(name, value)
            .change_context(HttpRequestHeadersError::Limit)?;
    }
    validated
        .validate_total()
        .change_context(HttpRequestHeadersError::Limit)?;
    Ok(())
}

impl HttpRequestHeader {
    /// Projects the value available to size planning. Unresolved clients or secret bindings,
    /// and values awaiting template rendering, have no known value yet. Graph validation owns
    /// the complete declaration's validity before it can commit.
    pub fn known_value_from<'a>(&'a self, client: Option<&'a CreateClientHttp>) -> Option<&'a str> {
        match &self.value {
            HttpRequestHeaderValue::Literal(value) => Some(value.as_str()),
            HttpRequestHeaderValue::ClientSecret(key) => {
                if !CreateClientHttp::<u64>::DECLARATION.config.is_secret(key) {
                    return None;
                }
                let value = &client?
                    .config
                    .global
                    .iter()
                    .find(|entry| entry.key == *key)?
                    .value;
                (!value.contains("{{")).then_some(value.as_str())
            }
        }
    }

    /// The value this header sends through `client`, or `None` for a client secret whose value
    /// keeps a template until the connector opens.
    fn value_from(
        &self,
        client: &CreateClientHttp,
    ) -> error_stack::Result<Option<HttpHeaderValue>, HttpRequestHeadersError> {
        let key = match &self.value {
            HttpRequestHeaderValue::Literal(value) => {
                let value = HttpHeaderValue::parse(value).change_context_lazy(|| {
                    HttpRequestHeadersError::InvalidValue {
                        name: self.name.clone(),
                    }
                })?;
                return Ok(Some(value));
            }
            HttpRequestHeaderValue::ClientSecret(key) => key,
        };
        // A client configuration holds a few keys, each of them written in its statement.
        let Some(entry) = client.config.global.iter().find(|entry| entry.key == *key) else {
            return Err(Report::new(HttpRequestHeadersError::UndeclaredSecret {
                name: self.name.clone(),
                key: key.clone(),
                client: client.name.clone(),
            }));
        };
        if !CreateClientHttp::<u64>::DECLARATION.config.is_secret(key) {
            return Err(Report::new(HttpRequestHeadersError::NotSecret {
                name: self.name.clone(),
                key: key.clone(),
            }));
        }
        if entry.value.contains("{{") {
            return Ok(None);
        }
        let value = HttpHeaderValue::parse(&entry.value).change_context_lazy(|| {
            HttpRequestHeadersError::InvalidSecret {
                name: self.name.clone(),
                key: key.clone(),
            }
        })?;
        Ok(Some(value))
    }
}

/// The `ON RESPONSE` arms that judge an answer by its status alone, as either request writes them.
const STATUS_ARMS: OptionChoice = OptionChoice {
    name: "<statuses>",
    value: Some(OptionValue::ResponseArms),
    example: "ON RESPONSE 2xx OK ON RESPONSE ANY RETRY",
};

/// The buffer that holds one response of a HTTP REQUEST, whole or value by value, whatever reads
/// it. The ingestor declares it once for each way it reads a response.
pub const HTTP_RESPONSE_BODY: BufferName = BufferName::new("response_body");

/// What the connector of a HTTP REQUEST ingestor holds and how long it waits.
///
/// A codec that reads the response whole, and one that reads it value by value as it arrives
/// (`JAQ JSON` or `JAQ CBOR`), read it differently, so each declares its own buffer and wait. Arms
/// that test the response's body need all of it, so they have it read whole for either codec.
const HTTP_REQUEST_INGESTOR_BOUNDS: DeclaredBounds = DeclaredBounds {
    buffers: &[
        super::bounds::HTTP2_RESPONSE_WINDOW,
        DeclaredBuffer {
            name: HTTP_RESPONSE_BODY,
            owner: crate::BufferOwner::Operation,
            counting: BufferCounting::Measured,
            holds: "the response body, with a codec that reads it whole",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::ResponseBody("MAX BODY SIZE"),
                overflow: BufferOverflow::FailPoll,
            },
        },
        DeclaredBuffer {
            name: HTTP_RESPONSE_BODY,
            owner: crate::BufferOwner::Operation,
            counting: BufferCounting::Measured,
            holds: "the response body, read whole for either codec where the ON RESPONSE arms \
                    test it with WHERE JAQ",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::ResponseBody("MAX BODY SIZE"),
                overflow: BufferOverflow::RefuseUnjudged,
            },
        },
        DeclaredBuffer {
            name: HTTP_RESPONSE_BODY,
            owner: crate::BufferOwner::Operation,
            counting: BufferCounting::Measured,
            holds: "one value of the response body and the bytes the transport delivered after \
                    it, with a codec that reads it value by value",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::ResponseBody("MAX BODY SIZE"),
                overflow: BufferOverflow::RejectValue,
            },
        },
        DeclaredBuffer {
            name: HTTP_RESPONSE_BODY,
            owner: crate::BufferOwner::Operation,
            counting: BufferCounting::Measured,
            holds: "the body of an answer the ON RESPONSE arms refuse, read whole for its error's \
                    payload, with either codec",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::ResponseBody("MAX BODY SIZE"),
                overflow: BufferOverflow::OmitPayload,
            },
        },
        DeclaredBuffer {
            name: BufferName::new("pause_buffer"),
            owner: crate::BufferOwner::Instance,
            counting: BufferCounting::WithHolder,
            holds: "response bodies retained during a BUFFER pause, per node and ingestor, a body \
                    read value by value read whole while it fits",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::QuiesceBytes,
                overflow: BufferOverflow::DropAndCount,
            },
        },
    ],
    waits: &[
        DeclaredWait {
            wait: "a request and the redirects it follows: name resolution, connection, TLS and \
                   each response, up to the final response's head with a codec that reads the \
                   body value by value, and the whole body with one that reads it whole",
            bound: WaitBound::Key {
                key: ClientConfigKey::TIMEOUT,
                omitted: OmittedDeadline::Required,
            },
        },
        DeclaredWait {
            wait: "each next bytes of a body read value by value, not counting time Nervix is not \
                   reading",
            bound: WaitBound::Key {
                key: ClientConfigKey::IDLE_TIMEOUT,
                omitted: OmittedDeadline::Required,
            },
        },
        DeclaredWait {
            wait: "each next bytes of a body read whole",
            bound: WaitBound::Key {
                key: ClientConfigKey::IDLE_TIMEOUT,
                omitted: OmittedDeadline::Derived("what is left of timeout_ms bounds it"),
            },
        },
    ],
    driver_limits: &[
        "HTTP/1.1 response heads above 100 fields or 417,792 bytes, and HTTP/2 header lists of \
         16,384 bytes or more as HTTP/2 counts them, are refused.",
        "Redirects and proxies require the client's explicit opt-in.",
    ],
};

/// What the connector of a HTTP ENDPOINT holds and how long it waits. The node's listener bounds
/// each request by its listener and intake settings before the endpoint dispatches it.
const HTTP_ENDPOINT_INGESTOR_BOUNDS: DeclaredBounds = DeclaredBounds {
    buffers: &[
        DeclaredBuffer {
            name: BufferName::new("request_head"),
            owner: crate::BufferOwner::Listener,
            counting: BufferCounting::SharedListener,
            holds: "a request head",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::NodeSetting("public-listener-http1-max-header-bytes"),
                overflow: BufferOverflow::RefuseOversized,
            },
        },
        DeclaredBuffer {
            name: BufferName::new("header_lines"),
            owner: crate::BufferOwner::Listener,
            counting: BufferCounting::SharedListener,
            holds: "the header lines of a request head",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::NodeSetting("public-listener-http1-max-headers"),
                overflow: BufferOverflow::RefuseOversized,
            },
        },
        DeclaredBuffer {
            name: BufferName::new("request_body"),
            owner: crate::BufferOwner::Operation,
            counting: BufferCounting::WithHolder,
            holds: "a request body",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::NodeSetting("endpoint-http-max-request-body-bytes"),
                overflow: BufferOverflow::RefuseOversized,
            },
        },
        DeclaredBuffer {
            name: BufferName::new("connection_input"),
            owner: crate::BufferOwner::Listener,
            counting: BufferCounting::SharedListener,
            holds: "the request input of every HTTP endpoint connection on the node together, \
                    read buffers included",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::NodeSetting("execution-data-memory-bytes"),
                overflow: BufferOverflow::Backpressure,
            },
        },
        DeclaredBuffer {
            name: BufferName::new("unresolved_requests"),
            owner: crate::BufferOwner::Instance,
            counting: BufferCounting::NoData,
            holds: "unresolved requests under MODE ACK, per node and ingestor",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Acknowledgements {
                    description: "MODE ACK MAX",
                    unit: crate::BufferLimitUnit::Requests,
                    scope: crate::BufferLimitScope::PerOwner,
                    additional: 0,
                },
                overflow: BufferOverflow::RefuseRequest,
            },
        },
        DeclaredBuffer {
            name: BufferName::new("pause_buffer"),
            owner: crate::BufferOwner::Instance,
            counting: BufferCounting::WithHolder,
            holds: "request bodies and their metadata retained during a pause, per node and \
                    ingestor",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::QuiesceBytes,
                overflow: BufferOverflow::RefuseRequest,
            },
        },
    ],
    waits: &[
        DeclaredWait {
            wait: "a client's request head",
            bound: WaitBound::NodeSetting {
                setting: "public-listener-http1-request-head-timeout",
                expiry: "closes the connection without an answer",
            },
        },
        DeclaredWait {
            wait: "a client's request body",
            bound: WaitBound::NodeSetting {
                setting: "endpoint-http-request-body-timeout",
                expiry: "refuses the request as timed out",
            },
        },
        DeclaredWait {
            wait: "graph acknowledgement under MODE ACK",
            bound: WaitBound::Clause(
                "ACK TIMEOUT from complete body arrival, client disconnect, or intake ending",
            ),
        },
        DeclaredWait {
            wait: "HTTP MODE NO ACK response under RESPOND AFTER RESUME, or for a restarting \
                   ingestor",
            bound: WaitBound::Clause(
                "resume, the ingestor's next run, client disconnect, or intake ending",
            ),
        },
    ],
    driver_limits: &[],
};

/// What the connector of a HTTP REQUEST emitter holds and how long it waits.
const HTTP_REQUEST_EMITTER_BOUNDS: DeclaredBounds = DeclaredBounds {
    buffers: &[
        DeclaredBuffer {
            name: BufferName::new("request_body"),
            owner: crate::BufferOwner::Operation,
            counting: BufferCounting::Unknown,
            holds: "the request of one record, held whole while it is sent",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Items {
                    count: 1,
                    unit: crate::BufferLimitUnit::Requests,
                    detail: "record's request per attempt",
                },
                overflow: BufferOverflow::Backpressure,
            },
        },
        super::bounds::HTTP2_RESPONSE_WINDOW,
        DeclaredBuffer {
            name: HTTP_RESPONSE_BODY,
            owner: crate::BufferOwner::Operation,
            counting: BufferCounting::Measured,
            holds: "the body of one answer the ON RESPONSE arms test with WHERE JAQ, held whole \
                    until they judge it, per instance",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::ResponseBody(HTTP_MAX_RESPONSE_SIZE_CLAUSE),
                overflow: BufferOverflow::RefuseUnjudged,
            },
        },
    ],
    waits: &[
        DeclaredWait {
            wait: "room to run a request when the client sets MAX REQUESTS",
            bound: WaitBound::Unbounded,
        },
        DeclaredWait {
            wait: "a request and the redirects it follows: for each, name resolution within half \
                   of what is left, each address's connection within an equal share of what is \
                   left after it, the proxy's TLS and tunnel, TLS, writing it, its final response \
                   headers, and the body of an answer the ON RESPONSE arms test",
            bound: WaitBound::Key {
                key: ClientConfigKey::TIMEOUT,
                omitted: OmittedDeadline::Required,
            },
        },
        DeclaredWait {
            wait: "each next bytes of the body of an answer the ON RESPONSE arms test",
            bound: WaitBound::Key {
                key: ClientConfigKey::IDLE_TIMEOUT,
                omitted: OmittedDeadline::Derived("what is left of timeout_ms bounds it"),
            },
        },
    ],
    driver_limits: &[
        "HTTP/1.1 response heads above 100 fields or 417,792 bytes, and HTTP/2 header lists of \
         16,384 bytes or more as HTTP/2 counts them, are refused.",
        "Redirects and proxies require the client's explicit opt-in.",
    ],
};

/// The response status and the scheduled instant of one HTTP poll.
const HTTP_REQUEST_METADATA: IngestorMetadataDeclaration = IngestorMetadataDeclaration::new(&[
    IngestorMetadataField::new("status", IngestorMetadataType::U16),
    IngestorMetadataField::new("polled_at", IngestorMetadataType::Datetime),
]);

impl IngestorDeclaration for HttpRequestIngestor {
    const CAPABILITIES: IngestorEntityCapabilities = IngestorEntityCapabilities {
        external_partitions: crate::IngestorExternalPartitions::None,
        events: crate::DeclaredEvents::NONE,
        instancing: crate::IngestorInstancingCapability::Single,
        // An HTTP response's fields, as the client's header map keeps them: names in lowercase, every
        // value of a repeated field together under its name.
        headers: Some(HeaderModel::lowercase(HeaderLayout::RepeatsByName)),
        metadata: HTTP_REQUEST_METADATA,
        // A codec that reads value by value decodes the response as it arrives.
        payload: crate::IngestorPayloadDeclaration::ARRIVING_BYTES,
        host: IngestorHostPolicy {
            execution: IngestorExecution::ScheduledNode,
            drive: IngestorDrive::Polls(DeclaredPolls {
                first: FirstPoll::Immediate,
                // A poll answers at most one message, its response body.
                batch: PollIntakeBatch::OneMessage,
            }),
            resolver: NodeResolverUse::Required,
        },
        reference: IngestorReferenceKind::Client(ConnectorKind::Http),
        position_class: PositionClass::None,
        acknowledgement_confirmation: AcknowledgementConfirmation::None,
        delivery: &[DeclaredDelivery::NO_ACK],
        quiesce: &[DeclaredQuiesce::SUSPEND, DeclaredQuiesce::BUFFER],
        rate_limit: crate::RateLimitDeclaration::Paced,
        locator: None,
        options: &[
            OptionDeclaration {
                keywords: "METHOD",
                presence: OptionPresence::Required,
                form: OptionForm::Value {
                    value: OptionValue::Text,
                    example: "METHOD 'GET'",
                },
            },
            OptionDeclaration {
                keywords: "HEADERS",
                presence: OptionPresence::Optional { default: None },
                form: OptionForm::Value {
                    value: OptionValue::RequestHeaders,
                    example: "HEADERS { 'accept' = 'application/json' }",
                },
            },
            OptionDeclaration {
                keywords: HTTP_MAX_BODY_SIZE_CLAUSE,
                presence: OptionPresence::Optional {
                    default: Some("16MiB"),
                },
                form: OptionForm::Value {
                    value: OptionValue::Size,
                    example: "MAX BODY SIZE 1MiB",
                },
            },
            OptionDeclaration {
                keywords: HTTP_RESPONSE_ARM_CLAUSE,
                presence: OptionPresence::Required,
                form: OptionForm::Choice(&[
                    STATUS_ARMS,
                    OptionChoice {
                        name: HTTP_BODY_CONDITION_CLAUSE,
                        value: Some(OptionValue::ResponseBodyArms),
                        example: "RESPONSE FORMAT JSON ON RESPONSE 200 WHERE JAQ '.ok == false' \
                                  REFUSED CODE JAQ '.error' ON RESPONSE 2xx OK ON RESPONSE ANY \
                                  RETRY",
                    },
                ]),
            },
            OptionDeclaration::EVERY,
        ],
        bounds: HTTP_REQUEST_INGESTOR_BOUNDS,
    };

    const EXTERNAL_ANSWERS: crate::ExternalAnswers = crate::ExternalAnswers::Statement;
}

impl IngestorEntityBody for HttpRequestIngestor {
    fn reference(&self) -> IngestorReference<'_> {
        IngestorReference::Client(&self.client)
    }

    fn client_mut(&mut self) -> Option<&mut ClientName> {
        Some(&mut self.client)
    }

    fn quiesce(&self) -> &IngestQuiesceMode {
        &self.quiesce
    }

    fn quiesce_mut(&mut self) -> &mut IngestQuiesceMode {
        &mut self.quiesce
    }

    fn acknowledgement(&self) -> IngestAcknowledgement<'_> {
        self.mode.acknowledgement()
    }
}

/// How the responses to a polled request are delivered. The next request reads the endpoint
/// again, so no response waits on an acknowledgement.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum HttpRequestIngestMode {
    NoAck,
}

impl HttpRequestIngestMode {
    pub const fn acknowledgement(&self) -> IngestAcknowledgement<'_> {
        match self {
            Self::NoAck => IngestAcknowledgement::Unacknowledged,
        }
    }
}

/// One `HTTP ENDPOINT` this cluster serves, whose requests are the payloads. Every node of
/// the cluster serves it.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct HttpEndpointIngestor {
    pub endpoint: EndpointName,
    pub mode: EndpointIngestMode,
    pub quiesce: IngestQuiesceMode,
}

/// The method, path and query an admitted HTTP request named, the address of the peer that sent it
/// and the host its endpoint routed it by.
const HTTP_ENDPOINT_METADATA: IngestorMetadataDeclaration = IngestorMetadataDeclaration::new(&[
    IngestorMetadataField::new("method", IngestorMetadataType::String),
    IngestorMetadataField::new("path", IngestorMetadataType::String),
    IngestorMetadataField::new("query", IngestorMetadataType::String),
    IngestorMetadataField::new("remote_addr", IngestorMetadataType::String),
    IngestorMetadataField::new("host", IngestorMetadataType::String),
    IngestorMetadataField::new("remote_ip", IngestorMetadataType::String),
]);

impl IngestorDeclaration for HttpEndpointIngestor {
    const CAPABILITIES: IngestorEntityCapabilities = IngestorEntityCapabilities {
        external_partitions: crate::IngestorExternalPartitions::None,
        events: crate::DeclaredEvents::NONE,
        instancing: crate::IngestorInstancingCapability::Single,
        // An HTTP request's fields, as the server's header map keeps them: names in lowercase, every
        // value of a repeated field together under its name.
        headers: Some(HeaderModel::lowercase(HeaderLayout::RepeatsByName)),
        metadata: HTTP_ENDPOINT_METADATA,
        payload: crate::IngestorPayloadDeclaration::BYTES,
        host: IngestorHostPolicy {
            execution: IngestorExecution::EveryNode,
            drive: IngestorDrive::Requests,
            resolver: NodeResolverUse::Unused,
        },
        reference: IngestorReferenceKind::Endpoint(EndpointType::Http),
        position_class: PositionClass::None,
        acknowledgement_confirmation: AcknowledgementConfirmation::None,
        delivery: &[DeclaredDelivery::NO_ACK, DeclaredDelivery::ACK_REQUEST],
        quiesce: &[
            DeclaredQuiesce::REJECT,
            DeclaredQuiesce::ENDPOINT_BUFFER_IMMEDIATE,
            DeclaredQuiesce::ENDPOINT_BUFFER_AFTER_RESUME,
        ],
        // Clients send requests whenever they choose, and an endpoint can only answer them.
        rate_limit: crate::RateLimitDeclaration::Unheld,
        locator: None,
        options: &[],
        bounds: HTTP_ENDPOINT_INGESTOR_BOUNDS,
    };
}

impl IngestorEntityBody for HttpEndpointIngestor {
    fn reference(&self) -> IngestorReference<'_> {
        IngestorReference::Endpoint(&self.endpoint)
    }

    fn quiesce(&self) -> &IngestQuiesceMode {
        &self.quiesce
    }

    fn quiesce_mut(&mut self) -> &mut IngestQuiesceMode {
        &mut self.quiesce
    }

    fn acknowledgement(&self) -> IngestAcknowledgement<'_> {
        self.mode.acknowledgement()
    }
}

/// One change an `ALTER HTTP REQUEST INGESTOR` writes to the body of the ingestor it changes.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum HttpRequestIngestorChange {
    /// `SET METHOD '<method>'`.
    Method(String),
    /// `SET HEADERS { … }`.
    Headers(Vec<HttpRequestHeader>),
    /// `DROP HEADERS`: the request sends no header of its own.
    DropHeaders,
    /// `SET MAX BODY SIZE <bytes>`.
    MaxBodySize(PayloadSizeLimit),
    /// `DROP MAX BODY SIZE`: the declared default bounds a response again.
    DropMaxBodySize,
    /// `SET [RESPONSE FORMAT …] ON RESPONSE … ON RESPONSE ANY …`: the whole list of arms, with the
    /// clauses that say how they read a body.
    Responses(HttpResponseRules),
    /// `SET EVERY <duration>`.
    Every(DomainClockPeriod),
    /// `SET MODE <mode>`.
    Mode(HttpRequestIngestMode),
}

impl HttpRequestIngestorChange {
    /// Why dropping `option` from a body that does not write it does not apply.
    fn not_written(option: &'static str) -> error_stack::Report<crate::AlterIngestorError> {
        error_stack::Report::new(crate::AlterIngestorError::OptionNotWritten {
            kind: <HttpRequestIngestor as crate::IngestorEntityModel>::KIND,
            option,
        })
    }
}

impl crate::IngestorEntityChange for HttpRequestIngestorChange {
    type Entity = HttpRequestIngestor;

    fn apply_to(
        &self,
        entity: &mut HttpRequestIngestor,
    ) -> error_stack::Result<(), crate::AlterIngestorError> {
        match self {
            Self::Method(method) => entity.method = method.clone(),
            Self::Headers(headers) => entity.headers = headers.clone(),
            Self::DropHeaders => {
                if entity.headers.is_empty() {
                    return Err(Self::not_written("HEADERS"));
                }
                entity.headers.clear();
            }
            Self::MaxBodySize(limit) => entity.max_body_size = Some(*limit),
            Self::DropMaxBodySize => {
                if entity.max_body_size.take().is_none() {
                    return Err(Self::not_written(HTTP_MAX_BODY_SIZE_CLAUSE));
                }
            }
            Self::Responses(responses) => entity.responses = responses.clone(),
            Self::Every(every) => entity.every = *every,
            Self::Mode(mode) => entity.mode = mode.clone(),
        }
        Ok(())
    }

    fn to_canonical_plexus(&self) -> error_stack::Result<String, crate::CanonicalPlexusError> {
        let text = match self {
            Self::Method(method) => format!("SET METHOD {}", crate::string_literal(method)),
            Self::Headers(headers) => format!(
                "SET HEADERS {}",
                crate::canonical::request_headers_to_plexus(headers)
            ),
            Self::DropHeaders => "DROP HEADERS".to_owned(),
            Self::MaxBodySize(limit) => format!("SET MAX BODY SIZE {limit}"),
            Self::DropMaxBodySize => "DROP MAX BODY SIZE".to_owned(),
            Self::Responses(responses) => format!("SET {}", responses.to_canonical_plexus()),
            Self::Every(every) => format!(
                "SET EVERY {}",
                crate::canonical::duration_literal(every.as_nanos())
            ),
            Self::Mode(mode) => {
                format!("SET MODE {}", mode.acknowledgement().to_canonical_plexus())
            }
        };
        Ok(text)
    }
}

/// One change an `ALTER HTTP ENDPOINT INGESTOR` writes to the body of the ingestor it changes.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum HttpEndpointIngestorChange {
    /// `SET MODE <mode>`.
    Mode(EndpointIngestMode),
}

impl crate::IngestorEntityChange for HttpEndpointIngestorChange {
    type Entity = HttpEndpointIngestor;

    fn apply_to(
        &self,
        entity: &mut HttpEndpointIngestor,
    ) -> error_stack::Result<(), crate::AlterIngestorError> {
        match self {
            Self::Mode(mode) => entity.mode = mode.clone(),
        }
        Ok(())
    }

    fn to_canonical_plexus(&self) -> error_stack::Result<String, crate::CanonicalPlexusError> {
        let text = match self {
            Self::Mode(mode) => {
                format!("SET MODE {}", mode.acknowledgement().to_canonical_plexus())
            }
        };
        Ok(text)
    }
}

connector_ingestors! {
    connector Http = "HTTP";
    /// What an HTTP ingestor reads.
    pub enum HttpIngestor;
    /// The alterations of the ingestors that read an HTTP entity.
    pub enum HttpRequestIngestorAlteration;
    /// The entities an HTTP ingestor reads.
    pub enum HttpIngestorEntity {
        Request(HttpRequestIngestor => HttpRequestIngestorChange) = "REQUEST", "HTTP polling";
        Endpoint(HttpEndpointIngestor => HttpEndpointIngestorChange) = "ENDPOINT", "HTTP endpoint";
    }
}

/// The request an HTTP client sends for every published payload. The statement fixes its method,
/// its path and its headers, so every request the emitter sends has the same head and only its
/// body comes from what the emitter publishes.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct HttpRequestEmitter {
    pub mode: HttpRequestPublishingMode,
    pub client: ClientName,
    pub method: String,
    pub path: String,
    pub headers: Vec<HttpRequestHeader>,
    /// What each answer means, the `ON RESPONSE` arms in written order.
    pub responses: HttpResponseRules,
}

impl HttpRequestEmitter {
    /// Holds `HEADERS` to the fields a request can carry, reading each client secret from `client`.
    pub fn validate_headers(
        &self,
        client: &CreateClientHttp,
    ) -> error_stack::Result<(), HttpRequestHeadersError> {
        validate_request_headers(&self.headers, client)
    }
}

impl EmitterDeclaration for HttpRequestEmitter {
    const CAPABILITIES: EmitterEntityCapabilities = EmitterEntityCapabilities {
        events: crate::DeclaredEvents::NONE,
        instancing: crate::EmitterInstancingCapability::Instances,
        // The statement's `HEADERS` fix every request's fields, so no record writes one.
        headers: None,
        reference: EmitterReferenceKind::Client(ConnectorKind::Http),
        body: EmitterBodyForm::CodecOrWithoutBody,
        payload: super::EmitterPayloadFormat::Codec,
        batch: EmitterBatchLegality::Unavailable {
            reason: BatchUnavailability::OneRequestPerRecord,
        },
        requires_batch_transformation: false,
        publishing_modes: HttpRequestPublishingMode::KINDS,
        lost_in_flight: crate::LostInFlightDeclaration::Refused,
        locator: None,
        options: &[
            OptionDeclaration {
                keywords: "METHOD",
                presence: OptionPresence::Required,
                form: OptionForm::Value {
                    value: OptionValue::Text,
                    example: "METHOD 'POST'",
                },
            },
            OptionDeclaration {
                keywords: "PATH",
                presence: OptionPresence::Required,
                form: OptionForm::Value {
                    value: OptionValue::Text,
                    example: "PATH '/events'",
                },
            },
            OptionDeclaration {
                keywords: "HEADERS",
                presence: OptionPresence::Optional { default: None },
                form: OptionForm::Value {
                    value: OptionValue::RequestHeaders,
                    example: "HEADERS { 'content-type' = 'application/json' }",
                },
            },
            OptionDeclaration {
                keywords: HTTP_RESPONSE_ARM_CLAUSE,
                presence: OptionPresence::Required,
                form: OptionForm::Choice(&[
                    STATUS_ARMS,
                    OptionChoice {
                        name: HTTP_BODY_CONDITION_CLAUSE,
                        value: Some(OptionValue::ResponseBodyArms),
                        example: "RESPONSE FORMAT JSON MAX RESPONSE SIZE 64KiB ON RESPONSE 200 \
                                  WHERE JAQ '.ok == false' REFUSED CODE JAQ '.error' ON RESPONSE \
                                  2xx OK ON RESPONSE ANY RETRY",
                    },
                ]),
            },
        ],
        envelope: &[],
        external_code: Some(crate::ExternalCodeDeclaration {
            space: "the HTTP status, or the service's own code where an arm takes it from the body",
            form: "three decimal digits, or the service's own text of at most 128 bytes",
            example: "422",
            // The statement's `ON RESPONSE` arms name the outcome of every answer.
            outcomes: &[],
        }),
        bounds: HTTP_REQUEST_EMITTER_BOUNDS,
    };

    const EXTERNAL_ANSWERS: crate::ExternalAnswers = crate::ExternalAnswers::Statement;
}

impl EmitterEntityBody for HttpRequestEmitter {
    fn reference(&self) -> EmitterReference<'_> {
        EmitterReference::Client(EmitterClientReference {
            client: &self.client,
            connector: ConnectorKind::Http,
        })
    }

    fn client_mut(&mut self) -> Option<&mut ClientName> {
        Some(&mut self.client)
    }
}

/// One change an `ALTER HTTP REQUEST EMITTER` writes to the body of the emitter it changes.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum HttpRequestEmitterChange {
    /// `SET METHOD '<method>'`.
    Method(String),
    /// `SET PATH '<path>'`.
    Path(String),
    /// `SET HEADERS { … }`.
    Headers(Vec<HttpRequestHeader>),
    /// `DROP HEADERS`: every request sends no header of the application's.
    DropHeaders,
    /// `SET [RESPONSE FORMAT …] ON RESPONSE … ON RESPONSE ANY …`: the whole list of arms, with the
    /// clauses that say how they read a body.
    Responses(HttpResponseRules),
    /// `SET MODE <mode>`.
    Mode(HttpRequestPublishingMode),
}

impl crate::EmitterEntityChange for HttpRequestEmitterChange {
    type Entity = HttpRequestEmitter;

    fn apply_to(
        &self,
        entity: &mut HttpRequestEmitter,
    ) -> error_stack::Result<(), crate::AlterEmitterError> {
        match self {
            Self::Method(method) => entity.method = method.clone(),
            Self::Path(path) => entity.path = path.clone(),
            Self::Headers(headers) => entity.headers = headers.clone(),
            Self::DropHeaders => {
                if entity.headers.is_empty() {
                    return Err(Report::new(crate::AlterEmitterError::OptionNotWritten {
                        entity: <HttpRequestEmitter as crate::EmitterEntityModel>::KIND,
                        option: "HEADERS",
                    }));
                }
                entity.headers.clear();
            }
            Self::Responses(responses) => entity.responses = responses.clone(),
            Self::Mode(mode) => entity.mode = mode.clone(),
        }
        Ok(())
    }

    fn to_canonical_plexus(&self) -> error_stack::Result<String, crate::CanonicalPlexusError> {
        let text = match self {
            Self::Method(method) => format!("SET METHOD {}", crate::string_literal(method)),
            Self::Path(path) => format!("SET PATH {}", crate::string_literal(path)),
            Self::Headers(headers) => format!(
                "SET HEADERS {}",
                crate::canonical::request_headers_to_plexus(headers)
            ),
            Self::DropHeaders => "DROP HEADERS".to_owned(),
            Self::Responses(responses) => format!("SET {}", responses.to_canonical_plexus()),
            Self::Mode(mode) => format!("SET MODE {}", mode.publishing().to_canonical_plexus()),
        };
        Ok(text)
    }
}

connector_emitters! {
    connector Http = "HTTP";
    /// What an HTTP emitter writes.
    pub enum HttpEmitter;
    /// A publishing-policy change for one of this connector's emitter entities.
    pub enum HttpRequestEmitterMode;
    /// One change to the body of one of this connector's emitter entities.
    pub enum HttpEmitterChange;
    /// The entities an HTTP emitter writes.
    pub enum HttpEmitterEntity {
        Request(HttpRequestEmitter, HttpRequestPublishingMode, HttpRequestEmitterChange) = "REQUEST";
    }
}

super::publishing::emitter_modes! {
    pub enum HttpRequestPublishingMode {
        Ack { retry_policy: crate::EmitterRetryPolicy } => RequestAck,
    }
}

#[cfg(test)]
mod tests {
    use meticulous::{OptionExt as _, ResultExt as _};

    use super::*;
    use crate::ClientConfigEntry;

    fn client(secrets: &[(&str, &str)]) -> CreateClientHttp {
        let mut config = vec![
            ClientConfigEntry {
                key: "endpoint".to_string(),
                value: "https://api.example.com".to_string(),
            },
            ClientConfigEntry {
                key: "timeout_ms".to_string(),
                value: "5000".to_string(),
            },
        ];
        for (key, value) in secrets {
            config.push(ClientConfigEntry {
                key: (*key).to_string(),
                value: (*value).to_string(),
            });
        }
        CreateClientHttp {
            labels: Default::default(),
            max_requests: None,
            name: ClientName::parse("source").assured("a valid client name"),
            mount: None,
            config: config.into(),
        }
    }

    fn polling(headers: Vec<HttpRequestHeader>) -> HttpRequestIngestor {
        HttpRequestIngestor {
            client: ClientName::parse("source").assured("a valid client name"),
            method: "GET".to_string(),
            headers,
            max_body_size: None,
            responses: crate::HttpResponseRules::every_status(crate::HttpResponseOutcome::Retry),
            every: "1s".parse().assured("a valid period"),
            mode: HttpRequestIngestMode::NoAck,
            quiesce: IngestQuiesceMode::Suspend,
        }
    }

    fn literal(name: &str, value: &str) -> HttpRequestHeader {
        HttpRequestHeader {
            name: name.to_string(),
            value: HttpRequestHeaderValue::Literal(value.to_string()),
        }
    }

    fn secret(name: &str, key: &str) -> HttpRequestHeader {
        HttpRequestHeader {
            name: name.to_string(),
            value: HttpRequestHeaderValue::ClientSecret(key.to_string()),
        }
    }

    fn refusal(
        headers: Vec<HttpRequestHeader>,
        client: &CreateClientHttp,
    ) -> HttpRequestHeadersError {
        polling(headers)
            .validate_headers(client)
            .expect_err("the headers are refused")
            .current_context()
            .clone()
    }

    /// An emitter's fixed `HEADERS` are held to the rules a polled request's are, through the same
    /// validation.
    #[test]
    fn an_emitters_headers_are_held_to_the_rules_of_a_polled_requests() {
        let emitter = |headers| HttpRequestEmitter {
            mode: HttpRequestPublishingMode::Ack {
                retry_policy: crate::EmitterRetryPolicy {
                    pacing: crate::RetryPolicy {
                        backoff: "250ms".to_string(),
                        max_backoff: "30s".to_string(),
                    },
                    give_up_after: None,
                    lost_in_flight: None,
                },
            },
            client: ClientName::parse("source").assured("a valid client name"),
            method: "POST".to_string(),
            path: "/events".to_string(),
            headers,
            responses: crate::HttpResponseRules::every_status(crate::HttpResponseOutcome::Retry),
        };
        let declared = client(&[("secret.api_token", "Bearer fixture-token")]);
        emitter(vec![
            literal("accept", "application/json"),
            secret("authorization", "secret.api_token"),
        ])
        .validate_headers(&declared)
        .assured("a literal and a declared secret are valid");
        let refused = emitter(vec![literal("x-route", "a"), literal("X-Route", "b")])
            .validate_headers(&declared)
            .expect_err("a name written twice is refused");
        assert_eq!(
            refused.current_context(),
            &HttpRequestHeadersError::RepeatedName {
                name: "X-Route".to_string(),
            }
        );
    }

    #[test]
    fn polling_headers_read_literals_and_the_secrets_their_client_declares() {
        let declared = client(&[("secret.api_token", "Bearer fixture-token")]);
        polling(vec![
            literal("accept", "application/json"),
            secret("authorization", "secret.api_token"),
        ])
        .validate_headers(&declared)
        .assured("both fields can be sent");
    }

    #[test]
    fn a_polling_header_is_refused_for_a_secret_its_client_cannot_give_it() {
        let declared = client(&[("secret.padded", " fixture-padded")]);
        assert_eq!(
            refusal(vec![secret("authorization", "secret.absent")], &declared),
            HttpRequestHeadersError::UndeclaredSecret {
                name: "authorization".to_string(),
                key: "secret.absent".to_string(),
                client: ClientName::parse("source").assured("a valid client name"),
            }
        );
        assert_eq!(
            refusal(vec![secret("authorization", "timeout_ms")], &declared),
            HttpRequestHeadersError::NotSecret {
                name: "authorization".to_string(),
                key: "timeout_ms".to_string(),
            }
        );
        let invalid = refusal(vec![secret("authorization", "secret.padded")], &declared);
        assert_eq!(
            invalid,
            HttpRequestHeadersError::InvalidSecret {
                name: "authorization".to_string(),
                key: "secret.padded".to_string(),
            }
        );
        assert!(
            !invalid.to_string().contains("fixture-padded"),
            "a refusal names the key and never quotes its value: {invalid}"
        );
    }

    /// A template renders only where the ingestor opens, so the secret is held to being declared
    /// and the connector refuses at open what it renders to.
    #[test]
    fn a_templated_secret_is_held_only_to_being_declared() {
        let declared = client(&[("secret.mounted", "{{ tokens }}")]);
        polling(vec![secret("authorization", "secret.mounted")])
            .validate_headers(&declared)
            .assured("a template has no value to refuse yet");
    }

    #[test]
    fn a_polling_header_is_refused_for_a_name_or_value_no_request_can_carry() {
        let declared = client(&[("secret.api_token", "Bearer fixture-token")]);
        for name in ["bad name", "Host", ""] {
            assert_eq!(
                refusal(vec![literal(name, "value")], &declared),
                HttpRequestHeadersError::InvalidName {
                    name: name.to_string(),
                }
            );
        }
        assert_eq!(
            refusal(vec![literal("accept", "two\nlines")], &declared),
            HttpRequestHeadersError::InvalidValue {
                name: "accept".to_string(),
            }
        );
    }

    /// Writing a name twice would replace the first value on the wire while `SHOW CREATE` printed
    /// both, so the statement is refused instead, whichever form either value takes.
    #[test]
    fn a_polling_header_written_twice_is_refused_ignoring_letter_case() {
        let declared = client(&[("secret.api_token", "Bearer fixture-token")]);
        assert_eq!(
            refusal(
                vec![
                    literal("x-event", "one"),
                    secret("X-Event", "secret.api_token"),
                ],
                &declared,
            ),
            HttpRequestHeadersError::RepeatedName {
                name: "X-Event".to_string(),
            }
        );
    }

    #[test]
    fn polling_header_syntax_uses_the_request_representation_bounds() {
        let filler = "x".repeat(16 * 1024);
        let declared = client(&[("secret.filler", filler.as_str())]);
        polling(vec![
            literal("x-first", &filler),
            secret("x-second", "secret.filler"),
        ])
        .validate_headers(&declared)
        .assured("registry policy owns the byte cap; syntax checks representability");
        let headers = (0..=crate::HttpHeaderFields::MAXIMUM)
            .map(|index| literal(&format!("x-field-{index}"), "v"))
            .collect();
        assert_eq!(refusal(headers, &declared), HttpRequestHeadersError::Limit);
    }

    #[test]
    fn polling_declares_its_request_fields_and_its_response_bound() {
        let [method, headers, body_size, responses, every] =
            HttpRequestIngestor::CAPABILITIES.options
        else {
            panic!("HTTP polling declares five request options");
        };
        assert_eq!(method.keywords, "METHOD");
        assert_eq!(method.presence, OptionPresence::Required);
        assert!(matches!(
            method.form,
            OptionForm::Value {
                value: OptionValue::Text,
                ..
            }
        ));
        assert_eq!(headers.keywords, "HEADERS");
        assert_eq!(headers.presence, OptionPresence::Optional { default: None });
        assert!(matches!(
            headers.form,
            OptionForm::Value {
                value: OptionValue::RequestHeaders,
                ..
            }
        ));
        assert_eq!(body_size.keywords, "MAX BODY SIZE");
        let OptionPresence::Optional {
            default: Some(default),
        } = body_size.presence
        else {
            panic!("HTTP polling declares a default response bound");
        };
        assert_eq!(
            default
                .parse::<PayloadSizeLimit>()
                .assured("the declared default is a size literal"),
            HTTP_DEFAULT_MAX_BODY_SIZE
        );
        assert_eq!(responses.keywords, HTTP_RESPONSE_ARM_CLAUSE);
        assert_eq!(responses.presence, OptionPresence::Required);
        assert_eq!(every.keywords, "EVERY");
    }

    /// Both requests offer arms that judge by statuses alone and arms that also test the body. Only
    /// an emitter bounds the body beside its format: a poll's `MAX BODY SIZE` already does.
    #[test]
    fn both_requests_offer_arms_with_and_without_conditions_on_the_body() {
        for (options, bounds_the_body) in [
            (HttpRequestIngestor::CAPABILITIES.options, false),
            (HttpRequestEmitter::CAPABILITIES.options, true),
        ] {
            let responses = options
                .iter()
                .find(|option| option.keywords == HTTP_RESPONSE_ARM_CLAUSE)
                .assured("both requests declare their response arms");
            let status_arms = responses
                .choice("<statuses>")
                .assured("arms can judge by statuses alone");
            assert_eq!(status_arms.value, Some(OptionValue::ResponseArms));
            let body_arms = responses
                .choice(HTTP_BODY_CONDITION_CLAUSE)
                .assured("arms can test the body");
            assert_eq!(body_arms.value, Some(OptionValue::ResponseBodyArms));
            assert_eq!(
                body_arms.example.contains(HTTP_MAX_RESPONSE_SIZE_CLAUSE),
                bounds_the_body,
                "{}",
                body_arms.example
            );
        }
    }

    /// Both HTTP requests leave every answer's meaning to their statement's arms, so neither
    /// declares an outcome a reader could consult beside them.
    #[test]
    fn both_requests_leave_every_answers_outcome_to_the_statement() {
        assert_eq!(
            <HttpRequestIngestor as IngestorDeclaration>::EXTERNAL_ANSWERS,
            crate::ExternalAnswers::Statement
        );
        assert!(<HttpRequestIngestor as IngestorDeclaration>::EXTERNAL_OUTCOMES.is_empty());
        assert_eq!(
            <HttpRequestEmitter as EmitterDeclaration>::EXTERNAL_ANSWERS,
            crate::ExternalAnswers::Statement
        );
        let code = HttpRequestEmitter::CAPABILITIES
            .external_code
            .assured("an HTTP emitter's errors carry the status");
        assert!(code.outcomes.is_empty());
        let responses = HttpRequestEmitter::CAPABILITIES
            .options
            .last()
            .assured("the emitter declares its request options");
        assert_eq!(responses.keywords, HTTP_RESPONSE_ARM_CLAUSE);
        assert_eq!(responses.presence, OptionPresence::Required);
    }

    #[test]
    fn an_endpoint_declares_the_node_settings_that_bound_each_request() {
        let bounds = HttpEndpointIngestor::CAPABILITIES.bounds;
        let [head, header_lines, body, intake, unresolved, retained] = bounds.buffers else {
            panic!(
                "an HTTP endpoint declares head, header-line, body and intake bounds, the ACK \
                 window and the pause buffer"
            );
        };
        assert_eq!(
            head.bound,
            BufferBound::Bounded {
                capacity: BufferCapacity::NodeSetting("public-listener-http1-max-header-bytes"),
                overflow: BufferOverflow::RefuseOversized,
            }
        );
        assert_eq!(
            header_lines.bound,
            BufferBound::Bounded {
                capacity: BufferCapacity::NodeSetting("public-listener-http1-max-headers"),
                overflow: BufferOverflow::RefuseOversized,
            }
        );
        assert_eq!(
            body.bound,
            BufferBound::Bounded {
                capacity: BufferCapacity::NodeSetting("endpoint-http-max-request-body-bytes"),
                overflow: BufferOverflow::RefuseOversized,
            }
        );
        assert_eq!(
            intake.bound,
            BufferBound::Bounded {
                capacity: BufferCapacity::NodeSetting("execution-data-memory-bytes"),
                overflow: BufferOverflow::Backpressure,
            }
        );
        assert_eq!(
            unresolved.bound,
            BufferBound::Bounded {
                capacity: BufferCapacity::Acknowledgements {
                    description: "MODE ACK MAX",
                    unit: crate::BufferLimitUnit::Requests,
                    scope: crate::BufferLimitScope::PerOwner,
                    additional: 0
                },
                overflow: BufferOverflow::RefuseRequest,
            }
        );
        assert_eq!(
            retained.bound,
            BufferBound::Bounded {
                capacity: BufferCapacity::QuiesceBytes,
                overflow: BufferOverflow::RefuseRequest,
            }
        );
        let [head, request_body, acknowledgement, unacknowledged_resume] = bounds.waits else {
            panic!("an HTTP endpoint declares head, body, acknowledgement and resume waits");
        };
        assert_eq!(
            head.bound,
            WaitBound::NodeSetting {
                setting: "public-listener-http1-request-head-timeout",
                expiry: "closes the connection without an answer",
            }
        );
        assert_eq!(
            request_body.bound,
            WaitBound::NodeSetting {
                setting: "endpoint-http-request-body-timeout",
                expiry: "refuses the request as timed out",
            }
        );
        assert_eq!(
            acknowledgement.bound,
            WaitBound::Clause(
                "ACK TIMEOUT from complete body arrival, client disconnect, or intake ending"
            )
        );
        assert_eq!(
            unacknowledged_resume.bound,
            WaitBound::Clause(
                "resume, the ingestor's next run, client disconnect, or intake ending"
            )
        );
        assert_eq!(bounds.deadline_keys(), Vec::new());
    }

    /// A codec over a one-field schema that reads `format`, with an `ON INGESTION` program when
    /// `transforms` says so.
    fn jaq_codec(format: crate::CodecJaqFormat, transforms: bool) -> crate::CreateCodec {
        crate::CreateCodec {
            labels: Default::default(),
            name: crate::CodecName::parse("events_codec").assured("a valid codec name"),
            wire_format: crate::CodecWireFormat::JaqNative {
                format,
                transformations: crate::CodecJaqTransformations {
                    on_ingestion: transforms.then(|| ".".to_string()),
                    on_emitting: (!transforms).then(|| ".".to_string()),
                    on_emitting_batch: None,
                },
            },
            schema: crate::SchemaName::parse("events").assured("a valid schema name"),
            encoding_rules: Vec::new(),
        }
    }

    #[test]
    fn a_codec_that_reads_value_by_value_needs_its_clients_idle_timeout_ms() {
        let streaming = jaq_codec(crate::CodecJaqFormat::Json, true);
        let refused = polling(Vec::new())
            .validate_answer_reading(&client(&[]), &streaming)
            .expect_err("a silence of the answer has no bound");
        assert!(matches!(
            refused.current_context(),
            HttpRequestAnswerError::IdleTimeoutRequired { client, codec }
                if client.as_str() == "source" && codec.as_str() == "events_codec"
        ));
        assert!(
            refused
                .to_string()
                .contains("client 'source' does not set idle_timeout_ms"),
            "{refused}"
        );

        let mut bounded = client(&[]);
        bounded.config.global.push(ClientConfigEntry {
            key: "idle_timeout_ms".to_string(),
            value: "1000".to_string(),
        });
        polling(Vec::new())
            .validate_answer_reading(&bounded, &streaming)
            .assured("the client bounds each silence");
        for whole in [
            jaq_codec(crate::CodecJaqFormat::Yaml, true),
            jaq_codec(crate::CodecJaqFormat::Json, false),
        ] {
            polling(Vec::new())
                .validate_answer_reading(&client(&[]), &whole)
                .assured("a codec that reads the answer whole needs no idle deadline");
        }
        judging_bodies()
            .validate_answer_reading(&client(&[]), &streaming)
            .assured("arms that test the body have it read whole, so it needs no idle deadline");
    }

    /// Polls and emitters both read `idle_timeout_ms`, so it is written once, in `CONFIG`, and a
    /// client that sets it in `INGESTOR` is refused naming the block it belongs in.
    #[test]
    fn idle_timeout_ms_is_a_setting_every_use_of_the_client_shares() {
        let schema = CreateClientHttp::<u64>::DECLARATION.config;
        let idle = ClientConfigEntry {
            key: "idle_timeout_ms".to_string(),
            value: "1000".to_string(),
        };
        let mut shared = client(&[]);
        shared.config.global.push(idle.clone());
        schema
            .validate_blocks(ConnectorKind::Http, &shared.config)
            .assured("idle_timeout_ms is written in CONFIG");

        let mut misplaced = client(&[]);
        misplaced.config.ingestor = Some(vec![idle]);
        let refusal = schema
            .validate_blocks(ConnectorKind::Http, &misplaced.config)
            .expect_err("idle_timeout_ms no longer belongs to the INGESTOR block");
        assert!(matches!(
            refusal.current_context(),
            crate::ClientConfigSchemaError::WrongBlock {
                key,
                expected: crate::ClientConfigBlock::Global,
                found: crate::ClientConfigBlock::Ingestor,
            } if key == "idle_timeout_ms"
        ));
        assert_eq!(
            refusal.current_context().to_string(),
            "client config key 'idle_timeout_ms' belongs in CONFIG, found in INGESTOR"
        );
    }

    /// A poll whose arms test the body of a 200 answer.
    fn judging_bodies() -> HttpRequestIngestor {
        let responses = crate::HttpResponseRules {
            body: Some(crate::HttpJudgedBody {
                format: crate::HttpResponseFormat::Json,
                max_size: None,
            }),
            arms: vec![crate::HttpResponseArm {
                statuses: vec![crate::HttpStatusPattern::Status(200)],
                condition: Some(crate::HttpBodyCondition {
                    matcher: ".ok == false".to_string(),
                    code: None,
                }),
                outcome: crate::HttpResponseOutcome::Refused,
            }],
            any: crate::HttpResponseOutcome::Ok,
        };
        HttpRequestIngestor {
            responses,
            ..polling(Vec::new())
        }
    }

    #[test]
    fn max_body_size_bounds_each_value_only_for_a_codec_that_reads_value_by_value() {
        let mut ingestor = polling(Vec::new());
        ingestor.max_body_size = Some("64KiB".parse().assured("a valid size"));
        let streaming = ingestor.body_reading(&jaq_codec(crate::CodecJaqFormat::Cbor, true));
        assert_eq!(
            streaming.to_string(),
            "read value by value, MAX BODY SIZE 64KiB for each value"
        );
        let whole = ingestor.body_reading(&jaq_codec(crate::CodecJaqFormat::Toml, true));
        assert_eq!(
            whole.to_string(),
            "read whole, MAX BODY SIZE 64KiB for the whole response"
        );
        assert_eq!(
            polling(Vec::new())
                .body_reading(&jaq_codec(crate::CodecJaqFormat::Json, true))
                .to_string(),
            "read value by value, MAX BODY SIZE 16MiB for each value"
        );
        assert_eq!(
            judging_bodies()
                .body_reading(&jaq_codec(crate::CodecJaqFormat::Json, true))
                .to_string(),
            "read whole, MAX BODY SIZE 16MiB for the whole response",
            "arms that test the body need all of it before any of it is decoded"
        );
    }
}
