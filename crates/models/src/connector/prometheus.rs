//! The Prometheus connector's vocabulary.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** The Prometheus client Model with the `CONFIG` keys it declares and the API root
//!   its address names, the query ingestor Model with its delivery mode and response bound, and what
//!   each declares, which includes the sample a query ingestor delivers, the metadata beside it and
//!   the outcomes of the API's answers. Client declarations also own public configuration keys, types
//!   and confidentiality.
//! - **Depends on.** The shared ingestor and client declarations, the HTTP transport's request
//!   timeout, the URL Standard parser, the domain clock's period, the byte size a limit holds and
//!   the names a body references.
//! - **Must not know.** The Prometheus HTTP API's endpoints, how a client is built or an answer is
//!   read, or how a query is evaluated on its cadence.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use error_stack::{Report, ResultExt as _};
use meticulous::ResultExt as _;
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use url::Url;

mod error_type;
mod exposition;
mod sample;

pub use error_type::PrometheusErrorType;
pub use exposition::{
    PROMETHEUS_DOMAIN_LABEL, PROMETHEUS_EMITTER_LABEL, PROMETHEUS_HISTOGRAM_BUCKET_LABEL,
    PROMETHEUS_RESERVED_LABELS, PrometheusEmitter, PrometheusEmitterChange, PrometheusEmitterMode,
    PrometheusExpositionEmitter, PrometheusExpositionEmitterChange, PrometheusExpositionMetric,
    PrometheusExpositionPublishingMode, PrometheusHistogramBuckets,
    PrometheusHistogramBucketsError, PrometheusLabelName, PrometheusMetricKind,
    PrometheusMetricName,
};
pub(super) use exposition::{
    emitter_entity_capabilities, emitter_external_answers, emitter_external_outcomes,
    emitter_store_encodings,
};
pub use sample::{
    PROMETHEUS_VECTOR_RESULT, PrometheusNonFiniteValue, PrometheusSample, PrometheusSampleValue,
    PrometheusSampleValueError, PrometheusUnsupportedResult,
};

use super::{
    bounds::{
        BufferBound, BufferCapacity, BufferCounting, BufferName, BufferOverflow, DeclaredBounds,
        DeclaredBuffer, DeclaredWait, OmittedDeadline, WaitBound,
    },
    configured_client::configured_client,
    entity_union::connector_ingestors,
};
use crate::{
    AcknowledgementConfirmation, ByteSizeUnit, ClientConfigEntry, ClientConfigKey,
    ClientConfigReader, ClientName, ConnectorKind, ConnectorOutcome, DeclaredDelivery,
    DeclaredIntakeBatch, DeclaredPolls, DeclaredQuiesce, DomainClockPeriod,
    ExternalOutcomeDeclaration, ExternalResponseCode, FirstPoll, IngestAcknowledgement,
    IngestQuiesceMode, IngestorDeclaration, IngestorDrive, IngestorEntityBody,
    IngestorEntityCapabilities, IngestorExecution, IngestorHostPolicy, IngestorMetadataDeclaration,
    IngestorMetadataField, IngestorMetadataType, IngestorReference, IngestorReferenceKind,
    NodeResolverUse, OptionDeclaration, OptionForm, OptionPresence, OptionValue, PayloadSizeLimit,
    PollIntakeBatch, PositionClass,
};

configured_client!(Prometheus: unpooled, CreateClientPrometheus => PrometheusConfigEntry);

/// Why a Prometheus client's `CONFIG { … }` block cannot configure a query ingestor. Each error
/// names the key at fault and never quotes a value, which can name a credential's file.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum PrometheusClientConfigError {
    #[error("invalid {connector} client CONFIG", connector = ConnectorKind::Prometheus)]
    Schema,
    #[error("invalid {connector} client config key 'addr'", connector = ConnectorKind::Prometheus)]
    Address,
}

/// Why a Prometheus client's `addr` is not the root of an HTTP API.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum PrometheusApiRootError {
    #[error("it is not a URL")]
    NotUrl,
    #[error("the URL's scheme is not http or https")]
    Scheme,
    #[error("the URL has a query string")]
    Query,
    #[error("the URL has a fragment")]
    Fragment,
}

/// The root of the Prometheus HTTP API a client's `addr` names: an `http` or `https` URL whose
/// path is the prefix the API is served under, such as `/monitoring` behind a reverse proxy.
///
/// It carries no query string, which every query replaces with its own, and no fragment, which no
/// request carries, so a query goes to exactly the root the client names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrometheusApiRoot(Url);

impl PrometheusApiRoot {
    /// The root `addr` names, as the URL Standard parses it.
    pub fn parse(addr: &str) -> Result<Self, Report<PrometheusApiRootError>> {
        let url = Url::parse(addr).change_context(PrometheusApiRootError::NotUrl)?;
        if !matches!(url.scheme(), "http" | "https") {
            return Err(Report::new(PrometheusApiRootError::Scheme));
        }
        if url.query().is_some() {
            return Err(Report::new(PrometheusApiRootError::Query));
        }
        if url.fragment().is_some() {
            return Err(Report::new(PrometheusApiRootError::Fragment));
        }
        Ok(Self(url))
    }

    /// Validate the shared key declaration, then the API-root rule this connector owns.
    /// Resource-file templates remain declarations until the host resolves their mount.
    pub fn of_client_config(
        config: &[ClientConfigEntry],
    ) -> Result<Self, Report<PrometheusClientConfigError>> {
        let schema = CreateClientPrometheus::<u64>::DECLARATION.config;
        schema
            .validate(config)
            .change_context(PrometheusClientConfigError::Schema)?;
        let reader = ClientConfigReader::new(ConnectorKind::Prometheus, schema, config);
        let addr = reader
            .required(&nervix_connector_prometheus_declarations::ADDR)
            .verified("the schema requires the address");
        Self::parse(addr).change_context(PrometheusClientConfigError::Address)
    }

    /// The URL of the root.
    pub fn url(&self) -> &Url {
        &self.0
    }
}

/// The most bytes of one query response a poll reads where its statement leaves `MAX BODY SIZE`
/// out.
///
/// A policy input: room for tens of thousands of samples with their labels, while the response a
/// poll holds for decoding stays a small share of a node's memory.
pub const PROMETHEUS_DEFAULT_MAX_BODY_SIZE: PayloadSizeLimit =
    match PayloadSizeLimit::new(nonzero_ext::nonzero!(16u64), ByteSizeUnit::MiB) {
        Some(limit) => limit,
        None => panic!("16 MiB fits in a 64-bit byte count"),
    };

/// One PromQL query a Prometheus client evaluates on a cadence of domain time.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct PrometheusQueryIngestor {
    pub client: ClientName,
    pub query: String,
    /// `MAX BODY SIZE <bytes>`, where the statement writes it. A statement that leaves it out reads
    /// at most [`PROMETHEUS_DEFAULT_MAX_BODY_SIZE`].
    pub max_body_size: Option<PayloadSizeLimit>,
    pub every: DomainClockPeriod,
    pub mode: PrometheusIngestMode,
    pub quiesce: IngestQuiesceMode,
}

impl PrometheusQueryIngestor {
    /// The most bytes of one query response a poll reads: the statement's `MAX BODY SIZE`, or the
    /// declared default where it writes none.
    pub fn max_body_size_in_effect(&self) -> PayloadSizeLimit {
        self.max_body_size
            .unwrap_or(PROMETHEUS_DEFAULT_MAX_BODY_SIZE)
    }
}

/// The samples of one poll the host takes in together, which is the ingest group a node holds by
/// default.
const QUERY_INTAKE_BATCH: DeclaredIntakeBatch = DeclaredIntakeBatch {
    holds: "samples the host takes in as one intake batch",
    messages: 1024,
    unit: crate::BufferLimitUnit::Samples,
    unit_text: "samples",
};

/// The buffer that holds the answer of one query.
pub const PROMETHEUS_QUERY_RESPONSE: BufferName = BufferName::new("query_response");

/// What the connector of a PROMETHEUS QUERY holds and how long it waits.
const PROMETHEUS_INGESTOR_BOUNDS: DeclaredBounds = DeclaredBounds {
    buffers: &[
        super::bounds::HTTP2_RESPONSE_WINDOW,
        DeclaredBuffer {
            name: PROMETHEUS_QUERY_RESPONSE,
            owner: crate::BufferOwner::Operation,
            counting: BufferCounting::Measured,
            holds: "the query response",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::ResponseBody("MAX BODY SIZE"),
                overflow: BufferOverflow::FailPoll,
            },
        },
        QUERY_INTAKE_BATCH.buffer(),
    ],
    waits: &[DeclaredWait {
        wait: "a query: name resolution, connection, TLS and the response",
        bound: WaitBound::Key {
            key: ClientConfigKey::TIMEOUT,
            omitted: OmittedDeadline::Required,
        },
    }],
    driver_limits: &[
        "HTTP/1.1 response heads above 100 fields or 417,792 bytes, and HTTP/2 header lists of \
         16,384 bytes or more as HTTP/2 counts them, are refused.",
    ],
};

/// The statement's query and the instant its poll evaluated it at, the same for every sample of one
/// poll.
const PROMETHEUS_QUERY_METADATA: IngestorMetadataDeclaration = IngestorMetadataDeclaration::new(&[
    IngestorMetadataField::new("query", IngestorMetadataType::String),
    IngestorMetadataField::new("evaluated_at", IngestorMetadataType::Datetime),
]);

/// A query answer carries each sample's labels, which its payload holds, and no transport headers
/// of its own, so a query ingestor reads none.
impl IngestorDeclaration for PrometheusQueryIngestor {
    const CAPABILITIES: IngestorEntityCapabilities = IngestorEntityCapabilities {
        external_partitions: crate::IngestorExternalPartitions::None,
        events: crate::DeclaredEvents::NONE,
        instancing: crate::IngestorInstancingCapability::Single,
        headers: None,
        metadata: PROMETHEUS_QUERY_METADATA,
        payload: crate::IngestorPayloadDeclaration::BYTES,
        host: IngestorHostPolicy {
            execution: IngestorExecution::ScheduledNode,
            drive: IngestorDrive::Polls(DeclaredPolls {
                first: FirstPoll::AfterOnePeriod,
                // Each intake batch fills at most one ingest group, so a vector of any size enters
                // the graph group by group.
                batch: PollIntakeBatch::Declared(QUERY_INTAKE_BATCH),
            }),
            resolver: NodeResolverUse::Required,
        },
        reference: IngestorReferenceKind::Client(ConnectorKind::Prometheus),
        position_class: PositionClass::None,
        acknowledgement_confirmation: AcknowledgementConfirmation::None,
        delivery: &[DeclaredDelivery::NO_ACK],
        quiesce: &[DeclaredQuiesce::SUSPEND, DeclaredQuiesce::BUFFER],
        rate_limit: crate::RateLimitDeclaration::Paced,
        locator: None,
        options: &[
            OptionDeclaration {
                keywords: "QUERY",
                presence: OptionPresence::Required,
                form: OptionForm::Value {
                    value: OptionValue::Text,
                    example: "QUERY 'up'",
                },
            },
            OptionDeclaration {
                keywords: "MAX BODY SIZE",
                presence: OptionPresence::Optional {
                    default: Some("16MiB"),
                },
                form: OptionForm::Value {
                    value: OptionValue::Size,
                    example: "MAX BODY SIZE 16MiB",
                },
            },
            OptionDeclaration {
                keywords: "EVERY",
                presence: OptionPresence::Required,
                form: OptionForm::Value {
                    value: OptionValue::Duration,
                    example: "EVERY 15s",
                },
            },
        ],
        bounds: PROMETHEUS_INGESTOR_BOUNDS,
    };

    /// What an answer that refuses a query means: by its HTTP status, or else by the `errorType` of
    /// the API's own words. A server that refuses the client access refuses every query of it, and a
    /// query the API finds invalid stays invalid, so only an operator repairs either. An answer that
    /// matches neither way is transient, such as a server error's page.
    const EXTERNAL_OUTCOMES: &'static [ExternalOutcomeDeclaration] = &[
        ExternalOutcomeDeclaration {
            answer: ExternalResponseCode::Number(401),
            outcome: ConnectorOutcome::Misconfiguration,
        },
        ExternalOutcomeDeclaration {
            answer: ExternalResponseCode::Number(403),
            outcome: ConnectorOutcome::Misconfiguration,
        },
        ExternalOutcomeDeclaration {
            answer: ExternalResponseCode::Code("bad_data"),
            outcome: ConnectorOutcome::Misconfiguration,
        },
        ExternalOutcomeDeclaration {
            answer: ExternalResponseCode::Code("timeout"),
            outcome: ConnectorOutcome::Transient,
        },
        ExternalOutcomeDeclaration {
            answer: ExternalResponseCode::Code("canceled"),
            outcome: ConnectorOutcome::Transient,
        },
        ExternalOutcomeDeclaration {
            answer: ExternalResponseCode::Code("unavailable"),
            outcome: ConnectorOutcome::Transient,
        },
        ExternalOutcomeDeclaration {
            answer: ExternalResponseCode::Code("internal"),
            outcome: ConnectorOutcome::Transient,
        },
        ExternalOutcomeDeclaration {
            answer: ExternalResponseCode::Code("execution"),
            outcome: ConnectorOutcome::Transient,
        },
    ];
}

impl IngestorEntityBody for PrometheusQueryIngestor {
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

/// How a query's results are delivered. A result is read again on the next evaluation, so none
/// waits on an acknowledgement.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum PrometheusIngestMode {
    NoAck,
}

impl PrometheusIngestMode {
    pub const fn acknowledgement(&self) -> IngestAcknowledgement<'_> {
        match self {
            Self::NoAck => IngestAcknowledgement::Unacknowledged,
        }
    }
}

/// One change an `ALTER PROMETHEUS QUERY INGESTOR` writes to the body of the ingestor it changes.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum PrometheusQueryIngestorChange {
    /// `SET QUERY '<promql>'`.
    Query(String),
    /// `SET MAX BODY SIZE <bytes>`.
    MaxBodySize(PayloadSizeLimit),
    /// `DROP MAX BODY SIZE`: the declared default bounds a response again.
    DropMaxBodySize,
    /// `SET EVERY <duration>`.
    Every(DomainClockPeriod),
    /// `SET MODE <mode>`.
    Mode(PrometheusIngestMode),
}

impl crate::IngestorEntityChange for PrometheusQueryIngestorChange {
    type Entity = PrometheusQueryIngestor;

    fn apply_to(
        &self,
        entity: &mut PrometheusQueryIngestor,
    ) -> error_stack::Result<(), crate::AlterIngestorError> {
        match self {
            Self::Query(query) => entity.query = query.clone(),
            Self::MaxBodySize(limit) => entity.max_body_size = Some(*limit),
            Self::DropMaxBodySize => {
                if entity.max_body_size.take().is_none() {
                    return Err(error_stack::Report::new(
                        crate::AlterIngestorError::OptionNotWritten {
                            kind: <PrometheusQueryIngestor as crate::IngestorEntityModel>::KIND,
                            option: "MAX BODY SIZE",
                        },
                    ));
                }
            }
            Self::Every(every) => entity.every = *every,
            Self::Mode(mode) => entity.mode = mode.clone(),
        }
        Ok(())
    }

    fn to_canonical_plexus(&self) -> error_stack::Result<String, crate::CanonicalPlexusError> {
        let text = match self {
            Self::Query(query) => format!("SET QUERY {}", crate::string_literal(query)),
            Self::MaxBodySize(limit) => format!("SET MAX BODY SIZE {limit}"),
            Self::DropMaxBodySize => "DROP MAX BODY SIZE".to_owned(),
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

connector_ingestors! {
    connector Prometheus = "PROMETHEUS";
    /// What a Prometheus ingestor reads.
    pub enum PrometheusIngestor;
    /// The alterations of the ingestors that read a Prometheus entity.
    pub enum PrometheusQueryIngestorAlteration;
    /// The entities a Prometheus ingestor reads.
    pub enum PrometheusIngestorEntity {
        Query(PrometheusQueryIngestor => PrometheusQueryIngestorChange) = "QUERY", "Prometheus";
    }
}

#[cfg(test)]
mod tests {
    use strum::IntoEnumIterator as _;

    use super::*;

    fn entry(key: &str, value: &str) -> ClientConfigEntry {
        ClientConfigEntry {
            key: key.to_string(),
            value: value.to_string(),
        }
    }

    /// The smallest configuration a Prometheus client can be created with.
    fn minimal() -> Vec<ClientConfigEntry> {
        vec![
            entry("addr", "http://prometheus.example.com:9090"),
            entry("timeout_ms", "5000"),
        ]
    }

    fn refusal(config: &[ClientConfigEntry]) -> Report<PrometheusClientConfigError> {
        let Err(report) = PrometheusApiRoot::of_client_config(config) else {
            panic!("the configuration {config:?} must be refused");
        };
        report
    }

    /// The default the declaration publishes for `MAX BODY SIZE` is the bound a statement that
    /// leaves it out reads with.
    #[test]
    fn the_declared_response_bound_default_is_the_one_in_effect() {
        let [_, max_body_size, _] = PrometheusQueryIngestor::CAPABILITIES.options else {
            panic!("a query ingestor declares QUERY, MAX BODY SIZE and EVERY");
        };
        assert_eq!(max_body_size.keywords, "MAX BODY SIZE");
        let OptionPresence::Optional {
            default: Some(default),
        } = &max_body_size.presence
        else {
            panic!("MAX BODY SIZE is optional with a declared default");
        };
        let declared = default
            .parse::<PayloadSizeLimit>()
            .assured("the declared default is a size literal");
        assert_eq!(declared, PROMETHEUS_DEFAULT_MAX_BODY_SIZE);
    }

    /// A server that refuses access and a query the API finds invalid are the setup's, and the other
    /// words the API names a refusal with are its own troubles.
    #[test]
    fn the_declared_outcomes_are_the_refusals_an_operator_repairs_and_every_word_of_the_api() {
        let outcome = |answer, outcome| ExternalOutcomeDeclaration { answer, outcome };
        let kind = <PrometheusQueryIngestor as crate::IngestorEntityModel>::KIND;
        let declared = IngestorEntityCapabilities::external_outcomes_of(kind);
        assert_eq!(
            declared,
            &[
                outcome(
                    ExternalResponseCode::Number(401),
                    ConnectorOutcome::Misconfiguration,
                ),
                outcome(
                    ExternalResponseCode::Number(403),
                    ConnectorOutcome::Misconfiguration,
                ),
                outcome(
                    ExternalResponseCode::Code("bad_data"),
                    ConnectorOutcome::Misconfiguration,
                ),
                outcome(
                    ExternalResponseCode::Code("timeout"),
                    ConnectorOutcome::Transient,
                ),
                outcome(
                    ExternalResponseCode::Code("canceled"),
                    ConnectorOutcome::Transient,
                ),
                outcome(
                    ExternalResponseCode::Code("unavailable"),
                    ConnectorOutcome::Transient,
                ),
                outcome(
                    ExternalResponseCode::Code("internal"),
                    ConnectorOutcome::Transient,
                ),
                outcome(
                    ExternalResponseCode::Code("execution"),
                    ConnectorOutcome::Transient,
                ),
            ]
        );

        let mut words = Vec::new();
        for row in declared {
            if let ExternalResponseCode::Code(word) = row.answer {
                let error_type: PrometheusErrorType = word
                    .parse()
                    .assured("every declared word is an error type of the vocabulary");
                words.push(error_type);
            }
        }
        let vocabulary: Vec<PrometheusErrorType> = PrometheusErrorType::iter().collect();
        assert_eq!(
            words, vocabulary,
            "every error type of the vocabulary has exactly one row"
        );
    }

    #[test]
    fn an_api_root_is_an_http_or_https_url_without_a_query_or_fragment() {
        for addr in [
            "http://prometheus:9090",
            "https://prometheus.example.com",
            "https://prometheus.example.com/monitoring/",
            "http://[::1]:9090/prometheus",
            "http://user:secret@prometheus:9090",
        ] {
            let root = PrometheusApiRoot::parse(addr).assured(
                "each table entry is an http or https URL with neither query nor fragment",
            );
            assert_eq!(
                root.url(),
                &Url::parse(addr).assured("the same text parsed above")
            );
        }

        for (addr, expected) in [
            ("prometheus:9090", PrometheusApiRootError::Scheme),
            (
                "ftp://prometheus.example.com",
                PrometheusApiRootError::Scheme,
            ),
            ("127.0.0.1:9090", PrometheusApiRootError::NotUrl),
            ("http://", PrometheusApiRootError::NotUrl),
            ("", PrometheusApiRootError::NotUrl),
            (
                "http://prometheus:9090/?stale=true",
                PrometheusApiRootError::Query,
            ),
            ("http://prometheus:9090/?", PrometheusApiRootError::Query),
            (
                "http://prometheus:9090/#graph",
                PrometheusApiRootError::Fragment,
            ),
        ] {
            let Err(report) = PrometheusApiRoot::parse(addr) else {
                panic!("'{addr}' must not be an API root");
            };
            assert_eq!(report.current_context(), &expected, "{addr}");
        }
    }

    #[test]
    fn a_client_config_names_its_api_root_once_every_key_is_declared_and_valid() {
        let root = PrometheusApiRoot::of_client_config(&minimal())
            .assured("the minimal configuration sets addr and a positive timeout_ms");
        assert_eq!(root.url().as_str(), "http://prometheus.example.com:9090/");

        let full = [
            entry("addr", "https://prometheus.example.com/monitoring"),
            entry("timeout_ms", "30000"),
            entry("tls_ca_file", "{{ certs }}/ca.pem"),
            entry("tls_cert_file", "{{ certs }}/client.pem"),
            entry("tls_key_file", "{{ certs }}/client-key.pem"),
        ];
        let root = PrometheusApiRoot::of_client_config(&full)
            .assured("every declared key is set once with a valid value");
        assert_eq!(
            root.url().as_str(),
            "https://prometheus.example.com/monitoring"
        );
    }

    #[test]
    fn a_client_config_keeps_the_rule_an_invalid_value_breaks_beneath_its_key() {
        let address = refusal(&[
            entry("addr", "http://prometheus:9090/?stale=true"),
            entry("timeout_ms", "5000"),
        ]);
        assert_eq!(
            address.current_context(),
            &PrometheusClientConfigError::Address
        );
        assert_eq!(
            address.downcast_ref::<PrometheusApiRootError>(),
            Some(&PrometheusApiRootError::Query)
        );
        assert_eq!(
            format!("{address:#}"),
            "invalid PROMETHEUS client config key 'addr': the URL has a query string"
        );
    }

    #[test]
    fn connector_diagnostics_name_the_prometheus_configuration() {
        assert_eq!(
            PrometheusClientConfigError::Schema.to_string(),
            "invalid PROMETHEUS client CONFIG"
        );
        assert_eq!(
            PrometheusClientConfigError::Address.to_string(),
            "invalid PROMETHEUS client config key 'addr'"
        );
    }
}
