//! Why the registry refused a change.
//!
//! Layer: decisions.
//!
//! - **Owns.** The one error every registry decision returns, and the node, route and field each
//!   variant names.
//! - **Depends on.** The vocabulary the variants quote.
//! - **Must not know.** How a caller reports or recovers from a refusal.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use std::{
    fmt,
    num::{NonZeroU16, NonZeroU64},
};

use error_stack::{Context, Report};
use nervix_models::{
    ClientName, CodecName, ConnectorKind, DomainName, EmitterEntityKind, EndpointName,
    EndpointType, ErrorArmPosition, FieldName, IngestorEntityKind, IngestorMetadataType,
    MessageErrorClass, ModelKind, ModelName, NodeParametrization, ParametrizerName, ReingestorName,
    RelayName, VhostName,
};
use nervix_vm::program::WindowAggregateFunction;
use thiserror::Error;

use crate::registry::graph_loop::GraphLoop;

/// The kind of processor whose named key a refusal names: the kind constructs the key under its
/// own clause.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display)]
pub enum KeyedProcessorKind {
    #[strum(serialize = "deduplicator")]
    Deduplicator,
    #[strum(serialize = "reorderer")]
    Reorderer,
    /// One side of a correlator, which constructs the key from its own record.
    #[strum(serialize = "correlator")]
    Correlator(nervix_models::CorrelatorSide),
}

impl KeyedProcessorKind {
    /// The clause that declares the kind's key, as its statement writes it.
    pub const fn clause(self) -> &'static str {
        match self {
            Self::Deduplicator => "DEDUPLICATE ON",
            Self::Reorderer => "BY",
            Self::Correlator(nervix_models::CorrelatorSide::Left) => "CORRELATE BY LEFT",
            Self::Correlator(nervix_models::CorrelatorSide::Right) => "CORRELATE BY RIGHT",
        }
    }
}

/// The metadata fields an ingestor entity declares, as a refusal names them after the entity's
/// phrase: "declare only metadata.status and metadata.polled_at", or "declare no metadata field".
struct DeclaredIngestorMetadata(IngestorEntityKind);

struct DeclaredIngestorPayload(IngestorEntityKind);

impl fmt::Display for DeclaredIngestorPayload {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("declare only ")?;
        for (index, field) in nervix_models::IngestorEntityCapabilities::of(self.0)
            .payload
            .fields()
            .iter()
            .enumerate()
        {
            if index != 0 {
                formatter.write_str(" and ")?;
            }
            write!(formatter, "payload.{}", field.name())?;
        }
        Ok(())
    }
}

/// The list of error arms a refusal names: one route's, or the node's own, which the refusal
/// names by the node alone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ErrorArmList {
    Route(RelayName),
    Node,
}

impl fmt::Display for ErrorArmList {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Route(relay) => write!(formatter, " route '{relay}'"),
            Self::Node => Ok(()),
        }
    }
}

/// The part of an error arm a refusal names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ErrorArmPart {
    Where,
    SendTo { relay: RelayName },
}

impl fmt::Display for ErrorArmPart {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Where => formatter.write_str("WHERE"),
            Self::SendTo { relay } => write!(formatter, "SEND TO '{relay}'"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum IngestorPayloadReadSite {
    FilterWhere,
    Route(RelayName),
    /// The measure of the `RATE LIMIT` clause at this position, from 1.
    RateLimit(usize),
}

impl fmt::Display for IngestorPayloadReadSite {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::FilterWhere => formatter.write_str("FILTER WHERE"),
            Self::Route(relay) => write!(formatter, "its route to '{relay}'"),
            Self::RateLimit(clause) => {
                write!(formatter, "the measure of its RATE LIMIT clause {clause}")
            }
        }
    }
}

impl fmt::Display for DeclaredIngestorMetadata {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let declared = nervix_models::IngestorEntityCapabilities::of(self.0).metadata;
        let Some((last, earlier)) = declared.fields().split_last() else {
            return formatter.write_str("declare no metadata field");
        };
        formatter.write_str("declare only ")?;
        for (index, field) in earlier.iter().enumerate() {
            if index > 0 {
                formatter.write_str(", ")?;
            }
            write!(formatter, "metadata.{}", field.name())?;
        }
        if !earlier.is_empty() {
            formatter.write_str(" and ")?;
        }
        write!(formatter, "metadata.{}", last.name())
    }
}

/// A duration clause whose declared value must fit a scheduled connector wait.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display)]
pub(crate) enum ConnectorDurationSetting {
    #[strum(serialize = "ACK TIMEOUT")]
    AckTimeout,
    #[strum(serialize = "BATCH TIMEOUT")]
    BatchTimeout,
    #[strum(serialize = "RETRY POLICY BACKOFF")]
    RetryBackoff,
    #[strum(serialize = "RETRY POLICY MAX")]
    RetryMaximum,
    #[strum(serialize = "DELIVER AFTER")]
    DeliverAfter,
    #[strum(serialize = "DELAY")]
    Delay,
}

/// Where an emitter computes a value for every record beside its payload: the routing key its
/// destination computes, one of its envelope's clauses, or one of its envelope's properties.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum EnvelopeValueSite {
    RoutingKey,
    Clause(nervix_models::EnvelopeClauseKind),
    Property(String),
}

/// A site is named as its statement writes it: the destination's `ROUTING KEY`, `envelope
/// TIMESTAMP`, or `envelope PROPERTIES key 'priority'`.
impl fmt::Display for EnvelopeValueSite {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::RoutingKey => formatter.write_str("ROUTING KEY"),
            Self::Clause(kind) => write!(formatter, "envelope {}", kind.keywords()),
            Self::Property(name) => write!(formatter, "envelope PROPERTIES key '{name}'"),
        }
    }
}

/// A declaration that cannot produce a valid connector execution policy.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub(crate) enum ConnectorDeclarationIssue {
    #[error("invalid {setting} duration '{value}'")]
    InvalidDuration {
        setting: ConnectorDurationSetting,
        value: String,
    },
    #[error("{setting} must be greater than zero")]
    ZeroDuration { setting: ConnectorDurationSetting },
    #[error("{setting} is longer than the longest schedulable duration")]
    UnschedulableDuration { setting: ConnectorDurationSetting },
    #[error("RETRY POLICY MAX is shorter than its BACKOFF")]
    InvertedRetry,
    #[error("{entity} emitter requires {expected}")]
    Body {
        entity: EmitterEntityKind,
        expected: nervix_models::EmitterBodyForm,
    },
    #[error("duplicate VALUES key '{key}'")]
    DuplicateValue { key: String },
    #[error("duplicate LABELS key '{key}'")]
    DuplicateLabel { key: String },
    #[error("VALUES requires key '{key}'")]
    MissingRequiredValue { key: &'static str },
    #[error("VALUES key '{key}' requires an expression that cannot produce null")]
    NullableDocumentValue { key: &'static str },
    #[error("Prometheus metric HELP must not be empty")]
    EmptyPrometheusHelp,
    #[error("invalid Prometheus label name '{key}'")]
    InvalidPrometheusLabelName { key: String },
    #[error("Prometheus histogram label name '{key}' is reserved for bucket upper bounds")]
    ReservedPrometheusHistogramLabel { key: String },
    /// A key of `VALUES` that cannot name what the entity writes the value to. The key is shown
    /// escaped, because what the entity refuses can be a character without a visible form.
    #[error("{entity} VALUES key {key:?} {reason}")]
    ValueKey {
        entity: EmitterEntityKind,
        key: String,
        reason: nervix_models::ExternalNameError,
    },
    #[error("Elasticsearch DOCUMENT ID requires a STRING expression that cannot produce null")]
    NullableElasticsearchDocumentId,
    #[error("Elasticsearch DOCUMENT ID must contain 1 to {maximum} UTF-8 bytes")]
    ElasticsearchDocumentIdSize { maximum: usize },
    #[error(
        "{} FIFO queue '{queue}' takes no per-message DELAY",
        ConnectorKind::Sqs
    )]
    SqsFifoQueueDelay { queue: nervix_models::SqsQueueName },
    #[error(
        "{} DELAY must be whole seconds from 1s to {}s, found '{value}'",
        ConnectorKind::Sqs,
        nervix_models::SQS_DELAY_MAXIMUM.as_secs()
    )]
    SqsDelay { value: String },
    #[error(
        "{} DEDUPLICATION ID requires a queue name ending in .fifo, found '{queue}'",
        ConnectorKind::Sqs
    )]
    SqsStandardQueueDeduplication { queue: nervix_models::SqsQueueName },
    /// An `ON LOST IN FLIGHT` clause the entity or the publishing mode refuses, or one missing
    /// where every transport of the entity can break a transfer partway.
    #[error(transparent)]
    LostInFlight(nervix_models::LostInFlightRefusal),
    #[error("VALUES requires at least one mapping")]
    EmptyValues,
    #[error("{entity} declares no direct value type contract")]
    MissingMappedValueContract { entity: EmitterEntityKind },
    #[error("{section} does not support key '{key}'")]
    UnsupportedMappedKey {
        section: nervix_models::MappedValueSection,
        key: String,
    },
    #[error("{section} key '{key}' expression type inference failed")]
    MappedExpressionInference {
        section: nervix_models::MappedValueSection,
        key: String,
    },
    #[error("{section} key '{key}' requires {expected}, found {actual}")]
    MappedType {
        section: nervix_models::MappedValueSection,
        key: String,
        expected: nervix_models::MappedValueType,
        actual: arrow_schema::DataType,
    },
    /// The entity's store declares the mapped type's innermost scalar rejected at its position,
    /// alone or as a list element: the store holds no value of it.
    #[error(
        "{section} key '{key}' {is} {scalar}, which {entity} declares rejected: {reason}",
        is = if position.nested { "is a list of" } else { "is a" },
        scalar = position.scalar
    )]
    RejectedType {
        section: nervix_models::MappedValueSection,
        key: String,
        position: nervix_models::StoreTypePosition,
        entity: EmitterEntityKind,
        reason: &'static str,
    },
    /// A decimal field or list element whose declared precision is above the store's limit.
    #[error(
        "{section} key '{key}' has {decimal}{elements}, but {entity} holds at most {maximum_digits} decimal digits",
        elements = if *nested { " elements" } else { "" }
    )]
    StoreDecimalPrecision {
        section: nervix_models::MappedValueSection,
        key: String,
        entity: EmitterEntityKind,
        decimal: nervix_models::DecimalType,
        maximum_digits: u8,
        nested: bool,
    },
    /// A decimal field or list element whose declared scale is above the store's limit.
    #[error(
        "{section} key '{key}' has {decimal}{elements}, but {entity} holds at most {maximum_scale} digits after the decimal point",
        elements = if *nested { " elements" } else { "" }
    )]
    StoreDecimalScale {
        section: nervix_models::MappedValueSection,
        key: String,
        entity: EmitterEntityKind,
        decimal: nervix_models::DecimalType,
        maximum_scale: u8,
        nested: bool,
    },
    #[error(
        "{section} key '{key}' nests {levels} lists inside one another, but {entity} writes at \
         most {maximum_levels}"
    )]
    StoreListLevels {
        section: nervix_models::MappedValueSection,
        key: String,
        entity: EmitterEntityKind,
        levels: usize,
        maximum_levels: usize,
    },
    #[error("{0}")]
    Envelope(nervix_models::EnvelopeDeclarationError),
    #[error(
        "{} REPLY TO requires a valid publication subject",
        ConnectorKind::Nats
    )]
    NatsReplySubject,
    #[error("{0}")]
    Delivery(nervix_models::UnmetDeliveryRequirement),
    #[error("{0}")]
    Publishing(nervix_models::UnmetPublishingRequirement),
    #[error("{site} requires an exact, non-null, non-sensitive {expected} value")]
    EnvelopeValue {
        site: EnvelopeValueSite,
        expected: nervix_models::EnvelopeValueType,
    },
    #[error("PARTITION FROM BRANCH requires parametrized input; relay '{relay}' is unparametrized")]
    PartitionRequiresBranch { relay: nervix_models::RelayName },
    #[error("{0}")]
    RateLimit(nervix_models::RateLimitRefusal),
    #[error("RATE LIMIT clause {clause} declares no allowance: {issue}")]
    RateLimitClause {
        clause: usize,
        issue: crate::registry::RateLimitClauseIssue,
    },
    #[error("the measure of RATE LIMIT clause {clause} {issue}")]
    RateLimitMeasure {
        clause: usize,
        issue: RateLimitMeasureIssue,
    },
}

/// Why the measure of a `RATE LIMIT` clause computes no cost the host can charge before decoding.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "checking a measure against what a payload offers before decoding is a pure \
                  refusal"
    )
)]
pub(crate) enum RateLimitMeasureIssue {
    #[error(
        "reads a field outside the payload and metadata scopes, which is not known before decoding"
    )]
    Scope,
    #[error("calls a function whose value is not determined by the payload")]
    Nondeterministic,
    #[error("must compute an exact, non-null, non-sensitive U64")]
    Program,
    #[error("{reason}")]
    BatchPayloadField { reason: &'static str },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display)]
pub(crate) enum OtelMappingSignal {
    #[strum(serialize = "LOGS")]
    Logs,
    #[strum(serialize = "TRACES")]
    Traces,
    #[strum(serialize = "METRIC GAUGE")]
    MetricGauge,
    #[strum(serialize = "METRIC SUM")]
    MetricSum,
    #[strum(serialize = "METRIC HISTOGRAM")]
    MetricHistogram,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display)]
pub(crate) enum OtelMappingSection {
    #[strum(serialize = "ATTRIBUTES")]
    Attributes,
    #[strum(serialize = "RESOURCE")]
    Resource,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum OtelMappingIssue {
    LiteralValue {
        signal: OtelMappingSignal,
        key: &'static str,
        rule: nervix_models::ValueFieldRule,
    },
    UnsupportedValue {
        signal: OtelMappingSignal,
        key: String,
    },
    DuplicateValue {
        signal: OtelMappingSignal,
        key: String,
    },
    MissingValue {
        signal: OtelMappingSignal,
        key: &'static str,
    },
    MissingDeltaValue {
        signal: OtelMappingSignal,
        key: &'static str,
    },
    DuplicateMetadata {
        signal: OtelMappingSignal,
        section: OtelMappingSection,
        key: String,
    },
}

impl fmt::Display for OtelMappingIssue {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::LiteralValue { signal, key, rule } => {
                write!(
                    formatter,
                    "OTEL {signal} VALUES key '{key}' requires {}",
                    rule.constraint()
                )
            }
            Self::UnsupportedValue { signal, key } => {
                write!(
                    formatter,
                    "OTEL {signal} VALUES does not support key '{key}'"
                )
            }
            Self::DuplicateValue { signal, key } => {
                write!(
                    formatter,
                    "OTEL {signal} VALUES contains duplicate key '{key}'"
                )
            }
            Self::MissingValue { signal, key } => {
                write!(formatter, "OTEL {signal} VALUES requires key '{key}'")
            }
            Self::MissingDeltaValue { signal, key } => {
                write!(formatter, "OTEL {signal} DELTA VALUES requires key '{key}'")
            }
            Self::DuplicateMetadata { section, key, .. } => {
                write!(formatter, "OTEL {section} contains duplicate key '{key}'")
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub(crate) enum RegistryError {
    #[error(
        "reingestor '{reingestor}' cannot use parametrization '{parametrization}' for both input \
         relay '{input}' and output relay '{output}' in domain '{domain}'"
    )]
    ReingestorParametrizationConflict {
        domain: DomainName,
        reingestor: ReingestorName,
        input: RelayName,
        output: RelayName,
        parametrization: ParametrizerName,
    },
    #[error(
        "output relay '{relay}' requires SET assignments for parametrization '{parametrization}' \
         of model '{identifier}' in domain '{domain}'"
    )]
    MissingBranchKeyAssignments {
        domain: DomainName,
        identifier: ModelName,
        relay: RelayName,
        parametrization: ParametrizerName,
    },
    #[error(
        "parametrization is invalid for model '{identifier}' route to '{relay}' in domain \
         '{domain}'"
    )]
    LowerRouteParametrization {
        domain: DomainName,
        identifier: ModelName,
        relay: RelayName,
    },
    #[error(
        "parametrization compile failed for model '{identifier}' route to '{relay}' in domain \
         '{domain}'"
    )]
    CompileRouteParametrization {
        domain: DomainName,
        identifier: ModelName,
        relay: RelayName,
    },
    #[error("external partition topology is invalid in domain '{domain}'")]
    PartitionTopology { domain: DomainName },
    #[error("inferencer '{node}' has invalid tensor schemas in domain '{domain}'")]
    InferencerTensorSchemas { domain: DomainName, node: ModelName },
    #[error("inferencer '{node}' tensor port '{port}' is invalid in domain '{domain}'")]
    InferencerState {
        domain: DomainName,
        node: ModelName,
        port: String,
    },
    #[error("inferencer '{node}' declares invalid state in domain '{domain}'")]
    InferencerStateDeclaration { domain: DomainName, node: ModelName },
    #[error("ingestor '{ingestor}' has invalid instancing in domain '{domain}'")]
    IngestorInstancing {
        domain: DomainName,
        ingestor: nervix_models::IngestorName,
    },
    #[error("emitter '{emitter}' has invalid instancing in domain '{domain}'")]
    EmitterInstancing {
        domain: DomainName,
        emitter: nervix_models::EmitterName,
    },
    #[error("cannot plan the memory of domain '{domain}'")]
    MemoryPlan { domain: DomainName },
    #[error("{parameter} limit {maximum} is below {actual} required by resource {resource:?}")]
    ResourceParameterLimit {
        resource: nervix_models::ResourceId,
        parameter: nervix_models::ClusterParameterKey,
        actual: u64,
        maximum: u64,
    },
    #[error(
        "{parameter} limit {maximum} is below {actual} required by {node:?} in domain '{domain}'"
    )]
    ClusterParameterLimit {
        domain: DomainName,
        node: nervix_models::NodeRef,
        parameter: nervix_models::ClusterParameterKey,
        actual: u64,
        maximum: u64,
    },
    #[error("client '{client}' configuration is invalid in domain '{domain}'")]
    ClientConfig {
        domain: DomainName,
        client: ClientName,
    },
    /// The committed Models of a domain do not build into a graph on this node. The revision was
    /// committed, so they passed validation before it: this is a committed revision the node cannot
    /// use, never a local copy that is merely incomplete, since the registry keeps none.
    #[error(
        "the committed Models of domain '{domain}' at runtime revision {revision} do not build \
         into a graph"
    )]
    CommittedDomain { domain: DomainName, revision: u64 },
    /// A vhost of the domain claims a hostname that a vhost of another domain serves. A hostname
    /// belongs to the one domain whose vhost serves it, compared in ASCII lowercase.
    #[error(
        "vhost '{vhost}' in domain '{domain}' claims hostname '{hostname}', which vhost \
         '{owner_vhost}' in domain '{owner_domain}' already serves"
    )]
    HostnameServedByAnotherDomain {
        domain: DomainName,
        vhost: VhostName,
        hostname: String,
        owner_domain: DomainName,
        owner_vhost: VhostName,
    },
    #[error("ingestor '{ingestor}' in domain '{domain}' reads payload.{field} in {site}, but {kind} ingestors {}", DeclaredIngestorPayload(*.kind))]
    UndeclaredIngestorPayload {
        domain: DomainName,
        ingestor: ModelName,
        field: FieldName,
        kind: IngestorEntityKind,
        site: IngestorPayloadReadSite,
    },
    /// An ingestor reads a payload fact its codec withholds: the codec decodes each payload value
    /// by value as it arrives, so the payload's size is not known while its messages flow.
    #[error(
        "ingestor '{ingestor}' in domain '{domain}' reads payload.{field} in {site}, but codec \
         '{codec}' reads each payload value by value as it arrives, so its size is not known \
         while its messages flow"
    )]
    WithheldIngestorPayload {
        domain: DomainName,
        ingestor: ModelName,
        field: FieldName,
        codec: CodecName,
        site: IngestorPayloadReadSite,
    },
    /// An ingestor's route reads a metadata field the entity of its input does not declare.
    #[error(
        "ingestor '{ingestor}' in domain '{domain}' reads metadata.{field} in its route to \
         '{relay}', but {kind} ingestors {}",
        DeclaredIngestorMetadata(*.kind)
    )]
    UndeclaredIngestorMetadata {
        domain: DomainName,
        ingestor: ModelName,
        relay: RelayName,
        field: FieldName,
        kind: IngestorEntityKind,
    },
    /// An ingestor's `TIMESTAMP AT metadata.<field>` names a field the entity of its input does not
    /// declare.
    #[error(
        "ingestor '{ingestor}' in domain '{domain}' takes its TIMESTAMP AT metadata.{field}, but \
         {kind} ingestors {}",
        DeclaredIngestorMetadata(*.kind)
    )]
    UndeclaredIngestorTimestampMetadata {
        domain: DomainName,
        ingestor: ModelName,
        field: FieldName,
        kind: IngestorEntityKind,
    },
    /// An ingestor's `TIMESTAMP AT metadata.<field>` names a field the entity of its input declares
    /// as another type than `DATETIME`.
    #[error(
        "ingestor '{ingestor}' in domain '{domain}' takes its TIMESTAMP AT metadata.{field}, but \
         {kind} ingestors declare metadata.{field} as {declared}, not DATETIME"
    )]
    IngestorTimestampMetadataType {
        domain: DomainName,
        ingestor: ModelName,
        field: FieldName,
        kind: IngestorEntityKind,
        declared: IngestorMetadataType,
    },
    #[error(
        "{kind} ingestor '{ingestor}' in domain '{domain}' requires a {required} client, but \
         client '{client}' is a {found} client"
    )]
    IngestorClientConnectorMismatch {
        domain: DomainName,
        ingestor: ModelName,
        kind: IngestorEntityKind,
        client: ClientName,
        required: ConnectorKind,
        found: ConnectorKind,
    },
    /// An ingestor bound to a client its side or its entity cannot read, which the frame beneath
    /// names.
    #[error("{kind} ingestor '{ingestor}' in domain '{domain}' cannot use client '{client}'")]
    IngestorClientConfig {
        domain: DomainName,
        ingestor: ModelName,
        kind: IngestorEntityKind,
        client: ClientName,
    },
    /// An emitter bound to a client its side cannot read, which the frame beneath names.
    #[error("{kind} emitter '{emitter}' in domain '{domain}' cannot use client '{client}'")]
    EmitterClientConfig {
        domain: DomainName,
        emitter: ModelName,
        kind: EmitterEntityKind,
        client: ClientName,
    },
    #[error(
        "{kind} ingestor '{ingestor}' in domain '{domain}' requires a {required} ENDPOINT, but \
         endpoint '{endpoint}' is {found} ENDPOINT"
    )]
    IngestorEndpointTypeMismatch {
        domain: DomainName,
        ingestor: ModelName,
        kind: IngestorEntityKind,
        endpoint: EndpointName,
        required: EndpointType,
        found: EndpointType,
    },
    #[error(
        "{kind} emitter '{emitter}' in domain '{domain}' requires a {required} ENDPOINT, but \
         endpoint '{endpoint}' is {found} ENDPOINT"
    )]
    EmitterEndpointTypeMismatch {
        domain: DomainName,
        emitter: ModelName,
        kind: EmitterEntityKind,
        endpoint: EndpointName,
        required: EndpointType,
        found: EndpointType,
    },
    #[error(
        "PROMETHEUS EXPOSITION emitter '{emitter}' in domain '{domain}' conflicts with emitter \
         '{other}' on metric family '{metric}': {reason}"
    )]
    PrometheusMetricFamilyMismatch {
        domain: DomainName,
        emitter: ModelName,
        other: ModelName,
        metric: String,
        reason: String,
    },
    /// The Prometheus client context above the vocabulary's key/API-root report.
    #[error(
        "{} client '{client}' in domain '{domain}' cannot use its CONFIG",
        ConnectorKind::Prometheus
    )]
    InvalidPrometheusClientConfig {
        domain: DomainName,
        client: ClientName,
    },
    /// The configuration's refusal is the frame beneath, rendered once in the chain.
    #[error(
        "{} client '{client}' in domain '{domain}' cannot use its CONFIG",
        ConnectorKind::Websockets
    )]
    InvalidWebsocketsClientConfig {
        domain: DomainName,
        client: ClientName,
    },
    /// The upgrade header refusal is the frame beneath, rendered once in the chain.
    #[error("ingestor '{ingestor}' in domain '{domain}' cannot use its HEADERS")]
    InvalidWebsocketsUpgradeHeaders {
        domain: DomainName,
        ingestor: ModelName,
    },
    #[error("ingestor '{ingestor}' in domain '{domain}' cannot use its HEADERS")]
    InvalidHttpRequestHeaders {
        domain: DomainName,
        ingestor: ModelName,
    },
    /// The header refusal is the frame beneath, rendered once in the chain.
    #[error("emitter '{emitter}' in domain '{domain}' cannot use its HEADERS")]
    InvalidHttpEmitterHeaders {
        domain: DomainName,
        emitter: ModelName,
    },
    /// The refusal of the arms is the frame beneath, rendered once in the chain.
    #[error("ingestor '{ingestor}' in domain '{domain}' cannot use its ON RESPONSE arms")]
    InvalidHttpIngestorResponseArms {
        domain: DomainName,
        ingestor: ModelName,
    },
    /// The refusal of the arms is the frame beneath, rendered once in the chain.
    #[error("emitter '{emitter}' in domain '{domain}' cannot use its ON RESPONSE arms")]
    InvalidHttpEmitterResponseArms {
        domain: DomainName,
        emitter: ModelName,
    },
    /// The program's compile error is the frame beneath, rendered once in the chain.
    #[error(
        "ingestor '{ingestor}' in domain '{domain}' cannot run the {clause} program of its ON \
         RESPONSE arm {arm}"
    )]
    InvalidHttpIngestorResponseProgram {
        domain: DomainName,
        ingestor: ModelName,
        clause: &'static str,
        arm: usize,
    },
    /// The program's compile error is the frame beneath, rendered once in the chain.
    #[error(
        "emitter '{emitter}' in domain '{domain}' cannot run the {clause} program of its ON \
         RESPONSE arm {arm}"
    )]
    InvalidHttpEmitterResponseProgram {
        domain: DomainName,
        emitter: ModelName,
        clause: &'static str,
        arm: usize,
    },
    /// The refusal of the client and codec pair is the frame beneath, rendered once in the chain.
    #[error("ingestor '{ingestor}' in domain '{domain}' cannot read its answers")]
    InvalidHttpRequestAnswers {
        domain: DomainName,
        ingestor: ModelName,
    },
    /// The method refusal is the frame beneath, rendered once in the chain.
    #[error("ingestor '{ingestor}' in domain '{domain}' cannot use its METHOD")]
    InvalidHttpRequestMethod {
        domain: DomainName,
        ingestor: ModelName,
    },
    /// A format without a decimal wire type cannot read or write a `DECIMAL` in this schema.
    #[error(
        "codec '{codec}' in domain '{domain}' cannot carry DECIMAL field '{field}': this codec \
         format does not read or write a DECIMAL"
    )]
    CodecDecimalField {
        domain: DomainName,
        codec: ModelName,
        field: FieldName,
    },
    #[error("parametrizer '{parametrizer}' in domain '{domain}' uses BYTES in field '{field}'")]
    BranchFieldContainsBytes {
        domain: DomainName,
        parametrizer: ModelName,
        field: FieldName,
    },
    #[error(
        "parametrizer '{parametrizer}' in domain '{domain}' declares MAX BRANCHES {max_branches} \
         for {partitions} partitions; every partition needs room for at least one branch"
    )]
    BranchMaximumBelowPartitions {
        domain: DomainName,
        parametrizer: ModelName,
        max_branches: NonZeroU64,
        partitions: NonZeroU16,
    },
    #[error("lookup '{lookup}' in domain '{domain}' cannot read BYTES field '{field}'")]
    LookupFieldContainsBytes {
        domain: DomainName,
        lookup: ModelName,
        field: FieldName,
    },
    #[error(
        "node '{node}' in domain '{domain}' cannot read BYTES field '{field}' from materialized \
         relay '{relay}'"
    )]
    MaterializedFieldContainsBytes {
        domain: DomainName,
        node: ModelName,
        relay: RelayName,
        field: FieldName,
    },
    #[error(
        "generator '{generator}' in domain '{domain}' cannot read BYTES field '{field}' from \
         materialized relay '{relay}'"
    )]
    GeneratorSourceFieldContainsBytes {
        domain: DomainName,
        generator: ModelName,
        relay: RelayName,
        field: FieldName,
    },
    #[error(
        "window processor '{processor}' in domain '{domain}' route '{route}' cannot retain BYTES \
         in aggregate demand {demand} argument {argument}"
    )]
    WindowArgumentContainsBytes {
        domain: DomainName,
        processor: ModelName,
        route: RelayName,
        demand: usize,
        argument: usize,
    },
    #[error(
        "model '{processor}' in domain '{domain}' is invalid: window output '{route}' is invalid"
    )]
    WindowRouteLower {
        domain: DomainName,
        processor: ModelName,
        route: RelayName,
    },
    #[error(
        "window processor '{processor}' in domain '{domain}' route '{route}' failed to compile \
         its aggregate output"
    )]
    WindowRouteCompile {
        domain: DomainName,
        processor: ModelName,
        route: RelayName,
    },
    #[error("window processor '{processor}' in domain '{domain}' route '{route}': {} requires a message WIDTH or MAX STATE SIZE", .function.plexus_name())]
    WindowCollectionMissingBound {
        domain: DomainName,
        processor: ModelName,
        route: RelayName,
        function: WindowAggregateFunction,
    },
    #[error("window processor '{processor}' in domain '{domain}' route '{route}': {} requires WIDTH n MESSAGES with no duration; found WIDTH {}; use {} for a duration or combined bound", WindowAggregateFunction::CollectArray.plexus_name(), .width.to_describe_string(), WindowAggregateFunction::CollectVec.plexus_name())]
    WindowFixedCollectionWidth {
        domain: DomainName,
        processor: ModelName,
        route: RelayName,
        width: nervix_models::WindowBound,
    },
    #[error(
        "window processor '{processor}' in domain '{domain}' route '{route}' uses a sketch and \
         requires MAX STATE SIZE"
    )]
    WindowSketchMissingStateLimit {
        domain: DomainName,
        processor: ModelName,
        route: RelayName,
    },
    #[error(
        "window processor '{processor}' in domain '{domain}' route '{route}' uses a sketch and \
         requires duration WIDTH and STEP"
    )]
    WindowSketchRequiresTimePanes {
        domain: DomainName,
        processor: ModelName,
        route: RelayName,
    },
    #[error(
        "window processor '{processor}' in domain '{domain}' route '{route}' requires {required} \
         bytes for {panes} sketch panes, above MAX STATE SIZE {limit} bytes"
    )]
    WindowSketchStateBudget {
        domain: DomainName,
        processor: ModelName,
        route: RelayName,
        panes: u64,
        required: u128,
        limit: u64,
    },
    #[error(
        "window processor '{processor}' in domain '{domain}' route '{route}' has a sketch pane \
         budget that cannot be represented"
    )]
    WindowSketchBudgetOverflow {
        domain: DomainName,
        processor: ModelName,
        route: RelayName,
    },
    #[error("model '{identifier}' already exists in domain '{domain}'")]
    AlreadyExists { domain: String, identifier: String },
    #[error("domain '{domain}' changed after the mutation batch was planned")]
    ConcurrentMutation { domain: String },
    #[error("domain '{domain}' has an invalid admitted transaction Model transition")]
    InvalidTransactionPlan { domain: String },
    #[error("model '{identifier}' does not exist in domain '{domain}'")]
    NotFound { domain: String, identifier: String },
    #[error(
        "model '{identifier}' in domain '{domain}' requires missing {expected_kind} '{reference}'"
    )]
    MissingReference {
        domain: String,
        identifier: String,
        expected_kind: &'static str,
        reference: String,
    },
    #[error("active configuration graph for domain '{domain}' contains a cycle")]
    ConfigurationCycle { domain: String },
    /// Data would travel in a circle: along routes, error routes, correlation timeouts or reads of
    /// a relay's materialized state, back to a relay it already passed.
    #[error("the graph of domain '{domain}' would contain a loop: {graph_loop}")]
    GraphLoop {
        domain: DomainName,
        graph_loop: GraphLoop,
    },
    #[error(
        "placement rules {rules:?} in domain '{domain}' apply {policy} to {from:?} → {to:?}, a \
         {class} hop"
    )]
    PlacementHopPolicy {
        domain: DomainName,
        from: nervix_models::NodeRef,
        to: nervix_models::NodeRef,
        class: super::unit_placement::HopClass,
        policy: nervix_models::PlacementPolicy,
        rules: Vec<nervix_models::PlacementName>,
    },
    #[error(
        "placement rules '{left_rule}' and '{right_rule}' in domain '{domain}' conflict at equal \
         rank for runtime nodes {left_kind} '{left_identifier}' and {right_kind} \
         '{right_identifier}'"
    )]
    PlacementConflict {
        domain: String,
        left_rule: String,
        right_rule: String,
        left_kind: &'static str,
        left_identifier: String,
        right_kind: &'static str,
        right_identifier: String,
    },
    #[error(
        "placements '{first_rule}' and '{second_rule}' conflict on runtime node {kind} \
         '{identifier}' in domain '{domain}': ANY NODE and REQUIRE NODES win at the same rank"
    )]
    PlacementNodeRuleConflict {
        domain: DomainName,
        first_rule: nervix_models::PlacementName,
        second_rule: nervix_models::PlacementName,
        kind: &'static str,
        identifier: ModelName,
    },
    #[error(
        "placement '{placement}' does not admit node '{node}', which runs {kind} '{identifier}' \
         in domain '{domain}'"
    )]
    PlacementNodeRuleViolation {
        domain: DomainName,
        placement: nervix_models::PlacementName,
        #[cfg_attr(
            nervix_lint,
            nervix::identity(node, reason = "the node the refused rule does not admit")
        )]
        node: nervix_models::ClusterNodeName,
        kind: &'static str,
        identifier: ModelName,
    },
    #[error(
        "no cluster node satisfies placement '{placement}' for {kind} '{identifier}' in domain \
         '{domain}'"
    )]
    PlacementNodeRuleUnsatisfiable {
        domain: DomainName,
        placement: nervix_models::PlacementName,
        kind: &'static str,
        identifier: ModelName,
    },
    #[error("placement '{placement}' in domain '{domain}' has an invalid node selector")]
    PlacementNodeSelector {
        domain: DomainName,
        placement: nervix_models::PlacementName,
    },
    #[error("placement '{placement}' in domain '{domain}' could not evaluate its node selector")]
    PlacementNodeSelectorEvaluation {
        domain: DomainName,
        placement: nervix_models::PlacementName,
    },
    #[error(
        "model '{identifier}' in domain '{domain}' has incompatible schema relationship: {reason}"
    )]
    IncompatibleSchema {
        domain: String,
        identifier: String,
        reason: String,
    },
    #[error("model '{identifier}' in domain '{domain}' is invalid: {reason}")]
    InvalidModel {
        domain: String,
        identifier: String,
        reason: String,
    },
    #[error(
        "{kind} '{node}' in domain '{domain}' {clause} compile failed for schema '{schema}'",
        clause = .kind.clause()
    )]
    ProcessorKey {
        domain: DomainName,
        kind: KeyedProcessorKind,
        node: ModelName,
        schema: nervix_models::SchemaName,
    },
    #[error("{kind} emitter '{identifier}' in domain '{domain}' has an invalid LOCATION")]
    EmitterLocation {
        domain: DomainName,
        identifier: ModelName,
        kind: EmitterEntityKind,
    },
    /// An emitter whose two clients would both set one property of the table it writes. The
    /// vocabulary's refusal beneath names the property and the storage key that supplies it.
    #[error(
        "{kind} emitter '{identifier}' in domain '{domain}' cannot pair storage client \
         '{storage_client}' with catalog client '{catalog_client}'"
    )]
    EmitterClientPairing {
        domain: DomainName,
        identifier: ModelName,
        kind: EmitterEntityKind,
        storage_client: ClientName,
        catalog_client: ClientName,
    },
    #[error("codec '{codec}' in domain '{domain}' has an invalid {direction} jaq transformation")]
    InvalidCodecJaq {
        domain: DomainName,
        codec: ModelName,
        direction: &'static str,
    },
    #[error(
        "{} '{node}'{list} error arm sends to relay '{error_relay}', which is \
         {actual_parametrization}, expected {expected_parametrization} in domain '{domain}'",
        .node_kind.as_str()
    )]
    MessageErrorParametrizationMismatch {
        domain: DomainName,
        node_kind: ModelKind,
        node: ModelName,
        list: ErrorArmList,
        error_relay: RelayName,
        actual_parametrization: NodeParametrization,
        expected_parametrization: NodeParametrization,
    },
    /// The arm no error reaches, and the arm above it that handles every error it covers, are in
    /// the report beneath.
    #[error(
        "{} '{node}'{list} in domain '{domain}' writes an error arm no error reaches",
        .node_kind.as_str()
    )]
    UnreachableErrorArm {
        domain: DomainName,
        node_kind: ModelKind,
        node: ModelName,
        list: ErrorArmList,
    },
    #[error(
        "{} '{node}'{list} in domain '{domain}' has an invalid {part} in error arm {arm}",
        .node_kind.as_str()
    )]
    InvalidErrorArm {
        domain: DomainName,
        node_kind: ModelKind,
        node: ModelName,
        list: ErrorArmList,
        arm: ErrorArmPosition,
        part: ErrorArmPart,
    },
    /// An arm of a node's own list reads a scope that an error its class covers never carries,
    /// such as the `input` of a payload that failed before it became a row.
    #[error(
        "{} '{node}' in domain '{domain}' error arm {arm} reads {scope}, which a {} error of the \
         node reaches its own error arms without",
        .node_kind.as_str(),
        .class.as_str()
    )]
    ErrorArmReadsAbsentScope {
        domain: DomainName,
        node_kind: ModelKind,
        node: ModelName,
        arm: ErrorArmPosition,
        scope: &'static str,
        class: MessageErrorClass,
    },
    /// An ingestor writes an `ON THROTTLED ERROR` arm without any `RATE LIMIT ... SKIP` clause
    /// that could raise a `THROTTLED` error.
    #[error(
        "ingestor '{node}'{list} in domain '{domain}' error arm {arm} handles THROTTLED errors, \
         which only a RATE LIMIT ... SKIP clause raises"
    )]
    ThrottledErrorArmRequiresSkip {
        domain: DomainName,
        node: ModelName,
        list: ErrorArmList,
        arm: ErrorArmPosition,
    },
    #[error(
        "emitter '{emitter}' in domain '{domain}' VALUES target '{target}' for {connector} would \
         emit sensitive data; use leak_sensitive(...) explicitly"
    )]
    SensitiveEmitterValue {
        domain: DomainName,
        emitter: ModelName,
        connector: &'static str,
        target: String,
    },
    /// An emitter whose emitter keeps one value per header name writes one literal name twice, so
    /// on every record the later write replaces the earlier one and the earlier one is never
    /// published. The header is named as the emitter's header model records it.
    #[error(
        "emitter '{emitter}' in domain '{domain}' writes header '{header}' at INVOKE #{earlier} \
         and again at #{later}, but {connector} emitters keep one value per header name, so the \
         later write would replace the earlier one on every record"
    )]
    ReplacedHeaderWrite {
        domain: DomainName,
        emitter: ModelName,
        connector: EmitterEntityKind,
        header: String,
        earlier: usize,
        later: usize,
    },
    #[error(
        "model '{identifier}' in domain '{domain}' is invalid: LOOKUP_HASH_MAP argument \
         {argument} must be a string literal"
    )]
    LookupHashMapLiteralArgument {
        domain: DomainName,
        identifier: ModelName,
        argument: usize,
    },
    #[error("model '{identifier}' in domain '{domain}' is invalid: {issue}")]
    InvalidOtelMapping {
        domain: DomainName,
        identifier: ModelName,
        issue: OtelMappingIssue,
    },
    #[error(
        "{} '{}' in domain '{domain}' is invalid: {issue}",
        .node.kind.as_str(), .node.identifier
    )]
    InvalidConnectorDeclaration {
        domain: DomainName,
        #[cfg_attr(
            nervix_lint,
            nervix::identity(
                node,
                reason = "names the entity whose connector declaration is refused"
            )
        )]
        node: nervix_models::NodeRef,
        issue: ConnectorDeclarationIssue,
    },
    #[error(
        "cannot delete model '{identifier}' in domain '{domain}' because it is used by {blockers}"
    )]
    DeleteInUse {
        domain: String,
        identifier: String,
        blockers: String,
    },
}

impl RegistryError {
    /// Refuses model `identifier` because the vocabulary rejected an operation on it, such as an
    /// alteration the stored model cannot take.
    ///
    /// The rejection's report stays beneath the refusal, and its message is the refusal's reason,
    /// which is the text a failed command shows.
    pub(in crate::registry) fn invalid_model<C: Context>(
        domain: &DomainName,
        identifier: &str,
        rejection: Report<C>,
    ) -> Report<Self> {
        let reason = rejection.to_string();
        rejection.change_context(Self::InvalidModel {
            domain: domain.as_str().to_string(),
            identifier: identifier.to_string(),
            reason,
        })
    }
}

#[cfg(test)]
mod tests {

    use nervix_models::{
        AlterDeduplicator, AlterDeduplicatorError, AlterDeduplicatorOperation, AlterPlacement,
        AlterPlacementError, AlterPlacementOperation, AlterProcessorError, AlterProcessorOperation,
        AlterRelay, AlterRelayError, AlterRelayOperation, AlterWireSchema, AlterWireSchemaError,
        AlterWireSchemaOperation, AvroType, CreatePlacement, CreateWireSchema, Model,
        PlacementPolicy, WireSchemaField,
    };

    use super::*;
    use crate::registry::{
        Registry, RegistryMutation,
        test_fixtures::{avro_wire_schema_with_type, full_graph_batch, named, placement},
    };

    /// Asserts that `error` refuses model `identifier` with the vocabulary's own message.
    fn assert_invalid_model(error: &Report<RegistryError>, identifier: &str, reason: &str) {
        assert_eq!(
            error.current_context(),
            &RegistryError::InvalidModel {
                domain: "default".to_string(),
                identifier: identifier.to_string(),
                reason: reason.to_string(),
            }
        );
    }

    /// Drops a field no fixture wire schema declares.
    fn drop_missing_field<T>() -> Vec<AlterWireSchemaOperation<T>> {
        vec![AlterWireSchemaOperation::DropField {
            field: named("missing"),
        }]
    }

    #[test]
    fn a_refused_model_keeps_the_vocabulary_rejection_beneath_the_refusal() {
        let registry = Registry::new();
        let domain = DomainName::parse("default").expect("valid domain");
        let mut models = full_graph_batch();
        models.push(Model::WireCborSchema(CreateWireSchema {
            labels: Default::default(),
            name: named("event_cbor"),
            strictness: Default::default(),
            fields: vec![WireSchemaField {
                name: named("value"),
                ty: nervix_models::CborType::Text,
                optional: false,
            }],
        }));
        models.push(avro_wire_schema_with_type("event_avro", AvroType::String));
        models.push(placement(
            "pin_ing",
            &["ing"],
            &["emit"],
            PlacementPolicy::PreferColocation,
            None,
        ));
        registry
            .apply_batch(&domain, models)
            .expect("the fixture graph should validate");
        let refuse = |mutation: RegistryMutation| {
            registry
                .plan_mutations(&domain, &[mutation])
                .expect_err("the stored model refuses the alteration")
        };

        let wire_alterations = [
            (
                "event_wire",
                RegistryMutation::AlterWireJsonSchema(AlterWireSchema {
                    schema: named("event_wire"),
                    operations: drop_missing_field(),
                }),
            ),
            (
                "event_cbor",
                RegistryMutation::AlterWireCborSchema(AlterWireSchema {
                    schema: named("event_cbor"),
                    operations: drop_missing_field(),
                }),
            ),
            (
                "event_avro",
                RegistryMutation::AlterWireAvroSchema(AlterWireSchema {
                    schema: named("event_avro"),
                    operations: drop_missing_field(),
                }),
            ),
        ];
        for (identifier, mutation) in wire_alterations {
            let error = refuse(mutation);
            assert_invalid_model(&error, identifier, "field `missing` does not exist");
            assert_eq!(
                error.downcast_ref::<AlterWireSchemaError>(),
                Some(&AlterWireSchemaError::FieldNotFound {
                    field: named("missing"),
                })
            );
        }

        let error = refuse(RegistryMutation::AlterRelay(AlterRelay {
            relay: named("notifications"),
            operations: vec![AlterRelayOperation::DropMaterializedState],
        }));
        assert_invalid_model(
            &error,
            "notifications",
            "relay materialized state is not configured",
        );
        assert_eq!(
            error.downcast_ref::<AlterRelayError>(),
            Some(&AlterRelayError::MaterializedStateNotConfigured)
        );

        let error = refuse(RegistryMutation::AlterDeduplicator(AlterDeduplicator {
            deduplicator: named("p99_proc"),
            operations: vec![AlterDeduplicatorOperation::Processor(Box::new(
                AlterProcessorOperation::DropRoute {
                    relay: named("missing"),
                },
            ))],
        }));
        assert_invalid_model(
            &error,
            "p99_proc",
            "route target `missing` is not configured",
        );
        assert_eq!(
            error.downcast_ref::<AlterDeduplicatorError>(),
            Some(&AlterDeduplicatorError::Processor(
                AlterProcessorError::RouteTargetNotFound {
                    relay: named("missing"),
                }
            ))
        );

        let error = refuse(RegistryMutation::AlterPlacement(AlterPlacement {
            placement: named("pin_ing"),
            operations: vec![AlterPlacementOperation::SetMembers {
                from: vec![named("ing")],
                to: Vec::new(),
            }],
        }));
        assert_invalid_model(
            &error,
            "pin_ing",
            "a placement must declare at least one TO member",
        );
        assert_eq!(
            error.downcast_ref::<AlterPlacementError>(),
            Some(&AlterPlacementError::EmptyTo)
        );

        let error = registry
            .apply_batch(
                &domain,
                vec![Model::Placement(CreatePlacement {
                    labels: Default::default(),
                    name: named("pin_nothing"),
                    rule: nervix_models::PlacementRule::Colocation {
                        scope: nervix_models::PlacementScope::Corridor {
                            from: Vec::new(),
                            to: vec![named("emit")],
                        },
                        policy: PlacementPolicy::Neutral,
                    },
                    rank: None,
                })],
            )
            .expect_err("a placement without FROM members is invalid");
        assert_invalid_model(
            &error,
            "pin_nothing",
            "a placement must declare at least one FROM member",
        );
        assert_eq!(
            error.downcast_ref::<AlterPlacementError>(),
            Some(&AlterPlacementError::EmptyFrom)
        );
    }
}
