//! The OpenTelemetry connector's vocabulary.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** The OTEL client Model, the logs, traces and metrics emitter Models with the value
//!   mappings they share and the metric a metrics emitter declares, and what each entity declares.
//!   Client declarations also own public configuration keys, types and confidentiality.
//! - **Depends on.** The shared emitter declarations and the names a body references.
//! - **Must not know.** The OTLP encoding or how a signal is exported.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use meticulous::OptionExt as _;
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};
use strum::AsRefStr;

use super::{
    bounds::{
        BufferBound, BufferCapacity, BufferCounting, BufferName, BufferOverflow, DeclaredBounds,
        DeclaredBuffer, DeclaredWait, OmittedDeadline, WaitBound,
    },
    configured_client::configured_client,
    entity_union::connector_emitters,
};
use crate::{
    ClientConfigKey, ClientName, ClosedValueField, ConnectorKind, ConnectorOutcome,
    EmitterBatchLegality, EmitterBodyForm, EmitterClientReference, EmitterDeclaration,
    EmitterEntityBody, EmitterEntityCapabilities, EmitterEntityKind, EmitterReference,
    EmitterReferenceKind, EmitterValueMapping, EmitterValueMappings, ExternalCodeDeclaration,
    ExternalOutcomeDeclaration, ExternalResponseCode, MappedValueTypes, OptionChoice,
    OptionDeclaration, OptionForm, OptionPresence, OptionValue, OtelEmitterEntity,
};

#[cfg(test)]
mod tests;

configured_client!(Otel: unpooled, CreateClientOtel => OtelConfigEntry);

pub type OtelValueMapping = EmitterValueMapping;

/// What every OTEL emitter maps a record to, whichever signal it exports: the signal's own fields,
/// its attributes, the attributes of the resource that produced it, and the instrumentation scope.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct OtelMappings {
    pub values: Vec<OtelValueMapping>,
    pub attributes: Vec<OtelValueMapping>,
    pub resource: Vec<OtelValueMapping>,
    pub scope: Option<OtelScope>,
}

impl OtelMappings {
    fn value_mappings(&self) -> EmitterValueMappings<'_> {
        EmitterValueMappings {
            values: &self.values,
            attributes: &self.attributes,
            resource: &self.resource,
            labels: &[],
            document_id: None,
        }
    }
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct OtelScope {
    pub name: String,
    pub version: Option<String>,
}

/// The log records an OTEL client exports.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct OtelLogsEmitter {
    pub mode: OtelLogsPublishingMode,
    pub client: ClientName,
    pub mappings: OtelMappings,
}

/// The spans an OTEL client exports.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct OtelTracesEmitter {
    pub mode: OtelTracesPublishingMode,
    pub client: ClientName,
    pub mappings: OtelMappings,
}

/// The data points of one metric an OTEL client exports.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct OtelMetricsEmitter {
    pub mode: OtelMetricsPublishingMode,
    pub client: ClientName,
    pub metric: OtelMetric,
    pub mappings: OtelMappings,
}

const fn otel_values(entity: OtelEmitterEntity) -> &'static crate::EmitterValuesDeclaration {
    match crate::defined_names(ConnectorKind::Otel).values_for(EmitterEntityKind::Otel(entity)) {
        Some(declaration) => declaration,
        None => panic!("every OTEL emitter entity must declare its closed VALUES"),
    }
}

impl OtelLogsEmitter {
    fn declared_value_types(&self) -> MappedValueTypes {
        const TYPES: MappedValueTypes =
            MappedValueTypes::of_values(otel_values(OtelEmitterEntity::Logs), 0);
        TYPES
    }
}

impl OtelTracesEmitter {
    fn declared_value_types(&self) -> MappedValueTypes {
        const TYPES: MappedValueTypes =
            MappedValueTypes::of_values(otel_values(OtelEmitterEntity::Traces), 0);
        TYPES
    }
}

impl OtelMetricsEmitter {
    fn declared_value_types(&self) -> MappedValueTypes {
        const NUMBER: MappedValueTypes =
            MappedValueTypes::of_values(otel_values(OtelEmitterEntity::Metrics), 0);
        const HISTOGRAM: MappedValueTypes =
            MappedValueTypes::of_values(otel_values(OtelEmitterEntity::Metrics), 1);
        match self.metric.kind {
            OtelMetricKind::Gauge | OtelMetricKind::Sum { .. } => NUMBER,
            OtelMetricKind::Histogram { .. } => HISTOGRAM,
        }
    }
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct OtelMetric {
    pub name: String,
    pub unit: String,
    pub description: Option<String>,
    pub kind: OtelMetricKind,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum OtelMetricKind {
    Gauge,
    Sum {
        monotonic: bool,
        temporality: OtelAggregationTemporality,
    },
    Histogram {
        temporality: OtelAggregationTemporality,
    },
}

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    AsRefStr,
)]
#[strum(serialize_all = "SCREAMING_SNAKE_CASE")]
pub enum OtelAggregationTemporality {
    Delta,
    Cumulative,
}

/// `ATTRIBUTES { … }`: the attributes every exported item carries beside its values.
const ATTRIBUTES: OptionDeclaration = OptionDeclaration {
    keywords: "ATTRIBUTES",
    presence: OptionPresence::Optional { default: None },
    form: OptionForm::Value {
        value: OptionValue::Mapping,
        example: "ATTRIBUTES {'tenant' = 'eu'}",
    },
};

/// `RESOURCE { … }`: the literal attributes of the resource every export describes.
const RESOURCE: OptionDeclaration = OptionDeclaration {
    keywords: "RESOURCE",
    presence: OptionPresence::Optional { default: None },
    form: OptionForm::Value {
        value: OptionValue::Mapping,
        example: "RESOURCE {'service.name' = 'nervix'}",
    },
};

/// `SCOPE '<name>' [VERSION '<version>']`: the instrumentation scope every export names.
const SCOPE: OptionDeclaration = OptionDeclaration {
    keywords: "SCOPE",
    presence: OptionPresence::Optional { default: None },
    form: OptionForm::Value {
        value: OptionValue::Clause,
        example: "SCOPE 'nervix' VERSION '1.0'",
    },
};

/// `METRIC '<name>' UNIT '<unit>' [DESCRIPTION '<description>'] <kind>`: the one metric a metrics
/// emitter exports, chosen by its kind.
const METRIC: OptionDeclaration = OptionDeclaration {
    keywords: "METRIC",
    presence: OptionPresence::Required,
    form: OptionForm::Choice(&[
        OptionChoice {
            name: "GAUGE",
            value: Some(OptionValue::Clause),
            example: "METRIC 'temperature' UNIT 'Cel' GAUGE",
        },
        OptionChoice {
            name: "SUM",
            value: Some(OptionValue::Clause),
            example: "METRIC 'requests' UNIT '1' SUM MONOTONIC DELTA",
        },
        OptionChoice {
            name: "HISTOGRAM",
            value: Some(OptionValue::Clause),
            example: "METRIC 'latency' UNIT 'ms' HISTOGRAM CUMULATIVE",
        },
    ]),
};

/// The largest Export response an OTEL emitter reads from its receiver, over gRPC or HTTP,
/// including after decompression. A larger answer fails its export without a resend.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the OTLP specification requires a client to limit an Export response, including \
                  after decompression, recommends 4 MiB for OTLP/HTTP and admits the 4 MiB gRPC \
                  default"
    )
)]
pub const OTEL_EXPORT_RESPONSE_BYTES: u64 = 4 * 1024 * 1024;

/// The buffer that holds pending encoded Export requests.
pub const OTEL_EXPORT_REQUEST: BufferName = BufferName::new("export_request");
/// The buffer that holds the answer of an OTLP/HTTP Export.
pub const OTEL_EXPORT_RESPONSE: BufferName = BufferName::new("export_response");

/// What the connector of a OTEL holds and how long it waits.
const OTEL_BOUNDS: DeclaredBounds = DeclaredBounds {
    // BATCH is required, so every Export request is divided at the emitter's MAX SIZE: a
    // candidate above it is halved, and a record that alone exceeds it is rejected.
    buffers: &[
        DeclaredBuffer {
            name: OTEL_EXPORT_REQUEST,
            owner: crate::BufferOwner::Instance,
            counting: BufferCounting::Measured,
            holds: "encoded requests waiting to be sent and the one being sent. BATCH MAX SIZE \
                    bounds each request before compression",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::BatchBytes(crate::BufferLimitScope::PerRequest),
                overflow: BufferOverflow::Backpressure,
            },
        },
        super::bounds::HTTP2_RESPONSE_WINDOW,
        DeclaredBuffer {
            name: OTEL_EXPORT_RESPONSE,
            owner: crate::BufferOwner::Operation,
            counting: BufferCounting::Measured,
            holds: "an OTLP/HTTP Export response, read as it arrives, including after \
                    decompression",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Scoped {
                    capacity: &BufferCapacity::Bytes(OTEL_EXPORT_RESPONSE_BYTES),
                    scope: crate::BufferLimitScope::PerResponse,
                },
                overflow: BufferOverflow::FailExport,
            },
        },
        DeclaredBuffer {
            name: BufferName::new("grpc_response"),
            owner: crate::BufferOwner::Operation,
            counting: BufferCounting::Unknown,
            holds: "a decoded OTLP/gRPC Export response, including after decompression",
            bound: BufferBound::Bounded {
                capacity: BufferCapacity::Scoped {
                    capacity: &BufferCapacity::Bytes(OTEL_EXPORT_RESPONSE_BYTES),
                    scope: crate::BufferLimitScope::PerResponse,
                },
                overflow: BufferOverflow::FailExport,
            },
        },
    ],
    waits: &[DeclaredWait {
        wait: "an export: name resolution, connection, TLS and the response",
        bound: WaitBound::Key {
            key: ClientConfigKey::TIMEOUT,
            omitted: OmittedDeadline::Required,
        },
    }],
    driver_limits: &[
        "gRPC responses above 4 MiB fail the export without a collector status or automatic \
         resend.",
    ],
};

/// One status an OTLP receiver can answer an Export request with, and its declared outcome.
const fn status(number: u32, outcome: ConnectorOutcome) -> ExternalOutcomeDeclaration {
    ExternalOutcomeDeclaration {
        answer: ExternalResponseCode::Number(number),
        outcome,
    }
}

/// The statuses an OTLP receiver answers an Export request with, which `error.external_code` holds,
/// and what each says of the request: the three-digit HTTP status under the `http/protobuf`
/// protocol, or the decimal gRPC status code under `grpc`. The two spaces never share a number,
/// because HTTP statuses run from 100 to 599 and gRPC status codes from 0 to 16.
///
/// `400` and `INVALID_ARGUMENT` (`3`) refuse what the request carries, and so does `413`, which says
/// that the request is larger than the receiver takes. `401`, `403`, `404`, `UNAUTHENTICATED` (`16`),
/// `PERMISSION_DENIED` (`7`), `NOT_FOUND` (`5`) and `UNIMPLEMENTED` (`12`) refuse the client as it is
/// configured, which only an operator repairs. `429` and the gRPC codes the OTLP specification lets
/// a client retry, `CANCELLED` (`1`), `DEADLINE_EXCEEDED` (`4`), `RESOURCE_EXHAUSTED` (`8`),
/// `ABORTED` (`10`), `OUT_OF_RANGE` (`11`), `UNAVAILABLE` (`14`) and `DATA_LOSS` (`15`), are
/// transient. A status named nowhere here is transient when it is an HTTP server error (`5xx`), and
/// otherwise a misconfiguration, because the OTLP specification forbids retrying it unchanged.
pub const OTEL_EXPORT_STATUS_CODES: ExternalCodeDeclaration = ExternalCodeDeclaration {
    space: "OTLP transport status code",
    form: "the three-digit HTTP status under the http/protobuf protocol, or the decimal gRPC \
           status code under grpc",
    example: "400",
    outcomes: &[
        // OTLP/HTTP.
        status(400, ConnectorOutcome::RecordRejection),
        status(413, ConnectorOutcome::RecordRejection),
        status(401, ConnectorOutcome::Misconfiguration),
        status(403, ConnectorOutcome::Misconfiguration),
        status(404, ConnectorOutcome::Misconfiguration),
        status(429, ConnectorOutcome::Transient),
        // OTLP/gRPC: INVALID_ARGUMENT.
        status(3, ConnectorOutcome::RecordRejection),
        // UNAUTHENTICATED, PERMISSION_DENIED, NOT_FOUND and UNIMPLEMENTED.
        status(16, ConnectorOutcome::Misconfiguration),
        status(7, ConnectorOutcome::Misconfiguration),
        status(5, ConnectorOutcome::Misconfiguration),
        status(12, ConnectorOutcome::Misconfiguration),
        // CANCELLED, DEADLINE_EXCEEDED, RESOURCE_EXHAUSTED, ABORTED, OUT_OF_RANGE, UNAVAILABLE and
        // DATA_LOSS.
        status(1, ConnectorOutcome::Transient),
        status(4, ConnectorOutcome::Transient),
        status(8, ConnectorOutcome::Transient),
        status(10, ConnectorOutcome::Transient),
        status(11, ConnectorOutcome::Transient),
        status(14, ConnectorOutcome::Transient),
        status(15, ConnectorOutcome::Transient),
    ],
};

/// What every OTEL emitter declares: an export is one request the collector answers, and its fields
/// are mapped directly rather than encoded by a codec.
const fn otel_capabilities(
    publishing_modes: &'static [crate::DeclaredPublishing],
    options: &'static [OptionDeclaration],
) -> EmitterEntityCapabilities {
    EmitterEntityCapabilities {
        events: crate::DeclaredEvents::NONE,
        instancing: crate::EmitterInstancingCapability::Instances,
        headers: None,
        reference: EmitterReferenceKind::Client(ConnectorKind::Otel),
        body: EmitterBodyForm::Values,
        payload: super::EmitterPayloadFormat::Otlp,
        // An Export request holds every record it carries while it is sent, so the emitter's
        // own BATCH bounds it.
        batch: EmitterBatchLegality::Required { maximum: None },
        requires_batch_transformation: false,
        publishing_modes,
        // One export request is applied whole or not at all.
        lost_in_flight: crate::LostInFlightDeclaration::Refused,
        locator: None,
        options,
        envelope: &[],
        external_code: Some(OTEL_EXPORT_STATUS_CODES),
        bounds: OTEL_BOUNDS,
    }
}

macro_rules! otel_emitter_declarations {
    ($($Emitter:ident($Mode:ident) => $options:expr),+ $(,)?) => {
        $(
            impl EmitterDeclaration for $Emitter {
                const CAPABILITIES: EmitterEntityCapabilities = otel_capabilities($Mode::KINDS, $options);
            }

            impl EmitterEntityBody for $Emitter {
                fn reference(&self) -> EmitterReference<'_> {
                    EmitterReference::Client(EmitterClientReference {
                        client: &self.client,
                        connector: ConnectorKind::Otel,
                    })
                }

                fn client_mut(&mut self) -> Option<&mut ClientName> {
                    Some(&mut self.client)
                }

                fn value_mappings(&self) -> EmitterValueMappings<'_> {
                    self.mappings.value_mappings()
                }

                fn mapped_value_types(&self) -> Option<MappedValueTypes> {
                    Some(self.declared_value_types())
                }
            }
        )+
    };
}

otel_emitter_declarations!(
    OtelLogsEmitter(OtelLogsPublishingMode) => &[ATTRIBUTES, RESOURCE, SCOPE],
    OtelTracesEmitter(OtelTracesPublishingMode) => &[ATTRIBUTES, RESOURCE, SCOPE],
    OtelMetricsEmitter(OtelMetricsPublishingMode) => &[METRIC, ATTRIBUTES, RESOURCE, SCOPE],
);

/// One change an `ALTER OTEL … EMITTER` writes to what its exports carry beside their values.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum OtelMappingChange {
    /// `SET ATTRIBUTES { '<name>' = <expression>, … }`.
    Attributes(Vec<OtelValueMapping>),
    /// `DROP ATTRIBUTES`.
    DropAttributes,
    /// `SET RESOURCE { '<name>' = <literal>, … }`.
    Resource(Vec<OtelValueMapping>),
    /// `DROP RESOURCE`.
    DropResource,
    /// `SET SCOPE '<name>' [VERSION '<version>']`.
    Scope(OtelScope),
    /// `DROP SCOPE`.
    DropScope,
}

impl OtelMappingChange {
    /// Writes the change into `mappings`, those of an emitter of `entity`, or leaves them as they
    /// were and says why the change does not apply.
    fn apply_to(
        &self,
        mappings: &mut OtelMappings,
        entity: crate::EmitterEntityKind,
    ) -> error_stack::Result<(), crate::AlterEmitterError> {
        let not_written = |option: &'static str| {
            error_stack::Report::new(crate::AlterEmitterError::OptionNotWritten { entity, option })
        };
        match self {
            Self::Attributes(attributes) => mappings.attributes = attributes.clone(),
            Self::DropAttributes => {
                if mappings.attributes.is_empty() {
                    return Err(not_written("ATTRIBUTES"));
                }
                mappings.attributes.clear();
            }
            Self::Resource(resource) => mappings.resource = resource.clone(),
            Self::DropResource => {
                if mappings.resource.is_empty() {
                    return Err(not_written("RESOURCE"));
                }
                mappings.resource.clear();
            }
            Self::Scope(scope) => mappings.scope = Some(scope.clone()),
            Self::DropScope => {
                if mappings.scope.take().is_none() {
                    return Err(not_written("SCOPE"));
                }
            }
        }
        Ok(())
    }

    /// The change as the `ALTER` operation that writes it.
    fn to_canonical_plexus(&self) -> error_stack::Result<String, crate::CanonicalPlexusError> {
        let text = match self {
            Self::Attributes(attributes) => format!(
                "SET ATTRIBUTES {{ {} }}",
                crate::canonical::value_mapping_items(attributes)?.join(", ")
            ),
            Self::DropAttributes => "DROP ATTRIBUTES".to_owned(),
            Self::Resource(resource) => format!(
                "SET RESOURCE {{ {} }}",
                crate::canonical::value_mapping_items(resource)?.join(", ")
            ),
            Self::DropResource => "DROP RESOURCE".to_owned(),
            Self::Scope(scope) => format!("SET {}", scope.to_canonical_plexus()),
            Self::DropScope => "DROP SCOPE".to_owned(),
        };
        Ok(text)
    }
}

/// One change an `ALTER OTEL LOGS EMITTER` writes to the body of the emitter it changes.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum OtelLogsEmitterChange {
    /// `SET ATTRIBUTES`, `SET RESOURCE` or `SET SCOPE`, or the `DROP` of one.
    Mappings(OtelMappingChange),
    /// `SET MODE <mode>`.
    Mode(OtelLogsPublishingMode),
}

impl crate::EmitterEntityChange for OtelLogsEmitterChange {
    type Entity = OtelLogsEmitter;

    fn apply_to(
        &self,
        entity: &mut OtelLogsEmitter,
    ) -> error_stack::Result<(), crate::AlterEmitterError> {
        match self {
            Self::Mappings(change) => change.apply_to(
                &mut entity.mappings,
                <OtelLogsEmitter as crate::EmitterEntityModel>::KIND,
            )?,
            Self::Mode(mode) => entity.mode = mode.clone(),
        }
        Ok(())
    }

    fn to_canonical_plexus(&self) -> error_stack::Result<String, crate::CanonicalPlexusError> {
        let text = match self {
            Self::Mappings(change) => change.to_canonical_plexus()?,
            Self::Mode(mode) => format!("SET MODE {}", mode.publishing().to_canonical_plexus()),
        };
        Ok(text)
    }
}

/// One change an `ALTER OTEL TRACES EMITTER` writes to the body of the emitter it changes.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum OtelTracesEmitterChange {
    /// `SET ATTRIBUTES`, `SET RESOURCE` or `SET SCOPE`, or the `DROP` of one.
    Mappings(OtelMappingChange),
    /// `SET MODE <mode>`.
    Mode(OtelTracesPublishingMode),
}

impl crate::EmitterEntityChange for OtelTracesEmitterChange {
    type Entity = OtelTracesEmitter;

    fn apply_to(
        &self,
        entity: &mut OtelTracesEmitter,
    ) -> error_stack::Result<(), crate::AlterEmitterError> {
        match self {
            Self::Mappings(change) => change.apply_to(
                &mut entity.mappings,
                <OtelTracesEmitter as crate::EmitterEntityModel>::KIND,
            )?,
            Self::Mode(mode) => entity.mode = mode.clone(),
        }
        Ok(())
    }

    fn to_canonical_plexus(&self) -> error_stack::Result<String, crate::CanonicalPlexusError> {
        let text = match self {
            Self::Mappings(change) => change.to_canonical_plexus()?,
            Self::Mode(mode) => format!("SET MODE {}", mode.publishing().to_canonical_plexus()),
        };
        Ok(text)
    }
}

/// One change an `ALTER OTEL METRICS EMITTER` writes to the body of the emitter it changes.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum OtelMetricsEmitterChange {
    /// `SET METRIC '<name>' UNIT '<unit>' [DESCRIPTION '<description>'] <kind>`.
    Metric(OtelMetric),
    /// `SET ATTRIBUTES`, `SET RESOURCE` or `SET SCOPE`, or the `DROP` of one.
    Mappings(OtelMappingChange),
    /// `SET MODE <mode>`.
    Mode(OtelMetricsPublishingMode),
}

impl crate::EmitterEntityChange for OtelMetricsEmitterChange {
    type Entity = OtelMetricsEmitter;

    fn apply_to(
        &self,
        entity: &mut OtelMetricsEmitter,
    ) -> error_stack::Result<(), crate::AlterEmitterError> {
        match self {
            Self::Metric(metric) => entity.metric = metric.clone(),
            Self::Mappings(change) => change.apply_to(
                &mut entity.mappings,
                <OtelMetricsEmitter as crate::EmitterEntityModel>::KIND,
            )?,
            Self::Mode(mode) => entity.mode = mode.clone(),
        }
        Ok(())
    }

    fn to_canonical_plexus(&self) -> error_stack::Result<String, crate::CanonicalPlexusError> {
        let text = match self {
            Self::Metric(metric) => format!("SET METRIC {}", metric.to_canonical_plexus()),
            Self::Mappings(change) => change.to_canonical_plexus()?,
            Self::Mode(mode) => format!("SET MODE {}", mode.publishing().to_canonical_plexus()),
        };
        Ok(text)
    }
}

connector_emitters! {
    connector Otel = "OTEL";
    /// What an OTEL emitter writes.
    pub enum OtelEmitter;
    /// A publishing-policy change for one of this connector's emitter entities.
    pub enum OtelEmitterMode;
    /// One change to the body of one of this connector's emitter entities.
    pub enum OtelEmitterChange;
    /// The entities an OTEL emitter writes: one per signal.
    pub enum OtelEmitterEntity {
        Logs(OtelLogsEmitter, OtelLogsPublishingMode, OtelLogsEmitterChange) = "LOGS";
        Traces(OtelTracesEmitter, OtelTracesPublishingMode, OtelTracesEmitterChange) = "TRACES";
        Metrics(OtelMetricsEmitter, OtelMetricsPublishingMode, OtelMetricsEmitterChange) = "METRICS";
    }
}

impl OtelEmitter {
    /// The complete current VALUES table of the selected signal and metric shape.
    pub fn value_fields(&self) -> &'static [ClosedValueField] {
        let declaration = crate::defined_names(ConnectorKind::Otel)
            .values_for(EmitterEntityKind::Otel(self.entity()))
            .verified("every OTEL emitter declares its closed VALUES");
        let shape_index = match self {
            Self::Logs(_) | Self::Traces(_) => 0,
            Self::Metrics(connector) => match connector.metric.kind {
                OtelMetricKind::Gauge | OtelMetricKind::Sum { .. } => 0,
                OtelMetricKind::Histogram { .. } => 1,
            },
        };
        declaration.shapes[shape_index].fields
    }

    pub fn is_delta(&self) -> bool {
        if let Self::Metrics(connector) = self {
            connector.metric.kind.is_delta()
        } else {
            false
        }
    }

    pub fn client(&self) -> &ClientName {
        match self {
            Self::Logs(connector) => &connector.client,
            Self::Traces(connector) => &connector.client,
            Self::Metrics(connector) => &connector.client,
        }
    }

    /// The mappings every signal shares.
    pub fn mappings(&self) -> &OtelMappings {
        match self {
            Self::Logs(connector) => &connector.mappings,
            Self::Traces(connector) => &connector.mappings,
            Self::Metrics(connector) => &connector.mappings,
        }
    }
}

impl OtelMetricKind {
    pub const fn is_delta(&self) -> bool {
        matches!(
            self,
            Self::Sum {
                temporality: OtelAggregationTemporality::Delta,
                ..
            } | Self::Histogram {
                temporality: OtelAggregationTemporality::Delta
            }
        )
    }
}

super::publishing::emitter_modes! {
    pub enum OtelLogsPublishingMode {
        Ack { retry_policy: crate::EmitterRetryPolicy } => RequestAck,
    }
}

super::publishing::emitter_modes! {
    pub enum OtelTracesPublishingMode {
        Ack { retry_policy: crate::EmitterRetryPolicy } => RequestAck,
    }
}

super::publishing::emitter_modes! {
    pub enum OtelMetricsPublishingMode {
        Ack { retry_policy: crate::EmitterRetryPolicy } => RequestAck,
    }
}
