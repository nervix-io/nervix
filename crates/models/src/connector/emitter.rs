//! The destinations an emitter publishes to, and what every one of them declares.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** The union of emitter Models and the kind that names every emitter pair, the declaration
//!   each emitter entity makes whatever its statement says, the contract the body of an emitter statement
//!   fulfils, and the value mapping the direct `VALUES` emitters share.
//! - **Depends on.** The connector modules' entity Models, the emitter's batching and publishing
//!   vocabulary, the shapes a declaration is written in, expressions, and the names a body
//!   references.
//! - **Must not know.** How an emitter is opened, published to, retried or committed at run time.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::fmt::{Display, Formatter};

use meticulous::ResultExt as _;
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};

use super::{
    BigQueryEmitter, BigQueryEmitterChange, ChoiceRequirement, ClickHouseEmitter,
    ClickHouseEmitterChange, ClientEmitter, ClientEmitterChange, DeclaredBounds,
    ElasticsearchEmitter, ElasticsearchEmitterChange, EnvelopeClauseKind, ExternalAnswers,
    ExternalCodeDeclaration, ExternalOutcomeDeclaration, HeaderModel, HttpEmitter,
    HttpEmitterChange, IcebergEmitter, IcebergEmitterChange, KafkaEmitter, KafkaEmitterChange,
    LocatorDeclaration, MongoDbEmitter, MongoDbEmitterChange, MqttEmitter, MqttEmitterChange,
    MySqlEmitter, MySqlEmitterChange, NatsEmitter, NatsEmitterChange, OptionDeclaration,
    OtelEmitter, OtelEmitterChange, PostgresEmitter, PostgresEmitterChange, PrometheusEmitter,
    PrometheusEmitterChange, PulsarEmitter, PulsarEmitterChange, RabbitMqEmitter,
    RabbitMqEmitterChange, RedisEmitter, RedisEmitterChange, RuntimeCapability, SentryEmitter,
    SentryEmitterChange, SnowflakeEmitter, SnowflakeEmitterChange, SqsEmitter, SqsEmitterChange,
    SyslogEmitter, SyslogEmitterChange, WrittenChoice, ZeroMqEmitter, ZeroMqEmitterChange,
    entity_union::emitter_destinations, external_name::ExternalNameError,
};
use crate::{
    AlterEmitterError, BigQueryTableEmitterMode, ClickHouseTableEmitterMode, ClientEmitterMode,
    ClientName, ConnectorKind, ElasticsearchIndexEmitterMode, EmitterBatchLegality,
    EmitterEntityKind, EmitterPublishing, EmitterPublishingModeKind, EndpointName, EndpointType,
    Expression, HttpRequestEmitterMode, IcebergTableEmitterMode, KafkaTopicEmitterMode,
    MongoDbCollectionEmitterMode, MqttTopicEmitterMode, MySqlTableEmitterMode, NatsEmitterMode,
    OtelEmitterMode, PostgresTableEmitterMode, PrometheusEmitterMode, PulsarTopicEmitterMode,
    RabbitMqEmitterMode, RedisPubSubEmitterMode, SchemaName, SentryEventEmitterMode,
    SnowflakeTableEmitterMode, SqsQueueEmitterMode, SyslogCollectorEmitterMode,
    ZeroMqPushEmitterMode,
};

/// One column, attribute or field a direct `VALUES` emitter writes, and the expression that computes
/// it.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct EmitterValueMapping {
    pub column: String,
    pub expression: Expression,
}

/// The expressions a direct `VALUES` emitter sends across its external boundary, in the groups its
/// statement writes them in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EmitterValueMappings<'a> {
    pub values: &'a [EmitterValueMapping],
    pub attributes: &'a [EmitterValueMapping],
    pub resource: &'a [EmitterValueMapping],
    pub labels: &'a [EmitterValueMapping],
    pub document_id: Option<&'a EmitterValueMapping>,
}

impl<'a> EmitterValueMappings<'a> {
    /// Every mapping and its group, in the same order as the projected columns.
    pub fn declared(self) -> impl Iterator<Item = crate::DeclaredValueMapping<'a>> {
        self.values
            .iter()
            .map(|mapping| crate::DeclaredValueMapping {
                section: crate::MappedValueSection::Values,
                mapping,
            })
            .chain(
                self.attributes
                    .iter()
                    .map(|mapping| crate::DeclaredValueMapping {
                        section: crate::MappedValueSection::Attributes,
                        mapping,
                    }),
            )
            .chain(
                self.resource
                    .iter()
                    .map(|mapping| crate::DeclaredValueMapping {
                        section: crate::MappedValueSection::Resource,
                        mapping,
                    }),
            )
            .chain(
                self.labels
                    .iter()
                    .map(|mapping| crate::DeclaredValueMapping {
                        section: crate::MappedValueSection::Labels,
                        mapping,
                    }),
            )
            .chain(self.document_id.map(|mapping| crate::DeclaredValueMapping {
                section: crate::MappedValueSection::DocumentId,
                mapping,
            }))
    }

    /// The mappings of an emitter whose payload a codec encodes, which writes no direct value.
    pub const fn none() -> Self {
        Self {
            values: &[],
            attributes: &[],
            resource: &[],
            labels: &[],
            document_id: None,
        }
    }

    /// The mappings of an emitter that writes one `VALUES` map and nothing beside it.
    pub const fn values(values: &'a [EmitterValueMapping]) -> Self {
        Self {
            values,
            attributes: &[],
            resource: &[],
            labels: &[],
            document_id: None,
        }
    }

    /// Every projected mapping, with document metadata after the document fields.
    pub fn iter(self) -> impl Iterator<Item = &'a EmitterValueMapping> {
        self.values
            .iter()
            .chain(self.attributes)
            .chain(self.resource)
            .chain(self.labels)
            .chain(self.document_id)
    }
}

/// A configured client the body of an emitter names, and the connector that client must configure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EmitterClientReference<'a> {
    pub client: &'a ClientName,
    pub connector: ConnectorKind,
}

/// The model the body of one emitter names to publish to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EmitterReference<'a> {
    /// The configured client the emitter publishes through.
    Client(EmitterClientReference<'a>),
    /// An object-store client whose concrete connector is resolved during planning.
    StorageClient(&'a ClientName),
    /// A server endpoint the emitter exposes its output on.
    Endpoint(&'a EndpointName),
    /// The schema of the native batches session consumers receive.
    Schema(&'a SchemaName),
}

/// What kind of model the body of an emitter statement names to publish to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EmitterReferenceKind {
    /// A configured client of one connector.
    Client(ConnectorKind),
    /// A configured client of any one of these connectors, resolved from its configured client: the object store an Iceberg destination writes its data files to.
    StorageClient(&'static [ConnectorKind]),
    /// A server endpoint of one type this cluster serves.
    Endpoint(EndpointType),
    /// The schema of the native batches session consumers receive.
    Schema,
}

impl EmitterReferenceKind {
    /// Whether a body of this reference kind can publish through a client of `connector`.
    ///
    /// A storage client is one of the object stores an entity declares, three at most.
    pub fn admits_client(self, connector: ConnectorKind) -> bool {
        match self {
            Self::Client(declared) => declared == connector,
            Self::StorageClient(declared) => declared.contains(&connector),
            Self::Endpoint(_) | Self::Schema => false,
        }
    }

    /// Whether a body of this reference kind can expose through an endpoint of `endpoint_type`.
    pub fn admits_endpoint(self, endpoint_type: EndpointType) -> bool {
        matches!(self, Self::Endpoint(declared) if declared == endpoint_type)
    }
}

impl Display for EmitterReferenceKind {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Client(connector) => f.write_str(connector.keyword()),
            Self::StorageClient(connectors) => {
                for (index, connector) in connectors.iter().enumerate() {
                    if index > 0 {
                        f.write_str(" or ")?;
                    }
                    f.write_str(connector.keyword())?;
                }
                Ok(())
            }
            Self::Endpoint(endpoint_type) => write!(f, "{endpoint_type} ENDPOINT"),
            Self::Schema => f.write_str("SCHEMA"),
        }
    }
}

/// How an emitter's body is formed: what follows its publishing mode, or what its destination
/// writes in place of a codec.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display)]
pub enum EmitterBodyForm {
    /// `ENCODE USING <codec>`: a codec encodes every payload.
    #[strum(serialize = "ENCODE USING")]
    Codec,
    /// `ENCODE USING <codec>` or `WITHOUT BODY`: a request carries an encoded payload or none.
    #[strum(serialize = "ENCODE USING or WITHOUT BODY")]
    CodecOrWithoutBody,
    /// `VALUES { … }` in the destination: the emitter writes the mapped values directly.
    #[strum(serialize = "VALUES")]
    Values,
    /// The output the emitter constructs against the destination's schema, delivered as native
    /// batches.
    #[strum(serialize = "native Arrow output")]
    Native,
}

impl EmitterBodyForm {
    /// Whether a configured body is one of the forms this entity declares.
    pub const fn admits(self, body: &crate::EmitterBody) -> bool {
        matches!(
            (self, body),
            (
                Self::Codec | Self::CodecOrWithoutBody,
                crate::EmitterBody::Codec { .. }
            ) | (Self::CodecOrWithoutBody, crate::EmitterBody::WithoutBody)
                | (Self::Values, crate::EmitterBody::Values)
                | (Self::Native, crate::EmitterBody::Client)
        )
    }

    /// Whether every emitter of this form names a codec.
    pub const fn requires_codec(self) -> bool {
        match self {
            Self::Codec => true,
            Self::CodecOrWithoutBody | Self::Values | Self::Native => false,
        }
    }
}

/// The native payload boundary an entity prepares, or the codec that selects it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display)]
pub enum EmitterPayloadFormat {
    #[strum(serialize = "codec")]
    Codec,
    #[strum(serialize = "Arrow IPC batch")]
    ArrowIpc,
    #[strum(serialize = "OTLP Export request")]
    Otlp,
    #[strum(serialize = "RowBinaryWithNamesAndTypes insert")]
    ClickHouseRowBinary,
    #[strum(serialize = "binary-array insert")]
    BinaryArrays,
    #[strum(serialize = "parameterized insert")]
    Parameters,
    #[strum(serialize = "BSON bulk write")]
    Bson,
    #[strum(serialize = "SQL API statement request")]
    SnowflakeStatement,
    #[strum(serialize = "Parquet data file")]
    Parquet,
    #[strum(serialize = "Prometheus exposition")]
    PrometheusExposition,
    #[strum(serialize = "BigQuery Storage Write proto2 rows")]
    BigQueryProtoRows,
    #[strum(serialize = "Elasticsearch bulk create JSON lines")]
    ElasticsearchBulk,
}

/// One publishing mode an emitter entity offers, and what a statement writes beside it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeclaredPublishing {
    pub kind: EmitterPublishingModeKind,
    /// The choices of the entity's options a statement must make to name this mode.
    pub requires: &'static [ChoiceRequirement],
}

impl DeclaredPublishing {
    /// The mode of `kind`, which a statement names whatever its options choose.
    pub const fn of(kind: EmitterPublishingModeKind) -> Self {
        Self {
            kind,
            requires: &[],
        }
    }

    /// This mode, named only where a statement makes the `requires` choices.
    pub const fn requiring(self, requires: &'static [ChoiceRequirement]) -> Self {
        Self { requires, ..self }
    }
}

/// What every emitter of one entity declares, whatever its statement says: everything a statement
/// can say about it, and what it does with what a statement says.
///
/// This lives in the vocabulary so the registry can validate an emitter, and a host can prepare
/// one, without naming the connector crate that implements its emitter. The grammar, completion,
/// documentation and the generated conformance tests read the same declaration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EmitterEntityCapabilities {
    /// The transport observations its connector may count through the host.
    pub events: crate::DeclaredEvents,
    /// Whether its emitters may declare `INSTANCES`, or run one instance for a declared reason.
    pub instancing: crate::EmitterInstancingCapability,
    /// What the `write_header` calls of an emitter's record become on the message it publishes,
    /// or `None` where its messages carry no transport headers.
    pub headers: Option<HeaderModel>,
    /// What its body names to publish to.
    pub reference: EmitterReferenceKind,
    /// How an emitter's body is formed.
    pub body: EmitterBodyForm,
    /// The payload size boundary, selected by the codec or owned by this native entity.
    pub payload: EmitterPayloadFormat,
    /// Whether an emitter may write the batching clause, and how large a batch may grow.
    pub batch: EmitterBatchLegality,
    /// Whether a batch can only be published through the codec's `ON EMITTING BATCH` value.
    pub requires_batch_transformation: bool,
    /// The publishing modes its emitters may name, each kind at most once, with the option
    /// choices each needs written beside it.
    pub publishing_modes: &'static [DeclaredPublishing],
    /// Whether a transfer of several messages its emitters send can break after part of it was
    /// written, in which of its publishing modes and over which client transports, so that a
    /// statement there says with `ON LOST IN FLIGHT` what happens to the messages it wrote.
    pub lost_in_flight: crate::LostInFlightDeclaration,
    /// The name that locates what it writes, for an entity whose destination names one.
    pub locator: Option<LocatorDeclaration>,
    /// The options its destination writes after the locator, in the order a statement writes
    /// them.
    pub options: &'static [OptionDeclaration],
    /// The envelope clauses its emitters may write, each kind at most once.
    pub envelope: &'static [EnvelopeClauseKind],
    /// The codes its outside system answers a refused record or a failed write with, which an
    /// emitter's error route reads as `error.external_code`, or `None` where that system answers
    /// with no code of its own.
    pub external_code: Option<ExternalCodeDeclaration>,
    /// What its connector holds and how long it waits.
    pub bounds: DeclaredBounds,
}

impl EmitterEntityCapabilities {
    /// Whether an emitter's programs can write transport headers with `write_header`.
    pub const fn writes_headers(&self) -> bool {
        self.headers.is_some()
    }

    /// The publishing mode of `kind` its emitters may name, where it declares one.
    ///
    /// An entity declares each kind at most once, so the scan is bounded by the kinds there are.
    pub fn declared_publishing(
        &self,
        kind: EmitterPublishingModeKind,
    ) -> Option<&'static DeclaredPublishing> {
        self.publishing_modes.iter().find(|mode| mode.kind == kind)
    }

    /// The kind of every publishing mode its emitters may name, in declared order.
    pub fn publishing_kinds(&self) -> Vec<EmitterPublishingModeKind> {
        self.publishing_modes.iter().map(|mode| mode.kind).collect()
    }

    /// Whether an emitter may name a publishing mode of `kind`.
    pub fn accepts_publishing_mode_kind(&self, kind: EmitterPublishingModeKind) -> bool {
        self.declared_publishing(kind).is_some()
    }

    /// Whether an emitter's publishing configuration matches its declared publishing modes.
    ///
    /// Entities with no declared modes accept only [`EmitterPublishing::None`]; entities with
    /// declared modes accept only one of those modes.
    pub fn accepts_publishing(&self, publishing: EmitterPublishing<'_>) -> bool {
        if self.publishing_modes.is_empty() {
            return matches!(publishing, EmitterPublishing::None);
        }
        publishing
            .kind()
            .is_some_and(|kind| self.accepts_publishing_mode_kind(kind))
    }

    /// The requirement of the publishing mode `mode` that a statement of the pair `entity` leaves
    /// unmet: the option choices the entity declares the mode needs written beside it, where the
    /// statement does not make every one. `chosen` names the choice the statement makes for an
    /// option, by the option's keywords. A mode the entity does not declare is the grammar's to
    /// refuse, so it has no requirement here.
    pub fn unmet_publishing(
        &self,
        entity: EmitterEntityKind,
        mode: EmitterPublishingModeKind,
        chosen: &dyn Fn(&str) -> Option<&'static str>,
    ) -> Option<UnmetPublishingRequirement> {
        let declared = self.declared_publishing(mode)?;
        if ChoiceRequirement::all_met(declared.requires, chosen) {
            return None;
        }
        Some(UnmetPublishingRequirement {
            entity,
            mode,
            requires: declared.requires,
            written: WrittenChoice::of(declared.requires, chosen),
        })
    }

    /// The option its destination opens with `keywords`, where it declares one.
    ///
    /// An entity declares a handful of options in one constant, so scanning them is bounded by
    /// the declaration.
    pub fn option(&self, keywords: &str) -> Option<&'static OptionDeclaration> {
        self.options
            .iter()
            .find(|option| option.keywords == keywords)
    }

    /// Direct-value emitters write optional payload settings after VALUES. A document identity
    /// belongs to the destination and is written before MODE.
    pub fn option_precedes_mode(&self, option: &OptionDeclaration) -> bool {
        self.body != EmitterBodyForm::Values
            || option.is_required()
            || matches!(
                option.form,
                crate::OptionForm::Value {
                    value: crate::OptionValue::DocumentId,
                    ..
                }
            )
    }

    /// Whether its emitters may write the envelope clause `kind`.
    ///
    /// An entity declares each of the nine clause kinds at most once.
    pub fn declares_envelope_clause(&self, kind: EnvelopeClauseKind) -> bool {
        self.envelope.contains(&kind)
    }

    /// What every emitter of `kind` declares.
    pub const fn of(kind: EmitterEntityKind) -> Self {
        match kind {
            EmitterEntityKind::Client(entity) => super::client::emitter_entity_capabilities(entity),
            EmitterEntityKind::Http(entity) => super::http::emitter_entity_capabilities(entity),
            EmitterEntityKind::Kafka(entity) => super::kafka::emitter_entity_capabilities(entity),
            EmitterEntityKind::Pulsar(entity) => super::pulsar::emitter_entity_capabilities(entity),
            EmitterEntityKind::RabbitMq(entity) => {
                super::rabbitmq::emitter_entity_capabilities(entity)
            }
            EmitterEntityKind::Redis(entity) => super::redis::emitter_entity_capabilities(entity),
            EmitterEntityKind::Mqtt(entity) => super::mqtt::emitter_entity_capabilities(entity),
            EmitterEntityKind::Nats(entity) => super::nats::emitter_entity_capabilities(entity),
            EmitterEntityKind::ZeroMq(entity) => super::zeromq::emitter_entity_capabilities(entity),
            EmitterEntityKind::Sqs(entity) => super::sqs::emitter_entity_capabilities(entity),
            EmitterEntityKind::Sentry(entity) => super::sentry::emitter_entity_capabilities(entity),
            EmitterEntityKind::Syslog(entity) => super::syslog::emitter_entity_capabilities(entity),
            EmitterEntityKind::Prometheus(entity) => {
                super::prometheus::emitter_entity_capabilities(entity)
            }
            EmitterEntityKind::Otel(entity) => super::otel::emitter_entity_capabilities(entity),
            EmitterEntityKind::ClickHouse(entity) => {
                super::clickhouse::emitter_entity_capabilities(entity)
            }
            EmitterEntityKind::Postgres(entity) => {
                super::postgres::emitter_entity_capabilities(entity)
            }
            EmitterEntityKind::MySql(entity) => super::mysql::emitter_entity_capabilities(entity),
            EmitterEntityKind::MongoDb(entity) => {
                super::mongodb::emitter_entity_capabilities(entity)
            }
            EmitterEntityKind::Snowflake(entity) => {
                super::snowflake::emitter_entity_capabilities(entity)
            }
            EmitterEntityKind::Iceberg(entity) => {
                super::iceberg::emitter_entity_capabilities(entity)
            }
            EmitterEntityKind::BigQuery(entity) => {
                super::bigquery::emitter_entity_capabilities(entity)
            }
            EmitterEntityKind::Elasticsearch(entity) => {
                super::elasticsearch::emitter_entity_capabilities(entity)
            }
        }
    }

    /// Whether `kind`'s outside system answers its connector at all.
    pub const fn external_answers_of(kind: EmitterEntityKind) -> ExternalAnswers {
        match kind {
            EmitterEntityKind::Client(entity) => super::client::emitter_external_answers(entity),
            EmitterEntityKind::Http(entity) => super::http::emitter_external_answers(entity),
            EmitterEntityKind::Kafka(entity) => super::kafka::emitter_external_answers(entity),
            EmitterEntityKind::Pulsar(entity) => super::pulsar::emitter_external_answers(entity),
            EmitterEntityKind::RabbitMq(entity) => {
                super::rabbitmq::emitter_external_answers(entity)
            }
            EmitterEntityKind::Redis(entity) => super::redis::emitter_external_answers(entity),
            EmitterEntityKind::Mqtt(entity) => super::mqtt::emitter_external_answers(entity),
            EmitterEntityKind::Nats(entity) => super::nats::emitter_external_answers(entity),
            EmitterEntityKind::ZeroMq(entity) => super::zeromq::emitter_external_answers(entity),
            EmitterEntityKind::Sqs(entity) => super::sqs::emitter_external_answers(entity),
            EmitterEntityKind::Sentry(entity) => super::sentry::emitter_external_answers(entity),
            EmitterEntityKind::Syslog(entity) => super::syslog::emitter_external_answers(entity),
            EmitterEntityKind::Prometheus(entity) => {
                super::prometheus::emitter_external_answers(entity)
            }
            EmitterEntityKind::Otel(entity) => super::otel::emitter_external_answers(entity),
            EmitterEntityKind::ClickHouse(entity) => {
                super::clickhouse::emitter_external_answers(entity)
            }
            EmitterEntityKind::Postgres(entity) => {
                super::postgres::emitter_external_answers(entity)
            }
            EmitterEntityKind::MySql(entity) => super::mysql::emitter_external_answers(entity),
            EmitterEntityKind::MongoDb(entity) => super::mongodb::emitter_external_answers(entity),
            EmitterEntityKind::Snowflake(entity) => {
                super::snowflake::emitter_external_answers(entity)
            }
            EmitterEntityKind::Iceberg(entity) => super::iceberg::emitter_external_answers(entity),
            EmitterEntityKind::BigQuery(entity) => {
                super::bigquery::emitter_external_answers(entity)
            }
            EmitterEntityKind::Elasticsearch(entity) => {
                super::elasticsearch::emitter_external_answers(entity)
            }
        }
    }

    /// How `kind`'s row store holds each mapped value, where it declares a store.
    pub const fn store_encodings_of(
        kind: EmitterEntityKind,
    ) -> Option<&'static crate::StoreEncodings> {
        match kind {
            EmitterEntityKind::Client(entity) => super::client::emitter_store_encodings(entity),
            EmitterEntityKind::Http(entity) => super::http::emitter_store_encodings(entity),
            EmitterEntityKind::Kafka(entity) => super::kafka::emitter_store_encodings(entity),
            EmitterEntityKind::Pulsar(entity) => super::pulsar::emitter_store_encodings(entity),
            EmitterEntityKind::RabbitMq(entity) => super::rabbitmq::emitter_store_encodings(entity),
            EmitterEntityKind::Redis(entity) => super::redis::emitter_store_encodings(entity),
            EmitterEntityKind::Mqtt(entity) => super::mqtt::emitter_store_encodings(entity),
            EmitterEntityKind::Nats(entity) => super::nats::emitter_store_encodings(entity),
            EmitterEntityKind::ZeroMq(entity) => super::zeromq::emitter_store_encodings(entity),
            EmitterEntityKind::Sqs(entity) => super::sqs::emitter_store_encodings(entity),
            EmitterEntityKind::Sentry(entity) => super::sentry::emitter_store_encodings(entity),
            EmitterEntityKind::Syslog(entity) => super::syslog::emitter_store_encodings(entity),
            EmitterEntityKind::Prometheus(entity) => {
                super::prometheus::emitter_store_encodings(entity)
            }
            EmitterEntityKind::Otel(entity) => super::otel::emitter_store_encodings(entity),
            EmitterEntityKind::ClickHouse(entity) => {
                super::clickhouse::emitter_store_encodings(entity)
            }
            EmitterEntityKind::Postgres(entity) => super::postgres::emitter_store_encodings(entity),
            EmitterEntityKind::MySql(entity) => super::mysql::emitter_store_encodings(entity),
            EmitterEntityKind::MongoDb(entity) => super::mongodb::emitter_store_encodings(entity),
            EmitterEntityKind::Snowflake(entity) => {
                super::snowflake::emitter_store_encodings(entity)
            }
            EmitterEntityKind::Iceberg(entity) => super::iceberg::emitter_store_encodings(entity),
            EmitterEntityKind::BigQuery(entity) => super::bigquery::emitter_store_encodings(entity),
            EmitterEntityKind::Elasticsearch(entity) => {
                super::elasticsearch::emitter_store_encodings(entity)
            }
        }
    }

    /// The outcomes `kind` declares for specific answers of its outside system.
    pub const fn external_outcomes_of(
        kind: EmitterEntityKind,
    ) -> &'static [ExternalOutcomeDeclaration] {
        match kind {
            EmitterEntityKind::Client(entity) => super::client::emitter_external_outcomes(entity),
            EmitterEntityKind::Http(entity) => super::http::emitter_external_outcomes(entity),
            EmitterEntityKind::Kafka(entity) => super::kafka::emitter_external_outcomes(entity),
            EmitterEntityKind::Pulsar(entity) => super::pulsar::emitter_external_outcomes(entity),
            EmitterEntityKind::RabbitMq(entity) => {
                super::rabbitmq::emitter_external_outcomes(entity)
            }
            EmitterEntityKind::Redis(entity) => super::redis::emitter_external_outcomes(entity),
            EmitterEntityKind::Mqtt(entity) => super::mqtt::emitter_external_outcomes(entity),
            EmitterEntityKind::Nats(entity) => super::nats::emitter_external_outcomes(entity),
            EmitterEntityKind::ZeroMq(entity) => super::zeromq::emitter_external_outcomes(entity),
            EmitterEntityKind::Sqs(entity) => super::sqs::emitter_external_outcomes(entity),
            EmitterEntityKind::Sentry(entity) => super::sentry::emitter_external_outcomes(entity),
            EmitterEntityKind::Syslog(entity) => super::syslog::emitter_external_outcomes(entity),
            EmitterEntityKind::Prometheus(entity) => {
                super::prometheus::emitter_external_outcomes(entity)
            }
            EmitterEntityKind::Otel(entity) => super::otel::emitter_external_outcomes(entity),
            EmitterEntityKind::ClickHouse(entity) => {
                super::clickhouse::emitter_external_outcomes(entity)
            }
            EmitterEntityKind::Postgres(entity) => {
                super::postgres::emitter_external_outcomes(entity)
            }
            EmitterEntityKind::MySql(entity) => super::mysql::emitter_external_outcomes(entity),
            EmitterEntityKind::MongoDb(entity) => super::mongodb::emitter_external_outcomes(entity),
            EmitterEntityKind::Snowflake(entity) => {
                super::snowflake::emitter_external_outcomes(entity)
            }
            EmitterEntityKind::Iceberg(entity) => super::iceberg::emitter_external_outcomes(entity),
            EmitterEntityKind::BigQuery(entity) => {
                super::bigquery::emitter_external_outcomes(entity)
            }
            EmitterEntityKind::Elasticsearch(entity) => {
                super::elasticsearch::emitter_external_outcomes(entity)
            }
        }
    }

    /// What a statement can make every emitter of `kind` do at run time: publish in each declared
    /// mode, write each option or choice, batch where batching is available, set each envelope
    /// clause and declared property, and give its error route the outside system's code where that
    /// system answers with one.
    pub fn runtime_capabilities(&self, kind: EmitterEntityKind) -> Vec<RuntimeCapability> {
        let mut capabilities = Vec::new();
        for mode in self.publishing_modes {
            capabilities.push(RuntimeCapability::Publishing(mode.kind));
        }
        // Every publishing mode's retry policy takes GIVE UP AFTER, and the host applies it.
        if !self.publishing_modes.is_empty() {
            capabilities.push(RuntimeCapability::GiveUp);
        }
        // Where a transfer can break partway, the host applies each ON LOST IN FLIGHT action.
        if self.lost_in_flight.offered() {
            for action in crate::LostInFlightAction::ALL {
                capabilities.push(RuntimeCapability::LostInFlight(action));
            }
        }
        capabilities.extend(RuntimeCapability::of_options(self.options));
        if self.batch.is_available() {
            capabilities.push(RuntimeCapability::Batch);
        }
        for clause in self.envelope {
            capabilities.push(RuntimeCapability::Envelope(*clause));
        }
        for property in crate::defined_names(kind.connector()).properties_for(kind) {
            capabilities.push(RuntimeCapability::Property {
                name: property.name,
            });
        }
        if self.external_code.is_some() {
            capabilities.push(RuntimeCapability::ExternalCode);
        }
        capabilities.extend(RuntimeCapability::of_bounds(self.bounds));
        capabilities.extend(
            self.events
                .as_slice()
                .iter()
                .copied()
                .map(RuntimeCapability::Event),
        );
        capabilities
    }
}

/// A publishing mode a statement names without the option choices its entity declares the mode
/// needs written beside it.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "checking a publishing mode against its entity's declaration is a pure refusal"
    )
)]
#[error(
    "{entity} emitters name MODE {mode} only with {required}; the statement writes {written}",
    mode = .mode.label(),
    required = ChoiceRequirement::conjunction(.requires),
    written = WrittenChoice::conjunction(.written)
)]
pub struct UnmetPublishingRequirement {
    /// The pair the statement writes to.
    pub entity: EmitterEntityKind,
    /// The publishing mode the statement names.
    pub mode: EmitterPublishingModeKind,
    /// Every choice requirement the entity declares for the mode, all of which a statement meets.
    pub requires: &'static [ChoiceRequirement],
    /// The choice the statement makes for each option a requirement names, in the order the
    /// requirements name them.
    pub written: Vec<WrittenChoice>,
}

/// The declaration one emitter entity's Model makes for every statement of that entity.
pub trait EmitterDeclaration {
    const CAPABILITIES: EmitterEntityCapabilities;

    /// Whether this entity's outside system answers its connector at all, and what an answer can
    /// judge. An entity whose transport carries no answer declares [`ExternalAnswers::None`] and,
    /// having nothing to classify, no external code; one whose every answer judges a whole
    /// operation declares [`ExternalAnswers::WholeOperation`] and no record rejection; one whose
    /// statement writes what every answer means declares [`ExternalAnswers::Statement`] and no
    /// outcome of its own.
    const EXTERNAL_ANSWERS: ExternalAnswers = ExternalAnswers::Classified;

    /// How this entity's row store holds each mapped value, for an entity that writes `VALUES` into
    /// a store's columns; a codec, native or protocol entity declares none.
    const STORE_ENCODINGS: Option<&'static crate::StoreEncodings> = None;

    /// The outcomes this entity declares for specific answers of an outside system that answers
    /// with no code an error route could read, such as a refused login or a notice naming the
    /// subject it refused. An entity whose outside system answers with a code declares its
    /// outcomes beside that code, in its [`external_code`](EmitterEntityCapabilities::external_code),
    /// and leaves this empty, so its outcomes are declared in one place.
    const EXTERNAL_OUTCOMES: &'static [ExternalOutcomeDeclaration] = &[];

    /// The requirement of this destination's publishing mode its statement leaves unmet, as its
    /// entity declares the mode.
    fn unmet_publishing(&self) -> Option<UnmetPublishingRequirement>
    where
        Self: EmitterEntityBody + EmitterEntityModel + Sized,
    {
        let mode = self.publishing().kind()?;
        Self::CAPABILITIES.unmet_publishing(Self::KIND, mode, &|option| self.chosen(option))
    }
}

/// What the body of one emitter statement states: what it publishes to and through, and the values it
/// writes directly.
pub trait EmitterEntityBody: EmitterPublication {
    /// The client the body publishes through, or the schema its session consumers receive.
    fn reference(&self) -> EmitterReference<'_>;

    /// The client the body publishes through, to rebind it. A body that names a schema has none.
    fn client_mut(&mut self) -> Option<&mut ClientName>;

    /// The catalog client the body commits through, for a body that names one beside the client
    /// it publishes through.
    fn catalog_client(&self) -> Option<EmitterClientReference<'_>> {
        None
    }

    /// The expressions the body sends across its external boundary directly, without a codec.
    fn value_mappings(&self) -> EmitterValueMappings<'_> {
        EmitterValueMappings::none()
    }

    /// The exact types direct mappings may compute. Codec and native bodies have none.
    fn mapped_value_types(&self) -> Option<crate::MappedValueTypes> {
        None
    }

    /// The commit cadence and maximum commit size as written, for a body that stages what it
    /// publishes and commits it separately.
    fn commit_policy(&self) -> Option<(&str, crate::PayloadSizeLimit)> {
        None
    }

    /// The key the body's destination routes each record by, for a destination that computes one
    /// for every record: a `RABBITMQ EXCHANGE` emitter's `ROUTING KEY`.
    fn routing_key(&self) -> Option<&Expression> {
        None
    }

    /// The name of the choice this body makes for the declared option its entity opens with
    /// `option`. A body answers for the options a declared requirement names; its entity's
    /// declaration states which those are.
    fn chosen(&self, _option: &str) -> Option<&'static str> {
        None
    }

    /// Whether `key` can name what this body writes a value to, for a destination whose columns or
    /// fields follow a rule of their own. A body without such a rule takes every key.
    ///
    /// # Errors
    ///
    /// Fails with what the destination's rule refuses about the key.
    fn check_value_key(&self, _key: &str) -> Result<(), ExternalNameError> {
        Ok(())
    }
}

emitter_destinations! {
    /// The destination an emitter publishes to, nested by the connector that serves it and the
    /// entity it writes.
    pub enum EmitterEntity as EmitterEntityBody;
    kind EmitterEntityKind;
    pub enum EmitterModeChange;
    /// One change an `ALTER … EMITTER` writes to the body of an emitter's entity, nested by the
    /// connector that serves the entity and the entity itself.
    pub enum EmitterChange;
    models {
        Client(ClientEmitter, ClientEmitterMode, ClientEmitterChange),
        Http(HttpEmitter, HttpRequestEmitterMode, HttpEmitterChange),
        Kafka(KafkaEmitter, KafkaTopicEmitterMode, KafkaEmitterChange),
        Pulsar(PulsarEmitter, PulsarTopicEmitterMode, PulsarEmitterChange),
        RabbitMq(RabbitMqEmitter, RabbitMqEmitterMode, RabbitMqEmitterChange),
        Redis(RedisEmitter, RedisPubSubEmitterMode, RedisEmitterChange),
        Mqtt(MqttEmitter, MqttTopicEmitterMode, MqttEmitterChange),
        Nats(NatsEmitter, NatsEmitterMode, NatsEmitterChange),
        ZeroMq(ZeroMqEmitter, ZeroMqPushEmitterMode, ZeroMqEmitterChange),
        Sqs(SqsEmitter, SqsQueueEmitterMode, SqsEmitterChange),
        Sentry(SentryEmitter, SentryEventEmitterMode, SentryEmitterChange),
        Syslog(SyslogEmitter, SyslogCollectorEmitterMode, SyslogEmitterChange),
        Prometheus(PrometheusEmitter, PrometheusEmitterMode, PrometheusEmitterChange),
        Otel(OtelEmitter, OtelEmitterMode, OtelEmitterChange),
        ClickHouse(ClickHouseEmitter, ClickHouseTableEmitterMode, ClickHouseEmitterChange),
        Postgres(PostgresEmitter, PostgresTableEmitterMode, PostgresEmitterChange),
        MySql(MySqlEmitter, MySqlTableEmitterMode, MySqlEmitterChange),
        MongoDb(MongoDbEmitter, MongoDbCollectionEmitterMode, MongoDbEmitterChange),
        Snowflake(SnowflakeEmitter, SnowflakeTableEmitterMode, SnowflakeEmitterChange),
        Iceberg(IcebergEmitter, IcebergTableEmitterMode, IcebergEmitterChange),
        BigQuery(BigQueryEmitter, BigQueryTableEmitterMode, BigQueryEmitterChange),
        Elasticsearch(ElasticsearchEmitter, ElasticsearchIndexEmitterMode, ElasticsearchEmitterChange),
    }
}

impl EmitterEntity {
    /// The connector that serves this emitter.
    pub fn connector(&self) -> ConnectorKind {
        self.kind().connector()
    }

    /// The entity-owned publication policy, borrowed for inspection.
    pub fn publishing(&self) -> EmitterPublishing<'_> {
        self.body().publishing()
    }

    /// The requirement of this destination's publishing mode its statement leaves unmet: its
    /// entity declares option choices the mode needs written beside it, and the statement does
    /// not make every one.
    pub fn unmet_publishing(&self) -> Option<UnmetPublishingRequirement> {
        let kind = self.kind();
        let mode = self.publishing().kind()?;
        EmitterEntityCapabilities::of(kind)
            .unmet_publishing(kind, mode, &|option| self.chosen(option))
    }

    /// The choice this destination's statement makes for the declared option opened by `option`.
    pub fn chosen(&self, option: &str) -> Option<&'static str> {
        self.body().chosen(option)
    }

    /// Whether `key` can name what this destination writes a mapped value to.
    ///
    /// # Errors
    ///
    /// Fails with what the destination's rule refuses about the key.
    pub fn check_value_key(&self, key: &str) -> Result<(), ExternalNameError> {
        self.body().check_value_key(key)
    }

    pub fn mode_change(&self) -> EmitterModeChange {
        self.body().mode_change()
    }

    pub(crate) fn replace_mode(
        &mut self,
        mode: &EmitterModeChange,
    ) -> error_stack::Result<(), AlterEmitterError> {
        self.body_mut().replace_mode(mode)
    }

    /// Writes `action` as the `ON LOST IN FLIGHT` of this emitter's current publishing mode.
    pub(crate) fn set_lost_in_flight(&mut self, action: crate::LostInFlightAction) {
        self.body_mut().set_lost_in_flight(action);
    }

    /// Writes `change` into this emitter's body, which must be of the entity the change is of.
    pub(crate) fn apply_change(
        &mut self,
        change: &EmitterChange,
    ) -> error_stack::Result<(), AlterEmitterError> {
        self.body_mut().apply_change(change)
    }

    pub fn capabilities(&self) -> EmitterEntityCapabilities {
        EmitterEntityCapabilities::of(self.kind())
    }

    /// The Plexus connector and entity phrase, as inspection and diagnostics name it.
    pub fn transport_label(&self) -> &'static str {
        self.kind().phrase()
    }

    /// What this emitter's body names to publish to.
    pub fn reference(&self) -> EmitterReference<'_> {
        self.body().reference()
    }

    /// The client this emitter publishes through. An emitter that serves session consumers or a
    /// server endpoint has none.
    pub fn client(&self) -> Option<&ClientName> {
        match self.reference() {
            EmitterReference::Client(reference) => Some(reference.client),
            EmitterReference::StorageClient(client) => Some(client),
            EmitterReference::Endpoint(_) | EmitterReference::Schema(_) => None,
        }
    }

    /// The server endpoint this emitter publishes onto, where its reference is an endpoint.
    pub fn endpoint(&self) -> Option<&EndpointName> {
        match self.reference() {
            EmitterReference::Endpoint(endpoint) => Some(endpoint),
            EmitterReference::Client(_)
            | EmitterReference::StorageClient(_)
            | EmitterReference::Schema(_) => None,
        }
    }

    pub(crate) fn client_mut(&mut self) -> Option<&mut ClientName> {
        self.body_mut().client_mut()
    }

    /// The catalog client this emitter commits through, for an emitter that names one beside the client
    /// it publishes through.
    pub fn catalog_client(&self) -> Option<EmitterClientReference<'_>> {
        self.body().catalog_client()
    }

    /// The expressions a direct `VALUES` emitter sends across its external boundary, in written order.
    pub fn value_mappings(&self) -> EmitterValueMappings<'_> {
        self.body().value_mappings()
    }

    /// The exact mapped types declared by this configured entity.
    pub fn mapped_value_types(&self) -> Option<crate::MappedValueTypes> {
        self.body().mapped_value_types()
    }

    /// The expression that computes the key this emitter's destination routes each record by, for
    /// a destination that computes one.
    pub fn routing_key(&self) -> Option<&Expression> {
        self.body().routing_key()
    }

    pub fn direct_value_mappings(&self) -> impl Iterator<Item = &EmitterValueMapping> {
        self.body().value_mappings().iter()
    }

    pub fn requires_codec(&self) -> bool {
        self.capabilities().body.requires_codec()
    }

    /// Whether an emitter publishing to this emitter may write the batching clause, must write it,
    /// and how large a batch may grow.
    pub fn batch_legality(&self) -> EmitterBatchLegality {
        self.capabilities().batch
    }

    /// True when a batch can only be published through the codec's `ON EMITTING BATCH` value.
    pub fn requires_batch_transformation(&self) -> bool {
        self.capabilities().requires_batch_transformation
    }

    pub fn commit_policy(&self) -> Option<(&str, crate::PayloadSizeLimit)> {
        self.body().commit_policy()
    }

    /// Whether `other` is this emitter published through a possibly different client: the same
    /// connector and entity, with every field but the client equal.
    pub fn same_definition(&self, other: &Self) -> bool {
        if self.kind() != other.kind() {
            return false;
        }
        let mut rebound = other.clone();
        match (self.client(), rebound.client_mut()) {
            (Some(client), Some(rebound_client)) => *rebound_client = client.clone(),
            (None, None) => {}
            (Some(_), None) | (None, Some(_)) => return false,
        }
        rebound
            .replace_mode(&self.mode_change())
            .verified("the exact entity kinds were compared above");
        *self == rebound
    }
}

/// The exact entity a concrete emitter destination represents.
pub trait EmitterEntityModel {
    const KIND: EmitterEntityKind;
    type PublishingMode;

    /// One change an `ALTER` writes to what a body of this entity states, without restating the
    /// rest of the body.
    type Change: EmitterEntityChange<Entity = Self>
        + Clone
        + std::fmt::Debug
        + PartialEq
        + Eq
        + serde::Serialize
        + serde::de::DeserializeOwned;
}

/// One change an `ALTER` writes to what the body of an emitter's entity states: a locator, an
/// option or the publishing mode, each as the entity's own grammar writes it.
pub trait EmitterEntityChange {
    /// The entity Model whose body the change writes to.
    type Entity;

    /// Writes the change into `entity`, or leaves `entity` as it was and says why the change does
    /// not apply to it.
    fn apply_to(&self, entity: &mut Self::Entity) -> error_stack::Result<(), AlterEmitterError>;

    /// The change as the `ALTER` operation that writes it, such as `SET TOPIC 'orders'`.
    fn to_canonical_plexus(&self) -> error_stack::Result<String, crate::CanonicalPlexusError>;
}

/// A borrowed publication policy and a typed update of that entity's policy.
pub trait EmitterPublication {
    fn publishing(&self) -> EmitterPublishing<'_>;
    fn mode_change(&self) -> EmitterModeChange;
    fn replace_mode(
        &mut self,
        mode: &EmitterModeChange,
    ) -> error_stack::Result<(), AlterEmitterError>;

    /// Writes `change` into this body, or refuses a change of another entity.
    fn apply_change(
        &mut self,
        change: &EmitterChange,
    ) -> error_stack::Result<(), AlterEmitterError>;

    /// Writes `action` as the `ON LOST IN FLIGHT` of this body's current publishing mode, which
    /// keeps the rest of the mode. Whether the mode and the client take the clause is checked on
    /// the complete result.
    fn set_lost_in_flight(&mut self, action: crate::LostInFlightAction);
}
