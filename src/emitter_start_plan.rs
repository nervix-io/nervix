//! Decides the complete specification for starting one emitter's emitter.
//!
//! Layer: decisions.
//!
//! - **Owns.** Resolving an emitter and the client Models its emitter names into one typed start
//!   plan: each connector's clients, emitter parameters and publishing mode, lowered row mappings,
//!   and the emitter's retry policy. It also binds every planned client to the configuration the
//!   host resolved for it.
//! - **Depends on.** The emitter and client Models, runtime vocabulary values, and the contract
//!   crate's resolved client configuration and parsed retry policy.
//! - **Must not know.** Concrete connectors, Tokio, locks, shared maps, connector I/O, how a
//!   resource mount is resolved, or task spawning.
//!
//! A plan is decided in two steps. [`EmitterStartPlan::decide`] reads the Models once and yields a
//! plan whose clients carry what their Models declare: the resource version each one mounts and the
//! entries rendered against that mount. The host resolves those mounts, and
//! [`EmitterStartPlan::resolve_clients`] binds the resolved paths into the plan that the emitter
//! task and its emitter constructors receive. Neither of them sees a Model.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

mod entities;
use std::time::Duration;

pub(super) use entities::*;
use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector::{ClientConfigReader, ParsedRetryPolicy, ResolvedClientConfig};
use nervix_models::{
    AckWindow, Assignment, AssignmentTarget, BigQueryEmitter, BigQueryTableEmitter,
    ClickHouseEmitter, ClickHouseTableEmitter, ClientConfig, ClientConfigBlock, ClientConfigEntry,
    ClientConsumerEmitter, ClientEmitter, ClientName, ClientPoolBounds, ClientResourceMount,
    ConnectorKind, CreateEmitter, ElasticsearchEmitter, EmitterBatchLegality, EmitterBatchPolicy,
    EmitterDeclaration, EmitterEntity, EmitterEntityKind, EmitterEntityModel, EmitterRetryPolicy,
    EmitterValueMapping, Expression, FieldName, HttpBodyMode, HttpEmitter, HttpMethod, HttpOrigin,
    HttpRequestEmitter, HttpRequestHeader, HttpTarget, IcebergCatalog, IcebergEmitter,
    IcebergStorageBackend, IcebergTableEmitter, KafkaEmitter, KafkaTopicEmitter, Literal,
    LostInFlightAction, Model, MongoDbCollectionEmitter, MongoDbEmitter, MqttEmitter, MqttQos,
    MqttTopicEmitter, MqttTopicPublishingMode, MySqlEmitter, MySqlTableEmitter, NatsEmitter,
    NatsStreamEmitter, NatsSubjectEmitter, OtelEmitter, OtelMappings, OtelMetricsEmitter,
    PostgresEmitter, PostgresTableEmitter, PulsarEmitter, PulsarTopicEmitter, RabbitMqEmitter,
    RabbitMqExchangeEmitter, RabbitMqQueueEmitter, RedisEmitter, RedisPubSubEmitter, RetryPolicy,
    RouteConstruction, SchemaName, SentryEmitter, SnowflakeEmitter, SnowflakeTableEmitter,
    SqsEmitter, SqsQueueEmitter, SyslogCollectorEmitter, SyslogEmitter, UnmetPublishingRequirement,
    ZeroMqEmitter, ZeroMqPushEmitter, parse_duration_text,
};
use nervix_vm::{
    SemanticScopePolicy, lower_route_construction,
    program::{Program, SpannedNode},
};
use thiserror::Error;

/// A duration an emitter's publishing mode declares, named the way its diagnostics read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display)]
pub(super) enum EmitterDurationSetting {
    #[strum(serialize = "retry backoff")]
    RetryBackoff,
    #[strum(serialize = "retry max backoff")]
    RetryMaxBackoff,
    #[strum(serialize = "give up after")]
    GiveUpAfter,
    #[strum(serialize = "ack timeout")]
    AckTimeout,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display)]
pub(super) enum IcebergCommitSetting {
    #[strum(serialize = "commit_each")]
    CommitEach,
}

impl EmitterDurationSetting {
    /// The duration `value` declares for this setting.
    fn parse(self, value: &str) -> Result<Duration, Report<EmitterStartPlanError>> {
        parse_duration_text(value).change_context_lazy(|| EmitterStartPlanError::InvalidDuration {
            setting: self,
            value: value.to_string(),
        })
    }
}

/// Why an emitter's emitter cannot be planned from its Model and the client Models it names.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub(super) enum EmitterStartPlanError {
    #[error("{connector} emitter client '{client}' does not exist")]
    MissingClient {
        connector: &'static str,
        client: ClientName,
    },
    #[error("{connector} emitter requires a {expected} client, found {found} '{client}'")]
    ClientKindMismatch {
        connector: &'static str,
        expected: nervix_models::EmitterReferenceKind,
        found: &'static str,
        client: ClientName,
    },
    #[error("emitter client reference '{expected}' resolved to client '{found}'")]
    ClientIdentityMismatch {
        expected: ClientName,
        found: ClientName,
    },
    #[error(
        "{connector} catalog client '{client}' does not exist",
        connector = ConnectorKind::Iceberg
    )]
    MissingCatalogClient { client: ClientName },
    #[error(
        "{connector} catalog client '{client}' must be an {required} client, found {found}",
        connector = ConnectorKind::Iceberg,
        required = ConnectorKind::IcebergRest
    )]
    CatalogClientKindMismatch {
        client: ClientName,
        found: &'static str,
    },
    #[error("invalid {setting} '{value}'")]
    InvalidDuration {
        setting: EmitterDurationSetting,
        value: String,
    },
    #[error("retry backoff must be greater than zero")]
    ZeroRetryBackoff,
    #[error("retry max backoff must be greater than or equal to retry backoff")]
    RetryMaxBackoffBelowBackoff,
    #[error("ack timeout must be greater than zero")]
    ZeroAckTimeout,
    #[error("{0}")]
    UnmetPublishing(UnmetPublishingRequirement),
    #[error("{} emitter client '{client}' declares no http or https origin endpoint", <HttpRequestEmitter as nervix_models::EmitterEntityModel>::KIND)]
    InvalidHttpEndpoint { client: ClientName },
    #[error("{} emitter declares a METHOD or PATH no request through client '{client}' can carry", <HttpRequestEmitter as nervix_models::EmitterEntityModel>::KIND)]
    InvalidHttpRequestHead { client: ClientName },
    #[error("{connector} emitter '{emitter}' requires at least one VALUES mapping")]
    EmptyValues {
        connector: &'static str,
        emitter: nervix_models::EmitterName,
    },
    #[error("{connector} emitter '{emitter}' has invalid VALUES mappings")]
    InvalidValues {
        connector: &'static str,
        emitter: nervix_models::EmitterName,
    },
    #[error("{kind} emitter '{emitter}' has a nonliteral RESOURCE attribute '{attribute}'")]
    InvalidOtelResource {
        kind: nervix_models::EmitterEntityKind,
        emitter: nervix_models::EmitterName,
        attribute: String,
    },
    #[error("{} emitter '{emitter}' has invalid {setting} '{value}'", <IcebergTableEmitter as nervix_models::EmitterEntityModel>::KIND)]
    InvalidIcebergCommit {
        emitter: nervix_models::EmitterName,
        setting: IcebergCommitSetting,
        value: String,
    },
}

/// Names derived once from the connector declaration for diagnostics, metrics and value mappings.
pub(crate) struct EmitterPlanLabel {
    connector: &'static str,
    namespace: String,
}

impl EmitterPlanLabel {
    pub(crate) fn new(connector: ConnectorKind) -> Self {
        let connector = connector.keyword();
        Self {
            connector,
            namespace: connector.to_ascii_lowercase(),
        }
    }
}

/// A row emitter's ordered external columns and its already lowered expression program.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct MappedValuesPlan {
    /// How the declaration names the connector in the mapping's diagnostics.
    pub(super) label: &'static str,
    pub(super) columns: Vec<String>,
    pub(super) program: SpannedNode<Program>,
    /// How the row store holds each mapped value, for a store that declares it; a protocol
    /// emitter's named fields declare exact types instead.
    pub(super) encodings: Option<&'static nervix_models::StoreEncodings>,
}

impl MappedValuesPlan {
    pub(crate) fn decide(
        emitter: &nervix_models::EmitterName,
        label: &EmitterPlanLabel,
        mappings: &[EmitterValueMapping],
        encodings: Option<&'static nervix_models::StoreEncodings>,
    ) -> Result<Self, Report<EmitterStartPlanError>> {
        if mappings.is_empty() {
            return Err(Report::new(EmitterStartPlanError::EmptyValues {
                connector: label.connector,
                emitter: emitter.clone(),
            }));
        }
        let assignments = mappings
            .iter()
            .enumerate()
            .map(|(index, mapping)| {
                let field = FieldName::parse(&format!("c{index}"))
                    .assured("c followed by decimal digits is a valid field name");
                Assignment {
                    target: AssignmentTarget::bare(field),
                    value: mapping.expression.clone(),
                }
            })
            .collect();
        let program = lower_route_construction(
            &RouteConstruction {
                assignments,
                ..RouteConstruction::default()
            },
            SemanticScopePolicy::read_write("input", &label.namespace),
        )
        .change_context(EmitterStartPlanError::InvalidValues {
            connector: label.connector,
            emitter: emitter.clone(),
        })?;
        Ok(Self {
            label: label.connector,
            columns: mappings
                .iter()
                .map(|mapping| mapping.column.clone())
                .collect(),
            program,
            encodings,
        })
    }

    /// The declared connector namespace that owns every assignment target in this program.
    pub(crate) fn namespace(&self) -> &str {
        let (target, _) = self.program.inner.set.first().assured(
            "planning refuses empty mappings and lowers each mapped column to one assignment",
        );
        &target.relay
    }
}

fn otel_resource_attributes(
    emitter: &CreateEmitter,
    resource: &[EmitterValueMapping],
) -> Result<Vec<OtelResourcePlan>, Report<EmitterStartPlanError>> {
    resource
        .iter()
        .map(|mapping| {
            let value = otel_literal(&mapping.expression).ok_or_else(|| {
                Report::new(EmitterStartPlanError::InvalidOtelResource {
                    kind: emitter.connector.kind(),
                    emitter: emitter.name.clone(),
                    attribute: mapping.column.clone(),
                })
            })?;
            Ok(OtelResourcePlan {
                key: mapping.column.clone(),
                value,
            })
        })
        .collect()
}

fn otel_literal(expression: &Expression) -> Option<OtelResourceValue> {
    match expression {
        Expression::Literal(Literal::I64(value)) => Some(OtelResourceValue::I64(*value)),
        Expression::Literal(Literal::F64(value)) => Some(OtelResourceValue::F64(value.value())),
        Expression::Literal(Literal::Bool(value)) => Some(OtelResourceValue::Bool(*value)),
        Expression::Literal(Literal::String(value)) => {
            Some(OtelResourceValue::String(value.clone()))
        }
        Expression::Literal(Literal::Null) => Some(OtelResourceValue::Null),
        Expression::Array(items) => Some(OtelResourceValue::Array(
            items.iter().map(otel_literal).collect::<Option<Vec<_>>>()?,
        )),
        _ => None,
    }
}

fn iceberg_commit_policy(
    emitter: &CreateEmitter,
    commit_each: &str,
    max_commit_size: &nervix_models::PayloadSizeLimit,
) -> Result<IcebergCommitPlan, Report<EmitterStartPlanError>> {
    let interval = parse_duration_text(commit_each).change_context_lazy(|| {
        EmitterStartPlanError::InvalidIcebergCommit {
            emitter: emitter.name.clone(),
            setting: IcebergCommitSetting::CommitEach,
            value: commit_each.to_string(),
        }
    })?;
    Ok(IcebergCommitPlan {
        interval,
        max_size: max_commit_size.bytes(),
    })
}

impl EmitterStartPlanError {
    /// The report for an emitter whose client name resolved to a Model of another kind.
    fn client_kind_mismatch(connector: &EmitterEntity, client: &Model) -> Report<Self> {
        Report::new(Self::ClientKindMismatch {
            connector: connector.transport_label(),
            expected: connector.capabilities().reference,
            found: Self::found_label(client),
            client: connector
                .client()
                .verified("only external emitters resolve client Models")
                .clone(),
        })
    }

    /// How a Model that a client name resolved to reads in a kind mismatch: the connector it
    /// configures, or its model kind when the name resolved to something other than a client.
    fn found_label(model: &Model) -> &'static str {
        match model.connector_kind() {
            Some(connector) => connector.keyword(),
            None => model.kind().into(),
        }
    }
}

/// A client's configuration as its Model declares it: the resource version it mounts, and the
/// entries the host renders against that mount when it resolves the client.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct DeclaredClientConfig {
    pub(super) mount: Option<ClientResourceMount>,
    pub(super) entries: Vec<ClientConfigEntry>,
}

/// One client an emitter connects through.
///
/// `Config` is what the plan knows of the client's configuration: what its Model declares until
/// the host resolves the client, and afterwards the rendered entries together with the mounted
/// paths they read from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct EmitterClientSpec<Config = ResolvedClientConfig> {
    pub(super) name: ClientName,
    pub(super) config: Config,
}

impl EmitterClientSpec<DeclaredClientConfig> {
    /// The client an emitter references by `expected`, as the Model registered under that name
    /// declares it.
    fn declared(
        expected: &ClientName,
        name: &ClientName,
        mount: Option<&ClientResourceMount>,
        entries: &ClientConfig,
    ) -> Result<Self, Report<EmitterStartPlanError>> {
        if expected != name {
            return Err(Report::new(EmitterStartPlanError::ClientIdentityMismatch {
                expected: expected.clone(),
                found: name.clone(),
            }));
        }
        Ok(Self {
            name: name.clone(),
            config: DeclaredClientConfig {
                mount: mount.cloned(),
                entries: entries.entries_for(ClientConfigBlock::Emitter).into_owned(),
            },
        })
    }

    /// This client bound to the configuration `resolve` returns for its declaration.
    fn resolve<Failure>(
        self,
        resolve: &mut impl FnMut(&Self) -> Result<ResolvedClientConfig, Failure>,
    ) -> Result<EmitterClientSpec, Failure> {
        let config = resolve(&self)?;
        Ok(EmitterClientSpec {
            name: self.name,
            config,
        })
    }
}

/// An Iceberg emitter: the object store it stages data files in, the REST catalog it commits
/// through, and the table, mappings, location and commit cadence it writes with.
///
#[derive(Debug, Clone, PartialEq)]
pub(super) struct IcebergTableEmitterPlan<Config = ResolvedClientConfig> {
    pub(super) backend: IcebergStorageBackend,
    pub(super) storage: EmitterClientSpec<Config>,
    pub(super) catalog: EmitterClientSpec<Config>,
    pub(super) table: nervix_models::IcebergTableName,
    pub(super) namespace: nervix_models::IcebergNamespace,
    pub(super) mapping: MappedValuesPlan,
    pub(super) location: String,
    pub(super) commit: IcebergCommitPlan,
    pub(super) batch: Option<EmitterBatchPolicy>,
}

impl IcebergTableEmitterPlan<DeclaredClientConfig> {
    fn resolve_clients<Failure>(
        self,
        resolve: &mut impl FnMut(
            &EmitterClientSpec<DeclaredClientConfig>,
        ) -> Result<ResolvedClientConfig, Failure>,
    ) -> Result<IcebergTableEmitterPlan, Failure> {
        let storage = self.storage.resolve(resolve)?;
        let catalog = self.catalog.resolve(resolve)?;
        Ok(IcebergTableEmitterPlan {
            backend: self.backend,
            storage,
            catalog,
            table: self.table,
            namespace: self.namespace,
            mapping: self.mapping,
            location: self.location,
            commit: self.commit,
            batch: self.batch,
        })
    }
}

/// The emitter one emitter publishes to, with each connector's typed configuration.
/// The consumer entity planned for Client execution.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum ClientEmitterPlan {
    Consumer(ClientConsumerEmitterPlan),
}

/// The request entity planned for Http execution.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum HttpEmitterPlan<Config = ResolvedClientConfig> {
    Request(HttpRequestEmitterPlan<Config>),
}

/// The topic entity planned for Kafka execution.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum KafkaEmitterPlan<Config = ResolvedClientConfig> {
    Topic(KafkaTopicEmitterPlan<Config>),
}

/// The topic entity planned for Pulsar execution.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum PulsarEmitterPlan<Config = ResolvedClientConfig> {
    Topic(PulsarTopicEmitterPlan<Config>),
}

/// The queue and exchange entities planned for RabbitMq execution.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum RabbitMqEmitterPlan<Config = ResolvedClientConfig> {
    Queue(RabbitMqQueueEmitterPlan<Config>),
    Exchange(RabbitMqExchangeEmitterPlan<Config>),
}

/// The pubsub entity planned for Redis execution.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum RedisEmitterPlan<Config = ResolvedClientConfig> {
    PubSub(RedisPubSubEmitterPlan<Config>),
}

/// The topic entity planned for Mqtt execution.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum MqttEmitterPlan<Config = ResolvedClientConfig> {
    Topic(MqttTopicEmitterPlan<Config>),
}

/// The NATS entity planned for execution.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum NatsEmitterPlan<Config = ResolvedClientConfig> {
    Subject(NatsSubjectEmitterPlan<Config>),
    Stream(NatsStreamEmitterPlan<Config>),
}

/// The push entity planned for ZeroMq execution.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum ZeroMqEmitterPlan<Config = ResolvedClientConfig> {
    Push(ZeroMqPushEmitterPlan<Config>),
}

/// The collector entity planned for Syslog execution.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum SyslogEmitterPlan<Config = ResolvedClientConfig> {
    Collector(SyslogCollectorEmitterPlan<Config>),
}

/// The queue entity planned for Sqs execution.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum SqsEmitterPlan<Config = ResolvedClientConfig> {
    Queue(SqsQueueEmitterPlan<Config>),
}

/// The event entity planned for Sentry execution.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum SentryEmitterPlan<Config = ResolvedClientConfig> {
    Event(SentryEventEmitterPlan<Config>),
}

/// The table entity planned for ClickHouse execution.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum ClickHouseEmitterPlan<Config = ResolvedClientConfig> {
    Table(ClickHouseTableEmitterPlan<Config>),
}

/// The table entity planned for BigQuery execution.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum BigQueryEmitterPlan<Config = ResolvedClientConfig> {
    Table(BigQueryTableEmitterPlan<Config>),
}

/// The Elasticsearch entity selected by the start plan.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum ElasticsearchEmitterPlan<Config = ResolvedClientConfig> {
    Index(ElasticsearchIndexEmitterPlan<Config>),
    DataStream(ElasticsearchDataStreamEmitterPlan<Config>),
}

/// The table entity planned for Postgres execution.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum PostgresEmitterPlan<Config = ResolvedClientConfig> {
    Table(PostgresTableEmitterPlan<Config>),
}

/// The table entity planned for MySql execution.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum MySqlEmitterPlan<Config = ResolvedClientConfig> {
    Table(MySqlTableEmitterPlan<Config>),
}

/// The collection entity planned for MongoDb execution.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum MongoDbEmitterPlan<Config = ResolvedClientConfig> {
    Collection(MongoDbCollectionEmitterPlan<Config>),
}

/// The table entity planned for Snowflake execution.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum SnowflakeEmitterPlan<Config = ResolvedClientConfig> {
    Table(SnowflakeTableEmitterPlan<Config>),
}

/// The table entity planned for Iceberg execution.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum IcebergEmitterPlan<Config = ResolvedClientConfig> {
    Table(Box<IcebergTableEmitterPlan<Config>>),
}

#[derive(Debug, Clone, PartialEq)]
pub(super) enum EmitterConnectorPlan<Config = ResolvedClientConfig> {
    Client(ClientEmitterPlan),
    Http(HttpEmitterPlan<Config>),
    Kafka(KafkaEmitterPlan<Config>),
    Pulsar(PulsarEmitterPlan<Config>),
    RabbitMq(RabbitMqEmitterPlan<Config>),
    Redis(RedisEmitterPlan<Config>),
    Mqtt(MqttEmitterPlan<Config>),
    Nats(NatsEmitterPlan<Config>),
    ZeroMq(ZeroMqEmitterPlan<Config>),
    Syslog(SyslogEmitterPlan<Config>),
    Sqs(SqsEmitterPlan<Config>),
    Sentry(SentryEmitterPlan<Config>),
    Otel(OtelEmitterPlan<Config>),
    ClickHouse(ClickHouseEmitterPlan<Config>),
    BigQuery(BigQueryEmitterPlan<Config>),
    Elasticsearch(ElasticsearchEmitterPlan<Config>),
    Postgres(PostgresEmitterPlan<Config>),
    MySql(MySqlEmitterPlan<Config>),
    MongoDb(MongoDbEmitterPlan<Config>),
    Snowflake(SnowflakeEmitterPlan<Config>),
    /// Boxed because the Iceberg emitter carries two clients beside its table, mappings, location and
    /// commit cadence, which would otherwise set the size of every emitter variant.
    Iceberg(IcebergEmitterPlan<Config>),
    Prometheus(PrometheusEmitterPlan),
}

/// The vocabulary declaration and the configured batch value a typed leaf carries.
struct PlannedEmitterDeclaration {
    kind: EmitterEntityKind,
    batch: Option<EmitterBatchPolicy>,
}

#[derive(Clone, Copy)]
enum PlannedBatchShape {
    Required,
    Optional,
    Unavailable,
}

trait PlannedBatch {
    const SHAPE: PlannedBatchShape;

    fn configured(self) -> Option<EmitterBatchPolicy>;
}

impl PlannedBatch for EmitterBatchPolicy {
    const SHAPE: PlannedBatchShape = PlannedBatchShape::Required;

    fn configured(self) -> Option<EmitterBatchPolicy> {
        Some(self)
    }
}

impl PlannedBatch for Option<EmitterBatchPolicy> {
    const SHAPE: PlannedBatchShape = PlannedBatchShape::Optional;

    fn configured(self) -> Option<EmitterBatchPolicy> {
        self
    }
}

impl PlannedBatch for () {
    const SHAPE: PlannedBatchShape = PlannedBatchShape::Unavailable;

    fn configured(self) -> Option<EmitterBatchPolicy> {
        None
    }
}

impl PlannedEmitterDeclaration {
    fn of<Entity: EmitterDeclaration + EmitterEntityModel, Batch: PlannedBatch>(
        batch: Batch,
    ) -> Self {
        const {
            assert!(
                matches!(
                    (Entity::CAPABILITIES.batch, Batch::SHAPE),
                    (
                        EmitterBatchLegality::Required { .. },
                        PlannedBatchShape::Required
                    ) | (
                        EmitterBatchLegality::Optional { .. },
                        PlannedBatchShape::Optional
                    ) | (
                        EmitterBatchLegality::Unavailable { .. },
                        PlannedBatchShape::Unavailable
                    )
                ),
                "the leaf plan carries the batch configuration its vocabulary declares"
            );
        }
        Self {
            kind: Entity::KIND,
            batch: batch.configured(),
        }
    }
}

impl<Config> EmitterConnectorPlan<Config> {
    /// The client that owns this connector's buffers, where the connector names one directly.
    pub(super) fn buffer_client(&self) -> Option<&EmitterClientSpec<Config>> {
        Some(match self {
            Self::Http(HttpEmitterPlan::Request(plan)) => &plan.client,
            Self::Kafka(KafkaEmitterPlan::Topic(plan)) => &plan.client,
            Self::Pulsar(PulsarEmitterPlan::Topic(plan)) => &plan.client,
            Self::RabbitMq(RabbitMqEmitterPlan::Queue(plan)) => &plan.client,
            Self::RabbitMq(RabbitMqEmitterPlan::Exchange(plan)) => &plan.client,
            Self::Redis(RedisEmitterPlan::PubSub(plan)) => &plan.client,
            Self::Mqtt(MqttEmitterPlan::Topic(plan)) => &plan.client,
            Self::Nats(NatsEmitterPlan::Subject(plan)) => &plan.client,
            Self::Nats(NatsEmitterPlan::Stream(plan)) => &plan.client,
            Self::ZeroMq(ZeroMqEmitterPlan::Push(plan)) => &plan.client,
            Self::Syslog(SyslogEmitterPlan::Collector(plan)) => &plan.client,
            Self::Sqs(SqsEmitterPlan::Queue(plan)) => &plan.client,
            Self::Sentry(SentryEmitterPlan::Event(plan)) => &plan.client,
            Self::Otel(OtelEmitterPlan::Logs(plan)) => &plan.export.client,
            Self::Otel(OtelEmitterPlan::Traces(plan)) => &plan.export.client,
            Self::Otel(OtelEmitterPlan::Metrics(plan)) => &plan.export.client,
            Self::ClickHouse(ClickHouseEmitterPlan::Table(plan)) => &plan.client,
            Self::BigQuery(BigQueryEmitterPlan::Table(plan)) => &plan.client,
            Self::Elasticsearch(ElasticsearchEmitterPlan::Index(plan)) => &plan.client,
            Self::Elasticsearch(ElasticsearchEmitterPlan::DataStream(plan)) => &plan.client,
            Self::Postgres(PostgresEmitterPlan::Table(plan)) => &plan.client,
            Self::MySql(MySqlEmitterPlan::Table(plan)) => &plan.client,
            Self::MongoDb(MongoDbEmitterPlan::Collection(plan)) => &plan.client,
            Self::Snowflake(SnowflakeEmitterPlan::Table(plan)) => &plan.client,
            Self::Iceberg(_) | Self::Client(_) | Self::Prometheus(_) => return None,
        })
    }

    /// The configured database pool used by this plan.
    pub(super) fn buffer_pool(&self) -> Option<ClientPoolBounds> {
        match self {
            Self::Redis(RedisEmitterPlan::PubSub(plan)) => Some(plan.pool),
            Self::Postgres(PostgresEmitterPlan::Table(plan)) => Some(plan.pool),
            Self::MySql(MySqlEmitterPlan::Table(plan)) => Some(plan.pool),
            Self::MongoDb(MongoDbEmitterPlan::Collection(plan)) => Some(plan.pool),
            _ => None,
        }
    }

    /// The configured window for a confirmed broker publication.
    pub(super) fn buffer_acknowledgements(&self) -> Option<u64> {
        let publication = match self {
            Self::Kafka(KafkaEmitterPlan::Topic(plan)) => plan.publication,
            Self::Pulsar(PulsarEmitterPlan::Topic(plan)) => plan.publication,
            Self::RabbitMq(RabbitMqEmitterPlan::Queue(plan)) => plan.publication,
            Self::RabbitMq(RabbitMqEmitterPlan::Exchange(plan)) => plan.publication,
            Self::Nats(NatsEmitterPlan::Stream(plan)) => BrokerPublication::Ack(plan.confirmation),
            Self::Mqtt(MqttEmitterPlan::Topic(plan)) => match plan.publication {
                MqttPublication::Qos0 => return Some(1),
                MqttPublication::Qos1(confirmation) | MqttPublication::Qos2(confirmation) => {
                    BrokerPublication::Ack(confirmation)
                }
            },
            _ => return None,
        };
        let BrokerPublication::Ack(confirmation) = publication else {
            return None;
        };
        Some(match confirmation.window {
            AckWindow::Sequential => 1,
            AckWindow::Parallel { max } => max.get(),
        })
    }

    pub(super) fn buffer_series(&self) -> Option<u64> {
        match self {
            Self::Prometheus(PrometheusEmitterPlan::Exposition(plan)) => {
                Some(plan.max_series.get())
            }
            _ => None,
        }
    }

    /// The largest response an HTTP emitter's body conditions admit.
    pub(super) fn buffer_response_size(&self) -> Option<u64> {
        let Self::Http(HttpEmitterPlan::Request(plan)) = self else {
            return None;
        };
        let maximum = plan.responses.body?.max_size?;
        Some(maximum.bytes().get())
    }

    /// The configured batch clause, absent when the selected plan publishes individual records.
    pub(super) fn batch(&self) -> Option<EmitterBatchPolicy> {
        self.declaration().batch
    }

    /// The vocabulary entity this decided plan composes.
    pub(super) fn kind(&self) -> EmitterEntityKind {
        self.declaration().kind
    }

    /// Reads the kind and configured batch from the same leaf and its vocabulary declaration.
    #[inline]
    fn declaration(&self) -> PlannedEmitterDeclaration {
        match self {
            Self::Client(ClientEmitterPlan::Consumer(plan)) => {
                PlannedEmitterDeclaration::of::<nervix_models::ClientConsumerEmitter, _>(plan.batch)
            }
            Self::Http(HttpEmitterPlan::Request(_)) => {
                PlannedEmitterDeclaration::of::<nervix_models::HttpRequestEmitter, _>(())
            }
            Self::Kafka(KafkaEmitterPlan::Topic(plan)) => {
                PlannedEmitterDeclaration::of::<nervix_models::KafkaTopicEmitter, _>(plan.batch)
            }
            Self::Pulsar(PulsarEmitterPlan::Topic(plan)) => {
                PlannedEmitterDeclaration::of::<nervix_models::PulsarTopicEmitter, _>(plan.batch)
            }
            Self::RabbitMq(RabbitMqEmitterPlan::Queue(plan)) => {
                PlannedEmitterDeclaration::of::<nervix_models::RabbitMqQueueEmitter, _>(plan.batch)
            }
            Self::RabbitMq(RabbitMqEmitterPlan::Exchange(plan)) => PlannedEmitterDeclaration::of::<
                nervix_models::RabbitMqExchangeEmitter,
                _,
            >(plan.batch),
            Self::Redis(RedisEmitterPlan::PubSub(plan)) => {
                PlannedEmitterDeclaration::of::<nervix_models::RedisPubSubEmitter, _>(plan.batch)
            }
            Self::Mqtt(MqttEmitterPlan::Topic(plan)) => {
                PlannedEmitterDeclaration::of::<nervix_models::MqttTopicEmitter, _>(plan.batch)
            }
            Self::Nats(NatsEmitterPlan::Subject(plan)) => {
                PlannedEmitterDeclaration::of::<nervix_models::NatsSubjectEmitter, _>(plan.batch)
            }
            Self::Nats(NatsEmitterPlan::Stream(plan)) => {
                PlannedEmitterDeclaration::of::<nervix_models::NatsStreamEmitter, _>(plan.batch)
            }
            Self::ZeroMq(ZeroMqEmitterPlan::Push(plan)) => {
                PlannedEmitterDeclaration::of::<nervix_models::ZeroMqPushEmitter, _>(plan.batch)
            }
            Self::Syslog(SyslogEmitterPlan::Collector(plan)) => PlannedEmitterDeclaration::of::<
                nervix_models::SyslogCollectorEmitter,
                _,
            >(plan.batch),
            Self::Sqs(SqsEmitterPlan::Queue(plan)) => {
                PlannedEmitterDeclaration::of::<nervix_models::SqsQueueEmitter, _>(plan.batch)
            }
            Self::Sentry(SentryEmitterPlan::Event(plan)) => {
                PlannedEmitterDeclaration::of::<nervix_models::SentryEventEmitter, _>(plan.batch)
            }
            Self::Otel(OtelEmitterPlan::Logs(plan)) => PlannedEmitterDeclaration::of::<
                nervix_models::OtelLogsEmitter,
                _,
            >(plan.export.batch),
            Self::Otel(OtelEmitterPlan::Traces(plan)) => PlannedEmitterDeclaration::of::<
                nervix_models::OtelTracesEmitter,
                _,
            >(plan.export.batch),
            Self::Otel(OtelEmitterPlan::Metrics(plan)) => PlannedEmitterDeclaration::of::<
                nervix_models::OtelMetricsEmitter,
                _,
            >(plan.export.batch),
            Self::ClickHouse(ClickHouseEmitterPlan::Table(plan)) => {
                PlannedEmitterDeclaration::of::<nervix_models::ClickHouseTableEmitter, _>(
                    plan.batch,
                )
            }
            Self::BigQuery(BigQueryEmitterPlan::Table(plan)) => {
                PlannedEmitterDeclaration::of::<nervix_models::BigQueryTableEmitter, _>(plan.batch)
            }
            Self::Elasticsearch(ElasticsearchEmitterPlan::Index(plan)) => {
                PlannedEmitterDeclaration::of::<nervix_models::ElasticsearchIndexEmitter, _>(
                    plan.batch,
                )
            }
            Self::Elasticsearch(ElasticsearchEmitterPlan::DataStream(plan)) => {
                PlannedEmitterDeclaration::of::<nervix_models::ElasticsearchDataStreamEmitter, _>(
                    plan.batch,
                )
            }
            Self::Postgres(PostgresEmitterPlan::Table(plan)) => {
                PlannedEmitterDeclaration::of::<nervix_models::PostgresTableEmitter, _>(plan.batch)
            }
            Self::MySql(MySqlEmitterPlan::Table(plan)) => {
                PlannedEmitterDeclaration::of::<nervix_models::MySqlTableEmitter, _>(plan.batch)
            }
            Self::MongoDb(MongoDbEmitterPlan::Collection(plan)) => PlannedEmitterDeclaration::of::<
                nervix_models::MongoDbCollectionEmitter,
                _,
            >(plan.batch),
            Self::Snowflake(SnowflakeEmitterPlan::Table(plan)) => {
                PlannedEmitterDeclaration::of::<nervix_models::SnowflakeTableEmitter, _>(plan.batch)
            }
            Self::Iceberg(IcebergEmitterPlan::Table(plan)) => {
                PlannedEmitterDeclaration::of::<nervix_models::IcebergTableEmitter, _>(plan.batch)
            }
            Self::Prometheus(PrometheusEmitterPlan::Exposition(_)) => {
                PlannedEmitterDeclaration::of::<nervix_models::PrometheusExpositionEmitter, _>(())
            }
        }
    }
}

impl<Config> EmitterConnectorPlan<Config> {
    /// Whether this emitter connects through `client` (including an Iceberg emitter's storage or
    /// REST catalog client).
    pub(crate) fn references_client(&self, client: &ClientName) -> bool {
        match self {
            Self::Client(_) | Self::Prometheus(_) => false,
            Self::Http(HttpEmitterPlan::Request(plan)) => &plan.client.name == client,
            Self::Kafka(KafkaEmitterPlan::Topic(plan)) => &plan.client.name == client,
            Self::Pulsar(PulsarEmitterPlan::Topic(plan)) => &plan.client.name == client,
            Self::RabbitMq(RabbitMqEmitterPlan::Queue(plan)) => &plan.client.name == client,
            Self::RabbitMq(RabbitMqEmitterPlan::Exchange(plan)) => &plan.client.name == client,
            Self::Redis(RedisEmitterPlan::PubSub(plan)) => &plan.client.name == client,
            Self::Mqtt(MqttEmitterPlan::Topic(plan)) => &plan.client.name == client,
            Self::Nats(NatsEmitterPlan::Subject(plan)) => &plan.client.name == client,
            Self::Nats(NatsEmitterPlan::Stream(plan)) => &plan.client.name == client,
            Self::ZeroMq(ZeroMqEmitterPlan::Push(plan)) => &plan.client.name == client,
            Self::Syslog(SyslogEmitterPlan::Collector(plan)) => &plan.client.name == client,
            Self::Sqs(SqsEmitterPlan::Queue(plan)) => &plan.client.name == client,
            Self::Sentry(SentryEmitterPlan::Event(plan)) => &plan.client.name == client,
            Self::Otel(OtelEmitterPlan::Logs(plan)) => &plan.export.client.name == client,
            Self::Otel(OtelEmitterPlan::Metrics(plan)) => &plan.export.client.name == client,
            Self::Otel(OtelEmitterPlan::Traces(plan)) => &plan.export.client.name == client,
            Self::ClickHouse(ClickHouseEmitterPlan::Table(plan)) => &plan.client.name == client,
            Self::BigQuery(BigQueryEmitterPlan::Table(plan)) => &plan.client.name == client,
            Self::Elasticsearch(ElasticsearchEmitterPlan::Index(plan)) => {
                &plan.client.name == client
            }
            Self::Elasticsearch(ElasticsearchEmitterPlan::DataStream(plan)) => {
                &plan.client.name == client
            }
            Self::Postgres(PostgresEmitterPlan::Table(plan)) => &plan.client.name == client,
            Self::MySql(MySqlEmitterPlan::Table(plan)) => &plan.client.name == client,
            Self::MongoDb(MongoDbEmitterPlan::Collection(plan)) => &plan.client.name == client,
            Self::Snowflake(SnowflakeEmitterPlan::Table(plan)) => &plan.client.name == client,
            Self::Iceberg(IcebergEmitterPlan::Table(plan)) => {
                &plan.storage.name == client || &plan.catalog.name == client
            }
        }
    }
}

impl EmitterConnectorPlan<DeclaredClientConfig> {
    fn resolve_clients<Failure>(
        self,
        resolve: &mut impl FnMut(
            &EmitterClientSpec<DeclaredClientConfig>,
        ) -> Result<ResolvedClientConfig, Failure>,
    ) -> Result<EmitterConnectorPlan, Failure> {
        let resolved = match self {
            Self::Client(ClientEmitterPlan::Consumer(plan)) => {
                EmitterConnectorPlan::Client(ClientEmitterPlan::Consumer(plan))
            }
            Self::Http(HttpEmitterPlan::Request(plan)) => {
                EmitterConnectorPlan::Http(HttpEmitterPlan::Request(plan.resolve_clients(resolve)?))
            }
            Self::Kafka(KafkaEmitterPlan::Topic(plan)) => {
                EmitterConnectorPlan::Kafka(KafkaEmitterPlan::Topic(plan.resolve_clients(resolve)?))
            }
            Self::Pulsar(PulsarEmitterPlan::Topic(plan)) => EmitterConnectorPlan::Pulsar(
                PulsarEmitterPlan::Topic(plan.resolve_clients(resolve)?),
            ),
            Self::RabbitMq(RabbitMqEmitterPlan::Queue(plan)) => EmitterConnectorPlan::RabbitMq(
                RabbitMqEmitterPlan::Queue(plan.resolve_clients(resolve)?),
            ),
            Self::RabbitMq(RabbitMqEmitterPlan::Exchange(plan)) => EmitterConnectorPlan::RabbitMq(
                RabbitMqEmitterPlan::Exchange(plan.resolve_clients(resolve)?),
            ),
            Self::Redis(RedisEmitterPlan::PubSub(plan)) => EmitterConnectorPlan::Redis(
                RedisEmitterPlan::PubSub(plan.resolve_clients(resolve)?),
            ),
            Self::Mqtt(MqttEmitterPlan::Topic(plan)) => {
                EmitterConnectorPlan::Mqtt(MqttEmitterPlan::Topic(plan.resolve_clients(resolve)?))
            }
            Self::Nats(NatsEmitterPlan::Subject(plan)) => {
                EmitterConnectorPlan::Nats(NatsEmitterPlan::Subject(plan.resolve_clients(resolve)?))
            }
            Self::Nats(NatsEmitterPlan::Stream(plan)) => {
                EmitterConnectorPlan::Nats(NatsEmitterPlan::Stream(plan.resolve_clients(resolve)?))
            }
            Self::ZeroMq(ZeroMqEmitterPlan::Push(plan)) => EmitterConnectorPlan::ZeroMq(
                ZeroMqEmitterPlan::Push(plan.resolve_clients(resolve)?),
            ),
            Self::Syslog(SyslogEmitterPlan::Collector(plan)) => EmitterConnectorPlan::Syslog(
                SyslogEmitterPlan::Collector(plan.resolve_clients(resolve)?),
            ),
            Self::Sqs(SqsEmitterPlan::Queue(plan)) => {
                EmitterConnectorPlan::Sqs(SqsEmitterPlan::Queue(plan.resolve_clients(resolve)?))
            }
            Self::Sentry(SentryEmitterPlan::Event(plan)) => EmitterConnectorPlan::Sentry(
                SentryEmitterPlan::Event(plan.resolve_clients(resolve)?),
            ),
            Self::Otel(plan) => EmitterConnectorPlan::Otel(plan.resolve_clients(resolve)?),
            Self::ClickHouse(ClickHouseEmitterPlan::Table(plan)) => {
                EmitterConnectorPlan::ClickHouse(ClickHouseEmitterPlan::Table(
                    plan.resolve_clients(resolve)?,
                ))
            }
            Self::BigQuery(BigQueryEmitterPlan::Table(plan)) => EmitterConnectorPlan::BigQuery(
                BigQueryEmitterPlan::Table(plan.resolve_clients(resolve)?),
            ),
            Self::Elasticsearch(ElasticsearchEmitterPlan::Index(plan)) => {
                EmitterConnectorPlan::Elasticsearch(ElasticsearchEmitterPlan::Index(
                    plan.resolve_clients(resolve)?,
                ))
            }
            Self::Elasticsearch(ElasticsearchEmitterPlan::DataStream(plan)) => {
                EmitterConnectorPlan::Elasticsearch(ElasticsearchEmitterPlan::DataStream(
                    plan.resolve_clients(resolve)?,
                ))
            }
            Self::Postgres(PostgresEmitterPlan::Table(plan)) => EmitterConnectorPlan::Postgres(
                PostgresEmitterPlan::Table(plan.resolve_clients(resolve)?),
            ),
            Self::MySql(MySqlEmitterPlan::Table(plan)) => {
                EmitterConnectorPlan::MySql(MySqlEmitterPlan::Table(plan.resolve_clients(resolve)?))
            }
            Self::MongoDb(MongoDbEmitterPlan::Collection(plan)) => EmitterConnectorPlan::MongoDb(
                MongoDbEmitterPlan::Collection(plan.resolve_clients(resolve)?),
            ),
            Self::Snowflake(SnowflakeEmitterPlan::Table(plan)) => EmitterConnectorPlan::Snowflake(
                SnowflakeEmitterPlan::Table(plan.resolve_clients(resolve)?),
            ),
            Self::Iceberg(IcebergEmitterPlan::Table(plan)) => EmitterConnectorPlan::Iceberg(
                IcebergEmitterPlan::Table(Box::new((*plan).resolve_clients(resolve)?)),
            ),
            Self::Prometheus(plan) => EmitterConnectorPlan::Prometheus(plan),
        };
        Ok(resolved)
    }
}

/// The client Models an emitter's emitter names, as the host found them among its domain's clients.
#[derive(Debug, Clone, Copy)]
pub(super) struct EmitterClientModels<'a> {
    /// The client registered under the name the emitter publishes through.
    pub(super) client: Option<&'a Model>,
    /// The client registered under the name of an Iceberg emitter's REST catalog.
    pub(super) catalog_client: Option<&'a Model>,
}

/// Whether an emitter carries a reopen/retry policy, or explicitly declares none.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum EmitterReopenPolicy {
    Retry(ParsedRetryPolicy),
    None,
}

impl EmitterReopenPolicy {
    pub(super) fn retry_policy(self) -> Option<ParsedRetryPolicy> {
        match self {
            Self::Retry(policy) => Some(policy),
            Self::None => None,
        }
    }
}

/// Everything one emitter's emitter is started with.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct EmitterStartPlan<Config = ResolvedClientConfig> {
    /// The declared connector label, allocated once when the plan is decided.
    pub(super) label: String,
    /// The backoff the emitter waits between publish retries and emitter reconnects, or `None`
    /// for entities such as `PROMETHEUS EXPOSITION` that publish in memory with no reopen policy.
    pub(super) reopen_policy: EmitterReopenPolicy,
    /// How long after a unit's first failed attempt the emitter gives up on it, absent when its
    /// `RETRY POLICY` declares no `GIVE UP AFTER` and the emitter retries without a limit.
    pub(super) give_up_after: Option<Duration>,
    /// What the host does with the records a transfer that broke had already written, absent where
    /// the entity, its mode and its client's transport cannot break a transfer partway.
    pub(super) lost_in_flight: Option<LostInFlightAction>,
    pub(super) connector: EmitterConnectorPlan<Config>,
}

/// The native output contract whose deliveries are acknowledged by session consumers.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct ClientConsumerEmitterPlan {
    pub(super) schema: SchemaName,
    pub(super) window: AckWindow,
    pub(super) ack_timeout: Duration,
    pub(super) batch: EmitterBatchPolicy,
}

impl<Config> EmitterStartPlan<Config> {
    /// Whether this emitter connects through `client`.
    pub(crate) fn references_client(&self, client: &ClientName) -> bool {
        self.connector.references_client(client)
    }
}

impl EmitterStartPlan<DeclaredClientConfig> {
    /// Decides the plan for `emitter` from the client Models its emitter names.
    pub(super) fn decide(
        emitter: &CreateEmitter,
        clients: EmitterClientModels<'_>,
    ) -> Result<Self, Report<EmitterStartPlanError>> {
        let connector = emitter.connector.as_ref();
        let label = EmitterPlanLabel::new(connector.kind().connector());
        if let EmitterEntity::Prometheus(nervix_models::PrometheusEmitter::Exposition(exposition)) =
            connector
        {
            let value_key = nervix_models::defined_names(nervix_models::ConnectorKind::Prometheus)
                .values_for(nervix_models::EmitterEntityKind::Prometheus(
                    nervix_models::PrometheusEmitterEntity::Exposition,
                ))
                .assured("Prometheus exposition declares a closed VALUES contract")
                .shapes[0]
                .fields
                .first()
                .assured("Prometheus exposition declares the value field")
                .key;
            let Some(value_mapping) = exposition
                .values
                .iter()
                .find(|mapping| mapping.column == value_key)
            else {
                return Err(Report::new(EmitterStartPlanError::InvalidValues {
                    connector: label.connector,
                    emitter: emitter.name.clone(),
                }));
            };
            let mut label_names = Vec::with_capacity(exposition.labels.len());
            let mut combined = vec![value_mapping.clone()];
            for label_mapping in &exposition.labels {
                let parsed = nervix_models::PrometheusLabelName::parse(&label_mapping.column)
                    .change_context(EmitterStartPlanError::InvalidValues {
                        connector: label.connector,
                        emitter: emitter.name.clone(),
                    })?;
                label_names.push(parsed);
                combined.push(label_mapping.clone());
            }
            let mapping = MappedValuesPlan::decide(&emitter.name, &label, &combined, None)?;
            return Ok(Self {
                label: label.namespace,
                reopen_policy: EmitterReopenPolicy::None,
                give_up_after: None,
                lost_in_flight: None,
                connector: EmitterConnectorPlan::Prometheus(PrometheusEmitterPlan::Exposition(
                    PrometheusExpositionStartPlan {
                        endpoint: exposition.endpoint.clone(),
                        metric: exposition.metric.clone(),
                        max_series: exposition.max_series,
                        label_names,
                        mapping,
                    },
                )),
            });
        }
        let policy = connector.publishing();
        let retry = policy
            .retry_policy()
            .assured("every non-exposition emitter declares a MODE retry policy");
        let retry_policy = Self::decide_retry_policy(&retry.pacing)?;
        let give_up_after = Self::decide_give_up_after(retry)?;
        let required_batch = || {
            emitter
                .batch
                .verified("the registry checked this entity's required BATCH declaration")
        };
        // A row store's declaration travels with its mapping, so the host refuses each value the
        // store cannot hold before the write.
        let encodings = match connector.mapped_value_types() {
            Some(
                nervix_models::MappedValueTypes::Columns(encodings)
                | nervix_models::MappedValueTypes::Document { encodings, .. },
            ) => Some(encodings),
            Some(nervix_models::MappedValueTypes::Fields { .. }) | None => None,
        };
        let decide_values = |mappings: &[EmitterValueMapping]| {
            MappedValuesPlan::decide(&emitter.name, &label, mappings, encodings)
        };
        // The registry required the action where a transfer can break partway and refused it
        // elsewhere, against the client this plan is decided with.
        let lost_in_flight = retry.lost_in_flight;
        if let EmitterEntity::Client(ClientEmitter::Consumer(ClientConsumerEmitter {
            schema,
            mode,
        })) = connector
        {
            let nervix_models::ClientConsumerPublishingMode::Ack {
                window,
                ack_timeout,
                ..
            } = mode;
            let ack_timeout = decide_ack_timeout(ack_timeout)?;
            let batch = required_batch();

            return Ok(Self {
                label: label.namespace,
                reopen_policy: EmitterReopenPolicy::Retry(retry_policy),
                give_up_after,
                lost_in_flight,
                connector: EmitterConnectorPlan::Client(ClientEmitterPlan::Consumer(
                    ClientConsumerEmitterPlan {
                        schema: schema.clone(),
                        window: *window,
                        ack_timeout,
                        batch,
                    },
                )),
            });
        }
        let client_name = connector
            .client()
            .verified("every non-CLIENT emitter names an external client");
        let Some(client) = clients.client else {
            return Err(Report::new(EmitterStartPlanError::MissingClient {
                connector: connector.transport_label(),
                client: client_name.clone(),
            }));
        };
        let emitter_plan = match (connector, client) {
            (
                EmitterEntity::Http(HttpEmitter::Request(
                    request @ HttpRequestEmitter {
                        client: expected, ..
                    },
                )),
                Model::ClientHttp(client),
            ) => {
                let (method, target) =
                    Self::decide_http_request_head(request, &emitter.body, &client.config.global)?;
                EmitterConnectorPlan::Http(HttpEmitterPlan::Request(HttpRequestEmitterPlan {
                    client: EmitterClientSpec::declared(
                        expected,
                        &client.name,
                        client.mount.as_ref(),
                        &client.config,
                    )?,
                    method,
                    target,
                    headers: request.headers.clone(),
                    responses: request.responses.clone(),
                    max_requests: client.max_requests,
                }))
            }
            (
                EmitterEntity::Kafka(KafkaEmitter::Topic(KafkaTopicEmitter {
                    client: expected,
                    topic,
                    mode,
                    ..
                })),
                Model::ClientKafka(client),
            ) => EmitterConnectorPlan::Kafka(KafkaEmitterPlan::Topic(KafkaTopicEmitterPlan {
                batch: emitter.batch,
                client: EmitterClientSpec::declared(
                    expected,
                    &client.name,
                    client.mount.as_ref(),
                    &client.config,
                )?,
                topic: topic.clone(),
                publication: decide_kafka_publication(mode)?,
                partition_from_branch: emitter.envelope.partition_from_branch,
            })),
            (
                EmitterEntity::Pulsar(PulsarEmitter::Topic(PulsarTopicEmitter {
                    client: expected,
                    topic,
                    mode,
                    ..
                })),
                Model::ClientPulsar(client),
            ) => EmitterConnectorPlan::Pulsar(PulsarEmitterPlan::Topic(PulsarTopicEmitterPlan {
                batch: emitter.batch,
                client: EmitterClientSpec::declared(
                    expected,
                    &client.name,
                    client.mount.as_ref(),
                    &client.config,
                )?,
                topic: topic.clone(),
                publication: decide_pulsar_publication(mode)?,
                partition_from_branch: emitter.envelope.partition_from_branch,
            })),
            (
                EmitterEntity::RabbitMq(RabbitMqEmitter::Queue(RabbitMqQueueEmitter {
                    client: expected,
                    queue,
                    mode,
                    ..
                })),
                Model::ClientRabbitMq(client),
            ) => EmitterConnectorPlan::RabbitMq(RabbitMqEmitterPlan::Queue(
                RabbitMqQueueEmitterPlan {
                    batch: emitter.batch,
                    client: EmitterClientSpec::declared(
                        expected,
                        &client.name,
                        client.mount.as_ref(),
                        &client.config,
                    )?,
                    queue: queue.clone(),
                    publication: decide_rabbitmq_publication(mode)?,
                },
            )),
            (
                EmitterEntity::RabbitMq(RabbitMqEmitter::Exchange(RabbitMqExchangeEmitter {
                    client: expected,
                    exchange,
                    mode,
                    ..
                })),
                Model::ClientRabbitMq(client),
            ) => EmitterConnectorPlan::RabbitMq(RabbitMqEmitterPlan::Exchange(
                RabbitMqExchangeEmitterPlan {
                    batch: emitter.batch,
                    client: EmitterClientSpec::declared(
                        expected,
                        &client.name,
                        client.mount.as_ref(),
                        &client.config,
                    )?,
                    exchange: exchange.clone(),
                    publication: decide_rabbitmq_exchange_publication(mode)?,
                },
            )),
            (
                EmitterEntity::Redis(RedisEmitter::PubSub(RedisPubSubEmitter {
                    client: expected,
                    channel,
                    ..
                })),
                Model::ClientRedis(client),
            ) => EmitterConnectorPlan::Redis(RedisEmitterPlan::PubSub(RedisPubSubEmitterPlan {
                batch: emitter.batch,
                client: EmitterClientSpec::declared(
                    expected,
                    &client.name,
                    client.mount.as_ref(),
                    &client.config,
                )?,
                pool: client.pool,
                channel: channel.clone(),
            })),
            (EmitterEntity::Mqtt(MqttEmitter::Topic(destination)), Model::ClientMqtt(client)) => {
                EmitterConnectorPlan::Mqtt(MqttEmitterPlan::Topic(MqttTopicEmitterPlan {
                    batch: emitter.batch,
                    client: EmitterClientSpec::declared(
                        &destination.client,
                        &client.name,
                        client.mount.as_ref(),
                        &client.config,
                    )?,
                    topic: destination.topic.clone(),
                    publication: decide_mqtt_publication(destination)?,
                }))
            }
            (
                EmitterEntity::Nats(NatsEmitter::Subject(NatsSubjectEmitter {
                    client: expected,
                    subject,
                    ..
                })),
                Model::ClientNats(client),
            ) => EmitterConnectorPlan::Nats(NatsEmitterPlan::Subject(NatsSubjectEmitterPlan {
                batch: emitter.batch,
                client: EmitterClientSpec::declared(
                    expected,
                    &client.name,
                    client.mount.as_ref(),
                    &client.config,
                )?,
                subject: subject.clone(),
            })),
            (
                EmitterEntity::Nats(NatsEmitter::Stream(NatsStreamEmitter {
                    client: expected,
                    stream,
                    subject,
                    mode,
                })),
                Model::ClientNats(client),
            ) => {
                let nervix_models::NatsStreamPublishingMode::Ack {
                    window,
                    ack_timeout,
                    ..
                } = mode;
                EmitterConnectorPlan::Nats(NatsEmitterPlan::Stream(NatsStreamEmitterPlan {
                    batch: emitter.batch,
                    client: EmitterClientSpec::declared(
                        expected,
                        &client.name,
                        client.mount.as_ref(),
                        &client.config,
                    )?,
                    stream: stream.clone(),
                    subject: subject.clone(),
                    confirmation: decide_publication_confirmation(window, ack_timeout)?,
                }))
            }
            (
                EmitterEntity::ZeroMq(ZeroMqEmitter::Push(ZeroMqPushEmitter {
                    client: expected,
                    ..
                })),
                Model::ClientZeroMq(client),
            ) => EmitterConnectorPlan::ZeroMq(ZeroMqEmitterPlan::Push(ZeroMqPushEmitterPlan {
                batch: emitter.batch,
                client: EmitterClientSpec::declared(
                    expected,
                    &client.name,
                    client.mount.as_ref(),
                    &client.config,
                )?,
            })),
            (
                EmitterEntity::Syslog(SyslogEmitter::Collector(SyslogCollectorEmitter {
                    client: expected,
                    ..
                })),
                Model::ClientSyslog(client),
            ) => EmitterConnectorPlan::Syslog(SyslogEmitterPlan::Collector(
                SyslogCollectorEmitterPlan {
                    batch: emitter.batch,
                    client: EmitterClientSpec::declared(
                        expected,
                        &client.name,
                        client.mount.as_ref(),
                        &client.config,
                    )?,
                },
            )),
            (
                EmitterEntity::Sqs(SqsEmitter::Queue(SqsQueueEmitter {
                    client: expected,
                    queue,
                    send,
                    ..
                })),
                Model::ClientSqs(client),
            ) => EmitterConnectorPlan::Sqs(SqsEmitterPlan::Queue(SqsQueueEmitterPlan {
                batch: emitter.batch,
                client: EmitterClientSpec::declared(
                    expected,
                    &client.name,
                    client.mount.as_ref(),
                    &client.config,
                )?,
                queue: queue.clone(),
                send: *send,
            })),
            (EmitterEntity::Sentry(SentryEmitter::Event(event)), Model::ClientSentry(client)) => {
                EmitterConnectorPlan::Sentry(SentryEmitterPlan::Event(SentryEventEmitterPlan {
                    batch: emitter.batch,
                    platform: event.platform().to_owned(),
                    client: EmitterClientSpec::declared(
                        &event.client,
                        &client.name,
                        client.mount.as_ref(),
                        &client.config,
                    )?,
                }))
            }
            (EmitterEntity::Otel(otel), Model::ClientOtel(client)) => {
                let OtelMappings {
                    values,
                    attributes,
                    resource,
                    scope,
                } = otel.mappings();
                let export = OtelExportPlan {
                    batch: required_batch(),
                    client: EmitterClientSpec::declared(
                        otel.client(),
                        &client.name,
                        client.mount.as_ref(),
                        &client.config,
                    )?,
                    mapping: decide_values(
                        &values.iter().chain(attributes).cloned().collect::<Vec<_>>(),
                    )?,
                    values: values
                        .iter()
                        .map(|mapping| mapping.column.clone())
                        .collect(),
                    attributes: attributes
                        .iter()
                        .map(|mapping| mapping.column.clone())
                        .collect(),
                    resource: otel_resource_attributes(emitter, resource)?,
                    scope: scope.clone(),
                };
                EmitterConnectorPlan::Otel(match otel {
                    OtelEmitter::Logs(_) => OtelEmitterPlan::Logs(OtelLogsEmitterPlan { export }),
                    OtelEmitter::Traces(_) => {
                        OtelEmitterPlan::Traces(OtelTracesEmitterPlan { export })
                    }
                    OtelEmitter::Metrics(OtelMetricsEmitter { metric, .. }) => {
                        OtelEmitterPlan::Metrics(OtelMetricsEmitterPlan {
                            export,
                            metric: metric.clone(),
                        })
                    }
                })
            }
            (
                EmitterEntity::ClickHouse(ClickHouseEmitter::Table(ClickHouseTableEmitter {
                    client: expected,
                    table,
                    values,
                    ..
                })),
                Model::ClientClickHouse(client),
            ) => EmitterConnectorPlan::ClickHouse(ClickHouseEmitterPlan::Table(
                ClickHouseTableEmitterPlan {
                    batch: required_batch(),
                    max_requests: client.max_requests,
                    client: EmitterClientSpec::declared(
                        expected,
                        &client.name,
                        client.mount.as_ref(),
                        &client.config,
                    )?,
                    table: table.clone(),
                    mapping: decide_values(values)?,
                },
            )),
            (
                EmitterEntity::BigQuery(BigQueryEmitter::Table(BigQueryTableEmitter {
                    client: expected,
                    table,
                    values,
                    ..
                })),
                Model::ClientBigQuery(client),
            ) => EmitterConnectorPlan::BigQuery(BigQueryEmitterPlan::Table(
                BigQueryTableEmitterPlan {
                    batch: required_batch(),
                    max_requests: client.max_requests,
                    client: EmitterClientSpec::declared(
                        expected,
                        &client.name,
                        client.mount.as_ref(),
                        &client.config,
                    )?,
                    table: table.clone(),
                    mapping: decide_values(values)?,
                },
            )),
            (
                EmitterEntity::Elasticsearch(ElasticsearchEmitter::Index(index)),
                Model::ClientElasticsearch(client),
            ) => {
                let values: Vec<_> = nervix_models::EmitterEntityBody::value_mappings(index)
                    .iter()
                    .cloned()
                    .collect();
                EmitterConnectorPlan::Elasticsearch(ElasticsearchEmitterPlan::Index(
                    ElasticsearchIndexEmitterPlan {
                        batch: required_batch(),
                        max_requests: client.max_requests,
                        client: EmitterClientSpec::declared(
                            &index.client,
                            &client.name,
                            client.mount.as_ref(),
                            &client.config,
                        )?,
                        index: index.index.clone(),
                        document_id: index.document_id.is_some(),
                        mapping: decide_values(&values)?,
                    },
                ))
            }
            (
                EmitterEntity::Elasticsearch(ElasticsearchEmitter::DataStream(stream)),
                Model::ClientElasticsearch(client),
            ) => {
                let values: Vec<_> = nervix_models::EmitterEntityBody::value_mappings(stream)
                    .iter()
                    .cloned()
                    .collect();
                EmitterConnectorPlan::Elasticsearch(ElasticsearchEmitterPlan::DataStream(
                    ElasticsearchDataStreamEmitterPlan {
                        batch: required_batch(),
                        max_requests: client.max_requests,
                        client: EmitterClientSpec::declared(
                            &stream.client,
                            &client.name,
                            client.mount.as_ref(),
                            &client.config,
                        )?,
                        stream: stream.stream.clone(),
                        document_id: stream.document_id.is_some(),
                        mapping: decide_values(&values)?,
                    },
                ))
            }
            (
                EmitterEntity::Postgres(PostgresEmitter::Table(PostgresTableEmitter {
                    client: expected,
                    table,
                    values,
                    conflict_action,
                    ..
                })),
                Model::ClientPostgres(client),
            ) => EmitterConnectorPlan::Postgres(PostgresEmitterPlan::Table(
                PostgresTableEmitterPlan {
                    batch: required_batch(),
                    client: EmitterClientSpec::declared(
                        expected,
                        &client.name,
                        client.mount.as_ref(),
                        &client.config,
                    )?,
                    pool: client.pool,
                    table: table.clone(),
                    mapping: decide_values(values)?,
                    conflict_action: conflict_action.clone(),
                },
            )),
            (
                EmitterEntity::MySql(MySqlEmitter::Table(MySqlTableEmitter {
                    client: expected,
                    table,
                    values,
                    conflict_action,
                    ..
                })),
                Model::ClientMySql(client),
            ) => EmitterConnectorPlan::MySql(MySqlEmitterPlan::Table(MySqlTableEmitterPlan {
                batch: required_batch(),
                client: EmitterClientSpec::declared(
                    expected,
                    &client.name,
                    client.mount.as_ref(),
                    &client.config,
                )?,
                pool: client.pool,
                table: table.clone(),
                mapping: decide_values(values)?,
                conflict_action: conflict_action.clone(),
            })),
            (
                EmitterEntity::MongoDb(MongoDbEmitter::Collection(MongoDbCollectionEmitter {
                    client: expected,
                    collection,
                    values,
                    conflict_action,
                    ..
                })),
                Model::ClientMongoDb(client),
            ) => EmitterConnectorPlan::MongoDb(MongoDbEmitterPlan::Collection(
                MongoDbCollectionEmitterPlan {
                    batch: required_batch(),
                    client: EmitterClientSpec::declared(
                        expected,
                        &client.name,
                        client.mount.as_ref(),
                        &client.config,
                    )?,
                    pool: client.pool,
                    collection: collection.clone(),
                    mapping: decide_values(values)?,
                    conflict_action: conflict_action.clone(),
                },
            )),
            (
                EmitterEntity::Snowflake(SnowflakeEmitter::Table(SnowflakeTableEmitter {
                    client: expected,
                    table,
                    values,
                    ..
                })),
                Model::ClientSnowflake(client),
            ) => EmitterConnectorPlan::Snowflake(SnowflakeEmitterPlan::Table(
                SnowflakeTableEmitterPlan {
                    batch: required_batch(),
                    max_requests: client.max_requests,
                    client: EmitterClientSpec::declared(
                        expected,
                        &client.name,
                        client.mount.as_ref(),
                        &client.config,
                    )?,
                    table: table.clone(),
                    mapping: decide_values(values)?,
                },
            )),
            (
                EmitterEntity::Iceberg(IcebergEmitter::Table(IcebergTableEmitter {
                    client: expected,
                    table,
                    namespace,
                    values,
                    location,
                    catalog: IcebergCatalog::Rest { client: catalog },
                    commit_each,
                    max_commit_size,
                    ..
                })),
                storage,
            ) => {
                let (backend, storage) =
                    Self::decide_iceberg_storage(connector, expected, storage)?;
                let catalog = Self::decide_iceberg_catalog(catalog, clients.catalog_client)?;
                EmitterConnectorPlan::Iceberg(IcebergEmitterPlan::Table(Box::new(
                    IcebergTableEmitterPlan {
                        batch: emitter.batch,
                        backend,
                        storage,
                        catalog,
                        table: table.clone(),
                        namespace: namespace.clone(),
                        mapping: decide_values(values)?,
                        location: location.clone(),
                        commit: iceberg_commit_policy(emitter, commit_each, max_commit_size)?,
                    },
                )))
            }
            (connector, client) => {
                return Err(EmitterStartPlanError::client_kind_mismatch(
                    connector, client,
                ));
            }
        };
        Ok(Self {
            label: label.namespace,
            reopen_policy: EmitterReopenPolicy::Retry(retry_policy),
            give_up_after,
            lost_in_flight,
            connector: emitter_plan,
        })
    }

    /// Binds every client of this plan to the configuration `resolve` returns for its
    /// declaration, in the order the emitter names them: its own client first, then an Iceberg
    /// emitter's catalog.
    ///
    /// The host resolves each declared mount into the paths its entries render against, so the
    /// returned plan carries the mounted paths the emitter's connectors read from.
    pub(super) fn resolve_clients<Failure>(
        self,
        mut resolve: impl FnMut(
            &EmitterClientSpec<DeclaredClientConfig>,
        ) -> Result<ResolvedClientConfig, Failure>,
    ) -> Result<EmitterStartPlan, Failure> {
        let connector = self.connector.resolve_clients(&mut resolve)?;
        Ok(EmitterStartPlan {
            label: self.label,
            reopen_policy: self.reopen_policy,
            give_up_after: self.give_up_after,
            lost_in_flight: self.lost_in_flight,
            connector,
        })
    }

    /// The backoff an emitter's `RETRY POLICY` declares.
    fn decide_retry_policy(
        policy: &RetryPolicy,
    ) -> Result<ParsedRetryPolicy, Report<EmitterStartPlanError>> {
        let backoff = EmitterDurationSetting::RetryBackoff.parse(&policy.backoff)?;
        let max_backoff = EmitterDurationSetting::RetryMaxBackoff.parse(&policy.max_backoff)?;
        if backoff.is_zero() {
            return Err(Report::new(EmitterStartPlanError::ZeroRetryBackoff));
        }
        if max_backoff < backoff {
            return Err(Report::new(
                EmitterStartPlanError::RetryMaxBackoffBelowBackoff,
            ));
        }
        Ok(ParsedRetryPolicy {
            backoff,
            max_backoff,
        })
    }

    /// How long after a unit's first failed attempt an emitter's `GIVE UP AFTER` gives up on it.
    /// `0s` is a limit too: the emitter never retries.
    fn decide_give_up_after(
        policy: &EmitterRetryPolicy,
    ) -> Result<Option<Duration>, Report<EmitterStartPlanError>> {
        let Some(give_up_after) = &policy.give_up_after else {
            return Ok(None);
        };
        let limit = EmitterDurationSetting::GiveUpAfter.parse(give_up_after)?;
        Ok(Some(limit))
    }

    /// The method and the target every request of `request`, an HTTP emitter publishing `body`,
    /// sends: its `METHOD`, which the registry accepted for that body, and its `PATH` on the origin
    /// of its client's `config`.
    fn decide_http_request_head(
        request: &HttpRequestEmitter,
        body: &nervix_models::EmitterBody,
        config: &[ClientConfigEntry],
    ) -> Result<(HttpMethod, HttpTarget), Report<EmitterStartPlanError>> {
        let origin = Self::decide_http_origin(&request.client, config)?;
        let body = match body {
            nervix_models::EmitterBody::Codec { .. } => HttpBodyMode::Codec,
            nervix_models::EmitterBody::WithoutBody => HttpBodyMode::WithoutBody,
            nervix_models::EmitterBody::Values | nervix_models::EmitterBody::Client => {
                return Err(Report::new(EmitterStartPlanError::InvalidHttpRequestHead {
                    client: request.client.clone(),
                }));
            }
        };
        let invalid = || EmitterStartPlanError::InvalidHttpRequestHead {
            client: request.client.clone(),
        };
        let method = HttpMethod::parse(&request.method, body).change_context_lazy(invalid)?;
        let target = origin.target(&request.path).change_context_lazy(invalid)?;
        Ok((method, target))
    }

    /// The origin an HTTP emitter's client sends every request to: its `endpoint`, which the
    /// registry accepted only as an `http` or `https` origin.
    fn decide_http_origin(
        client: &ClientName,
        config: &[ClientConfigEntry],
    ) -> Result<HttpOrigin, Report<EmitterStartPlanError>> {
        let invalid = || {
            Report::new(EmitterStartPlanError::InvalidHttpEndpoint {
                client: client.clone(),
            })
        };
        let schema = nervix_models::defined_names(ConnectorKind::Http)
            .client_schema(ConnectorKind::Http)
            .assured("HTTP declares a client schema");
        let endpoint_key = schema
            .key("endpoint")
            .assured("HTTP declares the 'endpoint' client key");
        let Some(endpoint) =
            ClientConfigReader::new(ConnectorKind::Http, schema, config).optional(endpoint_key)
        else {
            return Err(invalid());
        };
        HttpOrigin::parse(endpoint).map_err(|cause| {
            cause.change_context(EmitterStartPlanError::InvalidHttpEndpoint {
                client: client.clone(),
            })
        })
    }

    /// Resolves the configured storage client into its backend and declared configuration.
    fn decide_iceberg_storage(
        destination: &EmitterEntity,
        expected: &ClientName,
        storage: &Model,
    ) -> Result<
        (
            IcebergStorageBackend,
            EmitterClientSpec<DeclaredClientConfig>,
        ),
        Report<EmitterStartPlanError>,
    > {
        let (backend, client) = match storage {
            Model::ClientS3(client) => (
                IcebergStorageBackend::S3,
                EmitterClientSpec::declared(
                    expected,
                    &client.name,
                    client.mount.as_ref(),
                    &client.config,
                )?,
            ),
            Model::ClientGcs(client) => (
                IcebergStorageBackend::Gcs,
                EmitterClientSpec::declared(
                    expected,
                    &client.name,
                    client.mount.as_ref(),
                    &client.config,
                )?,
            ),
            Model::ClientAzureBlob(client) => (
                IcebergStorageBackend::AzureBlob,
                EmitterClientSpec::declared(
                    expected,
                    &client.name,
                    client.mount.as_ref(),
                    &client.config,
                )?,
            ),
            _ => {
                return Err(EmitterStartPlanError::client_kind_mismatch(
                    destination,
                    storage,
                ));
            }
        };
        Ok((backend, client))
    }

    /// The REST catalog client an Iceberg emitter commits through.
    fn decide_iceberg_catalog(
        expected: &ClientName,
        catalog_client: Option<&Model>,
    ) -> Result<EmitterClientSpec<DeclaredClientConfig>, Report<EmitterStartPlanError>> {
        let Some(catalog_client) = catalog_client else {
            return Err(Report::new(EmitterStartPlanError::MissingCatalogClient {
                client: expected.clone(),
            }));
        };
        let Model::ClientIcebergRest(client) = catalog_client else {
            return Err(Report::new(
                EmitterStartPlanError::CatalogClientKindMismatch {
                    client: expected.clone(),
                    found: EmitterStartPlanError::found_label(catalog_client),
                },
            ));
        };
        EmitterClientSpec::declared(
            expected,
            &client.name,
            client.mount.as_ref(),
            &client.config,
        )
    }
}

/// The time an acknowledging publishing mode gives each acknowledgement.
fn decide_ack_timeout(ack_timeout: &str) -> Result<Duration, Report<EmitterStartPlanError>> {
    let timeout = EmitterDurationSetting::AckTimeout.parse(ack_timeout)?;
    if timeout.is_zero() {
        return Err(Report::new(EmitterStartPlanError::ZeroAckTimeout));
    }
    Ok(timeout)
}

/// How a broker emitter learns that a record was accepted, as its `MODE` declares it.
macro_rules! declared_publication {
    ($function:ident, $Mode:ident) => {
        fn $function(
            mode: &nervix_models::$Mode,
        ) -> Result<BrokerPublication, Report<EmitterStartPlanError>> {
            match mode {
                nervix_models::$Mode::NoAck { .. } => Ok(BrokerPublication::NoAck),
                nervix_models::$Mode::Ack {
                    window,
                    ack_timeout,
                    ..
                } => Ok(BrokerPublication::Ack(decide_publication_confirmation(
                    window,
                    ack_timeout,
                )?)),
            }
        }
    };
}
declared_publication!(decide_kafka_publication, KafkaTopicPublishingMode);
declared_publication!(decide_pulsar_publication, PulsarTopicPublishingMode);
declared_publication!(decide_rabbitmq_publication, RabbitMqQueuePublishingMode);
declared_publication!(
    decide_rabbitmq_exchange_publication,
    RabbitMqExchangePublishingMode
);

/// The confirmation window and timeout an acknowledging publishing mode declares.
fn decide_publication_confirmation(
    window: &AckWindow,
    ack_timeout: &str,
) -> Result<PublicationConfirmation, Report<EmitterStartPlanError>> {
    Ok(PublicationConfirmation {
        window: *window,
        timeout: decide_ack_timeout(ack_timeout)?,
    })
}

/// The quality of service an MQTT `destination` publishes at, with the confirmation its mode
/// declares for an answered one. The plan holds both in one value, so a pairing the declaration
/// refuses has no plan.
fn decide_mqtt_publication(
    destination: &MqttTopicEmitter,
) -> Result<MqttPublication, Report<EmitterStartPlanError>> {
    match (destination.qos, &destination.mode) {
        (MqttQos::Qos0, MqttTopicPublishingMode::NoAck { .. }) => Ok(MqttPublication::Qos0),
        (
            MqttQos::Qos1,
            MqttTopicPublishingMode::Ack {
                window,
                ack_timeout,
                ..
            },
        ) => {
            let confirmation = decide_publication_confirmation(window, ack_timeout)?;
            Ok(MqttPublication::Qos1(confirmation))
        }
        (
            MqttQos::Qos2,
            MqttTopicPublishingMode::Ack {
                window,
                ack_timeout,
                ..
            },
        ) => {
            let confirmation = decide_publication_confirmation(window, ack_timeout)?;
            Ok(MqttPublication::Qos2(confirmation))
        }
        (MqttQos::Qos0, MqttTopicPublishingMode::Ack { .. })
        | (MqttQos::Qos1 | MqttQos::Qos2, MqttTopicPublishingMode::NoAck { .. }) => {
            let unmet = destination.unmet_publishing().assured(
                "the MQTT TOPIC declaration requires another quality of service for exactly these \
                 pairings",
            );
            Err(Report::new(EmitterStartPlanError::UnmetPublishing(unmet)))
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests;
