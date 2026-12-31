//! Typed emitter entity plans and their resolved client binding.
//!
//! Layer: decisions.
//! - **Owns.** Entity-specific plan data and the conversion from declared to resolved clients.
//! - **Depends on.** Vocabulary values, the shared client contract and the parent planner's types.
//! - **Must not know.** Concrete connectors, tasks, I/O, locks, placement or lifecycle execution.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns typed emitter entity plans")
)]

use super::*;

/// Declares the plan of an emitter that connects through one client, together with the step that binds
/// that client to the configuration the host resolved for it.
macro_rules! single_client_emitter_plan {
    ($(#[$doc:meta])* $name:ident { $($field:ident: $type:ty),* $(,)? }) => {
        $(#[$doc])*
        #[derive(Debug, Clone, PartialEq)]
        pub(crate) struct $name<Config = ResolvedClientConfig> {
            pub(crate) client: EmitterClientSpec<Config>,
            $(pub(crate) $field: $type,)*
        }

        impl $name<DeclaredClientConfig> {
            pub(super) fn resolve_clients<Failure>(
                self,
                resolve: &mut impl FnMut(
                    &EmitterClientSpec<DeclaredClientConfig>,
                ) -> Result<ResolvedClientConfig, Failure>,
            ) -> Result<$name, Failure> {
                let client = self.client.resolve(resolve)?;
                Ok($name {
                    client,
                    $($field: self.$field,)*
                })
            }
        }
    };
}

single_client_emitter_plan! {
    /// An HTTP emitter: the head its statement fixes for every request, the method, the target on
    /// its client's origin and the declared headers, the arms that say what each answer means, and
    /// how many requests its client takes at once.
    HttpRequestEmitterPlan {
        method: HttpMethod,
        target: HttpTarget,
        headers: Vec<HttpRequestHeader>,
        responses: nervix_models::HttpResponseRules,
        max_requests: Option<std::num::NonZeroU32>,
    }
}

single_client_emitter_plan! {
    /// A Kafka emitter: the topic it produces to, and how it learns that a record was accepted.
    KafkaTopicEmitterPlan {
        topic: nervix_models::KafkaTopicName,
        partition_from_branch: bool,
        publication: BrokerPublication,
        batch: Option<EmitterBatchPolicy>,
    }
}

/// How a broker emitter's `MODE` declares that it learns whether a record was accepted. The
/// composition root converts it to the form its connector publishes under.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BrokerPublication {
    NoAck,
    Ack(PublicationConfirmation),
}

/// The window and timeout a decided acknowledging publication carries to its connector.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PublicationConfirmation {
    pub(crate) window: AckWindow,
    pub(crate) timeout: Duration,
}

/// A decided MQTT publishing mode, with an acknowledgement window only for a confirmed QoS.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MqttPublication {
    Qos0,
    Qos1(PublicationConfirmation),
    Qos2(PublicationConfirmation),
}

single_client_emitter_plan! {
    /// A Pulsar emitter: the topic its producer publishes to, and how it learns that a record was
    /// accepted.
    PulsarTopicEmitterPlan {
        topic: nervix_models::PulsarTopicName,
        partition_from_branch: bool,
        publication: BrokerPublication,
        batch: Option<EmitterBatchPolicy>,
    }
}

single_client_emitter_plan! {
    /// A RabbitMQ queue emitter: the queue it publishes to through the default exchange, and how it
    /// learns that a record was accepted.
    RabbitMqQueueEmitterPlan {
        queue: nervix_models::RabbitMqQueueName,
        publication: BrokerPublication,
        batch: Option<EmitterBatchPolicy>,
    }
}

single_client_emitter_plan! {
    /// A RabbitMQ exchange emitter: the exchange it publishes to, and how it learns that a record
    /// was accepted. The key each record is routed by travels with the record's envelope.
    RabbitMqExchangeEmitterPlan {
        exchange: nervix_models::RabbitMqExchangeName,
        publication: BrokerPublication,
        batch: Option<EmitterBatchPolicy>,
    }
}

single_client_emitter_plan! {
    /// A Redis emitter: the channel it publishes to, and the bounds of the pool its client shares.
    RedisPubSubEmitterPlan {
        pool: ClientPoolBounds,
        channel: nervix_models::RedisChannelName,
        batch: Option<EmitterBatchPolicy>,
    }
}

single_client_emitter_plan! {
    /// An MQTT emitter: the topic it publishes to, and the quality of service it publishes at.
    MqttTopicEmitterPlan {
        topic: nervix_models::MqttTopicName,
        publication: MqttPublication,
        batch: Option<EmitterBatchPolicy>,
    }
}

single_client_emitter_plan! {
    /// A Core NATS emitter: the subject it publishes to.
    NatsSubjectEmitterPlan {
        subject: nervix_models::NatsPublishSubjectName,
        batch: Option<EmitterBatchPolicy>,
    }
}

single_client_emitter_plan! {
    /// A JetStream emitter: the stream that must capture its subject and its PubAck window.
    NatsStreamEmitterPlan {
        stream: nervix_models::NatsStreamName,
        subject: nervix_models::NatsPublishSubjectName,
        confirmation: PublicationConfirmation,
        batch: Option<EmitterBatchPolicy>,
    }
}

single_client_emitter_plan! {
    /// A ZeroMQ emitter, which pushes every record through the socket its client configures.
    ZeroMqPushEmitterPlan {
        batch: Option<EmitterBatchPolicy>,
    }
}

single_client_emitter_plan! {
    /// A Syslog emitter, which sends every record to the collector its client configures.
    SyslogCollectorEmitterPlan {
        batch: Option<EmitterBatchPolicy>,
    }
}

single_client_emitter_plan! {
    /// An SQS emitter: the queue it sends to and the request shape it sends its messages in.
    SqsQueueEmitterPlan {
        queue: nervix_models::SqsQueueName,
        send: nervix_models::SqsSend,
        batch: Option<EmitterBatchPolicy>,
    }
}

single_client_emitter_plan! {
    /// A Sentry emitter, which sends every record as an event to the project its client names.
    SentryEventEmitterPlan {
        batch: Option<EmitterBatchPolicy>,
        platform: String,
    }
}

single_client_emitter_plan! {
    /// An OpenTelemetry emitter: the signal it exports and the mappings that build each item.
    OtelExportPlan {
        mapping: MappedValuesPlan,
        values: Vec<String>,
        attributes: Vec<String>,
        resource: Vec<OtelResourcePlan>,
        scope: Option<nervix_models::OtelScope>,
        batch: EmitterBatchPolicy,
    }
}

/// A logs export has no signal selector.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct OtelLogsEmitterPlan<Config = ResolvedClientConfig> {
    pub(crate) export: OtelExportPlan<Config>,
}
/// A traces export has no signal selector.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct OtelTracesEmitterPlan<Config = ResolvedClientConfig> {
    pub(crate) export: OtelExportPlan<Config>,
}
/// A metrics export carries its metric declaration.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct OtelMetricsEmitterPlan<Config = ResolvedClientConfig> {
    pub(crate) export: OtelExportPlan<Config>,
    pub(crate) metric: nervix_models::OtelMetric,
}

/// An OpenTelemetry resource attribute lowered to a value independent of the input records.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct OtelResourcePlan {
    pub(crate) key: String,
    pub(crate) value: OtelResourceValue,
}

/// The literal values OpenTelemetry resource attributes admit.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum OtelResourceValue {
    I64(i64),
    F64(f64),
    Bool(bool),
    String(String),
    Array(Vec<Self>),
    Null,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum OtelEmitterPlan<Config = ResolvedClientConfig> {
    Logs(OtelLogsEmitterPlan<Config>),
    Traces(OtelTracesEmitterPlan<Config>),
    Metrics(OtelMetricsEmitterPlan<Config>),
}

impl OtelEmitterPlan<DeclaredClientConfig> {
    pub(super) fn resolve_clients<Failure>(
        self,
        resolve: &mut impl FnMut(
            &EmitterClientSpec<DeclaredClientConfig>,
        ) -> Result<ResolvedClientConfig, Failure>,
    ) -> Result<OtelEmitterPlan, Failure> {
        Ok(match self {
            Self::Logs(plan) => OtelEmitterPlan::Logs(OtelLogsEmitterPlan {
                export: plan.export.resolve_clients(resolve)?,
            }),
            Self::Traces(plan) => OtelEmitterPlan::Traces(OtelTracesEmitterPlan {
                export: plan.export.resolve_clients(resolve)?,
            }),
            Self::Metrics(plan) => OtelEmitterPlan::Metrics(OtelMetricsEmitterPlan {
                export: plan.export.resolve_clients(resolve)?,
                metric: plan.metric,
            }),
        })
    }
}

single_client_emitter_plan! {
    /// A ClickHouse emitter: the table it inserts into, the mapping of each column, and the most rows
    /// one insert carries.
    ClickHouseTableEmitterPlan {
        max_requests: Option<std::num::NonZeroU32>,
        table: nervix_models::ClickHouseTableName,
        mapping: MappedValuesPlan,
        batch: EmitterBatchPolicy,
    }
}

single_client_emitter_plan! {
    /// A BigQuery emitter: the table it appends into through the Storage Write API `_default`
    /// stream, the mapping of each column, its required `MAX REQUESTS` ceiling and its `BATCH`
    /// bounds.
    BigQueryTableEmitterPlan {
        max_requests: std::num::NonZeroU32,
        table: nervix_models::BigQueryTableName,
        mapping: MappedValuesPlan,
        batch: EmitterBatchPolicy,
    }
}

single_client_emitter_plan! {
    /// One provisioned Elasticsearch index and its projected create documents.
    ElasticsearchIndexEmitterPlan {
        max_requests: std::num::NonZeroU32,
        index: nervix_models::ElasticsearchIndexName,
        document_id: bool,
        mapping: MappedValuesPlan,
        batch: EmitterBatchPolicy,
    }
}

single_client_emitter_plan! {
    /// One provisioned Elasticsearch data stream and its projected timestamped documents.
    ElasticsearchDataStreamEmitterPlan {
        max_requests: std::num::NonZeroU32,
        stream: nervix_models::ElasticsearchDataStreamName,
        document_id: bool,
        mapping: MappedValuesPlan,
        batch: EmitterBatchPolicy,
    }
}

single_client_emitter_plan! {
    /// A Postgres emitter: the table it inserts into, the mapping of each column, what a conflicting
    /// row does, the most rows one insert carries, and the bounds of the pool its client shares.
    PostgresTableEmitterPlan {
        pool: ClientPoolBounds,
        table: nervix_models::PostgresTableName,
        mapping: MappedValuesPlan,
        conflict_action: nervix_models::PostgresConflictAction,
        batch: EmitterBatchPolicy,
    }
}

single_client_emitter_plan! {
    /// A MySQL emitter: the table it inserts into, the mapping of each column, what a conflicting row
    /// does, the most rows one insert carries, and the bounds of the pool its client shares.
    MySqlTableEmitterPlan {
        pool: ClientPoolBounds,
        table: nervix_models::MySqlTableName,
        mapping: MappedValuesPlan,
        conflict_action: nervix_models::MySqlConflictAction,
        batch: EmitterBatchPolicy,
    }
}

single_client_emitter_plan! {
    /// A MongoDB emitter: the collection it writes to, the mapping of each field, what a conflicting
    /// document does, the most documents one write carries, and the bounds of the pool its client
    /// shares.
    MongoDbCollectionEmitterPlan {
        pool: ClientPoolBounds,
        collection: nervix_models::MongoDbCollectionName,
        mapping: MappedValuesPlan,
        conflict_action: nervix_models::MongoDbConflictAction,
        batch: EmitterBatchPolicy,
    }
}

single_client_emitter_plan! {
    /// A Snowflake emitter: the table it appends to, the mapping of each column, the limits of one
    /// statement, and how many requests its client takes at once.
    SnowflakeTableEmitterPlan {
        max_requests: std::num::NonZeroU32,
        table: nervix_models::SnowflakeTableName,
        mapping: MappedValuesPlan,
        batch: EmitterBatchPolicy,
    }
}

/// How often and at what staged size an Iceberg emitter commits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct IcebergCommitPlan {
    pub(crate) interval: Duration,
    pub(crate) max_size: std::num::NonZeroU64,
}

/// A Prometheus exposition emitter: the domain endpoint it registers on, the metric family
/// metadata, the series bound, the projected `'value'` and label expressions (column 0 is
/// `'value'`, columns `1..=k` are labels in `label_names` order).
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct PrometheusExpositionStartPlan {
    pub(crate) endpoint: nervix_models::EndpointName,
    pub(crate) metric: nervix_models::PrometheusExpositionMetric,
    pub(crate) max_series: std::num::NonZeroU64,
    pub(crate) label_names: Vec<nervix_models::PrometheusLabelName>,
    pub(crate) mapping: MappedValuesPlan,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum PrometheusEmitterPlan {
    Exposition(PrometheusExpositionStartPlan),
}
