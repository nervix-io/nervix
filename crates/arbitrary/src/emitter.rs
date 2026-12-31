//! Emitters: the emitter they publish to, how they publish, and the payload they send.

use std::{
    collections::BTreeSet,
    num::{NonZeroU64, NonZeroUsize},
};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::*;
use strum::IntoEnumIterator as _;

use crate::{Arbitrary, Domain, route::RouteShape};

/// The most items a generated value mapping or conflict target holds.
const ITEMS: usize = 3;

impl Arbitrary<'_> {
    /// An `ON LOST IN FLIGHT` action, or none.
    pub fn lost_in_flight(&mut self) -> Option<LostInFlightAction> {
        self.entropy.pick([
            None,
            Some(LostInFlightAction::Resend),
            Some(LostInFlightAction::AssumeDelivered),
            Some(LostInFlightAction::Fail),
        ])
    }

    /// An emitter's retry policy: the shared pacing, and a `GIVE UP AFTER` limit or none. The
    /// policy of a mode whose transfers can break partway draws its `ON LOST IN FLIGHT` action
    /// where its entity's publishing policies are generated.
    pub fn emitter_retry_policy(&mut self) -> EmitterRetryPolicy {
        let pacing = self.retry_policy();
        let give_up_after = if self.entropy.flag() {
            Some(self.duration())
        } else {
            None
        };
        EmitterRetryPolicy {
            pacing,
            give_up_after,
            lost_in_flight: None,
        }
    }

    /// A case-preserving catalog namespace, including multiple levels and the length boundary.
    pub fn iceberg_namespace(&mut self) -> IcebergNamespace {
        let text = self.entropy.pick([
            "Analytics".to_string(),
            "Analytics.Events".to_string(),
            "a.B-c.d_e~f".to_string(),
            "N".repeat(128),
        ]);
        IcebergNamespace::try_from(text)
            .verified("all generated catalog namespaces satisfy their rule")
    }

    /// An emitter publishing to any emitter, in a publishing mode and with a body that emitter accepts,
    /// batching where the emitter requires it and optionally where it allows it.
    pub fn create_emitter(&mut self) -> CreateEmitter {
        let kinds = EmitterEntityKind::all().collect::<Vec<_>>();
        let count = NonZeroUsize::new(kinds.len()).assured("the vocabulary declares emitters");
        let kind = kinds[self.entropy.index(count)];
        self.create_emitter_to(kind)
    }

    /// An emitter publishing to an emitter of the requested connector and entity.
    pub fn create_emitter_to(&mut self, kind: EmitterEntityKind) -> CreateEmitter {
        let connector = self.emitter_entity_of(kind);
        let body = self.emitter_body(&connector);
        let construction_shape = match body {
            EmitterBody::Codec { .. } | EmitterBody::Client => RouteShape::Transforming,
            EmitterBody::WithoutBody => RouteShape::FilterAndInvoke,
            EmitterBody::Values => RouteShape::FilterOnly,
        };
        // Plexus writes no batching clause where batching is unavailable, as for an HTTP emitter,
        // whose requests carry one record each. The vocabulary can still hold one, which a stored
        // form must carry back, so its domain may draw one.
        let legality = connector.batch_legality();
        let mut batch = match legality {
            EmitterBatchLegality::Required { .. } => Some(self.batch_policy()),
            EmitterBatchLegality::Unavailable { .. } if self.domain == Domain::Plexus => None,
            EmitterBatchLegality::Optional { .. } | EmitterBatchLegality::Unavailable { .. } => {
                if self.entropy.flag() {
                    Some(self.batch_policy())
                } else {
                    None
                }
            }
        };
        if self.domain == Domain::Plexus
            && let Some(policy) = &mut batch
            && let EmitterBatchLegality::Required {
                maximum: Some(maximum),
            }
            | EmitterBatchLegality::Optional {
                maximum: Some(maximum),
            } = legality
            && policy.max_size.bytes() > maximum.bytes()
        {
            policy.max_size = maximum;
        }
        let envelope = self.emitter_envelope_of(kind);
        CreateEmitter {
            labels: Default::default(),
            memory_request: self.memory_request(),
            name: self.name(),
            from: self.processor_inputs(true),
            instances: self.emitter_instances_of(kind),
            body,
            envelope: Box::new(envelope),
            connector: Box::new(connector),
            batch,
            flush_policy: self.flush_policy(),
            error_arms: self.error_arms(),
            mode: self.ack_mode(),
            construction: self.route_construction(construction_shape),
            materialized_state: self.materialized_state(),
        }
    }

    /// A small instancing declaration an emitter of `kind` makes in generated graphs, whose stored
    /// schedules materialize one unit per instance. The `models-emitter-instancing` property covers
    /// the full count range through the encodings without allocating units.
    ///
    /// Plexus writes no `INSTANCES` clause for an entity that runs one instance. The vocabulary
    /// can still hold a declaration, which a stored form must carry back, so its domain may draw
    /// one for every entity.
    pub fn emitter_instances_of(&mut self, kind: EmitterEntityKind) -> EmitterInstances {
        let single = matches!(
            EmitterEntityCapabilities::of(kind).instancing,
            EmitterInstancingCapability::Single { .. }
        );
        if single && self.domain == Domain::Plexus {
            return EmitterInstances::ONE;
        }
        if self.entropy.flag() {
            return EmitterInstances::ONE;
        }
        if self.entropy.flag() {
            return EmitterInstances::PerPartition;
        }
        let count = self.entropy.pick([2_u64, 3, 4]);
        EmitterInstances::Count(
            NonZeroU64::new(count).assured("every declared count choice is positive"),
        )
    }

    /// The envelope an emitter of `kind` writes.
    ///
    /// Plexus writes only the clauses and properties the entity declares. The vocabulary holds any
    /// envelope, which a stored form must carry back, so its domain draws every clause kind and
    /// properties of any name.
    pub fn emitter_envelope_of(&mut self, kind: EmitterEntityKind) -> EmitterEnvelope {
        let declared = EmitterEntityCapabilities::of(kind);
        let properties = defined_names(kind.connector()).properties_for(kind);
        if self.domain == Domain::Plexus {
            return self.emitter_envelope(declared.envelope, properties);
        }
        let clauses = EnvelopeClauseKind::iter().collect::<Vec<_>>();
        let mut envelope = self.emitter_envelope(&clauses, &[]);
        let properties = self.entropy.count(ITEMS);
        for _ in 0..properties {
            envelope.properties.push(EnvelopeProperty {
                name: self.string(),
                expression: self.expression(),
            });
        }
        envelope
    }

    /// An envelope that writes some of `clauses` and sets some of `properties`, each at most once,
    /// as a statement writes them: the clauses in the order their kinds are listed, and the
    /// properties in the order they are declared.
    pub fn emitter_envelope(
        &mut self,
        clauses: &[EnvelopeClauseKind],
        properties: &[PropertyDeclaration],
    ) -> EmitterEnvelope {
        let mut envelope = EmitterEnvelope::default();
        for kind in EnvelopeClauseKind::iter() {
            if !clauses.contains(&kind) || !self.entropy.flag() {
                continue;
            }
            match kind {
                EnvelopeClauseKind::Key => envelope.key = Some(self.expression()),
                EnvelopeClauseKind::PartitionFromBranch => envelope.partition_from_branch = true,
                EnvelopeClauseKind::Persistent => envelope.persistent = true,
                EnvelopeClauseKind::Mandatory => envelope.mandatory = true,
                EnvelopeClauseKind::Retain => envelope.retain = true,
                EnvelopeClauseKind::Timestamp => envelope.timestamp = Some(self.expression()),
                EnvelopeClauseKind::DeliverAfter => envelope.deliver_after = Some(self.duration()),
                EnvelopeClauseKind::Delay => envelope.delay = Some(self.duration()),
                EnvelopeClauseKind::ReplyTo => envelope.reply_to = Some(self.expression()),
                EnvelopeClauseKind::MessageId => envelope.message_id = Some(self.expression()),
                EnvelopeClauseKind::DeduplicationId => {
                    envelope.deduplication_id = Some(self.expression());
                }
            }
        }
        for property in properties {
            if !self.entropy.flag() {
                continue;
            }
            envelope.properties.push(EnvelopeProperty {
                name: property.name.to_string(),
                expression: self.expression(),
            });
        }
        envelope
    }

    fn emitter_body(&mut self, connector: &EmitterEntity) -> EmitterBody {
        // A client consumer receives native columns built against its schema, never a payload.
        if let EmitterEntity::Client(_) = connector {
            return EmitterBody::Client;
        }
        if connector.requires_codec() {
            return EmitterBody::Codec { codec: self.name() };
        }
        if let EmitterEntity::Http(_) = connector {
            return if self.entropy.flag() {
                EmitterBody::Codec { codec: self.name() }
            } else {
                EmitterBody::WithoutBody
            };
        }
        EmitterBody::Values
    }

    /// An emitter's `BATCH` policy: a message limit biased to its bounds and a size limit in any
    /// unit.
    pub fn batch_policy(&mut self) -> EmitterBatchPolicy {
        let messages = self
            .entropy
            .boundary_biased(1..=u64::from(BatchMessageLimit::MAX));
        let max_messages =
            BatchMessageLimit::try_from(messages).verified("the range above is the limit's range");
        let max_size = self.payload_size_limit();
        EmitterBatchPolicy {
            max_messages,
            max_size,
        }
    }

    /// A size limit in any unit, from one of the unit to the most a 64-bit byte count holds.
    pub fn payload_size_limit(&mut self) -> PayloadSizeLimit {
        let unit = self.entropy.pick([
            ByteSizeUnit::B,
            ByteSizeUnit::KB,
            ByteSizeUnit::KiB,
            ByteSizeUnit::MB,
            ByteSizeUnit::MiB,
            ByteSizeUnit::GB,
            ByteSizeUnit::GiB,
            ByteSizeUnit::TB,
            ByteSizeUnit::TiB,
        ]);
        let most = u64::MAX / unit.bytes();
        let count = self.entropy.boundary_biased(1..=most);
        PayloadSizeLimit::new(
            NonZeroU64::new(count).verified("the range above starts at one"),
            unit,
        )
        .verified("the count is at most the largest the unit's byte count allows")
    }

    /// A emitter of the requested connector and entity, with every clause it declares.
    ///
    /// The match is exhaustive, so a new pair does not compile until the generator is taught to
    /// build it.
    pub fn emitter_entity_of(&mut self, kind: EmitterEntityKind) -> EmitterEntity {
        match kind {
            EmitterEntityKind::Http(HttpEmitterEntity::Request) => {
                EmitterEntity::Http(HttpEmitter::Request(HttpRequestEmitter {
                    mode: self.http_request_publication(),
                    client: self.name(),
                    method: ["POST", "PUT", "PATCH", "DELETE"]
                        [usize::from(self.entropy().byte() % 4)]
                    .to_owned(),
                    path: format!("/fixture-{}'\"\\", self.entropy().byte()),
                    headers: self.http_request_headers(),
                    responses: self.http_response_rules(nervix_models::HttpResponseReader::Emitter),
                }))
            }
            EmitterEntityKind::Kafka(KafkaEmitterEntity::Topic) => {
                EmitterEntity::Kafka(KafkaEmitter::Topic(KafkaTopicEmitter {
                    mode: self.kafka_topic_publication(),
                    client: self.name(),
                    topic: self.kafka_topic_name(),
                }))
            }
            EmitterEntityKind::Pulsar(PulsarEmitterEntity::Topic) => {
                EmitterEntity::Pulsar(PulsarEmitter::Topic(PulsarTopicEmitter {
                    mode: self.pulsar_topic_publication(),
                    client: self.name(),
                    topic: self.pulsar_topic_name(),
                }))
            }
            EmitterEntityKind::RabbitMq(RabbitMqEmitterEntity::Queue) => {
                EmitterEntity::RabbitMq(RabbitMqEmitter::Queue(RabbitMqQueueEmitter {
                    mode: self.rabbitmq_queue_publication(),
                    client: self.name(),
                    queue: self.rabbitmq_queue_name(),
                }))
            }
            EmitterEntityKind::RabbitMq(RabbitMqEmitterEntity::Exchange) => {
                EmitterEntity::RabbitMq(RabbitMqEmitter::Exchange(RabbitMqExchangeEmitter {
                    mode: self.rabbitmq_exchange_publication(),
                    client: self.name(),
                    exchange: self.rabbitmq_exchange_name(),
                    routing_key: self.expression(),
                }))
            }
            EmitterEntityKind::Redis(RedisEmitterEntity::PubSub) => {
                EmitterEntity::Redis(RedisEmitter::PubSub(RedisPubSubEmitter {
                    mode: self.redis_pubsub_publication(),
                    client: self.name(),
                    channel: self.redis_channel_name(),
                }))
            }
            EmitterEntityKind::Mqtt(MqttEmitterEntity::Topic) => {
                let mode = self.mqtt_topic_publication();
                let qos = self.mqtt_publication_qos(&mode);
                EmitterEntity::Mqtt(MqttEmitter::Topic(MqttTopicEmitter {
                    mode,
                    client: self.name(),
                    topic: self.mqtt_publication_topic_name(),
                    qos,
                }))
            }
            EmitterEntityKind::Nats(NatsEmitterEntity::Subject) => {
                EmitterEntity::Nats(NatsEmitter::Subject(NatsSubjectEmitter {
                    mode: self.nats_subject_publication(),
                    client: self.name(),
                    subject: self.nats_publication_subject_name(),
                }))
            }
            EmitterEntityKind::Nats(NatsEmitterEntity::Stream) => {
                EmitterEntity::Nats(NatsEmitter::Stream(NatsStreamEmitter {
                    mode: self.nats_stream_publication(),
                    client: self.name(),
                    stream: self.nats_stream_name(),
                    subject: self.nats_publication_subject_name(),
                }))
            }
            EmitterEntityKind::ZeroMq(ZeroMqEmitterEntity::Push) => {
                EmitterEntity::ZeroMq(ZeroMqEmitter::Push(ZeroMqPushEmitter {
                    mode: self.zeromq_push_publication(),
                    client: self.name(),
                }))
            }
            EmitterEntityKind::Sqs(SqsEmitterEntity::Queue) => {
                EmitterEntity::Sqs(SqsEmitter::Queue(SqsQueueEmitter {
                    mode: self.sqs_queue_publication(),
                    client: self.name(),
                    queue: self.sqs_queue_name(),
                    fifo_group: if self.entropy.flag() {
                        Some(self.expression())
                    } else {
                        None
                    },
                    send: self.entropy.pick([SqsSend::Single, SqsSend::Batch]),
                }))
            }
            EmitterEntityKind::Sentry(SentryEmitterEntity::Event) => {
                let platform = if self.entropy.flag() {
                    Some(self.string())
                } else {
                    None
                };
                EmitterEntity::Sentry(SentryEmitter::Event(SentryEventEmitter {
                    mode: self.sentry_event_publication(),
                    client: self.name(),
                    platform,
                }))
            }
            EmitterEntityKind::Syslog(SyslogEmitterEntity::Collector) => {
                EmitterEntity::Syslog(SyslogEmitter::Collector(SyslogCollectorEmitter {
                    mode: self.syslog_collector_publication(),
                    client: self.name(),
                }))
            }
            EmitterEntityKind::Otel(entity) => self.otel_emitter(entity),
            EmitterEntityKind::ClickHouse(ClickHouseEmitterEntity::Table) => {
                EmitterEntity::ClickHouse(ClickHouseEmitter::Table(ClickHouseTableEmitter {
                    mode: self.clickhouse_table_publication(),
                    client: self.name(),
                    table: self.clickhouse_table_name(),
                    values: self.value_mappings(1),
                }))
            }
            EmitterEntityKind::BigQuery(BigQueryEmitterEntity::Table) => {
                EmitterEntity::BigQuery(BigQueryEmitter::Table(BigQueryTableEmitter {
                    mode: self.bigquery_table_publication(),
                    client: self.name(),
                    table: self.bigquery_table_name(),
                    values: self.value_mappings(1),
                }))
            }
            EmitterEntityKind::Postgres(PostgresEmitterEntity::Table) => {
                let client = self.name();
                let table = self.postgres_table_name();
                let values = self.value_mappings(1);
                let conflict_action = self.postgres_conflict_action(&values);
                EmitterEntity::Postgres(PostgresEmitter::Table(PostgresTableEmitter {
                    mode: self.postgres_table_publication(),
                    client,
                    table,
                    values,
                    conflict_action,
                }))
            }
            EmitterEntityKind::MySql(MySqlEmitterEntity::Table) => {
                EmitterEntity::MySql(MySqlEmitter::Table(MySqlTableEmitter {
                    mode: self.mysql_table_publication(),
                    client: self.name(),
                    table: self.mysql_table_name(),
                    values: self.value_mappings(1),
                    conflict_action: self.entropy.pick([
                        MySqlConflictAction::None,
                        MySqlConflictAction::DoNothing,
                        MySqlConflictAction::DoUpdate,
                    ]),
                }))
            }
            EmitterEntityKind::MongoDb(MongoDbEmitterEntity::Collection) => {
                let values = self.value_mappings(1);
                let conflict_action = self.mongodb_conflict_action(&values);
                EmitterEntity::MongoDb(MongoDbEmitter::Collection(MongoDbCollectionEmitter {
                    mode: self.mongodb_collection_publication(),
                    client: self.name(),
                    collection: self.mongodb_collection_name(),
                    values,
                    conflict_action,
                }))
            }
            EmitterEntityKind::Snowflake(SnowflakeEmitterEntity::Table) => {
                EmitterEntity::Snowflake(SnowflakeEmitter::Table(SnowflakeTableEmitter {
                    mode: self.snowflake_table_publication(),
                    client: self.name(),
                    table: self.snowflake_table_name(),
                    values: self.value_mappings(1),
                }))
            }
            EmitterEntityKind::Elasticsearch(ElasticsearchEmitterEntity::Index) => {
                let mut retry_policy = self.emitter_retry_policy();
                retry_policy.lost_in_flight = Some(self.entropy.pick([
                    LostInFlightAction::Resend,
                    LostInFlightAction::AssumeDelivered,
                    LostInFlightAction::Fail,
                ]));
                let index = self.entropy.pick(["readings", "iot-sensors_01", "série"]);
                EmitterEntity::Elasticsearch(ElasticsearchEmitter::Index(
                    ElasticsearchIndexEmitter {
                        client: self.name(),
                        index: ElasticsearchIndexName::try_from(index)
                            .verified("the generator supplies a concrete Elasticsearch index name"),
                        document_id: self
                            .entropy
                            .flag()
                            .then(|| ElasticsearchDocumentId::new(self.expression())),
                        mode: ElasticsearchIndexPublishingMode::Ack { retry_policy },
                        values: self.value_mappings(1),
                    },
                ))
            }
            EmitterEntityKind::Elasticsearch(ElasticsearchEmitterEntity::DataStream) => {
                let mut retry_policy = self.emitter_retry_policy();
                retry_policy.lost_in_flight = Some(self.entropy.pick([
                    LostInFlightAction::Resend,
                    LostInFlightAction::AssumeDelivered,
                    LostInFlightAction::Fail,
                ]));
                let stream = self
                    .entropy
                    .pick(["device-events", "logs-readings", "série-events"]);
                let mut values = self.value_mappings(0);
                let timestamp = ELASTICSEARCH_DATA_STREAM_TIMESTAMP.key;
                values.retain(|mapping| mapping.column != timestamp);
                values.insert(
                    0,
                    EmitterValueMapping {
                        column: timestamp.to_owned(),
                        expression: Expression::Conversion {
                            expression: Box::new(Expression::Literal(Literal::String(
                                "2026-12-27T18:00:00.000000001Z".to_owned(),
                            ))),
                            function: ConversionFunction::Parse,
                            target: Some(ParseAsType::Datetime),
                        },
                    },
                );
                EmitterEntity::Elasticsearch(ElasticsearchEmitter::DataStream(
                    ElasticsearchDataStreamEmitter {
                        client: self.name(),
                        stream: ElasticsearchDataStreamName::try_from(stream)
                            .verified("the generator supplies a literal Elasticsearch data stream"),
                        document_id: self
                            .entropy
                            .flag()
                            .then(|| ElasticsearchDocumentId::new(self.expression())),
                        mode: ElasticsearchDataStreamPublishingMode::Ack { retry_policy },
                        values,
                    },
                ))
            }
            EmitterEntityKind::Client(ClientEmitterEntity::Consumer) => {
                EmitterEntity::Client(ClientEmitter::Consumer(ClientConsumerEmitter {
                    mode: self.client_consumer_publication(),
                    schema: self.name(),
                }))
            }
            EmitterEntityKind::Iceberg(IcebergEmitterEntity::Table) => {
                EmitterEntity::Iceberg(IcebergEmitter::Table(IcebergTableEmitter {
                    mode: self.iceberg_table_publication(),
                    client: self.name(),
                    table: self.emitter_table_name(),
                    values: self.value_mappings(1),
                    location: self.string(),
                    namespace: self.iceberg_namespace(),
                    catalog: IcebergCatalog::Rest {
                        client: self.name(),
                    },
                    commit_each: self.duration(),
                    max_commit_size: self.payload_size_limit(),
                }))
            }
            EmitterEntityKind::Prometheus(PrometheusEmitterEntity::Exposition) => {
                let labels = if self.entropy.flag() {
                    self.prometheus_label_mappings(1)
                } else {
                    Vec::new()
                };
                EmitterEntity::Prometheus(PrometheusEmitter::Exposition(
                    PrometheusExpositionEmitter {
                        endpoint: self.name(),
                        metric: self.prometheus_exposition_metric(),
                        max_series: NonZeroU64::new(self.entropy.boundary_biased(1..=u64::MAX))
                            .verified("the range above starts at one"),
                        values: vec![EmitterValueMapping {
                            column: "value".to_owned(),
                            expression: self.expression(),
                        }],
                        labels,
                    },
                ))
            }
        }
    }

    /// A Prometheus exposition metric declaration: name, optional non-empty help, and kind.
    pub fn prometheus_exposition_metric(&mut self) -> PrometheusExpositionMetric {
        let help = if self.entropy.flag() {
            let mut text = self.string();
            if self.domain == Domain::Plexus && text.is_empty() {
                text.push('h');
            }
            Some(text)
        } else {
            None
        };
        let kind = match self.entropy.byte() % 3 {
            0 => PrometheusMetricKind::Counter,
            1 => PrometheusMetricKind::Gauge,
            _ => PrometheusMetricKind::Histogram {
                buckets: self.prometheus_histogram_buckets(),
            },
        };
        PrometheusExpositionMetric {
            name: self.prometheus_metric_name(),
            help,
            kind,
        }
    }

    /// One to six strictly increasing finite Prometheus histogram bucket upper bounds.
    pub fn prometheus_histogram_buckets(&mut self) -> PrometheusHistogramBuckets {
        let palette = [
            -10.0_f64, -0.5, 0.0, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
            100.0, 1e6,
        ];
        let count = (usize::from(self.entropy.byte()) % 6) + 1;
        let mut selected = BTreeSet::new();
        for _ in 0..count {
            let index = usize::from(self.entropy.byte()) % palette.len();
            selected.insert(index);
        }
        let bounds: Vec<f64> = selected.into_iter().map(|index| palette[index]).collect();
        PrometheusHistogramBuckets::parse(bounds)
            .assured("distinct palette indices yield strictly increasing finite bounds")
    }

    /// At least `minimum` Prometheus label mappings with valid, distinct label names.
    pub fn prometheus_label_mappings(&mut self, minimum: usize) -> Vec<EmitterValueMapping> {
        let count = self.bounded_count(minimum);
        let mut seen = BTreeSet::new();
        let mut mappings = Vec::with_capacity(count);
        for index in 0..count {
            let mut column = self.prometheus_label_name().as_str().to_owned();
            if !seen.insert(column.clone()) {
                let mut suffix = index;
                loop {
                    let candidate = format!("label_{suffix}");
                    if seen.insert(candidate.clone()) {
                        column = candidate;
                        break;
                    }
                    suffix += 1;
                }
            }
            mappings.push(EmitterValueMapping {
                column,
                expression: self.expression(),
            });
        }
        mappings
    }

    /// An OTEL emitter of the requested entity, with a mapping of the closed names it declares.
    fn otel_emitter(&mut self, entity: OtelEmitterEntity) -> EmitterEntity {
        let kind = EmitterEntityKind::Otel(entity);
        match entity {
            OtelEmitterEntity::Logs => {
                let fields = defined_names(ConnectorKind::Otel)
                    .values_for(kind)
                    .assured("OTEL LOGS declares its closed VALUES")
                    .shapes[0]
                    .fields;
                EmitterEntity::from(OtelLogsEmitter {
                    mode: self.otel_logs_publication(),
                    client: self.name(),
                    mappings: self.otel_mappings(fields, false),
                })
            }
            OtelEmitterEntity::Traces => {
                let fields = defined_names(ConnectorKind::Otel)
                    .values_for(kind)
                    .assured("OTEL TRACES declares its closed VALUES")
                    .shapes[0]
                    .fields;
                EmitterEntity::from(OtelTracesEmitter {
                    mode: self.otel_traces_publication(),
                    client: self.name(),
                    mappings: self.otel_mappings(fields, false),
                })
            }
            OtelEmitterEntity::Metrics => {
                let metric = self.otel_metric();
                let shapes = defined_names(ConnectorKind::Otel)
                    .values_for(kind)
                    .assured("OTEL METRICS declares its closed VALUES")
                    .shapes;
                let fields = match metric.kind {
                    OtelMetricKind::Gauge | OtelMetricKind::Sum { .. } => shapes[0].fields,
                    OtelMetricKind::Histogram { .. } => shapes[1].fields,
                };
                let mappings = self.otel_mappings(fields, metric.kind.is_delta());
                EmitterEntity::from(OtelMetricsEmitter {
                    mode: self.otel_metrics_publication(),
                    client: self.name(),
                    metric,
                    mappings,
                })
            }
        }
    }

    /// The mappings every OTEL signal shares, with an optional instrumentation scope.
    fn otel_mappings(&mut self, fields: &[ClosedValueField], delta: bool) -> OtelMappings {
        let mut values = Vec::new();
        for field in fields {
            if field.presence.is_required(delta) || self.entropy.flag() {
                values.push(EmitterValueMapping {
                    column: field.key.to_owned(),
                    expression: self.expression(),
                });
            }
        }
        let attributes = self.value_mappings(0);
        let resource = self.literal_mappings();
        let scope = if self.entropy.flag() {
            let name = self.string();
            let version = if self.entropy.flag() {
                Some(self.string())
            } else {
                None
            };
            Some(OtelScope { name, version })
        } else {
            None
        };
        OtelMappings {
            values,
            attributes,
            resource,
            scope,
        }
    }

    fn otel_metric(&mut self) -> OtelMetric {
        let temporality = self.entropy.pick([
            OtelAggregationTemporality::Delta,
            OtelAggregationTemporality::Cumulative,
        ]);
        let kind = match self.entropy.byte() % 3 {
            0 => OtelMetricKind::Gauge,
            1 => OtelMetricKind::Sum {
                monotonic: self.entropy.flag(),
                temporality,
            },
            _ => OtelMetricKind::Histogram { temporality },
        };
        OtelMetric {
            name: self.string(),
            unit: self.string(),
            description: if self.entropy.flag() {
                Some(self.string())
            } else {
                None
            },
            kind,
        }
    }

    /// At least `minimum` columns written from expressions, in written order.
    fn value_mappings(&mut self, minimum: usize) -> Vec<EmitterValueMapping> {
        let count = self.bounded_count(minimum);
        let mut mappings = Vec::with_capacity(count);
        for _ in 0..count {
            mappings.push(EmitterValueMapping {
                column: self.string(),
                expression: self.expression(),
            });
        }
        mappings
    }

    /// OpenTelemetry resource attributes, whose values are constant for the whole stream and so
    /// are written as literals.
    fn literal_mappings(&mut self) -> Vec<EmitterValueMapping> {
        let count = self.entropy.count(ITEMS);
        let mut mappings = Vec::with_capacity(count);
        for _ in 0..count {
            mappings.push(EmitterValueMapping {
                column: self.string(),
                expression: Expression::Literal(self.literal()),
            });
        }
        mappings
    }

    fn bounded_count(&mut self, minimum: usize) -> usize {
        let extra = ITEMS
            .checked_sub(minimum)
            .assured("a list's minimum is within its bound");
        minimum
            .checked_add(self.entropy.count(extra))
            .verified("the extra count is at most the bound minus the minimum")
    }

    /// A MongoDB conflict action. MongoDB identifies a conflicting document by fields the emitter
    /// writes, so a target names only columns the VALUES map declares, and an update leaves at
    /// least one mapped column outside the target to write.
    fn mongodb_conflict_action(&mut self, values: &[EmitterValueMapping]) -> MongoDbConflictAction {
        let mut seen = BTreeSet::new();
        let mut columns = Vec::new();
        for mapping in values {
            if seen.insert(mapping.column.clone()) {
                columns.push(mapping.column.clone());
            }
        }
        let first = columns
            .first()
            .cloned()
            .assured("the VALUES map declares at least one column");
        match self.entropy.byte() % 3 {
            0 => MongoDbConflictAction::None,
            1 => {
                let mut target = vec![first];
                for column in columns.into_iter().skip(1) {
                    if self.entropy.flag() {
                        target.push(column);
                    }
                }
                MongoDbConflictAction::DoNothing { target }
            }
            _ if columns.len() < 2 => MongoDbConflictAction::DoNothing {
                target: vec![first],
            },
            _ => {
                // The target takes a prefix of the mapped columns that leaves the last one out.
                let most = columns
                    .len()
                    .checked_sub(1)
                    .verified("the arm above required at least two columns");
                let taken = self.entropy.positive_count(
                    NonZeroUsize::new(most).verified("the arm above required at least two columns"),
                );
                let target = columns.into_iter().take(taken).collect();
                MongoDbConflictAction::DoUpdate { target }
            }
        }
    }

    /// A Postgres conflict action. `DO NOTHING` may name no conflict target; `DO UPDATE` needs the
    /// one it updates.
    ///
    /// Plexus names every target column and reads a `DO UPDATE` only while a mapped column stays
    /// outside its target to be updated, so there the target leaves the first mapped column out.
    /// The vocabulary holds any target.
    fn postgres_conflict_action(
        &mut self,
        values: &[EmitterValueMapping],
    ) -> PostgresConflictAction {
        match self.entropy.byte() % 3 {
            0 => PostgresConflictAction::None,
            1 => {
                let mut target = self.conflict_target(0);
                if self.domain == Domain::Plexus {
                    target.retain(|column| !column.is_empty());
                }
                PostgresConflictAction::DoNothing { target }
            }
            _ => {
                let mut target = self.conflict_target(1);
                if self.domain == Domain::Plexus {
                    let updated = &values
                        .first()
                        .assured("the VALUES map declares at least one column")
                        .column;
                    target.retain(|column| !column.is_empty() && column != updated);
                    if target.is_empty() {
                        target.push(format!("{updated}_key"));
                    }
                }
                PostgresConflictAction::DoUpdate { target }
            }
        }
    }

    /// At least `minimum` conflict target columns, each any string.
    fn conflict_target(&mut self, minimum: usize) -> Vec<String> {
        let count = self.bounded_count(minimum);
        let mut target = Vec::with_capacity(count);
        for _ in 0..count {
            target.push(self.string());
        }
        target
    }

    /// A quality of service a statement pairs with `mode`: QoS 0 beside `NO ACK`, and QoS 1 or 2
    /// beside `ACK`, so every pairing the declaration admits is generated and none it refuses.
    fn mqtt_publication_qos(&mut self, mode: &MqttTopicPublishingMode) -> MqttQos {
        match mode {
            MqttTopicPublishingMode::NoAck { .. } => MqttQos::Qos0,
            MqttTopicPublishingMode::Ack { .. } => {
                self.entropy.pick([MqttQos::Qos1, MqttQos::Qos2])
            }
        }
    }
}

/// Each entity's publishing policies, one picked per draw. A policy whose mode the entity declares
/// can break a transfer partway always draws an action when every transport requires it. A client
/// whose transport can avoid partial transfers can still draw no clause.
macro_rules! publication_generators {
    ($($method:ident($arbitrary:ident) -> $Mode:ident for $Entity:ident = [$($policy:expr),+ $(,)?];)+) => {
        impl Arbitrary<'_> {
            $(fn $method(&mut self) -> $Mode {
                let $arbitrary = self;
                let policies = [$($policy,)+];
                let mut policy = $arbitrary.entropy.pick(policies);
                let declaration = <$Entity as EmitterDeclaration>::CAPABILITIES.lost_in_flight;
                if let LostInFlightDeclaration::Partial(partial) = declaration
                    && policy
                        .publishing()
                        .kind()
                        .is_some_and(|kind| partial.modes.contains(&kind))
                {
                    let action = match partial.transports {
                        LostInFlightTransports::Any => {
                            Some($arbitrary.entropy.pick(LostInFlightAction::ALL))
                        }
                        LostInFlightTransports::Choice { .. } => $arbitrary.lost_in_flight(),
                    };
                    policy.retry_policy_mut().lost_in_flight = action;
                }
                policy
            })+
        }
    };
}
publication_generators! {
    client_consumer_publication(arbitrary) -> ClientConsumerPublishingMode for ClientConsumerEmitter = [ClientConsumerPublishingMode::Ack { window: arbitrary.ack_window(), ack_timeout: arbitrary.duration(), retry_policy: arbitrary.emitter_retry_policy() }];
    http_request_publication(arbitrary) -> HttpRequestPublishingMode for HttpRequestEmitter = [HttpRequestPublishingMode::Ack { retry_policy: arbitrary.emitter_retry_policy() }];
    kafka_topic_publication(arbitrary) -> KafkaTopicPublishingMode for KafkaTopicEmitter = [KafkaTopicPublishingMode::NoAck { retry_policy: arbitrary.emitter_retry_policy() }, KafkaTopicPublishingMode::Ack { window: arbitrary.ack_window(), ack_timeout: arbitrary.duration(), retry_policy: arbitrary.emitter_retry_policy() }];
    pulsar_topic_publication(arbitrary) -> PulsarTopicPublishingMode for PulsarTopicEmitter = [PulsarTopicPublishingMode::NoAck { retry_policy: arbitrary.emitter_retry_policy() }, PulsarTopicPublishingMode::Ack { window: arbitrary.ack_window(), ack_timeout: arbitrary.duration(), retry_policy: arbitrary.emitter_retry_policy() }];
    rabbitmq_queue_publication(arbitrary) -> RabbitMqQueuePublishingMode for RabbitMqQueueEmitter = [RabbitMqQueuePublishingMode::NoAck { retry_policy: arbitrary.emitter_retry_policy() }, RabbitMqQueuePublishingMode::Ack { window: arbitrary.ack_window(), ack_timeout: arbitrary.duration(), retry_policy: arbitrary.emitter_retry_policy() }];
    rabbitmq_exchange_publication(arbitrary) -> RabbitMqExchangePublishingMode for RabbitMqExchangeEmitter = [RabbitMqExchangePublishingMode::NoAck { retry_policy: arbitrary.emitter_retry_policy() }, RabbitMqExchangePublishingMode::Ack { window: arbitrary.ack_window(), ack_timeout: arbitrary.duration(), retry_policy: arbitrary.emitter_retry_policy() }];
    redis_pubsub_publication(arbitrary) -> RedisPubSubPublishingMode for RedisPubSubEmitter = [RedisPubSubPublishingMode::NoAck { retry_policy: arbitrary.emitter_retry_policy() }];
    mqtt_topic_publication(arbitrary) -> MqttTopicPublishingMode for MqttTopicEmitter = [MqttTopicPublishingMode::NoAck { retry_policy: arbitrary.emitter_retry_policy() }, MqttTopicPublishingMode::Ack { window: arbitrary.ack_window(), ack_timeout: arbitrary.duration(), retry_policy: arbitrary.emitter_retry_policy() }];
    nats_subject_publication(arbitrary) -> NatsSubjectPublishingMode for NatsSubjectEmitter = [NatsSubjectPublishingMode::NoAck { retry_policy: arbitrary.emitter_retry_policy() }];
    nats_stream_publication(arbitrary) -> NatsStreamPublishingMode for NatsStreamEmitter = [NatsStreamPublishingMode::Ack { window: arbitrary.ack_window(), ack_timeout: arbitrary.duration(), retry_policy: arbitrary.emitter_retry_policy() }];
    zeromq_push_publication(arbitrary) -> ZeroMqPushPublishingMode for ZeroMqPushEmitter = [ZeroMqPushPublishingMode::NoAck { retry_policy: arbitrary.emitter_retry_policy() }];
    sqs_queue_publication(arbitrary) -> SqsQueuePublishingMode for SqsQueueEmitter = [SqsQueuePublishingMode::Ack { retry_policy: arbitrary.emitter_retry_policy() }];
    sentry_event_publication(arbitrary) -> SentryEventPublishingMode for SentryEventEmitter = [SentryEventPublishingMode::Ack { retry_policy: arbitrary.emitter_retry_policy() }];
    syslog_collector_publication(arbitrary) -> SyslogCollectorPublishingMode for SyslogCollectorEmitter = [SyslogCollectorPublishingMode::NoAck { retry_policy: arbitrary.emitter_retry_policy() }];
    otel_logs_publication(arbitrary) -> OtelLogsPublishingMode for OtelLogsEmitter = [OtelLogsPublishingMode::Ack { retry_policy: arbitrary.emitter_retry_policy() }];
    otel_traces_publication(arbitrary) -> OtelTracesPublishingMode for OtelTracesEmitter = [OtelTracesPublishingMode::Ack { retry_policy: arbitrary.emitter_retry_policy() }];
    otel_metrics_publication(arbitrary) -> OtelMetricsPublishingMode for OtelMetricsEmitter = [OtelMetricsPublishingMode::Ack { retry_policy: arbitrary.emitter_retry_policy() }];
    clickhouse_table_publication(arbitrary) -> ClickHouseTablePublishingMode for ClickHouseTableEmitter = [ClickHouseTablePublishingMode::Ack { retry_policy: arbitrary.emitter_retry_policy() }];
    bigquery_table_publication(arbitrary) -> BigQueryTablePublishingMode for BigQueryTableEmitter = [BigQueryTablePublishingMode::Ack { retry_policy: arbitrary.emitter_retry_policy() }];
    postgres_table_publication(arbitrary) -> PostgresTablePublishingMode for PostgresTableEmitter = [PostgresTablePublishingMode::Ack { retry_policy: arbitrary.emitter_retry_policy() }];
    mysql_table_publication(arbitrary) -> MySqlTablePublishingMode for MySqlTableEmitter = [MySqlTablePublishingMode::Ack { retry_policy: arbitrary.emitter_retry_policy() }];
    mongodb_collection_publication(arbitrary) -> MongoDbCollectionPublishingMode for MongoDbCollectionEmitter = [MongoDbCollectionPublishingMode::Ack { retry_policy: arbitrary.emitter_retry_policy() }];
    snowflake_table_publication(arbitrary) -> SnowflakeTablePublishingMode for SnowflakeTableEmitter = [SnowflakeTablePublishingMode::Ack { retry_policy: arbitrary.emitter_retry_policy() }];
    iceberg_table_publication(arbitrary) -> IcebergTablePublishingMode for IcebergTableEmitter = [IcebergTablePublishingMode::Ack { retry_policy: arbitrary.emitter_retry_policy() }];
}
