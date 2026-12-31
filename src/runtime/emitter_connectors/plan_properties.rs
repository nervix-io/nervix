//! Generated evidence for the vocabulary values converted at emitter composition.
//!
//! Layer: harness.
//! - **Owns.** Reading the connector plan's values back into the vocabulary that declared them.
//! - **Depends on.** The bounded vocabulary generator and the production connector conversions.
//! - **Must not know.** Live connectors or how the node schedules and admits a publish.

use nervix_arbitrary::{Arbitrary, Domain};
use nervix_connector::{
    BrokerPublishingMode, ParsedRetryPolicy, ResolvedClientConfig, RowRequestEmitter,
};
use nervix_connector_mongodb::MongoDbConflictAction as MongoAction;
use nervix_connector_mqtt::MqttPublishingMode;
use nervix_connector_mysql::MySqlConflictAction as MySqlAction;
use nervix_connector_otel::{
    OtelAggregationTemporality, OtelExportConfig, OtelLiteral, OtelMetric, OtelMetricKind,
};
use nervix_connector_postgres::{PostgresConflictAction as PgAction, PostgresTableEmitterConfig};
use nervix_models::{
    BatchMessageLimit, EmitterBatchPolicy, EmitterValueMapping,
    OtelAggregationTemporality as DeclaredTemporality, OtelMetricKind as DeclaredKind, ParseAsType,
};

use super::{
    super::*,
    broker_publication_properties::{Acknowledgement, BrokerCase, CASE_BYTES},
    composition::{
        EmitterComposition, EmitterInput, EmitterUnit, MappedEmitter, MappedRowRequests, MappedRows,
    },
};
use crate::runtime::test_fixtures::{emitter_context, expression, named, test_schema};

const CASES: usize = 256;

fn client(case: &BrokerCase) -> EmitterClientSpec {
    EmitterClientSpec {
        name: named("publisher"),
        config: ResolvedClientConfig {
            entries: case.config.clone(),
            mounts: None,
        },
    }
}

#[test]
fn bolero_rabbitmq_emitter_plan() {
    bolero::check!()
        .with_iterations(CASES)
        .with_max_len(CASE_BYTES)
        .for_each(|input| {
            let mut generator = Arbitrary::new(input, Domain::Vocabulary);
            let case = BrokerCase::read(&mut generator);
            let queue: nervix_models::RabbitMqQueueName = generator.rabbitmq_queue_name();
            let exchange: nervix_models::RabbitMqExchangeName = generator.rabbitmq_exchange_name();
            let expected_ack = case.declares((), false).acknowledgement;

            let queue_config = RabbitMqQueueEmitterPlan {
                client: client(&case),
                queue: queue.clone(),
                publication: case.publication(),
                batch: None,
            }
            .connector_config();
            assert_eq!(queue_config.config, case.config);
            assert_eq!(queue_config.queue, queue);
            assert_eq!(Acknowledgement::read_back(queue_config.mode), expected_ack);

            let exchange_config = RabbitMqExchangeEmitterPlan {
                client: client(&case),
                exchange: exchange.clone(),
                publication: case.publication(),
                batch: None,
            }
            .connector_config();
            assert_eq!(exchange_config.config, case.config);
            assert_eq!(exchange_config.exchange, exchange);
            assert_eq!(
                Acknowledgement::read_back(exchange_config.mode),
                expected_ack
            );
        });
}

#[test]
fn bolero_mqtt_publication_plan() {
    bolero::check!()
        .with_iterations(CASES)
        .with_max_len(CASE_BYTES)
        .for_each(|input| {
            let mut generator = Arbitrary::new(input, Domain::Vocabulary);
            let mut case = BrokerCase::read(&mut generator);
            case.acknowledged = true;
            let expected = case.declares((), false).acknowledgement;
            let confirmation = case.confirmation();
            assert!(matches!(
                MqttPublication::Qos0.connector_mode(),
                MqttPublishingMode::Qos0
            ));
            let MqttPublishingMode::Qos1(ack) =
                MqttPublication::Qos1(confirmation).connector_mode()
            else {
                panic!("QoS 1 must keep its confirmed delivery plan");
            };
            assert_eq!(
                Acknowledgement::read_back(BrokerPublishingMode::Ack(ack)),
                expected
            );
            let MqttPublishingMode::Qos2(ack) =
                MqttPublication::Qos2(confirmation).connector_mode()
            else {
                panic!("QoS 2 must keep its confirmed delivery plan");
            };
            assert_eq!(
                Acknowledgement::read_back(BrokerPublishingMode::Ack(ack)),
                expected
            );
        });
}

#[test]
fn bolero_nats_stream_emitter_plan() {
    bolero::check!()
        .with_iterations(CASES)
        .with_max_len(CASE_BYTES)
        .for_each(|input| {
            let mut generator = Arbitrary::new(input, Domain::Vocabulary);
            let mut case = BrokerCase::read(&mut generator);
            case.acknowledged = true;
            let stream = generator.nats_stream_name();
            let subject = generator.nats_publication_subject_name();
            let retry = ParsedRetryPolicy {
                backoff: Duration::from_millis(10),
                max_backoff: case.confirmation().timeout.max(Duration::from_millis(10)),
            };
            let opened = NatsStreamEmitterPlan {
                client: client(&case),
                stream: stream.clone(),
                subject: subject.clone(),
                confirmation: case.confirmation(),
                batch: None,
            }
            .connector_config(retry);
            assert_eq!(opened.config, case.config);
            assert_eq!(opened.stream, stream);
            assert_eq!(opened.subject, subject);
            assert_eq!(opened.retry_policy, retry);
            assert_eq!(
                Acknowledgement::read_back(BrokerPublishingMode::Ack(opened.confirmation)),
                case.declares((), false).acknowledgement,
            );
        });
}

#[test]
fn bolero_sqs_queue_plans() {
    bolero::check!()
        .with_iterations(CASES)
        .with_max_len(CASE_BYTES)
        .for_each(|input| {
            let mut generator = Arbitrary::new(input, Domain::Vocabulary);
            let queue = generator.sqs_queue_name();
            let entries = generator.config_entries();
            let config = ResolvedClientConfig {
                entries: entries.clone(),
                mounts: None,
            };

            let ingestor =
                SqsQueueIngestorStartPlan::connector_config(queue.clone(), config.clone());
            assert_eq!(ingestor.queue, queue);
            assert_eq!(ingestor.config, entries);

            for send in [
                nervix_models::SqsSend::Single,
                nervix_models::SqsSend::Batch,
            ] {
                let emitter = SqsQueueEmitterPlan {
                    client: EmitterClientSpec {
                        name: named("publisher"),
                        config: config.clone(),
                    },
                    queue: queue.clone(),
                    send,
                    batch: None,
                }
                .connector_config();
                assert_eq!(emitter.queue, queue);
                assert_eq!(emitter.config, entries);
                assert_eq!(emitter.send, send);
            }
        });
}

#[test]
fn bolero_clickhouse_table_emitter_plan() {
    // The mapping is the host's and never reaches the connector's plan, so one lowered column
    // serves every case.
    let emitter: nervix_models::EmitterName = named("warehouse_rows");
    let mapping = MappedValuesPlan::decide(
        &emitter,
        &crate::emitter_start_plan::EmitterPlanLabel::new(nervix_models::ConnectorKind::ClickHouse),
        &[nervix_models::EmitterValueMapping {
            column: "id".to_string(),
            expression: nervix_plexus::parse_expression("input.id")
                .expect("input.id is a valid expression"),
        }],
        None,
    )
    .expect("one mapped column lowers");
    bolero::check!()
        .with_iterations(CASES)
        .with_max_len(CASE_BYTES)
        .for_each(|input| {
            let mut generator = Arbitrary::new(input, Domain::Vocabulary);
            let entries = generator.config_entries();
            let table = generator.clickhouse_table_name();
            let batch = generator.batch_policy();
            let opened = ClickHouseTableEmitterPlan {
                max_requests: None,
                client: EmitterClientSpec {
                    name: named("warehouse"),
                    config: ResolvedClientConfig {
                        entries: entries.clone(),
                        mounts: None,
                    },
                },
                table: table.clone(),
                mapping: mapping.clone(),
                batch,
            }
            .connector_config();
            assert_eq!(opened.config, entries);
            assert_eq!(opened.table, table);
            assert_eq!(opened.batch, batch);
        });
}

#[test]
fn bolero_bigquery_table_emitter_plan() {
    let emitter: nervix_models::EmitterName = named("bigquery_rows");
    let mapping = MappedValuesPlan::decide(
        &emitter,
        &crate::emitter_start_plan::EmitterPlanLabel::new(nervix_models::ConnectorKind::BigQuery),
        &[nervix_models::EmitterValueMapping {
            column: "id".to_string(),
            expression: nervix_plexus::parse_expression("input.id")
                .expect("input.id is a valid expression"),
        }],
        None,
    )
    .expect("one mapped column lowers");
    let mapped_schema = nervix_primitives::sync::StdArc::new(arrow_schema::Schema::new(vec![
        arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false),
    ]));
    bolero::check!()
        .with_iterations(CASES)
        .with_max_len(CASE_BYTES)
        .for_each(|input| {
            let mut generator = Arbitrary::new(input, Domain::Vocabulary);
            let entries = generator.config_entries();
            let table = generator.bigquery_table_name();
            let batch = generator.batch_policy();
            let max_requests = generator.client_request_count();
            let opened = BigQueryTableEmitterPlan {
                max_requests,
                client: EmitterClientSpec {
                    name: named("bigquery_writer"),
                    config: ResolvedClientConfig {
                        entries: entries.clone(),
                        mounts: None,
                    },
                },
                table: table.clone(),
                mapping: mapping.clone(),
                batch,
            }
            .connector_config(mapped_schema.clone());
            assert_eq!(opened.config, entries);
            assert_eq!(opened.table, table);
            assert_eq!(opened.batch, batch);
            assert_eq!(opened.target_columns, vec!["id".to_string()]);
        });
}

#[test]
fn bolero_elasticsearch_data_stream_emitter_plan() {
    use nervix_models::{
        ConnectorKind, ELASTICSEARCH_DATA_STREAM_TIMESTAMP, ELASTICSEARCH_DOCUMENT_ID,
        ElasticsearchDataStreamName,
    };

    let emitter = named("save_events");
    let schema = test_schema(&[
        ("observed_at", ParseAsType::Datetime),
        ("reading", ParseAsType::I64),
        ("id", ParseAsType::String),
    ]);
    let source = schema.arrow_schema();
    bolero::check!()
        .with_iterations(CASES)
        .with_max_len(CASE_BYTES)
        .for_each(|input| {
            let mut generator = Arbitrary::new(input, Domain::Vocabulary);
            let entries = generator.config_entries();
            let batch = generator.batch_policy();
            let name = generator
                .entropy()
                .pick(["device-events", "readings", "série-events"]);
            let timestamp = ELASTICSEARCH_DATA_STREAM_TIMESTAMP.key;
            let mut fields = vec![(timestamp, "observed_at"), ("reading", "reading")];
            if generator.entropy().flag() {
                fields.reverse();
            }
            let document_id = generator.entropy().flag();
            if document_id {
                fields.push((ELASTICSEARCH_DOCUMENT_ID, "id"));
            }
            let mappings: Vec<_> = fields
                .iter()
                .map(|(target, origin)| EmitterValueMapping {
                    column: (*target).to_owned(),
                    expression: expression(&format!("input.{origin}")),
                })
                .collect();
            let connector = ElasticsearchDataStreamEmitterPlan {
                max_requests: std::num::NonZeroU32::MIN,
                client: EmitterClientSpec {
                    name: named("readings_writer"),
                    config: ResolvedClientConfig {
                        entries: entries.clone(),
                        mounts: None,
                    },
                },
                stream: ElasticsearchDataStreamName::parse(name)
                    .assured("the generator names exact streams"),
                mapping: MappedValuesPlan::decide(
                    &emitter,
                    &crate::emitter_start_plan::EmitterPlanLabel::new(ConnectorKind::Elasticsearch),
                    &mappings,
                    None,
                )
                .assured("the fixture's exact mappings lower"),
                batch,
                document_id,
            };
            let plan = super::tests::plan(EmitterConnectorPlan::Elasticsearch(
                ElasticsearchEmitterPlan::DataStream(connector),
            ));
            let context = emitter_context();
            let unit = EmitterUnit {
                plan: &plan,
                context: &context,
                input_schema: &schema,
                output_schema: &schema,
                codec: None,
            };
            let EmitterConnectorPlan::Elasticsearch(ElasticsearchEmitterPlan::DataStream(
                connector,
            )) = &plan.connector
            else {
                panic!("the plan identifies a data stream");
            };
            let mapped = MappedRows::prepare(connector, &unit)
                .assured("composition compiles the projected values");
            let opened = connector
                .connector_plan(&unit, &mapped)
                .assured("the stream opens with these values");
            assert_eq!(opened.stream.as_str(), name);
            assert_eq!(opened.client.entries, entries);
            assert!(opened.client.mounts.is_none());
            assert_eq!(opened.document_id, document_id);
            assert_eq!(opened.batch, batch);
            assert_eq!(opened.projection.fields().len(), fields.len());
            for (field, (target, origin)) in opened.projection.fields().iter().zip(fields) {
                let origin_type = source
                    .field_with_name(origin)
                    .assured("the source field is declared");
                assert_eq!(field.name(), target);
                assert_eq!(field.data_type(), origin_type.data_type());
                assert!(
                    field.is_nullable(),
                    "failed mappings have a null batch slot"
                );
            }
            for field in mapped.projection.value_schema().fields() {
                assert!(
                    !field.is_nullable(),
                    "successfully mapped values are required"
                );
            }
        });
}

#[test]
fn bolero_snowflake_table_emitter_plan() {
    // The lowered mapping is the host's: the connector is told only the type of every column.
    let emitter: nervix_models::EmitterName = named("archive_readings");
    let mapping = MappedValuesPlan::decide(
        &emitter,
        &crate::emitter_start_plan::EmitterPlanLabel::new(nervix_models::ConnectorKind::Snowflake),
        &[EmitterValueMapping {
            column: "Id".to_string(),
            expression: expression("input.id"),
        }],
        None,
    )
    .expect("one mapped column lowers");
    let mapped: arrow_schema::SchemaRef =
        arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "Id",
            arrow_schema::DataType::Int64,
            true,
        )])
        .into();
    bolero::check!()
        .with_iterations(CASES)
        .with_max_len(CASE_BYTES)
        .for_each(|input| {
            let mut generator = Arbitrary::new(input, Domain::Vocabulary);
            let entries = generator.config_entries();
            let table = generator.snowflake_table_name();
            let batch = generator.batch_policy();
            let opened = SnowflakeTableEmitterPlan {
                max_requests: std::num::NonZeroU32::MIN,
                client: EmitterClientSpec {
                    name: named("readings_writer"),
                    config: ResolvedClientConfig {
                        entries: entries.clone(),
                        mounts: None,
                    },
                },
                table: table.clone(),
                mapping: mapping.clone(),
                batch,
            }
            .connector_config(mapped.clone());
            assert_eq!(opened.config, entries);
            assert_eq!(opened.table, table);
            assert_eq!(opened.mapped, mapped);
            assert_eq!(opened.batch, batch);
        });
}

#[test]
fn bolero_iceberg_commit_plan() {
    bolero::check!()
        .with_iterations(CASES)
        .with_max_len(CASE_BYTES)
        .for_each(|input| {
            let mut generator = Arbitrary::new(input, Domain::Vocabulary);
            let committed_size = generator.positive_u64();
            let case = BrokerCase::read(&mut generator);
            let plan = IcebergCommitPlan {
                interval: case.confirmation().timeout,
                max_size: committed_size,
            };
            let connector = plan.connector_policy();
            let read_back = IcebergCommitPlan {
                interval: connector.interval,
                max_size: NonZeroU64::new(connector.max_size)
                    .assured("the plan's limit is a positive whole byte count"),
            };
            assert_eq!(read_back, plan);
        });
}

fn conflict_targets(generator: &mut Arbitrary<'_>) -> Vec<String> {
    let count = generator.entropy().byte() % 4;
    (0..=count)
        .map(|index| format!("key_{index}_{}", generator.entropy().byte()))
        .collect()
}

#[test]
fn bolero_postgres_conflict_plan() {
    use nervix_models::{
        BatchMessageLimit, ByteSizeUnit, ClientPoolBounds, ConnectorKind, EmitterBatchPolicy,
        EmitterValueMapping, POSTGRES_MESSAGE_SIZE_MAXIMUM, PayloadSizeLimit,
        PostgresConflictAction as Declared,
    };

    let client = EmitterClientSpec {
        name: named("postgres_pool"),
        config: ResolvedClientConfig {
            entries: Vec::new(),
            mounts: None,
        },
    };
    let pool = ClientPoolBounds::new(0, std::num::NonZeroU32::MIN)
        .assured("the minimum fits the declared pool");
    let mapping = MappedValuesPlan::decide(
        &named("writer"),
        &crate::emitter_start_plan::EmitterPlanLabel::new(ConnectorKind::Postgres),
        &[EmitterValueMapping {
            column: "value".to_string(),
            expression: crate::runtime::test_fixtures::expression("input.value"),
        }],
        None,
    )
    .assured("the Postgres values mapping has one column");

    bolero::check!()
        .with_iterations(CASES)
        .with_max_len(CASE_BYTES)
        .for_each(|input| {
            let mut generator = Arbitrary::new(input, Domain::Vocabulary);
            let targets = conflict_targets(&mut generator);
            let entropy = generator.entropy();
            let messages = entropy.boundary_biased(1..=u64::from(BatchMessageLimit::MAX));
            let unit = entropy.pick([
                ByteSizeUnit::B,
                ByteSizeUnit::KB,
                ByteSizeUnit::KiB,
                ByteSizeUnit::MB,
                ByteSizeUnit::MiB,
                ByteSizeUnit::GB,
            ]);
            let maximum = POSTGRES_MESSAGE_SIZE_MAXIMUM.bytes().get() / unit.bytes();
            let count = NonZeroU64::new(entropy.boundary_biased(1..=maximum))
                .assured("the generated size is positive");
            let batch = EmitterBatchPolicy {
                max_messages: BatchMessageLimit::try_from(messages)
                    .assured("the generating range is the supported message limit"),
                max_size: PayloadSizeLimit::new(count, unit)
                    .assured("whole units within the Postgres message limit fit in bytes"),
            };
            let table = generator.postgres_table_name();
            for policy in [
                Declared::None,
                Declared::DoNothing { target: Vec::new() },
                Declared::DoNothing {
                    target: targets.clone(),
                },
                Declared::DoUpdate { target: targets },
            ] {
                let PostgresTableEmitterConfig {
                    table: opened_table,
                    columns: opened_columns,
                    decimals,
                    conflict_action,
                    batch: opened_batch,
                } = PostgresTableEmitterPlan {
                    client: client.clone(),
                    pool,
                    table: table.clone(),
                    mapping: mapping.clone(),
                    conflict_action: policy.clone(),
                    batch,
                }
                .connector_config(Vec::new());
                assert_eq!(opened_table, table);
                assert_eq!(opened_columns, mapping.columns);
                assert!(decimals.is_empty());
                assert_eq!(opened_batch, batch);
                let read_back = match conflict_action {
                    PgAction::None => Declared::None,
                    PgAction::DoNothing { target } => Declared::DoNothing { target },
                    PgAction::DoUpdate { target } => Declared::DoUpdate { target },
                };
                assert_eq!(read_back, policy);
            }
        });
}

#[test]
fn bolero_mongodb_conflict_plan() {
    use nervix_models::MongoDbConflictAction as Declared;
    bolero::check!()
        .with_iterations(CASES)
        .with_max_len(CASE_BYTES)
        .for_each(|input| {
            let mut generator = Arbitrary::new(input, Domain::Vocabulary);
            let targets = conflict_targets(&mut generator);
            for policy in [
                Declared::None,
                Declared::DoNothing {
                    target: targets.clone(),
                },
                Declared::DoUpdate { target: targets },
            ] {
                let read_back =
                    match MongoDbCollectionEmitterPlan::connector_conflict_action(&policy) {
                        MongoAction::None => Declared::None,
                        MongoAction::DoNothing { target } => Declared::DoNothing { target },
                        MongoAction::DoUpdate { target } => Declared::DoUpdate { target },
                    };
                assert_eq!(read_back, policy);
            }
        });
}

#[test]
fn bolero_mysql_conflict_plan() {
    use std::num::NonZeroU32;

    use nervix_connector_mysql::MySqlTableEmitterConfig;
    use nervix_models::{
        BatchMessageLimit, ClientPoolBounds, EmitterBatchPolicy, EmitterValueMapping,
        MySqlConflictAction as Declared,
    };

    let mapping = MappedValuesPlan::decide(
        &named("output"),
        &crate::emitter_start_plan::EmitterPlanLabel::new(nervix_models::ConnectorKind::MySql),
        &[EmitterValueMapping {
            column: "value".to_string(),
            expression: crate::runtime::test_fixtures::expression("input.value"),
        }],
        None,
    )
    .assured("the fixed MySQL value mapping lowers");
    let pool = ClientPoolBounds::new(0, NonZeroU32::MIN)
        .assured("the fixed pool has a positive maximum and an ordered minimum");
    let client = EmitterClientSpec {
        name: named("database"),
        config: ResolvedClientConfig {
            entries: Vec::new(),
            mounts: None,
        },
    };
    bolero::check!()
        .with_iterations(CASES)
        .with_max_len(CASE_BYTES)
        .for_each(|input| {
            let mut generator = Arbitrary::new(input, Domain::Vocabulary);
            let table = generator.mysql_table_name();
            let messages = generator
                .entropy()
                .boundary_biased(1..=u64::from(BatchMessageLimit::MAX));
            let batch = EmitterBatchPolicy {
                max_messages: BatchMessageLimit::try_from(messages)
                    .assured("the generated message count is inside the batch limit's range"),
                max_size: generator.payload_size_limit(),
            };
            for policy in [Declared::None, Declared::DoNothing, Declared::DoUpdate] {
                let plan = MySqlTableEmitterPlan {
                    client: client.clone(),
                    pool,
                    table: table.clone(),
                    mapping: mapping.clone(),
                    conflict_action: policy,
                    batch,
                };
                let MySqlTableEmitterConfig {
                    table,
                    columns,
                    decimals,
                    conflict_action,
                    batch,
                } = plan.connector_config(Vec::new());
                let read_back = match conflict_action {
                    MySqlAction::None => Declared::None,
                    MySqlAction::DoNothing => Declared::DoNothing,
                    MySqlAction::DoUpdate => Declared::DoUpdate,
                };
                assert_eq!(table, plan.table);
                assert_eq!(columns, plan.mapping.columns);
                assert!(decimals.is_empty());
                assert_eq!(batch, plan.batch);
                assert_eq!(read_back, plan.conflict_action);
            }
        });
}

fn resource_value(generator: &mut Arbitrary<'_>, depth: u8) -> OtelResourceValue {
    match generator.entropy().byte() % 6 {
        0 => OtelResourceValue::I64(i64::from(generator.entropy().byte())),
        1 => OtelResourceValue::F64(-f64::from(generator.entropy().byte())),
        2 => OtelResourceValue::Bool(generator.entropy().flag()),
        3 => OtelResourceValue::String(generator.string()),
        4 if depth > 0 => {
            let count = generator.entropy().byte() % 4;
            let child_depth = depth
                .checked_sub(1)
                .assured("the root still has a child level");
            let values = (0..count)
                .map(|_| resource_value(generator, child_depth))
                .collect();
            OtelResourceValue::Array(values)
        }
        _ if depth == 2 => OtelResourceValue::Null,
        _ => OtelResourceValue::I64(i64::MIN),
    }
}

fn assert_same_resource(declared: &OtelResourceValue, connector: &OtelLiteral) {
    match (declared, connector) {
        (OtelResourceValue::I64(left), OtelLiteral::I64(right)) => assert_eq!(left, right),
        (OtelResourceValue::F64(left), OtelLiteral::F64(right)) => {
            assert_eq!(left.to_bits(), right.to_bits())
        }
        (OtelResourceValue::Bool(left), OtelLiteral::Bool(right)) => assert_eq!(left, right),
        (OtelResourceValue::String(left), OtelLiteral::String(right)) => assert_eq!(left, right),
        (OtelResourceValue::Array(left), OtelLiteral::Array(right)) => {
            assert_eq!(left.len(), right.len());
            for (left, right) in left.iter().zip(right) {
                assert_same_resource(left, right);
            }
        }
        (OtelResourceValue::Null, OtelLiteral::Null) => {}
        (left, right) => panic!("resource literal changed from {left:?} to {right:?}"),
    }
}

fn assert_same_otel_metric(declared: &nervix_models::OtelMetric, opened: OtelMetric) {
    fn temporality(value: OtelAggregationTemporality) -> DeclaredTemporality {
        match value {
            OtelAggregationTemporality::Delta => DeclaredTemporality::Delta,
            OtelAggregationTemporality::Cumulative => DeclaredTemporality::Cumulative,
        }
    }

    let kind = match opened.kind {
        OtelMetricKind::Gauge => DeclaredKind::Gauge,
        OtelMetricKind::Sum {
            monotonic,
            temporality: value,
        } => DeclaredKind::Sum {
            monotonic,
            temporality: temporality(value),
        },
        OtelMetricKind::Histogram { temporality: value } => DeclaredKind::Histogram {
            temporality: temporality(value),
        },
    };
    assert_eq!(
        nervix_models::OtelMetric {
            name: opened.name,
            unit: opened.unit,
            description: opened.description,
            kind,
        },
        *declared
    );
}

fn assert_otel_opening_plan<P, Config>(
    plan: &P,
    declared: &OtelExportPlan,
    unit: &EmitterUnit<'_>,
    export: impl FnOnce(Config) -> OtelExportConfig,
) where
    P: EmitterComposition<Input = MappedRowRequests> + MappedEmitter,
    P::Connector: nervix_connector::EmitterConnector<Plan = Config> + RowRequestEmitter + 'static,
{
    let input = P::Input::prepare(plan, unit)
        .assured("the host compiles the fixture's typed VALUES and ATTRIBUTES");
    let opened = plan
        .connector_plan(unit, &input)
        .assured("the OpenTelemetry connector can take these valid mapped columns");
    let opened = export(opened);
    assert_eq!(opened.config, declared.client.config.entries);
    assert_eq!(opened.batch, declared.batch);
    assert_eq!(opened.values, declared.values);
    assert_eq!(opened.attributes, declared.attributes);
    assert_eq!(&opened.mapped_schema, input.projection.mapped_schema());
    assert_eq!(input.projection.target_columns(), declared.mapping.columns);
    let opened_scope = opened.scope.map(|scope| nervix_models::OtelScope {
        name: scope.name,
        version: scope.version,
    });
    assert_eq!(opened_scope, declared.scope);
    assert_eq!(opened.resource.len(), declared.resource.len());
    for (opened, declared) in opened.resource.iter().zip(&declared.resource) {
        assert_eq!(opened.key, declared.key);
        assert_same_resource(&declared.value, &opened.value);
    }
}

fn otel_mapping(values: &[(&str, &str)], attributes: &[(&str, &str)]) -> MappedValuesPlan {
    let mappings = values
        .iter()
        .chain(attributes)
        .map(|(key, source)| EmitterValueMapping {
            column: (*key).to_owned(),
            expression: expression(source),
        })
        .collect::<Vec<_>>();
    MappedValuesPlan::decide(
        &named("output"),
        &crate::emitter_start_plan::EmitterPlanLabel::new(nervix_models::ConnectorKind::Otel),
        &mappings,
        None,
    )
    .assured("each fixture is a valid mapping of the emitter's input")
}

#[nervix_primitives::test]
async fn bolero_otel_emitter_plan() {
    bolero::check!()
        .with_iterations(CASES)
        .with_max_len(CASE_BYTES)
        .for_each(|input| {
            let mut generator = Arbitrary::new(input, Domain::Vocabulary);
            let protocol = generator.entropy().pick(["grpc", "http/protobuf"]);
            let client = super::tests::client(&[
                ("endpoint", "http://127.0.0.1:4318/"),
                ("protocol", protocol),
                ("timeout_ms", "1000"),
            ]);
            // An OTEL emitter always declares its BATCH.
            let batch = EmitterBatchPolicy {
                max_messages: BatchMessageLimit::try_from(
                    u32::from(generator.entropy().byte()) + 1,
                )
                .assured("one to 256 records is a valid batch limit"),
                max_size: format!("{}KiB", u16::from(generator.entropy().byte()) + 1)
                    .parse()
                    .assured("one to 256 KiB is a valid batch limit"),
            };
            let scope = generator
                .entropy()
                .flag()
                .then(|| nervix_models::OtelScope {
                    name: generator.string(),
                    version: generator.entropy().flag().then(|| generator.string()),
                });
            let resource = (0..generator.entropy().byte() % 4)
                .map(|index| OtelResourcePlan {
                    key: format!("resource.{index}.{}", generator.string()),
                    value: resource_value(&mut generator, 2),
                })
                .collect::<Vec<_>>();
            let reverse_columns = generator.entropy().flag();
            let make_export = |signal_values: &[(&str, &str)]| {
                let mut values = signal_values.to_vec();
                let mut attributes = [("message", "input.message"), ("reading", "input.reading")];
                if reverse_columns {
                    values.reverse();
                    attributes.reverse();
                }
                OtelExportPlan {
                    client: client.clone(),
                    batch,
                    mapping: otel_mapping(&values, &attributes),
                    values: values.iter().map(|(key, _)| (*key).to_owned()).collect(),
                    attributes: attributes
                        .iter()
                        .map(|(key, _)| (*key).to_owned())
                        .collect(),
                    resource: resource.clone(),
                    scope: scope.clone(),
                }
            };
            let temporality = generator
                .entropy()
                .pick([DeclaredTemporality::Delta, DeclaredTemporality::Cumulative]);
            let metric = nervix_models::OtelMetric {
                name: generator.string(),
                unit: generator.string(),
                description: generator.entropy().flag().then(|| generator.string()),
                kind: DeclaredKind::Gauge,
            };
            let trace_values = [
                ("trace_id", "'0123456789abcdef0123456789abcdef'"),
                ("span_id", "'0123456789abcdef'"),
                ("name", "input.message"),
                ("kind", "'INTERNAL'"),
                ("start_time", "input.recorded_at"),
                ("end_time", "input.recorded_at"),
            ];
            let point_values = [
                ("time", "input.recorded_at"),
                ("start_time", "input.recorded_at"),
                ("value", "input.reading"),
            ];
            let histogram_values = [
                ("time", "input.recorded_at"),
                ("start_time", "input.recorded_at"),
                ("count", "input.count"),
                ("bucket_counts", "input.counts"),
                ("explicit_bounds", "input.bounds"),
            ];
            let context = emitter_context();
            let schema = test_schema(&[
                ("recorded_at", ParseAsType::Datetime),
                ("reading", ParseAsType::I64),
                ("count", ParseAsType::U64),
                (
                    "counts",
                    ParseAsType::Vec {
                        element: Box::new(ParseAsType::U64),
                    },
                ),
                (
                    "bounds",
                    ParseAsType::Vec {
                        element: Box::new(ParseAsType::F64),
                    },
                ),
                ("message", ParseAsType::String),
            ]);
            for connector in [
                OtelEmitterPlan::Logs(OtelLogsEmitterPlan {
                    export: make_export(&[
                        ("time", "input.recorded_at"),
                        ("body", "input.message"),
                    ]),
                }),
                OtelEmitterPlan::Traces(OtelTracesEmitterPlan {
                    export: make_export(&trace_values),
                }),
                OtelEmitterPlan::Metrics(OtelMetricsEmitterPlan {
                    export: make_export(&[
                        ("time", "input.recorded_at"),
                        ("value", "input.reading"),
                    ]),
                    metric: metric.clone(),
                }),
                OtelEmitterPlan::Metrics(OtelMetricsEmitterPlan {
                    export: make_export(&point_values),
                    metric: nervix_models::OtelMetric {
                        kind: DeclaredKind::Sum {
                            monotonic: generator.entropy().flag(),
                            temporality,
                        },
                        ..metric.clone()
                    },
                }),
                OtelEmitterPlan::Metrics(OtelMetricsEmitterPlan {
                    export: make_export(&histogram_values),
                    metric: nervix_models::OtelMetric {
                        kind: DeclaredKind::Histogram { temporality },
                        ..metric
                    },
                }),
            ] {
                let plan = super::tests::plan(EmitterConnectorPlan::Otel(connector));
                let unit = EmitterUnit {
                    plan: &plan,
                    context: &context,
                    input_schema: &schema,
                    output_schema: &schema,
                    codec: None,
                };
                let EmitterConnectorPlan::Otel(connector) = &plan.connector else {
                    panic!("the fixture built an OpenTelemetry emitter plan");
                };
                match connector {
                    OtelEmitterPlan::Logs(logs) => {
                        assert_otel_opening_plan(logs, &logs.export, &unit, |opened| opened.export);
                    }
                    OtelEmitterPlan::Traces(traces) => {
                        assert_otel_opening_plan(traces, &traces.export, &unit, |opened| {
                            opened.export
                        });
                    }
                    OtelEmitterPlan::Metrics(metrics) => {
                        assert_otel_opening_plan(metrics, &metrics.export, &unit, |opened| {
                            assert_same_otel_metric(&metrics.metric, opened.metric);
                            opened.export
                        });
                    }
                }
            }
        });
}

#[test]
fn bolero_prometheus_exposition_emitter_plan() {
    let emitter: nervix_models::EmitterName = named("orders_total");
    let domain: nervix_models::DomainName = named("shop");
    let endpoint: nervix_models::EndpointName = named("orders_metrics");
    bolero::check!()
        .with_iterations(CASES)
        .with_max_len(CASE_BYTES)
        .for_each(|input| {
            let mut generator = Arbitrary::new(input, Domain::Plexus);
            let metric = generator.prometheus_exposition_metric();
            let max_series =
                std::num::NonZeroU64::new(generator.entropy().boundary_biased(1..=u64::MAX))
                    .expect("positive max series");
            let label_mappings = generator.prometheus_label_mappings(0);
            let label_names: Vec<_> = label_mappings
                .iter()
                .map(|mapping| {
                    nervix_models::PrometheusLabelName::parse(&mapping.column)
                        .expect("valid generated Prometheus label name")
                })
                .collect();
            let mut combined = vec![EmitterValueMapping {
                column: "value".to_owned(),
                expression: expression("input.id"),
            }];
            combined.extend(label_names.iter().map(|label| EmitterValueMapping {
                column: label.as_str().to_owned(),
                expression: expression("input.label"),
            }));
            let mapping = MappedValuesPlan::decide(
                &emitter,
                &crate::emitter_start_plan::EmitterPlanLabel::new(
                    nervix_models::ConnectorKind::Prometheus,
                ),
                &combined,
                None,
            )
            .expect("Prometheus exposition mapping lowers");
            let start = PrometheusExpositionStartPlan {
                endpoint: endpoint.clone(),
                metric: metric.clone(),
                max_series,
                label_names: label_names.clone(),
                mapping,
            };
            let opened = start.connector_config(&domain, &emitter);
            assert_eq!(opened.domain, domain);
            assert_eq!(opened.emitter, emitter);
            assert_eq!(opened.metric, metric);
            assert_eq!(opened.max_series, max_series);
            assert_eq!(opened.value_column, 0);
            assert_eq!(opened.label_columns.len(), label_names.len());
            for (index, (actual, expected)) in
                opened.label_columns.iter().zip(&label_names).enumerate()
            {
                assert_eq!(&actual.name, expected);
                assert_eq!(actual.column, index + 1);
            }
        });
}
