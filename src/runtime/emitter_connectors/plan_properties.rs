//! Generated evidence for the vocabulary values converted at emitter composition.
//!
//! Layer: harness.
//! - **Owns.** Reading the connector plan's values back into the vocabulary that declared them.
//! - **Depends on.** The bounded vocabulary generator and the production connector conversions.
//! - **Must not know.** Live connectors or how the node schedules and admits a publish.

use nervix_arbitrary::{Arbitrary, Domain};
use nervix_connector::{BrokerPublishingMode, ParsedRetryPolicy, ResolvedClientConfig};
use nervix_connector_mongodb::MongoDbConflictAction as MongoAction;
use nervix_connector_mqtt::MqttPublishingMode;
use nervix_connector_mysql::MySqlConflictAction as MySqlAction;
use nervix_connector_otel::{OtelAggregationTemporality, OtelLiteral, OtelMetricKind};
use nervix_connector_postgres::{PostgresConflictAction as PgAction, PostgresTableEmitterConfig};

use super::{
    super::*,
    broker_publication_properties::{Acknowledgement, BrokerCase, CASE_BYTES},
};
use crate::runtime::test_fixtures::named;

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
                .connector_config();
                assert_eq!(opened_table, table);
                assert_eq!(opened_columns, mapping.columns);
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
                    conflict_action,
                    batch,
                } = plan.connector_config();
                let read_back = match conflict_action {
                    MySqlAction::None => Declared::None,
                    MySqlAction::DoNothing => Declared::DoNothing,
                    MySqlAction::DoUpdate => Declared::DoUpdate,
                };
                assert_eq!(table, plan.table);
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

#[test]
fn bolero_otel_emitter_plan() {
    use nervix_models::{
        OtelAggregationTemporality as DeclaredTemporality, OtelMetricKind as DeclaredKind,
    };
    fn temporality(value: OtelAggregationTemporality) -> DeclaredTemporality {
        match value {
            OtelAggregationTemporality::Delta => DeclaredTemporality::Delta,
            OtelAggregationTemporality::Cumulative => DeclaredTemporality::Cumulative,
        }
    }
    bolero::check!()
        .with_iterations(CASES)
        .with_max_len(CASE_BYTES)
        .for_each(|input| {
            let mut generator = Arbitrary::new(input, Domain::Vocabulary);
            let scope = nervix_models::OtelScope {
                name: generator.string(),
                version: generator.entropy().flag().then(|| generator.string()),
            };
            let opened_scope = OtelExportPlan::connector_scope(&scope);
            assert_eq!(opened_scope.name, scope.name);
            assert_eq!(opened_scope.version, scope.version);

            let attribute = OtelResourcePlan {
                key: generator.string(),
                value: resource_value(&mut generator, 2),
            };
            let opened_attribute = attribute.connector_attribute();
            assert_eq!(opened_attribute.key, attribute.key);
            assert_same_resource(&attribute.value, &opened_attribute.value);

            let declared_time = generator
                .entropy()
                .pick([DeclaredTemporality::Delta, DeclaredTemporality::Cumulative]);
            let mut metric = nervix_models::OtelMetric {
                name: generator.string(),
                unit: generator.string(),
                description: generator.entropy().flag().then(|| generator.string()),
                kind: DeclaredKind::Gauge,
            };
            for kind in [
                DeclaredKind::Gauge,
                DeclaredKind::Sum {
                    monotonic: generator.entropy().flag(),
                    temporality: declared_time,
                },
                DeclaredKind::Histogram {
                    temporality: declared_time,
                },
            ] {
                metric.kind = kind;
                let opened_metric = OtelMetricsEmitterPlan::connector_metric(&metric);
                let kind = match opened_metric.kind {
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
                        name: opened_metric.name,
                        unit: opened_metric.unit,
                        description: opened_metric.description,
                        kind,
                    },
                    metric
                );
            }
        });
}
