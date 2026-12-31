//! The connectors Nervix exchanges data with, and the entities each one reads or writes.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** The union of ingestor Models and the union of emitter Models nested connector by
//!   entity, the alterations of the ingestors that read each pair, the shape of the names an
//!   external system gives the entities an ingestor reads, and what a pair declares whatever its
//!   statement says: the header model of each side, the metadata namespace, how the host runs an
//!   ingestor, what an emitter requires of its destination, and what a body references. Each
//!   connector's own module owns its client Model, its entity Models, their modes and the rules
//!   its external names follow. Ingest entities also own the required payload facts their programs
//!   may read.
//! - **Depends on.** The driver-free connector declaration contract and each connector's
//!   declaration crate, validated names, expressions, schema types, and the acknowledgement, retry
//!   and batching vocabulary the entity Models share.
//! - **Must not know.** How a connector is planned, validated, hosted or driven, or any connector
//!   implementation crate. A capability the registry validates is declared here or in a
//!   connector's driver-free declaration crate, so validation never names a connector driver.
//!
//! An ingestor or an emitter is addressed by two things: the connector that serves it and the
//! entity it consumes. `IngestorEntity::Redis(RedisIngestor::PubSub(..))` states both in its shape,
//! so a statement of one pair can never hold the fields of another.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

mod bigquery;
mod bounds;
mod clickhouse;
mod client;
#[cfg(test)]
#[path = "connector"]
mod config_schema {
    use std::time::Duration;

    use url::Url;

    use super::*;

    #[path = "config_schema_tests.rs"]
    mod tests;
}
mod configured_client;
mod declaration;
mod elasticsearch;
mod emitter;
mod entity_union;
mod external_name;
mod header_model;
#[cfg(test)]
mod header_pairs {
    use nervix_connector_declarations::{HeaderPairsError, PercentEncodedHeaders};

    mod tests;
}
mod host_policy;
mod http;
mod http_responses;
mod iceberg;
mod ingestor;
mod ingestor_metadata;
mod ingestor_payload;
mod kafka;
mod lost_in_flight;
mod mapped_values;
mod mongodb;
mod mqtt;
mod mysql;
mod nats;
mod otel;
mod postgres;
mod prometheus;
mod publishing;
mod pulsar;
mod rabbitmq;
mod rate_limit;
mod redis;
mod sentry;
mod snowflake;
mod sqs;
mod store_encoding;
mod syslog;
mod websockets;
mod zeromq;

pub use nervix_connector_declarations::*;

pub use self::{
    bigquery::*, bounds::*, clickhouse::*, client::*, configured_client::*, declaration::*,
    elasticsearch::*, emitter::*, external_name::ExternalNameError, header_model::*,
    host_policy::*, http::*, http_responses::*, iceberg::*, ingestor::*, ingestor_metadata::*,
    ingestor_payload::*, kafka::*, lost_in_flight::*, mapped_values::*, mongodb::*, mqtt::*,
    mysql::*, nats::*, otel::*, postgres::*, prometheus::*, pulsar::*, rabbitmq::*, rate_limit::*,
    redis::*, sentry::*, snowflake::*, sqs::*, store_encoding::*, syslog::*, websockets::*,
    zeromq::*,
};
pub(crate) use self::{
    entity_union::ALTERED_PAIR_CHECKED, ingestor::AlteredIngestorEntity, rate_limit::NO_RATE_LIMITS,
};

/// Every name `kind` defines for Plexus statements, read from its connector's driver-free
/// declaration crate through [`ConnectorDeclarations`].
///
/// Connectors that serve multiple client kinds (`Iceberg` serves `S3`, `GCS`, `AZURE_BLOB` and
/// `ICEBERG_REST`) return that connector's unified declaration for any of its kinds. The
/// session-backed `CLIENT` connector defines no names and returns an empty declaration.
pub const fn defined_names(kind: ConnectorKind) -> ConnectorDefinedNames {
    match kind {
        ConnectorKind::Client => ConnectorDefinedNames::empty(ConnectorKind::Client),
        ConnectorKind::Http => nervix_connector_http_declarations::HttpDeclarations::DEFINED_NAMES,
        ConnectorKind::Websockets => {
            nervix_connector_websockets_declarations::WebsocketsDeclarations::DEFINED_NAMES
        }
        ConnectorKind::Kafka => {
            nervix_connector_kafka_declarations::KafkaDeclarations::DEFINED_NAMES
        }
        ConnectorKind::Pulsar => {
            nervix_connector_pulsar_declarations::PulsarDeclarations::DEFINED_NAMES
        }
        ConnectorKind::RabbitMq => {
            nervix_connector_rabbitmq_declarations::RabbitMqDeclarations::DEFINED_NAMES
        }
        ConnectorKind::Redis => {
            nervix_connector_redis_declarations::RedisDeclarations::DEFINED_NAMES
        }
        ConnectorKind::Mqtt => nervix_connector_mqtt_declarations::MqttDeclarations::DEFINED_NAMES,
        ConnectorKind::Nats => nervix_connector_nats_declarations::NatsDeclarations::DEFINED_NAMES,
        ConnectorKind::ZeroMq => {
            nervix_connector_zeromq_declarations::ZeroMqDeclarations::DEFINED_NAMES
        }
        ConnectorKind::Sqs => nervix_connector_sqs_declarations::SqsDeclarations::DEFINED_NAMES,
        ConnectorKind::Syslog => {
            nervix_connector_syslog_declarations::SyslogDeclarations::DEFINED_NAMES
        }
        ConnectorKind::Prometheus => {
            nervix_connector_prometheus_declarations::PrometheusDeclarations::DEFINED_NAMES
        }
        ConnectorKind::Sentry => {
            nervix_connector_sentry_declarations::SentryDeclarations::DEFINED_NAMES
        }
        ConnectorKind::Otel => nervix_connector_otel_declarations::OtelDeclarations::DEFINED_NAMES,
        ConnectorKind::ClickHouse => {
            nervix_connector_clickhouse_declarations::ClickHouseDeclarations::DEFINED_NAMES
        }
        ConnectorKind::BigQuery => {
            nervix_connector_bigquery_declarations::BigQueryDeclarations::DEFINED_NAMES
        }
        ConnectorKind::Elasticsearch => {
            nervix_connector_elasticsearch_declarations::ElasticsearchDeclarations::DEFINED_NAMES
        }
        ConnectorKind::Postgres => {
            nervix_connector_postgres_declarations::PostgresDeclarations::DEFINED_NAMES
        }
        ConnectorKind::MySql => {
            nervix_connector_mysql_declarations::MySqlDeclarations::DEFINED_NAMES
        }
        ConnectorKind::MongoDb => {
            nervix_connector_mongodb_declarations::MongoDbDeclarations::DEFINED_NAMES
        }
        ConnectorKind::Snowflake => {
            nervix_connector_snowflake_declarations::SnowflakeDeclarations::DEFINED_NAMES
        }
        ConnectorKind::Iceberg
        | ConnectorKind::S3
        | ConnectorKind::Gcs
        | ConnectorKind::AzureBlob
        | ConnectorKind::IcebergRest => {
            nervix_connector_iceberg_declarations::IcebergDeclarations::DEFINED_NAMES
        }
    }
}
