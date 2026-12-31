//! The kind of every connector and every connector-entity pair.
//!
//! Layer: connector declarations.
//! - **Owns.** `ConnectorKind`, the per-connector ingestor and emitter entity enums,
//!   `IngestorEntityKind` and `EmitterEntityKind`, and their Plexus keywords, phrases, form
//!   labels and compile-time equality.
//! - **Depends on.** `rkyv`, `serde` and `strum` derives.
//! - **Must not know.** Connector Models, capabilities, drivers or runtime execution.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        connector_declarations,
        reason = "owns connector and entity kind identities in the declaration contract"
    )
)]

use std::fmt::{Display, Formatter};

use strum::{AsRefStr, Display as StrumDisplay, EnumIter, IntoStaticStr};

/// The kind of external system, or of Nervix-served boundary, that a client connects to and an
/// ingestor or emitter exchanges data with.
///
/// The keyword of a kind is how Plexus spells it, and it is what diagnostics name a client by and
/// what the phrase naming an ingestor or an emitter starts with. A kind displays as its keyword.
/// It crosses between nodes where a report names the connector that produced it, such as a decode
/// rejection a connector made.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    PartialOrd,
    Ord,
    AsRefStr,
    IntoStaticStr,
    EnumIter,
    StrumDisplay,
    serde::Serialize,
    serde::Deserialize,
    rkyv::Archive,
    rkyv::Serialize,
    rkyv::Deserialize,
)]
#[strum(serialize_all = "SCREAMING_SNAKE_CASE")]
pub enum ConnectorKind {
    /// Application sessions, which produce into a client ingestor and consume from a client
    /// emitter. No client Model configures it.
    Client,
    Http,
    Websockets,
    Kafka,
    Pulsar,
    #[strum(serialize = "RABBITMQ")]
    RabbitMq,
    Redis,
    Mqtt,
    Nats,
    #[strum(serialize = "ZEROMQ")]
    ZeroMq,
    Sqs,
    Syslog,
    Prometheus,
    Sentry,
    Otel,
    #[strum(serialize = "CLICKHOUSE")]
    ClickHouse,
    #[strum(serialize = "BIGQUERY")]
    BigQuery,
    Postgres,
    #[strum(serialize = "MYSQL")]
    MySql,
    #[strum(serialize = "MONGODB")]
    MongoDb,
    Snowflake,
    /// Iceberg tables. Its emitter writes through an object-store client and commits through a
    /// catalog client, so no client Model is of this kind itself.
    Iceberg,
    /// The S3 object store an Iceberg emitter writes data files to.
    S3,
    /// The Google Cloud Storage object store an Iceberg emitter writes data files to.
    #[strum(serialize = "GCS")]
    Gcs,
    /// The Azure Blob Storage object store an Iceberg emitter writes data files to.
    AzureBlob,
    /// The Iceberg REST catalog an Iceberg emitter commits through.
    IcebergRest,
    Elasticsearch,
}

impl ConnectorKind {
    /// How Plexus spells this kind.
    pub fn keyword(self) -> &'static str {
        self.into()
    }

    /// Whether a client of this connector renders the `{{instance}}` placeholder into its
    /// configuration: an MQTT client's identity template names the ingestor instance that
    /// connects, and an emitter connects as instance 0. Every other client's templates name only
    /// its resource mounts.
    pub const fn renders_client_instance(self) -> bool {
        matches!(self, Self::Mqtt)
    }

    /// Compile-time equality for const assertions.
    pub const fn const_eq(self, other: Self) -> bool {
        matches!(
            (self, other),
            (Self::Client, Self::Client)
                | (Self::Http, Self::Http)
                | (Self::Websockets, Self::Websockets)
                | (Self::Kafka, Self::Kafka)
                | (Self::Pulsar, Self::Pulsar)
                | (Self::RabbitMq, Self::RabbitMq)
                | (Self::Redis, Self::Redis)
                | (Self::Mqtt, Self::Mqtt)
                | (Self::Nats, Self::Nats)
                | (Self::ZeroMq, Self::ZeroMq)
                | (Self::Sqs, Self::Sqs)
                | (Self::Syslog, Self::Syslog)
                | (Self::Prometheus, Self::Prometheus)
                | (Self::Sentry, Self::Sentry)
                | (Self::Otel, Self::Otel)
                | (Self::ClickHouse, Self::ClickHouse)
                | (Self::BigQuery, Self::BigQuery)
                | (Self::Postgres, Self::Postgres)
                | (Self::MySql, Self::MySql)
                | (Self::MongoDb, Self::MongoDb)
                | (Self::Snowflake, Self::Snowflake)
                | (Self::Iceberg, Self::Iceberg)
                | (Self::S3, Self::S3)
                | (Self::Gcs, Self::Gcs)
                | (Self::AzureBlob, Self::AzureBlob)
                | (Self::IcebergRest, Self::IcebergRest)
                | (Self::Elasticsearch, Self::Elasticsearch)
        )
    }
}

macro_rules! ingestor_entity_enum {
    (
        connector $Connector:ident = $connector_keyword:literal;
        $(#[$meta:meta])*
        pub enum $Entity:ident {
            $($Variant:ident = $keyword:literal, $form_label:literal;)+
        }
    ) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
        pub enum $Entity {
            $($Variant,)+
        }

        impl $Entity {
            /// Every ingestor entity of this connector, in declared order.
            pub const ALL: &'static [Self] = &[$(Self::$Variant,)+];

            pub const fn connector(self) -> ConnectorKind {
                ConnectorKind::$Connector
            }

            pub const fn keyword(self) -> &'static str {
                match self {
                    $(Self::$Variant => $keyword,)+
                }
            }

            pub const fn phrase(self) -> &'static str {
                match self {
                    $(Self::$Variant => concat!($connector_keyword, " ", $keyword),)+
                }
            }

            pub const fn form_label(self) -> &'static str {
                match self {
                    $(Self::$Variant => $form_label,)+
                }
            }

            pub const fn const_eq(self, other: Self) -> bool {
                crate::const_str_eq(self.keyword(), other.keyword())
            }
        }

        impl From<$Entity> for IngestorEntityKind {
            fn from(entity: $Entity) -> Self {
                Self::$Connector(entity)
            }
        }
    };
}

macro_rules! emitter_entity_enum {
    (
        connector $Connector:ident = $connector_keyword:literal;
        $(#[$meta:meta])*
        pub enum $Entity:ident {
            $($Variant:ident = $keyword:literal;)+
        }
    ) => {
        $(#[$meta])*
        #[derive(
            Debug,
            Clone,
            Copy,
            PartialEq,
            Eq,
            Hash,
            serde::Serialize,
            serde::Deserialize,
            rkyv::Archive,
            rkyv::Serialize,
            rkyv::Deserialize,
        )]
        pub enum $Entity {
            $($Variant,)+
        }

        impl $Entity {
            /// Every emitter entity of this connector, in declared order.
            pub const ALL: &'static [Self] = &[$(Self::$Variant,)+];

            pub const fn connector(self) -> ConnectorKind {
                ConnectorKind::$Connector
            }

            pub const fn keyword(self) -> &'static str {
                match self {
                    $(Self::$Variant => $keyword,)+
                }
            }

            pub const fn phrase(self) -> &'static str {
                match self {
                    $(Self::$Variant => concat!($connector_keyword, " ", $keyword),)+
                }
            }

            pub const fn const_eq(self, other: Self) -> bool {
                crate::const_str_eq(self.keyword(), other.keyword())
            }
        }

        impl From<$Entity> for EmitterEntityKind {
            fn from(entity: $Entity) -> Self {
                Self::$Connector(entity)
            }
        }
    };
}

ingestor_entity_enum! {
    connector Client = "CLIENT";
    /// The entities a client ingestor reads.
    pub enum ClientIngestorEntity {
        Producer = "PRODUCER", "Client batches";
    }
}

ingestor_entity_enum! {
    connector Http = "HTTP";
    /// The entities an HTTP ingestor reads.
    pub enum HttpIngestorEntity {
        Request = "REQUEST", "HTTP polling";
        Endpoint = "ENDPOINT", "HTTP endpoint";
    }
}

ingestor_entity_enum! {
    connector Kafka = "KAFKA";
    /// The entities a Kafka ingestor reads.
    pub enum KafkaIngestorEntity {
        Topic = "TOPIC", "Kafka";
    }
}

ingestor_entity_enum! {
    connector Pulsar = "PULSAR";
    /// The entities a Pulsar ingestor reads.
    pub enum PulsarIngestorEntity {
        Topic = "TOPIC", "Pulsar";
    }
}

ingestor_entity_enum! {
    connector Mqtt = "MQTT";
    /// The entities an MQTT ingestor reads.
    pub enum MqttIngestorEntity {
        Topic = "TOPIC", "MQTT";
    }
}

ingestor_entity_enum! {
    connector Nats = "NATS";
    /// The entities a NATS ingestor reads.
    pub enum NatsIngestorEntity {
        Subject = "SUBJECT", "NATS";
        Stream = "STREAM", "NATS JetStream";
    }
}

ingestor_entity_enum! {
    connector RabbitMq = "RABBITMQ";
    /// The entities a RabbitMQ ingestor reads.
    pub enum RabbitMqIngestorEntity {
        Queue = "QUEUE", "RabbitMQ";
    }
}

ingestor_entity_enum! {
    connector Redis = "REDIS";
    /// The entities a Redis ingestor reads.
    pub enum RedisIngestorEntity {
        PubSub = "PUBSUB", "Redis Pub/Sub";
    }
}

ingestor_entity_enum! {
    connector Prometheus = "PROMETHEUS";
    /// The entities a Prometheus ingestor reads.
    pub enum PrometheusIngestorEntity {
        Query = "QUERY", "Prometheus";
    }
}

ingestor_entity_enum! {
    connector ZeroMq = "ZEROMQ";
    /// The entities a ZeroMQ ingestor reads.
    pub enum ZeroMqIngestorEntity {
        Pull = "PULL", "ZeroMQ";
    }
}

ingestor_entity_enum! {
    connector Sqs = "SQS";
    /// The entities an SQS ingestor reads.
    pub enum SqsIngestorEntity {
        Queue = "QUEUE", "SQS";
    }
}

ingestor_entity_enum! {
    connector Websockets = "WEBSOCKETS";
    /// The entities a WebSockets ingestor reads.
    pub enum WebsocketsIngestorEntity {
        Connection = "CONNECTION", "WebSocket client";
        Endpoint = "ENDPOINT", "WebSocket endpoint";
    }
}

ingestor_entity_enum! {
    connector Syslog = "SYSLOG";
    /// The entities a syslog ingestor reads.
    pub enum SyslogIngestorEntity {
        Listener = "LISTENER", "Syslog";
    }
}

/// The connector and entity of an ingestor, as capability decisions read them before an ingestor
/// is fully parsed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum IngestorEntityKind {
    Client(ClientIngestorEntity),
    Http(HttpIngestorEntity),
    Kafka(KafkaIngestorEntity),
    Pulsar(PulsarIngestorEntity),
    Mqtt(MqttIngestorEntity),
    Nats(NatsIngestorEntity),
    RabbitMq(RabbitMqIngestorEntity),
    Redis(RedisIngestorEntity),
    Prometheus(PrometheusIngestorEntity),
    ZeroMq(ZeroMqIngestorEntity),
    Sqs(SqsIngestorEntity),
    Websockets(WebsocketsIngestorEntity),
    Syslog(SyslogIngestorEntity),
}

impl IngestorEntityKind {
    /// Every connector and entity pair, connector by connector in declared order.
    pub fn all() -> impl Iterator<Item = Self> {
        ClientIngestorEntity::ALL
            .iter()
            .copied()
            .map(Self::Client)
            .chain(Self::modeled())
    }

    /// Every transport-backed ingestor pair (all pairs except `CLIENT PRODUCER`), in declared order.
    pub fn modeled() -> impl Iterator<Item = Self> {
        HttpIngestorEntity::ALL
            .iter()
            .copied()
            .map(Self::Http)
            .chain(KafkaIngestorEntity::ALL.iter().copied().map(Self::Kafka))
            .chain(PulsarIngestorEntity::ALL.iter().copied().map(Self::Pulsar))
            .chain(MqttIngestorEntity::ALL.iter().copied().map(Self::Mqtt))
            .chain(NatsIngestorEntity::ALL.iter().copied().map(Self::Nats))
            .chain(
                RabbitMqIngestorEntity::ALL
                    .iter()
                    .copied()
                    .map(Self::RabbitMq),
            )
            .chain(RedisIngestorEntity::ALL.iter().copied().map(Self::Redis))
            .chain(
                PrometheusIngestorEntity::ALL
                    .iter()
                    .copied()
                    .map(Self::Prometheus),
            )
            .chain(ZeroMqIngestorEntity::ALL.iter().copied().map(Self::ZeroMq))
            .chain(SqsIngestorEntity::ALL.iter().copied().map(Self::Sqs))
            .chain(
                WebsocketsIngestorEntity::ALL
                    .iter()
                    .copied()
                    .map(Self::Websockets),
            )
            .chain(SyslogIngestorEntity::ALL.iter().copied().map(Self::Syslog))
    }

    /// The connector that serves this ingestor.
    pub const fn connector(self) -> ConnectorKind {
        match self {
            Self::Client(entity) => entity.connector(),
            Self::Http(entity) => entity.connector(),
            Self::Kafka(entity) => entity.connector(),
            Self::Pulsar(entity) => entity.connector(),
            Self::Mqtt(entity) => entity.connector(),
            Self::Nats(entity) => entity.connector(),
            Self::RabbitMq(entity) => entity.connector(),
            Self::Redis(entity) => entity.connector(),
            Self::Prometheus(entity) => entity.connector(),
            Self::ZeroMq(entity) => entity.connector(),
            Self::Sqs(entity) => entity.connector(),
            Self::Websockets(entity) => entity.connector(),
            Self::Syslog(entity) => entity.connector(),
        }
    }

    /// The keyword that names the entity this ingestor reads.
    pub const fn entity_keyword(self) -> &'static str {
        match self {
            Self::Client(entity) => entity.keyword(),
            Self::Http(entity) => entity.keyword(),
            Self::Kafka(entity) => entity.keyword(),
            Self::Pulsar(entity) => entity.keyword(),
            Self::Mqtt(entity) => entity.keyword(),
            Self::Nats(entity) => entity.keyword(),
            Self::RabbitMq(entity) => entity.keyword(),
            Self::Redis(entity) => entity.keyword(),
            Self::Prometheus(entity) => entity.keyword(),
            Self::ZeroMq(entity) => entity.keyword(),
            Self::Sqs(entity) => entity.keyword(),
            Self::Websockets(entity) => entity.keyword(),
            Self::Syslog(entity) => entity.keyword(),
        }
    }

    /// The name of this pair: its connector's keyword, then its entity's.
    pub const fn phrase(self) -> &'static str {
        match self {
            Self::Client(entity) => entity.phrase(),
            Self::Http(entity) => entity.phrase(),
            Self::Kafka(entity) => entity.phrase(),
            Self::Pulsar(entity) => entity.phrase(),
            Self::Mqtt(entity) => entity.phrase(),
            Self::Nats(entity) => entity.phrase(),
            Self::RabbitMq(entity) => entity.phrase(),
            Self::Redis(entity) => entity.phrase(),
            Self::Prometheus(entity) => entity.phrase(),
            Self::ZeroMq(entity) => entity.phrase(),
            Self::Sqs(entity) => entity.phrase(),
            Self::Websockets(entity) => entity.phrase(),
            Self::Syslog(entity) => entity.phrase(),
        }
    }

    /// The key a form identifies this pair by: its phrase in lower case, joined by a hyphen.
    pub fn form_key(self) -> String {
        self.phrase().to_ascii_lowercase().replace(' ', "-")
    }

    /// The label the console form displays for this ingestor entity.
    pub const fn form_label(self) -> &'static str {
        match self {
            Self::Client(entity) => entity.form_label(),
            Self::Http(entity) => entity.form_label(),
            Self::Kafka(entity) => entity.form_label(),
            Self::Pulsar(entity) => entity.form_label(),
            Self::Mqtt(entity) => entity.form_label(),
            Self::Nats(entity) => entity.form_label(),
            Self::RabbitMq(entity) => entity.form_label(),
            Self::Redis(entity) => entity.form_label(),
            Self::Prometheus(entity) => entity.form_label(),
            Self::ZeroMq(entity) => entity.form_label(),
            Self::Sqs(entity) => entity.form_label(),
            Self::Websockets(entity) => entity.form_label(),
            Self::Syslog(entity) => entity.form_label(),
        }
    }

    /// Compile-time equality for const assertions.
    pub const fn const_eq(self, other: Self) -> bool {
        self.connector().const_eq(other.connector())
            && crate::const_str_eq(self.entity_keyword(), other.entity_keyword())
    }
}

/// A pair is written as its phrase: the connector's keyword, then the entity's.
impl Display for IngestorEntityKind {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.phrase())
    }
}

emitter_entity_enum! {
    connector Client = "CLIENT";
    /// The entities a client emitter writes.
    pub enum ClientEmitterEntity {
        Consumer = "CONSUMER";
    }
}

emitter_entity_enum! {
    connector Http = "HTTP";
    /// The entities an HTTP emitter writes.
    pub enum HttpEmitterEntity {
        Request = "REQUEST";
    }
}

emitter_entity_enum! {
    connector Kafka = "KAFKA";
    /// The entities a Kafka emitter writes.
    pub enum KafkaEmitterEntity {
        Topic = "TOPIC";
    }
}

emitter_entity_enum! {
    connector Pulsar = "PULSAR";
    /// The entities a Pulsar emitter writes.
    pub enum PulsarEmitterEntity {
        Topic = "TOPIC";
    }
}

emitter_entity_enum! {
    connector RabbitMq = "RABBITMQ";
    /// The entities a RabbitMQ emitter writes.
    pub enum RabbitMqEmitterEntity {
        Queue = "QUEUE";
        Exchange = "EXCHANGE";
    }
}

emitter_entity_enum! {
    connector Redis = "REDIS";
    /// The entities a Redis emitter writes.
    pub enum RedisEmitterEntity {
        PubSub = "PUBSUB";
    }
}

emitter_entity_enum! {
    connector Mqtt = "MQTT";
    /// The entities an MQTT emitter writes.
    pub enum MqttEmitterEntity {
        Topic = "TOPIC";
    }
}

emitter_entity_enum! {
    connector Nats = "NATS";
    /// The entities a NATS emitter writes.
    pub enum NatsEmitterEntity {
        Subject = "SUBJECT";
        Stream = "STREAM";
    }
}

emitter_entity_enum! {
    connector ZeroMq = "ZEROMQ";
    /// The entities a ZeroMQ emitter writes.
    pub enum ZeroMqEmitterEntity {
        Push = "PUSH";
    }
}

emitter_entity_enum! {
    connector Sqs = "SQS";
    /// The entities an SQS emitter writes.
    pub enum SqsEmitterEntity {
        Queue = "QUEUE";
    }
}

emitter_entity_enum! {
    connector Sentry = "SENTRY";
    /// The entities a Sentry emitter writes.
    pub enum SentryEmitterEntity {
        Event = "EVENT";
    }
}

emitter_entity_enum! {
    connector Syslog = "SYSLOG";
    /// The entities a syslog emitter writes.
    pub enum SyslogEmitterEntity {
        Collector = "COLLECTOR";
    }
}

emitter_entity_enum! {
    connector Prometheus = "PROMETHEUS";
    /// The entities a Prometheus emitter writes.
    pub enum PrometheusEmitterEntity {
        Exposition = "EXPOSITION";
    }
}

emitter_entity_enum! {
    connector Otel = "OTEL";
    /// The entities an OTEL emitter writes: one per signal.
    pub enum OtelEmitterEntity {
        Logs = "LOGS";
        Traces = "TRACES";
        Metrics = "METRICS";
    }
}

emitter_entity_enum! {
    connector ClickHouse = "CLICKHOUSE";
    /// The entities a ClickHouse emitter writes.
    pub enum ClickHouseEmitterEntity {
        Table = "TABLE";
    }
}

emitter_entity_enum! {
    connector BigQuery = "BIGQUERY";
    /// The entities a BigQuery emitter writes.
    pub enum BigQueryEmitterEntity {
        Table = "TABLE";
    }
}

emitter_entity_enum! {
    connector Elasticsearch = "ELASTICSEARCH";
    /// The entities an Elasticsearch emitter writes.
    pub enum ElasticsearchEmitterEntity {
        Index = "INDEX";
        DataStream = "DATA STREAM";
    }
}

emitter_entity_enum! {
    connector Postgres = "POSTGRES";
    /// The entities a PostgreSQL emitter writes.
    pub enum PostgresEmitterEntity {
        Table = "TABLE";
    }
}

emitter_entity_enum! {
    connector MySql = "MYSQL";
    /// The entities a MySQL emitter writes.
    pub enum MySqlEmitterEntity {
        Table = "TABLE";
    }
}

emitter_entity_enum! {
    connector MongoDb = "MONGODB";
    /// The entities a MongoDB emitter writes.
    pub enum MongoDbEmitterEntity {
        Collection = "COLLECTION";
    }
}

emitter_entity_enum! {
    connector Snowflake = "SNOWFLAKE";
    /// The entities a Snowflake emitter writes.
    pub enum SnowflakeEmitterEntity {
        Table = "TABLE";
    }
}

emitter_entity_enum! {
    connector Iceberg = "ICEBERG";
    /// The entities an Iceberg emitter writes.
    pub enum IcebergEmitterEntity {
        Table = "TABLE";
    }
}

/// The connector and entity of an emitter, as capability decisions read them before an emitter is
/// fully parsed.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    serde::Serialize,
    serde::Deserialize,
    rkyv::Archive,
    rkyv::Serialize,
    rkyv::Deserialize,
)]
pub enum EmitterEntityKind {
    Client(ClientEmitterEntity),
    Http(HttpEmitterEntity),
    Kafka(KafkaEmitterEntity),
    Pulsar(PulsarEmitterEntity),
    RabbitMq(RabbitMqEmitterEntity),
    Redis(RedisEmitterEntity),
    Mqtt(MqttEmitterEntity),
    Nats(NatsEmitterEntity),
    ZeroMq(ZeroMqEmitterEntity),
    Sqs(SqsEmitterEntity),
    Sentry(SentryEmitterEntity),
    Syslog(SyslogEmitterEntity),
    Prometheus(PrometheusEmitterEntity),
    Otel(OtelEmitterEntity),
    ClickHouse(ClickHouseEmitterEntity),
    BigQuery(BigQueryEmitterEntity),
    Postgres(PostgresEmitterEntity),
    MySql(MySqlEmitterEntity),
    MongoDb(MongoDbEmitterEntity),
    Snowflake(SnowflakeEmitterEntity),
    Iceberg(IcebergEmitterEntity),
    Elasticsearch(ElasticsearchEmitterEntity),
}

impl EmitterEntityKind {
    /// Every connector and entity pair, connector by connector in declared order.
    pub fn all() -> impl Iterator<Item = Self> {
        ClientEmitterEntity::ALL
            .iter()
            .copied()
            .map(Self::Client)
            .chain(HttpEmitterEntity::ALL.iter().copied().map(Self::Http))
            .chain(KafkaEmitterEntity::ALL.iter().copied().map(Self::Kafka))
            .chain(PulsarEmitterEntity::ALL.iter().copied().map(Self::Pulsar))
            .chain(
                RabbitMqEmitterEntity::ALL
                    .iter()
                    .copied()
                    .map(Self::RabbitMq),
            )
            .chain(RedisEmitterEntity::ALL.iter().copied().map(Self::Redis))
            .chain(MqttEmitterEntity::ALL.iter().copied().map(Self::Mqtt))
            .chain(NatsEmitterEntity::ALL.iter().copied().map(Self::Nats))
            .chain(ZeroMqEmitterEntity::ALL.iter().copied().map(Self::ZeroMq))
            .chain(SqsEmitterEntity::ALL.iter().copied().map(Self::Sqs))
            .chain(SentryEmitterEntity::ALL.iter().copied().map(Self::Sentry))
            .chain(SyslogEmitterEntity::ALL.iter().copied().map(Self::Syslog))
            .chain(
                PrometheusEmitterEntity::ALL
                    .iter()
                    .copied()
                    .map(Self::Prometheus),
            )
            .chain(OtelEmitterEntity::ALL.iter().copied().map(Self::Otel))
            .chain(
                ClickHouseEmitterEntity::ALL
                    .iter()
                    .copied()
                    .map(Self::ClickHouse),
            )
            .chain(
                BigQueryEmitterEntity::ALL
                    .iter()
                    .copied()
                    .map(Self::BigQuery),
            )
            .chain(
                PostgresEmitterEntity::ALL
                    .iter()
                    .copied()
                    .map(Self::Postgres),
            )
            .chain(MySqlEmitterEntity::ALL.iter().copied().map(Self::MySql))
            .chain(MongoDbEmitterEntity::ALL.iter().copied().map(Self::MongoDb))
            .chain(
                SnowflakeEmitterEntity::ALL
                    .iter()
                    .copied()
                    .map(Self::Snowflake),
            )
            .chain(IcebergEmitterEntity::ALL.iter().copied().map(Self::Iceberg))
            .chain(
                ElasticsearchEmitterEntity::ALL
                    .iter()
                    .copied()
                    .map(Self::Elasticsearch),
            )
    }

    /// The connector that serves this emitter.
    pub const fn connector(self) -> ConnectorKind {
        match self {
            Self::Client(entity) => entity.connector(),
            Self::Http(entity) => entity.connector(),
            Self::Kafka(entity) => entity.connector(),
            Self::Pulsar(entity) => entity.connector(),
            Self::RabbitMq(entity) => entity.connector(),
            Self::Redis(entity) => entity.connector(),
            Self::Mqtt(entity) => entity.connector(),
            Self::Nats(entity) => entity.connector(),
            Self::ZeroMq(entity) => entity.connector(),
            Self::Sqs(entity) => entity.connector(),
            Self::Sentry(entity) => entity.connector(),
            Self::Syslog(entity) => entity.connector(),
            Self::Prometheus(entity) => entity.connector(),
            Self::Otel(entity) => entity.connector(),
            Self::ClickHouse(entity) => entity.connector(),
            Self::BigQuery(entity) => entity.connector(),
            Self::Postgres(entity) => entity.connector(),
            Self::MySql(entity) => entity.connector(),
            Self::MongoDb(entity) => entity.connector(),
            Self::Snowflake(entity) => entity.connector(),
            Self::Iceberg(entity) => entity.connector(),
            Self::Elasticsearch(entity) => entity.connector(),
        }
    }

    /// The keyword that names the entity this emitter writes.
    pub const fn entity_keyword(self) -> &'static str {
        match self {
            Self::Client(entity) => entity.keyword(),
            Self::Http(entity) => entity.keyword(),
            Self::Kafka(entity) => entity.keyword(),
            Self::Pulsar(entity) => entity.keyword(),
            Self::RabbitMq(entity) => entity.keyword(),
            Self::Redis(entity) => entity.keyword(),
            Self::Mqtt(entity) => entity.keyword(),
            Self::Nats(entity) => entity.keyword(),
            Self::ZeroMq(entity) => entity.keyword(),
            Self::Sqs(entity) => entity.keyword(),
            Self::Sentry(entity) => entity.keyword(),
            Self::Syslog(entity) => entity.keyword(),
            Self::Prometheus(entity) => entity.keyword(),
            Self::Otel(entity) => entity.keyword(),
            Self::ClickHouse(entity) => entity.keyword(),
            Self::BigQuery(entity) => entity.keyword(),
            Self::Postgres(entity) => entity.keyword(),
            Self::MySql(entity) => entity.keyword(),
            Self::MongoDb(entity) => entity.keyword(),
            Self::Snowflake(entity) => entity.keyword(),
            Self::Iceberg(entity) => entity.keyword(),
            Self::Elasticsearch(entity) => entity.keyword(),
        }
    }

    /// The name of this pair: its connector's keyword, then its entity's.
    pub const fn phrase(self) -> &'static str {
        match self {
            Self::Client(entity) => entity.phrase(),
            Self::Http(entity) => entity.phrase(),
            Self::Kafka(entity) => entity.phrase(),
            Self::Pulsar(entity) => entity.phrase(),
            Self::RabbitMq(entity) => entity.phrase(),
            Self::Redis(entity) => entity.phrase(),
            Self::Mqtt(entity) => entity.phrase(),
            Self::Nats(entity) => entity.phrase(),
            Self::ZeroMq(entity) => entity.phrase(),
            Self::Sqs(entity) => entity.phrase(),
            Self::Sentry(entity) => entity.phrase(),
            Self::Syslog(entity) => entity.phrase(),
            Self::Prometheus(entity) => entity.phrase(),
            Self::Otel(entity) => entity.phrase(),
            Self::ClickHouse(entity) => entity.phrase(),
            Self::BigQuery(entity) => entity.phrase(),
            Self::Postgres(entity) => entity.phrase(),
            Self::MySql(entity) => entity.phrase(),
            Self::MongoDb(entity) => entity.phrase(),
            Self::Snowflake(entity) => entity.phrase(),
            Self::Iceberg(entity) => entity.phrase(),
            Self::Elasticsearch(entity) => entity.phrase(),
        }
    }

    /// Compile-time equality for const assertions.
    pub const fn const_eq(self, other: Self) -> bool {
        self.connector().const_eq(other.connector())
            && crate::const_str_eq(self.entity_keyword(), other.entity_keyword())
    }
}

/// A pair is written as its phrase: the connector's keyword, then the entity's.
impl Display for EmitterEntityKind {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.phrase())
    }
}
