//! Driver-free declaration of the names the Kafka connector defines.
//!
//! Layer: connector declarations.
//! - **Owns.** The Kafka client `CONFIG` driver keys, pass-through namespace, reserved and
//!   statement-owned keys, driver aliases and stripped `topic.` prefix exposed through
//!   [`ConnectorDeclarations`].
//! - **Depends on.** [`nervix_connector_declarations`].
//! - **Must not know.** librdkafka, rdkafka, Models, registry decisions or runtime consumers and
//!   producers.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        connector_declarations,
        reason = "owns the driver-free Kafka connector declarations"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::connector(
        declaration,
        reason = "declares the names the Kafka connector defines without librdkafka"
    )
)]

use nervix_connector_declarations::{
    ClientConfigAlias, ClientConfigBlock, ClientConfigEntity, ClientConfigFile, ClientConfigKey,
    ClientConfigNamespace, ClientConfigReaders, ClientConfigSchema, ClientConfigStatementKey,
    ClientConfigStrippedPrefix, ClientConfigValue, ConnectorClientDeclaration,
    ConnectorDeclarations, ConnectorDefinedNames, ConnectorKind, EmitterEntityKind,
    IngestorEntityKind, KafkaEmitterEntity, KafkaIngestorEntity,
};

const CONSUMER: ClientConfigReaders = ClientConfigReaders::Only(&[ClientConfigEntity::Ingestor(
    IngestorEntityKind::Kafka(KafkaIngestorEntity::Topic),
)]);
const PRODUCER: ClientConfigReaders = ClientConfigReaders::Only(&[ClientConfigEntity::Emitter(
    EmitterEntityKind::Kafka(KafkaEmitterEntity::Topic),
)]);

pub const BOOTSTRAP_SERVERS: ClientConfigKey =
    ClientConfigKey::required("bootstrap.servers", ClientConfigValue::String).driver();
pub const CLIENT_ID: ClientConfigKey =
    ClientConfigKey::optional("client.id", ClientConfigValue::String).driver();
pub const DELIVERY_TIMEOUT: ClientConfigKey =
    ClientConfigKey::optional("delivery.timeout.ms", ClientConfigValue::UnsignedInteger)
        .driver()
        .in_block(ClientConfigBlock::Emitter, PRODUCER);
pub const FETCH_MAX_BYTES: ClientConfigKey =
    ClientConfigKey::optional("fetch.max.bytes", ClientConfigValue::PositiveInteger)
        .driver()
        .in_block(ClientConfigBlock::Ingestor, CONSUMER);
pub const FETCH_WAIT_MAX: ClientConfigKey =
    ClientConfigKey::optional("fetch.wait.max.ms", ClientConfigValue::UnsignedInteger)
        .driver()
        .in_block(ClientConfigBlock::Ingestor, CONSUMER);
pub const HEARTBEAT_INTERVAL: ClientConfigKey =
    ClientConfigKey::optional("heartbeat.interval.ms", ClientConfigValue::PositiveInteger)
        .driver()
        .in_block(ClientConfigBlock::Ingestor, CONSUMER);
pub const LINGER: ClientConfigKey =
    ClientConfigKey::optional("linger.ms", ClientConfigValue::UnsignedInteger)
        .driver()
        .in_block(ClientConfigBlock::Emitter, PRODUCER);
pub const MAX_PARTITION_FETCH_BYTES: ClientConfigKey = ClientConfigKey::defaulted(
    "max.partition.fetch.bytes",
    ClientConfigValue::PositiveInteger,
    "1048576",
)
.driver()
.in_block(ClientConfigBlock::Ingestor, CONSUMER);
pub const MESSAGE_MAX_BYTES: ClientConfigKey =
    ClientConfigKey::optional("message.max.bytes", ClientConfigValue::PositiveInteger).driver();
pub const QUEUE_BUFFERING_MAX_KBYTES: ClientConfigKey = ClientConfigKey::defaulted(
    "queue.buffering.max.kbytes",
    ClientConfigValue::PositiveInteger,
    "1048576",
)
.driver()
.in_block(ClientConfigBlock::Emitter, PRODUCER);
pub const QUEUE_BUFFERING_MAX_MESSAGES: ClientConfigKey = ClientConfigKey::optional(
    "queue.buffering.max.messages",
    ClientConfigValue::UnsignedInteger,
)
.driver()
.in_block(ClientConfigBlock::Emitter, PRODUCER);
pub const QUEUED_MAX_MESSAGES_KBYTES: ClientConfigKey = ClientConfigKey::defaulted(
    "queued.max.messages.kbytes",
    ClientConfigValue::PositiveInteger,
    "65536",
)
.driver()
.in_block(ClientConfigBlock::Ingestor, CONSUMER);
pub const QUEUED_MIN_MESSAGES: ClientConfigKey = ClientConfigKey::defaulted(
    "queued.min.messages",
    ClientConfigValue::PositiveInteger,
    "100000",
)
.driver()
.in_block(ClientConfigBlock::Ingestor, CONSUMER);
pub const RECEIVE_MESSAGE_MAX_BYTES: ClientConfigKey = ClientConfigKey::optional(
    "receive.message.max.bytes",
    ClientConfigValue::PositiveInteger,
)
.driver();
pub const SASL_MECHANISM: ClientConfigKey =
    ClientConfigKey::optional("sasl.mechanism", ClientConfigValue::String).driver();
pub const SASL_OAUTHBEARER_CONFIG: ClientConfigKey =
    ClientConfigKey::optional("sasl.oauthbearer.config", ClientConfigValue::String)
        .secret()
        .driver();
pub const SASL_PASSWORD: ClientConfigKey =
    ClientConfigKey::optional("sasl.password", ClientConfigValue::String)
        .secret()
        .driver();
pub const SASL_USERNAME: ClientConfigKey =
    ClientConfigKey::optional("sasl.username", ClientConfigValue::String)
        .secret()
        .driver();
pub const SECURITY_PROTOCOL: ClientConfigKey =
    ClientConfigKey::optional("security.protocol", ClientConfigValue::String).driver();
pub const SESSION_TIMEOUT: ClientConfigKey =
    ClientConfigKey::optional("session.timeout.ms", ClientConfigValue::PositiveInteger)
        .driver()
        .in_block(ClientConfigBlock::Ingestor, CONSUMER);
pub const SOCKET_TIMEOUT: ClientConfigKey =
    ClientConfigKey::optional("socket.timeout.ms", ClientConfigValue::Milliseconds).driver();
pub const SSL_CA_LOCATION: ClientConfigKey = ClientConfigKey::optional(
    "ssl.ca.location",
    ClientConfigValue::File(ClientConfigFile::MountedFile),
)
.driver();
pub const SSL_CERTIFICATE_LOCATION: ClientConfigKey = ClientConfigKey::optional(
    "ssl.certificate.location",
    ClientConfigValue::File(ClientConfigFile::MountedFile),
)
.driver();
pub const SSL_KEY_LOCATION: ClientConfigKey = ClientConfigKey::optional(
    "ssl.key.location",
    ClientConfigValue::File(ClientConfigFile::MountedFile),
)
.driver();
pub const SSL_KEY_PASSWORD: ClientConfigKey =
    ClientConfigKey::optional("ssl.key.password", ClientConfigValue::String)
        .secret()
        .driver();
pub const SSL_KEY_PEM: ClientConfigKey =
    ClientConfigKey::optional("ssl.key.pem", ClientConfigValue::String)
        .secret()
        .driver();

/// Reserved librdkafka keys owned by Nervix rather than client configuration.
pub const RESERVED_AUTO_OFFSET_RESET: &str = "auto.offset.reset";
pub const RESERVED_DELIVERY_REPORT_ONLY_ERROR: &str = "delivery.report.only.error";
pub const RESERVED_ENABLE_AUTO_COMMIT: &str = "enable.auto.commit";
pub const RESERVED_ENABLE_PARTITION_EOF: &str = "enable.partition.eof";
pub const RESERVED_GROUP_ID: &str = "group.id";

/// The other names librdkafka reads for its properties, each with the name a Kafka client accepts
/// instead: the Apache Kafka Java client's, which librdkafka reads as an alias. Sorted by the name
/// refused, as read from the property table of librdkafka 2.12.1, which the Kafka connector links
/// and whose own name lookup its tests hold these pairs to.
pub const LIBRDKAFKA_ALIASES: &[ClientConfigAlias] = &[
    ClientConfigAlias {
        alias: "compression.codec",
        accepted: "compression.type",
    },
    ClientConfigAlias {
        alias: "fetch.message.max.bytes",
        accepted: "max.partition.fetch.bytes",
    },
    ClientConfigAlias {
        alias: "max.in.flight",
        accepted: "max.in.flight.requests.per.connection",
    },
    ClientConfigAlias {
        alias: "message.send.max.retries",
        accepted: "retries",
    },
    ClientConfigAlias {
        alias: "message.timeout.ms",
        accepted: "delivery.timeout.ms",
    },
    ClientConfigAlias {
        alias: "metadata.broker.list",
        accepted: "bootstrap.servers",
    },
    ClientConfigAlias {
        alias: "queue.buffering.max.ms",
        accepted: "linger.ms",
    },
    ClientConfigAlias {
        alias: "request.required.acks",
        accepted: "acks",
    },
    ClientConfigAlias {
        alias: "sasl.mechanisms",
        accepted: "sasl.mechanism",
    },
    ClientConfigAlias {
        alias: "sasl.oauthbearer.client.id",
        accepted: "sasl.oauthbearer.client.credentials.client.id",
    },
    ClientConfigAlias {
        alias: "sasl.oauthbearer.client.secret",
        accepted: "sasl.oauthbearer.client.credentials.client.secret",
    },
];

/// librdkafka reads a key that names none of its global properties as a property of the default
/// topic configuration, after stripping a leading `topic.`, so that spelling would be a second
/// name for each default-topic property. Its own global properties whose names begin with the
/// prefix, as read from librdkafka 2.12.1's property table, stay what they are.
pub const LIBRDKAFKA_TOPIC_PREFIX: ClientConfigStrippedPrefix = ClientConfigStrippedPrefix {
    prefix: "topic.",
    properties: &[
        "topic.blacklist",
        "topic.metadata.propagation.max.ms",
        "topic.metadata.refresh.fast.cnt",
        "topic.metadata.refresh.fast.interval.ms",
        "topic.metadata.refresh.interval.ms",
        "topic.metadata.refresh.sparse",
    ],
};

/// The Kafka client configuration schema, shared by validation, completion, inspection and the
/// Kafka connector itself.
pub const CLIENT_CONFIG: ClientConfigSchema = ClientConfigSchema::new(
    &[
        BOOTSTRAP_SERVERS,
        CLIENT_ID,
        DELIVERY_TIMEOUT,
        FETCH_MAX_BYTES,
        FETCH_WAIT_MAX,
        HEARTBEAT_INTERVAL,
        LINGER,
        MAX_PARTITION_FETCH_BYTES,
        MESSAGE_MAX_BYTES,
        QUEUE_BUFFERING_MAX_KBYTES,
        QUEUE_BUFFERING_MAX_MESSAGES,
        QUEUED_MAX_MESSAGES_KBYTES,
        QUEUED_MIN_MESSAGES,
        RECEIVE_MESSAGE_MAX_BYTES,
        SASL_MECHANISM,
        SASL_OAUTHBEARER_CONFIG,
        SASL_PASSWORD,
        SASL_USERNAME,
        SECURITY_PROTOCOL,
        SESSION_TIMEOUT,
        SOCKET_TIMEOUT,
        SSL_CA_LOCATION,
        SSL_CERTIFICATE_LOCATION,
        SSL_KEY_LOCATION,
        SSL_KEY_PASSWORD,
        SSL_KEY_PEM,
    ],
    &[ClientConfigNamespace::All],
    &[
        RESERVED_AUTO_OFFSET_RESET,
        RESERVED_DELIVERY_REPORT_ONLY_ERROR,
        RESERVED_ENABLE_AUTO_COMMIT,
        RESERVED_ENABLE_PARTITION_EOF,
        RESERVED_GROUP_ID,
    ],
)
.with_statement_keys(&[ClientConfigStatementKey {
    key: RESERVED_AUTO_OFFSET_RESET,
    clause: "START AT on the consumer group of the KAFKA TOPIC ingestor",
}])
.with_driver_aliases(LIBRDKAFKA_ALIASES, Some(LIBRDKAFKA_TOPIC_PREFIX));

/// The unified name declaration of the Kafka connector.
pub struct KafkaDeclarations;

impl ConnectorDeclarations for KafkaDeclarations {
    const DEFINED_NAMES: ConnectorDefinedNames = ConnectorDefinedNames {
        connector: ConnectorKind::Kafka,
        clients: &[ConnectorClientDeclaration {
            connector: ConnectorKind::Kafka,
            schema: CLIENT_CONFIG,
            constraints: &[],
        }],
        properties: &[],
        values: &[],
    };
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use nervix_connector_declarations::ClientConfigOwner;

    use super::*;

    #[test]
    fn defined_names_declare_driver_only_keys_pass_through_and_reserved_keys() {
        let names = KafkaDeclarations::DEFINED_NAMES;
        assert_eq!(names.connector, ConnectorKind::Kafka);
        assert_eq!(names.clients.len(), 1);
        let schema = names.clients[0].schema;
        assert_eq!(schema, CLIENT_CONFIG);
        assert!(
            schema
                .keys()
                .iter()
                .all(|key| key.owner == ClientConfigOwner::Driver)
        );
        assert_eq!(schema.namespaces(), &[ClientConfigNamespace::All]);
        assert!(schema.reserved().contains(&RESERVED_GROUP_ID));
        assert_eq!(schema.aliases(), LIBRDKAFKA_ALIASES);
        assert_eq!(schema.stripped_prefix(), Some(LIBRDKAFKA_TOPIC_PREFIX));
        assert!(names.properties.is_empty());
        assert!(names.values.is_empty());
    }
}
