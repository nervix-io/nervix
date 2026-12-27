//! Driver-free declaration of the names the RabbitMQ connector defines.
//!
//! Layer: connector declarations.
//! - **Owns.** The RabbitMQ client `CONFIG` keys, readers, types and defaults, and the AMQP
//!   emitter `PROPERTIES` names and types for `RABBITMQ QUEUE` and `RABBITMQ EXCHANGE`, exposed
//!   through [`ConnectorDeclarations`].
//! - **Depends on.** [`nervix_connector_declarations`].
//! - **Must not know.** Lapin, AMQP framing, Models, registry decisions or runtime channels.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        connector_declarations,
        reason = "owns the driver-free RabbitMQ connector declarations"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::connector(
        declaration,
        reason = "declares the names the RabbitMQ connector defines without its driver"
    )
)]

use nervix_connector_declarations::{
    ClientConfigBlock, ClientConfigEntity, ClientConfigKey, ClientConfigReaders,
    ClientConfigSchema, ClientConfigValue, ConnectorClientDeclaration, ConnectorDeclarations,
    ConnectorDefinedNames, ConnectorKind, EmitterEntityKind, EmitterPropertiesDeclaration,
    IngestorEntityKind, PropertyDeclaration, PropertyType, RabbitMqEmitterEntity,
    RabbitMqIngestorEntity,
};

const QUEUE_INGESTOR: ClientConfigReaders =
    ClientConfigReaders::Only(&[ClientConfigEntity::Ingestor(IngestorEntityKind::RabbitMq(
        RabbitMqIngestorEntity::Queue,
    ))]);

pub const ADDR: ClientConfigKey =
    ClientConfigKey::required("addr", ClientConfigValue::DriverAddress);
pub const CONNECT_TIMEOUT: ClientConfigKey = ClientConfigKey::CONNECT_TIMEOUT;
/// The largest delivery body Lapin assembles for a `RABBITMQ QUEUE` ingestor, in bytes.
pub const MAX_MESSAGE_SIZE: ClientConfigKey =
    ClientConfigKey::required("max_message_size", ClientConfigValue::PositiveInteger)
        .in_block(ClientConfigBlock::Ingestor, QUEUE_INGESTOR);
/// The most deliveries Lapin holds for a `MODE NO ACK` ingestor before it stops reading the
/// connection.
pub const NO_ACK_BUFFER_MESSAGES: ClientConfigKey = ClientConfigKey::defaulted(
    "no_ack_buffer_messages",
    ClientConfigValue::PositiveInteger,
    "8",
)
.in_block(ClientConfigBlock::Ingestor, QUEUE_INGESTOR);
pub const TIMEOUT: ClientConfigKey = ClientConfigKey::TIMEOUT;
pub const TLS_CA: ClientConfigKey = ClientConfigKey::TLS_CA.only_for_scheme(ADDR.name, "amqps");
pub const TLS_CERT: ClientConfigKey = ClientConfigKey::TLS_CERT.only_for_scheme(ADDR.name, "amqps");
pub const TLS_KEY: ClientConfigKey = ClientConfigKey::TLS_KEY.only_for_scheme(ADDR.name, "amqps");

/// The RabbitMQ client configuration schema, shared by validation, completion, inspection and the
/// RabbitMQ connector itself.
pub const CLIENT_CONFIG: ClientConfigSchema = ClientConfigSchema::new(
    &[
        ADDR,
        CONNECT_TIMEOUT,
        MAX_MESSAGE_SIZE,
        NO_ACK_BUFFER_MESSAGES,
        TIMEOUT,
        TLS_CA,
        TLS_CERT,
        TLS_KEY,
    ],
    &[],
    &[],
);

/// Every AMQP Basic property an emitter `PROPERTIES` clause may set, mapped directly to Lapin's
/// `BasicProperties` setter.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RabbitMqProperty {
    ContentType,
    ContentEncoding,
    MessageId,
    CorrelationId,
    ReplyTo,
    Expiration,
    Priority,
    Type,
    AppId,
    UserId,
}

impl RabbitMqProperty {
    pub const fn declaration(self) -> PropertyDeclaration {
        match self {
            Self::ContentType => PropertyDeclaration {
                name: "content_type",
                ty: PropertyType::String,
            },
            Self::ContentEncoding => PropertyDeclaration {
                name: "content_encoding",
                ty: PropertyType::String,
            },
            Self::MessageId => PropertyDeclaration {
                name: "message_id",
                ty: PropertyType::String,
            },
            Self::CorrelationId => PropertyDeclaration {
                name: "correlation_id",
                ty: PropertyType::String,
            },
            Self::ReplyTo => PropertyDeclaration {
                name: "reply_to",
                ty: PropertyType::String,
            },
            Self::Expiration => PropertyDeclaration {
                name: "expiration",
                ty: PropertyType::String,
            },
            Self::Priority => PropertyDeclaration {
                name: "priority",
                ty: PropertyType::U8,
            },
            Self::Type => PropertyDeclaration {
                name: "type",
                ty: PropertyType::String,
            },
            Self::AppId => PropertyDeclaration {
                name: "app_id",
                ty: PropertyType::String,
            },
            Self::UserId => PropertyDeclaration {
                name: "user_id",
                ty: PropertyType::String,
            },
        }
    }

    pub const fn name(self) -> &'static str {
        self.declaration().name
    }

    /// Resolves a declared `PROPERTIES` name to its typed RabbitMQ property variant.
    pub fn from_name(name: &str) -> Option<Self> {
        const ALL: [RabbitMqProperty; 10] = [
            RabbitMqProperty::ContentType,
            RabbitMqProperty::ContentEncoding,
            RabbitMqProperty::MessageId,
            RabbitMqProperty::CorrelationId,
            RabbitMqProperty::ReplyTo,
            RabbitMqProperty::Expiration,
            RabbitMqProperty::Priority,
            RabbitMqProperty::Type,
            RabbitMqProperty::AppId,
            RabbitMqProperty::UserId,
        ];
        ALL.into_iter().find(|property| property.name() == name)
    }
}

/// AMQP Basic properties shared by `RABBITMQ QUEUE` and `RABBITMQ EXCHANGE` emitters.
pub const EMITTER_PROPERTIES: &[PropertyDeclaration] = &[
    RabbitMqProperty::ContentType.declaration(),
    RabbitMqProperty::ContentEncoding.declaration(),
    RabbitMqProperty::MessageId.declaration(),
    RabbitMqProperty::CorrelationId.declaration(),
    RabbitMqProperty::ReplyTo.declaration(),
    RabbitMqProperty::Expiration.declaration(),
    RabbitMqProperty::Priority.declaration(),
    RabbitMqProperty::Type.declaration(),
    RabbitMqProperty::AppId.declaration(),
    RabbitMqProperty::UserId.declaration(),
];

/// The unified name declaration of the RabbitMQ connector.
pub struct RabbitMqDeclarations;

impl ConnectorDeclarations for RabbitMqDeclarations {
    const DEFINED_NAMES: ConnectorDefinedNames = ConnectorDefinedNames {
        connector: ConnectorKind::RabbitMq,
        clients: &[ConnectorClientDeclaration {
            connector: ConnectorKind::RabbitMq,
            schema: CLIENT_CONFIG,
            constraints: &[],
        }],
        properties: &[
            EmitterPropertiesDeclaration {
                entity: EmitterEntityKind::RabbitMq(RabbitMqEmitterEntity::Queue),
                properties: EMITTER_PROPERTIES,
            },
            EmitterPropertiesDeclaration {
                entity: EmitterEntityKind::RabbitMq(RabbitMqEmitterEntity::Exchange),
                properties: EMITTER_PROPERTIES,
            },
        ],
        values: &[],
    };
}
