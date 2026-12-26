//! Driver-free declaration of the names the MQTT connector defines.
//!
//! Layer: connector declarations.
//! - **Owns.** The MQTT client `CONFIG` keys, types, defaults and confidentiality, and the
//!   `MQTT TOPIC` emitter `PROPERTIES` names and types, exposed through [`ConnectorDeclarations`].
//! - **Depends on.** [`nervix_connector_declarations`].
//! - **Must not know.** The MQTT driver, Models, registry decisions or runtime connections.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        connector_declarations,
        reason = "owns the driver-free MQTT connector declarations"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::connector(
        declaration,
        reason = "declares the names the MQTT connector defines without its driver"
    )
)]

use nervix_connector_declarations::{
    ClientConfigBlock, ClientConfigEntity, ClientConfigKey, ClientConfigReaders,
    ClientConfigSchema, ClientConfigValue, ConnectorClientDeclaration, ConnectorDeclarations,
    ConnectorDefinedNames, ConnectorKind, EmitterEntityKind, EmitterPropertiesDeclaration,
    IngestorEntityKind, MqttEmitterEntity, MqttIngestorEntity, PropertyDeclaration, PropertyType,
};

/// The broker every connection dials. A connection reads only its scheme, host and port.
pub const ADDR: ClientConfigKey =
    ClientConfigKey::required("addr", ClientConfigValue::HostPortUrl(&["mqtt", "mqtts"]));
/// The identity template every connection renders: its `{{instance}}` placeholder renders the
/// index of the ingestor instance that connects, and an emitter connects as instance 0.
pub const CLIENT_ID: ClientConfigKey =
    ClientConfigKey::optional("client_id", ClientConfigValue::String);
/// The keep-alive every `CONNECT` asks for, in whole seconds written as milliseconds: 60 seconds
/// where omitted.
pub const KEEP_ALIVE: ClientConfigKey =
    ClientConfigKey::defaulted("keep_alive_ms", ClientConfigValue::Milliseconds, "60000");
/// The largest complete publish an ingestor admits, its topic, properties and framing included:
/// 10,240 bytes where omitted. Emitters receive no publish.
pub const MAX_PACKET_SIZE: ClientConfigKey = ClientConfigKey::defaulted(
    "max_packet_size",
    ClientConfigValue::PositiveInteger,
    "10240",
)
.in_block(
    ClientConfigBlock::Ingestor,
    ClientConfigReaders::Only(&[ClientConfigEntity::Ingestor(IngestorEntityKind::Mqtt(
        MqttIngestorEntity::Topic,
    ))]),
);
/// The password every `CONNECT` carries, which public inspection redacts.
pub const PASSWORD: ClientConfigKey =
    ClientConfigKey::optional("password", ClientConfigValue::String).secret();
pub const TLS_CA: ClientConfigKey = ClientConfigKey::TLS_CA.exactly_for_scheme(ADDR.name, "mqtts");
pub const TLS_CERT: ClientConfigKey = ClientConfigKey::TLS_CERT.only_for_scheme(ADDR.name, "mqtts");
pub const TLS_KEY: ClientConfigKey = ClientConfigKey::TLS_KEY.only_for_scheme(ADDR.name, "mqtts");
/// The username every `CONNECT` carries.
pub const USERNAME: ClientConfigKey =
    ClientConfigKey::optional("username", ClientConfigValue::String);

/// The MQTT client configuration schema, shared by validation, completion, inspection and the
/// MQTT connector itself.
pub const CLIENT_CONFIG: ClientConfigSchema = ClientConfigSchema::new(
    &[
        ADDR,
        CLIENT_ID,
        KEEP_ALIVE,
        MAX_PACKET_SIZE,
        PASSWORD,
        TLS_CA,
        TLS_CERT,
        TLS_KEY,
        USERNAME,
    ],
    &[],
    &[],
);

/// Every `PROPERTIES` key an `MQTT TOPIC` emitter declares, mapped directly to its wire field.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MqttProperty {
    ContentType,
    MessageExpiry,
    ResponseTopic,
    CorrelationData,
}

impl MqttProperty {
    pub const fn declaration(self) -> PropertyDeclaration {
        match self {
            Self::ContentType => PropertyDeclaration {
                name: "content_type",
                ty: PropertyType::String,
            },
            Self::MessageExpiry => PropertyDeclaration {
                name: "message_expiry",
                ty: PropertyType::U32,
            },
            Self::ResponseTopic => PropertyDeclaration {
                name: "response_topic",
                ty: PropertyType::String,
            },
            Self::CorrelationData => PropertyDeclaration {
                name: "correlation_data",
                ty: PropertyType::Bytes,
            },
        }
    }

    pub const fn name(self) -> &'static str {
        self.declaration().name
    }

    /// Resolves a declared `PROPERTIES` name to its typed MQTT property variant.
    pub fn from_name(name: &str) -> Option<Self> {
        const ALL: [MqttProperty; 4] = [
            MqttProperty::ContentType,
            MqttProperty::MessageExpiry,
            MqttProperty::ResponseTopic,
            MqttProperty::CorrelationData,
        ];
        ALL.into_iter().find(|property| property.name() == name)
    }
}

/// The closed `PROPERTIES` table declared for `MQTT TOPIC` emitters.
pub const EMITTER_PROPERTIES: &[PropertyDeclaration] = &[
    MqttProperty::ContentType.declaration(),
    MqttProperty::MessageExpiry.declaration(),
    MqttProperty::ResponseTopic.declaration(),
    MqttProperty::CorrelationData.declaration(),
];

/// The unified name declaration of the MQTT connector.
pub struct MqttDeclarations;

impl ConnectorDeclarations for MqttDeclarations {
    const DEFINED_NAMES: ConnectorDefinedNames = ConnectorDefinedNames {
        connector: ConnectorKind::Mqtt,
        clients: &[ConnectorClientDeclaration {
            connector: ConnectorKind::Mqtt,
            schema: CLIENT_CONFIG,
            constraints: &[],
        }],
        properties: &[EmitterPropertiesDeclaration {
            entity: EmitterEntityKind::Mqtt(MqttEmitterEntity::Topic),
            properties: EMITTER_PROPERTIES,
        }],
        values: &[],
    };
}
