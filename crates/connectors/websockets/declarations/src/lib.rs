//! Driver-free declaration of the names the WebSockets connector defines.
//!
//! Layer: connector declarations.
//! - **Owns.** The WebSockets client `CONFIG` keys, types, defaults and scheme conditions exposed
//!   through [`ConnectorDeclarations`].
//! - **Depends on.** [`nervix_connector_declarations`].
//! - **Must not know.** Tungstenite, sockets, signaling execution, Models or registry decisions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        connector_declarations,
        reason = "owns the driver-free WebSockets connector declarations"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::connector(
        declaration,
        reason = "declares the names the WebSockets connector defines without its driver"
    )
)]

use nervix_connector_declarations::{
    ClientConfigKey, ClientConfigSchema, ClientConfigValue, ConnectorClientDeclaration,
    ConnectorDeclarations, ConnectorDefinedNames, ConnectorKind,
};

pub const CONNECT_TIMEOUT: ClientConfigKey = ClientConfigKey::CONNECT_TIMEOUT;
pub const ENDPOINT: ClientConfigKey =
    ClientConfigKey::required("endpoint", ClientConfigValue::Url(&["ws", "wss"]));
pub const HANDSHAKE_BUFFER_CAPACITY: ClientConfigKey = ClientConfigKey::defaulted(
    "handshake_buffer_capacity",
    ClientConfigValue::PositiveInteger,
    "16",
);
pub const IDLE_TIMEOUT: ClientConfigKey = ClientConfigKey::IDLE_TIMEOUT;
pub const MAX_FRAME_SIZE: ClientConfigKey = ClientConfigKey::defaulted(
    "max_frame_size",
    ClientConfigValue::PositiveInteger,
    "16777216",
);
pub const MAX_MESSAGE_SIZE: ClientConfigKey = ClientConfigKey::defaulted(
    "max_message_size",
    ClientConfigValue::PositiveInteger,
    "67108864",
);
pub const PING_INTERVAL: ClientConfigKey =
    ClientConfigKey::optional("ping_interval_ms", ClientConfigValue::Milliseconds);
pub const TLS_CA: ClientConfigKey = ClientConfigKey::TLS_CA.only_for_scheme(ENDPOINT.name, "wss");
pub const TLS_CERT: ClientConfigKey =
    ClientConfigKey::TLS_CERT.only_for_scheme(ENDPOINT.name, "wss");
pub const TLS_KEY: ClientConfigKey = ClientConfigKey::TLS_KEY.only_for_scheme(ENDPOINT.name, "wss");
pub const WRITE_BUFFER_SIZE: ClientConfigKey = ClientConfigKey::defaulted(
    "write_buffer_size",
    ClientConfigValue::UnsignedInteger,
    "131072",
);

/// The WebSockets client configuration schema, shared by validation, completion, inspection and
/// the WebSockets connector itself.
pub const CLIENT_CONFIG: ClientConfigSchema = ClientConfigSchema::new(
    &[
        CONNECT_TIMEOUT,
        ENDPOINT,
        HANDSHAKE_BUFFER_CAPACITY,
        IDLE_TIMEOUT,
        MAX_FRAME_SIZE,
        MAX_MESSAGE_SIZE,
        PING_INTERVAL,
        TLS_CA,
        TLS_CERT,
        TLS_KEY,
        WRITE_BUFFER_SIZE,
    ],
    &[],
    &[],
);

/// The unified name declaration of the WebSockets connector.
pub struct WebsocketsDeclarations;

impl ConnectorDeclarations for WebsocketsDeclarations {
    const DEFINED_NAMES: ConnectorDefinedNames = ConnectorDefinedNames {
        connector: ConnectorKind::Websockets,
        clients: &[ConnectorClientDeclaration {
            connector: ConnectorKind::Websockets,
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
    use super::*;

    #[test]
    fn defined_names_expose_websockets_client_schema_and_empty_properties_and_values() {
        let names = WebsocketsDeclarations::DEFINED_NAMES;
        assert_eq!(names.connector, ConnectorKind::Websockets);
        assert_eq!(names.clients.len(), 1);
        assert_eq!(names.clients[0].schema, CLIENT_CONFIG);
        assert_eq!(names.clients[0].schema.keys().len(), 11);
        assert!(names.properties.is_empty());
        assert!(names.values.is_empty());
    }
}
