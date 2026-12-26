//! Driver-free declaration of the names the ZeroMQ connector defines.
//!
//! Layer: connector declarations.
//! - **Owns.** The ZeroMQ client `CONFIG` keys, listening choice conditions and types exposed
//!   through [`ConnectorDeclarations`].
//! - **Depends on.** [`nervix_connector_declarations`].
//! - **Must not know.** ZMTP sockets, Models, registry decisions or runtime pull/push tasks.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        connector_declarations,
        reason = "owns the driver-free ZeroMQ connector declarations"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::connector(
        declaration,
        reason = "declares the names the ZeroMQ connector defines without its driver"
    )
)]

use nervix_connector_declarations::{
    ClientConfigKey, ClientConfigSchema, ClientConfigValue, ConnectorClientDeclaration,
    ConnectorDeclarations, ConnectorDefinedNames, ConnectorKind,
};

/// The `bind` value of a client whose sockets listen for their peers.
pub const LISTENING: &[&str] = &["true"];

pub const ADDR: ClientConfigKey = ClientConfigKey::required("addr", ClientConfigValue::String);
pub const BIND: ClientConfigKey = ClientConfigKey::optional("bind", ClientConfigValue::Boolean);
pub const CONNECT_TIMEOUT: ClientConfigKey = ClientConfigKey::CONNECT_TIMEOUT;
pub const HANDSHAKE_TIMEOUT: ClientConfigKey = ClientConfigKey::HANDSHAKE_TIMEOUT
    .as_required()
    .only_for_choice(BIND.name, LISTENING);
pub const MAX_CONNECTIONS: ClientConfigKey =
    ClientConfigKey::required("max_connections", ClientConfigValue::PositiveInteger)
        .only_for_choice(BIND.name, LISTENING);
pub const MAX_MESSAGE_SIZE: ClientConfigKey =
    ClientConfigKey::required("max_message_size", ClientConfigValue::PositiveInteger);
pub const TIMEOUT: ClientConfigKey = ClientConfigKey::TIMEOUT;

/// The ZeroMQ client configuration schema, shared by validation, completion, inspection and the
/// ZeroMQ connector itself.
pub const CLIENT_CONFIG: ClientConfigSchema = ClientConfigSchema::new(
    &[
        ADDR,
        BIND,
        CONNECT_TIMEOUT,
        HANDSHAKE_TIMEOUT,
        MAX_CONNECTIONS,
        MAX_MESSAGE_SIZE,
        TIMEOUT,
    ],
    &[],
    &[],
);

/// The unified name declaration of the ZeroMQ connector.
pub struct ZeroMqDeclarations;

impl ConnectorDeclarations for ZeroMqDeclarations {
    const DEFINED_NAMES: ConnectorDefinedNames = ConnectorDefinedNames {
        connector: ConnectorKind::ZeroMq,
        clients: &[ConnectorClientDeclaration {
            connector: ConnectorKind::ZeroMq,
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
    fn defined_names_expose_zeromq_client_schema_and_empty_properties_and_values() {
        let names = ZeroMqDeclarations::DEFINED_NAMES;
        assert_eq!(names.connector, ConnectorKind::ZeroMq);
        assert_eq!(names.clients.len(), 1);
        assert_eq!(names.clients[0].schema, CLIENT_CONFIG);
        assert_eq!(names.clients[0].schema.keys().len(), 7);
        assert!(names.properties.is_empty());
        assert!(names.values.is_empty());
    }
}
