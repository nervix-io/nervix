//! Driver-free declaration of the names the Redis connector defines.
//!
//! Layer: connector declarations.
//! - **Owns.** The Redis client `CONFIG` keys, readers, types, defaults and confidentiality
//!   exposed through [`ConnectorDeclarations`].
//! - **Depends on.** [`nervix_connector_declarations`].
//! - **Must not know.** The Redis driver, RESP framing, Models, registry decisions or runtime
//!   pools.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        connector_declarations,
        reason = "owns the driver-free Redis connector declarations"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::connector(
        declaration,
        reason = "declares the names the Redis connector defines without its driver"
    )
)]

use nervix_connector_declarations::{
    ClientConfigBlock, ClientConfigEntity, ClientConfigKey, ClientConfigReaders,
    ClientConfigSchema, ClientConfigValue, ConnectorClientDeclaration, ConnectorDeclarations,
    ConnectorDefinedNames, ConnectorKind, EmitterEntityKind, RedisEmitterEntity,
};

pub const ADDR: ClientConfigKey =
    ClientConfigKey::required("addr", ClientConfigValue::DriverAddress);
pub const CONNECT_TIMEOUT: ClientConfigKey = ClientConfigKey::CONNECT_TIMEOUT;
pub const IDLE_TIMEOUT: ClientConfigKey = ClientConfigKey::IDLE_TIMEOUT;
pub const MAX_MESSAGE_SIZE: ClientConfigKey =
    ClientConfigKey::optional("max_message_size", ClientConfigValue::PositiveInteger);
pub const POOL_IDLE_TIMEOUT: ClientConfigKey = ClientConfigKey::defaulted(
    "pool_idle_timeout_ms",
    ClientConfigValue::Milliseconds,
    "600000",
);
pub const POOL_MAX_LIFETIME: ClientConfigKey = ClientConfigKey::defaulted(
    "pool_max_lifetime_ms",
    ClientConfigValue::Milliseconds,
    "1800000",
);
pub const TIMEOUT: ClientConfigKey = ClientConfigKey::TIMEOUT.in_block(
    ClientConfigBlock::Emitter,
    ClientConfigReaders::Only(&[ClientConfigEntity::Emitter(EmitterEntityKind::Redis(
        RedisEmitterEntity::PubSub,
    ))]),
);
pub const TLS_CA: ClientConfigKey = ClientConfigKey::TLS_CA;
pub const TLS_CERT: ClientConfigKey = ClientConfigKey::TLS_CERT;
pub const TLS_KEY: ClientConfigKey = ClientConfigKey::TLS_KEY;

/// The Redis client configuration schema, shared by validation, completion, inspection and the
/// Redis connector itself.
pub const CLIENT_CONFIG: ClientConfigSchema = ClientConfigSchema::new(
    &[
        ADDR,
        CONNECT_TIMEOUT,
        IDLE_TIMEOUT,
        MAX_MESSAGE_SIZE,
        POOL_IDLE_TIMEOUT,
        POOL_MAX_LIFETIME,
        TIMEOUT,
        TLS_CA,
        TLS_CERT,
        TLS_KEY,
    ],
    &[],
    &[],
);

/// The unified name declaration of the Redis connector.
pub struct RedisDeclarations;

impl ConnectorDeclarations for RedisDeclarations {
    const DEFINED_NAMES: ConnectorDefinedNames = ConnectorDefinedNames {
        connector: ConnectorKind::Redis,
        clients: &[ConnectorClientDeclaration {
            connector: ConnectorKind::Redis,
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
    fn defined_names_expose_redis_client_schema_and_empty_properties_and_values() {
        let names = RedisDeclarations::DEFINED_NAMES;
        assert_eq!(names.connector, ConnectorKind::Redis);
        assert_eq!(names.clients.len(), 1);
        assert_eq!(names.clients[0].schema, CLIENT_CONFIG);
        assert_eq!(names.clients[0].schema.keys().len(), 10);
        assert!(names.properties.is_empty());
        assert!(names.values.is_empty());
    }
}
