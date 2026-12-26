//! Driver-free declaration of the names the MySQL connector defines.
//!
//! Layer: connector declarations.
//! - **Owns.** The MySQL client `CONFIG` keys, types, defaults and confidentiality exposed through
//!   [`ConnectorDeclarations`].
//! - **Depends on.** [`nervix_connector_declarations`].
//! - **Must not know.** The MySQL driver, Models, registry decisions or runtime pools.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        connector_declarations,
        reason = "owns the driver-free MySQL connector declarations"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::connector(
        declaration,
        reason = "declares the names the MySQL connector defines without its driver"
    )
)]

use nervix_connector_declarations::{
    ClientConfigKey, ClientConfigSchema, ClientConfigValue, ConnectorClientDeclaration,
    ConnectorDeclarations, ConnectorDefinedNames, ConnectorKind,
};

pub const ADDR: ClientConfigKey =
    ClientConfigKey::required("addr", ClientConfigValue::DriverAddress);
pub const POOL_ACQUIRE_TIMEOUT: ClientConfigKey =
    ClientConfigKey::POOL_ACQUIRE_TIMEOUT.as_defaulted("30000");
pub const POOL_IDLE_TIMEOUT: ClientConfigKey = ClientConfigKey::defaulted(
    "pool_idle_timeout_ms",
    ClientConfigValue::NonnegativeMilliseconds,
    "0",
);
pub const POOL_MAINTENANCE_INTERVAL: ClientConfigKey = ClientConfigKey::defaulted(
    "pool_maintenance_interval_ms",
    ClientConfigValue::Milliseconds,
    "1000",
);
pub const POOL_MAX_LIFETIME: ClientConfigKey = ClientConfigKey::optional(
    "pool_max_lifetime_ms",
    ClientConfigValue::WholeSecondsMilliseconds,
);
pub const TIMEOUT: ClientConfigKey = ClientConfigKey::TIMEOUT;
pub const TLS_CA: ClientConfigKey = ClientConfigKey::TLS_CA;
pub const TLS_CERT: ClientConfigKey = ClientConfigKey::TLS_CERT;
pub const TLS_KEY: ClientConfigKey = ClientConfigKey::TLS_KEY;

/// The MySQL client configuration schema, shared by validation, completion, inspection and the
/// MySQL connector itself.
pub const CLIENT_CONFIG: ClientConfigSchema = ClientConfigSchema::new(
    &[
        ADDR,
        POOL_ACQUIRE_TIMEOUT,
        POOL_IDLE_TIMEOUT,
        POOL_MAINTENANCE_INTERVAL,
        POOL_MAX_LIFETIME,
        TIMEOUT,
        TLS_CA,
        TLS_CERT,
        TLS_KEY,
    ],
    &[],
    &[],
);

/// The unified name declaration of the MySQL connector.
pub struct MySqlDeclarations;

impl ConnectorDeclarations for MySqlDeclarations {
    const DEFINED_NAMES: ConnectorDefinedNames = ConnectorDefinedNames {
        connector: ConnectorKind::MySql,
        clients: &[ConnectorClientDeclaration {
            connector: ConnectorKind::MySql,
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
    fn defined_names_expose_mysql_client_schema_and_empty_properties_and_values() {
        let names = MySqlDeclarations::DEFINED_NAMES;
        assert_eq!(names.connector, ConnectorKind::MySql);
        assert_eq!(names.clients.len(), 1);
        assert_eq!(names.clients[0].schema, CLIENT_CONFIG);
        assert_eq!(names.clients[0].schema.keys().len(), 9);
        assert!(names.properties.is_empty());
        assert!(names.values.is_empty());
    }
}
