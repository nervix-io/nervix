//! Driver-free declaration of the names the ClickHouse connector defines.
//!
//! Layer: connector declarations.
//! - **Owns.** The ClickHouse client `CONFIG` keys, types, defaults and confidentiality exposed
//!   through [`ConnectorDeclarations`].
//! - **Depends on.** [`nervix_connector_declarations`].
//! - **Must not know.** The ClickHouse driver, HTTP client, Models, registry decisions or runtime.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        connector_declarations,
        reason = "owns the driver-free ClickHouse connector declarations"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::connector(
        declaration,
        reason = "declares the names the ClickHouse connector defines without its driver"
    )
)]

use nervix_connector_declarations::{
    ClientConfigKey, ClientConfigSchema, ClientConfigValue, ConnectorClientDeclaration,
    ConnectorDeclarations, ConnectorDefinedNames, ConnectorKind,
};

pub const ADDR: ClientConfigKey =
    ClientConfigKey::required("addr", ClientConfigValue::Url(&["http", "https"]));
pub const DATABASE: ClientConfigKey =
    ClientConfigKey::optional("database", ClientConfigValue::String);
pub const PASSWORD: ClientConfigKey =
    ClientConfigKey::optional("password", ClientConfigValue::String).secret();
pub const POOL_IDLE_TIMEOUT: ClientConfigKey = ClientConfigKey::defaulted(
    "pool_idle_timeout_ms",
    ClientConfigValue::Milliseconds,
    "2000",
);
pub const TCP_KEEPALIVE: ClientConfigKey = ClientConfigKey::defaulted(
    "tcp_keepalive_ms",
    ClientConfigValue::TcpKeepaliveMilliseconds,
    "60000",
);
pub const TIMEOUT: ClientConfigKey = ClientConfigKey::TIMEOUT.as_required();
pub const TLS_CA: ClientConfigKey = ClientConfigKey::TLS_CA.required_for_scheme(ADDR.name, "https");
pub const TLS_CERT: ClientConfigKey = ClientConfigKey::TLS_CERT;
pub const TLS_KEY: ClientConfigKey = ClientConfigKey::TLS_KEY;
pub const USER: ClientConfigKey = ClientConfigKey::optional("user", ClientConfigValue::String);

/// The TLS file keys ClickHouse accepts only over HTTPS.
pub const TLS_FILES: [ClientConfigKey; 3] = [TLS_CA, TLS_CERT, TLS_KEY];

/// The ClickHouse client configuration schema, shared by validation, completion, inspection and
/// the ClickHouse connector itself.
pub const CLIENT_CONFIG: ClientConfigSchema = ClientConfigSchema::new(
    &[
        ADDR,
        DATABASE,
        PASSWORD,
        POOL_IDLE_TIMEOUT,
        TCP_KEEPALIVE,
        TIMEOUT,
        TLS_CA,
        TLS_CERT,
        TLS_KEY,
        USER,
    ],
    &[],
    &[],
);

/// The unified name declaration of the ClickHouse connector.
pub struct ClickHouseDeclarations;

impl ConnectorDeclarations for ClickHouseDeclarations {
    const DEFINED_NAMES: ConnectorDefinedNames = ConnectorDefinedNames {
        connector: ConnectorKind::ClickHouse,
        clients: &[ConnectorClientDeclaration {
            connector: ConnectorKind::ClickHouse,
            schema: CLIENT_CONFIG,
            constraints: &[],
        }],
        properties: &[],
        values: &[],
    };
}
