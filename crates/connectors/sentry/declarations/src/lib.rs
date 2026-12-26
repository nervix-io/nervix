//! Driver-free declaration of the names the Sentry connector defines.
//!
//! Layer: connector declarations.
//! - **Owns.** The Sentry client `CONFIG` keys, types, defaults and confidentiality exposed
//!   through [`ConnectorDeclarations`].
//! - **Depends on.** [`nervix_connector_declarations`].
//! - **Must not know.** The Sentry envelope format, HTTP client, Models or registry decisions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        connector_declarations,
        reason = "owns the driver-free Sentry connector declarations"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::connector(
        declaration,
        reason = "declares the names the Sentry connector defines without its driver"
    )
)]

use nervix_connector_declarations::{
    ClientConfigKey, ClientConfigSchema, ClientConfigValue, ConnectorClientDeclaration,
    ConnectorDeclarations, ConnectorDefinedNames, ConnectorKind,
};

pub const DSN: ClientConfigKey =
    ClientConfigKey::required("dsn", ClientConfigValue::Url(&["http", "https"])).secret();
pub const HTTP2_CONNECTION_WINDOW: ClientConfigKey = ClientConfigKey::HTTP2_CONNECTION_WINDOW;
pub const HTTP2_STREAM_WINDOW: ClientConfigKey = ClientConfigKey::HTTP2_STREAM_WINDOW;
pub const TIMEOUT: ClientConfigKey = ClientConfigKey::TIMEOUT.as_required();
pub const TLS_CA: ClientConfigKey = ClientConfigKey::TLS_CA;
pub const TLS_CERT: ClientConfigKey = ClientConfigKey::TLS_CERT;
pub const TLS_KEY: ClientConfigKey = ClientConfigKey::TLS_KEY;

/// The Sentry client configuration schema, shared by validation, completion, inspection and the
/// Sentry connector itself.
pub const CLIENT_CONFIG: ClientConfigSchema = ClientConfigSchema::new(
    &[
        DSN,
        HTTP2_CONNECTION_WINDOW,
        HTTP2_STREAM_WINDOW,
        TIMEOUT,
        TLS_CA,
        TLS_CERT,
        TLS_KEY,
    ],
    &[],
    &[],
);

/// The unified name declaration of the Sentry connector.
pub struct SentryDeclarations;

impl ConnectorDeclarations for SentryDeclarations {
    const DEFINED_NAMES: ConnectorDefinedNames = ConnectorDefinedNames {
        connector: ConnectorKind::Sentry,
        clients: &[ConnectorClientDeclaration {
            connector: ConnectorKind::Sentry,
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
    fn defined_names_expose_sentry_client_schema_and_empty_properties_and_values() {
        let names = SentryDeclarations::DEFINED_NAMES;
        assert_eq!(names.connector, ConnectorKind::Sentry);
        assert_eq!(names.clients.len(), 1);
        assert_eq!(names.clients[0].schema, CLIENT_CONFIG);
        assert_eq!(names.clients[0].schema.keys().len(), 7);
        assert!(names.properties.is_empty());
        assert!(names.values.is_empty());
    }
}
