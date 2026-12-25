//! Driver-free declaration of the names the Pulsar connector defines.
//!
//! Layer: connector declarations.
//! - **Owns.** The Pulsar client `CONFIG` keys, types, defaults, scheme conditions and
//!   confidentiality exposed through [`ConnectorDeclarations`].
//! - **Depends on.** [`nervix_connector_declarations`].
//! - **Must not know.** The Pulsar driver, Models, registry decisions or runtime consumers and
//!   producers.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        connector_declarations,
        reason = "owns the driver-free Pulsar connector declarations"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::connector(
        declaration,
        reason = "declares the names the Pulsar connector defines without its driver"
    )
)]

use nervix_connector_declarations::{
    ClientConfigKey, ClientConfigSchema, ClientConfigValue, ConnectorClientDeclaration,
    ConnectorDeclarations, ConnectorDefinedNames, ConnectorKind,
};

/// The address scheme of a TLS connection to a Pulsar broker.
pub const PULSAR_TLS_SCHEME: &str = "pulsar+ssl";

pub const ADDR: ClientConfigKey = ClientConfigKey::required(
    "addr",
    ClientConfigValue::Url(&["pulsar", PULSAR_TLS_SCHEME]),
);
pub const AUTH_TOKEN: ClientConfigKey =
    ClientConfigKey::optional("auth_token", ClientConfigValue::String).secret();
/// The required largest message, in bytes, every connection of a Pulsar client takes from a
/// broker.
pub const MAX_MESSAGE_SIZE: ClientConfigKey =
    ClientConfigKey::required("max_message_size", ClientConfigValue::PositiveInteger);
pub const NAMESPACE: ClientConfigKey = ClientConfigKey::defaulted(
    "namespace",
    ClientConfigValue::Levels("tenant/namespace"),
    "public/default",
);
pub const TLS_ALLOW_INSECURE_CONNECTION: ClientConfigKey =
    ClientConfigKey::optional("tls_allow_insecure_connection", ClientConfigValue::Boolean)
        .only_for_scheme(ADDR.name, PULSAR_TLS_SCHEME);
pub const TLS_CA: ClientConfigKey =
    ClientConfigKey::TLS_CA.only_for_scheme(ADDR.name, PULSAR_TLS_SCHEME);
pub const TLS_CERT: ClientConfigKey =
    ClientConfigKey::TLS_CERT.only_for_scheme(ADDR.name, PULSAR_TLS_SCHEME);
pub const TLS_HOSTNAME_VERIFICATION_ENABLED: ClientConfigKey = ClientConfigKey::optional(
    "tls_hostname_verification_enabled",
    ClientConfigValue::Boolean,
)
.only_for_scheme(ADDR.name, PULSAR_TLS_SCHEME);
pub const TLS_KEY: ClientConfigKey =
    ClientConfigKey::TLS_KEY.only_for_scheme(ADDR.name, PULSAR_TLS_SCHEME);

/// The Pulsar client configuration schema, shared by validation, completion, inspection and the
/// Pulsar connector itself.
pub const CLIENT_CONFIG: ClientConfigSchema = ClientConfigSchema::new(
    &[
        ADDR,
        AUTH_TOKEN,
        MAX_MESSAGE_SIZE,
        NAMESPACE,
        TLS_ALLOW_INSECURE_CONNECTION,
        TLS_CA,
        TLS_CERT,
        TLS_HOSTNAME_VERIFICATION_ENABLED,
        TLS_KEY,
    ],
    &[],
    &[],
);

/// The unified name declaration of the Pulsar connector.
pub struct PulsarDeclarations;

impl ConnectorDeclarations for PulsarDeclarations {
    const DEFINED_NAMES: ConnectorDefinedNames = ConnectorDefinedNames {
        connector: ConnectorKind::Pulsar,
        clients: &[ConnectorClientDeclaration {
            connector: ConnectorKind::Pulsar,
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
    fn defined_names_expose_pulsar_client_schema_and_empty_properties_and_values() {
        let names = PulsarDeclarations::DEFINED_NAMES;
        assert_eq!(names.connector, ConnectorKind::Pulsar);
        assert_eq!(names.clients.len(), 1);
        assert_eq!(names.clients[0].schema, CLIENT_CONFIG);
        assert_eq!(names.clients[0].schema.keys().len(), 9);
        assert!(names.properties.is_empty());
        assert!(names.values.is_empty());
    }
}
