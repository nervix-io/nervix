//! Driver-free declaration of the names the HTTP connector defines.
//!
//! Layer: connector declarations.
//! - **Owns.** The HTTP client `CONFIG` keys, secret-key family prefix, types, defaults and
//!   confidentiality exposed through [`ConnectorDeclarations`].
//! - **Depends on.** [`nervix_connector_declarations`].
//! - **Must not know.** The HTTP client library, Models, registry decisions or runtime endpoints.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        connector_declarations,
        reason = "owns the driver-free HTTP connector declarations"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::connector(
        declaration,
        reason = "declares the names the HTTP connector defines without its driver"
    )
)]

use nervix_connector_declarations::{
    ClientConfigKey, ClientConfigSchema, ClientConfigValue, ConnectorClientDeclaration,
    ConnectorDeclarations, ConnectorDefinedNames, ConnectorKind,
};

/// The prefix of the secret keys an operator names on an HTTP client. A polled request's header
/// reads one by its whole key.
pub const HTTP_CLIENT_SECRET_KEY_PREFIX: &str = "secret.";

pub const ENDPOINT: ClientConfigKey =
    ClientConfigKey::required("endpoint", ClientConfigValue::Url(&["http", "https"]));
pub const FOLLOW_REDIRECTS: ClientConfigKey =
    ClientConfigKey::optional("follow_redirects", ClientConfigValue::Boolean);
pub const HTTP2_CONNECTION_WINDOW: ClientConfigKey = ClientConfigKey::HTTP2_CONNECTION_WINDOW;
pub const HTTP2_STREAM_WINDOW: ClientConfigKey = ClientConfigKey::HTTP2_STREAM_WINDOW;
pub const IDLE_TIMEOUT: ClientConfigKey = ClientConfigKey::IDLE_TIMEOUT;
pub const PROXY: ClientConfigKey =
    ClientConfigKey::optional("proxy", ClientConfigValue::Url(&["http", "https"]));
pub const TIMEOUT: ClientConfigKey = ClientConfigKey::TIMEOUT.as_required();
pub const TLS_CA: ClientConfigKey = ClientConfigKey::TLS_CA;
pub const TLS_CERT: ClientConfigKey = ClientConfigKey::TLS_CERT;
pub const TLS_KEY: ClientConfigKey = ClientConfigKey::TLS_KEY;

/// The HTTP client configuration schema, shared by validation, completion, inspection and the HTTP
/// connector itself.
pub const CLIENT_CONFIG: ClientConfigSchema = ClientConfigSchema::new(
    &[
        ENDPOINT,
        FOLLOW_REDIRECTS,
        HTTP2_CONNECTION_WINDOW,
        HTTP2_STREAM_WINDOW,
        IDLE_TIMEOUT,
        PROXY,
        TIMEOUT,
        TLS_CA,
        TLS_CERT,
        TLS_KEY,
    ],
    &[],
    &[],
)
.with_secret_keys(HTTP_CLIENT_SECRET_KEY_PREFIX);

/// The unified name declaration of the HTTP connector.
pub struct HttpDeclarations;

impl ConnectorDeclarations for HttpDeclarations {
    const DEFINED_NAMES: ConnectorDefinedNames = ConnectorDefinedNames {
        connector: ConnectorKind::Http,
        clients: &[ConnectorClientDeclaration {
            connector: ConnectorKind::Http,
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
    fn defined_names_expose_http_client_schema_and_secret_prefix() {
        let names = HttpDeclarations::DEFINED_NAMES;
        assert_eq!(names.connector, ConnectorKind::Http);
        assert_eq!(names.clients.len(), 1);
        assert_eq!(names.clients[0].connector, ConnectorKind::Http);
        assert_eq!(names.clients[0].schema, CLIENT_CONFIG);
        assert_eq!(
            names.clients[0].schema.secret_key_prefix(),
            Some(HTTP_CLIENT_SECRET_KEY_PREFIX)
        );
        assert!(names.properties.is_empty());
        assert!(names.values.is_empty());
    }
}
