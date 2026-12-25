//! Driver-free declaration of the names the SQS connector defines.
//!
//! Layer: connector declarations.
//! - **Owns.** The SQS client `CONFIG` keys, types and confidentiality exposed through
//!   [`ConnectorDeclarations`].
//! - **Depends on.** [`nervix_connector_declarations`].
//! - **Must not know.** The AWS SDK, Models, registry decisions or runtime queues.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        connector_declarations,
        reason = "owns the driver-free SQS connector declarations"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::connector(
        declaration,
        reason = "declares the names the SQS connector defines without the AWS SDK"
    )
)]

use nervix_connector_declarations::{
    ClientConfigKey, ClientConfigSchema, ClientConfigValue, ConnectorClientDeclaration,
    ConnectorDeclarations, ConnectorDefinedNames, ConnectorKind,
};

pub const ACCESS_KEY_ID: ClientConfigKey =
    ClientConfigKey::required("access_key_id", ClientConfigValue::String).secret();
pub const ENDPOINT: ClientConfigKey =
    ClientConfigKey::required("endpoint", ClientConfigValue::Url(&["http", "https"]));
pub const REGION: ClientConfigKey = ClientConfigKey::required("region", ClientConfigValue::String);
pub const SECRET_ACCESS_KEY: ClientConfigKey =
    ClientConfigKey::required("secret_access_key", ClientConfigValue::String).secret();
pub const SESSION_TOKEN: ClientConfigKey =
    ClientConfigKey::optional("session_token", ClientConfigValue::String).secret();
pub const TIMEOUT: ClientConfigKey = ClientConfigKey::TIMEOUT;
pub const TLS_CA: ClientConfigKey = ClientConfigKey::TLS_CA;

/// The SQS client configuration schema, shared by validation, completion, inspection and the SQS
/// connector itself.
pub const CLIENT_CONFIG: ClientConfigSchema = ClientConfigSchema::new(
    &[
        ACCESS_KEY_ID,
        ENDPOINT,
        REGION,
        SECRET_ACCESS_KEY,
        SESSION_TOKEN,
        TIMEOUT,
        TLS_CA,
    ],
    &[],
    &[],
);

/// The unified name declaration of the SQS connector.
pub struct SqsDeclarations;

impl ConnectorDeclarations for SqsDeclarations {
    const DEFINED_NAMES: ConnectorDefinedNames = ConnectorDefinedNames {
        connector: ConnectorKind::Sqs,
        clients: &[ConnectorClientDeclaration {
            connector: ConnectorKind::Sqs,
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
    fn defined_names_expose_sqs_client_schema_and_empty_properties_and_values() {
        let names = SqsDeclarations::DEFINED_NAMES;
        assert_eq!(names.connector, ConnectorKind::Sqs);
        assert_eq!(names.clients.len(), 1);
        assert_eq!(names.clients[0].schema, CLIENT_CONFIG);
        assert_eq!(names.clients[0].schema.keys().len(), 7);
        assert!(names.properties.is_empty());
        assert!(names.values.is_empty());
    }
}
