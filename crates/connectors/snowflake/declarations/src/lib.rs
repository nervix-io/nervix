//! Driver-free declaration of the names the Snowflake connector defines.
//!
//! Layer: connector declarations.
//! - **Owns.** The Snowflake client `CONFIG` and use-specific keys, their types, defaults, file
//!   roles and confidentiality, the one use each client is written for, and the text of the rule
//!   its names follow, exposed through [`ConnectorDeclarations`].
//! - **Depends on.** [`nervix_connector_declarations`].
//! - **Must not know.** The Snowflake SQL API, HTTP clients, SQL text, Models, registry decisions
//!   or runtime.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        connector_declarations,
        reason = "owns the driver-free Snowflake connector declarations"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::connector(
        declaration,
        reason = "declares the names the Snowflake connector defines without its driver"
    )
)]

use nervix_connector_declarations::{
    ClientConfigBlock, ClientConfigFile, ClientConfigKey, ClientConfigReaders, ClientConfigSchema,
    ClientConfigValue, ConnectorClientDeclaration, ConnectorDeclarations, ConnectorDefinedNames,
    ConnectorKind,
};

/// How long opening one connection to the account may take.
pub const CONNECT_TIMEOUT: ClientConfigKey = ClientConfigKey::CONNECT_TIMEOUT.as_required();
pub const DATABASE: ClientConfigKey =
    ClientConfigKey::required("database", ClientConfigValue::String);
/// The account's own HTTPS address. Every request, its access token included, goes there alone.
pub const ENDPOINT: ClientConfigKey =
    ClientConfigKey::required("endpoint", ClientConfigValue::Origin(&["https"]));
pub const HTTP2_CONNECTION_WINDOW: ClientConfigKey = ClientConfigKey::HTTP2_CONNECTION_WINDOW;
pub const HTTP2_STREAM_WINDOW: ClientConfigKey = ClientConfigKey::HTTP2_STREAM_WINDOW;
pub const ROLE: ClientConfigKey = ClientConfigKey::required("role", ClientConfigValue::String);
pub const SCHEMA: ClientConfigKey = ClientConfigKey::required("schema", ClientConfigValue::String);
/// The pause between two status reads of a statement that is still running, which Snowflake cannot
/// announce the end of.
pub const STATUS_INTERVAL: ClientConfigKey =
    ClientConfigKey::required("status_interval_ms", ClientConfigValue::Milliseconds);
/// How long one attempt of an emitter may take with Snowflake: opening a connection, submitting its
/// statement, waiting for it to end and reading the answer.
pub const TIMEOUT: ClientConfigKey = ClientConfigKey::TIMEOUT
    .as_required()
    .in_block(ClientConfigBlock::Emitter, ClientConfigReaders::All);
pub const TLS_CA: ClientConfigKey = ClientConfigKey::TLS_CA.from_mount();
/// The mounted file that holds the programmatic access token and nothing else.
pub const TOKEN_FILE: ClientConfigKey = ClientConfigKey::required(
    "token_file",
    ClientConfigValue::File(ClientConfigFile::AccessToken),
)
.secret()
.from_mount();
pub const WAREHOUSE: ClientConfigKey =
    ClientConfigKey::required("warehouse", ClientConfigValue::String);

/// The settings that name an object of the account, each held to [`SNOWFLAKE_NAME_FORM`].
pub const NAMES: [ClientConfigKey; 4] = [DATABASE, ROLE, SCHEMA, WAREHOUSE];

/// What a name setting names.
pub const SNOWFLAKE_NAME_RULE: &str = "database, role, schema and warehouse each name one object \
                                       exactly as Snowflake stores it, upper and lower case \
                                       included";

/// The form of every Snowflake name a client or a statement writes, as a refusal and the generated
/// reference state it.
pub const SNOWFLAKE_NAME_FORM: &str = "a Snowflake name of 1 through 255 characters, without a \
                                       control character, two double quotes in a row or a \
                                       backslash before a double quote";

/// The Snowflake client configuration schema, shared by validation, completion, inspection and the
/// Snowflake connector itself.
pub const CLIENT_CONFIG: ClientConfigSchema = ClientConfigSchema::new(
    &[
        CONNECT_TIMEOUT,
        DATABASE,
        ENDPOINT,
        HTTP2_CONNECTION_WINDOW,
        HTTP2_STREAM_WINDOW,
        ROLE,
        SCHEMA,
        STATUS_INTERVAL,
        TIMEOUT,
        TLS_CA,
        TOKEN_FILE,
        WAREHOUSE,
    ],
    &[],
    &[],
)
.with_single_use(&[ClientConfigBlock::Emitter]);

/// The unified name declaration of the Snowflake connector.
pub struct SnowflakeDeclarations;

impl ConnectorDeclarations for SnowflakeDeclarations {
    const DEFINED_NAMES: ConnectorDefinedNames = ConnectorDefinedNames {
        connector: ConnectorKind::Snowflake,
        clients: &[ConnectorClientDeclaration {
            connector: ConnectorKind::Snowflake,
            schema: CLIENT_CONFIG,
            constraints: &[SNOWFLAKE_NAME_RULE, SNOWFLAKE_NAME_FORM],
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
    use nervix_connector_declarations::ClientConfigPresence;

    use super::*;

    #[test]
    fn defined_names_expose_the_snowflake_client_schema_and_its_one_use() {
        let names = SnowflakeDeclarations::DEFINED_NAMES;
        assert_eq!(names.connector, ConnectorKind::Snowflake);
        assert_eq!(names.clients.len(), 1);
        assert_eq!(names.clients[0].connector, ConnectorKind::Snowflake);
        assert_eq!(names.clients[0].schema, CLIENT_CONFIG);
        assert_eq!(names.clients[0].schema.keys().len(), 12);
        assert_eq!(
            names.clients[0].schema.single_use(),
            Some([ClientConfigBlock::Emitter].as_slice())
        );
        assert!(names.properties.is_empty());
        assert!(names.values.is_empty());
    }

    #[test]
    fn every_setting_is_required_but_the_trust_root_and_the_receive_windows() {
        let optional: Vec<&str> = CLIENT_CONFIG
            .keys()
            .iter()
            .filter(|key| key.presence != ClientConfigPresence::Required)
            .map(|key| key.name)
            .collect();
        assert_eq!(
            optional,
            [
                HTTP2_CONNECTION_WINDOW.name,
                HTTP2_STREAM_WINDOW.name,
                TLS_CA.name
            ]
        );
    }

    #[test]
    fn every_file_comes_from_the_resource_the_client_mounts() {
        let files: Vec<(&str, bool)> = CLIENT_CONFIG
            .keys()
            .iter()
            .filter(|key| matches!(key.value, ClientConfigValue::File(_)))
            .map(|key| (key.name, key.mounted))
            .collect();
        assert_eq!(files, [(TLS_CA.name, true), (TOKEN_FILE.name, true)]);
    }

    #[test]
    fn inspection_withholds_the_token_file_alone() {
        let withheld: Vec<&str> = CLIENT_CONFIG
            .keys()
            .iter()
            .filter(|key| key.confidential)
            .map(|key| key.name)
            .collect();
        assert_eq!(withheld, [TOKEN_FILE.name]);
    }
}
