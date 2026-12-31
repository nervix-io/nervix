//! Driver-free declaration of the names the BigQuery connector defines.
//!
//! Layer: connector declarations.
//! - **Owns.** The BigQuery client `CONFIG` and `EMITTER` keys, types, confidentiality, HTTPS
//!   origin and resource-identifier rules exposed through [`ConnectorDeclarations`].
//! - **Depends on.** [`nervix_connector_declarations`], `error-stack`, and URL parsing.
//! - **Must not know.** The BigQuery Storage Write gRPC client, HTTP transport, Models, registry
//!   decisions or runtime execution.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        connector_declarations,
        reason = "owns the driver-free BigQuery connector declarations"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::connector(
        declaration,
        reason = "declares the names the BigQuery connector defines without its driver"
    )
)]

use error_stack::{Report, ResultExt};
use nervix_connector_declarations::{
    BigQueryEmitterEntity, ClientConfigBlock, ClientConfigEntity, ClientConfigFile,
    ClientConfigKey, ClientConfigReaders, ClientConfigSchema, ClientConfigSchemaError,
    ClientConfigValue, ConnectorClientDeclaration, ConnectorDeclarations, ConnectorDefinedNames,
    ConnectorKind, EmitterEntityKind,
};
use url::Url;

/// The BigQuery emitter entity that reads the client's `EMITTER` block.
const TABLE_EMITTER: ClientConfigReaders =
    ClientConfigReaders::Only(&[ClientConfigEntity::Emitter(EmitterEntityKind::BigQuery(
        BigQueryEmitterEntity::Table,
    ))]);

/// Verified HTTPS origin of the BigQuery REST service (`tables.get`).
pub const ENDPOINT: ClientConfigKey =
    ClientConfigKey::required("endpoint", ClientConfigValue::Origin(&["https"]));

/// Explicit Google Cloud project holding the target dataset and table.
pub const PROJECT: ClientConfigKey =
    ClientConfigKey::required("project", ClientConfigValue::String);

/// Explicit BigQuery dataset holding the target table.
pub const DATASET: ClientConfigKey =
    ClientConfigKey::required("dataset", ClientConfigValue::String);

/// Mounted, confidential OAuth access token file.
pub const TOKEN_FILE: ClientConfigKey = ClientConfigKey::required(
    "token_file",
    ClientConfigValue::File(ClientConfigFile::AccessToken),
)
.secret()
.from_mount();

/// Positive whole milliseconds bounding DNS resolution, TCP connect and TLS handshake.
pub const CONNECT_TIMEOUT: ClientConfigKey = ClientConfigKey::CONNECT_TIMEOUT.as_required();

/// Optional mounted trust root for private or local HTTPS endpoints.
pub const TLS_CA: ClientConfigKey = ClientConfigKey::TLS_CA.from_mount();

/// Verified HTTPS/HTTP2 origin of the BigQuery Storage Write gRPC service (`AppendRows`).
pub const WRITE_ENDPOINT: ClientConfigKey =
    ClientConfigKey::required("write_endpoint", ClientConfigValue::Origin(&["https"]))
        .in_block(ClientConfigBlock::Emitter, TABLE_EMITTER);

/// Positive whole milliseconds bounding one full external write or metadata attempt.
pub const TIMEOUT: ClientConfigKey = ClientConfigKey::TIMEOUT
    .as_required()
    .in_block(ClientConfigBlock::Emitter, TABLE_EMITTER);

/// The BigQuery client configuration schema, shared by validation, completion, inspection and
/// the BigQuery connector itself.
pub const CLIENT_CONFIG: ClientConfigSchema = ClientConfigSchema::new(
    &[
        CONNECT_TIMEOUT,
        DATASET,
        ENDPOINT,
        PROJECT,
        TIMEOUT,
        TLS_CA,
        TOKEN_FILE,
        WRITE_ENDPOINT,
    ],
    &[],
    &[],
)
.with_single_use(&[ClientConfigBlock::Emitter]);

/// Maximum BigQuery dataset or table identifier length in bytes.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "BigQuery documents a maximum of 1,024 characters for dataset and table IDs"
    )
)]
pub const MAX_BIGQUERY_IDENTIFIER_LEN: usize = 1024;

/// Maximum Google Cloud project ID length (including domain-scoped IDs).
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "Google Cloud project IDs are at most 30 chars (or 63 with legacy domain prefix)"
    )
)]
pub const MAX_PROJECT_ID_LEN: usize = 63;

/// Maximum BigQuery column name length in characters.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "BigQuery documents a maximum column name length of 300 characters"
    )
)]
pub const MAX_COLUMN_NAME_LEN: usize = 300;

/// Reserved BigQuery change-data and system pseudocolumns that cannot be targeted by an emitter.
pub const RESERVED_PSEUDOCOLUMNS: &[&str] = &[
    "_change_type",
    "_change_sequence_number",
    "_partitiontime",
    "_partitiondate",
    "_table_suffix",
    "_file_name",
    "_row_id",
    "_partition_load_time",
];

/// Validates that `value` is a bare HTTPS origin: scheme `https`, a host, optional port,
/// no userinfo, no non-root path, no query and no fragment.
pub fn validate_https_origin(
    key: &'static str,
    value: &str,
) -> Result<Url, Report<ClientConfigSchemaError>> {
    let invalid = || {
        Report::new(ClientConfigSchemaError::InvalidValue {
            key: key.to_owned(),
            expected: "an HTTPS origin without userinfo, path, query or fragment",
        })
    };
    let parsed = Url::parse(value).change_context(ClientConfigSchemaError::InvalidValue {
        key: key.to_owned(),
        expected: "an HTTPS origin without userinfo, path, query or fragment",
    })?;
    if parsed.scheme() != "https"
        || parsed.host().is_none()
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || (parsed.path() != "/" && !parsed.path().is_empty())
        || parsed.query().is_some()
        || parsed.fragment().is_some()
    {
        return Err(invalid());
    }
    if value.ends_with("//") {
        return Err(invalid());
    }
    Ok(parsed)
}

/// Validates a Google Cloud project identifier used in BigQuery resource paths.
pub fn validate_project_id(value: &str) -> Result<(), Report<ClientConfigSchemaError>> {
    let invalid = || {
        Report::new(ClientConfigSchemaError::InvalidValue {
            key: PROJECT.name.to_owned(),
            expected: "a valid Google Cloud project ID without path, query or wildcard characters",
        })
    };
    if value.is_empty() || value.len() > MAX_PROJECT_ID_LEN {
        return Err(invalid());
    }
    let bytes = value.as_bytes();
    if !bytes[0].is_ascii_alphanumeric() || !bytes[bytes.len() - 1].is_ascii_alphanumeric() {
        return Err(invalid());
    }
    if !bytes
        .iter()
        .all(|b| b.is_ascii_alphanumeric() || *b == b'-' || *b == b':' || *b == b'.')
    {
        return Err(invalid());
    }
    if value.contains("..") {
        return Err(invalid());
    }
    Ok(())
}

/// Validates a BigQuery dataset identifier (`[A-Za-z0-9_]+`, 1..=1024 bytes).
pub fn validate_dataset_id(value: &str) -> Result<(), Report<ClientConfigSchemaError>> {
    let invalid = || {
        Report::new(ClientConfigSchemaError::InvalidValue {
            key: DATASET.name.to_owned(),
            expected: "a BigQuery dataset ID containing only ASCII letters, digits and underscores",
        })
    };
    if value.is_empty() || value.len() > MAX_BIGQUERY_IDENTIFIER_LEN {
        return Err(invalid());
    }
    if !value
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'_')
    {
        return Err(invalid());
    }
    Ok(())
}

/// Returns whether `value` is a valid literal BigQuery table ID (no project/dataset qualifiers,
/// path separators, decorators `$` / `@`, wildcards `*`, query/fragment or control characters).
pub fn is_valid_table_id(value: &str) -> bool {
    if value.is_empty() || value.len() > MAX_BIGQUERY_IDENTIFIER_LEN {
        return false;
    }
    if value.trim() != value {
        return false;
    }
    for ch in value.chars() {
        if ch.is_control()
            || matches!(
                ch,
                '/' | '\\' | '.' | ':' | '$' | '@' | '*' | '?' | '#' | '%' | '`'
            )
        {
            return false;
        }
    }
    true
}

/// Returns whether `name` is a reserved BigQuery change-data or system pseudocolumn.
pub fn is_reserved_pseudocolumn(name: &str) -> bool {
    RESERVED_PSEUDOCOLUMNS
        .iter()
        .any(|reserved| reserved.eq_ignore_ascii_case(name))
}

/// Returns whether `name` is a valid non-pseudocolumn BigQuery column identifier.
pub fn is_valid_column_name(name: &str) -> bool {
    let len = name.chars().count();
    if len == 0 || len > MAX_COLUMN_NAME_LEN {
        return false;
    }
    if is_reserved_pseudocolumn(name) {
        return false;
    }
    let bytes = name.as_bytes();
    if !(bytes[0].is_ascii_alphabetic() || bytes[0] == b'_') {
        return false;
    }
    bytes
        .iter()
        .all(|b| b.is_ascii_alphanumeric() || *b == b'_')
}

/// The unified name declaration of the BigQuery connector.
pub struct BigQueryDeclarations;

impl ConnectorDeclarations for BigQueryDeclarations {
    const DEFINED_NAMES: ConnectorDefinedNames = ConnectorDefinedNames {
        connector: ConnectorKind::BigQuery,
        clients: &[ConnectorClientDeclaration {
            connector: ConnectorKind::BigQuery,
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
    fn defined_names_expose_bigquery_client_schema_and_emitter_block() {
        let names = BigQueryDeclarations::DEFINED_NAMES;
        assert_eq!(names.connector, ConnectorKind::BigQuery);
        assert_eq!(names.clients.len(), 1);
        assert_eq!(names.clients[0].connector, ConnectorKind::BigQuery);
        assert_eq!(names.clients[0].schema, CLIENT_CONFIG);
        assert!(CLIENT_CONFIG.supports_block(ClientConfigBlock::Emitter));
        assert!(!CLIENT_CONFIG.supports_block(ClientConfigBlock::Ingestor));
        assert!(!CLIENT_CONFIG.supports_block(ClientConfigBlock::Query));
        const { assert!(TOKEN_FILE.confidential) };
        assert!(names.properties.is_empty());
        assert!(names.values.is_empty());
    }

    #[test]
    fn https_origin_rejects_userinfo_paths_queries_and_http() {
        assert!(validate_https_origin(ENDPOINT.name, "https://bigquery.googleapis.com").is_ok());
        assert!(validate_https_origin(WRITE_ENDPOINT.name, "https://127.0.0.1:9060").is_ok());
        assert!(validate_https_origin(WRITE_ENDPOINT.name, "https://127.0.0.1:9060/").is_ok());
        for bad in [
            "http://bigquery.googleapis.com",
            "https://user:pass@bigquery.googleapis.com",
            "https://bigquery.googleapis.com//",
            "https://bigquery.googleapis.com/bigquery/v2",
            "https://bigquery.googleapis.com?foo=bar",
            "https://bigquery.googleapis.com#frag",
        ] {
            assert!(
                validate_https_origin(ENDPOINT.name, bad).is_err(),
                "expected origin refusal for {bad}"
            );
        }
    }

    #[test]
    fn identifiers_reject_decorators_wildcards_paths_and_pseudocolumns() {
        assert!(validate_project_id("nervix-test").is_ok());
        assert!(validate_project_id("example.com:nervix-prod").is_ok());
        assert!(validate_project_id("../escape").is_err());
        assert!(validate_dataset_id("lab_01").is_ok());
        assert!(validate_dataset_id("lab-01").is_err());
        assert!(is_valid_table_id("Readings_1"));
        assert!(!is_valid_table_id("Readings$20260101"));
        assert!(!is_valid_table_id("Readings@12345"));
        assert!(!is_valid_table_id("Readings*"));
        assert!(!is_valid_table_id("dataset.Readings"));
        assert!(!is_valid_table_id("a/b"));
        assert!(is_valid_column_name("device_id"));
        assert!(!is_valid_column_name("_CHANGE_TYPE"));
        assert!(!is_valid_column_name("_CHANGE_SEQUENCE_NUMBER"));
        assert!(!is_valid_column_name("_PARTITIONTIME"));
        assert!(!is_valid_column_name("123bad"));
    }
}
