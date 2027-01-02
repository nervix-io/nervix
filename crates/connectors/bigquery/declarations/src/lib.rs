//! Driver-free declaration of the names the BigQuery connector defines.
//!
//! Layer: connector declarations.
//! - **Owns.** The BigQuery client `CONFIG` and `EMITTER` keys, types, confidentiality, the choice
//!   of one sign-in method and where its credential may travel, and the HTTPS origin, service
//!   account and resource-identifier rules exposed through [`ConnectorDeclarations`].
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

use std::fmt;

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

/// Mounted, confidential OAuth access token file, one of the two ways a client signs in.
pub const TOKEN_FILE: ClientConfigKey = ClientConfigKey::optional(
    "token_file",
    ClientConfigValue::File(ClientConfigFile::AccessToken),
)
.secret()
.from_mount();

/// Positive whole milliseconds bounding DNS resolution, TCP connect and TLS handshake.
pub const CONNECT_TIMEOUT: ClientConfigKey = ClientConfigKey::CONNECT_TIMEOUT.as_required();

/// Optional mounted trust root for private or local HTTPS endpoints. A client that signs in as a
/// service account takes none, because its credential goes to Google alone.
pub const TLS_CA: ClientConfigKey = ClientConfigKey::TLS_CA.from_mount();

/// The Google service account the client writes as, one of the two ways it signs in. Each node
/// reaches the account through the Google identity of the machine it runs on.
pub const WORKLOAD_SERVICE_ACCOUNT: ClientConfigKey =
    ClientConfigKey::optional("workload_service_account", ClientConfigValue::String);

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
        WORKLOAD_SERVICE_ACCOUNT,
        WRITE_ENDPOINT,
    ],
    &[],
    &[],
)
.with_required_key_groups(&[&[TOKEN_FILE.name], &[WORKLOAD_SERVICE_ACCOUNT.name]])
.with_mutually_exclusive(&[TLS_CA.name, WORKLOAD_SERVICE_ACCOUNT.name])
.with_single_use(&[ClientConfigBlock::Emitter]);

/// What `workload_service_account` names, as a refusal states it.
pub const SERVICE_ACCOUNT_FORM: &str = "the e-mail address of one Google service account, such as \
                                        writer@my-project.iam.gserviceaccount.com";

/// The addresses `endpoint` may hold in a client that names `workload_service_account`, as a
/// refusal states them.
pub const GOOGLE_ENDPOINT_FORM: &str =
    "https://bigquery.googleapis.com or https://bigquery.LOCATION.rep.googleapis.com, because the \
     client names workload_service_account";

/// The addresses `write_endpoint` may hold in a client that names `workload_service_account`, as
/// a refusal states them.
pub const GOOGLE_WRITE_ENDPOINT_FORM: &str =
    "https://bigquerystorage.googleapis.com or https://bigquerystorage.LOCATION.rep.googleapis.com, \
     because the client names workload_service_account";

/// What signing in as a service account asks of a client's other settings, as the generated
/// reference states it.
pub const SIGN_IN_RULES: &[&str] = &[
    "workload_service_account is the e-mail address of one Google service account, such as \
     writer@my-project.iam.gserviceaccount.com",
    "a client that names workload_service_account sends its credential to Google alone: endpoint \
     is https://bigquery.googleapis.com or https://bigquery.LOCATION.rep.googleapis.com, and \
     write_endpoint is https://bigquerystorage.googleapis.com or \
     https://bigquerystorage.LOCATION.rep.googleapis.com",
];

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

/// Maximum length of a service account's e-mail address in bytes.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "RFC 5321 section 4.5.3.1.3 limits a path to 256 octets with its angle brackets"
    )
)]
pub const MAX_SERVICE_ACCOUNT_LEN: usize = 254;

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

/// How a BigQuery client signs in, which decides where its credential may travel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SignInMethod {
    /// With the access token in a mounted file, which goes to the HTTPS origins the client names.
    TokenFile,
    /// As a Google service account, through the Google identity of the node's own machine. Nobody
    /// gave this credential to the client, so it goes to Google's own services alone.
    WorkloadServiceAccount,
}

impl SignInMethod {
    /// The method a client with the settings `keys` uses. The schema refuses a client that writes
    /// both methods or neither, so the key of the second one decides.
    pub fn chosen_by<'k>(keys: impl IntoIterator<Item = &'k str>) -> Self {
        if keys
            .into_iter()
            .any(|key| key == WORKLOAD_SERVICE_ACCOUNT.name)
        {
            Self::WorkloadServiceAccount
        } else {
            Self::TokenFile
        }
    }

    /// The BigQuery REST service a client that signs in this way may name as its `endpoint`.
    pub fn validate_endpoint(self, value: &str) -> Result<Url, Report<ClientConfigSchemaError>> {
        self.validate_service(ENDPOINT.name, value, "bigquery", GOOGLE_ENDPOINT_FORM)
    }

    /// The Storage Write service a client that signs in this way may name as its
    /// `write_endpoint`.
    pub fn validate_write_endpoint(
        self,
        value: &str,
    ) -> Result<Url, Report<ClientConfigSchemaError>> {
        self.validate_service(
            WRITE_ENDPOINT.name,
            value,
            "bigquerystorage",
            GOOGLE_WRITE_ENDPOINT_FORM,
        )
    }

    /// Holds the origin `value` of `key` to Google's own addresses of `service` where the client's
    /// credential may go to Google alone.
    fn validate_service(
        self,
        key: &'static str,
        value: &str,
        service: &str,
        google_form: &'static str,
    ) -> Result<Url, Report<ClientConfigSchemaError>> {
        let origin = validate_https_origin(key, value)?;
        match self {
            Self::TokenFile => Ok(origin),
            Self::WorkloadServiceAccount => {
                if is_google_origin(&origin, service) {
                    Ok(origin)
                } else {
                    Err(Report::new(ClientConfigSchemaError::InvalidValue {
                        key: key.to_owned(),
                        expected: google_form,
                    }))
                }
            }
        }
    }
}

/// Whether `origin` is Google's global or regional address of `service`, on the port of HTTPS.
fn is_google_origin(origin: &Url, service: &str) -> bool {
    // The parser drops the port a scheme implies, so a port that is left is another one.
    if origin.port().is_some() {
        return false;
    }
    let Some(host) = origin.host_str() else {
        return false;
    };
    let Some(rest) = host.strip_prefix(service) else {
        return false;
    };
    if rest == ".googleapis.com" {
        return true;
    }
    let Some(location) = rest.strip_prefix('.') else {
        return false;
    };
    let Some(location) = location.strip_suffix(".rep.googleapis.com") else {
        return false;
    };
    is_host_label(location)
}

/// Whether `label` is one label of a host name: letters, digits and inner hyphens, at most 63.
fn is_host_label(label: &str) -> bool {
    #[cfg_attr(
        nervix_lint,
        nervix::constant(fixed, reason = "RFC 1035 section 2.3.4 limits a label to 63 octets")
    )]
    const MAX_LABEL_LEN: usize = 63;

    !label.is_empty()
        && label.len() <= MAX_LABEL_LEN
        && !label.starts_with('-')
        && !label.ends_with('-')
        && label
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
}

/// The e-mail address of the Google service account a client writes as.
///
/// The address is no secret: it names the account in `DESCRIBE`, in errors and in Google's own
/// audit logs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServiceAccountEmail(String);

impl ServiceAccountEmail {
    /// Reads `value` as the address of one service account, exactly as Google prints it.
    ///
    /// Google creates an account as `NAME@PROJECT.iam.gserviceaccount.com` and its own default
    /// accounts under other names of `gserviceaccount.com`, so the domain's end is what tells a
    /// service account from a person's address, a group or a numeric account ID.
    pub fn parse(value: &str) -> Result<Self, Report<ClientConfigSchemaError>> {
        if Self::is_valid(value) {
            return Ok(Self(value.to_owned()));
        }
        Err(Report::new(ClientConfigSchemaError::InvalidValue {
            key: WORKLOAD_SERVICE_ACCOUNT.name.to_owned(),
            expected: SERVICE_ACCOUNT_FORM,
        }))
    }

    fn is_valid(value: &str) -> bool {
        if value.len() > MAX_SERVICE_ACCOUNT_LEN {
            return false;
        }
        let Some((name, domain)) = value.split_once('@') else {
            return false;
        };
        let Some(owner) = domain.strip_suffix(".gserviceaccount.com") else {
            return false;
        };
        !name.is_empty()
            && name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
            && owner.split('.').all(is_host_label)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ServiceAccountEmail {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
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
            constraints: SIGN_IN_RULES,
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
    fn a_client_chooses_one_sign_in_method_and_mounts_a_file_for_the_token_alone() {
        assert_eq!(
            CLIENT_CONFIG.required_key_groups(),
            Some([&["token_file"][..], &["workload_service_account"][..]].as_slice())
        );
        assert_eq!(
            CLIENT_CONFIG.mutually_exclusive_keys(),
            Some(["tls_ca_file", "workload_service_account"].as_slice())
        );
        assert!(!CLIENT_CONFIG.requires_mount());
        const { assert!(TOKEN_FILE.mounted && !WORKLOAD_SERVICE_ACCOUNT.mounted) };
        const { assert!(!WORKLOAD_SERVICE_ACCOUNT.confidential) };
        assert_eq!(
            SignInMethod::chosen_by(["endpoint", "token_file"]),
            SignInMethod::TokenFile
        );
        assert_eq!(
            SignInMethod::chosen_by(["endpoint", "workload_service_account"]),
            SignInMethod::WorkloadServiceAccount
        );
    }

    #[test]
    fn a_token_file_may_go_to_any_https_origin_and_a_service_account_to_google_alone() {
        let google = [
            (
                "https://bigquery.googleapis.com",
                "https://bigquerystorage.googleapis.com",
            ),
            (
                "https://bigquery.googleapis.com:443/",
                "https://bigquerystorage.googleapis.com:443/",
            ),
            (
                "https://bigquery.us-east4.rep.googleapis.com",
                "https://bigquerystorage.us-east4.rep.googleapis.com",
            ),
        ];
        let elsewhere = [
            "https://127.0.0.1:9060",
            "https://bigquery.example.com",
            "https://bigquery.googleapis.com:8443",
            "https://bigquery.googleapis.com.",
            "https://bigquery.googleapis.com.example.com",
            "https://evil-bigquery.googleapis.com",
            "https://bigquery.a.b.rep.googleapis.com",
            "https://bigquery..rep.googleapis.com",
            "https://bigquery.-east.rep.googleapis.com",
            "https://storage.googleapis.com",
            "https://googleapis.com",
        ];
        for method in [
            SignInMethod::TokenFile,
            SignInMethod::WorkloadServiceAccount,
        ] {
            for (endpoint, write_endpoint) in google {
                assert!(method.validate_endpoint(endpoint).is_ok(), "{endpoint}");
                assert!(
                    method.validate_write_endpoint(write_endpoint).is_ok(),
                    "{write_endpoint}"
                );
            }
        }
        for origin in elsewhere {
            let refused = SignInMethod::WorkloadServiceAccount
                .validate_endpoint(origin)
                .expect_err(origin);
            assert_eq!(
                refused.current_context(),
                &ClientConfigSchemaError::InvalidValue {
                    key: "endpoint".to_owned(),
                    expected: GOOGLE_ENDPOINT_FORM,
                }
            );
            assert!(
                SignInMethod::WorkloadServiceAccount
                    .validate_write_endpoint(origin)
                    .is_err(),
                "{origin}"
            );
        }
        // Each address belongs to one service, so neither setting takes the other's.
        for (endpoint, write_endpoint) in google {
            let method = SignInMethod::WorkloadServiceAccount;
            assert!(method.validate_endpoint(write_endpoint).is_err());
            assert!(method.validate_write_endpoint(endpoint).is_err());
        }
        assert!(
            SignInMethod::TokenFile
                .validate_endpoint("https://127.0.0.1:9060")
                .is_ok()
        );
        assert!(
            SignInMethod::WorkloadServiceAccount
                .validate_endpoint("http://bigquery.googleapis.com")
                .is_err()
        );
    }

    #[test]
    fn a_service_account_is_named_by_its_address_at_google() {
        let longest = format!(
            "{}@lab.iam.gserviceaccount.com",
            "a".repeat(MAX_SERVICE_ACCOUNT_LEN - "@lab.iam.gserviceaccount.com".len())
        );
        for valid in [
            "writer@nervix-test.iam.gserviceaccount.com",
            "writer@nervix-prod.example.com.iam.gserviceaccount.com",
            "123456789012-compute@developer.gserviceaccount.com",
            "nervix-test@appspot.gserviceaccount.com",
            longest.as_str(),
        ] {
            let account = ServiceAccountEmail::parse(valid).expect(valid);
            assert_eq!(account.as_str(), valid);
            assert_eq!(account.to_string(), valid);
        }
        for invalid in [
            "",
            "writer",
            "@nervix-test.iam.gserviceaccount.com",
            "writer@",
            "writer@gserviceaccount.com",
            "writer@.gserviceaccount.com",
            "writer@nervix-test.iam.gserviceaccount.com ",
            "writer@nervix-test.iam.gserviceaccount.com.example.com",
            "writer@@nervix-test.iam.gserviceaccount.com",
            "writer@nervix test.iam.gserviceaccount.com",
            "writer@-lab.iam.gserviceaccount.com",
            "writer/../admin@nervix-test.iam.gserviceaccount.com",
            "writer%40lab@nervix-test.iam.gserviceaccount.com",
            "писарь@nervix-test.iam.gserviceaccount.com",
            "someone@example.com",
            "104857600000000000000",
            format!("a{longest}").as_str(),
        ] {
            let refused = ServiceAccountEmail::parse(invalid).expect_err(invalid);
            assert_eq!(
                refused.current_context(),
                &ClientConfigSchemaError::InvalidValue {
                    key: "workload_service_account".to_owned(),
                    expected: SERVICE_ACCOUNT_FORM,
                }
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
