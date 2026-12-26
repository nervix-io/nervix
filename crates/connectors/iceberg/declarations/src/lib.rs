//! Driver-free declaration of the names the Iceberg connector defines across its storage
//! (`S3`, `GCS`, `AZURE_BLOB`) and catalog (`ICEBERG_REST`) clients.
//!
//! Layer: connector declarations.
//! - **Owns.** The `CONFIG` keys, delegated namespaces and file-I/O property mappings for every
//!   client kind the Iceberg connector serves, exposed through [`ConnectorDeclarations`].
//! - **Depends on.** [`nervix_connector_declarations`].
//! - **Must not know.** The Iceberg, OpenDAL or HTTP drivers, Models, registry decisions or
//!   runtime staging.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        connector_declarations,
        reason = "owns the driver-free Iceberg connector declarations"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::connector(
        declaration,
        reason = "declares the names the Iceberg connector defines without its drivers"
    )
)]

use nervix_connector_declarations::{
    ClientConfigKey, ClientConfigNamespace, ClientConfigSchema, ClientConfigValue,
    ConnectorClientDeclaration, ConnectorDeclarations, ConnectorDefinedNames, ConnectorKind,
};

pub mod s3 {
    use super::*;

    pub const ACCESS_KEY_ID: ClientConfigKey =
        ClientConfigKey::optional("access_key_id", ClientConfigValue::String).secret();
    pub const ALLOW_ANONYMOUS: ClientConfigKey =
        ClientConfigKey::optional("allow_anonymous", ClientConfigValue::Boolean);
    pub const CLIENT_REGION: ClientConfigKey =
        ClientConfigKey::optional("client_region", ClientConfigValue::String);
    pub const DISABLE_CONFIG_LOAD: ClientConfigKey =
        ClientConfigKey::optional("disable_config_load", ClientConfigValue::Boolean);
    pub const DISABLE_EC2_METADATA: ClientConfigKey =
        ClientConfigKey::optional("disable_ec2_metadata", ClientConfigValue::Boolean);
    pub const ENDPOINT: ClientConfigKey =
        ClientConfigKey::optional("endpoint", ClientConfigValue::Url(&["http", "https"]));
    pub const PATH_STYLE_ACCESS: ClientConfigKey =
        ClientConfigKey::optional("path_style_access", ClientConfigValue::Boolean);
    pub const REGION: ClientConfigKey =
        ClientConfigKey::optional("region", ClientConfigValue::String);
    pub const SECRET_ACCESS_KEY: ClientConfigKey =
        ClientConfigKey::optional("secret_access_key", ClientConfigValue::String).secret();
    pub const SESSION_TOKEN: ClientConfigKey =
        ClientConfigKey::optional("session_token", ClientConfigValue::String).secret();
    pub const TIMEOUT: ClientConfigKey = ClientConfigKey::TIMEOUT;
    pub const TLS_CA: ClientConfigKey = ClientConfigKey::TLS_CA;
    pub const TLS_CERT: ClientConfigKey = ClientConfigKey::TLS_CERT;
    pub const TLS_KEY: ClientConfigKey = ClientConfigKey::TLS_KEY;

    /// Nervix validates its options; namespaced Iceberg properties retain their driver's contract.
    pub const CLIENT_CONFIG: ClientConfigSchema = ClientConfigSchema::new(
        &[
            ACCESS_KEY_ID,
            ALLOW_ANONYMOUS,
            CLIENT_REGION,
            DISABLE_CONFIG_LOAD,
            DISABLE_EC2_METADATA,
            ENDPOINT,
            PATH_STYLE_ACCESS,
            REGION,
            SECRET_ACCESS_KEY,
            SESSION_TOKEN,
            TIMEOUT,
            TLS_CA,
            TLS_CERT,
            TLS_KEY,
        ],
        &[
            ClientConfigNamespace::Prefix("s3."),
            ClientConfigNamespace::Prefix("client."),
        ],
        &[],
    );

    /// Iceberg file I/O properties mapped from Nervix-owned S3 keys.
    pub const FILE_IO_PROPERTIES: &[(ClientConfigKey, &str)] = &[
        (ACCESS_KEY_ID, "s3.access-key-id"),
        (ALLOW_ANONYMOUS, "s3.allow-anonymous"),
        (CLIENT_REGION, "client.region"),
        (DISABLE_CONFIG_LOAD, "s3.disable-config-load"),
        (DISABLE_EC2_METADATA, "s3.disable-ec2-metadata"),
        (ENDPOINT, "s3.endpoint"),
        (PATH_STYLE_ACCESS, "s3.path-style-access"),
        (REGION, "s3.region"),
        (SECRET_ACCESS_KEY, "s3.secret-access-key"),
        (SESSION_TOKEN, "s3.session-token"),
    ];
}

pub mod gcs {
    use super::*;

    pub const ALLOW_ANONYMOUS: ClientConfigKey =
        ClientConfigKey::optional("allow_anonymous", ClientConfigValue::Boolean);
    pub const CREDENTIALS_JSON: ClientConfigKey =
        ClientConfigKey::optional("credentials_json", ClientConfigValue::String).secret();
    pub const DISABLE_CONFIG_LOAD: ClientConfigKey =
        ClientConfigKey::optional("disable_config_load", ClientConfigValue::Boolean);
    pub const DISABLE_VM_METADATA: ClientConfigKey =
        ClientConfigKey::optional("disable_vm_metadata", ClientConfigValue::Boolean);
    pub const NO_AUTH: ClientConfigKey =
        ClientConfigKey::optional("no_auth", ClientConfigValue::Boolean);
    pub const SERVICE_PATH: ClientConfigKey =
        ClientConfigKey::optional("service_path", ClientConfigValue::Url(&["http", "https"]));
    pub const TIMEOUT: ClientConfigKey = ClientConfigKey::TIMEOUT;
    pub const TLS_CA: ClientConfigKey = ClientConfigKey::TLS_CA;
    pub const TLS_CERT: ClientConfigKey = ClientConfigKey::TLS_CERT;
    pub const TLS_KEY: ClientConfigKey = ClientConfigKey::TLS_KEY;
    pub const TOKEN: ClientConfigKey =
        ClientConfigKey::optional("token", ClientConfigValue::String).secret();

    /// Credentials are inline JSON; the configured driver namespace is `gcs.*`.
    pub const CLIENT_CONFIG: ClientConfigSchema = ClientConfigSchema::new(
        &[
            ALLOW_ANONYMOUS,
            CREDENTIALS_JSON,
            DISABLE_CONFIG_LOAD,
            DISABLE_VM_METADATA,
            NO_AUTH,
            SERVICE_PATH,
            TIMEOUT,
            TLS_CA,
            TLS_CERT,
            TLS_KEY,
            TOKEN,
        ],
        &[ClientConfigNamespace::Prefix("gcs.")],
        &[],
    );

    /// Iceberg file I/O properties mapped from Nervix-owned GCS keys.
    pub const FILE_IO_PROPERTIES: &[(ClientConfigKey, &str)] = &[
        (ALLOW_ANONYMOUS, "gcs.allow-anonymous"),
        (CREDENTIALS_JSON, "gcs.credentials-json"),
        (DISABLE_CONFIG_LOAD, "gcs.disable-config-load"),
        (DISABLE_VM_METADATA, "gcs.disable-vm-metadata"),
        (NO_AUTH, "gcs.no-auth"),
        (SERVICE_PATH, "gcs.service.host"),
        (TOKEN, "gcs.oauth2.token"),
    ];
}

pub mod azure_blob {
    use super::*;

    pub const ACCOUNT_KEY: ClientConfigKey =
        ClientConfigKey::optional("account_key", ClientConfigValue::String).secret();
    pub const ACCOUNT_NAME: ClientConfigKey =
        ClientConfigKey::optional("account_name", ClientConfigValue::String);
    pub const AUTHORITY_HOST: ClientConfigKey =
        ClientConfigKey::optional("authority_host", ClientConfigValue::String);
    pub const CLIENT_ID: ClientConfigKey =
        ClientConfigKey::optional("client_id", ClientConfigValue::String);
    pub const CLIENT_SECRET: ClientConfigKey =
        ClientConfigKey::optional("client_secret", ClientConfigValue::String).secret();
    pub const SAS_TOKEN: ClientConfigKey =
        ClientConfigKey::optional("sas_token", ClientConfigValue::String).secret();
    pub const TENANT_ID: ClientConfigKey =
        ClientConfigKey::optional("tenant_id", ClientConfigValue::String);
    pub const TIMEOUT: ClientConfigKey = ClientConfigKey::TIMEOUT;
    pub const TLS_CA: ClientConfigKey = ClientConfigKey::TLS_CA;
    pub const TLS_CERT: ClientConfigKey = ClientConfigKey::TLS_CERT;
    pub const TLS_KEY: ClientConfigKey = ClientConfigKey::TLS_KEY;

    /// The table location selects the Azure endpoint; this client supplies its authentication.
    pub const CLIENT_CONFIG: ClientConfigSchema = ClientConfigSchema::new(
        &[
            ACCOUNT_KEY,
            ACCOUNT_NAME,
            AUTHORITY_HOST,
            CLIENT_ID,
            CLIENT_SECRET,
            SAS_TOKEN,
            TENANT_ID,
            TIMEOUT,
            TLS_CA,
            TLS_CERT,
            TLS_KEY,
        ],
        &[ClientConfigNamespace::Prefix("adls.")],
        &[],
    );

    /// Iceberg file I/O properties mapped from Nervix-owned Azure Blob keys.
    pub const FILE_IO_PROPERTIES: &[(ClientConfigKey, &str)] = &[
        (ACCOUNT_KEY, "adls.account-key"),
        (ACCOUNT_NAME, "adls.account-name"),
        (AUTHORITY_HOST, "adls.authority-host"),
        (CLIENT_ID, "adls.client-id"),
        (CLIENT_SECRET, "adls.client-secret"),
        (SAS_TOKEN, "adls.sas-token"),
        (TENANT_ID, "adls.tenant-id"),
    ];
}

pub mod rest {
    use super::*;

    pub const AUDIENCE: ClientConfigKey =
        ClientConfigKey::optional("audience", ClientConfigValue::String).driver();
    pub const CREDENTIAL: ClientConfigKey =
        ClientConfigKey::optional("credential", ClientConfigValue::String)
            .secret()
            .driver();
    pub const DISABLE_HEADER_REDACTION: ClientConfigKey =
        ClientConfigKey::optional("disable-header-redaction", ClientConfigValue::Boolean).driver();
    pub const OAUTH2_SERVER_URI: ClientConfigKey = ClientConfigKey::optional(
        "oauth2-server-uri",
        ClientConfigValue::Url(&["http", "https"]),
    );
    pub const PREFIX: ClientConfigKey =
        ClientConfigKey::optional("prefix", ClientConfigValue::String).driver();
    pub const RESOURCE: ClientConfigKey =
        ClientConfigKey::optional("resource", ClientConfigValue::String).driver();
    pub const SCOPE: ClientConfigKey =
        ClientConfigKey::optional("scope", ClientConfigValue::String).driver();
    pub const TLS_CA: ClientConfigKey = ClientConfigKey::TLS_CA;
    pub const TLS_CERT: ClientConfigKey = ClientConfigKey::TLS_CERT;
    pub const TLS_KEY: ClientConfigKey = ClientConfigKey::TLS_KEY;
    pub const TOKEN: ClientConfigKey =
        ClientConfigKey::optional("token", ClientConfigValue::String)
            .secret()
            .driver();
    pub const URI: ClientConfigKey =
        ClientConfigKey::required("uri", ClientConfigValue::Url(&["http", "https"]));
    pub const WAREHOUSE: ClientConfigKey =
        ClientConfigKey::optional("warehouse", ClientConfigValue::String);

    /// The catalog owns its locator; catalog headers and file-I/O properties are delegated.
    pub const CLIENT_CONFIG: ClientConfigSchema = ClientConfigSchema::new(
        &[
            AUDIENCE,
            CREDENTIAL,
            DISABLE_HEADER_REDACTION,
            OAUTH2_SERVER_URI,
            PREFIX,
            RESOURCE,
            SCOPE,
            TLS_CA,
            TLS_CERT,
            TLS_KEY,
            TOKEN,
            URI,
            WAREHOUSE,
        ],
        &[
            ClientConfigNamespace::Prefix("header."),
            ClientConfigNamespace::Prefix("s3."),
            ClientConfigNamespace::Prefix("client."),
            ClientConfigNamespace::Prefix("gcs."),
            ClientConfigNamespace::Prefix("adls."),
        ],
        &[],
    );
}

/// The Iceberg file I/O property a Nervix-owned key of `connector` supplies.
pub fn file_io_property(connector: ConnectorKind, key: &str) -> Option<&'static str> {
    let mappings: &[(ClientConfigKey, &str)] = match connector {
        ConnectorKind::S3 => s3::FILE_IO_PROPERTIES,
        ConnectorKind::Gcs => gcs::FILE_IO_PROPERTIES,
        ConnectorKind::AzureBlob => azure_blob::FILE_IO_PROPERTIES,
        _ => return None,
    };
    mappings
        .iter()
        .find(|(declared, _)| declared.name == key)
        .map(|(_, property)| *property)
}

/// The unified name declaration of the Iceberg connector.
pub struct IcebergDeclarations;

impl ConnectorDeclarations for IcebergDeclarations {
    const DEFINED_NAMES: ConnectorDefinedNames = ConnectorDefinedNames {
        connector: ConnectorKind::Iceberg,
        clients: &[
            ConnectorClientDeclaration {
                connector: ConnectorKind::S3,
                schema: s3::CLIENT_CONFIG,
                constraints: &[],
            },
            ConnectorClientDeclaration {
                connector: ConnectorKind::Gcs,
                schema: gcs::CLIENT_CONFIG,
                constraints: &[],
            },
            ConnectorClientDeclaration {
                connector: ConnectorKind::AzureBlob,
                schema: azure_blob::CLIENT_CONFIG,
                constraints: &[],
            },
            ConnectorClientDeclaration {
                connector: ConnectorKind::IcebergRest,
                schema: rest::CLIENT_CONFIG,
                constraints: &[],
            },
        ],
        properties: &[],
        values: &[],
    };
}
