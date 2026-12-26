//! Driver-free declaration of the names the PostgreSQL connector defines.
//!
//! Layer: connector declarations.
//! - **Owns.** The PostgreSQL client `CONFIG` keys, owned `sslmode` URL query option, pool
//!   defaults and TLS query conditions exposed through [`ConnectorDeclarations`].
//! - **Depends on.** [`nervix_connector_declarations`], URL parsing and `strum` derives.
//! - **Must not know.** The PostgreSQL driver, SQLx, Models, registry decisions or runtime pools.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        connector_declarations,
        reason = "owns the driver-free PostgreSQL connector declarations"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::connector(
        declaration,
        reason = "declares the names the PostgreSQL connector defines without its driver"
    )
)]

use std::time::Duration;

use error_stack::Report;
use meticulous::ResultExt as _;
use nervix_connector_declarations::{
    ClientConfigKey, ClientConfigSchema, ClientConfigSchemaError, ClientConfigValue,
    ConnectorClientDeclaration, ConnectorDeclarations, ConnectorDefinedNames, ConnectorKind,
    DriverUrl, OwnedQueryOption,
};
use strum::VariantNames as _;
use url::Url;

/// The TLS policy a Postgres address selects with its `sslmode` query option, which Nervix owns:
/// there is no opportunistic fallback and no encrypted connection without peer verification.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::EnumString, strum::VariantNames)]
#[strum(serialize_all = "kebab-case")]
pub enum PostgresSslMode {
    /// An unencrypted connection.
    Disable,
    /// TLS with certificate-chain and hostname verification, the one policy TLS files configure.
    VerifyFull,
}

impl PostgresSslMode {
    /// The `sslmode` query option, which the driver also reads as `ssl-mode`.
    pub const QUERY_OPTION: OwnedQueryOption = OwnedQueryOption {
        name: "sslmode",
        aliases: &["ssl-mode"],
        choices: Self::VARIANTS,
    };

    /// How the option spells the verifying policy, which the client schema holds TLS files to.
    pub const VERIFY_FULL: &'static str = "verify-full";

    /// The policy `address` selects, read through the declared option as validation reads it.
    pub fn of_address(address: &Url) -> Result<Self, Report<ClientConfigSchemaError>> {
        let spelling = Self::QUERY_OPTION.value_in(ADDR.name, address)?;
        let mode = spelling
            .parse()
            .assured("the option offers exactly this policy's variant names");
        Ok(mode)
    }
}

/// The PostgreSQL client address and the parts Nervix validates before invoking the driver.
pub const POSTGRES_DRIVER_URL: DriverUrl = DriverUrl {
    schemes: &["postgres", "postgresql"],
    owned: &[PostgresSslMode::QUERY_OPTION],
};

/// How long one pool checkout may take, in milliseconds, where a client leaves
/// `pool_acquire_timeout_ms` out.
macro_rules! default_pool_acquire_timeout_ms {
    () => {
        30000
    };
}

/// How long one pool checkout may take where a client leaves `pool_acquire_timeout_ms` out, as the
/// declared wait holds it: the same one literal the client schema publishes as `CONFIG` text.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "Database Client Pools publishes 30 seconds where a Postgres client leaves \
                  pool_acquire_timeout_ms out, and the key is how a client changes it"
    )
)]
pub const DEFAULT_POOL_ACQUIRE_TIMEOUT: Duration =
    Duration::from_millis(default_pool_acquire_timeout_ms!());

pub const ADDR: ClientConfigKey =
    ClientConfigKey::required("addr", ClientConfigValue::DriverUrl(POSTGRES_DRIVER_URL));
pub const POOL_ACQUIRE_TIMEOUT: ClientConfigKey =
    ClientConfigKey::POOL_ACQUIRE_TIMEOUT.as_defaulted(concat!(default_pool_acquire_timeout_ms!()));
pub const POOL_IDLE_TIMEOUT: ClientConfigKey = ClientConfigKey::defaulted(
    "pool_idle_timeout_ms",
    ClientConfigValue::Milliseconds,
    "600000",
);
pub const POOL_MAX_LIFETIME: ClientConfigKey = ClientConfigKey::defaulted(
    "pool_max_lifetime_ms",
    ClientConfigValue::Milliseconds,
    "1800000",
);
pub const POOL_TEST_BEFORE_ACQUIRE: ClientConfigKey = ClientConfigKey::defaulted(
    "pool_test_before_acquire",
    ClientConfigValue::Boolean,
    "true",
);
pub const TIMEOUT: ClientConfigKey = ClientConfigKey::TIMEOUT;
pub const TLS_CA: ClientConfigKey = ClientConfigKey::TLS_CA.only_for_query(
    ADDR.name,
    PostgresSslMode::QUERY_OPTION.name,
    PostgresSslMode::VERIFY_FULL,
);
pub const TLS_CERT: ClientConfigKey = ClientConfigKey::TLS_CERT.only_for_query(
    ADDR.name,
    PostgresSslMode::QUERY_OPTION.name,
    PostgresSslMode::VERIFY_FULL,
);
pub const TLS_KEY: ClientConfigKey = ClientConfigKey::TLS_KEY.only_for_query(
    ADDR.name,
    PostgresSslMode::QUERY_OPTION.name,
    PostgresSslMode::VERIFY_FULL,
);

/// The PostgreSQL client configuration schema, shared by validation, completion, inspection and
/// the PostgreSQL connector itself.
pub const CLIENT_CONFIG: ClientConfigSchema = ClientConfigSchema::new(
    &[
        ADDR,
        POOL_ACQUIRE_TIMEOUT,
        POOL_IDLE_TIMEOUT,
        POOL_MAX_LIFETIME,
        POOL_TEST_BEFORE_ACQUIRE,
        TIMEOUT,
        TLS_CA,
        TLS_CERT,
        TLS_KEY,
    ],
    &[],
    &[],
);

/// The unified name declaration of the PostgreSQL connector.
pub struct PostgresDeclarations;

impl ConnectorDeclarations for PostgresDeclarations {
    const DEFINED_NAMES: ConnectorDefinedNames = ConnectorDefinedNames {
        connector: ConnectorKind::Postgres,
        clients: &[ConnectorClientDeclaration {
            connector: ConnectorKind::Postgres,
            schema: CLIENT_CONFIG,
            constraints: &[],
        }],
        properties: &[],
        values: &[],
    };
}
