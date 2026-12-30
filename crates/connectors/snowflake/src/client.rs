//! What every entity of one `SNOWFLAKE CLIENT` works with: its connections, its credential and the
//! names each of its statements runs under.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Reading the client's settings, its access token and its trust root into one open
//!   client, and the check of both files a statement makes before the client is stored.
//! - **Depends on.** The client's declared settings, the HTTP client and the deadlines every
//!   connector shares, and the statements of the SQL API.
//! - **Must not know.** What an entity writes or reads through the client, or how many of its
//!   requests may run at once.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the settings of an open Snowflake client")
)]

use std::time::Duration;

use error_stack::{Report, ResultExt as _};
use meticulous::ResultExt as _;
use nervix_connector::{
    ClientConfigError, ClientConfigKey, ClientConfigReader, ClientConfigReaderExt as _,
    ConfiguredDeadline, HttpClientConfig, OfflineClientConfigError, OutwardTlsPolicy, TlsFile,
};
use nervix_connector_snowflake_declarations::{self as snowflake_decl, SnowflakeDeclarations};
use nervix_dns::DnsResolver;
use nervix_execution::Executor;
use nervix_models::{ClientConfigEntry, ClientDeadline, ConnectorKind};
use nervix_primitives::sync::Arc;
use thiserror::Error;
use url::Url;

use crate::{
    access_token::{AccessToken, AccessTokenError, MAX_FILE_BYTES},
    sql_api::{Endpoint, SqlApi, StatementContext, StatementRunner},
};

/// The connector this crate implements. Its vocabulary display, `SNOWFLAKE`, is the one name every
/// diagnostic, failure and rejection of its entities gives it.
pub(crate) const SNOWFLAKE: ConnectorKind = ConnectorKind::Snowflake;

/// Why a client could not be opened. The cause beneath names no path, no credential and no value
/// of a setting.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub(crate) enum ClientError {
    #[error("the client's {key} cannot be used")]
    Setting { key: &'static str },
    #[error("the client's HTTP connections cannot be set up")]
    Http,
}

impl ClientError {
    fn setting(key: &ClientConfigKey) -> Self {
        Self::Setting { key: key.name }
    }
}

/// An open client.
pub(crate) struct SnowflakeClient {
    pub(crate) statements: StatementRunner,
    /// Where the client's statements run. The work that encodes a statement shares it.
    pub(crate) context: Arc<StatementContext>,
}

impl SnowflakeClient {
    /// Opens the client that `config` describes. It reads the client's files, so it runs where the
    /// node waits for its filesystem.
    pub(crate) fn open(
        config: &[ClientConfigEntry],
        dns: &DnsResolver,
        tls_policy: &OutwardTlsPolicy,
        executor: Executor,
    ) -> error_stack::Result<Self, ClientError> {
        let reader = ClientConfigReader::for_connector::<SnowflakeDeclarations>(config);
        let origin = Url::parse(Self::required(reader, &snowflake_decl::ENDPOINT)?)
            .change_context(ClientError::setting(&snowflake_decl::ENDPOINT))?;
        let connect = ConfiguredDeadline::connect(reader)
            .change_context(ClientError::setting(&snowflake_decl::CONNECT_TIMEOUT))?;
        let timeout = Self::timeout(reader)?;
        let status_interval = Self::status_interval(reader)?;
        let context = StatementContext {
            database: Self::required(reader, &snowflake_decl::DATABASE)?.to_owned(),
            schema: Self::required(reader, &snowflake_decl::SCHEMA)?.to_owned(),
            warehouse: Self::required(reader, &snowflake_decl::WAREHOUSE)?.to_owned(),
            role: Self::required(reader, &snowflake_decl::ROLE)?.to_owned(),
        };
        let token = AccessToken::read(Self::required(reader, &snowflake_decl::TOKEN_FILE)?)
            .change_context(ClientError::setting(&snowflake_decl::TOKEN_FILE))?;
        let http = HttpClientConfig::new(reader, SNOWFLAKE.keyword(), dns, tls_policy)
            .with_connect_deadline(connect)
            .build_for_arriving_bodies()
            .change_context(ClientError::Http)?;
        let api = SqlApi::new(http, Endpoint::at(origin), token, connect, executor);
        Ok(Self {
            statements: StatementRunner::new(api, timeout, status_interval),
            context: Arc::new(context),
        })
    }

    fn required<'a>(
        reader: ClientConfigReader<'a>,
        key: &ClientConfigKey,
    ) -> error_stack::Result<&'a str, ClientError> {
        reader
            .required_config(key)
            .change_context(ClientError::setting(key))
    }

    /// How long one attempt waits for Snowflake in all.
    fn timeout(
        reader: ClientConfigReader<'_>,
    ) -> error_stack::Result<ConfiguredDeadline, ClientError> {
        let key = &snowflake_decl::TIMEOUT;
        match ConfiguredDeadline::timeout(reader).change_context(ClientError::setting(key))? {
            Some(timeout) => Ok(timeout),
            None => Err(Report::new(ClientConfigError::MissingRequired {
                connector: SNOWFLAKE,
                key: key.name.to_owned(),
            })
            .change_context(ClientError::setting(key))),
        }
    }

    /// The pause before a running statement is asked about again.
    fn status_interval(
        reader: ClientConfigReader<'_>,
    ) -> error_stack::Result<Duration, ClientError> {
        let key = &snowflake_decl::STATUS_INTERVAL;
        let interval = Self::required(reader, key)?;
        key.validate(interval)
            .change_context(ClientError::setting(key))?;
        Ok(ClientDeadline::parse(interval)
            .assured("the declared interval validator checked positive schedulable milliseconds")
            .duration())
    }
}

/// Checks what can be known of a client's settings without a network, beyond what their
/// declarations check: that the token file holds one access token, and the trust root a
/// certificate.
pub fn validate_client_configuration(
    config: &[ClientConfigEntry],
) -> error_stack::Result<(), OfflineClientConfigError> {
    let reader = ClientConfigReader::for_connector::<SnowflakeDeclarations>(config);
    check_access_token(reader)?;
    check_trust_root(reader)
}

fn check_access_token(
    reader: ClientConfigReader<'_>,
) -> error_stack::Result<(), OfflineClientConfigError> {
    let key = &snowflake_decl::TOKEN_FILE;
    let path = reader
        .required_config(key)
        .change_context(OfflineClientConfigError::key(key.name))?;
    let Err(error) = AccessToken::read(path) else {
        return Ok(());
    };
    let refusal = match error.current_context() {
        AccessTokenError::Unreadable => OfflineClientConfigError::key(key.name),
        AccessTokenError::TooLong { .. }
        | AccessTokenError::Empty
        | AccessTokenError::NotOneLine => OfflineClientConfigError::NoAccessToken {
            key: key.name.to_owned(),
            limit: MAX_FILE_BYTES,
        },
    };
    Err(error.change_context(refusal))
}

/// The connections add this file's certificates to the default roots. A file without one would
/// fail nothing when the client opens, and leave the authority it was meant to name untrusted.
fn check_trust_root(
    reader: ClientConfigReader<'_>,
) -> error_stack::Result<(), OfflineClientConfigError> {
    let key = &snowflake_decl::TLS_CA;
    let Some(path) = reader.optional(key) else {
        return Ok(());
    };
    let certificates = TlsFile::read(path.into(), "TLS CA certificate")
        .and_then(|file| file.certificates())
        .change_context_lazy(|| OfflineClientConfigError::key(key.name))?;
    if certificates.is_empty() {
        return Err(Report::new(OfflineClientConfigError::NoCertificate {
            key: key.name.to_owned(),
        }));
    }
    Ok(())
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "client_tests.rs"]
mod tests;
