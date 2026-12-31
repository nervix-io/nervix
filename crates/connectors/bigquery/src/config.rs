//! BigQuery client settings, confidential access-token reading and offline validation.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Parsing validated BigQuery client entries into typed runtime settings, reading the
//!   mounted `token_file` through the node's bounded executor into a zeroized buffer, and
//!   network-free pre-commit validation of BigQuery client configuration and mounted files.
//! - **Depends on.** The connector contract's configuration reader, deadlines, TLS file parser and
//!   bounded executor, driver-free BigQuery declarations, and `zeroize`.
//! - **Must not know.** Network connections, BigQuery table schemas, protobuf encoding or graph
//!   state.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns BigQuery client settings and confidential token reading"
    )
)]

use std::{
    fmt,
    fs::File,
    io::Read as _,
    path::{Path, PathBuf},
    time::Duration,
};

use error_stack::{Report, ResultExt as _};
use nervix_connector::{
    ClientConfigError, ClientConfigReader, ClientConfigReaderExt as _, ConfiguredDeadline,
    EmitterOpenError, EmitterStartResult, OfflineClientConfigError, TlsFile, client_tls_paths,
};
use nervix_connector_bigquery_declarations::{self as bigquery_decl, BigQueryDeclarations};
use nervix_execution::{Executor, MemoryClass};
use nervix_models::{ClientConfigEntry, ConnectorKind};
use thiserror::Error;
use url::Url;
use zeroize::Zeroize;

const BIGQUERY: ConnectorKind = ConnectorKind::BigQuery;

/// The largest OAuth access-token file the connector will read, in bytes.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "Google OAuth 2.0 access tokens are at most ~2 KiB; 64 KiB bounds memory while \
                  giving ample headroom for whitespace and future token formats"
    )
)]
const MAX_TOKEN_FILE_BYTES: u64 = 64 * 1024;

/// A confidential OAuth access token read from a mounted file and cleared from memory on drop.
///
/// `Debug` never reveals the token text, and no `Display` or serialization exists.
pub(crate) struct AccessToken {
    value: String,
}

impl AccessToken {
    /// Parses raw token file bytes into a validated header-safe bearer token.
    ///
    /// Trailing CR/LF line endings are stripped. Any remaining whitespace, control characters or
    /// empty content is rejected without quoting the bytes.
    pub(crate) fn from_bytes(mut raw: Vec<u8>) -> Result<Self, Report<TokenReadError>> {
        let result = (|| {
            let text = std::str::from_utf8(&raw).change_context(TokenReadError::Invalid)?;
            let trimmed = text.trim_end_matches(['\r', '\n']);
            if trimmed.is_empty() || trimmed.bytes().any(|byte| byte <= 0x20 || byte >= 0x7f) {
                return Err(Report::new(TokenReadError::Invalid));
            }
            Ok(Self {
                value: trimmed.to_owned(),
            })
        })();
        raw.zeroize();
        result
    }

    /// Reads and validates the mounted token file synchronously with a strict byte bound.
    pub(crate) fn read_sync(path: &Path) -> Result<Self, Report<TokenReadError>> {
        let file = File::open(path).change_context(TokenReadError::Unreadable)?;
        let metadata = file.metadata().change_context(TokenReadError::Unreadable)?;
        if !metadata.is_file() {
            return Err(Report::new(TokenReadError::Unreadable));
        }
        if metadata.len() > MAX_TOKEN_FILE_BYTES {
            return Err(Report::new(TokenReadError::TooLarge {
                limit: MAX_TOKEN_FILE_BYTES,
            }));
        }
        let mut raw = Vec::new();
        let read_limit = MAX_TOKEN_FILE_BYTES
            .checked_add(1)
            .unwrap_or(MAX_TOKEN_FILE_BYTES);
        let mut limited = file.take(read_limit);
        limited
            .read_to_end(&mut raw)
            .change_context(TokenReadError::Unreadable)?;
        let read_len = u64::try_from(raw.len()).unwrap_or(u64::MAX);
        if read_len > MAX_TOKEN_FILE_BYTES {
            raw.zeroize();
            return Err(Report::new(TokenReadError::TooLarge {
                limit: MAX_TOKEN_FILE_BYTES,
            }));
        }
        Self::from_bytes(raw)
    }

    /// Reads the mounted token file on the node's bounded executor so open never blocks an async
    /// worker thread.
    pub(crate) async fn read_on_executor(
        executor: &Executor,
        path: PathBuf,
    ) -> Result<Self, Report<TokenReadError>> {
        let reservation = executor
            .reserve(MemoryClass::Commands, MAX_TOKEN_FILE_BYTES)
            .await
            .change_context(TokenReadError::Executor)?;
        executor
            .run_blocking(reservation, move |_charge, cancellation| {
                if cancellation.is_cancelled() {
                    return Err(Report::new(TokenReadError::Executor));
                }
                Self::read_sync(&path)
            })
            .await
            .change_context(TokenReadError::Executor)?
    }

    /// Borrows the raw token value in unit tests.
    #[cfg(test)]
    pub(crate) fn expose(&self) -> &str {
        &self.value
    }

    /// Formats a sensitive `Bearer <token>` header value. Callers must mark the resulting header
    /// as sensitive and clear or drop it promptly.
    pub(crate) fn bearer_header(&self) -> String {
        format!("Bearer {}", self.value)
    }
}

impl Drop for AccessToken {
    fn drop(&mut self) {
        self.value.zeroize();
    }
}

impl fmt::Debug for AccessToken {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("AccessToken(redacted)")
    }
}

#[derive(Debug, Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "token file errors never quote file contents or secrets"
    )
)]
pub(crate) enum TokenReadError {
    #[error("BIGQUERY client config key 'token_file' could not be read")]
    Unreadable,
    #[error("BIGQUERY client config key 'token_file' exceeds {limit} bytes")]
    TooLarge { limit: u64 },
    #[error(
        "BIGQUERY client config key 'token_file' must hold a single non-empty header-safe access \
         token"
    )]
    Invalid,
    #[error("BIGQUERY token file read could not run on the node executor")]
    Executor,
}

/// Maximum size of a mounted PEM CA bundle read for gRPC TLS.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "1 MiB comfortably holds any PEM trust bundle while bounding memory"
    )
)]
const MAX_CA_FILE_BYTES: u64 = 1024 * 1024;

/// Reads an optional mounted TLS CA PEM file on the node's bounded executor so open never blocks
/// an async worker thread.
pub(crate) async fn read_ca_pem_on_executor(
    executor: &Executor,
    path: PathBuf,
) -> Result<Vec<u8>, Report<TokenReadError>> {
    let reservation = executor
        .reserve(MemoryClass::Commands, MAX_CA_FILE_BYTES)
        .await
        .change_context(TokenReadError::Executor)?;
    executor
        .run_blocking(reservation, move |_charge, cancellation| {
            if cancellation.is_cancelled() {
                return Err(Report::new(TokenReadError::Executor));
            }
            let file = File::open(&path).change_context(TokenReadError::Unreadable)?;
            let metadata = file.metadata().change_context(TokenReadError::Unreadable)?;
            if !metadata.is_file() {
                return Err(Report::new(TokenReadError::Unreadable));
            }
            if metadata.len() > MAX_CA_FILE_BYTES {
                return Err(Report::new(TokenReadError::TooLarge {
                    limit: MAX_CA_FILE_BYTES,
                }));
            }
            let mut raw = Vec::new();
            let read_limit = MAX_CA_FILE_BYTES
                .checked_add(1)
                .unwrap_or(MAX_CA_FILE_BYTES);
            let mut limited = file.take(read_limit);
            limited
                .read_to_end(&mut raw)
                .change_context(TokenReadError::Unreadable)?;
            if u64::try_from(raw.len()).unwrap_or(u64::MAX) > MAX_CA_FILE_BYTES {
                return Err(Report::new(TokenReadError::TooLarge {
                    limit: MAX_CA_FILE_BYTES,
                }));
            }
            Ok(raw)
        })
        .await
        .change_context(TokenReadError::Executor)?
}

/// Validated runtime settings parsed once from a `BIGQUERY CLIENT`'s emitter entries.
#[derive(Debug, Clone)]
pub(crate) struct BigQuerySettings {
    pub(crate) endpoint: Url,
    pub(crate) write_endpoint: Url,
    pub(crate) project: String,
    pub(crate) dataset: String,
    pub(crate) token_file: PathBuf,
    pub(crate) connect_timeout: Duration,
    pub(crate) request_timeout: Duration,
}

impl BigQuerySettings {
    pub(crate) fn parse(config: &[ClientConfigEntry]) -> EmitterStartResult<Self> {
        let reader = ClientConfigReader::for_connector::<BigQueryDeclarations>(config);
        let endpoint_raw = reader
            .required_config(&bigquery_decl::ENDPOINT)
            .map_err(invalid_configuration)?;
        let endpoint =
            bigquery_decl::validate_https_origin(bigquery_decl::ENDPOINT.name, endpoint_raw)
                .map_err(invalid_configuration)?;
        let write_endpoint_raw = reader
            .required_config(&bigquery_decl::WRITE_ENDPOINT)
            .map_err(invalid_configuration)?;
        let write_endpoint = bigquery_decl::validate_https_origin(
            bigquery_decl::WRITE_ENDPOINT.name,
            write_endpoint_raw,
        )
        .map_err(invalid_configuration)?;
        let project = reader
            .required_config(&bigquery_decl::PROJECT)
            .map_err(invalid_configuration)?;
        bigquery_decl::validate_project_id(project).map_err(invalid_configuration)?;
        let dataset = reader
            .required_config(&bigquery_decl::DATASET)
            .map_err(invalid_configuration)?;
        bigquery_decl::validate_dataset_id(dataset).map_err(invalid_configuration)?;
        let token_file = reader
            .required_config(&bigquery_decl::TOKEN_FILE)
            .map_err(invalid_configuration)?;
        if token_file.is_empty() {
            return Err(invalid_configuration(Report::new(
                ClientConfigError::MissingRequired {
                    connector: BIGQUERY,
                    key: bigquery_decl::TOKEN_FILE.name.to_owned(),
                },
            )));
        }
        let connect_timeout = ConfiguredDeadline::connect(reader)
            .map_err(invalid_configuration)?
            .bound();
        let request_timeout = ConfiguredDeadline::timeout(reader)
            .map_err(invalid_configuration)?
            .ok_or_else(|| {
                invalid_configuration(Report::new(ClientConfigError::MissingRequired {
                    connector: BIGQUERY,
                    key: bigquery_decl::TIMEOUT.name.to_owned(),
                }))
            })?
            .bound();
        Ok(Self {
            endpoint,
            write_endpoint,
            project: project.to_owned(),
            dataset: dataset.to_owned(),
            token_file: PathBuf::from(token_file),
            connect_timeout,
            request_timeout,
        })
    }
}

pub(crate) fn invalid_configuration<C>(cause: Report<C>) -> Report<EmitterOpenError>
where
    C: error_stack::Context,
{
    let description = match ClientConfigError::unusable_tls_file(&cause) {
        Some(unusable) => unusable,
        None => cause.current_context().to_string(),
    };
    cause
        .change_context(EmitterOpenError::InvalidConfiguration {
            connector: BIGQUERY.keyword(),
        })
        .attach_printable(description)
}

/// Validates a rendered BigQuery client's settings and mounted files before commit without opening
/// any network connection.
pub fn validate_client_configuration(
    config: &[ClientConfigEntry],
) -> error_stack::Result<(), OfflineClientConfigError> {
    let reader = ClientConfigReader::for_connector::<BigQueryDeclarations>(config);
    if let Some(endpoint) = reader.optional(&bigquery_decl::ENDPOINT) {
        bigquery_decl::validate_https_origin(bigquery_decl::ENDPOINT.name, endpoint)
            .change_context_lazy(|| OfflineClientConfigError::key(bigquery_decl::ENDPOINT.name))?;
    }
    if let Some(write_endpoint) = reader.optional(&bigquery_decl::WRITE_ENDPOINT) {
        bigquery_decl::validate_https_origin(bigquery_decl::WRITE_ENDPOINT.name, write_endpoint)
            .change_context_lazy(|| {
                OfflineClientConfigError::key(bigquery_decl::WRITE_ENDPOINT.name)
            })?;
    }
    if let Some(project) = reader.optional(&bigquery_decl::PROJECT) {
        bigquery_decl::validate_project_id(project)
            .change_context_lazy(|| OfflineClientConfigError::key(bigquery_decl::PROJECT.name))?;
    }
    if let Some(dataset) = reader.optional(&bigquery_decl::DATASET) {
        bigquery_decl::validate_dataset_id(dataset)
            .change_context_lazy(|| OfflineClientConfigError::key(bigquery_decl::DATASET.name))?;
    }
    if let Some(token_path) = reader.optional(&bigquery_decl::TOKEN_FILE) {
        AccessToken::read_sync(Path::new(token_path)).change_context_lazy(|| {
            OfflineClientConfigError::key(bigquery_decl::TOKEN_FILE.name)
        })?;
    }
    let tls = client_tls_paths(reader);
    if let Some(ca_file) = tls.ca_file {
        let file = TlsFile::read(ca_file, "BigQuery TLS CA certificate")
            .change_context_lazy(|| OfflineClientConfigError::key(bigquery_decl::TLS_CA.name))?;
        let certs = file
            .certificates()
            .change_context_lazy(|| OfflineClientConfigError::key(bigquery_decl::TLS_CA.name))?;
        if certs.is_empty() {
            return Err(Report::new(OfflineClientConfigError::NoCertificate {
                key: bigquery_decl::TLS_CA.name.to_owned(),
            }));
        }
    }
    Ok(())
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "tests BigQuery config and secret token validation")
)]
mod tests {
    use super::*;

    #[test]
    fn access_token_trims_trailing_newlines_and_redacts_debug() {
        let token = AccessToken::from_bytes(b"ya29.test-token\r\n".to_vec())
            .expect("valid token with trailing CRLF");
        assert_eq!(token.expose(), "ya29.test-token");
        assert_eq!(format!("{token:?}"), "AccessToken(redacted)");
    }

    #[test]
    fn access_token_rejects_empty_or_whitespace_without_quoting() {
        for bad in [
            b"".as_slice(),
            b"\n",
            b"bad token with space",
            b"line1\nline2",
            b"bad\x7ftoken",
            &[0xff, 0xfe],
        ] {
            let err = AccessToken::from_bytes(bad.to_vec()).expect_err("invalid token rejected");
            let rendered = format!("{err:?}");
            assert!(!rendered.contains("bad token"));
            assert!(!rendered.contains("line1"));
        }
    }
}
