//! The client configuration a connector is started with.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The resolved configuration entries of a client and the resource mounts they read
//!   files from, template rendering of configuration values, lookup of required, optional and
//!   boolean keys, the TLS file paths and PEM material a client names, what an operator is shown for
//!   a TLS file the node cannot read, and the parsed retry policy with its doubling delay.
//! - **Depends on.** The vocabulary's configuration entries, the template engine and the
//!   filesystem.
//! - **Must not know.** How a resource mount is resolved, how retry backoff is scheduled, or any
//!   connector's driver.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{collections::BTreeMap, fs, io, path::PathBuf, time::Duration};

use error_stack::{Report, ResultExt as _};
use nervix_primitives::sync::Arc;
use tempfile::TempDir;
use thiserror::Error;
use upon::Engine as TemplateEngine;

pub type ClientConfigResult<T> = Result<T, Report<ClientConfigError>>;

/// A network-free driver check refused configuration before a client could be committed.
/// Driver causes remain beneath this context; public command projection renders only this
/// key-bearing context because a driver error can quote credentials from its input.
#[derive(Debug, Error)]
pub enum OfflineClientConfigError {
    #[error("invalid client config key '{key}'")]
    InvalidKey { key: String },
    #[error("the driver refused its client configuration")]
    Configuration,
    #[error("client config key '{key}' holds no certificate")]
    NoCertificate { key: String },
    #[error(
        "client config parameter '{key}' sizes the connection pool; declare POOL SIZE MIN ... MAX \
         ... on the client"
    )]
    PoolSizing { key: String },
    #[error("native client configuration inspection did not complete synchronously")]
    IncompleteInspection,
}

impl OfflineClientConfigError {
    pub fn key(key: impl Into<String>) -> Self {
        Self::InvalidKey { key: key.into() }
    }
}

#[derive(Debug, Error)]
pub enum ClientConfigError {
    #[error("failed to compile client config template for key '{key}'")]
    CompileTemplate { key: String },
    #[error("failed to render client config template for key '{key}'")]
    RenderTemplate { key: String },
    #[error("TLS client authentication requires both 'tls_cert_file' and 'tls_key_file'")]
    IncompleteTlsIdentity,
    /// The node could not read a TLS file the client names. The filesystem's error is beneath.
    #[error("failed to read {label} '{path}'")]
    ReadTlsFile { label: String, path: PathBuf },
    /// The client of `connector` names no value for the required `key`; the connector is named by
    /// its kind's display.
    #[error("missing {connector} client config key '{key}'")]
    MissingRequired {
        connector: nervix_models::ConnectorKind,
        key: String,
    },
    #[error("invalid boolean client config key '{key}' value '{value}'")]
    InvalidBoolean { key: String, value: String },
    /// A deadline key's value breaks the vocabulary's deadline rule, which the cause beneath names.
    #[error("invalid client config key '{key}'")]
    InvalidDeadline { key: &'static str },
}

impl ClientConfigError {
    /// What an operator is shown for a TLS file the node could not read: the file, then the
    /// filesystem's reason. Nothing for a report of any other failure.
    ///
    /// That reason is the most specific cause of the failure and names no file, so whoever shows
    /// an operator one cause of a report shows this description for such a file instead.
    pub fn unreadable_tls_file<C>(report: &Report<C>) -> Option<String> {
        let Some(unreadable @ Self::ReadTlsFile { .. }) = report.downcast_ref::<Self>() else {
            return None;
        };
        let reason = report.downcast_ref::<io::Error>()?;
        Some(format!("{unreadable}: {reason}"))
    }
}

#[derive(Debug, Clone)]
pub struct ClientTlsPaths {
    pub ca_file: Option<PathBuf>,
    pub cert_file: Option<PathBuf>,
    pub key_file: Option<PathBuf>,
}

impl ClientTlsPaths {
    pub fn is_empty(&self) -> bool {
        self.ca_file.is_none() && self.cert_file.is_none() && self.key_file.is_none()
    }
}

pub fn render_client_config_template<T: serde::Serialize>(
    template_engine: &TemplateEngine<'_>,
    key: &str,
    value: &str,
    context: &T,
) -> ClientConfigResult<String> {
    let template = template_engine.compile(value).map_err(|source| {
        Report::new(source).change_context(ClientConfigError::CompileTemplate {
            key: key.to_string(),
        })
    })?;
    template
        .render(template_engine, context)
        .to_string()
        .map_err(|source| {
            Report::new(source).change_context(ClientConfigError::RenderTemplate {
                key: key.to_string(),
            })
        })
}

pub fn client_tls_paths(config: &[nervix_models::ClientConfigEntry]) -> ClientTlsPaths {
    ClientTlsPaths {
        ca_file: optional_client_config_value(config, "tls_ca_file").map(PathBuf::from),
        cert_file: optional_client_config_value(config, "tls_cert_file").map(PathBuf::from),
        key_file: optional_client_config_value(config, "tls_key_file").map(PathBuf::from),
    }
}

pub(crate) fn client_identity_pem(tls: &ClientTlsPaths) -> ClientConfigResult<Option<Vec<u8>>> {
    match (&tls.cert_file, &tls.key_file) {
        (Some(cert_file), Some(key_file)) => {
            let mut pem = read_tls_file(cert_file, "TLS certificate")?;
            // A certificate file need not end its last line, and the key's section starts one.
            pem.push(b'\n');
            pem.extend(read_tls_file(key_file, "TLS private key")?);
            Ok(Some(pem))
        }
        (None, None) => Ok(None),
        _ => Err(Report::new(ClientConfigError::IncompleteTlsIdentity)),
    }
}

/// The bytes of the TLS file at `path`, which the client uses as its `label`. A file the node
/// cannot read keeps the filesystem's error beneath the file it names.
pub fn read_tls_file(path: &PathBuf, label: &str) -> ClientConfigResult<Vec<u8>> {
    fs::read(path).change_context_lazy(|| ClientConfigError::ReadTlsFile {
        label: label.to_string(),
        path: path.clone(),
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParsedRetryPolicy {
    pub backoff: Duration,
    pub max_backoff: Duration,
}

#[derive(Clone, Debug, Default)]
pub struct ResolvedClientConfig {
    pub entries: Vec<nervix_models::ClientConfigEntry>,
    pub mounts: Option<Arc<ClientResourceMounts>>,
}

/// The resource mounts a resolved client configuration reads its files from.
///
/// The host resolves every mount into a directory under one temporary root and renders the
/// resolved paths into the configuration entries. This value only keeps that root alive: while it
/// is held, the rendered paths stay readable, and dropping it removes the root.
#[derive(Debug)]
pub struct ClientResourceMounts {
    _root: TempDir,
    _aliases: BTreeMap<String, PathBuf>,
}

impl ClientResourceMounts {
    /// Holds the root the host resolved its mounts under, with the path each alias resolved to.
    pub fn new(root: TempDir, aliases: BTreeMap<String, PathBuf>) -> Self {
        Self {
            _root: root,
            _aliases: aliases,
        }
    }
}

/// The value `config` names for `key`, which a client of `connector` requires.
pub fn client_config_value(
    config: &[nervix_models::ClientConfigEntry],
    key: &str,
    connector: nervix_models::ConnectorKind,
) -> ClientConfigResult<String> {
    let entry = config
        .iter()
        .find(|entry| entry.key.eq_ignore_ascii_case(key));
    match entry {
        Some(entry) => Ok(entry.value.clone()),
        None => Err(Report::new(ClientConfigError::MissingRequired {
            connector,
            key: key.to_string(),
        })),
    }
}

pub fn optional_client_config_value<'a>(
    config: &'a [nervix_models::ClientConfigEntry],
    key: &str,
) -> Option<&'a str> {
    config
        .iter()
        .find(|entry| entry.key.eq_ignore_ascii_case(key))
        .map(|entry| entry.value.as_str())
}

pub fn optional_bool_client_config_value(
    config: &[nervix_models::ClientConfigEntry],
    key: &str,
) -> ClientConfigResult<Option<bool>> {
    let Some(value) = optional_client_config_value(config, key) else {
        return Ok(None);
    };

    if value.eq_ignore_ascii_case("true") {
        Ok(Some(true))
    } else if value.eq_ignore_ascii_case("false") {
        Ok(Some(false))
    } else {
        Err(Report::new(ClientConfigError::InvalidBoolean {
            key: key.to_string(),
            value: value.to_string(),
        }))
    }
}

pub fn next_retry_delay(
    current: Duration,
    policy: ParsedRetryPolicy,
    settings: crate::RetryBackoffSettings,
) -> Duration {
    settings.next_delay(current, policy.max_backoff)
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use error_stack::{AttachmentKind, FrameKind};
    use meticulous::{OptionExt as _, ResultExt as _};

    use super::*;

    #[test]
    fn next_retry_delay_doubles_and_caps() {
        let policy = ParsedRetryPolicy {
            backoff: Duration::from_millis(100),
            max_backoff: Duration::from_secs(1),
        };

        assert_eq!(
            next_retry_delay(
                policy.backoff,
                policy,
                crate::RetryBackoffSettings::default()
            ),
            Duration::from_millis(200)
        );
        assert_eq!(
            next_retry_delay(
                Duration::from_millis(700),
                policy,
                crate::RetryBackoffSettings::default()
            ),
            Duration::from_secs(1)
        );
    }

    #[test]
    fn client_config_reports_template_and_tls_identity_shape_errors() {
        let template = render_client_config_template(
            &TemplateEngine::new(),
            "password",
            "{{",
            &serde_json::json!({}),
        )
        .expect_err("an incomplete template must fail compilation");
        assert!(matches!(
            template.current_context(),
            ClientConfigError::CompileTemplate { key } if key == "password"
        ));
        assert!(template.downcast_ref::<upon::Error>().is_some());

        let rendering = render_client_config_template(
            &TemplateEngine::new(),
            "password",
            "{{missing}}",
            &serde_json::json!({}),
        )
        .expect_err("a missing template variable must fail rendering");
        assert!(rendering.downcast_ref::<upon::Error>().is_some());

        let tls = ClientTlsPaths {
            ca_file: None,
            cert_file: Some(PathBuf::from("client.pem")),
            key_file: None,
        };
        let identity = client_identity_pem(&tls)
            .expect_err("a TLS identity requires both certificate and key files");
        assert!(matches!(
            identity.current_context(),
            ClientConfigError::IncompleteTlsIdentity
        ));
    }

    /// A TLS file the node cannot read keeps the filesystem's error beneath the file it names, so
    /// a caller tells a missing file from any other failure without reading text, and nothing
    /// copies that error into text beside it.
    #[test]
    fn a_tls_file_that_cannot_be_read_keeps_its_io_error_beneath_the_file_it_names() {
        let directory = tempfile::tempdir().assured("a temporary directory can be created");
        let missing = directory.path().join("missing.pem");
        for (path, kind) in [
            (missing, io::ErrorKind::NotFound),
            (directory.path().to_path_buf(), io::ErrorKind::IsADirectory),
        ] {
            let Err(unread) = read_tls_file(&path, "TLS CA certificate") else {
                panic!("'{}' is no file to read", path.display());
            };
            assert!(matches!(
                unread.current_context(),
                ClientConfigError::ReadTlsFile { label, path: named }
                    if label == "TLS CA certificate" && *named == path
            ));
            let cause = unread
                .downcast_ref::<io::Error>()
                .assured("the filesystem's error stays typed beneath the file");
            assert_eq!(cause.kind(), kind);
            for frame in unread.frames() {
                assert!(
                    !matches!(
                        frame.kind(),
                        FrameKind::Attachment(AttachmentKind::Printable(_))
                    ),
                    "the cause is no text beside the file: {unread:?}"
                );
            }
            let described = format!(
                "failed to read TLS CA certificate '{}': {cause}",
                path.display()
            );
            assert_eq!(format!("{unread:#}"), described);

            // Whatever a connector and its host put above the failure, an operator reads the same.
            let refused = unread
                .change_context(crate::TlsClientConfigError::ReadCaCertificate { path })
                .change_context(OfflineClientConfigError::key("tls_ca_file"))
                .attach_printable("a connector's own description");
            assert_eq!(
                ClientConfigError::unreadable_tls_file(&refused),
                Some(described)
            );
        }
    }

    /// Only a TLS file the node cannot read has this description: another client configuration
    /// failure has none, whatever is beneath it, and neither has an I/O error of something else.
    #[test]
    fn another_failure_is_no_unreadable_tls_file() {
        let interrupted = || Report::new(io::Error::from(io::ErrorKind::ConnectionReset));
        let another_key =
            interrupted().change_context(ClientConfigError::InvalidDeadline { key: "timeout_ms" });
        assert_eq!(ClientConfigError::unreadable_tls_file(&another_key), None);
        assert_eq!(ClientConfigError::unreadable_tls_file(&interrupted()), None);
    }

    /// A required key a client leaves out names the client's connector by the kind's display, the
    /// one spelling every diagnostic uses, whichever connector reads it.
    #[test]
    fn a_missing_required_key_names_its_connector_by_the_kinds_display() {
        use strum::IntoEnumIterator as _;

        let present = [nervix_models::ClientConfigEntry {
            key: "ADDR".to_string(),
            value: "broker:9092".to_string(),
        }];
        for connector in nervix_models::ConnectorKind::iter() {
            let found = client_config_value(&present, "addr", connector)
                .assured("a key is found whatever its letter case");
            assert_eq!(found, "broker:9092");
            let Err(missing) = client_config_value(&[], "addr", connector) else {
                panic!("a client without the key cannot supply it");
            };
            assert!(matches!(
                missing.current_context(),
                ClientConfigError::MissingRequired { connector: named, key }
                    if *named == connector && key == "addr"
            ));
            assert_eq!(
                format!("{missing:#}"),
                format!("missing {} client config key 'addr'", connector.keyword())
            );
        }
    }
}
