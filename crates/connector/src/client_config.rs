//! The client configuration a connector is started with.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The resolved configuration entries of a client, the resource mounts they read files
//!   from and which files lie in them, template rendering of configuration values, lookup of
//!   required, optional and boolean keys, the TLS files a client names with the certificates and
//!   private keys they hold, what an operator is shown for a TLS file the node cannot use, and the
//!   parsed retry policy with its doubling delay.
//! - **Depends on.** The vocabulary's configuration entries, the template engine, the filesystem and
//!   the shared reader of PEM texts.
//! - **Must not know.** How a resource mount is resolved, how retry backoff is scheduled, or any
//!   connector's driver.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{
    collections::BTreeMap,
    fs, io,
    path::{Path, PathBuf},
    time::Duration,
};

use error_stack::{Report, ResultExt as _};
use nervix_connector_declarations::{
    ClientConfigKey, ClientConfigReader, InvalidDeclaredBool, MissingDeclaredKey, MissingSecretKey,
};
use nervix_primitives::sync::Arc;
use nervix_tls::{PemDamage, PemText};
use rustls_pki_types::{CertificateDer, PrivateKeyDer};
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
    /// The cause beneath says what is wrong with the file, and nothing repeats what it holds.
    #[error(
        "client config key '{key}' names a file that does not hold one access token: a single \
         line of visible ASCII characters, in at most {limit} bytes"
    )]
    NoAccessToken { key: String, limit: usize },
    /// The cause beneath says what is wrong with the key file, and nothing repeats what it holds.
    #[error(
        "client config key '{key}' names a file that does not hold one unencrypted PKCS#8 PEM RSA \
         signing key of at least 2048 bits (in at most {limit} bytes): {reason}"
    )]
    NoRsaPrivateKey {
        key: String,
        limit: usize,
        reason: &'static str,
    },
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
    /// The node read a TLS file the client names and cannot use what it holds. The file and the kind
    /// of its damage are all there is to say: the PEM parser's own error repeats what it read, and a
    /// damaged private key is still a secret.
    #[error("{label} '{path}' {damage}")]
    DamagedTlsFile {
        label: String,
        path: PathBuf,
        damage: PemDamage,
    },
    /// Parts of the trust store of the client's host could not be read, and the client's driver
    /// takes only a store it can read whole.
    #[error("failed to read the host's TLS trust store: {}", UnreadHostTrust::list(.parts))]
    ReadHostTrust { parts: Vec<UnreadHostTrust> },
    /// The client's driver refused the TLS files it reads itself, and the node finds nothing wrong
    /// with them: one was replaced meanwhile, or the driver reads them by rules of its own.
    #[error(
        "the driver refused the client's TLS files for a reason that may repeat what they hold, \
         so it is withheld"
    )]
    RefusedTlsFiles,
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

impl From<MissingDeclaredKey> for ClientConfigError {
    fn from(error: MissingDeclaredKey) -> Self {
        Self::MissingRequired {
            connector: error.connector,
            key: error.key.to_string(),
        }
    }
}

impl From<MissingSecretKey> for ClientConfigError {
    fn from(error: MissingSecretKey) -> Self {
        Self::MissingRequired {
            connector: error.connector,
            key: error.key,
        }
    }
}

impl From<InvalidDeclaredBool> for ClientConfigError {
    fn from(error: InvalidDeclaredBool) -> Self {
        Self::InvalidBoolean {
            key: error.key.to_string(),
            value: error.value,
        }
    }
}

/// Extension methods adapting [`ClientConfigReader`] results into [`ClientConfigResult`].
pub trait ClientConfigReaderExt<'a> {
    fn required_config(self, key: &ClientConfigKey) -> ClientConfigResult<&'a str>;
    fn optional_bool_config(self, key: &ClientConfigKey) -> ClientConfigResult<Option<bool>>;
    fn secret_key_config(self, key: &str) -> ClientConfigResult<&'a str>;
}

impl<'a> ClientConfigReaderExt<'a> for ClientConfigReader<'a> {
    fn required_config(self, key: &ClientConfigKey) -> ClientConfigResult<&'a str> {
        self.required(key).map_err(|report| {
            Report::new(ClientConfigError::from(report.current_context().clone()))
        })
    }

    fn optional_bool_config(self, key: &ClientConfigKey) -> ClientConfigResult<Option<bool>> {
        self.optional_bool(key).map_err(|report| {
            Report::new(ClientConfigError::from(report.current_context().clone()))
        })
    }

    fn secret_key_config(self, key: &str) -> ClientConfigResult<&'a str> {
        self.secret_key(key).map_err(|report| {
            Report::new(ClientConfigError::from(report.current_context().clone()))
        })
    }
}

/// Why a part of the host's trust store could not be read.
#[derive(Debug, Error)]
pub enum UnreadHostTrust {
    /// The filesystem or the platform did not hand the part over. The reason names it.
    #[error("{0}")]
    Unavailable(rustls_native_certs::Error),
    /// A file of the store is damaged. The store's reader does not say which one, and the PEM
    /// parser's error repeats what the file holds, so the kind of the damage is all there is to
    /// say.
    #[error("a file of it {0}")]
    Damaged(PemDamage),
}

impl From<rustls_native_certs::Error> for UnreadHostTrust {
    fn from(unread: rustls_native_certs::Error) -> Self {
        let rustls_native_certs::Error { context, kind } = unread;
        match kind {
            rustls_native_certs::ErrorKind::Pem(refusal) => Self::Damaged(refusal.into()),
            kind => Self::Unavailable(rustls_native_certs::Error { context, kind }),
        }
    }
}

impl UnreadHostTrust {
    fn list(parts: &[Self]) -> String {
        let parts: Vec<String> = parts.iter().map(Self::to_string).collect();
        parts.join("; ")
    }
}

impl ClientConfigError {
    /// What an operator is shown for TLS files the node cannot use: a file with the filesystem's
    /// reason when it could not be read, and with the kind of its damage when it could; the parts
    /// of the host's trust store that could not be read; or that the client's driver refused files
    /// the node finds nothing wrong with. Nothing for a report of any other failure.
    ///
    /// The filesystem's reason is the most specific cause of such a failure and names no file, so
    /// whoever shows an operator one cause of a report shows this description instead.
    pub fn unusable_tls_file<C>(report: &Report<C>) -> Option<String> {
        let unusable = report.downcast_ref::<Self>()?;
        match unusable {
            Self::ReadTlsFile { .. } => {
                let reason = report.downcast_ref::<io::Error>()?;
                Some(format!("{unusable}: {reason}"))
            }
            Self::DamagedTlsFile { .. } | Self::ReadHostTrust { .. } | Self::RefusedTlsFiles => {
                Some(unusable.to_string())
            }
            Self::CompileTemplate { .. }
            | Self::RenderTemplate { .. }
            | Self::IncompleteTlsIdentity
            | Self::MissingRequired { .. }
            | Self::InvalidBoolean { .. }
            | Self::InvalidDeadline { .. } => None,
        }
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

pub fn client_tls_paths(reader: ClientConfigReader<'_>) -> ClientTlsPaths {
    ClientTlsPaths {
        ca_file: reader
            .optional_shared(&ClientConfigKey::TLS_CA)
            .map(PathBuf::from),
        cert_file: reader
            .optional_shared(&ClientConfigKey::TLS_CERT)
            .map(PathBuf::from),
        key_file: reader
            .optional_shared(&ClientConfigKey::TLS_KEY)
            .map(PathBuf::from),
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

/// A TLS file a client names, read, with the certificates and the private key it holds.
///
/// A file that cannot be used is described by its label, its path and the kind of its damage
/// ([`ClientConfigError::DamagedTlsFile`]). What the file holds may be a private key, so the value
/// has no printable form.
pub struct TlsFile {
    /// What the client uses the file as, such as `TLS private key`.
    label: &'static str,
    path: PathBuf,
    pem: Vec<u8>,
}

impl TlsFile {
    /// Reads the file at `path`, which the client uses as its `label`.
    pub fn read(path: PathBuf, label: &'static str) -> ClientConfigResult<Self> {
        let pem = read_tls_file(&path, label)?;
        Ok(Self { label, path, pem })
    }

    /// Every certificate of the file, in its order: none when it holds no certificate.
    pub fn certificates(&self) -> ClientConfigResult<Vec<CertificateDer<'static>>> {
        PemText::new(&self.pem)
            .certificates()
            .map_err(|damage| self.damaged(damage))
    }

    /// Every certificate of a file that must hold at least one, in its order.
    pub fn required_certificates(&self) -> ClientConfigResult<Vec<CertificateDer<'static>>> {
        PemText::new(&self.pem)
            .required_certificates()
            .map_err(|damage| self.damaged(damage))
    }

    /// The first private key of the file, or none when it holds no private key.
    pub fn private_key(&self) -> ClientConfigResult<Option<PrivateKeyDer<'static>>> {
        PemText::new(&self.pem)
            .private_key()
            .map_err(|damage| self.damaged(damage))
    }

    /// The first private key of a file that must hold one.
    pub fn required_private_key(&self) -> ClientConfigResult<PrivateKeyDer<'static>> {
        PemText::new(&self.pem)
            .required_private_key()
            .map_err(|damage| self.damaged(damage))
    }

    /// The text of the file, for a driver that parses text itself.
    pub fn text(&self) -> ClientConfigResult<&str> {
        match std::str::from_utf8(&self.pem) {
            Ok(text) => Ok(text),
            // The refusal beneath says where the text ends, never what stands there.
            Err(refusal) => {
                Err(Report::new(refusal).change_context(self.damage(PemDamage::Unclassified)))
            }
        }
    }

    /// The bytes of the file, for a driver that parses them itself.
    pub fn into_pem(self) -> Vec<u8> {
        self.pem
    }

    /// The refusal of the file for its `damage`.
    pub(crate) fn damaged(&self, damage: PemDamage) -> Report<ClientConfigError> {
        Report::new(self.damage(damage))
    }

    fn damage(&self, damage: PemDamage) -> ClientConfigError {
        ClientConfigError::DamagedTlsFile {
            label: self.label.to_string(),
            path: self.path.clone(),
            damage,
        }
    }
}

/// The two files a client presents itself with, both read.
pub(crate) struct ClientIdentityFiles {
    pub(crate) certificate: TlsFile,
    pub(crate) private_key: TlsFile,
}

impl ClientIdentityFiles {
    /// Reads the files `tls` names, or none when it names neither.
    pub(crate) fn read(tls: &ClientTlsPaths) -> ClientConfigResult<Option<Self>> {
        match (&tls.cert_file, &tls.key_file) {
            (Some(certificate), Some(private_key)) => Ok(Some(Self {
                certificate: TlsFile::read(certificate.clone(), "TLS certificate")?,
                private_key: TlsFile::read(private_key.clone(), "TLS private key")?,
            })),
            (None, None) => Ok(None),
            _ => Err(Report::new(ClientConfigError::IncompleteTlsIdentity)),
        }
    }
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

impl ResolvedClientConfig {
    /// The concrete mounted resource version this configuration was rendered from, when it carries
    /// one.
    pub fn mount_version(&self) -> Option<u64> {
        self.mounts
            .as_deref()
            .and_then(ClientResourceMounts::version)
    }
}

/// The resource mounts a resolved client configuration reads its files from.
///
/// The host resolves every mount into a directory under one temporary root and renders the
/// resolved paths into the configuration entries. This value keeps that root alive: while it is
/// held, the rendered paths stay readable, and dropping it removes the root. It also tells a file of
/// a mounted resource from any other file of the node.
#[derive(Debug)]
pub struct ClientResourceMounts {
    _root: TempDir,
    aliases: BTreeMap<String, PathBuf>,
    version: Option<u64>,
}

impl ClientResourceMounts {
    /// Holds the root the host resolved its mounts under, with the path each alias resolved to.
    pub fn new(root: TempDir, aliases: BTreeMap<String, PathBuf>) -> Self {
        Self {
            _root: root,
            aliases,
            version: None,
        }
    }

    /// Holds the root the host resolved its mounts under, together with the mounted resource's
    /// version number so pooled-client generations stay isolated across live rebinds.
    pub fn with_version(root: TempDir, aliases: BTreeMap<String, PathBuf>, version: u64) -> Self {
        Self {
            _root: root,
            aliases,
            version: Some(version),
        }
    }

    /// The concrete resource version this mount directory was rendered from, when known.
    pub const fn version(&self) -> Option<u64> {
        self.version
    }

    /// Confirm that the rendered path names a file within a declared mount. Check the resolved
    /// path as well so a link or a parent component cannot name a file outside the resource.
    pub fn contains_file(&self, path: &Path) -> std::io::Result<bool> {
        for mount in self.aliases.values() {
            if !path.starts_with(mount) {
                continue;
            }
            let root = mount.canonicalize()?;
            let resolved = path.canonicalize()?;
            return Ok(resolved.starts_with(root) && resolved.is_file());
        }
        Ok(false)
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
pub(crate) mod tests {
    use std::{backtrace::Backtrace, panic::Location};

    use error_stack::{AttachmentKind, FrameKind};
    use meticulous::{OptionExt as _, ResultExt as _};
    use rustls_pki_types::pem::PemObject as _;

    use super::*;

    /// A private key file a copy mistake damaged, in each way that makes the PEM parser's own
    /// error repeat what it read. The key is made up, so no fixture holds a real one.
    pub(crate) struct DamagedKeyFile {
        pub(crate) content: &'static str,
        /// What an operator is told about the file, after its name.
        pub(crate) damage: &'static str,
    }

    impl DamagedKeyFile {
        pub(crate) const ALL: [Self; 2] = [
            // The line breaks are gone, so the parser takes everything between the outer dashes
            // for the label of a section that never ends.
            Self {
                content: "-----BEGIN PRIVATE KEY-----MadeUpKeyNobodyMayRead-----END PRIVATE \
                          KEY-----",
                damage: "has a PEM section without an end",
            },
            // The last dash is gone too, so the parser takes the whole line for the start of a
            // section it cannot read.
            Self {
                content: "-----BEGIN PRIVATE KEY-----MadeUpKeyNobodyMayRead-----END PRIVATE \
                          KEY----",
                damage: "has a PEM section with a malformed start",
            },
        ];

        /// Fails the test when any rendering of `report`, or anything it holds, shows the key, as
        /// text or as the numbers of its bytes.
        pub(crate) fn assert_withheld_by<C>(&self, report: &Report<C>) {
            let mut shown = vec![
                format!("{report}"),
                format!("{report:#}"),
                format!("{report:?}"),
                format!("{report:#?}"),
            ];
            for frame in report.frames() {
                match frame.kind() {
                    FrameKind::Context(context) => {
                        shown.push(format!("{context}"));
                        shown.push(format!("{context:?}"));
                    }
                    FrameKind::Attachment(AttachmentKind::Printable(attachment)) => {
                        shown.push(format!("{attachment}"));
                        shown.push(format!("{attachment:?}"));
                    }
                    // Where a report was created is its own, and holds nothing a file held.
                    FrameKind::Attachment(_) => assert!(
                        frame.is::<Location<'static>>() || frame.is::<Backtrace>(),
                        "what cannot be printed may hold the key: {report:?}"
                    ),
                }
            }
            let key = "MadeUpKeyNobodyMayRead";
            let numbers = key.bytes().map(|byte| byte.to_string());
            let numbers = numbers.collect::<Vec<_>>().join(",");
            for text in shown {
                // A pretty rendering puts each number on a line of its own, so no space counts.
                let compact: String = text.split_whitespace().collect();
                assert!(!compact.contains(key), "the key is shown: {text}");
                assert!(
                    !compact.contains(&numbers),
                    "the key is shown as numbers: {text}"
                );
            }
        }
    }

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
        let Err(identity) = ClientIdentityFiles::read(&tls) else {
            panic!("a TLS identity requires both certificate and key files");
        };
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
                ClientConfigError::unusable_tls_file(&refused),
                Some(described)
            );
        }
    }

    /// A TLS file whose PEM text is damaged is named with the kind of its damage, whatever the
    /// client reads it for, and the failure holds nothing the file holds.
    #[test]
    fn a_damaged_tls_file_is_described_by_its_name_and_its_damage_alone() {
        let directory = tempfile::tempdir().assured("a temporary directory can be created");
        let path = directory.path().join("damaged.pem");
        for damaged in DamagedKeyFile::ALL {
            fs::write(&path, damaged.content).assured("the damaged fixture is writable");
            let file = TlsFile::read(path.clone(), "TLS private key")
                .assured("the damaged file is readable");
            let described = format!("TLS private key '{}' {}", path.display(), damaged.damage);
            for refused in [
                file.certificates().err(),
                file.required_certificates().err(),
                file.private_key().err(),
                file.required_private_key().err(),
            ] {
                let refused = refused.assured("no part of a damaged file is used");
                damaged.assert_withheld_by(&refused);
                assert_eq!(format!("{refused:#}"), described);

                // Whatever a connector and its host put above the failure, an operator reads the
                // same.
                let refused = refused
                    .change_context(crate::TlsClientConfigError::ParseClientKey)
                    .change_context(OfflineClientConfigError::key("tls_key_file"))
                    .attach_printable("a connector's own description");
                assert_eq!(
                    ClientConfigError::unusable_tls_file(&refused),
                    Some(described.clone())
                );
            }
        }
    }

    /// A file without a certificate or a private key is refused only where the client needs one, and
    /// is named with what it lacks.
    #[test]
    fn a_tls_file_without_what_the_client_needs_is_named_with_what_it_lacks() {
        let directory = tempfile::tempdir().assured("a temporary directory can be created");
        let path = directory.path().join("empty.pem");
        fs::write(&path, "no section is written here\n").assured("the fixture is writable");
        let file =
            TlsFile::read(path.clone(), "TLS certificate").assured("the fixture is readable");
        let certificates = file
            .certificates()
            .assured("a client that needs none accepts a file without one");
        assert!(certificates.is_empty());
        let key = file
            .private_key()
            .assured("a client that needs none accepts a file without one");
        assert!(key.is_none());
        for (refused, damage) in [
            (file.required_certificates().err(), PemDamage::NoCertificate),
            (file.required_private_key().err(), PemDamage::NoPrivateKey),
        ] {
            let refused = refused.assured("a client that needs one refuses a file without it");
            assert!(matches!(
                refused.current_context(),
                ClientConfigError::DamagedTlsFile { label, path: named, damage: lacking }
                    if label == "TLS certificate" && *named == path && *lacking == damage
            ));
            assert_eq!(
                ClientConfigError::unusable_tls_file(&refused),
                Some(format!("TLS certificate '{}' {damage}", path.display()))
            );
        }
    }

    /// A file that is not text is refused where a driver takes text, by its name alone: the refusal
    /// beneath says where the text ends and not what the file holds.
    #[test]
    fn a_tls_file_that_is_not_text_is_named_and_never_shown() {
        let directory = tempfile::tempdir().assured("a temporary directory can be created");
        let path = directory.path().join("binary.pem");
        for damaged in DamagedKeyFile::ALL {
            let mut content = damaged.content.as_bytes().to_vec();
            fs::write(&path, &content).assured("the text fixture is writable");
            let file = TlsFile::read(path.clone(), "TLS CA certificate")
                .assured("the text fixture is readable");
            assert_eq!(
                file.text().assured("a damaged PEM text is still a text"),
                damaged.content
            );

            content.push(0xff);
            fs::write(&path, &content).assured("the binary fixture is writable");
            let file = TlsFile::read(path.clone(), "TLS CA certificate")
                .assured("the binary fixture is readable");
            let refused = file
                .text()
                .expect_err("a driver that takes text takes no other bytes");
            damaged.assert_withheld_by(&refused);
            assert_eq!(
                ClientConfigError::unusable_tls_file(&refused),
                Some(format!(
                    "TLS CA certificate '{}' is not valid PEM",
                    path.display()
                ))
            );
        }
    }

    /// The reader of the host's trust store puts the PEM parser's error into its own, so only the
    /// kind of the damage is kept. Every other reason names the part of the store it is about.
    #[test]
    fn an_unread_part_of_the_hosts_trust_store_never_shows_what_a_file_holds() {
        for damaged in DamagedKeyFile::ALL {
            let mut sections = CertificateDer::pem_slice_iter(damaged.content.as_bytes());
            let Some(Err(refusal)) = sections.next() else {
                panic!("the parser refuses the damaged file");
            };
            let unread = UnreadHostTrust::from(rustls_native_certs::Error {
                context: "failed to read PEM from file",
                kind: rustls_native_certs::ErrorKind::Pem(refusal),
            });
            assert_eq!(
                unread.to_string(),
                format!("a file of it {}", damaged.damage)
            );
            damaged.assert_withheld_by(&Report::new(unread));
        }
        let unread = UnreadHostTrust::from(rustls_native_certs::Error {
            context: "failed to open file",
            kind: rustls_native_certs::ErrorKind::Io {
                inner: io::Error::from(io::ErrorKind::NotFound),
                path: PathBuf::from("/etc/ssl/missing.pem"),
            },
        });
        let shown = unread.to_string();
        assert!(matches!(unread, UnreadHostTrust::Unavailable(_)));
        assert!(
            shown.contains("/etc/ssl/missing.pem"),
            "{shown} names the part"
        );
    }

    /// Only a TLS file the node cannot use has this description: another client configuration
    /// failure has none, whatever is beneath it, and neither has an I/O error of something else.
    #[test]
    fn another_failure_is_no_unusable_tls_file() {
        let interrupted = || Report::new(io::Error::from(io::ErrorKind::ConnectionReset));
        let another_key =
            interrupted().change_context(ClientConfigError::InvalidDeadline { key: "timeout_ms" });
        assert_eq!(ClientConfigError::unusable_tls_file(&another_key), None);
        assert_eq!(ClientConfigError::unusable_tls_file(&interrupted()), None);
    }

    /// A file belongs to a mount by where it really lies: beneath the mount, and never outside it
    /// through a parent directory or a link.
    #[test]
    fn a_mount_contains_only_the_files_that_lie_beneath_it() {
        let root = tempfile::tempdir().assured("a temporary directory can be created");
        let identity = root.path().join("writer_identity");
        let certificates = root.path().join("certificates");
        let namesake = root.path().join("writer_identity_2");
        let write = |file: PathBuf| {
            let directory = file.parent().assured("every file lies in a directory");
            std::fs::create_dir_all(directory).assured("the fixture creates its directories");
            std::fs::write(&file, b"held").assured("the fixture writes its files");
            file
        };
        let within = [
            write(identity.join("pat")),
            write(identity.join("tokens/pat")),
            write(certificates.join("ca.pem")),
            identity.join("tokens/../pat"),
        ];
        let elsewhere = [
            write(namesake.join("pat")),
            write(root.path().join("pat")),
            identity.clone(),
            identity.join("../pat"),
            identity.join("../certificates/ca.pem"),
            PathBuf::from("writer_identity/pat"),
            PathBuf::new(),
        ];
        let missing = identity.join("another");
        let mounts = ClientResourceMounts::new(
            root,
            BTreeMap::from([
                ("writer_identity".to_owned(), identity.clone()),
                ("certificates".to_owned(), certificates),
            ]),
        );
        let contains = |path: &Path| mounts.contains_file(path).map_err(|error| error.kind());

        for file in &within {
            assert_eq!(contains(file), Ok(true), "{}", file.display());
        }
        for path in &elsewhere {
            assert_eq!(contains(path), Ok(false), "{}", path.display());
        }
        assert_eq!(contains(&missing), Err(io::ErrorKind::NotFound));

        #[cfg(unix)]
        {
            let link = identity.join("linked");
            std::os::unix::fs::symlink(&elsewhere[0], &link)
                .assured("the fixture links to a file outside its mount");
            assert_eq!(contains(&link), Ok(false));
        }
    }

    /// A required key a client leaves out names the client's connector by the kind's display, the
    /// one spelling every diagnostic uses, whichever connector reads it.
    #[test]
    fn a_missing_required_key_names_its_connector_by_the_kinds_display() {
        use nervix_connector_declarations::{ClientConfigSchema, ClientConfigValue};
        use strum::IntoEnumIterator as _;

        const ADDR: ClientConfigKey = ClientConfigKey::required("addr", ClientConfigValue::String);
        const SCHEMA: ClientConfigSchema = ClientConfigSchema::new(&[ADDR], &[], &[]);

        let present = [nervix_models::ClientConfigEntry {
            key: "ADDR".to_string(),
            value: "broker:9092".to_string(),
        }];
        for connector in nervix_models::ConnectorKind::iter() {
            let reader = ClientConfigReader::new(connector, SCHEMA, &present);
            let found = reader
                .required(&ADDR)
                .assured("a key is found whatever its letter case");
            assert_eq!(found, "broker:9092");
            let empty = ClientConfigReader::new(connector, SCHEMA, &[]);
            let Err(missing) = empty.required(&ADDR) else {
                panic!("a client without the key cannot supply it");
            };
            let converted: Report<ClientConfigError> =
                Report::new(ClientConfigError::from(missing.current_context().clone()));
            assert!(matches!(
                converted.current_context(),
                ClientConfigError::MissingRequired { connector: named, key }
                    if *named == connector && key == "addr"
            ));
            assert_eq!(
                format!("{converted:#}"),
                format!("missing {} client config key 'addr'", connector.keyword())
            );
        }
    }
}
