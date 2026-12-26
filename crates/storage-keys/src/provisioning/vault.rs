//! A HashiCorp Vault Transit key that wraps the metadata secret: Transit generates a fresh secret
//! with its `datakey/plaintext` operation, wraps an existing one with `encrypt` and opens a
//! wrapped one with `decrypt`, each under the named key of a Transit mount the operator
//! provisioned.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** A Vault provider's declaration (its trusted HTTPS address, optional namespace,
//!   Transit mount, token file and CA file), the Vault addresses and paths it accepts, and the
//!   Vault authority: its record and its wrapping, opening and generation through Transit.
//! - **Depends on.** The Transit client beside it, the outward network an operation shares, the
//!   crate's bounded file reads, the shared reader of PEM texts, rustls's root store and `url`.
//! - **Must not know.** Documents on disk, command lines, nodes or runtime policy.
//!
//! The authority keeps Transit's wrapped form, the whole opaque `vault:vN:…` text, as the wrapped
//! secret and never reads its version: Vault decrypts with the version the text names. A record
//! names the key by its provider, its name, its mount and its namespace, never by the server's
//! address, so a document opens through any address that serves the same key. The authority never
//! creates, rotates or configures a key or an engine: Vault refuses a key that does not exist, and
//! the token's policy decides what the authority may do.

use std::path::{Path, PathBuf};

use error_stack::{Report, Result};
use nervix_crypto::secret::SecretBytes;
use nervix_tls::{PemDamage, PemText};
use rustls::RootCertStore;
use thiserror::Error;
use url::Url;

use super::{
    Outward,
    authority::{AuthorityError, GeneratedSecret, WrappingAuthority},
    wrapped::{Association, AuthorityRecord, VaultAlgorithm, WrappedSecret},
};
use crate::{
    names::Name,
    provider::Unavailability,
    secrets::{DocumentRead, SECRET_LEN, read_document_file},
};

mod transit;

use transit::TransitClient;
pub use transit::TransitError;

/// The largest CA file read, in bytes.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the storage keys chapter bounds a Vault provider's CA file at 1 MiB, above the \
                  few hundred KiB of a host's whole trust store bundle"
    )
)]
pub const MAX_CA_FILE_BYTES: u64 = 1024 * 1024;

/// A Vault path as a Transit mount is written: segments joined by `/`, each non-empty and neither
/// `.` nor `..`, within a name's 1 to 255 bytes and without control characters.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct VaultPath(Name);

/// Why text is not a Vault path.
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum VaultPathError {
    #[error("is not 1 to 255 bytes without control characters")]
    Name,
    #[error("has an empty segment")]
    EmptySegment,
    #[error("has a `.` or `..` segment")]
    DotSegment,
}

impl VaultPath {
    pub fn new(text: &str) -> Result<Self, VaultPathError> {
        let name = Name::new(text).map_err(|report| report.change_context(VaultPathError::Name))?;
        for segment in text.split('/') {
            if segment.is_empty() {
                return Err(Report::new(VaultPathError::EmptySegment));
            }
            if segment == "." || segment == ".." {
                return Err(Report::new(VaultPathError::DotSegment));
            }
        }
        Ok(Self(name))
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        self.0.as_str()
    }

    /// The path as the name the derivation input carries.
    pub(crate) fn name(&self) -> &Name {
        &self.0
    }

    /// The path's segments, which a request's URL carries one by one.
    fn segments(&self) -> impl Iterator<Item = &str> {
        self.0.as_str().split('/')
    }
}

/// A Vault Enterprise namespace: a Vault path of visible ASCII characters, which every request
/// carries in its `X-Vault-Namespace` header.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct VaultNamespace(VaultPath);

/// Why text is not a Vault namespace.
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum VaultNamespaceError {
    #[error("is not a Vault path")]
    Path,
    #[error("holds a character other than visible ASCII, which a header cannot carry")]
    NotVisibleAscii,
}

impl VaultNamespace {
    pub fn new(text: &str) -> Result<Self, VaultNamespaceError> {
        let path = VaultPath::new(text)
            .map_err(|report| report.change_context(VaultNamespaceError::Path))?;
        if !text.bytes().all(|byte| byte.is_ascii_graphic()) {
            return Err(Report::new(VaultNamespaceError::NotVisibleAscii));
        }
        Ok(Self(path))
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        self.0.as_str()
    }

    /// The namespace as the name the derivation input carries.
    pub(crate) fn name(&self) -> &Name {
        self.0.name()
    }
}

/// The trusted HTTPS address of a Vault server, as a provider declares it: an `https` URL with a
/// host and an optional port, and no user information, path, query or fragment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VaultAddress(Url);

/// Why text is not a Vault address.
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum VaultAddressError {
    #[error("is not a URL")]
    NotUrl,
    #[error("is not an https URL")]
    NotHttps,
    #[error("names no host")]
    NoHost,
    #[error("carries user information")]
    UserInformation,
    #[error("has a path")]
    Path,
    #[error("has a query")]
    Query,
    #[error("has a fragment")]
    Fragment,
}

impl VaultAddress {
    pub fn parse(text: &str) -> Result<Self, VaultAddressError> {
        let url = Url::parse(text)
            .map_err(|error| Report::new(error).change_context(VaultAddressError::NotUrl))?;
        if url.scheme() != "https" {
            return Err(Report::new(VaultAddressError::NotHttps));
        }
        if url.host().is_none() {
            return Err(Report::new(VaultAddressError::NoHost));
        }
        if !url.username().is_empty() || url.password().is_some() {
            return Err(Report::new(VaultAddressError::UserInformation));
        }
        if url.path() != "/" {
            return Err(Report::new(VaultAddressError::Path));
        }
        if url.query().is_some() {
            return Err(Report::new(VaultAddressError::Query));
        }
        if url.fragment().is_some() {
            return Err(Report::new(VaultAddressError::Fragment));
        }
        Ok(Self(url))
    }

    #[must_use]
    pub fn as_url(&self) -> &Url {
        &self.0
    }
}

/// A provider of kind `vault`: the Vault server its keys live in, the Transit mount and optional
/// namespace that hold them, the file Vault Agent keeps the token in, and the file of the
/// certificate authorities that may sign the server's certificate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VaultDeclaration {
    pub address: VaultAddress,
    pub namespace: Option<VaultNamespace>,
    pub mount: VaultPath,
    pub token_file: PathBuf,
    pub ca_file: PathBuf,
}

/// Why a Vault key could not be prepared for use.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum VaultSetupError {
    #[error("the CA file {} cannot be used: {class}", path.display())]
    Trust {
        path: PathBuf,
        class: Unavailability,
    },
    #[error("the network cannot be used: {class}")]
    Network { class: Unavailability },
    #[error("the HTTPS client for the Vault server could not be built")]
    Client,
}

/// One Transit key of a Vault provider, by the provider that declares it and the key's name.
pub struct VaultAuthority {
    provider: Name,
    key: Name,
    namespace: Option<VaultNamespace>,
    mount: VaultPath,
    transit: TransitClient,
}

impl VaultAuthority {
    /// Key `key` of the Vault provider `provider` declares as `declaration`, which reaches its
    /// server through `outward`. The CA file is read now; nothing is sent until the authority
    /// wraps, opens or generates.
    pub async fn prepare(
        provider: Name,
        key: Name,
        declaration: &VaultDeclaration,
        outward: &Outward,
    ) -> Result<Self, VaultSetupError> {
        let roots = trust(&declaration.ca_file).await?;
        let network = match outward.network().await {
            Ok(network) => network,
            Err(report) => {
                let class = *report.current_context();
                return Err(report.change_context(VaultSetupError::Network { class }));
            }
        };
        let transit = TransitClient::new(
            &declaration.address,
            declaration.namespace.as_ref(),
            declaration.token_file.clone(),
            roots,
            network,
        )
        .map_err(|report| report.change_context(VaultSetupError::Client))?;
        Ok(Self {
            provider,
            key,
            namespace: declaration.namespace.clone(),
            mount: declaration.mount.clone(),
            transit,
        })
    }
}

/// How the text of a CA file is damaged, or that it holds no certificate. It says nothing the file
/// holds, which is a private key when an operator names the wrong file.
#[derive(Debug, Error)]
#[error("the file {0}")]
struct DamagedCaFile(PemDamage);

/// The certificate authorities the CA file holds, every one of them PEM.
async fn trust(path: &Path) -> Result<RootCertStore, VaultSetupError> {
    let refused = |class| VaultSetupError::Trust {
        path: path.to_path_buf(),
        class,
    };
    let read = match read_document_file(path, MAX_CA_FILE_BYTES).await {
        Ok(read) => read,
        Err(report) => {
            let class = *report.current_context();
            return Err(report.change_context(refused(class)));
        }
    };
    let bytes = match read {
        DocumentRead::Read(bytes) => bytes,
        DocumentRead::TooLarge { length, limit } => {
            return Err(Report::new(refused(Unavailability::InvalidMaterial))
                .attach_printable(format!("the file holds {length} bytes, more than {limit}")));
        }
    };
    let certificates = match PemText::new(&bytes).required_certificates() {
        Ok(certificates) => certificates,
        Err(damage) => {
            return Err(Report::new(DamagedCaFile(damage))
                .change_context(refused(Unavailability::InvalidMaterial)));
        }
    };
    let mut roots = RootCertStore::empty();
    for certificate in certificates {
        if let Err(error) = roots.add(certificate) {
            return Err(Report::new(error).change_context(refused(Unavailability::InvalidMaterial)));
        }
    }
    Ok(roots)
}

/// The class of a refusal that keeps a key from wrapping or generating.
fn class(error: TransitError) -> Unavailability {
    match error {
        TransitError::Token { class } => class,
        TransitError::Unreachable
        | TransitError::Unavailable { .. }
        | TransitError::Unexpected { .. } => Unavailability::SourceUnreachable,
        TransitError::Denied => Unavailability::AccessDenied,
        TransitError::NotFound | TransitError::Refused { .. } => Unavailability::NotConfigured,
        TransitError::Malformed | TransitError::TooLarge | TransitError::Plaintext => {
            Unavailability::InvalidMaterial
        }
    }
}

/// A refusal of wrapping or generating, as the authority contract classifies it.
fn writing(report: Report<TransitError>) -> Report<AuthorityError> {
    let class = class(*report.current_context());
    report.change_context(AuthorityError::Unavailable { class })
}

/// A refusal of opening. Vault answers `400 Bad Request` for every wrapped secret it cannot open
/// under the key, whatever its reason: another key wrapped it, it was altered, its version is
/// below the key's minimum, or the key no longer exists. Vault's own words stay attached.
fn opening(report: Report<TransitError>) -> Report<AuthorityError> {
    match report.current_context() {
        TransitError::Refused { .. } | TransitError::Plaintext => {
            report.change_context(AuthorityError::DidNotOpen)
        }
        _ => writing(report),
    }
}

impl WrappingAuthority for VaultAuthority {
    fn record(&self) -> AuthorityRecord {
        AuthorityRecord::Vault {
            provider: self.provider.clone(),
            key: self.key.clone(),
            namespace: self.namespace.clone(),
            mount: self.mount.clone(),
            algorithm: VaultAlgorithm::Aes256Gcm96,
        }
    }

    async fn wrap(
        &self,
        secret: &SecretBytes<SECRET_LEN>,
        _association: &Association,
    ) -> Result<WrappedSecret, AuthorityError> {
        self.transit
            .encrypt(&self.mount, &self.key, secret)
            .await
            .map_err(writing)
    }

    async fn unwrap(
        &self,
        wrapped: &WrappedSecret,
        _association: &Association,
    ) -> Result<SecretBytes<SECRET_LEN>, AuthorityError> {
        let ciphertext = match std::str::from_utf8(wrapped.as_bytes()) {
            Ok(ciphertext) => ciphertext,
            Err(error) => {
                return Err(Report::new(error).change_context(
                    AuthorityError::MalformedWrappedSecret {
                        length: wrapped.as_bytes().len(),
                    },
                ));
            }
        };
        self.transit
            .decrypt(&self.mount, &self.key, ciphertext)
            .await
            .map_err(opening)
    }

    async fn generate(
        &self,
        _association: &Association,
    ) -> Result<GeneratedSecret, AuthorityError> {
        self.transit
            .data_key(&self.mount, &self.key)
            .await
            .map_err(writing)
    }
}

#[cfg(all(test, not(feature = "shuttle")))]
mod property_tests;

#[cfg(all(test, not(feature = "shuttle")))]
mod tests;
