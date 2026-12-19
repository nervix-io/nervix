//! The wrapped metadata document: one JSON object naming the deployment's scope, the authority
//! that wrapped the metadata secret and its algorithm, the wrapped secret, and the binding that
//! ties the secret to all of them.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The document's shape, bounds, encoding and decoding, the authority record and its
//!   canonical encoding, the association a secret is wrapped for, and deriving and checking the
//!   binding.
//! - **Depends on.** serde_json, the maintained base64 implementation, validated names, the
//!   derivation input and the crypto boundary's constant-time comparison.
//! - **Must not know.** How an authority wraps, where a document is written or runtime policy.
//!
//! A document holds nothing secret: the wrapped secret opens only through its authority, and the
//! binding is a derivation of the secret with a purpose of its own, as a generation's identity is.
//! A refusal quotes no text of the document beyond the kind or algorithm it does not support.
//!
//! A key service that names the key version it used only in its answer, as Cloud KMS does, reports
//! that version with the wrapped secret. The document keeps it, and the binding covers it, so the
//! version a document names is the one its authority reported.

use std::{fmt, path::Path, str::FromStr as _};

use base64::Engine as _;
use error_stack::{Report, Result};
use meticulous::ResultExt as _;
use nervix_crypto::secret::SecretBytes;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use uuid::Uuid;

use super::{
    azure::{AzureAlgorithm, AzureKeyId, MAX_KEY_ID_BYTES},
    google_cloud_kms::{CryptoKeyName, MAX_VERSION_NAME_BYTES},
    vault::{VaultNamespace, VaultPath},
};
use crate::{
    derivation::{Context, derive},
    document::SyntaxCategory,
    names::{MAX_NAME_BYTES, Name},
    provider::Unavailability,
    secrets::{DocumentRead, SECRET_LEN, read_document_file},
};

/// The longest wrapped secret a document holds, in bytes.
///
/// An authority's wrapped form of 32 bytes is its own: 40 bytes for a local key, a few hundred for
/// a key service. The bound sits above the longest ciphertext any planned authority documents.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the storage keys chapter bounds a wrapped secret at 8 KiB, above the 6144-byte \
                  ciphertext AWS KMS documents as its longest, the largest of the planned \
                  authorities"
    )
)]
pub const MAX_WRAPPED_SECRET_BYTES: usize = 8 * 1024;

/// Width of a document's binding.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the binding is one 256-bit SP 800-108 HMAC-SHA-256 derivation"
    )
)]
pub const BINDING_LEN: usize = 32;

/// The largest document read before it is parsed, in bytes.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the storage keys chapter bounds a wrapped metadata document at 16 KiB, above \
                  the largest document its member bounds allow"
    )
)]
pub const MAX_DOCUMENT_BYTES: usize = 16 * 1024;

/// What the encoder writes beyond the names, the key version, the wrapped secret and the binding:
/// member names, punctuation, indentation, the authority's kind and its algorithm.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the encoder's fixed members, the version member included, punctuation and \
                  indentation take under 220 bytes and each kind and algorithm name under 32"
    )
)]
const DOCUMENT_FRAME_BYTES: usize = 512;

/// The padded base64 text of `bytes` bytes, as the maintained implementation measures it.
const fn base64_len(bytes: usize) -> usize {
    match base64::encoded_len(bytes, true) {
        Some(length) => length,
        None => panic!("a bound of a few KiB has a base64 length"),
    }
}

/// The longest AWS KMS key ARN a document records, in bytes.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "an AWS KMS key ARN is arn:<partition>:kms:<region>:<12-digit \
                  account>:key/<36-character key ID>, under 128 bytes in every partition and \
                  region AWS names"
    )
)]
pub const MAX_KEY_ARN_BYTES: usize = 256;

/// The most bytes one kind's own members add to a document: Azure Key Vault's key identifier and
/// tenant or AWS KMS's key ARN, none of whose characters JSON escapes, a Vault key's mount and
/// namespace, two names of which every byte may be escaped as two, or a Cloud KMS key version,
/// every byte of which may be escaped as two.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "a document records the members of exactly one kind of authority, so the largest \
                  of the Azure Key Vault identifier with its tenant text, the AWS KMS key ARN, a \
                  Vault key's two escaped names and the escaped Cloud KMS version bounds them"
    )
)]
const LONGEST_KIND_MEMBERS: usize = {
    let azure = MAX_KEY_ID_BYTES + 36; // The canonical tenant UUID text.
    let vault = 2 * 2 * MAX_NAME_BYTES; // A mount and a namespace, every byte escaped as two.
    let google = 2 * MAX_VERSION_NAME_BYTES;
    let largest = if azure > MAX_KEY_ARN_BYTES {
        azure
    } else {
        MAX_KEY_ARN_BYTES
    };
    let largest = if vault > largest { vault } else { largest };
    if google > largest { google } else { largest }
};

/// The largest document the encoder writes: three names of which every byte may be escaped as two,
/// the longest members of one kind, the base64 of the longest wrapped secret and of the binding,
/// and the frame around them.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "JSON escapes a name's quote or backslash as two bytes, and a document holds \
                  three names and the members of one kind"
    )
)]
const LARGEST_DOCUMENT_BYTES: usize = 3 * 2 * MAX_NAME_BYTES
    + LONGEST_KIND_MEMBERS
    + base64_len(MAX_WRAPPED_SECRET_BYTES)
    + base64_len(BINDING_LEN)
    + DOCUMENT_FRAME_BYTES;
const _: () = assert!(LARGEST_DOCUMENT_BYTES <= MAX_DOCUMENT_BYTES);

/// Which kind of authority wrapped a metadata secret, and which kinds a providers configuration
/// may declare.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    strum::AsRefStr,
    strum::EnumString,
    strum::Display,
    strum::VariantNames,
)]
#[strum(serialize_all = "snake_case")]
pub enum AuthorityKind {
    /// A local key-encryption key a provider of kind `local` declares.
    Local,
    /// A HashiCorp Vault Transit key of a provider of kind `vault`.
    Vault,
    /// A customer-managed symmetric AWS KMS key a provider of kind `aws_kms` declares.
    AwsKms,
    /// A Cloud KMS CryptoKey, reached through a provider of kind `google_cloud_kms`.
    GoogleCloudKms,
    /// A versioned RSA key in Azure Key Vault.
    AzureKeyVault,
}

impl AuthorityKind {
    /// The kind's tag in the canonical encoding, one per kind for every kind any build knows: 1
    /// local, 2 Vault, 3 AWS KMS, 4 Google Cloud KMS, 5 Azure Key Vault.
    fn tag(self) -> u8 {
        match self {
            Self::Local => 1,
            Self::Vault => 2,
            Self::AwsKms => 3,
            Self::GoogleCloudKms => 4,
            Self::AzureKeyVault => 5,
        }
    }

    /// Whether an authority of this kind reports the key version it wrapped under, which its
    /// documents then name. An Azure Key Vault authority names its version in its record instead,
    /// because it chooses the version before it wraps and needs it to unwrap.
    #[must_use]
    pub fn reports_version(self) -> bool {
        match self {
            Self::Local | Self::Vault | Self::AwsKms | Self::AzureKeyVault => false,
            Self::GoogleCloudKms => true,
        }
    }
}

/// The algorithm a local key wraps with.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, strum::IntoStaticStr, strum::EnumString, strum::Display,
)]
pub enum LocalAlgorithm {
    /// AES-256 key wrapping, NIST SP 800-38F KW (RFC 3394).
    #[strum(serialize = "aes-256-kw")]
    Aes256Kw,
}

impl LocalAlgorithm {
    fn tag(self) -> u8 {
        match self {
            Self::Aes256Kw => 1,
        }
    }
}

/// The type of the Transit key a Vault authority wraps with, as Vault names it.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, strum::IntoStaticStr, strum::EnumString, strum::Display,
)]
pub enum VaultAlgorithm {
    /// AES-256 in GCM with a 96-bit nonce, Transit's `aes256-gcm96` key type.
    #[strum(serialize = "aes256-gcm96")]
    Aes256Gcm96,
}

impl VaultAlgorithm {
    fn tag(self) -> u8 {
        match self {
            Self::Aes256Gcm96 => 1,
        }
    }
}

/// The algorithm of a Cloud KMS CryptoKey that wraps with Encrypt and opens with Decrypt.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, strum::IntoStaticStr, strum::EnumString, strum::Display,
)]
pub enum GoogleAlgorithm {
    /// Cloud KMS's symmetric `GOOGLE_SYMMETRIC_ENCRYPTION`, AES-256-GCM under a key version Cloud
    /// KMS holds in software or in its HSMs.
    #[strum(serialize = "google-symmetric-encryption")]
    GoogleSymmetricEncryption,
}

impl GoogleAlgorithm {
    fn tag(self) -> u8 {
        match self {
            Self::GoogleSymmetricEncryption => 1,
        }
    }
}

/// The algorithm an AWS KMS key wraps with.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, strum::IntoStaticStr, strum::EnumString, strum::Display,
)]
pub enum AwsKmsAlgorithm {
    /// AWS KMS's symmetric encryption, `SYMMETRIC_DEFAULT`: AES-256-GCM inside the service, with
    /// the encryption context as additional authenticated data.
    #[strum(serialize = "symmetric-default")]
    SymmetricDefault,
}

impl AwsKmsAlgorithm {
    fn tag(self) -> u8 {
        match self {
            Self::SymmetricDefault => 1,
        }
    }
}

/// The ARN of one AWS KMS key, as AWS KMS names it: the immutable identity a document records, which
/// stays the same through the key's automatic rotation and which no alias can move. 1 to
/// [`MAX_KEY_ARN_BYTES`] bytes of ASCII letters, digits and `:`, `/`, `-`, `_` and `.`, the
/// characters of every key ARN AWS writes.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct KeyArn(String);

/// Why text is not a key ARN a document can record.
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum KeyArnError {
    #[error("a key ARN of {length} bytes is outside the 1 to {MAX_KEY_ARN_BYTES}-byte bound")]
    Length { length: usize },
    #[error(
        "a key ARN holds a character outside ASCII letters, digits, ':', '/', '-', '_' and '.'"
    )]
    Character,
}

impl KeyArn {
    pub fn new(text: &str) -> Result<Self, KeyArnError> {
        if text.is_empty() || text.len() > MAX_KEY_ARN_BYTES {
            return Err(Report::new(KeyArnError::Length { length: text.len() }));
        }
        let allowed = |byte: &u8| byte.is_ascii_alphanumeric() || b":/-_.".contains(byte);
        if !text.as_bytes().iter().all(allowed) {
            return Err(Report::new(KeyArnError::Character));
        }
        Ok(Self(text.to_owned()))
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// The ARN's length, which [`MAX_KEY_ARN_BYTES`] bounds to two bytes.
    fn length_bytes(&self) -> [u8; 2] {
        u16::try_from(self.0.len())
            .assured("KeyArn::new refuses an ARN longer than MAX_KEY_ARN_BYTES, two bytes' range")
            .to_be_bytes()
    }
}

impl fmt::Display for KeyArn {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// The authority that wrapped a metadata secret, as its document names it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum AuthorityRecord {
    /// A local key-encryption key, by the provider that declares it and its name there.
    Local {
        provider: Name,
        key: Name,
        algorithm: LocalAlgorithm,
    },
    /// A Vault Transit key, by the provider that declares it and its name, and the key's identity
    /// inside Vault: the mount that holds it and the namespace of that mount, when there is one.
    /// The server's address is not part of it: whichever address serves the key opens what it
    /// wrapped.
    Vault {
        provider: Name,
        key: Name,
        namespace: Option<VaultNamespace>,
        mount: VaultPath,
        algorithm: VaultAlgorithm,
    },
    /// An AWS KMS key, by the provider that declares it, its name there and the ARN of the key that
    /// wrapped the secret, which every opening names.
    AwsKms {
        provider: Name,
        key: Name,
        key_arn: KeyArn,
        algorithm: AwsKmsAlgorithm,
    },
    /// A Cloud KMS CryptoKey, by the provider that reaches it and its full resource name.
    GoogleCloudKms {
        provider: Name,
        key: CryptoKeyName,
        algorithm: GoogleAlgorithm,
    },
    AzureKeyVault {
        provider: Name,
        key: Name,
        tenant: Uuid,
        kid: AzureKeyId,
        algorithm: AzureAlgorithm,
    },
}

impl AuthorityRecord {
    #[must_use]
    pub fn kind(&self) -> AuthorityKind {
        match self {
            Self::Local { .. } => AuthorityKind::Local,
            Self::Vault { .. } => AuthorityKind::Vault,
            Self::AwsKms { .. } => AuthorityKind::AwsKms,
            Self::GoogleCloudKms { .. } => AuthorityKind::GoogleCloudKms,
            Self::AzureKeyVault { .. } => AuthorityKind::AzureKeyVault,
        }
    }

    /// The provider that declares the authority.
    #[must_use]
    pub fn provider(&self) -> &Name {
        match self {
            Self::Local { provider, .. }
            | Self::Vault { provider, .. }
            | Self::AwsKms { provider, .. }
            | Self::GoogleCloudKms { provider, .. }
            | Self::AzureKeyVault { provider, .. } => provider,
        }
    }

    /// The key as its provider names it: its name in a local, AWS KMS or Azure Key Vault provider,
    /// a Transit key's name in Vault, or a CryptoKey's full resource name.
    #[must_use]
    pub fn key(&self) -> &Name {
        match self {
            Self::Local { key, .. }
            | Self::Vault { key, .. }
            | Self::AwsKms { key, .. }
            | Self::AzureKeyVault { key, .. } => key,
            Self::GoogleCloudKms { key, .. } => key.as_name(),
        }
    }

    /// The algorithm's name, as the document writes it.
    #[must_use]
    pub fn algorithm(&self) -> &'static str {
        match self {
            Self::Local { algorithm, .. } => <&'static str>::from(*algorithm),
            Self::Vault { algorithm, .. } => <&'static str>::from(*algorithm),
            Self::AwsKms { algorithm, .. } => <&'static str>::from(*algorithm),
            Self::GoogleCloudKms { algorithm, .. } => <&'static str>::from(*algorithm),
            Self::AzureKeyVault { algorithm, .. } => <&'static str>::from(*algorithm),
        }
    }

    /// The canonical encoding the binding derives from: the kind's tag, then every field, each
    /// with its length or of a fixed width, so equal records and only equal records share it.
    pub(crate) fn encoded(&self) -> Vec<u8> {
        let mut encoded = vec![self.kind().tag()];
        push_name(&mut encoded, self.provider());
        push_name(&mut encoded, self.key());
        match self {
            Self::Local { algorithm, .. } => encoded.push(algorithm.tag()),
            Self::Vault {
                namespace,
                mount,
                algorithm,
                ..
            } => {
                encoded.push(algorithm.tag());
                match namespace {
                    None => encoded.push(0),
                    Some(namespace) => {
                        encoded.push(1);
                        push_name(&mut encoded, namespace.name());
                    }
                }
                push_name(&mut encoded, mount.name());
            }
            Self::AwsKms {
                key_arn, algorithm, ..
            } => {
                encoded.push(algorithm.tag());
                encoded.extend_from_slice(&key_arn.length_bytes());
                encoded.extend_from_slice(key_arn.as_str().as_bytes());
            }
            Self::AzureKeyVault {
                tenant,
                kid,
                algorithm,
                ..
            } => {
                let algorithm_tag = match algorithm {
                    AzureAlgorithm::RsaOaep256 => 1,
                };
                encoded.push(algorithm_tag);
                encoded.extend_from_slice(tenant.as_bytes());
                // The identifier is the last member and occupies the remaining bytes.
                encoded.extend_from_slice(kid.as_str().as_bytes());
            }
            Self::GoogleCloudKms { algorithm, .. } => encoded.push(algorithm.tag()),
        }
        encoded
    }
}

impl fmt::Display for AuthorityRecord {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "key {:?} of {} provider {:?}",
            self.key().as_str(),
            self.kind(),
            self.provider().as_str()
        )?;
        match self {
            Self::Local { .. }
            | Self::AwsKms { .. }
            | Self::GoogleCloudKms { .. }
            | Self::AzureKeyVault { .. } => Ok(()),
            Self::Vault {
                namespace, mount, ..
            } => {
                write!(formatter, " at mount {:?}", mount.as_str())?;
                match namespace {
                    None => Ok(()),
                    Some(namespace) => write!(formatter, " in namespace {:?}", namespace.as_str()),
                }
            }
        }
    }
}

fn push_name(encoded: &mut Vec<u8>, name: &Name) {
    encoded.push(name.length_byte());
    encoded.extend_from_slice(name.as_str().as_bytes());
}

/// What one wrapped metadata secret is bound to: its deployment's scope and the authority that
/// wraps it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Association {
    scope: Name,
    authority: AuthorityRecord,
}

impl Association {
    #[must_use]
    pub fn new(scope: Name, authority: AuthorityRecord) -> Self {
        Self { scope, authority }
    }

    #[must_use]
    pub fn scope(&self) -> &Name {
        &self.scope
    }

    #[must_use]
    pub fn authority(&self) -> &AuthorityRecord {
        &self.authority
    }

    /// The canonical encoding of the scope and the authority record, which equal associations and
    /// only equal ones share. It holds nothing secret, so an authority whose service binds
    /// associated data to what it wraps may pass it there.
    #[must_use]
    pub fn encoded(&self) -> Vec<u8> {
        let mut encoded = Vec::new();
        push_name(&mut encoded, &self.scope);
        encoded.extend_from_slice(&self.authority.encoded());
        encoded
    }
}

/// The key version an authority reports it wrapped under, such as the CryptoKeyVersion Cloud KMS
/// names in its answer: 1 to [`MAX_VERSION_NAME_BYTES`] bytes of text with no control characters.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct KeyVersion(Box<str>);

/// Why text is not a key version a document can hold.
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum KeyVersionError {
    #[error(
        "a key version of {length} bytes is outside the 1 to {MAX_VERSION_NAME_BYTES}-byte bound"
    )]
    Length { length: usize },
    #[error("a key version must not contain control characters")]
    ControlCharacter,
}

impl KeyVersion {
    pub fn new(text: &str) -> Result<Self, KeyVersionError> {
        if text.is_empty() || text.len() > MAX_VERSION_NAME_BYTES {
            return Err(Report::new(KeyVersionError::Length { length: text.len() }));
        }
        if text.chars().any(char::is_control) {
            return Err(Report::new(KeyVersionError::ControlCharacter));
        }
        Ok(Self(Box::from(text)))
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// The version as the binding encodes it: its length in two big-endian bytes, then its text.
    fn push_encoded(&self, encoded: &mut Vec<u8>) {
        let length = u16::try_from(self.0.len()).assured(
            "KeyVersion::new refuses a version longer than MAX_VERSION_NAME_BYTES, within two \
             bytes' range",
        );
        encoded.extend_from_slice(&length.to_be_bytes());
        encoded.extend_from_slice(self.0.as_bytes());
    }
}

impl fmt::Debug for KeyVersion {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&*self.0, formatter)
    }
}

impl fmt::Display for KeyVersion {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// An authority's opaque wrapped form of one secret, 1 to [`MAX_WRAPPED_SECRET_BYTES`] bytes, with
/// the key version the authority reports it wrapped under when its kind reports one.
#[derive(Clone, PartialEq, Eq)]
pub struct WrappedSecret {
    bytes: Box<[u8]>,
    version: Option<KeyVersion>,
}

/// Why bytes are not a wrapped secret a document can hold.
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum WrappedSecretError {
    #[error(
        "a wrapped secret of {length} bytes is outside the 1 to {MAX_WRAPPED_SECRET_BYTES}-byte \
         bound"
    )]
    Length { length: usize },
}

impl WrappedSecret {
    /// A wrapped secret whose authority reports no key version.
    pub fn new(bytes: Vec<u8>) -> Result<Self, WrappedSecretError> {
        Self::bounded(bytes, None)
    }

    /// A wrapped secret and the key version its authority reports it wrapped under.
    pub fn with_version(bytes: Vec<u8>, version: KeyVersion) -> Result<Self, WrappedSecretError> {
        Self::bounded(bytes, Some(version))
    }

    fn bounded(bytes: Vec<u8>, version: Option<KeyVersion>) -> Result<Self, WrappedSecretError> {
        if bytes.is_empty() || bytes.len() > MAX_WRAPPED_SECRET_BYTES {
            return Err(Report::new(WrappedSecretError::Length {
                length: bytes.len(),
            }));
        }
        Ok(Self {
            bytes: bytes.into_boxed_slice(),
            version,
        })
    }

    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// The key version the authority reports it wrapped under, for a kind that reports one.
    #[must_use]
    pub fn version(&self) -> Option<&KeyVersion> {
        self.version.as_ref()
    }
}

impl fmt::Debug for WrappedSecret {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.version {
            Some(version) => write!(
                formatter,
                "WrappedSecret({} bytes under {version:?})",
                self.bytes.len()
            ),
            None => write!(formatter, "WrappedSecret({} bytes)", self.bytes.len()),
        }
    }
}

/// The binding of a wrapped metadata secret to its association, derived from the secret with its
/// own purpose: only a holder of the secret can produce it, and it reveals nothing of the secret.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Binding([u8; BINDING_LEN]);

impl Binding {
    /// The binding of `secret` to `association` and to the key version its authority reported, for
    /// a kind that reports one.
    #[must_use]
    pub fn derive(
        secret: &SecretBytes<SECRET_LEN>,
        association: &Association,
        version: Option<&KeyVersion>,
    ) -> Self {
        let mut authority = association.authority.encoded();
        if let Some(version) = version {
            version.push_encoded(&mut authority);
        }
        let derived = derive::<BINDING_LEN>(
            secret,
            &association.scope,
            &Context::MetadataBinding {
                authority: &authority,
            },
        );
        Self(*derived.expose())
    }

    /// Whether this binding ties `secret` to `association` and to `version`, compared in constant
    /// time.
    #[must_use]
    pub fn binds(
        &self,
        secret: &SecretBytes<SECRET_LEN>,
        association: &Association,
        version: Option<&KeyVersion>,
    ) -> bool {
        nervix_crypto::digest::equal(&self.0, &Self::derive(secret, association, version).0)
    }

    #[must_use]
    pub fn from_bytes(bytes: [u8; BINDING_LEN]) -> Self {
        Self(bytes)
    }

    #[must_use]
    pub fn to_bytes(self) -> [u8; BINDING_LEN] {
        self.0
    }
}

impl fmt::Debug for Binding {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("Binding(")?;
        for byte in &self.0[..8] {
            write!(formatter, "{byte:02x}")?;
        }
        formatter.write_str("…)")
    }
}

/// Which member of a document a refusal concerns.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display)]
pub enum Member {
    #[strum(serialize = "scope")]
    Scope,
    #[strum(serialize = "authority's provider")]
    Provider,
    #[strum(serialize = "authority's key")]
    Key,
    #[strum(serialize = "authority's namespace")]
    Namespace,
    #[strum(serialize = "authority's mount")]
    Mount,
    #[strum(serialize = "wrapped secret")]
    Wrapped,
    #[strum(serialize = "key version")]
    Version,
    #[strum(serialize = "binding")]
    Binding,
}

/// Why a wrapped metadata document was refused.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum WrappedMetadataError {
    #[error("the wrapped metadata document cannot be read: {class}")]
    Unreadable { class: Unavailability },
    #[error(
        "a wrapped metadata document of {length} bytes exceeds the {MAX_DOCUMENT_BYTES}-byte limit"
    )]
    TooLarge { length: u64 },
    #[error(
        "the wrapped metadata document is not valid JSON of its shape ({}) at line {line}, column \
         {column}",
        category.as_ref()
    )]
    Syntax {
        category: SyntaxCategory,
        line: usize,
        column: usize,
    },
    #[error("the wrapped metadata document's {member} is not a valid name")]
    InvalidName { member: Member },
    #[error("the wrapped metadata document's {member} is not a valid name for a {kind} authority")]
    InvalidResource { kind: AuthorityKind, member: Member },
    #[error("the wrapped metadata document's {kind} authority has no {member}")]
    MissingMember { kind: AuthorityKind, member: Member },
    #[error(
        "the wrapped metadata document names no key version, which a {kind} authority always \
         reports"
    )]
    MissingVersion { kind: AuthorityKind },
    #[error(
        "the wrapped metadata document names a key version, which a {kind} authority never reports"
    )]
    UnexpectedVersion { kind: AuthorityKind },
    #[error(
        "the wrapped metadata document names authority kind {kind:?}, which this build does not \
         support"
    )]
    UnsupportedKind { kind: String },
    #[error(
        "the wrapped metadata document names algorithm {algorithm:?}, which a {kind} authority \
         does not use"
    )]
    UnsupportedAlgorithm {
        kind: AuthorityKind,
        algorithm: String,
    },
    #[error("the wrapped metadata document has an invalid Azure Key Vault authority")]
    InvalidAzureAuthority,
    #[error("the wrapped metadata document has an invalid AWS KMS authority")]
    InvalidAwsKmsAuthority,
    #[error("the wrapped metadata document's {kind} authority has a member only another kind has")]
    ForeignMember { kind: AuthorityKind },
    #[error("the wrapped metadata document's {member} is not standard base64")]
    NotBase64 { member: Member },
    #[error(
        "the wrapped metadata document's wrapped secret of {length} bytes is outside the 1 to \
         {MAX_WRAPPED_SECRET_BYTES}-byte bound"
    )]
    WrappedSecretLength { length: usize },
    #[error("the wrapped metadata document's binding of {length} bytes is not {BINDING_LEN} bytes")]
    BindingLength { length: usize },
}

/// The document as it is written and read, before validation.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawDocument {
    scope: String,
    authority: RawAuthority,
    wrapped: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    version: Option<String>,
    binding: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawAuthority {
    kind: String,
    provider: String,
    key: String,
    algorithm: String,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    tenant: Option<Uuid>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    kid: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    key_arn: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    namespace: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    mount: Option<String>,
}

fn present<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> std::result::Result<Option<T>, D::Error> {
    T::deserialize(deserializer).map(Some)
}

/// A wrapped metadata secret with everything needed to open it and to check that it is the secret
/// its document says: the scope and authority it is bound to, the wrapped secret and the binding.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WrappedMetadata {
    association: Association,
    wrapped: WrappedSecret,
    binding: Binding,
}

impl WrappedMetadata {
    pub(crate) fn new(association: Association, wrapped: WrappedSecret, binding: Binding) -> Self {
        Self {
            association,
            wrapped,
            binding,
        }
    }

    #[must_use]
    pub fn association(&self) -> &Association {
        &self.association
    }

    #[must_use]
    pub fn wrapped(&self) -> &WrappedSecret {
        &self.wrapped
    }

    #[must_use]
    pub fn binding(&self) -> Binding {
        self.binding
    }

    /// The document as pretty JSON ending with one line ending.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let engine = base64::engine::general_purpose::STANDARD;
        let authority = &self.association.authority;
        let mut raw_authority = RawAuthority {
            kind: authority.kind().as_ref().to_owned(),
            provider: authority.provider().as_str().to_owned(),
            key: authority.key().as_str().to_owned(),
            algorithm: authority.algorithm().to_owned(),
            tenant: None,
            kid: None,
            key_arn: None,
            namespace: None,
            mount: None,
        };
        match authority {
            AuthorityRecord::Local { .. } | AuthorityRecord::GoogleCloudKms { .. } => {}
            AuthorityRecord::Vault {
                namespace, mount, ..
            } => {
                raw_authority.namespace = namespace
                    .as_ref()
                    .map(|namespace| namespace.as_str().to_owned());
                raw_authority.mount = Some(mount.as_str().to_owned());
            }
            AuthorityRecord::AwsKms { key_arn, .. } => {
                raw_authority.key_arn = Some(key_arn.as_str().to_owned());
            }
            AuthorityRecord::AzureKeyVault { tenant, kid, .. } => {
                raw_authority.tenant = Some(*tenant);
                raw_authority.kid = Some(kid.as_str().to_owned());
            }
        }
        let raw = RawDocument {
            scope: self.association.scope.as_str().to_owned(),
            authority: raw_authority,
            wrapped: engine.encode(self.wrapped.as_bytes()),
            version: self
                .wrapped
                .version()
                .map(|version| version.as_str().to_owned()),
            binding: engine.encode(self.binding.0),
        };
        let mut encoded =
            serde_json::to_vec_pretty(&raw).assured("a document of strings always encodes as JSON");
        encoded.push(b'\n');
        encoded
    }

    /// Read and validate the document file at `path`, reading at most one byte beyond its
    /// bound.
    pub async fn read(path: &Path) -> Result<Self, WrappedMetadataError> {
        let limit = u64::try_from(MAX_DOCUMENT_BYTES)
            .assured("the 16 KiB document bound fits every integer width");
        let read = match read_document_file(path, limit).await {
            Ok(read) => read,
            Err(report) => {
                let class = *report.current_context();
                return Err(report.change_context(WrappedMetadataError::Unreadable { class }));
            }
        };
        match read {
            DocumentRead::TooLarge { length, .. } => {
                Err(Report::new(WrappedMetadataError::TooLarge { length }))
            }
            DocumentRead::Read(bytes) => Self::parse(&bytes),
        }
    }

    /// Decode and validate one document's complete bytes.
    pub fn parse(bytes: &[u8]) -> Result<Self, WrappedMetadataError> {
        if bytes.len() > MAX_DOCUMENT_BYTES {
            return Err(Report::new(WrappedMetadataError::TooLarge {
                length: u64::try_from(bytes.len())
                    .assured("every supported target addresses memory with at most 64 bits"),
            }));
        }
        let raw = match serde_json::from_slice::<RawDocument>(bytes) {
            Ok(raw) => raw,
            Err(error) => {
                return Err(Report::new(WrappedMetadataError::Syntax {
                    category: SyntaxCategory::of(&error),
                    line: error.line(),
                    column: error.column(),
                }));
            }
        };
        raw.validate()
    }
}

fn name(text: &str, member: Member) -> Result<Name, WrappedMetadataError> {
    Name::new(text)
        .map_err(|report| report.change_context(WrappedMetadataError::InvalidName { member }))
}

fn decode(text: &str, member: Member) -> Result<Vec<u8>, WrappedMetadataError> {
    base64::engine::general_purpose::STANDARD
        .decode(text)
        .map_err(|error| {
            Report::new(error).change_context(WrappedMetadataError::NotBase64 { member })
        })
}

impl RawDocument {
    fn validate(self) -> Result<WrappedMetadata, WrappedMetadataError> {
        let scope = name(&self.scope, Member::Scope)?;
        let authority = self.authority.validate()?;
        let version = version(&authority, self.version)?;
        let wrapped = decode(&self.wrapped, Member::Wrapped)?;
        let length = wrapped.len();
        let wrapped = match version {
            Some(version) => WrappedSecret::with_version(wrapped, version),
            None => WrappedSecret::new(wrapped),
        };
        let wrapped = wrapped.map_err(|report| {
            report.change_context(WrappedMetadataError::WrappedSecretLength { length })
        })?;
        let binding = decode(&self.binding, Member::Binding)?;
        let binding = match <[u8; BINDING_LEN]>::try_from(binding.as_slice()) {
            Ok(binding) => binding,
            Err(error) => {
                return Err(Report::new(error).change_context(
                    WrappedMetadataError::BindingLength {
                        length: binding.len(),
                    },
                ));
            }
        };
        Ok(WrappedMetadata::new(
            Association::new(scope, authority),
            wrapped,
            Binding(binding),
        ))
    }
}

impl RawAuthority {
    fn validate(self) -> Result<AuthorityRecord, WrappedMetadataError> {
        let kind = match AuthorityKind::from_str(&self.kind) {
            Ok(kind) => kind,
            Err(error) => {
                return Err(Report::new(error)
                    .change_context(WrappedMetadataError::UnsupportedKind { kind: self.kind }));
            }
        };
        let provider = name(&self.provider, Member::Provider)?;
        let key = name(&self.key, Member::Key)?;
        let vault_members = self.namespace.is_some() || self.mount.is_some();
        let azure_members = self.tenant.is_some() || self.kid.is_some();
        let aws_members = self.key_arn.is_some();
        if (vault_members && kind != AuthorityKind::Vault)
            || (azure_members && kind != AuthorityKind::AzureKeyVault)
            || (aws_members && kind != AuthorityKind::AwsKms)
        {
            return Err(Report::new(WrappedMetadataError::ForeignMember { kind }));
        }
        match kind {
            AuthorityKind::Local => {
                let algorithm = match LocalAlgorithm::from_str(&self.algorithm) {
                    Ok(algorithm) => algorithm,
                    Err(error) => {
                        return Err(Report::new(error).change_context(
                            WrappedMetadataError::UnsupportedAlgorithm {
                                kind,
                                algorithm: self.algorithm,
                            },
                        ));
                    }
                };
                Ok(AuthorityRecord::Local {
                    provider,
                    key,
                    algorithm,
                })
            }
            AuthorityKind::Vault => self.vault(provider, key),
            AuthorityKind::AwsKms => {
                let algorithm = match AwsKmsAlgorithm::from_str(&self.algorithm) {
                    Ok(algorithm) => algorithm,
                    Err(error) => {
                        return Err(Report::new(error).change_context(
                            WrappedMetadataError::UnsupportedAlgorithm {
                                kind,
                                algorithm: self.algorithm,
                            },
                        ));
                    }
                };
                let Some(key_arn) = self.key_arn else {
                    return Err(Report::new(WrappedMetadataError::InvalidAwsKmsAuthority));
                };
                let key_arn = KeyArn::new(&key_arn).map_err(|report| {
                    report.change_context(WrappedMetadataError::InvalidAwsKmsAuthority)
                })?;
                Ok(AuthorityRecord::AwsKms {
                    provider,
                    key,
                    key_arn,
                    algorithm,
                })
            }
            AuthorityKind::GoogleCloudKms => {
                let algorithm = match GoogleAlgorithm::from_str(&self.algorithm) {
                    Ok(algorithm) => algorithm,
                    Err(error) => {
                        return Err(Report::new(error).change_context(
                            WrappedMetadataError::UnsupportedAlgorithm {
                                kind,
                                algorithm: self.algorithm,
                            },
                        ));
                    }
                };
                let key = CryptoKeyName::new(key).map_err(|report| {
                    report.change_context(WrappedMetadataError::InvalidResource {
                        kind,
                        member: Member::Key,
                    })
                })?;
                Ok(AuthorityRecord::GoogleCloudKms {
                    provider,
                    key,
                    algorithm,
                })
            }
            AuthorityKind::AzureKeyVault => {
                let algorithm = AzureAlgorithm::from_str(&self.algorithm).map_err(|_| {
                    Report::new(WrappedMetadataError::UnsupportedAlgorithm {
                        kind,
                        algorithm: self.algorithm,
                    })
                })?;
                let tenant = self.tenant.filter(|id| !id.is_nil());
                let kid = self.kid.as_deref().and_then(AzureKeyId::parse);
                let (Some(tenant), Some(kid)) = (tenant, kid) else {
                    return Err(Report::new(WrappedMetadataError::InvalidAzureAuthority));
                };
                Ok(AuthorityRecord::AzureKeyVault {
                    provider,
                    key,
                    tenant,
                    kid,
                    algorithm,
                })
            }
        }
    }

    /// The Vault authority this authority names: its namespace and mount are Vault paths.
    fn vault(self, provider: Name, key: Name) -> Result<AuthorityRecord, WrappedMetadataError> {
        let kind = AuthorityKind::Vault;
        let namespace = match &self.namespace {
            None => None,
            Some(text) => Some(VaultNamespace::new(text).map_err(|report| {
                report.change_context(WrappedMetadataError::InvalidResource {
                    kind,
                    member: Member::Namespace,
                })
            })?),
        };
        let Some(mount) = &self.mount else {
            return Err(Report::new(WrappedMetadataError::MissingMember {
                kind,
                member: Member::Mount,
            }));
        };
        let mount = VaultPath::new(mount).map_err(|report| {
            report.change_context(WrappedMetadataError::InvalidResource {
                kind,
                member: Member::Mount,
            })
        })?;
        let algorithm = match VaultAlgorithm::from_str(&self.algorithm) {
            Ok(algorithm) => algorithm,
            Err(error) => {
                return Err(Report::new(error).change_context(
                    WrappedMetadataError::UnsupportedAlgorithm {
                        kind,
                        algorithm: self.algorithm,
                    },
                ));
            }
        };
        Ok(AuthorityRecord::Vault {
            provider,
            key,
            namespace,
            mount,
            algorithm,
        })
    }
}

/// The key version a document names, which its authority's kind requires or refuses, and which
/// must be a version of the key the authority names.
fn version(
    authority: &AuthorityRecord,
    written: Option<String>,
) -> Result<Option<KeyVersion>, WrappedMetadataError> {
    let kind = authority.kind();
    let Some(written) = written else {
        if kind.reports_version() {
            return Err(Report::new(WrappedMetadataError::MissingVersion { kind }));
        }
        return Ok(None);
    };
    match authority {
        AuthorityRecord::Local { .. }
        | AuthorityRecord::Vault { .. }
        | AuthorityRecord::AwsKms { .. }
        | AuthorityRecord::AzureKeyVault { .. } => {
            Err(Report::new(WrappedMetadataError::UnexpectedVersion {
                kind,
            }))
        }
        AuthorityRecord::GoogleCloudKms { key, .. } => {
            let version = key.version(&written).map_err(|report| {
                report.change_context(WrappedMetadataError::InvalidResource {
                    kind,
                    member: Member::Version,
                })
            })?;
            Ok(Some(version))
        }
    }
}
