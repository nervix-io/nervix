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

use std::{fmt, path::Path, str::FromStr as _};

use base64::Engine as _;
use error_stack::{Report, Result};
use meticulous::ResultExt as _;
use nervix_crypto::secret::SecretBytes;
use serde::{Deserialize, Serialize};
use thiserror::Error;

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

/// What the encoder writes beyond the names, the wrapped secret and the binding: member names,
/// punctuation, indentation, the authority's kind and its algorithm.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the encoder's fixed members, punctuation and indentation take under 200 bytes \
                  and each kind and algorithm name under 32"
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

/// The largest document the encoder writes: three names of which every byte may be escaped as two,
/// a key ARN, whose characters JSON writes as they are, the base64 of the longest wrapped secret and
/// of the binding, and the frame around them.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "JSON escapes a name's quote or backslash as two bytes, and a document holds \
                  three names"
    )
)]
const LARGEST_DOCUMENT_BYTES: usize = 3 * 2 * MAX_NAME_BYTES
    + MAX_KEY_ARN_BYTES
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
    /// A customer-managed symmetric AWS KMS key a provider of kind `aws_kms` declares.
    AwsKms,
}

impl AuthorityKind {
    /// The kind's tag in the canonical encoding, one per kind for every kind any build knows: 1
    /// local, 2 Vault, 3 AWS KMS, 4 Google Cloud KMS, 5 Azure Key Vault.
    fn tag(self) -> u8 {
        match self {
            Self::Local => 1,
            Self::AwsKms => 3,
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
    /// An AWS KMS key, by the provider that declares it, its name there and the ARN of the key it
    /// named when it wrapped: the key that alone opens what it wrapped, wherever the name or an
    /// alias points later.
    AwsKms {
        provider: Name,
        key: Name,
        key_arn: KeyArn,
        algorithm: AwsKmsAlgorithm,
    },
}

impl AuthorityRecord {
    #[must_use]
    pub fn kind(&self) -> AuthorityKind {
        match self {
            Self::Local { .. } => AuthorityKind::Local,
            Self::AwsKms { .. } => AuthorityKind::AwsKms,
        }
    }

    /// The provider that declares the authority.
    #[must_use]
    pub fn provider(&self) -> &Name {
        match self {
            Self::Local { provider, .. } | Self::AwsKms { provider, .. } => provider,
        }
    }

    /// The key's name within its provider.
    #[must_use]
    pub fn key(&self) -> &Name {
        match self {
            Self::Local { key, .. } | Self::AwsKms { key, .. } => key,
        }
    }

    /// The algorithm's name, as the document writes it.
    #[must_use]
    pub fn algorithm(&self) -> &'static str {
        match self {
            Self::Local { algorithm, .. } => <&'static str>::from(*algorithm),
            Self::AwsKms { algorithm, .. } => <&'static str>::from(*algorithm),
        }
    }

    /// The canonical encoding the binding derives from: the kind's tag, then every field, each
    /// with its length or of a fixed width, so equal records and only equal records share it.
    pub(crate) fn encoded(&self) -> Vec<u8> {
        let mut encoded = vec![self.kind().tag()];
        match self {
            Self::Local {
                provider,
                key,
                algorithm,
            } => {
                push_name(&mut encoded, provider);
                push_name(&mut encoded, key);
                encoded.push(algorithm.tag());
            }
            Self::AwsKms {
                provider,
                key,
                key_arn,
                algorithm,
            } => {
                push_name(&mut encoded, provider);
                push_name(&mut encoded, key);
                encoded.extend_from_slice(&key_arn.length_bytes());
                encoded.extend_from_slice(key_arn.as_str().as_bytes());
                encoded.push(algorithm.tag());
            }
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
        )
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

/// An authority's opaque wrapped form of one secret, 1 to [`MAX_WRAPPED_SECRET_BYTES`] bytes.
#[derive(Clone, PartialEq, Eq)]
pub struct WrappedSecret(Box<[u8]>);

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
    pub fn new(bytes: Vec<u8>) -> Result<Self, WrappedSecretError> {
        if bytes.is_empty() || bytes.len() > MAX_WRAPPED_SECRET_BYTES {
            return Err(Report::new(WrappedSecretError::Length {
                length: bytes.len(),
            }));
        }
        Ok(Self(bytes.into_boxed_slice()))
    }

    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

impl fmt::Debug for WrappedSecret {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "WrappedSecret({} bytes)", self.0.len())
    }
}

/// The binding of a wrapped metadata secret to its association, derived from the secret with its
/// own purpose: only a holder of the secret can produce it, and it reveals nothing of the secret.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Binding([u8; BINDING_LEN]);

impl Binding {
    /// The binding of `secret` to `association`.
    #[must_use]
    pub fn derive(secret: &SecretBytes<SECRET_LEN>, association: &Association) -> Self {
        let authority = association.authority.encoded();
        let derived = derive::<BINDING_LEN>(
            secret,
            &association.scope,
            &Context::MetadataBinding {
                authority: &authority,
            },
        );
        Self(*derived.expose())
    }

    /// Whether this binding ties `secret` to `association`, compared in constant time.
    #[must_use]
    pub fn binds(&self, secret: &SecretBytes<SECRET_LEN>, association: &Association) -> bool {
        nervix_crypto::digest::equal(&self.0, &Self::derive(secret, association).0)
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
    #[strum(serialize = "wrapped secret")]
    Wrapped,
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
    #[error("the wrapped metadata document's authority's key ARN is not a valid AWS KMS key ARN")]
    InvalidKeyArn,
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
    binding: String,
}

/// The authority's members, which its kind selects.
#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum RawAuthority {
    Local {
        provider: String,
        key: String,
        algorithm: String,
    },
    AwsKms {
        provider: String,
        key: String,
        key_arn: String,
        algorithm: String,
    },
}

/// The first reading: only the authority's kind, so a kind this build does not know is refused by
/// name whatever members it brings.
#[derive(Deserialize)]
struct RawKindOfDocument {
    authority: RawKindOfAuthority,
}

#[derive(Deserialize)]
struct RawKindOfAuthority {
    kind: String,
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
        let raw = RawDocument {
            scope: self.association.scope.as_str().to_owned(),
            authority: RawAuthority::of(&self.association.authority),
            wrapped: engine.encode(self.wrapped.as_bytes()),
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
        let kind = match serde_json::from_slice::<RawKindOfDocument>(bytes) {
            Ok(probe) => probe.authority.kind,
            Err(error) => return Err(document_syntax(&error)),
        };
        if let Err(error) = AuthorityKind::from_str(&kind) {
            return Err(
                Report::new(error).change_context(WrappedMetadataError::UnsupportedKind { kind })
            );
        }
        let raw = match serde_json::from_slice::<RawDocument>(bytes) {
            Ok(raw) => raw,
            Err(error) => return Err(document_syntax(&error)),
        };
        raw.validate()
    }
}

/// A document serde_json refused, described by its category and position alone.
fn document_syntax(error: &serde_json::Error) -> Report<WrappedMetadataError> {
    Report::new(WrappedMetadataError::Syntax {
        category: SyntaxCategory::of(error),
        line: error.line(),
        column: error.column(),
    })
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
        let wrapped = decode(&self.wrapped, Member::Wrapped)?;
        let length = wrapped.len();
        let wrapped = WrappedSecret::new(wrapped).map_err(|report| {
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

/// The algorithm `text` names for an authority of `kind`.
fn algorithm<A: std::str::FromStr<Err = strum::ParseError>>(
    kind: AuthorityKind,
    text: String,
) -> Result<A, WrappedMetadataError> {
    match A::from_str(&text) {
        Ok(algorithm) => Ok(algorithm),
        Err(error) => Err(Report::new(error).change_context(
            WrappedMetadataError::UnsupportedAlgorithm {
                kind,
                algorithm: text,
            },
        )),
    }
}

impl RawAuthority {
    fn of(record: &AuthorityRecord) -> Self {
        match record {
            AuthorityRecord::Local {
                provider,
                key,
                algorithm,
            } => Self::Local {
                provider: provider.as_str().to_owned(),
                key: key.as_str().to_owned(),
                algorithm: <&'static str>::from(*algorithm).to_owned(),
            },
            AuthorityRecord::AwsKms {
                provider,
                key,
                key_arn,
                algorithm,
            } => Self::AwsKms {
                provider: provider.as_str().to_owned(),
                key: key.as_str().to_owned(),
                key_arn: key_arn.as_str().to_owned(),
                algorithm: <&'static str>::from(*algorithm).to_owned(),
            },
        }
    }

    fn validate(self) -> Result<AuthorityRecord, WrappedMetadataError> {
        match self {
            Self::Local {
                provider,
                key,
                algorithm: text,
            } => Ok(AuthorityRecord::Local {
                provider: name(&provider, Member::Provider)?,
                key: name(&key, Member::Key)?,
                algorithm: algorithm(AuthorityKind::Local, text)?,
            }),
            Self::AwsKms {
                provider,
                key,
                key_arn,
                algorithm: text,
            } => {
                let provider = name(&provider, Member::Provider)?;
                let key = name(&key, Member::Key)?;
                let key_arn = KeyArn::new(&key_arn)
                    .map_err(|report| report.change_context(WrappedMetadataError::InvalidKeyArn))?;
                Ok(AuthorityRecord::AwsKms {
                    provider,
                    key,
                    key_arn,
                    algorithm: algorithm(AuthorityKind::AwsKms, text)?,
                })
            }
        }
    }
}
