//! The key provider contract: generate a data key under a selected key's active generation and
//! unwrap a stored one under the historical generation it names, with typed failures that tell
//! an authoritative absence from an unreachable source, denied access and invalid material.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Key selections, opaque wrapped data keys, failure classes and the provider trait
//!   an external provider (generate, wrap and unwrap with historical opaque blobs) implements.
//! - **Depends on.** The crypto boundary's fixed-width secrets, names and selectors.
//! - **Must not know.** Stored layouts, headers, licensing, Models or runtime policy.

use std::{fmt, future::Future};

use error_stack::Result;
use nervix_crypto::secret::SecretBytes;
use thiserror::Error;

use crate::{
    derivation::{KeyKind, Selector},
    identity::ConfigurationIdentity,
    names::Name,
};

/// Why a key, a generation, the metadata authority or the whole source cannot be used.
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, strum::AsRefStr)]
#[strum(serialize_all = "snake_case")]
pub enum Unavailability {
    /// The node runs without any key source.
    #[error("no key source is configured")]
    NoKeySource,
    /// The adopted document authoritatively does not define it.
    #[error("not configured")]
    NotConfigured,
    /// Its source is missing or cannot be read.
    #[error("source unreachable")]
    SourceUnreachable,
    /// Reading its source was refused.
    #[error("access denied")]
    AccessDenied,
    /// Its source holds material that is not a valid secret.
    #[error("invalid material")]
    InvalidMaterial,
}

/// What a failure concerns, without any secret.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Subject {
    /// The key source as a whole.
    Source,
    /// The metadata authority.
    Metadata,
    /// A configured key, through its active or any generation.
    Key { kind: KeyKind, name: Name },
    /// One generation of a configured key.
    Generation {
        kind: KeyKind,
        name: Name,
        generation: Name,
    },
    /// A historical generation known only by its opaque identity.
    Identity(ConfigurationIdentity),
}

impl fmt::Display for Subject {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Source => formatter.write_str("the key source"),
            Self::Metadata => formatter.write_str("the metadata authority"),
            Self::Key { kind, name } => write!(formatter, "{} key {name:?}", kind.as_ref()),
            Self::Generation {
                kind,
                name,
                generation,
            } => write!(
                formatter,
                "{} key {name:?} generation {generation:?}",
                kind.as_ref()
            ),
            Self::Identity(identity) => write!(formatter, "generation {identity}"),
        }
    }
}

/// Why a provider operation failed.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum KeyError {
    #[error("{subject} is unavailable: {class}")]
    Unavailable {
        subject: Subject,
        class: Unavailability,
    },
    #[error("generation {identity} belongs to another key than the one selected")]
    IdentityMismatch { identity: ConfigurationIdentity },
    #[error("the wrapped data key failed its integrity check under {subject}")]
    UnwrapRefused { subject: Subject },
    #[error("a wrapped data key of {length} bytes is not the local provider's 40-byte form")]
    MalformedWrappedKey { length: usize },
}

impl KeyError {
    /// The failure class an owner decides on, where the failure is an unavailability.
    #[must_use]
    pub fn unavailability(&self) -> Option<Unavailability> {
        match self {
            Self::Unavailable { class, .. } => Some(*class),
            Self::IdentityMismatch { .. }
            | Self::UnwrapRefused { .. }
            | Self::MalformedWrappedKey { .. } => None,
        }
    }
}

/// How a protected object chooses its wrapping key.
#[derive(Debug, Clone, Copy)]
pub enum KeySelection<'selection> {
    /// One named wrapping-key identity.
    Single(&'selection Name),
    /// One existing dictionary entry, by logical name.
    Lookup(&'selection Name),
    /// A per-selector key derived from a root.
    Derived {
        root: &'selection Name,
        selector: &'selection Selector,
    },
}

impl KeySelection<'_> {
    #[must_use]
    pub fn kind(&self) -> KeyKind {
        match self {
            Self::Single(_) => KeyKind::Single,
            Self::Lookup(_) => KeyKind::Dictionary,
            Self::Derived { .. } => KeyKind::Root,
        }
    }

    #[must_use]
    pub fn name(&self) -> &Name {
        match self {
            Self::Single(name) | Self::Lookup(name) => name,
            Self::Derived { root, .. } => root,
        }
    }
}

/// A data key wrapped under one historical generation: the generation's opaque identity and the
/// provider's opaque blob, both safe to store beside the data.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WrappedDataKey {
    pub generation: ConfigurationIdentity,
    pub blob: Vec<u8>,
}

/// A fresh data key and its wrapped form.
#[derive(Debug)]
pub struct GeneratedDataKey {
    pub data_key: SecretBytes<32>,
    pub wrapped: WrappedDataKey,
}

/// A source of wrapping keys. The local provider answers without waiting; an external provider
/// (a Vault Transit or KMS key) answers asynchronously within its own declared deadline, and
/// keeps the historical opaque blobs it produced unwrappable while their generation exists.
pub trait KeyProvider: Send + Sync {
    /// Generate a data key under the selection's active generation.
    fn generate_data_key(
        &self,
        selection: KeySelection<'_>,
    ) -> impl Future<Output = Result<GeneratedDataKey, KeyError>> + Send;

    /// Unwrap a data key under the historical generation it names, within the selection.
    fn unwrap_data_key(
        &self,
        selection: KeySelection<'_>,
        wrapped: &WrappedDataKey,
    ) -> impl Future<Output = Result<SecretBytes<32>, KeyError>> + Send;
}
