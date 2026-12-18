//! The derivation input every node encodes identically: typed selectors, purposes and the fixed
//! input of NIST SP 800-108 counter-mode HMAC-SHA-256.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The storage keys chapter's derivation input: its label, purposes, typed selector
//!   encoding and bounds, and one encoder of every fixed input.
//! - **Depends on.** Validated names and the crypto boundary's derivation.
//! - **Must not know.** Branch keys, Models, documents, secret sources or runtime policy.
//!
//! The fixed input is `LABEL || 0x00 || purpose || scope || context || L`, where each name is
//! prefixed by its one-byte length, each selector value by its type and (for text and bytes) a
//! two-byte big-endian length, and `L` is the derived width in bits as four big-endian bytes.
//! Every part either has a fixed width or carries its length, and the purpose selects the
//! context's layout, so two different inputs never encode to the same bytes. The binding of a
//! wrapped metadata document takes as its context the canonical encoding of the authority record
//! that the provisioning module owns, which carries its kind and every field's length itself.

use error_stack::{Report, Result};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_crypto::{kdf, secret::SecretBytes};
use thiserror::Error;

use crate::names::Name;

/// The label of every storage key derivation.
#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "the storage keys chapter's derivation input label")
)]
const LABEL: &[u8] = b"nervix storage keys";

/// The longest encoded selector, in bytes.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the storage keys chapter bounds an encoded selector so every node accepts and \
                  refuses the same selectors"
    )
)]
pub const MAX_SELECTOR_BYTES: usize = 4096;

/// The most components one selector holds.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the storage keys chapter's selector encoding counts components in one byte"
    )
)]
pub const MAX_SELECTOR_COMPONENTS: usize = 255;

/// What a derived secret is for. Each purpose derives a key unrelated to every other purpose's.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, strum::AsRefStr)]
#[strum(serialize_all = "snake_case")]
pub enum Purpose {
    /// A key-encryption key derived from a root for one selector.
    WrappingKey,
    /// The metadata authority's key for full-width lookup tokens.
    LookupToken,
    /// The metadata authority's key for one object's authenticated private header.
    PrivateHeader,
    /// The key that names one generation by an opaque, stable identity.
    ConfigurationIdentity,
    /// The binding of a wrapped metadata document to its scope and the authority that wrapped it.
    MetadataBinding,
}

impl Purpose {
    fn tag(self) -> u8 {
        match self {
            Self::WrappingKey => 1,
            Self::LookupToken => 2,
            Self::PrivateHeader => 3,
            Self::ConfigurationIdentity => 4,
            Self::MetadataBinding => 5,
        }
    }
}

/// The kind of a configured key, which the configuration identity binds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, strum::AsRefStr)]
#[strum(serialize_all = "snake_case")]
pub enum KeyKind {
    /// One named wrapping-key identity.
    Single,
    /// One dictionary entry selected by its logical name.
    Dictionary,
    /// A root that derives a wrapping key per selector.
    Root,
}

impl KeyKind {
    fn tag(self) -> u8 {
        match self {
            Self::Single => 1,
            Self::Dictionary => 2,
            Self::Root => 3,
        }
    }
}

/// One typed value of a selector component.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum SelectorValue {
    Text(String),
    Bytes(Vec<u8>),
    Signed(i64),
    Unsigned(u64),
    Boolean(bool),
}

impl SelectorValue {
    fn tag(&self) -> u8 {
        match self {
            Self::Text(_) => 1,
            Self::Bytes(_) => 2,
            Self::Signed(_) => 3,
            Self::Unsigned(_) => 4,
            Self::Boolean(_) => 5,
        }
    }
}

/// One named, typed component of a selector.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SelectorComponent {
    pub field: Name,
    pub value: SelectorValue,
}

/// Why a selector was refused.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum SelectorError {
    #[error("a selector needs at least one component")]
    Empty,
    #[error(
        "a selector of {count} components exceeds the {MAX_SELECTOR_COMPONENTS}-component limit"
    )]
    TooManyComponents { count: usize },
    #[error("a selector value of {length} bytes exceeds the two-byte length of its encoding")]
    ValueTooLong { length: usize },
    #[error("an encoded selector of {length} bytes exceeds the {MAX_SELECTOR_BYTES}-byte limit")]
    TooLong { length: usize },
}

/// An ordered, typed selector with its one canonical encoding.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Selector {
    components: Vec<SelectorComponent>,
    encoded: Vec<u8>,
}

impl Selector {
    pub fn new(components: Vec<SelectorComponent>) -> Result<Self, SelectorError> {
        if components.is_empty() {
            return Err(Report::new(SelectorError::Empty));
        }
        let Ok(count) = u8::try_from(components.len()) else {
            return Err(Report::new(SelectorError::TooManyComponents {
                count: components.len(),
            }));
        };
        let mut encoded = vec![count];
        for component in &components {
            encoded.push(component.field.length_byte());
            encoded.extend_from_slice(component.field.as_str().as_bytes());
            encoded.push(component.value.tag());
            match &component.value {
                SelectorValue::Text(text) => push_sized(&mut encoded, text.as_bytes())?,
                SelectorValue::Bytes(bytes) => push_sized(&mut encoded, bytes)?,
                SelectorValue::Signed(value) => encoded.extend_from_slice(&value.to_be_bytes()),
                SelectorValue::Unsigned(value) => encoded.extend_from_slice(&value.to_be_bytes()),
                SelectorValue::Boolean(value) => encoded.push(u8::from(*value)),
            }
            if encoded.len() > MAX_SELECTOR_BYTES {
                return Err(Report::new(SelectorError::TooLong {
                    length: encoded.len(),
                }));
            }
        }
        Ok(Self {
            components,
            encoded,
        })
    }

    #[must_use]
    pub fn components(&self) -> &[SelectorComponent] {
        &self.components
    }

    /// The canonical encoding, which equal selectors and only equal selectors share.
    #[must_use]
    pub fn encoded(&self) -> &[u8] {
        &self.encoded
    }
}

fn push_sized(encoded: &mut Vec<u8>, value: &[u8]) -> Result<(), SelectorError> {
    let Ok(length) = u16::try_from(value.len()) else {
        return Err(Report::new(SelectorError::ValueTooLong {
            length: value.len(),
        }));
    };
    encoded.extend_from_slice(&length.to_be_bytes());
    encoded.extend_from_slice(value);
    Ok(())
}

/// The context of one fixed input, whose layout its purpose selects.
pub(crate) enum Context<'input> {
    WrappingKey {
        root: &'input Name,
        generation: &'input Name,
        selector: &'input Selector,
    },
    LookupToken,
    PrivateHeader {
        object: &'input [u8; 16],
    },
    ConfigurationIdentity {
        kind: KeyKind,
        name: &'input Name,
        generation: &'input Name,
    },
    /// The canonical encoding of the authority record a wrapped metadata document names.
    MetadataBinding {
        authority: &'input [u8],
    },
}

impl Context<'_> {
    fn purpose(&self) -> Purpose {
        match self {
            Self::WrappingKey { .. } => Purpose::WrappingKey,
            Self::LookupToken => Purpose::LookupToken,
            Self::PrivateHeader { .. } => Purpose::PrivateHeader,
            Self::ConfigurationIdentity { .. } => Purpose::ConfigurationIdentity,
            Self::MetadataBinding { .. } => Purpose::MetadataBinding,
        }
    }
}

fn push_name(encoded: &mut Vec<u8>, name: &Name) {
    encoded.push(name.length_byte());
    encoded.extend_from_slice(name.as_str().as_bytes());
}

/// The complete fixed input deriving `N` bytes for `context` within `scope`.
pub(crate) fn fixed_input<const N: usize>(scope: &Name, context: &Context<'_>) -> Vec<u8> {
    let mut encoded = LABEL.to_vec();
    encoded.push(0);
    encoded.push(context.purpose().tag());
    push_name(&mut encoded, scope);
    match context {
        Context::WrappingKey {
            root,
            generation,
            selector,
        } => {
            push_name(&mut encoded, root);
            push_name(&mut encoded, generation);
            encoded.extend_from_slice(selector.encoded());
        }
        Context::LookupToken => {}
        Context::PrivateHeader { object } => encoded.extend_from_slice(object.as_slice()),
        Context::ConfigurationIdentity {
            kind,
            name,
            generation,
        } => {
            encoded.push(kind.tag());
            push_name(&mut encoded, name);
            push_name(&mut encoded, generation);
        }
        Context::MetadataBinding { authority } => encoded.extend_from_slice(authority),
    }
    let bits = N
        .checked_mul(8)
        .assured("derived keys are const-width arrays of at most 32 bytes");
    let bits =
        u32::try_from(bits).assured("derived keys are const-width arrays of at most 32 bytes");
    encoded.extend_from_slice(&bits.to_be_bytes());
    encoded
}

/// Derive `N` bytes from one secret for `context` within `scope`.
pub(crate) fn derive<const N: usize>(
    secret: &SecretBytes<32>,
    scope: &Name,
    context: &Context<'_>,
) -> SecretBytes<N> {
    kdf::derive::<N>(secret.expose(), &fixed_input::<N>(scope, context))
        .assured("callers derive only 32-byte keys from 32-byte secrets, both nonempty")
}
