//! The identity of what one graph node is declared as.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** The fingerprint the registry computes over one graph node's declaration.
//! - **Depends on.** Serialization crates only.
//! - **Must not know.** How the registry encodes a declaration, or what a reader fences by its
//!   fingerprint.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::fmt;

use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

/// The digest the registry computes over what one graph node is declared as: its execution
/// configuration, its declared parametrization and the schemas its records are laid out by. Labels
/// are no part of it.
///
/// Fingerprints are compared only for equality, so two nodes that hold the same committed
/// declaration agree on it without exchanging the declaration.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Archive, RkyvSerialize, RkyvDeserialize)]
pub struct NodeDefinitionFingerprint([u8; 32]);

impl NodeDefinitionFingerprint {
    /// The fingerprint whose digest is `digest`.
    pub const fn from_digest(digest: [u8; 32]) -> Self {
        Self(digest)
    }

    /// The digest this fingerprint is, as another digest encodes it.
    pub const fn as_digest(&self) -> &[u8; 32] {
        &self.0
    }
}

/// A fingerprint reads as its hexadecimal digest, so a refusal in a diagnostic stays legible.
impl fmt::Debug for NodeDefinitionFingerprint {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("NodeDefinitionFingerprint(")?;
        for byte in self.0 {
            write!(formatter, "{byte:02x}")?;
        }
        formatter.write_str(")")
    }
}
