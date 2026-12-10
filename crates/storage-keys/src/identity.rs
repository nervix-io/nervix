//! Opaque, stable identities of configured generations.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The 32-byte identity a stored header records for the generation that wrapped its
//!   data key, and its rendering.
//! - **Depends on.** The metadata authority's derivation.
//! - **Must not know.** Key names in stored data, documents or runtime policy.
//!
//! An identity is derived from the metadata secret, the scope, the key's kind and name and the
//! generation's name, so every node with the same document computes it, after any restart, and it
//! reveals none of those names to a reader without the metadata secret.

use std::fmt;

/// One generation's opaque identity.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ConfigurationIdentity([u8; 32]);

impl ConfigurationIdentity {
    #[must_use]
    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    #[must_use]
    pub fn to_bytes(self) -> [u8; 32] {
        self.0
    }
}

impl fmt::Display for ConfigurationIdentity {
    /// The first eight bytes in hex: enough to tell generations apart in a log.
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        for byte in &self.0[..8] {
            write!(formatter, "{byte:02x}")?;
        }
        Ok(())
    }
}

impl fmt::Debug for ConfigurationIdentity {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "ConfigurationIdentity({self})")
    }
}
