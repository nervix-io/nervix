//! AES-256-GCM authenticated encryption obtained from AWS-LC.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Sealing with nonces that never repeat under one key or that the module generates,
//!   opening, and the invocation and size limits of NIST SP 800-38D.
//! - **Depends on.** AWS-LC's AES-256-GCM and the boundary's fixed-width secrets.
//! - **Must not know.** Object identities, headers, stored layouts, key names or runtime policy.
//!
//! A [`Sealer`] owns one key and builds each 96-bit nonce deterministically from a 32-bit zero
//! field and a 64-bit invocation counter (SP 800-38D section 8.2.1), so no nonce repeats while
//! one sealer owns its key. A key is sealed by at most one sealer: a caller that seals under the
//! same secret on several nodes or after a restart derives a fresh key per object (for example
//! from a new object identity) instead of sharing one key's nonce space.
//!
//! A [`RandomNonceSealer`] owns one key too, but takes each 96-bit nonce from AWS-LC's internal IV
//! generation, the AES-GCM encryption its security policy approves outside TLS, and returns the
//! nonce to keep beside the sealed value. It counts its invocations against the 2^32 that SP
//! 800-38D section 8.3 allows random nonces under one key, so a caller that seals more derives a
//! key of its own for the rest. A [`Key`] opens what either sealer sealed.

use aws_lc_rs::aead::{
    AES_256_GCM, Aad, LessSafeKey, Nonce as AwsNonce, RandomizedNonceKey, UnboundKey,
};
use error_stack::{Report, Result};
use meticulous::{OptionExt as _, ResultExt as _};
use thiserror::Error;

use crate::secret::SecretBytes;

/// Width of an AES-256-GCM key in bytes.
#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "AES-256 keys are 256 bits (FIPS 197)")
)]
pub const KEY_LEN: usize = 32;

/// Width of the nonce in bytes.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "SP 800-38D section 8.2.1 deterministic IVs are 96 bits"
    )
)]
pub const NONCE_LEN: usize = 12;

/// Width of the authentication tag in bytes.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the full 128-bit GCM tag, the longest SP 800-38D permits"
    )
)]
pub const TAG_LEN: usize = 16;

/// The most invocations one key seals before its sealer refuses.
///
/// SP 800-38D section 8.3 bounds the invocations of one key at 2^32 for any IV construction
/// other than the deterministic one; this boundary applies the same bound to its deterministic
/// counter as well, so a key never approaches the limit of either construction.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "SP 800-38D section 8.3 bounds one key at 2^32 invocations"
    )
)]
pub const MAX_INVOCATIONS: u64 = 1 << 32;

/// The longest plaintext one invocation seals, in bytes.
///
/// SP 800-38D section 5.2.1.1 bounds a plaintext at 2^39 - 256 bits.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "SP 800-38D section 5.2.1.1 bounds a plaintext at 2^39 - 256 bits"
    )
)]
pub const MAX_PLAINTEXT_LEN: u64 = (1 << 36) - 32;

/// Why sealing or opening failed.
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum AeadError {
    #[error("the key has sealed its {MAX_INVOCATIONS} invocations")]
    InvocationLimitReached,
    #[error("a plaintext of {length} bytes exceeds the {MAX_PLAINTEXT_LEN}-byte limit")]
    PlaintextTooLong { length: u64 },
    #[error("a sealed value of {length} bytes is shorter than its {TAG_LEN}-byte tag")]
    SealedValueTooShort { length: usize },
    #[error("authentication failed: the key, nonce, associated data or sealed bytes differ")]
    AuthenticationFailed,
}

/// One 96-bit nonce a [`Sealer`] produced, stored beside its sealed value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Nonce([u8; NONCE_LEN]);

impl Nonce {
    #[must_use]
    pub fn from_bytes(bytes: [u8; NONCE_LEN]) -> Self {
        Self(bytes)
    }

    #[must_use]
    pub fn to_bytes(self) -> [u8; NONCE_LEN] {
        self.0
    }

    fn for_invocation(invocation: u64) -> Self {
        let mut bytes = [0; NONCE_LEN];
        bytes[NONCE_LEN - 8..].copy_from_slice(&invocation.to_be_bytes());
        Self(bytes)
    }
}

/// An AES-256-GCM key that opens values; sealing goes through the key's one [`Sealer`].
pub struct Key {
    key: LessSafeKey,
}

impl Key {
    #[must_use]
    pub fn new(secret: &SecretBytes<KEY_LEN>) -> Self {
        let unbound = UnboundKey::new(&AES_256_GCM, secret.expose())
            .assured("AES-256-GCM accepts every 32-byte key");
        Self {
            key: LessSafeKey::new(unbound),
        }
    }

    /// Hand the key to the one sealer that numbers its nonces.
    #[must_use]
    pub fn into_sealer(self) -> Sealer {
        Sealer {
            key: self,
            next_invocation: 0,
        }
    }

    /// Authenticate and decrypt `sealed` (ciphertext followed by its tag) in place, returning the
    /// plaintext prefix. On failure the buffer holds no plaintext.
    pub fn open_in_place<'value>(
        &self,
        nonce: Nonce,
        associated_data: &[u8],
        sealed: &'value mut [u8],
    ) -> Result<&'value mut [u8], AeadError> {
        if sealed.len() < TAG_LEN {
            return Err(Report::new(AeadError::SealedValueTooShort {
                length: sealed.len(),
            }));
        }
        self.key
            .open_in_place(
                AwsNonce::assume_unique_for_key(nonce.0),
                Aad::from(associated_data),
                sealed,
            )
            .map_err(|_| Report::new(AeadError::AuthenticationFailed))
    }
}

/// The one owner that seals under a key, numbering its nonces so none repeats.
pub struct Sealer {
    key: Key,
    next_invocation: u64,
}

impl Sealer {
    /// Encrypt `buffer` in place and append its tag, returning the nonce to store beside it.
    pub fn seal_in_place_append_tag(
        &mut self,
        associated_data: &[u8],
        buffer: &mut Vec<u8>,
    ) -> Result<Nonce, AeadError> {
        let length = u64::try_from(buffer.len())
            .assured("a 64-bit address space bounds every buffer length");
        if length > MAX_PLAINTEXT_LEN {
            return Err(Report::new(AeadError::PlaintextTooLong { length }));
        }
        if self.next_invocation >= MAX_INVOCATIONS {
            return Err(Report::new(AeadError::InvocationLimitReached));
        }
        let nonce = Nonce::for_invocation(self.next_invocation);
        self.next_invocation = self
            .next_invocation
            .checked_add(1)
            .assured("the invocation count stays below MAX_INVOCATIONS, checked above");
        self.key
            .key
            .seal_in_place_append_tag(
                AwsNonce::assume_unique_for_key(nonce.0),
                Aad::from(associated_data),
                buffer,
            )
            .assured(
                "AES-256-GCM seals every plaintext within the SP 800-38D length, checked above",
            );
        Ok(nonce)
    }

    /// The key this sealer owns, for opening what it sealed.
    #[must_use]
    pub fn key(&self) -> &Key {
        &self.key
    }

    /// Invocations sealed so far.
    #[must_use]
    pub fn invocations(&self) -> u64 {
        self.next_invocation
    }

    #[cfg(test)]
    pub(crate) fn at_invocation(key: Key, next_invocation: u64) -> Self {
        Self {
            key,
            next_invocation,
        }
    }
}

/// The one owner that seals under a key with nonces AWS-LC generates, counting its invocations so
/// the key never seals more than SP 800-38D allows random nonces.
pub struct RandomNonceSealer {
    key: RandomizedNonceKey,
    sealed: u64,
}

impl RandomNonceSealer {
    #[must_use]
    pub fn new(secret: &SecretBytes<KEY_LEN>) -> Self {
        Self {
            key: RandomizedNonceKey::new(&AES_256_GCM, secret.expose())
                .assured("AES-256-GCM with module-generated nonces accepts every 32-byte key"),
            sealed: 0,
        }
    }

    /// Encrypt `buffer` in place under a nonce the module generates and append its tag, returning
    /// the nonce to store beside the sealed value.
    pub fn seal_in_place_append_tag(
        &mut self,
        associated_data: &[u8],
        buffer: &mut Vec<u8>,
    ) -> Result<Nonce, AeadError> {
        let length = u64::try_from(buffer.len())
            .assured("a 64-bit address space bounds every buffer length");
        if length > MAX_PLAINTEXT_LEN {
            return Err(Report::new(AeadError::PlaintextTooLong { length }));
        }
        if self.sealed >= MAX_INVOCATIONS {
            return Err(Report::new(AeadError::InvocationLimitReached));
        }
        let nonce = self
            .key
            .seal_in_place_append_tag(Aad::from(associated_data), buffer)
            .assured(
                "AES-256-GCM seals every plaintext within the SP 800-38D length, checked above, \
                 and AWS-LC aborts rather than return without a nonce from its generator",
            );
        self.sealed = self
            .sealed
            .checked_add(1)
            .assured("the invocation count stays below MAX_INVOCATIONS, checked above");
        Ok(Nonce(*nonce.as_ref()))
    }

    /// Invocations sealed so far.
    #[must_use]
    pub fn invocations(&self) -> u64 {
        self.sealed
    }

    /// A sealer that has already sealed `sealed` invocations, so a test reaches the limit without
    /// sealing 2^32 values.
    #[cfg(any(test, feature = "testing"))]
    #[must_use]
    pub fn at_invocation(secret: &SecretBytes<KEY_LEN>, sealed: u64) -> Self {
        Self {
            sealed,
            ..Self::new(secret)
        }
    }
}
