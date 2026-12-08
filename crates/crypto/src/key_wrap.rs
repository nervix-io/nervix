//! AES-256 key wrapping (NIST SP 800-38F KW, RFC 3394) obtained from AWS-LC.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Wrapping and unwrapping one 256-bit data key under one 256-bit key-encryption key.
//! - **Depends on.** AWS-LC's SP 800-38F KW and the boundary's fixed-width secrets.
//! - **Must not know.** Key names, generations, providers, stored layouts or runtime policy.

use aws_lc_rs::key_wrap::{AES_256, AesKek, KeyWrap as _};
use error_stack::{Report, Result};
use meticulous::ResultExt as _;
use thiserror::Error;

use crate::secret::SecretBytes;

/// Width of a key-encryption key and of the data key it wraps.
#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "AES-256 keys are 256 bits (FIPS 197)")
)]
pub const KEY_LEN: usize = 32;

/// Width of a wrapped 256-bit key: the key and the 64-bit integrity check value.
#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "SP 800-38F KW adds one 64-bit semiblock to its input")
)]
pub const WRAPPED_LEN: usize = KEY_LEN + 8;

/// Why unwrapping failed.
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum KeyWrapError {
    #[error("the wrapped key failed its integrity check under this key-encryption key")]
    IntegrityCheckFailed,
}

/// One wrapped 256-bit key, safe to store beside the data it protects.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WrappedKey([u8; WRAPPED_LEN]);

impl WrappedKey {
    #[must_use]
    pub fn from_bytes(bytes: [u8; WRAPPED_LEN]) -> Self {
        Self(bytes)
    }

    #[must_use]
    pub fn to_bytes(self) -> [u8; WRAPPED_LEN] {
        self.0
    }
}

/// A 256-bit key-encryption key.
pub struct WrappingKey {
    secret: SecretBytes<KEY_LEN>,
}

impl WrappingKey {
    #[must_use]
    pub fn new(secret: SecretBytes<KEY_LEN>) -> Self {
        Self { secret }
    }

    // AWS-LC's KW consumes its key-encryption key, whose copy it clears when dropped, so each
    // operation builds one from the retained secret.
    fn kek(&self) -> AesKek {
        AesKek::new(&AES_256, self.secret.expose())
            .assured("AES-256 key wrapping accepts every 32-byte key")
    }

    /// Wrap one data key.
    #[must_use]
    pub fn wrap(&self, data_key: &SecretBytes<KEY_LEN>) -> WrappedKey {
        let mut output = [0; WRAPPED_LEN];
        self.kek().wrap(data_key.expose(), &mut output).assured(
            "KW wraps a 32-byte input, a multiple of eight of at least sixteen bytes, into 40 \
             bytes",
        );
        WrappedKey(output)
    }

    /// Unwrap one data key, refusing a value this key did not wrap.
    pub fn unwrap(&self, wrapped: &WrappedKey) -> Result<SecretBytes<KEY_LEN>, KeyWrapError> {
        let kek = self.kek();
        // AWS-LC writes exactly the 32 unwrapped bytes into the secret's own cell, which
        // `try_fill_with` clears again when the integrity check fails.
        SecretBytes::try_fill_with(|output| match kek.unwrap(&wrapped.0, output) {
            Ok(_) => Ok(()),
            Err(_) => Err(Report::new(KeyWrapError::IntegrityCheckFailed)),
        })
    }
}
