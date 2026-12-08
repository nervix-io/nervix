//! Key derivation in counter mode with HMAC-SHA-256 (NIST SP 800-108r1 section 4.1), obtained
//! from AWS-LC.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Deriving fixed-width keys from a secret and a caller's complete fixed input.
//! - **Depends on.** AWS-LC's KBKDF and the boundary's fixed-width secrets.
//! - **Must not know.** How fixed input is encoded, selectors, scopes, purposes or runtime policy.
//!
//! AWS-LC places a 32-bit big-endian counter before the fixed input, as SP 800-108r1 section
//! 4.1 describes; the caller's fixed input carries its label, separator, context and output
//! length, so two distinct encodings never derive the same key by construction of that encoding.

use aws_lc_rs::kdf::{KbkdfCtrHmacAlgorithmId, get_kbkdf_ctr_hmac_algorithm, kbkdf_ctr_hmac};
use error_stack::{Report, Result};
use meticulous::{OptionExt as _, ResultExt as _};
use thiserror::Error;

use crate::secret::SecretBytes;

/// Why a derivation was refused.
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum KdfError {
    #[error("a derivation secret must not be empty")]
    EmptySecret,
    #[error("a derived key must have at least one byte")]
    EmptyOutput,
}

/// Derive `N` bytes from `secret` and the complete `fixed_input`.
pub fn derive<const N: usize>(
    secret: &[u8],
    fixed_input: &[u8],
) -> Result<SecretBytes<N>, KdfError> {
    if secret.is_empty() {
        return Err(Report::new(KdfError::EmptySecret));
    }
    if N == 0 {
        return Err(Report::new(KdfError::EmptyOutput));
    }
    let algorithm = get_kbkdf_ctr_hmac_algorithm(KbkdfCtrHmacAlgorithmId::Sha256)
        .assured("aws-lc-rs provides KBKDF counter mode with HMAC-SHA-256");
    Ok(SecretBytes::fill_with(|output| {
        kbkdf_ctr_hmac(algorithm, secret, fixed_input, output).assured(
            "KBKDF refuses only an empty secret, an empty output or a 32-bit counter overflow; \
             the secret and output are nonempty, checked above, and a const array's width stays \
             far below 2^32 blocks of 32 bytes",
        );
    }))
}
