//! Full-width HMAC-SHA-256 keyed lookup tags obtained from AWS-LC.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Computing and verifying full-width HMAC-SHA-256 tags under one 256-bit key.
//! - **Depends on.** AWS-LC's HMAC and the boundary's fixed-width secrets.
//! - **Must not know.** What a tag names, lookup indexes, stored layouts or runtime policy.

use aws_lc_rs::hmac;
use meticulous::ResultExt as _;

use crate::secret::SecretBytes;

/// Width of the key and of the full, untruncated tag.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "SHA-256 output width, the full HMAC-SHA-256 tag (FIPS 198-1)"
    )
)]
pub const TAG_LEN: usize = 32;

/// One HMAC-SHA-256 key.
pub struct LookupKey {
    key: hmac::Key,
}

impl LookupKey {
    #[must_use]
    pub fn new(secret: &SecretBytes<TAG_LEN>) -> Self {
        Self {
            key: hmac::Key::new(hmac::HMAC_SHA256, secret.expose()),
        }
    }

    /// The full tag of one message.
    #[must_use]
    pub fn tag(&self, message: &[u8]) -> [u8; TAG_LEN] {
        hmac::sign(&self.key, message)
            .as_ref()
            .try_into()
            .assured("an HMAC-SHA-256 tag is exactly 32 bytes")
    }

    /// Whether `tag` is this key's full tag of `message`, compared in constant time.
    #[must_use]
    pub fn verify(&self, message: &[u8], tag: &[u8; TAG_LEN]) -> bool {
        hmac::verify(&self.key, message, tag).is_ok()
    }
}
