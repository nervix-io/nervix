//! Fixed-width secret bytes whose storage is cleared when they are dropped.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The heap cell holding one fixed-width secret, its constant-time comparison and its clearing.
//! - **Depends on.** The maintained `zeroize` implementation and AWS-LC's constant-time comparison.
//! - **Must not know.** Key names, generations, configuration sources, encodings or runtime policy.

use std::fmt;

use zeroize::Zeroize as _;

/// Secret bytes of one fixed width, held in one heap cell that moves without being copied.
///
/// Dropping the value overwrites the cell before it is released. `Debug` names only the width, and
/// no `Display`, `Clone` or serialization exists, so a secret leaves its owner only through
/// [`SecretBytes::expose`] or a boundary operation that consumes it.
pub struct SecretBytes<const N: usize> {
    // Boxed so that moving the owner moves a pointer and leaves no copy of the bytes behind in a
    // previous stack frame; the cell itself is cleared on drop.
    bytes: Box<[u8; N]>,
}

impl<const N: usize> SecretBytes<N> {
    /// Copy the complete secret from caller storage, which the caller clears when it owns it.
    #[must_use]
    pub fn copy_from(source: &[u8; N]) -> Self {
        let mut bytes = Box::new([0; N]);
        bytes.copy_from_slice(source);
        Self { bytes }
    }

    /// Fill a new secret by writing its complete cell in place.
    pub fn fill_with(fill: impl FnOnce(&mut [u8; N])) -> Self {
        let mut bytes = Box::new([0; N]);
        fill(&mut bytes);
        Self { bytes }
    }

    /// Fill a new secret by a fallible writer; the cell is cleared when the writer fails.
    pub fn try_fill_with<E>(fill: impl FnOnce(&mut [u8; N]) -> Result<(), E>) -> Result<Self, E> {
        let mut secret = Self {
            bytes: Box::new([0; N]),
        };
        fill(&mut secret.bytes)?;
        Ok(secret)
    }

    /// Fresh secret bytes from AWS-LC's secure random generator.
    #[must_use]
    pub fn random() -> Self {
        Self::fill_with(|bytes| crate::random::fill(bytes))
    }

    /// Borrow the secret for one boundary operation.
    #[must_use]
    pub fn expose(&self) -> &[u8; N] {
        &self.bytes
    }

    /// Compare with another secret in time independent of their contents.
    #[must_use]
    pub fn constant_time_eq(&self, other: &Self) -> bool {
        crate::digest::equal(&self.bytes, &other.bytes)
    }
}

impl<const N: usize> Drop for SecretBytes<N> {
    fn drop(&mut self) {
        self.bytes.zeroize();
    }
}

impl<const N: usize> fmt::Debug for SecretBytes<N> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "SecretBytes<{N}>(redacted)")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_names_the_width_and_never_the_bytes() {
        let secret = SecretBytes::copy_from(&[0x41; 32]);
        assert_eq!(format!("{secret:?}"), "SecretBytes<32>(redacted)");
    }

    #[test]
    fn comparison_sees_every_byte() {
        let left = SecretBytes::copy_from(&[7; 32]);
        let mut changed = [7; 32];
        changed[31] = 8;
        assert!(left.constant_time_eq(&SecretBytes::copy_from(&[7; 32])));
        assert!(!left.constant_time_eq(&SecretBytes::copy_from(&changed)));
    }

    #[test]
    fn a_failed_fill_returns_the_writer_error() {
        let result = SecretBytes::<16>::try_fill_with(|bytes| {
            bytes[0] = 1;
            Err("refused")
        });
        assert!(matches!(result, Err("refused")));
    }
}
