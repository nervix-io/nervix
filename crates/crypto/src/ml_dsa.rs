//! ML-DSA-65 keys and signatures obtained from AWS-LC.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** FIPS 204 key generation, PKCS#8 import and public-key extraction.
//! - **Depends on.** AWS-LC's maintained ML-DSA implementation and typed reports.
//! - **Must not know.** JOSE, licensing documents, Models or runtime policy.

use std::fmt;

use aws_lc_rs::{
    pkcs8::Document,
    signature::{KeyPair as _, ML_DSA_65_SIGNING, PqdsaKeyPair},
};
use error_stack::{Report, ResultExt as _};
use meticulous::ResultExt as _;
use thiserror::Error;

/// The width of a raw ML-DSA-65 public key in FIPS 204.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "FIPS 204 fixes the ML-DSA-65 public key at 1,952 bytes"
    )
)]
pub const PUBLIC_KEY_BYTES: usize = 1952;
/// The width of a raw ML-DSA-65 signature in FIPS 204.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "FIPS 204 fixes the ML-DSA-65 signature at 3,309 bytes"
    )
)]
pub const SIGNATURE_BYTES: usize = 3309;

#[derive(Debug, Error)]
pub enum MlDsa65Error {
    #[error("failed to generate an ML-DSA-65 key")]
    GenerateKey,
    #[error("failed to export an ML-DSA-65 PKCS#8 private key")]
    ExportKey,
    #[error("failed to import an ML-DSA-65 PKCS#8 private key")]
    ImportKey,
}

/// Unencrypted PKCS#8 DER in an AWS-LC document that clears its allocation on drop.
pub struct Pkcs8PrivateKey(Document);

impl AsRef<[u8]> for Pkcs8PrivateKey {
    fn as_ref(&self) -> &[u8] {
        self.0.as_ref()
    }
}

impl fmt::Debug for Pkcs8PrivateKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Pkcs8PrivateKey")
            .finish_non_exhaustive()
    }
}

/// A private key retained and cleared by AWS-LC.
pub struct MlDsa65KeyPair(PqdsaKeyPair);

impl fmt::Debug for MlDsa65KeyPair {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("MlDsa65KeyPair")
            .finish_non_exhaustive()
    }
}

impl MlDsa65KeyPair {
    /// Generate a key using the module's random generator and export its PKCS#8 DER.
    pub fn generate_pkcs8() -> Result<Pkcs8PrivateKey, Report<MlDsa65Error>> {
        let key =
            PqdsaKeyPair::generate(&ML_DSA_65_SIGNING).change_context(MlDsa65Error::GenerateKey)?;
        let private = key.to_pkcs8v1().change_context(MlDsa65Error::ExportKey)?;
        Ok(Pkcs8PrivateKey(private))
    }

    /// Import a key for ML-DSA-65. The caller owns clearing the input bytes.
    pub fn from_pkcs8(bytes: &[u8]) -> Result<Self, Report<MlDsa65Error>> {
        let key = PqdsaKeyPair::from_pkcs8(&ML_DSA_65_SIGNING, bytes)
            .change_context(MlDsa65Error::ImportKey)?;
        Ok(Self(key))
    }

    #[must_use]
    pub fn public_key(&self) -> &[u8; PUBLIC_KEY_BYTES] {
        self.0
            .public_key()
            .as_ref()
            .try_into()
            .assured("the AWS-LC ML-DSA-65 key only produces the FIPS 204 fixed-width public key")
    }
}

#[cfg(test)]
mod tests {
    use aws_lc_rs::signature::{ML_DSA_65, UnparsedPublicKey};

    use super::*;

    #[test]
    fn generated_pkcs8_signs_with_an_exact_public_key_and_signature() {
        let private = MlDsa65KeyPair::generate_pkcs8().assured("AWS-LC generated a key");
        let key = MlDsa65KeyPair::from_pkcs8(private.as_ref()).assured("generated PKCS#8 imports");
        let independent = MlDsa65KeyPair::from_pkcs8(private.as_ref())
            .assured("independent import derives the same public key");
        assert_eq!(format!("{private:?}"), "Pkcs8PrivateKey { .. }");
        assert_eq!(format!("{key:?}"), "MlDsa65KeyPair { .. }");

        let message = b"a complete message";
        let mut signature = [0; SIGNATURE_BYTES];
        let written = key
            .0
            .sign(message, &mut signature)
            .assured("AWS-LC signed the message");
        assert_eq!(written, SIGNATURE_BYTES);
        let public_key = UnparsedPublicKey::new(&ML_DSA_65, independent.public_key());
        public_key
            .verify(message, &signature)
            .assured("the signature verifies");
        assert!(public_key.verify(b"a changed message", &signature).is_err());

        let other = MlDsa65KeyPair::generate_pkcs8().assured("AWS-LC generated another key");
        let other = MlDsa65KeyPair::from_pkcs8(other.as_ref()).assured("generated PKCS#8 imports");
        let other_key = UnparsedPublicKey::new(&ML_DSA_65, other.public_key());
        assert!(other_key.verify(message, &signature).is_err());
    }
}
