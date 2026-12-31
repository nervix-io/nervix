//! RSA PKCS#8 key ownership, SubjectPublicKeyInfo SHA-256 fingerprinting and RS256 JWT signing
//! through AWS-LC and Nervix's single maintained JWS provider.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Bounded unencrypted PKCS#8 PEM RSA key import (>= 2048 bits), SubjectPublicKeyInfo
//!   DER export and SHA-256 fingerprinting, RS256 JWT signing/verification, and zeroizing private
//!   key ownership.
//! - **Depends on.** AWS-LC, `jsonwebtoken` on AWS-LC, `pem-rfc7468`, `pkcs8`, `zeroize` and typed
//!   reports.
//! - **Must not know.** Connectors, Snowflake claim policy, Models, graphs or runtime decisions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns AWS-LC RSA PKCS#8 key loading, SPKI fingerprinting and RS256 JWS signing"
    )
)]

use std::fmt;

use aws_lc_rs::{
    encoding::{AsDer as _, Pkcs8V1Der, PublicKeyX509Der},
    rsa::{KeyPair as AwsRsaKeyPair, KeySize as AwsRsaKeySize},
    signature::KeyPair as _,
};
use error_stack::{Report, ResultExt as _};
use jsonwebtoken::{Algorithm, DecodingKey, EncodingKey, Header, Validation};
use meticulous::{OptionExt as _, ResultExt as _};
use pem_rfc7468::LineEnding;
use pkcs8::PrivateKeyInfo;
use serde::{Serialize, de::DeserializeOwned};
use thiserror::Error;
use zeroize::Zeroizing;

use crate::{
    digest::sha256,
    jws::{JwsError, ensure_provider},
};

/// Largest PEM document admitted for an unencrypted PKCS#8 RSA private key.
/// An 8192-bit RSA PKCS#8 PEM file is under 6.5 KiB, leaving headroom for standard line endings.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "an 8192-bit unencrypted PKCS#8 PEM RSA private key is under 6.5 KiB"
    )
)]
pub const MAX_PKCS8_PEM_BYTES: usize = 16 * 1024;

/// Minimum RSA modulus size in bits admitted by the boundary and AWS-LC FIPS 140-3.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "RSA signing keys below 2048 bits are rejected by policy and AWS-LC"
    )
)]
pub const MIN_RSA_BITS: usize = 2048;

/// Maximum RSA modulus size in bits admitted by AWS-LC.
#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "AWS-LC validates RSA signing keys up to 8192 bits")
)]
pub const MAX_RSA_BITS: usize = 8192;

const PKCS8_PRIVATE_KEY_LABEL: &str = "PRIVATE KEY";
const PKCS8_ENCRYPTED_PRIVATE_KEY_LABEL: &str = "ENCRYPTED PRIVATE KEY";

/// Why an RSA private key input could not be loaded or generated.
/// Every variant is value-free so no PEM line, key material or file path ever reaches diagnostics.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "RSA PKCS#8 PEM and DER loading returns secret-free typed refusals so malformed \
                  key bytes or headers never leak into diagnostics"
    )
)]
pub enum RsaPrivateKeyError {
    #[error("the private key input exceeds the {limit}-byte bound")]
    InputTooLarge { limit: usize },
    #[error("the private key input is not valid RFC 7468 PEM")]
    MalformedPem,
    #[error("encrypted private keys are not supported; supply an unencrypted PKCS#8 PEM RSA key")]
    EncryptedKeyUnsupported,
    #[error(
        "unsupported PEM block type; expected an unencrypted PKCS#8 'PRIVATE KEY' RSA private key"
    )]
    UnsupportedPemType,
    #[error("the private key is not a valid unencrypted PKCS#8 RSA key")]
    InvalidKey,
    #[error("the RSA key modulus is smaller than the {min_bits}-bit minimum")]
    KeyTooSmall { min_bits: usize },
    #[error("the RSA key modulus exceeds the {max_bits}-bit maximum")]
    KeyTooLarge { max_bits: usize },
    #[error("the RSA key is not approved by the active FIPS cryptography module")]
    FipsKeyRejected,
    #[error("failed to export the RSA public key as DER SubjectPublicKeyInfo")]
    ExportPublicKey,
    #[error("failed to generate an RSA private key")]
    GenerateKey,
}

impl From<pem_rfc7468::Error> for RsaPrivateKeyError {
    fn from(error: pem_rfc7468::Error) -> Self {
        match error {
            // Legacy RFC 1421 PEM headers (such as Proc-Type: 4,ENCRYPTED) are disallowed.
            pem_rfc7468::Error::HeaderDisallowed => Self::EncryptedKeyUnsupported,
            _ => Self::MalformedPem,
        }
    }
}

impl From<pkcs8::Error> for RsaPrivateKeyError {
    fn from(_error: pkcs8::Error) -> Self {
        Self::InvalidKey
    }
}

/// Owned unencrypted PKCS#8 PEM text that zeroizes its allocation on drop.
pub struct RsaPkcs8Pem(Zeroizing<String>);

impl RsaPkcs8Pem {
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl AsRef<[u8]> for RsaPkcs8Pem {
    fn as_ref(&self) -> &[u8] {
        self.0.as_bytes()
    }
}

impl fmt::Debug for RsaPkcs8Pem {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RsaPkcs8Pem")
            .finish_non_exhaustive()
    }
}

/// Reusable AWS-LC-backed RSA signing key for RS256 JWTs.
///
/// The private key material lives inside `jsonwebtoken::EncodingKey` (which zeroizes on drop)
/// and is never printed in `Debug` output or re-exported.
pub struct RsaSigningKey {
    encoding_key: EncodingKey,
    spki_der: Vec<u8>,
    spki_sha256: [u8; 32],
    modulus_bits: usize,
}

impl fmt::Debug for RsaSigningKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RsaSigningKey")
            .field("modulus_bits", &self.modulus_bits)
            .finish_non_exhaustive()
    }
}

impl RsaSigningKey {
    /// Generates a fresh 2048-bit RSA key pair and returns its unencrypted PKCS#8 PEM document.
    pub fn generate_rsa2048_pkcs8_pem() -> Result<RsaPkcs8Pem, Report<RsaPrivateKeyError>> {
        let key_pair = AwsRsaKeyPair::generate(AwsRsaKeySize::Rsa2048)
            .map_err(|_| Report::new(RsaPrivateKeyError::GenerateKey))?;
        let der: Pkcs8V1Der<'static> = key_pair
            .as_der()
            .map_err(|_| Report::new(RsaPrivateKeyError::GenerateKey))?;
        let pem = pem_rfc7468::encode_string(PKCS8_PRIVATE_KEY_LABEL, LineEnding::LF, der.as_ref())
            .assured(
                "constant PKCS#8 PRIVATE KEY label and LF line ending always encode generated DER",
            );
        Ok(RsaPkcs8Pem(Zeroizing::new(pem)))
    }

    /// Loads an unencrypted PKCS#8 PEM (`-----BEGIN PRIVATE KEY-----`) RSA signing key of at least
    /// [`MIN_RSA_BITS`] bits, rejecting encrypted keys, non-PKCS#8 PEM blocks, trailing data,
    /// non-RSA keys and undersized/oversized keys without quoting input bytes.
    pub fn from_pkcs8_pem(pem: &[u8]) -> Result<Self, Report<RsaPrivateKeyError>> {
        if pem.len() > MAX_PKCS8_PEM_BYTES {
            return Err(Report::new(RsaPrivateKeyError::InputTooLarge {
                limit: MAX_PKCS8_PEM_BYTES,
            }));
        }
        let (label, raw_der) = decode_pem_document(pem).map_err(Report::new)?;
        match label {
            PKCS8_PRIVATE_KEY_LABEL => {}
            PKCS8_ENCRYPTED_PRIVATE_KEY_LABEL => {
                return Err(Report::new(RsaPrivateKeyError::EncryptedKeyUnsupported));
            }
            _ => return Err(Report::new(RsaPrivateKeyError::UnsupportedPemType)),
        }
        Self::from_pkcs8_der(&raw_der)
    }

    /// Loads an unencrypted PKCS#8 DER RSA signing key of at least [`MIN_RSA_BITS`] bits.
    /// Callers remain responsible for clearing their own input buffer.
    pub fn from_pkcs8_der(der: &[u8]) -> Result<Self, Report<RsaPrivateKeyError>> {
        let key_pair = match AwsRsaKeyPair::from_pkcs8(der) {
            Ok(key_pair) => key_pair,
            Err(rejected) => {
                let error = match rejected.description_() {
                    "TooSmall" => RsaPrivateKeyError::KeyTooSmall {
                        min_bits: MIN_RSA_BITS,
                    },
                    "TooLarge" => RsaPrivateKeyError::KeyTooLarge {
                        max_bits: MAX_RSA_BITS,
                    },
                    _ => RsaPrivateKeyError::InvalidKey,
                };
                return Err(Report::new(error));
            }
        };
        let modulus_bytes = key_pair
            .public_key()
            .modulus()
            .big_endian_without_leading_zero();
        let modulus_bits = exact_bit_length(modulus_bytes);
        if modulus_bits < MIN_RSA_BITS {
            return Err(Report::new(RsaPrivateKeyError::KeyTooSmall {
                min_bits: MIN_RSA_BITS,
            }));
        }
        if modulus_bits > MAX_RSA_BITS {
            return Err(Report::new(RsaPrivateKeyError::KeyTooLarge {
                max_bits: MAX_RSA_BITS,
            }));
        }
        #[cfg(feature = "fips")]
        if !key_pair.is_valid_fips_key() {
            return Err(Report::new(RsaPrivateKeyError::FipsKeyRejected));
        }
        let spki: PublicKeyX509Der<'static> = key_pair
            .public_key()
            .as_der()
            .map_err(|_| Report::new(RsaPrivateKeyError::ExportPublicKey))?;
        let spki_der = spki.as_ref().to_vec();
        let spki_sha256 = sha256(&spki_der);

        // Extract the inner RFC 8017 RSAPrivateKey DER borrowed directly from the PKCS#8 envelope
        // without creating an unzeroized intermediate copy; EncodingKey derives ZeroizeOnDrop.
        let pkcs1_der = extract_pkcs1_der(der).map_err(Report::new)?;
        let encoding_key = EncodingKey::from_rsa_der(pkcs1_der);

        Ok(Self {
            encoding_key,
            spki_der,
            spki_sha256,
            modulus_bits,
        })
    }

    /// DER-encoded X.509 `SubjectPublicKeyInfo` of this RSA key pair.
    #[must_use]
    pub fn spki_der(&self) -> &[u8] {
        &self.spki_der
    }

    /// SHA-256 digest over [`Self::spki_der`], computed through AWS-LC.
    #[must_use]
    pub fn spki_sha256(&self) -> &[u8; 32] {
        &self.spki_sha256
    }

    /// Exact bit length of the RSA modulus (at least [`MIN_RSA_BITS`]).
    #[must_use]
    pub fn modulus_bits(&self) -> usize {
        self.modulus_bits
    }

    /// Signs `claims` as a compact RS256 JWT (`{"typ":"JWT","alg":"RS256"}`) through Nervix's
    /// single AWS-LC-backed `jsonwebtoken` provider, returning a zeroizing string.
    pub fn sign_rs256_jwt<T: Serialize>(
        &self,
        claims: &T,
    ) -> Result<Zeroizing<String>, Report<JwsError>> {
        ensure_provider()?;
        let header = Header::new(Algorithm::RS256);
        let token = jsonwebtoken::encode(&header, claims, &self.encoding_key)
            .change_context(JwsError::Sign)?;
        Ok(Zeroizing::new(token))
    }
}

/// Verifies a compact RS256 JWT against a DER `SubjectPublicKeyInfo` RSA public key.
/// Time, issuer, subject and audience policy belong to the caller.
pub fn verify_rs256_jwt<T: DeserializeOwned>(
    compact: &str,
    spki_der: &[u8],
) -> Result<T, Report<JwsError>> {
    ensure_provider()?;
    let key = DecodingKey::from_rsa_der(spki_der);
    let mut validation = Validation::new(Algorithm::RS256);
    validation.required_spec_claims.clear();
    validation.validate_exp = false;
    validation.validate_nbf = false;
    validation.validate_aud = false;
    let verified =
        jsonwebtoken::decode::<T>(compact, &key, &validation).change_context(JwsError::Verify)?;
    Ok(verified.claims)
}

fn decode_pem_document(pem: &[u8]) -> Result<(&str, Zeroizing<Vec<u8>>), RsaPrivateKeyError> {
    let (label, der) = pem_rfc7468::decode_vec(pem)?;
    Ok((label, Zeroizing::new(der)))
}

fn extract_pkcs1_der(der: &[u8]) -> Result<&[u8], RsaPrivateKeyError> {
    let info = PrivateKeyInfo::try_from(der)?;
    Ok(info.private_key)
}

fn exact_bit_length(big_endian_without_leading_zeros: &[u8]) -> usize {
    let Some(&first) = big_endian_without_leading_zeros.first() else {
        return 0;
    };
    let leading = usize::try_from(first.leading_zeros())
        .assured("leading_zeros of a u8 is at most 8 and fits in usize");
    let total_bits = big_endian_without_leading_zeros
        .len()
        .checked_mul(8)
        .assured("an RSA modulus holds at most 1024 bytes, so bytes * 8 cannot overflow");
    total_bits
        .checked_sub(leading)
        .assured("a non-empty slice has at least 8 bits while leading_zeros of a u8 is at most 8")
}
