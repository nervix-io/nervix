//! Maintained ML-DSA-65 JWS cryptography through the one AWS-LC provider.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The maintained JWS library's provider, signing, verification and JWK thumbprints.
//! - **Depends on.** jsonwebtoken on AWS-LC, ML-DSA-65 keys and process initialization.
//! - **Must not know.** Licensing documents, trust policy, Models, graphs or runtime decisions.

use error_stack::{Report, ResultExt as _};
use jsonwebtoken::{
    Algorithm, DecodingKey, EncodingKey, Header, Validation,
    jwk::{Jwk, ThumbprintHash},
};
pub use jsonwebtoken::{
    errors::{Error as LibraryError, ErrorKind as LibraryErrorKind},
    jws::CompactJws,
};
use nervix_primitives::unmodeled::sync::OnceLock;
use serde::{Serialize, de::DeserializeOwned};
use thiserror::Error;

use crate::ml_dsa::{MlDsa65KeyPair, PUBLIC_KEY_BYTES};

#[derive(Debug, Error)]
pub enum JwsError {
    #[error("another JWS cryptography provider was installed before the AWS-LC boundary")]
    ProviderUnavailable,
    #[error("failed to import the JWS signing key")]
    ImportKey,
    #[error("failed to sign the JWS document")]
    Sign,
    #[error("JWS signature verification failed")]
    Verify,
    #[error("failed to compute the JWK thumbprint")]
    Thumbprint,
}

// jsonwebtoken owns a process-global provider. This real initialization contains no protocol
// state and must survive distinct model executions just as that external process default does.
static INSTALLED: OnceLock<bool> = OnceLock::new();

pub(crate) fn ensure_provider() -> Result<(), Report<JwsError>> {
    let installed = INSTALLED.get_or_init(|| {
        jsonwebtoken::crypto::aws_lc::DEFAULT_PROVIDER
            .install_default()
            .is_ok()
    });
    if *installed {
        Ok(())
    } else {
        Err(Report::new(JwsError::ProviderUnavailable))
    }
}

/// A reusable maintained signing-key owner; its private DER zeroizes on drop.
pub struct SigningKey {
    key: EncodingKey,
    public_key: Box<[u8; PUBLIC_KEY_BYTES]>,
}

impl std::fmt::Debug for SigningKey {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("SigningKey").finish_non_exhaustive()
    }
}

impl SigningKey {
    pub fn from_pkcs8(bytes: &[u8]) -> Result<Self, Report<JwsError>> {
        ensure_provider()?;
        let validated = MlDsa65KeyPair::from_pkcs8(bytes).change_context(JwsError::ImportKey)?;
        Ok(Self {
            key: EncodingKey::from_mldsa_der(bytes),
            public_key: Box::new(*validated.public_key()),
        })
    }

    pub fn public_key(&self) -> &[u8; PUBLIC_KEY_BYTES] {
        &self.public_key
    }

    pub fn sign<T: Serialize>(
        &self,
        typ: &str,
        kid: &str,
        payload: &T,
    ) -> Result<String, Report<JwsError>> {
        ensure_provider()?;
        let mut header = Header::new(Algorithm::MLDSA65);
        header.typ = Some(typ.to_owned());
        header.kid = Some(kid.to_owned());
        jsonwebtoken::encode(&header, payload, &self.key).change_context(JwsError::Sign)
    }
}

/// Verify the original signing input before deserializing the payload. All time, audience and
/// binding policy belongs to the caller; neither expiry nor not-before enables a physical read.
pub fn verify<T: DeserializeOwned>(
    compact: &str,
    public_key: &[u8; PUBLIC_KEY_BYTES],
) -> Result<T, Report<JwsError>> {
    ensure_provider()?;
    let key = DecodingKey::from_mldsa_raw(public_key);
    let mut validation = Validation::new(Algorithm::MLDSA65);
    validation.required_spec_claims.clear();
    validation.validate_exp = false;
    validation.validate_nbf = false;
    validation.validate_aud = false;
    let verified =
        jsonwebtoken::decode::<T>(compact, &key, &validation).change_context(JwsError::Verify)?;
    Ok(verified.claims)
}

pub fn thumbprint(public_key: &[u8; PUBLIC_KEY_BYTES]) -> Result<String, Report<JwsError>> {
    ensure_provider()?;
    Jwk::from_decoding_key(
        &DecodingKey::from_mldsa_raw(public_key),
        Some(Algorithm::MLDSA65),
    )
    .and_then(|jwk| jwk.thumbprint(ThumbprintHash::SHA256))
    .change_context(JwsError::Thumbprint)
}
