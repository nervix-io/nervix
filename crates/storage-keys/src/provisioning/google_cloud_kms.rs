//! A Google Cloud KMS CryptoKey as a wrapping authority: Encrypt wraps the metadata secret and
//! Decrypt opens it, through the gRPC service a provider of kind `google_cloud_kms` declares.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The Google Cloud KMS authority, its provider's declaration, its credentials, its
//!   resource names, its requests and the checks of every answer.
//! - **Depends on.** The authority contract and the wrapped document's records, the maintained
//!   `tonic` gRPC client with the generated Cloud KMS messages, `yup-oauth2`'s Google
//!   authentication, the governed resolver and outward TLS policy, and the maintained CRC-32C.
//! - **Must not know.** Documents on disk, command lines, nodes or runtime policy.
//!
//! The secret is generated locally through the crypto boundary and sent once to Encrypt, which
//! answers with the ciphertext and the CryptoKeyVersion it used; the authority reports that version
//! with the wrapped secret, and the document keeps both. Decrypt names the CryptoKey, never a
//! version: the service finds the version that wrapped the ciphertext, so a key whose primary
//! version changed still opens what an earlier version wrapped. Both carry the association's
//! canonical encoding as their additional authenticated data, so a ciphertext opens only for the
//! scope and authority it was wrapped for. The plaintext copy each Encrypt request holds is freed by
//! the gRPC stack without being cleared; every copy this module holds is cleared.

mod answer;
mod credentials;
mod declaration;
mod names;
mod service;

pub(crate) use declaration::RawGoogleCloudKmsProvider;
pub use declaration::{
    Bounds, Credentials, DeclarationError, GoogleCloudKmsDeclaration, Member, TokenSource,
};
use error_stack::{Report, Result};
pub use names::{CryptoKeyName, MAX_VERSION_NAME_BYTES, Part, ProjectId, ResourceNameError};
use nervix_crypto::secret::SecretBytes;

use self::service::Service;
use super::{
    authority::{AuthorityError, WrappingAuthority},
    outward::Outward,
    wrapped::{Association, AuthorityRecord, GoogleAlgorithm, WrappedSecret},
};
use crate::{names::Name, provider::Unavailability, secrets::SECRET_LEN};

/// One Cloud KMS CryptoKey, by the provider that reaches it and its full resource name.
#[derive(Debug)]
pub struct GoogleCloudKmsAuthority {
    provider: Name,
    key: CryptoKeyName,
    service: Service,
}

impl GoogleCloudKmsAuthority {
    /// Prepare `key` of `provider`, which `declaration` declares, to be reached through `outward`.
    /// Nothing is dialled until the first request.
    pub async fn open(
        provider: Name,
        key: CryptoKeyName,
        declaration: &GoogleCloudKmsDeclaration,
        outward: &Outward,
    ) -> Result<Self, Unavailability> {
        let service = Service::open(declaration, outward).await?;
        Ok(Self {
            provider,
            key,
            service,
        })
    }
}

impl WrappingAuthority for GoogleCloudKmsAuthority {
    fn record(&self) -> AuthorityRecord {
        AuthorityRecord::GoogleCloudKms {
            provider: self.provider.clone(),
            key: self.key.clone(),
            algorithm: GoogleAlgorithm::GoogleSymmetricEncryption,
        }
    }

    async fn wrap(
        &self,
        secret: &SecretBytes<SECRET_LEN>,
        association: &Association,
    ) -> Result<WrappedSecret, AuthorityError> {
        let encrypted = self
            .service
            .encrypt(&self.key, secret, &association.encoded())
            .await?;
        WrappedSecret::with_version(encrypted.ciphertext, encrypted.version)
            .map_err(|report| report.change_context(AuthorityError::Unverified))
    }

    async fn unwrap(
        &self,
        wrapped: &WrappedSecret,
        association: &Association,
    ) -> Result<SecretBytes<SECRET_LEN>, AuthorityError> {
        if let Some(version) = wrapped.version()
            && self.key.version(version.as_str()).is_err()
        {
            return Err(Report::new(AuthorityError::DidNotOpen));
        }
        self.service
            .decrypt(&self.key, wrapped.as_bytes(), &association.encoded())
            .await
    }
}

#[cfg(all(test, not(feature = "shuttle")))]
pub(crate) mod property_tests;
#[cfg(all(test, not(feature = "shuttle")))]
mod tests;
