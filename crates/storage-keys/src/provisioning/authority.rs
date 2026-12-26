//! The wrapping-authority contract: a key that wraps the metadata secret and opens what it wrapped,
//! with typed refusals, and every authority this build supports.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The [`WrappingAuthority`] trait, its refusals, the secret an authority generates and
//!   the [`Authority`] that dispatches to each supported kind.
//! - **Depends on.** The crypto boundary's randomness and fixed-width secrets, the wrapped
//!   document's records and the local, Vault, AWS KMS, Google Cloud KMS and Azure Key Vault
//!   authorities.
//! - **Must not know.** Documents on disk, configuration files, command lines or runtime policy.
//!
//! A key service joins by implementing [`WrappingAuthority`] and a variant of [`Authority`]; the
//! operations, the document and the conformance suite need nothing else from it. An authority
//! receives the secret only to wrap it and returns it only to the operation that opens it.

use std::future::Future;

use error_stack::Result;
use nervix_crypto::secret::SecretBytes;
use thiserror::Error;

use super::{
    aws_kms::AwsKmsAuthority,
    azure::AzureAuthority,
    google_cloud_kms::GoogleCloudKmsAuthority,
    local::LocalAuthority,
    vault::VaultAuthority,
    wrapped::{Association, AuthorityRecord, WrappedSecret},
};
use crate::{provider::Unavailability, secrets::SECRET_LEN};

/// Why an authority did not wrap, open or generate.
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum AuthorityError {
    /// The authority's key or service cannot be used.
    #[error("the wrapping key is unavailable: {class}")]
    Unavailable { class: Unavailability },
    /// The wrapped secret is of the authority's form but fails its integrity check: another key
    /// wrapped it, or it was altered.
    #[error(
        "the wrapped secret did not open under this key: another key wrapped it, or it was altered"
    )]
    DidNotOpen,
    /// The wrapped secret is not of a form this authority produces.
    #[error("a wrapped secret of {length} bytes is not of a form this key's authority produces")]
    MalformedWrappedSecret { length: usize },
    /// The key service's answer failed the checks of its integrity or of the key it names, and
    /// trying again did not repair it.
    #[error("the key service's answer failed its integrity checks")]
    Unverified,
}

/// A fresh secret and its wrapped form.
pub struct GeneratedSecret {
    pub secret: SecretBytes<SECRET_LEN>,
    pub wrapped: WrappedSecret,
}

/// A key that wraps the metadata secret: a local key-encryption key, or a key service's key.
///
/// An authority whose service binds associated data to what it wraps binds the association's
/// encoding; the document's binding authenticates the association in every case.
pub trait WrappingAuthority: Send + Sync {
    /// The record naming this authority and its algorithm in the documents it wraps.
    fn record(&self) -> AuthorityRecord;

    /// Wrap `secret` for `association`.
    fn wrap(
        &self,
        secret: &SecretBytes<SECRET_LEN>,
        association: &Association,
    ) -> impl Future<Output = Result<WrappedSecret, AuthorityError>> + Send;

    /// Open what this authority wrapped for `association`.
    fn unwrap(
        &self,
        wrapped: &WrappedSecret,
        association: &Association,
    ) -> impl Future<Output = Result<SecretBytes<SECRET_LEN>, AuthorityError>> + Send;

    /// A fresh secret and its wrapped form. An authority whose service generates keys answers
    /// with its own; by default the secret comes from AWS-LC's secure random generator and is
    /// wrapped like any other.
    fn generate(
        &self,
        association: &Association,
    ) -> impl Future<Output = Result<GeneratedSecret, AuthorityError>> + Send {
        async move {
            let secret = SecretBytes::random();
            let wrapped = self.wrap(&secret, association).await?;
            Ok(GeneratedSecret { secret, wrapped })
        }
    }
}

/// Every authority this build supports, one variant per kind.
pub enum Authority {
    Local(LocalAuthority),
    Vault(Box<VaultAuthority>),
    AwsKms(AwsKmsAuthority),
    GoogleCloudKms(Box<GoogleCloudKmsAuthority>),
    AzureKeyVault(Box<AzureAuthority>),
}

impl WrappingAuthority for Authority {
    fn record(&self) -> AuthorityRecord {
        match self {
            Self::Local(local) => local.record(),
            Self::Vault(vault) => vault.record(),
            Self::AwsKms(aws) => aws.record(),
            Self::GoogleCloudKms(google) => google.record(),
            Self::AzureKeyVault(azure) => azure.record(),
        }
    }

    async fn wrap(
        &self,
        secret: &SecretBytes<SECRET_LEN>,
        association: &Association,
    ) -> Result<WrappedSecret, AuthorityError> {
        match self {
            Self::Local(local) => local.wrap(secret, association).await,
            Self::Vault(vault) => vault.wrap(secret, association).await,
            Self::AwsKms(aws) => aws.wrap(secret, association).await,
            Self::GoogleCloudKms(google) => google.wrap(secret, association).await,
            Self::AzureKeyVault(azure) => azure.wrap(secret, association).await,
        }
    }

    async fn unwrap(
        &self,
        wrapped: &WrappedSecret,
        association: &Association,
    ) -> Result<SecretBytes<SECRET_LEN>, AuthorityError> {
        match self {
            Self::Local(local) => local.unwrap(wrapped, association).await,
            Self::Vault(vault) => vault.unwrap(wrapped, association).await,
            Self::AwsKms(aws) => aws.unwrap(wrapped, association).await,
            Self::GoogleCloudKms(google) => google.unwrap(wrapped, association).await,
            Self::AzureKeyVault(azure) => azure.unwrap(wrapped, association).await,
        }
    }

    async fn generate(&self, association: &Association) -> Result<GeneratedSecret, AuthorityError> {
        match self {
            Self::Local(local) => local.generate(association).await,
            Self::Vault(vault) => vault.generate(association).await,
            Self::AwsKms(aws) => aws.generate(association).await,
            Self::GoogleCloudKms(google) => google.generate(association).await,
            Self::AzureKeyVault(azure) => azure.generate(association).await,
        }
    }
}
