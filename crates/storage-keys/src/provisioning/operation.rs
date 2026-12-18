//! The provisioning operations: generating a fresh metadata secret, wrapping an existing one,
//! opening a wrapped document and rewrapping its exact secret under another authority, generically
//! over every authority, and the provisioner that runs them by the names a configuration declares.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Wrapping a secret into its document, opening a document and checking its binding,
//!   rewrapping, reading the secret a file supplies, and the refusals of each step.
//! - **Depends on.** The authority contract, the wrapped document, the providers configuration and
//!   the bounded reads of secret sources.
//! - **Must not know.** Where a document is written, command lines or runtime policy.
//!
//! Opening refuses a document unless the secret its authority returns is the one its binding ties
//! to its scope, authority and algorithm, so a changed document or an exchanged wrapped secret
//! never passes for the original, and a rewrapped document holds exactly the secret, scope and
//! therefore the lookup tokens of the document it came from.

use std::path::{Path, PathBuf};

use error_stack::{Report, Result};
use nervix_crypto::secret::SecretBytes;
use thiserror::Error;

use super::{
    Outward,
    authority::WrappingAuthority,
    config::ProvidersConfig,
    wrapped::{Association, AuthorityRecord, Binding, WrappedMetadata},
};
use crate::{
    document::SecretSource,
    names::Name,
    provider::Unavailability,
    secrets::{SECRET_LEN, resolve},
};

/// Why a provisioning operation was refused.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ProvisioningError {
    #[error("{authority} could not generate a metadata secret")]
    Generate { authority: AuthorityRecord },
    #[error("{authority} could not wrap the metadata secret")]
    Wrap { authority: AuthorityRecord },
    #[error("the wrapped metadata secret did not open through {authority}")]
    Open { authority: AuthorityRecord },
    #[error("the wrapped document names {document}, not {given}")]
    WrongAuthority {
        document: AuthorityRecord,
        given: AuthorityRecord,
    },
    #[error(
        "the secret {authority} opened is not the one the document binds to scope {:?} and to \
         that key: the document was changed or its wrapped secret exchanged",
        scope.as_str()
    )]
    BindingMismatch {
        scope: Name,
        authority: AuthorityRecord,
    },
    #[error(
        "the wrapped document is for scope {:?}, but the providers configuration is for scope {:?}",
        document.as_str(),
        configured.as_str()
    )]
    ScopeMismatch { document: Name, configured: Name },
    #[error("the key to wrap under cannot be used")]
    Target,
    #[error("the key the wrapped document names cannot be used")]
    Source,
    #[error("the metadata secret file {} cannot be used: {class}", path.display())]
    SecretFile {
        path: PathBuf,
        class: Unavailability,
    },
}

impl WrappedMetadata {
    /// Generate a fresh metadata secret for `scope` and wrap it under `authority`.
    pub async fn generate<A: WrappingAuthority>(
        scope: Name,
        authority: &A,
    ) -> Result<Self, ProvisioningError> {
        let association = Association::new(scope, authority.record());
        let generated = authority.generate(&association).await.map_err(|report| {
            report.change_context(ProvisioningError::Generate {
                authority: association.authority().clone(),
            })
        })?;
        let binding = Binding::derive(&generated.secret, &association, generated.wrapped.version());
        Ok(Self::new(association, generated.wrapped, binding))
    }

    /// Wrap the existing metadata secret of `scope` under `authority`.
    pub async fn wrap<A: WrappingAuthority>(
        scope: Name,
        secret: &SecretBytes<SECRET_LEN>,
        authority: &A,
    ) -> Result<Self, ProvisioningError> {
        let association = Association::new(scope, authority.record());
        let wrapped = authority
            .wrap(secret, &association)
            .await
            .map_err(|report| {
                report.change_context(ProvisioningError::Wrap {
                    authority: association.authority().clone(),
                })
            })?;
        let binding = Binding::derive(secret, &association, wrapped.version());
        Ok(Self::new(association, wrapped, binding))
    }

    /// Open the document through `authority`, which must be the authority it names, and return
    /// its secret once the binding confirms it.
    pub async fn open<A: WrappingAuthority>(
        &self,
        authority: &A,
    ) -> Result<SecretBytes<SECRET_LEN>, ProvisioningError> {
        let given = authority.record();
        let association = self.association();
        if &given != association.authority() {
            return Err(Report::new(ProvisioningError::WrongAuthority {
                document: association.authority().clone(),
                given,
            }));
        }
        let secret = authority
            .unwrap(self.wrapped(), association)
            .await
            .map_err(|report| {
                report.change_context(ProvisioningError::Open {
                    authority: given.clone(),
                })
            })?;
        if !self
            .binding()
            .binds(&secret, association, self.wrapped().version())
        {
            return Err(Report::new(ProvisioningError::BindingMismatch {
                scope: association.scope().clone(),
                authority: given,
            }));
        }
        Ok(secret)
    }

    /// Open the document through `source` and wrap its exact secret, for the same scope, under
    /// `target`.
    pub async fn rewrap<S: WrappingAuthority, T: WrappingAuthority>(
        &self,
        source: &S,
        target: &T,
    ) -> Result<Self, ProvisioningError> {
        let secret = self.open(source).await?;
        Self::wrap(self.association().scope().clone(), &secret, target).await
    }
}

/// Runs the provisioning operations by the names a providers configuration declares: the
/// interface the command line and every other offline tool share.
#[derive(Debug)]
pub struct Provisioner {
    config: ProvidersConfig,
    outward: Option<Outward>,
}

impl Provisioner {
    /// A provisioner of the keys `config` declares. A remote key service is reached only once
    /// [`Self::with_outward`] supplies the network to reach it through.
    #[must_use]
    pub fn new(config: ProvidersConfig) -> Self {
        Self {
            config,
            outward: None,
        }
    }

    #[must_use]
    pub fn with_outward(mut self, outward: Outward) -> Self {
        self.outward = Some(outward);
        self
    }

    #[must_use]
    pub fn config(&self) -> &ProvidersConfig {
        &self.config
    }

    async fn authority(
        &self,
        provider: &Name,
        key: &Name,
        role: ProvisioningError,
    ) -> Result<super::authority::Authority, ProvisioningError> {
        self.config
            .resolve_authority(provider, key, None, self.outward.as_ref())
            .await
            .map_err(|report| report.change_context(role))
    }

    /// Generate a fresh metadata secret for the configuration's scope under key `key` of
    /// provider `provider`.
    pub async fn generate(
        &self,
        provider: &Name,
        key: &Name,
    ) -> Result<WrappedMetadata, ProvisioningError> {
        let target = self
            .authority(provider, key, ProvisioningError::Target)
            .await?;
        WrappedMetadata::generate(self.config.scope().clone(), &target).await
    }

    /// Wrap the metadata secret `secret_file` holds, as standard base64 of its 32 bytes, under
    /// key `key` of provider `provider`.
    pub async fn wrap(
        &self,
        secret_file: &Path,
        provider: &Name,
        key: &Name,
    ) -> Result<WrappedMetadata, ProvisioningError> {
        let secret = read_secret_file(secret_file).await?;
        let target = self
            .authority(provider, key, ProvisioningError::Target)
            .await?;
        WrappedMetadata::wrap(self.config.scope().clone(), &secret, &target).await
    }

    /// Rewrap `document`'s secret under key `key` of provider `provider`, opening it through the
    /// key the document names. The document must be for the configuration's scope.
    pub async fn rewrap(
        &self,
        document: &WrappedMetadata,
        provider: &Name,
        key: &Name,
    ) -> Result<WrappedMetadata, ProvisioningError> {
        let association = document.association();
        if association.scope() != self.config.scope() {
            return Err(Report::new(ProvisioningError::ScopeMismatch {
                document: association.scope().clone(),
                configured: self.config.scope().clone(),
            }));
        }
        let named = association.authority();
        let source = self
            .config
            .resolve_authority(
                named.provider(),
                named.key(),
                Some(named),
                self.outward.as_ref(),
            )
            .await
            .map_err(|report| report.change_context(ProvisioningError::Source))?;
        let target = self
            .authority(provider, key, ProvisioningError::Target)
            .await?;
        document.rewrap(&source, &target).await
    }
}

/// Read the metadata secret a file holds as standard base64 of its 32 bytes, optionally followed
/// by one line ending, as the key document's metadata secret file does.
pub async fn read_secret_file(path: &Path) -> Result<SecretBytes<SECRET_LEN>, ProvisioningError> {
    match resolve(SecretSource::File(path.to_path_buf())).await {
        Ok(secret) => Ok(secret),
        Err(report) => {
            let class = *report.current_context();
            Err(report.change_context(ProvisioningError::SecretFile {
                path: path.to_path_buf(),
                class,
            }))
        }
    }
}
