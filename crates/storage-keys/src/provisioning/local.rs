//! A local key-encryption key: 32 bytes the operator keeps in a file, an environment variable or
//! the providers configuration, which wraps the metadata secret with AES-256 key wrapping (NIST SP
//! 800-38F KW, RFC 3394).
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The local authority: its record, wrapping and opening one 32-byte secret, and
//!   reading its key from where the configuration says it lives.
//! - **Depends on.** The crypto boundary's key wrapping and fixed-width secrets, and the bounded
//!   reads of secret sources.
//! - **Must not know.** Documents, outputs, command lines or runtime policy.
//!
//! KW binds no associated data. The document's binding ties the secret to its scope, this key and
//! the algorithm, and KW's integrity check refuses what another key wrapped.

use error_stack::{Report, Result};
use meticulous::ResultExt as _;
use nervix_crypto::{
    key_wrap::{WRAPPED_LEN, WrappedKey, WrappingKey},
    secret::SecretBytes,
};

use super::{
    authority::{AuthorityError, WrappingAuthority},
    wrapped::{Association, AuthorityRecord, LocalAlgorithm, WrappedSecret},
};
use crate::{
    document::SecretSource,
    names::Name,
    provider::Unavailability,
    secrets::{SECRET_LEN, resolve},
};

/// One local key-encryption key, by the provider that declares it and its name there.
pub struct LocalAuthority {
    provider: Name,
    key: Name,
    wrapping: WrappingKey,
}

impl LocalAuthority {
    #[must_use]
    pub fn new(provider: Name, key: Name, secret: SecretBytes<SECRET_LEN>) -> Self {
        Self {
            provider,
            key,
            wrapping: WrappingKey::new(secret),
        }
    }

    /// Read the key from `source`, clearing every intermediate buffer.
    pub async fn read(
        provider: Name,
        key: Name,
        source: SecretSource,
    ) -> Result<Self, Unavailability> {
        let secret = resolve(source).await?;
        Ok(Self::new(provider, key, secret))
    }
}

impl WrappingAuthority for LocalAuthority {
    fn record(&self) -> AuthorityRecord {
        AuthorityRecord::Local {
            provider: self.provider.clone(),
            key: self.key.clone(),
            algorithm: LocalAlgorithm::Aes256Kw,
        }
    }

    async fn wrap(
        &self,
        secret: &SecretBytes<SECRET_LEN>,
        _association: &Association,
    ) -> Result<WrappedSecret, AuthorityError> {
        let wrapped = self.wrapping.wrap(secret).to_bytes().to_vec();
        Ok(WrappedSecret::new(wrapped)
            .assured("KW's 40-byte form lies within the 1 to 8192-byte bound of a wrapped secret"))
    }

    async fn unwrap(
        &self,
        wrapped: &WrappedSecret,
        _association: &Association,
    ) -> Result<SecretBytes<SECRET_LEN>, AuthorityError> {
        let bytes = match <[u8; WRAPPED_LEN]>::try_from(wrapped.as_bytes()) {
            Ok(bytes) => bytes,
            Err(error) => {
                return Err(Report::new(error).change_context(
                    AuthorityError::MalformedWrappedSecret {
                        length: wrapped.as_bytes().len(),
                    },
                ));
            }
        };
        self.wrapping
            .unwrap(&WrappedKey::from_bytes(bytes))
            .map_err(|report| report.change_context(AuthorityError::DidNotOpen))
    }
}
