//! A customer-managed symmetric AWS KMS key as a wrapping authority: it generates the metadata secret
//! with `GenerateDataKey`, wraps an existing one with `Encrypt` and opens either with `Decrypt`, each
//! for the key ARN its document records and bound to the document's association.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The AWS KMS authority: resolving a declared key to the key ARN it names now, pinning
//!   an authority to the key ARN a document records, the encryption context, and the three
//!   requests and the checks of their answers.
//! - **Depends on.** The provider's declaration and client, the crypto boundary's SHA-256 and
//!   fixed-width secrets, the wrapped document's record and the authority contract.
//! - **Must not know.** Documents on disk, configuration files, command lines or runtime policy.
//!
//! # The key a document records
//!
//! A key is declared by a key ARN, an alias or a key ID. Before it wraps, the authority asks AWS KMS
//! to describe that key and records the ARN of the key it names now, after checking that the key is
//! an enabled, customer-managed symmetric encryption key of the provider's account. Every request
//! then names that ARN, and every answer must name it too. Opening a document pins the authority to
//! the ARN it records, so a document opens through the key that wrapped it after an alias or the
//! declaration points elsewhere, and through every rotation AWS KMS makes under that ARN.
//!
//! # The encryption context
//!
//! Every request carries one encryption-context member, `nervix-metadata`, whose value is the
//! standard base64 of SHA-256 over the association's canonical encoding: the scope and the whole
//! record, key ARN included. AWS KMS binds the ciphertext to it, so a document whose scope or
//! authority was changed does not open. AWS CloudTrail logs the context, and it shows no scope,
//! provider or key name there.
//!
//! # The secret
//!
//! The 32-byte secret passes through the SDK's request and answer buffers, which Nervix does not
//! control. Every plaintext answer buffer the authority takes is cleared once it is read.

pub mod declaration;
pub mod failure;

mod answer;
mod client;

#[cfg(all(test, not(feature = "shuttle")))]
mod property_tests;
#[cfg(all(test, not(feature = "shuttle")))]
mod tests;

use aws_sdk_kms::{
    Client,
    primitives::Blob,
    types::{DataKeySpec, EncryptionAlgorithmSpec},
};
use base64::Engine as _;
pub use client::ClientError;
pub(crate) use client::kms_client;
pub use declaration::{
    AwsAccount, AwsEndpoint, AwsKeyId, AwsKmsMember, AwsKmsMemberError, AwsKmsProvider, AwsRegion,
    AwsTrust, MAX_KEY_ID_BYTES,
};
use error_stack::{Report, Result};
pub use failure::{
    AnswerProblem, KmsCode, KmsFailure, KmsRequest, Outcome, ServiceCode, Unanswered, Unsuitability,
};
use nervix_crypto::secret::SecretBytes;

use super::{
    authority::{AuthorityError, GeneratedSecret, WrappingAuthority},
    wrapped::{Association, AuthorityRecord, AwsKmsAlgorithm, KeyArn, WrappedSecret},
};
use crate::{names::Name, secrets::SECRET_LEN};

/// The encryption-context member every request of the authority carries.
const CONTEXT_MEMBER: &str = "nervix-metadata";

/// One AWS KMS key, by the provider that declares it, its name there and the ARN of the key it
/// wraps and opens under.
pub struct AwsKmsAuthority {
    provider: Name,
    key: Name,
    key_arn: KeyArn,
    client: Client,
}

impl AwsKmsAuthority {
    /// The authority of key `key` of provider `provider`, declared as `key_id`, which wraps under
    /// the key `key_id` names now.
    pub(crate) async fn resolve(
        provider: Name,
        key: Name,
        key_id: &AwsKeyId,
        declaration: &AwsKmsProvider,
        client: Client,
    ) -> Result<Self, KmsFailure> {
        let key_arn = describe(&client, key_id.as_str(), declaration).await?;
        Ok(Self {
            provider,
            key,
            key_arn,
            client,
        })
    }

    /// The authority of the key `key_arn`, which a document records under key `key` of provider
    /// `provider`: it opens only what that key wrapped, wherever the name points now.
    pub(crate) async fn pin(
        provider: Name,
        key: Name,
        key_arn: KeyArn,
        declaration: &AwsKmsProvider,
        client: Client,
    ) -> Result<Self, KmsFailure> {
        let described = describe(&client, key_arn.as_str(), declaration).await?;
        if described != key_arn {
            return Err(Report::new(KmsFailure::Answer {
                request: KmsRequest::DescribeKey,
                problem: AnswerProblem::OtherKey {
                    answered: described.as_str().to_owned(),
                },
            }));
        }
        Ok(Self {
            provider,
            key,
            key_arn,
            client,
        })
    }
}

/// The ARN of the key `key_id` names, when it is a key this authority may use.
async fn describe(
    client: &Client,
    key_id: &str,
    declaration: &AwsKmsProvider,
) -> Result<KeyArn, KmsFailure> {
    let sent = client.describe_key().key_id(key_id).send().await;
    let answer = match sent {
        Ok(answer) => answer,
        Err(error) => {
            let report = KmsFailure::of(KmsRequest::DescribeKey, error);
            let not_found = matches!(
                report.current_context(),
                KmsFailure::Refused {
                    code: ServiceCode::Known(KmsCode::NotFoundException),
                    ..
                }
            );
            if not_found {
                let region = declaration.region().as_str().to_owned();
                return Err(report.change_context(KmsFailure::KeyNotFound { region }));
            }
            return Err(report);
        }
    };
    let Some(described) = answer::DescribedKey::of(answer.key_metadata()) else {
        return Err(Report::new(KmsFailure::Answer {
            request: KmsRequest::DescribeKey,
            problem: AnswerProblem::NoMetadata,
        }));
    };
    described.usable(declaration.account())
}

/// The value of the one encryption-context member, [`CONTEXT_MEMBER`], of a wrapped metadata secret
/// bound to `association`: the standard base64 of SHA-256 over the association's canonical encoding.
fn encryption_context(association: &Association) -> String {
    let digest = nervix_crypto::digest::sha256(&association.encoded());
    base64::engine::general_purpose::STANDARD.encode(digest)
}

/// The authority contract's refusal for `report`.
fn refusal(report: Report<KmsFailure>) -> Report<AuthorityError> {
    let context = match report.current_context().outcome() {
        Outcome::DidNotOpen => AuthorityError::DidNotOpen,
        Outcome::Unavailable(class) => AuthorityError::Unavailable { class },
    };
    report.change_context(context)
}

impl WrappingAuthority for AwsKmsAuthority {
    fn record(&self) -> AuthorityRecord {
        AuthorityRecord::AwsKms {
            provider: self.provider.clone(),
            key: self.key.clone(),
            key_arn: self.key_arn.clone(),
            algorithm: AwsKmsAlgorithm::SymmetricDefault,
        }
    }

    async fn wrap(
        &self,
        secret: &SecretBytes<SECRET_LEN>,
        association: &Association,
    ) -> Result<WrappedSecret, AuthorityError> {
        let sent = self
            .client
            .encrypt()
            .key_id(self.key_arn.as_str())
            .plaintext(Blob::new(secret.expose().to_vec()))
            .encryption_context(CONTEXT_MEMBER, encryption_context(association))
            .encryption_algorithm(EncryptionAlgorithmSpec::SymmetricDefault)
            .send()
            .await;
        let answer = sent.map_err(|error| refusal(KmsFailure::of(KmsRequest::Encrypt, error)))?;
        answer::encrypted(answer.key_id, answer.ciphertext_blob, &self.key_arn).map_err(refusal)
    }

    async fn unwrap(
        &self,
        wrapped: &WrappedSecret,
        association: &Association,
    ) -> Result<SecretBytes<SECRET_LEN>, AuthorityError> {
        let sent = self
            .client
            .decrypt()
            .key_id(self.key_arn.as_str())
            .ciphertext_blob(Blob::new(wrapped.as_bytes().to_vec()))
            .encryption_context(CONTEXT_MEMBER, encryption_context(association))
            .encryption_algorithm(EncryptionAlgorithmSpec::SymmetricDefault)
            .send()
            .await;
        let answer = sent.map_err(|error| refusal(KmsFailure::of(KmsRequest::Decrypt, error)))?;
        answer::decrypted(answer.key_id, answer.plaintext, &self.key_arn).map_err(refusal)
    }

    async fn generate(&self, association: &Association) -> Result<GeneratedSecret, AuthorityError> {
        let sent = self
            .client
            .generate_data_key()
            .key_id(self.key_arn.as_str())
            .key_spec(DataKeySpec::Aes256)
            .encryption_context(CONTEXT_MEMBER, encryption_context(association))
            .send()
            .await;
        let answer =
            sent.map_err(|error| refusal(KmsFailure::of(KmsRequest::GenerateDataKey, error)))?;
        let (secret, wrapped) = answer::data_key(
            answer.key_id,
            answer.plaintext,
            answer.ciphertext_blob,
            &self.key_arn,
        )
        .map_err(refusal)?;
        Ok(GeneratedSecret { secret, wrapped })
    }
}
