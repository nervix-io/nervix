//! Reading AWS KMS's answers into what the authority keeps: the key a description names and whether
//! this authority may use it, and the secret and wrapped secret the crypto operations return, each
//! checked against the key the request named.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The checks of every answer field the authority reads, and clearing every buffer that
//!   held a plaintext it read.
//! - **Depends on.** The SDK's answer types, the crypto boundary's fixed-width secrets and the
//!   wrapped document's bounds.
//! - **Must not know.** Requests, connections, documents or command lines.
//!
//! Nothing here performs I/O, so every check runs over any answer a service could give.

use aws_sdk_kms::{
    primitives::Blob,
    types::{KeyManagerType, KeyMetadata, KeySpec, KeyState, KeyUsageType},
};
use error_stack::{Report, Result};
use nervix_crypto::secret::SecretBytes;
use zeroize::Zeroize as _;

use super::{
    declaration::AwsAccount,
    failure::{AnswerProblem, KmsFailure, KmsRequest, Unsuitability},
};
use crate::{
    provisioning::wrapped::{KeyArn, WrappedSecret},
    secrets::SECRET_LEN,
};

/// What a `DescribeKey` answer says of the key, in the fields the authority reads.
#[derive(Debug, Clone, Default)]
pub(crate) struct DescribedKey {
    pub(crate) arn: Option<String>,
    pub(crate) account: Option<String>,
    pub(crate) spec: Option<KeySpec>,
    pub(crate) usage: Option<KeyUsageType>,
    pub(crate) manager: Option<KeyManagerType>,
    pub(crate) state: Option<KeyState>,
}

impl DescribedKey {
    pub(crate) fn of(metadata: Option<&KeyMetadata>) -> Option<Self> {
        let metadata = metadata?;
        Some(Self {
            arn: metadata.arn().map(str::to_owned),
            account: metadata.aws_account_id().map(str::to_owned),
            spec: metadata.key_spec().cloned(),
            usage: metadata.key_usage().cloned(),
            manager: metadata.key_manager().cloned(),
            state: metadata.key_state().cloned(),
        })
    }

    /// The ARN of the key, when it is an enabled customer-managed symmetric encryption key of
    /// `account`. A description without a key usage is one of a symmetric key, whose only usage is
    /// encryption.
    pub(crate) fn usable(self, account: &AwsAccount) -> Result<KeyArn, KmsFailure> {
        let answer = |problem| {
            Report::new(KmsFailure::Answer {
                request: KmsRequest::DescribeKey,
                problem,
            })
        };
        let Some(arn) = self.arn else {
            return Err(answer(AnswerProblem::NoKeyArn));
        };
        let arn = KeyArn::new(&arn).map_err(|report| {
            report.change_context(KmsFailure::Answer {
                request: KmsRequest::DescribeKey,
                problem: AnswerProblem::InvalidKeyArn,
            })
        })?;
        let Some(key_account) = self.account else {
            return Err(answer(AnswerProblem::NoAccount));
        };
        if key_account != account.as_str() {
            return Err(Report::new(KmsFailure::AccountMismatch {
                key_account,
                configured: account.as_str().to_owned(),
            }));
        }
        let unsuitable = |reason| Report::new(KmsFailure::Unsuitable { reason });
        match self.spec {
            Some(KeySpec::SymmetricDefault) => {}
            Some(spec) => return Err(unsuitable(Unsuitability::Spec(spec.as_str().to_owned()))),
            None => return Err(unsuitable(Unsuitability::Spec("unnamed".to_owned()))),
        }
        match self.usage {
            None | Some(KeyUsageType::EncryptDecrypt) => {}
            Some(usage) => return Err(unsuitable(Unsuitability::Usage(usage.as_str().to_owned()))),
        }
        match self.manager {
            Some(KeyManagerType::Customer) => {}
            Some(manager) => {
                return Err(unsuitable(Unsuitability::Manager(
                    manager.as_str().to_owned(),
                )));
            }
            None => return Err(unsuitable(Unsuitability::Manager("unnamed".to_owned()))),
        }
        match self.state {
            Some(KeyState::Enabled) => Ok(arn),
            Some(state) => Err(Report::new(KmsFailure::KeyNotEnabled {
                state: state.as_str().to_owned(),
            })),
            None => Err(answer(AnswerProblem::NoState)),
        }
    }
}

/// The 32-byte secret a plaintext answer holds. The answer's buffer is cleared whatever it holds.
fn plaintext(
    request: KmsRequest,
    plaintext: Option<Blob>,
) -> Result<SecretBytes<SECRET_LEN>, KmsFailure> {
    let Some(plaintext) = plaintext else {
        return Err(Report::new(KmsFailure::Answer {
            request,
            problem: AnswerProblem::NoPlaintext,
        }));
    };
    let mut bytes = plaintext.into_inner();
    let read = match <&[u8; SECRET_LEN]>::try_from(bytes.as_slice()) {
        Ok(exact) => Ok(SecretBytes::copy_from(exact)),
        Err(error) => Err(Report::new(error).change_context(KmsFailure::Answer {
            request,
            problem: AnswerProblem::PlaintextLength {
                length: bytes.len(),
            },
        })),
    };
    bytes.zeroize();
    read
}

/// The wrapped secret a ciphertext answer holds, exactly as the service wrote it.
fn ciphertext(request: KmsRequest, ciphertext: Option<Blob>) -> Result<WrappedSecret, KmsFailure> {
    let Some(ciphertext) = ciphertext else {
        return Err(Report::new(KmsFailure::Answer {
            request,
            problem: AnswerProblem::NoCiphertext,
        }));
    };
    let bytes = ciphertext.into_inner();
    let length = bytes.len();
    WrappedSecret::new(bytes).map_err(|report| {
        report.change_context(KmsFailure::Answer {
            request,
            problem: AnswerProblem::CiphertextLength { length },
        })
    })
}

/// That the answer names `expected`, the key ARN the request named.
fn named(
    request: KmsRequest,
    answered: Option<String>,
    expected: &KeyArn,
) -> Result<(), KmsFailure> {
    match answered {
        Some(answered) if answered == expected.as_str() => Ok(()),
        Some(answered) => Err(Report::new(KmsFailure::Answer {
            request,
            problem: AnswerProblem::OtherKey { answered },
        })),
        None => Err(Report::new(KmsFailure::Answer {
            request,
            problem: AnswerProblem::NoKeyArn,
        })),
    }
}

/// The secret and wrapped secret a `GenerateDataKey` answer holds for the key `expected`.
pub(crate) fn data_key(
    answered: Option<String>,
    plaintext_answer: Option<Blob>,
    ciphertext_answer: Option<Blob>,
    expected: &KeyArn,
) -> Result<(SecretBytes<SECRET_LEN>, WrappedSecret), KmsFailure> {
    let request = KmsRequest::GenerateDataKey;
    let secret = plaintext(request, plaintext_answer)?;
    named(request, answered, expected)?;
    let wrapped = ciphertext(request, ciphertext_answer)?;
    Ok((secret, wrapped))
}

/// The wrapped secret an `Encrypt` answer holds for the key `expected`.
pub(crate) fn encrypted(
    answered: Option<String>,
    ciphertext_answer: Option<Blob>,
    expected: &KeyArn,
) -> Result<WrappedSecret, KmsFailure> {
    let request = KmsRequest::Encrypt;
    named(request, answered, expected)?;
    ciphertext(request, ciphertext_answer)
}

/// The secret a `Decrypt` answer holds for the key `expected`.
pub(crate) fn decrypted(
    answered: Option<String>,
    plaintext_answer: Option<Blob>,
    expected: &KeyArn,
) -> Result<SecretBytes<SECRET_LEN>, KmsFailure> {
    let request = KmsRequest::Decrypt;
    let secret = plaintext(request, plaintext_answer)?;
    named(request, answered, expected)?;
    Ok(secret)
}
