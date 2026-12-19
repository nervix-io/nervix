//! The checks every Cloud KMS answer passes before the provider uses it: the CRC32C checksums of
//! what was sent and what came back, the service's own verification of what it received, the key
//! version an Encrypt names, and the sizes and protection the answer reports.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Computing the CRC32C of a request's data, and judging an Encrypt or Decrypt answer.
//! - **Depends on.** The maintained `crc` implementation of CRC-32C, the generated Cloud KMS
//!   messages and the resource names.
//! - **Must not know.** Connections, credentials, retries, documents or command lines.
//!
//! CRC32C detects data damaged on its way between the provider and Cloud KMS, as [Cloud KMS's data
//! integrity guidelines](https://cloud.google.com/kms/docs/data-integrity-guidelines) ask. It
//! authenticates nothing: Cloud KMS's authenticated encryption and the document's binding do. A
//! checksum that does not match marks the transfer damaged, which trying again can repair; an
//! answer that lacks a verification or names another key is refused outright.

use error_stack::{Report, Result};
use googleapis_tonic_google_cloud_kms_v1::google::cloud::kms::v1::{
    DecryptResponse, EncryptResponse, ProtectionLevel,
};
use nervix_crypto::secret::SecretBytes;
use thiserror::Error;
use zeroize::Zeroize as _;

use super::{super::wrapped::KeyVersion, names::CryptoKeyName};
use crate::{provisioning::wrapped::MAX_WRAPPED_SECRET_BYTES, secrets::SECRET_LEN};

/// Non-security CRC32C: detects data damaged between the provider and Cloud KMS, which Cloud KMS's
/// data integrity guidelines ask a client to check; the service's authenticated encryption and the
/// document's binding authenticate.
const CRC32C: crc::Crc<u32> = crc::Crc::<u32>::new(&crc::CRC_32_ISCSI);

/// The CRC32C a request carries for `data`, in the 64-bit integer Cloud KMS's messages hold it in.
pub(super) fn crc32c(data: &[u8]) -> i64 {
    i64::from(CRC32C.checksum(data))
}

/// What of an answer a fault concerns.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display)]
#[strum(serialize_all = "snake_case")]
pub enum Field {
    Plaintext,
    #[strum(serialize = "additional authenticated data")]
    AdditionalAuthenticatedData,
    Ciphertext,
}

/// Why an answer is not used.
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum AnswerFault {
    #[error("the answer's {field} does not match its CRC32C: it was damaged on its way")]
    Damaged { field: Field },
    #[error("the answer carries no CRC32C of its {field}")]
    MissingChecksum { field: Field },
    #[error("the service did not confirm the CRC32C of the {field} it received")]
    Unverified { field: Field },
    #[error("the answer names a key version that is not a version of the key asked for")]
    ForeignVersion,
    #[error(
        "the answer's ciphertext of {length} bytes is outside the 1 to \
         {MAX_WRAPPED_SECRET_BYTES}-byte bound"
    )]
    CiphertextLength { length: usize },
    #[error("the answer's plaintext of {length} bytes is not a {SECRET_LEN}-byte secret")]
    PlaintextLength { length: usize },
    #[error(
        "the key's protection level {level} is not one of GOOGLE_SYMMETRIC_ENCRYPTION, SOFTWARE \
         or HSM"
    )]
    Protection { level: i32 },
}

impl AnswerFault {
    /// Whether the same request could be answered as it should be: a damaged transfer.
    pub(super) fn is_transient(self) -> bool {
        matches!(self, Self::Damaged { .. })
    }
}

/// What an Encrypt answered: the version that wrapped the secret and the exact ciphertext.
pub(super) struct Encrypted {
    pub(super) version: KeyVersion,
    pub(super) ciphertext: Vec<u8>,
}

fn matches(data: &[u8], checksum: Option<i64>, field: Field) -> Result<(), AnswerFault> {
    let Some(checksum) = checksum else {
        return Err(Report::new(AnswerFault::MissingChecksum { field }));
    };
    if crc32c(data) != checksum {
        return Err(Report::new(AnswerFault::Damaged { field }));
    }
    Ok(())
}

/// Judge `answer` to an Encrypt under `key` that sent the plaintext and the additional
/// authenticated data with their checksums.
pub(super) fn encrypted(
    key: &CryptoKeyName,
    answer: EncryptResponse,
) -> Result<Encrypted, AnswerFault> {
    if !answer.verified_plaintext_crc32c {
        return Err(Report::new(AnswerFault::Unverified {
            field: Field::Plaintext,
        }));
    }
    if !answer.verified_additional_authenticated_data_crc32c {
        return Err(Report::new(AnswerFault::Unverified {
            field: Field::AdditionalAuthenticatedData,
        }));
    }
    matches(
        &answer.ciphertext,
        answer.ciphertext_crc32c,
        Field::Ciphertext,
    )?;
    let version = key
        .version(&answer.name)
        .map_err(|report| report.change_context(AnswerFault::ForeignVersion))?;
    match ProtectionLevel::try_from(answer.protection_level) {
        Ok(ProtectionLevel::Software | ProtectionLevel::Hsm | ProtectionLevel::HsmSingleTenant) => {
        }
        Ok(
            ProtectionLevel::Unspecified | ProtectionLevel::External | ProtectionLevel::ExternalVpc,
        )
        | Err(_) => {
            return Err(Report::new(AnswerFault::Protection {
                level: answer.protection_level,
            }));
        }
    }
    let length = answer.ciphertext.len();
    if length == 0 || length > MAX_WRAPPED_SECRET_BYTES {
        return Err(Report::new(AnswerFault::CiphertextLength { length }));
    }
    Ok(Encrypted {
        version,
        ciphertext: answer.ciphertext,
    })
}

/// Judge `answer` to a Decrypt, and take its plaintext as the secret, clearing the answer's copy.
pub(super) fn decrypted(
    mut answer: DecryptResponse,
) -> Result<SecretBytes<SECRET_LEN>, AnswerFault> {
    let judged = judge_decrypted(&answer);
    let secret = match judged {
        Ok(()) => Ok(SecretBytes::fill_with(|secret| {
            secret.copy_from_slice(&answer.plaintext);
        })),
        Err(report) => Err(report),
    };
    answer.plaintext.zeroize();
    secret
}

fn judge_decrypted(answer: &DecryptResponse) -> Result<(), AnswerFault> {
    matches(&answer.plaintext, answer.plaintext_crc32c, Field::Plaintext)?;
    if answer.plaintext.len() != SECRET_LEN {
        return Err(Report::new(AnswerFault::PlaintextLength {
            length: answer.plaintext.len(),
        }));
    }
    Ok(())
}
