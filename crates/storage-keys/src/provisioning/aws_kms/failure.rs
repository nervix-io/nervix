//! How an AWS KMS request ended when it did not give the answer asked for: the service's refusal by
//! its error code, a request no answer reached, an answer this authority cannot accept, or a key it
//! described that this authority cannot use; and what each means for the operation that asked.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The typed failures of the AWS KMS authority, reading them from the SDK's errors at
//!   the transport boundary, and their outcome for the wrapping-authority contract.
//! - **Depends on.** The SDK's error metadata and error kinds, the credentials error of its
//!   providers, the node resolver's lookup error and the storage keys' failure classes.
//! - **Must not know.** Documents, command lines or runtime policy.
//!
//! A refusal keeps the service's error code and never its message, which can repeat what the request
//! carried. A request that no answer reached keeps the description of its connection, which names
//! the endpoint and the cause and never a credential.

use std::{error::Error, fmt};

use aws_credential_types::provider::error::CredentialsError;
use aws_sdk_kms::error::{ProvideErrorMetadata, SdkError};
use error_stack::Report;
use nervix_dns::DnsLookupError;
use thiserror::Error;

use crate::provider::Unavailability;

/// The request a failure concerns.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display)]
pub enum KmsRequest {
    DescribeKey,
    GenerateDataKey,
    Encrypt,
    Decrypt,
}

/// An error code AWS KMS or the AWS request layer answers with, as the service writes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::EnumString, strum::Display)]
pub enum KmsCode {
    AccessDeniedException,
    NotFoundException,
    InvalidArnException,
    DisabledException,
    #[strum(serialize = "KMSInvalidStateException")]
    KmsInvalidStateException,
    KeyUnavailableException,
    IncorrectKeyException,
    InvalidCiphertextException,
    InvalidKeyUsageException,
    InvalidGrantTokenException,
    DependencyTimeoutException,
    #[strum(serialize = "KMSInternalException")]
    KmsInternalException,
    ThrottlingException,
    LimitExceededException,
    InternalFailure,
    ServiceUnavailable,
    UnrecognizedClientException,
    InvalidClientTokenId,
    InvalidSignatureException,
    IncompleteSignature,
    SignatureDoesNotMatch,
    ExpiredTokenException,
    RequestExpired,
    MissingAuthenticationToken,
    ValidationException,
}

/// The longest error code a failure keeps when it is not one this authority knows.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "AWS error codes are shape names of a few dozen characters; a longer one is not \
                  a code"
    )
)]
const MAX_UNRECOGNIZED_CODE_BYTES: usize = 128;

/// The code a refusal names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServiceCode {
    Known(KmsCode),
    /// A code this authority does not act on, kept when it is a short visible code.
    Unrecognized(String),
    /// An answer without a code this authority can show.
    None,
}

impl ServiceCode {
    fn of(code: Option<&str>) -> Self {
        let Some(code) = code else {
            return Self::None;
        };
        if let Ok(known) = code.parse::<KmsCode>() {
            return Self::Known(known);
        }
        let short_and_visible = code.len() <= MAX_UNRECOGNIZED_CODE_BYTES
            && code.bytes().all(|byte| byte.is_ascii_graphic());
        if short_and_visible {
            return Self::Unrecognized(code.to_owned());
        }
        Self::None
    }
}

impl fmt::Display for ServiceCode {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Known(code) => write!(formatter, "{code}"),
            Self::Unrecognized(code) => formatter.write_str(code),
            Self::None => formatter.write_str("an answer without an error code"),
        }
    }
}

/// Why a request reached no answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display)]
pub enum Unanswered {
    /// The endpoint's host did not resolve.
    #[strum(serialize = "its endpoint's host did not resolve")]
    Lookup,
    /// The request ran out of the provider's `timeout_ms` or the SDK's connect timeout.
    #[strum(serialize = "it ran out of time")]
    TimedOut,
    /// The AWS SDK's default credentials chain found no credentials to sign it with.
    #[strum(serialize = "the AWS SDK found no credentials to sign it with")]
    NoCredentials,
    /// The connection could not be opened, or broke before the answer.
    #[strum(serialize = "its connection failed")]
    Connection,
    /// An answer came that is not an HTTP answer of the service.
    #[strum(serialize = "its answer was not one the service gives")]
    Garbled,
    /// The SDK could not build the request.
    #[strum(serialize = "the AWS SDK could not build it")]
    NotBuilt,
}

/// What a described key is when it is not a customer-managed symmetric encryption key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Unsuitability {
    /// Its key spec is not `SYMMETRIC_DEFAULT`.
    Spec(String),
    /// Its key usage is not `ENCRYPT_DECRYPT`.
    Usage(String),
    /// AWS, not the customer, manages it.
    Manager(String),
}

impl fmt::Display for Unsuitability {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Spec(spec) => write!(formatter, "its key spec is {spec}"),
            Self::Usage(usage) => write!(formatter, "its key usage is {usage}"),
            Self::Manager(manager) => write!(formatter, "its key manager is {manager}"),
        }
    }
}

/// What an answer lacks or holds that this authority cannot accept.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum AnswerProblem {
    #[error("no key metadata")]
    NoMetadata,
    #[error("no key ARN")]
    NoKeyArn,
    #[error("a key ARN in no form a document records")]
    InvalidKeyArn,
    #[error("the key ARN {answered:?} of another key")]
    OtherKey { answered: String },
    #[error("no account")]
    NoAccount,
    #[error("no key state")]
    NoState,
    #[error("no plaintext")]
    NoPlaintext,
    #[error("a plaintext of {length} bytes, not 32")]
    PlaintextLength { length: usize },
    #[error("no ciphertext")]
    NoCiphertext,
    #[error("a ciphertext of {length} bytes, outside the 1 to 8192-byte bound")]
    CiphertextLength { length: usize },
}

/// Why an AWS KMS key did not do what an operation asked of it.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum KmsFailure {
    #[error("AWS KMS {request} was refused: {code}")]
    Refused {
        request: KmsRequest,
        code: ServiceCode,
    },
    #[error("AWS KMS {request} got no answer: {cause}")]
    Unanswered {
        request: KmsRequest,
        cause: Unanswered,
    },
    #[error("AWS KMS {request} answered with {problem}")]
    Answer {
        request: KmsRequest,
        problem: AnswerProblem,
    },
    #[error("the key was not found in region {region:?}")]
    KeyNotFound { region: String },
    #[error("the key cannot be used in its state {state}")]
    KeyNotEnabled { state: String },
    #[error("the key belongs to account {key_account:?}, not the configured {configured:?}")]
    AccountMismatch {
        key_account: String,
        configured: String,
    },
    #[error("the key is not a customer-managed symmetric encryption key: {reason}")]
    Unsuitable { reason: Unsuitability },
}

/// What a failure means for the operation that asked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// The wrapped secret does not open under this key: another key wrapped it, or it or what it
    /// is bound to was altered.
    DidNotOpen,
    /// The key or its service cannot be used now, in this class.
    Unavailable(Unavailability),
}

impl KmsCode {
    /// What the code means for the request that received it.
    fn outcome(self, request: KmsRequest) -> Outcome {
        match self {
            Self::IncorrectKeyException | Self::InvalidCiphertextException
                if request == KmsRequest::Decrypt =>
            {
                Outcome::DidNotOpen
            }
            Self::NotFoundException | Self::InvalidArnException => {
                Outcome::Unavailable(Unavailability::NotConfigured)
            }
            Self::AccessDeniedException
            | Self::DisabledException
            | Self::KmsInvalidStateException
            | Self::InvalidGrantTokenException
            | Self::UnrecognizedClientException
            | Self::InvalidClientTokenId
            | Self::InvalidSignatureException
            | Self::IncompleteSignature
            | Self::SignatureDoesNotMatch
            | Self::ExpiredTokenException
            | Self::RequestExpired
            | Self::MissingAuthenticationToken => {
                Outcome::Unavailable(Unavailability::AccessDenied)
            }
            Self::KeyUnavailableException
            | Self::DependencyTimeoutException
            | Self::KmsInternalException
            | Self::ThrottlingException
            | Self::LimitExceededException
            | Self::InternalFailure
            | Self::ServiceUnavailable => Outcome::Unavailable(Unavailability::SourceUnreachable),
            Self::IncorrectKeyException
            | Self::InvalidCiphertextException
            | Self::InvalidKeyUsageException
            | Self::ValidationException => Outcome::Unavailable(Unavailability::InvalidMaterial),
        }
    }
}

impl KmsFailure {
    /// What the failure means for the operation that asked.
    #[must_use]
    pub fn outcome(&self) -> Outcome {
        match self {
            Self::Refused {
                request,
                code: ServiceCode::Known(code),
            } => code.outcome(*request),
            Self::Refused { .. } => Outcome::Unavailable(Unavailability::SourceUnreachable),
            Self::Unanswered {
                cause: Unanswered::NoCredentials,
                ..
            } => Outcome::Unavailable(Unavailability::AccessDenied),
            Self::Unanswered {
                cause: Unanswered::NotBuilt,
                ..
            } => Outcome::Unavailable(Unavailability::InvalidMaterial),
            Self::Unanswered { .. } => Outcome::Unavailable(Unavailability::SourceUnreachable),
            Self::KeyNotFound { .. } => Outcome::Unavailable(Unavailability::NotConfigured),
            Self::KeyNotEnabled { .. } => Outcome::Unavailable(Unavailability::AccessDenied),
            Self::Answer { .. } | Self::AccountMismatch { .. } | Self::Unsuitable { .. } => {
                Outcome::Unavailable(Unavailability::InvalidMaterial)
            }
        }
    }

    /// The failure `error` reports for `request`, read at the transport boundary. A refusal keeps
    /// the service's code; a request no answer reached keeps the description of its connection.
    /// The SDK's error stays attached to the report, beneath what it renders.
    pub(crate) fn of<E, R>(request: KmsRequest, error: SdkError<E, R>) -> Report<Self>
    where
        E: Error + ProvideErrorMetadata + Send + Sync + 'static,
        R: fmt::Debug + Send + Sync + 'static,
    {
        let failure = match &error {
            SdkError::ServiceError(context) => Self::Refused {
                request,
                code: ServiceCode::of(context.err().code()),
            },
            SdkError::TimeoutError(_) => Self::Unanswered {
                request,
                cause: Unanswered::TimedOut,
            },
            SdkError::DispatchFailure(dispatch) => {
                let cause = if find_in_chain::<CredentialsError>(&error) {
                    Unanswered::NoCredentials
                } else if DnsLookupError::find_in(&error).is_some() {
                    Unanswered::Lookup
                } else if dispatch.is_timeout() {
                    Unanswered::TimedOut
                } else {
                    Unanswered::Connection
                };
                Self::Unanswered { request, cause }
            }
            SdkError::ResponseError(_) => Self::Unanswered {
                request,
                cause: Unanswered::Garbled,
            },
            _ => Self::Unanswered {
                request,
                cause: Unanswered::NotBuilt,
            },
        };
        let report = match failure {
            Self::Refused { .. } => Report::new(failure),
            _ => Report::new(failure).attach_printable(connection_description(&error)),
        };
        report.attach(error)
    }
}

/// Whether `error` or one of its causes is an `F`, through the standard error chain and through the
/// custom error an `std::io::Error` holds, which its `source` does not expose.
fn find_in_chain<F: Error + 'static>(error: &(dyn Error + 'static)) -> bool {
    let mut current = Some(error);
    while let Some(cause) = current {
        if cause.downcast_ref::<F>().is_some() {
            return true;
        }
        if let Some(inner) = cause
            .downcast_ref::<std::io::Error>()
            .and_then(std::io::Error::get_ref)
            && find_in_chain::<F>(inner)
        {
            return true;
        }
        current = cause.source();
    }
    false
}

/// The error and every cause beneath it, which describe the connection, the lookup or the
/// credentials chain, never what the request carried.
fn connection_description(error: &(dyn Error + 'static)) -> String {
    let mut description = error.to_string();
    let mut cause = error.source();
    while let Some(current) = cause {
        description.push_str(": ");
        description.push_str(&current.to_string());
        cause = current.source();
    }
    description
}
