//! The Cloud KMS service as one provider reaches it: a gRPC channel dialled through the governed
//! resolver and secured within the outward TLS policy, the access token every request carries,
//! Encrypt and Decrypt with the CRC32C checksums of what they send, and the attempts one operation
//! makes while its failures are transient.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The channel, each request's metadata, the attempts and the pause between them, and
//!   what each refusal of the service means for the wrapping authority.
//! - **Depends on.** The maintained `tonic` gRPC client with the generated Cloud KMS messages,
//!   `tower-http`'s authorization layer for the bearer header, the governed resolver and outward
//!   TLS policy, the credentials and the answer checks.
//! - **Must not know.** Documents, command lines or runtime policy.
//!
//! Every request is bounded by the declaration's timeout, and one operation by its attempts: a
//! transient failure (the service unavailable or out of quota, a deadline passed, a token endpoint
//! unreachable, an answer damaged on its way) is tried again after the declared pause, and every
//! other failure ends the operation at once with its typed refusal.

use std::{future::Future, time::Duration};

use error_stack::{Report, Result};
use googleapis_tonic_google_cloud_kms_v1::google::cloud::kms::v1::{
    DecryptRequest, EncryptRequest, key_management_service_client::KeyManagementServiceClient,
};
use hyper_util::client::legacy::connect::HttpConnector;
use meticulous::OptionExt as _;
use nervix_crypto::secret::SecretBytes;
use thiserror::Error;
use tonic::{
    Code, Request, Status,
    metadata::MetadataValue,
    transport::{Certificate, Channel, ClientTlsConfig, Endpoint},
};
use tower_http::auth::AddAuthorization;

use super::{
    answer::{self, AnswerFault, Encrypted},
    credentials::{BearerToken, Tokens},
    declaration::{Bounds, GoogleCloudKmsDeclaration},
    names::CryptoKeyName,
};
use crate::{
    provider::Unavailability,
    provisioning::{authority::AuthorityError, outward::Outward},
    secrets::{DocumentRead, SECRET_LEN, read_document_file},
};

/// The largest certificate-authority file read, in bytes.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "a PEM bundle of every public root takes about 220 KiB; a private CA's file is a \
                  few KiB"
    )
)]
const MAX_CA_FILE_BYTES: u64 = 1024 * 1024;

/// The initial flow-control window of every stream and of the connection.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "RFC 9113's initial window of 65,535 bytes; an answer carries a few hundred bytes"
    )
)]
const INITIAL_WINDOW_BYTES: u32 = 65_535;

/// The largest frame the provider accepts.
#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "RFC 9113's initial SETTINGS_MAX_FRAME_SIZE")
)]
const MAX_FRAME_BYTES: u32 = 16_384;

/// The most bytes of headers an answer may carry.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "twice gRPC's default 8 KiB metadata limit, above any Cloud KMS answer's headers \
                  and status details"
    )
)]
const MAX_HEADER_LIST_BYTES: u32 = 16 * 1024;

/// The header that routes a request by the resource it names, as Google's client libraries send it.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "Google's API routing header, naming the request's resource"
    )
)]
const ROUTING_HEADER: &str = "x-goog-request-params";

/// The request a failure happened in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display)]
#[strum(serialize_all = "snake_case")]
pub enum Operation {
    Encrypt,
    Decrypt,
}

/// Why the service was not reached, or what it answered.
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum KmsError {
    #[error("the certificate authorities the provider trusts cannot be read: {class}")]
    Trust { class: Unavailability },
    #[error("the resolver's configuration cannot be loaded")]
    Resolver,
    #[error("the endpoint cannot be dialled with the provider's TLS configuration")]
    Endpoint,
    #[error("the {operation} request carried no access token")]
    Credentials { operation: Operation },
    #[error("Cloud KMS refused the {operation} request with {code:?}")]
    Refused { operation: Operation, code: Code },
    #[error("Cloud KMS's answer to the {operation} request was not used")]
    Answer { operation: Operation },
    #[error("the {operation} request's metadata cannot be written")]
    Metadata { operation: Operation },
    #[error("{attempts} attempts at the {operation} request all failed")]
    Exhausted { operation: Operation, attempts: u32 },
}

/// How one attempt ended, when it did not succeed.
pub(super) enum Failed {
    /// The same request could succeed later.
    Transient {
        report: Report<KmsError>,
        refusal: AuthorityError,
    },
    /// The operation ends with this refusal.
    Final(Report<AuthorityError>),
}

/// The service one provider reaches, with its token and its bounds.
#[derive(Debug)]
pub(super) struct Service {
    channel: Channel,
    tokens: Tokens,
    bounds: Bounds,
}

impl Service {
    /// Prepare the channel and the tokens `declaration` names. Nothing is dialled until the first
    /// request.
    pub(super) async fn open(
        declaration: &GoogleCloudKmsDeclaration,
        outward: &Outward,
    ) -> Result<Self, Unavailability> {
        let bounds = declaration.bounds();
        let (resolver, policy) = outward.network().await.map_err(|report| {
            report
                .change_context(KmsError::Resolver)
                .change_context(Unavailability::SourceUnreachable)
        })?;
        let mut tls = ClientTlsConfig::new()
            .crypto_provider(policy.provider())
            .with_webpki_roots()
            .assume_http2(true);
        if let Some(path) = declaration.ca_file() {
            let pem = match read_document_file(path, MAX_CA_FILE_BYTES).await {
                Ok(DocumentRead::Read(pem)) => pem,
                Ok(DocumentRead::TooLarge { .. }) => {
                    return Err(Report::new(KmsError::Trust {
                        class: Unavailability::InvalidMaterial,
                    })
                    .change_context(Unavailability::InvalidMaterial));
                }
                Err(report) => {
                    let class = *report.current_context();
                    return Err(report
                        .change_context(KmsError::Trust { class })
                        .change_context(class));
                }
            };
            tls = tls.ca_certificate(Certificate::from_pem(pem.as_slice()));
        }
        let undialable = |error: tonic::transport::Error| {
            Report::new(error)
                .change_context(KmsError::Endpoint)
                .change_context(Unavailability::InvalidMaterial)
        };
        let endpoint = Endpoint::from_shared(declaration.endpoint().as_str().to_owned())
            .map_err(undialable)?;
        let endpoint = endpoint.tls_config(tls).map_err(undialable)?;
        let endpoint = endpoint
            .connect_timeout(bounds.timeout)
            .timeout(bounds.timeout)
            .tcp_nodelay(true)
            .initial_stream_window_size(INITIAL_WINDOW_BYTES)
            .initial_connection_window_size(INITIAL_WINDOW_BYTES)
            .max_frame_size(MAX_FRAME_BYTES)
            .http2_max_header_list_size(MAX_HEADER_LIST_BYTES);
        let mut connector = HttpConnector::new_with_resolver(resolver.clone());
        connector.enforce_http(false);
        connector.set_nodelay(true);
        connector.set_connect_timeout(Some(bounds.timeout));
        let channel = endpoint.connect_with_connector_lazy(connector);
        let tokens = match Tokens::open(declaration.credentials(), resolver, bounds.timeout).await {
            Ok(tokens) => tokens,
            Err(report) => {
                let class = report.current_context().class();
                return Err(report.change_context(class));
            }
        };
        Ok(Self {
            channel,
            tokens,
            bounds,
        })
    }

    /// Wrap `plaintext` under `key` for `additional`, the association's canonical encoding.
    pub(super) async fn encrypt(
        &self,
        key: &CryptoKeyName,
        plaintext: &SecretBytes<SECRET_LEN>,
        additional: &[u8],
    ) -> Result<Encrypted, AuthorityError> {
        let operation = Operation::Encrypt;
        attempts(self.bounds, operation, || async {
            let bearer = self.bearer(operation).await?;
            let message = EncryptRequest {
                name: key.as_str().to_owned(),
                plaintext: plaintext.expose().to_vec(),
                additional_authenticated_data: additional.to_vec(),
                plaintext_crc32c: Some(answer::crc32c(plaintext.expose())),
                additional_authenticated_data_crc32c: Some(answer::crc32c(additional)),
            };
            let request = request(message, key, operation)?;
            let mut client = self.client(&bearer);
            match client.encrypt(request).await {
                Ok(answered) => answer::encrypted(key, answered.into_inner())
                    .map_err(|report| answer_failure(report, operation)),
                Err(status) => Err(refused(status, operation)),
            }
        })
        .await
    }

    /// Open `ciphertext`, which `key` wrapped for `additional`.
    pub(super) async fn decrypt(
        &self,
        key: &CryptoKeyName,
        ciphertext: &[u8],
        additional: &[u8],
    ) -> Result<SecretBytes<SECRET_LEN>, AuthorityError> {
        let operation = Operation::Decrypt;
        attempts(self.bounds, operation, || async {
            let bearer = self.bearer(operation).await?;
            let message = DecryptRequest {
                name: key.as_str().to_owned(),
                ciphertext: ciphertext.to_vec(),
                additional_authenticated_data: additional.to_vec(),
                ciphertext_crc32c: Some(answer::crc32c(ciphertext)),
                additional_authenticated_data_crc32c: Some(answer::crc32c(additional)),
            };
            let request = request(message, key, operation)?;
            let mut client = self.client(&bearer);
            match client.decrypt(request).await {
                Ok(answered) => answer::decrypted(answered.into_inner())
                    .map_err(|report| answer_failure(report, operation)),
                Err(status) => Err(refused(status, operation)),
            }
        })
        .await
    }

    /// A client of the channel whose requests carry `bearer` as their authorization.
    fn client(
        &self,
        bearer: &BearerToken,
    ) -> KeyManagementServiceClient<AddAuthorization<Channel>> {
        // `BearerToken::of` admits only non-empty, header-safe text without whitespace, so the
        // `Bearer` header the layer writes from it is a valid header value.
        let authorized =
            AddAuthorization::bearer(self.channel.clone(), bearer.as_str()).as_sensitive(true);
        KeyManagementServiceClient::new(authorized)
    }

    async fn bearer(&self, operation: Operation) -> core::result::Result<BearerToken, Failed> {
        match self.tokens.bearer().await {
            Ok(bearer) => Ok(bearer),
            Err(report) => {
                let failure = *report.current_context();
                let class = failure.class();
                let report = report.change_context(KmsError::Credentials { operation });
                if failure.is_transient() {
                    return Err(Failed::Transient {
                        report,
                        refusal: AuthorityError::Unavailable { class },
                    });
                }
                Err(Failed::Final(
                    report.change_context(AuthorityError::Unavailable { class }),
                ))
            }
        }
    }
}

/// Run `attempt` until it succeeds, fails for good, or `bounds`' attempts are spent, with the
/// declared pause before each further attempt.
pub(super) async fn attempts<T, F, A>(
    bounds: Bounds,
    operation: Operation,
    mut attempt: F,
) -> Result<T, AuthorityError>
where
    F: FnMut() -> A,
    A: Future<Output = core::result::Result<T, Failed>>,
{
    let attempts = bounds.attempts.get();
    let mut made = 0_u32;
    loop {
        nervix_primitives::task::consume_budget().await;
        made = made
            .checked_add(1)
            .verified("the loop ends once the declared number of attempts, a u32, is made");
        let (report, refusal) = match attempt().await {
            Ok(done) => return Ok(done),
            Err(Failed::Final(report)) => return Err(report),
            Err(Failed::Transient { report, refusal }) => (report, refusal),
        };
        if made >= attempts {
            return Err(report
                .change_context(KmsError::Exhausted {
                    operation,
                    attempts,
                })
                .change_context(refusal));
        }
        pause(bounds.retry_delay).await;
    }
}

/// Wait the declared pause before the next attempt.
async fn pause(delay: Duration) {
    nervix_primitives::declare_timer!(
        retry,
        "Pause before trying a Cloud KMS request again after a transient failure",
        setting = "retry_delay_ms" => nervix_primitives::time::sleep(delay)
    )
    .await;
}

/// `message` with the routing header naming `key`.
fn request<M>(
    message: M,
    key: &CryptoKeyName,
    operation: Operation,
) -> core::result::Result<Request<M>, Failed> {
    let mut request = Request::new(message);
    let routing = url::form_urlencoded::Serializer::new(String::new())
        .append_pair("name", key.as_str())
        .finish();
    let metadata_failure = |error| {
        Failed::Final(
            Report::new(error)
                .change_context(KmsError::Metadata { operation })
                .change_context(AuthorityError::Unavailable {
                    class: Unavailability::InvalidMaterial,
                }),
        )
    };
    let routing = MetadataValue::try_from(routing.as_str()).map_err(metadata_failure)?;
    request.metadata_mut().insert(ROUTING_HEADER, routing);
    Ok(request)
}

/// What the service's refusal of a request means.
pub(super) fn refused(status: Status, operation: Operation) -> Failed {
    let code = status.code();
    let report = Report::new(status).change_context(KmsError::Refused { operation, code });
    let class = match code {
        Code::Unavailable
        | Code::DeadlineExceeded
        | Code::ResourceExhausted
        | Code::Internal
        | Code::Aborted
        | Code::Unknown
        | Code::Cancelled => {
            return Failed::Transient {
                report,
                refusal: AuthorityError::Unavailable {
                    class: Unavailability::SourceUnreachable,
                },
            };
        }
        Code::InvalidArgument if operation == Operation::Decrypt => {
            return Failed::Final(report.change_context(AuthorityError::DidNotOpen));
        }
        Code::Unauthenticated | Code::PermissionDenied | Code::FailedPrecondition => {
            Unavailability::AccessDenied
        }
        Code::NotFound => Unavailability::NotConfigured,
        Code::InvalidArgument
        | Code::Ok
        | Code::OutOfRange
        | Code::Unimplemented
        | Code::AlreadyExists
        | Code::DataLoss => Unavailability::InvalidMaterial,
    };
    Failed::Final(report.change_context(AuthorityError::Unavailable { class }))
}

/// What an answer the checks refused means.
pub(super) fn answer_failure(report: Report<AnswerFault>, operation: Operation) -> Failed {
    let fault = *report.current_context();
    let report = report.change_context(KmsError::Answer { operation });
    if fault.is_transient() {
        return Failed::Transient {
            report,
            refusal: AuthorityError::Unverified,
        };
    }
    let refusal = match fault {
        AnswerFault::PlaintextLength { .. } => AuthorityError::DidNotOpen,
        AnswerFault::Protection { .. } => AuthorityError::Unavailable {
            class: Unavailability::InvalidMaterial,
        },
        AnswerFault::Damaged { .. }
        | AnswerFault::MissingChecksum { .. }
        | AnswerFault::Unverified { .. }
        | AnswerFault::ForeignVersion
        | AnswerFault::CiphertextLength { .. } => AuthorityError::Unverified,
    };
    Failed::Final(report.change_context(refusal))
}
