//! The access token every Cloud KMS request carries: the workload's own, from the metadata server,
//! or a short-lived one the operator supplies.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Obtaining, renewing and presenting the token, and classifying why none was had.
//! - **Depends on.** The maintained `yup-oauth2` Google authentication on a hyper client that dials
//!   through the governed resolver, the maintained `headers` implementation of the bearer
//!   credential, and the bounded reads of secret sources.
//! - **Must not know.** Keys, documents, command lines or runtime policy.
//!
//! The metadata server is plain HTTP by Google's design and is reached through the resolver like
//! any other host. `yup-oauth2` keeps the token it obtained and asks again once it expires. A
//! token is never printed, logged or written; every copy this module makes is cleared when it is
//! dropped.

use std::{fmt, time::Duration};

use error_stack::{Report, Result};
use headers::{Authorization, Header as _, authorization::Bearer};
use hyper_util::{
    client::legacy::{Client, connect::HttpConnector},
    rt::TokioExecutor,
};
use nervix_dns::DnsResolver;
use thiserror::Error;
use yup_oauth2::{
    ApplicationDefaultCredentialsAuthenticator, ApplicationDefaultCredentialsFlowOpts,
    CustomHyperClientBuilder, HyperClientBuilder as _,
    authenticator::{ApplicationDefaultCredentialsTypes, Authenticator},
};
use zeroize::{Zeroize as _, Zeroizing};

use super::declaration::{Credentials, TokenSource};
use crate::{
    provider::Unavailability,
    secrets::{DocumentRead, read_document_file},
};

/// The OAuth 2.0 scope Cloud KMS's Encrypt and Decrypt are authorized under.
#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "Google names this scope for every Cloud KMS method")
)]
const CLOUD_KMS_SCOPE: &str = "https://www.googleapis.com/auth/cloudkms";

/// The most bytes read from an access token's file: Google's longest access token, one line ending,
/// and one byte more to tell a longer file apart.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "Google documents access tokens of up to 2048 bytes; a file may add one CRLF"
    )
)]
const MAX_TOKEN_FILE_BYTES: u64 = 2048 + 2;

/// Why no access token was had.
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum CredentialError {
    #[error("the access token cannot be read: {class}")]
    Unreadable { class: Unavailability },
    #[error("the access token is not a bearer token")]
    NotAToken,
    #[error(
        "the metadata server's credentials are declared, but GOOGLE_APPLICATION_CREDENTIALS names \
         a service account key, which a provider never uses"
    )]
    ServiceAccountKey,
    #[error("the metadata server could not be reached")]
    Unreachable,
    #[error("the metadata server refused a token")]
    Refused,
    #[error("the metadata server's answer holds no access token")]
    Malformed,
}

impl CredentialError {
    /// What the failure makes of the key's availability.
    pub(super) fn class(self) -> Unavailability {
        match self {
            Self::Unreadable { class } => class,
            Self::NotAToken | Self::Malformed => Unavailability::InvalidMaterial,
            Self::ServiceAccountKey | Self::Refused => Unavailability::AccessDenied,
            Self::Unreachable => Unavailability::SourceUnreachable,
        }
    }

    /// Whether trying again could obtain a token.
    pub(super) fn is_transient(self) -> bool {
        matches!(self, Self::Unreachable)
    }
}

/// The bearer credential one request carries, as its `authorization` value.
pub(super) struct BearerValue(Zeroizing<String>);

impl BearerValue {
    fn of(token: &str) -> Result<Self, CredentialError> {
        // The header's syntax admits an empty value and spaces, neither of which a token holds.
        if token.is_empty() || token.contains(char::is_whitespace) {
            return Err(Report::new(CredentialError::NotAToken));
        }
        let Ok(credential) = Authorization::<Bearer>::bearer(token) else {
            return Err(Report::new(CredentialError::NotAToken));
        };
        let mut values = Vec::new();
        credential.encode(&mut values);
        let Some(value) = values.first() else {
            return Err(Report::new(CredentialError::NotAToken));
        };
        let Ok(text) = value.to_str() else {
            return Err(Report::new(CredentialError::NotAToken));
        };
        Ok(Self(Zeroizing::new(text.to_owned())))
    }

    pub(super) fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for BearerValue {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("BearerValue(redacted)")
    }
}

/// Where the provider's tokens come from.
pub(super) enum Tokens {
    /// A short-lived token the operator supplied, read once.
    Supplied(BearerValue),
    /// The workload's own service account, from the metadata server, renewed when it expires.
    Metadata(Authenticator<HttpConnector<DnsResolver>>),
}

impl fmt::Debug for Tokens {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Supplied(_) => formatter.write_str("Tokens::Supplied(redacted)"),
            Self::Metadata(_) => formatter.write_str("Tokens::Metadata"),
        }
    }
}

/// Read the supplied token `source` holds, clearing every intermediate buffer.
async fn supplied(source: &TokenSource) -> Result<BearerValue, CredentialError> {
    match source {
        TokenSource::Env(name) => {
            let Some(value) = std::env::var_os(name) else {
                return Err(Report::new(CredentialError::Unreadable {
                    class: Unavailability::SourceUnreachable,
                })
                .attach_printable(format!("environment variable {name} is unset")));
            };
            let mut value = value.into_encoded_bytes();
            let token = token_text(&value);
            value.zeroize();
            token
        }
        TokenSource::File(path) => {
            let read = match read_document_file(path, MAX_TOKEN_FILE_BYTES).await {
                Ok(read) => read,
                Err(report) => {
                    let class = *report.current_context();
                    return Err(report.change_context(CredentialError::Unreadable { class }));
                }
            };
            match read {
                DocumentRead::Read(bytes) => token_text(without_line_ending(&bytes)),
                DocumentRead::TooLarge { .. } => Err(Report::new(CredentialError::Unreadable {
                    class: Unavailability::InvalidMaterial,
                })),
            }
        }
    }
}

/// Strip one trailing line ending a shell or an editor adds.
fn without_line_ending(text: &[u8]) -> &[u8] {
    if let Some(stripped) = text.strip_suffix(b"\r\n") {
        return stripped;
    }
    if let Some(stripped) = text.strip_suffix(b"\n") {
        return stripped;
    }
    text
}

fn token_text(bytes: &[u8]) -> Result<BearerValue, CredentialError> {
    // A UTF-8 failure names only a byte position, never the token's text.
    let text = std::str::from_utf8(bytes)
        .map_err(|error| Report::new(error).change_context(CredentialError::NotAToken))?;
    BearerValue::of(text)
}

impl Tokens {
    /// Prepare the tokens `credentials` names, each request to a token endpoint bounded by
    /// `timeout` and dialled through `dns`.
    pub(super) async fn open(
        credentials: &Credentials,
        dns: &DnsResolver,
        timeout: Duration,
    ) -> Result<Self, CredentialError> {
        match credentials {
            Credentials::AccessToken(source) => Ok(Self::Supplied(supplied(source).await?)),
            Credentials::Metadata { token_url } => {
                let mut connector = HttpConnector::new_with_resolver(dns.clone());
                connector.set_connect_timeout(Some(timeout));
                let client = Client::builder(TokioExecutor::new()).build::<_, String>(connector);
                let client = CustomHyperClientBuilder::from(client).with_timeout(timeout);
                let options = ApplicationDefaultCredentialsFlowOpts {
                    metadata_url: Some(token_url.to_string()),
                };
                let builder =
                    match ApplicationDefaultCredentialsAuthenticator::with_client(options, client)
                        .await
                    {
                        ApplicationDefaultCredentialsTypes::InstanceMetadata(builder) => builder,
                        ApplicationDefaultCredentialsTypes::ServiceAccount(_) => {
                            return Err(Report::new(CredentialError::ServiceAccountKey));
                        }
                    };
                let authenticator = builder.build().await.map_err(|error| {
                    Report::new(error).change_context(CredentialError::Unreachable)
                })?;
                Ok(Self::Metadata(authenticator))
            }
        }
    }

    /// The bearer credential the next request carries.
    pub(super) async fn bearer(&self) -> Result<BearerValue, CredentialError> {
        match self {
            Self::Supplied(value) => Ok(BearerValue(value.0.clone())),
            Self::Metadata(authenticator) => {
                let token = match authenticator.token(&[CLOUD_KMS_SCOPE]).await {
                    Ok(token) => token,
                    Err(error) => {
                        let failure = failure(&error);
                        return Err(Report::new(error).change_context(failure));
                    }
                };
                let Some(text) = token.token() else {
                    return Err(Report::new(CredentialError::Malformed));
                };
                BearerValue::of(text)
            }
        }
    }
}

/// What a failed token request means.
fn failure(error: &yup_oauth2::Error) -> CredentialError {
    match error {
        yup_oauth2::Error::HttpError(_)
        | yup_oauth2::Error::HttpClientError(_)
        | yup_oauth2::Error::LowLevelError(_) => CredentialError::Unreachable,
        yup_oauth2::Error::AuthError(_) => CredentialError::Refused,
        yup_oauth2::Error::JSONError(_)
        | yup_oauth2::Error::MissingAccessToken
        | yup_oauth2::Error::UserError(_)
        | yup_oauth2::Error::StorageError(_)
        | yup_oauth2::Error::CredentialSourceError(_) => CredentialError::Malformed,
    }
}

#[cfg(all(test, not(feature = "shuttle")))]
mod tests {
    use meticulous::ResultExt as _;

    use super::*;

    #[test]
    fn a_bearer_value_is_the_typed_credential_and_never_debugs_its_token() {
        let value = BearerValue::of("ya29.a0Af-token_value~1+/=").assured("a bearer token");
        assert_eq!(value.as_str(), "Bearer ya29.a0Af-token_value~1+/=");
        assert_eq!(format!("{value:?}"), "BearerValue(redacted)");
    }

    #[test]
    fn text_that_is_no_bearer_token_is_refused() {
        for text in ["", "two words", "line\nbreak"] {
            let refused = BearerValue::of(text).map_err(|report| *report.current_context());
            assert_eq!(refused.err(), Some(CredentialError::NotAToken), "{text:?}");
        }
    }

    #[test]
    fn a_token_file_may_end_with_one_line_ending() {
        assert_eq!(without_line_ending(b"token\r\n"), b"token");
        assert_eq!(without_line_ending(b"token\n"), b"token");
        assert_eq!(without_line_ending(b"token\n\n"), b"token\n");
        assert_eq!(without_line_ending(b"token"), b"token");
    }
}
