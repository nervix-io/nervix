//! A Google Cloud KMS provider's declaration in the providers configuration: the endpoint it
//! reaches, the project its keys belong to, its credentials, the certificate authorities it trusts
//! beyond the public ones, and the bounds of every request.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The declaration's members, their validation and the typed declaration.
//! - **Depends on.** serde, the maintained `url` implementation and the project rule.
//! - **Must not know.** The service, documents, command lines or runtime policy.
//!
//! Every bound is the operator's: nothing here chooses a deadline, a number of attempts or a pause.

use std::{num::NonZeroU32, path::PathBuf, time::Duration};

use error_stack::{Report, Result};
use serde::Deserialize;
use thiserror::Error;
use url::Url;

use super::names::ProjectId;

/// The metadata server's token endpoint, where a workload on Compute Engine or on GKE with Workload
/// Identity obtains its service account's short-lived access token.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "Google documents the metadata server's token endpoint at this address and path"
    )
)]
const METADATA_TOKEN_URL: &str =
    "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token";

/// The token endpoint's path on a metadata server the declaration names.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "Google documents the metadata server's token endpoint at this path"
    )
)]
const METADATA_TOKEN_PATH: &str = "/computeMetadata/v1/instance/service-accounts/default/token";

/// A member of a declaration a refusal names.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display)]
#[strum(serialize_all = "snake_case")]
pub enum Member {
    Endpoint,
    Project,
    #[strum(serialize = "metadata endpoint")]
    MetadataEndpoint,
    #[strum(serialize = "timeout_ms")]
    Timeout,
    #[strum(serialize = "attempts")]
    Attempts,
}

/// Why a Google Cloud KMS declaration was refused.
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum DeclarationError {
    #[error("its {member} is not valid")]
    Invalid { member: Member },
}

/// Where a short-lived access token is read from.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum TokenSource {
    /// An environment variable holding the token, read when the process started.
    Env(String),
    /// A file holding the token, optionally followed by one line ending.
    File(PathBuf),
}

/// How the provider obtains the access token every request carries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Credentials {
    /// The service account of the workload, from the metadata server's token endpoint: Compute
    /// Engine's attached service account, or GKE's Workload Identity.
    Metadata { token_url: Url },
    /// A short-lived access token the operator obtained, such as by impersonating a service account.
    AccessToken(TokenSource),
}

/// The bounds of every request the provider sends and of the attempts one operation makes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Bounds {
    /// How long one request may take, from dialling to its answer, a token request included.
    pub timeout: Duration,
    /// How many times one operation is tried while its failures are transient.
    pub attempts: NonZeroU32,
    /// How long the provider waits before it tries a failed operation again.
    pub retry_delay: Duration,
}

/// A validated Google Cloud KMS declaration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GoogleCloudKmsDeclaration {
    endpoint: Url,
    project: ProjectId,
    credentials: Credentials,
    ca_file: Option<PathBuf>,
    bounds: Bounds,
}

impl GoogleCloudKmsDeclaration {
    /// The service's gRPC endpoint: an `https` origin.
    #[must_use]
    pub fn endpoint(&self) -> &Url {
        &self.endpoint
    }

    /// The project every key the provider names must belong to.
    #[must_use]
    pub fn project(&self) -> &ProjectId {
        &self.project
    }

    #[must_use]
    pub fn credentials(&self) -> &Credentials {
        &self.credentials
    }

    /// A PEM file of certificate authorities the endpoint's certificate may chain to, beside the
    /// bundled public roots.
    #[must_use]
    pub fn ca_file(&self) -> Option<&PathBuf> {
        self.ca_file.as_ref()
    }

    #[must_use]
    pub fn bounds(&self) -> Bounds {
        self.bounds
    }
}

/// The declaration as the configuration writes it.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RawGoogleCloudKmsProvider {
    endpoint: String,
    project: String,
    credentials: RawCredentials,
    #[serde(default)]
    ca_file: Option<PathBuf>,
    timeout_ms: u64,
    attempts: u32,
    retry_delay_ms: u64,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum RawCredentials {
    Metadata(RawMetadataCredentials),
    AccessToken(TokenSource),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawMetadataCredentials {
    #[serde(default)]
    endpoint: Option<String>,
}

fn invalid(member: Member) -> Report<DeclarationError> {
    Report::new(DeclarationError::Invalid { member })
}

/// Read `text` as an origin of `scheme`: a host, an optional port, and nothing else.
fn origin(text: &str, scheme: &str, member: Member) -> Result<Url, DeclarationError> {
    let url = Url::parse(text)
        .map_err(|error| Report::new(error).change_context(invalid_context(member)))?;
    let bare = url.scheme() == scheme
        && url.has_host()
        && url.username().is_empty()
        && url.password().is_none()
        && url.path() == "/"
        && url.query().is_none()
        && url.fragment().is_none();
    if !bare {
        return Err(invalid(member));
    }
    Ok(url)
}

fn invalid_context(member: Member) -> DeclarationError {
    DeclarationError::Invalid { member }
}

impl RawGoogleCloudKmsProvider {
    pub(crate) fn validate(self) -> Result<GoogleCloudKmsDeclaration, DeclarationError> {
        let endpoint = origin(&self.endpoint, "https", Member::Endpoint)?;
        let project = ProjectId::new(&self.project)
            .map_err(|report| report.change_context(invalid_context(Member::Project)))?;
        let credentials = match self.credentials {
            RawCredentials::Metadata(RawMetadataCredentials { endpoint: None }) => {
                let token_url = Url::parse(METADATA_TOKEN_URL).map_err(|error| {
                    Report::new(error).change_context(invalid_context(Member::MetadataEndpoint))
                })?;
                Credentials::Metadata { token_url }
            }
            RawCredentials::Metadata(RawMetadataCredentials {
                endpoint: Some(endpoint),
            }) => {
                let server = origin(&endpoint, "http", Member::MetadataEndpoint)?;
                let token_url = server.join(METADATA_TOKEN_PATH).map_err(|error| {
                    Report::new(error).change_context(invalid_context(Member::MetadataEndpoint))
                })?;
                Credentials::Metadata { token_url }
            }
            RawCredentials::AccessToken(source) => Credentials::AccessToken(source),
        };
        if self.timeout_ms == 0 {
            return Err(invalid(Member::Timeout));
        }
        let Some(attempts) = NonZeroU32::new(self.attempts) else {
            return Err(invalid(Member::Attempts));
        };
        Ok(GoogleCloudKmsDeclaration {
            endpoint,
            project,
            credentials,
            ca_file: self.ca_file,
            bounds: Bounds {
                timeout: Duration::from_millis(self.timeout_ms),
                attempts,
                retry_delay: Duration::from_millis(self.retry_delay_ms),
            },
        })
    }
}
