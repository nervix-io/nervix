//! An `aws_kms` provider's declaration: the region and account its keys belong to, the profile whose
//! credentials it uses, the endpoint and trust its requests take, the bound of each request, and
//! its keys by name, each with the key ID AWS KMS resolves.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Each member's form and its validation, and the declaration's typed values.
//! - **Depends on.** Validated names and the maintained URL parser.
//! - **Must not know.** The SDK, credentials, documents, command lines or runtime policy.
//!
//! A declaration holds no secret: the credentials stay where the AWS SDK's default chain finds them,
//! and the declaration names at most the profile they belong to.

use std::{collections::BTreeMap, fmt, path::PathBuf, time::Duration};

use error_stack::{Report, Result};
use thiserror::Error;
use url::Url;

use crate::names::Name;

/// The longest key ID a declaration names, in bytes, which AWS KMS takes as a key ARN, an alias
/// name or ARN, or a key ID.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "AWS KMS's API reference bounds every KeyId parameter at 2048 characters"
    )
)]
pub const MAX_KEY_ID_BYTES: usize = 2048;

/// The longest region code a declaration names, in bytes.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "an AWS region code is one DNS label of the regional endpoint's host, which RFC \
                  1035 bounds at 63 octets"
    )
)]
const MAX_REGION_BYTES: usize = 63;

/// Which member of a declaration a refusal concerns.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display, strum::AsRefStr)]
#[strum(serialize_all = "snake_case")]
pub enum AwsKmsMember {
    Region,
    Account,
    Profile,
    Endpoint,
    Trust,
    TimeoutMs,
    KeyId,
}

/// Why a member's value is not one a declaration can hold.
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum AwsKmsMemberError {
    #[error(
        "a region is 1 to {MAX_REGION_BYTES} lowercase letters, digits and hyphens, beginning \
         with a letter and ending with a letter or digit"
    )]
    Region,
    #[error("an account is the 12 digits of an AWS account ID")]
    Account,
    #[error("a profile is named like a provider: 1 to 255 bytes without control characters")]
    Profile,
    #[error(
        "an endpoint is an https URL of a host and an optional port, with no credentials, path, \
         query or fragment"
    )]
    Endpoint,
    #[error("a trust names the non-empty path of a CA file")]
    Trust,
    #[error("a timeout is a positive number of milliseconds")]
    TimeoutMs,
    #[error("a key ID is 1 to {MAX_KEY_ID_BYTES} visible ASCII characters")]
    KeyId,
}

/// An AWS region code, such as `eu-central-1`: the region requests are signed for and whose
/// endpoint they reach unless the declaration names one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AwsRegion(String);

impl AwsRegion {
    pub fn new(text: &str) -> Result<Self, AwsKmsMemberError> {
        let bytes = text.as_bytes();
        let (Some(first), Some(last)) = (bytes.first(), bytes.last()) else {
            return Err(Report::new(AwsKmsMemberError::Region));
        };
        let allowed =
            |byte: &u8| byte.is_ascii_lowercase() || byte.is_ascii_digit() || *byte == b'-';
        if bytes.len() > MAX_REGION_BYTES
            || !first.is_ascii_lowercase()
            || !(last.is_ascii_lowercase() || last.is_ascii_digit())
            || !bytes.iter().all(allowed)
        {
            return Err(Report::new(AwsKmsMemberError::Region));
        }
        Ok(Self(text.to_owned()))
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for AwsRegion {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// The 12-digit ID of the AWS account every key of the provider must belong to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AwsAccount(String);

impl AwsAccount {
    pub fn new(text: &str) -> Result<Self, AwsKmsMemberError> {
        if text.len() != 12 || !text.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(Report::new(AwsKmsMemberError::Account));
        }
        Ok(Self(text.to_owned()))
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for AwsAccount {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// The HTTPS endpoint every request of the provider reaches in place of its region's standard
/// endpoint: a FIPS endpoint, a VPC endpoint, or a test service.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AwsEndpoint(Url);

impl AwsEndpoint {
    pub fn new(text: &str) -> Result<Self, AwsKmsMemberError> {
        let url = Url::parse(text)
            .map_err(|error| Report::new(error).change_context(AwsKmsMemberError::Endpoint))?;
        let bare = url.scheme() == "https"
            && url.host().is_some()
            && url.username().is_empty()
            && url.password().is_none()
            && url.path() == "/"
            && url.query().is_none()
            && url.fragment().is_none();
        if !bare {
            return Err(Report::new(AwsKmsMemberError::Endpoint));
        }
        Ok(Self(url))
    }

    /// The endpoint as the SDK takes it: its scheme, host and port, without the path the URL
    /// parser writes.
    #[must_use]
    pub fn origin(&self) -> String {
        self.0.origin().ascii_serialization()
    }
}

impl fmt::Display for AwsEndpoint {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.origin())
    }
}

/// A key as the declaration names it to AWS KMS: a key ARN, an alias name or ARN, or a key ID.
/// AWS KMS resolves it to the key ARN a document records.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AwsKeyId(String);

impl AwsKeyId {
    pub fn new(text: &str) -> Result<Self, AwsKmsMemberError> {
        if text.is_empty()
            || text.len() > MAX_KEY_ID_BYTES
            || !text.bytes().all(|byte| byte.is_ascii_graphic())
        {
            return Err(Report::new(AwsKmsMemberError::KeyId));
        }
        Ok(Self(text.to_owned()))
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// The certificate authorities a provider's connections trust.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AwsTrust {
    /// The platform's native roots, as the AWS SDK's own default client trusts.
    Platform,
    /// The PEM certificates of one file alone.
    CaFile(PathBuf),
}

/// One `aws_kms` provider's validated declaration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AwsKmsProvider {
    pub(crate) region: AwsRegion,
    pub(crate) account: AwsAccount,
    pub(crate) profile: Option<Name>,
    pub(crate) endpoint: Option<AwsEndpoint>,
    pub(crate) trust: AwsTrust,
    pub(crate) timeout: Option<Duration>,
    pub(crate) keys: BTreeMap<Name, AwsKeyId>,
}

impl AwsKmsProvider {
    #[must_use]
    pub fn region(&self) -> &AwsRegion {
        &self.region
    }

    #[must_use]
    pub fn account(&self) -> &AwsAccount {
        &self.account
    }

    #[must_use]
    pub fn profile(&self) -> Option<&Name> {
        self.profile.as_ref()
    }

    #[must_use]
    pub fn endpoint(&self) -> Option<&AwsEndpoint> {
        self.endpoint.as_ref()
    }

    #[must_use]
    pub fn trust(&self) -> &AwsTrust {
        &self.trust
    }

    /// What bounds each request of the provider, its lookup and connection included, when the
    /// declaration sets `timeout_ms`.
    #[must_use]
    pub fn timeout(&self) -> Option<Duration> {
        self.timeout
    }

    #[must_use]
    pub fn keys(&self) -> &BTreeMap<Name, AwsKeyId> {
        &self.keys
    }
}
