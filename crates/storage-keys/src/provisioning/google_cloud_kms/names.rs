//! Cloud KMS resource names: a project, a CryptoKey's full name, and the CryptoKeyVersion names
//! Encrypt answers with.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Validating a project identifier and a CryptoKey's full resource name, reading the
//!   project a key belongs to, and deciding whether a version name names a version of a key.
//! - **Depends on.** The maintained `url` implementation, which segments a name as the relative
//!   path [AIP-122](https://google.aip.dev/122) makes it, and validated names.
//! - **Must not know.** The service, credentials, documents or command lines.
//!
//! A CryptoKey's name is
//! `projects/{project}/locations/{location}/keyRings/{key_ring}/cryptoKeys/{crypto_key}`, and a
//! version's appends `/cryptoKeyVersions/{version}` ([Cloud KMS object
//! hierarchy](https://cloud.google.com/kms/docs/resource-hierarchy)). Each identifier follows the
//! rule Cloud KMS documents for it. A short name, an alias or any other form is refused, so a
//! document always names the whole resource.

use std::fmt;

use error_stack::{Report, Result};
use meticulous::ResultExt as _;
use thiserror::Error;
use url::Url;

use super::super::wrapped::KeyVersion;
use crate::names::{MAX_NAME_BYTES, Name};

/// The collection names of a CryptoKeyVersion's resource name, in order.
const PROJECTS: &str = "projects";
const LOCATIONS: &str = "locations";
const KEY_RINGS: &str = "keyRings";
const CRYPTO_KEYS: &str = "cryptoKeys";
const CRYPTO_KEY_VERSIONS: &str = "cryptoKeyVersions";

/// The most digits of a version's identifier: Cloud KMS numbers a key's versions from 1 within a
/// 64-bit integer.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "a CryptoKeyVersion identifier is a positive 64-bit integer, at most 20 decimal \
                  digits"
    )
)]
const MAX_VERSION_ID_DIGITS: usize = 20;

/// The longest version name: a CryptoKey's name of at most [`MAX_NAME_BYTES`] bytes, then
/// `/cryptoKeyVersions/` and the version's identifier.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "a CryptoKeyVersion's resource name is its CryptoKey's name, which a validated \
                  name bounds, then /cryptoKeyVersions/ and an identifier of at most 20 digits"
    )
)]
pub const MAX_VERSION_NAME_BYTES: usize =
    MAX_NAME_BYTES + 1 + CRYPTO_KEY_VERSIONS.len() + 1 + MAX_VERSION_ID_DIGITS;

/// The longest identifier of a key ring or a CryptoKey.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "Cloud KMS identifiers of key rings and CryptoKeys match [a-zA-Z0-9_-]{1,63}"
    )
)]
const MAX_ID_BYTES: usize = 63;

/// The bounds of a project identifier: 6 to 30 characters.
#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "a Google Cloud project ID has 6 to 30 characters")
)]
const PROJECT_ID_BYTES: std::ops::RangeInclusive<usize> = 6..=30;

/// The base a name is resolved against as a relative path. Its scheme is not a special one, so the
/// parser keeps each segment as written and adds no host.
const BASE: &str = "resource:/";

/// Which part of a resource name a refusal concerns.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display)]
#[strum(serialize_all = "snake_case")]
pub enum Part {
    Project,
    Location,
    KeyRing,
    CryptoKey,
    Version,
}

/// Why text is not the resource name it was read as.
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum ResourceNameError {
    #[error(
        "not a CryptoKey's full resource name, \
         projects/PROJECT/locations/LOCATION/keyRings/KEY_RING/cryptoKeys/KEY"
    )]
    NotACryptoKey,
    #[error(
        "not a version of the CryptoKey, which is that key's name, /cryptoKeyVersions/ and a \
         number"
    )]
    NotAVersion,
    #[error("its {part} identifier does not follow Cloud KMS's rule for it")]
    Identifier { part: Part },
}

/// The segments of `name`, read as the relative path it is, when the path is exactly `name`.
fn segments(name: &str) -> Option<Vec<String>> {
    let base = Url::parse(BASE).assured("the base is a valid URL of a non-special scheme");
    let Ok(resolved) = base.join(name) else {
        return None;
    };
    // A name the parser resolved to another scheme, a host, a query or a fragment, or had to
    // normalize, such as through a dot segment or an escape, is not one Cloud KMS issues.
    if resolved.scheme() != base.scheme()
        || resolved.has_host()
        || resolved.query().is_some()
        || resolved.fragment().is_some()
        || resolved.path().strip_prefix('/') != Some(name)
    {
        return None;
    }
    let segments = resolved.path_segments()?;
    Some(segments.map(str::to_owned).collect())
}

/// Whether `id` is a key ring's or a CryptoKey's identifier: 1 to 63 letters, digits, `_` or `-`.
fn is_resource_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= MAX_ID_BYTES
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
}

/// Whether `location` is a Cloud KMS location: lowercase letters, digits and `-`, starting with a
/// letter and not ending with `-`, such as `global`, `us` or `europe-west3`.
fn is_location(location: &str) -> bool {
    let bytes = location.as_bytes();
    let (Some(first), Some(last)) = (bytes.first(), bytes.last()) else {
        return false;
    };
    location.len() <= MAX_ID_BYTES
        && first.is_ascii_lowercase()
        && *last != b'-'
        && bytes
            .iter()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || *byte == b'-')
}

/// Whether `id` is a version's identifier: a positive decimal integer of at most 20 digits, with
/// no leading zero.
fn is_version_id(id: &str) -> bool {
    let bytes = id.as_bytes();
    let Some(first) = bytes.first() else {
        return false;
    };
    bytes.len() <= MAX_VERSION_ID_DIGITS && *first != b'0' && bytes.iter().all(u8::is_ascii_digit)
}

/// A Google Cloud project's identifier: 6 to 30 lowercase letters, digits and `-`, starting with a
/// letter and not ending with `-`.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct ProjectId(Box<str>);

impl ProjectId {
    pub fn new(text: &str) -> Result<Self, ResourceNameError> {
        let bytes = text.as_bytes();
        let (Some(first), Some(last)) = (bytes.first(), bytes.last()) else {
            return Err(Report::new(ResourceNameError::Identifier {
                part: Part::Project,
            }));
        };
        let valid = PROJECT_ID_BYTES.contains(&bytes.len())
            && first.is_ascii_lowercase()
            && *last != b'-'
            && bytes
                .iter()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || *byte == b'-');
        if !valid {
            return Err(Report::new(ResourceNameError::Identifier {
                part: Part::Project,
            }));
        }
        Ok(Self(Box::from(text)))
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for ProjectId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&*self.0, formatter)
    }
}

impl fmt::Display for ProjectId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// A Cloud KMS CryptoKey's full resource name, and the project it belongs to.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct CryptoKeyName {
    name: Name,
    project: ProjectId,
}

impl CryptoKeyName {
    /// Read `name` as a CryptoKey's full resource name.
    pub fn new(name: Name) -> Result<Self, ResourceNameError> {
        let Some(segments) = segments(name.as_str()) else {
            return Err(Report::new(ResourceNameError::NotACryptoKey));
        };
        let [
            projects,
            project,
            locations,
            location,
            key_rings,
            key_ring,
            crypto_keys,
            crypto_key,
        ] = segments.as_slice()
        else {
            return Err(Report::new(ResourceNameError::NotACryptoKey));
        };
        if projects != PROJECTS
            || locations != LOCATIONS
            || key_rings != KEY_RINGS
            || crypto_keys != CRYPTO_KEYS
        {
            return Err(Report::new(ResourceNameError::NotACryptoKey));
        }
        let project = ProjectId::new(project)?;
        if !is_location(location) {
            return Err(Report::new(ResourceNameError::Identifier {
                part: Part::Location,
            }));
        }
        if !is_resource_id(key_ring) {
            return Err(Report::new(ResourceNameError::Identifier {
                part: Part::KeyRing,
            }));
        }
        if !is_resource_id(crypto_key) {
            return Err(Report::new(ResourceNameError::Identifier {
                part: Part::CryptoKey,
            }));
        }
        Ok(Self { name, project })
    }

    /// The name, as a document and a provider's key reference write it.
    #[must_use]
    pub fn as_name(&self) -> &Name {
        &self.name
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        self.name.as_str()
    }

    /// The project the key belongs to.
    #[must_use]
    pub fn project(&self) -> &ProjectId {
        &self.project
    }

    /// Read `text` as the name of one of this key's versions, as Encrypt answers with it.
    pub fn version(&self, text: &str) -> Result<KeyVersion, ResourceNameError> {
        let Some(own) = segments(self.name.as_str()) else {
            return Err(Report::new(ResourceNameError::NotACryptoKey));
        };
        let Some(written) = segments(text) else {
            return Err(Report::new(ResourceNameError::NotAVersion));
        };
        let [key @ .., collection, id] = written.as_slice() else {
            return Err(Report::new(ResourceNameError::NotAVersion));
        };
        if key != own.as_slice() || collection != CRYPTO_KEY_VERSIONS {
            return Err(Report::new(ResourceNameError::NotAVersion));
        }
        if !is_version_id(id) {
            return Err(Report::new(ResourceNameError::Identifier {
                part: Part::Version,
            }));
        }
        KeyVersion::new(text).map_err(|report| {
            report.change_context(ResourceNameError::Identifier {
                part: Part::Version,
            })
        })
    }
}

impl fmt::Debug for CryptoKeyName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self.name.as_str(), formatter)
    }
}

impl fmt::Display for CryptoKeyName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.name.as_str())
    }
}
