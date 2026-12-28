//! Credential identity at an authenticated gRPC call boundary.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The credential revision metadata and the status for a superseded credential.
//! - **Depends on.** gRPC metadata and the credential revision value.
//! - **Must not know.** How passwords are verified or what a client retries.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns authenticated gRPC metadata")
)]

use std::error::Error;

use nervix_models::CredentialRevision;
use nervix_primitives::sync::StdArc;
use tonic::{
    Status,
    metadata::{MetadataMap, MetadataValue},
};

use crate::{AUTHENTICATION_REVOKED, AUTHENTICATION_STATUS_HEADER, CREDENTIAL_REVISION_HEADER};

/// The server announces what authenticated the call. A client continuing an authenticated
/// session sends the same value with the new call before it resumes work.
pub fn write(metadata: &mut MetadataMap, revision: CredentialRevision) {
    metadata.insert(CREDENTIAL_REVISION_HEADER, revision.revision().into());
}

/// Initial calls do not send an expected revision. An opened session always announces one.
pub fn read(metadata: &MetadataMap) -> Result<Option<CredentialRevision>, Status> {
    let Some(value) = metadata.get(CREDENTIAL_REVISION_HEADER) else {
        return Ok(None);
    };
    let value = value.to_str().map_err(invalid_revision)?;
    let revision = value.parse().map_err(invalid_revision)?;
    Ok(Some(CredentialRevision::at_revision(revision)))
}

fn invalid_revision(cause: impl Error + Send + Sync + 'static) -> Status {
    let mut status = Status::invalid_argument("the credential revision is invalid");
    status.set_source(StdArc::new(cause));
    status
}

/// The generic refusal of a superseded credential. The status says nothing about the change.
pub fn revoked() -> Status {
    let mut status = Status::unauthenticated("authentication has ended. Sign in again.");
    status.metadata_mut().insert(
        AUTHENTICATION_STATUS_HEADER,
        MetadataValue::from_static(AUTHENTICATION_REVOKED),
    );
    status
}

/// A call under a superseded credential may already have admitted work before ending.
pub fn is_revoked(status: &Status) -> bool {
    status.code() == tonic::Code::Unauthenticated
        && status
            .metadata()
            .get(AUTHENTICATION_STATUS_HEADER)
            .is_some_and(|value| value == AUTHENTICATION_REVOKED)
}

#[cfg(test)]
mod tests {
    use std::num::ParseIntError;

    use super::*;

    #[test]
    fn malformed_revision_preserves_the_local_parse_failure() {
        let mut metadata = MetadataMap::new();
        metadata.insert(
            CREDENTIAL_REVISION_HEADER,
            MetadataValue::from_static("18446744073709551616"),
        );
        let Err(status) = read(&metadata) else {
            panic!("a credential revision greater than u64::MAX cannot be read");
        };
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert_eq!(status.message(), "the credential revision is invalid");
        assert!(
            status
                .source()
                .is_some_and(|source| source.is::<ParseIntError>())
        );
    }
}
