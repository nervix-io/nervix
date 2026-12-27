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

use nervix_models::CredentialRevision;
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
    let Ok(value) = value.to_str() else {
        return Err(Status::invalid_argument(
            "the credential revision is invalid",
        ));
    };
    let Ok(revision) = value.parse() else {
        return Err(Status::invalid_argument(
            "the credential revision is invalid",
        ));
    };
    Ok(Some(CredentialRevision::at_revision(revision)))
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
