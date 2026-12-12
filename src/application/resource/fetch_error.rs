//! Reasons a node cannot receive a published resource archive.
//!
//! Layer: control plane.
//! Owns: the typed failure causes of an archive fetch.
//! Depends on: resource and node identities.
//! Must not know: retry policy, consensus status, or installation decisions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "reports control plane resource fetch failures"
    )
)]

use nervix_models::{ClusterNodeIdentity, ResourceId};
use thiserror::Error;

#[derive(Debug, Error)]
pub(super) enum ResourceFetchError {
    #[error("resource '{}@{}' archive exceeds the configured limit", .id.identifier, .id.version)]
    ArchiveQuota { id: ResourceId },
    #[cfg(feature = "testing")]
    #[error("injected resource fetch failure for '{}@{}'", .id.identifier, .id.version)]
    Injected { id: ResourceId },
    #[error("resource '{}@{}' fetch request to node '{node}' failed", .id.identifier, .id.version)]
    Request {
        id: ResourceId,
        node: ClusterNodeIdentity,
    },
    #[error("resource archive size mismatch: expected {expected}, source declared {actual}")]
    SourceSize { expected: u64, actual: u64 },
    #[error("failed to create temporary resource archive")]
    Stage,
    #[error("resource fetch failed")]
    Read,
    #[error("resource chunk length is invalid")]
    ChunkLength,
    #[error("resource archive offset overflowed")]
    OffsetOverflow,
    #[error("resource archive size exceeds published size {published}")]
    ExceedsPublishedSize { published: u64 },
    #[error("failed to write temporary resource archive")]
    Write,
    #[error("resource archive size mismatch: expected {expected}, received {received}")]
    Incomplete { expected: u64, received: u64 },
    #[error("failed to flush temporary resource archive")]
    Finish,
    #[error("resource archive staging size mismatch: received {received}, wrote {written}")]
    StagingSize { received: u64, written: u64 },
}
