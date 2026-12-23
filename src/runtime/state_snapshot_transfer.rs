//! The internode operations one sealed runtime snapshot is described and transferred by.
//!
//! Layer: control plane.
//!
//! - **Owns.** The request and response shapes that describe a sealed generation and open a
//!   bounded stream of its bytes.
//! - **Depends on.** The placement vocabulary and the authenticated interconnect request contract.
//! - **Must not know.** Where a snapshot is stored, what it contains, or how a receiver installs
//!   it.
//!
//! Describing and transferring are separate operations on purpose. A requester that already holds
//! the current generation learns so from the description alone, and the owner neither scans its
//! state nor encodes anything for it. Only a requester that needs bytes opens the bulk stream, and
//! that stream carries no application framing beside the sealed container itself.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use nervix_interconnect::{
    InterconnectRequest, InterconnectStreamRequest, PoolClass, RemoteOperationFailure,
    RequestSubquota, StatePlacementEnvelope,
};
use rkyv::{Archive, Deserialize, Serialize};

/// Ask the node that owns a runtime state to seal a generation newer than `after_revision`.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub(crate) struct DescribeStateSnapshot {
    pub(crate) placement: StatePlacementEnvelope,
    pub(crate) after_revision: Option<nervix_models::CheckpointRevision>,
}

impl InterconnectRequest for DescribeStateSnapshot {
    type Response = Result<DescribedStateSnapshot, RemoteOperationFailure>;

    const NAME: &'static str = "describe_state_snapshot";
    const CLASS: PoolClass = PoolClass::Commands;
}

/// What the owner sealed when the request succeeded.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) enum DescribedStateSnapshot {
    /// The requester already holds the owner's current revision. Nothing was scanned or encoded.
    Current,
    /// A generation is sealed and its bytes are ready to be fetched.
    Sealed(SealedSnapshotEnvelope),
}

/// Everything a receiver checks a transfer against before it accepts one byte of it.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct SealedSnapshotEnvelope {
    pub(in crate::runtime) length: u64,
    pub(in crate::runtime) digest: [u8; 32],
    pub(in crate::runtime) lineage: nervix_models::CheckpointLineage,
    pub(in crate::runtime) revision: u64,
    pub(in crate::runtime) fence: u64,
    pub(in crate::runtime) branch_generation: u64,
}

impl SealedSnapshotEnvelope {
    pub(in crate::runtime) fn checkpoint_revision(self) -> nervix_models::CheckpointRevision {
        nervix_models::CheckpointRevision::new(self.lineage, self.revision)
    }
}

/// Open a bounded stream of one sealed generation's bytes.
///
/// The revision names the exact generation the requester was described; an owner that has moved on
/// refuses rather than substituting a different one.
#[derive(Debug, Clone, Archive, Serialize, Deserialize, PartialEq)]
pub(crate) struct FetchStateSnapshot {
    pub(in crate::runtime) placement: StatePlacementEnvelope,
    pub(in crate::runtime) revision: nervix_models::CheckpointRevision,
}

impl InterconnectStreamRequest for FetchStateSnapshot {
    const NAME: &'static str = "fetch_state_snapshot";
    const CLASS: PoolClass = PoolClass::Bulk;
    const SUBQUOTA: RequestSubquota = RequestSubquota::Snapshot;
}
