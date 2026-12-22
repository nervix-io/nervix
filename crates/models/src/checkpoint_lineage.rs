//! Raft-ordered history of a replicated runtime checkpoint.
//!
//! Layer: vocabulary.
//! - **Owns.** The committed boundary between two runs of a checkpoint owner.
//! - **Depends on.** Raft log indexes.
//! - **Must not know.** Checkpoint storage, transfer or admission decisions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "names the committed checkpoint history")
)]

use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};

/// The Raft log index of the later of the unit's committed owner choice and its owner's admitted
/// run. Revisions are compared only inside one line. A different owner or a restarted owner takes
/// a later line even when its first checkpoint has a smaller local revision.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    Serialize,
    Deserialize,
)]
pub struct CheckpointLineage(pub u64);

impl CheckpointLineage {
    pub const fn new(raft_index: u64) -> Self {
        Self(raft_index)
    }

    pub const fn raft_index(self) -> u64 {
        self.0
    }
}

/// A checkpoint's total order: first the committed history, then its local revision.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    Serialize,
    Deserialize,
)]
pub struct CheckpointRevision {
    pub lineage: CheckpointLineage,
    pub lsm: u64,
}

impl CheckpointRevision {
    pub const fn new(lineage: CheckpointLineage, lsm: u64) -> Self {
        Self { lineage, lsm }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn later_committed_owner_run_precedes_local_revision() {
        let former = CheckpointRevision::new(CheckpointLineage::new(10), 50);
        let current = CheckpointRevision::new(CheckpointLineage::new(11), 1);
        assert!(current > former);
        assert!(CheckpointRevision::new(current.lineage, 2) > current);
    }
}
