//! Branch lifetimes for the parametrizer partition that owns them.
//!
//! Layer: data plane.
//!
//! - **Owns.** Branch identity, incarnation assignment, activity order, TTL expiry and LRU
//!   eviction, when a branch has been idle for its TTL and when a draining one is drained, the rule
//!   by which the state a branch keeps under its key follows the incarnations of that key, and the
//!   rule by which a change of that state reaches it once while the key moves between units.
//! - **Depends on.** Vocabulary timestamps, unit and start identities, and indexed collections.
//! - **Must not know.** What a branch holds, relays, processors, payloads, metrics,
//!   persistence, Plexus, or control-plane transactions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

mod expiry;
mod lifetime;
mod moved_key;
mod registry;

pub use expiry::{
    DrainingBranch, NodeRounds, NodeWork, QuietBranch, decide_draining_branch, decide_quiet_branch,
};
pub use lifetime::{
    BranchLifetime, EpochLifetimes, PublishedLifetime, StateOpening, StateRemoval,
    inherited_copy_standing,
};
pub use moved_key::{
    ClaimOrigin, HolderCopy, KeyHold, KeyStep, KeyVisits, StateOrigin, VisitedInHolder,
};
pub use registry::{BranchRegistry, BranchSnapshotEntry, GetOrCreateBranch};
