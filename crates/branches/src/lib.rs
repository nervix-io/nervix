//! Branch lifetimes for the parametrizer partition that owns them.
//!
//! Layer: data plane.
//!
//! - **Owns.** Branch identity, incarnation assignment, activity order, TTL expiry and LRU
//!   eviction, when a branch has been idle for its TTL and when a draining one is drained, and the
//!   rule by which the state a branch keeps under its key follows the incarnations of that key.
//! - **Depends on.** Vocabulary timestamps and indexed collections.
//! - **Must not know.** What a branch holds, relays, processors, payloads, metrics,
//!   persistence, Plexus, or control-plane transactions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

mod expiry;
mod lifetime;
mod registry;

pub use expiry::{
    DrainingBranch, NodeRounds, NodeWork, QuietBranch, decide_draining_branch, decide_quiet_branch,
};
pub use lifetime::{BranchLifetime, PublishedLifetime, StateOpening, StateRemoval};
pub use registry::{BranchRegistry, BranchSnapshotEntry, GetOrCreateBranch};
