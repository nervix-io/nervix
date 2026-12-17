//! Branch lifetimes for the parametrizer partition that owns them.
//!
//! Layer: data plane.
//!
//! - **Owns.** Branch identity, incarnation assignment, activity order, TTL expiry and LRU
//!   eviction.
//! - **Depends on.** Vocabulary timestamps and indexed collections.
//! - **Must not know.** What a branch holds, relays, processors, payloads, metrics,
//!   persistence, Plexus, or control-plane transactions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

mod registry;

pub use registry::{BranchRegistry, BranchSnapshotEntry, GetOrCreateBranch};
