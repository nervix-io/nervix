//! Replicas that keep an older list of a parametrizer partition's branches, for recovery scenarios.
//!
//! Layer: test harness, outside the product layer order.
//!
//! - **Owns.** Whether every node refuses a newer list of branches of a parametrizer partition it
//!   replicates, while it takes every other checkpoint.
//! - **Depends on.** The fault harness's shared state.
//! - **Must not know.** How a partition saves and offers its list, or what a promoted replica does
//!   with the list it holds.

use nervix_primitives::sync::atomic::Ordering;

use super::FaultInjection;

impl FaultInjection {
    /// From now on every replica of a parametrizer partition keeps the list of branches it holds,
    /// as a replica does that the owner's newest list has not reached when the owner is lost.
    pub fn keep_replicated_branch_lists(&self) {
        self.inner
            .replicated_branch_lists_kept
            .store(true, Ordering::Release);
    }

    pub(crate) fn replicated_branch_lists_are_kept(&self) -> bool {
        self.inner
            .replicated_branch_lists_kept
            .load(Ordering::Acquire)
    }
}
