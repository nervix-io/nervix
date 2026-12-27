//! Nodes that keep an older list of a parametrizer partition's branches, for recovery scenarios.
//!
//! Layer: test harness, outside the product layer order.
//!
//! - **Owns.** Whether every node refuses a newer list of branches of a parametrizer partition it
//!   replicates, while it takes every other checkpoint, and whether every node refuses what a
//!   partition's owner tells it about the list it follows.
//! - **Depends on.** The fault harness's shared state.
//! - **Must not know.** How a partition saves and offers its list, what a promoted replica does with
//!   the list it holds, or who goes by the list a node follows.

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

    /// From now on every node goes on with the list of branches it has of a partition that another
    /// node owns, however often the owner tells it about the present one, until
    /// [`Self::take_branch_news_again`].
    pub fn refuse_branch_news(&self) {
        self.inner
            .branch_news_refused
            .store(true, Ordering::Release);
    }

    /// Every node takes what a partition's owner tells it about its branches again.
    pub fn take_branch_news_again(&self) {
        self.inner
            .branch_news_refused
            .store(false, Ordering::Release);
    }

    pub(crate) fn branch_news_is_refused(&self) -> bool {
        self.inner.branch_news_refused.load(Ordering::Acquire)
    }
}
