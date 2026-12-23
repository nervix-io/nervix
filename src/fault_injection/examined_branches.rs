//! How many branches the reads of an entity's state came to, for the scenarios about conditions that
//! say where in the key order their rows stand.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** The entities whose state reads a scenario counts, and how many branches the pages of
//!   those reads have come to on every node.
//! - **Depends on.** Vocabulary identities.
//! - **Must not know.** How a page finds its branches, or what a read returns.

#![cfg_attr(
    nervix_lint,
    nervix::context(outside, reason = "owns test counts of examined branches")
)]

use meticulous::OptionExt as _;
use nervix_models::DomainNodeRef;

use super::FaultInjection;

impl FaultInjection {
    /// Counts the branches that reads of `entity`'s state come to on every node, from zero.
    pub fn count_examined_branches(&self, entity: DomainNodeRef) {
        self.inner.examined_branches.insert(entity, 0);
    }

    /// How many branches the counted reads of `entity`'s state have come to.
    pub fn examined_branches(&self, entity: &DomainNodeRef) -> u64 {
        *self
            .inner
            .examined_branches
            .get(entity)
            .assured("the scenario counted this entity's examined branches before it asks for them")
    }

    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "a scenario-owned count is raised when a node has answered one page of the \
                      state of the entity it names",
            key = "one test entity",
            bound = "one keyed update; its guard ends with the count's update"
        )
    )]
    pub(crate) fn record_examined_branches(&self, entity: &DomainNodeRef, branches: u64) {
        let Some(mut examined) = self.inner.examined_branches.get_mut(entity) else {
            return;
        };
        *examined = examined
            .checked_add(branches)
            .assured("a scenario's reads come to far fewer than 2^64 branches");
    }
}
