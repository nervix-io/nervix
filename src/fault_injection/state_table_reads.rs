//! What the reads of an entity's state tables looked at, and a reply that waits before it asks for a
//! page, for the scenarios about how a read finds its rows and which units it asks for them.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** The entities whose reads a scenario counts, how many pages and branches those reads
//!   came to on every node, and the one-shot pause of a reply before a page.
//! - **Depends on.** Vocabulary identities and the shared reached/release barrier.
//! - **Must not know.** How a page finds its branches, which node answers it, or what a read
//!   returns.

#![cfg_attr(
    nervix_lint,
    nervix::context(
        outside,
        reason = "owns test counts and a testing-only pause of state reads"
    )
)]

use meticulous::OptionExt as _;
use nervix_models::{DomainNodeRef, Unit};

use super::{CommandPausePoint, FaultInjection};

/// How much of an entity's state the reads of a scenario looked at.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ExaminedState {
    /// The pages that came to a branch.
    pub pages: u64,
    /// The branches those pages came to. One whose rows take several pages counts in each of them.
    pub branches: u64,
}

impl FaultInjection {
    /// Counts what the reads of `entity`'s state look at on every node, from nothing on.
    pub fn count_examined_state(&self, entity: DomainNodeRef) {
        let nothing = ExaminedState::default();
        self.inner.examined_state.insert(entity, nothing);
    }

    /// What the counted reads of `entity`'s state have looked at.
    pub fn examined_state(&self, entity: &DomainNodeRef) -> ExaminedState {
        *self
            .inner
            .examined_state
            .get(entity)
            .assured("the scenario began to count this entity's reads before it asks for them")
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
    pub(crate) fn record_examined_page(&self, entity: &DomainNodeRef, branches: u64) {
        if branches == 0 {
            return;
        }
        let Some(mut examined) = self.inner.examined_state.get_mut(entity) else {
            return;
        };
        examined.pages = examined
            .pages
            .checked_add(1)
            .assured("a scenario's reads take far fewer than 2^64 pages");
        examined.branches = examined
            .branches
            .checked_add(branches)
            .assured("a scenario's reads come to far fewer than 2^64 branches");
    }

    /// Holds the next reply that is about to ask for a page of `unit` of `entity`, on whichever node
    /// puts the reply together, until the scenario releases it. The reply is planned by then.
    pub fn pause_state_table_page(&self, entity: DomainNodeRef, unit: Unit) {
        self.arm_command_pause(CommandPausePoint::StateTablePage(entity, unit));
    }

    pub async fn wait_for_state_table_page_pause(&self, entity: &DomainNodeRef, unit: Unit) {
        self.wait_for_command_pause(&CommandPausePoint::StateTablePage(entity.clone(), unit))
            .await;
    }

    pub fn release_state_table_page_pause(&self, entity: &DomainNodeRef, unit: Unit) {
        self.release_command_pause(&CommandPausePoint::StateTablePage(entity.clone(), unit));
    }

    pub(crate) async fn pause_state_table_page_if_armed(&self, entity: DomainNodeRef, unit: Unit) {
        self.pause_command_if_armed(CommandPausePoint::StateTablePage(entity, unit))
            .await;
    }
}
