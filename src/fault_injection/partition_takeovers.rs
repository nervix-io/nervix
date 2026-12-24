//! Takeovers of moved keys that a scenario holds back, for public repartition scenarios.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** The hold at which the units of one entity wait before they ask the units of the
//!   previous partition count for the keys that moved to them.
//! - **Depends on.** The shared pause owner and vocabulary identities.
//! - **Must not know.** Partition catalogs, claim retries or what a takeover copies.
//!
//! The hold keeps every takeover of its entity, not only the first: the units of an entity take
//! their keys over beside each other, and each tries again until it holds all of them.

#![cfg_attr(
    nervix_lint,
    nervix::context(
        outside,
        reason = "owns scenario holds before an entity's units take their moved keys over"
    )
)]

use nervix_models::{DomainName, DomainNodeRef, NodeRef};

use super::{CommandPausePoint, FaultInjection};

impl FaultInjection {
    /// Holds every takeover by the units of `entity` before it asks another unit for a key that
    /// moved, until [`Self::release_partition_takeovers`].
    pub fn hold_partition_takeovers(&self, entity: DomainNodeRef) {
        self.arm_command_pause(CommandPausePoint::PartitionTakeover(entity));
    }

    /// Resolves once a takeover by a unit of `entity` waits at its hold.
    pub async fn wait_for_held_partition_takeover(&self, entity: &DomainNodeRef) {
        self.wait_for_command_pause(&CommandPausePoint::PartitionTakeover(entity.clone()))
            .await;
    }

    /// Lets every held takeover of `entity` go on, and every later one pass.
    pub fn release_partition_takeovers(&self, entity: &DomainNodeRef) {
        self.release_command_pause(&CommandPausePoint::PartitionTakeover(entity.clone()));
    }

    /// Waits at the hold of `entity`'s takeovers, when a scenario armed one.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "a scenario holds every takeover of an entity's units, so each round of them \
                      looks for its hold",
            key = "one test domain and entity",
            bound = "one keyed read; its guard ends before the test-controlled wait"
        )
    )]
    pub(crate) async fn hold_partition_takeover_if_armed(
        &self,
        domain: &DomainName,
        entity: &NodeRef,
    ) {
        let point = CommandPausePoint::PartitionTakeover(entity.in_domain(domain));
        let Some(hold) = self
            .inner
            .command_pauses
            .get(&point)
            .map(|hold| hold.value().clone())
        else {
            return;
        };
        hold.reach();
        hold.wait_until_released().await;
    }
}
