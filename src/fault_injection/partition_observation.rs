//! A leader's hold of the partition topology its watcher is about to publish, for public scenarios
//! of the ingestor units that wait for the partitions the cluster commits for them.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** The domain-scoped, one-shot hold of the next changed partition topology a leader's
//!   watcher would publish for a domain, until the scenario releases it.
//! - **Depends on.** The shared one-shot pause owner and vocabulary identities.
//! - **Must not know.** How partitions are observed, scheduled or committed.

use nervix_models::DomainName;

use super::{CommandPausePoint, FaultInjection};

impl FaultInjection {
    /// Holds the next changed partition topology a leader's watcher observes for `domain` before it
    /// publishes it, until [`Self::release_partition_observation`].
    pub fn hold_partition_observation(&self, domain: DomainName) {
        self.arm_command_pause(CommandPausePoint::PartitionObservationPublication(domain));
    }

    /// Waits until a leader's watcher holds the topology it observed for `domain`.
    pub async fn wait_for_partition_observation_hold(&self, domain: &DomainName) {
        self.wait_for_command_pause(&CommandPausePoint::PartitionObservationPublication(
            domain.clone(),
        ))
        .await;
    }

    /// Lets the held watcher publish the topology it observed for `domain`.
    pub fn release_partition_observation(&self, domain: &DomainName) {
        self.release_command_pause(&CommandPausePoint::PartitionObservationPublication(
            domain.clone(),
        ));
    }

    /// Holds a leader's watcher before it publishes a changed partition topology of `domain`,
    /// while a scenario holds it.
    pub(crate) async fn hold_partition_observation_if_armed(&self, domain: &DomainName) {
        self.pause_command_if_armed(CommandPausePoint::PartitionObservationPublication(
            domain.clone(),
        ))
        .await;
    }
}
