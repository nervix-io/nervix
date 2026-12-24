//! A leader's observation and publication of a partition topology under a test's control: a hold
//! before its watcher asks the brokers, partitions a topic reports without its broker, a hold of
//! the topology it is about to publish, and a refusal of every commit of one.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** The domain-scoped, one-shot holds of a leader's watcher before it observes a
//!   domain's sources and before it publishes a changed partition topology, each until the scenario
//!   releases it, the partitions a test reports for a source, and the domains whose partition
//!   topology commits the leader refuses.
//! - **Depends on.** The shared one-shot pause owner and vocabulary identities.
//! - **Must not know.** How partitions are observed, scheduled or committed.

use std::num::NonZeroU32;

use ahash::RandomState;
use nervix_models::{DomainName, IngestorName};
use nervix_primitives::collections::DashMap;

use super::{CommandPausePoint, FaultInjection};

/// What a test decides about the partition topologies a leader observes and commits.
#[derive(Debug, Default)]
pub(super) struct PartitionObservationFaults {
    /// The partitions a test reports for a source in place of its broker.
    reported_partitions: DashMap<ReportedSource, NonZeroU32, RandomState>,
    /// The domains whose partition topology commits the leader refuses until a test has it accept
    /// them again.
    refused_commits: DashMap<DomainName, (), RandomState>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct ReportedSource {
    domain: DomainName,
    ingestor: IngestorName,
}

impl FaultInjection {
    /// Has a leader's watcher of `domain` find `partitions` partitions in the topic `ingestor`
    /// reads, without asking a broker. A simulated network has none.
    pub fn report_topic_partitions(
        &self,
        domain: DomainName,
        ingestor: IngestorName,
        partitions: NonZeroU32,
    ) {
        self.inner
            .partition_observation
            .reported_partitions
            .insert(ReportedSource { domain, ingestor }, partitions);
    }

    /// The partitions a test reports for the topic `ingestor` of `domain` reads, if it does.
    pub(crate) fn reported_topic_partitions(
        &self,
        domain: &DomainName,
        ingestor: &IngestorName,
    ) -> Option<NonZeroU32> {
        let source = ReportedSource {
            domain: domain.clone(),
            ingestor: ingestor.clone(),
        };
        let reported = self
            .inner
            .partition_observation
            .reported_partitions
            .get(&source)?;
        Some(*reported.value())
    }

    /// Holds a leader's watcher of `domain` before it next asks the brokers for the partitions of
    /// its sources, until [`Self::release_partition_observation_pass`]. A scenario changes several
    /// topics meanwhile, which the watcher then observes together.
    pub fn hold_partition_observation_pass(&self, domain: DomainName) {
        self.arm_command_pause(CommandPausePoint::PartitionObservationPass(domain));
    }

    /// Waits until a leader's watcher of `domain` is held before it asks the brokers.
    pub async fn wait_for_partition_observation_pass_hold(&self, domain: &DomainName) {
        self.wait_for_command_pause(&CommandPausePoint::PartitionObservationPass(domain.clone()))
            .await;
    }

    /// Lets the held watcher of `domain` ask the brokers.
    pub fn release_partition_observation_pass(&self, domain: &DomainName) {
        self.release_command_pause(&CommandPausePoint::PartitionObservationPass(domain.clone()));
    }

    /// Holds a leader's watcher of `domain` before it asks the brokers, while a scenario holds it.
    pub(crate) async fn hold_partition_observation_pass_if_armed(&self, domain: &DomainName) {
        self.pause_command_if_armed(CommandPausePoint::PartitionObservationPass(domain.clone()))
            .await;
    }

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

    /// Makes the leader refuse every commit of a partition topology of `domain`, after the readers
    /// it moves were paused and their state was prepared, until
    /// [`Self::accept_partition_topology_commits`].
    pub fn refuse_partition_topology_commits(&self, domain: DomainName) {
        self.inner
            .partition_observation
            .refused_commits
            .insert(domain, ());
    }

    /// Lets the leader commit partition topologies of `domain` again.
    pub fn accept_partition_topology_commits(&self, domain: &DomainName) {
        self.inner
            .partition_observation
            .refused_commits
            .remove(domain);
    }

    /// Whether a scenario has the leader refuse the partition topology commits of `domain`.
    pub(crate) fn partition_topology_commits_are_refused(&self, domain: &DomainName) -> bool {
        self.inner
            .partition_observation
            .refused_commits
            .contains_key(domain)
    }
}
