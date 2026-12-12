//! Scenario faults and observations for copying committed resources.
//!
//! Layer: test harness, outside the product layer order.
//! Owns: resource fetch and installation faults, pauses, and pass counters for tests.
//! Depends on: the shared fault state and typed node identity.
//! Must not know: production resource policy or archive contents.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "scenario-owned resource replication controls")
)]

use meticulous::OptionExt as _;
use nervix_models::ClusterNodeName;

use super::{CommandPausePoint, FaultInjection};

impl FaultInjection {
    /// Fails the next resource version `node_id` installs, after the node installed and published
    /// the version and before the upload is promoted, so a scenario can produce a failed version
    /// whose archive is present.
    pub fn fail_next_resource_installation_on(&self, node_id: ClusterNodeName) {
        self.inner.failed_resource_installations.insert(node_id, ());
    }

    pub(crate) fn take_armed_resource_installation_failure(
        &self,
        node_id: &ClusterNodeName,
    ) -> bool {
        self.inner
            .failed_resource_installations
            .remove(node_id)
            .is_some()
    }

    pub fn block_resource_fetches_on(&self, node_id: ClusterNodeName) {
        self.inner.blocked_resource_fetches.insert(node_id, ());
    }

    pub fn allow_resource_fetches_on(&self, node_id: &ClusterNodeName) {
        self.inner.blocked_resource_fetches.remove(node_id);
    }

    pub(crate) fn resource_fetch_is_blocked(&self, node_id: &ClusterNodeName) -> bool {
        self.inner.blocked_resource_fetches.contains_key(node_id)
    }

    pub(crate) fn record_resource_reconciliation_pass(&self, node_id: &ClusterNodeName) {
        let mut passes = self
            .inner
            .resource_reconciliation_passes
            .entry(node_id.clone())
            .or_insert(0);
        *passes = (*passes)
            .checked_add(1)
            .assured("the scenario pass count fits in u64");
    }

    pub fn resource_reconciliation_passes(&self, node_id: &ClusterNodeName) -> u64 {
        match self.inner.resource_reconciliation_passes.get(node_id) {
            Some(passes) => *passes,
            None => 0,
        }
    }

    pub(crate) fn record_resource_fetch_attempt(&self, node_id: &ClusterNodeName) {
        let mut attempts = self
            .inner
            .resource_fetch_attempts
            .entry(node_id.clone())
            .or_insert(0);
        *attempts = (*attempts)
            .checked_add(1)
            .assured("the scenario fetch count fits in u64");
    }

    pub fn resource_fetch_attempts(&self, node_id: &ClusterNodeName) -> u64 {
        match self.inner.resource_fetch_attempts.get(node_id) {
            Some(attempts) => *attempts,
            None => 0,
        }
    }

    pub(crate) fn record_resource_fetch_failure(&self, node_id: &ClusterNodeName) {
        let mut failures = self
            .inner
            .resource_fetch_failures
            .entry(node_id.clone())
            .or_insert(0);
        *failures = (*failures)
            .checked_add(1)
            .assured("the scenario failure count fits in u64");
    }

    pub fn resource_fetch_failures(&self, node_id: &ClusterNodeName) -> u64 {
        match self.inner.resource_fetch_failures.get(node_id) {
            Some(failures) => *failures,
            None => 0,
        }
    }

    pub fn pause_resource_installation_on(&self, node_id: ClusterNodeName) {
        self.arm_command_pause(CommandPausePoint::ResourceInstallation(node_id));
    }

    pub async fn wait_for_resource_installation_pause(&self, node_id: &ClusterNodeName) {
        self.wait_for_command_pause(&CommandPausePoint::ResourceInstallation(node_id.clone()))
            .await;
    }

    pub fn release_resource_installation_pause(&self, node_id: &ClusterNodeName) {
        self.release_command_pause(&CommandPausePoint::ResourceInstallation(node_id.clone()));
    }

    pub(crate) async fn pause_resource_installation_if_armed(&self, node_id: &ClusterNodeName) {
        self.pause_command_if_armed(CommandPausePoint::ResourceInstallation(node_id.clone()))
            .await;
    }

    pub fn pause_resource_fetch_after_first_chunk_on(&self, node_id: ClusterNodeName) {
        self.arm_command_pause(CommandPausePoint::ResourceFetchChunk(node_id));
    }

    pub async fn wait_for_resource_fetch_chunk_pause(&self, node_id: &ClusterNodeName) {
        self.wait_for_command_pause(&CommandPausePoint::ResourceFetchChunk(node_id.clone()))
            .await;
    }

    pub fn release_resource_fetch_chunk_pause(&self, node_id: &ClusterNodeName) {
        self.release_command_pause(&CommandPausePoint::ResourceFetchChunk(node_id.clone()));
    }

    pub(crate) async fn pause_resource_fetch_chunk_if_armed(&self, node_id: &ClusterNodeName) {
        self.pause_command_if_armed(CommandPausePoint::ResourceFetchChunk(node_id.clone()))
            .await;
    }
}
