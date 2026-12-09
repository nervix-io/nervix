//! Each started node's storage key provider, for scenarios that compare what nodes derive.
//!
//! Layer: test harness.
//! - **Owns.** The provider each node published when it started, by node.
//! - **Depends on.** The fault harness's node-scoped registry and the provider's handle.
//! - **Must not know.** Key documents, secrets or how a node adopts them.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the storage key observation fixture")
)]

use nervix_models::ClusterNodeName;
use nervix_storage_keys::StorageKeys;

use super::FaultInjection;

impl FaultInjection {
    /// Record the provider `node` published as it started, replacing an earlier run's.
    pub(crate) fn observe_storage_keys(&self, node: ClusterNodeName, keys: StorageKeys) {
        self.inner.storage_keys.insert(node, keys);
    }

    /// The provider `node` published when it last started.
    pub fn storage_keys(&self, node: &ClusterNodeName) -> Option<StorageKeys> {
        self.inner
            .storage_keys
            .get(node)
            .map(|keys| keys.value().clone())
    }
}
