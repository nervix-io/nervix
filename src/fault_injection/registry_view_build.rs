//! The node-local hold of a registry view build, for recovery scenarios that end a node in the
//! middle of one.
//!
//! Layer: test harness, outside the product layer order.
//!
//! - **Owns.** The one-shot pause of a node's next registry view build after it built one domain
//!   and before it builds the next or publishes the view, and the observation that the build
//!   reached it.
//! - **Depends on.** The fault harness's shared command pauses and typed node identities.
//! - **Must not know.** How a view is built or published, or which revision it describes.

use nervix_models::ClusterNodeName;

use super::{CommandPausePoint, FaultInjection};

impl FaultInjection {
    /// Holds the next registry view build `node_id` begins, after it built one domain of the
    /// admitted revision and before it builds the next or publishes the view, until the test
    /// releases it or ends the node.
    pub fn pause_registry_view_build_on(&self, node_id: ClusterNodeName) {
        self.arm_command_pause(CommandPausePoint::RegistryViewBuild(node_id));
    }

    /// Returns once the node's held build reached the hold.
    pub async fn wait_for_registry_view_build_pause(&self, node_id: &ClusterNodeName) {
        self.wait_for_command_pause(&CommandPausePoint::RegistryViewBuild(node_id.clone()))
            .await;
    }

    /// Lets the node's held build go on to its next domain.
    pub fn release_registry_view_build_pause(&self, node_id: &ClusterNodeName) {
        self.release_command_pause(&CommandPausePoint::RegistryViewBuild(node_id.clone()));
    }

    pub(crate) async fn pause_registry_view_build_if_armed(&self, node_id: &ClusterNodeName) {
        self.pause_command_if_armed(CommandPausePoint::RegistryViewBuild(node_id.clone()))
            .await;
    }
}
