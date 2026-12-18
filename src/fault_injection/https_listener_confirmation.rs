//! The pause a public VHOST scenario takes before a command confirms its HTTPS listeners.
//!
//! Layer: test harness, outside the product layer order.
//!
//! - **Owns.** The pause one node's command takes just before it confirms that every live HTTPS
//!   listener installed its runtime revision.
//! - **Depends on.** The fault harness's command pause points and typed node identities.
//! - **Must not know.** Certificates, listeners, progress records or barriers.

use nervix_models::ClusterNodeName;

use super::{CommandPausePoint, FaultInjection};

impl FaultInjection {
    /// Holds the next HTTPS listener confirmation a command begins on this node, before it reads
    /// any listener's installation, so a scenario can change the cluster between the command's
    /// runtime readiness and its confirmation.
    pub fn pause_https_listener_confirmation_on(&self, node_id: ClusterNodeName) {
        self.arm_command_pause(CommandPausePoint::HttpsListenerConfirmation(node_id));
    }

    /// Resolves once a command on `node_id` holds at the pause
    /// [`Self::pause_https_listener_confirmation_on`] armed.
    pub async fn wait_for_https_listener_confirmation_pause(&self, node_id: &ClusterNodeName) {
        self.wait_for_command_pause(&CommandPausePoint::HttpsListenerConfirmation(
            node_id.clone(),
        ))
        .await;
    }

    /// Lets the command held on `node_id` go on to confirm its HTTPS listeners.
    pub fn release_https_listener_confirmation_pause(&self, node_id: &ClusterNodeName) {
        self.release_command_pause(&CommandPausePoint::HttpsListenerConfirmation(
            node_id.clone(),
        ));
    }

    /// Holds the command calling it, on `node_id`, while a scenario armed the pause there and has
    /// not released it.
    pub(crate) async fn pause_https_listener_confirmation_if_armed(
        &self,
        node_id: &ClusterNodeName,
    ) {
        self.pause_command_if_armed(CommandPausePoint::HttpsListenerConfirmation(
            node_id.clone(),
        ))
        .await;
    }
}
