//! A controlled pause between two rounds of a wait for a committed change.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** A one-shot pause after a round whose barriers waited out their whole budget with a
//!   live node still short of the change, before the round that follows it begins.
//! - **Depends on.** The shared command pause owner and typed node identity.
//! - **Must not know.** How a round waits, or what a command answers.

use nervix_models::ClusterNodeName;

use super::{CommandPausePoint, FaultInjection};

impl FaultInjection {
    /// Holds the next wait for a committed change on `node_id` between two of its rounds: after a
    /// round whose barriers waited out their whole budget with a live node still short of the
    /// change, before the round that follows it begins.
    pub fn pause_next_completion_round_on(&self, node_id: ClusterNodeName) {
        self.arm_command_pause(CommandPausePoint::CompletionRound(node_id));
    }

    pub async fn wait_for_completion_round_pause(&self, node_id: &ClusterNodeName) {
        self.wait_for_command_pause(&CommandPausePoint::CompletionRound(node_id.clone()))
            .await;
    }

    pub fn release_completion_round_pause(&self, node_id: &ClusterNodeName) {
        self.release_command_pause(&CommandPausePoint::CompletionRound(node_id.clone()));
    }

    pub(crate) async fn pause_completion_round_if_armed(&self, node_id: &ClusterNodeName) {
        self.pause_command_if_armed(CommandPausePoint::CompletionRound(node_id.clone()))
            .await;
    }
}
