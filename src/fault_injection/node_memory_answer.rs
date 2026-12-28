//! A node's answer to a question about its memory that a test holds back while the node lives.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** The one-shot observation and release of one node's memory answer.
//! - **Depends on.** Vocabulary identities and the shared reached/release barrier.
//! - **Must not know.** What the node read, or how the node that asked waits for it.

#![cfg_attr(
    nervix_lint,
    nervix::context(outside, reason = "owns a testing-only memory answer barrier")
)]

use nervix_models::ClusterNodeName;

use super::{CommandPausePoint, FaultInjection};

impl FaultInjection {
    /// Holds `node`'s answer to the next question another node asks about its memory, once it has
    /// taken the reading, until the test releases it. The node answers every later question
    /// meanwhile.
    pub fn pause_node_memory_answer(&self, node: ClusterNodeName) {
        self.arm_command_pause(CommandPausePoint::NodeMemoryAnswer(node));
    }

    pub async fn wait_for_node_memory_answer_pause(&self, node: &ClusterNodeName) {
        self.wait_for_command_pause(&CommandPausePoint::NodeMemoryAnswer(node.clone()))
            .await;
    }

    pub fn release_node_memory_answer_pause(&self, node: &ClusterNodeName) {
        self.release_command_pause(&CommandPausePoint::NodeMemoryAnswer(node.clone()));
    }

    pub(crate) async fn pause_node_memory_answer_if_armed(&self, node: &ClusterNodeName) {
        self.pause_command_if_armed(CommandPausePoint::NodeMemoryAnswer(node.clone()))
            .await;
    }
}
