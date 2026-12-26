//! What a scenario does to a transfer of what a graph node remembers from one node to another.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** A one-shot pause of the next transfer a node receives, a replica's copy or the state
//!   of a key that moves, once its first chunk is stored and before it reads the next one, and the
//!   break of its link at the same point.
//! - **Depends on.** Typed node names and units, the shared command pause owner, the link breaks a
//!   scenario armed and the interconnect's test control that closes a stream's connection.
//! - **Must not know.** Who asked for the transfer, what the state holds, or how the interconnect
//!   carries it.

#![cfg_attr(
    nervix_lint,
    nervix::context(
        outside,
        reason = "owns a scenario barrier inside a node's transfer of a graph node's state"
    )
)]

use nervix_interconnect::IncomingByteStream;
use nervix_models::{ClusterNodeName, Unit};

use super::{CommandPausePoint, FaultInjection, LinkBreakRequest};

impl FaultInjection {
    /// Holds the next transfer of a graph node's state that `receiver` takes from another node,
    /// after its first chunk is stored, so a scenario can cut the link while the rest of it is on
    /// its way.
    pub fn pause_state_transfer_after_first_chunk_on(&self, receiver: ClusterNodeName) {
        self.arm_command_pause(CommandPausePoint::StateTransferChunk(receiver));
    }

    pub async fn wait_for_state_transfer_chunk_pause(&self, receiver: &ClusterNodeName) {
        self.wait_for_command_pause(&CommandPausePoint::StateTransferChunk(receiver.clone()))
            .await;
    }

    pub fn release_state_transfer_chunk_pause(&self, receiver: &ClusterNodeName) {
        self.release_command_pause(&CommandPausePoint::StateTransferChunk(receiver.clone()));
    }

    /// Interrupts the transfer `receiver` takes from `holder`, whose first chunk it has stored,
    /// where a scenario asked for it: holds it until the scenario lets it go on, and closes the
    /// connection `body` arrives over. What arrives is a copy of the same unit's state, or the
    /// state of a key that moves from the unit `from` to the unit `into`.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "a scenario pauses or breaks a transfer it armed, once per transfer and \
                      after its first chunk",
            key = "one test node and kind of transfer",
            bound = "one keyed pause and one keyed break; no guard across await"
        )
    )]
    pub(crate) async fn interrupt_started_state_transfer_if_armed(
        &self,
        receiver: &ClusterNodeName,
        holder: &ClusterNodeName,
        from: Unit,
        into: Unit,
        body: &IncomingByteStream,
    ) {
        self.pause_command_if_armed(CommandPausePoint::StateTransferChunk(receiver.clone()))
            .await;
        let fetch = if from == into {
            LinkBreakRequest::StateCopy
        } else {
            LinkBreakRequest::MovedKeyState
        };
        if let Some(broken) = self.take_link_break(holder, fetch) {
            body.break_link_for_test().await;
            broken.cancel();
        }
    }
}
