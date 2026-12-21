//! A coordinator's request for the hold of a planned move, held where it arrives, for public
//! handoff scenarios.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** The pause between the arrival of such a request at one participant and that
//!   participant's judgement of who sent it.
//! - **Depends on.** The shared pause owner and vocabulary identities.
//! - **Must not know.** Who leads, what the hold covers or how the move goes on.

use nervix_models::{ClusterNodeName, DomainName};

use super::{CommandPausePoint, FaultInjection};

impl FaultInjection {
    /// Holds the next request for the hold of a planned move of `domain` where it reaches
    /// `participant`, before the participant judges whether its coordinator leads.
    pub fn pause_planned_move_hold_request(
        &self,
        domain: DomainName,
        participant: ClusterNodeName,
    ) {
        self.arm_command_pause(CommandPausePoint::PlannedMoveHoldRequest {
            domain,
            participant,
        });
    }

    pub async fn wait_for_planned_move_hold_request(
        &self,
        domain: DomainName,
        participant: ClusterNodeName,
    ) {
        self.wait_for_command_pause(&CommandPausePoint::PlannedMoveHoldRequest {
            domain,
            participant,
        })
        .await;
    }

    pub fn release_planned_move_hold_request(
        &self,
        domain: DomainName,
        participant: ClusterNodeName,
    ) {
        self.release_command_pause(&CommandPausePoint::PlannedMoveHoldRequest {
            domain,
            participant,
        });
    }

    pub(crate) async fn pause_planned_move_hold_request_if_armed(
        &self,
        domain: &DomainName,
        participant: &ClusterNodeName,
    ) {
        self.pause_command_if_armed(CommandPausePoint::PlannedMoveHoldRequest {
            domain: domain.clone(),
            participant: participant.clone(),
        })
        .await;
    }
}
