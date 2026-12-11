//! Controlled boundaries of the window between a planned handoff's confirmation and its schedule
//! commit, for public handoff scenarios.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** The domain-scoped pause a move's executor takes after every participant confirmed
//!   the prepared copies of a recorded move and before it switches the move, and the count of the
//!   applications of recorded moves each observed node completes.
//! - **Depends on.** The shared one-shot pause owner, the boundary's watch channel and vocabulary
//!   identities.
//! - **Must not know.** Plexus syntax, move planning or what a node keeps for a move.

use ahash::RandomState;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{ClusterNodeName, DomainName};
use nervix_primitives::{collections::DashMap, sync::watch};

use super::{CommandPausePoint, FaultInjection};

/// Each node a scenario observes, with what its applications of recorded moves did since the
/// scenario began observing it.
#[derive(Debug, Default)]
pub(super) struct ObservedMoveApplicationsByNode(
    DashMap<ClusterNodeName, watch::Sender<ObservedRecordedMoveApplications>, RandomState>,
);

impl FaultInjection {
    /// Holds the executor of the next recorded move in `domain`, once, after every participant
    /// confirmed the move's prepared copies and before it switches the move.
    pub fn pause_ownership_handoff_commit(&self, domain: DomainName) {
        self.arm_command_pause(CommandPausePoint::OwnershipHandoffCommit(domain));
    }

    pub async fn wait_for_ownership_handoff_commit_pause(&self, domain: &DomainName) {
        self.wait_for_command_pause(&CommandPausePoint::OwnershipHandoffCommit(domain.clone()))
            .await;
    }

    pub fn release_ownership_handoff_commit_pause(&self, domain: &DomainName) {
        self.release_command_pause(&CommandPausePoint::OwnershipHandoffCommit(domain.clone()));
    }

    pub(crate) async fn pause_ownership_handoff_commit_if_armed(&self, domain: &DomainName) {
        self.pause_command_if_armed(CommandPausePoint::OwnershipHandoffCommit(domain.clone()))
            .await;
    }

    /// Counts every application of recorded moves `node` completes from now on, starting again
    /// from zero.
    pub fn observe_recorded_move_applications(&self, node: ClusterNodeName) {
        let (observed, _) = watch::channel(ObservedRecordedMoveApplications::default());
        self.inner
            .recorded_move_applications
            .0
            .insert(node, observed);
    }

    /// Records that `node` applied the moves a committed state records, which discarded what
    /// `discarded` moves that ended had left on it, when a scenario observes the node.
    pub(crate) fn record_recorded_move_application(&self, node: &ClusterNodeName, discarded: u64) {
        let Some(observed) = self.inner.recorded_move_applications.0.get(node) else {
            return;
        };
        observed.send_modify(|observed| {
            observed.applied = observed
                .applied
                .checked_add(1)
                .assured("a scenario observes far fewer than u64::MAX applications");
            observed.discarded = observed
                .discarded
                .checked_add(discarded)
                .assured("a scenario's copies number far fewer than u64::MAX");
        });
    }

    /// Waits until `node` applied the recorded moves of a committed state since the scenario began
    /// observing it, and returns what its applications did so far.
    pub async fn wait_for_recorded_move_application(
        &self,
        node: &ClusterNodeName,
    ) -> ObservedRecordedMoveApplications {
        let mut observed =
            {
                let applications =
                    self.inner.recorded_move_applications.0.get(node).assured(
                        "a scenario waits only for the applications of a node it observes",
                    );
                applications.subscribe()
            };
        let applied = observed
            .wait_for(|observed| observed.applied > 0)
            .await
            .assured("an observed node keeps its sender until the scenario ends");
        *applied
    }
}

/// What an observed node's applications of recorded moves did since a scenario began observing it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ObservedRecordedMoveApplications {
    /// The committed states whose recorded moves the node applied.
    pub applied: u64,
    /// The copies those applications discarded, because their moves were no longer recorded.
    pub discarded: u64,
}
