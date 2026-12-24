//! Whether a unit's state came along when another node took the unit over.
//!
//! Layer: decisions.
//! - **Owns.** Which node ran each unit of a statement's target last, and the newest revision that
//!   gave a unit to a node without the state it had.
//! - **Depends on.** The committed placement of the target's units, with the takeovers it records.
//! - **Must not know.** What a statement changes in a unit, how far it came there, or how state
//!   moves between nodes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use std::collections::BTreeMap;

use nervix_models::{
    ClusterNodeName, NodePlacement, OwnershipStateRecoveryOutcome, OwnershipTransition, Unit,
};

/// The owners of one graph node's units, followed from one committed schedule to the next.
///
/// A unit keeps its state while one node runs it, when a planned move hands it on, and when it comes
/// back to the node that ran it last. Any other takeover follows a failure: the new owner goes on
/// from a replica's older copy, or from nothing, so what a statement changed under the former owner
/// may be there unchanged.
#[derive(Debug, Default)]
pub(super) struct UnitOwners {
    units: BTreeMap<Unit, UnitOwner>,
}

#[derive(Debug)]
struct UnitOwner {
    /// The node that runs the unit or, while none does, the one that ran it last.
    node: ClusterNodeName,
    /// The takeover the schedule recorded last.
    takeover: Option<OwnershipTransition>,
    /// The newest revision that gave the unit to a node without the state it had.
    state_lost_at: Option<u64>,
}

impl UnitOwners {
    /// Follows the units into `placement`, where the schedule of `revision` has them. A statement
    /// follows every schedule it sees, in order: two planned moves in a row keep the state, and only
    /// the first of them names the node that had it.
    pub(super) fn follow(&mut self, revision: u64, placement: &NodePlacement) {
        for (unit, scheduled) in &placement.units {
            let Some(node) = scheduled.execution_node() else {
                // No node runs the unit, and the one that ran it last still has its state.
                continue;
            };
            let takeover = scheduled.ownership_transition.as_ref();
            match self.units.get_mut(unit) {
                Some(owner) => owner.follow(revision, node, takeover),
                None => {
                    let owner = UnitOwner {
                        node: node.clone(),
                        takeover: takeover.cloned(),
                        state_lost_at: None,
                    };
                    self.units.insert(*unit, owner);
                }
            }
        }
    }

    /// Whether `unit` lost the state it had under the schedule of `revision`: a later one gave it to
    /// a node that goes on without it.
    pub(super) fn lost_state_since(&self, unit: Unit, revision: u64) -> bool {
        let Some(owner) = self.units.get(&unit) else {
            return false;
        };
        match owner.state_lost_at {
            Some(lost_at) => lost_at > revision,
            None => false,
        }
    }
}

impl UnitOwner {
    fn follow(
        &mut self,
        revision: u64,
        node: &ClusterNodeName,
        takeover: Option<&OwnershipTransition>,
    ) {
        if *node == self.node && takeover == self.takeover.as_ref() {
            return;
        }
        if !self.hands_state_to(node, takeover) {
            self.state_lost_at = Some(revision);
        }
        self.node = node.clone();
        self.takeover = takeover.cloned();
    }

    /// Whether `node` runs the unit with the state it had, when `takeover` is the last one the
    /// schedule records.
    fn hands_state_to(
        &self,
        node: &ClusterNodeName,
        takeover: Option<&OwnershipTransition>,
    ) -> bool {
        match takeover {
            Some(recorded) if takeover != self.takeover.as_ref() => {
                recorded.state_recovery == OwnershipStateRecoveryOutcome::Complete
                    && recorded.source == self.node
                    && recorded.destination == *node
            }
            // The schedule records no takeover of a unit that no node ran. Its state is where it
            // was: with the node that ran it last.
            _ => *node == self.node,
        }
    }
}

#[cfg(test)]
#[path = "owners_tests.rs"]
mod tests;
