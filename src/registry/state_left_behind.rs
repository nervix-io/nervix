//! Which units would confirm a row into state that a change leaves behind, in which of them nothing
//! may fall due any more, and in which a row may wait for something that no longer comes.
//!
//! Layer: decisions.
//!
//! - **Owns.** Whether a unit's next owner goes on from the state its installed owner keeps, which
//!   units answer for the rows that end or wait in state it does not go on from, which units' due
//!   results are the next owner's to send, and which units nobody turns to at their installed owner
//!   any more although a row can wait there for another unit, decided from the installed schedule and
//!   the desired one.
//! - **Depends on.** The vocabulary's schedules, its one answer to what a Model does with the
//!   acknowledgement of the rows it reads, to which states a graph node keeps, to which kinds
//!   start results as time passes, and to whose units keep a row waiting while keys move.
//! - **Must not know.** How a unit is told, how it refuses a row or leaves a result, or which
//!   cluster node asks.
//!
//! A forced recovery takes a unit from a node that is thought to be gone, and its new owner goes on
//! from the newest copy that is left. The former owner may still run. Whatever it adds to the
//! unit's state from then on is lost with it, so a row that ends there may not count as done: its
//! source has to send it again, to the new owner.
//!
//! Four kinds of units answer for such rows.
//! - A processor that aggregates its rows, a window, confirms each row as it takes it in.
//! - A WASM processor confirms the rows its guest has decided as it saves the guest's state.
//! - A `DETACHED` processor answers for none of its rows. The relay answers as it hands them over,
//!   so where the processor keeps rows it took, its input relay beside it confirms them.
//! - A relay with materialized state confirms a row once it has handed it on, also to the task
//!   that applies it to that state.
//!
//! Every other processor passes the acknowledgement on with what it writes, or keeps it with the
//! row it holds and refuses it when the unit ends. No row it confirmed is lost with its state.
//!
//! The next owner also sends what falls due in the copy it went on from: the result of a window
//! whose time runs out, and what a guest does at a timeout. So the former owner leaves such results
//! alone from the moment it hears of the change. Without a copy nobody else has them, and it goes
//! on sending them for as long as it serves.
//!
//! While an external topic moves keys between partitions, a unit can also keep a row waiting until
//! another unit has taken over what it has of the row's key. That unit asks the next owner to forget
//! the key, so nothing tells the former one that it left. Where no node owns the unit any more,
//! nobody is asked at all. A planned move waits for such rows before it begins, so only a unit that
//! was taken from its node still has one.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use std::collections::BTreeSet;

use nervix_models::{
    ClusterNodeName, Model, ModelKind, ModelName, NodeRef, NodeUnitRef, OwnershipStateComponent,
    OwnershipStateRecoveryOutcome, RowAcknowledgement, ScheduledDomain, ScheduledUnit,
};

/// The units that, on the node that runs them now, would confirm rows into state one change leaves
/// behind there, those whose results another node sends as they fall due, and those in which a row
/// may wait in vain.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct StateLeftBehind {
    confirming: BTreeSet<NodeUnitRef>,
    /// The processor units that start results as time passes, and whose next owner went on from
    /// another copy of the state those results come from.
    continued_elsewhere: BTreeSet<NodeUnitRef>,
    /// The units that can keep a row waiting until another unit has taken over what they have of its
    /// key. They were taken from the node that runs them, so nobody asks that node any more.
    waiting_in_vain: BTreeSet<NodeUnitRef>,
}

impl StateLeftBehind {
    /// Decides them for a change from the installed schedule `previous` to `desired`, which gives
    /// the units `reassigned` names another assignment.
    pub(crate) fn between(
        previous: &ScheduledDomain,
        desired: &ScheduledDomain,
        reassigned: &[NodeUnitRef],
    ) -> Self {
        let mut confirming = BTreeSet::new();
        let mut continued_elsewhere = BTreeSet::new();
        let mut waiting_in_vain = BTreeSet::new();
        for unit in reassigned {
            let (Some(former), Some(present)) =
                (previous.placement.unit(unit), desired.placement.unit(unit))
            else {
                continue;
            };
            let Some(former_owner) = Self::owner_it_was_taken_from(former, present) else {
                continue;
            };
            let Some(node) = previous.schedule.nodes.get(&unit.node) else {
                continue;
            };
            if previous.schedule.units_wait_for_moved_keys(node) {
                waiting_in_vain.insert(unit.clone());
            }
            if present.ownership_transition.is_none() {
                // No node goes on with the unit, so none goes on without what this one keeps.
                continue;
            }
            if unit.node.kind.starts_results_in_time() && Self::goes_on_from_a_copy(present) {
                continued_elsewhere.insert(unit.clone());
            }
            if let Model::Relay(relay) = node.config.as_ref() {
                if relay.materialized_state.is_some() {
                    confirming.insert(unit.clone());
                }
                continue;
            }
            if !unit.node.kind.is_processor() {
                continue;
            }
            let access = node.config.relay_access();
            match access.acknowledgement {
                RowAcknowledgement::EndsHere => {
                    confirming.insert(unit.clone());
                }
                // Whatever the guest passes on, a row it has decided leaves its trace in the
                // guest's state, and the processor confirms the row with that state.
                RowAcknowledgement::PassedOn if unit.node.kind == ModelKind::WasmProcessor => {
                    confirming.insert(unit.clone());
                }
                RowAcknowledgement::AnsweredByRelay => {
                    let keeps_rows = node
                        .ownership_state_components()
                        .into_iter()
                        .any(Self::keeps_rows_taken);
                    if !keeps_rows {
                        continue;
                    }
                    for relay in access.record_inputs {
                        let input = NodeUnitRef::new(
                            NodeRef::new(ModelKind::Relay, ModelName::from(relay)),
                            unit.unit,
                        );
                        let beside = previous
                            .placement
                            .unit(&input)
                            .and_then(ScheduledUnit::execution_node)
                            == Some(former_owner);
                        if beside {
                            confirming.insert(input);
                        }
                    }
                }
                RowAcknowledgement::NoRows | RowAcknowledgement::PassedOn => {}
            }
        }
        Self {
            confirming,
            continued_elsewhere,
            waiting_in_vain,
        }
    }

    pub(crate) fn confirming_units(&self) -> impl Iterator<Item = &NodeUnitRef> {
        self.confirming.iter()
    }

    pub(crate) fn units_continued_elsewhere(&self) -> impl Iterator<Item = &NodeUnitRef> {
        self.continued_elsewhere.iter()
    }

    pub(crate) fn units_waiting_in_vain(&self) -> impl Iterator<Item = &NodeUnitRef> {
        self.waiting_in_vain.iter()
    }

    /// The node that ran the unit as `former`, when the unit it is as `present` was taken from it.
    ///
    /// A planned move carries the state over from the node its transition names. Any other node
    /// that still runs the unit missed the change that took the unit from it. A plan that finds no
    /// next owner for the unit of a lost node leaves it without one, and names no transition.
    fn owner_it_was_taken_from<'a>(
        former: &'a ScheduledUnit,
        present: &ScheduledUnit,
    ) -> Option<&'a ClusterNodeName> {
        let owner = former.execution_node()?;
        if present.execution_node() == Some(owner) {
            return None;
        }
        let Some(transition) = present.ownership_transition.as_ref() else {
            return Some(owner);
        };
        match transition.state_recovery {
            OwnershipStateRecoveryOutcome::Complete if &transition.source == owner => None,
            OwnershipStateRecoveryOutcome::Complete
            | OwnershipStateRecoveryOutcome::Unverified
            | OwnershipStateRecoveryOutcome::Reset => Some(owner),
        }
    }

    /// Whether the owner a unit has as `present` had a copy of the unit's state to go on from.
    fn goes_on_from_a_copy(present: &ScheduledUnit) -> bool {
        let Some(transition) = present.ownership_transition.as_ref() else {
            return false;
        };
        match transition.state_recovery {
            OwnershipStateRecoveryOutcome::Complete | OwnershipStateRecoveryOutcome::Unverified => {
                true
            }
            OwnershipStateRecoveryOutcome::Reset => false,
        }
    }

    /// Whether a row a processor takes can end or wait in `state`, and with it be lost.
    ///
    /// The match names every state, so a new one does not compile until it says. A processor keeps
    /// only some of them.
    const fn keeps_rows_taken(state: OwnershipStateComponent) -> bool {
        match state {
            OwnershipStateComponent::WasmProcessor
            | OwnershipStateComponent::WindowProcessor
            | OwnershipStateComponent::ReordererRows
            | OwnershipStateComponent::CorrelatorRecords
            | OwnershipStateComponent::RequiredWaitMessages => true,
            // A row leaves a trace in these and goes on to the processor's output.
            OwnershipStateComponent::BranchAggregated
            | OwnershipStateComponent::BranchLifecycle
            | OwnershipStateComponent::Deduplicator
            | OwnershipStateComponent::Inferencer => false,
            // No processor keeps these.
            OwnershipStateComponent::KafkaOffsets
            | OwnershipStateComponent::MaterializedRelay
            | OwnershipStateComponent::EmitterUncommittedRecords
            | OwnershipStateComponent::IcebergStagedRows
            | OwnershipStateComponent::RateLimitAllowances => false,
        }
    }
}

#[cfg(test)]
#[path = "state_left_behind_tests.rs"]
mod tests;
