//! Selecting the next movable placement group or unit during a node drain, and recording any
//! group or unit that no other live schedulable node may take.
//!
//! Layer: control plane.
//!
//! - **Owns.** Walking a domain's hard placement groups and ungrouped units in canonical order
//!   during a drain, skipping past groups or units whose placement node rules admit no other
//!   eligible node, and recording every unmovable group or unit with its blocking rule(s).
//! - **Depends on.** `UnitTargets` for node-rule eligibility and unmovable reasons, and
//!   `SessionServiceImpl` relocation helpers to compute each planned assignment update.
//! - **Must not know.** Consensus commits, interconnect handoffs, or runtime execution.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::collections::BTreeSet;

use ahash::HashSet;
use meticulous::OptionExt as _;
use nervix_interconnect::StoppingNodeUnmoved;
use nervix_models::{ClusterNodeName, DomainName, NodeUnitRef, ScheduledDomain};

use super::{
    super::{
        describe_output::format_placement_unit_nodes,
        ownership_handoff::{AssignmentRelocation, DrainMove, RelocationTargets},
    },
    DrainUnmovedUnits, MovableUnit, SessionServiceImpl, UnitTargets,
};

/// What one drain step of a domain found executing on the drained node.
#[derive(Debug, PartialEq, Eq)]
pub(in crate::application) enum NextDrainStep {
    /// A placement group or independent unit whose assignment moved to another node.
    Move(DrainMove),
    /// A placement group or independent unit executing on the drained node that no other live
    /// schedulable node may take; its assignment and replicas stay untouched.
    Unmovable { label: String, reason: String },
}

/// Inputs shared by one domain pass while searching for the next movable unit during a drain.
pub(super) struct DrainStepInputs<'a> {
    pub(super) domain: &'a DomainName,
    pub(super) desired: &'a ScheduledDomain,
    pub(super) node_id: &'a ClusterNodeName,
    pub(super) live_voters: &'a BTreeSet<ClusterNodeName>,
    pub(super) targets: &'a UnitTargets,
}

/// Mutable tracking updated when a drain encounters units that cannot move.
pub(super) struct DrainLedger<'a> {
    pub(super) failed_units: &'a mut BTreeSet<(DomainName, String)>,
    pub(super) unmoved: &'a mut DrainUnmovedUnits,
    pub(super) outcomes: &'a mut Vec<String>,
}

impl SessionServiceImpl {
    #[cfg(test)]
    pub(super) fn move_next_scheduled_node_for_drain(
        scheduled: &mut ScheduledDomain,
        desired: &ScheduledDomain,
        node_id: &ClusterNodeName,
        live_nodes: &BTreeSet<ClusterNodeName>,
        targets: &UnitTargets,
    ) -> Option<DrainMove> {
        match Self::move_next_scheduled_node_for_drain_excluding(
            scheduled,
            desired,
            node_id,
            live_nodes,
            targets,
            &BTreeSet::new(),
        ) {
            Some(NextDrainStep::Move(drain_move)) => Some(drain_move),
            Some(NextDrainStep::Unmovable { .. }) | None => None,
        }
    }

    /// Advances past any placement group or ungrouped unit executing on `inputs.node_id` that no
    /// replacement node may take, recording each as `NowhereToMove`, and returns the next movable
    /// unit in `inputs.domain` if one exists.
    pub(super) fn next_movable_drain_step(
        next: &mut ScheduledDomain,
        inputs: &DrainStepInputs<'_>,
        ledger: &mut DrainLedger<'_>,
    ) -> Option<DrainMove> {
        let mut excluded = BTreeSet::new();
        for (failed_domain, label) in ledger.failed_units.iter() {
            if failed_domain == inputs.domain {
                excluded.insert(label.clone());
            }
        }
        loop {
            match Self::move_next_scheduled_node_for_drain_excluding(
                next,
                inputs.desired,
                inputs.node_id,
                inputs.live_voters,
                inputs.targets,
                &excluded,
            ) {
                Some(NextDrainStep::Move(drain_move)) => return Some(drain_move),
                Some(NextDrainStep::Unmovable { label, reason }) => {
                    ledger.unmoved.record(StoppingNodeUnmoved::NowhereToMove);
                    excluded.insert(label.clone());
                    ledger
                        .failed_units
                        .insert((inputs.domain.clone(), label.clone()));
                    ledger.outcomes.push(format!(
                        "- domain={} {label} owner={} not moved: {reason}",
                        inputs.domain, inputs.node_id
                    ));
                }
                None => return None,
            }
        }
    }

    pub(super) fn move_next_scheduled_node_for_drain_excluding(
        scheduled: &mut ScheduledDomain,
        desired: &ScheduledDomain,
        node_id: &ClusterNodeName,
        live_nodes: &BTreeSet<ClusterNodeName>,
        targets: &UnitTargets,
        // Failed and unmovable units are keyed by their human-readable label, which is a unit label
        // for a single node and a bracketed member list for a placement group.
        excluded: &BTreeSet<String>,
    ) -> Option<NextDrainStep> {
        if let Some(step) =
            Self::next_drain_group_step(scheduled, desired, node_id, live_nodes, targets, excluded)
        {
            return Some(step);
        }
        Self::next_drain_ungrouped_step(scheduled, desired, node_id, live_nodes, targets, excluded)
    }

    fn next_drain_group_step(
        scheduled: &mut ScheduledDomain,
        desired: &ScheduledDomain,
        node_id: &ClusterNodeName,
        live_nodes: &BTreeSet<ClusterNodeName>,
        targets: &UnitTargets,
        excluded: &BTreeSet<String>,
    ) -> Option<NextDrainStep> {
        let mut groups = desired.schedule.placement_groups.iter().collect::<Vec<_>>();
        groups.sort_by(|left, right| {
            left.members
                .first()
                .map(|member| {
                    (
                        member.node.kind.as_ref(),
                        &member.node.identifier,
                        member.unit,
                    )
                })
                .cmp(&right.members.first().map(|member| {
                    (
                        member.node.kind.as_ref(),
                        &member.node.identifier,
                        member.unit,
                    )
                }))
                .then_with(|| left.members.len().cmp(&right.members.len()))
        });
        for group in groups {
            let label = format!(
                "placement group [{}]",
                format_placement_unit_nodes(&group.members)
            );
            if excluded.contains(&label) {
                continue;
            }
            // A planned move keeps the drained node as a replica of what it handed over, so a drain
            // counts only what the node still runs, for a group as for a unit outside one.
            let mut runs_on_drained_node = false;
            for member in &group.members {
                if let Some(placed) = scheduled.node(&member.node)
                    && placed.unit_execution_node(member.unit) == Some(node_id)
                {
                    runs_on_drained_node = true;
                    break;
                }
            }
            if !runs_on_drained_node {
                continue;
            }
            let group_targets = targets.of_members(&group.members);
            if let Some(drain_move) = Self::relocate_placement_group_assignment(
                scheduled,
                desired,
                group,
                node_id,
                live_nodes,
                RelocationTargets {
                    nodes: &group_targets,
                    former_owner_admitted: targets.admits_group_replica(&group.members, node_id),
                },
                AssignmentRelocation::Planned,
            ) {
                return Some(NextDrainStep::Move(drain_move));
            }
            return Some(NextDrainStep::Unmovable {
                label,
                reason: targets.unmovable_members_reason(&group.members),
            });
        }
        None
    }

    fn next_drain_ungrouped_step(
        scheduled: &mut ScheduledDomain,
        desired: &ScheduledDomain,
        node_id: &ClusterNodeName,
        live_nodes: &BTreeSet<ClusterNodeName>,
        targets: &UnitTargets,
        excluded: &BTreeSet<String>,
    ) -> Option<NextDrainStep> {
        let grouped_members = desired
            .schedule
            .placement_groups
            .iter()
            .flat_map(|group| group.members.iter().cloned())
            .collect::<HashSet<_>>();
        let mut identities = scheduled.schedule.nodes.keys().cloned().collect::<Vec<_>>();
        identities.sort_by(|left, right| {
            left.kind
                .as_ref()
                .cmp(right.kind.as_ref())
                .then_with(|| left.identifier.cmp(&right.identifier))
        });
        for identity in identities {
            let Some(placed) = scheduled.node(&identity) else {
                continue;
            };
            if !desired.schedule.nodes.contains_key(&identity) {
                continue;
            }
            // Each unit the drained node runs moves on its own, in unit order.
            for unit in placed.units_executing_on(node_id) {
                let member = NodeUnitRef::new(identity.clone(), unit);
                if grouped_members.contains(&member) {
                    continue;
                }
                let label = Self::scheduled_unit_label(placed.node, unit);
                if excluded.contains(&label) {
                    continue;
                }
                let unit_targets = targets.of_node(&identity);
                if unit_targets.is_empty() {
                    return Some(NextDrainStep::Unmovable {
                        label,
                        reason: targets.unmovable_node_reason(&identity),
                    });
                }
                let desired_unit = desired.placement.unit(&member);
                if let Some(desired_unit) = desired_unit
                    && desired_unit
                        .assigned_nodes
                        .iter()
                        .any(|assigned| assigned == node_id)
                {
                    continue;
                }

                let placement = scheduled
                    .placement
                    .of_mut(&identity)
                    .verified("the unit was read from the placement of this same node");
                let node = scheduled
                    .schedule
                    .nodes
                    .get(&identity)
                    .verified("the identity was read from these same nodes");
                if let Some(drain_move) = Self::relocate_scheduled_unit_assignment(
                    MovableUnit {
                        node,
                        placement,
                        unit,
                    },
                    desired_unit,
                    node_id,
                    live_nodes,
                    RelocationTargets {
                        nodes: unit_targets,
                        former_owner_admitted: targets.admits_replica(&identity, node_id),
                    },
                    AssignmentRelocation::Planned,
                ) {
                    return Some(NextDrainStep::Move(drain_move));
                }
                return Some(NextDrainStep::Unmovable {
                    label,
                    reason: targets.unmovable_node_reason(&identity),
                });
            }
        }
        None
    }
}
