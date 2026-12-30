//! Pure schedule assignment, drain-move selection, failover and existing-schedule merging.
//!
//! Layer: control plane.
//!
//! - **Owns.** Choosing the next unit or placement group a drain moves, rewriting unit and group
//!   assignments during planned moves and failovers, merging preserved assignments into a new
//!   schedule, and narrowing each node's eligible targets by node rules.
//! - **Depends on.** The scheduled-domain vocabulary, placement-group indexing, ownership-handoff
//!   relocation rules and the registry's node-rule target resolution.
//! - **Must not know.** Consensus proposals, interconnect exchanges or how runtime tasks execute.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::collections::{BTreeMap, BTreeSet};

use ahash::HashSet;
use meticulous::OptionExt as _;
use nervix_models::{
    ClusterNodeName, CommittedNodeRecord, DomainName, DomainPlacement, NodePlacement, NodeRef,
    NodeUnitRef, PlacementGroup, ScheduledDomain, ScheduledNode, ScheduledUnit, Unit,
};

use super::SessionServiceImpl;
use crate::{
    application::{
        describe_output::format_placement_unit_nodes,
        ownership_handoff::{AssignmentRelocation, DrainMove},
        placement_groups::PlacementGroupIndex,
    },
    registry::{ActiveGraph, RegistryError, assign_server_listener_nodes},
};

/// A retained exact-unit component stays put only while every member still agrees on a live owner.
fn common_live_group_primary(
    members: &[NodeUnitRef],
    placement: &DomainPlacement,
    live_nodes: &BTreeSet<ClusterNodeName>,
) -> Option<ClusterNodeName> {
    let units = members
        .iter()
        .map(|member| placement.unit(member))
        .collect::<Option<Vec<_>>>()?;
    let primary = units.first()?.primary_node.as_ref()?;
    if live_nodes.contains(primary)
        && units.iter().all(|unit| {
            unit.primary_node.as_ref() == Some(primary) && unit.assigned_nodes.contains(primary)
        })
    {
        Some(primary.clone())
    } else {
        None
    }
}

/// One unit of a scheduled node, with the placement a move of it rewrites.
struct MovableUnit<'a> {
    node: &'a ScheduledNode,
    placement: &'a mut NodePlacement,
    unit: Unit,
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
        Self::move_next_scheduled_node_for_drain_excluding(
            scheduled,
            desired,
            node_id,
            live_nodes,
            targets,
            &BTreeSet::new(),
        )
    }

    pub(super) fn move_next_scheduled_node_for_drain_excluding(
        scheduled: &mut ScheduledDomain,
        desired: &ScheduledDomain,
        node_id: &ClusterNodeName,
        live_nodes: &BTreeSet<ClusterNodeName>,
        targets: &UnitTargets,
        // Failed units are keyed by their human-readable label, which is a node id for a single
        // node and a bracketed member list for a placement group, so this stays a string set.
        excluded: &BTreeSet<String>,
    ) -> Option<DrainMove> {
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
            if runs_on_drained_node {
                return Self::relocate_placement_group_assignment(
                    scheduled,
                    desired,
                    group,
                    node_id,
                    live_nodes,
                    &targets.of_members(&group.members),
                    AssignmentRelocation::Planned,
                );
            }
        }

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
                let Some(desired_unit) = desired.placement.unit(&member) else {
                    continue;
                };
                if desired_unit.assigned_nodes.is_empty()
                    || desired_unit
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
                return Self::relocate_scheduled_unit_assignment(
                    MovableUnit {
                        node,
                        placement,
                        unit,
                    },
                    Some(desired_unit),
                    node_id,
                    live_nodes,
                    targets.of_node(&identity),
                    AssignmentRelocation::Planned,
                );
            }
        }
        None
    }

    /// How drain and failover outcomes name one unit of a scheduled node: its kind and name, and
    /// the partition or instance it is when the node has several units.
    fn scheduled_unit_label(node: &ScheduledNode, unit: Unit) -> String {
        format!(
            "{} {}{}",
            node.kind().as_ref(),
            node.identifier.as_str(),
            unit.label_suffix()
        )
    }

    /// The cluster node that a hard colocation group stays on while its work leaves
    /// `unavailable_node_id`: the live one that runs all of its `members`. After a failure it is also
    /// the one live node that runs some of them, if it is among `target_nodes` and so takes the rest.
    ///
    /// A change that commits between the loss of a node and its failover can add a member to the group
    /// that was lost there. That member runs, so the others join it. To move it along would force it
    /// off a live owner, which is asked for no state and refuses the rows still on their way to it.
    fn node_a_group_stays_on<'a>(
        members: &[&'a ScheduledUnit],
        unavailable_node_id: &ClusterNodeName,
        live_nodes: &BTreeSet<ClusterNodeName>,
        target_nodes: &BTreeSet<ClusterNodeName>,
        relocation: AssignmentRelocation,
    ) -> Option<&'a ClusterNodeName> {
        let mut runs_on = None;
        let mut runs_every_member = true;
        for member in members {
            let Some(owner) = member.primary_node.as_ref() else {
                runs_every_member = false;
                continue;
            };
            if owner == unavailable_node_id || !live_nodes.contains(owner) {
                runs_every_member = false;
                continue;
            }
            match runs_on {
                Some(other) if other != owner => return None,
                Some(_) => {}
                None => runs_on = Some(owner),
            }
        }
        let runs_on = runs_on?;
        if runs_every_member {
            return Some(runs_on);
        }
        match relocation {
            // A planned move takes every member along, and each of them hands its work over.
            AssignmentRelocation::Planned => None,
            AssignmentRelocation::Failure if target_nodes.contains(runs_on) => Some(runs_on),
            AssignmentRelocation::Failure => None,
        }
    }

    fn relocate_placement_group_assignment(
        current: &mut ScheduledDomain,
        desired: &ScheduledDomain,
        group: &PlacementGroup,
        unavailable_node_id: &ClusterNodeName,
        live_nodes: &BTreeSet<ClusterNodeName>,
        target_nodes: &BTreeSet<ClusterNodeName>,
        relocation: AssignmentRelocation,
    ) -> Option<DrainMove> {
        let current_nodes = group
            .members
            .iter()
            .map(|member| current.schedule.nodes.get(&member.node))
            .collect::<Option<Vec<_>>>()?;
        let current_units = group
            .members
            .iter()
            .map(|member| current.placement.unit(member))
            .collect::<Option<Vec<_>>>()?;
        let desired_units = group
            .members
            .iter()
            .map(|member| desired.placement.unit(member))
            .collect::<Option<Vec<_>>>()?;
        let preserved = Self::node_a_group_stays_on(
            &current_units,
            unavailable_node_id,
            live_nodes,
            target_nodes,
            relocation,
        )
        .cloned();
        let desired_target = desired
            .placement
            .group_primary(group)
            .filter(|node| target_nodes.contains(*node))
            .cloned()
            .or_else(|| {
                desired_units
                    .iter()
                    .flat_map(|unit| &unit.assigned_nodes)
                    .find(|node| target_nodes.contains(*node))
                    .cloned()
            });
        // Stateless relays have no replicas. They share the primary with stateful members,
        // but must not disqualify a source's existing state replica from promotion.
        let stateful_units = current_nodes
            .iter()
            .zip(&current_units)
            .filter(|(node, _)| node.keeps_replicated_state())
            .map(|(_, unit)| *unit)
            .collect::<Vec<_>>();
        let replicated = if stateful_units.is_empty() {
            &current_units
        } else {
            &stateful_units
        };
        let common_replica = target_nodes
            .iter()
            .find(|candidate| {
                *candidate != unavailable_node_id
                    && replicated
                        .iter()
                        .all(|unit| unit.assigned_nodes.contains(*candidate))
            })
            .cloned();
        let target = match preserved {
            Some(target) => target,
            None => match relocation.preferred_target(desired_target, common_replica) {
                Some(target) => target,
                None => target_nodes.first()?.clone(),
            },
        };
        let primary_changed = current_units
            .iter()
            .any(|unit| unit.primary_node.as_ref() != Some(&target));
        let promoted_replica = (primary_changed
            && replicated
                .iter()
                .all(|unit| unit.assigned_nodes.contains(&target)))
        .then(|| target.clone());
        struct UnitAssignmentUpdate {
            member: NodeUnitRef,
            assigned_nodes: Vec<ClusterNodeName>,
            transition: Option<nervix_models::OwnershipTransition>,
        }
        let mut updates = Vec::with_capacity(group.members.len());
        for (((member, current_node), current_unit), desired_unit) in group
            .members
            .iter()
            .zip(&current_nodes)
            .zip(&current_units)
            .zip(&desired_units)
        {
            let slots = current_unit
                .assigned_nodes
                .len()
                .max(desired_unit.assigned_nodes.len())
                .max(1);
            let assigned_nodes = relocation.ordered_assignment(
                &target,
                unavailable_node_id,
                live_nodes,
                target_nodes,
                slots,
                desired_unit
                    .assigned_nodes
                    .iter()
                    .chain(&current_unit.assigned_nodes)
                    .chain(target_nodes),
            );
            let transition = match current_unit.primary_node.as_ref() {
                Some(former) if former != &target => Some(relocation.ownership_transition(
                    former.clone(),
                    target.clone(),
                    current_node,
                    current_unit.assigned_nodes.contains(&target),
                )),
                _ => None,
            };
            updates.push(UnitAssignmentUpdate {
                member: member.clone(),
                assigned_nodes,
                transition,
            });
        }
        for UnitAssignmentUpdate {
            member,
            assigned_nodes,
            transition,
        } in updates
        {
            let placement = current
                .placement
                .of_mut(&member.node)
                .verified("every group unit was resolved above");
            if let Some(transition) = transition {
                placement
                    .units
                    .get_mut(&member.unit)
                    .verified("the group unit was resolved above")
                    .ownership_transition = Some(transition);
                if relocation.replaces_owner_state() {
                    placement.begin_wasm_unit_state_generation(member.unit);
                }
            }
            placement.place_unit(member.unit, Some(target.clone()), assigned_nodes);
        }

        let fallback_node = if primary_changed && promoted_replica.is_none() {
            Some(target)
        } else {
            None
        };
        Some(DrainMove {
            label: format!(
                "placement group [{}]",
                format_placement_unit_nodes(&group.members)
            ),
            promoted_replica,
            fallback_node,
        })
    }

    /// Moves `movable` off `unavailable_node_id`, towards where `desired_unit` is placed, and
    /// reports the move. A unit not assigned to that node is left alone.
    fn relocate_scheduled_unit_assignment(
        movable: MovableUnit<'_>,
        desired_unit: Option<&ScheduledUnit>,
        unavailable_node_id: &ClusterNodeName,
        live_nodes: &BTreeSet<ClusterNodeName>,
        target_nodes: &BTreeSet<ClusterNodeName>,
        relocation: AssignmentRelocation,
    ) -> Option<DrainMove> {
        let MovableUnit {
            node,
            placement,
            unit,
        } = movable;
        let current = placement.unit(unit)?.clone();
        if !current.is_assigned_to(unavailable_node_id) {
            return None;
        }

        let label = Self::scheduled_unit_label(node, unit);
        let current_primary = current.primary_node.clone();
        let preserved_live_primary = if let Some(primary) = current_primary.as_ref() {
            let primary_is_available =
                primary != unavailable_node_id && live_nodes.contains(primary);
            if primary_is_available {
                Some(primary.clone())
            } else {
                None
            }
        } else {
            None
        };

        let mut desired_target = None;
        if let Some(desired_unit) = desired_unit
            && let Some(candidate) = desired_unit.primary_node.as_ref()
        {
            let candidate_is_eligible = target_nodes.contains(candidate);
            if candidate_is_eligible {
                desired_target = Some(candidate.clone());
            }
        }
        if desired_target.is_none()
            && let Some(desired_unit) = desired_unit
        {
            for candidate in &desired_unit.assigned_nodes {
                let candidate_is_eligible = target_nodes.contains(candidate);
                if candidate_is_eligible {
                    desired_target = Some(candidate.clone());
                    break;
                }
            }
        }

        let mut existing_replica = None;
        for candidate in &current.assigned_nodes {
            let candidate_is_available = candidate != unavailable_node_id;
            let candidate_is_target_eligible = target_nodes.contains(candidate);
            if candidate_is_available && candidate_is_target_eligible {
                existing_replica = Some(candidate.clone());
                break;
            }
        }

        let target = if let Some(primary) = preserved_live_primary {
            primary
        } else {
            let preferred_target = relocation.preferred_target(desired_target, existing_replica);
            if let Some(preferred_target) = preferred_target {
                preferred_target
            } else {
                target_nodes.first()?.clone()
            }
        };
        let desired_assigned_nodes = match desired_unit {
            Some(desired_unit) => desired_unit.assigned_nodes.as_slice(),
            None => &[],
        };
        let current_assignment_slots = current.assigned_nodes.len();
        let desired_assignment_slots = desired_assigned_nodes.len();
        let assignment_slots = current_assignment_slots
            .max(desired_assignment_slots)
            .max(1);
        let ordered_candidates = desired_assigned_nodes
            .iter()
            .chain(&current.assigned_nodes)
            .chain(target_nodes);
        let assigned_nodes = relocation.ordered_assignment(
            &target,
            unavailable_node_id,
            live_nodes,
            target_nodes,
            assignment_slots,
            ordered_candidates,
        );
        let primary_changed = current_primary.as_ref() != Some(&target);
        let target_was_already_assigned = current.assigned_nodes.contains(&target);
        let promotes_existing_replica = primary_changed && target_was_already_assigned;
        let promoted_replica = if promotes_existing_replica {
            Some(target.clone())
        } else {
            None
        };
        let mut ownership_transition = None;
        if primary_changed && let Some(former_owner) = current_primary {
            ownership_transition = Some(relocation.ownership_transition(
                former_owner,
                target.clone(),
                node,
                promoted_replica.is_some(),
            ));
        }

        if relocation.replaces_owner_state() && ownership_transition.is_some() {
            placement.begin_wasm_unit_state_generation(unit);
        }
        let scheduled = placement
            .units
            .get_mut(&unit)
            .verified("the unit was read from this same placement above");
        if let Some(ownership_transition) = ownership_transition {
            scheduled.ownership_transition = Some(ownership_transition);
        }
        scheduled.primary_node = Some(target.clone());
        scheduled.assigned_nodes = assigned_nodes;

        let fallback_node = if primary_changed && promoted_replica.is_none() {
            Some(target)
        } else {
            None
        };
        Some(DrainMove {
            label,
            promoted_replica,
            fallback_node,
        })
    }

    pub(in crate::application) fn failover_unavailable_scheduled_nodes(
        scheduled: &mut ScheduledDomain,
        desired: Option<&ScheduledDomain>,
        live_nodes: &BTreeSet<ClusterNodeName>,
        targets: &UnitTargets,
    ) -> Vec<DrainMove> {
        let mut moves = Vec::new();
        let target_nodes = targets.schedulable();
        if target_nodes.is_empty() {
            return moves;
        }

        let generated_desired = desired.is_none().then(|| {
            let mut generated = scheduled.clone();
            for (identity, placement) in generated.placement.nodes_mut() {
                let node_targets = targets.of_node(identity);
                for unit in placement.units.values_mut() {
                    let replica_slots = unit.assigned_nodes.len().max(1);
                    unit.assigned_nodes =
                        node_targets.iter().take(replica_slots).cloned().collect();
                    unit.primary_node = unit.assigned_nodes.first().cloned();
                }
            }
            generated
        });
        let desired = desired
            .or(generated_desired.as_ref())
            .verified("the generated schedule is built exactly when no desired schedule was given");

        let groups = scheduled.schedule.placement_groups.clone();
        let desired_groups = PlacementGroupIndex::new(&desired.schedule.placement_groups);
        let mut grouped_members = HashSet::default();
        for group in groups {
            grouped_members.extend(group.members.iter().cloned());
            let group_is_scheduled = group
                .members
                .iter()
                .all(|member| scheduled.schedule.nodes.contains_key(&member.node));
            if !group_is_scheduled {
                continue;
            }
            let mut unavailable_assignment = None;
            for member in &group.members {
                let unit = scheduled
                    .placement
                    .unit(member)
                    .verified("the placement group names a scheduled unit");
                unavailable_assignment = unit
                    .assigned_nodes
                    .iter()
                    .find(|node_id| !live_nodes.contains(*node_id))
                    .cloned();
                if unavailable_assignment.is_some() {
                    break;
                }
            }
            let Some(unavailable_assignment) = unavailable_assignment else {
                continue;
            };
            let unavailable_node_id = match scheduled.placement.group_primary(&group) {
                Some(primary) if !live_nodes.contains(primary) => primary.clone(),
                Some(_) | None => unavailable_assignment,
            };
            let desired_group = desired_groups.find(&group.members).unwrap_or(&group);
            if let Some(failover_move) = Self::relocate_placement_group_assignment(
                scheduled,
                desired,
                desired_group,
                &unavailable_node_id,
                live_nodes,
                &targets.of_members(&group.members),
                AssignmentRelocation::Failure,
            ) {
                moves.push(failover_move);
            }
        }

        let ScheduledDomain {
            schedule,
            placement,
        } = scheduled;
        for (identity, node) in &schedule.nodes {
            if !desired.schedule.nodes.contains_key(identity) {
                continue;
            }
            let Some(node_placement) = placement.of_mut(identity) else {
                continue;
            };
            // Each unit fails over on its own: only the units an unavailable node held move.
            let units = node_placement.units.keys().copied().collect::<Vec<_>>();
            for unit in units {
                let member = NodeUnitRef::new(identity.clone(), unit);
                if grouped_members.contains(&member) {
                    continue;
                }
                let unavailable_node_ids = match node_placement.unit(unit) {
                    Some(scheduled) => scheduled
                        .assigned_nodes
                        .iter()
                        .filter(|node_id| !live_nodes.contains(*node_id))
                        .cloned()
                        .collect::<Vec<_>>(),
                    None => Vec::new(),
                };
                let unit_targets = targets.of_node(identity);
                for unavailable_node_id in unavailable_node_ids {
                    if let Some(failover_move) = Self::relocate_scheduled_unit_assignment(
                        MovableUnit {
                            node,
                            placement: &mut *node_placement,
                            unit,
                        },
                        desired.placement.unit(&member),
                        &unavailable_node_id,
                        live_nodes,
                        unit_targets,
                        AssignmentRelocation::Failure,
                    ) {
                        moves.push(failover_move);
                    }
                }
            }
        }

        moves
    }

    pub(in crate::application) fn merge_existing_schedule_data(
        scheduled: &mut ScheduledDomain,
        existing: Option<&ScheduledDomain>,
        live_node_ids: &[ClusterNodeName],
    ) {
        Self::merge_existing_schedule_data_with_lost_owners(
            scheduled,
            existing,
            live_node_ids,
            LostOwnerPolicy::Relocate,
        );
    }

    pub(in crate::application) fn merge_existing_schedule_data_leaving_lost_owners_to_failover(
        scheduled: &mut ScheduledDomain,
        existing: Option<&ScheduledDomain>,
        live_node_ids: &[ClusterNodeName],
    ) {
        Self::merge_existing_schedule_data_with_lost_owners(
            scheduled,
            existing,
            live_node_ids,
            LostOwnerPolicy::LeaveToFailover,
        );
    }

    fn merge_existing_schedule_data_with_lost_owners(
        scheduled: &mut ScheduledDomain,
        existing: Option<&ScheduledDomain>,
        live_node_ids: &[ClusterNodeName],
        lost_owners: LostOwnerPolicy,
    ) {
        assign_server_listener_nodes(scheduled, live_node_ids);
        let Some(existing) = existing else {
            return;
        };
        let live_node_ids = live_node_ids.iter().cloned().collect::<BTreeSet<_>>();
        let ScheduledDomain {
            schedule,
            placement,
        } = scheduled;

        for (identity, node) in &schedule.nodes {
            let Some(existing_node) = existing.schedule.nodes.get(identity) else {
                continue;
            };
            let Some(rebound) = node.rebinds_wasm_module_of(existing_node) else {
                continue;
            };
            if let Some(node_placement) = placement.of_mut(identity) {
                node_placement
                    .continue_wasm_state_generations_of(existing.placement.of(identity), rebound);
            }
        }

        let mut grouped_members = HashSet::default();
        for group in &schedule.placement_groups {
            let members = &group.members;
            grouped_members.extend(members.iter().cloned());
            let Some(primary) =
                common_live_group_primary(members, &existing.placement, &live_node_ids)
            else {
                continue;
            };
            for member in members {
                let Some(existing_unit) = existing.placement.unit(member) else {
                    continue;
                };
                let Some(desired_unit) = placement.unit_mut(member) else {
                    continue;
                };
                let candidates = existing_unit
                    .assigned_nodes
                    .iter()
                    .chain(&desired_unit.assigned_nodes);
                let assigned_nodes = Self::fill_assignment(
                    vec![primary.clone()],
                    Self::assignment_slots(existing_unit, desired_unit),
                    candidates,
                    &live_node_ids,
                );
                desired_unit.primary_node = Some(primary.clone());
                desired_unit.assigned_nodes = assigned_nodes;
            }
        }

        for (identity, node) in &schedule.nodes {
            if !existing.schedule.nodes.contains_key(identity) {
                continue;
            }
            if Self::scheduled_node_should_follow_desired_assignment(node) {
                continue;
            }
            let Some(node_placement) = placement.of_mut(identity) else {
                continue;
            };
            let existing_placement = existing.placement.of(identity);
            let desired_placement = node_placement.clone();
            let leave_lost_owner = lost_owners == LostOwnerPolicy::LeaveToFailover
                && desired_placement
                    .units
                    .keys()
                    .eq(existing_placement.units.keys());
            for unit in desired_placement.units.keys() {
                if grouped_members.contains(&NodeUnitRef::new(identity.clone(), *unit)) {
                    continue;
                }
                let Some(existing_unit) = existing_placement.unit(*unit) else {
                    continue;
                };
                Self::keep_existing_unit_assignment(
                    MovableUnit {
                        node,
                        placement: &mut *node_placement,
                        unit: *unit,
                    },
                    desired_placement.unit(*unit),
                    existing_unit,
                    &live_node_ids,
                    leave_lost_owner,
                );
            }
        }

        for (identity, node_placement) in placement.nodes_mut() {
            let existing_placement = existing.placement.of(identity);
            for (unit, scheduled) in &mut node_placement.units {
                let Some(existing_unit) = existing_placement.unit(*unit) else {
                    continue;
                };
                if scheduled.primary_node == existing_unit.primary_node {
                    scheduled.ownership_transition = existing_unit.ownership_transition.clone();
                }
            }
        }
    }

    /// How many servers a unit is assigned to: as many as the scheduler would give it now, and
    /// never fewer than it has, so no copy is given up because fewer are asked for.
    fn assignment_slots(existing_unit: &ScheduledUnit, desired_unit: &ScheduledUnit) -> usize {
        existing_unit
            .assigned_nodes
            .len()
            .max(desired_unit.assigned_nodes.len())
            .max(1)
    }

    /// Gives `assigned`, the servers a unit stays on, further live servers of `candidates` until
    /// the unit has `slots` of them.
    ///
    /// A unit can lack copies while every server it has is live: too few servers could take one
    /// when it was placed, or when the server of a copy was lost, or more copies are asked for
    /// since. The servers it has never change for that.
    fn fill_assignment<'a>(
        mut assigned: Vec<ClusterNodeName>,
        slots: usize,
        candidates: impl IntoIterator<Item = &'a ClusterNodeName>,
        live_node_ids: &BTreeSet<ClusterNodeName>,
    ) -> Vec<ClusterNodeName> {
        for candidate in candidates {
            if assigned.len() >= slots {
                break;
            }
            // The scan covers one unit's servers, which are at most one more than its replicas.
            if live_node_ids.contains(candidate) && !assigned.contains(candidate) {
                assigned.push(candidate.clone());
            }
        }
        assigned
    }

    /// Keeps where `existing_unit`, the committed placement of `movable`, already placed it while
    /// every node it is assigned to is live, and only gives it the replicas it lacks on nodes
    /// where `desired_unit` is placed. Otherwise moves it off each unavailable node towards where
    /// `desired_unit` is placed, unless `leave_lost_owner` reserves a lost owner's unit for
    /// failover without starting a new guest-state lifetime.
    fn keep_existing_unit_assignment(
        movable: MovableUnit<'_>,
        desired_unit: Option<&ScheduledUnit>,
        existing_unit: &ScheduledUnit,
        live_node_ids: &BTreeSet<ClusterNodeName>,
        leave_lost_owner: bool,
    ) {
        let MovableUnit {
            node,
            placement,
            unit,
        } = movable;
        if existing_unit.assigned_nodes.is_empty() {
            return;
        }
        let existing_primary_node = existing_unit.primary_node.clone();
        let existing_assigned_nodes = existing_unit.assigned_nodes.clone();
        if leave_lost_owner
            && existing_primary_node
                .as_ref()
                .is_some_and(|owner| !live_node_ids.contains(owner))
        {
            placement.place_unit(unit, existing_primary_node, existing_assigned_nodes);
            return;
        }
        let every_assigned_node_is_live = existing_assigned_nodes
            .iter()
            .all(|node_id| live_node_ids.contains(node_id));
        if every_assigned_node_is_live {
            let assigned_nodes = match desired_unit {
                Some(desired_unit) => Self::fill_assignment(
                    existing_assigned_nodes,
                    Self::assignment_slots(existing_unit, desired_unit),
                    &desired_unit.assigned_nodes,
                    live_node_ids,
                ),
                None => existing_assigned_nodes,
            };
            placement.place_unit(unit, existing_primary_node, assigned_nodes);
            return;
        }

        let target_nodes = match desired_unit {
            Some(desired_unit) => desired_unit
                .assigned_nodes
                .iter()
                .filter(|node_id| live_node_ids.contains(*node_id))
                .cloned()
                .collect::<BTreeSet<_>>(),
            None => BTreeSet::new(),
        };
        let (desired_primary_node, desired_assigned_nodes) = match desired_unit {
            Some(desired_unit) => (
                desired_unit.primary_node.clone(),
                desired_unit.assigned_nodes.clone(),
            ),
            None => (None, Vec::new()),
        };
        let unavailable_nodes = existing_assigned_nodes
            .iter()
            .filter(|node_id| !live_node_ids.contains(*node_id))
            .cloned()
            .collect::<Vec<_>>();
        placement.place_unit(unit, existing_primary_node, existing_assigned_nodes);
        let mut relocated = false;
        for unavailable_node_id in unavailable_nodes {
            if Self::relocate_scheduled_unit_assignment(
                MovableUnit {
                    node,
                    placement: &mut *placement,
                    unit,
                },
                desired_unit,
                &unavailable_node_id,
                live_node_ids,
                &target_nodes,
                AssignmentRelocation::Failure,
            )
            .is_some()
            {
                relocated = true;
            }
        }
        if !relocated {
            placement.place_unit(unit, desired_primary_node, desired_assigned_nodes);
        }
    }

    fn scheduled_node_should_follow_desired_assignment(node: &ScheduledNode) -> bool {
        node.executes_on_every_cluster_node()
    }
}

/// How [`SessionServiceImpl::merge_existing_schedule_data_with_lost_owners`] treats a retained
/// unit whose committed owner is not live.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LostOwnerPolicy {
    /// Relocate the unit off the unavailable owner through forced recovery.
    Relocate,
    /// Keep the unit on its committed owner and replicas for failover to move later, without
    /// advancing its guest-state generation.
    LeaveToFailover,
}

/// The cluster nodes a unit may move to on a failover or a drain: every schedulable node, narrowed
/// for each runtime node a node rule constrains to the ones its winning requirements admit.
pub(in crate::application) struct UnitTargets {
    schedulable: BTreeSet<ClusterNodeName>,
    constrained: BTreeMap<NodeRef, BTreeSet<ClusterNodeName>>,
}

impl UnitTargets {
    /// Targets for a schedule no node rule constrains.
    pub(in crate::application) fn unconstrained(schedulable: BTreeSet<ClusterNodeName>) -> Self {
        Self {
            schedulable,
            constrained: BTreeMap::new(),
        }
    }

    /// Targets narrowed by the node rules of `graph`, judged by the committed `records`.
    pub(in crate::application) fn of_graph(
        graph: &ActiveGraph,
        domain: &DomainName,
        records: &BTreeMap<ClusterNodeName, CommittedNodeRecord>,
        schedulable: BTreeSet<ClusterNodeName>,
    ) -> error_stack::Result<Self, RegistryError> {
        let constrained = graph.node_rule_targets(domain, records, &schedulable)?;
        Ok(Self {
            schedulable,
            constrained,
        })
    }

    pub(in crate::application) fn schedulable(&self) -> &BTreeSet<ClusterNodeName> {
        &self.schedulable
    }

    /// Where a unit of `node` may move.
    pub(in crate::application) fn of_node(&self, node: &NodeRef) -> &BTreeSet<ClusterNodeName> {
        match self.constrained.get(node) {
            Some(admitted) => admitted,
            None => &self.schedulable,
        }
    }

    /// Where a hard colocation group may move: the nodes every member may move to.
    pub(in crate::application) fn of_members(
        &self,
        members: &[NodeUnitRef],
    ) -> BTreeSet<ClusterNodeName> {
        let mut targets = self.schedulable.clone();
        for member in members {
            let admitted = self.of_node(&member.node);
            targets.retain(|node| admitted.contains(node));
        }
        targets
    }
}
