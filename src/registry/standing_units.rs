//! The units of a graph that have a server before a change ranks the others.
//!
//! Layer: decisions.
//! - **Owns.** Which units a change leaves where they run, the server a hard colocation group keeps
//!   when it gains a member, which units take over work from one that runs, and which servers a unit
//!   that has one is assigned to.
//! - **Depends on.** The schedule in force, the live servers and those of them that take new units,
//!   the graph's hard colocation groups and its node rules.
//! - **Must not know.** In which order servers are ranked, what a unit holds, or how a unit moves.
//!
//! A change is placed around what already runs. What it adds is ranked by where its neighbours are,
//! not by where a cluster without any of them would put them.
//!
//! A unit takes over work when it runs on a server it cannot stay on, or when it is another instance
//! of an ingestor that runs and shares its input from then on. A preview names the server such a
//! unit goes to, so a previewed change decides it before anything a preview's identity leaves out.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use std::collections::{BTreeMap, BTreeSet};

use ahash::HashMap;
use nervix_models::{
    ClusterNodeName, CommittedNodeRecord, DomainPlacement, ModelKind, NodeUnitRef, ScheduledUnit,
};

use super::{
    node_rules::{NodeRuleMatches, NodeRules},
    unit_placement::UnitPlacementGroups,
};

/// The units a change has a server for before it ranks the others.
pub(in crate::registry) struct StandingUnits<'a> {
    /// Where the schedule in force runs its units. A domain without one runs none.
    in_force: Option<&'a DomainPlacement>,
    live_nodes: BTreeSet<&'a ClusterNodeName>,
    unit_groups: &'a UnitPlacementGroups,
    /// The server of each hard group that has one, by the group's position.
    group_owners: BTreeMap<usize, ClusterNodeName>,
    /// The server of each unit outside those groups whose move is settled.
    moves: BTreeMap<NodeUnitRef, ClusterNodeName>,
}

impl<'a> StandingUnits<'a> {
    /// `candidates` are the servers that take new units. A live server that is cordoned or about to
    /// stop is none of them.
    pub fn decide(
        in_force: Option<&'a DomainPlacement>,
        live_nodes: &'a [ClusterNodeName],
        candidates: &BTreeMap<ClusterNodeName, CommittedNodeRecord>,
        unit_groups: &'a UnitPlacementGroups,
        node_rules: &NodeRules,
        node_matches: &NodeRuleMatches,
    ) -> Self {
        let mut standing = Self {
            in_force,
            live_nodes: live_nodes.iter().collect(),
            unit_groups,
            group_owners: BTreeMap::new(),
            moves: BTreeMap::new(),
        };
        for (group, members) in unit_groups.groups.iter().enumerate() {
            let owner = standing.owner_of_group(members, candidates, node_rules, node_matches);
            if let Some(owner) = owner {
                standing.group_owners.insert(group, owner.clone());
            }
        }
        standing
    }

    /// The server a hard group stays on: the one live server that runs every member there is
    /// already. A member the group gains joins them, unless that server takes no new unit or the
    /// node rules of the group as it is now do not admit it.
    fn owner_of_group(
        &self,
        members: &[NodeUnitRef],
        candidates: &BTreeMap<ClusterNodeName, CommittedNodeRecord>,
        node_rules: &NodeRules,
        node_matches: &NodeRuleMatches,
    ) -> Option<&'a ClusterNodeName> {
        let mut shared = None;
        let mut gains_member = false;
        for member in members {
            let Some(unit) = self.scheduled(member) else {
                gains_member = true;
                continue;
            };
            let owner = self.live_owner(unit)?;
            match shared {
                Some(shared) if shared != owner => return None,
                Some(_) => {}
                None => shared = Some(owner),
            }
        }
        let owner = shared?;
        if !gains_member {
            return Some(owner);
        }
        if !candidates.contains_key(owner) {
            return None;
        }
        let nodes = members.iter().map(|member| &member.node);
        match node_rules.admitted_by_all(node_matches, nodes) {
            Some(admitted) if !admitted.contains(owner) => None,
            Some(_) | None => Some(owner),
        }
    }

    fn scheduled(&self, unit: &NodeUnitRef) -> Option<&'a ScheduledUnit> {
        self.in_force?.unit(unit)
    }

    fn live_owner(&self, unit: &'a ScheduledUnit) -> Option<&'a ClusterNodeName> {
        unit.execution_node()
            .filter(|owner| self.live_nodes.contains(owner))
    }

    /// The server `unit` has, or none for a unit that has yet to be placed.
    pub fn owner(&self, unit: &NodeUnitRef) -> Option<&ClusterNodeName> {
        if let Some(group) = self.unit_groups.by_member.get(unit) {
            return self.group_owners.get(group);
        }
        if let Some(server) = self.moves.get(unit) {
            return Some(server);
        }
        self.live_owner(self.scheduled(unit)?)
    }

    /// Those of `units` that take over work and have no server yet.
    pub fn unsettled_moves(&self, units: &[NodeUnitRef]) -> Vec<NodeUnitRef> {
        let mut moves = Vec::new();
        for unit in units {
            if self.owner(unit).is_none() && self.takes_over_work(unit) {
                moves.push(unit.clone());
            }
        }
        moves
    }

    fn takes_over_work(&self, unit: &NodeUnitRef) -> bool {
        let Some(in_force) = self.in_force else {
            return false;
        };
        let node = in_force.of(&unit.node);
        match node.unit(unit.unit) {
            Some(scheduled) => scheduled.execution_node().is_some(),
            None => unit.node.kind == ModelKind::Ingestor && !node.units.is_empty(),
        }
    }

    /// Sends each of `moves` where `placed` runs it. A unit that found no server there is left
    /// unsettled, and so is a group that is not together on one.
    pub fn settle_moves(
        &mut self,
        moves: &[NodeUnitRef],
        placed: &HashMap<NodeUnitRef, ClusterNodeName>,
    ) {
        for unit in moves {
            let Some(server) = placed.get(unit) else {
                continue;
            };
            let Some(group) = self.unit_groups.by_member.get(unit) else {
                let ran = self.scheduled(unit).and_then(ScheduledUnit::execution_node);
                if ran != Some(server) {
                    self.moves.insert(unit.clone(), server.clone());
                }
                continue;
            };
            let members = &self.unit_groups.groups[*group];
            if members
                .iter()
                .all(|member| placed.get(member) == Some(server))
            {
                self.group_owners.insert(*group, server.clone());
            }
        }
    }

    /// The servers `unit` is assigned to when `owner` is the one it has: that one, then the live
    /// ones that keep its replicas, then the best of `ranked` for the replicas it lacks. It has at
    /// least `slots` of them where the cluster has the servers.
    pub fn assignment(
        &self,
        unit: &NodeUnitRef,
        owner: &ClusterNodeName,
        ranked: &[ClusterNodeName],
        slots: usize,
    ) -> Vec<ClusterNodeName> {
        let kept = match self.scheduled(unit) {
            Some(unit) => unit.assigned_nodes.as_slice(),
            None => &[],
        };
        let live = kept.iter().filter(|node| self.live_nodes.contains(node));
        let mut assigned = vec![owner.clone()];
        for node in live.chain(ranked) {
            // The assignment never holds more names than the cluster has servers.
            if !assigned.contains(node) {
                assigned.push(node.clone());
            }
        }
        assigned.truncate(slots.max(kept.len()));
        assigned
    }
}

#[cfg(test)]
mod tests;
