//! The units of a graph that have a server before a change ranks the others.
//!
//! Layer: decisions.
//! - **Owns.** Which units a change leaves where they run, the server a hard colocation group keeps
//!   when it gains a member, which units take over work from one that runs, which of them the change
//!   leaves to failover, and which servers a unit that has one is assigned to.
//! - **Depends on.** The schedule in force, the live servers and those of them that take new units,
//!   the units the change schedules, the graph's hard colocation groups and its node rules.
//! - **Must not know.** In which order servers are ranked, what a unit holds, or how a unit moves.
//!
//! A change is placed around what already runs. What it adds is ranked by where its neighbours are,
//! not by where a cluster without any of them would put them.
//!
//! A unit takes over work when it runs on a server it cannot stay on, or when it is another instance
//! of an ingestor that runs and shares its input from then on. A preview names the server such a
//! unit goes to, so a previewed change decides it before anything a preview's identity leaves out.
//!
//! A server that is lost can neither drain nor hand over what it runs. The change is still placed
//! around the server each of its units would go to, but the units themselves stay as they are until
//! the change has ended and failover moves them.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use std::collections::{BTreeMap, BTreeSet};

use ahash::HashMap;
use nervix_models::{
    ClusterNodeName, CommittedNodeRecord, DomainPlacement, ModelKind, NodeRef, NodeUnitRef,
    ScheduledUnit, Unit,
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
    /// The servers that have a unit of each hard group and take new ones of it.
    group_servers: BTreeMap<usize, Vec<ClusterNodeName>>,
    /// The server of each unit outside those groups whose move is settled.
    moves: BTreeMap<NodeUnitRef, ClusterNodeName>,
    left_to_failover: BTreeSet<NodeUnitRef>,
}

impl<'a> StandingUnits<'a> {
    /// `units` are all that the change schedules. `candidates` are the servers that take new units. A
    /// live server that is cordoned or about to stop is none of them.
    pub fn decide(
        in_force: Option<&'a DomainPlacement>,
        live_nodes: &'a [ClusterNodeName],
        units: &[NodeUnitRef],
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
            group_servers: BTreeMap::new(),
            moves: BTreeMap::new(),
            left_to_failover: BTreeSet::new(),
        };
        standing.leave_to_failover(units);
        for (group, members) in unit_groups.groups.iter().enumerate() {
            // The servers that take a new member of the group as it is now.
            let mut open = candidates.keys().collect::<BTreeSet<_>>();
            let nodes = members.iter().map(|member| &member.node);
            if let Some(admitted) = node_rules.admitted_by_all(node_matches, nodes) {
                open.retain(|server| admitted.contains(*server));
            }
            if let Some(owner) = standing.owner_of_group(members, &open) {
                standing.group_owners.insert(group, owner.clone());
            }
            let servers = standing.servers_of_group(members, &open);
            standing.group_servers.insert(group, servers);
        }
        standing
    }

    /// The server a hard group stays on: the one live server that runs its members. A member the
    /// group gains joins them, and failover sends one whose own server is lost there too, unless that
    /// server is none of `open`, the servers that take a new member.
    fn owner_of_group(
        &self,
        members: &[NodeUnitRef],
        open: &BTreeSet<&ClusterNodeName>,
    ) -> Option<&'a ClusterNodeName> {
        let mut shared = None;
        let mut gains_member = false;
        for member in members {
            let runs = match self.scheduled(member) {
                Some(unit) => self.live_owner(unit),
                None => None,
            };
            let Some(owner) = runs else {
                gains_member = true;
                continue;
            };
            match shared {
                Some(shared) if shared != owner => return None,
                Some(_) => {}
                None => shared = Some(owner),
            }
        }
        let owner = shared?;
        if gains_member && !open.contains(owner) {
            return None;
        }
        Some(owner)
    }

    /// Those of `open`, the servers that take a new member of a hard group, that have one already, as
    /// its owner or as a replica.
    fn servers_of_group(
        &self,
        members: &[NodeUnitRef],
        open: &BTreeSet<&ClusterNodeName>,
    ) -> Vec<ClusterNodeName> {
        let mut known = BTreeSet::new();
        let mut servers = Vec::new();
        for member in members {
            let Some(unit) = self.scheduled(member) else {
                continue;
            };
            for server in &unit.assigned_nodes {
                if open.contains(server) && known.insert(server) {
                    servers.push(server.clone());
                }
            }
        }
        servers
    }

    /// Notes each of `units` whose owner is lost. A node whose units themselves change, as those of
    /// an ingestor whose input is divided anew, goes where the change places it.
    fn leave_to_failover(&mut self, units: &[NodeUnitRef]) {
        let Some(in_force) = self.in_force else {
            return;
        };
        let mut scheduled = BTreeMap::<&NodeRef, BTreeSet<Unit>>::new();
        for unit in units {
            scheduled.entry(&unit.node).or_default().insert(unit.unit);
        }
        for (node, scheduled) in scheduled {
            let runs = &in_force.of(node).units;
            if !runs.keys().eq(&scheduled) {
                continue;
            }
            for (unit, runs) in runs {
                if let Some(owner) = &runs.primary_node
                    && !self.live_nodes.contains(owner)
                {
                    let unit = NodeUnitRef::new(node.clone(), *unit);
                    self.left_to_failover.insert(unit);
                }
            }
        }
    }

    /// Whether `unit` stays with the server that was lost with it, for failover to move.
    pub fn waits_for_failover(&self, unit: &NodeUnitRef) -> bool {
        self.left_to_failover.contains(unit)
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
    /// unsettled, and so is a group that is not together on one. A unit that no server may take
    /// comes back with the servers it had, and a lost one is no server to go to.
    pub fn settle_moves(
        &mut self,
        moves: &[NodeUnitRef],
        placed: &HashMap<NodeUnitRef, ClusterNodeName>,
    ) {
        for unit in moves {
            let Some(server) = placed.get(unit) else {
                continue;
            };
            if !self.live_nodes.contains(server) {
                continue;
            }
            let Some(group) = self.unit_groups.by_member.get(unit) else {
                self.moves.insert(unit.clone(), server.clone());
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
    /// ones that keep its replicas. The replicas it lacks go to servers that have the rest of its
    /// hard group, and then to the best of `ranked`. It has at least `slots` of them where the
    /// cluster has the servers.
    ///
    /// A failover moves a hard group to one server. With the replicas together, that server has the
    /// state of every member and fetches nothing from another one.
    pub fn assignment(
        &self,
        unit: &NodeUnitRef,
        owner: &ClusterNodeName,
        ranked: &[ClusterNodeName],
        slots: usize,
        admitted: Option<&BTreeSet<ClusterNodeName>>,
    ) -> Vec<ClusterNodeName> {
        let kept = match self.scheduled(unit) {
            Some(unit) => unit.assigned_nodes.as_slice(),
            None => &[],
        };
        let mut beside: &[ClusterNodeName] = &[];
        if let Some(group) = self.unit_groups.by_member.get(unit)
            && let Some(servers) = self.group_servers.get(group)
        {
            beside = servers;
        }
        let live = kept.iter().filter(|node| {
            let is_admitted = match admitted {
                Some(admitted) => admitted.contains(*node),
                None => true,
            };
            self.live_nodes.contains(node) && is_admitted
        });
        let mut assigned = vec![owner.clone()];
        for node in live.chain(beside).chain(ranked) {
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
