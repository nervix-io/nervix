//! What a planned change adds to the memory of its servers, beside the room they have for it.
//!
//! Layer: decisions.
//! - **Owns.** Which servers run the units of a memory plan and gain them from the change, which
//!   nodes of the change an operator is shown, and which other server has the room where the chosen
//!   one has not.
//! - **Depends on.** The memory plans, the schedules before and after the change, the room of the
//!   servers and the graph's node rules.
//! - **Must not know.** Why the scheduler chose a server, where a reading comes from, or how an
//!   assessment is stored, shown or worded.
//!
//! Only a unit's owner counts. A replica of a relay with materialized state keeps its rows in memory
//! too, and an assessment leaves that copy out. What is planned for a schedule names the servers that
//! keep one, so that whoever measures it knows whom to ask.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use std::{
    collections::{BTreeMap, BTreeSet, btree_map::Entry},
    num::NonZeroU64,
};

use error_stack::{Report, ResultExt as _};
use meticulous::OptionExt as _;
use nervix_models::{
    AssessedNode, ClusterNodeName, CommittedNodeRecord, CrowdedParametrizer, DomainName,
    MemoryAssessment, Model, NodeMemoryPlan, NodePlacement, NodeRef, NodeUnitRef, PlannedMemory,
    PlannedServerRoom, PlannedUnitRun, PlannedUnits, ScheduledDomain, Unit, UnitsOnServer,
};

use super::{
    RegistryError,
    graph::ActiveGraph,
    memory_fit::{AddedMemory, ServerMemory},
    memory_planning::{GraphMemory, MemoryPlanningError},
};

/// A change that has been planned and not yet made.
#[derive(Debug, Clone, Copy)]
pub(crate) struct PlannedChange<'a> {
    /// The schedule the change leaves.
    pub scheduled: &'a ScheduledDomain,
    pub memory: ServerMemory<'a>,
    /// The servers that take new units.
    pub candidates: &'a BTreeSet<ClusterNodeName>,
    /// The committed record of each of them, which node rules select by.
    pub records: &'a BTreeMap<ClusterNodeName, CommittedNodeRecord>,
}

/// The plan of every node of `scheduled` that holds anything, with the servers that run its units,
/// and the servers that keep a replica in memory. `live_nodes` are the servers that run the nodes
/// every server runs.
pub(crate) fn placed_memory(
    scheduled: &ScheduledDomain,
    live_nodes: &[ClusterNodeName],
) -> error_stack::Result<PlacedMemory, MemoryPlanningError> {
    let memory = GraphMemory::of_schedule(scheduled)?;
    let mut plans = Vec::new();
    for plan in memory.plans() {
        let everywhere = memory.runs_everywhere(plan.node());
        let units = UnitServers {
            placement: scheduled.placement.of(plan.node()),
            everywhere: everywhere.then_some(live_nodes),
        };
        plans.push(units.placed(plan, |_, _| false)?);
    }
    Ok(PlacedMemory {
        plans,
        crowded: memory.crowded().cloned().collect(),
        replicas: replicas_in_memory(scheduled),
    })
}

/// The relays with materialized state that each server keeps a replica of. The replicas of other
/// kinds of state are files.
fn replicas_in_memory(scheduled: &ScheduledDomain) -> BTreeMap<ClusterNodeName, BTreeSet<NodeRef>> {
    let mut replicas = BTreeMap::<_, BTreeSet<_>>::new();
    for placed in scheduled.nodes() {
        let Model::Relay(relay) = placed.node.config.as_ref() else {
            continue;
        };
        if relay.materialized_state.is_none() {
            continue;
        }
        for unit in placed.placement.units.values() {
            for server in &unit.assigned_nodes {
                // The owner's rows are the ones that are planned for.
                if unit.execution_node() != Some(server) {
                    let kept = replicas.entry(server.clone()).or_default();
                    kept.insert(placed.identity());
                }
            }
        }
    }
    replicas
}

/// What a schedule is planned to hold on its servers.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct PlacedMemory {
    /// In order of the nodes' identities.
    pub plans: Vec<NodeMemoryPlan>,
    pub crowded: Vec<CrowdedParametrizer>,
    /// The nodes whose rows each server keeps in memory as a replica, which no plan counts.
    pub replicas: BTreeMap<ClusterNodeName, BTreeSet<NodeRef>>,
}

impl PlacedMemory {
    /// Every server that holds something for the schedule once its units run, which is one that runs
    /// a unit of a planned node or keeps a replica in memory, with the nodes it keeps a replica of.
    pub(crate) fn expected_servers(&self) -> BTreeMap<ClusterNodeName, BTreeSet<NodeRef>> {
        let mut servers = self.replicas.clone();
        for server in self.plans.iter().flat_map(NodeMemoryPlan::servers) {
            if !servers.contains_key(server) {
                servers.insert(server.clone(), BTreeSet::new());
            }
        }
        servers
    }
}

/// The servers that run the units of one node.
struct UnitServers<'a> {
    placement: &'a NodePlacement,
    /// The servers that each run the node's one unit, when every server does.
    everywhere: Option<&'a [ClusterNodeName]>,
}

impl UnitServers<'_> {
    /// `plan` with the server of each unit. `added` tells whether the change adds a unit to one.
    fn placed(
        &self,
        plan: &NodeMemoryPlan,
        added: impl Fn(Unit, &ClusterNodeName) -> bool,
    ) -> error_stack::Result<NodeMemoryPlan, MemoryPlanningError> {
        let mut parts = plan.clone().into_parts();
        if let PlannedUnits::Scheduled { runs } = &mut parts.units {
            // Both the runs and the scheduled units are in the order of the units, so a run that a
            // unit has passed holds none of the later ones.
            let mut runs = runs.iter_mut();
            let mut run = runs.next();
            for (unit, scheduled) in &self.placement.units {
                while let Some(passed) = &run
                    && !passed.range.contains(*unit)
                {
                    run = runs.next();
                }
                let Some(run) = &mut run else {
                    break;
                };
                match self.everywhere {
                    Some(servers) => {
                        for server in servers {
                            count_unit(run, server, added(*unit, server));
                        }
                    }
                    None => {
                        if let Some(server) = scheduled.execution_node() {
                            count_unit(run, server, added(*unit, server));
                        }
                    }
                }
            }
        }
        let node = plan.node();
        NodeMemoryPlan::new(parts)
            .change_context_lazy(|| MemoryPlanningError::Plan { node: node.clone() })
    }
}

/// Counts one more unit of `run` on `server`, and one more the change adds there when it is one.
fn count_unit(run: &mut PlannedUnitRun, server: &ClusterNodeName, is_added: bool) {
    let added = u64::from(is_added);
    match run.servers.entry(server.clone()) {
        Entry::Vacant(entry) => {
            entry.insert(UnitsOnServer {
                units: NonZeroU64::MIN,
                added,
            });
        }
        Entry::Occupied(mut entry) => {
            let on_server = entry.get_mut();
            on_server.units = on_server
                .units
                .checked_add(1)
                .assured("the counted units are held in memory one by one");
            on_server.added = on_server
                .added
                .checked_add(added)
                .assured("no more units are added than are counted above");
        }
    }
}

/// Whether every unit runs on the server it ran on.
fn stayed(before: &NodePlacement, after: &NodePlacement) -> bool {
    if before.units.len() != after.units.len() {
        return false;
    }
    for ((unit, ran), (same_unit, runs)) in before.units.iter().zip(&after.units) {
        if unit != same_unit || ran.execution_node() != runs.execution_node() {
            return false;
        }
    }
    true
}

/// Looks for another server with the room for a node that its own server lacks.
struct RoomElsewhere<'a> {
    change: PlannedChange<'a>,
    plans: &'a GraphMemory,
    /// What the change adds to each server.
    added: BTreeMap<ClusterNodeName, PlannedMemory>,
    /// The servers that node rules leave to the nodes they constrain.
    admitted: BTreeMap<NodeRef, BTreeSet<ClusterNodeName>>,
    /// The members of each unit's hard group.
    groups: BTreeMap<&'a NodeUnitRef, &'a [NodeUnitRef]>,
}

impl<'a> RoomElsewhere<'a> {
    /// The units that leave `server` when the added units of `plan` there do: those, and all that a
    /// hard group keeps with them.
    fn leaving(
        &self,
        plan: &NodeMemoryPlan,
        added: &AddedMemory<'_>,
        server: &ClusterNodeName,
    ) -> BTreeSet<NodeUnitRef> {
        let mut leaving = BTreeSet::new();
        for (unit, scheduled) in &self.change.scheduled.placement.of(plan.node()).units {
            if scheduled.execution_node() != Some(server) {
                continue;
            }
            let unit = NodeUnitRef::new(plan.node().clone(), *unit);
            let Some(figure) = added.of_unit(&unit) else {
                continue;
            };
            if !figure.adds_to(server) {
                continue;
            }
            match self.groups.get(&unit) {
                Some(members) => leaving.extend(members.iter().cloned()),
                None => {
                    leaving.insert(unit);
                }
            }
        }
        leaving
    }

    fn admits(&self, server: &ClusterNodeName, units: &BTreeSet<NodeUnitRef>) -> bool {
        for unit in units {
            if let Some(admitted) = self.admitted.get(&unit.node)
                && !admitted.contains(server)
            {
                return false;
            }
        }
        true
    }

    /// The server that `units` leave the most room on when they go there from `server` together,
    /// among those that may take them and have the room. The first by name where several leave as
    /// much.
    fn find(
        &self,
        units: &BTreeSet<NodeUnitRef>,
        server: &ClusterNodeName,
    ) -> Option<ClusterNodeName> {
        let mut planned = PlannedMemory::NOTHING;
        for unit in units {
            if let Some(plan) = self.plans.plan(&unit.node)
                && let Some(of_unit) = plan.planned_for(unit.unit)
            {
                planned = planned.plus(of_unit);
            }
        }
        let mut found: Option<(u64, &ClusterNodeName)> = None;
        for candidate in self.change.candidates {
            if candidate == server || !self.admits(candidate, units) {
                continue;
            }
            let Some(PlannedServerRoom::Read(room)) = self.change.memory.rooms.get(candidate)
            else {
                continue;
            };
            let there = match self.added.get(candidate) {
                Some(added) => added.plus(planned),
                None => planned,
            };
            let Some(left) = room.bytes.checked_sub(there.known_bytes()) else {
                continue;
            };
            if found.is_none_or(|(most, _)| left > most) {
                found = Some((left, candidate));
            }
        }
        found.map(|(_, server)| server.clone())
    }
}

impl ActiveGraph {
    /// What `change`, which leaves this graph, adds to the memory of its servers.
    pub(crate) fn assess_memory(
        &self,
        domain: &DomainName,
        change: PlannedChange<'_>,
    ) -> Result<MemoryAssessment, Report<RegistryError>> {
        let refused = || RegistryError::MemoryPlan {
            domain: domain.clone(),
        };
        let PlannedChange {
            scheduled,
            memory:
                ServerMemory {
                    rooms,
                    base,
                    live_nodes,
                },
            candidates,
            records,
        } = change;
        let plans = GraphMemory::of_schedule(scheduled).change_context_lazy(refused)?;
        let added = AddedMemory::new(&plans, base).change_context_lazy(refused)?;
        let mut nodes = Vec::new();
        for plan in plans.plans() {
            let node = plan.node();
            let everywhere = plans.runs_everywhere(node);
            let placement = scheduled.placement.of(node);
            if let Some(base) = base
                && let Some(before) = added.base_plans().and_then(|plans| plans.plan(node))
                && before == plan
                && (everywhere || stayed(base.placement.of(node), placement))
            {
                continue;
            }
            let units = UnitServers {
                placement,
                everywhere: everywhere.then_some(live_nodes),
            };
            let placed = units
                .placed(plan, |unit, server| {
                    let unit = NodeUnitRef::new(node.clone(), unit);
                    added
                        .of_unit(&unit)
                        .is_some_and(|figure| figure.adds_to(server))
                })
                .change_context_lazy(refused)?;
            nodes.push(AssessedNode {
                plan: placed,
                elsewhere: BTreeMap::new(),
            });
        }
        let mut servers = rooms.clone();
        for AssessedNode { plan, elsewhere: _ } in &nodes {
            for server in plan.servers() {
                servers
                    .entry(server.clone())
                    .or_insert_with(|| PlannedServerRoom::NotRead {
                        reason: "the node is not live".to_string(),
                    });
            }
        }
        let mut sums = BTreeMap::new();
        let mut short = Vec::new();
        for (server, room) in &servers {
            let mut sum = PlannedMemory::NOTHING;
            for AssessedNode { plan, elsewhere: _ } in &nodes {
                sum = sum.plus(plan.added_to(server).planned);
            }
            if let PlannedServerRoom::Read(room) = room
                && sum.beyond(room.bytes).is_some()
            {
                short.push(server.clone());
            }
            sums.insert(server.clone(), sum);
        }
        if !short.is_empty() {
            let mut groups = BTreeMap::new();
            for group in &scheduled.schedule.placement_groups {
                for member in &group.members {
                    groups.insert(member, group.members.as_slice());
                }
            }
            let room_elsewhere = RoomElsewhere {
                change,
                plans: &plans,
                added: sums,
                admitted: self.node_rule_targets(domain, records, candidates)?,
                groups,
            };
            for AssessedNode { plan, elsewhere } in &mut nodes {
                if plans.runs_everywhere(plan.node()) {
                    continue;
                }
                for server in &short {
                    let leaving = room_elsewhere.leaving(plan, &added, server);
                    if leaving.is_empty() {
                        continue;
                    }
                    if let Some(found) = room_elsewhere.find(&leaving, server) {
                        elsewhere.insert(server.clone(), found);
                    }
                }
            }
        }
        let mut crowded = Vec::new();
        for parametrizer in plans.crowded() {
            let before = match added.base_plans() {
                Some(base) => base.crowding(&parametrizer.parametrizer),
                None => None,
            };
            if before != Some(parametrizer) {
                crowded.push(parametrizer.clone());
            }
        }
        Ok(MemoryAssessment {
            nodes,
            servers,
            crowded,
        })
    }
}

#[cfg(test)]
mod tests;
