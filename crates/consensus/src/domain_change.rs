//! A change of one domain's schedule: what it read, what it writes and what refuses it.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The authoritative inputs captured for one plan, the part of them a change states it
//!   read, the comparison that refuses the change once that part changed, and the one write that
//!   makes the change.
//! - **Depends on.** The domain schedule vocabulary and the applied consensus records.
//! - **Must not know.** How a change was planned, who holds the domain's mutation lease, or how a
//!   node applies what was written.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::collections::{BTreeMap, BTreeSet};

use error_stack::Report;
use nervix_models::{
    ChangeDependencies, ClusterNodeIncarnation, ClusterNodeName, ClusterParameterRecord,
    CommandExecutionReference, CommittedNodeRecord, DomainName, DomainPlacement, DomainSchedule,
    DomainState, DomainStatus, DomainWrites, EndedMove, EndedMoveUnit, EntityLabels, HostnameClaim,
    ModelKind, ModelsWrite, MoveConclusion, MoveId, MovePhase, MoveWrite, NodeRef, NodeUnitRef,
    PlacementGroup, RecordGeneration, ResourceName, ScheduledDomain, ScheduledNode, UnitWrite,
    VhostName,
};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};

use crate::{
    ConsensusConflict, DomainResourcePlanningInputs, ScheduleTopologyInputs, StateMachineData,
    hostname_owners::vhosts_of, schedule_records::ScheduleRecords,
};

mod domain_records;
pub use domain_records::DomainRecords;

/// The generation of every record a captured schedule was read from.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct CapturedGenerations {
    /// Absent for a domain that never had Models.
    models: Option<RecordGeneration>,
    units: BTreeMap<NodeUnitRef, RecordGeneration>,
}

/// Domain-owned authoritative inputs captured together for one plan.
///
/// A plan reads them, and states what its change depends on with [`Self::placement_change`],
/// [`Self::model_change`] or [`Self::guest_state_change`], and with [`Self::depending_on`] for what
/// it depends on besides what it writes. The replicated apply boundary compares
/// only that, record by record: there is deliberately no Raft log revision, so a write that changes
/// nothing a change read cannot make it stale.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DomainPlanningInputs {
    parameters: Option<ClusterParameterRecord>,
    domain: DomainName,
    state: Option<Box<DomainState>>,
    resources: DomainResourcePlanningInputs,
    scheduled: Option<Box<ScheduledDomain>>,
    generations: CapturedGenerations,
    topology: ScheduleTopologyInputs,
}

impl DomainPlanningInputs {
    pub fn parameters(&self) -> Option<&ClusterParameterRecord> {
        self.parameters.as_ref()
    }

    pub fn domain(&self) -> &DomainName {
        &self.domain
    }

    pub fn state(&self) -> Option<&DomainState> {
        self.state.as_deref()
    }

    pub fn resources(&self) -> &DomainResourcePlanningInputs {
        &self.resources
    }

    /// The domain's Models and where its units run, as one revision held them.
    pub fn scheduled(&self) -> Option<&ScheduledDomain> {
        self.scheduled.as_deref()
    }

    /// The domain's Models.
    pub fn schedule(&self) -> Option<&DomainSchedule> {
        Some(&self.scheduled.as_deref()?.schedule)
    }

    /// The Models the domain's committed schedule holds, empty for a domain without one.
    pub fn committed_models(&self) -> nervix_models::ModelIndex {
        match self.schedule() {
            Some(schedule) => schedule.models(),
            None => nervix_models::ModelIndex::new(),
        }
    }

    /// Where the domain's units run.
    pub fn placement(&self) -> Option<&DomainPlacement> {
        Some(&self.scheduled.as_deref()?.placement)
    }

    pub fn topology(&self) -> &ScheduleTopologyInputs {
        &self.topology
    }

    /// The generation the committed record of `unit` has in this capture, absent for a unit the
    /// domain does not schedule.
    pub fn unit_generation(&self, unit: &NodeUnitRef) -> Option<RecordGeneration> {
        self.generations.units.get(unit).copied()
    }

    /// Derive the authoritative state a plan expects after its own pause transition.
    pub fn after_domain_pause(mut self) -> Self {
        if let Some(state) = self.state.as_deref_mut() {
            state.status = DomainStatus::Paused;
        }
        self
    }

    /// Derive the authoritative inputs expected after this plan replaces the domain's state and
    /// leaves it without Models.
    pub fn after_domain_recreation(mut self, state: DomainState) -> Self {
        let cleared = DomainWrites::between(self.scheduled(), None);
        self = self.after_writes(&cleared);
        self.state = Some(Box::new(state));
        self
    }

    /// Derive the catalog expected after creating a resource or editing its labels.
    pub fn after_resource_catalog(mut self, resource: ResourceName, labels: EntityLabels) -> Self {
        self.resources.insert_catalog_entry(resource, labels);
        self
    }

    /// Derive the authoritative inputs expected after a reset of the guest state of `units`, which
    /// writes each of them twice: once to publish the reset and once to admit its new state.
    pub fn after_guest_state_reset(mut self, units: &[NodeUnitRef]) -> Self {
        for unit in units {
            if let Some(generation) = self.generations.units.get_mut(unit) {
                *generation = generation.next().next();
            }
        }
        self
    }

    /// Derive the authoritative inputs expected after a change that made `writes`.
    pub fn after_writes(mut self, writes: &DomainWrites) -> Self {
        self.scheduled = writes.applied_to(self.scheduled()).map(Box::new);
        match &writes.models {
            ModelsWrite::Keep => {}
            ModelsWrite::Replace(_) | ModelsWrite::Clear => {
                self.generations.models = Some(RecordGeneration::after(self.generations.models));
            }
        }
        for (unit, write) in &writes.units {
            match write {
                UnitWrite::Place(_) => {
                    let next = RecordGeneration::after(self.unit_generation(unit));
                    self.generations.units.insert(unit.clone(), next);
                }
                UnitWrite::Remove => {
                    self.generations.units.remove(unit);
                }
            }
        }
        // A unit whose move the change writes takes its next generation once, with its placement
        // when the change places it too.
        for unit in writes.moves.keys() {
            if writes.units.contains_key(unit) {
                continue;
            }
            if let Some(generation) = self.generations.units.get_mut(unit) {
                *generation = generation.next();
            }
        }
        self
    }
}

/// What a change read of one cluster node it places units on or moves them from: every committed
/// fact that decides whether the node may take a unit, and the run that holds a unit's state.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
struct NodeReading {
    member: bool,
    voter: bool,
    cordoned: bool,
    /// Whether the run its record names is recorded lost.
    lost: bool,
    record: Option<Box<CommittedNodeRecord>>,
}

impl ScheduleTopologyInputs {
    fn reading_of(&self, node: &ClusterNodeName) -> NodeReading {
        NodeReading {
            member: self.members.contains(node),
            voter: self.voters.contains(node),
            cordoned: self.cordoned.contains(node),
            lost: self
                .lost_runs
                .as_slice()
                .iter()
                .any(|run| run.node_id() == node),
            record: self.records.get(node).cloned().map(Box::new),
        }
    }
}

/// What a change read of the run of one cluster node it counts on until it commits.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
struct RunReading {
    member: bool,
    /// Whether the run its record names is recorded lost.
    lost: bool,
    /// The run its record names, absent for a node without a record.
    run: Option<ClusterNodeIncarnation>,
}

impl From<&NodeReading> for RunReading {
    fn from(reading: &NodeReading) -> Self {
        Self {
            member: reading.member,
            lost: reading.lost,
            run: reading
                .record
                .as_ref()
                .map(|record| record.record.identity().incarnation()),
        }
    }
}

/// What one change of a domain depends on. The change is refused once any of it changed, and for
/// nothing else.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct DomainReads {
    domain: DomainName,
    /// The domain's lifecycle and configuration.
    state: Option<Box<DomainState>>,
    /// The Models the change was planned from, absent for a domain that never had any.
    models: Option<RecordGeneration>,
    /// Every unit the change writes that the domain already schedules, and every unit it only read.
    #[rkyv(with = rkyv::with::AsVec)]
    units: BTreeMap<NodeUnitRef, RecordGeneration>,
    /// The nodes the change places units on or moves them from.
    nodes: BTreeMap<ClusterNodeName, NodeReading>,
    /// Every other node whose run the change counts on until it commits.
    runs: BTreeMap<ClusterNodeName, RunReading>,
    /// The domain's resource catalog, for a change that read it.
    resources: Option<DomainResourcePlanningInputs>,
    /// The cluster parameters, for a change that read them.
    parameters: Option<ClusterParameterRecord>,
}

/// The nodes whose runs a decision counts on.
#[derive(
    Debug,
    Clone,
    Default,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct CountedNodes {
    /// The nodes it places units on or moves them from, each counted on to keep its work, or to take
    /// new work.
    used: BTreeSet<ClusterNodeName>,
    /// Every other node it counts on to keep its run.
    runs: BTreeSet<ClusterNodeName>,
}

impl CountedNodes {
    /// Every node one of `reads` names.
    pub fn of<'a>(reads: impl IntoIterator<Item = &'a DomainReads>) -> Self {
        let mut counted = Self::default();
        for reads in reads {
            counted.used.extend(reads.nodes.keys().cloned());
            counted.runs.extend(reads.runs.keys().cloned());
        }
        counted
    }

    /// `used` as nodes a decision places units on or moves them from.
    pub fn used(used: impl IntoIterator<Item = ClusterNodeName>) -> Self {
        Self {
            used: used.into_iter().collect(),
            runs: BTreeSet::new(),
        }
    }

    /// Whether the decision places units on `node` or moves them from it.
    pub fn uses(&self, node: &ClusterNodeName) -> bool {
        self.used.contains(node)
    }

    /// Whether the decision counts on the run of `node`.
    pub fn counts_run_of(&self, node: &ClusterNodeName) -> bool {
        self.used.contains(node) || self.runs.contains(node)
    }
}

/// Which input of a change was changed after the change read it.
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    thiserror::Error,
)]
pub enum DomainReadConflict {
    #[error("domain '{}' configuration changed", .0.as_str())]
    Domain(DomainName),
    #[error("domain '{}' resource inputs changed", .0.as_str())]
    Resources(DomainName),
    #[error("domain '{}' schedule changed", .0.as_str())]
    Schedule(DomainName),
    #[error(
        "domain '{domain}' placement of {} '{}'{} changed",
        .unit.node.kind.as_str(),
        .unit.node.identifier.as_str(),
        .unit.unit.label_suffix()
    )]
    Unit {
        domain: DomainName,
        unit: NodeUnitRef,
    },
    #[error("domain '{domain}' membership changed: node '{node}' is used by the change")]
    Membership {
        domain: DomainName,
        node: ClusterNodeName,
    },
    #[error("domain '{domain}' voter set changed: node '{node}' is used by the change")]
    Voters {
        domain: DomainName,
        node: ClusterNodeName,
    },
    #[error("domain '{domain}' node eligibility changed: node '{node}' is used by the change")]
    Eligibility {
        domain: DomainName,
        node: ClusterNodeName,
    },
    #[error("domain '{domain}' run of node '{node}' changed: the change counts on it")]
    Run {
        domain: DomainName,
        node: ClusterNodeName,
    },
    #[error("domain '{}' cluster parameters changed", .0.as_str())]
    Parameters(DomainName),
    /// A vhost of the change claims a hostname that a vhost of another domain began to serve after
    /// the change was planned.
    #[error(
        "vhost '{}' in domain '{}' claims hostname '{hostname}', which vhost '{}' in domain '{}' \
         now serves",
        .vhost.as_str(),
        .domain.as_str(),
        .owner_vhost.as_str(),
        .owner_domain.as_str()
    )]
    Hostname {
        domain: DomainName,
        vhost: VhostName,
        hostname: String,
        owner_domain: DomainName,
        owner_vhost: VhostName,
    },
}

/// What one move a change ends leaves the command that asked for it.
struct EndedOrigin {
    origin: CommandExecutionReference,
    ended: EndedMove,
}

/// One change of a domain's schedule: what it depends on and what it writes.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct DomainChange {
    pub reads: DomainReads,
    pub writes: DomainWrites,
}

impl DomainChange {
    pub fn domain(&self) -> &DomainName {
        self.reads.domain()
    }

    /// Whether the change leaves its domain without Models.
    pub(crate) fn clears_schedule(&self) -> bool {
        match &self.writes.models {
            ModelsWrite::Clear => true,
            ModelsWrite::Keep | ModelsWrite::Replace(_) => false,
        }
    }

    /// Whether the change only records the beginning of planned moves, without changing Models,
    /// unit placements or ending any move. Recording a move's beginning alters nothing the runtime
    /// installs or discards, so it notifies move observers without advancing `runtime_revision`.
    pub(crate) fn records_move_begin_only(&self) -> bool {
        matches!(self.writes.models, ModelsWrite::Keep)
            && self.writes.units.is_empty()
            && !self.writes.moves.is_empty()
            && self
                .writes
                .moves
                .values()
                .all(|write| matches!(write, MoveWrite::Begin(_)))
    }
}

impl DomainReads {
    pub fn domain(&self) -> &DomainName {
        &self.domain
    }

    /// The generation at which the change read the record of `unit`, absent for a unit it did not
    /// read.
    pub fn unit_generation(&self, unit: &NodeUnitRef) -> Option<RecordGeneration> {
        self.units.get(unit).copied()
    }

    pub fn state(&self) -> Option<&DomainState> {
        self.state.as_deref()
    }

    pub fn parameters(&self) -> Option<&ClusterParameterRecord> {
        self.parameters.as_ref()
    }

    /// The domain's resource catalog, for a change that read it.
    pub fn resources(&self) -> Option<&DomainResourcePlanningInputs> {
        self.resources.as_ref()
    }

    /// The nodes whose runs the change counts on.
    pub fn counted_nodes(&self) -> CountedNodes {
        CountedNodes::of([self])
    }

    /// The nodes the change places units on or moves them from.
    #[cfg(test)]
    pub(crate) fn nodes(&self) -> impl Iterator<Item = &ClusterNodeName> {
        self.nodes.keys()
    }

    /// Every other node whose run the change counts on until it commits.
    #[cfg(test)]
    pub(crate) fn runs(&self) -> impl Iterator<Item = &ClusterNodeName> {
        self.runs.keys()
    }

    /// These reads once the change's own plan paused its domain.
    pub fn after_domain_pause(mut self) -> Self {
        if let Some(state) = self.state.as_deref_mut() {
            state.status = DomainStatus::Paused;
        }
        self
    }

    /// Updates a gate-only run read from live to lost for `node`, which left before holding the
    /// gate and is not a node the change places units on or moves them from. Keeping the same run
    /// identity with `lost = true` accepts the commit while that run stays lost and still refuses
    /// it if `node` restarts, its loss is withdrawn, or it leaves cluster membership.
    pub fn record_run_lost(&mut self, node: &ClusterNodeName) {
        if let Some(reading) = self.runs.get_mut(node) {
            reading.lost = true;
        }
    }

    /// The first input `current` holds otherwise than these reads found it.
    fn conflict_with(&self, current: &Self) -> Option<DomainReadConflict> {
        let domain = &self.domain;
        if current.state != self.state {
            return Some(DomainReadConflict::Domain(domain.clone()));
        }
        if current.resources != self.resources {
            return Some(DomainReadConflict::Resources(domain.clone()));
        }
        if current.models != self.models {
            return Some(DomainReadConflict::Schedule(domain.clone()));
        }
        let units = self.units.keys().chain(current.units.keys());
        for unit in units {
            if current.units.get(unit) != self.units.get(unit) {
                return Some(DomainReadConflict::Unit {
                    domain: domain.clone(),
                    unit: unit.clone(),
                });
            }
        }
        let nodes = self.nodes.keys().chain(current.nodes.keys());
        for node in nodes {
            let (Some(read), Some(found)) = (self.nodes.get(node), current.nodes.get(node)) else {
                // Only what uses a node reads it, so a node one side uses alone comes from units
                // that are no longer where the other side found them.
                return Some(DomainReadConflict::Eligibility {
                    domain: domain.clone(),
                    node: node.clone(),
                });
            };
            if found.member != read.member {
                return Some(DomainReadConflict::Membership {
                    domain: domain.clone(),
                    node: node.clone(),
                });
            }
            if found.voter != read.voter {
                return Some(DomainReadConflict::Voters {
                    domain: domain.clone(),
                    node: node.clone(),
                });
            }
            if found != read {
                return Some(DomainReadConflict::Eligibility {
                    domain: domain.clone(),
                    node: node.clone(),
                });
            }
        }
        let runs = self.runs.keys().chain(current.runs.keys());
        for node in runs {
            if current.runs.get(node) != self.runs.get(node) {
                return Some(DomainReadConflict::Run {
                    domain: domain.clone(),
                    node: node.clone(),
                });
            }
        }
        if current.parameters != self.parameters {
            return Some(DomainReadConflict::Parameters(domain.clone()));
        }
        None
    }
}

impl DomainPlanningInputs {
    /// What every change of the domain reads: its lifecycle and its Models.
    fn domain_reads(&self) -> DomainReads {
        DomainReads {
            domain: self.domain.clone(),
            state: self.state.clone(),
            models: self.generations.models,
            units: BTreeMap::new(),
            nodes: BTreeMap::new(),
            runs: BTreeMap::new(),
            resources: None,
            parameters: None,
        }
    }

    /// The generation of every unit `writes` depend on: each unit they change that the domain
    /// already schedules, every unit that runs with a unit they move, and every unit whose node or
    /// whose hard colocation group they define otherwise. An ingestor's units run with one another,
    /// since a move of one carries the state of the whole ingestor, and so do the members of a hard
    /// colocation group, which stay on one node.
    fn written_units(&self, writes: &DomainWrites) -> BTreeMap<NodeUnitRef, RecordGeneration> {
        let mut moved = BTreeSet::new();
        let mut moved_ingestors = BTreeSet::new();
        for (unit, write) in &writes.units {
            if self.moves(unit, write) {
                moved.insert(unit);
                if unit.node.kind == ModelKind::Ingestor {
                    moved_ingestors.insert(&unit.node);
                }
            }
        }
        let redefined = self.redefined_nodes(writes);
        let mut read = writes.units.keys().collect::<BTreeSet<_>>();
        for unit in self.generations.units.keys() {
            if moved_ingestors.contains(&unit.node) || redefined.contains(&unit.node) {
                read.insert(unit);
            }
        }
        for group in self.redefined_groups(writes) {
            read.extend(&group.members);
        }
        if let Some(schedule) = self.schedule() {
            for group in &schedule.placement_groups {
                if group.members.iter().any(|member| moved.contains(member)) {
                    read.extend(&group.members);
                }
            }
        }
        self.read_generations(read)
    }

    /// The generation of each of `units` that the domain schedules.
    fn read_generations<'a>(
        &self,
        units: impl IntoIterator<Item = &'a NodeUnitRef>,
    ) -> BTreeMap<NodeUnitRef, RecordGeneration> {
        let mut generations = BTreeMap::new();
        for unit in units {
            if let Some(generation) = self.unit_generation(unit) {
                generations.insert(unit.clone(), generation);
            }
        }
        generations
    }

    /// Every node `writes` define otherwise, created and dropped ones included.
    fn redefined_nodes<'a>(&'a self, writes: &'a DomainWrites) -> BTreeSet<&'a NodeRef> {
        match (&writes.models, self.schedule()) {
            (ModelsWrite::Keep, _) | (ModelsWrite::Clear, None) => BTreeSet::new(),
            (ModelsWrite::Replace(after), Some(before)) => {
                before.nodes_defined_otherwise_than(after)
            }
            (ModelsWrite::Replace(after), None) => after.nodes.keys().collect(),
            (ModelsWrite::Clear, Some(before)) => before.nodes.keys().collect(),
        }
    }

    /// Every hard colocation group `writes` form: one the domain has after them and did not have,
    /// as the same units, before.
    fn redefined_groups<'a>(&'a self, writes: &'a DomainWrites) -> Vec<&'a PlacementGroup> {
        let ModelsWrite::Replace(after) = &writes.models else {
            return Vec::new();
        };
        let mut kept = BTreeSet::new();
        if let Some(before) = self.schedule() {
            for group in &before.placement_groups {
                kept.insert(&group.members);
            }
        }
        let mut formed = Vec::new();
        for group in &after.placement_groups {
            if !kept.contains(&group.members) {
                formed.push(group);
            }
        }
        formed
    }

    /// Whether `write` leaves `unit` running on other nodes than it runs on.
    fn moves(&self, unit: &NodeUnitRef, write: &UnitWrite) -> bool {
        let before = self.placement().and_then(|placement| placement.unit(unit));
        match (before, write) {
            (Some(before), UnitWrite::Place(after)) => !before.has_same_assignment_as(after),
            (None, UnitWrite::Place(_)) | (Some(_), UnitWrite::Remove) => true,
            (None, UnitWrite::Remove) => false,
        }
    }

    /// The nodes `writes` place units on or move them from: every node a unit they place or move
    /// leaves or takes. A unit whose owner changes hands its state over, so it uses every node it
    /// is assigned to before or after. A listener runs on each of its nodes on its own and hands
    /// nothing over. A unit that goes with its node hands its state to nothing and uses no node.
    fn used_nodes(&self, writes: &DomainWrites) -> BTreeSet<ClusterNodeName> {
        let mut nodes = BTreeSet::new();
        for (unit, write) in &writes.units {
            let Some(scheduled) = self.scheduled_after(writes, &unit.node) else {
                continue;
            };
            let before = self.placement().and_then(|placement| placement.unit(unit));
            let after = match write {
                UnitWrite::Place(after) => Some(after.as_ref()),
                UnitWrite::Remove => None,
            };
            let left = match before {
                Some(before) => before.nodes(),
                None => BTreeSet::new(),
            };
            let taken = match after {
                Some(after) => after.nodes(),
                None => BTreeSet::new(),
            };
            let owner_changes = match (before, after) {
                (Some(before), Some(after)) => before.primary_node != after.primary_node,
                (Some(_), None) | (None, Some(_)) | (None, None) => false,
            };
            if owner_changes && !scheduled.executes_on_every_cluster_node() {
                nodes.extend(left);
                nodes.extend(taken);
            } else {
                nodes.extend(left.symmetric_difference(&taken).cloned());
            }
        }
        nodes
    }

    /// How the domain schedules `node` once `writes` are made, when it still does.
    fn scheduled_after<'a>(
        &'a self,
        writes: &'a DomainWrites,
        node: &NodeRef,
    ) -> Option<&'a ScheduledNode> {
        match &writes.models {
            ModelsWrite::Keep => self.schedule()?.nodes.get(node),
            ModelsWrite::Replace(schedule) => schedule.nodes.get(node),
            ModelsWrite::Clear => None,
        }
    }

    fn node_readings(
        &self,
        nodes: impl IntoIterator<Item = ClusterNodeName>,
    ) -> BTreeMap<ClusterNodeName, NodeReading> {
        let mut readings = BTreeMap::new();
        for node in nodes {
            let reading = self.topology.reading_of(&node);
            readings.insert(node, reading);
        }
        readings
    }

    /// What `writes` that place or move units depend on: the domain, its Models, the units
    /// themselves, the nodes they leave and take, and the cluster parameters.
    fn placement_reads(&self, writes: &DomainWrites) -> DomainReads {
        DomainReads {
            units: self.written_units(writes),
            nodes: self.node_readings(self.used_nodes(writes)),
            parameters: self.parameters,
            ..self.domain_reads()
        }
    }

    /// What `writes` planned from the domain's Models and resources depend on.
    fn model_reads(&self, writes: &DomainWrites) -> DomainReads {
        DomainReads {
            resources: Some(self.resources.clone()),
            ..self.placement_reads(writes)
        }
    }

    /// What a step that makes `writes` of the domain's Models depends on, beside `dependencies`.
    pub(crate) fn model_step_reads(
        &self,
        writes: &DomainWrites,
        dependencies: &ChangeDependencies,
    ) -> DomainReads {
        self.reads_depending_on(self.model_reads(writes), dependencies)
    }

    /// The change that places the domain's units as `after` does, planned from the Models, the
    /// units and the cluster nodes of these inputs.
    pub fn placement_change(&self, after: Option<&ScheduledDomain>) -> DomainChange {
        let writes = DomainWrites::between(self.scheduled(), after);
        DomainChange {
            reads: self.placement_reads(&writes),
            writes,
        }
    }

    /// What a decision made from what the nodes that own `units` reported about them depends on:
    /// where those units are, and the runs that own them.
    pub fn answered_by(&self, units: impl IntoIterator<Item = NodeUnitRef>) -> ChangeDependencies {
        let mut answered = ChangeDependencies::default();
        for unit in units {
            let placed = self.placement().and_then(|placement| placement.unit(&unit));
            if let Some(placed) = placed {
                answered.runs.extend(placed.primary_node.iter().cloned());
            }
            answered.units.insert(unit);
        }
        answered
    }

    /// Whether `dependencies` read in these inputs as they read in `earlier`: every unit keeps the
    /// generation of its committed record and the node that runs it, and every node keeps the run
    /// its record names, its membership and whether that run is recorded lost. A change these inputs
    /// plan to depend on `dependencies` then counts on what a decision from `earlier` counted on,
    /// whatever else the domain changed in between.
    pub fn reads_alike(&self, earlier: &Self, dependencies: &ChangeDependencies) -> bool {
        for unit in &dependencies.units {
            if self.unit_generation(unit) != earlier.unit_generation(unit)
                || self.primary_node(unit) != earlier.primary_node(unit)
            {
                return false;
            }
        }
        for node in &dependencies.runs {
            let run = RunReading::from(&self.topology.reading_of(node));
            let earlier_run = RunReading::from(&earlier.topology.reading_of(node));
            if run != earlier_run {
                return false;
            }
        }
        true
    }

    /// The node that runs `unit`, absent for a unit the domain does not place.
    fn primary_node(&self, unit: &NodeUnitRef) -> Option<&ClusterNodeName> {
        let placed = self.placement()?.unit(unit)?;
        placed.primary_node.as_ref()
    }

    /// `change`, which these inputs planned, as a change that depends on `dependencies` too.
    pub fn depending_on(
        &self,
        mut change: DomainChange,
        dependencies: &ChangeDependencies,
    ) -> DomainChange {
        change.reads = self.reads_depending_on(change.reads, dependencies);
        change
    }

    fn reads_depending_on(
        &self,
        mut reads: DomainReads,
        dependencies: &ChangeDependencies,
    ) -> DomainReads {
        reads
            .units
            .extend(self.read_generations(&dependencies.units));
        for node in &dependencies.runs {
            if !reads.nodes.contains_key(node) {
                let reading = RunReading::from(&self.topology.reading_of(node));
                reads.runs.insert(node.clone(), reading);
            }
        }
        reads
    }

    /// The step of recorded moves that makes `writes`, which reads the domain and exactly the units
    /// it writes: an end, or what a switched move's state became, depends on nothing else.
    pub fn move_step_change(&self, writes: DomainWrites) -> DomainChange {
        let written = writes.units.keys().chain(writes.moves.keys());
        DomainChange {
            reads: DomainReads {
                units: self.read_generations(written),
                ..self.domain_reads()
            },
            writes,
        }
    }

    /// The change that gives the domain the Models and the placement of `after`, planned from
    /// everything [`Self::placement_change`] reads and from the domain's resources.
    pub fn model_change(&self, after: Option<&ScheduledDomain>) -> DomainChange {
        let writes = DomainWrites::between(self.scheduled(), after);
        DomainChange {
            reads: self.model_reads(&writes),
            writes,
        }
    }

    /// The change that records another guest-state lifetime of units `after` leaves where they run.
    pub fn guest_state_change(&self, after: &ScheduledDomain) -> DomainChange {
        let writes = DomainWrites::between(self.scheduled(), Some(after));
        DomainChange {
            reads: DomainReads {
                units: self.written_units(&writes),
                ..self.domain_reads()
            },
            writes,
        }
    }

    /// The change that puts back the whole schedule a failed step found, which `preceding` gives to
    /// a domain without Models. While the step's transaction owns the domain only an observed
    /// partition topology can be written beside the step, and what it derived from the step's
    /// Models goes with them.
    pub(crate) fn rollback(&self, preceding: &DomainWrites) -> DomainChange {
        self.placement_change(preceding.applied_to(None).as_ref())
    }

    /// What [putting back](Self::rollback) the schedule a failed step found depends on.
    pub fn rollback_reads(&self, preceding: &DomainWrites) -> DomainReads {
        self.rollback(preceding).reads
    }

    /// What a step that resets the guest state of `units` depends on: every unit of their nodes,
    /// since a reset waits for no other reset of its node.
    pub(crate) fn reset_reads(&self, units: &[NodeUnitRef]) -> DomainReads {
        let nodes = units.iter().map(|unit| &unit.node).collect::<BTreeSet<_>>();
        let read = self
            .generations
            .units
            .keys()
            .filter(|unit| nodes.contains(&unit.node));
        DomainReads {
            units: self.read_generations(read),
            ..self.domain_reads()
        }
    }

    /// What a step that edits the domain's resource catalog depends on.
    pub(crate) fn catalog_reads(&self) -> DomainReads {
        DomainReads {
            resources: Some(self.resources.clone()),
            parameters: self.parameters,
            ..self.domain_reads()
        }
    }

    /// What a plan that stays incomplete depends on, before it uses any node.
    pub fn planning_reads(&self) -> DomainReads {
        self.catalog_reads()
    }

    /// What starting the domain where its units are depends on: the domain, its Models, every unit
    /// with the nodes that keep it, and the node that will own its clock.
    pub fn start_reads(&self, clock_owner: Option<&ClusterNodeName>) -> DomainReads {
        let mut nodes = clock_owner.into_iter().cloned().collect::<BTreeSet<_>>();
        if let Some(scheduled) = self.scheduled() {
            for placed in scheduled.nodes() {
                // A listener runs on whichever nodes live, so no one of them decides the start.
                if placed.node.executes_on_every_cluster_node() {
                    continue;
                }
                for unit in placed.placement.units.values() {
                    nodes.extend(unit.nodes());
                }
            }
        }
        DomainReads {
            units: self.generations.units.clone(),
            nodes: self.node_readings(nodes),
            parameters: self.parameters,
            ..self.domain_reads()
        }
    }
}

/// Refuses `planned`, what each step of one decision read, once the same decision made now reads
/// `current` instead.
pub(super) fn validate_same_reads(
    planned: &[DomainReads],
    current: &[DomainReads],
) -> error_stack::Result<(), DomainReadConflict> {
    for (planned, current) in planned.iter().zip(current) {
        if let Some(conflict) = planned.conflict_with(current) {
            return Err(Report::new(conflict));
        }
    }
    Ok(())
}

impl StateMachineData {
    /// Every authoritative input a plan of `domain` may read, from this one state.
    pub(super) fn domain_planning_inputs(&self, domain: &DomainName) -> DomainPlanningInputs {
        let mut units = BTreeMap::new();
        for (unit, record) in self.schedule.units(domain) {
            units.insert(unit.clone(), record.generation);
        }
        DomainPlanningInputs {
            parameters: self.parameters,
            domain: domain.clone(),
            state: self.planned_domain_state(domain).map(Box::new),
            resources: self.domain_resource_planning_inputs(domain),
            scheduled: self.schedule.scheduled(domain).map(Box::new),
            generations: CapturedGenerations {
                models: self.schedule.models_generation(domain),
                units,
            },
            topology: self.schedule_topology_inputs(),
        }
    }

    /// The domain's lifecycle and configuration as a plan reads them. A stop's requests, ending and
    /// report decide nothing a transaction plans, and a step after a `STOP` step cannot know how the
    /// stop will end, so the record is no planning input; neither are the domain's labels.
    fn planned_domain_state(&self, domain: &DomainName) -> Option<DomainState> {
        let mut planned = self.domains.get(domain)?.clone();
        planned.stop = None;
        planned.labels = EntityLabels::default();
        Some(planned)
    }

    fn node_reading(&self, node: &ClusterNodeName) -> NodeReading {
        let membership = self.last_membership.membership();
        let member = membership.get_node(node).is_some();
        let voter = membership.voter_ids().any(|voter| voter == *node);
        let record = if member {
            self.node_records.get(node).cloned().map(Box::new)
        } else {
            None
        };
        NodeReading {
            member,
            voter,
            cordoned: voter && self.cordoned_node_ids.contains_key(node),
            lost: member && self.node_losses.contains_key(node),
            record,
        }
    }

    /// Everything `reads` name, as it is in this state.
    fn read_again(&self, reads: &DomainReads) -> DomainReads {
        let domain = &reads.domain;
        let mut units = BTreeMap::new();
        for unit in reads.units.keys() {
            if let Some(record) = self.schedule.unit(domain, unit) {
                units.insert(unit.clone(), record.generation);
            }
        }
        let mut nodes = BTreeMap::new();
        for node in reads.nodes.keys() {
            nodes.insert(node.clone(), self.node_reading(node));
        }
        let mut runs = BTreeMap::new();
        for node in reads.runs.keys() {
            runs.insert(node.clone(), RunReading::from(&self.node_reading(node)));
        }
        DomainReads {
            domain: domain.clone(),
            state: self.planned_domain_state(domain).map(Box::new),
            models: self.schedule.models_generation(domain),
            units,
            nodes,
            runs,
            resources: reads
                .resources
                .as_ref()
                .map(|_| self.domain_resource_planning_inputs(domain)),
            parameters: match reads.parameters {
                Some(_) => self.parameters,
                None => None,
            },
        }
    }

    /// Refuses a change once anything it read changed, naming the first such input.
    pub(super) fn validate_domain_reads(
        &self,
        reads: &DomainReads,
    ) -> error_stack::Result<(), DomainReadConflict> {
        match reads.conflict_with(&self.read_again(reads)) {
            Some(conflict) => Err(Report::new(conflict)),
            None => Ok(()),
        }
    }

    /// The schedule once `change` is made, unless something it read changed or it writes a unit it
    /// did not read.
    pub(super) fn changed_schedule(
        &self,
        change: &DomainChange,
    ) -> error_stack::Result<ScheduleRecords, ConsensusConflict> {
        let domain = change.domain();
        if let Err(conflict) = self.validate_domain_reads(&change.reads) {
            let cause = conflict.current_context().clone();
            return Err(conflict.change_context(ConsensusConflict::DomainReads { cause }));
        }
        let written = change.writes.units.keys().chain(change.writes.moves.keys());
        for unit in written {
            if !change.reads.units.contains_key(unit) && self.schedule.unit(domain, unit).is_some()
            {
                return Err(Report::new(ConsensusConflict::DomainReads {
                    cause: DomainReadConflict::Unit {
                        domain: domain.clone(),
                        unit: unit.clone(),
                    },
                }));
            }
        }
        if let Some(claim) = self.hostname_claim(change) {
            return Err(Report::new(ConsensusConflict::DomainReads {
                cause: DomainReadConflict::Hostname {
                    domain: domain.clone(),
                    vhost: claim.vhost,
                    hostname: claim.hostname,
                    owner_domain: claim.owner.domain,
                    owner_vhost: claim.owner.vhost,
                },
            }));
        }
        let raft_revision = match &self.last_applied_log_id {
            Some(log_id) => log_id.index,
            None => 0,
        };
        match self.schedule.after(domain, &change.writes, raft_revision) {
            Ok(schedule) => Ok(schedule),
            Err(error) => {
                let cause = error.current_context().clone();
                Err(error.change_context(ConsensusConflict::DomainWrites { cause }))
            }
        }
    }

    /// Why `change` cannot be a step of recorded moves, or nothing when it can. A step writes no
    /// Models and begins or switches no move. It ends moves, and it may write a unit only while the
    /// unit's record holds a switched move, to record what became of the move's state: the write
    /// keeps the unit where the move placed it, under the move's transition.
    pub(super) fn move_step_refusal(&self, change: &DomainChange) -> Option<ConsensusConflict> {
        let refusal = || ConsensusConflict::DomainWrites {
            cause: crate::schedule_records::DomainWriteError::NotAMoveStep {
                domain: change.domain().clone(),
            },
        };
        let writes = &change.writes;
        if !matches!(writes.models, ModelsWrite::Keep) {
            return Some(refusal());
        }
        let begins_or_switches = writes
            .moves
            .values()
            .any(|write| !matches!(write, MoveWrite::End { .. }));
        if begins_or_switches {
            return Some(refusal());
        }
        for (unit, write) in &writes.units {
            let UnitWrite::Place(placed) = write else {
                return Some(refusal());
            };
            let Some(record) = self.schedule.unit(change.domain(), unit) else {
                return Some(refusal());
            };
            let switched = record.moving.as_ref().is_some_and(|recorded| {
                recorded.phase == MovePhase::Switched
                    && recorded.unit_move.places_on_destination(placed)
                    && placed.assigned_nodes == record.actual.assigned_nodes
            });
            if !switched {
                return Some(refusal());
            }
        }
        None
    }

    /// The first hostname `change` gives the vhosts of its domain while a vhost of another domain
    /// serves it. A hostname the domain served before is no claim, and a change that writes no vhost
    /// reads no other domain.
    fn hostname_claim(&self, change: &DomainChange) -> Option<HostnameClaim> {
        let ModelsWrite::Replace(after) = &change.writes.models else {
            return None;
        };
        // Models without a vhost claim no hostname, and read no other domain.
        vhosts_of(after).next()?;
        let domain = change.domain();
        let before = self
            .schedule
            .schedule(domain)
            .into_iter()
            .flat_map(vhosts_of);
        self.hostname_owners_beside(domain)
            .first_claim(before, vhosts_of(after))
    }

    /// Makes `change`, or none of it. Every move it ends leaves what it moved to the command that
    /// asked for it, while that command applies.
    pub(super) fn apply_domain_change(
        &mut self,
        change: &DomainChange,
    ) -> error_stack::Result<(), ConsensusConflict> {
        let ended = self.moves_ended_by(change);
        self.schedule = self.changed_schedule(change)?;
        for EndedOrigin { origin, ended } in ended {
            self.command_executions.record_ended_move(&origin, ended);
        }
        Ok(())
    }

    /// What every move `change` ends leaves the command that asked for it, read from the records
    /// before the change: whether the move had switched, and where each of its units runs.
    fn moves_ended_by(&self, change: &DomainChange) -> Vec<EndedOrigin> {
        let domain = change.domain();
        let mut ended: BTreeMap<MoveId, EndedOrigin> = BTreeMap::new();
        for (unit, write) in &change.writes.moves {
            let MoveWrite::End { id, .. } = write else {
                continue;
            };
            let Some(record) = self.schedule.unit(domain, unit) else {
                continue;
            };
            let Some(recorded) = &record.moving else {
                continue;
            };
            let Some(origin) = &recorded.unit_move.origin else {
                continue;
            };
            if recorded.unit_move.id != *id {
                continue;
            }
            let conclusion = match recorded.phase {
                MovePhase::Switched => MoveConclusion::Switched,
                MovePhase::Preparing => MoveConclusion::NotSwitched,
            };
            let moved = EndedMoveUnit {
                unit: unit.clone(),
                node: record.actual.primary_node.clone(),
            };
            match ended.get_mut(id) {
                Some(entry) => entry.ended.units.push(moved),
                None => {
                    ended.insert(
                        *id,
                        EndedOrigin {
                            origin: origin.clone(),
                            ended: EndedMove {
                                id: *id,
                                conclusion,
                                units: vec![moved],
                            },
                        },
                    );
                }
            }
        }
        ended.into_values().collect()
    }

    /// Leaves `domain` scheduled as `after`, as a change that read the current state would.
    #[cfg(test)]
    pub(super) fn schedule_domain(&mut self, domain: &DomainName, after: Option<&ScheduledDomain>) {
        let change = self.domain_planning_inputs(domain).placement_change(after);
        meticulous::ResultExt::assured(
            self.apply_domain_change(&change),
            "the change reads this very state and schedules the node of every unit it places",
        );
    }
}

#[cfg(test)]
pub(crate) mod generators;
#[cfg(test)]
mod tests;
