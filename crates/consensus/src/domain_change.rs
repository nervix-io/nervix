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
    ClusterNodeName, ClusterParameterRecord, CommittedNodeRecord, DomainName, DomainPlacement,
    DomainSchedule, DomainState, DomainStatus, DomainWrites, EntityLabels, ModelKind, ModelsWrite,
    NodeRef, NodeUnitRef, PlacementGroup, RecordGeneration, ResourceName, ScheduledDomain,
    ScheduledNode, UnitWrite,
};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};

use crate::{
    ConsensusConflict, DomainResourcePlanningInputs, ScheduleTopologyInputs, StateMachineData,
    schedule_records::ScheduleRecords,
};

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
/// [`Self::model_change`] or [`Self::guest_state_change`]. The replicated apply boundary compares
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
    /// The domain's resource catalog, for a change that read it.
    resources: Option<DomainResourcePlanningInputs>,
    /// The cluster parameters, for a change that read them.
    parameters: Option<ClusterParameterRecord>,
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
    #[error("domain '{}' cluster parameters changed", .0.as_str())]
    Parameters(DomainName),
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
}

impl DomainReads {
    pub fn domain(&self) -> &DomainName {
        &self.domain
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

    /// The nodes the change places units on or moves them from.
    pub fn nodes(&self) -> impl Iterator<Item = &ClusterNodeName> {
        self.nodes.keys()
    }

    /// These reads once the change's own plan paused its domain.
    pub fn after_domain_pause(mut self) -> Self {
        if let Some(state) = self.state.as_deref_mut() {
            state.status = DomainStatus::Paused;
        }
        self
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
            resources: None,
            parameters: None,
        }
    }

    /// The generation of every unit `writes` depend on: each unit they change that the domain
    /// already schedules, and every unit that runs with a unit they move. An ingestor's units run
    /// with one another, since a move of one carries the state of the whole ingestor, and so do the
    /// members of a hard colocation group, which stay on one node.
    fn written_units(&self, writes: &DomainWrites) -> BTreeMap<NodeUnitRef, RecordGeneration> {
        let mut moved = BTreeSet::new();
        for (unit, write) in &writes.units {
            if self.moves(unit, write) {
                moved.insert(unit);
            }
        }
        let mut read = writes.units.keys().collect::<BTreeSet<_>>();
        for unit in self.generations.units.keys() {
            let runs_with_moved = unit.node.kind == ModelKind::Ingestor
                && moved.iter().any(|moved| moved.node == unit.node);
            if runs_with_moved {
                read.insert(unit);
            }
        }
        for group in self.placement_groups(writes) {
            if group.members.iter().any(|member| moved.contains(member)) {
                read.extend(&group.members);
            }
        }
        let mut generations = BTreeMap::new();
        for unit in read {
            if let Some(generation) = self.unit_generation(unit) {
                generations.insert(unit.clone(), generation);
            }
        }
        generations
    }

    /// Every hard colocation group of the domain before `writes` and after them.
    fn placement_groups<'a>(
        &'a self,
        writes: &'a DomainWrites,
    ) -> impl Iterator<Item = &'a PlacementGroup> {
        let replaced = match &writes.models {
            ModelsWrite::Replace(schedule) => Some(schedule.as_ref()),
            ModelsWrite::Keep | ModelsWrite::Clear => None,
        };
        self.schedule()
            .into_iter()
            .chain(replaced)
            .flat_map(|schedule| &schedule.placement_groups)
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
                UnitWrite::Place(after) => Some(after),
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
    pub(crate) fn model_reads(&self, writes: &DomainWrites) -> DomainReads {
        DomainReads {
            resources: Some(self.resources.clone()),
            ..self.placement_reads(writes)
        }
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

    /// The change [`Self::placement_change`] makes, decided also from what the nodes that own the
    /// units of `answered` reported about them: it depends on where those units are and on the runs
    /// that own them.
    pub fn placement_change_answered_by<'a>(
        &self,
        after: Option<&ScheduledDomain>,
        answered: impl IntoIterator<Item = &'a NodeUnitRef>,
    ) -> DomainChange {
        let mut change = self.placement_change(after);
        let mut owners = BTreeSet::new();
        for unit in answered {
            if let Some(generation) = self.unit_generation(unit) {
                change.reads.units.insert(unit.clone(), generation);
            }
            let placed = self.placement().and_then(|placement| placement.unit(unit));
            if let Some(placed) = placed {
                owners.extend(placed.primary_node.iter().cloned());
            }
        }
        change.reads.nodes.extend(self.node_readings(owners));
        change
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

    /// What putting back what an applied step replaced depends on: the domain as the step left it.
    pub fn rollback_reads(&self, replaced: &DomainWrites) -> DomainReads {
        self.placement_reads(replaced)
    }

    /// What a step that resets the guest state of `units` depends on.
    pub(crate) fn reset_reads(&self, units: &[NodeUnitRef]) -> DomainReads {
        let mut read = BTreeMap::new();
        for unit in units {
            if let Some(generation) = self.unit_generation(unit) {
                read.insert(unit.clone(), generation);
            }
        }
        DomainReads {
            units: read,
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
        DomainReads {
            domain: domain.clone(),
            state: self.planned_domain_state(domain).map(Box::new),
            models: self.schedule.models_generation(domain),
            units,
            nodes,
            resources: match &reads.resources {
                Some(_) => Some(self.domain_resource_planning_inputs(domain)),
                None => None,
            },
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
    ) -> Result<ScheduleRecords, ConsensusConflict> {
        let domain = change.domain();
        if let Err(conflict) = self.validate_domain_reads(&change.reads) {
            return Err(ConsensusConflict::DomainReads {
                cause: conflict.current_context().clone(),
            });
        }
        for unit in change.writes.units.keys() {
            if !change.reads.units.contains_key(unit) && self.schedule.unit(domain, unit).is_some()
            {
                return Err(ConsensusConflict::DomainReads {
                    cause: DomainReadConflict::Unit {
                        domain: domain.clone(),
                        unit: unit.clone(),
                    },
                });
            }
        }
        match self.schedule.after(domain, &change.writes) {
            Ok(schedule) => Ok(schedule),
            Err(error) => Err(ConsensusConflict::DomainWrites {
                cause: error.current_context().clone(),
            }),
        }
    }

    /// Makes `change`, or none of it.
    pub(super) fn apply_domain_change(
        &mut self,
        change: &DomainChange,
    ) -> Result<(), ConsensusConflict> {
        self.schedule = self.changed_schedule(change)?;
        Ok(())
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
