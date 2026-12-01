//! One domain as a schedule decision reads and produces it: its Models beside where its units run.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** The pair of a domain's Models and its placement as one revision holds them, the
//!   borrowed pair of one node, the construction of a node that a decision schedules, and what one
//!   change writes of a domain.
//! - **Depends on.** The domain schedule and the placement of its units.
//! - **Must not know.** How a placement is decided, stored or applied to a node.
//!
//! The two parts stay apart: a reader of the Models alone takes the [`DomainSchedule`], and a reader
//! of the placement alone takes the [`DomainPlacement`].

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::collections::{BTreeMap, BTreeSet};

use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};

use crate::{
    BranchKeyFingerprint, ClusterNodeName, DomainName, DomainPlacement, DomainSchedule, Model,
    ModelName, NodePlacement, NodeRef, NodeUnitRef, ParametrizerName, ParametrizerPartitionEpoch,
    PlacementGroup, ResolvedParametrization, ScheduledModel, ScheduledNode, ScheduledUnit,
    SchemaFingerprint, UniquelyKindedModel, Unit, WasmStateGenerations, WasmStateResetScope,
};

/// A domain's Models and the placement of its units, as one revision of the cluster holds them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScheduledDomain {
    pub schedule: DomainSchedule,
    pub placement: DomainPlacement,
}

impl ScheduledDomain {
    /// Builds a domain from the registry's emitted node sequence, keeping that order for its Models
    /// and keying each node by its runtime identity.
    pub fn new(
        domain: DomainName,
        nodes: impl IntoIterator<Item = NodeSchedule>,
        placement_groups: Vec<PlacementGroup>,
    ) -> Self {
        let mut models = Vec::new();
        let mut placement = DomainPlacement::default();
        for NodeSchedule {
            node,
            placement: units,
        } in nodes
        {
            placement.place(node.identity(), units);
            models.push(node);
        }
        Self {
            schedule: DomainSchedule::new(domain, models, placement_groups),
            placement,
        }
    }

    pub fn domain(&self) -> &DomainName {
        &self.schedule.domain
    }

    /// This domain with `epochs` as the partition epochs of its branches.
    #[must_use]
    pub fn with_partition_epochs(
        mut self,
        epochs: BTreeMap<ParametrizerName, ParametrizerPartitionEpoch>,
    ) -> Self {
        self.schedule = self.schedule.with_partition_epochs(epochs);
        self
    }

    /// Installs the source observations and shared grouping this domain commits.
    #[must_use]
    pub fn with_partition_topology(mut self, topology: crate::PartitionTopology) -> Self {
        self.schedule = self.schedule.with_partition_topology(topology);
        self
    }

    /// The node named `node` with where its units run, when the domain schedules one.
    pub fn node(&self, node: &NodeRef) -> Option<PlacedNode<'_>> {
        let scheduled = self.schedule.nodes.get(node)?;
        Some(PlacedNode {
            node: scheduled,
            placement: self.placement.of(node),
        })
    }

    /// The node named `node` with where its units run, taken out of the domain, when the domain
    /// schedules one.
    pub fn take_node(&mut self, node: &NodeRef) -> Option<NodeSchedule> {
        let scheduled = self.schedule.nodes.swap_remove(node)?;
        Some(NodeSchedule {
            node: scheduled,
            placement: self.placement.take(node),
        })
    }

    /// The `M` named `identifier` with where its units run, when the domain schedules one.
    pub fn scheduled<M: UniquelyKindedModel>(
        &self,
        identifier: impl Into<ModelName>,
    ) -> Option<PlacedModel<'_, M>> {
        let ScheduledModel { config, node } = self.schedule.scheduled::<M>(identifier)?;
        Some(PlacedModel {
            config,
            placed: PlacedNode {
                node,
                placement: self.placement.of(&node.identity()),
            },
        })
    }

    /// Every node of the domain with where its units run, in the order its Models hold them.
    pub fn nodes(&self) -> impl Iterator<Item = PlacedNode<'_>> {
        self.schedule
            .nodes
            .iter()
            .map(|(identity, node)| PlacedNode {
                node,
                placement: self.placement.of(identity),
            })
    }

    /// The units `placed` keeps scheduled beyond its branch's current count, because they may still
    /// hold keys its branch's previous count placed there: none outside a transition.
    pub fn holding_units_of(&self, placed: PlacedNode<'_>) -> Vec<Unit> {
        self.schedule
            .holding_units_of(placed.node, placed.placement)
    }

    /// This domain once `parametrizer`'s partition transition retired: no unit holds a key outside
    /// its partition any more, so the epoch keeps its count without a transition and every node that
    /// keeps state per key for the branch loses the units it kept for the previous count.
    #[must_use]
    pub fn with_partition_transition_retired(&self, parametrizer: &ParametrizerName) -> Self {
        let mut retired = self.clone();
        let Some(epoch) = retired.schedule.partition_epochs.get_mut(parametrizer) else {
            return retired;
        };
        let partitions = epoch.partitions;
        *epoch = epoch.retired();
        for node in retired.schedule.nodes.values() {
            if node.partition_parametrizer() != Some(parametrizer) || !node.keeps_state_per_key() {
                continue;
            }
            if let Some(placement) = retired.placement.of_mut(&node.identity()) {
                placement
                    .units
                    .retain(|unit, _| partitions.schedules(*unit));
            }
        }
        retired
    }
}

/// One scheduled node with its configuration already narrowed to the shape its kind names, and
/// where its units run.
#[derive(Debug, Clone, Copy)]
pub struct PlacedModel<'a, M> {
    pub config: &'a M,
    pub placed: PlacedNode<'a>,
}

/// One scheduled node read together with where its units run.
#[derive(Debug, Clone, Copy)]
pub struct PlacedNode<'a> {
    pub node: &'a ScheduledNode,
    pub placement: &'a NodePlacement,
}

impl<'a> PlacedNode<'a> {
    /// The node and where its units run, kept past the schedule they were read from.
    pub fn cloned(&self) -> NodeSchedule {
        NodeSchedule {
            node: self.node.clone(),
            placement: self.placement.clone(),
        }
    }

    /// The runtime node both parts describe.
    pub fn identity(&self) -> NodeRef {
        self.node.identity()
    }

    /// The cluster node a single-unit node executes on: its primary, or its one assigned node
    /// when it has no primary. `None` for a node that runs on every cluster node, and for a node
    /// scheduled as several units, which have no one execution node.
    pub fn execution_node(&self) -> Option<&'a ClusterNodeName> {
        if self.node.executes_on_every_cluster_node() {
            None
        } else {
            self.placement
                .primary_node()
                .or_else(|| self.placement.assigned_single_node())
        }
    }

    /// The cluster node `unit` executes on: its primary, or its one assigned node when it has no
    /// primary. `None` for a node that runs on every cluster node, and for a unit this node is not
    /// scheduled as.
    pub fn unit_execution_node(&self, unit: Unit) -> Option<&'a ClusterNodeName> {
        if self.node.executes_on_every_cluster_node() {
            return None;
        }
        self.placement.unit(unit)?.execution_node()
    }

    /// Whether any unit of this node executes on `node_id`.
    pub fn executes_on(&self, node_id: &ClusterNodeName) -> bool {
        if self.node.executes_on_every_cluster_node() {
            self.placement.is_assigned_to(node_id)
        } else {
            self.placement.is_primary_on(node_id)
        }
    }

    /// Whether `unit` of this node executes on `node_id`.
    pub fn unit_executes_on(&self, unit: Unit, node_id: &ClusterNodeName) -> bool {
        let Some(scheduled) = self.placement.unit(unit) else {
            return false;
        };
        if self.node.executes_on_every_cluster_node() {
            scheduled.is_assigned_to(node_id)
        } else {
            scheduled.is_primary_on(node_id)
        }
    }

    /// The units of this node that execute on `node_id`, in unit order: each unit whose primary,
    /// or whose one assigned node when it has no primary, is `node_id`. None for a node that runs
    /// on every cluster node.
    pub fn units_executing_on(&self, node_id: &ClusterNodeName) -> Vec<Unit> {
        if self.node.executes_on_every_cluster_node() {
            return Vec::new();
        }
        let mut units = Vec::new();
        for (unit, scheduled) in &self.placement.units {
            if scheduled.execution_node() == Some(node_id) {
                units.push(*unit);
            }
        }
        units
    }

    /// Every node [`Self::executes_on`] accepts, once each, across every unit: each assigned node
    /// of an entity that runs on every cluster node, and otherwise each unit's primary, or each of
    /// its assigned nodes when it has no primary.
    pub fn execution_nodes(&self) -> Vec<ClusterNodeName> {
        let mut nodes = BTreeSet::new();
        for unit in self.placement.units.values() {
            if self.node.executes_on_every_cluster_node() {
                nodes.extend(unit.assigned_nodes.iter().cloned());
                continue;
            }
            match &unit.primary_node {
                Some(primary) => {
                    nodes.insert(primary.clone());
                }
                None => nodes.extend(unit.assigned_nodes.iter().cloned()),
            }
        }
        nodes.into_iter().collect()
    }

    /// Whether the scheduled units match the current declaration together with `holding`, the
    /// units a partition transition of this node's branch keeps scheduled beyond the current
    /// count. Ingestor units also depend on resolved construction references and are validated by
    /// their entrypoint plan, and the units of an emitter that declares instances depend on its
    /// inputs' partitions and are validated by its execution plan.
    pub fn units_match_declaration(&self, holding: &[Unit]) -> bool {
        match self.node.config.as_ref() {
            Model::Ingestor(_) => return true,
            Model::Emitter(emitter) if !emitter.instances.is_one() => return true,
            _ => {}
        }
        let declared = self.node.declared_units();
        let Some(expected) = declared.len().checked_add(holding.len()) else {
            return false;
        };
        if self.placement.units.len() != expected {
            return false;
        }
        for unit in declared.iter().chain(holding) {
            if !self.placement.units.contains_key(unit) {
                return false;
            }
        }
        true
    }

    /// The execution unit of a branch, using the same fingerprint seed as data routing.
    pub fn unit_of_branch(&self, branch: Option<&BranchKeyFingerprint>) -> Option<Unit> {
        self.unit_of_key(branch, None)
    }

    /// The execution unit selected by a key's actual partition provenance. An inherited key
    /// without provenance has to be located through its owners; its field fingerprint is no hash
    /// contract with the external publisher.
    pub fn unit_of_key(
        &self,
        branch: Option<&BranchKeyFingerprint>,
        origin: Option<crate::InheritedPartitionOrigin>,
    ) -> Option<Unit> {
        let parametrization = self.node.resolved_parametrization.as_ref();
        if parametrization.is_some_and(ResolvedParametrization::is_awaiting_topology) {
            return None;
        }
        let unit = match parametrization.and_then(|parametrization| parametrization.partitions()) {
            Some(partitions) if partitions.is_inherited() => {
                branch?;
                partitions.unit_of(origin?.partition.seed())
            }
            Some(partitions) if partitions.is_partitioned() => {
                partitions.unit_of(branch?.partition_seed())
            }
            _ => Unit::SINGLE,
        };
        self.placement.units.contains_key(&unit).then_some(unit)
    }

    pub fn wasm_state_generations_of_key(
        &self,
        branch: Option<&BranchKeyFingerprint>,
        unit: Option<Unit>,
    ) -> Option<&'a WasmStateGenerations> {
        let unit = match unit {
            Some(unit) => unit,
            None => self.unit_of_branch(branch)?,
        };
        self.placement.unit(unit)?.wasm_state_generations.as_ref()
    }

    /// The concrete units selected by one reset, in unit order.
    pub fn units_for_wasm_state_scope(&self, scope: &WasmStateResetScope) -> Vec<Unit> {
        self.placement
            .units_for_wasm_state_scope(scope, self.node.resolved_parametrization.as_ref())
    }

    /// The unit a refused guest-state lifetime of `scope` belongs to, when the request does not
    /// name one itself. A lifetime always belongs to one execution, so no unit answers for every
    /// branch at once.
    pub fn unit_of_wasm_state_scope(&self, scope: &WasmStateResetScope) -> Option<Unit> {
        let branch = match scope {
            WasmStateResetScope::Branch(branch) => Some(branch),
            WasmStateResetScope::Unparametrized => None,
            WasmStateResetScope::AllBranches => return None,
        };
        self.unit_of_branch(branch)
    }
}

/// One node and the units it runs as, as a decision schedules it or an observer keeps it: its
/// Models entry beside its placement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeSchedule {
    pub node: ScheduledNode,
    pub placement: NodePlacement,
}

impl NodeSchedule {
    /// An unplaced node for `config`, whose records are laid out by the schemas `schema_fingerprint`
    /// covers, before a scheduler decides which cluster nodes run it.
    pub fn new(config: Model, schema_fingerprint: SchemaFingerprint) -> Self {
        Self::unplaced(ScheduledNode::new(config, schema_fingerprint))
    }

    fn unplaced(node: ScheduledNode) -> Self {
        let placement = NodePlacement::unplaced(&node.config, node.declared_units());
        Self { node, placement }
    }

    /// The complete parametrization the registry resolved for this node, and the units it
    /// decides: a relay of a branch with several partitions is scheduled as one `Partition` unit
    /// per partition. Fixed-count ingestors declare `Instance` units; the registry supplies a
    /// transport-partition ingestor's resolved units with [`Self::with_units`]. Units are unplaced
    /// until [`Self::placed_on`] or [`NodePlacement::place_unit`] places them.
    #[must_use]
    pub fn with_resolved_parametrization(
        mut self,
        parametrization: Option<ResolvedParametrization>,
    ) -> Self {
        self.node = self.node.with_resolved_parametrization(parametrization);
        let units = self.node.declared_units();
        if !units.iter().eq(self.placement.units.keys()) {
            self.placement = NodePlacement::unplaced(&self.node.config, units);
        }
        self
    }

    /// Installs an explicit unit declaration. Units retained by the declaration retain their
    /// placements; newly declared units are unplaced.
    #[must_use]
    pub fn with_units(mut self, units: &[Unit]) -> Self {
        let mut previous = std::mem::take(&mut self.placement.units);
        for unit in units {
            let scheduled = match previous.remove(unit) {
                Some(scheduled) => scheduled,
                None => ScheduledUnit::unplaced(&self.node.config),
            };
            self.placement.units.insert(*unit, scheduled);
        }
        self
    }

    /// Adds `holding`, the units a partition transition keeps scheduled beyond the current count,
    /// to this node's declared units. A unit already scheduled keeps its placement.
    #[must_use]
    pub fn with_holding_units(mut self, holding: &[Unit]) -> Self {
        for unit in holding {
            if !self.placement.units.contains_key(unit) {
                let scheduled = ScheduledUnit::unplaced(&self.node.config);
                self.placement.units.insert(*unit, scheduled);
            }
        }
        self
    }

    /// The cluster nodes every unit of this node is placed on, with `primary` owning its state.
    #[must_use]
    pub fn placed_on(
        mut self,
        primary: Option<ClusterNodeName>,
        assigned: Vec<ClusterNodeName>,
    ) -> Self {
        self.placement.place_every_unit(primary, assigned);
        self
    }

    /// The runtime node this schedules.
    pub fn identity(&self) -> NodeRef {
        self.node.identity()
    }

    /// This node read with where its units run.
    pub fn placed(&self) -> PlacedNode<'_> {
        PlacedNode {
            node: &self.node,
            placement: &self.placement,
        }
    }
}

/// What one change does to the Models of its domain.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum ModelsWrite {
    /// The change leaves the domain's Models as they are.
    Keep,
    /// The change replaces the domain's Models, or gives the domain its first ones.
    Replace(Box<DomainSchedule>),
    /// The change leaves the domain without Models.
    Clear,
}

/// What one change does to one unit.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum UnitWrite {
    /// The unit exists after the change, placed like this.
    Place(ScheduledUnit),
    /// The change removes the unit.
    Remove,
}

/// What one change writes of a domain's schedule: its Models when the change alters them, and each
/// unit the change places, alters or removes. It names nothing the change leaves as it is.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct DomainWrites {
    pub models: ModelsWrite,
    #[rkyv(with = rkyv::with::AsVec)]
    pub units: BTreeMap<NodeUnitRef, UnitWrite>,
}

/// What a decision depends on besides the records its change writes.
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
pub struct ChangeDependencies {
    /// Units the decision read and leaves alone: one it judged against a node rule where it is, one
    /// whose owner answered a question it was decided from, or one whose processor it resets.
    #[rkyv(with = rkyv::with::AsVec)]
    pub units: BTreeSet<NodeUnitRef>,
    /// Nodes whose runs the decision counts on until its change commits: one that holds a gate for
    /// it, holds state captured or prepared for it, or answered a question it was decided from.
    #[cfg_attr(
        nervix_lint,
        nervix::identity(node, reason = "the cluster nodes whose runs the decision counts on")
    )]
    pub runs: BTreeSet<ClusterNodeName>,
}

impl DomainWrites {
    /// The writes that turn `before` into `after`, either of which is absent for a domain without
    /// Models.
    pub fn between(before: Option<&ScheduledDomain>, after: Option<&ScheduledDomain>) -> Self {
        let models = match (before, after) {
            (None, None) => ModelsWrite::Keep,
            (Some(_), None) => ModelsWrite::Clear,
            (Some(before), Some(after)) if before.schedule == after.schedule => ModelsWrite::Keep,
            (_, Some(after)) => ModelsWrite::Replace(Box::new(after.schedule.clone())),
        };
        let mut units = BTreeMap::new();
        if let Some(after) = after {
            for (unit, placed) in after.placement.units() {
                let unchanged = match before {
                    Some(before) => before.placement.unit(&unit) == Some(placed),
                    None => false,
                };
                if !unchanged {
                    units.insert(unit, UnitWrite::Place(placed.clone()));
                }
            }
        }
        if let Some(before) = before {
            for (unit, _) in before.placement.units() {
                let kept = match after {
                    Some(after) => after.placement.unit(&unit).is_some(),
                    None => false,
                };
                if !kept {
                    units.insert(unit, UnitWrite::Remove);
                }
            }
        }
        Self { models, units }
    }

    /// `before` with these writes made, absent when they leave the domain without Models.
    pub fn applied_to(&self, before: Option<&ScheduledDomain>) -> Option<ScheduledDomain> {
        let schedule = match &self.models {
            ModelsWrite::Keep => before?.schedule.clone(),
            ModelsWrite::Replace(schedule) => (**schedule).clone(),
            ModelsWrite::Clear => return None,
        };
        let mut placement = match before {
            Some(before) => before.placement.clone(),
            None => DomainPlacement::default(),
        };
        for (unit, write) in &self.units {
            match write {
                UnitWrite::Place(placed) => placement.place_unit(unit, placed.clone()),
                UnitWrite::Remove => placement.remove_unit(unit),
            }
        }
        Some(ScheduledDomain {
            schedule,
            placement,
        })
    }

    /// The writes that undo these in `current` and keep whatever else was written of the domain
    /// since. `replaced` puts back what these replaced. What these created goes with whatever
    /// became of it. Absent once something these changed or removed was written otherwise, which
    /// undoing them would lose.
    pub fn undoing(&self, replaced: &Self, current: Option<&ScheduledDomain>) -> Option<Self> {
        let models = self
            .models
            .undoing(&replaced.models, current.map(|current| &current.schedule))?;
        let mut units = BTreeMap::new();
        if let Some(current) = current {
            for (unit, _) in current.placement.units() {
                if models.drops(&unit.node) {
                    units.insert(unit, UnitWrite::Remove);
                }
            }
        }
        for (unit, put_back) in &replaced.units {
            let placed = current.and_then(|current| current.placement.unit(unit));
            let written = match self.units.get(unit)? {
                UnitWrite::Place(written) => Some(written),
                UnitWrite::Remove => None,
            };
            if let UnitWrite::Place(_) = put_back
                && placed != written
            {
                return None;
            }
            units.insert(unit.clone(), put_back.clone());
        }
        Some(Self { models, units })
    }

    /// Whether these writes leave the domain exactly as it is.
    pub fn is_empty(&self) -> bool {
        matches!(self.models, ModelsWrite::Keep) && self.units.is_empty()
    }
}

impl ModelsWrite {
    /// Whether this write leaves a domain that schedules `node` without it.
    fn drops(&self, node: &NodeRef) -> bool {
        match self {
            Self::Keep => false,
            Self::Replace(schedule) => !schedule.nodes.contains_key(node),
            Self::Clear => true,
        }
    }

    /// The write that undoes this one in `current`, the Models the domain has now, as
    /// [`DomainWrites::undoing`] undoes a change.
    fn undoing(&self, replaced: &Self, current: Option<&DomainSchedule>) -> Option<Self> {
        match (self, replaced) {
            (Self::Keep, _) => Some(Self::Keep),
            (Self::Replace(written), Self::Replace(put_back)) => {
                let undone = current?.undoing(written, put_back)?;
                Some(Self::Replace(Box::new(undone)))
            }
            // This write created the domain's Models, which go unless a node was created since.
            (Self::Replace(written), Self::Keep | Self::Clear) => {
                if let Some(current) = current {
                    for node in current.nodes.keys() {
                        if !written.nodes.contains_key(node) {
                            return None;
                        }
                    }
                }
                Some(Self::Clear)
            }
            (Self::Clear, _) => match current {
                Some(_) => None,
                None => Some(replaced.clone()),
            },
        }
    }
}
