//! The schedule a cluster publishes for every domain's nodes: the Models of a domain and what
//! belongs to them, apart from where the units of its nodes run.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** The cluster schedule, a domain's Models as its schedule holds them, its colocation
//!   groups, its partition epochs and its external partition topology, and the identities of
//!   scheduled units.
//! - **Depends on.** The Models a scheduled node configures, and node and cluster names.
//! - **Must not know.** Where a unit runs, how a placement is decided, how a schedule is applied to
//!   a node, or how state moves between owners.
//!
//! This is replicated control-plane state, which belongs to consensus rather than to the
//! vocabulary: the crate root names that contradiction.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::collections::{BTreeMap, BTreeSet};

use indexmap::IndexMap;
use meticulous::{OptionExt as _, ResultExt as _};
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};

use crate::{
    CreateWasmProcessor, DomainName, DomainNodeRef, FieldName, IngestorName, Model, ModelKind,
    ModelName, NodePlacement, NodeRef, OwnershipStateComponent, ParametrizerName,
    ParametrizerPartitionEpoch, PartitionEpochNumber, PartitionTransition, ResolvedParametrization,
    ScheduledDomain, SchemaField, SchemaFingerprint, SourcePartitionObservation,
    UniquelyKindedModel, Unit,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct ClusterSchedule {
    pub domains: BTreeMap<DomainName, ScheduledDomain>,
}

impl ClusterSchedule {
    pub fn domain(&self, domain: &DomainName) -> Option<&ScheduledDomain> {
        self.domains.get(domain)
    }
}

impl FromIterator<ScheduledDomain> for ClusterSchedule {
    fn from_iter<I: IntoIterator<Item = ScheduledDomain>>(domains: I) -> Self {
        Self {
            domains: domains
                .into_iter()
                .map(|scheduled| (scheduled.domain().clone(), scheduled))
                .collect(),
        }
    }
}

/// A domain's scheduled nodes, in the order the registry emitted them and keyed by runtime node
/// identity so callers resolve a node by kind and identifier without scanning the sequence.
pub type ScheduledNodes = IndexMap<NodeRef, ScheduledNode>;

/// The identity of one unit of a scheduled node, shared by planning and state ownership.
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct NodeUnitRef {
    pub node: NodeRef,
    pub unit: Unit,
}

impl NodeUnitRef {
    pub fn new(node: NodeRef, unit: Unit) -> Self {
        Self { node, unit }
    }
}

/// The scope of an intake gate: a model operation selects complete logical entities, whereas an
/// ownership handoff selects only the units being transferred.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub enum EntityGateTargets {
    Entities(Vec<NodeRef>),
    Units(Vec<NodeUnitRef>),
}

impl Default for EntityGateTargets {
    fn default() -> Self {
        Self::Entities(Vec::new())
    }
}

impl EntityGateTargets {
    pub fn entities(&self) -> Vec<NodeRef> {
        match self {
            Self::Entities(entities) => entities.clone(),
            Self::Units(units) => units
                .iter()
                .map(|unit| unit.node.clone())
                .collect::<std::collections::BTreeSet<_>>()
                .into_iter()
                .collect(),
        }
    }

    pub fn contains(&self, member: &NodeUnitRef) -> bool {
        match self {
            Self::Entities(entities) => entities.contains(&member.node),
            Self::Units(units) => units.contains(member),
        }
    }

    pub fn normalized(&self) -> Self {
        match self {
            Self::Entities(entities) => Self::Entities(
                entities
                    .iter()
                    .cloned()
                    .collect::<std::collections::BTreeSet<_>>()
                    .into_iter()
                    .collect(),
            ),
            Self::Units(units) => Self::Units(
                units
                    .iter()
                    .cloned()
                    .collect::<std::collections::BTreeSet<_>>()
                    .into_iter()
                    .collect(),
            ),
        }
    }
}

/// A scheduled unit in its owning domain. Shared by state assignment and ownership records.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct DomainNodeUnitRef {
    pub entity: DomainNodeRef,
    pub unit: Unit,
}

impl DomainNodeUnitRef {
    pub fn new(entity: DomainNodeRef, unit: Unit) -> Self {
        Self { entity, unit }
    }

    pub fn single(entity: DomainNodeRef) -> Self {
        Self::new(entity, Unit::SINGLE)
    }
}

/// A domain's Models, in the order the registry emitted them, and what belongs to them: the groups
/// of units that run together, the partition epochs of its parametrizers and its external partition
/// topology. Where the units run is its [`DomainPlacement`](crate::DomainPlacement).
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct DomainSchedule {
    pub domain: DomainName,
    pub nodes: ScheduledNodes,
    pub placement_groups: Vec<PlacementGroup>,
    /// The partition epoch of every parametrizer whose partition count changed since it was
    /// created. A parametrizer without an entry keeps the count it was created with, in epoch one.
    pub partition_epochs: BTreeMap<ParametrizerName, ParametrizerPartitionEpoch>,
    pub partition_topology: crate::PartitionTopology,
}

impl DomainSchedule {
    /// Builds a schedule from the registry's emitted node sequence, keeping that order and keying
    /// each node by its runtime identity.
    pub fn new(
        domain: DomainName,
        nodes: impl IntoIterator<Item = ScheduledNode>,
        placement_groups: Vec<PlacementGroup>,
    ) -> Self {
        Self {
            domain,
            nodes: nodes
                .into_iter()
                .map(|node| (node.identity(), node))
                .collect(),
            placement_groups,
            partition_epochs: BTreeMap::new(),
            partition_topology: crate::PartitionTopology::default(),
        }
    }

    /// This schedule with `epochs` as the partition epochs of its parametrizers.
    #[must_use]
    pub fn with_partition_epochs(
        mut self,
        epochs: BTreeMap<ParametrizerName, ParametrizerPartitionEpoch>,
    ) -> Self {
        self.partition_epochs = epochs;
        self
    }

    /// The Models this schedule commits, one for each of its nodes.
    pub fn models(&self) -> crate::ModelIndex {
        self.nodes
            .values()
            .map(|node| node.config.as_ref().clone())
            .collect()
    }

    /// Installs the source observations and shared grouping this schedule commits.
    #[must_use]
    pub fn with_partition_topology(mut self, topology: crate::PartitionTopology) -> Self {
        self.partition_topology = topology;
        self
    }

    /// The external partitions observed at the source of `node`, which an ingestor's units deal
    /// among themselves.
    pub fn observed_source_of(&self, node: &NodeRef) -> Option<&SourcePartitionObservation> {
        match node.kind {
            ModelKind::Ingestor => self
                .partition_topology
                .sources
                .get(&IngestorName::from(&node.identifier)),
            _ => None,
        }
    }

    /// Every node these Models and `other` define differently, one that only either of them has and
    /// an ingestor whose source they observed differently included. Labels are no part of a
    /// definition.
    pub fn nodes_defined_otherwise_than<'a>(&'a self, other: &'a Self) -> BTreeSet<&'a NodeRef> {
        let mut redefined = BTreeSet::new();
        for (identity, node) in &self.nodes {
            let same = match other.nodes.get(identity) {
                Some(other_node) => {
                    node.has_same_definition_as(other_node)
                        && self.observed_source_of(identity) == other.observed_source_of(identity)
                }
                None => false,
            };
            if !same {
                redefined.insert(identity);
            }
        }
        for identity in other.nodes.keys() {
            if !self.nodes.contains_key(identity) {
                redefined.insert(identity);
            }
        }
        redefined
    }

    /// The partition epoch `parametrizer` executes in: one until its count first changes.
    pub fn partition_epoch_of(&self, parametrizer: &ParametrizerName) -> PartitionEpochNumber {
        match self.partition_epochs.get(parametrizer) {
            Some(epoch) => epoch.number,
            None => PartitionEpochNumber::FIRST,
        }
    }

    /// The transition `parametrizer` is in while keys placed under its previous count may still lie
    /// outside their partition.
    pub fn partition_transition_of(
        &self,
        parametrizer: &ParametrizerName,
    ) -> Option<&PartitionTransition> {
        self.partition_epochs.get(parametrizer)?.transition.as_ref()
    }

    /// The units `node` keeps scheduled in `placement` beyond its parametrizer's current count,
    /// because they may still hold keys its parametrizer's previous count placed there: none
    /// outside a transition.
    pub fn holding_units_of(&self, node: &ScheduledNode, placement: &NodePlacement) -> Vec<Unit> {
        if !node.keeps_state_per_key() {
            return Vec::new();
        }
        let Some(parametrizer) = node.partition_parametrizer() else {
            return Vec::new();
        };
        match self.partition_epochs.get(parametrizer) {
            Some(epoch) if epoch.transition.is_some() => placement
                .units
                .keys()
                .copied()
                .filter(|unit| !epoch.partitions.schedules(*unit))
                .collect(),
            Some(_) => Vec::new(),
            None => Vec::new(),
        }
    }

    /// Whether a record can wait in one unit of `node` until another unit of it has taken over what
    /// `node` keeps for the record's key.
    ///
    /// That happens only while the partition count of its parametrizer changes and an external topic
    /// decides, before or after the change, which partition a key belongs to. Older records of a key
    /// then still arrive in the partition the key has left, and each waits there until the key's
    /// state has gone to the new one. With a declared count on both sides every record of a key goes
    /// to one partition.
    pub fn units_wait_for_moved_keys(&self, node: &ScheduledNode) -> bool {
        if !node.keeps_state_per_key() {
            return false;
        }
        let Some(parametrizer) = node.partition_parametrizer() else {
            return false;
        };
        let Some(epoch) = self.partition_epochs.get(parametrizer) else {
            return false;
        };
        let Some(transition) = &epoch.transition else {
            return false;
        };
        epoch.partitions.is_inherited() || transition.previous.is_inherited()
    }

    /// The `M` named `identifier` this schedule holds, when it holds one.
    ///
    /// Every entry is keyed by the kind of the configuration it carries, so an entry found under
    /// `M`'s kind carries an `M` and a reader has only the missing node to answer for.
    pub fn configured<M: UniquelyKindedModel>(
        &self,
        identifier: impl Into<ModelName>,
    ) -> Option<&M> {
        self.scheduled(identifier).map(|scheduled| scheduled.config)
    }

    /// The `M` named `identifier` together with the entry that schedules it.
    ///
    /// Readers that need both the configuration and what the registry resolved for it take them
    /// from one lookup, so the two can never come from different entries.
    pub fn scheduled<M: UniquelyKindedModel>(
        &self,
        identifier: impl Into<ModelName>,
    ) -> Option<ScheduledModel<'_, M>> {
        let node = self.nodes.get(&NodeRef::new(M::KIND, identifier.into()))?;
        Some(ScheduledModel {
            config: M::from_model_ref(&node.config)
                .assured("a schedule keys every entry by the kind of the configuration it carries"),
            node,
        })
    }
}

/// One scheduled node with its configuration already narrowed to the shape its kind names.
#[derive(Debug, Clone, Copy)]
pub struct ScheduledModel<'a, M> {
    pub config: &'a M,
    pub node: &'a ScheduledNode,
}

/// The units of a hard colocation group, which run on one cluster node together. The node is the
/// primary of its first member, as [`DomainPlacement::group_primary`](crate::DomainPlacement) reads
/// it.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct PlacementGroup {
    pub members: Vec<NodeUnitRef>,
}

/// One state table declared by a WASM processor's bound module version.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct WasmStateTableSchema {
    pub name: FieldName,
    pub columns: Vec<SchemaField>,
    pub allows_delete: bool,
    pub allows_update: bool,
}

/// One logical runtime node of a domain schedule: its configuration and what the registry resolved
/// for it. The units it runs as are its [`NodePlacement`].
///
/// The kind and the identifier are read from the configuration when the entry is built, so an
/// entry can never describe itself as a node its configuration is not. That is why every reader
/// resolving an entry by kind receives the shape that kind names, with nothing left to reject.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
#[non_exhaustive]
pub struct ScheduledNode {
    pub identifier: ModelName,
    pub config: Box<Model>,
    pub resolved_parametrization: Option<ResolvedParametrization>,
    /// The fingerprint of the schemas this node's records are laid out by, as the registry computed
    /// it. Every scheduled node carries one; the runtime keys each of the node's schema-bound states
    /// by it.
    pub schema_fingerprint: SchemaFingerprint,
    /// State tables declared by a WASM processor's bound module version (validated before commit).
    /// Always empty for other node kinds and for WASM modules that declare no tables.
    pub wasm_state_tables: Vec<WasmStateTableSchema>,
}

impl ScheduledNode {
    /// An entry for `config`, whose records are laid out by the schemas `schema_fingerprint`
    /// covers.
    pub fn new(config: Model, schema_fingerprint: SchemaFingerprint) -> Self {
        Self {
            identifier: config.name(),
            config: Box::new(config),
            resolved_parametrization: None,
            schema_fingerprint,
            wasm_state_tables: Vec::new(),
        }
    }

    /// The state tables validated from this WASM processor's bound module version.
    #[must_use]
    pub fn with_wasm_state_tables(mut self, tables: Vec<WasmStateTableSchema>) -> Self {
        self.wasm_state_tables = tables;
        self
    }

    /// The complete parametrization the registry resolved for this node.
    #[must_use]
    pub fn with_resolved_parametrization(
        mut self,
        parametrization: Option<ResolvedParametrization>,
    ) -> Self {
        self.resolved_parametrization = parametrization;
        self
    }

    /// Whether `other` defines the same node, labels apart.
    pub fn has_same_definition_as(&self, other: &Self) -> bool {
        if self.schema_fingerprint != other.schema_fingerprint
            || self.resolved_parametrization != other.resolved_parametrization
            || self.wasm_state_tables != other.wasm_state_tables
        {
            return false;
        }
        self.config == other.config
            || self.config.execution_configuration() == other.config.execution_configuration()
    }

    /// The units this node's declaration schedules it as: one `Partition` unit per partition of the
    /// parametrizer that divides it, one `Instance` unit per declared instance, and otherwise the
    /// one single unit. A declaration nothing executes, such as a schema, is scheduled as none. The
    /// registry resolves the units of an ingestor or emitter that follows transport partitions,
    /// and a partition transition adds the units it keeps beyond the current count.
    pub fn declared_units(&self) -> Vec<Unit> {
        let config = self.config.as_ref();
        if !config.kind().is_schedulable() {
            return Vec::new();
        }
        if Self::uses_partition_units(config)
            && let Some(parametrization) = &self.resolved_parametrization
        {
            return parametrization.units();
        }
        match config {
            Model::Ingestor(ingestor) => match ingestor.input.instances() {
                Some(crate::IngestorInstances::Count(count)) => Self::instance_units(count),
                _ => vec![Unit::SINGLE],
            },
            // A partition-following emitter takes its inputs' partition count, which the registry
            // resolves and installs; a counted emitter's units follow from its declaration alone.
            Model::Emitter(emitter) => match emitter.instances {
                crate::EmitterInstances::Count(count) if count.get() > 1 => {
                    Self::instance_units(count)
                }
                crate::EmitterInstances::Count(_) | crate::EmitterInstances::PerPartition => {
                    vec![Unit::SINGLE]
                }
            },
            _ => vec![Unit::SINGLE],
        }
    }

    /// The `Instance(0..count)` units a validated count declares.
    fn instance_units(count: std::num::NonZeroU64) -> Vec<Unit> {
        (0..count.get())
            .map(|index| {
                Unit::try_instance(index)
                    .assured("the validated allocation layout bounds the instance index")
            })
            .collect()
    }

    fn uses_partition_units(config: &Model) -> bool {
        matches!(
            config,
            Model::Parametrizer(_)
                | Model::Relay(_)
                | Model::Junction(_)
                | Model::Deduplicator(_)
                | Model::Reorderer(_)
                | Model::WindowProcessor(_)
                | Model::Correlator(_)
                | Model::Inferencer(_)
                | Model::WasmProcessor(_)
                | Model::Generator(_)
        )
    }

    /// Whether this node keeps durable state per branch key that a change of its parametrizer's
    /// partition count moves between its units, as [`Model::keeps_state_per_key`] says.
    pub fn keeps_state_per_key(&self) -> bool {
        Model::keeps_state_per_key(self.config.as_ref())
    }

    /// The parametrizer whose partition count decides this node's units: none for a node a
    /// parametrizer's partitions do not divide.
    pub fn partition_parametrizer(&self) -> Option<&ParametrizerName> {
        if let Model::Parametrizer(parametrizer) = self.config.as_ref() {
            return Some(&parametrizer.name);
        }
        if !Self::uses_partition_units(self.config.as_ref()) {
            return None;
        }
        self.resolved_parametrization.as_ref()?.parametrizer()
    }

    /// The kind of runtime node this entry configures.
    pub fn kind(&self) -> ModelKind {
        self.config.kind()
    }

    /// Whether this node runs on every cluster node rather than on one scheduled owner per unit.
    pub fn executes_on_every_cluster_node(&self) -> bool {
        self.config.executes_on_every_cluster_node()
    }

    pub fn wasm_processor(&self) -> Option<&CreateWasmProcessor> {
        let Model::WasmProcessor(processor) = self.config.as_ref() else {
            return None;
        };
        Some(processor)
    }

    /// Whether this WASM processor binds another resource version or file than `existing` does.
    /// `None` when either is no WASM processor, and therefore keeps no guest state.
    pub fn rebinds_wasm_module_of(&self, existing: &Self) -> Option<bool> {
        let processor = self.wasm_processor()?;
        let existing = existing.wasm_processor()?;
        Some(
            processor.resource != existing.resource
                || processor.resource_version != existing.resource_version
                || processor.file != existing.file,
        )
    }

    /// Whether current execution or a retained transition needs the actual external unit.
    pub fn has_inherited_partition_state(
        &self,
        epoch: Option<&ParametrizerPartitionEpoch>,
    ) -> bool {
        if let Some(parametrization) = &self.resolved_parametrization
            && let Some(partitions) = parametrization.partitions()
            && partitions.is_inherited()
        {
            return true;
        }
        let Some(epoch) = epoch else {
            return false;
        };
        epoch
            .transition
            .as_ref()
            .is_some_and(|transition| transition.previous.is_inherited())
    }

    /// Every state this node keeps: each its kind declares that its configuration keeps, in
    /// component order.
    pub fn ownership_state_components(&self) -> Vec<OwnershipStateComponent> {
        let config = self.config.as_ref();
        let mut kept = Vec::new();
        for component in self.kind().kept_states() {
            if component.is_kept_by(config) {
                kept.push(*component);
            }
        }
        kept
    }

    /// Whether a replica keeps a copy of any state this node keeps, which makes a replica of it a
    /// candidate to take it over.
    pub fn keeps_replicated_state(&self) -> bool {
        for component in self.ownership_state_components() {
            if component.replication().is_replicated() {
                return true;
            }
        }
        false
    }

    /// The runtime node this scheduled entry configures. Kind and identifier together name a node
    /// in a domain, and this is the key its schedule is stored under.
    pub fn identity(&self) -> NodeRef {
        NodeRef::new(self.kind(), self.identifier.clone())
    }
}

#[cfg(test)]
#[path = "schedule_tests.rs"]
mod tests;
