//! Complete typed decisions for one committed domain schedule.
//!
//! Layer: decisions.
//! - **Owns.** Converting a validated schedule into node placement and all domain execution plans.
//! - **Depends on.** Scheduled vocabulary, expression lowering and the pure planning decisions.
//! - **Must not know.** Runtime tasks, node-local resources, locks or application progress.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use std::collections::{BTreeMap, BTreeSet};

use error_stack::{Report, ResultExt as _};
use indexmap::IndexMap;
use meticulous::ResultExt as _;
use nervix_models::{
    ClusterNodeName, ClusterSchedule, DomainName, DomainNodeRef, DomainNodeUnitRef, DomainState,
    DynamicModelUpdate, EntityGateTargets, FlushPolicy, ModelKind, ModelName, NodeRef, NodeUnitRef,
    OwnershipStateComponent, OwnershipStateRecoveryOutcome, OwnershipTransition, ParametrizerName,
    ParametrizerPartitionEpoch, PartitionEpochNumber, PlacedNode, ResolvedParametrization,
    ScheduledDomain, ScheduledNode, ScheduledUnit, SchemaFingerprint, StatePurge, Unit,
    WasmStateGenerations, WasmStateReset,
};
use nervix_primitives::sync::Arc;
use sorted_vec::SortedSet;
use thiserror::Error;

#[cfg(test)]
use super::ActiveGraph;
use super::{
    DomainActivationPlan, EntrypointPlans, ErrorArmsSpecs, HostnameTransfers, OwnedModels,
    ResourceExecutionPlans, ScheduleDelta, ServedHostnames, StateLeftBehind, SwapStopOrder,
    entity_pause_relays_for_schedule,
    hostname_transfer::HostnameTransferQuestion,
    ownership_fingerprint::{
        ForcedRecoveryScope, ForcedRecoveryUnitOwnership, UnitOwnership, owns_units_together,
    },
    processor_plan::{ParametrizedNodeSpecs, parametrized_node_specs_from_scheduled_nodes},
};
use crate::emitter_execution_plan::EmitterExecutionPlans;

#[derive(Debug, Error)]
pub(crate) enum ExecutionRevisionError {
    #[error(
        "scheduled {node:?} in domain '{domain}' has an invalid unit declaration; recreate its \
         schedule"
    )]
    UnitDeclaration { domain: DomainName, node: NodeRef },
    #[error("cannot plan domain '{domain}' activation")]
    Activation { domain: DomainName },
    #[error("cannot plan domain '{domain}' resources")]
    Resources { domain: DomainName },
    #[error("cannot plan domain '{domain}' entrypoints")]
    Entrypoints { domain: DomainName },
    #[error("cannot plan domain '{domain}' emitters")]
    Emitters { domain: DomainName },
    #[error("cannot plan domain '{domain}' message-error routes")]
    MessageErrors { domain: DomainName },
    #[error("cannot encode domain '{domain}' ownership schedule fingerprint")]
    Fingerprint { domain: DomainName },
    #[error("cannot encode domain '{domain}' execution revision identity")]
    RevisionIdentity { domain: DomainName },
}

/// Placement and guest-state lifetime of one execution unit in a typed revision.
#[derive(Debug, Clone)]
pub(crate) struct ExecutionUnit {
    pub(crate) primary_node: Option<ClusterNodeName>,
    pub(crate) assigned_nodes: Vec<ClusterNodeName>,
    pub(crate) ownership_transition: Option<OwnershipTransition>,
    pub(crate) wasm_state_generations: Option<WasmStateGenerations>,
    pub(crate) wasm_state_reset: Option<nervix_models::WasmStateReset>,
}

impl From<&ScheduledUnit> for ExecutionUnit {
    fn from(committed: &ScheduledUnit) -> Self {
        Self {
            primary_node: committed.primary_node.clone(),
            assigned_nodes: committed.assigned_nodes.clone(),
            ownership_transition: committed.ownership_transition.clone(),
            wasm_state_generations: committed.wasm_state_generations.clone(),
            wasm_state_reset: committed.wasm_state_reset.clone(),
        }
    }
}

impl ExecutionUnit {
    pub(crate) fn execution_node(&self) -> Option<&ClusterNodeName> {
        self.primary_node
            .as_ref()
            .or(match self.assigned_nodes.as_slice() {
                [node] => Some(node),
                _ => None,
            })
    }

    pub(crate) fn replica_nodes(&self) -> Vec<&ClusterNodeName> {
        self.assigned_nodes
            .iter()
            .filter(|node| Some(*node) != self.primary_node.as_ref())
            .collect()
    }

    /// Whether the unit is where `committed` has it, and came there by the same move. Every move has
    /// an identity of its own, so a unit that left a node and came back is not taken for one that
    /// stayed.
    pub(crate) fn is_placed_as(&self, committed: &ScheduledUnit) -> bool {
        self.execution_node() == committed.execution_node()
            && self.ownership_transition == committed.ownership_transition
    }

    fn is_assigned_to(&self, node: &ClusterNodeName) -> bool {
        self.assigned_nodes.contains(node)
    }

    fn is_primary_on(&self, node: &ClusterNodeName) -> bool {
        match &self.primary_node {
            Some(primary) => primary == node,
            None => self.is_assigned_to(node),
        }
    }
}

/// State identity of one logical node and its independently placed units. Its executable
/// configuration has already been converted into the domain's typed plans.
#[derive(Debug, Clone)]
pub(crate) struct ExecutionNode {
    pub(crate) identifier: ModelName,
    pub(crate) identity: NodeRef,
    pub(crate) resolved_parametrization: Option<ResolvedParametrization>,
    pub(crate) schema_fingerprint: SchemaFingerprint,
    pub(crate) inferencer_model: Option<nervix_models::InferencerModelFingerprint>,
    pub(crate) units: IndexMap<Unit, ExecutionUnit>,
    pub(crate) materialized_relay: bool,
    /// The declaration of a scheduled parametrizer; its runtime owner reads the validated TTL
    /// and resolved limit once when its partition is installed.
    pub(crate) parametrizer: Option<nervix_models::CreateParametrizer>,
    pub(crate) ownership_state_components: Vec<OwnershipStateComponent>,
    pub(crate) gate_relays: Vec<nervix_models::RelayName>,
    pub(crate) executes_on_every_cluster_node: bool,
    /// The transition this node's parametrizer is in while keys placed under its previous partition
    /// count may lie outside their partition, for a node that keeps state per key.
    pub(crate) partition_transition: Option<NodePartitionTransition>,
}

/// The partition transition one node that keeps state per key executes in.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub(crate) struct NodePartitionTransition {
    pub(crate) parametrizer: ParametrizerName,
    pub(crate) epoch: nervix_models::PartitionEpochNumber,
    /// The count the epoch's previous count placed keys by.
    pub(crate) previous: nervix_models::ResolvedParametrizerPartitions,
    /// The units beyond the current count's this node stays scheduled as for the keys the
    /// previous count placed there.
    pub(crate) holding: Vec<Unit>,
}

impl NodePartitionTransition {
    pub(in crate::registry) fn of(
        placed: PlacedNode<'_>,
        scheduled: &ScheduledDomain,
    ) -> Option<Self> {
        if !placed.node.keeps_state_per_key() {
            return None;
        }
        let parametrizer = placed.node.partition_parametrizer()?;
        let epoch = scheduled.schedule.partition_epochs.get(parametrizer)?;
        let transition = epoch.transition.as_ref()?;
        Some(Self {
            parametrizer: parametrizer.clone(),
            epoch: epoch.number,
            previous: transition.previous,
            holding: scheduled.holding_units_of(placed),
        })
    }

    /// Whether `unit` holds only keys the previous count placed there: no producer places a key
    /// in it under the current count.
    pub(crate) fn is_holding(&self, unit: Unit) -> bool {
        self.holding.contains(&unit)
    }
}

/// The complete pinned model, the state declaration and the model inputs that read state define one
/// carried-state lifetime. The state schema's own layout is part of the node's schema fingerprint.
pub(crate) fn inferencer_model_fingerprint(
    node: &ScheduledNode,
) -> Option<nervix_models::InferencerModelFingerprint> {
    let nervix_models::Model::Inferencer(model) = node.config.as_ref() else {
        return None;
    };
    let state = model.state.as_ref()?;
    let state_inputs = model
        .inputs
        .iter()
        .filter(|input| input.state_field().is_some())
        .collect::<Vec<_>>();
    let bytes = serde_json::to_vec(&(
        &model.resource,
        model.resource_version,
        &model.file,
        state,
        state_inputs,
    ))
    .assured(
        "model names, pinned versions, bit-preserving INITIALIZE expressions and port bindings \
         serialize",
    );
    Some(nervix_models::InferencerModelFingerprint::from_digest(
        nervix_crypto::digest::sha256(&bytes),
    ))
}

impl ExecutionNode {
    pub(crate) fn from_scheduled(placed: PlacedNode<'_>, scheduled: &ScheduledDomain) -> Self {
        let PlacedNode { node, placement } = placed;
        let identity = node.identity();
        let materialized_relay = match node.config.as_ref() {
            nervix_models::Model::Relay(relay) => relay.materialized_state.is_some(),
            _ => false,
        };
        let parametrizer = match node.config.as_ref() {
            nervix_models::Model::Parametrizer(parametrizer) => Some(parametrizer.clone()),
            _ => None,
        };
        Self {
            identifier: node.identifier.clone(),
            identity,
            resolved_parametrization: node.resolved_parametrization.clone(),
            schema_fingerprint: node.schema_fingerprint,
            inferencer_model: inferencer_model_fingerprint(node),
            units: placement
                .units
                .iter()
                .map(|(unit, placed)| (*unit, ExecutionUnit::from(placed)))
                .collect(),
            materialized_relay,
            parametrizer,
            ownership_state_components: node.ownership_state_components(),
            gate_relays: entity_pause_relays_for_schedule(
                &scheduled.schedule,
                std::slice::from_ref(&node.identity()),
            ),
            executes_on_every_cluster_node: node.executes_on_every_cluster_node(),
            partition_transition: NodePartitionTransition::of(placed, scheduled),
        }
    }

    /// Whether this node is scheduled as `unit` only for the keys its parametrizer's previous
    /// partition count placed there.
    pub(crate) fn is_holding_unit(&self, unit: Unit) -> bool {
        match &self.partition_transition {
            Some(transition) => transition.is_holding(unit),
            None => false,
        }
    }

    pub(crate) fn kind(&self) -> ModelKind {
        self.identity.kind
    }

    pub(crate) fn identity(&self) -> NodeRef {
        self.identity.clone()
    }

    /// The cluster node `unit` executes on, or `None` for a node that runs on every cluster node
    /// and for a unit this node is not revised as.
    pub(crate) fn unit_execution_node(&self, unit: Unit) -> Option<&ClusterNodeName> {
        if self.executes_on_every_cluster_node {
            return None;
        }
        self.units.get(&unit)?.execution_node()
    }

    /// Whether `unit` executes on `node`.
    pub(crate) fn unit_executes_on(&self, unit: Unit, node: &ClusterNodeName) -> bool {
        let Some(scheduled) = self.units.get(&unit) else {
            return false;
        };
        if self.executes_on_every_cluster_node {
            scheduled.is_assigned_to(node)
        } else {
            scheduled.is_primary_on(node)
        }
    }

    /// The units that execute on `node`, in unit order.
    pub(crate) fn units_executing_on(&self, node: &ClusterNodeName) -> BTreeSet<Unit> {
        self.units
            .keys()
            .copied()
            .filter(|unit| self.unit_executes_on(*unit, node))
            .collect()
    }

    /// Whether `node` places the state of `unit`: it executes the unit or keeps a replica of it.
    pub(crate) fn unit_is_placed_on(&self, unit: Unit, node: &ClusterNodeName) -> bool {
        let Some(scheduled) = self.units.get(&unit) else {
            return false;
        };
        scheduled.is_assigned_to(node) || self.unit_executes_on(unit, node)
    }

    /// Where each unit's owner executes, for every unit a cluster node owns.
    pub(crate) fn unit_execution_nodes(&self) -> BTreeMap<Unit, ClusterNodeName> {
        let mut owners = BTreeMap::new();
        for unit in self.units.keys() {
            if let Some(owner) = self.unit_execution_node(*unit) {
                owners.insert(*unit, owner.clone());
            }
        }
        owners
    }

    pub(crate) fn ownership_state_components(&self) -> Vec<OwnershipStateComponent> {
        self.ownership_state_components.clone()
    }

    /// Whether this node keeps `component`. A node keeps each state at most once, of the handful
    /// its kind declares, so the lookup scans a short list.
    pub(crate) fn keeps(&self, component: OwnershipStateComponent) -> bool {
        self.ownership_state_components.contains(&component)
    }

    /// The states this node keeps that no replica keeps a copy of, in component order: a failover
    /// cannot continue them.
    pub(crate) fn unreplicated_states(&self) -> Vec<OwnershipStateComponent> {
        let mut unreplicated = Vec::new();
        for component in &self.ownership_state_components {
            if !component.replication().is_replicated() {
                unreplicated.push(*component);
            }
        }
        unreplicated
    }

    /// Whether any unit of this node is assigned to `node`, as its primary or a replica.
    pub(crate) fn is_assigned_to(&self, node: &ClusterNodeName) -> bool {
        self.units.values().any(|unit| unit.is_assigned_to(node))
    }

    /// The one unit of a node revised as a single unit, and `None` for a relay revised as several
    /// partitions, whose units each have their own placement.
    pub(crate) fn sole_unit(&self) -> Option<&ExecutionUnit> {
        self.units.get(&Unit::SINGLE)
    }

    /// The one node a single-unit node is assigned to, when it is assigned to exactly one. `None`
    /// for a node revised as several units.
    pub(crate) fn assigned_single_node(&self) -> Option<&ClusterNodeName> {
        match self.sole_unit()?.assigned_nodes.as_slice() {
            [node] => Some(node),
            _ => None,
        }
    }

    /// The primary of a single-unit node. `None` for a node revised as several units.
    pub(crate) fn primary_node(&self) -> Option<&ClusterNodeName> {
        self.sole_unit()?.primary_node.as_ref()
    }

    /// Whether any unit of this node is primary on `node`.
    pub(crate) fn is_primary_on(&self, node: &ClusterNodeName) -> bool {
        self.units.values().any(|unit| unit.is_primary_on(node))
    }

    /// The cluster node a single-unit node executes on. `None` for a node that runs on every
    /// cluster node, and for a node revised as several units, which have no one execution node.
    pub(crate) fn execution_node(&self) -> Option<&ClusterNodeName> {
        if self.executes_on_every_cluster_node {
            None
        } else {
            self.primary_node().or_else(|| self.assigned_single_node())
        }
    }

    /// Whether any unit of this node executes on `node`.
    pub(crate) fn executes_on(&self, node: &ClusterNodeName) -> bool {
        if self.executes_on_every_cluster_node {
            self.is_assigned_to(node)
        } else {
            self.is_primary_on(node)
        }
    }

    /// Every cluster node [`Self::executes_on`] accepts, across every unit: each assigned node of a
    /// node that runs on every cluster node, and otherwise each unit's primary, or each of its
    /// assigned nodes when it has no primary.
    pub(crate) fn execution_nodes(&self) -> BTreeSet<&ClusterNodeName> {
        let mut nodes = BTreeSet::new();
        for unit in self.units.values() {
            match &unit.primary_node {
                Some(primary) if !self.executes_on_every_cluster_node => {
                    nodes.insert(primary);
                }
                Some(_) | None => nodes.extend(&unit.assigned_nodes),
            }
        }
        nodes
    }
}

/// A complete, in-memory revision; every plan and assignment comes from the same schedule.
pub(crate) struct ExecutionRevision {
    pub(crate) domain: DomainName,
    /// The committed runtime revision this was planned from, which every node numbers alike. It is
    /// absent for a schedule no committed revision carries, as one planned ahead of its commit, and
    /// no part of the schedule's identity: a later revision can leave this domain as it is.
    pub(crate) runtime_revision: Option<u64>,
    pub(crate) source_digest: [u8; 32],
    pub(crate) nodes: IndexMap<NodeRef, ExecutionNode>,
    pub(crate) activation: DomainActivationPlan,
    pub(crate) resources: ResourceExecutionPlans,
    pub(crate) entrypoints: EntrypointPlans,
    pub(crate) emitters: EmitterExecutionPlans,
    pub(crate) processors: ParametrizedNodeSpecs,
    pub(crate) message_errors: ErrorArmsSpecs,
    /// The ingestors of `nodes` that the committed revision dropped. Each runs on until the
    /// hostnames it answers pass to their next owners, and does not start again once it ended. The
    /// plans of a committed schedule have none.
    pub(crate) released_ingestors: BTreeSet<DomainNodeRef>,
    owned_models: OwnedModels,
    /// The partition epoch of every parametrizer whose count changed since it was created; a
    /// parametrizer absent here is in its first epoch, with every key in its partition.
    pub(crate) partition_epochs: BTreeMap<ParametrizerName, ParametrizerPartitionEpoch>,
    pub(crate) partition_topology: nervix_models::PartitionTopology,
}

impl ExecutionRevision {
    /// Where this revision runs the owner of each unit `targets` name that it executes, if it names
    /// one owner.
    pub(crate) fn unit_owners(
        &self,
        targets: &EntityGateTargets,
    ) -> BTreeMap<NodeUnitRef, Option<ClusterNodeName>> {
        let mut owners = BTreeMap::new();
        match targets {
            EntityGateTargets::Entities(entities) => {
                for entity in entities {
                    let Some(node) = self.nodes.get(entity) else {
                        continue;
                    };
                    for (unit, placement) in &node.units {
                        owners.insert(
                            NodeUnitRef::new(entity.clone(), *unit),
                            placement.execution_node().cloned(),
                        );
                    }
                }
            }
            EntityGateTargets::Units(units) => {
                for member in units {
                    let Some(node) = self.nodes.get(&member.node) else {
                        continue;
                    };
                    if let Some(placement) = node.units.get(&member.unit) {
                        owners.insert(member.clone(), placement.execution_node().cloned());
                    }
                }
            }
        }
        owners
    }

    /// The epoch by which this revision routes the branches of `parametrizer`.
    pub(crate) fn partition_epoch_of(
        &self,
        parametrizer: &ParametrizerName,
    ) -> PartitionEpochNumber {
        match self.partition_epochs.get(parametrizer) {
            Some(epoch) => epoch.number,
            None => PartitionEpochNumber::FIRST,
        }
    }

    #[cfg(test)]
    pub(crate) fn from_graph(
        domain: &DomainName,
        graph: &ActiveGraph,
    ) -> error_stack::Result<Arc<Self>, ExecutionRevisionError> {
        let scheduled =
            ScheduledDomain::new(domain.clone(), graph.unplaced_schedule_nodes(), Vec::new());
        Self::from_scheduled(&scheduled)
    }

    #[cfg(test)]
    pub(crate) fn from_scheduled(
        scheduled: &ScheduledDomain,
    ) -> error_stack::Result<Arc<Self>, ExecutionRevisionError> {
        Self::from_scheduled_at(scheduled, None)
    }

    /// Plans the domain's Models with each of its units where its committed record places it.
    /// `runtime_revision` is the committed runtime revision that carries `scheduled`, when one
    /// does.
    fn from_scheduled_at(
        scheduled: &ScheduledDomain,
        runtime_revision: Option<u64>,
    ) -> error_stack::Result<Arc<Self>, ExecutionRevisionError> {
        Self::planned(
            scheduled,
            OwnedModels::of(&scheduled.schedule)?,
            BTreeSet::new(),
            runtime_revision,
        )
    }

    /// Plans what one node runs of a domain while it goes on answering for a hostname that the
    /// domain's `committed` revision gave up. The cluster plans every move of a unit from what is
    /// committed, so the units keep the ownership fingerprints of the committed Models.
    pub(in crate::registry) fn held(
        scheduled: &ScheduledDomain,
        committed: &Self,
    ) -> error_stack::Result<Arc<Self>, ExecutionRevisionError> {
        let mut released_ingestors = BTreeSet::new();
        for node in scheduled.schedule.nodes.keys() {
            if node.kind == ModelKind::Ingestor && !committed.nodes.contains_key(node) {
                released_ingestors
                    .insert(DomainNodeRef::new(scheduled.domain().clone(), node.clone()));
            }
        }
        Self::planned(
            scheduled,
            committed.owned_models.clone(),
            released_ingestors,
            committed.runtime_revision,
        )
    }

    fn planned(
        scheduled: &ScheduledDomain,
        owned_models: OwnedModels,
        released_ingestors: BTreeSet<DomainNodeRef>,
        runtime_revision: Option<u64>,
    ) -> error_stack::Result<Arc<Self>, ExecutionRevisionError> {
        let ScheduledDomain {
            schedule,
            placement,
        } = scheduled;
        let domain = &schedule.domain;
        for placed in scheduled.nodes() {
            if !placed.units_match_declaration(&scheduled.holding_units_of(placed)) {
                return Err(Report::new(ExecutionRevisionError::UnitDeclaration {
                    domain: domain.clone(),
                    node: placed.identity(),
                }));
            }
        }
        let activation = DomainActivationPlan::from_scheduled_nodes(domain, &schedule.nodes)
            .change_context_lazy(|| ExecutionRevisionError::Activation {
                domain: domain.clone(),
            })?;
        let resources = ResourceExecutionPlans::from_scheduled_nodes(
            domain,
            &schedule.nodes,
            placement,
            &activation,
        )
        .change_context_lazy(|| ExecutionRevisionError::Resources {
            domain: domain.clone(),
        })?;
        let entrypoints = EntrypointPlans::from_scheduled_nodes(
            domain,
            &schedule.nodes,
            placement,
            &activation,
            &schedule.partition_topology,
            &schedule.partition_epochs,
        )
        .change_context_lazy(|| ExecutionRevisionError::Entrypoints {
            domain: domain.clone(),
        })?;
        let emitters =
            EmitterExecutionPlans::from_scheduled_nodes(&schedule.nodes, placement, &activation)
                .change_context_lazy(|| ExecutionRevisionError::Emitters {
                    domain: domain.clone(),
                })?;
        let processors = parametrized_node_specs_from_scheduled_nodes(&schedule.nodes);
        let message_errors =
            ErrorArmsSpecs::from_scheduled_nodes(domain, &schedule.nodes, &activation)
                .change_context_lazy(|| ExecutionRevisionError::MessageErrors {
                    domain: domain.clone(),
                })?;
        let source_digest = Self::source_digest(scheduled, &owned_models)?;
        let nodes = scheduled
            .nodes()
            .map(|placed| {
                (
                    placed.identity(),
                    ExecutionNode::from_scheduled(placed, scheduled),
                )
            })
            .collect();
        Ok(Arc::new(Self {
            domain: domain.clone(),
            runtime_revision,
            source_digest,
            nodes,
            activation,
            resources,
            entrypoints,
            emitters,
            processors,
            message_errors,
            released_ingestors,
            owned_models,
            partition_epochs: schedule.partition_epochs.clone(),
            partition_topology: schedule.partition_topology.clone(),
        }))
    }

    /// What a handoff of `unit` is planned against while this revision is committed: the domain's
    /// Models with the placement and guest-state lifetime of the unit, or of every unit of its
    /// ingestor.
    pub(crate) fn ownership_base(&self, unit: &NodeUnitRef) -> [u8; 32] {
        self.owned_models.base(&unit.node, &self.owned_units(unit))
    }

    /// What a forced recovery of `unit` is prepared against while this revision is installed:
    /// scoped to `unit` and its own node definition, parametrization, partition transition,
    /// placement, move history and guest-state lifetime without covering unrelated graph nodes.
    pub(crate) fn forced_recovery_base(&self, unit: &NodeUnitRef) -> [u8; 32] {
        let execution_node = self.nodes.get(&unit.node);
        let resolved_parametrization = match execution_node {
            Some(node) => node.resolved_parametrization.as_ref(),
            None => None,
        };
        let parametrizer = match execution_node {
            Some(node) => match node.parametrizer.as_ref() {
                Some(parametrizer) => Some(&parametrizer.name),
                None => match node.resolved_parametrization.as_ref() {
                    Some(parametrization) => parametrization.parametrizer(),
                    None => None,
                },
            },
            None => None,
        };
        let partition_epoch = match parametrizer {
            Some(parametrizer) => self.partition_epochs.get(parametrizer),
            None => None,
        };
        let partition_transition = match execution_node {
            Some(node) => node.partition_transition.as_ref(),
            None => None,
        };
        let scope = ForcedRecoveryScope {
            resolved_parametrization,
            partition_epoch,
            partition_transition,
        };
        self.owned_models.forced_recovery_base(
            &unit.node,
            &scope,
            &self.forced_recovery_owned_units(unit),
        )
    }

    /// What a handoff of `unit` that commits this revision leaves committed: the definition of the
    /// unit's node with what [`Self::ownership_base`] covers of its units.
    pub(crate) fn ownership_target(&self, unit: &NodeUnitRef) -> [u8; 32] {
        self.owned_models
            .target(&unit.node, &self.owned_units(unit))
    }

    /// Whether the owner this revision gives `unit` goes on from the state the unit keeps under
    /// `installed`: both revisions key that state by the same identity. A commit that alters the
    /// unit's node beside moving it keys the state anew, so the next owner finds no copy that was
    /// taken before the commit, and a unit this revision doesn't have goes on nowhere.
    pub(crate) fn continues_unit_state(&self, installed: &Self, unit: &NodeUnitRef) -> bool {
        let (Some(node), Some(installed_node)) =
            (self.nodes.get(&unit.node), installed.nodes.get(&unit.node))
        else {
            return false;
        };
        let (Some(placed), Some(installed_unit)) = (
            node.units.get(&unit.unit),
            installed_node.units.get(&unit.unit),
        ) else {
            return false;
        };
        node.schema_fingerprint == installed_node.schema_fingerprint
            && node.inferencer_model == installed_node.inferencer_model
            && placed.wasm_state_generations == installed_unit.wasm_state_generations
    }

    fn owned_units(&self, unit: &NodeUnitRef) -> Vec<UnitOwnership<'_>> {
        let mut owned = Vec::new();
        if let Some(node) = self.nodes.get(&unit.node) {
            for (identity, revised) in &node.units {
                if owns_units_together(&unit.node) || *identity == unit.unit {
                    owned.push(UnitOwnership::revised((identity, revised)));
                }
            }
        }
        owned
    }

    fn forced_recovery_owned_units(
        &self,
        unit: &NodeUnitRef,
    ) -> Vec<ForcedRecoveryUnitOwnership<'_>> {
        let mut owned = Vec::new();
        if let Some(node) = self.nodes.get(&unit.node) {
            for (identity, revised) in &node.units {
                if owns_units_together(&unit.node) || *identity == unit.unit {
                    owned.push(ForcedRecoveryUnitOwnership::revised((identity, revised)));
                }
            }
        }
        owned
    }

    /// Non-security BLAKE3: identifies the trusted schedule used to construct one execution revision
    /// and the committed Models its units are owned under. A domain that goes on answering for a
    /// hostname it gave up can keep its schedule while the committed Models change.
    fn source_digest(
        scheduled: &ScheduledDomain,
        owned_models: &OwnedModels,
    ) -> error_stack::Result<[u8; 32], ExecutionRevisionError> {
        // JSON object keys cannot encode NodeRef or numbered Unit values. Preserve the complete
        // ordered schedule as pairs at both map boundaries.
        #[derive(serde::Serialize)]
        struct NodeDigest<'a> {
            identity: &'a NodeRef,
            identifier: &'a ModelName,
            config: std::borrow::Cow<'a, nervix_models::Model>,
            resolved_parametrization: &'a Option<ResolvedParametrization>,
            schema_fingerprint: SchemaFingerprint,
            units: Vec<(&'a Unit, &'a nervix_models::ScheduledUnit)>,
        }
        let schedule = &scheduled.schedule;
        let nodes = schedule
            .nodes
            .iter()
            .map(|(identity, node)| NodeDigest {
                identity,
                identifier: &node.identifier,
                config: node.config.execution_configuration(),
                resolved_parametrization: &node.resolved_parametrization,
                schema_fingerprint: node.schema_fingerprint,
                units: scheduled.placement.of(identity).units.iter().collect(),
            })
            .collect::<Vec<_>>();
        // Partition epochs are part of the source: a retirement may end a transition without
        // changing any node's units.
        let epochs = schedule.partition_epochs.iter().collect::<Vec<_>>();
        let encoded = serde_json::to_vec(&(
            &schedule.domain,
            nodes,
            &schedule.placement_groups,
            epochs,
            &schedule.partition_topology,
        ))
        .map_err(|error| {
            Report::new(ExecutionRevisionError::RevisionIdentity {
                domain: schedule.domain.clone(),
            })
            .attach_printable(error)
        })?;
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"nervix/execution-revision/source-schedule");
        hasher.update(owned_models.whole());
        hasher.update(&encoded);
        Ok(*hasher.finalize().as_bytes())
    }
}

pub(crate) struct PlannedDomainChange {
    pub(crate) revision: Arc<ExecutionRevision>,
    pub(crate) predecessor_digest: Option<[u8; 32]>,
    pub(crate) delta: ExecutionDelta,
}

pub(crate) struct PlannedClusterRevision {
    pub(crate) domains: BTreeMap<DomainName, PlannedDomainChange>,
    /// The hostnames whose previous owners go on answering on this node. The change of a domain
    /// that gives one of them up leads to what the domain runs meanwhile.
    pub(crate) transfers: HostnameTransfers,
}

impl PlannedClusterRevision {
    /// The plans of `desired` for a node that runs none of its domains.
    pub(crate) fn of(
        desired: &ClusterSchedule,
    ) -> error_stack::Result<Self, ExecutionRevisionError> {
        InstalledSchedule::default().changes(desired, None)
    }

    /// The schedule `domain`'s execution runs once it runs its change of this plan of `desired`.
    fn schedule_of<'a>(
        &'a self,
        domain: &DomainName,
        desired: &'a ClusterSchedule,
    ) -> Option<&'a ScheduledDomain> {
        match self.transfers.givers.get(domain) {
            Some(giver) => Some(&giver.schedule),
            None => desired.domain(domain),
        }
    }

    /// The graph node `unit` belongs to, as this revision has it.
    fn node_of(&self, unit: &DomainNodeUnitRef) -> Option<&ExecutionNode> {
        let domain = self.domains.get(&unit.entity.domain)?;
        domain.revision.nodes.get(&unit.entity.node)
    }

    /// Whether `unit` executes on `node` once this revision is applied.
    pub(crate) fn executes_on(&self, unit: &DomainNodeUnitRef, node: &ClusterNodeName) -> bool {
        let Some(entity) = self.node_of(unit) else {
            return false;
        };
        entity.unit_executes_on(unit.unit, node)
    }

    /// Whether this revision keeps `unit` but has no cluster node for it, neither to execute it nor
    /// to keep a replica of it.
    pub(crate) fn leaves_unplaced(&self, unit: &DomainNodeUnitRef) -> bool {
        let Some(entity) = self.node_of(unit) else {
            return false;
        };
        let Some(placed) = entity.units.get(&unit.unit) else {
            return false;
        };
        placed.primary_node.is_none() && placed.assigned_nodes.is_empty()
    }
}

/// A committed revision as one node plans it: the whole schedule and the state of every domain,
/// beside what the node serves now.
#[derive(Clone, Copy)]
pub(crate) struct CommittedRevision<'a> {
    /// The number every node knows the revision by. It is absent for a schedule no committed
    /// revision carries, which only a test applies.
    pub(crate) runtime_revision: Option<u64>,
    pub(crate) schedule: &'a ClusterSchedule,
    pub(crate) domains: &'a BTreeMap<DomainName, DomainState>,
}

/// What one domain's execution on this node runs.
#[derive(Debug)]
struct InstalledDomain {
    /// The schedule the execution was built from.
    schedule: ScheduledDomain,
    /// The source digest of the execution's revision.
    digest: [u8; 32],
}

/// The schedule this node's runtime runs, domain by domain: for each domain with an installed
/// execution, the schedule that execution was built from. It is the committed one, except for a
/// domain that goes on answering for a hostname the committed one takes from it.
///
/// A node applies a cluster revision one domain after another and records the revision as applied
/// only once every domain took it. An attempt that fails part way leaves the domains it already
/// reached running the new revision. Each domain's next change is planned against the schedule
/// that domain runs, never against the last revision the node applied in full, so a later revision
/// reaches a domain a failed attempt moved forward in place, as it reaches every other domain.
#[derive(Debug, Default)]
pub(crate) struct InstalledSchedule {
    domains: BTreeMap<DomainName, InstalledDomain>,
}

/// What one attempt to apply a planned revision left installed.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct InstalledAttempt {
    /// The domains whose execution the attempt brought to the planned revision.
    pub(crate) advanced: Vec<DomainName>,
    /// The domains whose execution runs a revision neither the planned change nor its predecessor
    /// produced, which schedule application did not install. Their next change is planned as for
    /// a domain the node does not run yet, so it replaces their execution.
    pub(crate) unplanned: Vec<DomainName>,
}

impl InstalledSchedule {
    /// The schedule the execution of `domain` on this node was built from.
    pub(in crate::registry) fn domain(&self, domain: &DomainName) -> Option<&ScheduledDomain> {
        let installed = self.domains.get(domain)?;
        Some(&installed.schedule)
    }

    /// The change that brings each domain of `desired` to it from what its execution runs.
    /// `runtime_revision` is the committed runtime revision that carries `desired`, when one does.
    fn changes(
        &self,
        desired: &ClusterSchedule,
        runtime_revision: Option<u64>,
    ) -> error_stack::Result<PlannedClusterRevision, ExecutionRevisionError> {
        let mut domains = BTreeMap::new();
        for (domain, scheduled) in &desired.domains {
            let revision = ExecutionRevision::from_scheduled_at(scheduled, runtime_revision)?;
            domains.insert(domain.clone(), self.change(domain, scheduled, revision));
        }
        Ok(PlannedClusterRevision {
            domains,
            transfers: HostnameTransfers::default(),
        })
    }

    /// The change that brings `domain` to `revision`, which was built from `scheduled`.
    fn change(
        &self,
        domain: &DomainName,
        scheduled: &ScheduledDomain,
        revision: Arc<ExecutionRevision>,
    ) -> PlannedDomainChange {
        let Some(installed) = self.domains.get(domain) else {
            return PlannedDomainChange {
                revision,
                predecessor_digest: None,
                delta: ExecutionDelta::between(None, Some(scheduled)),
            };
        };
        let delta = if installed.digest == revision.source_digest {
            ExecutionDelta::Unchanged
        } else {
            match ExecutionDelta::between(Some(&installed.schedule), Some(scheduled)) {
                // The committed Models changed beside a schedule that stays, so the execution
                // takes the revision, whose units they own, in place.
                ExecutionDelta::Unchanged => ExecutionDelta::Dynamic(Vec::new()),
                delta => delta,
            }
        };
        PlannedDomainChange {
            revision,
            predecessor_digest: Some(installed.digest),
            delta,
        }
    }

    /// Plans `committed` on `node` against the schedule each domain's execution runs. A hostname the
    /// revision hands to another domain keeps the owners `served` names until the next ones answer,
    /// and the domains that give it up are planned to what they run meanwhile.
    pub(crate) fn plan(
        &self,
        node: &ClusterNodeName,
        committed: CommittedRevision<'_>,
        served: &ServedHostnames,
    ) -> error_stack::Result<PlannedClusterRevision, ExecutionRevisionError> {
        let mut planned = self.changes(committed.schedule, committed.runtime_revision)?;
        let transfers = HostnameTransferQuestion {
            node,
            served,
            installed: self,
            desired: committed.schedule,
            domains: committed.domains,
            revisions: &planned.domains,
        }
        .decide();
        for (domain, giver) in &transfers.givers {
            let change = self.change(domain, &giver.schedule, giver.revision.clone());
            planned.domains.insert(domain.clone(), change);
        }
        planned.transfers = transfers;
        Ok(planned)
    }

    /// Records the schedule each domain's execution runs once an attempt to apply `planned` has
    /// ended, whether it applied every domain or failed part way. `planned` is what [`Self::plan`]
    /// returned for `desired`, and `installed` holds the source digest of every domain execution
    /// the runtime holds now.
    ///
    /// A domain whose execution runs the planned revision records the schedule it was planned to,
    /// and one whose execution still runs its predecessor keeps the schedule it had, as does a domain
    /// `desired` no longer holds while its execution still runs. A domain without an execution
    /// records nothing, and neither does one whose execution runs a revision neither schedule
    /// produced.
    pub(crate) fn record_attempt(
        &mut self,
        planned: &PlannedClusterRevision,
        desired: &ClusterSchedule,
        installed: &BTreeMap<DomainName, [u8; 32]>,
    ) -> InstalledAttempt {
        let mut before = std::mem::take(&mut self.domains);
        let mut attempt = InstalledAttempt::default();
        for (domain, digest) in installed {
            let runs = match planned.domains.get(domain) {
                Some(change) if change.revision.source_digest == *digest => {
                    if change.predecessor_digest != Some(*digest) {
                        attempt.advanced.push(domain.clone());
                    }
                    planned
                        .schedule_of(domain, desired)
                        .map(|schedule| InstalledDomain {
                            schedule: schedule.clone(),
                            digest: *digest,
                        })
                }
                Some(change) if change.predecessor_digest == Some(*digest) => before.remove(domain),
                Some(_) => {
                    attempt.unplanned.push(domain.clone());
                    None
                }
                // A domain the desired schedule no longer holds runs until its removal succeeds.
                None => before.remove(domain),
            };
            if let Some(runs) = runs {
                self.domains.insert(domain.clone(), runs);
            }
        }
        attempt
    }
}

/// The exact runtime changes chosen while both committed schedule shapes are still available in
/// the decision layer. No executable Model crosses the application boundary.
pub(crate) enum ExecutionDelta {
    Unchanged,
    Dynamic(Vec<DynamicExecutionUpdate>),
    EntitySwap(Box<EntitySwapExecution>),
    Rebuild,
}

pub(crate) struct EntitySwapExecution {
    pub(crate) entities: Vec<NodeRef>,
    /// Every unit whose cluster nodes the change replaces, as its owner or as its replicas.
    pub(crate) reassignments: Vec<NodeUnitRef>,
    pub(crate) dynamic_updates: Vec<DynamicExecutionUpdate>,
    pub(crate) state_purges: BTreeMap<NodeRef, Vec<StatePurge>>,
    pub(crate) gate_relays: Vec<nervix_models::RelayName>,
    /// The input relays of the units a forced recovery took from a lost node. What this node still
    /// has on its way to such a node goes on without waiting for its answer.
    pub(crate) forced_recovery_relays: Vec<nervix_models::RelayName>,
    /// The order in which the swap holds relays and stops the parts it replaces, upstream first.
    pub(crate) stop_order: SwapStopOrder,
    /// What the units that the change takes from a node which still runs them have to know there:
    /// whose confirmation of a row would be lost with their state, and whose due results another
    /// node sends.
    pub(crate) state_left_behind: StateLeftBehind,
}

pub(crate) enum DynamicExecutionUpdate {
    RelayCapacity {
        relay: nervix_models::RelayName,
        capacity: std::num::NonZeroUsize,
    },
    Processor,
    WasmStateReset {
        processor: ModelName,
        reset: WasmStateReset,
    },
    EmitterFlush {
        emitter: nervix_models::EmitterName,
        policy: FlushPolicy,
    },
    VhostTlsVersion,
    /// The client mounts another version of its resource; every local emitter using it reloads its
    /// connector generation in place while keeping buffered writes and acknowledgements intact.
    ClientMountVersion {
        client: nervix_models::ClientName,
    },
    /// The partition transition of the parametrizer dividing `node` retired: the node's units stop
    /// claiming keys in place, and the units that held only the previous count's keys end.
    PartitionTransitionRetired {
        node: NodeRef,
    },
}

impl From<DynamicModelUpdate> for DynamicExecutionUpdate {
    fn from(update: DynamicModelUpdate) -> Self {
        match update {
            DynamicModelUpdate::RelayCapacity { relay, capacity } => {
                Self::RelayCapacity { relay, capacity }
            }
            DynamicModelUpdate::Processor { .. } => Self::Processor,
            DynamicModelUpdate::WasmStateReset { processor, reset } => {
                Self::WasmStateReset { processor, reset }
            }
            DynamicModelUpdate::Emitter { emitter, config } => Self::EmitterFlush {
                emitter,
                policy: config.flush_policy.clone(),
            },
            DynamicModelUpdate::VhostTlsVersion { .. } => Self::VhostTlsVersion,
            DynamicModelUpdate::ClientMountVersion { client } => {
                Self::ClientMountVersion { client }
            }
            DynamicModelUpdate::PartitionTransitionRetired { node } => {
                Self::PartitionTransitionRetired { node }
            }
        }
    }
}

impl ExecutionDelta {
    pub(crate) fn between(
        existing: Option<&ScheduledDomain>,
        desired: Option<&ScheduledDomain>,
    ) -> Self {
        match ScheduleDelta::between(existing, desired) {
            ScheduleDelta::Unchanged => Self::Unchanged,
            ScheduleDelta::Dynamic(updates) => {
                Self::Dynamic(updates.into_iter().map(Into::into).collect())
            }
            ScheduleDelta::EntitySwap {
                entities,
                mut reassignments,
                replica_changes,
                dynamic_updates,
            } => {
                // A cluster node takes up both in the same way: it compares what it ran and kept of
                // each unit with what it runs and keeps of it from then on.
                reassignments.extend(replica_changes);
                let reassignments = SortedSet::from_unsorted(reassignments).into_vec();
                let mut state_purges = BTreeMap::new();
                if let (Some(existing), Some(desired)) = (existing, desired) {
                    for entity in &entities {
                        if let (Some(before), Some(after)) = (
                            existing.schedule.nodes.get(entity),
                            desired.schedule.nodes.get(entity),
                        ) {
                            state_purges.insert(
                                entity.clone(),
                                before
                                    .config
                                    .change_aspects_against(&after.config)
                                    .state_purges(),
                            );
                        }
                    }
                }
                let mut forced_recovery_relays = Vec::new();
                let gate_relays = if let Some(desired) = desired {
                    let mut gated = entities.clone();
                    gated.extend(reassignments.iter().map(|unit| unit.node.clone()));
                    let mut forced = Vec::new();
                    for reassigned in &reassignments {
                        let Some(previous) = existing else {
                            continue;
                        };
                        let (Some(before_unit), Some(after_unit)) = (
                            previous.placement.unit(reassigned),
                            desired.placement.unit(reassigned),
                        ) else {
                            continue;
                        };
                        // A completed transition remains in the schedule through later replica
                        // changes. Only a new execution-owner move retires delivery channels.
                        if before_unit.primary_node == after_unit.primary_node {
                            continue;
                        }
                        if let Some(OwnershipTransition {
                            state_recovery:
                                OwnershipStateRecoveryOutcome::Unverified
                                | OwnershipStateRecoveryOutcome::Reset,
                            ..
                        }) = &after_unit.ownership_transition
                        {
                            forced.push(reassigned.node.clone());
                        }
                    }
                    forced_recovery_relays =
                        entity_pause_relays_for_schedule(&desired.schedule, &forced);
                    entity_pause_relays_for_schedule(&desired.schedule, &gated)
                } else {
                    Vec::new()
                };
                let stop_order = match existing {
                    Some(previous) => {
                        let mut gated = entities.clone();
                        gated.extend(reassignments.iter().map(|unit| unit.node.clone()));
                        // The swap holds the input relays every replaced or moved node had and
                        // the ones it has now, as the runtime engages them.
                        let mut held = entity_pause_relays_for_schedule(&previous.schedule, &gated);
                        held.extend(gate_relays.iter().cloned());
                        SwapStopOrder::plan(&previous.schedule, &gated, &held)
                    }
                    None => SwapStopOrder::default(),
                };
                let state_left_behind = match (existing, desired) {
                    (Some(existing), Some(desired)) => {
                        StateLeftBehind::between(existing, desired, &reassignments)
                    }
                    _ => StateLeftBehind::default(),
                };
                Self::EntitySwap(Box::new(EntitySwapExecution {
                    entities,
                    reassignments,
                    dynamic_updates: dynamic_updates.into_iter().map(Into::into).collect(),
                    state_purges,
                    gate_relays,
                    forced_recovery_relays,
                    stop_order,
                    state_left_behind,
                }))
            }
            ScheduleDelta::Rebuild => Self::Rebuild,
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "decision tests exercise semantic Models and language fixtures outside product \
                  execution"
    )
)]
mod tests {
    //! Layer: test harness.
    //! Owns: decision identities, placement and handoff consistency regressions.
    //! Depends on: production decisions, vocabulary and semantic language fixtures.
    //! Must not know: runtime execution or external services.

    use meticulous::OptionExt as _;
    use nervix_arbitrary::{Arbitrary, Domain};
    use nervix_models::{
        CreateRelay, CreateSchema, Model, NodePlacement, NodeSchedule, RelayParametrization,
        SchemaField,
    };
    use nonzero_ext::nonzero;

    use super::*;
    use crate::registry::{OwnershipFingerprints, test_fixtures::named};

    fn relay() -> NodeRef {
        NodeRef::new(ModelKind::Relay, named::<ModelName>("events"))
    }

    /// Where the units of the fixture's relay run, to place them elsewhere.
    fn relay_placement(scheduled: &mut ScheduledDomain) -> &mut NodePlacement {
        scheduled
            .placement
            .of_mut(&relay())
            .assured("the fixture schedules its relay")
    }

    /// Places the fixture's relay on `owner` alone.
    fn place_relay(scheduled: &mut ScheduledDomain, owner: &ClusterNodeName) {
        relay_placement(scheduled).place_every_unit(Some(owner.clone()), vec![owner.clone()]);
    }

    fn schedule(capacity: std::num::NonZeroUsize) -> ScheduledDomain {
        domain_schedule("testing", capacity)
    }

    /// A relay of `capacity` and its schema in `domain`.
    fn domain_schedule(domain: &str, capacity: std::num::NonZeroUsize) -> ScheduledDomain {
        let fingerprint = SchemaFingerprint::from_digest([7; 32]);
        let schema = NodeSchedule::new(
            Model::Schema(CreateSchema {
                labels: Default::default(),
                name: named("event"),
                fields: vec![SchemaField {
                    name: named("value"),
                    ty: nervix_models::ParseAsType::I64,
                    optional: false,
                    sensitive: false,
                }],
            }),
            fingerprint,
        );
        let relay = NodeSchedule::new(
            Model::Relay(CreateRelay {
                labels: Default::default(),
                memory_request: None,
                name: named("events"),
                schema: named("event"),
                buffer: capacity,
                parametrization: RelayParametrization::unparametrized(),
                materialized_state: None,
            }),
            fingerprint,
        )
        .with_resolved_parametrization(Some(ResolvedParametrization::unparametrized()));
        ScheduledDomain::new(named(domain), vec![schema, relay], Vec::new())
    }

    /// Which nodes execute a graph node is told in two ways, by asking about one node and by
    /// listing them all. Both say the same of a node with a primary, of one that has none, and of a
    /// listener, which executes wherever it is assigned.
    #[test]
    fn the_execution_nodes_are_exactly_the_nodes_an_entity_executes_on() {
        let cluster = ["node-1", "node-2", "node-3"].map(named::<ClusterNodeName>);
        let [owner, replica, _] = cluster.clone();
        let assigned = vec![owner.clone(), replica.clone()];
        for (primary, listens, expected) in [
            (Some(owner.clone()), false, vec![&owner]),
            (None, false, vec![&owner, &replica]),
            (Some(owner.clone()), true, vec![&owner, &replica]),
            (None, true, vec![&owner, &replica]),
        ] {
            let mut scheduled = schedule(nonzero!(2usize));
            relay_placement(&mut scheduled).place_every_unit(primary, assigned.clone());
            let revision = ExecutionRevision::from_scheduled(&scheduled)
                .assured("the fixture schedules a complete domain");
            let mut entity = revision.nodes[&relay()].clone();
            entity.executes_on_every_cluster_node = listens;

            let executing = cluster.iter().filter(|node| entity.executes_on(node));
            assert_eq!(entity.execution_nodes(), executing.collect());
            assert_eq!(entity.execution_nodes(), expected.into_iter().collect());
        }
    }

    #[test]
    fn inferencer_model_identity_covers_every_pinned_model_and_state_field() {
        use nervix_models::{
            AckMode, CreateInferencer, InferencerInputSource, InferencerStateDeclaration,
            InferencerStateInitial, InferencerStateInitialization, InferencerStateSave,
            InferencerTensorDeclaration, InferencerTensorDimension, InferencerTensorElementType,
            InferencerTensorMapping, InferencerTensorRepresentation, InferencerTensorSchema,
            NodeParametrization, ProcessorInputs, ProcessorOutputs,
        };
        let schema = |size| InferencerTensorSchema {
            representation: InferencerTensorRepresentation::Dense,
            element_type: InferencerTensorElementType::F32,
            dimensions: vec![InferencerTensorDimension::Fixed(
                std::num::NonZeroU32::new(size).expect("positive axis"),
            )],
        };
        let base = CreateInferencer {
            labels: Default::default(),
            name: named("running"),
            from: ProcessorInputs::single(named("features")),
            output_routes: ProcessorOutputs::single(named("scored")),
            parametrized_by: NodeParametrization::Unparametrized,
            resource: named("inference"),
            resource_version: 17,
            file: "models/running_sum.onnx".into(),
            working_memory: nervix_models::InferencerWorkingMemory::Released,
            inputs: vec![
                InferencerTensorMapping {
                    tensor: "features".into(),
                    schema: schema(2),
                    source: InferencerInputSource::Expression(
                        nervix_plexus::parse_expression("input.vector").expect("current mapping"),
                    ),
                },
                InferencerTensorMapping {
                    tensor: "state_in".into(),
                    schema: schema(2),
                    source: InferencerInputSource::State(named("total")),
                },
            ],
            state: Some(InferencerStateDeclaration {
                schema: named("running_state"),
                initialize: vec![InferencerStateInitialization {
                    field: named("total"),
                    value: InferencerStateInitial::Zeros,
                }],
                save: vec![InferencerStateSave {
                    field: named("total"),
                    output: InferencerTensorDeclaration {
                        tensor: "state_out".into(),
                        schema: schema(2),
                    },
                }],
            }),
            output_schema: vec![InferencerTensorDeclaration {
                tensor: "score".into(),
                schema: schema(1),
            }],
            mode: AckMode::Attached,
            filter_where: None,
            materialized_state: vec![],
            error_arms: nervix_models::ErrorArms::NONE,
        };
        let identity = |model| {
            inferencer_model_fingerprint(&ScheduledNode::new(
                Model::Inferencer(model),
                SchemaFingerprint::from_digest([7; 32]),
            ))
        };
        fn state(model: &mut CreateInferencer) -> &mut InferencerStateDeclaration {
            model.state.as_mut().expect("the base declares state")
        }
        let expected = identity(base.clone()).expect("stateful models have an identity");
        assert_eq!(identity(base.clone()), Some(expected));
        let mut changed = base.clone();
        changed.resource = named("another_model");
        assert_ne!(identity(changed), Some(expected));
        let mut changed = base.clone();
        changed.resource_version += 1;
        assert_ne!(identity(changed), Some(expected));
        let mut changed = base.clone();
        changed.file = "models/another.onnx".into();
        assert_ne!(identity(changed), Some(expected));
        let mut changed = base.clone();
        state(&mut changed).schema = named("another_state");
        assert_ne!(identity(changed), Some(expected));
        let mut changed = base.clone();
        changed.inputs[1].tensor = "another_input".into();
        assert_ne!(identity(changed), Some(expected));
        let mut changed = base.clone();
        state(&mut changed).save[0].output.tensor = "another_output".into();
        assert_ne!(identity(changed), Some(expected));
        let mut changed = base.clone();
        state(&mut changed).save[0].output.schema = schema(3);
        assert_ne!(identity(changed), Some(expected));
        let mut changed = base.clone();
        state(&mut changed).initialize[0].value = InferencerStateInitial::Constant(
            nervix_plexus::parse_expression("[0.0, 0.0]").expect("current constant"),
        );
        let positive_zero = identity(changed.clone());
        state(&mut changed).initialize[0].value = InferencerStateInitial::Constant(
            nervix_plexus::parse_expression("[-0.0, 0.0]").expect("current constant"),
        );
        assert_ne!(identity(changed), positive_zero);
        // A message input is outside the carried state's identity.
        let mut changed = base.clone();
        changed.inputs[0].source = InferencerInputSource::Expression(
            nervix_plexus::parse_expression("input.other").expect("current mapping"),
        );
        assert_eq!(identity(changed), Some(expected));
        let mut stateless = base;
        stateless.state = None;
        stateless.inputs.truncate(1);
        assert_eq!(identity(stateless), None);
    }

    #[test]
    fn complete_revision_keeps_plans_placement_and_handoff_identity_together() {
        let mut schedule = schedule(nonzero!(2usize));
        let owner = named::<ClusterNodeName>("node-1");
        let relay = relay();
        place_relay(&mut schedule, &owner);

        let revision = ExecutionRevision::from_scheduled(&schedule)
            .assured("a schema and its relay form one complete execution revision");
        let placed = revision
            .nodes
            .get(&relay)
            .assured("the revision keeps the relay placement");
        assert!(placed.executes_on(&owner));
        assert_eq!(placed.execution_node(), Some(&owner));
        assert_eq!(
            placed.schema_fingerprint,
            SchemaFingerprint::from_digest([7; 32])
        );
        assert!(
            revision
                .activation
                .relays
                .contains_key(&named::<nervix_models::RelayName>("events"))
        );
        let unit = NodeUnitRef::new(relay, Unit::SINGLE);
        let committed = OwnershipFingerprints::of(&schedule)
            .assured("the committed schedule has stable ownership fingerprints");
        assert_eq!(revision.ownership_base(&unit), committed.base(&unit));
        assert_eq!(
            revision.forced_recovery_base(&unit),
            committed.forced_recovery_base(&unit)
        );
        assert_eq!(revision.ownership_target(&unit), committed.target(&unit));
    }

    /// A node ends the hold of a planned move once it runs what is committed, which it judges by
    /// comparing the owners its running revision names with the owners the committed placement
    /// names. Both name the same owners, for the units and the entities a gate holds alike, so the
    /// comparison holds exactly once the node runs the committed schedule.
    #[test]
    fn a_revision_names_the_owner_of_each_held_unit_as_its_placement_does() {
        let relay = relay();
        let unit = NodeUnitRef::new(relay.clone(), Unit::SINGLE);
        let unscheduled = NodeRef::new(ModelKind::Relay, named::<ModelName>("unscheduled"));
        let held = [
            EntityGateTargets::Units(vec![
                unit.clone(),
                NodeUnitRef::new(unscheduled.clone(), Unit::SINGLE),
            ]),
            EntityGateTargets::Entities(vec![relay, unscheduled]),
        ];
        let source = named::<ClusterNodeName>("node-1");
        let destination = named::<ClusterNodeName>("node-2");
        let mut before = schedule(nonzero!(2usize));
        place_relay(&mut before, &source);
        let mut committed = before.clone();
        place_relay(&mut committed, &destination);
        let running = ExecutionRevision::from_scheduled(&before)
            .assured("a schema and its relay form one complete execution revision");
        let installed = ExecutionRevision::from_scheduled(&committed)
            .assured("a schema and its relay form one complete execution revision");

        for targets in &held {
            let at_destination = BTreeMap::from([(unit.clone(), Some(destination.clone()))]);
            assert_eq!(committed.placement.unit_owners(targets), at_destination);
            assert_eq!(installed.unit_owners(targets), at_destination);
            assert_eq!(
                running.unit_owners(targets),
                BTreeMap::from([(unit.clone(), Some(source.clone()))]),
                "a node that still runs the previous schedule names the source"
            );
        }
    }

    /// A unit that waits for a node is still part of its plan, and one the plan does not hold waits
    /// for none.
    #[test]
    fn a_plan_tells_a_unit_it_has_no_node_for_from_one_it_does_not_hold() {
        let unit_of = |domain: &str, relay: NodeRef| {
            DomainNodeUnitRef::new(DomainNodeRef::new(named(domain), relay), Unit::SINGLE)
        };
        let unit = unit_of("testing", relay());
        let node = named::<ClusterNodeName>("node-1");
        let mut scheduled = schedule(nonzero!(2usize));
        let plan_of = |scheduled: &ScheduledDomain| {
            PlannedClusterRevision::of(&ClusterSchedule::from_iter([scheduled.clone()]))
                .assured("a schema and its relay form one complete plan")
        };
        assert!(plan_of(&scheduled).leaves_unplaced(&unit));

        let replicas_alone = vec![node.clone(), named("node-2")];
        relay_placement(&mut scheduled).place_every_unit(None, replicas_alone);
        assert!(!plan_of(&scheduled).leaves_unplaced(&unit));
        place_relay(&mut scheduled, &node);
        let placed = plan_of(&scheduled);
        assert!(!placed.leaves_unplaced(&unit));

        let dropped = NodeRef::new(ModelKind::Relay, named::<ModelName>("dropped"));
        assert!(!placed.leaves_unplaced(&unit_of("testing", dropped)));
        assert!(!placed.leaves_unplaced(&unit_of("another", relay())));
    }

    /// The next owner of a unit goes on from the state its previous owner kept while both revisions
    /// key that state alike, wherever they place the unit.
    #[test]
    fn a_unit_continues_its_state_while_its_state_identity_stays() {
        let unit = NodeUnitRef::new(relay(), Unit::SINGLE);
        let planned = |scheduled: &ScheduledDomain| {
            ExecutionRevision::from_scheduled(scheduled)
                .assured("a schema and its relay form one complete execution revision")
        };
        let mut before = schedule(nonzero!(2usize));
        place_relay(&mut before, &named::<ClusterNodeName>("node-1"));
        let installed = planned(&before);
        let mut moved = before.clone();
        place_relay(&mut moved, &named::<ClusterNodeName>("node-2"));
        assert!(planned(&moved).continues_unit_state(&installed, &unit));

        let mut altered = moved.clone();
        altered
            .schedule
            .nodes
            .get_mut(&unit.node)
            .assured("the fixture schedules its relay")
            .schema_fingerprint = SchemaFingerprint::from_digest([8; 32]);
        assert!(!planned(&altered).continues_unit_state(&installed, &unit));

        let changed = |change: fn(&mut ExecutionNode)| {
            let mut revision = planned(&moved);
            let node = Arc::get_mut(&mut revision)
                .verified("nothing else holds the revision planned above")
                .nodes
                .get_mut(&unit.node)
                .assured("the revision plans the fixture's relay");
            change(node);
            revision
        };
        let rebound = changed(|node| {
            node.inferencer_model = Some(nervix_models::InferencerModelFingerprint::from_digest(
                [1; 32],
            ));
        });
        assert!(!rebound.continues_unit_state(&installed, &unit));
        let reset = changed(|node| {
            for placed in node.units.values_mut() {
                placed.wasm_state_generations = Some(WasmStateGenerations::first());
            }
        });
        assert!(!reset.continues_unit_state(&installed, &unit));

        for absent in [
            NodeUnitRef::new(
                NodeRef::new(ModelKind::Relay, named::<ModelName>("unscheduled")),
                Unit::SINGLE,
            ),
            NodeUnitRef::new(relay(), Unit::partition(1)),
        ] {
            assert!(!installed.continues_unit_state(&installed, &absent));
        }
    }

    /// A preparation of one unit is fenced by that unit, so whatever else a schedule does to
    /// another unit leaves the preparation good. Models that change are another base for every
    /// unit, and another target only for the units of a node they define otherwise.
    #[test]
    fn a_handoff_is_fenced_by_its_base_models_and_by_its_target_node() {
        let owner = named::<ClusterNodeName>("node-1");
        let destination = named::<ClusterNodeName>("node-2");
        let mut before = schedule(nonzero!(2usize));
        place_relay(&mut before, &owner);
        let other = NodeRef::new(ModelKind::Relay, named::<ModelName>("other"));
        let mut scheduled_other = before
            .node(&relay())
            .assured("the fixture schedules its relay")
            .cloned();
        let Model::Relay(config) = scheduled_other.node.config.as_mut() else {
            unreachable!("the scheduled relay carries a relay model");
        };
        config.name = named("other");
        let scheduled_other = NodeSchedule::new(
            *scheduled_other.node.config,
            scheduled_other.node.schema_fingerprint,
        )
        .with_resolved_parametrization(Some(ResolvedParametrization::unparametrized()))
        .placed_on(Some(owner.clone()), vec![owner.clone()]);
        before
            .placement
            .place(other.clone(), scheduled_other.placement);
        before
            .schedule
            .nodes
            .insert(other.clone(), scheduled_other.node);
        let moving = NodeUnitRef::new(relay(), Unit::SINGLE);
        let staying = NodeUnitRef::new(other, Unit::SINGLE);
        let base = |scheduled: &ScheduledDomain, unit: &NodeUnitRef| {
            OwnershipFingerprints::of(scheduled)
                .assured("the fixture schedule fingerprints")
                .base(unit)
        };
        let target = |scheduled: &ScheduledDomain, unit: &NodeUnitRef| {
            OwnershipFingerprints::of(scheduled)
                .assured("the fixture schedule fingerprints")
                .target(unit)
        };

        let mut moved = before.clone();
        place_relay(&mut moved, &destination);
        for fingerprint in [base, target] {
            assert_ne!(fingerprint(&moved, &moving), fingerprint(&before, &moving));
            assert_eq!(
                fingerprint(&moved, &staying),
                fingerprint(&before, &staying),
                "a move of another unit leaves this one's preparation good"
            );
        }
        assert_ne!(base(&before, &moving), target(&before, &moving));

        let mut recorded = before.clone();
        relay_placement(&mut recorded)
            .single_unit_mut()
            .ownership_transition = Some(OwnershipTransition {
            id: "recorded".into(),
            source: owner,
            destination,
            state_recovery: OwnershipStateRecoveryOutcome::Complete,
            resets: Vec::new(),
        });
        for fingerprint in [base, target] {
            assert_eq!(
                fingerprint(&recorded, &moving),
                fingerprint(&before, &moving),
                "the recorded transition describes a handoff rather than what it is fenced by"
            );
        }

        let mut observed = before.clone();
        observed.schedule = observed.schedule.with_partition_topology({
            let mut topology = nervix_models::PartitionTopology::default();
            topology.suspended.insert(named("intake"));
            topology
        });
        let mut redefined = before.clone();
        let Model::Relay(config) = redefined
            .schedule
            .nodes
            .get_mut(&staying.node)
            .assured("the fixture schedules the other relay")
            .config
            .as_mut()
        else {
            unreachable!("the scheduled relay carries a relay model");
        };
        config.buffer = nonzero!(9usize);
        for changed in [&observed, &redefined] {
            for unit in [&moving, &staying] {
                assert_ne!(
                    base(changed, unit),
                    base(&before, unit),
                    "a move commits only against the Models it was planned from"
                );
            }
        }
        for unit in [&moving, &staying] {
            assert_eq!(target(&observed, unit), target(&before, unit));
        }
        assert_eq!(
            target(&redefined, &moving),
            target(&before, &moving),
            "what a later change defines of another node leaves a committed move good"
        );
        assert_ne!(target(&redefined, &staying), target(&before, &staying));
    }

    /// What a node's parametrization declares is part of its target, a partition count its
    /// parametrizer declares included. The count an inherited parametrizer takes from its topics is
    /// observed, so the target is the same before the first observation and under every count.
    #[test]
    fn a_target_covers_a_declared_partition_count_and_no_observed_one() {
        use nervix_models::ResolvedParametrizerPartitions::{Direct, Inherited};

        let owner = named::<ClusterNodeName>("node-1");
        let moved = NodeUnitRef::new(relay(), Unit::SINGLE);
        let target = |partitions: Option<nervix_models::ResolvedParametrizerPartitions>| {
            let mut scheduled = schedule(nonzero!(2usize));
            place_relay(&mut scheduled, &owner);
            let key_schema = scheduled
                .schedule
                .configured::<CreateSchema>(named::<ModelName>("event"))
                .assured("the schedule declares its key schema")
                .clone();
            let awaiting =
                ResolvedParametrization::awaiting_topology(named("by_value"), key_schema);
            scheduled
                .schedule
                .nodes
                .get_mut(&relay())
                .assured("the fixture schedules its relay")
                .resolved_parametrization = Some(match partitions {
                Some(partitions) => awaiting.with_partitions(partitions),
                None => awaiting,
            });
            OwnershipFingerprints::of(&scheduled)
                .assured("the fixture schedule fingerprints")
                .target(&moved)
        };
        let unobserved = target(None);
        for count in [nonzero!(1u16), nonzero!(2u16), nonzero!(u16::MAX)] {
            assert_eq!(target(Some(Inherited(count))), unobserved);
            assert_ne!(target(Some(Direct(count))), unobserved);
        }
        assert_ne!(
            target(Some(Direct(nonzero!(2u16)))),
            target(Some(Direct(nonzero!(4u16)))),
            "another declared count places the unit's keys otherwise"
        );
    }

    #[test]
    fn bolero_execution_revision_preserves_unit_placement_and_reassignment() {
        bolero::check!()
            .with_iterations(256)
            .with_max_len(128)
            .for_each(|bytes: &[u8]| {
                let mut arbitrary = Arbitrary::new(bytes, Domain::Vocabulary);
                let relay = relay();
                let partition_count = u16::from(2 + arbitrary.entropy().byte() % 7);
                let partitions = nervix_models::ResolvedParametrizerPartitions::Direct(
                    std::num::NonZeroU16::new(partition_count)
                        .assured("the property declares between two and eight partitions"),
                );
                let unit = Unit::partition(
                    u32::from(arbitrary.entropy().byte()) % u32::from(partition_count),
                );
                let owner = named::<ClusterNodeName>("node-1");
                let destination = named::<ClusterNodeName>("node-2");
                let mut before = schedule(nonzero!(2usize));
                let key_schema = before
                    .schedule
                    .configured::<CreateSchema>(named::<ModelName>("event"))
                    .assured("the schedule declares its key schema")
                    .clone();
                let Model::Parametrizer(mut parametrizer) =
                    crate::registry::test_fixtures::parametrizer("by_value", "event")
                else {
                    unreachable!("the parametrizer fixture constructs a parametrizer");
                };
                parametrizer.partitions =
                    nervix_models::ParametrizerPartitions::Direct(partitions.count());
                let parametrization = ResolvedParametrization::parametrized(
                    parametrizer.name.clone(),
                    key_schema,
                    partitions,
                );
                let parametrizer = NodeSchedule::new(
                    Model::Parametrizer(parametrizer),
                    SchemaFingerprint::from_digest([7; 32]),
                )
                .placed_on(Some(owner.clone()), vec![owner.clone()]);
                let parametrizer_id = parametrizer.identity();
                before
                    .placement
                    .place(parametrizer_id.clone(), parametrizer.placement);
                before
                    .schedule
                    .nodes
                    .insert(parametrizer_id, parametrizer.node);
                let node = before
                    .take_node(&relay)
                    .assured("the fixture schedules its relay");
                let Model::Relay(mut config) = *node.node.config else {
                    unreachable!("the scheduled relay carries a relay model");
                };
                config.parametrization = RelayParametrization::parametrized_by(named("by_value"));
                let node = NodeSchedule::new(Model::Relay(config), node.node.schema_fingerprint)
                    .with_resolved_parametrization(Some(parametrization))
                    .placed_on(Some(owner.clone()), vec![owner.clone()]);
                before.placement.place(relay.clone(), node.placement);
                before.schedule.nodes.insert(relay.clone(), node.node);
                assert!(relay_placement(&mut before).place_unit(
                    unit,
                    Some(destination.clone()),
                    vec![destination.clone()],
                ));

                let revision = ExecutionRevision::from_scheduled(&before)
                    .assured("the unit-keyed schedule plans");
                let planned = &revision.nodes[&relay];
                assert_eq!(planned.units.len(), usize::from(partition_count));
                for (key, placement) in &planned.units {
                    let expected = if *key == unit { &destination } else { &owner };
                    assert_eq!(placement.primary_node.as_ref(), Some(expected));
                    assert_eq!(placement.assigned_nodes, vec![expected.clone()]);
                }

                let mut after = before.clone();
                assert!(relay_placement(&mut after).place_unit(
                    unit,
                    Some(owner.clone()),
                    vec![owner.clone()],
                ));
                assert!(matches!(
                    ScheduleDelta::between(Some(&before), Some(&after)),
                    ScheduleDelta::EntitySwap { reassignments, .. }
                        if reassignments == vec![NodeUnitRef::new(relay.clone(), unit)]
                ));
                let mut observed = before.clone();
                observed.schedule.partition_topology = arbitrary.partition_topology();
                let observes =
                    observed.schedule.partition_topology != before.schedule.partition_topology;
                let committed =
                    OwnershipFingerprints::of(&before).assured("the schedule fingerprints");
                let moved =
                    OwnershipFingerprints::of(&after).assured("the moved schedule fingerprints");
                let observed = OwnershipFingerprints::of(&observed)
                    .assured("the observed schedule fingerprints");
                for (key, assignment) in &before.placement.of(&relay).units {
                    let member = NodeUnitRef::new(relay.clone(), *key);
                    assert_eq!(revision.ownership_base(&member), committed.base(&member));
                    assert_eq!(
                        revision.forced_recovery_base(&member),
                        committed.forced_recovery_base(&member)
                    );
                    assert_eq!(
                        revision.ownership_target(&member),
                        committed.target(&member)
                    );
                    assert_eq!(committed.base(&member) != observed.base(&member), observes);
                    assert_eq!(
                        committed.forced_recovery_base(&member),
                        observed.forced_recovery_base(&member)
                    );
                    assert_eq!(committed.target(&member), observed.target(&member));
                    if *key == unit {
                        assert_ne!(committed.base(&member), moved.base(&member));
                        assert_ne!(
                            committed.forced_recovery_base(&member),
                            moved.forced_recovery_base(&member)
                        );
                        assert_ne!(committed.target(&member), moved.target(&member));
                    } else {
                        assert_eq!(after.placement.of(&relay).units[key], *assignment);
                        assert_eq!(committed.base(&member), moved.base(&member));
                        assert_eq!(
                            committed.forced_recovery_base(&member),
                            moved.forced_recovery_base(&member)
                        );
                        assert_eq!(committed.target(&member), moved.target(&member));
                    }
                }
            });
    }

    #[test]
    fn forced_recovery_base_isolates_unrelated_graph_changes_and_fences_unit_changes() {
        let owner = named::<ClusterNodeName>("node-3");
        let replica = named::<ClusterNodeName>("node-1");
        let relay = relay();
        let unrelated = NodeRef::new(ModelKind::Relay, named::<ModelName>("unrelated"));
        let unit = NodeUnitRef::new(relay.clone(), Unit::SINGLE);

        let mut base = schedule(nonzero!(4usize));
        place_relay(&mut base, &owner);
        base.placement
            .unit_mut(&unit)
            .assured("the relay has one unit")
            .assigned_nodes = vec![owner.clone(), replica.clone()];
        let unrelated_node = NodeSchedule::new(
            Model::Relay(CreateRelay {
                labels: Default::default(),
                memory_request: None,
                name: named("unrelated"),
                schema: named("event"),
                buffer: nonzero!(4usize),
                parametrization: RelayParametrization::unparametrized(),
                materialized_state: None,
            }),
            SchemaFingerprint::from_digest([7; 32]),
        )
        .with_resolved_parametrization(Some(ResolvedParametrization::unparametrized()))
        .placed_on(Some(replica.clone()), vec![replica.clone()]);
        base.placement
            .place(unrelated.clone(), unrelated_node.placement);
        base.schedule
            .nodes
            .insert(unrelated.clone(), unrelated_node.node);

        let base_fingerprints =
            OwnershipFingerprints::of(&base).assured("the base schedule fingerprints");
        let base_revision = ExecutionRevision::from_scheduled(&base)
            .assured("the base schedule builds an execution revision");
        assert_eq!(
            base_revision.forced_recovery_base(&unit),
            base_fingerprints.forced_recovery_base(&unit)
        );

        // Altering an unrelated node changes whole-domain ownership_base but leaves
        // forced_recovery_base for the unchanged unit identical.
        let mut unrelated_changed = base.clone();
        let Model::Relay(unrelated_cfg) = unrelated_changed
            .schedule
            .nodes
            .get_mut(&unrelated)
            .assured("unrelated relay exists")
            .config
            .as_mut()
        else {
            unreachable!("unrelated is a relay");
        };
        unrelated_cfg.buffer = nonzero!(16usize);
        let unrelated_fp = OwnershipFingerprints::of(&unrelated_changed)
            .assured("the updated schedule fingerprints");
        let unrelated_rev = ExecutionRevision::from_scheduled(&unrelated_changed)
            .assured("the updated schedule builds an execution revision");
        assert_ne!(
            base_fingerprints.base(&unit),
            unrelated_fp.base(&unit),
            "planned-handoff whole-domain base still detects unrelated changes"
        );
        assert_eq!(
            base_fingerprints.forced_recovery_base(&unit),
            unrelated_fp.forced_recovery_base(&unit)
        );
        assert_eq!(
            base_revision.forced_recovery_base(&unit),
            unrelated_rev.forced_recovery_base(&unit)
        );

        // Changing an unrelated parametrizer's partition epoch leaves forced_recovery_base intact.
        let mut unrelated_epoch = base.clone();
        unrelated_epoch.schedule.partition_epochs.insert(
            named("other_param"),
            nervix_models::ParametrizerPartitionEpoch {
                number: nervix_models::PartitionEpochNumber::new(nonzero!(2u64)),
                partitions: nervix_models::ResolvedParametrizerPartitions::Direct(nonzero!(2u16)),
                transition: None,
            },
        );
        assert_eq!(
            base_fingerprints.forced_recovery_base(&unit),
            OwnershipFingerprints::of(&unrelated_epoch)
                .assured("the schedule fingerprints")
                .forced_recovery_base(&unit)
        );

        // Changing the unit's own definition invalidates forced_recovery_base.
        let mut own_def_changed = base.clone();
        let Model::Relay(own_cfg) = own_def_changed
            .schedule
            .nodes
            .get_mut(&relay)
            .assured("relay exists")
            .config
            .as_mut()
        else {
            unreachable!("relay is a relay");
        };
        own_cfg.buffer = nonzero!(32usize);
        assert_ne!(
            base_fingerprints.forced_recovery_base(&unit),
            OwnershipFingerprints::of(&own_def_changed)
                .assured("the schedule fingerprints")
                .forced_recovery_base(&unit)
        );

        // Changing the unit's replica set invalidates forced_recovery_base.
        let mut replica_changed = base.clone();
        replica_changed
            .placement
            .unit_mut(&unit)
            .assured("the relay has one unit")
            .assigned_nodes
            .push(named("node-2"));
        assert_ne!(
            base_fingerprints.forced_recovery_base(&unit),
            OwnershipFingerprints::of(&replica_changed)
                .assured("the schedule fingerprints")
                .forced_recovery_base(&unit)
        );

        // A round-trip move back to the same owner records a new OwnershipTransition and
        // invalidates forced_recovery_base even when primary_node and assigned_nodes match.
        let mut history_changed = base.clone();
        history_changed
            .placement
            .unit_mut(&unit)
            .assured("the relay has one unit")
            .ownership_transition = Some(OwnershipTransition {
            id: "returned-to-owner".to_owned(),
            source: named("node-2"),
            destination: owner.clone(),
            state_recovery: OwnershipStateRecoveryOutcome::Complete,
            resets: Vec::new(),
        });
        assert_eq!(
            base_fingerprints.target(&unit),
            OwnershipFingerprints::of(&history_changed)
                .assured("the schedule fingerprints")
                .target(&unit)
        );
        assert_ne!(
            base_fingerprints.forced_recovery_base(&unit),
            OwnershipFingerprints::of(&history_changed)
                .assured("the schedule fingerprints")
                .forced_recovery_base(&unit)
        );
    }

    #[test]
    fn cluster_revision_classifies_changes_from_its_applied_predecessor() {
        let before = schedule(nonzero!(2usize));
        let after = schedule(nonzero!(4usize));
        let previous = ClusterSchedule::from_iter([before]);
        let desired = ClusterSchedule::from_iter([after]);
        let mut installed = InstalledSchedule::default();
        let first = plan_without_endpoints(&installed, &previous);
        installed.record_attempt(&first, &previous, &every_revision_of(&first));
        let plan = plan_without_endpoints(&installed, &desired);
        let change = change_of(&plan, "testing");
        assert_eq!(
            change.predecessor_digest,
            Some(change_of(&first, "testing").revision.source_digest)
        );
        assert_ne!(
            change.predecessor_digest,
            Some(change.revision.source_digest)
        );
        assert!(matches!(&change.delta,
            ExecutionDelta::Dynamic(updates)
                if matches!(updates.as_slice(), [DynamicExecutionUpdate::RelayCapacity { relay, capacity }]
                    if relay == &named("events") && *capacity == nonzero!(4usize))));
        installed.record_attempt(&plan, &desired, &every_revision_of(&plan));
        let same = plan_without_endpoints(&installed, &desired);
        assert!(matches!(
            change_of(&same, "testing").delta,
            ExecutionDelta::Unchanged
        ));
    }

    /// Every domain a committed revision plans names that revision, a domain the revision leaves as
    /// it is included, and that name is no part of what identifies the domain's execution.
    #[test]
    fn a_planned_domain_names_its_committed_revision_and_keeps_its_identity() {
        let schedule = ClusterSchedule::from_iter([schedule(nonzero!(2usize))]);
        let mut installed = InstalledSchedule::default();
        let first = plan_of_revision(&installed, &schedule, Some(7));
        let built = change_of(&first, "testing");
        assert_eq!(built.revision.runtime_revision, Some(7));
        installed.record_attempt(&first, &schedule, &every_revision_of(&first));

        let later = plan_of_revision(&installed, &schedule, Some(8));
        let unchanged = change_of(&later, "testing");
        assert!(matches!(unchanged.delta, ExecutionDelta::Unchanged));
        assert_eq!(unchanged.revision.runtime_revision, Some(8));
        assert_eq!(
            unchanged.revision.source_digest,
            built.revision.source_digest
        );
        assert_eq!(
            unchanged.predecessor_digest,
            Some(built.revision.source_digest)
        );
    }

    /// The source digest of every domain execution of `plan`, as the runtime reports them once it
    /// applied the whole plan.
    fn every_revision_of(plan: &PlannedClusterRevision) -> BTreeMap<DomainName, [u8; 32]> {
        let mut installed = BTreeMap::new();
        for (domain, change) in &plan.domains {
            installed.insert(domain.clone(), change.revision.source_digest);
        }
        installed
    }

    /// The changes of `desired` on a node that serves no endpoint, so no hostname passes between
    /// domains.
    fn plan_without_endpoints(
        installed: &InstalledSchedule,
        desired: &ClusterSchedule,
    ) -> PlannedClusterRevision {
        plan_of_revision(installed, desired, None)
    }

    /// As [`plan_without_endpoints`], with `desired` as committed runtime revision
    /// `runtime_revision` carries it when one does.
    fn plan_of_revision(
        installed: &InstalledSchedule,
        desired: &ClusterSchedule,
        runtime_revision: Option<u64>,
    ) -> PlannedClusterRevision {
        installed
            .plan(
                &named::<ClusterNodeName>("node-1"),
                CommittedRevision {
                    runtime_revision,
                    schedule: desired,
                    domains: &BTreeMap::new(),
                },
                &ServedHostnames::default(),
            )
            .assured("every schedule of these tests has complete plans")
    }

    fn change_of<'plan>(
        plan: &'plan PlannedClusterRevision,
        domain: &str,
    ) -> &'plan PlannedDomainChange {
        plan.domains
            .get(&named::<DomainName>(domain))
            .assured("the fixture plans every domain it names")
    }

    /// An application that fails part way leaves the domains it already reached at its revision,
    /// so their next change is planned from that revision, while a domain the failure kept at its
    /// predecessor is planned from the predecessor.
    #[test]
    fn a_failed_attempt_records_each_domain_at_the_revision_its_execution_runs() {
        let mut installed = InstalledSchedule::default();
        let first = ClusterSchedule::from_iter([
            domain_schedule("moving", nonzero!(2usize)),
            domain_schedule("moving_late", nonzero!(2usize)),
        ]);
        let first_plan = plan_without_endpoints(&installed, &first);
        assert!(
            first_plan
                .domains
                .values()
                .all(|change| change.predecessor_digest.is_none()),
            "a node that runs nothing plans every domain from nothing"
        );
        installed.record_attempt(&first_plan, &first, &every_revision_of(&first_plan));

        let second = ClusterSchedule::from_iter([
            domain_schedule("moving", nonzero!(4usize)),
            domain_schedule("moving_late", nonzero!(4usize)),
        ]);
        let second_plan = plan_without_endpoints(&installed, &second);
        // The attempt applied the first domain and failed on the second, which kept running its
        // predecessor.
        let partly = BTreeMap::from([
            (
                named::<DomainName>("moving"),
                change_of(&second_plan, "moving").revision.source_digest,
            ),
            (
                named::<DomainName>("moving_late"),
                change_of(&first_plan, "moving_late").revision.source_digest,
            ),
        ]);
        let attempt = installed.record_attempt(&second_plan, &second, &partly);
        assert_eq!(
            attempt,
            InstalledAttempt {
                advanced: vec![named("moving")],
                unplanned: Vec::new(),
            }
        );

        let third = ClusterSchedule::from_iter([
            domain_schedule("moving", nonzero!(8usize)),
            domain_schedule("moving_late", nonzero!(4usize)),
        ]);
        let third_plan = plan_without_endpoints(&installed, &third);
        let moving = change_of(&third_plan, "moving");
        assert_eq!(
            moving.predecessor_digest,
            Some(change_of(&second_plan, "moving").revision.source_digest),
            "the moving domain's change is planned from the revision the failed attempt installed"
        );
        assert!(
            matches!(&moving.delta,
                ExecutionDelta::Dynamic(updates)
                    if matches!(updates.as_slice(), [DynamicExecutionUpdate::RelayCapacity { relay, capacity }]
                        if relay == &named("events") && *capacity == nonzero!(8usize))),
            "the moving domain takes only the change from the revision it runs"
        );
        let late = change_of(&third_plan, "moving_late");
        assert_eq!(
            late.predecessor_digest,
            Some(change_of(&first_plan, "moving_late").revision.source_digest),
            "the domain the failure kept is planned from the revision it still runs"
        );
        assert!(
            matches!(&late.delta,
                ExecutionDelta::Dynamic(updates)
                    if matches!(updates.as_slice(), [DynamicExecutionUpdate::RelayCapacity { capacity, .. }]
                        if *capacity == nonzero!(4usize))),
            "the domain the failure kept takes the change it has not applied yet"
        );

        // A retry of the same revision changes nothing in the domain that already runs it.
        let retry = plan_without_endpoints(&installed, &second);
        assert!(matches!(
            change_of(&retry, "moving").delta,
            ExecutionDelta::Unchanged
        ));
    }

    /// A domain without an execution, or whose execution runs a revision schedule application did
    /// not install, has no recorded predecessor, while a domain the desired schedule dropped keeps
    /// its schedule while its execution still runs.
    #[test]
    fn a_domain_records_only_a_schedule_its_execution_runs() {
        let mut installed = InstalledSchedule::default();
        let first = ClusterSchedule::from_iter([
            domain_schedule("dropped", nonzero!(2usize)),
            domain_schedule("replaced", nonzero!(2usize)),
            domain_schedule("absent", nonzero!(2usize)),
        ]);
        let first_plan = plan_without_endpoints(&installed, &first);
        installed.record_attempt(&first_plan, &first, &every_revision_of(&first_plan));

        let second = ClusterSchedule::from_iter([
            domain_schedule("replaced", nonzero!(4usize)),
            domain_schedule("absent", nonzero!(4usize)),
        ]);
        let second_plan = plan_without_endpoints(&installed, &second);
        let foreign_digest = [9; 32];
        let after = BTreeMap::from([
            (
                named::<DomainName>("dropped"),
                change_of(&first_plan, "dropped").revision.source_digest,
            ),
            (named::<DomainName>("replaced"), foreign_digest),
        ]);
        let attempt = installed.record_attempt(&second_plan, &second, &after);
        assert_eq!(
            attempt,
            InstalledAttempt {
                advanced: Vec::new(),
                unplanned: vec![named("replaced")],
            }
        );

        let next = plan_without_endpoints(&installed, &first);
        assert_eq!(
            change_of(&next, "dropped").predecessor_digest,
            Some(change_of(&first_plan, "dropped").revision.source_digest),
            "a dropped domain whose execution still runs keeps its schedule"
        );
        assert_eq!(
            change_of(&next, "replaced").predecessor_digest,
            None,
            "an execution schedule application did not install has no recorded predecessor"
        );
        assert_eq!(
            change_of(&next, "absent").predecessor_digest,
            None,
            "a domain without an execution has no recorded predecessor"
        );
    }

    #[test]
    fn relay_reassignment_is_a_typed_entity_swap() {
        let mut before = schedule(nonzero!(2usize));
        place_relay(&mut before, &named::<ClusterNodeName>("node-1"));
        let mut after = before.clone();
        place_relay(&mut after, &named::<ClusterNodeName>("node-2"));

        assert!(
            matches!(ExecutionDelta::between(Some(&before), Some(&after)),
            ExecutionDelta::EntitySwap(change) if change.reassignments == vec![NodeUnitRef::new(relay(), Unit::SINGLE)])
        );
    }

    #[rstest::rstest]
    #[case(None, false)]
    #[case(Some(OwnershipStateRecoveryOutcome::Complete), false)]
    #[case(Some(OwnershipStateRecoveryOutcome::Unverified), true)]
    #[case(Some(OwnershipStateRecoveryOutcome::Reset), true)]
    fn reassignment_plans_routing_retirement_for_forced_recovery(
        #[case] recovery: Option<OwnershipStateRecoveryOutcome>,
        #[case] forced: bool,
    ) {
        let mut before = schedule(nonzero!(2usize));
        let source = named::<ClusterNodeName>("node-1");
        let destination = named::<ClusterNodeName>("node-2");
        place_relay(&mut before, &source);
        let mut after = before.clone();
        place_relay(&mut after, &destination);
        if let Some(state_recovery) = recovery {
            relay_placement(&mut after)
                .single_unit_mut()
                .ownership_transition = Some(OwnershipTransition {
                id: "forced-routing-test".into(),
                source,
                destination,
                state_recovery,
                resets: Vec::new(),
            });
        }
        let ExecutionDelta::EntitySwap(change) =
            ExecutionDelta::between(Some(&before), Some(&after))
        else {
            panic!("a reassignment is a typed entity swap");
        };
        let expected: Vec<nervix_models::RelayName> = if forced {
            vec![named("events")]
        } else {
            Vec::new()
        };
        assert_eq!(change.forced_recovery_relays, expected);
        assert_eq!(
            change.reassignments,
            vec![NodeUnitRef::new(relay(), Unit::SINGLE)]
        );
        assert!(matches!(
            ExecutionDelta::between(Some(&after), Some(&after)),
            ExecutionDelta::Unchanged
        ));
    }

    #[test]
    fn a_missing_schema_fails_before_runtime_installation() {
        let complete = schedule(nonzero!(2usize));
        let relay = complete
            .node(&relay())
            .assured("the fixture schedules its relay")
            .cloned();
        let incomplete = ScheduledDomain::new(complete.schedule.domain, vec![relay], Vec::new());
        let error = ExecutionRevision::from_scheduled(&incomplete)
            .err()
            .assured("an incomplete domain cannot become an execution revision");
        assert!(matches!(
            error.current_context(),
            ExecutionRevisionError::Activation { .. }
        ));
    }

    #[test]
    fn replica_assignment_change_uses_ordinary_quiescence() {
        let mut before = schedule(nonzero!(2usize));
        let owner = named::<ClusterNodeName>("node-1");
        place_relay(&mut before, &owner);
        relay_placement(&mut before)
            .single_unit_mut()
            .ownership_transition = Some(OwnershipTransition {
            id: "retained-routing-transition".into(),
            source: named("node-3"),
            destination: owner,
            state_recovery: OwnershipStateRecoveryOutcome::Unverified,
            resets: Vec::new(),
        });
        let mut after = before.clone();
        relay_placement(&mut after)
            .single_unit_mut()
            .assigned_nodes
            .push(named("node-2"));
        let ExecutionDelta::EntitySwap(change) =
            ExecutionDelta::between(Some(&before), Some(&after))
        else {
            panic!("a replica assignment change has a typed swap plan");
        };
        assert_eq!(
            change.forced_recovery_relays,
            Vec::<nervix_models::RelayName>::new()
        );
        assert_eq!(
            change.reassignments,
            vec![NodeUnitRef::new(relay(), Unit::SINGLE)]
        );
    }

    /// A graph node keeps a state its kind keeps only under some configuration exactly when its
    /// statement writes that configuration, and every other state its kind declares always.
    #[test]
    fn a_graph_node_keeps_each_state_its_statement_declares() {
        use OwnershipStateComponent as State;
        let processor = [State::BranchAggregated, State::BranchLifecycle];
        let cases: [(&str, Vec<State>); 15] = [
            ("CREATE RELAY plain SCHEMA event UNPARAMETRIZED", Vec::new()),
            (
                "CREATE RELAY kept SCHEMA event PARAMETRIZED BY by_tenant WITH MATERIALIZED STATE \
                 LAST BY TIMESTAMP",
                vec![State::MaterializedRelay],
            ),
            (
                "CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m MAX BRANCHES 1024 EVICT \
                 LRU",
                vec![State::BranchLifecycle],
            ),
            (
                "CREATE KAFKA TOPIC INGESTOR by_domain FROM broker TOPIC 'events' OFFSET BY \
                 DOMAIN MODE NO ACK ON QUIESCE SUSPEND DECODE USING event_codec TO events INHERIT \
                 ALL UNPARAMETRIZED FLUSH IMMEDIATE",
                vec![
                    State::BranchAggregated,
                    State::BranchLifecycle,
                    State::KafkaOffsets,
                ],
            ),
            (
                "CREATE KAFKA TOPIC INGESTOR by_group FROM broker TOPIC 'events' OFFSET BY \
                 CONSUMER GROUP 'group' START AT EARLIEST MODE ACK SEQUENTIAL ACK TIMEOUT 30s \
                 RETRY POLICY BACKOFF 200ms MAX 5s ON QUIESCE SUSPEND DECODE USING event_codec TO \
                 events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE",
                processor.to_vec(),
            ),
            (
                "CREATE KAFKA TOPIC INGESTOR limited FROM broker TOPIC 'events' OFFSET BY \
                 CONSUMER GROUP 'group' START AT EARLIEST MODE ACK SEQUENTIAL ACK TIMEOUT 30s \
                 RETRY POLICY BACKOFF 200ms MAX 5s RATE LIMIT 1KiB OF payload.bytes PER 1s BURST \
                 16 SKIP ON QUIESCE SUSPEND DECODE USING event_codec TO events INHERIT ALL \
                 UNPARAMETRIZED FLUSH IMMEDIATE",
                vec![
                    State::BranchAggregated,
                    State::BranchLifecycle,
                    State::RateLimitAllowances,
                ],
            ),
            (
                "CREATE JUNCTION route FROM events PARAMETRIZED BY by_tenant TO routed INHERIT \
                 ALL FLUSH IMMEDIATE",
                processor.to_vec(),
            ),
            (
                "CREATE DEDUPLICATOR waiting FROM events DEDUPLICATE ON SCHEMA event_key INHERIT \
                 value MAX TIME 10m PARAMETRIZED BY by_tenant USING MATERIALIZED STATE kept \
                 REQUIRED WAIT TO out INHERIT ALL FLUSH IMMEDIATE",
                vec![
                    State::BranchAggregated,
                    State::BranchLifecycle,
                    State::Deduplicator,
                    State::RequiredWaitMessages,
                ],
            ),
            (
                "CREATE REORDERER defaulted FROM events BY SCHEMA event_key INHERIT value MAX \
                 TIME 10m PARAMETRIZED BY by_tenant USING MATERIALIZED STATE kept DEFAULT { \
                 tenant = \"unknown\" } TO out INHERIT ALL FLUSH IMMEDIATE",
                vec![
                    State::BranchAggregated,
                    State::BranchLifecycle,
                    State::ReordererRows,
                ],
            ),
            (
                "CREATE CORRELATOR pairs LEFT FROM events RIGHT FROM answers CORRELATE BY SCHEMA \
                 event_key LEFT INHERIT value RIGHT INHERIT value MATCH EARLIEST MAX TIME 10m ON \
                 CORRELATION TIMEOUT DROP, DROP PARAMETRIZED BY by_tenant TO out SET tenant = \
                 left.tenant FLUSH IMMEDIATE",
                vec![
                    State::BranchAggregated,
                    State::BranchLifecycle,
                    State::CorrelatorRecords,
                ],
            ),
            (
                "CREATE INFERENCER stateless FROM features USING RESOURCE inference VERSION 1 \
                 FILE 'models/running_sum.onnx' WORKING MEMORY RELEASED INPUTS { 'features' DENSE \
                 TENSOR<F32>[2] = input.vector } OUTPUT SCHEMA { 'score' DENSE TENSOR<F32>[1] } \
                 PARAMETRIZED BY by_tenant TO scored SET tenant = branch.tenant, score = score \
                 FLUSH IMMEDIATE",
                processor.to_vec(),
            ),
            (
                "CREATE INFERENCER running FROM features USING RESOURCE inference VERSION 1 FILE \
                 'models/running_sum.onnx' WORKING MEMORY RELEASED INPUTS { 'features' DENSE \
                 TENSOR<F32>[2] = input.vector, 'state_in' DENSE TENSOR<F32>[2] = state.total } \
                 STATE SCHEMA running_state INITIALIZE { total = ZEROS } SAVE { total = \
                 'state_out' DENSE TENSOR<F32>[2] } OUTPUT SCHEMA { 'score' DENSE TENSOR<F32>[1] \
                 } PARAMETRIZED BY by_tenant TO scored SET tenant = branch.tenant, score = score \
                 FLUSH IMMEDIATE",
                vec![
                    State::BranchAggregated,
                    State::BranchLifecycle,
                    State::Inferencer,
                ],
            ),
            (
                "CREATE KAFKA TOPIC EMITTER published FROM events TO broker TOPIC 'out' MODE NO \
                 ACK RETRY POLICY BACKOFF 250ms MAX 30s ENCODE USING event_codec INHERIT ALL \
                 FLUSH EACH 100ms MAX BATCH SIZE 1MiB",
                vec![State::BranchAggregated, State::EmitterUncommittedRecords],
            ),
            (
                "CREATE ICEBERG TABLE EMITTER staged FROM events TO storage TABLE 'Orders' \
                 NAMESPACE 'analytics' LOCATION 's3://warehouse/orders' CATALOG catalog COMMIT \
                 EACH 1m MAX SIZE 64MiB MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s VALUES { 'seq' \
                 = input.seq } FLUSH IMMEDIATE",
                vec![
                    State::BranchAggregated,
                    State::EmitterUncommittedRecords,
                    State::IcebergStagedRows,
                ],
            ),
            (
                "CREATE ICEBERG TABLE EMITTER waiting FROM events USING MATERIALIZED STATE kept \
                 REQUIRED WAIT TO storage TABLE 'Orders' NAMESPACE 'analytics' LOCATION \
                 's3://warehouse/orders' CATALOG catalog COMMIT EACH 1m MAX SIZE 64MiB MODE ACK \
                 RETRY POLICY BACKOFF 100ms MAX 1s VALUES { 'seq' = input.seq } FLUSH IMMEDIATE",
                vec![
                    State::BranchAggregated,
                    State::RequiredWaitMessages,
                    State::EmitterUncommittedRecords,
                    State::IcebergStagedRows,
                ],
            ),
        ];
        for (source, expected) in cases {
            let nervix_models::Statement::Create(statement) =
                nervix_plexus::statement::parse_statement(source)
                    .assured("the fixture writes complete current statements")
            else {
                panic!("the fixture only creates graph Models: {source}");
            };
            let model: Model = (*statement.body)
                .try_map_resource_versions(|_, _| -> Result<u64, std::convert::Infallible> {
                    Ok(1)
                })
                .assured("pinning every resource at one version cannot fail");
            let scheduled = NodeSchedule::new(model, SchemaFingerprint::from_digest([1; 32]));
            assert_eq!(
                scheduled.node.ownership_state_components(),
                expected,
                "{source}"
            );
        }
    }
}
