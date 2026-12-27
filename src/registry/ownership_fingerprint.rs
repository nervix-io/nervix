//! What a planned handoff or a forced recovery of one unit was prepared against.
//!
//! Layer: decisions.
//! - **Owns.** The fingerprint of what one graph node is declared as, and the fingerprints of one
//!   unit's placement, move history and guest-state lifetime beside the Models they are owned
//!   under: beside all of them for the base a planned move is planned against, beside the unit's
//!   own definition, parametrization and partition transition for the base a forced recovery
//!   prepares against, and beside the definition of the unit's own node for the target a move
//!   leaves committed.
//! - **Depends on.** The domain schedule and placement vocabulary.
//! - **Must not know.** How a handoff is prepared, committed or activated.
//!
//! A preparation is fenced by the fingerprints of the one unit it prepares, so a change of another
//! unit never makes it stale. A planned move commits only against the Models it was planned from,
//! which its base covers whole. A forced recovery prepares only the unit whose owner was lost, so
//! its base covers that unit's own definition, parametrization, partition transition, placement,
//! move history and guest-state lifetime without covering unrelated graph nodes; a destination or
//! replica lagging behind an unrelated graph change can still prepare the failover, while any
//! change to the failing-over unit itself still fails validation. A committed move stays good
//! whatever becomes of another node afterwards, so its target covers none of them. An ingestor's
//! units hand over one state, so each carries the fingerprints of all of them.
//!
//! What the leader observes of a topic, its partitions and the partition count an inherited
//! parametrizer takes from them, can commit between a move's commit and the activation of its units.
//! It changes no owner, no declaration and no state a move hands over: a unit's share of its
//! ingestor's state follows from the unit's number and the number of units. The base covers it, so
//! no move commits against a topology it was not planned from, and the target does not.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use std::{collections::BTreeMap, num::NonZeroU16};

use error_stack::Report;
use meticulous::ResultExt as _;
use nervix_models::{
    ClusterNodeName, DomainName, DomainSchedule, Model, ModelKind, NodeDefinitionFingerprint,
    NodeRef, NodeUnitRef, OwnershipTransition, ParametrizerName, ParametrizerPartitionEpoch,
    PartitionTopology, PlacedNode, PlacementGroup, ResolvedParametrization,
    ResolvedParametrizerPartitions, ScheduledDomain, ScheduledNode, ScheduledUnit,
    SchemaDefinition, SchemaFingerprint, Unit, WasmStateGenerations, WasmStateReset,
};

use super::execution_revision::{ExecutionRevisionError, ExecutionUnit, NodePartitionTransition};

/// The committed placement and guest-state lifetime of one unit.
#[derive(serde::Serialize)]
pub(in crate::registry) struct UnitOwnership<'a> {
    unit: Unit,
    primary_node: &'a Option<ClusterNodeName>,
    assigned_nodes: &'a [ClusterNodeName],
    wasm_state_generations: Option<&'a WasmStateGenerations>,
    wasm_state_reset: Option<&'a WasmStateReset>,
}

impl<'a> UnitOwnership<'a> {
    fn scheduled((unit, scheduled): (&Unit, &'a ScheduledUnit)) -> Self {
        Self {
            unit: *unit,
            primary_node: &scheduled.primary_node,
            assigned_nodes: &scheduled.assigned_nodes,
            wasm_state_generations: scheduled.wasm_state_generations.as_ref(),
            wasm_state_reset: scheduled.wasm_state_reset.as_ref(),
        }
    }

    pub(in crate::registry) fn revised((unit, revised): (&Unit, &'a ExecutionUnit)) -> Self {
        Self {
            unit: *unit,
            primary_node: &revised.primary_node,
            assigned_nodes: &revised.assigned_nodes,
            wasm_state_generations: revised.wasm_state_generations.as_ref(),
            wasm_state_reset: revised.wasm_state_reset.as_ref(),
        }
    }
}

/// The committed placement, move history and guest-state lifetime of one unit as forced recovery
/// validates it before failover commits.
#[derive(serde::Serialize)]
pub(in crate::registry) struct ForcedRecoveryUnitOwnership<'a> {
    unit: Unit,
    primary_node: &'a Option<ClusterNodeName>,
    assigned_nodes: &'a [ClusterNodeName],
    wasm_state_generations: Option<&'a WasmStateGenerations>,
    wasm_state_reset: Option<&'a WasmStateReset>,
    ownership_transition: Option<&'a OwnershipTransition>,
}

impl<'a> ForcedRecoveryUnitOwnership<'a> {
    fn scheduled((unit, scheduled): (&Unit, &'a ScheduledUnit)) -> Self {
        Self {
            unit: *unit,
            primary_node: &scheduled.primary_node,
            assigned_nodes: &scheduled.assigned_nodes,
            wasm_state_generations: scheduled.wasm_state_generations.as_ref(),
            wasm_state_reset: scheduled.wasm_state_reset.as_ref(),
            ownership_transition: scheduled.ownership_transition.as_ref(),
        }
    }

    pub(in crate::registry) fn revised((unit, revised): (&Unit, &'a ExecutionUnit)) -> Self {
        Self {
            unit: *unit,
            primary_node: &revised.primary_node,
            assigned_nodes: &revised.assigned_nodes,
            wasm_state_generations: revised.wasm_state_generations.as_ref(),
            wasm_state_reset: revised.wasm_state_reset.as_ref(),
            ownership_transition: revised.ownership_transition.as_ref(),
        }
    }
}

/// The per-node parametrization and partition transition that forced recovery of a unit depends on.
#[derive(serde::Serialize)]
pub(in crate::registry) struct ForcedRecoveryScope<'a> {
    pub(in crate::registry) resolved_parametrization: Option<&'a ResolvedParametrization>,
    pub(in crate::registry) partition_epoch: Option<&'a ParametrizerPartitionEpoch>,
    pub(in crate::registry) partition_transition: Option<&'a NodePartitionTransition>,
}

/// What a node's parametrization states by declaration. The partition count an inherited
/// parametrizer resolves to is observed, so it is no part of it.
#[derive(serde::Serialize)]
struct DeclaredParametrization<'a> {
    parametrizer: Option<&'a ParametrizerName>,
    schema: Option<&'a SchemaDefinition>,
    partitions: Option<NonZeroU16>,
}

impl<'a> DeclaredParametrization<'a> {
    fn of(resolved: &'a ResolvedParametrization) -> Self {
        Self {
            parametrizer: resolved.parametrizer(),
            schema: resolved.schema(),
            partitions: match resolved.partitions() {
                Some(ResolvedParametrizerPartitions::Direct(count)) => Some(count),
                Some(ResolvedParametrizerPartitions::Inherited(_)) | None => None,
            },
        }
    }
}

/// A domain's Models as the owners of its units execute them, by fingerprint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OwnedModels {
    /// All of them together, with the topology the leader observed for them.
    whole: [u8; 32],
    /// What each node is declared as.
    nodes: BTreeMap<NodeRef, NodeDefinitionFingerprint>,
}

impl OwnedModels {
    /// Non-security BLAKE3: identifies a trusted schedule predecessor, not an ownership credential.
    pub(crate) fn of(
        schedule: &DomainSchedule,
    ) -> error_stack::Result<Self, ExecutionRevisionError> {
        #[derive(serde::Serialize)]
        struct OwnedSchedule<'a> {
            domain: &'a DomainName,
            nodes: Vec<(&'a NodeRef, &'a [u8; 32])>,
            placement_groups: &'a [PlacementGroup],
            partition_topology: &'a PartitionTopology,
        }

        let unencodable = |error| {
            Report::new(ExecutionRevisionError::Fingerprint {
                domain: schedule.domain.clone(),
            })
            .attach_printable(error)
        };
        let mut nodes = BTreeMap::new();
        for (identity, node) in &schedule.nodes {
            let definition = Self::definition(identity, node).map_err(unencodable)?;
            nodes.insert(identity.clone(), definition);
        }
        let encoded = serde_json::to_vec(&OwnedSchedule {
            domain: &schedule.domain,
            nodes: schedule
                .nodes
                .keys()
                .map(|identity| (identity, nodes[identity].as_digest()))
                .collect(),
            placement_groups: &schedule.placement_groups,
            partition_topology: &schedule.partition_topology,
        })
        .map_err(unencodable)?;
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"nervix/ownership-handoff/domain-models");
        hasher.update(&encoded);
        let whole = *hasher.finalize().as_bytes();
        Ok(Self { whole, nodes })
    }

    /// The fingerprint of what `schedule` declares `identity` as, which every node that holds the
    /// same committed declaration computes alike, or none when the schedule has no such node.
    pub(crate) fn definition_of(
        schedule: &DomainSchedule,
        identity: &NodeRef,
    ) -> error_stack::Result<Option<NodeDefinitionFingerprint>, ExecutionRevisionError> {
        let Some(node) = schedule.nodes.get(identity) else {
            return Ok(None);
        };
        match Self::definition(identity, node) {
            Ok(definition) => Ok(Some(definition)),
            Err(error) => Err(Report::new(ExecutionRevisionError::Fingerprint {
                domain: schedule.domain.clone(),
            })
            .attach_printable(error)),
        }
    }

    /// The fingerprint of all of them together, with the topology the leader observed for them.
    pub(in crate::registry) fn whole(&self) -> &[u8; 32] {
        &self.whole
    }

    /// The fingerprint of what `node` is declared as, without anything the leader observed for it.
    /// Non-security BLAKE3: identifies a trusted schedule predecessor, not an ownership credential.
    fn definition(
        identity: &NodeRef,
        node: &ScheduledNode,
    ) -> Result<NodeDefinitionFingerprint, serde_json::Error> {
        #[derive(serde::Serialize)]
        struct OwnedNode<'a> {
            identity: &'a NodeRef,
            config: std::borrow::Cow<'a, nervix_models::Model>,
            parametrization: Option<DeclaredParametrization<'a>>,
            schema_fingerprint: SchemaFingerprint,
        }

        let encoded = serde_json::to_vec(&OwnedNode {
            identity,
            config: node.config.execution_configuration(),
            parametrization: node
                .resolved_parametrization
                .as_ref()
                .map(DeclaredParametrization::of),
            schema_fingerprint: node.schema_fingerprint,
        })?;
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"nervix/ownership-handoff/node-definition");
        hasher.update(&encoded);
        Ok(NodeDefinitionFingerprint::from_digest(
            *hasher.finalize().as_bytes(),
        ))
    }

    /// What a handoff that moves `units` of `node` is planned against.
    /// Non-security BLAKE3: identifies a trusted schedule predecessor, not an ownership credential.
    pub(in crate::registry) fn base(
        &self,
        node: &NodeRef,
        units: &[UnitOwnership<'_>],
    ) -> [u8; 32] {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"nervix/ownership-handoff/base");
        hasher.update(&self.whole);
        hasher.update(&Self::encoded_units(node, units));
        *hasher.finalize().as_bytes()
    }

    /// What a forced recovery that moves `units` of `node` is prepared against.
    /// Non-security BLAKE3: identifies a trusted unit-scoped predecessor, not an ownership
    /// credential.
    pub(in crate::registry) fn forced_recovery_base(
        &self,
        node: &NodeRef,
        scope: &ForcedRecoveryScope<'_>,
        units: &[ForcedRecoveryUnitOwnership<'_>],
    ) -> [u8; 32] {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"nervix/ownership-handoff/forced-recovery-base");
        if let Some(definition) = self.nodes.get(node) {
            hasher.update(definition.as_digest());
        }
        let encoded = serde_json::to_vec(&(node, scope, units)).assured(
            "node names, parametrization, partition transitions, unit ownership and move history \
             serialize",
        );
        hasher.update(&encoded);
        *hasher.finalize().as_bytes()
    }

    /// What a handoff that places `units` of `node` leaves committed.
    /// Non-security BLAKE3: identifies a trusted schedule successor, not an ownership credential.
    pub(in crate::registry) fn target(
        &self,
        node: &NodeRef,
        units: &[UnitOwnership<'_>],
    ) -> [u8; 32] {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"nervix/ownership-handoff/target");
        if let Some(definition) = self.nodes.get(node) {
            hasher.update(definition.as_digest());
        }
        hasher.update(&Self::encoded_units(node, units));
        *hasher.finalize().as_bytes()
    }

    fn encoded_units(node: &NodeRef, units: &[UnitOwnership<'_>]) -> Vec<u8> {
        serde_json::to_vec(&(node, units))
            .assured("node names, unit numbers and guest-state lifetimes serialize")
    }
}

/// Whether the units of `node` hand over one state together.
pub(in crate::registry) fn owns_units_together(node: &NodeRef) -> bool {
    node.kind == ModelKind::Ingestor
}

/// The ownership fingerprints of one domain as one schedule holds it.
#[derive(Debug, Clone)]
pub(crate) struct OwnershipFingerprints<'a> {
    models: OwnedModels,
    scheduled: &'a ScheduledDomain,
}

impl<'a> OwnershipFingerprints<'a> {
    pub(crate) fn of(
        scheduled: &'a ScheduledDomain,
    ) -> error_stack::Result<Self, ExecutionRevisionError> {
        Ok(Self {
            models: OwnedModels::of(&scheduled.schedule)?,
            scheduled,
        })
    }

    /// What a handoff of `unit` is planned against when this schedule is committed. The unit may be
    /// one this schedule does not have yet.
    #[cfg(test)]
    pub(crate) fn base(&self, unit: &NodeUnitRef) -> [u8; 32] {
        self.models.base(&unit.node, &self.owned_units(unit))
    }

    /// What a forced recovery of `unit` is prepared against when this schedule is committed.
    /// Scoped to `unit` and its own node definition, parametrization, partition transition,
    /// placement, move history and guest-state lifetime so changes to unrelated graph nodes do not
    /// block failover onto a lagging server.
    pub(crate) fn forced_recovery_base(&self, unit: &NodeUnitRef) -> [u8; 32] {
        let scheduled_node = self.scheduled.schedule.nodes.get(&unit.node);
        let resolved_parametrization = match scheduled_node {
            Some(node) => node.resolved_parametrization.as_ref(),
            None => None,
        };
        let parametrizer = match scheduled_node {
            Some(node) => match node.config.as_ref() {
                Model::Parametrizer(parametrizer) => Some(&parametrizer.name),
                _ => match node.resolved_parametrization.as_ref() {
                    Some(parametrization) => parametrization.parametrizer(),
                    None => None,
                },
            },
            None => None,
        };
        let partition_epoch = match parametrizer {
            Some(parametrizer) => self.scheduled.schedule.partition_epochs.get(parametrizer),
            None => None,
        };
        let partition_transition = match scheduled_node {
            Some(node) => NodePartitionTransition::of(
                PlacedNode {
                    node,
                    placement: self.scheduled.placement.of(&unit.node),
                },
                self.scheduled,
            ),
            None => None,
        };
        let scope = ForcedRecoveryScope {
            resolved_parametrization,
            partition_epoch,
            partition_transition: partition_transition.as_ref(),
        };
        self.models.forced_recovery_base(
            &unit.node,
            &scope,
            &self.forced_recovery_owned_units(unit),
        )
    }

    /// What a handoff of `unit` leaves committed when it commits this schedule.
    pub(crate) fn target(&self, unit: &NodeUnitRef) -> [u8; 32] {
        self.models.target(&unit.node, &self.owned_units(unit))
    }

    fn owned_units(&self, unit: &NodeUnitRef) -> Vec<UnitOwnership<'_>> {
        let mut owned = Vec::new();
        for scheduled in &self.scheduled.placement.of(&unit.node).units {
            if owns_units_together(&unit.node) || *scheduled.0 == unit.unit {
                owned.push(UnitOwnership::scheduled(scheduled));
            }
        }
        owned
    }

    fn forced_recovery_owned_units(
        &self,
        unit: &NodeUnitRef,
    ) -> Vec<ForcedRecoveryUnitOwnership<'_>> {
        let mut owned = Vec::new();
        for scheduled in &self.scheduled.placement.of(&unit.node).units {
            if owns_units_together(&unit.node) || *scheduled.0 == unit.unit {
                owned.push(ForcedRecoveryUnitOwnership::scheduled(scheduled));
            }
        }
        owned
    }
}
