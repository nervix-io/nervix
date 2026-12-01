//! What a planned handoff or a forced recovery of one unit was prepared against.
//!
//! Layer: decisions.
//! - **Owns.** The fingerprint of a domain's Models as its units are owned under them, and of one
//!   unit's placement and guest-state lifetime beside them.
//! - **Depends on.** The domain schedule and placement vocabulary.
//! - **Must not know.** How a handoff is prepared, committed or activated.
//!
//! A preparation is fenced by the fingerprint of the one unit it prepares, so a change of another
//! unit never makes it stale. An ingestor's units hand over one state, so each carries the
//! fingerprint of all of them.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use error_stack::Report;
use meticulous::ResultExt as _;
use nervix_models::{
    ClusterNodeName, DomainName, DomainPlacement, DomainSchedule, ModelKind, ModelName, NodeRef,
    NodeUnitRef, PartitionTopology, PlacementGroup, ResolvedParametrization, ScheduledDomain,
    ScheduledUnit, SchemaFingerprint, Unit, WasmStateGenerations, WasmStateReset,
};

use super::execution_revision::{ExecutionRevisionError, ExecutionUnit};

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

/// The fingerprint of a domain's Models as the owners of its units execute them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct OwnedModelsFingerprint([u8; 32]);

impl OwnedModelsFingerprint {
    /// Non-security BLAKE3: identifies a trusted schedule predecessor, not an ownership credential.
    pub(crate) fn of(
        schedule: &DomainSchedule,
    ) -> error_stack::Result<Self, ExecutionRevisionError> {
        #[derive(serde::Serialize)]
        struct OwnedNode<'a> {
            identifier: &'a ModelName,
            config: std::borrow::Cow<'a, nervix_models::Model>,
            resolved_parametrization: &'a Option<ResolvedParametrization>,
            schema_fingerprint: SchemaFingerprint,
        }

        #[derive(serde::Serialize)]
        struct OwnedModels<'a> {
            domain: &'a DomainName,
            nodes: Vec<OwnedNode<'a>>,
            placement_groups: &'a [PlacementGroup],
            partition_topology: &'a PartitionTopology,
        }

        let nodes = schedule
            .nodes
            .values()
            .map(|node| OwnedNode {
                identifier: &node.identifier,
                config: node.config.execution_configuration(),
                resolved_parametrization: &node.resolved_parametrization,
                schema_fingerprint: node.schema_fingerprint,
            })
            .collect();
        let models = OwnedModels {
            domain: &schedule.domain,
            nodes,
            placement_groups: &schedule.placement_groups,
            partition_topology: &schedule.partition_topology,
        };
        let encoded = serde_json::to_vec(&models).map_err(|error| {
            Report::new(ExecutionRevisionError::Fingerprint {
                domain: schedule.domain.clone(),
            })
            .attach_printable(error)
        })?;
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"nervix/ownership-handoff/domain-models");
        hasher.update(&encoded);
        Ok(Self(*hasher.finalize().as_bytes()))
    }

    /// The fingerprint of the owned `units` of `node` beside these Models.
    /// Non-security BLAKE3: identifies a trusted schedule predecessor, not an ownership credential.
    pub(in crate::registry) fn of_units(
        &self,
        node: &NodeRef,
        units: &[UnitOwnership<'_>],
    ) -> [u8; 32] {
        let encoded = serde_json::to_vec(&(node, units))
            .assured("node names, unit numbers and guest-state lifetimes serialize");
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"nervix/ownership-handoff/unit");
        hasher.update(&self.0);
        hasher.update(&encoded);
        *hasher.finalize().as_bytes()
    }
}

/// Whether the units of `node` hand over one state together.
pub(in crate::registry) fn owns_units_together(node: &NodeRef) -> bool {
    node.kind == ModelKind::Ingestor
}

/// The ownership fingerprints of one domain as one schedule holds it.
#[derive(Debug, Clone)]
pub(crate) struct OwnershipFingerprints<'a> {
    models: OwnedModelsFingerprint,
    placement: &'a DomainPlacement,
}

impl<'a> OwnershipFingerprints<'a> {
    pub(crate) fn of(
        scheduled: &'a ScheduledDomain,
    ) -> error_stack::Result<Self, ExecutionRevisionError> {
        Ok(Self {
            models: OwnedModelsFingerprint::of(&scheduled.schedule)?,
            placement: &scheduled.placement,
        })
    }

    /// The fingerprint of `unit`, which names a unit this domain does not schedule too.
    pub(crate) fn unit(&self, unit: &NodeUnitRef) -> [u8; 32] {
        let placement = self.placement.of(&unit.node);
        let owned = placement
            .units
            .iter()
            .filter(|(identity, _)| owns_units_together(&unit.node) || **identity == unit.unit)
            .map(UnitOwnership::scheduled)
            .collect::<Vec<_>>();
        self.models.of_units(&unit.node, &owned)
    }
}
