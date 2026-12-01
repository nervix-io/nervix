//! Bounded generators of what a change of a domain read and what it writes.
//!
//! Layer: test harness.
//! - **Owns.** Generated planning inputs as one state captured them, what a change read of them and
//!   the change itself.
//! - **Depends on.** The consensus record generators and the vocabulary generators.
//! - **Must not know.** Storage, Raft scheduling or transport.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::collections::BTreeMap;

use nervix_arbitrary::Arbitrary;
use nervix_models::{
    ClusterNodeName, DomainName, DomainState, ModelName, NodeRef, NodeUnitRef, RecordGeneration,
    ResourceId, ResourceName,
};

use super::{
    CapturedGenerations, DomainChange, DomainPlanningInputs, DomainReads, NodeReading, RunReading,
};
use crate::{
    DomainResourcePlanningInputs,
    storage::generators::{optional, schedule_topology_inputs},
};

/// Up to three resources `domain` declares and completed versions of its resources.
fn resource_inputs(
    arbitrary: &mut Arbitrary<'_>,
    domain: &DomainName,
) -> DomainResourcePlanningInputs {
    let catalog = arbitrary.records(|arbitrary| {
        (
            arbitrary.rule_name::<ResourceName>(),
            arbitrary.entity_labels(),
        )
    });
    let completed_versions = arbitrary.records(|arbitrary| {
        let identifier = arbitrary.rule_name();
        let version = arbitrary.entropy().any_u64();
        ResourceId::new(domain.clone(), identifier, version)
    });
    DomainResourcePlanningInputs {
        catalog: catalog.into_iter().collect(),
        completed_versions: completed_versions.into_iter().collect(),
    }
}

/// The generation of a record that every step of one transaction can still write again.
fn early_generation(arbitrary: &mut Arbitrary<'_>) -> RecordGeneration {
    let mut generation = RecordGeneration::after(None);
    for _ in 0..arbitrary.entropy().count(3) {
        generation = generation.next();
    }
    generation
}

/// The inputs a plan for `domain` captured beside the domain's `state`: up to three resources the
/// domain declares and completed versions of its resources, its Models with the placement of their
/// units or none, the generation of each of those records, and the cluster's membership.
pub(crate) fn planning_inputs_with(
    arbitrary: &mut Arbitrary<'_>,
    domain: DomainName,
    state: Option<DomainState>,
) -> DomainPlanningInputs {
    let resources = resource_inputs(arbitrary, &domain);
    let scheduled = optional(arbitrary, |arbitrary| {
        Box::new(arbitrary.scheduled_domain_of(domain.clone()))
    });
    let mut generations = CapturedGenerations::default();
    if let Some(scheduled) = &scheduled {
        generations.models = Some(early_generation(arbitrary));
        for (unit, _) in scheduled.placement.units() {
            generations.units.insert(unit, early_generation(arbitrary));
        }
    }
    let topology = schedule_topology_inputs(arbitrary);
    DomainPlanningInputs {
        parameters: Some(arbitrary.cluster_parameter_record()),
        domain,
        state: state.map(Box::new),
        resources,
        scheduled,
        generations,
        topology,
    }
}

fn node_reading(arbitrary: &mut Arbitrary<'_>) -> NodeReading {
    NodeReading {
        member: arbitrary.entropy().flag(),
        voter: arbitrary.entropy().flag(),
        cordoned: arbitrary.entropy().flag(),
        lost: arbitrary.entropy().flag(),
        record: optional(arbitrary, |arbitrary| {
            Box::new(arbitrary.committed_node_record())
        }),
    }
}

fn run_reading(arbitrary: &mut Arbitrary<'_>) -> RunReading {
    RunReading {
        member: arbitrary.entropy().flag(),
        lost: arbitrary.entropy().flag(),
        run: optional(arbitrary, Arbitrary::incarnation),
    }
}

/// What a change of `domain` read: the domain's state, its Models, up to three of its units, of the
/// cluster's nodes and of their runs, its resources and the cluster parameters, each read or not.
pub(crate) fn domain_reads(arbitrary: &mut Arbitrary<'_>, domain: DomainName) -> DomainReads {
    let state = optional(arbitrary, |arbitrary| {
        Box::new(arbitrary.domain_state_of(domain.clone()))
    });
    let models = optional(arbitrary, Arbitrary::record_generation);
    let units = arbitrary.records(|arbitrary| {
        let kind = arbitrary.model_kind();
        let node = NodeRef::new(kind, arbitrary.rule_name::<ModelName>());
        let unit = NodeUnitRef::new(node, arbitrary.unit());
        (unit, arbitrary.record_generation())
    });
    let mut nodes = BTreeMap::new();
    for node in arbitrary.records(Arbitrary::rule_name::<ClusterNodeName>) {
        nodes.insert(node, node_reading(arbitrary));
    }
    let mut runs = BTreeMap::new();
    for node in arbitrary.records(Arbitrary::rule_name::<ClusterNodeName>) {
        runs.insert(node, run_reading(arbitrary));
    }
    let resources = optional(arbitrary, |arbitrary| resource_inputs(arbitrary, &domain));
    let parameters = optional(arbitrary, Arbitrary::cluster_parameter_record);
    DomainReads {
        domain,
        state,
        models,
        units: units.into_iter().collect(),
        nodes,
        runs,
        resources,
        parameters,
    }
}

/// A change of `domain`: anything it read, with writes of its Models or none and of up to three of
/// its units.
pub(crate) fn domain_change(arbitrary: &mut Arbitrary<'_>, domain: DomainName) -> DomainChange {
    let writes = arbitrary.domain_writes(&domain);
    DomainChange {
        reads: domain_reads(arbitrary, domain),
        writes,
    }
}
