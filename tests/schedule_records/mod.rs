//! The committed schedule records of the active domain, as every node applied them.
//!
//! Outside the layer order: a harness module.
//! - **Owns.** Capturing the Models and the unit records every node holds of one domain, and
//!   stating which of them a later change wrote.
//! - **Depends on.** The scenario world, each node's consensus observer and the schedule
//!   vocabulary.
//! - **Must not know.** How a change is planned, proposed, stored or applied.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "compares the schedule records every node applied across public commands"
    )
)]

use std::{collections::BTreeMap, time::Duration};

use cucumber::{then, when};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_consensus::DomainPlanningInputs;
use nervix_models::{
    DomainName, DomainSchedule, ModelKind, ModelName, NodeRef, NodeUnitRef, RecordGeneration, Unit,
    parse_duration_text,
};

use super::{
    ScenarioWorld,
    common::{cluster::node_name, phase_deadline::PhaseDeadline},
    expand_placeholders, running_leader_node,
};

/// How often a wait on a node's applied records reads them again.
const POLL_INTERVAL: Duration = Duration::from_millis(50);

/// The records one node applied of a domain's schedule.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AppliedScheduleRecords {
    models: Option<DomainSchedule>,
    units: BTreeMap<NodeUnitRef, RecordGeneration>,
}

impl From<&DomainPlanningInputs> for AppliedScheduleRecords {
    fn from(inputs: &DomainPlanningInputs) -> Self {
        let mut units = BTreeMap::new();
        if let Some(placement) = inputs.placement() {
            for (unit, _) in placement.units() {
                let generation = inputs
                    .unit_generation(&unit)
                    .assured("a capture holds the record of every unit it places");
                units.insert(unit, generation);
            }
        }
        Self {
            models: inputs.schedule().cloned(),
            units,
        }
    }
}

impl AppliedScheduleRecords {
    /// What `node` applied of `domain`.
    async fn of(world: &ScenarioWorld, node: &str, domain: &DomainName) -> Self {
        let observer = world.fault_injection.consensus_observer(&node_name(node));
        Self::from(&observer.domain_planning_inputs(domain).await)
    }

    /// What the leader applied of the active domain, once every node applied the same.
    async fn of_every_node(world: &ScenarioWorld, duration: &str) -> Self {
        let domain = DomainName::parse(&world.domain).assured("the scenario domain is valid");
        let deadline = PhaseDeadline::after(
            parse_duration_text(duration).assured("the scenario duration is valid"),
        );
        let leader = running_leader_node(world).await;
        let applied = Self::of(world, &leader, &domain).await;
        for node in world.cluster().node_ids() {
            loop {
                nervix_primitives::task::consume_budget().await;
                let follower = Self::of(world, &node, &domain).await;
                if follower == applied {
                    break;
                }
                assert!(
                    !deadline.has_passed(),
                    "'{node}' did not apply within {duration} the schedule records of '{domain}' \
                     that '{leader}' applied. expected: {applied:?}; found: {follower:?}"
                );
                deadline.pause(POLL_INTERVAL).await;
            }
        }
        applied
    }
}

impl ScenarioWorld {
    fn captured_schedule_records(&self) -> &AppliedScheduleRecords {
        self.captured_schedule_records
            .as_ref()
            .verified("an earlier step captured the active domain's schedule records")
    }
}

#[when(
    expr = "within {string} every node applies the same schedule records of the active domain, \
            which are captured"
)]
async fn capture_schedule_records(world: &mut ScenarioWorld, duration: String) {
    let applied = AppliedScheduleRecords::of_every_node(world, &duration).await;
    assert!(
        !applied.units.is_empty(),
        "the active domain places no unit, so its unit records show nothing"
    );
    world.captured_schedule_records = Some(applied);
}

#[then(
    expr = "within {string} every node applies changed Models of the active domain and no later \
            unit record"
)]
async fn every_node_applies_models_alone(world: &mut ScenarioWorld, duration: String) {
    let applied = AppliedScheduleRecords::of_every_node(world, &duration).await;
    let captured = world.captured_schedule_records();
    assert_ne!(
        applied.models, captured.models,
        "the change wrote no Models of the active domain"
    );
    assert_eq!(
        applied.units, captured.units,
        "the change of the Models wrote a unit record"
    );
}

#[then(
    expr = "within {string} every node applies a later record of {string} {string} and no other \
            change of the active domain's schedule records"
)]
async fn every_node_applies_one_unit_record(
    world: &mut ScenarioWorld,
    duration: String,
    kind: String,
    entity: String,
) {
    let kind = ModelKind::try_from(kind.as_str()).assured("the step names a Model kind");
    let entity = ModelName::try_from(expand_placeholders(world, &entity).as_str())
        .assured("the step names an entity");
    let moved = NodeUnitRef::new(NodeRef::new(kind, entity), Unit::SINGLE);
    let mut applied = AppliedScheduleRecords::of_every_node(world, &duration).await;
    let mut captured = world.captured_schedule_records().clone();
    let generation = applied
        .units
        .remove(&moved)
        .unwrap_or_else(|| panic!("the active domain no longer places {moved:?}"));
    let before = captured
        .units
        .remove(&moved)
        .unwrap_or_else(|| panic!("the active domain did not place {moved:?}"));
    assert!(
        generation > before,
        "the change did not write the record of {moved:?}: it is still at {before:?}"
    );
    assert_eq!(
        applied, captured,
        "the change wrote another schedule record of the active domain"
    );
}
