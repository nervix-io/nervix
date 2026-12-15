//! Relay admission boundaries for an entity-scoped pause.
//!
//! Layer: decisions.
//!
//! - **Owns.** Pure derivation of the relay gates required by a scheduled entity scope.
//! - **Depends on.** Scheduled Models and their typed node identities.
//! - **Must not know.** Runtime tasks, gate leases, cluster coordination or persistence.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use std::collections::BTreeSet;

use ahash::HashSet;
use meticulous::OptionExt as _;
use nervix_models::{
    BranchCoverage, ClusterNodeName, DomainSchedule, EntityGateTargets, ImpactGateBoundary,
    ImpactNodeCoverage, Model, ModelKind, NodeRef, NodeUnitRef, RelayName, ScheduledDomain,
    ScheduledNode,
};

use super::{graph::is_schedulable_model, validation::parametrization::model_parametrization};

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct EntityGatePlan {
    targets: EntityGateTargets,
    relays: Vec<RelayName>,
}

impl EntityGatePlan {
    pub(crate) fn for_model_change(
        current: Option<&DomainSchedule>,
        affected_entities: impl IntoIterator<Item = NodeRef>,
        changed_entities: impl IntoIterator<Item = NodeRef>,
    ) -> Self {
        let affected_entities = BTreeSet::from_iter(affected_entities);
        let affected = affected_entities.iter().cloned().collect::<Vec<_>>();
        let changed = BTreeSet::from_iter(changed_entities);
        let relays = match current {
            Some(schedule) => model_change_relays_for_schedule(schedule, &affected, &changed),
            None => Vec::new(),
        };
        Self {
            targets: EntityGateTargets::Entities(affected_entities.into_iter().collect()),
            relays,
        }
    }

    pub(crate) fn for_ownership_handoff(
        current: Option<&ScheduledDomain>,
        desired: Option<&ScheduledDomain>,
        moved_units: impl IntoIterator<Item = NodeUnitRef>,
    ) -> Self {
        let mut affected = BTreeSet::from_iter(moved_units);
        // A new intake layout consumes every former unit, including units absent from the target.
        // Those sources must remain frozen until all target primaries and replicas hold their cut.
        if let (Some(current), Some(desired)) = (current, desired) {
            let layouts = affected
                .iter()
                .map(|unit| unit.node.clone())
                .collect::<BTreeSet<_>>();
            for identity in layouts {
                if identity.kind != ModelKind::Ingestor {
                    continue;
                }
                if let (Some(before), Some(after)) =
                    (current.node(&identity), desired.node(&identity))
                    && before
                        .placement
                        .units
                        .keys()
                        .ne(after.placement.units.keys())
                {
                    affected.extend(
                        before
                            .placement
                            .units
                            .keys()
                            .map(|unit| NodeUnitRef::new(identity.clone(), *unit)),
                    );
                    affected.extend(
                        after
                            .placement
                            .units
                            .keys()
                            .map(|unit| NodeUnitRef::new(identity.clone(), *unit)),
                    );
                }
            }
        }
        loop {
            let prior_len = affected.len();
            for scheduled in [current, desired].into_iter().flatten() {
                for group in &scheduled.schedule.placement_groups {
                    if group.members.iter().any(|member| affected.contains(member)) {
                        affected.extend(group.members.iter().cloned());
                    }
                }
            }
            if affected.len() == prior_len {
                break;
            }
        }
        let affected_entities = affected
            .iter()
            .map(|member| member.node.clone())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        let relays = match current {
            Some(current) => ownership_handoff_relays_for_schedule(
                &current.schedule,
                affected_entities.as_slice(),
            ),
            None => Vec::new(),
        };
        Self {
            targets: EntityGateTargets::Units(affected.into_iter().collect()),
            relays,
        }
    }

    pub(crate) fn affected_entities(&self) -> Vec<NodeRef> {
        self.targets.entities()
    }

    pub(crate) fn targets(&self) -> &EntityGateTargets {
        &self.targets
    }

    pub(crate) fn relays(&self) -> &[RelayName] {
        &self.relays
    }

    pub(crate) fn from_commit_plan(plan: nervix_models::TransactionEntityGatePlan) -> Self {
        Self {
            targets: plan.targets,
            relays: plan.relays,
        }
    }
}

pub(crate) fn scheduled_impact_coverage(node: &ScheduledNode) -> ImpactNodeCoverage {
    let identity = node.identity();
    if !is_schedulable_model(node.config.as_ref()) {
        return ImpactNodeCoverage::configuration(identity);
    }
    let declared_parametrizer = match node.config.as_ref() {
        Model::Relay(relay) => relay.parametrization.parametrizer(),
        model => model_parametrization(model).and_then(|selection| selection.parametrizer_ref()),
    };
    let branches = match declared_parametrizer {
        Some(parametrizer) => BranchCoverage::AllOfParametrizer {
            parametrizer: parametrizer.clone(),
        },
        None if node.resolved_parametrization.is_some()
            && matches!(node.kind(), ModelKind::Emitter | ModelKind::Reingestor) =>
        {
            BranchCoverage::All
        }
        None => BranchCoverage::Unparametrized,
    };
    ImpactNodeCoverage::execution(identity, branches)
}

pub(crate) fn gate_boundary(
    schedule: &DomainSchedule,
    relay: &RelayName,
) -> Option<ImpactGateBoundary> {
    let node = schedule
        .nodes
        .get(&NodeRef::new(ModelKind::Relay, relay.clone()))?;
    let coverage = scheduled_impact_coverage(node);
    Some(ImpactGateBoundary {
        relay: relay.clone(),
        branches: coverage
            .branches
            .assured("a scheduled relay is an execution node with explicit branch coverage"),
    })
}

pub(crate) fn entity_pause_relays_for_schedule(
    schedule: &DomainSchedule,
    affected_entities: &[NodeRef],
) -> Vec<RelayName> {
    let mut relays = Vec::new();
    for entity in affected_entities {
        if entity.kind == ModelKind::Relay {
            relays.push(RelayName::from(&entity.identifier));
            continue;
        }
        let Some(node) = schedule.nodes.get(entity) else {
            continue;
        };
        relays.extend(entity_input_relays(node.config.as_ref()));
    }
    relays.sort_by(|left, right| left.as_str().cmp(right.as_str()));
    relays.dedup();
    relays
}

pub(crate) fn ownership_handoff_relays_for_schedule(
    schedule: &DomainSchedule,
    affected_entities: &[NodeRef],
) -> Vec<RelayName> {
    let mut relays = entity_pause_relays_for_schedule(schedule, affected_entities);
    let affected = affected_entities.iter().cloned().collect::<HashSet<_>>();
    relays.retain(|relay| {
        let mut has_producer = false;
        let mut has_unaffected_producer = false;
        for node in schedule.nodes.values() {
            let produces_relay = node
                .config
                .output_routes()
                .is_some_and(|outputs| outputs.relays().any(|output| output == relay));
            if !produces_relay {
                continue;
            }

            has_producer = true;
            if !has_unaffected_producer {
                has_unaffected_producer = !affected.contains(&node.identity());
            }
        }

        !has_producer || has_unaffected_producer
    });
    relays
}

/// The nodes an ownership-handoff gate holds: every node on which the base or the target schedule
/// runs an affected entity, a relay the hold drains, or an entity that writes to a gated relay. The
/// hold drains the gated relays and every other relay an affected entity reads, which only
/// affected entities write and the hold leaves open so the work on them can drain. Only those
/// nodes can admit work into the moved scope, hold work it must drain, or run it once the handoff
/// activates, so no other node has anything for the gate to hold.
pub(crate) fn ownership_handoff_gate_participants(
    base: &ScheduledDomain,
    target: &ScheduledDomain,
    affected_entities: &[NodeRef],
    relays: &[RelayName],
) -> BTreeSet<ClusterNodeName> {
    let affected = affected_entities.iter().cloned().collect::<HashSet<_>>();
    let gated_relays = relays.iter().cloned().collect::<HashSet<_>>();
    let mut drained_relays = gated_relays.clone();
    drained_relays.extend(entity_pause_relays_for_schedule(
        &base.schedule,
        affected_entities,
    ));
    let mut participants = BTreeSet::new();
    for scheduled in [base, target] {
        for placed in scheduled.nodes() {
            let identity = placed.identity();
            let is_affected = affected.contains(&identity);
            let is_drained_relay = identity.kind == ModelKind::Relay
                && drained_relays.contains(&RelayName::from(&identity.identifier));
            let writes_gated_relay = match placed.node.config.output_routes() {
                Some(outputs) => outputs.relays().any(|output| gated_relays.contains(output)),
                None => false,
            };
            if is_affected || is_drained_relay || writes_gated_relay {
                participants.extend(placed.execution_nodes());
            }
        }
    }
    participants
}

fn model_change_relays_for_schedule(
    schedule: &DomainSchedule,
    affected_entities: &[NodeRef],
    changed_entities: &BTreeSet<NodeRef>,
) -> Vec<RelayName> {
    let mut relays = Vec::new();
    for entity in affected_entities {
        if changed_entities.contains(entity) && entity.kind == ModelKind::Relay {
            relays.push(RelayName::from(&entity.identifier));
        }
        if entity.kind == ModelKind::Relay {
            continue;
        }
        let Some(node) = schedule.nodes.get(entity) else {
            continue;
        };
        relays.extend(entity_input_relays(node.config.as_ref()));
    }
    relays.sort_by(|left, right| left.as_str().cmp(right.as_str()));
    relays.dedup();

    let affected = affected_entities.iter().cloned().collect::<HashSet<_>>();
    relays.retain(|relay| relay_has_external_producer(schedule, relay, &affected));
    relays
}

fn relay_has_external_producer(
    schedule: &DomainSchedule,
    relay: &RelayName,
    affected_entities: &HashSet<NodeRef>,
) -> bool {
    let mut has_producer = false;
    for node in schedule.nodes.values() {
        let produces_relay = node
            .config
            .output_routes()
            .is_some_and(|outputs| outputs.relays().any(|output| output == relay));
        if !produces_relay {
            continue;
        }
        has_producer = true;
        if !affected_entities.contains(&node.identity()) {
            return true;
        }
    }
    !has_producer
}

pub(in crate::registry) fn entity_input_relays(model: &Model) -> Vec<RelayName> {
    match model {
        Model::Emitter(emitter) => emitter.from.relays().to_vec(),
        Model::Reingestor(reingestor) => reingestor.from.relays().to_vec(),
        Model::Generator(generator) => vec![generator.materialized_relay.clone()],
        Model::Inferencer(inferencer) => inferencer.from.relays().to_vec(),
        Model::WasmProcessor(processor) => processor.from.relays().to_vec(),
        Model::Junction(junction) => junction.from.relays().to_vec(),
        Model::Deduplicator(deduplicator) => deduplicator.from.relays().to_vec(),
        Model::Correlator(correlator) => correlator
            .left
            .relays()
            .iter()
            .chain(correlator.right.relays())
            .cloned()
            .collect(),
        Model::Reorderer(reorderer) => reorderer.from.relays().to_vec(),
        Model::WindowProcessor(processor) => processor.from.relays().to_vec(),
        _ => Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use nervix_models::{
        DomainName, EndpointIngestMode, HttpEndpointIngestor, HttpIngestor, IngestQuiesceMode,
        IngestorEntity, IngestorInput, ModelName, NodeSchedule, PlacementGroup, SchemaFingerprint,
    };

    use super::*;
    use crate::registry::test_fixtures::{ingestor, ingestor_statement, junction, named, relay};

    fn placed_on(model: Model, nodes: &[&str]) -> NodeSchedule {
        let nodes = nodes
            .iter()
            .map(|node| named::<ClusterNodeName>(node))
            .collect::<Vec<_>>();
        let primary = nodes.first().cloned();
        NodeSchedule::new(model, SchemaFingerprint::from_digest([1; 32])).placed_on(primary, nodes)
    }

    /// An HTTP endpoint ingestor writing to `into`. It runs on every node it is assigned to.
    fn listener_ingestor(name: &str, into: &str) -> Model {
        let mut statement = ingestor_statement(name, into, "codec", "client", &[]);
        let IngestorInput::Transport(transport) = &mut statement.input else {
            panic!("the fixture ingestor reads a transport");
        };
        transport.source = IngestorEntity::Http(HttpIngestor::Endpoint(HttpEndpointIngestor {
            endpoint: named("public_http"),
            mode: EndpointIngestMode::NoAck,
            quiesce: IngestQuiesceMode::EndpointBuffer {
                max_size: "1MiB".to_string(),
                response: nervix_models::EndpointPauseResponse::Immediate,
            },
        }));
        Model::Ingestor(statement)
    }

    /// A handoff that moves the junction `moved` from node-3 to node-4. node-1 runs the relays it
    /// reads and writes, and node-2 runs a junction of its own between relays the handoff does not
    /// touch, beside the scheduled nodes in `extra`.
    fn bystander_handoff(extra: Vec<NodeSchedule>) -> (ScheduledDomain, ScheduledDomain) {
        let mut nodes = vec![
            placed_on(relay("input", "event_schema"), &["node-1"]),
            placed_on(relay("output", "event_schema"), &["node-1"]),
            placed_on(junction("moved", &["input"], "output"), &["node-3"]),
            placed_on(relay("side_input", "event_schema"), &["node-2"]),
            placed_on(relay("side_output", "event_schema"), &["node-2"]),
            placed_on(
                junction("side", &["side_input"], "side_output"),
                &["node-2"],
            ),
        ];
        nodes.extend(extra);
        let base = ScheduledDomain::new(named::<DomainName>("default"), nodes, Vec::new());
        let mut target = base.clone();
        target
            .placement
            .of_mut(&NodeRef::new(
                ModelKind::Junction,
                named::<ModelName>("moved"),
            ))
            .assured("the base schedule runs the moved junction")
            .place_every_unit(Some(named("node-4")), vec![named("node-4")]);
        (base, target)
    }

    #[test]
    fn ownership_participants_are_the_nodes_that_run_the_moved_scope_before_or_after_it_moves() {
        let (base, target) = bystander_handoff(Vec::new());
        let moved = [NodeRef::new(
            ModelKind::Junction,
            named::<ModelName>("moved"),
        )];
        let relays = ownership_handoff_relays_for_schedule(&base.schedule, &moved);
        assert_eq!(relays, [named::<RelayName>("input")]);

        let participants = ownership_handoff_gate_participants(&base, &target, &moved, &relays);

        assert_eq!(
            participants,
            BTreeSet::from(["node-1", "node-3", "node-4"].map(named::<ClusterNodeName>)),
            "the owner of the fenced relay, the former owner and the destination hold the gate, \
             and node-2 runs none of the moved scope"
        );
    }

    /// The relay between two moved junctions stays open, and the node that runs it holds what is
    /// on its way from one to the other, so the hold drains it there too.
    #[test]
    fn ownership_participants_include_the_node_running_a_relay_between_moved_units() {
        let base = ScheduledDomain::new(
            named::<DomainName>("default"),
            vec![
                placed_on(relay("input", "event_schema"), &["node-1"]),
                placed_on(relay("between", "event_schema"), &["node-2"]),
                placed_on(relay("output", "event_schema"), &["node-1"]),
                placed_on(junction("first", &["input"], "between"), &["node-3"]),
                placed_on(junction("second", &["between"], "output"), &["node-3"]),
            ],
            Vec::new(),
        );
        let mut target = base.clone();
        let moved = ["first", "second"]
            .map(|name| NodeRef::new(ModelKind::Junction, named::<ModelName>(name)));
        for junction in &moved {
            target
                .placement
                .of_mut(junction)
                .assured("the base schedule runs both moved junctions")
                .place_every_unit(Some(named("node-4")), vec![named("node-4")]);
        }
        let relays = ownership_handoff_relays_for_schedule(&base.schedule, &moved);
        assert_eq!(relays, [named::<RelayName>("input")]);

        let participants = ownership_handoff_gate_participants(&base, &target, &moved, &relays);

        assert_eq!(
            participants,
            BTreeSet::from(["node-1", "node-2", "node-3", "node-4"].map(named::<ClusterNodeName>)),
            "node-2 runs the open relay between the moved junctions"
        );
    }

    #[test]
    fn ownership_participants_include_every_node_a_listener_writing_a_fenced_relay_runs_on() {
        let every_node = ["node-1", "node-2", "node-3", "node-4"];
        let (base, target) = bystander_handoff(vec![placed_on(
            listener_ingestor("listener", "input"),
            &every_node,
        )]);
        let moved = [NodeRef::new(
            ModelKind::Junction,
            named::<ModelName>("moved"),
        )];
        let relays = ownership_handoff_relays_for_schedule(&base.schedule, &moved);
        assert_eq!(relays, [named::<RelayName>("input")]);

        let participants = ownership_handoff_gate_participants(&base, &target, &moved, &relays);

        assert_eq!(
            participants,
            BTreeSet::from(every_node.map(named::<ClusterNodeName>)),
            "a listener that writes the fenced relay can admit work on every node it runs on"
        );
    }

    #[test]
    fn model_scope_gates_only_external_admission_without_widening_to_ingestors() {
        let changed = NodeRef::new(ModelKind::Junction, named::<ModelName>("changed"));
        let middle = NodeRef::new(ModelKind::Relay, named::<ModelName>("middle"));
        let downstream = NodeRef::new(ModelKind::Junction, named::<ModelName>("downstream"));
        let output = NodeRef::new(ModelKind::Relay, named::<ModelName>("output"));
        let source = NodeRef::new(ModelKind::Ingestor, named::<ModelName>("source"));
        let shared_output_source = NodeRef::new(
            ModelKind::Ingestor,
            named::<ModelName>("shared_output_source"),
        );
        let schedule = ScheduledDomain::new(
            named::<DomainName>("default"),
            [
                NodeSchedule::new(
                    relay("input", "event_schema"),
                    SchemaFingerprint::from_digest([1; 32]),
                ),
                NodeSchedule::new(
                    relay("middle", "event_schema"),
                    SchemaFingerprint::from_digest([1; 32]),
                ),
                NodeSchedule::new(
                    relay("output", "event_schema"),
                    SchemaFingerprint::from_digest([1; 32]),
                ),
                NodeSchedule::new(
                    ingestor("source", "input", "codec", "client"),
                    SchemaFingerprint::from_digest([1; 32]),
                ),
                NodeSchedule::new(
                    ingestor("shared_output_source", "output", "codec", "client"),
                    SchemaFingerprint::from_digest([1; 32]),
                ),
                NodeSchedule::new(
                    junction("changed", &["input"], "middle"),
                    SchemaFingerprint::from_digest([1; 32]),
                ),
                NodeSchedule::new(
                    junction("downstream", &["middle"], "output"),
                    SchemaFingerprint::from_digest([1; 32]),
                ),
            ],
            Vec::new(),
        );

        let plan = EntityGatePlan::for_model_change(
            Some(&schedule.schedule),
            [
                changed.clone(),
                middle.clone(),
                downstream.clone(),
                output.clone(),
            ],
            [changed.clone()],
        );

        assert_eq!(
            plan.affected_entities()
                .iter()
                .cloned()
                .collect::<BTreeSet<_>>(),
            BTreeSet::from([changed, middle, downstream, output])
        );
        assert!(!plan.affected_entities().contains(&source));
        assert!(!plan.affected_entities().contains(&shared_output_source));
        assert_eq!(plan.relays(), &[named::<RelayName>("input")]);
    }

    #[test]
    fn ownership_scope_expands_every_transitive_required_placement_group() {
        let first = NodeRef::new(ModelKind::Junction, named::<ModelName>("first"));
        let second = NodeRef::new(ModelKind::Junction, named::<ModelName>("second"));
        let third = NodeRef::new(ModelKind::Junction, named::<ModelName>("third"));
        let schedule = ScheduledDomain::new(
            named::<DomainName>("default"),
            [
                NodeSchedule::new(
                    relay("input", "event_schema"),
                    SchemaFingerprint::from_digest([1; 32]),
                ),
                NodeSchedule::new(
                    relay("middle", "event_schema"),
                    SchemaFingerprint::from_digest([1; 32]),
                ),
                NodeSchedule::new(
                    relay("output", "event_schema"),
                    SchemaFingerprint::from_digest([1; 32]),
                ),
                NodeSchedule::new(
                    relay("terminal", "event_schema"),
                    SchemaFingerprint::from_digest([1; 32]),
                ),
                NodeSchedule::new(
                    junction("first", &["input"], "middle"),
                    SchemaFingerprint::from_digest([1; 32]),
                ),
                NodeSchedule::new(
                    junction("second", &["middle"], "output"),
                    SchemaFingerprint::from_digest([1; 32]),
                ),
                NodeSchedule::new(
                    junction("third", &["output"], "terminal"),
                    SchemaFingerprint::from_digest([1; 32]),
                ),
            ],
            vec![
                PlacementGroup {
                    members: vec![first.clone(), second.clone()]
                        .into_iter()
                        .map(|node| {
                            nervix_models::NodeUnitRef::new(node, nervix_models::Unit::SINGLE)
                        })
                        .collect(),
                },
                PlacementGroup {
                    members: vec![second.clone(), third.clone()]
                        .into_iter()
                        .map(|node| {
                            nervix_models::NodeUnitRef::new(node, nervix_models::Unit::SINGLE)
                        })
                        .collect(),
                },
            ],
        );

        let plan = EntityGatePlan::for_ownership_handoff(
            Some(&schedule),
            Some(&schedule),
            [NodeUnitRef::new(first.clone(), nervix_models::Unit::SINGLE)],
        );

        assert_eq!(plan.affected_entities(), &[first, second, third]);
        assert_eq!(plan.relays(), &[named::<RelayName>("input")]);
    }
}
