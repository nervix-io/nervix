//! Relay admission boundaries for an entity-scoped pause.
//!
//! Layer: decisions.
//!
//! - **Owns.** Pure derivation of the relay gates required by a scheduled entity scope, of the
//!   cluster nodes a planned move's gate engages, and of when a moved ingestor drains.
//! - **Depends on.** Scheduled Models, the vocabulary's one answer to which relays a Model reads
//!   rows from and writes rows into, how rows travel through one schedule, and their typed node
//!   identities.
//! - **Must not know.** Runtime tasks, gate leases, cluster coordination or persistence.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use std::collections::{BTreeMap, BTreeSet};

use ahash::HashSet;
use meticulous::OptionExt as _;
use nervix_models::{
    BranchCoverage, ClusterNodeName, DomainSchedule, EntityGateTargets, ImpactGateBoundary,
    ImpactNodeCoverage, Model, ModelKind, NodeRef, NodeUnitRef, RelayName, ScheduledDomain,
    ScheduledNode,
};

use super::{
    entity_hold_order::{EntityHoldOrder, MovedIngestorTurn},
    graph::is_schedulable_model,
    record_carriers::RecordCarriers,
    swap_stop_order::RecordFlow,
    validation::parametrization::model_parametrization,
};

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

    /// The gate of the planned move of `moved_units` that the change from `current` to `desired`
    /// makes. It holds the moved units and the other members of their placement groups, as far as
    /// `current` runs their nodes.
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
        let Some(current) = current else {
            // A domain without a schedule runs nothing a move could hold.
            return Self {
                targets: EntityGateTargets::Units(Vec::new()),
                relays: Vec::new(),
            };
        };
        // A node the change creates can join the placement group of a unit that moves. It runs
        // nothing yet, so it has nothing to drain and nothing to hand over: it stays out of the
        // hold and starts once the change is in place.
        affected.retain(|unit| current.node(&unit.node).is_some());
        let affected_entities = affected
            .iter()
            .map(|member| member.node.clone())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        let relays =
            ownership_handoff_relays_for_schedule(&current.schedule, affected_entities.as_slice());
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

    /// The order in which this plan's hold closes its relays in the domain that runs `running`: an
    /// alteration's, which holds whole nodes, or a planned move's, which holds the units it moves.
    pub(crate) fn hold_order(&self, running: Option<&ScheduledDomain>) -> EntityHoldOrder {
        let Some(running) = running else {
            return EntityHoldOrder::default();
        };
        match &self.targets {
            EntityGateTargets::Entities(affected) => {
                EntityHoldOrder::plan(&running.schedule, affected, &self.relays)
            }
            EntityGateTargets::Units(moved) => EntityHoldOrder::plan_move(
                &running.schedule,
                moved,
                &self.relays,
                moved_ingestor_turn(running, moved),
            ),
        }
    }

    /// Where the records of the ingestors this plan holds can wait for their acknowledgement in the
    /// domain that runs `running`.
    pub(crate) fn record_carriers(&self, running: Option<&ScheduledDomain>) -> RecordCarriers {
        let Some(running) = running else {
            return RecordCarriers::default();
        };
        let mut ingestors = BTreeSet::new();
        for entity in self.affected_entities() {
            if entity.kind == ModelKind::Ingestor {
                ingestors.insert(entity);
            }
        }
        RecordCarriers::of(running, &ingestors)
    }

    pub(crate) fn from_commit_plan(plan: nervix_models::TransactionEntityGatePlan) -> Self {
        Self {
            targets: plan.targets,
            relays: plan.relays,
        }
    }
}

/// When a planned move of `moved` drains its ingestors, in the domain that runs `running`.
///
/// Each participant freezes the units it runs of a move once its own part has drained, and a frozen
/// node takes no more rows in. A participant whose moved node can hold records of a moved ingestor
/// could therefore freeze that node while such a record is still on its way to it. One participant
/// that runs all of them reads them as one part, which drains only once the records are finished.
fn moved_ingestor_turn(running: &ScheduledDomain, moved: &[NodeUnitRef]) -> MovedIngestorTurn {
    let mut ingestors = BTreeSet::new();
    for unit in moved {
        if unit.node.kind == ModelKind::Ingestor {
            ingestors.insert(unit.node.clone());
        }
    }
    if ingestors.is_empty() {
        return MovedIngestorTurn::WithTheHold;
    }
    let holders = RecordFlow::of(&running.schedule)
        .unanswered_rows_of(&ingestors)
        .holders;
    let mut participants = BTreeSet::new();
    let mut a_moved_node_can_hold_records = false;
    for unit in moved {
        if holders.contains(&unit.node) {
            a_moved_node_can_hold_records = true;
        } else if unit.node.kind != ModelKind::Ingestor {
            continue;
        }
        let Some(placed) = running.node(&unit.node) else {
            continue;
        };
        match placed.unit_execution_node(unit.unit) {
            Some(cluster_node) => {
                participants.insert(cluster_node.clone());
            }
            None => participants.extend(placed.execution_nodes()),
        }
    }
    if a_moved_node_can_hold_records && participants.len() > 1 {
        MovedIngestorTurn::BeforeAnyNodeFreezes
    } else {
        MovedIngestorTurn::WithTheHold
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
        relays.extend(node.config.relay_access().intake().cloned());
    }
    relays.sort_by(|left, right| left.as_str().cmp(right.as_str()));
    relays.dedup();
    relays
}

/// The relays a planned move of the nodes `affected_entities` names holds: every relay those nodes
/// take their work from, and every moved relay, except a relay only moved nodes write into,
/// whichever way they write it. They stop writing once they have drained, and what they still hold,
/// a record their own error arm sends included, has to reach that relay first. A relay nothing
/// writes into is held, since nothing waits for it.
pub(crate) fn ownership_handoff_relays_for_schedule(
    schedule: &DomainSchedule,
    affected_entities: &[NodeRef],
) -> Vec<RelayName> {
    let mut relays = entity_pause_relays_for_schedule(schedule, affected_entities);
    let producers = relay_producers(schedule, affected_entities);
    relays.retain(|relay| match producers.get(relay) {
        Some(RelayProducers::OnlyAffected) => false,
        Some(RelayProducers::External) | None => true,
    });
    relays
}

/// The nodes an ownership-handoff gate holds: every node on which the base or the target schedule
/// runs an affected entity, a relay the hold drains, or an entity that writes rows into one of the
/// gated relays in whichever way. The hold drains the gated relays and every other relay an
/// affected entity reads, which only affected entities write and the hold leaves open so the work
/// on them can drain. Only those nodes can admit work into the moved scope, hold work it must
/// drain, or run it once the handoff activates, so no other node has anything for the gate to hold.
///
/// Another node can still hold records a moved ingestor admitted, which the gate waits for through
/// the ingestor's acknowledgements. [`EntityGatePlan::record_carriers`] names those nodes; they are
/// asked to deliver the records, never to hold the gate.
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
            let mut writes_gated_relay = false;
            for write in placed.node.config.relay_access().writes {
                if gated_relays.contains(write.relay) {
                    writes_gated_relay = true;
                }
            }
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
        relays.extend(node.config.relay_access().intake().cloned());
    }
    relays.sort_by(|left, right| left.as_str().cmp(right.as_str()));
    relays.dedup();

    // A relay only the affected nodes write into stays open: they stop writing once they drained,
    // and what they still hold has to reach it first. A relay nothing writes into is held, since
    // nothing waits for it.
    let producers = relay_producers(schedule, affected_entities);
    let mut held = Vec::new();
    for relay in &relays {
        match producers.get(relay) {
            Some(RelayProducers::OnlyAffected) => {}
            Some(RelayProducers::External) | None => held.push(relay.clone()),
        }
    }
    // A relay whose rows travel on into a held one is held too. It closes once the nodes that write
    // into it have drained, so the nodes that read it can drain before the hold closes what they
    // deliver into.
    let flow = RecordFlow::of(schedule);
    let leading = flow.relays_leading_into(&held);
    relays.retain(|relay| leading.contains(relay));
    relays
}

/// Who writes rows into a relay, seen from the nodes a change affects.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RelayProducers {
    /// Every node that writes into the relay is affected.
    OnlyAffected,
    /// A node the change leaves alone writes into the relay too.
    External,
}

/// The producers of every relay a node of `schedule` writes rows into, in whichever way it writes
/// them. A relay nothing writes into has no entry.
fn relay_producers<'schedule>(
    schedule: &'schedule DomainSchedule,
    affected_entities: &[NodeRef],
) -> BTreeMap<&'schedule RelayName, RelayProducers> {
    let affected = affected_entities.iter().collect::<BTreeSet<_>>();
    let mut producers = BTreeMap::new();
    for node in schedule.nodes.values() {
        let is_affected = affected.contains(&node.identity());
        for write in node.config.relay_access().writes {
            if is_affected {
                producers
                    .entry(write.relay)
                    .or_insert(RelayProducers::OnlyAffected);
            } else {
                producers.insert(write.relay, RelayProducers::External);
            }
        }
    }
    producers
}

#[cfg(test)]
mod tests {
    use nervix_models::{
        DomainName, EndpointIngestMode, HttpEndpointIngestor, HttpIngestor, IngestQuiesceMode,
        IngestorEntity, IngestorInput, ModelName, NodeSchedule, PlacementGroup, SchemaFingerprint,
    };

    use super::*;
    use crate::registry::test_fixtures::{
        example_graph_models, ingestor, ingestor_statement, junction, named, relay,
    };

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

    /// The base of every schedule below: `changed` reads `input`, `reader` reads `aside`, and the
    /// change replaces both.
    const GATED_GRAPH: &str = "
        CREATE UNPACED DOMAIN gates;
        CREATE SCHEMA rec ( k STRING, v I64 );
        CREATE RELAY input SCHEMA rec UNPARAMETRIZED;
        CREATE RELAY second_input SCHEMA rec UNPARAMETRIZED;
        CREATE RELAY elsewhere SCHEMA rec UNPARAMETRIZED;
        CREATE RELAY aside SCHEMA rec UNPARAMETRIZED;
        CREATE RELAY other SCHEMA rec UNPARAMETRIZED;
        CREATE RELAY result SCHEMA rec UNPARAMETRIZED;
        CREATE JUNCTION reader FROM aside UNPARAMETRIZED TO result INHERIT ALL FLUSH IMMEDIATE;
    ";

    /// The relays an alteration of `changed` and of the reader of `aside` holds, when the graph
    /// also runs `nodes`.
    fn held_by_changing_both(case: &str, changed: ModelKind, nodes: &str) -> Vec<RelayName> {
        let (domain, models) = example_graph_models(case, &format!("{GATED_GRAPH}{nodes}"));
        let schedule = ScheduledDomain::new(
            domain,
            models
                .into_iter()
                .map(|model| NodeSchedule::new(model, SchemaFingerprint::from_digest([1; 32]))),
            Vec::new(),
        );
        let entities = [
            NodeRef::new(changed, named::<ModelName>("changed")),
            NodeRef::new(ModelKind::Junction, named::<ModelName>("reader")),
        ];
        let plan =
            EntityGatePlan::for_model_change(Some(&schedule.schedule), entities.clone(), entities);
        plan.relays().to_vec()
    }

    #[test]
    fn a_relay_only_changed_nodes_write_into_stays_open_however_they_write_it() {
        let input: RelayName = named("input");
        for (way, nodes) in [
            (
                "a route",
                "CREATE JUNCTION changed FROM input UNPARAMETRIZED
                   TO aside INHERIT ALL FLUSH IMMEDIATE;",
            ),
            (
                "a route's error arm",
                "CREATE JUNCTION changed FROM input UNPARAMETRIZED
                   TO other INHERIT ALL FLUSH IMMEDIATE
                   ON ANY ERROR SEND TO aside SET k = input.k, v = input.v;",
            ),
            (
                "the node's own error arm",
                "CREATE JUNCTION changed FROM input FILTER WHERE 10 / input.v > 0 UNPARAMETRIZED
                   ON EVALUATION ERROR SEND TO aside SET k = input.k, v = input.v
                   TO other INHERIT ALL FLUSH IMMEDIATE;",
            ),
        ] {
            assert_eq!(
                held_by_changing_both(way, ModelKind::Junction, nodes),
                std::slice::from_ref(&input),
                "{way}: what the changed node still holds reaches the relay before the change"
            );
        }
        let emitter = "CREATE CLIENT CONSUMER EMITTER changed FROM input TO SCHEMA rec
                         MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
                         INHERIT ALL BATCH MAX MESSAGES 16 MAX SIZE 1MiB FLUSH IMMEDIATE
                         ON REJECTED ERROR SEND TO aside SET k = input.k, v = input.v;";
        assert_eq!(
            held_by_changing_both("an emitter's error arm", ModelKind::Emitter, emitter),
            std::slice::from_ref(&input),
        );
        let correlator = "CREATE CORRELATOR changed LEFT FROM input RIGHT FROM second_input
                            CORRELATE WHERE left.k = right.k MATCH EARLIEST MAX TIME 30s
                            ON CORRELATION TIMEOUT SEND TO aside, DROP UNPARAMETRIZED
                            TO other SET k = left.k, v = right.v FLUSH IMMEDIATE;";
        assert_eq!(
            held_by_changing_both("a correlation timeout", ModelKind::Correlator, correlator),
            [input, named("second_input")],
        );
    }

    /// One way a node writes into `aside`.
    struct WriteIntoAside {
        way: &'static str,
        kind: ModelKind,
        /// The node, named `{name}`, which takes its rows from `{from}`.
        node: &'static str,
        /// Besides `{from}`, the relays the node takes its rows from.
        also_reads: &'static [&'static str],
    }

    impl WriteIntoAside {
        fn named(&self, name: &str, from: &str) -> String {
            self.node.replace("{name}", name).replace("{from}", from)
        }
    }

    /// Every way a node writes into `aside` in the tests below.
    const WRITES_INTO_ASIDE: [WriteIntoAside; 5] = [
        WriteIntoAside {
            way: "a route",
            kind: ModelKind::Junction,
            node: "CREATE JUNCTION {name} FROM {from} UNPARAMETRIZED
                     TO aside INHERIT ALL FLUSH IMMEDIATE;",
            also_reads: &[],
        },
        WriteIntoAside {
            way: "a route's error arm",
            kind: ModelKind::Junction,
            node: "CREATE JUNCTION {name} FROM {from} UNPARAMETRIZED
                     TO other INHERIT ALL FLUSH IMMEDIATE
                     ON ANY ERROR SEND TO aside SET k = input.k, v = input.v;",
            also_reads: &[],
        },
        WriteIntoAside {
            way: "the node's own error arm",
            kind: ModelKind::Junction,
            node: "CREATE JUNCTION {name} FROM {from} FILTER WHERE 10 / input.v > 0 UNPARAMETRIZED
                     ON EVALUATION ERROR SEND TO aside SET k = input.k, v = input.v
                     TO other INHERIT ALL FLUSH IMMEDIATE;",
            also_reads: &[],
        },
        WriteIntoAside {
            way: "an emitter's error arm",
            kind: ModelKind::Emitter,
            node: "CREATE CLIENT CONSUMER EMITTER {name} FROM {from} TO SCHEMA rec
                     MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
                     INHERIT ALL BATCH MAX MESSAGES 16 MAX SIZE 1MiB FLUSH IMMEDIATE
                     ON REJECTED ERROR SEND TO aside SET k = input.k, v = input.v;",
            also_reads: &[],
        },
        WriteIntoAside {
            way: "a correlation timeout",
            kind: ModelKind::Correlator,
            node: "CREATE CORRELATOR {name} LEFT FROM {from} RIGHT FROM second_input
                     CORRELATE WHERE left.k = right.k MATCH EARLIEST MAX TIME 30s
                     ON CORRELATION TIMEOUT SEND TO aside, DROP UNPARAMETRIZED
                     TO other SET k = left.k, v = right.v FLUSH IMMEDIATE;",
            also_reads: &["second_input"],
        },
    ];

    /// A domain that runs `GATED_GRAPH` and `nodes`, every node of it on node-1 but those
    /// `elsewhere` names, which run on node-2, and the same domain once a planned move has taken the
    /// single units of `moved` to node-4, with the gate of that move.
    fn move_onto_node_4(
        case: &str,
        nodes: &str,
        elsewhere: &[&str],
        moved: &[NodeRef],
    ) -> (ScheduledDomain, ScheduledDomain, EntityGatePlan) {
        let (domain, models) = example_graph_models(case, &format!("{GATED_GRAPH}{nodes}"));
        let elsewhere = elsewhere.iter().copied().collect::<BTreeSet<_>>();
        let mut scheduled = Vec::new();
        for model in models {
            let name = model.node_ref().identifier;
            let node = if elsewhere.contains(name.as_str()) {
                "node-2"
            } else {
                "node-1"
            };
            scheduled.push(placed_on(model, &[node]));
        }
        let base = ScheduledDomain::new(domain, scheduled, Vec::new());
        let mut target = base.clone();
        let mut units = Vec::new();
        for entity in moved {
            target
                .placement
                .of_mut(entity)
                .assured("the base schedule runs every moved node")
                .place_every_unit(Some(named("node-4")), vec![named("node-4")]);
            units.push(NodeUnitRef::new(
                entity.clone(),
                nervix_models::Unit::SINGLE,
            ));
        }
        let gate = EntityGatePlan::for_ownership_handoff(Some(&base), Some(&target), units);
        (base, target, gate)
    }

    /// The creation of `created` brings the running `input`, on node-1, and `elsewhere`, on node-2,
    /// together in one placement group, so it moves `elsewhere` to node-1. The domain before and
    /// after it, with the gate of that move.
    fn creation_that_moves_elsewhere(
        created: Model,
    ) -> (ScheduledDomain, ScheduledDomain, EntityGatePlan) {
        let (domain, models) = example_graph_models("a creation that moves", GATED_GRAPH);
        let [input, elsewhere] = ["input", "elsewhere"]
            .map(|name| NodeRef::new(ModelKind::Relay, named::<ModelName>(name)));
        let mut running = Vec::new();
        for model in models {
            let node = if model.node_ref() == elsewhere {
                "node-2"
            } else {
                "node-1"
            };
            running.push(placed_on(model, &[node]));
        }
        let created = placed_on(created, &["node-1"]);
        let mut members = vec![
            NodeUnitRef::new(input, nervix_models::Unit::SINGLE),
            NodeUnitRef::new(elsewhere.clone(), nervix_models::Unit::SINGLE),
        ];
        for unit in created.placement.units.keys() {
            members.push(NodeUnitRef::new(created.node.identity(), *unit));
        }
        let base = ScheduledDomain::new(domain.clone(), running.clone(), Vec::new());
        running.push(created);
        let mut target = ScheduledDomain::new(domain, running, vec![PlacementGroup { members }]);
        target
            .placement
            .of_mut(&elsewhere)
            .assured("the target schedule runs every relay of the graph")
            .place_every_unit(Some(named("node-1")), vec![named("node-1")]);
        let gate = EntityGatePlan::for_ownership_handoff(
            Some(&base),
            Some(&target),
            [NodeUnitRef::new(elsewhere, nervix_models::Unit::SINGLE)],
        );
        (base, target, gate)
    }

    /// The created node joins the placement group of the unit its creation moves. It runs nothing
    /// yet, so the move holds the group's running members alone, closes everything at once and
    /// asks the nodes that run them.
    #[test]
    fn a_move_holds_nothing_of_a_node_the_running_graph_lacks() {
        for created in [
            ingestor("created", "input", "codec", "client"),
            junction("created", &["input"], "elsewhere"),
            relay("created", "rec"),
        ] {
            let kind = created.kind().as_str();

            let (base, target, gate) = creation_that_moves_elsewhere(created);

            let running = ["elsewhere", "input"].map(|name| {
                NodeUnitRef::new(
                    NodeRef::new(ModelKind::Relay, named::<ModelName>(name)),
                    nervix_models::Unit::SINGLE,
                )
            });
            assert_eq!(
                gate.targets(),
                &EntityGateTargets::Units(running.to_vec()),
                "{kind}: the hold covers the running members of the group"
            );
            assert_eq!(
                gate.relays(),
                ["elsewhere", "input"].map(named::<RelayName>),
                "{kind}: the hold fences relays that run"
            );
            assert_eq!(
                gate.hold_order(Some(&base)),
                EntityHoldOrder::default(),
                "{kind}: no running node has to drain before a relay closes"
            );
            let participants = ownership_handoff_gate_participants(
                &base,
                &target,
                &gate.affected_entities(),
                gate.relays(),
            );
            assert_eq!(
                participants,
                BTreeSet::from(["node-1", "node-2"].map(named::<ClusterNodeName>)),
                "{kind}: the nodes that run the moved group before or after the move hold it"
            );
        }
    }

    #[test]
    fn a_move_leaves_open_a_relay_only_moved_nodes_write_into_however_they_write_it() {
        for write in WRITES_INTO_ASIDE {
            let moved = [
                NodeRef::new(write.kind, named::<ModelName>("changed")),
                NodeRef::new(ModelKind::Junction, named::<ModelName>("reader")),
            ];
            let mut held = vec![named::<RelayName>("input")];
            held.extend(
                write
                    .also_reads
                    .iter()
                    .map(|relay| named::<RelayName>(relay)),
            );

            let (_, _, gate) =
                move_onto_node_4(write.way, &write.named("changed", "input"), &[], &moved);

            assert_eq!(
                gate.relays(),
                held,
                "{}: what the moved node still holds reaches `aside` before the move",
                write.way
            );
        }
    }

    #[test]
    fn a_move_holds_a_relay_a_node_it_leaves_alone_writes_into_however_it_writes_it() {
        for write in WRITES_INTO_ASIDE {
            let nodes = format!(
                "CREATE JUNCTION changed FROM input UNPARAMETRIZED
                   TO aside INHERIT ALL FLUSH IMMEDIATE;
                 {}",
                write.named("kept", "elsewhere")
            );
            let moved = [
                NodeRef::new(ModelKind::Junction, named::<ModelName>("changed")),
                NodeRef::new(ModelKind::Junction, named::<ModelName>("reader")),
            ];

            let (base, target, gate) = move_onto_node_4(write.way, &nodes, &["kept"], &moved);

            assert_eq!(
                gate.relays(),
                ["aside", "input"].map(named::<RelayName>),
                "{}: the move holds back the rows the node it leaves alone sends to `aside`",
                write.way
            );
            let participants = ownership_handoff_gate_participants(
                &base,
                &target,
                &gate.affected_entities(),
                gate.relays(),
            );
            assert_eq!(
                participants,
                BTreeSet::from(["node-1", "node-2", "node-4"].map(named::<ClusterNodeName>)),
                "{}: node-2 runs `kept`, which writes into the held `aside`",
                write.way
            );
        }
    }

    #[test]
    fn a_relay_another_node_writes_into_through_its_own_error_arm_is_held() {
        let nodes = "CREATE JUNCTION changed FROM input UNPARAMETRIZED
                       TO aside INHERIT ALL FLUSH IMMEDIATE;
                     CREATE JUNCTION kept FROM elsewhere FILTER WHERE 10 / input.v > 0
                       UNPARAMETRIZED
                       ON EVALUATION ERROR SEND TO aside SET k = input.k, v = input.v
                       TO other INHERIT ALL FLUSH IMMEDIATE;";

        assert_eq!(
            held_by_changing_both("another node's own arm", ModelKind::Junction, nodes),
            [named::<RelayName>("aside"), named("input")],
            "the change holds back the rows the node it leaves alone sends to the relay"
        );
    }

    /// The whole hold freezes each moved unit once the cluster node that runs it holds nothing of
    /// the move, so a moved node on another cluster node than the ingestor could freeze while one of
    /// the ingestor's records is still on its way to it. The ingestor drains first then. One cluster
    /// node that runs both drains them as one part.
    #[test]
    fn a_moved_ingestor_drains_before_a_moved_node_elsewhere_that_can_hold_its_records_freezes() {
        struct Case {
            case: &'static str,
            /// `changed`, which `input` or `elsewhere` feeds.
            changed: &'static str,
            elsewhere: &'static [&'static str],
            drains_first: bool,
        }

        for Case {
            case,
            changed,
            elsewhere,
            drains_first,
        } in [
            Case {
                case: "another cluster node runs a moved reader of its rows",
                changed: "CREATE JUNCTION changed FROM input UNPARAMETRIZED
                            TO other INHERIT ALL FLUSH IMMEDIATE;",
                elsewhere: &["changed"],
                drains_first: true,
            },
            Case {
                case: "its own cluster node runs the moved reader",
                changed: "CREATE JUNCTION changed FROM input UNPARAMETRIZED
                            TO other INHERIT ALL FLUSH IMMEDIATE;",
                elsewhere: &[],
                drains_first: false,
            },
            Case {
                case: "the relay answered for each row it handed to the moved reader",
                changed: "CREATE JUNCTION changed FROM input DETACHED UNPARAMETRIZED
                            TO other INHERIT ALL FLUSH IMMEDIATE;",
                elsewhere: &["changed"],
                drains_first: false,
            },
            Case {
                case: "the moved node elsewhere takes none of its rows",
                changed: "CREATE JUNCTION changed FROM elsewhere UNPARAMETRIZED
                            TO other INHERIT ALL FLUSH IMMEDIATE;",
                elsewhere: &["changed"],
                drains_first: false,
            },
        ] {
            let source = NodeRef::new(ModelKind::Ingestor, named::<ModelName>("source"));
            let moved = [
                source.clone(),
                NodeRef::new(ModelKind::Junction, named::<ModelName>("changed")),
            ];

            let (base, _, gate) = move_onto_node_4(
                case,
                &format!(
                    "CREATE WIRE JSON SCHEMA rec_wire MODE STRICT ( k string, v integer );
                     CREATE WIRE JSON CODEC rec_codec FROM WIRE SCHEMA rec_wire TO SCHEMA rec;
                     CREATE VHOST edge moves.example.com;
                     CREATE HTTP ENDPOINT ingress ON edge PATH '/in';
                     CREATE HTTP ENDPOINT INGESTOR source FROM ingress MODE NO ACK ON QUIESCE
                       BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING rec_codec
                       TO input INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
                     {changed}"
                ),
                elsewhere,
                &moved,
            );

            let order = gate.hold_order(Some(&base));
            if !drains_first {
                assert_eq!(order, EntityHoldOrder::default(), "{case}");
                continue;
            }
            let [phase] = order.phases() else {
                panic!("{case}: {order:?} drains the ingestor in no phase of its own");
            };
            assert!(phase.relays().is_empty(), "{case}: no relay closes early");
            assert_eq!(
                phase.targets(),
                &EntityGateTargets::Units(vec![NodeUnitRef::new(
                    source,
                    nervix_models::Unit::SINGLE
                )]),
                "{case}"
            );
        }
    }

    #[test]
    fn a_hold_names_where_the_records_of_its_ingestors_can_be_and_none_without_one() {
        let source = NodeRef::new(ModelKind::Ingestor, named::<ModelName>("source"));
        let reader = NodeRef::new(ModelKind::Junction, named::<ModelName>("reader"));
        let nodes = [
            placed_on(relay("aside", "rec"), &["node-1"]),
            placed_on(relay("result", "rec"), &["node-1"]),
            placed_on(ingestor("source", "aside", "codec", "client"), &["node-1"]),
            placed_on(junction("reader", &["aside"], "result"), &["node-2"]),
        ];
        let running = ScheduledDomain::new(named::<DomainName>("default"), nodes, Vec::new());
        let asked = |plan: EntityGatePlan| {
            let carriers = plan.record_carriers(Some(&running));
            carriers
                .iter()
                .map(|(cluster_node, graph_nodes)| (cluster_node.clone(), graph_nodes.clone()))
                .collect::<Vec<_>>()
        };
        let on_node_2 = [(
            named::<ClusterNodeName>("node-2"),
            BTreeSet::from([
                reader.clone(),
                NodeRef::new(ModelKind::Relay, named::<ModelName>("aside")),
            ]),
        )];

        let altered = [source.clone()];
        let alteration = EntityGatePlan::for_model_change(
            Some(&running.schedule),
            altered.clone(),
            altered.clone(),
        );
        assert!(
            alteration.record_carriers(None).iter().next().is_none(),
            "a domain that runs nothing holds no record"
        );
        assert_eq!(
            asked(alteration),
            on_node_2,
            "an alteration of the ingestor"
        );
        let move_of = |node: &NodeRef| {
            let unit = NodeUnitRef::new(node.clone(), nervix_models::Unit::SINGLE);
            EntityGatePlan::for_ownership_handoff(Some(&running), Some(&running), [unit])
        };
        assert_eq!(asked(move_of(&source)), on_node_2, "a move of the ingestor");
        assert!(
            asked(move_of(&reader)).is_empty(),
            "a move of its reader alone"
        );
    }
}
