//! What refuses a change of a domain's schedule, and what leaves it be.
//!
//! Layer: test harness.
//! - **Owns.** Owner checks of the records one change writes and of every input that refuses it.
//! - **Depends on.** The state machine's apply and the schedule records.
//! - **Must not know.** Planning, placement decisions or how a node applies what was written.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    num::{NonZeroU64, NonZeroUsize},
};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_arbitrary::{Arbitrary, Domain, ModelVariant};
use nervix_models::{
    ChangeDependencies, ClusterNodeIdentity, ClusterNodeIncarnation, ClusterNodeName,
    ClusterParameterChange, ClusterParameterUpdates, CodecName, CreateRelay, CreateVhost,
    DomainConfig, DomainName, DomainPace, DomainStartPoint, DomainState, DomainStatus,
    DomainWrites, EndpointIngestMode, EndpointName, EntityLabels, HttpEndpointIngestor,
    HttpIngestor, IngestQuiesceMode, IngestorEntity, IngestorInput, IngestorName, Model, ModelKind,
    ModelName, ModelsWrite, NodeLoss, NodeRef, NodeSchedule, NodeUnitRef, OwnershipTransition,
    PartitionSourceFingerprint, PlacementGroup, RecordGeneration, RelayName, RelayParametrization,
    ResourceName, ScheduledDomain, SchemaFingerprint, SchemaName, SourcePartitionObservation,
    Timestamp, TransportIngestorInput, Unit, UnitWrite, VhostName,
};

use super::{DomainChange, DomainPlanningInputs, DomainReadConflict, validate_same_reads};
use crate::{
    ConsensusCommand, ConsensusConflict, ConsensusResponse, StateMachineData,
    apply_consensus_command, schedule_records::DomainWriteError,
};

mod domain_records;

/// The nodes of the test cluster. The domain runs on the first two.
const NODES: [&str; 4] = ["node-1", "node-2", "node-3", "node-4"];

fn tenant() -> DomainName {
    DomainName::parse("tenant").assured("the test domain is an identifier-shaped literal")
}

fn node(raw: &str) -> ClusterNodeName {
    ClusterNodeName::parse(raw).assured("the test node name is a valid literal")
}

/// The relay `raw`, owned by `owner` and replicated to `replicas`.
fn relay(raw: &str, owner: &str, replicas: &[&str]) -> NodeSchedule {
    let model = Model::Relay(CreateRelay {
        labels: EntityLabels::default(),
        memory_request: None,
        name: RelayName::parse(raw).assured("the test relay is an identifier-shaped literal"),
        schema: SchemaName::parse("event").assured("the test schema is a valid literal"),
        buffer: NonZeroUsize::MIN,
        parametrization: RelayParametrization::Unparametrized,
        materialized_state: None,
    });
    let mut assigned = vec![node(owner)];
    for replica in replicas {
        assigned.push(node(replica));
    }
    NodeSchedule::new(model, SchemaFingerprint::from_digest([1; 32]))
        .placed_on(Some(node(owner)), assigned)
}

/// The ingestor `raw` with one instance on each of `owners`.
fn instanced_ingestor(raw: &str, owners: &[&str]) -> NodeSchedule {
    let mut values = Arbitrary::new(&[], Domain::Vocabulary);
    let model = values
        .model_of(ModelVariant::Ingestor)
        .try_map_resource_versions(|_, _| Ok::<_, ()>(1_u64))
        .assured("the fixture pins its resources");
    let Model::Ingestor(mut ingestor) = model else {
        unreachable!("the requested fixture is an ingestor")
    };
    ingestor.name =
        IngestorName::parse(raw).assured("the test ingestor is an identifier-shaped literal");
    let mut units = Vec::new();
    for index in 0_u64.. {
        if units.len() == owners.len() {
            break;
        }
        units.push(Unit::try_instance(index).assured("a small instance index fits its unit"));
    }
    let mut scheduled = NodeSchedule::new(
        Model::Ingestor(ingestor),
        SchemaFingerprint::from_digest([1; 32]),
    )
    .with_units(&units);
    for (unit, owner) in units.into_iter().zip(owners) {
        scheduled
            .placement
            .place_unit(unit, Some(node(owner)), vec![node(owner)]);
    }
    scheduled
}

/// The HTTP endpoint ingestor `raw`, which listens on every one of `nodes`.
fn listener(raw: &str, nodes: &[&str]) -> NodeSchedule {
    let mut scheduled = instanced_ingestor(raw, &[nodes[0]]);
    let Model::Ingestor(ingestor) = scheduled.node.config.as_mut() else {
        unreachable!("the requested fixture is an ingestor")
    };
    ingestor.input = IngestorInput::Transport(TransportIngestorInput {
        source: IngestorEntity::Http(HttpIngestor::Endpoint(HttpEndpointIngestor {
            endpoint: EndpointName::parse("orders").assured("the test endpoint is a valid literal"),
            mode: EndpointIngestMode::NoAck,
            quiesce: IngestQuiesceMode::Reject {
                retry_after: "1s".to_string(),
            },
        })),
        codec: CodecName::parse("json").assured("the test codec is a valid literal"),
    });
    let model = scheduled.node.config.as_ref().clone();
    NodeSchedule::new(model, SchemaFingerprint::from_digest([1; 32])).placed_on(
        Some(node(nodes[0])),
        nodes.iter().map(|raw| node(raw)).collect(),
    )
}

fn relay_unit(raw: &str) -> NodeUnitRef {
    let name = ModelName::parse(raw).assured("the test relay is an identifier-shaped literal");
    NodeUnitRef::new(NodeRef::new(ModelKind::Relay, name), Unit::SINGLE)
}

fn scheduled(nodes: impl IntoIterator<Item = NodeSchedule>) -> ScheduledDomain {
    ScheduledDomain::new(tenant(), nodes, Vec::new())
}

/// The cluster's members, the given ones of them its voters.
fn set_membership(state: &mut StateMachineData, voters: &[&str], members: &[&str]) {
    let mut addresses = BTreeMap::new();
    for member in members {
        let address = crate::Node::new(format!("https://{member}.invalid"));
        addresses.insert(node(member), address);
    }
    let voters = voters.iter().map(|voter| node(voter)).collect();
    let membership = openraft::Membership::new(vec![voters], addresses)
        .assured("every voter is a member of the test cluster");
    state.last_membership =
        nervix_primitives::sync::Arc::new(openraft::StoredMembership::new(None, membership));
}

/// `member`'s committed record as its run `incarnation` announced it.
fn announce(state: &mut StateMachineData, member: &str, incarnation: u64) {
    let mut committed = Arbitrary::new(&[], Domain::Vocabulary).committed_node_record();
    committed.record.claim.identity =
        ClusterNodeIdentity::new(node(member), ClusterNodeIncarnation::new(incarnation));
    state.node_records.insert(node(member), committed);
}

fn lose(state: &mut StateMachineData, member: &str) {
    state.node_losses.insert(
        node(member),
        NodeLoss {
            incarnation: ClusterNodeIncarnation::new(1),
            since: Timestamp::from_unix_nanos(1),
            term: 1,
        },
    );
}

fn cordon(state: &mut StateMachineData, member: &str) {
    let cordoned = apply_consensus_command(
        state,
        &ConsensusCommand::SetNodeCordoned {
            node_id: node(member),
            cordoned: true,
        },
    );
    assert_eq!(cordoned.response, ConsensusResponse::Applied);
}

/// The test cluster with its domain running and `nodes` scheduled in it.
fn cluster(nodes: impl IntoIterator<Item = NodeSchedule>) -> StateMachineData {
    let mut state = StateMachineData::default();
    let seeded = apply_consensus_command(
        &mut state,
        &ConsensusCommand::SeedClusterParameters {
            values: Box::default(),
        },
    );
    assert_eq!(seeded.response, ConsensusResponse::Applied);
    set_membership(&mut state, &NODES, &NODES);
    for member in NODES {
        announce(&mut state, member, 1);
    }
    state.domains.insert(
        tenant(),
        DomainState {
            labels: EntityLabels::default(),
            id: tenant(),
            config: DomainConfig {
                pace: DomainPace::Unpaced,
            },
            status: DomainStatus::Running,
            start_version: 1,
            last_start: DomainStartPoint::Resume,
            clock: None,
            stop: None,
        },
    );
    state.schedule_domain(&tenant(), Some(&scheduled(nodes)));
    state
}

fn inputs(state: &StateMachineData) -> DomainPlanningInputs {
    state.domain_planning_inputs(&tenant())
}

fn commit(state: &mut StateMachineData, change: &DomainChange) -> ConsensusResponse {
    apply_consensus_command(
        state,
        &ConsensusCommand::ChangeDomainSchedule {
            tenure: None,
            change: Box::new(change.clone()),
            mutation: None,
        },
    )
    .response
}

fn read_conflict(response: &ConsensusResponse) -> &DomainReadConflict {
    let ConsensusResponse::Conflict(ConsensusConflict::DomainReads { cause }) = response else {
        panic!("the change is refused by what it read: {response:?}");
    };
    cause
}

fn generation(state: &StateMachineData, unit: &NodeUnitRef) -> RecordGeneration {
    state
        .schedule
        .unit(&tenant(), unit)
        .verified("the domain schedules this unit")
        .generation
}

/// The change that moves the relay `raw` to `owner`, planned from `state`.
fn relocation(state: &StateMachineData, raw: &str, owner: &str) -> DomainChange {
    let inputs = inputs(state);
    let mut after = inputs
        .scheduled()
        .verified("the test domain is scheduled")
        .clone();
    let moved = after
        .placement
        .unit_mut(&relay_unit(raw))
        .verified("the test domain schedules this relay");
    moved.primary_node = Some(node(owner));
    moved.assigned_nodes = vec![node(owner)];
    inputs.placement_change(Some(&after))
}

/// The change that edits the labels of every Model of the domain, planned from `state`.
fn label_edit(state: &StateMachineData) -> DomainChange {
    let inputs = inputs(state);
    let mut after = inputs
        .scheduled()
        .verified("the test domain is scheduled")
        .clone();
    for scheduled in after.schedule.nodes.values_mut() {
        *scheduled.config.labels_mut() =
            serde_json::from_value(serde_json::json!({ "owner": "platform" }))
                .assured("the label is one valid key");
    }
    inputs.model_change(Some(&after))
}

/// The other domain of the test cluster.
fn orders() -> DomainName {
    DomainName::parse("orders").assured("the other test domain is an identifier-shaped literal")
}

fn vhost_name(raw: &str) -> VhostName {
    VhostName::parse(raw).assured("the test vhost is an identifier-shaped literal")
}

/// The vhost `raw`, which serves `hostnames`.
fn vhost(raw: &str, hostnames: &[&str]) -> NodeSchedule {
    let model = Model::Vhost(CreateVhost {
        labels: EntityLabels::default(),
        name: vhost_name(raw),
        hostnames: hostnames
            .iter()
            .map(|hostname| hostname.to_string())
            .collect(),
        tls: None,
    });
    NodeSchedule::new(model, SchemaFingerprint::from_digest([1; 32]))
}

/// The change that gives `domain` exactly the Models `nodes`, planned from `state`.
fn models_change(
    state: &StateMachineData,
    domain: &DomainName,
    nodes: impl IntoIterator<Item = NodeSchedule>,
) -> DomainChange {
    let after = ScheduledDomain::new(domain.clone(), nodes, Vec::new());
    state
        .domain_planning_inputs(domain)
        .model_change(Some(&after))
}

/// One thing that happens in the cluster while a change is in flight.
struct Event {
    name: &'static str,
    happen: fn(&mut StateMachineData),
}

/// Everything that can happen to the nodes and the units a change of the relay `events` between
/// `node-1` and `node-2` does not use.
const UNINVOLVED: [Event; 8] = [
    Event {
        name: "another node was cordoned",
        happen: |state| cordon(state, "node-3"),
    },
    Event {
        name: "another node restarted",
        happen: |state| announce(state, "node-3", 2),
    },
    Event {
        name: "another node's run was lost",
        happen: |state| lose(state, "node-3"),
    },
    Event {
        name: "a node joined",
        happen: |state| {
            let joined = ["node-1", "node-2", "node-3", "node-4", "node-5"];
            set_membership(state, &joined, &joined);
            announce(state, "node-5", 1);
        },
    },
    Event {
        name: "a node left",
        happen: |state| {
            let left = ["node-1", "node-2", "node-3"];
            set_membership(state, &left, &left);
        },
    },
    Event {
        name: "another node lost its vote",
        happen: |state| {
            set_membership(state, &["node-1", "node-2", "node-4"], &NODES);
        },
    },
    Event {
        name: "another unit moved",
        happen: |state| {
            let moved = relocation(state, "audit", "node-4");
            assert_eq!(commit(state, &moved), ConsensusResponse::Applied);
        },
    },
    Event {
        name: "the domain declared a resource",
        happen: |state| {
            let table = ResourceName::parse("table").assured("the resource is a valid literal");
            state
                .resources
                .ensure_catalog(&tenant(), &table, &EntityLabels::default());
        },
    },
];

#[test]
fn a_move_commits_while_what_it_does_not_use_changes() {
    for event in UNINVOLVED {
        let mut state = cluster([
            relay("events", "node-1", &[]),
            relay("audit", "node-3", &[]),
        ]);
        let events = relay_unit("events");
        let moved = relocation(&state, "events", "node-2");
        (event.happen)(&mut state);
        let before = generation(&state, &events);

        assert_eq!(
            commit(&mut state, &moved),
            ConsensusResponse::Applied,
            "{}",
            event.name
        );

        let record = state
            .schedule
            .unit(&tenant(), &events)
            .verified("the moved unit stays scheduled");
        assert_eq!(record.generation, before.next(), "{}", event.name);
        assert_eq!(record.actual.primary_node, Some(node("node-2")));
    }
}

#[test]
fn a_move_is_refused_once_what_it_read_changed() {
    struct Refusal {
        event: Event,
        conflict: DomainReadConflict,
    }

    let refusals = [
        Refusal {
            event: Event {
                name: "its destination was cordoned",
                happen: |state| cordon(state, "node-2"),
            },
            conflict: DomainReadConflict::Eligibility {
                domain: tenant(),
                node: node("node-2"),
            },
        },
        Refusal {
            event: Event {
                name: "its destination restarted",
                happen: |state| announce(state, "node-2", 2),
            },
            conflict: DomainReadConflict::Eligibility {
                domain: tenant(),
                node: node("node-2"),
            },
        },
        Refusal {
            event: Event {
                name: "its source restarted",
                happen: |state| announce(state, "node-1", 2),
            },
            conflict: DomainReadConflict::Eligibility {
                domain: tenant(),
                node: node("node-1"),
            },
        },
        Refusal {
            event: Event {
                name: "its source's run was lost",
                happen: |state| lose(state, "node-1"),
            },
            conflict: DomainReadConflict::Eligibility {
                domain: tenant(),
                node: node("node-1"),
            },
        },
        Refusal {
            event: Event {
                name: "its replica was cordoned",
                happen: |state| cordon(state, "node-4"),
            },
            conflict: DomainReadConflict::Eligibility {
                domain: tenant(),
                node: node("node-4"),
            },
        },
        Refusal {
            event: Event {
                name: "its destination left the cluster",
                happen: |state| {
                    let left = ["node-1", "node-3", "node-4"];
                    set_membership(state, &left, &left);
                },
            },
            conflict: DomainReadConflict::Membership {
                domain: tenant(),
                node: node("node-2"),
            },
        },
        Refusal {
            event: Event {
                name: "its destination lost its vote",
                happen: |state| {
                    set_membership(state, &["node-1", "node-3", "node-4"], &NODES);
                },
            },
            conflict: DomainReadConflict::Voters {
                domain: tenant(),
                node: node("node-2"),
            },
        },
        Refusal {
            event: Event {
                name: "its unit moved",
                happen: |state| {
                    let moved = relocation(state, "events", "node-3");
                    assert_eq!(commit(state, &moved), ConsensusResponse::Applied);
                },
            },
            conflict: DomainReadConflict::Unit {
                domain: tenant(),
                unit: relay_unit("events"),
            },
        },
        Refusal {
            event: Event {
                name: "its Models changed",
                happen: |state| {
                    let edited = label_edit(state);
                    assert_eq!(commit(state, &edited), ConsensusResponse::Applied);
                },
            },
            conflict: DomainReadConflict::Schedule(tenant()),
        },
        Refusal {
            event: Event {
                name: "its domain was paused",
                happen: |state| {
                    let paused = apply_consensus_command(
                        state,
                        &ConsensusCommand::PauseDomain {
                            domain_id: tenant(),
                            mutation: None,
                        },
                    );
                    assert_eq!(paused.response, ConsensusResponse::Applied);
                },
            },
            conflict: DomainReadConflict::Domain(tenant()),
        },
        Refusal {
            event: Event {
                name: "the cluster parameters changed",
                happen: change_parameters,
            },
            conflict: DomainReadConflict::Parameters(tenant()),
        },
    ];
    for Refusal { event, conflict } in refusals {
        let mut state = cluster([
            relay("events", "node-1", &["node-4"]),
            relay("audit", "node-3", &[]),
        ]);
        let moved = relocation(&state, "events", "node-2");
        (event.happen)(&mut state);
        let before = state.clone();

        let response = commit(&mut state, &moved);

        assert_eq!(read_conflict(&response), &conflict, "{}", event.name);
        assert_eq!(state, before, "{}", event.name);
    }
}

/// Gives the cluster another revision of its parameters, as `ALTER CLUSTER SET` commits one.
fn change_parameters(state: &mut StateMachineData) {
    let record = state
        .parameters
        .as_mut()
        .verified("the test cluster seeded its parameters");
    record.revision = record
        .revision
        .checked_add(1)
        .assured("a test changes the parameters a few times");
    let update =
        ClusterParameterUpdates::try_from(vec![ClusterParameterChange::EntityLabelsMaxCount(7)])
            .assured("the update names one declared parameter");
    record.values = record
        .values
        .changed(&update)
        .assured("the count is within the declared range");
}

#[test]
fn a_model_change_is_refused_once_the_resources_it_read_changed() {
    let mut state = cluster([relay("events", "node-1", &[])]);
    let edited = label_edit(&state);
    let table = ResourceName::parse("table").assured("the resource is a valid literal");
    state
        .resources
        .ensure_catalog(&tenant(), &table, &EntityLabels::default());

    let response = commit(&mut state, &edited);

    assert_eq!(
        read_conflict(&response),
        &DomainReadConflict::Resources(tenant())
    );
}

#[test]
fn two_changes_of_different_units_commit_from_one_capture() {
    let mut state = cluster([
        relay("events", "node-1", &[]),
        relay("audit", "node-3", &[]),
    ]);
    let events = relocation(&state, "events", "node-2");
    let audit = relocation(&state, "audit", "node-4");

    assert_eq!(commit(&mut state, &events), ConsensusResponse::Applied);
    assert_eq!(commit(&mut state, &audit), ConsensusResponse::Applied);

    let placement = inputs(&state);
    let placement = placement
        .placement()
        .verified("the test domain is scheduled");
    for (unit, owner) in [("events", "node-2"), ("audit", "node-4")] {
        assert_eq!(
            placement.group_primary(&PlacementGroup {
                members: vec![relay_unit(unit)],
            }),
            Some(&node(owner))
        );
    }
}

#[test]
fn a_label_edit_writes_the_models_and_no_unit() {
    let mut state = cluster([
        relay("events", "node-1", &["node-4"]),
        relay("audit", "node-3", &[]),
    ]);
    let before = state.clone();
    let edited = label_edit(&state);
    assert!(edited.writes.units.is_empty());
    assert!(edited.reads.nodes().next().is_none());
    // No node the domain runs on has to be there for an edit that moves nothing.
    for member in NODES {
        lose(&mut state, member);
    }

    assert_eq!(commit(&mut state, &edited), ConsensusResponse::Applied);

    for unit in ["events", "audit"] {
        let unit = relay_unit(unit);
        assert_eq!(
            state.schedule.unit(&tenant(), &unit),
            before.schedule.unit(&tenant(), &unit)
        );
    }
    let models = |state: &StateMachineData| {
        state
            .schedule
            .models_generation(&tenant())
            .verified("the test domain has Models")
    };
    assert_eq!(models(&state), models(&before).next());
}

#[test]
fn the_committed_models_are_the_schedule_models_and_none_without_a_schedule() {
    let state = cluster([
        relay("events", "node-1", &[]),
        relay("audit", "node-3", &[]),
    ]);

    let committed = inputs(&state).committed_models();

    assert_eq!(committed.len(), 2);
    assert_eq!(
        committed,
        scheduled([
            relay("events", "node-1", &[]),
            relay("audit", "node-3", &[])
        ])
        .schedule
        .models(),
        "a scheduled domain's committed Models are its schedule's"
    );
    let unscheduled = StateMachineData::default().domain_planning_inputs(&tenant());
    assert!(
        unscheduled.committed_models().is_empty(),
        "a domain without a committed schedule has no committed Models"
    );
}

#[test]
fn a_move_of_a_hard_group_reads_every_member() {
    let mut state = cluster([
        relay("events", "node-1", &[]),
        relay("audit", "node-1", &[]),
        relay("alone", "node-3", &[]),
    ]);
    let mut grouped = inputs(&state)
        .scheduled()
        .verified("the test domain is scheduled")
        .clone();
    grouped.schedule.placement_groups.push(PlacementGroup {
        members: vec![relay_unit("events"), relay_unit("audit")],
    });
    state.schedule_domain(&tenant(), Some(&grouped));

    let moved = relocation(&state, "events", "node-2");
    let other = relocation(&state, "audit", "node-3");
    assert_eq!(commit(&mut state, &other), ConsensusResponse::Applied);

    let response = commit(&mut state, &moved);
    assert_eq!(
        read_conflict(&response),
        &DomainReadConflict::Unit {
            domain: tenant(),
            unit: relay_unit("audit"),
        }
    );
}

#[test]
fn a_move_of_one_instance_reads_every_instance_of_its_ingestor() {
    let mut state = cluster([instanced_ingestor("intake", &["node-1", "node-2"])]);
    let ingestor = NodeRef::new(
        ModelKind::Ingestor,
        ModelName::parse("intake").assured("the test ingestor is a valid literal"),
    );
    let first = NodeUnitRef::new(ingestor.clone(), Unit::FIRST_INSTANCE);
    let second = NodeUnitRef::new(
        ingestor,
        Unit::try_instance(1).assured("a small instance index fits its unit"),
    );
    let captured = inputs(&state);
    let moved = |unit: &NodeUnitRef, owner: &str| {
        let mut after = captured
            .scheduled()
            .verified("the test domain is scheduled")
            .clone();
        let placed = after
            .placement
            .unit_mut(unit)
            .verified("the test ingestor runs this instance");
        placed.primary_node = Some(node(owner));
        placed.assigned_nodes = vec![node(owner)];
        captured.placement_change(Some(&after))
    };
    let first_moved = moved(&first, "node-3");
    let second_moved = moved(&second, "node-4");
    assert_eq!(
        commit(&mut state, &second_moved),
        ConsensusResponse::Applied
    );

    let response = commit(&mut state, &first_moved);
    assert_eq!(
        read_conflict(&response),
        &DomainReadConflict::Unit {
            domain: tenant(),
            unit: second,
        }
    );
}

#[test]
fn a_unit_that_keeps_its_owner_reads_the_nodes_its_replicas_leave_and_take() {
    let state = cluster([relay("events", "node-1", &["node-2", "node-3"])]);
    let captured = inputs(&state);
    let mut after = captured
        .scheduled()
        .verified("the test domain is scheduled")
        .clone();
    after
        .placement
        .unit_mut(&relay_unit("events"))
        .verified("the test domain schedules this relay")
        .assigned_nodes = vec![node("node-1"), node("node-3"), node("node-4")];

    let change = captured.placement_change(Some(&after));

    assert_eq!(
        change.reads.nodes().collect::<Vec<_>>(),
        [&node("node-2"), &node("node-4")],
        "node-1 keeps the unit and node-3 its replica"
    );
}

#[test]
fn a_listener_that_leaves_a_node_reads_that_node_alone() {
    let mut state = cluster([listener("intake", &["node-1", "node-2", "node-3"])]);
    let captured = inputs(&state);
    let ingestor = NodeRef::new(
        ModelKind::Ingestor,
        ModelName::parse("intake").assured("the test ingestor is a valid literal"),
    );
    let mut after = captured
        .scheduled()
        .verified("the test domain is scheduled")
        .clone();
    let placed = after
        .placement
        .unit_mut(&NodeUnitRef::new(ingestor, Unit::SINGLE))
        .verified("the test domain schedules this listener");
    placed.primary_node = Some(node("node-2"));
    placed.assigned_nodes = vec![node("node-2"), node("node-3")];

    let change = captured.placement_change(Some(&after));

    assert_eq!(
        change.reads.nodes().collect::<Vec<_>>(),
        [&node("node-1")],
        "the listener hands nothing to the nodes it stays on"
    );
    announce(&mut state, "node-3", 2);
    cordon(&mut state, "node-2");
    assert_eq!(commit(&mut state, &change), ConsensusResponse::Applied);
}

#[test]
fn another_guest_state_lifetime_reads_the_unit_and_no_node() {
    let mut state = cluster([
        relay("events", "node-1", &[]),
        relay("audit", "node-3", &[]),
    ]);
    let captured = inputs(&state);
    let mut after = captured
        .scheduled()
        .verified("the test domain is scheduled")
        .clone();
    after
        .placement
        .unit_mut(&relay_unit("events"))
        .verified("the test domain schedules this relay")
        .ownership_transition = Some(recorded_transition());
    let recorded = captured.guest_state_change(&after);
    cordon(&mut state, "node-1");
    announce(&mut state, "node-1", 2);
    let moved = relocation(&state, "audit", "node-2");
    assert_eq!(commit(&mut state, &moved), ConsensusResponse::Applied);

    assert_eq!(commit(&mut state, &recorded), ConsensusResponse::Applied);

    let repeated = commit(&mut state, &recorded);
    assert_eq!(
        read_conflict(&repeated),
        &DomainReadConflict::Unit {
            domain: tenant(),
            unit: relay_unit("events"),
        }
    );
}

/// An ownership move of a unit that stays where it is, as a unit record keeps it.
fn recorded_transition() -> OwnershipTransition {
    OwnershipTransition {
        id: "recorded".to_owned(),
        source: node("node-1"),
        destination: node("node-1"),
        state_recovery: nervix_models::OwnershipStateRecoveryOutcome::Complete,
        resets: Vec::new(),
    }
}

#[test]
fn a_change_answered_by_owners_reads_the_runs_that_answered() {
    let mut state = cluster([
        relay("events", "node-1", &[]),
        relay("audit", "node-3", &[]),
    ]);
    let captured = inputs(&state);
    let after = captured
        .scheduled()
        .verified("the test domain is scheduled")
        .clone()
        .with_partition_epochs(BTreeMap::new());
    let planned = captured.placement_change(Some(&after));
    let answered = captured.depending_on(planned, &captured.answered_by([relay_unit("audit")]));
    let mut uninvolved = state.clone();
    announce(&mut uninvolved, "node-1", 2);
    // A cordon of a node whose run answered leaves the answer as good as it was.
    cordon(&mut uninvolved, "node-3");
    assert_eq!(
        commit(&mut uninvolved, &answered),
        ConsensusResponse::Applied
    );

    announce(&mut state, "node-3", 2);
    let response = commit(&mut state, &answered);
    assert_eq!(
        read_conflict(&response),
        &DomainReadConflict::Run {
            domain: tenant(),
            node: node("node-3"),
        }
    );
}

#[test]
fn answers_read_alike_until_their_units_or_the_runs_that_gave_them_change() {
    let state = cluster([
        relay("events", "node-1", &[]),
        relay("audit", "node-3", &[]),
    ]);
    let asked = inputs(&state);
    let answered = asked.answered_by([relay_unit("audit")]);

    // Another node's new run, a cordon of the node that answered and a move of another unit leave
    // the answers as good as they were.
    let mut uninvolved = state.clone();
    announce(&mut uninvolved, "node-1", 2);
    cordon(&mut uninvolved, "node-3");
    let moved = relocation(&uninvolved, "events", "node-2");
    assert_eq!(commit(&mut uninvolved, &moved), ConsensusResponse::Applied);
    assert!(inputs(&uninvolved).reads_alike(&asked, &answered));

    // A new run of the node that answered ends them.
    let mut restarted = state.clone();
    announce(&mut restarted, "node-3", 2);
    assert!(!inputs(&restarted).reads_alike(&asked, &answered));

    // So does a move of a unit they answered for.
    let mut relocated = state;
    let moved = relocation(&relocated, "audit", "node-2");
    assert_eq!(commit(&mut relocated, &moved), ConsensusResponse::Applied);
    assert!(!inputs(&relocated).reads_alike(&asked, &answered));
}

/// The change that gives the relay `raw` a larger buffer and leaves every unit where it is, planned
/// from `state`.
fn larger_buffer(state: &StateMachineData, raw: &str) -> DomainChange {
    let inputs = inputs(state);
    let mut after = inputs
        .scheduled()
        .verified("the test domain is scheduled")
        .clone();
    let scheduled = after
        .schedule
        .nodes
        .get_mut(&relay_unit(raw).node)
        .verified("the test domain schedules this relay");
    let Model::Relay(relay) = scheduled.config.as_mut() else {
        unreachable!("the test domain schedules relays alone")
    };
    relay.buffer = relay
        .buffer
        .checked_add(1)
        .assured("the test relays have small buffers");
    inputs.model_change(Some(&after))
}

/// The change that moves the relay `raw` onto `owner`, replicated to `replica`.
fn replicated_move(
    state: &StateMachineData,
    raw: &str,
    owner: &str,
    replica: &str,
) -> DomainChange {
    let captured = inputs(state);
    let mut after = captured
        .scheduled()
        .verified("the test domain is scheduled")
        .clone();
    let moved = relay_unit(raw);
    let placed = after
        .placement
        .unit_mut(&moved)
        .verified("the test domain schedules this relay");
    placed.primary_node = Some(node(owner));
    placed.assigned_nodes = vec![node(owner), node(replica)];
    captured.placement_change(Some(&after))
}

#[test]
fn a_decision_that_would_use_another_node_than_planned_is_refused() {
    let state = cluster([relay("events", "node-1", &[])]);
    let planned = relocation(&state, "events", "node-2").reads;
    let onto_another = relocation(&state, "events", "node-4").reads;
    let with_replica = replicated_move(&state, "events", "node-2", "node-3").reads;
    for (current, node_used_by_one_side) in [(onto_another, "node-2"), (with_replica, "node-3")] {
        let refused = validate_same_reads(std::slice::from_ref(&planned), &[current])
            .expect_err("the two decisions use different nodes");
        assert_eq!(
            refused.current_context(),
            &DomainReadConflict::Eligibility {
                domain: tenant(),
                node: node(node_used_by_one_side),
            }
        );
    }
    validate_same_reads(
        std::slice::from_ref(&planned),
        std::slice::from_ref(&planned),
    )
    .assured("one decision reads the same inputs twice from one state");
}

#[test]
fn a_change_of_the_models_reads_the_units_of_the_nodes_it_defines_otherwise() {
    let state = cluster([
        relay("events", "node-1", &[]),
        relay("audit", "node-3", &[]),
    ]);
    let altered = larger_buffer(&state, "events");
    assert!(altered.writes.units.is_empty());

    let mut uninvolved = state.clone();
    let moved = relocation(&uninvolved, "audit", "node-4");
    assert_eq!(commit(&mut uninvolved, &moved), ConsensusResponse::Applied);
    assert_eq!(
        commit(&mut uninvolved, &altered),
        ConsensusResponse::Applied
    );

    let mut involved = state;
    let moved = relocation(&involved, "events", "node-2");
    assert_eq!(commit(&mut involved, &moved), ConsensusResponse::Applied);
    let response = commit(&mut involved, &altered);
    assert_eq!(
        read_conflict(&response),
        &DomainReadConflict::Unit {
            domain: tenant(),
            unit: relay_unit("events"),
        },
        "a definition never commits behind a move it did not plan for"
    );
}

#[test]
fn a_change_of_the_models_reads_every_member_of_a_hard_group_it_forms() {
    let state = cluster([
        relay("events", "node-1", &[]),
        relay("audit", "node-1", &[]),
        relay("alone", "node-3", &[]),
    ]);
    let captured = inputs(&state);
    let mut after = captured
        .scheduled()
        .verified("the test domain is scheduled")
        .clone();
    after.schedule.placement_groups.push(PlacementGroup {
        members: vec![relay_unit("events"), relay_unit("audit")],
    });
    let grouped = captured.model_change(Some(&after));
    assert!(grouped.writes.units.is_empty());

    let mut uninvolved = state.clone();
    let moved = relocation(&uninvolved, "alone", "node-4");
    assert_eq!(commit(&mut uninvolved, &moved), ConsensusResponse::Applied);
    assert_eq!(
        commit(&mut uninvolved, &grouped),
        ConsensusResponse::Applied
    );
    assert!(
        label_edit(&uninvolved).reads.units.is_empty(),
        "an edit that keeps the group reads none of its members"
    );

    let mut involved = state;
    let moved = relocation(&involved, "audit", "node-2");
    assert_eq!(commit(&mut involved, &moved), ConsensusResponse::Applied);
    let response = commit(&mut involved, &grouped);
    assert_eq!(
        read_conflict(&response),
        &DomainReadConflict::Unit {
            domain: tenant(),
            unit: relay_unit("audit"),
        }
    );
}

#[test]
fn a_change_judged_beside_a_unit_is_refused_once_that_unit_moved() {
    let mut state = cluster([
        relay("events", "node-1", &[]),
        relay("audit", "node-3", &[]),
    ]);
    let planned = relocation(&state, "events", "node-2");
    let judged = ChangeDependencies {
        units: BTreeSet::from([relay_unit("audit")]),
        runs: BTreeSet::new(),
    };
    let dependent = inputs(&state).depending_on(planned, &judged);
    let moved = relocation(&state, "audit", "node-4");
    assert_eq!(commit(&mut state, &moved), ConsensusResponse::Applied);

    let response = commit(&mut state, &dependent);

    assert_eq!(
        read_conflict(&response),
        &DomainReadConflict::Unit {
            domain: tenant(),
            unit: relay_unit("audit"),
        }
    );
}

#[test]
fn a_change_is_refused_once_a_run_it_counts_on_ended() {
    let state = cluster([
        relay("events", "node-1", &[]),
        relay("audit", "node-3", &[]),
    ]);
    let counted = ChangeDependencies {
        units: BTreeSet::new(),
        runs: BTreeSet::from([node("node-2"), node("node-4")]),
    };
    let planned = relocation(&state, "events", "node-2");
    let dependent = inputs(&state).depending_on(planned, &counted);
    assert_eq!(
        dependent.reads.runs().collect::<Vec<_>>(),
        [&node("node-4")],
        "a node the change uses is read whole"
    );
    assert!(
        dependent
            .reads
            .counted_nodes()
            .counts_run_of(&node("node-4"))
    );
    assert!(!dependent.reads.counted_nodes().uses(&node("node-4")));

    let kept = [
        Event {
            name: "the node was cordoned",
            happen: |state| cordon(state, "node-4"),
        },
        Event {
            name: "the run announced another record",
            happen: |state| {
                let record = state
                    .node_records
                    .get_mut(&node("node-4"))
                    .verified("every test node announced its record");
                record.revision = record
                    .revision
                    .checked_add(1)
                    .assured("a test announces few records");
            },
        },
        Event {
            name: "the node lost its vote",
            happen: |state| set_membership(state, &["node-1", "node-2", "node-3"], &NODES),
        },
    ];
    for event in kept {
        let mut state = state.clone();
        (event.happen)(&mut state);
        assert_eq!(
            commit(&mut state, &dependent),
            ConsensusResponse::Applied,
            "{}",
            event.name
        );
    }
    let ended = [
        Event {
            name: "the node restarted",
            happen: |state| announce(state, "node-4", 2),
        },
        Event {
            name: "the run was lost",
            happen: |state| lose(state, "node-4"),
        },
        Event {
            name: "the node left",
            happen: |state| {
                let left = ["node-1", "node-2", "node-3"];
                set_membership(state, &left, &left);
            },
        },
    ];
    for event in ended {
        let mut state = state.clone();
        (event.happen)(&mut state);
        let before = state.clone();
        let response = commit(&mut state, &dependent);
        assert_eq!(
            read_conflict(&response),
            &DomainReadConflict::Run {
                domain: tenant(),
                node: node("node-4"),
            },
            "{}",
            event.name
        );
        assert_eq!(state, before, "{}", event.name);
    }
}

#[test]
fn a_gate_participant_recorded_lost_accepts_the_lost_run_and_still_refuses_its_return() {
    let state = cluster([relay("events", "node-1", &[])]);
    let inputs = state.domain_planning_inputs(&tenant());
    let moved = scheduled([relay("events", "node-2", &[])]);
    let dependencies = ChangeDependencies {
        runs: BTreeSet::from([node("node-4")]),
        ..ChangeDependencies::default()
    };
    let mut dependent = inputs.depending_on(inputs.placement_change(Some(&moved)), &dependencies);
    dependent.reads.record_run_lost(&node("node-4"));

    // While node-4's recorded run stays lost, the switch commits.
    let mut lost_state = state.clone();
    lose(&mut lost_state, "node-4");
    assert_eq!(
        commit(&mut lost_state, &dependent),
        ConsensusResponse::Applied,
        "a gate participant recorded lost before holding the gate lets the switch commit"
    );

    // If node-4's loss is withdrawn, or node-4 restarts, or node-4 leaves membership, the switch
    // is still refused because node-4 never held the gate.
    let refused = [
        Event {
            name: "the loss was withdrawn",
            happen: |_| {},
        },
        Event {
            name: "the node restarted",
            happen: |state| announce(state, "node-4", 2),
        },
        Event {
            name: "the node left",
            happen: |state| {
                let left = ["node-1", "node-2", "node-3"];
                set_membership(state, &left, &left);
            },
        },
    ];
    for event in refused {
        let mut state = state.clone();
        (event.happen)(&mut state);
        let before = state.clone();
        let response = commit(&mut state, &dependent);
        assert_eq!(
            read_conflict(&response),
            &DomainReadConflict::Run {
                domain: tenant(),
                node: node("node-4"),
            },
            "{}",
            event.name
        );
        assert_eq!(state, before, "{}", event.name);
    }
}

#[test]
fn a_reset_reads_every_unit_of_the_nodes_it_resets() {
    let state = cluster([
        relay("events", "node-1", &[]),
        instanced_ingestor("intake", &["node-1", "node-2"]),
    ]);
    let ingestor = NodeRef::new(
        ModelKind::Ingestor,
        ModelName::parse("intake").assured("the test ingestor is a valid literal"),
    );
    let first = NodeUnitRef::new(ingestor.clone(), Unit::FIRST_INSTANCE);
    let second = NodeUnitRef::new(
        ingestor,
        Unit::try_instance(1).assured("a small instance index fits its unit"),
    );

    let reads = inputs(&state).reset_reads(std::slice::from_ref(&first));

    assert_eq!(
        reads.units.into_keys().collect::<Vec<_>>(),
        [first, second],
        "whether a reset may begin depends on every unit of its node"
    );
}

#[test]
fn a_start_reads_every_unit_and_the_nodes_that_keep_them() {
    let state = cluster([
        relay("events", "node-1", &["node-4"]),
        relay("audit", "node-2", &[]),
    ]);
    let reads = inputs(&state).start_reads(None);

    let refused = |happen: fn(&mut StateMachineData)| {
        let mut state = state.clone();
        happen(&mut state);
        match state.validate_domain_reads(&reads) {
            Ok(()) => None,
            Err(conflict) => Some(conflict.current_context().clone()),
        }
    };

    assert_eq!(refused(|state| cordon(state, "node-3")), None);
    assert_eq!(refused(|state| announce(state, "node-3", 2)), None);
    for involved in ["node-1", "node-2", "node-4"] {
        let mut state = state.clone();
        announce(&mut state, involved, 2);
        let conflict = state
            .validate_domain_reads(&reads)
            .expect_err("the start reads every node that keeps a unit");
        assert_eq!(
            conflict.current_context(),
            &DomainReadConflict::Eligibility {
                domain: tenant(),
                node: node(involved),
            }
        );
    }
    assert_eq!(
        refused(|state| {
            let moved = relocation(state, "audit", "node-3");
            assert_eq!(commit(state, &moved), ConsensusResponse::Applied);
        }),
        Some(DomainReadConflict::Unit {
            domain: tenant(),
            unit: relay_unit("audit"),
        })
    );
}

#[test]
fn a_change_that_writes_a_unit_it_did_not_read_is_refused() {
    let mut state = cluster([
        relay("events", "node-1", &[]),
        relay("audit", "node-3", &[]),
    ]);
    let mut moved = relocation(&state, "events", "node-2");
    let unread = relocation(&state, "audit", "node-4");
    moved.writes.units.extend(unread.writes.units);
    let before = state.clone();

    let response = commit(&mut state, &moved);

    assert_eq!(
        read_conflict(&response),
        &DomainReadConflict::Unit {
            domain: tenant(),
            unit: relay_unit("audit"),
        }
    );
    assert_eq!(state, before);
}

#[test]
fn writes_no_plan_could_make_are_refused_whole() {
    let mut state = cluster([relay("events", "node-1", &[])]);
    let before = state.clone();
    let captured = inputs(&state);
    let placed = captured
        .placement()
        .and_then(|placement| placement.unit(&relay_unit("events")))
        .verified("the test domain schedules this relay")
        .clone();

    let unscheduled = DomainChange {
        reads: captured.planning_reads(),
        writes: DomainWrites {
            models: ModelsWrite::Keep,
            units: BTreeMap::from([(relay_unit("missing"), UnitWrite::Place(Box::new(placed)))]),
            moves: BTreeMap::new(),
        },
    };
    let ConsensusResponse::Conflict(ConsensusConflict::DomainWrites { cause }) =
        commit(&mut state, &unscheduled)
    else {
        panic!("a unit of a node the Models do not schedule cannot be placed");
    };
    assert_eq!(
        cause,
        DomainWriteError::UnscheduledNode {
            domain: tenant(),
            node: relay_unit("missing").node,
        }
    );

    let another = DomainName::parse("another").assured("the test domain is a valid literal");
    let foreign = ScheduledDomain::new(another.clone(), [], Vec::new());
    let misplaced = DomainChange {
        reads: captured.planning_reads(),
        writes: DomainWrites {
            models: ModelsWrite::Replace(Box::new(foreign.schedule)),
            units: BTreeMap::new(),
            moves: BTreeMap::new(),
        },
    };
    let ConsensusResponse::Conflict(ConsensusConflict::DomainWrites { cause }) =
        commit(&mut state, &misplaced)
    else {
        panic!("a change of one domain cannot write another's Models");
    };
    assert_eq!(
        cause,
        DomainWriteError::AnotherDomain {
            domain: tenant(),
            written: another,
        }
    );

    let abandoned = DomainChange {
        reads: captured.planning_reads(),
        writes: DomainWrites {
            models: ModelsWrite::Clear,
            units: BTreeMap::new(),
            moves: BTreeMap::new(),
        },
    };
    let ConsensusResponse::Conflict(ConsensusConflict::DomainWrites { .. }) =
        commit(&mut state, &abandoned)
    else {
        panic!("Models cannot go while a unit they schedule stays");
    };
    assert_eq!(state, before);
}

#[test]
fn a_cleared_domain_keeps_counting_the_writes_of_its_models() {
    let mut state = cluster([relay("events", "node-1", &[])]);
    let moved = relocation(&state, "events", "node-2");
    let created = scheduled([relay("events", "node-1", &[])]);

    state.schedule_domain(&tenant(), None);
    assert!(state.schedule.scheduled(&tenant()).is_none());
    state.schedule_domain(&tenant(), Some(&created));

    assert_eq!(
        generation(&state, &relay_unit("events")),
        RecordGeneration::new(NonZeroU64::MIN),
        "a unit scheduled anew is a new record"
    );
    let response = commit(&mut state, &moved);
    assert_eq!(
        read_conflict(&response),
        &DomainReadConflict::Schedule(tenant()),
        "a plan of the dropped Models never applies to the Models that replaced them"
    );
}

#[test]
fn a_committed_change_is_the_change_its_writes_describe() {
    let mut state = cluster([
        relay("events", "node-1", &[]),
        relay("audit", "node-3", &[]),
    ]);
    let captured = inputs(&state);
    let mut after = captured
        .scheduled()
        .verified("the test domain is scheduled")
        .clone();
    after = ScheduledDomain::new(
        tenant(),
        [
            relay("events", "node-2", &["node-1"]),
            relay("alerts", "node-4", &[]),
        ],
        after.schedule.placement_groups,
    );
    let change = captured.model_change(Some(&after));
    assert_eq!(
        change.writes.units.keys().cloned().collect::<BTreeSet<_>>(),
        BTreeSet::from([
            relay_unit("events"),
            relay_unit("audit"),
            relay_unit("alerts"),
        ])
    );
    let expected = captured.clone().after_writes(&change.writes);
    let preceding = DomainWrites::between(None, captured.scheduled());

    assert_eq!(commit(&mut state, &change), ConsensusResponse::Applied);

    assert_eq!(state.schedule.scheduled(&tenant()), Some(after));
    assert_eq!(
        inputs(&state),
        expected,
        "a plan of several steps reads what its earlier steps will have written"
    );

    let rollback = inputs(&state).rollback(&preceding);
    assert_eq!(commit(&mut state, &rollback), ConsensusResponse::Applied);
    assert_eq!(
        state.schedule.scheduled(&tenant()).as_ref(),
        captured.scheduled()
    );
}

#[test]
fn a_rollback_puts_back_the_schedule_its_step_found_with_what_was_derived_from_the_step() {
    let mut state = cluster([
        relay("events", "node-1", &[]),
        relay("audit", "node-3", &[]),
    ]);
    let captured = inputs(&state);
    let preceding = DomainWrites::between(None, captured.scheduled());
    let after = ScheduledDomain::new(
        tenant(),
        [
            relay("events", "node-2", &[]),
            instanced_ingestor("intake", &["node-1"]),
        ],
        Vec::new(),
    );
    let step = captured.model_change(Some(&after));
    assert_eq!(commit(&mut state, &step), ConsensusResponse::Applied);
    // An observation deals the ingestor the step created into one more instance.
    let observed = inputs(&state);
    let mut derived = after.clone();
    derived.placement.place(
        NodeRef::new(
            ModelKind::Ingestor,
            ModelName::parse("intake").assured("the test ingestor is a valid literal"),
        ),
        instanced_ingestor("intake", &["node-1", "node-4"]).placement,
    );
    derived
        .schedule
        .partition_topology
        .sources
        .insert(source("intake"), observation(2));
    let derived = observed.placement_change(Some(&derived));
    assert_eq!(commit(&mut state, &derived), ConsensusResponse::Applied);

    let rollback = inputs(&state).rollback(&preceding);
    assert_eq!(commit(&mut state, &rollback), ConsensusResponse::Applied);

    assert_eq!(
        state.schedule.scheduled(&tenant()).as_ref(),
        captured.scheduled(),
        "no unit of the ingestor is left without its Model"
    );
}

/// The ingestor `raw` as a source of external partitions.
fn source(raw: &str) -> IngestorName {
    IngestorName::parse(raw).assured("the test ingestor is an identifier-shaped literal")
}

/// The observation numbered `epoch` of a source whose external object is missing.
fn observation(epoch: u64) -> SourcePartitionObservation {
    SourcePartitionObservation {
        configuration: PartitionSourceFingerprint::from_digest([1; 32]),
        partitions: None,
        epoch,
    }
}

#[test]
fn an_observation_of_a_source_reads_the_units_of_the_ingestor_that_reads_it() {
    let state = cluster([
        relay("events", "node-1", &[]),
        instanced_ingestor("intake", &["node-1", "node-2"]),
    ]);
    let captured = inputs(&state);
    let mut after = captured
        .scheduled()
        .verified("the test domain is scheduled")
        .clone();
    after
        .schedule
        .partition_topology
        .sources
        .insert(source("intake"), observation(1));

    let observed = captured.placement_change(Some(&after));

    assert!(observed.writes.units.is_empty());
    let mut read = Vec::new();
    for unit in observed.reads.units.keys() {
        read.push(unit.node.identifier.as_str().to_owned());
    }
    assert_eq!(
        read,
        ["intake", "intake"],
        "what its units deal among themselves never changes behind a move of one of them"
    );
}

/// The leadership of `node-1` in term `term`, which runs every move of these tests.
fn leading(term: u64) -> crate::LeaderTenure {
    crate::LeaderTenure {
        leader_id: node("node-1"),
        term,
    }
}

/// The part the relay `raw` takes in move `id` from `source` to `destination`, asked for by
/// `origin`.
fn relay_move(
    id: nervix_models::MoveId,
    source: &str,
    destination: &str,
    origin: Option<nervix_models::CommandExecutionReference>,
) -> nervix_models::UnitMove {
    let run = |raw: &str| nervix_models::NodeRun {
        node: node(raw),
        incarnation: ClusterNodeIncarnation::new(1),
    };
    nervix_models::UnitMove {
        id,
        kind: nervix_models::MoveKind::Planned,
        source: run(source),
        destination: Some(run(destination)),
        planned_against: None,
        origin,
    }
}

/// The begin of `unit_move` on the relay `raw`, read from `state`.
fn begin_move(
    state: &StateMachineData,
    raw: &str,
    unit_move: &nervix_models::UnitMove,
) -> DomainChange {
    inputs(state).move_step_change(DomainWrites {
        models: ModelsWrite::Keep,
        units: BTreeMap::new(),
        moves: BTreeMap::from([(
            relay_unit(raw),
            nervix_models::MoveWrite::Begin(Box::new(unit_move.clone())),
        )]),
    })
}

/// The switch of `unit_move` on the relay `raw` to its destination, read from `state`.
fn switch_move(
    state: &StateMachineData,
    raw: &str,
    unit_move: &nervix_models::UnitMove,
) -> DomainChange {
    let destination = unit_move
        .destination
        .as_ref()
        .verified("the test moves name their destination")
        .node
        .clone();
    let mut change = relocation(state, raw, destination.as_str());
    // A relay already on the destination is placed there again, so the switch is still written.
    let mut placed = inputs(state)
        .placement()
        .and_then(|placement| placement.unit(&relay_unit(raw)))
        .verified("the test domain schedules this relay")
        .clone();
    placed.primary_node = Some(destination.clone());
    placed.assigned_nodes = vec![destination.clone()];
    placed.ownership_transition = Some(OwnershipTransition {
        id: unit_move.id.transition_id(),
        source: unit_move.source.node.clone(),
        destination,
        state_recovery: nervix_models::OwnershipStateRecoveryOutcome::Complete,
        resets: Vec::new(),
    });
    change
        .writes
        .units
        .insert(relay_unit(raw), UnitWrite::Place(Box::new(placed)));
    change.writes.moves.insert(
        relay_unit(raw),
        nervix_models::MoveWrite::Switch(Box::new(unit_move.clone())),
    );
    change
}

/// The end of move `id` on the relay `raw`, decided while it was in phase `from`.
fn end_move(
    state: &StateMachineData,
    raw: &str,
    id: nervix_models::MoveId,
    from: nervix_models::MovePhase,
) -> DomainChange {
    inputs(state).move_step_change(DomainWrites {
        models: ModelsWrite::Keep,
        units: BTreeMap::new(),
        moves: BTreeMap::from([(relay_unit(raw), nervix_models::MoveWrite::End { id, from })]),
    })
}

/// Records `change` as a step of recorded moves the leadership of `tenure` takes, in an entry the
/// leadership of `applied_under` wrote.
fn record_step(
    state: &mut StateMachineData,
    tenure: u64,
    applied_under: u64,
    change: &DomainChange,
) -> ConsensusResponse {
    crate::apply_consensus_command_at(
        state,
        &ConsensusCommand::RecordMoveStep {
            tenure: leading(tenure),
            change: Box::new(change.clone()),
        },
        crate::AppliedEntryContext {
            leader_term: applied_under,
        },
    )
    .response
}

fn recorded_phase(
    state: &StateMachineData,
    raw: &str,
) -> Option<(nervix_models::MoveId, nervix_models::MovePhase)> {
    let record = state.schedule.unit(&tenant(), &relay_unit(raw))?;
    let recorded = record.moving.as_ref()?;
    Some((recorded.unit_move.id, recorded.phase))
}

fn move_id(bits: u128) -> nervix_models::MoveId {
    nervix_models::MoveId::from_u128(bits)
}

#[test]
fn a_recorded_move_begins_switches_and_ends_on_the_record_of_its_unit() {
    let mut state = cluster([
        relay("events", "node-1", &[]),
        relay("audit", "node-2", &[]),
    ]);
    let id = move_id(7);
    let unit_move = relay_move(id, "node-1", "node-3", None);
    let before = generation(&state, &relay_unit("events"));

    let begun = begin_move(&state, "events", &unit_move);
    // The switch is planned with the begin, before the move began, as a requester plans both.
    let switched = switch_move(&state, "events", &unit_move);
    assert_eq!(commit(&mut state, &begun), ConsensusResponse::Applied);
    assert_eq!(
        recorded_phase(&state, "events"),
        Some((id, nervix_models::MovePhase::Preparing))
    );
    let record = state
        .schedule
        .unit(&tenant(), &relay_unit("events"))
        .verified("the moved relay stays scheduled");
    // The begin records the move beside the unit, which stays where it runs under the generation
    // it had, so what was planned against that generation still applies.
    assert_eq!(record.generation, before);
    assert_eq!(record.actual.primary_node, Some(node("node-1")));
    assert!(state.schedule.recorded_moves().contains(id));

    assert_eq!(commit(&mut state, &switched), ConsensusResponse::Applied);
    let record = state
        .schedule
        .unit(&tenant(), &relay_unit("events"))
        .verified("the moved relay stays scheduled");
    // The switch places the unit, which takes the next generation.
    assert_eq!(record.generation, before.next());
    assert_eq!(record.actual.primary_node, Some(node("node-3")));
    assert_eq!(
        recorded_phase(&state, "events"),
        Some((id, nervix_models::MovePhase::Switched))
    );

    let ended = end_move(&state, "events", id, nervix_models::MovePhase::Switched);
    assert_eq!(
        record_step(&mut state, 0, 0, &ended),
        ConsensusResponse::Applied
    );
    assert_eq!(recorded_phase(&state, "events"), None);
    assert!(state.schedule.recorded_moves().is_empty());
    let record = state
        .schedule
        .unit(&tenant(), &relay_unit("events"))
        .verified("the moved relay stays scheduled");
    // The end leaves the unit where the switch placed it, under the generation it had.
    assert_eq!(record.generation, before.next());
    assert_eq!(record.actual.primary_node, Some(node("node-3")));
}

#[test]
fn a_unit_takes_part_in_one_move_at_a_time() {
    let mut state = cluster([
        relay("events", "node-1", &[]),
        relay("audit", "node-2", &[]),
    ]);
    let first = relay_move(move_id(1), "node-1", "node-3", None);
    let begun = begin_move(&state, "events", &first);
    assert_eq!(commit(&mut state, &begun), ConsensusResponse::Applied);

    let second = relay_move(move_id(2), "node-1", "node-4", None);
    let refused = begin_move(&state, "events", &second);
    let ConsensusResponse::Conflict(ConsensusConflict::DomainWrites { cause }) =
        commit(&mut state, &refused)
    else {
        panic!("a move recorded later waits for the earlier one on the same unit to end");
    };
    assert_eq!(
        cause,
        DomainWriteError::MoveAlreadyRecorded {
            domain: tenant(),
            unit: relay_unit("events"),
            recorded: move_id(1),
        }
    );
    assert_eq!(
        recorded_phase(&state, "events"),
        Some((move_id(1), nervix_models::MovePhase::Preparing))
    );
}

#[test]
fn a_switch_needs_its_move_preparing_and_places_the_unit_on_the_move_destination() {
    let mut state = cluster([
        relay("events", "node-1", &[]),
        relay("audit", "node-2", &[]),
    ]);
    let id = move_id(3);
    let unit_move = relay_move(id, "node-1", "node-3", None);

    // A switch of a move that was never begun.
    let unbegun = switch_move(&state, "events", &unit_move);
    let ConsensusResponse::Conflict(ConsensusConflict::DomainWrites { cause }) =
        commit(&mut state, &unbegun)
    else {
        panic!("a switch needs its move recorded");
    };
    assert_eq!(
        cause,
        DomainWriteError::MoveNotPreparing {
            domain: tenant(),
            unit: relay_unit("events"),
            id,
        }
    );

    let begun = begin_move(&state, "events", &unit_move);
    assert_eq!(commit(&mut state, &begun), ConsensusResponse::Applied);
    // A switch that places the unit anywhere but on the move's destination.
    let mut elsewhere = switch_move(&state, "events", &unit_move);
    if let Some(UnitWrite::Place(placed)) = elsewhere.writes.units.get_mut(&relay_unit("events")) {
        placed.primary_node = Some(node("node-4"));
        placed.assigned_nodes = vec![node("node-4")];
    }
    let ConsensusResponse::Conflict(ConsensusConflict::DomainWrites { cause }) =
        commit(&mut state, &elsewhere)
    else {
        panic!("a switch places the unit on the move's destination");
    };
    assert_eq!(
        cause,
        DomainWriteError::SwitchOffDestination {
            domain: tenant(),
            unit: relay_unit("events"),
            id,
        }
    );
    assert_eq!(
        recorded_phase(&state, "events"),
        Some((id, nervix_models::MovePhase::Preparing))
    );
}

#[test]
fn an_end_decided_while_a_move_prepared_never_ends_it_once_it_switched() {
    let mut state = cluster([
        relay("events", "node-1", &[]),
        relay("audit", "node-2", &[]),
    ]);
    let id = move_id(4);
    let unit_move = relay_move(id, "node-1", "node-3", None);
    let begun = begin_move(&state, "events", &unit_move);
    assert_eq!(commit(&mut state, &begun), ConsensusResponse::Applied);
    let switched = switch_move(&state, "events", &unit_move);
    assert_eq!(commit(&mut state, &switched), ConsensusResponse::Applied);

    let stale = end_move(&state, "events", id, nervix_models::MovePhase::Preparing);
    let ConsensusResponse::Conflict(ConsensusConflict::DomainWrites { cause }) =
        record_step(&mut state, 0, 0, &stale)
    else {
        panic!("an end decided while the move prepared does not end it once it switched");
    };
    assert_eq!(
        cause,
        DomainWriteError::MoveNotRecorded {
            domain: tenant(),
            unit: relay_unit("events"),
            id,
            phase: nervix_models::MovePhase::Preparing,
        }
    );
    assert_eq!(
        recorded_phase(&state, "events"),
        Some((id, nervix_models::MovePhase::Switched))
    );
}

#[test]
fn a_move_step_applies_only_under_its_leadership_and_only_ends_or_resets() {
    let mut state = cluster([
        relay("events", "node-1", &[]),
        relay("audit", "node-2", &[]),
    ]);
    let id = move_id(5);
    let unit_move = relay_move(id, "node-1", "node-3", None);
    let begun = begin_move(&state, "events", &unit_move);
    assert_eq!(commit(&mut state, &begun), ConsensusResponse::Applied);

    // An end another leadership wrote does not apply.
    let ended = end_move(&state, "events", id, nervix_models::MovePhase::Preparing);
    let ConsensusResponse::Conflict(_) = record_step(&mut state, 6, 7, &ended) else {
        panic!("a step applies only under the leadership that runs its move");
    };
    assert!(recorded_phase(&state, "events").is_some());

    // A step never switches a move: the requester's own write does.
    let switched = switch_move(&state, "events", &unit_move);
    let ConsensusResponse::Conflict(ConsensusConflict::DomainWrites { cause }) =
        record_step(&mut state, 0, 0, &switched)
    else {
        panic!("a step of a recorded move never switches it");
    };
    assert_eq!(cause, DomainWriteError::NotAMoveStep { domain: tenant() });

    // A step never moves a unit that takes part in no switched move.
    let moved = relocation(&state, "audit", "node-4");
    let ConsensusResponse::Conflict(ConsensusConflict::DomainWrites { cause }) =
        record_step(&mut state, 0, 0, &moved)
    else {
        panic!("a step of a recorded move never places a unit outside a switched move");
    };
    assert_eq!(cause, DomainWriteError::NotAMoveStep { domain: tenant() });

    assert_eq!(
        record_step(&mut state, 7, 7, &ended),
        ConsensusResponse::Applied
    );
    assert_eq!(recorded_phase(&state, "events"), None);
}

#[test]
fn a_move_step_records_an_explicit_reset_of_a_switched_unit_where_its_move_placed_it() {
    let mut state = cluster([
        relay("events", "node-1", &[]),
        relay("audit", "node-2", &[]),
    ]);
    let id = move_id(6);
    let unit_move = relay_move(id, "node-1", "node-3", None);
    let begun = begin_move(&state, "events", &unit_move);
    assert_eq!(commit(&mut state, &begun), ConsensusResponse::Applied);
    let switched = switch_move(&state, "events", &unit_move);
    assert_eq!(commit(&mut state, &switched), ConsensusResponse::Applied);

    let inputs = inputs(&state);
    let mut placed = inputs
        .placement()
        .and_then(|placement| placement.unit(&relay_unit("events")))
        .verified("the moved relay stays scheduled")
        .clone();
    let transition = placed
        .ownership_transition
        .as_mut()
        .verified("the switch wrote the move's transition");
    transition.state_recovery = nervix_models::OwnershipStateRecoveryOutcome::Reset;
    let reset = inputs.move_step_change(DomainWrites {
        models: ModelsWrite::Keep,
        units: BTreeMap::from([(relay_unit("events"), UnitWrite::Place(Box::new(placed)))]),
        moves: BTreeMap::new(),
    });
    assert_eq!(
        record_step(&mut state, 0, 0, &reset),
        ConsensusResponse::Applied
    );
    let record = state
        .schedule
        .unit(&tenant(), &relay_unit("events"))
        .verified("the moved relay stays scheduled");
    assert_eq!(
        record
            .actual
            .ownership_transition
            .as_ref()
            .map(|transition| transition.state_recovery),
        Some(nervix_models::OwnershipStateRecoveryOutcome::Reset)
    );
    assert_eq!(
        recorded_phase(&state, "events"),
        Some((id, nervix_models::MovePhase::Switched))
    );
}

#[test]
fn the_end_of_a_move_leaves_its_outcome_to_the_command_that_asked_for_it() {
    use crate::{CommandExecution, CommandExecutionAdmissionPolicy, CommandExecutionEffect};

    for (switch_first, conclusion) in [
        (true, nervix_models::MoveConclusion::Switched),
        (false, nervix_models::MoveConclusion::NotSwitched),
    ] {
        let mut state = cluster([
            relay("events", "node-1", &[]),
            relay("audit", "node-2", &[]),
        ]);
        let reference =
            nervix_models::CommandExecutionReference::parse("018bcfe5-6800-7000-8000-000000000001")
                .assured("the fixture reference is a valid UUIDv7");
        let admitted_at = Timestamp::from_unix_nanos(1);
        state.command_executions.insert_admitted(
            CommandExecution::applying(
                reference.clone(),
                nervix_models::UserAccountId::FIRST,
                Some(tenant()),
                [0; 32],
                admitted_at,
                CommandExecutionEffect::Statement {
                    source: "RELOCATE RELAY events ONTO NODE node-3;".to_string(),
                    statement: Box::new(nervix_models::Statement::ShowClusterStatus(
                        nervix_models::ShowClusterStatus,
                    )),
                },
            ),
            &CommandExecutionAdmissionPolicy::at(
                admitted_at,
                std::time::Duration::from_secs(60),
                4,
            ),
        );
        let id = move_id(8);
        let unit_move = relay_move(id, "node-1", "node-3", Some(reference.clone()));
        let begun = begin_move(&state, "events", &unit_move);
        assert_eq!(commit(&mut state, &begun), ConsensusResponse::Applied);
        let from = if switch_first {
            let switched = switch_move(&state, "events", &unit_move);
            assert_eq!(commit(&mut state, &switched), ConsensusResponse::Applied);
            nervix_models::MovePhase::Switched
        } else {
            nervix_models::MovePhase::Preparing
        };
        let ended = end_move(&state, "events", id, from);
        assert_eq!(
            record_step(&mut state, 0, 0, &ended),
            ConsensusResponse::Applied
        );
        let owner = if switch_first { "node-3" } else { "node-1" };
        assert_eq!(
            state.command_executions.ended_moves(&reference),
            vec![nervix_models::EndedMove {
                id,
                conclusion,
                units: vec![nervix_models::EndedMoveUnit {
                    unit: relay_unit("events"),
                    node: Some(node(owner)),
                }],
            }]
        );
        // A move ends once: the record no longer holds it, so a second end is refused and the
        // command keeps the one outcome.
        let again = end_move(&state, "events", id, from);
        let ConsensusResponse::Conflict(_) = record_step(&mut state, 0, 0, &again) else {
            panic!("a move ends exactly once");
        };
        assert_eq!(state.command_executions.ended_moves(&reference).len(), 1);
    }
}

/// One thing that can happen to a recorded move of the relay `events`.
#[derive(Debug, Clone, Copy)]
enum MoveOperation {
    /// A requester records a move of the relay onto the node it names.
    Begin(usize),
    /// The requester's write switches the move it recorded.
    Switch,
    /// The executor ends the move, decided while it was in the phase it names.
    End(bool),
    /// Leadership passes to the next term; the old one's steps no longer apply.
    LeaderChange,
}

#[test]
fn bolero_recorded_moves_keep_one_owner_and_end_exactly_once() {
    bolero::check!()
        .with_iterations(128)
        .with_max_len(64)
        .for_each(|bytes: &[u8]| {
            let mut state = cluster([
                relay("events", "node-1", &[]),
                relay("audit", "node-2", &[]),
            ]);
            let mut term = 0_u64;
            let mut next_id = 1_u128;
            // The move a requester began, as the requester knows it.
            let mut begun: Option<nervix_models::UnitMove> = None;
            // The revision whose application began that move, as its record first named it.
            let mut begun_at: Option<u64> = None;
            let mut ended = BTreeSet::new();
            for byte in bytes {
                let operation = match byte % 4 {
                    0 => MoveOperation::Begin(usize::from(byte / 4) % 3),
                    1 => MoveOperation::Switch,
                    2 => MoveOperation::End(byte & 0x10 != 0),
                    _ => MoveOperation::LeaderChange,
                };
                let before = state
                    .schedule
                    .unit(&tenant(), &relay_unit("events"))
                    .verified("the relay stays scheduled")
                    .clone();
                let response = match operation {
                    MoveOperation::Begin(destination) => {
                        let source = before
                            .actual
                            .primary_node
                            .clone()
                            .verified("the relay always has an owner");
                        let destination = ["node-2", "node-3", "node-4"][destination];
                        if source.as_str() == destination {
                            continue;
                        }
                        let unit_move =
                            relay_move(move_id(next_id), source.as_str(), destination, None);
                        next_id = next_id.checked_add(1).verified("a case makes few moves");
                        let change = begin_move(&state, "events", &unit_move);
                        let response = commit(&mut state, &change);
                        if response == ConsensusResponse::Applied {
                            begun = Some(unit_move);
                            begun_at = None;
                        }
                        response
                    }
                    MoveOperation::Switch => {
                        let Some(unit_move) = &begun else {
                            continue;
                        };
                        let change = switch_move(&state, "events", unit_move);
                        commit(&mut state, &change)
                    }
                    MoveOperation::End(switched) => {
                        let Some(unit_move) = &begun else {
                            continue;
                        };
                        let from = if switched {
                            nervix_models::MovePhase::Switched
                        } else {
                            nervix_models::MovePhase::Preparing
                        };
                        let change = end_move(&state, "events", unit_move.id, from);
                        let response = record_step(&mut state, term, term, &change);
                        if response == ConsensusResponse::Applied {
                            // A move ends exactly once.
                            assert!(ended.insert(unit_move.id), "{unit_move:?} ended twice");
                        }
                        response
                    }
                    MoveOperation::LeaderChange => {
                        let previous = term;
                        term = term
                            .checked_add(1)
                            .verified("a case changes leaders few times");
                        // A step the previous leadership sends after the change never applies.
                        if let Some(unit_move) = &begun {
                            let change = end_move(
                                &state,
                                "events",
                                unit_move.id,
                                nervix_models::MovePhase::Preparing,
                            );
                            let stale = record_step(&mut state, previous, term, &change);
                            assert_ne!(stale, ConsensusResponse::Applied);
                        }
                        continue;
                    }
                };
                let after = state
                    .schedule
                    .unit(&tenant(), &relay_unit("events"))
                    .verified("the relay stays scheduled")
                    .clone();
                // The unit always has exactly one owner, which only the switch of its move changes.
                assert!(after.actual.primary_node.is_some());
                if after.actual.primary_node != before.actual.primary_node {
                    assert!(
                        matches!(operation, MoveOperation::Switch)
                            && response == ConsensusResponse::Applied,
                        "{operation:?} moved the relay"
                    );
                    let destination = begun
                        .as_ref()
                        .and_then(|unit_move| unit_move.destination.as_ref())
                        .map(|run| run.node.clone());
                    assert_eq!(after.actual.primary_node, destination);
                }
                // A move is recorded from its begin until its end, never after it.
                if let Some(recorded) = &after.moving {
                    assert!(!ended.contains(&recorded.unit_move.id));
                }
                // A move keeps the revision that began it in either phase, its switch included, so
                // a later run that continues it knows where it began.
                if let Some(recorded) = &after.moving
                    && let Some(unit_move) = &begun
                    && recorded.unit_move.id == unit_move.id
                {
                    match begun_at {
                        Some(first) => assert_eq!(recorded.begun_at, first),
                        None => begun_at = Some(recorded.begun_at),
                    }
                }
                // The index of moving units agrees with every unit's record.
                assert_eq!(
                    state.schedule.recorded_moves(),
                    state.schedule.recorded_moves_of_every_unit()
                );
                if let Some(unit_move) = &begun
                    && ended.contains(&unit_move.id)
                {
                    assert!(after.moving.is_none());
                    begun = None;
                    begun_at = None;
                }
            }
        });
}

#[test]
fn a_change_that_claims_a_hostname_another_domain_serves_is_refused_whole() {
    let mut state = cluster([]);
    let served = models_change(&state, &orders(), [vhost("web", &["shop.example.com"])]);
    assert_eq!(commit(&mut state, &served), ConsensusResponse::Applied);
    let before = state.schedule.clone();
    let claim = models_change(
        &state,
        &tenant(),
        [vhost("edge", &["api.example.com", "SHOP.example.com"])],
    );

    let refused = commit(&mut state, &claim);

    assert_eq!(
        read_conflict(&refused),
        &DomainReadConflict::Hostname {
            domain: tenant(),
            vhost: vhost_name("edge"),
            hostname: "SHOP.example.com".to_string(),
            owner_domain: orders(),
            owner_vhost: vhost_name("web"),
        }
    );
    assert_eq!(state.schedule, before, "a refused claim writes nothing");
}

#[test]
fn a_claim_planned_before_another_domain_took_the_hostname_is_refused_when_it_commits() {
    let mut state = cluster([]);
    let claim = models_change(&state, &tenant(), [vhost("edge", &["shop.example.com"])]);
    let taken = models_change(&state, &orders(), [vhost("web", &["shop.example.com"])]);
    assert_eq!(commit(&mut state, &taken), ConsensusResponse::Applied);

    let refused = commit(&mut state, &claim);

    assert!(matches!(
        read_conflict(&refused),
        DomainReadConflict::Hostname { owner_domain, owner_vhost, .. }
            if owner_domain == &orders() && owner_vhost == &vhost_name("web")
    ));
    state
        .validate_domain_reads(&claim.reads)
        .assured("nothing the claim read of its own domain changed: only the hostname refuses it");
}

#[test]
fn a_hostname_is_claimed_once_the_domain_that_served_it_released_it() {
    let mut state = cluster([]);
    let served = models_change(&state, &orders(), [vhost("web", &["shop.example.com"])]);
    assert_eq!(commit(&mut state, &served), ConsensusResponse::Applied);
    let released = models_change(&state, &orders(), []);
    assert_eq!(commit(&mut state, &released), ConsensusResponse::Applied);

    let claim = models_change(&state, &tenant(), [vhost("edge", &["shop.example.com"])]);

    assert_eq!(commit(&mut state, &claim), ConsensusResponse::Applied);
}

#[test]
fn a_hostname_the_domain_served_before_is_no_claim() {
    let mut state = cluster([vhost("edge", &["shop.example.com"])]);
    // State committed before a hostname belonged to one domain: the other domain serves it too.
    let shared = ScheduledDomain::new(orders(), [vhost("web", &["shop.example.com"])], Vec::new());
    state.schedule = state
        .schedule
        .after(&orders(), &DomainWrites::between(None, Some(&shared)), 1)
        .assured("the other domain's Models are its own");
    let kept = models_change(
        &state,
        &tenant(),
        [
            vhost("edge", &["Shop.Example.com"]),
            vhost("api", &["api.example.com"]),
        ],
    );

    assert_eq!(commit(&mut state, &kept), ConsensusResponse::Applied);
}
