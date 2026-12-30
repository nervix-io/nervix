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
