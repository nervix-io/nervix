//! Tests of what a planned handoff's commit counts on, of the nodes a publication checks for it, of
//! the transitions a planned move's switch writes, of what its destination checks before it
//! prepares the moved state, before it confirms a prepared move and before it activates one, and of
//! which recorded move a command's run continues.
//!
//! Layer: test harness.
//!
//! - **Owns.** Coverage of the runs a handoff's commit counts on, of the nodes a publication checks
//!   for its handoff beforehand, of the transitions that name a handoff's move, of what a failed
//!   schedule write says about the move it commits, of a
//!   destination's refusal to become a new placement destination while its own process incarnation
//!   is terminating, at preparation and at confirmation, of its judging an activation by the
//!   move's record, whichever of its runs prepared the copy, and of a command's later run, which
//!   continues the unswitched move it plans alike and ends the ones it left.
//! - **Depends on.** The ownership handoff control plane and the server test fixture.
//! - **Must not know.** Connector implementations or runtime execution details.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_arbitrary::{Arbitrary, Domain, ModelVariant};
use nervix_client_wire::CommandRequest;
use nervix_consensus::{
    ConsensusConflict, ConsensusError, ConsensusTransactionError, LeadershipObservation,
    TransactionMutationError,
};
use nervix_interconnect::{
    ActivateOwnershipHandoffStateRequest as RemoteActivateOwnershipHandoffStateRequest,
    ConfirmOwnershipHandoffStateRequest as RemoteConfirmOwnershipHandoffStateRequest,
    OwnershipHandoffFailure,
    PrepareOwnershipHandoffStateRequest as RemotePrepareOwnershipHandoffStateRequest,
};
use nervix_models::{
    ClusterNodeIncarnation, ClusterNodeName, CommandExecutionReference, DomainName, DomainWrites,
    ModelKind, ModelName, ModelsWrite, MoveId, MoveKind, MoveStep, MoveWrite, NodeRef, NodeRun,
    NodeSchedule, NodeUnitRef, ScheduledDomain, SchemaFingerprint, Unit, UnitMove,
};
use nervix_recovery::Discarded as _;

use super::{
    super::{
        domain_lifecycle::DomainAlterError,
        session_service::SessionServiceImpl,
        subscription::SessionSubscriptions,
        test_fixtures::{TestService, build_test_service, named, test_execution_reference},
        transaction::TransactionCommitError,
    },
    MoveParts, PlannedMoveCommit, departing_ingestor_units, mark_complete_ownership_transitions,
    new_move_id, planned_handoff_dependencies, planned_ownership_moves,
};
use crate::{registry::PublicationRehearsal, runtime::OwnershipHandoffError};

fn conflict() -> ConsensusError {
    ConsensusError::Conflict(ConsensusConflict::Reason(
        "the planning inputs changed".to_string(),
    ))
}

/// The refusals of a schedule write that the state machine decided, or that Raft gave before its
/// log held the entry.
fn known_refusals() -> Vec<ConsensusError> {
    vec![
        conflict(),
        ConsensusError::LogRetentionSaturated {
            retained: 2,
            cap: 1,
            waited: Duration::from_secs(1),
        },
        ConsensusError::LeadershipLost {
            observed: LeadershipObservation::UnconfirmedLease { term: 3 },
        },
    ]
}

/// The failures of a schedule write whose entry may be in the log.
fn unknown_outcomes() -> Vec<ConsensusError> {
    vec![
        ConsensusError::LeadershipLost {
            observed: LeadershipObservation::NoLeader,
        },
        ConsensusError::LeadershipLost {
            observed: LeadershipObservation::Leader(named("node-2")),
        },
        ConsensusError::RaftWrite,
        ConsensusError::RaftStorage,
        ConsensusError::UnexpectedResponse,
    ]
}

#[test]
fn only_a_write_known_to_be_refused_lets_the_move_s_hold_go_at_once() {
    for refusal in known_refusals() {
        let message = refusal.to_string();
        assert_eq!(
            PlannedMoveCommit::of_failed_write(&Report::new(refusal)),
            PlannedMoveCommit::NotRecorded,
            "{message}"
        );
    }
    for failure in unknown_outcomes() {
        let message = failure.to_string();
        assert_eq!(
            PlannedMoveCommit::of_failed_write(&Report::new(failure)),
            PlannedMoveCommit::MayBeRecorded,
            "{message}"
        );
    }
}

#[test]
fn a_failed_commit_is_judged_by_the_write_beneath_its_report() {
    let context = || DomainAlterError::EntityGate {
        domain: named("default"),
        operation: "ownership handoff",
        reason: "the schedule could not be published".to_string(),
    };
    for refusal in known_refusals() {
        assert_eq!(
            PlannedMoveCommit::of_failed_commit(&Report::new(refusal).change_context(context())),
            PlannedMoveCommit::NotRecorded
        );
    }
    for failure in unknown_outcomes() {
        assert_eq!(
            PlannedMoveCommit::of_failed_commit(&Report::new(failure).change_context(context())),
            PlannedMoveCommit::MayBeRecorded
        );
    }
    assert_eq!(
        PlannedMoveCommit::of_failed_commit(&Report::new(context())),
        PlannedMoveCommit::NotRecorded,
        "a commit that failed before its write proposed nothing"
    );
}

#[test]
fn a_failed_transaction_step_is_judged_by_its_proposal() {
    let of_step = |cause: Report<ConsensusTransactionError>| {
        PlannedMoveCommit::of_failed_transaction_step(
            &cause.change_context(TransactionCommitError::Proposal),
        )
    };
    for refusal in known_refusals() {
        assert_eq!(
            of_step(Report::new(refusal).change_context(ConsensusTransactionError::Consensus)),
            PlannedMoveCommit::NotRecorded
        );
    }
    for failure in unknown_outcomes() {
        assert_eq!(
            of_step(Report::new(failure).change_context(ConsensusTransactionError::Consensus)),
            PlannedMoveCommit::MayBeRecorded
        );
    }
    assert_eq!(
        of_step(Report::new(ConsensusTransactionError::Mutation(
            TransactionMutationError::StepConflict {
                id: "transaction".to_string(),
                reason: "the planning inputs changed".to_string(),
            },
        ))),
        PlannedMoveCommit::NotRecorded,
        "the state machine applied the proposal and refused it"
    );
    assert_eq!(
        of_step(Report::new(ConsensusTransactionError::InvalidResponse)),
        PlannedMoveCommit::MayBeRecorded
    );
}

fn node(raw: &str) -> ClusterNodeName {
    ClusterNodeName::parse(raw).assured("the test node name is valid")
}

/// A domain of one ingestor with one instance on each of `assignments`, whose first node owns it
/// and whose others keep its replicas.
fn instanced_ingestor_domain(assignments: &[&[&str]]) -> ScheduledDomain {
    let model = Arbitrary::new(&[], Domain::Vocabulary)
        .model_of(ModelVariant::Ingestor)
        .try_map_resource_versions(|_, _| Ok::<_, ()>(1_u64))
        .assured("the fixture pins its resources");
    let mut units = Vec::new();
    for index in 0_u64.. {
        if units.len() == assignments.len() {
            break;
        }
        units.push(Unit::try_instance(index).assured("a small instance index fits its unit"));
    }
    let mut ingestor =
        NodeSchedule::new(model, SchemaFingerprint::from_digest([1; 32])).with_units(&units);
    for (unit, assigned) in units.into_iter().zip(assignments) {
        let assigned = assigned.iter().map(|raw| node(raw)).collect::<Vec<_>>();
        ingestor
            .placement
            .place_unit(unit, assigned.first().cloned(), assigned);
    }
    let domain = DomainName::parse("default").assured("the test domain name is valid");
    ScheduledDomain::new(domain, [ingestor], Vec::new())
}

/// A regroup captures the ingestor's state on every former owner and prepares it on the owner and
/// the replicas of each new instance. One that restarts holds none of it any more.
#[test]
fn a_regrouped_ingestor_counts_on_every_node_that_captures_or_prepares_its_state() {
    let current = instanced_ingestor_domain(&[&["node-1", "node-4"]]);
    let planned = instanced_ingestor_domain(&[&["node-1", "node-4"], &["node-2", "node-5"]]);

    let dependencies = planned_handoff_dependencies(Some(&current), Some(&planned));

    assert_eq!(
        dependencies.runs,
        BTreeSet::from(["node-1", "node-2", "node-4", "node-5"].map(node))
    );
    assert!(dependencies.units.is_empty());
    assert!(
        planned_handoff_dependencies(Some(&current), Some(&current))
            .runs
            .is_empty(),
        "a schedule that moves nothing counts on no run"
    );
}

/// A topology publication checks these nodes before it closes a gate. It must name the ones the
/// handoff behind the gate refuses to go on without: no fewer, or the refusal costs a pause, and no
/// more, or a node the handoff does not need holds the publication up.
#[test]
fn a_publication_counts_on_exactly_the_nodes_its_handoff_needs() {
    let regrouped = [
        &["node-1", "node-4"][..],
        &["node-2"],
        &["node-3", "node-5"],
    ];
    for (case, planned) in [
        ("another set of instances", &regrouped[..]),
        (
            "one instance elsewhere",
            &[&["node-1"][..], &["node-3", "node-5"]],
        ),
        ("the same placement", &[&["node-1"][..], &["node-2"]]),
        (
            "a new instance without an owner",
            &[&["node-1"][..], &["node-2"], &[]],
        ),
    ] {
        let current = instanced_ingestor_domain(&[&["node-1"], &["node-2"]]);
        let planned = instanced_ingestor_domain(planned);
        let moves = planned_ownership_moves(Some(&current), Some(&planned));
        let mut needed = BTreeSet::new();
        let mut units = Vec::new();
        for moved in &moves {
            needed.extend(moved.source_nodes().into_iter().cloned());
            needed.extend(moved.preparation_nodes().into_iter().cloned());
            units.push(NodeUnitRef::new(moved.entity.clone(), moved.unit));
        }

        let rehearsal = PublicationRehearsal::of(&current, &planned, None, units);

        assert_eq!(rehearsal.handoff_nodes(), &needed, "{case}");
    }
}

/// The transitions a planned move's switch writes name that move, and nothing else does: a copy a
/// destination prepared activates only through the transition its own move's switch wrote.
#[test]
fn the_transitions_a_planned_move_writes_name_its_move_alone() {
    let current = instanced_ingestor_domain(&[&["node-1"]]);
    let mut committed = instanced_ingestor_domain(&[&["node-2"]]);
    let moved = planned_ownership_moves(Some(&current), Some(&committed))
        .pop()
        .verified("the fixture moves its one instance");
    let moved_unit = NodeUnitRef::new(moved.entity.clone(), moved.unit);
    mark_complete_ownership_transitions(Some(&current), &mut committed, new_move_id());
    let transition = committed
        .placement
        .unit(&moved_unit)
        .and_then(|unit| unit.ownership_transition.as_ref())
        .verified("the planned move records its transition")
        .clone();

    let id = MoveId::of_transition(&transition.id)
        .verified("a planned move's transition is named by its move");
    assert!(id.names(&transition));
    assert_eq!(id.transition_id(), transition.id);

    let another = MoveId::from_u128(id.as_u128().wrapping_add(1));
    assert!(
        !another.names(&transition),
        "another move does not name the transition"
    );
    for spelling in [
        "another-operation".to_string(),
        transition.id.to_uppercase(),
        transition.id.replace('-', ""),
    ] {
        assert_eq!(
            MoveId::of_transition(&spelling),
            None,
            "only the spelling a move writes names it: {spelling}"
        );
    }
}

#[nervix_primitives::test]
async fn a_terminating_destination_refuses_to_prepare_a_planned_handoff() {
    let TestService {
        service,
        registry,
        path,
    } = build_test_service(true).await;
    let local_node = service.inner.consensus.local_node_id().clone();
    let incarnation = service
        .inner
        .cluster
        .local_node_identity()
        .await
        .incarnation();
    let request = RemotePrepareOwnershipHandoffStateRequest {
        step: MoveStep {
            id: MoveId::from_u128(1),
            leader: local_node.clone(),
            term: 1,
            recorded_at: 1,
        },
        source: local_node.clone(),
        destination: local_node.clone(),
        source_incarnation: incarnation,
        destination_incarnation: incarnation,
        domain: DomainName::parse("default").assured("the test domain name is valid"),
        unit: nervix_models::Unit::SINGLE,
        entity: NodeRef::new(
            ModelKind::Junction,
            ModelName::parse("moved_route").assured("the test entity name is valid"),
        ),
        input: nervix_interconnect::OwnershipHandoffInput::Unit(Vec::new()),
    };

    // Before it terminates, the destination goes on to validate the request and refuses it for
    // what the request names: no committed schedule holds the entity.
    let Err(before) = service
        .prepare_ownership_handoff_state(request.clone())
        .await
    else {
        panic!("a preparation for an entity no schedule holds must fail");
    };
    assert!(
        !matches!(
            before.current_context(),
            OwnershipHandoffError::DestinationTerminating { .. }
        ),
        "a destination that is not terminating must not refuse as one: {before:?}"
    );

    service.inner.cluster.mark_local_terminating().await;
    let Err(refusal) = service.prepare_ownership_handoff_state(request).await else {
        panic!("a terminating destination must refuse the preparation");
    };
    let OwnershipHandoffError::DestinationTerminating { node } = refusal.current_context() else {
        panic!("a terminating destination must refuse as one: {refusal:?}");
    };
    assert_eq!(node, &local_node);

    drop(service);
    drop(registry);
    std::fs::remove_dir_all(path).discarded("the throwaway test database may already be gone");
}

#[nervix_primitives::test]
async fn a_destination_that_began_terminating_after_preparation_refuses_to_confirm_the_move() {
    let TestService {
        service,
        registry,
        path,
    } = build_test_service(true).await;
    let local_node = service.inner.consensus.local_node_id().clone();
    let incarnation = service
        .inner
        .cluster
        .local_node_identity()
        .await
        .incarnation();
    let request = RemoteConfirmOwnershipHandoffStateRequest {
        step: MoveStep {
            id: MoveId::from_u128(1),
            leader: local_node.clone(),
            term: 1,
            recorded_at: 1,
        },
        source: local_node.clone(),
        destination: local_node.clone(),
        source_incarnation: incarnation,
        destination_incarnation: incarnation,
        domain: DomainName::parse("default").assured("the test domain name is valid"),
        entity: NodeRef::new(
            ModelKind::Junction,
            ModelName::parse("moved_route").assured("the test entity name is valid"),
        ),
        unit: nervix_models::Unit::SINGLE,
        participant: nervix_interconnect::OwnershipHandoffParticipant::Destination,
    };

    // Before it terminates, the destination goes on to check the move and refuses the
    // confirmation for what the request names: no record holds such a move.
    let Err(before) = service
        .confirm_local_ownership_handoff_state(request.clone())
        .await
    else {
        panic!("a confirmation of a move nothing prepared must fail");
    };
    assert!(
        !matches!(
            before.current_context(),
            OwnershipHandoffError::DestinationTerminating { .. }
        ),
        "a destination that is not terminating must not refuse as one: {before:?}"
    );

    service.inner.cluster.mark_local_terminating().await;
    let Err(refusal) = service.confirm_local_ownership_handoff_state(request).await else {
        panic!("a terminating destination must refuse to confirm the move");
    };
    let OwnershipHandoffError::DestinationTerminating { node } = refusal.current_context() else {
        panic!("a terminating destination must refuse as one: {refusal:?}");
    };
    assert_eq!(node, &local_node);

    drop(service);
    drop(registry);
    std::fs::remove_dir_all(path).discarded("the throwaway test database may already be gone");
}

/// A copy a destination reloads after it restarted names the earlier run of that node, and so does
/// every activation request of its move. A request activates nothing: it asks whether the node's
/// application of the move's switch activated the copy. So the destination judges it by the move's
/// record, whichever of its runs prepared the copy, and refuses a request only for a move its
/// record does not hold, never for the run the request names.
#[nervix_primitives::test]
async fn a_destination_judges_an_activation_by_the_moves_record_whichever_run_prepared_it() {
    let TestService {
        service,
        registry,
        path,
    } = build_test_service(true).await;
    let local_node = service.inner.consensus.local_node_id().clone();
    let incarnation = service
        .inner
        .cluster
        .local_node_identity()
        .await
        .incarnation();
    let earlier_run = ClusterNodeIncarnation::new(
        incarnation
            .get()
            .checked_sub(1)
            .assured("a run's incarnation counts the nanoseconds since the epoch at its start"),
    );
    let tenure = service
        .inner
        .consensus
        .current_leader_tenure()
        .assured("the test service leads its one-node cluster");
    let request = RemoteActivateOwnershipHandoffStateRequest {
        step: MoveStep {
            id: MoveId::from_u128(1),
            leader: tenure.leader_id().clone(),
            term: tenure.term(),
            recorded_at: 1,
        },
        source: local_node.clone(),
        destination: local_node.clone(),
        source_incarnation: incarnation,
        destination_incarnation: earlier_run,
        domain: DomainName::parse("default").assured("the test domain name is valid"),
        unit: nervix_models::Unit::SINGLE,
        entity: NodeRef::new(
            ModelKind::Junction,
            ModelName::parse("moved_route").assured("the test entity name is valid"),
        ),
        activation_budget: Duration::from_secs(5),
    };

    let Err(refusal) = service
        .activate_local_ownership_handoff_state(&request)
        .await
    else {
        panic!("an activation of a move no record holds must be refused");
    };
    let OwnershipHandoffFailure::Rejected { reason } = refusal else {
        panic!("a move no record holds must be refused as a participant: {refusal:?}");
    };
    assert!(
        reason.contains("this node's applied record does not hold"),
        "the refusal must name the move the record does not hold: {reason}"
    );
    assert!(
        !reason.contains("changed process incarnation"),
        "the run the request names decides nothing once the move switched: {reason}"
    );

    drop(service);
    drop(registry);
    std::fs::remove_dir_all(path).discarded("the throwaway test database may already be gone");
}

/// Creates a domain that runs one junction on the test service, and answers the junction's unit.
async fn run_one_junction(service: &SessionServiceImpl) -> NodeUnitRef {
    let mut subscriptions = SessionSubscriptions::new();
    for command in [
        "CREATE SCHEMA event ( id I64 );",
        "CREATE RELAY inbound SCHEMA event UNPARAMETRIZED;",
        "CREATE RELAY outbound SCHEMA event UNPARAMETRIZED;",
        "CREATE JUNCTION moving_route FROM inbound UNPARAMETRIZED TO outbound INHERIT ALL FLUSH \
         IMMEDIATE;",
    ] {
        let result = service
            .test_command(
                CommandRequest {
                    query: command.to_string(),
                    domain: Some(named("default")),
                    execution_reference: test_execution_reference(),
                    expected_transaction_position: None,
                    expected_preview: None,
                },
                &mut subscriptions,
            )
            .await;
        assert!(result.succeeded(), "'{command}' succeeds: {result:?}");
    }
    subscriptions.stop_all().await;
    NodeUnitRef::new(
        NodeRef::new(ModelKind::Junction, named::<ModelName>("moving_route")),
        Unit::SINGLE,
    )
}

/// The parts of move `id` of `unit` onto `destination`, asked for by the command executing under
/// `origin`.
fn junction_move_parts(
    service: &SessionServiceImpl,
    id: MoveId,
    unit: &NodeUnitRef,
    destination: &str,
    origin: &CommandExecutionReference,
) -> MoveParts {
    let run = |node: ClusterNodeName| NodeRun {
        node,
        incarnation: ClusterNodeIncarnation::new(1),
    };
    let unit_move = UnitMove {
        id,
        kind: MoveKind::Planned,
        source: run(service.inner.consensus.local_node_id().clone()),
        destination: Some(run(node(destination))),
        planned_against: None,
        origin: Some(origin.clone()),
    };
    MoveParts {
        begun: BTreeMap::from([(unit.clone(), unit_move)]),
        switched: BTreeMap::new(),
    }
}

/// Records the begin of `parts`, which move `id`, and answers the revision that recorded it.
async fn record_begin(service: &SessionServiceImpl, parts: &MoveParts) -> u64 {
    let tenure = service
        .inner
        .consensus
        .current_leader_tenure()
        .assured("the test service leads its one-node cluster");
    let mut moves = BTreeMap::new();
    for (unit, unit_move) in &parts.begun {
        moves.insert(unit.clone(), MoveWrite::Begin(Box::new(unit_move.clone())));
    }
    let inputs = service
        .inner
        .consensus
        .domain_planning_inputs(&named("default"))
        .await;
    let begin = inputs.move_step_change(DomainWrites {
        models: ModelsWrite::Keep,
        units: BTreeMap::new(),
        moves,
    });
    service
        .inner
        .consensus
        .begin_recorded_move(&tenure, begin, None)
        .await
        .assured("the test service's leader records the move")
}

#[nervix_primitives::test]
async fn a_run_continues_the_unswitched_move_it_plans_alike_and_refuses_one_recorded_otherwise() {
    let TestService {
        service,
        registry,
        path,
    } = build_test_service(true).await;
    let unit = run_one_junction(&service).await;
    let domain: DomainName = named("default");
    let origin = test_execution_reference();
    let id = new_move_id();
    let parts = junction_move_parts(&service, id, &unit, "node-2", &origin);

    // A move no record holds is begun.
    let unrecorded = service
        .recorded_begin_to_continue(&domain, id, &parts)
        .assured("a move no record holds is not refused");
    assert_eq!(unrecorded, None);

    // The same move, once recorded, is continued from the revision that began it.
    let recorded_at = record_begin(&service, &parts).await;
    let continued = service
        .recorded_begin_to_continue(&domain, id, &parts)
        .assured("a move recorded as the run plans it is continued");
    assert_eq!(continued, Some(recorded_at));

    // A plan that moves the unit elsewhere cannot continue the recorded move.
    let elsewhere = junction_move_parts(&service, id, &unit, "node-3", &origin);
    let Err(refusal) = service.recorded_begin_to_continue(&domain, id, &elsewhere) else {
        panic!("a move recorded otherwise than the run plans it must be refused");
    };
    assert!(
        format!("{refusal:#}").contains("is recorded otherwise than this run plans it"),
        "the refusal names the recorded move: {refusal:#}"
    );

    drop(service);
    drop(registry);
    std::fs::remove_dir_all(path).discarded("the throwaway test database may already be gone");
}

#[nervix_primitives::test]
async fn a_run_ends_the_unswitched_moves_of_its_command_that_hold_its_units_and_no_others() {
    let TestService {
        service,
        registry,
        path,
    } = build_test_service(true).await;
    let unit = run_one_junction(&service).await;
    let domain: DomainName = named("default");
    let tenure = service
        .inner
        .consensus
        .current_leader_tenure()
        .assured("the test service leads its one-node cluster");
    let origin = test_execution_reference();
    let left = junction_move_parts(&service, new_move_id(), &unit, "node-2", &origin);
    record_begin(&service, &left).await;
    let planned = junction_move_parts(&service, new_move_id(), &unit, "node-3", &origin);

    // Another command's run leaves the move alone.
    let other = test_execution_reference();
    service
        .end_moves_the_command_left(&domain, &tenure, Some(&other), &planned)
        .await
        .assured("a run of another command ends nothing");
    assert!(
        service
            .inner
            .consensus
            .recorded_moves()
            .moves
            .asked_by(&origin)
    );

    // A later run of the same command that plans the unit otherwise ends the move it left.
    service
        .end_moves_the_command_left(&domain, &tenure, Some(&origin), &planned)
        .await
        .assured("the command's run ends the move it left");
    assert!(
        !service
            .inner
            .consensus
            .recorded_moves()
            .moves
            .asked_by(&origin)
    );

    drop(service);
    drop(registry);
    std::fs::remove_dir_all(path).discarded("the throwaway test database may already be gone");
}

#[test]
fn departing_ingestor_units_identifies_removed_and_relocated_instances_only() {
    let instance_ref = |domain: &ScheduledDomain, index: u64| {
        let entity = domain
            .nodes()
            .next()
            .verified("the fixture schedules its ingestor")
            .identity();
        let unit = Unit::try_instance(index).assured("small instance index fits");
        NodeUnitRef::new(entity, unit)
    };

    // 2 -> 1 on one node: instance 0 survives, instance 1 departs.
    let current = instanced_ingestor_domain(&[&["node-1"], &["node-1"]]);
    let planned = instanced_ingestor_domain(&[&["node-1"]]);
    assert_eq!(
        departing_ingestor_units(Some(&current), Some(&planned)),
        vec![instance_ref(&current, 1)]
    );

    // 3 -> 2 on three nodes: instances 0 and 1 survive, instance 2 departs.
    let current = instanced_ingestor_domain(&[&["node-1"], &["node-2"], &["node-3"]]);
    let planned = instanced_ingestor_domain(&[&["node-1"], &["node-2"]]);
    assert_eq!(
        departing_ingestor_units(Some(&current), Some(&planned)),
        vec![instance_ref(&current, 2)]
    );

    // 1 -> 2 on one node: instance 0 survives, nothing departs.
    let current = instanced_ingestor_domain(&[&["node-1"]]);
    let planned = instanced_ingestor_domain(&[&["node-1"], &["node-1"]]);
    assert!(departing_ingestor_units(Some(&current), Some(&planned)).is_empty());

    // 2 -> 1 where surviving instance 0 also moves off node-1 to node-2: both depart.
    let current = instanced_ingestor_domain(&[&["node-1"], &["node-2"]]);
    let planned = instanced_ingestor_domain(&[&["node-2"]]);
    assert_eq!(
        departing_ingestor_units(Some(&current), Some(&planned)),
        vec![instance_ref(&current, 0), instance_ref(&current, 1)]
    );

    // Real node-to-node move without changing INSTANCES: handled by OwnershipHandoff, not here.
    let current = instanced_ingestor_domain(&[&["node-1"]]);
    let planned = instanced_ingestor_domain(&[&["node-2"]]);
    assert!(departing_ingestor_units(Some(&current), Some(&planned)).is_empty());
}
