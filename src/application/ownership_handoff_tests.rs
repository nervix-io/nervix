//! Tests of what a planned handoff's commit counts on, of how its commit is told in the committed
//! schedule, and of what its destination checks before it prepares the moved state, before it
//! confirms a prepared move and before it activates one.
//!
//! Layer: test harness.
//!
//! - **Owns.** Coverage of the runs a handoff's commit counts on, of the nodes a publication checks
//!   for its handoff beforehand, of the committed schedule that holds a handoff's move, of what a
//!   failed schedule write says about the move it commits, of a
//!   destination's refusal to become a new placement destination while its own process incarnation
//!   is terminating, at preparation and at confirmation, and of its refusal to activate a move
//!   prepared for an earlier run of itself.
//! - **Depends on.** The ownership handoff control plane and the server test fixture.
//! - **Must not know.** Connector implementations or runtime execution details.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{collections::BTreeSet, time::Duration};

use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_arbitrary::{Arbitrary, Domain, ModelVariant};
use nervix_consensus::{
    ConsensusConflict, ConsensusError, ConsensusTransactionError, LeadershipObservation,
    TransactionMutationError,
};
use nervix_interconnect::{
    ActivateOwnershipHandoffStateRequest as RemoteActivateOwnershipHandoffStateRequest,
    ConfirmOwnershipHandoffStateRequest as RemoteConfirmOwnershipHandoffStateRequest,
    PrepareOwnershipHandoffStateRequest as RemotePrepareOwnershipHandoffStateRequest,
};
use nervix_models::{
    ClusterNodeIncarnation, ClusterNodeName, CoordinationIdentity, DomainName, ModelKind,
    ModelName, NodeRef, NodeSchedule, NodeUnitRef, ScheduledDomain, ScheduledUnit,
    SchemaFingerprint, Unit,
};
use nervix_recovery::Discarded as _;

use super::{
    super::{
        domain_lifecycle::DomainAlterError,
        test_fixtures::{TestService, build_test_service, named},
        transaction::TransactionCommitError,
    },
    PlannedMoveCommit, departing_ingestor_units, mark_complete_ownership_transitions,
    ownership_fingerprints, planned_handoff_dependencies, planned_ownership_moves,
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

/// A commit whose answer was lost is told from the committed schedule: what was prepared for a move
/// is kept only while that schedule holds the move exactly as its own operation planned it.
#[test]
fn a_move_is_found_committed_only_as_its_own_operation_planned_it() {
    let current = instanced_ingestor_domain(&[&["node-1"]]);
    let mut committed = instanced_ingestor_domain(&[&["node-2"]]);
    let moved = planned_ownership_moves(Some(&current), Some(&committed))
        .pop()
        .verified("the fixture moves its one instance");
    let moved_unit = NodeUnitRef::new(moved.entity.clone(), moved.unit);
    mark_complete_ownership_transitions(Some(&current), &mut committed);
    let operation = committed
        .placement
        .unit(&moved_unit)
        .and_then(|unit| unit.ownership_transition.as_ref())
        .verified("the planned move records its transition")
        .id
        .clone();
    let target_of = |scheduled: &ScheduledDomain| {
        ownership_fingerprints(scheduled)
            .assured("the fixture domain is encodable")
            .target(&moved_unit)
    };
    let planned_target = target_of(&committed);
    let holds_move = |scheduled: &ScheduledDomain, operation: &str, target: [u8; 32]| {
        let fingerprints =
            ownership_fingerprints(scheduled).assured("the fixture domain is encodable");
        moved.belongs_to_committed_transition(scheduled, &fingerprints, operation, target)
    };
    let changed = |change: &dyn Fn(&mut ScheduledUnit)| {
        let mut scheduled = committed.clone();
        let unit = scheduled
            .placement
            .unit_mut(&moved_unit)
            .verified("the fixture places its one instance");
        change(unit);
        scheduled
    };

    assert!(holds_move(&committed, &operation, planned_target));
    assert!(!holds_move(&committed, "another-operation", planned_target));
    assert!(!holds_move(&current, &operation, planned_target));

    let mut unscheduled = committed.clone();
    unscheduled.placement.remove_unit(&moved_unit);
    for another in [
        changed(&|unit| unit.primary_node = Some(node("node-3"))),
        changed(&|unit| unit.ownership_transition = None),
        unscheduled,
    ] {
        assert!(
            !holds_move(&another, &operation, planned_target),
            "the committed unit is not the one the state was prepared for"
        );
        let own_target = target_of(&another);
        assert!(
            !holds_move(&another, &operation, own_target),
            "the committed unit does not hold the move"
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
        coordination: CoordinationIdentity::new(local_node.clone(), 1, 1),
        operation_id: "terminating-destination".to_string(),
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
        base_schedule_fingerprint: [1; 32],
        target_schedule_fingerprint: [2; 32],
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
        coordination: CoordinationIdentity::new(local_node.clone(), 1, 1),
        operation_id: "terminating-destination".to_string(),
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
        base_schedule_fingerprint: [1; 32],
        target_schedule_fingerprint: [2; 32],
        participant: nervix_interconnect::OwnershipHandoffParticipant::Destination,
    };

    // Before it terminates, the destination goes on to check its preparation and refuses the
    // confirmation for what the request names: it prepared no such move.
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

/// A preparation that a destination reloads after it restarted names the earlier run of that node,
/// and so does every activation request that matches it. The destination refuses such a request
/// before its runtime is asked to activate anything, so a reloaded preparation activates only
/// through its committed transition, when the node applies the committed schedule.
#[nervix_primitives::test]
async fn a_destination_refuses_to_activate_a_move_prepared_for_an_earlier_run_of_itself() {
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
    let request = RemoteActivateOwnershipHandoffStateRequest {
        coordination: CoordinationIdentity::new(local_node.clone(), 1, 1),
        operation_id: "earlier-run".to_string(),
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
        base_schedule_fingerprint: [1; 32],
        target_schedule_fingerprint: [2; 32],
        activation_budget: Duration::from_secs(5),
    };

    let Err(refusal) = service
        .activate_local_ownership_handoff_state(&request)
        .await
    else {
        panic!("an activation for an earlier run of the destination must be refused");
    };
    // The destination's incarnation is the last participant check before the activation waits for
    // the committed target schedule. No schedule holds the entity here, so a request past that
    // check would fail as a schedule validation instead.
    let OwnershipHandoffError::Participant(reason) = refusal.current_context() else {
        panic!("an earlier run of the destination must be refused as a participant: {refusal:?}");
    };
    assert!(
        reason.contains(&format!(
            "destination node '{local_node}' changed process incarnation"
        )),
        "the refusal must name the destination's changed incarnation: {reason}"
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
