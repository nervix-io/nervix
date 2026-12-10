//! Tests of what a planned handoff's commit counts on, of the transitions a planned move's switch
//! writes, and of what its destination checks before it prepares the moved state, before it
//! confirms a prepared move and before it activates one.
//!
//! Layer: test harness.
//!
//! - **Owns.** Coverage of the runs a handoff's commit counts on, of the transitions that name a
//!   handoff's move, of what a failed schedule write says about the move it commits, of a
//!   destination's refusal to become a new placement destination while its own process incarnation
//!   is terminating, at preparation and at confirmation, and of its judging an activation by the
//!   move's record, whichever of its runs prepared the copy.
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
    OwnershipHandoffFailure,
    PrepareOwnershipHandoffStateRequest as RemotePrepareOwnershipHandoffStateRequest,
};
use nervix_models::{
    ClusterNodeIncarnation, ClusterNodeName, DomainName, ModelKind, ModelName, MoveId, MoveStep,
    NodeRef, NodeSchedule, NodeUnitRef, ScheduledDomain, SchemaFingerprint, Unit,
};
use nervix_recovery::Discarded as _;

use super::{
    super::{
        domain_lifecycle::DomainAlterError,
        test_fixtures::{TestService, build_test_service, named},
        transaction::TransactionCommitError,
    },
    PlannedMoveCommit, mark_complete_ownership_transitions, planned_handoff_dependencies,
    planned_ownership_moves,
};
use crate::runtime::OwnershipHandoffError;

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
    mark_complete_ownership_transitions(Some(&current), &mut committed);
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
