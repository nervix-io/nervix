//! Tests of what a planned handoff's destination checks before it prepares the moved state, before
//! it confirms a prepared move and before it activates one.
//!
//! Layer: test harness.
//!
//! - **Owns.** Coverage of a destination's refusal to become a new placement destination while its
//!   own process incarnation is terminating, at preparation and at confirmation, of its refusal to
//!   activate a move prepared for an earlier run of itself, and of what a failed schedule write says
//!   about the move it commits.
//! - **Depends on.** The ownership handoff control plane and the server test fixture.
//! - **Must not know.** Connector implementations or runtime execution details.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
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
    ClusterNodeIncarnation, CoordinationIdentity, DomainName, ModelKind, ModelName, NodeRef,
};
use nervix_recovery::Discarded as _;

use super::{
    super::{
        domain_lifecycle::DomainAlterError,
        test_fixtures::{TestService, build_test_service, named},
        transaction::TransactionCommitError,
    },
    PlannedMoveCommit,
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
