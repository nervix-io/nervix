//! Tests of what a planned handoff's commit counts on, of how its commit is told in the committed
//! schedule, and of what its destination checks before it prepares the moved state, before it
//! confirms a prepared move and before it activates one.
//!
//! Layer: test harness.
//!
//! - **Owns.** Coverage of the runs a handoff's commit counts on, of the committed schedule that
//!   holds a handoff's move, of a destination's refusal to become a new placement destination while
//!   its own process incarnation is terminating, at preparation and at confirmation, and of its
//!   refusal to activate a move prepared for an earlier run of itself.
//! - **Depends on.** The ownership handoff control plane and the server test fixture.
//! - **Must not know.** Connector implementations or runtime execution details.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{collections::BTreeSet, time::Duration};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_arbitrary::{Arbitrary, Domain, ModelVariant};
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
    super::test_fixtures::{TestService, build_test_service},
    mark_complete_ownership_transitions, ownership_fingerprints, planned_handoff_dependencies,
    planned_ownership_moves,
};
use crate::runtime::OwnershipHandoffError;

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
