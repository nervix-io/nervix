//! Layer: test harness.
//! Owns: how a destination activates a recorded move it prepared when more than the move's switch
//! happened before it installed the committed revision, its own restart included.
//! May depend on: runtime state replication fixtures in the parent test module.
//! Must not know: edge protocols or production scheduling decisions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use super::*;

/// A destination that restarted between a planned move's commit and its own installation of the
/// committed revision runs the domain under the base revision and holds the move's preparation
/// from its earlier run. An activation request for that preparation leaves the running execution
/// in place: the node's ordinary application of the committed revision activates the moved unit,
/// as it activates every planned move, and the domain's other work keeps what it holds.
#[nervix_primitives::test]
async fn an_activation_request_leaves_a_restarted_destinations_running_domain_in_place() {
    let fixture = EmptyRelayHandoffFixture::new(1);
    let dir = tempdir().expect("temporary runtime state directory should open");
    let step = fixture.step("leader-a", 1);
    let source_incarnation = ClusterNodeIncarnation::new(31);
    let prepared_destination_incarnation = {
        let db = Database::builder(dir.path())
            .open()
            .expect("database should open");
        let runtime = Runtime::with_persistence(Some(db), Duration::from_secs(3_600))
            .expect("runtime should open persisted state");
        let destination_incarnation = attach_loopback_cluster(&runtime, &fixture.destination).await;
        fixture
            .rebuild_destination(&runtime, fixture.base_schedule.clone())
            .await;
        fixture
            .prepare(
                &runtime,
                step.clone(),
                source_incarnation,
                destination_incarnation,
            )
            .await;
        destination_incarnation
    };

    let db = Database::builder(dir.path())
        .open()
        .expect("database should reopen after destination restart");
    let runtime = Runtime::with_persistence(Some(db), Duration::from_secs(3_600))
        .expect("restarted runtime should restore persisted state");
    attach_loopback_cluster(&runtime, &fixture.destination).await;
    let domains = BTreeMap::from([(
        fixture.domain.clone(),
        unpaced_domain_state(fixture.domain.as_str()),
    )]);
    // The move is recorded while it prepares, and once it switched.
    let preparing = fixture.recorded(
        MovePhase::Preparing,
        source_incarnation,
        prepared_destination_incarnation,
    );
    let switched = fixture.recorded(
        MovePhase::Switched,
        source_incarnation,
        prepared_destination_incarnation,
    );
    runtime
        .apply_cluster_state_recording(
            &fixture.destination,
            1,
            &domains,
            &BTreeMap::new(),
            &ClusterSchedule::from_iter([fixture.base_schedule.clone()]),
            &preparing,
        )
        .await
        .expect("the restarted destination runs the domain under the base revision");
    let moved = DomainNodeUnitRef::single(fixture.entity.in_domain(&fixture.domain));
    assert!(
        runtime
            .inner
            .prepared_runtime_state_handoffs
            .contains_key(&moved),
        "the base revision does not activate the move's preparation"
    );
    let mut running = runtime
        .inner
        .executions
        .get(&fixture.domain)
        .expect("the restarted destination runs the domain")
        .shutdown
        .subscribe();
    fixture.engage_gate(&runtime, &step).await;

    let request = ActivateOwnershipHandoffStateRequest {
        step,
        source: fixture.source.clone(),
        destination: fixture.destination.clone(),
        source_incarnation,
        destination_incarnation: prepared_destination_incarnation,
        domain: fixture.domain.clone(),
        unit: nervix_models::Unit::SINGLE,
        entity: fixture.entity.clone(),
        activation_budget: Duration::from_secs(30),
    };
    // The request is polled first, so it reaches the preparation while the domain still runs the
    // base revision; the committed revision's application follows it.
    let activation = runtime.wait_for_ownership_handoff_activation(&request);
    let committed = ClusterSchedule::from_iter([fixture.target_schedule.clone()]);
    let clock_authorities = BTreeMap::new();
    let application = runtime.apply_cluster_state_recording(
        &fixture.destination,
        2,
        &domains,
        &clock_authorities,
        &committed,
        &switched,
    );
    let (activated, applied) = timeout(Duration::from_secs(30), async {
        tokio::join!(activation, application)
    })
    .await
    .expect("the activation and the committed revision's application should finish");
    applied.expect("the destination applies the committed revision");
    activated.expect("the destination activates the move it prepared before its restart");

    assert!(
        !*running.borrow_and_update(),
        "an activation request must not stop the domain's running execution"
    );
    assert!(
        runtime
            .inner
            .activated_runtime_state_handoffs
            .contains_key(&moved),
        "the committed revision activates the move"
    );
    assert!(
        !runtime
            .inner
            .prepared_runtime_state_handoffs
            .contains_key(&moved),
        "the activated move leaves no preparation behind"
    );
}

/// Another change of the domain's Models can commit behind a planned move before the destination
/// installs either. The destination then installs both at once and activates the copy through the
/// transition its move's switch wrote, beside a later definition of another node and beside a
/// later definition of the moved node itself, whose own state identity decides what of the copy it
/// keeps, as on a node that ran the unit throughout. A transition another operation wrote, which
/// brought its own state, or one that records a reset of the unit, activates nothing.
#[nervix_primitives::test]
async fn a_switched_move_activates_only_through_the_transition_its_switch_wrote() {
    let fixture = EmptyRelayHandoffFixture::new(1);
    let other = NodeSchedule::new(
        nervix_models::Model::Schema(CreateSchema {
            labels: Default::default(),
            name: named("another_event"),
            fields: Vec::new(),
        }),
        SchemaFingerprint::from_digest([1; 32]),
    )
    .node;
    let mut beside = fixture.target_schedule.clone();
    beside.schedule.nodes.insert(other.identity(), other);
    let mut redefined = fixture.target_schedule.clone();
    let nervix_models::Model::Relay(relay) = redefined
        .schedule
        .nodes
        .get_mut(&fixture.entity)
        .expect("the fixture moves this relay")
        .config
        .as_mut()
    else {
        unreachable!("the moved node is a relay");
    };
    relay.buffer = nonzero!(8usize);
    let mut another = fixture.target_schedule.clone();
    moved_transition(&mut another, &fixture.entity).id = MoveId::from_u128(2).transition_id();
    let mut reset = fixture.target_schedule.clone();
    moved_transition(&mut reset, &fixture.entity).state_recovery =
        OwnershipStateRecoveryOutcome::Reset;

    for (committed, activates) in [
        (beside, true),
        (redefined, true),
        (another, false),
        (reset, false),
    ] {
        let runtime = Runtime::new();
        let destination_incarnation = attach_loopback_cluster(&runtime, &fixture.destination).await;
        fixture
            .rebuild_destination(&runtime, fixture.base_schedule.clone())
            .await;
        fixture
            .prepare(
                &runtime,
                fixture.step("leader-a", 1),
                ClusterNodeIncarnation::new(31),
                destination_incarnation,
            )
            .await;

        fixture.rebuild_destination(&runtime, committed).await;

        let moved = DomainNodeUnitRef::single(fixture.entity.in_domain(&fixture.domain));
        assert_eq!(
            runtime
                .inner
                .activated_runtime_state_handoffs
                .contains_key(&moved),
            activates
        );
    }
}

/// The ownership transition `schedule` places the moved relay `entity` under.
fn moved_transition<'a>(
    schedule: &'a mut ScheduledDomain,
    entity: &NodeRef,
) -> &'a mut OwnershipTransition {
    schedule
        .placement
        .of_mut(entity)
        .expect("the fixture moves this relay")
        .single_unit_mut()
        .ownership_transition
        .as_mut()
        .expect("the fixture's target records its move")
}
