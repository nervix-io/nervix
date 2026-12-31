//! Layer: test harness.
//! Owns: which copies of a recorded move a node keeps and which it discards: a copy lives while its
//! move is recorded, across the node's restarts, the end of the move's hold and a leader change,
//! and an activation lasts until the move ends.
//! May depend on: runtime state replication fixtures in the parent test module.
//! Must not know: edge protocols or production scheduling decisions.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use super::*;

/// A destination keeps the copy of a recorded move across its own restart, and discards it once
/// the moves it applies no longer record that move; a later move of the same unit prepares anew.
#[nervix_primitives::test]
async fn a_restarted_destination_keeps_a_recorded_moves_copy_until_the_move_ends() {
    let dir = tempdir().expect("temporary runtime state directory should open");
    let ended = EmptyRelayHandoffFixture::new(1);
    let source_incarnation = ClusterNodeIncarnation::new(31);
    let prepared_destination_incarnation = {
        let db = Database::builder(dir.path())
            .open()
            .expect("database should open");
        let runtime = Runtime::with_persistence(Some(db), Duration::from_secs(3_600))
            .expect("runtime should open persisted state");
        let destination_incarnation = attach_loopback_cluster(&runtime, &ended.destination).await;
        ended
            .rebuild_destination(&runtime, ended.base_schedule.clone())
            .await;
        ended
            .prepare(
                &runtime,
                ended.step("leader-a", 1),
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
    let destination_incarnation = attach_loopback_cluster(&runtime, &ended.destination).await;
    ended
        .rebuild_destination(&runtime, ended.base_schedule.clone())
        .await;
    let key = DomainNodeUnitRef::single(ended.entity.in_domain(&ended.domain));
    let still_recorded = ended.recorded(
        MovePhase::Preparing,
        source_incarnation,
        prepared_destination_incarnation,
    );
    assert_eq!(
        runtime
            .discard_unrecorded_handoff_preparations(&still_recorded)
            .expect("a recorded move's copy is kept"),
        0,
        "neither the destination's restart nor the end of its hold ends a recorded move's copy"
    );
    assert!(
        runtime
            .inner
            .prepared_runtime_state_handoffs
            .contains_key(&key)
    );
    assert_eq!(
        runtime
            .discard_unrecorded_handoff_preparations(&RecordedMoves::default())
            .expect("the copy of an ended move is discarded"),
        1
    );
    assert!(
        !runtime
            .inner
            .prepared_runtime_state_handoffs
            .contains_key(&key)
    );
    let store = runtime
        .inner
        .state_store
        .as_ref()
        .expect("runtime should own a state store");
    assert!(
        store
            .handoff_preparations()
            .expect("preparations should remain readable")
            .is_empty(),
        "the discarded copy leaves no stored preparation"
    );

    let later = EmptyRelayHandoffFixture::new(2);
    later
        .prepare(
            &runtime,
            later.step("leader-b", 2),
            source_incarnation,
            destination_incarnation,
        )
        .await;
    let prepared = runtime
        .inner
        .prepared_runtime_state_handoffs
        .get(&key)
        .expect("the later move's copy should be cached");
    assert_eq!(prepared.move_id, later.move_id);
    let persisted = store
        .handoff_preparations()
        .expect("preparations should remain readable");
    assert_eq!(persisted.len(), 1);
    assert_eq!(persisted[0].move_id, later.move_id);
}

/// The end of a move's hold, or a discard naming another move, leaves the copy of a recorded
/// move in place: only the moves a node applies decide when it goes.
#[nervix_primitives::test]
async fn the_copy_of_a_recorded_move_outlives_its_hold_and_another_moves_discard() {
    let fixture = EmptyRelayHandoffFixture::new(1);
    let runtime = Runtime::new();
    let source_incarnation = ClusterNodeIncarnation::new(31);
    let destination_incarnation = attach_loopback_cluster(&runtime, &fixture.destination).await;
    fixture
        .rebuild_destination(&runtime, fixture.base_schedule.clone())
        .await;
    let step = fixture.step("leader-a", 1);
    fixture
        .prepare(
            &runtime,
            step.clone(),
            source_incarnation,
            destination_incarnation,
        )
        .await;
    runtime
        .release_entity_gate_operation(&GateOperation::Move(step), &fixture.domain)
        .await
        .expect("the move's hold should release");
    let key = DomainNodeUnitRef::single(fixture.entity.in_domain(&fixture.domain));
    assert!(
        runtime
            .inner
            .prepared_runtime_state_handoffs
            .contains_key(&key),
        "the end of a move's hold does not end its copy"
    );
    let recorded = fixture.recorded(
        MovePhase::Preparing,
        source_incarnation,
        destination_incarnation,
    );
    assert_eq!(
        runtime
            .discard_unrecorded_handoff_preparations(&recorded)
            .expect("a recorded move's copy is kept"),
        0,
        "a move a new leadership runs keeps the copy its first run prepared"
    );

    let another = MoveId::from_u128(2);
    runtime
        .discard_prepared_ownership_handoff_state(
            another,
            &fixture.domain,
            &fixture.entity,
            nervix_models::Unit::SINGLE,
        )
        .expect("a discard naming another move should remain idempotent");
    let prepared = runtime
        .inner
        .prepared_runtime_state_handoffs
        .get(&key)
        .expect("the recorded move's copy should remain cached");
    assert_eq!(prepared.move_id, fixture.move_id);
    drop(prepared);

    assert_eq!(
        runtime
            .discard_unrecorded_handoff_preparations(&RecordedMoves::default())
            .expect("the copy of an ended move is discarded"),
        1
    );
    assert_eq!(
        runtime
            .discard_unrecorded_handoff_preparations(&RecordedMoves::default())
            .expect("a second discard finds nothing"),
        0
    );
}

/// The copy of a move that switched survives a leader change and the destination's restart, and
/// the application of the switch activates it. A repeated activation request answers at once, the
/// activation is durable while the move is recorded, and the end of the move forgets it.
#[nervix_primitives::test]
async fn a_switched_moves_copy_survives_a_leader_change_and_the_destination_restart() {
    let fixture = EmptyRelayHandoffFixture::new(1);
    let dir = tempdir().expect("temporary runtime state directory should open");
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
                fixture.step("leader-a", 1),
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
    let restarted_destination_incarnation =
        attach_loopback_cluster(&runtime, &fixture.destination).await;
    assert_ne!(
        restarted_destination_incarnation,
        prepared_destination_incarnation
    );
    let switched = fixture.recorded(
        MovePhase::Switched,
        source_incarnation,
        prepared_destination_incarnation,
    );
    let key = DomainNodeUnitRef::single(fixture.entity.in_domain(&fixture.domain));
    assert_eq!(
        runtime
            .discard_unrecorded_handoff_preparations(&switched)
            .expect("a switched move's copy is kept"),
        0
    );
    assert!(
        runtime
            .inner
            .prepared_runtime_state_handoffs
            .contains_key(&key)
    );

    let mut domain_state = unpaced_domain_state(fixture.domain.as_str());
    domain_state.status = DomainStatus::Stopped;
    runtime.sync_domains(&BTreeMap::from([(fixture.domain.clone(), domain_state)]));
    runtime
        .rebuild_domain_from_schedule(
            &fixture.destination,
            &fixture.domain,
            Some(fixture.target_schedule.clone()),
            false,
        )
        .await
        .expect("the switch's application activates the restored copy");
    assert!(
        !runtime
            .inner
            .prepared_runtime_state_handoffs
            .contains_key(&key)
    );
    // The executor of a new leadership asks again; the copy is already active.
    runtime
        .wait_for_ownership_handoff_activation(&ActivateOwnershipHandoffStateRequest {
            step: fixture.step("leader-b", 2),
            source: fixture.source.clone(),
            destination: fixture.destination.clone(),
            source_incarnation,
            destination_incarnation: prepared_destination_incarnation,
            domain: fixture.domain.clone(),
            unit: nervix_models::Unit::SINGLE,
            entity: fixture.entity.clone(),
            activation_budget: Duration::from_secs(1),
        })
        .await
        .expect("a repeated activation request should answer at once");
    assert_eq!(
        runtime
            .discard_unrecorded_handoff_preparations(&switched)
            .expect("a recorded move's activation is kept"),
        0
    );
    let activated = runtime
        .inner
        .activated_runtime_state_handoffs
        .get(&key)
        .expect("the switched move should be activated after the restart");
    assert_eq!(activated.move_id, fixture.move_id);
    drop(activated);
    let store = runtime
        .inner
        .state_store
        .as_ref()
        .expect("runtime should own a state store");
    let persisted = store
        .handoff_activation(
            fixture.move_id,
            &fixture.domain,
            fixture.entity.kind,
            &fixture.entity.identifier,
            nervix_models::Unit::SINGLE,
        )
        .expect("activation should remain readable")
        .expect("activation should be durable");
    assert_eq!(persisted.destination, fixture.destination);

    runtime
        .discard_unrecorded_handoff_preparations(&RecordedMoves::default())
        .expect("the end of the move forgets its activation");
    assert!(
        !runtime
            .inner
            .activated_runtime_state_handoffs
            .contains_key(&key)
    );
    assert!(
        store
            .handoff_activation(
                fixture.move_id,
                &fixture.domain,
                fixture.entity.kind,
                &fixture.entity.identifier,
                nervix_models::Unit::SINGLE,
            )
            .expect("activation lookup should remain readable")
            .is_none(),
        "the end of the move forgets the stored activation"
    );
}
