//! Native regression tests for runtime entity gates and quiescence.
//!
//! Layer: test harness, outside the product layer order.
//!
//! - **Owns.** Entity-gate ownership, drain accounting and lifecycle regression cases.
//! - **Depends on.** The production runtime gate owners and focused test fixtures.
//! - **Must not know.** Connector implementations or application transaction policy.

use std::{collections::VecDeque, time::Duration};

use futures_util::FutureExt as _;
use nervix_interconnect::{EntityDrainRequest, EntityDrainStep, EntityGatePurpose, RoutedReader};
use nervix_models::{
    AckMode, ClusterNodeName, CoordinationIdentity, CreateEmitter, CreateRelay, EmitterEntity,
    EmitterName, IngestQuiesceMode, IngestorName, ModelKind, ModelName, NodeRef,
    ProcessorInputWhere, ProcessorInputs, RelayName, RelayParametrization, RetryPolicy,
    ScheduledDomain, ZeroMqEmitter, ZeroMqPushEmitter,
};
use nervix_primitives::{
    sync::{
        Arc, StdArc,
        atomic::{AtomicBool, Ordering},
        watch,
    },
    time::Instant,
};
use nonzero_ext::nonzero;

use super::*;
use crate::{
    emitter_execution_plan::EmitterExecutionPlans,
    runtime::{relay_sending::Reached, relay_transit::RelayTransitStay},
};

fn coordination(coordinator: &str, process_epoch: u64, sequence: u64) -> GateOperation {
    GateOperation::Coordination(CoordinationIdentity::new(
        named(coordinator),
        process_epoch,
        sequence,
    ))
}

/// The identity of a drain question, apart from the hold it asks about.
fn question_identity() -> CoordinationIdentity {
    CoordinationIdentity::new(named("coordinator-a"), 7, 99)
}

#[nervix_primitives::test]
async fn releasing_an_ended_unit_leaves_its_prepared_replacement_and_sibling_installed() {
    let runtime = Runtime::default();
    let domain = domain("instances");
    let ingestor = named::<IngestorName>("source");
    let control = |unit| {
        Arc::new(IngestorQuiesceControl::new(
            IngestQuiesceMode::Suspend,
            runtime.inner.metrics.clone(),
            runtime.inner.metrics.register_ingestor_quiesce(
                &domain,
                &ingestor,
                unit,
                None,
                nervix_models::IngestorEntityKind::Http(
                    nervix_models::HttpIngestorEntity::Endpoint,
                ),
            ),
        ))
    };
    let ending = control(Unit::FIRST_INSTANCE);
    ending.engage(IngestorQuiesceCause::OwnershipHandoff);
    let replacement = control(Unit::FIRST_INSTANCE);
    let sibling =
        control(Unit::try_instance(2).assured("the fixture index fits the execution-unit range"));
    replacement.engage(IngestorQuiesceCause::EntityHold);
    let key = |unit| {
        DomainNodeUnitRef::new(
            DomainNodeRef::node_in(domain.clone(), ModelKind::Ingestor, ingestor.clone()),
            unit,
        )
    };
    runtime
        .inner
        .ingestor_quiescence
        .insert(key(Unit::FIRST_INSTANCE), replacement.clone());
    runtime.inner.ingestor_quiescence.insert(
        key(Unit::try_instance(2).assured("the fixture index fits the execution-unit range")),
        sibling.clone(),
    );
    Runtime::release_entity_alter_hold(
        &runtime.inner.frozen_ownership_handoff_entities,
        &runtime.inner.handoff_releases,
        &domain,
        EntityAlterHold {
            held_for: coordination("coordinator", 1, 1),
            gates: EntityGateHold {
                gates: Vec::new(),
                branch_gates: Vec::new(),
            },
            targets: EntityGateTargets::Units(vec![NodeUnitRef::new(
                NodeRef::new(ModelKind::Ingestor, &ingestor),
                Unit::FIRST_INSTANCE,
            )]),
            purpose: EntityGatePurpose::OwnershipHandoff,
            quiesced_ingestors: vec![QuiescedIngestorHold {
                ingestor: ingestor.clone(),
                cause: IngestorQuiesceCause::OwnershipHandoff,
                control: ending.clone(),
            }],
        },
    )
    .await;
    assert!(!ending.is_quiesced());
    assert!(replacement.is_quiesced());
    for (unit, expected) in [
        (Unit::FIRST_INSTANCE, &replacement),
        (
            Unit::try_instance(2).assured("the fixture index fits the execution-unit range"),
            &sibling,
        ),
    ] {
        let current = runtime
            .ingestor_quiesce_control(&domain, &ingestor, unit)
            .expect("each current unit keeps its own control");
        assert!(Arc::ptr_eq(&current, expected));
    }
}

#[test]
fn bolero_freeze_sequences_publish_exact_coordination_owners() {
    /// A hand-over that has not ended, and the move the unit's branches hand over to.
    struct BegunHandOver {
        owner: GateOperation,
        hand_over: HandOver,
    }

    bolero::check!().with_type::<[u8; 64]>().for_each(|steps| {
        let state = Arc::new(OwnershipHandoffFreezeState::default());
        let watch = OwnershipHandoffFreezeWatch::over(state.clone());
        let mut expected = BTreeMap::new();
        let mut handing_over = VecDeque::new();
        let mut begun = 0_u64;
        for step in steps {
            let owner = coordination("coordinator", 1, u64::from((step / 5) % 8) + 1);
            match step % 5 {
                0 => {
                    state.insert(owner.clone());
                    // A move that copied the unit already keeps its copy, and begins only once.
                    if let std::collections::btree_map::Entry::Vacant(free) = expected.entry(owner)
                    {
                        free.insert(FrozenUnit::Drained);
                        begun += 1;
                    }
                }
                1 => {
                    let still_freezes = expected.contains_key(&owner);
                    assert_eq!(state.mark_copied(&owner), still_freezes);
                    if still_freezes {
                        expected.insert(owner, FrozenUnit::Copied);
                    }
                }
                2 => {
                    state.remove(&owner);
                    expected.remove(&owner);
                }
                3 => {
                    let hand_over = watch.begin_hand_over(&owner);
                    assert_eq!(hand_over.is_some(), expected.contains_key(&owner));
                    if let Some(hand_over) = hand_over {
                        handing_over.push_back(BegunHandOver { owner, hand_over });
                    }
                }
                _ => drop(handing_over.pop_front()),
            }
            assert_eq!(state.published.load().moves, expected);
            let observed = watch.observe();
            // Branches that still hand over keep the unit frozen after the move they do it for.
            assert_eq!(
                observed.is_frozen(),
                !expected.is_empty() || !handing_over.is_empty()
            );
            assert_eq!(observed.begun(), begun);
            for BegunHandOver { owner, hand_over } in &handing_over {
                assert_eq!(hand_over.is_wanted(), expected.contains_key(owner));
            }
            assert_eq!(
                state.is_copied(),
                expected.values().any(|unit| *unit == FrozenUnit::Copied)
            );
            for sequence in 1..=8 {
                let owner = coordination("coordinator", 1, sequence);
                assert_eq!(state.contains(&owner), expected.contains_key(&owner));
            }
        }
    });
}

/// The branches of a unit hand over one after another, and the move they hand over to can end
/// meanwhile. The unit then stays frozen until the last of them is done, so nothing it does as a
/// running unit falls between two hand-overs. Whoever waits for the thaw is woken at that moment.
#[nervix_primitives::test]
async fn a_unit_stays_frozen_until_its_branches_have_handed_over_to_a_move_that_ended() {
    let state = Arc::new(OwnershipHandoffFreezeState::default());
    let watch = OwnershipHandoffFreezeWatch::over(state.clone());
    let planned = coordination("coordinator", 1, 1);
    assert!(
        watch.begin_hand_over(&planned).is_none(),
        "no move freezes the unit yet"
    );
    state.insert(planned.clone());
    let begun = watch.observe().begun();
    let visit = watch
        .begin_hand_over(&planned)
        .expect("the move freezes the unit");
    let branch = visit.clone();
    assert!(visit.is_wanted());
    let mut thawed = std::pin::pin!(watch.thawed());
    assert!(futures_util::poll!(thawed.as_mut()).is_pending());

    state.remove(&planned);
    assert!(!branch.is_wanted(), "nobody takes what the branch leaves");
    assert!(
        watch.begin_hand_over(&planned).is_none(),
        "the move is over"
    );
    assert!(futures_util::poll!(thawed.as_mut()).is_pending());
    drop(visit);
    assert!(
        futures_util::poll!(thawed.as_mut()).is_pending(),
        "one branch still hands over"
    );
    drop(branch);
    assert!(futures_util::poll!(thawed.as_mut()).is_ready());
    assert_eq!(
        watch.observe().begun(),
        begun,
        "a hand-over begins no further move"
    );
}

#[test]
fn domain_drain_status_reports_structured_emitter_publishing_state() {
    let runtime = Runtime::new();
    let domain = domain("default");
    let confirming = named::<EmitterName>("confirming");
    let retrying = named::<EmitterName>("retrying");
    let committing = named::<EmitterName>("held_for_commit");

    for (emitter, pending_messages) in [
        (&confirming, 3_usize),
        (&retrying, 2_usize),
        (&committing, 5_usize),
    ] {
        runtime.inner.emitter_buffers.insert(
            DomainNodeUnitRef::single(DomainNodeRef::node_in(
                domain.clone(),
                ModelKind::Emitter,
                emitter.clone(),
            )),
            Arc::new(EmitterHeldMessages::counting(
                pending_messages,
                pending_messages,
            )),
        );
    }

    let confirmation = runtime.begin_emitter_confirmation_wait(&domain, &confirming);
    runtime.record_emitter_transient_error_with_backoff(
        &domain,
        &retrying,
        "sensitive infrastructure detail that drain status must not expose",
        Duration::from_secs(2),
    );
    runtime.record_commit_failure_with_backoff(
        &domain,
        &committing,
        "sensitive catalog detail that drain status must not expose",
        Duration::from_secs(3),
    );

    let status = runtime.domain_drain_status(&domain);

    assert_eq!(status.emitter_publishing.len(), 3);
    assert_eq!(
        status.emitter_publishing[0],
        EmitterPublishingDrainStatus {
            emitter: confirming,
            unit: Unit::SINGLE,
            state: EmitterPublishingDrainState::AwaitingConfirmation,
            pending_messages: 3,
            retry_backoff: None,
            retry_wait: None,
        }
    );
    assert_eq!(status.emitter_publishing[1].emitter, committing);
    assert_eq!(
        status.emitter_publishing[1].state,
        EmitterPublishingDrainState::RetryingCommit
    );
    assert_eq!(
        status.emitter_publishing[1].retry_backoff,
        Some(Duration::from_secs(3))
    );
    assert!(
        status.emitter_publishing[1]
            .retry_wait
            .is_some_and(|wait| wait <= Duration::from_secs(3))
    );
    assert_eq!(status.emitter_publishing[2].emitter, retrying);
    assert_eq!(
        status.emitter_publishing[2].state,
        EmitterPublishingDrainState::RetryingInfrastructure
    );
    assert_eq!(
        status.emitter_publishing[2].retry_backoff,
        Some(Duration::from_secs(2))
    );
    let affected_emitters = [
        status.emitter_publishing[0].emitter.clone(),
        status.emitter_publishing[1].emitter.clone(),
        status.emitter_publishing[2].emitter.clone(),
    ]
    .into_iter()
    .map(|identifier| NodeRef {
        kind: ModelKind::Emitter,
        identifier: ModelName::from(&identifier),
    })
    .collect::<Vec<_>>();
    let entity_status = runtime
        .entity_drain_status(
            &domain,
            &[],
            &nervix_models::EntityGateTargets::Entities(affected_emitters.to_vec()),
            EntityGatePurpose::ModelAlteration,
        )
        .emitter_publishing;
    assert_eq!(entity_status.len(), status.emitter_publishing.len());
    for (entity, domain) in entity_status.iter().zip(&status.emitter_publishing) {
        assert_eq!(entity.emitter, domain.emitter);
        assert_eq!(entity.state, domain.state);
        assert_eq!(entity.pending_messages, domain.pending_messages);
        assert_eq!(entity.retry_backoff, domain.retry_backoff);
        assert_eq!(entity.retry_wait.is_some(), domain.retry_wait.is_some());
    }

    drop(confirmation);
    assert!(
        runtime
            .domain_drain_status(&domain)
            .emitter_publishing
            .iter()
            .all(|status| status.emitter != named("confirming")),
        "a completed confirmation must disappear from drain status"
    );
}

#[nervix_primitives::test]
async fn entity_gate_hold_quiesces_an_ingestor_without_stopping_it() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let relay = named::<RelayName>("events");
    let ingestor = named::<IngestorName>("events_source");
    let coordination = coordination("coordinator-a", 7, 41);

    let fanout = RelayBoundaryFanout::unparametrized_with_capacity(nonzero_capacity(2));
    let gate = fanout.dispatch_gate();
    runtime.inner.relay_boundary_fanouts.insert(
        DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, relay.clone()),
        fanout,
    );

    let key = DomainNodeUnitRef::new(
        DomainNodeRef::node_in(domain.clone(), ModelKind::Ingestor, ingestor.clone()),
        Unit::SINGLE,
    );
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let stopped = StdArc::new(AtomicBool::new(false));
    let task_stopped = stopped.clone();
    let task = nervix_primitives::task::spawn(async move {
        let _ = shutdown_rx.wait_for(|shutdown| *shutdown).await;
        task_stopped.store(true, Ordering::SeqCst);
    });
    runtime.inner.ingestors.insert(
        key.clone(),
        IngestorRuntime {
            shutdown: StdArc::new(shutdown_tx),
            cut: CancellationToken::new(),
            parametrized: Vec::new(),
            tasks: vec![task],
            endpoint_intake: None,
            domain_offsets: None,
        },
    );
    runtime.inner.ingestor_quiescence.insert(
        key.clone(),
        test_ingestor_quiesce_control(&runtime, &domain, &ingestor, IngestQuiesceMode::Suspend),
    );

    let affected = NodeRef {
        kind: ModelKind::Ingestor,
        identifier: ModelName::from(&ingestor.clone()),
    };
    runtime
        .engage_entity_gate_operation(
            &coordination,
            &domain,
            std::slice::from_ref(&relay),
            &nervix_models::EntityGateTargets::Entities((std::slice::from_ref(&affected)).to_vec()),
            EntityGatePurpose::ModelAlteration,
            EntityGateLease {
                deadline: Instant::now() + Duration::from_secs(5),
                reason: "quiesce regression",
            },
        )
        .await
        .expect("entity hold should engage");

    assert!(runtime.inner.ingestors.get(&key).is_some());
    assert!(!stopped.load(Ordering::SeqCst));
    assert!(gate.is_closed());
    assert!(runtime.entity_gate_operation_is_held(&coordination));
    assert_eq!(
        runtime
            .inner
            .ingestor_quiescence
            .get(&key)
            .and_then(|control| control.cause()),
        Some(IngestorQuiesceCause::EntityHold)
    );

    runtime
        .release_entity_gate_operation(&coordination, &domain)
        .await
        .expect("entity hold should release");
    assert!(!runtime.entity_gate_operation_is_held(&coordination));
    assert!(!gate.is_closed());
    assert!(runtime.inner.ingestors.get(&key).is_some());
    assert!(!stopped.load(Ordering::SeqCst));
    assert_eq!(
        runtime
            .inner
            .ingestor_quiescence
            .get(&key)
            .and_then(|control| control.cause()),
        None
    );

    runtime
        .stop_ingestor(&domain, &ingestor)
        .await
        .expect("test ingestor should stop");
}

#[nervix_primitives::test]
async fn entity_gate_operation_releases_when_its_lease_deadline_expires() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let relay = named::<RelayName>("events");
    let coordination = coordination("coordinator-a", 7, 42);
    let fanout = RelayBoundaryFanout::unparametrized_with_capacity(nonzero_capacity(2));
    let gate = fanout.dispatch_gate();
    runtime.inner.relay_boundary_fanouts.insert(
        DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, relay.clone()),
        fanout,
    );

    runtime
        .engage_entity_gate_operation(
            &coordination,
            &domain,
            std::slice::from_ref(&relay),
            &nervix_models::EntityGateTargets::Entities(Vec::new()),
            EntityGatePurpose::OwnershipHandoff,
            EntityGateLease {
                deadline: Instant::now() + Duration::from_millis(25),
                reason: "deadline regression",
            },
        )
        .await
        .expect("entity hold should engage");
    assert!(gate.is_closed());

    nervix_primitives::time::timeout(Duration::from_secs(1), async {
        while runtime.entity_gate_operation_is_held(&coordination) {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("entity hold should release at its deadline");
    assert!(!gate.is_closed());
}

/// Engages the hold of a planned move on one relay, which ends at its deadline unless it is taken
/// up, and returns the relay's gate.
async fn engage_ownership_hold(
    runtime: &Runtime,
    coordination: &GateOperation,
    domain: &DomainName,
    relay: &RelayName,
    deadline: Instant,
) -> Arc<RelayDispatchGate> {
    let fanout = RelayBoundaryFanout::unparametrized_with_capacity(nonzero_capacity(2));
    let gate = fanout.dispatch_gate();
    runtime.inner.relay_boundary_fanouts.insert(
        DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, relay.clone()),
        fanout,
    );
    runtime
        .engage_entity_gate_operation(
            coordination,
            domain,
            std::slice::from_ref(relay),
            &EntityGateTargets::Entities(Vec::new()),
            EntityGatePurpose::OwnershipHandoff,
            EntityGateLease {
                deadline,
                reason: "a planned move",
            },
        )
        .await
        .assured("the planned move's hold engages");
    gate
}

/// Reads the drain of the hold `coordination` keeps on one relay, as its coordinator does.
fn read_ownership_drain(
    runtime: &Runtime,
    coordination: &GateOperation,
    domain: &DomainName,
    relay: &RelayName,
) -> Result<EntityDrainStatus, Report<EntityGateOperationError>> {
    runtime.entity_gate_operation_drain_status(
        coordination,
        domain,
        std::slice::from_ref(relay),
        &EntityGateTargets::Entities(Vec::new()),
        EntityGatePurpose::OwnershipHandoff,
        EntityDrainStep::Settle,
    )
}

/// The coordinator of a planned move takes its hold up once it reads it drained, and from then on no
/// deadline ends it, however long the move takes. Its release ends the hold and the task that waits
/// for its end.
#[nervix_primitives::test(start_paused = true)]
async fn a_planned_moves_hold_outlasts_its_deadline_once_its_coordinator_takes_it_up() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let relay = named::<RelayName>("events");
    let coordination = coordination("leader-a", 7, 1);
    let gate = engage_ownership_hold(
        &runtime,
        &coordination,
        &domain,
        &relay,
        Instant::now() + Duration::from_millis(25),
    )
    .await;

    read_ownership_drain(&runtime, &coordination, &domain, &relay)
        .assured("the coordinator reads the drain of the hold it engaged");
    nervix_primitives::time::advance(Duration::from_secs(24 * 60 * 60)).await;
    for _ in 0..16 {
        nervix_primitives::task::yield_now().await;
    }

    assert!(runtime.entity_gate_operation_is_held(&coordination));
    assert!(gate.is_closed());
    read_ownership_drain(&runtime, &coordination, &domain, &relay)
        .assured("the coordinator still has the hold it took up");

    runtime
        .release_entity_gate_operation(&coordination, &domain)
        .await
        .assured("the coordinator releases its hold");
    assert!(!gate.is_closed());
    nervix_primitives::time::timeout(Duration::from_secs(1), async {
        while !runtime.inner.entity_gate_tasks.tracker.is_empty() {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .assured("the task that waits for the hold's end goes with it");
}

/// An engagement whose coordinator gave its move up, such as a request that arrived after its
/// release, ends at its deadline, and its drain can no longer be read.
#[nervix_primitives::test(start_paused = true)]
async fn a_planned_moves_hold_nobody_takes_up_ends_at_its_deadline() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let relay = named::<RelayName>("events");
    let coordination = coordination("leader-a", 7, 1);
    runtime
        .release_entity_gate_operation(&coordination, &domain)
        .await
        .assured("the release of a hold this node does not keep is idempotent");
    let gate = engage_ownership_hold(
        &runtime,
        &coordination,
        &domain,
        &relay,
        Instant::now() + Duration::from_millis(25),
    )
    .await;
    assert!(gate.is_closed());

    nervix_primitives::time::timeout(Duration::from_secs(1), async {
        while runtime.entity_gate_operation_is_held(&coordination) {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .assured("the hold ends at its deadline");

    assert!(!gate.is_closed());
    let refusal = read_ownership_drain(&runtime, &coordination, &domain, &relay)
        .expect_err("an ended hold has no drain to read");
    assert!(
        matches!(
            refusal.current_context(),
            EntityGateOperationError::NotHeld { .. }
        ),
        "the drain of an ended hold reads {refusal:?}"
    );
}

/// The end of a hold is asked for once. The hold then stays until it is released, no deadline ends
/// it, and its coordinator can neither read its drain nor engage it again.
#[nervix_primitives::test(start_paused = true)]
async fn an_ending_hold_stays_until_its_release_and_is_not_taken_up_again() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let relay = named::<RelayName>("events");
    let coordination = coordination("leader-a", 7, 1);
    let gate = engage_ownership_hold(
        &runtime,
        &coordination,
        &domain,
        &relay,
        Instant::now() + Duration::from_millis(25),
    )
    .await;
    assert_eq!(
        runtime.ownership_holds(),
        vec![OwnershipHold {
            held_for: coordination.clone(),
            domain: domain.clone(),
            targets: EntityGateTargets::Entities(Vec::new()),
        }]
    );

    assert!(runtime.begin_ownership_hold_end(&coordination));
    assert!(
        !runtime.begin_ownership_hold_end(&coordination),
        "the end of one hold is asked for once"
    );
    nervix_primitives::time::advance(Duration::from_secs(60)).await;
    for _ in 0..16 {
        nervix_primitives::task::yield_now().await;
    }
    assert!(runtime.entity_gate_operation_is_held(&coordination));
    assert!(gate.is_closed());
    let refusal = read_ownership_drain(&runtime, &coordination, &domain, &relay)
        .expect_err("a hold whose end was asked for is not taken up again");
    assert!(
        matches!(
            refusal.current_context(),
            EntityGateOperationError::LeaseEnded { .. }
        ),
        "the drain of an ending hold reads {refusal:?}"
    );

    runtime
        .release_entity_gate_operation(&coordination, &domain)
        .await
        .assured("the ending hold releases");
    assert!(!gate.is_closed());
    assert!(runtime.ownership_holds().is_empty());
    assert!(runtime.ownership_hold(&coordination).is_none());
    assert!(!runtime.begin_ownership_hold_end(&coordination));
}

/// Only a planned move's hold outlasts its deadline: reading the drain of an alteration's hold
/// leaves it deadline-bound, and no planned move keeps it.
#[nervix_primitives::test(start_paused = true)]
async fn reading_the_drain_of_an_alteration_leaves_its_hold_deadline_bound() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let relay = named::<RelayName>("events");
    let coordination = coordination("leader-a", 7, 1);
    let targets = EntityGateTargets::Entities(Vec::new());
    runtime
        .engage_entity_gate_operation(
            &coordination,
            &domain,
            std::slice::from_ref(&relay),
            &targets,
            EntityGatePurpose::ModelAlteration,
            EntityGateLease {
                deadline: Instant::now() + Duration::from_millis(25),
                reason: "an alteration",
            },
        )
        .await
        .assured("the alteration's hold engages");
    runtime
        .entity_gate_operation_drain_status(
            &coordination,
            &domain,
            std::slice::from_ref(&relay),
            &targets,
            EntityGatePurpose::ModelAlteration,
            EntityDrainStep::Settle,
        )
        .assured("the alteration reads its drain");
    assert!(runtime.ownership_holds().is_empty());
    assert!(runtime.ownership_hold(&coordination).is_none());

    nervix_primitives::time::timeout(Duration::from_secs(1), async {
        while runtime.entity_gate_operation_is_held(&coordination) {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .assured("the alteration's hold ends at its deadline");
}

/// A lease that a handoff left held, with a deadline past the node's stop, ends with the
/// runtime: teardown releases its hold, so nothing of it is left to retain the ingestor control
/// it quiesced, or what that control holds, after the runtime stopped.
#[nervix_primitives::test]
async fn runtime_shutdown_ends_an_entity_gate_lease_held_past_its_stop() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let relay = named::<RelayName>("events");
    let ingestor = named::<IngestorName>("events_source");
    let coordination = coordination("coordinator-a", 7, 43);

    let fanout = RelayBoundaryFanout::unparametrized_with_capacity(nonzero_capacity(2));
    let gate = fanout.dispatch_gate();
    runtime.inner.relay_boundary_fanouts.insert(
        DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, relay.clone()),
        fanout,
    );
    let key = DomainNodeUnitRef::new(
        DomainNodeRef::node_in(domain.clone(), ModelKind::Ingestor, ingestor.clone()),
        Unit::SINGLE,
    );
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let task = nervix_primitives::task::spawn(async move {
        let _ = shutdown_rx.wait_for(|shutdown| *shutdown).await;
    });
    runtime.inner.ingestors.insert(
        key.clone(),
        IngestorRuntime {
            shutdown: StdArc::new(shutdown_tx),
            cut: CancellationToken::new(),
            parametrized: Vec::new(),
            tasks: vec![task],
            endpoint_intake: None,
            domain_offsets: None,
        },
    );
    runtime.inner.ingestor_quiescence.insert(
        key.clone(),
        test_ingestor_quiesce_control(&runtime, &domain, &ingestor, IngestQuiesceMode::Suspend),
    );
    let affected = NodeRef {
        kind: ModelKind::Ingestor,
        identifier: ModelName::from(&ingestor.clone()),
    };
    runtime
        .engage_entity_gate_operation(
            &coordination,
            &domain,
            std::slice::from_ref(&relay),
            &nervix_models::EntityGateTargets::Entities((std::slice::from_ref(&affected)).to_vec()),
            EntityGatePurpose::OwnershipHandoff,
            EntityGateLease {
                deadline: Instant::now() + Duration::from_secs(3600),
                reason: "a lease past the node's stop",
            },
        )
        .await
        .expect("the handoff gate should engage");
    let quiesced = runtime
        .inner
        .ingestor_quiescence
        .get(&key)
        .map(|control| control.value().clone())
        .expect("the engaged ingestor keeps its quiesce control");
    assert!(runtime.entity_gate_operation_is_held(&coordination));
    assert!(gate.is_closed());
    assert_eq!(
        quiesced.cause(),
        Some(IngestorQuiesceCause::OwnershipHandoff)
    );

    runtime.shutdown().await;

    assert!(
        !runtime.entity_gate_operation_is_held(&coordination),
        "runtime teardown must end the lease it holds"
    );
    assert!(
        !gate.is_closed(),
        "the ended lease reopens the relay it fenced"
    );
    assert_eq!(
        quiesced.cause(),
        Some(IngestorQuiesceCause::Shutdown),
        "the terminating node closed its intake, so its ingestor stays quiesced for its stop"
    );
    assert!(
        quiesced.release(IngestorQuiesceCause::Shutdown),
        "the node's closed intake quiesced the ingestor for its stop"
    );
    assert_eq!(
        quiesced.cause(),
        None,
        "the ended lease released the ingestor it quiesced: with the stop's own reason set aside, \
         nothing holds it"
    );

    runtime
        .stop_ingestor(&domain, &ingestor)
        .await
        .expect("test ingestor should stop");
}

/// An engagement still waiting for its relays when the runtime stops ends with the stop: its
/// waiter learns why, the relay it fenced reopens, and nothing is left registered.
#[nervix_primitives::test]
async fn runtime_shutdown_ends_an_engagement_still_waiting_for_its_relays() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let relay = named::<RelayName>("events");
    let coordination = coordination("leader-a", 12, 1);
    let fanout = RelayBoundaryFanout::unparametrized_with_capacity(nonzero_capacity(2));
    let gate = fanout.dispatch_gate();
    runtime.inner.relay_boundary_fanouts.insert(
        DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, relay.clone()),
        fanout,
    );
    let dispatch = gate.acquire_dispatch().await;
    let request = nervix_primitives::task::spawn({
        let runtime = runtime.clone();
        let domain = domain.clone();
        let relay = relay.clone();
        let coordination = coordination.clone();
        async move {
            runtime
                .engage_entity_gate_operation(
                    &coordination,
                    &domain,
                    &[relay],
                    &nervix_models::EntityGateTargets::Entities(Vec::new()),
                    EntityGatePurpose::ModelAlteration,
                    EntityGateLease {
                        deadline: Instant::now() + Duration::from_secs(3600),
                        reason: "an engagement the stop interrupts",
                    },
                )
                .await
        }
    });
    while !gate.is_closed() {
        nervix_primitives::task::consume_budget().await;
        nervix_primitives::task::yield_now().await;
    }

    runtime.shutdown().await;

    let outcome = request
        .await
        .expect("the engagement request must not panic");
    let Err(failure) = outcome else {
        panic!("an engagement the stop interrupted is never held");
    };
    assert!(matches!(
        failure.current_context(),
        EntityGateOperationError::RuntimeStopped { domain: stopped } if stopped == &domain
    ));
    assert!(
        !gate.is_closed(),
        "the interrupted engagement reopens the relay it fenced"
    );
    assert!(runtime.inner.entity_gate_holds.get(&coordination).is_none());
    drop(dispatch);
}

/// A runtime that has stopped engages no new gate, and a peer that asked learns that the
/// operation failed rather than that it addressed a hold this node never had.
#[nervix_primitives::test]
async fn a_stopped_runtime_refuses_a_new_entity_gate_engagement() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let coordination = coordination("leader-a", 13, 1);
    runtime.shutdown().await;

    let Err(refusal) = runtime
        .engage_entity_gate_operation(
            &coordination,
            &domain,
            &[],
            &nervix_models::EntityGateTargets::Entities(Vec::new()),
            EntityGatePurpose::OwnershipHandoff,
            EntityGateLease {
                deadline: Instant::now() + Duration::from_secs(5),
                reason: "an engagement after the stop",
            },
        )
        .await
    else {
        panic!("a stopped runtime must refuse the engagement");
    };
    assert!(matches!(
        refusal.current_context(),
        EntityGateOperationError::RuntimeStopped { domain: stopped } if stopped == &domain
    ));
    assert!(matches!(
        refusal.current_context().as_remote_failure(
            nervix_interconnect::RemoteOperationSubject::Domain {
                domain: domain.clone(),
            }
        ),
        nervix_interconnect::RemoteOperationFailure::Failed { .. }
    ));
    assert!(runtime.inner.entity_gate_holds.get(&coordination).is_none());
}

#[nervix_primitives::test]
async fn equal_operation_ids_from_different_coordinators_fence_each_requested_relay() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let first_relay = named::<RelayName>("first_events");
    let second_relay = named::<RelayName>("second_events");
    let first_coordination = coordination("leader-a", 10, 1);
    let second_coordination = coordination("leader-b", 20, 1);
    let first_fanout = RelayBoundaryFanout::unparametrized_with_capacity(nonzero_capacity(2));
    let first_gate = first_fanout.dispatch_gate();
    runtime.inner.relay_boundary_fanouts.insert(
        DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, first_relay.clone()),
        first_fanout,
    );
    let second_fanout = RelayBoundaryFanout::unparametrized_with_capacity(nonzero_capacity(2));
    let second_gate = second_fanout.dispatch_gate();
    runtime.inner.relay_boundary_fanouts.insert(
        DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, second_relay.clone()),
        second_fanout,
    );

    runtime
        .engage_entity_gate_operation(
            &first_coordination,
            &domain,
            std::slice::from_ref(&first_relay),
            &nervix_models::EntityGateTargets::Entities(Vec::new()),
            EntityGatePurpose::ModelAlteration,
            EntityGateLease {
                deadline: Instant::now() + Duration::from_secs(5),
                reason: "first coordinator",
            },
        )
        .await
        .expect("the first coordinator hold should engage");
    runtime
        .engage_entity_gate_operation(
            &second_coordination,
            &domain,
            std::slice::from_ref(&second_relay),
            &nervix_models::EntityGateTargets::Entities(Vec::new()),
            EntityGatePurpose::ModelAlteration,
            EntityGateLease {
                deadline: Instant::now() + Duration::from_secs(5),
                reason: "replacement coordinator",
            },
        )
        .await
        .expect("a successful second coordinator hold should engage its complete scope");

    assert!(first_gate.is_closed());
    assert!(second_gate.is_closed());
}

#[nervix_primitives::test]
async fn concurrent_coordinators_with_equal_sequences_hold_independent_scopes() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let first_relay = named::<RelayName>("first_events");
    let second_relay = named::<RelayName>("second_events");
    let first_coordination = coordination("leader-a", 10, 1);
    let second_coordination = coordination("leader-b", 20, 1);
    let first_fanout = RelayBoundaryFanout::unparametrized_with_capacity(nonzero_capacity(2));
    let first_gate = first_fanout.dispatch_gate();
    runtime.inner.relay_boundary_fanouts.insert(
        DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, first_relay.clone()),
        first_fanout,
    );
    let second_fanout = RelayBoundaryFanout::unparametrized_with_capacity(nonzero_capacity(2));
    let second_gate = second_fanout.dispatch_gate();
    runtime.inner.relay_boundary_fanouts.insert(
        DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, second_relay.clone()),
        second_fanout,
    );

    let targets = EntityGateTargets::default();
    let first = runtime.engage_entity_gate_operation(
        &first_coordination,
        &domain,
        std::slice::from_ref(&first_relay),
        &targets,
        EntityGatePurpose::ModelAlteration,
        EntityGateLease {
            deadline: Instant::now() + Duration::from_secs(5),
            reason: "first concurrent coordinator",
        },
    );
    let second = runtime.engage_entity_gate_operation(
        &second_coordination,
        &domain,
        std::slice::from_ref(&second_relay),
        &targets,
        EntityGatePurpose::ModelAlteration,
        EntityGateLease {
            deadline: Instant::now() + Duration::from_secs(5),
            reason: "second concurrent coordinator",
        },
    );
    let (first, second) = tokio::join!(first, second);

    first.expect("the first concurrent hold should engage");
    second.expect("the second concurrent hold should engage");
    assert!(first_gate.is_closed());
    assert!(second_gate.is_closed());
}

#[nervix_primitives::test]
async fn receiver_finishes_engagement_after_the_coordinator_request_is_cancelled() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let relay = named::<RelayName>("events");
    let coordination = coordination("leader-a", 10, 1);
    let fanout = RelayBoundaryFanout::unparametrized_with_capacity(nonzero_capacity(2));
    let gate = fanout.dispatch_gate();
    runtime.inner.relay_boundary_fanouts.insert(
        DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, relay.clone()),
        fanout,
    );
    let dispatch = gate.acquire_dispatch().await;
    let request = nervix_primitives::task::spawn({
        let runtime = runtime.clone();
        let domain = domain.clone();
        let relay = relay.clone();
        let coordination = coordination.clone();
        async move {
            runtime
                .engage_entity_gate_operation(
                    &coordination,
                    &domain,
                    &[relay],
                    &nervix_models::EntityGateTargets::Entities(Vec::new()),
                    EntityGatePurpose::ModelAlteration,
                    EntityGateLease {
                        deadline: Instant::now() + Duration::from_secs(5),
                        reason: "coordinator request cancellation regression",
                    },
                )
                .await
        }
    });
    while !gate.is_closed() {
        nervix_primitives::task::consume_budget().await;
        nervix_primitives::task::yield_now().await;
    }

    request.abort();
    assert_eq!(
        request.await.err(),
        Some(nervix_primitives::task::Cancelled),
        "the simulated coordinator request should be cancelled"
    );
    drop(dispatch);

    nervix_primitives::time::timeout(
        Duration::from_secs(1),
        runtime.engage_entity_gate_operation(
            &coordination,
            &domain,
            std::slice::from_ref(&relay),
            &nervix_models::EntityGateTargets::Entities(Vec::new()),
            EntityGatePurpose::ModelAlteration,
            EntityGateLease {
                deadline: Instant::now() + Duration::from_secs(5),
                reason: "same operation retry after coordinator loss",
            },
        ),
    )
    .await
    .expect("the receiver-owned engagement should finish after request cancellation")
    .expect("the same operation retry should observe the completed hold");
    assert!(runtime.entity_gate_operation_is_held(&coordination));
    assert!(gate.is_closed());
}

#[nervix_primitives::test]
async fn retries_require_the_same_scope_and_stale_operations_cannot_observe_or_release_it() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let held_relay = named::<RelayName>("held_events");
    let conflicting_relay = named::<RelayName>("conflicting_events");
    let current = coordination("leader-a", 11, 1);
    let prior_incarnation = coordination("leader-a", 10, 1);
    let held_fanout = RelayBoundaryFanout::unparametrized_with_capacity(nonzero_capacity(2));
    let held_gate = held_fanout.dispatch_gate();
    runtime.inner.relay_boundary_fanouts.insert(
        DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, held_relay.clone()),
        held_fanout,
    );
    let conflicting_fanout = RelayBoundaryFanout::unparametrized_with_capacity(nonzero_capacity(2));
    let conflicting_gate = conflicting_fanout.dispatch_gate();
    runtime.inner.relay_boundary_fanouts.insert(
        DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, conflicting_relay.clone()),
        conflicting_fanout,
    );
    let lease = || EntityGateLease {
        deadline: Instant::now() + Duration::from_secs(5),
        reason: "scope identity regression",
    };

    runtime
        .engage_entity_gate_operation(
            &current,
            &domain,
            std::slice::from_ref(&held_relay),
            &nervix_models::EntityGateTargets::Entities(Vec::new()),
            EntityGatePurpose::ModelAlteration,
            lease(),
        )
        .await
        .expect("the current operation should engage");
    runtime
        .engage_entity_gate_operation(
            &current,
            &domain,
            &[held_relay.clone(), held_relay.clone()],
            &nervix_models::EntityGateTargets::Entities(Vec::new()),
            EntityGatePurpose::ModelAlteration,
            lease(),
        )
        .await
        .expect("a retry with the same canonical scope should succeed");

    let conflict = runtime
        .engage_entity_gate_operation(
            &current,
            &domain,
            std::slice::from_ref(&conflicting_relay),
            &nervix_models::EntityGateTargets::Entities(Vec::new()),
            EntityGatePurpose::ModelAlteration,
            lease(),
        )
        .await;
    assert!(conflict.is_err());
    assert!(!conflicting_gate.is_closed());
    runtime
        .entity_gate_operation_drain_status(
            &current,
            &domain,
            std::slice::from_ref(&held_relay),
            &nervix_models::EntityGateTargets::Entities(Vec::new()),
            EntityGatePurpose::ModelAlteration,
            EntityDrainStep::Settle,
        )
        .expect("the exact operation and scope should report status");
    assert!(
        runtime
            .entity_gate_operation_drain_status(
                &prior_incarnation,
                &domain,
                std::slice::from_ref(&held_relay),
                &nervix_models::EntityGateTargets::Entities(Vec::new()),
                EntityGatePurpose::ModelAlteration,
                EntityDrainStep::Settle,
            )
            .is_err()
    );

    runtime
        .release_entity_gate_operation(&prior_incarnation, &domain)
        .await
        .expect("a stale release should be idempotent");
    assert!(runtime.entity_gate_operation_is_held(&current));
    assert!(held_gate.is_closed());
    runtime
        .release_entity_gate_operation(&current, &domain)
        .await
        .expect("the exact operation should release");
    assert!(!held_gate.is_closed());
}

#[nervix_primitives::test]
async fn releasing_one_coordinator_preserves_an_overlapping_ownership_freeze() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let affected = NodeRef {
        kind: ModelKind::Deduplicator,
        identifier: named("deduplicate_events"),
    };
    let entity = affected.clone().in_domain(&domain);
    let targets = EntityGateTargets::Units(vec![NodeUnitRef::new(affected, Unit::SINGLE)]);
    let first = coordination("leader-a", 10, 1);
    let second = coordination("leader-b", 20, 1);
    let lease = || EntityGateLease {
        deadline: Instant::now() + Duration::from_secs(5),
        reason: "overlapping ownership freeze regression",
    };

    runtime
        .engage_entity_gate_operation(
            &first,
            &domain,
            &[],
            &targets,
            EntityGatePurpose::OwnershipHandoff,
            lease(),
        )
        .await
        .expect("the first ownership hold should engage");
    runtime
        .engage_entity_gate_operation(
            &second,
            &domain,
            &[],
            &targets,
            EntityGatePurpose::OwnershipHandoff,
            lease(),
        )
        .await
        .expect("the replacement coordinator ownership hold should engage");

    for coordination in [&first, &second] {
        assert!(
            runtime
                .entity_gate_operation_drain_status(
                    coordination,
                    &domain,
                    &[],
                    &targets,
                    EntityGatePurpose::OwnershipHandoff,
                    EntityDrainStep::Settle,
                )
                .expect("each exact hold reports its drain and installs its freeze")
                .is_drained()
        );
    }

    runtime
        .release_entity_gate_operation(&first, &domain)
        .await
        .expect("the first ownership hold should release");
    assert!(!runtime.ownership_handoff_entity_is_frozen_by(&entity, &first));
    assert!(runtime.ownership_handoff_entity_is_frozen_by(&entity, &second));
    assert!(runtime.ownership_handoff_entity_is_frozen(&entity));

    runtime
        .release_entity_gate_operation(&second, &domain)
        .await
        .expect("the replacement ownership hold should release");
    assert!(!runtime.ownership_handoff_entity_is_frozen(&entity));
}

#[nervix_primitives::test(start_paused = true)]
async fn preceding_lease_expiry_does_not_release_a_reengaged_hold() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let relay = named::<RelayName>("events");
    let coordination = coordination("leader-a", 10, 1);
    let fanout = RelayBoundaryFanout::unparametrized_with_capacity(nonzero_capacity(2));
    let gate = fanout.dispatch_gate();
    runtime.inner.relay_boundary_fanouts.insert(
        DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, relay.clone()),
        fanout,
    );

    runtime
        .engage_entity_gate_operation(
            &coordination,
            &domain,
            std::slice::from_ref(&relay),
            &nervix_models::EntityGateTargets::Entities(Vec::new()),
            EntityGatePurpose::ModelAlteration,
            EntityGateLease {
                deadline: Instant::now() + Duration::from_millis(10),
                reason: "preceding lease",
            },
        )
        .await
        .expect("the preceding hold should engage");
    runtime
        .release_entity_gate_operation(&coordination, &domain)
        .await
        .expect("the preceding hold should release");
    runtime
        .engage_entity_gate_operation(
            &coordination,
            &domain,
            std::slice::from_ref(&relay),
            &nervix_models::EntityGateTargets::Entities(Vec::new()),
            EntityGatePurpose::ModelAlteration,
            EntityGateLease {
                deadline: Instant::now() + Duration::from_secs(1),
                reason: "replacement lease",
            },
        )
        .await
        .expect("the replacement hold should engage");

    nervix_primitives::time::advance(Duration::from_millis(11)).await;
    nervix_primitives::task::yield_now().await;

    assert!(runtime.entity_gate_operation_is_held(&coordination));
    assert!(gate.is_closed());
}

#[test]
fn emitter_entity_pause_gates_every_input_relay() {
    let emitter = CreateEmitter {
        labels: Default::default(),
        memory_request: None,
        instances: nervix_models::EmitterInstances::ONE,
        name: named("combined_emitter"),
        from: ProcessorInputs::new(
            vec![named("source_b"), named("source_a")],
            vec![ProcessorInputWhere {
                relay: named("source_b"),
                where_clause: nervix_plexus::parse_expression("input.seq > 0")
                    .expect("the source predicate is valid"),
            }],
        ),
        body: nervix_models::EmitterBody::Codec {
            codec: named("event_codec"),
        },
        envelope: Box::new(nervix_models::EmitterEnvelope::default()),
        connector: Box::new(EmitterEntity::ZeroMq(ZeroMqEmitter::Push(
            ZeroMqPushEmitter {
                mode: nervix_models::ZeroMqPushPublishingMode::NoAck {
                    retry_policy: nervix_models::EmitterRetryPolicy {
                        pacing: RetryPolicy {
                            backoff: "250ms".to_string(),
                            max_backoff: "30s".to_string(),
                        },
                        give_up_after: None,
                        lost_in_flight: None,
                    },
                },
                client: named("emitter"),
            },
        ))),
        batch: None,
        flush_policy: FlushPolicy::Immediate,
        error_arms: nervix_models::ErrorArms::NONE,
        mode: AckMode::Attached,
        construction: nervix_models::RouteConstruction::default(),
        materialized_state: Vec::new(),
    };
    let input_relay = |name: &str| {
        scheduled_model(nervix_models::Model::Relay(CreateRelay {
            labels: Default::default(),
            memory_request: None,
            name: named(name),
            schema: named("event"),
            buffer: nonzero!(2usize),
            parametrization: RelayParametrization::unparametrized(),
            materialized_state: None,
        }))
    };
    let mut schedule = ScheduledDomain::new(
        domain("testing"),
        vec![
            scheduled_model(nervix_models::Model::Schema(nervix_models::CreateSchema {
                labels: Default::default(),
                name: named("event"),
                fields: vec![nervix_models::SchemaField {
                    name: named("seq"),
                    ty: nervix_models::ParseAsType::I64,
                    optional: false,
                    sensitive: false,
                }],
            })),
            scheduled_model(nervix_models::Model::Codec(nervix_models::CreateCodec {
                labels: Default::default(),
                name: named("event_codec"),
                wire_format: nervix_models::CodecWireFormat::Syslog,
                schema: named("event"),
                encoding_rules: Vec::new(),
            })),
            scheduled_model(nervix_models::Model::ClientZeroMq(
                nervix_models::CreateClientZeroMq {
                    labels: Default::default(),
                    name: named("emitter"),
                    mount: None,
                    config: Default::default(),
                },
            )),
            input_relay("source_a"),
            input_relay("source_b"),
            scheduled_model(nervix_models::Model::Emitter(emitter.clone())),
        ],
        Vec::new(),
    );
    let entity = NodeRef {
        kind: ModelKind::Emitter,
        identifier: ModelName::from(&emitter.name),
    };
    let emitter_node = ClusterNodeName::parse("node-2").expect("valid name");
    schedule
        .placement
        .of_mut(&entity)
        .expect("test schedule must contain its emitter")
        .place_every_unit(Some(emitter_node.clone()), vec![emitter_node]);

    assert_eq!(
        crate::registry::entity_pause_relays_for_schedule(&schedule.schedule, &[entity]),
        vec![named("source_a"), named("source_b")]
    );
    let activation =
        DomainActivationPlan::from_scheduled_nodes(&domain("testing"), &schedule.schedule.nodes)
            .expect("the test schedule has planned schemas and relays");
    let emitter_plans = EmitterExecutionPlans::from_scheduled_nodes(
        &schedule.schedule.nodes,
        &schedule.placement,
        &activation,
    )
    .expect("the test emitter has a matching client and inputs");
    let planned = emitter_plans
        .emitter(&emitter.name)
        .expect("the scheduled emitter has one plan");
    assert_eq!(
        planned
            .inputs
            .iter()
            .map(|input| input.relay.as_str())
            .collect::<Vec<_>>(),
        ["source_b", "source_a"]
    );
    assert!(planned.inputs[0].from_where.is_some());
    assert!(planned.inputs[1].from_where.is_none());
    let revision = ExecutionRevision::from_scheduled(&schedule)
        .assured("the emitter fixture produces a complete revision");
    let remote_consumers = Runtime::remote_runtime_consumers_for_revision(
        &revision,
        &ClusterNodeName::parse("node-1").expect("valid name"),
    );
    let mut the_emitter = RemoteRuntimeConsumers::default();
    the_emitter.add(
        Some(&ClusterNodeName::parse("node-2").expect("valid name")),
        &NodeRef::new(ModelKind::Emitter, ModelName::from(&emitter.name)),
        planned.mode,
        ReadUnits::Every,
    );
    assert_eq!(remote_consumers.len(), 2);
    for relay in [named::<RelayName>("source_a"), named("source_b")] {
        assert_eq!(
            remote_consumers.get(&relay),
            Some(&the_emitter),
            "every emitter input has the emitter's node as its remote reader"
        );
    }
}

#[test]
fn ownership_handoff_keeps_internal_moved_group_relays_open() {
    let relay = |name: &str| {
        scheduled_model(nervix_models::Model::Relay(CreateRelay {
            labels: Default::default(),
            memory_request: None,
            name: named(name),
            schema: named("event"),
            buffer: nonzero!(2usize),
            parametrization: RelayParametrization::unparametrized(),
            materialized_state: None,
        }))
    };
    let schedule = ScheduledDomain::new(
        domain("testing"),
        vec![
            relay("inbound"),
            relay("corridor_stage"),
            relay("outbound"),
            test_junction("corridor_source", "inbound", "corridor_stage"),
            test_junction("corridor_emitter", "corridor_stage", "outbound"),
        ],
        Vec::new(),
    );
    let affected = ["corridor_source", "corridor_emitter"].map(|name| NodeRef {
        kind: ModelKind::Junction,
        identifier: named(name),
    });

    assert_eq!(
        crate::registry::entity_pause_relays_for_schedule(&schedule.schedule, &affected),
        vec![named("corridor_stage"), named("inbound")]
    );
    assert_eq!(
        crate::registry::ownership_handoff_relays(
            &schedule,
            &affected.map(|node| NodeUnitRef::new(node, Unit::SINGLE)),
        ),
        vec![named("inbound")]
    );
}

/// Two junctions one node runs, `first` feeding `second` through `between`. A move of both closes
/// `incoming`, which `first` reads, and leaves `between` open, so what `first` still holds reaches
/// `second`.
struct MovedPair {
    runtime: Runtime,
    domain: DomainName,
    gate: GateOperation,
    held: [RelayName; 1],
    targets: EntityGateTargets,
    incoming: RelayBoundaryFanout,
    between: RelayBoundaryFanout,
}

impl MovedPair {
    async fn held() -> Self {
        Self::held_to_move(["first", "second"].map(Self::junction).to_vec()).await
    }

    /// The same node while the hold of a move that takes `moved` along closes `incoming`.
    async fn held_to_move(moved: Vec<NodeRef>) -> Self {
        let runtime = Runtime::default();
        let domain = domain("default");
        let mut nodes = test_event_relays(&["incoming", "between", "result"]);
        nodes.push(test_junction("first", "incoming", "between"));
        nodes.push(test_junction("second", "between", "result"));
        install_test_domain_execution(&runtime, &domain, nodes, DomainRoutingSnapshot::default());
        let [incoming, between] = ["incoming", "between"].map(|relay| {
            let fanout = RelayBoundaryFanout::unparametrized_with_capacity(nonzero_capacity(2));
            runtime.inner.relay_boundary_fanouts.insert(
                DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, named::<RelayName>(relay)),
                fanout.clone(),
            );
            fanout
        });
        let pair = Self {
            gate: coordination("leader-a", 10, 1),
            held: [named("incoming")],
            targets: EntityGateTargets::Units(
                moved
                    .into_iter()
                    .map(|node| NodeUnitRef::new(node, Unit::SINGLE))
                    .collect(),
            ),
            runtime,
            domain,
            incoming,
            between,
        };
        pair.runtime
            .engage_entity_gate_operation(
                &pair.gate,
                &pair.domain,
                &pair.held,
                &pair.targets,
                EntityGatePurpose::OwnershipHandoff,
                EntityGateLease {
                    deadline: Instant::now() + Duration::from_secs(60),
                    reason: "a planned move",
                },
            )
            .await
            .assured("the planned move's hold engages");
        assert!(pair.incoming.dispatch_gate().is_closed());
        assert!(
            !pair.between.dispatch_gate().is_closed(),
            "what `first` still holds reaches `second` through the relay between them"
        );
        pair
    }

    fn junction(name: &str) -> NodeRef {
        NodeRef::new(ModelKind::Junction, named::<ModelName>(name))
    }

    fn counters(&self, junction: &str) -> Arc<NodeQuiesceCounters> {
        self.runtime
            .node_quiesce_counters(&self.domain, Self::junction(junction))
    }

    fn relay(&self, relay: &str) -> &RelayBoundaryFanout {
        match relay {
            "incoming" => &self.incoming,
            "between" => &self.between,
            other => panic!("the fixture runs no relay '{other}'"),
        }
    }

    /// The queue `junction` reads `relay` through, registered with its work counters as its task
    /// registers it.
    fn reader(&self, junction: &str, relay: &str) -> (NodeQuiesceInputs, RelayRuntimeFanIn) {
        let input = self
            .relay(relay)
            .register_reader(&Self::junction(junction), AckMode::Attached);
        let queue = (named(relay), input.backlog());
        (
            NodeQuiesceInputs::register(self.counters(junction), [queue]),
            input,
        )
    }

    /// `relay` admits a batch, which its sender no longer counts. The batch stays on its way through
    /// the relay until [`Self::hand_on`] takes it on.
    fn admit(&self, relay: &str) -> RelayTransitStay {
        RelayTransitStay::begin(self.relay(relay).transit().clone())
    }

    /// `relay` hands the batch it admitted on to every junction that reads it.
    async fn hand_on(&self, relay: &str, admitted: RelayTransitStay) {
        let fanout = self.relay(relay);
        let readers = fanout
            .registered_readers(Unit::SINGLE)
            .into_iter()
            .map(|(node, mode)| RoutedReader { node, mode })
            .collect::<Vec<_>>();
        let reached = RoutedTestBatch {
            runtime: &self.runtime,
            domain: &self.domain,
            relay: &named(relay),
            services: &test_services_of(fanout.clone()),
            batch: &quiesce_test_batch(),
            readers: &readers,
        }
        .enter()
        .await;
        assert_eq!(reached, Ok(Reached::All));
        drop(admitted);
    }

    /// What the hold holds, as the last step of its drain reads it.
    fn read(&self) -> EntityDrainStatus {
        self.runtime
            .entity_gate_operation_drain_status(
                &self.gate,
                &self.domain,
                &self.held,
                &self.targets,
                EntityGatePurpose::OwnershipHandoff,
                EntityDrainStep::Settle,
            )
            .assured("the hold is engaged")
    }

    /// Drains the hold up to `step`, as a participant asked for it does.
    async fn drain(&self, step: EntityDrainStep) -> EntityDrainStatus {
        let question = EntityDrainRequest {
            coordination: question_identity(),
            operation: self.gate.clone(),
            domain: self.domain.clone(),
            step,
        };
        let held = self
            .runtime
            .entity_drain(&question)
            .assured("the question names the engaged hold");
        self.runtime
            .drain_held_entity_gate(held, |_, _, _| Ok(()), |_| {})
            .await
            .assured("the hold stays engaged while it drains")
    }

    fn frozen(&self) -> [bool; 2] {
        ["first", "second"].map(|name| {
            let junction = Self::junction(name).in_domain(&self.domain);
            self.runtime.ownership_handoff_entity_is_frozen(&junction)
        })
    }
}

/// A batch that leaves one moved junction for the next passes through the relay between them, which
/// the move leaves open. The hold counts it at every stage of the way: in the relay, in the queue of
/// the second junction, and as that junction's work. Both junctions freeze only after it.
#[nervix_primitives::test]
async fn a_planned_moves_hold_follows_a_batch_through_a_relay_it_leaves_open() {
    let pair = MovedPair::held().await;
    let (_registered, mut input) = pair.reader("second", "between");

    let admitted = pair.admit("between");
    let in_transit = pair.read();
    assert_eq!(
        [
            in_transit.buffered_relay_batches,
            in_transit.node_work_items
        ],
        [1, 0],
        "the relay holds the batch, and neither junction counts it"
    );

    pair.hand_on("between", admitted).await;
    let queued = pair.read();
    assert_eq!(
        [queued.buffered_relay_batches, queued.node_work_items],
        [1, 0],
        "the batch waits in the queue of `second`, which has not taken it"
    );

    let taken = input.try_recv_with_quiesce(Some(&pair.counters("second")));
    let in_hand = pair.read();
    assert_eq!(
        [in_hand.buffered_relay_batches, in_hand.node_work_items],
        [0, 1],
        "`second` has the batch in hand"
    );
    assert_eq!(pair.frozen(), [false, false]);

    drop(taken);
    assert!(pair.read().is_drained());
    assert_eq!(pair.frozen(), [true, true]);
}

/// `beside` reads a relay next to a moved junction and stays where it is. It can take as long as it
/// likes, or wait for the very hold that moves the junction, so its backlog keeps no moved junction
/// from freezing, whether the hold closed the relay or left it open.
#[nervix_primitives::test]
async fn a_planned_moves_hold_leaves_the_backlog_of_a_reader_that_stays_out() {
    for (relay, moved) in [("incoming", "first"), ("between", "second")] {
        let pair = MovedPair::held().await;
        let (_registered, mut input) = pair.reader(moved, relay);
        let (_beside, waiting) = pair.reader("beside", relay);

        pair.hand_on(relay, pair.admit(relay)).await;
        assert_eq!(
            pair.read().buffered_relay_batches,
            1,
            "`{moved}` has not taken the batch from `{relay}`"
        );
        drop(input.try_recv_with_quiesce(Some(&pair.counters(moved))));

        assert_eq!(waiting.pending_len(), 1, "`beside` has not taken it either");
        assert!(pair.read().is_drained(), "`{relay}`");
        assert_eq!(pair.frozen(), [true, true]);
    }
}

/// A relay that moves itself waits no longer for a reader that stays than one a moved junction
/// reads. What `beside` has not taken waits in a queue of its own node, which the move leaves there,
/// and what the relay's next owner sends to that node joins the queue behind it.
#[nervix_primitives::test]
async fn a_relay_that_moves_itself_leaves_the_backlog_of_a_reader_that_stays_out() {
    let incoming = NodeRef::new(ModelKind::Relay, named::<ModelName>("incoming"));
    for moved in [
        vec![incoming.clone()],
        vec![incoming.clone(), MovedPair::junction("first")],
    ] {
        let pair = MovedPair::held_to_move(moved).await;
        let (_beside, waiting) = pair.reader("beside", "incoming");

        let admitted = pair.admit("incoming");
        assert_eq!(
            pair.read().buffered_relay_batches,
            1,
            "the relay still has to hand the batch on"
        );
        pair.hand_on("incoming", admitted).await;

        assert_eq!(waiting.pending_len(), 1, "`beside` has not taken the batch");
        assert!(
            pair.read().is_drained(),
            "the batch is with its reader, which the move leaves alone"
        );
        assert!(
            pair.runtime
                .ownership_handoff_entity_is_frozen(&incoming.in_domain(&pair.domain))
        );
        let emptied = pair.drain(EntityDrainStep::EmptyRelays);
        let emptied = nervix_primitives::time::timeout(Duration::from_secs(60), emptied)
            .await
            .assured("a relay that handed everything on is empty");
        assert!(emptied.is_drained());
    }
}

/// A relay empties once it handed everything on. How long its readers take does not matter then: one
/// that stays may have to deliver into a relay the hold closes next.
#[nervix_primitives::test]
async fn a_closed_relay_is_empty_once_it_handed_everything_on() {
    let pair = MovedPair::held().await;
    let (_registered, _input) = pair.reader("first", "incoming");
    let _in_hand = NodeQuiesceWorkGuard::begin(pair.counters("first"));
    let admitted = pair.admit("incoming");
    {
        let mut emptying = std::pin::pin!(pair.drain(EntityDrainStep::EmptyRelays));
        assert!(
            futures_util::poll!(emptying.as_mut()).is_pending(),
            "`incoming` still has a batch to hand on"
        );
        pair.hand_on("incoming", admitted).await;
        let emptied = nervix_primitives::time::timeout(Duration::from_secs(60), emptying)
            .await
            .assured("the drain sees the batch leave `incoming`");
        assert!(emptied.is_drained());
    }
    assert_eq!(pair.frozen(), [false, false]);
    assert!(!pair.read().is_drained(), "`first` still has both batches");
}

/// A participant that handed on what it held freezes nothing, because another one can still hand a
/// batch on to it. It takes that batch in before it settles and freezes.
#[nervix_primitives::test]
async fn a_participant_freezes_its_units_only_once_it_settles() {
    let pair = MovedPair::held().await;

    assert!(pair.drain(EntityDrainStep::HandOn).await.is_drained());
    assert_eq!(pair.frozen(), [false, false]);

    // The owner of `incoming`, another participant, hands its last batch on to `first`.
    let late = NodeQuiesceWorkGuard::begin(pair.counters("first"));
    let mut settling = std::pin::pin!(pair.drain(EntityDrainStep::Settle));
    assert!(
        futures_util::poll!(settling.as_mut()).is_pending(),
        "`first` still has a batch in hand"
    );
    assert_eq!(pair.frozen(), [false, false]);

    drop(late);
    let settled = nervix_primitives::time::timeout(Duration::from_secs(60), settling)
        .await
        .assured("the drain sees the work leave `first`");
    assert!(settled.is_drained());
    assert_eq!(pair.frozen(), [true, true]);
}

/// The records of a moved ingestor can wait in a graph node that drains later in the same hold. So
/// the hand-on step leaves its acknowledgements alone, and the last step waits for them.
#[nervix_primitives::test]
async fn only_the_last_step_waits_for_the_acknowledgements_of_a_moved_ingestor() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let source = NodeUnitRef::new(
        NodeRef::new(ModelKind::Ingestor, named::<ModelName>("source")),
        Unit::SINGLE,
    );
    let tracker = Arc::new(AckRootTracker::default());
    runtime.inner.in_flight_by_ingestor.insert(
        DomainNodeUnitRef::new(source.node.clone().in_domain(&domain), source.unit),
        tracker.clone(),
    );
    let (acks, _completion) = AckSet::tracked_root(tracker);
    let gate = coordination("leader-a", 10, 1);
    runtime
        .engage_entity_gate_operation(
            &gate,
            &domain,
            &[],
            &EntityGateTargets::Units(vec![source]),
            EntityGatePurpose::OwnershipHandoff,
            EntityGateLease {
                deadline: Instant::now() + Duration::from_secs(60),
                reason: "a move of the ingestor",
            },
        )
        .await
        .assured("the planned move's hold engages");
    let drain = async |step| {
        let question = EntityDrainRequest {
            coordination: question_identity(),
            operation: gate.clone(),
            domain: domain.clone(),
            step,
        };
        let held = runtime
            .entity_drain(&question)
            .assured("the question names the engaged hold");
        runtime
            .drain_held_entity_gate(held, |_, _, _| Ok(()), |_| {})
            .await
            .assured("the hold stays engaged while it drains")
    };

    assert!(drain(EntityDrainStep::HandOn).await.is_drained());

    let mut settling = std::pin::pin!(drain(EntityDrainStep::Settle));
    assert!(
        futures_util::poll!(settling.as_mut()).is_pending(),
        "a record the ingestor read is not acknowledged yet"
    );
    acks.ack_success();
    let settled = nervix_primitives::time::timeout(Duration::from_secs(60), settling)
        .await
        .assured("the drain sees the record settle");
    assert!(settled.is_drained());
}

/// A frozen unit starts no work of its own, such as a timer that fell due. It counts the work it does
/// start before it looks, so a drain sees it.
#[test]
fn a_unit_counts_the_work_it_starts_by_itself_unless_it_is_frozen() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let unit = MovedPair::junction("first").in_domain(&domain);
    let counters = runtime.node_quiesce_counters(&domain, unit.node.clone());
    let freeze = OwnershipHandoffFreezeWatch::new(&runtime, unit.clone());

    let work = freeze.begin_own_work(&counters);
    assert!(work.is_some());
    assert_eq!(counters.admitted_work(), 1);
    drop(work);

    let gate = coordination("leader-a", 10, 1);
    let state = runtime
        .inner
        .frozen_ownership_handoff_entities
        .get(&DomainNodeUnitRef::single(unit))
        .map(|state| state.value().clone())
        .assured("the watch registered the unit's freeze");
    state.insert(gate);
    assert!(freeze.begin_own_work(&counters).is_none());
    assert_eq!(counters.admitted_work(), 0);
}

#[test]
fn quiesce_counters_belong_to_one_node_not_to_a_shared_identifier() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let shared = named::<ModelName>("orders");
    let relay = runtime.node_quiesce_counters(&domain, NodeRef::new(ModelKind::Relay, &shared));
    let emitter = runtime.node_quiesce_counters(&domain, NodeRef::new(ModelKind::Emitter, &shared));

    let _work = NodeQuiesceWorkGuard::begin(relay.clone());

    assert_eq!(relay.outstanding_work(), 1);
    assert_eq!(emitter.outstanding_work(), 0);
}
#[nervix_primitives::test(start_paused = true)]
async fn ownership_handoff_expiry_reopens_gates_after_an_unfinished_local_flush() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let relay = named::<RelayName>("events");
    let entity = NodeRef::new(ModelKind::Ingestor, named::<IngestorName>("source"));
    let coordination = coordination("coordinator-a", 7, 42);
    let counters = runtime.node_quiesce_counters(&domain, entity.clone());
    let participant = runtime.force_flush_participant(&domain, counters.clone());
    let fanout = RelayBoundaryFanout::unparametrized_with_capacity(nonzero_capacity(2));
    let dispatch_gate = fanout.dispatch_gate();
    runtime.inner.relay_boundary_fanouts.insert(
        DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, relay.clone()),
        fanout,
    );
    runtime
        .engage_entity_gate_operation(
            &coordination,
            &domain,
            std::slice::from_ref(&relay),
            &nervix_models::EntityGateTargets::Entities((std::slice::from_ref(&entity)).to_vec()),
            EntityGatePurpose::OwnershipHandoff,
            EntityGateLease {
                deadline: Instant::now() + Duration::from_secs(5),
                reason: "unfinished local flush",
            },
        )
        .await
        .expect("closed admission engages while its admitted work remains observable");
    assert!(dispatch_gate.is_closed());
    assert!(runtime.entity_gate_operation_is_held(&coordination));
    let status = runtime
        .entity_gate_operation_drain_status(
            &coordination,
            &domain,
            std::slice::from_ref(&relay),
            &nervix_models::EntityGateTargets::Entities((std::slice::from_ref(&entity)).to_vec()),
            EntityGatePurpose::OwnershipHandoff,
            EntityDrainStep::Settle,
        )
        .expect("the engaged operation reports its pending flush");
    assert_eq!(status.node_work_items, 1);
    assert!(!runtime.entity_gate_operation_owns_unit(
        &coordination,
        &domain,
        &NodeUnitRef::new(entity.clone(), Unit::SINGLE),
        EntityGatePurpose::OwnershipHandoff,
    ));
    let freeze = OwnershipHandoffFreezeWatch::new(&runtime, entity.in_domain(&domain));
    assert!(!freeze.observe().is_frozen());
    nervix_primitives::time::advance(Duration::from_secs(6)).await;
    nervix_primitives::time::timeout(Duration::from_secs(1), async {
        while runtime.entity_gate_operation_is_held(&coordination) {
            nervix_primitives::task::yield_now().await;
        }
    })
    .await
    .expect("the original lease releases its unfinished operation");
    assert!(!dispatch_gate.is_closed());
    assert!(!freeze.observe().is_frozen());
    assert_eq!(counters.force_flush_obligations(), 1);
    drop(participant);
    assert_eq!(counters.force_flush_obligations(), 0);
}

/// A batch an ingestor was still dispatching when its node engaged the hold reaches its route only
/// after the engagement's flush ran. It moves from what the ingestor counted to what the route
/// counts and leaves every count where it was, yet it earns another flush, so it does not rest in
/// the route for as long as the route flushes.
#[nervix_primitives::test]
async fn a_held_gate_flushes_a_batch_its_ingestor_hands_on_after_the_flush() {
    for purpose in [
        EntityGatePurpose::OwnershipHandoff,
        EntityGatePurpose::ModelAlteration,
    ] {
        let runtime = Runtime::default();
        let domain = domain("default");
        let source = NodeRef::new(ModelKind::Ingestor, named::<IngestorName>("source"));
        let coordination = coordination("coordinator-a", 7, 42);
        let counters = runtime.node_quiesce_counters(&domain, source.clone());
        let mut route_flushes = runtime.force_flush_participant(&domain, counters.clone());
        let mut route = OutputBufferQuiesceGauge::new(counters.clone());
        let dispatching = NodeQuiesceWorkGuard::begin(counters.clone());
        runtime
            .engage_entity_gate_operation(
                &coordination,
                &domain,
                &[],
                &EntityGateTargets::Entities(vec![source]),
                purpose,
                EntityGateLease {
                    deadline: Instant::now() + Duration::from_secs(60),
                    reason: "a batch on its way into its route",
                },
            )
            .await
            .assured("the hold of one ingestor engages");
        let held = runtime
            .entity_drain(&EntityDrainRequest {
                coordination: question_identity(),
                operation: coordination,
                domain,
                step: EntityDrainStep::Settle,
            })
            .assured("the question names the hold engaged above");
        let mut draining =
            std::pin::pin!(runtime.drain_held_entity_gate(held, |_, _, _| Ok(()), |_| {}));
        // The engagement's flush and the one the drain requests on its first reading find the
        // route empty.
        for _ in 0..2 {
            let flush = route_flushes
                .pending_completion()
                .assured("the domain's flush coordinator stays open while the test runs")
                .assured("the engagement and the first reading each ask for a flush");
            assert!(flush.complete());
            assert!(futures_util::poll!(draining.as_mut()).is_pending());
        }

        route.add_batch();
        drop(dispatching);
        assert!(futures_util::poll!(draining.as_mut()).is_pending());

        let flush = route_flushes
            .pending_completion()
            .assured("the domain's flush coordinator stays open while the test runs")
            .assured("the batch the route took in earns another flush");
        route.remove_batches(1);
        assert!(flush.complete());
        let drained = draining.await;
        let drained = drained.assured("nothing ends the hold while the test runs");
        assert!(drained.is_drained(), "{purpose:?}");
    }
}

/// A WASM guest keeps a row where no count of its node shows it, and an emitter or a collecting
/// reingestor counts what it took in without saying that it arrived. A record that reaches such a
/// node after the engagement's flush ran still earns another flush, so a moved ingestor that waits
/// for the record's acknowledgement does not wait for the node's own cadence.
#[nervix_primitives::test]
async fn a_held_gate_flushes_a_record_its_graph_node_took_in_after_the_flush() {
    for purpose in [
        EntityGatePurpose::OwnershipHandoff,
        EntityGatePurpose::ModelAlteration,
    ] {
        let runtime = Runtime::default();
        let domain = domain("default");
        let source = NodeRef::new(ModelKind::Ingestor, named::<IngestorName>("source"));
        let guest = NodeRef::new(ModelKind::WasmProcessor, named::<ModelName>("guest"));
        let coordination = coordination("coordinator-a", 7, 42);
        let roots = Arc::new(AckRootTracker::default());
        runtime.inner.in_flight_by_ingestor.insert(
            DomainNodeUnitRef::new(source.in_domain(&domain), Unit::SINGLE),
            roots.clone(),
        );
        let (record, _completion) = AckSet::tracked_root(roots);
        let counters = runtime.node_quiesce_counters(&domain, guest.clone());
        let mut guest_flushes = runtime.force_flush_participant(&domain, counters.clone());
        runtime
            .engage_entity_gate_operation(
                &coordination,
                &domain,
                &[],
                &EntityGateTargets::Entities(vec![source, guest]),
                purpose,
                EntityGateLease {
                    deadline: Instant::now() + Duration::from_secs(60),
                    reason: "a record on its way into a guest",
                },
            )
            .await
            .assured("the hold of an ingestor and the guest behind it engages");
        let held = runtime
            .entity_drain(&EntityDrainRequest {
                coordination: question_identity(),
                operation: coordination,
                domain,
                step: EntityDrainStep::Settle,
            })
            .assured("the question names the hold engaged above");
        let mut draining =
            std::pin::pin!(runtime.drain_held_entity_gate(held, |_, _, _| Ok(()), |_| {}));
        let mut owed = || {
            guest_flushes
                .pending_completion()
                .assured("the domain's flush coordinator stays open while the test runs")
        };
        // The engagement's flush and the one the drain requests on its first reading find the
        // guest empty.
        for _ in 0..2 {
            let flush = owed().assured("the engagement and the first reading each ask for a flush");
            assert!(flush.complete());
            assert!(futures_util::poll!(draining.as_mut()).is_pending());
        }

        let in_hand = NodeQuiesceWorkGuard::begin(counters.clone()).for_taken_in_batch();
        assert!(futures_util::poll!(draining.as_mut()).is_pending());
        assert!(
            owed().is_none(),
            "a flush would pass the record by while it is on its way into the guest"
        );
        drop(in_hand);
        assert!(futures_util::poll!(draining.as_mut()).is_pending());

        let flush = owed().assured("the record the guest keeps earns another flush");
        record.ack_success();
        assert!(flush.complete());
        let drained = draining.await;
        let drained = drained.assured("nothing ends the hold while the test runs");
        assert!(drained.is_drained(), "{purpose:?}");
    }
}

/// A planned move's next phase extends the hold it keeps: the relays the phase adds hold back their
/// producers, a repeated engagement of either phase observes the hold, a scope that is neither is
/// refused, and the release ends every phase's hold.
#[nervix_primitives::test(start_paused = true)]
async fn a_moves_next_phase_extends_its_hold_by_the_relays_and_units_it_adds() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let held_for = coordination("leader-a", 7, 1);
    let mut gates = Vec::new();
    for name in ["first", "second"] {
        let fanout = RelayBoundaryFanout::unparametrized_with_capacity(nonzero_capacity(2));
        gates.push(fanout.dispatch_gate());
        runtime.inner.relay_boundary_fanouts.insert(
            DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, named::<RelayName>(name)),
            fanout,
        );
    }
    let (_, first_units) = moved_units("upstream");
    let (downstream, _) = moved_units("downstream");
    let EntityGateTargets::Units(mut both_units) = first_units.clone() else {
        unreachable!("the move holds units");
    };
    both_units.push(NodeUnitRef::new(downstream, Unit::SINGLE));
    let both_units = EntityGateTargets::Units(both_units);
    let first_phase = [named::<RelayName>("first")];
    let both_phases = [named::<RelayName>("first"), named::<RelayName>("second")];
    let engage = |relays: &'static [&'static str], targets: EntityGateTargets| {
        let runtime = runtime.clone();
        let domain = domain.clone();
        let held_for = held_for.clone();
        async move {
            let relays = relays
                .iter()
                .map(|name| named::<RelayName>(name))
                .collect::<Vec<_>>();
            runtime
                .engage_entity_gate_operation(
                    &held_for,
                    &domain,
                    &relays,
                    &targets,
                    EntityGatePurpose::OwnershipHandoff,
                    EntityGateLease {
                        deadline: Instant::now() + Duration::from_secs(60),
                        reason: "a planned move's phase",
                    },
                )
                .await
        }
    };

    engage(&["first"], first_units.clone())
        .await
        .assured("the move's first phase engages");
    assert!(gates[0].is_closed());
    assert!(!gates[1].is_closed(), "the second phase's relay stays open");

    engage(&["first", "second"], both_units.clone())
        .await
        .assured("the move's second phase extends its hold");
    assert!(gates[1].is_closed(), "the second phase holds its relay");
    engage(&["first"], first_units.clone())
        .await
        .assured("a repeated engagement of the first phase observes the hold");
    assert!(
        engage(&["third"], first_units.clone()).await.is_err(),
        "a scope that is no phase of the hold is refused"
    );
    let read = |relays: &[RelayName], targets: &EntityGateTargets| {
        runtime.entity_gate_operation_drain_status(
            &held_for,
            &domain,
            relays,
            targets,
            EntityGatePurpose::OwnershipHandoff,
            EntityDrainStep::Settle,
        )
    };
    assert!(
        read(&first_phase, &first_units).is_err(),
        "the hold is read by the scope it keeps since its second phase"
    );
    read(&both_phases, &both_units).assured("the extended hold reports its drain");

    runtime
        .release_entity_gate_operation(&held_for, &domain)
        .await
        .assured("the move's release ends its hold");
    assert!(
        gates.iter().all(|gate| !gate.is_closed()),
        "the release reopens the relays of every phase"
    );
}

/// The units of one moved deduplicator, held by a planned move.
fn moved_units(name: &str) -> (NodeRef, EntityGateTargets) {
    let entity = NodeRef::new(ModelKind::Deduplicator, named::<ModelName>(name));
    let targets = EntityGateTargets::Units(vec![NodeUnitRef::new(entity.clone(), Unit::SINGLE)]);
    (entity, targets)
}

/// Has `coordinator` hold `relays` around `processor` for `purpose`, until 30 seconds from now.
async fn hold_processor(
    runtime: &Runtime,
    coordinator: &GateOperation,
    domain: &DomainName,
    relays: &[RelayName],
    processor: &NodeRef,
    purpose: EntityGatePurpose,
) {
    runtime
        .engage_entity_gate_operation(
            coordinator,
            domain,
            relays,
            &EntityGateTargets::Entities(vec![processor.clone()]),
            purpose,
            EntityGateLease {
                deadline: Instant::now() + Duration::from_secs(30),
                reason: "a change of one processor",
            },
        )
        .await
        .expect("the hold closes the processor's relays");
}

/// A WASM processor's relays, which keep 2 and 3 batches for each of its units.
fn counted_relays(runtime: &Runtime, domain: &DomainName) -> [RelayName; 2] {
    [("orders", 2), ("returns", 3)].map(|(relay, capacity)| {
        let relay = named::<RelayName>(relay);
        runtime.inner.relay_boundary_fanouts.insert(
            DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, relay.clone()),
            RelayBoundaryFanout::unparametrized_with_capacity(nonzero_capacity(capacity)),
        );
        relay
    })
}

/// A unit that a WASM state reset reaches finds the gate the reset keeps closed for it, with the
/// batches its closed relays keep for it. It takes no other change's hold for it, and no reset of
/// another scope or of another processor.
#[nervix_primitives::test]
async fn a_unit_finds_the_closed_gate_of_the_reset_that_reaches_it() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let relays = counted_relays(&runtime, &domain);
    let [counter, sibling] = ["counter", "sibling"]
        .map(|processor| NodeRef::new(ModelKind::WasmProcessor, named::<ModelName>(processor)));
    let [counter_unit, sibling_unit] = [&counter, &sibling].map(|processor| {
        DomainNodeUnitRef::new(processor.clone().in_domain(&domain), Unit::partition(1))
    });
    let alpha = string_branch_key("tenant", "alpha").expect("the fixture key has one field");
    let scope = WasmStateResetScope::Branch(alpha.fingerprint());
    let alteration = coordination("leader", 1, 1);
    hold_processor(
        &runtime,
        &alteration,
        &domain,
        &relays,
        &counter,
        EntityGatePurpose::ModelAlteration,
    )
    .await;
    assert!(
        runtime
            .wasm_state_reset_gate(&counter_unit, scope)
            .is_none(),
        "an alteration's hold is no reset's gate"
    );
    let reset = coordination("leader", 1, 2);
    hold_processor(
        &runtime,
        &reset,
        &domain,
        &relays,
        &counter,
        EntityGatePurpose::WasmStateReset(scope),
    )
    .await;

    let gate = runtime
        .wasm_state_reset_gate(&counter_unit, scope)
        .expect("the reset keeps a gate closed for the unit");

    assert_eq!(gate.capacity(), 5, "the relays keep 2 and 3 batches");
    assert!(
        runtime
            .wasm_state_reset_gate(&counter_unit, WasmStateResetScope::Unparametrized)
            .is_none(),
        "a reset of one branch is no reset of the unparametrized execution"
    );
    assert!(
        runtime
            .wasm_state_reset_gate(&sibling_unit, scope)
            .is_none(),
        "the reset reaches no other processor"
    );
    assert!(
        gate.until_open().now_or_never().is_none(),
        "the gate stays closed while the reset goes on"
    );
    runtime
        .release_entity_gate_operation(&reset, &domain)
        .await
        .expect("the reset releases its gate");
    gate.until_open().await;
    assert!(
        runtime
            .wasm_state_reset_gate(&counter_unit, scope)
            .is_none(),
        "the reset's gate is open"
    );
}

/// A reset whose coordinator went away keeps its gate only until its time runs out. Its units learn
/// that from the gate itself.
#[nervix_primitives::test(start_paused = true)]
async fn a_resets_gate_opens_for_its_units_once_its_time_ran_out() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let relays = counted_relays(&runtime, &domain);
    let counter = NodeRef::new(ModelKind::WasmProcessor, named::<ModelName>("counter"));
    let unit = DomainNodeUnitRef::new(counter.clone().in_domain(&domain), Unit::SINGLE);
    let scope = WasmStateResetScope::Unparametrized;
    let engaged_at = Instant::now();
    hold_processor(
        &runtime,
        &coordination("leader", 1, 1),
        &domain,
        &relays,
        &counter,
        EntityGatePurpose::WasmStateReset(scope),
    )
    .await;
    let gate = runtime
        .wasm_state_reset_gate(&unit, scope)
        .expect("the reset keeps a gate closed for the unit");

    gate.until_open().await;

    assert!(
        engaged_at.elapsed() >= Duration::from_secs(30),
        "the gate opened before its time ran out"
    );
    assert!(
        runtime.wasm_state_reset_gate(&unit, scope).is_none(),
        "a gate whose time ran out holds nothing up"
    );
}
