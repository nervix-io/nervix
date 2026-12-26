//! Model checks for relay-owner fan-out while a consumer schedule changes.
//!
//! Layer: test harness.
//! - **Owns.** Owner-side ACK and delivery across registration, backpressure, and dispatch fences.
//! - **Depends on.** The production relay boundary, dispatch gate, ACK tree, and Shuttle runner.
//! - **Must not know.** Plexus, placement policy, or connector internals.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use nervix_model_harness::shuttle::{check_dfs, check_interleavings, check_random};
use nervix_primitives::{
    sync::{oneshot, watch},
    time::Instant,
};
use nonzero_ext::nonzero;

use super::*;
use crate::{
    runtime::{
        branch_buffering::RuntimeWake,
        processor_branch_task::ProcessorNodeCommand,
        relay_batch::CutRelayBatch,
        relay_interaction::{RelayInteraction, RelayInteractionEvent, RelayInteractionInput},
        relay_owner_order::RelayOwnerHandOnOutcome,
    },
    runtime_ack::AckOutcome,
};

#[test]
fn shuttle_drop_captures_a_consumer_departure_racing_relay_destruction() {
    check_dfs(
        || {
            shuttle::future::block_on(async {
                let held = Arc::new(RelayHeldMessages::new(
                    &super::relay_boundary::test_held_memory(),
                ));
                held.capture_departures();
                let hold =
                    RelayHeldMessages::admit_local(&held, 3, 0).expect("the relay is active");
                let expected = hold.first().span(3).expect("the test span fits");
                let consumer = nervix_primitives::task::spawn(async move {
                    hold.record_departure();
                    drop(hold);
                });
                assert_eq!(held.discard(), [expected]);
                consumer.await.expect("the consumer finishes its departure");
            });
        },
        Some(128),
    );
}

/// A DROP reads what its relay holds while the relay's owner cuts a batch in two and lets go of the
/// rows that went first. Whichever holds the DROP finds, together they name every message of the
/// batch once: all of them, or the later rows alone once the first ones are gone. A half cut after
/// the DROP is held no more.
#[test]
fn shuttle_a_drop_racing_a_cut_batch_counts_each_message_once() {
    check_interleavings(|| {
        shuttle::future::block_on(async {
            let held = Arc::new(RelayHeldMessages::new(
                &super::relay_boundary::test_held_memory(),
            ));
            let rows = (0..3).map(|_| quiesce_test_batch()).collect();
            let mut batch = RelayRecordBatch::concat(rows).expect("the rows share a schema");
            let hold = RelayHeldMessages::admit_local(&held, 3, 0).expect("the relay is active");
            let all = hold.first().span(3).expect("the test span fits");
            let rest = hold
                .first()
                .offset(1)
                .and_then(|second| second.span(2))
                .expect("the test span fits");
            batch.relay_hold = Some(hold);
            let cutting = nervix_primitives::task::spawn(async move {
                let CutRelayBatch { first, rest } = batch.cut_after(1);
                drop(first);
                rest
            });
            let discarded = held.discard();
            assert!(
                discarded == [all] || discarded == [rest],
                "the drop finds each message once: {discarded:?}"
            );
            let rest = cutting.await.expect("the owner cuts its batch");
            assert_eq!(rest.message_count(), 2);
            assert!(held.discard().is_empty(), "nothing is held after the drop");
        });
    });
}

#[test]
fn shuttle_a_routed_batch_is_counted_before_its_admission_is_reported() {
    check_dfs(
        || {
            shuttle::future::block_on(async {
                let services = test_relay_boundary_services();
                let mut consumer = services.add_local_runtime_consumer(AckMode::Attached);
                let (root, completion) = AckSet::root();
                let mut batch = quiesce_test_batch();
                batch.acks = vec![root];
                let (admitted_tx, admitted_rx) = oneshot::channel();
                let (release_tx, release_rx) = oneshot::channel();
                let receiving = services.clone();
                let routing = nervix_primitives::task::spawn(async move {
                    let dispatch = receiving.inject_remote_message(Unit::SINGLE, &batch);
                    admitted_tx.send(()).expect("the drain observes admission");
                    release_rx
                        .await
                        .expect("the admission response is released");
                    dispatch
                        .await
                        .expect("the attached consumer accepts the batch");
                    batch.ack_success();
                });

                admitted_rx.await.expect("the receiver reports admission");
                assert_eq!(
                    services.fanout.transit().held(),
                    1,
                    "a drain sees the admitted batch before its dispatch future is polled"
                );
                release_tx
                    .send(())
                    .expect("the receiver awaits the response");
                routing.await.expect("routing finishes");
                assert_eq!(services.fanout.transit().held(), 0);
                let mut completion = std::pin::pin!(completion.wait());
                assert!(futures_util::poll!(&mut completion).is_pending());
                consumer
                    .recv()
                    .await
                    .expect("the consumer receives the batch")
                    .ack_success();
                assert_eq!(completion.await, AckOutcome::Ack);
                services.remove_local_runtime_consumer(AckMode::Attached);

                let batch = quiesce_test_batch();
                let cancelled = services.inject_remote_message(Unit::SINGLE, &batch);
                assert_eq!(services.fanout.transit().held(), 1);
                drop(cancelled);
                assert_eq!(services.fanout.transit().held(), 0);
            });
        },
        Some(128),
    );
}

#[test]
fn shuttle_a_detached_consumer_joins_during_attached_backpressure() {
    check_dfs(
        || {
            shuttle::future::block_on(async {
                let partitioned = RelayPartitioning::of_partitions(
                    nervix_models::ResolvedParametrizerPartitions::Direct(nonzero!(2u16)),
                );
                for partitioning in [RelayPartitioning::Whole, partitioned] {
                    nervix_primitives::task::consume_budget().await;
                    for common in [false, true] {
                        nervix_primitives::task::consume_budget().await;
                        let fanout = match partitioning {
                            RelayPartitioning::Whole => {
                                RelayBoundaryFanout::direct_with_capacity(nonzero!(1usize))
                            }
                            RelayPartitioning::Partitioned(_) => {
                                RelayBoundaryFanout::branch_collapse_with_capacity(nonzero!(1usize))
                            }
                            RelayPartitioning::AwaitingTopology => {
                                panic!("the model selects whole or resolved direct partitions")
                            }
                        };
                        let services = Arc::new(RelayBoundaryServices::new(
                            fanout,
                            0,
                            0,
                            Vec::new(),
                            None,
                            partitioning,
                            Arc::new(crate::runtime_ack::AckRootTracker::default()),
                        ));
                        let mut batch = quiesce_test_batch();
                        batch.key = string_branch_key("tenant", "acme");
                        let unit = partitioning
                            .unit_of(&batch.key)
                            .assured("the concrete key names its relay unit");
                        let mut attached =
                            services.add_local_unit_runtime_consumer(AckMode::Attached, unit);
                        services
                            .dispatch_local_runtime_consumers(unit, &batch)
                            .await
                            .assured("the initial delivery fills the attached queue");
                        let publishing = services.clone();
                        let owner = nervix_primitives::task::spawn(async move {
                            publishing
                                .dispatch_local_runtime_consumers(unit, &batch)
                                .await
                        });
                        let registering = services.clone();
                        let joining = nervix_primitives::task::spawn(async move {
                            if common {
                                registering.add_local_runtime_consumer(AckMode::Detached)
                            } else {
                                registering.add_local_unit_runtime_consumer(AckMode::Detached, unit)
                            }
                        });
                        // Registration finishes before the attached queue is freed. The owner may
                        // have started its attached publication before or after that registration.
                        let mut detached = joining.await.assured("the detached consumer registers");
                        assert!(matches!(attached.try_recv(), RelayTryRecv::Batch(_)));
                        owner
                            .await
                            .assured("the publishing task finishes")
                            .assured("the attached queue returned its admission");
                        assert!(matches!(attached.try_recv(), RelayTryRecv::Batch(_)));
                        assert!(
                            matches!(detached.try_recv(), RelayTryRecv::Batch(_)),
                            "a detached consumer registered before attached admission completes \
                             receives that publication exactly once"
                        );
                        assert!(matches!(detached.try_recv(), RelayTryRecv::Empty));
                    }
                }
            });
        },
        Some(128),
    );
}

#[test]
fn shuttle_a_partition_handoff_fences_its_delivery_and_materialized_reads_while_its_sibling_flows()
{
    check_dfs(
        || {
            shuttle::future::block_on(async {
                let partitioning = RelayPartitioning::of_partitions(
                    nervix_models::ResolvedParametrizerPartitions::Direct(nonzero!(2u16)),
                );
                let services = Arc::new(RelayBoundaryServices::new(
                    RelayBoundaryFanout::branch_collapse_with_capacity(nonzero!(1usize)),
                    0,
                    0,
                    Vec::new(),
                    None,
                    partitioning,
                    Arc::new(crate::runtime_ack::AckRootTracker::default()),
                ));
                let first = Unit::partition(0);
                let second = Unit::partition(1);
                let mut moving = services.add_local_unit_runtime_consumer(AckMode::Attached, first);
                let mut sibling =
                    services.add_local_unit_runtime_consumer(AckMode::Attached, second);
                let mut before = quiesce_test_batch();
                before.key = string_branch_key("tenant", "eta");
                assert_eq!(
                    services
                        .unit_of(&before.key)
                        .assured("the key names a declared partition"),
                    first
                );
                let (root, first_completion) = AckSet::root();
                before.acks = vec![root];
                let first_services = services.clone();
                let (_owner_runs, orders) = watch::channel(RelayOwnerOrder::Serve);
                let owner = nervix_primitives::task::spawn(async move {
                    first_services
                        .fanout_owner_batch(
                            &domain("default"),
                            &named("orders"),
                            first,
                            &before,
                            &ConfiguredFaultInjection::default(),
                            &orders,
                        )
                        .await
                });
                let (held, is_held) = oneshot::channel();
                let (release, may_release) = oneshot::channel();
                let moving_services = services.clone();
                let handoff = nervix_primitives::task::spawn(async move {
                    let gate = moving_services
                        .fanout
                        .unit_dispatch_gate(first)
                        .assured("a partition has a dispatch gate");
                    let mut lease = RelayDispatchGateLease::engage(
                        gate.clone(),
                        Instant::now() + Duration::from_secs(86_400),
                        "move partition zero",
                    );
                    assert!(lease.wait_quiescent().await);
                    assert!(moving_services.dispatch_is_fenced(first));
                    assert!(!moving_services.dispatch_is_fenced(second));
                    // The parts that stop here may still read the state, until it changes hands.
                    assert!(!moving_services.holds_state_reads(first));
                    let state = RelayDispatchGateLease::engage_state_reads(
                        gate,
                        "move the state of partition zero",
                    );
                    assert!(moving_services.holds_state_reads(first));
                    assert!(!moving_services.holds_state_reads(second));
                    held.send(())
                        .assured("the sibling waits for the selected partition fence");
                    may_release
                        .await
                        .assured("the sibling releases the hold after delivery");
                    drop(state);
                    drop(lease);
                });
                is_held
                    .await
                    .assured("the handoff publishes its selected unit fence");
                let mut after = quiesce_test_batch();
                after.key = string_branch_key("tenant", "acme");
                assert_eq!(
                    services
                        .unit_of(&after.key)
                        .assured("the sibling key names its partition"),
                    second
                );
                let (root, completion) = AckSet::root();
                after.acks = vec![root];
                services
                    .fanout_owner_batch(
                        &domain("default"),
                        &named("orders"),
                        second,
                        &after,
                        &ConfiguredFaultInjection::default(),
                        &watch::channel(RelayOwnerOrder::Serve).1,
                    )
                    .await
                    .assured("the sibling is never fenced by the moving partition");
                let RelayTryRecv::Batch(delivered) = sibling.try_recv() else {
                    panic!("the sibling receives its batch while the other unit is held");
                };
                assert_eq!(delivered.key, after.key);
                delivered.ack_success();
                assert_eq!(completion.wait().await, AckOutcome::Ack);
                release
                    .send(())
                    .assured("the selected partition is held until sibling completion");
                handoff.await.assured("the handoff releases its own gate");
                let result = owner
                    .await
                    .assured("the first owner finishes its admitted attempt");
                let received = match moving.try_recv() {
                    RelayTryRecv::Batch(delivered) => {
                        assert_eq!(delivered.key, string_branch_key("tenant", "eta"));
                        delivered.ack_success();
                        true
                    }
                    RelayTryRecv::Empty | RelayTryRecv::Closed => false,
                };
                // The held partition's batch waits for the hold instead of being refused: it is
                // delivered before the fence or after the release, and acknowledged either way.
                assert!(received && result.is_ok());
                assert_eq!(first_completion.wait().await, AckOutcome::Ack);
            });
        },
        Some(128),
    );
}

/// One key of each partition of the relay `services` serve, found by the relay's own routing.
fn keys_by_partition(
    services: &RelayBoundaryServices,
    partitions: u32,
) -> std::collections::BTreeMap<Unit, Option<BranchKey>> {
    let mut keys = std::collections::BTreeMap::new();
    for candidate in 0..1024 {
        let key = string_branch_key("tenant", &format!("tenant-{candidate}"));
        let unit = services
            .unit_of(&key)
            .assured("a concrete key names a declared partition");
        keys.entry(unit).or_insert(key);
        if keys.len() == usize::try_from(partitions).assured("the fixture count fits usize") {
            return keys;
        }
    }
    panic!("1024 keys name every one of {partitions} partitions")
}

/// The batch a consumer received, acknowledged, or `None` when it received nothing.
fn received_key(consumer: &mut RelayRuntimeFanIn) -> Option<Option<BranchKey>> {
    match consumer.try_recv() {
        RelayTryRecv::Batch(delivered) => {
            let key = delivered.key.clone();
            delivered.ack_success();
            Some(key)
        }
        RelayTryRecv::Empty | RelayTryRecv::Closed => None,
    }
}

/// The two instances of an emitter with `INSTANCES 2` read a relay of four partitions through one
/// consumer of each partition they serve: instance 0 partitions 0 and 2, instance 1 partitions 1
/// and 3. While instance 1 moves (its partitions fenced, its consumers removed and their
/// successors registered), instance 0 receives exactly its own partitions' batches, and each batch
/// of instance 1 reaches the consumer of its own partition at most once or ends unacknowledged.
#[test]
fn shuttle_emitter_instances_receive_only_their_partitions_while_a_sibling_moves() {
    check_dfs(
        || {
            shuttle::future::block_on(async {
                let partitions =
                    nervix_models::ResolvedParametrizerPartitions::Direct(nonzero!(4u16));
                let services = Arc::new(RelayBoundaryServices::new(
                    RelayBoundaryFanout::branch_collapse_with_capacity(nonzero!(1usize)),
                    0,
                    0,
                    Vec::new(),
                    None,
                    RelayPartitioning::of_partitions(partitions),
                    Arc::new(crate::runtime_ack::AckRootTracker::default()),
                ));
                let instances = nonzero!(2u64);
                let staying = partitions.units_served_by(0, instances);
                let moving = partitions.units_served_by(1, instances);
                assert_eq!(staying, [Unit::partition(0), Unit::partition(2)]);
                assert_eq!(moving, [Unit::partition(1), Unit::partition(3)]);
                let keys = keys_by_partition(&services, 4);
                let mut staying_consumers = Vec::new();
                for unit in &staying {
                    staying_consumers
                        .push(services.add_local_unit_runtime_consumer(AckMode::Attached, *unit));
                }
                let mut moving_consumers = Vec::new();
                for unit in &moving {
                    moving_consumers
                        .push(services.add_local_unit_runtime_consumer(AckMode::Attached, *unit));
                }

                // The relay owner publishes one batch to every partition, in partition order.
                let mut completions = Vec::new();
                let mut batches = Vec::new();
                for (unit, key) in &keys {
                    let mut batch = quiesce_test_batch();
                    batch.key = key.clone();
                    let (root, completion) = AckSet::root();
                    batch.acks = vec![root];
                    completions.push((*unit, completion));
                    batches.push((*unit, batch));
                }
                let owner_services = services.clone();
                let (_owner_runs, orders) = watch::channel(RelayOwnerOrder::Serve);
                let owner = nervix_primitives::task::spawn(async move {
                    let mut results = Vec::new();
                    for (unit, batch) in batches {
                        let result = owner_services
                            .fanout_owner_batch(
                                &domain("default"),
                                &named("orders"),
                                unit,
                                &batch,
                                &ConfiguredFaultInjection::default(),
                                &orders,
                            )
                            .await;
                        results.push((unit, result.is_ok()));
                    }
                    results
                });

                // Instance 1 moves: each of its partitions is fenced until its consumer is
                // replaced, and what the old consumer already took is handed over first.
                let moving_services = services.clone();
                let moving_units = moving.clone();
                let mover = nervix_primitives::task::spawn(async move {
                    let mut leases = Vec::new();
                    for unit in &moving_units {
                        let gate = moving_services
                            .fanout
                            .unit_dispatch_gate(*unit)
                            .assured("a partition has a dispatch gate");
                        let mut lease = RelayDispatchGateLease::engage(
                            gate,
                            Instant::now() + Duration::from_secs(86_400),
                            "move an emitter instance",
                        );
                        assert!(lease.wait_quiescent().await);
                        leases.push(lease);
                    }
                    let mut handed_over = Vec::new();
                    for (unit, mut consumer) in moving_units.iter().zip(moving_consumers) {
                        if let Some(key) = received_key(&mut consumer) {
                            handed_over.push((*unit, key));
                        }
                        drop(consumer);
                        moving_services
                            .remove_local_unit_runtime_consumer(AckMode::Attached, *unit);
                    }
                    let mut successors = Vec::new();
                    for unit in &moving_units {
                        successors.push(
                            moving_services
                                .add_local_unit_runtime_consumer(AckMode::Attached, *unit),
                        );
                    }
                    drop(leases);
                    (handed_over, successors)
                });

                let (handed_over, mut successors) =
                    mover.await.assured("the moving instance finishes its move");
                let published = owner.await.assured("the relay owner finishes publishing");
                for (unit, mut consumer) in staying.iter().zip(staying_consumers) {
                    let key = received_key(&mut consumer);
                    assert_eq!(
                        key.as_ref(),
                        Some(&keys[unit]),
                        "instance 0 receives the batch of its partition {unit:?}"
                    );
                    assert!(
                        received_key(&mut consumer).is_none(),
                        "instance 0 receives nothing but its own partitions' batches"
                    );
                }
                let mut delivered_moving = handed_over;
                for (unit, consumer) in moving.iter().zip(successors.iter_mut()) {
                    if let Some(key) = received_key(consumer) {
                        delivered_moving.push((*unit, key));
                    }
                }
                for (unit, key) in &delivered_moving {
                    assert!(moving.contains(unit));
                    assert_eq!(
                        key, &keys[unit],
                        "a moved partition receives only its own batch"
                    );
                }
                for (unit, completion) in completions {
                    let outcome = completion.wait().await;
                    let deliveries = delivered_moving
                        .iter()
                        .filter(|(delivered, _)| *delivered == unit)
                        .count();
                    if staying.contains(&unit) {
                        assert_eq!(outcome, AckOutcome::Ack);
                        continue;
                    }
                    // The move holds the partition's batch back rather than refusing it, so it
                    // reaches the old consumer before the fence or the successor after it.
                    assert_eq!(
                        deliveries, 1,
                        "a moved partition's batch is delivered exactly once"
                    );
                    let admitted = published
                        .iter()
                        .any(|(published, ok)| *published == unit && *ok);
                    assert!(admitted);
                    assert_eq!(outcome, AckOutcome::Ack);
                }
            });
        },
        Some(128),
    );
}

/// An owner's fan-out racing a swap that moves one of two attached consumers off this node either
/// completes before the swap's fence, reaching both, or waits for the swap and reaches the sibling
/// that stays. A source is acknowledged only once every consumer it reached acknowledged it, and
/// the batch is never refused because the relay was being changed.
#[test]
fn shuttle_owner_fanout_waits_for_an_attached_consumer_move_and_is_acknowledged() {
    check_random(
        || {
            shuttle::future::block_on(async {
                let owner_domain = domain("default");
                let relay = named("orders");
                let services = test_relay_boundary_services();
                let mut sibling = services.add_local_runtime_consumer(AckMode::Attached);
                let mut moving = services.add_local_runtime_consumer(AckMode::Attached);
                let gate = services.fanout.dispatch_gate();
                let (root, completion) = AckSet::root();
                let mut batch = quiesce_test_batch();
                batch.acks = vec![root];
                let owner_services = services.clone();
                let (_owner_runs, orders) = watch::channel(RelayOwnerOrder::Serve);
                let owner = nervix_primitives::task::spawn(async move {
                    owner_services
                        .fanout_owner_batch(
                            &owner_domain,
                            &relay,
                            Unit::SINGLE,
                            &batch,
                            &ConfiguredFaultInjection::default(),
                            &orders,
                        )
                        .await
                });

                let moving_services = services.clone();
                let move_consumer = nervix_primitives::task::spawn(async move {
                    let mut lease = RelayDispatchGateLease::engage(
                        gate,
                        Instant::now() + Duration::from_secs(86_400),
                        "move an attached consumer",
                    );
                    assert!(lease.wait_quiescent().await);
                    let received = match moving.try_recv() {
                        RelayTryRecv::Batch(delivered) => {
                            delivered.ack_success();
                            true
                        }
                        RelayTryRecv::Empty | RelayTryRecv::Closed => false,
                    };
                    drop(moving);
                    moving_services.remove_local_runtime_consumer(AckMode::Attached);
                    drop(lease);
                    received
                });

                let owner_result = owner.await.assured("owner task completes");
                // The moving consumer received the batch only when fan-out passed the fence first.
                let moving_received = move_consumer.await.assured("consumer move completes");
                let sibling_received = match sibling.try_recv() {
                    RelayTryRecv::Batch(delivered) => {
                        delivered.ack_success();
                        true
                    }
                    RelayTryRecv::Empty | RelayTryRecv::Closed => false,
                };
                assert!(
                    owner_result.is_ok(),
                    "the batch is never refused by the move"
                );
                assert!(
                    sibling_received,
                    "the staying sibling always receives the batch"
                );
                assert_eq!(completion.wait().await, AckOutcome::Ack);
                assert!(
                    !moving_received || sibling_received,
                    "a fan-out that passed the fence reached both attached consumers"
                );

                let (retry_root, retry_completion) = AckSet::root();
                let mut retry = quiesce_test_batch();
                retry.acks = vec![retry_root];
                services
                    .fanout_owner_batch(
                        &domain("default"),
                        &named("orders"),
                        Unit::SINGLE,
                        &retry,
                        &ConfiguredFaultInjection::default(),
                        &watch::channel(RelayOwnerOrder::Serve).1,
                    )
                    .await
                    .assured("a released gate admits a retry to its live sibling");
                sibling
                    .recv()
                    .await
                    .expect("the sibling receives the retry")
                    .ack_success();
                assert_eq!(retry_completion.wait().await, AckOutcome::Ack);
            });
        },
        1_000,
    );
}

/// A batch another node routed here reaches this node's attached consumers while one more attached
/// consumer of the relay registers here. Every consumer the batch is delivered to must hold a share
/// of its acknowledgement, so the source is acknowledged only once each of them acknowledged it: a
/// consumer that joins in time and fails the batch fails the ingestor acknowledgement.
#[test]
fn shuttle_a_routed_batch_racing_a_joining_consumer_reserves_a_share_for_every_delivery() {
    check_random(
        || {
            shuttle::future::block_on(async {
                let services = test_relay_boundary_services();
                let mut sibling = services.add_local_runtime_consumer(AckMode::Attached);
                let (root, completion) = AckSet::root();
                let mut batch = quiesce_test_batch();
                batch.acks = vec![root];
                let routing_services = services.clone();
                let routing = nervix_primitives::task::spawn(async move {
                    let routed = routing_services
                        .inject_remote_message(Unit::SINGLE, &batch)
                        .await;
                    // The dispatcher resolves the share it routed the batch with once the batch
                    // reached this node's consumers, as remote dispatch does.
                    if routed.is_ok() {
                        batch.ack_success();
                    }
                });
                let joining_services = services.clone();
                let joining = nervix_primitives::task::spawn(async move {
                    joining_services.add_local_runtime_consumer(AckMode::Attached)
                });
                routing
                    .await
                    .assured("the routing side only routes one batch");
                let mut joined = joining
                    .await
                    .assured("the joining side only registers its consumer");

                if let RelayTryRecv::Batch(delivered) = sibling.try_recv() {
                    delivered.ack_success();
                }
                let joined_received = match joined.try_recv() {
                    RelayTryRecv::Batch(delivered) => {
                        for ack in delivered.acks.iter() {
                            ack.no_ack("the joining consumer fails the batch it received");
                        }
                        true
                    }
                    RelayTryRecv::Empty | RelayTryRecv::Closed => false,
                };
                let outcome = completion.wait().await;
                if joined_received {
                    assert_ne!(
                        outcome,
                        AckOutcome::Ack,
                        "the source was acknowledged although a consumer that received the batch \
                         failed it"
                    );
                }
            });
        },
        1_000,
    );
}

/// Two batches owners on another node routed here race a swap that replaces the relay's one
/// attached reader, whose queue holds one batch. The swap closes the relay's routed gate, lets the
/// reader finish what it has, ends it and registers the replacement, and opens the gate again. A
/// batch can be waiting for room at the reader by then, which takes nothing more before the gate
/// has closed. Whatever the interleaving, the gate closes, each batch reaches one of the two
/// readers exactly once, and none is refused.
#[test]
fn shuttle_routed_batches_racing_the_replacement_of_their_reader_reach_one_of_the_two_once() {
    const BATCHES: usize = 2;
    check_random(
        || {
            shuttle::future::block_on(async {
                let services = Arc::new(RelayBoundaryServices::new(
                    RelayBoundaryFanout::direct_with_capacity(nonzero!(1usize)),
                    0,
                    0,
                    Vec::new(),
                    None,
                    RelayPartitioning::Whole,
                    Arc::new(crate::runtime_ack::AckRootTracker::default()),
                ));
                let mut previous = services.add_local_runtime_consumer(AckMode::Attached);
                let mut completions = Vec::with_capacity(BATCHES);
                let mut deliveries = Vec::with_capacity(BATCHES);
                for _ in 0..BATCHES {
                    let (root, completion) = AckSet::root();
                    completions.push(completion);
                    let mut batch = quiesce_test_batch();
                    batch.acks = vec![root];
                    let receiving = services.clone();
                    deliveries.push(nervix_primitives::task::spawn(async move {
                        let handed_on = receiving
                            .inject_remote_message(Unit::SINGLE, &batch)
                            .await
                            .is_ok();
                        // The receiver's own share, which it resolves once the consumers here have
                        // the batch, as remote dispatch does.
                        if handed_on {
                            batch.ack_success();
                        }
                        handed_on
                    }));
                }

                let mut hold = RelayDispatchGateLease::engage_producers(
                    services.fanout.routed_gate().clone(),
                    Instant::now() + Duration::from_secs(86_400),
                    "local scheduled node swap",
                );
                assert!(
                    hold.wait_quiescent().await,
                    "the gate closes while a batch waits for room at the reader"
                );
                let finished = received_batches(&mut previous);
                drop(previous);
                services.remove_local_runtime_consumer(AckMode::Attached);
                let mut replacement = services.add_local_runtime_consumer(AckMode::Attached);
                drop(hold);

                for _ in finished..BATCHES {
                    replacement
                        .recv()
                        .await
                        .assured("each batch the previous reader did not get reaches the next one")
                        .ack_success();
                }
                for delivery in deliveries {
                    assert!(
                        delivery.await.assured("every delivery finishes"),
                        "the swap refuses no batch"
                    );
                }
                assert!(
                    matches!(replacement.try_recv(), RelayTryRecv::Empty),
                    "each batch reaches one of the two readers exactly once"
                );
                for completion in completions {
                    assert_eq!(completion.wait().await, AckOutcome::Ack);
                }
            });
        },
        1_000,
    );
}

/// The batches a consumer's receiver holds, read, handled and counted.
fn received_batches(consumer: &mut RelayRuntimeFanIn) -> usize {
    let mut received = 0usize;
    while let RelayTryRecv::Batch(delivered) = consumer.try_recv() {
        delivered.ack_success();
        received = received
            .checked_add(1)
            .assured("a check publishes one batch");
    }
    received
}

/// Sends the production handover command to a restoring processor's relay interaction. The
/// model releases the restore's capacity after the first poll so the already captured cut must
/// survive dropping that poll's wait. An empty cut can hand over while the restore still waits.
async fn drain_restoring_processor(consumer: RelayRuntimeFanIn) -> usize {
    let (shutdown, shutdown_rx) = watch::channel(false);
    let (commands, commands_rx) = nervix_primitives::sync::mpsc::channel(1);
    let (response, _handover) = oneshot::channel();
    let queued = consumer.pending_len();
    commands
        .send(ProcessorNodeCommand::Handoff { response })
        .await
        .assured("the processor accepts its one handover command");
    let mut interaction = RelayInteraction::with_commands(
        vec![RelayInteractionInput::immediate(named("orders"), consumer)],
        shutdown_rx,
        None,
        None,
        commands_rx,
    )
    .assured("one input is a valid processor interaction");

    {
        let deferred =
            interaction.next_with_command_drain(RuntimeWake::never(), false, |command| {
                command.input_drain(true)
            });
        let mut deferred = std::pin::pin!(deferred);
        if let std::task::Poll::Ready(result) = futures_util::poll!(&mut deferred) {
            let (event, _) = result
                .assured("the drain reports its next event")
                .into_parts();
            assert_eq!(
                queued, 0,
                "input waits for the processor's restored branches"
            );
            assert!(matches!(
                event,
                RelayInteractionEvent::Command(ProcessorNodeCommand::Handoff { .. })
            ));
            return 0;
        }
    }

    // The unit's restore can make progress in its own select arm. Its next call allows the
    // interaction to finish handing over the cut it already owns.
    let mut deliveries = 0_usize;
    loop {
        nervix_primitives::task::consume_budget().await;
        let (event, _) = interaction
            .next_with_command_drain(RuntimeWake::never(), true, |command| {
                command.input_drain(false)
            })
            .await
            .assured("restored input can be drained")
            .into_parts();
        match event {
            RelayInteractionEvent::Batch { batch, .. } => {
                batch.ack_success();
                deliveries = deliveries
                    .checked_add(1)
                    .assured("the model sends one batch");
            }
            RelayInteractionEvent::Command(ProcessorNodeCommand::Handoff { .. }) => break,
            _ => panic!("a handover drain delivers its input and its command"),
        }
    }
    drop(shutdown);
    assert_eq!(
        deliveries, queued,
        "the handover drains its original cut exactly once"
    );
    deliveries
}

/// A batch the owner publishes across a failed entity swap's hold reaches the unit's consumer
/// exactly once and is acknowledged: the previous consumer before the fence, or the restored one
/// after the hold, for which the batch waits. The swap stops the unit's previous task after the
/// fence and, when it got that far, moves the registration to a replacement; the restore puts the
/// registration back and starts the previous consumer before the hold ends, so no publication
/// meets a counted consumer without a receiver. The hold never refuses the batch.
#[test]
fn shuttle_a_batch_held_through_a_failed_swap_reaches_the_restored_consumer_once() {
    check_dfs(
        || {
            shuttle::future::block_on(async {
                let partitioned = RelayPartitioning::of_partitions(
                    nervix_models::ResolvedParametrizerPartitions::Direct(nonzero!(2u16)),
                );
                for partitioning in [RelayPartitioning::Whole, partitioned] {
                    nervix_primitives::task::consume_budget().await;
                    for replacement_attached in [false, true] {
                        nervix_primitives::task::consume_budget().await;
                        let fanout = match partitioning {
                            RelayPartitioning::Whole => {
                                RelayBoundaryFanout::direct_with_capacity(nonzero!(1usize))
                            }
                            RelayPartitioning::Partitioned(_) => {
                                RelayBoundaryFanout::branch_collapse_with_capacity(nonzero!(1usize))
                            }
                            RelayPartitioning::AwaitingTopology => {
                                panic!("the model selects whole or resolved direct partitions")
                            }
                        };
                        let services = Arc::new(RelayBoundaryServices::new(
                            fanout,
                            0,
                            0,
                            Vec::new(),
                            None,
                            partitioning,
                            Arc::new(crate::runtime_ack::AckRootTracker::default()),
                        ));
                        let mut batch = quiesce_test_batch();
                        batch.key = string_branch_key("tenant", "acme");
                        let (root, completion) = AckSet::root();
                        batch.acks = vec![root];
                        let unit = partitioning
                            .unit_of(&batch.key)
                            .assured("the concrete key names its relay unit");
                        let gate = match partitioning {
                            RelayPartitioning::Whole => services.fanout.dispatch_gate(),
                            RelayPartitioning::Partitioned(_)
                            | RelayPartitioning::AwaitingTopology => services
                                .fanout
                                .unit_dispatch_gate(unit)
                                .assured("a partition has a dispatch gate"),
                        };
                        let previous =
                            services.add_local_unit_runtime_consumer(AckMode::Attached, unit);
                        let publishing = services.clone();
                        let (owner_runs, orders) = watch::channel(RelayOwnerOrder::Serve);
                        let owner = nervix_primitives::task::spawn(async move {
                            publishing
                                .fanout_owner_batch(
                                    &domain("default"),
                                    &named("orders"),
                                    unit,
                                    &batch,
                                    &ConfiguredFaultInjection::default(),
                                    &orders,
                                )
                                .await
                        });

                        let mut lease = RelayDispatchGateLease::engage(
                            gate,
                            Instant::now() + Duration::from_secs(86_400),
                            "failed entity swap",
                        );
                        assert!(lease.wait_quiescent().await);
                        // The previous task may still be restoring. Its real interaction keeps
                        // the cut at the receiver until the branch lifetimes can take it.
                        let mut deliveries = drain_restoring_processor(previous).await;
                        let mut restored = if replacement_attached {
                            services.remove_local_unit_runtime_consumer(AckMode::Attached, unit);
                            let replacement =
                                services.add_local_unit_runtime_consumer(AckMode::Attached, unit);
                            drop(replacement);
                            services.remove_local_unit_runtime_consumer(AckMode::Attached, unit);
                            services.add_local_unit_runtime_consumer(AckMode::Attached, unit)
                        } else {
                            services.registered_unit_runtime_fan_in(AckMode::Attached, unit)
                        };
                        drop(lease);

                        let published = owner.await.assured("the owner task finishes");
                        drop(owner_runs);
                        deliveries = deliveries
                            .checked_add(received_batches(&mut restored))
                            .assured("a check publishes one batch");
                        assert!(published.is_ok(), "the hold never refuses the batch");
                        assert_eq!(
                            deliveries, 1,
                            "a batch published across a failed swap reaches the unit's consumer \
                             exactly once"
                        );
                        assert_eq!(completion.wait().await, AckOutcome::Ack);
                    }
                }
            });
        },
        Some(512),
    );
}

/// A swap that holds a relay's producers and its owner's hand-on waits only for dispatches that
/// can finish while it holds them. Three producers race into a relay whose owner buffer holds one
/// batch, its owner takes and hands on one batch at a time, and a swap engages its hold among them.
/// Whatever the interleaving, the swap's fence completes, and every batch then reaches the relay's
/// consumer exactly once and is acknowledged: a producer that finds the owner's buffer full waits
/// for room outside the gates, never inside them while the owner waits for the swap.
#[test]
fn shuttle_a_swap_fence_never_waits_for_a_producer_that_waits_for_the_owner_buffer() {
    const BATCHES: usize = 3;
    check_random(
        || {
            shuttle::future::block_on(async {
                let owner_domain = domain("default");
                let relay = named::<RelayName>("events");
                // A relay declared without CAPACITY keeps the default relay buffer of one batch.
                let services = Arc::new(RelayBoundaryServices::new(
                    RelayBoundaryFanout::direct_with_capacity(nervix_models::default_relay_buffer()),
                    0,
                    0,
                    Vec::new(),
                    None,
                    RelayPartitioning::Whole,
                    Arc::new(crate::runtime_ack::AckRootTracker::default()),
                ));
                let mut consumer = services.add_local_runtime_consumer(AckMode::Attached);
                let metrics = crate::metrics::RuntimeMetrics::default().resolve_relay_metrics(
                    &owner_domain,
                    &relay,
                    Unit::SINGLE,
                    None,
                    RELAY_BUFFER_DIRECTION_CONCRETE,
                    None,
                );
                let (mut owner_receiver, _owner_buffer) =
                    services.activate_owner_buffer(Unit::SINGLE, metrics);

                let mut completions = Vec::with_capacity(BATCHES);
                let mut producers = Vec::with_capacity(BATCHES);
                for _ in 0..BATCHES {
                    let (root, completion) = AckSet::root();
                    completions.push(completion);
                    let mut batch = quiesce_test_batch();
                    batch.acks = vec![root];
                    let producing = services.clone();
                    producers.push(nervix_primitives::task::spawn(async move {
                        let admitted = producing.enqueue_owner_batch(&batch, Unit::SINGLE).await;
                        // The producer's own share, as a route resolves it after its dispatch.
                        batch.ack_success();
                        admitted.is_ok()
                    }));
                }

                // The owner takes one batch at a time from its buffer and hands it on, as its task
                // does, waiting while the swap holds its hand-on back.
                let handing_on = services.clone();
                let (_owner_runs, orders) = watch::channel(RelayOwnerOrder::Serve);
                let owner = nervix_primitives::task::spawn(async move {
                    for _ in 0..BATCHES {
                        let batch = owner_receiver
                            .recv()
                            .await
                            .assured("the owner buffer outlives the owner's loop");
                        handing_on
                            .fanout_owner_batch(
                                &domain("default"),
                                &named("events"),
                                Unit::SINGLE,
                                &batch,
                                &ConfiguredFaultInjection::default(),
                                &orders,
                            )
                            .await
                            .assured("the relay keeps its one attached consumer");
                    }
                });

                let swapping = services.clone();
                let swap = nervix_primitives::task::spawn(async move {
                    let mut hold = RelayDispatchGateLease::engage(
                        swapping.fanout.dispatch_gate(),
                        Instant::now() + Duration::from_secs(86_400),
                        "local scheduled node swap",
                    );
                    let fenced = hold.wait_quiescent().await;
                    drop(hold);
                    fenced
                });

                for _ in 0..BATCHES {
                    consumer
                        .recv()
                        .await
                        .assured("each batch reaches the relay's consumer")
                        .ack_success();
                }
                assert!(
                    swap.await.assured("the swap's hold ends"),
                    "the swap's fence completes while it holds the owner's hand-on"
                );
                owner.await.assured("the owner hands every batch on");
                for producer in producers {
                    assert!(
                        producer.await.assured("every producer finishes"),
                        "the hold refuses no batch"
                    );
                }
                assert!(
                    matches!(consumer.try_recv(), RelayTryRecv::Empty),
                    "every batch reaches the relay's consumer exactly once"
                );
                for completion in completions {
                    assert_eq!(completion.wait().await, AckOutcome::Ack);
                }
            });
        },
        1_000,
    );
}

/// A swap holds a relay whose owner leaves this node with it, has the owner hand on what it holds
/// and ends it, all while the hold stays engaged. The owner has accepted batches by then: one can
/// be in its hands or wait at the hold, and the others rest in its buffer. Whatever the
/// interleaving, the swap's fence completes, and the owner answers only once every batch is with
/// the relay's consumer. An owner that went on waiting for the hold would never answer, one that
/// answered too early would leave a batch behind, and one that gave a batch up would fail the
/// batch's acknowledgement. Each batch reaches the relay's consumer exactly once.
#[test]
fn shuttle_an_owner_a_swap_ends_under_its_hold_hands_on_every_batch_it_accepted() {
    const BATCHES: usize = 3;
    check_random(
        || {
            shuttle::future::block_on(async {
                let runtime = Runtime::default();
                let services = Arc::new(RelayBoundaryServices::new(
                    RelayBoundaryFanout::direct_with_capacity(nonzero!(3usize)),
                    0,
                    0,
                    Vec::new(),
                    None,
                    RelayPartitioning::Whole,
                    Arc::new(crate::runtime_ack::AckRootTracker::default()),
                ));
                let mut consumer = services.add_local_runtime_consumer(AckMode::Attached);
                let owner = runtime
                    .spawn_relay_owner_task(
                        &domain("default"),
                        &named("events"),
                        Unit::SINGLE,
                        services.clone(),
                        None,
                    )
                    .assured("a whole relay declares its one unit");
                let mut completions = Vec::with_capacity(BATCHES);
                for _ in 0..BATCHES {
                    let (root, completion) = AckSet::root();
                    completions.push(completion);
                    let mut batch = quiesce_test_batch();
                    batch.acks = vec![root];
                    services
                        .enqueue_owner_batch(&batch, Unit::SINGLE)
                        .await
                        .assured("the owner's buffer has room for every batch");
                    // The producer's own share, as a route resolves it after its dispatch.
                    batch.ack_success();
                }

                let swapping = services.clone();
                let swap = nervix_primitives::task::spawn(async move {
                    let mut hold = RelayDispatchGateLease::engage(
                        swapping.fanout.dispatch_gate(),
                        Instant::now() + Duration::from_secs(86_400),
                        "local scheduled node swap",
                    );
                    assert!(
                        hold.wait_quiescent().await,
                        "the swap's fence completes while the owner has batches to hand on"
                    );
                    let owned = RelayUnitRef::new(named("events"), Unit::SINGLE);
                    let (order, mut answers) =
                        RelayOwnerOrder::to_hand_on(std::collections::BTreeSet::from([owned]));
                    owner.follow(order);
                    assert_eq!(
                        answers.until_emptied(Duration::from_secs(86_400)).await,
                        RelayOwnerHandOnOutcome::Emptied,
                        "the owner hands on all it holds under the swap's hold"
                    );
                    assert_eq!(
                        swapping.fanout.owner_buffer_len(Unit::SINGLE),
                        Some((0, BATCHES)),
                        "an owner that answered holds nothing any more"
                    );
                    owner
                        .stop(TaskStopWait::Finish {
                            report_after: Duration::from_secs(86_400),
                        })
                        .await
                        .assured("the owner's task ends under the swap's hold");
                    hold
                });

                for _ in 0..BATCHES {
                    consumer
                        .recv()
                        .await
                        .assured("each batch reaches the relay's consumer")
                        .ack_success();
                }
                let hold = swap.await.assured("the swap ends the owner");
                assert!(
                    matches!(consumer.try_recv(), RelayTryRecv::Empty),
                    "every batch reaches the relay's consumer exactly once"
                );
                // Every batch is acknowledged while the swap still holds the relay.
                for completion in completions {
                    assert_eq!(completion.wait().await, AckOutcome::Ack);
                }
                drop(hold);
            });
        },
        1_000,
    );
}

/// A batch another node delivered to the relay's owner here is the relay's work from before this
/// node reports its admission, which ends the sender's count of it. A hold that waits for the relay
/// to empty, as each phase of an alteration engages one, lets the batch into the owner's buffer as
/// what the relay already accepted. Whatever the interleaving of the delivery, the hold's
/// engagement and the owner's hand-on, a drain reading the relay after the report counts the batch
/// until the relay's consumer has taken it, and the consumer takes it while the hold stays engaged.
#[test]
fn shuttle_an_owner_delivery_counts_from_its_admission_and_enters_under_a_drain_hold() {
    check_random(
        || {
            shuttle::future::block_on(async {
                let owner_domain = domain("default");
                let relay = named::<RelayName>("events");
                let services = Arc::new(RelayBoundaryServices::new(
                    RelayBoundaryFanout::direct_with_capacity(nervix_models::default_relay_buffer()),
                    0,
                    0,
                    Vec::new(),
                    None,
                    RelayPartitioning::Whole,
                    Arc::new(crate::runtime_ack::AckRootTracker::default()),
                ));
                let mut consumer = services.add_local_runtime_consumer(AckMode::Attached);
                let metrics = crate::metrics::RuntimeMetrics::default().resolve_relay_metrics(
                    &owner_domain,
                    &relay,
                    Unit::SINGLE,
                    None,
                    RELAY_BUFFER_DIRECTION_CONCRETE,
                    None,
                );
                let (mut owner_receiver, _owner_buffer) =
                    services.activate_owner_buffer(Unit::SINGLE, metrics);

                // The owner takes the batch from its buffer and hands it on, as its task does: the
                // relay counts the batch until the owner has fanned it out.
                let handing_on = services.clone();
                let (_owner_runs, orders) = watch::channel(RelayOwnerOrder::Serve);
                let owner = nervix_primitives::task::spawn(async move {
                    let batch = owner_receiver
                        .recv()
                        .await
                        .assured("the owner buffer outlives the owner's loop");
                    let _completion = handing_on.begin_owner_batch_completion(Unit::SINGLE);
                    handing_on
                        .fanout_owner_batch(
                            &domain("default"),
                            &named("events"),
                            Unit::SINGLE,
                            &batch,
                            &ConfiguredFaultInjection::default(),
                            &orders,
                        )
                        .await
                        .assured("the relay keeps its one attached consumer");
                });

                // The alteration's hold engages among the delivery's steps and stays engaged until
                // the consumer has the batch.
                let holding = services.clone();
                let (release_hold, released) = oneshot::channel::<()>();
                let hold = nervix_primitives::task::spawn(async move {
                    let mut hold = RelayDispatchGateLease::engage_producers(
                        holding.fanout.dispatch_gate(),
                        Instant::now() + Duration::from_secs(86_400),
                        "a phase of an alteration's hold",
                    );
                    let fenced = hold.wait_quiescent().await;
                    released.await.assured("the check releases the hold");
                    drop(hold);
                    fenced
                });

                let (root, completion) = AckSet::root();
                let mut batch = quiesce_test_batch();
                batch.acks = vec![root];
                let receiving = services.clone();
                let (reported, report) = oneshot::channel();
                let delivery = nervix_primitives::task::spawn(async move {
                    let entering = receiving.inject_owner_delivery(Unit::SINGLE, &batch);
                    // This node reports admission to the sender, which counts the batch no longer.
                    reported.send(()).assured("the check waits for the report");
                    let entered = entering.await;
                    // The sender's own share, as its delivery resolves it once admitted.
                    batch.ack_success();
                    entered.is_ok()
                });

                report.await.assured("the delivery reports its admission");
                assert!(
                    services.fanout.outstanding_work_len() >= 1,
                    "a drain reading the relay after the report counts the batch until its \
                     consumer has taken it"
                );
                consumer
                    .recv()
                    .await
                    .assured("the batch reaches the relay's consumer under the hold")
                    .ack_success();
                // The hold is released only now, so a batch the hold kept out of the owner's buffer
                // would leave the consumer waiting for good.
                release_hold
                    .send(())
                    .assured("the hold waits for its release");
                assert!(
                    hold.await.assured("the hold ends"),
                    "the hold's fence completes"
                );
                assert!(
                    delivery.await.assured("the delivery finishes"),
                    "the owner's buffer takes the delivery"
                );
                owner.await.assured("the owner hands the batch on");
                assert_eq!(completion.wait().await, AckOutcome::Ack);
                assert_eq!(services.fanout.outstanding_work_len(), 0);
            });
        },
        1_000,
    );
}

#[test]
fn shuttle_unplaced_and_replaced_consumer_races_owner_fanout() {
    check_dfs(
        || {
            shuttle::future::block_on(async {
                let services = test_relay_boundary_services();
                let mut old_consumer = services.add_local_runtime_consumer(AckMode::Attached);
                let (root, completion) = AckSet::root();
                let mut batch = quiesce_test_batch();
                batch.acks = vec![root];
                let (_owner_runs, orders) = watch::channel(RelayOwnerOrder::Serve);

                let handing_on = services.clone();
                let owner = nervix_primitives::task::spawn(async move {
                    handing_on
                        .fanout_owner_batch(
                            &domain("default"),
                            &named("events"),
                            Unit::SINGLE,
                            &batch,
                            &ConfiguredFaultInjection::default(),
                            &orders,
                        )
                        .await
                        .assured("the batch reaches either the old consumer or the restored one");
                });

                let swapping = services.clone();
                let swap = nervix_primitives::task::spawn(async move {
                    // First schedule update retires the local consumer and leaves it unplaced.
                    let mut unplace_lease = RelayDispatchGateLease::engage(
                        swapping.fanout.dispatch_gate(),
                        Instant::now() + Duration::from_secs(86_400),
                        "consumer becomes unplaced",
                    );
                    assert!(unplace_lease.wait_quiescent().await);
                    let old_received = match old_consumer.try_recv() {
                        RelayTryRecv::Batch(batch) => Some(batch),
                        RelayTryRecv::Empty | RelayTryRecv::Closed => None,
                    };
                    drop(old_consumer);
                    swapping.remove_local_runtime_consumer(AckMode::Attached);
                    let mut unplaced = UnplacedRuntimeConsumers::default();
                    unplaced.record(None);
                    swapping.replace_unplaced_runtime_consumers(unplaced);
                    drop(unplace_lease);

                    // Second schedule update places the consumer onto a node again.
                    let mut place_lease = RelayDispatchGateLease::engage(
                        swapping.fanout.dispatch_gate(),
                        Instant::now() + Duration::from_secs(86_400),
                        "consumer placed onto a node",
                    );
                    assert!(place_lease.wait_quiescent().await);
                    let new_consumer = swapping.add_local_runtime_consumer(AckMode::Attached);
                    swapping
                        .replace_unplaced_runtime_consumers(UnplacedRuntimeConsumers::default());
                    drop(place_lease);
                    (old_received, new_consumer)
                });

                let (old_received, mut new_consumer) = swap
                    .await
                    .assured("schedule updates complete without deadlock");
                owner.await.assured("owner fan-out completes");

                let new_received = match new_consumer.try_recv() {
                    RelayTryRecv::Batch(batch) => Some(batch),
                    RelayTryRecv::Empty | RelayTryRecv::Closed => None,
                };
                let delivered_count =
                    usize::from(old_received.is_some()) + usize::from(new_received.is_some());
                assert_eq!(
                    delivered_count, 1,
                    "the batch must be delivered to exactly one consumer and never dropped or \
                     falsely acknowledged while unplaced"
                );
                let mut completion = std::pin::pin!(completion.wait());
                assert!(
                    futures_util::poll!(&mut completion).is_pending(),
                    "the batch must not be acknowledged before a consumer completes it"
                );
                if let Some(delivered) = old_received {
                    delivered.ack_success();
                }
                if let Some(delivered) = new_received {
                    delivered.ack_success();
                }
                assert_eq!(completion.await, AckOutcome::Ack);
            });
        },
        Some(256),
    );
}
