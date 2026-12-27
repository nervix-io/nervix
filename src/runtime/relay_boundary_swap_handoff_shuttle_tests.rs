//! Concurrency model checks for deferred lost-owner swap handoffs over the production
//! `RelayBoundaryServices` and `DeferredOwnerDeliveries`.
//!
//! Layer: test harness.
//! - **Owns.** Interleaving invariants for handing unadmitted batches off during a forced-recovery
//!   swap, preserving per-branch FIFO ordering against concurrent post-swap producers, maintaining
//!   continuous `STOP`/drain transit accounting across deferral and publication, surviving failed
//!   swap rollbacks until retry, and settling cleanly under concurrent relay drop or retirement.
//! - **Depends on.** Production `RelayBoundaryServices`, `DeferredOwnerDeliveries`,
//!   `RelayDispatchGateLease`, `AckSet`, and the Shuttle runner.
//! - **Must not know.** Consensus, placement planning, Plexus, or real network sockets.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use nervix_model_harness::shuttle::check_random;
use nervix_primitives::{
    sync::{
        Arc as PrimArc,
        atomic::{AtomicBool, Ordering},
        oneshot, watch,
    },
    time::Instant,
};

use super::*;
use crate::{
    runtime::{relay_owner_order::RelayOwnerOrder, test_fixtures::test_schema},
    runtime_ack::{AckCompletion, AckOutcome},
    runtime_schema::{RuntimeValue, test_runtime_row},
};

const MODEL_TASK_JOINS: &str =
    "Shuttle fails the whole execution when a model task panics, so no join observes one";

fn cluster_node(name: &str) -> ClusterNodeName {
    ClusterNodeName::parse(name).assured("the test node name is a valid identifier")
}

fn sequenced_batch(branch: &str, seq: i64) -> (RelayRecordBatch, AckCompletion) {
    let schema = test_schema(&[("value", nervix_models::ParseAsType::I64)]);
    let (root, completion) = AckSet::root();
    let batch = RelayRecordBatch::single(
        schema,
        string_branch_key("branch", branch),
        test_runtime_row([("value".to_string(), RuntimeValue::I64(seq))]),
        root,
    )
    .assured("the test row matches the relay schema");
    (batch, completion)
}

fn batch_seq(batch: &RelayRecordBatch) -> i64 {
    match batch.batch.value(0, "value") {
        Ok(Some(RuntimeValue::I64(value))) => value,
        other => panic!("the model batch carries its integer sequence: {other:?}"),
    }
}

fn new_services_owned_by(remote_owner: &ClusterNodeName) -> Arc<RelayBoundaryServices> {
    let services = Arc::new(RelayBoundaryServices::new(
        RelayBoundaryFanout::direct_with_capacity(nervix_models::default_relay_buffer()),
        0,
        0,
        Vec::new(),
        None,
        RelayPartitioning::Whole,
        Arc::new(crate::runtime_ack::AckRootTracker::default()),
    ));
    let routes = RelayOwnerRoutes::new(BTreeMap::from([(Unit::SINGLE, remote_owner.clone())]));
    services.replace_owner_routes(routes.at_revision(Some(1)));
    services
}

/// Races a producer deferring batch 1 under an active lost-owner handoff against the swap
/// activating the replacement local owner buffer, publishing local ownership, releasing the swap
/// hold, and a post-swap producer concurrently dispatching batch 2 on the same branch.
///
/// Under every interleaving:
/// - the consumer receives `[1, 2]` in strict FIFO order (post-swap batch 2 never overtakes
///   deferred batch 1),
/// - transit accounting stays non-zero from deferral until consumer receipt (no uncounted gap for
///   `STOP`) and returns to zero afterwards,
/// - neither acknowledgement resolves prematurely before the consumer receives its batch, and
///   both resolve `AckOutcome::Ack`.
#[test]
fn shuttle_deferred_handoff_preserves_fifo_order_and_transit_accounting_across_publication() {
    check_random(
        || {
            shuttle::future::block_on(async {
                let owner_domain = domain("default");
                let relay = named::<RelayName>("outgoing");
                let dead_owner = cluster_node("node-2");
                let services = new_services_owned_by(&dead_owner);
                let mut consumer = services.add_local_runtime_consumer(AckMode::Attached);

                let guard = RelayBoundaryServices::begin_lost_owner_handoff(
                    &services,
                    &[(Unit::SINGLE, dead_owner.clone())],
                );
                let (batch_1, completion_1) = sequenced_batch("acme", 1);
                let deferred = services.try_defer_for_lost_owner(
                    &owner_domain,
                    &relay,
                    Unit::SINGLE,
                    &dead_owner,
                    &batch_1,
                );
                assert!(deferred, "active handoff accepts the unadmitted batch");
                // The producer releases its own share once the relay's services took the batch.
                batch_1.ack_success();
                assert!(
                    services.fanout.outstanding_work_len() >= 1,
                    "STOP/drain accounting observes the deferred batch immediately after handoff"
                );

                let (published_tx, published_rx) = oneshot::channel::<()>();
                let swap_services = services.clone();
                let swap_domain = owner_domain.clone();
                let swap_relay = relay.clone();
                let swap = nervix_primitives::task::spawn(async move {
                    let mut hold = RelayDispatchGateLease::engage_producers(
                        swap_services.fanout.dispatch_gate(),
                        Instant::now() + Duration::from_secs(86_400),
                        "forced-recovery swap hold",
                    );
                    let fenced = hold.wait_quiescent().await;
                    assert!(
                        fenced,
                        "deferred handoff leaves nothing holding the swap gate"
                    );

                    let metrics = crate::metrics::RuntimeMetrics::default().resolve_relay_metrics(
                        &swap_domain,
                        &swap_relay,
                        Unit::SINGLE,
                        None,
                        RELAY_BUFFER_DIRECTION_CONCRETE,
                        None,
                    );
                    let (mut owner_rx, owner_buf) =
                        swap_services.activate_owner_buffer(Unit::SINGLE, metrics);
                    let owner_services = swap_services.clone();
                    let owner_domain_inner = swap_domain.clone();
                    let owner_relay_inner = swap_relay.clone();
                    let owner_task = nervix_primitives::task::spawn(async move {
                        let (_orders_tx, orders_rx) = watch::channel(RelayOwnerOrder::Serve);
                        for _ in 0..2 {
                            let batch = owner_rx
                                .recv()
                                .await
                                .assured("owner receives both deferred and post-swap batches");
                            let _done = owner_services.begin_owner_batch_completion(Unit::SINGLE);
                            owner_services
                                .fanout_owner_batch(
                                    &owner_domain_inner,
                                    &owner_relay_inner,
                                    Unit::SINGLE,
                                    &batch,
                                    &ConfiguredFaultInjection::default(),
                                    &orders_rx,
                                )
                                .await
                                .assured("attached consumer takes every batch");
                        }
                    });

                    // Publish local ownership (empty route table = owned locally in standalone
                    // services), disarm handoff, release swap hold, and signal the post-swap
                    // producer to race the drainer.
                    RelayBoundaryServices::adopt_deferred_owner_deliveries(&swap_services);
                    swap_services
                        .replace_owner_routes(RelayOwnerRoutes::default().at_revision(Some(2)));
                    drop(guard);
                    drop(hold);
                    published_tx.send(()).assured("post-swap producer waits");
                    owner_task.await.assured(MODEL_TASK_JOINS);
                    drop(owner_buf);
                });

                let (batch_2, completion_2) = sequenced_batch("acme", 2);
                let producer_services = services.clone();
                let post_swap_producer = nervix_primitives::task::spawn(async move {
                    published_rx
                        .await
                        .assured("swap publishes replacement owner");
                    producer_services
                        .enqueue_owner_batch(&batch_2, Unit::SINGLE)
                        .await
                        .assured("post-swap batch enters replacement owner buffer");
                    batch_2.ack_success();
                });

                let received_1 = PrimArc::new(AtomicBool::new(false));
                let received_1_flag = received_1.clone();
                let ack_watcher_1 = nervix_primitives::task::spawn(async move {
                    let outcome = completion_1.wait().await;
                    assert_eq!(outcome, AckOutcome::Ack);
                    assert!(
                        received_1_flag.load(Ordering::SeqCst),
                        "deferred batch 1 must never acknowledge before its consumer receives it"
                    );
                });

                let first = consumer.recv().await.assured("consumer receives batch 1");
                assert_eq!(
                    batch_seq(&first),
                    1,
                    "post-swap batch 2 must never overtake deferred batch 1"
                );
                received_1.store(true, Ordering::SeqCst);
                first.ack_success();

                let second = consumer.recv().await.assured("consumer receives batch 2");
                assert_eq!(batch_seq(&second), 2);
                second.ack_success();

                swap.await.assured(MODEL_TASK_JOINS);
                post_swap_producer.await.assured(MODEL_TASK_JOINS);
                ack_watcher_1.await.assured(MODEL_TASK_JOINS);
                assert_eq!(completion_2.wait().await, AckOutcome::Ack);
                services.deferred_owner_deliveries.wait_until_idle().await;
                assert_eq!(
                    services.fanout.outstanding_work_len(),
                    0,
                    "all transit counts settle to zero once both batches are handed on"
                );
            });
        },
        1_000,
    );
}

/// Races a failed swap rollback (guard dropped without publishing replacement routes) against a
/// retry swap that defers a second batch and publishes local ownership.
///
/// Under every interleaving:
/// - batch 1 is never refused during the rollback and stays counted in transit,
/// - retry defers batch 2 behind batch 1, and both reach the replacement owner in `[1, 2]` order,
/// - both acknowledgements succeed and transit returns to zero.
#[test]
fn shuttle_deferred_handoff_survives_failed_swap_rollback_and_drains_on_retry() {
    check_random(
        || {
            shuttle::future::block_on(async {
                let owner_domain = domain("default");
                let relay = named::<RelayName>("outgoing");
                let dead_owner = cluster_node("node-2");
                let services = new_services_owned_by(&dead_owner);
                let mut consumer = services.add_local_runtime_consumer(AckMode::Attached);

                let (batch_1, completion_1) = sequenced_batch("acme", 1);
                let (batch_2, completion_2) = sequenced_batch("acme", 2);

                let guard_1 = RelayBoundaryServices::begin_lost_owner_handoff(
                    &services,
                    &[(Unit::SINGLE, dead_owner.clone())],
                );
                assert!(services.try_defer_for_lost_owner(
                    &owner_domain,
                    &relay,
                    Unit::SINGLE,
                    &dead_owner,
                    &batch_1,
                ));
                batch_1.ack_success();

                // Simulate failed swap rollback: guard drops while routes still point at dead
                // `node-2`. Concurrently start the retry swap that arms guard_2, defers batch_2,
                // activates the local owner, and publishes replacement routes.
                let retry_services = services.clone();
                let retry_domain = owner_domain.clone();
                let retry_relay = relay.clone();
                let retry_dead = dead_owner.clone();
                let (rolled_back_tx, rolled_back_rx) = oneshot::channel::<()>();

                let rollback = nervix_primitives::task::spawn(async move {
                    drop(guard_1);
                    rolled_back_tx.send(()).assured("retry waits for rollback");
                });

                let retry = nervix_primitives::task::spawn(async move {
                    rolled_back_rx.await.assured("first try rolled back");
                    assert!(
                        retry_services.fanout.outstanding_work_len() >= 1,
                        "deferred batch 1 remains counted across the failed swap rollback"
                    );
                    let guard_2 = RelayBoundaryServices::begin_lost_owner_handoff(
                        &retry_services,
                        &[(Unit::SINGLE, retry_dead.clone())],
                    );
                    assert!(retry_services.try_defer_for_lost_owner(
                        &retry_domain,
                        &retry_relay,
                        Unit::SINGLE,
                        &retry_dead,
                        &batch_2,
                    ));
                    batch_2.ack_success();

                    let metrics = crate::metrics::RuntimeMetrics::default().resolve_relay_metrics(
                        &retry_domain,
                        &retry_relay,
                        Unit::SINGLE,
                        None,
                        RELAY_BUFFER_DIRECTION_CONCRETE,
                        None,
                    );
                    let (mut owner_rx, owner_buf) =
                        retry_services.activate_owner_buffer(Unit::SINGLE, metrics);
                    let owner_services = retry_services.clone();
                    let owner_domain_inner = retry_domain.clone();
                    let owner_relay_inner = retry_relay.clone();
                    let owner_task = nervix_primitives::task::spawn(async move {
                        let (_orders_tx, orders_rx) = watch::channel(RelayOwnerOrder::Serve);
                        for _ in 0..2 {
                            let batch = owner_rx
                                .recv()
                                .await
                                .assured("replacement owner receives both deferred batches");
                            let _done = owner_services.begin_owner_batch_completion(Unit::SINGLE);
                            owner_services
                                .fanout_owner_batch(
                                    &owner_domain_inner,
                                    &owner_relay_inner,
                                    Unit::SINGLE,
                                    &batch,
                                    &ConfiguredFaultInjection::default(),
                                    &orders_rx,
                                )
                                .await
                                .assured("attached consumer takes every batch");
                        }
                    });

                    RelayBoundaryServices::adopt_deferred_owner_deliveries(&retry_services);
                    retry_services
                        .replace_owner_routes(RelayOwnerRoutes::default().at_revision(Some(2)));
                    drop(guard_2);
                    owner_task.await.assured(MODEL_TASK_JOINS);
                    drop(owner_buf);
                });

                let first = consumer.recv().await.assured("consumer receives batch 1");
                assert_eq!(batch_seq(&first), 1);
                first.ack_success();

                let second = consumer.recv().await.assured("consumer receives batch 2");
                assert_eq!(batch_seq(&second), 2);
                second.ack_success();

                rollback.await.assured(MODEL_TASK_JOINS);
                retry.await.assured(MODEL_TASK_JOINS);
                assert_eq!(completion_1.wait().await, AckOutcome::Ack);
                assert_eq!(completion_2.wait().await, AckOutcome::Ack);
                services.deferred_owner_deliveries.wait_until_idle().await;
                assert_eq!(services.fanout.outstanding_work_len(), 0);
            });
        },
        1_000,
    );
}

/// Races deferring a batch under an active lost-owner handoff against concurrent relay drop
/// (`mark_dropped`) and channel retirement (`retire_channels`), proving no acknowledgement hangs
/// and transit accounting always settles to zero.
#[test]
fn shuttle_deferred_handoff_settles_cleanly_on_drop_and_retirement() {
    check_random(
        || {
            for is_drop in [true, false] {
                shuttle::future::block_on(async {
                    let owner_domain = domain("default");
                    let relay = named::<RelayName>("outgoing");
                    let dead_owner = cluster_node("node-2");
                    let services = new_services_owned_by(&dead_owner);
                    let guard = RelayBoundaryServices::begin_lost_owner_handoff(
                        &services,
                        &[(Unit::SINGLE, dead_owner.clone())],
                    );

                    let (batch, completion) = sequenced_batch("acme", 1);
                    let producer_services = services.clone();
                    let producer_domain = owner_domain.clone();
                    let producer_relay = relay.clone();
                    let producer_dead = dead_owner.clone();
                    let producer = nervix_primitives::task::spawn(async move {
                        let deferred = producer_services.try_defer_for_lost_owner(
                            &producer_domain,
                            &producer_relay,
                            Unit::SINGLE,
                            &producer_dead,
                            &batch,
                        );
                        if deferred || is_drop {
                            batch.ack_success();
                        } else {
                            for ack in &batch.acks {
                                ack.no_ack("retired");
                            }
                        }
                    });

                    let teardown_services = services.clone();
                    let teardown = nervix_primitives::task::spawn(async move {
                        if is_drop {
                            teardown_services.mark_dropped();
                        } else {
                            teardown_services.retire_channels();
                        }
                        drop(guard);
                    });

                    producer.await.assured(MODEL_TASK_JOINS);
                    teardown.await.assured(MODEL_TASK_JOINS);
                    let outcome = completion.wait().await;
                    if is_drop {
                        assert_eq!(outcome, AckOutcome::Ack);
                    } else {
                        assert!(matches!(outcome, AckOutcome::NoAck(_)));
                    }
                    // Wait until the drainer (if spawned) has settled its queue and dropped its
                    // transit admission.
                    services.deferred_owner_deliveries.wait_until_idle().await;
                    assert_eq!(services.fanout.outstanding_work_len(), 0);
                });
            }
        },
        500,
    );
}

/// Races a stopping processor delivering batch 1 through `deliver_to_local_owner` while a
/// planned move's `OwnershipHandoff` `Producers` gate is closed, against the swap publishing new
/// routes, releasing the `OwnershipHandoff` hold, and a post-swap producer sending batch 2 on the
/// same branch.
///
/// Under every interleaving:
/// - batch 1 hands off immediately without deadlocking on the closed `Producers` gate,
/// - nothing reaches the consumer before the `OwnershipHandoff` hold ends,
/// - the consumer receives `[1, 2]` in strict FIFO order (batch 2 never overtakes batch 1),
/// - transit accounting stays non-zero until receipt and settles to zero afterwards,
/// - both acknowledgements resolve `AckOutcome::Ack` and never prematurely.
#[test]
fn shuttle_planned_move_handoff_waits_for_publication_and_hold_release_in_fifo_order() {
    check_random(
        || {
            shuttle::future::block_on(async {
                let owner_domain = domain("default");
                let relay = named::<RelayName>("result");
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
                let (mut owner_rx, owner_buf) =
                    services.activate_owner_buffer(Unit::SINGLE, metrics);
                let owner_services = services.clone();
                let owner_domain_inner = owner_domain.clone();
                let owner_relay_inner = relay.clone();
                let owner_task = nervix_primitives::task::spawn(async move {
                    let (_orders_tx, orders_rx) = watch::channel(RelayOwnerOrder::Serve);
                    for _ in 0..2 {
                        let batch = owner_rx
                            .recv()
                            .await
                            .assured("owner receives both deferred and post-swap batches");
                        let _done = owner_services.begin_owner_batch_completion(Unit::SINGLE);
                        owner_services
                            .fanout_owner_batch(
                                &owner_domain_inner,
                                &owner_relay_inner,
                                Unit::SINGLE,
                                &batch,
                                &ConfiguredFaultInjection::default(),
                                &orders_rx,
                            )
                            .await
                            .assured("attached consumer takes every batch");
                    }
                });

                // Simulate a pre-commit OwnershipHandoff Producers gate hold.
                let mut planned_hold = RelayDispatchGateLease::engage_producers(
                    services.fanout.dispatch_gate(),
                    Instant::now() + Duration::from_secs(86_400),
                    "planned ownership handoff hold",
                );
                assert!(planned_hold.wait_quiescent().await);
                let (hold_ended_tx, hold_ended_rx) = watch::channel(false);
                let release_flag = PrimArc::new(AtomicBool::new(false));

                let guard = RelayBoundaryServices::begin_planned_move_handoff(
                    &services,
                    &[Unit::SINGLE],
                    vec![PlannedHoldRelease::new(hold_ended_rx)],
                );

                // Stopping processor flushes batch 1 while OwnershipHandoff holds Producers closed.
                let (batch_1, completion_1) = sequenced_batch("acme", 1);
                let delivered_1 = services
                    .deliver_to_local_owner(
                        &owner_domain,
                        &relay,
                        &batch_1,
                        Unit::SINGLE,
                        OwnerEntry::Produced,
                    )
                    .await;
                assert!(
                    matches!(delivered_1, OwnerDelivery::Admitted),
                    "planned-move handoff accepts batch 1 without waiting on the Producers gate"
                );
                batch_1.ack_success();
                assert!(
                    services.fanout.outstanding_work_len() >= 1,
                    "deferred planned-move batch stays counted in transit immediately"
                );

                // Swap publishes routes and disarms its guard, then releases the planned hold.
                let swap_services = services.clone();
                let swap_release_flag = release_flag.clone();
                let (published_tx, published_rx) = oneshot::channel::<()>();
                let swap = nervix_primitives::task::spawn(async move {
                    RelayBoundaryServices::adopt_deferred_owner_deliveries(&swap_services);
                    swap_services
                        .replace_owner_routes(RelayOwnerRoutes::default().at_revision(Some(2)));
                    drop(guard);
                    published_tx.send(()).assured("post-swap producer waits");
                    swap_release_flag.store(true, Ordering::SeqCst);
                    hold_ended_tx.send_replace(true);
                    drop(planned_hold);
                });

                // Post-swap producer races the drainer on the same branch once routes publish.
                let (batch_2, completion_2) = sequenced_batch("acme", 2);
                let producer_services = services.clone();
                let producer_domain = owner_domain.clone();
                let producer_relay = relay.clone();
                let post_swap_producer = nervix_primitives::task::spawn(async move {
                    published_rx.await.assured("swap publishes routes");
                    let delivered_2 = producer_services
                        .deliver_to_local_owner(
                            &producer_domain,
                            &producer_relay,
                            &batch_2,
                            Unit::SINGLE,
                            OwnerEntry::Produced,
                        )
                        .await;
                    assert!(matches!(delivered_2, OwnerDelivery::Admitted));
                    batch_2.ack_success();
                });

                let received_1 = PrimArc::new(AtomicBool::new(false));
                let received_1_flag = received_1.clone();
                let ack_watcher_1 = nervix_primitives::task::spawn(async move {
                    assert_eq!(completion_1.wait().await, AckOutcome::Ack);
                    assert!(
                        received_1_flag.load(Ordering::SeqCst),
                        "batch 1 must not acknowledge before its consumer receives it"
                    );
                });

                let first = consumer.recv().await.assured("consumer receives batch 1");
                assert!(
                    release_flag.load(Ordering::SeqCst),
                    "batch 1 must not be delivered before the coordinated OwnershipHandoff ends"
                );
                assert_eq!(
                    batch_seq(&first),
                    1,
                    "post-swap batch 2 must never overtake deferred batch 1"
                );
                received_1.store(true, Ordering::SeqCst);
                first.ack_success();

                let second = consumer.recv().await.assured("consumer receives batch 2");
                assert_eq!(batch_seq(&second), 2);
                second.ack_success();

                swap.await.assured(MODEL_TASK_JOINS);
                post_swap_producer.await.assured(MODEL_TASK_JOINS);
                owner_task.await.assured(MODEL_TASK_JOINS);
                drop(owner_buf);
                ack_watcher_1.await.assured(MODEL_TASK_JOINS);
                assert_eq!(completion_2.wait().await, AckOutcome::Ack);
                services.deferred_owner_deliveries.wait_until_idle().await;
                assert_eq!(services.fanout.outstanding_work_len(), 0);
            });
        },
        1_000,
    );
}

/// Races a rolled-back planned-move swap (guard dropped without publishing routes, even with a
/// live local owner buffer) against a retry swap that defers batch 2, publishes routes, and
/// releases the planned hold.
///
/// Under every interleaving:
/// - batch 1 is never delivered onto stale pre-move routes during the rollback and never refused,
/// - retry defers batch 2 behind batch 1, and both drain in `[1, 2]` order once routes publish
///   and the planned hold releases,
/// - both acknowledgements succeed and transit returns to zero.
#[test]
fn shuttle_planned_move_handoff_survives_rollback_without_touching_stale_owner_until_retry() {
    check_random(
        || {
            shuttle::future::block_on(async {
                let owner_domain = domain("default");
                let relay = named::<RelayName>("result");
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
                let (mut owner_rx, owner_buf) =
                    services.activate_owner_buffer(Unit::SINGLE, metrics);
                let owner_services = services.clone();
                let owner_domain_inner = owner_domain.clone();
                let owner_relay_inner = relay.clone();
                let owner_task = nervix_primitives::task::spawn(async move {
                    let (_orders_tx, orders_rx) = watch::channel(RelayOwnerOrder::Serve);
                    for _ in 0..2 {
                        let batch = owner_rx
                            .recv()
                            .await
                            .assured("owner receives both deferred batches after retry");
                        let _done = owner_services.begin_owner_batch_completion(Unit::SINGLE);
                        owner_services
                            .fanout_owner_batch(
                                &owner_domain_inner,
                                &owner_relay_inner,
                                Unit::SINGLE,
                                &batch,
                                &ConfiguredFaultInjection::default(),
                                &orders_rx,
                            )
                            .await
                            .assured("attached consumer takes every batch");
                    }
                });

                let (hold_ended_tx, hold_ended_rx) = watch::channel(false);
                let published = PrimArc::new(AtomicBool::new(false));

                // Attempt 1 defers batch 1 and rolls back without calling replace_owner_routes.
                let (batch_1, completion_1) = sequenced_batch("acme", 1);
                let (batch_2, completion_2) = sequenced_batch("acme", 2);
                let guard_1 = RelayBoundaryServices::begin_planned_move_handoff(
                    &services,
                    &[Unit::SINGLE],
                    vec![PlannedHoldRelease::new(hold_ended_rx.clone())],
                );
                assert!(services.try_defer_for_planned_move(
                    &owner_domain,
                    &relay,
                    Unit::SINGLE,
                    &batch_1,
                ));
                batch_1.ack_success();

                let (rolled_back_tx, rolled_back_rx) = oneshot::channel::<()>();
                let rollback = nervix_primitives::task::spawn(async move {
                    drop(guard_1);
                    rolled_back_tx.send(()).assured("retry waits for rollback");
                });

                let retry_services = services.clone();
                let retry_domain = owner_domain.clone();
                let retry_relay = relay.clone();
                let retry_published = published.clone();
                let retry = nervix_primitives::task::spawn(async move {
                    rolled_back_rx.await.assured("first try rolled back");
                    assert!(
                        retry_services.fanout.outstanding_work_len() >= 1,
                        "batch 1 remains held across failed-swap rollback"
                    );
                    let guard_2 = RelayBoundaryServices::begin_planned_move_handoff(
                        &retry_services,
                        &[Unit::SINGLE],
                        vec![PlannedHoldRelease::new(hold_ended_rx)],
                    );
                    assert!(retry_services.try_defer_for_planned_move(
                        &retry_domain,
                        &retry_relay,
                        Unit::SINGLE,
                        &batch_2,
                    ));
                    batch_2.ack_success();

                    retry_published.store(true, Ordering::SeqCst);
                    RelayBoundaryServices::adopt_deferred_owner_deliveries(&retry_services);
                    retry_services.notify_swap_published();
                    drop(guard_2);
                    hold_ended_tx.send_replace(true);
                });

                let first = consumer.recv().await.assured("consumer receives batch 1");
                assert!(
                    published.load(Ordering::SeqCst),
                    "batch 1 must never deliver onto stale routes before a succeeding swap \
                     publishes"
                );
                assert_eq!(batch_seq(&first), 1);
                first.ack_success();

                let second = consumer.recv().await.assured("consumer receives batch 2");
                assert_eq!(batch_seq(&second), 2);
                second.ack_success();

                rollback.await.assured(MODEL_TASK_JOINS);
                retry.await.assured(MODEL_TASK_JOINS);
                owner_task.await.assured(MODEL_TASK_JOINS);
                drop(owner_buf);
                assert_eq!(completion_1.wait().await, AckOutcome::Ack);
                assert_eq!(completion_2.wait().await, AckOutcome::Ack);
                services.deferred_owner_deliveries.wait_until_idle().await;
                assert_eq!(services.fanout.outstanding_work_len(), 0);
            });
        },
        1_000,
    );
}
