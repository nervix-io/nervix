//! Branch-local relay boundary tests.
//!
//! Layer: test harness.
//!
//! - **Owns.** Focused tests for relay fan-out, delivery ordering, branch generations, retention,
//!   acknowledgement propagation, and materialized relay state.
//! - **Depends on.** The runtime relay boundary and its test fixtures.
//! - **Must not know.** Production control-plane orchestration or external connector behavior.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use ahash::HashMap;
use arrow_array::Array;
use nervix_interconnect::{EntityGatePurpose, RelayPayload, RelayPayloadKind};
use nervix_models::{
    AckMode, ClusterNodeIdentity, ClusterNodeIncarnation, ClusterNodeName, CreateRelay,
    CreateSchema, DomainName, ModelKind, ModelName, NodeRef, ParseAsType, RelayName,
    RelayParametrization, RemoteAckRegistration, ScheduledDomain, SchemaName, Timestamp,
};
use nervix_primitives::{
    sync::{Arc, StdArc, watch},
    time::{Instant, sleep, timeout},
};
use nonzero_ext::nonzero;

use super::{remote_dispatch::RemoteRelayDecodeError, *};
use crate::{
    runtime_ack::{AckCompletion, AckOutcome, AckSet},
    runtime_schema::{RuntimeValue, test_runtime_row},
};

#[path = "relay_boundary_tests/fixtures.rs"]
mod fixtures;
use fixtures::{relay_metrics, single_ingress_cancelled, single_presence};

#[nervix_primitives::test(start_paused = true)]
async fn runtime_report_chain_detached_relay_delivery_log() {
    use crate::runtime::report_observer::ReportLogObserver;

    let runtime = Runtime::default();
    let local = named("node-1");
    attach_loopback_cluster(&runtime, &local).await;
    let dispatcher = runtime
        .inner
        .remote_dispatcher
        .load_full()
        .assured("the loopback cluster installs its dispatcher");
    dispatcher
        .interconnect
        .shutdown(crate::application::test_fixtures::test_teardown_ceiling())
        .await;
    let services = RelayBoundaryServices::new(
        RelayBoundaryFanout::direct_with_capacity(NonZeroUsize::MIN),
        0,
        0,
        vec![RemoteRuntimeConsumer {
            node_id: named("node-2"),
            relay: named("orders"),
            mode: Some(AckMode::Detached),
            unit_modes: BTreeMap::new(),
        }],
        Some(dispatcher),
        RelayBranchPresences::single(Arc::new(BranchPresence::new())),
        nervix_primitives::sync::Arc::new(crate::runtime_ack::AckRootTracker::default()),
    );
    let batch = RelayRecordBatch::single(
        test_schema(&[("value", ParseAsType::I64)]),
        None,
        test_runtime_row([("value".into(), RuntimeValue::I64(1))]),
        AckSet::empty(),
    )
    .assured("the fixture batch carries one valid I64 row");
    let mut logs = ReportLogObserver::new();
    logs.observe(services.dispatch_remote_runtime_consumers(
        &domain("default"),
        Unit::SINGLE,
        &batch,
    ))
    .await
    .assured("a detached delivery reports its failure without rejecting the local batch");
    // A transport that is shutting down starts no exchange, so the delivery reports that it never
    // reached its receiver, with the send failure beneath, and asks that receiver nothing.
    assert_eq!(
        logs.next("detached remote delivery failed").fields["error"],
        "relay delivery 0 never reached node 'node-2': failed to send a remote payload to node \
         'node-2': transport is shutting down"
    );
}

#[nervix_primitives::test]
async fn relay_task_stops_classify_join_failures_by_task_kind() {
    let (state_shutdown, _state_shutdown_rx) = watch::channel(false);
    let (commands, _command_rx) = mpsc::channel(1);
    let state = RelayStateTask {
        shutdown: state_shutdown,
        unit: Unit::SINGLE,
        task: nervix_primitives::task::spawn(async { panic!("state task fixture failed") }),
        commands,
    };
    let state_error = state
        .stop(crate::runtime::TaskStopWait::Finish {
            report_after: Duration::from_secs(1),
        })
        .await
        .expect_err("a panicked state task must fail its stop");
    assert!(matches!(
        state_error.current_context(),
        RelayTaskStopError::Join {
            task: RelayTaskKind::State,
        }
    ));
    assert!(state_error.contains::<nervix_primitives::task::JoinError>());

    let (owner_shutdown, _owner_shutdown_rx) = watch::channel(false);
    let owner = RelayOwnerTask {
        shutdown: owner_shutdown,
        task: nervix_primitives::task::spawn(async { panic!("owner task fixture failed") }),
    };
    let owner_error = owner
        .stop(crate::runtime::TaskStopWait::Finish {
            report_after: Duration::from_secs(1),
        })
        .await
        .expect_err("a panicked owner task must fail its stop");
    assert!(matches!(
        owner_error.current_context(),
        RelayTaskStopError::Join {
            task: RelayTaskKind::Owner,
        }
    ));
    assert!(owner_error.contains::<nervix_primitives::task::JoinError>());
}

/// A relay task fixture whose stop is signalled through `shutdown`: once signalled, it waits for
/// the test's release and then finishes, recording that it did.
struct FinishingRelayTask {
    finished: Arc<AtomicBool>,
    release: oneshot::Sender<()>,
    task: JoinHandle<()>,
}

impl FinishingRelayTask {
    fn spawn(mut shutdown: watch::Receiver<bool>) -> Self {
        let finished = Arc::new(AtomicBool::new(false));
        let (release, released) = oneshot::channel();
        let task_finished = finished.clone();
        let task = nervix_primitives::task::spawn(async move {
            shutdown
                .wait_for(|stopping| *stopping)
                .await
                .discarded("the fixture's stop owner holds the sender for the whole test");
            released
                .await
                .discarded("the test releases the fixture once its stop is waiting");
            task_finished.store(true, Ordering::Release);
        });
        Self {
            finished,
            release,
            task,
        }
    }
}

#[nervix_primitives::test(start_paused = true)]
async fn a_graceful_relay_task_stop_waits_past_its_report_threshold_for_the_task_to_finish() {
    let report_after = Duration::from_millis(10);
    let (state_shutdown, state_shutdown_rx) = watch::channel(false);
    let (commands, _command_rx) = mpsc::channel(1);
    let FinishingRelayTask {
        finished,
        release,
        task,
    } = FinishingRelayTask::spawn(state_shutdown_rx);
    let state = RelayStateTask {
        shutdown: state_shutdown,
        unit: Unit::SINGLE,
        task,
        commands,
    };
    let stopping = nervix_primitives::task::spawn(
        state.stop(crate::runtime::TaskStopWait::Finish { report_after }),
    );
    // Well past the report threshold the stop still waits, and the task is still finishing.
    sleep(report_after * 100).await;
    assert!(!stopping.is_finished());
    release
        .send(())
        .discarded("the fixture task waits for its release");
    stopping
        .await
        .assured("the stop task joins")
        .assured("a state task that finished its work stops cleanly");
    assert!(finished.load(Ordering::Acquire));

    let (owner_shutdown, owner_shutdown_rx) = watch::channel(false);
    let FinishingRelayTask {
        finished,
        release,
        task,
    } = FinishingRelayTask::spawn(owner_shutdown_rx);
    let owner = RelayOwnerTask {
        shutdown: owner_shutdown,
        task,
    };
    let stopping = nervix_primitives::task::spawn(
        owner.stop(crate::runtime::TaskStopWait::Finish { report_after }),
    );
    sleep(report_after * 100).await;
    assert!(!stopping.is_finished());
    release
        .send(())
        .discarded("the fixture task waits for its release");
    stopping
        .await
        .assured("the stop task joins")
        .assured("an owner task that finished its work stops cleanly");
    assert!(finished.load(Ordering::Acquire));
}

#[nervix_primitives::test]
async fn an_enforced_relay_task_stop_ends_a_task_that_would_never_end_at_once() {
    let (state_shutdown, _state_shutdown_rx) = watch::channel(false);
    let (commands, _command_rx) = mpsc::channel(1);
    let state = RelayStateTask {
        shutdown: state_shutdown,
        unit: Unit::SINGLE,
        task: nervix_primitives::task::spawn(std::future::pending()),
        commands,
    };
    state
        .stop(crate::runtime::TaskStopWait::Now)
        .await
        .assured("an enforced stop ends the state task as it asked");

    let (owner_shutdown, _owner_shutdown_rx) = watch::channel(false);
    let owner = RelayOwnerTask {
        shutdown: owner_shutdown,
        task: nervix_primitives::task::spawn(std::future::pending()),
    };
    owner
        .stop(crate::runtime::TaskStopWait::Now)
        .await
        .assured("an enforced stop ends the owner task as it asked");
}

#[nervix_primitives::test]
async fn relay_owner_buffer_remains_visible_in_entity_drain_status() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let relay = named::<RelayName>("orders");
    let services = test_relay_boundary_services();
    let _owner_receiver =
        services.activate_owner_buffer(Unit::SINGLE, relay_metrics(&runtime, &domain, &relay));
    runtime.inner.relay_boundary_fanouts.insert(
        DomainNodeRef::node_in(domain.clone(), ModelKind::Relay, relay.clone()),
        services.fanout.clone(),
    );
    services
        .enqueue_owner_batch(&quiesce_test_batch(), Unit::SINGLE)
        .await
        .expect("the relay owner buffer should admit the batch");

    let status = runtime.entity_drain_status(
        &domain,
        std::slice::from_ref(&relay),
        &nervix_models::EntityGateTargets::Entities(Vec::new()),
        EntityGatePurpose::ModelAlteration,
    );

    assert_eq!(status.buffered_relay_batches, 1);
    assert!(!status.is_drained());
}

#[test]
fn replacing_relay_owner_retires_the_retained_ingress_channel() {
    let services = test_relay_boundary_services();
    services.replace_owner_routes(RelayOwnerRoutes::single(named("node-2")));
    let branch = string_branch_key("tenant", "acme");
    let retained = services.ingress_slot(&branch, Unit::SINGLE);
    let sibling = services.ingress_slot(&string_branch_key("tenant", "beta"), Unit::SINGLE);

    services.replace_owner_routes(RelayOwnerRoutes::single(named("node-3")));

    assert!(retained.cancellation().is_cancelled());
    assert!(sibling.cancellation().is_cancelled());
    let replacement = services.ingress_slot(&branch, Unit::SINGLE);
    assert!(!replacement.cancellation().is_cancelled());
    assert!(!StdArc::ptr_eq(&retained, &replacement));
}

/// A delivery that reaches a relay's owner after a drop removed the relay and stopped its owner
/// counts as done: the caller resolves its share as delivered, and no share is answered "not
/// processed". Without the drop, a missing owner buffer still refuses the batch.
#[nervix_primitives::test]
async fn an_owner_delivery_after_a_drop_stopped_the_owner_counts_as_done() {
    let services = test_relay_boundary_services();
    let refused_batch = |acks| {
        RelayRecordBatch::single(
            test_schema(&[("value", ParseAsType::I64)]),
            None,
            test_runtime_row([("value".to_string(), RuntimeValue::I64(1))]),
            acks,
        )
        .expect("relay owner drop test batch should build")
    };

    let (acks, completion) = AckSet::root();
    let refused = services
        .enqueue_owner_batch(&refused_batch(acks), Unit::SINGLE)
        .await;
    assert!(
        refused.is_err(),
        "a relay with no owner here refuses the batch"
    );
    assert!(matches!(
        timeout(Duration::from_secs(1), completion.wait())
            .await
            .expect("the refusal resolves the share"),
        AckOutcome::NoAck(_)
    ));

    services.mark_dropped();
    let (acks, completion) = AckSet::root();
    let batch = refused_batch(acks.clone());
    services
        .enqueue_owner_batch(&batch, Unit::SINGLE)
        .await
        .expect("a batch for a dropped relay counts as done");
    acks.ack_success();
    assert_eq!(
        timeout(Duration::from_secs(1), completion.wait())
            .await
            .expect("the caller's share resolves the root"),
        AckOutcome::Ack
    );
}

#[nervix_primitives::test]
async fn relay_owner_buffer_retains_the_upstream_ack_until_fanout() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let relay = named::<RelayName>("orders");
    let services = test_relay_boundary_services();
    let (mut owner_receiver, _owner_buffer) =
        services.activate_owner_buffer(Unit::SINGLE, relay_metrics(&runtime, &domain, &relay));
    let (acks, completion) = AckSet::root();
    let batch = RelayRecordBatch::single(
        test_schema(&[("value", ParseAsType::I64)]),
        None,
        test_runtime_row([("value".to_string(), RuntimeValue::I64(1))]),
        acks.clone(),
    )
    .expect("relay owner ACK test batch should build");

    services
        .enqueue_owner_batch(&batch, Unit::SINGLE)
        .await
        .expect("the relay owner buffer should admit the batch");
    let completion = completion.wait();
    tokio::pin!(completion);
    acks.ack_success();
    assert!(
        timeout(Duration::from_millis(50), &mut completion)
            .await
            .is_err(),
        "owner admission must not complete the upstream ACK before fanout"
    );

    owner_receiver
        .recv()
        .await
        .expect("the owner buffer should retain the batch")
        .ack_success();
    assert_eq!(
        timeout(Duration::from_secs(1), &mut completion)
            .await
            .expect("owner fanout completion should resolve the ACK"),
        AckOutcome::Ack
    );
}

/// A producer whose batch finds the owner's buffer full waits for room outside the relay's gates.
/// When the owner ends meanwhile, the producer's next attempt finds no consumer left and answers as
/// a producer that waited inside the gates did: refused while the relay stays, done once a drop
/// removed it.
#[nervix_primitives::test]
async fn a_producer_waiting_for_room_answers_its_owner_ending_as_before() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let relay = named::<RelayName>("events");
    let services = Arc::new(RelayBoundaryServices::new(
        RelayBoundaryFanout::direct_with_capacity(nervix_models::default_relay_buffer()),
        0,
        0,
        Vec::new(),
        None,
        RelayBranchPresences::single(Arc::new(BranchPresence::new())),
        Arc::new(crate::runtime_ack::AckRootTracker::default()),
    ));
    let batch = |acks| {
        RelayRecordBatch::single(
            test_schema(&[("value", ParseAsType::I64)]),
            None,
            test_runtime_row([("value".to_string(), RuntimeValue::I64(1))]),
            acks,
        )
        .expect("relay owner ending test batch should build")
    };

    for dropped in [false, true] {
        let (owner_receiver, _owner_buffer) =
            services.activate_owner_buffer(Unit::SINGLE, relay_metrics(&runtime, &domain, &relay));
        let (filling, _) = AckSet::root();
        services
            .enqueue_owner_batch(&batch(filling), Unit::SINGLE)
            .await
            .expect("the one-batch owner buffer has room");
        let (acks, completion) = AckSet::root();
        let waiting_batch = batch(acks.clone());
        let waiting = services.enqueue_owner_batch(&waiting_batch, Unit::SINGLE);
        tokio::pin!(waiting);
        assert!(
            futures_util::poll!(waiting.as_mut()).is_pending(),
            "a full owner buffer holds the producer"
        );
        if dropped {
            services.mark_dropped();
        }
        // The owner ends: its receiver leaves the fan-out while its buffer is still published.
        drop(owner_receiver);
        let answered = waiting.await;
        if dropped {
            answered.expect("a batch for a dropped relay counts as done");
            acks.ack_success();
        } else {
            assert!(answered.is_err(), "no consumer is left to take the batch");
        }
        let outcome = timeout(Duration::from_secs(1), completion.wait())
            .await
            .expect("the answer resolves the producer's share");
        if dropped {
            assert_eq!(outcome, AckOutcome::Ack);
        } else {
            assert!(
                matches!(outcome, AckOutcome::NoAck(_)),
                "the source must redeliver the record, got {outcome:?}"
            );
        }
    }
}

/// A swap holds a relay's producers and its owner's hand-on, then waits for every dispatch that
/// entered the relay before it. A producer whose batch finds the owner's buffer full waits for the
/// owner to take the batch ahead of it, and the owner, holding the batch it took last, waits for
/// the hand-on the swap holds. The swap's fence must not wait for that producer: nothing the swap
/// waits for may wait for the hand-on it holds. Once the swap's hold ends, every batch reaches the
/// relay's consumer and is acknowledged.
#[cfg(feature = "testing")]
#[nervix_primitives::test]
async fn a_swap_fence_completes_while_a_producer_waits_for_room_in_the_owner_buffer() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let relay = named::<RelayName>("events");
    // A relay declared without CAPACITY keeps the default relay buffer of one batch.
    let services = Arc::new(RelayBoundaryServices::new(
        RelayBoundaryFanout::direct_with_capacity(nervix_models::default_relay_buffer()),
        0,
        0,
        Vec::new(),
        None,
        RelayBranchPresences::single(Arc::new(BranchPresence::new())),
        Arc::new(crate::runtime_ack::AckRootTracker::default()),
    ));
    let mut consumer = services.add_local_runtime_consumer(AckMode::Attached);
    runtime
        .inner
        .fault_injection
        .pause_owner_relay_fanout(domain.as_str());
    let owner_task = runtime
        .spawn_relay_owner_task(
            &domain,
            &relay,
            Unit::SINGLE,
            services.clone(),
            RelayRetention::default(),
        )
        .expect("a whole relay schedules its single unit");

    // The owner takes the first batch and stops before its hand-on, the second fills the owner's
    // buffer, and the third finds it full.
    let mut completions = Vec::new();
    let mut producers = Vec::new();
    for value in 1..=3 {
        let (acks, completion) = AckSet::root();
        completions.push(completion);
        let batch = RelayRecordBatch::single(
            test_schema(&[("value", ParseAsType::I64)]),
            None,
            test_runtime_row([("value".to_string(), RuntimeValue::I64(value))]),
            acks.clone(),
        )
        .expect("a one-row relay batch builds");
        let producing = runtime.clone();
        let producer_domain = domain.clone();
        let producer_relay = relay.clone();
        let producer_services = services.clone();
        producers.push(nervix_primitives::task::spawn(async move {
            let dispatched = producing
                .ingest_stream_boundary_message(
                    &producer_domain,
                    &producer_relay,
                    &producer_services,
                    &batch,
                )
                .await;
            // The producer's own share of the batch, as a route resolves it after its dispatch.
            acks.ack_success();
            dispatched.is_ok()
        }));
        if value == 1 {
            timeout(
                Duration::from_secs(5),
                runtime
                    .inner
                    .fault_injection
                    .wait_for_owner_relay_fanout_pause(domain.as_str()),
            )
            .await
            .expect("the owner takes the first batch and reaches its pause");
        }
    }
    let owner_buffer = services
        .fanout
        .owner_buffer(Unit::SINGLE)
        .expect("the owner task published its buffer");
    timeout(Duration::from_secs(5), async {
        while owner_buffer.len() < 1 || owner_buffer.batches.waiting_publishers() < 1 {
            sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the second batch fills the owner's buffer and the third waits for room");

    // The swap holds producers and the owner's hand-on, as a node's local swap does, and the owner
    // goes on to the hand-on it holds.
    let mut hold = RelayDispatchGateLease::engage(
        services.fanout.dispatch_gate(),
        Instant::now() + Duration::from_secs(2),
        "local scheduled node swap",
    );
    runtime
        .inner
        .fault_injection
        .release_owner_relay_fanout_pause(domain.as_str());
    assert!(
        hold.wait_quiescent().await,
        "the swap's fence waited for a producer that waits for the hand-on the swap holds"
    );
    drop(hold);

    for _ in 1..=3 {
        timeout(Duration::from_secs(5), consumer.recv())
            .await
            .expect("each batch reaches the consumer once the swap's hold ends")
            .expect("the relay keeps its consumer")
            .ack_success();
    }
    for producer in producers {
        assert!(
            timeout(Duration::from_secs(5), producer)
                .await
                .expect("every producer finishes once its batch is admitted")
                .expect("the producer task joins"),
            "the hold refuses no batch"
        );
    }
    for completion in completions {
        assert_eq!(
            timeout(Duration::from_secs(5), completion.wait())
                .await
                .expect("each batch resolves its acknowledgement"),
            AckOutcome::Ack
        );
    }
    owner_task
        .stop(TaskStopWait::Finish {
            report_after: Duration::from_secs(1),
        })
        .await
        .expect("relay owner should stop");
}

#[nervix_primitives::test]
async fn relay_dispatch_detaches_subscription_delivery_from_ack_chain() {
    let runtime = Runtime::default();
    let domain = DomainName::parse("default").expect("valid domain");
    install_unpaced_test_domain(&runtime, &domain);
    let relay = RelayName::parse("notifications").expect("valid identifier");
    let schema = test_schema(&[("customer_id", ParseAsType::String)]);
    let services = test_relay_boundary_services();
    let owner_task = runtime
        .spawn_relay_owner_task(
            &domain,
            &relay,
            Unit::SINGLE,
            services.clone(),
            RelayRetention::default(),
        )
        .expect("a whole relay schedules its single unit");
    let mut subscription_rx = services.subscription_receiver();
    let mut runtime_rx = services
        .fanout
        .runtime_consumer_receiver_for_mode(AckMode::Attached);

    let (acks, completion) = AckSet::root();
    let batch = RelayRecordBatch::single(
        schema,
        string_branch_key("customer", "42"),
        test_runtime_row([(
            "customer_id".to_string(),
            RuntimeValue::String("42".to_string()),
        )]),
        acks.clone(),
    )
    .expect("batch should build");

    runtime
        .ingest_stream_boundary_message(&domain, &relay, &services, &batch)
        .await
        .expect("dispatch should succeed");

    let subscription_batch = subscription_rx
        .recv()
        .await
        .expect("subscription should receive batch");
    assert!(subscription_batch.acks.iter().all(AckSet::is_empty));

    acks.ack_success();

    let runtime_message = runtime_rx
        .recv()
        .await
        .expect("runtime consumer should receive");
    for ack in runtime_message.acks.iter() {
        ack.ack_success();
    }

    assert_eq!(
        timeout(Duration::from_secs(1), completion.wait())
            .await
            .expect("ack completion should resolve"),
        AckOutcome::Ack
    );
    drop(subscription_batch);
    owner_task
        .stop(crate::runtime::TaskStopWait::Finish {
            report_after: Duration::from_secs(1),
        })
        .await
        .expect("relay owner should stop");
}

#[nervix_primitives::test]
async fn relay_dispatch_detaches_detached_runtime_consumers_from_ack_chain() {
    let runtime = Runtime::default();
    let domain = DomainName::parse("default").expect("valid domain");
    install_unpaced_test_domain(&runtime, &domain);
    let relay = RelayName::parse("notifications").expect("valid identifier");
    let schema = test_schema(&[("user_id", ParseAsType::U32)]);
    let services = test_relay_boundary_services();
    let owner_task = runtime
        .spawn_relay_owner_task(
            &domain,
            &relay,
            Unit::SINGLE,
            services.clone(),
            RelayRetention::default(),
        )
        .expect("a whole relay schedules its single unit");
    let mut runtime_rx = services
        .fanout
        .runtime_consumer_receiver_for_mode(AckMode::Detached);
    let (acks, completion) = AckSet::root();
    let batch = RelayRecordBatch::single(
        schema,
        u32_branch_key("user_id", 52),
        test_runtime_row([("user_id".to_string(), RuntimeValue::U32(52))]),
        acks.clone(),
    )
    .expect("batch should build");

    runtime
        .ingest_stream_boundary_message(&domain, &relay, &services, &batch)
        .await
        .expect("dispatch should succeed");

    acks.ack_success();

    let runtime_message = runtime_rx
        .recv()
        .await
        .expect("runtime consumer should receive message");
    assert!(runtime_message.acks.iter().all(AckSet::is_empty));
    assert_eq!(
        timeout(Duration::from_secs(1), completion.wait())
            .await
            .expect("ack completion should resolve"),
        AckOutcome::Ack
    );
    owner_task
        .stop(crate::runtime::TaskStopWait::Finish {
            report_after: Duration::from_secs(1),
        })
        .await
        .expect("relay owner should stop");
}

#[nervix_primitives::test]
async fn relay_runtime_consumer_broadcast_fans_out_to_multiple_attached_receivers() {
    let runtime = Runtime::default();
    let domain = DomainName::parse("default").expect("valid domain");
    install_unpaced_test_domain(&runtime, &domain);
    let relay = RelayName::parse("notifications").expect("valid identifier");
    let schema = test_schema(&[("user_id", ParseAsType::U32)]);
    let services = test_relay_boundary_services();
    let owner_task = runtime
        .spawn_relay_owner_task(
            &domain,
            &relay,
            Unit::SINGLE,
            services.clone(),
            RelayRetention::default(),
        )
        .expect("a whole relay schedules its single unit");
    let mut first_consumer = services
        .fanout
        .runtime_consumer_receiver_for_mode(AckMode::Attached);
    let mut second_consumer = services
        .fanout
        .runtime_consumer_receiver_for_mode(AckMode::Attached);

    let (acks, completion) = AckSet::root();
    let batch = RelayRecordBatch::single(
        schema,
        u32_branch_key("user_id", 52),
        test_runtime_row([("user_id".to_string(), RuntimeValue::U32(52))]),
        acks.clone(),
    )
    .expect("batch should build");

    runtime
        .ingest_stream_boundary_message(&domain, &relay, &services, &batch)
        .await
        .expect("dispatch should succeed");
    acks.ack_success();

    let first_message = first_consumer
        .recv()
        .await
        .expect("first runtime consumer should receive message");
    let second_message = second_consumer
        .recv()
        .await
        .expect("second runtime consumer should receive message");
    for ack in first_message.acks.iter().chain(second_message.acks.iter()) {
        ack.ack_success();
    }

    assert_eq!(
        timeout(Duration::from_secs(1), completion.wait())
            .await
            .expect("ack completion should resolve"),
        AckOutcome::Ack
    );
    owner_task
        .stop(crate::runtime::TaskStopWait::Finish {
            report_after: Duration::from_secs(1),
        })
        .await
        .expect("relay owner should stop");
}

#[nervix_primitives::test]
async fn concrete_relay_reuses_branch_collapse_for_runtime_consumers() {
    let runtime = Runtime::default();
    let domain = DomainName::parse("default").expect("valid domain");
    install_unpaced_test_domain(&runtime, &domain);
    let relay = RelayName::parse("notifications").expect("valid identifier");
    let schema = test_schema(&[("user_id", ParseAsType::U32)]);
    let branch_collapse = Arc::new(BranchCollapseNode::with_capacity(
        STUPID_CHANNEL_CAPACITY_REMOVE_ME,
    ));
    let mut first_fan_in = RelayRuntimeFanIn::new(
        branch_collapse.runtime_consumer_receiver_for_mode(AckMode::Attached),
    );
    let mut second_fan_in = RelayRuntimeFanIn::new(
        branch_collapse.runtime_consumer_receiver_for_mode(AckMode::Attached),
    );
    let services = Arc::new(RelayBoundaryServices::new(
        RelayBoundaryFanout::BranchCollapse(branch_collapse),
        2,
        0,
        Vec::new(),
        None,
        RelayBranchPresences::single(Arc::new(BranchPresence::new())),
        nervix_primitives::sync::Arc::new(crate::runtime_ack::AckRootTracker::default()),
    ));
    let owner_task = runtime
        .spawn_relay_owner_task(
            &domain,
            &relay,
            Unit::SINGLE,
            services.clone(),
            RelayRetention::default(),
        )
        .expect("a whole relay schedules its single unit");
    let mut relay_runtime = ConcreteRelayRuntime::new(ConcreteRelayRuntimeBuild {
        delivery_lifetime: CancellationToken::new(),
        runtime: runtime.clone(),
        domain: domain.clone(),
        relay: relay.clone(),
        services,
        key: branch_key([(named("user_id"), RuntimeValue::U32(52))]),
    });
    let (acks, completion) = AckSet::root();
    let batch = RelayRecordBatch::single(
        schema,
        u32_branch_key("user_id", 52),
        test_runtime_row([("user_id".to_string(), RuntimeValue::U32(52))]),
        acks.clone(),
    )
    .expect("batch should build");

    relay_runtime
        .dispatch_boundary(&batch)
        .await
        .expect("concrete relay should dispatch");

    let received = timeout(Duration::from_secs(1), first_fan_in.recv())
        .await
        .expect("first fan-in should receive")
        .expect("first fan-in should stay open");
    assert_eq!(received.message_count(), 1);
    for ack in received.acks {
        ack.ack_success();
    }
    let received = timeout(Duration::from_secs(1), second_fan_in.recv())
        .await
        .expect("second fan-in should receive")
        .expect("second fan-in should stay open");
    assert_eq!(received.message_count(), 1);
    for ack in received.acks {
        ack.ack_success();
    }
    acks.ack_success();
    assert_eq!(
        timeout(Duration::from_secs(1), completion.wait())
            .await
            .expect("ack completion should resolve"),
        AckOutcome::Ack
    );
    owner_task
        .stop(crate::runtime::TaskStopWait::Finish {
            report_after: Duration::from_secs(1),
        })
        .await
        .expect("relay owner should stop");
}

#[nervix_primitives::test]
async fn unparametrized_relay_uses_direct_fanout_without_branch_collapse() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let relay = named("notifications");

    let fanout = runtime
        .relay_boundary_fanout_with_capacity(
            &domain,
            &relay,
            STUPID_CHANNEL_CAPACITY_REMOVE_ME,
            unparametrized_subscription_definition(&[]),
        )
        .await;

    assert!(!fanout.uses_branch_collapse());
}

#[nervix_primitives::test]
async fn execution_builder_uses_direct_fanout_for_unparametrized_relay() {
    let runtime = Runtime::default();
    let domain = domain("default");
    runtime.sync_domains(&BTreeMap::from([(
        domain.clone(),
        unpaced_domain_state(domain.as_str()),
    )]));
    let schema = named::<SchemaName>("notification");
    let relay = named::<RelayName>("notifications");

    runtime
        .rebuild_domain_from_schedule(
            &ClusterNodeName::parse("node-1").expect("valid name"),
            &domain,
            Some(ScheduledDomain::new(
                domain.clone(),
                vec![
                    scheduled_model(nervix_models::Model::Schema(CreateSchema {
                        labels: Default::default(),
                        name: schema.clone(),
                        fields: vec![nervix_models::SchemaField {
                            name: named("user_id"),
                            ty: ParseAsType::I64,
                            optional: false,
                            sensitive: false,
                        }],
                    })),
                    scheduled_model(nervix_models::Model::Relay(CreateRelay {
                        labels: Default::default(),
                        name: relay.clone(),
                        schema,
                        buffer: STUPID_CHANNEL_CAPACITY_REMOVE_ME,
                        parametrization: RelayParametrization::unparametrized(),
                        materialized_state: None,
                    })),
                ],
                Vec::new(),
            )),
            true,
        )
        .await
        .expect("unparametrized relay execution should build");

    let execution = runtime
        .inner
        .executions
        .get(&domain)
        .expect("domain execution should exist");
    let services = execution
        .relay_services
        .get(&relay)
        .expect("relay services should exist");
    assert!(!services.fanout.uses_branch_collapse());
}

#[nervix_primitives::test]
async fn inbound_subscription_wait_does_not_hold_domain_execution() {
    let runtime = Runtime::default();
    let domain = domain("default");
    runtime.sync_domains(&BTreeMap::from([(
        domain.clone(),
        unpaced_domain_state(domain.as_str()),
    )]));
    let schema_name = named::<SchemaName>("notification");
    let relay = named::<RelayName>("notifications");

    runtime
        .rebuild_domain_from_schedule(
            &ClusterNodeName::parse("node-1").expect("valid name"),
            &domain,
            Some(ScheduledDomain::new(
                domain.clone(),
                vec![
                    scheduled_model(nervix_models::Model::Schema(CreateSchema {
                        labels: Default::default(),
                        name: schema_name.clone(),
                        fields: vec![nervix_models::SchemaField {
                            name: named("user_id"),
                            ty: ParseAsType::I64,
                            optional: false,
                            sensitive: false,
                        }],
                    })),
                    scheduled_model(nervix_models::Model::Relay(CreateRelay {
                        labels: Default::default(),
                        name: relay.clone(),
                        schema: schema_name,
                        buffer: nonzero!(2usize),
                        parametrization: RelayParametrization::unparametrized(),
                        materialized_state: None,
                    })),
                ],
                Vec::new(),
            )),
            true,
        )
        .await
        .expect("unparametrized relay execution should build");

    let (schema, services) = {
        let execution = runtime
            .inner
            .executions
            .get(&domain)
            .expect("domain execution should exist");
        let schema = execution
            .relay_schemas
            .get(&relay)
            .expect("relay schema should exist")
            .clone();
        let services = execution
            .relay_services
            .get(&relay)
            .expect("relay services should exist")
            .clone();
        (schema, services)
    };
    let RelayBoundaryFanout::Direct(subscription_fanout) = &services.fanout else {
        panic!("an unparametrized relay must use direct fanout");
    };
    let mut subscription = services.subscription_receiver();
    let row = test_runtime_row([("user_id".to_string(), RuntimeValue::I64(42))]);
    let metadata = row.metadata().to_remote();
    let batch = RelayRecordBatch::single(schema, None, row, AckSet::empty())
        .expect("subscription batch should build");
    let batch_ipc = batch
        .batch
        .encode_arrow_ipc(runtime.executor())
        .await
        .expect("subscription batch should encode");
    subscription_fanout
        .subscriptions
        .receivers()
        .set_capacity(nonzero!(2usize));
    services.fanout_local_subscriptions(&batch).await;
    services.fanout_local_subscriptions(&batch).await;
    subscription_fanout
        .subscriptions
        .receivers()
        .set_capacity(STUPID_CHANNEL_CAPACITY_REMOVE_ME);

    let inbound_runtime = runtime.clone();
    let inbound_domain = domain.clone();
    let inbound = nervix_primitives::task::spawn(async move {
        inbound_runtime
            .handle_remote_subscription_payload(RelayPayload {
                ack_timing: nervix_models::RemoteAckTiming::default(),
                decoded_bytes: 0,
                delivery: RelayDelivery {
                    channel_incarnation: [1; 16],
                    sequence: 0,
                },
                route: RelayPayloadRoute::SubscriptionFanout,
                domain: inbound_domain,
                relay,
                unit: Unit::SINGLE,
                key: nervix_models::RemoteBranchKey::Unparametrized,
                batch_ipc,
                metadata: vec![metadata],
                acks: vec![None],
                admission: None,
            })
            .await
    });
    timeout(Duration::from_secs(1), async {
        loop {
            nervix_primitives::task::consume_budget().await;
            if subscription_fanout
                .subscriptions
                .receivers()
                .waiting_publishers()
                == 1
            {
                break;
            }
            nervix_primitives::task::yield_now().await;
        }
    })
    .await
    .expect("inbound subscription fanout should wait behind the full buffer");

    let execution_write = runtime.inner.executions.try_get_mut(&domain);
    assert!(
        execution_write.is_present(),
        "waiting inbound fanout must not retain the domain execution read guard"
    );
    drop(execution_write);

    subscription
        .recv()
        .await
        .expect("subscription should receive the first buffered batch");
    subscription
        .recv()
        .await
        .expect("subscription should receive the second buffered batch");
    timeout(Duration::from_secs(1), inbound)
        .await
        .expect("inbound subscription fanout should finish after buffer capacity opens")
        .expect("inbound subscription task should join")
        .expect("inbound subscription payload should dispatch");
    assert_eq!(
        subscription
            .recv()
            .await
            .expect("subscription should receive the inbound batch")
            .message_count(),
        1
    );
}

#[test]
fn relay_record_batches_can_be_concatenated_without_losing_metadata() {
    let schema = test_schema(&[("user_id", ParseAsType::U32)]);
    let left = RelayRecordBatch::single(
        schema.clone(),
        u32_branch_key("user_id", 42),
        test_runtime_row([("user_id".to_string(), RuntimeValue::U32(42))])
            .with_ingested_at_watermarks(Timestamp::from_unix_nanos(100)),
        AckSet::empty(),
    )
    .expect("left batch should build");
    let right = RelayRecordBatch::single(
        schema,
        u32_branch_key("user_id", 42),
        test_runtime_row([("user_id".to_string(), RuntimeValue::U32(43))])
            .with_ingested_at_watermarks(Timestamp::from_unix_nanos(200)),
        AckSet::empty(),
    )
    .expect("right batch should build");

    let concatenated = RelayRecordBatch::concat(vec![left, right]).expect("batches should concat");

    assert_eq!(concatenated.batch.batch().num_rows(), 2);
    let messages = concatenated
        .try_into_messages()
        .expect("concatenated batch should decode");
    assert_eq!(messages.len(), 2);
    assert_eq!(
        messages[0].record.metadata().ingested_at_low_watermark(),
        Timestamp::from_unix_nanos(100)
    );
    assert_eq!(
        messages[1].record.metadata().ingested_at_low_watermark(),
        Timestamp::from_unix_nanos(200)
    );
}

#[test]
fn relay_fanout_shares_arrow_columns_and_exposes_row_views() {
    let schema = test_schema(&[("user_id", ParseAsType::U32)]);
    let batch = RelayRecordBatch::from_messages(
        schema,
        vec![
            RelayMessage {
                key: u32_branch_key("user_id", 42),
                record: test_runtime_row([("user_id".to_string(), RuntimeValue::U32(42))]),
                acks: AckSet::empty(),
            },
            RelayMessage {
                key: u32_branch_key("user_id", 42),
                record: test_runtime_row([("user_id".to_string(), RuntimeValue::U32(43))]),
                acks: AckSet::empty(),
            },
        ],
    )
    .expect("relay batch should build");
    let source_column = batch.batch.batch().column(0).clone();

    let fanout = batch.into_attached_fanout(3);

    assert_eq!(fanout.len(), 3);
    for output in &fanout {
        assert!(StdArc::ptr_eq(
            &source_column,
            output.batch.batch().column(0)
        ));
    }
    let row = fanout[0]
        .runtime_row(1)
        .expect("a node may address an Arrow row view");
    assert_eq!(row_value(&row, "user_id"), Some(RuntimeValue::U32(43)));
}

#[nervix_primitives::test]
async fn owner_ingress_publishes_branch_presence_to_the_relay_state_placement() {
    let runtime = Runtime::default();
    let domain = DomainName::parse("default").expect("valid domain");
    let relay_id = RelayName::parse("notifications").expect("valid identifier");
    publish_state_identity(&runtime, &domain, ModelKind::Relay, &relay_id);
    let placement_presence = runtime
        .relay_branch_presence(&domain, &relay_id, Unit::SINGLE)
        .expect("the relay's state identity is published");
    let services = Arc::new(RelayBoundaryServices::new(
        RelayBoundaryFanout::direct_with_capacity(STUPID_CHANNEL_CAPACITY_REMOVE_ME),
        0,
        0,
        Vec::new(),
        None,
        RelayBranchPresences::single(placement_presence.clone()),
        nervix_primitives::sync::Arc::new(crate::runtime_ack::AckRootTracker::default()),
    ));
    let (shutdown, _) = watch::channel(false);
    let schema = test_schema(&[("user_id", ParseAsType::U32)]);
    let mut relay_schemas = HashMap::default();
    relay_schemas.insert(relay_id.clone(), schema.clone());
    let mut relay_services = HashMap::default();
    relay_services.insert(relay_id.clone(), services.clone());
    runtime.install_domain_execution(
        &domain,
        DomainExecution {
            mqtt_ingestor_clients: HashMap::default(),
            revision: test_execution_revision(&domain, Vec::new()),
            start_version: 0,
            domain_clock: test_domain_clock(&domain),
            shutdown,
            routing: runtime.stage_domain_routing(
                &domain,
                DomainRoutingSnapshot {
                    relay_schemas,
                    relay_services,
                    ..DomainRoutingSnapshot::default()
                },
            ),

            parametrized_entrypoints: HashMap::default(),
            endpoint_routes: HashMap::default(),
            node_tasks: HashMap::default(),
            emitter_tasks: HashMap::default(),
            generator_tasks: HashMap::default(),
            reingestor_tasks: HashMap::default(),
            placement_tasks: HashMap::default(),
            relay_state_tasks: BTreeMap::default(),
            relay_owner_tasks: BTreeMap::default(),
            tasks: Vec::new(),
        },
    );
    let batch_ipc = schema
        .batch_from_test_rows([[("user_id".to_string(), RuntimeValue::U32(42))]])
        .expect("batch should build")
        .encode_arrow_ipc(runtime.executor())
        .await
        .expect("batch ipc should serialize");

    let key = u32_branch_key("user_id", 42);
    let owner_task = runtime
        .spawn_relay_owner_task(
            &domain,
            &relay_id,
            Unit::SINGLE,
            services,
            RelayRetention::default(),
        )
        .expect("a whole relay schedules its single unit");
    runtime
        .handle_remote_stream_payload_with_owner_ingress(
            RelayPayload {
                ack_timing: nervix_models::RemoteAckTiming::default(),
                decoded_bytes: 0,
                delivery: RelayDelivery {
                    channel_incarnation: [1; 16],
                    sequence: 0,
                },
                route: RelayPayloadRoute::Ingress,
                domain: domain.clone(),
                relay: relay_id.clone(),
                unit: Unit::SINGLE,
                key: BranchKey::to_remote_key(&key),
                batch_ipc,
                metadata: vec![
                    test_runtime_row([("user_id".to_string(), RuntimeValue::U32(42))])
                        .with_ingested_at_watermarks(Timestamp::from_unix_nanos(42))
                        .metadata()
                        .to_remote(),
                ],
                acks: vec![None],
                admission: None,
            },
            true,
        )
        .await
        .expect("remote relay payload should dispatch");
    timeout(Duration::from_secs(1), async {
        loop {
            nervix_primitives::task::consume_budget().await;
            if runtime
                .describe_local_stream_exists(&domain, &relay_id, &key)
                .expect("stream existence should be queryable")
            {
                break;
            }
            nervix_primitives::task::yield_now().await;
        }
    })
    .await
    .expect("owner should admit and observe the relay branch");
    assert!(
        placement_presence.contains(key.as_ref()),
        "materialized reads observe the owner's presence through the relay's state placement"
    );
    owner_task
        .stop(crate::runtime::TaskStopWait::Finish {
            report_after: Duration::from_secs(1),
        })
        .await
        .expect("relay owner should drain");
}

/// One relay owned by a runtime that joined a loopback cluster, and the registration an earlier
/// run of that node handed out, so a watcher of it ends as soon as it starts.
struct JoinedRelayOwner {
    runtime: Runtime,
    domain: DomainName,
    relay: RelayName,
    schema: Arc<CompiledSchema>,
    services: Arc<RelayBoundaryServices>,
    stale_registration: RemoteAckRegistration,
}

impl JoinedRelayOwner {
    async fn start() -> Self {
        let runtime = Runtime::default();
        let node = ClusterNodeName::parse("node-1").expect("valid node name");
        let incarnation = attach_loopback_cluster(&runtime, &node).await;
        let domain = DomainName::parse("default").expect("valid domain");
        let relay = RelayName::parse("notifications").expect("valid identifier");
        let schema = test_schema(&[("user_id", ParseAsType::U32)]);
        let services = test_relay_boundary_services();
        services.replace_owner_routes(RelayOwnerRoutes::single(node.clone()));
        install_test_domain_execution(
            &runtime,
            &domain,
            Vec::new(),
            DomainRoutingSnapshot {
                relay_schemas: HashMap::from_iter([(relay.clone(), schema.clone())]),
                relay_services: HashMap::from_iter([(relay.clone(), services.clone())]),
                ..DomainRoutingSnapshot::default()
            },
        );
        let earlier_run = incarnation
            .get()
            .checked_sub(1)
            .expect("a loopback cluster's incarnation is its start time in nanoseconds");
        Self {
            runtime,
            domain,
            relay,
            schema,
            services,
            stale_registration: RemoteAckRegistration {
                ack_id: 1,
                registrar: ClusterNodeIdentity::new(node, ClusterNodeIncarnation::new(earlier_run)),
            },
        }
    }

    /// A delivery of one row on `key` whose acknowledgement a remote watch reports.
    async fn delivery(&self, key: &Option<BranchKey>, watched_rows: usize) -> RelayPayload {
        let batch_ipc = self
            .schema
            .batch_from_test_rows([[("user_id".to_string(), RuntimeValue::U32(42))]])
            .expect("batch should build")
            .encode_arrow_ipc(self.runtime.executor())
            .await
            .expect("batch ipc should serialize");
        RelayPayload {
            ack_timing: nervix_models::RemoteAckTiming::default(),
            decoded_bytes: 0,
            delivery: RelayDelivery {
                channel_incarnation: [5; 16],
                sequence: 0,
            },
            route: RelayPayloadRoute::Ingress,
            domain: self.domain.clone(),
            relay: self.relay.clone(),
            unit: Unit::SINGLE,
            key: BranchKey::to_remote_key(key),
            batch_ipc,
            metadata: vec![
                test_runtime_row([("user_id".to_string(), RuntimeValue::U32(42))])
                    .metadata()
                    .to_remote(),
            ],
            acks: vec![Some(self.stale_registration.clone()); watched_rows],
            admission: None,
        }
    }

    fn relay_memory(&self) -> nervix_execution::MemoryBudgetSnapshot {
        self.runtime
            .executor()
            .memory(nervix_execution::MemoryClass::Relay)
    }
}

/// A delivery whose acknowledgement watches the relay budget cannot hold yet is held back before
/// admission rather than refused, and reaches its relay once the memory that filled the budget
/// returns.
#[nervix_primitives::test]
async fn a_delivery_held_for_its_acknowledgement_watches_reaches_its_relay_once_room_returns() {
    let owner = JoinedRelayOwner::start().await;
    let key = u32_branch_key("user_id", 42);
    let delivery = owner.delivery(&key, 1).await;
    let owner_task = owner
        .runtime
        .spawn_relay_owner_task(
            &owner.domain,
            &owner.relay,
            Unit::SINGLE,
            owner.services.clone(),
            RelayRetention::default(),
        )
        .expect("a whole relay schedules its single unit");
    let memory = owner.relay_memory();
    let room = memory
        .capacity_bytes
        .checked_sub(memory.reserved_bytes)
        .expect("a budget never reserves more than its capacity");
    let occupied = owner
        .runtime
        .executor()
        .try_reserve(nervix_execution::MemoryClass::Relay, room)
        .expect("the fixture takes the rest of the relay budget");

    let handling = owner
        .runtime
        .handle_remote_stream_payload_with_owner_ingress(delivery, true);
    let mut handling = std::pin::pin!(handling);
    let held = timeout(Duration::from_millis(200), handling.as_mut()).await;
    assert!(
        held.is_err(),
        "a delivery whose watches the full budget cannot hold is held back, not refused"
    );
    assert!(
        !owner
            .runtime
            .describe_local_stream_exists(&owner.domain, &owner.relay, &key)
            .expect("stream existence should be queryable"),
        "a held delivery has not reached its relay"
    );
    assert_eq!(owner.relay_memory().refused, 0);

    drop(occupied);
    timeout(Duration::from_secs(30), handling)
        .await
        .expect("the held delivery is admitted once room returns")
        .expect("the held delivery reaches its relay");
    timeout(Duration::from_secs(30), async {
        loop {
            nervix_primitives::task::consume_budget().await;
            if owner
                .runtime
                .describe_local_stream_exists(&owner.domain, &owner.relay, &key)
                .expect("stream existence should be queryable")
            {
                break;
            }
            nervix_primitives::task::yield_now().await;
        }
    })
    .await
    .expect("the relay owner observes the delivered branch");
    owner_task
        .stop(crate::runtime::TaskStopWait::Finish {
            report_after: Duration::from_secs(1),
        })
        .await
        .expect("relay owner should drain");
    owner.runtime.shutdown().await;
}

/// Watches the whole relay budget could never hold are refused before the rows are decoded, and
/// the refusal keeps the execution admission cause beneath the runtime context, rendered once.
#[nervix_primitives::test]
async fn acknowledgement_watches_larger_than_the_relay_budget_keep_their_typed_cause() {
    let owner = JoinedRelayOwner::start().await;
    let capacity = owner.relay_memory().capacity_bytes;
    let too_many = usize::try_from(capacity / 1024 + 1)
        .expect("the default relay budget's watch count fits in usize");
    let delivery = owner.delivery(&None, too_many).await;

    let Err(error) = owner
        .runtime
        .handle_remote_stream_payload_with_owner_ingress(delivery, true)
        .await
    else {
        panic!("watches larger than the whole relay budget are refused");
    };

    assert!(matches!(
        error.current_context(),
        RuntimeError::RemoteAckAdmission { .. }
    ));
    let cause = error
        .downcast_ref::<nervix_execution::AdmissionError>()
        .expect("the admission refusal stays beneath the runtime context");
    assert!(matches!(
        cause,
        nervix_execution::AdmissionError::ExceedsBudget { .. }
    ));
    let watches = u64::try_from(too_many).expect("the fixture's watch count fits in u64");
    let watch_bytes = watches
        .checked_mul(1024)
        .expect("the fixture's watch charge fits in u64");
    let requested = watch_bytes
        .checked_add(4096)
        .expect("the fixture's watch charge leaves room for the task's share");
    assert_eq!(
        format!("{error:#}"),
        format!(
            "could not own remote acknowledgements in domain 'default': an operation of \
             {requested} bytes exceeds the whole relay memory budget of {capacity} bytes"
        )
    );
    owner.runtime.shutdown().await;
}

/// A batch for `schema` with one row, acknowledged through `acks`.
fn routed_test_batch(schema: Arc<CompiledSchema>, acks: AckSet) -> RelayRecordBatch {
    RelayRecordBatch::single(
        schema,
        None,
        test_runtime_row([("value".to_string(), RuntimeValue::I64(7))]),
        acks,
    )
    .expect("the routed test batch matches its schema")
}

#[nervix_primitives::test]
async fn a_routed_attached_delivery_fails_on_a_node_that_no_longer_runs_its_consumer() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let relay = named::<RelayName>("orders");
    let schema = test_schema(&[("value", ParseAsType::I64)]);
    let services = test_relay_boundary_services();
    install_test_domain_execution(
        &runtime,
        &domain,
        Vec::new(),
        DomainRoutingSnapshot {
            relay_schemas: HashMap::from_iter([(relay.clone(), schema.clone())]),
            relay_services: HashMap::from_iter([(relay.clone(), services)]),
            ..DomainRoutingSnapshot::default()
        },
    );
    let batch_ipc = routed_test_batch(schema, AckSet::empty())
        .batch
        .encode_arrow_ipc(runtime.executor())
        .await
        .expect("the routed test batch encodes");

    let delivery = runtime
        .handle_remote_stream_payload_with_owner_ingress(
            RelayPayload {
                ack_timing: nervix_models::RemoteAckTiming::default(),
                decoded_bytes: 0,
                delivery: RelayDelivery {
                    channel_incarnation: [3; 16],
                    sequence: 0,
                },
                route: RelayPayloadRoute::Routed(RelayMessagePosition::new([1; 16], 0)),
                domain: domain.clone(),
                relay: relay.clone(),
                unit: Unit::SINGLE,
                key: BranchKey::to_remote_key(&None),
                batch_ipc,
                metadata: vec![test_runtime_row([]).metadata().to_remote()],
                acks: vec![Some(RemoteAckRegistration {
                    ack_id: 229,
                    registrar: ClusterNodeIdentity::new(
                        ClusterNodeName::parse("node-1").expect("the relay owner name is valid"),
                        ClusterNodeIncarnation::new(1),
                    ),
                })],
                admission: None,
            },
            false,
        )
        .await;

    let Err(error) = delivery else {
        panic!(
            "an attached record routed to a node without an attached consumer of its relay must \
             not be acknowledged as delivered"
        );
    };
    assert!(
        matches!(
            error.current_context(),
            RuntimeError::DispatchRemoteRelay { .. }
        ),
        "the delivery must fail as a refused dispatch: {error:#}"
    );
}

/// A relay payload whose parts do not describe one batch of its relay is refused before any of its
/// rows reaches the relay, naming what the payload got wrong with the decoder's failure beneath.
#[nervix_primitives::test]
async fn a_remote_payload_that_does_not_decode_names_its_defect() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let relay = named::<RelayName>("orders");
    let schema = test_schema(&[("value", ParseAsType::I64)]);
    install_test_domain_execution(
        &runtime,
        &domain,
        Vec::new(),
        DomainRoutingSnapshot {
            relay_schemas: HashMap::from_iter([(relay.clone(), schema.clone())]),
            relay_services: HashMap::from_iter([(relay.clone(), test_relay_boundary_services())]),
            ..DomainRoutingSnapshot::default()
        },
    );
    let batch_ipc = routed_test_batch(schema, AckSet::empty())
        .batch
        .encode_arrow_ipc(runtime.executor())
        .await
        .expect("the routed test batch encodes");
    let one_row = || vec![test_runtime_row([]).metadata().to_remote()];
    let cases = [
        (
            nervix_models::RemoteBranchKey::Direct(Vec::new().into()),
            one_row(),
            vec![None],
            RemoteRelayDecodeError::BranchKey,
            "failed to decode the remote branch key: a branch key names at least one field",
        ),
        (
            nervix_models::RemoteBranchKey::Unparametrized,
            Vec::new(),
            vec![None],
            RemoteRelayDecodeError::MetadataCount {
                metadata: 0,
                rows: 1,
            },
            "remote metadata count 0 does not match batch row count 1",
        ),
        (
            nervix_models::RemoteBranchKey::Unparametrized,
            one_row(),
            vec![None, None],
            RemoteRelayDecodeError::AckCount { acks: 2, rows: 1 },
            "remote ack count 2 does not match batch row count 1",
        ),
    ];
    for (key, metadata, acks, expected, reason) in cases {
        let delivery = runtime
            .handle_remote_stream_payload_with_owner_ingress(
                RelayPayload {
                    ack_timing: nervix_models::RemoteAckTiming::default(),
                    decoded_bytes: 0,
                    delivery: RelayDelivery {
                        channel_incarnation: [4; 16],
                        sequence: 0,
                    },
                    route: RelayPayloadRoute::Routed(RelayMessagePosition::new([1; 16], 0)),
                    domain: domain.clone(),
                    relay: relay.clone(),
                    unit: Unit::SINGLE,
                    key,
                    batch_ipc: batch_ipc.clone(),
                    metadata,
                    acks,
                    admission: None,
                },
                false,
            )
            .await;

        let Err(error) = delivery else {
            panic!("a payload that does not decode must not be delivered");
        };
        assert!(
            matches!(
                error.current_context(),
                RuntimeError::DecodeRemoteRelay { .. }
            ),
            "the payload is refused as a decode failure: {error:#}"
        );
        assert_eq!(
            error.downcast_ref::<RemoteRelayDecodeError>(),
            Some(&expected)
        );
        assert_eq!(
            format!("{error:#}"),
            format!("failed to decode remote relay 'orders' in domain 'default': {reason}")
        );
    }
}

/// Subscription fan-out ends at admission, so a fan-out that carries record acknowledgement
/// registrations is refused rather than delivered without them, and so is one whose rows do not
/// match the metadata sent beside them.
#[nervix_primitives::test]
async fn a_subscription_fanout_that_does_not_decode_is_refused() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let relay = named::<RelayName>("orders");
    let schema = test_schema(&[("value", ParseAsType::I64)]);
    install_test_domain_execution(
        &runtime,
        &domain,
        Vec::new(),
        DomainRoutingSnapshot {
            relay_schemas: HashMap::from_iter([(relay.clone(), schema.clone())]),
            relay_services: HashMap::from_iter([(relay.clone(), test_relay_boundary_services())]),
            ..DomainRoutingSnapshot::default()
        },
    );
    let batch_ipc = routed_test_batch(schema, AckSet::empty())
        .batch
        .encode_arrow_ipc(runtime.executor())
        .await
        .expect("the fan-out test batch encodes");
    let registration = RemoteAckRegistration {
        ack_id: 7,
        registrar: ClusterNodeIdentity::new(
            ClusterNodeName::parse("node-1").expect("the registrar name is valid"),
            ClusterNodeIncarnation::new(1),
        ),
    };
    let cases = [
        (
            vec![test_runtime_row([]).metadata().to_remote()],
            vec![Some(registration)],
            RemoteRelayDecodeError::SubscriptionAcks,
        ),
        (
            Vec::new(),
            vec![None],
            RemoteRelayDecodeError::MetadataCount {
                metadata: 0,
                rows: 1,
            },
        ),
    ];
    for (metadata, acks, expected) in cases {
        let error = runtime
            .handle_remote_subscription_payload(RelayPayload {
                ack_timing: nervix_models::RemoteAckTiming::default(),
                decoded_bytes: 0,
                delivery: RelayDelivery {
                    channel_incarnation: [5; 16],
                    sequence: 0,
                },
                route: RelayPayloadRoute::SubscriptionFanout,
                domain: domain.clone(),
                relay: relay.clone(),
                unit: Unit::SINGLE,
                key: nervix_models::RemoteBranchKey::Unparametrized,
                batch_ipc: batch_ipc.clone(),
                metadata,
                acks,
                admission: None,
            })
            .await
            .expect_err("a fan-out that does not decode is refused");

        assert!(
            matches!(
                error.current_context(),
                RuntimeError::DecodeRemoteRelay { .. }
            ),
            "the fan-out is refused as a decode failure: {error:#}"
        );
        assert_eq!(
            error.downcast_ref::<RemoteRelayDecodeError>(),
            Some(&expected)
        );
    }
}

#[nervix_primitives::test]
async fn a_routed_batch_is_counted_while_waiting_for_a_subscription() {
    let services = test_relay_boundary_services();
    let RelayBoundaryFanout::Direct(fanout) = &services.fanout else {
        panic!("the fixture has direct relay fan-out");
    };
    fanout
        .subscriptions
        .receivers()
        .set_capacity(nonzero!(1usize));
    let subscription = services.subscription_receiver();
    let batch = quiesce_test_batch();
    services.fanout_local_subscriptions(&batch).await;

    let dispatch = services.inject_remote_message(Unit::SINGLE, &batch);
    assert_eq!(services.fanout.transit().held(), 1);
    let mut dispatch = std::pin::pin!(dispatch);
    assert!(futures_util::poll!(&mut dispatch).is_pending());
    assert_eq!(
        services.fanout.transit().held(),
        1,
        "a routed batch already held by this node stays visible to a drain before fan-out"
    );

    drop(subscription);
    dispatch
        .await
        .expect("closing the subscription releases the routed batch");
    assert_eq!(services.fanout.transit().held(), 0);
}

#[test]
fn cancelling_a_routed_batch_before_its_first_poll_releases_its_admission() {
    let services = test_relay_boundary_services();
    let batch = quiesce_test_batch();
    let dispatch = services.inject_remote_message(Unit::SINGLE, &batch);
    assert_eq!(services.fanout.transit().held(), 1);

    drop(dispatch);

    assert_eq!(services.fanout.transit().held(), 0);
}

#[nervix_primitives::test]
async fn a_routed_attached_batch_fails_its_acknowledgement_without_an_attached_consumer() {
    let services = test_relay_boundary_services();
    let (acks, completion) = AckSet::root();
    let batch = routed_test_batch(test_schema(&[("value", ParseAsType::I64)]), acks);

    services
        .inject_remote_message(Unit::SINGLE, &batch)
        .await
        .expect_err("no attached consumer of the relay runs on this node");

    let outcome = timeout(Duration::from_secs(1), completion.wait())
        .await
        .expect("the failed delivery resolves the acknowledgement");
    assert!(
        matches!(outcome, AckOutcome::NoAck(_)),
        "the source must redeliver the record, got {outcome:?}"
    );
}

#[nervix_primitives::test]
async fn a_routed_attached_batch_completes_when_its_attached_consumer_does() {
    let services = test_relay_boundary_services();
    let mut consumer = services.add_local_runtime_consumer(AckMode::Attached);
    let (acks, completion) = AckSet::root();
    let batch = routed_test_batch(test_schema(&[("value", ParseAsType::I64)]), acks.clone());

    services
        .inject_remote_message(Unit::SINGLE, &batch)
        .await
        .expect("the attached consumer on this node takes the routed batch");
    acks.ack_success();
    let completion = completion.wait();
    tokio::pin!(completion);
    assert!(
        timeout(Duration::from_millis(50), &mut completion)
            .await
            .is_err(),
        "the routed batch stays unacknowledged until its consumer completes it"
    );
    consumer
        .recv()
        .await
        .expect("the attached consumer receives the routed batch")
        .ack_success();

    assert_eq!(
        timeout(Duration::from_secs(1), &mut completion)
            .await
            .expect("the consumer's completion resolves the acknowledgement"),
        AckOutcome::Ack
    );
    services.remove_local_runtime_consumer(AckMode::Attached);
}

#[nervix_primitives::test]
async fn a_routed_batch_for_a_dropped_consumer_counts_its_share_as_done() {
    let services = test_relay_boundary_services();
    let mut consumer = services.add_local_runtime_consumer(AckMode::Attached);
    services.remove_dropped_unit_runtime_consumer(AckMode::Attached, Unit::SINGLE);
    assert!(consumer.depart_releasing().is_empty());
    drop(consumer);
    let (acks, completion) = AckSet::root();
    let batch = routed_test_batch(test_schema(&[("value", ParseAsType::I64)]), acks.clone());

    services
        .inject_remote_message(Unit::SINGLE, &batch)
        .await
        .expect("a batch routed for a consumer a drop destroyed here is taken");
    // The routed share is the one the delivery's handler resolves once the batch is taken.
    acks.ack_success();
    assert_eq!(
        timeout(Duration::from_secs(1), completion.wait())
            .await
            .expect("nothing else holds a share of the routed batch"),
        AckOutcome::Ack
    );

    // A consumer that registers again ends the drop's exception, and once it leaves without a
    // drop, a routed batch finds no consumer as before.
    let consumer = services.add_local_runtime_consumer(AckMode::Attached);
    services.remove_local_runtime_consumer(AckMode::Attached);
    drop(consumer);
    let (acks, completion) = AckSet::root();
    let batch = routed_test_batch(test_schema(&[("value", ParseAsType::I64)]), acks);
    services
        .inject_remote_message(Unit::SINGLE, &batch)
        .await
        .expect_err("no attached consumer of the relay runs on this node any more");
    assert!(matches!(
        timeout(Duration::from_secs(1), completion.wait())
            .await
            .expect("the failed delivery resolves the acknowledgement"),
        AckOutcome::NoAck(_)
    ));
}

#[nervix_primitives::test]
async fn a_dropped_consumer_releases_the_share_of_a_batch_it_had_not_taken() {
    let services = test_relay_boundary_services();
    let mut dropped = services.add_local_runtime_consumer(AckMode::Attached);
    let mut staying = services.add_local_runtime_consumer(AckMode::Attached);
    let (acks, completion) = AckSet::root();
    let batch = routed_test_batch(test_schema(&[("value", ParseAsType::I64)]), acks.clone());
    services
        .inject_remote_message(Unit::SINGLE, &batch)
        .await
        .expect("both attached consumers take the routed batch");
    acks.ack_success();

    services.remove_dropped_unit_runtime_consumer(AckMode::Attached, Unit::SINGLE);
    for taken in dropped.depart_releasing() {
        for acks in &taken.acks {
            acks.ack_success();
        }
    }
    let completion = completion.wait();
    tokio::pin!(completion);
    assert!(
        timeout(Duration::from_millis(50), &mut completion)
            .await
            .is_err(),
        "the consumer that stays still holds its share"
    );
    staying
        .recv()
        .await
        .expect("the consumer that stays receives the batch")
        .ack_success();
    assert_eq!(
        timeout(Duration::from_secs(1), &mut completion)
            .await
            .expect("the staying consumer's completion resolves the acknowledgement"),
        AckOutcome::Ack,
        "the dropped consumer's share counts as done, so the source hears acknowledged"
    );
    services.remove_local_runtime_consumer(AckMode::Attached);
}

#[nervix_primitives::test]
async fn a_routed_detached_batch_needs_no_attached_consumer() {
    let services = test_relay_boundary_services();

    services
        .inject_remote_message(Unit::SINGLE, &quiesce_test_batch())
        .await
        .expect("a detached routed batch carries no acknowledgement to complete");
}

#[rstest::rstest]
#[case::whole(RelayPartitioning::Whole, false)]
#[case::partition(
    RelayPartitioning::of_partitions(nervix_models::ResolvedParametrizerPartitions::Direct(nonzero!(2u16))),
    false
)]
#[case::partition_common(
    RelayPartitioning::of_partitions(nervix_models::ResolvedParametrizerPartitions::Direct(nonzero!(2u16))),
    true
)]
#[nervix_primitives::test]
async fn a_detached_consumer_joining_during_attached_backpressure_receives_the_batch(
    #[case] partitioning: RelayPartitioning,
    #[case] common: bool,
) {
    let fanout = match partitioning {
        RelayPartitioning::Whole => RelayBoundaryFanout::direct_with_capacity(nonzero!(1usize)),
        RelayPartitioning::AwaitingTopology => panic!("this fixture binds a resolved relay"),
        RelayPartitioning::Partitioned(_) => {
            RelayBoundaryFanout::branch_collapse_with_capacity(nonzero!(1usize))
        }
    };
    let services = RelayBoundaryServices::new(
        fanout,
        0,
        0,
        Vec::new(),
        None,
        RelayBranchPresences::fresh(partitioning),
        Arc::new(crate::runtime_ack::AckRootTracker::default()),
    );
    let key = string_branch_key("tenant", "acme");
    let unit = partitioning
        .unit_of(&key)
        .expect("the key names a relay unit");
    let batch = RelayRecordBatch::single(
        test_schema(&[("value", ParseAsType::I64)]),
        key,
        test_runtime_row([("value".into(), RuntimeValue::I64(1))]),
        AckSet::empty(),
    )
    .expect("the fixture batch preserves its branch");
    let mut attached = services.add_local_unit_runtime_consumer(AckMode::Attached, unit);
    services
        .dispatch_local_runtime_consumers(RuntimeConsumerDispatch::Owner, unit, &batch)
        .await
        .expect("the first batch fills the attached queue");
    let pending =
        services.dispatch_local_runtime_consumers(RuntimeConsumerDispatch::Owner, unit, &batch);
    tokio::pin!(pending);
    assert!(futures_util::poll!(pending.as_mut()).is_pending());
    let mut detached = if common {
        services.add_local_runtime_consumer(AckMode::Detached)
    } else {
        services.add_local_unit_runtime_consumer(AckMode::Detached, unit)
    };
    assert!(matches!(attached.try_recv(), RelayTryRecv::Batch(_)));
    pending
        .await
        .expect("the attached queue returned its capacity");
    assert!(matches!(attached.try_recv(), RelayTryRecv::Batch(_)));
    assert!(
        matches!(detached.try_recv(), RelayTryRecv::Batch(_)),
        "detached publication begins after attached admission completes"
    );
    assert!(matches!(detached.try_recv(), RelayTryRecv::Empty));
}

#[nervix_primitives::test]
async fn relay_owner_enforces_branch_capacity_across_batches() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let relay = named("orders");
    let services = test_relay_boundary_services();
    let owner_task = runtime
        .spawn_relay_owner_task(
            &domain,
            &relay,
            Unit::SINGLE,
            services.clone(),
            RelayRetention {
                branch_ttl: None,
                branch_capacity: Some(nonzero!(2usize)),
            },
        )
        .expect("a whole relay schedules its single unit");
    let schema = test_schema(&[]);
    let keys = [
        string_branch_key("tenant", "acme"),
        string_branch_key("tenant", "globex"),
        string_branch_key("tenant", "initech"),
    ];
    for key in &keys {
        nervix_primitives::task::consume_budget().await;
        let batch = RelayRecordBatch::single(
            schema.clone(),
            key.clone(),
            test_runtime_row([]),
            AckSet::empty(),
        )
        .expect("relay batch should build");
        services
            .enqueue_owner_batch(&batch, Unit::SINGLE)
            .await
            .expect("owner should admit the batch");
    }

    timeout(Duration::from_secs(1), async {
        loop {
            nervix_primitives::task::consume_budget().await;
            if !services.holds_branch(&keys[0])
                && services.holds_branch(&keys[1])
                && services.holds_branch(&keys[2])
            {
                break;
            }
            nervix_primitives::task::yield_now().await;
        }
    })
    .await
    .expect("relay owner should evict the least-recently-used branch");
    owner_task
        .stop(crate::runtime::TaskStopWait::Finish {
            report_after: Duration::from_secs(1),
        })
        .await
        .expect("relay owner should stop");
}

#[cfg(feature = "testing")]
#[nervix_primitives::test]
async fn relay_owner_expires_branch_presence_by_ttl() {
    let fault_injection = ConfiguredFaultInjection::default();
    let environment = RuntimeEnvironment {
        fault_injection,
        ..RuntimeEnvironment::transient(nervix_execution::Executor::default())
    };
    let mut settings = RuntimeSettings::resolve(Some(Duration::from_secs(60)), None)
        .expect("the runtime settings declare no validation");
    settings.data_plane =
        nervix_models::DataPlaneSettings::resolve(nervix_models::DataPlaneSettingOverrides {
            branch_expiration_scan: Some(Duration::from_millis(5)),
            ..Default::default()
        })
        .expect("the fixture scan cadence is valid");
    let runtime = Runtime::with_environment(environment, settings).expect("runtime should build");
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let relay = named("orders");
    let key = string_branch_key("tenant", "acme");
    let services = test_relay_boundary_services();
    let owner_task = runtime
        .spawn_relay_owner_task(
            &domain,
            &relay,
            Unit::SINGLE,
            services.clone(),
            RelayRetention {
                branch_ttl: Some(Duration::from_millis(20)),
                branch_capacity: None,
            },
        )
        .expect("a whole relay schedules its single unit");
    let batch = RelayRecordBatch::single(
        test_schema(&[]),
        key.clone(),
        test_runtime_row([]),
        AckSet::empty(),
    )
    .expect("relay batch should build");
    services
        .enqueue_owner_batch(&batch, Unit::SINGLE)
        .await
        .expect("owner should admit the batch");

    timeout(Duration::from_secs(1), async {
        while !services.holds_branch(&key) {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::task::yield_now().await;
        }
    })
    .await
    .expect("relay owner should observe branch presence");
    timeout(Duration::from_secs(1), async {
        loop {
            nervix_primitives::task::consume_budget().await;
            if !services.holds_branch(&key) {
                break;
            }
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("relay owner should expire idle branch presence");
    owner_task
        .stop(crate::runtime::TaskStopWait::Finish {
            report_after: Duration::from_secs(1),
        })
        .await
        .expect("relay owner should stop");
}

/// The relays of one domain a relay owner's expiry test publishes: the relay whose owner ends a
/// branch, and another relay that holds a branch with the same key.
struct BranchKeySiblingRelays {
    ending: RelayName,
    ending_services: Arc<RelayBoundaryServices>,
    sibling_services: Arc<RelayBoundaryServices>,
}

impl BranchKeySiblingRelays {
    fn publish(runtime: &Runtime, domain: &DomainName) -> Self {
        let ending = named::<RelayName>("unique_orders");
        let ending_services = test_relay_boundary_services();
        let sibling_services = test_relay_boundary_services();
        publish_test_relay_routing(
            runtime,
            domain,
            [
                (ending.clone(), ending_services.clone()),
                (named("orders"), sibling_services.clone()),
            ],
        );
        Self {
            ending,
            ending_services,
            sibling_services,
        }
    }

    /// The channel the ending relay's owner routes `key` to a consumer on another node through.
    fn ending_route(&self, key: &Option<BranchKey>) -> StdArc<RelayOutboundSlot> {
        self.ending_services.outbound_slot(
            &named("node-2"),
            &self.ending,
            RelayPayloadKind::Routed,
            key,
            Unit::SINGLE,
        )
    }

    async fn enqueue_owner_batch(&self, key: &Option<BranchKey>) {
        let batch = RelayRecordBatch::single(
            test_schema(&[]),
            key.clone(),
            test_runtime_row([]),
            AckSet::empty(),
        )
        .expect("relay batch should build");
        self.ending_services
            .enqueue_owner_batch(&batch, Unit::SINGLE)
            .await
            .expect("owner should admit the batch");
    }
}

/// A relay owner that expires an idle branch retires the channels it holds for that branch, and
/// only those. Another relay of the domain keeps its own branch for the same key, together with
/// the delivery its producer has in flight on that branch's channel.
#[cfg(feature = "testing")]
#[nervix_primitives::test]
async fn relay_owner_expiry_retires_only_its_own_channels_for_the_branch_key() {
    let fault_injection = ConfiguredFaultInjection::default();
    let environment = RuntimeEnvironment {
        fault_injection,
        ..RuntimeEnvironment::transient(nervix_execution::Executor::default())
    };
    let mut settings = RuntimeSettings::resolve(Some(Duration::from_secs(60)), None)
        .expect("the runtime settings declare no validation");
    settings.data_plane =
        nervix_models::DataPlaneSettings::resolve(nervix_models::DataPlaneSettingOverrides {
            branch_expiration_scan: Some(Duration::from_millis(5)),
            ..Default::default()
        })
        .expect("the fixture scan cadence is valid");
    let runtime = Runtime::with_environment(environment, settings).expect("runtime should build");
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let relays = BranchKeySiblingRelays::publish(&runtime, &domain);
    let key = string_branch_key("tenant", "acme");
    let ending_route = relays.ending_route(&key);
    let sibling_ingress = relays.sibling_services.ingress_slot(&key, Unit::SINGLE);
    let owner_task = runtime
        .spawn_relay_owner_task(
            &domain,
            &relays.ending,
            Unit::SINGLE,
            relays.ending_services.clone(),
            RelayRetention {
                branch_ttl: Some(Duration::from_millis(20)),
                branch_capacity: None,
            },
        )
        .expect("a whole relay schedules its single unit");
    relays.enqueue_owner_batch(&key).await;

    timeout(
        Duration::from_secs(10),
        ending_route.cancellation().cancelled(),
    )
    .await
    .expect("the relay owner should retire its own channel when the branch expires");
    owner_task
        .stop(crate::runtime::TaskStopWait::Finish {
            report_after: Duration::from_secs(1),
        })
        .await
        .expect("relay owner should stop");

    assert!(
        !sibling_ingress.cancellation().is_cancelled(),
        "another relay's channel for the expired branch key must stay open"
    );
}

/// A relay owner that evicts its least recently used branch retires the channels it holds for that
/// branch, and only those.
#[nervix_primitives::test]
async fn relay_owner_lru_eviction_retires_only_its_own_channels_for_the_branch_key() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let relays = BranchKeySiblingRelays::publish(&runtime, &domain);
    let evicted = string_branch_key("tenant", "acme");
    let admitted = string_branch_key("tenant", "globex");
    let ending_route = relays.ending_route(&evicted);
    let sibling_ingress = relays.sibling_services.ingress_slot(&evicted, Unit::SINGLE);
    let owner_task = runtime
        .spawn_relay_owner_task(
            &domain,
            &relays.ending,
            Unit::SINGLE,
            relays.ending_services.clone(),
            RelayRetention {
                branch_ttl: None,
                branch_capacity: Some(nonzero!(1usize)),
            },
        )
        .expect("a whole relay schedules its single unit");
    relays.enqueue_owner_batch(&evicted).await;
    relays.enqueue_owner_batch(&admitted).await;

    timeout(
        Duration::from_secs(10),
        ending_route.cancellation().cancelled(),
    )
    .await
    .expect("the relay owner should retire its own channel when it evicts the branch");
    owner_task
        .stop(crate::runtime::TaskStopWait::Finish {
            report_after: Duration::from_secs(1),
        })
        .await
        .expect("relay owner should stop");

    assert!(
        !sibling_ingress.cancellation().is_cancelled(),
        "another relay's channel for the evicted branch key must stay open"
    );
}

#[nervix_primitives::test]
async fn stop_domain_execution_leaves_relay_branch_presence_to_its_owner() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let relay = named("notifications");
    let branch = string_branch_key("tenant", "acme");
    publish_state_identity(&runtime, &domain, ModelKind::Relay, &relay);
    let presence = runtime
        .relay_branch_presence(&domain, &relay, Unit::SINGLE)
        .expect("the relay's state identity is published");
    let mut owner = OwnedBranches::<BranchKey, ()>::claim(presence.clone());
    owner
        .admit(
            branch.as_ref(),
            Timestamp::from_unix_nanos(1),
            None,
            |_, _| Ok::<(), std::convert::Infallible>(()),
        )
        .expect("the test constructor cannot fail");
    let (shutdown, _) = watch::channel(false);

    runtime
        .stop_domain_execution(
            &domain,
            DomainExecution {
                mqtt_ingestor_clients: HashMap::default(),
                revision: test_execution_revision(&domain, Vec::new()),
                start_version: 0,
                domain_clock: test_domain_clock(&domain),
                shutdown,
                routing: DomainRouting::new(DomainRoutingSnapshot::default()),

                parametrized_entrypoints: HashMap::default(),
                endpoint_routes: HashMap::default(),
                node_tasks: HashMap::default(),
                emitter_tasks: HashMap::default(),
                generator_tasks: HashMap::default(),
                reingestor_tasks: HashMap::default(),
                placement_tasks: HashMap::default(),
                relay_state_tasks: BTreeMap::default(),
                relay_owner_tasks: BTreeMap::default(),
                tasks: Vec::new(),
            },
            runtime.emitter_finish_deadline(),
        )
        .await;

    assert!(presence.contains(branch.as_ref()));
    drop(owner);
}

/// A batch for `key` whose completion reports when the relay owner has fanned it out.
fn presence_test_batch(key: Option<BranchKey>) -> (RelayRecordBatch, AckCompletion) {
    let (acks, completion) = AckSet::root();
    let batch = RelayRecordBatch::single(test_schema(&[]), key, test_runtime_row([]), acks)
        .expect("relay batch should build");
    (batch, completion)
}

#[nervix_primitives::test]
async fn an_ended_producer_cannot_attach_to_a_recreated_relay_branch() {
    let runtime = Runtime::default();
    let services = test_relay_boundary_services();
    let mut producer = ConcreteRelayRuntime::new(ConcreteRelayRuntimeBuild {
        delivery_lifetime: CancellationToken::new(),
        runtime,
        domain: domain("default"),
        relay: named("orders"),
        services: services.clone(),
        key: None,
    });
    producer.retire();
    services.channels.retire_branch(&None);
    assert!(
        !services
            .channels
            .bind_relay(&None, Unit::SINGLE)
            .is_retired()
    );
    let (batch, completion) = presence_test_batch(None);
    assert!(producer.dispatch_boundary(&batch).await.is_err());
    assert!(matches!(completion.wait().await, AckOutcome::NoAck(_)));
}

/// Hand `key`'s next batch to the owner of `services` and wait until the owner has fanned it out.
async fn fan_out_through_owner(services: &RelayBoundaryServices, key: &Option<BranchKey>) {
    let (batch, completion) = presence_test_batch(key.clone());
    services
        .enqueue_owner_batch(&batch, Unit::SINGLE)
        .await
        .expect("owner should admit the batch");
    // The owner holds a share attached to this one, so the root completes once the owner has
    // fanned the batch out and acknowledged its share.
    batch.ack_success();
    let outcome = timeout(Duration::from_secs(5), completion.wait())
        .await
        .expect("the owner acknowledges each batch after fanning it out");
    assert_eq!(outcome, AckOutcome::Ack);
}

/// Relay services of their own that report to `presence`, as a rebuilt execution's services report
/// to the presence the relay's state placement keeps.
fn services_reporting_to(presence: RelayBranchPresence) -> Arc<RelayBoundaryServices> {
    Arc::new(RelayBoundaryServices::new(
        RelayBoundaryFanout::direct_with_capacity(STUPID_CHANNEL_CAPACITY_REMOVE_ME),
        0,
        0,
        Vec::new(),
        None,
        RelayBranchPresences::single(presence),
        nervix_primitives::sync::Arc::new(crate::runtime_ack::AckRootTracker::default()),
    ))
}

#[nervix_primitives::test]
async fn an_established_relay_branch_publishes_its_presence_once_across_successive_batches() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let relay = named("orders");
    let services = test_relay_boundary_services();
    let owner_task = runtime
        .spawn_relay_owner_task(
            &domain,
            &relay,
            Unit::SINGLE,
            services.clone(),
            RelayRetention {
                branch_ttl: Some(Duration::from_secs(300)),
                branch_capacity: Some(nonzero!(4usize)),
            },
        )
        .expect("a whole relay schedules its single unit");
    let acme = string_branch_key("tenant", "acme");

    fan_out_through_owner(&services, &acme).await;
    let published = single_presence(&services).load();
    assert!(published.contains(acme.as_ref()));
    for _ in 0..16 {
        nervix_primitives::task::consume_budget().await;
        fan_out_through_owner(&services, &acme).await;
    }

    assert!(
        StdArc::ptr_eq(&published, &single_presence(&services).load()),
        "batches for an established branch must leave its published presence untouched"
    );
    owner_task
        .stop(crate::runtime::TaskStopWait::Finish {
            report_after: Duration::from_secs(1),
        })
        .await
        .expect("relay owner should stop");
    assert!(!services.holds_branch(&acme));
}

#[nervix_primitives::test]
async fn a_successor_owner_starts_from_an_empty_presence_after_its_predecessor_was_aborted() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let relay = named("orders");
    let presence: RelayBranchPresence = Arc::new(BranchPresence::new());
    let acme = string_branch_key("tenant", "acme");
    let beta = string_branch_key("tenant", "beta");
    let predecessor_services = services_reporting_to(presence.clone());
    let predecessor = runtime
        .spawn_relay_owner_task(
            &domain,
            &relay,
            Unit::SINGLE,
            predecessor_services.clone(),
            RelayRetention::default(),
        )
        .expect("a whole relay schedules its single unit");
    fan_out_through_owner(&predecessor_services, &acme).await;
    assert!(presence.contains(acme.as_ref()));

    // An enforced stop ends the owner task at once, before its teardown runs.
    predecessor.task.abort();
    predecessor
        .task
        .join_after_shutdown("aborted relay owner")
        .await;
    let successor_services = services_reporting_to(presence.clone());
    let successor = runtime
        .spawn_relay_owner_task(
            &domain,
            &relay,
            Unit::SINGLE,
            successor_services.clone(),
            RelayRetention::default(),
        )
        .expect("a whole relay schedules its single unit");

    assert!(
        !presence.contains(acme.as_ref()),
        "a successor must not report a branch only its aborted predecessor held"
    );
    fan_out_through_owner(&successor_services, &beta).await;
    assert!(presence.contains(beta.as_ref()));
    assert!(!presence.contains(acme.as_ref()));
    successor
        .stop(crate::runtime::TaskStopWait::Finish {
            report_after: Duration::from_secs(1),
        })
        .await
        .expect("relay owner should stop");
}

#[nervix_primitives::test]
async fn an_ending_predecessor_owner_cannot_clear_its_successors_presence() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let relay = named("orders");
    let presence: RelayBranchPresence = Arc::new(BranchPresence::new());
    let acme = string_branch_key("tenant", "acme");
    let beta = string_branch_key("tenant", "beta");
    let predecessor_services = services_reporting_to(presence.clone());
    let predecessor = runtime
        .spawn_relay_owner_task(
            &domain,
            &relay,
            Unit::SINGLE,
            predecessor_services.clone(),
            RelayRetention::default(),
        )
        .expect("a whole relay schedules its single unit");
    fan_out_through_owner(&predecessor_services, &acme).await;

    let successor_services = services_reporting_to(presence.clone());
    let successor = runtime
        .spawn_relay_owner_task(
            &domain,
            &relay,
            Unit::SINGLE,
            successor_services.clone(),
            RelayRetention::default(),
        )
        .expect("a whole relay schedules its single unit");
    fan_out_through_owner(&successor_services, &beta).await;
    predecessor
        .stop(crate::runtime::TaskStopWait::Finish {
            report_after: Duration::from_secs(1),
        })
        .await
        .expect("the predecessor drains and ends");

    assert!(
        presence.contains(beta.as_ref()),
        "an ending predecessor must not clear the branches its successor holds"
    );
    assert!(!presence.contains(acme.as_ref()));
    successor
        .stop(crate::runtime::TaskStopWait::Finish {
            report_after: Duration::from_secs(1),
        })
        .await
        .expect("relay owner should stop");
    assert!(!presence.contains(beta.as_ref()));
}

#[nervix_primitives::test]
async fn relay_state_shutdown_drains_every_ready_batch() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let relay = named::<RelayName>("materialized_orders");
    let schema = test_schema(&[("value", ParseAsType::I64)]);
    let mut assignment = runtime.replicated_materialized_stream_state(
        RuntimeStatePlacement {
            domain: domain.clone(),
            state: RuntimeState::MaterializedRelay {
                schema: SchemaFingerprint::from_digest([7; 32]),
            },
            kind: ModelKind::Relay,
            identifier: ModelName::from(&relay.clone()),
            unit: nervix_models::Unit::SINGLE,
            branch_key: None,
        },
        schema.arrow_schema(),
        None,
        Vec::new(),
        None,
    );
    let state = assignment
        .originator
        .take()
        .expect("branch-local state should grant authoritative access");
    let read = state.read().clone();
    let broadcast = RelayBroadcast::with_capacity(nonzero_capacity(2));
    let receiver = RelayRuntimeFanIn::new(broadcast.new_receiver());
    let task = runtime.spawn_relay_state_task(
        &domain,
        RelayStateTaskSpec {
            relay: relay.clone(),
            unit: Unit::SINGLE,
            partitioning: RelayPartitioning::Whole,
            state,
            retention: RelayRetention::default(),
            receiver,
            transition: None,
            parked_capacity: 1,
        },
    );
    let acme = string_branch_key("tenant", "acme");
    let beta = string_branch_key("tenant", "beta");
    for (key, value) in [(acme.clone(), 1), (beta.clone(), 2)] {
        nervix_primitives::task::consume_budget().await;
        broadcast
            .broadcast(
                RelayRecordBatch::single(
                    schema.clone(),
                    key,
                    test_runtime_row([("value".to_string(), RuntimeValue::I64(value))])
                        .with_ingested_at_watermarks(Timestamp::from_unix_nanos(value)),
                    AckSet::empty(),
                )
                .expect("materialized batch should build"),
            )
            .await
            .expect("materialized batch should queue");
    }

    task.stop(crate::runtime::TaskStopWait::Finish {
        report_after: Duration::from_secs(1),
    })
    .await
    .expect("relay state task should drain before the shutdown deadline");

    assert!(read.record(&acme).is_some());
    assert!(read.record(&beta).is_some());
    assert_eq!(
        runtime
            .node_quiesce_counters(&domain, NodeRef::new(ModelKind::Relay, &relay))
            .outstanding_work(),
        0
    );
}

#[nervix_primitives::test]
async fn direct_fanout_owner_buffer_uses_configured_capacity() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let relay = named("orders");
    let schema = test_schema(&[]);
    let fanout = runtime
        .relay_boundary_fanout_with_capacity(
            &domain,
            &relay,
            nonzero_capacity(1),
            unparametrized_subscription_definition(&[]),
        )
        .await;
    let (mut receiver, _owner_buffer) =
        fanout.activate_owner_buffer(Unit::SINGLE, relay_metrics(&runtime, &domain, &relay));
    let owner_buffer = fanout
        .owner_buffer(Unit::SINGLE)
        .expect("owner buffer must be active");

    owner_buffer
        .batches
        .broadcast(
            RelayRecordBatch::single(
                schema.clone(),
                string_branch_key("branch", "first"),
                test_runtime_row([]),
                AckSet::empty(),
            )
            .expect("first batch should build"),
        )
        .await
        .expect("first send should succeed");

    let pending_send = nervix_primitives::task::spawn({
        let owner_buffer = owner_buffer.clone();
        async move {
            owner_buffer
                .batches
                .broadcast(
                    RelayRecordBatch::single(
                        schema,
                        string_branch_key("branch", "second"),
                        test_runtime_row([]),
                        AckSet::empty(),
                    )
                    .expect("second batch should build"),
                )
                .await
        }
    });

    sleep(Duration::from_millis(50)).await;
    assert!(
        !pending_send.is_finished(),
        "second send must wait for receiver capacity"
    );

    let first = receiver
        .recv()
        .await
        .expect("receiver should get first batch");
    assert_eq!(key_label(&first.key), r#"{"branch":"first"}"#);

    pending_send
        .await
        .expect("pending send should join")
        .expect("second send should succeed");

    let second = receiver
        .recv()
        .await
        .expect("receiver should get second batch");
    assert_eq!(key_label(&second.key), r#"{"branch":"second"}"#);
}

#[nervix_primitives::test]
async fn relay_boundary_fanout_resize_preserves_existing_owner_receiver() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let relay = named("orders");
    let schema = test_schema(&[]);
    let fanout = runtime
        .relay_boundary_fanout_with_capacity(
            &domain,
            &relay,
            nonzero_capacity(1),
            unparametrized_subscription_definition(&[]),
        )
        .await;
    let (mut receiver, _owner_buffer) =
        fanout.activate_owner_buffer(Unit::SINGLE, relay_metrics(&runtime, &domain, &relay));
    let resized = runtime
        .relay_boundary_fanout_with_capacity(
            &domain,
            &relay,
            nonzero_capacity(5),
            unparametrized_subscription_definition(&[]),
        )
        .await;

    let broadcast = match (&fanout, &resized) {
        (RelayBoundaryFanout::Direct(original), RelayBoundaryFanout::Direct(resized_fanout)) => {
            assert!(Arc::ptr_eq(original, resized_fanout));
            assert_eq!(resized_fanout.owner_buffer_len(Unit::SINGLE), Some((0, 5)));
            assert_eq!(resized_fanout.subscriptions.receivers().capacity(), 1);
            assert_eq!(resized_fanout.attached_runtime_consumers.capacity(), 1);
            assert_eq!(resized_fanout.detached_runtime_consumers.capacity(), 1);
            resized_fanout
                .owner_buffer(Unit::SINGLE)
                .expect("owner buffer must remain active")
        }
        _ => panic!("unparametrized relay must use direct fanout"),
    };

    broadcast
        .batches
        .broadcast(
            RelayRecordBatch::single(
                schema,
                string_branch_key("branch", "after_resize"),
                test_runtime_row([]),
                AckSet::empty(),
            )
            .expect("batch should build"),
        )
        .await
        .expect("send after resize should succeed");

    let batch = receiver
        .recv()
        .await
        .expect("existing receiver should get batch after resize");
    assert_eq!(key_label(&batch.key), r#"{"branch":"after_resize"}"#);
}
#[test]
fn relay_batch_estimated_bytes_counts_arrow_payload_buffers() {
    let schema = test_schema(&[
        ("tenant", ParseAsType::String),
        ("user_id", ParseAsType::U32),
    ]);
    let batch = RelayRecordBatch::single(
        schema,
        None,
        test_runtime_row([
            (
                "tenant".to_string(),
                RuntimeValue::String("acme".to_string()),
            ),
            ("user_id".to_string(), RuntimeValue::U32(42)),
        ]),
        AckSet::empty(),
    )
    .expect("relay batch should build");
    let payload_bytes = batch
        .batch
        .batch()
        .columns()
        .iter()
        .map(|column| -> u64 {
            column
                .to_data()
                .get_slice_memory_size()
                .expect("test Arrow type should report its logical payload size")
                .arch_into()
        })
        .sum::<u64>();
    let allocated_bytes = batch
        .batch
        .batch()
        .columns()
        .iter()
        .map(|column| -> u64 { column.get_array_memory_size().arch_into() })
        .sum::<u64>();

    assert!(allocated_bytes > payload_bytes);
    assert_eq!(batch.estimated_bytes(), payload_bytes);
}

/// A decoded relay body is held to the payload its columns carry, not to the capacity Arrow
/// allocated while decoding them.
///
/// Every relay size limit is written in payload terms: `MAX BATCH SIZE`, the relay metrics and
/// the decoded bound a peer's body is measured against. The two numbers diverge widely for
/// string columns, so a guard that compared the allocated capacity against a payload limit
/// refused bodies the relay had itself produced, and the caller dropped the whole batch.
#[nervix_primitives::test]
async fn a_decoded_body_is_bounded_by_the_payload_it_carries() {
    use nervix_execution::{ExecutionConfig, OperationLimits};
    use ubyte::ByteUnit;

    let schema = test_schema(&[
        ("tenant", ParseAsType::String),
        ("user_id", ParseAsType::U32),
    ]);
    let batch = RelayRecordBatch::single(
        Arc::clone(&schema),
        None,
        test_runtime_row([
            (
                "tenant".to_string(),
                RuntimeValue::String("acme".to_string()),
            ),
            ("user_id".to_string(), RuntimeValue::U32(42)),
        ]),
        AckSet::empty(),
    )
    .expect("relay batch should build");

    let generous = Executor::default();
    let body = batch
        .batch
        .encode_arrow_ipc(&generous)
        .await
        .expect("the body should encode");
    let decoded = schema
        .decode_arrow_body(
            &generous,
            body.clone(),
            generous.limits().relay_decoded_bytes.as_u64(),
        )
        .await
        .expect("the body should decode under the default limits");
    let payload = decoded.estimated_bytes();
    let allocated = decoded
        .batch()
        .columns()
        .iter()
        .map(|column| -> u64 { column.get_array_memory_size().arch_into() })
        .sum::<u64>();
    assert!(
        allocated > payload,
        "the batch must over-allocate for this bound to distinguish the two measures"
    );

    // A bound the payload fits and the allocation does not. Measured the old way this body
    // was refused; measured the way the relay sizes its own batches it is accepted.
    let midpoint = payload
        .checked_add(allocated.abs_diff(payload) / 2)
        .expect("two column sizes sum below the address space");
    let executor = Executor::new(ExecutionConfig {
        limits: OperationLimits {
            relay_decoded_bytes: ByteUnit::Byte(midpoint),
            ..OperationLimits::default()
        },
        ..ExecutionConfig::default()
    })
    .expect("a decoded bound below the default holds the default budgets");
    schema
        .decode_arrow_body(
            &executor,
            body,
            executor.limits().relay_decoded_bytes.as_u64(),
        )
        .await
        .expect("a body whose payload fits the decoded bound decodes");
}

/// A relay batch delivered to three destinations is encoded once and shared.
///
/// The body every destination carries is the same allocation, not three copies of the same
/// bytes, and it decodes back to exactly the fields, nulls and branch the source batch had.
/// Only the target relay and the acknowledgement obligations differ per destination.
#[nervix_primitives::test]
async fn a_three_destination_fanout_shares_one_encoded_body() {
    let executor = Executor::default();
    let schema = Arc::new(compile_schema(&CreateSchema {
        labels: Default::default(),
        name: named::<SchemaName>("orders"),
        fields: vec![
            nervix_models::SchemaField {
                name: named("user_id"),
                ty: ParseAsType::U32,
                optional: false,
                sensitive: false,
            },
            nervix_models::SchemaField {
                name: named("note"),
                ty: ParseAsType::String,
                optional: true,
                sensitive: true,
            },
        ],
    }));
    let key = u32_branch_key("user_id", 7);
    // The optional field is left uninitialized, so it finalizes as a typed null and the
    // fanout has a null to preserve.
    let batch = RelayRecordBatch {
        key: key.clone(),
        keys: vec![key.clone()],
        batch: Arc::new(
            schema
                .batch_from_test_rows([[("user_id".to_string(), RuntimeValue::U32(7))]])
                .expect("the fanout test batch should build"),
        ),
        metadata: RecordMetadataColumns::from_rows([test_runtime_row([(
            "user_id".to_string(),
            RuntimeValue::U32(7),
        )])
        .with_ingested_at_watermarks(Timestamp::from_unix_nanos(11))
        .metadata()
        .clone()]),
        acks: vec![AckSet::empty()],
        relay_hold: None,
    };

    let admitted_before = executor.snapshot().data_cpu.admitted;
    let body = batch
        .batch
        .encode_arrow_ipc(&executor)
        .await
        .expect("the fanout body should encode");
    assert_eq!(
        executor
            .snapshot()
            .data_cpu
            .admitted
            .checked_sub(admitted_before)
            .expect("the admitted count only grows"),
        1,
        "one batch is one encode, however many destinations receive it"
    );

    let domain = domain("default");
    let source = ClusterNodeIdentity::new(
        ClusterNodeName::parse("node-source").expect("valid name"),
        ClusterNodeIncarnation::new(1),
    );
    let consumers = ["one", "two", "three"].map(|relay| RemoteRuntimeConsumer {
        node_id: ClusterNodeName::parse(&format!("node-{relay}")).expect("valid name"),
        relay: named::<RelayName>(relay),
        mode: Some(AckMode::Attached),
        unit_modes: BTreeMap::new(),
    });
    let payloads = consumers
        .iter()
        .enumerate()
        .map(|(index, consumer)| {
            routed_payload(RoutedDelivery {
                ack_timing: nervix_models::RemoteAckTiming::default(),
                decoded_bytes: crate::runtime_schema::batch_payload_bytes(batch.batch.batch()),
                delivery: RelayDelivery {
                    channel_incarnation: [1; 16],
                    sequence: index.arch_into(),
                },
                first_message: RelayMessagePosition::new([2; 16], 0),
                domain: &domain,
                unit: Unit::SINGLE,
                consumer,
                batch: &batch,
                batch_ipc: body.clone(),
                acks: vec![Some(RemoteAckRegistration {
                    ack_id: index.arch_into(),
                    registrar: source.clone(),
                })],
            })
        })
        .collect::<Vec<_>>();

    for payload in &payloads[1..] {
        assert!(
            payload
                .batch_ipc
                .shares_allocation_with(&payloads[0].batch_ipc),
            "every destination carries the one allocation the batch was encoded into"
        );
    }
    for (index, payload) in payloads.iter().enumerate() {
        assert_eq!(payload.relay, consumers[index].relay);
        assert_eq!(payload.key, BranchKey::to_remote_key(&key));
        assert_eq!(
            payload.acks,
            vec![Some(RemoteAckRegistration {
                ack_id: index.arch_into(),
                registrar: source.clone(),
            })],
            "each destination owes its own acknowledgement"
        );
        let decoded = schema
            .decode_arrow_body(
                &executor,
                payload.batch_ipc.clone(),
                executor.limits().relay_decoded_bytes.as_u64(),
            )
            .await
            .expect("every destination decodes the shared body");
        assert_eq!(decoded.batch(), batch.batch.batch());
        assert!(
            decoded.batch().column(1).is_null(0),
            "the optional field stays a typed null through the fanout"
        );
    }
}

/// A schedule declaring `notifications` over one `user_id` field, or no relay at all.
#[path = "relay_boundary_subscription_tests.rs"]
mod subscription_tests;

#[path = "relay_boundary_channel_tests.rs"]
mod channel_tests;
