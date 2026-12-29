//! Remote dispatch and acknowledgement lifecycle regressions.
//!
//! Layer: test harness.
//! - **Owns.** Production remote dispatch, admission and acknowledgement lifetime assertions.
//! - **Depends on.** Runtime fixtures and the production relay and acknowledgement owners.
//! - **Must not know.** Connector implementations or parser internals.

use std::time::Duration;

use futures_util::FutureExt as _;
use nervix_models::{AckMode, ClusterNodeName, RemoteAckOutcome};
use nervix_primitives::{
    sync::{oneshot, watch},
    time::{Instant, sleep, timeout},
};

use super::*;
use crate::{
    runtime::remote_ack_owner::TestMembership,
    runtime_ack::{AckCompletion, AckOutcome, AckSet, AckWaitOutcome},
};

/// Scheduler-independent hang guard for event-driven unit-test observations.
const ASYNC_EVENT_FAILSAFE: Duration = Duration::from_secs(30);

#[nervix_primitives::test(start_paused = true)]
async fn runtime_report_chain_remote_admission_response_log() {
    use crate::runtime::report_observer::ReportLogObserver;

    let runtime = Runtime::default();
    let local = named::<ClusterNodeName>("node-1");
    attach_loopback_cluster(&runtime, &local).await;
    runtime
        .inner
        .remote_dispatcher
        .load_full()
        .assured("the loopback cluster installs its dispatcher")
        .interconnect
        .shutdown(crate::application::test_fixtures::test_teardown_ceiling())
        .await;
    let admission = RemoteAckRegistration {
        ack_id: 7,
        registrar: ClusterNodeIdentity::new(
            named("node-2"),
            nervix_models::ClusterNodeIncarnation::new(1),
        ),
    };
    let mut logs = ReportLogObserver::new();
    logs.observe(runtime.send_remote_relay_admission_outcome(&admission, RemoteAckOutcome::Ack))
        .await;
    let record = logs.next("failed to return relay admission response");
    assert_eq!(record.fields["admission_id"], "7");
    assert_eq!(
        record.fields["error"],
        "failed to send a remote payload to node 'node-2': transport is shutting down"
    );
}

struct DropNotice(Option<oneshot::Sender<()>>);

impl Drop for DropNotice {
    fn drop(&mut self) {
        if let Some(sender) = self.0.take() {
            sender
                .send(())
                .means_peer_left("remote ACK watcher cancellation test");
        }
    }
}

#[test]
fn a_reingestor_on_another_node_consumes_the_relays_this_node_owns() {
    let domain = domain("default");
    let fixture = EntrypointTestDomain {
        relays: &["incoming", "outgoing"],
        fields: &[("value", nervix_models::ParseAsType::I64)],
        branch_fields: &[],
    };
    let reingestor = nervix_models::CreateReingestor {
        labels: Default::default(),
        memory_request: None,
        name: named("repartition"),
        from: nervix_models::ProcessorInputs::single(named("incoming")),
        output_routes: with_inherit_all(nervix_models::ProcessorOutputs::single(named("outgoing")))
            .with_flush_policy(FlushPolicy::Immediate)
            .with_parametrization(nervix_models::RouteParametrization::Unparametrized),
        mode: AckMode::Detached,
        materialized_state: Vec::new(),
        filter_where: None,
        error_arms: nervix_models::ErrorArms::NONE,
    };
    let plans = fixture.plans(
        &domain,
        vec![nervix_models::Model::Reingestor(reingestor.clone())],
    );
    let owner = ClusterNodeName::parse("node-1").assured("the fixture node name is valid");
    let executor = ClusterNodeName::parse("node-2").assured("the fixture node name is valid");
    let mut scheduled = plans.scheduled;
    for (node, placement) in scheduled.placement.nodes_mut() {
        let runs_on = if node.kind == ModelKind::Reingestor {
            &executor
        } else {
            &owner
        };
        placement.place_every_unit(Some(runs_on.clone()), vec![runs_on.clone()]);
    }
    let revision = ExecutionRevision::from_scheduled(&scheduled)
        .assured("the fixture schedule resolves its complete execution plans");

    let owned = Runtime::remote_runtime_consumers_for_revision(&revision, &owner);
    let consumers = owned
        .get(&named::<RelayName>("incoming"))
        .assured("the remote reingestor reads the relay this node owns");
    assert_eq!(consumers.len(), 1);
    assert_eq!(consumers[0].node_id, executor);
    assert_eq!(consumers[0].mode, Some(AckMode::Detached));
    assert!(!owned.contains_key(&named::<RelayName>("outgoing")));

    let executing = Runtime::remote_runtime_consumers_for_revision(&revision, &executor);
    assert!(executing.is_empty());
}

#[nervix_primitives::test]
async fn runtime_shutdown_cancels_remote_ack_watcher_tasks() {
    let runtime = Runtime::default();
    let (started_tx, started_rx) = oneshot::channel();
    let (dropped_tx, dropped_rx) = oneshot::channel();
    runtime.spawn_remote_ack_watcher_task(move || async move {
        let _notice = DropNotice(Some(dropped_tx));
        started_tx
            .send(())
            .means_peer_left("remote ACK watcher cancellation test starter");
        std::future::pending::<()>().await;
    });
    started_rx
        .await
        .assured("the tracked watcher sends before entering its pending state");

    runtime.shutdown().await;

    let dropped = timeout(ASYNC_EVENT_FAILSAFE, dropped_rx).await;
    assert!(
        dropped.is_ok(),
        "runtime shutdown should cancel a pending remote ACK watcher"
    );
    dropped
        .verified("the watcher cancellation deadline was checked by the assertion above")
        .assured("dropping the watcher always sends its drop notice");
    assert!(runtime.inner.remote_ack_watcher_tasks.is_empty());
}

#[nervix_primitives::test(start_paused = true)]
async fn ack_alive_resets_ingestor_ack_timeout() {
    let (acks, mut completion) = AckSet::root();
    let ack_task = acks.clone();

    nervix_primitives::task::spawn(async move {
        sleep(Duration::from_millis(100)).await;
        ack_task.ack_alive();
        sleep(Duration::from_millis(150)).await;
        ack_task.ack_success();
    });

    assert_eq!(
        completion
            .wait_while_alive(Duration::from_millis(200))
            .await,
        AckWaitOutcome::Resolved(AckOutcome::Ack)
    );
}

/// A runtime's stop ends an envelope it keeps sending to a node whose process is gone while no
/// membership publication has removed the node: a stopping node no longer follows membership, so
/// nothing else would end the resend, and the stop of a node whose peers stop with it would wait
/// for it forever.
#[nervix_primitives::test]
async fn a_runtime_stop_ends_an_envelope_sent_again_to_a_node_nothing_answers_for() {
    let (runtime, dispatcher) = joined_runtime().await;
    let gone = ClusterNodeName::parse("node-9").expect("the fixture node name is valid");
    // Nothing listens on port 1, so every connection to the node is refused, while no published
    // live set says the node left.
    dispatcher.interconnect.register_outbound_target(
        gone.clone(),
        nervix_models::NodeEndpoint::from(std::net::SocketAddr::from(([127, 0, 0, 1], 1))),
    );
    let sending = {
        let dispatcher = dispatcher.clone();
        let gone = gone.clone();
        nervix_primitives::task::spawn(async move {
            dispatcher
                .dispatch(
                    &gone,
                    Envelope::Control(nervix_interconnect::ControlEnvelope::Terminate),
                )
                .await
        })
    };
    sleep(Duration::from_millis(200)).await;
    assert!(
        !sending.is_finished(),
        "an envelope to a node membership keeps is sent again"
    );

    runtime.shutdown().await;

    let ended = timeout(ASYNC_EVENT_FAILSAFE, sending)
        .await
        .expect("the runtime's stop ends the resend")
        .expect("the sending task joins");
    let error = ended.expect_err("an envelope that never reached its node is not delivered");
    assert!(
        matches!(
            error.current_context(),
            RemoteDispatchError::RuntimeStopped { target } if target == &gone
        ),
        "{error:?}"
    );
    dispatcher
        .interconnect
        .shutdown(crate::application::test_fixtures::test_teardown_ceiling())
        .await;
}

/// An envelope to a node that membership no longer lists ends at once as the node's departure,
/// before any send: the outcome a node that left needs is never sent to it.
#[nervix_primitives::test]
async fn an_envelope_to_a_node_that_left_the_cluster_ends_as_its_departure() {
    let (runtime, dispatcher) = joined_runtime().await;
    let gone = ClusterNodeName::parse("node-9").expect("the fixture node name is valid");
    dispatcher.interconnect.register_outbound_target(
        gone.clone(),
        nervix_models::NodeEndpoint::from(std::net::SocketAddr::from(([127, 0, 0, 1], 1))),
    );
    dispatcher
        .interconnect
        .replace_live_nodes(&std::collections::BTreeSet::from([dispatcher
            .local_node_id()
            .clone()]));

    let error = timeout(
        ASYNC_EVENT_FAILSAFE,
        dispatcher.dispatch(
            &gone,
            Envelope::Control(nervix_interconnect::ControlEnvelope::Terminate),
        ),
    )
    .await
    .expect("the node's departure ends the envelope at once")
    .expect_err("an envelope to a node that left is not delivered");
    assert!(
        matches!(
            error.current_context(),
            RemoteDispatchError::TargetLeft { target } if target == &gone
        ),
        "{error:?}"
    );

    runtime.shutdown().await;
    dispatcher
        .interconnect
        .shutdown(crate::application::test_fixtures::test_teardown_ceiling())
        .await;
}

/// A runtime attached to a loopback cluster of one node, and the dispatcher that hands out its
/// registrations.
async fn joined_runtime() -> (Runtime, StdArc<RemoteDispatcher>) {
    let runtime = Runtime::default();
    let node = ClusterNodeName::parse("node-1").expect("the fixture node name is valid");
    attach_loopback_cluster(&runtime, &node).await;
    let dispatcher = runtime
        .inner
        .remote_dispatcher
        .load_full()
        .expect("attaching the loopback cluster attaches the dispatcher");
    (runtime, dispatcher)
}

#[nervix_primitives::test]
async fn a_cancelled_remote_delivery_resolves_its_records_and_returns_its_owner() {
    use crate::runtime::{
        relay_boundary::RelayOutboundSlot,
        relay_delivery_charge::tests::{course, prepare},
        relay_slicing::OutboundRelayBody,
        test_fixtures::test_schema,
    };

    let (runtime, dispatcher) = joined_runtime().await;
    let (acks, completion) = AckSet::root();
    let rows = test_schema(&[("value", nervix_models::ParseAsType::String)])
        .batch_from_test_rows([[(
            "value".to_string(),
            crate::runtime_schema::RuntimeValue::String("a".to_string()),
        )]])
        .assured("the fixture batch builds");
    let slot = RelayOutboundSlot::new();
    let _gate = slot
        .lock_for_delivery()
        .await
        .assured("the fixture channel stays open");
    let receiver = receiving_node();
    let mut outbound = OutboundRelayBody::new(&rows);
    let prepared = prepare(
        &dispatcher,
        course(&dispatcher, &receiver, &slot),
        &mut outbound,
        Some(vec![acks]),
    )
    .await;
    let delivery = prepared
        .records
        .assured("a delivery that reports acknowledgements stores their records");
    drop(prepared.payload);
    drop(prepared.question);
    drop(outbound);
    let registration = delivery.registrations()[0]
        .clone()
        .assured("the fixture row has an acknowledgement");
    assert!(dispatcher.registry.holds_ack(registration.ack_id));
    drop(delivery);
    assert_eq!(
        completion.wait().await,
        AckOutcome::NoAck("remote delivery ended before admission".to_string())
    );
    assert!(!dispatcher.registry.holds_ack(registration.ack_id));
    assert_eq!(dispatcher.executor.snapshot().data.total_bytes, 0);
    runtime.shutdown().await;
}

#[nervix_primitives::test]
async fn remote_ack_watcher_memory_is_released_when_the_registrar_run_differs() {
    let (runtime, dispatcher) = joined_runtime().await;
    let (acks, completion) = AckSet::root();
    let registration = from_an_earlier_run(&dispatcher.registration(1));
    let timing = nervix_models::RemoteAckTiming::default();
    runtime.spawn_remote_ack_watchers(
        named::<DomainName>("watcher"),
        None,
        dispatcher.clone(),
        vec![RemoteAckWatch::new(completion, registration, timing)],
        runtime.charged_ack_watches(NonZeroUsize::MIN),
        timing,
    );
    timeout(ASYNC_EVENT_FAILSAFE, async {
        while runtime.inner.remote_ack_watcher_tasks.len() > 1 {
            nervix_primitives::task::yield_now().await;
        }
    })
    .await
    .assured("the published registrar incarnation ends the stale watcher");
    assert_eq!(dispatcher.executor.snapshot().data.total_bytes, 0);
    acks.ack_success();
    runtime.shutdown().await;
}

#[nervix_primitives::test]
async fn wide_remote_ack_batch_owns_one_charged_task_and_releases_it_on_shutdown() {
    let (runtime, dispatcher) = joined_runtime().await;
    let count = 8192;
    let mut roots = Vec::with_capacity(count);
    let mut watches = Vec::with_capacity(count);
    for _ in 0..count {
        let (root, completion) = AckSet::root();
        roots.push(root);
        watches.push(RemoteAckWatch::new(
            completion,
            dispatcher.registration(1),
            nervix_models::RemoteAckTiming::default(),
        ));
    }
    let charge = runtime.charged_ack_watches(
        NonZeroUsize::new(count).assured("the fixture watches more than one row"),
    );
    let executor = dispatcher.executor.clone();
    let expected_bytes =
        u64::try_from(count * 1024 + 4096).assured("the fixture's watcher allocation fits in u64");
    assert_eq!(executor.snapshot().data.total_bytes, expected_bytes);
    runtime.spawn_remote_ack_watchers(
        named::<DomainName>("watcher"),
        None,
        dispatcher,
        watches,
        charge,
        nervix_models::RemoteAckTiming::default(),
    );
    assert_eq!(runtime.inner.remote_ack_watcher_tasks.len(), 2);
    assert_eq!(executor.snapshot().data.total_bytes, expected_bytes,);
    runtime.shutdown().await;
    assert_eq!(executor.snapshot().data.total_bytes, 0,);
    drop(roots);
}

/// A registration the fixture's registering node handed out in its run `incarnation`.
fn registered_by(incarnation: ClusterNodeIncarnation) -> RemoteAckRegistration {
    RemoteAckRegistration {
        ack_id: 1,
        registrar: ClusterNodeIdentity::new(
            ClusterNodeName::parse("node-1").expect("the fixture node name is valid"),
            incarnation,
        ),
    }
}

fn after(start: Instant, elapsed: Duration) -> Instant {
    start
        .checked_add(elapsed)
        .expect("a fixture instant a few seconds ahead fits the monotonic clock")
}

/// A failure detector that drops the registrar's run from the live view does not end that run:
/// while membership keeps the registrar's node, the watch keeps reporting, and the outcome the
/// root reaches meanwhile is returned at once.
#[nervix_primitives::test]
async fn an_outcome_reached_while_the_live_view_misses_the_registrar_is_returned_at_once() {
    let run = ClusterNodeIncarnation::new(7);
    let (acks, completion) = AckSet::root();
    let mut watch = RemoteAckWatch::new(
        completion,
        registered_by(run),
        nervix_models::RemoteAckTiming::default(),
    );
    let start = Instant::now();
    let RemoteAckWatchReport::Send(first) = watch.next_report(None, Some(run), true, false, start)
    else {
        panic!("a watch reports to a registrar its live view shows");
    };
    assert!(first.is_progress());

    acks.ack_success();
    let progress = watch.completion.wait_for_progress().await;
    assert_eq!(progress, AckProgress::Complete(AckOutcome::Ack));
    let missing = after(start, Duration::from_secs(20));
    assert!(matches!(
        watch.next_report(Some(progress), None, true, false, missing),
        RemoteAckWatchReport::Send(RemoteAckOutcome::Ack)
    ));
}

/// A negative outcome reaches a registrar the live view shows as the outcome the root decided.
#[nervix_primitives::test]
async fn a_negative_outcome_is_returned_as_the_root_decided_it() {
    let run = ClusterNodeIncarnation::new(7);
    let (acks, completion) = AckSet::root();
    let mut watch = RemoteAckWatch::new(
        completion,
        registered_by(run),
        nervix_models::RemoteAckTiming::default(),
    );
    acks.no_ack("the attached emitter refused the record");
    let progress = watch.completion.wait_for_progress().await;
    let RemoteAckWatchReport::Send(outcome) =
        watch.next_report(Some(progress), Some(run), true, false, Instant::now())
    else {
        panic!("a watch reports to a registrar its live view shows");
    };
    assert_eq!(
        outcome,
        RemoteAckOutcome::NoAck("the attached emitter refused the record".to_string())
    );
}

/// A negative outcome while the domain generation has stopped becomes `RemoteAckOutcome::Stopped`,
/// a multi-hop `AckOutcome::Stopped` stays `RemoteAckOutcome::Stopped` even before the
/// intermediate node stops, and an `Ack` stays `Ack` even after the domain stopped.
#[nervix_primitives::test]
async fn next_report_maps_stopped_domain_teardown_and_propagates_multi_hop_stopped() {
    let run = ClusterNodeIncarnation::new(7);
    let now = Instant::now();

    let (acks, completion) = AckSet::root();
    let mut watch = RemoteAckWatch::new(
        completion,
        registered_by(run),
        nervix_models::RemoteAckTiming::default(),
    );
    acks.no_ack("emitter dropped buffered batch");
    let progress = watch.completion.wait_for_progress().await;
    let RemoteAckWatchReport::Send(outcome) =
        watch.next_report(Some(progress), Some(run), true, true, now)
    else {
        panic!("a watch reports to a registrar its live view shows");
    };
    assert_eq!(outcome, RemoteAckOutcome::Stopped);

    let (acks, completion) = AckSet::root();
    let mut watch = RemoteAckWatch::new(
        completion,
        registered_by(run),
        nervix_models::RemoteAckTiming::default(),
    );
    acks.stopped();
    let progress = watch.completion.wait_for_progress().await;
    let RemoteAckWatchReport::Send(outcome) =
        watch.next_report(Some(progress), Some(run), true, false, now)
    else {
        panic!("a watch propagates Stopped from a downstream node");
    };
    assert_eq!(outcome, RemoteAckOutcome::Stopped);

    let (acks, completion) = AckSet::root();
    let mut watch = RemoteAckWatch::new(
        completion,
        registered_by(run),
        nervix_models::RemoteAckTiming::default(),
    );
    acks.ack_success();
    let progress = watch.completion.wait_for_progress().await;
    let RemoteAckWatchReport::Send(outcome) =
        watch.next_report(Some(progress), Some(run), true, true, now)
    else {
        panic!("an already-acknowledged record stays Ack even when the domain stopped");
    };
    assert_eq!(outcome, RemoteAckOutcome::Ack);
}

/// Once membership removes the registrar's node, nothing the watch could still send reaches a
/// run that waits for it, so the watch ends.
#[nervix_primitives::test]
async fn an_outcome_whose_registrar_left_the_cluster_is_given_up() {
    let run = ClusterNodeIncarnation::new(7);
    let (acks, completion) = AckSet::root();
    let mut watch = RemoteAckWatch::new(
        completion,
        registered_by(run),
        nervix_models::RemoteAckTiming::default(),
    );
    let start = Instant::now();
    assert!(matches!(
        watch.next_report(None, Some(run), true, false, start),
        RemoteAckWatchReport::Send(_)
    ));
    acks.ack_success();
    let progress = watch.completion.wait_for_progress().await;
    assert!(matches!(
        watch.next_report(Some(progress), None, false, false, start),
        RemoteAckWatchReport::Release
    ));
}

/// The node the tests' deliveries go to, which resolves the acknowledgements they forward.
fn receiving_node() -> ClusterNodeName {
    ClusterNodeName::parse("node-2").expect("the fixture node name is valid")
}

/// The registration an earlier run of the same node handed out under the same number.
fn from_an_earlier_run(registration: &RemoteAckRegistration) -> RemoteAckRegistration {
    let incarnation = registration
        .registrar
        .incarnation()
        .get()
        .checked_sub(1)
        .expect("a loopback cluster's incarnation is its start time in nanoseconds");
    RemoteAckRegistration {
        ack_id: registration.ack_id,
        registrar: ClusterNodeIdentity::new(
            registration.registrar.node_id().clone(),
            ClusterNodeIncarnation::new(incarnation),
        ),
    }
}

#[nervix_primitives::test]
async fn remote_ack_alive_packet_resets_ingestor_ack_timeout() {
    let (runtime, dispatcher) = joined_runtime().await;
    nervix_primitives::time::pause();
    let (acks, mut completion) = AckSet::root();
    let registration = dispatcher
        .register_pending_ack(&receiving_node(), acks)
        .assured("the fixture has free correlation capacity");
    let runtime_task = runtime.clone();
    let resolved = registration.clone();

    nervix_primitives::task::spawn(async move {
        sleep(Duration::from_millis(100)).await;
        runtime_task.handle_remote_ack_resolution(resolved.resolution(RemoteAckOutcome::Alive));
        sleep(Duration::from_millis(150)).await;
        runtime_task.handle_remote_ack_resolution(resolved.resolution(RemoteAckOutcome::Ack));
    });

    assert_eq!(
        completion
            .wait_while_alive(Duration::from_millis(200))
            .await,
        AckWaitOutcome::Resolved(AckOutcome::Ack)
    );
    assert!(
        !runtime.inner.remote_dispatch.holds_ack(registration.ack_id),
        "terminal ack must clear the pending remote ack"
    );
}

#[nervix_primitives::test]
async fn remote_parked_progress_releases_and_restores_upstream_handoff_ownership() {
    let (runtime, dispatcher) = joined_runtime().await;
    let tracker = Arc::new(AckRootTracker::default());
    let (acks, completion) = AckSet::tracked_root(tracker.clone());
    let registration = dispatcher
        .register_pending_ack(&receiving_node(), acks)
        .assured("the fixture has free correlation capacity");
    dispatcher
        .registry
        .admit_ack(registration.ack_id, RECEIVER_RUN);
    assert_eq!(tracker.outstanding_for_ownership_handoff(), 1);

    runtime.handle_remote_ack_resolution(registration.resolution(RemoteAckOutcome::Progress {
        sequence: 1,
        parked: true,
    }));
    assert_eq!(tracker.outstanding_for_ownership_handoff(), 0);
    assert!(completion.remote_progress().1);

    // A delayed status cannot undo the newer park. An actual resume can.
    runtime.handle_remote_ack_resolution(registration.resolution(RemoteAckOutcome::Progress {
        sequence: 0,
        parked: false,
    }));
    assert_eq!(tracker.outstanding_for_ownership_handoff(), 0);
    runtime.handle_remote_ack_resolution(registration.resolution(RemoteAckOutcome::Progress {
        sequence: 2,
        parked: false,
    }));
    assert_eq!(tracker.outstanding_for_ownership_handoff(), 1);
    assert!(!completion.remote_progress().1);

    runtime.handle_remote_ack_resolution(registration.resolution(RemoteAckOutcome::Ack));
    assert_eq!(completion.wait().await, AckOutcome::Ack);
    assert_eq!(tracker.outstanding_for_ownership_handoff(), 0);
    assert!(!runtime.inner.remote_dispatch.holds_ack(registration.ack_id));
}

/// A receiver that holds a delivery unadmitted, reporting it alive, costs the delivery latency
/// only: the sender waits long past any former inactivity bound until the receiver admits it.
#[nervix_primitives::test]
async fn a_relay_admission_waits_for_a_live_receiver_however_long_it_holds_the_delivery() {
    let (runtime, dispatcher) = joined_runtime().await;
    nervix_primitives::time::pause();
    let (registration, admission_rx) = dispatcher
        .register_pending_relay_admission()
        .assured("the fixture has free correlation capacity");
    let runtime_task = runtime.clone();
    let resolved = registration.clone();

    nervix_primitives::task::spawn(async move {
        sleep(Duration::from_millis(100)).await;
        runtime_task.handle_remote_ack_resolution(resolved.resolution(RemoteAckOutcome::Alive));
        sleep(Duration::from_secs(30)).await;
        runtime_task.handle_remote_ack_resolution(resolved.resolution(RemoteAckOutcome::Ack));
    });

    RemoteDispatcher::await_relay_admission(
        &ClusterNodeName::parse("relay-owner").expect("valid name"),
        admission_rx,
        std::future::pending(),
        Instant::now() + REMOTE_RELAY_TOTAL_TIMEOUT,
        REMOTE_RELAY_TOTAL_TIMEOUT,
    )
    .await
    .expect("a live receiver's admission is waited for");
    assert!(
        !runtime.inner.remote_dispatch.holds_ack(registration.ack_id),
        "terminal admission ack must clear pending admission state"
    );
}

/// The wait ends as soon as the receiver run that granted the delivery is gone, as liveness and
/// membership decide, with the cause they gave.
#[nervix_primitives::test(start_paused = true)]
async fn a_relay_admission_ends_when_its_receiver_run_is_gone() {
    let target = ClusterNodeName::parse("relay-owner").expect("valid name");
    let (_admission_tx, admission_rx) = watch::channel(RelayAdmissionUpdate::Pending);
    let gone_target = target.clone();
    let receiver_gone = async move {
        sleep(Duration::from_secs(1)).await;
        Report::new(RemoteDispatchError::ReceiverRunEnded {
            target: gone_target,
        })
    };
    let started = Instant::now();

    let error = RemoteDispatcher::await_relay_admission(
        &target,
        admission_rx,
        receiver_gone,
        Instant::now() + REMOTE_RELAY_TOTAL_TIMEOUT,
        REMOTE_RELAY_TOTAL_TIMEOUT,
    )
    .await
    .expect_err("a gone receiver run admits nothing");

    assert_eq!(started.elapsed(), Duration::from_secs(1));
    assert!(matches!(
        error.current_context(),
        RemoteDispatchError::ReceiverRunEnded { target: error_target } if error_target == &target
    ));
}

#[nervix_primitives::test]
async fn a_resolution_addressed_to_an_earlier_run_leaves_the_pending_ack_unresolved() {
    let (runtime, dispatcher) = joined_runtime().await;
    let (acks, completion) = AckSet::root();
    let registration = dispatcher
        .register_pending_ack(&receiving_node(), acks)
        .assured("the fixture has free correlation capacity");
    let completion = completion.wait();
    tokio::pin!(completion);

    let earlier = from_an_earlier_run(&registration);
    runtime.handle_remote_ack_resolution(earlier.resolution(RemoteAckOutcome::Alive));
    runtime.handle_remote_ack_resolution(earlier.resolution(RemoteAckOutcome::Ack));

    assert!(
        (&mut completion).now_or_never().is_none(),
        "an acknowledgement addressed to an earlier run must not complete this run's record"
    );
    assert!(
        runtime.inner.remote_dispatch.holds_ack(registration.ack_id),
        "this run's registration stays pending for its own resolution"
    );

    runtime.handle_remote_ack_resolution(registration.resolution(RemoteAckOutcome::Ack));
    assert_eq!(
        timeout(ASYNC_EVENT_FAILSAFE, completion)
            .await
            .expect("this run's own resolution completes the record"),
        AckOutcome::Ack
    );
}

#[nervix_primitives::test]
async fn a_resolution_addressed_to_an_earlier_run_leaves_the_relay_admission_pending() {
    let (runtime, dispatcher) = joined_runtime().await;
    let (registration, mut admission_rx) = dispatcher
        .register_pending_relay_admission()
        .assured("the fixture has free correlation capacity");

    let earlier = from_an_earlier_run(&registration);
    runtime.handle_remote_ack_resolution(earlier.resolution(RemoteAckOutcome::Alive));
    runtime.handle_remote_ack_resolution(earlier.resolution(RemoteAckOutcome::Ack));

    assert!(
        !admission_rx
            .has_changed()
            .expect("the pending admission keeps its sender"),
        "an admission outcome addressed to an earlier run must not reach this run's admission"
    );

    runtime.handle_remote_ack_resolution(
        registration.resolution(RemoteAckOutcome::NoAck("branch is draining".to_string())),
    );
    admission_rx
        .changed()
        .await
        .expect("this run's own admission outcome remains observable");
    assert!(matches!(
        &*admission_rx.borrow_and_update(),
        RelayAdmissionUpdate::Rejected(reason) if reason == "branch is draining"
    ));
}

#[nervix_primitives::test]
async fn a_cleared_registration_ignores_a_late_resolution() {
    let (runtime, dispatcher) = joined_runtime().await;
    let (acks, completion) = AckSet::root();
    let acknowledgement = dispatcher
        .register_pending_ack(&receiving_node(), acks.clone())
        .assured("the fixture has free correlation capacity");
    let (admission, admission_rx) = dispatcher
        .register_pending_relay_admission()
        .assured("the fixture has free correlation capacity");

    dispatcher.clear_pending_ack(&acknowledgement);
    dispatcher.clear_pending_relay_admission(&admission);
    runtime.handle_remote_ack_resolution(acknowledgement.resolution(RemoteAckOutcome::Alive));
    runtime.handle_remote_ack_resolution(acknowledgement.resolution(RemoteAckOutcome::Ack));
    runtime.handle_remote_ack_resolution(admission.resolution(RemoteAckOutcome::Ack));

    let completion = completion.wait();
    tokio::pin!(completion);
    assert!(
        (&mut completion).now_or_never().is_none(),
        "the dispatch that cleared the registration resolves the record, not a late outcome"
    );
    assert!(
        admission_rx.has_changed().is_err(),
        "clearing the admission ends its updates"
    );
    drop(acks);
}

#[nervix_primitives::test]
async fn progress_for_an_abandoned_admission_retires_its_registration() {
    let (runtime, dispatcher) = joined_runtime().await;
    let (admission, admission_rx) = dispatcher
        .register_pending_relay_admission()
        .assured("the fixture has free correlation capacity");
    drop(admission_rx);

    runtime.handle_remote_ack_resolution(admission.resolution(RemoteAckOutcome::Alive));

    assert!(
        !runtime.inner.remote_dispatch.holds_ack(admission.ack_id),
        "an admission nobody waits for is retired by its next progress report"
    );
}

#[nervix_primitives::test]
async fn a_node_outside_a_cluster_resolves_nothing() {
    let runtime = Runtime::default();
    let (acks, completion) = AckSet::root();
    let ack_id = runtime
        .inner
        .remote_dispatch
        .register_ack(runtime.executor(), receiving_node(), acks)
        .assured("the fixture has free correlation capacity");
    let completion = completion.wait();
    tokio::pin!(completion);
    let registration = RemoteAckRegistration {
        ack_id,
        registrar: ClusterNodeIdentity::new(
            ClusterNodeName::parse("node-1").expect("the fixture node name is valid"),
            ClusterNodeIncarnation::new(1),
        ),
    };

    runtime.handle_remote_ack_resolution(registration.resolution(RemoteAckOutcome::Ack));

    assert!(
        (&mut completion).now_or_never().is_none(),
        "a node that has not joined a cluster has handed out no registration to resolve"
    );
}

#[nervix_primitives::test]
async fn remote_relay_admission_rejection_preserves_the_typed_reason() {
    let target = ClusterNodeName::parse("relay-owner").expect("valid name");
    let (admission_tx, admission_rx) = watch::channel(RelayAdmissionUpdate::Pending);
    admission_tx.send_replace(RelayAdmissionUpdate::Rejected(
        "branch is draining".to_string(),
    ));

    let error = RemoteDispatcher::await_relay_admission(
        &target,
        admission_rx,
        std::future::pending(),
        Instant::now() + REMOTE_RELAY_TOTAL_TIMEOUT,
        REMOTE_RELAY_TOTAL_TIMEOUT,
    )
    .await
    .expect_err("a rejected relay admission must fail dispatch");

    assert!(matches!(
        error.current_context(),
        RemoteDispatchError::AdmissionRejected {
            target: error_target,
        } if error_target == &target
    ));
    assert!(matches!(
        error.downcast_ref::<TransportError>(),
        Some(TransportError::RelayRejected(reason)) if reason == "branch is draining"
    ));
    assert_eq!(
        format!("{error:#}"),
        "node 'relay-owner' rejected relay admission: relay delivery was rejected before runtime \
         admission: branch is draining"
    );
}

#[nervix_primitives::test]
async fn remote_relay_admission_reports_a_closed_response_channel() {
    let target = ClusterNodeName::parse("relay-owner").expect("valid name");
    let (admission_tx, admission_rx) = watch::channel(RelayAdmissionUpdate::Pending);
    drop(admission_tx);

    let error = RemoteDispatcher::await_relay_admission(
        &target,
        admission_rx,
        std::future::pending(),
        Instant::now() + REMOTE_RELAY_TOTAL_TIMEOUT,
        REMOTE_RELAY_TOTAL_TIMEOUT,
    )
    .await
    .expect_err("a closed relay admission response must fail dispatch");

    assert!(matches!(
        error.current_context(),
        RemoteDispatchError::AdmissionResponseClosed {
            target: error_target,
        } if error_target == &target
    ));
}

#[nervix_primitives::test(start_paused = true)]
async fn remote_relay_admission_bounds_the_total_wait() {
    let target = ClusterNodeName::parse("relay-owner").expect("valid name");
    let (_admission_tx, admission_rx) = watch::channel(RelayAdmissionUpdate::Pending);

    let error = RemoteDispatcher::await_relay_admission(
        &target,
        admission_rx,
        std::future::pending(),
        Instant::now() + REMOTE_RELAY_TOTAL_TIMEOUT,
        REMOTE_RELAY_TOTAL_TIMEOUT,
    )
    .await
    .expect_err("relay admission must stop at its total deadline");

    assert!(matches!(
        error.current_context(),
        RemoteDispatchError::AdmissionTotalTimeout {
            target: error_target,
            timeout: REMOTE_RELAY_TOTAL_TIMEOUT,
        } if error_target == &target
    ));
}

#[nervix_primitives::test]
async fn remote_relay_admission_progress_is_coalesced() {
    let (runtime, dispatcher) = joined_runtime().await;
    let (registration, mut admission_rx) = dispatcher
        .register_pending_relay_admission()
        .assured("the fixture has free correlation capacity");

    for _ in 0..100 {
        runtime.handle_remote_ack_resolution(registration.resolution(RemoteAckOutcome::Alive));
    }
    assert!(
        admission_rx
            .has_changed()
            .expect("sender should remain open")
    );
    assert!(matches!(
        &*admission_rx.borrow_and_update(),
        RelayAdmissionUpdate::Alive
    ));
    assert!(
        !admission_rx
            .has_changed()
            .expect("sender should remain open"),
        "replaceable progress must occupy one pending update"
    );

    runtime.handle_remote_ack_resolution(registration.resolution(RemoteAckOutcome::Ack));
    admission_rx
        .changed()
        .await
        .expect("the terminal admission outcome should remain observable");
    assert!(matches!(
        &*admission_rx.borrow_and_update(),
        RelayAdmissionUpdate::Admitted
    ));
}

#[nervix_primitives::test]
async fn forwarding_to_a_remote_relay_owner_extends_the_ack_chain() {
    let (acks, completion) = AckSet::root();
    let forwarded = RemoteDispatcher::forwarded_ack(&acks);
    let completion = completion.wait();
    tokio::pin!(completion);

    acks.ack_success();
    assert!(
        timeout(Duration::from_millis(50), &mut completion)
            .await
            .is_err(),
        "local producer completion must wait for the remote relay path"
    );
    forwarded.ack_success();
    assert_eq!(
        timeout(Duration::from_secs(1), &mut completion)
            .await
            .expect("remote relay completion should resolve the producer ACK"),
        AckOutcome::Ack
    );
}

#[nervix_primitives::test]
async fn relay_gate_holds_nonowner_dispatch_before_the_remote_slot() {
    let services = test_relay_boundary_services();
    services.replace_owner_routes(RelayOwnerRoutes::single(
        ClusterNodeName::parse("node-2").expect("valid name"),
    ));
    let gate = services.fanout.dispatch_gate();
    let lease = RelayDispatchGateLease::engage(
        gate,
        Instant::now() + Duration::from_secs(1),
        "relay owner is moving",
    );
    let task_services = services.clone();
    let dispatch = nervix_primitives::task::spawn(async move {
        task_services
            .dispatch_to_owner(
                &domain("default"),
                &named("orders"),
                &quiesce_test_batch(),
                Unit::SINGLE,
                &nervix_execution::Executor::default(),
            )
            .await
    });

    nervix_primitives::task::yield_now().await;
    assert!(
        !dispatch.is_finished(),
        "a gated nonowner must not enter its remote dispatch slot"
    );

    drop(lease);
    let delivery = timeout(Duration::from_secs(1), dispatch)
        .await
        .expect("releasing the gate should wake the nonowner dispatch")
        .expect("dispatch task should join");
    assert!(
        matches!(delivery, OwnerDelivery::Failed(_)),
        "the isolated test has no remote dispatcher"
    );
}

#[test]
fn an_interrupted_producer_leaves_a_fresh_sequence_for_the_next_producer() {
    let services = test_relay_boundary_services();
    let slot = services.ingress_slot(&None, Unit::SINGLE);
    let previous = slot.next_delivery();

    drop(InterruptedRelayDelivery(Some(&slot)));

    assert!(!slot.cancellation().is_cancelled());
    let successor = slot.next_delivery();
    assert!(successor.channel_incarnation > previous.channel_incarnation);
    assert_eq!(successor.sequence, 0);
}

/// A swap that moves the relay's attached consumer holds an owner's buffered batch back. The
/// batch waits for the swap, then reaches the consumer the swap installed and is acknowledged;
/// it is never refused because the relay was being changed.
#[nervix_primitives::test]
async fn an_owner_batch_waits_for_a_swap_and_reaches_the_consumer_it_installed() {
    let services = test_relay_boundary_services();
    let previous = services.add_local_runtime_consumer(AckMode::Attached);
    let (acks, completion) = AckSet::root();
    let mut batch = quiesce_test_batch();
    batch.acks = vec![acks].into();
    let gate = services.fanout.dispatch_gate();
    let mut lease = RelayDispatchGateLease::engage(
        gate,
        Instant::now() + Duration::from_secs(1),
        "attached consumer is moving",
    );
    assert!(lease.wait_quiescent().await);
    let (_owner_runs, orders) = watch::channel(RelayOwnerOrder::Serve);
    let owner_services = services.clone();
    let owner = nervix_primitives::task::spawn(async move {
        owner_services
            .fanout_owner_batch(
                &domain("default"),
                &named("orders"),
                Unit::SINGLE,
                &batch,
                &ConfiguredFaultInjection::default(),
                &orders,
            )
            .await
    });
    nervix_primitives::task::yield_now().await;
    assert!(
        !owner.is_finished(),
        "a buffered owner batch waits while the swap holds hand-on back"
    );
    drop(previous);
    services.remove_local_runtime_consumer(AckMode::Attached);
    let mut installed = services.add_local_runtime_consumer(AckMode::Attached);
    drop(lease);

    timeout(Duration::from_secs(1), owner)
        .await
        .expect("releasing the swap's hold wakes the owner")
        .expect("the owner task joins")
        .expect("the batch reaches the consumer the swap installed");
    installed
        .recv()
        .await
        .expect("the installed consumer receives the batch")
        .ack_success();
    assert_eq!(
        timeout(Duration::from_secs(1), completion.wait())
            .await
            .expect("the delivered batch resolves its root ACK"),
        AckOutcome::Ack
    );
}

/// A hold that waits for the relay to empty holds producers only: an owner's buffered batch goes
/// on to its consumer at once.
#[nervix_primitives::test]
async fn a_producers_hold_lets_an_owner_batch_reach_its_consumer() {
    let services = test_relay_boundary_services();
    let mut consumer = services.add_local_runtime_consumer(AckMode::Attached);
    let (acks, completion) = AckSet::root();
    let mut batch = quiesce_test_batch();
    batch.acks = vec![acks].into();
    let mut lease = RelayDispatchGateLease::engage_producers(
        services.fanout.dispatch_gate(),
        Instant::now() + Duration::from_secs(1),
        "coordinated alteration drains the relay",
    );
    assert!(lease.wait_quiescent().await);
    timeout(
        Duration::from_secs(1),
        services.fanout_owner_batch(
            &domain("default"),
            &named("orders"),
            Unit::SINGLE,
            &batch,
            &ConfiguredFaultInjection::default(),
            &watch::channel(RelayOwnerOrder::Serve).1,
        ),
    )
    .await
    .expect("a producers hold never makes the owner wait")
    .expect("the batch reaches its consumer");
    consumer
        .recv()
        .await
        .expect("the consumer receives the batch")
        .ack_success();
    assert_eq!(completion.wait().await, AckOutcome::Ack);
    drop(lease);
}

/// A swap that ends an owner holds the relay's hand-on back and waits for that owner. The owner is
/// told to stop, so the batch it holds goes to its consumer at once, which the swap leaves in place
/// until the owner has ended: it neither waits for the swap nor fails the batch.
#[nervix_primitives::test]
async fn a_stopping_owner_hands_on_a_batch_a_swap_holds_back() {
    let services = test_relay_boundary_services();
    let mut consumer = services.add_local_runtime_consumer(AckMode::Attached);
    let (acks, completion) = AckSet::root();
    let mut batch = quiesce_test_batch();
    batch.acks = vec![acks].into();
    let mut lease = RelayDispatchGateLease::engage(
        services.fanout.dispatch_gate(),
        Instant::now() + Duration::from_secs(1),
        "the relay owner is replaced",
    );
    assert!(lease.wait_quiescent().await);
    let (ordering, orders) = watch::channel(RelayOwnerOrder::Serve);
    let owner_services = services.clone();
    let owner = nervix_primitives::task::spawn(async move {
        owner_services
            .fanout_owner_batch(
                &domain("default"),
                &named("orders"),
                Unit::SINGLE,
                &batch,
                &ConfiguredFaultInjection::default(),
                &orders,
            )
            .await
    });
    nervix_primitives::task::yield_now().await;
    assert!(
        !owner.is_finished(),
        "the owner's batch waits while the swap holds hand-on back"
    );

    ordering.send_replace(RelayOwnerOrder::End);

    timeout(Duration::from_secs(1), owner)
        .await
        .expect("a stopping owner does not wait for the swap")
        .expect("the owner task joins")
        .expect("the batch reaches the consumer the swap left in place");
    consumer
        .recv()
        .await
        .expect("the consumer receives the batch")
        .ack_success();
    assert_eq!(
        timeout(Duration::from_secs(1), completion.wait())
            .await
            .expect("the delivered batch resolves its root ACK"),
        AckOutcome::Ack
    );
    drop(lease);
}

/// While a consumer of the relay is unplaced, the owner pauses without holding its dispatch gate
/// permits so a schedule swap that places the consumer completes without deadlocking, and the
/// original held batch is delivered once placement returns.
#[nervix_primitives::test]
async fn an_owner_batch_pauses_while_a_consumer_is_unplaced_and_delivers_once_placed() {
    let services = test_relay_boundary_services();
    let mut unplaced = UnplacedRuntimeConsumers::default();
    unplaced.record(None);
    services.replace_unplaced_runtime_consumers(unplaced);

    let (acks, completion) = AckSet::root();
    let mut batch = quiesce_test_batch();
    batch.acks = vec![acks].into();
    let (_owner_runs, orders) = watch::channel(RelayOwnerOrder::Serve);
    let owner_services = services.clone();
    let owner = nervix_primitives::task::spawn(async move {
        owner_services
            .fanout_owner_batch(
                &domain("default"),
                &named("orders"),
                Unit::SINGLE,
                &batch,
                &ConfiguredFaultInjection::default(),
                &orders,
            )
            .await
    });
    nervix_primitives::task::yield_now().await;
    assert!(
        !owner.is_finished(),
        "an owner batch waits while a consumer is unplaced"
    );
    let mut completion = std::pin::pin!(completion.wait());
    assert!(
        timeout(Duration::from_millis(20), &mut completion)
            .await
            .is_err(),
        "the batch is never acknowledged while its consumer is unplaced"
    );

    // Schedule installation engages the relay dispatch gate while the owner is paused. Because
    // the paused owner released its hand-on permits before waiting, the swap acquires the gate
    // without deadlocking.
    let mut lease = RelayDispatchGateLease::engage(
        services.fanout.dispatch_gate(),
        Instant::now() + Duration::from_secs(1),
        "consumer placed onto this node",
    );
    assert!(
        timeout(Duration::from_secs(1), lease.wait_quiescent())
            .await
            .expect("engaging the dispatch gate while paused must not deadlock"),
        "the gate must become quiescent while the owner waits for placement"
    );
    let mut consumer = services.add_local_runtime_consumer(AckMode::Attached);
    services.replace_unplaced_runtime_consumers(UnplacedRuntimeConsumers::default());
    drop(lease);

    timeout(Duration::from_secs(1), owner)
        .await
        .expect("placing the consumer wakes the paused owner")
        .expect("the owner task joins")
        .expect("the original held batch reaches the newly placed consumer");
    consumer
        .recv()
        .await
        .expect("the newly placed consumer receives the held batch")
        .ack_success();
    assert_eq!(
        timeout(Duration::from_secs(1), &mut completion)
            .await
            .expect("delivering the held batch resolves its root ACK"),
        AckOutcome::Ack
    );
}

/// When a stopping owner tears down while a batch is paused for an unplaced consumer, the batch
/// fails its acknowledgements with the dedicated refusal cause instead of confirming delivery.
#[nervix_primitives::test]
async fn a_stopping_owner_refuses_a_batch_paused_for_an_unplaced_consumer() {
    let services = test_relay_boundary_services();
    let mut unplaced = UnplacedRuntimeConsumers::default();
    unplaced.record(None);
    services.replace_unplaced_runtime_consumers(unplaced);

    let (acks, completion) = AckSet::root();
    let mut batch = quiesce_test_batch();
    batch.acks = vec![acks].into();
    let (stop, orders) = watch::channel(RelayOwnerOrder::Serve);
    let owner_services = services.clone();
    let owner = nervix_primitives::task::spawn(async move {
        owner_services
            .fanout_owner_batch(
                &domain("default"),
                &named("orders"),
                Unit::SINGLE,
                &batch,
                &ConfiguredFaultInjection::default(),
                &orders,
            )
            .await
    });
    nervix_primitives::task::yield_now().await;
    assert!(!owner.is_finished());

    stop.send_replace(RelayOwnerOrder::End);
    let result = timeout(Duration::from_secs(1), owner)
        .await
        .expect("stopping the owner wakes the paused fan-out")
        .expect("the owner task joins");
    assert!(result.is_err());
    let AckOutcome::NoAck(reason) = completion.wait().await else {
        panic!("a stopping owner must refuse a paused batch rather than acknowledge it");
    };
    assert_eq!(reason, "a consumer of the relay has no assigned node");
}

/// When the domain begins stopping while a batch is paused for an unplaced consumer, fan-out
/// yields `HoldWhileStopping` without settling the batch's ACK so the owner task can drain
/// upstream routes into its held queue and either replay them if the stop is cancelled or refuse
/// them at teardown.
#[nervix_primitives::test]
async fn a_domain_stop_yields_a_paused_unplaced_batch_to_hold_without_acking() {
    let services = test_relay_boundary_services();
    let mut unplaced = UnplacedRuntimeConsumers::default();
    unplaced.record(None);
    services.replace_unplaced_runtime_consumers(unplaced);

    let (acks, completion) = AckSet::root();
    let mut batch = quiesce_test_batch();
    batch.acks = vec![acks].into();
    let (_owner_runs, orders) = watch::channel(RelayOwnerOrder::Serve);
    let (domain_stop_tx, mut domain_stop_rx) =
        watch::channel(crate::runtime::domain_clock::DomainStopping::Nowhere);
    let owner_services = services.clone();
    let batch_for_owner = batch.clone();
    let owner = nervix_primitives::task::spawn(async move {
        let domain_name = domain("default");
        let relay_name = named("orders");
        owner_services
            .fanout_owner_batch_with_stopping(
                crate::runtime::relay_boundary::OwnerFanoutTarget::new(
                    &domain_name,
                    &relay_name,
                    Unit::SINGLE,
                ),
                &batch_for_owner,
                &ConfiguredFaultInjection::default(),
                &orders,
                Some(&mut domain_stop_rx),
            )
            .await
    });
    nervix_primitives::task::yield_now().await;
    assert!(!owner.is_finished());

    domain_stop_tx.send_replace(crate::runtime::domain_clock::DomainStopping::EveryNode);
    let outcome = timeout(Duration::from_secs(1), owner)
        .await
        .expect("domain stop must wake the paused fan-out")
        .expect("the owner task joins");
    assert!(matches!(
        outcome,
        crate::runtime::relay_boundary::OwnerFanoutOutcome::HoldWhileStopping
    ));
    let mut completion = std::pin::pin!(completion.wait());
    assert!(
        timeout(Duration::from_millis(20), &mut completion)
            .await
            .is_err(),
        "yielding to hold must not acknowledge or refuse the batch prematurely"
    );
    drop(batch);
}

/// Dropping the unplaced consumer (or dropping the relay itself) wakes a paused owner batch and
/// releases it as done.
#[nervix_primitives::test]
async fn dropping_an_unplaced_consumer_or_relay_releases_the_paused_batch() {
    let services = test_relay_boundary_services();
    let mut unplaced = UnplacedRuntimeConsumers::default();
    unplaced.record(None);
    services.replace_unplaced_runtime_consumers(unplaced);

    let (acks, completion) = AckSet::root();
    let mut batch = quiesce_test_batch();
    batch.acks = vec![acks].into();
    let (_owner_runs, orders) = watch::channel(RelayOwnerOrder::Serve);
    let owner_services = services.clone();
    let orders_first = orders.clone();
    let owner = nervix_primitives::task::spawn(async move {
        owner_services
            .fanout_owner_batch(
                &domain("default"),
                &named("orders"),
                Unit::SINGLE,
                &batch,
                &ConfiguredFaultInjection::default(),
                &orders_first,
            )
            .await
    });
    nervix_primitives::task::yield_now().await;
    assert!(!owner.is_finished());

    services.withdraw_dropped_unplaced_runtime_consumers(UnplacedRuntimeConsumers::default());
    timeout(Duration::from_secs(1), owner)
        .await
        .expect("withdrawing the dropped consumer wakes the paused batch")
        .expect("the owner task joins")
        .expect("a dropped consumer leaves nothing to wait for");
    assert_eq!(completion.wait().await, AckOutcome::Ack);

    // Same when the relay itself is marked dropped while paused.
    let mut unplaced = UnplacedRuntimeConsumers::default();
    unplaced.record(None);
    services.replace_unplaced_runtime_consumers(unplaced);
    let (acks2, completion2) = AckSet::root();
    let mut batch2 = quiesce_test_batch();
    batch2.acks = vec![acks2].into();
    let owner_services2 = services.clone();
    let owner2 = nervix_primitives::task::spawn(async move {
        owner_services2
            .fanout_owner_batch(
                &domain("default"),
                &named("orders"),
                Unit::SINGLE,
                &batch2,
                &ConfiguredFaultInjection::default(),
                &orders,
            )
            .await
    });
    nervix_primitives::task::yield_now().await;
    assert!(!owner2.is_finished());

    services.mark_dropped();
    timeout(Duration::from_secs(1), owner2)
        .await
        .expect("marking the relay dropped wakes the paused batch")
        .expect("the owner task joins")
        .expect("a dropped relay releases its batch as done");
    assert_eq!(completion2.wait().await, AckOutcome::Ack);
}

/// On a partitioned relay, an unplaced consumer on partition 1 pauses only partition 1 and reports
/// partition 1's work as held for a stop, while partition 0 continues delivering normally.
#[nervix_primitives::test]
async fn an_unplaced_partition_pauses_only_its_unit_and_counts_as_held_for_stop() {
    let partitioning = RelayPartitioning::of_partitions(
        nervix_models::ResolvedParametrizerPartitions::Direct(nonzero_ext::nonzero!(2u16)),
    );
    let services = Arc::new(RelayBoundaryServices::new(
        RelayBoundaryFanout::direct(
            nonzero_ext::nonzero!(4usize),
            &crate::runtime::relay_boundary::test_held_memory(),
        ),
        0,
        0,
        Vec::new(),
        None,
        partitioning,
        Arc::new(AckRootTracker::default()),
    ));
    let p0 = Unit::partition(0);
    let p1 = Unit::partition(1);
    let mut consumer_p0 = services.add_local_unit_runtime_consumer(AckMode::Attached, p0);
    let mut unplaced = UnplacedRuntimeConsumers::default();
    unplaced.record(Some(p1));
    services.replace_unplaced_runtime_consumers(unplaced);

    // Partition 0 delivers immediately even while partition 1 is unplaced.
    let (ack0, completion0) = AckSet::root();
    let mut batch0 = quiesce_test_batch();
    batch0.acks = vec![ack0].into();
    let (_owner_runs, orders) = watch::channel(RelayOwnerOrder::Serve);
    timeout(
        Duration::from_secs(1),
        services.fanout_owner_batch(
            &domain("default"),
            &named("orders"),
            p0,
            &batch0,
            &ConfiguredFaultInjection::default(),
            &orders,
        ),
    )
    .await
    .expect("placed partition 0 must not pause")
    .expect("partition 0 delivers");
    consumer_p0
        .recv()
        .await
        .expect("partition 0 consumer receives its batch")
        .ack_success();
    assert_eq!(completion0.wait().await, AckOutcome::Ack);

    // Partition 1 pauses, and a stop observation classifies its transit batch as held rather than
    // in motion.
    services.begin_owner_admission(p1).accept();
    let (ack1, completion1) = AckSet::root();
    let mut batch1 = quiesce_test_batch();
    batch1.acks = vec![ack1].into();
    let owner_services = services.clone();
    let owner1 = nervix_primitives::task::spawn(async move {
        let _completion = owner_services.begin_owner_batch_completion(p1);
        owner_services
            .fanout_owner_batch(
                &domain("default"),
                &named("orders"),
                p1,
                &batch1,
                &ConfiguredFaultInjection::default(),
                &orders,
            )
            .await
    });
    nervix_primitives::task::yield_now().await;
    assert!(!owner1.is_finished());
    assert_eq!(services.fanout.outstanding_work_for_stop(), (0, 1));

    let mut consumer_p1 = services.add_local_unit_runtime_consumer(AckMode::Attached, p1);
    services.replace_unplaced_runtime_consumers(UnplacedRuntimeConsumers::default());
    timeout(Duration::from_secs(1), owner1)
        .await
        .expect("placing partition 1 wakes its paused batch")
        .expect("the owner task joins")
        .expect("partition 1 delivers once placed");
    consumer_p1
        .recv()
        .await
        .expect("partition 1 consumer receives its held batch")
        .ack_success();
    assert_eq!(completion1.wait().await, AckOutcome::Ack);
}

/// `unplaced_runtime_consumers_leaving_out` records unplaced reingestors and skips entities
/// listed in `left_out` (dropped consumers).
#[test]
fn unplaced_runtime_consumers_leaving_out_records_unplaced_and_skips_dropped() {
    let domain = domain("default");
    let fixture = EntrypointTestDomain {
        relays: &["incoming", "outgoing"],
        fields: &[("value", nervix_models::ParseAsType::I64)],
        branch_fields: &[],
    };
    let reingestor = nervix_models::CreateReingestor {
        labels: Default::default(),
        memory_request: None,
        name: named("repartition"),
        from: nervix_models::ProcessorInputs::single(named("incoming")),
        output_routes: with_inherit_all(nervix_models::ProcessorOutputs::single(named("outgoing")))
            .with_flush_policy(FlushPolicy::Immediate)
            .with_parametrization(nervix_models::RouteParametrization::Unparametrized),
        mode: AckMode::Attached,
        materialized_state: Vec::new(),
        filter_where: None,
        error_arms: nervix_models::ErrorArms::NONE,
    };
    let plans = fixture.plans(
        &domain,
        vec![nervix_models::Model::Reingestor(reingestor.clone())],
    );
    let owner = ClusterNodeName::parse("node-1").assured("the fixture node name is valid");
    let mut scheduled = plans.scheduled;
    for (node, placement) in scheduled.placement.nodes_mut() {
        if node.kind == ModelKind::Reingestor {
            placement.place_every_unit(None, Vec::new());
        } else {
            placement.place_every_unit(Some(owner.clone()), vec![owner.clone()]);
        }
    }
    let revision = ExecutionRevision::from_scheduled(&scheduled)
        .assured("the fixture schedule resolves its complete execution plans");

    let unplaced = Runtime::unplaced_runtime_consumers_for_revision(&revision, &owner);
    assert!(
        unplaced
            .get(&named::<RelayName>("incoming"))
            .is_some_and(|entry| entry.covers(Unit::SINGLE)),
        "the owned relay must record its unplaced reingestor"
    );
    assert!(!unplaced.contains_key(&named::<RelayName>("outgoing")));

    let left_out = [NodeRef::new(
        ModelKind::Reingestor,
        ModelName::from(&reingestor.name),
    )]
    .into_iter()
    .collect::<HashSet<_>>();
    let after_drop = Runtime::unplaced_runtime_consumers_leaving_out(&revision, &owner, &left_out);
    assert!(
        after_drop.is_empty(),
        "a dropped consumer listed in left_out must not mark the relay unplaced"
    );
}

/// The process epoch of the receiver run that admits the forwarded fixtures.
const RECEIVER_RUN: u64 = 9;

/// One acknowledgement forwarded to `receiving_node()`, held by a registry of its own, and the
/// membership the registry's sweeps read.
struct ForwardedAck {
    registry: RemoteDispatchRegistry,
    membership: TestMembership,
    ack_id: u64,
    completion: AckCompletion,
}

impl ForwardedAck {
    fn registered() -> Self {
        let registry = RemoteDispatchRegistry::new(8);
        let (acks, completion) = AckSet::root();
        let ack_id = registry
            .register_ack(&Executor::default(), receiving_node(), acks)
            .assured("the fixture has free correlation capacity");
        Self {
            registry,
            membership: TestMembership::default(),
            ack_id,
            completion,
        }
    }

    /// Runs `sweeps` sweeps and requires that none of them fails anything.
    fn sweep_without_failing(&self, sweeps: u64) {
        for _ in 0..sweeps {
            assert!(
                self.registry
                    .sweep_pending_acks_once(&self.membership)
                    .is_empty(),
                "no sweep may fail an acknowledgement whose receiver run lives"
            );
        }
    }

    /// Requires the next sweep to fail the acknowledgement.
    fn sweep_failing_it(&self) {
        assert_eq!(
            self.registry
                .sweep_pending_acks_once(&self.membership)
                .get(&receiving_node()),
            Some(&1),
            "the first sweep after the receiver run ended fails the acknowledgement"
        );
        assert!(!self.registry.holds_ack(self.ack_id));
    }
}

#[nervix_primitives::test]
async fn an_admitted_acknowledgement_whose_receiver_run_lives_is_never_given_up() {
    let forwarded = ForwardedAck::registered();
    forwarded.registry.admit_ack(forwarded.ack_id, RECEIVER_RUN);

    // However long its receiver reports nothing, a run membership keeps holds the record.
    forwarded.sweep_without_failing(1_000);
    assert!(forwarded.registry.holds_ack(forwarded.ack_id));
    assert!(
        forwarded
            .registry
            .resolve_ack(forwarded.ack_id, AckOutcome::Ack)
    );
    assert_eq!(
        timeout(ASYNC_EVENT_FAILSAFE, forwarded.completion.wait())
            .await
            .expect("the receiver's outcome resolves the root"),
        AckOutcome::Ack
    );
}

#[nervix_primitives::test]
async fn an_admitted_acknowledgement_fails_once_a_newer_run_replaces_its_receiver_run() {
    let forwarded = ForwardedAck::registered();
    forwarded.registry.admit_ack(forwarded.ack_id, RECEIVER_RUN);
    forwarded.sweep_without_failing(3);

    forwarded
        .membership
        .replace_run(&receiving_node(), RECEIVER_RUN);
    forwarded.sweep_failing_it();

    let outcome = timeout(ASYNC_EVENT_FAILSAFE, forwarded.completion.wait())
        .await
        .expect("the failed acknowledgement resolves its root");
    assert_eq!(
        outcome,
        AckOutcome::NoAck(
            "the run of node 'node-2' that admitted the forwarded record ended before it \
             acknowledged the record"
                .to_string()
        )
    );
    assert!(
        !forwarded.registry.report_ack(forwarded.ack_id),
        "a report after the failure finds nothing to keep alive"
    );
    assert!(
        !forwarded
            .registry
            .resolve_ack(forwarded.ack_id, AckOutcome::Ack),
        "an outcome after the failure finds nothing to resolve"
    );
}

#[nervix_primitives::test]
async fn an_admitted_acknowledgement_fails_once_membership_removes_its_receiver() {
    let forwarded = ForwardedAck::registered();
    forwarded.registry.admit_ack(forwarded.ack_id, RECEIVER_RUN);
    forwarded.membership.remove_node(&receiving_node());
    forwarded.sweep_failing_it();
    assert_eq!(
        timeout(ASYNC_EVENT_FAILSAFE, forwarded.completion.wait())
            .await
            .expect("the failed acknowledgement resolves its root"),
        AckOutcome::NoAck(
            "node 'node-2' left the cluster before it acknowledged the forwarded record"
                .to_string()
        )
    );
}

#[nervix_primitives::test]
async fn one_sweep_counts_every_acknowledgement_it_fails_against_its_receiver() {
    let registry = RemoteDispatchRegistry::new(8);
    let executor = Executor::default();
    let membership = TestMembership::default();
    let mut completions = Vec::new();
    for _ in 0..2 {
        let (acks, completion) = AckSet::root();
        let ack_id = registry
            .register_ack(&executor, receiving_node(), acks)
            .assured("the fixture has free correlation capacity");
        registry.admit_ack(ack_id, RECEIVER_RUN);
        completions.push(completion);
    }
    assert!(registry.sweep_pending_acks_once(&membership).is_empty());
    membership.replace_run(&receiving_node(), RECEIVER_RUN);

    let failed = registry.sweep_pending_acks_once(&membership);

    assert_eq!(failed.get(&receiving_node()), Some(&2));
    for completion in completions {
        let outcome = timeout(ASYNC_EVENT_FAILSAFE, completion.wait())
            .await
            .expect("every failed acknowledgement resolves its root");
        assert!(matches!(outcome, AckOutcome::NoAck(_)));
    }
}

#[nervix_primitives::test]
async fn an_acknowledgement_admitted_by_a_live_run_survives_the_end_of_an_earlier_run() {
    let forwarded = ForwardedAck::registered();
    let registration = RemoteAckRegistration {
        ack_id: forwarded.ack_id,
        registrar: ClusterNodeIdentity::new(
            ClusterNodeName::parse("node-1").expect("the fixture node name is valid"),
            ClusterNodeIncarnation::new(1),
        ),
    };
    forwarded
        .registry
        .admit_acks(&[None, Some(registration)], RECEIVER_RUN);
    // An earlier run of the receiver ending says nothing about the run that admitted the record.
    forwarded
        .membership
        .replace_run(&receiving_node(), RECEIVER_RUN - 1);
    forwarded.sweep_without_failing(3);
    forwarded
        .membership
        .replace_run(&receiving_node(), RECEIVER_RUN);
    forwarded.sweep_failing_it();
}

#[nervix_primitives::test]
async fn a_terminal_outcome_leaves_the_sweep_nothing_to_fail() {
    let forwarded = ForwardedAck::registered();
    forwarded.registry.admit_ack(forwarded.ack_id, RECEIVER_RUN);

    assert!(
        forwarded
            .registry
            .resolve_ack(forwarded.ack_id, AckOutcome::Ack)
    );
    forwarded
        .membership
        .replace_run(&receiving_node(), RECEIVER_RUN);
    forwarded.sweep_without_failing(1);

    assert_eq!(
        timeout(ASYNC_EVENT_FAILSAFE, forwarded.completion.wait())
            .await
            .expect("the receiver's outcome resolves the root"),
        AckOutcome::Ack
    );
}

#[nervix_primitives::test(start_paused = true)]
async fn the_running_sweep_keeps_an_acknowledgement_whose_receiver_run_lives() {
    let registry = Arc::new(RemoteDispatchRegistry::new(8));
    let (acks, completion) = AckSet::root();
    let ack_id = registry
        .register_ack(&Executor::default(), receiving_node(), acks)
        .assured("the fixture has free correlation capacity");
    registry.admit_ack(ack_id, RECEIVER_RUN);
    let sweeping = registry.clone();
    let sweeps = nervix_primitives::task::spawn(async move {
        sweeping
            .sweep_pending_acks(&TestMembership::default())
            .await
    });

    // A receiver that reports nothing for many minutes, as a held record's does, keeps it.
    sleep(Duration::from_secs(600)).await;
    assert!(registry.holds_ack(ack_id));
    assert!(registry.resolve_ack(ack_id, AckOutcome::Ack));
    assert_eq!(completion.wait().await, AckOutcome::Ack);
    sweeps.abort();
}

#[nervix_primitives::test(start_paused = true)]
async fn the_running_sweep_fails_an_acknowledgement_once_its_receiver_run_ends() {
    let registry = Arc::new(RemoteDispatchRegistry::new(8));
    let membership = Arc::new(TestMembership::default());
    let (acks, completion) = AckSet::root();
    let ack_id = registry
        .register_ack(&Executor::default(), receiving_node(), acks)
        .assured("the fixture has free correlation capacity");
    registry.admit_ack(ack_id, RECEIVER_RUN);
    let sweeping = registry.clone();
    let sweeping_membership = membership.clone();
    let sweeps = nervix_primitives::task::spawn(async move {
        sweeping.sweep_pending_acks(&*sweeping_membership).await
    });
    sleep(Duration::from_secs(30)).await;
    assert!(registry.holds_ack(ack_id));
    let ended_at = Instant::now();
    membership.replace_run(&receiving_node(), RECEIVER_RUN);

    let outcome = completion.wait().await;

    assert!(matches!(outcome, AckOutcome::NoAck(_)));
    assert!(
        ended_at.elapsed() <= REMOTE_ACK_SWEEP_INTERVAL,
        "the next sweep after the run ended fails the acknowledgement"
    );
    sweeps.abort();
}

/// Runtime teardown cancels the acknowledgement sweeps while a sweep that overran its interval
/// runs, so the next tick is already due when that sweep returns. The sweeps still end there: teardown's
/// join waits for the sweep in progress and for no other, and the acknowledgement that sweep
/// left pending ends with the registry rather than by a later sweep.
///
/// The callback returns an already due deadline, the production driver's state after an
/// overrunning sweep. It must yield before it can scan again even when neither input blocks.
#[nervix_primitives::test(start_paused = true)]
async fn teardown_ends_the_acknowledgement_sweeps_after_the_overrunning_sweep_it_interrupts() {
    use nervix_primitives::sync::{
        Notify,
        atomic::{AtomicUsize, Ordering},
    };

    use crate::runtime::remote_ack_owner::PendingAckSweeps;

    let runtime = Runtime::default();
    let registry = runtime.inner.remote_dispatch.clone();
    let (acks, completion) = AckSet::root();
    let ack_id = registry
        .register_ack(runtime.executor(), receiving_node(), acks)
        .assured("the fixture has free correlation capacity");
    registry.admit_ack(ack_id, RECEIVER_RUN);
    let sweeps = Arc::new(AtomicUsize::new(0));
    let teardown = runtime.inner.remote_ack_watcher_shutdown.clone();
    let swept = sweeps.clone();
    let cancelling = teardown.clone();
    runtime.spawn_remote_ack_watcher_task(move || async move {
        let changed = Notify::new();
        let next_sweep = nervix_primitives::sync::blocking::Mutex::new(None);
        PendingAckSweeps::watching(&changed, &next_sweep)
            .run(|| {
                registry.sweep_pending_acks_once(&TestMembership::default());
                swept.fetch_add(1, Ordering::Relaxed);
                // Teardown cancels the sweeps while this sweep runs.
                cancelling.cancel();
                Some(Instant::now())
            })
            .await;
    });
    teardown.cancelled().await;

    runtime.shutdown().await;

    assert_eq!(
        sweeps.load(Ordering::Relaxed),
        1,
        "teardown cancelled the sweeps during their first sweep"
    );
    assert_eq!(
        completion.wait().await,
        AckOutcome::NoAck("remote correlation owner ended".to_string()),
        "the registry, not a later sweep, ends the acknowledgement the interrupted sweep kept"
    );
}

/// One fresh diagnostic process installs its detector before constructing the registry's
/// tracked position guards, then ends the records a delivery waits for by a sweep and by a
/// shutdown, and overrunning acknowledgement sweeps through runtime teardown.
#[cfg(feature = "deloxide")]
#[test]
fn deloxide_remote_ack_sweeps() {
    let directory = std::env::var_os("NERVIX_DEADLOCK_EVIDENCE_DIRECTORY")
        .map(nervix_deadlock::EvidenceDirectory::new);
    nervix_deadlock::DiagnosticRun::start(directory)
        .assured("the acknowledgement sweep diagnostic process starts its detector once");
    crate::runtime::remote_ack_owner::policy_tests::policy_epochs();
    crate::runtime::remote_ack_owner::part_properties::records_return_however_they_end();
    teardown_ends_the_acknowledgement_sweeps_after_the_overrunning_sweep_it_interrupts();
}
