//! Branch runtime delivery and parked-work owner tests.
//!
//! Layer: test harness.
//! - **Owns.** Branch routing, parked materialized work and acknowledgement/drain regressions.
//! - **Depends on.** The production branch runtime and scenario-free runtime fixtures.
//! - **Must not know.** External connector drivers or control-plane orchestration.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_interconnect::EntityGatePurpose;
use nervix_models::{IngestorName, ModelKind, ModelName, NodeRef, ParseAsType, RelayName};
use nervix_primitives::{sync::Arc, time::timeout};

use super::{entrypoint::split_first_record_for_place, *};
use crate::{
    runtime_ack::{AckOutcome, AckRootTracker, AckSet},
    runtime_schema::{RuntimeValue, test_runtime_row},
};

#[path = "route_teardown_tests.rs"]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod route_teardown;

#[path = "waiting_hand_over_tests.rs"]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod waiting_hand_over;

#[nervix_primitives::test]
async fn a_grouped_new_branch_waits_with_one_record_and_one_acknowledgement() {
    let tracker = Arc::new(AckRootTracker::default());
    let (first_ack, first_completion) = AckSet::tracked_root(tracker.clone());
    let (later_ack, later_completion) = AckSet::tracked_root(tracker.clone());
    let key = string_branch_key("tenant", "A");
    let batch = RelayRecordBatch::from_messages(
        test_schema(&[("value", ParseAsType::I64)]),
        [(1, first_ack), (2, later_ack)]
            .into_iter()
            .map(|(value, acks)| RelayMessage {
                key: key.clone(),
                record: test_runtime_row([("value".to_string(), RuntimeValue::I64(value))]),
                acks,
            })
            .collect(),
    )
    .assured("the grouped source rows fit their schema");

    let (waiting, later) =
        split_first_record_for_place(&batch).assured("the grouped rows can be separated");
    drop(batch);
    let later = later.assured("the second source record stays behind the first");
    assert_eq!(waiting.record_batch().num_rows(), 1);
    assert_eq!(later.record_batch().num_rows(), 1);
    assert_eq!(
        row_value(&waiting.runtime_row(0).assured("first row"), "value"),
        Some(RuntimeValue::I64(1))
    );
    assert_eq!(
        row_value(&later.runtime_row(0).assured("later row"), "value"),
        Some(RuntimeValue::I64(2))
    );
    assert_eq!(waiting.acks.len(), 1);
    assert_eq!(later.acks.len(), 1);

    waiting.acks[0].ack_success();
    assert_eq!(first_completion.wait().await, AckOutcome::Ack);
    assert_eq!(
        tracker.outstanding(),
        1,
        "the later record still owns its acknowledgement"
    );
    later.acks[0].ack_success();
    assert_eq!(later_completion.wait().await, AckOutcome::Ack);
    assert_eq!(tracker.outstanding(), 0);
}

#[nervix_primitives::test]
async fn runtime_report_chain_branch_routing_logs() {
    use crate::runtime::report_observer::ReportLogObserver;

    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let mut branch = junction_branch_template("calculate", "orders")
        .instantiate(
            &runtime,
            &domain,
            None,
            1,
            crate::runtime::BranchWasmGeneration::Recorded,
            &RetainedStateOpening::OnNodeExecutor,
        )
        .await
        .assured("the fixture installs its junction branch")
        .into_inner();
    let snapshot = runtime
        .bind_domain_clock(&domain)
        .assured("the fixture installs its clock")
        .snapshot()
        .assured("the fixture clock is running");
    runtime.inner.domain_routings.remove(&domain);
    branch.routing = None;
    branch.routing_snapshot = None;
    let mut logs = ReportLogObserver::new();
    logs.observe(async {
        let mut calculate = branch
            .processors
            .remove(&named::<ModelName>("calculate"))
            .assured("the fixture branch holds its processor");
        branch.retry_processor_parked(Some(&mut calculate)).await;
        branch.processors.insert(named("calculate"), calculate);
        branch.retry_materialized_waiters(&named("profiles")).await;
        branch.tick(UnitCourse::RunsOn, &snapshot).await;
        branch.force_flush(UnitCourse::RunsOn, &snapshot).await;
    })
    .await;
    for message in [
        "failed to refresh routing for pending processor work",
        "failed to refresh routing for materialized-state waiters",
        "failed to refresh routing for processor tick",
        "failed to refresh routing for processor flush",
    ] {
        assert_eq!(
            logs.next(message).fields["error"],
            "domain 'default' is not instantiated"
        );
    }
}

/// A branch that read its routing before a schedule made a relay materialized here, and that
/// reconciles its materialized relays after the schedule published that routing and advanced
/// the relay-state epoch, reconciles against the routing published with that epoch. The epoch
/// it records then stands for the membership it computed.
#[nervix_primitives::test]
async fn materialized_membership_is_reconciled_against_the_routing_its_epoch_follows() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let template = junction_branch_template("wait_for_customer", "orders");
    let mut branch = template
        .instantiate(
            &runtime,
            &domain,
            None,
            1,
            crate::runtime::BranchWasmGeneration::Recorded,
            &RetainedStateOpening::OnNodeExecutor,
        )
        .await
        .assured("a junction branch instantiates on the test domain")
        .into_inner();
    branch
        .refresh_domain_routing()
        .assured("the test domain publishes its routing");
    let profiles = named::<RelayName>("profiles");
    let state_schema = test_schema(&[("status", ParseAsType::String)]);
    let routing = runtime
        .inner
        .domain_routings
        .get(&domain)
        .verified("the test domain publishes its routing")
        .clone();
    routing.store(StdArc::new(DomainRoutingSnapshot {
        materialized_stream_specs: [(
            profiles.clone(),
            RuntimeMaterializedRelaySpec::new(
                state_schema.arrow_schema(),
                VmSchemaSensitivity::default(),
                ResolvedParametrization::unparametrized(),
            ),
        )]
        .into_iter()
        .collect(),
        ..DomainRoutingSnapshot::default()
    }));
    runtime.bump_relay_state_epoch(&domain);

    branch
        .reconcile_materialized_state_membership(&profiles)
        .await;

    let published = routing.load_full();
    let reconciled_against_published = match branch.routing_snapshot.as_ref() {
        Some(snapshot) => StdArc::ptr_eq(snapshot, &published),
        None => false,
    };
    assert!(
        reconciled_against_published,
        "the branch reconciled its materialized relays against routing older than the relay-state \
         epoch it read"
    );
}

#[nervix_primitives::test]
async fn pending_materialized_batches_remain_visible_in_entity_drain_status() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let processor = named::<ModelName>("wait_for_customer");
    let input_relay = named::<RelayName>("orders");
    let template = junction_branch_template(processor.as_str(), input_relay.as_str());
    let mut branch = template
        .instantiate(
            &runtime,
            &domain,
            None,
            1,
            crate::runtime::BranchWasmGeneration::Recorded,
            &RetainedStateOpening::OnNodeExecutor,
        )
        .await
        .expect("junction branch should instantiate")
        .into_inner();
    branch
        .processors
        .get_mut(&processor)
        .expect("junction processor should exist")
        .pending_materialized
        .push_back(PendingMaterializedBatch::new(
            input_relay,
            quiesce_test_batch(),
        ));
    let counters =
        runtime.node_quiesce_counters(&domain, NodeRef::new(ModelKind::Junction, &processor));
    let mut gauges = BranchQuiesceGauges::new(counters.clone());

    gauges.observe(&branch, &processor, UnitCourse::RunsOn);

    assert_eq!(counters.admitted_work(), 0);
    assert_eq!(counters.parked_work(), 1);
    let status = runtime.entity_drain_status(
        &domain,
        &[],
        &nervix_models::EntityGateTargets::Entities(vec![NodeRef {
            kind: ModelKind::Junction,
            identifier: processor.clone(),
        }]),
        EntityGatePurpose::ModelAlteration,
    );
    assert_eq!(status.node_work_items, 1);
    assert!(!status.is_drained());

    let handoff_status = runtime.entity_drain_status(
        &domain,
        &[],
        &nervix_models::EntityGateTargets::Entities(vec![NodeRef {
            kind: ModelKind::Junction,
            identifier: processor,
        }]),
        EntityGatePurpose::OwnershipHandoff,
    );
    assert_eq!(handoff_status.node_work_items, 0);
    assert!(handoff_status.is_drained());

    let mut flush = runtime.force_flush_participant(&domain, counters.clone());
    runtime.force_flush_domain(&domain);
    let completion = flush
        .changed()
        .await
        .expect("the requested flush is available");
    let targets = nervix_models::EntityGateTargets::Entities(vec![branch.owner.node.clone()]);
    let status =
        runtime.entity_drain_status(&domain, &[], &targets, EntityGatePurpose::ModelAlteration);
    assert_eq!(counters.parked_work(), 1);
    assert_eq!(counters.force_flush_obligations(), 1);
    assert_eq!(status.node_work_items, 2);
    assert!(!status.is_drained());

    completion.complete();
    let status =
        runtime.entity_drain_status(&domain, &[], &targets, EntityGatePurpose::ModelAlteration);
    assert_eq!(counters.parked_work(), 1);
    assert_eq!(counters.force_flush_obligations(), 0);
    assert_eq!(status.node_work_items, 1);
    assert!(!status.is_drained());

    drop(gauges);
    assert_eq!(counters.outstanding_work(), 0);
}

#[test]
fn blocking_materialized_wait_is_excluded_only_from_ownership_handoff_work() {
    let counters = Arc::new(NodeQuiesceCounters::default());
    let mut work = NodeQuiesceWorkGuard::begin(counters.clone());

    assert_eq!(
        counters.outstanding_work_for(EntityGatePurpose::ModelAlteration),
        1
    );
    assert_eq!(
        counters.outstanding_work_for(EntityGatePurpose::OwnershipHandoff),
        1
    );

    work.park_for_required_materialized_state();
    assert_eq!(counters.admitted_work(), 0);
    assert_eq!(counters.parked_work(), 1);
    assert_eq!(
        counters.outstanding_work_for(EntityGatePurpose::ModelAlteration),
        1
    );
    assert_eq!(
        counters.outstanding_work_for(EntityGatePurpose::OwnershipHandoff),
        0
    );

    work.resume_from_required_materialized_state();
    assert_eq!(counters.admitted_work(), 1);
    assert_eq!(counters.parked_work(), 0);
    drop(work);
    assert_eq!(counters.outstanding_work(), 0);
}

#[nervix_primitives::test]
async fn dropping_pending_materialized_batch_nacks_its_ack_root() {
    let tracker = Arc::new(AckRootTracker::default());
    let (acks, completion) = AckSet::tracked_root(tracker.clone());
    let pending = PendingMaterializedBatch::new(
        named("orders"),
        RelayRecordBatch::single(
            test_schema(&[("value", ParseAsType::I64)]),
            None,
            test_runtime_row([("value".to_string(), RuntimeValue::I64(1))]),
            acks,
        )
        .expect("pending materialized test batch should build"),
    );

    assert_eq!(tracker.outstanding(), 1);
    assert_eq!(tracker.outstanding_for_ownership_handoff(), 0);
    drop(pending);

    assert_eq!(
        completion.wait().await,
        AckOutcome::NoAck(
            "node stopped while waiting for required materialized state at relay 'orders'"
                .to_string()
        )
    );
    assert_eq!(tracker.outstanding(), 0);
    assert_eq!(tracker.outstanding_for_ownership_handoff(), 0);
}

/// A junction branch that depends with `REQUIRED WAIT` on the state of relay `profiles`, which no
/// node holds, so every message it is handed parks.
struct RequiredWaitJunction {
    runtime: Runtime,
    domain: DomainName,
    profiles: RelayName,
    processor: ModelName,
    input_relay: RelayName,
    branch: BranchRuntime,
}

impl RequiredWaitJunction {
    async fn new() -> Self {
        let runtime = Runtime::default();
        let domain = domain("default");
        install_unpaced_test_domain(&runtime, &domain);
        let profiles = named::<RelayName>("profiles");
        publish_state_identity(
            &runtime,
            &domain,
            ModelKind::Relay,
            ModelName::from(&profiles),
        );
        let processor = named::<ModelName>("wait_for_customer");
        let input_relay = named::<RelayName>("orders");
        let mut template = junction_branch_template(processor.as_str(), input_relay.as_str());
        template
            .processors
            .get_mut(&processor)
            .assured("the junction fixture declares its processor")
            .materialized_state = vec![nervix_models::MaterializedStateDependency {
            relay: profiles.clone(),
            policy: nervix_models::MaterializedStatePolicy::RequiredWait,
        }];
        let branch = template
            .instantiate(
                &runtime,
                &domain,
                None,
                1,
                crate::runtime::BranchWasmGeneration::Recorded,
                &RetainedStateOpening::OnNodeExecutor,
            )
            .await
            .assured("a junction branch instantiates on the test domain")
            .into_inner();
        let junction = Self {
            runtime,
            domain,
            profiles,
            processor,
            input_relay,
            branch,
        };
        let state_schema = test_schema(&[("status", ParseAsType::String)]);
        junction.publish_routing(DomainRoutingSnapshot {
            materialized_stream_specs: [(
                junction.profiles.clone(),
                RuntimeMaterializedRelaySpec::new(
                    state_schema.arrow_schema(),
                    VmSchemaSensitivity::default(),
                    ResolvedParametrization::unparametrized(),
                ),
            )]
            .into_iter()
            .collect(),
            ..DomainRoutingSnapshot::default()
        });
        junction
    }

    fn publish_routing(&self, routing: DomainRoutingSnapshot) {
        self.runtime
            .inner
            .domain_routings
            .get(&self.domain)
            .verified("the test domain publishes its routing")
            .store(StdArc::new(routing));
    }

    /// Hands the branch one message, which carries `value` and `acks`.
    async fn hand(&mut self, value: i64, acks: AckSet) {
        let batch = RelayRecordBatch::single(
            test_schema(&[("value", ParseAsType::I64)]),
            None,
            test_runtime_row([("value".to_string(), RuntimeValue::I64(value))]),
            acks,
        )
        .assured("the single-row fixture batch matches its schema");
        self.branch
            .execute_processor_input(&self.processor, &self.input_relay, batch)
            .await;
    }

    /// Re-evaluates the parked messages as the branch task does, with the processor taken out of
    /// the branch for the event.
    async fn retry(&mut self) {
        let mut node = self
            .branch
            .processors
            .remove(&self.processor)
            .assured("the fixture branch holds its processor");
        self.branch.retry_processor_parked(Some(&mut node)).await;
        self.branch.processors.insert(self.processor.clone(), node);
    }

    fn node(&mut self) -> &mut RelayProcessorNode {
        self.branch
            .processors
            .get_mut(&self.processor)
            .assured("the fixture branch holds its processor")
    }

    /// The values of the messages that wait, in the order the branch would take them up.
    fn waiting(&mut self) -> Vec<RuntimeValue> {
        let mut values = Vec::new();
        for pending in &self.node().pending_materialized {
            let batch = pending
                .batch
                .as_ref()
                .assured("a waiting message holds its batch");
            let row = batch
                .runtime_row(0)
                .assured("every fixture message is one row");
            values.push(row_value(&row, "value").assured("every fixture row carries a value"));
        }
        values
    }
}

/// Every force-flush generation and every state poll re-evaluates a message parked on
/// `REQUIRED WAIT`. While its dependency stays absent, the message stays parked throughout the
/// re-evaluation: its acknowledgement never reads as active work for a drain or an ownership
/// handoff, and its root publishes no progress, so the node that admitted the message has
/// nothing new to learn. A re-evaluation that unparked the message for its read and parked it
/// again afterwards would publish the message active and then parked once more. The messages that
/// still wait keep the order they arrived in.
#[nervix_primitives::test]
async fn a_parked_message_that_still_waits_stays_parked_through_its_re_evaluation() {
    let mut junction = RequiredWaitJunction::new().await;
    let tracker = Arc::new(AckRootTracker::default());
    let (acks, completion) = AckSet::tracked_root(tracker.clone());
    junction.hand(1, acks).await;
    junction.hand(2, AckSet::empty()).await;
    junction.hand(3, AckSet::empty()).await;
    let arrived = [1, 2, 3].map(RuntimeValue::I64);
    assert_eq!(
        junction.waiting(),
        arrived,
        "the absent dependency parks every message"
    );
    assert_eq!(tracker.outstanding_for_ownership_handoff(), 0);
    let parked = completion.remote_progress();
    assert!(parked.1, "the parked root publishes its park");

    junction.retry().await;
    let profiles = junction.profiles.clone();
    junction.branch.retry_materialized_waiters(&profiles).await;

    assert_eq!(
        junction.waiting(),
        arrived,
        "the dependency is still absent, so every message is still parked where it was"
    );
    assert_eq!(tracker.outstanding_for_ownership_handoff(), 0);
    assert_eq!(
        completion.remote_progress(),
        parked,
        "a re-evaluation that found the dependency still absent published the message active and \
         parked it again"
    );
}

/// A message whose dependency can no longer be read leaves its wait refused, with the reason, so
/// its source hears a decision rather than waiting for one.
#[nervix_primitives::test]
async fn a_parked_message_whose_dependency_cannot_be_read_is_refused_with_the_reason() {
    let mut junction = RequiredWaitJunction::new().await;
    let tracker = Arc::new(AckRootTracker::default());
    let (acks, completion) = AckSet::tracked_root(tracker.clone());
    junction.hand(1, acks).await;
    // The domain no longer publishes the relay whose state the message waits for.
    junction.publish_routing(DomainRoutingSnapshot::default());

    junction.retry().await;

    assert!(
        junction.waiting().is_empty(),
        "a refused message waits no more"
    );
    let AckOutcome::NoAck(reason) = completion.wait().await else {
        panic!("a message whose dependency cannot be read is refused");
    };
    assert!(
        reason.contains("failed to resolve materialized dependencies"),
        "unexpected reason: {reason}"
    );
    assert_eq!(tracker.outstanding(), 0);
}

/// A message its branch can no longer evaluate, because the domain's clock has stopped, leaves its
/// wait refused, with the reason.
#[nervix_primitives::test]
async fn a_parked_message_whose_domain_clock_has_stopped_is_refused_with_the_reason() {
    let mut junction = RequiredWaitJunction::new().await;
    let tracker = Arc::new(AckRootTracker::default());
    let (acks, completion) = AckSet::tracked_root(tracker.clone());
    junction.hand(1, acks).await;
    junction
        .runtime
        .domain_clock_lifecycle(&junction.domain)
        .assured("the fixture installs the domain's clock")
        .stop(0);

    junction.retry().await;

    assert!(
        junction.waiting().is_empty(),
        "a refused message waits no more"
    );
    let AckOutcome::NoAck(reason) = completion.wait().await else {
        panic!("a message whose domain has no time is refused");
    };
    assert!(
        reason.contains("could not read the domain execution time"),
        "unexpected reason: {reason}"
    );
    assert_eq!(tracker.outstanding(), 0);
}

/// A message whose re-evaluation ends it at the node, here because its dependency became one that
/// skips the input while it is absent, leaves its wait answered as done.
#[nervix_primitives::test]
async fn a_parked_message_its_re_evaluation_skips_is_answered_as_done() {
    let mut junction = RequiredWaitJunction::new().await;
    let tracker = Arc::new(AckRootTracker::default());
    let (acks, completion) = AckSet::tracked_root(tracker.clone());
    junction.hand(1, acks).await;
    junction.node().materialized_state[0].policy =
        nervix_models::MaterializedStatePolicy::RequiredSkip;

    junction.retry().await;

    assert!(
        junction.waiting().is_empty(),
        "a skipped message waits no more"
    );
    assert_eq!(completion.wait().await, AckOutcome::Ack);
    assert_eq!(tracker.outstanding(), 0);
}

#[test]
fn required_wait_ack_does_not_block_ownership_handoff_drain_status() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let ingestor = named::<IngestorName>("orders_source");
    let tracker = Arc::new(AckRootTracker::default());
    runtime.inner.in_flight_by_ingestor.insert(
        DomainNodeUnitRef::new(
            DomainNodeRef::node_in(domain.clone(), ModelKind::Ingestor, ingestor.clone()),
            Unit::SINGLE,
        ),
        tracker.clone(),
    );
    let (acks, _completion) = AckSet::tracked_root(tracker);
    let _required_wait = acks.park_guard();
    let affected = [NodeRef {
        kind: ModelKind::Ingestor,
        identifier: ModelName::from(&ingestor),
    }];

    let alteration = runtime.entity_drain_status(
        &domain,
        &[],
        &nervix_models::EntityGateTargets::Entities(affected.to_vec()),
        EntityGatePurpose::ModelAlteration,
    );
    assert_eq!(alteration.outstanding_acks, 1);
    assert!(!alteration.is_drained());

    let handoff = runtime.entity_drain_status(
        &domain,
        &[],
        &nervix_models::EntityGateTargets::Entities(affected.to_vec()),
        EntityGatePurpose::OwnershipHandoff,
    );
    assert_eq!(handoff.outstanding_acks, 0);
    assert!(handoff.is_drained());
}

/// Ownership capture waits for the route's already admitted batch to be published.
#[nervix_primitives::test]
async fn ownership_handoff_flushes_the_route_before_freezing_its_state() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let ingestor = named::<IngestorName>("orders_source");
    let relay = named::<RelayName>("orders");
    let schema = test_schema(&[("user_id", ParseAsType::U32)]);
    let counters =
        runtime.node_quiesce_counters(&domain, NodeRef::new(ModelKind::Ingestor, ingestor.clone()));
    let force_flush = runtime.force_flush_participant(&domain, counters.clone());
    let (branch_sender, mut branch_output) = mpsc::channel(TWO_ITEM_TEST_CHANNEL_CAPACITY);
    let (_route_sender, route_input) = mpsc::channel(TWO_ITEM_TEST_CHANNEL_CAPACITY);
    let (ending, ending_rx) = watch::channel(RouteEnding::Running);
    let mut route_task = IngestorRouteTask {
        executor: runtime.executor().clone(),
        remote_ack_timing: runtime.remote_ack_timing().clone(),
        held: super::held_batches::HeldBatchLine::detached(
            nervix_models::HeldMemoryHolder::Buffers,
        ),
        runtime_handle: runtime.clone(),
        domain: domain.clone(),
        ingestor: ingestor.clone(),
        template: IngestorRouteTemplate {
            branch: BranchTemplate {
                revision: ProcessorPlanRevision::new(),
                owner: NodeUnitRef::new(
                    NodeRef::new(ModelKind::Ingestor, named::<ModelName>("orders_source")),
                    Unit::SINGLE,
                ),
                root_relay: relay.clone(),
                parametrizer: None,
                branch_ttl: None,
                branch_max_branches: None,
                relays: HashMap::default(),
                processors: HashMap::default(),
                wasm_state_reset: None,
                partition_transition: None,
            },
            ack_boundary: BranchAckBoundary::Preserve,
            flush_policy: RuntimeFlushPolicy::Each {
                interval: Duration::from_secs(3600),
                max_batch_size: u64::from(u32::MAX),
            },
        },
        branch_sender,
        pending: HashMap::default(),
        quiesce: OutputBufferQuiesceGauge::new(counters.clone()),
        carrying: false,
        carried: std::collections::VecDeque::new(),
    };
    let domain_clock = runtime
        .bind_domain_clock(&domain)
        .expect("the route fixture has an installed domain clock");
    route_task
        .accept(
            RelayRecordBatch::single(
                schema.clone(),
                None,
                test_runtime_row([("user_id".to_string(), RuntimeValue::U32(11))]),
                AckSet::empty(),
            )
            .expect("route input batch should build"),
            &domain_clock,
            &ending_rx,
        )
        .await;
    assert_eq!(counters.admitted_work(), 1);
    let coordination = nervix_models::GateOperation::Coordination(
        nervix_models::CoordinationIdentity::new(named("coordinator"), 1, 1),
    );
    let entity = NodeRef::new(ModelKind::Ingestor, ingestor.clone());
    let engagement = {
        let runtime = runtime.clone();
        let domain = domain.clone();
        let entity = entity.clone();
        let coordination = coordination.clone();
        nervix_primitives::task::spawn(async move {
            runtime
                .engage_entity_gate_operation(
                    &coordination,
                    &domain,
                    &[],
                    &nervix_models::EntityGateTargets::Entities(vec![entity]),
                    EntityGatePurpose::OwnershipHandoff,
                    EntityGateLease {
                        deadline: nervix_primitives::time::Instant::now() + Duration::from_secs(5),
                        reason: "route flush before capture",
                    },
                )
                .await
        })
    };
    timeout(Duration::from_secs(1), async {
        while counters.force_flush_obligations() == 0 {
            nervix_primitives::task::yield_now().await;
        }
    })
    .await
    .expect("handoff should publish the flush before waiting for the route");
    let task = nervix_primitives::task::spawn(route_task.run(route_input, ending_rx, force_flush));
    let BranchHandOver {
        batch: forced,
        work,
    } = *timeout(Duration::from_secs(1), branch_output.recv())
        .await
        .expect("the handoff flush must publish admitted route output before freezing")
        .expect("the branch entrypoint remains open");
    assert_eq!(
        row_value(&forced.runtime_row(0).expect("one row"), "user_id"),
        Some(RuntimeValue::U32(11))
    );
    // The node counts the batch until its branch dispatched it into the root relay, which this
    // test stands in for by releasing the hand-over.
    assert_eq!(counters.admitted_work(), 1);
    drop(work);
    timeout(Duration::from_secs(1), engagement)
        .await
        .expect("handoff should finish after the route flush")
        .expect("engagement task should not panic")
        .expect("handoff gate should engage");
    assert!(runtime.entity_gate_operation_is_held(&coordination));
    timeout(Duration::from_secs(1), async {
        while !runtime
            .entity_gate_operation_drain_status(
                &coordination,
                &domain,
                &[],
                &nervix_models::EntityGateTargets::Entities(
                    (std::slice::from_ref(&entity)).to_vec(),
                ),
                EntityGatePurpose::OwnershipHandoff,
                nervix_interconnect::EntityDrainStep::Settle,
            )
            .expect("the exact handoff scope reports its drain")
            .is_drained()
        {
            nervix_primitives::task::yield_now().await;
        }
    })
    .await
    .expect("drain status publishes the freeze after the requested flush completes");
    let freeze = OwnershipHandoffFreezeWatch::new(&runtime, entity.in_domain(&domain));
    assert!(freeze.observe().is_frozen());
    assert!(
        runtime
            .entity_drain_status(
                &domain,
                &[],
                &nervix_models::EntityGateTargets::Entities(vec![entity]),
                EntityGatePurpose::OwnershipHandoff
            )
            .is_drained()
    );
    runtime
        .release_entity_gate_operation(&coordination, &domain)
        .await
        .expect("handoff releases its exact hold");
    ending.send_replace(RouteEnding::Ending(RouteStop::Finish));
    timeout(Duration::from_secs(1), task)
        .await
        .expect("route stops")
        .expect("route does not panic");
}

/// A planned move freezes an ingestor's unit once its routes hold nothing, and keeps it frozen while
/// later steps of the same move drain. A frozen route that holds nothing answers each force flush at
/// once, so the domain can start the next one, which a later step can need. One that holds output,
/// which a frozen route still takes in, owes the flush until it thaws, since it publishes nothing
/// into a branch whose state may be captured.
#[nervix_primitives::test]
async fn a_frozen_ingestor_route_answers_a_force_flush_at_once_only_while_it_holds_nothing() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let ingestor = named::<IngestorName>("orders_source");
    let relay = named::<RelayName>("orders");
    let schema = test_schema(&[("user_id", ParseAsType::U32)]);
    let entity = NodeRef::new(ModelKind::Ingestor, ingestor.clone());
    let counters = runtime.node_quiesce_counters(&domain, entity.clone());
    let force_flush = runtime.force_flush_participant(&domain, counters.clone());
    let freeze = runtime
        .inner
        .frozen_ownership_handoff_entities
        .entry(DomainNodeUnitRef::single(entity.in_domain(&domain)))
        .or_default()
        .clone();
    let gate = nervix_models::GateOperation::Coordination(
        nervix_models::CoordinationIdentity::new(named("coordinator"), 1, 1),
    );
    freeze.insert(gate.clone());
    let (branch_sender, mut branch_output) = mpsc::channel(TWO_ITEM_TEST_CHANNEL_CAPACITY);
    let (route_sender, route_input) = mpsc::channel(TWO_ITEM_TEST_CHANNEL_CAPACITY);
    let (ending, ending_rx) = watch::channel(RouteEnding::Running);
    let route_task = IngestorRouteTask {
        executor: runtime.executor().clone(),
        remote_ack_timing: runtime.remote_ack_timing().clone(),
        held: super::held_batches::HeldBatchLine::detached(
            nervix_models::HeldMemoryHolder::Buffers,
        ),
        runtime_handle: runtime.clone(),
        domain: domain.clone(),
        ingestor: ingestor.clone(),
        template: IngestorRouteTemplate {
            branch: BranchTemplate {
                revision: ProcessorPlanRevision::new(),
                owner: NodeUnitRef::new(
                    NodeRef::new(ModelKind::Ingestor, named::<ModelName>("orders_source")),
                    Unit::SINGLE,
                ),
                root_relay: relay.clone(),
                parametrizer: None,
                branch_ttl: None,
                branch_max_branches: None,
                relays: HashMap::default(),
                processors: HashMap::default(),
                wasm_state_reset: None,
                partition_transition: None,
            },
            ack_boundary: BranchAckBoundary::Preserve,
            flush_policy: RuntimeFlushPolicy::Each {
                interval: Duration::from_secs(3600),
                max_batch_size: u64::from(u32::MAX),
            },
        },
        branch_sender,
        pending: HashMap::default(),
        quiesce: OutputBufferQuiesceGauge::new(counters.clone()),
        carrying: false,
        carried: std::collections::VecDeque::new(),
    };
    let task = nervix_primitives::task::spawn(route_task.run(route_input, ending_rx, force_flush));
    let answered = async || {
        timeout(Duration::from_secs(1), async {
            while counters.force_flush_obligations() != 0 {
                nervix_primitives::task::consume_budget().await;
                nervix_primitives::task::yield_now().await;
            }
        })
        .await
    };

    runtime.force_flush_domain(&domain);
    assert_eq!(counters.force_flush_obligations(), 1);
    answered()
        .await
        .expect("a frozen route that holds nothing answers the flush at once");
    assert!(freeze.is_frozen(), "answering leaves the route frozen");

    route_sender
        .send(
            RelayRecordBatch::single(
                schema,
                None,
                test_runtime_row([("user_id".to_string(), RuntimeValue::U32(11))]),
                AckSet::empty(),
            )
            .expect("route input batch should build"),
        )
        .await
        .expect("the route task should accept input");
    timeout(Duration::from_secs(1), async {
        while counters.admitted_work() != 1 {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::task::yield_now().await;
        }
    })
    .await
    .expect("the frozen route buffers what it takes in");
    runtime.force_flush_domain(&domain);
    assert!(
        timeout(Duration::from_millis(50), branch_output.recv())
            .await
            .is_err(),
        "a frozen route publishes nothing"
    );
    assert_eq!(
        counters.force_flush_obligations(),
        1,
        "a frozen route that holds output owes the flush"
    );

    freeze.remove(&gate);
    let BranchHandOver {
        batch: forced,
        work,
    } = *timeout(Duration::from_secs(1), branch_output.recv())
        .await
        .expect("the thawed route flushes what it held")
        .expect("the branch entrypoint channel should remain open");
    assert_eq!(forced.message_count(), 1);
    answered()
        .await
        .expect("the thawed route answers the flush it owed");
    // The hand-over counts the batch until its branch dispatched it.
    drop(work);

    ending.send_replace(RouteEnding::Ending(RouteStop::Finish));
    timeout(Duration::from_secs(1), task)
        .await
        .expect("route stops")
        .expect("route does not panic");
}

/// A domain force flush releases route buffers that a long logical cadence still holds, and
/// the route's obligation clears only after its output has been published.
#[nervix_primitives::test]
async fn force_flush_releases_held_ingestor_route_buffers() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let ingestor = named::<IngestorName>("orders_source");
    let relay = named::<RelayName>("orders");
    let schema = test_schema(&[("user_id", ParseAsType::U32)]);
    let counters =
        runtime.node_quiesce_counters(&domain, NodeRef::new(ModelKind::Ingestor, ingestor.clone()));
    let force_flush = runtime.force_flush_participant(&domain, counters.clone());
    let (branch_sender, mut branch_output) = mpsc::channel(TWO_ITEM_TEST_CHANNEL_CAPACITY);
    let (route_sender, route_input) = mpsc::channel(TWO_ITEM_TEST_CHANNEL_CAPACITY);
    let (ending, ending_rx) = watch::channel(RouteEnding::Running);
    let route_task = IngestorRouteTask {
        executor: runtime.executor().clone(),
        remote_ack_timing: runtime.remote_ack_timing().clone(),
        held: super::held_batches::HeldBatchLine::detached(
            nervix_models::HeldMemoryHolder::Buffers,
        ),
        runtime_handle: runtime.clone(),
        domain: domain.clone(),
        ingestor: ingestor.clone(),
        template: IngestorRouteTemplate {
            branch: BranchTemplate {
                revision: ProcessorPlanRevision::new(),
                owner: NodeUnitRef::new(
                    NodeRef::new(ModelKind::Ingestor, named::<ModelName>("orders_source")),
                    Unit::SINGLE,
                ),
                root_relay: relay.clone(),
                parametrizer: None,
                branch_ttl: None,
                branch_max_branches: None,
                relays: HashMap::default(),
                processors: HashMap::default(),
                wasm_state_reset: None,
                partition_transition: None,
            },
            ack_boundary: BranchAckBoundary::Preserve,
            flush_policy: RuntimeFlushPolicy::Each {
                interval: Duration::from_secs(3600),
                max_batch_size: u64::from(u32::MAX),
            },
        },
        branch_sender,
        pending: HashMap::default(),
        quiesce: OutputBufferQuiesceGauge::new(counters.clone()),
        carrying: false,
        carried: std::collections::VecDeque::new(),
    };
    let task = nervix_primitives::task::spawn(route_task.run(route_input, ending_rx, force_flush));

    route_sender
        .send(
            RelayRecordBatch::single(
                schema.clone(),
                None,
                test_runtime_row([("user_id".to_string(), RuntimeValue::U32(11))]),
                AckSet::empty(),
            )
            .expect("route input batch should build"),
        )
        .await
        .expect("the route task should accept input");
    timeout(Duration::from_secs(1), async {
        while counters.admitted_work() != 1 {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::task::yield_now().await;
        }
    })
    .await
    .expect("the route output should enter its branch buffer");
    assert!(
        timeout(Duration::from_millis(20), branch_output.recv())
            .await
            .is_err(),
        "a long logical cadence must keep the route output buffered"
    );

    runtime.force_flush_domain(&domain);

    let BranchHandOver {
        batch: forced,
        work,
    } = *timeout(Duration::from_secs(1), branch_output.recv())
        .await
        .expect("the force flush should publish the buffered route output")
        .expect("the branch entrypoint channel should remain open");
    assert_eq!(
        row_value(
            &forced
                .runtime_row(0)
                .expect("the forced output should contain an Arrow row"),
            "user_id",
        ),
        Some(RuntimeValue::U32(11))
    );
    timeout(Duration::from_secs(1), async {
        loop {
            nervix_primitives::task::consume_budget().await;
            let pending = runtime
                .inner
                .force_flush_by_domain
                .get(&domain)
                .map(|force_flush| force_flush.pending())
                .unwrap_or_default();
            if pending == 0 {
                break;
            }
            nervix_primitives::task::yield_now().await;
        }
    })
    .await
    .expect("the route obligation should clear once its output is published");
    // The flushed output left the route's buffer, and its hand-over counts it until its branch
    // dispatched it into the root relay, so a drain never reads the node as holding nothing in
    // between.
    assert_eq!(counters.admitted_work(), 1);
    drop(work);
    assert_eq!(counters.admitted_work(), 0);

    ending.send_replace(RouteEnding::Ending(RouteStop::Finish));
    timeout(Duration::from_secs(1), task)
        .await
        .expect("the route task should stop")
        .expect("the route task should not panic");
}

/// One unacknowledged single-row batch for the lane accounting tests below.
fn lane_batch(user_id: u32) -> EntrypointInput {
    RelayRecordBatch::single(
        test_schema(&[("user_id", ParseAsType::U32)]),
        None,
        test_runtime_row([("user_id".to_string(), RuntimeValue::U32(user_id))]),
        AckSet::empty(),
    )
    .expect("lane batch should build")
}

/// A checkpoint request taken while nothing is in hand and nothing waits is answered at once.
#[test]
fn a_checkpoint_with_nothing_admitted_before_it_is_answered_at_once() {
    let mut lanes = BranchDispatchLanes::default();
    let (reply, _answer) = oneshot::channel();
    assert!(matches!(
        lanes.request_checkpoint(reply),
        BranchCheckpointRequest::AnswerNow(_)
    ));
    assert!(!lanes.holds_checkpoint());
}

/// A held checkpoint is released by the hand-overs admitted before it, the one in hand and the one
/// that waits behind it, and by nothing admitted after it.
#[test]
fn a_held_checkpoint_counts_only_the_hand_overs_admitted_before_it() {
    let mut lanes = BranchDispatchLanes::default();
    let in_hand = lanes.admit(BranchHandOver::counted_apart(lane_batch(1)));
    let waiting = lanes.admit(BranchHandOver::counted_apart(lane_batch(2)));
    let earlier = [in_hand.admission, waiting.admission];
    lanes.active.insert(None);
    lanes.pending.push(Box::pin(std::future::pending()));
    lanes.wait_behind_its_branch(waiting);
    let (reply, _answer) = oneshot::channel();
    assert!(matches!(
        lanes.request_checkpoint(reply),
        BranchCheckpointRequest::Held
    ));
    assert!(lanes.holds_checkpoint());

    let later = lanes.admit(BranchHandOver::counted_apart(lane_batch(3)));
    assert!(later.admission > earlier[1]);
    lanes.release(later.admission);
    lanes.release(earlier[0]);
    assert!(
        lanes.take_released_checkpoint().is_none(),
        "one hand-over admitted before the request still waits"
    );
    lanes.release(earlier[1]);
    assert!(lanes.take_released_checkpoint().is_some());
    assert!(!lanes.holds_checkpoint());
}

/// An enforced stop refuses the hand-over that waits behind its branch with the stop's reason, and
/// a held checkpoint waits for it no longer.
#[nervix_primitives::test]
async fn refusing_the_waiting_hand_over_releases_a_held_checkpoint() {
    let mut lanes = BranchDispatchLanes::default();
    let (acks, completion) = AckSet::root();
    let mut batch = lane_batch(1);
    batch.acks = vec![acks].into();
    let waiting = lanes.admit(BranchHandOver::counted_apart(batch));
    lanes.active.insert(None);
    lanes.wait_behind_its_branch(waiting);
    let (reply, _answer) = oneshot::channel();
    assert!(matches!(
        lanes.request_checkpoint(reply),
        BranchCheckpointRequest::Held
    ));

    lanes.refuse_waiting_for_stop();
    assert!(lanes.take_released_checkpoint().is_some());
    assert_eq!(
        completion.wait().await,
        AckOutcome::NoAck(ENFORCED_ROUTE_STOP.to_string())
    );
}

/// A hand-over that waits behind its branch's dispatch in hand counts as waiting for room, and
/// leaves the line once the lanes hand it on.
#[test]
fn a_hand_over_behind_its_branch_counts_as_waiting_until_the_lanes_hand_it_on() {
    let memory = nervix_execution::HeldMemory::new();
    let waiting = || {
        memory
            .report()
            .bytes_of(nervix_models::HeldMemoryHolder::WaitingForRoom)
            .expect("a report lists every kind of holder")
    };
    let mut lanes =
        BranchDispatchLanes::new(memory.line(nervix_models::HeldMemoryHolder::WaitingForRoom));
    let batch = crate::runtime::test_fixtures::input_batch();
    let carried = batch.held_bytes();
    let admitted = lanes.admit(BranchHandOver::counted_apart(batch));
    assert_eq!(
        waiting(),
        0,
        "a hand-over dispatched at once waits for nothing"
    );
    lanes.active.insert(None);
    lanes.wait_behind_its_branch(admitted);
    assert_eq!(waiting(), carried);
    let next = lanes
        .end_dispatch(&None)
        .expect("the hand-over that waited is next for its branch");
    drop(next);
    assert_eq!(waiting(), 0);
}

/// Carried items from an in-place swap keep `MODE NO ACK` and live `MODE ACK` batches in FIFO
/// order while dropping confirmed broker batches whose source already exited on shutdown.
#[test]
fn carried_route_items_keep_fifo_order_and_drop_abandoned_broker_acks() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let owner = NodeUnitRef::new(
        NodeRef::new(ModelKind::Ingestor, named::<ModelName>("http_in")),
        Unit::SINGLE,
    );
    let key = CarriedRouteKey {
        domain,
        owner,
        root_relay: named("payments"),
    };

    // 1. Live MODE ACK batch (AtResolution completion still alive).
    let (live_ack, _live_completion) = AckSet::root();
    let mut batch_live = crate::runtime::test_fixtures::input_batch();
    batch_live.acks = vec![live_ack].into();

    // 2. Abandoned confirmed broker batch (AfterConfirmation completion dropped on connector stop).
    let tracker = Arc::new(crate::runtime_ack::AckRootTracker::default());
    let (broker_ack, broker_completion) =
        AckSet::confirmed_roots(crate::runtime_ack::RootCounts::Domain(tracker));
    drop(broker_completion);
    let mut batch_abandoned = crate::runtime::test_fixtures::input_batch();
    batch_abandoned.acks = vec![broker_ack].into();

    // 3. Unobserved MODE NO ACK batch (AtResolution completion dropped by ingest_group).
    let (no_ack_root, unobserved_completion) = AckSet::root();
    drop(unobserved_completion);
    let mut batch_no_ack = crate::runtime::test_fixtures::input_batch();
    batch_no_ack.acks = vec![no_ack_root].into();

    let mut queued = std::collections::VecDeque::new();
    queued.push_back(CarriedRouteItem::Prepared(batch_live));
    queued.push_back(CarriedRouteItem::Prepared(batch_abandoned));
    queued.push_back(CarriedRouteItem::Prepared(batch_no_ack));
    runtime.store_carried_route_items(key.clone(), queued);

    // Prepend one older batch (e.g. from BranchExecutionRuntime) ahead of the stored queue.
    let mut older = std::collections::VecDeque::new();
    older.push_back(CarriedRouteItem::Prepared(
        crate::runtime::test_fixtures::input_batch(),
    ));
    runtime.prepend_carried_route_items(key.clone(), older);

    let taken = runtime.take_carried_route_items(&key);
    assert_eq!(
        taken.len(),
        3,
        "older prepended batch + live MODE ACK + unobserved MODE NO ACK stay; abandoned broker \
         batch is dropped"
    );
    assert!(
        runtime.take_carried_route_items(&key).is_empty(),
        "taking carried items drains the route slot"
    );
}
