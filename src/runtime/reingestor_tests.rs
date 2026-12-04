//! A reingestor task's routes, entry points, flushes and drops, run on a test runtime.
//!
//! Layer: test harness.
//! - **Owns.** The reingestor task fixtures and the outcomes, acknowledgements, outputs and drop
//!   answers of the batches they run.
//! - **Depends on.** The reingestor task, its relay boundaries, branch execution, the executor and
//!   the drop's answer.
//! - **Must not know.** How Plexus declares a reingestor or how a domain's schedule places it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use ahash::HashMap;
use nervix_models::{
    AckMode, CreateReingestor, GeneralErrorPolicy, ModelKind, NodeRef, ParseAsType,
    ProcessorInputs, ProcessorOutputs, ReingestorName, RelayName,
};
use nervix_primitives::{
    sync::{Arc, mpsc, oneshot, watch},
    time::timeout,
};

use super::*;
use crate::{
    runtime::{
        RuntimeEvent,
        branch_runtime::{
            BranchExecutionDispatchContext, BranchExecutionRuntime, IngestorRouteTask,
        },
    },
    runtime_ack::{AckOutcome, AckSet},
    runtime_schema::{RuntimeValue, test_runtime_row},
};
#[nervix_primitives::test]
async fn reingestor_parametrized_entrypoint_splits_precomputed_keys_with_arrow_filters() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let root_relay = named("tenant_orders");
    let fanout =
        RelayBoundaryFanout::direct_with_capacity(nonzero_capacity(TWO_ITEM_TEST_CHANNEL_CAPACITY));
    let mut fan_in =
        RelayRuntimeFanIn::new(fanout.runtime_consumer_receiver_for_mode(AckMode::Attached));
    let services = Arc::new(RelayBoundaryServices::new(
        fanout,
        1,
        0,
        Vec::new(),
        None,
        RelayBranchPresences::single(Arc::new(BranchPresence::new())),
        nervix_primitives::sync::Arc::new(crate::runtime_ack::AckRootTracker::default()),
    ));
    let owner_task = runtime
        .spawn_relay_owner_task(
            &domain,
            &root_relay,
            Unit::SINGLE,
            services.clone(),
            RelayRetention::default(),
        )
        .expect("a whole relay schedules its single unit");
    let schema = test_schema(&[("tenant", ParseAsType::String), ("value", ParseAsType::U32)]);
    let template = BranchTemplate {
        revision: ProcessorPlanRevision::new(),
        owner: NodeUnitRef::new(
            NodeRef::new(
                ModelKind::Reingestor,
                named::<ModelName>("tenant_partition"),
            ),
            Unit::SINGLE,
        ),
        root_relay: root_relay.clone(),
        parametrizer: None,
        branch_ttl: None,
        branch_max_branches: None,
        general_error_policy: GeneralErrorPolicy::Log,
        relays: [(
            root_relay.clone(),
            RelayProcessorRelayTemplate {
                services: services.clone(),
            },
        )]
        .into_iter()
        .collect(),
        processors: HashMap::default(),
        wasm_state_reset: None,
        partition_transition: None,
    };
    let inputs = [
        RelayRecordBatch::single(
            schema.clone(),
            string_branch_key("tenant", "acme"),
            test_runtime_row([
                (
                    "tenant".to_string(),
                    RuntimeValue::String("acme".to_string()),
                ),
                ("value".to_string(), RuntimeValue::U32(1)),
            ]),
            AckSet::empty(),
        )
        .expect("acme batch should build"),
        RelayRecordBatch::single(
            schema.clone(),
            string_branch_key("tenant", "beta"),
            test_runtime_row([
                (
                    "tenant".to_string(),
                    RuntimeValue::String("beta".to_string()),
                ),
                ("value".to_string(), RuntimeValue::U32(2)),
            ]),
            AckSet::empty(),
        )
        .expect("beta batch should build"),
        RelayRecordBatch::single(
            schema.clone(),
            string_branch_key("tenant", "acme"),
            test_runtime_row([
                (
                    "tenant".to_string(),
                    RuntimeValue::String("acme".to_string()),
                ),
                ("value".to_string(), RuntimeValue::U32(3)),
            ]),
            AckSet::empty(),
        )
        .expect("second acme batch should build"),
    ];
    let route_runtime = IngestorRouteRuntime::new(
        runtime,
        domain,
        named("tenant_partition"),
        IngestorRouteTemplate {
            branch: template,
            ack_boundary: BranchAckBoundary::Reingestor(AckMode::Attached),
            flush_policy: RuntimeFlushPolicy::Immediate {
                minimum: nervix_models::DataPlaneSettings::default().immediate_flush_minimum(),
            },
        },
        Duration::from_secs(30),
    );
    let expected_message_count = inputs.len();
    for input in inputs {
        route_runtime
            .sender()
            .send(input)
            .await
            .expect("reingestor route should accept input");
    }

    let outputs = timeout(Duration::from_secs(1), async {
        let mut outputs = Vec::new();
        let mut received_message_count = 0;
        while received_message_count < expected_message_count {
            let output = fan_in
                .recv()
                .await
                .expect("runtime consumer should remain open");
            received_message_count += output.batch.batch().num_rows();
            outputs.push(output);
        }
        outputs
    })
    .await
    .expect("all output rows should arrive");

    let mut output_rows = outputs
        .iter()
        .flat_map(|output| {
            (0..output.batch.batch().num_rows()).map(|row| {
                (
                    key_label(&output.key).to_string(),
                    output
                        .batch
                        .row_to_json_string(row)
                        .expect("output row should serialize"),
                )
            })
        })
        .collect::<Vec<_>>();
    output_rows.sort();
    assert_eq!(
        output_rows,
        vec![
            (
                r#"{"tenant":"acme"}"#.to_string(),
                r#"{"tenant":"acme","value":1}"#.to_string(),
            ),
            (
                r#"{"tenant":"acme"}"#.to_string(),
                r#"{"tenant":"acme","value":3}"#.to_string(),
            ),
            (
                r#"{"tenant":"beta"}"#.to_string(),
                r#"{"tenant":"beta","value":2}"#.to_string(),
            ),
        ]
    );
    route_runtime.stop(RouteStop::Finish).await;
    owner_task
        .stop(TaskStopWait::Finish {
            report_after: Duration::from_secs(1),
        })
        .await
        .expect("relay owner should stop");
}

#[nervix_primitives::test]
async fn accepted_work_reingestor_filter_keeps_its_batch_and_acknowledgements() {
    let executor = single_worker_executor();
    let runtime = Runtime::with_environment(
        RuntimeEnvironment::transient(executor.clone()),
        RuntimeSettings::default(),
    )
    .assured("the test executor is valid");
    let domain = domain("accepted");
    install_unpaced_test_domain(&runtime, &domain);
    let clock = runtime
        .bind_domain_clock(&domain)
        .assured("the test domain is running");
    let schema = test_schema(&[("value", ParseAsType::I64)]);
    let program = offloaded_route_program(&schema, "INHERIT ALL WHERE input.value > 0");
    let (acks, completed) = AckSet::root();
    let batch = accepted_large_value_batch(acks);
    let routing = DomainRoutingSnapshot::default();
    let reingestor = named("node");
    let policies = GeneralErrorPolicy::Log;
    let senders = HashMap::default();
    let mut events = runtime.subscribe_events();
    let mut reingestor_drop = ReingestorDrop::never_requested();
    let filtered = accepted_work_after_cpu_room(
        &executor,
        nervix_execution::CpuClass::Data,
        runtime.filter_reingestor_batch(
            ReingestorDispatchContext {
                routing: &routing,
                domain: &domain,
                reingestor: &reingestor,
                mode: AckMode::Attached,
                general_error_policy: &policies,
                parametrized_senders: &senders,
                domain_clock: &clock,
                execution_now: clock.snapshot().assured("the clock is running").now(),
                remote_ack_timing: &SharedRemoteAckTiming::default(),
            },
            &program,
            MessageErrorOperation::FilterWhere,
            batch,
            &HashMap::default(),
            &mut reingestor_drop,
        ),
    )
    .await;
    let ReingestorFilter::Kept(output) = filtered else {
        panic!("the reingestor retains its accepted input while the class is full");
    };
    assert_eq!(output.message_count(), 1025);
    assert_eq!(
        output
            .batch
            .value(0, "value")
            .assured("the value column is readable"),
        Some(RuntimeValue::I64(1))
    );
    assert_eq!(
        output
            .batch
            .value(1024, "value")
            .assured("last row is readable"),
        Some(RuntimeValue::I64(1025))
    );
    for acknowledgement in &output.acks {
        acknowledgement.ack_success();
    }
    assert_eq!(completed.wait().await, AckOutcome::Ack);
    assert_no_runtime_events(&mut events).await;
}

/// Waits until `waiting` jobs wait for a place on the data class of `executor`.
async fn wait_until_data_jobs_wait(executor: &Executor, waiting: usize) {
    timeout(Duration::from_secs(10), async {
        while executor.snapshot().data_cpu.waiting < waiting {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::task::yield_now().await;
        }
    })
    .await
    .expect("the work reaches its wait for a data worker within its test deadline");
}

/// A drop that comes while a reingestor's input predicate waits for a data worker ends the
/// wait: the predicate keeps nothing, and every message of its batch is released as done and
/// counted once.
#[nervix_primitives::test]
async fn a_drop_ends_an_input_predicate_waiting_for_a_data_worker_and_releases_its_batch() {
    let executor = single_worker_executor();
    let runtime = Runtime::with_environment(
        RuntimeEnvironment::transient(executor.clone()),
        RuntimeSettings::default(),
    )
    .assured("the test executor is valid");
    let domain = domain("accepted");
    install_unpaced_test_domain(&runtime, &domain);
    let clock = runtime
        .bind_domain_clock(&domain)
        .assured("the test domain is running");
    let schema = test_schema(&[("value", ParseAsType::I64)]);
    let program = offloaded_route_program(&schema, "INHERIT ALL WHERE input.value > 0");
    let (acks, completed) = AckSet::root();
    let batch = accepted_large_value_batch(acks);
    let routing = DomainRoutingSnapshot::default();
    let reingestor = named("node");
    let policies = GeneralErrorPolicy::Log;
    let senders = HashMap::default();
    let mut events = runtime.subscribe_events();
    let (signal, drops) = watch::channel(None);
    let (answer, _answers) = mpsc::channel(1);
    let mut reingestor_drop = ReingestorDrop::watching(drops);
    let filled = FilledCpuPlace::fill(&executor, nervix_execution::CpuClass::Data).await;
    let remote_ack_timing = SharedRemoteAckTiming::default();
    let materialized_values = HashMap::default();
    let filtered = {
        let mut filtering = std::pin::pin!(runtime.filter_reingestor_batch(
            ReingestorDispatchContext {
                routing: &routing,
                domain: &domain,
                reingestor: &reingestor,
                mode: AckMode::Attached,
                general_error_policy: &policies,
                parametrized_senders: &senders,
                domain_clock: &clock,
                execution_now: clock.snapshot().assured("the clock is running").now(),
                remote_ack_timing: &remote_ack_timing,
            },
            &program,
            MessageErrorOperation::FilterWhere,
            batch,
            &materialized_values,
            &mut reingestor_drop,
        ));
        let waited = timeout(Duration::from_secs(10), async {
            loop {
                if futures_util::poll!(filtering.as_mut()).is_ready() {
                    return false;
                }
                // The filler's queued job and the predicate's.
                if executor.snapshot().data_cpu.waiting >= 2 {
                    return true;
                }
                nervix_primitives::task::yield_now().await;
            }
        })
        .await
        .expect("the predicate reaches its wait for a data worker within its test deadline");
        assert!(
            waited,
            "the predicate waits for the data worker the filler holds"
        );

        signal.send_replace(Some(answer));
        timeout(Duration::from_secs(10), filtering)
            .await
            .expect("the drop ends the predicate's wait while the class stays full")
    };
    assert!(
        matches!(filtered, ReingestorFilter::Dropped),
        "a dropped predicate keeps nothing"
    );
    let mut expected = entity_drop::DiscardedWorkCounts::default();
    expected.add(DiscardedWorkKind::UnprocessedMessages, 1025);
    assert_eq!(
        reingestor_drop.released(),
        &expected,
        "every message of the waiting batch is released once"
    );
    assert_eq!(
        timeout(Duration::from_secs(10), completed.wait())
            .await
            .expect("the released batch resolves its source at once"),
        AckOutcome::Ack,
        "the source hears its messages done"
    );
    filled.release().await;
    assert_eq!(
        executor.snapshot().data_cpu.waiting,
        0,
        "the predicate gave up its place in line"
    );
    assert_no_runtime_events(&mut events).await;
}

#[nervix_primitives::test]
async fn reingestor_parametrized_entrypoint_reuses_existing_branches() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let root_relay = named("tenant_orders");
    let services = Arc::new(RelayBoundaryServices::new(
        RelayBoundaryFanout::direct_with_capacity(nonzero_capacity(1)),
        0,
        0,
        Vec::new(),
        None,
        RelayBranchPresences::single(Arc::new(BranchPresence::new())),
        nervix_primitives::sync::Arc::new(crate::runtime_ack::AckRootTracker::default()),
    ));
    let owner_task = runtime
        .spawn_relay_owner_task(
            &domain,
            &root_relay,
            Unit::SINGLE,
            services.clone(),
            RelayRetention::default(),
        )
        .expect("a whole relay schedules its single unit");
    let schema = test_schema(&[("tenant", ParseAsType::String), ("value", ParseAsType::U32)]);
    let template = BranchTemplate {
        revision: ProcessorPlanRevision::new(),
        owner: NodeUnitRef::new(
            NodeRef::new(
                ModelKind::Reingestor,
                named::<ModelName>("tenant_partition"),
            ),
            Unit::SINGLE,
        ),
        root_relay: root_relay.clone(),
        parametrizer: None,
        branch_ttl: None,
        branch_max_branches: None,
        general_error_policy: GeneralErrorPolicy::Log,
        relays: [(
            root_relay.clone(),
            RelayProcessorRelayTemplate {
                services: services.clone(),
            },
        )]
        .into_iter()
        .collect(),
        processors: HashMap::default(),
        wasm_state_reset: None,
        partition_transition: None,
    };
    let mut instances = BranchRegistry::new();
    let (branch_sender, _) = mpsc::channel(1);
    let route_task = IngestorRouteTask {
        remote_ack_timing: runtime.remote_ack_timing().clone(),
        runtime_handle: runtime.clone(),
        domain: domain.clone(),
        ingestor: named("tenant_partition"),
        template: IngestorRouteTemplate {
            branch: template.clone(),
            ack_boundary: BranchAckBoundary::Reingestor(AckMode::Detached),
            flush_policy: RuntimeFlushPolicy::Immediate {
                minimum: nervix_models::DataPlaneSettings::default().immediate_flush_minimum(),
            },
        },
        branch_sender,
        pending: HashMap::default(),
        quiesce: OutputBufferQuiesceGauge::new(runtime.node_quiesce_counters(
            &domain,
            NodeRef::new(
                ModelKind::Reingestor,
                named::<ModelName>("tenant_partition"),
            ),
        )),
    };

    let domain_clock = runtime
        .bind_domain_clock(&domain)
        .expect("the fixture installs a running unpaced clock");
    for round in 0..3 {
        let mut prepared = Vec::new();
        for index in 0..64 {
            let input = RelayRecordBatch::single(
                schema.clone(),
                string_branch_key("tenant", &format!("tenant-{index}")),
                test_runtime_row([
                    (
                        "tenant".to_string(),
                        RuntimeValue::String(format!("tenant-{index}")),
                    ),
                    ("value".to_string(), RuntimeValue::U32(round * 64 + index)),
                ]),
                AckSet::empty(),
            )
            .expect("single-branch batch should build");
            prepared.extend(route_task.prepare_input(input).await);
        }
        BranchExecutionRuntime::dispatch_prepared_inputs(
            BranchExecutionDispatchContext {
                runtime_handle: &runtime,
                domain: &domain,
                ingestor: &named("tenant_partition"),
                template: &template,
                domain_clock: &domain_clock,
            },
            &mut instances,
            prepared,
        )
        .await;

        assert_eq!(instances.states().len(), 64);
    }
    owner_task
        .stop(TaskStopWait::Finish {
            report_after: Duration::from_secs(1),
        })
        .await
        .expect("relay owner should stop");
}

#[nervix_primitives::test]
async fn reingestor_propagates_attached_ack_into_parametrized_entrypoint() {
    use futures_util::FutureExt as _;
    use nervix_models::{DomainClockState, DomainTimeRate};

    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let clock_lifecycle = DomainClockLifecycle::new(domain.clone());
    // Actual UTC stays before the mapping's origin, so scheduling cannot advance logical
    // time past a branch deadline while this test observes its output and acknowledgement.
    let set_logical_time = |elapsed| {
        clock_lifecycle.install_paced(
            0,
            DomainClockState::new(
                Timestamp::from_unix_nanos(i64::MAX),
                Timestamp::from_unix_nanos(0)
                    .checked_add(elapsed)
                    .expect("the fixture's logical times fit the timestamp range"),
                DomainTimeRate::ONE,
            ),
        );
    };
    set_logical_time(Duration::ZERO);
    let domain_clock = clock_lifecycle
        .bind()
        .expect("the fixture installs its controlled domain clock");
    let relay = named("tenant_orders");
    let output_services = test_relay_boundary_services();
    let owner_task = runtime
        .spawn_relay_owner_task(
            &domain,
            &relay,
            Unit::SINGLE,
            output_services.clone(),
            RelayRetention::default(),
        )
        .expect("a whole relay schedules its single unit");
    let mut output_subscription = output_services.subscription_receiver();
    let schema = test_schema(&[
        ("tenant", ParseAsType::String),
        ("user_id", ParseAsType::U32),
    ]);
    let parametrization = test_parametrization(&[("tenant", ParseAsType::String)]);
    let (execution_shutdown, _) = watch::channel(false);
    runtime.install_domain_execution(
        &domain,
        DomainExecution {
            mqtt_ingestor_clients: HashMap::default(),
            revision: test_execution_revision(&domain, Vec::new()),
            start_version: 0,
            domain_clock: domain_clock.clone(),
            shutdown: execution_shutdown,
            routing: runtime.stage_domain_routing(
                &domain,
                DomainRoutingSnapshot {
                    relay_schemas: [
                        (named("orders"), schema.clone()),
                        (named("tenant_orders"), schema.clone()),
                    ]
                    .into_iter()
                    .collect(),
                    relay_parametrizations: [
                        (named("orders"), parametrization.clone()),
                        (relay.clone(), parametrization),
                    ]
                    .into_iter()
                    .collect(),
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
    let parametrized_runtime = IngestorRouteRuntime::new(
        runtime.clone(),
        domain.clone(),
        named("tenant_partition"),
        IngestorRouteTemplate {
            branch: BranchTemplate {
                revision: ProcessorPlanRevision::new(),
                owner: NodeUnitRef::new(
                    NodeRef::new(
                        ModelKind::Reingestor,
                        named::<ModelName>("tenant_partition"),
                    ),
                    Unit::SINGLE,
                ),
                root_relay: relay.clone(),
                parametrizer: None,
                branch_ttl: Some(Duration::from_secs(30)),
                branch_max_branches: None,
                general_error_policy: GeneralErrorPolicy::Log,
                relays: [(
                    relay.clone(),
                    RelayProcessorRelayTemplate {
                        services: output_services.clone(),
                    },
                )]
                .into_iter()
                .collect(),
                processors: HashMap::default(),
                wasm_state_reset: None,
                partition_transition: None,
            },
            ack_boundary: BranchAckBoundary::Reingestor(AckMode::Attached),
            flush_policy: RuntimeFlushPolicy::Immediate {
                minimum: nervix_models::DataPlaneSettings::default().immediate_flush_minimum(),
            },
        },
        Duration::from_secs(30),
    );
    assert_eq!(
        parametrized_runtime.sender().max_capacity(),
        STUPID_CHANNEL_CAPACITY_REMOVE_ME.get()
    );
    let mut parametrized_entrypoint_senders = HashMap::default();
    parametrized_entrypoint_senders.insert(relay, parametrized_runtime.sender());
    let plan = EntrypointTestDomain {
        relays: &["orders", "tenant_orders"],
        fields: &[
            ("tenant", ParseAsType::String),
            ("user_id", ParseAsType::U32),
        ],
        branch_fields: &[("tenant", ParseAsType::String)],
    }
    .plan_reingestor(
        &domain,
        CreateReingestor {
            labels: Default::default(),
            name: named("tenant_partition"),
            from: ProcessorInputs::single(named("orders")),
            output_routes: with_inherit_all(ProcessorOutputs::single(named("tenant_orders")))
                .with_flush_policy(FlushPolicy::Each {
                    interval: "500ms".to_string(),
                    max_batch_size: "1MiB".to_string(),
                })
                .with_parametrization(parametrized_by("tenant_orders", &["tenant"])),
            mode: AckMode::Attached,
            filter_where: None,
            materialized_state: Vec::new(),
        },
    );
    let routing = runtime
        .domain_routing(&domain)
        .expect("the test domain routing is installed")
        .load_full();
    let input =
        ExecutionBuildDeps::from_routing(&domain, &routing, nervix_vm::VmSettings::default())
            .bind_reingestor_input(
                &plan,
                &plan.inputs[0],
                nervix_models::DataPlaneSettings::default().immediate_flush_minimum(),
            )
            .expect("the planned reingestor input binds");
    let (acme_acks, acme_completion) = AckSet::root();
    let (beta_acks, beta_completion) = AckSet::root();
    let mut acme_completion = Box::pin(acme_completion.wait());
    let mut beta_completion = Box::pin(beta_completion.wait());
    let output_counters = runtime.node_quiesce_counters(
        &domain,
        NodeRef::new(
            ModelKind::Reingestor,
            named::<ReingestorName>("tenant_partition"),
        ),
    );
    let general_error_policy = GeneralErrorPolicy::Log;
    let remote_ack_timing = SharedRemoteAckTiming::default();
    let mut context = ReingestorDispatchContext {
        routing: &routing,
        domain: &domain,
        reingestor: &input.reingestor,
        mode: AckMode::Attached,
        general_error_policy: &general_error_policy,
        parametrized_senders: &parametrized_entrypoint_senders,
        domain_clock: &domain_clock,
        execution_now: domain_clock
            .snapshot()
            .expect("the fixture's clock remains installed")
            .now(),
        remote_ack_timing: &remote_ack_timing,
    };
    let mut output_buffers =
        ReingestorOutputBuffers::new(input.routes.len(), output_counters.clone());
    let materialized_values = HashMap::default();
    let mut reingestor_drop = ReingestorDrop::never_requested();
    let input_batch = |tenant: &str, user_id, acks| {
        RelayRecordBatch::single(
            schema.clone(),
            None,
            test_runtime_row([
                (
                    "tenant".to_string(),
                    RuntimeValue::String(tenant.to_string()),
                ),
                ("user_id".to_string(), RuntimeValue::U32(user_id)),
            ]),
            acks,
        )
        .expect("input batch should build")
    };
    let dispatched = timeout(
        Duration::from_secs(1),
        runtime.dispatch_reingestor_outputs(
            context,
            &input,
            &mut output_buffers,
            input_batch("acme", 42, acme_acks.attached()),
            &materialized_values,
            &mut reingestor_drop,
        ),
    )
    .await
    .expect("acme output should enter its branch buffer");
    assert_eq!(dispatched, ReingestorWorkEnd::Finished);
    acme_acks.ack_success();
    assert_eq!(output_counters.admitted_work(), 1);
    let acme_admitted_at = domain_clock
        .snapshot()
        .expect("the fixture's clock remains installed")
        .now();

    set_logical_time(Duration::from_millis(200));
    context.execution_now = domain_clock
        .snapshot()
        .expect("the fixture's clock remains installed")
        .now();
    let dispatched = timeout(
        Duration::from_secs(1),
        runtime.dispatch_reingestor_outputs(
            context,
            &input,
            &mut output_buffers,
            input_batch("beta", 7, beta_acks.attached()),
            &materialized_values,
            &mut reingestor_drop,
        ),
    )
    .await
    .expect("beta output should enter its branch buffer");
    assert_eq!(dispatched, ReingestorWorkEnd::Finished);
    beta_acks.ack_success();
    assert_eq!(output_counters.admitted_work(), 2);
    assert_eq!(output_buffers.deadlines().len(), 2);
    let beta_admitted_at = domain_clock
        .snapshot()
        .expect("the fixture's clock remains installed")
        .now();

    assert!(
        acme_completion.as_mut().now_or_never().is_none(),
        "attached acme ACK must remain pending with the buffered output"
    );
    assert!(
        beta_completion.as_mut().now_or_never().is_none(),
        "attached beta ACK must remain pending with the buffered output"
    );
    assert!(output_subscription.recv().now_or_never().is_none());

    set_logical_time(Duration::from_millis(500));
    let flushed = timeout(
        Duration::from_secs(1),
        runtime.flush_reingestor_outputs(
            context.output_flush(),
            &input.routes,
            &mut output_buffers,
            ReingestorOutputFlush::Due,
            &mut reingestor_drop,
        ),
    )
    .await
    .expect("the due-output pass should complete");
    assert_eq!(flushed, ReingestorWorkEnd::Finished);
    assert_eq!(
        output_buffers.deadlines().len(),
        1,
        "only acme is due; beta must stay in its own branch buffer"
    );
    let first_output_batch = timeout(Duration::from_secs(1), output_subscription.recv())
        .await
        .expect("first output subscription should receive")
        .expect("output subscription should stay open");
    assert_eq!(
        row_value(
            &first_output_batch
                .runtime_row(0)
                .expect("first output should contain an Arrow row"),
            "tenant",
        ),
        Some(RuntimeValue::String("acme".to_string()))
    );
    let acme_arrived_at = domain_clock
        .snapshot()
        .expect("the fixture's clock remains installed")
        .now();
    assert_eq!(
        acme_arrived_at.duration_since(acme_admitted_at),
        Some(Duration::from_millis(500)),
        "acme flushes one cadence after its own admission"
    );
    assert_eq!(
        timeout(Duration::from_secs(1), &mut acme_completion)
            .await
            .expect("acme ack completion should resolve after output dispatch"),
        AckOutcome::Ack
    );
    assert!(
        output_subscription.recv().now_or_never().is_none(),
        "beta branch must retain its independent flush deadline"
    );
    assert!(
        beta_completion.as_mut().now_or_never().is_none(),
        "beta ACK must remain pending until the beta branch flushes"
    );
    set_logical_time(Duration::from_millis(700));
    let flushed = timeout(
        Duration::from_secs(1),
        runtime.flush_reingestor_outputs(
            context.output_flush(),
            &input.routes,
            &mut output_buffers,
            ReingestorOutputFlush::Due,
            &mut reingestor_drop,
        ),
    )
    .await
    .expect("the due-output pass should complete");
    assert_eq!(flushed, ReingestorWorkEnd::Finished);
    assert!(output_buffers.deadlines().is_empty());
    let second_output_batch = timeout(Duration::from_secs(1), output_subscription.recv())
        .await
        .expect("second output subscription should receive")
        .expect("output subscription should stay open");
    assert_eq!(
        row_value(
            &second_output_batch
                .runtime_row(0)
                .expect("second output should contain an Arrow row"),
            "tenant",
        ),
        Some(RuntimeValue::String("beta".to_string()))
    );
    let beta_arrived_at = domain_clock
        .snapshot()
        .expect("the fixture's clock remains installed")
        .now();
    assert_eq!(
        beta_arrived_at.duration_since(beta_admitted_at),
        Some(Duration::from_millis(500)),
        "beta flushes one cadence after its own admission"
    );
    assert!(beta_arrived_at > acme_arrived_at);
    assert_eq!(
        timeout(Duration::from_secs(1), &mut beta_completion)
            .await
            .expect("beta ack completion should resolve after output dispatch"),
        AckOutcome::Ack
    );

    parametrized_runtime.stop(RouteStop::Finish).await;
    owner_task
        .stop(TaskStopWait::Finish {
            report_after: Duration::from_secs(1),
        })
        .await
        .expect("relay owner should stop");
}

/// A reingestor task whose one route buffers its output on a cadence that never comes due:
/// logical time holds still, so only a force flush or a stop releases what it buffers.
struct BufferingReingestor {
    runtime: Runtime,
    domain: DomainName,
    reingestor: ReingestorName,
    schema: Arc<CompiledSchema>,
    clock_lifecycle: DomainClockLifecycle,
    shutdown_tx: watch::Sender<bool>,
    broadcast: RelayBroadcast<RelayRecordBatch>,
    /// The route's entry point, as the task hands its output to it.
    output_tx: mpsc::Sender<EntrypointInput>,
    output_rx: mpsc::Receiver<EntrypointInput>,
    output_counters: Arc<NodeQuiesceCounters>,
    task: ReingestorTask,
}

/// How a [`BufferingReingestor`] runs: on which runtime, where its route's program runs, how
/// its route flushes, how many batches its route's entry point holds, and whether each batch
/// waits for materialized state that never arrives.
struct BufferingReingestorSetup {
    runtime: Runtime,
    vm: nervix_vm::VmSettings,
    flush: FlushPolicy,
    entry_point_capacity: usize,
    /// The reingestor reads the state of a materialized relay under `REQUIRED WAIT`, and the
    /// relay never holds any, so each batch waits for it.
    required_state: bool,
}

impl Default for BufferingReingestorSetup {
    fn default() -> Self {
        Self {
            runtime: Runtime::default(),
            vm: nervix_vm::VmSettings::default(),
            flush: FlushPolicy::Each {
                interval: "10s".to_string(),
                max_batch_size: "1MiB".to_string(),
            },
            entry_point_capacity: 4,
            required_state: false,
        }
    }
}

impl BufferingReingestor {
    fn start() -> Self {
        Self::start_with(BufferingReingestorSetup::default())
    }

    fn start_with(setup: BufferingReingestorSetup) -> Self {
        use nervix_models::{DomainClockState, DomainTimeRate};

        let BufferingReingestorSetup {
            runtime,
            vm,
            flush,
            entry_point_capacity,
            required_state,
        } = setup;
        let domain = domain("default");
        let input_relay = named::<RelayName>("orders");
        let output_relay = named::<RelayName>("tenant_orders");
        let state_relay = named::<RelayName>("profiles");
        let reingestor = named::<ReingestorName>("tenant_partition");
        let schema = test_schema(&[
            ("tenant", ParseAsType::String),
            ("user_id", ParseAsType::U32),
        ]);
        let mut routing_snapshot = DomainRoutingSnapshot {
            relay_schemas: [
                (input_relay.clone(), schema.clone()),
                (output_relay.clone(), schema.clone()),
            ]
            .into_iter()
            .collect(),
            relay_parametrizations: [
                (
                    input_relay.clone(),
                    ResolvedParametrization::unparametrized(),
                ),
                (
                    output_relay.clone(),
                    ResolvedParametrization::unparametrized(),
                ),
            ]
            .into_iter()
            .collect(),
            ..DomainRoutingSnapshot::default()
        };
        if required_state {
            // The domain declares the relay materialized, and nothing ever publishes its state.
            let state_schema = test_schema(&[("status", ParseAsType::String)]);
            routing_snapshot.materialized_stream_specs.insert(
                state_relay.clone(),
                RuntimeMaterializedRelaySpec::new(
                    state_schema.arrow_schema(),
                    VmSchemaSensitivity::default(),
                    ResolvedParametrization::unparametrized(),
                ),
            );
        }
        // Actual UTC stays before the mapping's origin, so logical time holds still: the
        // route's 10s cadence never comes due.
        let clock_lifecycle = DomainClockLifecycle::new(domain.clone());
        clock_lifecycle.install_paced(
            0,
            DomainClockState::new(
                Timestamp::from_unix_nanos(i64::MAX),
                Timestamp::from_unix_nanos(0),
                DomainTimeRate::ONE,
            ),
        );
        let (execution_shutdown, _) = watch::channel(false);
        runtime.install_domain_execution(
            &domain,
            DomainExecution {
                mqtt_ingestor_clients: HashMap::default(),
                revision: test_execution_revision(&domain, Vec::new()),
                start_version: 0,
                domain_clock: clock_lifecycle
                    .bind()
                    .expect("the fixture installs its controlled domain clock"),
                shutdown: execution_shutdown,
                routing: runtime.stage_domain_routing(&domain, routing_snapshot),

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
        if required_state {
            // The relay's state has its place on this node, so a read finds it absent rather than
            // unplaced.
            publish_state_identity(
                &runtime,
                &domain,
                ModelKind::Relay,
                ModelName::from(&state_relay),
            );
        }
        let (shutdown_tx, _) = watch::channel(false);
        let broadcast = RelayBroadcast::with_capacity(nonzero_capacity(4));
        let fan_in = RelayRuntimeFanIn::new(broadcast.new_receiver());
        let (output_tx, output_rx) = mpsc::channel(entry_point_capacity);
        let plan = EntrypointTestDomain {
            relays: &["orders", "tenant_orders"],
            fields: &[
                ("tenant", ParseAsType::String),
                ("user_id", ParseAsType::U32),
            ],
            branch_fields: &[],
        }
        .plan_reingestor(
            &domain,
            CreateReingestor {
                labels: Default::default(),
                name: reingestor.clone(),
                from: ProcessorInputs::single(input_relay.clone()),
                output_routes: with_inherit_all(ProcessorOutputs::single(output_relay.clone()))
                    .with_flush_policy(flush)
                    .with_parametrization(RouteParametrization::Unparametrized),
                mode: AckMode::Attached,
                filter_where: None,
                materialized_state: Vec::new(),
            },
        );
        let routing = runtime
            .domain_routing(&domain)
            .expect("the test domain routing is installed")
            .load_full();
        let mut input = ExecutionBuildDeps::from_routing(&domain, &routing, vm)
            .bind_reingestor_input(
                &plan,
                &plan.inputs[0],
                nervix_models::DataPlaneSettings::default().immediate_flush_minimum(),
            )
            .expect("the planned reingestor input binds");
        if required_state {
            // The routes read none of the state: the dependency alone holds each batch.
            input.materialized_state = vec![nervix_models::MaterializedStateDependency {
                relay: state_relay.clone(),
                policy: MaterializedStatePolicy::RequiredWait,
            }];
        }
        let output_counters = runtime
            .node_quiesce_counters(&domain, NodeRef::new(ModelKind::Reingestor, &reingestor));
        let task = runtime.spawn_reingestor_task(
            &domain,
            &shutdown_tx,
            [(output_relay.clone(), output_tx.clone())]
                .into_iter()
                .collect(),
            input,
            fan_in,
        );
        Self {
            runtime,
            domain,
            reingestor,
            schema,
            clock_lifecycle,
            shutdown_tx,
            broadcast,
            output_tx,
            output_rx,
            output_counters,
            task,
        }
    }

    fn input_batch(&self, user_id: u32, acks: AckSet) -> RelayRecordBatch {
        RelayRecordBatch::single(
            self.schema.clone(),
            None,
            test_runtime_row([
                (
                    "tenant".to_string(),
                    RuntimeValue::String("acme".to_string()),
                ),
                ("user_id".to_string(), RuntimeValue::U32(user_id)),
            ]),
            acks,
        )
        .expect("input batch should build")
    }

    /// Delivers one input row for `user_id` and returns its acknowledgement's completion.
    async fn deliver(&self, user_id: u32) -> AckCompletion {
        let (acks, completion) = AckSet::root();
        self.broadcast
            .broadcast(self.input_batch(user_id, acks.attached()))
            .await
            .expect("input should broadcast");
        acks.ack_success();
        completion
    }

    /// Delivers one input batch with a row for each of `user_ids`, whose messages are shares
    /// of one source acknowledgement, and returns that acknowledgement's completion.
    async fn deliver_rows(&self, user_ids: &[u32]) -> AckCompletion {
        let (acks, completion) = AckSet::root();
        let mut shares = Vec::with_capacity(user_ids.len());
        acks.attached().split_into(user_ids.len(), &mut shares);
        let mut messages = Vec::with_capacity(user_ids.len());
        for (user_id, share) in user_ids.iter().zip(shares) {
            messages.push(RelayMessage {
                key: None,
                record: test_runtime_row([
                    (
                        "tenant".to_string(),
                        RuntimeValue::String("acme".to_string()),
                    ),
                    ("user_id".to_string(), RuntimeValue::U32(*user_id)),
                ]),
                acks: share,
            });
        }
        let batch = RelayRecordBatch::from_messages(self.schema.clone(), messages)
            .expect("the input rows match the fixture schema");
        self.broadcast
            .broadcast(batch)
            .await
            .expect("input should broadcast");
        acks.ack_success();
        completion
    }

    /// The reingestor, as the drop that destroys it names it.
    fn node(&self) -> NodeRef {
        NodeRef::new(ModelKind::Reingestor, &self.reingestor)
    }
}

/// Drops `task`, the task of the reingestor `node` in `domain`, as a `DROP` does, within the test
/// deadline, and answers what the task released as done. The drop returns only once the task has
/// ended, and the task ends without a panic.
async fn drop_reingestor_task(
    runtime: &Runtime,
    domain: &DomainName,
    node: &NodeRef,
    task: ReingestorTask,
) -> entity_drop::DiscardedWorkCounts {
    let dropped = task.into_task();
    let (outcome, ended) = oneshot::channel();
    // The drop waits for this watcher, which ends exactly when the dropped task does and tells how
    // that task ended.
    let watcher = ReingestorTask::standing_for(nervix_primitives::task::spawn(async move {
        let joined = dropped.await;
        outcome
            .send(joined.is_ok())
            .means_peer_left("the test stopped waiting for the dropped task");
    }));
    let released = timeout(
        Duration::from_secs(10),
        runtime.discard_reingestor_tasks(domain, node, vec![watcher], runtime.graceful_task_stop()),
    )
    .await
    .expect("the drop's coordinator returns once the dropped task ended, within its test deadline");
    let ended_cleanly = ended
        .await
        .expect("the watcher tells how the dropped task ended before the watcher ends");
    assert!(ended_cleanly, "the dropped task does not panic");
    released
}

/// A drop of a reingestor whose batch waits for a data worker on a full class is answered at
/// once, while the class stays full: the drop ends the batch's wait and releases each of its
/// messages as done once, and nothing of the batch reaches its route, even after the class
/// frees.
#[nervix_primitives::test]
async fn a_drop_ends_a_batch_waiting_for_a_data_worker_and_releases_each_message_once() {
    let executor = single_worker_executor();
    let reingestor = BufferingReingestor::start_with(BufferingReingestorSetup {
        runtime: Runtime::with_environment(
            RuntimeEnvironment::transient(executor.clone()),
            RuntimeSettings::default(),
        )
        .assured("the test executor is valid"),
        vm: offloaded_vm_settings(),
        flush: FlushPolicy::Immediate,
        ..BufferingReingestorSetup::default()
    });
    let filled = FilledCpuPlace::fill(&executor, nervix_execution::CpuClass::Data).await;
    let completion = reingestor.deliver_rows(&[1, 2, 3]).await;
    // The filler's queued job and the route program's.
    wait_until_data_jobs_wait(&executor, 2).await;

    let node = reingestor.node();
    let released = drop_reingestor_task(
        &reingestor.runtime,
        &reingestor.domain,
        &node,
        reingestor.task,
    )
    .await;
    let mut expected = entity_drop::DiscardedWorkCounts::default();
    expected.add(DiscardedWorkKind::UnprocessedMessages, 3);
    assert_eq!(
        released, expected,
        "the task answers the drop with the waiting batch's three messages, each once, while the \
         class stays full"
    );
    assert_eq!(
        timeout(Duration::from_secs(10), completion.wait())
            .await
            .expect("the released batch resolves its source at once"),
        AckOutcome::Ack,
        "the source hears its messages done"
    );
    let BufferingReingestor { mut output_rx, .. } = reingestor;
    filled.release().await;
    assert!(
        output_rx.try_recv().is_err(),
        "nothing of the dropped batch reaches its route"
    );
    assert_eq!(
        executor.snapshot().data_cpu.waiting,
        0,
        "the dropped batch gave up its place in line"
    );
}

/// A drop of a reingestor whose batch waits under `REQUIRED WAIT` for materialized state that never
/// arrives is answered at once: the drop ends the wait and releases each of the batch's messages
/// as done once, and nothing of the batch reaches its route.
#[nervix_primitives::test]
async fn a_drop_ends_a_batch_waiting_for_required_state_and_releases_each_message_once() {
    let reingestor = BufferingReingestor::start_with(BufferingReingestorSetup {
        flush: FlushPolicy::Immediate,
        required_state: true,
        ..BufferingReingestorSetup::default()
    });
    let completion = reingestor.deliver_rows(&[1, 2, 3]).await;
    timeout(Duration::from_secs(10), async {
        while reingestor.output_counters.parked_work() == 0 {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::task::yield_now().await;
        }
    })
    .await
    .expect("the batch parks on its required state within its test deadline");

    let node = reingestor.node();
    let released = drop_reingestor_task(
        &reingestor.runtime,
        &reingestor.domain,
        &node,
        reingestor.task,
    )
    .await;
    let mut expected = entity_drop::DiscardedWorkCounts::default();
    expected.add(DiscardedWorkKind::UnprocessedMessages, 3);
    assert_eq!(
        released, expected,
        "the task answers the drop with the waiting batch's three messages, each once, while the \
         state stays absent"
    );
    assert_eq!(
        timeout(Duration::from_secs(10), completion.wait())
            .await
            .expect("the released batch resolves its source at once"),
        AckOutcome::Ack,
        "the source hears its messages done"
    );
    let BufferingReingestor {
        mut output_rx,
        output_counters,
        ..
    } = reingestor;
    assert!(
        output_rx.try_recv().is_err(),
        "nothing of the dropped batch reaches its route"
    );
    assert_eq!(
        output_counters.parked_work(),
        0,
        "the dropped batch no longer waits on the state"
    );
}

/// A drop of a reingestor whose force flush waits for room in its route's full entry point is
/// answered at once: the flush's batch is released as done and counted once, and the entry
/// point receives nothing more.
#[nervix_primitives::test]
async fn a_drop_ends_a_flush_waiting_for_room_in_the_entry_point_and_releases_its_batch_once() {
    let reingestor = BufferingReingestor::start_with(BufferingReingestorSetup {
        entry_point_capacity: 1,
        ..BufferingReingestorSetup::default()
    });
    // A batch nobody takes holds the entry point's one place.
    reingestor
        .output_tx
        .try_send(reingestor.input_batch(0, AckSet::empty()))
        .expect("the empty entry point takes one batch");
    let completion = reingestor.deliver(1).await;
    wait_until_one_output_is_buffered(&reingestor.clock_lifecycle, &reingestor.output_counters)
        .await;
    reingestor.runtime.force_flush_domain(&reingestor.domain);
    // The task stops waiting for its flush deadline to flush, and waits for room instead.
    timeout(Duration::from_secs(10), async {
        while reingestor.clock_lifecycle.notification_receivers() != 0 {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::task::yield_now().await;
        }
    })
    .await
    .expect("the force flush starts within its test deadline");

    let node = reingestor.node();
    let released = drop_reingestor_task(
        &reingestor.runtime,
        &reingestor.domain,
        &node,
        reingestor.task,
    )
    .await;
    let mut expected = entity_drop::DiscardedWorkCounts::default();
    expected.add(DiscardedWorkKind::UnprocessedMessages, 1);
    assert_eq!(
        released, expected,
        "the task answers the drop with the flushed message, once, while the entry point stays \
         full"
    );
    assert_eq!(
        timeout(Duration::from_secs(10), completion.wait())
            .await
            .expect("the released batch resolves its source at once"),
        AckOutcome::Ack,
        "the source hears its message done"
    );
    let BufferingReingestor { mut output_rx, .. } = reingestor;
    let blocking = output_rx
        .try_recv()
        .expect("the batch that filled the entry point stays");
    assert_eq!(user_ids(&blocking), vec![RuntimeValue::U32(0)]);
    assert!(
        output_rx.try_recv().is_err(),
        "the dropped flush sends nothing"
    );
}

/// The user ids of `batch`, in row order.
fn user_ids(batch: &RelayRecordBatch) -> Vec<RuntimeValue> {
    let mut ids = Vec::new();
    for index in 0..batch.record_batch().num_rows() {
        let row = batch
            .runtime_row(index)
            .expect("an output batch row is an Arrow row");
        ids.push(row_value(&row, "user_id").expect("every output row carries its user id"));
    }
    ids
}

#[nervix_primitives::test]
async fn reingestor_force_and_shutdown_flush_buffered_routes() {
    use futures_util::FutureExt as _;

    let BufferingReingestor {
        runtime,
        domain,
        schema,
        clock_lifecycle,
        shutdown_tx,
        broadcast,
        mut output_rx,
        output_counters,
        task,
        ..
    } = BufferingReingestor::start();
    let input_batch = |user_id, acks| {
        RelayRecordBatch::single(
            schema.clone(),
            None,
            test_runtime_row([
                (
                    "tenant".to_string(),
                    RuntimeValue::String("acme".to_string()),
                ),
                ("user_id".to_string(), RuntimeValue::U32(user_id)),
            ]),
            acks,
        )
        .expect("input batch should build")
    };

    let (first_acks, first_completion) = AckSet::root();
    let mut first_completion = Box::pin(first_completion.wait());
    broadcast
        .broadcast(input_batch(1, first_acks.attached()))
        .await
        .expect("first input should broadcast");
    first_acks.ack_success();
    wait_until_one_output_is_buffered(&clock_lifecycle, &output_counters).await;
    assert!(
        output_rx.recv().now_or_never().is_none(),
        "long-cadence reingestor output must remain buffered"
    );
    assert!(
        first_completion.as_mut().now_or_never().is_none(),
        "force-flush input ACK must remain pending with buffered output"
    );

    runtime.force_flush_domain(&domain);
    let forced = timeout(Duration::from_secs(10), output_rx.recv())
        .await
        .expect("force flush should publish buffered output")
        .expect("reingestor output should remain open");
    let forced_row = forced
        .runtime_row(0)
        .expect("forced output should contain an Arrow row");
    assert_eq!(
        row_value(&forced_row, "tenant"),
        Some(RuntimeValue::String("acme".to_string()))
    );
    assert_eq!(
        row_value(&forced_row, "user_id"),
        Some(RuntimeValue::U32(1))
    );
    assert!(
        first_completion.as_mut().now_or_never().is_none(),
        "the input ACK must wait for the forced output's own acknowledgement"
    );
    forced.ack_success();
    assert_eq!(
        timeout(Duration::from_secs(10), &mut first_completion)
            .await
            .expect("force-flushed ACK should resolve"),
        AckOutcome::Ack
    );
    timeout(Duration::from_secs(10), async {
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
    .expect("force-flush generation should complete after output publication");
    assert_eq!(
        output_counters.admitted_work(),
        0,
        "the force flush must release everything the reingestor buffered"
    );
    assert_eq!(
        clock_lifecycle.notification_receivers(),
        0,
        "with nothing buffered the reingestor must wait for no flush deadline"
    );

    let (second_acks, second_completion) = AckSet::root();
    let mut second_completion = Box::pin(second_completion.wait());
    broadcast
        .broadcast(input_batch(2, second_acks.attached()))
        .await
        .expect("second input should broadcast");
    second_acks.ack_success();
    wait_until_one_output_is_buffered(&clock_lifecycle, &output_counters).await;
    assert!(
        output_rx.recv().now_or_never().is_none(),
        "shutdown output must remain buffered until the reingestor stops"
    );
    assert!(
        second_completion.as_mut().now_or_never().is_none(),
        "shutdown input ACK must remain pending while its output is buffered"
    );
    shutdown_tx
        .send(true)
        .expect("reingestor shutdown receiver should remain open");
    timeout(Duration::from_secs(10), task.into_task())
        .await
        .expect("reingestor should stop after draining input")
        .expect("reingestor task should not panic");
    let stopped = timeout(Duration::from_secs(10), output_rx.recv())
        .await
        .expect("shutdown should publish buffered output")
        .expect("reingestor output should remain open");
    let stopped_row = stopped
        .runtime_row(0)
        .expect("shutdown output should contain an Arrow row");
    assert_eq!(
        row_value(&stopped_row, "tenant"),
        Some(RuntimeValue::String("acme".to_string()))
    );
    assert_eq!(
        row_value(&stopped_row, "user_id"),
        Some(RuntimeValue::U32(2))
    );
    assert!(
        second_completion.as_mut().now_or_never().is_none(),
        "the input ACK must wait for the shutdown output's own acknowledgement"
    );
    stopped.ack_success();
    assert_eq!(
        timeout(Duration::from_secs(10), &mut second_completion)
            .await
            .expect("shutdown-flushed ACK should resolve"),
        AckOutcome::Ack
    );
    assert_eq!(
        output_counters.admitted_work(),
        0,
        "reingestor output gauge must be cleared when the task exits"
    );
}

/// Waits until the reingestor holds one admitted output batch and waits for that batch's flush
/// deadline. Its loop waits on the logical clock only after a processed input entered an output
/// buffer, so the clock's one waiter shows the reingestor finished producing that output, which
/// a window of silence cannot show.
async fn wait_until_one_output_is_buffered(
    clock: &DomainClockLifecycle,
    counters: &NodeQuiesceCounters,
) {
    timeout(Duration::from_secs(10), async {
        while clock.notification_receivers() != 1 {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::task::yield_now().await;
        }
    })
    .await
    .expect("the reingestor buffers its output and waits for that output's flush deadline");
    assert_eq!(
        counters.admitted_work(),
        1,
        "the reingestor must hold exactly the buffered output batch"
    );
}

/// A reingestor task stopped on its own, as a swap stops the reingestor it replaces, drains
/// the input it already received and flushes everything its route buffered before it ends,
/// while its domain keeps running.
#[nervix_primitives::test]
async fn a_reingestor_task_stopped_on_its_own_drains_its_input_and_flushes_its_output() {
    let reingestor = BufferingReingestor::start();
    let first = reingestor.deliver(1).await;
    wait_until_one_output_is_buffered(&reingestor.clock_lifecycle, &reingestor.output_counters)
        .await;
    let second = reingestor.deliver(2).await;

    let BufferingReingestor {
        shutdown_tx,
        mut output_rx,
        output_counters,
        task,
        ..
    } = reingestor;
    timeout(Duration::from_secs(10), task.stop())
        .await
        .expect("the task ends once it drained its input and flushed its output");

    assert!(
        !*shutdown_tx.borrow(),
        "the task stopped on its own, while its domain keeps running"
    );
    let mut delivered = Vec::new();
    while delivered.len() < 2 {
        let output = timeout(Duration::from_secs(10), output_rx.recv())
            .await
            .expect("the stop publishes every buffered and drained row")
            .expect("the route stays open");
        delivered.extend(user_ids(&output));
        output.ack_success();
    }
    assert_eq!(
        delivered,
        vec![RuntimeValue::U32(1), RuntimeValue::U32(2)],
        "the row it had buffered and the row it had received but not taken both leave, once"
    );
    for completion in [first, second] {
        assert_eq!(
            timeout(Duration::from_secs(10), completion.wait())
                .await
                .expect("each input acknowledges once its output is acknowledged"),
            AckOutcome::Ack
        );
    }
    assert_eq!(
        output_counters.admitted_work(),
        0,
        "nothing stays buffered once the task ended"
    );
}

/// A reingestor route whose relay has no parametrized entrypoint on this node fails the input that
/// built its output, as one internal error naming the relay.
#[nervix_primitives::test]
async fn reingestor_output_without_an_entrypoint_fails_its_input_as_an_internal_error() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let input_relay = named::<RelayName>("orders");
    let output_relay = named::<RelayName>("tenant_orders");
    let schema = test_schema(&[
        ("tenant", ParseAsType::String),
        ("user_id", ParseAsType::U32),
    ]);
    let (execution_shutdown, _) = watch::channel(false);
    runtime.install_domain_execution(
        &domain,
        DomainExecution {
            mqtt_ingestor_clients: HashMap::default(),
            revision: test_execution_revision(&domain, Vec::new()),
            start_version: 0,
            domain_clock: test_domain_clock(&domain),
            shutdown: execution_shutdown,
            routing: runtime.stage_domain_routing(
                &domain,
                DomainRoutingSnapshot {
                    relay_schemas: [
                        (input_relay.clone(), schema.clone()),
                        (output_relay.clone(), schema.clone()),
                    ]
                    .into_iter()
                    .collect(),
                    relay_parametrizations: [
                        (
                            input_relay.clone(),
                            ResolvedParametrization::unparametrized(),
                        ),
                        (
                            output_relay.clone(),
                            ResolvedParametrization::unparametrized(),
                        ),
                    ]
                    .into_iter()
                    .collect(),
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
    let (shutdown_tx, _) = watch::channel(false);
    let broadcast = RelayBroadcast::with_capacity(nonzero_capacity(4));
    let fan_in = RelayRuntimeFanIn::new(broadcast.new_receiver());
    let plan = EntrypointTestDomain {
        relays: &["orders", "tenant_orders"],
        fields: &[
            ("tenant", ParseAsType::String),
            ("user_id", ParseAsType::U32),
        ],
        branch_fields: &[],
    }
    .plan_reingestor(
        &domain,
        CreateReingestor {
            labels: Default::default(),
            name: named("tenant_partition"),
            from: ProcessorInputs::single(input_relay.clone()),
            output_routes: with_inherit_all(ProcessorOutputs::single(output_relay.clone()))
                .with_flush_policy(FlushPolicy::Immediate)
                .with_parametrization(RouteParametrization::Unparametrized),
            mode: AckMode::Attached,
            filter_where: None,
            materialized_state: Vec::new(),
        },
    );
    let routing = runtime
        .domain_routing(&domain)
        .expect("the test domain routing is installed")
        .load_full();
    let input =
        ExecutionBuildDeps::from_routing(&domain, &routing, nervix_vm::VmSettings::default())
            .bind_reingestor_input(
                &plan,
                &plan.inputs[0],
                nervix_models::DataPlaneSettings::default().immediate_flush_minimum(),
            )
            .expect("the planned reingestor input binds");
    let mut events = runtime.subscribe_events();
    // No parametrized entrypoint is installed for the route's relay on this node.
    let task =
        runtime.spawn_reingestor_task(&domain, &shutdown_tx, HashMap::default(), input, fan_in);
    let (acks, completion) = AckSet::root();
    let batch = RelayRecordBatch::single(
        schema,
        None,
        test_runtime_row([
            (
                "tenant".to_string(),
                RuntimeValue::String("acme".to_string()),
            ),
            ("user_id".to_string(), RuntimeValue::U32(1)),
        ]),
        acks.attached(),
    )
    .expect("input batch should build");
    broadcast
        .broadcast(batch)
        .await
        .expect("the input should broadcast");
    acks.ack_success();

    let RuntimeEvent::Error(message) = timeout(Duration::from_secs(10), events.recv())
        .await
        .expect("the reingestor reports the failure within its test deadline")
        .expect("the runtime keeps publishing its events");
    let expected = "reingestor 'tenant_partition' internal error in domain 'default': relay \
                    'tenant_orders' has no parametrized entrypoint on this node";
    assert_eq!(message.message, expected);
    assert_eq!(
        timeout(Duration::from_secs(10), completion.wait())
            .await
            .expect("the failed input's acknowledgements resolve"),
        AckOutcome::NoAck(expected.to_string())
    );
    shutdown_tx
        .send(true)
        .expect("reingestor shutdown receiver should remain open");
    timeout(Duration::from_secs(10), task.into_task())
        .await
        .expect("reingestor should stop after its shutdown")
        .expect("reingestor task should not panic");
}

#[cfg(feature = "shuttle")]
mod drop_shuttle {
    use nervix_model_harness::shuttle::{check_pct, check_random};

    use super::*;

    const PCT_DEPTH: usize = 3;
    const PCT_ITERATIONS: usize = 1_000;
    const RANDOM_ITERATIONS: usize = 1_000;

    /// The production reingestor task, its batch held behind a full data class, while its
    /// drop and the release of the class race the batch from its relay to its route.
    ///
    /// Whatever the order, the drop is answered, and each message of the batch is accounted
    /// for exactly once: it reaches the route, or the drop releases it as done and counts it,
    /// never both and never neither. So the source hears every message done, and the class
    /// keeps no job waiting for a worker.
    #[test]
    fn shuttle_a_drop_racing_a_batch_waiting_for_a_data_worker_accounts_for_each_message_once() {
        // The task's fair `select!` polling requests modeled random data, which a depth-first
        // search refuses, so random and PCT schedules explore the race.
        check_random(
            a_drop_racing_a_batch_waiting_for_a_data_worker,
            RANDOM_ITERATIONS,
        );
        check_pct(
            a_drop_racing_a_batch_waiting_for_a_data_worker,
            PCT_ITERATIONS,
            PCT_DEPTH,
        );
    }

    fn a_drop_racing_a_batch_waiting_for_a_data_worker() {
        shuttle::future::block_on(async {
            let executor = single_worker_executor();
            let filled = FilledCpuPlace::fill(&executor, nervix_execution::CpuClass::Data).await;
            let reingestor = BufferingReingestor::start_with(BufferingReingestorSetup {
                runtime: Runtime::with_environment(
                    RuntimeEnvironment::transient(executor.clone()),
                    RuntimeSettings::default(),
                )
                .assured("the test executor is valid"),
                vm: offloaded_vm_settings(),
                flush: FlushPolicy::Immediate,
                ..BufferingReingestorSetup::default()
            });
            let completion = reingestor.deliver_rows(&[1, 2]).await;

            // The drop's own signal, as its coordinator raises it, so no timer of the
            // coordinator stands in for the task's answer.
            let key = DomainNodeRef::new(reingestor.domain.clone(), reingestor.node());
            let (_, signal) = reingestor
                .runtime
                .inner
                .reingestor_discards
                .remove(&key)
                .assured("the started task subscribed to its reingestor's drop signal");
            let (answer, mut answers) = mpsc::channel(1);
            let dropping = nervix_primitives::task::spawn(async move {
                signal.send_replace(Some(answer));
                let released = answers
                    .recv()
                    .await
                    .assured("the dropped task answers before it ends");
                drop(signal);
                released
            });
            let releasing = nervix_primitives::task::spawn(filled.release());

            let released = dropping.await.assured("the drop's requester ends");
            releasing.await.assured("the full class is released");
            let BufferingReingestor {
                mut output_rx,
                task,
                ..
            } = reingestor;
            task.into_task()
                .await
                .assured("the dropped task ends without a panic");

            let mut delivered: u64 = 0;
            while let Ok(output) = output_rx.try_recv() {
                delivered = delivered
                    .checked_add(output.message_count())
                    .assured("the fixture delivers two messages");
                output.ack_success();
            }
            let undelivered = 2_u64
                .checked_sub(delivered)
                .assured("the route receives at most the two messages the fixture sent");
            let mut expected = entity_drop::DiscardedWorkCounts::default();
            expected.add(DiscardedWorkKind::UnprocessedMessages, undelivered);
            assert_eq!(
                released, expected,
                "each message reaches the route or is released by the drop, once"
            );
            assert_eq!(
                completion.wait().await,
                AckOutcome::Ack,
                "the source hears every message done"
            );
            assert_eq!(executor.snapshot().data_cpu.waiting, 0);
        });
    }
}
