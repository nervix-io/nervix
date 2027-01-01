//! Failures of applying a schedule to this node's runtime.
//!
//! Layer: test harness.
//!
//! - **Owns.** Focused tests that a failed step of a schedule swap, reassignment or processor plan
//!   binding names the step and the node it concerns beneath the domain whose execution it was
//!   building.
//! - **Depends on.** The production schedule application path and the runtime's test fixtures.
//! - **Must not know.** Production control-plane orchestration or external connector behavior.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::collections::BTreeMap;

use nervix_models::{
    AckMode, ClusterNodeName, CodecWireFormat, CommandExecutionReference, CreateClientZeroMq,
    CreateCodec, CreateDeduplicator, CreateEmitter, CreateGenerator, CreateReingestor, CreateRelay,
    CreateSchema, EmitterBody, EmitterEntity, ErrorArms, FlushPolicy, MaterializedRelayState,
    ModelKind, ModelName, NodeParametrization, NodeRef, NodeSchedule, ParseAsType, ProcessorInputs,
    ProcessorOutput, ProcessorOutputs, RelayParametrization, RetryPolicy, RouteConstruction,
    RouteParametrization, ScheduledDomain, SchemaField, SchemaName, WasmStateReset,
    WasmStateResetReason, WasmStateResetScope, ZeroMqEmitter, ZeroMqPushEmitter,
};
use nervix_primitives::{
    sync::{mpsc, watch},
    task::spawn,
};
use nonzero_ext::nonzero;

use super::{
    entity_swap::{DeferredSwapWork, EntitySwapContext},
    entity_swap_restore::EntitySwapJournal,
    relay_readers::KeptReaders,
    *,
};

/// One deduplicator between two unparametrized relays of one schema.
fn deduplicating_revision(domain: &DomainName) -> Arc<ExecutionRevision> {
    let event_schema = named::<SchemaName>("event");
    let schedule = ScheduledDomain::new(
        domain.clone(),
        vec![
            scheduled_model(nervix_models::Model::Schema(CreateSchema {
                labels: Default::default(),
                name: event_schema.clone(),
                fields: vec![SchemaField {
                    name: named("event_id"),
                    ty: ParseAsType::I64,
                    optional: false,
                    sensitive: false,
                }],
            })),
            scheduled_model(nervix_models::Model::Relay(CreateRelay {
                labels: Default::default(),
                memory_request: None,
                name: named("events"),
                schema: event_schema.clone(),
                buffer: nonzero!(2usize),
                parametrization: RelayParametrization::unparametrized(),
                materialized_state: None,
            })),
            scheduled_model(nervix_models::Model::Relay(CreateRelay {
                labels: Default::default(),
                memory_request: None,
                name: named("unique_events"),
                schema: event_schema.clone(),
                buffer: nonzero!(2usize),
                parametrization: RelayParametrization::unparametrized(),
                materialized_state: None,
            })),
            scheduled_model(nervix_models::Model::Deduplicator(CreateDeduplicator {
                labels: Default::default(),
                memory_request: None,
                name: named("deduplicate_events"),
                from: ProcessorInputs::single(named("events")),
                output_routes: with_inherit_all(ProcessorOutputs::single(named("unique_events")))
                    .with_flush_policy(FlushPolicy::Each {
                        interval: "100ms".to_string(),
                        max_batch_size: "1MiB".to_string(),
                    }),
                parametrized_by: NodeParametrization::unparametrized(),
                deduplicate_on: test_key_declaration(event_schema.as_str(), "INHERIT ALL"),
                max_time: "10m".to_string(),
                mode: AckMode::Attached,
                filter_where: None,
                materialized_state: Vec::new(),
                error_arms: nervix_models::ErrorArms::NONE,
            })),
        ],
        Vec::new(),
    );
    ExecutionRevision::from_scheduled(&schedule)
        .assured("the deduplicating fixture schedules a complete domain revision")
}

/// A schedule change that swaps `entity` and nothing else.
fn swap_of(entity: NodeRef) -> EntitySwapExecution {
    EntitySwapExecution {
        entities: vec![entity],
        reassignments: Vec::new(),
        dynamic_updates: Vec::new(),
        state_purges: BTreeMap::new(),
        gate_relays: Vec::new(),
        forced_recovery_relays: Vec::new(),
        stop_order: crate::registry::SwapStopOrder::default(),
        state_left_behind: crate::registry::StateLeftBehind::default(),
    }
}

/// The whole chain of a failed build of `domain`'s execution whose failed step reads `step`.
/// The revision the test execution of `domain` has installed.
fn installed_revision(runtime: &Runtime, domain: &DomainName) -> Arc<ExecutionRevision> {
    runtime
        .inner
        .executions
        .get(domain)
        .assured("the test installed the domain's execution")
        .revision
        .clone()
}

fn failed_build(domain: &DomainName, step: &str) -> String {
    format!("failed to build domain execution for '{domain}': {step}")
}

#[nervix_primitives::test]
async fn a_swap_names_the_node_its_desired_revision_does_not_plan() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let revision = test_execution_revision(&domain, Vec::new());
    let kinds = [
        ModelKind::WasmProcessor,
        ModelKind::Relay,
        ModelKind::Ingestor,
        ModelKind::Emitter,
        ModelKind::Reingestor,
        ModelKind::Generator,
        ModelKind::Deduplicator,
    ];
    for kind in kinds {
        nervix_primitives::task::consume_budget().await;
        let entity = NodeRef::new(kind, named::<ModelName>("absent"));
        let error = runtime
            .swap_scheduled_nodes(&domain, revision.clone(), &swap_of(entity))
            .await
            .expect_err("a swap of a node its revision does not plan must fail");
        let step = format!(
            "the desired execution revision has no plan for {} 'absent'",
            kind.as_str()
        );
        assert_eq!(format!("{error:#}"), failed_build(&domain, &step));
    }
}

#[nervix_primitives::test]
async fn a_swap_names_the_step_that_found_no_installed_execution() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let revision = deduplicating_revision(&domain);

    let relay = NodeRef::new(ModelKind::Relay, named::<ModelName>("events"));
    let transition = runtime
        .swap_scheduled_nodes(&domain, revision.clone(), &swap_of(relay))
        .await
        .expect_err("a relay transition needs the installed execution");
    assert_eq!(
        format!("{transition:#}"),
        failed_build(
            &domain,
            "the domain execution is not installed while transitioning a relay"
        )
    );

    let processor = NodeRef::new(
        ModelKind::Deduplicator,
        named::<ModelName>("deduplicate_events"),
    );
    let swap = runtime
        .swap_scheduled_nodes(&domain, revision, &swap_of(processor))
        .await
        .expect_err("a processor swap needs the installed execution");
    assert_eq!(
        format!("{swap:#}"),
        failed_build(
            &domain,
            "the domain execution is not installed while swapping a processor"
        )
    );
}

#[nervix_primitives::test]
async fn a_relay_transition_names_the_part_of_the_relay_this_node_lacks() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let revision = deduplicating_revision(&domain);
    let relay = NodeRef::new(ModelKind::Relay, named::<ModelName>("events"));

    install_test_domain_execution(
        &runtime,
        &domain,
        Vec::new(),
        DomainRoutingSnapshot::default(),
    );
    let schemaless = runtime
        .swap_scheduled_nodes(&domain, revision.clone(), &swap_of(relay.clone()))
        .await
        .expect_err("a relay without a schema on this node cannot transition");
    assert_eq!(
        format!("{schemaless:#}"),
        failed_build(&domain, "relay 'events' has no schema on this node")
    );

    let mut routing = DomainRoutingSnapshot::default();
    routing.relay_schemas.insert(
        named("events"),
        test_schema(&[("event_id", ParseAsType::I64)]),
    );
    install_test_domain_execution(&runtime, &domain, Vec::new(), routing);
    let unbounded = runtime
        .swap_scheduled_nodes(&domain, revision, &swap_of(relay))
        .await
        .expect_err("a relay without a runtime boundary on this node cannot transition");
    assert_eq!(
        format!("{unbounded:#}"),
        failed_build(
            &domain,
            "relay 'events' has no runtime boundary on this node"
        )
    );
}

#[nervix_primitives::test]
async fn a_processor_swap_names_the_processor_the_installed_revision_does_not_plan() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_test_domain_execution(
        &runtime,
        &domain,
        Vec::new(),
        DomainRoutingSnapshot::default(),
    );
    let processor = NodeRef::new(
        ModelKind::Deduplicator,
        named::<ModelName>("deduplicate_events"),
    );

    let error = runtime
        .swap_scheduled_nodes(
            &domain,
            deduplicating_revision(&domain),
            &swap_of(processor),
        )
        .await
        .expect_err("a processor the installed revision never planned has nothing to replace");
    assert_eq!(
        format!("{error:#}"),
        failed_build(
            &domain,
            "the installed execution revision has no plan for deduplicator 'deduplicate_events'"
        )
    );
}

#[nervix_primitives::test]
async fn a_reassignment_names_the_execution_or_the_node_it_cannot_find() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let local =
        ClusterNodeName::parse("node-1").assured("the test node is an identifier-shaped literal");
    let revision = test_execution_revision(&domain, Vec::new());
    let absent = NodeRef::new(ModelKind::Deduplicator, named::<ModelName>("absent"));
    let context = EntitySwapContext {
        domain: &domain,
        revision: &revision,
        installed: None,
        local_node_id: Some(&local),
    };

    let uninstalled = runtime
        .rebind_reassigned_nodes(
            context,
            std::slice::from_ref(&absent),
            &std::collections::BTreeSet::new(),
            &mut EntitySwapJournal::new(None, KeptReaders::default()),
            &mut DeferredSwapWork::default(),
        )
        .await
        .expect_err("a reassignment needs the installed execution");
    assert_eq!(
        format!("{uninstalled:#}"),
        failed_build(
            &domain,
            "the domain execution is not installed while reassigning scheduled nodes"
        )
    );

    install_test_domain_execution(
        &runtime,
        &domain,
        Vec::new(),
        DomainRoutingSnapshot::default(),
    );
    let unplanned = runtime
        .rebind_reassigned_nodes(
            context,
            std::slice::from_ref(&absent),
            &std::collections::BTreeSet::new(),
            &mut EntitySwapJournal::new(None, KeptReaders::default()),
            &mut DeferredSwapWork::default(),
        )
        .await
        .expect_err("a reassigned node its revision does not plan cannot be placed");
    assert_eq!(
        format!("{unplanned:#}"),
        failed_build(
            &domain,
            "the desired execution revision has no plan for deduplicator 'absent'"
        )
    );
}

#[nervix_primitives::test]
async fn processor_plans_bind_only_against_an_installed_execution() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let revision = deduplicating_revision(&domain);
    let unbound = failed_build(
        &domain,
        "the domain execution is not installed while binding processor plans",
    );

    let update = runtime
        .apply_dynamic_schedule_update(&domain, revision.clone(), &[])
        .await
        .expect_err("a dynamic update binds the plans of the installed execution");
    assert_eq!(format!("{update:#}"), unbound);

    let spec = revision
        .processors
        .processors
        .first()
        .assured("the deduplicating revision plans its deduplicator");
    let plan = runtime
        .bind_installed_processor_plan(&domain, spec, &revision, Unit::SINGLE)
        .await
        .expect_err("a processor plan binds against the installed execution");
    assert_eq!(format!("{plan:#}"), unbound);
}

#[nervix_primitives::test]
async fn a_materialized_relay_transition_needs_the_local_cluster_node() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let event_schema = named::<SchemaName>("event");
    let revision = test_execution_revision(
        &domain,
        vec![
            scheduled_model(nervix_models::Model::Schema(CreateSchema {
                labels: Default::default(),
                name: event_schema.clone(),
                fields: vec![SchemaField {
                    name: named("event_id"),
                    ty: ParseAsType::I64,
                    optional: false,
                    sensitive: false,
                }],
            })),
            scheduled_model(nervix_models::Model::Relay(CreateRelay {
                labels: Default::default(),
                memory_request: None,
                name: named("latest_events"),
                schema: event_schema.clone(),
                buffer: nonzero!(2usize),
                parametrization: RelayParametrization::unparametrized(),
                materialized_state: Some(MaterializedRelayState::LastByTimestamp),
            })),
        ],
    );
    let mut routing = DomainRoutingSnapshot::default();
    routing.relay_schemas.insert(
        named("latest_events"),
        test_schema(&[("event_id", ParseAsType::I64)]),
    );
    routing
        .relay_services
        .insert(named("latest_events"), test_relay_boundary_services());
    install_test_domain_execution(&runtime, &domain, Vec::new(), routing);

    let relay = NodeRef::new(ModelKind::Relay, named::<ModelName>("latest_events"));
    let error = runtime
        .swap_scheduled_nodes(&domain, revision, &swap_of(relay))
        .await
        .expect_err("a node that does not know itself cannot place materialized relay state");
    assert_eq!(
        format!("{error:#}"),
        failed_build(
            &domain,
            "the local cluster node is not known while transitioning relay 'latest_events'"
        )
    );
}

/// Installs a running task of the WASM processor `processor` in `domain`'s execution, whose
/// commands arrive at `commands`.
fn install_wasm_processor_task(
    runtime: &Runtime,
    domain: &DomainName,
    processor: &ModelName,
    commands: mpsc::Sender<ProcessorNodeCommand>,
    task: JoinHandle<()>,
) {
    let mut execution = runtime
        .inner
        .executions
        .get_mut(domain)
        .assured("the test installed the domain's execution");
    execution.node_tasks.insert(
        NodeUnitRef::new(
            NodeRef::new(ModelKind::WasmProcessor, processor.clone()),
            Unit::SINGLE,
        ),
        scheduled_unit_without_reads(commands, task),
    );
}

#[nervix_primitives::test]
async fn a_wasm_state_reset_keeps_the_report_of_the_task_that_did_not_apply_it() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let processor = named::<ModelName>("guest");
    install_test_domain_execution(
        &runtime,
        &domain,
        wasm_reset_nodes(&processor),
        DomainRoutingSnapshot::default(),
    );
    let request = CommandExecutionReference::parse("reset-guest")
        .assured("the request reference is an identifier-shaped literal");
    let reset = [DynamicExecutionUpdate::WasmStateReset {
        processor: processor.clone(),
        reset: WasmStateReset::publishing(
            request,
            WasmStateResetScope::Unparametrized,
            WasmStateResetReason::Guest,
            nervix_models::WasmStateGeneration::try_from(2)
                .assured("the reset begins the processor's second generation"),
        ),
    }];

    let (commands, closed) = mpsc::channel(1);
    drop(closed);
    install_wasm_processor_task(&runtime, &domain, &processor, commands, spawn(async {}));
    let unsent = runtime
        .apply_dynamic_model_updates(&domain, &installed_revision(&runtime, &domain), &reset)
        .await
        .expect_err("a task that reads no more commands cannot reset its state");
    assert_eq!(
        format!("{unsent:#}"),
        failed_build(
            &domain,
            "WASM processor 'guest' reset command channel closed"
        )
    );

    let (commands, mut received) = mpsc::channel(1);
    let unanswering = spawn(async move {
        let command = received.recv().await;
        drop(command);
    });
    install_wasm_processor_task(&runtime, &domain, &processor, commands, unanswering);
    let unanswered = runtime
        .apply_dynamic_model_updates(&domain, &installed_revision(&runtime, &domain), &reset)
        .await
        .expect_err("a task that drops the reset unanswered fails it");
    assert_eq!(
        format!("{unanswered:#}"),
        failed_build(
            &domain,
            "WASM processor 'guest' dropped its reset command response"
        )
    );

    let (commands, mut received) = mpsc::channel(1);
    let unrestored = processor.clone();
    let refusing = spawn(async move {
        if let Some(ProcessorNodeCommand::ApplyWasmStateReset { response, .. }) =
            received.recv().await
        {
            let refusal = Report::new(WasmStateResetRuntimeError::BranchesUnrestored {
                processor: unrestored,
            });
            response
                .send(Err(refusal))
                .assured("the update awaits the answer to its reset");
        }
    });
    install_wasm_processor_task(&runtime, &domain, &processor, commands, refusing);
    let refused = runtime
        .apply_dynamic_model_updates(&domain, &installed_revision(&runtime, &domain), &reset)
        .await
        .expect_err("a reset the task refuses fails the update");
    assert_eq!(
        format!("{refused:#}"),
        failed_build(
            &domain,
            "WASM processor 'guest' has not restored the branches its lifecycle checkpoint names \
             yet"
        )
    );
}

fn wasm_reset_nodes(processor: &ModelName) -> Vec<NodeSchedule> {
    let schema = named::<SchemaName>("event");
    vec![
        scheduled_model(nervix_models::Model::Schema(CreateSchema {
            labels: Default::default(),
            name: schema.clone(),
            fields: vec![SchemaField {
                name: named("value"),
                ty: ParseAsType::I64,
                optional: false,
                sensitive: false,
            }],
        })),
        scheduled_model(nervix_models::Model::Relay(CreateRelay {
            labels: Default::default(),
            memory_request: None,
            name: named("events"),
            schema: schema.clone(),
            buffer: nonzero!(2usize),
            parametrization: RelayParametrization::unparametrized(),
            materialized_state: None,
        })),
        scheduled_model(nervix_models::Model::Relay(CreateRelay {
            labels: Default::default(),
            memory_request: None,
            name: named("filtered"),
            schema,
            buffer: nonzero!(2usize),
            parametrization: RelayParametrization::unparametrized(),
            materialized_state: None,
        })),
        NodeSchedule::new(
            nervix_models::Model::WasmProcessor(nervix_models::CreateWasmProcessor {
                labels: Default::default(),
                memory_request: None,
                name: named(processor.as_str()),
                from: ProcessorInputs::single(named("events")),
                output_routes: ProcessorOutputs::single(named("filtered")),
                parametrized_by: NodeParametrization::unparametrized(),
                resource: named("guest_resource"),
                resource_version: 1,
                file: "guest.wasm".to_string(),
                limits: nervix_models::WasmProcessorLimits {
                    max_fuel: nonzero!(1_000_000u64),
                    max_memory_bytes: nonzero!(67_108_864u64),
                    max_table_elements: 4_096,
                },
                error_arms: nervix_models::ErrorArms::NONE,
                rejected_state_policy: Default::default(),
                mode: AckMode::Attached,
                filter_where: None,
                materialized_state: Vec::new(),
            }),
            nervix_models::SchemaFingerprint::from_digest([1; 32]),
        )
        .with_resolved_parametrization(Some(ResolvedParametrization::unparametrized())),
    ]
}

fn partitioned_wasm_reset_nodes(processor: &ModelName) -> Vec<NodeSchedule> {
    let mut nodes = wasm_reset_nodes(processor);
    let parametrizer = named::<ParametrizerName>("by_value");
    let schema = CreateSchema {
        labels: Default::default(),
        name: named("event"),
        fields: vec![SchemaField {
            name: named("value"),
            ty: ParseAsType::I64,
            optional: false,
            sensitive: false,
        }],
    };
    let partitions = nervix_models::ResolvedParametrizerPartitions::Direct(nonzero!(2u16));
    for node in &mut nodes {
        match node.node.config.as_mut() {
            nervix_models::Model::Relay(relay) => {
                relay.parametrization = RelayParametrization::parametrized_by(parametrizer.clone())
            }
            nervix_models::Model::WasmProcessor(processor) => {
                processor.parametrized_by =
                    NodeParametrization::parametrized_by(parametrizer.clone())
            }
            _ => continue,
        }
        *node = node.clone().with_resolved_parametrization(Some(
            ResolvedParametrization::parametrized(parametrizer.clone(), schema.clone(), partitions),
        ));
        for assignment in node.placement.units.values_mut() {
            assignment.primary_node = None;
            assignment.assigned_nodes.clear();
        }
    }
    nodes.push(scheduled_model(nervix_models::Model::Parametrizer(
        nervix_models::CreateParametrizer {
            labels: Default::default(),
            name: parametrizer,
            schema: schema.name,
            ttl: "5m".to_string(),
            partitions: nervix_models::ParametrizerPartitions::Direct(partitions.count()),
            max_branches: nonzero_ext::nonzero!(1024u64),
        },
    )));
    nodes
}

#[nervix_primitives::test]
async fn aborting_a_partitioned_reset_cleans_up_running_units_after_a_missing_unit() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let processor = named::<ModelName>("guest");
    install_test_domain_execution(
        &runtime,
        &domain,
        partitioned_wasm_reset_nodes(&processor),
        DomainRoutingSnapshot::default(),
    );
    let (commands, mut received) = mpsc::channel(1);
    let (cleaned, observed) = oneshot::channel();
    let task = spawn(async move {
        let Some(ProcessorNodeCommand::AbortWasmStateReset { response, .. }) =
            received.recv().await
        else {
            panic!("the running sibling receives cleanup");
        };
        response
            .send(Ok(()))
            .assured("the abort awaits its cleanup answer");
        cleaned
            .send(())
            .assured("the test observes sibling cleanup");
    });
    runtime
        .inner
        .executions
        .get_mut(&domain)
        .assured("the domain was installed")
        .node_tasks
        .insert(
            NodeUnitRef::new(
                NodeRef::new(ModelKind::WasmProcessor, processor.clone()),
                Unit::partition(1),
            ),
            scheduled_unit_without_reads(commands, task),
        );
    let coordination = CoordinationIdentity::new(named("node-1"), 1, 1);
    let held_for = nervix_models::GateOperation::Coordination(coordination.clone());
    let scope = WasmStateResetScope::Unparametrized;
    runtime
        .engage_entity_gate_operation(
            &held_for,
            &domain,
            &[],
            &nervix_models::EntityGateTargets::Entities(vec![NodeRef::new(
                ModelKind::WasmProcessor,
                processor.clone(),
            )]),
            EntityGatePurpose::WasmStateReset(scope),
            EntityGateLease {
                deadline: Instant::now() + Duration::from_secs(5),
                reason: "partition cleanup regression",
            },
        )
        .await
        .assured("the reset owns the processor gate");
    let error = runtime
        .abort_wasm_state_reset(
            &coordination,
            &domain,
            &processor,
            CommandExecutionReference::parse("reset-guest").assured("the request is an identifier"),
            scope,
        )
        .await
        .expect_err("a missing local unit is reported");
    assert!(
        matches!(error.current_context(), WasmStateResetRuntimeError::UnitUnavailable { unit, .. } if *unit == Unit::partition(0))
    );
    observed
        .await
        .assured("the missing unit did not prevent cleanup of the running sibling");
    runtime
        .release_entity_gate_operation(&held_for, &domain)
        .await
        .assured("the reset releases its gate");
}

#[nervix_primitives::test]
async fn a_flush_change_names_the_emitter_whose_task_did_not_take_it() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_test_domain_execution(
        &runtime,
        &domain,
        Vec::new(),
        DomainRoutingSnapshot::default(),
    );
    let (commands, closed) = mpsc::channel(1);
    drop(closed);
    let (stop_signal, _) = watch::channel(None);
    runtime
        .inner
        .executions
        .get_mut(&domain)
        .assured("the test installed the domain's execution")
        .emitter_tasks
        .insert(
            NodeUnitRef::new(
                NodeRef::new(ModelKind::Emitter, named::<ModelName>("audit")),
                Unit::SINGLE,
            ),
            ScheduledEmitterTask {
                client_stop: nervix_connector::ClientReceiveStop::default(),
                cut_report: Arc::default(),
                commands,
                flush_policy: watch::channel(FlushPolicy::Immediate).0,
                stop_signal,
                task: spawn(async {}),
                discard: super::emitter_supervision::emitter_discard_channel().0,
            },
        );

    let flush = [DynamicExecutionUpdate::EmitterFlush {
        emitter: named("audit"),
        policy: FlushPolicy::Immediate,
    }];
    let error = runtime
        .apply_dynamic_model_updates(&domain, &installed_revision(&runtime, &domain), &flush)
        .await
        .expect_err("a task that reads no more commands cannot change its flush policy");
    assert_eq!(
        format!("{error:#}"),
        failed_build(
            &domain,
            "failed to reconfigure the flush policy of emitter 'audit': scheduled emitter task is \
             unavailable for reconfiguration"
        )
    );
}

/// The nodes of one emitter, `audit`, that publishes the relay `events` through a ZeroMQ client.
fn emitting_nodes() -> Vec<NodeSchedule> {
    vec![
        scheduled_model(nervix_models::Model::Schema(CreateSchema {
            labels: Default::default(),
            name: named("event"),
            fields: vec![SchemaField {
                name: named("seq"),
                ty: ParseAsType::I64,
                optional: false,
                sensitive: false,
            }],
        })),
        scheduled_model(nervix_models::Model::Codec(CreateCodec {
            labels: Default::default(),
            name: named("event_codec"),
            wire_format: CodecWireFormat::Syslog,
            schema: named("event"),
            encoding_rules: Vec::new(),
        })),
        scheduled_model(nervix_models::Model::ClientZeroMq(CreateClientZeroMq {
            labels: Default::default(),
            name: named("emitter"),
            mount: None,
            config: Default::default(),
        })),
        scheduled_model(nervix_models::Model::Relay(CreateRelay {
            labels: Default::default(),
            memory_request: None,
            name: named("events"),
            schema: named("event"),
            buffer: nonzero!(2usize),
            parametrization: RelayParametrization::unparametrized(),
            materialized_state: None,
        })),
        scheduled_model(nervix_models::Model::Emitter(CreateEmitter {
            labels: Default::default(),
            memory_request: None,
            instances: nervix_models::EmitterInstances::ONE,
            name: named("audit"),
            from: ProcessorInputs::single(named("events")),
            body: EmitterBody::Codec {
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
            construction: RouteConstruction::default(),
            materialized_state: Vec::new(),
        })),
    ]
}

#[nervix_primitives::test]
async fn an_emitter_swap_names_the_installed_part_it_cannot_find() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let revision = test_execution_revision(&domain, emitting_nodes());
    let emitter = NodeRef::new(ModelKind::Emitter, named::<ModelName>("audit"));

    let uninstalled = runtime
        .swap_scheduled_nodes(&domain, revision.clone(), &swap_of(emitter.clone()))
        .await
        .expect_err("an emitter swap needs the installed execution");
    assert_eq!(
        format!("{uninstalled:#}"),
        failed_build(
            &domain,
            "the domain execution is not installed while swapping an emitter"
        )
    );

    install_test_domain_execution(
        &runtime,
        &domain,
        Vec::new(),
        DomainRoutingSnapshot::default(),
    );
    let unplanned = runtime
        .swap_scheduled_nodes(&domain, revision, &swap_of(emitter))
        .await
        .expect_err("an emitter the installed revision never planned has nothing to replace");
    assert_eq!(
        format!("{unplanned:#}"),
        failed_build(
            &domain,
            "the installed execution revision has no plan for emitter 'audit'"
        )
    );
}

#[nervix_primitives::test]
async fn an_emitter_swap_keeps_the_task_that_did_not_stop() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_test_domain_execution(
        &runtime,
        &domain,
        emitting_nodes(),
        DomainRoutingSnapshot::default(),
    );
    let emitter = NodeUnitRef::new(
        NodeRef::new(ModelKind::Emitter, named::<ModelName>("audit")),
        Unit::SINGLE,
    );
    let (commands, closed) = mpsc::channel(1);
    drop(closed);
    let (stop_signal, _) = watch::channel(None);
    runtime
        .inner
        .executions
        .get_mut(&domain)
        .assured("the test installed the domain's execution")
        .emitter_tasks
        .insert(
            emitter.clone(),
            ScheduledEmitterTask {
                client_stop: nervix_connector::ClientReceiveStop::default(),
                cut_report: Arc::default(),
                commands,
                flush_policy: watch::channel(FlushPolicy::Immediate).0,
                stop_signal,
                task: spawn(async {}),
                discard: super::emitter_supervision::emitter_discard_channel().0,
            },
        );

    let error = runtime
        .swap_scheduled_nodes(
            &domain,
            test_execution_revision(&domain, emitting_nodes()),
            &swap_of(emitter.node.clone()),
        )
        .await
        .expect_err("an emitter whose task does not stop cannot be swapped");
    assert_eq!(
        format!("{error:#}"),
        failed_build(
            &domain,
            "failed to stop emitter 'audit' for its swap: scheduled emitter task is unavailable \
             for stopping"
        )
    );
    let revision = test_execution_revision(&domain, emitting_nodes());
    let result = runtime
        .apply_schedule_delta(
            &revision,
            &ExecutionDelta::EntitySwap(Box::new(swap_of(emitter.node.clone()))),
        )
        .await;
    let Err(error) = result else {
        panic!("schedule application must keep a failed emitter stop visible");
    };
    assert_eq!(
        format!("{error:#}"),
        failed_build(
            &domain,
            "failed to stop emitter 'audit' for its swap: scheduled emitter task is unavailable \
             for stopping"
        )
    );
    let execution = runtime
        .inner
        .executions
        .get(&domain)
        .assured("a failed swap leaves the domain's execution installed");
    assert!(
        execution.emitter_tasks.contains_key(&emitter),
        "the swap keeps the task it could not stop"
    );
}

#[nervix_primitives::test]
async fn a_local_emitter_swap_names_the_input_relay_without_a_boundary() {
    let runtime = Runtime::default();
    attach_loopback_cluster(
        &runtime,
        &ClusterNodeName::parse("node-1").assured("the test node is an identifier-shaped literal"),
    )
    .await;
    let domain = domain("default");
    install_test_domain_execution(
        &runtime,
        &domain,
        emitting_nodes(),
        DomainRoutingSnapshot::default(),
    );
    let emitter = NodeRef::new(ModelKind::Emitter, named::<ModelName>("audit"));

    let error = runtime
        .swap_scheduled_nodes(
            &domain,
            test_execution_revision(&domain, emitting_nodes()),
            &swap_of(emitter),
        )
        .await
        .expect_err("an emitter cannot read a relay this node has no boundary for");
    assert_eq!(
        format!("{error:#}"),
        failed_build(
            &domain,
            "relay 'events' has no runtime boundary on this node"
        )
    );
}

/// A schema of one `tenant` text field, and an unparametrized relay of it for each name in `relays`.
fn tenant_schema_and_relays(relays: &[&str]) -> Vec<NodeSchedule> {
    let mut nodes = vec![scheduled_model(nervix_models::Model::Schema(
        CreateSchema {
            labels: Default::default(),
            name: named("payload"),
            fields: vec![SchemaField {
                name: named("tenant"),
                ty: ParseAsType::String,
                optional: false,
                sensitive: false,
            }],
        },
    ))];
    for relay in relays {
        nodes.push(scheduled_model(nervix_models::Model::Relay(CreateRelay {
            labels: Default::default(),
            memory_request: None,
            name: named(relay),
            schema: named("payload"),
            buffer: nonzero!(4usize),
            parametrization: RelayParametrization::unparametrized(),
            materialized_state: None,
        })));
    }
    nodes
}

/// The nodes of one reingestor, `repartition`, that copies `incoming` into `outgoing`.
fn reingesting_nodes() -> Vec<NodeSchedule> {
    let mut nodes = tenant_schema_and_relays(&["incoming", "outgoing"]);
    nodes.push(scheduled_model(nervix_models::Model::Reingestor(
        CreateReingestor {
            labels: Default::default(),
            memory_request: None,
            name: named("repartition"),
            from: ProcessorInputs::single(named("incoming")),
            output_routes: with_inherit_all(ProcessorOutputs::single(named("outgoing")))
                .with_flush_policy(FlushPolicy::Immediate)
                .with_parametrization(RouteParametrization::Unparametrized),
            mode: AckMode::Attached,
            materialized_state: Vec::new(),
            filter_where: None,
            error_arms: nervix_models::ErrorArms::NONE,
        },
    )));
    nodes
}

#[nervix_primitives::test]
async fn a_reingestor_swap_names_the_installed_part_it_cannot_find() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let revision = test_execution_revision(&domain, reingesting_nodes());
    let reingestor = NodeRef::new(ModelKind::Reingestor, named::<ModelName>("repartition"));

    let uninstalled = runtime
        .swap_scheduled_nodes(&domain, revision.clone(), &swap_of(reingestor.clone()))
        .await
        .expect_err("a reingestor swap needs the installed execution");
    assert_eq!(
        format!("{uninstalled:#}"),
        failed_build(
            &domain,
            "the domain execution is not installed while swapping a reingestor"
        )
    );

    install_test_domain_execution(
        &runtime,
        &domain,
        Vec::new(),
        DomainRoutingSnapshot::default(),
    );
    let unplanned = runtime
        .swap_scheduled_nodes(&domain, revision, &swap_of(reingestor))
        .await
        .expect_err("a reingestor the installed revision never planned has nothing to replace");
    assert_eq!(
        format!("{unplanned:#}"),
        failed_build(
            &domain,
            "the installed execution revision has no plan for reingestor 'repartition'"
        )
    );
}

#[nervix_primitives::test]
async fn a_local_reingestor_swap_names_the_input_relay_without_a_boundary() {
    let runtime = Runtime::default();
    attach_loopback_cluster(
        &runtime,
        &ClusterNodeName::parse("node-1").assured("the test node is an identifier-shaped literal"),
    )
    .await;
    let domain = domain("default");
    install_test_domain_execution(
        &runtime,
        &domain,
        reingesting_nodes(),
        DomainRoutingSnapshot::default(),
    );
    let reingestor = NodeRef::new(ModelKind::Reingestor, named::<ModelName>("repartition"));

    let error = runtime
        .swap_scheduled_nodes(
            &domain,
            test_execution_revision(&domain, reingesting_nodes()),
            &swap_of(reingestor),
        )
        .await
        .expect_err("a reingestor cannot read a relay this node has no boundary for");
    assert_eq!(
        format!("{error:#}"),
        failed_build(
            &domain,
            "relay 'incoming' has no runtime boundary on this node"
        )
    );
}

#[nervix_primitives::test]
async fn a_generator_swap_needs_the_installed_execution() {
    let runtime = Runtime::default();
    let domain = domain("default");
    let mut nodes = tenant_schema_and_relays(&["generated"]);
    nodes.push(scheduled_model(nervix_models::Model::Relay(CreateRelay {
        labels: Default::default(),
        memory_request: None,
        name: named("notifications"),
        schema: named("payload"),
        buffer: nonzero!(4usize),
        parametrization: RelayParametrization::unparametrized(),
        materialized_state: Some(MaterializedRelayState::LastByTimestamp),
    })));
    nodes.push(scheduled_model(nervix_models::Model::Generator(
        CreateGenerator {
            labels: Default::default(),
            memory_request: None,
            name: named("synth"),
            materialized_relay: named("notifications"),
            parametrized_by: NodeParametrization::unparametrized(),
            each: "100ms".parse().assured("the fixture cadence is positive"),
            output_routes: ProcessorOutputs::new(vec![ProcessorOutput {
                relay: named("generated"),
                construction: nervix_plexus::parse_route_construction(
                    "SET tenant = relay_state.notifications.tenant",
                )
                .assured("the fixture route is valid Plexus"),
                flush_policy: Some(FlushPolicy::Immediate),
                error_arms: ErrorArms::NONE,
                parametrization: None,
            }]),
        },
    )));
    let generator = NodeRef::new(ModelKind::Generator, named::<ModelName>("synth"));

    let error = runtime
        .swap_scheduled_nodes(
            &domain,
            test_execution_revision(&domain, nodes),
            &swap_of(generator),
        )
        .await
        .expect_err("a generator swap needs the installed execution");
    assert_eq!(
        format!("{error:#}"),
        failed_build(
            &domain,
            "the domain execution is not installed while swapping a generator"
        )
    );
}
