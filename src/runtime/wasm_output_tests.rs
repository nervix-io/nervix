//! Unit tests for WASM guest output validation, routing, and acknowledgement sidecars.
//!
//! Layer: test harness.
//! - **Owns.** Focused unit tests for `wasm_output` validation, attribution, and routing.
//! - **Depends on.** `super` (`wasm_output`), test schemas, and in-memory runtime harnesses.
//! - **Must not know.** Production deployment, cluster coordination, or external connectors.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use ahash::HashSet;
use arrow_array::{Array, Int32Array, RecordBatch, StringArray};
use arrow_schema::Schema as ArrowSchema;
use nervix_models::ParseAsType;
use nervix_primitives::{
    sync::{Arc, StdArc},
    time::timeout,
};
use nervix_wasm::{
    WasmAckSidecar, WasmAckToken, WasmAckTokenSet, WasmEnvelope, WasmOutputColumnRef,
    WasmOutputRow, WasmRoutedOutput,
};

use super::*;
use crate::runtime_ack::{AckOutcome, AckRootTracker, AckSet};

/// Roots counted on a tracker no domain shares, for a check that drives its rows alone.
fn detached_result_roots() -> NewRowRoots {
    NewRowRoots::new(Arc::new(AckRootTracker::default()), None)
}

/// A row the guest builds without carrying any input, such as a summary it emits on a timeout
/// after confirming its inputs itself, starts a root of its own on the domain's tracker. A
/// drain counts the row until every consumer the relay handed it to answers, and nothing
/// upstream waits for it: the input the guest did not carry into it stays the guest's.
#[nervix_primitives::test]
async fn a_wasm_row_without_input_is_counted_on_the_domain_tracker_until_its_consumer_answers() {
    let input_schema = test_schema(&[("value", ParseAsType::I32)]);
    let output_schema = test_schema(&[("total", ParseAsType::I32)]);
    let (_, mut ack_map) = wasm_input_for_values(&input_schema, &[2]).await;
    let field = output_schema.arrow_schema().field(0).clone();
    let ipc = wasm_guest_column(field, StdArc::new(Int32Array::from(vec![35])));
    let mut outputs = validate_wasm_test_outputs(
        &input_schema,
        &output_schema,
        &ack_map,
        vec![wasm_test_generated_output(
            ipc,
            vec![WasmOutputColumnRef::generated(0)],
            vec![WasmOutputRow {
                tokens: Vec::new(),
                source_token: None,
            }],
        )],
    )
    .expect("a summary row that carries no input must validate");
    let mut token_use_counts = wasm_output_token_use_counts(&outputs);
    let tracker = Arc::new(AckRootTracker::default());
    let output = outputs.remove(0);
    let summary = relay_batch_from_wasm_output(
        &None,
        output.schema,
        output.batch,
        output.acks.rows,
        HashSet::default(),
        WasmOutputAttributionContext {
            ack_map: &mut ack_map,
            token_use_counts: &mut token_use_counts,
            result_roots: &NewRowRoots::new(Arc::clone(&tracker), None),
            origin: WorkOrigin::Generated,
            execution_now: Timestamp::from_unix_nanos(100),
        },
    )
    .expect("the summary batch must build");
    assert_eq!(
        tracker.outstanding(),
        1,
        "the summary row's root counts while the row is in motion"
    );

    // The relay hands its consumer a share of the row, and the branch answers its own share
    // once the relay took the row, as its dispatch does.
    let consumer = summary.batch.acks[0].attached();
    summary.batch.acks[0].ack_success();
    assert_eq!(
        tracker.outstanding(),
        1,
        "the row stays counted until its consumer answers"
    );
    consumer.ack_success();
    assert_eq!(
        tracker.outstanding(),
        0,
        "the row's root resolves once its consumer answered"
    );
    assert_eq!(
        ack_map.len(),
        1,
        "the input the guest did not carry into the row stays the guest's"
    );
}

#[nervix_primitives::test]
async fn wasm_zero_row_output_builds_exact_empty_destination_columns() {
    let schema = test_schema(&[("value", ParseAsType::I32)]);
    let (_, ack_map) = wasm_input_for_values(&schema, &[10]).await;
    let outputs = validate_wasm_test_outputs(
        &schema,
        &schema,
        &ack_map,
        vec![wasm_test_output(
            vec![WasmOutputColumnRef::Input { column_index: 0 }],
            Vec::new(),
        )],
    )
    .expect("zero-row output must build");

    assert_eq!(outputs[0].batch.batch().num_rows(), 0);
    assert_eq!(outputs[0].batch.batch().num_columns(), 1);
    assert_eq!(outputs[0].batch.batch().schema(), schema.arrow_schema());
}

#[nervix_primitives::test]
async fn accepted_work_wasm_route_waits_before_deciding_its_guest_output_ack() {
    let executor = single_worker_executor();
    let runtime = Runtime::with_environment(
        RuntimeEnvironment::transient(executor.clone()),
        RuntimeSettings::default(),
    )
    .assured("the test executor is valid");
    let domain = domain("accepted");
    install_unpaced_test_domain(&runtime, &domain);
    let processor = named("node");
    let mut branch = junction_branch_template("node", "incoming")
        .instantiate(
            &runtime,
            &domain,
            None,
            1,
            BranchWasmGeneration::Recorded,
            &RetainedStateOpening::OnNodeExecutor,
        )
        .await
        .assured("the branch instantiates")
        .into_inner();
    branch
        .refresh_domain_routing()
        .assured("the domain publishes its routing");
    let schema = test_schema(&[("value", ParseAsType::I64)]);
    let route = "INHERIT ALL WHERE input.value < 0";
    let mut output = RelayProcessorOutputNode {
        relay: named("outgoing"),
        construction: construction(route),
        flush_policy: None,
        pending: Vec::new(),
        flush_timer: BranchBufferTimer::default(),
        compiled_program: Some(offloaded_route_program(&schema, route)),
        held: super::held_batches::HeldBatchLine::detached(
            nervix_models::HeldMemoryHolder::Buffers,
        )
        .buffer(),
    };
    let (acks, completed) = AckSet::root();
    let batch = accepted_large_value_batch(acks);
    let execution_now = branch
        .domain_clock
        .snapshot()
        .assured("the clock is running")
        .now();
    let mut events = runtime.subscribe_events();
    let result = accepted_work_after_cpu_room(
        &executor,
        nervix_execution::CpuSemaphore::DataPath,
        dispatch_wasm_output_route(
            WasmRouteDispatchContext {
                branch: &mut branch,
                node_kind: ModelKind::WasmProcessor,
                processor: &processor,
                arms: ErrorArmsSite::Route(0),
                callback: WasmCallbackOutput::Process,
                execution_now,
            },
            WasmDecodedOutputBatch {
                batch,
                uninitialized_columns: HashSet::default(),
            },
            &mut output,
        ),
    )
    .await
    .assured("a full class does not fail an already accepted guest output");
    assert!(
        result.is_empty(),
        "the real route filters the row after admission"
    );
    assert_eq!(completed.wait().await, AckOutcome::Ack);
    assert_no_runtime_events(&mut events).await;
}

#[nervix_primitives::test]
async fn accepted_work_wasm_input_encoding_keeps_the_batch_until_data_room_frees() {
    let executor = single_worker_executor();
    let (acks, completed) = AckSet::root();
    let batch = crate::runtime::test_fixtures::accepted_wide_value_batch(acks);
    let mut next_token = 1;
    let crate::runtime::wasm_processor::WasmInput {
        envelope,
        mut ack_map,
        charge: _charge,
    } = accepted_work_after_cpu_room(
        &executor,
        nervix_execution::CpuSemaphore::DataPath,
        crate::runtime::wasm_processor::wasm_envelope_from_relay_batch(
            &executor,
            &SharedRemoteAckTiming::default(),
            &batch,
            &mut next_token,
        ),
    )
    .await
    .assured("held data-path permits cannot fail an accepted guest input");
    let WasmEnvelope::Input {
        arrow_ipc_batch, ..
    } = envelope
    else {
        panic!("the input encoder constructs an input envelope");
    };
    assert!(!arrow_ipc_batch.is_empty());
    assert_eq!(ack_map.len(), 1025);
    assert_eq!(next_token, 1026);
    for (_, input) in ack_map.drain() {
        input.acks.ack_success();
    }
    assert_eq!(completed.wait().await, AckOutcome::Ack);
}

#[test]
fn wasm_uninitialized_column_uses_destination_type_and_ack_row_count() {
    let input_schema = test_schema(&[("input", ParseAsType::I32)]);
    let output_schema = test_optional_schema(&[OptionalTestField {
        name: "value",
        ty: ParseAsType::I64,
        optional: true,
    }]);
    let rows = vec![
        WasmOutputRow {
            tokens: Vec::new(),
            source_token: None,
        },
        WasmOutputRow {
            tokens: Vec::new(),
            source_token: None,
        },
    ];

    let outputs = validate_wasm_test_outputs(
        &input_schema,
        &output_schema,
        &WasmAckMap::default(),
        vec![wasm_test_output(
            vec![WasmOutputColumnRef::uninitialized()],
            rows,
        )],
    )
    .expect("uninitialized output must pass host validation");

    assert_eq!(outputs[0].batch.batch().num_rows(), 2);
    assert_eq!(
        outputs[0].batch.batch().column(0).data_type(),
        &arrow_schema::DataType::Int64
    );
    assert_eq!(outputs[0].batch.batch().column(0).null_count(), 2);
    assert!(outputs[0].uninitialized_columns.contains(&0));
}

#[nervix_primitives::test]
async fn wasm_mixed_input_and_generated_columns_match_destination_schema() {
    let input_schema = test_schema(&[("value", ParseAsType::I32)]);
    let output_schema =
        test_schema(&[("value", ParseAsType::I32), ("bucket", ParseAsType::String)]);
    let (input, ack_map) = wasm_input_for_values(&input_schema, &[2, 4]).await;
    let field = output_schema.arrow_schema().field(1).clone();
    let ipc = wasm_guest_column(field, StdArc::new(StringArray::from(vec!["EVEN", "EVEN"])));
    let outputs = validate_wasm_test_outputs(
        &input_schema,
        &output_schema,
        &ack_map,
        vec![wasm_test_generated_output(
            ipc,
            vec![
                WasmOutputColumnRef::input(0),
                WasmOutputColumnRef::generated(0),
            ],
            wasm_input_acks(&input).rows.clone(),
        )],
    )
    .expect("mixed output must materialize");

    assert_eq!(
        outputs[0].batch.batch().schema(),
        output_schema.arrow_schema()
    );
    assert_eq!(outputs[0].batch.batch().num_rows(), 2);
}

#[nervix_primitives::test]
async fn wasm_shared_generated_column_reuses_one_array_across_routes_and_fields() {
    let input_schema = test_schema(&[("value", ParseAsType::I32)]);
    let enriched_schema = test_schema(&[
        ("value", ParseAsType::I32),
        ("bucket", ParseAsType::String),
        ("bucket_copy", ParseAsType::String),
    ]);
    let audit_schema = test_schema(&[
        ("value", ParseAsType::I32),
        ("classification", ParseAsType::String),
    ]);
    let (input, ack_map) = wasm_input_for_values(&input_schema, &[2, 4]).await;
    let rows = wasm_input_acks(&input).rows.clone();
    let generated_arrow_ipc_batch = wasm_guest_column(
        enriched_schema.arrow_schema().field(1).clone(),
        StdArc::new(StringArray::from(vec!["EVEN", "EVEN"])),
    );
    let output = WasmEnvelope::output(
        generated_arrow_ipc_batch,
        vec![
            WasmRoutedOutput::new(
                "enriched",
                vec![
                    WasmOutputColumnRef::input(0),
                    WasmOutputColumnRef::generated(0),
                    WasmOutputColumnRef::generated(0),
                ],
                WasmAckSidecar {
                    rows: rows.clone(),
                    ..WasmAckSidecar::default()
                },
            ),
            WasmRoutedOutput::new(
                "audit",
                vec![
                    WasmOutputColumnRef::input(0),
                    WasmOutputColumnRef::generated(0),
                ],
                WasmAckSidecar {
                    rows,
                    ..WasmAckSidecar::default()
                },
            ),
        ],
    );
    let outputs = validate_wasm_test_output_groups(
        &input_schema,
        vec![("enriched", enriched_schema), ("audit", audit_schema)],
        &ack_map,
        vec![output],
    )
    .expect("shared generated output must materialize");

    let first = outputs[0].batch.batch().column(1);
    assert!(StdArc::ptr_eq(first, outputs[0].batch.batch().column(2)));
    assert!(StdArc::ptr_eq(first, outputs[1].batch.batch().column(1)));
    let input_values = outputs[0]
        .batch
        .batch()
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("input reference must remain I32");
    assert_eq!(input_values.values().as_ref(), &[2, 4]);
}

#[test]
fn wasm_generated_pool_rejects_out_of_range_and_unreferenced_columns() {
    let input_schema = test_schema(&[("input", ParseAsType::I32)]);
    let output_schema = test_schema(&[("generated", ParseAsType::String)]);
    let field = output_schema.arrow_schema().field(0).clone();
    let one_column =
        wasm_guest_column(field.clone(), StdArc::new(StringArray::from(vec!["value"])));
    let rows = vec![WasmOutputRow {
        tokens: Vec::new(),
        source_token: None,
    }];
    let out_of_range = validate_wasm_test_outputs(
        &input_schema,
        &output_schema,
        &WasmAckMap::default(),
        vec![wasm_test_generated_output(
            one_column,
            vec![WasmOutputColumnRef::generated(1)],
            rows.clone(),
        )],
    )
    .expect_err("out-of-range generated column must fail");
    assert!(matches!(
        out_of_range.current_context(),
        WasmOutputError::GeneratedColumnOutOfRange {
            column_index: 1,
            ..
        }
    ));

    let two_columns = wasm_generated_pool(
        vec![field.clone(), field],
        vec![
            StdArc::new(StringArray::from(vec!["used"])),
            StdArc::new(StringArray::from(vec!["unused"])),
        ],
    );
    let unreferenced = validate_wasm_test_outputs(
        &input_schema,
        &output_schema,
        &WasmAckMap::default(),
        vec![wasm_test_generated_output(
            two_columns,
            vec![WasmOutputColumnRef::generated(0)],
            rows,
        )],
    )
    .expect_err("unreferenced generated column must fail");
    assert!(matches!(
        unreferenced.current_context(),
        WasmOutputError::UnreferencedGeneratedColumn { column_index: 1 }
    ));
}

#[test]
fn wasm_generated_pool_rejects_route_shape_type_and_row_mismatches() {
    let input_schema = test_schema(&[("input", ParseAsType::I32)]);
    let output_schema = test_schema(&[("generated", ParseAsType::String)]);
    let field = output_schema.arrow_schema().field(0).clone();
    let generated = wasm_guest_column(
        field.clone(),
        StdArc::new(StringArray::from(vec!["first", "second"])),
    );
    let one_row = vec![WasmOutputRow {
        tokens: Vec::new(),
        source_token: None,
    }];
    let row_count = validate_wasm_test_outputs(
        &input_schema,
        &output_schema,
        &WasmAckMap::default(),
        vec![wasm_test_generated_output(
            generated,
            vec![WasmOutputColumnRef::generated(0)],
            one_row.clone(),
        )],
    )
    .expect_err("generated row count must match every referencing route");
    assert!(matches!(
        row_count.current_context(),
        WasmOutputError::GeneratedColumnRowCountMismatch {
            expected: 1,
            actual: 2,
            ..
        }
    ));

    let nullable_output_schema = test_optional_schema(&[OptionalTestField {
        name: "generated",
        ty: ParseAsType::String,
        optional: true,
    }]);
    let nullability = validate_wasm_test_outputs(
        &input_schema,
        &nullable_output_schema,
        &WasmAckMap::default(),
        vec![wasm_test_generated_output(
            wasm_guest_column(field, StdArc::new(StringArray::from(vec!["value"]))),
            vec![WasmOutputColumnRef::generated(0)],
            one_row.clone(),
        )],
    )
    .expect_err("generated nullability must match the destination");
    assert!(matches!(
        nullability.current_context(),
        WasmOutputError::GeneratedColumnTypeMismatch { .. }
    ));

    let column_count = validate_wasm_test_outputs(
        &input_schema,
        &output_schema,
        &WasmAckMap::default(),
        vec![wasm_test_output(Vec::new(), one_row)],
    )
    .expect_err("routed output column count must match the destination");
    assert!(matches!(
        column_count.current_context(),
        WasmOutputError::RoutedOutputColumnCountMismatch {
            expected: 1,
            actual: 0,
            ..
        }
    ));

    let empty_group = validate_wasm_test_outputs(
        &input_schema,
        &output_schema,
        &WasmAckMap::default(),
        vec![WasmEnvelope::output(Vec::new(), Vec::new())],
    )
    .expect_err("empty output group must fail");
    assert!(matches!(
        empty_group.current_context(),
        WasmOutputError::EmptyOutputGroup { .. }
    ));
}

#[test]
fn wasm_shared_generated_column_requires_each_route_to_use_the_pool_row_layout() {
    let input_schema = test_schema(&[("input", ParseAsType::I32)]);
    let first_schema = test_schema(&[("first", ParseAsType::String)]);
    let second_schema = test_schema(&[("second", ParseAsType::String)]);
    let generated = wasm_guest_column(
        first_schema.arrow_schema().field(0).clone(),
        StdArc::new(StringArray::from(vec!["one", "two"])),
    );
    let row = WasmOutputRow {
        tokens: Vec::new(),
        source_token: None,
    };
    let output = WasmEnvelope::output(
        generated,
        vec![
            WasmRoutedOutput::new(
                "first",
                vec![WasmOutputColumnRef::generated(0)],
                WasmAckSidecar {
                    rows: vec![row.clone(), row.clone()],
                    ..WasmAckSidecar::default()
                },
            ),
            WasmRoutedOutput::new(
                "second",
                vec![WasmOutputColumnRef::generated(0)],
                WasmAckSidecar {
                    rows: vec![row],
                    ..WasmAckSidecar::default()
                },
            ),
        ],
    );
    let error = validate_wasm_test_output_groups(
        &input_schema,
        vec![("first", first_schema), ("second", second_schema)],
        &WasmAckMap::default(),
        vec![output],
    )
    .expect_err("one pool cannot serve routes with different row counts");

    assert!(matches!(
        error.current_context(),
        WasmOutputError::GeneratedColumnRowCountMismatch {
            output_relay,
            expected: 1,
            actual: 2,
            ..
        } if output_relay == "second"
    ));
}

#[nervix_primitives::test]
async fn wasm_routed_output_fanout_waits_for_every_downstream_ack() {
    let schema = test_schema(&[("value", ParseAsType::I32)]);
    let (input, mut ack_map) = wasm_input_for_values(&schema, &[2]).await;
    let (root_acks, completion) = AckSet::root();
    ack_map.get_mut(&1).expect("token must exist").acks = root_acks;
    let row = wasm_input_acks(&input).rows[0].clone();
    let output = WasmEnvelope::output(
        Vec::new(),
        vec![
            WasmRoutedOutput::new(
                "first",
                vec![WasmOutputColumnRef::input(0)],
                WasmAckSidecar {
                    rows: vec![row.clone()],
                    ..WasmAckSidecar::default()
                },
            ),
            WasmRoutedOutput::new(
                "second",
                vec![WasmOutputColumnRef::input(0)],
                WasmAckSidecar {
                    rows: vec![row],
                    ..WasmAckSidecar::default()
                },
            ),
        ],
    );
    let mut outputs = validate_wasm_test_output_groups(
        &schema,
        vec![
            ("first", Arc::clone(&schema)),
            ("second", Arc::clone(&schema)),
        ],
        &ack_map,
        vec![output],
    )
    .expect("fanout output must validate");
    let mut token_use_counts = wasm_output_token_use_counts(&outputs);

    let first = outputs.remove(0);
    let first = relay_batch_from_wasm_output(
        &None,
        first.schema,
        first.batch,
        first.acks.rows,
        HashSet::default(),
        WasmOutputAttributionContext {
            ack_map: &mut ack_map,
            token_use_counts: &mut token_use_counts,
            result_roots: &detached_result_roots(),
            origin: WorkOrigin::Accepted,
            execution_now: Timestamp::from_unix_nanos(100),
        },
    )
    .expect("first routed batch must build");
    let completion_task = nervix_primitives::task::spawn(completion.wait());
    first.batch.acks[0].ack_success();
    nervix_primitives::task::yield_now().await;
    assert!(
        !completion_task.is_finished(),
        "the first downstream ACK must not complete the fanned-out input"
    );

    let second = outputs.remove(0);
    let second = relay_batch_from_wasm_output(
        &None,
        second.schema,
        second.batch,
        second.acks.rows,
        HashSet::default(),
        WasmOutputAttributionContext {
            ack_map: &mut ack_map,
            token_use_counts: &mut token_use_counts,
            result_roots: &detached_result_roots(),
            origin: WorkOrigin::Accepted,
            execution_now: Timestamp::from_unix_nanos(100),
        },
    )
    .expect("second routed batch must build");
    second.batch.acks[0].ack_success();
    let outcome = timeout(Duration::from_millis(50), completion_task)
        .await
        .expect("the final downstream ACK must complete the input")
        .expect("ACK completion task must not panic");
    assert_eq!(outcome, AckOutcome::Ack);
}

#[nervix_primitives::test]
async fn failed_wasm_route_leaves_a_deferred_callback_input_pending() {
    let schema = test_schema(&[("value", ParseAsType::I32)]);
    let (input, mut ack_map) = wasm_input_for_values(&schema, &[10, 20]).await;
    let (sent_acks, sent_completion) = AckSet::root();
    let (deferred_acks, deferred_completion) = AckSet::root();
    ack_map
        .get_mut(&1)
        .assured("the input fixture creates the first token")
        .acks = sent_acks;
    ack_map
        .get_mut(&2)
        .assured("the input fixture creates the second token")
        .acks = deferred_acks.clone();
    let output = wasm_test_output(
        vec![WasmOutputColumnRef::input(0)],
        vec![wasm_input_acks(&input).rows[0].clone()],
    );

    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let mut template = junction_branch_template("node", "incoming");
    let processor_name = named::<ModelName>("node");
    let processor = template
        .processors
        .get_mut(&processor_name)
        .assured("the junction fixture creates its named processor");
    processor.operation = RelayProcessorOperationTemplate::Junction {
        output_routes: RelayProcessorOutputsTemplate {
            routes: vec![RelayProcessorOutputTemplate {
                output_relay: named("output"),
                construction: nervix_models::RouteConstruction::default(),
                flush_policy: None,
                compiled_program: None,
            }],
        },
    };
    let mut branch = template
        .instantiate(
            &runtime,
            &domain,
            None,
            1,
            BranchWasmGeneration::Recorded,
            &RetainedStateOpening::OnNodeExecutor,
        )
        .await
        .assured("the fixture's junction and domain are valid")
        .into_inner();
    let routing = runtime
        .inner
        .domain_routings
        .get(&domain)
        .assured("the installed test domain publishes routing")
        .clone();
    routing.store(StdArc::new(DomainRoutingSnapshot {
        relay_schemas: [(named("output"), schema.clone())].into_iter().collect(),
        ..DomainRoutingSnapshot::default()
    }));
    branch
        .refresh_domain_routing()
        .assured("the fixture publishes the output relay's schema");
    let mut processor = branch
        .processors
        .remove(&processor_name)
        .assured("the instantiated junction branch holds its processor");
    let output_schemas = vec![(named("output"), schema.clone())];
    let module = WasmBranchModule {
        processor: processor_name.clone(),
        branch: None,
        lifetime: nervix_branches::BranchLifetime::new(None),
        resource: ResourceId::new(domain.clone(), named("guest"), 1),
        file: "guest.wasm".to_string(),
    };
    let execution_now = branch
        .domain_clock
        .snapshot()
        .assured("the installed unpaced domain has a running clock")
        .now();
    let mut holds = WasmCallbackHolds::default();
    let result_roots = detached_result_roots();
    let dispatched = dispatch_wasm_output_envelopes(
        WasmOutputContext {
            branch: &mut branch,
            node_kind: ModelKind::WasmProcessor,
            processor: &processor_name,
            output_routes: processor.operation.output_routes_mut(),
            input_schema: &schema,
            output_schemas: &output_schemas,
            key: &None,
            module: &module,
            callback: WasmCallbackOutput::Process,
            result_roots: &result_roots,
            origin: WorkOrigin::Accepted,
            execution_now,
        },
        vec![output],
        &mut ack_map,
        &mut holds,
    )
    .await;
    assert!(
        matches!(dispatched, WasmOutputDispatch::Dispatched),
        "the callback reports a relay refusal as a row failure: {dispatched:?}"
    );

    assert!(matches!(sent_completion.wait().await, AckOutcome::NoAck(_)));
    let deferred_task = nervix_primitives::task::spawn(deferred_completion.wait());
    nervix_primitives::task::yield_now().await;
    assert!(
        !deferred_task.is_finished(),
        "an input saved from an earlier callback has no output in this failed callback"
    );
    deferred_acks.ack_success();
    assert_eq!(
        deferred_task
            .await
            .assured("the deferred completion task was spawned above"),
        AckOutcome::Ack
    );
}

#[nervix_primitives::test]
async fn wasm_guest_generated_rows_use_execution_time_without_replacing_source_metadata() {
    let input_schema = test_schema(&[("input_value", ParseAsType::I32)]);
    let output_schema = test_schema(&[("value", ParseAsType::I32)]);
    let ipc = wasm_guest_column(
        output_schema.arrow_schema().field(0).clone(),
        StdArc::new(Int32Array::from(vec![42])),
    );
    let mut outputs = validate_wasm_test_outputs(
        &input_schema,
        &output_schema,
        &WasmAckMap::default(),
        vec![wasm_test_generated_output(
            ipc,
            vec![WasmOutputColumnRef::generated(0)],
            vec![WasmOutputRow {
                tokens: Vec::new(),
                source_token: None,
            }],
        )],
    )
    .expect("fully generated output rows may omit a source token");

    assert_eq!(outputs[0].batch.batch().num_rows(), 1);

    let execution_now = Timestamp::from_unix_nanos(946_684_800_000_000_000);
    let mut ack_map = WasmAckMap::default();
    let mut token_use_counts = wasm_output_token_use_counts(&outputs);
    let output = outputs.remove(0);
    let generated = relay_batch_from_wasm_output(
        &None,
        output.schema,
        output.batch,
        output.acks.rows,
        output.uninitialized_columns,
        WasmOutputAttributionContext {
            ack_map: &mut ack_map,
            token_use_counts: &mut token_use_counts,
            result_roots: &detached_result_roots(),
            origin: WorkOrigin::Accepted,
            execution_now,
        },
    )
    .expect("generated output must build a relay batch");
    assert_eq!(
        generated
            .batch
            .metadata
            .row(0)
            .expect("the output has one row")
            .ingested_at_low_watermark(),
        execution_now
    );
    assert_eq!(
        generated
            .batch
            .metadata
            .row(0)
            .expect("the output has one row")
            .ingested_at_high_watermark(),
        execution_now
    );

    let source_time = Timestamp::from_unix_nanos(123);
    let source_record = test_runtime_row([("value".to_string(), RuntimeValue::I32(7))])
        .with_ingested_at_watermarks(source_time);
    let (input, mut ack_map) = wasm_input_for_records(&output_schema, vec![source_record]).await;
    let mut outputs = validate_wasm_test_outputs(
        &output_schema,
        &output_schema,
        &ack_map,
        vec![wasm_test_output(
            vec![WasmOutputColumnRef::input(0)],
            wasm_input_acks(&input).rows.clone(),
        )],
    )
    .expect("source-backed output must validate");
    let mut token_use_counts = wasm_output_token_use_counts(&outputs);
    let output = outputs.remove(0);
    let forwarded = relay_batch_from_wasm_output(
        &None,
        output.schema,
        output.batch,
        output.acks.rows,
        output.uninitialized_columns,
        WasmOutputAttributionContext {
            ack_map: &mut ack_map,
            token_use_counts: &mut token_use_counts,
            result_roots: &detached_result_roots(),
            origin: WorkOrigin::Accepted,
            execution_now,
        },
    )
    .expect("source-backed output must build a relay batch");
    assert_eq!(
        forwarded
            .batch
            .metadata
            .row(0)
            .expect("the output has one row")
            .ingested_at_low_watermark(),
        source_time
    );
    assert_eq!(
        forwarded
            .batch
            .metadata
            .row(0)
            .expect("the output has one row")
            .ingested_at_high_watermark(),
        source_time
    );
}

#[nervix_primitives::test]
async fn wasm_generated_arrow_contract_rejects_invalid_stream_shapes_and_schema() {
    let input_schema = test_schema(&[("value", ParseAsType::I32)]);
    let output_schema = test_schema(&[("value", ParseAsType::I32)]);
    let (input, ack_map) = wasm_input_for_values(&input_schema, &[2]).await;
    let rows = wasm_input_acks(&input).rows.clone();
    let destination_field = output_schema.arrow_schema().field(0).clone();
    let validate_ipc = |ipc| {
        validate_wasm_test_outputs(
            &input_schema,
            &output_schema,
            &ack_map,
            vec![wasm_test_generated_output(
                ipc,
                vec![WasmOutputColumnRef::generated(0)],
                rows.clone(),
            )],
        )
    };

    let empty = validate_ipc(Vec::new()).expect_err("generated reference without a pool must fail");
    assert!(matches!(
        empty.current_context(),
        WasmOutputError::GeneratedColumnOutOfRange { .. }
    ));

    let empty_schema = StdArc::new(ArrowSchema::empty());
    let zero_fields = wasm_guest_stream(
        empty_schema.clone(),
        &[RecordBatch::new_empty(empty_schema)],
    );
    let zero_fields = validate_ipc(zero_fields).expect_err("zero fields must fail");
    assert!(matches!(
        zero_fields.current_context(),
        WasmOutputError::InvalidGeneratedArrowIpc { .. }
    ));

    let named_field_schema = StdArc::new(ArrowSchema::new(vec![destination_field.clone()]));
    let named_field_batch = RecordBatch::try_new(
        named_field_schema.clone(),
        vec![StdArc::new(Int32Array::from(vec![2]))],
    )
    .expect("named field batch must build");
    let named_field = validate_ipc(wasm_guest_stream(named_field_schema, &[named_field_batch]))
        .expect_err("generated field names must be empty");
    assert!(matches!(
        named_field.current_context(),
        WasmOutputError::InvalidGeneratedArrowIpc { .. }
    ));

    let one_field_schema = StdArc::new(ArrowSchema::new(vec![
        destination_field.clone().with_name(""),
    ]));
    let no_batches = validate_ipc(wasm_guest_stream(one_field_schema.clone(), &[]))
        .expect_err("missing guest record batch must fail");
    assert!(matches!(
        no_batches.current_context(),
        WasmOutputError::GeneratedRecordBatchCount { actual: 0 }
    ));
    let one_batch = RecordBatch::try_new(
        one_field_schema.clone(),
        vec![StdArc::new(Int32Array::from(vec![2]))],
    )
    .expect("one-field batch must build");
    let multiple_batches = validate_ipc(wasm_guest_stream(
        one_field_schema,
        &[one_batch.clone(), one_batch],
    ))
    .expect_err("multiple guest batches must fail");
    assert!(matches!(
        multiple_batches.current_context(),
        WasmOutputError::GeneratedRecordBatchCount { actual: 2 }
    ));

    let mismatched_field = validate_ipc(wasm_guest_column(
        arrow_schema::Field::new("ignored", arrow_schema::DataType::Utf8, false),
        StdArc::new(StringArray::from(vec!["wrong type"])),
    ))
    .expect_err("guest field mismatch must fail");
    assert!(matches!(
        mismatched_field.current_context(),
        WasmOutputError::GeneratedColumnTypeMismatch { .. }
    ));

    let row_count = validate_ipc(wasm_guest_column(
        destination_field.clone(),
        StdArc::new(Int32Array::from(vec![2, 4])),
    ))
    .expect_err("guest row-count mismatch must fail");
    assert!(matches!(
        row_count.current_context(),
        WasmOutputError::GeneratedColumnRowCountMismatch { .. }
    ));

    let mut trailing_ipc =
        wasm_guest_column(destination_field, StdArc::new(Int32Array::from(vec![2])));
    trailing_ipc.push(0);
    let trailing = validate_ipc(trailing_ipc).expect_err("trailing guest IPC must fail");
    assert!(matches!(
        trailing.current_context(),
        WasmOutputError::InvalidGeneratedArrowIpc { .. }
    ));
}

#[nervix_primitives::test]
async fn wasm_input_reference_validation_rejects_invalid_mapping_and_source_tokens() {
    let input_schema = test_schema(&[("value", ParseAsType::I32)]);
    let renamed_schema = test_schema(&[("renamed_value", ParseAsType::I32)]);
    let string_schema = test_schema(&[("value", ParseAsType::String)]);
    let nullable_schema = test_optional_schema(&[OptionalTestField {
        name: "value",
        ty: ParseAsType::I32,
        optional: true,
    }]);
    let (input, ack_map) = wasm_input_for_values(&input_schema, &[10]).await;
    let rows = wasm_input_acks(&input).rows.clone();

    validate_wasm_test_outputs(
        &input_schema,
        &renamed_schema,
        &ack_map,
        vec![wasm_test_output(
            vec![WasmOutputColumnRef::Input { column_index: 0 }],
            rows.clone(),
        )],
    )
    .expect("explicit input references may rename fields");

    let out_of_range = validate_wasm_test_outputs(
        &input_schema,
        &input_schema,
        &ack_map,
        vec![wasm_test_output(
            vec![WasmOutputColumnRef::Input { column_index: 9 }],
            rows.clone(),
        )],
    )
    .expect_err("out-of-range input column must fail");
    assert!(matches!(
        out_of_range.current_context(),
        WasmOutputError::InputColumnOutOfRange { .. }
    ));

    let type_mismatch = validate_wasm_test_outputs(
        &input_schema,
        &string_schema,
        &ack_map,
        vec![wasm_test_output(
            vec![WasmOutputColumnRef::Input { column_index: 0 }],
            rows.clone(),
        )],
    )
    .expect_err("input type mismatch must fail");
    assert!(matches!(
        type_mismatch.current_context(),
        WasmOutputError::InputColumnTypeMismatch { .. }
    ));

    let nullability_mismatch = validate_wasm_test_outputs(
        &input_schema,
        &nullable_schema,
        &ack_map,
        vec![wasm_test_output(
            vec![WasmOutputColumnRef::Input { column_index: 0 }],
            rows.clone(),
        )],
    )
    .expect_err("input nullability mismatch must fail");
    assert!(matches!(
        nullability_mismatch.current_context(),
        WasmOutputError::InputColumnTypeMismatch { .. }
    ));

    let mut missing_source = rows.clone();
    missing_source[0].source_token = None;
    let missing = validate_wasm_test_outputs(
        &input_schema,
        &input_schema,
        &ack_map,
        vec![wasm_test_output(
            vec![WasmOutputColumnRef::Input { column_index: 0 }],
            missing_source,
        )],
    )
    .expect_err("missing source token must fail");
    assert!(matches!(
        missing.current_context(),
        WasmOutputError::MissingSourceToken { .. }
    ));

    let mut unknown_source = rows.clone();
    unknown_source[0].tokens = vec![WasmAckToken(99)];
    unknown_source[0].source_token = Some(WasmAckToken(99));
    let unknown = validate_wasm_test_outputs(
        &input_schema,
        &input_schema,
        &ack_map,
        vec![wasm_test_output(
            vec![WasmOutputColumnRef::Input { column_index: 0 }],
            unknown_source,
        )],
    )
    .expect_err("unknown source token must fail");
    assert!(matches!(
        unknown.current_context(),
        WasmOutputError::UnknownSourceToken { .. }
    ));

    let mut not_carried = rows;
    not_carried[0].tokens.clear();
    let not_carried = validate_wasm_test_outputs(
        &input_schema,
        &input_schema,
        &ack_map,
        vec![wasm_test_output(
            vec![WasmOutputColumnRef::Input { column_index: 0 }],
            not_carried,
        )],
    )
    .expect_err("source token outside lineage must fail");
    assert!(matches!(
        not_carried.current_context(),
        WasmOutputError::SourceTokenNotCarried { .. }
    ));
}

#[nervix_primitives::test]
async fn wasm_callback_rejects_tokens_that_are_both_carried_and_terminal() {
    let schema = test_schema(&[("value", ParseAsType::I32)]);
    let (input, ack_map) = wasm_input_for_values(&schema, &[10]).await;
    let output = WasmEnvelope::output(
        Vec::new(),
        vec![WasmRoutedOutput::new(
            "output",
            vec![WasmOutputColumnRef::Input { column_index: 0 }],
            WasmAckSidecar {
                rows: wasm_input_acks(&input).rows.clone(),
                acked: vec![WasmAckTokenSet {
                    tokens: vec![WasmAckToken(1)],
                }],
                nacked: Vec::new(),
                message_errors: Vec::new(),
            },
        )],
    );

    let error = validate_wasm_test_outputs(&schema, &schema, &ack_map, vec![output])
        .expect_err("one token cannot be carried and terminally completed");
    assert!(matches!(
        error.current_context(),
        WasmOutputError::InvalidTokenDecision { token: 1, .. }
    ));

    let duplicate_terminal = WasmEnvelope::output(
        Vec::new(),
        vec![
            WasmRoutedOutput::new(
                "output",
                vec![WasmOutputColumnRef::Input { column_index: 0 }],
                WasmAckSidecar {
                    rows: Vec::new(),
                    acked: vec![WasmAckTokenSet {
                        tokens: vec![WasmAckToken(1)],
                    }],
                    nacked: Vec::new(),
                    message_errors: Vec::new(),
                },
            ),
            WasmRoutedOutput::new(
                "output",
                vec![WasmOutputColumnRef::Input { column_index: 0 }],
                WasmAckSidecar {
                    rows: Vec::new(),
                    acked: Vec::new(),
                    nacked: vec![nervix_wasm::WasmNackSet {
                        tokens: vec![WasmAckToken(1)],
                        reason: "rejected".to_string(),
                    }],
                    message_errors: Vec::new(),
                },
            ),
        ],
    );
    let error = validate_wasm_test_outputs(&schema, &schema, &ack_map, vec![duplicate_terminal])
        .expect_err("one token cannot receive multiple terminal decisions");
    assert!(matches!(
        error.current_context(),
        WasmOutputError::InvalidTokenDecision { token: 1, .. }
    ));
}

#[nervix_primitives::test]
async fn wasm_reference_to_terminally_removed_or_other_branch_token_is_rejected() {
    let schema = test_schema(&[("value", ParseAsType::I32)]);
    let (input, _) = wasm_input_for_values(&schema, &[10]).await;
    let empty_ack_map = WasmAckMap::default();

    let error = validate_wasm_test_outputs(
        &schema,
        &schema,
        &empty_ack_map,
        vec![wasm_test_output(
            vec![WasmOutputColumnRef::Input { column_index: 0 }],
            wasm_input_acks(&input).rows.clone(),
        )],
    )
    .expect_err("a token outside the current live branch map must fail");
    assert!(matches!(
        error.current_context(),
        WasmOutputError::UnknownSourceToken { token: 1, .. }
    ));
}

#[nervix_primitives::test]
async fn wasm_callback_validation_is_all_or_nothing_for_terminal_decisions() {
    let schema = test_schema(&[("value", ParseAsType::I32)]);
    let (input, mut ack_map) = wasm_input_for_values(&schema, &[10]).await;
    let (acks, completion) = AckSet::root();
    ack_map.get_mut(&1).expect("token must exist").acks = acks;
    let output_group = WasmEnvelope::output(
        Vec::new(),
        vec![
            WasmRoutedOutput::new(
                "output",
                vec![WasmOutputColumnRef::Input { column_index: 0 }],
                WasmAckSidecar {
                    rows: Vec::new(),
                    acked: vec![WasmAckTokenSet {
                        tokens: vec![WasmAckToken(1)],
                    }],
                    nacked: Vec::new(),
                    message_errors: Vec::new(),
                },
            ),
            WasmRoutedOutput::new(
                "output",
                Vec::new(),
                WasmAckSidecar {
                    rows: wasm_input_acks(&input).rows.clone(),
                    ..WasmAckSidecar::default()
                },
            ),
        ],
    );

    let rejection = validate_wasm_test_outputs(&schema, &schema, &ack_map, vec![output_group])
        .expect_err("later malformed output must reject the whole callback");
    assert!(matches!(
        rejection.current_context(),
        WasmOutputError::InvalidTokenDecision {
            token: 1,
            defect: WasmTokenDecisionDefect::CarriedAndTerminal,
        }
    ));
    assert!(
        timeout(Duration::from_millis(50), completion.wait())
            .await
            .is_err(),
        "validation must not apply an earlier terminal ACK"
    );
}

fn wasm_routed_test_output(output_relay: &str, acks: WasmAckSidecar) -> WasmEnvelope {
    WasmEnvelope::output(
        Vec::new(),
        vec![WasmRoutedOutput::new(
            output_relay,
            vec![WasmOutputColumnRef::Input { column_index: 0 }],
            acks,
        )],
    )
}

fn wasm_rows_carrying(tokens: Vec<WasmAckToken>) -> WasmAckSidecar {
    WasmAckSidecar {
        rows: vec![WasmOutputRow {
            tokens,
            source_token: None,
        }],
        acked: Vec::new(),
        nacked: Vec::new(),
        message_errors: Vec::new(),
    }
}

/// A callback whose output cannot be applied is refused with the defect that makes it so.
#[nervix_primitives::test]
async fn wasm_output_validation_names_each_token_and_route_defect() {
    let schema = test_schema(&[("value", ParseAsType::I32)]);
    let (input, ack_map) = wasm_input_for_values(&schema, &[10]).await;
    let carried_rows = wasm_input_acks(&input).rows.clone();

    let not_output = validate_wasm_test_outputs(&schema, &schema, &ack_map, vec![input])
        .expect_err("an input envelope is not a callback's output");
    assert!(matches!(
        not_output.current_context(),
        WasmOutputError::UnexpectedEnvelopeKind { envelope_index: 0 }
    ));

    let unknown_carried = validate_wasm_test_outputs(
        &schema,
        &schema,
        &ack_map,
        vec![wasm_routed_test_output(
            "output",
            wasm_rows_carrying(vec![WasmAckToken(99)]),
        )],
    )
    .expect_err("a row cannot carry a token the branch does not hold");
    assert!(matches!(
        unknown_carried.current_context(),
        WasmOutputError::InvalidTokenDecision {
            token: 99,
            defect: WasmTokenDecisionDefect::UnknownCarried,
        }
    ));

    let repeated = validate_wasm_test_outputs(
        &schema,
        &schema,
        &ack_map,
        vec![wasm_routed_test_output(
            "output",
            wasm_rows_carrying(vec![WasmAckToken(1), WasmAckToken(1)]),
        )],
    )
    .expect_err("a row cannot carry one token twice");
    assert!(matches!(
        repeated.current_context(),
        WasmOutputError::InvalidTokenDecision {
            token: 1,
            defect: WasmTokenDecisionDefect::RepeatedInRow,
        }
    ));

    let unknown_terminal = validate_wasm_test_outputs(
        &schema,
        &schema,
        &ack_map,
        vec![wasm_routed_test_output(
            "output",
            WasmAckSidecar {
                rows: Vec::new(),
                acked: vec![WasmAckTokenSet {
                    tokens: vec![WasmAckToken(99)],
                }],
                nacked: Vec::new(),
                message_errors: Vec::new(),
            },
        )],
    )
    .expect_err("a callback cannot acknowledge a token the branch does not hold");
    assert_eq!(
        unknown_terminal.current_context().to_string(),
        "invalid WASM token decision for token 99: terminal ACK token is unknown to this branch"
    );

    for output_relay in ["not a relay", "elsewhere"] {
        let unknown_relay = validate_wasm_test_outputs(
            &schema,
            &schema,
            &ack_map,
            vec![wasm_routed_test_output(
                output_relay,
                WasmAckSidecar {
                    rows: carried_rows.clone(),
                    acked: Vec::new(),
                    nacked: Vec::new(),
                    message_errors: Vec::new(),
                },
            )],
        )
        .expect_err("a callback cannot route output to a relay its processor does not write");
        let WasmOutputError::UnknownOutputRelay {
            output_relay: refused,
        } = unknown_relay.current_context()
        else {
            panic!(
                "an unknown output relay must be named, got {:?}",
                unknown_relay.current_context()
            );
        };
        assert_eq!(refused, output_relay);
    }
}
