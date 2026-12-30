use std::{pin::pin, time::Duration};

use futures_util::FutureExt as _;
use nervix_models::{
    CorrelationTimeoutAction, CorrelationTimeoutPolicy, CorrelatorMatchPolicy, ParseAsType,
    WasmProcessorLimits, WasmRejectedStatePolicy,
};
use nervix_primitives::sync::broadcast;
use nonzero_ext::nonzero;

use super::*;
use crate::{
    runtime::{
        RuntimeEvent,
        test_fixtures::{
            counting_guest::{CountingGuest, GuestBodies},
            node_worker_stack::on_a_node_worker_stack,
        },
    },
    runtime_ack::{AckOutcome, AckSet},
    runtime_schema::{RuntimeValue, test_runtime_row},
};

/// A branch of the test domain whose one processor, `node`, reads relay `incoming` as a test
/// shapes it, with the runtime's events subscribed before the branch runs anything.
struct OneProcessorBranch {
    runtime: Runtime,
    domain: DomainName,
    branch: BranchRuntime,
    events: broadcast::Receiver<RuntimeEvent>,
}

impl OneProcessorBranch {
    async fn new(shape: impl FnOnce(&mut RelayProcessorTemplate)) -> Self {
        Self::with_runtime(Runtime::default(), shape).await
    }

    async fn with_runtime(
        runtime: Runtime,
        shape: impl FnOnce(&mut RelayProcessorTemplate),
    ) -> Self {
        let domain = domain("default");
        install_unpaced_test_domain(&runtime, &domain);
        let node = named::<ModelName>("node");
        let mut template = junction_branch_template(node.as_str(), "incoming");
        let processor = template
            .processors
            .get_mut(&node)
            .assured("the fixture declares its one processor");
        shape(processor);
        if matches!(
            processor.kind,
            ModelKind::Deduplicator
                | ModelKind::Reorderer
                | ModelKind::Correlator
                | ModelKind::WasmProcessor
        ) {
            publish_state_identity(
                &runtime,
                &domain,
                processor.kind,
                processor.processor.clone(),
            );
        }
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
            .assured("the branch instantiates on the test domain")
            .into_inner();
        branch
            .refresh_domain_routing()
            .assured("the test domain publishes its routing");
        let events = runtime.subscribe_events();
        Self {
            runtime,
            domain,
            branch,
            events,
        }
    }

    /// Publishes `schemas` as the relay schemas of the test domain's routing.
    fn route_schemas(&self, schemas: Vec<(&str, Arc<CompiledSchema>)>) {
        let routing = self
            .runtime
            .inner
            .domain_routings
            .get(&self.domain)
            .assured("the test domain publishes its routing")
            .clone();
        let relay_schemas = schemas
            .into_iter()
            .map(|(relay, schema)| (named::<RelayName>(relay), schema))
            .collect();
        routing.store(StdArc::new(DomainRoutingSnapshot {
            relay_schemas,
            ..DomainRoutingSnapshot::default()
        }));
    }

    /// Stops the generation of the domain clock the branch was bound to.
    fn stop_clock(&self) {
        self.runtime
            .domain_clock_lifecycle(&self.domain)
            .assured("the test domain installs its clock")
            .stop(0);
    }

    async fn hand(&mut self, batch: RelayRecordBatch) {
        self.branch
            .execute_processor_input(&named("node"), &named("incoming"), batch)
            .await;
    }

    /// The operation of the branch's one processor.
    fn operation(&mut self) -> &mut RelayProcessorOperationNode {
        let node = self
            .branch
            .processors
            .get_mut(&named::<ModelName>("node"))
            .assured("a branch holds its processor between two events");
        &mut node.operation
    }

    async fn reported(&mut self) -> String {
        let RuntimeEvent::Error(message) = self
            .events
            .recv()
            .await
            .assured("the processor reports the failure to the node's observers");
        message.message
    }
}

fn value_batch(acks: AckSet) -> RelayRecordBatch {
    RelayRecordBatch::single(
        test_schema(&[("value", ParseAsType::I64)]),
        None,
        test_runtime_row([("value".to_string(), RuntimeValue::I64(1))]),
        acks,
    )
    .assured("one test row forms a relay batch")
}

#[nervix_primitives::test]
async fn accepted_work_deduplicator_retains_keys_without_reporting_worker_pressure() {
    let executor = single_worker_executor();
    let runtime = Runtime::with_environment(
        RuntimeEnvironment::transient(executor.clone()),
        RuntimeSettings::default(),
    )
    .assured("the test executor is valid");
    let mut node = OneProcessorBranch::with_runtime(runtime, |processor| {
        processor.kind = ModelKind::Deduplicator;
        let keys = test_inherited_key_plan("value", ParseAsType::I64);
        let program = compile_deduplicator_key_program(
            &named("node"),
            &keys,
            &test_schema(&[("value", ParseAsType::I64)]),
            None,
            offloaded_vm_settings(),
        )
        .assured("the deduplicator key compiles");
        processor.operation = RelayProcessorOperationTemplate::Deduplicator {
            output_routes: RelayProcessorOutputsTemplate { routes: Vec::new() },
            deduplicate_on: keys,
            max_time: Duration::from_secs(60),
            compiled_key_program: Some(program),
        };
    })
    .await;
    let (acks, completed) = AckSet::root();
    accepted_work_after_cpu_room(
        &executor,
        nervix_execution::CpuSemaphore::DataPath,
        node.hand(accepted_large_value_batch(acks)),
    )
    .await;
    assert_no_runtime_events(&mut node.events).await;
    assert_eq!(
        nervix_primitives::time::timeout(Duration::from_secs(5), completed.wait())
            .await
            .assured("the input finishes after admission"),
        AckOutcome::Ack
    );
    let processor = node
        .branch
        .processors
        .get_mut(&named::<ModelName>("node"))
        .assured("the branch still owns its processor");
    let RelayProcessorOperationNode::Deduplicator { keyspace, .. } = &mut processor.operation
    else {
        panic!("the fixture installs a deduplicator");
    };
    assert!(
        !keyspace.reserve_new_key(
            DeduplicatorKey::new(vec![ReorderKeyPart::Int64(1)]),
            node.branch
                .domain_clock
                .snapshot()
                .assured("the domain is running")
                .now(),
            Duration::from_secs(60)
        )
    );
}

/// One input row of a key test: an optional `region` and a `value` that the second key part
/// divides by `divisor`, so a zero divisor fails that key part on this row alone.
struct KeyedRow {
    region: Option<&'static str>,
    value: i64,
    divisor: i64,
}

/// The key parts of every key test, in written order: a field that may hold null, and a
/// division that fails on a zero divisor.
/// The reorderer key of `keyed_row_schema` rows: their region, then their value divided by their
/// divisor, which fails a row whose divisor is zero.
fn keyed_row_key_plan() -> crate::registry::ProcessorKeyPlan {
    test_key_plan(
        "SET region = input.region, quotient = input.value / input.divisor",
        &[
            OptionalTestField {
                name: "region",
                ty: ParseAsType::String,
                optional: true,
            },
            OptionalTestField {
                name: "quotient",
                ty: ParseAsType::I64,
                optional: false,
            },
        ],
    )
}

fn keyed_row_schema() -> Arc<CompiledSchema> {
    test_optional_schema(&[
        OptionalTestField {
            name: "region",
            ty: ParseAsType::String,
            optional: true,
        },
        OptionalTestField {
            name: "value",
            ty: ParseAsType::I64,
            optional: false,
        },
        OptionalTestField {
            name: "divisor",
            ty: ParseAsType::I64,
            optional: false,
        },
    ])
}

/// One batch of `rows`, each with an acknowledgement root of its own, and the completions of
/// those roots in row order.
fn keyed_batch(rows: &[KeyedRow]) -> (RelayRecordBatch, Vec<AckCompletion>) {
    let schema = keyed_row_schema();
    let mut regions = Vec::with_capacity(rows.len());
    let mut values = Vec::with_capacity(rows.len());
    let mut divisors = Vec::with_capacity(rows.len());
    let mut acks = Vec::with_capacity(rows.len());
    let mut completions = Vec::with_capacity(rows.len());
    for row in rows {
        regions.push(row.region);
        values.push(row.value);
        divisors.push(row.divisor);
        let (set, completion) = AckSet::root();
        acks.push(set);
        completions.push(completion);
    }
    let columns: Vec<arrow_array::ArrayRef> = vec![
        StdArc::new(arrow_array::StringArray::from(regions)),
        StdArc::new(arrow_array::Int64Array::from(values)),
        StdArc::new(arrow_array::Int64Array::from(divisors)),
    ];
    let record_batch = arrow_array::RecordBatch::try_new(schema.arrow_schema(), columns)
        .assured("the columns follow the test schema field by field");
    let runtime_batch = RuntimeRecordBatch::from_record_batch(schema.arrow_schema(), record_batch)
        .assured("the batch was built from the schema it is checked against");
    let metadata =
        RecordMetadataColumns::from_rows(rows.iter().map(|_| RuntimeRecordMetadata::test()));
    let batch = RelayRecordBatch::from_runtime_batch(schema, None, runtime_batch, metadata, acks)
        .assured("every row has its acknowledgement and metadata");
    (batch, completions)
}

/// The outcome of every row's acknowledgement, in row order, once each has resolved.
async fn outcomes(completions: Vec<AckCompletion>) -> Vec<AckOutcome> {
    let mut outcomes = Vec::with_capacity(completions.len());
    for completion in completions {
        let outcome = nervix_primitives::time::timeout(Duration::from_secs(5), completion.wait())
            .await
            .assured("every row of the batch resolves while the processor handles it");
        outcomes.push(outcome);
    }
    outcomes
}

/// Whether `outcome` refuses its row with the division-by-zero side error of `program`, the
/// node and key clause that names it, as every side error's message does.
fn refused_for_division_by_zero(outcome: &AckOutcome, program: &str) -> bool {
    let AckOutcome::NoAck(reason) = outcome else {
        return false;
    };
    reason.starts_with(&format!("{program} side error division_by_zero: "))
}

#[nervix_primitives::test]
async fn a_row_whose_deduplication_key_fails_is_refused_alone_and_a_null_key_part_stays_a_key() {
    let mut node = OneProcessorBranch::new(|processor| {
        processor.kind = ModelKind::Deduplicator;
        let keys = test_key_plan(
            "SET region = input.region, value = input.value / input.divisor",
            &[
                OptionalTestField {
                    name: "region",
                    ty: ParseAsType::String,
                    optional: true,
                },
                OptionalTestField {
                    name: "value",
                    ty: ParseAsType::I64,
                    optional: false,
                },
            ],
        );
        let program = compile_deduplicator_key_program(
            &named("node"),
            &keys,
            &keyed_row_schema(),
            None,
            nervix_vm::VmSettings::default(),
        )
        .assured("the deduplicator key compiles");
        processor.operation = RelayProcessorOperationTemplate::Deduplicator {
            output_routes: RelayProcessorOutputsTemplate { routes: Vec::new() },
            deduplicate_on: keys,
            max_time: Duration::from_secs(60),
            compiled_key_program: Some(program),
        };
    })
    .await;
    let (batch, completions) = keyed_batch(&[
        // Key [null, 2]: a null part is a value, so the row is kept and remembered.
        KeyedRow {
            region: None,
            value: 4,
            divisor: 2,
        },
        // The second part fails.
        KeyedRow {
            region: None,
            value: 6,
            divisor: 0,
        },
        // A repeat of the first row, dropped as a duplicate.
        KeyedRow {
            region: None,
            value: 4,
            divisor: 2,
        },
        // Another record whose second part fails: never a repeat of the earlier failure.
        KeyedRow {
            region: None,
            value: 8,
            divisor: 0,
        },
        KeyedRow {
            region: Some("west"),
            value: 9,
            divisor: 3,
        },
    ]);

    node.hand(batch).await;

    let outcomes = outcomes(completions).await;
    assert_eq!(outcomes[0], AckOutcome::Ack, "{outcomes:?}");
    assert_eq!(outcomes[2], AckOutcome::Ack, "{outcomes:?}");
    assert_eq!(outcomes[4], AckOutcome::Ack, "{outcomes:?}");
    for failed in [1, 3] {
        assert!(
            refused_for_division_by_zero(&outcomes[failed], "deduplicator 'node' DEDUPLICATE ON"),
            "row {failed} must fail alone with its key's error: {outcomes:?}"
        );
    }
    for _ in [1, 3] {
        let reported = node.reported().await;
        assert!(
            reported.starts_with(
                "deduplicator 'node' message error in domain 'default': deduplicator 'node' \
                 DEDUPLICATE ON side error division_by_zero: "
            ),
            "{reported}"
        );
    }
    let now = node
        .branch
        .domain_clock
        .snapshot()
        .assured("the domain is running")
        .now();
    let processor = node
        .branch
        .processors
        .get_mut(&named::<ModelName>("node"))
        .assured("the branch still owns its processor");
    let RelayProcessorOperationNode::Deduplicator { keyspace, .. } = &mut processor.operation
    else {
        panic!("the fixture installs a deduplicator");
    };
    let remembered = |parts: Vec<ReorderKeyPart>| DeduplicatorKey::new(parts);
    assert!(
        !keyspace.reserve_new_key(
            remembered(vec![ReorderKeyPart::Null, ReorderKeyPart::Int64(2)]),
            now,
            Duration::from_secs(60)
        ),
        "a key with a null part is remembered like any other key"
    );
    assert!(
        !keyspace.reserve_new_key(
            remembered(vec![
                ReorderKeyPart::Utf8("west".to_string()),
                ReorderKeyPart::Int64(3)
            ]),
            now,
            Duration::from_secs(60)
        ),
        "the row after the failures keeps its key"
    );
    assert!(
        keyspace.reserve_new_key(
            remembered(vec![ReorderKeyPart::Null, ReorderKeyPart::Null]),
            now,
            Duration::from_secs(60)
        ),
        "a failed key reserves nothing, not even a key of nulls"
    );
}

#[nervix_primitives::test]
async fn a_row_whose_order_key_fails_is_refused_alone_and_never_held() {
    let mut node = OneProcessorBranch::new(|processor| {
        processor.kind = ModelKind::Reorderer;
        let order_by = keyed_row_key_plan();
        let program = compile_reorderer_program(
            &named("node"),
            &order_by,
            &keyed_row_schema(),
            None,
            nervix_vm::VmSettings::default(),
        )
        .assured("the reorderer key compiles");
        processor.operation = RelayProcessorOperationTemplate::Reorderer {
            output_routes: RelayProcessorOutputsTemplate {
                routes: vec![RelayProcessorOutputTemplate {
                    output_relay: named("ordered"),
                    construction: nervix_models::RouteConstruction::default(),
                    // The route holds what it takes for longer than the test runs.
                    flush_policy: Some(RuntimeFlushPolicy::Each {
                        interval: Duration::from_secs(3600),
                        max_batch_size: 1024 * 1024,
                    }),
                    compiled_program: None,
                }],
            },
            held_schemas: Arc::new(HeldRowSchemas::new(keyed_row_schema(), &order_by)),
            order_by,
            max_time: Duration::from_secs(3600),
            compiled_program: Some(program),
        };
    })
    .await;
    let (batch, mut completions) = keyed_batch(&[
        KeyedRow {
            region: None,
            value: 6,
            divisor: 0,
        },
        KeyedRow {
            region: None,
            value: 4,
            divisor: 2,
        },
        KeyedRow {
            region: Some("west"),
            value: 9,
            divisor: 3,
        },
        KeyedRow {
            region: None,
            value: 8,
            divisor: 0,
        },
    ]);
    let held = vec![completions.remove(2), completions.remove(1)];

    node.hand(batch).await;

    let refused = outcomes(completions).await;
    for outcome in &refused {
        assert!(
            refused_for_division_by_zero(outcome, "reorderer 'node' BY"),
            "a row whose order key fails is refused alone: {refused:?}"
        );
    }
    for _ in &refused {
        let reported = node.reported().await;
        assert!(
            reported.starts_with(
                "reorderer 'node' message error in domain 'default': reorderer 'node' BY side \
                 error division_by_zero: "
            ),
            "{reported}"
        );
    }
    assert_eq!(
        reorderer_held_rows(&node),
        2,
        "only the rows whose order key computed wait for release"
    );

    let (batch, completions) = keyed_batch(&[
        KeyedRow {
            region: Some("east"),
            value: 1,
            divisor: 0,
        },
        KeyedRow {
            region: None,
            value: 2,
            divisor: 0,
        },
    ]);
    node.hand(batch).await;

    let refused = outcomes(completions).await;
    for outcome in &refused {
        assert!(
            refused_for_division_by_zero(outcome, "reorderer 'node' BY"),
            "every row of a batch whose order keys all fail is refused: {refused:?}"
        );
    }
    for _ in &refused {
        let reported = node.reported().await;
        assert!(
            reported.starts_with(
                "reorderer 'node' message error in domain 'default': reorderer 'node' BY side \
                 error division_by_zero: "
            ),
            "{reported}"
        );
    }
    assert_eq!(
        reorderer_held_rows(&node),
        2,
        "a batch whose order keys all fail leaves nothing to wait for release"
    );
    // The held rows resolve only when their route releases them, which this test never asks.
    drop(held);
}

/// Every row the fixture's reorderer holds for release, across its output buffers.
fn reorderer_held_rows(node: &OneProcessorBranch) -> u64 {
    let processor = node
        .branch
        .processors
        .get(&named::<ModelName>("node"))
        .assured("the branch still owns its processor");
    let RelayProcessorOperationNode::Reorderer { output_buffers, .. } = &processor.operation else {
        panic!("the fixture installs a reorderer");
    };
    output_buffers
        .iter()
        .map(ReordererOutputBuffer::held_rows)
        .sum::<u64>()
}

/// A key that ends with its unit leaves nothing held: the branch's finalizing flush releases every
/// row its reorderer holds, though neither MAX TIME nor the route's flush is due, and answers each
/// row's acknowledgement as the release dispatches it.
#[nervix_primitives::test]
async fn rows_held_under_an_ending_key_are_released_by_the_finalizing_flush() {
    let mut node = OneProcessorBranch::new(|processor| {
        processor.kind = ModelKind::Reorderer;
        let order_by = test_inherited_key_plan("value", ParseAsType::I64);
        let program = compile_reorderer_program(
            &named("node"),
            &order_by,
            &test_schema(&[("value", ParseAsType::I64)]),
            None,
            nervix_vm::VmSettings::default(),
        )
        .assured("the reorderer key compiles");
        let mut route = pass_through_route("ordered");
        route.flush_policy = Some(RuntimeFlushPolicy::Each {
            interval: Duration::from_secs(3600),
            max_batch_size: 1024 * 1024,
        });
        processor.operation = RelayProcessorOperationTemplate::Reorderer {
            output_routes: RelayProcessorOutputsTemplate {
                routes: vec![route],
            },
            held_schemas: Arc::new(HeldRowSchemas::new(
                test_schema(&[("value", ParseAsType::I64)]),
                &order_by,
            )),
            order_by,
            max_time: Duration::from_secs(3600),
            compiled_program: Some(program),
        };
    })
    .await;
    let (acks, completion) = AckSet::root();
    node.hand(value_batch(acks)).await;
    assert_eq!(reorderer_held_rows(&node), 1);
    let snapshot = node
        .branch
        .domain_clock
        .snapshot()
        .assured("the test domain is running");
    // A force flush that keeps the key keeps the row: it is due neither by MAX TIME nor by the
    // route's flush.
    node.branch.force_flush(UnitCourse::RunsOn, &snapshot).await;
    assert_eq!(reorderer_held_rows(&node), 1);

    node.branch.force_flush(UnitCourse::Ends, &snapshot).await;
    assert_eq!(
        reorderer_held_rows(&node),
        0,
        "the ending key releases the row"
    );
    let outcome = completion.wait().await;
    assert!(
        !matches!(outcome, AckOutcome::NoAck(ref reason) if reason.contains("cut")),
        "the released row is dispatched, not cut: {outcome:?}"
    );
}

#[nervix_primitives::test]
async fn reorderer_deadline_failure_removes_the_rows_whose_acks_it_answers() {
    let mut node = OneProcessorBranch::new(|processor| {
        processor.kind = ModelKind::Reorderer;
        let order_by = test_inherited_key_plan("value", ParseAsType::I64);
        let program = compile_reorderer_program(
            &named("node"),
            &order_by,
            &test_schema(&[("value", ParseAsType::I64)]),
            None,
            nervix_vm::VmSettings::default(),
        )
        .assured("the reorderer key compiles");
        let mut route = pass_through_route("ordered");
        route.flush_policy = Some(RuntimeFlushPolicy::Each {
            interval: Duration::from_secs(3600),
            max_batch_size: 1024 * 1024,
        });
        processor.operation = RelayProcessorOperationTemplate::Reorderer {
            output_routes: RelayProcessorOutputsTemplate {
                routes: vec![route],
            },
            held_schemas: Arc::new(HeldRowSchemas::new(
                test_schema(&[("value", ParseAsType::I64)]),
                &order_by,
            )),
            order_by,
            max_time: Duration::from_secs(3600),
            compiled_program: Some(program),
        };
    })
    .await;
    let (acks, completion) = AckSet::root();
    node.hand(value_batch(acks)).await;
    assert_eq!(reorderer_held_rows(&node), 1);
    let snapshot = node
        .branch
        .domain_clock
        .snapshot()
        .assured("the test domain is running before its clock stops");
    node.stop_clock();
    node.branch.tick(UnitCourse::RunsOn, &snapshot).await;

    assert_eq!(reorderer_held_rows(&node), 0);
    assert!(matches!(completion.wait().await, AckOutcome::NoAck(_)));
}

/// A branch whose guest keeps every input it takes in and fails from its second flush on, so the
/// answer of an input it keeps tells how often the guest was asked to flush.
async fn branch_of_a_keeping_guest() -> OneProcessorBranch {
    // The guest notes its first flush in memory that no envelope of the host reaches.
    let bodies = GuestBodies {
        load: "i32.const 0",
        dump: "i32.const 0",
        flush: "(if (i32.load (i32.const 65000)) (then unreachable)) (i32.store (i32.const 65000) \
                (i32.const 1)) (i32.const 0)",
    };
    let CountingGuest { compiled, .. } =
        CountingGuest::compile_bodies(&Executor::default(), bodies).await;
    let node = OneProcessorBranch::new(|processor| {
        processor.kind = ModelKind::WasmProcessor;
        processor.operation = RelayProcessorOperationTemplate::WasmProcessor {
            output_routes: RelayProcessorOutputsTemplate {
                routes: vec![pass_through_route("kept")],
            },
            resource: named("guests"),
            resource_version: 1,
            file: "keeping.wasm".to_string(),
            limits: WasmProcessorLimits {
                max_fuel: nonzero!(1_000_000u64),
                max_memory_bytes: nonzero!(1_048_576u64),
                max_table_elements: 0,
            },
            rejected_state_policy: WasmRejectedStatePolicy::Preserve,
            compiled: Some(compiled),
        };
    })
    .await;
    let schema = test_schema(&[("value", ParseAsType::I64)]);
    node.route_schemas(vec![("incoming", schema.clone()), ("kept", schema)]);
    node
}

/// Once a unit moved away, its guest's saved state is the last word of it, so the last flush of the
/// unit leaves the guest alone. It asks the guest only if input or a timeout ran it after its last
/// flush, because the guest can then hold rows nobody else has.
#[test]
fn the_guest_of_a_moved_unit_is_asked_to_flush_only_if_it_ran_since_its_last_flush() {
    on_a_node_worker_stack(async {
        let mut node = branch_of_a_keeping_guest().await;
        let snapshot = node
            .branch
            .domain_clock
            .snapshot()
            .assured("the test domain is running");
        let (acks, completion) = AckSet::root();
        let mut answer = pin!(completion.wait());
        node.hand(value_batch(acks)).await;
        assert!(
            node.operation().has_unflushed_guest(),
            "the guest took a row in and was not asked to flush since"
        );

        node.branch
            .force_flush(UnitCourse::HandedOver, &snapshot)
            .await;
        assert!(
            !node.operation().has_unflushed_guest(),
            "the guest was asked, whatever it kept"
        );
        node.branch
            .force_flush(UnitCourse::HandedOver, &snapshot)
            .await;
        assert!(
            answer.as_mut().now_or_never().is_none(),
            "nothing ran the guest since its first flush, so it was not asked a second time"
        );

        let RelayProcessorOperationNode::WasmProcessor {
            instance: Some(live),
            ..
        } = node.operation()
        else {
            panic!("the branch keeps the guest it started for the row");
        };
        live.runs_a_timeout();
        assert!(
            !node.operation().has_unflushed_guest(),
            "a move waits for no guest that only a timeout ran"
        );
        node.branch
            .force_flush(UnitCourse::HandedOver, &snapshot)
            .await;
        let AckOutcome::NoAck(reason) = answer.await else {
            panic!("the guest's second flush fails the row it keeps");
        };
        assert!(
            reason.contains("node"),
            "the answer names the processor whose guest failed: {reason}"
        );
    });
}

fn text_batch(acks: AckSet) -> RelayRecordBatch {
    RelayRecordBatch::single(
        test_schema(&[("value", ParseAsType::String)]),
        None,
        test_runtime_row([("value".to_string(), RuntimeValue::String("one".to_string()))]),
        acks,
    )
    .assured("one test row forms a relay batch")
}

/// Hands one batch to a branch whose one processor `shape` configures, and returns the runtime
/// event the processor reported together with the outcome of the batch's acknowledgements.
async fn report_of_one_batch(
    shape: impl FnOnce(&mut RelayProcessorTemplate),
) -> (String, AckOutcome) {
    let mut node = OneProcessorBranch::new(shape).await;
    let (acks, completion) = AckSet::root();
    node.hand(value_batch(acks)).await;
    (node.reported().await, completion.wait().await)
}

/// A route that passes its input unchanged to `relay`, without a program or a flush policy.
fn pass_through_route(relay: &str) -> RelayProcessorOutputTemplate {
    RelayProcessorOutputTemplate {
        output_relay: named(relay),
        construction: nervix_models::RouteConstruction::default(),
        flush_policy: None,
        compiled_program: None,
    }
}

fn junction_to(relay: &str) -> RelayProcessorOperationTemplate {
    RelayProcessorOperationTemplate::Junction {
        output_routes: RelayProcessorOutputsTemplate {
            routes: vec![pass_through_route(relay)],
        },
    }
}

fn correlator(left: &str, right: &str) -> RelayProcessorOperationTemplate {
    RelayProcessorOperationTemplate::Correlator {
        output_routes: RelayProcessorOutputsTemplate { routes: Vec::new() },
        left_relays: vec![named(left)],
        right_relays: vec![named(right)],
        correlate_by: value_correlation_key(),
        match_policy: CorrelatorMatchPolicy::Latest,
        max_time: Duration::from_secs(60),
        timeout_policy: CorrelationTimeoutPolicy {
            left: CorrelationTimeoutAction::Drop,
            right: CorrelationTimeoutAction::Drop,
        },
        compiled_key_programs: None,
        compiled_output_programs: Vec::new(),
        state_layout: Some(value_state_layout()),
    }
}

/// The layout every correlator fixture saves its waiting records by: both sides and the key hold
/// one `value`, and the records observe no materialized relay.
fn value_state_layout() -> Arc<CorrelatorStateLayout> {
    let value = test_schema(&[("value", ParseAsType::I64)]);
    Arc::new(CorrelatorStateLayout::new(&value, &value, &value, []))
}

/// The key every correlator fixture pairs by: both sides inherit `value`.
fn value_correlation_key() -> crate::registry::CorrelationKeyPlan {
    test_correlation_key_plan(
        "INHERIT value",
        "INHERIT value",
        &[OptionalTestField {
            name: "value",
            ty: ParseAsType::I64,
            optional: false,
        }],
    )
}

#[nervix_primitives::test]
async fn an_input_filter_without_its_program_fails_the_batch_as_an_internal_error() {
    let (message, outcome) = report_of_one_batch(|processor| {
        processor
            .from_where
            .insert(named("incoming"), expression("input.value > 0"));
    })
    .await;

    let expected = "junction 'node' internal error in domain 'default': the FROM WHERE program is \
                    not prepared";
    assert_eq!(message, expected);
    assert_eq!(outcome, AckOutcome::NoAck(expected.to_string()));
}

#[nervix_primitives::test]
async fn a_reorderer_without_its_by_program_fails_the_batch_as_an_internal_error() {
    let (message, outcome) = report_of_one_batch(|processor| {
        processor.kind = ModelKind::Reorderer;
        let order_by = test_inherited_key_plan("value", ParseAsType::I64);
        processor.operation = RelayProcessorOperationTemplate::Reorderer {
            output_routes: RelayProcessorOutputsTemplate { routes: Vec::new() },
            held_schemas: Arc::new(HeldRowSchemas::new(
                test_schema(&[("value", ParseAsType::I64)]),
                &order_by,
            )),
            order_by,
            max_time: Duration::from_secs(60),
            compiled_program: None,
        };
    })
    .await;

    let expected =
        "reorderer 'node' internal error in domain 'default': the BY program is not prepared";
    assert_eq!(message, expected);
    assert_eq!(outcome, AckOutcome::NoAck(expected.to_string()));
}

#[nervix_primitives::test]
async fn a_correlator_input_from_neither_side_fails_the_batch_as_an_internal_error() {
    let (message, outcome) = report_of_one_batch(|processor| {
        processor.kind = ModelKind::Correlator;
        processor.operation = correlator("left_profiles", "right_profiles");
    })
    .await;

    let expected = "correlator 'node' internal error in domain 'default': received input from \
                    relay 'incoming', which is on neither of its sides";
    assert_eq!(message, expected);
    assert_eq!(outcome, AckOutcome::NoAck(expected.to_string()));
}

#[nervix_primitives::test]
async fn a_correlator_without_its_key_programs_fails_the_batch_as_an_internal_error() {
    let (message, outcome) = report_of_one_batch(|processor| {
        processor.kind = ModelKind::Correlator;
        processor.operation = correlator("incoming", "right_profiles");
    })
    .await;

    let expected = "correlator 'node' internal error in domain 'default': the CORRELATE BY LEFT \
                    program is not prepared";
    assert_eq!(message, expected);
    assert_eq!(outcome, AckOutcome::NoAck(expected.to_string()));
}

#[nervix_primitives::test]
async fn a_processor_whose_domain_clock_stopped_fails_the_batch_as_an_internal_error() {
    let mut node = OneProcessorBranch::new(|_| {}).await;
    node.stop_clock();
    let (acks, completion) = AckSet::root();

    node.hand(value_batch(acks)).await;

    let expected = "junction 'node' internal error in domain 'default': could not read the domain \
                    execution time: domain 'default' clock generation 0 is stopped";
    assert_eq!(node.reported().await, expected);
    assert_eq!(
        completion.wait().await,
        AckOutcome::NoAck(expected.to_string())
    );
}

#[nervix_primitives::test]
async fn a_route_to_a_relay_without_a_schema_fails_the_batch_as_an_internal_error() {
    let (message, outcome) = report_of_one_batch(|processor| {
        processor.operation = junction_to("outgoing");
    })
    .await;

    let expected = "junction 'node' internal error in domain 'default': stream 'outgoing' schema \
                    is not instantiated in domain 'default'";
    assert_eq!(message, expected);
    assert_eq!(outcome, AckOutcome::NoAck(expected.to_string()));
}

#[nervix_primitives::test]
async fn a_route_whose_relay_needs_a_field_the_input_lacks_fails_the_batch() {
    let mut node = OneProcessorBranch::new(|processor| {
        processor.operation = junction_to("outgoing");
    })
    .await;
    node.route_schemas(vec![(
        "outgoing",
        test_schema(&[("value", ParseAsType::I64), ("note", ParseAsType::String)]),
    )]);
    let (acks, completion) = AckSet::root();

    node.hand(value_batch(acks)).await;

    let message = node.reported().await;
    assert!(
        message.starts_with(
            "junction 'node' internal error in domain 'default': failed to project output relay \
             'outgoing': "
        ),
        "{message}"
    );
    assert_eq!(completion.wait().await, AckOutcome::NoAck(message));
}

#[nervix_primitives::test]
async fn a_route_its_branch_cannot_deliver_to_fails_the_batch_as_an_internal_error() {
    let mut node = OneProcessorBranch::new(|processor| {
        processor.operation = junction_to("outgoing");
    })
    .await;
    node.route_schemas(vec![(
        "outgoing",
        test_schema(&[("value", ParseAsType::I64)]),
    )]);
    let (acks, completion) = AckSet::root();

    node.hand(value_batch(acks)).await;

    let expected = "junction 'node' internal error in domain 'default': failed to forward output \
                    to relay 'outgoing': this branch holds no part of the relay";
    assert_eq!(node.reported().await, expected);
    assert_eq!(
        completion.wait().await,
        AckOutcome::NoAck(expected.to_string())
    );
}

#[nervix_primitives::test]
async fn a_buffered_route_refused_during_force_flush_answers_its_input() {
    let mut node = OneProcessorBranch::new(|processor| {
        let mut route = pass_through_route("outgoing");
        route.flush_policy = Some(RuntimeFlushPolicy::Each {
            interval: Duration::from_secs(3600),
            max_batch_size: 1024 * 1024,
        });
        processor.operation = RelayProcessorOperationTemplate::Junction {
            output_routes: RelayProcessorOutputsTemplate {
                routes: vec![route],
            },
        };
    })
    .await;
    node.route_schemas(vec![(
        "outgoing",
        test_schema(&[("value", ParseAsType::I64)]),
    )]);
    let (acks, completion) = AckSet::root();
    node.hand(value_batch(acks)).await;

    let snapshot = node
        .branch
        .domain_clock
        .snapshot()
        .assured("the test domain clock is running");
    node.branch.force_flush(UnitCourse::RunsOn, &snapshot).await;

    let expected = "junction 'node' internal error in domain 'default': failed to forward output \
                    to relay 'outgoing': this branch holds no part of the relay";
    assert_eq!(node.reported().await, expected);
    assert_eq!(
        completion.wait().await,
        AckOutcome::NoAck(expected.to_string())
    );
}

#[nervix_primitives::test]
async fn one_forward_failure_does_not_abandon_the_next_processor_route() {
    let mut node = OneProcessorBranch::new(|processor| {
        processor.operation = RelayProcessorOperationTemplate::Junction {
            output_routes: RelayProcessorOutputsTemplate {
                routes: vec![pass_through_route("first"), pass_through_route("second")],
            },
        };
    })
    .await;
    let schema = test_schema(&[("value", ParseAsType::I64)]);
    node.route_schemas(vec![("first", schema.clone()), ("second", schema)]);
    let (acks, completion) = AckSet::root();
    node.hand(value_batch(acks)).await;

    let first = node.reported().await;
    assert!(first.contains("relay 'first'"), "{first}");
    let second = node.reported().await;
    assert!(
        second.contains("relay 'second'"),
        "the second route must report its own failed forward: {second}"
    );
    assert!(matches!(completion.wait().await, AckOutcome::NoAck(_)));
}

#[nervix_primitives::test]
async fn second_route_failure_answers_the_rows_already_handed_to_the_first_relay() {
    let runtime = Runtime::default();
    let domain = domain("default");
    install_unpaced_test_domain(&runtime, &domain);
    let schema = test_schema(&[("value", ParseAsType::I64)]);
    let first_relay = named::<RelayName>("first");
    let second_relay = named::<RelayName>("second");
    let first_services = test_relay_boundary_services();
    let first_metrics = runtime.inner.metrics.resolve_relay_metrics(
        &domain,
        &first_relay,
        Unit::SINGLE,
        None,
        crate::runtime::relay_boundary::RELAY_BUFFER_DIRECTION_CONCRETE,
        None,
    );
    let (mut first_receiver, _first_buffer) =
        first_services.activate_owner_buffer(Unit::SINGLE, first_metrics);
    let routing = runtime
        .inner
        .domain_routings
        .get(&domain)
        .assured("the test domain publishes routing")
        .clone();
    routing.store(StdArc::new(DomainRoutingSnapshot {
        relay_schemas: [
            (first_relay.clone(), schema.clone()),
            (second_relay.clone(), schema.clone()),
        ]
        .into_iter()
        .collect(),
        relay_services: [(first_relay.clone(), first_services.clone())]
            .into_iter()
            .collect(),
        ..DomainRoutingSnapshot::default()
    }));

    let mut template = junction_branch_template("node", "incoming");
    template.relays.insert(
        first_relay.clone(),
        RelayProcessorRelayTemplate {
            services: first_services,
        },
    );
    let processor = template
        .processors
        .get_mut(&named::<ModelName>("node"))
        .assured("the fixture declares its junction");
    let route = |relay: &RelayName, predicate: &str| {
        let construction = construction(predicate);
        let compiled_program = compile_processor_output_filter_map_program(
            &named("node"),
            &[named("incoming")],
            relay,
            &construction,
            RuntimeVmSchemaPair {
                input: schema.arrow_schema(),
                input_sensitivity: VmSchemaSensitivity::default(),
                output: schema.arrow_schema(),
                output_sensitivity: VmSchemaSensitivity::default(),
            },
            None,
            RuntimeVmCompileContext {
                settings: nervix_vm::VmSettings::default(),
                available_materialized_streams: &HashMap::default(),
                available_lookups: &HashMap::default(),
                current_parametrization: &ResolvedParametrization::unparametrized(),
                udfs: None,
            },
        )
        .assured("the selected route compiles")
        .assured("the selected route has a program");
        RelayProcessorOutputTemplate {
            output_relay: relay.clone(),
            construction,
            flush_policy: None,
            compiled_program: Some(compiled_program),
        }
    };
    processor.operation = RelayProcessorOperationTemplate::Junction {
        output_routes: RelayProcessorOutputsTemplate {
            routes: vec![
                route(&first_relay, "INHERIT ALL WHERE output.value = 1"),
                route(&second_relay, "INHERIT ALL WHERE output.value = 2"),
            ],
        },
    };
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
        .assured("the selected junction instantiates")
        .into_inner();
    branch
        .refresh_domain_routing()
        .assured("the relay schemas and first relay resolve");
    let (first_acks, first_completion) = AckSet::root();
    let (second_acks, second_completion) = AckSet::root();
    let batch = RelayRecordBatch::from_messages(
        schema,
        vec![
            RelayMessage {
                key: None,
                record: test_runtime_row([("value".to_string(), RuntimeValue::I64(1))]),
                acks: first_acks,
            },
            RelayMessage {
                key: None,
                record: test_runtime_row([("value".to_string(), RuntimeValue::I64(2))]),
                acks: second_acks,
            },
        ],
    )
    .assured("the fixture carries both rows and acknowledgement roots");
    branch
        .execute_processor_input(&named("node"), &named("incoming"), batch)
        .await;
    first_receiver
        .recv()
        .await
        .assured("the first relay owner receives its selected row")
        .ack_success();

    assert_eq!(
        nervix_primitives::time::timeout(Duration::from_secs(5), first_completion.wait())
            .await
            .assured("the handed-on row must finish"),
        AckOutcome::Ack
    );
    assert!(matches!(
        second_completion.wait().await,
        AckOutcome::NoAck(_)
    ));
}

#[nervix_primitives::test]
async fn collected_input_that_does_not_concatenate_fails_as_one_internal_error() {
    let mut node = OneProcessorBranch::new(|processor| {
        processor.input_collect_policies.insert(
            named("incoming"),
            RuntimeInputCollectPolicy {
                interval: Duration::from_secs(60),
                max_batch_size: None,
            },
        );
    })
    .await;
    let (first, first_completion) = AckSet::root();
    let (second, second_completion) = AckSet::root();
    node.hand(value_batch(first)).await;
    node.hand(text_batch(second)).await;

    node.branch
        .flush_processor_collected_inputs(&named("node"))
        .await;

    let message = node.reported().await;
    assert!(
        message.starts_with(
            "junction 'node' internal error in domain 'default': failed to concatenate collected \
             input from relay 'incoming': "
        ),
        "{message}"
    );
    assert_eq!(
        first_completion.wait().await,
        AckOutcome::NoAck(message.clone())
    );
    assert_eq!(second_completion.wait().await, AckOutcome::NoAck(message));
}

/// A correlator shaped as the registry plans one: its timeout relays are not among its
/// routes, which name only the relays its matched records are constructed for.
fn correlator_with_timeout_relays(
    processor: &mut RelayProcessorTemplate,
    timeout_policy: CorrelationTimeoutPolicy,
) {
    let value_schema = test_schema(&[("value", ParseAsType::I64)]);
    let key_programs = compile_correlator_key_programs(
        &named("node"),
        &value_correlation_key(),
        &value_schema,
        &value_schema,
        None,
        nervix_vm::VmSettings::default(),
    )
    .assured("the fixture's CORRELATE BY compiles");
    processor.kind = ModelKind::Correlator;
    processor.operation = RelayProcessorOperationTemplate::Correlator {
        output_routes: RelayProcessorOutputsTemplate {
            routes: vec![pass_through_route("paired")],
        },
        left_relays: vec![named("incoming")],
        right_relays: vec![named("right_profiles")],
        correlate_by: value_correlation_key(),
        match_policy: CorrelatorMatchPolicy::Latest,
        max_time: Duration::ZERO,
        timeout_policy,
        compiled_key_programs: Some(key_programs),
        compiled_output_programs: vec![None],
        state_layout: Some(value_state_layout()),
    };
}

#[nervix_primitives::test]
async fn a_correlator_branch_resolves_sent_metrics_for_its_timeout_relays_beside_its_routes() {
    let node = OneProcessorBranch::new(|processor| {
        correlator_with_timeout_relays(
            processor,
            CorrelationTimeoutPolicy {
                left: CorrelationTimeoutAction::SendTo {
                    relay: named("expired"),
                },
                right: CorrelationTimeoutAction::SendTo {
                    relay: named("unclaimed"),
                },
            },
        );
    })
    .await;

    let outputs = node
        .branch
        .metrics
        .processor_outputs
        .get(&named::<ModelName>("node"))
        .assured("the branch resolves output metrics for its one processor");
    let mut relays = outputs.keys().map(RelayName::as_str).collect::<Vec<_>>();
    relays.sort_unstable();
    assert_eq!(relays, ["expired", "paired", "unclaimed"]);
}

/// The share of a record that waits for its partner stays active, so the drain of a paused domain
/// learns only from the branch that the record waits. A resting window can have left the partner.
#[nervix_primitives::test]
async fn a_correlator_branch_shows_its_unit_the_record_that_waits_for_a_partner() {
    let mut node = OneProcessorBranch::new(|processor| {
        correlator_with_timeout_relays(
            processor,
            CorrelationTimeoutPolicy {
                left: CorrelationTimeoutAction::Drop,
                right: CorrelationTimeoutAction::Drop,
            },
        );
    })
    .await;
    let counters = Arc::new(NodeQuiesceCounters::default());
    let mut gauges = BranchQuiesceGauges::new(counters.clone());

    node.hand(value_batch(AckSet::empty())).await;
    gauges.observe(&node.branch, &named("node"), UnitCourse::RunsOn);
    assert!(
        !counters.holds_waiting_record(),
        "nobody waits for a record of a DETACHED input"
    );

    let (acks, completion) = AckSet::root();
    node.hand(value_batch(acks)).await;
    gauges.observe(&node.branch, &named("node"), UnitCourse::RunsOn);
    assert!(counters.holds_waiting_record());

    let snapshot = node
        .branch
        .domain_clock
        .snapshot()
        .assured("the test domain's clock is running");
    node.branch.tick(UnitCourse::RunsOn, &snapshot).await;
    gauges.observe(&node.branch, &named("node"), UnitCourse::RunsOn);
    assert!(
        !counters.holds_waiting_record(),
        "both records waited as long as they may"
    );
    assert_eq!(completion.wait().await, AckOutcome::Ack);
}

#[nervix_primitives::test]
async fn a_correlator_timeout_its_branch_cannot_deliver_fails_as_an_internal_error() {
    let value_schema = test_schema(&[("value", ParseAsType::I64)]);
    let mut node = OneProcessorBranch::new(|processor| {
        correlator_with_timeout_relays(
            processor,
            CorrelationTimeoutPolicy {
                left: CorrelationTimeoutAction::SendTo {
                    relay: named("expired"),
                },
                right: CorrelationTimeoutAction::Drop,
            },
        );
    })
    .await;
    node.route_schemas(vec![("expired", value_schema)]);
    let (acks, completion) = AckSet::root();
    node.hand(value_batch(acks)).await;
    let snapshot = node
        .branch
        .domain_clock
        .snapshot()
        .assured("the test domain's clock is running");

    node.branch.tick(UnitCourse::RunsOn, &snapshot).await;

    let expected = "correlator 'node' internal error in domain 'default': failed to forward the \
                    timeout message to relay 'expired': this branch holds no part of the relay";
    assert_eq!(node.reported().await, expected);
    assert_eq!(
        completion.wait().await,
        AckOutcome::NoAck(expected.to_string())
    );
}
