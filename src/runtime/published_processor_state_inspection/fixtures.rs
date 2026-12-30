//! A deduplicator and a window processor as one test runtime runs them, and what their branches
//! publish.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** The installed plans of both, the columns of their tables, and the keys and windows a
//!   test publishes in place of a branch task.
//! - **Depends on.** The page reader's fixtures, the production plans and published states.
//! - **Must not know.** What a page or a count shows of them.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{ops::Range, time::Duration};

use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use nervix_models::{ModelKind, ModelName, ParseAsType, SchemaField};
use nervix_vm::window::argument_snapshot_column;

use super::*;
use crate::{
    runtime::{
        CompiledSchema, DeduplicatorKey, OptionalTestField, RelayProcessorOutputsTemplate,
        ReorderKeyPart, WindowCopy, WindowProcessorState, WindowSavePace,
        deduplicator::{PublishedDeduplicatorKey, compile_deduplicator_key_program},
        named,
        state_table_read::fixtures::{TableNode, column, tenant},
        test_fixtures::compile_window_aggregate_for_test,
        test_key_plan, test_optional_schema, test_schema, window_aggregate,
        window_state::{
            ReplicatedWindowProcessorState, SealedWindowSnapshot, WindowEntrySnapshot,
            encode_window_processor_snapshot,
        },
    },
    runtime_schema::{
        RuntimeRecordBatch, RuntimeRecordMetadata, RuntimeRow, RuntimeValue, test_runtime_row,
    },
};

/// How long the test deduplicators remember an order. Tests keep minutes away from it on both
/// sides.
pub(super) const REMEMBERED: Duration = Duration::from_secs(60 * 60);

/// How long the test windows keep a row.
pub(super) const WIDTH: Duration = Duration::from_secs(1);

/// The branch lifetime the test windows belong to.
pub(super) const INCARNATION: u64 = 7;

/// A deduplicator of orders by their number and an optional note.
pub(super) struct SeenOrders {
    pub(super) node: TableNode,
}

/// One order a branch of the deduplicator remembers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct SeenOrder {
    pub(super) number: u64,
    pub(super) note: Option<String>,
    pub(super) seen_at: Timestamp,
}

impl SeenOrders {
    /// Runs the deduplicator with a branch for each of `tenants`.
    pub(super) fn of_tenants<'a>(tenants: impl IntoIterator<Item = &'a str>) -> Self {
        let kind = ModelKind::Deduplicator;
        let node = TableNode::of_tenants(Runtime::default(), kind, "seen_orders", tenants);
        let fields = [
            OptionalTestField {
                name: "number",
                ty: ParseAsType::U64,
                optional: false,
            },
            OptionalTestField {
                name: "note",
                ty: ParseAsType::String,
                optional: true,
            },
        ];
        let key = test_key_plan("INHERIT number, note", &fields);
        let program = compile_deduplicator_key_program(
            &named::<ModelName>("seen_orders"),
            &key,
            &test_optional_schema(&fields),
            None,
            nervix_vm::VmSettings::default(),
        )
        .assured("the fixture's key compiles");
        node.run(RelayProcessorOperationTemplate::Deduplicator {
            output_routes: RelayProcessorOutputsTemplate { routes: Vec::new() },
            deduplicate_on: key,
            max_time: REMEMBERED,
            compiled_key_program: Some(program),
        });
        Self { node }
    }

    /// The columns of the deduplicator's table: its key, and when it saw it.
    pub(super) fn columns() -> [SchemaField; 3] {
        let note = SchemaField {
            optional: true,
            ..column("note", ParseAsType::String)
        };
        [
            column("number", ParseAsType::U64),
            note,
            column("seen_at", ParseAsType::Datetime),
        ]
    }

    /// The domain time `minutes` ago.
    pub(super) fn ago(&self, minutes: u64) -> Timestamp {
        let now = self
            .node
            .runtime
            .state_inspection_domain_time(&self.node.domain)
            .assured("the fixture's domain runs");
        let minutes = i64::try_from(minutes).assured("the tests name a few minutes");
        Timestamp::from_unix_nanos(now.unix_nanos() - minutes * 60 * 1_000_000_000)
    }

    /// Publishes `orders` as what the branch of `name` remembers, the first one to be forgotten
    /// first.
    pub(super) fn remember(&self, name: &str, orders: &[SeenOrder]) {
        let mut keys = Vec::with_capacity(orders.len());
        for order in orders {
            let note = match &order.note {
                Some(note) => ReorderKeyPart::Utf8(note.clone()),
                None => ReorderKeyPart::Null,
            };
            keys.push(PublishedDeduplicatorKey {
                key: Arc::new(DeduplicatorKey::new(vec![
                    ReorderKeyPart::UInt64(order.number),
                    note,
                ])),
                seen_at: order.seen_at,
            });
        }
        let placement = self
            .node
            .placement(RuntimeStateKind::Deduplicator, Some(tenant(name)));
        let state = self
            .node
            .runtime
            .replicated_deduplicator_state(placement)
            .assured("a runtime without a store starts the branch with no keys");
        state.publish(PublishedKeys {
            incarnation: Some(INCARNATION),
            keys,
        });
    }
}

/// A window processor that counts and sums the latencies of its rows.
pub(super) struct LatencyWindows {
    pub(super) node: TableNode,
    pub(super) plan: WindowAccumulatorPlan,
    pub(super) input: Arc<CompiledSchema>,
}

impl LatencyWindows {
    /// Runs the processor with a branch for each of `tenants`.
    pub(super) fn of_tenants<'a>(tenants: impl IntoIterator<Item = &'a str>) -> Self {
        let kind = ModelKind::WindowProcessor;
        let node = TableNode::of_tenants(Runtime::default(), kind, "latencies", tenants);
        Self::on(node)
    }

    /// Runs the processor without branches on `runtime`.
    pub(super) fn unparametrized(runtime: Runtime) -> Self {
        let kind = ModelKind::WindowProcessor;
        Self::on(TableNode::unparametrized(runtime, kind, "latencies"))
    }

    fn on(node: TableNode) -> Self {
        let output = test_schema(&[("samples", ParseAsType::I64), ("total", ParseAsType::I64)]);
        let aggregate = window_aggregate(
            "SET samples = COUNT(input.latency), total = SUM(input.latency)",
            &output.arrow_schema(),
        );
        let compiled = compile_window_aggregate_for_test(&aggregate, ParseAsType::I64, &output);
        let plan = WindowAccumulatorPlan::new([&compiled.route], None, None);
        let input = test_schema(&[
            ("latency", ParseAsType::I64),
            ("payload", ParseAsType::String),
        ]);
        node.run(RelayProcessorOperationTemplate::WindowProcessor {
            output_routes: RelayProcessorOutputsTemplate { routes: Vec::new() },
            input_schema: input.clone(),
            width_messages: None,
            step_messages: None,
            width_duration: Some(WIDTH),
            step_duration: None,
            aggregate,
            plan: plan.clone(),
            compiled_aggregates: vec![compiled],
        });
        Self { node, plan, input }
    }

    /// The columns of the retained rows: their own, the number and the time the window gave each,
    /// and the argument of each aggregate.
    pub(super) fn row_columns() -> [SchemaField; 6] {
        [
            column("latency", ParseAsType::I64),
            column("payload", ParseAsType::String),
            column("sequence", ParseAsType::U64),
            column("received_at", ParseAsType::Datetime),
            column(&argument_snapshot_column(0), ParseAsType::I64),
            column(&argument_snapshot_column(1), ParseAsType::I64),
        ]
    }

    /// The window of the branch `key` that retains the rows numbered `sequences`, each with a
    /// payload of `bytes` bytes. The row numbered `n` arrived at `n` ns with the latency `n`.
    pub(super) fn window(
        &self,
        key: Option<&BranchKey>,
        sequences: Range<u64>,
        bytes: usize,
    ) -> WindowProcessorStateSnapshot {
        let schema = WindowArgumentColumns::snapshot_schema(&self.plan);
        let mut entries = Vec::new();
        for sequence in sequences.clone() {
            let latency = i64::try_from(sequence).assured("the tests number a few rows");
            let at = Timestamp::from_unix_nanos(latency);
            let metadata = RuntimeRecordMetadata::from_ingested_at_watermarks(at, at);
            let record = test_runtime_row([
                ("latency".to_owned(), RuntimeValue::I64(latency)),
                (
                    "payload".to_owned(),
                    RuntimeValue::String("w".repeat(bytes)),
                ),
            ])
            .with_metadata(metadata.clone());
            let columns: Vec<ArrayRef> = vec![
                StdArc::new(Int64Array::from(vec![latency])),
                StdArc::new(Int64Array::from(vec![latency])),
            ];
            let arguments = RecordBatch::try_new(schema.clone(), columns)
                .assured("each of the two aggregates has one argument of 64 bits");
            let arguments = RuntimeRecordBatch::from_record_batch(schema.clone(), arguments)
                .assured("the batch was built with the schema of the arguments");
            entries.push(WindowEntrySnapshot {
                sequence,
                timestamp: at,
                key: key.cloned(),
                record,
                arguments: RuntimeRow::new(Arc::new(arguments), 0, metadata)
                    .assured("the batch was built with one row"),
            });
        }
        WindowProcessorStateSnapshot {
            live_private_bytes: 0,
            charge: None,
            retained: None,
            private: None,
            entries,
            next_sequence: sequences.end,
            incarnation: Some(INCARNATION),
            accumulators: vec![
                WindowAccumulatorSnapshot::Retained,
                WindowAccumulatorSnapshot::Retained,
            ],
            copy: WindowCopy::Final,
            pace: WindowSavePace::Interval,
        }
    }

    /// Where the branch `key` publishes its window.
    pub(super) fn state(&self, key: Option<BranchKey>) -> Arc<ReplicatedWindowProcessorState> {
        let placement = self.node.placement(RuntimeStateKind::WindowProcessor, key);
        self.node
            .runtime
            .replicated_window_processor_state(placement)
            .assured("a runtime without a store starts the branch without a window")
    }

    /// Publishes the window of `name` that retains the rows numbered `sequences`.
    pub(super) fn retain(&self, name: &str, sequences: Range<u64>, bytes: usize) {
        let key = tenant(name);
        let window = self.window(Some(&key), sequences, bytes);
        self.state(Some(key))
            .publish(Some(WindowPublishedSnapshot::Live(window)));
    }

    /// `window` as its checkpoint holds it.
    pub(super) async fn seal(&self, window: &WindowProcessorStateSnapshot) -> SealedWindowSnapshot {
        let executor = self.node.runtime.inspection_executor();
        let checkpoint = encode_window_processor_snapshot(window, 1, executor)
            .await
            .assured("a window within the bulk memory encodes");
        SealedWindowSnapshot::new(checkpoint, None)
    }

    /// The live window a branch restores `window` to.
    pub(super) fn live(&self, window: &WindowProcessorStateSnapshot) -> WindowProcessorState {
        WindowProcessorState::from_snapshot(&self.plan, &self.input, window)
            .assured("the fixture's window restores by the plan it was built for")
    }

    /// What the branch that retains `window` is charged for it.
    pub(super) fn charge(&self, window: &WindowProcessorStateSnapshot) -> u64 {
        let live = self.live(window);
        let mut charge = WindowStateCharge::new(WindowChargeRule::of(&self.plan));
        for entry in &live.entries {
            charge.admit(&entry.key, &entry.record, &entry.row.arguments);
        }
        let charge = charge.finish().assured("the plan keeps no sketches");
        u64::try_from(charge).assured("a small window is charged little")
    }
}
