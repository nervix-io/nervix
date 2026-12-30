//! Windows that restore beside each other, in a state-read class that holds few of them.
//!
//! Layer: test harness, outside the product layer order.
//!
//! - **Owns.** That every window of a class that holds one of them restores whole, whichever of
//!   them takes room first, that a window the class could never hold is refused at once, and that
//!   a restore tells its task while it waits.
//! - **Depends on.** The published window state's restore, the window checkpoint's codec and the
//!   executor's memory classes.
//! - **Must not know.** Which processor task restores a window, placement decisions or connectors.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use meticulous::ResultExt as _;
use nervix_execution::{
    AdmissionError, CapacityWaits, ExecutionConfig, MemoryBudgets, OperationLimits,
};
use nervix_models::{ModelKind, ParseAsType};
use nervix_primitives::{task::JoinSet, time::timeout};
use ubyte::ByteUnit;

use super::*;
use crate::{
    runtime::{RuntimeState, WindowArgumentColumns, named, test_schema, window_plan},
    runtime_schema::{
        CompiledSchema, RuntimeRecordBatch, RuntimeRecordMetadata, RuntimeRow, RuntimeValue,
        test_runtime_row,
    },
};

/// How long a test waits for work that nothing it left held can keep from finishing.
const PROGRESS: Duration = Duration::from_secs(30);

/// The branch lifetime the stored window belongs to.
const INCARNATION: u64 = 7;

/// One stored window, and the share of the state-read class its restore admits: what its sections'
/// openings declare their rows keep.
struct StoredWindow {
    plan: WindowAccumulatorPlan,
    input: Arc<CompiledSchema>,
    payload: Vec<u8>,
    rows: usize,
    share: u64,
}

impl StoredWindow {
    /// A window of `rows` rows of `payload` bytes each, as a stopped node stored it.
    async fn new(rows: usize, payload: usize) -> Self {
        let plan = window_plan(
            "SET samples = COUNT(input.latency), total = SUM(input.latency)",
            ParseAsType::I64,
            &[("samples", ParseAsType::I64), ("total", ParseAsType::I64)],
        );
        let input = test_schema(&[
            ("latency", ParseAsType::I64),
            ("payload", ParseAsType::String),
        ]);
        let argument_schema = WindowArgumentColumns::snapshot_schema(&plan);
        let mut entries = Vec::with_capacity(rows);
        for sequence in 0..rows {
            let latency = i64::try_from(sequence).assured("a fixture row count fits i64");
            let at = Timestamp::from_unix_nanos(latency);
            let metadata = RuntimeRecordMetadata::from_ingested_at_watermarks(at, at);
            let record = test_runtime_row([
                ("latency".to_string(), RuntimeValue::I64(latency)),
                (
                    "payload".to_string(),
                    RuntimeValue::String("w".repeat(payload)),
                ),
            ])
            .with_metadata(metadata.clone());
            let columns: Vec<ArrayRef> = vec![
                StdArc::new(Int64Array::from(vec![latency])),
                StdArc::new(Int64Array::from(vec![latency])),
            ];
            let arguments = RecordBatch::try_new(argument_schema.clone(), columns)
                .assured("the argument columns match their plan");
            let arguments =
                RuntimeRecordBatch::from_record_batch(argument_schema.clone(), arguments)
                    .assured("the argument batch has its declared schema");
            entries.push(WindowEntrySnapshot {
                sequence: u64::try_from(sequence).assured("a fixture row count fits u64"),
                timestamp: at,
                key: None,
                record,
                arguments: RuntimeRow::new(Arc::new(arguments), 0, metadata)
                    .assured("the argument batch has one row"),
            });
        }
        let snapshot = WindowProcessorStateSnapshot {
            live_private_bytes: 0,
            charge: None,
            retained: None,
            private: None,
            entries,
            next_sequence: u64::try_from(rows).assured("a fixture row count fits u64"),
            incarnation: Some(INCARNATION),
            accumulators: vec![
                WindowAccumulatorSnapshot::Retained,
                WindowAccumulatorSnapshot::Retained,
            ],
            copy: crate::runtime::WindowCopy::Final,
            pace: crate::runtime::window_state::WindowSavePace::Interval,
        };
        let executor = Executor::default();
        let payload = encode_window_processor_snapshot(&snapshot, 3, &executor)
            .await
            .assured("a bounded window encodes");
        let mut window = Self {
            plan,
            input,
            payload,
            rows,
            share: 0,
        };
        window.share = window.share_on(&executor).await;
        window
    }

    /// The share of the state-read class of `executor`, which holds all of it, that the window's
    /// restore admits; the opened window keeps no more than it.
    async fn share_on(&self, executor: &Executor) -> u64 {
        let layout = || {
            layout::WindowCheckpointLayout::parse(&self.payload, executor, None)
                .assured("the stored window's layout parses")
                .assured("the stored window has a lifetime")
        };
        let input = self.input.arrow_schema();
        let arguments = WindowArgumentColumns::snapshot_schema(&self.plan);
        let schemas = WindowSnapshotSchemas {
            input: &input,
            arguments: &arguments,
        };
        let share = window_restore_share(&self.payload, executor, &schemas);
        let opened = decode_window_processor_layout(&self.payload, executor, schemas, layout())
            .await
            .assured("the stored window opens");
        let kept = executor.memory(MemoryClass::StateRead).reserved_bytes;
        assert!(
            kept <= share,
            "the opened window keeps {kept} bytes, past the {share} its restore admits"
        );
        drop(opened);
        share
    }

    /// An executor whose state-read class holds exactly `bytes`.
    fn executor(bytes: u64) -> Executor {
        Executor::new(ExecutionConfig {
            budgets: MemoryBudgets {
                state_read: ByteUnit::Byte(bytes),
                ..MemoryBudgets::default()
            },
            limits: OperationLimits {
                relay_encoded_bytes: ByteUnit::Kibibyte(1),
                relay_decoded_bytes: ByteUnit::Kibibyte(1),
                relay_scratch_bytes: ByteUnit::Kibibyte(1),
                ..OperationLimits::default()
            },
            ..ExecutionConfig::default()
        })
        .assured("a state-read class above two small relay operations is valid")
    }

    /// The state a branch restores this window from after a restart.
    fn state(&self) -> ReplicatedWindowProcessorState {
        let placement = RuntimeStatePlacement {
            checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
            domain: crate::runtime::domain("default"),
            state: RuntimeState::WindowProcessor {
                schema: nervix_models::SchemaFingerprint::from_digest([5; 32]),
            },
            kind: ModelKind::WindowProcessor,
            identifier: named("windows"),
            unit: nervix_models::Unit::SINGLE,
            branch_key: None,
        };
        ReplicatedWindowProcessorState::new(
            placement,
            Some(PersistedRuntimeStateEntry {
                lineage: nervix_models::CheckpointLineage::new(0),
                lsm: 3,
                payload: self.payload.clone(),
            }),
        )
    }

    /// One branch's restore of this window through `executor`, and how many rows it restored.
    async fn restore(
        &self,
        executor: &Executor,
    ) -> error_stack::Result<usize, WindowProcessorError> {
        let restored = self
            .state()
            .restore_state(&self.plan, &self.input, INCARNATION, executor)
            .await?;
        Ok(restored.state.entries.len())
    }
}

/// Many windows restore together, as after a node restarts, in a class that holds one of them. A
/// restore that held its first section while it waited for its second would wait behind the first
/// sections of the others, which wait for what it holds.
#[nervix_primitives::test]
async fn windows_that_restore_beside_each_other_all_end_in_a_class_that_holds_one_of_them() {
    const WINDOWS: usize = 8;
    let window = Arc::new(StoredWindow::new(8, 16 * 1024).await);
    let executor = StoredWindow::executor(window.share);
    let mut restores = JoinSet::new();
    for _ in 0..WINDOWS {
        let window = window.clone();
        let executor = executor.clone();
        restores.spawn(async move { window.restore(&executor).await });
    }
    let mut ended = 0;
    let finished = timeout(PROGRESS, async {
        while let Some(restored) = restores.join_next().await {
            nervix_primitives::task::consume_budget().await;
            let rows = restored
                .assured("a restore does not panic")
                .assured("a window the class holds restores");
            assert_eq!(rows, window.rows, "the window restores every row it kept");
            ended += 1;
        }
    })
    .await;
    let state_read = executor.memory(MemoryClass::StateRead);
    assert!(
        finished.is_ok(),
        "{ended} of {WINDOWS} windows restored; the rest hold {} of the class's {} bytes and wait \
         for each other",
        state_read.reserved_bytes,
        state_read.capacity_bytes
    );
    assert_eq!(
        state_read.reserved_bytes, 0,
        "a restored window gives back the room it reopened in"
    );
}

/// No wait could ever give a window room its class does not have, so its restore ends at once and
/// says by how much the class is too small.
#[nervix_primitives::test]
async fn a_window_its_class_could_never_hold_is_refused_at_once() {
    let window = StoredWindow::new(8, 16 * 1024).await;
    let short = window
        .share
        .checked_sub(1)
        .assured("a window's restore admits some memory");
    let executor = StoredWindow::executor(short);
    let refused = timeout(PROGRESS, window.restore(&executor))
        .await
        .unwrap_or_else(|_| {
            panic!(
                "the restore of a window of {} bytes still waits in a class of {short} bytes",
                window.share
            )
        });
    let Err(refusal) = refused else {
        panic!("a class one byte short of the window cannot restore it");
    };
    assert!(
        matches!(
            refusal.downcast_ref::<AdmissionError>(),
            Some(AdmissionError::ExceedsBudget {
                requested,
                capacity,
                ..
            }) if *requested == window.share && *capacity == short
        ),
        "the refusal keeps what the window needed and what its class holds: {refusal:?}"
    );
    let rendered = format!("{refusal:#}");
    assert!(
        rendered.contains(&format!("{} bytes", window.share)),
        "the operator reads why the window was refused: {rendered}"
    );
    assert_eq!(
        executor.memory(MemoryClass::StateRead).reserved_bytes,
        0,
        "a refused restore holds nothing"
    );
}

/// A processor task answers its commands while its restore waits, so the restore tells it. While it
/// waits it holds no bulk memory either, so work that holds state-read room and needs bulk memory
/// ends and gives the restore the room it waits for.
#[nervix_primitives::test]
async fn a_restore_tells_its_task_while_its_window_waits_for_room() {
    let window = Arc::new(StoredWindow::new(4, 4 * 1024).await);
    let executor = StoredWindow::executor(window.share);
    let held = executor
        .try_reserve(MemoryClass::StateRead, 1)
        .assured("other work holds part of the state-read class");
    let waits = CapacityWaits::new();
    let restore = nervix_primitives::task::spawn({
        let window = window.clone();
        let reporting = executor.reporting_waits_to(&waits);
        async move { window.restore(&reporting).await }
    });
    timeout(PROGRESS, waits.began())
        .await
        .assured("the restore tells its task that it waits for the window's room");
    let bulk = executor.budget_capacity(nervix_execution::DataKind::Quiesce);
    let whole_bulk_class = timeout(
        PROGRESS,
        executor.reserve(nervix_execution::DataKind::Quiesce, bulk),
    )
    .await
    .unwrap_or_else(|_| {
        panic!(
            "a restore that waits for state-read room holds {} bytes of bulk memory",
            executor.reserved(nervix_execution::DataKind::Quiesce)
        )
    })
    .assured("the executor grants its whole bulk class");
    drop(whole_bulk_class);
    drop(held);
    timeout(PROGRESS, waits.ended())
        .await
        .assured("the restore tells its task that it no longer waits");
    let rows = timeout(PROGRESS, restore)
        .await
        .assured("the restore ends once the room it waited for was given back")
        .assured("the restore task joins")
        .assured("the window restores");
    assert_eq!(rows, window.rows);
}

#[cfg(feature = "shuttle")]
#[cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "checks the order windows that restore beside each other take their memory in"
    )
)]
mod shuttle_checks {
    use nervix_model_harness::shuttle::check_random_and_pct;

    use super::*;

    /// Three windows restore beside each other in a class that holds one of them. Each ends,
    /// whichever takes room first, and all of them give it back. A window of two 2 KiB rows keeps
    /// more than the smallest class an executor accepts beside its relay operations.
    fn windows_restored_beside_each_other() {
        shuttle::future::block_on(async {
            let window = Arc::new(StoredWindow::new(2, 2 * 1024).await);
            let executor = StoredWindow::executor(window.share);
            let mut restores = Vec::new();
            for _ in 0..3 {
                let window = window.clone();
                let executor = executor.clone();
                restores.push(nervix_primitives::task::spawn(async move {
                    window.restore(&executor).await
                }));
            }
            for restore in restores {
                let rows = restore
                    .await
                    .assured("a failing model participant fails the entire execution")
                    .assured("a window the class holds restores");
                assert_eq!(rows, window.rows, "the window restores every row it kept");
            }
            assert_eq!(executor.memory(MemoryClass::StateRead).reserved_bytes, 0);
            assert_eq!(executor.reserved(nervix_execution::DataKind::Quiesce), 0);
        });
    }

    #[test]
    fn shuttle_windows_restored_beside_each_other_all_end() {
        check_random_and_pct(windows_restored_beside_each_other);
    }
}
