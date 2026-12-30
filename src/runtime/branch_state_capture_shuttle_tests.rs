//! Deduplicator and window publication racing a backup capture, explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The ordering invariant between a branch task's forced publication and the capture
//!   that reads it: once the branch task answers the cut's checkpoint request, the keyspace or
//!   window the capture takes holds every change the task acknowledged before the cut asked, and
//!   a window holds every row it confirmed to its source as it took the row in.
//! - **Depends on.** The production keyspace and window publications, the capture readers, the
//!   boundary's channels and the server Shuttle runner.
//! - **Must not know.** Archive encodings, stable storage or the interconnect.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::time::Duration;

use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_interconnect::RuntimeState;
use nervix_model_harness::shuttle::check_interleavings;
use nervix_models::{DomainName, ModelKind, ModelName, ParseAsType, SchemaFingerprint, Timestamp};
use nervix_primitives::sync::{Arc, StdArc, mpsc, oneshot, watch};

use crate::{
    runtime::{
        CapturedDeduplicatorKeyspace, CapturedWindow, DeduplicatorKey, OptionalTestField,
        RelayMessage, ReorderKeyPart, ReplicatedDeduplicatorState, ReplicatedWindowProcessorState,
        RuntimeStatePlacement, TestWindow, WindowAccumulatorSnapshot, WindowAdmission,
        WindowArgumentColumns, WindowCopy, WindowEntrySnapshot, WindowProcessorState,
        WindowProcessorStateSnapshot, WindowSavePace, window_state::WindowPublishedSnapshot,
    },
    runtime_ack::{AckOutcome, AckRootTracker, AckSet},
    runtime_schema::{RuntimeRecordBatch, RuntimeRecordMetadata, RuntimeRow},
};

const MODEL_TASK_JOINS: &str =
    "Shuttle fails the whole execution when a model task panics, so no join observes one";
const MAX_TIME: Duration = Duration::from_secs(600);
/// The changes the source applies, one at a time, while the cut may ask for a publication.
const CHANGES: usize = 2;
/// The acknowledged changes the cut waits for before it reads their count and asks for a
/// publication.
///
/// A cut that reads before the first acknowledgement bounds no change, and an unwaited cut reads
/// there in almost every explored schedule, because the source takes many scheduling points to have
/// one change acknowledged. Waiting for the first leaves the cut racing the second change, so every
/// schedule asserts that the capture holds at least one acknowledged change.
const CUT_AFTER: usize = 1;

const _: () = assert!(
    CUT_AFTER >= 1 && CUT_AFTER < CHANGES,
    "the cut must bound an acknowledged change and still race a later one"
);

fn placement(kind: ModelKind, state: RuntimeState) -> RuntimeStatePlacement {
    RuntimeStatePlacement {
        checkpoint_lineage: nervix_models::CheckpointLineage::new(0).into(),
        domain: DomainName::parse("backup").assured("the domain name is well formed"),
        state,
        kind,
        identifier: ModelName::parse("branch_state").assured("the identifier is well formed"),
        unit: nervix_models::Unit::SINGLE,
        branch_key: None,
    }
}

/// A source that sends every change after the previous one was acknowledged, and publishes how
/// many changes the branch task acknowledged.
async fn source(changes: mpsc::Sender<oneshot::Sender<()>>, acknowledged: watch::Sender<usize>) {
    for change in 1..=CHANGES {
        let (applied, application) = oneshot::channel();
        changes
            .send(applied)
            .await
            .assured("the branch task receives changes until the source ends");
        application
            .await
            .assured("the branch task acknowledges every change it receives");
        acknowledged.send_replace(change);
    }
}

/// The cut: once `CUT_AFTER` changes were acknowledged, it reads how many were, asks the branch
/// task to publish, and returns that count once the task answered, as a quiesced capture reads
/// only after its lifecycle checkpoint returned.
async fn cut(
    checkpoints: &mpsc::Sender<oneshot::Sender<()>>,
    acknowledged: &mut watch::Receiver<usize>,
) -> usize {
    let acknowledged_before_cut = acknowledged
        .wait_for(|count| *count >= CUT_AFTER)
        .await
        .assured("the source publishes all of its acknowledgements before it drops its sender");
    let before_cut = *acknowledged_before_cut;
    drop(acknowledged_before_cut);
    let (published, publication) = oneshot::channel();
    checkpoints
        .send(published)
        .await
        .assured("the branch task receives checkpoint requests until the cut ends");
    publication
        .await
        .assured("the branch task answers every checkpoint request");
    before_cut
}

/// A deduplicator branch task that reserves one key per change and publishes its keyspace when
/// the cut asks, preferring the cut's request as the production branch task does.
async fn deduplicator_branch(
    state: Arc<ReplicatedDeduplicatorState>,
    mut changes: mpsc::Receiver<oneshot::Sender<()>>,
    mut checkpoints: mpsc::Receiver<oneshot::Sender<()>>,
) {
    let mut keyspace = ReplicatedDeduplicatorState::keyspace(&state, 1);
    let mut next_key = 0_u64;
    let mut changing = true;
    let mut checkpointing = true;
    while changing || checkpointing {
        nervix_primitives::task::consume_budget().await;
        nervix_primitives::select! {
            biased;
            checkpoint = checkpoints.recv(), if checkpointing => {
                let Some(published) = checkpoint else {
                    checkpointing = false;
                    continue;
                };
                keyspace.publish();
                published.send(()).assured("the cut waits for its answer");
            }
            change = changes.recv(), if changing => {
                let Some(applied) = change else {
                    changing = false;
                    continue;
                };
                let key = DeduplicatorKey::new(vec![ReorderKeyPart::UInt64(next_key)]);
                let reserved =
                    keyspace.reserve_new_key(key, Timestamp::from_unix_nanos(1), MAX_TIME);
                assert!(reserved, "every change reserves a key the keyspace did not hold");
                next_key = next_key
                    .checked_add(1)
                    .verified("a model applies far fewer changes than u64::MAX");
                applied.send(()).assured("the source waits for its acknowledgement");
            }
        }
    }
}

/// Keys reserved while the cut asks for a publication: once the first key was acknowledged, the
/// cut races the second reservation, and the keyspace the capture reads after the answer holds
/// every key acknowledged before the cut asked.
fn a_forced_deduplicator_publication_racing_reservations() {
    shuttle::future::block_on(async {
        let state = Arc::new(
            ReplicatedDeduplicatorState::new(
                placement(
                    ModelKind::Deduplicator,
                    RuntimeState::Deduplicator {
                        schema: SchemaFingerprint::from_digest([7; 32]),
                    },
                ),
                None,
            )
            .assured("an empty keyspace needs no checkpoint"),
        );
        let (changes, change_requests) = mpsc::channel(1);
        let (checkpoints, checkpoint_requests) = mpsc::channel(1);
        let (acknowledgements, mut acknowledged) = watch::channel(0);
        let branch = nervix_primitives::task::spawn(deduplicator_branch(
            state.clone(),
            change_requests,
            checkpoint_requests,
        ));
        let changing = nervix_primitives::task::spawn(source(changes, acknowledgements));
        let before_cut = cut(&checkpoints, &mut acknowledged).await;
        let captured = CapturedDeduplicatorKeyspace::published(&state);
        assert!(
            captured.key_count() >= before_cut,
            "the capture missed a key its branch task acknowledged before the cut asked it to \
             publish"
        );
        drop(checkpoints);
        changing.await.assured(MODEL_TASK_JOINS);
        branch.await.assured(MODEL_TASK_JOINS);
    });
}

#[test]
fn shuttle_a_forced_deduplicator_publication_holds_every_key_acknowledged_before_the_cut() {
    check_interleavings(a_forced_deduplicator_publication_racing_reservations);
}

/// A window whose branch task starts with `CHANGES` retained rows, restored as a branch task
/// restores its checkpoint.
fn retained_window() -> (TestWindow, WindowProcessorState) {
    let window = TestWindow::new(
        "SET total = SUM(input.latency)",
        &[OptionalTestField {
            name: "latency",
            ty: ParseAsType::I64,
            optional: false,
        }],
        &[OptionalTestField {
            name: "total",
            ty: ParseAsType::I64,
            optional: true,
        }],
    );
    let latencies: ArrayRef = StdArc::new(Int64Array::from(vec![10, 20]));
    let input_schema = window.input_schema.arrow_schema();
    let input = RecordBatch::try_new(
        StdArc::clone(&input_schema),
        vec![StdArc::clone(&latencies)],
    )
    .assured("the latency column matches the input schema");
    let input = Arc::new(
        RuntimeRecordBatch::from_record_batch(input_schema, input)
            .assured("the input rows are a valid batch"),
    );
    let argument_schema = WindowArgumentColumns::snapshot_schema(&window.plan);
    let arguments = RecordBatch::try_new(StdArc::clone(&argument_schema), vec![latencies])
        .assured("the latency argument matches the argument schema");
    let arguments = Arc::new(
        RuntimeRecordBatch::from_record_batch(argument_schema, arguments)
            .assured("the argument rows are a valid batch"),
    );
    let mut entries = Vec::with_capacity(CHANGES);
    for row in 0..CHANGES {
        let sequence = u64::try_from(row).verified("a model retains a few rows");
        let nanos = i64::try_from(row).verified("a model retains a few rows");
        let at = Timestamp::from_unix_nanos(nanos);
        let metadata = RuntimeRecordMetadata::from_ingested_at_watermarks(at, at);
        entries.push(WindowEntrySnapshot {
            sequence,
            timestamp: at,
            key: None,
            record: RuntimeRow::new(input.clone(), row, metadata.clone())
                .assured("the row is inside its batch"),
            arguments: RuntimeRow::new(arguments.clone(), row, metadata)
                .assured("the row is inside its batch"),
        });
    }
    let snapshot = WindowProcessorStateSnapshot {
        live_private_bytes: 0,
        charge: None,
        retained: None,
        private: None,
        entries,
        next_sequence: u64::try_from(CHANGES).verified("a model retains a few rows"),
        incarnation: Some(1),
        accumulators: vec![WindowAccumulatorSnapshot::Retained],
        copy: crate::runtime::WindowCopy::Final,
        pace: crate::runtime::window_state::WindowSavePace::Interval,
    };
    let state =
        WindowProcessorState::from_snapshot(&window.plan, window.input_schema.as_ref(), &snapshot)
            .assured("the window restores the rows it retained");
    (window, state)
}

/// A window branch task that steps past its oldest row for every change and publishes its
/// window when the cut asks, preferring the cut's request as the production branch task does.
async fn window_branch(
    replicated: Arc<ReplicatedWindowProcessorState>,
    mut state: WindowProcessorState,
    mut changes: mpsc::Receiver<oneshot::Sender<()>>,
    mut checkpoints: mpsc::Receiver<oneshot::Sender<()>>,
) {
    let mut changing = true;
    let mut checkpointing = true;
    while changing || checkpointing {
        nervix_primitives::task::consume_budget().await;
        nervix_primitives::select! {
            biased;
            checkpoint = checkpoints.recv(), if checkpointing => {
                let Some(published) = checkpoint else {
                    checkpointing = false;
                    continue;
                };
                replicated
                    .replace_state(&state, WindowCopy::Final, WindowSavePace::Interval)
                    .assured("a window of in-memory rows publishes");
                published.send(()).assured("the cut waits for its answer");
            }
            change = changes.recv(), if changing => {
                let Some(applied) = change else {
                    changing = false;
                    continue;
                };
                let stepped = state.retract_oldest(1, Timestamp::from_unix_nanos(10));
                assert_eq!(stepped.len(), 1, "every change steps past one retained row");
                applied.send(()).assured("the source waits for its acknowledgement");
            }
        }
    }
}

/// Rows stepped past while the cut asks for a publication: once the first step was acknowledged,
/// the cut races the second, and the window the capture reads after the answer no longer retains
/// any row stepped past before the cut asked.
fn a_forced_window_publication_racing_steps() {
    shuttle::future::block_on(async {
        let (_window, state) = retained_window();
        let replicated = Arc::new(ReplicatedWindowProcessorState::new(
            placement(
                ModelKind::WindowProcessor,
                RuntimeState::WindowProcessor {
                    schema: SchemaFingerprint::from_digest([8; 32]),
                },
            ),
            None,
        ));
        let (changes, change_requests) = mpsc::channel(1);
        let (checkpoints, checkpoint_requests) = mpsc::channel(1);
        let (acknowledgements, mut acknowledged) = watch::channel(0);
        let branch = nervix_primitives::task::spawn(window_branch(
            replicated.clone(),
            state,
            change_requests,
            checkpoint_requests,
        ));
        let changing = nervix_primitives::task::spawn(source(changes, acknowledgements));
        let before_cut = cut(&checkpoints, &mut acknowledged).await;
        let generation = replicated.generations.load();
        let captured = CapturedWindow::published(&generation);
        assert!(
            captured.is_some(),
            "the capture reads the window the task published"
        );
        let Some(WindowPublishedSnapshot::Live(published)) = &generation.value else {
            panic!("a branch task publishes its live window");
        };
        let at_most = CHANGES
            .checked_sub(before_cut)
            .verified("the source acknowledges at most the changes it sends");
        assert!(
            published.entries.len() <= at_most,
            "the capture kept a row its branch task stepped past before the cut asked it to \
             publish"
        );
        drop(checkpoints);
        changing.await.assured(MODEL_TASK_JOINS);
        branch.await.assured(MODEL_TASK_JOINS);
    });
}

#[test]
fn shuttle_a_forced_window_publication_holds_every_step_acknowledged_before_the_cut() {
    check_interleavings(a_forced_window_publication_racing_steps);
}

/// A source that sends every row with a fresh acknowledgement root after the window confirmed the
/// previous one, and publishes how many rows the window confirmed: the confirmation an ingestor
/// waits for before it commits the row's position.
async fn confirming_source(rows: mpsc::Sender<AckSet>, confirmed: watch::Sender<usize>) {
    let tracker = Arc::new(AckRootTracker::default());
    for row in 1..=CHANGES {
        let (acks, completion) = AckSet::tracked_root(Arc::clone(&tracker));
        rows.send(acks)
            .await
            .assured("the branch task receives rows until the source ends");
        let outcome = completion.wait().await;
        assert_eq!(
            outcome,
            AckOutcome::Ack,
            "the window confirms every row it takes in"
        );
        confirmed.send_replace(row);
    }
}

/// The input a window branch task admits: one batch of `CHANGES` latencies and their evaluated
/// argument columns, as the branch task evaluates them before it admits a run.
struct AdmissibleRows {
    input: Arc<RuntimeRecordBatch>,
    arguments: Arc<WindowArgumentColumns>,
}

/// An empty window branch and the rows its source sends.
fn admissible_window() -> (TestWindow, AdmissibleRows) {
    let window = TestWindow::new(
        "SET total = SUM(input.latency)",
        &[OptionalTestField {
            name: "latency",
            ty: ParseAsType::I64,
            optional: false,
        }],
        &[OptionalTestField {
            name: "total",
            ty: ParseAsType::I64,
            optional: true,
        }],
    );
    let latencies: ArrayRef = StdArc::new(Int64Array::from(vec![10, 20]));
    let input_schema = window.input_schema.arrow_schema();
    let input = RecordBatch::try_new(
        StdArc::clone(&input_schema),
        vec![StdArc::clone(&latencies)],
    )
    .assured("the latency column matches the input schema");
    let input = Arc::new(
        RuntimeRecordBatch::from_record_batch(input_schema, input)
            .assured("the input rows are a valid batch"),
    );
    let argument_schema = WindowArgumentColumns::snapshot_schema(&window.plan);
    let arguments = RecordBatch::try_new(StdArc::clone(&argument_schema), vec![latencies])
        .assured("the latency argument matches the argument schema");
    let arguments = RuntimeRecordBatch::from_record_batch(argument_schema, arguments)
        .assured("the argument rows are a valid batch");
    let arguments = Arc::new(
        WindowArgumentColumns::from_snapshot_batch(&window.plan, &arguments)
            .assured("the latency arguments are the window's argument columns"),
    );
    (window, AdmissibleRows { input, arguments })
}

/// A window branch task that admits one row for every message of its source, which the window
/// confirms as it takes the row in, and publishes its window when the cut asks, preferring the
/// cut's request as the production branch task does.
async fn admitting_window_branch(
    replicated: Arc<ReplicatedWindowProcessorState>,
    mut window: TestWindow,
    admissible: AdmissibleRows,
    mut rows: mpsc::Receiver<AckSet>,
    mut checkpoints: mpsc::Receiver<oneshot::Sender<()>>,
) {
    let mut receiving = true;
    let mut checkpointing = true;
    let mut row = 0_usize;
    while receiving || checkpointing {
        nervix_primitives::task::consume_budget().await;
        nervix_primitives::select! {
            biased;
            checkpoint = checkpoints.recv(), if checkpointing => {
                let Some(published) = checkpoint else {
                    checkpointing = false;
                    continue;
                };
                replicated
                    .replace_state(&window.state, WindowCopy::Final, WindowSavePace::Interval)
                    .assured("a window of in-memory rows publishes");
                published.send(()).assured("the cut waits for its answer");
            }
            message = rows.recv(), if receiving => {
                let Some(acks) = message else {
                    receiving = false;
                    continue;
                };
                let nanos = i64::try_from(row).verified("a model admits a few rows");
                let at = Timestamp::from_unix_nanos(nanos);
                let record = RuntimeRow::new(
                    admissible.input.clone(),
                    row,
                    RuntimeRecordMetadata::from_ingested_at_watermarks(at, at),
                )
                .assured("the row is inside its batch");
                let message = RelayMessage {
                    key: None,
                    record,
                    acks,
                };
                window
                    .state
                    .admit(&admissible.arguments, vec![WindowAdmission { message, row }]);
                row = row
                    .checked_add(1)
                    .verified("a model admits far fewer rows than usize::MAX");
            }
        }
    }
}

/// Rows admitted while the cut asks for a publication: once the window confirmed the first row,
/// the cut races the second, and the window the capture reads after the answer holds every row
/// the window confirmed before the cut asked, so no confirmed row is lost to the capture.
fn a_forced_window_publication_racing_admissions() {
    shuttle::future::block_on(async {
        let (window, admissible) = admissible_window();
        let replicated = Arc::new(ReplicatedWindowProcessorState::new(
            placement(
                ModelKind::WindowProcessor,
                RuntimeState::WindowProcessor {
                    schema: SchemaFingerprint::from_digest([9; 32]),
                },
            ),
            None,
        ));
        let (rows, row_requests) = mpsc::channel(1);
        let (checkpoints, checkpoint_requests) = mpsc::channel(1);
        let (confirmations, mut confirmed) = watch::channel(0);
        let branch = nervix_primitives::task::spawn(admitting_window_branch(
            replicated.clone(),
            window,
            admissible,
            row_requests,
            checkpoint_requests,
        ));
        let sending = nervix_primitives::task::spawn(confirming_source(rows, confirmations));
        let before_cut = cut(&checkpoints, &mut confirmed).await;
        let generation = replicated.generations.load();
        let Some(WindowPublishedSnapshot::Live(published)) = &generation.value else {
            panic!("a branch task publishes its live window");
        };
        assert!(
            published.entries.len() >= before_cut,
            "the capture lost a row its window confirmed before the cut asked it to publish"
        );
        drop(checkpoints);
        sending.await.assured(MODEL_TASK_JOINS);
        branch.await.assured(MODEL_TASK_JOINS);
    });
}

#[test]
fn shuttle_a_forced_window_publication_holds_every_row_confirmed_before_the_cut() {
    check_interleavings(a_forced_window_publication_racing_admissions);
}
