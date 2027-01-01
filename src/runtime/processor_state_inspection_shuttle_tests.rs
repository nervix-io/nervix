//! Branch-state inspections racing a branch task's batches, the waits of those batches and the
//! task's end, explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The protocol invariants of a branch-state inspection: a request the branch task
//!   takes is answered once, with a view of the whole batches the branch had finished, in the order
//!   they arrived; a request the task takes while a batch waits for capacity is answered without
//!   waiting for that batch; a request the task no longer takes is refused rather than left
//!   waiting; a task that has ended answers nothing; a drop throws away a batch that waits, while a
//!   planned stop waits for it; a key the unit ends releases every held row once, in that key's
//!   order, whether the branch sees the end before its handoff or only at the handoff's finalizing
//!   flush, and every row that reaches the branch after the end leaves with its own batch.
//! - **Depends on.** The production inspection request and answer, the production reorderer buffer
//!   and its snapshot, the production driver that answers commands beside a batch, the production
//!   signal a unit ends its held rows' key with, the boundary's channels and the server Shuttle
//!   runner.
//! - **Must not know.** Owner pages, Row frames, sessions or the interconnect.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]

use nervix_model_harness::shuttle::check_interleavings;
use nervix_models::{ModelKind, ParseAsType, Timestamp};
use nervix_primitives::unmodeled::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use super::*;
use crate::{
    runtime::{
        processor_branch_events::{
            CheckpointsWithoutLiveState, DeferredCommand, DeferredCommands, EventBoundary,
            EventEnd, run_beside_commands,
        },
        processor_branch_task::ProcessorBranchStopMode,
        unit_course::UnitCourse,
    },
    runtime_ack::AckSet,
    runtime_schema::{RuntimeValue, test_runtime_row},
};

const MODEL_TASK_JOINS: &str =
    "Shuttle fails the whole execution when a model task panics, so no join observes one";
/// Batches the source hands the branch task while inspections race them.
const BATCHES: u64 = 2;
/// Rows in every batch, so a view that holds a partial batch is detectable.
const ROWS_PER_BATCH: u64 = 2;
/// Inspections the reader makes while the batches arrive and the task ends.
const INSPECTIONS: usize = 2;

/// Rows every model branch is handed across its batches.
const ROWS: u64 = BATCHES * ROWS_PER_BATCH;

/// How the order keys of a model branch's rows follow the order the rows arrive in.
#[derive(Debug, Clone, Copy)]
enum KeyOrder {
    /// Each row's key is its arrival sequence.
    Arrival,
    /// The first row to arrive has the greatest key, so the key's order is the reverse of the
    /// arrival order.
    Reversed,
}

impl KeyOrder {
    fn key(self, sequence: u64) -> u64 {
        match self {
            Self::Arrival => sequence,
            Self::Reversed => ROWS - 1 - sequence,
        }
    }
}

/// One batch of `ROWS_PER_BATCH` rows whose order keys continue the arrival sequence at `first`.
fn batch(first: u64) -> (RelayRecordBatch, Arc<super::super::ReordererOrdering>) {
    keyed_batch(first, KeyOrder::Arrival)
}

/// One batch of `ROWS_PER_BATCH` rows whose sequences continue the arrival sequence at `first`,
/// each with the order key `keys` gives its sequence.
fn keyed_batch(
    first: u64,
    keys: KeyOrder,
) -> (RelayRecordBatch, Arc<super::super::ReordererOrdering>) {
    let schema = test_schema(&[("sequence", ParseAsType::U64)]);
    let mut messages = Vec::new();
    let mut order = Vec::new();
    for sequence in first..first + ROWS_PER_BATCH {
        messages.push(RelayMessage {
            key: None,
            record: test_runtime_row([("sequence".to_string(), RuntimeValue::U64(sequence))]),
            acks: AckSet::empty(),
        });
        order.push(ReordererRowOrder {
            key: vec![ReorderKeyPart::UInt64(keys.key(sequence))],
            arrival_sequence: sequence,
        });
    }
    let batch = RelayRecordBatch::from_messages(schema, messages)
        .assured("every fixture row matches the fixture schema");
    (
        batch,
        Arc::new(super::super::ReordererOrdering::new(order, None)),
    )
}

/// What a model branch task recorded of its own progress. These atomics are not Shuttle scheduling
/// points, so a record changes in the same scheduling step as what it records.
#[derive(Default)]
struct BranchProgress {
    /// The batches the branch has finished.
    finished: AtomicU64,
    ended: AtomicBool,
}

/// What a reorderer branch whose one route holds what `buffer` holds answers an inspection with.
fn held_view(buffer: &mut ReordererOutputBuffer) -> HeldRowsView {
    HeldRowsView::Reorderer(ReordererHeldRows {
        pending_bytes: 0,
        key: None,
        max_time: Duration::from_secs(600),
        taken_at: Timestamp::from_unix_nanos(0),
        routes: Some(
            [ReordererRouteHeld {
                batches: buffer.held_snapshot(),
                flush: Some(RouteFlush::Unarmed),
            }]
            .into_iter()
            .collect(),
        ),
    })
}

/// What one batch waits for before its route takes it, as a batch's program waits for a worker.
enum Capacity {
    /// The batch yields once to the scheduler and goes on.
    Free,
    /// The batch waits until the test grants it room; the first batch announces its wait first.
    Held {
        waiting: Option<oneshot::Sender<()>>,
        room: Option<oneshot::Receiver<()>>,
    },
}

impl Capacity {
    async fn wait(&mut self) {
        match self {
            Self::Free => nervix_primitives::task::yield_now().await,
            Self::Held { waiting, room } => {
                if let Some(waiting) = waiting.take() {
                    waiting
                        .send(())
                        .assured("the test waits for the batch to wait for room");
                }
                if let Some(room) = room.take() {
                    // A test that never grants room drops its side, and the batch goes on only if
                    // the branch is not dropped first.
                    room.await
                        .discarded("a test that never grants room has dropped the branch first");
                }
            }
        }
    }
}

/// How a model branch task ended.
#[derive(Debug, PartialEq, Eq)]
enum BranchEnd {
    /// A stop, or the end of the command channel, ended it after its last batch.
    Stopped,
    /// A drop ended it, throwing away the batch it was running.
    Dropped,
}

/// What a model branch task left when it ended.
struct ModelBranchEnd {
    end: BranchEnd,
    /// What the branch still holds.
    buffer: ReordererOutputBuffer,
    /// What it released because the key its rows were held under ended with the unit, each
    /// release in the order that key gives its rows, in the order it released them.
    released: Vec<RelayRecordBatch>,
}

/// Releases everything `buffer` holds, in the order of the key that admitted it, into `released`.
fn release_held(buffer: &mut ReordererOutputBuffer, released: &mut Vec<RelayRecordBatch>) {
    if buffer.is_empty() {
        return;
    }
    released.push(
        buffer
            .take_ordered_batch()
            .assured("every model batch carries one order key per row"),
    );
}

/// A reorderer branch task served the way the production one serves its channels: between batches
/// it prefers its commands to its next batch and answers an inspection from a snapshot of its
/// buffer; it runs each batch through the production driver beside its commands, answering an
/// inspection from the view it took as the batch began and keeping every stop but a drop for the
/// batch's end, and tells `taken`, when given, that it holds the batch; and it ends on a stop or a
/// drop. It follows the unit's `course` as the production one does: when the unit ends for good it
/// releases every row it holds in its key's order, and every batch that reaches it afterwards with
/// that batch; a stop's finalizing flush reads the unit's `course` again and releases what is left.
async fn branch_task(
    mut commands: mpsc::Receiver<ProcessorBranchCommand>,
    mut input: mpsc::Receiver<(RelayRecordBatch, Arc<super::super::ReordererOrdering>)>,
    mut capacity: Capacity,
    mut course: watch::Receiver<UnitCourse>,
    taken: Option<mpsc::Sender<()>>,
    progress: StdArc<BranchProgress>,
) -> ModelBranchEnd {
    let mut buffer = ReordererOutputBuffer::default();
    let mut released = Vec::new();
    let mut deferred = DeferredCommands::new(nervix_primitives::sync::CancellationToken::new());
    let mut receiving = true;
    let mut on_course = UnitCourse::observe(&mut course);
    let mut watching_course = true;
    let checkpoints = CheckpointsWithoutLiveState::of(ModelKind::Reorderer);
    let end = loop {
        nervix_primitives::task::consume_budget().await;
        if let Some(command) = deferred.next() {
            match command {
                DeferredCommand::Stop(_) | DeferredCommand::Closed => break BranchEnd::Stopped,
                DeferredCommand::Checkpoint { .. } => {
                    panic!("a reorderer answers every checkpoint beside its batch");
                }
            }
        }
        nervix_primitives::select! {
            biased;
            command = commands.recv() => match command {
                Some(ProcessorBranchCommand::Inspect { response }) => {
                    answer_branch_state(response, held_view(&mut buffer));
                }
                Some(ProcessorBranchCommand::Stop(_)) | None => break BranchEnd::Stopped,
                Some(ProcessorBranchCommand::Checkpoint { .. }) => {
                    panic!("the model never asks its branch for a checkpoint between batches");
                }
                Some(ProcessorBranchCommand::HandOffAtRest(_)) => {
                    panic!("the model never offers its branch to another unit");
                }
                Some(ProcessorBranchCommand::ChangeState(_)) => {
                    panic!("no statement changes what a reorderer holds");
                }
            },
            changed = course.changed(), if watching_course => {
                if changed.is_err() {
                    watching_course = false;
                    continue;
                }
                on_course = UnitCourse::observe(&mut course);
                if on_course == UnitCourse::Ends {
                    release_held(&mut buffer, &mut released);
                }
            }
            received = input.recv(), if receiving => match received {
                Some((batch, order)) => {
                    let boundary = EventBoundary {
                        held: held_view(&mut buffer),
                        checkpoints,
                    };
                    let end = {
                        let event = std::pin::pin!(async {
                            capacity.wait().await;
                            buffer.push(batch, order, Timestamp::from_unix_nanos(1));
                        });
                        run_beside_commands(event, &mut commands, &boundary, &mut deferred).await
                    };
                    if let EventEnd::Dropped(response) = end {
                        response
                            .send(entity_drop::DiscardedWorkCounts::default())
                            .means_peer_left("model drop requester");
                        break BranchEnd::Dropped;
                    }
                    progress.finished.fetch_add(1, Ordering::Relaxed);
                    if on_course == UnitCourse::Ends {
                        release_held(&mut buffer, &mut released);
                    }
                    if let Some(taken) = &taken {
                        taken
                            .try_send(())
                            .assured("the source holds room for every batch it waits on");
                    }
                }
                None => receiving = false,
            },
        }
    };
    progress.ended.store(true, Ordering::Relaxed);
    if end == BranchEnd::Stopped && UnitCourse::current(&course) == UnitCourse::Ends {
        release_held(&mut buffer, &mut released);
    }
    ModelBranchEnd {
        end,
        buffer,
        released,
    }
}

/// What one inspection showed, and the batches the branch had finished around it.
struct Inspected {
    /// The order keys of the rows in the view, in the order the view lists them.
    keys: Vec<u64>,
    /// The batches the branch had finished before the request was made.
    finished_before: u64,
    /// The batches the branch had finished once the answer had arrived.
    finished_after: u64,
}

impl Inspected {
    /// Asks the branch `task` what it holds, or why it answers nothing.
    async fn of(
        task: &ProcessorBranchTask,
        progress: &BranchProgress,
    ) -> error_stack::Result<Self, BranchStateReadError> {
        let finished_before = progress.finished.load(Ordering::Relaxed);
        let view = inspect_branch_view(task).await?;
        let finished_after = progress.finished.load(Ordering::Relaxed);
        let HeldRowsView::Reorderer(held) = view else {
            panic!("a reorderer answers with reorderer rows");
        };
        let mut keys = Vec::new();
        for route in held.routes.as_deref().unwrap_or_default() {
            for batch in route.batches.entries() {
                for row in batch.row_order.iter() {
                    let [ReorderKeyPart::UInt64(key)] = row.key.as_slice() else {
                        panic!("every model row has one number for its order key");
                    };
                    keys.push(*key);
                }
            }
        }
        Ok(Self {
            keys,
            finished_before,
            finished_after,
        })
    }

    /// Asserts that the view holds the whole batches the branch had finished when it answered:
    /// every batch it had finished when it was asked, none it finished after its answer, and every
    /// row in the order the batches arrived, with the key `keys` gave it.
    fn assert_whole_batches(&self, keys: KeyOrder) {
        let rows = u64::try_from(self.keys.len()).assured("bounded rows fit u64");
        assert_eq!(rows % ROWS_PER_BATCH, 0, "the view holds whole batches");
        let batches = rows / ROWS_PER_BATCH;
        assert!(
            (self.finished_before..=self.finished_after).contains(&batches),
            "the view holds {batches} batches, though the branch had finished {} when it was \
             asked and {} when its answer arrived",
            self.finished_before,
            self.finished_after,
        );
        for (arrival, key) in (0..).zip(&self.keys) {
            assert_eq!(
                *key,
                keys.key(arrival),
                "the view keeps the arrival order of the batches it holds"
            );
        }
    }
}

/// Asserts that `answer` is the refusal of a branch that takes no request any more.
fn assert_refused_as_ended(error: &Report<BranchStateReadError>) {
    assert!(
        matches!(error.current_context(), BranchStateReadError::Ended),
        "a request the task no longer takes is refused as ended: {error:?}"
    );
}

/// The branch handle a reader inspects through, the model task it reaches, and what the task
/// recorded of its progress.
struct ModelBranch {
    task: StdArc<ProcessorBranchTask>,
    commands: mpsc::Sender<ProcessorBranchCommand>,
    batches: mpsc::Sender<(RelayRecordBatch, Arc<super::super::ReordererOrdering>)>,
    /// The unit's side of the signal its branches read at their finalizing flush.
    course: watch::Sender<UnitCourse>,
    branch: nervix_primitives::task::JoinHandle<ModelBranchEnd>,
    progress: StdArc<BranchProgress>,
}

impl ModelBranch {
    fn start(capacity: Capacity) -> Self {
        Self::start_telling(capacity, None)
    }

    /// Starts a model branch that tells `taken` of every batch it holds.
    fn start_telling(capacity: Capacity, taken: Option<mpsc::Sender<()>>) -> Self {
        let (commands, command_requests) = mpsc::channel(1);
        let (unused_input, _unused_receiver) = mpsc::channel(1);
        let task = StdArc::new(ProcessorBranchTask {
            input: unused_input,
            commands: commands.clone(),
            delivery_lifetime: nervix_primitives::sync::CancellationToken::new(),
            task: nervix_primitives::sync::blocking::Mutex::new(None),
            work: None,
            continued_copy: None,
            wasm_generation: None,
            claimed: None,
            rest_tx: None,
            claim_rest: None,
            claimed_copy: None,
        });
        let (batches, batch_requests) = mpsc::channel(1);
        let (course, unit_course) = watch::channel(UnitCourse::RunsOn);
        let progress = StdArc::new(BranchProgress::default());
        let branch = nervix_primitives::task::spawn(branch_task(
            command_requests,
            batch_requests,
            capacity,
            unit_course,
            taken,
            progress.clone(),
        ));
        Self {
            task,
            commands,
            batches,
            course,
            branch,
            progress,
        }
    }
}

/// Inspections racing the batches and the task's end: each one is answered with whole batches in
/// arrival order, also while a batch is under way, or refused once the task no longer takes it, and
/// never answered after the end.
fn inspections_racing_batches_and_the_end() {
    shuttle::future::block_on(async {
        let model = ModelBranch::start(Capacity::Free);
        let ModelBranch {
            task,
            commands,
            batches,
            course: _unit,
            branch,
            progress,
        } = model;
        let source = nervix_primitives::task::spawn(async move {
            for index in 0..BATCHES {
                batches
                    .send(batch(index * ROWS_PER_BATCH))
                    .await
                    .assured("the branch task takes every batch until it is stopped after them");
            }
        });
        let inspector = {
            let task = task.clone();
            let progress = progress.clone();
            nervix_primitives::task::spawn(async move {
                for _ in 0..INSPECTIONS {
                    let ended_before = progress.ended.load(Ordering::Relaxed);
                    match Inspected::of(&task, &progress).await {
                        Ok(inspected) => {
                            assert!(
                                !ended_before,
                                "a branch task that ended before the request answered it"
                            );
                            inspected.assert_whole_batches(KeyOrder::Arrival);
                        }
                        Err(error) => assert_refused_as_ended(&error),
                    }
                }
            })
        };
        source.await.assured(MODEL_TASK_JOINS);
        commands
            .send(ProcessorBranchCommand::Stop(
                ProcessorBranchStopMode::Detach,
            ))
            .await
            .assured("the branch task takes commands until it stops");
        let ended_branch = branch.await.assured(MODEL_TASK_JOINS);
        assert_eq!(ended_branch.end, BranchEnd::Stopped);
        assert!(
            ended_branch.released.is_empty(),
            "a key that continues releases nothing"
        );
        assert!(progress.ended.load(Ordering::Relaxed));
        inspector.await.assured(MODEL_TASK_JOINS);
        match Inspected::of(&task, &progress).await {
            Ok(_) => panic!("an inspection after the task ended is refused, never answered"),
            Err(error) => assert_refused_as_ended(&error),
        }
    });
}

#[test]
fn shuttle_a_branch_inspection_answers_whole_batches_in_arrival_order_or_is_refused_after_the_end()
{
    check_interleavings(inspections_racing_batches_and_the_end);
}

/// What the test sends a branch while its first batch waits for room.
#[derive(Debug, Clone, Copy)]
enum WhileWaiting {
    /// Only an inspection: room is granted once it is answered.
    Inspection,
    /// An inspection, then a planned stop, which waits for the batch until room is granted.
    PlannedStop,
    /// An inspection, then the drop that destroys the processor, which room is never granted to.
    Drop,
}

/// A branch whose first batch waits for room the test grants only once the branch answered an
/// inspection taken during that wait: the branch must answer it beside the batch, or no task can go
/// on. The answer holds what the branch held before the batch, nothing of the batch itself. A
/// planned stop sent during the wait ends the branch only after the batch, with the batch held; a
/// drop ends it at once, without the batch.
fn an_inspection_and_a_stop_while_a_batch_waits_for_room(while_waiting: WhileWaiting) {
    shuttle::future::block_on(async move {
        let (waiting, is_waiting) = oneshot::channel();
        let (room, granted) = oneshot::channel();
        let model = ModelBranch::start(Capacity::Held {
            waiting: Some(waiting),
            room: Some(granted),
        });
        model
            .batches
            .send(batch(0))
            .await
            .assured("the branch takes its first batch");
        is_waiting.await.assured("the first batch waits for room");
        let inspected = Inspected::of(&model.task, &model.progress)
            .await
            .assured("a branch answers an inspection while its batch waits for room");
        assert_eq!(
            inspected.finished_after, 0,
            "the answer waited for no room the batch waits for"
        );
        inspected.assert_whole_batches(KeyOrder::Arrival);
        match while_waiting {
            WhileWaiting::Inspection => {
                room.send(())
                    .assured("the waiting batch takes the room it waited for");
                model
                    .commands
                    .send(ProcessorBranchCommand::Stop(
                        ProcessorBranchStopMode::Detach,
                    ))
                    .await
                    .assured("the branch takes commands until it stops");
                let ended_branch = model.branch.await.assured(MODEL_TASK_JOINS);
                assert_eq!(ended_branch.end, BranchEnd::Stopped);
                assert_eq!(ended_branch.buffer.held_rows(), ROWS_PER_BATCH);
            }
            WhileWaiting::PlannedStop => {
                model
                    .commands
                    .send(ProcessorBranchCommand::Stop(ProcessorBranchStopMode::Evict))
                    .await
                    .assured("the branch takes a stop while its batch waits");
                // The stop is kept for the batch's end, and the branch still answers inspections.
                let inspected = Inspected::of(&model.task, &model.progress)
                    .await
                    .assured("a branch keeping a stop for its batch's end still answers");
                assert!(
                    inspected.keys.is_empty(),
                    "the view holds nothing of the batch that waits"
                );
                assert!(
                    !model.progress.ended.load(Ordering::Relaxed),
                    "a planned stop waits for the batch in hand"
                );
                room.send(())
                    .assured("the waiting batch takes the room it waited for");
                let ended_branch = model.branch.await.assured(MODEL_TASK_JOINS);
                assert_eq!(ended_branch.end, BranchEnd::Stopped);
                assert_eq!(
                    ended_branch.buffer.held_rows(),
                    ROWS_PER_BATCH,
                    "a planned stop lets the batch in hand finish"
                );
            }
            WhileWaiting::Drop => {
                let (response, answer) = oneshot::channel();
                model
                    .commands
                    .send(ProcessorBranchCommand::Stop(
                        ProcessorBranchStopMode::Discard(response),
                    ))
                    .await
                    .assured("the branch takes a drop while its batch waits");
                answer
                    .await
                    .assured("a drop is answered without the room the batch waits for");
                let ended_branch = model.branch.await.assured(MODEL_TASK_JOINS);
                assert_eq!(ended_branch.end, BranchEnd::Dropped);
                assert_eq!(
                    ended_branch.buffer.held_rows(),
                    0,
                    "a drop throws the waiting batch away"
                );
                drop(room);
            }
        }
    });
}

#[test]
fn shuttle_a_branch_answers_an_inspection_and_takes_a_stop_while_its_batch_waits_for_room() {
    for while_waiting in [
        WhileWaiting::Inspection,
        WhileWaiting::PlannedStop,
        WhileWaiting::Drop,
    ] {
        check_interleavings(move || {
            an_inspection_and_a_stop_while_a_batch_waits_for_room(while_waiting)
        });
    }
}

/// The sequences of `batch`'s rows, in the order the batch holds them.
fn sequences(batch: &RelayRecordBatch) -> Vec<u64> {
    let record_batch = batch.record_batch();
    let column = record_batch
        .column_by_name("sequence")
        .assured("every model row carries its sequence");
    let values =
        arrow_array::cast::AsArray::as_primitive::<arrow_array::types::UInt64Type>(column.as_ref());
    values.values().to_vec()
}

/// Asserts what an inspection of a branch whose key may end answers. A view holds the whole batches
/// the branch had finished, in arrival order, until the branch sees the end of the key; then the
/// branch releases them all at once, and every batch it takes afterwards with that batch.
///
/// The branch sees the end at its next turn, so a batch it took in the turn the end arrived waits
/// for that turn: with the key ended before any row, a view holds nothing or that first batch
/// alone, because the source sends the second only once the branch holds the first. With the key
/// ended before the handoff, the end follows every batch, so a branch that has released its rows
/// had finished every batch and holds nothing. `key_ended` is the unit's signal as the inspector
/// read it after the answer arrived: the end the branch saw had changed it before the branch
/// answered, so a view that lost its rows while the signal still continued fails.
fn assert_view_under_key(inspected: &Inspected, key_ends: KeyEnds, key_ended: bool) {
    match key_ends {
        KeyEnds::Never => inspected.assert_whole_batches(KeyOrder::Reversed),
        KeyEnds::BeforeRows => {
            if inspected.keys.is_empty() {
                return;
            }
            let mut first_batch = Vec::new();
            for arrival in 0..ROWS_PER_BATCH {
                first_batch.push(KeyOrder::Reversed.key(arrival));
            }
            assert_eq!(
                inspected.keys, first_batch,
                "only the first batch can reach the branch before it sees a key that ended before \
                 any row"
            );
            assert!(
                inspected.finished_after > 0,
                "a branch shows a batch only once it has finished it"
            );
        }
        KeyEnds::BeforeHandoff => {
            let released =
                key_ended && inspected.keys.is_empty() && inspected.finished_after == BATCHES;
            if !released {
                inspected.assert_whole_batches(KeyOrder::Reversed);
            }
        }
    }
}

/// When the key of a model branch's rows ends, as the change that replaces it ends it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum KeyEnds {
    /// Never: a change that keeps the key hands the unit over.
    Never,
    /// Once the branch holds every row, before the handoff, as an entity pause ends it.
    BeforeHandoff,
    /// Before any row arrives, as a domain pause's drain ends it while work is still in motion.
    BeforeRows,
}

/// A change that replaces a reorderer's key puts the unit on the course of one that ends, as
/// `ScheduledNodeTask::put_on_course` does, while inspections race the batches, the end and the
/// handoff. Every row leaves once, under the key that admitted it: the rows the branch held
/// when the key ended leave together, in that key's order, whether the branch sees the end before
/// the handoff or only at its finalizing flush, and a row that arrives after the end leaves with
/// its own batch. Every inspection answers the whole batches the branch holds in arrival order,
/// nothing once the branch has released them, or is refused once the branch ends. A change that
/// keeps the key leaves every row held for the lifecycle in effect.
fn a_branch_releases_its_held_rows_once_when_its_key_ends(key_ends: KeyEnds) {
    shuttle::future::block_on(async move {
        let batch_count = usize::try_from(BATCHES).assured("the model's batch count fits usize");
        let (taken, mut held) = mpsc::channel(batch_count);
        let model = ModelBranch::start_telling(Capacity::Free, Some(taken));
        let ModelBranch {
            task,
            commands,
            batches,
            course,
            branch,
            progress,
        } = model;
        if key_ends == KeyEnds::BeforeRows {
            UnitCourse::Ends.publish(&course);
        }
        // The source hands every batch over and waits until the branch holds it, as the gate a
        // change closes waits for what is already in motion.
        let source = nervix_primitives::task::spawn(async move {
            for index in 0..BATCHES {
                batches
                    .send(keyed_batch(index * ROWS_PER_BATCH, KeyOrder::Reversed))
                    .await
                    .assured("the branch takes every batch before it is stopped");
                held.recv()
                    .await
                    .assured("the branch tells of every batch it holds");
            }
        });
        let inspector = {
            let unit = course.subscribe();
            nervix_primitives::task::spawn(async move {
                for _ in 0..INSPECTIONS {
                    let ended_before = progress.ended.load(Ordering::Relaxed);
                    match Inspected::of(&task, &progress).await {
                        Ok(inspected) => {
                            assert!(
                                !ended_before,
                                "a branch task that ended before the request answered it"
                            );
                            let key_ended = UnitCourse::current(&unit) == UnitCourse::Ends;
                            assert_view_under_key(&inspected, key_ends, key_ended);
                        }
                        Err(error) => assert_refused_as_ended(&error),
                    }
                }
            })
        };
        source.await.assured(MODEL_TASK_JOINS);
        if key_ends == KeyEnds::BeforeHandoff {
            UnitCourse::Ends.publish(&course);
        }
        commands
            .send(ProcessorBranchCommand::Stop(
                ProcessorBranchStopMode::Detach,
            ))
            .await
            .assured("the branch task takes commands until it stops");
        let ended_branch = branch.await.assured(MODEL_TASK_JOINS);
        assert_eq!(ended_branch.end, BranchEnd::Stopped);
        let mut released = Vec::new();
        for batch in &ended_branch.released {
            released.extend(sequences(batch));
        }
        match key_ends {
            KeyEnds::Never => {
                assert!(released.is_empty(), "a key that continues releases nothing");
                assert_eq!(ended_branch.buffer.held_rows(), ROWS);
            }
            KeyEnds::BeforeHandoff => {
                let mut in_key_order: Vec<u64> = (0..ROWS).collect();
                in_key_order.reverse();
                assert_eq!(
                    released, in_key_order,
                    "every held row leaves once, together, in the order of the key that admitted \
                     it"
                );
                assert_eq!(ended_branch.buffer.held_rows(), 0);
            }
            KeyEnds::BeforeRows => {
                // Each batch leaves on its own, its rows in the order of their keys, which
                // reverses their arrival within the batch.
                let mut by_batch = Vec::new();
                for index in 0..BATCHES {
                    let first = index * ROWS_PER_BATCH;
                    let mut rows: Vec<u64> = (first..first + ROWS_PER_BATCH).collect();
                    rows.reverse();
                    by_batch.extend(rows);
                }
                assert_eq!(
                    released, by_batch,
                    "every row that arrives under an ended key leaves once, with its own batch"
                );
                assert_eq!(ended_branch.buffer.held_rows(), 0);
            }
        }
        inspector.await.assured(MODEL_TASK_JOINS);
    });
}

#[test]
fn shuttle_a_branch_whose_key_ends_releases_every_held_row_once_in_the_order_that_admitted_it() {
    for key_ends in [KeyEnds::Never, KeyEnds::BeforeHandoff, KeyEnds::BeforeRows] {
        check_interleavings(move || {
            a_branch_releases_its_held_rows_once_when_its_key_ends(key_ends)
        });
    }
}
