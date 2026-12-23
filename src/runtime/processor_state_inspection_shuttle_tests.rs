//! Branch-state inspections racing a branch task's batches, the waits of those batches and the
//! task's end, explored under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** The protocol invariants of a branch-state inspection: a request the branch task
//!   takes is answered once, with a copy of whole batches in the order they arrived; a request the
//!   task takes while a batch waits for capacity is answered without waiting for that batch; a
//!   request the task no longer takes is refused rather than left waiting; a task that has ended
//!   answers nothing; a drop throws away a batch that waits, while a planned stop waits for it.
//! - **Depends on.** The production inspection request and answer, the production reorderer buffer
//!   and its ready copy, the production driver that answers commands beside a batch, the
//!   boundary's channels and the server Shuttle runner.
//! - **Must not know.** Owner pages, Row frames, sessions or the interconnect.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]

// Unmodeled atomics are not Shuttle scheduling points, so the end the branch task records changes in
// the same scheduling step as the loop exit it records.
use nervix_model_harness::shuttle::check_interleavings;
use nervix_models::{ModelKind, ParseAsType, Timestamp};
use nervix_primitives::unmodeled::sync::atomic::{AtomicBool, Ordering};

use super::*;
use crate::{
    runtime::{
        processor_branch_events::{
            CheckpointsWithoutLiveState, DeferredCommand, DeferredCommands, EventBoundary,
            EventEnd, run_beside_commands,
        },
        processor_branch_task::ProcessorBranchStopMode,
    },
    runtime_ack::AckSet,
    runtime_schema::{RuntimeValue, test_runtime_row},
};

const MODEL_TASK_JOINS: &str =
    "Shuttle fails the whole execution when a model task panics, so no join observes one";
/// Batches the source hands the branch task while inspections race them.
const BATCHES: u64 = 2;
/// Rows in every batch, so a copy that holds a partial batch is detectable.
const ROWS_PER_BATCH: u64 = 2;
/// Inspections the reader makes while the batches arrive and the task ends.
const INSPECTIONS: usize = 2;

/// One batch of `ROWS_PER_BATCH` rows whose order keys continue the arrival sequence at `first`.
fn batch(first: u64) -> (RelayRecordBatch, Arc<super::super::ReordererOrdering>) {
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
            key: vec![ReorderKeyPart::UInt64(sequence)],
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

/// A reorderer branch task served the way the production one serves its channels: between batches
/// it prefers its commands to its next batch and answers an inspection from the ready copy of its
/// buffer; it runs each batch through the production driver beside its commands, answering an
/// inspection from the copy it took as the batch began and keeping every stop but a drop for the
/// batch's end; and it ends on a stop or a drop.
async fn branch_task(
    mut commands: mpsc::Receiver<ProcessorBranchCommand>,
    mut input: mpsc::Receiver<(RelayRecordBatch, Arc<super::super::ReordererOrdering>)>,
    mut capacity: Capacity,
    ended: StdArc<AtomicBool>,
) -> (BranchEnd, ReordererOutputBuffer) {
    let mut buffer = ReordererOutputBuffer::default();
    let mut events = HandledEvents::default();
    let mut deferred = DeferredCommands::new();
    let mut receiving = true;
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
                    answer_branch_state(response, 1, events, held_view(&mut buffer));
                }
                Some(ProcessorBranchCommand::Stop(_)) | None => break BranchEnd::Stopped,
                Some(ProcessorBranchCommand::Checkpoint { .. }) => {
                    panic!("the model never asks its branch for a checkpoint between batches");
                }
            },
            received = input.recv(), if receiving => match received {
                Some((batch, order)) => {
                    let boundary = EventBoundary {
                        incarnation: 1,
                        events,
                        held: held_view(&mut buffer),
                        checkpoints,
                    };
                    events.record();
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
                }
                None => receiving = false,
            },
        }
    };
    ended.store(true, Ordering::Relaxed);
    (end, buffer)
}

/// A read of every row a branch holds.
fn unbounded_read() -> BranchStateRead {
    BranchStateRead {
        skip: 0,
        max_rows: usize::MAX,
        max_bytes: u64::MAX,
    }
}

/// Asserts that `copy` holds exactly the whole batches the branch had handled when it took the
/// copy, every row in the order the batches arrived.
fn assert_whole_batches_in_arrival_order(copy: BranchStateCopy) {
    let HeldRowsKind::Reorderer { rows, .. } = copy.held.kind else {
        panic!("a reorderer answers with reorderer rows");
    };
    let copied = u64::try_from(rows.len()).assured("bounded rows fit u64");
    assert_eq!(copied, copy.held.rows, "an unbounded copy holds every row");
    assert_eq!(
        copied,
        copy.events * ROWS_PER_BATCH,
        "the copy holds exactly the whole batches the task had handled"
    );
    for (position, row) in rows.iter().enumerate() {
        let arrival = u64::try_from(position).assured("bounded rows fit u64");
        assert_eq!(
            row.key,
            vec![ReorderKeyPart::UInt64(arrival)],
            "the copy keeps the arrival order of the batches it holds"
        );
    }
}

/// The branch handle a reader inspects through, the model task it reaches, and the task's end.
struct ModelBranch {
    task: StdArc<ProcessorBranchTask>,
    commands: mpsc::Sender<ProcessorBranchCommand>,
    batches: mpsc::Sender<(RelayRecordBatch, Arc<super::super::ReordererOrdering>)>,
    branch: nervix_primitives::task::JoinHandle<(BranchEnd, ReordererOutputBuffer)>,
    ended: StdArc<AtomicBool>,
}

impl ModelBranch {
    fn start(capacity: Capacity) -> Self {
        let (commands, command_requests) = mpsc::channel(1);
        let (unused_input, _unused_receiver) = mpsc::channel(1);
        let task = StdArc::new(ProcessorBranchTask {
            input: unused_input,
            commands: commands.clone(),
            delivery_lifetime: nervix_primitives::sync::CancellationToken::new(),
            task: nervix_primitives::sync::blocking::Mutex::new(None),
            continued_window: false,
            wasm_generation: None,
        });
        let (batches, batch_requests) = mpsc::channel(1);
        let ended = StdArc::new(AtomicBool::new(false));
        let branch = nervix_primitives::task::spawn(branch_task(
            command_requests,
            batch_requests,
            capacity,
            ended.clone(),
        ));
        Self {
            task,
            commands,
            batches,
            branch,
            ended,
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
            branch,
            ended,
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
            let ended = ended.clone();
            nervix_primitives::task::spawn(async move {
                for _ in 0..INSPECTIONS {
                    let ended_before = ended.load(Ordering::Relaxed);
                    match read_branch_state(&task, unbounded_read()).await {
                        Ok(copy) => {
                            assert!(
                                !ended_before,
                                "a branch task that ended before the request answered it"
                            );
                            assert_whole_batches_in_arrival_order(copy);
                        }
                        Err(error) => assert!(
                            matches!(error.current_context(), BranchStateReadError::Ended),
                            "a request the task no longer takes is refused as ended: {error:?}"
                        ),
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
        let (end, _) = branch.await.assured(MODEL_TASK_JOINS);
        assert_eq!(end, BranchEnd::Stopped);
        assert!(ended.load(Ordering::Relaxed));
        inspector.await.assured(MODEL_TASK_JOINS);
        let late = read_branch_state(
            &task,
            BranchStateRead {
                skip: 0,
                max_rows: 1,
                max_bytes: u64::MAX,
            },
        )
        .await;
        match late {
            Ok(_) => panic!("an inspection after the task ended is refused, never answered"),
            Err(error) => assert!(
                matches!(error.current_context(), BranchStateReadError::Ended),
                "an inspection after the task ended is refused as ended: {error:?}"
            ),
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
        let copy = read_branch_state(&model.task, unbounded_read())
            .await
            .assured("a branch answers an inspection while its batch waits for room");
        assert_eq!(
            copy.events, 0,
            "the copy names the state before the waiting batch"
        );
        assert_whole_batches_in_arrival_order(copy);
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
                let (end, buffer) = model.branch.await.assured(MODEL_TASK_JOINS);
                assert_eq!(end, BranchEnd::Stopped);
                assert_eq!(buffer.held_rows(), ROWS_PER_BATCH);
            }
            WhileWaiting::PlannedStop => {
                model
                    .commands
                    .send(ProcessorBranchCommand::Stop(ProcessorBranchStopMode::Evict))
                    .await
                    .assured("the branch takes a stop while its batch waits");
                // The stop is kept for the batch's end, and the branch still answers inspections.
                let copy = read_branch_state(&model.task, unbounded_read())
                    .await
                    .assured("a branch keeping a stop for its batch's end still answers");
                assert_eq!(copy.events, 0);
                assert!(
                    !model.ended.load(Ordering::Relaxed),
                    "a planned stop waits for the batch in hand"
                );
                room.send(())
                    .assured("the waiting batch takes the room it waited for");
                let (end, buffer) = model.branch.await.assured(MODEL_TASK_JOINS);
                assert_eq!(end, BranchEnd::Stopped);
                assert_eq!(
                    buffer.held_rows(),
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
                let (end, buffer) = model.branch.await.assured(MODEL_TASK_JOINS);
                assert_eq!(end, BranchEnd::Dropped);
                assert_eq!(
                    buffer.held_rows(),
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
