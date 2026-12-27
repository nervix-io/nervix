//! What a processor branch answers an inspection with, and how an inspection reaches it.
//!
//! Layer: data plane.
//! - **Owns.** The immutable view a reorderer or correlator branch task answers with: what it held
//!   at the end of its last event. Asking a branch task for its view, naming the branches one unit
//!   runs, and why a read of a processor unit's state fails.
//! - **Depends on.** Processor branch tasks and their command channels, the unit task's branch
//!   registry, and row views over shared Arrow batches.
//! - **Must not know.** Models, Plexus, sessions, Row frames or presentation formats.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        observer,
        reason = "operator inspections read what a branch task holds on explicit request"
    )
)]

use arrow_array::{TimestampNanosecondArray, UInt32Array};
use arrow_schema::FieldRef;
use error_stack::ResultExt as _;
use nervix_execution::{Cancellation, CpuForm, CpuSemaphore, Executor, MemoryClass, Reservation};
use nervix_models::ProcessorStateSection;

use super::{
    state_memory::StateMemoryMeasure,
    state_table_filter::{
        CompiledStateTableFilter, StateTableFilterError, project_runtime_rows_column,
        typed_array_from_arrow,
    },
    *,
};
use crate::runtime_schema::batch_payload_bytes;

mod counts;
mod held_table;
pub(super) mod memory;

/// Why the rows a processor branch holds could not be read.
#[derive(Debug, thiserror::Error)]
pub(crate) enum BranchStateReadError {
    #[error("the processor branch task ended or is draining and answers no inspection")]
    Ended,
    #[error("the processor has not restored its branches")]
    Unrestored,
    #[error("the processor holds no state that an inspection of its kind reads")]
    Unsupported,
    #[error("a held row could not be addressed")]
    Row,
    #[error("a held row's order key does not have the type its ordering expression produces")]
    OrderKey,
    #[error("a correlator's key program does not produce every field of its key")]
    CorrelationKey,
}

/// The logical Arrow payload bytes of one row view, as the row carrier measures payload.
pub(super) fn held_row_bytes(row: &RuntimeRow) -> u64 {
    batch_payload_bytes(&row.batch().batch().slice(row.row_index(), 1))
}

/// One batch a reorderer route holds, as an inspection and the branch's published copy read it: a
/// view of the batch's rows and their order keys, without the acknowledgements the route holds them
/// with.
#[derive(Debug, Clone)]
pub(super) struct HeldReordererBatch {
    pub(super) received_at: Timestamp,
    pub(super) row_order: Arc<super::ReordererOrdering>,
    pub(super) batch: Arc<RuntimeRecordBatch>,
    pub(super) metadata: RecordMetadataColumns,
}

impl HeldReordererBatch {
    /// The view of `batch`, which a route takes at `received_at` with the order keys `row_order`.
    pub(super) fn of(
        batch: &RelayRecordBatch,
        row_order: &Arc<super::ReordererOrdering>,
        received_at: Timestamp,
    ) -> Self {
        Self {
            received_at,
            row_order: row_order.clone(),
            batch: batch.batch.clone(),
            metadata: batch.metadata.clone(),
        }
    }
}

/// One record a correlator side holds waiting for its partner, as an inspection reads it and as a
/// saved copy of the branch keeps it: a view of the record, when it arrived, its key and the
/// materialized values its pair reads, without the acknowledgements it waits with.
#[derive(Debug, Clone)]
pub(super) struct HeldCorrelatorRecord {
    pub(super) row: RuntimeRow,
    pub(super) received_at: Timestamp,
    /// The key the record waits under, sharing the allocation of its group's key.
    pub(super) key: CorrelationKeyValue,
    /// The values the record observed as it arrived, shared by the records that arrived with it.
    /// An inspection does not show them.
    pub(super) materialized_state: Arc<super::CorrelatorSideInputs>,
}

/// What an inspection of one branch reads: what the branch held at the end of one of its events, as
/// immutable snapshots the reader copies from on its own task. Taking one copies no row.
#[derive(Debug, Clone)]
pub(super) enum HeldRowsView {
    Reorderer(ReordererHeldRows),
    Correlator(CorrelatorHeldRows),
    /// The processor holds no state an inspection of its kind reads.
    Unsupported,
}

/// What a reorderer branch held at the end of one event: every route's batches and what decides
/// when each route releases them.
#[derive(Debug, Clone)]
pub(super) struct ReordererHeldRows {
    pending_bytes: u64,
    /// The `BY` program, the place of its first order-key field among its output fields, and how
    /// many order-key fields follow from there; the fields name and type the order key's parts.
    key: Option<(Arc<VmCompiledProgram>, usize, usize)>,
    max_time: Duration,
    /// When the view was taken: a route whose flush deadline is immediate releases its rows then.
    taken_at: Timestamp,
    /// Every route's batches, in route order, or no route at all while none of them holds anything.
    routes: Option<Arc<[ReordererRouteHeld]>>,
}

#[derive(Debug, Clone)]
struct ReordererRouteHeld {
    batches: HeldRowsSnapshot<HeldReordererBatch>,
    /// When the route's flush releases what it holds, or `None` when the branch has no route at
    /// this buffer's place.
    flush: Option<RouteFlush>,
}

/// When a reorderer route's own flush releases what the route holds, apart from `MAX TIME`.
#[derive(Debug, Clone, Copy)]
pub(super) enum RouteFlush {
    /// The route has no flush deadline armed.
    Unarmed,
    /// At this domain time.
    At(Timestamp),
    /// An immediate flush, physical and due within its minimum timeout: when the view was taken.
    Immediate,
}

impl RouteFlush {
    pub(super) fn of(route: &RelayProcessorOutputNode) -> Self {
        match route.flush_timer.deadline() {
            Some(BranchBufferDeadline::Logical(deadline)) => Self::At(deadline.due_at()),
            Some(BranchBufferDeadline::Physical(_)) => Self::Immediate,
            None => Self::Unarmed,
        }
    }

    /// When the flush is due in the domain's time, for a view taken at `taken_at`, or nothing while
    /// no flush is armed.
    pub(super) fn due_at(self, taken_at: Timestamp) -> Option<Timestamp> {
        match self {
            Self::At(deadline) => Some(deadline),
            Self::Immediate => Some(taken_at),
            Self::Unarmed => None,
        }
    }

    /// When the route releases what it holds: `MAX TIME` after its first held row arrived, or its
    /// flush deadline when that comes first.
    fn release_at(
        self,
        first_received_at: Timestamp,
        max_time: Duration,
        taken_at: Timestamp,
    ) -> Timestamp {
        let by_max_time = checked_add_duration_to_timestamp(first_received_at, max_time);
        match self.due_at(taken_at) {
            Some(deadline) => by_max_time.min(deadline),
            None => by_max_time,
        }
    }
}

/// What a correlator branch held at the end of one event: the records waiting on each side.
#[derive(Debug, Clone)]
pub(super) struct CorrelatorHeldRows {
    pending_bytes: u64,
    side_input_bytes: u64,
    key_bytes: u64,
    /// A key program and how many key fields its output starts with; the fields name and type the
    /// parts of the keys records wait under. Both sides construct the same schema.
    key: Option<(Arc<VmCompiledProgram>, usize)>,
    left: HeldRowsSnapshot<HeldCorrelatorRecord>,
    right: HeldRowsSnapshot<HeldCorrelatorRecord>,
    max_time: Duration,
}

impl RelayProcessorNode {
    /// What this processor holds in one branch now, for inspections the branch answers until its
    /// next event ends. The branch task takes it before each event and whenever it answers between
    /// two of them, so it never holds part of an event: a few pointer copies for each route or side,
    /// and no row.
    pub(super) fn held_rows_view(&mut self, taken_at: Timestamp) -> HeldRowsView {
        match &mut self.operation {
            RelayProcessorOperationNode::Reorderer {
                output_routes,
                max_time,
                compiled_program,
                output_buffers,
                ..
            } => {
                // A reorderer that holds nothing, as one whose routes flush at once does between
                // its events, lists no route and so allocates nothing for the view.
                let holds_nothing = output_buffers.iter().all(ReordererOutputBuffer::is_empty);
                let routes = if holds_nothing {
                    None
                } else {
                    Some(
                        output_buffers
                            .iter_mut()
                            .enumerate()
                            .map(|(index, buffer)| ReordererRouteHeld {
                                batches: buffer.held_snapshot(),
                                flush: output_routes.routes.get(index).map(RouteFlush::of),
                            })
                            .collect(),
                    )
                };
                HeldRowsView::Reorderer(ReordererHeldRows {
                    pending_bytes: output_buffers
                        .iter()
                        .map(ReordererOutputBuffer::private_state_bytes)
                        .sum(),
                    key: compiled_program.as_deref().map(|program| {
                        (
                            program.program.clone(),
                            program.key_column_offset,
                            program.key_count,
                        )
                    }),
                    max_time: *max_time,
                    taken_at,
                    routes,
                })
            }
            RelayProcessorOperationNode::Correlator {
                max_time,
                compiled_key_programs,
                state,
                ..
            } => HeldRowsView::correlator(
                state,
                compiled_key_programs
                    .as_deref()
                    .map(|programs| (programs.left.program.clone(), programs.left.key_count)),
                *max_time,
            ),
            RelayProcessorOperationNode::Deduplicator { .. }
            | RelayProcessorOperationNode::WindowProcessor { .. }
            | RelayProcessorOperationNode::Junction { .. }
            | RelayProcessorOperationNode::Inferencer { .. }
            | RelayProcessorOperationNode::WasmProcessor { .. } => HeldRowsView::Unsupported,
        }
    }
}

impl HeldRowsView {
    pub(super) fn correlator(
        state: &mut super::CorrelatorBranchState,
        key: Option<(Arc<VmCompiledProgram>, usize)>,
        max_time: Duration,
    ) -> Self {
        let (left, right) = state.held_snapshots();
        Self::Correlator(CorrelatorHeldRows {
            pending_bytes: state.pending_storage_bytes(),
            side_input_bytes: state.retained_side_input_bytes(),
            key_bytes: state.retained_key_bytes(),
            key,
            left,
            right,
            max_time,
        })
    }

    /// Reuse the completed event's copy with the time at which the next observation begins.
    pub(super) fn observed_at(&self, now: Timestamp) -> Self {
        let mut observed = self.clone();
        if let Self::Reorderer(view) = &mut observed {
            view.taken_at = now;
        }
        observed
    }

    pub(super) fn has_rows(&self) -> bool {
        match self {
            Self::Reorderer(reorderer) => reorderer.routes.is_some(),
            Self::Correlator(correlator) => {
                !correlator.left.is_empty() || !correlator.right.is_empty()
            }
            Self::Unsupported => false,
        }
    }

    pub(super) fn pending_bytes(&self) -> u64 {
        match self {
            Self::Reorderer(reorderer) => reorderer.pending_bytes,
            Self::Correlator(correlator) => correlator.pending_bytes,
            Self::Unsupported => 0,
        }
    }

    /// Adds what the branch keeps in memory for what it holds.
    pub(super) fn measure_memory(&self, memory: &mut StateMemoryMeasure) {
        self.measure_storage(memory);
        let mut allocations = HeldAllocations::default();
        self.visit(|held| {
            allocations.include(held, memory);
        });
    }

    /// Adds what the branch keeps in memory beside the rows it holds.
    fn measure_storage(&self, memory: &mut StateMemoryMeasure) {
        memory.add_private(self.pending_bytes());
        if let Self::Correlator(correlator) = self {
            memory.add_private(correlator.side_input_bytes);
            memory.add_private(correlator.key_bytes);
        }
    }

    /// How many batches or records the branch holds.
    fn entry_count(&self) -> usize {
        match self {
            Self::Reorderer(reorderer) => {
                let mut held: usize = 0;
                for route in reorderer.routes.as_deref().unwrap_or_default() {
                    held = held
                        .checked_add(route.batches.len())
                        .assured("batches held in memory are fewer than usize::MAX");
                }
                held
            }
            Self::Correlator(correlator) => correlator
                .left
                .len()
                .checked_add(correlator.right.len())
                .assured("records held in memory are fewer than usize::MAX"),
            Self::Unsupported => 0,
        }
    }

    /// Shows everything the branch holds, in no order a caller may rely on.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "visits the batches or records in one branch's own copy")
    )]
    fn visit(&self, mut show: impl FnMut(HeldRows<'_>)) {
        match self {
            Self::Reorderer(reorderer) => {
                for route in reorderer.routes.as_deref().unwrap_or_default() {
                    route.batches.visit(|_, batch| show(HeldRows::Batch(batch)));
                }
            }
            Self::Correlator(correlator) => {
                for side in [&correlator.left, &correlator.right] {
                    side.visit(|_, record| show(HeldRows::Record(record)));
                }
            }
            Self::Unsupported => {}
        }
    }
}

/// One thing a branch holds: a batch on a route of a reorderer, or a record on a side of a
/// correlator.
#[derive(Clone, Copy)]
enum HeldRows<'a> {
    Batch(&'a HeldReordererBatch),
    Record(&'a HeldCorrelatorRecord),
}

/// The allocations behind what one branch holds that were measured so far. What several of its
/// rows share is measured once.
#[derive(Default)]
struct HeldAllocations {
    orders: HashSet<*const ReordererOrdering>,
    batches: HashSet<*const RuntimeRecordBatch>,
}

impl HeldAllocations {
    /// Adds what `held` keeps to `memory`, and tells whether it is the first to keep its batch.
    fn include(&mut self, held: HeldRows<'_>, memory: &mut StateMemoryMeasure) -> bool {
        let batch = match held {
            HeldRows::Batch(held) => {
                if self.orders.insert(Arc::as_ptr(&held.row_order)) {
                    memory.add_private(held.row_order.private_bytes());
                }
                &held.batch
            }
            HeldRows::Record(held) => held.row.batch(),
        };
        let first = self.batches.insert(Arc::as_ptr(batch));
        if first {
            memory.include_input(batch);
        }
        first
    }
}

/// Asks one branch task what it holds.
///
/// The task answers at once, from the ready copy of what it held at the end of its last event, even
/// while its current event waits for capacity, so the answer never holds part of an event. A task
/// that ended, or that ends before it takes the request, drops the request: the read is then
/// refused as [`BranchStateReadError::Ended`] rather than left waiting.
async fn inspect_branch_view(
    task: &ProcessorBranchTask,
) -> error_stack::Result<HeldRowsView, BranchStateReadError> {
    let (response, answer) = oneshot::channel();
    task.commands
        .send(ProcessorBranchCommand::Inspect { response })
        .await
        .map_err(|_| Report::new(BranchStateReadError::Ended))?;
    answer
        .await
        .map_err(|_| Report::new(BranchStateReadError::Ended))
}

/// Answers one inspection with what the branch holds. A requester that already withdrew, because
/// its deadline elapsed, receives nothing.
pub(super) fn answer_branch_state(response: oneshot::Sender<HeldRowsView>, held: HeldRowsView) {
    response
        .send(held)
        .means_peer_left("processor state inspection requester");
}

/// One branch a unit runs, and its task.
pub(super) struct SelectedStateBranch {
    pub(super) key: Option<BranchKey>,
    /// The key's live slot in the unit's registry. Releasing a key replaces its registry entry
    /// rather than changing the slot, so a slot selected live stays live.
    slot: Arc<ProcessorBranchSlot>,
}

impl SelectedStateBranch {
    /// The branch task the selection reads.
    fn task(&self) -> &ProcessorBranchTask {
        self.slot.live().assured(
            "a selection keeps only live slots, and a registry slot never changes in place",
        )
    }

    /// Every branch the unit runs. The unit task answers this from its own registry without
    /// waiting for any branch, so input dispatch is not held behind the branches' answers.
    ///
    /// A key this unit released during a partition transition is not among them: its state moves
    /// to the unit that claims it, which reports the key once it installs that state, and this unit
    /// keeps its copy only until that unit asks it to forget the key. Nor is a key whose branch a
    /// step of the unit is changing, since its task is stopping for that step.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the branch registry's iterator walks its own index map of \
                                   live and released instances, once per count of the unit and \
                                   bounded by its branches, and acquires nothing")
    )]
    fn all_running(instances: &ProcessorBranches) -> Vec<Self> {
        let mut branches = Vec::new();
        for (key, slot) in instances.branches() {
            if slot.live().is_some() {
                branches.push(Self {
                    key: key.clone(),
                    slot: slot.clone(),
                });
            }
        }
        branches
    }

    /// Answers which branches a unit runs. The branches a restore has not installed hold rows no
    /// task can tell of yet, so while a restore is pending the unit refuses rather than reporting
    /// an incomplete state as complete.
    pub(super) fn answer_all(
        response: oneshot::Sender<error_stack::Result<Vec<Self>, BranchStateReadError>>,
        instances: &ProcessorBranches,
        restore_pending: bool,
    ) {
        let answer = if restore_pending {
            Err(Report::new(BranchStateReadError::Unrestored))
        } else {
            Ok(Self::all_running(instances))
        };
        response
            .send(answer)
            .means_peer_left("processor state inspection requester");
    }
}

/// Why the state one unit keeps could not be read.
#[derive(Debug, thiserror::Error)]
pub(crate) enum ProcessorStatePageError {
    #[error("this node does not run the unit")]
    Unavailable,
    #[error("a branch of the unit could not be read")]
    Branch,
    #[error("the unit has not restored its branches")]
    Unrestored,
    /// A page waits for the tables that list its unit's branches before it takes any memory. Since
    /// then a move has put another partition in place, or a unit of this node has restored branches
    /// that one of the tables may lack. The page can go back to its wait.
    #[error("a partition that lists the unit's branches has no table here yet that can be used")]
    Unlisted,
    #[error("this node has not applied the graph the read was planned under")]
    Unapplied,
    #[error("the graph node keeps no such state table")]
    NoSuchTable,
    #[error("the stored copy of the unit's state could not be opened")]
    Stored,
    #[error("the continuation position does not belong to this state")]
    Position,
    #[error("the page could not obtain bounded execution or memory")]
    Admission,
    #[error("a held row's columns could not be gathered")]
    Columns,
    #[error("a window's rows need more memory than the node could ever hold to read them")]
    TooLarge,
    #[error("the state-table WHERE filter failed on the owner")]
    Filter,
}

impl ProcessorStatePageError {
    /// Whether the node has another graph installed than the read was planned for, or none, so that
    /// it can answer once it has installed the committed one.
    pub(super) fn awaits_installation(&self) -> bool {
        matches!(self, Self::Unavailable | Self::Unapplied)
    }
}

/// Compiled `WHERE` filter context for owner-side processor state-table reads.
pub(crate) struct ProcessorStateTableFilter {
    pub(crate) filter: CompiledStateTableFilter,
    pub(crate) partition: u32,
    pub(crate) now: Timestamp,
}

pub(super) fn map_processor_filter_error(
    error: Report<StateTableFilterError>,
) -> Report<ProcessorStatePageError> {
    error.change_context(ProcessorStatePageError::Filter)
}

fn reorderer_key_fields(
    held: &ReordererHeldRows,
) -> error_stack::Result<Vec<FieldRef>, ProcessorStatePageError> {
    let Some((program, offset, count)) = &held.key else {
        return Ok(Vec::new());
    };
    let end = offset
        .checked_add(*count)
        .ok_or_else(|| Report::new(ProcessorStatePageError::Columns))?;
    let Some(slice) = program.output_schema.fields().get(*offset..end) else {
        return Err(Report::new(ProcessorStatePageError::Columns));
    };
    Ok(slice.to_vec())
}

/// The fields that name and type the parts of the keys a correlator's records wait under, in key
/// schema order.
fn correlator_key_fields(
    held: &CorrelatorHeldRows,
) -> error_stack::Result<Vec<FieldRef>, ProcessorStatePageError> {
    let Some((program, count)) = &held.key else {
        return Ok(Vec::new());
    };
    let fields = program
        .output_schema
        .fields()
        .get(..*count)
        .ok_or_else(|| Report::new(BranchStateReadError::CorrelationKey))
        .change_context(ProcessorStatePageError::Columns)?;
    Ok(fields.to_vec())
}

/// Takes the selected rows' payload values column by column from the shared batches they live in.
/// Only the selected values are copied; the source batches are read, never rebuilt.
pub(super) fn payload_columns<'a>(
    rows: impl ExactSizeIterator<Item = &'a RuntimeRow>,
) -> error_stack::Result<Vec<ArrayRef>, ProcessorStatePageError> {
    let rows = rows.collect::<Vec<_>>();
    let Some(first) = rows.first() else {
        return Ok(Vec::new());
    };
    let columns = first.batch().batch().num_columns();
    let indices = rows
        .iter()
        .enumerate()
        .map(|(source, row)| (source, row.row_index()))
        .collect::<Vec<_>>();
    let mut gathered = Vec::with_capacity(columns);
    for column in 0..columns {
        let mut sources = Vec::with_capacity(rows.len());
        for row in &rows {
            let batch = row.batch().batch();
            if batch.num_columns() != columns {
                return Err(Report::new(ProcessorStatePageError::Columns));
            }
            sources.push(batch.column(column).as_ref());
        }
        let values = arrow_select::interleave::interleave(&sources, &indices)
            .change_context(ProcessorStatePageError::Columns)?;
        gathered.push(values);
    }
    Ok(gathered)
}

/// A datetime column: nanoseconds in UTC, exactly as a Plexus `DATETIME` is carried.
pub(super) fn timestamp_column(values: impl Iterator<Item = Timestamp>) -> ArrayRef {
    let column = TimestampNanosecondArray::from_iter_values(values.map(Timestamp::unix_nanos))
        .with_timezone("+00:00");
    StdArc::new(column)
}

#[cfg(test)]
#[path = "processor_state_inspection_tests.rs"]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "processor_state_inspection_shuttle_tests.rs"]
mod shuttle_tests;
