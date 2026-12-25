//! Bounded reads of the rows that reorderer and correlator branch tasks hold.
//!
//! Layer: data plane.
//! - **Owns.** The inspection request a processor branch task answers, the ready copy of what it
//!   held at the end of its last event that it answers with, the bounded copy a reader takes of
//!   that, the unit task's selection of branch tasks, and the owner page that gathers one execution
//!   unit's copies into Arrow columns.
//! - **Depends on.** Processor branch tasks and their command channels, the unit task's branch
//!   registry, typed branch selections, row views over shared Arrow batches and the bounded
//!   executor.
//! - **Must not know.** Models, Plexus, sessions, Row frames or presentation formats.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        observer,
        reason = "operator inspections copy task-owned buffers on explicit request"
    )
)]

use arrow_array::{TimestampNanosecondArray, UInt32Array};
use arrow_schema::FieldRef;
use error_stack::ResultExt as _;
use nervix_execution::{Cancellation, CpuForm, CpuSemaphore, Executor, MemoryClass, Reservation};
use nervix_models::{ProcessorStateSection, StateInspectionBranchSelection, StateInspectionCounts};

use super::{
    state_table_filter::{
        ChunkColumns, CompiledStateTableFilter, STATE_TABLE_FILTER_CHUNK_ROWS,
        StateTableFilterError, project_runtime_rows_column, typed_array_from_arrow,
    },
    *,
};
use crate::runtime_schema::batch_payload_bytes;

pub(super) mod memory;

/// What one branch task copies of the rows it holds: the rows after the first `skip` of them, in
/// the order the task lists them, at most `max_rows` rows of at most `max_bytes` payload bytes.
#[derive(Debug, Clone, Copy)]
pub(super) struct BranchStateRead {
    pub(super) skip: u64,
    pub(super) max_rows: usize,
    pub(super) max_bytes: u64,
}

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

/// What one read copied of a branch's answer: the complete counts of everything the branch held at
/// the end of one of its events and an immutable copy of the selected rows. Row views share the
/// branch's Arrow batches; nothing the task keeps mutable is borrowed.
#[derive(Debug)]
pub(super) struct BranchStateCopy {
    /// The lifetime of the branch the task runs, which a recreated branch starts afresh.
    pub(super) incarnation: u64,
    /// The events the task has handled. Everything a branch holds changes only inside one of them,
    /// so equal events of one lifetime name one exact state.
    pub(super) events: u64,
    pub(super) held: HeldBranchRows,
}

/// Everything one branch holds, counted completely, and the rows of it a read copied.
#[derive(Debug)]
pub(super) struct HeldBranchRows {
    pub(super) rows: u64,
    pub(super) bytes: u64,
    pub(super) memory: super::state_memory::StateMemoryMeasure,
    /// The payload bytes of the copied rows, charged against the read's byte bound.
    pub(super) copied_bytes: u64,
    pub(super) kind: HeldRowsKind,
}

#[derive(Debug)]
pub(super) enum HeldRowsKind {
    Reorderer {
        /// The fields of the reorderer's key, in the order its schema declares them.
        key_fields: Vec<FieldRef>,
        rows: Vec<HeldReordererRow>,
    },
    Correlator {
        /// How many of the branch's held rows are pending on the left side; the rest are right.
        left: u64,
        /// The key's fields as the key programs type them, in key schema order.
        key_fields: Vec<FieldRef>,
        rows: Vec<HeldCorrelatorRow>,
    },
}

impl HeldRowsKind {
    fn copied(&self) -> usize {
        match self {
            Self::Reorderer { rows, .. } => rows.len(),
            Self::Correlator { rows, .. } => rows.len(),
        }
    }

    fn row_cost(
        &self,
        index: usize,
        counts: &HeldSectionRows,
        remote: bool,
    ) -> error_stack::Result<HeldRowCost, ProcessorStatePageError> {
        match self {
            Self::Reorderer { key_fields, rows } => {
                reorderer_row_cost(&rows[index], key_fields, counts, remote)
            }
            Self::Correlator {
                key_fields, rows, ..
            } => correlator_row_cost(&rows[index], key_fields, counts, remote),
        }
    }

    /// Keeps only the first `rows` copied rows.
    fn truncate(&mut self, rows: usize) {
        match self {
            Self::Reorderer { rows: held, .. } => held.truncate(rows),
            Self::Correlator { rows: held, .. } => held.truncate(rows),
        }
    }
}

/// What a held row's key adds to a page: its gathered columns, and its parts in the body that
/// carries the row to another node when the read is remote.
struct KeyCost {
    columns: u64,
    body: u64,
}

impl KeyCost {
    /// The cost of `parts`, typed as `fields` declare, or a refusal when the two disagree in
    /// length.
    fn of(
        parts: &[ReorderKeyPart],
        fields: &[FieldRef],
        first: bool,
        remote: bool,
    ) -> error_stack::Result<Self, ProcessorStatePageError> {
        if fields.len() != parts.len() {
            return Err(Report::new(ProcessorStatePageError::Columns));
        }
        let mut cost = Self {
            columns: 0,
            body: 0,
        };
        for (field, part) in fields.iter().zip(parts) {
            if remote {
                let values = memory::add(memory::slots::<u64>(1)?, part.value_bytes())?;
                // A decimal's column is wider than the one slot any other scalar takes.
                cost.body = memory::add(cost.body, values.max(part.projected_bytes()))?;
            }
            cost.columns = memory::add(
                cost.columns,
                memory::key_part(part, field.data_type(), first)?,
            )?;
        }
        Ok(cost)
    }
}

/// What admitting one copied row to a page takes: the bytes of its gathered columns, and the bytes
/// of the body that carries it to another node.
struct HeldRowCost {
    section: ProcessorStateSection,
    columns: u64,
    body: u64,
    first_in_section: bool,
}

/// One row a reorderer holds back on one output route.
#[derive(Debug)]
pub(super) struct HeldReordererRow {
    pub(super) row: RuntimeRow,
    /// The route the row waits on, numbered from zero in declaration order.
    pub(super) output: u32,
    pub(super) key: Vec<ReorderKeyPart>,
    pub(super) received_at: Timestamp,
    /// When the route releases its held rows: `MAX TIME` after the first of them arrived, or the
    /// route's flush deadline when that comes first.
    pub(super) release_at: Timestamp,
}

/// One row a correlator holds waiting for its match, with the key it waits under.
#[derive(Debug)]
pub(super) struct HeldCorrelatorRow {
    pub(super) side: CorrelatorSide,
    pub(super) row: RuntimeRow,
    pub(super) key: CorrelationKeyValue,
    pub(super) received_at: Timestamp,
    pub(super) timeout_at: Timestamp,
}

/// How much of a branch's held rows one read still skips and copies, consumed in the order the
/// branch lists its rows.
pub(super) struct HeldRowsBudget {
    skip: u64,
    rows: usize,
    bytes: u64,
    copied_bytes: u64,
    full: bool,
}

impl HeldRowsBudget {
    pub(super) fn new(read: BranchStateRead) -> Self {
        Self {
            skip: read.skip,
            rows: read.max_rows,
            bytes: read.max_bytes,
            copied_bytes: 0,
            full: read.max_rows == 0,
        }
    }

    /// Skips up to `available` leading rows, returning how many of them the read skips.
    pub(super) fn skip(&mut self, available: usize) -> usize {
        let available_rows = u64::try_from(available).assured("an addressable row count fits u64");
        let skipped = self.skip.min(available_rows);
        self.skip = self
            .skip
            .checked_sub(skipped)
            .verified("skipped is the smaller of skip and the available rows");
        usize::try_from(skipped).assured("a skip never exceeds the addressable rows it skips")
    }

    /// Whether the next row, of `bytes` payload bytes, is copied. Once a row does not fit, the read
    /// copies nothing more, so the copied rows stay one contiguous run of the branch's order.
    pub(super) fn admit(&mut self, bytes: u64) -> bool {
        if self.full {
            return false;
        }
        let Some(total) = self.copied_bytes.checked_add(bytes) else {
            self.full = true;
            return false;
        };
        if total > self.bytes {
            self.full = true;
            return false;
        }
        self.copied_bytes = total;
        self.rows = self
            .rows
            .checked_sub(1)
            .verified("a read with no rows left is full and returned above");
        self.full = self.rows == 0;
        true
    }

    pub(super) fn is_full(&self) -> bool {
        self.full
    }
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

/// One record a correlator side holds waiting for its partner, as an inspection reads it: a view
/// of the record and when it arrived, without the acknowledgements it waits with.
#[derive(Debug, Clone)]
pub(super) struct HeldCorrelatorRecord {
    pub(super) row: RuntimeRow,
    pub(super) received_at: Timestamp,
    /// The key the record waits under, sharing the allocation of its group's key.
    pub(super) key: CorrelationKeyValue,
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

    pub(super) fn measure_memory(&self, memory: &mut super::state_memory::StateMemoryMeasure) {
        memory.add_private(self.pending_bytes());
        let mut batches = HashSet::default();
        match self {
            Self::Reorderer(reorderer) => {
                let mut orders = HashSet::default();
                for route in reorderer.routes.as_deref().unwrap_or_default() {
                    for entry in route.batches.entries() {
                        if orders.insert(Arc::as_ptr(&entry.row_order)) {
                            memory.add_private(entry.row_order.private_bytes());
                        }
                        if batches.insert(Arc::as_ptr(&entry.batch)) {
                            memory.include_input(&entry.batch);
                        }
                    }
                }
            }
            Self::Correlator(correlator) => {
                memory.add_private(correlator.side_input_bytes);
                memory.add_private(correlator.key_bytes);
                for entry in correlator
                    .left
                    .entries()
                    .into_iter()
                    .chain(correlator.right.entries())
                {
                    if batches.insert(Arc::as_ptr(entry.row.batch())) {
                        memory.include_input(entry.row.batch());
                    }
                }
            }
            Self::Unsupported => {}
        }
    }

    pub(super) fn copy_for_side(
        &self,
        read: BranchStateRead,
        side: Option<CorrelatorSide>,
    ) -> error_stack::Result<HeldBranchRows, BranchStateReadError> {
        match self {
            Self::Reorderer(held) => held.copy(read),
            Self::Correlator(held) => held.copy(read, side),
            Self::Unsupported => Err(Report::new(BranchStateReadError::Unsupported)),
        }
    }
}

impl ReordererHeldRows {
    fn copy(
        &self,
        read: BranchStateRead,
    ) -> error_stack::Result<HeldBranchRows, BranchStateReadError> {
        let key_fields = match &self.key {
            Some((program, offset, count)) => {
                let end = offset
                    .checked_add(*count)
                    .ok_or_else(|| Report::new(BranchStateReadError::OrderKey))?;
                program
                    .output_schema
                    .fields()
                    .get(*offset..end)
                    .ok_or_else(|| Report::new(BranchStateReadError::OrderKey))?
                    .to_vec()
            }
            None => Vec::new(),
        };
        let views = self.routes.as_deref().unwrap_or_default();
        let routes = views
            .iter()
            .map(|route| route.batches.entries())
            .collect::<Vec<_>>();
        let mut rows = 0_u64;
        let mut bytes = 0_u64;
        let mut resident = super::state_memory::StateMemoryMeasure::default();
        resident.add_private(self.pending_bytes);
        let mut orders = HashSet::default();
        let mut batches = HashSet::default();
        for held in routes.iter().flatten() {
            let batch_rows = u64::try_from(held.batch.batch().num_rows())
                .assured("an addressable row count fits u64");
            rows = rows
                .checked_add(batch_rows)
                .assured("rows a node holds in memory are fewer than 2^64");
            bytes = bytes
                .checked_add(held.batch.estimated_bytes())
                .assured("bytes a node holds in memory are fewer than 2^64");
            if batches.insert(Arc::as_ptr(&held.batch)) {
                resident.include_input(&held.batch);
            }
            if orders.insert(Arc::as_ptr(&held.row_order)) {
                resident.add_private(held.row_order.private_bytes());
            }
        }
        let mut budget = HeldRowsBudget::new(read);
        let mut copied = Vec::new();
        for (index, (route, batches)) in views.iter().zip(&routes).enumerate() {
            if budget.is_full() {
                break;
            }
            let Some(first) = batches.first() else {
                continue;
            };
            let flush = route
                .flush
                .ok_or_else(|| Report::new(BranchStateReadError::Row))?;
            let release_at = flush.release_at(first.received_at, self.max_time, self.taken_at);
            let output =
                u32::try_from(index).map_err(|_| Report::new(BranchStateReadError::Row))?;
            copy_held_route(batches, output, release_at, &mut budget, &mut copied)?;
        }
        Ok(HeldBranchRows {
            rows,
            bytes,
            memory: resident,
            copied_bytes: budget.copied_bytes,
            kind: HeldRowsKind::Reorderer {
                key_fields,
                rows: copied,
            },
        })
    }
}

/// Copies the rows one reorderer route held, `batches` in arrival order, within `budget`: each row
/// after those the budget still skips, with its order key, its arrival time and the route's
/// `release_at`. The copies are views over the held batches; no value is rebuilt.
pub(super) fn copy_held_route(
    batches: &[&HeldReordererBatch],
    output: u32,
    release_at: Timestamp,
    budget: &mut HeldRowsBudget,
    copied: &mut Vec<HeldReordererRow>,
) -> error_stack::Result<(), BranchStateReadError> {
    for held in batches {
        if budget.is_full() {
            break;
        }
        let rows = held.batch.batch().num_rows();
        let skipped = budget.skip(rows);
        for index in skipped..rows {
            let Some(order) = held.row_order.get(index) else {
                return Err(Report::new(BranchStateReadError::OrderKey));
            };
            let Some(metadata) = held.metadata.row(index) else {
                return Err(Report::new(BranchStateReadError::Row));
            };
            let row = RuntimeRow::new(held.batch.clone(), index, metadata)
                .change_context(BranchStateReadError::Row)?;
            if !budget.admit(held_row_bytes(&row)) {
                break;
            }
            copied.push(HeldReordererRow {
                row,
                output,
                key: order.key.clone(),
                received_at: held.received_at,
                release_at,
            });
        }
    }
    Ok(())
}

impl CorrelatorHeldRows {
    /// The fields that name and type the parts of the keys this branch's records wait under, in
    /// key schema order; none while the branch holds no record.
    fn key_fields(&self) -> error_stack::Result<Vec<FieldRef>, BranchStateReadError> {
        let Some((program, count)) = &self.key else {
            return Ok(Vec::new());
        };
        let fields = program
            .output_schema
            .fields()
            .get(..*count)
            .ok_or_else(|| Report::new(BranchStateReadError::CorrelationKey))?;
        Ok(fields.to_vec())
    }

    fn copy(
        &self,
        read: BranchStateRead,
        side: Option<CorrelatorSide>,
    ) -> error_stack::Result<HeldBranchRows, BranchStateReadError> {
        let key_fields = self.key_fields()?;
        let left = self.left.entries();
        let right = self.right.entries();
        let left_rows = u64::try_from(left.len()).assured("an addressable count fits u64");
        let right_rows = u64::try_from(right.len()).assured("an addressable count fits u64");
        let rows = match side {
            Some(CorrelatorSide::Left) => left_rows,
            Some(CorrelatorSide::Right) => right_rows,
            None => left_rows
                .checked_add(right_rows)
                .assured("rows a node holds in memory are fewer than 2^64"),
        };
        // A waiting record is a view of the batch it arrived in and keeps that batch alive, so the
        // branch holds those batches' payload bytes, each counted once however many waiting records
        // share it, as a reorderer counts the batches its routes hold. The pass visits each waiting
        // record once without copying it.
        let mut batches = HashSet::default();
        let mut bytes = 0_u64;
        let mut resident = super::state_memory::StateMemoryMeasure::default();
        resident.add_private(self.pending_bytes);
        resident.add_private(self.side_input_bytes);
        resident.add_private(self.key_bytes);
        for held in left.iter().chain(&right) {
            let batch = held.row.batch();
            if batches.insert(Arc::as_ptr(batch).addr()) {
                bytes = bytes
                    .checked_add(batch.estimated_bytes())
                    .assured("bytes a node holds in memory are fewer than 2^64");
                resident.include_input(batch);
            }
        }
        let mut budget = HeldRowsBudget::new(read);
        let mut copied = Vec::new();
        for (entry_side, held) in [
            (CorrelatorSide::Left, &left),
            (CorrelatorSide::Right, &right),
        ] {
            if side.is_some_and(|wanted| wanted != entry_side) {
                continue;
            }
            let skipped = budget.skip(held.len());
            for entry in &held[skipped..] {
                let row = entry.row.clone();
                if !budget.admit(held_row_bytes(&row)) {
                    break;
                }
                copied.push(HeldCorrelatorRow {
                    side: entry_side,
                    row,
                    key: entry.key.clone(),
                    received_at: entry.received_at,
                    timeout_at: checked_add_duration_to_timestamp(entry.received_at, self.max_time),
                });
            }
        }
        Ok(HeldBranchRows {
            rows,
            bytes,
            memory: resident,
            copied_bytes: budget.copied_bytes,
            kind: HeldRowsKind::Correlator {
                left: match side {
                    Some(CorrelatorSide::Right) => 0,
                    _ => left_rows,
                },
                key_fields,
                rows: copied,
            },
        })
    }
}

/// A branch task's answer to an inspection: the rows it held at the end of its last event, named
/// by the events it had handled then.
#[derive(Debug)]
pub(super) struct BranchStateView {
    incarnation: u64,
    events: u64,
    held: HeldRowsView,
}

/// Asks one branch task for the rows it holds, waits for its answer, and copies what `read`
/// selects of it on the calling task.
///
/// The task answers at once, from the ready copy of what it held at the end of its last event, even
/// while its current event waits for capacity, so the answer never holds part of an event. A task
/// that ended, or that ends before it takes the request, drops the request: the read is then
/// refused as [`BranchStateReadError::Ended`] rather than left waiting. The caller bounds the whole
/// wait with the inspection read deadline.
async fn inspect_branch_view(
    task: &ProcessorBranchTask,
) -> error_stack::Result<BranchStateView, BranchStateReadError> {
    let (response, answer) = oneshot::channel();
    task.commands
        .send(ProcessorBranchCommand::Inspect { response })
        .await
        .map_err(|_| Report::new(BranchStateReadError::Ended))?;
    answer
        .await
        .map_err(|_| Report::new(BranchStateReadError::Ended))
}

#[cfg(test)]
pub(super) async fn read_branch_state(
    branch: &ProcessorBranchTask,
    read: BranchStateRead,
) -> error_stack::Result<BranchStateCopy, BranchStateReadError> {
    read_branch_state_for_side(branch, read, None).await
}

async fn read_branch_state_for_side(
    task: &ProcessorBranchTask,
    read: BranchStateRead,
    side: Option<CorrelatorSide>,
) -> error_stack::Result<BranchStateCopy, BranchStateReadError> {
    let view = inspect_branch_view(task).await?;
    Ok(BranchStateCopy {
        incarnation: view.incarnation,
        events: view.events,
        held: view.held.copy_for_side(read, side)?,
    })
}

/// The events a branch task has handled that can change what it holds: ticks, batches,
/// materialized retries and force flushes. An inspection names the exact state it copied by this
/// count.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct HandledEvents {
    count: u64,
}

impl HandledEvents {
    /// Counts one more handled event.
    pub(super) fn record(&mut self) {
        self.count = self
            .count
            .checked_add(1)
            .assured("a branch handles fewer than 2^64 events");
    }
}

/// Answers one inspection with what the branch held once it had handled `events`. A requester that
/// already withdrew, because its deadline elapsed, receives nothing.
pub(super) fn answer_branch_state(
    response: oneshot::Sender<BranchStateView>,
    incarnation: u64,
    events: HandledEvents,
    held: HeldRowsView,
) {
    response
        .send(BranchStateView {
            incarnation,
            events: events.count,
            held,
        })
        .means_peer_left("processor state inspection requester");
}

/// The branch tasks one inspection reads, in canonical branch order.
pub(super) struct SelectedStateBranches {
    pub(super) branches: Vec<SelectedStateBranch>,
}

pub(super) struct SelectedStateBranch {
    pub(super) key: Option<BranchKey>,
    /// The key's live slot in the unit's registry. Releasing a key replaces its registry entry
    /// rather than changing the slot, so a slot selected live stays live.
    slot: Arc<ProcessorBranchSlot>,
}

impl SelectedStateBranch {
    /// The branch task the selection reads.
    pub(super) fn task(&self) -> &ProcessorBranchTask {
        self.slot.live().assured(
            "a selection keeps only live slots, and a registry slot never changes in place",
        )
    }
}

impl SelectedStateBranches {
    /// Selects the branch tasks of one unit an inspection reads. The unit task answers this from
    /// its own registry without waiting for any branch, so input dispatch is not held behind the
    /// branches' answers.
    ///
    /// A read of one branch compares fingerprints over the unit's live branches: the
    /// fingerprint is the only identity the request carries, and the visit is the one a read of all
    /// branches makes, bounded by the processor's branch count.
    ///
    /// A key this unit released during a partition transition is not read here: its state moves
    /// to the unit that claims it, which reports the key once it installs that state, and this unit
    /// keeps its copy only until that unit asks it to forget the key. Nor is a key whose branch a
    /// step of the unit is changing, since its task is stopping for that step.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the read walks the partition's published view once per \
                                   inspection, bounded by the partition's branches, and takes \
                                   each branch's short lock")
    )]
    pub(super) fn select(
        parts: &ProcessorParts,
        selection: StateInspectionBranchSelection,
    ) -> Self {
        let mut branches = Vec::new();
        let read = parts.read();
        for branch in read.held(parts.node()) {
            let HeldBranch { key, slot, .. } = branch;
            if slot.live().is_none() {
                continue;
            }
            let selected = match selection {
                StateInspectionBranchSelection::All => true,
                StateInspectionBranchSelection::Unparametrized => key.is_none(),
                StateInspectionBranchSelection::Branch(wanted) => match &key {
                    Some(key) => key.fingerprint() == wanted,
                    None => false,
                },
            };
            if selected {
                branches.push(SelectedStateBranch { key, slot });
            }
        }
        branches.sort_by(|left, right| BranchKey::canonical_order(&left.key, &right.key));
        Self { branches }
    }

    /// Answers a unit's branch selection for one inspection. The branches a restore has not
    /// installed hold rows no task can copy yet, so while a restore is pending the inspection is
    /// refused rather than reporting an incomplete state as complete.
    pub(super) fn answer(
        response: oneshot::Sender<error_stack::Result<Self, BranchStateReadError>>,
        parts: &ProcessorParts,
        selection: StateInspectionBranchSelection,
        restore_pending: bool,
    ) {
        let answer = if restore_pending {
            Err(Report::new(BranchStateReadError::Unrestored))
        } else {
            Ok(Self::select(parts, selection))
        };
        response
            .send(answer)
            .means_peer_left("processor state inspection requester");
    }
}

/// Why one unit's owner page could not be read.
#[derive(Debug, thiserror::Error)]
pub(crate) enum ProcessorStatePageError {
    #[error("the processor's unit has no task on this node")]
    Unavailable,
    #[error("a branch of the processor could not be read")]
    Branch,
    #[error("the processor has not restored its branches")]
    Unrestored,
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
    #[error("the read may include a key the unit released to the unit that claims it")]
    Moving,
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
    let context = match error.current_context() {
        StateTableFilterError::Admission => ProcessorStatePageError::Admission,
        _ => ProcessorStatePageError::Filter,
    };
    error.change_context(context)
}

/// One owner-side read of a processor unit's state page: the unit, what it selects, where it
/// resumes and the bounds of what it returns.
pub(crate) struct ProcessorStatePageRead<'a> {
    pub(crate) domain: &'a DomainName,
    pub(crate) processor: &'a NodeRef,
    pub(crate) unit: Unit,
    pub(crate) selection: StateInspectionBranchSelection,
    /// The single table to read (`Some` for `SHOW ... STATE <table>`, `None` for count-only
    /// `DESCRIBE`).
    pub(crate) table: Option<ProcessorStateSection>,
    /// Optional compiled `WHERE` predicate evaluated on the owner.
    pub(crate) where_filter: Option<ProcessorStateTableFilter>,
    pub(crate) after: Option<(Option<BranchKeyFingerprint>, u64)>,
    pub(crate) bounds: ProcessorStatePageBounds,
}

/// Effective owner-side bounds after the coordinator and local capability checks.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ProcessorStatePageBounds {
    pub(crate) rows: usize,
    pub(crate) bytes: u64,
    /// What admitting the page's rows also sets aside for the reply that carries them.
    pub(crate) reply: PageReply,
}

/// How an owner page reaches its reader, which decides what admitting its rows also sets aside.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PageReply {
    /// This node presents the page itself and writes its rows as Row frames: nothing is set aside.
    Local,
    /// Another node reads the page, which travels as a descriptor and native Arrow bodies. The
    /// page sets aside `descriptor` for the descriptor's encoding. It charges `framing` when it
    /// admits a section's first row and body bytes for every admitted row.
    Remote {
        descriptor: u64,
        framing: u64,
        preferred_body_bytes: u32,
    },
}

impl PageReply {
    /// The eight-byte little-endian length that frames a page stream's descriptor.
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "a page stream frames its descriptor with an eight-byte little-endian length"
        )
    )]
    pub(crate) const DESCRIPTOR_LENGTH_BYTES: u64 = 8;

    /// The charge of the job that computes one body's digest: the least a bounded job carries.
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "a bounded executor job carries a charge of at least one byte"
        )
    )]
    pub(crate) const DIGEST_JOB_BYTES: u64 = 1;

    /// The reply to another node under `executor`'s bounds: what its descriptor takes and each
    /// body's framing.
    pub(crate) fn remote(executor: &Executor, preferred_body_bytes: u32) -> Self {
        Self::Remote {
            descriptor: Self::descriptor_share(executor),
            framing: Self::body_framing(executor),
            preferred_body_bytes,
        }
    }

    /// The reader holds the encoded bodies beside what their decoded batches keep, one byte for
    /// each encoded byte by the decoder's own charge, so the bodies it prefers take at most half
    /// the bulk room it has free. Each section's decoded schema and arrays come on top, which the
    /// reader admits with the bodies once their schemas are known.
    pub(crate) fn preferred_body_bytes(executor: &Executor) -> u32 {
        let available = executor.memory(MemoryClass::Bulk).available_bytes();
        let per_byte = crate::runtime_schema::SNAPSHOT_SECTION_KEPT_BYTES_PER_ENCODED_BYTE
            .checked_add(1)
            .assured("one encoded byte has a bounded read charge");
        // A preference past what the request carries prefers every body length it can name.
        u32::try_from(available / per_byte).unwrap_or(u32::MAX)
    }

    pub(super) fn optional_bodies_fit(self, bytes: u64) -> bool {
        match self {
            Self::Local => true,
            Self::Remote {
                preferred_body_bytes,
                ..
            } => bytes <= u64::from(preferred_body_bytes),
        }
    }

    /// What a page another node reads sets aside ahead for its descriptor under `executor`'s
    /// bounds: the largest descriptor a bulk page stream carries, the length that frames it, and
    /// the job that computes each body's digest, one body at a time.
    pub(crate) fn descriptor_share(executor: &nervix_execution::Executor) -> u64 {
        let descriptor = nervix_interconnect::PoolClass::Bulk.payload_limit(executor);
        let framed = descriptor
            .checked_add(Self::DESCRIPTOR_LENGTH_BYTES)
            .assured("the bulk payload bound leaves room for its length");
        framed
            .checked_add(Self::DIGEST_JOB_BYTES)
            .assured("the bulk payload bound leaves room for its digest job")
    }

    /// The most one Arrow body's framing, its schema, record batch header and buffer padding, adds
    /// to its rows' bytes under `executor`'s bounds: the bound on one sealed snapshot header.
    pub(crate) fn body_framing(executor: &nervix_execution::Executor) -> u64 {
        executor.limits().snapshot_header_bytes.as_u64()
    }

    /// Seed an owner page's bulk allowance with room for its logical payload, row selection
    /// slots, and any reply. The page measures the selected columns under that allowance. It
    /// retries a required charge that needs more room, and stops before an optional row that does
    /// not fit.
    pub(crate) fn initial_share(self, executor: &Executor, max_rows: u64, max_bytes: u64) -> u64 {
        if max_rows == 0 {
            return 1;
        }
        let free = executor.memory(MemoryClass::Bulk).available_bytes();
        let Some(seed) = self.seed_bytes(max_rows, max_bytes) else {
            return free.max(1);
        };
        seed.min(free).max(1)
    }

    fn seed_bytes(self, max_rows: u64, max_bytes: u64) -> Option<u64> {
        use std::mem::size_of;

        let row_view = size_of::<HeldReordererRow>()
            .max(size_of::<super::window_state::WindowEntrySnapshot>());
        let selection = size_of::<&RuntimeRow>().checked_add(size_of::<(usize, usize)>())?;
        let row_slots = row_view
            .checked_add(selection)?
            .checked_add(size_of::<ProcessorStateRun>())?;
        let row_slots = u64::try_from(row_slots).assured("row metadata sizes fit u64");
        let working = max_rows.checked_mul(row_slots)?.checked_add(max_bytes)?;
        match self {
            Self::Local => Some(working),
            Self::Remote {
                descriptor,
                framing,
                ..
            } => working
                .checked_add(max_bytes)?
                .checked_add(descriptor)?
                .checked_add(framing),
        }
    }
}

/// One execution unit's page of the rows its reorderer or correlator branches hold.
pub(crate) struct ProcessorStatePage {
    /// While the processor's parametrizer moves keys between units, the stamp of the moves the
    /// unit took part in, loaded before the page read its state; absent outside a transition.
    pub(crate) partition_moves: Option<u64>,
    /// The exact cut the page was read from: every selected branch's identity, lifetime and handled
    /// events.
    pub(crate) fingerprint: [u8; 32],
    /// The membership high watermark of the branches read: the latest lifetime any of them began,
    /// or zero when no branch was selected.
    pub(crate) generation: u64,
    pub(crate) counts: StateInspectionCounts,
    pub(crate) offset: u64,
    pub(crate) last_branch: Option<BranchKeyFingerprint>,
    pub(crate) more: bool,
    /// Zero-based examined-row offsets of each returned row when a `WHERE` filter ran on the
    /// owner; empty for unfiltered reads.
    pub(crate) examined_offsets: Vec<u64>,
    /// The returned rows in the unit's row order, as runs of consecutive rows that share one
    /// section and one branch. A section's columns hold its rows in the order its runs list them.
    pub(crate) runs: Vec<ProcessorStateRun>,
    pub(crate) sections: Vec<ProcessorStateSectionColumns>,
    /// A published-state reader retains admission for its newly built page through projection.
    pub(crate) memory: Option<ProcessorStatePageMemory>,
}

/// Keeps the page's allocation admission and decoded publication storage alive through encoding.
pub(crate) struct ProcessorStatePageMemory {
    pub(super) _reservation: nervix_execution::Reservation,
    pub(super) _windows: Vec<super::window_state::AdmittedWindowSnapshot>,
    /// What a page read for another node set aside for its reply; absent for a page that set
    /// nothing aside.
    pub(super) reply: Option<ReplyMemory>,
}

impl ProcessorStatePageMemory {
    /// Takes what the page set aside for its reply to another node.
    pub(crate) fn take_reply(&mut self) -> Option<ReplyMemory> {
        self.reply.take()
    }
}

/// What a page read for another node set aside for its reply when it admitted its rows, so that
/// encoding the reply never waits for room the page itself holds.
pub(crate) struct ReplyMemory {
    /// Encodes the reply's descriptor.
    pub(crate) descriptor: nervix_execution::Reservation,
    /// Encodes the bodies: every admitted row's bytes, and each section body's framing.
    pub(crate) bodies: nervix_execution::Reservation,
    /// The most one body's Arrow framing adds to its rows' bytes.
    pub(crate) framing: u64,
}

/// One section of a unit page: how many rows of it the unit holds, and the returned rows as Arrow
/// columns, payload first and then the columns the section appends.
pub(crate) struct ProcessorStateSectionColumns {
    pub(crate) section: ProcessorStateSection,
    /// Every row of this section the unit holds, including the rows the page omits.
    pub(crate) rows: u64,
    /// The returned rows' payload columns.
    pub(crate) payload: Vec<ArrayRef>,
    /// The returned rows' appended columns: a reorderer's output, its order keys, the received time
    /// and the release deadline; a correlator side's key fields, received time and timeout
    /// deadline.
    pub(crate) appended: Vec<ArrayRef>,
    /// A reorderer's order-key fields, or a correlator side's key fields, as the key programs type
    /// them.
    pub(crate) key_fields: Vec<FieldRef>,
}

/// A run of consecutive returned rows that belong to one section and one branch.
pub(crate) struct ProcessorStateRun {
    pub(crate) section: ProcessorStateSection,
    pub(crate) branch: Option<BranchKey>,
    pub(crate) rows: usize,
}

impl ProcessorStateRun {
    pub(super) fn continues(
        &self,
        section: ProcessorStateSection,
        branch: &Option<BranchKey>,
    ) -> bool {
        self.section == section
            && self.branch.as_ref().map(BranchKey::fingerprint)
                == branch.as_ref().map(BranchKey::fingerprint)
    }
}

/// The columns of a page, and the runs that order its returned rows.
struct GatheredSections {
    runs: Vec<ProcessorStateRun>,
    sections: Vec<ProcessorStateSectionColumns>,
}

/// One selected branch's answer, kept beside the key it was selected by.
struct CopiedBranch {
    key: Option<BranchKey>,
    held: HeldBranchRows,
}

impl Runtime {
    /// Reads one page of the rows a local reorderer or correlator unit holds.
    ///
    /// The unit task names the selected branch tasks; each branch task then copies what it holds
    /// between two of its batches, after skipping the rows earlier pages returned, within the rows
    /// and bytes still left. Every selected branch is asked even once the page is full, because the
    /// counts are complete and the page names the exact state of every branch. The caller bounds the
    /// whole read with the inspection deadline.
    ///
    /// While the processor's parametrizer moves keys between units, the page answers only for the
    /// keys the unit holds and has not released: it loads the unit's moves fence before it reads
    /// anything, refuses a read that may include a key the unit released, refuses a page during
    /// which the unit took part in a move, and reports the fence's stamp so the reader detects a
    /// move between this page and another unit's.
    pub(crate) async fn local_processor_state_page(
        &self,
        executor: &Executor,
        read: ProcessorStatePageRead<'_>,
    ) -> error_stack::Result<ProcessorStatePage, ProcessorStatePageError> {
        let unit = nervix_models::DomainNodeUnitRef::new(
            nervix_models::DomainNodeRef::node_in(
                read.domain.clone(),
                read.processor.kind,
                read.processor.identifier.clone(),
            ),
            read.unit,
        );
        let fence = self.unit_moves_fence(&unit);
        let partition_moves = match &fence {
            Some(fence) if !fence.admits(&read.selection) => {
                return Err(Report::new(ProcessorStatePageError::Moving));
            }
            Some(fence) => Some(fence.moves()),
            None => None,
        };
        let mut page = self.local_unit_processor_state_page(executor, read).await?;
        if !self.unit_moves_held(&unit, fence.as_ref()) {
            return Err(Report::new(ProcessorStatePageError::Moving));
        }
        page.partition_moves = partition_moves;
        Ok(page)
    }

    /// Reads one page of the unit's state, of whichever kind the processor keeps.
    async fn local_unit_processor_state_page(
        &self,
        executor: &Executor,
        read: ProcessorStatePageRead<'_>,
    ) -> error_stack::Result<ProcessorStatePage, ProcessorStatePageError> {
        if let ModelKind::Inferencer = read.processor.kind {
            return self.local_inferencer_state_page(executor, read).await;
        }
        if let ModelKind::Deduplicator | ModelKind::WindowProcessor = read.processor.kind {
            return self
                .local_published_processor_state_page(executor, read)
                .await;
        }
        let ProcessorStatePageRead {
            domain,
            processor,
            unit,
            selection,
            table,
            where_filter,
            after,
            bounds,
        } = read;
        let selected = self
            .select_held_processor_branches(domain, processor, unit, selection)
            .await?;
        if let Some(where_filter) = where_filter {
            return self
                .local_filtered_held_processor_state_page(
                    executor,
                    FilteredHeldPageInput {
                        kind: processor.kind,
                        selected,
                        table,
                        where_filter,
                        after,
                        bounds,
                    },
                )
                .await;
        }
        let side = match table {
            Some(ProcessorStateSection::Left) => Some(CorrelatorSide::Left),
            Some(ProcessorStateSection::Right) => Some(CorrelatorSide::Right),
            _ => None,
        };
        let copied = copy_unfiltered_held_branches(selected, side, after, bounds).await?;
        self.held_rows_page(executor, processor.kind, table, bounds.reply, copied)
            .await
    }

    async fn select_held_processor_branches(
        &self,
        domain: &DomainName,
        processor: &NodeRef,
        unit: Unit,
        selection: StateInspectionBranchSelection,
    ) -> error_stack::Result<SelectedStateBranches, ProcessorStatePageError> {
        let reads = {
            let execution = self
                .inner
                .executions
                .get(domain)
                .ok_or_else(|| Report::new(ProcessorStatePageError::Unavailable))?;
            execution
                .node_tasks
                .get(&NodeUnitRef::new(processor.clone(), unit))
                .ok_or_else(|| Report::new(ProcessorStatePageError::Unavailable))?
                .reads
                .clone()
        };
        let (response, selected) = oneshot::channel();
        reads
            .send(ProcessorUnitRead::SelectStateBranches {
                selection,
                response,
            })
            .await
            .map_err(|_| Report::new(ProcessorStatePageError::Unavailable))?;
        match selected.await {
            Ok(Ok(selected)) => Ok(selected),
            Ok(Err(error)) => {
                let context = match error.current_context() {
                    BranchStateReadError::Unrestored => ProcessorStatePageError::Unrestored,
                    _ => ProcessorStatePageError::Branch,
                };
                Err(error.change_context(context))
            }
            Err(_) => Err(Report::new(ProcessorStatePageError::Unavailable)),
        }
    }

    /// Reads one filtered page of a local reorderer or correlator unit, projecting referenced
    /// Arrow columns in bounded chunks and applying the VM predicate behind `CpuSemaphore::DataPath`
    /// while respecting `LIMIT`, byte limits, and bulk memory admission.
    async fn local_filtered_held_processor_state_page(
        &self,
        executor: &Executor,
        input: FilteredHeldPageInput,
    ) -> error_stack::Result<ProcessorStatePage, ProcessorStatePageError> {
        let FilteredHeldPageInput {
            kind,
            selected,
            table,
            where_filter,
            after,
            bounds,
        } = input;
        let side = match (kind, table) {
            (ModelKind::Reorderer, Some(ProcessorStateSection::Pending) | None) => None,
            (ModelKind::Correlator, Some(ProcessorStateSection::Left)) => {
                Some(CorrelatorSide::Left)
            }
            (ModelKind::Correlator, Some(ProcessorStateSection::Right)) => {
                Some(CorrelatorSide::Right)
            }
            _ => return Err(Report::new(ProcessorStatePageError::Columns)),
        };
        let start = match after {
            Some((_, offset)) => offset,
            None => 0,
        };
        let mut state = FilteredHeldPageState {
            counts: StateInspectionCounts::default(),
            resident: super::state_memory::StateMemoryMeasure::default(),
            previous_branch: None,
            memory: HeldRowsMemory::new(executor, bounds.reply)?,
            remote: matches!(bounds.reply, PageReply::Remote { .. }),
            admitted: AdmittedRows::default(),
            rows_left: bounds.rows,
            bytes_left: bounds.bytes,
            full: bounds.rows == 0,
            examined_offsets: Vec::new(),
            start,
        };
        let mut digest = nervix_crypto::digest::Sha256::new();
        digest.update(b"nervix/state-inspection/processor-branches");
        let mut generation = 0_u64;
        let mut copies = Vec::with_capacity(selected.branches.len());

        for branch in selected.branches {
            nervix_primitives::task::consume_budget().await;
            let view = inspect_branch_view(branch.task())
                .await
                .change_context(ProcessorStatePageError::Branch)?;
            let fingerprint = branch.key.as_ref().map(BranchKey::fingerprint);
            match fingerprint {
                Some(fingerprint) => {
                    digest.update(&[1]);
                    digest.update(fingerprint.fingerprint());
                }
                None => digest.update(&[0]),
            }
            digest.update(&view.incarnation.to_be_bytes());
            digest.update(&view.events.to_be_bytes());
            generation = generation.max(view.incarnation);
            state.counts.branches = state
                .counts
                .branches
                .checked_add(u64::from(fingerprint.is_some()))
                .assured("branches a node holds in memory are fewer than 2^64");

            let held = match view.held {
                HeldRowsView::Reorderer(held) => {
                    filter_reorderer_branch(
                        executor,
                        &where_filter,
                        branch.key.as_ref(),
                        fingerprint,
                        held,
                        &mut state,
                    )
                    .await?
                }
                HeldRowsView::Correlator(held) => {
                    let wanted_side =
                        side.ok_or_else(|| Report::new(ProcessorStatePageError::Columns))?;
                    filter_correlator_branch(
                        executor,
                        &where_filter,
                        branch.key.as_ref(),
                        fingerprint,
                        wanted_side,
                        held,
                        &mut state,
                    )
                    .await?
                }
                HeldRowsView::Unsupported => {
                    return Err(Report::new(ProcessorStatePageError::Columns));
                }
            };
            copies.push(CopiedBranch {
                key: branch.key,
                held,
            });
        }
        if start > state.counts.rows
            || after.is_some_and(|(expected, _)| expected != state.previous_branch)
        {
            return Err(Report::new(ProcessorStatePageError::Position));
        }
        state.counts.resident_memory = Some(state.resident.report());
        let offset = if !state.full {
            state.counts.rows
        } else if let Some(&last_examined) = state.examined_offsets.last() {
            last_examined
                .checked_add(1)
                .ok_or_else(|| Report::new(ProcessorStatePageError::Position))?
        } else {
            start
        };
        let HeldRowsMemory {
            memory: charge,
            reply,
            bodies,
        } = state.memory;
        let admitted = state.admitted;
        let last_branch = admitted.last_branch;
        let (gathered, rows_memory, reply) = executor
            .run(
                CpuForm::Behind(CpuSemaphore::Control),
                charge,
                move |charge, cancellation| {
                    cancellation
                        .check()
                        .change_context(ProcessorStatePageError::Admission)?;
                    let gathered = match kind {
                        ModelKind::Reorderer => reorderer_sections(copies, &admitted)?,
                        ModelKind::Correlator => correlator_sections(copies, &admitted, table)?,
                        _ => return Err(Report::new(ProcessorStatePageError::Columns)),
                    };
                    memory::assert_buffers(&gathered.sections, admitted.columns);
                    assert_eq!(gathered.runs.capacity(), admitted.runs);
                    let memory = HeldRowsMemory {
                        memory: charge,
                        reply,
                        bodies,
                    };
                    let (rows_memory, reply) = memory.finish()?;
                    Ok::<_, Report<ProcessorStatePageError>>((gathered, rows_memory, reply))
                },
            )
            .await
            .change_context(ProcessorStatePageError::Admission)??;
        Ok(ProcessorStatePage {
            partition_moves: None,
            fingerprint: digest.finish(),
            generation,
            counts: state.counts,
            offset,
            last_branch,
            more: offset < state.counts.rows,
            examined_offsets: state.examined_offsets,
            runs: gathered.runs,
            sections: gathered.sections,
            memory: Some(ProcessorStatePageMemory {
                _reservation: rows_memory,
                _windows: Vec::new(),
                reply,
            }),
        })
    }

    /// The page of the rows `copied` holds for a `kind` unit: admitted to the bulk memory the
    /// page holds, those it keeps gathered into columns, and what it set aside for `reply`.
    async fn held_rows_page(
        &self,
        executor: &Executor,
        kind: ModelKind,
        table: Option<ProcessorStateSection>,
        reply: PageReply,
        copied: CopiedPage,
    ) -> error_stack::Result<ProcessorStatePage, ProcessorStatePageError> {
        let CopiedPage {
            copies,
            start,
            counts,
            generation,
            digest,
        } = copied;
        let memory = HeldRowsMemory::new(executor, reply)?;
        let held = self
            .processor_state_sections(executor, kind, table, copies, memory)
            .await?;
        let offset = start
            .checked_add(held.admitted.returned)
            .ok_or_else(|| Report::new(ProcessorStatePageError::Position))?;
        let (rows_memory, reply) = held.memory.finish()?;
        let gathered = held.gathered;
        Ok(ProcessorStatePage {
            partition_moves: None,
            fingerprint: digest.finish(),
            generation,
            counts,
            offset,
            last_branch: held.admitted.last_branch,
            more: offset < counts.rows,
            examined_offsets: Vec::new(),
            runs: gathered.runs,
            sections: gathered.sections,
            memory: Some(ProcessorStatePageMemory {
                _reservation: rows_memory,
                _windows: Vec::new(),
                reply,
            }),
        })
    }

    /// Admits the copied rows to `memory` and gathers those it keeps into Arrow columns per
    /// section, on the bulk executor, before any column is built.
    async fn processor_state_sections(
        &self,
        executor: &Executor,
        kind: ModelKind,
        table: Option<ProcessorStateSection>,
        mut copies: Vec<CopiedBranch>,
        memory: HeldRowsMemory,
    ) -> error_stack::Result<HeldSections, ProcessorStatePageError> {
        let HeldRowsMemory {
            memory: charge,
            reply,
            bodies,
        } = memory;
        executor
            .run(
                CpuForm::Behind(CpuSemaphore::Control),
                charge,
                move |charge, cancellation| {
                    cancellation
                        .check()
                        .change_context(ProcessorStatePageError::Admission)?;
                    let mut memory = HeldRowsMemory {
                        memory: charge,
                        reply,
                        bodies,
                    };
                    let admitted = memory.admit_copies(&mut copies, cancellation)?;
                    let gathered = match kind {
                        ModelKind::Reorderer => reorderer_sections(copies, &admitted)?,
                        ModelKind::Correlator => correlator_sections(copies, &admitted, table)?,
                        _ => return Err(Report::new(ProcessorStatePageError::Columns)),
                    };
                    memory::assert_buffers(&gathered.sections, admitted.columns);
                    assert_eq!(gathered.runs.capacity(), admitted.runs);
                    Ok(HeldSections {
                        gathered,
                        memory,
                        admitted,
                    })
                },
            )
            .await
            .change_context(ProcessorStatePageError::Admission)?
    }
}

/// What reading a unit's selected branches came to before their rows are admitted to a page:
/// every branch's copied rows, the offset the page starts at, the complete counts, the newest
/// incarnation and the fingerprint so far.
struct CopiedPage {
    copies: Vec<CopiedBranch>,
    start: u64,
    counts: StateInspectionCounts,
    generation: u64,
    digest: nervix_crypto::digest::Sha256,
}

/// The columns of a page of held rows, the memory that holds them, and what admitting its rows
/// left it with.
struct HeldSections {
    gathered: GatheredSections,
    memory: HeldRowsMemory,
    admitted: AdmittedRows,
}

/// The bulk memory of a page of held rows: the bytes of the rows' gathered columns and, for a page
/// another node reads, what encoding its reply takes, set aside as the rows are admitted.
struct HeldRowsMemory {
    memory: Reservation,
    reply: PageReply,
    /// The bytes set aside so far for the bodies of a reply to another node.
    bodies: u64,
}

/// What admitting the copied rows left a page with.
#[derive(Default)]
struct AdmittedRows {
    returned: u64,
    rows: HeldSectionRows,
    columns: u64,
    runs: usize,
    last_branch: Option<BranchKeyFingerprint>,
}

#[derive(Default)]
struct HeldSectionRows {
    pending: usize,
    left: usize,
    right: usize,
}

impl HeldSectionRows {
    fn record(&mut self, section: ProcessorStateSection) {
        let count = match section {
            ProcessorStateSection::Pending => &mut self.pending,
            ProcessorStateSection::Left => &mut self.left,
            ProcessorStateSection::Right => &mut self.right,
            _ => unreachable!("held rows only have pending, left and right sections"),
        };
        *count = count
            .checked_add(1)
            .assured("a page's row limit bounds its sections");
    }
}

impl HeldRowsMemory {
    /// A page another node reads sets aside its descriptor before admitting rows.
    fn new(
        executor: &Executor,
        reply: PageReply,
    ) -> error_stack::Result<Self, ProcessorStatePageError> {
        let mut page = Self {
            memory: executor.charge_nothing(MemoryClass::Bulk),
            reply,
            bodies: 0,
        };
        if let PageReply::Remote { descriptor, .. } = reply {
            page.reserve(descriptor)?;
        }
        Ok(page)
    }

    /// Takes `bytes` more, as a charge the page requires: drawn from the page's allowance, a share
    /// without room for it runs the read again within a larger one.
    fn reserve(&mut self, bytes: u64) -> error_stack::Result<(), ProcessorStatePageError> {
        let total = self
            .memory
            .bytes()
            .checked_add(bytes)
            .ok_or_else(|| Report::new(ProcessorStatePageError::Admission))?;
        self.memory
            .grow_to(total)
            .change_context(ProcessorStatePageError::Admission)
    }

    /// Admits the copied rows in page order while the page's share has room for each now, and
    /// keeps only those. Every row after the page's first is optional, so the page ends before the
    /// first row the share has no room for, with its complete counts. The first row is required: a
    /// share without room for it runs the read again within a larger one.
    fn admit_copies(
        &mut self,
        copies: &mut [CopiedBranch],
        cancellation: &Cancellation,
    ) -> error_stack::Result<AdmittedRows, ProcessorStatePageError> {
        let mut admitted = AdmittedRows::default();
        let mut full = false;
        let remote = matches!(self.reply, PageReply::Remote { .. });
        for copy in copies.iter_mut() {
            cancellation
                .check()
                .change_context(ProcessorStatePageError::Admission)?;
            let mut kept = 0_usize;
            if !full {
                let mut section = None;
                for index in 0..copy.held.kind.copied() {
                    let cost = copy.held.kind.row_cost(index, &admitted.rows, remote)?;
                    let new_run = section != Some(cost.section);
                    if !self.admit(&cost, new_run, admitted.returned == 0)? {
                        full = true;
                        break;
                    }
                    if new_run {
                        admitted.runs = admitted
                            .runs
                            .checked_add(1)
                            .assured("a page has at most one run per row");
                        section = Some(cost.section);
                    }
                    admitted.rows.record(cost.section);
                    admitted.columns = memory::add(admitted.columns, cost.columns)?;
                    kept = kept
                        .checked_add(1)
                        .assured("a page keeps no more rows than were copied");
                    admitted.returned = admitted
                        .returned
                        .checked_add(1)
                        .assured("a page returns fewer rows than its unit holds");
                }
            }
            copy.held.kind.truncate(kept);
            if kept > 0 {
                admitted.last_branch = copy.key.as_ref().map(BranchKey::fingerprint);
            }
        }
        Ok(admitted)
    }

    /// Admits one row whose columns, and for another node its body, take `cost`. A page's `first`
    /// row is required; every later row joins only while the share has room for it now.
    fn admit(
        &mut self,
        cost: &HeldRowCost,
        new_run: bool,
        first: bool,
    ) -> error_stack::Result<bool, ProcessorStatePageError> {
        let mut body = cost.body;
        if let PageReply::Remote { framing, .. } = self.reply
            && cost.first_in_section
        {
            body = memory::add(body, framing)?;
        }
        let bodies = memory::add(self.bodies, body)?;
        if !first && !self.reply.optional_bodies_fit(bodies) {
            return Ok(false);
        }
        let run = memory::slots::<ProcessorStateRun>(usize::from(new_run))?;
        let charge = memory::add(memory::add(cost.columns, body)?, run)?;
        let target = self
            .memory
            .bytes()
            .checked_add(charge)
            .ok_or_else(|| Report::new(ProcessorStatePageError::Admission))?;
        if first {
            self.memory
                .grow_to(target)
                .change_context(ProcessorStatePageError::Admission)?;
        } else if self.memory.try_grow_to(target).is_err() {
            return Ok(false);
        }
        self.bodies = bodies;
        Ok(true)
    }

    /// The page's memory split into what its rows hold and, for a reply to another node, what it
    /// set aside for encoding the reply.
    fn finish(
        self,
    ) -> error_stack::Result<(Reservation, Option<ReplyMemory>), ProcessorStatePageError> {
        match self.reply {
            PageReply::Local => Ok((self.memory, None)),
            PageReply::Remote {
                descriptor,
                framing,
                ..
            } => {
                let (descriptor, rest) = self
                    .memory
                    .split(descriptor)
                    .change_context(ProcessorStatePageError::Admission)?;
                let (bodies, rest) = rest
                    .split(self.bodies)
                    .change_context(ProcessorStatePageError::Admission)?;
                let reply = ReplyMemory {
                    descriptor,
                    bodies,
                    framing,
                };
                Ok((rest, Some(reply)))
            }
        }
    }
}

/// Appends one returned row to the run it continues, or opens the next run.
pub(super) fn extend_runs(
    runs: &mut Vec<ProcessorStateRun>,
    section: ProcessorStateSection,
    branch: &Option<BranchKey>,
) {
    if let Some(last) = runs.last_mut()
        && last.continues(section, branch)
    {
        last.rows = last
            .rows
            .checked_add(1)
            .assured("a run counts rows of one bounded page");
        return;
    }
    runs.push(ProcessorStateRun {
        section,
        branch: branch.clone(),
        rows: 1,
    });
}

fn reorderer_sections(
    copies: Vec<CopiedBranch>,
    admitted: &AdmittedRows,
) -> error_stack::Result<GatheredSections, ProcessorStatePageError> {
    let mut held_rows = 0_u64;
    let mut key_fields = Vec::new();
    let mut runs = Vec::with_capacity(admitted.runs);
    let mut rows = Vec::<&HeldReordererRow>::with_capacity(admitted.rows.pending);
    for copy in &copies {
        held_rows = held_rows
            .checked_add(copy.held.rows)
            .ok_or_else(|| Report::new(ProcessorStatePageError::Columns))?;
        let HeldRowsKind::Reorderer {
            key_fields: fields,
            rows: held,
        } = &copy.held.kind
        else {
            return Err(Report::new(ProcessorStatePageError::Columns));
        };
        if key_fields.is_empty() {
            key_fields.clone_from(fields);
        }
        for row in held {
            extend_runs(&mut runs, ProcessorStateSection::Pending, &copy.key);
            rows.push(row);
        }
    }
    let payload = payload_columns(rows.iter().map(|row| &row.row))?;
    // The output route, the received time, the release deadline, then every field of the key,
    // which the table names in its `ordering_key` scope after every `state` column.
    let appended_columns = key_fields
        .len()
        .checked_add(3)
        .assured("a key program's fields are far fewer than usize::MAX");
    let mut appended = Vec::with_capacity(appended_columns);
    if !rows.is_empty() {
        let output: ArrayRef = StdArc::new(UInt32Array::from_iter_values(
            rows.iter().map(|row| row.output),
        ));
        appended.push(output);
        appended.push(timestamp_column(rows.iter().map(|row| row.received_at)));
        appended.push(timestamp_column(rows.iter().map(|row| row.release_at)));
        if rows.iter().any(|row| row.key.len() != key_fields.len()) {
            return Err(Report::new(ProcessorStatePageError::Columns));
        }
        for (index, field) in key_fields.iter().enumerate() {
            let parts = rows.iter().map(|row| &row.key[index]);
            let column = super::processor_key_columns::named_key_column(
                field.data_type(),
                parts,
                rows.len(),
            )
            .change_context(ProcessorStatePageError::Columns)?;
            appended.push(column);
        }
    }
    Ok(GatheredSections {
        runs,
        sections: vec![ProcessorStateSectionColumns {
            section: ProcessorStateSection::Pending,
            rows: held_rows,
            payload,
            appended,
            key_fields,
        }],
    })
}

fn correlator_sections(
    copies: Vec<CopiedBranch>,
    admitted: &AdmittedRows,
    table: Option<ProcessorStateSection>,
) -> error_stack::Result<GatheredSections, ProcessorStatePageError> {
    let mut left_rows = 0_u64;
    let mut right_rows = 0_u64;
    let mut runs = Vec::with_capacity(admitted.runs);
    let mut left = Vec::<&HeldCorrelatorRow>::with_capacity(admitted.rows.left);
    let mut right = Vec::<&HeldCorrelatorRow>::with_capacity(admitted.rows.right);
    let mut key_fields = Vec::new();
    for copy in &copies {
        let HeldRowsKind::Correlator {
            left: held_left,
            key_fields: fields,
            rows: held,
        } = &copy.held.kind
        else {
            return Err(Report::new(ProcessorStatePageError::Columns));
        };
        if key_fields.is_empty() {
            key_fields.clone_from(fields);
        }
        let held_right = copy
            .held
            .rows
            .checked_sub(*held_left)
            .ok_or_else(|| Report::new(ProcessorStatePageError::Columns))?;
        left_rows = left_rows
            .checked_add(*held_left)
            .ok_or_else(|| Report::new(ProcessorStatePageError::Columns))?;
        right_rows = right_rows
            .checked_add(held_right)
            .ok_or_else(|| Report::new(ProcessorStatePageError::Columns))?;
        for row in held {
            match row.side {
                CorrelatorSide::Left => {
                    extend_runs(&mut runs, ProcessorStateSection::Left, &copy.key);
                    left.push(row);
                }
                CorrelatorSide::Right => {
                    extend_runs(&mut runs, ProcessorStateSection::Right, &copy.key);
                    right.push(row);
                }
            }
        }
    }
    let mut sections = Vec::with_capacity(ProcessorStateSection::FIXED_SECTION_COUNT);
    for (section, held_rows, rows) in [
        (ProcessorStateSection::Left, left_rows, left),
        (ProcessorStateSection::Right, right_rows, right),
    ] {
        if table.is_some_and(|wanted| wanted != section) {
            continue;
        }
        let payload = payload_columns(rows.iter().map(|row| &row.row))?;
        // The received time and the timeout deadline, then the key the records wait under, every
        // field in key schema order: the table's `correlation_key` columns, after every `state`
        // column.
        let mut appended = Vec::new();
        if !rows.is_empty() {
            if rows
                .iter()
                .any(|row| row.key.parts().len() != key_fields.len())
            {
                return Err(Report::new(ProcessorStatePageError::Columns));
            }
            appended.reserve_exact(
                key_fields
                    .len()
                    .checked_add(2)
                    .assured("a key schema's fields are far fewer than usize::MAX"),
            );
            appended.push(timestamp_column(rows.iter().map(|row| row.received_at)));
            appended.push(timestamp_column(rows.iter().map(|row| row.timeout_at)));
            for (index, field) in key_fields.iter().enumerate() {
                let parts = rows.iter().map(|row| &row.key.parts()[index]);
                let column = super::processor_key_columns::named_key_column(
                    field.data_type(),
                    parts,
                    rows.len(),
                )
                .change_context(ProcessorStatePageError::Columns)?;
                appended.push(column);
            }
        }
        sections.push(ProcessorStateSectionColumns {
            section,
            rows: held_rows,
            payload,
            appended,
            key_fields: key_fields.clone(),
        });
    }
    Ok(GatheredSections { runs, sections })
}

fn reorderer_row_cost(
    row: &HeldReordererRow,
    key_fields: &[FieldRef],
    counts: &HeldSectionRows,
    remote: bool,
) -> error_stack::Result<HeldRowCost, ProcessorStatePageError> {
    let timing = memory::slots::<i64>(2)?;
    let first = counts.pending == 0;
    let metadata = memory::add(timing, memory::slots::<u32>(1)?)?;
    let mut body = if remote {
        memory::add(held_row_bytes(&row.row), metadata)?
    } else {
        0
    };
    let mut columns = memory::payload_row(&row.row, first)?;
    columns = memory::add(columns, memory::fixed_columns(metadata, 3, first)?)?;
    columns = memory::add(columns, memory::slots::<&HeldReordererRow>(1)?)?;
    let key = KeyCost::of(&row.key, key_fields, first, remote)?;
    body = memory::add(body, key.body)?;
    columns = memory::add(columns, key.columns)?;
    Ok(HeldRowCost {
        section: ProcessorStateSection::Pending,
        columns,
        body,
        first_in_section: first,
    })
}

fn correlator_row_cost(
    row: &HeldCorrelatorRow,
    key_fields: &[FieldRef],
    counts: &HeldSectionRows,
    remote: bool,
) -> error_stack::Result<HeldRowCost, ProcessorStatePageError> {
    let timing = memory::slots::<i64>(2)?;
    let (section, first) = match row.side {
        CorrelatorSide::Left => (ProcessorStateSection::Left, counts.left == 0),
        CorrelatorSide::Right => (ProcessorStateSection::Right, counts.right == 0),
    };
    let mut body = if remote {
        memory::add(held_row_bytes(&row.row), timing)?
    } else {
        0
    };
    let mut columns = memory::payload_row(&row.row, first)?;
    columns = memory::add(columns, memory::fixed_columns(timing, 2, first)?)?;
    columns = memory::add(columns, memory::slots::<&HeldCorrelatorRow>(1)?)?;
    let key = KeyCost::of(row.key.parts(), key_fields, first, remote)?;
    body = memory::add(body, key.body)?;
    columns = memory::add(columns, key.columns)?;
    Ok(HeldRowCost {
        section,
        columns,
        body,
        first_in_section: first,
    })
}

async fn evaluate_reorderer_chunk(
    executor: &Executor,
    where_filter: &ProcessorStateTableFilter,
    branch: Option<&BranchKey>,
    key_fields: &[FieldRef],
    chunk: &[(HeldReordererRow, u64)],
) -> error_stack::Result<Vec<usize>, ProcessorStatePageError> {
    let Some((first, _)) = chunk.first() else {
        return Ok(Vec::new());
    };
    let payload_cols = first.row.batch().batch().num_columns();
    let row_refs: Vec<&RuntimeRow> = chunk.iter().map(|(row, _)| &row.row).collect();
    let branch_columns = where_filter
        .filter
        .project_single_branch_columns(branch, chunk.len())
        .map_err(map_processor_filter_error)?;
    // The `state` columns are the row's own, then its route, received time and release deadline;
    // the key's fields are the `ordering_key` columns.
    let output_col = payload_cols;
    let received_col = payload_cols
        .checked_add(1)
        .ok_or_else(|| Report::new(ProcessorStatePageError::Filter))?;
    let release_col = received_col
        .checked_add(1)
        .ok_or_else(|| Report::new(ProcessorStatePageError::Filter))?;
    let mut state_columns = Vec::with_capacity(where_filter.filter.state_columns().len());
    for &col_idx in where_filter.filter.state_columns() {
        let column = if col_idx < payload_cols {
            project_runtime_rows_column(&row_refs, col_idx).map_err(map_processor_filter_error)?
        } else if col_idx == output_col {
            nervix_vm::TypedArray::UInt32(UInt32Array::from_iter_values(
                chunk.iter().map(|(row, _)| row.output),
            ))
        } else if col_idx == received_col {
            typed_array_from_arrow(timestamp_column(
                chunk.iter().map(|(row, _)| row.received_at),
            ))
            .map_err(map_processor_filter_error)?
        } else if col_idx == release_col {
            typed_array_from_arrow(timestamp_column(
                chunk.iter().map(|(row, _)| row.release_at),
            ))
            .map_err(map_processor_filter_error)?
        } else {
            return Err(Report::new(ProcessorStatePageError::Filter));
        };
        state_columns.push(column);
    }
    let mut key_columns = Vec::with_capacity(where_filter.filter.key_columns().len());
    for &key_pos in where_filter.filter.key_columns() {
        let field = key_fields
            .get(key_pos)
            .ok_or_else(|| Report::new(ProcessorStatePageError::Filter))?;
        if chunk
            .iter()
            .any(|(row, _)| row.key.len() != key_fields.len())
        {
            return Err(Report::new(ProcessorStatePageError::Columns));
        }
        let array = super::processor_key_columns::named_key_column(
            field.data_type(),
            chunk.iter().map(|(row, _)| &row.key[key_pos]),
            chunk.len(),
        )
        .change_context(ProcessorStatePageError::Columns)?;
        key_columns.push(typed_array_from_arrow(array).map_err(map_processor_filter_error)?);
    }
    where_filter
        .filter
        .evaluate_chunk(
            executor,
            where_filter.partition,
            ChunkColumns {
                branch: branch_columns,
                state: state_columns,
                key: key_columns,
            },
            chunk.len(),
            where_filter.now,
        )
        .await
        .map_err(map_processor_filter_error)
}

struct FilteredHeldPageInput {
    kind: ModelKind,
    selected: SelectedStateBranches,
    table: Option<ProcessorStateSection>,
    where_filter: ProcessorStateTableFilter,
    after: Option<(Option<BranchKeyFingerprint>, u64)>,
    bounds: ProcessorStatePageBounds,
}

struct FilteredHeldPageState {
    counts: StateInspectionCounts,
    resident: super::state_memory::StateMemoryMeasure,
    previous_branch: Option<BranchKeyFingerprint>,
    memory: HeldRowsMemory,
    remote: bool,
    admitted: AdmittedRows,
    rows_left: usize,
    bytes_left: u64,
    full: bool,
    examined_offsets: Vec<u64>,
    start: u64,
}

async fn copy_unfiltered_held_branches(
    selected: SelectedStateBranches,
    side: Option<CorrelatorSide>,
    after: Option<(Option<BranchKeyFingerprint>, u64)>,
    bounds: ProcessorStatePageBounds,
) -> error_stack::Result<CopiedPage, ProcessorStatePageError> {
    let start = match after {
        Some((_, offset)) => offset,
        None => 0,
    };
    let mut skip = start;
    let mut rows_left = bounds.rows;
    let mut bytes_left = bounds.bytes;
    let mut counts = StateInspectionCounts::default();
    let mut resident = super::state_memory::StateMemoryMeasure::default();
    let mut previous_branch = None;
    let mut digest = nervix_crypto::digest::Sha256::new();
    digest.update(b"nervix/state-inspection/processor-branches");
    let mut generation = 0_u64;
    let mut copies = Vec::with_capacity(selected.branches.len());
    for branch in selected.branches {
        nervix_primitives::task::consume_budget().await;
        let read = BranchStateRead {
            skip,
            max_rows: rows_left,
            max_bytes: bytes_left,
        };
        let copy = read_branch_state_for_side(branch.task(), read, side)
            .await
            .change_context(ProcessorStatePageError::Branch)?;
        let fingerprint = branch.key.as_ref().map(BranchKey::fingerprint);
        match fingerprint {
            Some(fingerprint) => {
                digest.update(&[1]);
                digest.update(fingerprint.fingerprint());
            }
            None => digest.update(&[0]),
        }
        digest.update(&copy.incarnation.to_be_bytes());
        digest.update(&copy.events.to_be_bytes());
        generation = generation.max(copy.incarnation);
        let held = copy.held;
        resident.include(&held.memory);
        counts.rows = counts
            .rows
            .checked_add(held.rows)
            .ok_or_else(|| Report::new(ProcessorStatePageError::Admission))?;
        counts.bytes = counts
            .bytes
            .checked_add(held.bytes)
            .ok_or_else(|| Report::new(ProcessorStatePageError::Admission))?;
        counts.branches = counts
            .branches
            .checked_add(u64::from(fingerprint.is_some()))
            .assured("branches a node holds in memory are fewer than 2^64");
        if skip > 0 && skip <= held.rows {
            previous_branch = fingerprint;
        }
        let skipped = skip.min(held.rows);
        skip = skip
            .checked_sub(skipped)
            .verified("skipped is the smaller of skip and the branch's rows");
        let copied = held.kind.copied();
        if copied > 0 {
            rows_left = rows_left
                .checked_sub(copied)
                .ok_or_else(|| Report::new(ProcessorStatePageError::Branch))?;
            bytes_left = bytes_left
                .checked_sub(held.copied_bytes)
                .ok_or_else(|| Report::new(ProcessorStatePageError::Branch))?;
        }
        copies.push(CopiedBranch {
            key: branch.key,
            held,
        });
    }
    if start > counts.rows || after.is_some_and(|(expected, _)| expected != previous_branch) {
        return Err(Report::new(ProcessorStatePageError::Position));
    }
    counts.resident_memory = Some(resident.report());
    Ok(CopiedPage {
        copies,
        start,
        counts,
        generation,
        digest,
    })
}

struct ReordererBranchMetrics {
    rows: u64,
    bytes: u64,
    resident: super::state_memory::StateMemoryMeasure,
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

fn measure_reorderer_routes(
    pending_bytes: u64,
    routes: &[Vec<&HeldReordererBatch>],
) -> error_stack::Result<ReordererBranchMetrics, ProcessorStatePageError> {
    let mut rows = 0_u64;
    let mut bytes = 0_u64;
    let mut resident = super::state_memory::StateMemoryMeasure::default();
    resident.add_private(pending_bytes);
    let mut orders: HashSet<usize> = HashSet::default();
    let mut batches: HashSet<usize> = HashSet::default();
    for batch in routes.iter().flatten() {
        let n = u64::try_from(batch.batch.batch().num_rows())
            .assured("an addressable row count fits u64");
        rows = rows
            .checked_add(n)
            .ok_or_else(|| Report::new(ProcessorStatePageError::Admission))?;
        bytes = bytes
            .checked_add(batch.batch.estimated_bytes())
            .ok_or_else(|| Report::new(ProcessorStatePageError::Admission))?;
        if batches.insert(Arc::as_ptr(&batch.batch).addr()) {
            resident.include_input(&batch.batch);
        }
        if orders.insert(Arc::as_ptr(&batch.row_order).addr()) {
            resident.add_private(batch.row_order.private_bytes());
        }
    }
    Ok(ReordererBranchMetrics {
        rows,
        bytes,
        resident,
    })
}

async fn evaluate_branch_invariant(
    executor: &Executor,
    where_filter: &ProcessorStateTableFilter,
    branch_key: Option<&BranchKey>,
) -> error_stack::Result<Option<bool>, ProcessorStatePageError> {
    if !where_filter.filter.is_branch_only_invariant() {
        return Ok(None);
    }
    match where_filter
        .filter
        .matches_branch(
            executor,
            where_filter.partition,
            branch_key,
            where_filter.now,
        )
        .await
    {
        Ok(matched) => Ok(Some(matched)),
        Err(error) => Err(map_processor_filter_error(error)),
    }
}

fn record_filtered_branch_counts(
    state: &mut FilteredHeldPageState,
    resident: &super::state_memory::StateMemoryMeasure,
    branch_rows: u64,
    branch_bytes: u64,
    fingerprint: Option<BranchKeyFingerprint>,
) -> error_stack::Result<(u64, u64), ProcessorStatePageError> {
    let branch_start = state.counts.rows;
    state.resident.include(resident);
    state.counts.rows = state
        .counts
        .rows
        .checked_add(branch_rows)
        .ok_or_else(|| Report::new(ProcessorStatePageError::Admission))?;
    state.counts.bytes = state
        .counts
        .bytes
        .checked_add(branch_bytes)
        .ok_or_else(|| Report::new(ProcessorStatePageError::Admission))?;
    let skip_in_branch = nervix_primitives::expect_lint!(
        nervix::clamped_arithmetic,
        "a resume start at or before this branch's start skips zero rows in this branch",
        state.start.saturating_sub(branch_start)
    );
    if state.start > branch_start && state.start <= state.counts.rows {
        state.previous_branch = fingerprint;
    }
    Ok((branch_start, skip_in_branch))
}

struct ReordererChunkFlush<'a> {
    executor: &'a Executor,
    where_filter: &'a ProcessorStateTableFilter,
    branch_key: Option<&'a BranchKey>,
    fingerprint: Option<BranchKeyFingerprint>,
    branch_matches: Option<bool>,
    key_fields: &'a [FieldRef],
}

async fn flush_reorderer_chunk(
    ctx: &ReordererChunkFlush<'_>,
    chunk: &mut Vec<(HeldReordererRow, u64)>,
    branch_opened_run: &mut bool,
    state: &mut FilteredHeldPageState,
    kept: &mut Vec<HeldReordererRow>,
) -> error_stack::Result<(), ProcessorStatePageError> {
    if chunk.is_empty() || state.full {
        return Ok(());
    }
    let matched = match ctx.branch_matches {
        Some(true) => (0..chunk.len()).collect(),
        _ => {
            evaluate_reorderer_chunk(
                ctx.executor,
                ctx.where_filter,
                ctx.branch_key,
                ctx.key_fields,
                chunk,
            )
            .await?
        }
    };
    admit_matched_reorderer_rows(
        chunk.drain(..),
        &matched,
        ctx.key_fields,
        ctx.fingerprint,
        branch_opened_run,
        state,
        kept,
    )
}

async fn filter_reorderer_branch(
    executor: &Executor,
    where_filter: &ProcessorStateTableFilter,
    branch_key: Option<&BranchKey>,
    fingerprint: Option<BranchKeyFingerprint>,
    held: ReordererHeldRows,
    state: &mut FilteredHeldPageState,
) -> error_stack::Result<HeldBranchRows, ProcessorStatePageError> {
    let key_fields = reorderer_key_fields(&held)?;
    let views = held.routes.as_deref().unwrap_or_default();
    let routes: Vec<Vec<&HeldReordererBatch>> =
        views.iter().map(|route| route.batches.entries()).collect();
    let metrics = measure_reorderer_routes(held.pending_bytes, &routes)?;
    let (branch_start, skip_in_branch) = record_filtered_branch_counts(
        state,
        &metrics.resident,
        metrics.rows,
        metrics.bytes,
        fingerprint,
    )?;
    let mut kept = Vec::new();
    let mut branch_opened_run = false;
    if !state.full && skip_in_branch < metrics.rows {
        let branch_matches = evaluate_branch_invariant(executor, where_filter, branch_key).await?;
        if branch_matches != Some(false) {
            let ctx = ReordererChunkFlush {
                executor,
                where_filter,
                branch_key,
                fingerprint,
                branch_matches,
                key_fields: &key_fields,
            };
            let mut to_skip = skip_in_branch;
            let mut examined = branch_start
                .checked_add(skip_in_branch)
                .ok_or_else(|| Report::new(ProcessorStatePageError::Admission))?;
            let mut chunk = Vec::with_capacity(STATE_TABLE_FILTER_CHUNK_ROWS);
            'routes: for (route_idx, (route, route_batches)) in
                views.iter().zip(&routes).enumerate()
            {
                let Some(first) = route_batches.first() else {
                    continue;
                };
                let flush = route
                    .flush
                    .ok_or_else(|| Report::new(ProcessorStatePageError::Columns))?;
                let release_at = flush.release_at(first.received_at, held.max_time, held.taken_at);
                let output =
                    u32::try_from(route_idx).change_context(ProcessorStatePageError::Columns)?;
                for batch in route_batches {
                    let num_rows = batch.batch.batch().num_rows();
                    let num_rows_u64 =
                        u64::try_from(num_rows).assured("an addressable row count fits u64");
                    if to_skip >= num_rows_u64 {
                        to_skip -= num_rows_u64;
                        continue;
                    }
                    let start_row =
                        usize::try_from(to_skip).assured("skip within batch fits usize");
                    to_skip = 0;
                    for row_idx in start_row..num_rows {
                        let row = build_held_reorderer_row(batch, row_idx, output, release_at)?;
                        chunk.push((row, examined));
                        examined = examined
                            .checked_add(1)
                            .ok_or_else(|| Report::new(ProcessorStatePageError::Admission))?;
                        if chunk.len() >= STATE_TABLE_FILTER_CHUNK_ROWS {
                            flush_reorderer_chunk(
                                &ctx,
                                &mut chunk,
                                &mut branch_opened_run,
                                state,
                                &mut kept,
                            )
                            .await?;
                            if state.full {
                                break 'routes;
                            }
                        }
                    }
                }
            }
            flush_reorderer_chunk(&ctx, &mut chunk, &mut branch_opened_run, state, &mut kept)
                .await?;
        }
    }
    Ok(HeldBranchRows {
        rows: metrics.rows,
        bytes: metrics.bytes,
        memory: metrics.resident,
        copied_bytes: 0,
        kind: HeldRowsKind::Reorderer {
            key_fields,
            rows: kept,
        },
    })
}

fn build_held_reorderer_row(
    batch: &HeldReordererBatch,
    row_idx: usize,
    output: u32,
    release_at: Timestamp,
) -> error_stack::Result<HeldReordererRow, ProcessorStatePageError> {
    let Some(order) = batch.row_order.get(row_idx) else {
        return Err(Report::new(ProcessorStatePageError::Columns));
    };
    let Some(metadata) = batch.metadata.row(row_idx) else {
        return Err(Report::new(ProcessorStatePageError::Columns));
    };
    let row = RuntimeRow::new(batch.batch.clone(), row_idx, metadata)
        .change_context(ProcessorStatePageError::Columns)?;
    Ok(HeldReordererRow {
        row,
        output,
        key: order.key.clone(),
        received_at: batch.received_at,
        release_at,
    })
}

fn measure_correlator_held(
    held: &CorrelatorHeldRows,
    left: &[&HeldCorrelatorRecord],
    right: &[&HeldCorrelatorRecord],
) -> (u64, super::state_memory::StateMemoryMeasure) {
    let mut batches = HashSet::default();
    let mut branch_bytes = 0_u64;
    let mut branch_resident = super::state_memory::StateMemoryMeasure::default();
    branch_resident.add_private(held.pending_bytes);
    branch_resident.add_private(held.side_input_bytes);
    for entry in left.iter().chain(right) {
        let batch = entry.row.batch();
        if batches.insert(Arc::as_ptr(batch).addr()) {
            branch_bytes = branch_bytes
                .checked_add(batch.estimated_bytes())
                .assured("bytes a node holds in memory are fewer than 2^64");
            branch_resident.include_input(batch);
        }
    }
    (branch_bytes, branch_resident)
}

struct CorrelatorChunkAdmit<'a> {
    slice: &'a [&'a HeldCorrelatorRecord],
    matched: &'a [usize],
    wanted_side: CorrelatorSide,
    key_fields: &'a [FieldRef],
    max_time: Duration,
    examined: u64,
    fingerprint: Option<BranchKeyFingerprint>,
}

fn admit_correlator_matched_chunk(
    chunk: CorrelatorChunkAdmit<'_>,
    branch_opened_run: &mut bool,
    state: &mut FilteredHeldPageState,
    kept: &mut Vec<HeldCorrelatorRow>,
) -> error_stack::Result<(), ProcessorStatePageError> {
    for &idx in chunk.matched {
        let entry = chunk.slice[idx];
        let row_bytes = held_row_bytes(&entry.row);
        if state.rows_left == 0 || row_bytes > state.bytes_left {
            state.full = true;
            break;
        }
        let held_row = HeldCorrelatorRow {
            side: chunk.wanted_side,
            row: entry.row.clone(),
            key: entry.key.clone(),
            received_at: entry.received_at,
            timeout_at: checked_add_duration_to_timestamp(entry.received_at, chunk.max_time),
        };
        let cost = correlator_row_cost(
            &held_row,
            chunk.key_fields,
            &state.admitted.rows,
            state.remote,
        )?;
        let new_run = !*branch_opened_run;
        if !state
            .memory
            .admit(&cost, new_run, state.admitted.returned == 0)?
        {
            state.full = true;
            break;
        }
        if new_run {
            state.admitted.runs = state
                .admitted
                .runs
                .checked_add(1)
                .assured("a page has at most one run per row");
            *branch_opened_run = true;
        }
        state.admitted.rows.record(cost.section);
        state.admitted.columns = memory::add(state.admitted.columns, cost.columns)?;
        state.admitted.returned = state
            .admitted
            .returned
            .checked_add(1)
            .assured("a page returns fewer rows than its unit holds");
        state.admitted.last_branch = chunk.fingerprint;
        state.rows_left -= 1;
        state.bytes_left -= row_bytes;
        kept.push(held_row);
        let row_offset = chunk
            .examined
            .checked_add(u64::try_from(idx).assured("chunk index fits u64"))
            .ok_or_else(|| Report::new(ProcessorStatePageError::Admission))?;
        state.examined_offsets.push(row_offset);
        if state.rows_left == 0 {
            state.full = true;
            break;
        }
    }
    Ok(())
}

async fn filter_correlator_branch(
    executor: &Executor,
    where_filter: &ProcessorStateTableFilter,
    branch_key: Option<&BranchKey>,
    fingerprint: Option<BranchKeyFingerprint>,
    wanted_side: CorrelatorSide,
    held: CorrelatorHeldRows,
    state: &mut FilteredHeldPageState,
) -> error_stack::Result<HeldBranchRows, ProcessorStatePageError> {
    let key_fields = held
        .key_fields()
        .change_context(ProcessorStatePageError::Columns)?;
    let left = held.left.entries();
    let right = held.right.entries();
    let entries = match wanted_side {
        CorrelatorSide::Left => &left,
        CorrelatorSide::Right => &right,
    };
    let branch_rows = u64::try_from(entries.len()).assured("an addressable count fits u64");
    let (branch_bytes, branch_resident) = measure_correlator_held(&held, &left, &right);
    let (branch_start, skip_in_branch) = record_filtered_branch_counts(
        state,
        &branch_resident,
        branch_rows,
        branch_bytes,
        fingerprint,
    )?;
    let mut kept = Vec::new();
    let mut branch_opened_run = false;
    if !state.full && skip_in_branch < branch_rows {
        let branch_matches = evaluate_branch_invariant(executor, where_filter, branch_key).await?;
        if branch_matches != Some(false) {
            let start_idx =
                usize::try_from(skip_in_branch).assured("skip within branch fits usize");
            let mut examined = branch_start
                .checked_add(skip_in_branch)
                .ok_or_else(|| Report::new(ProcessorStatePageError::Admission))?;
            for slice in entries[start_idx..].chunks(STATE_TABLE_FILTER_CHUNK_ROWS) {
                let matched = match branch_matches {
                    Some(true) => (0..slice.len()).collect(),
                    _ => {
                        evaluate_correlator_chunk(
                            executor,
                            where_filter,
                            branch_key,
                            &key_fields,
                            slice,
                            held.max_time,
                        )
                        .await?
                    }
                };
                admit_correlator_matched_chunk(
                    CorrelatorChunkAdmit {
                        slice,
                        matched: &matched,
                        wanted_side,
                        key_fields: &key_fields,
                        max_time: held.max_time,
                        examined,
                        fingerprint,
                    },
                    &mut branch_opened_run,
                    state,
                    &mut kept,
                )?;
                if state.full {
                    break;
                }
                examined = examined
                    .checked_add(u64::try_from(slice.len()).assured("chunk len fits u64"))
                    .ok_or_else(|| Report::new(ProcessorStatePageError::Admission))?;
            }
        }
    }
    Ok(HeldBranchRows {
        rows: branch_rows,
        bytes: branch_bytes,
        memory: branch_resident,
        copied_bytes: 0,
        kind: HeldRowsKind::Correlator {
            left: match wanted_side {
                CorrelatorSide::Left => branch_rows,
                CorrelatorSide::Right => 0,
            },
            key_fields,
            rows: kept,
        },
    })
}

fn admit_matched_reorderer_rows(
    chunk: impl Iterator<Item = (HeldReordererRow, u64)>,
    matched: &[usize],
    key_fields: &[FieldRef],
    fingerprint: Option<BranchKeyFingerprint>,
    branch_opened_run: &mut bool,
    state: &mut FilteredHeldPageState,
    kept: &mut Vec<HeldReordererRow>,
) -> error_stack::Result<(), ProcessorStatePageError> {
    let mut next_match = 0_usize;
    for (idx, (row, examined_offset)) in chunk.enumerate() {
        let Some(&wanted) = matched.get(next_match) else {
            break;
        };
        if idx != wanted {
            continue;
        }
        next_match += 1;
        let row_bytes = held_row_bytes(&row.row);
        if state.rows_left == 0 || row_bytes > state.bytes_left {
            state.full = true;
            break;
        }
        let cost = reorderer_row_cost(&row, key_fields, &state.admitted.rows, state.remote)?;
        let new_run = !*branch_opened_run;
        if !state
            .memory
            .admit(&cost, new_run, state.admitted.returned == 0)?
        {
            state.full = true;
            break;
        }
        if new_run {
            state.admitted.runs = state
                .admitted
                .runs
                .checked_add(1)
                .assured("a page has at most one run per row");
            *branch_opened_run = true;
        }
        state.admitted.rows.record(cost.section);
        state.admitted.columns = memory::add(state.admitted.columns, cost.columns)?;
        state.admitted.returned = state
            .admitted
            .returned
            .checked_add(1)
            .assured("a page returns fewer rows than its unit holds");
        state.admitted.last_branch = fingerprint;
        state.rows_left -= 1;
        state.bytes_left -= row_bytes;
        kept.push(row);
        state.examined_offsets.push(examined_offset);
        if state.rows_left == 0 {
            state.full = true;
            break;
        }
    }
    Ok(())
}

async fn evaluate_correlator_chunk(
    executor: &Executor,
    where_filter: &ProcessorStateTableFilter,
    branch: Option<&BranchKey>,
    key_fields: &[FieldRef],
    chunk: &[&HeldCorrelatorRecord],
    max_time: Duration,
) -> error_stack::Result<Vec<usize>, ProcessorStatePageError> {
    let Some(first) = chunk.first() else {
        return Ok(Vec::new());
    };
    let payload_cols = first.row.batch().batch().num_columns();
    let row_refs: Vec<&RuntimeRow> = chunk.iter().map(|entry| &entry.row).collect();
    let branch_columns = where_filter
        .filter
        .project_single_branch_columns(branch, chunk.len())
        .map_err(map_processor_filter_error)?;
    // The `state` columns are the record's own, then its received time and timeout deadline; the
    // key it waits under is the `correlation_key` columns.
    let received_col = payload_cols;
    let timeout_col = received_col
        .checked_add(1)
        .ok_or_else(|| Report::new(ProcessorStatePageError::Filter))?;
    let mut state_columns = Vec::with_capacity(where_filter.filter.state_columns().len());
    for &col_idx in where_filter.filter.state_columns() {
        let column = if col_idx < payload_cols {
            project_runtime_rows_column(&row_refs, col_idx).map_err(map_processor_filter_error)?
        } else if col_idx == received_col {
            typed_array_from_arrow(timestamp_column(
                chunk.iter().map(|entry| entry.received_at),
            ))
            .map_err(map_processor_filter_error)?
        } else if col_idx == timeout_col {
            typed_array_from_arrow(timestamp_column(
                chunk
                    .iter()
                    .map(|entry| checked_add_duration_to_timestamp(entry.received_at, max_time)),
            ))
            .map_err(map_processor_filter_error)?
        } else {
            return Err(Report::new(ProcessorStatePageError::Filter));
        };
        state_columns.push(column);
    }
    let mut key_columns = Vec::with_capacity(where_filter.filter.key_columns().len());
    for &key_pos in where_filter.filter.key_columns() {
        key_columns.push(correlation_key_filter_column(key_fields, chunk, key_pos)?);
    }
    where_filter
        .filter
        .evaluate_chunk(
            executor,
            where_filter.partition,
            ChunkColumns {
                branch: branch_columns,
                state: state_columns,
                key: key_columns,
            },
            chunk.len(),
            where_filter.now,
        )
        .await
        .map_err(map_processor_filter_error)
}

/// The `position`th field of the keys `chunk`'s records wait under, as a filter reads it.
fn correlation_key_filter_column(
    key_fields: &[FieldRef],
    chunk: &[&HeldCorrelatorRecord],
    position: usize,
) -> error_stack::Result<nervix_vm::TypedArray, ProcessorStatePageError> {
    let field = key_fields
        .get(position)
        .ok_or_else(|| Report::new(ProcessorStatePageError::Filter))?;
    let mut parts = Vec::with_capacity(chunk.len());
    for entry in chunk {
        let part = entry
            .key
            .parts()
            .get(position)
            .ok_or_else(|| Report::new(ProcessorStatePageError::Columns))?;
        parts.push(part);
    }
    let array = super::processor_key_columns::named_key_column(
        field.data_type(),
        parts.iter().copied(),
        chunk.len(),
    )
    .change_context(ProcessorStatePageError::Columns)?;
    typed_array_from_arrow(array).map_err(map_processor_filter_error)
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
