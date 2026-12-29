//! The rows that reorderers and correlators hold, as state tables.
//!
//! Layer: data plane.
//! - **Owns.** Finding the running branch of one key, the order and the positions of the rows it
//!   holds, and the columns those rows give a page.
//! - **Depends on.** The unit task's registry of branches, what a branch task answers an
//!   inspection with, and the page driver.
//! - **Must not know.** How rows come to be held or released, conditions, or how a page travels.
//!
//! A page asks the unit for one branch at a time, by the key its walk has come to, and then the
//! branch for what it held at the end of its last event. The unit answers beside its data work and
//! the branch beside its current event, so a read waits for neither.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        observer,
        reason = "operator inspections read what a branch task holds on explicit request"
    )
)]

use nervix_models::HeldRowPosition;
use nervix_vm::TypedArray;

use super::{memory as page_memory, *};
use crate::runtime::{
    processor_key_columns::named_key_column,
    state_table_read::{
        HeldRecordNumber, Opened, PageColumns, PageKey, ReadProgress, RestoredUnit, RowCharge,
        RowStep, StateTablePage, StateTableRead, StateTableSource, StepLimits, TableBranches,
        read_page,
    },
};

type ReadResult<T> = error_stack::Result<T, ProcessorStatePageError>;

impl Runtime {
    /// Reads a page of the rows that the branches of a reorderer or correlator unit hold.
    pub(in crate::runtime) async fn read_held_table(
        &self,
        executor: &Executor,
        read: &StateTableRead<'_>,
        processor: &NodeRef,
        section: ProcessorStateSection,
        branches: &TableBranches,
        progress: &ReadProgress,
    ) -> ReadResult<StateTablePage> {
        // A stopped domain runs neither a unit nor a branch table. That no unit runs is what its
        // reader has to learn.
        let unit = NodeUnitRef::new(processor.clone(), read.unit);
        // A unit knows only once it has restored its branches whether its node's table may lack
        // one, so the page lists none before that.
        RestoredUnit::of(self, read.domain, &unit)?;
        let unit = self.held_unit(read.domain, &unit)?;
        let branches = branches.published(self, read, processor)?;
        match (processor.kind, section) {
            (ModelKind::Reorderer, ProcessorStateSection::Pending) => {
                let source = PendingTable {
                    unit,
                    key: RowKeyFields::default(),
                };
                read_page(executor, source, branches, read, progress).await
            }
            (ModelKind::Correlator, ProcessorStateSection::Left) => {
                let source = WaitingTable {
                    unit,
                    side: CorrelatorSide::Left,
                    key: RowKeyFields::default(),
                };
                read_page(executor, source, branches, read, progress).await
            }
            (ModelKind::Correlator, ProcessorStateSection::Right) => {
                let source = WaitingTable {
                    unit,
                    side: CorrelatorSide::Right,
                    key: RowKeyFields::default(),
                };
                read_page(executor, source, branches, read, progress).await
            }
            _ => Err(Report::new(ProcessorStatePageError::NoSuchTable)),
        }
    }

    /// The task that runs the branches of one processor unit on this node.
    pub(super) fn held_unit(
        &self,
        domain: &DomainName,
        unit: &NodeUnitRef,
    ) -> ReadResult<HeldUnit> {
        let execution = self
            .inner
            .executions
            .get(domain)
            .ok_or_else(|| Report::new(ProcessorStatePageError::Unavailable))?;
        let task = execution
            .node_tasks
            .get(unit)
            .ok_or_else(|| Report::new(ProcessorStatePageError::Unavailable))?;
        Ok(HeldUnit {
            reads: task.reads.clone(),
        })
    }
}

impl SelectedStateBranch {
    /// Answers which branch a unit runs for `key`. A unit that has not restored its branches yet
    /// cannot tell, so it refuses rather than hiding what it is about to install. Asking is no
    /// activity of the branch.
    pub(in crate::runtime) fn answer(
        response: oneshot::Sender<error_stack::Result<Option<Self>, BranchStateReadError>>,
        instances: &ProcessorBranches,
        key: Option<BranchKey>,
        restore_pending: bool,
    ) {
        let answer = if restore_pending {
            Err(Report::new(BranchStateReadError::Unrestored))
        } else {
            Ok(Self::running(instances, key))
        };
        response
            .send(answer)
            .means_peer_left("processor state inspection requester");
    }

    /// The branch that runs for `key`. One that a step of the unit is changing holds nothing a
    /// table lists: these processors change a branch only to end it, and its rows end with it, also
    /// when its key goes on in another unit.
    fn running(instances: &ProcessorBranches, key: Option<BranchKey>) -> Option<Self> {
        let slot = instances.get(&key)?;
        slot.live()?;
        Some(Self { key, slot })
    }
}

impl HeldRowsView {
    /// Whether a table of the branch may list a row. State of another kind is left to the reader of
    /// the table, which refuses it.
    fn may_list_rows(&self) -> bool {
        match self {
            Self::Reorderer(held) => held
                .routes
                .iter()
                .flat_map(|routes| routes.iter())
                .any(|route| !route.batches.is_empty()),
            Self::Correlator(held) => !held.left.is_empty() || !held.right.is_empty(),
            Self::Unsupported => true,
        }
    }
}

/// The task that runs the branches of one processor unit.
pub(super) struct HeldUnit {
    reads: mpsc::Sender<ProcessorUnitRead>,
}

impl HeldUnit {
    /// What the branch of `key` held at the end of its last event.
    async fn open(
        &self,
        key: &PageKey,
        limits: StepLimits<'_>,
    ) -> ReadResult<Opened<HeldRowsView>> {
        // The tasks of the unit and of the branch answer once their work lets them.
        let held = limits.wait_for(self.held_rows(key.state_key())).await;
        let Some(held) = held else {
            return Ok(Opened::Full);
        };
        match held? {
            Some(view) if view.may_list_rows() => Ok(Opened::Held(view)),
            Some(_) | None => Ok(Opened::Absent),
        }
    }

    async fn held_rows(&self, key: Option<BranchKey>) -> ReadResult<Option<HeldRowsView>> {
        match self.find(&key).await? {
            Some(running) => self.rows_of(running).await,
            None => Ok(None),
        }
    }

    /// What the branch the unit runs as `running` held at the end of its last event. Once that
    /// branch has ended, this tells what the branch that took its place holds, if there is one.
    pub(super) async fn rows_of(
        &self,
        mut running: SelectedStateBranch,
    ) -> ReadResult<Option<HeldRowsView>> {
        loop {
            nervix_primitives::task::consume_budget().await;
            let error = match inspect_branch_view(running.task()).await {
                Ok(held) => return Ok(Some(held)),
                Err(error) => error,
            };
            // A unit takes a branch from its registry before it stops the branch's task. It now
            // runs none for the key, or another one. A task that ended without that stays listed,
            // and nothing can say what its branch holds.
            let Some(listed) = self.find(&running.key).await? else {
                return Ok(None);
            };
            if Arc::ptr_eq(&listed.slot, &running.slot) {
                return Err(error.change_context(ProcessorStatePageError::Branch));
            }
            running = listed;
        }
    }

    /// Every branch the unit runs, in no particular order.
    pub(super) async fn running(&self) -> ReadResult<Vec<SelectedStateBranch>> {
        let (response, running) = oneshot::channel();
        self.reads
            .send(ProcessorUnitRead::ListStateBranches { response })
            .await
            .map_err(|_| Report::new(ProcessorStatePageError::Unavailable))?;
        match running.await {
            Ok(running) => running.map_err(unanswered_unit),
            Err(_) => Err(Report::new(ProcessorStatePageError::Unavailable)),
        }
    }

    /// The branch the unit runs for `key`.
    async fn find(&self, key: &Option<BranchKey>) -> ReadResult<Option<SelectedStateBranch>> {
        let (response, found) = oneshot::channel();
        self.reads
            .send(ProcessorUnitRead::FindStateBranch {
                key: key.clone(),
                response,
            })
            .await
            .map_err(|_| Report::new(ProcessorStatePageError::Unavailable))?;
        match found.await {
            Ok(found) => found.map_err(unanswered_unit),
            Err(_) => Err(Report::new(ProcessorStatePageError::Unavailable)),
        }
    }
}

/// Why a unit did not tell which branches it runs.
fn unanswered_unit(error: Report<BranchStateReadError>) -> Report<ProcessorStatePageError> {
    let context = match error.current_context() {
        BranchStateReadError::Unrestored => ProcessorStatePageError::Unrestored,
        _ => ProcessorStatePageError::Branch,
    };
    error.change_context(context)
}

/// The fields of the key that each row of a table carries beside its state, as the first branch the
/// page opened names them.
#[derive(Default)]
struct RowKeyFields(Option<Vec<FieldRef>>);

impl RowKeyFields {
    /// Takes the fields the next branch names, and tells how many they are. One unit runs one
    /// program for all of its branches, so they agree on the key's fields.
    fn agree(&mut self, fields: Vec<FieldRef>) -> ReadResult<usize> {
        let parts = fields.len();
        match &self.0 {
            Some(named) if *named != fields => {
                return Err(Report::new(ProcessorStatePageError::Columns));
            }
            Some(_) => {}
            None => self.0 = Some(fields),
        }
        Ok(parts)
    }

    /// The fields. A page has no row before it has opened a branch.
    fn named(&self) -> &[FieldRef] {
        self.0.as_deref().unwrap_or_default()
    }

    /// Adds to `charge` what a page allocates for the `key` of a row.
    fn charge(
        &self,
        key: &[ReorderKeyPart],
        mut charge: RowCharge,
        first: bool,
    ) -> ReadResult<RowCharge> {
        for (field, part) in self.named().iter().zip(key) {
            let values = page_memory::add(page_memory::slots::<u64>(1)?, part.value_bytes())?;
            // A decimal's column is wider than the one slot any other scalar takes.
            charge.body = page_memory::add(charge.body, values.max(part.projected_bytes()))?;
            charge.columns = page_memory::add(
                charge.columns,
                page_memory::key_part(part, field.data_type(), first)?,
            )?;
        }
        Ok(charge)
    }

    /// The field at `index` of each of `keys`, for a condition that reads it.
    fn column<'a>(
        &self,
        index: usize,
        keys: impl ExactSizeIterator<Item = &'a [ReorderKeyPart]> + Clone,
    ) -> ReadResult<TypedArray> {
        let field = self
            .named()
            .get(index)
            .ok_or_else(|| Report::new(ProcessorStatePageError::Filter))?;
        let column = key_values(index, field, keys)?;
        typed_array_from_arrow(column).map_err(map_processor_filter_error)
    }

    /// Appends every field of `keys` to a page's `columns`.
    fn append<'a>(
        &self,
        columns: &mut Vec<ArrayRef>,
        keys: impl ExactSizeIterator<Item = &'a [ReorderKeyPart]> + Clone,
        cancellation: &Cancellation,
    ) -> ReadResult<()> {
        for (index, field) in self.named().iter().enumerate() {
            cancellation
                .check()
                .change_context(ProcessorStatePageError::Admission)?;
            columns.push(key_values(index, field, keys.clone())?);
        }
        Ok(())
    }
}

/// The part at `index` of each of `keys`, as a column of `field`. A table lists no row whose key
/// has other than one part for each field.
fn key_values<'a>(
    index: usize,
    field: &FieldRef,
    keys: impl ExactSizeIterator<Item = &'a [ReorderKeyPart]> + Clone,
) -> ReadResult<ArrayRef> {
    let count = keys.len();
    let parts = keys.map(|key| &key[index]);
    named_key_column(field.data_type(), parts, count)
        .change_context(ProcessorStatePageError::Columns)
}

/// The rows a reorderer holds back.
struct PendingTable {
    unit: HeldUnit,
    /// The key the rows are ordered by.
    key: RowKeyFields,
}

/// What one branch of a reorderer holds back.
struct PendingBranch {
    held: ReordererHeldRows,
    /// How many parts the ordering key of a row has.
    key_parts: usize,
    /// Holds the list of a route's batches while the page goes through them.
    _listing: Reservation,
}

/// One row a reorderer holds back on one output route.
struct PendingRow {
    row: RuntimeRow,
    /// The ordering keys of the row's batch, one for each of its rows.
    row_order: Arc<ReordererOrdering>,
    /// The route the row waits on, numbered from zero in declaration order.
    output: u32,
    received_at: Timestamp,
    /// When the route releases its rows, as the branch would have done it when it was asked.
    release_at: Timestamp,
}

impl PendingRow {
    fn key(&self) -> &[ReorderKeyPart] {
        &self.row_order[self.row.row_index()].key
    }
}

/// The rows of one branch after a position: route after route, and in each route in the order the
/// reorderer took them.
struct PendingRows<'a> {
    branch: &'a PendingBranch,
    after: Option<HeldRowPosition>,
    routes: std::iter::Skip<std::iter::Enumerate<std::slice::Iter<'a, ReordererRouteHeld>>>,
    route: Option<PendingRouteRows<'a>>,
}

/// The rows of one route, batch after batch.
struct PendingRouteRows<'a> {
    output: u32,
    release_at: Timestamp,
    batches: std::vec::IntoIter<&'a HeldReordererBatch>,
    batch: Option<PendingBatchRows<'a>>,
}

struct PendingBatchRows<'a> {
    held: &'a HeldReordererBatch,
    /// The indexes of the rows that are still to come.
    rows: std::ops::Range<usize>,
}

impl<'a> PendingRows<'a> {
    fn of(branch: &'a PendingBranch, after: Option<HeldRowPosition>) -> Self {
        let first: usize = match after {
            Some(after) => after.route.arch_into(),
            None => 0,
        };
        let routes = branch.held.routes.as_deref().unwrap_or_default();
        Self {
            branch,
            after,
            routes: routes.iter().enumerate().skip(first),
            route: None,
        }
    }

    /// Goes on to the next row, batch or route. Tells nothing when the last route has ended.
    fn step(&mut self) -> error_stack::Result<Option<PendingStep>, BranchStateReadError> {
        loop {
            let Some(route) = &mut self.route else {
                let Some((index, held)) = self.routes.next() else {
                    return Ok(None);
                };
                self.route = PendingRouteRows::of(index, held, &self.branch.held)?;
                continue;
            };
            let Some(batch) = &mut route.batch else {
                let Some(held) = route.batches.next() else {
                    self.route = None;
                    continue;
                };
                let rows = 0..held.batch.batch().num_rows();
                let mut batch = PendingBatchRows { held, rows };
                if let Some(after) = self.after
                    && after.route == route.output
                {
                    batch.skip_through(after.arrival);
                }
                if batch.rows.is_empty() {
                    return Ok(Some(RowStep::Passed { bytes: 0 }));
                }
                route.batch = Some(batch);
                continue;
            };
            let Some(index) = batch.rows.next() else {
                route.batch = None;
                continue;
            };
            let held = batch.held;
            return Ok(Some(route.row(held, index, self.branch.key_parts)?));
        }
    }
}

type PendingStep = RowStep<HeldRowPosition, PendingRow>;

impl Iterator for PendingRows<'_> {
    type Item = ReadResult<PendingStep>;

    fn next(&mut self) -> Option<Self::Item> {
        self.step()
            .change_context(ProcessorStatePageError::Columns)
            .transpose()
    }
}

impl<'a> PendingRouteRows<'a> {
    /// The rows of the route at `index`, or nothing when it holds none.
    fn of(
        index: usize,
        route: &'a ReordererRouteHeld,
        held: &ReordererHeldRows,
    ) -> error_stack::Result<Option<Self>, BranchStateReadError> {
        let batches = route.batches.entries();
        let Some(first) = batches.first() else {
            return Ok(None);
        };
        let flush = route
            .flush
            .ok_or_else(|| Report::new(BranchStateReadError::Row))?;
        let release_at = flush.release_at(first.received_at, held.max_time, held.taken_at);
        let output = u32::try_from(index).map_err(|_| Report::new(BranchStateReadError::Row))?;
        Ok(Some(Self {
            output,
            release_at,
            batches: batches.into_iter(),
            batch: None,
        }))
    }

    fn row(
        &self,
        held: &HeldReordererBatch,
        index: usize,
        key_parts: usize,
    ) -> error_stack::Result<PendingStep, BranchStateReadError> {
        let Some(order) = held.row_order.get(index) else {
            return Err(Report::new(BranchStateReadError::OrderKey));
        };
        if order.key.len() != key_parts {
            return Err(Report::new(BranchStateReadError::OrderKey));
        }
        let Some(metadata) = held.metadata.row(index) else {
            return Err(Report::new(BranchStateReadError::Row));
        };
        let row = RuntimeRow::new(held.batch.clone(), index, metadata)
            .change_context(BranchStateReadError::Row)?;
        Ok(RowStep::Row {
            position: HeldRowPosition {
                route: self.output,
                arrival: order.arrival_sequence,
            },
            row: PendingRow {
                row,
                row_order: held.row_order.clone(),
                output: self.output,
                received_at: held.received_at,
                release_at: self.release_at,
            },
        })
    }
}

impl PendingBatchRows<'_> {
    /// Leaves out the rows that arrived up to `arrival`. A reorderer numbers its rows as they
    /// arrive, so the numbers of a batch rise with the indexes of its rows.
    fn skip_through(&mut self, arrival: u64) {
        let passed = self
            .held
            .row_order
            .partition_point(|order| order.arrival_sequence <= arrival);
        self.rows.start = passed.min(self.rows.end);
    }
}

impl StateTableSource for PendingTable {
    type Branch = PendingBranch;
    type Position = HeldRowPosition;
    type Row = PendingRow;

    async fn open(
        &mut self,
        executor: &Executor,
        key: &PageKey,
        limits: StepLimits<'_>,
    ) -> ReadResult<Opened<PendingBranch>> {
        let held = match self.unit.open(key, limits).await? {
            Opened::Held(HeldRowsView::Reorderer(held)) => held,
            Opened::Held(_) => return Err(Report::new(ProcessorStatePageError::NoSuchTable)),
            Opened::Absent => return Ok(Opened::Absent),
            Opened::Full => return Ok(Opened::Full),
        };
        let key_parts = self.key.agree(reorderer_key_fields(&held)?)?;
        let mut listing = 0;
        for route in held.routes.as_deref().unwrap_or_default() {
            listing = listing.max(listing_charge(&route.batches)?);
        }
        let listing = limits
            .charging
            .reserve(executor, MemoryClass::Commands, listing)
            .await?;
        Ok(match listing {
            Some(listing) => Opened::Held(PendingBranch {
                held,
                key_parts,
                _listing: listing,
            }),
            None => Opened::Full,
        })
    }

    fn rows<'a>(
        &'a self,
        branch: &'a PendingBranch,
        after: Option<HeldRowPosition>,
    ) -> impl Iterator<Item = ReadResult<PendingStep>> + Send + 'a {
        PendingRows::of(branch, after)
    }

    fn bytes(&self, row: &PendingRow) -> ReadResult<u64> {
        Ok(held_row_bytes(&row.row))
    }

    fn charge(&self, row: &PendingRow, bytes: u64, first: bool) -> ReadResult<RowCharge> {
        let timing = page_memory::slots::<i64>(2)?;
        let metadata = page_memory::add(timing, page_memory::slots::<u32>(1)?)?;
        let charge = RowCharge {
            columns: page_memory::add(
                page_memory::payload_row(&row.row, first)?,
                page_memory::fixed_columns(metadata, 3, first)?,
            )?,
            body: page_memory::add(bytes, metadata)?,
        };
        self.key.charge(row.key(), charge, first)
    }

    /// The columns of the rows' own schema, then their route, received time and release deadline.
    fn state_column<'a>(
        &'a self,
        index: usize,
        rows: impl ExactSizeIterator<Item = &'a PendingRow> + Clone,
    ) -> ReadResult<TypedArray> {
        let Some(first) = rows.clone().next() else {
            return Err(Report::new(ProcessorStatePageError::Filter));
        };
        let column = match index.checked_sub(first.row.batch().batch().num_columns()) {
            None => {
                let rows = rows.map(|row| &row.row).collect::<Vec<_>>();
                project_runtime_rows_column(&rows, index)
            }
            Some(0) => Ok(TypedArray::UInt32(UInt32Array::from_iter_values(
                rows.map(|row| row.output),
            ))),
            Some(1) => typed_array_from_arrow(timestamp_column(rows.map(|row| row.received_at))),
            Some(2) => typed_array_from_arrow(timestamp_column(rows.map(|row| row.release_at))),
            Some(_) => return Err(Report::new(ProcessorStatePageError::Filter)),
        };
        column.map_err(map_processor_filter_error)
    }

    fn key_column<'a>(
        &'a self,
        index: usize,
        rows: impl ExactSizeIterator<Item = &'a PendingRow> + Clone,
    ) -> ReadResult<TypedArray> {
        self.key.column(index, rows.map(PendingRow::key))
    }

    /// Appends the output route, the received time and the release deadline, then every field of
    /// the ordering key, which the table names in its `ordering_key` scope.
    fn columns(
        self,
        rows: Vec<PendingRow>,
        cancellation: &Cancellation,
    ) -> ReadResult<PageColumns> {
        cancellation
            .check()
            .change_context(ProcessorStatePageError::Admission)?;
        let mut columns = payload_columns(rows.iter().map(|row| &row.row))?;
        let output = UInt32Array::from_iter_values(rows.iter().map(|row| row.output));
        columns.push(StdArc::new(output));
        columns.push(timestamp_column(rows.iter().map(|row| row.received_at)));
        columns.push(timestamp_column(rows.iter().map(|row| row.release_at)));
        self.key
            .append(&mut columns, rows.iter().map(PendingRow::key), cancellation)?;
        Ok(columns.into())
    }
}

/// The records that wait for a partner on one side of a correlator.
struct WaitingTable {
    unit: HeldUnit,
    side: CorrelatorSide,
    /// The key the records wait under, which both sides construct from one schema.
    key: RowKeyFields,
}

/// What waits on that side in one branch.
struct WaitingBranch {
    records: HeldRowsSnapshot<HeldCorrelatorRecord>,
    max_time: Duration,
    /// How many parts the key of a record has.
    key_parts: usize,
    /// Holds the list of the records while the page goes through them.
    _listing: Reservation,
}

/// One record that waits for a partner.
struct WaitingRow {
    row: RuntimeRow,
    /// The key the record waits under, shared with the correlator's group of that key.
    key: CorrelationKeyValue,
    received_at: Timestamp,
    timeout_at: Timestamp,
}

impl StateTableSource for WaitingTable {
    type Branch = WaitingBranch;
    type Position = HeldRecordNumber;
    type Row = WaitingRow;

    async fn open(
        &mut self,
        executor: &Executor,
        key: &PageKey,
        limits: StepLimits<'_>,
    ) -> ReadResult<Opened<WaitingBranch>> {
        let held = match self.unit.open(key, limits).await? {
            Opened::Held(HeldRowsView::Correlator(held)) => held,
            Opened::Held(_) => return Err(Report::new(ProcessorStatePageError::NoSuchTable)),
            Opened::Absent => return Ok(Opened::Absent),
            Opened::Full => return Ok(Opened::Full),
        };
        let key_fields = correlator_key_fields(&held)?;
        let records = match self.side {
            CorrelatorSide::Left => held.left,
            CorrelatorSide::Right => held.right,
        };
        if records.is_empty() {
            return Ok(Opened::Absent);
        }
        let key_parts = self.key.agree(key_fields)?;
        let listing = limits
            .charging
            .reserve(executor, MemoryClass::Commands, listing_charge(&records)?)
            .await?;
        Ok(match listing {
            Some(listing) => Opened::Held(WaitingBranch {
                records,
                max_time: held.max_time,
                key_parts,
                _listing: listing,
            }),
            None => Opened::Full,
        })
    }

    /// In the order the side took them, which is the order of their numbers.
    fn rows<'a>(
        &'a self,
        branch: &'a WaitingBranch,
        after: Option<HeldRecordNumber>,
    ) -> impl Iterator<Item = ReadResult<RowStep<HeldRecordNumber, WaitingRow>>> + Send + 'a {
        let mut records = branch.records.held_entries();
        if let Some(HeldRecordNumber(after)) = after {
            let passed = records.partition_point(|(entry, _)| entry.number() <= after);
            records.drain(..passed);
        }
        records.into_iter().map(move |(entry, held)| {
            if held.key.parts().len() != branch.key_parts {
                let incomplete = Report::new(BranchStateReadError::CorrelationKey);
                return Err(incomplete.change_context(ProcessorStatePageError::Columns));
            }
            let timeout_at = checked_add_duration_to_timestamp(held.received_at, branch.max_time);
            Ok(RowStep::Row {
                position: HeldRecordNumber(entry.number()),
                row: WaitingRow {
                    row: held.row.clone(),
                    key: held.key.clone(),
                    received_at: held.received_at,
                    timeout_at,
                },
            })
        })
    }

    fn bytes(&self, row: &WaitingRow) -> ReadResult<u64> {
        Ok(held_row_bytes(&row.row))
    }

    fn charge(&self, row: &WaitingRow, bytes: u64, first: bool) -> ReadResult<RowCharge> {
        let timing = page_memory::slots::<i64>(2)?;
        let charge = RowCharge {
            columns: page_memory::add(
                page_memory::payload_row(&row.row, first)?,
                page_memory::fixed_columns(timing, 2, first)?,
            )?,
            body: page_memory::add(bytes, timing)?,
        };
        self.key.charge(row.key.parts(), charge, first)
    }

    /// The columns of the records' own schema, then when each arrived and stops waiting.
    fn state_column<'a>(
        &'a self,
        index: usize,
        rows: impl ExactSizeIterator<Item = &'a WaitingRow> + Clone,
    ) -> ReadResult<TypedArray> {
        let Some(first) = rows.clone().next() else {
            return Err(Report::new(ProcessorStatePageError::Filter));
        };
        let column = match index.checked_sub(first.row.batch().batch().num_columns()) {
            None => {
                let rows = rows.map(|row| &row.row).collect::<Vec<_>>();
                project_runtime_rows_column(&rows, index)
            }
            Some(0) => typed_array_from_arrow(timestamp_column(rows.map(|row| row.received_at))),
            Some(1) => typed_array_from_arrow(timestamp_column(rows.map(|row| row.timeout_at))),
            Some(_) => return Err(Report::new(ProcessorStatePageError::Filter)),
        };
        column.map_err(map_processor_filter_error)
    }

    fn key_column<'a>(
        &'a self,
        index: usize,
        rows: impl ExactSizeIterator<Item = &'a WaitingRow> + Clone,
    ) -> ReadResult<TypedArray> {
        self.key.column(index, rows.map(|row| row.key.parts()))
    }

    /// Appends when each record arrived and stops waiting, then every field of the key it waits
    /// under, which the table names in its `correlation_key` scope.
    fn columns(
        self,
        rows: Vec<WaitingRow>,
        cancellation: &Cancellation,
    ) -> ReadResult<PageColumns> {
        cancellation
            .check()
            .change_context(ProcessorStatePageError::Admission)?;
        let mut columns = payload_columns(rows.iter().map(|row| &row.row))?;
        columns.push(timestamp_column(rows.iter().map(|row| row.received_at)));
        columns.push(timestamp_column(rows.iter().map(|row| row.timeout_at)));
        let keys = rows.iter().map(|row| row.key.parts());
        self.key.append(&mut columns, keys, cancellation)?;
        Ok(columns.into())
    }
}

/// What listing the entries of `held` takes at most. A charge is of at least one byte.
fn listing_charge<E>(held: &HeldRowsSnapshot<E>) -> ReadResult<u64> {
    let bytes = held
        .listing_bytes()
        .ok_or_else(|| Report::new(ProcessorStatePageError::Admission))?;
    Ok(bytes.max(1))
}
