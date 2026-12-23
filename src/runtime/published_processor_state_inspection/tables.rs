//! The keys of a deduplicator and the window of a window processor as state tables.
//!
//! Layer: data plane.
//! - **Owns.** Finding what a unit published for one key, the order and the positions of its rows,
//!   and the columns those rows give a page.
//! - **Depends on.** Installed processor plans, published generations, the opening of sealed
//!   windows, the production window charge and the page driver.
//! - **Must not know.** How keys and windows change, conditions, or how a page travels.
//!
//! A page looks one branch up at a time and reads what its task published last, so a read asks
//! neither the unit nor the branch. A window that was restored and has seen no event since is
//! still sealed, and a page opens it only when the read comes to its branch.

use arrow_array::{ArrayRef, UInt64Array};
use nervix_execution::ADMISSION_TOKEN_BYTES;
use nervix_models::{NodeRef, SeenKeyPosition};
use nervix_primitives::time::timeout_at;
use nervix_vm::TypedArray;

use super::*;
use crate::{
    runtime::{
        RuntimeStatePlacement,
        state_table_read::{
            AccumulatorIndex, Charging, OnlyRow, OpenLimits, Opened, PageKey, ReadProgress,
            RestoredUnit, RowCharge, RowStep, StateTableColumns, StateTablePage, StateTableRead,
            StateTableSource, TableBranches, WindowSequence, read_page,
        },
        window_state::WindowEntrySnapshot,
    },
    runtime_schema::RuntimeRow,
};

impl Runtime {
    /// Reads a page of what the branches of a deduplicator or window processor unit published.
    pub(in crate::runtime) async fn read_published_table(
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
        let unit = PublishedUnit::of(self, read, processor)?;
        let PreparedPlan { plan, memory } =
            self.prepared_read_plan(executor, read, processor).await?;
        let branches = branches.published(self, read, processor)?;
        let windows = match plan {
            ReadPlan::Keys {
                fields,
                masked_widths,
                max_time,
            } => {
                if section != ProcessorStateSection::Keys {
                    return Err(Report::new(ProcessorStatePageError::NoSuchTable));
                }
                let now = self
                    .state_inspection_domain_time(read.domain)
                    .change_context(ProcessorStatePageError::Unavailable)?;
                let source = KeyTable {
                    unit,
                    fields,
                    masked_widths,
                    max_time,
                    now,
                    _plan: memory,
                };
                return read_page(executor, source, branches, read, progress).await;
            }
            ReadPlan::Window {
                input,
                arguments,
                plan,
                width,
            } => PublishedWindows {
                unit,
                input,
                arguments,
                plan: StdArc::new(plan),
                width,
                _plan: memory,
            },
        };
        match section {
            ProcessorStateSection::Rows => {
                let source = RetainedRowTable { windows };
                read_page(executor, source, branches, read, progress).await
            }
            ProcessorStateSection::Header => {
                let source = WindowHeaderTable { windows };
                read_page(executor, source, branches, read, progress).await
            }
            ProcessorStateSection::Accumulators => {
                let source = AccumulatorTable { windows };
                read_page(executor, source, branches, read, progress).await
            }
            _ => Err(Report::new(ProcessorStatePageError::NoSuchTable)),
        }
    }

    /// Projects what a read needs of the plan a unit runs by.
    async fn prepared_read_plan(
        &self,
        executor: &Executor,
        read: &StateTableRead<'_>,
        processor: &NodeRef,
    ) -> ReadResult<PreparedPlan> {
        let routing = self
            .domain_routing(read.domain)
            .ok_or_else(|| Report::new(ProcessorStatePageError::Unavailable))?
            .load_full();
        let unit = NodeUnitRef::new(processor.clone(), read.unit);
        let memory = executor
            .reserve_admission(MemoryClass::Bulk)
            .await
            .change_context(ProcessorStatePageError::Admission)?;
        executor
            .run(
                CpuForm::Behind(CpuSemaphore::Control),
                memory,
                move |mut memory, cancellation| {
                    let installed = routing
                        .processor_plans
                        .get(&unit)
                        .ok_or_else(|| Report::new(ProcessorStatePageError::Unavailable))?;
                    let template = installed
                        .template
                        .processors
                        .get(&unit.node.identifier)
                        .ok_or_else(|| Report::new(ProcessorStatePageError::Unavailable))?;
                    let plan = ReadPlan::prepare(&template.operation, &mut memory, cancellation)?;
                    Ok(PreparedPlan { plan, memory })
                },
            )
            .await
            .change_context(ProcessorStatePageError::Admission)?
    }
}

/// What a read needs of an installed plan, and the memory it takes.
struct PreparedPlan {
    plan: ReadPlan,
    memory: Reservation,
}

/// One unit, and where its branches publish their state.
struct PublishedUnit {
    runtime: Runtime,
    /// Where the unit publishes without a branch. The place of a branch differs in its key alone.
    placement: RuntimeStatePlacement,
    restored: RestoredUnit,
}

impl PublishedUnit {
    fn of(runtime: &Runtime, read: &StateTableRead<'_>, processor: &NodeRef) -> ReadResult<Self> {
        let state = match processor.kind {
            nervix_models::ModelKind::Deduplicator => RuntimeStateKind::Deduplicator,
            nervix_models::ModelKind::WindowProcessor => RuntimeStateKind::WindowProcessor,
            _ => return Err(Report::new(ProcessorStatePageError::NoSuchTable)),
        };
        let restored = RestoredUnit::of(runtime, read, processor)?;
        let placement = runtime
            .state_placement_for_unit(
                read.domain,
                state,
                processor.kind,
                &processor.identifier,
                read.unit,
                None,
            )
            .change_context(ProcessorStatePageError::Unavailable)?;
        Ok(Self {
            runtime: runtime.clone(),
            placement,
            restored,
        })
    }

    fn placement(&self, key: &PageKey) -> RuntimeStatePlacement {
        RuntimeStatePlacement {
            branch_key: key.state_key(),
            ..self.placement.clone()
        }
    }
}

/// The keys the branches of a deduplicator remember, in the order they are forgotten.
struct KeyTable {
    unit: PublishedUnit,
    fields: Vec<FieldRef>,
    masked_widths: Vec<u64>,
    max_time: std::time::Duration,
    now: Timestamp,
    _plan: Reservation,
}

/// Where the key first seen at `seen_at` stands behind the one at `previous`.
///
/// A deduplicator forgets its keys from the front, so it keeps each at least as long as those
/// before it. A domain that was started again at an earlier time stamps new keys with times
/// before those of the keys in front of them. Such a key stands at the newest time before it.
/// Every key that shares a time is forgotten together with the others, so the numbers that tell
/// them apart stay what they are.
fn position_behind(previous: Option<SeenKeyPosition>, seen_at: Timestamp) -> SeenKeyPosition {
    match previous {
        Some(previous) if seen_at <= previous.seen_at => SeenKeyPosition {
            seen_at: previous.seen_at,
            number: previous
                .number
                .checked_add(1)
                .assured("the keys of one branch are addressable"),
        },
        _ => SeenKeyPosition { seen_at, number: 0 },
    }
}

impl KeyTable {
    /// The column of the key's field at `index`.
    fn key_column<'a>(
        field: &FieldRef,
        index: usize,
        rows: impl ExactSizeIterator<Item = &'a KeyRow> + Clone,
    ) -> ReadResult<ArrayRef> {
        let count = rows.len();
        let parts = rows.map(move |row| &row.key.parts()[index]);
        named_key_column(field.data_type(), parts, count)
            .change_context(ProcessorStatePageError::Columns)
    }
}

impl StateTableSource for KeyTable {
    type Branch = StdArc<Generation<PublishedKeys>>;
    type Row = KeyRow;
    type Position = SeenKeyPosition;

    async fn open(
        &mut self,
        _executor: &Executor,
        key: &PageKey,
        _limits: OpenLimits,
    ) -> ReadResult<Opened<Self::Branch>> {
        let states = &self.unit.runtime.inner.replicated_deduplicator_states;
        let Some(state) = states.get(&self.unit.placement(key)) else {
            return Ok(Opened::Absent);
        };
        Ok(Opened::Held(state.generations.load()))
    }

    fn rows<'a>(
        &'a self,
        branch: &'a Self::Branch,
        after: Option<SeenKeyPosition>,
    ) -> impl Iterator<Item = ReadResult<RowStep<SeenKeyPosition, KeyRow>>> + Send + 'a {
        let mut previous = None;
        branch.value.keys.iter().map(move |published| {
            let position = position_behind(previous, published.seen_at);
            previous = Some(position);
            // Expiry changes what can suppress a duplicate even when no new input caused the
            // owning task to prune its expired prefix yet.
            let forgotten_at = checked_add_duration_to_timestamp(position.seen_at, self.max_time);
            let examined = after.is_some_and(|after| position <= after);
            if examined || forgotten_at <= self.now {
                return Ok(RowStep::Passed);
            }
            if published.key.parts().len() != self.fields.len() {
                return Err(Report::new(ProcessorStatePageError::Columns));
            }
            let row = KeyRow {
                key: published.key.clone(),
                seen_at: published.seen_at,
            };
            Ok(RowStep::Row { position, row })
        })
    }

    fn bytes(&self, row: &KeyRow) -> ReadResult<u64> {
        row.key
            .estimated_bytes(&self.masked_widths)
            .ok_or_else(|| Report::new(ProcessorStatePageError::Columns))
    }

    fn charge(&self, row: &KeyRow, _bytes: u64, first: bool) -> ReadResult<RowCharge> {
        let mut columns = page_memory::fixed_columns(page_memory::slots::<i64>(1)?, 1, first)?;
        for (field, part) in self.fields.iter().zip(row.key.parts()) {
            let part = page_memory::key_part(part, field.data_type(), first)?;
            columns = add_bytes(columns, part)?;
        }
        Ok(RowCharge {
            columns,
            body: columns,
        })
    }

    fn state_column<'a>(
        &'a self,
        index: usize,
        rows: impl ExactSizeIterator<Item = &'a KeyRow> + Clone,
    ) -> ReadResult<TypedArray> {
        let column = match self.fields.get(index) {
            Some(field) => Self::key_column(field, index, rows)?,
            None if index == self.fields.len() => timestamp_column(rows.map(|row| row.seen_at)),
            None => return Err(Report::new(ProcessorStatePageError::Filter)),
        };
        typed_array_from_arrow(column).map_err(map_processor_filter_error)
    }

    fn columns(
        self,
        rows: Vec<KeyRow>,
        cancellation: &Cancellation,
    ) -> ReadResult<StateTableColumns> {
        let mut payload = Vec::with_capacity(self.fields.len());
        for (index, field) in self.fields.iter().enumerate() {
            cancellation
                .check()
                .change_context(ProcessorStatePageError::Admission)?;
            payload.push(Self::key_column(field, index, rows.iter())?);
        }
        Ok(StateTableColumns {
            payload,
            appended: vec![timestamp_column(rows.iter().map(|row| row.seen_at))],
            key_fields: self.fields,
        })
    }

    fn confirm(&self) -> ReadResult<()> {
        self.unit.restored.confirm()
    }
}

/// The windows the branches of a unit published, and what reading them takes.
struct PublishedWindows {
    unit: PublishedUnit,
    input: StdArc<ArrowSchema>,
    arguments: StdArc<ArrowSchema>,
    plan: StdArc<WindowAccumulatorPlan>,
    width: Option<std::time::Duration>,
    _plan: Reservation,
}

/// The window one branch published last, open for reading. What an opened window takes stays
/// charged for as long as anything reads it.
struct OpenWindow {
    key: Option<BranchKey>,
    revision: u64,
    rows: WindowRows,
}

enum WindowRows {
    /// The publication holds the rows itself.
    Published(StdArc<Generation<Option<WindowPublishedSnapshot>>>),
    /// The publication holds them sealed, and the page opened them.
    Opened(Box<AdmittedWindowSnapshot>),
}

impl OpenWindow {
    fn snapshot(&self) -> &WindowProcessorStateSnapshot {
        match &self.rows {
            WindowRows::Opened(window) => &window.snapshot,
            WindowRows::Published(generation) => match &generation.value {
                Some(WindowPublishedSnapshot::Live(snapshot)) => Some(snapshot),
                Some(WindowPublishedSnapshot::Sealed(_)) | None => None,
            }
            .assured("a window is read from its publication only when that holds its rows"),
        }
    }

    /// What the metadata tables say about the window, or nothing when the page has no room to
    /// find out.
    fn measure(
        &self,
        plan: &WindowAccumulatorPlan,
        width: Option<std::time::Duration>,
        charging: Charging,
        memory: &mut Reservation,
        cancellation: &Cancellation,
    ) -> ReadResult<Option<WindowFacts>> {
        let snapshot = self.snapshot();
        if snapshot.accumulators.len() != plan.demands().len() {
            return Err(Report::new(ProcessorStatePageError::Columns));
        }
        for entry in &snapshot.entries {
            cancellation
                .check()
                .change_context(ProcessorStatePageError::Admission)?;
            if entry.key != self.key {
                return Err(Report::new(ProcessorStatePageError::Columns));
            }
        }
        let charge = window::snapshot_charge(snapshot, plan, charging, memory, cancellation)?;
        let Some(bytes) = charge else {
            return Ok(None);
        };
        let window = WindowBranch {
            key: &self.key,
            revision: self.revision,
            snapshot,
            plan,
            width,
        };
        let (header, structures) = window.build_header_and_accumulators(bytes, cancellation)?;
        Ok(Some(WindowFacts { header, structures }))
    }
}

/// What the metadata tables say about one window.
struct WindowFacts {
    header: HeaderRow,
    structures: Vec<StructureRow>,
}

impl PublishedWindows {
    /// The window of one branch as its task published it last.
    async fn open(
        &self,
        executor: &Executor,
        key: &PageKey,
        limits: OpenLimits,
    ) -> ReadResult<Opened<StdArc<OpenWindow>>> {
        let states = &self.unit.runtime.inner.replicated_window_processor_states;
        let published = states
            .get(&self.unit.placement(key))
            .map(|state| state.generations.load());
        let Some(generation) = published else {
            return Ok(Opened::Absent);
        };
        let revision = generation.revision;
        let rows = match &generation.value {
            None => return Ok(Opened::Absent),
            Some(WindowPublishedSnapshot::Live(_)) => WindowRows::Published(generation),
            Some(WindowPublishedSnapshot::Sealed(_)) => {
                let opened = nervix_primitives::declare_timer!(
                    deadline,
                    "Bounds the opening of a sealed window by the read's time limit",
                    timeout_at(
                        limits.deadline,
                        self.open_sealed(executor, generation, limits.charging)
                    ),
                )
                .await;
                match opened {
                    Ok(window) => match window? {
                        Some(window) => WindowRows::Opened(Box::new(window)),
                        None => return Ok(Opened::Full),
                    },
                    Err(_) => return Ok(Opened::Full),
                }
            }
        };
        Ok(Opened::Held(StdArc::new(OpenWindow {
            key: key.state_key(),
            revision,
            rows,
        })))
    }

    /// Opens a sealed window, or nothing when the page goes without it.
    ///
    /// The page's share has room for the window it needs to answer with anything. A later window
    /// is an extra. It takes what the node has free at that moment from the node's own classes,
    /// because a miss there does not run the read again within a larger share.
    async fn open_sealed(
        &self,
        executor: &Executor,
        generation: StdArc<Generation<Option<WindowPublishedSnapshot>>>,
        charging: Charging,
    ) -> ReadResult<Option<AdmittedWindowSnapshot>> {
        let schemas = WindowSnapshotSchemas {
            input: &self.input,
            arguments: &self.arguments,
        };
        match charging {
            Charging::Required => {
                let window = capture::open_sealed_window(executor, generation, schemas).await?;
                Ok(Some(window))
            }
            Charging::Optional => {
                let node = self.unit.runtime.inspection_executor();
                capture::try_open_sealed_window(node, generation, schemas).await
            }
        }
    }

    /// What the metadata tables say about one branch.
    async fn facts(
        &self,
        executor: &Executor,
        key: &PageKey,
        limits: OpenLimits,
    ) -> ReadResult<Opened<WindowFacts>> {
        let window = match self.open(executor, key, limits).await? {
            Opened::Held(window) => window,
            Opened::Absent => return Ok(Opened::Absent),
            Opened::Full => return Ok(Opened::Full),
        };
        let OpenLimits { charging, deadline } = limits;
        let memory = charging
            .reserve(executor, MemoryClass::Bulk, ADMISSION_TOKEN_BYTES)
            .await?;
        let Some(memory) = memory else {
            return Ok(Opened::Full);
        };
        let plan = self.plan.clone();
        let width = self.width;
        let measured = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait to measure a window by the read's time limit",
            timeout_at(
                deadline,
                executor.run(
                    CpuForm::Behind(CpuSemaphore::Control),
                    memory,
                    move |mut memory, cancellation| {
                        window.measure(&plan, width, charging, &mut memory, cancellation)
                    },
                )
            ),
        )
        .await;
        let Ok(measured) = measured else {
            return Ok(Opened::Full);
        };
        let facts = measured.change_context(ProcessorStatePageError::Admission)??;
        Ok(match facts {
            Some(facts) => Opened::Held(facts),
            None => Opened::Full,
        })
    }
}

/// The rows the windows of a processor retain, in the order they were admitted.
struct RetainedRowTable {
    windows: PublishedWindows,
}

/// One row a window retains, which keeps its window open.
struct RetainedRow {
    window: StdArc<OpenWindow>,
    index: usize,
}

impl RetainedRow {
    fn entry(&self) -> &WindowEntrySnapshot {
        &self.window.snapshot().entries[self.index]
    }
}

/// The bytes of the sequence number and the time that a window keeps beside each row.
fn stamp_bytes() -> ReadResult<u64> {
    page_memory::slots::<u64>(2)
}

/// Projects one column of `rows` for a condition.
fn row_column<'a>(
    rows: impl Iterator<Item = &'a RuntimeRow>,
    index: usize,
) -> ReadResult<TypedArray> {
    let rows = rows.collect::<Vec<_>>();
    project_runtime_rows_column(&rows, index).map_err(map_processor_filter_error)
}

impl StateTableSource for RetainedRowTable {
    type Branch = StdArc<OpenWindow>;
    type Row = RetainedRow;
    type Position = WindowSequence;

    async fn open(
        &mut self,
        executor: &Executor,
        key: &PageKey,
        limits: OpenLimits,
    ) -> ReadResult<Opened<Self::Branch>> {
        self.windows.open(executor, key, limits).await
    }

    fn rows<'a>(
        &'a self,
        branch: &'a Self::Branch,
        after: Option<WindowSequence>,
    ) -> impl Iterator<Item = ReadResult<RowStep<WindowSequence, RetainedRow>>> + Send + 'a {
        let entries = &branch.snapshot().entries;
        let first = match after {
            Some(WindowSequence(after)) => entries.partition_point(|entry| entry.sequence <= after),
            None => 0,
        };
        (first..entries.len()).map(move |index| {
            let entry = &entries[index];
            if entry.key != branch.key {
                return Err(Report::new(ProcessorStatePageError::Columns));
            }
            let row = RetainedRow {
                window: branch.clone(),
                index,
            };
            Ok(RowStep::Row {
                position: WindowSequence(entry.sequence),
                row,
            })
        })
    }

    fn bytes(&self, row: &RetainedRow) -> ReadResult<u64> {
        let WindowEntrySnapshot {
            record, arguments, ..
        } = row.entry();
        let bytes = add_bytes(held_row_bytes(record), held_row_bytes(arguments))?;
        add_bytes(bytes, stamp_bytes()?)
    }

    fn charge(&self, row: &RetainedRow, bytes: u64, first: bool) -> ReadResult<RowCharge> {
        let WindowEntrySnapshot {
            record, arguments, ..
        } = row.entry();
        let stamps = page_memory::fixed_columns(stamp_bytes()?, 2, first)?;
        let columns = add_bytes(stamps, page_memory::payload_row(record, first)?)?;
        let columns = add_bytes(columns, page_memory::payload_row(arguments, first)?)?;
        Ok(RowCharge {
            columns,
            body: bytes,
        })
    }

    fn state_column<'a>(
        &'a self,
        index: usize,
        rows: impl ExactSizeIterator<Item = &'a RetainedRow> + Clone,
    ) -> ReadResult<TypedArray> {
        let entries = rows.map(RetainedRow::entry);
        match index.checked_sub(self.windows.input.fields().len()) {
            None => row_column(entries.map(|entry| &entry.record), index),
            Some(0) => Ok(TypedArray::UInt64(UInt64Array::from_iter_values(
                entries.map(|entry| entry.sequence),
            ))),
            Some(1) => {
                let received_at = timestamp_column(entries.map(|entry| entry.timestamp));
                typed_array_from_arrow(received_at).map_err(map_processor_filter_error)
            }
            Some(behind) => {
                let argument = behind
                    .checked_sub(2)
                    .verified("the arms above take the two columns before the arguments");
                row_column(entries.map(|entry| &entry.arguments), argument)
            }
        }
    }

    fn columns(
        self,
        rows: Vec<RetainedRow>,
        cancellation: &Cancellation,
    ) -> ReadResult<StateTableColumns> {
        let entries = rows.iter().map(RetainedRow::entry);
        let payload = payload_columns(entries.clone().map(|entry| &entry.record))?;
        cancellation
            .check()
            .change_context(ProcessorStatePageError::Admission)?;
        let sequences = UInt64Array::from_iter_values(entries.clone().map(|entry| entry.sequence));
        let mut appended: Vec<ArrayRef> = vec![
            StdArc::new(sequences),
            timestamp_column(entries.clone().map(|entry| entry.timestamp)),
        ];
        appended.extend(payload_columns(entries.map(|entry| &entry.arguments))?);
        Ok(StateTableColumns {
            payload,
            appended,
            key_fields: self.windows.arguments.fields().to_vec(),
        })
    }

    fn confirm(&self) -> ReadResult<()> {
        self.windows.unit.restored.confirm()
    }
}

/// One row about each window: how far it has come, what it holds and when it is due.
struct WindowHeaderTable {
    windows: PublishedWindows,
}

/// The header table's column at `index`, in the order the table declares its columns.
fn header_column<'a>(
    index: usize,
    rows: impl ExactSizeIterator<Item = &'a HeaderRow>,
) -> Option<ArrayRef> {
    let column = match index {
        0 => UInt64Array::from_iter_values(rows.map(|row| row.revision)),
        1 => UInt64Array::from_iter_values(rows.map(|row| row.rows)),
        2 => UInt64Array::from_iter(rows.map(|row| row.first)),
        3 => UInt64Array::from_iter_values(rows.map(|row| row.next)),
        4 => UInt64Array::from_iter(rows.map(|row| row.incarnation)),
        5 => {
            let due = rows.map(|row| row.due.map(Timestamp::unix_nanos));
            let due = TimestampNanosecondArray::from_iter(due).with_timezone("+00:00");
            return Some(StdArc::new(due));
        }
        6 => UInt64Array::from_iter_values(rows.map(|row| row.bytes)),
        _ => return None,
    };
    Some(StdArc::new(column))
}

impl StateTableSource for WindowHeaderTable {
    type Branch = HeaderRow;
    type Row = HeaderRow;
    type Position = OnlyRow;

    async fn open(
        &mut self,
        executor: &Executor,
        key: &PageKey,
        limits: OpenLimits,
    ) -> ReadResult<Opened<HeaderRow>> {
        let facts = self.windows.facts(executor, key, limits).await?;
        Ok(facts.map(|facts| facts.header))
    }

    fn rows<'a>(
        &'a self,
        header: &'a HeaderRow,
        _after: Option<OnlyRow>,
    ) -> impl Iterator<Item = ReadResult<RowStep<OnlyRow, HeaderRow>>> + Send + 'a {
        std::iter::once(Ok(RowStep::Row {
            position: OnlyRow,
            row: *header,
        }))
    }

    fn bytes(&self, _row: &HeaderRow) -> ReadResult<u64> {
        Ok(window::header_row_charge(false, 0)?.logical)
    }

    fn charge(&self, _row: &HeaderRow, _bytes: u64, first: bool) -> ReadResult<RowCharge> {
        let PublishedRowCharge { columns, body, .. } = window::header_row_charge(first, 0)?;
        Ok(RowCharge { columns, body })
    }

    fn state_column<'a>(
        &'a self,
        index: usize,
        rows: impl ExactSizeIterator<Item = &'a HeaderRow> + Clone,
    ) -> ReadResult<TypedArray> {
        let column = header_column(index, rows)
            .ok_or_else(|| Report::new(ProcessorStatePageError::Filter))?;
        typed_array_from_arrow(column).map_err(map_processor_filter_error)
    }

    fn columns(
        self,
        rows: Vec<HeaderRow>,
        _cancellation: &Cancellation,
    ) -> ReadResult<StateTableColumns> {
        let payload = (0..)
            .map_while(|index| header_column(index, rows.iter()))
            .collect();
        Ok(StateTableColumns {
            payload,
            ..StateTableColumns::default()
        })
    }

    fn confirm(&self) -> ReadResult<()> {
        self.windows.unit.restored.confirm()
    }
}

/// The aggregate structures of each window, in the order its plan declares them.
struct AccumulatorTable {
    windows: PublishedWindows,
}

/// The accumulators table's column at `index`, in the order the table declares its columns.
fn accumulator_column<'a>(
    index: usize,
    rows: impl ExactSizeIterator<Item = &'a StructureRow> + Clone,
) -> Option<ArrayRef> {
    let column: ArrayRef = match index {
        0 => StdArc::new(UInt32Array::from_iter_values(rows.map(|row| row.index))),
        1 => {
            let bytes = rows
                .clone()
                .map(|row| row.kind.as_ref().len())
                .try_fold(0, usize::checked_add)
                .assured("the kinds of a page's rows are short words");
            let mut kinds = StringBuilder::with_capacity(rows.len(), bytes);
            for row in rows {
                kinds.append_value(row.kind.as_ref());
            }
            StdArc::new(kinds.finish())
        }
        2 => StdArc::new(UInt64Array::from_iter_values(rows.map(|row| row.count))),
        _ => return None,
    };
    Some(column)
}

impl StateTableSource for AccumulatorTable {
    type Branch = Vec<StructureRow>;
    type Row = StructureRow;
    type Position = AccumulatorIndex;

    async fn open(
        &mut self,
        executor: &Executor,
        key: &PageKey,
        limits: OpenLimits,
    ) -> ReadResult<Opened<Vec<StructureRow>>> {
        let facts = self.windows.facts(executor, key, limits).await?;
        Ok(facts.map(|facts| facts.structures))
    }

    fn rows<'a>(
        &'a self,
        structures: &'a Vec<StructureRow>,
        after: Option<AccumulatorIndex>,
    ) -> impl Iterator<Item = ReadResult<RowStep<AccumulatorIndex, StructureRow>>> + Send + 'a {
        let first = match after {
            Some(AccumulatorIndex(after)) => structures.partition_point(|row| row.index <= after),
            None => 0,
        };
        structures[first..].iter().map(|row| {
            Ok(RowStep::Row {
                position: AccumulatorIndex(row.index),
                row: *row,
            })
        })
    }

    fn bytes(&self, row: &StructureRow) -> ReadResult<u64> {
        Ok(window::structure_row_charge(row.kind, false, 0)?.logical)
    }

    fn charge(&self, row: &StructureRow, _bytes: u64, first: bool) -> ReadResult<RowCharge> {
        let PublishedRowCharge { columns, body, .. } =
            window::structure_row_charge(row.kind, first, 0)?;
        Ok(RowCharge { columns, body })
    }

    fn state_column<'a>(
        &'a self,
        index: usize,
        rows: impl ExactSizeIterator<Item = &'a StructureRow> + Clone,
    ) -> ReadResult<TypedArray> {
        let column = accumulator_column(index, rows)
            .ok_or_else(|| Report::new(ProcessorStatePageError::Filter))?;
        typed_array_from_arrow(column).map_err(map_processor_filter_error)
    }

    fn columns(
        self,
        rows: Vec<StructureRow>,
        _cancellation: &Cancellation,
    ) -> ReadResult<StateTableColumns> {
        let payload = (0..)
            .map_while(|index| accumulator_column(index, rows.iter()))
            .collect();
        Ok(StateTableColumns {
            payload,
            ..StateTableColumns::default()
        })
    }

    fn confirm(&self) -> ReadResult<()> {
        self.windows.unit.restored.confirm()
    }
}
