//! The two tables a saved copy builds beside its rows: the order the records wait in with the key
//! of each, and the materialized values the records observed.
//!
//! Layer: data plane.
//! - **Owns.** Both tables' rows as a save collects them, dividing them into sections that each fit
//!   the node's section limit, and converting a section's rows to Arrow columns and back.
//! - **Depends on.** The copy's layout, the named-key columns, the shared column builders of
//!   captured values, and Arrow sections on the bounded executor.
//! - **Must not know.** The frame around the sections, branch lifetimes, or where a copy is kept.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::{iter, ops::Range};

use ahash::HashMap;
use arch_into::ArchInto as _;
use arrow_array::{
    Array as _, ArrayRef, RecordBatch,
    builder::{TimestampNanosecondBuilder, UInt64Builder},
    cast::AsArray as _,
    new_null_array,
    types::{TimestampNanosecondType, UInt64Type},
};
use arrow_schema::{DataType as ArrowDataType, Schema as ArrowSchema};
use error_stack::{Report, ResultExt as _};
use nervix_execution::{ChargedBytes, CooperativeUnits, CpuSemaphore, Executor, Reservation};
use nervix_models::{CorrelatorSide, Timestamp};
use nervix_primitives::sync::{Arc, StdArc};

use super::{
    CorrelatorSnapshotError, SavedIssue, SavedPart, WaitingRecords,
    frame::{SectionPart, copy_in_units, invalid},
    layout::CorrelatorStateLayout,
};
use crate::{
    runtime::{
        CorrelationKeyValue, ReorderKeyPart, VmTypedArray,
        correlator::CorrelatorSideInputs,
        processor_key_columns::{
            column_depth, count_key_part, count_missing, named_key_column, named_key_part,
        },
        runtime_values_input_column,
        state_memory::slots,
    },
    runtime_schema::{
        RowsLayout, RuntimeRecordBatch, RuntimeValue, RuntimeValueColumn, SectionEncoding,
    },
};

/// One waiting record as a copy orders it: every record of the left side and then every record of
/// the right, each side in the order its records arrived.
#[derive(Debug, Clone)]
pub(super) struct WaitingRow {
    pub(super) received_at: Timestamp,
    /// The row of the observed values the record arrived with, or none when it observed none.
    pub(super) observed: Option<u64>,
    pub(super) key: CorrelationKeyValue,
}

/// The tables of one copy.
pub(super) struct SavedTables {
    waiting: Arc<SavedTable>,
    observed: Arc<SavedTable>,
}

/// One table of a copy, its rows shared with the publication it was collected from.
#[derive(Debug)]
struct SavedTable {
    layout: Arc<CorrelatorStateLayout>,
    rows: TableRows,
}

#[derive(Debug)]
enum TableRows {
    Waiting(Vec<WaitingRow>),
    Observed(Vec<Arc<CorrelatorSideInputs>>),
}

/// One section a copy writes: consecutive rows of a table, and what projecting and writing them
/// takes.
#[derive(Debug)]
pub(super) struct PlannedSection {
    table: Arc<SavedTable>,
    rows: Range<usize>,
    encoding: SectionEncoding,
}

/// Every section of a copy's tables in the order the copy holds them, the waiting order's first,
/// and how many of them each table has.
#[derive(Debug)]
pub(super) struct PlannedSections {
    pub(super) sections: Vec<PlannedSection>,
    pub(super) waiting: usize,
    pub(super) observed: usize,
}

/// The distinct observed values of a copy's records, in the order the first record that observed
/// each waits. Records that arrived together observed one shared set, which takes one row.
#[derive(Debug, Default)]
struct ObservedRows {
    rows: Vec<Arc<CorrelatorSideInputs>>,
    places: HashMap<usize, u64>,
}

/// The elements and the text bytes some rows lay out: one count for every array in schema order,
/// each column followed by the arrays it nests.
struct ColumnCounts {
    arrays: Vec<(u64, u64)>,
    /// The elements of the arrays nested in a column, together.
    nested: u64,
}

/// What the largest section a table may write takes.
struct SectionBound {
    encoded: u64,
    /// What a full section of rows takes while it is written, which no section of these tables
    /// exceeds unless one row alone does.
    working: u64,
}

/// What building a column of captured values takes at most, for every byte of the finished column.
/// The builders grow as vectors do, so a column holds its old and its new allocation while it
/// grows, three times the values at most; and a column of times first collects sixteen-byte
/// optional nanoseconds in such a vector, six times its eight-byte values, before it builds them.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "Arrow's builders and std's vectors double, and an optional 64-bit time takes \
                  sixteen bytes: seven times a column's bytes at most, in a power of two"
    )
)]
const CAPTURED_COLUMN_GROWTH: u64 = 8;

/// The text a string builder of `arrow_array::builder::make_builder` starts with, whatever it is
/// given to hold.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "arrow-array's make_builder opens every text builder with 1,024 bytes"
    )
)]
const FIRST_TEXT_BYTES: u64 = 1024;

impl ObservedRows {
    /// The row of the values `inputs` holds, or none when nothing was observed.
    fn place(
        &mut self,
        inputs: &Arc<CorrelatorSideInputs>,
        layout: &CorrelatorStateLayout,
    ) -> Result<Option<u64>, Report<CorrelatorSnapshotError>> {
        if inputs.values().is_empty() {
            return Ok(None);
        }
        let identity = Arc::as_ptr(inputs).addr();
        if let Some(place) = self.places.get(&identity) {
            return Ok(Some(*place));
        }
        // Every value has a column, or the copy would lose it without a word.
        let mut declared = 0_usize;
        for field in layout.observed().fields() {
            if inputs.values().contains_key(field.name()) {
                declared = declared
                    .checked_add(1)
                    .ok_or_else(|| Report::new(CorrelatorSnapshotError::Admission))?;
            }
        }
        if declared != inputs.values().len() {
            return Err(Report::new(CorrelatorSnapshotError::UndeclaredValue));
        }
        let place: u64 = self.rows.len().arch_into();
        self.rows.push(inputs.clone());
        self.places.insert(identity, place);
        Ok(Some(place))
    }
}

impl SavedTables {
    /// Collects the tables of the copy `records` saves.
    pub(super) async fn of(
        records: &WaitingRecords,
    ) -> Result<Self, Report<CorrelatorSnapshotError>> {
        let layout = &records.layout;
        let key_fields = layout.key().len();
        let mut units = CooperativeUnits::new();
        let mut observed = ObservedRows::default();
        let mut waiting = Vec::new();
        for side in CorrelatorSide::BOTH {
            let entries = records.side(side).entries();
            waiting.reserve_exact(entries.len());
            for record in entries {
                units.item().await;
                let found = record.key.parts().len();
                if found != key_fields {
                    return Err(Report::new(CorrelatorSnapshotError::KeyArity {
                        expected: key_fields,
                        found,
                    }));
                }
                waiting.push(WaitingRow {
                    received_at: record.received_at,
                    observed: observed.place(&record.materialized_state, layout)?,
                    key: record.key.clone(),
                });
            }
        }
        Ok(Self {
            waiting: Arc::new(SavedTable {
                layout: layout.clone(),
                rows: TableRows::Waiting(waiting),
            }),
            observed: Arc::new(SavedTable {
                layout: layout.clone(),
                rows: TableRows::Observed(observed.rows),
            }),
        })
    }

    /// The rows of the observed values.
    pub(super) fn observed_rows(&self) -> usize {
        self.observed.len()
    }

    /// What the tables' own lists occupy. The rows, keys and values they name belong to the
    /// publication.
    pub(super) fn list_bytes(&self) -> u64 {
        [&self.waiting, &self.observed]
            .into_iter()
            .map(|table| table.list_bytes())
            .sum()
    }

    /// Divides both tables into the sections a copy writes.
    pub(super) async fn plan(
        &self,
        executor: &Executor,
    ) -> Result<PlannedSections, Report<CorrelatorSnapshotError>> {
        let mut sections = SavedTable::divide(&self.waiting, executor).await?;
        let waiting = sections.len();
        let observed_sections = SavedTable::divide(&self.observed, executor).await?;
        let observed = observed_sections.len();
        sections.extend(observed_sections);
        Ok(PlannedSections {
            sections,
            waiting,
            observed,
        })
    }
}

impl PlannedSection {
    pub(super) fn rows(&self) -> usize {
        self.rows.len()
    }

    pub(super) fn bound(&self) -> u64 {
        self.encoding.encoded
    }

    /// The section and the encoder that writes it.
    pub(super) fn working_bytes(&self) -> Option<u64> {
        self.encoding.working()?.checked_add(self.encoding.encoded)
    }

    /// The section's rows as one Arrow section.
    pub(super) async fn encode(
        &self,
        executor: &Executor,
    ) -> Result<ChargedBytes, Report<CorrelatorSnapshotError>> {
        let table = self.table.clone();
        let rows = self.rows.clone();
        let part = table.part();
        RuntimeRecordBatch::encode_arrow_snapshot_projection(executor, self.encoding, move || {
            table.batch(rows.clone())
        })
        .await
        .change_context(CorrelatorSnapshotError::Encode { part })
    }
}

impl SectionBound {
    fn of(executor: &Executor) -> Result<Self, Report<CorrelatorSnapshotError>> {
        let too_large = || Report::new(CorrelatorSnapshotError::Admission);
        let encoded = executor.limits().snapshot_section_bytes.as_u64();
        let full = SectionEncoding::with_growing_writer(encoded, encoded).ok_or_else(too_large)?;
        Ok(Self {
            encoded,
            working: full.working().ok_or_else(too_large)?,
        })
    }

    /// Whether `rows` rows whose section takes `encoding` make one section. One row that fits a
    /// section makes one whatever its projection takes, since nothing divides it.
    fn admits(&self, rows: usize, encoding: &SectionEncoding) -> bool {
        if encoding.encoded > self.encoded {
            return false;
        }
        if rows == 1 {
            return true;
        }
        match encoding.working() {
            Some(working) => working <= self.working,
            None => false,
        }
    }
}

impl SavedTable {
    fn part(&self) -> SavedPart {
        match &self.rows {
            TableRows::Waiting(_) => SavedPart::WaitingOrder,
            TableRows::Observed(_) => SavedPart::ObservedValues,
        }
    }

    fn schema(&self) -> &StdArc<ArrowSchema> {
        match &self.rows {
            TableRows::Waiting(_) => self.layout.waiting(),
            TableRows::Observed(_) => self.layout.observed(),
        }
    }

    fn len(&self) -> usize {
        match &self.rows {
            TableRows::Waiting(rows) => rows.len(),
            TableRows::Observed(rows) => rows.len(),
        }
    }

    fn list_bytes(&self) -> u64 {
        match &self.rows {
            TableRows::Waiting(rows) => slots::<WaitingRow>(rows.capacity()),
            TableRows::Observed(rows) => slots::<Arc<CorrelatorSideInputs>>(rows.capacity()),
        }
    }

    /// The rows of `table`, in order, divided into sections that each fit the node's section limit.
    /// Rows past the limit are halved until each half fits, so the division follows from the rows
    /// and the limit alone, and the same copy always divides the same way.
    async fn divide(
        table: &Arc<Self>,
        executor: &Executor,
    ) -> Result<Vec<PlannedSection>, Report<CorrelatorSnapshotError>> {
        let mut sections = Vec::new();
        if table.len() == 0 {
            return Ok(sections);
        }
        let bound = SectionBound::of(executor)?;
        let part = table.part();
        let framing = RuntimeRecordBatch::empty_snapshot_section_length(table.schema())
            .change_context(CorrelatorSnapshotError::Encode { part })?;
        let mut undivided = iter::once(0..table.len()).collect::<Vec<_>>();
        while let Some(rows) = undivided.pop() {
            nervix_primitives::task::consume_budget().await;
            let encoding = table.encoding(rows.clone(), framing).await?;
            if bound.admits(rows.len(), &encoding) {
                sections.push(PlannedSection {
                    table: table.clone(),
                    rows,
                    encoding,
                });
                continue;
            }
            if rows.len() == 1 {
                return Err(Report::new(CorrelatorSnapshotError::RowTooLarge {
                    part,
                    bytes: encoding.encoded,
                    limit: bound.encoded,
                }));
            }
            let middle = rows.start.midpoint(rows.end);
            undivided.push(middle..rows.end);
            undivided.push(rows.start..middle);
        }
        Ok(sections)
    }

    /// What the rows `rows` take as one section of a schema whose empty section takes `framing`
    /// bytes, counted from the rows themselves before any column is built.
    async fn encoding(
        &self,
        rows: Range<usize>,
        framing: u64,
    ) -> Result<SectionEncoding, Report<CorrelatorSnapshotError>> {
        let too_large = || Report::new(CorrelatorSnapshotError::Admission);
        let row_count: u64 = rows.len().arch_into();
        let counts = match &self.rows {
            TableRows::Waiting(waiting) => self.count_waiting(&waiting[rows]).await,
            TableRows::Observed(observed) => self.count_observed(&observed[rows]).await,
        }
        .ok_or_else(too_large)?;
        let layout = RowsLayout::for_counted_columns(self.schema(), row_count, &counts.arrays)
            .change_context(CorrelatorSnapshotError::Admission)?;
        let columns = layout.direct_projection_bytes().ok_or_else(too_large)?;
        let projection = match &self.rows {
            // The key columns reserve their exact rows and text, and a nested column first lists
            // its elements.
            TableRows::Waiting(_) => {
                let element: u64 = std::mem::size_of::<&ReorderKeyPart>().arch_into();
                let listed = counts.nested.checked_mul(element).ok_or_else(too_large)?;
                columns.checked_add(listed)
            }
            TableRows::Observed(_) => {
                let arrays: u64 = counts.arrays.len().arch_into();
                let texts = arrays.checked_mul(FIRST_TEXT_BYTES).ok_or_else(too_large)?;
                let grown = columns
                    .checked_mul(CAPTURED_COLUMN_GROWTH)
                    .ok_or_else(too_large)?;
                grown.checked_add(texts)
            }
        }
        .ok_or_else(too_large)?;
        let body = layout.body_bytes().ok_or_else(too_large)?;
        let encoded = SectionEncoding::encoded_bound(body, framing).ok_or_else(too_large)?;
        SectionEncoding::with_growing_writer(projection, encoded).ok_or_else(too_large)
    }

    /// Nothing when the counts do not fit a `u64` or a key does not have its declared shape.
    async fn count_waiting(&self, rows: &[WaitingRow]) -> Option<ColumnCounts> {
        let count: u64 = rows.len().arch_into();
        let mut units = CooperativeUnits::new();
        // Every record has one arrival time and one slot for the values it observed.
        let mut arrays = vec![(count, 0), (count, 0)];
        let mut nested = 0_u64;
        for (column, field) in self.layout.key().iter().enumerate() {
            let first = arrays.len();
            let end = first.checked_add(column_depth(field.data_type()))?;
            arrays.resize(end, (0, 0));
            for row in rows {
                units.item().await;
                let part = &row.key.parts()[column];
                count_key_part(&mut arrays[first..], field.data_type(), part)?;
            }
            for (elements, _) in arrays[first..].iter().skip(1) {
                nested = nested.checked_add(*elements)?;
            }
        }
        Some(ColumnCounts { arrays, nested })
    }

    /// Nothing when the counts do not fit a `u64` or a value does not have its declared shape.
    async fn count_observed(&self, rows: &[Arc<CorrelatorSideInputs>]) -> Option<ColumnCounts> {
        let mut units = CooperativeUnits::new();
        let mut arrays = Vec::new();
        let mut nested = 0_u64;
        for field in self.layout.observed().fields() {
            let first = arrays.len();
            let end = first.checked_add(column_depth(field.data_type()))?;
            arrays.resize(end, (0, 0));
            for row in rows {
                units.item().await;
                match row.values().get(field.name()) {
                    Some(value) => count_value(&mut arrays[first..], field.data_type(), value)?,
                    None => count_missing(&mut arrays[first..], field.data_type(), 1)?,
                }
            }
            for (elements, _) in arrays[first..].iter().skip(1) {
                nested = nested.checked_add(*elements)?;
            }
        }
        Some(ColumnCounts { arrays, nested })
    }

    /// The rows `rows` as one batch of the table's schema.
    fn batch(
        &self,
        rows: Range<usize>,
    ) -> Result<RuntimeRecordBatch, Report<CorrelatorSnapshotError>> {
        let part = self.part();
        let columns = match &self.rows {
            TableRows::Waiting(waiting) => self.waiting_columns(&waiting[rows])?,
            TableRows::Observed(observed) => self.observed_columns(&observed[rows])?,
        };
        let schema = self.schema();
        let batch = RecordBatch::try_new(StdArc::clone(schema), columns)
            .change_context(CorrelatorSnapshotError::Encode { part })?;
        RuntimeRecordBatch::from_record_batch(StdArc::clone(schema), batch)
            .change_context(CorrelatorSnapshotError::Encode { part })
    }

    fn waiting_columns(
        &self,
        rows: &[WaitingRow],
    ) -> Result<Vec<ArrayRef>, Report<CorrelatorSnapshotError>> {
        let mut received_at = TimestampNanosecondBuilder::with_capacity(rows.len());
        let mut observed = UInt64Builder::with_capacity(rows.len());
        for row in rows {
            received_at.append_value(row.received_at.unix_nanos());
            observed.append_option(row.observed);
        }
        let received_at: ArrayRef = StdArc::new(received_at.finish().with_timezone("+00:00"));
        let observed: ArrayRef = StdArc::new(observed.finish());
        let mut columns = vec![received_at, observed];
        for (column, field) in self.layout.key().iter().enumerate() {
            let parts = rows.iter().map(|row| &row.key.parts()[column]);
            let typed = named_key_column(field.data_type(), parts, rows.len())
                .change_context(CorrelatorSnapshotError::KeyColumn { column })?;
            columns.push(typed);
        }
        Ok(columns)
    }

    fn observed_columns(
        &self,
        rows: &[Arc<CorrelatorSideInputs>],
    ) -> Result<Vec<ArrayRef>, Report<CorrelatorSnapshotError>> {
        let mut columns = Vec::with_capacity(self.layout.observed().fields().len());
        for field in self.layout.observed().fields() {
            let mut values = Vec::with_capacity(rows.len());
            for row in rows {
                values.push(row.values().get(field.name()));
            }
            // A column nobody observed a value in needs no builder, which some types have none
            // of.
            if values.iter().all(Option::is_none) {
                columns.push(new_null_array(field.data_type(), rows.len()));
                continue;
            }
            let column = runtime_values_input_column(values.into_iter(), rows.len(), field)
                .change_context(CorrelatorSnapshotError::Encode {
                    part: SavedPart::ObservedValues,
                })?;
            columns.push(column.to_array_ref());
        }
        Ok(columns)
    }
}

/// Counts what one captured value contributes to its column and the arrays the column nests.
/// Nothing when the counts do not fit a `u64` or the value does not have the column's shape.
fn count_value(
    counts: &mut [(u64, u64)],
    data_type: &ArrowDataType,
    value: &RuntimeValue,
) -> Option<()> {
    let (column, nested) = counts.split_first_mut()?;
    column.0 = column.0.checked_add(1)?;
    match value {
        RuntimeValue::Array(elements) | RuntimeValue::Vec(elements) => {
            let (ArrowDataType::List(element) | ArrowDataType::FixedSizeList(element, _)) =
                data_type
            else {
                return None;
            };
            for value in elements {
                count_value(nested, element.data_type(), value)?;
            }
            Some(())
        }
        RuntimeValue::String(text) => {
            column.1 = column.1.checked_add(text.len().arch_into())?;
            Some(())
        }
        // Every other value takes the fixed width of its column.
        _ => Some(()),
    }
}

/// One section of a stored copy's table, decoded, with the charge of what it keeps until its rows
/// are read.
pub(super) struct OpenedSection {
    batch: RuntimeRecordBatch,
    part: SavedPart,
    _kept: Reservation,
}

impl OpenedSection {
    /// Decodes `section`, a section of the table `part` laid out by `schema`, and refuses one that
    /// does not hold the rows it declares. Its bytes, the decoder's scratch and what the decoded
    /// columns keep are one bulk charge, taken while the caller holds nothing else of the class.
    pub(super) async fn open(
        executor: &Executor,
        schema: &StdArc<ArrowSchema>,
        part: SavedPart,
        section: &SectionPart<'_>,
    ) -> Result<Self, Report<CorrelatorSnapshotError>> {
        let too_large = || Report::new(CorrelatorSnapshotError::Admission);
        let encoded: u64 = section.bytes.len().arch_into();
        let decoding =
            RuntimeRecordBatch::snapshot_section_decoding(schema, encoded).ok_or_else(too_large)?;
        let total = decoding
            .total()
            .ok_or_else(too_large)?
            .checked_add(encoded)
            .ok_or_else(too_large)?;
        let charge = executor
            .reserve(nervix_execution::DataKind::Quiesce, total)
            .await
            .change_context(CorrelatorSnapshotError::Admission)?;
        let (body, charge) = charge
            .split(encoded)
            .change_context(CorrelatorSnapshotError::Admission)?;
        let (scratch, kept) = charge
            .split(decoding.scratch)
            .change_context(CorrelatorSnapshotError::Admission)?;
        let body = copy_in_units(section.bytes, body, part).await?;
        let (batch, scratch) = RuntimeRecordBatch::decode_arrow_snapshot_section_within(
            executor,
            CpuSemaphore::DataPath,
            StdArc::clone(schema),
            body,
            scratch,
        )
        .await
        .change_context(CorrelatorSnapshotError::Decode { part })?;
        drop(scratch);
        let rows: u64 = batch.batch().num_rows().arch_into();
        if rows != u64::from(section.rows) {
            return Err(invalid(SavedIssue::RowCount));
        }
        Ok(Self {
            batch,
            part,
            _kept: kept,
        })
    }

    fn rows(&self) -> usize {
        self.batch.batch().num_rows()
    }

    /// The refusal of columns that are not the ones the layout declares.
    fn undecoded(&self) -> Report<CorrelatorSnapshotError> {
        Report::new(CorrelatorSnapshotError::Decode { part: self.part })
    }

    /// The rows of a section of the waiting order.
    pub(super) async fn waiting_rows(
        &self,
    ) -> Result<Vec<WaitingRow>, Report<CorrelatorSnapshotError>> {
        let [received_at, observed, key @ ..] = self.batch.batch().columns() else {
            return Err(self.undecoded());
        };
        let received_at = received_at
            .as_primitive_opt::<TimestampNanosecondType>()
            .ok_or_else(|| self.undecoded())?;
        let observed = observed
            .as_primitive_opt::<UInt64Type>()
            .ok_or_else(|| self.undecoded())?;
        if received_at.null_count() > 0 {
            return Err(self.undecoded());
        }
        let mut key_columns = Vec::with_capacity(key.len());
        for (column, array) in key.iter().enumerate() {
            let typed = VmTypedArray::try_from_array_ref(StdArc::clone(array))
                .change_context(CorrelatorSnapshotError::KeyColumn { column })?;
            key_columns.push(typed);
        }
        let mut units = CooperativeUnits::new();
        let mut rows = Vec::with_capacity(self.rows());
        for row in 0..self.rows() {
            let mut parts = Vec::with_capacity(key_columns.len());
            for column in &key_columns {
                units.item().await;
                parts.push(named_key_part(column, row));
            }
            let observed = if observed.is_null(row) {
                None
            } else {
                Some(observed.value(row))
            };
            rows.push(WaitingRow {
                received_at: Timestamp::from_unix_nanos(received_at.value(row)),
                observed,
                key: CorrelationKeyValue::new(parts),
            });
        }
        Ok(rows)
    }

    /// The rows of a section of the observed values, each with the values its records observed. A
    /// field that was null has no entry, as when the records arrived.
    pub(super) async fn observed_values(
        &self,
    ) -> Result<Vec<HashMap<String, RuntimeValue>>, Report<CorrelatorSnapshotError>> {
        let mut units = CooperativeUnits::new();
        let mut rows = vec![HashMap::default(); self.rows()];
        let schema = self.batch.schema();
        for (field, array) in schema.fields().iter().zip(self.batch.batch().columns()) {
            // A column without a value may have a type no captured value has.
            if array.null_count() == array.len() {
                continue;
            }
            let column = RuntimeValueColumn::new(field.name().as_str(), StdArc::clone(array))
                .change_context(CorrelatorSnapshotError::Decode { part: self.part })?;
            for (row, values) in rows.iter_mut().enumerate() {
                units.item().await;
                let value = column
                    .nullable_value_at(row)
                    .change_context(CorrelatorSnapshotError::Decode { part: self.part })?;
                if let Some(value) = value {
                    values.insert(field.name().clone(), value);
                }
            }
        }
        // A save gives a row only to records that observed a value.
        if rows.iter().any(HashMap::is_empty) {
            return Err(invalid(SavedIssue::EmptyObservation));
        }
        Ok(rows)
    }
}
