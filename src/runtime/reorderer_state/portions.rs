//! The held rows of one generation, laid out as the columns a copy seals, a bounded portion at a
//! time.
//!
//! Layer: data plane.
//! - **Owns.** Which consecutive rows a copy lays out together, the charge of laying them out, and
//!   the two row-aligned generations they become.
//! - **Depends on.** The held batches of a published generation, typed key columns, Arrow row
//!   layouts and the bounded executor.
//! - **Must not know.** The frame a copy is stored in, how a container is sealed, or where a copy
//!   goes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "lays out published held rows as columns")
)]

use std::{mem::size_of, ops::Range};

use arrow_array::{
    ArrayRef, RecordBatch,
    builder::{TimestampNanosecondBuilder, UInt64Builder},
};
use nervix_execution::{Cancellation, CooperativeUnits, CpuForm, CpuSemaphore};

use super::*;
use crate::{
    runtime::{
        ReorderKeyPart, ReordererRowOrder,
        materialized_snapshot::{MaterializedGeneration, MaterializedGenerationRecord},
        processor_key_columns::{column_depth, count_key_part, named_key_column},
    },
    runtime_schema::{RowsLayout, RuntimeRecordBatch, RuntimeRow},
};

/// Consecutive rows of one held batch.
#[derive(Debug)]
struct HeldRun {
    batch: HeldReordererBatch,
    rows: Range<usize>,
}

impl HeldRun {
    /// The order of each of the run's rows.
    fn order(&self) -> &[ReordererRowOrder] {
        self.batch
            .row_order
            .get(self.rows.clone())
            .assured("a portion takes rows only of a batch whose order names every row")
    }
}

/// Consecutive held rows a copy lays out together: as many as one snapshot section holds with
/// their order and the row views that seal them, by the bytes they take in memory.
///
/// A single batch larger than that is laid out in equal parts, so a portion of rows of very
/// unequal size can exceed a section. What it lays out is charged by its exact size, and the
/// containers divide it again by the exact size of each section they seal.
#[derive(Debug, Default)]
pub(super) struct HeldPortion {
    runs: Vec<HeldRun>,
    rows: usize,
    bytes: u64,
}

/// A portion's rows, and row-aligned with them their order, as the two containers of a copy seal
/// them. The charge covers the order columns and both lists of row views.
pub(super) struct LaidOutPortion {
    pub(super) rows: MaterializedGeneration,
    pub(super) order: MaterializedGeneration,
    _charge: Reservation,
}

/// Which of a copy's two containers a portion is laid out for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PortionSide {
    /// The rows as their relay held them.
    Rows,
    /// Each row's arrival sequence, received time and order key.
    Order,
}

/// One side of a portion as its container seals it. The charge covers its row views and, for the
/// order, its columns.
pub(super) struct LaidOutSide {
    pub(super) generation: MaterializedGeneration,
    charge: Reservation,
}

impl LaidOutSide {
    /// What the side holds of the state-read class.
    pub(super) fn held_bytes(&self) -> u64 {
        self.charge.bytes()
    }
}

impl PortionSide {
    /// The section of a copy this side becomes.
    pub(super) fn section(self) -> ReordererSnapshotSection {
        match self {
            Self::Rows => ReordererSnapshotSection::Rows,
            Self::Order => ReordererSnapshotSection::Order,
        }
    }
}

/// What the generations of a copy have in common.
struct SideLayout {
    schemas: Arc<HeldRowSchemas>,
    revision: u64,
    incarnation: u64,
}

impl SideLayout {
    fn of(generation: &ReordererGeneration, revision: u64) -> Self {
        Self {
            schemas: Arc::clone(&generation.schemas),
            revision,
            incarnation: generation.incarnation,
        }
    }
}

impl HeldPortion {
    /// Every row `generation` holds, in the order they arrived.
    pub(super) fn of(
        generation: &ReordererGeneration,
        executor: &Executor,
    ) -> SnapshotResult<Vec<Self>> {
        let section = executor.limits().snapshot_section_bytes.as_u64().max(1);
        let mut portions = Vec::new();
        let mut portion = Self::default();
        for batch in generation.batches.entries() {
            let rows = batch.batch.batch().num_rows();
            if rows == 0 {
                continue;
            }
            if batch.row_order.len() != rows || batch.metadata.len() != rows {
                return Err(ReordererSnapshotIssue::OrderShape.report());
            }
            let bytes = Self::bytes_of(batch, rows);
            if !portion.has_room(bytes, section) {
                portions.push(std::mem::take(&mut portion));
            }
            if bytes <= section {
                portion.push(batch, 0..rows, bytes);
                continue;
            }
            // The batch alone takes more than a section: it is laid out in parts of equal rows.
            let parts = usize::try_from(bytes.div_ceil(section)).unwrap_or(rows);
            let part_rows = rows.div_ceil(parts.max(1));
            let mut start = 0;
            while start < rows {
                let end = match start.checked_add(part_rows) {
                    Some(end) => end.min(rows),
                    None => rows,
                };
                let mut part = Self::default();
                part.push(batch, start..end, section);
                portions.push(part);
                start = end;
            }
        }
        if portion.rows > 0 {
            portions.push(portion);
        }
        Ok(portions)
    }

    /// What `rows` rows of `batch` take in memory with their order, and as the row views that seal
    /// them.
    fn bytes_of(batch: &HeldReordererBatch, rows: usize) -> u64 {
        let views: u64 = rows
            .checked_mul(Self::ROW_VIEW_BYTES)
            .assured("the views of rows held in memory fit in memory")
            .arch_into();
        batch
            .batch
            .held_bytes()
            .checked_add(batch.row_order.private_bytes())
            .assured("one held batch and its order fit in memory")
            .checked_add(views)
            .assured("the views of rows held in memory fit beside them in u64")
    }

    /// The row view of one row in one container.
    #[cfg_attr(
        nervix_lint,
        nervix::constant(fixed, reason = "a container seals each row as one record")
    )]
    const SIDE_VIEW_BYTES: usize = size_of::<MaterializedGenerationRecord>();

    /// The row views of one row: one in each container.
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "a copy seals each row as one record of each of its two containers"
        )
    )]
    const ROW_VIEW_BYTES: usize = 2 * Self::SIDE_VIEW_BYTES;

    /// How many rows the portion holds.
    pub(super) fn row_count(&self) -> u64 {
        self.rows.arch_into()
    }

    /// Whether `bytes` more fit this portion's section. An empty portion takes any batch.
    fn has_room(&self, bytes: u64, section: u64) -> bool {
        if self.rows == 0 {
            return true;
        }
        match self.bytes.checked_add(bytes) {
            Some(total) => total <= section,
            None => false,
        }
    }

    fn push(&mut self, batch: &HeldReordererBatch, rows: Range<usize>, bytes: u64) {
        self.rows = self
            .rows
            .checked_add(rows.len())
            .assured("the rows of one portion are rows held in memory");
        self.bytes = self
            .bytes
            .checked_add(bytes)
            .assured("the bytes of one portion are bytes held in memory");
        self.runs.push(HeldRun {
            batch: batch.clone(),
            rows,
        });
    }

    /// Whether the bulk class can hold everything encoding this portion in memory takes at once.
    pub(super) fn fits_in_memory(&self, executor: &Executor) -> bool {
        let section = executor.limits().snapshot_section_bytes.as_u64();
        let capacity = executor.memory(MemoryClass::Bulk).capacity_bytes;
        self.bytes <= section
            && match self.encoding_bytes(executor) {
                Some(bytes) => bytes <= capacity,
                None => false,
            }
    }

    /// The share of the bulk class encoding this portion in memory starts from. An encoding that
    /// needs more gives everything back and runs again within what it needed.
    pub(super) fn resident_share(&self, executor: &Executor) -> u64 {
        let capacity = executor.memory(MemoryClass::Bulk).capacity_bytes;
        match self.encoding_bytes(executor) {
            Some(bytes) => bytes.min(capacity),
            None => capacity,
        }
    }

    /// About what encoding this portion in memory holds at once: its containers, the copy that
    /// joins them and the store's own copy of that, beside the containers' framing.
    fn encoding_bytes(&self, executor: &Executor) -> Option<u64> {
        self.bytes
            .checked_mul(3)?
            .checked_add(executor.limits().snapshot_header_bytes.as_u64())
    }

    /// Lay the portion's rows and their order out as two row-aligned generations at `revision`.
    ///
    /// The order columns and the row views are charged to the state-read class before either is
    /// allocated, while the caller holds nothing of it and nothing of the bulk class.
    pub(super) async fn lay_out(
        self,
        generation: &ReordererGeneration,
        revision: u64,
        executor: &Executor,
    ) -> SnapshotResult<LaidOutPortion> {
        let layout = SideLayout::of(generation, revision);
        let rows = self.side_bytes(PortionSide::Rows, &layout.schemas).await?;
        let order = self.side_bytes(PortionSide::Order, &layout.schemas).await?;
        let bytes = rows
            .checked_add(order)
            .ok_or_else(|| Report::new(ReordererSnapshotError::Admission))?;
        let charge = executor
            .reserve(MemoryClass::StateRead, bytes)
            .await
            .change_context(ReordererSnapshotError::Admission)?;
        executor
            .run(
                CpuForm::BySize(CpuSemaphore::DataPath),
                charge,
                move |charge, cancellation| {
                    Ok(LaidOutPortion {
                        rows: self.side(PortionSide::Rows, &layout, cancellation)?,
                        order: self.side(PortionSide::Order, &layout, cancellation)?,
                        _charge: charge,
                    })
                },
            )
            .await
            .change_context(ReordererSnapshotError::Execution)?
    }

    /// Lay one side of `portion` out at `revision`, for a copy that seals every row before it seals
    /// any of their order.
    ///
    /// What the side holds is charged to the state-read class before any of it is allocated, while
    /// the caller holds nothing of it and nothing of the bulk class.
    pub(super) async fn lay_out_side(
        portion: &Arc<Self>,
        side: PortionSide,
        generation: &ReordererGeneration,
        revision: u64,
        executor: &Executor,
    ) -> SnapshotResult<LaidOutSide> {
        let layout = SideLayout::of(generation, revision);
        let bytes = portion.side_bytes(side, &layout.schemas).await?;
        let charge = executor
            .reserve(MemoryClass::StateRead, bytes)
            .await
            .change_context(ReordererSnapshotError::Admission)?;
        let portion = Arc::clone(portion);
        executor
            .run(
                CpuForm::BySize(CpuSemaphore::DataPath),
                charge,
                move |charge, cancellation| {
                    Ok(LaidOutSide {
                        generation: portion.side(side, &layout, cancellation)?,
                        charge,
                    })
                },
            )
            .await
            .change_context(ReordererSnapshotError::Execution)?
    }

    /// What laying one side of this portion out holds: its list of row views and, for the order,
    /// its columns.
    async fn side_bytes(&self, side: PortionSide, schemas: &HeldRowSchemas) -> SnapshotResult<u64> {
        let too_large = || Report::new(ReordererSnapshotError::Admission);
        let view_bytes: u64 = Self::SIDE_VIEW_BYTES.arch_into();
        let views = self
            .row_count()
            .checked_mul(view_bytes)
            .ok_or_else(too_large)?;
        match side {
            PortionSide::Rows => Ok(views),
            PortionSide::Order => {
                let columns = self.order_column_bytes(schemas).await?;
                columns.checked_add(views).ok_or_else(too_large)
            }
        }
    }

    /// The order columns at the exact sizes their parts take, and the list that flattens nested key
    /// values.
    ///
    /// The parts are counted on the calling task in cooperative units.
    async fn order_column_bytes(&self, schemas: &HeldRowSchemas) -> SnapshotResult<u64> {
        let too_large = || Report::new(ReordererSnapshotError::Admission);
        let rows: u64 = self.rows.arch_into();
        let key = schemas.key_fields();
        let mut units = CooperativeUnits::new();
        // Both columns ahead of the key hold one fixed-width value a row.
        let mut counts = vec![(rows, 0_u64); ORDER_COLUMNS_BEFORE_KEY];
        let mut child_slots = 0_u64;
        for (column, field) in key.iter().enumerate() {
            nervix_primitives::task::consume_budget().await;
            let first = counts.len();
            let end = first
                .checked_add(column_depth(field.data_type()))
                .ok_or_else(too_large)?;
            counts.resize(end, (0, 0));
            for run in &self.runs {
                for order in run.order() {
                    units.item().await;
                    if order.key.len() != key.len() {
                        return Err(ReordererSnapshotIssue::OrderShape.report());
                    }
                    count_key_part(&mut counts[first..], field.data_type(), &order.key[column])
                        .ok_or_else(|| ReordererSnapshotIssue::OrderShape.report())?;
                }
            }
            for &(elements, _) in counts.iter().skip(first).skip(1) {
                child_slots = child_slots.checked_add(elements).ok_or_else(too_large)?;
            }
        }
        let layout = RowsLayout::for_counted_columns(&schemas.order, rows, &counts)
            .change_context(ReordererSnapshotError::Admission)?;
        let columns = layout.direct_projection_bytes().ok_or_else(too_large)?;
        let flattened: u64 = size_of::<&ReorderKeyPart>().arch_into();
        let flattened = child_slots.checked_mul(flattened).ok_or_else(too_large)?;
        columns.checked_add(flattened).ok_or_else(too_large)
    }

    /// One side of this portion, a row view for each of its rows in the order they arrived.
    fn side(
        &self,
        side: PortionSide,
        layout: &SideLayout,
        cancellation: &Cancellation,
    ) -> SnapshotResult<MaterializedGeneration> {
        let (schema, order_columns) = match side {
            PortionSide::Rows => (layout.schemas.rows(), None),
            PortionSide::Order => {
                let columns = Arc::new(self.order_columns(&layout.schemas)?);
                (StdArc::clone(&layout.schemas.order), Some(columns))
            }
        };
        let encode = ReordererSnapshotError::Encode {
            section: side.section(),
        };
        let mut records = Vec::with_capacity(self.rows);
        for run in &self.runs {
            cancellation
                .check()
                .change_context(ReordererSnapshotError::Execution)?;
            for row in run.rows.clone() {
                let watermarks = run
                    .batch
                    .metadata
                    .row(row)
                    .ok_or_else(|| ReordererSnapshotIssue::OrderShape.report())?;
                let row = match &order_columns {
                    Some(columns) => {
                        RuntimeRow::new(Arc::clone(columns), records.len(), watermarks)
                    }
                    None => RuntimeRow::new(Arc::clone(&run.batch.batch), row, watermarks),
                }
                .change_context(encode)?;
                records.push(MaterializedGenerationRecord {
                    branch: None,
                    row,
                    standing: Default::default(),
                    _identity: None,
                });
            }
        }
        Ok(MaterializedGeneration::new(
            layout.revision,
            0,
            layout.incarnation,
            schema,
            records,
        ))
    }

    /// The arrival sequence, the received time and every key field of the portion's rows.
    fn order_columns(&self, schemas: &HeldRowSchemas) -> SnapshotResult<RuntimeRecordBatch> {
        let encode = ReordererSnapshotError::Encode {
            section: ReordererSnapshotSection::Order,
        };
        let mut sequences = UInt64Builder::with_capacity(self.rows);
        let mut received = TimestampNanosecondBuilder::with_capacity(self.rows)
            .with_data_type(ParseAsType::Datetime.arrow_data_type());
        for run in &self.runs {
            let received_at = run.batch.received_at.unix_nanos();
            for order in run.order() {
                sequences.append_value(order.arrival_sequence);
                received.append_value(received_at);
            }
        }
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(schemas.order.fields().len());
        columns.push(StdArc::new(sequences.finish()));
        columns.push(StdArc::new(received.finish()));
        for (column, field) in schemas.key_fields().iter().enumerate() {
            let parts = self
                .runs
                .iter()
                .flat_map(|run| run.order().iter().map(move |order| &order.key[column]));
            let typed =
                named_key_column(field.data_type(), parts, self.rows).change_context(encode)?;
            columns.push(typed);
        }
        let batch =
            RecordBatch::try_new(StdArc::clone(&schemas.order), columns).change_context(encode)?;
        RuntimeRecordBatch::from_record_batch(StdArc::clone(&schemas.order), batch)
            .change_context(encode)
    }
}
