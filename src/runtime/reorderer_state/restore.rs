//! Opening a stored reorderer copy again as the rows its branch held.
//!
//! Layer: data plane.
//! - **Owns.** The validation of a copy's rows against its header and route table, the batches and
//!   orders the rows become again, and the memory both keep.
//! - **Depends on.** The copy's frame, sealed Arrow containers, typed key columns and the bounded
//!   executor.
//! - **Must not know.** Which branch lifetime continues from the rows, acknowledgements, or when a
//!   route releases them.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "opens stored held rows")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "one stored copy is opened as a branch's state is installed"
    )
)]

use std::collections::BTreeSet;

use arrow_array::{
    TimestampNanosecondArray, UInt64Array,
    cast::AsArray as _,
    types::{TimestampNanosecondType, UInt64Type},
};
use nervix_execution::{CooperativeUnits, HeldLine, MemoryClass};

use super::{
    frame::{CopiedBranch, CopiedRoute, CopyFrame},
    *,
};
use crate::{
    runtime::{
        HeldRowsJournal, ReorderKeyPart, ReordererOrdering, ReordererRowOrder, VmTypedArray,
        materialized_snapshot::{
            ContainerOpening, RestoredMaterializedRecord, RestoredMaterializedSnapshot,
            RestoredRows,
        },
        processor_key_columns::named_key_part,
        record_metadata::RecordMetadataColumns,
        state_memory,
    },
    runtime_schema::{ArrowBackings, HeldArrowPool, RuntimeRecordBatch, RuntimeRecordMetadata},
};

/// What the branch held that published the copy `payload` at `revision`, or nothing when the copy
/// is the empty one a branch leaves as it ends.
///
/// The rows of both containers are admitted to the state-read class as one share, which the opening
/// waits for while it holds nothing of the class. The share is given back once the rows are the
/// generation's own, whose storage counts as the state of its node.
pub(super) async fn open(
    payload: &[u8],
    revision: u64,
    schemas: &Arc<HeldRowSchemas>,
    executor: &Executor,
) -> SnapshotResult<Option<ReordererGeneration>> {
    let frame = CopyFrame::read(payload, executor)?;
    if frame.revision != revision {
        return Err(ReordererSnapshotIssue::Revision.report());
    }
    let Some(branch) = frame.branch else {
        return Ok(None);
    };
    let routes = branch.routes(payload)?;
    let containers = CopiedContainers::open(payload, revision, &branch, schemas, executor).await?;
    let mut held = HeldBatches::new(&routes, branch.row_count, state_memory::line(executor));
    let mut order_columns: Option<OrderColumns> = None;
    let mut next = NextArrival {
        least: 0,
        end: branch.next_arrival_sequence,
    };
    let mut units = CooperativeUnits::new();
    let CopiedContainers {
        mut rows,
        mut order,
    } = containers;
    for (row, order) in rows.records.drain(..).zip(order.records.drain(..)) {
        units.item().await;
        if row.branch.is_some() || order.branch.is_some() {
            return Err(ReordererSnapshotIssue::RowBranch.report());
        }
        let columns = match order_columns.take() {
            Some(columns) if Arc::ptr_eq(&columns.section, order.row.batch()) => columns,
            _ => OrderColumns::of(order.row.batch())?,
        };
        let place = columns.place(order.row.row_index());
        order_columns = Some(columns);
        next.take(place.order.arrival_sequence)?;
        held.push(row, place)?;
    }
    let restored = held.finish(executor)?;
    Ok(Some(ReordererGeneration {
        incarnation: branch.incarnation,
        next_arrival_sequence: branch.next_arrival_sequence,
        batches: restored.batches,
        routes: restored.routes,
        schemas: Arc::clone(schemas),
    }))
}

/// The two containers of a copy, opened and row-aligned.
struct CopiedContainers {
    rows: RestoredMaterializedSnapshot,
    order: RestoredMaterializedSnapshot,
}

impl CopiedContainers {
    async fn open(
        payload: &[u8],
        revision: u64,
        branch: &CopiedBranch,
        schemas: &HeldRowSchemas,
        executor: &Executor,
    ) -> SnapshotResult<Self> {
        let decode = |section| ReordererSnapshotError::Decode { section };
        let rows = &payload[branch.rows.clone()];
        let order = &payload[branch.order.clone()];
        let rows_schema = schemas.rows();
        let rows_opening =
            ContainerOpening::of_container(executor, &rows_schema, rows, RestoredRows::Window)
                .change_context(decode(ReordererSnapshotSection::Rows))?;
        let order_opening =
            ContainerOpening::of_container(executor, &schemas.order, order, RestoredRows::Window)
                .change_context(decode(ReordererSnapshotSection::Order))?;
        let rows_kept = rows_opening
            .kept()
            .change_context(ReordererSnapshotError::Admission)?;
        let order_kept = order_opening
            .kept()
            .change_context(ReordererSnapshotError::Admission)?;
        let kept = rows_kept
            .checked_add(order_kept)
            .ok_or_else(|| Report::new(ReordererSnapshotError::Admission))?;
        let share = executor
            .reserve(MemoryClass::StateRead, kept)
            .await
            .change_context(ReordererSnapshotError::Admission)?;
        let (rows_share, order_share) = share
            .split(rows_kept)
            .change_context(ReordererSnapshotError::Admission)?;
        let rows = RestoredMaterializedSnapshot::open_window(
            executor,
            &rows_schema,
            rows,
            rows_opening,
            rows_share,
        )
        .await
        .change_context(decode(ReordererSnapshotSection::Rows))?;
        let order = RestoredMaterializedSnapshot::open_window(
            executor,
            &schemas.order,
            order,
            order_opening,
            order_share,
        )
        .await
        .change_context(decode(ReordererSnapshotSection::Order))?;
        for container in [&rows, &order] {
            if container.revision != revision || container.branch_generation != branch.incarnation {
                return Err(ReordererSnapshotIssue::Lifetime.report());
            }
            let records: u64 = container.records.len().arch_into();
            if records != branch.row_count {
                return Err(ReordererSnapshotIssue::RowCount.report());
            }
        }
        Ok(Self { rows, order })
    }
}

/// The arrival sequences the rest of a copy's rows may still name: later than every row before
/// them, and before the one the branch would have given next.
struct NextArrival {
    least: u64,
    end: u64,
}

impl NextArrival {
    fn take(&mut self, sequence: u64) -> SnapshotResult<()> {
        if sequence < self.least || sequence >= self.end {
            return Err(ReordererSnapshotIssue::ArrivalOrder.report());
        }
        self.least = sequence
            .checked_add(1)
            .verified("the sequence is below the branch's next one");
        Ok(())
    }
}

/// One restored row's place: when the branch took it in, and the order it was held in.
struct RestoredPlace {
    received_at: Timestamp,
    order: ReordererRowOrder,
}

/// The typed columns of one section of the order container.
struct OrderColumns {
    section: Arc<RuntimeRecordBatch>,
    sequences: UInt64Array,
    received: TimestampNanosecondArray,
    key: Vec<VmTypedArray>,
}

impl OrderColumns {
    fn of(section: &Arc<RuntimeRecordBatch>) -> SnapshotResult<Self> {
        let decode = ReordererSnapshotError::Decode {
            section: ReordererSnapshotSection::Order,
        };
        let columns = section.batch().columns();
        let Some(([sequences, received], key_columns)) =
            columns.split_first_chunk::<ORDER_COLUMNS_BEFORE_KEY>()
        else {
            return Err(Report::new(decode));
        };
        let sequences = sequences
            .as_primitive_opt::<UInt64Type>()
            .ok_or_else(|| Report::new(decode))?
            .clone();
        let received = received
            .as_primitive_opt::<TimestampNanosecondType>()
            .ok_or_else(|| Report::new(decode))?
            .clone();
        let mut key = Vec::with_capacity(key_columns.len());
        for column in key_columns {
            let typed =
                VmTypedArray::try_from_array_ref(StdArc::clone(column)).change_context(decode)?;
            key.push(typed);
        }
        Ok(Self {
            section: Arc::clone(section),
            sequences,
            received,
            key,
        })
    }

    fn place(&self, row: usize) -> RestoredPlace {
        let mut key: Vec<ReorderKeyPart> = Vec::with_capacity(self.key.len());
        for column in &self.key {
            key.push(named_key_part(column, row));
        }
        RestoredPlace {
            received_at: Timestamp::from_unix_nanos(self.received.value(row)),
            order: ReordererRowOrder {
                key,
                arrival_sequence: self.sequences.value(row),
            },
        }
    }
}

/// Restored rows gathered into held batches: consecutive rows of one restored section the branch
/// took in together, and held by the same routes.
struct HeldBatches<'a> {
    routes: &'a [CopiedRoute],
    line: HeldLine,
    /// The first row of every route that does not hold all of them.
    route_starts: BTreeSet<u64>,
    /// The first row of every batch finished or begun, in order.
    batch_starts: Vec<u64>,
    row_count: u64,
    next_row: u64,
    open: Option<OpenBatch>,
    journal: HeldRowsJournal<HeldReordererBatch>,
    sections: ArrowBackings,
    watermarks: Vec<RecordMetadataColumns>,
}

/// The batch the next restored row may still join.
struct OpenBatch {
    section: Arc<RuntimeRecordBatch>,
    first_row: usize,
    received_at: Timestamp,
    order: Vec<ReordererRowOrder>,
    watermarks: Vec<RuntimeRecordMetadata>,
}

struct RestoredBatches {
    batches: HeldRowsSnapshot<HeldReordererBatch>,
    routes: Vec<HeldRoute>,
}

impl<'a> HeldBatches<'a> {
    fn new(routes: &'a [CopiedRoute], row_count: u64, line: HeldLine) -> Self {
        let mut route_starts = BTreeSet::new();
        for route in routes {
            route_starts.insert(Self::first_row_of(route, row_count));
        }
        Self {
            routes,
            journal: HeldRowsJournal::counted(&line),
            line,
            route_starts,
            batch_starts: Vec::new(),
            row_count,
            next_row: 0,
            open: None,
            sections: ArrowBackings::default(),
            watermarks: Vec::new(),
        }
    }

    /// The first of the branch's rows `route` holds, which is past the last one for a route that
    /// holds none.
    fn first_row_of(route: &CopiedRoute, row_count: u64) -> u64 {
        row_count
            .checked_sub(route.rows)
            .verified("the route table was refused unless every route's rows are the branch's")
    }

    fn push(
        &mut self,
        row: RestoredMaterializedRecord,
        place: RestoredPlace,
    ) -> SnapshotResult<()> {
        let row = row.row;
        let joins = match &self.open {
            Some(open) => {
                !self.route_starts.contains(&self.next_row)
                    && open.received_at == place.received_at
                    && Arc::ptr_eq(&open.section, row.batch())
                    && row.row_index().checked_sub(open.first_row) == Some(open.order.len())
            }
            None => false,
        };
        if !joins {
            self.close()?;
            self.batch_starts.push(self.next_row);
        }
        self.next_row = self
            .next_row
            .checked_add(1)
            .assured("a copy's rows were counted in u64");
        let open = self.open.get_or_insert_with(|| OpenBatch {
            section: Arc::clone(row.batch()),
            first_row: row.row_index(),
            received_at: place.received_at,
            order: Vec::new(),
            watermarks: Vec::new(),
        });
        open.order.push(place.order);
        open.watermarks.push(row.metadata().clone());
        Ok(())
    }

    /// Hold the open batch, whose rows stay in the section they were decoded into.
    fn close(&mut self) -> SnapshotResult<()> {
        let Some(open) = self.open.take() else {
            return Ok(());
        };
        let mut order = open.order;
        order.shrink_to_fit();
        let batch = open
            .section
            .slice(open.first_row, order.len())
            .change_context(ReordererSnapshotError::Decode {
                section: ReordererSnapshotSection::Rows,
            })?;
        self.sections.include_batch(batch.batch());
        let metadata = RecordMetadataColumns::from_rows(open.watermarks);
        self.watermarks.push(metadata.clone());
        self.journal.hold(HeldReordererBatch {
            received_at: open.received_at,
            row_order: Arc::new(ReordererOrdering::new(order, Some(&self.line))),
            batch: Arc::new(batch),
            metadata,
        });
        Ok(())
    }

    /// The restored batches and routes, whose buffers count in the node's held memory from here.
    fn finish(mut self, executor: &Executor) -> SnapshotResult<RestoredBatches> {
        self.close()?;
        let pool = HeldArrowPool::of(executor);
        self.sections.claim(&pool);
        for watermarks in &self.watermarks {
            watermarks.claim(&pool);
        }
        let mut routes = Vec::with_capacity(self.routes.len());
        for route in self.routes {
            let first_row = Self::first_row_of(route, self.row_count);
            let earlier = self
                .batch_starts
                .partition_point(|start| *start < first_row);
            routes.push(HeldRoute {
                relay: route.relay.clone(),
                batches: self
                    .batch_starts
                    .len()
                    .checked_sub(earlier)
                    .assured("a partition point lies within its sequence"),
                rows: route.rows,
                flush_at: route.flush_at,
            });
        }
        Ok(RestoredBatches {
            batches: self.journal.snapshot(),
            routes,
        })
    }
}
