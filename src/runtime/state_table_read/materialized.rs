//! The records of a materialized relay as a state table.
//!
//! Layer: data plane.
//! - **Owns.** Where a unit's records are found, installed or stored, and the columns they give a
//!   page.
//! - **Depends on.** The relay's published state, the stored copy of one unit's state, and the
//!   page driver.
//! - **Must not know.** How records come into the state, conditions, or how a page travels.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the boundary declared above")
)]

#[cfg(test)]
mod tests;

use error_stack::{Report, ResultExt as _};
use nervix_execution::{Cancellation, CpuForm, CpuSemaphore, Executor, Reservation};
use nervix_models::{ModelKind, RelayName, Timestamp};
use nervix_primitives::sync::Arc;
use nervix_vm::TypedArray;

use super::{
    OnlyRow, Opened, PageColumns, PageKey, ReadProgress, ReadResult, RowCharge, RowStep,
    StateTablePage, StateTableRead, StateTableSource, StepLimits, TableBranches,
    keys::StoredBranches, read_page,
};
use crate::{
    runtime::{
        Runtime, RuntimeStateKind,
        materialized_snapshot::RestoredMaterializedSnapshot,
        materialized_state::MaterializedRelayStateRead,
        processor_state_inspection::{
            ProcessorStatePageError, held_row_bytes, map_processor_filter_error,
            memory as page_memory, payload_columns, timestamp_column,
        },
        state_replication::routing::MaterializedRelayPublication,
        state_table_filter::materialized_record_column,
    },
    runtime_schema::RuntimeRow,
};

/// The records one unit of a materialized relay keeps, one for each branch.
struct RelayRecords {
    records: UnitRecords,
    /// How many columns the relay's own schema has. The table adds two of its own.
    payload_columns: usize,
}

enum UnitRecords {
    /// The state installed for the whole unit. The page reads all of its branches from the state it
    /// began with, so a unit that moves away in the middle hides none of them.
    Unit(MaterializedRelayStateRead),
    /// The states installed for single branches of a graph that no scheduler has placed.
    Branches(MaterializedRelayPublication),
    Stored(StoredRecords),
}

/// The copy of a unit's records this node has stored, opened for one page.
struct StoredRecords {
    snapshot: Option<RestoredMaterializedSnapshot>,
    /// The place of each branch's record. The page's branches come from the same list.
    branches: Arc<StoredBranches>,
    _memory: Reservation,
}

impl Runtime {
    pub(super) async fn read_relay_records(
        &self,
        executor: &Executor,
        read: &StateTableRead<'_>,
        relay: &RelayName,
        branches: &TableBranches,
        progress: &ReadProgress,
    ) -> ReadResult<StateTablePage> {
        let routing = self
            .domain_routing(read.domain)
            .ok_or_else(|| Report::new(ProcessorStatePageError::Unavailable))?
            .load_full();
        let spec = routing
            .materialized_stream_specs
            .get(relay)
            .ok_or_else(|| Report::new(ProcessorStatePageError::Unavailable))?;
        let payload_columns = spec.schema.fields().len();
        let installed = routing
            .materialized_stream_reads
            .get(relay)
            .and_then(|reads| reads.of_unit(read.unit));
        if let Some(installed) = installed
            && installed.holds_state()
        {
            let records = match installed.unit_state() {
                Some(state) => UnitRecords::Unit(state),
                None => UnitRecords::Branches(installed.clone()),
            };
            let source = RelayRecords {
                records,
                payload_columns,
            };
            let branches = branches.published(self, read, &read.table.entity())?;
            return read_page(executor, source, branches, read, progress).await;
        }
        // The copy a running domain's node stored can be from before the unit was here last. Only a
        // domain that runs nothing is read from it.
        if !branches.stopped {
            return Err(Report::new(ProcessorStatePageError::Unrestored));
        }
        let stored = self
            .open_stored_records(executor, read, relay, branches)
            .await?;
        let branches = branches.stored(read, &stored.branches)?;
        let source = RelayRecords {
            records: UnitRecords::Stored(stored),
            payload_columns,
        };
        read_page(executor, source, branches, read, progress).await
    }

    /// Opens the records this node last stored for a unit of a stopped domain.
    async fn open_stored_records(
        &self,
        executor: &Executor,
        read: &StateTableRead<'_>,
        relay: &RelayName,
        branches: &TableBranches,
    ) -> ReadResult<StoredRecords> {
        let placement = self
            .owner_state_placement_for_unit(
                read.domain,
                RuntimeStateKind::MaterializedRelay,
                ModelKind::Relay,
                relay,
                read.unit,
                None,
            )
            .change_context(ProcessorStatePageError::Unavailable)?;
        let snapshot = self
            .open_stored_materialized_snapshot(executor, None, &placement)
            .await
            .change_context(ProcessorStatePageError::Stored)?;
        let (order, snapshot) = match (branches.order(), snapshot) {
            (Some(order), Some(snapshot)) => (order.clone(), snapshot),
            (_, snapshot) => {
                return Ok(StoredRecords {
                    snapshot,
                    branches: Arc::new(StoredBranches::unordered()),
                    _memory: executor.charge_nothing(nervix_execution::DataKind::Completion),
                });
            }
        };
        let rows = snapshot.records.len();
        let memory = executor
            .reserve(
                nervix_execution::DataKind::Completion,
                StoredBranches::slot_bytes(rows)?.max(1),
            )
            .await
            .change_context(ProcessorStatePageError::Admission)?;
        // Ordering millions of branches takes seconds, which no async worker may spend on it.
        executor
            .run(
                CpuForm::for_items(rows, CpuSemaphore::Control),
                memory,
                move |mut memory, cancellation| {
                    let keys = snapshot.records.iter().map(|record| record.branch.as_ref());
                    let ordered = StoredBranches::of(&order, keys, &mut memory, cancellation)?;
                    Ok::<_, Report<ProcessorStatePageError>>(StoredRecords {
                        snapshot: Some(snapshot),
                        branches: Arc::new(ordered),
                        _memory: memory,
                    })
                },
            )
            .await
            .change_context(ProcessorStatePageError::Admission)?
    }
}

impl StoredRecords {
    fn record(&self, key: &PageKey) -> Option<RuntimeRow> {
        let records = &self.snapshot.as_ref()?.records;
        let record = match key {
            PageKey::Unparametrized => records.iter().find(|record| record.branch.is_none())?,
            PageKey::Branch(branch) => &records[self.branches.row(&branch.sort_key)?],
        };
        Some(record.row.clone())
    }
}

impl StateTableSource for RelayRecords {
    type Branch = RuntimeRow;
    type Position = OnlyRow;
    type Row = RuntimeRow;

    const OPENS_FREELY: bool = true;

    async fn open(
        &mut self,
        _executor: &Executor,
        key: &PageKey,
        _limits: StepLimits<'_>,
    ) -> ReadResult<Opened<RuntimeRow>> {
        let record = match &self.records {
            UnitRecords::Unit(state) => state.record(&key.state_key()).map(|record| record.row),
            UnitRecords::Branches(states) => {
                states.record(&key.state_key()).map(|record| record.row)
            }
            UnitRecords::Stored(stored) => stored.record(key),
        };
        Ok(match record {
            Some(row) => Opened::Held(row),
            None => Opened::Absent,
        })
    }

    fn rows<'a>(
        &'a self,
        record: &'a RuntimeRow,
        _after: Option<OnlyRow>,
    ) -> impl Iterator<Item = ReadResult<RowStep<OnlyRow, RuntimeRow>>> + Send + 'a {
        std::iter::once(Ok(RowStep::Row {
            position: OnlyRow,
            row: record.clone(),
        }))
    }

    fn bytes(&self, row: &RuntimeRow) -> ReadResult<u64> {
        Ok(held_row_bytes(row))
    }

    fn charge(&self, row: &RuntimeRow, bytes: u64, first: bool) -> ReadResult<RowCharge> {
        let watermarks = page_memory::slots::<i64>(2)?;
        let appended = page_memory::fixed_columns(watermarks, 2, first)?;
        Ok(RowCharge {
            columns: page_memory::add(page_memory::payload_row(row, first)?, appended)?,
            body: page_memory::add(bytes, watermarks)?,
        })
    }

    fn state_column<'a>(
        &'a self,
        index: usize,
        rows: impl ExactSizeIterator<Item = &'a RuntimeRow> + Clone,
    ) -> ReadResult<TypedArray> {
        let rows = rows.collect::<Vec<_>>();
        materialized_record_column(self.payload_columns, index, &rows)
            .map_err(map_processor_filter_error)
    }

    fn columns(
        self,
        rows: Vec<RuntimeRow>,
        cancellation: &Cancellation,
    ) -> ReadResult<PageColumns> {
        cancellation
            .check()
            .change_context(ProcessorStatePageError::Admission)?;
        let mut columns = payload_columns(rows.iter())?;
        columns.push(timestamp_column(rows.iter().map(low_watermark)));
        columns.push(timestamp_column(rows.iter().map(high_watermark)));
        Ok(columns.into())
    }
}

fn low_watermark(row: &RuntimeRow) -> Timestamp {
    row.metadata().ingested_at_low_watermark()
}

fn high_watermark(row: &RuntimeRow) -> Timestamp {
    row.metadata().ingested_at_high_watermark()
}
