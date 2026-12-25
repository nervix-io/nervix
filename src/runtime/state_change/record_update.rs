//! The records a statement's `SET` list makes of the ones a page selected.
//!
//! Layer: data plane.
//! - **Owns.** Choosing how many records one evaluation of the list takes, dividing a chunk that
//!   cannot be computed as a whole down to one record, and building each record's new row: it keeps
//!   the metadata and the columns the list does not name, and its new values count in the node's
//!   total.
//! - **Depends on.** The compiled list, the executor's admission and held memory, and the Arrow
//!   view of a stored record.
//! - **Must not know.** How the records were selected, which task stores the new ones, or who asked.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use error_stack::ResultExt as _;
use nervix_execution::{COOPERATIVE_UNIT_BYTES, Executor};
use nervix_models::Timestamp;
use tracing::debug;

use super::{
    judge::{ChunkRefusal, ExecutorClosed},
    records::FoundRecord,
};
use crate::{
    runtime::{
        RuntimeRow,
        state_row_update::{CompiledStateRowUpdate, ReadColumns, StateRowUpdateError},
        state_table_filter::{
            STATE_TABLE_FILTER_CHUNK_ROWS, project_branch_columns, project_record_columns,
        },
    },
    runtime_schema::{ArrowBackings, HeldArrowPool, RowsLayout},
};

/// What a statement's `SET` list does to a relay's records, compiled for one unit.
#[derive(Debug)]
pub(crate) struct RecordUpdate {
    pub(crate) assignments: CompiledStateRowUpdate,
    /// The domain's time the list is computed at.
    pub(crate) now: Timestamp,
}

impl RecordUpdate {
    /// Computes the new rows of the first of `records`, which are not empty: of as many as one
    /// evaluation takes, and of one at least. A record the list could not compute every value of
    /// has none. `fields` is the number of fields the relay's record has.
    ///
    /// Some failures are of a chunk and not of a record in it, as when its records' values are too
    /// large together. A chunk that fails is therefore divided until it is one record, and only a
    /// record that fails alone counts as failed.
    pub(super) async fn compute_first(
        &self,
        executor: &Executor,
        fields: usize,
        records: &[FoundRecord],
    ) -> Result<Vec<Option<RuntimeRow>>, ExecutorClosed> {
        let mut chunk = records.len().min(STATE_TABLE_FILTER_CHUNK_ROWS);
        loop {
            nervix_primitives::task::consume_budget().await;
            let computed = match self.gathered_together(fields, &records[..chunk]) {
                Ok(together) => {
                    chunk = together;
                    self.compute(executor, fields, &records[..chunk]).await
                }
                Err(error) => Err(error),
            };
            let error = match computed {
                Ok(rows) => return Ok(rows),
                Err(error) => error,
            };
            if let ChunkRefusal::Closed = ChunkRefusal::of(&error) {
                return Err(ExecutorClosed);
            }
            debug!(
                records = chunk,
                error = %format_args!("{error:#}"),
                "a state change could not compute its SET list over a chunk of records"
            );
            if chunk <= 1 {
                return Ok(vec![None]);
            }
            chunk /= 2;
        }
    }

    /// How many of the first of `records` one evaluation takes: as many as gather at most one
    /// cooperative unit of bytes in the record fields the list reads, and one at least. One record
    /// alone is read where it is stored, so none is too large to gather.
    fn gathered_together(
        &self,
        fields: usize,
        records: &[FoundRecord],
    ) -> error_stack::Result<usize, StateRowUpdateError> {
        let Some(first) = records.first() else {
            return Ok(0);
        };
        // The derived columns behind the record's fields hold a few bytes for each record.
        let read = self.assignments.state_columns();
        let read = &read[..read.partition_point(|column| *column < fields)];
        let schema = first
            .record
            .row()
            .batch()
            .schema()
            .project(read)
            .change_context(StateRowUpdateError::Projection)?;
        let mut layout =
            RowsLayout::new(&schema).change_context(StateRowUpdateError::Projection)?;
        for (before, found) in records.iter().enumerate() {
            layout
                .add_columns(found.record.row(), read.iter().copied())
                .change_context(StateRowUpdateError::Projection)?;
            let gathered = layout.projected_buffers();
            if before > 0 && gathered.is_none_or(|bytes| bytes > COOPERATIVE_UNIT_BYTES) {
                return Ok(before);
            }
        }
        Ok(records.len())
    }

    async fn compute(
        &self,
        executor: &Executor,
        fields: usize,
        records: &[FoundRecord],
    ) -> error_stack::Result<Vec<Option<RuntimeRow>>, StateRowUpdateError> {
        let rows = records
            .iter()
            .map(|found| found.record.row())
            .collect::<Vec<_>>();
        let branches = records.iter().map(|found| found.record.branch().as_ref());
        let read = ReadColumns {
            state: project_record_columns(self.assignments.state_columns(), fields, &rows)
                .change_context(StateRowUpdateError::Projection)?,
            branch: project_branch_columns(self.assignments.branch_fields(), branches, rows.len())
                .change_context(StateRowUpdateError::Projection)?,
        };
        let computed = self
            .assignments
            .compute(executor, read, rows.len(), self.now)
            .await?;
        let stored = rows.into_iter().cloned().collect::<Vec<_>>();
        let pool = HeldArrowPool::of(executor);
        computed
            .into_rows(executor, move |row, values| {
                let mut backings = ArrowBackings::default();
                for value in &values {
                    backings.include_column(&value.values);
                }
                backings.claim(&pool);
                stored[row].with_columns(values)
            })
            .await
    }
}

#[cfg(test)]
#[path = "record_update_tests.rs"]
mod tests;
