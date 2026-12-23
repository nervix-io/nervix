//! A unit's page written as the Row frames of a reply.
//!
//! Layer: control plane.
//! - **Owns.** Writing a page's rows as Row frames for as long as a byte bound allows, and checking
//!   that the page goes on in key order from where it was asked to.
//! - **Depends on.** The page a unit answered with, the order of its branch keys, the rank of its
//!   copies, and the wire's Row encoding.
//! - **Must not know.** How the page was fetched, which other units hold its branches, or how much
//!   of the reply is taken.

#![cfg_attr(
    nervix_lint,
    nervix::layer(control_plane, reason = "owns the boundary declared above")
)]

use arrow_array::RecordBatch;
use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_wire::{
    RowParametrization, RowSchema, SessionLimits, StateRowFrame, StateRowsEncoder,
};
use nervix_execution::Cancellation;
use nervix_models::{
    BranchKeyPosition, PartitionEpochNumber, StateTableBranchPosition, StateTableBranchRows,
    StateTableReach,
};

use super::{
    lanes::{CopyOrigin, CopyRank, LaneSource, TablePartitions},
    merge::{FramedBranch, FramedPage},
    plan::TableQuery,
};
use crate::{
    application::observation::state_table_plan::partition_number_of_unit,
    client_row::{ArrowRowBatch, write_runtime_value},
    runtime::{
        BranchKey, BranchKeyOrder,
        state_table_read::{StateTablePage, StateTableRun},
    },
};

/// How the rows of a table are written: the branch key in front, then the columns a unit keeps.
pub(super) struct FrameLayout {
    /// The columns of a unit's page, in their order.
    columns: RowSchema,
    key: Option<KeyLayout>,
    partitions: TablePartitions,
    limits: SessionLimits,
}

/// How the branch key of a row is written, and the order the keys stand in.
struct KeyLayout {
    parametrization: RowParametrization,
    order: BranchKeyOrder,
}

/// Where a page was asked to go on, and how far.
pub(super) struct PageBounds {
    pub(super) after: Option<StateTableBranchPosition>,
    pub(super) until: Option<BranchKeyPosition>,
    /// The most bytes its Row frames take together.
    pub(super) bytes: usize,
}

/// A page whose rows are Row frames, and how many bytes they take.
pub(super) struct WrittenPage {
    pub(super) page: FramedPage,
    pub(super) bytes: usize,
}

/// Why a page of a unit cannot be a part of a reply.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(super) enum PageWriteError {
    #[error("the page's first row takes more bytes than its reply has left")]
    TooLarge,
    #[error("a row takes more bytes than one Row frame can")]
    Row,
    #[error("the page does not go on in key order from where it was asked to")]
    Order,
    #[error("a branch key of the page does not follow the table's key schema")]
    Key,
    #[error("the page's rows do not follow the table's columns")]
    Columns,
    #[error("writing the page was cancelled")]
    Cancelled,
}

type WriteResult<T> = error_stack::Result<T, PageWriteError>;

impl FrameLayout {
    pub(super) fn of(query: &TableQuery, limits: SessionLimits) -> Self {
        let key = query
            .parametrization
            .as_ref()
            .map(|parametrization| KeyLayout {
                order: BranchKeyOrder::of(parametrization.fields()),
                parametrization: parametrization.clone(),
            });
        Self {
            columns: RowSchema {
                fields: query.columns.fields(),
                parametrization: None,
            },
            key,
            partitions: query.partitions,
            limits,
        }
    }

    /// Writes the rows of `page`, which `source` answered within `bounds` and which examined its
    /// unit as far as `reached`, until the next one does not fit any more.
    ///
    /// A page is written up to the last row that fits, and has come that far. One whose first row
    /// does not fit has come no further than where it was asked to go on.
    pub(super) fn written(
        &self,
        page: StateTablePage,
        reached: StateTableReach,
        source: LaneSource,
        bounds: &PageBounds,
        cancellation: &Cancellation,
    ) -> WriteResult<WrittenPage> {
        let StateTablePage {
            runs,
            positions,
            reached: _,
            batches,
            // The rows are held until each of them is a frame.
            memory: _memory,
        } = page;
        let partition = partition_number_of_unit(source.unit);
        let mut rows = PageRows::new(&self.columns, &batches)?;
        let mut branches: Vec<FramedBranch> = Vec::with_capacity(runs.len());
        let mut row = 0_usize;
        let mut left = bounds.bytes;
        for StateTableRun {
            branch,
            rows: count,
        } in runs
        {
            let key = self.position(branch.as_ref())?;
            if !follows(branches.last(), &key, bounds) {
                return Err(Report::new(PageWriteError::Order));
            }
            let mut written = FramedBranch {
                rank: self.rank(source, branch.as_ref()),
                key,
                first_row: row,
                frames: Vec::with_capacity(count),
            };
            for _ in 0..count {
                cancellation
                    .check()
                    .change_context(PageWriteError::Cancelled)?;
                let (columns, index) = rows
                    .next()
                    .ok_or_else(|| Report::new(PageWriteError::Columns))?;
                let frame = self.frame(branch.as_ref(), partition, columns, index)?;
                let Some(remaining) = left.checked_sub(frame.bytes().len()) else {
                    let Some(end) = written_up_to(&branches, &written, &positions) else {
                        return Err(Report::new(PageWriteError::TooLarge));
                    };
                    if !written.frames.is_empty() {
                        branches.push(written);
                    }
                    return Ok(WrittenPage {
                        page: FramedPage {
                            branches,
                            positions,
                            reached: StateTableReach::Branch(end),
                        },
                        bytes: spent(bounds.bytes, left),
                    });
                };
                left = remaining;
                written.frames.push(frame);
                row = row
                    .checked_add(1)
                    .assured("a page's rows are counted by addressable batches");
            }
            branches.push(written);
        }
        if rows.next().is_some() {
            return Err(Report::new(PageWriteError::Columns));
        }
        if let (Some(last), StateTableReach::Branch(end)) = (branches.last(), &reached)
            && last.key > end.branch
        {
            return Err(Report::new(PageWriteError::Order));
        }
        Ok(WrittenPage {
            page: FramedPage {
                branches,
                positions,
                reached,
            },
            bytes: spent(bounds.bytes, left),
        })
    }

    /// Where `branch` stands among the table's keys. A key has a place exactly when it follows the
    /// key schema of a parametrized table.
    fn position(&self, branch: Option<&BranchKey>) -> WriteResult<Option<BranchKeyPosition>> {
        match (&self.key, branch) {
            (None, None) => Ok(None),
            (Some(key), Some(branch)) => match key.order.position(branch) {
                Some(position) => Ok(Some(position)),
                None => Err(Report::new(PageWriteError::Key)),
            },
            (None, Some(_)) | (Some(_), None) => Err(Report::new(PageWriteError::Key)),
        }
    }

    /// How much the copy of `branch` counts that `source` answered with.
    fn rank(&self, source: LaneSource, branch: Option<&BranchKey>) -> CopyRank {
        let origin = match branch {
            Some(branch) => match branch.inherited_origin() {
                Some(origin) => CopyOrigin {
                    epoch: origin.epoch,
                    seed: origin.partition.seed(),
                },
                None => CopyOrigin {
                    epoch: PartitionEpochNumber::FIRST,
                    seed: branch.partition_seed(),
                },
            },
            // Unparametrized state has one copy, which nothing is compared with.
            None => {
                return CopyRank::Claimed { unit: source.unit };
            }
        };
        source.rank(self.partitions, origin)
    }

    /// One row as a Row frame of its own.
    fn frame(
        &self,
        branch: Option<&BranchKey>,
        partition: u32,
        columns: &ArrowRowBatch<'_>,
        index: usize,
    ) -> WriteResult<StateRowFrame> {
        let mut encoder = StateRowsEncoder::unparametrized(&self.limits);
        encoder
            .push_row(|writer| {
                if let (Some(key), Some(branch)) = (&self.key, branch) {
                    writer.push_u32(partition)?;
                    for field in key.parametrization.fields() {
                        if field.sensitive {
                            writer.push_redacted()?;
                        } else {
                            let value = branch
                                .field_value(field.name.as_str())
                                .verified("a key with a place in the order has every field");
                            write_runtime_value(value, writer)?;
                        }
                    }
                }
                columns.write_row(index, writer)
            })
            .change_context(PageWriteError::Row)?;
        encoder
            .finish(&self.limits)
            .change_context(PageWriteError::Row)
    }
}

/// What of `bytes` is taken when `left` are left.
fn spent(bytes: usize, left: usize) -> usize {
    bytes
        .checked_sub(left)
        .verified("a page takes its frames out of the bytes it began with")
}

/// Whether `key` is where a page within `bounds` can go on after its branch `last`.
fn follows(
    last: Option<&FramedBranch>,
    key: &Option<BranchKeyPosition>,
    bounds: &PageBounds,
) -> bool {
    if let Some(last) = last {
        if *key <= last.key {
            return false;
        }
    } else if let Some(after) = &bounds.after {
        let goes_on = match after.rows {
            StateTableBranchRows::All => *key > after.branch,
            StateTableBranchRows::Through(_) => *key >= after.branch,
        };
        if !goes_on {
            return false;
        }
    }
    match (&bounds.until, key) {
        (Some(until), Some(key)) => key <= until,
        (Some(_), None) => false,
        (None, _) => true,
    }
}

/// How far a page has come that ends within or before the branch `current`, or nothing when it has
/// not come past anything.
fn written_up_to(
    before: &[FramedBranch],
    current: &FramedBranch,
    positions: &nervix_models::StateTableRowPositions,
) -> Option<StateTableBranchPosition> {
    let Some(last) = current.frames.len().checked_sub(1) else {
        let last = before.last()?;
        return Some(StateTableBranchPosition {
            branch: last.key.clone(),
            rows: StateTableBranchRows::All,
        });
    };
    let row = current
        .first_row
        .checked_add(last)
        .assured("a page's rows are counted by addressable batches");
    Some(StateTableBranchPosition {
        branch: current.key.clone(),
        rows: positions.through(row)?,
    })
}

/// The rows of a page in Row presentation, in the batches they arrived in.
struct PageRows<'a> {
    batches: Vec<PageBatch<'a>>,
    /// The batch that holds the next row, and the row's number in it.
    batch: usize,
    row: usize,
}

struct PageBatch<'a> {
    columns: ArrowRowBatch<'a>,
    rows: usize,
}

impl<'a> PageRows<'a> {
    fn new(schema: &'a RowSchema, batches: &'a [RecordBatch]) -> WriteResult<Self> {
        let mut presented = Vec::with_capacity(batches.len());
        for batch in batches {
            presented.push(PageBatch {
                columns: ArrowRowBatch::new(schema, batch)
                    .change_context(PageWriteError::Columns)?,
                rows: batch.num_rows(),
            });
        }
        Ok(Self {
            batches: presented,
            batch: 0,
            row: 0,
        })
    }

    /// The next row, as the columns of its batch and its number there.
    fn next(&mut self) -> Option<(&ArrowRowBatch<'a>, usize)> {
        while self.row >= self.batches.get(self.batch)?.rows {
            self.batch = self
                .batch
                .checked_add(1)
                .assured("a page has fewer batches than its address space has bytes");
            self.row = 0;
        }
        let row = self.row;
        self.row = self
            .row
            .checked_add(1)
            .assured("a page's rows are counted by addressable batches");
        let batch = self.batches.get(self.batch)?;
        Some((&batch.columns, row))
    }
}
