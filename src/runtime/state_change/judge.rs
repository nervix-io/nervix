//! Judging the rows of a page with a statement's condition.
//!
//! Layer: data plane.
//! - **Owns.** Numbering the rows of a page's branches, evaluating the condition over them in
//!   chunks that can hold rows of several branches, dividing a chunk that is too large to hold,
//!   telling the branches whose rows the condition decided from those it failed on, and telling a
//!   chunk that was not evaluated because the node stops from one that cannot be evaluated.
//! - **Depends on.** The compiled condition and the executor's admission.
//! - **Must not know.** What the rows are, how they are changed, or which task keeps them.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::{collections::BTreeMap, ops::Range};

use arch_into::ArchInto as _;
use arrow_buffer::{BooleanBuffer, BooleanBufferBuilder};
use error_stack::Report;
use meticulous::OptionExt as _;
use nervix_execution::{AdmissionError, ExecutionError, Executor, HeldBytes};
use nervix_models::{StateChangeFailure, Timestamp};
use nervix_primitives::sync::Arc;
use nervix_vm::TypedArray;

use crate::runtime::{
    BranchKey, state_memory,
    state_table_filter::{
        ChunkColumns, CompiledStateTableFilter, JudgedChunk, STATE_TABLE_FILTER_CHUNK_ROWS,
        StateTableFilterError,
    },
};

/// A statement's condition, compiled for one unit.
pub(crate) struct UnitCondition {
    pub(crate) filter: CompiledStateTableFilter,
    /// The number the condition reads as `partition`.
    pub(crate) partition: u32,
    /// The domain's time the condition reads as the current time.
    pub(crate) now: Timestamp,
}

/// The rows of several branches, numbered from zero, one branch after another.
pub(super) struct NumberedRows {
    /// For each branch, the number after its last row.
    ends: Vec<usize>,
}

/// Consecutive rows of one branch.
#[derive(Clone)]
pub(super) struct BranchRows {
    pub(super) branch: usize,
    /// The rows by their index within the branch.
    pub(super) rows: Range<usize>,
}

impl NumberedRows {
    /// Numbers the rows of branches that hold `counts` rows each.
    pub(super) fn of(counts: impl Iterator<Item = usize>) -> Self {
        let mut ends = Vec::new();
        let mut end = 0_usize;
        for count in counts {
            end = end
                .checked_add(count)
                .assured("the rows a node holds in memory fit the address space");
            ends.push(end);
        }
        Self { ends }
    }

    fn len(&self) -> usize {
        match self.ends.last() {
            Some(end) => *end,
            None => 0,
        }
    }

    fn start_of(&self, branch: usize) -> usize {
        match branch.checked_sub(1) {
            Some(previous) => self.ends[previous],
            None => 0,
        }
    }

    /// The branch that holds the row numbered `row`.
    fn branch_of(&self, row: usize) -> usize {
        self.ends.partition_point(|end| *end <= row)
    }

    /// The rows numbered `rows`, by branch. A branch without a row there is left out.
    pub(super) fn within(&self, rows: Range<usize>) -> impl Iterator<Item = BranchRows> + Clone {
        let first = self.branch_of(rows.start);
        self.ends[first..]
            .iter()
            .enumerate()
            .map_while(move |(offset, end)| {
                let branch = first + offset;
                let start = self.start_of(branch);
                if start >= rows.end {
                    return None;
                }
                Some(BranchRows {
                    branch,
                    rows: rows.start.max(start) - start..rows.end.min(*end) - start,
                })
            })
            .filter(|part| !part.rows.is_empty())
    }
}

/// The rows of a page a condition is evaluated on.
pub(super) trait RowsToJudge {
    fn numbered(&self) -> &NumberedRows;

    /// The key of the branch at `branch` in the numbering.
    fn key(&self, branch: usize) -> Option<&BranchKey>;

    /// The `state.` columns `filter` reads, of the rows numbered `rows`.
    fn state_columns(
        &self,
        filter: &CompiledStateTableFilter,
        rows: Range<usize>,
    ) -> error_stack::Result<Vec<TypedArray>, StateTableFilterError>;
}

/// What a condition decided about the rows of a page.
pub(super) struct Judgement {
    /// One bit for each row, in the numbering.
    matched: BooleanBuffer,
    /// The branches it could not decide, with why.
    failed: BTreeMap<usize, StateChangeFailure>,
    /// The bitmap's bytes in the node's total.
    held: Arc<HeldBytes>,
}

/// What a condition decided about one branch.
pub(super) enum BranchVerdict {
    /// The rows it holds for, one bit for each row of the branch.
    Decided {
        matched: BooleanBuffer,
        held: Arc<HeldBytes>,
    },
    /// It could not be evaluated on every row of the branch.
    Failed(StateChangeFailure),
}

impl Judgement {
    /// What the condition decided about the branch at `branch` of the numbering it judged.
    pub(super) fn of_branch(&self, numbered: &NumberedRows, branch: usize) -> BranchVerdict {
        if let Some(failure) = self.failed.get(&branch) {
            return BranchVerdict::Failed(*failure);
        }
        let start = numbered.start_of(branch);
        let rows = numbered.ends[branch]
            .checked_sub(start)
            .assured("a branch's rows end no earlier than they start");
        BranchVerdict::Decided {
            matched: self.matched.slice(start, rows),
            held: self.held.clone(),
        }
    }
}

/// Why nothing was evaluated over a page's rows: the node's executor admits no more work, because
/// the node is stopping.
pub(super) struct ExecutorClosed;

impl UnitCondition {
    /// Whether one evaluation for each branch decides every one of its rows.
    pub(super) fn reads_only_the_branch(&self) -> bool {
        self.filter.is_branch_only_invariant()
    }

    /// Evaluates the condition over every row of `rows`.
    ///
    /// A row the condition fails on decides nothing about its branch, so the whole branch counts
    /// as failed. A chunk the memory class could never hold is divided until it fits, down to a
    /// single row.
    pub(super) async fn judge<R: RowsToJudge>(
        &self,
        executor: &Executor,
        rows: &R,
    ) -> Result<Judgement, ExecutorClosed> {
        let numbered = rows.numbered();
        let total = numbered.len();
        let mut matched = BooleanBufferBuilder::new(total);
        matched.append_n(total, false);
        let held = state_memory::line(executor).hold(matched.as_slice().len().arch_into());
        let mut failed = BTreeMap::new();
        let mut start = 0_usize;
        let mut chunk_rows = STATE_TABLE_FILTER_CHUNK_ROWS;
        while start < total {
            nervix_primitives::task::consume_budget().await;
            let chunk = start..total.min(start + chunk_rows);
            match self.judge_rows(executor, rows, chunk.clone()).await {
                Ok(judged) => {
                    for row in judged.matched() {
                        matched.set_bit(start + row, true);
                    }
                    for row in judged.failed() {
                        failed
                            .entry(numbered.branch_of(start + row))
                            .or_insert(StateChangeFailure::ConditionFailed);
                    }
                }
                Err(error) => match ChunkRefusal::of(&error) {
                    ChunkRefusal::Closed => return Err(ExecutorClosed),
                    ChunkRefusal::TooLarge if chunk.len() > 1 => {
                        chunk_rows = chunk.len() / 2;
                        continue;
                    }
                    refusal => {
                        let failure = match refusal {
                            ChunkRefusal::TooLarge => StateChangeFailure::RowsTooLarge,
                            ChunkRefusal::Closed | ChunkRefusal::Failed => {
                                StateChangeFailure::ConditionFailed
                            }
                        };
                        tracing::debug!(
                            error = %format_args!("{error:#}"),
                            "a state change could not evaluate its condition"
                        );
                        for part in numbered.within(chunk.clone()) {
                            failed.entry(part.branch).or_insert(failure);
                        }
                    }
                },
            }
            start = chunk.end;
            chunk_rows = STATE_TABLE_FILTER_CHUNK_ROWS;
        }
        Ok(Judgement {
            matched: matched.finish(),
            failed,
            held: Arc::new(held),
        })
    }

    async fn judge_rows<R: RowsToJudge>(
        &self,
        executor: &Executor,
        rows: &R,
        chunk: Range<usize>,
    ) -> error_stack::Result<JudgedChunk, StateTableFilterError> {
        let keys = rows
            .numbered()
            .within(chunk.clone())
            .flat_map(|part| std::iter::repeat_n(rows.key(part.branch), part.rows.len()));
        let columns = ChunkColumns {
            branch: self
                .filter
                .project_mixed_branch_columns(keys, chunk.len())?,
            state: rows.state_columns(&self.filter, chunk.clone())?,
            key: Vec::new(),
        };
        self.filter
            .judge_chunk(executor, self.partition, columns, chunk.len(), self.now)
            .await
    }
}

/// Why a chunk of rows was not evaluated.
pub(super) enum ChunkRefusal {
    /// The chunk needs more memory than its class ever has.
    TooLarge,
    /// The executor admits no more work.
    Closed,
    Failed,
}

impl ChunkRefusal {
    pub(super) fn of<C>(error: &Report<C>) -> Self {
        if let Some(ExecutionError::PoolClosed { .. }) = error.downcast_ref::<ExecutionError>() {
            return Self::Closed;
        }
        match error.downcast_ref::<AdmissionError>() {
            Some(AdmissionError::ExceedsBudget { .. }) => Self::TooLarge,
            Some(AdmissionError::BudgetClosed { .. }) => Self::Closed,
            Some(
                AdmissionError::BudgetExhausted { .. }
                | AdmissionError::DifferentBudget { .. }
                | AdmissionError::NoAllowance { .. },
            )
            | None => Self::Failed,
        }
    }
}

#[cfg(test)]
#[path = "judge_tests.rs"]
pub(super) mod tests;
