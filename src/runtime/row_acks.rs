//! The acknowledgements of the rows that travel in one batch, with the count of their branch.
//!
//! Layer: data plane.
//!
//! - **Owns.** Keeping a batch's rows counted in their branch while they are copied, split, joined
//!   and taken out of the batch.
//! - **Depends on.** The acknowledgement sets of the rows and the holds on a branch's work.
//! - **Must not know.** Relays, schemas, or who sends or receives the batch.
//!
//! The rows of a batch belong to one branch almost always, so the batch carries one hold for all
//! of them, and a copy of the batch costs one reference rather than one for every row. A row that
//! leaves its batch takes the hold along in its own acknowledgement set.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "keeps a batch's rows counted in their branch")
)]

use std::ops::{Deref, Range};

use super::branch_work::{AwaitingBranches, BranchHold, BranchHolds, BranchWork, WorkOrigin};
use crate::runtime_ack::AckSet;

/// One acknowledgement set for each row of a batch, in row order.
///
/// Reading a row's set, as the slice this dereferences to, says nothing of the row's branch: the
/// rows leave together with [`Self::into_rows`] and one by one with [`Self::take_row`], and take
/// their branch's count with them.
#[derive(Debug, Clone, Default)]
pub(crate) struct RowAcks {
    rows: Vec<AckSet>,
    branch: RowsBranch,
}

/// The branch of a batch's rows, and whether they are in motion in it.
#[derive(Debug, Clone, Default)]
enum RowsBranch {
    /// No one branch has all the rows. They belong to none, or to several, as an emitter collects
    /// them, and then each row's set keeps the hold of its own branch.
    #[default]
    Unnamed,
    /// The rows are in motion in this branch, which counts them.
    Counted(BranchHold),
    /// The rows are left to readers that keep no branch alive. The branch does not count them, and
    /// it can end before they are read.
    Watched(BranchWork),
}

impl RowsBranch {
    fn counted(work: Option<BranchHold>) -> Self {
        match work {
            Some(work) => Self::Counted(work),
            None => Self::Unnamed,
        }
    }

    fn watched(branch: Option<BranchWork>) -> Self {
        match branch {
            Some(branch) => Self::Watched(branch),
            None => Self::Unnamed,
        }
    }

    fn hold(&self) -> Option<&BranchHold> {
        match self {
            Self::Counted(work) => Some(work),
            Self::Unnamed | Self::Watched(_) => None,
        }
    }

    fn into_hold(self) -> Option<BranchHold> {
        match self {
            Self::Counted(work) => Some(work),
            Self::Unnamed | Self::Watched(_) => None,
        }
    }
}

impl Deref for RowAcks {
    type Target = [AckSet];

    fn deref(&self) -> &[AckSet] {
        &self.rows
    }
}

impl<'a> IntoIterator for &'a RowAcks {
    type Item = &'a AckSet;
    type IntoIter = std::slice::Iter<'a, AckSet>;

    fn into_iter(self) -> Self::IntoIter {
        self.rows.iter()
    }
}

/// The rows of a new batch, counted together when one branch counts all of them.
impl From<Vec<AckSet>> for RowAcks {
    fn from(mut rows: Vec<AckSet>) -> Self {
        let mut shared: Option<&BranchHold> = None;
        for row in &rows {
            let hold = match row.work() {
                BranchHolds::None => continue,
                BranchHolds::One(hold) => hold,
                BranchHolds::Several(_) => return Self::new(rows, None),
            };
            shared = match shared {
                Some(earlier) if !earlier.counts_in_the_branch_of(hold) => {
                    return Self::new(rows, None);
                }
                Some(earlier) if earlier.origin() >= hold.origin() => Some(earlier),
                Some(_) | None => Some(hold),
            };
        }
        let work = shared.cloned();
        if work.is_some() {
            for row in &mut rows {
                row.take_work();
            }
        }
        Self::new(rows, work)
    }
}

impl RowAcks {
    /// `rows` counted by `work`. A row that has a hold of its own keeps it.
    pub(crate) fn new(rows: Vec<AckSet>, work: Option<BranchHold>) -> Self {
        Self {
            rows,
            branch: RowsBranch::counted(work),
        }
    }

    /// As many rows as `rows` says, of `branch`, for readers that answer nothing and keep no branch
    /// alive.
    pub(crate) fn unanswered(rows: usize, branch: Option<BranchWork>) -> Self {
        Self {
            rows: vec![AckSet::empty(); rows],
            branch: RowsBranch::watched(branch),
        }
    }

    /// A copy of the rows for readers that answer nothing and keep no branch alive.
    pub(crate) fn for_readers(&self) -> Self {
        Self::unanswered(self.rows.len(), self.branch().cloned())
    }

    /// Leaves the rows to such readers, once they were answered for. It copies nothing, so a batch
    /// that nobody reads any further costs no more than its end does.
    pub(crate) fn leave_to_readers(&mut self) {
        self.rows.fill(AckSet::empty());
        self.branch = RowsBranch::watched(self.branch().cloned());
    }

    /// Another share of every row's acknowledgement for whoever hands the rows to such readers.
    /// The rows' sources wait for its answer, and no branch does.
    pub(crate) fn attached_for_readers(&self) -> Self {
        Self {
            rows: self.rows.iter().map(AckSet::attached_for_readers).collect(),
            branch: RowsBranch::watched(self.branch().cloned()),
        }
    }

    /// Whether the rows are left to readers that keep no branch alive.
    pub(crate) fn are_left_to_readers(&self) -> bool {
        matches!(self.branch, RowsBranch::Watched(_))
    }

    /// Counts the rows in the branch that takes them in, and in no other one.
    pub(crate) fn count_in(&mut self, branch: BranchHold) {
        self.leave_branch();
        self.branch = RowsBranch::Counted(branch);
    }

    /// Counts rows that were left to readers in their branch again, for a consumer that takes them
    /// after all. They count as accepted, because rows left to readers do not keep where they came
    /// from. For what the branch made by itself, its `TTL` then starts once more.
    pub(crate) fn return_to_branch(&mut self) {
        if let RowsBranch::Watched(branch) = &self.branch {
            self.branch = RowsBranch::Counted(branch.carry_on(WorkOrigin::Accepted));
        }
    }

    /// The hold that counts all these rows in their one branch.
    pub(crate) fn work(&self) -> Option<&BranchHold> {
        self.branch.hold()
    }

    /// The one branch all these rows belong to, whether or not it counts them.
    pub(crate) fn branch(&self) -> Option<&BranchWork> {
        match &self.branch {
            RowsBranch::Unnamed => None,
            RowsBranch::Counted(work) => Some(work.branch()),
            RowsBranch::Watched(branch) => Some(branch),
        }
    }

    /// The rows' sets and the one hold that counts them, for a caller that builds batches of the
    /// same branch from them. Rows of several branches keep their holds in their sets.
    pub(crate) fn into_parts(self) -> (Vec<AckSet>, Option<BranchHold>) {
        (self.rows, self.branch.into_hold())
    }

    /// The rows' sets, each with the hold on its row's branch.
    pub(crate) fn into_rows(self) -> Vec<AckSet> {
        let (mut rows, work) = self.into_parts();
        if let Some(work) = work {
            let mut remaining = rows.iter_mut();
            // The last row takes the batch's own hold, so a batch of one row counts nothing anew.
            let last = remaining.next_back();
            for row in remaining {
                row.hold(work.clone());
            }
            if let Some(last) = last {
                last.hold(work);
            }
        }
        rows
    }

    /// A copy of one row's set with the hold on its branch.
    pub(crate) fn copy_row(&self, row: usize) -> Option<AckSet> {
        let mut acks = self.rows.get(row)?.clone();
        if let Some(work) = self.work() {
            acks.hold(work.clone());
        }
        Some(acks)
    }

    /// Takes one row's set with the hold on its branch, and leaves the row in the batch with none.
    pub(crate) fn take_row(&mut self, row: usize) -> Option<AckSet> {
        let mut acks = std::mem::take(self.rows.get_mut(row)?);
        if let Some(work) = self.work() {
            acks.hold(work.clone());
        }
        Some(acks)
    }

    /// Drops the set of a row that is out of the batch's hands: it was answered, or whoever took it
    /// over answers it. A row that kept a hold of its own is in motion in its branch no longer,
    /// however long the batch's other rows stay.
    pub(crate) fn let_go(&mut self, row: usize) {
        if let Some(acks) = self.rows.get_mut(row) {
            *acks = AckSet::empty();
        }
    }

    /// Takes the sets of the rows `selected` names, in that order, as the rows of one batch of the
    /// same branch, and leaves those rows here with none.
    pub(crate) fn take_rows(&mut self, selected: &[usize]) -> Self {
        Self {
            rows: selected
                .iter()
                .map(|row| std::mem::take(&mut self.rows[*row]))
                .collect(),
            branch: self.branch.clone(),
        }
    }

    /// Another share of every row's acknowledgement.
    pub(crate) fn attached(&self) -> Self {
        Self {
            rows: self.rows.iter().map(AckSet::attached).collect(),
            branch: self.branch.clone(),
        }
    }

    /// One shared copy for `receivers` consumers, each of which resolves its own share once.
    pub(crate) fn attached_for_receivers(&self, receivers: usize) -> Self {
        Self {
            rows: self
                .rows
                .iter()
                .map(|acks| acks.attached_for_receivers(receivers))
                .collect(),
            branch: self.branch.clone(),
        }
    }

    /// The rows without an acknowledgement, for a consumer that answers none. They stay counted in
    /// their branch.
    pub(crate) fn detached(&self) -> Self {
        Self {
            rows: self.rows.iter().map(AckSet::detached).collect(),
            branch: self.branch.clone(),
        }
    }

    pub(crate) fn slice(&self, rows: Range<usize>) -> Self {
        Self {
            rows: self.rows[rows].to_vec(),
            branch: self.branch.clone(),
        }
    }

    /// These rows with `select` applied to their sets, which picks or reorders them.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the batch supplies the synchronous selection of its own rows")
    )]
    pub(crate) fn map_rows(self, select: impl FnOnce(Vec<AckSet>) -> Vec<AckSet>) -> Self {
        Self {
            rows: select(self.rows),
            branch: self.branch,
        }
    }

    /// The rows of `parts` one after another.
    pub(crate) fn concat(parts: Vec<Self>) -> Self {
        let mut joined = Vec::with_capacity(parts.iter().map(|part| part.rows.len()).sum());
        let mut parts = parts.into_iter();
        let mut shared = None;
        if let Some(first) = parts.next() {
            let (rows, work) = first.into_parts();
            joined.extend(rows);
            shared = work;
        }
        for part in parts {
            let (rows, work) = part.into_parts();
            shared = match (shared, work) {
                (Some(own), Some(other)) => match own.covering(other) {
                    Ok(both) => {
                        joined.extend(rows);
                        Some(both)
                    }
                    Err((own, other)) => {
                        joined = Self::new(joined, Some(own)).into_rows();
                        joined.extend(Self::new(rows, Some(other)).into_rows());
                        None
                    }
                },
                (own, other) => {
                    joined = Self::new(joined, own).into_rows();
                    joined.extend(Self::new(rows, other).into_rows());
                    None
                }
            };
        }
        Self::new(joined, shared)
    }

    /// One set that keeps the source of every row waiting, or answers for all of them. It counts
    /// the rows in no branch: whoever holds the rows does, and this copy can outlive them.
    pub(crate) fn merged(&self) -> AckSet {
        let mut merged = AckSet::merged(self.rows.iter().cloned());
        merged.take_work();
        merged
    }

    /// One set that stands for the rows `selected` names and keeps them counted, for whoever takes
    /// them over from the batch.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the batch supplies the synchronous iteration of its own rows")
    )]
    pub(crate) fn merged_rows(&self, selected: impl IntoIterator<Item = usize>) -> AckSet {
        let mut merged = AckSet::merged(
            selected
                .into_iter()
                .filter_map(|row| self.rows.get(row).cloned()),
        );
        if let Some(work) = self.work() {
            merged.hold(work.clone());
        }
        merged
    }

    /// Whether the rows came of what their branch accepted. Rows no branch counts did too.
    pub(crate) fn origin(&self) -> WorkOrigin {
        if let Some(work) = self.work() {
            return work.origin();
        }
        self.rows
            .iter()
            .map(AckSet::origin)
            .max()
            .unwrap_or(WorkOrigin::Accepted)
    }

    /// Stops counting the rows in the branch they came from: a consumer outside that branch took
    /// them and answers nothing, or has answered.
    pub(crate) fn leave_branch(&mut self) {
        self.branch = RowsBranch::Unnamed;
        for row in &mut self.rows {
            row.take_work();
        }
    }

    /// These rows' sets for what this node records of their delivery to another node. Every share
    /// keeps the rows' branch counted here until its answer has come back, however soon the other
    /// node was through with the rows. A row without an acknowledgement gets no answer.
    pub(crate) fn awaiting_answers(mut self) -> Vec<AckSet> {
        self.pass_on();
        self.rows
    }

    /// The rows as their branch passed them on to another one. Every acknowledgement share keeps
    /// the branch counted until its answer has come back, and the rows count in no branch until
    /// the next one accepts them. A row without an acknowledgement gets no answer.
    pub(crate) fn pass_on(&mut self) {
        let work = std::mem::take(&mut self.branch).into_hold();
        let mut latest: Option<AwaitingBranches> = None;
        for row in &mut self.rows {
            let own = row.take_work();
            if let Some(work) = &work {
                row.await_answer_for(work, &mut latest);
            }
            for hold in own.iter() {
                row.await_answer_for(hold, &mut latest);
            }
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests;
