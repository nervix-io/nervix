//! One page of a change of a unit's state: the branches it covers and what became of each.
//!
//! Layer: data plane.
//! - **Owns.** Choosing the next branches of a unit in key order, from the partitions' tables or
//!   from the keys the unit holds outside its partition; recording how each branch of the page
//!   ended; and how far the change got when the page ends early.
//! - **Depends on.** The partitions' published branch tables, the order of their keys, the unit's
//!   published holdings, which branches the units that held them before counted, and the report's
//!   vocabulary.
//! - **Must not know.** What state a branch keeps, how its rows are found or changed, or who asked.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::collections::BinaryHeap;

use meticulous::OptionExt as _;
use nervix_execution::CooperativeUnits;
use nervix_interconnect::state_change::{
    HolderVisit, VISITED_BYTES_MAX, VISITED_KEYS_MAX, VisitedKey,
};
use nervix_models::{
    BranchKeyFingerprint, BranchKeyPosition, FailedBranchChange, FailedBranchChanges, HolderStart,
    KeyVisit, StateChangeCounts, StateChangeFailure, Unit,
};
use nervix_primitives::sync::StdArc;

use super::moves::RangeVisits;
use crate::runtime::{
    BranchKey,
    branch_key_order::{BranchKeyOrder, BranchSortKey, KeyEdge, KeyRange as OrderRange},
    parametrizer_partition::{BranchTableView, BranchWalk, WalkedBranch},
    partition_claims::UnitPartitionTransition,
    partition_holdings::UnitHoldings,
    state_table_filter::STATE_TABLE_FILTER_CHUNK_ROWS,
    state_table_read::StateTableSeek,
};

/// How many branches one page covers. A condition that reads only the branch key judges a page in
/// one evaluation, so a page holds as many branches as one evaluation takes rows.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "a page is one evaluation of a condition that reads only the branch key, and no \
                  larger than the visits of one page travel between two nodes"
    )
)]
const BRANCHES_PER_PAGE: usize = STATE_TABLE_FILTER_CHUNK_ROWS;

// The keys of one page a holding unit visited travel together.
const _: () = assert!(BRANCHES_PER_PAGE <= VISITED_KEYS_MAX);

/// Consecutive branches of a graph node, in key order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct KeyRange {
    /// The position the range's branches follow. Nothing for a range that begins with the first
    /// branch.
    pub(crate) after: Option<BranchKeyPosition>,
    /// The last position the range takes in. Nothing for a range that has no end.
    pub(crate) through: Option<BranchKeyPosition>,
}

/// Why a page ended before every branch it covers was done.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "a page that ends early is an ordinary end of its work: the statement was called \
                  off, or the unit goes on under another task or on another node"
    )
)]
pub(super) enum PageCut {
    /// The statement was called off.
    Stopped,
    /// The unit's task ended.
    UnitEnded,
}

/// What a page did, and where the change goes on.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct ChangedPage {
    pub(crate) counts: StateChangeCounts,
    pub(crate) failed: FailedBranchChanges,
    pub(crate) next: NextPage,
}

impl ChangedPage {
    /// A page that visited no branch, because it could not go by the tables that name them.
    pub(super) fn unconfirmed() -> Self {
        Self {
            counts: StateChangeCounts::default(),
            failed: FailedBranchChanges::default(),
            next: NextPage::Unconfirmed,
        }
    }
}

/// Where a change goes on after a page.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum NextPage {
    /// With the same branches in the same unit's task, once the owners of the tables that name them
    /// confirmed these tables for the statement.
    Unconfirmed,
    /// With the branches whose positions follow this one, in the same unit's task.
    After(BranchKeyPosition),
    /// Nowhere: the page covered the last branch of the range.
    Finished,
    /// Nowhere: the statement was called off.
    Stopped,
    /// With the branches after this position, once the unit runs again: its task ended.
    UnitEnded { after: Option<BranchKeyPosition> },
}

/// What a page of the keys a unit held outside their partition did, and where the change goes on.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct VisitedPage {
    pub(crate) counts: StateChangeCounts,
    pub(crate) failed: FailedBranchChanges,
    pub(crate) next: NextVisit,
}

/// Where a change of the keys a unit holds outside their partition goes on after a page.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum NextVisit {
    /// With the keys behind `through`, once the units these keys move to know of the visit.
    /// Without `through` the unit holds no further key outside its partition.
    Visited {
        visit: HolderVisit,
        through: Option<BranchKeyPosition>,
    },
    /// Nowhere: the unit holds no key outside its partition behind the page's position.
    Finished,
    /// Nowhere: the statement was called off.
    Stopped,
    /// With the same keys, once the unit runs again: its task ended before the page visited one.
    UnitEnded,
}

impl VisitedPage {
    /// A page that visited no key.
    pub(super) fn unvisited(next: NextVisit) -> Self {
        Self {
            counts: StateChangeCounts::default(),
            failed: FailedBranchChanges::default(),
            next,
        }
    }

    /// A page that was cut before it chose a key.
    pub(super) fn cut(cut: PageCut) -> Self {
        Self::unvisited(match cut {
            PageCut::Stopped => NextVisit::Stopped,
            PageCut::UnitEnded => NextVisit::UnitEnded,
        })
    }
}

/// How the change of one branch ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BranchEnd {
    /// The change is made to every selected row of the branch, which were this many.
    Changed {
        rows: u64,
    },
    /// The unit holds no state for the branch's key, so nothing of it is left to change.
    Absent,
    Failed(StateChangeFailure),
    /// Another unit answers for the branch: the one that changed its state before the state moved,
    /// or the one the state moved to.
    Elsewhere,
}

struct PageBranch {
    /// Nothing for the one execution of an unparametrized graph node.
    key: Option<BranchKey>,
    /// The branch's position in key order, or nothing for an unparametrized graph node.
    position: Option<BranchKeyPosition>,
    /// Whether the unit's rows of the branch are its own, whatever other units have of the branch.
    own_rows: bool,
    /// How the branch's change ended, once it did.
    end: Option<BranchEnd>,
}

impl PageBranch {
    fn of_execution() -> Self {
        Self {
            key: None,
            position: None,
            own_rows: false,
            end: None,
        }
    }

    fn of_walked(branch: WalkedBranch) -> Self {
        Self {
            key: Some(branch.key),
            position: Some(branch.sort_key.position()),
            own_rows: false,
            end: None,
        }
    }

    fn fingerprint(&self) -> Option<BranchKeyFingerprint> {
        self.key.as_ref().map(BranchKey::fingerprint)
    }
}

/// The branches one page of a change covers, in key order.
pub(super) struct ChangePage {
    /// The position the page's branches follow.
    after: Option<BranchKeyPosition>,
    branches: Vec<PageBranch>,
    /// Whether no branch the change has to visit in this unit follows the page's.
    last: bool,
}

/// What the branches of a page add to the statement's report.
struct PageTally {
    counts: StateChangeCounts,
    failed: FailedBranchChanges,
}

/// A held key that may belong to the next misplaced page, ordered by its sort key.
struct HeldCandidate {
    sort_key: BranchSortKey,
    key: BranchKey,
}

impl PartialEq for HeldCandidate {
    fn eq(&self, other: &Self) -> bool {
        self.sort_key == other.sort_key
    }
}

impl Eq for HeldCandidate {}

impl PartialOrd for HeldCandidate {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for HeldCandidate {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.sort_key.cmp(&other.sort_key)
    }
}

/// The tables that list the branches a unit's pages choose from, and which of the listed branches
/// are the unit's.
pub(super) struct UnitTables<'a> {
    /// The table of the unit's partition. While keys move between partitions, the tables of the
    /// partitions they may still be listed in come before it: a key is listed in its new partition
    /// before its former one drops it, so tables read in this order miss none.
    pub(super) tables: Vec<StdArc<BranchTableView>>,
    /// The transition whose current partition count tells the unit's branches from the others of
    /// these tables. Nothing when every branch of the one table is the unit's.
    pub(super) moving: Option<&'a UnitPartitionTransition>,
}

impl UnitTables<'_> {
    /// Whether the current partition count places `key` in the unit.
    fn places(&self, key: &BranchKey) -> bool {
        match self.moving {
            None => true,
            Some(transition) => !transition.misplaces(&Some(key.clone())),
        }
    }

    fn order(&self) -> Option<&BranchKeyOrder> {
        Some(self.tables.first()?.order())
    }
}

/// The key range of `order` selected by `seek`, narrowed to the keys after `after` and up to
/// `through`.
fn narrowed_range(
    order: &BranchKeyOrder,
    seek: Option<&StateTableSeek>,
    after: Option<&BranchKeyPosition>,
    through: Option<&BranchKeyPosition>,
) -> OrderRange {
    let mut keys = match seek {
        Some(seek) => match order.range(&seek.fixed, seek.lower.as_ref(), seek.upper.as_ref()) {
            Some(range) => range,
            None => order.full_range(),
        },
        None => order.full_range(),
    };
    if let Some(after) = after {
        keys = keys.starting_at(KeyEdge::after(after));
    }
    if let Some(through) = through {
        keys = keys.ending_at(KeyEdge::after(through));
    }
    keys
}

impl ChangePage {
    /// The one execution of an unparametrized graph node.
    pub(super) fn of_execution() -> Self {
        Self {
            after: None,
            branches: vec![PageBranch::of_execution()],
            last: true,
        }
    }

    /// A page of no branch that follows `after`: one whose branches are not chosen yet, or the only
    /// page of a change that selects none.
    pub(super) fn empty(after: Option<BranchKeyPosition>) -> Self {
        Self {
            after,
            branches: Vec::new(),
            last: true,
        }
    }

    /// The first branches of `range` within `seek` that `tables` list for the unit, up to a page,
    /// in key order.
    ///
    /// While keys move between the partitions of `tables`, the page also covers the branches that
    /// left one of them and that no table on this node names yet. The unit's lookup of a branch
    /// tells whether there is state to change.
    ///
    /// The tables already stand in key order, so the walk enters at the start of the range and
    /// stops once it has one page and knows whether another branch follows.
    pub(super) async fn of_tables(
        tables: &UnitTables<'_>,
        range: &KeyRange,
        seek: Option<&StateTableSeek>,
    ) -> Self {
        let Some(order) = tables.order() else {
            return Self::empty(range.after.clone());
        };
        let keys = narrowed_range(order, seek, range.after.as_ref(), range.through.as_ref());
        let views = tables.tables.iter().cloned();
        let walk = match tables.moving {
            Some(_) => BranchWalk::across_change(views, keys),
            None => BranchWalk::over(views, keys),
        };
        let mut branches = Vec::new();
        let mut units = CooperativeUnits::new();
        let mut last = true;
        for branch in walk {
            units.item().await;
            if !tables.places(&branch.key) {
                continue;
            }
            if branches.len() == BRANCHES_PER_PAGE {
                last = false;
                break;
            }
            branches.push(PageBranch::of_walked(branch));
        }
        Self {
            after: range.after.clone(),
            branches,
            last,
        }
    }

    /// The first keys behind `after` within `seek` that the unit holds outside their partition, up
    /// to a page and within [`VISITED_BYTES_MAX`] bytes of visited keys, in key order.
    pub(super) async fn of_holdings(
        holdings: &UnitHoldings,
        order: &BranchKeyOrder,
        after: Option<&BranchKeyPosition>,
        seek: Option<&StateTableSeek>,
    ) -> Self {
        let keys = narrowed_range(order, seek, after, None);
        let mut nearest = BinaryHeap::with_capacity(BRANCHES_PER_PAGE);
        let mut units = CooperativeUnits::new();
        let mut last = true;
        for misplaced in holdings.misplaced.values() {
            units.item().await;
            let Some(sort_key) = order.sort_key(&misplaced.key) else {
                continue;
            };
            if !keys.contains(&sort_key) {
                continue;
            }
            if nearest.len() == BRANCHES_PER_PAGE {
                last = false;
                let farthest: Option<&HeldCandidate> = nearest.peek();
                if farthest.is_some_and(|farthest| sort_key >= farthest.sort_key) {
                    continue;
                }
                nearest.pop();
            }
            nearest.push(HeldCandidate {
                sort_key,
                key: misplaced.key.clone(),
            });
        }
        let sorted = nearest.into_sorted_vec();
        let mut branches = Vec::with_capacity(sorted.len());
        let mut visit_bytes = 0usize;
        for HeldCandidate { sort_key, key } in sorted {
            let branch = PageBranch::of_walked(WalkedBranch { sort_key, key });
            let pos_bytes = match &branch.position {
                Some(position) => position.as_bytes().len(),
                None => 0,
            };
            let key_bytes = VisitedKey::archived_bytes(pos_bytes);
            // Count the end position (`through`) alongside the visited keys so the resulting
            // `StateChangeRunEnding::Visited` always fits inside one frame of the drain exchange.
            let next_bytes = visit_bytes
                .checked_add(key_bytes)
                .assured("the visited keys of one page in memory fit a usize");
            let frame_bytes = next_bytes
                .checked_add(pos_bytes)
                .assured("one page's visited keys and end position fit a usize");
            if !branches.is_empty() && frame_bytes > VISITED_BYTES_MAX {
                last = false;
                break;
            }
            visit_bytes = next_bytes;
            branches.push(branch);
        }
        Self {
            after: after.cloned(),
            branches,
            last,
        }
    }

    /// The key of the branch at `position`.
    pub(super) fn key(&self, position: usize) -> &Option<BranchKey> {
        &self.branches[position].key
    }

    /// The positions of the branches whose change has not ended.
    pub(super) fn open(&self) -> impl Iterator<Item = usize> + '_ {
        self.branches
            .iter()
            .enumerate()
            .filter(|(_, branch)| branch.end.is_none())
            .map(|(position, _)| position)
    }

    /// Records that the rows the unit has of the branch at `position` are its own, so a unit that
    /// changed the branch before cannot have counted them.
    pub(super) fn has_own_rows(&mut self, position: usize) {
        self.branches[position].own_rows = true;
    }

    /// Records that the change is made to every selected row of the branch at `position`, which
    /// were `rows`.
    pub(super) fn changed(&mut self, position: usize, rows: u64) {
        self.branches[position].end = Some(BranchEnd::Changed { rows });
    }

    /// Records that the unit holds no state for the branch at `position`.
    pub(super) fn absent(&mut self, position: usize) {
        self.branches[position].end = Some(BranchEnd::Absent);
    }

    /// Records that the branch at `position` could not be changed.
    pub(super) fn failed(&mut self, position: usize, failure: StateChangeFailure) {
        self.branches[position].end = Some(BranchEnd::Failed(failure));
    }

    /// Records that another unit answers for the branch at `position`, so this page counts nothing
    /// for it.
    pub(super) fn elsewhere(&mut self, position: usize) {
        self.branches[position].end = Some(BranchEnd::Elsewhere);
    }

    /// What the page of `unit` did, and where the change goes on, now that the page ended whole or
    /// as `cut` says. `visits` says what the units that held keys of the page outside their
    /// partition did with them before.
    ///
    /// A unit that ended leaves the branches the page did not reach to the unit's next task, which
    /// goes on after the last branch before the first unreached one. A branch past that position
    /// is examined there again, so it counts as examined there, while the rows changed here count
    /// here.
    pub(super) fn finish(
        self,
        unit: Unit,
        visits: &RangeVisits,
        cut: Option<PageCut>,
    ) -> ChangedPage {
        let reached = self.reached(cut);
        let position = self.position(reached);
        let PageTally { counts, failed } = self.tally(unit, visits, reached);
        let next = match (cut, position) {
            (Some(PageCut::Stopped), _) => NextPage::Stopped,
            (Some(PageCut::UnitEnded), after) => NextPage::UnitEnded { after },
            (None, Some(after)) if !self.last => NextPage::After(after),
            (None, _) => NextPage::Finished,
        };
        ChangedPage {
            counts,
            failed,
            next,
        }
    }

    /// What the page of keys `unit` held outside their partition did, and where the change goes on,
    /// now that the page ended whole or as `cut` says. `start` is the start of the unit's part in
    /// the transition under which it held them.
    ///
    /// The units these keys move to go by this page, so it ends with what it visited even when the
    /// unit's task ended on the way.
    pub(super) fn finish_visit(
        self,
        unit: Unit,
        start: HolderStart,
        cut: Option<PageCut>,
    ) -> VisitedPage {
        let reached = self.reached(cut);
        let position = self.position(reached);
        // Units that hold keys for others are visited before the units these keys belong to.
        let PageTally { counts, failed } = self.tally(unit, &RangeVisits::default(), reached);
        let mut keys = Vec::with_capacity(reached);
        for branch in &self.branches[..reached] {
            if let (Some(position), Some(fingerprint), Some(end)) =
                (&branch.position, branch.fingerprint(), branch.end)
            {
                let visit = match end {
                    BranchEnd::Changed { .. } | BranchEnd::Absent | BranchEnd::Failed(_) => {
                        KeyVisit::Settled
                    }
                    BranchEnd::Elsewhere => KeyVisit::Left,
                };
                keys.push(VisitedKey {
                    position: position.clone(),
                    fingerprint,
                    visit,
                });
            }
        }
        let every_key = self.last && reached == self.branches.len();
        let next = match cut {
            Some(PageCut::Stopped) => NextVisit::Stopped,
            Some(PageCut::UnitEnded) if keys.is_empty() => NextVisit::UnitEnded,
            None if keys.is_empty() => NextVisit::Finished,
            Some(PageCut::UnitEnded) | None => NextVisit::Visited {
                visit: HolderVisit {
                    holder: unit,
                    start,
                    keys,
                },
                through: if every_key { None } else { position },
            },
        };
        VisitedPage {
            counts,
            failed,
            next,
        }
    }

    /// How many of the page's branches, from its first, need no further visit once the page ended
    /// as `cut` says. A statement that was called off visits no branch again.
    fn reached(&self, cut: Option<PageCut>) -> usize {
        match cut {
            Some(PageCut::UnitEnded) => self
                .branches
                .iter()
                .position(|branch| branch.end.is_none())
                .unwrap_or(self.branches.len()),
            Some(PageCut::Stopped) | None => self.branches.len(),
        }
    }

    /// The position a change goes on behind once the page's first `reached` branches are done.
    fn position(&self, reached: usize) -> Option<BranchKeyPosition> {
        match self.branches[..reached].last() {
            Some(branch) => branch.position.clone(),
            None => self.after.clone(),
        }
    }

    /// What the page's branches add to the report of `unit`. A branch behind the first `reached`
    /// ones is examined again later, so it counts here only by its changed rows.
    ///
    /// A branch that a unit of `visits` settled is counted there with the rows changed there. When
    /// that unit gave the branch away and then started anew with its own copy, the copy here has
    /// the same rows and is changed too, and neither they nor the branch count again. A failure
    /// here is named all the same, since the rows it leaves are the branch's. Rows that are the
    /// unit's own are none of those another unit counted, so the branch counts here as well.
    fn tally(&self, unit: Unit, visits: &RangeVisits, reached: usize) -> PageTally {
        let mut tally = PageTally {
            counts: StateChangeCounts::default(),
            failed: FailedBranchChanges::default(),
        };
        for (index, branch) in self.branches.iter().enumerate() {
            let examined = index < reached;
            let counted_before = !branch.own_rows && visits.of_key(&branch.key).settled();
            match branch.end {
                None | Some(BranchEnd::Elsewhere) => {}
                Some(BranchEnd::Changed { rows }) => {
                    if counted_before {
                        continue;
                    }
                    let mut counted = StateChangeCounts::of_branch(rows, 0);
                    if !examined {
                        counted.branches_examined = 0;
                    }
                    tally.counts.add(counted);
                }
                Some(BranchEnd::Absent) => {
                    if examined && !counted_before {
                        tally.counts.add(StateChangeCounts::of_branch(0, 0));
                    }
                }
                Some(BranchEnd::Failed(failure)) => {
                    if examined {
                        if !counted_before {
                            tally.counts.add(StateChangeCounts::of_branch(0, 0));
                        }
                        tally.failed.add(FailedBranchChange {
                            unit,
                            branch: branch.fingerprint(),
                            failure,
                        });
                    }
                }
            }
        }
        tally
    }
}

#[cfg(test)]
#[path = "page_tests.rs"]
mod tests;
