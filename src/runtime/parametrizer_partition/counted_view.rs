//! How the branches of one node's partition view keep their counts of work in motion.
//!
//! Layer: data plane.
//!
//! - **Owns.** Finding a branch's one count on this node when the branch enters a view, and what a
//!   changed view tells the counts of the branches it names.
//! - **Depends on.** The view's entries, the domain's clock and the counts.
//! - **Must not know.** The owner's registry, the interconnect, or what a count's holds travel with.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        data_plane,
        reason = "keeps one count per branch across the views of one node"
    )
)]

use super::*;
use crate::runtime::{
    DomainClockLifecycle,
    branch_work::{BranchWork, DecidingView},
};

pub(super) type BranchViewMap =
    GenericHashMap<BranchKey, BranchViewEntry, ahash::RandomState, DefaultSharedPtr>;

/// One key in this node's view of a partition.
#[derive(Debug, Clone)]
pub(super) enum BranchViewEntry {
    /// The partition's table holds the branch.
    Decided {
        decision: BranchTableEntry,
        work: BranchWork,
    },
    /// This node counts the branch, and the table that says what became of it has not arrived yet:
    /// the view was just installed in place of another one, or a part of the branch was restored
    /// here first. It holds one count for each lifetime of the key, of which the table names at
    /// most one.
    Awaited(Vec<BranchWork>),
}

impl BranchViewEntry {
    pub(super) fn decision(&self) -> Option<BranchTableEntry> {
        match self {
            Self::Decided { decision, .. } => Some(*decision),
            Self::Awaited(_) => None,
        }
    }

    pub(super) fn works(&self) -> &[BranchWork] {
        match self {
            Self::Decided { work, .. } => std::slice::from_ref(work),
            Self::Awaited(works) => works,
        }
    }

    pub(super) fn work(&self, incarnation: u64) -> Option<&BranchWork> {
        self.works()
            .iter()
            .find(|work| work.incarnation() == incarnation)
    }
}

/// The views on this node in which a branch can have been counted before its key came to a
/// partition: those of the partitions that held keys of it under the previous count, and the
/// partition's own earlier ones.
#[derive(Default)]
pub(in crate::runtime) struct FormerViews(Vec<StdArc<BranchTableView>>);

impl FormerViews {
    pub(super) fn of(views: Vec<StdArc<BranchTableView>>) -> Self {
        Self(views)
    }

    pub(super) fn work(&self, key: &BranchKey, incarnation: u64) -> Option<&BranchWork> {
        self.0.iter().find_map(|view| view.work(key, incarnation))
    }
}

/// How a view finds the counts of the branches that enter it.
pub(super) struct ViewCounts<'a> {
    /// The installed view that decides about a branch it takes in.
    pub(super) deciding: DecidingView,
    /// The clock of the partition's domain.
    pub(super) clock: &'a DomainClockLifecycle,
    pub(super) former: &'a FormerViews,
}

impl ViewCounts<'_> {
    /// The count of a branch `view` does not know: the one it has on this node already, or a new
    /// one.
    pub(super) fn entering(&self, key: &BranchKey, incarnation: u64) -> BranchWork {
        match self.former.work(key, incarnation) {
            Some(work) => work.clone(),
            None => BranchWork::new(key.clone(), incarnation, self.deciding, self.clock.clone()),
        }
    }
}

/// What a changed view tells the count of one branch.
#[derive(Debug)]
pub(super) enum CountDecision {
    /// The partition took the branch in, as a new one or from the partition its key was in.
    Entered(BranchWork),
    /// The partition's table holds the branch, and it lives.
    Lives(BranchWork),
    /// The partition drains the branch.
    Drains(BranchWork),
    /// The partition's table does not hold the branch any more.
    Removed(BranchWork),
}

/// A view's next value, with what it tells the counts before a reader can load it.
pub(super) struct ChangedView {
    pub(super) view: BranchTableView,
    pub(super) decisions: Vec<CountDecision>,
}
