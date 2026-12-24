//! How the branches of one node's partition view keep their counts of work in motion.
//!
//! Layer: data plane.
//!
//! - **Owns.** Finding a branch's one count on this node when the branch enters a view, keeping the
//!   count of a branch that no table has named here yet, what a changed view tells the counts, and
//!   for how long a view's table has a say in its branches.
//! - **Depends on.** The view's entries, the domain's clock and the counts.
//! - **Must not know.** The owner's registry, the interconnect, or what a count's holds travel with.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        data_plane,
        reason = "keeps one count per branch across the views of one node"
    )
)]

use std::collections::BTreeMap;

use super::*;
use crate::runtime::{
    DomainClockLifecycle,
    branch_work::{BranchStanding, BranchWork, ViewGeneration},
};

pub(super) type BranchViewMap =
    GenericHashMap<BranchKey, BranchViewEntry, ahash::RandomState, DefaultSharedPtr>;

/// One key in this node's view of a partition. A lifetime of the key is in one of the two fields,
/// never in both.
#[derive(Debug, Clone, Default)]
pub(super) struct BranchViewEntry {
    /// The branch the partition's table holds for the key.
    pub(super) decided: Option<DecidedBranch>,
    /// The counts of the key's lifetimes that the table does not name, by their number. The rows of
    /// such a branch, or a part of it, came to this node before a table that names it, or the view
    /// was just installed in place of another one and its table has not arrived.
    awaited: BTreeMap<u64, BranchWork>,
}

/// A branch the partition's table holds, and its count on this node.
#[derive(Debug, Clone)]
pub(super) struct DecidedBranch {
    pub(super) decision: BranchTableEntry,
    pub(super) work: BranchWork,
}

impl BranchViewEntry {
    pub(super) fn holding(
        decision: BranchTableEntry,
        work: BranchWork,
        awaited: BTreeMap<u64, BranchWork>,
    ) -> Self {
        Self {
            decided: Some(DecidedBranch { decision, work }),
            awaited,
        }
    }

    pub(super) fn awaiting(awaited: BTreeMap<u64, BranchWork>) -> Self {
        Self {
            decided: None,
            awaited,
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.decided.is_none() && self.awaited.is_empty()
    }

    pub(super) fn decision(&self) -> Option<BranchTableEntry> {
        let decided = self.decided.as_ref()?;
        Some(decided.decision)
    }

    /// The count of every lifetime of the key that this view knows.
    fn works(&self) -> impl Iterator<Item = &BranchWork> {
        let decided = self.decided.iter().map(|decided| &decided.work);
        decided.chain(self.awaited.values())
    }

    pub(super) fn work(&self, incarnation: u64) -> Option<&BranchWork> {
        match &self.decided {
            Some(decided) if decided.decision.incarnation == incarnation => Some(&decided.work),
            Some(_) | None => self.awaited.get(&incarnation),
        }
    }

    /// The key in a view installed after this one, which has no table yet.
    pub(super) fn awaiting_its_table(&self) -> Self {
        let mut awaited = self.awaited.clone();
        if let Some(DecidedBranch { decision, work }) = &self.decided {
            awaited.insert(decision.incarnation, work.clone());
        }
        Self::awaiting(awaited)
    }
}

/// The other views on this node in which a branch can have been counted before a partition's table
/// named it: those of the partition's other epochs, and those of the parametrizer's other
/// partitions while its partition count changes.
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

/// What a partition's table says about a lifetime of one of its keys that it does not name.
///
/// The partition numbers each lifetime by the revision of its table that creates it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum UnnamedLifetimes {
    /// The view of the owner's own node holds the owner's table as it is, so whatever it does not
    /// name is over.
    Over,
    /// A follower can be behind the owner. A table that has come as far as the lifetime's number
    /// had the lifetime and removed it. One that has not says nothing.
    OverOncePassed,
    /// While the partition count changes, the key can still be in another partition, which numbers
    /// lifetimes by its own table.
    Unknown,
}

impl UnnamedLifetimes {
    /// Whether the lifetime `incarnation` is over when a table at revision `version` does not name
    /// it.
    fn are_over(self, version: u64, incarnation: u64) -> bool {
        match self {
            Self::Over => true,
            Self::OverOncePassed => incarnation <= version,
            Self::Unknown => false,
        }
    }
}

/// How a view finds the counts of the branches its table holds, and which of its counts end with a
/// table that does not name them.
pub(super) struct ViewCounts<'a> {
    /// The view whose table it is.
    pub(super) view: ViewGeneration,
    /// The clock of the partition's domain.
    pub(super) clock: &'a DomainClockLifecycle,
    pub(super) former: &'a FormerViews,
    pub(super) unnamed: UnnamedLifetimes,
}

impl ViewCounts<'_> {
    /// The count of a branch of `key` that the partition's table names: the one it has on this node
    /// already, in the view's `entry` for the key or in another view, or a new one.
    pub(super) fn named(
        &self,
        key: &BranchKey,
        entry: Option<&BranchViewEntry>,
        incarnation: u64,
    ) -> BranchWork {
        if let Some(entry) = entry
            && let Some(work) = entry.work(incarnation)
        {
            return work.clone();
        }
        match self.former.work(key, incarnation) {
            Some(work) => work.clone(),
            None => BranchWork::new(key.clone(), incarnation, self.view, self.clock.clone()),
        }
    }

    /// The counts of `entry` that go on without a name in the partition's next table, which is at
    /// revision `version` and holds the lifetime `held` for the key. The table lets the key's other
    /// branches go, and `decisions` tells their counts.
    ///
    /// The table lets a branch go that the one before it held. One that no table of this partition
    /// has named here is let go only if this table would name it, because rows and parts can come
    /// from a branch that is newer than the table.
    pub(super) fn unnamed_by_table(
        &self,
        entry: Option<&BranchViewEntry>,
        held: Option<u64>,
        version: u64,
        decisions: &mut Vec<CountDecision>,
    ) -> BTreeMap<u64, BranchWork> {
        let mut awaited = BTreeMap::new();
        let Some(entry) = entry else {
            return awaited;
        };
        if let Some(DecidedBranch { decision, work }) = &entry.decided
            && held != Some(decision.incarnation)
        {
            decisions.push(CountDecision::Removed(work.clone()));
        }
        for (incarnation, work) in &entry.awaited {
            if held == Some(*incarnation) || work.is_removed() {
                continue;
            }
            if work.follows(self.view) || self.unnamed.are_over(version, *incarnation) {
                decisions.push(CountDecision::Removed(work.clone()));
            } else {
                awaited.insert(*incarnation, work.clone());
            }
        }
        awaited
    }
}

/// What a changed view tells the count of one branch.
#[derive(Debug)]
pub(super) enum CountDecision {
    /// The partition's table holds the branch.
    Held(BranchWork, BranchTableStanding),
    /// The partition's table does not hold the branch.
    Removed(BranchWork),
}

/// A view's next value, with what it tells the counts before a reader can load it.
pub(super) struct ChangedView {
    pub(super) view: BranchTableView,
    pub(super) decisions: Vec<CountDecision>,
}

impl BranchTableView {
    /// Replaces what this view knows about `key` and stores it under this very key: the key of an
    /// inherited branch names the external shard it came from last, which is no part of its
    /// identity.
    pub(super) fn set(&mut self, key: BranchKey, entry: BranchViewEntry) {
        if let Some(before) = self.branches.remove(&key)
            && before.decided.is_some()
        {
            self.held = self
                .held
                .checked_sub(1)
                .verified("the branch was counted when this view took it in");
        }
        if entry.decided.is_some() {
            self.held = self
                .held
                .checked_add(1)
                .assured("the branches are entries of one map in memory, so their count fits");
        }
        if !entry.is_empty() {
            self.branches.insert(key, entry);
        }
    }
}

/// Orders the changes of a partition's view on this node. Each change holds it while the next view is
/// made from the current one and stored, so that every branch keeps its one count and hears the
/// partition's decisions in their order.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        reason = "the next view is made from the one the change before it stored",
        key = "one installed partition on this node",
        bound = "one synchronous change of the view; the guard never crosses an await, and only \
                 the counts of the partition's branches are locked under it"
    )
)]
pub(super) struct ViewUpdates(blocking::Mutex<ViewUse>);

/// Whether this node goes by a view of a partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ViewUse {
    /// The view takes the news of its partition's owner, and the branches hear what its table says.
    Followed,
    /// Another view was installed in its place, or its partition epoch is over. The view stays as
    /// it is, and what its table says counts for no branch any more.
    GivenUp,
}

impl ViewUpdates {
    pub(super) fn new() -> Self {
        Self(blocking::Mutex::new(ViewUse::Followed))
    }

    /// Wait for the change in progress, and hold back the next one until the guard is dropped.
    /// `None` for a view that was given up, which changes no more.
    pub(super) fn begin(&self) -> Option<blocking::MutexGuard<'_, ViewUse>> {
        let used = self.0.lock();
        match *used {
            ViewUse::Followed => Some(used),
            ViewUse::GivenUp => None,
        }
    }

    /// Wait for the change in progress, so that the stored view carries every decision its counts
    /// have heard.
    pub(super) fn wait_out(&self) {
        drop(self.0.lock());
    }
}

impl ParametrizerPartitionService {
    /// How the counts tell this view from the others that name their branch.
    pub(super) fn view_generation(&self) -> ViewGeneration {
        ViewGeneration(self.generation)
    }

    /// Tell the counts what the partition decided, then let readers load the changed view. The
    /// caller holds the update of the view.
    pub(super) fn store_view(&self, changed: ChangedView) {
        let ChangedView { view, decisions } = changed;
        for decision in decisions {
            match decision {
                CountDecision::Held(work, standing) => self.tell_held(&work, standing),
                CountDecision::Removed(work) => work.let_go(self.view_generation()),
            }
        }
        self.view.store(StdArc::new(view));
    }

    /// Tell the count `work` that this view's table holds its branch as `standing`.
    fn tell_held(&self, work: &BranchWork, standing: BranchTableStanding) {
        let standing = match standing {
            BranchTableStanding::Living => BranchStanding::Living,
            BranchTableStanding::Released => BranchStanding::Released,
            BranchTableStanding::Draining => BranchStanding::Draining(self.finished.clone()),
        };
        work.decide(self.view_generation(), standing);
    }

    /// The view that the service of generation `next` begins with, which is installed after this
    /// one for the partition `subject`. The branches and what they have in motion here outlive this
    /// service, and what its table says of them stands until the table of the next one arrives.
    ///
    /// This node gives a view up once another owner has the partition in the same epoch. It goes by
    /// the view of an earlier epoch beside the next one, for the nodes that still run that epoch.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a partition's next service takes the branches over once, as it is installed"
        )
    )]
    pub(super) fn begin_next(
        &self,
        subject: &BranchPartitionSubject,
        next: ViewGeneration,
    ) -> BranchTableView {
        let mut used = self.view_updates.0.lock();
        let view = self.view.load();
        let is_replaced = self.subject == *subject;
        for work in view.branches.values().flat_map(BranchViewEntry::works) {
            if is_replaced {
                work.succeed(self.view_generation(), next);
            } else {
                work.share(self.view_generation(), next);
            }
        }
        if is_replaced {
            *used = ViewUse::GivenUp;
        }
        view.awaiting_its_table()
    }

    /// Give this view up: the cluster has retired its partition epoch, or the service was taken
    /// back. A branch that no other table on this node holds is over with it.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a view is given up once, as its partition epoch retires or its service is \
                      taken back"
        )
    )]
    pub(super) fn give_up(&self) {
        let mut used = self.view_updates.0.lock();
        *used = ViewUse::GivenUp;
        let view = self.view.load();
        for work in view.branches.values().flat_map(BranchViewEntry::works) {
            work.withdraw(self.view_generation());
        }
    }

    /// Go by this view again, because the service `installed` after this one is being taken back.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a change of the schedule that failed returns to each earlier view once"
        )
    )]
    pub(super) fn resume(&self, installed: Option<&Arc<Self>>) {
        {
            let mut used = self.view_updates.0.lock();
            *used = ViewUse::Followed;
            for entry in self.view.load().branches.values() {
                if let Some(installed) = installed {
                    // This view handed them on before its own table arrived.
                    for work in entry.awaited.values() {
                        work.share(installed.view_generation(), self.view_generation());
                    }
                }
                if let Some(DecidedBranch { decision, work }) = &entry.decided {
                    self.tell_held(work, decision.standing);
                }
            }
        }
        self.repeat_finished_branches();
    }

    /// What this node's view of the partition says about a lifetime it does not name.
    fn unnamed_lifetimes(&self) -> UnnamedLifetimes {
        if self.transition.is_some() {
            UnnamedLifetimes::Unknown
        } else if self.decides_here {
            UnnamedLifetimes::Over
        } else {
            UnnamedLifetimes::OverOncePassed
        }
    }

    pub(super) fn counts<'a>(&'a self, former: &'a FormerViews) -> ViewCounts<'a> {
        ViewCounts {
            view: self.view_generation(),
            clock: &self.clock,
            former,
            unnamed: self.unnamed_lifetimes(),
        }
    }

    /// Whether the scheduled owner's table, as this node holds it, says that `key`'s branch of
    /// `incarnation` is over.
    pub(super) fn table_ends(&self, key: &BranchKey, incarnation: u64) -> bool {
        let view = self.view.load();
        view.owner.as_ref() == Some(&self.scheduled_owner)
            && view.work(key, incarnation).is_none()
            && self.unnamed_lifetimes().are_over(view.version, incarnation)
    }

    /// Whether the partition's table, as this node holds it, names a later branch of `key`.
    pub(super) fn names_later_branch(&self, key: &BranchKey, incarnation: u64) -> bool {
        let view = self.view.load();
        view.entry(key)
            .is_some_and(|entry| entry.incarnation > incarnation)
    }

    /// Whether the layout this partition was installed with places `key` in it.
    pub(super) fn places(&self, key: &BranchKey) -> bool {
        match self.partitioning.unit_of(&Some(key.clone())) {
            Ok(unit) => unit == self.subject.unit,
            Err(_) => false,
        }
    }

    /// The count of a branch that is over, for a part of it that this node restored all the same.
    /// The part starts nothing before its unit ends it.
    pub(super) fn ended_work(&self, key: &BranchKey, incarnation: u64) -> BranchWork {
        BranchWork::removed(key.clone(), incarnation, self.clock.clone())
    }

    /// The count of a branch whose rows, or a part of it, came to this node before a table that
    /// names it. The view keeps the count beside what the table holds for the key, until a table
    /// says what became of the branch. `None` for a view that was given up, in which no table would
    /// find the count.
    pub(super) fn count_ahead(
        &self,
        key: &BranchKey,
        incarnation: u64,
        former: &FormerViews,
    ) -> Option<BranchWork> {
        let _updating = self.view_updates.begin()?;
        let current = self.view.load_full();
        // A table can have named the branch while this waited for its turn.
        if let Some(work) = current
            .work(key, incarnation)
            .or_else(|| former.work(key, incarnation))
        {
            return Some(work.clone());
        }
        let work = BranchWork::unnamed(key.clone(), incarnation, self.clock.clone());
        let mut view = BranchTableView::clone(&current);
        let entry = view.branches.entry(key.clone()).or_default();
        entry.awaited.insert(incarnation, work.clone());
        self.view.store(StdArc::new(view));
        Some(work)
    }
}
