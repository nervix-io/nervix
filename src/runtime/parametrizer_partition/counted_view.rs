//! How the branches of one node's partition view keep their counts of work in motion.
//!
//! Layer: data plane.
//!
//! - **Owns.** Finding a branch's one count on this node when the branch enters a view, keeping the
//!   count of a branch that no table has named here yet, what a changed view tells the counts, for
//!   how long a view's table has a say in its branches, and what the counts hear on a node that has
//!   no table.
//! - **Depends on.** The view's entries, the domain's clock and the counts.
//! - **Must not know.** The owner's registry, the interconnect, or what a count's holds travel with.
//!
//! The partition's owner brings its table to the nodes that follow it. Another node can hold
//! something of a branch as well: a record that waits at an entry point, or rows that a session has
//! yet to read. Whatever table such a node has, nobody keeps up to date. So it gives the table back
//! when the owner asks it about branches, and goes by what the question says of them.
//!
//! Nobody else has the count of a branch that no table names. So a handle on one is given out only
//! while the view that holds it cannot change, and the view can leave it out once nobody uses it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        data_plane,
        reason = "keeps one count per branch across the views of one node"
    )
)]

use std::collections::BTreeMap;

use nervix_branches::NodeWork;

use super::{
    expiry::NamedBranch, linked_branches::LinkedViewBranches, parts::BranchParts,
    table::TableSuccession, *,
};
use crate::runtime::{
    DomainClockLifecycle,
    branch_work::{BranchEnd, BranchStanding, BranchWork, ViewGeneration},
};

/// One key in this node's view of a partition. A lifetime of the key is in one of the two fields,
/// never in both.
#[derive(Debug, Clone, Default)]
pub(super) struct BranchViewEntry {
    /// The branch the partition's table holds for the key.
    pub(super) decided: Option<DecidedBranch>,
    /// The counts of the key's lifetimes that the table does not name, by their number. The rows of
    /// such a branch, or a part of it, came to this node before a table that names it, or the view
    /// was just installed in place of another one and its table has not arrived. Or the table has
    /// passed the branch, which is over then, and a part of it is here all the same.
    pub(super) awaited: BTreeMap<u64, BranchWork>,
    /// The parts this node runs for the key's branch, also while a removed branch's parts are
    /// still stopping or kept for a claimant. Present whenever `decided` is `Some`, and absent
    /// for keys kept only as unnamed work counts.
    pub(super) parts: Option<BranchParts>,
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
        parts: BranchParts,
    ) -> Self {
        Self {
            decided: Some(DecidedBranch { decision, work }),
            awaited,
            parts: Some(parts),
        }
    }

    pub(super) fn awaiting(awaited: BTreeMap<u64, BranchWork>, parts: Option<BranchParts>) -> Self {
        Self {
            decided: None,
            awaited,
            parts,
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.decided.is_none() && self.awaited.is_empty() && self.parts.is_none()
    }

    pub(super) fn decision(&self) -> Option<BranchTableEntry> {
        let decided = self.decided.as_ref()?;
        Some(decided.decision.clone())
    }

    pub(super) fn decision_ref(&self) -> Option<&BranchTableEntry> {
        Some(&self.decided.as_ref()?.decision)
    }

    /// The count of every lifetime of the key that this view knows.
    pub(super) fn works(&self) -> impl Iterator<Item = &BranchWork> {
        let decided = self.decided.iter().map(|decided| &decided.work);
        decided.chain(self.awaited.values())
    }

    /// Whether a lifetime of the key can be draining by the table that holds this entry. One that
    /// the table does not name can: the owner may have said so to a node without a table.
    pub(super) fn may_drain(&self) -> bool {
        let drains = match &self.decided {
            Some(decided) => decided.decision.standing == BranchTableStanding::Draining,
            None => false,
        };
        drains || !self.awaited.is_empty()
    }

    /// The entry without the counts that the table does not name and nobody uses.
    fn without_unused_counts(&self) -> Self {
        let mut awaited = BTreeMap::new();
        for (incarnation, work) in &self.awaited {
            if !work.is_unused() {
                awaited.insert(*incarnation, work.clone());
            }
        }
        Self {
            decided: self.decided.clone(),
            awaited,
            parts: self.parts.clone(),
        }
    }

    pub(super) fn work(&self, incarnation: u64) -> Option<&BranchWork> {
        match &self.decided {
            Some(decided) if decided.decision.incarnation == incarnation => Some(&decided.work),
            Some(_) | None => self.awaited.get(&incarnation),
        }
    }

    /// The key in a view installed after this one, which has no table yet. Any non-empty parts
    /// container stays with the key so the replacement service keeps the node's running branch
    /// parts across both owner and partition-epoch replacements.
    pub(super) fn awaiting_its_table(&self) -> Self {
        let mut awaited = self.awaited.clone();
        if let Some(DecidedBranch { decision, work }) = &self.decided {
            awaited.insert(decision.incarnation, work.clone());
        }
        let parts = self.parts.clone().filter(|parts| !parts.is_empty());
        Self::awaiting(awaited, parts)
    }
}

/// The other views on this node in which a branch can have been counted before a partition's table
/// named it: those of the partition's other epochs, and those of the parametrizer's other
/// partitions while its partition count changes.
#[derive(Default)]
pub(in crate::runtime) struct FormerViews(Vec<Arc<ParametrizerPartitionService>>);

impl FormerViews {
    pub(super) fn of(services: Vec<Arc<ParametrizerPartitionService>>) -> Self {
        Self(services)
    }

    /// The count one of the views has, for a caller that only reads it, or takes it into a view of
    /// its own.
    pub(super) fn work(&self, key: &BranchKey, incarnation: u64) -> Option<BranchWork> {
        self.0
            .iter()
            .find_map(|service| service.view.load().work(key, incarnation).cloned())
    }

    /// The count one of the views has, for whoever goes on to use it.
    pub(super) fn known_work(&self, key: &BranchKey, incarnation: u64) -> Option<BranchWork> {
        self.0
            .iter()
            .find_map(|service| service.known_work(key, incarnation))
    }
}

/// What a partition's table says about a lifetime of one of its keys that it does not name.
///
/// The partition numbers each lifetime by the revision of its table that creates it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum UnnamedLifetimes {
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
pub(in crate::runtime) struct ViewCounts<'a> {
    /// The view whose table it is.
    pub(in crate::runtime) view: ViewGeneration,
    /// The clock of the partition's domain.
    pub(in crate::runtime) clock: &'a DomainClockLifecycle,
    pub(in crate::runtime) former: &'a FormerViews,
    pub(in crate::runtime) unnamed: UnnamedLifetimes,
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
            Some(work) => work,
            None => BranchWork::new(key.clone(), incarnation, self.view, self.clock.clone()),
        }
    }

    /// The counts of `entry` that go on without a name in the partition's next table, which is at
    /// revision `version` and holds the lifetime `held` for the key. The table lets the key's other
    /// branches go, and `decisions` tells their counts, with how each branch ended.
    ///
    /// The table lets a branch go that the one before it held, and `succession` says what that
    /// means. One that no table of this partition has named here is let go only if this table would
    /// name it, because rows and parts can come from a branch that is newer than the table.
    pub(super) fn unnamed_by_table(
        &self,
        entry: Option<&BranchViewEntry>,
        held: Option<u64>,
        version: u64,
        succession: TableSuccession,
        decisions: &mut Vec<CountDecision>,
    ) -> BTreeMap<u64, BranchWork> {
        let mut awaited = BTreeMap::new();
        let Some(entry) = entry else {
            return awaited;
        };
        if let Some(DecidedBranch { decision, work }) = &entry.decided
            && held != Some(decision.incarnation)
        {
            decisions.push(CountDecision::Removed(
                work.clone(),
                succession.end_of(decision.incarnation),
            ));
        }
        for (incarnation, work) in &entry.awaited {
            if held == Some(*incarnation) || work.is_removed() {
                continue;
            }
            if work.follows(self.view) {
                decisions.push(CountDecision::Removed(
                    work.clone(),
                    succession.end_of(*incarnation),
                ));
            } else if self.unnamed.are_over(version, *incarnation) {
                decisions.push(CountDecision::Removed(work.clone(), BranchEnd::Unknown));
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
    /// The partition's table does not hold the branch, which ended like this as far as the table
    /// tells.
    Removed(BranchWork, BranchEnd),
}

/// A view's next value, with what it tells the counts before a reader can load it.
pub(in crate::runtime) struct ChangedView {
    pub(in crate::runtime) view: BranchTableView,
    pub(super) decisions: Vec<CountDecision>,
}

impl BranchTableView {
    /// What this node has in motion of each of `branches`, as this view counts it, or one of the
    /// `former` ones.
    pub(super) fn in_motion(
        &self,
        branches: &[NamedBranch],
        former: &FormerViews,
    ) -> Vec<NodeWork> {
        let mut in_motion = Vec::with_capacity(branches.len());
        for NamedBranch { key, incarnation } in branches {
            let counted = match self.work(key, *incarnation) {
                Some(work) => Some(work.clone()),
                None => former.work(key, *incarnation),
            };
            in_motion.push(match counted {
                Some(work) => work.read(),
                None => NodeWork::UNKNOWN,
            });
        }
        in_motion
    }

    /// This view without the owner's table, which nobody keeps up to date on this node. The entries
    /// go on showing what the table said last.
    fn without_table(&self) -> Self {
        Self {
            owner: None,
            heard: self.heard_once_more(),
            ..self.clone()
        }
    }

    /// Keep `work` as the count of a lifetime of `key` that the table does not name.
    fn await_name(&mut self, key: &BranchKey, work: BranchWork) {
        let entry = self.branches.entry_unordered_mut(key.clone());
        entry.awaited.insert(work.incarnation(), work);
    }

    /// Whether the owner's table has come as far as `branch` and does not name it.
    fn has_passed(&self, branch: &NamedBranch) -> bool {
        let NamedBranch { key, incarnation } = branch;
        let named = self.entry(key).map(|entry| entry.incarnation);
        named != Some(*incarnation) && *incarnation <= self.version
    }

    /// How many keys this view keeps only for counts that the table does not name.
    fn unnamed_keys(&self) -> usize {
        self.branches
            .entries_len()
            .checked_sub(self.branches.len())
            .verified("each branch the table holds has an entry in the map")
    }

    /// This view as the start of one with a further count that the table does not name.
    ///
    /// A table ends the counts it has passed, but no table does while the partition count changes,
    /// and a node that does not follow the owner gets none. Such a node goes on counting each
    /// branch whose rows its sessions read. So the counts that nobody uses are left out here. That
    /// looks at every key, so it waits until those that are kept only for counts are as many as the
    /// branches of the table, and twice as many as were left the last time.
    fn before_a_further_count(&self) -> Self {
        let held = self.branches.len();
        if self.unnamed_keys() < self.next_sweep.max(held) {
            return self.clone();
        }
        // A map of its own. One that is changed in place copies the handles beside each changed
        // key, and a count with a second handle looks used.
        let mut swept = Self {
            branches: LinkedViewBranches::with_sorted_of(&self.branches),
            released: self.released,
            version: self.version,
            owner: self.owner.clone(),
            heard: self.heard,
            next_sweep: 0,
            departures: self.departures.clone(),
            start: self.start,
        };
        for (key, entry) in self.branches.iter() {
            let entry = entry.without_unused_counts();
            if !entry.is_empty() {
                swept.branches.insert_entry_only(key.clone(), entry);
            }
        }
        swept.next_sweep = swept
            .unnamed_keys()
            .checked_mul(2)
            .assured("the keys are entries of one map in memory, so twice their count fits");
        swept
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

    /// Wait for the change in progress, and hold back the next one until the guard is dropped,
    /// whether or not this node still goes by the view.
    pub(super) fn hold(&self) -> blocking::MutexGuard<'_, ViewUse> {
        self.0.lock()
    }

    /// Wait for the change in progress, so that the stored view carries every decision its counts
    /// have heard.
    pub(super) fn wait_out(&self) {
        drop(self.hold());
    }
}

impl ParametrizerPartitionService {
    /// How the counts tell this view from the others that name their branch.
    pub(super) fn view_generation(&self) -> ViewGeneration {
        ViewGeneration(self.generation)
    }

    /// Tell the counts what the partition decided, then let readers load the changed view. The
    /// caller holds the update of the view and notifies relay parts via the returned step after
    /// releasing the lock.
    pub(super) fn store_view(&self, changed: ChangedView) -> ViewStep {
        let ChangedView { view, decisions } = changed;
        for decision in decisions {
            match decision {
                CountDecision::Held(work, standing) => self.tell_held(&work, standing),
                CountDecision::Removed(work, end) => work.let_go(self.view_generation(), end),
            }
        }
        let previous = self.view.load_full();
        let next = StdArc::new(view);
        self.view.store(next.clone());
        let sequence = self.next_relay_decision();
        ViewStep {
            previous,
            next,
            sequence,
            should_tell: !self.is_superseded(),
        }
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
        order: BranchKeyOrder,
        next: ViewGeneration,
    ) -> BranchTableView {
        let is_replaced = self.subject == *subject;
        let begun = {
            let mut used = self.view_updates.0.lock();
            let view = self.view.load();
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
            view.awaiting_its_table(order)
        };
        if is_replaced {
            // Whoever waits for news of this view gets none any more.
            self.announce_view();
        }
        begun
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
        {
            let mut used = self.view_updates.0.lock();
            *used = ViewUse::GivenUp;
            let view = self.view.load();
            for work in view.branches.values().flat_map(BranchViewEntry::works) {
                work.withdraw(self.view_generation());
            }
        }
        self.announce_view();
    }

    /// Go by this view again, because the service `installed` after this one is being taken back.
    /// Also adopts any branch parts `installed`'s view held so running parts stay with their
    /// branches across rollback.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            lifecycle,
            reason = "a change of the schedule that failed returns to each earlier view once"
        )
    )]
    pub(super) fn resume(&self, installed: Option<&Arc<Self>>) {
        let mut step = None;
        self.superseded.store(false, Ordering::Release);
        {
            let mut used = self.view_updates.0.lock();
            *used = ViewUse::Followed;
            self.superseded.store(false, Ordering::Release);
            let view = self.view.load_full();
            for entry in view.branches.values() {
                if let Some(installed) = installed {
                    // What this view knew of a branch without a table went to the one after it.
                    for work in entry.works() {
                        work.share(installed.view_generation(), self.view_generation());
                    }
                }
                if view.owner.is_some()
                    && let Some(DecidedBranch { decision, work }) = &entry.decided
                {
                    self.tell_held(work, decision.standing);
                }
            }
            if let Some(installed) = installed {
                let installed_seq = installed.relay_decisions.load(Ordering::Acquire);
                let sequence = self.advance_relay_decision_past(installed_seq);
                let inherited = installed.view.load_full();
                let mut next = BranchTableView::clone(&view);
                if next.branches.adopt_parts(&inherited.branches) {
                    let next = StdArc::new(next);
                    self.view.store(next.clone());
                    step = Some(ViewStep {
                        previous: inherited,
                        next,
                        sequence,
                        should_tell: true,
                    });
                }
            }
        }
        if let Some(step) = step {
            step.tell_all_relay_parts();
            self.announce_view();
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
            && view
                .work(key, incarnation)
                .is_none_or(BranchWork::is_removed)
            && self.unnamed_lifetimes().are_over(view.version, incarnation)
    }

    /// Whether the scheduled owner's table, as this node holds it, names a later branch of `key`.
    pub(super) fn names_later_branch(&self, key: &BranchKey, incarnation: u64) -> bool {
        let view = self.view.load();
        view.owner.as_ref() == Some(&self.scheduled_owner)
            && view
                .entry(key)
                .is_some_and(|entry| entry.incarnation > incarnation)
    }

    /// Whether the layout this partition was installed with places `key` in it.
    pub(super) fn places(&self, key: &BranchKey) -> bool {
        match self.partitioning.unit_of(&Some(key.clone())) {
            Ok(unit) => unit == self.subject.unit,
            Err(_) => false,
        }
    }

    /// The count of a branch that is over, for a session that has yet to read rows of it.
    pub(super) fn ended_work(&self, key: &BranchKey, incarnation: u64) -> BranchWork {
        BranchWork::removed(key.clone(), incarnation, self.clock.clone())
    }

    /// The count of a branch that this node's table has passed, for a part of it that this node
    /// restored all the same. The part starts nothing before its unit ends it. `None` for a view
    /// that was given up.
    ///
    /// The table can be outdated without this node knowing. So the view keeps the count, and the
    /// part goes on with it if the owner's present table names the branch after all.
    pub(super) fn count_outlived_part(
        &self,
        key: &BranchKey,
        incarnation: u64,
    ) -> Option<BranchWork> {
        let _updating = self.view_updates.begin()?;
        let current = self.view.load_full();
        // Another part of the branch can have the count already, or a table has named it just now.
        if let Some(work) = current.work(key, incarnation) {
            return Some(work.clone());
        }
        Some(self.keep_count(&current, key, self.ended_work(key, incarnation)))
    }

    /// The count of `key`'s branch of `incarnation`, when the last table this node had of the
    /// partition holds the branch.
    pub(super) fn decided_work(&self, key: &BranchKey, incarnation: u64) -> Option<BranchWork> {
        let view = self.view.load();
        let DecidedBranch { decision, work } = view.branches.get(key)?.decided.as_ref()?;
        if decision.incarnation != incarnation {
            return None;
        }
        Some(work.clone())
    }

    /// The count of `key`'s branch of `incarnation`, when this view knows that lifetime, for whoever
    /// goes on to use it.
    pub(super) fn known_work(&self, key: &BranchKey, incarnation: u64) -> Option<BranchWork> {
        if let Some(work) = self.decided_work(key, incarnation) {
            return Some(work);
        }
        self.view.load().work(key, incarnation)?;
        let _unchanged = self.view_updates.hold();
        self.view.load().work(key, incarnation).cloned()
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
        // No view waits for the turn of another one while it has its own, so these come first.
        let counted_before = former.known_work(key, incarnation);
        let _updating = self.view_updates.begin()?;
        let current = self.view.load_full();
        // A table can have named the branch while this waited for its turn.
        if let Some(work) = current.work(key, incarnation) {
            return Some(work.clone());
        }
        if counted_before.is_some() {
            return counted_before;
        }
        Some(self.count_unnamed(&current, key, incarnation))
    }

    /// The count by which a session on this node learns that the branch of its rows takes nothing
    /// new any more: the one the node has of the branch, or else a new one. `None` for a view that
    /// was given up.
    ///
    /// A node without the owner's table hears when a branch drains, but not when it lives again, as
    /// it does once its partition has another owner. So a count that heard of a drain and that
    /// nobody uses makes room for a new one there. If the branch does drain, the node that sent the
    /// rows says so once they are here.
    pub(super) fn count_for_readers(
        &self,
        key: &BranchKey,
        incarnation: u64,
        former: &FormerViews,
    ) -> Option<BranchWork> {
        let counted_before = former.known_work(key, incarnation);
        let _updating = self.view_updates.begin()?;
        let current = self.view.load_full();
        if let Some(work) = current.work(key, incarnation) {
            let is_decided = current
                .entry(key)
                .is_some_and(|entry| entry.incarnation == incarnation);
            if is_decided || work.is_living() || !work.is_unused() {
                return Some(work.clone());
            }
        } else if let Some(work) = counted_before
            && work.is_living()
        {
            return Some(work);
        }
        Some(self.count_unnamed(&current, key, incarnation))
    }

    /// Begin a count for `key`'s branch of `incarnation`, which the table of `current`, this view,
    /// does not name. The caller holds the update of the view.
    fn count_unnamed(
        &self,
        current: &BranchTableView,
        key: &BranchKey,
        incarnation: u64,
    ) -> BranchWork {
        let work = BranchWork::unnamed(key.clone(), incarnation, self.clock.clone());
        self.keep_count(current, key, work)
    }

    /// Keep `work` in the view as the count of a branch of `key` that the table of `current`, this
    /// view, does not name. The caller holds the update of the view.
    fn keep_count(
        &self,
        current: &BranchTableView,
        key: &BranchKey,
        work: BranchWork,
    ) -> BranchWork {
        let mut view = current.before_a_further_count();
        view.await_name(key, work.clone());
        self.view.store(StdArc::new(view));
        work
    }

    /// What this node has in motion of `branches`, which live, for an owner that does not count this
    /// node among its followers.
    ///
    /// The owner's word that a branch lives opens no count again that heard of the branch's end,
    /// because it can be the older one. `None` for a view that was given up.
    pub(super) fn work_of_living(
        &self,
        branches: &[NamedBranch],
        former: &FormerViews,
    ) -> Option<Vec<NodeWork>> {
        self.answer_without_table(|view| view.in_motion(branches, former))
    }

    /// [`Self::work_of_living`] for branches that take nothing new any more. From this answer on,
    /// nothing starts in them on this node.
    pub(super) fn work_of_draining(
        &self,
        branches: &[NamedBranch],
        former: &FormerViews,
    ) -> Option<Vec<NodeWork>> {
        self.answer_without_table(|view| {
            let mut in_motion = Vec::with_capacity(branches.len());
            for branch in branches {
                in_motion.push(self.close_branch(view, branch, former));
            }
            in_motion
        })
    }

    /// Take the word of a node that sent rows of `branches` here: they take nothing new any more.
    ///
    /// A node that has the owner's table goes by that instead, for each branch which the table names
    /// or has yet to come to. What the table has passed is over as a rule, and this node knows so
    /// by itself. It does not while the partition count changes, because the branch can still be in
    /// another partition then.
    pub(super) fn hear_of_ending(&self, branches: &[NamedBranch], former: &FormerViews) {
        let Some(_updating) = self.view_updates.begin() else {
            return;
        };
        let current = self.view.load_full();
        let has_table = current.owner.is_some();
        let mut view = if has_table {
            BranchTableView::clone(&current)
        } else {
            current.without_table()
        };
        for branch in branches {
            if has_table && !current.has_passed(branch) {
                continue;
            }
            self.close_branch(&mut view, branch, former);
        }
        self.view.store(StdArc::new(view));
    }

    /// Give back whatever table this node has of the partition, and return what `answer` finds in
    /// the view then. `None` for a view that was given up.
    ///
    /// The node read such a table by itself, or has it of an owner that started again since, and
    /// nobody corrects it. What it said of the branches stands until somebody knows better, but
    /// nothing new goes by it: an entry point here asks the owner for a place next, and follows its
    /// table from then on. A table that this node is reading right now can be older than what the
    /// owner said with its question, so that one is read again.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies one synchronous look at the counts of \
                                   the branches it was asked about, under the update of the view")
    )]
    fn answer_without_table(
        &self,
        answer: impl FnOnce(&mut BranchTableView) -> Vec<NodeWork>,
    ) -> Option<Vec<NodeWork>> {
        let had_table;
        let in_motion;
        {
            let _updating = self.view_updates.begin()?;
            let current = self.view.load_full();
            had_table = current.owner.is_some();
            if had_table {
                for entry in current.branches.values() {
                    if let Some(DecidedBranch { work, .. }) = &entry.decided {
                        work.outdate(self.view_generation());
                    }
                }
            }
            let mut view = current.without_table();
            in_motion = answer(&mut view);
            self.view.store(StdArc::new(view));
        }
        if had_table {
            self.announce_view();
        }
        Some(in_motion)
    }

    /// Have the count this node has of `branch`, if any, hear that the branch takes nothing new any
    /// more, and return what the branch has in motion here then. A branch without a count has
    /// nothing here, and gets none. The caller stores `view`, this service's next one.
    fn close_branch(
        &self,
        view: &mut BranchTableView,
        branch: &NamedBranch,
        former: &FormerViews,
    ) -> NodeWork {
        let NamedBranch { key, incarnation } = branch;
        if view.work(key, *incarnation).is_none()
            && let Some(work) = former.work(key, *incarnation)
        {
            // Whoever looks for finished branches of this partition looks in this view.
            view.await_name(key, work);
        }
        match view.work(key, *incarnation) {
            Some(work) => work.close(self.view_generation(), &self.finished),
            None => NodeWork {
                draining: true,
                ..NodeWork::UNKNOWN
            },
        }
    }

    /// Count input for `key`'s branch if the last table this node had of the partition holds one
    /// that lives, and nobody has said since that it takes nothing new.
    pub(super) fn count_input_by_last_table(&self, key: &BranchKey) -> Option<BranchHold> {
        if let Some(hold) = self.view.load().living(key)?.start(WorkOrigin::Accepted) {
            return Some(hold);
        }
        // The partition ended the branch after the view was loaded, and can have the key's next one
        // already.
        self.view_updates.wait_out();
        self.view.load().living(key)?.start(WorkOrigin::Accepted)
    }

    /// The count of `key`'s branch, if the scheduled owner's table, as this node holds it, says
    /// that the branch drains. A view that was given up hears of nothing any more, so it has no
    /// table to go by.
    pub(super) fn draining_branch(&self, key: &BranchKey) -> Option<BranchWork> {
        let _updating = self.view_updates.begin()?;
        let view = self.view.load();
        if view.owner.as_ref() != Some(&self.scheduled_owner) {
            return None;
        }
        view.draining(key).cloned()
    }
}
