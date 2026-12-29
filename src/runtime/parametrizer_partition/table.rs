//! What the owner of a partition decided for its branches, as it publishes them.
//!
//! Layer: data plane.
//!
//! - **Owns.** The table a partition's owner publishes and the view a cluster node keeps of it: what
//!   was decided for each branch, which copies of it the owner still has to have forgotten, the
//!   number of released branches, and how a view takes a published change or a complete table
//!   while keeping this node's branch work counts.
//! - **Depends on.** One table's linked branches, branch work views, the change and table records
//!   owners send their followers, and what a view notes of the branches that left while the
//!   partition count changes.
//! - **Must not know.** How a branch is found or sorted, what makes an owner decide about one, how a
//!   change travels, what a read looks for, or Plexus text.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use meticulous::OptionExt as _;
use nervix_interconnect::{
    BranchDecisionKind, BranchTableEntryWire, BranchTablePublication, BranchTableStanding,
};
use nervix_models::{ClusterNodeName, RemoteBranchKey};
use nervix_primitives::sync::Arc;

use super::{
    counted_view::{BranchViewEntry, ChangedView, CountDecision, DecidedBranch, ViewCounts},
    linked_branches::LinkedBranches,
    moving_branches::Departures,
    owed_forgets::OwedForget,
};
use crate::runtime::{
    BranchKey,
    branch_key_order::{BranchKeyOrder, OrderedBranchKey},
    branch_work::BranchWork,
    partition_claims::GivenKey,
};

/// What the owner decided for one branch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(in crate::runtime) struct BranchTableEntry {
    pub(in crate::runtime) incarnation: u64,
    pub(in crate::runtime) standing: BranchTableStanding,
    /// The copies of a branch this owner took over, until the partitions that have them confirm
    /// that they forgot the branch. The branch stays here at least until then. Only an owner in a
    /// partition transition reads it.
    pub(super) pending_forget: Option<Arc<OwedForget>>,
    /// The claimant a partition already gave this branch to, kept on the table entry while a
    /// restored or staged swap transition waits to publish its holdings.
    pub(super) staged_given: Option<GivenKey>,
    /// Whether this node owned or followed the table as the branch came into it. One that came with a
    /// stored registry or a complete table may have been in it for long, and what happened to it
    /// before is unknown.
    pub(super) witnessed: bool,
}

impl BranchTableEntry {
    /// A branch that takes input, whose table says nothing else about it.
    pub(super) fn living(incarnation: u64) -> Self {
        Self {
            incarnation,
            standing: BranchTableStanding::Living,
            pending_forget: None,
            staged_given: None,
            witnessed: false,
        }
    }

    pub(in crate::runtime) fn is_living(&self) -> bool {
        self.standing == BranchTableStanding::Living
    }

    pub(super) fn is_released(&self) -> bool {
        self.standing == BranchTableStanding::Released
    }
}

/// The complete table of one partition's owner, as read from it or copied on its own node.
#[derive(Clone)]
pub(in crate::runtime) struct OwnersTable {
    pub(in crate::runtime) owner: ClusterNodeName,
    pub(in crate::runtime) table: BranchTable,
}

/// The owner's immutable publication. Only the owner constructs its next value.
#[derive(Clone)]
pub(in crate::runtime) struct BranchTable {
    pub(in crate::runtime) branches: LinkedBranches<BranchTableEntry>,
    /// How many of `branches` were released to another partition. Only a partition transition
    /// releases a branch, so an owner that counts them asks about single branches only while one
    /// lasts.
    released: usize,
    pub(in crate::runtime) version: u64,
}

impl BranchTable {
    pub(super) fn empty(order: BranchKeyOrder) -> Self {
        Self {
            branches: LinkedBranches::empty(order),
            released: 0,
            version: 0,
        }
    }

    /// `key` in this table's order, or nothing when its parametrizer declares other key fields.
    pub(in crate::runtime) fn ordered(&self, key: BranchKey) -> Option<OrderedBranchKey> {
        self.branches.order().ordered(key)
    }

    pub(super) fn entry(&self, key: &BranchKey) -> Option<BranchTableEntry> {
        self.branches.get(key).cloned()
    }

    /// How many branches the partition holds, those that drain included. One it released to another
    /// partition lives on there.
    pub(super) fn held(&self) -> usize {
        self.branches
            .len()
            .checked_sub(self.released)
            .verified("the released branches are counted among those in the table")
    }

    /// Whether a claimant took the branch of `key` over, so that it only waits to be forgotten.
    pub(super) fn is_released(&self, key: &BranchKey) -> bool {
        self.released > 0
            && self
                .branches
                .get(key)
                .is_some_and(BranchTableEntry::is_released)
    }

    /// The copies of the branch of `key` that other partitions have yet to forget.
    pub(super) fn owed_forget(&self, key: &BranchKey) -> Option<&Arc<OwedForget>> {
        self.branches.get(key)?.pending_forget.as_ref()
    }

    /// Whether the owner began with the branch of `key`.
    pub(super) fn is_restored(&self, key: &BranchKey) -> bool {
        self.entry(key).is_some_and(|entry| !entry.witnessed)
    }

    /// Changes which copies of the branch of `key` other partitions have yet to forget.
    pub(super) fn owe_forget(&mut self, key: &BranchKey, owed: Option<Arc<OwedForget>>) {
        self.branches
            .get_mut(key)
            .verified("whoever changes what is owed for a branch found it in this table")
            .pending_forget = owed;
    }

    /// Remembers a key's handed-over claimant on its table entry while a restored or staged
    /// transition waits to publish its holdings.
    pub(super) fn stage_given(&mut self, key: &BranchKey, given: GivenKey) {
        self.branches
            .get_mut(key)
            .verified("whoever stages a given branch found it in this table")
            .staged_given = Some(given);
    }

    /// Yields every `(key, given)` pair staged on this table's entries, clearing the staged mark
    /// as each entry is consumed.
    pub(super) fn take_staged_given(&mut self) -> impl Iterator<Item = (BranchKey, GivenKey)> + '_ {
        self.branches
            .iter_mut()
            .filter_map(|(key, entry)| entry.staged_given.take().map(|given| (key.clone(), given)))
    }

    /// Withdraws the mark that the partitions `owed` names have yet to forget the branch of `key`,
    /// unless the table owes another forget for it by now.
    pub(super) fn confirm_forgotten(&mut self, key: &BranchKey, owed: &Arc<OwedForget>) {
        if let Some(entry) = self.branches.get_mut(key)
            && entry.pending_forget.as_ref() == Some(owed)
        {
            entry.pending_forget = None;
        }
    }

    /// Adds the branch that begins its lifetime `incarnation` under `key`.
    pub(super) fn admit(
        &mut self,
        key: OrderedBranchKey,
        incarnation: u64,
        pending_forget: Option<Arc<OwedForget>>,
    ) {
        let mut entry = BranchTableEntry::living(incarnation);
        entry.pending_forget = pending_forget;
        entry.witnessed = true;
        self.enter(key, entry);
    }

    /// Adds the branch of `key` that the owner began with, in its lifetime `incarnation`.
    pub(super) fn restore(&mut self, key: OrderedBranchKey, incarnation: u64) {
        self.enter(key, BranchTableEntry::living(incarnation));
    }

    fn enter(&mut self, key: OrderedBranchKey, entry: BranchTableEntry) {
        let replaced = self.branches.insert(key, entry);
        self.uncount_released(replaced.as_ref());
    }

    /// Marks the branch of `key` as released to a claimant partition.
    pub(super) fn release(&mut self, key: &BranchKey) {
        if let Some(entry) = self.branches.get_mut(key)
            && !entry.is_released()
        {
            entry.standing = BranchTableStanding::Released;
            self.released = self
                .released
                .checked_add(1)
                .verified("the table counts at most its own entries");
        }
    }

    /// Marks the branch of `key` as draining for expiry (it still belongs to this partition and
    /// counts toward its limit until removed).
    pub(super) fn drain_for_expiry(&mut self, key: &BranchKey) {
        if let Some(entry) = self.branches.get_mut(key) {
            let was_released = entry.is_released();
            entry.standing = BranchTableStanding::Draining;
            if was_released {
                self.released = self
                    .released
                    .checked_sub(1)
                    .verified("the entry was counted when it was released");
            }
        }
    }

    pub(super) fn remove(&mut self, key: &BranchKey) -> Option<BranchTableEntry> {
        let removed = self.branches.remove(key);
        self.uncount_released(removed.as_ref());
        removed
    }

    /// Forgets that the branch `gone` was released, when it was, after it left the table.
    fn uncount_released(&mut self, gone: Option<&BranchTableEntry>) {
        if gone.is_some_and(BranchTableEntry::is_released) {
            self.released = self
                .released
                .checked_sub(1)
                .verified("the entry was counted when it was released");
        }
    }

    /// Stores `key` in place of the equal one, whose external origin it replaces.
    pub(super) fn replace_key(&mut self, key: OrderedBranchKey) {
        let entry = self
            .entry(key.key())
            .verified("the registry replaced the origin of a branch this table holds");
        self.branches
            .replace(key, entry)
            .verified("the table held the branch in the step above");
    }

    /// The table at `version` whose branches are `entries`, in `order`, or nothing when one of them
    /// has no key of the parametrizer.
    pub(in crate::runtime) fn from_wire(
        order: BranchKeyOrder,
        version: u64,
        entries: Vec<BranchTableEntryWire>,
    ) -> Option<Self> {
        let mut table = Self::empty(order);
        for held in entries {
            let key = BranchKey::from_remote_key(held.key).ok().flatten()?;
            let ordered = table.ordered(key)?;
            let mut entry = BranchTableEntry::living(held.incarnation);
            entry.standing = held.standing;
            let released = entry.is_released();
            let replaced = table.branches.insert(ordered, entry);
            table.uncount_released(replaced.as_ref());
            if released {
                table.released = table
                    .released
                    .checked_add(1)
                    .verified("the table counts at most its own entries");
            }
        }
        table.version = version;
        Some(table)
    }
}

/// The one view this cluster node keeps of a partition's published table, together with this node's
/// work counts for its branches. It has no eviction method and receives only the owner's typed
/// decisions or its complete resynchronization.
#[derive(Clone)]
pub(in crate::runtime) struct BranchTableView {
    pub(super) branches: LinkedBranches<BranchViewEntry>,
    /// How many decided entries in `branches` currently stand as `Released`.
    pub(super) released: usize,
    pub(in crate::runtime) version: u64,
    pub(super) owner: Option<ClusterNodeName>,
    /// How often the owner's news or a lack of a table changed this view. Only rises, so a task
    /// that read a complete table tells whether the view heard from the owner since it began.
    pub(super) heard: u64,
    /// When the next sweep of unused unnamed branch counts runs.
    pub(super) next_sweep: usize,
    /// The branches that left the partition and may go on in another one. Only while the partition
    /// count changes.
    pub(super) departures: Option<Departures>,
}

impl BranchTableView {
    /// The view of a node that no table of the partition's owner has reached.
    pub(in crate::runtime) fn empty(order: BranchKeyOrder) -> Self {
        Self {
            branches: LinkedBranches::empty(order),
            released: 0,
            version: 0,
            owner: None,
            heard: 0,
            next_sweep: 0,
            departures: None,
        }
    }

    /// Whether this view currently names any branch as released to another partition.
    pub(super) fn has_released(&self) -> bool {
        self.released > 0
    }

    pub(in crate::runtime) fn len(&self) -> usize {
        self.branches.len()
    }

    pub(in crate::runtime) fn entry(&self, key: &BranchKey) -> Option<BranchTableEntry> {
        self.branches.get(key)?.decision()
    }

    /// The branch of `key` if the table still holds it (living or draining), rather than having
    /// released it to another partition.
    pub(super) fn kept(&self, key: &BranchKey) -> Option<BranchTableEntry> {
        self.entry(key).filter(|entry| !entry.is_released())
    }

    /// `key` as the table lists it, which also knows what external partition an inherited key came
    /// from. Returns nothing for keys kept only as unnamed counts.
    pub(in crate::runtime) fn listed_key(&self, key: &BranchKey) -> Option<&BranchKey> {
        let (listed, entry) = self.branches.get_key_value(key)?;
        entry.decided.as_ref()?;
        Some(listed)
    }

    /// The order in which this table keeps its branches.
    pub(in crate::runtime) fn order(&self) -> &BranchKeyOrder {
        self.branches.order()
    }

    /// The keys of the table's decided branches, in the order of the table.
    pub(in crate::runtime) fn keys(&self) -> impl Iterator<Item = &BranchKey> {
        self.branches.keys()
    }

    /// Every decided branch beside its entry, in no order a caller may rely on.
    pub(in crate::runtime) fn decided(
        &self,
    ) -> impl Iterator<Item = (&BranchKey, BranchTableEntry)> {
        self.branches
            .iter()
            .filter_map(|(key, entry)| Some((key, entry.decision()?)))
    }

    /// The count of what `key`'s branch of `incarnation` has in motion on this node, when this
    /// view knows that lifetime.
    pub(super) fn work(&self, key: &BranchKey, incarnation: u64) -> Option<&BranchWork> {
        self.branches.get(key)?.work(incarnation)
    }

    /// The count of `key`'s branch, if the table holds one that takes input.
    pub(in crate::runtime) fn living(&self, key: &BranchKey) -> Option<&BranchWork> {
        self.held_as(key, BranchTableStanding::Living)
    }

    /// The count of `key`'s branch, if the table holds one that drains.
    pub(super) fn draining(&self, key: &BranchKey) -> Option<&BranchWork> {
        self.held_as(key, BranchTableStanding::Draining)
    }

    /// The count of `key`'s branch, if the table holds one of this `standing`.
    pub(super) fn held_as(
        &self,
        key: &BranchKey,
        standing: BranchTableStanding,
    ) -> Option<&BranchWork> {
        let DecidedBranch { decision, work } = self.branches.get(key)?.decided.as_ref()?;
        (decision.standing == standing).then_some(work)
    }

    /// A change's key in this view's order, or nothing when it is no key of the parametrizer.
    fn decoded(&self, key: RemoteBranchKey) -> Option<OrderedBranchKey> {
        let key = BranchKey::from_remote_key(key).ok().flatten()?;
        self.branches.order().ordered(key)
    }

    pub(super) fn heard_once_more(&self) -> u64 {
        self.heard
            .checked_add(1)
            .assured("a view changes far fewer than 2^64 times")
    }

    /// Replaces what this view knows about `key` for a decided branch.
    fn set_decided(&mut self, key: OrderedBranchKey, entry: BranchViewEntry) {
        self.branches.insert(key, entry);
    }

    /// Replaces what this view knows about `key` when the table no longer names it.
    fn set_undecided(&mut self, key: BranchKey, entry: BranchViewEntry) {
        if entry.is_empty() {
            self.branches.remove_any(&key);
        } else {
            self.branches.set_unordered(key, entry);
        }
    }

    /// This view after `publication`, or nothing when the change does not lead on from this view.
    /// A view at another revision than the one the change follows either missed a change before it
    /// or already has it.
    pub(super) fn apply(
        &self,
        publication: &BranchTablePublication,
        counts: &ViewCounts<'_>,
    ) -> Option<ChangedView> {
        if publication.follows != self.version {
            return None;
        }
        let mut view = self.clone();
        let mut decisions = Vec::with_capacity(publication.changes.len());
        for change in &publication.changes {
            let key = view.decoded(change.key.clone())?;
            match change.kind {
                BranchDecisionKind::Create => {
                    let before = view.branches.get(key.key());
                    let was_released = before
                        .and_then(BranchViewEntry::decision)
                        .is_some_and(|decision| decision.is_released());
                    let work = counts.named(key.key(), before, change.incarnation);
                    let awaited = counts.unnamed_by_table(
                        before,
                        Some(change.incarnation),
                        publication.version,
                        &mut decisions,
                    );
                    let mut decision = BranchTableEntry::living(change.incarnation);
                    decision.witnessed = true;
                    if let Some(departures) = &mut view.departures {
                        departures.take_back(key.key(), change.incarnation);
                    }
                    decisions.push(CountDecision::Held(work.clone(), decision.standing));
                    view.set_decided(key, BranchViewEntry::holding(decision, work, awaited));
                    if was_released {
                        view.released = view
                            .released
                            .checked_sub(1)
                            .verified("the view counted the entry when it was released");
                    }
                }
                BranchDecisionKind::Keep => {
                    // The key of an inherited branch names the external shard it came from last,
                    // which is no part of its identity, so the entry is stored under the new key.
                    let kept = view.branches.get(key.key())?.clone();
                    if kept.decision()?.incarnation != change.incarnation {
                        return None;
                    }
                    view.branches.replace(key, kept);
                }
                BranchDecisionKind::Release | BranchDecisionKind::Drain => {
                    let (was_released, now_released) = {
                        let DecidedBranch { decision, work } =
                            view.branches.get_mut(key.key())?.decided.as_mut()?;
                        if decision.incarnation != change.incarnation {
                            return None;
                        }
                        let was_released = decision.is_released();
                        decision.standing = if change.kind == BranchDecisionKind::Drain {
                            BranchTableStanding::Draining
                        } else {
                            // What the branch has in motion here goes on, and the partition that
                            // claims the key decides about the branch next.
                            BranchTableStanding::Released
                        };
                        decisions.push(CountDecision::Held(work.clone(), decision.standing));
                        (was_released, decision.is_released())
                    };
                    match (was_released, now_released) {
                        (false, true) => {
                            view.released = view
                                .released
                                .checked_add(1)
                                .verified("the view counts at most its own entries");
                        }
                        (true, false) => {
                            view.released = view
                                .released
                                .checked_sub(1)
                                .verified("the view counted the entry when it was released");
                        }
                        (false, false) | (true, true) => {}
                    }
                }
                BranchDecisionKind::Remove => {
                    let Some(held) = view.entry(key.key()) else {
                        continue;
                    };
                    if held.incarnation != change.incarnation {
                        continue;
                    }
                    let awaited = counts.unnamed_by_table(
                        view.branches.get(key.key()),
                        None,
                        publication.version,
                        &mut decisions,
                    );
                    view.set_undecided(key.key().clone(), BranchViewEntry::awaiting(awaited));
                    if held.is_released() {
                        view.released = view
                            .released
                            .checked_sub(1)
                            .verified("the view counted the entry when it was released");
                        // A branch is released only where another partition may have taken it over.
                        if let Some(departures) = &mut view.departures {
                            departures.note(key, held.incarnation);
                        }
                    }
                }
            }
        }
        view.version = publication.version;
        view.heard = self.heard_once_more();
        Some(ChangedView { view, decisions })
    }

    /// This view brought to the owner's complete table `followed`, carrying forward this node's
    /// counts for every branch it names and keeping or ending those it does not.
    pub(in crate::runtime) fn following(
        &self,
        followed: &OwnersTable,
        counts: &ViewCounts<'_>,
    ) -> ChangedView {
        let mut decisions = Vec::new();
        let mut view = Self {
            branches: LinkedBranches::with_order_of(&followed.table.branches),
            released: 0,
            version: followed.table.version,
            owner: Some(followed.owner.clone()),
            heard: self.heard_once_more(),
            next_sweep: 0,
            departures: None,
        };
        for (key, decision) in followed.table.branches.iter() {
            let before = self.branches.get(key);
            let work = counts.named(key, before, decision.incarnation);
            let awaited = counts.unnamed_by_table(
                before,
                Some(decision.incarnation),
                followed.table.version,
                &mut decisions,
            );
            decisions.push(CountDecision::Held(work.clone(), decision.standing));
            if decision.is_released() {
                view.released = view
                    .released
                    .checked_add(1)
                    .verified("the view counts at most its own entries");
            }
            view.branches.insert_entry_only(
                key.clone(),
                BranchViewEntry::holding(decision.clone(), work, awaited),
            );
        }
        for (key, before) in self.branches.iter() {
            if followed.table.branches.get(key).is_some() {
                continue;
            }
            let awaited =
                counts.unnamed_by_table(Some(before), None, followed.table.version, &mut decisions);
            let entry = BranchViewEntry::awaiting(awaited);
            if !entry.is_empty() {
                view.branches.insert_entry_only(key.clone(), entry);
            }
        }
        let view = view.in_place_of(self);
        ChangedView { view, decisions }
    }

    /// This view with every decided branch moved to unnamed counts, for a newly installed service
    /// whose owner's table has not arrived yet.
    pub(super) fn awaiting_its_table(&self, order: BranchKeyOrder) -> Self {
        let mut view = Self::empty(order);
        for (key, entry) in self.branches.iter() {
            let awaiting = entry.awaiting_its_table();
            if !awaiting.is_empty() {
                view.branches.insert_entry_only(key.clone(), awaiting);
            }
        }
        view
    }

    /// At most `count` of this table's decided branches after its first `start`, as the owner sends
    /// them to a node that asks for the whole table. [`BranchTable::from_wire`] reads them.
    ///
    /// The pages are cut from the order of the keys. So they fit together even when the owner's
    /// node built its table anew between two of them, at the version it had.
    #[cfg(test)]
    pub(super) fn wire_entries(&self, start: usize, count: usize) -> Vec<BranchTableEntryWire> {
        let mut entries = Vec::new();
        for key in self.keys().skip(start).take(count) {
            let entry = self
                .entry(key)
                .assured("the table finds each branch it lists by the branch's key");
            entries.push(BranchTableEntryWire {
                key: BranchKey::to_remote_key(&Some(key.clone())),
                incarnation: entry.incarnation,
                standing: entry.standing,
            });
        }
        entries
    }
    /// At most `max_count` of this table's branches after its first `start` whose estimated wire
    /// footprint stays within `byte_budget` (always taking at least one entry when `start` is in
    /// bounds so paging makes progress or surfaces an oversized single entry).
    pub(super) fn wire_entries_within_budget(
        &self,
        start: usize,
        max_count: usize,
        byte_budget: u64,
    ) -> Vec<BranchTableEntryWire> {
        let base_entry_bytes =
            u64::try_from(std::mem::size_of::<BranchTableEntryWire>()).unwrap_or(u64::MAX);
        let mut entries = Vec::new();
        let mut estimated_bytes = 0_u64;
        for key in self.keys().skip(start).take(max_count) {
            let key_bytes = u64::try_from(key.as_str().len()).unwrap_or(u64::MAX);
            let next_bytes = base_entry_bytes
                .checked_add(key_bytes)
                .and_then(|entry_bytes| estimated_bytes.checked_add(entry_bytes));
            if !entries.is_empty() && next_bytes.is_none_or(|total| total > byte_budget) {
                break;
            }
            estimated_bytes = next_bytes.unwrap_or(u64::MAX);
            let entry = self
                .entry(key)
                .assured("the table finds each branch it lists by the branch's key");
            entries.push(BranchTableEntryWire {
                key: BranchKey::to_remote_key(&Some(key.clone())),
                incarnation: entry.incarnation,
                standing: entry.standing,
            });
        }
        entries
    }
}
