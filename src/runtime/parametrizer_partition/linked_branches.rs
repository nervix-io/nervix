//! The branches of one table, linked into a hash map and into the order of their keys.
//!
//! Layer: data plane.
//!
//! - **Owns.** Both maps of a table's branches (`LinkedBranches` for the owner's table and
//!   `LinkedViewBranches` for a node's view with branch parts and unnamed work counts): the map
//!   that finds a branch by its key and the map that keeps branches in the order of their keys.
//!   They stay in sync after every change.
//! - **Depends on.** The order of a parametrizer's keys, a branch's parts container, view entries,
//!   and maps whose versions share what a change left alone.
//! - **Must not know.** What makes an owner decide about a branch, how a change reaches a view,
//!   or what a read looks for.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::collections::BTreeMap;

use equivalent::Comparable;
use imbl::{GenericHashMap, GenericOrdMap, ordmap::DiffIter, shared_ptr::DefaultSharedPtr};
use meticulous::OptionExt as _;
use nervix_interconnect::BranchTableStanding;
use nervix_models::BranchWasmStates;

use super::{
    counted_view::{BranchViewEntry, DecidedBranch},
    parts::BranchParts,
    table::BranchTableEntry,
};
use crate::runtime::{
    BranchKey,
    branch_key_order::{AfterKey, BranchKeyOrder, BranchSortKey, OrderedBranchKey},
    branch_work::BranchWork,
};

/// One table's branches. The message path finds a branch by its key, and a read walks the decided
/// branches in the order of their keys.
///
/// Every decided branch is linked into both maps, and nothing but the methods of this type changes
/// them. A copy shares all of its nodes with the original, and a change copies only those on its
/// way. So a partition publishes each change as a version of its own, and whoever still reads an
/// older one goes on without a lock. A link kept inside the branch, as an intrusive collection has
/// it, could stand in a single version only.
#[derive(Clone)]
pub(in crate::runtime) struct LinkedBranches<E: Clone> {
    order: BranchKeyOrder,
    entries: GenericHashMap<BranchKey, E, ahash::RandomState, DefaultSharedPtr>,
    sorted: GenericOrdMap<BranchSortKey, BranchKey, DefaultSharedPtr>,
}

impl<E: Clone> LinkedBranches<E> {
    /// An empty `entries` map. Under `shuttle` and `turmoil`, uses a fixed hash seed so every
    /// replay of a schedule visits branches in the exact same order.
    fn empty_entries() -> GenericHashMap<BranchKey, E, ahash::RandomState, DefaultSharedPtr> {
        #[cfg(any(feature = "shuttle", feature = "turmoil"))]
        {
            GenericHashMap::with_hasher(ahash::RandomState::with_seeds(0, 0, 0, 0))
        }
        #[cfg(not(any(feature = "shuttle", feature = "turmoil")))]
        {
            GenericHashMap::default()
        }
    }

    pub(super) fn empty(order: BranchKeyOrder) -> Self {
        Self {
            order,
            entries: Self::empty_entries(),
            sorted: GenericOrdMap::new(),
        }
    }

    /// The order the branches stand in.
    pub(super) fn order(&self) -> &BranchKeyOrder {
        &self.order
    }

    /// How many decided branches stand in key order.
    pub(in crate::runtime) fn len(&self) -> usize {
        self.sorted.len()
    }

    /// What the table keeps for the branch of `key`.
    pub(super) fn get(&self, key: &BranchKey) -> Option<&E> {
        self.entries.get(key)
    }

    pub(super) fn get_mut(&mut self, key: &BranchKey) -> Option<&mut E> {
        self.entries.get_mut(key)
    }

    /// Every entry in `entries`, in no order a caller may rely on.
    pub(in crate::runtime) fn iter(&self) -> impl Iterator<Item = (&BranchKey, &E)> {
        self.entries.iter()
    }

    /// Every entry in `entries` mutably, in no order a caller may rely on, for metadata updates
    /// that do not change key membership or sort order (such as WASM records or staged claims).
    pub(super) fn iter_mut(&mut self) -> impl Iterator<Item = (&BranchKey, &mut E)> {
        self.entries.iter_mut()
    }

    /// The keys of the decided branches in their order.
    pub(super) fn keys(&self) -> impl Iterator<Item = &BranchKey> {
        self.sorted.values()
    }

    /// The first decided branch at or after `place`: what its key sorts by, and the key. Use
    /// `AfterKey` as `place` to start strictly after a key already examined.
    pub(super) fn following(
        &self,
        place: &impl Comparable<BranchSortKey>,
    ) -> Option<(&BranchSortKey, &BranchKey)> {
        self.sorted.get_next(place)
    }

    /// Adds the decided branch of `key`, replacing any earlier key with an equal identity so the
    /// listed external origin updates too. Returns what the table kept for that key until now.
    pub(super) fn insert(&mut self, key: OrderedBranchKey, entry: E) -> Option<E> {
        let (sort_key, key) = key.into_parts();
        let replaced = self.entries.remove(&key);
        self.sorted.insert(sort_key, key.clone());
        self.entries.insert(key, entry);
        replaced
    }

    /// Lists the branch of `key` under this key and with `entry`. Returns what the table kept for
    /// the branch until now, or nothing when it holds no such branch and stays as it is.
    pub(super) fn replace(&mut self, key: OrderedBranchKey, entry: E) -> Option<E> {
        // A hash map promises a new value for an equal key, but not the new key itself. So the
        // listed one leaves first.
        let replaced = self.entries.remove(key.key())?;
        let (sort_key, key) = key.into_parts();
        self.sorted.insert(sort_key, key.clone());
        self.entries.insert(key, entry);
        Some(replaced)
    }

    /// Takes the decided branch of `key` out of both maps. Returns what the table kept for it.
    pub(super) fn remove(&mut self, key: &BranchKey) -> Option<E> {
        let entry = self.entries.remove(key)?;
        let sort_key = self
            .order
            .sort_key(key)
            .assured("the table took an equal key, so this one has the fields of its schema too");
        self.sorted
            .remove(&sort_key)
            .assured("each branch of one map stands in the other one");
        Some(entry)
    }
}

#[cfg(test)]
impl<E: Clone> LinkedBranches<E> {
    pub(super) fn contains_key(&self, key: &BranchKey) -> bool {
        self.entries.contains_key(key)
    }

    /// No branches, in a table that hashes with the same seed in every run. A model that is run
    /// twice then goes through [`Self::iter`] in the same order.
    #[cfg(feature = "shuttle")]
    pub(super) fn empty_with_fixed_seed(order: BranchKeyOrder) -> Self {
        let seed = ahash::RandomState::with_seeds(0, 0, 0, 0);
        Self {
            order,
            entries: GenericHashMap::with_hasher(seed),
            sorted: GenericOrdMap::new(),
        }
    }

    /// The branches in their order, each beside what the table keeps for it, once it is certain
    /// that both maps hold the same ones.
    pub(super) fn checked(&self) -> Vec<(&BranchKey, &E)> {
        assert_eq!(self.sorted.len(), self.entries.len());
        let mut branches = Vec::with_capacity(self.sorted.len());
        for (sort_key, key) in &self.sorted {
            assert!(
                self.order.sort_key(key).as_ref() == Some(sort_key),
                "{key:?} stands where another key sorts"
            );
            let (listed, entry) = self
                .entries
                .get_key_value(key)
                .assured("a sorted branch is found by its key");
            assert_eq!(listed.inherited_origin(), key.inherited_origin());
            branches.push((key, entry));
        }
        branches
    }
}

/// What a follower comparing two versions of a view needs from the owner's decision about a branch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::runtime) struct SortedDecision {
    pub(in crate::runtime) incarnation: u64,
    pub(in crate::runtime) standing: BranchTableStanding,
}

impl SortedDecision {
    fn of(entry: &BranchTableEntry) -> Self {
        Self {
            incarnation: entry.incarnation,
            standing: entry.standing,
        }
    }
}

/// One branch in the view's key-ordered map: its key, the decision summary a view diff compares,
/// and the container of this node's parts for the branch.
#[derive(Clone)]
pub(in crate::runtime) struct SortedBranch {
    key: BranchKey,
    decision: Option<SortedDecision>,
    parts: BranchParts,
}

impl SortedBranch {
    pub(in crate::runtime) fn key(&self) -> &BranchKey {
        &self.key
    }

    pub(in crate::runtime) fn decision(&self) -> Option<SortedDecision> {
        self.decision
    }

    pub(in crate::runtime) fn is_decided(&self) -> bool {
        self.decision.is_some()
    }

    pub(in crate::runtime) fn parts(&self) -> &BranchParts {
        &self.parts
    }
}

impl PartialEq for SortedBranch {
    fn eq(&self, other: &Self) -> bool {
        self.decision == other.decision && self.parts.same(&other.parts)
    }
}

/// One node view's branches, linked into a hash map (which also holds unnamed work counts) and
/// into key order (which holds every decided branch and every undecided branch still holding local
/// parts).
///
/// A unit diffs `sorted` between two views in O(changed) to instantiate, drain, and stop its
/// branch parts, while state reads walk only decided branches in key order.
#[derive(Clone)]
pub(in crate::runtime) struct LinkedViewBranches {
    order: BranchKeyOrder,
    /// How many entries currently carry an owner decision (`decided.is_some()`).
    decided: usize,
    /// How many entries carry local parts without a current owner decision
    /// (`decided.is_none() && parts.is_some()`).
    undecided_parts: usize,
    entries: GenericHashMap<BranchKey, BranchViewEntry, ahash::RandomState, DefaultSharedPtr>,
    sorted: GenericOrdMap<BranchSortKey, SortedBranch, DefaultSharedPtr>,
}

impl LinkedViewBranches {
    fn empty_entries()
    -> GenericHashMap<BranchKey, BranchViewEntry, ahash::RandomState, DefaultSharedPtr> {
        #[cfg(any(feature = "shuttle", feature = "turmoil"))]
        {
            GenericHashMap::with_hasher(ahash::RandomState::with_seeds(0, 0, 0, 0))
        }
        #[cfg(not(any(feature = "shuttle", feature = "turmoil")))]
        {
            GenericHashMap::default()
        }
    }

    pub(super) fn empty(order: BranchKeyOrder) -> Self {
        Self {
            order,
            decided: 0,
            undecided_parts: 0,
            entries: Self::empty_entries(),
            sorted: GenericOrdMap::new(),
        }
    }

    /// An empty `entries` map sharing `other`'s key order, counts, and sorted index (used when
    /// sweeping unused unnamed work counts without changing decided branches or parts).
    pub(super) fn with_sorted_of(other: &Self) -> Self {
        Self {
            order: other.order.clone(),
            decided: other.decided,
            undecided_parts: other.undecided_parts,
            entries: Self::empty_entries(),
            sorted: other.sorted.clone(),
        }
    }

    /// Inserts `entry` for `key` into `entries` alone, leaving `sorted` and counters unchanged.
    ///
    /// Used when rebuilding `entries` after sweeping unused unnamed work counts.
    pub(super) fn insert_entry_only(&mut self, key: BranchKey, entry: BranchViewEntry) {
        self.entries.insert(key, entry);
    }

    /// The order the branches stand in.
    pub(super) fn order(&self) -> &BranchKeyOrder {
        &self.order
    }

    /// How many branches the owner currently decides about.
    pub(in crate::runtime) fn len(&self) -> usize {
        self.decided
    }

    /// How many keys `entries` holds, including keys kept only for unnamed branch counts or
    /// stopping parts.
    pub(super) fn entries_len(&self) -> usize {
        self.entries.len()
    }

    /// Whether this node still holds parts of at least one branch that the owner's table does not
    /// currently decide about.
    pub(in crate::runtime) fn has_undecided(&self) -> bool {
        self.undecided_parts > 0
    }

    pub(super) fn get(&self, key: &BranchKey) -> Option<&BranchViewEntry> {
        self.entries.get(key)
    }

    pub(super) fn get_key_value(&self, key: &BranchKey) -> Option<(&BranchKey, &BranchViewEntry)> {
        self.entries.get_key_value(key)
    }

    /// The parts container of `key`'s branch on this node, also while a removed branch's parts are
    /// still stopping.
    pub(super) fn parts(&self, key: &BranchKey) -> Option<BranchParts> {
        self.entries.get(key)?.parts.clone()
    }

    /// Every entry in `entries`, in no order a caller may rely on.
    pub(super) fn iter(&self) -> impl Iterator<Item = (&BranchKey, &BranchViewEntry)> {
        self.entries.iter()
    }

    /// Every value in `entries`, in no order a caller may rely on.
    pub(super) fn values(&self) -> impl Iterator<Item = &BranchViewEntry> {
        self.entries.values()
    }

    /// Every branch this node holds parts for (decided or still stopping), in key order.
    pub(in crate::runtime) fn held(&self) -> impl Iterator<Item = &SortedBranch> {
        self.sorted.values()
    }

    /// The parts container of every branch this node holds parts for, in key order.
    pub(in crate::runtime) fn held_parts(&self) -> impl Iterator<Item = &BranchParts> {
        self.held().map(SortedBranch::parts)
    }

    /// The keys of the decided branches in their order.
    pub(super) fn keys(&self) -> impl Iterator<Item = &BranchKey> {
        self.sorted
            .values()
            .filter(|branch| branch.is_decided())
            .map(|branch| &branch.key)
    }

    /// The first decided branch after `place`: what its key sorts by, and the key.
    pub(super) fn following(
        &self,
        place: &impl Comparable<BranchSortKey>,
    ) -> Option<(&BranchSortKey, &BranchKey)> {
        let mut cursor = self.sorted.get_next(place)?;
        loop {
            if cursor.1.is_decided() {
                return Some((cursor.0, &cursor.1.key));
            }
            cursor = self.sorted.get_next(&AfterKey(cursor.0))?;
        }
    }

    /// The branches in which `self` and `other` differ, visiting only changed subtrees.
    pub(in crate::runtime) fn diff<'a>(
        &'a self,
        other: &'a Self,
    ) -> DiffIter<'a, 'a, BranchSortKey, SortedBranch, DefaultSharedPtr> {
        self.sorted.diff(&other.sorted)
    }

    /// Adds or updates a decided branch for `key`, preserving or linking `existing_parts` (or any
    /// parts already in `self` for `key`) and keeping `entries`, `sorted`, and counters in sync.
    pub(super) fn set_decided(
        &mut self,
        key: OrderedBranchKey,
        decision: BranchTableEntry,
        work: BranchWork,
        awaited: BTreeMap<u64, BranchWork>,
        existing_parts: Option<&BranchParts>,
    ) {
        let (sort_key, key) = key.into_parts();
        let previous = self.entries.remove(&key);
        let prior_parts = previous
            .as_ref()
            .and_then(|entry| entry.parts.as_ref())
            .or(existing_parts);
        let parts = match prior_parts {
            Some(existing) if existing.incarnation() == decision.incarnation => existing.clone(),
            Some(existing) => BranchParts::new(decision.incarnation, Some(existing)),
            None => BranchParts::new(decision.incarnation, None),
        };
        match &previous {
            Some(prev) if prev.decided.is_some() => {}
            Some(prev) if prev.parts.is_some() => {
                self.undecided_parts = self
                    .undecided_parts
                    .checked_sub(1)
                    .verified("an undecided parts entry was counted when inserted");
                self.decided = self
                    .decided
                    .checked_add(1)
                    .verified("the table counts at most its own entries");
            }
            Some(_) | None => {
                self.decided = self
                    .decided
                    .checked_add(1)
                    .verified("the table counts at most its own entries");
            }
        }
        let sorted = SortedBranch {
            key: key.clone(),
            decision: Some(SortedDecision::of(&decision)),
            parts: parts.clone(),
        };
        self.sorted.insert(sort_key, sorted);
        self.entries.insert(
            key,
            BranchViewEntry::holding(decision, work, awaited, parts),
        );
    }

    /// Lists the already-decided branch of `key` under this new key (whose inherited external
    /// origin may differ) and updates its WASM record, preserving its work counts and parts.
    pub(super) fn replace_key(
        &mut self,
        key: OrderedBranchKey,
        incarnation: u64,
        wasm: BranchWasmStates,
    ) -> Option<()> {
        let current = self.entries.get(key.key())?;
        if current.decision_ref()?.incarnation != incarnation {
            return None;
        }
        let mut entry = self
            .entries
            .remove(key.key())
            .verified("checked present above");
        let decided = entry.decided.as_mut().verified("checked decided above");
        decided.decision.wasm = wasm;
        let parts = entry
            .parts
            .clone()
            .verified("every decided entry holds a parts container");
        let decision = SortedDecision::of(&decided.decision);
        let (sort_key, key) = key.into_parts();
        self.sorted.insert(
            sort_key,
            SortedBranch {
                key: key.clone(),
                decision: Some(decision),
                parts,
            },
        );
        self.entries.insert(key, entry);
        Some(())
    }

    /// Updates `standing` on the decided branch of `key` in both maps and returns its work count.
    pub(super) fn set_standing(
        &mut self,
        key: &BranchKey,
        incarnation: u64,
        standing: BranchTableStanding,
    ) -> Option<BranchWork> {
        let DecidedBranch { decision, work } = self.entries.get_mut(key)?.decided.as_mut()?;
        if decision.incarnation != incarnation {
            return None;
        }
        decision.standing = standing;
        let work = work.clone();
        let sort_key = self
            .order
            .sort_key(key)
            .assured("the table took an equal key, so this one has the fields of its schema too");
        let sorted = self
            .sorted
            .get_mut(&sort_key)
            .assured("each decided entry stands in sorted too");
        sorted
            .decision
            .as_mut()
            .assured("a decided entry in entries is decided in sorted too")
            .standing = standing;
        Some(work)
    }

    /// Updates the WASM record of the decided branch of `key` when it has `incarnation`.
    pub(super) fn record_wasm(
        &mut self,
        key: &BranchKey,
        incarnation: u64,
        wasm: BranchWasmStates,
    ) -> Option<()> {
        let DecidedBranch { decision, .. } = self.entries.get_mut(key)?.decided.as_mut()?;
        if decision.incarnation != incarnation {
            return None;
        }
        decision.wasm = wasm;
        Some(())
    }

    /// Removes the owner's decision for `key`, keeping its `parts` while non-empty and keeping
    /// `awaited` counts in `entries`.
    pub(super) fn release_decision(&mut self, key: &BranchKey, awaited: BTreeMap<u64, BranchWork>) {
        let Some(existing) = self.entries.remove(key) else {
            return;
        };
        let was_decided = existing.decided.is_some();
        let was_undecided_parts = !was_decided && existing.parts.is_some();
        if was_decided {
            self.decided = self
                .decided
                .checked_sub(1)
                .verified("the decided branch was counted when inserted");
        } else if was_undecided_parts {
            self.undecided_parts = self
                .undecided_parts
                .checked_sub(1)
                .verified("an undecided parts entry was counted when inserted");
        }
        let sort_key = self.order.sort_key(key);
        let kept_parts = existing.parts.filter(|parts| !parts.is_empty());
        if let Some(parts) = kept_parts {
            if let Some(sort_key) = sort_key {
                self.sorted.insert(
                    sort_key,
                    SortedBranch {
                        key: key.clone(),
                        decision: None,
                        parts: parts.clone(),
                    },
                );
                self.undecided_parts = self
                    .undecided_parts
                    .checked_add(1)
                    .verified("the table counts at most its own entries");
                self.entries
                    .insert(key.clone(), BranchViewEntry::awaiting(awaited, Some(parts)));
            } else if !awaited.is_empty() {
                self.entries
                    .insert(key.clone(), BranchViewEntry::awaiting(awaited, None));
            }
        } else {
            if let Some(sort_key) = sort_key {
                self.sorted.remove(&sort_key);
            }
            if !awaited.is_empty() {
                self.entries
                    .insert(key.clone(), BranchViewEntry::awaiting(awaited, None));
            }
        }
    }

    /// Inserts an undecided entry (from a complete table replacement or `awaiting_its_table`),
    /// linking it into `sorted` iff it carries non-empty `parts`.
    pub(super) fn insert_undecided(&mut self, key: BranchKey, entry: BranchViewEntry) {
        debug_assert!(entry.decided.is_none());
        if entry.is_empty() {
            return;
        }
        if let Some(parts) = &entry.parts {
            if let Some(sort_key) = self.order.sort_key(&key) {
                self.sorted.insert(
                    sort_key,
                    SortedBranch {
                        key: key.clone(),
                        decision: None,
                        parts: parts.clone(),
                    },
                );
                self.undecided_parts = self
                    .undecided_parts
                    .checked_add(1)
                    .verified("the table counts at most its own entries");
                self.entries.insert(key, entry);
                return;
            }
            if !entry.awaited.is_empty() {
                self.entries
                    .insert(key, BranchViewEntry::awaiting(entry.awaited, None));
            }
            return;
        }
        self.entries.insert(key, entry);
    }

    /// Returns an existing or linked container for `(key, incarnation)` without changing either
    /// map when the branch already has parts for that lifetime or carries a live owner decision.
    pub(super) fn hold_in_place(&self, key: &BranchKey, incarnation: u64) -> Option<BranchParts> {
        let existing = self.entries.get(key)?;
        let parts = existing.parts.as_ref()?;
        if let Some(found) = parts.lifetime(incarnation) {
            return Some(found);
        }
        if existing.decided.is_some() {
            return Some(parts.link_earlier(incarnation));
        }
        None
    }

    /// Installs or links an undecided parts container for `(key, incarnation)` into both maps,
    /// preserving any unnamed work counts already held for `key`. Returns nothing when `key` does
    /// not match this table's key schema.
    pub(super) fn hold_undecided(
        &mut self,
        key: &BranchKey,
        incarnation: u64,
    ) -> Option<BranchParts> {
        if let Some(parts) = self.hold_in_place(key, incarnation) {
            return Some(parts);
        }
        let sort_key = self.order.sort_key(key)?;
        let existing = self.entries.remove(key);
        let (awaited, earlier, had_undecided_parts) = match existing {
            Some(entry) => {
                let had = entry.decided.is_none() && entry.parts.is_some();
                (entry.awaited, entry.parts, had)
            }
            None => (BTreeMap::new(), None, false),
        };
        let parts = BranchParts::new(incarnation, earlier.as_ref());
        if !had_undecided_parts {
            self.undecided_parts = self
                .undecided_parts
                .checked_add(1)
                .verified("the table counts at most its own entries");
        }
        self.sorted.insert(
            sort_key,
            SortedBranch {
                key: key.clone(),
                decision: None,
                parts: parts.clone(),
            },
        );
        self.entries.insert(
            key.clone(),
            BranchViewEntry::awaiting(awaited, Some(parts.clone())),
        );
        Some(parts)
    }

    /// Removes `key` from a follower's private `followed` view so the next diff visits it again.
    pub(super) fn without(&mut self, key: &BranchKey) {
        let Some(removed) = self.entries.remove(key) else {
            return;
        };
        if let Some(sort_key) = self.order.sort_key(key) {
            self.sorted.remove(&sort_key);
        }
        if removed.decided.is_some() {
            self.decided = self
                .decided
                .checked_sub(1)
                .verified("the decided branch was counted when inserted");
        } else if removed.parts.is_some() {
            self.undecided_parts = self
                .undecided_parts
                .checked_sub(1)
                .verified("an undecided parts entry was counted when inserted");
        }
    }

    /// Whether `key` is an undecided entry whose last part has already left.
    pub(super) fn is_released(&self, key: &BranchKey) -> bool {
        self.entries.get(key).is_some_and(|entry| {
            entry.decided.is_none() && entry.parts.as_ref().is_some_and(BranchParts::is_empty)
        })
    }

    /// Drops `key`'s empty parts container once the owner removed it and its last part left,
    /// keeping any unnamed work counts in `entries` alone.
    pub(super) fn without_released(&mut self, key: &BranchKey) -> bool {
        if !self.is_released(key) {
            return false;
        }
        let mut entry = self.entries.remove(key).verified("checked present above");
        entry.parts = None;
        self.undecided_parts = self
            .undecided_parts
            .checked_sub(1)
            .verified("an undecided parts entry was counted when inserted");
        if let Some(sort_key) = self.order.sort_key(key) {
            self.sorted.remove(&sort_key);
        }
        if !entry.is_empty() {
            self.entries.insert(key.clone(), entry);
        }
        true
    }

    /// Carries the parts `previous` holds into `self`: same-incarnation branches keep their
    /// container, a new incarnation links earlier non-empty parts, and branches `self` no longer
    /// names stay without a decision while a part remains. Returns whether `self` changed.
    pub(super) fn adopt_parts(&mut self, previous: &Self) -> bool {
        let mut changed = false;
        for (key, entry) in previous.entries.iter() {
            let Some(prev_parts) = &entry.parts else {
                continue;
            };
            if let Some(next) = self.entries.get_mut(key) {
                match &next.parts {
                    Some(next_parts) if next_parts.same(prev_parts) => continue,
                    Some(next_parts) => {
                        let adopted = if next_parts.incarnation() == prev_parts.incarnation() {
                            prev_parts.clone()
                        } else if !prev_parts.is_empty() {
                            BranchParts::new(next_parts.incarnation(), Some(prev_parts))
                        } else {
                            continue;
                        };
                        next.parts = Some(adopted.clone());
                        let sort_key = self
                            .order
                            .sort_key(key)
                            .assured("every sorted key in self.entries matches self.order");
                        self.sorted
                            .get_mut(&sort_key)
                            .assured("each entry with parts stands in sorted too")
                            .parts = adopted;
                        changed = true;
                    }
                    None => {
                        if prev_parts.is_empty() {
                            continue;
                        }
                        let Some(sort_key) = self.order.sort_key(key) else {
                            continue;
                        };
                        next.parts = Some(prev_parts.clone());
                        self.sorted.insert(
                            sort_key,
                            SortedBranch {
                                key: key.clone(),
                                decision: None,
                                parts: prev_parts.clone(),
                            },
                        );
                        self.undecided_parts = self
                            .undecided_parts
                            .checked_add(1)
                            .verified("the table counts at most its own entries");
                        changed = true;
                    }
                }
            } else if !prev_parts.is_empty()
                && let Some(sort_key) = self.order.sort_key(key)
            {
                self.sorted.insert(
                    sort_key,
                    SortedBranch {
                        key: key.clone(),
                        decision: None,
                        parts: prev_parts.clone(),
                    },
                );
                self.entries.insert(
                    key.clone(),
                    BranchViewEntry::awaiting(BTreeMap::new(), Some(prev_parts.clone())),
                );
                self.undecided_parts = self
                    .undecided_parts
                    .checked_add(1)
                    .verified("the table counts at most its own entries");
                changed = true;
            }
        }
        changed
    }

    /// Mutable access to `key`'s entry in `entries` without placing it in `sorted` (for adding
    /// unnamed work counts).
    pub(super) fn entry_unordered_mut(&mut self, key: BranchKey) -> &mut BranchViewEntry {
        self.entries.entry(key).or_default()
    }
}

#[cfg(test)]
impl LinkedViewBranches {
    /// Every decided branch in key order beside its entry, after checking that `entries`,
    /// `sorted`, `decided`, and `undecided_parts` agree on every key.
    pub(super) fn checked(&self) -> Vec<(&BranchKey, &BranchViewEntry)> {
        let mut decided_count = 0usize;
        let mut undecided_parts_count = 0usize;
        let mut branches = Vec::with_capacity(self.decided);
        for (sort_key, sorted) in &self.sorted {
            let key = &sorted.key;
            assert!(
                self.order.sort_key(key).as_ref() == Some(sort_key),
                "{key:?} stands where another key sorts"
            );
            let (listed, entry) = self
                .entries
                .get_key_value(key)
                .assured("a sorted branch is found by its key");
            assert_eq!(listed.inherited_origin(), key.inherited_origin());
            let parts = entry
                .parts
                .as_ref()
                .assured("every sorted entry carries parts");
            assert!(sorted.parts.same(parts));
            assert_eq!(
                sorted.decision,
                entry.decision_ref().map(SortedDecision::of)
            );
            if entry.decided.is_some() {
                decided_count += 1;
                branches.push((key, entry));
            } else {
                undecided_parts_count += 1;
            }
        }
        assert_eq!(decided_count, self.decided);
        assert_eq!(undecided_parts_count, self.undecided_parts);
        let expected_sorted = self
            .entries
            .values()
            .filter(|entry| entry.parts.is_some())
            .count();
        assert_eq!(self.sorted.len(), expected_sorted);
        branches
    }
}
