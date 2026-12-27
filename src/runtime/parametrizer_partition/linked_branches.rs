//! The branches of one table, linked into a hash map and into the order of their keys.
//!
//! Layer: data plane.
//!
//! - **Owns.** Both maps of a table's branches: the one that finds a branch by its key and the one
//!   that keeps the branches in the order of their keys, with each branch's parts container. They
//!   hold the same branches after every change.
//! - **Depends on.** The order of a parametrizer's keys, a branch's parts container, and maps
//!   whose versions share what a change left alone.
//! - **Must not know.** What an owner decides about a branch, how a change reaches a view, or what a
//!   read looks for.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use equivalent::Comparable;
use imbl::{GenericHashMap, GenericOrdMap, ordmap::DiffIter, shared_ptr::DefaultSharedPtr};
use meticulous::OptionExt as _;

use super::{
    parts::BranchParts,
    table::{BranchTableEntry, BranchViewEntry},
};
use crate::runtime::{
    BranchKey,
    branch_key_order::{AfterKey, BranchKeyOrder, BranchSortKey, OrderedBranchKey},
};

/// What a follower comparing two versions of a view needs from the owner's decision about a branch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::runtime) struct SortedDecision {
    pub(in crate::runtime) incarnation: u64,
    pub(in crate::runtime) draining: bool,
}

impl SortedDecision {
    fn of(entry: &BranchTableEntry) -> Self {
        Self {
            incarnation: entry.incarnation,
            draining: entry.draining,
        }
    }
}

/// One branch in the key-ordered map: its key, the decision summary a view diff compares, and the
/// container of this node's parts for the branch.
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

/// One table's branches. The message path finds a branch and its parts by its key, a read walks
/// the decided branches in the order of their keys, and a unit diffs two views in key order.
///
/// Every branch is linked into both maps, and nothing but the methods of this type changes them. A
/// copy shares all of its nodes with the original, and a change copies only those on its way. So a
/// partition publishes each change as a version of its own, and whoever still reads an older one
/// goes on without a lock. A link kept inside the branch, as an intrusive collection has it, could
/// stand in a single version only.
#[derive(Clone)]
pub(in crate::runtime) struct LinkedBranches {
    order: BranchKeyOrder,
    /// How many entries currently carry an owner decision (`decision.is_some()`).
    decided: usize,
    entries: GenericHashMap<BranchKey, BranchViewEntry, ahash::RandomState, DefaultSharedPtr>,
    sorted: GenericOrdMap<BranchSortKey, SortedBranch, DefaultSharedPtr>,
}

impl LinkedBranches {
    pub(super) fn empty(order: BranchKeyOrder) -> Self {
        #[cfg(feature = "shuttle")]
        let entries = GenericHashMap::with_hasher(ahash::RandomState::with_seeds(0, 0, 0, 0));
        #[cfg(not(feature = "shuttle"))]
        let entries = GenericHashMap::default();
        Self {
            order,
            decided: 0,
            entries,
            sorted: GenericOrdMap::new(),
        }
    }

    /// The order the branches stand in.
    pub(super) fn order(&self) -> &BranchKeyOrder {
        &self.order
    }

    /// How many branches the owner currently decides about. Removed branches that stay only while
    /// a local unit finishes stopping their parts are not counted.
    pub(in crate::runtime) fn len(&self) -> usize {
        self.decided
    }

    /// Whether this node still holds parts of at least one branch that the owner's table does not
    /// currently decide about.
    pub(in crate::runtime) fn has_undecided(&self) -> bool {
        self.decided < self.entries.len()
    }

    /// What the table decided for the branch of `key`.
    pub(super) fn get(&self, key: &BranchKey) -> Option<&BranchTableEntry> {
        self.entries.get(key)?.decision.as_ref()
    }

    pub(super) fn get_mut(&mut self, key: &BranchKey) -> Option<&mut BranchTableEntry> {
        self.entries.get_mut(key)?.decision.as_mut()
    }

    /// The key the table lists the decided branch of `key` under, beside what it decided for the
    /// branch. Both keys are equal, and each can name the external partition another record came
    /// from.
    pub(super) fn get_key_value(&self, key: &BranchKey) -> Option<(&BranchKey, &BranchTableEntry)> {
        let (listed, entry) = self.entries.get_key_value(key)?;
        Some((listed, entry.decision.as_ref()?))
    }

    /// The parts container of `key`'s branch on this node, also while a removed branch's parts are
    /// still stopping.
    pub(super) fn parts(&self, key: &BranchKey) -> Option<BranchParts> {
        Some(self.entries.get(key)?.parts.clone())
    }

    /// Every decided branch beside what the table decided for it, in no order a caller may rely on.
    pub(in crate::runtime) fn iter(&self) -> impl Iterator<Item = (&BranchKey, &BranchTableEntry)> {
        self.entries
            .iter()
            .filter_map(|(key, entry)| Some((key, entry.decision.as_ref()?)))
    }

    /// The same for a caller that changes metadata on decided branches (such as WASM records,
    /// which do not change the sorted decision summary).
    pub(super) fn iter_mut(&mut self) -> impl Iterator<Item = (&BranchKey, &mut BranchTableEntry)> {
        self.entries
            .iter_mut()
            .filter_map(|(key, entry)| Some((key, entry.decision.as_mut()?)))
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

    /// Adds or updates the decided branch of `key`, preserving a container of the same incarnation
    /// and linking any earlier incarnation's parts behind a new one. Returns what the table
    /// decided for that branch until now, if anything.
    pub(super) fn insert(
        &mut self,
        key: OrderedBranchKey,
        decision: BranchTableEntry,
    ) -> Option<BranchTableEntry> {
        let (sort_key, key) = key.into_parts();
        // A hash map promises a new value for an equal key, but not the new key itself (whose
        // inherited external origin may differ). So any listed entry leaves first.
        let existing = self.entries.remove(&key);
        let parts = match &existing {
            Some(existing) if existing.parts.incarnation() == decision.incarnation => {
                existing.parts.clone()
            }
            Some(existing) => BranchParts::new(decision.incarnation, Some(&existing.parts)),
            None => BranchParts::new(decision.incarnation, None),
        };
        let previous = existing.and_then(|existing| existing.decision);
        if previous.is_none() {
            self.decided = self
                .decided
                .checked_add(1)
                .verified("the table counts at most its own entries");
        }
        let sorted = SortedBranch {
            key: key.clone(),
            decision: Some(SortedDecision::of(&decision)),
            parts: parts.clone(),
        };
        self.sorted.insert(sort_key, sorted);
        self.entries.insert(
            key,
            BranchViewEntry {
                decision: Some(decision),
                parts,
            },
        );
        previous
    }

    /// Lists the already-decided branch of `key` under this key and with `decision`. Returns what
    /// the table decided for the branch until now, or nothing when it holds no decided branch for
    /// `key` and stays as it is.
    pub(super) fn replace(
        &mut self,
        key: OrderedBranchKey,
        decision: BranchTableEntry,
    ) -> Option<BranchTableEntry> {
        if self.get(key.key()).is_none() {
            return None;
        }
        self.insert(key, decision)
    }

    /// Marks the decided branch of `key` as draining in both maps. Returns whether `draining`
    /// changed from `false` to `true`.
    pub(super) fn drain(&mut self, key: &BranchKey) -> bool {
        let Some(decision) = self
            .entries
            .get_mut(key)
            .and_then(|entry| entry.decision.as_mut())
        else {
            return false;
        };
        if decision.draining {
            return false;
        }
        decision.draining = true;
        let sort_key = self
            .order
            .sort_key(key)
            .assured("the table took an equal key, so this one has the fields of its schema too");
        let sorted = self
            .sorted
            .get_mut(&sort_key)
            .assured("each branch of one map stands in the other one");
        sorted
            .decision
            .as_mut()
            .assured("a decided entry in entries is decided in sorted too")
            .draining = true;
        true
    }

    /// Takes the branch of `key` out of both maps unconditionally (used by the owner's table).
    /// Returns what the table decided for it.
    pub(super) fn remove(&mut self, key: &BranchKey) -> Option<BranchTableEntry> {
        let removed = self.entries.remove(key)?;
        let sort_key = self
            .order
            .sort_key(key)
            .assured("the table took an equal key, so this one has the fields of its schema too");
        self.sorted
            .remove(&sort_key)
            .assured("each branch of one map stands in the other one");
        if removed.decision.is_some() {
            self.decided = self
                .decided
                .checked_sub(1)
                .verified("the decided branch was counted when inserted");
        }
        removed.decision
    }

    /// Removes the owner's decision for `key` from a node's view. While this node still holds a
    /// part of the branch, the entry stays in both maps with `decision: None`; once empty, it
    /// leaves both maps.
    pub(super) fn release_decision(&mut self, key: &BranchKey) -> Option<BranchTableEntry> {
        let sort_key = self.order.sort_key(key)?;
        let is_empty = {
            let entry = self.entries.get(key)?;
            entry.decision.as_ref()?;
            entry.parts.is_empty()
        };
        if is_empty {
            return self.remove(key);
        }
        let previous = self
            .entries
            .get_mut(key)
            .assured("checked present above")
            .decision
            .take();
        self.sorted
            .get_mut(&sort_key)
            .assured("each branch of one map stands in the other one")
            .decision = None;
        self.decided = self
            .decided
            .checked_sub(1)
            .verified("the decided branch was counted when inserted");
        previous
    }

    /// Returns an existing or linked container for `(key, incarnation)` without changing either
    /// map when the branch already exists with that lifetime or carries a live owner decision.
    pub(super) fn hold_in_place(&self, key: &BranchKey, incarnation: u64) -> Option<BranchParts> {
        let existing = self.entries.get(key)?;
        if let Some(parts) = existing.parts.lifetime(incarnation) {
            return Some(parts);
        }
        if existing.decision.is_some() {
            return Some(existing.parts.link_earlier(incarnation));
        }
        None
    }

    /// Installs or links an undecided parts container for `(key, incarnation)` into both maps.
    /// Returns nothing when `key` does not match this table's key schema.
    pub(super) fn hold_undecided(
        &mut self,
        key: &BranchKey,
        incarnation: u64,
    ) -> Option<BranchParts> {
        if let Some(parts) = self.hold_in_place(key, incarnation) {
            return Some(parts);
        }
        let sort_key = self.order.sort_key(key)?;
        let earlier = self.entries.get(key).map(|entry| &entry.parts);
        let parts = BranchParts::new(incarnation, earlier);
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
            BranchViewEntry {
                decision: None,
                parts: parts.clone(),
            },
        );
        Some(parts)
    }

    /// Removes `key` from a follower's private `followed` view so the next diff visits it again.
    pub(super) fn without(&mut self, key: &BranchKey) {
        let _ = self.remove(key);
    }

    /// Whether `key` is an undecided entry whose last part has already left.
    pub(super) fn is_released(&self, key: &BranchKey) -> bool {
        self.entries
            .get(key)
            .is_some_and(|entry| entry.decision.is_none() && entry.parts.is_empty())
    }

    /// Removes `key` once the owner removed it and its last part has left.
    pub(super) fn without_released(&mut self, key: &BranchKey) -> bool {
        if !self.is_released(key) {
            return false;
        }
        let _ = self.remove(key);
        true
    }

    /// Carries the parts `previous` holds into `self`: same-incarnation branches keep their
    /// container, a new incarnation links earlier non-empty parts, and branches `self` no longer
    /// names stay without a decision while a part remains. Returns whether `self` changed.
    pub(super) fn adopt_parts(&mut self, previous: &Self) -> bool {
        let mut changed = false;
        for (key, entry) in previous.entries.iter() {
            if let Some(next) = self.entries.get_mut(key) {
                if next.parts.same(&entry.parts) {
                    continue;
                }
                let adopted = if next.parts.incarnation() == entry.parts.incarnation() {
                    entry.parts.clone()
                } else if !entry.parts.is_empty() {
                    BranchParts::new(next.parts.incarnation(), Some(&entry.parts))
                } else {
                    continue;
                };
                next.parts = adopted.clone();
                let sort_key = self
                    .order
                    .sort_key(key)
                    .assured("every key in self.entries matches self.order");
                self.sorted
                    .get_mut(&sort_key)
                    .assured("each branch of one map stands in the other one")
                    .parts = adopted;
                changed = true;
            } else if !entry.parts.is_empty()
                && let Some(sort_key) = self.order.sort_key(key)
            {
                self.sorted.insert(
                    sort_key,
                    SortedBranch {
                        key: key.clone(),
                        decision: None,
                        parts: entry.parts.clone(),
                    },
                );
                self.entries.insert(
                    key.clone(),
                    BranchViewEntry {
                        decision: None,
                        parts: entry.parts.clone(),
                    },
                );
                changed = true;
            }
        }
        changed
    }
}

#[cfg(test)]
impl LinkedBranches {
    /// No branches, in a table that hashes with the same seed in every run. A model that is run
    /// twice then goes through [`Self::iter`] in the same order.
    #[cfg(feature = "shuttle")]
    pub(super) fn empty_with_fixed_seed(order: BranchKeyOrder) -> Self {
        let seed = ahash::RandomState::with_seeds(0, 0, 0, 0);
        Self {
            order,
            decided: 0,
            entries: GenericHashMap::with_hasher(seed),
            sorted: GenericOrdMap::new(),
        }
    }

    /// The decided branches in their order, each beside what the table keeps for it, once it is
    /// certain that both maps hold the same entries.
    pub(super) fn checked(&self) -> Vec<(&BranchKey, &BranchTableEntry)> {
        assert_eq!(self.sorted.len(), self.entries.len());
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
            assert!(sorted.parts.same(&entry.parts));
            assert_eq!(
                sorted.decision,
                entry.decision.as_ref().map(SortedDecision::of)
            );
            if let Some(decision) = entry.decision.as_ref() {
                branches.push((key, decision));
            }
        }
        assert_eq!(branches.len(), self.decided);
        branches
    }

    /// Whether both are one version, which a node keeps in memory once.
    pub(super) fn is_version_of(&self, other: &Self) -> bool {
        self.entries.ptr_eq(&other.entries) && self.sorted.ptr_eq(&other.sorted)
    }
}
