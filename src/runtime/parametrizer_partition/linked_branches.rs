//! The branches of one table, linked into a hash map and into the order of their keys.
//!
//! Layer: data plane.
//!
//! - **Owns.** Both maps of a table's branches: the one that finds a branch by its key and the one
//!   that keeps the branches in the order of their keys. They hold the same branches after every
//!   change.
//! - **Depends on.** The order of a parametrizer's keys, and maps whose versions share what a change
//!   left alone.
//! - **Must not know.** What an owner decides about a branch, how a change reaches a view, or what a
//!   read looks for.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use equivalent::Comparable;
use imbl::{GenericHashMap, GenericOrdMap, shared_ptr::DefaultSharedPtr};
use meticulous::OptionExt as _;

use super::table::BranchTableEntry;
use crate::runtime::{
    BranchKey,
    branch_key_order::{BranchKeyOrder, BranchSortKey, OrderedBranchKey},
};

/// One table's branches. The message path finds a branch by its key, and a read walks the branches
/// in the order of their keys.
///
/// Every branch is linked into both maps, and nothing but the methods of this type changes them. A
/// copy shares all of its nodes with the original, and a change copies only those on its way. So a
/// partition publishes each change as a version of its own, and whoever still reads an older one
/// goes on without a lock. A link kept inside the branch, as an intrusive collection has it, could
/// stand in a single version only.
#[derive(Clone)]
pub(in crate::runtime) struct LinkedBranches {
    order: BranchKeyOrder,
    entries: GenericHashMap<BranchKey, BranchTableEntry, ahash::RandomState, DefaultSharedPtr>,
    sorted: GenericOrdMap<BranchSortKey, BranchKey, DefaultSharedPtr>,
}

impl LinkedBranches {
    pub(super) fn empty(order: BranchKeyOrder) -> Self {
        Self {
            order,
            entries: GenericHashMap::default(),
            sorted: GenericOrdMap::new(),
        }
    }

    /// The order the branches stand in.
    pub(super) fn order(&self) -> &BranchKeyOrder {
        &self.order
    }

    pub(in crate::runtime) fn len(&self) -> usize {
        self.entries.len()
    }

    /// What the table keeps for the branch of `key`.
    pub(super) fn get(&self, key: &BranchKey) -> Option<&BranchTableEntry> {
        self.entries.get(key)
    }

    pub(super) fn get_mut(&mut self, key: &BranchKey) -> Option<&mut BranchTableEntry> {
        self.entries.get_mut(key)
    }

    /// The key the table lists the branch of `key` under, beside what it keeps for the branch. Both
    /// keys are equal, and each can name the external partition another record came from.
    pub(super) fn get_key_value(&self, key: &BranchKey) -> Option<(&BranchKey, &BranchTableEntry)> {
        self.entries.get_key_value(key)
    }

    /// Every branch beside what the table keeps for it, in no order a caller may rely on.
    pub(in crate::runtime) fn iter(&self) -> impl Iterator<Item = (&BranchKey, &BranchTableEntry)> {
        self.entries.iter()
    }

    /// The same for a caller that changes what the table keeps.
    pub(super) fn iter_mut(&mut self) -> impl Iterator<Item = (&BranchKey, &mut BranchTableEntry)> {
        self.entries.iter_mut()
    }

    /// The keys of the branches in their order.
    pub(super) fn keys(&self) -> impl Iterator<Item = &BranchKey> {
        self.sorted.values()
    }

    /// The first branch after `place`: what its key sorts by, and the key.
    pub(super) fn following(
        &self,
        place: &impl Comparable<BranchSortKey>,
    ) -> Option<(&BranchSortKey, &BranchKey)> {
        self.sorted.get_next(place)
    }

    /// Adds the branch of `key`. Returns what the table kept for that branch until now, if it held
    /// one.
    pub(super) fn insert(
        &mut self,
        key: OrderedBranchKey,
        entry: BranchTableEntry,
    ) -> Option<BranchTableEntry> {
        let (sort_key, key) = key.into_parts();
        self.sorted.insert(sort_key, key.clone());
        self.entries.insert(key, entry)
    }

    /// Lists the branch of `key` under this key and with `entry`. Returns what the table kept for
    /// the branch until now, or nothing when it holds no such branch and stays as it is.
    pub(super) fn replace(
        &mut self,
        key: OrderedBranchKey,
        entry: BranchTableEntry,
    ) -> Option<BranchTableEntry> {
        // A hash map promises a new value for an equal key, but not the new key itself. So the
        // listed one leaves first.
        let replaced = self.entries.remove(key.key())?;
        self.insert(key, entry);
        Some(replaced)
    }

    /// Takes the branch of `key` out. Returns what the table kept for it.
    pub(super) fn remove(&mut self, key: &BranchKey) -> Option<BranchTableEntry> {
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
impl LinkedBranches {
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

    /// The branches in their order, each beside what the table keeps for it, once it is certain that
    /// both maps hold the same ones.
    pub(super) fn checked(&self) -> Vec<(&BranchKey, &BranchTableEntry)> {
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

    /// Whether both are one version, which a node keeps in memory once.
    pub(super) fn is_version_of(&self, other: &Self) -> bool {
        self.entries.ptr_eq(&other.entries) && self.sorted.ptr_eq(&other.sorted)
    }
}
