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

use crate::runtime::{
    BranchKey,
    branch_key_order::{BranchKeyOrder, BranchSortKey, OrderedBranchKey},
};

/// One table's branches. The message path finds a branch by its key, and a read walks the decided
/// branches in the order of their keys.
///
/// Every decided branch is linked into both maps, and nothing but the methods of this type changes
/// them. A follower's view may also hold counts of branches the table has not named yet in
/// `entries` alone, so `sorted` holds only the decided branches that a read or table page lists. A
/// copy shares all of its nodes with the original, and a change copies only those on its way. So a
/// partition publishes each change as a version of its own, and whoever still reads an older one
/// goes on without a lock. A link kept inside the branch, as an intrusive collection has it, could
/// stand in a single version only.
#[derive(Clone)]
pub(in crate::runtime) struct LinkedBranches<E: Clone> {
    order: BranchKeyOrder,
    entries: GenericHashMap<BranchKey, E, ahash::RandomState, DefaultSharedPtr>,
    sorted: GenericOrdMap<BranchSortKey, BranchKey, DefaultSharedPtr>,
}

impl<E: Clone> LinkedBranches<E> {
    /// An empty `entries` map. Under `shuttle`, uses a fixed hash seed so every replay of a
    /// schedule visits branches in the exact same order.
    fn empty_entries() -> GenericHashMap<BranchKey, E, ahash::RandomState, DefaultSharedPtr> {
        #[cfg(feature = "shuttle")]
        {
            GenericHashMap::with_hasher(ahash::RandomState::with_seeds(0, 0, 0, 0))
        }
        #[cfg(not(feature = "shuttle"))]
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

    /// An empty entries map sharing `other`'s key order and sorted index.
    pub(super) fn with_order_of<Other: Clone>(other: &LinkedBranches<Other>) -> Self {
        Self {
            order: other.order.clone(),
            entries: Self::empty_entries(),
            sorted: other.sorted.clone(),
        }
    }

    /// Inserts `entry` for `key` into `entries` alone, leaving `sorted` unchanged.
    ///
    /// Used when rebuilding `entries` for a view whose `sorted` index is already shared from an
    /// authoritative table or is empty.
    pub(super) fn insert_entry_only(&mut self, key: BranchKey, entry: E) {
        self.entries.insert(key, entry);
    }

    /// The order the branches stand in.
    pub(super) fn order(&self) -> &BranchKeyOrder {
        &self.order
    }

    /// How many decided branches stand in key order.
    pub(in crate::runtime) fn len(&self) -> usize {
        self.sorted.len()
    }

    /// How many keys `entries` holds, including keys kept only for unnamed branch counts.
    pub(super) fn entries_len(&self) -> usize {
        self.entries.len()
    }

    /// What the table keeps for the branch of `key`.
    pub(super) fn get(&self, key: &BranchKey) -> Option<&E> {
        self.entries.get(key)
    }

    #[cfg(test)]
    pub(super) fn contains_key(&self, key: &BranchKey) -> bool {
        self.entries.contains_key(key)
    }

    pub(super) fn get_mut(&mut self, key: &BranchKey) -> Option<&mut E> {
        self.entries.get_mut(key)
    }

    /// The key the table lists the branch of `key` under, beside what it keeps for the branch. Both
    /// keys are equal, and each can name the external partition another record came from.
    pub(super) fn get_key_value(&self, key: &BranchKey) -> Option<(&BranchKey, &E)> {
        self.entries.get_key_value(key)
    }

    /// Every entry in `entries`, in no order a caller may rely on.
    pub(in crate::runtime) fn iter(&self) -> impl Iterator<Item = (&BranchKey, &E)> {
        self.entries.iter()
    }

    /// Every entry in `entries` mutably, in no order a caller may rely on.
    pub(super) fn iter_mut(&mut self) -> impl Iterator<Item = (&BranchKey, &mut E)> {
        self.entries.iter_mut()
    }

    /// Every value in `entries`, in no order a caller may rely on.
    pub(super) fn values(&self) -> impl Iterator<Item = &E> {
        self.entries.values()
    }

    /// The keys of the decided branches in their order.
    pub(super) fn keys(&self) -> impl Iterator<Item = &BranchKey> {
        self.sorted.values()
    }

    /// The first decided branch after `place`: what its key sorts by, and the key.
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

    /// Stores `entry` for a key that has no decided branch in the table, removing it from key
    /// order if it stood there before.
    pub(super) fn set_unordered(&mut self, key: BranchKey, entry: E) {
        if let Some(sort_key) = self.order.sort_key(&key) {
            self.sorted.remove(&sort_key);
        }
        self.entries.remove(&key);
        self.entries.insert(key, entry);
    }

    /// Removes `key` from `entries` and, if present, from `sorted`.
    pub(super) fn remove_any(&mut self, key: &BranchKey) -> Option<E> {
        let entry = self.entries.remove(key)?;
        if let Some(sort_key) = self.order.sort_key(key) {
            self.sorted.remove(&sort_key);
        }
        Some(entry)
    }

    /// Mutable access to `key`'s entry in `entries` without placing it in `sorted`.
    pub(super) fn entry_unordered_mut(&mut self, key: BranchKey) -> &mut E
    where
        E: Default,
    {
        self.entries.entry(key).or_default()
    }
}

#[cfg(test)]
impl<E: Clone> LinkedBranches<E> {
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

    /// Whether both tables share the exact same sorted key index in memory.
    pub(super) fn shares_order_with<Other: Clone>(&self, other: &LinkedBranches<Other>) -> bool {
        self.sorted.ptr_eq(&other.sorted)
    }
}
