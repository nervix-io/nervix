//! Branch lifetime registry and least-recently-used eviction order.
//!
//! Layer: data plane.
//! - **Owns.** Branch identity, incarnation assignment, activity order, and eviction. Which branches
//!   have no place in that order, because their owner has to keep them for now.
//! - **Depends on.** Typed branch keys, domain timestamps, and branch-owned runtime handles.
//! - **Must not know.** Plexus parsing, control-plane transactions, connector protocols, or
//!   persisted payloads.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::{hash::Hash, num::NonZeroUsize, time::Duration};

use indexmap::{IndexMap, map::MutableKeys as _};
use meticulous::OptionExt as _;
use nervix_models::{BranchWasmStates, PartitionEpochNumber, Timestamp};
use nervix_primitives::sync::Arc;

use crate::expiry::idle_for;

pub struct BranchRegistry<K, V>
where
    K: Clone + Eq + Hash,
{
    /// The branches in the order of their activity, the least recently active first.
    entries: IndexMap<K, BranchEntry<V>, ahash::RandomState>,
    /// The branches that [`Self::pin`] took out of that order. None of them is in `entries`.
    pinned: IndexMap<K, BranchEntry<V>, ahash::RandomState>,
    version: u64,
    /// How many branch lifetimes entered this registry, whether they left it since or not.
    appearances: u64,
}

struct BranchEntry<V> {
    /// When the branch last took input, which gives it its place in the eviction order.
    last_input: Timestamp,
    /// When the branch's idle time counts from: its last input, or the later moment it was last
    /// known to have work in hand.
    idle_since: Timestamp,
    incarnation: u64,
    /// The partition epoch in which this registry took the branch over from another unit, if any.
    claimed_in: Option<PartitionEpochNumber>,
    state: Arc<V>,
}

impl<V> BranchEntry<V> {
    fn recorded_with<K: Clone>(
        &self,
        key: &K,
        wasm: impl FnOnce(&V) -> BranchWasmStates,
    ) -> BranchSnapshotEntry<K> {
        BranchSnapshotEntry {
            key: key.clone(),
            last_ingestion: self.idle_since,
            incarnation: self.incarnation,
            wasm: wasm(&self.state),
            claimed_in: self.claimed_in,
        }
    }
}

/// The branch lifetime recorded by the lifecycle checkpoint, independent of later LRU touches.
#[derive(Debug, Clone)]
pub struct BranchSnapshotEntry<K> {
    pub key: K,
    /// When the branch's idle time counts from: its last input, or the later moment it was last
    /// known to have work in hand. The order of the entries is that of their last input.
    pub last_ingestion: Timestamp,
    pub incarnation: u64,
    /// What the lifetime records about WASM guest state: in a parametrizer partition's lifecycle,
    /// each processor's own generation and recovery budget; in a WASM processor unit's, the
    /// generation the branch runs. Empty for every other lifecycle.
    pub wasm: BranchWasmStates,
    /// The partition epoch in which this unit last took the branch over from another unit, if any.
    pub claimed_in: Option<PartitionEpochNumber>,
}

pub struct GetOrCreateBranch<V> {
    pub state: Arc<V>,
    pub created: bool,
}

impl<K, V> BranchRegistry<K, V>
where
    K: Clone + Eq + Hash,
{
    pub fn new() -> Self {
        Self {
            entries: IndexMap::default(),
            pinned: IndexMap::default(),
            version: 0,
            appearances: 0,
        }
    }

    /// Whether this registry holds any branch.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty() && self.pinned.is_empty()
    }

    /// How many branches this registry holds.
    pub fn len(&self) -> usize {
        self.entries
            .len()
            .checked_add(self.pinned.len())
            .assured("the entries of two maps in one memory number fewer than its addresses")
    }

    /// How many branches this registry holds without the pinned ones.
    pub fn unpinned_len(&self) -> usize {
        self.entries.len()
    }

    pub fn states(&self) -> Vec<Arc<V>> {
        self.held().map(|(_, entry)| entry.state.clone()).collect()
    }

    /// Every live branch with its key: the pinned ones, then the others, least recently active first.
    pub fn branches(&self) -> impl Iterator<Item = (&K, &Arc<V>)> {
        self.held().map(|(key, entry)| (key, &entry.state))
    }

    /// Every entry of this registry, in the order of [`Self::branches`].
    fn held(&self) -> impl Iterator<Item = (&K, &BranchEntry<V>)> {
        self.pinned.iter().chain(&self.entries)
    }

    fn entry(&self, key: &K) -> Option<&BranchEntry<V>> {
        match self.entries.get(key) {
            Some(entry) => Some(entry),
            None => self.pinned.get(key),
        }
    }

    fn entry_mut(&mut self, key: &K) -> Option<&mut BranchEntry<V>> {
        match self.entries.get_mut(key) {
            Some(entry) => Some(entry),
            None => self.pinned.get_mut(key),
        }
    }

    pub fn version(&self) -> u64 {
        self.version
    }

    /// How many branch lifetimes have entered this registry since it was created: a key it did not
    /// hold, or a key it held under another incarnation. Activity, a replaced state and a branch
    /// that leaves change the version or nothing, never this count, so a caller that kept an
    /// earlier count knows whether a branch appeared since.
    pub fn appearances(&self) -> u64 {
        self.appearances
    }

    pub fn next_incarnation(&self) -> u64 {
        self.next_version()
    }

    pub fn set_version(&mut self, version: u64) {
        self.version = version;
    }

    /// Lets the next lifetime that begins in this registry have a number of at least `first`.
    pub fn number_from(&mut self, first: u64) {
        if self.next_version() < first {
            self.version = first
                .checked_sub(1)
                .verified("a number that another one lies below is not zero");
        }
    }

    /// What a checkpoint records of every branch, the least recently active first.
    ///
    /// It says nothing of the pins. So it lists a pinned branch where its own activity places it:
    /// right before the first other branch that was active later. Whoever starts from it lets the
    /// same branches leave first.
    pub fn snapshot_entries(&self) -> Vec<BranchSnapshotEntry<K>> {
        self.snapshot_entries_with(|_| BranchWasmStates::none())
    }

    /// The lifecycle entries, each recording what `wasm` reads from its branch's state.
    pub fn snapshot_entries_with(
        &self,
        wasm: impl Fn(&V) -> BranchWasmStates,
    ) -> Vec<BranchSnapshotEntry<K>> {
        if self.pinned.is_empty() {
            return self
                .entries
                .iter()
                .map(|(key, entry)| entry.recorded_with(key, &wasm))
                .collect();
        }
        let mut pinned = self.pinned.iter().collect::<Vec<_>>();
        pinned.sort_by_key(|(_, entry)| entry.last_input);
        let mut pinned = pinned.into_iter().peekable();
        let mut listed = Vec::with_capacity(self.len());
        for (key, entry) in &self.entries {
            while let Some((key, earlier)) =
                pinned.next_if(|(_, pinned)| pinned.last_input < entry.last_input)
            {
                listed.push(earlier.recorded_with(key, &wasm));
            }
            listed.push(entry.recorded_with(key, &wasm));
        }
        for (key, entry) in pinned {
            listed.push(entry.recorded_with(key, &wasm));
        }
        listed
    }

    pub fn contains_key(&self, key: &K) -> bool {
        self.entry(key).is_some()
    }

    pub fn stored_key(&self, key: &K) -> Option<&K> {
        let (stored, _) = match self.entries.get_key_value(key) {
            Some(found) => found,
            None => self.pinned.get_key_value(key)?,
        };
        Some(stored)
    }

    /// Replace metadata of an equal key without changing its identity, lifetime or LRU rank.
    /// Captured snapshots retain their immutable key values. This advances the lifecycle revision.
    pub fn replace_key(&mut self, key: K) -> bool {
        let found = match self.entries.get_full_mut2(&key) {
            Some(found) => Some(found),
            None => self.pinned.get_full_mut2(&key),
        };
        let Some((_, stored, _)) = found else {
            return false;
        };
        *stored = key;
        self.bump_version();
        true
    }

    /// The state of one branch, without refreshing its activity or its place in the eviction order.
    pub fn get(&self, key: &K) -> Option<Arc<V>> {
        self.entry(key).map(|entry| entry.state.clone())
    }

    /// The lifetime assigned when this key entered the registry, unchanged by activity touches.
    pub fn incarnation_of(&self, key: &K) -> Option<u64> {
        self.entry(key).map(|entry| entry.incarnation)
    }

    /// The partition epoch in which this registry took `key` over from another unit, if any.
    pub fn claimed_in_of(&self, key: &K) -> Option<PartitionEpochNumber> {
        self.entry(key).and_then(|entry| entry.claimed_in)
    }

    /// The latest accepted activity of this lifetime, without changing its LRU position.
    pub fn last_activity_of(&self, key: &K) -> Option<Timestamp> {
        self.entry(key).map(|entry| entry.last_input)
    }

    /// When the idle time of this lifetime counts from.
    pub fn idle_since(&self, key: &K) -> Option<Timestamp> {
        self.entry(key).map(|entry| entry.idle_since)
    }

    /// Whether the branch has been idle for at least `max_idle` at `now`.
    pub fn is_idle(&self, key: &K, now: Timestamp, max_idle: Duration) -> bool {
        self.entry(key)
            .is_some_and(|entry| idle_for(now, entry.idle_since, max_idle))
    }

    /// Count the branch's idle time from `at`, a moment at which it had work in hand, unless it
    /// counts from a later one already. The branch keeps its place in the eviction order, which
    /// follows its input alone.
    pub fn count_idle_from(&mut self, key: &K, at: Timestamp) {
        let Some(entry) = self.entry_mut(key) else {
            return;
        };
        if entry.idle_since >= at {
            return;
        }
        entry.idle_since = at;
        self.bump_version();
    }

    /// Give each branch a checkpoint restored a time for its last input, once all are inserted in
    /// the checkpoint's order. The checkpoint keeps that order and, for each branch, only the
    /// moment its idle time counts from. No branch took input after any branch behind it began to
    /// count, so the earliest of those moments bounds its last input, and [`Self::idle_keys`] can
    /// end its scan there without missing an idle branch.
    pub fn settle_restored_order(&mut self) {
        let mut bound = None;
        for (_, entry) in self.entries.iter_mut().rev() {
            let last_input = match bound {
                Some(bound) => entry.idle_since.min(bound),
                None => entry.idle_since,
            };
            entry.last_input = last_input;
            bound = Some(last_input);
        }
    }

    /// Replace the state of one existing branch, keeping its lifetime, its activity and its place
    /// in the eviction order. The branch's lifecycle is unchanged, so the version is too.
    pub fn replace_state(&mut self, key: &K, state: V) -> Option<Arc<V>> {
        let entry = self.entry_mut(key)?;
        let state = Arc::new(state);
        entry.state = state.clone();
        Some(state)
    }

    /// Replace the state of one existing branch as a change of its lifecycle: the branch keeps its
    /// lifetime, its activity and its place in the eviction order, and the version advances, so
    /// the lifecycle's next checkpoint records the new state.
    pub fn record_state(&mut self, key: &K, state: V) -> Option<Arc<V>> {
        let state = self.replace_state(key, state)?;
        self.bump_version();
        Some(state)
    }

    /// Replace, as a change of its lifecycle, the state of every branch for which `change` returns
    /// a new one: each keeps its lifetime, its activity and its place in the eviction order, and
    /// the version advances once if any state changed. Returns whether one did.
    pub fn record_states(&mut self, mut change: impl FnMut(&V) -> Option<V>) -> bool {
        let mut changed = false;
        for entry in self.entries.values_mut() {
            let Some(state) = change(&entry.state) else {
                continue;
            };
            entry.state = Arc::new(state);
            changed = true;
        }
        if changed {
            self.bump_version();
        }
        changed
    }

    /// Put `state`, a state this registry held before, back as the state of one existing branch,
    /// keeping its lifetime, its activity and its place in the eviction order, as
    /// [`Self::replace_state`] does. Holders of that same state keep sharing it.
    pub fn restore_state(&mut self, key: &K, state: Arc<V>) -> bool {
        let Some(entry) = self.entry_mut(key) else {
            return false;
        };
        entry.state = state;
        true
    }

    pub fn insert_restored(
        &mut self,
        key: K,
        last_ingestion: Timestamp,
        incarnation: u64,
        state: V,
    ) -> Arc<V> {
        self.insert_restored_claimed(key, last_ingestion, incarnation, None, state)
    }

    pub fn insert_restored_claimed(
        &mut self,
        key: K,
        last_ingestion: Timestamp,
        incarnation: u64,
        claimed_in: Option<PartitionEpochNumber>,
        state: V,
    ) -> Arc<V> {
        let state = Arc::new(state);
        let pinned = self.pinned.swap_remove(&key);
        let ordered = self.entries.insert(
            key,
            BranchEntry {
                last_input: last_ingestion,
                idle_since: last_ingestion,
                incarnation,
                claimed_in,
                state: state.clone(),
            },
        );
        let resumes = match pinned.or(ordered) {
            Some(replaced) => replaced.incarnation == incarnation,
            None => false,
        };
        if !resumes {
            self.count_appearance();
        }
        state
    }

    /// Insert a branch whose lifetime another owner assigned. The follower's checkpoint changes
    /// even though it did not choose the incarnation; its revision must also cover that lifetime
    /// so a later handoff can restore it.
    pub fn insert_external_changed(
        &mut self,
        key: K,
        last_ingestion: Timestamp,
        incarnation: u64,
        state: V,
    ) -> Arc<V> {
        self.insert_external_changed_claimed(key, last_ingestion, incarnation, None, state)
    }

    pub fn insert_external_changed_claimed(
        &mut self,
        key: K,
        last_ingestion: Timestamp,
        incarnation: u64,
        claimed_in: Option<PartitionEpochNumber>,
        state: V,
    ) -> Arc<V> {
        let state =
            self.insert_restored_claimed(key, last_ingestion, incarnation, claimed_in, state);
        self.version = self.version.max(incarnation);
        self.bump_version();
        state
    }

    /// Insert a branch whose lifecycle changed while it was absent from this registry.
    ///
    /// Unlike restore from a checkpoint or an ownership handoff, this advances the lifecycle
    /// snapshot revision. A replica may already hold the preceding revision, so reusing it for a
    /// different branch set would let the replica acknowledge the preceding payload as current.
    pub fn insert_changed(&mut self, key: K, last_ingestion: Timestamp, state: V) -> Arc<V> {
        let incarnation = self.next_version();
        let state = self.insert_restored(key, last_ingestion, incarnation, state);
        self.bump_version();
        state
    }

    #[cfg(test)]
    pub fn get_or_create_with(
        &mut self,
        key: K,
        now: Timestamp,
        create: impl FnOnce(&K) -> V,
    ) -> GetOrCreateBranch<V> {
        match self.get_or_try_create_with(key, now, |key, _| Ok::<_, ()>(create(key))) {
            Ok(result) => result,
            Err(()) => unreachable!("infallible branch constructor cannot fail"),
        }
    }

    pub fn get_or_try_create_with<E>(
        &mut self,
        key: K,
        now: Timestamp,
        create: impl FnOnce(&K, u64) -> Result<V, E>,
    ) -> Result<GetOrCreateBranch<V>, E> {
        if let Some(state) = self.touch(&key, now) {
            return Ok(GetOrCreateBranch {
                state,
                created: false,
            });
        }

        let incarnation = self.next_version();
        let state = Arc::new(create(&key, incarnation)?);
        self.entries.insert(
            key,
            BranchEntry {
                last_input: now,
                idle_since: now,
                incarnation,
                claimed_in: None,
                state: state.clone(),
            },
        );
        self.count_appearance();
        self.bump_version();
        Ok(GetOrCreateBranch {
            state,
            created: true,
        })
    }

    /// Refresh one existing branch without constructing it. A caller that opens persisted state
    /// asynchronously can perform that work only when this returns `None`, then insert the branch.
    /// A pinned branch is one of the others again, the most recent one.
    pub fn touch(&mut self, key: &K, now: Timestamp) -> Option<Arc<V>> {
        let Some(index) = self.entries.get_index_of(key) else {
            return self.touch_pinned(key, now);
        };
        let state = {
            let entry = self
                .entries
                .get_index_mut(index)
                .verified("the index was just returned by get_index_of on this same map")
                .1;
            entry.last_input = now;
            entry.idle_since = entry.idle_since.max(now);
            entry.state.clone()
        };
        self.bump_version();
        let last_index = self
            .entries
            .len()
            .checked_sub(1)
            .verified("the entry looked up above is still in the map");
        if index != last_index {
            self.entries.move_index(index, last_index);
        }
        Some(state)
    }

    fn touch_pinned(&mut self, key: &K, now: Timestamp) -> Option<Arc<V>> {
        let (key, mut entry) = self.pinned.swap_remove_entry(key)?;
        entry.last_input = now;
        entry.idle_since = entry.idle_since.max(now);
        let state = entry.state.clone();
        self.entries.insert(key, entry);
        self.bump_version();
        Some(state)
    }

    /// Takes the branches `keys` names out of the activity order. Their owner has to keep them for
    /// now, however long they are idle and however many others there are.
    ///
    /// A pinned branch lives on in every other respect. It neither expires nor makes room, takes no
    /// part in what [`Self::unpinned_len`] counts, and costs nothing where branches are selected by
    /// their activity. That lasts until its next activity or [`Self::unpin`].
    ///
    /// A snapshot can list the branches in another order from then on. So this advances the version,
    /// as every other change of that order does: two copies of one version are one and the same.
    pub fn pin(&mut self, keys: &[K]) {
        let taken = self.take_ordered(keys);
        if taken.is_empty() {
            return;
        }
        self.pinned.extend(taken);
        self.bump_version();
    }

    /// Puts the pinned branches among `keys` back into the activity order, as the least recently
    /// active ones: before every other branch, and in the order of their own activity.
    pub fn unpin(&mut self, keys: &[K]) {
        let mut back = Vec::with_capacity(keys.len());
        for key in keys {
            if let Some(entry) = self.pinned.swap_remove_entry(key) {
                back.push(entry);
            }
        }
        match <[(K, BranchEntry<V>); 1]>::try_from(back) {
            Ok([(key, entry)]) => {
                self.entries.shift_insert(0, key, entry);
            }
            Err(back) if back.is_empty() => return,
            Err(mut back) => {
                back.sort_by_key(|(_, entry)| entry.last_input);
                // One pass over the others, where each branch alone would move all of them.
                drop(self.entries.splice(..0, back));
            }
        }
        self.bump_version();
    }

    /// The branches that are not pinned, least recently active first.
    pub fn unpinned(&self) -> impl Iterator<Item = &K> {
        self.entries.keys()
    }

    /// The pinned branches that `selects` names, without a change to any.
    pub fn pinned_keys(&self, mut selects: impl FnMut(&K) -> bool) -> Vec<K> {
        let mut selected = Vec::new();
        for key in self.pinned.keys() {
            if selects(key) {
                selected.push(key.clone());
            }
        }
        selected
    }

    /// Takes the branches `keys` names out of the activity order, the least recently active first.
    fn take_ordered(&mut self, keys: &[K]) -> Vec<(K, BranchEntry<V>)> {
        if let [key] = keys {
            return self.entries.shift_remove_entry(key).into_iter().collect();
        }
        let mut positions = Vec::with_capacity(keys.len());
        for key in keys {
            if let Some(position) = self.entries.get_index_of(key) {
                positions.push(position);
            }
        }
        positions.sort_unstable();
        positions.dedup();
        let Some(last) = positions.last().copied() else {
            return Vec::new();
        };
        // One pass over the branches up to the last of these, where taking out each one alone would
        // move every more recent branch.
        let mut leaving = positions.into_iter().peekable();
        let mut visited = 0..=last;
        self.entries
            .extract_if(..=last, |_, _| {
                let position = visited
                    .next()
                    .verified("the map visits each position of the range once");
                leaving.next_if_eq(&position).is_some()
            })
            .collect()
    }

    pub fn remove(&mut self, key: &K) -> Option<Arc<V>> {
        let entry = match self.entries.shift_remove(key) {
            Some(entry) => entry,
            None => self.pinned.swap_remove(key)?,
        };
        self.bump_version();
        Some(entry.state)
    }

    /// Removes the branches `keys` names, in one change.
    pub fn remove_all(&mut self, keys: &[K]) {
        let held = self.len();
        for key in keys {
            self.pinned.swap_remove(key);
        }
        drop(self.take_ordered(keys));
        if self.len() < held {
            self.bump_version();
        }
    }

    /// Removes every branch that `selects` names in one linear pass, preserving the eviction order
    /// of the remaining branches, and returns their states for asynchronous teardown.
    pub fn remove_matching_states(
        &mut self,
        mut selects: impl FnMut(&K, u64, &Arc<V>) -> bool,
    ) -> Vec<Arc<V>> {
        let mut removed = Vec::new();
        self.entries.retain(|key, entry| {
            if selects(key, entry.incarnation, &entry.state) {
                removed.push(entry.state.clone());
                false
            } else {
                true
            }
        });
        if !removed.is_empty() {
            self.bump_version();
        }
        removed
    }

    pub fn expire(&mut self, now: Timestamp, max_idle: Duration) -> Vec<(K, Arc<V>)> {
        let mut expired = Vec::new();
        while let Some((key, entry)) = self.entries.get_index(0) {
            if !idle_for(now, entry.idle_since, max_idle) {
                break;
            }
            let key = key.clone();
            let (_, entry) = self
                .entries
                .shift_remove_index(0)
                .verified("the loop above observed a front entry in this same map");
            expired.push((key, entry.state));
        }
        if !expired.is_empty() {
            self.bump_version();
        }
        expired
    }

    /// The keys of the branches idle for at least `max_idle` at `now`, least recently active
    /// first, without removing any. The scan ends at the first branch that took input within
    /// `max_idle`, since every branch behind it took input later still. A branch that took none but
    /// had work in hand since is skipped, and so is a branch `passed_over` names, wherever it lies:
    /// neither is selected nor ends the scan.
    pub fn idle_keys(
        &self,
        now: Timestamp,
        max_idle: Duration,
        mut passed_over: impl FnMut(&K, &V) -> bool,
    ) -> Vec<K> {
        let mut idle = Vec::new();
        for (key, entry) in &self.entries {
            if passed_over(key, &entry.state) {
                continue;
            }
            if !idle_for(now, entry.last_input, max_idle) {
                break;
            }
            if !idle_for(now, entry.idle_since, max_idle) {
                continue;
            }
            idle.push(key.clone());
        }
        idle
    }

    /// The `count` least recently active branches that `passed_over` does not name, least recently
    /// active first, or all of those when there are fewer, without removing any.
    pub fn least_recent(&self, count: usize, mut passed_over: impl FnMut(&K) -> bool) -> Vec<K> {
        let mut selected = Vec::new();
        for key in self.entries.keys() {
            if selected.len() == count {
                break;
            }
            if !passed_over(key) {
                selected.push(key.clone());
            }
        }
        selected
    }

    /// The keys of the least recently active branches whose removal brings the branches
    /// `passed_over` does not name within `max_entries`, least recently active first, without
    /// removing any. A branch `passed_over` names neither counts toward the limit nor is selected.
    pub fn keys_over_capacity(
        &self,
        max_entries: NonZeroUsize,
        mut passed_over: impl FnMut(&K, &V) -> bool,
    ) -> Vec<K> {
        if self.entries.len() <= max_entries.get() {
            return Vec::new();
        }
        let mut counted = 0_usize;
        for (key, entry) in &self.entries {
            if !passed_over(key, &entry.state) {
                counted = counted
                    .checked_add(1)
                    .verified("the count is bounded by the entries of this map");
            }
        }
        let Some(excess) = counted.checked_sub(max_entries.get()) else {
            return Vec::new();
        };
        let mut over = Vec::with_capacity(excess);
        for (key, entry) in &self.entries {
            if over.len() == excess {
                break;
            }
            if passed_over(key, &entry.state) {
                continue;
            }
            over.push(key.clone());
        }
        over
    }

    pub fn evict_lru_to_capacity(&mut self, max_entries: NonZeroUsize) -> Vec<(K, Arc<V>)> {
        let mut evicted = Vec::new();
        while self.entries.len() > max_entries.get() {
            let (key, entry) = self
                .entries
                .shift_remove_index(0)
                .verified("the loop above observed a front entry in this same map");
            evicted.push((key, entry.state));
        }
        if !evicted.is_empty() {
            self.bump_version();
        }
        evicted
    }

    #[cfg(test)]
    pub fn clear(&mut self) {
        drop(self.drain());
    }

    pub fn drain(&mut self) -> Vec<(K, Arc<V>)> {
        self.drain_with_claimed_in()
            .into_iter()
            .map(|(key, _, state)| (key, state))
            .collect()
    }

    pub fn drain_with_claimed_in(&mut self) -> Vec<(K, Option<PartitionEpochNumber>, Arc<V>)> {
        if !self.is_empty() {
            self.bump_version();
        }
        let pinned = std::mem::take(&mut self.pinned);
        let ordered = std::mem::take(&mut self.entries);
        pinned
            .into_iter()
            .chain(ordered)
            .map(|(key, entry)| (key, entry.claimed_in, entry.state))
            .collect()
    }

    fn next_version(&self) -> u64 {
        self.version
            .checked_add(1)
            .assured("a registry cannot record 2^64 branch changes")
    }

    fn bump_version(&mut self) {
        self.version = self.next_version();
    }

    fn count_appearance(&mut self) {
        self.appearances = self
            .appearances
            .checked_add(1)
            .assured("a registry cannot begin 2^64 branch lifetimes");
    }
}

impl<K, V> Default for BranchRegistry<K, V>
where
    K: Clone + Eq + Hash,
{
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::{num::NonZeroUsize, time::Duration};

    use meticulous::OptionExt as _;
    use nervix_models::Timestamp;
    use nervix_primitives::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    use super::BranchRegistry;

    #[derive(Clone, Debug)]
    struct KeyWitness {
        identity: u8,
        origin: u8,
    }
    impl PartialEq for KeyWitness {
        fn eq(&self, other: &Self) -> bool {
            self.identity == other.identity
        }
    }
    impl Eq for KeyWitness {}
    impl std::hash::Hash for KeyWitness {
        fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
            std::hash::Hash::hash(&self.identity, state);
        }
    }

    #[test]
    fn externally_assigned_lifetimes_advance_the_follower_checkpoint_past_their_incarnation() {
        let mut registry = BranchRegistry::new();
        registry.insert_external_changed(1, timestamp(1, 0), 7, ());
        assert_eq!(registry.version(), 8);
        assert_eq!(registry.snapshot_entries()[0].incarnation, 7);

        // A later transfer can carry an older owner incarnation, but still changes this
        // follower's checkpoint and must not reuse its previous revision.
        registry.insert_external_changed(2, timestamp(2, 0), 3, ());
        assert_eq!(registry.version(), 9);
        assert_eq!(registry.snapshot_entries().len(), 2);
    }

    #[test]
    fn lifetimes_are_numbered_from_a_lowest_number_and_never_backwards() {
        let mut registry = BranchRegistry::new();
        registry.insert_changed(1, timestamp(1, 0), ());
        registry.number_from(40);
        registry.insert_changed(2, timestamp(2, 0), ());
        registry.insert_changed(3, timestamp(3, 0), ());
        // A registry that counted past the number goes on from where it is.
        for passed in [0, 40, 42] {
            registry.number_from(passed);
        }
        registry.insert_changed(4, timestamp(4, 0), ());
        let numbers = [1, 2, 3, 4].map(|key| registry.incarnation_of(&key));
        assert_eq!(numbers, [Some(1), Some(40), Some(41), Some(42)]);
        assert_eq!(registry.version(), 42);
    }

    #[test]
    fn only_a_lifetime_that_enters_the_registry_counts_as_an_appearance() {
        let mut registry = BranchRegistry::new();
        assert_eq!(registry.appearances(), 0);
        registry.insert_changed(1, timestamp(1, 0), "one");
        registry.insert_external_changed(2, timestamp(1, 0), 9, "two");
        registry.insert_restored(3, timestamp(1, 0), 4, "three");
        registry.get_or_create_with(4, timestamp(1, 0), |_| "four");
        assert_eq!(registry.appearances(), 4);

        // Activity, a replaced state, a key put back under its lifetime and a removal begin none.
        registry.touch(&1, timestamp(2, 0));
        registry.get_or_create_with(4, timestamp(2, 0), |_| "unused");
        registry.replace_state(&2, "two again");
        registry.insert_restored(3, timestamp(2, 0), 4, "three again");
        registry.remove(&1);
        assert_eq!(registry.appearances(), 4);

        // A removed key that returns, and a held key under another incarnation, are new lifetimes.
        registry.insert_changed(1, timestamp(3, 0), "one returned");
        registry.insert_external_changed(2, timestamp(3, 0), 21, "two reborn");
        assert_eq!(registry.appearances(), 6);
    }

    #[test]
    fn replacing_a_key_witness_preserves_incarnation_activity_rank_and_captured_metadata() {
        let mut registry = BranchRegistry::new();
        let key = KeyWitness {
            identity: 1,
            origin: 7,
        };
        let state = registry
            .get_or_create_with(key.clone(), timestamp(1, 0), |_| 41)
            .state;
        registry.get_or_create_with(
            KeyWitness {
                identity: 2,
                origin: 2,
            },
            timestamp(2, 0),
            |_| 42,
        );
        let before = registry.snapshot_entries();
        let version = registry.version();
        let replacement = KeyWitness {
            identity: 1,
            origin: 13,
        };
        assert!(registry.replace_key(replacement.clone()));
        let after = registry.snapshot_entries();
        assert!(registry.version() > version);
        assert_eq!(before[0].key.origin, 7);
        assert_eq!(after[0].key.origin, 13);
        assert_eq!(before[0].incarnation, after[0].incarnation);
        assert_eq!(before[0].last_ingestion, after[0].last_ingestion);
        assert_eq!(
            after
                .iter()
                .map(|entry| entry.key.identity)
                .collect::<Vec<_>>(),
            [1, 2]
        );
        assert!(Arc::ptr_eq(
            &state,
            &registry
                .get(&replacement)
                .assured("the equal identity remains live")
        ));
        assert_eq!(
            registry
                .stored_key(&key)
                .assured("the identity is indexed")
                .origin,
            13
        );
    }

    #[derive(Debug)]
    struct DropCounter(Arc<AtomicUsize>);

    impl Drop for DropCounter {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    impl<K, V> BranchRegistry<K, V>
    where
        K: Clone + Eq + std::hash::Hash,
    {
        fn ordered_keys(&self) -> Vec<K> {
            self.entries.keys().cloned().collect()
        }
    }

    fn timestamp(seconds: i64, nanos: u32) -> Timestamp {
        Timestamp::from_unix_nanos(
            seconds
                .checked_mul(1_000_000_000)
                .and_then(|nanos_part| nanos_part.checked_add(i64::from(nanos)))
                .assured("the test timestamps are small second counts"),
        )
    }

    #[test]
    fn reusing_branch_promotes_it_to_the_back() {
        let mut registry = BranchRegistry::<String, usize>::new();
        let now = timestamp(1, 0);

        registry.get_or_create_with("acme".to_string(), now, |_| 1);
        registry.get_or_create_with("globex".to_string(), now, |_| 2);
        let result = registry.get_or_create_with("acme".to_string(), now, |_| 3);

        assert!(!result.created);
        assert_eq!(*result.state, 1);
        assert_eq!(
            registry.ordered_keys(),
            vec!["globex".to_string(), "acme".to_string()]
        );
    }

    #[test]
    fn instances_lists_every_live_branch_once_with_its_state_in_activity_order() {
        let mut registry = BranchRegistry::<String, usize>::new();
        registry.get_or_create_with("acme".to_string(), timestamp(1, 0), |_| 1);
        registry.get_or_create_with("globex".to_string(), timestamp(2, 0), |_| 2);
        registry.get_or_create_with("initech".to_string(), timestamp(3, 0), |_| 3);
        registry.touch(&"acme".to_string(), timestamp(4, 0));
        registry.remove(&"globex".to_string());

        let listed = registry
            .branches()
            .map(|(key, state)| (key.clone(), **state))
            .collect::<Vec<_>>();
        assert_eq!(
            listed,
            vec![("initech".to_string(), 3), ("acme".to_string(), 1)]
        );
    }

    #[test]
    fn recreated_key_gets_a_new_incarnation_while_a_touch_keeps_its_lifetime() {
        let mut registry = BranchRegistry::<String, usize>::new();
        registry.get_or_create_with("acme".to_string(), timestamp(1, 0), |_| 1);
        let first = registry.snapshot_entries()[0].incarnation;
        registry.get_or_create_with("acme".to_string(), timestamp(2, 0), |_| 2);
        assert_eq!(registry.snapshot_entries()[0].incarnation, first);
        registry.remove(&"acme".to_string());
        registry.get_or_create_with("acme".to_string(), timestamp(3, 0), |_| 3);
        assert!(registry.snapshot_entries()[0].incarnation > first);
    }

    #[test]
    fn get_and_replace_state_keep_the_lifetime_activity_and_order() {
        let mut registry = BranchRegistry::<String, usize>::new();
        registry.get_or_create_with("acme".to_string(), timestamp(1, 0), |_| 1);
        registry.get_or_create_with("globex".to_string(), timestamp(2, 0), |_| 2);
        let version = registry.version();
        let lifetimes = registry.snapshot_entries();

        assert_eq!(
            registry.get(&"acme".to_string()).map(|state| *state),
            Some(1)
        );
        let replaced = registry.replace_state(&"acme".to_string(), 3);
        assert_eq!(replaced.map(|state| *state), Some(3));
        assert_eq!(registry.replace_state(&"initech".to_string(), 4), None);

        assert_eq!(
            registry.get(&"acme".to_string()).map(|state| *state),
            Some(3)
        );
        assert_eq!(registry.version(), version);
        assert_eq!(
            registry.ordered_keys(),
            vec!["acme".to_string(), "globex".to_string()]
        );
        let after = registry.snapshot_entries();
        assert_eq!(after.len(), lifetimes.len());
        for (before, after) in lifetimes.iter().zip(&after) {
            assert_eq!(before.key, after.key);
            assert_eq!(before.incarnation, after.incarnation);
            assert_eq!(before.last_ingestion, after.last_ingestion);
        }
    }

    #[test]
    fn expire_removes_the_oldest_idle_branches() {
        let base = timestamp(31, 0);
        let mut registry = BranchRegistry::<String, usize>::new();

        registry.get_or_create_with("acme".to_string(), timestamp(0, 0), |_| 1);
        registry.get_or_create_with("globex".to_string(), timestamp(26, 0), |_| 2);
        registry.get_or_create_with("initech".to_string(), base, |_| 3);

        let expired = registry.expire(base, Duration::from_secs(30));

        assert_eq!(
            expired
                .into_iter()
                .map(|(key, state)| (key, *state))
                .collect::<Vec<_>>(),
            vec![("acme".to_string(), 1)]
        );
        assert_eq!(
            registry.ordered_keys(),
            vec!["globex".to_string(), "initech".to_string()]
        );
    }

    #[test]
    fn evict_lru_to_capacity_removes_front_entries() {
        let mut registry = BranchRegistry::<String, usize>::new();

        registry.get_or_create_with("acme".to_string(), timestamp(1, 0), |_| 1);
        registry.get_or_create_with("globex".to_string(), timestamp(2, 0), |_| 2);
        registry.get_or_create_with("initech".to_string(), timestamp(3, 0), |_| 3);

        let evicted = registry.evict_lru_to_capacity(NonZeroUsize::MIN);

        assert_eq!(
            evicted
                .into_iter()
                .map(|(key, state)| (key, *state))
                .collect::<Vec<_>>(),
            vec![("acme".to_string(), 1), ("globex".to_string(), 2)]
        );
        assert_eq!(registry.ordered_keys(), vec!["initech".to_string()]);
    }

    #[test]
    fn evict_lru_to_capacity_keeps_recently_touched_entries() {
        let mut registry = BranchRegistry::<String, usize>::new();

        registry.get_or_create_with("acme".to_string(), timestamp(1, 0), |_| 1);
        registry.get_or_create_with("globex".to_string(), timestamp(2, 0), |_| 2);
        registry.get_or_create_with("acme".to_string(), timestamp(3, 0), |_| 1);

        let evicted = registry.evict_lru_to_capacity(NonZeroUsize::MIN);

        assert_eq!(
            evicted
                .into_iter()
                .map(|(key, state)| (key, *state))
                .collect::<Vec<_>>(),
            vec![("globex".to_string(), 2)]
        );
        assert_eq!(registry.ordered_keys(), vec!["acme".to_string()]);
    }

    #[test]
    fn idle_keys_select_what_expire_would_remove_without_removing_it() {
        let base = timestamp(31, 0);
        let mut registry = BranchRegistry::<String, usize>::new();
        registry.get_or_create_with("acme".to_string(), timestamp(0, 0), |_| 1);
        registry.get_or_create_with("globex".to_string(), timestamp(1, 0), |_| 2);
        registry.get_or_create_with("initech".to_string(), timestamp(26, 0), |_| 3);
        registry.get_or_create_with("umbrella".to_string(), timestamp(0, 0), |_| 4);
        let version = registry.version();

        let idle = registry.idle_keys(base, Duration::from_secs(30), |_, _| false);

        assert_eq!(idle, vec!["acme".to_string(), "globex".to_string()]);
        assert_eq!(
            registry.ordered_keys(),
            vec![
                "acme".to_string(),
                "globex".to_string(),
                "initech".to_string(),
                "umbrella".to_string(),
            ],
            "selecting idle branches removes none of them"
        );
        assert_eq!(registry.version(), version, "nor changes the lifecycle");
        assert_eq!(
            registry.expire(base, Duration::from_secs(30)).len(),
            idle.len(),
            "the selection is what an expiry removes"
        );
    }

    #[test]
    fn idle_keys_skip_a_passed_over_branch_without_ending_the_scan() {
        let base = timestamp(31, 0);
        let mut registry = BranchRegistry::<String, usize>::new();
        registry.get_or_create_with("acme".to_string(), timestamp(0, 0), |_| 1);
        registry.get_or_create_with("globex".to_string(), timestamp(1, 0), |_| 2);
        registry.get_or_create_with("initech".to_string(), timestamp(26, 0), |_| 3);

        let idle = registry.idle_keys(base, Duration::from_secs(30), |key, _| key == "acme");

        assert_eq!(idle, vec!["globex".to_string()]);
    }

    #[test]
    fn a_branch_with_work_in_hand_is_not_idle_and_keeps_its_place_in_the_eviction_order() {
        let ttl = Duration::from_secs(30);
        let mut registry = BranchRegistry::<String, usize>::new();
        registry.get_or_create_with("acme".to_string(), timestamp(0, 0), |_| 1);
        registry.get_or_create_with("globex".to_string(), timestamp(1, 0), |_| 2);
        let version = registry.version();

        registry.count_idle_from(&"acme".to_string(), timestamp(31, 0));
        assert_eq!(registry.version(), version + 1, "the checkpoint changes");
        registry.count_idle_from(&"acme".to_string(), timestamp(5, 0));
        assert_eq!(
            registry.idle_since(&"acme".to_string()),
            Some(timestamp(31, 0)),
            "an earlier moment does not move it back"
        );

        assert_eq!(
            registry.idle_keys(timestamp(32, 0), ttl, |_, _| false),
            vec!["globex".to_string()],
            "the busy branch in front ends no scan"
        );
        assert_eq!(
            registry.last_activity_of(&"acme".to_string()),
            Some(timestamp(0, 0))
        );
        assert_eq!(
            registry.ordered_keys(),
            vec!["acme".to_string(), "globex".to_string()]
        );
        assert_eq!(
            registry.idle_keys(timestamp(61, 0), ttl, |_, _| false),
            vec!["acme".to_string(), "globex".to_string()]
        );
    }

    #[test]
    fn a_restored_registry_finds_every_idle_branch_behind_one_that_was_busy() {
        let ttl = Duration::from_secs(30);
        let mut before = BranchRegistry::<String, usize>::new();
        before.get_or_create_with("acme".to_string(), timestamp(0, 0), |_| 1);
        before.get_or_create_with("globex".to_string(), timestamp(10, 0), |_| 2);
        before.get_or_create_with("initech".to_string(), timestamp(40, 0), |_| 3);
        before.count_idle_from(&"acme".to_string(), timestamp(35, 0));

        let mut restored = BranchRegistry::<String, usize>::new();
        for entry in before.snapshot_entries() {
            restored.insert_restored(entry.key, entry.last_ingestion, entry.incarnation, 0);
        }
        restored.settle_restored_order();

        for now in [timestamp(41, 0), timestamp(65, 0), timestamp(70, 0)] {
            assert_eq!(
                restored.idle_keys(now, ttl, |_, _| false),
                before.idle_keys(now, ttl, |_, _| false),
            );
        }
        assert_eq!(
            restored.idle_keys(timestamp(41, 0), ttl, |_, _| false),
            vec!["globex".to_string()]
        );
    }

    #[test]
    fn keys_over_capacity_select_the_oldest_branches_the_limit_leaves_out() {
        let mut registry = BranchRegistry::<String, usize>::new();
        registry.get_or_create_with("acme".to_string(), timestamp(1, 0), |_| 1);
        registry.get_or_create_with("globex".to_string(), timestamp(2, 0), |_| 2);
        registry.get_or_create_with("initech".to_string(), timestamp(3, 0), |_| 3);
        let version = registry.version();

        let over = registry.keys_over_capacity(NonZeroUsize::MIN, |_, _| false);

        assert_eq!(over, vec!["acme".to_string(), "globex".to_string()]);
        assert_eq!(
            registry.ordered_keys().len(),
            3,
            "selecting removes nothing"
        );
        assert_eq!(registry.version(), version);
        assert!(
            registry
                .keys_over_capacity(NonZeroUsize::new(3).assured("three is not zero"), |_, _| {
                    false
                })
                .is_empty(),
            "a registry within its limit has nothing over it"
        );
    }

    #[test]
    fn keys_over_capacity_neither_count_nor_select_a_passed_over_branch() {
        let mut registry = BranchRegistry::<String, usize>::new();
        registry.get_or_create_with("acme".to_string(), timestamp(1, 0), |_| 1);
        registry.get_or_create_with("globex".to_string(), timestamp(2, 0), |_| 2);
        registry.get_or_create_with("initech".to_string(), timestamp(3, 0), |_| 3);
        let two = NonZeroUsize::new(2).assured("two is not zero");

        assert!(
            registry
                .keys_over_capacity(two, |key, _| key == "acme")
                .is_empty(),
            "the passed-over branch does not count toward the limit"
        );
        assert_eq!(
            registry.keys_over_capacity(NonZeroUsize::MIN, |key, _| key == "acme"),
            vec!["globex".to_string()],
            "and is never selected"
        );
    }

    #[test]
    fn a_restored_state_keeps_the_branch_and_is_shared_with_its_holders() {
        let mut registry = BranchRegistry::<String, usize>::new();
        let original = registry
            .get_or_create_with("acme".to_string(), timestamp(1, 0), |_| 1)
            .state;
        registry.get_or_create_with("globex".to_string(), timestamp(2, 0), |_| 2);
        let version = registry.version();
        let before = registry.snapshot_entries();

        registry.replace_state(&"acme".to_string(), 7);
        assert!(registry.restore_state(&"acme".to_string(), original.clone()));

        assert!(Arc::ptr_eq(
            &original,
            &registry
                .get(&"acme".to_string())
                .assured("the branch stays in the registry")
        ));
        assert_eq!(registry.version(), version);
        let after = registry.snapshot_entries();
        assert_eq!(before[0].incarnation, after[0].incarnation);
        assert_eq!(
            registry.ordered_keys(),
            vec!["acme".to_string(), "globex".to_string()]
        );
        assert!(!registry.restore_state(&"initech".to_string(), original));
    }

    /// The branches `1` to `count`, the first one the least recently active. The state of each is its
    /// key.
    fn numbered(count: u8) -> BranchRegistry<u8, u8> {
        let mut registry = BranchRegistry::new();
        for key in 1..=count {
            registry.get_or_create_with(key, timestamp(i64::from(key), 0), |key| *key);
        }
        registry
    }

    /// The keys a snapshot of `registry` lists, in its order.
    fn listed(registry: &BranchRegistry<u8, u8>) -> Vec<u8> {
        registry
            .snapshot_entries()
            .into_iter()
            .map(|entry| entry.key)
            .collect()
    }

    #[test]
    fn a_pinned_branch_lives_on_without_a_place_in_the_activity_order() {
        let mut registry = numbered(4);
        let lifetime = registry.incarnation_of(&1);
        let appearances = registry.appearances();

        registry.pin(&[1, 2]);

        assert_eq!(registry.len(), 4);
        assert_eq!(registry.unpinned_len(), 2);
        assert_eq!(registry.appearances(), appearances);
        assert!(registry.contains_key(&1));
        assert_eq!(registry.stored_key(&1), Some(&1));
        assert_eq!(registry.incarnation_of(&1), lifetime);
        assert_eq!(registry.last_activity_of(&1), Some(timestamp(1, 0)));
        assert_eq!(registry.get(&1).map(|state| *state), Some(1));
        assert_eq!(registry.replace_state(&1, 11).map(|state| *state), Some(11));
        assert!(registry.restore_state(&2, Arc::new(12)));
        assert_eq!(
            registry
                .branches()
                .map(|(key, state)| (*key, **state))
                .collect::<Vec<_>>(),
            [(1, 11), (2, 12), (3, 3), (4, 4)]
        );
        assert_eq!(registry.states().len(), 4);

        // Whatever selects branches by their activity passes over both.
        let now = timestamp(100, 0);
        let idle_time = Duration::from_secs(1);
        assert_eq!(registry.least_recent(4, |_| false), [3, 4]);
        assert_eq!(registry.idle_keys(now, idle_time, |_, _| false), [3, 4]);
        assert_eq!(
            registry.keys_over_capacity(NonZeroUsize::MIN, |_, _| false),
            [3]
        );
        let evicted = registry.evict_lru_to_capacity(NonZeroUsize::MIN);
        assert_eq!(evicted.len(), 1);
        assert_eq!(registry.expire(now, idle_time).len(), 1);
        assert_eq!(registry.unpinned_len(), 0);
        assert!(!registry.is_empty());
        assert_eq!(registry.pinned_keys(|_| true), [1, 2]);
        assert_eq!(registry.pinned_keys(|key| *key == 2), [2]);
    }

    #[test]
    fn activity_brings_a_pinned_branch_back_as_the_most_recent_one() {
        let mut registry = numbered(3);
        let lifetime = registry.incarnation_of(&1);
        let appearances = registry.appearances();
        registry.pin(&[1, 2]);
        let pinned = registry.version();

        let state = registry.touch(&1, timestamp(9, 0));

        assert_eq!(state.map(|state| *state), Some(1));
        assert_eq!(registry.ordered_keys(), [3, 1]);
        assert_eq!(registry.pinned_keys(|_| true), [2]);
        assert_eq!(registry.last_activity_of(&1), Some(timestamp(9, 0)));
        assert_eq!(registry.incarnation_of(&1), lifetime);
        assert_eq!(registry.appearances(), appearances);
        assert!(registry.version() > pinned, "a snapshot lists it elsewhere");
    }

    #[test]
    fn an_unpinned_branch_is_the_first_one_to_leave() {
        let mut registry = numbered(5);
        registry.pin(&[4, 1, 3]);
        assert_eq!(registry.ordered_keys(), [2, 5]);

        registry.unpin(&[3]);
        assert_eq!(registry.ordered_keys(), [3, 2, 5]);
        registry.unpin(&[4, 1]);
        assert_eq!(registry.ordered_keys(), [1, 4, 3, 2, 5]);
        assert_eq!(registry.least_recent(2, |_| false), [1, 4]);
    }

    /// Whoever starts from a snapshot knows of no pin. If the pinned branches came first, one that
    /// was active a moment ago would make room before all the others.
    #[test]
    fn a_snapshot_lists_a_pinned_branch_where_its_activity_places_it() {
        for pinned_bits in 0_u8..32 {
            let mut registry = numbered(5);
            for key in 1..=5 {
                if pinned_bits >> (key - 1) & 1 == 1 {
                    registry.pin(&[key]);
                }
            }
            assert_eq!(
                listed(&registry),
                [1, 2, 3, 4, 5],
                "{pinned_bits:05b} pinned"
            );
        }

        let mut registry = numbered(5);
        registry.pin(&[4, 1, 2]);
        registry.touch(&1, timestamp(8, 0));
        registry.touch(&3, timestamp(9, 0));
        assert_eq!(listed(&registry), [2, 4, 5, 1, 3]);
    }

    /// A branch that another registry gives away enters behind all others, with the older activity it
    /// had there. A pinned one still leaves before those that were active after it.
    #[test]
    fn a_snapshot_lists_a_pinned_branch_before_the_first_one_that_was_active_later() {
        let mut registry = BranchRegistry::new();
        registry.insert_restored(1_u8, timestamp(10, 0), 1, 1);
        registry.insert_restored(2, timestamp(40, 0), 2, 2);
        registry.pin(&[1, 2]);
        registry.get_or_create_with(3, timestamp(65, 0), |key| *key);
        registry.get_or_create_with(4, timestamp(66, 0), |key| *key);
        registry.insert_restored(5, timestamp(20, 0), 5, 5);
        assert_eq!(listed(&registry), [1, 2, 3, 4, 5]);
    }

    #[test]
    fn a_snapshot_places_a_pinned_branch_among_equal_activities_and_around_a_clock_set_back() {
        let active_at = |seconds: [i64; 4]| {
            let mut registry = BranchRegistry::new();
            for (key, second) in (1_u8..).zip(seconds) {
                registry.get_or_create_with(key, timestamp(second, 0), |key| *key);
            }
            registry
        };

        let mut at_one_moment = active_at([1, 1, 1, 1]);
        at_one_moment.pin(&[1, 3]);
        assert_eq!(listed(&at_one_moment), [2, 4, 1, 3]);

        let mut around_a_clock_set_back = active_at([10, 7, 5, 3]);
        around_a_clock_set_back.pin(&[2]);
        assert_eq!(listed(&around_a_clock_set_back), [2, 1, 3, 4]);
        around_a_clock_set_back.pin(&[4]);
        assert_eq!(listed(&around_a_clock_set_back), [4, 2, 1, 3]);
    }

    #[test]
    fn a_change_of_several_branches_ends_like_one_after_another() {
        for chosen_bits in 0_u8..64 {
            let mut chosen = Vec::new();
            for key in 1_u8..=6 {
                if chosen_bits >> (key - 1) & 1 == 1 {
                    chosen.push(key);
                }
            }
            let changes = u64::from(!chosen.is_empty());

            let mut together = numbered(6);
            let mut in_turn = numbered(6);
            let version = together.version();
            together.pin(&chosen);
            for key in &chosen {
                in_turn.pin(&[*key]);
            }
            assert_eq!(together.ordered_keys(), in_turn.ordered_keys());
            assert_eq!(listed(&together), listed(&in_turn), "{chosen:?} pinned");
            assert_eq!(together.version(), version + changes);

            together.unpin(&chosen);
            // Each one goes before the one that came back before it.
            for key in chosen.iter().rev() {
                in_turn.unpin(&[*key]);
            }
            assert_eq!(together.unpinned_len(), 6);
            assert_eq!(listed(&together), listed(&in_turn), "{chosen:?} unpinned");
            assert_eq!(together.version(), version + 2 * changes);

            // The third one is pinned as the others leave.
            let mut together = numbered(6);
            let mut in_turn = numbered(6);
            together.pin(&[3]);
            in_turn.pin(&[3]);
            let version = together.version();
            together.remove_all(&chosen);
            for key in &chosen {
                in_turn.remove(key);
            }
            assert_eq!(together.ordered_keys(), in_turn.ordered_keys());
            assert_eq!(listed(&together), listed(&in_turn), "{chosen:?} removed");
            assert_eq!(together.version(), version + changes);
        }
    }

    #[test]
    fn a_key_that_is_named_twice_or_not_held_changes_nothing_else() {
        let mut registry = numbered(4);
        registry.pin(&[2, 9, 2]);
        assert_eq!(registry.ordered_keys(), [1, 3, 4]);
        assert_eq!(registry.pinned_keys(|_| true), [2]);

        registry.unpin(&[2, 1, 2]);
        assert_eq!(registry.ordered_keys(), [2, 1, 3, 4]);

        registry.remove_all(&[4, 9, 4, 1]);
        assert_eq!(registry.ordered_keys(), [2, 3]);
    }

    /// Two copies of a registry at one version have to be equal, and they list its branches in order.
    #[test]
    fn the_version_advances_with_every_change_of_the_order_a_snapshot_lists() {
        let mut registry = numbered(3);
        // The clock was set back, so the branch that was active last has the earliest activity.
        registry.touch(&1, timestamp(0, 0));
        assert_eq!(listed(&registry), [2, 3, 1]);
        let ordered = registry.version();
        registry.pin(&[1]);
        assert_eq!(listed(&registry), [1, 2, 3]);
        let pinned = registry.version();
        assert!(pinned > ordered);

        // Nothing of this changes the order.
        registry.pin(&[]);
        registry.pin(&[1]);
        registry.unpin(&[]);
        registry.unpin(&[2]);
        registry.remove_all(&[9]);
        assert_eq!(listed(&registry), [1, 2, 3]);
        assert_eq!(registry.version(), pinned);

        registry.pin(&[3]);
        let both = registry.version();
        registry.unpin(&[3]);
        assert_eq!(listed(&registry), [1, 3, 2]);
        assert!(registry.version() > both);
    }

    #[test]
    fn a_pinned_key_takes_a_new_witness_and_a_new_lifetime() {
        let mut registry = BranchRegistry::new();
        for identity in 1..=2 {
            let key = KeyWitness {
                identity,
                origin: 7,
            };
            registry.insert_restored(key, timestamp(1, 0), 5, identity);
        }
        let renewed = KeyWitness {
            identity: 1,
            origin: 13,
        };
        registry.pin(std::slice::from_ref(&renewed));

        assert!(registry.replace_key(renewed.clone()));
        let pinned = registry.pinned_keys(|_| true);
        assert_eq!(pinned.len(), 1, "it stays pinned");
        assert_eq!(pinned[0].origin, 13);

        // The same lifetime begins nothing new, and either one has its place in the order again.
        registry.insert_restored(renewed.clone(), timestamp(2, 0), 5, 1);
        assert_eq!(registry.appearances(), 2);
        assert_eq!(registry.unpinned_len(), 2);
        registry.pin(std::slice::from_ref(&renewed));
        registry.insert_restored(renewed, timestamp(3, 0), 6, 1);
        assert_eq!(registry.appearances(), 3);
        assert_eq!(registry.len(), 2);
        assert_eq!(registry.unpinned_len(), 2);
    }

    #[test]
    fn a_drained_registry_hands_out_its_pinned_branches_too() {
        let mut registry = numbered(3);
        registry.pin(&[2]);
        assert_eq!(registry.remove(&2).map(|state| *state), Some(2));
        registry.pin(&[3]);

        let drained = registry
            .drain()
            .into_iter()
            .map(|(key, state)| (key, *state))
            .collect::<Vec<_>>();

        assert_eq!(drained, [(3, 3), (1, 1)]);
        assert!(registry.is_empty());
        assert_eq!(registry.len(), 0);
    }

    #[test]
    fn recording_states_changes_only_what_the_change_returns_and_advances_the_version_once() {
        let mut registry = BranchRegistry::new();
        registry.insert_changed("acme".to_string(), timestamp(1, 0), 1_u32);
        registry.insert_changed("globex".to_string(), timestamp(2, 0), 2_u32);
        registry.touch(&"acme".to_string(), timestamp(3, 0));
        let before = registry.snapshot_entries();
        let version = registry.version();

        // A change that returns nothing for every branch changes neither a state nor the version.
        assert!(!registry.record_states(|_| None));
        assert_eq!(registry.version(), version);

        let changed = registry.record_states(|state| {
            if *state == 2 {
                return Some(20);
            }
            None
        });
        assert!(changed);
        assert_eq!(registry.version(), version + 1);
        let globex = registry
            .get(&"globex".to_string())
            .verified("globex is held");
        assert_eq!(*globex, 20);
        let acme = registry.get(&"acme".to_string()).verified("acme is held");
        assert_eq!(*acme, 1);

        // Each branch keeps its lifetime, its activity and its place in the eviction order.
        let after = registry.snapshot_entries();
        assert_eq!(after.len(), before.len());
        for (before, after) in before.iter().zip(&after) {
            assert_eq!(after.key, before.key);
            assert_eq!(after.incarnation, before.incarnation);
            assert_eq!(after.last_ingestion, before.last_ingestion);
        }
        assert_eq!(
            registry.ordered_keys(),
            vec!["globex".to_string(), "acme".to_string()]
        );
    }

    #[test]
    fn clear_and_drop_release_state_once() {
        let drops = Arc::new(AtomicUsize::new(0));

        {
            let mut registry = BranchRegistry::<String, DropCounter>::new();
            registry.get_or_create_with("acme".to_string(), timestamp(1, 0), |_| {
                DropCounter(drops.clone())
            });
            registry.get_or_create_with("globex".to_string(), timestamp(2, 0), |_| {
                DropCounter(drops.clone())
            });
            registry.pin(&["globex".to_string()]);

            registry.clear();
            assert_eq!(drops.load(Ordering::Relaxed), 2);

            registry.get_or_create_with("initech".to_string(), timestamp(3, 0), |_| {
                DropCounter(drops.clone())
            });
        }

        assert_eq!(drops.load(Ordering::Relaxed), 3);
    }

    #[test]
    fn remove_matching_states_preserves_order_and_bumps_version_only_on_removal() {
        let mut registry = BranchRegistry::<String, usize>::new();
        registry.get_or_create_with("acme".to_string(), timestamp(1, 0), |_| 10);
        registry.get_or_create_with("globex".to_string(), timestamp(2, 0), |_| 20);
        registry.get_or_create_with("initech".to_string(), timestamp(3, 0), |_| 30);
        registry.get_or_create_with("umbrella".to_string(), timestamp(4, 0), |_| 40);

        let before_noop = registry.version();
        let none_removed = registry.remove_matching_states(|_, _, _| false);
        assert!(none_removed.is_empty());
        assert_eq!(registry.version(), before_noop);

        let removed =
            registry.remove_matching_states(|key, _, state| key == "acme" || **state == 30);
        let removed_values: Vec<usize> = removed.into_iter().map(|state| *state).collect();
        assert_eq!(removed_values, vec![10, 30]);
        assert!(registry.version() > before_noop);
        assert_eq!(
            registry.ordered_keys(),
            vec!["globex".to_string(), "umbrella".to_string()]
        );
    }
}
