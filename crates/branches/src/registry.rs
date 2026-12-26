//! Branch lifetime registry and least-recently-used eviction order.
//!
//! Layer: data plane.
//! - **Owns.** Branch identity, incarnation assignment, activity order, and eviction.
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
use nervix_models::Timestamp;
use nervix_primitives::sync::Arc;

use crate::expiry::idle_for;

pub struct BranchRegistry<K, V>
where
    K: Clone + Eq + Hash,
{
    entries: IndexMap<K, BranchEntry<V>, ahash::RandomState>,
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
    state: Arc<V>,
}

/// The branch lifetime recorded by the lifecycle checkpoint, independent of later LRU touches.
#[derive(Debug, Clone)]
pub struct BranchSnapshotEntry<K> {
    pub key: K,
    /// When the branch's idle time counts from: its last input, or the later moment it was last
    /// known to have work in hand. The order of the entries is that of their last input.
    pub last_ingestion: Timestamp,
    pub incarnation: u64,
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
            version: 0,
            appearances: 0,
        }
    }

    /// Whether this registry holds any branch.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// How many branches this registry holds.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn states(&self) -> Vec<Arc<V>> {
        self.entries
            .values()
            .map(|entry| entry.state.clone())
            .collect()
    }

    /// Every live branch with its key, least recently active first.
    pub fn branches(&self) -> impl Iterator<Item = (&K, &Arc<V>)> {
        self.entries.iter().map(|(key, entry)| (key, &entry.state))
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

    pub fn snapshot_entries(&self) -> Vec<BranchSnapshotEntry<K>> {
        self.entries
            .iter()
            .map(|(key, entry)| BranchSnapshotEntry {
                key: key.clone(),
                last_ingestion: entry.idle_since,
                incarnation: entry.incarnation,
            })
            .collect()
    }

    pub fn contains_key(&self, key: &K) -> bool {
        self.entries.contains_key(key)
    }

    pub fn stored_key(&self, key: &K) -> Option<&K> {
        self.entries.get_key_value(key).map(|(key, _)| key)
    }

    /// Replace metadata of an equal key without changing its identity, lifetime or LRU rank.
    /// Captured snapshots retain their immutable key values. This advances the lifecycle revision.
    pub fn replace_key(&mut self, key: K) -> bool {
        let Some(index) = self.entries.get_index_of(&key) else {
            return false;
        };
        let (stored, _) = self
            .entries
            .get_index_mut2(index)
            .verified("the key was just found in this registry");
        *stored = key;
        self.bump_version();
        true
    }

    /// The state of one branch, without refreshing its activity or its place in the eviction order.
    pub fn get(&self, key: &K) -> Option<Arc<V>> {
        self.entries.get(key).map(|entry| entry.state.clone())
    }

    /// The lifetime assigned when this key entered the registry, unchanged by activity touches.
    pub fn incarnation_of(&self, key: &K) -> Option<u64> {
        self.entries.get(key).map(|entry| entry.incarnation)
    }

    /// The latest accepted activity of this lifetime, without changing its LRU position.
    pub fn last_activity_of(&self, key: &K) -> Option<Timestamp> {
        self.entries.get(key).map(|entry| entry.last_input)
    }

    /// When the idle time of this lifetime counts from.
    pub fn idle_since(&self, key: &K) -> Option<Timestamp> {
        self.entries.get(key).map(|entry| entry.idle_since)
    }

    /// Whether the branch has been idle for at least `max_idle` at `now`.
    pub fn is_idle(&self, key: &K, now: Timestamp, max_idle: Duration) -> bool {
        self.entries
            .get(key)
            .is_some_and(|entry| idle_for(now, entry.idle_since, max_idle))
    }

    /// Count the branch's idle time from `at`, a moment at which it had work in hand, unless it
    /// counts from a later one already. The branch keeps its place in the eviction order, which
    /// follows its input alone.
    pub fn count_idle_from(&mut self, key: &K, at: Timestamp) {
        let Some(entry) = self.entries.get_mut(key) else {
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
        let entry = self.entries.get_mut(key)?;
        let state = Arc::new(state);
        entry.state = state.clone();
        Some(state)
    }

    /// Put `state`, a state this registry held before, back as the state of one existing branch,
    /// keeping its lifetime, its activity and its place in the eviction order, as
    /// [`Self::replace_state`] does. Holders of that same state keep sharing it.
    pub fn restore_state(&mut self, key: &K, state: Arc<V>) -> bool {
        let Some(entry) = self.entries.get_mut(key) else {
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
        let state = Arc::new(state);
        let replaced = self.entries.insert(
            key,
            BranchEntry {
                last_input: last_ingestion,
                idle_since: last_ingestion,
                incarnation,
                state: state.clone(),
            },
        );
        let resumes = match replaced {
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
        let state = self.insert_restored(key, last_ingestion, incarnation, state);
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
    pub fn touch(&mut self, key: &K, now: Timestamp) -> Option<Arc<V>> {
        let index = self.entries.get_index_of(key)?;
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

    pub fn remove(&mut self, key: &K) -> Option<Arc<V>> {
        let entry = self.entries.shift_remove(key);
        if entry.is_some() {
            self.bump_version();
        }
        entry.map(|entry| entry.state)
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

    /// Removes the `count` least recently active branches that `selects` names, least recently
    /// active first, or every branch it names when it names fewer. Branches it does not name keep
    /// their place and their order. The scan walks from the least recently active branch and stops
    /// at the `count`-th branch `selects` names, so it visits each branch at most once and only
    /// those older than the last one it removes.
    pub fn evict_lru_matching(
        &mut self,
        count: usize,
        mut selects: impl FnMut(&K) -> bool,
    ) -> Vec<(K, Arc<V>)> {
        let mut evicted = Vec::with_capacity(count);
        let mut position = 0usize;
        while evicted.len() < count {
            let Some((key, _)) = self.entries.get_index(position) else {
                break;
            };
            if !selects(key) {
                position = position.checked_add(1).verified(
                    "the scan stops at the last entry, whose position is below usize::MAX",
                );
                continue;
            }
            // The next entry moves into this position, so the scan stays where it is.
            let (key, entry) = self
                .entries
                .shift_remove_index(position)
                .verified("the entry at this position was read just above");
            evicted.push((key, entry.state));
        }
        if !evicted.is_empty() {
            self.bump_version();
        }
        evicted
    }

    #[cfg(test)]
    pub fn clear(&mut self) {
        if !self.entries.is_empty() {
            self.bump_version();
        }
        self.entries.clear();
    }

    pub fn drain(&mut self) -> Vec<(K, Arc<V>)> {
        let entries = std::mem::take(&mut self.entries);
        if !entries.is_empty() {
            self.bump_version();
        }
        entries
            .into_iter()
            .map(|(key, entry)| (key, entry.state))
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
    fn evict_lru_matching_removes_only_the_oldest_selected_entries() {
        let mut registry = BranchRegistry::<String, usize>::new();

        registry.get_or_create_with("acme".to_string(), timestamp(1, 0), |_| 1);
        registry.get_or_create_with("abc".to_string(), timestamp(2, 0), |_| 2);
        registry.get_or_create_with("globex".to_string(), timestamp(3, 0), |_| 3);
        registry.get_or_create_with("abba".to_string(), timestamp(4, 0), |_| 4);
        registry.get_or_create_with("initech".to_string(), timestamp(5, 0), |_| 5);
        let version = registry.version();

        let evicted = registry.evict_lru_matching(2, |key| key.starts_with('a'));

        assert_eq!(
            evicted
                .into_iter()
                .map(|(key, state)| (key, *state))
                .collect::<Vec<_>>(),
            vec![("acme".to_string(), 1), ("abc".to_string(), 2)]
        );
        assert_eq!(
            registry.ordered_keys(),
            vec![
                "globex".to_string(),
                "abba".to_string(),
                "initech".to_string()
            ]
        );
        assert!(registry.version() > version);

        let unchanged = registry.version();
        assert!(
            registry
                .evict_lru_matching(1, |key| key == "missing")
                .is_empty()
        );
        assert_eq!(registry.version(), unchanged);
        assert_eq!(
            registry
                .evict_lru_matching(5, |key| key.starts_with('a'))
                .into_iter()
                .map(|(key, _)| key)
                .collect::<Vec<_>>(),
            vec!["abba".to_string()]
        );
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
