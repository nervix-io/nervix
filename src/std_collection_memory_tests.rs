//! Owner tests: what std's maps and sets actually allocate never passes the bound derived from
//! their representation.
//!
//! Layer: test harness, outside the product layer order.
//!
//! - **Owns.** The allocation measurement of ordered maps, ordered sets and hash sets built in
//!   ascending, descending and scattered key orders.
//! - **Depends on.** The bounds under test and the test build's counting allocator.
//! - **Must not know.** Who builds these collections in the runtime.

use std::collections::{BTreeMap, BTreeSet};

use nervix_models::{BranchKeyFingerprint, InheritedPartitionOrigin};

use super::*;

/// The orders a map's keys are inserted in: ascending, descending and scattered by a
/// multiplicative step that visits every key once.
fn orders(len: usize) -> [Vec<usize>; 3] {
    let ascending = (0..len).collect::<Vec<_>>();
    let descending = (0..len).rev().collect::<Vec<_>>();
    // 7919 is prime, so stepping by it visits every residue of any smaller length once.
    let scattered = (0..len)
        .map(|index| (index * 7919) % len.max(1))
        .collect::<Vec<_>>();
    [ascending, descending, scattered]
}

/// A fingerprint whose order follows `index`.
fn fingerprint(index: usize) -> BranchKeyFingerprint {
    let mut bytes = [0_u8; 32];
    bytes[..8].copy_from_slice(&u64::try_from(index).unwrap_or(u64::MAX).to_be_bytes());
    BranchKeyFingerprint::new(bytes)
}

#[test]
fn an_ordered_set_of_fingerprints_never_allocates_past_its_bound() {
    for len in (0..=64).chain([100, 257, 1000, 4097]) {
        for order in orders(len) {
            let (allocations, set) = alloc_count::alloc_count!({
                let mut set = BTreeSet::new();
                for index in &order {
                    set.insert(fingerprint(*index));
                }
                set
            });
            assert_eq!(set.len(), len, "every key is in the set");
            assert_eq!(allocations.bytes_deallocated, 0, "inserting frees no node");
            assert_eq!(allocations.realloc_calls, 0, "inserting moves no node");
            let bound = btree_map_bytes::<BranchKeyFingerprint, ()>(len).unwrap_or(u64::MAX);
            let allocated = u64::try_from(allocations.bytes_allocated).unwrap_or(u64::MAX);
            assert!(
                allocated <= bound,
                "a set of {len} keys allocated {allocated} bytes, past its bound of {bound}"
            );
        }
    }
}

#[test]
fn an_ordered_map_of_origins_never_allocates_past_its_bound() {
    for len in (0..=64).chain([100, 257, 1000, 4097]) {
        for order in orders(len) {
            let (allocations, map) = alloc_count::alloc_count!({
                let mut map: BTreeMap<BranchKeyFingerprint, Option<InheritedPartitionOrigin>> =
                    BTreeMap::new();
                for index in &order {
                    map.insert(fingerprint(*index), None);
                }
                map
            });
            assert_eq!(map.len(), len, "every key is in the map");
            assert_eq!(allocations.bytes_deallocated, 0, "inserting frees no node");
            let bound =
                btree_map_bytes::<BranchKeyFingerprint, Option<InheritedPartitionOrigin>>(len)
                    .unwrap_or(u64::MAX);
            let allocated = u64::try_from(allocations.bytes_allocated).unwrap_or(u64::MAX);
            assert!(
                allocated <= bound,
                "a map of {len} entries allocated {allocated} bytes, past its bound of {bound}"
            );
        }
    }
}

#[test]
fn a_hash_set_never_allocates_past_its_bound() {
    for capacity in (0..=300).chain([1000, 4097, 65_537]) {
        let (allocations, set) = alloc_count::alloc_count!({
            let mut set = ahash::HashSet::<Option<u64>>::with_capacity_and_hasher(
                capacity,
                ahash::RandomState::default(),
            );
            for index in 0..capacity {
                set.insert(Some(u64::try_from(index).unwrap_or(u64::MAX)));
            }
            set
        });
        assert_eq!(set.len(), capacity, "every entry is in the set");
        assert_eq!(
            allocations.realloc_calls, 0,
            "a set within its capacity never grows"
        );
        let bound = hash_set_bytes::<Option<u64>>(capacity).unwrap_or(u64::MAX);
        let allocated = u64::try_from(allocations.bytes_allocated).unwrap_or(u64::MAX);
        assert!(
            allocated <= bound,
            "a set of capacity {capacity} allocated {allocated} bytes, past its bound of {bound}"
        );
    }
}

/// An ordered map of any size allocates at most its first leaf and one entry share for each entry
/// past the first, which a branch key's bound counts its fields by.
#[test]
fn every_entry_past_the_first_leaf_adds_at_most_its_share() {
    type Value = Option<InheritedPartitionOrigin>;
    let leaf = btree_map_bytes::<BranchKeyFingerprint, Value>(1).unwrap_or(0);
    let share = btree_entry_share::<BranchKeyFingerprint, Value>().unwrap_or(0);
    for len in 1..=3000_usize {
        let bound = btree_map_bytes::<BranchKeyFingerprint, Value>(len).unwrap_or(u64::MAX);
        let entries = u64::try_from(len - 1).unwrap_or(u64::MAX);
        assert!(
            bound <= leaf + entries * share,
            "a map of {len} entries takes {bound} bytes, past its leaf and {entries} shares"
        );
    }
}
