//! What std's vectors, ordered maps, hash sets and shared handles hold for a number of entries.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The most an ordered map or a hash set of a given number of entries allocates, by
//!   the representation std gives them: the B-tree's nodes and the hash table's buckets and
//!   control bytes; the most a vector or a hash table holds while it grows to its size; and the
//!   allocation std's shared handle and the boundary's shared handle hold one value in.
//! - **Depends on.** The entries' own sizes and std's node and table layout.
//! - **Must not know.** Who builds the maps and sets, or what their keys mean.
//!
//! Each bound is an upper bound on every map or set of that many entries, whatever order they
//! were inserted in. The owner tests measure the allocations of maps and sets built in many
//! orders against it, so a std whose layout outgrows these rules fails a test, not a node.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::mem::{align_of, size_of};

/// The entries one B-tree node holds at most.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "std's B-tree of branching factor six holds up to eleven entries in a node"
    )
)]
const BTREE_NODE_ENTRIES: usize = 11;

/// The entries every B-tree node but the root holds at least once the tree has split.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "std's B-tree keeps five entries in every node but its root"
    )
)]
const BTREE_MIN_NODE_ENTRIES: usize = 5;

/// The children every internal B-tree node but the root has at least.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "an internal node of std's B-tree holds one more child than its five entries"
    )
)]
const BTREE_MIN_CHILDREN: usize = BTREE_MIN_NODE_ENTRIES + 1;

/// The child pointers an internal B-tree node holds beside its entries.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "an internal node of std's B-tree holds one more child than its eleven entries"
    )
)]
const BTREE_NODE_EDGES: usize = BTREE_NODE_ENTRIES + 1;

/// What one leaf node holds beside its entries: its parent pointer, its index in the parent and
/// its length.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "std's B-tree leaf carries a parent pointer and two sixteen-bit counters"
    )
)]
const BTREE_LEAF_HEADER_BYTES: usize = size_of::<usize>() + 2 * size_of::<u16>();

/// The control bytes a hash table group reads at once, at most on any target std supports.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "std's hash table reads its control bytes in groups of at most sixteen"
    )
)]
const HASH_GROUP_WIDTH: usize = 16;

/// The buckets a hash table of a few entries takes at most.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "std's hash table gives every table of fewer than fifteen entries at most \
                  sixteen buckets"
    )
)]
const HASH_SMALL_TABLE_BUCKETS: usize = 16;

/// What std's ordered map of `len` entries of `K` and `V` allocates at most, or nothing when that
/// does not fit a `u64`. An empty map allocates nothing; up to eleven entries sit in one leaf;
/// beyond that every node but the root holds at least five entries, and every internal node adds
/// its twelve child pointers to a leaf's size. An ordered set is the map of its keys to `()`.
pub(crate) fn btree_map_bytes<K, V>(len: usize) -> Option<u64> {
    if len == 0 {
        return Some(0);
    }
    let leaf = btree_leaf_bytes::<K, V>()?;
    if len <= BTREE_NODE_ENTRIES {
        return u64::try_from(leaf).ok();
    }
    // The root holds at least one entry and every other node at least five.
    let nodes = len
        .checked_sub(1)?
        .checked_div(BTREE_MIN_NODE_ENTRIES)?
        .checked_add(1)?;
    // Every internal node but the root has at least six children, among `nodes` nodes in all.
    let internal = nodes
        .checked_sub(1)?
        .checked_div(BTREE_MIN_CHILDREN)?
        .checked_add(1)?;
    let edges = internal.checked_mul(BTREE_NODE_EDGES.checked_mul(size_of::<usize>())?)?;
    let bytes = nodes.checked_mul(leaf)?.checked_add(edges)?;
    u64::try_from(bytes).ok()
}

/// What each entry of std's ordered map of `K` and `V` adds at most beyond the map's first leaf, or
/// nothing when that does not fit a `u64`: every node but the root holds at least five entries,
/// so each entry adds at most a fifth of a node with the child pointers of an internal one. The map
/// of `len` entries then allocates at most its first leaf and `len - 1` of these.
pub(crate) fn btree_entry_share<K, V>() -> Option<u64> {
    let leaf = btree_leaf_bytes::<K, V>()?;
    let edges = BTREE_NODE_EDGES.checked_mul(size_of::<usize>())?;
    let node = u64::try_from(leaf.checked_add(edges)?).ok()?;
    let entries = u64::try_from(BTREE_MIN_NODE_ENTRIES).ok()?;
    Some(node.div_ceil(entries))
}

/// What one leaf node of `K` and `V` entries occupies: its header and eleven of each, rounded up
/// to the node's alignment. Every field's size is a multiple of its own alignment, so laid out from
/// the most aligned down the fields leave no gap but the one at the end.
fn btree_leaf_bytes<K, V>() -> Option<usize> {
    let entries = size_of::<K>()
        .checked_add(size_of::<V>())?
        .checked_mul(BTREE_NODE_ENTRIES)?;
    let unaligned = BTREE_LEAF_HEADER_BYTES.checked_add(entries)?;
    let align = align_of::<usize>()
        .max(align_of::<K>())
        .max(align_of::<V>());
    unaligned.checked_next_multiple_of(align)
}

/// What std's hash set of capacity `capacity` for `T` allocates, or nothing when that does not fit
/// a `u64`: a power-of-two number of buckets that keeps an eighth of them free, at most sixteen for
/// a table of fewer than fifteen entries, each bucket's entry and control byte, the group of
/// control bytes that trails them, and the alignment of the control bytes behind the entries.
pub(crate) fn hash_set_bytes<T>(capacity: usize) -> Option<u64> {
    if capacity == 0 {
        return Some(0);
    }
    let buckets = hash_table_buckets(capacity)?;
    let entries = buckets.checked_mul(size_of::<T>())?;
    let control_align = align_of::<T>().max(HASH_GROUP_WIDTH);
    let bytes = entries
        .checked_next_multiple_of(control_align)?
        .checked_add(buckets)?
        .checked_add(HASH_GROUP_WIDTH)?;
    u64::try_from(bytes).ok()
}

/// The buckets std's hash table of capacity `capacity` takes at most, or nothing when that does
/// not fit an address: the power of two that keeps an eighth of them free, and at most sixteen for
/// a table of fewer than fifteen entries. A table built empty takes none.
pub(crate) fn hash_table_buckets(capacity: usize) -> Option<usize> {
    if capacity == 0 {
        return Some(0);
    }
    let buckets = capacity
        .checked_mul(8)?
        .div_ceil(7)
        .checked_next_power_of_two()?
        .max(HASH_SMALL_TABLE_BUCKETS);
    Some(buckets)
}

/// How many times what it needs a growing vector holds at its largest.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "std's vector grows to at most twice what it needs, and holds its previous \
                  allocation beside the new one while it moves"
    )
)]
const VECTOR_GROWTH_PEAK: usize = 3;

/// How many times its final table a hash table grown one insertion at a time holds at its largest.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "std's hash table doubles its buckets as it grows, and holds its previous table, \
                  at most half the new one, beside it while it moves"
    )
)]
const HASH_TABLE_GROWTH_PEAK: u64 = 2;

/// What the allocation of one value of `T` behind std's shared handle (`StdArc`) occupies: its
/// strong and weak counts beside the value, at the value's alignment. Nothing when that does not
/// fit an address.
pub(crate) fn std_shared_allocation_bytes<T>() -> Option<usize> {
    let align = align_of::<usize>().max(align_of::<T>());
    size_of::<usize>()
        .checked_mul(2)?
        .checked_add(size_of::<T>())?
        .checked_next_multiple_of(align)
}

/// What the allocation of one value of `T` behind the boundary's shared handle
/// (`nervix_primitives::sync::Arc`, triomphe's, which keeps no weak count) occupies: its one count
/// beside the value, at the value's alignment. Nothing when that does not fit an address.
pub(crate) fn shared_allocation_bytes<T>() -> Option<usize> {
    let align = align_of::<usize>().max(align_of::<T>());
    size_of::<usize>()
        .checked_add(size_of::<T>())?
        .checked_next_multiple_of(align)
}

/// What a vector holds at its largest while it grows one push at a time to `bytes` bytes of
/// elements, or nothing when that does not fit an address: it grows to at most twice what it needs,
/// and holds its previous allocation beside the new one while it moves.
pub(crate) fn grown_vector_peak(bytes: usize) -> Option<usize> {
    bytes.checked_mul(VECTOR_GROWTH_PEAK)
}

/// What a hash table holds at its largest while it grows one insertion at a time into a table of
/// `bytes` bytes, or nothing when that does not fit a `u64`: while it moves, its previous table, at
/// most half the new one, beside the new one.
pub(crate) fn hash_table_peak(bytes: u64) -> Option<u64> {
    bytes.checked_mul(HASH_TABLE_GROWTH_PEAK)
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "std_collection_memory_tests.rs"]
mod tests;
