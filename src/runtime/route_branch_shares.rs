//! What an ingestor or reingestor route holds of each partition's share of its parametrizer's
//! `MAX BRANCHES`, so a new key evicts only within its own partition.
//!
//! Layer: data plane.
//! - **Owns.** The route's count of the branches it holds in each partition, and which partitions
//!   hold more branches than their share.
//! - **Depends on.** The relay partitioning the route was planned with, which places every key in
//!   its partition, and the vocabulary's division of `MAX BRANCHES` into shares.
//! - **Must not know.** What a branch holds, how the route evicts one, or which units own the
//!   partitions.
//!
//! The route's own branch registry, whose eviction these counts direct, is an existing inversion
//! of the rule that only a parametrizer partition decides its branches' limit: Branch Ownership 02
//! (<https://app.clickup.com/t/86bd1z0gz>) deletes the route's limit check and Branch Ownership 04
//! (<https://app.clickup.com/t/86bd1z13v>) its registry. Until then the route counts its branches by
//! partition, an exception the human directing
//! <https://app.clickup.com/t/86bd960gc> approved (decision 2 on that task). The counts are keyed by
//! partition, never by branch.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::{
    collections::{BTreeMap, btree_map::Entry},
    num::{NonZeroU64, NonZeroUsize},
};

use meticulous::OptionExt as _;
use nervix_models::Unit;

use super::branch_key::{BranchKey, RelayPartitioning};

/// The limit an ingestor or reingestor route applies to the branches it holds: its parametrizer's
/// `MAX BRANCHES`, divided among the partitions of the layout the route was planned with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) struct RouteBranchLimit {
    max_branches: NonZeroU64,
    partitioning: RelayPartitioning,
}

impl RouteBranchLimit {
    pub(in crate::runtime) const fn new(
        max_branches: NonZeroU64,
        partitioning: RelayPartitioning,
    ) -> Self {
        Self {
            max_branches,
            partitioning,
        }
    }

    /// The partition `key` counts in, or none for a key the layout cannot place: one without the
    /// external coordinate an inherited layout reads, or any key while the topology is awaited.
    fn partition_of(&self, key: &Option<BranchKey>) -> Option<Unit> {
        self.partitioning.unit_of(key).ok()
    }

    /// The most branches the route keeps of `partition`.
    fn share_of(&self, partition: Unit) -> Option<NonZeroUsize> {
        self.partitioning.branch_share(self.max_branches, partition)
    }
}

/// The branches of one partition a route holds beyond the partition's share.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) struct PartitionExcess {
    pub(in crate::runtime) partition: Unit,
    pub(in crate::runtime) excess: NonZeroUsize,
}

/// The branches an ingestor or reingestor route holds in each partition, counted as the route
/// creates, restores, expires, evicts and ends them.
#[derive(Debug)]
pub(in crate::runtime) struct RouteBranchShares {
    limit: Option<RouteBranchLimit>,
    held: BTreeMap<Unit, NonZeroUsize>,
}

impl RouteBranchShares {
    /// The counts of a route that applies `limit`; an unparametrized route has no limit.
    pub(in crate::runtime) fn new(limit: Option<RouteBranchLimit>) -> Self {
        Self {
            limit,
            held: BTreeMap::new(),
        }
    }

    /// Counts the branch the route now holds for `key`.
    pub(in crate::runtime) fn hold(&mut self, key: &Option<BranchKey>) {
        let Some(partition) = self.partition_of(key) else {
            return;
        };
        match self.held.entry(partition) {
            Entry::Occupied(mut entry) => {
                let held = entry.get_mut();
                *held = held
                    .checked_add(1)
                    .assured("a route holds fewer branches than its address space has bytes");
            }
            Entry::Vacant(entry) => {
                entry.insert(NonZeroUsize::MIN);
            }
        }
    }

    /// Stops counting the branch the route no longer holds for `key`. A key the layout cannot
    /// place was never counted.
    pub(in crate::runtime) fn release(&mut self, key: &Option<BranchKey>) {
        let Some(partition) = self.partition_of(key) else {
            return;
        };
        let Entry::Occupied(mut entry) = self.held.entry(partition) else {
            return;
        };
        let remaining = entry
            .get()
            .get()
            .checked_sub(1)
            .verified("an occupied count holds at least one branch");
        match NonZeroUsize::new(remaining) {
            Some(held) => {
                *entry.get_mut() = held;
            }
            None => {
                entry.remove();
            }
        }
    }

    /// Moves the branch whose stored key the route replaced with the same key admitted from
    /// another origin, which an inherited layout may place in another partition.
    pub(in crate::runtime) fn rekey(
        &mut self,
        previous: &Option<BranchKey>,
        current: &Option<BranchKey>,
    ) {
        self.release(previous);
        self.hold(current);
    }

    /// Stops counting every branch, when the route ends them all.
    pub(in crate::runtime) fn release_all(&mut self) {
        self.held.clear();
    }

    /// How many branches the partition of `key` holds beyond its share, when it holds more.
    pub(in crate::runtime) fn excess_of(&self, key: &Option<BranchKey>) -> Option<PartitionExcess> {
        let partition = self.partition_of(key)?;
        self.excess_in(partition)
    }

    /// Every partition that holds more branches than its share, in partition order.
    pub(in crate::runtime) fn excesses(&self) -> Vec<PartitionExcess> {
        let mut excesses = Vec::new();
        for partition in self.held.keys() {
            if let Some(excess) = self.excess_in(*partition) {
                excesses.push(excess);
            }
        }
        excesses
    }

    /// Whether the branch of `key` counts in `partition`.
    pub(in crate::runtime) fn counts_in(&self, key: &Option<BranchKey>, partition: Unit) -> bool {
        self.partition_of(key) == Some(partition)
    }

    /// How many branches the route counts in `partition`.
    #[cfg(test)]
    pub(in crate::runtime) fn held_in(&self, partition: Unit) -> usize {
        match self.held.get(&partition) {
            Some(held) => held.get(),
            None => 0,
        }
    }

    fn excess_in(&self, partition: Unit) -> Option<PartitionExcess> {
        let limit = self.limit.as_ref()?;
        let held = self.held.get(&partition)?;
        // A partition the layout does not schedule takes no new key, so no share applies to it.
        let share = limit.share_of(partition)?;
        let excess = NonZeroUsize::new(held.get().checked_sub(share.get())?)?;
        Some(PartitionExcess { partition, excess })
    }

    fn partition_of(&self, key: &Option<BranchKey>) -> Option<Unit> {
        self.limit.as_ref()?.partition_of(key)
    }
}

#[cfg(test)]
#[path = "route_branch_shares_tests.rs"]
mod tests;
