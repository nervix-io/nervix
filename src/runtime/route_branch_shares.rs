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
//!
//! The counts are built once, when the route is bound: one per partition of its layout, in partition
//! order, each beside its partition's share. Counting a new branch places its key once and divides
//! nothing, and a layout of one partition keeps a single count and reads no key.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::num::{NonZeroU64, NonZeroUsize};

use arch_into::ArchInto as _;
use meticulous::OptionExt as _;
use nervix_models::{ResolvedParametrizerPartitions, Unit, UnitKind};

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

    /// The counts of a route that applies this limit, each partition's share computed once.
    fn counts(self) -> PartitionCounts {
        match self.partitioning {
            // No key has a partition while an inherited topology is awaited.
            RelayPartitioning::AwaitingTopology => PartitionCounts::Uncounted,
            RelayPartitioning::Whole => PartitionCounts::Whole(PartitionCount::new(
                Unit::SINGLE,
                self.share_of(Unit::SINGLE),
            )),
            RelayPartitioning::Partitioned(layout) => {
                let counts = layout
                    .units()
                    .into_iter()
                    .map(|partition| PartitionCount::new(partition, self.share_of(partition)))
                    .collect();
                PartitionCounts::Partitioned { layout, counts }
            }
        }
    }

    /// The most branches the route keeps of `partition`, a unit its layout schedules.
    fn share_of(self, partition: Unit) -> NonZeroUsize {
        self.partitioning
            .branch_share(self.max_branches, partition)
            .assured("a resolved layout gives a share to every unit it schedules")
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
    counts: PartitionCounts,
}

impl RouteBranchShares {
    /// The counts of a route that applies `limit`; an unparametrized route has no limit.
    pub(in crate::runtime) fn new(limit: Option<RouteBranchLimit>) -> Self {
        let counts = match limit {
            Some(limit) => limit.counts(),
            None => PartitionCounts::Uncounted,
        };
        Self { counts }
    }

    /// Counts the branch the route now holds for `key`, and returns how many branches the key's
    /// partition now holds beyond its share, when it holds more. A key the layout cannot place is
    /// not counted.
    pub(in crate::runtime) fn hold(&mut self, key: &Option<BranchKey>) -> Option<PartitionExcess> {
        let count = self.counts.count_of(key)?;
        count.hold();
        count.excess()
    }

    /// Stops counting the branch the route no longer holds for `key`. A key the layout cannot
    /// place was never counted.
    pub(in crate::runtime) fn release(&mut self, key: &Option<BranchKey>) {
        if let Some(count) = self.counts.count_of(key) {
            count.release();
        }
    }

    /// Moves the branch whose stored key the route replaced with the same key admitted from
    /// another origin, which an inherited layout may place in another partition, and returns how
    /// many branches the partition it now counts in holds beyond its share, when it holds more.
    pub(in crate::runtime) fn rekey(
        &mut self,
        previous: &Option<BranchKey>,
        current: &Option<BranchKey>,
    ) -> Option<PartitionExcess> {
        self.release(previous);
        self.hold(current)
    }

    /// Stops counting every branch, when the route ends them all.
    pub(in crate::runtime) fn release_all(&mut self) {
        for count in self.counts.all_mut() {
            count.held = 0;
        }
    }

    /// Every partition that holds more branches than its share, in partition order.
    pub(in crate::runtime) fn excesses(&self) -> Vec<PartitionExcess> {
        let mut excesses = Vec::new();
        for count in self.counts.all() {
            if let Some(excess) = count.excess() {
                excesses.push(excess);
            }
        }
        excesses
    }

    /// Which branches count in `partition`, resolved once before an eviction walks the route's
    /// branches, so the walk tests each branch it passes without looking at these counts.
    pub(in crate::runtime) fn members_of(&self, partition: Unit) -> PartitionMembers {
        let rule = match &self.counts {
            PartitionCounts::Uncounted => MembershipRule::Nothing,
            // A layout of one partition counts every key in it.
            PartitionCounts::Whole(count) if count.partition == partition => MembershipRule::Every,
            PartitionCounts::Whole(_) => MembershipRule::Nothing,
            PartitionCounts::Partitioned { layout, .. } => MembershipRule::Placed {
                layout: *layout,
                partition,
            },
        };
        PartitionMembers { rule }
    }

    /// How many branches the route counts in `partition`.
    #[cfg(test)]
    pub(in crate::runtime) fn held_in(&self, partition: Unit) -> usize {
        let Some(position) = PartitionCounts::position(partition) else {
            return 0;
        };
        match self.counts.all().get(position) {
            Some(count) if count.partition == partition => count.held,
            Some(_) | None => 0,
        }
    }
}

/// The branches that count in one partition, as an eviction's walk tests them.
#[derive(Debug, Clone, Copy)]
pub(in crate::runtime) struct PartitionMembers {
    rule: MembershipRule,
}

impl PartitionMembers {
    /// Whether the branch of `key` counts in the partition. The walk calls this for every branch
    /// it passes, so it takes the rule by value and places the key through the layout's own
    /// variant, decoding nothing else.
    #[inline]
    pub(in crate::runtime) fn contains(self, key: &Option<BranchKey>) -> bool {
        match self.rule {
            MembershipRule::Nothing => false,
            MembershipRule::Every => true,
            MembershipRule::Placed { layout, partition } => {
                RelayPartitioning::Partitioned(layout).unit_of(key).ok() == Some(partition)
            }
        }
    }
}

/// How a partition's members are recognized.
#[derive(Debug, Clone, Copy)]
enum MembershipRule {
    /// No branch counts in the partition: the route counts nothing, or the partition is not its
    /// layout's one partition.
    Nothing,
    /// Every branch counts in the one partition of a layout of one partition.
    Every,
    /// A branch counts in `partition` when the layout divided into partitions places its key there.
    Placed {
        layout: ResolvedParametrizerPartitions,
        partition: Unit,
    },
}

/// A route's counts, shaped by the layout its limit divides.
#[derive(Debug)]
enum PartitionCounts {
    /// A route without a limit, or one whose inherited topology is still awaited, places no key in
    /// a partition, so it counts nothing.
    Uncounted,
    /// A layout of one partition places every key in its `Single` unit, so the route keeps one
    /// count and reads no key.
    Whole(PartitionCount),
    /// A layout divided into partitions places each key by its fingerprint seed or, inherited, by
    /// its external partition.
    Partitioned {
        layout: ResolvedParametrizerPartitions,
        /// One count per partition in partition order, so partition `i`'s count is at position
        /// `i`, and the `Single` unit of an inherited layout of one partition is at position 0.
        /// The layout's partition count fixes its length when the route is bound.
        counts: Box<[PartitionCount]>,
    },
}

impl PartitionCounts {
    /// The count of the partition `key` lies in, or none for a key the layout cannot place: one
    /// without the external coordinate an inherited layout reads, or any key while the topology is
    /// awaited.
    fn count_of(&mut self, key: &Option<BranchKey>) -> Option<&mut PartitionCount> {
        match self {
            Self::Uncounted => None,
            Self::Whole(count) => Some(count),
            Self::Partitioned { layout, counts } => {
                let partition = RelayPartitioning::Partitioned(*layout).unit_of(key).ok()?;
                let position = Self::position(partition)
                    .assured("a relay layout places a key in a partition, never in an instance");
                let count = counts.get_mut(position).assured(
                    "a layout places a key only in one of its partitions, and each has a count",
                );
                Some(count)
            }
        }
    }

    /// Where `partition`'s count lies among the counts in partition order: partition `i` at
    /// position `i`, and a `Single` unit, the one partition of its layout, at position 0. A relay
    /// layout schedules no instance unit.
    fn position(partition: Unit) -> Option<usize> {
        match partition.kind() {
            UnitKind::Single => Some(0),
            UnitKind::Partition(index) => Some(index.arch_into()),
            UnitKind::Instance(_) => None,
        }
    }

    /// Every partition's count, in partition order.
    fn all(&self) -> &[PartitionCount] {
        match self {
            Self::Uncounted => &[],
            Self::Whole(count) => std::slice::from_ref(count),
            Self::Partitioned { counts, .. } => counts,
        }
    }

    fn all_mut(&mut self) -> &mut [PartitionCount] {
        match self {
            Self::Uncounted => &mut [],
            Self::Whole(count) => std::slice::from_mut(count),
            Self::Partitioned { counts, .. } => counts,
        }
    }
}

/// The branches a route holds in one partition, beside the partition's share of `MAX BRANCHES`.
#[derive(Debug, Clone, Copy)]
struct PartitionCount {
    partition: Unit,
    share: NonZeroUsize,
    held: usize,
}

impl PartitionCount {
    const fn new(partition: Unit, share: NonZeroUsize) -> Self {
        Self {
            partition,
            share,
            held: 0,
        }
    }

    fn hold(&mut self) {
        self.held = self
            .held
            .checked_add(1)
            .assured("a route holds fewer branches than its address space has bytes");
    }

    /// A partition that holds no branch has none to release, so a key the route never counted
    /// takes no count from another key of its partition.
    fn release(&mut self) {
        if let Some(held) = self.held.checked_sub(1) {
            self.held = held;
        }
    }

    /// How many branches the partition holds beyond its share, when it holds more.
    fn excess(self) -> Option<PartitionExcess> {
        let excess = NonZeroUsize::new(self.held.checked_sub(self.share.get())?)?;
        Some(PartitionExcess {
            partition: self.partition,
            excess,
        })
    }
}

#[cfg(test)]
#[path = "route_branch_shares_tests.rs"]
mod tests;
