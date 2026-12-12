//! Branch creation at an ingestor or reingestor route's branch limit, measured through the route's
//! production owners: its branch registry and its count of branches by partition.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** Warm route registries holding a given number of live keys, and the creation of one
//!   more key under the limit the route applies.
//! - **Depends on.** The route's branch registry, its count of branches by partition and the
//!   relay partitioning that places a key.
//! - **Must not know.** What a branch holds, how a route dispatches, or how it ends a branch.
//!
//! This module only exists with the `benchmarks` feature. Its public surface exposes benchmark
//! operations, never Nervix runtime carriers.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{
    collections::{BTreeMap, VecDeque},
    num::{NonZeroU16, NonZeroU64, NonZeroUsize},
};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_branches::BranchRegistry;
use nervix_models::{FieldName, ResolvedParametrizerPartitions, Timestamp, Unit};

use super::{
    branch_key::{BranchKey, RelayPartitioning},
    route_branch_shares::{PartitionExcess, RouteBranchLimit, RouteBranchShares},
};
use crate::runtime_schema::RuntimeValue;

/// How a route decides which branch leaves when a new key's branch puts it over its limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RouteLimitPath {
    /// The whole route against the parametrizer's maximum, evicting its least recently used
    /// branch of any partition, as routes did before partitions shared the maximum.
    RegistryWide,
    /// Each partition against its share, evicting the partition's own least recently used branch.
    PartitionLocal,
}

/// Whether the new key's branch finds room or makes its partition evict one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RouteLimitLoad {
    /// The route holds its whole maximum, its keys spread over the partitions in arrival order, so
    /// every new key evicts one branch.
    AtTheLimit,
    /// The route holds its whole maximum, every new key joins the partition of the first key, and
    /// every branch of the other partitions is older than every branch of that partition. The
    /// partition-local eviction then passes every branch of the other partitions before it reaches
    /// its partition's least recently used one: the longest walk the route's limit takes.
    BehindOtherPartitions,
    /// The route holds half its maximum, so a new key finds room and the benchmark removes it
    /// again, as an expiry would.
    BelowTheLimit,
}

/// A route holding `live` branches, which creates the branch of one more key per run.
pub struct RouteBranchCreationBenchmark {
    path: RouteLimitPath,
    load: RouteLimitLoad,
    maximum: NonZeroUsize,
    registry: BranchRegistry<Option<BranchKey>, ()>,
    shares: RouteBranchShares,
    absent: VecDeque<Option<BranchKey>>,
    now: i64,
}

impl RouteBranchCreationBenchmark {
    /// A warm route of `partitions` partitions whose registry holds `live` keys.
    pub fn new(path: RouteLimitPath, load: RouteLimitLoad, live: usize, partitions: u16) -> Self {
        let live_count = NonZeroUsize::new(live).assured("the benchmark holds at least one key");
        let maximum = match load {
            RouteLimitLoad::AtTheLimit | RouteLimitLoad::BehindOtherPartitions => live_count,
            RouteLimitLoad::BelowTheLimit => live_count
                .checked_mul(nonzero_ext::nonzero!(2usize))
                .assured("twice a benchmark population fits the address space"),
        };
        let partitioning =
            RelayPartitioning::of_partitions(ResolvedParametrizerPartitions::Direct(
                NonZeroU16::new(partitions)
                    .assured("the benchmark names a positive partition count"),
            ));
        let max_branches =
            NonZeroU64::new(u64::try_from(maximum.get()).assured("a benchmark maximum fits u64"))
                .assured("a positive maximum stays positive");
        let mut benchmark = Self {
            path,
            load,
            maximum,
            registry: BranchRegistry::new(),
            shares: RouteBranchShares::new(Some(RouteBranchLimit::new(max_branches, partitioning))),
            absent: VecDeque::new(),
            now: 0,
        };
        match load {
            RouteLimitLoad::AtTheLimit | RouteLimitLoad::BelowTheLimit => {
                benchmark.populate_in_arrival_order(live);
            }
            RouteLimitLoad::BehindOtherPartitions => {
                benchmark.populate_behind_other_partitions(partitioning, max_branches, live);
            }
        }
        benchmark
    }

    /// Holds the first `live` keys in the order they arrive, which spreads them over the
    /// partitions, and keeps as many more absent for new branches to draw from.
    fn populate_in_arrival_order(&mut self, live: usize) {
        let pool = live
            .checked_mul(2)
            .assured("twice a benchmark population fits the address space");
        for index in 0..pool {
            let key = tenant_key(index);
            if index < live {
                self.insert(key);
            } else {
                self.absent.push_back(key);
            }
        }
        // Settle any partition the initial population left over its share.
        self.evict_partition_local_excesses();
    }

    /// Fills every partition to its share, the other partitions' branches first, so they are all
    /// older than any branch of the first key's partition, and keeps `live` more keys of that
    /// partition absent for new branches to draw from.
    fn populate_behind_other_partitions(
        &mut self,
        partitioning: RelayPartitioning,
        max_branches: NonZeroU64,
        live: usize,
    ) {
        let first = partitioning
            .unit_of(&tenant_key(0))
            .assured("a direct layout places every key");
        let mut older = Vec::new();
        let mut newer = Vec::new();
        let mut held = BTreeMap::<Unit, usize>::new();
        let mut holding = 0usize;
        let mut index = 0usize;
        // The shares add up to the maximum, so the route holds `live` keys exactly when every
        // partition holds its share.
        while holding < live || self.absent.len() < live {
            let key = tenant_key(index);
            index = index
                .checked_add(1)
                .assured("the benchmark fills its partitions long before the index overflows");
            let unit = partitioning
                .unit_of(&key)
                .assured("a direct layout places every key");
            let share = partitioning
                .branch_share(max_branches, unit)
                .assured("a direct layout gives each of its partitions a share");
            let count = held.entry(unit).or_insert(0);
            if *count < share.get() {
                *count = count
                    .checked_add(1)
                    .assured("a partition's count stays below its share");
                holding = holding
                    .checked_add(1)
                    .assured("the route holds no more keys than the shares add up to");
                if unit == first {
                    newer.push(key);
                } else {
                    older.push(key);
                }
            } else if unit == first {
                self.absent.push_back(key);
            }
        }
        for key in older.into_iter().chain(newer) {
            self.insert(key);
        }
    }

    /// Creates the branch of the next absent key and applies the route's limit to it.
    pub fn create(&mut self) {
        let key = self
            .absent
            .pop_front()
            .assured("every run returns a key to the pool");
        let excess = self.insert(key.clone());
        let evicted = match self.path {
            RouteLimitPath::RegistryWide => {
                let mut keys = Vec::new();
                for (evicted, _) in self.registry.evict_lru_to_capacity(self.maximum) {
                    keys.push(evicted);
                }
                keys
            }
            RouteLimitPath::PartitionLocal => self.evict_partition_local(excess),
        };
        match self.load {
            RouteLimitLoad::AtTheLimit | RouteLimitLoad::BehindOtherPartitions => {
                self.absent.extend(evicted);
            }
            RouteLimitLoad::BelowTheLimit => {
                // The new branch leaves again, so every run meets the same population.
                self.registry.remove(&key);
                if self.path == RouteLimitPath::PartitionLocal {
                    self.shares.release(&key);
                }
                self.absent.push_back(key);
            }
        }
    }

    /// Creates the branch of `key` and, on the partition-local path, returns how far its partition
    /// now holds beyond its share.
    fn insert(&mut self, key: Option<BranchKey>) -> Option<PartitionExcess> {
        self.now = self
            .now
            .checked_add(1)
            .assured("a benchmark creates fewer branches than an i64 counts");
        self.registry
            .insert_changed(key.clone(), Timestamp::from_unix_nanos(self.now), ());
        // Only the partition-local path counts branches by partition; the registry-wide path does
        // exactly what routes did before partitions shared the maximum.
        match self.path {
            RouteLimitPath::RegistryWide => None,
            RouteLimitPath::PartitionLocal => self.shares.hold(&key),
        }
    }

    fn evict_partition_local(&mut self, excess: Option<PartitionExcess>) -> Vec<Option<BranchKey>> {
        let Some(excess) = excess else {
            return Vec::new();
        };
        let members = self.shares.members_of(excess.partition);
        let selected = self
            .registry
            .evict_lru_matching(excess.excess.get(), |candidate| members.contains(candidate));
        let mut keys = Vec::with_capacity(selected.len());
        for (evicted, _) in selected {
            self.shares.release(&evicted);
            keys.push(evicted);
        }
        keys
    }

    fn evict_partition_local_excesses(&mut self) {
        for excess in self.shares.excesses() {
            let members = self.shares.members_of(excess.partition);
            let selected = self
                .registry
                .evict_lru_matching(excess.excess.get(), |candidate| members.contains(candidate));
            for (evicted, _) in selected {
                self.shares.release(&evicted);
                self.absent.push_back(evicted);
            }
        }
    }
}

fn tenant_key(index: usize) -> Option<BranchKey> {
    let field = FieldName::try_from("tenant".to_owned())
        .assured("the benchmark's field name satisfies the field grammar");
    Some(
        BranchKey::from_fields([(field, RuntimeValue::String(format!("tenant-{index}")))])
            .assured("a benchmark key is well formed"),
    )
}
