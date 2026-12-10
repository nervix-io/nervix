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
    collections::VecDeque,
    num::{NonZeroU16, NonZeroU64, NonZeroUsize},
};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_branches::BranchRegistry;
use nervix_models::{FieldName, ResolvedParametrizerPartitions, Timestamp};

use super::{
    branch_key::{BranchKey, RelayPartitioning},
    route_branch_shares::{RouteBranchLimit, RouteBranchShares},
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
    /// The route holds its whole maximum, so every new key evicts one branch.
    AtTheLimit,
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
            RouteLimitLoad::AtTheLimit => live_count,
            RouteLimitLoad::BelowTheLimit => live_count
                .checked_mul(nonzero_ext::nonzero!(2usize))
                .assured("twice a benchmark population fits the address space"),
        };
        let partitioning =
            RelayPartitioning::of_partitions(ResolvedParametrizerPartitions::Direct(
                NonZeroU16::new(partitions)
                    .assured("the benchmark names a positive partition count"),
            ));
        let limit = RouteBranchLimit::new(
            NonZeroU64::new(u64::try_from(maximum.get()).assured("a benchmark maximum fits u64"))
                .assured("a positive maximum stays positive"),
            partitioning,
        );
        let mut benchmark = Self {
            path,
            load,
            maximum,
            registry: BranchRegistry::new(),
            shares: RouteBranchShares::new(Some(limit)),
            absent: VecDeque::new(),
            now: 0,
        };
        // Twice the population leaves a pool of absent keys every new branch draws from.
        let pool = live
            .checked_mul(2)
            .assured("twice a benchmark population fits the address space");
        for index in 0..pool {
            let key = tenant_key(index);
            if index < live {
                benchmark.insert(key);
            } else {
                benchmark.absent.push_back(key);
            }
        }
        // Settle any partition the initial population left over its share.
        benchmark.evict_partition_local_excesses();
        benchmark
    }

    /// Creates the branch of the next absent key and applies the route's limit to it.
    pub fn create(&mut self) {
        let key = self
            .absent
            .pop_front()
            .assured("every run returns a key to the pool");
        self.insert(key.clone());
        let evicted = match self.path {
            RouteLimitPath::RegistryWide => {
                let mut keys = Vec::new();
                for (evicted, ()) in self.registry.evict_lru_to_capacity(self.maximum) {
                    keys.push(evicted);
                }
                keys
            }
            RouteLimitPath::PartitionLocal => self.evict_partition_local(&key),
        };
        match self.load {
            RouteLimitLoad::AtTheLimit => self.absent.extend(evicted),
            RouteLimitLoad::BelowTheLimit => {
                // The new branch leaves again, so every run meets the same population.
                self.registry.remove(&key);
                self.shares.release(&key);
                self.absent.push_back(key);
            }
        }
    }

    fn insert(&mut self, key: Option<BranchKey>) {
        self.now = self
            .now
            .checked_add(1)
            .assured("a benchmark creates fewer branches than an i64 counts");
        self.registry
            .insert_changed(key.clone(), Timestamp::from_unix_nanos(self.now), ());
        self.shares.hold(&key);
    }

    fn evict_partition_local(&mut self, key: &Option<BranchKey>) -> Vec<Option<BranchKey>> {
        let Some(excess) = self.shares.excess_of(key) else {
            return Vec::new();
        };
        let shares = &self.shares;
        let selected = self
            .registry
            .evict_lru_matching(excess.excess.get(), |candidate| {
                shares.counts_in(candidate, excess.partition)
            });
        let mut keys = Vec::with_capacity(selected.len());
        for (evicted, ()) in selected {
            self.shares.release(&evicted);
            keys.push(evicted);
        }
        keys
    }

    fn evict_partition_local_excesses(&mut self) {
        for excess in self.shares.excesses() {
            let shares = &self.shares;
            let selected = self
                .registry
                .evict_lru_matching(excess.excess.get(), |candidate| {
                    shares.counts_in(candidate, excess.partition)
                });
            for (evicted, ()) in selected {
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
