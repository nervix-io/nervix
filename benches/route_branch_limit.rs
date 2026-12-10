//! Branch creation at an ingestor or reingestor route's branch limit, with 1, 100 and 10,000 live
//! keys: the registry-wide eviction routes applied before partitions shared `MAX BRANCHES`, beside
//! the partition-local eviction they apply now, at the limit, at the limit with every branch of the
//! other partitions older than the new key's partition, and below the limit.

use criterion::{Criterion, criterion_group, criterion_main};
use nervix_server::runtime::route_branch_limit_benchmark::{
    RouteBranchCreationBenchmark, RouteLimitLoad, RouteLimitPath,
};

/// How many branches the route holds when a new key arrives.
const LIVE_KEYS: [usize; 3] = [1, 100, 10_000];

/// One partition, where both paths count the same branches, and four, where they differ.
const PARTITIONS: [u16; 2] = [1, 4];

fn route_branch_limit_benches(criterion: &mut Criterion) {
    for (load, load_name) in [
        (RouteLimitLoad::AtTheLimit, "at_the_limit"),
        (
            RouteLimitLoad::BehindOtherPartitions,
            "behind_other_partitions",
        ),
        (RouteLimitLoad::BelowTheLimit, "below_the_limit"),
    ] {
        let mut group = criterion.benchmark_group(format!("route_branch_limit/{load_name}"));
        for partitions in PARTITIONS {
            for live in LIVE_KEYS {
                // Only several partitions, each holding a share of at least one branch, put other
                // partitions' branches ahead of the new key's partition.
                if load == RouteLimitLoad::BehindOtherPartitions
                    && (partitions == 1 || live < usize::from(partitions))
                {
                    continue;
                }
                for (path, path_name) in [
                    (RouteLimitPath::RegistryWide, "registry_wide"),
                    (RouteLimitPath::PartitionLocal, "partition_local"),
                ] {
                    let mut benchmark =
                        RouteBranchCreationBenchmark::new(path, load, live, partitions);
                    group.bench_function(
                        format!("{path_name}_{partitions}_partitions_{live}_keys"),
                        |bencher| bencher.iter(|| benchmark.create()),
                    );
                }
            }
        }
        group.finish();
    }
}

criterion_group!(benches, route_branch_limit_benches);
criterion_main!(benches);
