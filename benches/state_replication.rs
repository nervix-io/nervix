use std::time::Duration;

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use nervix_primitives::time::Instant;
use nervix_server::runtime::{
    ReplicaCatchUpBenchmark, StateReplicationBenchmark,
    materialized_update_benchmark::MaterializedUpdateBenchmark,
};

/// Branches the replica's branch lifecycle names. Installing each of them checks the lifecycle
/// once.
const LIFECYCLE_BRANCHES: [usize; 3] = [16, 128, 1_024];

fn acknowledged_commits(iterations: u64) -> Duration {
    let runtime = nervix_primitives::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("benchmark runtime must build");
    runtime.block_on(async move {
        let mut benchmark = StateReplicationBenchmark::new(0);
        let started = Instant::now();
        for _ in 0..iterations {
            nervix_primitives::task::consume_budget().await;
            benchmark.commit_acknowledged_offset().await;
        }
        started.elapsed()
    })
}

/// The time `iterations` catch-up rounds of a replica take while none of the `benchmark`'s branches
/// changes.
fn catch_up_rounds(benchmark: &mut ReplicaCatchUpBenchmark, iterations: u64) -> Duration {
    let runtime = nervix_primitives::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("benchmark runtime must build");
    runtime.block_on(async move {
        let started = Instant::now();
        for _ in 0..iterations {
            nervix_primitives::task::consume_budget().await;
            benchmark.catch_up_once().await;
        }
        started.elapsed()
    })
}

/// How many requests one catch-up round of the `benchmark`'s replica sends to its owner once the
/// replica caught up.
fn catch_up_requests(benchmark: &mut ReplicaCatchUpBenchmark) -> usize {
    let runtime = nervix_primitives::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("benchmark runtime must build");
    runtime.block_on(async {
        benchmark.catch_up_once().await;
        benchmark.catch_up_once().await
    })
}

/// The time `iterations` rows of a materialized relay unit take, each either a newer row of the
/// branch the unit holds or, with `new_branch`, the first row of another branch and its removal.
fn materialized_updates(iterations: u64, new_branch: bool) -> Duration {
    let runtime = nervix_primitives::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("benchmark runtime must build");
    runtime.block_on(async move {
        let mut benchmark = MaterializedUpdateBenchmark::new().await;
        let started = Instant::now();
        for _ in 0..iterations {
            nervix_primitives::task::consume_budget().await;
            if new_branch {
                benchmark.add_and_remove_branch().await;
            } else {
                benchmark.update_held_branch().await;
            }
        }
        started.elapsed()
    })
}

fn state_replication_benches(criterion: &mut Criterion) {
    let frames = StateReplicationBenchmark::new(0);
    criterion.bench_function("state_replication/acknowledgement_frame", |bencher| {
        bencher.iter(|| frames.acknowledgement_frame());
    });
    criterion.bench_function("state_replication/announcement_frame", |bencher| {
        bencher.iter(|| frames.announcement_frame());
    });

    let mut commits = criterion.benchmark_group("state_replication/acknowledged_commit");
    commits.throughput(Throughput::Elements(1));
    commits.bench_function("one_replica", |bencher| {
        bencher.iter_custom(acknowledged_commits);
    });
    commits.finish();

    let mut installations =
        criterion.benchmark_group("state_replication/branch_checkpoint_installation_check");
    for branches in LIFECYCLE_BRANCHES {
        installations.throughput(Throughput::Elements(
            u64::try_from(branches).expect("branch counts fit u64"),
        ));
        let benchmark = StateReplicationBenchmark::new(branches);
        installations.bench_function(format!("{branches}_branches"), |bencher| {
            bencher.iter(|| benchmark.check_every_branch_checkpoint());
        });
    }
    installations.finish();

    let mut catch_up = criterion.benchmark_group("state_replication/replica_catch_up_round");
    for branches in LIFECYCLE_BRANCHES {
        let mut benchmark = ReplicaCatchUpBenchmark::new(branches);
        eprintln!(
            "replica catch-up round over {branches} unchanged branches: {} requests",
            catch_up_requests(&mut benchmark)
        );
        catch_up.bench_function(format!("{branches}_branches"), |bencher| {
            bencher.iter_custom(|iterations| catch_up_rounds(&mut benchmark, iterations));
        });
    }
    catch_up.finish();

    let mut updates = criterion.benchmark_group("state_replication/materialized_update");
    updates.bench_function("held_branch_newer_row", |bencher| {
        bencher.iter_custom(|iterations| materialized_updates(iterations, false));
    });
    updates.bench_function("new_branch_first_row_and_removal", |bencher| {
        bencher.iter_custom(|iterations| materialized_updates(iterations, true));
    });
    updates.finish();
}

criterion_group!(benches, state_replication_benches);
criterion_main!(benches);
