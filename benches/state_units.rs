//! What a whole unit with state spends on each batch while no statement runs on it, measured from
//! the relay that feeds it: a deduplicator, whose supervisor hands every batch to its branch, which
//! remembers each key and passes each row on, and a materialized relay, whose state task keeps each
//! row as the newest record.

use std::{num::NonZeroUsize, time::Duration};

use arch_into::ArchInto as _;
use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use nervix_primitives::time::Instant;
use nervix_server::runtime::state_unit_benchmark::{StateUnitBenchmark, StateUnitBenchmarkCase};

/// Rows of every batch the relay delivers.
const ROWS: [usize; 3] = [1, 16, 256];

fn take_batches(
    runtime: &nervix_primitives::runtime::Runtime,
    benchmark: &mut StateUnitBenchmark,
    batches: u64,
) -> Duration {
    runtime.block_on(async {
        let started = Instant::now();
        benchmark.run(batches).await;
        started.elapsed()
    })
}

fn state_unit_benches(criterion: &mut Criterion) {
    let runtime = nervix_primitives::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("benchmark runtime must build");
    for (case, label) in [
        (StateUnitBenchmarkCase::Deduplicator, "deduplicator"),
        (
            StateUnitBenchmarkCase::MaterializedRelay,
            "materialized_relay",
        ),
    ] {
        let mut group = criterion.benchmark_group(format!("state_units/{label}"));
        for rows in ROWS {
            let mut benchmark = runtime.block_on(StateUnitBenchmark::new(
                case,
                NonZeroUsize::new(rows).expect("benchmark batches hold rows"),
            ));
            group.throughput(Throughput::Elements(rows.arch_into()));
            group.bench_function(format!("{rows}_rows"), |bencher| {
                bencher.iter_custom(|batches| take_batches(&runtime, &mut benchmark, batches));
            });
            assert!(
                benchmark.took_every_row(),
                "the measured {label} did its work with every row it was handed"
            );
            runtime.block_on(benchmark.stop());
        }
        group.finish();
    }
}

criterion_group!(benches, state_unit_benches);
criterion_main!(benches);
