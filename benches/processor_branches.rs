//! What a processor spends on each batch of one branch, from the wait for the branch's one place
//! in the processor's input relay until the branch's task has finished the batch. It is measured
//! through the production owners of both: a junction, which passes every batch on, the same
//! junction with every batch counted in its branch, a reorderer, which holds what it takes for a
//! millisecond and then releases it in order, a correlator, whose right batches match every row
//! its left batches left waiting under a key of its own, and a correlator whose rows all share one
//! key. After each measurement it reports the bytes the node's state memory accounts for between
//! whole rounds of batches and once the next round's first batch was taken, which for a correlator
//! are its records waiting under their keys.

use std::{hint::black_box, num::NonZeroUsize, time::Duration};

use arch_into::ArchInto as _;
use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use nervix_primitives::time::Instant;
use nervix_server::runtime::processor_branch_benchmark::{
    CommandDriverBenchmark, ProcessorBranchBenchmark, ProcessorBranchBenchmarkCase,
    ReadyCopyBenchmark,
};

/// Rows of every batch handed to a branch.
const ROWS: [usize; 3] = [1, 16, 256];

fn handle_batches(
    runtime: &nervix_primitives::runtime::Runtime,
    benchmark: &mut ProcessorBranchBenchmark,
    batches: u64,
) -> Duration {
    runtime.block_on(async {
        let started = Instant::now();
        benchmark.run(batches).await;
        started.elapsed()
    })
}

fn processor_branch_benches(criterion: &mut Criterion) {
    let runtime = nervix_primitives::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("benchmark runtime must build");
    for (case, label) in [
        (ProcessorBranchBenchmarkCase::Junction, "junction"),
        (
            ProcessorBranchBenchmarkCase::CountedJunction,
            "counted_junction",
        ),
        (ProcessorBranchBenchmarkCase::Reorderer, "reorderer"),
        (ProcessorBranchBenchmarkCase::Correlator, "correlator"),
        (
            ProcessorBranchBenchmarkCase::CorrelatorOneKey,
            "correlator_one_key",
        ),
    ] {
        let mut group = criterion.benchmark_group(format!("processor_branches/{label}"));
        for rows in ROWS {
            let mut benchmark = runtime.block_on(ProcessorBranchBenchmark::new(
                case,
                NonZeroUsize::new(rows).expect("benchmark batches hold rows"),
            ));
            group.throughput(Throughput::Elements(rows.arch_into()));
            group.bench_function(format!("{rows}_rows"), |bencher| {
                bencher.iter_custom(|batches| handle_batches(&runtime, &mut benchmark, batches));
            });
            assert!(
                runtime.block_on(benchmark.passes_rows_on(Duration::from_secs(10))),
                "the measured {label} passes rows on, so the measurement covered its output"
            );
            let between_rounds = benchmark.held_bytes();
            runtime.block_on(benchmark.run(1));
            println!(
                "processor_branches/{label}/{rows}_rows retains {between_rounds} held bytes \
                 between rounds and {} once the next first batch was taken",
                benchmark.held_bytes()
            );
            runtime.block_on(benchmark.stop());
        }
        group.finish();
    }
}

/// The work a branch adds for inspections, alone: per reorderer batch, and per pair of correlator
/// batches whose second pairs every record of the first.
fn ready_copy_benches(criterion: &mut Criterion) {
    let mut group = criterion.benchmark_group("processor_branches/ready_copy");
    for rows in ROWS {
        let mut benchmark =
            ReadyCopyBenchmark::new(NonZeroUsize::new(rows).expect("benchmark batches hold rows"));
        group.bench_function(format!("reorderer_batch_{rows}_rows"), |bencher| {
            bencher.iter(|| benchmark.reorderer_batch());
        });
    }
    for rows in ROWS {
        let mut benchmark =
            ReadyCopyBenchmark::new(NonZeroUsize::new(rows).expect("benchmark batches hold rows"));
        group.bench_function(format!("correlator_batches_{rows}_rows"), |bencher| {
            bencher.iter(|| benchmark.correlator_batches());
        });
    }
    group.finish();
}

/// What driving an event beside the branch's commands adds to an event that needs no wait.
fn command_driver_benches(criterion: &mut Criterion) {
    let runtime = nervix_primitives::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("benchmark runtime must build");
    let mut group = criterion.benchmark_group("processor_branches/event_driver");
    let mut benchmark = CommandDriverBenchmark::default();
    group.bench_function("beside_commands", |bencher| {
        bencher.iter(|| runtime.block_on(benchmark.beside_commands(black_box(7))));
    });
    group.bench_function("directly", |bencher| {
        bencher.iter(|| runtime.block_on(benchmark.directly(black_box(7))));
    });
    group.finish();
}

criterion_group!(
    benches,
    processor_branch_benches,
    ready_copy_benches,
    command_driver_benches
);
criterion_main!(benches);
