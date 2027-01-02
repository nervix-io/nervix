use std::{hint::black_box, time::Duration};

use arch_into::ArchInto as _;
use criterion::{
    BenchmarkGroup, BenchmarkId, Criterion, Throughput, criterion_group, criterion_main,
    measurement::WallTime,
};
use nervix_primitives::time::Instant;
use nervix_server::runtime::relay_interaction_benchmark::{
    DeliveryObservationBenchmark, RelayBranchPathBenchmark, RelayInteractionBenchmark,
    RelayInteractionBenchmarkEvent,
};

const READY_CHUNK: u64 = 1_024;
const COLLECTED_BATCHES: u64 = 64;
const FAN_IN_SOURCES: usize = 8;
const DELIVERY_OBSERVATION_ROWS: [usize; 3] = [1, 64, 1_024];
/// Branch counts a relay holds while batches of each of its branches pass through it in turn.
const LIVE_BRANCHES: [usize; 3] = [1, 100, 10_000];

fn consume_ready_batches(source_count: usize, iterations: u64) -> Duration {
    let runtime = nervix_primitives::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("benchmark runtime must build");
    runtime.block_on(async move {
        let mut benchmark =
            RelayInteractionBenchmark::pass_through(source_count, READY_CHUNK.arch_into());
        let mut completed = 0;
        let mut elapsed = Duration::ZERO;
        while completed < iterations {
            nervix_primitives::task::consume_budget().await;
            let chunk = READY_CHUNK.min(iterations - completed);
            for offset in 0..chunk {
                nervix_primitives::task::consume_budget().await;
                benchmark
                    .enqueue((completed + offset).arch_into() % source_count)
                    .await;
            }
            let started = Instant::now();
            for _ in 0..chunk {
                nervix_primitives::task::consume_budget().await;
                black_box(match benchmark.next().await {
                    RelayInteractionBenchmarkEvent::Batch { rows } => rows,
                    event => panic!("expected a ready batch, observed {event:?}"),
                });
            }
            elapsed += started.elapsed();
            completed += chunk;
        }
        elapsed
    })
}

fn force_drain_collections(iterations: u64) -> Duration {
    let runtime = nervix_primitives::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("benchmark runtime must build");
    runtime.block_on(async move {
        let fan_in_sources: u64 = FAN_IN_SOURCES.arch_into();
        let capacity = COLLECTED_BATCHES.div_ceil(fan_in_sources).arch_into();
        let mut benchmark = RelayInteractionBenchmark::collecting(FAN_IN_SOURCES, capacity);
        let mut elapsed = Duration::ZERO;
        for iteration in 0..iterations {
            nervix_primitives::task::consume_budget().await;
            for batch in 0..COLLECTED_BATCHES {
                nervix_primitives::task::consume_budget().await;
                benchmark
                    .enqueue((iteration + batch).arch_into() % FAN_IN_SOURCES)
                    .await;
            }
            benchmark.force_flush();
            let started = Instant::now();
            let mut drained_rows = 0;
            loop {
                nervix_primitives::task::consume_budget().await;
                match benchmark.next().await {
                    RelayInteractionBenchmarkEvent::Batch { rows } => drained_rows += rows,
                    RelayInteractionBenchmarkEvent::ForceFlush => break,
                    event => panic!("unexpected force-drain event: {event:?}"),
                }
            }
            elapsed += started.elapsed();
            black_box(drained_rows);
            assert_eq!(drained_rows, COLLECTED_BATCHES);
        }
        elapsed
    })
}

fn due_wakes(iterations: u64) -> Duration {
    let runtime = nervix_primitives::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("benchmark runtime must build");
    runtime.block_on(async move {
        let mut benchmark = RelayInteractionBenchmark::pass_through(1, 1);
        let started = Instant::now();
        for _ in 0..iterations {
            nervix_primitives::task::consume_budget().await;
            assert_eq!(
                benchmark.wake_now().await,
                RelayInteractionBenchmarkEvent::Wake
            );
            assert_eq!(benchmark.quiesce_work(), 0);
        }
        started.elapsed()
    })
}

fn graceful_commands(iterations: u64) -> Duration {
    let runtime = nervix_primitives::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("benchmark runtime must build");
    runtime.block_on(async move {
        let mut benchmark = RelayInteractionBenchmark::pass_through(1, 1);
        let started = Instant::now();
        for _ in 0..iterations {
            nervix_primitives::task::consume_budget().await;
            benchmark.graceful_command().await;
            assert_eq!(
                benchmark.next().await,
                RelayInteractionBenchmarkEvent::Command
            );
            assert_eq!(benchmark.quiesce_work(), 0);
        }
        started.elapsed()
    })
}

fn receiver_shutdowns(iterations: u64) -> Duration {
    let runtime = nervix_primitives::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("benchmark runtime must build");
    runtime.block_on(async move {
        let mut benchmark = RelayInteractionBenchmark::pass_through(1, 1);
        let started = Instant::now();
        for _ in 0..iterations {
            nervix_primitives::task::consume_budget().await;
            benchmark.shutdown();
            assert_eq!(
                benchmark.next().await,
                RelayInteractionBenchmarkEvent::Stopped
            );
            benchmark.clear_shutdown();
            assert_eq!(benchmark.quiesce_work(), 0);
        }
        started.elapsed()
    })
}

/// A batch of each of `live` branches in turn, as the batches of interleaved branches arrive.
/// Binding the producers is setup; the measured step is the way of one batch from its producer
/// through the relay that `build` makes to the relay's reader.
fn measure_branch_batches(
    group: &mut BenchmarkGroup<'_, WallTime>,
    case: &str,
    live: usize,
    build: fn(usize) -> RelayBranchPathBenchmark,
) {
    let runtime = nervix_primitives::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("benchmark runtime must build");
    let mut relay = runtime.block_on(async { build(live) });
    let mut next = 0_usize;
    group.bench_with_input(BenchmarkId::new(case, live), &live, |bencher, &live| {
        bencher.iter_custom(|iterations| {
            runtime.block_on(async {
                let started = Instant::now();
                for _ in 0..iterations {
                    nervix_primitives::task::consume_budget().await;
                    assert_eq!(black_box(relay.step(next).await), 1);
                    next = (next + 1) % live;
                }
                started.elapsed()
            })
        });
    });
}

fn relay_interaction_benches(criterion: &mut Criterion) {
    let mut ready = criterion.benchmark_group("relay_interaction/ready_pass_through");
    ready.bench_function("single_source", |bencher| {
        bencher.iter_custom(|iterations| consume_ready_batches(1, iterations));
    });
    ready.bench_function("eight_source_fan_in", |bencher| {
        bencher.iter_custom(|iterations| consume_ready_batches(FAN_IN_SOURCES, iterations));
    });
    ready.finish();

    let mut collection = criterion.benchmark_group("relay_interaction/collection");
    collection.bench_function("eight_source_force_drain_64_batches", |bencher| {
        bencher.iter_custom(force_drain_collections);
    });
    collection.finish();

    let mut lifecycle = criterion.benchmark_group("relay_interaction/lifecycle");
    lifecycle.bench_function("due_wake", |bencher| bencher.iter_custom(due_wakes));
    lifecycle.bench_function("drain_first_command", |bencher| {
        bencher.iter_custom(graceful_commands);
    });
    lifecycle.bench_function("receiver_shutdown", |bencher| {
        bencher.iter_custom(receiver_shutdowns);
    });
    lifecycle.finish();

    let mut delivery = criterion.benchmark_group("relay_interaction/delivery_observation");
    for rows in DELIVERY_OBSERVATION_ROWS {
        let benchmark = DeliveryObservationBenchmark::new(rows, Duration::from_millis(1));
        delivery.throughput(Throughput::Elements(rows.arch_into()));
        delivery.bench_function(
            format!("parametrized_input_{rows}_rows_1ms_apart"),
            |bencher| {
                bencher.iter(|| benchmark.observe());
            },
        );
    }
    let shared = DeliveryObservationBenchmark::new(1_024, Duration::ZERO);
    delivery.throughput(Throughput::Elements(1_024));
    delivery.bench_function("parametrized_input_1024_rows_one_watermark", |bencher| {
        bencher.iter(|| shared.observe());
    });
    delivery.finish();

    let mut branches = criterion.benchmark_group("relay_interaction/branch_batch");
    branches.throughput(Throughput::Elements(1));
    for live in LIVE_BRANCHES {
        measure_branch_batches(&mut branches, "live", live, RelayBranchPathBenchmark::new);
        measure_branch_batches(
            &mut branches,
            "owned",
            live,
            RelayBranchPathBenchmark::owned,
        );
    }
    branches.finish();
}

criterion_group!(benches, relay_interaction_benches);
criterion_main!(benches);
