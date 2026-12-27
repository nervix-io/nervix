//! Admitting acknowledged rows into a window and stepping past them.
//!
//! Layer: harness.
//! - **Owns.** Criterion cases for one batch of rows, each with its own acknowledgement root,
//!   admitted into an empty `SUM` window and stepped past, at two batch sizes.
//! - **Depends on.** The production window admission fixture, Criterion and the primitive runtime.
//! - **Must not know.** Model lowering, placement, transport or emission.

use std::{hint::black_box, num::NonZeroUsize};

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_server::runtime::window_row_admission_benchmark::WindowRowAdmissionBenchmark;

fn row_admission(criterion: &mut Criterion) {
    let mut group = criterion.benchmark_group("window_row_admission");
    for count in [64, 4_096] {
        let rows = NonZeroUsize::new(count).verified("the batch holds rows");
        let fixture = WindowRowAdmissionBenchmark::new(rows);
        group.throughput(Throughput::Elements(
            u64::try_from(count).assured("the row count fits u64"),
        ));
        group.bench_function(BenchmarkId::from_parameter(count), |bench| {
            bench.iter(|| black_box(fixture.admit_and_step()))
        });
    }
    group.finish();

    let mut typed = c_group(criterion);
    for count in [64, 4_096] {
        let rows = NonZeroUsize::new(count).verified("the batch holds rows");
        let throughput =
            Throughput::Elements(u64::try_from(count).assured("the row count fits u64"));
        for (label, fixture) in [
            ("i64", WindowRowAdmissionBenchmark::new(rows)),
            ("f64", WindowRowAdmissionBenchmark::new_f64(rows)),
            (
                "decimal128",
                WindowRowAdmissionBenchmark::new_decimal128(rows),
            ),
            (
                "decimal256",
                WindowRowAdmissionBenchmark::new_decimal256(rows),
            ),
        ] {
            typed.throughput(throughput.clone());
            typed.bench_function(BenchmarkId::new(label, count), |bench| {
                bench.iter(|| black_box(fixture.admit_and_step()))
            });
        }
    }
    typed.finish();
}

fn c_group<'a>(
    criterion: &'a mut Criterion,
) -> criterion::BenchmarkGroup<'a, criterion::measurement::WallTime> {
    criterion.benchmark_group("window_row_admission_by_type")
}

criterion_group!(benches, row_admission);
criterion_main!(benches);
