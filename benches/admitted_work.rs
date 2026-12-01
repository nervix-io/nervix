//! Data-plane work a node admits through its bounded executor, measured as the runtime submits it:
//! preparing a parametrized entrypoint input into its branch batches, and encoding an emitter's rows
//! through a codec transformation.

use arch_into::ArchInto as _;
use criterion::{Criterion, Throughput, black_box, criterion_group, criterion_main};
use nervix_server::runtime::admitted_work_benchmark::{
    ParametrizedInputBenchmark, TransformedEncodingBenchmark,
};

/// Rows of one input, and how many branch keys they are spread over.
const PARAMETRIZED_INPUTS: [(usize, usize); 3] = [(1_024, 1), (1_024, 16), (1_024, 256)];

/// Rows of one emitter batch.
const ENCODED_ROWS: [usize; 2] = [64, 1_024];

fn admitted_work_benches(criterion: &mut Criterion) {
    let mut parametrized = criterion.benchmark_group("admitted_work/parametrized_input");
    for (rows, branches) in PARAMETRIZED_INPUTS {
        let benchmark = ParametrizedInputBenchmark::new(rows, branches);
        parametrized.throughput(Throughput::Elements(rows.arch_into()));
        parametrized.bench_function(format!("{rows}_rows_{branches}_branches"), |bencher| {
            bencher.iter(|| black_box(benchmark.prepare()));
        });
    }
    parametrized.finish();

    let mut encoding = criterion.benchmark_group("admitted_work/transformed_encoding");
    for rows in ENCODED_ROWS {
        let benchmark = TransformedEncodingBenchmark::new(rows);
        encoding.throughput(Throughput::Elements(rows.arch_into()));
        encoding.bench_function(format!("{rows}_rows"), |bencher| {
            bencher.iter(|| black_box(benchmark.encode()));
        });
    }
    encoding.finish();
}

criterion_group!(benches, admitted_work_benches);
criterion_main!(benches);
