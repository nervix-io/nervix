//! Data-plane work a node admits through its bounded executor, measured as the runtime submits it:
//! preparing a parametrized entrypoint input into its branch batches, encoding an emitter's rows
//! through a codec transformation, and decoding a JSON payload, JSON Lines or one array, through a
//! JAQ codec's `ON INGESTION` program into ingest groups. It also compares JSON decoding of a
//! number field declared as `F64` or `DECIMAL`.

use std::hint::black_box;

use arch_into::ArchInto as _;
use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use nervix_server::runtime::admitted_work_benchmark::{
    ClientProducerAcknowledgementBenchmark, JaqDecodingBenchmark, JaqPayloadShape,
    JsonNumberDecodingBenchmark, ParametrizedInputBenchmark, SchemafulIngestGroupDecodingBenchmark,
    TransformedEncodingBenchmark,
};

/// Rows of one input, and how many branch keys they are spread over.
const PARAMETRIZED_INPUTS: [(usize, usize); 3] = [(1_024, 1), (1_024, 16), (1_024, 256)];

/// Rows of one emitter batch.
const ENCODED_ROWS: [usize; 2] = [64, 1_024];

/// Records of one JSON payload, held one per line or as one array, and the rows at which its ingest
/// groups close: the default group bound, and a bound of the payload's records, so one group holds
/// the whole payload.
const DECODED_PAYLOADS: [(usize, usize); 4] = [
    (1_000, 1_024),
    (100_000, 1_024),
    (1_000, 1_000),
    (100_000, 100_000),
];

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

    let mut decoding = criterion.benchmark_group("admitted_work/jaq_decoding");
    for shape in [JaqPayloadShape::Lines, JaqPayloadShape::Array] {
        for (values, row_bound) in DECODED_PAYLOADS {
            let benchmark = JaqDecodingBenchmark::new(shape, values, row_bound);
            decoding.throughput(Throughput::Bytes(benchmark.payload_bytes().arch_into()));
            let groups = if row_bound == values {
                "one_group".to_string()
            } else {
                format!("groups_of_{row_bound}")
            };
            decoding.bench_function(
                format!("{}_{values}_values_{groups}", shape.name()),
                |bencher| {
                    bencher.iter(|| black_box(benchmark.decode()));
                },
            );
        }
    }
    decoding.finish();

    let mut numbers = criterion.benchmark_group("schemaful_json_decoding");
    let rows = 1_024;
    numbers.throughput(Throughput::Elements(rows.arch_into()));
    for (name, decimal) in [("float", false), ("decimal", true)] {
        let mut benchmark = JsonNumberDecodingBenchmark::new(decimal);
        numbers.bench_function(name, |bencher| {
            bencher.iter(|| black_box(benchmark.decode(rows)));
        });
    }
    numbers.finish();

    let mut ingest_groups = criterion.benchmark_group("schemaful_ingest_group_decoding");
    let group_bound = 1_024;
    ingest_groups.throughput(Throughput::Elements(group_bound.arch_into()));
    let ingest_benchmark = SchemafulIngestGroupDecodingBenchmark::new(group_bound);
    for (name, group_rows) in [("full_group_1024", 1_024), ("small_groups_1_row", 1)] {
        ingest_groups.bench_function(name, |bencher| {
            bencher.iter(|| black_box(ingest_benchmark.decode_groups(group_rows)));
        });
    }
    ingest_groups.finish();

    let producer = ClientProducerAcknowledgementBenchmark::default();
    let mut acknowledgements = criterion.benchmark_group("admitted_work/client_producer_ack");
    for rows in [1, 64, 1_024] {
        acknowledgements.throughput(Throughput::Elements(rows.arch_into()));
        acknowledgements.bench_function(format!("{rows}_rows"), |bencher| {
            bencher.iter(|| producer.complete(black_box(rows)));
        });
    }
    acknowledgements.finish();
}

criterion_group!(benches, admitted_work_benches);
criterion_main!(benches);
