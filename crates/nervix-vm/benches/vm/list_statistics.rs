//! Statistics over one list in the VM Criterion harness.
//!
//! Each case runs one statistic over a batch of lists of 64 and of 4,096 `F64` values, so the
//! per-list cost of the centered moments, the quantile selection and the extreme scan reads
//! separately from the per-batch cost of the program around them.

use super::*;

/// The lists in every measured batch.
const LISTS_PER_BATCH: usize = 64;

/// The two list lengths each statistic is measured at.
const LIST_LENGTHS: [usize; 2] = [64, 4_096];

fn statistics_schema() -> StdArc<Schema> {
    StdArc::new(Schema::new(vec![Field::new(
        "values",
        DataType::List(StdArc::new(Field::new("item", DataType::Float64, false))),
        true,
    )]))
}

/// A batch of lists of `length` values each, in an order that leaves no list sorted.
fn statistics_batch(length: usize) -> TypedBatch {
    let mut values = Vec::with_capacity(LISTS_PER_BATCH * length);
    for list in 0..LISTS_PER_BATCH {
        for position in 0..length {
            let scattered = (list * 7_919 + position * 104_729) % 10_007;
            values.push(scattered.approx_into::<f64>() / 7.0);
        }
    }
    let lists = ListArray::new(
        StdArc::new(Field::new("item", DataType::Float64, false)),
        OffsetBuffer::from_lengths(std::iter::repeat_n(length, LISTS_PER_BATCH)),
        StdArc::new(Float64Array::from(values)),
        None,
    );
    TypedBatch::try_new(
        statistics_schema(),
        vec![TypedArray::Generic(StdArc::new(lists))],
    )
    .assured("the lists match the declared VEC<F64> field")
}

pub(super) fn list_statistic_benches(c: &mut Criterion) {
    let runtime = benchmark_runtime();
    let mut group = c.benchmark_group("vm_list_statistics");
    for (name, expression, result) in [
        ("var_pop", "list_var_pop(input.values)", DataType::Float64),
        (
            "stddev_samp",
            "list_stddev_samp(input.values)",
            DataType::Float64,
        ),
        ("median", "list_median(input.values)", DataType::Float64),
        (
            "quantile_90",
            "list_quantile(input.values, 90)",
            DataType::Float64,
        ),
        ("argmin", "list_argmin(input.values)", DataType::Int64),
        ("argmax", "list_argmax(input.values)", DataType::Int64),
    ] {
        let program = compile_numeric_program(
            &format!("SET result = {expression}"),
            statistics_schema(),
            &[("result", result)],
        );
        for length in LIST_LENGTHS {
            let batch = statistics_batch(length);
            let elements = LISTS_PER_BATCH * length;
            group.throughput(Throughput::Elements(elements.arch_into()));
            group.bench_with_input(BenchmarkId::new(name, length), &length, |b, _| {
                b.iter(|| runtime.execute(black_box(&program), black_box(&batch)))
            });
        }
    }
    decimal_list_statistic_benches(&runtime, &mut group);
    group.finish();
}

fn decimal_list_statistic_benches(
    runtime: &BenchmarkRuntime,
    group: &mut criterion::BenchmarkGroup<'_, criterion::measurement::WallTime>,
) {
    use arrow_array::{Decimal128Array, Decimal256Array};
    use nervix_models::i256;

    for (label, elem_ty, sum_ty, sum_expr, avg_ty, avg_expr, dot_ty) in [
        (
            "decimal128",
            DataType::Decimal128(10, 2),
            DataType::Decimal128(20, 2),
            "sum::<DECIMAL<20, 2>>(input.values)",
            DataType::Decimal128(14, 6),
            "mean::<DECIMAL<14, 6>>(input.values)",
            DataType::Decimal128(21, 4),
        ),
        (
            "decimal256",
            DataType::Decimal256(40, 4),
            DataType::Decimal256(50, 4),
            "sum::<DECIMAL<50, 4>>(input.values)",
            DataType::Decimal256(44, 6),
            "mean::<DECIMAL<44, 6>>(input.values)",
            DataType::Decimal256(76, 8),
        ),
    ] {
        let schema = StdArc::new(Schema::new(vec![Field::new(
            "values",
            DataType::List(StdArc::new(Field::new("item", elem_ty.clone(), false))),
            true,
        )]));
        for (name, expression, result) in [
            ("sum", sum_expr, sum_ty),
            ("mean_decimal", avg_expr, avg_ty),
            ("dot", "dot(input.values, input.values)", dot_ty),
            ("var_pop", "list_var_pop(input.values)", DataType::Float64),
            (
                "quantile_90",
                "list_quantile(input.values, 90)",
                DataType::Float64,
            ),
        ] {
            let program = compile_numeric_program(
                &format!("SET result = {expression}"),
                schema.clone(),
                &[("result", result)],
            );
            for length in LIST_LENGTHS {
                let count = LISTS_PER_BATCH * length;
                let values: arrow_array::ArrayRef = match elem_ty {
                    DataType::Decimal128(_, _) => StdArc::new(
                        Decimal128Array::from_iter_values((0..count).map(|idx| {
                            let scattered = (idx * 7_919) % 10_007;
                            i128::try_from(scattered).assured("scattered fits i128")
                        }))
                        .with_data_type(elem_ty.clone()),
                    ),
                    DataType::Decimal256(_, _) => StdArc::new(
                        Decimal256Array::from_iter_values((0..count).map(|idx| {
                            let scattered = (idx * 7_919) % 10_007;
                            i256::from_i128(
                                i128::try_from(scattered).assured("scattered fits i128"),
                            )
                        }))
                        .with_data_type(elem_ty.clone()),
                    ),
                    _ => unreachable!(),
                };
                let lists = ListArray::new(
                    StdArc::new(Field::new("item", elem_ty.clone(), false)),
                    OffsetBuffer::from_lengths(std::iter::repeat_n(length, LISTS_PER_BATCH)),
                    values,
                    None,
                );
                let batch = TypedBatch::try_new(
                    schema.clone(),
                    vec![TypedArray::Generic(StdArc::new(lists))],
                )
                .assured("the decimal list benchmark matches its schema");
                group.throughput(Throughput::Elements(count.arch_into()));
                group.bench_with_input(
                    BenchmarkId::new(format!("{label}/{name}"), length),
                    &length,
                    |b, _| b.iter(|| runtime.execute(black_box(&program), black_box(&batch))),
                );
            }
        }
    }
}
