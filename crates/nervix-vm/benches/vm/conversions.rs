//! Scalar conversion probes for the VM Criterion harness.
//!
//! Every `CAST` converts a whole column through one pass over its values, and every `PARSE` reads
//! each text once. Each case runs at 64 and 8,192 rows, with every value converting and with one
//! row in sixteen holding a value that does not convert, so the cost of a failing row and of its
//! reason is measured beside the common case.

use nervix_models::{DecimalType, ParseAsType};

use super::*;

/// One row in this many holds a value that does not convert in a case with failing rows.
const FAILING_ROW_PERIOD: usize = 16;

/// The input of every conversion case, one column per operand type.
fn conversion_schema() -> StdArc<Schema> {
    StdArc::new(Schema::new(vec![
        Field::new("integer", DataType::Int64, true),
        Field::new("real", DataType::Float64, true),
        Field::new("flag", DataType::Boolean, true),
        Field::new(
            "stamp",
            DataType::Timestamp(TimeUnit::Nanosecond, Some("+00:00".into())),
            true,
        ),
        Field::new("integer_text", DataType::Utf8, true),
        Field::new("real_text", DataType::Utf8, true),
        Field::new("flag_text", DataType::Utf8, true),
        Field::new("stamp_text", DataType::Utf8, true),
    ]))
}

/// Whether `row` holds a value that does not convert in a case with failing rows.
fn fails(row: usize, failing: bool) -> bool {
    failing && row % FAILING_ROW_PERIOD == FAILING_ROW_PERIOD - 1
}

/// The row of every [`NULL_ROW_PERIOD`] rows that is null, in a case with or without failing rows.
const NULL_ROW: usize = 30;

/// How many rows hold one null.
const NULL_ROW_PERIOD: usize = 32;

// A null row is never a failing row, so a case with failing rows has the same nulls as one without.
const _: () = assert!(NULL_ROW % FAILING_ROW_PERIOD != FAILING_ROW_PERIOD - 1);
const _: () = assert!(NULL_ROW_PERIOD.is_multiple_of(FAILING_ROW_PERIOD));

/// `rows` rows of every operand type. Every 32nd row is null. With `failing`, one row in sixteen
/// holds a value no conversion below accepts: an integer above `U8`, a float with a fraction and
/// beyond `F32`, and text that reads as nothing.
fn conversion_batch(rows: usize, failing: bool) -> TypedBatch {
    let null = |row: usize| row % NULL_ROW_PERIOD == NULL_ROW;
    let integer = Int64Array::from_iter((0..rows).map(|row| {
        if null(row) {
            return None;
        }
        let value = benchmark_row_i64(row % 200);
        Some(if fails(row, failing) {
            value + 1_000
        } else {
            value
        })
    }));
    let real = Float64Array::from_iter((0..rows).map(|row| {
        if null(row) {
            return None;
        }
        let value: f64 = (row % 1_000).approx_into();
        Some(if fails(row, failing) {
            value * 1e300 + 0.5
        } else {
            value
        })
    }));
    let flag = BooleanArray::from_iter((0..rows).map(|row| (!null(row)).then_some(row % 2 == 0)));
    let stamp = TimestampNanosecondArray::from_iter((0..rows).map(|row| {
        (!null(row)).then(|| benchmark_row_i64(row) * 1_000_123_456 + 1_700_000_000_000_000_000)
    }))
    .with_timezone_utc();
    let integer_text = StringArray::from_iter((0..rows).map(|row| {
        if null(row) {
            return None;
        }
        Some(if fails(row, failing) {
            format!("{row}x")
        } else {
            format!("-{row}")
        })
    }));
    let real_text = StringArray::from_iter((0..rows).map(|row| {
        if null(row) {
            return None;
        }
        Some(if fails(row, failing) {
            format!("{row},5")
        } else {
            format!("{row}.25e-3")
        })
    }));
    let flag_text = StringArray::from_iter((0..rows).map(|row| {
        if null(row) {
            return None;
        }
        let text = match (fails(row, failing), row % 2 == 0) {
            (true, _) => "yes",
            (false, true) => "true",
            (false, false) => "FALSE",
        };
        Some(text)
    }));
    let stamp_text = StringArray::from_iter((0..rows).map(|row| {
        if null(row) {
            return None;
        }
        Some(if fails(row, failing) {
            "yesterday".to_owned()
        } else {
            format!("2024-02-29T12:{:02}:{:02}.5Z", row % 60, row % 59)
        })
    }));
    TypedBatch::try_new(
        conversion_schema(),
        vec![
            TypedArray::Int64(integer),
            TypedArray::Float64(real),
            TypedArray::Boolean(flag),
            TypedArray::Datetime(stamp),
            TypedArray::Utf8(integer_text),
            TypedArray::Utf8(real_text),
            TypedArray::Utf8(flag_text),
            TypedArray::Utf8(stamp_text),
        ],
    )
    .assured("the conversion inputs match the declared fields")
}

pub(super) fn conversion_benches(c: &mut Criterion) {
    let runtime = benchmark_runtime();
    let datetime = DataType::Timestamp(TimeUnit::Nanosecond, Some("+00:00".into()));
    let cases = [
        (
            "cast_integer_to_u8",
            compile_numeric_program(
                "SET out = TRY_CAST::<U8>(input.integer)",
                conversion_schema(),
                &[("out", DataType::UInt8)],
            ),
        ),
        (
            "cast_float_to_integer",
            compile_numeric_program(
                "SET out = TRY_CAST::<I64>(input.real)",
                conversion_schema(),
                &[("out", DataType::Int64)],
            ),
        ),
        (
            "cast_float_to_f32",
            compile_numeric_program(
                "SET out = TRY_CAST::<F32>(input.real)",
                conversion_schema(),
                &[("out", DataType::Float32)],
            ),
        ),
        (
            "cast_integer_to_f64",
            compile_numeric_program(
                "SET out = CAST::<F64>(input.integer)",
                conversion_schema(),
                &[("out", DataType::Float64)],
            ),
        ),
        (
            "cast_to_string",
            compile_numeric_program(
                "SET integer_out = CAST::<STRING>(input.integer), real_out = \
                 CAST::<STRING>(input.real), flag_out = CAST::<STRING>(input.flag), stamp_out = \
                 CAST::<STRING>(input.stamp)",
                conversion_schema(),
                &[
                    ("integer_out", DataType::Utf8),
                    ("real_out", DataType::Utf8),
                    ("flag_out", DataType::Utf8),
                    ("stamp_out", DataType::Utf8),
                ],
            ),
        ),
        (
            "parse_integer",
            compile_numeric_program(
                "SET out = TRY_PARSE::<I64>(input.integer_text)",
                conversion_schema(),
                &[("out", DataType::Int64)],
            ),
        ),
        (
            "parse_float",
            compile_numeric_program(
                "SET out = TRY_PARSE::<F64>(input.real_text)",
                conversion_schema(),
                &[("out", DataType::Float64)],
            ),
        ),
        (
            "parse_bool",
            compile_numeric_program(
                "SET out = TRY_PARSE::<BOOL>(input.flag_text)",
                conversion_schema(),
                &[("out", DataType::Boolean)],
            ),
        ),
        (
            "parse_datetime",
            compile_numeric_program(
                "SET out = TRY_PARSE::<DATETIME>(input.stamp_text)",
                conversion_schema(),
                &[("out", datetime.clone())],
            ),
        ),
        (
            "strict_parse_integer",
            compile_numeric_program(
                "SET out = PARSE::<I64>(input.integer_text)",
                conversion_schema(),
                &[("out", DataType::Int64)],
            ),
        ),
        (
            "strict_cast_integer_to_u8",
            compile_numeric_program(
                "SET out = CAST::<U8>(input.integer)",
                conversion_schema(),
                &[("out", DataType::UInt8)],
            ),
        ),
    ];
    let mut group = c.benchmark_group("vm_conversions");
    for rows in [64, 8_192] {
        group.throughput(Throughput::Elements(rows.arch_into()));
        for failing in [false, true] {
            let batch = conversion_batch(rows, failing);
            let shape = if failing { "failing" } else { "converting" };
            for (name, program) in &cases {
                runtime
                    .execute(program, &batch)
                    .assured("the benchmark fixture and compiled output schema agree");
                group.bench_with_input(
                    BenchmarkId::new(format!("{name}/{shape}"), rows),
                    &batch,
                    |bencher, input| {
                        bencher.iter(|| {
                            black_box(
                                runtime
                                    .execute(black_box(program), black_box(input))
                                    .assured("the validated benchmark fixture executes"),
                            )
                        });
                    },
                );
            }
        }
    }
    group.finish();
    decimal_conversion_benches(c);
}

fn decimal_conversion_benches(c: &mut Criterion) {
    let runtime = benchmark_runtime();
    let schema = StdArc::new(Schema::new(vec![
        Field::new("text", DataType::Utf8, false),
        Field::new("real", DataType::Float64, false),
    ]));
    let mut group = c.benchmark_group("vm_decimal_conversions");
    for (precision, name) in [(10, "128"), (40, "256")] {
        let decimal = DecimalType::new(precision, 2).assured("the benchmark digits fit");
        let data_type = ParseAsType::Decimal(decimal).arrow_data_type();
        let cases = [
            ("parse", "PARSE", "input.text"),
            ("cast", "CAST", "input.real"),
            ("constant", "PARSE", "'19.99'"),
        ];
        for (operation, function, operand) in cases {
            let source = format!("SET out = {function}::<{decimal}>({operand})");
            let program =
                compile_numeric_program(&source, schema.clone(), &[("out", data_type.clone())]);
            for rows in [64, 8_192] {
                let texts = StringArray::from_iter_values((0..rows).map(|row| format!("{row}.25")));
                let values = Float64Array::from_iter_values((0..rows).map(|row| {
                    let whole: f64 = row.approx_into();
                    whole + 0.125
                }));
                let batch = TypedBatch::try_new(schema.clone(), vec![texts.into(), values.into()])
                    .assured("the decimal conversion inputs match the declared fields");
                runtime
                    .execute(&program, &batch)
                    .assured("the decimal fixture executes");
                group.throughput(Throughput::Elements(rows.arch_into()));
                group.bench_with_input(
                    BenchmarkId::new(format!("{operation}_{name}"), rows),
                    &batch,
                    |bencher, input| {
                        bencher.iter(|| {
                            black_box(
                                runtime
                                    .execute(black_box(&program), black_box(input))
                                    .assured("the validated decimal fixture executes"),
                            )
                        });
                    },
                );
            }
        }
    }
    group.finish();
}
