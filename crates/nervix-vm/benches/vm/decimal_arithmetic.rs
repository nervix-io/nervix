//! Measurements of decimal arithmetic, comparison and rounding beside the same calculation over
//! `I64` and `F64`.
//!
//! Layer: benchmark harness.
//!
//! - **Owns.** The operand columns of both sizes a decimal is stored in and of the integer and the
//!   float beside them, and the measured VM calls of every operator and function over them.
//! - **Depends on.** The public VM compiler, Arrow arrays and the benchmark executor.
//! - **Must not know.** Which integer a kernel calculates in, or how it walks its buffers.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "measures public decimal arithmetic execution")
)]

use arrow_array::{Decimal128Array, Decimal256Array};
use nervix_decimal::Unscaled as _;
use nervix_models::{DecimalType, i256};

use super::*;

/// How many digits after the point the amounts of a decimal column have.
const AMOUNT_SCALE: u64 = 2;

/// How many digits after the point the rates of a decimal column have, so that a calculation with
/// an amount brings the two to one scale.
const RATE_SCALE: u64 = 4;

/// The type of the operands of a measured program: both sizes a decimal is stored in, each with the
/// most digits it holds, so that results beyond them exist, beside the integer and the float.
#[derive(Debug, Clone, Copy)]
enum NumberType {
    I64,
    F64,
    Decimal128,
    Decimal256,
}

/// One number of an operand column.
#[derive(Debug, Clone, Copy)]
enum Number {
    /// So many units of the last digit after the point of a decimal, the same count of an integer,
    /// and the same number in a float.
    Units(i64),
    /// The largest number the type holds.
    Largest,
    /// The number as far below zero as the largest is above it.
    Smallest,
}

impl NumberType {
    const ALL: [Self; 4] = [Self::I64, Self::F64, Self::Decimal128, Self::Decimal256];

    const DECIMALS: [Self; 2] = [Self::Decimal128, Self::Decimal256];

    fn label(self) -> &'static str {
        match self {
            Self::I64 => "i64",
            Self::F64 => "f64",
            Self::Decimal128 => "decimal_128",
            Self::Decimal256 => "decimal_256",
        }
    }

    /// The type of a number with `scale` digits after the point where it is a decimal.
    fn data_type(self, scale: u64) -> DataType {
        let precision = match self {
            Self::I64 => return DataType::Int64,
            Self::F64 => return DataType::Float64,
            Self::Decimal128 => 38,
            Self::Decimal256 => 76,
        };
        DecimalType::new(precision, scale)
            .assured("a scale of these benchmarks is below either precision")
            .arrow_data_type()
    }

    /// A column of this type's numbers, `scale` of the digits of a decimal after the point.
    fn column(self, scale: u64, numbers: impl Iterator<Item = Number>) -> TypedArray {
        let data_type = self.data_type(scale);
        match self {
            Self::I64 => Int64Array::from_iter_values(numbers.map(|number| match number {
                Number::Units(units) => units,
                Number::Largest => i64::MAX,
                Number::Smallest => -i64::MAX,
            }))
            .into(),
            Self::F64 => {
                let units_of_one: f64 = 10_i64
                    .pow(u32::try_from(scale).assured("a scale of these benchmarks is below ten"))
                    .approx_into();
                Float64Array::from_iter_values(numbers.map(|number| match number {
                    Number::Units(units) => {
                        let units: f64 = units.approx_into();
                        units / units_of_one
                    }
                    Number::Largest => f64::MAX,
                    Number::Smallest => f64::MIN,
                }))
                .into()
            }
            Self::Decimal128 => {
                Decimal128Array::from_iter_values(numbers.map(|number| match number {
                    Number::Units(units) => i128::from(units),
                    Number::Largest => i128::greatest(38),
                    Number::Smallest => i128::greatest(38).negated(),
                }))
                .with_data_type(data_type)
                .into()
            }
            Self::Decimal256 => {
                Decimal256Array::from_iter_values(numbers.map(|number| match number {
                    Number::Units(units) => i256::from(units),
                    Number::Largest => i256::greatest(76),
                    Number::Smallest => i256::greatest(76).negated(),
                }))
                .with_data_type(data_type)
                .into()
            }
        }
    }

    /// The operands of every program: two amounts, the first below zero in half of the rows, and a
    /// rate. A failing row holds the largest amount, and `failing_right` beside it.
    fn operands(self, failures: FailureDensity, failing_right: Number) -> TypedBatch {
        let rows = 0..NUMERIC_KERNEL_ROWS;
        let left = rows.clone().map(|row| {
            if failures.fails(row) {
                Number::Largest
            } else {
                Number::Units(benchmark_row_i64(row) * 37 - 18_901)
            }
        });
        let right = rows.clone().map(|row| {
            if failures.fails(row) {
                failing_right
            } else {
                Number::Units(benchmark_row_i64(row % 1_013) + 101)
            }
        });
        let rate = rows.map(|row| Number::Units(benchmark_row_i64(row % 997) + 825));
        TypedBatch::try_new(
            self.operand_schema(),
            vec![
                self.column(AMOUNT_SCALE, left),
                self.column(AMOUNT_SCALE, right),
                self.column(RATE_SCALE, rate),
            ],
        )
        .assured("every column has the type of its field")
    }

    fn operand_schema(self) -> StdArc<Schema> {
        StdArc::new(Schema::new(vec![
            Field::new("left", self.data_type(AMOUNT_SCALE), true),
            Field::new("right", self.data_type(AMOUNT_SCALE), true),
            Field::new("rate", self.data_type(RATE_SCALE), true),
        ]))
    }
}

/// A program of one expression over the operands.
struct ExpressionCase {
    name: &'static str,
    expression: &'static str,
    /// The type of the expression over operands of a type.
    result: fn(NumberType) -> DataType,
    /// What a failing row holds beside the largest amount.
    failing_right: Number,
    types: &'static [NumberType],
}

impl ExpressionCase {
    fn bench(
        &self,
        runtime: &BenchmarkRuntime,
        group: &mut criterion::BenchmarkGroup<'_, criterion::measurement::WallTime>,
        number_type: NumberType,
        failures: FailureDensity,
    ) {
        let program = compile_numeric_program(
            &format!("SET result = {}", self.expression),
            number_type.operand_schema(),
            &[("result", (self.result)(number_type))],
        );
        let batch = number_type.operands(failures, self.failing_right);
        let executed = runtime
            .execute(&program, &batch)
            .assured("a row that cannot be calculated fails alone");
        let failed_rows = (0..NUMERIC_KERNEL_ROWS)
            .filter(|row| failures.fails(*row))
            .count();
        assert_eq!(
            executed.errors().iter().map(<[_]>::len).sum::<usize>(),
            failed_rows,
            "every failing row of {} fails",
            self.name
        );
        group.bench_with_input(
            BenchmarkId::new(
                format!("{}_{}", self.name, number_type.label()),
                failures.label(),
            ),
            &batch,
            |bencher, batch| {
                bencher.iter(|| runtime.execute(black_box(&program), black_box(batch)));
            },
        );
    }
}

fn amount(number_type: NumberType) -> DataType {
    number_type.data_type(AMOUNT_SCALE)
}

fn boolean(_number_type: NumberType) -> DataType {
    DataType::Boolean
}

fn float(_number_type: NumberType) -> DataType {
    DataType::Float64
}

/// Every operator, over rows that all succeed for each type and, for the decimals, over rows of
/// which some or half fail. The failing rows of the integer and the float are measured among the
/// numeric kernels.
fn operator_benches(criterion: &mut Criterion) {
    let runtime = benchmark_runtime();
    let mut group = criterion.benchmark_group("decimal_operators");
    group.throughput(Throughput::Elements(NUMERIC_KERNEL_ROWS.arch_into()));
    let cases = [
        ExpressionCase {
            name: "add",
            expression: "input.left + input.right",
            result: amount,
            failing_right: Number::Largest,
            types: &NumberType::ALL,
        },
        ExpressionCase {
            name: "subtract",
            expression: "input.left - input.right",
            result: amount,
            failing_right: Number::Smallest,
            types: &NumberType::ALL,
        },
        ExpressionCase {
            name: "multiply",
            expression: "input.left * input.right",
            result: |number_type| number_type.data_type(2 * AMOUNT_SCALE),
            failing_right: Number::Largest,
            types: &NumberType::ALL,
        },
        ExpressionCase {
            name: "divide",
            expression: "input.left / input.right",
            result: |number_type| number_type.data_type(AMOUNT_SCALE + 4),
            failing_right: Number::Units(0),
            types: &NumberType::ALL,
        },
        ExpressionCase {
            name: "remainder",
            expression: "input.left % input.right",
            result: amount,
            failing_right: Number::Units(0),
            types: &NumberType::ALL,
        },
    ];
    for case in &cases {
        for number_type in case.types {
            case.bench(&runtime, &mut group, *number_type, FailureDensity::None);
        }
        for number_type in NumberType::DECIMALS {
            case.bench(&runtime, &mut group, number_type, FailureDensity::Sparse);
            case.bench(&runtime, &mut group, number_type, FailureDensity::Dense);
        }
    }
    group.finish();
}

/// What an expression costs beyond an operator over two columns of one type: operands of different
/// scales, a constant operand, comparisons, a function of floating point, and a total of an amount
/// at a rate rounded to the digits of an amount.
fn expression_benches(criterion: &mut Criterion) {
    const FLOATS_AND_DECIMALS: [NumberType; 3] = [
        NumberType::F64,
        NumberType::Decimal128,
        NumberType::Decimal256,
    ];
    let runtime = benchmark_runtime();
    let mut group = criterion.benchmark_group("decimal_expressions");
    group.throughput(Throughput::Elements(NUMERIC_KERNEL_ROWS.arch_into()));
    let cases = [
        ExpressionCase {
            name: "add_another_scale",
            expression: "input.left + input.rate",
            result: |number_type| number_type.data_type(RATE_SCALE),
            failing_right: Number::Units(0),
            types: &NumberType::DECIMALS,
        },
        ExpressionCase {
            name: "divide_by_constant",
            expression: "input.left / PARSE::<DECIMAL<4, 2>>('12.00')",
            result: |number_type| number_type.data_type(AMOUNT_SCALE + 4),
            failing_right: Number::Units(0),
            types: &NumberType::DECIMALS,
        },
        ExpressionCase {
            name: "multiply_by_constant",
            expression: "input.left * PARSE::<DECIMAL<5, 4>>('0.0825')",
            result: |number_type| number_type.data_type(AMOUNT_SCALE + RATE_SCALE),
            failing_right: Number::Units(0),
            types: &NumberType::DECIMALS,
        },
        ExpressionCase {
            name: "less_than",
            expression: "input.left < input.right",
            result: boolean,
            failing_right: Number::Units(0),
            types: &NumberType::ALL,
        },
        ExpressionCase {
            name: "less_than_another_scale",
            expression: "input.left < input.rate",
            result: boolean,
            failing_right: Number::Units(0),
            types: &NumberType::DECIMALS,
        },
        ExpressionCase {
            name: "square_root",
            expression: "sqrt(input.right)",
            result: float,
            failing_right: Number::Units(0),
            types: &NumberType::ALL,
        },
        ExpressionCase {
            name: "tax",
            expression: "round(input.left * input.rate, 2)",
            result: |number_type| number_type.data_type(AMOUNT_SCALE + RATE_SCALE),
            failing_right: Number::Units(0),
            types: &FLOATS_AND_DECIMALS,
        },
    ];
    for case in &cases {
        for number_type in case.types {
            case.bench(&runtime, &mut group, *number_type, FailureDensity::None);
        }
    }
    group.finish();
}

/// Every function that keeps the type of its argument. The functions that round to a whole number
/// return an integer unchanged, so the integer is measured where it is rounded to tens.
fn function_benches(criterion: &mut Criterion) {
    const FLOATS_AND_DECIMALS: [NumberType; 3] = [
        NumberType::F64,
        NumberType::Decimal128,
        NumberType::Decimal256,
    ];
    const INTEGER: [NumberType; 1] = [NumberType::I64];
    let runtime = benchmark_runtime();
    let mut group = criterion.benchmark_group("decimal_functions");
    group.throughput(Throughput::Elements(NUMERIC_KERNEL_ROWS.arch_into()));
    let same_type = |name, expression, types| ExpressionCase {
        name,
        expression,
        result: amount,
        failing_right: Number::Units(0),
        types,
    };
    let cases = [
        same_type("negate", "-input.left", &NumberType::ALL),
        same_type("abs", "abs(input.left)", &NumberType::ALL),
        same_type("sign", "sign(input.left)", &NumberType::ALL),
        same_type("ceil", "ceil(input.left)", &FLOATS_AND_DECIMALS),
        same_type("floor", "floor(input.left)", &FLOATS_AND_DECIMALS),
        same_type("trunc", "trunc(input.left)", &FLOATS_AND_DECIMALS),
        same_type("round", "round(input.left)", &FLOATS_AND_DECIMALS),
        same_type(
            "round_to_digits",
            "round(input.left, 1)",
            &FLOATS_AND_DECIMALS,
        ),
        same_type("round_to_digits", "round(input.left, -1)", &INTEGER),
        same_type(
            "round_half_even",
            "round_half_even(input.left)",
            &FLOATS_AND_DECIMALS,
        ),
        same_type(
            "round_half_even_to_digits",
            "round_half_even(input.left, 1)",
            &FLOATS_AND_DECIMALS,
        ),
        same_type(
            "round_half_even_to_digits",
            "round_half_even(input.left, -1)",
            &INTEGER,
        ),
    ];
    for case in &cases {
        for number_type in case.types {
            case.bench(&runtime, &mut group, *number_type, FailureDensity::None);
        }
    }
    // The largest amount rounds up to one with a digit too many.
    let overflowing = same_type("round", "round(input.left)", &NumberType::DECIMALS);
    for number_type in overflowing.types {
        for failures in [FailureDensity::Sparse, FailureDensity::Dense] {
            overflowing.bench(&runtime, &mut group, *number_type, failures);
        }
    }
    group.finish();
}

pub(super) fn benches(criterion: &mut Criterion) {
    operator_benches(criterion);
    expression_benches(criterion);
    function_benches(criterion);
}
