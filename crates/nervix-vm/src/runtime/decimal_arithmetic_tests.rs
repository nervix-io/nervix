//! Execution tests for calculation with `DECIMAL` values.
//!
//! Layer: test harness.
//!
//! - **Owns.** The type of the result, and the value, the null or the error of every row, that the
//!   operators and functions of a decimal compute from Plexus source, held to references over big
//!   integers for columns and constants of any digits, and the functions computed in floating point
//!   held to the same function of the closest `F64`.
//! - **Depends on.** The Plexus parser, the VM frontend, compiler and runtime entry points, and big
//!   integers.
//! - **Must not know.** Which integer a kernel calculates in, how it rounds, or how it walks its
//!   Arrow buffers.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{cmp::Ordering, iter};

use arrow_array::{Array as _, Decimal128Array, Decimal256Array, Int64Array};
use arrow_schema::{DataType, Field, Schema};
use bigdecimal::{
    num_bigint::{BigInt, Sign},
    num_traits::{Signed as _, Zero as _},
};
use nervix_models::{DecimalType, DecimalWidth, i256};
use nervix_primitives::sync::StdArc;

use crate::{
    TypedArray, TypedBatch,
    error::ErrorCode,
    program::Span,
    runtime::{
        decimal_tests::{column, compile},
        execute_program_sync,
    },
};

fn decimal(precision: u64, scale: u64) -> DecimalType {
    DecimalType::new(precision, scale).expect("the digits of a test are within the bounds")
}

fn ten_to(exponent: u32) -> BigInt {
    BigInt::from(10_u8).pow(exponent)
}

/// The text of the number whose digits without the point are `unscaled`, `scale` of them after it.
fn written(unscaled: &BigInt, scale: u8) -> String {
    let sign = if unscaled.is_negative() { "-" } else { "" };
    let magnitude = unscaled.abs().to_string();
    let scale = usize::from(scale);
    if scale == 0 {
        return format!("{sign}{magnitude}");
    }
    let padded = format!("{magnitude:0>width$}", width = scale + 1);
    let (whole, fraction) = padded.split_at(padded.len() - scale);
    format!("{sign}{whole}.{fraction}")
}

/// The digits without the point of the number `text` writes with `scale` digits after the point.
fn unscaled(text: &str, scale: u8) -> BigInt {
    let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
    assert!(
        fraction.len() <= usize::from(scale),
        "{text} has more digits"
    );
    format!("{whole}{fraction:0<width$}", width = usize::from(scale))
        .parse()
        .expect("a number is written with digits")
}

/// The constant expression that gives `value`, or a typed null.
fn constant(value: Option<&BigInt>, decimal: DecimalType) -> String {
    match value {
        Some(value) => format!("PARSE::<{decimal}>('{}')", written(value, decimal.scale())),
        None => format!("TRY_PARSE::<{decimal}>('nothing')"),
    }
}

/// A column of `values`, cut out of a longer one, so that a kernel which forgets the offset of a
/// slice reads the null ahead of it.
fn decimal_column(decimal: DecimalType, values: &[Option<BigInt>]) -> TypedArray {
    let data_type = decimal.arrow_data_type();
    let cells = iter::once(None).chain(values.iter().map(Option::as_ref));
    match decimal.width() {
        DecimalWidth::Bits128 => {
            let cells = cells.map(|cell| {
                cell.map(|value| i128::try_from(value).expect("38 digits fit 128 bits"))
            });
            Decimal128Array::from_iter(cells)
                .with_data_type(data_type)
                .slice(1, values.len())
                .into()
        }
        DecimalWidth::Bits256 => {
            let cells = cells.map(|cell| {
                cell.map(|value| {
                    value
                        .to_string()
                        .parse::<i256>()
                        .expect("76 digits fit 256 bits")
                })
            });
            Decimal256Array::from_iter(cells)
                .with_data_type(data_type)
                .slice(1, values.len())
                .into()
        }
    }
}

fn i64_column(values: &[Option<i64>]) -> TypedArray {
    let cells = iter::once(None).chain(values.iter().copied());
    TypedArray::Int64(Int64Array::from_iter(cells).slice(1, values.len()))
}

/// What one expression gives one row.
#[derive(Debug, Clone, PartialEq)]
enum Outcome {
    /// The digits of a decimal without the point.
    Decimal(BigInt),
    /// The bits of an `F64`.
    Float(u64),
    Null,
    Failure {
        code: ErrorCode,
        message: String,
    },
}

impl Outcome {
    fn overflow(operation: &str) -> Self {
        Self::Failure {
            code: ErrorCode::Overflow,
            message: format!("decimal {operation} overflowed"),
        }
    }

    fn zero_divisor(operation: &str) -> Self {
        Self::Failure {
            code: ErrorCode::DivisionByZero,
            message: format!("decimal {operation} by zero"),
        }
    }

    /// `value` where `precision` digits hold it, and the overflow of `operation` where they do not.
    fn within(value: BigInt, precision: u8, operation: &str) -> Self {
        if value.abs() < ten_to(u32::from(precision)) {
            Self::Decimal(value)
        } else {
            Self::overflow(operation)
        }
    }

    fn of_cell(column: &TypedArray, row: usize) -> Self {
        match column {
            TypedArray::Decimal128(values) if values.is_valid(row) => {
                Self::Decimal(BigInt::from(values.value(row)))
            }
            TypedArray::Decimal256(values) if values.is_valid(row) => Self::Decimal(
                BigInt::from_signed_bytes_le(&values.value(row).to_le_bytes()),
            ),
            TypedArray::Float64(values) if values.is_valid(row) => {
                Self::Float(values.value(row).to_bits())
            }
            TypedArray::Decimal128(_) | TypedArray::Decimal256(_) | TypedArray::Float64(_) => {
                Self::Null
            }
            other => panic!("a decimal calculation produced {:?}", other.data_type()),
        }
    }
}

/// One expression of a program, the type its result is stored in, and the span its errors carry.
struct Assignment {
    expression: String,
    name: String,
    output: DataType,
    /// The place of the assignment in its route, counted from one, by which the frontend names an
    /// operation.
    span: Span,
}

/// A program that assigns each of its expressions to an output of its own.
#[derive(Default)]
struct Assignments {
    source: String,
    written: Vec<Assignment>,
}

impl Assignments {
    /// Adds `expression`, whose result has exactly the type `output`, and returns its position.
    fn assign(&mut self, expression: String, output: DataType) -> usize {
        let position = self.written.len();
        let name = format!("result_{position}");
        let separator = if position == 0 { "SET" } else { "," };
        self.source
            .push_str(&format!("{separator} {name} = {expression}"));
        self.written.push(Assignment {
            expression,
            name,
            output,
            span: Span {
                start: position + 1,
                end: position + 2,
            },
        });
        position
    }

    /// What every expression gives every row of `input`, by the expression's position.
    ///
    /// The compiler accepts an assignment only where the type of its expression is exactly the
    /// declared one, so compiling the program checks the type of every result too.
    fn run(&self, input: &TypedBatch) -> Vec<Vec<Outcome>> {
        let outputs = self
            .written
            .iter()
            .map(|assignment| Field::new(&assignment.name, assignment.output.clone(), true))
            .collect();
        let compiled = match compile(&self.source, input.schema(), outputs) {
            Ok(compiled) => compiled,
            Err(message) => panic!("{}: {message}", self.source),
        };
        let output = execute_program_sync(&compiled, input)
            .expect("a row that cannot be calculated fails alone");
        let outcomes = self
            .written
            .iter()
            .map(|assignment| self.outcomes(assignment, &output))
            .collect::<Vec<_>>();
        // Every error belongs to one of the expressions.
        let failures = outcomes
            .iter()
            .flatten()
            .filter(|outcome| matches!(outcome, Outcome::Failure { .. }))
            .count();
        let errors = output.errors().iter().map(<[_]>::len).sum::<usize>();
        assert_eq!(failures, errors, "{}", self.source);
        outcomes
    }

    fn outcomes(&self, assignment: &Assignment, output: &TypedBatch) -> Vec<Outcome> {
        let column = column(output, &assignment.name);
        assert_eq!(
            column.data_type(),
            assignment.output,
            "{}",
            assignment.expression
        );
        let mut outcomes = Vec::with_capacity(output.row_count());
        for row in 0..output.row_count() {
            let cell = Outcome::of_cell(column, row);
            let mut errors = output
                .errors()
                .row(row)
                .iter()
                .filter(|error| assignment.span.contains(error.span));
            let Some(error) = errors.next() else {
                outcomes.push(cell);
                continue;
            };
            assert!(errors.next().is_none(), "one expression fails a row once");
            assert_eq!(cell, Outcome::Null, "a failed row holds no value");
            outcomes.push(Outcome::Failure {
                code: error.code(),
                message: error.reason.to_string(),
            });
        }
        outcomes
    }
}

/// The digits of a type, drawn from any bytes: the most that 128 bits and 256 bits hold as often as
/// any others, since a result stops growing there.
#[derive(Debug, Clone, Copy, bolero::TypeGenerator)]
struct DigitsCase {
    shape: u8,
    precision: u8,
    scale: u8,
}

impl DigitsCase {
    fn decimal(self) -> DecimalType {
        let precision = match self.shape % 4 {
            0 => 38,
            1 => 76,
            _ => self.precision % 76 + 1,
        };
        decimal(
            u64::from(precision),
            u64::from(self.scale % (precision + 1)),
        )
    }
}

/// A value drawn from any bytes: a null, the largest and the smallest its digits hold, zero, one
/// unit either side of it, a power of ten, a value of few digits, and any other.
#[derive(Debug, Clone, Copy, bolero::TypeGenerator)]
struct ValueCase {
    shape: u8,
    digits: u8,
    negative: bool,
    low: u128,
    high: u128,
}

impl ValueCase {
    fn magnitude(self) -> BigInt {
        (BigInt::from(self.high) << 128_u32) + BigInt::from(self.low)
    }

    fn unscaled(self, decimal: DecimalType) -> Option<BigInt> {
        let precision = u32::from(decimal.precision());
        let below_precision = u32::from(self.digits) % precision;
        let magnitude = match self.shape % 9 {
            0 => return None,
            1 => ten_to(precision) - 1,
            2 => BigInt::zero(),
            3 => BigInt::from(1),
            4 => ten_to(below_precision),
            // Few digits, so a product, a quotient or a sum at the limit fits as often as not.
            5 | 6 => self.magnitude() % ten_to(below_precision + 1),
            _ => self.magnitude() % ten_to(precision),
        };
        Some(if self.negative { -magnitude } else { magnitude })
    }
}

/// The operators between two decimals.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Operator {
    Add,
    Subtract,
    Multiply,
    Divide,
    Remainder,
}

impl Operator {
    const ALL: [Self; 5] = [
        Self::Add,
        Self::Subtract,
        Self::Multiply,
        Self::Divide,
        Self::Remainder,
    ];

    const fn symbol(self) -> &'static str {
        match self {
            Self::Add => "+",
            Self::Subtract => "-",
            Self::Multiply => "*",
            Self::Divide => "/",
            Self::Remainder => "%",
        }
    }

    /// The type of the result by the documented table, or how many digits after the point a product
    /// would need where no decimal of these operands has them.
    fn output(self, left: DecimalType, right: DecimalType) -> Result<DecimalType, u64> {
        let (left_precision, left_scale) = (left.precision(), u64::from(left.scale()));
        let (right_precision, right_scale) = (right.precision(), u64::from(right.scale()));
        let limit = if left_precision <= 38 && right_precision <= 38 {
            38
        } else {
            76
        };
        let left_precision = u64::from(left_precision);
        let right_precision = u64::from(right_precision);
        let left_whole = left_precision - left_scale;
        let right_whole = right_precision - right_scale;
        let common_scale = left_scale.max(right_scale);
        let (precision, scale) = match self {
            Self::Add | Self::Subtract => {
                (common_scale + left_whole.max(right_whole) + 1, common_scale)
            }
            Self::Multiply => {
                let scale = left_scale + right_scale;
                if scale > limit {
                    return Err(scale);
                }
                (left_precision + right_precision + 1, scale)
            }
            Self::Divide => (
                left_precision + right_scale + 4,
                (left_scale + 4).min(limit),
            ),
            Self::Remainder => (common_scale + left_whole.min(right_whole), common_scale),
        };
        Ok(decimal(precision.min(limit), scale))
    }

    /// The outcome of the operator for one row, worked out as fractions of big integers.
    fn reference(
        self,
        left: Option<&BigInt>,
        left_type: DecimalType,
        right: Option<&BigInt>,
        right_type: DecimalType,
        output: DecimalType,
    ) -> Outcome {
        let (Some(left), Some(right)) = (left, right) else {
            return Outcome::Null;
        };
        // Both operands and the result count units of the smallest place any of them has.
        let left_scale = u32::from(left_type.scale());
        let right_scale = u32::from(right_type.scale());
        let scale = u32::from(output.scale());
        let precision = output.precision();
        match self {
            Self::Add | Self::Subtract => {
                let left = left * ten_to(scale - left_scale);
                let right = right * ten_to(scale - right_scale);
                if self == Self::Add {
                    Outcome::within(left + right, precision, "addition")
                } else {
                    Outcome::within(left - right, precision, "subtraction")
                }
            }
            Self::Multiply => Outcome::within(left * right, precision, "multiplication"),
            Self::Divide => {
                if right.is_zero() {
                    return Outcome::zero_divisor("division");
                }
                let numerator = left * ten_to(right_scale + scale);
                let denominator = right * ten_to(left_scale);
                Outcome::within(numerator / denominator, precision, "division")
            }
            Self::Remainder => {
                if right.is_zero() {
                    return Outcome::zero_divisor("remainder");
                }
                let left = left * ten_to(scale - left_scale);
                let right = right * ten_to(scale - right_scale);
                Outcome::within(left % right, precision, "remainder")
            }
        }
    }
}

/// How many values each side of an operator is given. Every pair of them is a row, so a batch is
/// longer than one 64-bit word of its bitmaps.
const SIDE_VALUES: usize = 9;

#[derive(Debug, bolero::TypeGenerator)]
struct OperatorCase {
    left_digits: DigitsCase,
    right_digits: DigitsCase,
    left: [ValueCase; SIDE_VALUES],
    right: [ValueCase; SIDE_VALUES],
    /// The row that is also calculated in a batch of its own.
    alone: u8,
}

/// The batch of a left and a right decimal column.
fn operand_batch(
    left_type: DecimalType,
    left: &[Option<BigInt>],
    right_type: DecimalType,
    right: &[Option<BigInt>],
) -> TypedBatch {
    let schema = StdArc::new(Schema::new(vec![
        Field::new("left", left_type.arrow_data_type(), true),
        Field::new("right", right_type.arrow_data_type(), true),
    ]));
    TypedBatch::try_new(
        schema,
        vec![
            decimal_column(left_type, left),
            decimal_column(right_type, right),
        ],
    )
    .expect("the two decimal columns share a length")
}

/// The refusal of a product no decimal holds, which the compiler gives when the program is created.
fn assert_product_is_refused(left: DecimalType, right: DecimalType, scale: u64) {
    let input = operand_batch(left, &[], right, &[]);
    let limit = if left.precision() <= 38 && right.precision() <= 38 {
        38
    } else {
        76
    };
    let message = compile(
        "SET result = input.left * input.right",
        input.schema(),
        vec![Field::new("result", left.arrow_data_type(), true)],
    )
    .expect_err("no decimal has the digits of the product");
    let expected = format!(
        "the product has {scale} digits after the point, and a result of these operands holds at \
         most {limit}"
    );
    assert!(message.contains(&expected), "{left} * {right}: {message}");
}

#[test]
fn bolero_decimal_operators_match_a_big_integer_reference() {
    /// Where the values of an operand come from.
    #[derive(Clone, Copy)]
    enum Side {
        Column,
        Constant,
    }

    const SHAPES: [(Side, Side); 4] = [
        (Side::Column, Side::Column),
        (Side::Constant, Side::Column),
        (Side::Column, Side::Constant),
        (Side::Constant, Side::Constant),
    ];

    bolero::check!()
        .with_iterations(128)
        .with_max_len(1024)
        .with_type::<OperatorCase>()
        .for_each(|case| {
            let left_type = case.left_digits.decimal();
            let right_type = case.right_digits.decimal();
            let mut left = Vec::with_capacity(SIDE_VALUES * SIDE_VALUES);
            let mut right = Vec::with_capacity(SIDE_VALUES * SIDE_VALUES);
            for left_case in case.left {
                for right_case in case.right {
                    left.push(left_case.unscaled(left_type));
                    right.push(right_case.unscaled(right_type));
                }
            }
            let shared_left = left[0].clone();
            let shared_right = right[0].clone();

            let mut assignments = Assignments::default();
            let mut expected = Vec::new();
            for operator in Operator::ALL {
                let output = match operator.output(left_type, right_type) {
                    Ok(output) => output,
                    Err(scale) => {
                        assert_product_is_refused(left_type, right_type, scale);
                        continue;
                    }
                };
                for (left_side, right_side) in SHAPES {
                    let left_text = match left_side {
                        Side::Column => "input.left".to_string(),
                        Side::Constant => constant(shared_left.as_ref(), left_type),
                    };
                    let right_text = match right_side {
                        Side::Column => "input.right".to_string(),
                        Side::Constant => constant(shared_right.as_ref(), right_type),
                    };
                    assignments.assign(
                        format!("{left_text} {} {right_text}", operator.symbol()),
                        output.arrow_data_type(),
                    );
                    let outcomes = left
                        .iter()
                        .zip(&right)
                        .map(|(left, right)| {
                            let left = match left_side {
                                Side::Column => left.as_ref(),
                                Side::Constant => shared_left.as_ref(),
                            };
                            let right = match right_side {
                                Side::Column => right.as_ref(),
                                Side::Constant => shared_right.as_ref(),
                            };
                            operator.reference(left, left_type, right, right_type, output)
                        })
                        .collect::<Vec<_>>();
                    expected.push(outcomes);
                }
            }

            let observed = assignments.run(&operand_batch(left_type, &left, right_type, &right));
            let alone = usize::from(case.alone) % left.len();
            let row = alone..alone + 1;
            let observed_alone = assignments.run(&operand_batch(
                left_type,
                &left[row.clone()],
                right_type,
                &right[row],
            ));
            for (position, expected) in expected.iter().enumerate() {
                let expression = &assignments.written[position].expression;
                for row in 0..left.len() {
                    assert_eq!(
                        observed[position][row], expected[row],
                        "{expression} for {:?} of {left_type} and {:?} of {right_type}",
                        left[row], right[row]
                    );
                }
                assert_eq!(
                    observed_alone[position],
                    [expected[alone].clone()],
                    "{expression} for {:?} of {left_type} and {:?} of {right_type}, alone",
                    left[alone],
                    right[alone]
                );
            }
        });
}

/// Where a value between two multiples goes.
#[derive(Debug, Clone, Copy)]
enum Rule {
    Up,
    Down,
    TowardZero,
    HalfAwayFromZero,
    HalfToEven,
}

/// `value` rounded to a multiple of ten to the power `places`, worked out from the multiple toward
/// zero and what is left of the value beyond it.
fn reference_rounding(value: &BigInt, places: i64, rule: Rule) -> BigInt {
    if places <= 0 {
        return value.clone();
    }
    // Ten to the 200th is far beyond twice any value, as every higher power is.
    let unit = ten_to(u32::try_from(places.min(200)).expect("the power is at most the 200th"));
    let toward_zero = value / &unit;
    let left_over = value - &toward_zero * &unit;
    let doubled: BigInt = left_over.abs() * 2;
    let away = if value.is_negative() { -1 } else { 1 };
    let goes_away = match rule {
        Rule::Up => left_over.sign() == Sign::Plus,
        Rule::Down => left_over.sign() == Sign::Minus,
        Rule::TowardZero => false,
        Rule::HalfAwayFromZero => doubled >= unit,
        Rule::HalfToEven => match doubled.cmp(&unit) {
            Ordering::Less => false,
            Ordering::Equal => toward_zero.bit(0),
            Ordering::Greater => true,
        },
    };
    if goes_away {
        (toward_zero + away) * unit
    } else {
        toward_zero * unit
    }
}

/// How many digits after the point the functions that take a count are given: near the digits of the
/// value as often as anywhere, and beyond every power of ten.
#[derive(Debug, Clone, Copy, bolero::TypeGenerator)]
struct CountCase {
    shape: u8,
    count: i8,
}

impl CountCase {
    fn count(self) -> i64 {
        match self.shape % 8 {
            0 => -i64::MAX,
            1 => i64::MAX,
            2 => i64::from(self.count),
            _ => i64::from(self.count % 8),
        }
    }
}

/// How many rows a function is given values and counts for, which a batch repeats.
const FUNCTION_VALUES: usize = 12;

/// The rows of a function's batch, longer than one 64-bit word of its bitmaps.
const FUNCTION_ROWS: usize = 6 * FUNCTION_VALUES;

#[derive(Debug, Clone, Copy, bolero::TypeGenerator)]
struct FunctionRow {
    value: ValueCase,
    count: CountCase,
    null_count: bool,
    /// Whether the value is moved exactly halfway between two multiples, and of which count: that
    /// of its own row, the one every row shares, or none after the point.
    halfway: u8,
}

#[derive(Debug, bolero::TypeGenerator)]
struct FunctionCase {
    digits: DigitsCase,
    rows: [FunctionRow; FUNCTION_VALUES],
    shared_count: CountCase,
    /// The row that is also calculated in a batch of its own.
    alone: u8,
}

impl FunctionCase {
    /// The value of `row`, exactly halfway between two multiples of the power of ten its rounding
    /// keeps where the row asks for it and its digits hold such a value.
    fn value(&self, row: &FunctionRow, decimal: DecimalType) -> Option<BigInt> {
        let drawn = row.value.unscaled(decimal)?;
        let count = match row.halfway % 5 {
            0 => row.count.count(),
            1 => self.shared_count.count(),
            2 => 0,
            _ => return Some(drawn),
        };
        let places = i64::from(decimal.scale()).saturating_sub(count);
        let precision = i64::from(decimal.precision());
        if !(1..=precision).contains(&places) {
            return Some(drawn);
        }
        let below = u32::try_from(places - 1).expect("the place is within the digits");
        let half = ten_to(below) * 5;
        let multiple = reference_rounding(&drawn, places, Rule::TowardZero);
        Some(if drawn.is_negative() {
            multiple - half
        } else {
            multiple + half
        })
    }
}

/// The batch of a decimal column and a column of counts.
fn function_batch(
    decimal: DecimalType,
    values: &[Option<BigInt>],
    counts: &[Option<i64>],
) -> TypedBatch {
    let schema = StdArc::new(Schema::new(vec![
        Field::new("value", decimal.arrow_data_type(), true),
        Field::new("count", DataType::Int64, true),
    ]));
    TypedBatch::try_new(
        schema,
        vec![decimal_column(decimal, values), i64_column(counts)],
    )
    .expect("the decimal and the count column share a length")
}

/// A function of one decimal that keeps its type, and the count of digits it is given.
#[derive(Debug, Clone, Copy)]
enum Function {
    Negate,
    Abs,
    Sign,
    Round {
        name: &'static str,
        rule: Rule,
        count: Count,
    },
}

#[derive(Debug, Clone, Copy)]
enum Count {
    /// The function takes none and rounds to a whole number.
    Whole,
    /// Every row shares the count written in the source.
    Shared(i64),
    /// The count column holds one for each row.
    PerRow,
}

impl Function {
    /// Every function, with the counts it is written with.
    fn all(shared: i64) -> Vec<Self> {
        let mut functions = vec![Self::Negate, Self::Abs, Self::Sign];
        for (name, rule) in [
            ("ceil", Rule::Up),
            ("floor", Rule::Down),
            ("trunc", Rule::TowardZero),
        ] {
            let count = Count::Whole;
            functions.push(Self::Round { name, rule, count });
        }
        for (name, rule) in [
            ("round", Rule::HalfAwayFromZero),
            ("round_half_even", Rule::HalfToEven),
        ] {
            for count in [Count::Whole, Count::Shared(shared), Count::PerRow] {
                functions.push(Self::Round { name, rule, count });
            }
        }
        functions
    }

    fn expression(self, value: &str) -> String {
        match self {
            Self::Negate => format!("-{value}"),
            Self::Abs => format!("abs({value})"),
            Self::Sign => format!("sign({value})"),
            Self::Round { name, count, .. } => match count {
                Count::Whole => format!("{name}({value})"),
                Count::Shared(count) => format!("{name}({value}, {count})"),
                Count::PerRow => format!("{name}({value}, input.count)"),
            },
        }
    }

    fn reference(
        self,
        value: Option<&BigInt>,
        row_count: Option<i64>,
        decimal: DecimalType,
    ) -> Outcome {
        let precision = decimal.precision();
        let scale = decimal.scale();
        let Some(value) = value else {
            return Outcome::Null;
        };
        match self {
            Self::Negate => Outcome::Decimal(-value),
            Self::Abs => Outcome::Decimal(value.abs()),
            Self::Sign => {
                let one = ten_to(u32::from(scale));
                let sign = match value.sign() {
                    Sign::Minus => -one,
                    Sign::NoSign => BigInt::zero(),
                    Sign::Plus => one,
                };
                Outcome::within(sign, precision, "sign")
            }
            Self::Round { name, rule, count } => {
                let count = match count {
                    Count::Whole => 0,
                    Count::Shared(count) => count,
                    Count::PerRow => {
                        let Some(count) = row_count else {
                            return Outcome::Null;
                        };
                        count
                    }
                };
                let places = i64::from(scale).saturating_sub(count);
                Outcome::within(reference_rounding(value, places, rule), precision, name)
            }
        }
    }
}

#[test]
fn bolero_decimal_functions_match_a_big_integer_reference() {
    bolero::check!()
        .with_iterations(128)
        .with_max_len(1024)
        .with_type::<FunctionCase>()
        .for_each(|case| {
            let decimal = case.digits.decimal();
            let mut values = Vec::with_capacity(FUNCTION_ROWS);
            let mut counts = Vec::with_capacity(FUNCTION_ROWS);
            for row in case.rows.iter().cycle().take(FUNCTION_ROWS) {
                values.push(case.value(row, decimal));
                counts.push((!row.null_count).then(|| row.count.count()));
            }
            let shared_value = values[0].clone();

            let mut assignments = Assignments::default();
            let mut expected = Vec::new();
            for function in Function::all(case.shared_count.count()) {
                let of_column = function.expression("input.value");
                assignments.assign(of_column, decimal.arrow_data_type());
                let outcomes = values
                    .iter()
                    .zip(&counts)
                    .map(|(value, count)| function.reference(value.as_ref(), *count, decimal))
                    .collect::<Vec<_>>();
                expected.push(outcomes);

                let of_constant = function.expression(&constant(shared_value.as_ref(), decimal));
                assignments.assign(of_constant, decimal.arrow_data_type());
                let outcomes = counts
                    .iter()
                    .map(|count| function.reference(shared_value.as_ref(), *count, decimal))
                    .collect::<Vec<_>>();
                expected.push(outcomes);
            }

            let observed = assignments.run(&function_batch(decimal, &values, &counts));
            let alone = usize::from(case.alone) % values.len();
            let row = alone..alone + 1;
            let observed_alone =
                assignments.run(&function_batch(decimal, &values[row.clone()], &counts[row]));
            for (position, expected) in expected.iter().enumerate() {
                let expression = &assignments.written[position].expression;
                for row in 0..values.len() {
                    assert_eq!(
                        observed[position][row], expected[row],
                        "{expression} for {:?} of {decimal} and the count {:?}",
                        values[row], counts[row]
                    );
                }
                assert_eq!(
                    observed_alone[position],
                    [expected[alone].clone()],
                    "{expression} for {:?} of {decimal} and the count {:?}, alone",
                    values[alone],
                    counts[alone]
                );
            }
        });
}

/// The digits of a column of decimals written out as numbers, one for each row.
fn numbers(texts: &[&str], decimal: DecimalType) -> Vec<Option<BigInt>> {
    texts
        .iter()
        .map(|text| Some(unscaled(text, decimal.scale())))
        .collect()
}

/// What `expression` over `input.left` and `input.right` gives one row, as text: the number with the
/// digits of its type, or the message of its failure.
fn calculate(
    expression: &str,
    left: (&str, DecimalType),
    right: (&str, DecimalType),
    output: DecimalType,
) -> String {
    let mut assignments = Assignments::default();
    assignments.assign(expression.to_string(), output.arrow_data_type());
    let (left, left_type) = left;
    let (right, right_type) = right;
    let input = operand_batch(
        left_type,
        &numbers(&[left], left_type),
        right_type,
        &numbers(&[right], right_type),
    );
    match &assignments.run(&input)[0][0] {
        Outcome::Decimal(value) => written(value, output.scale()),
        Outcome::Failure { message, .. } => message.clone(),
        other => panic!("{expression} gave {other:?}"),
    }
}

#[test]
fn results_grow_to_hold_the_digits_of_both_operands() {
    let price = decimal(10, 2);
    let rate = decimal(5, 4);
    for (expression, left, right, output, expected) in [
        // Every digit of a sum, a difference and a product is kept.
        (
            "input.left * input.right",
            ("19.99", price),
            ("0.0825", rate),
            decimal(16, 6),
            "1.649175",
        ),
        (
            "input.left + input.right",
            ("19.99", price),
            ("0.0825", rate),
            decimal(13, 4),
            "20.0725",
        ),
        (
            "input.left - input.right",
            ("0.00", price),
            ("0.0825", rate),
            decimal(13, 4),
            "-0.0825",
        ),
        // A quotient has four digits more after the point than its dividend, and loses the rest.
        (
            "input.left / input.right",
            ("2.00", price),
            ("3.00", price),
            decimal(16, 6),
            "0.666666",
        ),
        (
            "input.left / input.right",
            ("-2.00", price),
            ("3.00", price),
            decimal(16, 6),
            "-0.666666",
        ),
        // A remainder has the sign of its dividend, whatever that of the divisor.
        (
            "input.left % input.right",
            ("-7.50", price),
            ("2.0000", rate),
            decimal(5, 4),
            "-1.5000",
        ),
        (
            "input.left % input.right",
            ("7.50", price),
            ("-2.0000", rate),
            decimal(5, 4),
            "1.5000",
        ),
        // One operand of more than 38 digits calculates in 256 bits.
        (
            "input.left + input.right",
            ("0.01", price),
            ("999999999999999999999999999999999999.9999", decimal(40, 4)),
            decimal(41, 4),
            "1000000000000000000000000000000000000.0099",
        ),
        // The result of a wide operand may fit 38 digits again.
        (
            "input.left % input.right",
            ("999999999999999999999999999999999999.9999", decimal(40, 4)),
            ("7.00", price),
            decimal(12, 4),
            "0.9999",
        ),
        (
            "CAST::<DECIMAL<10, 2>>(round(input.left * input.right, 2))",
            ("19.99", price),
            ("0.0825", rate),
            price,
            "1.65",
        ),
    ] {
        assert_eq!(
            calculate(expression, left, right, output),
            expected,
            "{expression} over {left:?} and {right:?}"
        );
    }
}

#[test]
fn a_result_beyond_its_digits_or_a_zero_divisor_fails_its_row_and_no_other() {
    let narrowest_limit = decimal(38, 0);
    let widest_limit = decimal(76, 0);
    let ones = "1";
    let nines = "9".repeat(38);
    let wide_nines = "9".repeat(76);
    for (limit, largest) in [(narrowest_limit, &nines), (widest_limit, &wide_nines)] {
        // A sum of two operands at the limit has no digit more, so only a carry out of it fails.
        for (expression, left, right, expected) in [
            (
                "input.left + input.right",
                largest.as_str(),
                ones,
                "decimal addition overflowed",
            ),
            (
                "input.left - input.right",
                ones,
                largest.as_str(),
                &format!("-{}8", &largest[1..]),
            ),
            (
                "input.left * input.right",
                largest.as_str(),
                "2",
                "decimal multiplication overflowed",
            ),
            (
                "input.left % input.right",
                largest.as_str(),
                "0",
                "decimal remainder by zero",
            ),
        ] {
            assert_eq!(
                calculate(expression, (left, limit), (right, limit), limit),
                expected,
                "{expression} for {left} and {right}"
            );
        }
    }

    let price = decimal(10, 2);
    let mut assignments = Assignments::default();
    let quotient = decimal(16, 6);
    assignments.assign(
        "input.left / input.right".to_string(),
        quotient.arrow_data_type(),
    );
    let input = operand_batch(
        price,
        &numbers(&["1.00", "2.00", "3.00", "4.00"], price),
        price,
        &numbers(&["4.00", "0.00", "2.00", "0.00"], price),
    );
    assert_eq!(
        assignments.run(&input)[0],
        [
            Outcome::Decimal(unscaled("0.250000", 6)),
            Outcome::zero_divisor("division"),
            Outcome::Decimal(unscaled("1.500000", 6)),
            Outcome::zero_divisor("division"),
        ]
    );
}

#[test]
fn rounding_functions_send_halves_of_either_sign_by_their_own_rule() {
    let value = decimal(5, 3);
    let unused = ("0", decimal(1, 0));
    for (expression, input, expected) in [
        ("round(input.left, 2)", "2.345", "2.350"),
        ("round(input.left, 2)", "2.335", "2.340"),
        ("round(input.left, 2)", "-2.345", "-2.350"),
        ("round_half_even(input.left, 2)", "2.345", "2.340"),
        ("round_half_even(input.left, 2)", "2.335", "2.340"),
        ("round_half_even(input.left, 2)", "-2.345", "-2.340"),
        ("round_half_even(input.left, 2)", "2.346", "2.350"),
        ("round(input.left)", "2.500", "3.000"),
        ("round(input.left)", "-2.500", "-3.000"),
        ("round_half_even(input.left)", "2.500", "2.000"),
        ("round_half_even(input.left)", "-3.500", "-4.000"),
        ("ceil(input.left)", "2.001", "3.000"),
        ("ceil(input.left)", "-2.999", "-2.000"),
        ("floor(input.left)", "2.999", "2.000"),
        ("floor(input.left)", "-2.001", "-3.000"),
        ("trunc(input.left)", "-2.999", "-2.000"),
        ("round(input.left, -1)", "45.000", "50.000"),
        ("round_half_even(input.left, -1)", "45.000", "40.000"),
        ("round_half_even(input.left, -2)", "50.000", "0.000"),
        ("round(input.left, 3)", "2.345", "2.345"),
        ("sign(input.left)", "-0.001", "-1.000"),
        ("abs(input.left)", "-99.999", "99.999"),
        ("-input.left", "-99.999", "99.999"),
        // The next whole number, ten or hundred has a digit more than the type.
        ("ceil(input.left)", "99.001", "decimal ceil overflowed"),
        ("floor(input.left)", "-99.001", "decimal floor overflowed"),
        ("round(input.left)", "99.500", "decimal round overflowed"),
        (
            "round(input.left, -2)",
            "50.000",
            "decimal round overflowed",
        ),
        (
            "round_half_even(input.left)",
            "99.500",
            "decimal round_half_even overflowed",
        ),
    ] {
        assert_eq!(
            calculate(expression, (input, value), unused, value),
            expected,
            "{expression} for {input}"
        );
    }

    // Every digit of DECIMAL<3, 3> comes after the point, so none is left for a one.
    let fraction = decimal(3, 3);
    for (input, expected) in [("0.001", "decimal sign overflowed"), ("0.000", "0.000")] {
        assert_eq!(
            calculate("sign(input.left)", (input, fraction), unused, fraction),
            expected
        );
    }
}

#[test]
fn a_count_of_digits_every_row_shares_and_that_is_null_gives_null_and_no_failure() {
    // One type of each storage width.
    for value in [decimal(10, 2), decimal(50, 2)] {
        let values = numbers(&["19.99", "-0.50"], value);
        let input = operand_batch(value, &values, value, &values);
        let mut assignments = Assignments::default();
        for function in ["round", "round_half_even"] {
            assignments.assign(
                format!("{function}(input.left, TRY_PARSE::<I64>('nothing'))"),
                value.arrow_data_type(),
            );
        }
        for outcomes in assignments.run(&input) {
            assert_eq!(outcomes, [Outcome::Null, Outcome::Null], "{value}");
        }
    }
}

#[test]
fn an_arm_no_row_selects_neither_divides_nor_fails() {
    let total = decimal(10, 2);
    let quantity = decimal(5, 0);
    let unit_price = decimal(14, 6);
    let zero = constant(Some(&BigInt::zero()), quantity);
    let nothing = constant(Some(&BigInt::zero()), unit_price);
    let mut assignments = Assignments::default();
    assignments.assign(
        format!("CASE WHEN input.right = {zero} THEN {nothing} ELSE input.left / input.right END"),
        unit_price.arrow_data_type(),
    );
    let input = operand_batch(
        total,
        &numbers(&["10.00", "10.00", "1.00"], total),
        quantity,
        &numbers(&["4", "0", "3"], quantity),
    );
    assert_eq!(
        assignments.run(&input)[0],
        [
            Outcome::Decimal(unscaled("2.500000", 6)),
            Outcome::Decimal(BigInt::zero()),
            Outcome::Decimal(unscaled("0.333333", 6)),
        ]
    );
}

/// A function computed in floating point gives a decimal exactly what it gives the `F64` a `CAST`
/// makes of it, a failure included.
#[test]
fn functions_of_floating_point_take_a_decimal_as_its_closest_f64() {
    let functions = [
        "sqrt(VALUE)",
        "exp(VALUE)",
        "ln(VALUE)",
        "log2(VALUE)",
        "log(VALUE)",
        "sin(VALUE)",
        "cos(VALUE)",
        "tan(VALUE)",
        "asin(VALUE)",
        "acos(VALUE)",
        "atan(VALUE)",
        "radians(VALUE)",
        "degrees(VALUE)",
        "atan2(VALUE, OTHER)",
        "pow(VALUE, OTHER)",
        "log(VALUE, OTHER)",
    ];
    let narrow = decimal(10, 2);
    let wide = decimal(60, 30);
    let values = numbers(
        &[
            "2.00",
            "0.50",
            "-0.50",
            "0.00",
            "1.00",
            "99999999.99",
            "-3.10",
        ],
        narrow,
    );
    let others = numbers(
        &[
            "0.333333333333333333333333333333",
            "2",
            "-0.5",
            "0",
            "123456789012345678901234567890.123456789012345678901234567890",
            "-1",
            "3",
        ],
        wide,
    );
    let share = constant(Some(&unscaled("2.50", 2)), narrow);

    let mut assignments = Assignments::default();
    let mut pairs = Vec::new();
    for (value, other) in [
        ("input.left", "input.right"),
        ("input.right", "input.left"),
        ("input.left", share.as_str()),
        (share.as_str(), "input.right"),
    ] {
        for function in functions {
            let of_decimals = function.replace("VALUE", value).replace("OTHER", other);
            let of_floats = function
                .replace("VALUE", &format!("CAST::<F64>({value})"))
                .replace("OTHER", &format!("CAST::<F64>({other})"));
            let decimals = assignments.assign(of_decimals, DataType::Float64);
            let floats = assignments.assign(of_floats, DataType::Float64);
            pairs.push((decimals, floats));
        }
    }
    let outcomes = assignments.run(&operand_batch(narrow, &values, wide, &others));
    for (decimals, floats) in pairs {
        assert_eq!(
            outcomes[decimals], outcomes[floats],
            "{} beside {}",
            assignments.written[decimals].expression, assignments.written[floats].expression
        );
    }
}
