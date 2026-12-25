//! Checked decimal operations for Roto's unparameterized column types.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Reading declared Arrow decimal columns and applying decimal operations row by
//!   row, retaining the output digits and forwarding each refusal to the UDF call.
//! - **Depends on.** The decimal vocabulary, Roto registration and the UDF column bridge.
//! - **Must not know.** Plexus expressions, relays or the caller's error handling policy.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the Roto decimal column bridge described above")
)]

use std::cmp::Ordering;

use arrow_array::types::{Decimal128Type, Decimal256Type};
use nervix_decimal::{
    Addition, Multiplication, ProductRefusal, RoundingRule, ScaleComparison, Unscaled,
};
use nervix_models::{
    DecimalDigits, DecimalRescaleRefusal, DecimalTextRefusal, DecimalType, DecimalValue,
    DecimalWidth, i256,
};

use super::*;

enum DecimalArray<'a> {
    Narrow(&'a Decimal128Array),
    Wide(&'a Decimal256Array),
}

struct DecimalInput<'a> {
    array: DecimalArray<'a>,
    digits: DecimalDigits,
}

impl<'a> DecimalInput<'a> {
    fn new(column: &'a DecimalColumn) -> Self {
        let array = match column.0.0.data_type() {
            DataType::Decimal128(_, _) => {
                DecimalArray::Narrow(primitive::<Decimal128Type>(&column.0))
            }
            DataType::Decimal256(_, _) => {
                DecimalArray::Wide(primitive::<Decimal256Type>(&column.0))
            }
            _ => unreachable!("only decimal columns are registered as DecimalColumn"),
        };
        let (precision, scale) = match array {
            DecimalArray::Narrow(values) => (values.precision(), values.scale()),
            DecimalArray::Wide(values) => (values.precision(), values.scale()),
        };
        let scale =
            u64::try_from(scale).verified("Nervix decimal declarations have nonnegative scales");
        let digits = DecimalDigits::new(u64::from(precision), scale)
            .verified("the decimal column has the digits of an admitted decimal type");
        Self { array, digits }
    }

    fn len(&self) -> usize {
        match self.array {
            DecimalArray::Narrow(values) => values.len(),
            DecimalArray::Wide(values) => values.len(),
        }
    }

    fn value(&self, row: usize, operation: &str) -> Option<DecimalValue> {
        let unscaled = match self.array {
            DecimalArray::Narrow(values) => {
                if values.is_null(row) {
                    return None;
                }
                i256::from_i128(values.value(row))
            }
            DecimalArray::Wide(values) => {
                if values.is_null(row) {
                    return None;
                }
                values.value(row)
            }
        };
        match DecimalValue::new(unscaled, self.digits) {
            Ok(value) => Some(value),
            Err(refusal) => {
                side_error(row, ErrorCode::Overflow, operation, &refusal.to_string());
                None
            }
        }
    }
}

fn narrow_unscaled(value: DecimalValue) -> i128 {
    value
        .unscaled_i128()
        .verified("a checked 128-bit decimal fits i128")
}

fn decimal_column(
    digits: DecimalDigits,
    values: impl Iterator<Item = Option<DecimalValue>>,
) -> DecimalColumn {
    let data_type = ParseAsType::Decimal(DecimalType::from(digits)).arrow_data_type();
    let array: ArrayRef = match digits.width() {
        DecimalWidth::Bits128 => {
            let values = values.map(|value| value.map(narrow_unscaled));
            StdArc::new(Decimal128Array::from_iter(values).with_data_type(data_type))
        }
        DecimalWidth::Bits256 => {
            let values = values.map(|value| value.map(DecimalValue::unscaled));
            StdArc::new(Decimal256Array::from_iter(values).with_data_type(data_type))
        }
    };
    DecimalColumn(Column(array))
}

fn target_digits(precision: u64, scale: u64, operation: &str) -> Option<DecimalDigits> {
    match DecimalDigits::new(precision, scale) {
        Ok(digits) => Some(digits),
        Err(refusal) => {
            fatal(format!(
                "{operation} received invalid decimal digits: {refusal}"
            ));
            None
        }
    }
}

fn compare(
    left: &DecimalColumn,
    right: &DecimalColumn,
    operation: &str,
    ordering: Ordering,
) -> BoolColumn {
    let left = DecimalInput::new(left);
    let right = DecimalInput::new(right);
    if left.len() != right.len() {
        fatal(format!(
            "{operation} received columns with different row counts"
        ));
        return BoolColumn(Column(StdArc::new(BooleanArray::new_null(left.len()))));
    }
    let comparison = ScaleComparison::new(left.digits.scale(), right.digits.scale());
    let output = BooleanArray::from_iter((0..left.len()).map(|row| {
        let left = left.value(row, operation)?;
        let right = right.value(row, operation)?;
        Some(comparison.compare(left.unscaled(), right.unscaled()) == ordering)
    }));
    BoolColumn(Column(StdArc::new(output)))
}

#[derive(Clone, Copy)]
enum Arithmetic {
    Add,
    Subtract,
    Multiply,
}

impl Arithmetic {
    fn name(self) -> &'static str {
        match self {
            Self::Add => "decimal addition",
            Self::Subtract => "decimal subtraction",
            Self::Multiply => "decimal multiplication",
        }
    }

    fn digits(
        self,
        left: DecimalDigits,
        right: DecimalDigits,
    ) -> Result<DecimalDigits, ProductRefusal> {
        match self {
            Self::Add | Self::Subtract => Ok(DecimalDigits::of_sum(left, right)),
            Self::Multiply => DecimalDigits::of_product(left, right),
        }
    }

    fn apply(self, left_column: &DecimalColumn, right_column: &DecimalColumn) -> DecimalColumn {
        let left = DecimalInput::new(left_column);
        let right = DecimalInput::new(right_column);
        if left.len() != right.len() {
            fatal(format!(
                "{} received columns with different row counts",
                self.name()
            ));
            return decimal_column(left.digits, (0..left.len()).map(|_| None));
        }
        let digits = match self.digits(left.digits, right.digits) {
            Ok(digits) => digits,
            Err(refusal) => {
                fatal(format!(
                    "{} cannot produce a result type: {refusal}",
                    self.name()
                ));
                return decimal_column(left.digits, (0..left.len()).map(|_| None));
            }
        };
        match digits.width() {
            DecimalWidth::Bits128 => {
                self.calculate(&left, &right, digits, narrow_unscaled, i256::from_i128)
            }
            DecimalWidth::Bits256 => self.calculate(
                &left,
                &right,
                digits,
                DecimalValue::unscaled,
                std::convert::identity,
            ),
        }
    }

    fn calculate<N: Unscaled>(
        self,
        left: &DecimalInput<'_>,
        right: &DecimalInput<'_>,
        digits: DecimalDigits,
        unscaled: impl Fn(DecimalValue) -> N,
        widen: impl Fn(N) -> i256,
    ) -> DecimalColumn {
        let kernel = match self {
            Self::Add => ArithmeticKernel::Sum(Addition::new(left.digits, right.digits)),
            Self::Subtract => {
                ArithmeticKernel::Difference(Addition::new(left.digits, right.digits))
            }
            Self::Multiply => ArithmeticKernel::Product(
                Multiplication::new(left.digits, right.digits)
                    .verified("the result digits already admit this product"),
            ),
        };
        let operation = self.name();
        decimal_column(
            digits,
            (0..left.len()).map(|row| {
                let left = unscaled(left.value(row, operation)?);
                let right = unscaled(right.value(row, operation)?);
                match kernel.evaluate(left, right) {
                    Some(result) => Some(DecimalValue::new(widen(result), digits).verified(
                        "the decimal kernel admits only results that fit the result digits",
                    )),
                    None => {
                        side_error(
                            row,
                            ErrorCode::Overflow,
                            operation,
                            "the result exceeds its decimal precision",
                        );
                        None
                    }
                }
            }),
        )
    }
}

enum ArithmeticKernel<N: Unscaled> {
    Sum(Addition<N>),
    Difference(Addition<N>),
    Product(Multiplication<N>),
}

impl<N: Unscaled> ArithmeticKernel<N> {
    fn evaluate(&self, left: N, right: N) -> Option<N> {
        match self {
            Self::Sum(kernel) => kernel.sum(left, right),
            Self::Difference(kernel) => kernel.difference(left, right),
            Self::Product(kernel) => kernel.product(left, right),
        }
    }
}

fn negate(column: &DecimalColumn) -> DecimalColumn {
    let input = DecimalInput::new(column);
    decimal_column(
        input.digits,
        (0..input.len()).map(|row| {
            let value = input.value(row, "decimal negation")?;
            let unscaled = value.unscaled().negated();
            Some(
                DecimalValue::new(unscaled, input.digits)
                    .verified("a checked decimal and its negation have the same digit count"),
            )
        }),
    )
}

fn rescale(
    column: Val<DecimalColumn>,
    precision: u64,
    scale: u64,
    rounding: &str,
) -> Val<DecimalColumn> {
    let operation = "decimal rescale";
    let Some(digits) = target_digits(precision, scale, operation) else {
        return column;
    };
    let rounding = match rounding {
        "exact" => None,
        "up" => Some(RoundingRule::Up),
        "down" => Some(RoundingRule::Down),
        "toward_zero" => Some(RoundingRule::TowardZero),
        "half_away_from_zero" => Some(RoundingRule::HalfAwayFromZero),
        "half_even" => Some(RoundingRule::HalfToEven),
        mode => {
            fatal(format!(
                "{operation} received an unsupported rounding mode {mode:?}"
            ));
            return column;
        }
    };
    let input = DecimalInput::new(&column.0);
    Val(decimal_column(
        digits,
        (0..input.len()).map(|row| {
            let value = input.value(row, operation)?;
            let result = match rounding {
                Some(rule) => value
                    .rescale_rounded(digits, rule)
                    .map_err(|refusal| (ErrorCode::Overflow, refusal.to_string())),
                None => match value.rescale(digits) {
                    Ok(value) => Ok(value),
                    Err(refusal) => {
                        let code = match refusal {
                            DecimalRescaleRefusal::LostDigit { .. } => ErrorCode::CastFailed,
                            DecimalRescaleRefusal::TooManyDigits { .. } => ErrorCode::Overflow,
                        };
                        Err((code, refusal.to_string()))
                    }
                },
            };
            match result {
                Ok(value) => Some(value),
                Err((code, detail)) => {
                    side_error(row, code, operation, &detail);
                    None
                }
            }
        }),
    ))
}

fn read_text(column: &StringColumn, precision: u64, scale: u64) -> DecimalColumn {
    let operation = "read decimal text";
    let Some(digits) = target_digits(precision, scale, operation) else {
        // A failed scalar configuration still returns a well-typed null column to Roto. The call
        // will fail as a whole even if the script goes on to use this intermediate column.
        return DecimalColumn(Column(new_null_array(
            &DataType::Decimal128(1, 0),
            column.0.0.len(),
        )));
    };
    let values = column
        .0
        .0
        .as_any()
        .downcast_ref::<StringArray>()
        .verified("the string column bridge holds an Arrow string array");
    decimal_column(
        digits,
        values
            .iter()
            .enumerate()
            .map(|(row, text)| match DecimalValue::read(text?, digits) {
                Ok(value) => Some(value),
                Err(refusal) => {
                    let code = match refusal {
                        DecimalTextRefusal::TooManyDigits { .. } => ErrorCode::Overflow,
                        DecimalTextRefusal::LostDigit { .. } | DecimalTextRefusal::Unreadable => {
                            ErrorCode::CastFailed
                        }
                    };
                    side_error(row, code, operation, &refusal.to_string());
                    None
                }
            }),
    )
}

fn write_text(column: &DecimalColumn) -> StringColumn {
    let input = DecimalInput::new(column);
    let output = StringArray::from_iter((0..input.len()).map(|row| {
        input
            .value(row, "write decimal text")
            .map(|value| value.to_string())
    }));
    StringColumn(Column(StdArc::new(output)))
}

pub(super) fn library() -> impl Registerable {
    library! {
        impl Val<DecimalColumn> {
            fn len(value: Val<DecimalColumn>) -> u64 { value.0.0.0.len().arch_into() }
            fn eq(value: Val<DecimalColumn>, other: Val<DecimalColumn>) -> Val<BoolColumn> {
                Val(compare(&value.0, &other.0, "decimal comparison", Ordering::Equal))
            }
            fn lt(value: Val<DecimalColumn>, other: Val<DecimalColumn>) -> Val<BoolColumn> {
                Val(compare(&value.0, &other.0, "decimal comparison", Ordering::Less))
            }
            fn gt(value: Val<DecimalColumn>, other: Val<DecimalColumn>) -> Val<BoolColumn> {
                Val(compare(&value.0, &other.0, "decimal comparison", Ordering::Greater))
            }
            fn add(value: Val<DecimalColumn>, other: Val<DecimalColumn>) -> Val<DecimalColumn> {
                Val(Arithmetic::Add.apply(&value.0, &other.0))
            }
            fn sub(value: Val<DecimalColumn>, other: Val<DecimalColumn>) -> Val<DecimalColumn> {
                Val(Arithmetic::Subtract.apply(&value.0, &other.0))
            }
            fn mul(value: Val<DecimalColumn>, other: Val<DecimalColumn>) -> Val<DecimalColumn> {
                Val(Arithmetic::Multiply.apply(&value.0, &other.0))
            }
            fn neg(value: Val<DecimalColumn>) -> Val<DecimalColumn> {
                Val(negate(&value.0))
            }
            fn rescale(value: Val<DecimalColumn>, precision: u64, scale: u64, rounding: RotoString) -> Val<DecimalColumn> {
                self::rescale(value, precision, scale, rounding.as_ref())
            }
            fn text(value: Val<DecimalColumn>) -> Val<StringColumn> {
                Val(write_text(&value.0))
            }
        }

        impl Val<StringColumn> {
            fn decimal(value: Val<StringColumn>, precision: u64, scale: u64) -> Val<DecimalColumn> {
                Val(read_text(&value.0, precision, scale))
            }
        }
    }
}
