//! The functions of one `DECIMAL` that keep its type.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The kernels unary `-`, `abs`, `sign`, `ceil`, `floor`, `trunc`, `round` and
//!   `round_half_even` run on a decimal column of either width: which rule of the digits crate each
//!   rounding function follows, the result in the column's own digits, and the lanes whose result
//!   those digits do not hold.
//! - **Depends on.** `nervix-decimal`, which alone rounds a value and gives its sign, the checked
//!   lanes and the rounding functions of the numeric kernels, and Arrow's decimal arrays.
//! - **Must not know.** Registers, programs, spans, or how a failed lane is recorded as a row
//!   error.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use arrow_array::{Array, Int16Array, PrimitiveArray, types::DecimalType as ArrowDecimal};
use nervix_decimal::{RoundingRule, Signs, Unscaled as UnscaledInteger};

use super::column_digits;
use crate::{
    error::DecimalOperation,
    numeric::{Checked, Halves, Rounding},
    operand::Operand,
};

impl Rounding {
    const fn decimal_rule(self) -> RoundingRule {
        match self {
            Self::Ceil => RoundingRule::Up,
            Self::Floor => RoundingRule::Down,
            Self::Nearest(Halves::AwayFromZero) => RoundingRule::HalfAwayFromZero,
            Self::Nearest(Halves::ToEven) => RoundingRule::HalfToEven,
            Self::Trunc => RoundingRule::TowardZero,
        }
    }

    /// The operation whose overflow a failed decimal lane reports, or `None` for `trunc`, which
    /// moves a value toward zero and so never needs another digit.
    pub(crate) const fn decimal_overflow(self) -> Option<DecimalOperation> {
        match self {
            Self::Ceil => Some(DecimalOperation::Ceil),
            Self::Floor => Some(DecimalOperation::Floor),
            Self::Nearest(Halves::AwayFromZero) => Some(DecimalOperation::Round),
            Self::Nearest(Halves::ToEven) => Some(DecimalOperation::RoundHalfEven),
            Self::Trunc => None,
        }
    }
}

/// `-value`, which always fits the digits of `value`.
pub(crate) fn negation<T>(values: &PrimitiveArray<T>) -> PrimitiveArray<T>
where
    T: ArrowDecimal,
    T::Native: UnscaledInteger,
{
    let negated: PrimitiveArray<T> = values.unary(UnscaledInteger::negated);
    declared_as(values, negated)
}

/// `abs(value)`, which always fits the digits of `value`.
pub(crate) fn absolute_value<T>(values: &PrimitiveArray<T>) -> PrimitiveArray<T>
where
    T: ArrowDecimal,
    T::Native: UnscaledInteger,
{
    let magnitudes: PrimitiveArray<T> = values.unary(UnscaledInteger::magnitude);
    declared_as(values, magnitudes)
}

/// `sign(value)`: minus one, zero or one. A lane fails where its value is not zero and its digits
/// hold no one, all of them coming after the point.
pub(crate) fn sign<T>(values: &PrimitiveArray<T>) -> Checked<T>
where
    T: ArrowDecimal,
    T::Native: UnscaledInteger,
{
    let signs = Signs::new(column_digits(values));
    checked_as(
        values,
        Checked::of_values(values, |value| signs.sign(value)),
    )
}

/// Every value rounded to a whole number. A lane fails where the whole number has more digits than
/// the value is declared with, as the next one above `999.99` does.
pub(crate) fn rounded<T>(values: &PrimitiveArray<T>, rounding: Rounding) -> Checked<T>
where
    T: ArrowDecimal,
    T::Native: UnscaledInteger,
{
    rounded_alike(values, 0, rounding)
}

/// Every value rounded to the digits after the point `kept` holds for it, or for a negative count to
/// a multiple of a power of ten, and null where the count is. A lane fails as one of [`rounded`]
/// does.
pub(crate) fn rounded_to_digits<T>(
    values: &PrimitiveArray<T>,
    kept: Operand<'_, Int16Array>,
    rounding: Rounding,
) -> Checked<T>
where
    T: ArrowDecimal,
    T::Native: UnscaledInteger,
{
    match kept {
        Operand::Scalar(kept) if kept.is_null(0) => {
            checked_as(values, Checked::all_null(values.len()))
        }
        Operand::Scalar(kept) => rounded_alike(values, kept.value(0), rounding),
        Operand::Column(_) => {
            let digits = column_digits(values);
            let rule = rounding.decimal_rule();
            let checked = Checked::of_pairs(Operand::Column(values), kept, |value, kept| {
                nervix_decimal::Rounding::new(digits, kept).round(value, rule)
            });
            checked_as(values, checked)
        }
    }
}

/// Every value rounded to `kept` digits after the point, prepared once for the column.
fn rounded_alike<T>(values: &PrimitiveArray<T>, kept: i16, rounding: Rounding) -> Checked<T>
where
    T: ArrowDecimal,
    T::Native: UnscaledInteger,
{
    let prepared = nervix_decimal::Rounding::new(column_digits(values), kept);
    let rule = rounding.decimal_rule();
    let checked = Checked::of_values(values, |value| prepared.round(value, rule));
    checked_as(values, checked)
}

/// A column computed from `values`, declared with the same digits.
fn declared_as<T: ArrowDecimal>(
    values: &PrimitiveArray<T>,
    computed: PrimitiveArray<T>,
) -> PrimitiveArray<T> {
    computed.with_data_type(values.data_type().clone())
}

/// The lanes computed from `values`, declared with the same digits.
fn checked_as<T: ArrowDecimal>(values: &PrimitiveArray<T>, computed: Checked<T>) -> Checked<T> {
    Checked {
        column: declared_as(values, computed.column),
        failed: computed.failed,
    }
}
