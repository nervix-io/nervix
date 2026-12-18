//! Exact comparison of two `DECIMAL` operands of any digits.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The kernel `=`, `!=`, `<`, `<=`, `>`, `>=` and `IS [NOT] DISTINCT FROM` run on two
//!   decimal operands, each a column or a scalar of either width and any precision and scale, and
//!   the members of an `IN` set moved to the digits of the operand it tests.
//! - **Depends on.** `nervix-decimal`, which alone decides how two decimals of different digits
//!   compare and how a value moves to other digits, and Arrow's decimal arrays.
//! - **Must not know.** Registers, programs, the compiler or anything outside the VM.
//!
//! Arrow's own comparison kernels refuse two decimals of different digits, and compare two of the
//! same digits only. Here the numbers compare exactly whatever the digits of each: `19.90` with two
//! digits after the point equals `19.9000` with four. Equality is null-safe, as every `=` of the VM
//! is, and an ordering is null where either side is.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::cmp::Ordering;

use arrow_array::{Array, BooleanArray, Decimal128Array, Decimal256Array};
use arrow_buffer::{BooleanBuffer, NullBuffer};
use nervix_models::{
    DecimalType, DecimalValue, compare_decimal_unscaled, compare_decimal_unscaled_i128, i256,
};

use crate::{batch::TypedArray, operand::Operand, program::BinaryOp, semantics::Equality};

/// One decimal operand of a comparison: a column or a scalar of either width, with its scale.
#[derive(Debug, Clone, Copy)]
pub(crate) enum DecimalOperand<'a> {
    /// Up to 38 digits, held in 128 bits.
    Narrow {
        values: Operand<'a, Decimal128Array>,
        scale: u8,
    },
    /// 39 to 76 digits, held in 256 bits.
    Wide {
        values: Operand<'a, Decimal256Array>,
        scale: u8,
    },
}

impl DecimalOperand<'_> {
    fn is_null(self, row: usize) -> bool {
        match self {
            Self::Narrow { values, .. } => values.is_null(row),
            Self::Wide { values, .. } => values.is_null(row),
        }
    }

    fn validity(self, rows: usize) -> BooleanBuffer {
        match self {
            Self::Narrow { values, .. } => values.validity(rows),
            Self::Wide { values, .. } => values.validity(rows),
        }
    }

    /// The unscaled value at `row`, widened to 256 bits.
    fn wide_value(self, row: usize) -> i256 {
        match self {
            Self::Narrow { values, .. } => {
                i256::from_i128(values.array().value(values.index(row)))
            }
            Self::Wide { values, .. } => values.array().value(values.index(row)),
        }
    }

    const fn scale(self) -> u8 {
        match self {
            Self::Narrow { scale, .. } | Self::Wide { scale, .. } => scale,
        }
    }
}

/// How the numbers `left` and `right` hold at `row` compare, both present there.
fn ordering_at(left: DecimalOperand<'_>, right: DecimalOperand<'_>, row: usize) -> Ordering {
    match (left, right) {
        (
            DecimalOperand::Narrow {
                values: left_values,
                scale: left_scale,
            },
            DecimalOperand::Narrow {
                values: right_values,
                scale: right_scale,
            },
        ) => compare_decimal_unscaled_i128(
            left_values.array().value(left_values.index(row)),
            left_scale,
            right_values.array().value(right_values.index(row)),
            right_scale,
        ),
        _ => compare_decimal_unscaled(
            left.wide_value(row),
            left.scale(),
            right.wide_value(row),
            right.scale(),
        ),
    }
}

/// Compares `left` with `right` over `rows` rows under `op`, one of the comparison operators.
///
/// `None` for an arithmetic or boolean operator, which no decimal takes: the compiler refuses
/// both before a program runs.
pub(crate) fn compare(
    left: DecimalOperand<'_>,
    right: DecimalOperand<'_>,
    op: BinaryOp,
    rows: usize,
) -> Option<BooleanArray> {
    if let Some(equality) = op.equality() {
        // Null-safe: two nulls are equal, a null and a value unequal.
        let values = BooleanBuffer::collect_bool(rows, |row| {
            let equal = match (left.is_null(row), right.is_null(row)) {
                (true, true) => true,
                (false, false) => ordering_at(left, right, row) == Ordering::Equal,
                (true, false) | (false, true) => false,
            };
            match equality {
                Equality::Equal => equal,
                Equality::Unequal => !equal,
            }
        });
        return Some(BooleanArray::new(values, None));
    }
    let holds: fn(Ordering) -> bool = match op {
        BinaryOp::Gt => Ordering::is_gt,
        BinaryOp::Lt => Ordering::is_lt,
        BinaryOp::GtEq => Ordering::is_ge,
        BinaryOp::LtEq => Ordering::is_le,
        BinaryOp::Add
        | BinaryOp::Sub
        | BinaryOp::Mul
        | BinaryOp::Div
        | BinaryOp::Rem
        | BinaryOp::And
        | BinaryOp::Or
        | BinaryOp::Eq
        | BinaryOp::NotEq
        | BinaryOp::IsDistinctFrom
        | BinaryOp::IsNotDistinctFrom => return None,
    };
    let validity = &left.validity(rows) & &right.validity(rows);
    let values = BooleanBuffer::collect_bool(rows, |row| {
        validity.value(row) && holds(ordering_at(left, right, row))
    });
    Some(BooleanArray::new(values, Some(NullBuffer::new(validity))))
}

/// The members of an `IN` set of decimals, each moved to `operand`'s digits: the unscaled values,
/// in those digits, that a value of the operand equals exactly when it equals the member.
///
/// A member with a digit after the point the operand does not hold, or with more digits before
/// the point than the operand holds, equals no value of the operand and is left out. `None` when
/// an element is not a one-row array of a present decimal value.
pub(crate) fn members_in(operand: DecimalType, elements: &[TypedArray]) -> Option<Vec<i256>> {
    let digits = operand.digits();
    let mut members = Vec::with_capacity(elements.len());
    for element in elements {
        let value = element_value(element)?;
        if let Ok(moved) = value.rescale(digits) {
            members.push(moved.unscaled());
        }
    }
    Some(members)
}

/// The one decimal value a one-row element array holds, or `None` when it holds none.
fn element_value(element: &TypedArray) -> Option<DecimalValue> {
    let decimal = DecimalType::of_arrow(&element.data_type())?;
    let unscaled = match element {
        TypedArray::Decimal128(array) if array.len() == 1 && array.is_valid(0) => {
            i256::from_i128(array.value(0))
        }
        TypedArray::Decimal256(array) if array.len() == 1 && array.is_valid(0) => array.value(0),
        _ => return None,
    };
    DecimalValue::new(unscaled, decimal.digits()).ok()
}
