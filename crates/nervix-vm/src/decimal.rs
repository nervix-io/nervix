//! Exact calculation with `DECIMAL` operands of any digits.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The two widths a kernel reads a decimal operand in and the digits its values are
//!   declared with; the kernel `=`, `!=`, `<`, `<=`, `>`, `>=` and `IS [NOT] DISTINCT FROM` run on
//!   two decimal operands, each a column or a scalar of any precision and scale; the members of an
//!   `IN` set moved to the digits of the operand it tests; and, in its submodules, arithmetic
//!   between two decimals and the functions of one decimal that keep its type.
//! - **Depends on.** `nervix-decimal`, which alone decides how two decimals of different digits
//!   compare and combine and how a value moves to other digits, the checked lanes and the operators
//!   of the numeric kernels, and Arrow's decimal arrays.
//! - **Must not know.** Registers, programs, the compiler or anything outside the VM.
//!
//! Arrow's own comparison kernels refuse two decimals of different digits, and compare two of the
//! same digits only. Here the numbers compare exactly whatever the digits of each: `19.90` with two
//! digits after the point equals `19.9000` with four. What brings the two scales together is
//! resolved once per batch, so a row costs one integer comparison, and one multiplication more when
//! the scales differ. Equality is null-safe, as every `=` of the VM is, and an ordering is null
//! where either side is.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::cmp::Ordering;

use arrow_array::{
    Array, BooleanArray, Decimal128Array, Decimal256Array, PrimitiveArray,
    types::DecimalType as ArrowDecimal,
};
use arrow_buffer::{BooleanBuffer, NullBuffer};
use meticulous::OptionExt as _;
use nervix_models::{DecimalDigits, DecimalScaleComparison, DecimalType, DecimalValue, i256};

use crate::{batch::TypedArray, numeric::Comparison, operand::Operand, semantics::Equality};

mod arithmetic;
mod rounding;

pub(crate) use rounding::{absolute_value, negation, rounded, rounded_to_digits, sign};

/// One decimal operand of a kernel: a column or a scalar of either width.
#[derive(Debug, Clone, Copy)]
pub(crate) enum DecimalOperand<'a> {
    /// Up to 38 digits, held in 128 bits.
    Narrow(Operand<'a, Decimal128Array>),
    /// 39 to 76 digits, held in 256 bits.
    Wide(Operand<'a, Decimal256Array>),
}

impl DecimalOperand<'_> {
    /// The digits the operand's values are declared with.
    pub(crate) fn digits(self) -> DecimalDigits {
        match self {
            Self::Narrow(values) => column_digits(values.array()),
            Self::Wide(values) => column_digits(values.array()),
        }
    }

    /// Whether the value at `row`, which is present, is zero.
    pub(crate) fn is_zero(self, row: usize) -> bool {
        match self {
            Self::Narrow(values) => values.array().value(values.index(row)) == 0,
            Self::Wide(values) => values.array().value(values.index(row)) == i256::ZERO,
        }
    }

    fn is_null(self, row: usize) -> bool {
        match self {
            Self::Narrow(values) => values.is_null(row),
            Self::Wide(values) => values.is_null(row),
        }
    }

    fn validity(self, rows: usize) -> BooleanBuffer {
        match self {
            Self::Narrow(values) => values.validity(rows),
            Self::Wide(values) => values.validity(rows),
        }
    }

    /// The unscaled value at `row`, widened to 256 bits.
    fn wide_value(self, row: usize) -> i256 {
        match self {
            Self::Narrow(values) => i256::from_i128(values.array().value(values.index(row))),
            Self::Wide(values) => values.array().value(values.index(row)),
        }
    }
}

/// The digits the values of a decimal column are declared with.
pub(crate) fn column_digits<T: ArrowDecimal>(values: &PrimitiveArray<T>) -> DecimalDigits {
    DecimalType::of_arrow(values.data_type())
        .verified("the VM accepts decimal columns only with valid precision and scale")
        .digits()
}

/// Two decimal operands of one batch, compared row by row by the numbers they hold.
struct ComparedOperands<'a> {
    left: DecimalOperand<'a>,
    right: DecimalOperand<'a>,
    /// What brings the scales of the two together.
    scales: DecimalScaleComparison,
    rows: usize,
}

impl ComparedOperands<'_> {
    /// How the two numbers at `row` compare, both present there.
    fn ordering(&self, row: usize) -> Ordering {
        match (self.left, self.right) {
            (DecimalOperand::Narrow(left), DecimalOperand::Narrow(right)) => {
                self.scales.compare_i128(
                    left.array().value(left.index(row)),
                    right.array().value(right.index(row)),
                )
            }
            _ => self
                .scales
                .compare(self.left.wide_value(row), self.right.wide_value(row)),
        }
    }

    /// Whether the rows hold equal numbers, where two nulls are equal and a null and a value are
    /// not.
    fn evaluate_equality(&self, equality: Equality) -> BooleanArray {
        let values = BooleanBuffer::collect_bool(self.rows, |row| {
            let equal = match (self.left.is_null(row), self.right.is_null(row)) {
                (true, true) => true,
                (false, false) => self.ordering(row) == Ordering::Equal,
                (true, false) | (false, true) => false,
            };
            equality.answer(equal)
        });
        BooleanArray::new(values, None)
    }

    /// Whether `holds` is true of how the numbers of each row compare, and null where either is.
    fn evaluate_order(&self, holds: impl Fn(Ordering) -> bool) -> BooleanArray {
        let validity = &self.left.validity(self.rows) & &self.right.validity(self.rows);
        let values = BooleanBuffer::collect_bool(self.rows, |row| {
            validity.value(row) && holds(self.ordering(row))
        });
        BooleanArray::new(values, Some(NullBuffer::new(validity)))
    }
}

/// Compares `left` with `right` over `rows` rows.
pub(crate) fn compare(
    left: DecimalOperand<'_>,
    right: DecimalOperand<'_>,
    comparison: Comparison,
    rows: usize,
) -> BooleanArray {
    let operands = ComparedOperands {
        left,
        right,
        scales: DecimalScaleComparison::new(left.digits().scale(), right.digits().scale()),
        rows,
    };
    match comparison {
        Comparison::Eq => operands.evaluate_equality(Equality::Equal),
        Comparison::NotEq => operands.evaluate_equality(Equality::Unequal),
        Comparison::Lt => operands.evaluate_order(Ordering::is_lt),
        Comparison::LtEq => operands.evaluate_order(Ordering::is_le),
        Comparison::Gt => operands.evaluate_order(Ordering::is_gt),
        Comparison::GtEq => operands.evaluate_order(Ordering::is_ge),
    }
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
