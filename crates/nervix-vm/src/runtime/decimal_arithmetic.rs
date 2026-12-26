//! Execution of the operators and functions of a `DECIMAL`.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Which kernel an operator or function runs over decimal registers and columns, and the
//!   row error every lane a kernel failed becomes.
//! - **Depends on.** The decimal kernels, the conversion owner, and the VM's registers and row
//!   errors.
//! - **Must not know.** How a decimal is calculated or converted, graphs, branches, clocks or
//!   scheduling policy.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the execution of decimal operations")
)]

use arrow_array::types::DecimalType as ArrowDecimal;
use nervix_decimal::Unscaled as UnscaledInteger;

use super::*;
use crate::{decimal::DecimalOperand, error::DecimalOperation};

impl RegisterBank {
    /// The register as a decimal operand: a column or a scalar of its width.
    fn decimal_operand(
        &self,
        reg: RegisterRef,
    ) -> error_stack::Result<DecimalOperand<'_>, RuntimeError> {
        let RegisterType::Decimal(decimal) = reg.ty else {
            return Err(Self::wrong_type(reg, "decimal array"));
        };
        Ok(match decimal.width() {
            DecimalWidth::Bits128 => DecimalOperand::Narrow(self.operand::<Decimal128Array>(reg)?),
            DecimalWidth::Bits256 => DecimalOperand::Wide(self.operand::<Decimal256Array>(reg)?),
        })
    }
}

/// Executes an arithmetic or a comparison operator over two decimal registers.
pub(super) fn execute_binary(
    registers: &RegisterBank,
    left: RegisterRef,
    right: RegisterRef,
    operator: NumericBinary,
    row_errors: &mut RowErrors,
    span: Span,
) -> error_stack::Result<TypedArray, RuntimeError> {
    let left = registers.decimal_operand(left)?;
    let right = registers.decimal_operand(right)?;
    let arithmetic = match operator {
        NumericBinary::Arithmetic(arithmetic) => arithmetic,
        NumericBinary::Comparison(comparison) => {
            let holds = decimal::compare(left, right, comparison, registers.rows);
            return Ok(TypedArray::Boolean(holds));
        }
    };
    let checked = match arithmetic.evaluate_decimals(left, right) {
        Ok(checked) => checked,
        // The compiler refuses such a product when the statement is created.
        Err(refusal) => {
            return Err(
                Report::new(refusal).change_context(RuntimeError::InvalidBatch {
                    message: "no DECIMAL holds the product of the two operands".to_string(),
                }),
            );
        }
    };
    row_errors.push_failures(checked.failed.lanes(), span, |row| {
        arithmetic.decimal_failure(right.is_zero(row))
    });
    Ok(checked.column)
}

/// `ceil`, `floor`, `trunc`, `round` or `round_half_even` to a whole number.
pub(super) fn execute_rounding<T>(
    values: &PrimitiveArray<T>,
    rounding: Rounding,
    row_errors: &mut RowErrors,
    span: Span,
) -> PrimitiveArray<T>
where
    T: ArrowDecimal,
    T::Native: UnscaledInteger,
{
    record_rounding(
        decimal::rounded(values, rounding),
        rounding,
        row_errors,
        span,
    )
}

/// `round` or `round_half_even` to a number of digits.
pub(super) fn execute_round_to_digits<T>(
    values: &PrimitiveArray<T>,
    digits: &RoundingDigits,
    halves: Halves,
    row_errors: &mut RowErrors,
    span: Span,
) -> PrimitiveArray<T>
where
    T: ArrowDecimal,
    T::Native: UnscaledInteger,
{
    let rounding = Rounding::Nearest(halves);
    let checked = decimal::rounded_to_digits(values, digits.operand(), rounding);
    record_rounding(checked, rounding, row_errors, span)
}

fn record_rounding<T: ArrowDecimal>(
    checked: Checked<T>,
    rounding: Rounding,
    row_errors: &mut RowErrors,
    span: Span,
) -> PrimitiveArray<T> {
    if let Some(operation) = rounding.decimal_overflow() {
        row_errors.push_failures(checked.failed.lanes(), span, |_| {
            SideErrorReason::DecimalOverflow(operation)
        });
    }
    checked.column
}

/// `sign(value)`.
pub(super) fn execute_sign<T>(
    values: &PrimitiveArray<T>,
    row_errors: &mut RowErrors,
    span: Span,
) -> PrimitiveArray<T>
where
    T: ArrowDecimal,
    T::Native: UnscaledInteger,
{
    let checked = decimal::sign(values);
    row_errors.push_failures(checked.failed.lanes(), span, |_| {
        SideErrorReason::DecimalOverflow(DecimalOperation::Sign)
    });
    checked.column
}

/// A decimal column as the argument of a function computed in floating point: every value as the
/// `F64` a `CAST` gives, the closest one. It never fails, since the digits of a decimal keep it far
/// inside the range of an `F64`. `None` for a column of another type.
pub(super) fn floating_point_operand(
    values: &TypedArray,
) -> error_stack::Result<Option<F64Operand>, RuntimeError> {
    if !matches!(
        values,
        TypedArray::Decimal128(_) | TypedArray::Decimal256(_)
    ) {
        return Ok(None);
    }
    let converted = conversion::convert(values, RegisterType::Float64, NonZeroUsize::MIN)?;
    Ok(F64Operand::from_typed(&converted.column))
}

#[cfg(test)]
#[path = "decimal_arithmetic_tests.rs"]
mod tests;
