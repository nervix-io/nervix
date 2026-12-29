//! The operators a `DECIMAL` takes.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Which operators two decimals take and the type of each result, and why an operator
//!   refuses a decimal beside a number of another kind, or two decimals whose product no decimal
//!   holds, with what the author can write instead.
//! - **Depends on.** The arithmetic operators of the numeric kernels, whose decimal digits
//!   `nervix-decimal` decides, VM operators and Arrow data types.
//! - **Must not know.** Lanes, registers, payload values, graph execution or scheduling.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the typing of the decimal operators")
)]

use arrow_schema::DataType;
use nervix_decimal::ProductRefusal;
use nervix_models::DecimalType;
use thiserror::Error;

use super::is_numeric_type;
use crate::{
    CompileError, CompileErrorCode,
    program::{BinaryOp, Span},
};

/// Why an operator refuses a decimal operand.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "typing an operator is a pure check that refuses two operand types with what \
                  keeps them apart, which the compiler reports at the operator's span"
    )
)]
pub(crate) enum DecimalOperatorRefusal {
    /// The other operand is a number of another kind.
    #[error(
        "a DECIMAL combines only with a DECIMAL, so convert the other number with \
         CAST::<DECIMAL<p, s>>(...), or write a constant as PARSE::<DECIMAL<p, s>>('...')"
    )]
    OtherNumber,
    /// No decimal over these operands holds their product.
    #[error(transparent)]
    Product(#[from] ProductRefusal),
}

impl DecimalOperatorRefusal {
    /// The compile error for `op` over operands of `left` and `right`.
    pub(crate) fn into_compile_error(
        self,
        op: BinaryOp,
        left: &DataType,
        right: &DataType,
        span: Span,
    ) -> CompileError {
        let (code, message) = match self {
            Self::OtherNumber => (
                CompileErrorCode::TypeMismatch,
                format!(
                    "binary operator {op:?} requires matching operand types, found {left:?} and \
                     {right:?}: {self}"
                ),
            ),
            Self::Product(_) => (
                CompileErrorCode::UnsupportedBinary,
                format!("operator {op:?} is not valid for {left:?} and {right:?}: {self}"),
            ),
        };
        CompileError {
            code,
            message,
            span,
        }
    }
}

/// The type of `left op right` where an operand is a decimal and the other a number, or why the
/// operator refuses them.
///
/// `None` where no rule of decimals decides: neither operand is a decimal, one is no number, or the
/// operator is `AND` or `OR`.
pub(crate) fn decimal_operator_type(
    op: BinaryOp,
    left: &DataType,
    right: &DataType,
) -> Option<Result<DataType, DecimalOperatorRefusal>> {
    let arithmetic = op.arithmetic();
    if arithmetic.is_none() && !op.is_comparison() {
        return None;
    }
    match (DecimalType::of_arrow(left), DecimalType::of_arrow(right)) {
        (Some(left), Some(right)) => {
            let Some(arithmetic) = arithmetic else {
                // Two decimals compare by the numbers they hold, whatever the digits of each.
                return Some(Ok(DataType::Boolean));
            };
            Some(
                match arithmetic.decimal_digits(left.digits(), right.digits()) {
                    Ok(digits) => Ok(DecimalType::from(digits).arrow_data_type()),
                    Err(refusal) => Err(refusal.into()),
                },
            )
        }
        (Some(_), None) if is_numeric_type(right) => Some(Err(DecimalOperatorRefusal::OtherNumber)),
        (None, Some(_)) if is_numeric_type(left) => Some(Err(DecimalOperatorRefusal::OtherNumber)),
        _ => None,
    }
}
