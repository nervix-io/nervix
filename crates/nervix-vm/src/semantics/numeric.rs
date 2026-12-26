//! The result types of the scalar numeric builtins.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Which arguments the numeric functions of a scalar take, a number of any kind, exact
//!   decimals included, and the type each returns: the type of its argument for a function that
//!   stays in it, such as `abs` or `round`, and `F64` for one computed in floating point, such as
//!   `sqrt` or `pow`.
//! - **Depends on.** The argument checks of the semantic catalog, and register types.
//! - **Must not know.** Kernels, registers, payload values, graph execution or scheduling.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the typing of the scalar numeric builtins")
)]

use std::ops::{Range, RangeInclusive};

use arrow_schema::DataType;

use super::{
    invalid_builtin_arity_error, require_builtin_arity_exact, require_integral_arg,
    require_numeric_arg, require_supported_register_type,
};
use crate::{CompileError, RegisterType, program::FunctionName};

/// Accepts a number of any kind. Unlike the numbers a list function takes, it may be a `DECIMAL`.
fn require_number(
    function: &FunctionName,
    input: RegisterType,
    span: Range<usize>,
) -> error_stack::Result<(), CompileError> {
    match input {
        RegisterType::Decimal(_) => Ok(()),
        _ => require_numeric_arg(function, input, span),
    }
}

/// The result of a function of one number that stays in the number's type.
pub(super) fn argument_type(
    function: &FunctionName,
    arg_types: &[DataType],
    span: Range<usize>,
) -> error_stack::Result<DataType, CompileError> {
    require_builtin_arity_exact(function, arg_types, 1, span.clone())?;
    let input = require_supported_register_type(function, &arg_types[0], span.clone())?;
    require_number(function, input, span)?;
    Ok(input.data_type())
}

/// The result of rounding a number, optionally to a number of digits, which stays in the number's
/// type.
pub(super) fn rounded_type(
    function: &FunctionName,
    arg_types: &[DataType],
    span: Range<usize>,
) -> error_stack::Result<DataType, CompileError> {
    match arg_types {
        [value] => {
            let input = require_supported_register_type(function, value, span.clone())?;
            require_number(function, input, span)?;
            Ok(input.data_type())
        }
        [value, digits] => {
            let input = require_supported_register_type(function, value, span.clone())?;
            let digits = require_supported_register_type(function, digits, span.clone())?;
            require_number(function, input, span.clone())?;
            require_integral_arg(function, digits, span)?;
            Ok(input.data_type())
        }
        _ => Err(invalid_builtin_arity_error(function, arg_types.len(), span)),
    }
}

/// The result of a function computed in `F64` over as many numbers as `arity` allows.
pub(super) fn floating_point_type(
    function: &FunctionName,
    arg_types: &[DataType],
    arity: RangeInclusive<usize>,
    span: Range<usize>,
) -> error_stack::Result<DataType, CompileError> {
    if !arity.contains(&arg_types.len()) {
        return Err(invalid_builtin_arity_error(function, arg_types.len(), span));
    }
    let mut inputs = Vec::with_capacity(arg_types.len());
    for arg_type in arg_types {
        inputs.push(require_supported_register_type(
            function,
            arg_type,
            span.clone(),
        )?);
    }
    for input in inputs {
        require_number(function, input, span.clone())?;
    }
    Ok(DataType::Float64)
}
