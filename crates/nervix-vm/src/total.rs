//! The result type a total chooses: `SUM` and `AVG` over the rows a window retains, and `sum` and
//! `mean` over the elements of one list.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** A total call with the result type it settled on, which result types a total of each
//!   argument type returns, and the refusal that names `CAST` for every other pair.
//! - **Depends on.** The vocabulary's totals and declared types, Arrow data types, and the
//!   compiler's error.
//! - **Must not know.** Registers, kernels, window state, or how the call was written.
//!
//! A sum of integers returns any integer type, a sum of floating-point values returns `F32` or
//! `F64`, and an average of any number type returns `F32` or `F64`. Every other aggregate and list
//! function keeps its one result type.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use arrow_schema::DataType;
use error_stack::Report;
use nervix_models::ParseAsType;
pub use nervix_models::TotalFunction;

use crate::{CompileError, CompileErrorCode, program::Span};

/// A call of a total, with the result type it wrote after its name or took from the declared field
/// the whole call fills.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Total {
    pub function: TotalFunction,
    /// The type the call returns.
    pub result: DataType,
}

/// The result types a total of one argument type can return.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TotalResults {
    /// A sum of integers, which is added up exactly: any integer type.
    Integers,
    /// A sum of floating-point values, or an average of any number type: `F32` or `F64`.
    Floats,
}

impl TotalResults {
    /// What `function` returns from numeric `argument` values.
    fn of(function: TotalFunction, argument: &DataType) -> Self {
        match function {
            TotalFunction::Sum if is_integer(argument) => Self::Integers,
            TotalFunction::Sum | TotalFunction::Avg | TotalFunction::Mean => Self::Floats,
        }
    }

    fn admit(self, result: &DataType) -> bool {
        match self {
            Self::Integers => is_integer(result),
            Self::Floats => matches!(result, DataType::Float32 | DataType::Float64),
        }
    }
}

/// Requires that `function`, written `name`, returns `result` from numeric `argument` values, and
/// refuses any other pair at `span`, naming the conversion that turns the total into `result`.
pub(crate) fn require_total_result(
    function: TotalFunction,
    name: &str,
    argument: &DataType,
    result: &DataType,
    span: Span,
) -> error_stack::Result<(), CompileError> {
    let results = TotalResults::of(function, argument);
    if results.admit(result) {
        return Ok(());
    }
    let result = written_type(result);
    let message = match (function, results) {
        (TotalFunction::Sum, TotalResults::Integers) => format!(
            "{name} of {} values returns an integer type, not {result}; convert the total with \
             CAST",
            written_type(argument)
        ),
        (TotalFunction::Sum, TotalResults::Floats) => format!(
            "{name} of {} values returns F32 or F64, not {result}; convert the total with CAST",
            written_type(argument)
        ),
        (TotalFunction::Avg | TotalFunction::Mean, _) => {
            format!("{name} returns F32 or F64, not {result}; convert the average with CAST")
        }
    };
    Err(Report::new(CompileError {
        code: CompileErrorCode::TypeMismatch,
        message,
        span,
    }))
}

/// The result type a refusal suggests writing after the name of `function`: `I64` for a sum and
/// `F64` for an average.
pub(crate) const fn example_result_type(function: TotalFunction) -> ParseAsType {
    match function {
        TotalFunction::Sum => ParseAsType::I64,
        TotalFunction::Avg | TotalFunction::Mean => ParseAsType::F64,
    }
}

/// How a statement writes `data_type`, such as `U8` or `VEC<F64>`, or Arrow's name of a type no
/// statement writes.
pub(crate) fn written_type(data_type: &DataType) -> String {
    match ParseAsType::of_arrow_data_type(data_type) {
        Some(written) => written.to_string(),
        None => format!("{data_type:?}"),
    }
}

fn is_integer(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::UInt8
            | DataType::Int8
            | DataType::UInt16
            | DataType::Int16
            | DataType::UInt32
            | DataType::Int32
            | DataType::UInt64
            | DataType::Int64
    )
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use super::*;

    const INTEGERS: [DataType; 8] = [
        DataType::UInt8,
        DataType::Int8,
        DataType::UInt16,
        DataType::Int16,
        DataType::UInt32,
        DataType::Int32,
        DataType::UInt64,
        DataType::Int64,
    ];

    const FLOATS: [DataType; 2] = [DataType::Float32, DataType::Float64];

    fn refusal(
        function: TotalFunction,
        name: &str,
        argument: &DataType,
        result: &DataType,
    ) -> Option<String> {
        match require_total_result(function, name, argument, result, (0..0).into()) {
            Ok(()) => None,
            Err(report) => {
                assert_eq!(
                    report.current_context().code,
                    CompileErrorCode::TypeMismatch
                );
                Some(report.current_context().message.clone())
            }
        }
    }

    #[test]
    fn a_sum_of_integers_returns_every_integer_type_and_nothing_else() {
        for argument in &INTEGERS {
            for result in &INTEGERS {
                assert_eq!(
                    refusal(TotalFunction::Sum, "SUM", argument, result),
                    None,
                    "{argument:?} into {result:?}"
                );
            }
            for result in FLOATS.iter().chain([&DataType::Utf8, &DataType::Boolean]) {
                assert!(
                    refusal(TotalFunction::Sum, "sum", argument, result)
                        .is_some_and(|message| message.contains("returns an integer type")),
                    "{argument:?} into {result:?}"
                );
            }
        }
        assert_eq!(
            refusal(TotalFunction::Sum, "SUM", &DataType::UInt8, &DataType::Utf8).as_deref(),
            Some(
                "SUM of U8 values returns an integer type, not STRING; convert the total with CAST"
            )
        );
    }

    #[test]
    fn a_sum_of_floats_returns_f32_or_f64_and_nothing_else() {
        for argument in &FLOATS {
            for result in &FLOATS {
                assert_eq!(
                    refusal(TotalFunction::Sum, "SUM", argument, result),
                    None,
                    "{argument:?} into {result:?}"
                );
            }
            for result in &INTEGERS {
                assert!(
                    refusal(TotalFunction::Sum, "SUM", argument, result)
                        .is_some_and(|message| message.contains("returns F32 or F64")),
                    "{argument:?} into {result:?}"
                );
            }
        }
        assert_eq!(
            refusal(
                TotalFunction::Sum,
                "sum",
                &DataType::Float32,
                &DataType::Int64
            )
            .as_deref(),
            Some("sum of F32 values returns F32 or F64, not I64; convert the total with CAST")
        );
    }

    #[test]
    fn an_average_of_any_number_returns_f32_or_f64_and_nothing_else() {
        for function in [TotalFunction::Avg, TotalFunction::Mean] {
            for argument in INTEGERS.iter().chain(&FLOATS) {
                for result in &FLOATS {
                    assert_eq!(refusal(function, "AVG", argument, result), None);
                }
                for result in INTEGERS.iter().chain([&DataType::Utf8]) {
                    assert!(refusal(function, "AVG", argument, result).is_some());
                }
            }
        }
        assert_eq!(
            refusal(
                TotalFunction::Mean,
                "mean",
                &DataType::UInt8,
                &DataType::Int64
            )
            .as_deref(),
            Some("mean returns F32 or F64, not I64; convert the average with CAST")
        );
    }

    #[test]
    fn a_refusal_names_a_type_no_statement_writes_by_its_arrow_name() {
        assert_eq!(written_type(&DataType::Float16), "Float16");
        assert_eq!(
            written_type(
                &ParseAsType::Vec {
                    element: Box::new(ParseAsType::F64)
                }
                .arrow_data_type()
            ),
            "VEC<F64>"
        );
    }
}
