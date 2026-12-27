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
//! `F64`, a sum of `DECIMAL<p, s>` values returns any decimal with at least `s` digits after the
//! point, an average of integers or decimals returns any decimal or `F32` or `F64`, and an average
//! of floating-point values returns `F32` or `F64`. Every other aggregate and list function keeps
//! its one result type.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use arrow_schema::DataType;
use error_stack::Report;
pub use nervix_models::TotalFunction;
use nervix_models::{DecimalType, ParseAsType};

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
    /// A sum of floating-point values, or an average of floating-point values: `F32` or `F64`.
    Floats,
    /// A sum of decimals with `min_scale` digits after the point: any decimal with at least
    /// `min_scale` digits after the point.
    Decimals { min_scale: u8 },
    /// An average of integers or decimals: any decimal, or `F32`, or `F64`.
    DecimalsOrFloats,
}

impl TotalResults {
    /// What `function` returns from numeric `argument` values.
    fn of(function: TotalFunction, argument: &DataType) -> Self {
        match function {
            TotalFunction::Sum => {
                if is_integer(argument) {
                    Self::Integers
                } else if let Some(decimal) = DecimalType::of_arrow(argument) {
                    Self::Decimals {
                        min_scale: decimal.scale(),
                    }
                } else {
                    Self::Floats
                }
            }
            TotalFunction::Avg | TotalFunction::Mean => {
                if is_integer(argument) || DecimalType::of_arrow(argument).is_some() {
                    Self::DecimalsOrFloats
                } else {
                    Self::Floats
                }
            }
        }
    }

    fn admit(self, result: &DataType) -> bool {
        match self {
            Self::Integers => is_integer(result),
            Self::Floats => matches!(result, DataType::Float32 | DataType::Float64),
            Self::Decimals { min_scale } => {
                DecimalType::of_arrow(result).is_some_and(|decimal| decimal.scale() >= min_scale)
            }
            Self::DecimalsOrFloats => {
                matches!(result, DataType::Float32 | DataType::Float64)
                    || DecimalType::of_arrow(result).is_some()
            }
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
    let result_written = written_type(result);
    let message = match (function, results) {
        (TotalFunction::Sum, TotalResults::Integers) => format!(
            "{name} of {} values returns an integer type, not {result_written}; convert the total \
             with CAST",
            written_type(argument)
        ),
        (TotalFunction::Sum, TotalResults::Floats) => format!(
            "{name} of {} values returns F32 or F64, not {result_written}; convert the total with \
             CAST",
            written_type(argument)
        ),
        (TotalFunction::Sum, TotalResults::Decimals { min_scale }) => {
            if DecimalType::of_arrow(result).is_some() {
                format!(
                    "{name} of {} values requires a DECIMAL with at least {min_scale} digits \
                     after the point, not {result_written}",
                    written_type(argument)
                )
            } else {
                format!(
                    "{name} of {} values returns a DECIMAL with at least {min_scale} digits after \
                     the point, not {result_written}; convert the total with CAST",
                    written_type(argument)
                )
            }
        }
        (TotalFunction::Avg | TotalFunction::Mean, TotalResults::DecimalsOrFloats) => format!(
            "{name} of {} values returns a DECIMAL, F32 or F64, not {result_written}; convert the \
             average with CAST",
            written_type(argument)
        ),
        (TotalFunction::Avg | TotalFunction::Mean, _) => {
            format!(
                "{name} returns F32 or F64, not {result_written}; convert the average with CAST"
            )
        }
        (TotalFunction::Sum, TotalResults::DecimalsOrFloats) => {
            format!(
                "{name} of {} values cannot return {result_written}; convert the total with CAST",
                written_type(argument)
            )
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
    fn a_sum_of_decimals_requires_decimal_with_at_least_source_scale() {
        let narrow = DataType::Decimal128(10, 2);
        let wide = DataType::Decimal256(50, 4);
        assert_eq!(
            refusal(
                TotalFunction::Sum,
                "SUM",
                &narrow,
                &DataType::Decimal128(15, 2)
            ),
            None
        );
        assert_eq!(
            refusal(
                TotalFunction::Sum,
                "SUM",
                &narrow,
                &DataType::Decimal128(15, 4)
            ),
            None
        );
        assert_eq!(refusal(TotalFunction::Sum, "sum", &narrow, &wide), None);
        assert_eq!(
            refusal(
                TotalFunction::Sum,
                "SUM",
                &narrow,
                &DataType::Decimal128(15, 1)
            )
            .as_deref(),
            Some(
                "SUM of DECIMAL<10, 2> values requires a DECIMAL with at least 2 digits after the \
                 point, not DECIMAL<15, 1>"
            )
        );
        assert_eq!(
            refusal(TotalFunction::Sum, "sum", &narrow, &DataType::Int64).as_deref(),
            Some(
                "sum of DECIMAL<10, 2> values returns a DECIMAL with at least 2 digits after the \
                 point, not I64; convert the total with CAST"
            )
        );
        assert_eq!(
            refusal(TotalFunction::Sum, "SUM", &wide, &DataType::Float64).as_deref(),
            Some(
                "SUM of DECIMAL<50, 4> values returns a DECIMAL with at least 4 digits after the \
                 point, not F64; convert the total with CAST"
            )
        );
    }

    #[test]
    fn an_average_of_integers_or_decimals_returns_decimal_or_float_and_floats_return_only_float() {
        let decimals = [
            DataType::Decimal128(10, 2),
            DataType::Decimal128(9, 6),
            DataType::Decimal256(50, 0),
        ];
        for function in [TotalFunction::Avg, TotalFunction::Mean] {
            for argument in INTEGERS.iter().chain(&decimals) {
                for result in FLOATS.iter().chain(&decimals) {
                    assert_eq!(
                        refusal(function, "AVG", argument, result),
                        None,
                        "{argument:?} into {result:?}"
                    );
                }
                for result in INTEGERS.iter().chain([&DataType::Utf8]) {
                    assert!(refusal(function, "AVG", argument, result).is_some());
                }
            }
            for argument in &FLOATS {
                for result in &FLOATS {
                    assert_eq!(refusal(function, "AVG", argument, result), None);
                }
                for result in INTEGERS.iter().chain(&decimals).chain([&DataType::Utf8]) {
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
            Some(
                "mean of U8 values returns a DECIMAL, F32 or F64, not I64; convert the average \
                 with CAST"
            )
        );
        assert_eq!(
            refusal(
                TotalFunction::Avg,
                "AVG",
                &DataType::Float64,
                &DataType::Decimal128(10, 2)
            )
            .as_deref(),
            Some("AVG returns F32 or F64, not DECIMAL<10, 2>; convert the average with CAST")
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
