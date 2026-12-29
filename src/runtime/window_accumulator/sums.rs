//! Window sums: exact over integers, compensated over floating point.
//!
//! Layer: data plane.
//!
//! - **Owns.** The exact integer sum a window retracts by subtraction, the compensated
//!   floating-point sum a window only merges, and the `SUM` result each produces in the type its
//!   call chose: any integer type for an integer sum, and `F32` or `F64` for a floating-point one.
//! - **Depends on.** The argument columns of admitted rows.
//! - **Must not know.** Which rows a window retains, or when it emits.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::ops::Range;

use arrow_array::{
    Decimal128Array, Decimal256Array, Float32Array, Float64Array, Int8Array, Int16Array,
    Int32Array, Int64Array, UInt8Array, UInt16Array, UInt32Array,
};
use nervix_decimal::ExactTotal;
use nervix_models::{DecimalType, DecimalValue, DecimalWidth};

use super::{two_stacks::MergeableAggregate, *};

/// The exact sum of the present values of an integer argument.
#[derive(Debug, Clone, Default)]
pub(in crate::runtime) struct IntegerSum {
    values: u64,
    sum: i128,
}

const SUM_BOUND: &str =
    "a window cannot retain 2^63 rows in memory, so a sum of 64-bit values stays below 2^127";

impl IntegerSum {
    /// Whether `SUM` over an argument of `data_type` is exact integer summation.
    pub(super) fn reads(data_type: &ArrowDataType) -> bool {
        matches!(
            data_type,
            ArrowDataType::UInt8
                | ArrowDataType::Int8
                | ArrowDataType::UInt16
                | ArrowDataType::Int16
                | ArrowDataType::UInt32
                | ArrowDataType::Int32
                | ArrowDataType::UInt64
                | ArrowDataType::Int64
        )
    }

    pub(super) fn admit(&mut self, column: &ArgumentColumn, rows: Range<usize>) {
        let (count, sum) = column.number_run(rows).integer_sum();
        self.values = self
            .values
            .checked_add(count)
            .assured("a window cannot retain 2^64 rows in memory");
        self.sum = self.sum.checked_add(sum).assured(SUM_BOUND);
    }

    pub(super) fn retract(&mut self, column: &ArgumentColumn, rows: Range<usize>) {
        let (count, sum) = column.number_run(rows).integer_sum();
        self.values = self
            .values
            .checked_sub(count)
            .verified("retracted values were counted when admitted");
        self.sum = self.sum.checked_sub(sum).assured(SUM_BOUND);
    }

    /// `SUM` in the integer type its call chose, or `AVG` in a `DECIMAL` type its call chose;
    /// null when no row contributed and an error when the result does not fit that type.
    pub(super) fn evaluate(
        &self,
        function: WindowAggregateFunction,
        output_type: &ArrowDataType,
    ) -> error_stack::Result<ArrayRef, WindowProcessorError> {
        if self.values == 0 {
            return Ok(new_null_array(output_type, 1));
        }
        if function == WindowAggregateFunction::Avg {
            let target = DecimalType::of_arrow(output_type)
                .verified("exact integer sum evaluates AVG only for a DECIMAL result type");
            let total = ExactTotal::from_integer_sum(self.values, self.sum);
            let value = total.average_into(0, target.digits()).ok_or_else(|| {
                Report::new(WindowProcessorError::StatisticOverflow {
                    function,
                    data_type: output_type.clone(),
                })
            })?;
            return Ok(decimal_singleton(target, value));
        }
        let sum = self.sum;
        let array: Option<ArrayRef> = match output_type {
            ArrowDataType::UInt8 => Some(StdArc::new(UInt8Array::from(vec![
                u8::try_from(sum).map_err(|_| Self::overflow(output_type))?,
            ]))),
            ArrowDataType::Int8 => Some(StdArc::new(Int8Array::from(vec![
                i8::try_from(sum).map_err(|_| Self::overflow(output_type))?,
            ]))),
            ArrowDataType::UInt16 => Some(StdArc::new(UInt16Array::from(vec![
                u16::try_from(sum).map_err(|_| Self::overflow(output_type))?,
            ]))),
            ArrowDataType::Int16 => Some(StdArc::new(Int16Array::from(vec![
                i16::try_from(sum).map_err(|_| Self::overflow(output_type))?,
            ]))),
            ArrowDataType::UInt32 => Some(StdArc::new(UInt32Array::from(vec![
                u32::try_from(sum).map_err(|_| Self::overflow(output_type))?,
            ]))),
            ArrowDataType::Int32 => Some(StdArc::new(Int32Array::from(vec![
                i32::try_from(sum).map_err(|_| Self::overflow(output_type))?,
            ]))),
            ArrowDataType::UInt64 => Some(StdArc::new(UInt64Array::from(vec![
                u64::try_from(sum).map_err(|_| Self::overflow(output_type))?,
            ]))),
            ArrowDataType::Int64 => Some(StdArc::new(Int64Array::from(vec![
                i64::try_from(sum).map_err(|_| Self::overflow(output_type))?,
            ]))),
            _ => None,
        };
        Ok(array.verified(
            "an integer sum serves only an integer argument, and SUM of integers returns the \
             integer type its call chose",
        ))
    }

    fn overflow(output_type: &ArrowDataType) -> Report<WindowProcessorError> {
        Report::new(WindowProcessorError::SumOverflow {
            data_type: output_type.clone(),
        })
    }
}

/// The exact sum of the present values of a `DECIMAL` argument, retracted by exact subtraction.
#[derive(Debug, Clone)]
pub(in crate::runtime) struct DecimalSum {
    source_scale: u8,
    total: ExactTotal,
}

impl DecimalSum {
    /// The source scale if `data_type` is a `DECIMAL`, or `None` otherwise.
    pub(super) fn reads(data_type: &ArrowDataType) -> Option<u8> {
        DecimalType::of_arrow(data_type).map(DecimalType::scale)
    }

    pub(super) fn new(source_scale: u8) -> Self {
        Self {
            source_scale,
            total: ExactTotal::default(),
        }
    }

    pub(super) fn admit(&mut self, column: &ArgumentColumn, rows: Range<usize>) {
        column.admit_decimal_sum(rows, &mut self.total);
    }

    pub(super) fn retract(&mut self, column: &ArgumentColumn, rows: Range<usize>) {
        column.retract_decimal_sum(rows, &mut self.total);
    }

    /// `SUM` or exact `AVG` in the `DECIMAL` type its call chose: null when no row contributed and
    /// an error when the result does not fit that type.
    pub(super) fn evaluate(
        &self,
        function: WindowAggregateFunction,
        output_type: &ArrowDataType,
    ) -> error_stack::Result<ArrayRef, WindowProcessorError> {
        if self.total.count() == 0 {
            return Ok(new_null_array(output_type, 1));
        }
        let target = DecimalType::of_arrow(output_type)
            .verified("a decimal sum serves only SUM and AVG into a DECIMAL result type");
        let value = match function {
            WindowAggregateFunction::Sum => self
                .total
                .sum_into(self.source_scale, target.digits())
                .ok_or_else(|| {
                    Report::new(WindowProcessorError::SumOverflow {
                        data_type: output_type.clone(),
                    })
                })?,
            WindowAggregateFunction::Avg => self
                .total
                .average_into(self.source_scale, target.digits())
                .ok_or_else(|| {
                    Report::new(WindowProcessorError::StatisticOverflow {
                        function,
                        data_type: output_type.clone(),
                    })
                })?,
            _ => None.verified("a decimal sum serves only SUM and AVG"),
        };
        Ok(decimal_singleton(target, value))
    }
}

fn decimal_singleton(target: DecimalType, value: DecimalValue) -> ArrayRef {
    let data_type = target.arrow_data_type();
    match target.width() {
        DecimalWidth::Bits128 => {
            let unscaled = value
                .unscaled_i128()
                .verified("a 128-bit decimal value fits i128");
            StdArc::new(Decimal128Array::from(vec![unscaled]).with_data_type(data_type))
        }
        DecimalWidth::Bits256 => {
            StdArc::new(Decimal256Array::from(vec![value.unscaled()]).with_data_type(data_type))
        }
    }
}

/// The sum of the present values of a floating-point argument, with the rounding error of every
/// addition carried beside it.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(in crate::runtime) struct CompensatedSum {
    values: u64,
    sum: f64,
    /// The exact rounding error of every addition that produced `sum`.
    compensation: f64,
}

/// The rounded sum of two values and the exact error that rounding introduced.
struct TwoSum {
    sum: f64,
    error: f64,
}

impl TwoSum {
    /// Knuth's branch-free two-sum: `sum + error` equals `left + right` exactly whenever `sum` is
    /// finite.
    fn of(left: f64, right: f64) -> Self {
        let sum = left + right;
        let right_part = sum - left;
        let left_part = sum - right_part;
        let error = (left - left_part) + (right - right_part);
        Self { sum, error }
    }
}

impl MergeableAggregate for CompensatedSum {
    const EMPTY: Self = Self {
        values: 0,
        sum: 0.0,
        compensation: 0.0,
    };

    fn merge(older: Self, newer: Self) -> Self {
        if newer.values == 0 {
            return older;
        }
        if older.values == 0 {
            return newer;
        }
        let TwoSum { sum, error } = TwoSum::of(older.sum, newer.sum);
        Self {
            values: older
                .values
                .checked_add(newer.values)
                .assured("a window cannot retain 2^64 rows in memory"),
            sum,
            compensation: older.compensation + newer.compensation + error,
        }
    }
}

impl CompensatedSum {
    pub(super) fn of_rows(column: &ArgumentColumn, rows: Range<usize>) -> Self {
        let run = column.number_run(rows).compensated_sum();
        Self {
            values: run.count,
            sum: run.sum,
            compensation: run.compensation,
        }
    }

    /// Rebuild suffix entries from one typed run, newest row first.
    pub(super) fn refold_run(
        column: &ArgumentColumn,
        rows: Range<usize>,
        mut newer: Self,
        front: &mut Vec<Self>,
    ) -> Self {
        column.number_run(rows).visit_reverse(|value| {
            let row = match value {
                Some(value) => Self {
                    values: 1,
                    sum: value,
                    compensation: 0.0,
                },
                None => Self::EMPTY,
            };
            newer = Self::merge(row, newer);
            front.push(newer);
        });
        newer
    }

    /// `SUM` in the floating-point type its call chose, the closest value of that type to the
    /// compensated total, which is null when no row contributed and an error when the sum is not
    /// finite in that type.
    pub(super) fn evaluate(
        &self,
        output_type: &ArrowDataType,
    ) -> error_stack::Result<ArrayRef, WindowProcessorError> {
        if self.values == 0 {
            return Ok(new_null_array(output_type, 1));
        }
        let total = self.sum + self.compensation;
        let overflow = Report::new(WindowProcessorError::SumOverflow {
            data_type: output_type.clone(),
        });
        let array: Option<ArrayRef> = match output_type {
            ArrowDataType::Float64 => {
                if !total.is_finite() {
                    return Err(overflow);
                }
                Some(StdArc::new(Float64Array::from(vec![total])))
            }
            ArrowDataType::Float32 => {
                let narrowed: f32 = total.approx_into();
                if !narrowed.is_finite() {
                    return Err(overflow);
                }
                Some(StdArc::new(Float32Array::from(vec![narrowed])))
            }
            _ => None,
        };
        Ok(array.verified(
            "a compensated sum serves only a floating-point argument, and SUM of floating-point \
             values returns the F32 or F64 its call chose",
        ))
    }
}
