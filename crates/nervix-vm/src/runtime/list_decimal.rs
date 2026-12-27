//! Exact list `sum`, `mean`, `dot` and `distance` over `DECIMAL` elements, plus integer list
//! `mean` into a `DECIMAL` result.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Exact decimal list summation (`sum`), exact truncated decimal list averaging
//!   (`mean`, from decimal or integer lists), closest-`F64` decimal list averaging, exact decimal
//!   dot products (`dot`), and closest-`F64` Euclidean distance (`distance`).
//! - **Depends on.** `nervix-decimal` for exact accumulation and division, `ClosestFloat` for
//!   closest `F64`, and Arrow's list and decimal arrays.
//! - **Must not know.** Registers, programs, compilation or scheduling.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns decimal list totals, dot and distance execution"
    )
)]

use arrow_array::{
    Array, ArrowPrimitiveType, Decimal128Array, Decimal256Array, Float64Array, PrimitiveArray,
    builder::PrimitiveBuilder,
    types::{Decimal128Type, Decimal256Type},
};
use arrow_schema::DataType;
use error_stack::Report;
use meticulous::OptionExt as _;
use nervix_decimal::{DecimalDot, ExactTotal};
use nervix_models::{DecimalDigits, DecimalType, DecimalValue, DecimalWidth, i256};

use super::{ListColumn, collection_backing_mismatch};
use crate::{
    batch::TypedArray,
    conversion::ClosestFloat,
    error::{
        DecimalOperation, FloatOperation, RowErrors, RuntimeError, SideError, SideErrorReason,
    },
    program::Span,
};

/// Whether `data_type` is a `DECIMAL` of either storage width.
pub(super) fn is_decimal(data_type: &DataType) -> bool {
    DecimalType::of_arrow(data_type).is_some()
}

/// Exact `sum` of a `DECIMAL128` or `DECIMAL256` list into `result` (a `DECIMAL` with scale at
/// least the element's scale).
pub(super) fn list_sum(
    list: ListColumn<'_>,
    result: &DataType,
    row_errors: &mut RowErrors,
    span: Span,
) -> error_stack::Result<TypedArray, RuntimeError> {
    let source_digits = decimal_digits(list.element_data_type(), "sum")?;
    let target_type = DecimalType::of_arrow(result).ok_or_else(|| {
        Report::new(RuntimeError::CollectionResultType {
            operation: "sum",
            element: list.element_data_type().clone(),
            result: result.clone(),
        })
    })?;
    let target_digits = target_type.digits();
    let values = DecimalListValues::of(list)?;
    let mut results = Vec::with_capacity(list.len());
    for row in 0..list.len() {
        if list.is_null(row) {
            results.push(None);
            continue;
        }
        let total = values.total(list.value_range(row));
        if total.count() == 0 {
            results.push(None);
            continue;
        }
        if let Some(value) = total.sum_into(source_digits.scale(), target_digits) {
            results.push(Some(value));
        } else {
            results.push(None);
            row_errors.push(
                row,
                SideError {
                    reason: SideErrorReason::DecimalOverflow(DecimalOperation::Sum),
                    span,
                },
            );
        }
    }
    Ok(build_decimal_column(target_type, results))
}

/// Exact truncated `mean` of a `DECIMAL` list into a `DECIMAL` result.
pub(super) fn decimal_list_mean_into_decimal(
    list: ListColumn<'_>,
    target_type: DecimalType,
    row_errors: &mut RowErrors,
    span: Span,
) -> error_stack::Result<TypedArray, RuntimeError> {
    let source_digits = decimal_digits(list.element_data_type(), "mean")?;
    let target_digits = target_type.digits();
    let values = DecimalListValues::of(list)?;
    let mut results = Vec::with_capacity(list.len());
    for row in 0..list.len() {
        if list.is_null(row) {
            results.push(None);
            continue;
        }
        let total = values.total(list.value_range(row));
        if total.count() == 0 {
            results.push(None);
            continue;
        }
        if let Some(value) = total.average_into(source_digits.scale(), target_digits) {
            results.push(Some(value));
        } else {
            results.push(None);
            row_errors.push(
                row,
                SideError {
                    reason: SideErrorReason::DecimalOverflow(DecimalOperation::Mean),
                    span,
                },
            );
        }
    }
    Ok(build_decimal_column(target_type, results))
}

/// Exact truncated `mean` of an integer list into a `DECIMAL` result.
pub(super) fn integer_list_mean_into_decimal<T>(
    list: ListColumn<'_>,
    target_type: DecimalType,
    row_errors: &mut RowErrors,
    span: Span,
) -> error_stack::Result<TypedArray, RuntimeError>
where
    T: ArrowPrimitiveType,
    T::Native: Into<i128>,
{
    const BOUND: &str =
        "a list holds fewer than 2^63 elements, so a sum of 64-bit integers stays within i128";
    let values = list
        .values()
        .as_any()
        .downcast_ref::<PrimitiveArray<T>>()
        .ok_or_else(|| collection_backing_mismatch(list.element_data_type()))?;
    let target_digits = target_type.digits();
    let mut results = Vec::with_capacity(list.len());
    for row in 0..list.len() {
        if list.is_null(row) {
            results.push(None);
            continue;
        }
        let mut sum = 0_i128;
        let mut count = 0_u64;
        for index in list.value_range(row) {
            if values.is_null(index) {
                continue;
            }
            let value: i128 = values.value(index).into();
            sum = sum.checked_add(value).assured(BOUND);
            count = count
                .checked_add(1)
                .assured("an Arrow child column has fewer than 2^64 elements");
        }
        if count == 0 {
            results.push(None);
            continue;
        }
        let total = ExactTotal::from_integer_sum(count, sum);
        if let Some(value) = total.average_into(0, target_digits) {
            results.push(Some(value));
        } else {
            results.push(None);
            row_errors.push(
                row,
                SideError {
                    reason: SideErrorReason::DecimalOverflow(DecimalOperation::Mean),
                    span,
                },
            );
        }
    }
    Ok(build_decimal_column(target_type, results))
}

/// Closest `F64` `mean` of a `DECIMAL` list (each element read via `ClosestFloat`).
pub(super) fn decimal_list_mean_f64(
    list: ListColumn<'_>,
    row_errors: &mut RowErrors,
    span: Span,
) -> error_stack::Result<Float64Array, RuntimeError> {
    let digits = decimal_digits(list.element_data_type(), "mean")?;
    let closest = ClosestFloat::new(digits);
    let values = DecimalListValues::of(list)?;
    let mut output = Vec::with_capacity(list.len());
    for row in 0..list.len() {
        if list.is_null(row) {
            output.push(None);
            continue;
        }
        let range = list.value_range(row);
        let moments = values.moments(range, &closest);
        if moments.count == 0 {
            output.push(None);
            continue;
        }
        if moments.mean.is_finite() {
            output.push(Some(moments.mean));
        } else {
            output.push(None);
            row_errors.push(
                row,
                SideError {
                    reason: SideErrorReason::NonFiniteResult(FloatOperation::Mean),
                    span,
                },
            );
        }
    }
    Ok(Float64Array::from(output))
}

/// Exact `dot` product of two decimal lists whose decimal digits may differ. Returns the product
/// type `DecimalDigits::of_product(left, right)` and fails only the row whose total does not fit.
pub(super) fn list_dot(
    left: ListColumn<'_>,
    right: ListColumn<'_>,
    row_errors: &mut RowErrors,
    span: Span,
) -> error_stack::Result<TypedArray, RuntimeError> {
    if left.len() != right.len() {
        return Err(Report::new(RuntimeError::CollectionLengthMismatch {
            operation: "dot",
            expected: left.len(),
            actual: right.len(),
        }));
    }
    let left_digits = decimal_digits(left.element_data_type(), "dot")?;
    let right_digits = decimal_digits(right.element_data_type(), "dot")?;
    let target_digits = DecimalDigits::of_product(left_digits, right_digits).map_err(|_| {
        Report::new(RuntimeError::InvalidBatch {
            message: "no DECIMAL holds the product of the two dot operands".to_string(),
        })
    })?;
    let target_type = DecimalType::from(target_digits);
    let left_values = DecimalListValues::of(left)?;
    let right_values = DecimalListValues::of(right)?;
    let mut results = Vec::with_capacity(left.len());
    for row in 0..left.len() {
        let Some((left_range, right_range)) = left.aligned_ranges(right, row, row_errors, span)
        else {
            results.push(None);
            continue;
        };
        let mut dot = DecimalDot::default();
        let mut has_null = false;
        match (&left_values, &right_values) {
            (DecimalListValues::Narrow(la), DecimalListValues::Narrow(ra)) => {
                for (li, ri) in left_range.zip(right_range) {
                    if la.is_null(li) || ra.is_null(ri) {
                        has_null = true;
                        break;
                    }
                    dot.add_i128_pair(la.value(li), ra.value(ri));
                }
            }
            _ => {
                for (li, ri) in left_range.zip(right_range) {
                    if left_values.is_null(li) || right_values.is_null(ri) {
                        has_null = true;
                        break;
                    }
                    dot.add_i256_pair(left_values.wide(li), right_values.wide(ri));
                }
            }
        }
        if has_null {
            results.push(None);
        } else if let Some(value) = dot.finish(target_digits) {
            results.push(Some(value));
        } else {
            results.push(None);
            row_errors.push(
                row,
                SideError {
                    reason: SideErrorReason::DecimalOverflow(DecimalOperation::Dot),
                    span,
                },
            );
        }
    }
    Ok(build_decimal_column(target_type, results))
}

/// Closest-`F64` Euclidean `distance` between two decimal lists whose decimal digits may differ.
pub(super) fn list_distance(
    left: ListColumn<'_>,
    right: ListColumn<'_>,
    row_errors: &mut RowErrors,
    span: Span,
) -> error_stack::Result<TypedArray, RuntimeError> {
    if left.len() != right.len() {
        return Err(Report::new(RuntimeError::CollectionLengthMismatch {
            operation: "distance",
            expected: left.len(),
            actual: right.len(),
        }));
    }
    let left_closest = ClosestFloat::new(decimal_digits(left.element_data_type(), "distance")?);
    let right_closest = ClosestFloat::new(decimal_digits(right.element_data_type(), "distance")?);
    let left_values = DecimalListValues::of(left)?;
    let right_values = DecimalListValues::of(right)?;
    let mut output = Vec::with_capacity(left.len());
    for row in 0..left.len() {
        let Some((left_range, right_range)) = left.aligned_ranges(right, row, row_errors, span)
        else {
            output.push(None);
            continue;
        };
        let mut squared = 0.0_f64;
        let mut invalid = false;
        for (li, ri) in left_range.zip(right_range) {
            if left_values.is_null(li) || right_values.is_null(ri) {
                invalid = true;
                break;
            }
            let diff =
                left_values.f64_at(li, &left_closest) - right_values.f64_at(ri, &right_closest);
            squared += diff * diff;
            if !squared.is_finite() {
                row_errors.push(
                    row,
                    SideError {
                        reason: SideErrorReason::NonFiniteResult(FloatOperation::Distance),
                        span,
                    },
                );
                invalid = true;
                break;
            }
        }
        output.push((!invalid).then_some(squared.sqrt()));
    }
    Ok(TypedArray::Float64(Float64Array::from(output)))
}

enum DecimalListValues<'a> {
    Narrow(&'a Decimal128Array),
    Wide(&'a Decimal256Array),
}

impl<'a> DecimalListValues<'a> {
    fn of(list: ListColumn<'a>) -> error_stack::Result<Self, RuntimeError> {
        match list.element_data_type() {
            DataType::Decimal128(_, _) => {
                let Some(array) = list.values().as_any().downcast_ref::<Decimal128Array>() else {
                    return Err(collection_backing_mismatch(list.element_data_type()));
                };
                Ok(Self::Narrow(array))
            }
            DataType::Decimal256(_, _) => {
                let Some(array) = list.values().as_any().downcast_ref::<Decimal256Array>() else {
                    return Err(collection_backing_mismatch(list.element_data_type()));
                };
                Ok(Self::Wide(array))
            }
            other => Err(Report::new(RuntimeError::CollectionNonNumericElement {
                operation: "decimal list",
                actual: other.clone(),
            })),
        }
    }

    fn is_null(&self, index: usize) -> bool {
        match self {
            Self::Narrow(array) => array.is_null(index),
            Self::Wide(array) => array.is_null(index),
        }
    }

    fn wide(&self, index: usize) -> i256 {
        match self {
            Self::Narrow(array) => i256::from_i128(array.value(index)),
            Self::Wide(array) => array.value(index),
        }
    }

    fn f64_at(&self, index: usize, closest: &ClosestFloat) -> f64 {
        match self {
            Self::Narrow(array) => closest.convert_i128(array.value(index)),
            Self::Wide(array) => closest.convert_f64(array.value(index)),
        }
    }

    fn total(&self, range: std::ops::Range<usize>) -> ExactTotal {
        let mut total = ExactTotal::default();
        match self {
            Self::Narrow(array) => match array.nulls() {
                None => {
                    for &value in &array.values()[range] {
                        total.add_i128(value);
                    }
                }
                Some(nulls) => {
                    for index in range {
                        if nulls.is_valid(index) {
                            total.add_i128(array.value(index));
                        }
                    }
                }
            },
            Self::Wide(array) => match array.nulls() {
                None => {
                    for &value in &array.values()[range] {
                        total.add_i256(value);
                    }
                }
                Some(nulls) => {
                    for index in range {
                        if nulls.is_valid(index) {
                            total.add_i256(array.value(index));
                        }
                    }
                }
            },
        }
        total
    }

    fn moments(
        &self,
        range: std::ops::Range<usize>,
        closest: &ClosestFloat,
    ) -> nervix_simd_kernels::RunMoments {
        match self {
            Self::Narrow(array) => {
                let validity = match array.nulls() {
                    Some(nulls) => nervix_simd_kernels::RunValidity::new(
                        Some(nulls.validity()),
                        nulls.offset() + range.start,
                    ),
                    None => nervix_simd_kernels::RunValidity::new(None, 0),
                };
                nervix_simd_kernels::moments(&array.values()[range], validity, |v| {
                    closest.convert_i128(v)
                })
            }
            Self::Wide(array) => {
                let validity = match array.nulls() {
                    Some(nulls) => nervix_simd_kernels::RunValidity::new(
                        Some(nulls.validity()),
                        nulls.offset() + range.start,
                    ),
                    None => nervix_simd_kernels::RunValidity::new(None, 0),
                };
                nervix_simd_kernels::moments(&array.values()[range], validity, |v| {
                    closest.convert_f64(v)
                })
            }
        }
    }
}

fn decimal_digits(
    data_type: &DataType,
    operation: &'static str,
) -> error_stack::Result<DecimalDigits, RuntimeError> {
    let Some(decimal) = DecimalType::of_arrow(data_type) else {
        return Err(Report::new(RuntimeError::CollectionNonNumericElement {
            operation,
            actual: data_type.clone(),
        }));
    };
    Ok(decimal.digits())
}

fn build_decimal_column(target: DecimalType, values: Vec<Option<DecimalValue>>) -> TypedArray {
    let data_type = target.arrow_data_type();
    match target.width() {
        DecimalWidth::Bits128 => {
            let mut builder = PrimitiveBuilder::<Decimal128Type>::with_capacity(values.len());
            for value in values {
                match value {
                    Some(value) => builder.append_value(
                        value
                            .unscaled_i128()
                            .verified("a 128-bit decimal value fits i128"),
                    ),
                    None => builder.append_null(),
                }
            }
            TypedArray::Decimal128(builder.finish().with_data_type(data_type))
        }
        DecimalWidth::Bits256 => {
            let mut builder = PrimitiveBuilder::<Decimal256Type>::with_capacity(values.len());
            for value in values {
                match value {
                    Some(value) => builder.append_value(value.unscaled()),
                    None => builder.append_null(),
                }
            }
            TypedArray::Decimal256(builder.finish().with_data_type(data_type))
        }
    }
}
