//! Conversion from mapped Arrow values to the table's typed ClickHouse values.
//!
//! Layer: engines and infrastructure.
//! - Owns the lossless conversions of projected values into the named ClickHouse types.
//! - Depends on Arrow's typed arrays and the RowBinary library's value and type representations.
//! - Leaves the encoding of those values and the settlement of rows to their owners.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "maps typed Arrow values to ClickHouse values")
)]

use arrow_array::{
    Array,
    cast::AsArray as _,
    types::{
        Decimal128Type, Decimal256Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type,
        Int64Type, TimestampNanosecondType, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
    },
};
use arrow_schema::{DataType, Field, TimeUnit};
use clickhouse_rowbinary::{DecimalSize, TypeDesc, Value};
use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_approx_into::ApproxInto as _;
use nervix_models::{
    DecimalDigits, DecimalRescaleRefusal, DecimalType, DecimalValue, DecimalWidth, i256,
};

#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "a nanosecond is the ninth decimal place of a second")
)]
const NANOSECOND_DIGITS: u8 = 9;

#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "ClickHouse Decimal32 has a precision of 9 digits")
)]
const DECIMAL32_PRECISION: u8 = 9;
#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "ClickHouse Decimal64 has a precision of 18 digits")
)]
const DECIMAL64_PRECISION: u8 = 18;
#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "ClickHouse Decimal128 has a precision of 38 digits")
)]
const DECIMAL128_PRECISION: u8 = 38;
#[cfg_attr(
    nervix_lint,
    nervix::constant(fixed, reason = "ClickHouse Decimal256 has a precision of 76 digits")
)]
const DECIMAL256_PRECISION: u8 = 76;

#[derive(Debug, thiserror::Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "refuses a value the destination cannot store exactly"
    )
)]
pub(super) enum RefusedValue {
    #[error("requires an explicit conversion from {source_type} to {}", .target.type_name())]
    Incompatible {
        source_type: DataType,
        target: TypeDesc,
    },
    #[error("cannot store a null in {}", .target.type_name())]
    Null { target: TypeDesc },
    #[error("is outside the range of {}", .target.type_name())]
    Range { target: TypeDesc },
    #[error("cannot be stored exactly in {}", .target.type_name())]
    Precision { target: TypeDesc },
    #[error("has {actual} bytes but the destination requires exactly {expected}")]
    FixedStringWidth { actual: usize, expected: usize },
    #[error("the ClickHouse timestamp precision {precision} is unsupported")]
    TimestampPrecision { precision: u8 },
}

pub(super) fn is_supported(data_type: &DataType) -> bool {
    native_type(data_type).is_some()
}

fn native_type(data_type: &DataType) -> Option<TypeDesc> {
    let ty = match data_type {
        DataType::Boolean => TypeDesc::Bool,
        DataType::UInt8 => TypeDesc::UInt8,
        DataType::UInt16 => TypeDesc::UInt16,
        DataType::UInt32 => TypeDesc::UInt32,
        DataType::UInt64 => TypeDesc::UInt64,
        DataType::Int8 => TypeDesc::Int8,
        DataType::Int16 => TypeDesc::Int16,
        DataType::Int32 => TypeDesc::Int32,
        DataType::Int64 => TypeDesc::Int64,
        DataType::Float32 => TypeDesc::Float32,
        DataType::Float64 => TypeDesc::Float64,
        DataType::Utf8 | DataType::Binary => TypeDesc::String,
        DataType::Timestamp(TimeUnit::Nanosecond, _) => TypeDesc::DateTime64 {
            precision: NANOSECOND_DIGITS,
            timezone: None,
        },
        DataType::Decimal128(_, _) | DataType::Decimal256(_, _) => {
            let decimal = DecimalType::of_arrow(data_type)?;
            let precision = decimal.precision();
            let size = if precision <= DECIMAL32_PRECISION {
                DecimalSize::Bits32
            } else if precision <= DECIMAL64_PRECISION {
                DecimalSize::Bits64
            } else if precision <= DECIMAL128_PRECISION {
                DecimalSize::Bits128
            } else {
                DecimalSize::Bits256
            };
            TypeDesc::Decimal {
                precision,
                scale: decimal.scale(),
                size,
            }
        }
        DataType::List(field) | DataType::FixedSizeList(field, _) => {
            TypeDesc::Array(Box::new(native_field_type(field)?))
        }
        _ => return None,
    };
    Some(ty)
}

pub(super) fn native_field_type(field: &Field) -> Option<TypeDesc> {
    let ty = native_type(field.data_type())?;
    if field.is_nullable() && !matches!(ty, TypeDesc::Array(_)) {
        return Some(TypeDesc::Nullable(Box::new(ty)));
    }
    Some(ty)
}

#[cfg_attr(
    nervix_lint,
    nervix::dispatch(reason = "reads the Arrow null flag to encode the destination wrapper")
)]
pub(super) fn mapped_value(
    array: &dyn Array,
    row: usize,
    target: &TypeDesc,
) -> error_stack::Result<Value, RefusedValue> {
    match target {
        TypeDesc::LowCardinality(inner) => return mapped_value(array, row, inner),
        TypeDesc::Nullable(inner) => {
            if array.is_null(row) {
                return Ok(Value::Nullable(None));
            }
            let value = mapped_value(array, row, inner)?;
            return Ok(Value::Nullable(Some(Box::new(value))));
        }
        _ => {}
    }
    if array.is_null(row) {
        return Err(Report::new(RefusedValue::Null {
            target: target.clone(),
        }));
    }
    mapped_non_null_value(array, row, target)
}

#[inline(always)]
#[cfg_attr(
    nervix_lint,
    nervix::dispatch(reason = "reads the Arrow type and the value of the non-null row")
)]
fn mapped_non_null_value(
    array: &dyn Array,
    row: usize,
    target: &TypeDesc,
) -> error_stack::Result<Value, RefusedValue> {
    let source = array.data_type();
    match source {
        DataType::Decimal128(_, _) | DataType::Decimal256(_, _) => decimal(array, row, target),
        DataType::Boolean => {
            let value = array.as_boolean().value(row);
            match target {
                TypeDesc::Bool => Ok(Value::Bool(value)),
                TypeDesc::UInt8 => Ok(Value::UInt8(u8::from(value))),
                _ => Err(incompatible(source, target)),
            }
        }
        DataType::UInt8 => integer(
            i128::from(array.as_primitive::<UInt8Type>().value(row)),
            source,
            target,
        ),
        DataType::UInt16 => integer(
            i128::from(array.as_primitive::<UInt16Type>().value(row)),
            source,
            target,
        ),
        DataType::UInt32 => integer(
            i128::from(array.as_primitive::<UInt32Type>().value(row)),
            source,
            target,
        ),
        DataType::UInt64 => integer(
            i128::from(array.as_primitive::<UInt64Type>().value(row)),
            source,
            target,
        ),
        DataType::Int8 => integer(
            i128::from(array.as_primitive::<Int8Type>().value(row)),
            source,
            target,
        ),
        DataType::Int16 => integer(
            i128::from(array.as_primitive::<Int16Type>().value(row)),
            source,
            target,
        ),
        DataType::Int32 => integer(
            i128::from(array.as_primitive::<Int32Type>().value(row)),
            source,
            target,
        ),
        DataType::Int64 => integer(
            i128::from(array.as_primitive::<Int64Type>().value(row)),
            source,
            target,
        ),
        DataType::Float32 => {
            let value = array.as_primitive::<Float32Type>().value(row);
            match target {
                TypeDesc::Float32 => Ok(Value::Float32(value)),
                TypeDesc::Float64 => Ok(Value::Float64(f64::from(value))),
                _ => Err(incompatible(source, target)),
            }
        }
        DataType::Float64 => {
            let value = array.as_primitive::<Float64Type>().value(row);
            float64(value, source, target)
        }
        DataType::Utf8 => octets(
            array.as_string::<i32>().value(row).as_bytes(),
            source,
            target,
        ),
        DataType::Binary => octets(array.as_binary::<i32>().value(row), source, target),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => {
            let nanos = array.as_primitive::<TimestampNanosecondType>().value(row);
            instant(nanos, source, target)
        }
        DataType::List(_) => {
            let array = array.as_list::<i32>();
            let offset = array.value_offsets()[row];
            let end = row
                .checked_add(1)
                .assured("each Arrow row has an ending offset");
            let offset_end = array.value_offsets()[end];
            let from = usize::try_from(offset).assured("Arrow list offsets are nonnegative");
            let to = usize::try_from(offset_end).assured("Arrow list offsets are nonnegative");
            list(array.values().as_ref(), from..to, source, target)
        }
        DataType::FixedSizeList(_, _) => {
            let array = array.as_fixed_size_list();
            let from = usize::try_from(array.value_offset(row))
                .assured("Arrow fixed-size list offsets are nonnegative");
            let length = usize::try_from(array.value_length())
                .assured("Arrow fixed-size list lengths are nonnegative");
            let to = from
                .checked_add(length)
                .assured("the list fits the child array");
            list(array.values().as_ref(), from..to, source, target)
        }
        _ => Err(incompatible(source, target)),
    }
}

#[cfg_attr(
    nervix_lint,
    nervix::dispatch(
        reason = "the immutable Arrow decimal array supplies its declared type and unscaled \
                  integer"
    )
)]
fn decimal(
    array: &dyn Array,
    row: usize,
    target: &TypeDesc,
) -> error_stack::Result<Value, RefusedValue> {
    let source = array.data_type();
    let decimal_type = DecimalType::of_arrow(source).ok_or_else(|| incompatible(source, target))?;
    let unscaled = match decimal_type.width() {
        DecimalWidth::Bits128 => i256::from_i128(array.as_primitive::<Decimal128Type>().value(row)),
        DecimalWidth::Bits256 => array.as_primitive::<Decimal256Type>().value(row),
    };
    let digits =
        |precision: u8, scale: u8| DecimalDigits::new(u64::from(precision), u64::from(scale));
    let (destination, size) = match target {
        TypeDesc::Decimal {
            precision,
            scale,
            size,
        } => (digits(*precision, *scale), *size),
        TypeDesc::Decimal32 { scale } => (digits(DECIMAL32_PRECISION, *scale), DecimalSize::Bits32),
        TypeDesc::Decimal64 { scale } => (digits(DECIMAL64_PRECISION, *scale), DecimalSize::Bits64),
        TypeDesc::Decimal128 { scale } => {
            (digits(DECIMAL128_PRECISION, *scale), DecimalSize::Bits128)
        }
        TypeDesc::Decimal256 { scale } => {
            (digits(DECIMAL256_PRECISION, *scale), DecimalSize::Bits256)
        }
        _ => return Err(incompatible(source, target)),
    };
    let range = || RefusedValue::Range {
        target: target.clone(),
    };
    let destination = destination.change_context_lazy(range)?;
    let value = DecimalValue::new(unscaled, decimal_type.digits()).change_context_lazy(range)?;
    let scaled = match value.rescale(destination) {
        Ok(scaled) => scaled,
        Err(error @ DecimalRescaleRefusal::LostDigit { .. }) => {
            return Err(Report::new(error).change_context(RefusedValue::Precision {
                target: target.clone(),
            }));
        }
        Err(error @ DecimalRescaleRefusal::TooManyDigits { .. }) => {
            return Err(Report::new(error).change_context(range()));
        }
    };
    let signed = || scaled.unscaled_i128().ok_or_else(|| Report::new(range()));
    let value = match size {
        DecimalSize::Bits32 => {
            Value::Decimal32(i32::try_from(signed()?).change_context_lazy(range)?)
        }
        DecimalSize::Bits64 => {
            Value::Decimal64(i64::try_from(signed()?).change_context_lazy(range)?)
        }
        DecimalSize::Bits128 => Value::Decimal128(signed()?),
        DecimalSize::Bits256 => Value::Decimal256(scaled.unscaled().to_le_bytes()),
    };
    Ok(value)
}

fn incompatible(source: &DataType, target: &TypeDesc) -> Report<RefusedValue> {
    Report::new(RefusedValue::Incompatible {
        source_type: source.clone(),
        target: target.clone(),
    })
}

fn integer(
    number: i128,
    source: &DataType,
    target: &TypeDesc,
) -> error_stack::Result<Value, RefusedValue> {
    let converted = match target {
        TypeDesc::UInt8 => u8::try_from(number).map(Value::UInt8),
        TypeDesc::UInt16 => u16::try_from(number).map(Value::UInt16),
        TypeDesc::UInt32 => u32::try_from(number).map(Value::UInt32),
        TypeDesc::UInt64 => u64::try_from(number).map(Value::UInt64),
        TypeDesc::UInt128 => u128::try_from(number).map(Value::UInt128),
        TypeDesc::Int8 => i8::try_from(number).map(Value::Int8),
        TypeDesc::Int16 => i16::try_from(number).map(Value::Int16),
        TypeDesc::Int32 => i32::try_from(number).map(Value::Int32),
        TypeDesc::Int64 => i64::try_from(number).map(Value::Int64),
        TypeDesc::Int128 => return Ok(Value::Int128(number)),
        _ => return Err(incompatible(source, target)),
    };
    converted.change_context_lazy(|| RefusedValue::Range {
        target: target.clone(),
    })
}

fn float64(
    value: f64,
    source: &DataType,
    target: &TypeDesc,
) -> error_stack::Result<Value, RefusedValue> {
    match target {
        TypeDesc::Float64 => Ok(Value::Float64(value)),
        TypeDesc::Float32 => {
            let narrower: f32 = value.approx_into();
            if f64::from(narrower).to_bits() != value.to_bits() {
                return Err(Report::new(RefusedValue::Precision {
                    target: target.clone(),
                }));
            }
            Ok(Value::Float32(narrower))
        }
        _ => Err(incompatible(source, target)),
    }
}

fn octets(
    bytes: &[u8],
    source: &DataType,
    target: &TypeDesc,
) -> error_stack::Result<Value, RefusedValue> {
    match target {
        TypeDesc::String => Ok(Value::String(bytes.to_vec())),
        TypeDesc::FixedString { length } if *length == bytes.len() => {
            Ok(Value::FixedString(bytes.to_vec()))
        }
        TypeDesc::FixedString { length } => Err(Report::new(RefusedValue::FixedStringWidth {
            actual: bytes.len(),
            expected: *length,
        })),
        _ => Err(incompatible(source, target)),
    }
}

fn instant(
    nanos: i64,
    source: &DataType,
    target: &TypeDesc,
) -> error_stack::Result<Value, RefusedValue> {
    let precision = match target {
        TypeDesc::DateTime64 { precision, .. } => *precision,
        TypeDesc::DateTime { .. } => 0,
        _ => return Err(incompatible(source, target)),
    };
    let digits = NANOSECOND_DIGITS
        .checked_sub(precision)
        .ok_or(RefusedValue::TimestampPrecision { precision })?;
    let divisor = 10_i64.pow(u32::from(digits));
    if nanos % divisor != 0 {
        return Err(Report::new(RefusedValue::Precision {
            target: target.clone(),
        }));
    }
    let ticks = nanos / divisor;
    if let TypeDesc::DateTime { .. } = target {
        let ticks = u32::try_from(ticks).change_context_lazy(|| RefusedValue::Range {
            target: target.clone(),
        })?;
        return Ok(Value::DateTime(ticks));
    }
    Ok(Value::DateTime64(ticks))
}

fn list(
    elements: &dyn Array,
    indexes: std::ops::Range<usize>,
    source: &DataType,
    target: &TypeDesc,
) -> error_stack::Result<Value, RefusedValue> {
    let TypeDesc::Array(element_type) = target else {
        return Err(incompatible(source, target));
    };
    let mut values = Vec::with_capacity(indexes.len());
    for element in indexes {
        values.push(mapped_value(elements, element, element_type)?);
    }
    Ok(Value::Array(values))
}
