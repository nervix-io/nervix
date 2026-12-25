//! The conversions of numbers, `BOOL` and `DATETIME` values.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The `CAST` rules of every numeric, `BOOL` and `DATETIME` operand: the integer range
//!   checks, the whole-number checks of a float, the closest-value rule and range of a float
//!   result, the 0-and-1 rule of `BOOL`, and the count of nanoseconds a `DATETIME` is.
//! - **Depends on.** Arrow arrays, the checked lanes of the numeric kernels, the rounding and
//!   failing conversions between integers and floats, and the text writers of this module's
//!   parent for `STRING` results.
//! - **Must not know.** Text reading, programs, registers, spans, or how a failed row is reported.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{fmt::Write as _, num::NonZeroUsize};

use arrow_array::{
    Array, ArrowPrimitiveType, BooleanArray, PrimitiveArray, TimestampNanosecondArray,
    types::{
        Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type,
        TimestampNanosecondType, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
    },
};
use arrow_buffer::{BooleanBuffer, NullBuffer, ScalarBuffer};
use meticulous::ResultExt as _;
use nervix_approx_into::{ApproxInto as _, CheckedApproxFrom};
use nervix_models::DecimalValue;

use super::{
    ConversionDefect, Converted, Disclosure, ShownInstant, ShownNumber, decimal, text, unsupported,
};
use crate::{
    batch::TypedArray,
    error::RuntimeError,
    ir::RegisterType,
    numeric::{Checked, Lanes},
};

#[cfg(kani)]
mod kani_proofs;

/// An integer type a conversion reads. Every one widens to `i128` without loss, which every
/// integer type converts from, so one range check serves every pair of integer types.
pub(super) trait SourceInteger: Copy + PartialEq + Into<i128> + itoa::Integer {
    const ZERO: Self;
    const ONE: Self;

    /// The closest `F32`, which every integer has.
    fn closest_f32(self) -> f32;

    /// The closest `F64`, which every integer has.
    fn closest_f64(self) -> f64;
}

macro_rules! source_integers {
    ($($integer:ty => $to_f32:expr, $to_f64:expr;)+) => {
        $(
            impl SourceInteger for $integer {
                #[cfg_attr(
                    nervix_lint,
                    nervix::constant(
                        fixed,
                        reason = "zero, the number the conversion tables read as false and \
                                  write for false"
                    )
                )]
                const ZERO: Self = 0;
                #[cfg_attr(
                    nervix_lint,
                    nervix::constant(
                        fixed,
                        reason = "one, the number the conversion tables read as true and write \
                                  for true"
                    )
                )]
                const ONE: Self = 1;

                fn closest_f32(self) -> f32 {
                    $to_f32(self)
                }

                fn closest_f64(self) -> f64 {
                    $to_f64(self)
                }
            }
        )+
    };
}

source_integers! {
    u8 => f32::from, f64::from;
    i8 => f32::from, f64::from;
    u16 => f32::from, f64::from;
    i16 => f32::from, f64::from;
    u32 => |value: u32| value.approx_into(), f64::from;
    i32 => |value: i32| value.approx_into(), f64::from;
    u64 => |value: u64| value.approx_into(), |value: u64| value.approx_into();
    i64 => |value: i64| value.approx_into(), |value: i64| value.approx_into();
}

/// A float type a conversion reads.
pub(super) trait SourceFloat: Copy + PartialEq + std::fmt::Display {
    const ZERO: Self;
    const ONE: Self;

    /// Whether the value is finite and has no fraction. NaN and the infinities are not whole.
    fn is_whole(self) -> bool;

    /// The closest `F32`, and whether it fails: a finite value too large for `F32`, and a nonzero
    /// value whose closest `F32` is zero.
    fn narrowed(self) -> (f32, bool);

    /// The same value as an `F64`, which holds every `F32` exactly.
    fn widened(self) -> f64;

    fn shown(self) -> ShownNumber;
}

impl SourceFloat for f32 {
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "zero, the number the conversion tables read as false and write for false"
        )
    )]
    const ZERO: Self = 0.0;
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "one, the number the conversion tables read as true and write for true"
        )
    )]
    const ONE: Self = 1.0;

    fn is_whole(self) -> bool {
        self.is_finite() && self.trunc() == self
    }

    fn narrowed(self) -> (f32, bool) {
        (self, false)
    }

    fn widened(self) -> f64 {
        f64::from(self)
    }

    fn shown(self) -> ShownNumber {
        ShownNumber::Float32(self)
    }
}

impl SourceFloat for f64 {
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "zero, the number the conversion tables read as false and write for false"
        )
    )]
    const ZERO: Self = 0.0;
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "one, the number the conversion tables read as true and write for true"
        )
    )]
    const ONE: Self = 1.0;

    fn is_whole(self) -> bool {
        self.is_finite() && self.trunc() == self
    }

    fn narrowed(self) -> (f32, bool) {
        let narrowed: f32 = self.approx_into();
        let overflowed = narrowed.is_infinite() && self.is_finite();
        let underflowed = narrowed == 0.0 && self != 0.0;
        (narrowed, overflowed || underflowed)
    }

    fn widened(self) -> f64 {
        self
    }

    fn shown(self) -> ShownNumber {
        ShownNumber::Float64(self)
    }
}

/// Converts the integers of `values` to `target`.
pub(super) fn from_integer<S>(
    values: &PrimitiveArray<S>,
    target: RegisterType,
    rows_per_value: NonZeroUsize,
) -> error_stack::Result<Converted, RuntimeError>
where
    S: ArrowPrimitiveType,
    S::Native: SourceInteger,
{
    let converted = match target {
        RegisterType::UInt8 => integer_to_integer::<S, UInt8Type>(values),
        RegisterType::Int8 => integer_to_integer::<S, Int8Type>(values),
        RegisterType::UInt16 => integer_to_integer::<S, UInt16Type>(values),
        RegisterType::Int16 => integer_to_integer::<S, Int16Type>(values),
        RegisterType::UInt32 => integer_to_integer::<S, UInt32Type>(values),
        RegisterType::Int32 => integer_to_integer::<S, Int32Type>(values),
        RegisterType::UInt64 => integer_to_integer::<S, UInt64Type>(values),
        RegisterType::Int64 => integer_to_integer::<S, Int64Type>(values),
        RegisterType::Float32 => {
            Converted::unfailed(values.unary::<_, Float32Type>(SourceInteger::closest_f32))
        }
        RegisterType::Float64 => {
            Converted::unfailed(values.unary::<_, Float64Type>(SourceInteger::closest_f64))
        }
        RegisterType::Boolean => to_boolean(
            values.values(),
            values.nulls(),
            |value| value == S::Native::ZERO,
            |value| value == S::Native::ONE,
        ),
        RegisterType::Datetime => integer_to_instant(values),
        RegisterType::Utf8 => Converted::unfailed(text::write_integers(values, rows_per_value)?),
        RegisterType::Decimal(target) => decimal::cast_to(values, target, |value, digits| {
            DecimalValue::from_integer(value.into(), digits).ok()
        }),
        RegisterType::Binary | RegisterType::Duration | RegisterType::Generic => {
            return Err(unsupported(values.data_type().clone(), target));
        }
    };
    Ok(converted)
}

/// Converts the floats of `values` to `target`.
pub(super) fn from_float<S>(
    values: &PrimitiveArray<S>,
    target: RegisterType,
    rows_per_value: NonZeroUsize,
) -> error_stack::Result<Converted, RuntimeError>
where
    S: ArrowPrimitiveType,
    S::Native: SourceFloat,
    u8: CheckedApproxFrom<S::Native>,
    i8: CheckedApproxFrom<S::Native>,
    u16: CheckedApproxFrom<S::Native>,
    i16: CheckedApproxFrom<S::Native>,
    u32: CheckedApproxFrom<S::Native>,
    i32: CheckedApproxFrom<S::Native>,
    u64: CheckedApproxFrom<S::Native>,
    i64: CheckedApproxFrom<S::Native>,
{
    let converted = match target {
        RegisterType::UInt8 => float_to_integer::<S, UInt8Type>(values),
        RegisterType::Int8 => float_to_integer::<S, Int8Type>(values),
        RegisterType::UInt16 => float_to_integer::<S, UInt16Type>(values),
        RegisterType::Int16 => float_to_integer::<S, Int16Type>(values),
        RegisterType::UInt32 => float_to_integer::<S, UInt32Type>(values),
        RegisterType::Int32 => float_to_integer::<S, Int32Type>(values),
        RegisterType::UInt64 => float_to_integer::<S, UInt64Type>(values),
        RegisterType::Int64 => float_to_integer::<S, Int64Type>(values),
        RegisterType::Float32 => {
            let lanes = Lanes::unary(values.values(), SourceFloat::narrowed);
            Converted::checked(Checked::<Float32Type>::from_lanes(
                lanes,
                values.nulls().cloned(),
            ))
        }
        RegisterType::Float64 => {
            Converted::unfailed(values.unary::<_, Float64Type>(SourceFloat::widened))
        }
        RegisterType::Boolean => to_boolean(
            values.values(),
            values.nulls(),
            |value| value == S::Native::ZERO,
            |value| value == S::Native::ONE,
        ),
        RegisterType::Datetime => {
            let lanes = Lanes::unary(values.values(), whole_number::<S::Native, i64>);
            let checked =
                Checked::<TimestampNanosecondType>::from_lanes(lanes, values.nulls().cloned());
            utc_instants(checked)
        }
        RegisterType::Utf8 => Converted::unfailed(text::write_floats(values, rows_per_value)?),
        RegisterType::Decimal(target) => {
            let mut written = String::new();
            decimal::cast_to(values, target, |value, digits| {
                if !value.widened().is_finite() {
                    return None;
                }
                written.clear();
                write!(written, "{value}").assured("writing into a String succeeds");
                DecimalValue::read_round_half_away(&written, digits).ok()
            })
        }
        RegisterType::Binary | RegisterType::Duration | RegisterType::Generic => {
            return Err(unsupported(values.data_type().clone(), target));
        }
    };
    Ok(converted)
}

/// Converts the `BOOL` values of `values` to `target`: `false` as 0 and `true` as 1.
pub(super) fn from_boolean(
    values: &BooleanArray,
    target: RegisterType,
    rows_per_value: NonZeroUsize,
) -> error_stack::Result<Converted, RuntimeError> {
    let converted = match target {
        RegisterType::UInt8 => boolean_to_number::<UInt8Type>(values),
        RegisterType::Int8 => boolean_to_number::<Int8Type>(values),
        RegisterType::UInt16 => boolean_to_number::<UInt16Type>(values),
        RegisterType::Int16 => boolean_to_number::<Int16Type>(values),
        RegisterType::UInt32 => boolean_to_number::<UInt32Type>(values),
        RegisterType::Int32 => boolean_to_number::<Int32Type>(values),
        RegisterType::UInt64 => boolean_to_number::<UInt64Type>(values),
        RegisterType::Int64 => boolean_to_number::<Int64Type>(values),
        RegisterType::Float32 => boolean_to_number::<Float32Type>(values),
        RegisterType::Float64 => boolean_to_number::<Float64Type>(values),
        RegisterType::Utf8 => Converted::unfailed(text::write_booleans(values, rows_per_value)?),
        RegisterType::Boolean
        | RegisterType::Datetime
        | RegisterType::Binary
        | RegisterType::Duration
        | RegisterType::Decimal(_)
        | RegisterType::Generic => {
            return Err(unsupported(values.data_type().clone(), target));
        }
    };
    Ok(converted)
}

/// Converts the instants of `values` to `target`, as their count of nanoseconds since
/// `1970-01-01T00:00:00Z`.
pub(super) fn from_instant(
    values: &TimestampNanosecondArray,
    target: RegisterType,
    rows_per_value: NonZeroUsize,
) -> error_stack::Result<Converted, RuntimeError> {
    let converted = match target {
        RegisterType::UInt8 => integer_to_integer::<TimestampNanosecondType, UInt8Type>(values),
        RegisterType::Int8 => integer_to_integer::<TimestampNanosecondType, Int8Type>(values),
        RegisterType::UInt16 => integer_to_integer::<TimestampNanosecondType, UInt16Type>(values),
        RegisterType::Int16 => integer_to_integer::<TimestampNanosecondType, Int16Type>(values),
        RegisterType::UInt32 => integer_to_integer::<TimestampNanosecondType, UInt32Type>(values),
        RegisterType::Int32 => integer_to_integer::<TimestampNanosecondType, Int32Type>(values),
        RegisterType::UInt64 => integer_to_integer::<TimestampNanosecondType, UInt64Type>(values),
        RegisterType::Int64 => integer_to_integer::<TimestampNanosecondType, Int64Type>(values),
        RegisterType::Float32 => {
            Converted::unfailed(values.unary::<_, Float32Type>(SourceInteger::closest_f32))
        }
        RegisterType::Float64 => {
            Converted::unfailed(values.unary::<_, Float64Type>(SourceInteger::closest_f64))
        }
        RegisterType::Utf8 => Converted::unfailed(text::write_instants(values, rows_per_value)?),
        RegisterType::Boolean
        | RegisterType::Datetime
        | RegisterType::Binary
        | RegisterType::Duration
        | RegisterType::Decimal(_)
        | RegisterType::Generic => {
            return Err(unsupported(values.data_type().clone(), target));
        }
    };
    Ok(converted)
}

/// Why an integer did not convert: whatever its target, an integer that does not convert is
/// one the target cannot hold.
pub(super) fn integer_defect<N: SourceInteger>(
    value: N,
    disclosure: Disclosure,
) -> ConversionDefect {
    ConversionDefect::NumberDoesNotFit {
        number: disclosure.show(|| ShownNumber::integer(value.into())),
    }
}

/// Why a float did not convert to `target`: a finite fraction where an integer type or `DATETIME`
/// needs a whole number, and otherwise a value the target cannot hold.
pub(super) fn float_defect<N: SourceFloat>(
    value: N,
    target: RegisterType,
    disclosure: Disclosure,
) -> ConversionDefect {
    let number = disclosure.show(|| value.shown());
    let needs_whole_number = !matches!(
        target,
        RegisterType::Float32
            | RegisterType::Float64
            | RegisterType::Boolean
            | RegisterType::Decimal(_)
    );
    // A NaN or an infinity is not finite, so it fails as a value the target cannot hold.
    let fraction = value.widened().is_finite() && !value.is_whole();
    if needs_whole_number && fraction {
        ConversionDefect::NotWholeNumber { number }
    } else {
        ConversionDefect::NumberDoesNotFit { number }
    }
}

/// Why an instant did not convert: its count of nanoseconds does not fit the integer target.
pub(super) fn instant_defect(nanoseconds: i64, disclosure: Disclosure) -> ConversionDefect {
    ConversionDefect::InstantDoesNotFit {
        instant: disclosure.show(|| ShownInstant::Nanoseconds(nanoseconds)),
    }
}

/// Each integer of `values` in the integer type `T`, failing where `T` cannot hold it.
fn integer_to_integer<S, T>(values: &PrimitiveArray<S>) -> Converted
where
    S: ArrowPrimitiveType,
    S::Native: SourceInteger,
    T: ArrowPrimitiveType,
    T::Native: TryFrom<i128>,
    TypedArray: From<PrimitiveArray<T>>,
{
    let lanes = Lanes::unary(
        values.values(),
        |value: S::Native| match T::Native::try_from(value.into()) {
            Ok(converted) => (converted, false),
            Err(_) => (T::Native::default(), true),
        },
    );
    Converted::checked(Checked::<T>::from_lanes(lanes, values.nulls().cloned()))
}

/// Each float of `values` in the integer type `T`, failing for a fraction, NaN, an infinity and a
/// value outside `T`'s range.
fn float_to_integer<S, T>(values: &PrimitiveArray<S>) -> Converted
where
    S: ArrowPrimitiveType,
    S::Native: SourceFloat,
    T: ArrowPrimitiveType,
    T::Native: CheckedApproxFrom<S::Native>,
    TypedArray: From<PrimitiveArray<T>>,
{
    let lanes = Lanes::unary(values.values(), whole_number::<S::Native, T::Native>);
    Converted::checked(Checked::<T>::from_lanes(lanes, values.nulls().cloned()))
}

/// `value` as the integer `I`, and whether it fails: unless it is whole and inside `I`'s range.
fn whole_number<F: SourceFloat, I: CheckedApproxFrom<F> + Default>(value: F) -> (I, bool) {
    if !value.is_whole() {
        return (I::default(), true);
    }
    // A whole value has no fraction the conversion could discard, so it converts exactly.
    match I::checked_approx_from(value) {
        Some(converted) => (converted, false),
        None => (I::default(), true),
    }
}

/// Each integer of `values` as the instant that many nanoseconds after `1970-01-01T00:00:00Z`,
/// failing where the count does not fit the signed 64-bit range a `DATETIME` holds.
fn integer_to_instant<S>(values: &PrimitiveArray<S>) -> Converted
where
    S: ArrowPrimitiveType,
    S::Native: SourceInteger,
{
    let lanes = Lanes::unary(values.values(), |value: S::Native| {
        match i64::try_from(value.into()) {
            Ok(nanoseconds) => (nanoseconds, false),
            Err(_) => (0, true),
        }
    });
    utc_instants(Checked::<TimestampNanosecondType>::from_lanes(
        lanes,
        values.nulls().cloned(),
    ))
}

/// Checked counts of nanoseconds as a `DATETIME` column, which carries the UTC offset.
pub(super) fn utc_instants(checked: Checked<TimestampNanosecondType>) -> Converted {
    Converted {
        column: TypedArray::Datetime(checked.column.with_timezone_utc()),
        failed: checked.failed.into_bitmap(),
    }
}

/// Each value of `values` as `BOOL`: `false` where `is_zero` holds, `true` where `is_one` holds,
/// and a failure for every other value of a row that is not null.
fn to_boolean<N: Copy>(
    values: &[N],
    nulls: Option<&NullBuffer>,
    is_zero: impl Fn(N) -> bool,
    is_one: impl Fn(N) -> bool,
) -> Converted {
    let lanes = values.len();
    let ones = BooleanBuffer::collect_bool(lanes, |lane| is_one(values[lane]));
    let converts = BooleanBuffer::collect_bool(lanes, |lane| {
        let value = values[lane];
        is_zero(value) || is_one(value)
    });
    let failed = match nulls {
        Some(nulls) => nulls.inner() & &!&converts,
        None => !&converts,
    };
    if failed.count_set_bits() == 0 {
        return Converted::unfailed(BooleanArray::new(ones, nulls.cloned()));
    }
    let valid = match nulls {
        Some(nulls) => nulls.inner() & &converts,
        None => converts,
    };
    // A failed lane holds `false`, the default of `BOOL`, since only a value of 1 sets its bit.
    Converted {
        column: TypedArray::Boolean(BooleanArray::new(ones, Some(NullBuffer::new(valid)))),
        failed: Some(failed),
    }
}

/// Each `BOOL` of `values` as 0 or 1 in the numeric type `T`, which never fails.
fn boolean_to_number<T>(values: &BooleanArray) -> Converted
where
    T: ArrowPrimitiveType,
    T::Native: From<bool>,
    TypedArray: From<PrimitiveArray<T>>,
{
    let converted = values
        .values()
        .iter()
        .map(T::Native::from)
        .collect::<Vec<_>>();
    Converted::unfailed(PrimitiveArray::<T>::new(
        ScalarBuffer::from(converted),
        values.nulls().cloned(),
    ))
}
