//! Decimal column conversions use the same fixed-digit values at both storage widths.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The column kernels for casts to and from a decimal, with a failure for each
//!   value that cannot be converted.
//! - **Depends on.** The decimal value owner for exact rescaling and Arrow for column storage.
//! - **Must not know.** The program, the operator's source span or where a row error goes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{fmt::Write as _, num::NonZeroUsize};

use arrow_array::{
    Array, ArrowPrimitiveType, PrimitiveArray,
    types::{
        Decimal128Type, Decimal256Type, DecimalType as ArrowDecimal, Float32Type, Float64Type,
        Int8Type, Int16Type, Int32Type, Int64Type, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
    },
};
use arrow_buffer::BooleanBuffer;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_approx_into::ApproxInto as _;
use nervix_models::{
    DecimalDigits, DecimalFixedPointScale, DecimalRescaleRefusal, DecimalType, DecimalValue,
    DecimalWidth, FixedPointBounds, i256,
};

use super::{
    ConversionDefect, Converted, Disclosure, ShownNumber, ShownText,
    text::{self, ReadText as _},
    unsupported,
};
use crate::{
    batch::TypedArray,
    decimal::column_digits,
    error::RuntimeError,
    ir::RegisterType,
    numeric::{Checked, DecimalRounding as _},
};

pub(super) fn column<T: ArrowDecimal>(
    values: PrimitiveArray<T>,
    decimal: DecimalType,
    failed: Option<BooleanBuffer>,
) -> Converted
where
    TypedArray: From<PrimitiveArray<T>>,
{
    let scale = i8::try_from(decimal.scale()).assured("a decimal scale fits Arrow's scale");
    let column = values
        .with_precision_and_scale(decimal.precision(), scale)
        .verified("the storage width is selected from the validated precision");
    Converted {
        column: column.into(),
        failed,
    }
}

pub(crate) fn literal(value: DecimalValue) -> TypedArray {
    let decimal = DecimalType::from(value.digits());
    match value.digits().width() {
        DecimalWidth::Bits128 => {
            column(
                PrimitiveArray::<Decimal128Type>::from_value(narrow(value), 1),
                decimal,
                None,
            )
            .column
        }
        DecimalWidth::Bits256 => {
            column(
                PrimitiveArray::<Decimal256Type>::from_value(value.unscaled(), 1),
                decimal,
                None,
            )
            .column
        }
    }
}

pub(super) fn narrow(value: DecimalValue) -> i128 {
    value
        .unscaled()
        .to_i128()
        .verified("a decimal of at most 38 digits fits i128")
}

pub(super) fn cast_to<S: ArrowPrimitiveType>(
    values: &PrimitiveArray<S>,
    decimal: DecimalType,
    mut cast: impl FnMut(S::Native, DecimalDigits) -> Option<DecimalValue>,
) -> Converted {
    let digits = decimal.digits();
    match decimal.width() {
        DecimalWidth::Bits128 => {
            let checked = Checked::<Decimal128Type>::of_values(values, |value| {
                cast(value, digits).map(narrow)
            });
            column(checked.column, decimal, checked.failed.into_bitmap())
        }
        DecimalWidth::Bits256 => {
            let checked = Checked::<Decimal256Type>::of_values(values, |value| {
                cast(value, digits).map(DecimalValue::unscaled)
            });
            column(checked.column, decimal, checked.failed.into_bitmap())
        }
    }
}

pub(super) fn cast_from<S: ArrowDecimal>(
    values: &PrimitiveArray<S>,
    widen: fn(S::Native) -> i256,
    target: RegisterType,
    rows_per_value: NonZeroUsize,
) -> error_stack::Result<Converted, RuntimeError> {
    let digits = column_digits(values);
    let value = |raw| decimal_value(widen(raw), digits);
    let converted = match target {
        RegisterType::Decimal(decimal) => cast_to(values, decimal, |raw, target| {
            value(raw).rescale(target).ok()
        }),
        RegisterType::UInt8 => to_integer::<S, UInt8Type>(values, value, digits),
        RegisterType::Int8 => to_integer::<S, Int8Type>(values, value, digits),
        RegisterType::UInt16 => to_integer::<S, UInt16Type>(values, value, digits),
        RegisterType::Int16 => to_integer::<S, Int16Type>(values, value, digits),
        RegisterType::UInt32 => to_integer::<S, UInt32Type>(values, value, digits),
        RegisterType::Int32 => to_integer::<S, Int32Type>(values, value, digits),
        RegisterType::UInt64 => to_integer::<S, UInt64Type>(values, value, digits),
        RegisterType::Int64 => to_integer::<S, Int64Type>(values, value, digits),
        RegisterType::Float32 => {
            Converted::checked(Checked::<Float32Type>::of_values(values, |raw| {
                f32::read_text(&value(raw).to_string()).ok()
            }))
        }
        RegisterType::Float64 => {
            let closest = ClosestFloat::new(digits);
            Converted::checked(Checked::<Float64Type>::of_values(values, |raw| {
                closest.convert(widen(raw))
            }))
        }
        RegisterType::Utf8 => Converted::unfailed(text::write_column(
            values.len(),
            values.iter().map(|raw| raw.map(value)),
            rows_per_value,
            |value, text| write!(text, "{value}").assured("writing into a String succeeds"),
        )?),
        RegisterType::Boolean
        | RegisterType::Datetime
        | RegisterType::Binary
        | RegisterType::Duration
        | RegisterType::Generic => return Err(unsupported(values.data_type().clone(), target)),
    };
    Ok(converted)
}

pub(super) fn defect<S: ArrowDecimal>(
    values: &PrimitiveArray<S>,
    widen: fn(S::Native) -> i256,
    target: RegisterType,
    row: usize,
    disclosure: Disclosure,
) -> ConversionDefect {
    let digits = column_digits(values);
    let value = decimal_value(widen(values.value(row)), digits);
    let number = disclosure.show(|| ShownNumber::Written(ShownText::of(&value.to_string())));
    match target {
        RegisterType::Decimal(target)
            if matches!(
                value.rescale(target.digits()),
                Err(DecimalRescaleRefusal::LostDigit { .. })
            ) =>
        {
            ConversionDefect::FractionalDigitWouldBeLost { number }
        }
        RegisterType::UInt8
        | RegisterType::Int8
        | RegisterType::UInt16
        | RegisterType::Int16
        | RegisterType::UInt32
        | RegisterType::Int32
        | RegisterType::UInt64
        | RegisterType::Int64
            if matches!(
                value.rescale(whole_digits(digits)),
                Err(DecimalRescaleRefusal::LostDigit { .. })
            ) =>
        {
            ConversionDefect::NotWholeNumber { number }
        }
        _ => ConversionDefect::NumberDoesNotFit { number },
    }
}

fn decimal_value(unscaled: i256, digits: DecimalDigits) -> DecimalValue {
    DecimalValue::new(unscaled, digits)
        .verified("a valid VM decimal lane holds a value within its declared precision")
}

/// Converts values of some digits to the `F64` closest to each, prepared once for every value.
#[derive(Debug, Clone, Copy)]
pub struct ClosestFloat {
    digits: DecimalDigits,
    /// How many units of the last digit make one, where an `F64` holds that number exactly.
    units_of_one: Option<f64>,
}

impl ClosestFloat {
    pub fn new(digits: DecimalDigits) -> Self {
        Self {
            digits,
            units_of_one: f64::EXACT_POWERS_OF_TEN
                .get(usize::from(digits.scale()))
                .copied(),
        }
    }

    /// The `F64` closest to the value of `unscaled` units.
    ///
    /// An `F64` holds the units of most amounts exactly, and the units of one as well. Dividing one
    /// by the other rounds once, to the closest `F64`. Any other value is read from its text.
    pub fn convert(&self, unscaled: i256) -> Option<f64> {
        if let Some(units_of_one) = self.units_of_one
            && let Some(units) = exact_float(unscaled)
        {
            return Some(units / units_of_one);
        }
        f64::read_text(&decimal_value(unscaled, self.digits).to_string()).ok()
    }

    /// The finite `F64` closest to a valid decimal's 256-bit unscaled value.
    #[inline]
    pub fn convert_f64(&self, unscaled: i256) -> f64 {
        self.convert(unscaled)
            .assured("every valid 76-digit decimal lies within F64's normal range")
    }

    /// The finite `F64` closest to a valid 128-bit decimal's unscaled value.
    #[inline]
    pub fn convert_i128(&self, unscaled: i128) -> f64 {
        self.convert_f64(i256::from_i128(unscaled))
    }
}

/// `integer` as an `F64`, where it is no farther from zero than the integers an `F64` holds without
/// a gap.
fn exact_float(integer: i256) -> Option<f64> {
    let integer = i64::try_from(integer.to_i128()?).ok()?;
    if integer.unsigned_abs() > 1 << f64::MANTISSA_DIGITS {
        return None;
    }
    Some(integer.approx_into())
}

fn whole_digits(digits: DecimalDigits) -> DecimalDigits {
    DecimalDigits::new(u64::from(digits.precision()), 0)
        .assured("zero scale is valid for every decimal precision")
}

fn to_integer<S, T>(
    values: &PrimitiveArray<S>,
    value: impl Fn(S::Native) -> DecimalValue,
    _digits: DecimalDigits,
) -> Converted
where
    S: ArrowPrimitiveType,
    T: ArrowPrimitiveType,
    T::Native: TryFrom<i128>,
    TypedArray: From<PrimitiveArray<T>>,
{
    let bounds = FixedPointBounds::new(i128::MIN, i128::MAX);
    Converted::checked(Checked::<T>::of_values(values, |raw| {
        let integer = value(raw)
            .to_fixed_point(DecimalFixedPointScale::ZERO, bounds)
            .ok()?;
        T::Native::try_from(integer).ok()
    }))
}
