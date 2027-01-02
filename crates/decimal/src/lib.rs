//! An exact decimal number with a fixed number of digits, as SQL's `DECIMAL(p, s)` and Arrow's
//! decimal types hold one: a whole number of units of its last digit, so that `19.99` is 1999
//! hundredths.
//!
//! A decimal declares its digits: how many it holds in total, its precision, from 1 to 76, and how
//! many of them come after the point, its scale, from 0 to its precision. Its value is the signed
//! whole number of those units, its unscaled value, whose magnitude has at most precision digits.
//! Up to 38 digits fit in 128 bits and up to 76 in 256, the two widths a value is stored in.
//!
//! Two decimals of different digits compare by the numbers they hold, exactly: `19.90` with two
//! digits after the point equals `19.9000` with four. A value moves to other digits where no digit
//! is lost, or rounded by the rule its caller names, and only where it still fits. Its canonical
//! text writes every digit after the point and no exponent, with a leading `-` below zero and no
//! negative zero: `19.90`, `-0.05`, `0.00`.
//!
//! Two decimals add, subtract, multiply and divide into a result whose digits follow from theirs,
//! so that `19.99` times `0.0825` is exactly `1.649175`. Only a quotient cuts digits. A result with
//! more digits than its rule gives it is no result, and is never shortened to one.
//!
//! Layer: primitives.
//!
//! - **Owns.** The bounds of a decimal's digits and the width its value is stored in; the value and
//!   whether it fits its digits; the exact comparison of two values of any digits; the exact change
//!   of a value to other digits, and the rounded one; the digits and the value of a sum, a
//!   difference, a product, a quotient and a remainder; rounding by each rule, and the sign; the
//!   exact reading of a coefficient and scale or decimal text; rounding decimal text to a fixed
//!   scale; canonical text; and the little-endian two's complement bytes of its unscaled value.
//! - **Depends on.** Arrow's 256-bit integer, its decimal bounds, its check of a value's digits and
//!   its decimal formatting, bnum's 512-bit integer, and bigdecimal's reading of decimal text.
//! - **Must not know.** Anything in Nervix: no Model, type name, codec, wire format, VM or client. A
//!   caller decides what a refusal means for the value it carries.

#![cfg_attr(
    nervix_lint,
    nervix::layer(primitives, reason = "owns the primitives boundary declared above")
)]

use std::{cmp::Ordering, fmt, str::FromStr as _};

pub use arrow_buffer::i256;
use arrow_data::decimal::{format_decimal_str, is_validate_decimal256_precision};
use arrow_schema::{DECIMAL128_MAX_PRECISION, DECIMAL256_MAX_PRECISION};
use bigdecimal::{
    BigDecimal, RoundingMode,
    num_bigint::{BigInt, Sign},
    num_traits::Zero as _,
};
use meticulous::{OptionExt as _, ResultExt as _};
use thiserror::Error;

mod arithmetic;
mod rounding;
mod total;
mod unscaled;

pub use arithmetic::{Addition, Division, Multiplication, ProductRefusal, Remainder};
pub use rounding::{Rounding, RoundingRule, Signs};
pub use total::{DecimalDot, ExactTotal};
pub use unscaled::Unscaled;
use unscaled::{Alignment, Integer as _};

/// How many digits a decimal holds, its precision, and how many of them come after the point, its
/// scale.
///
/// The precision is 1 to [`DecimalDigits::MAX_PRECISION`] and the scale 0 to the precision. No
/// other pair can be built.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct DecimalDigits {
    precision: u8,
    scale: u8,
}

impl DecimalDigits {
    /// The most digits a decimal holds: the most Arrow's 256-bit decimal holds.
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "Arrow's 256-bit decimal holds at most 76 digits, which its \
                      DECIMAL256_MAX_PRECISION states"
        )
    )]
    pub const MAX_PRECISION: u8 = DECIMAL256_MAX_PRECISION;

    /// The most digits a value stored in 128 bits holds: the most Arrow's 128-bit decimal holds.
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "Arrow's 128-bit decimal holds at most 38 digits, which its \
                      DECIMAL128_MAX_PRECISION states"
        )
    )]
    pub const MAX_PRECISION_IN_128_BITS: u8 = DECIMAL128_MAX_PRECISION;

    /// The digits `precision` and `scale` name, or the bound the pair leaves.
    pub fn new(precision: u64, scale: u64) -> Result<Self, DigitsRefusal> {
        let in_range = u8::try_from(precision)
            .ok()
            .filter(|precision| (1..=Self::MAX_PRECISION).contains(precision));
        let Some(precision) = in_range else {
            return Err(DigitsRefusal::Precision { precision });
        };
        let within_precision = u8::try_from(scale).ok().filter(|scale| *scale <= precision);
        let Some(scale) = within_precision else {
            return Err(DigitsRefusal::Scale { precision, scale });
        };
        Ok(Self { precision, scale })
    }

    /// How many digits the decimal holds in total.
    pub const fn precision(self) -> u8 {
        self.precision
    }

    /// How many of its digits come after the point.
    pub const fn scale(self) -> u8 {
        self.scale
    }

    /// How many of its digits come before the point.
    pub fn whole_digits(self) -> u8 {
        self.precision
            .checked_sub(self.scale)
            .assured("a decimal scale never exceeds its precision")
    }

    /// The width a value of these digits is stored in.
    pub const fn width(self) -> DecimalWidth {
        if self.precision <= Self::MAX_PRECISION_IN_128_BITS {
            DecimalWidth::Bits128
        } else {
            DecimalWidth::Bits256
        }
    }
}

/// Why a precision and a scale name no decimal's digits.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "naming a decimal's digits is a pure check that refuses a pair with the bound it \
                  leaves"
    )
)]
pub enum DigitsRefusal {
    /// A precision outside 1 to 76.
    #[error(
        "precision {precision} is outside 1 to {max}, the digits a decimal holds",
        max = DecimalDigits::MAX_PRECISION
    )]
    Precision { precision: u64 },
    /// A scale above the precision.
    #[error(
        "scale {scale} is above precision {precision}: no more digits come after the point than \
         the decimal holds in total"
    )]
    Scale { precision: u8, scale: u64 },
}

/// A nonnegative fixed-point wire scale: a wire integer `k` represents `k / 10^scale`.
///
/// The scale is 0 to [`FixedPointScale::MAX_SCALE`] (76), matching [`DecimalDigits::MAX_PRECISION`].
/// No other scale can be built.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FixedPointScale {
    scale: u8,
}

impl FixedPointScale {
    /// The largest fixed-point wire scale a decimal holds: 76 digits after the point.
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "a fixed-point scale matches Arrow's 256-bit decimal maximum precision (76)"
        )
    )]
    pub const MAX_SCALE: u8 = DecimalDigits::MAX_PRECISION;

    /// Scale zero: the integer itself, with no fractional places.
    pub const ZERO: Self = Self { scale: 0 };

    /// The fixed-point scale `scale` names, or a refusal when it exceeds [`Self::MAX_SCALE`].
    pub fn new(scale: u64) -> Result<Self, FixedPointScaleRefusal> {
        let in_range = u8::try_from(scale)
            .ok()
            .filter(|scale| *scale <= Self::MAX_SCALE);
        let Some(scale) = in_range else {
            return Err(FixedPointScaleRefusal::Scale { scale });
        };
        Ok(Self { scale })
    }

    /// How many fractional digits the wire integer carries.
    pub const fn scale(self) -> u8 {
        self.scale
    }
}

/// Why a fixed-point scale is outside the exact decimal contract.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "naming a fixed-point scale is a pure check that refuses a scale outside 0..=76"
    )
)]
pub enum FixedPointScaleRefusal {
    #[error(
        "fixed-point scale {scale} is outside 0 to {max}, the scales a decimal holds",
        max = FixedPointScale::MAX_SCALE
    )]
    Scale { scale: u64 },
}

/// Inclusive integer bounds of a wire representation carrying a fixed-point integer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FixedPointBounds {
    min: i128,
    max: i128,
}

impl FixedPointBounds {
    /// Inclusive range `[min, max]`.
    pub const fn new(min: i128, max: i128) -> Self {
        Self { min, max }
    }

    /// Smallest integer the target representation holds.
    pub const fn min(self) -> i128 {
        self.min
    }

    /// Largest integer the target representation holds.
    pub const fn max(self) -> i128 {
        self.max
    }

    /// Whether `value` lies within `[min, max]`.
    pub const fn contains(self, value: i128) -> bool {
        value >= self.min && value <= self.max
    }
}

/// Why a decimal cannot be written as an exact scaled wire integer within its target bounds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "writing a decimal as a fixed-point integer is a pure conversion that refuses a \
                  value without naming it"
    )
)]
pub enum FixedPointWriteRefusal {
    #[error(
        "a digit after the point would be lost at fixed-point scale {scale}, which holds at most \
         {scale} digits after the point"
    )]
    LostDigit { scale: u8 },
    #[error("the scaled integer is outside the target integer range")]
    OutOfRange,
}

/// The width a decimal's unscaled value is stored in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DecimalWidth {
    /// 16 bytes, for up to 38 digits.
    Bits128,
    /// 32 bytes, for 39 to 76 digits.
    Bits256,
}

impl DecimalWidth {
    /// The bytes a value of this width takes.
    pub const fn bytes(self) -> usize {
        match self {
            Self::Bits128 => 16,
            Self::Bits256 => 32,
        }
    }
}

/// An exact decimal value: its unscaled value and the digits it is declared with.
///
/// The unscaled value always fits the digits, so a value of up to 38 digits also fits 128 bits.
/// Equality and hashing are those of the pair, so two values of the same digits are equal exactly
/// when they hold the same number; [`DecimalValue::compare`] compares the numbers of two values of
/// any digits.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct DecimalValue {
    unscaled: i256,
    digits: DecimalDigits,
}

impl DecimalValue {
    /// The value of `unscaled` units of the last digit of `digits`, or a refusal when its magnitude
    /// has more digits than `digits` holds.
    pub fn new(unscaled: i256, digits: DecimalDigits) -> Result<Self, ValueRefusal> {
        if !is_validate_decimal256_precision(unscaled, digits.precision) {
            return Err(ValueRefusal::TooManyDigits {
                precision: digits.precision,
            });
        }
        Ok(Self { unscaled, digits })
    }

    /// [`DecimalValue::new`] for an unscaled value that 128 bits hold.
    pub fn from_i128(unscaled: i128, digits: DecimalDigits) -> Result<Self, ValueRefusal> {
        Self::new(i256::from_i128(unscaled), digits)
    }

    /// Converts a whole number exactly to the requested decimal digits.
    pub fn from_integer(value: i128, digits: DecimalDigits) -> Result<Self, ValueRefusal> {
        Self::from_fixed_point(value, FixedPointScale::ZERO, digits).map_err(|_| {
            ValueRefusal::TooManyDigits {
                precision: digits.precision,
            }
        })
    }

    /// Converts a wire integer `value` representing `value / 10^wire_scale` into `digits` using
    /// checked exact arithmetic.
    ///
    /// Refuses with [`RescaleRefusal::LostDigit`] when reducing from a finer wire scale would
    /// discard a nonzero fractional digit, and [`RescaleRefusal::TooManyDigits`] when the rescaled
    /// integer exceeds `digits.precision()`.
    pub fn from_fixed_point(
        value: i128,
        wire_scale: FixedPointScale,
        digits: DecimalDigits,
    ) -> Result<Self, RescaleRefusal> {
        let raw = i256::from_i128(value);
        let wire = wire_scale.scale();
        let unscaled = match digits.scale.cmp(&wire) {
            Ordering::Equal => raw,
            Ordering::Greater => {
                let factor = power_of_ten(digits.scale.abs_diff(wire));
                let Some(scaled) = raw.checked_mul(factor) else {
                    return Err(RescaleRefusal::TooManyDigits {
                        precision: digits.precision,
                    });
                };
                scaled
            }
            Ordering::Less => {
                let diff = wire.abs_diff(digits.scale);
                if value == 0 {
                    i256::ZERO
                } else if diff > DecimalDigits::MAX_PRECISION_IN_128_BITS {
                    // Any nonzero i128 has magnitude strictly below 10^39, so dividing by 10^diff
                    // for diff >= 39 always discards nonzero digits.
                    return Err(RescaleRefusal::LostDigit {
                        scale: digits.scale,
                    });
                } else {
                    let factor = power_of_ten(diff)
                        .to_i128()
                        .assured("10^0..=10^38 fit in signed 128-bit integers");
                    if value % factor != 0 {
                        return Err(RescaleRefusal::LostDigit {
                            scale: digits.scale,
                        });
                    }
                    i256::from_i128(value / factor)
                }
            }
        };
        Self::new(unscaled, digits).map_err(|ValueRefusal::TooManyDigits { precision }| {
            RescaleRefusal::TooManyDigits { precision }
        })
    }

    /// Writes this decimal as an exact integer scaled by `10^wire_scale` within `bounds`.
    ///
    /// Refuses with [`FixedPointWriteRefusal::LostDigit`] when `wire_scale` is coarser than
    /// `self.digits().scale()` and a nonzero fractional digit would be discarded, and with
    /// [`FixedPointWriteRefusal::OutOfRange`] when the scaled integer overflows 128 bits or lies
    /// outside `bounds`.
    pub fn to_fixed_point(
        self,
        wire_scale: FixedPointScale,
        bounds: FixedPointBounds,
    ) -> Result<i128, FixedPointWriteRefusal> {
        let wire = wire_scale.scale();
        let scaled = match wire.cmp(&self.digits.scale) {
            Ordering::Equal => self.unscaled,
            Ordering::Greater => {
                let factor = power_of_ten(wire.abs_diff(self.digits.scale));
                let Some(scaled) = self.unscaled.checked_mul(factor) else {
                    return Err(FixedPointWriteRefusal::OutOfRange);
                };
                scaled
            }
            Ordering::Less => {
                let diff = self.digits.scale.abs_diff(wire);
                if let Some(unscaled_i128) = self.unscaled.to_i128() {
                    if unscaled_i128 == 0 {
                        i256::ZERO
                    } else if diff > DecimalDigits::MAX_PRECISION_IN_128_BITS {
                        return Err(FixedPointWriteRefusal::LostDigit { scale: wire });
                    } else {
                        let factor = power_of_ten(diff)
                            .to_i128()
                            .assured("10^0..=10^38 fit in signed 128-bit integers");
                        if unscaled_i128 % factor != 0 {
                            return Err(FixedPointWriteRefusal::LostDigit { scale: wire });
                        }
                        i256::from_i128(unscaled_i128 / factor)
                    }
                } else {
                    let factor = power_of_ten(diff);
                    let remainder = self
                        .unscaled
                        .checked_rem(factor)
                        .assured("a remainder by a positive power of ten never overflows");
                    if remainder != i256::ZERO {
                        return Err(FixedPointWriteRefusal::LostDigit { scale: wire });
                    }
                    self.unscaled
                        .checked_div(factor)
                        .assured("a quotient by a positive power of ten never overflows")
                }
            }
        };
        let Some(integer) = scaled.to_i128() else {
            return Err(FixedPointWriteRefusal::OutOfRange);
        };
        if !bounds.contains(integer) {
            return Err(FixedPointWriteRefusal::OutOfRange);
        }
        Ok(integer)
    }

    /// Zero, in `digits`.
    pub const fn zero(digits: DecimalDigits) -> Self {
        Self {
            unscaled: i256::ZERO,
            digits,
        }
    }

    /// The signed number of units of the last digit the value holds.
    pub const fn unscaled(self) -> i256 {
        self.unscaled
    }

    /// The unscaled value in 128 bits, which every value of up to 38 digits fits.
    pub fn unscaled_i128(self) -> Option<i128> {
        self.unscaled.to_i128()
    }

    /// The digits the value is declared with.
    pub const fn digits(self) -> DecimalDigits {
        self.digits
    }

    /// How the number this value holds compares with the number `other` holds, whatever the digits
    /// of each.
    pub fn compare(&self, other: &Self) -> Ordering {
        ScaleComparison::new(self.digits.scale, other.digits.scale)
            .compare(self.unscaled, other.unscaled)
    }

    /// The same number in `digits`, or a refusal when a digit after the point would be lost or the
    /// number does not fit.
    pub fn rescale(self, digits: DecimalDigits) -> Result<Self, RescaleRefusal> {
        let unscaled = match digits.scale.cmp(&self.digits.scale) {
            Ordering::Equal => self.unscaled,
            Ordering::Greater => {
                let factor = power_of_ten(digits.scale.abs_diff(self.digits.scale));
                let Some(unscaled) = self.unscaled.checked_mul(factor) else {
                    return Err(RescaleRefusal::TooManyDigits {
                        precision: digits.precision,
                    });
                };
                unscaled
            }
            Ordering::Less => {
                let factor = power_of_ten(self.digits.scale.abs_diff(digits.scale));
                let remainder = self
                    .unscaled
                    .checked_rem(factor)
                    .assured("a remainder by a positive power of ten never overflows");
                if remainder != i256::ZERO {
                    return Err(RescaleRefusal::LostDigit {
                        scale: digits.scale,
                    });
                }
                self.unscaled
                    .checked_div(factor)
                    .assured("a quotient by a positive power of ten never overflows")
            }
        };
        Self::new(unscaled, digits).map_err(|ValueRefusal::TooManyDigits { precision }| {
            RescaleRefusal::TooManyDigits { precision }
        })
    }

    /// The value decimal text names, in `digits`.
    ///
    /// The text is read by bigdecimal's reader, which takes an optional sign, digits with an
    /// optional point and an optional exponent, such as `19.99`, `-0.05` or `1.5e3`. A sign stands
    /// only before the number and before its exponent, so `-.5` is a number and `.-5` is none. The
    /// number is read exactly: one with a digit after the point that `digits` does not hold is
    /// refused rather than rounded, as is one with more digits than `digits` holds. Zeros after the
    /// last digit are no lost digit, so `19.900` reads as `19.90` with two digits after the point.
    /// The work done is bounded by the length of the text and the 76 digits, whatever exponent it
    /// writes.
    pub fn read(text: &str, digits: DecimalDigits) -> Result<Self, TextRefusal> {
        Self::fit_number(read_number(text)?, digits).map_err(TextRefusal::from)
    }

    /// Rounds the number named by decimal text to the requested scale, with ties away from zero.
    /// The rounded value still has to fit the requested precision.
    pub fn read_round_half_away(text: &str, digits: DecimalDigits) -> Result<Self, TextRefusal> {
        let number = read_number(text)?;
        if number.is_zero() {
            return Ok(Self::zero(digits));
        }
        let before_point = i128::from(number.digits())
            .checked_sub(i128::from(number.fractional_digit_count()))
            .assured("the difference of two 64-bit counts fits 128 bits");
        let scale = i128::from(digits.scale);
        let room_before_point = i128::from(digits.whole_digits());
        if before_point > room_before_point {
            return Err(TextRefusal::TooManyDigits {
                precision: digits.precision,
            });
        }
        // The first discarded digit is zero here. Returning now also avoids rescaling text
        // whose exponent describes far more leading fractional zeros than the target can hold.
        if before_point < -scale {
            return Ok(Self::zero(digits));
        }
        let rounded = number.with_scale_round(i64::from(digits.scale), RoundingMode::HalfUp);
        Self::fit_number(rounded, digits).map_err(TextRefusal::from)
    }

    /// Reads `coefficient` times ten to the power `-source_scale` in `digits`. The integer and
    /// scale name an exact number. A nonzero excess fractional digit or a value outside the
    /// precision is refused.
    pub fn from_coefficient(
        coefficient: BigInt,
        source_scale: i128,
        digits: DecimalDigits,
    ) -> Result<Self, RescaleRefusal> {
        match i64::try_from(source_scale) {
            Ok(scale) => Self::fit_number(BigDecimal::new(coefficient, scale), digits),
            Err(_) if coefficient.is_zero() => Ok(Self::zero(digits)),
            // The scale then exceeds the number of decimal digits any BigInt can hold.
            Err(_) if source_scale.is_positive() => Err(RescaleRefusal::LostDigit {
                scale: digits.scale,
            }),
            Err(_) => Err(RescaleRefusal::TooManyDigits {
                precision: digits.precision,
            }),
        }
    }

    fn fit_number(number: BigDecimal, digits: DecimalDigits) -> Result<Self, RescaleRefusal> {
        if number.is_zero() {
            return Ok(Self::zero(digits));
        }
        // Both counts come from 64-bit integers, so their differences fit 128 bits.
        let written_digits = i128::from(number.digits());
        let written_scale = i128::from(number.fractional_digit_count());
        let target_scale = i128::from(digits.scale);
        let dropped = written_scale
            .checked_sub(target_scale)
            .assured("the difference of two 64-bit counts fits 128 bits");
        // Dropping at least as many digits as the number writes would leave nothing of it, so a
        // number that is not zero loses one. Checked first, this also bounds the rescaling below by
        // the number of digits in the coefficient.
        if dropped >= written_digits {
            return Err(RescaleRefusal::LostDigit {
                scale: digits.scale,
            });
        }
        // The number fits only when it writes no more digits before the point than the target
        // holds there, which also bounds a rescaling up by the 76 digits.
        let digits_before_point = written_digits
            .checked_sub(written_scale)
            .assured("the difference of two 64-bit counts fits 128 bits");
        let room_before_point = i128::from(digits.whole_digits());
        if digits_before_point > room_before_point {
            return Err(RescaleRefusal::TooManyDigits {
                precision: digits.precision,
            });
        }
        let (unscaled, _) = if written_scale == target_scale {
            number.into_bigint_and_scale()
        } else {
            let fitted = number.with_scale(i64::from(digits.scale));
            if fitted != number {
                return Err(RescaleRefusal::LostDigit {
                    scale: digits.scale,
                });
            }
            fitted.into_bigint_and_scale()
        };
        let unscaled = big_to_i256(&unscaled).verified(
            "the number writes no more digits before the point than the target holds there, so \
             its unscaled value has at most 76 digits, which 256 bits hold",
        );
        Self::new(unscaled, digits).map_err(|ValueRefusal::TooManyDigits { precision }| {
            RescaleRefusal::TooManyDigits { precision }
        })
    }

    /// The unscaled value as little-endian two's complement bytes of the width its digits are
    /// stored in: 16 bytes for up to 38 digits and 32 above.
    pub fn to_le_bytes(self) -> UnscaledBytes {
        UnscaledBytes {
            bytes: self.unscaled.to_le_bytes(),
            width: self.digits.width(),
        }
    }

    /// The value whose unscaled value `bytes` hold as little-endian two's complement, in `digits`.
    ///
    /// The bytes are exactly as many as the width of `digits` takes, and the value they hold fits
    /// `digits`.
    pub fn from_le_bytes(bytes: &[u8], digits: DecimalDigits) -> Result<Self, BytesRefusal> {
        let width = digits.width();
        let refusal = BytesRefusal::Width {
            expected: width.bytes(),
            found: bytes.len(),
        };
        if bytes.len() != width.bytes() {
            return Err(refusal);
        }
        let Some(last) = bytes.last() else {
            return Err(refusal);
        };
        let fill = if last & 0x80 == 0 { 0x00 } else { 0xff };
        let mut extended = [fill; 32];
        extended[..bytes.len()].copy_from_slice(bytes);
        Self::new(i256::from_le_bytes(extended), digits).map_err(
            |ValueRefusal::TooManyDigits { precision }| BytesRefusal::TooManyDigits { precision },
        )
    }
}

impl fmt::Display for DecimalValue {
    /// Writes the canonical text: every digit after the point and no exponent, a leading `-` below
    /// zero and no negative zero, such as `19.90`, `-0.05` or `0.00`, and the digits alone for a
    /// scale of zero.
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let scale = i8::try_from(self.digits.scale)
            .assured("a scale is at most 76, which Arrow's signed scale holds");
        formatter.write_str(&format_decimal_str(
            &self.unscaled.to_string(),
            usize::from(self.digits.precision),
            scale,
        ))
    }
}

/// The little-endian two's complement bytes of an unscaled value, as many as its width takes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnscaledBytes {
    bytes: [u8; 32],
    width: DecimalWidth,
}

impl UnscaledBytes {
    /// The bytes, 16 or 32 of them.
    pub fn as_slice(&self) -> &[u8] {
        &self.bytes[..self.width.bytes()]
    }
}

/// Why an unscaled value is no value of its digits.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "building a decimal value is a pure check that refuses an unscaled value without \
                  naming it"
    )
)]
pub enum ValueRefusal {
    #[error("the value has more than {precision} digits")]
    TooManyDigits { precision: u8 },
}

/// Why a value cannot move to other digits.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "changing a decimal's digits is a pure conversion that refuses a value without \
                  naming it"
    )
)]
pub enum RescaleRefusal {
    #[error("a digit after the point would be lost, since only {scale} come after it")]
    LostDigit { scale: u8 },
    #[error("the value does not fit {precision} digits")]
    TooManyDigits { precision: u8 },
}

/// Why decimal text names no value of the digits it is read into.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "reading decimal text is a pure conversion that refuses text without echoing it"
    )
)]
pub enum TextRefusal {
    #[error("the text is not a decimal number")]
    Unreadable,
    #[error("a digit after the point would be lost, since only {scale} come after it")]
    LostDigit { scale: u8 },
    #[error("the number does not fit {precision} digits")]
    TooManyDigits { precision: u8 },
}

impl From<RescaleRefusal> for TextRefusal {
    fn from(refusal: RescaleRefusal) -> Self {
        match refusal {
            RescaleRefusal::LostDigit { scale } => Self::LostDigit { scale },
            RescaleRefusal::TooManyDigits { precision } => Self::TooManyDigits { precision },
        }
    }
}

fn read_number(text: &str) -> Result<BigDecimal, TextRefusal> {
    // The reader joins the digits around the point to build the coefficient. A sign belongs
    // at the start of the number, or at the start of its exponent.
    if text.starts_with(".-") || text.starts_with(".+") {
        return Err(TextRefusal::Unreadable);
    }
    BigDecimal::from_str(text).map_err(|_| TextRefusal::Unreadable)
}

/// Why bytes hold no value of the digits they are read into.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "reading an unscaled value's bytes is a pure conversion that refuses them \
                  without echoing them"
    )
)]
pub enum BytesRefusal {
    #[error("{found} bytes hold the value, where its width takes {expected}")]
    Width { expected: usize, found: usize },
    #[error("the value has more than {precision} digits")]
    TooManyDigits { precision: u8 },
}

/// How unscaled values of one scale compare with unscaled values of another, as the numbers they
/// hold, resolved once for every pair a caller compares.
///
/// Values of one scale compare as integers. Of two scales, the value of the smaller one moves to the
/// larger by one multiplication, whose factor every pair shares. Where that multiplication overflows
/// 256 bits, the moved value lies outside every number 256 bits hold, the other included, so its
/// sign decides.
#[derive(Debug, Clone, Copy)]
pub struct ScaleComparison(Alignment<i256>);

impl ScaleComparison {
    /// The comparison of values with `left_scale` digits after the point, each with one of
    /// `right_scale`.
    pub fn new(left_scale: u8, right_scale: u8) -> Self {
        let alignment = Alignment::new(left_scale, right_scale)
            .assured("two scales are at most 76 apart, and ten to the 76th fits 256 bits");
        Self(alignment)
    }

    /// How the number `left` holds compares with the number `right` holds.
    pub fn compare(self, left: i256, right: i256) -> Ordering {
        match self.0 {
            Alignment::Shared => left.cmp(&right),
            Alignment::LeftMoves { factor } => compare_moved(left, factor, right),
            Alignment::RightMoves { factor } => compare_moved(right, factor, left).reverse(),
        }
    }

    /// [`Self::compare`] for two unscaled values that 128 bits hold, which compare without widening
    /// when their scales agree.
    pub fn compare_i128(self, left: i128, right: i128) -> Ordering {
        match self.0 {
            Alignment::Shared => left.cmp(&right),
            Alignment::LeftMoves { .. } | Alignment::RightMoves { .. } => {
                self.compare(i256::from_i128(left), i256::from_i128(right))
            }
        }
    }
}

/// How `value` times `factor`, a positive power of ten, compares with `other`.
fn compare_moved(value: i256, factor: i256, other: i256) -> Ordering {
    match value.times(factor) {
        Some(moved) => moved.cmp(&other),
        None if value.is_negative() => Ordering::Less,
        None => Ordering::Greater,
    }
}

/// Ten to the power `exponent`, a difference of two scales.
///
/// A scale is at most 76, and 256 bits hold ten to the 76th power. A larger exponent is never
/// asked for; it would mean a scale above the 76 digits a decimal holds.
fn power_of_ten(exponent: u8) -> i256 {
    i256::power_of_ten(exponent)
        .assured("a difference of two scales is at most 76, and ten to the 76th fits 256 bits")
}

/// The 256-bit integer `value` is, or none when 256 bits do not hold it.
fn big_to_i256(value: &BigInt) -> Option<i256> {
    let bytes = value.to_signed_bytes_le();
    if bytes.len() > 32 {
        return None;
    }
    let fill = match value.sign() {
        Sign::Minus => 0xff,
        Sign::NoSign | Sign::Plus => 0x00,
    };
    let mut extended = [fill; 32];
    extended[..bytes.len()].copy_from_slice(&bytes);
    Some(i256::from_le_bytes(extended))
}

#[cfg(kani)]
mod kani_proofs;
#[cfg(any(kani, test))]
mod powers_of_ten;
#[cfg(test)]
mod tests;

#[cfg(test)]
#[path = "properties_tests.rs"]
mod properties;
