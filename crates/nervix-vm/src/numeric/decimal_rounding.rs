//! Rounding to a number of decimal digits over Arrow buffers.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The batch kernels behind `round(value, digits)` and `round_half_even(value, digits)`:
//!   exact decimal rounding of a floating-point value, and rounding of an integer to a multiple of a
//!   power of ten, which fails when that multiple does not fit the integer's type.
//! - **Depends on.** Arrow arrays and buffers, kernel operands, and the checked lane loop of the
//!   numeric kernels.
//! - **Must not know.** Registers, programs, spans, or how a failed lane is recorded as a row
//!   error.
//!
//! A float is rounded exactly. The result is the value of the float's own type nearest to the
//! float's binary value rounded to `digits` decimal places, so it does not depend on the platform.
//! The binary value also decides what is a half: `2.345` holds slightly less than that, and is no
//! half. The function sends a half away from zero or to the neighbour whose last digit is even.
//! Exactness takes integer arithmetic on the float's significand rather than a scaled floating-point
//! product, which would round the scaled value before it is rounded to an integer. A lane is
//! therefore a scalar computation that no loop vectorizes, and the kernels skip null lanes. Skipping
//! rounding must account for both neighboring floats: at a normal power of two the neighbor toward
//! zero is half a unit away. A decimal step near that smaller gap takes the exact decimal-expansion
//! path.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{cmp::Ordering, fmt::Display, str::FromStr};

use arrow_array::{
    Array, ArrowPrimitiveType, Int16Array, PrimitiveArray,
    cast::AsArray as _,
    types::{
        Int8Type, Int16Type, Int32Type, Int64Type, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
    },
};
use arrow_buffer::ArrowNativeType;
use arrow_schema::DataType;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_approx_into::ApproxInto as _;

use super::{Checked, CheckedFloat, Halves};
use crate::{operand::Operand, semantics::ClassifiedFloat};

/// The bound digits are held within. With more places than this, every `F64` and `F32` value is
/// already its own rounding, because no value has a unit in the last place below `2^-1074`, which
/// is above `10^-400`. With a power of ten above `10^400`, every value rounds to zero, because half
/// of it exceeds every `F64` and every integer. Every count beyond the bound therefore rounds as the
/// bound does.
const DIGITS_BOUND: i16 = 400;

/// How many exponents `k`, from zero, the 128-bit integer tables below hold `5^k` and `10^k` for:
/// one for each power of ten an `F64` represents exactly, the exponents float rounding looks them
/// up at. Integer rounding looks them up at `10^19` at most.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the tables hold a power for each exponent whose power of ten an F64 represents \
                  exactly, 10^0 through 10^22, which bounds every exponent rounding looks them up \
                  at"
    )
)]
const INTEGER_POWER_COUNT: usize = <f64 as DecimalRounding>::EXACT_POWERS_OF_TEN.len();

const POWERS_OF_FIVE: [u128; INTEGER_POWER_COUNT] = integer_powers(5);

const POWERS_OF_TEN: [u128; INTEGER_POWER_COUNT] = integer_powers(10);

const fn integer_powers(base: u128) -> [u128; INTEGER_POWER_COUNT] {
    let mut powers = [1_u128; INTEGER_POWER_COUNT];
    let mut exponent = 1;
    while exponent < INTEGER_POWER_COUNT {
        powers[exponent] = powers[exponent - 1] * base;
        exponent += 1;
    }
    powers
}

/// `floor(k × log2(10))`, the exponent of the largest power of two at most `10^k`, for
/// `0 <= k <= DIGITS_BOUND`. It is `k + floor(k × log2(5))`, and `(k × 1217359) >> 19` equals
/// `floor(k × log2(5))` for every `k` up to 3528.
fn binary_exponent_of_power_of_ten(k: i32) -> i32 {
    let scaled = k
        .checked_mul(1_217_359)
        .assured("k is at most DIGITS_BOUND, so the product is below 2^29");
    k.checked_add(scaled >> 19)
        .assured("k is at most DIGITS_BOUND, so the sum is below 2^11")
}

impl Halves {
    /// The multiple a magnitude is rounded to, counted in multiples: `rounded`, which is the nearest
    /// one with a half rounded up, or the one below it where `is_half` finds the magnitude halfway
    /// between the two and a half goes to the even one. `is_half` is asked only where it decides.
    fn settle(self, rounded: u128, is_half: impl FnOnce() -> bool) -> u128 {
        let goes_below = self == Self::ToEven && !rounded.is_multiple_of(2) && is_half();
        if goes_below {
            rounded
                .checked_sub(1)
                .assured("an odd count of multiples is at least one")
        } else {
            rounded
        }
    }
}

/// The digits operand of `round(value, digits)`, read from an operand of any integer type in the
/// shape it has. Every count is held within [`DIGITS_BOUND`], and a null count stays null.
pub(crate) enum RoundingDigits {
    /// One count every lane shares, held as one row.
    Shared(Int16Array),
    /// One count per lane.
    PerLane(Int16Array),
}

/// An integer type a digit count is read from.
trait DigitsOperand: ArrowNativeType {
    fn bounded_digits(self) -> i16;
}

macro_rules! narrow_digits_operand {
    ($($native:ty),+ $(,)?) => {
        $(
            impl DigitsOperand for $native {
                fn bounded_digits(self) -> i16 {
                    i16::from(self).clamp(-DIGITS_BOUND, DIGITS_BOUND)
                }
            }
        )+
    };
}

narrow_digits_operand!(u8, i8);

macro_rules! signed_digits_operand {
    ($($native:ty),+ $(,)?) => {
        $(
            impl DigitsOperand for $native {
                fn bounded_digits(self) -> i16 {
                    match i16::try_from(self) {
                        Ok(digits) => digits.clamp(-DIGITS_BOUND, DIGITS_BOUND),
                        Err(_) => {
                            if self < 0 {
                                -DIGITS_BOUND
                            } else {
                                DIGITS_BOUND
                            }
                        }
                    }
                }
            }
        )+
    };
}

signed_digits_operand!(i16, i32, i64);

macro_rules! unsigned_digits_operand {
    ($($native:ty),+ $(,)?) => {
        $(
            impl DigitsOperand for $native {
                fn bounded_digits(self) -> i16 {
                    match i16::try_from(self) {
                        Ok(digits) => digits.min(DIGITS_BOUND),
                        Err(_) => DIGITS_BOUND,
                    }
                }
            }
        )+
    };
}

unsigned_digits_operand!(u16, u32, u64);

impl RoundingDigits {
    /// Reads the digit counts of an integer operand, or answers `None` for an operand that is not
    /// integral.
    pub(crate) fn of(operand: Operand<'_, dyn Array>) -> Option<Self> {
        let counts = operand.array();
        let bounded = match counts.data_type() {
            DataType::UInt8 => bounded_counts::<UInt8Type>(counts),
            DataType::Int8 => bounded_counts::<Int8Type>(counts),
            DataType::UInt16 => bounded_counts::<UInt16Type>(counts),
            DataType::Int16 => bounded_counts::<Int16Type>(counts),
            DataType::UInt32 => bounded_counts::<UInt32Type>(counts),
            DataType::Int32 => bounded_counts::<Int32Type>(counts),
            DataType::UInt64 => bounded_counts::<UInt64Type>(counts),
            DataType::Int64 => bounded_counts::<Int64Type>(counts),
            _ => return None,
        };
        Some(match operand {
            Operand::Column(_) => Self::PerLane(bounded),
            Operand::Scalar(_) => Self::Shared(bounded),
        })
    }

    /// The counts as a kernel operand.
    pub(crate) fn operand(&self) -> Operand<'_, Int16Array> {
        match self {
            Self::Shared(count) => Operand::Scalar(count),
            Self::PerLane(counts) => Operand::Column(counts),
        }
    }

    /// Rounds every lane of a float column to its count of digits, with an exact half going where
    /// `halves` says. A lane fails when its value is NaN or an infinity, or when rounding a value to
    /// a multiple of a power of ten overflows the type.
    pub(crate) fn round_floats<T>(&self, values: &PrimitiveArray<T>, halves: Halves) -> Checked<T>
    where
        T: ArrowPrimitiveType,
        T::Native: DecimalRounding,
    {
        Checked::of_pairs(Operand::Column(values), self.operand(), |value, digits| {
            let rounded = value.rounded_to_digits(digits, halves);
            rounded.is_finite_value().then_some(rounded)
        })
    }

    /// Rounds every lane of an integer column to its count of digits, with an exact half going
    /// where `halves` says. A lane fails when the multiple of a power of ten it rounds to does not
    /// fit the type.
    pub(crate) fn round_integers<T>(&self, values: &PrimitiveArray<T>, halves: Halves) -> Checked<T>
    where
        T: ArrowPrimitiveType,
        T::Native: IntegerRounding,
    {
        Checked::of_pairs(Operand::Column(values), self.operand(), |value, digits| {
            value.rounded_to_digits(digits, halves)
        })
    }
}

/// The counts an integer array holds, each held within [`DIGITS_BOUND`].
fn bounded_counts<T>(counts: &dyn Array) -> Int16Array
where
    T: ArrowPrimitiveType,
    T::Native: DigitsOperand,
{
    counts
        .as_primitive::<T>()
        .unary(DigitsOperand::bounded_digits)
}

/// An integer type `round(value, digits)` rounds to a multiple of a power of ten.
pub(crate) trait IntegerRounding:
    ArrowNativeType + Default + Into<i128> + TryFrom<i128>
{
    /// The multiple of `10^-digits` nearest to the value, with an exact half going where `halves`
    /// says, or `None` when the multiple does not fit the type. An integer has no fractional digits,
    /// so a count of zero or more returns it unchanged.
    fn rounded_to_digits(self, digits: i16, halves: Halves) -> Option<Self> {
        if digits >= 0 {
            return Some(self);
        }
        let exponent_of_ten = usize::from(digits.unsigned_abs());
        // Every supported integer is below 2^64 in magnitude, which is below half of 10^20, so a
        // power of ten above 10^19 rounds every value to zero.
        if exponent_of_ten > 19 {
            return Some(Self::default());
        }
        let power = u64::try_from(POWERS_OF_TEN[exponent_of_ten]).assured("10^19 is below 2^64");
        let value: i128 = self.into();
        let magnitude = u64::try_from(value.unsigned_abs())
            .assured("every supported integer is below 2^64 in magnitude");
        let multiples = magnitude
            .checked_div(power)
            .assured("every power of ten is nonzero");
        let remainder = magnitude
            .checked_rem(power)
            .assured("every power of ten is nonzero");
        let distance_to_next = power
            .checked_sub(remainder)
            .assured("a remainder is below its divisor");
        let goes_up = match halves {
            // One comparison, which compiles to no branch: values halfway between two multiples are
            // as frequent as any other, and a branch on them would often be mispredicted.
            Halves::AwayFromZero => remainder >= distance_to_next,
            Halves::ToEven => match remainder.cmp(&distance_to_next) {
                Ordering::Less => false,
                Ordering::Equal => !multiples.is_multiple_of(2),
                Ordering::Greater => true,
            },
        };
        let truncated = magnitude
            .checked_sub(remainder)
            .assured("a remainder is at most the value it was taken from");
        let rounded = if goes_up {
            // A multiple beyond 2^64 fits no supported integer.
            truncated.checked_add(power)?
        } else {
            truncated
        };
        let rounded = i128::from(rounded);
        let signed = if value < 0 {
            rounded
                .checked_neg()
                .assured("the rounded magnitude is below 2^64, so its negation fits an i128")
        } else {
            rounded
        };
        Self::try_from(signed).ok()
    }
}

impl IntegerRounding for u8 {}
impl IntegerRounding for i8 {}
impl IntegerRounding for u16 {}
impl IntegerRounding for i16 {}
impl IntegerRounding for u32 {}
impl IntegerRounding for i32 {}
impl IntegerRounding for u64 {}
impl IntegerRounding for i64 {}

/// A finite nonzero float as `±significand × 2^exponent`, where `2^exponent` is the float's unit
/// in the last place.
#[derive(Debug, Clone, Copy)]
pub(crate) struct BinaryParts {
    negative: bool,
    significand: u64,
    exponent: i32,
}

/// How far integer arithmetic on the significand takes a rounding.
enum SignificandRounding<F> {
    /// The value is already its own rounding.
    Unchanged,
    /// The magnitude of the rounded value.
    Magnitude(F),
    /// The power of ten has no exact representation in the float's type, so only the value's
    /// decimal expansion rounds it exactly.
    NeedsDecimalExpansion,
}

/// A floating-point type `round(value, digits)` rounds exactly.
pub(crate) trait DecimalRounding:
    CheckedFloat + ClassifiedFloat + Display + FromStr
{
    /// The bits of the significand of every normal value, which the float type's IEEE 754 binary
    /// format fixes.
    const SIGNIFICAND_BITS: i32;

    /// `10^k` for every `k` whose power of ten the type represents exactly.
    const EXACT_POWERS_OF_TEN: &'static [Self];

    /// The value's sign, significand and exponent. The value must be finite.
    fn binary_parts(self) -> BinaryParts;

    /// The integer `significand`, which is at most `2^SIGNIFICAND_BITS` and so exact.
    fn from_significand(significand: u64) -> Self;

    /// The float nearest to the decimal number `digits × 10^exponent`, where `digits` is a string of
    /// ASCII digits.
    fn from_decimal(digits: &str, exponent: i16) -> Self;

    /// The value rounded to `digits` decimal places, or for a negative count to a multiple of
    /// `10^-digits`, with an exact half going where `halves` says. NaN and the infinities are
    /// returned unchanged, and a zero keeps its sign.
    fn rounded_to_digits(self, digits: i16, halves: Halves) -> Self {
        if !self.is_finite_value() || self == Self::default() {
            return self;
        }
        let parts = self.binary_parts();
        let rounding = if digits >= 0 {
            parts.rounded_to_places::<Self>(digits, halves)
        } else {
            parts.rounded_to_power_of_ten::<Self>(digits.unsigned_abs(), halves)
        };
        let magnitude = match rounding {
            SignificandRounding::Unchanged => return self,
            SignificandRounding::Magnitude(magnitude) => magnitude,
            SignificandRounding::NeedsDecimalExpansion => {
                return self.rounded_by_decimal_expansion(parts, digits, halves);
            }
        };
        if parts.negative {
            -magnitude
        } else {
            magnitude
        }
    }

    /// Rounds through the value's exact decimal expansion. Every finite float has a finite decimal
    /// expansion, and a rounding decision needs only its digits.
    fn rounded_by_decimal_expansion(self, parts: BinaryParts, digits: i16, halves: Halves) -> Self {
        let lowest_set_bit = parts
            .exponent
            .checked_add_unsigned(parts.significand.trailing_zeros())
            .assured("a float's exponent and its significand's trailing zeros both fit an i32");
        // A lowest set bit of 2^-n gives exactly n fractional decimal digits, so formatting that
        // many writes the exact expansion without rounding any digit.
        let fraction_digits = if lowest_set_bit < 0 {
            usize::try_from(lowest_set_bit.unsigned_abs())
                .assured("a float has at most 1074 fractional binary digits")
        } else {
            0
        };
        let magnitude = if parts.negative { -self } else { self };
        let expansion = format!("{magnitude:.fraction_digits$}");
        let (integer_digits, fraction) = match expansion.split_once('.') {
            Some((integer_digits, fraction)) => (integer_digits, fraction),
            None => (expansion.as_str(), ""),
        };
        let mut kept = Vec::with_capacity(expansion.len());
        kept.extend_from_slice(integer_digits.as_bytes());
        kept.extend_from_slice(fraction.as_bytes());
        let integer_length = i32::try_from(integer_digits.len())
            .assured("a float's integer part has at most 309 digits");
        let kept_length = integer_length
            .checked_add(i32::from(digits))
            .assured("both the integer length and the digits are bounded well below 2^31");
        let round_up = match usize::try_from(kept_length) {
            Ok(kept_length) if kept_length < kept.len() => {
                let dropped = kept.split_off(kept_length);
                dropped_digits_round_up(&kept, &dropped, halves)
            }
            Ok(_) => return self,
            // Every digit lies after the rounding position, so the magnitude is below half of the
            // smallest multiple it could round to.
            Err(_) => {
                kept.clear();
                false
            }
        };
        if round_up {
            increment_decimal_digits(&mut kept);
        }
        if kept.is_empty() {
            kept.push(b'0');
        }
        let kept = std::str::from_utf8(&kept).assured("the expansion holds only ASCII digits");
        let negative_digits = digits
            .checked_neg()
            .assured("digits are within DIGITS_BOUND, so their negation fits an i16");
        let rounded = Self::from_decimal(kept, negative_digits);
        if parts.negative { -rounded } else { rounded }
    }
}

/// Whether a magnitude written in the ASCII digits `kept` and then `dropped` rounds up where only
/// `kept` stays. It does from a first dropped digit of 5 on, and a 5 with nothing but zeros after it
/// is an exact half.
fn dropped_digits_round_up(kept: &[u8], dropped: &[u8], halves: Halves) -> bool {
    let [first, rest @ ..] = dropped else {
        return false;
    };
    match first.cmp(&b'5') {
        Ordering::Less => false,
        Ordering::Greater => true,
        Ordering::Equal => match halves {
            Halves::AwayFromZero => true,
            Halves::ToEven => {
                let is_half = rest.iter().all(|digit| *digit == b'0');
                // The number no digit is kept of is zero, which is even.
                let last_kept_is_odd = match kept {
                    [.., last] => !last.is_multiple_of(2),
                    [] => false,
                };
                !is_half || last_kept_is_odd
            }
        },
    }
}

/// Adds one to a string of ASCII digits, growing it by a leading `1` when every digit carries.
fn increment_decimal_digits(digits: &mut Vec<u8>) {
    for digit in digits.iter_mut().rev() {
        if *digit == b'9' {
            *digit = b'0';
        } else {
            *digit += 1;
            return;
        }
    }
    digits.insert(0, b'1');
}

impl BinaryParts {
    /// Rounds to `places` decimal places, `places >= 0`.
    fn rounded_to_places<F: DecimalRounding>(
        self,
        places: i16,
        halves: Halves,
    ) -> SignificandRounding<F> {
        let places = i32::from(places);
        let unit_bound = -binary_exponent_of_power_of_ten(places);
        // A decimal step below the distance to both neighbors cannot change the nearest float.
        // At a power of two, the neighbor toward zero can be half a unit away. At the bound the
        // full-unit comparison cannot decide that case, so use the exact decimal expansion.
        if self.exponent >= unit_bound {
            if self.significand.is_power_of_two() && self.exponent == unit_bound {
                return SignificandRounding::NeedsDecimalExpansion;
            }
            return SignificandRounding::Unchanged;
        }
        let places_index = usize::try_from(places).assured("places is nonnegative");
        let Some(power) = F::EXACT_POWERS_OF_TEN.get(places_index) else {
            return SignificandRounding::NeedsDecimalExpansion;
        };
        // The value times 10^places is significand × 5^places × 2^(exponent + places), and the
        // check above made exponent + places negative, so the product is divided by 2^shift.
        let exponent_after_scaling = self
            .exponent
            .checked_add(places)
            .assured("the exponent is at least -1074 and places at most 22");
        let shift = exponent_after_scaling.unsigned_abs();
        let scaled = u128::from(self.significand)
            .checked_mul(POWERS_OF_FIVE[places_index])
            .assured("a significand below 2^53 times 5^22, below 2^52, is below 2^105");
        let rounded = if shift > 105 {
            // The scaled value is below 2^105, so it is below half of 2^shift.
            0
        } else {
            let half_shift = shift
                .checked_sub(1)
                .assured("exponent + places is negative, so the shift is at least 1");
            let half = 1_u128
                .checked_shl(half_shift)
                .assured("the shift is at most 105");
            let raised = scaled
                .checked_add(half)
                .assured("the scaled value and half are both below 2^105");
            let rounded = raised
                .checked_shr(shift)
                .assured("the shift is at most 105");
            // Half a multiple more is a whole number of multiples exactly for a half.
            halves.settle(rounded, || raised.trailing_zeros() >= shift)
        };
        let rounded = u64::try_from(rounded).assured(
            "the value is below 2^(exponent + SIGNIFICAND_BITS) and 10^places below 2^-exponent, \
             so the rounded integer is at most 2^SIGNIFICAND_BITS",
        );
        SignificandRounding::Magnitude(F::from_significand(rounded) / *power)
    }

    /// Rounds to a multiple of `10^exponent_of_ten`, `exponent_of_ten >= 1`.
    fn rounded_to_power_of_ten<F: DecimalRounding>(
        self,
        exponent_of_ten: u16,
        halves: Halves,
    ) -> SignificandRounding<F> {
        let exponent_of_ten = i32::from(exponent_of_ten);
        let binary_exponent = binary_exponent_of_power_of_ten(exponent_of_ten);
        let unit_bound = binary_exponent
            .checked_add(1)
            .assured("a power of ten bounded by DIGITS_BOUND has a binary exponent below 2^11");
        // The decimal step must be below both neighbor gaps, including a possible half-unit gap
        // toward zero. The boundary power of two therefore needs the exact expansion here too.
        if self.exponent >= unit_bound {
            if self.significand.is_power_of_two() && self.exponent == unit_bound {
                return SignificandRounding::NeedsDecimalExpansion;
            }
            return SignificandRounding::Unchanged;
        }
        // The magnitude is below 2^(exponent + SIGNIFICAND_BITS), and when that is at most
        // 2^(binary_exponent - 1) it is below half of 10^exponent_of_ten.
        let magnitude_bits = self
            .exponent
            .checked_add(F::SIGNIFICAND_BITS)
            .assured("a float's exponent is far inside the i32 range");
        if magnitude_bits < binary_exponent {
            return SignificandRounding::Magnitude(F::default());
        }
        let power_index = usize::try_from(exponent_of_ten).assured("exponent_of_ten is positive");
        let Some(power) = F::EXACT_POWERS_OF_TEN.get(power_index) else {
            return SignificandRounding::NeedsDecimalExpansion;
        };
        let integer_power = POWERS_OF_TEN[power_index];
        // The exponent lies between binary_exponent - SIGNIFICAND_BITS and binary_exponent, at most
        // 73, so both sides of the division stay below 2^127.
        let (numerator, denominator) = if self.exponent >= 0 {
            let numerator = u128::from(self.significand)
                .checked_shl(self.exponent.unsigned_abs())
                .assured("the exponent is at most 73");
            (numerator, integer_power)
        } else {
            let denominator = integer_power
                .checked_shl(self.exponent.unsigned_abs())
                .assured("the exponent is at least -50");
            (u128::from(self.significand), denominator)
        };
        let doubled_numerator = numerator
            .checked_mul(2)
            .assured("the numerator is below 2^126");
        let doubled_denominator = denominator
            .checked_mul(2)
            .assured("the denominator is below 2^124");
        // floor(numerator / denominator + 1/2): the quotient with halves rounded up.
        let raised = doubled_numerator
            .checked_add(denominator)
            .assured("both terms are below 2^127");
        let rounded = raised
            .checked_div(doubled_denominator)
            .assured("the denominator is a nonzero power of ten");
        // Half a multiple more is a whole number of multiples exactly for a half.
        let rounded = halves.settle(rounded, || raised.is_multiple_of(doubled_denominator));
        let rounded = u64::try_from(rounded).assured(
            "the value is below 2^(binary_exponent + SIGNIFICAND_BITS), and 10^exponent_of_ten is \
             above 2^binary_exponent, so the rounded integer is at most 2^SIGNIFICAND_BITS",
        );
        SignificandRounding::Magnitude(F::from_significand(rounded) * *power)
    }
}

impl DecimalRounding for f64 {
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "IEEE 754 binary64 gives every normal F64 a 53-bit significand, its implicit \
                      leading bit included"
        )
    )]
    const SIGNIFICAND_BITS: i32 = f64::MANTISSA_DIGITS.cast_signed();

    const EXACT_POWERS_OF_TEN: &'static [Self] = &[
        1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16,
        1e17, 1e18, 1e19, 1e20, 1e21, 1e22,
    ];

    fn binary_parts(self) -> BinaryParts {
        let bits = self.to_bits();
        let negative = bits >> 63 == 1;
        let biased_exponent =
            i32::try_from((bits >> 52) & 0x7ff).assured("an eleven-bit field fits an i32");
        let fraction = bits & ((1_u64 << 52) - 1);
        if biased_exponent == 0 {
            BinaryParts {
                negative,
                significand: fraction,
                exponent: -1074,
            }
        } else {
            BinaryParts {
                negative,
                significand: fraction | (1_u64 << 52),
                exponent: biased_exponent
                    .checked_sub(1075)
                    .assured("an eleven-bit field minus its bias fits an i32"),
            }
        }
    }

    fn from_significand(significand: u64) -> Self {
        significand.approx_into()
    }

    fn from_decimal(digits: &str, exponent: i16) -> Self {
        format!("{digits}e{exponent}")
            .parse()
            .assured("ASCII digits followed by an exponent are valid float syntax")
    }
}

impl DecimalRounding for f32 {
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "IEEE 754 binary32 gives every normal F32 a 24-bit significand, its implicit \
                      leading bit included"
        )
    )]
    const SIGNIFICAND_BITS: i32 = f32::MANTISSA_DIGITS.cast_signed();

    const EXACT_POWERS_OF_TEN: &'static [Self] =
        &[1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10];

    fn binary_parts(self) -> BinaryParts {
        let bits = self.to_bits();
        let negative = bits >> 31 == 1;
        let biased_exponent =
            i32::try_from((bits >> 23) & 0xff).assured("an eight-bit field fits an i32");
        let fraction = u64::from(bits & ((1_u32 << 23) - 1));
        if biased_exponent == 0 {
            BinaryParts {
                negative,
                significand: fraction,
                exponent: -149,
            }
        } else {
            BinaryParts {
                negative,
                significand: fraction | (1_u64 << 23),
                exponent: biased_exponent
                    .checked_sub(150)
                    .assured("an eight-bit field minus its bias fits an i32"),
            }
        }
    }

    fn from_significand(significand: u64) -> Self {
        significand.approx_into()
    }

    fn from_decimal(digits: &str, exponent: i16) -> Self {
        format!("{digits}e{exponent}")
            .parse()
            .assured("ASCII digits followed by an exponent are valid float syntax")
    }
}

#[cfg(test)]
#[path = "decimal_rounding_tests.rs"]
mod tests;
