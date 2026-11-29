//! Exact conversions between a whole number and the binary64 float nearest to it in a unit.
//!
//! Layer: primitives.
//!
//! - **Owns.** The binary64 float nearest to a whole number of nanoseconds counted in a unit, and
//!   the whole number of nanoseconds nearest to a float count of a unit, each exact: both are
//!   worked out on the float's bits and in 128-bit integers, never through a float operation that
//!   rounds on the way.
//! - **Depends on.** The standard library's float bits.
//! - **Must not know.** Durations, their text or anything in Nervix: a unit is only the number of
//!   nanoseconds in one of it, a positive integer below 2^30.

#![cfg_attr(
    nervix_lint,
    nervix::layer(primitives, reason = "owns the primitives boundary declared above")
)]

use meticulous::ResultExt as _;

use crate::Unit;

/// Bits of a binary64 significand, the implicit leading bit included.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "IEEE 754 binary64 has a 53-bit significand, which f64::MANTISSA_DIGITS states"
    )
)]
const SIGNIFICAND_BITS: u32 = f64::MANTISSA_DIGITS;
/// Bits of a binary64 significand that its encoding stores.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "IEEE 754 binary64 stores every significand bit but the implicit leading one"
    )
)]
const FRACTION_BITS: u32 = SIGNIFICAND_BITS - 1;
/// The exponent bias of the binary64 encoding.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "IEEE 754 binary64 biases its exponent by one below f64::MAX_EXP, 1023"
    )
)]
const EXPONENT_BIAS: i32 = f64::MAX_EXP - 1;
/// The encoded exponent of the infinities and NaNs, one above the largest finite one.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "IEEE 754 binary64 encodes the infinities and NaNs with an all-ones exponent"
    )
)]
const INFINITE_EXPONENT: u64 = f64::INFINITY.to_bits() >> FRACTION_BITS;
/// A bound on the nanoseconds of every unit: the conversions rely on its product with a
/// significand fitting 83 bits and on a 127-bit dividend keeping 98 bits of quotient.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the binding chapter's exact 128-bit conversions hold for units below 2^30 \
                  nanoseconds"
    )
)]
const SCALE_LIMIT: u64 = 1 << 30;
const _: () = {
    let mut index = 0;
    while index < Unit::ALL.len() {
        assert!(Unit::ALL[index].nanoseconds() < SCALE_LIMIT);
        index += 1;
    }
};
/// The magnitude of the most negative 64-bit integer, one above the largest positive one.
const NEGATIVE_LIMIT: u128 = 1 << 63;

/// The binary64 float nearest to `whole ÷ unit`, `whole` counted in nanoseconds, a tie going to
/// the even significand.
///
/// The quotient is taken from `whole` scaled up to 127 bits, so it keeps at least 98 bits: the 53
/// of the significand, the one that decides the rounding, and more below it, with the division's
/// remainder telling whether anything lies below those.
pub(crate) fn nearest(whole: i64, unit: Unit) -> f64 {
    let negative = whole < 0;
    let magnitude = u128::from(whole.unsigned_abs());
    if magnitude == 0 {
        return 0.0;
    }
    let shift = magnitude.leading_zeros();
    let scaled = magnitude << shift;
    let divisor = u128::from(unit.nanoseconds());
    let quotient = scaled / divisor;
    let remainder = scaled % divisor;

    // `whole ÷ divisor` is exactly `(quotient + remainder ÷ divisor) × 2^-shift`, and the quotient
    // has at least 98 bits because the scaled magnitude is at least 2^127 and the divisor below
    // 2^30.
    let quotient_bits = u128::BITS - quotient.leading_zeros();
    let dropped_bits = quotient_bits - SIGNIFICAND_BITS;
    let mut significand = quotient >> dropped_bits;
    let dropped = quotient & ((1 << dropped_bits) - 1);
    let half = 1 << (dropped_bits - 1);
    let rounds_up = dropped > half || (dropped == half && (remainder != 0 || significand & 1 == 1));
    let mut exponent = i32::try_from(dropped_bits)
        .assured("at most 128 bits are dropped from a 128-bit quotient")
        - i32::try_from(shift).assured("a shift within a 128-bit integer fits an i32");
    if rounds_up {
        significand += 1;
        if significand == 1 << SIGNIFICAND_BITS {
            significand >>= 1;
            exponent += 1;
        }
    }

    // The significand now holds 53 bits, so the value is `1.fraction × 2^(exponent + 52)`, which
    // lies between 2^-31 and 2^64 for every whole number and divisor taken here: always a normal
    // binary64 float.
    let biased = exponent + i32::try_from(FRACTION_BITS).assured("53 fits an i32") + EXPONENT_BIAS;
    let biased = u64::try_from(biased).assured(
        "a quotient between 2^-31 and 2^64 has a positive biased exponent below the infinite one",
    );
    let fraction = u64::try_from(significand & ((1 << FRACTION_BITS) - 1))
        .assured("the fraction bits of a 53-bit significand fit 52 bits");
    let sign = u64::from(negative) << 63;
    f64::from_bits(sign | (biased << FRACTION_BITS) | fraction)
}

/// The whole number of nanoseconds nearest to `value × unit`, a tie going to the even one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NearestWhole {
    /// The nearest whole number, within the range of a 64-bit integer.
    Of(i64),
    /// The value is a NaN or an infinity.
    NotFinite,
    /// The nearest whole number lies outside the range of a 64-bit integer.
    OutOfRange,
}

/// The whole number of nanoseconds nearest to `value` counted in `unit`, worked out exactly on the
/// float's bits.
pub(crate) fn nearest_whole(value: f64, unit: Unit) -> NearestWhole {
    let bits = value.to_bits();
    let encoded_exponent = (bits >> FRACTION_BITS) & INFINITE_EXPONENT;
    if encoded_exponent == INFINITE_EXPONENT {
        return NearestWhole::NotFinite;
    }
    let negative = bits >> 63 == 1;
    let fraction = u128::from(bits & ((1 << FRACTION_BITS) - 1));
    let fraction_bits = i32::try_from(FRACTION_BITS).assured("52 fits an i32");
    // A subnormal float has no implicit bit and the smallest exponent; a normal one has both.
    let (significand, exponent) = if encoded_exponent == 0 {
        (fraction, 1 - EXPONENT_BIAS - fraction_bits)
    } else {
        let encoded_exponent = i32::try_from(encoded_exponent).assured("11 bits fit an i32");
        (
            fraction | (1 << FRACTION_BITS),
            encoded_exponent - EXPONENT_BIAS - fraction_bits,
        )
    };
    if significand == 0 {
        return NearestWhole::Of(0);
    }

    // The value is exactly `significand × 2^exponent`, and the product below 2^83.
    let product = significand * u128::from(unit.nanoseconds());
    let magnitude = if exponent >= 0 {
        let shift = u32::try_from(exponent).assured("a nonnegative i32 fits a u32");
        if shift >= product.leading_zeros() {
            return NearestWhole::OutOfRange;
        }
        product << shift
    } else {
        let dropped_bits = exponent.unsigned_abs();
        if dropped_bits >= u128::BITS {
            // The product is below 2^83 and is divided by at least 2^128, so it is below one half.
            0
        } else {
            let whole = product >> dropped_bits;
            let dropped = product & ((1 << dropped_bits) - 1);
            let half = 1 << (dropped_bits - 1);
            let rounds_up = dropped > half || (dropped == half && whole & 1 == 1);
            whole + u128::from(rounds_up)
        }
    };

    if negative {
        if magnitude > NEGATIVE_LIMIT {
            return NearestWhole::OutOfRange;
        }
        let magnitude =
            i128::try_from(magnitude).assured("a magnitude up to 2^63 fits a 128-bit integer");
        NearestWhole::Of(i64::try_from(-magnitude).assured(
            "the negation of a magnitude up to 2^63 is at least the most negative 64-bit integer",
        ))
    } else {
        match i64::try_from(magnitude) {
            Ok(whole) => NearestWhole::Of(whole),
            Err(_) => NearestWhole::OutOfRange,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{NearestWhole, nearest, nearest_whole};
    use crate::Unit::{Microseconds, Milliseconds, Nanoseconds, Seconds};

    #[test]
    fn nearest_rounds_a_quotient_to_the_nearest_float_and_a_tie_to_even() {
        assert_eq!(nearest(1, Nanoseconds), 1.0);
        assert_eq!(nearest(-1_500, Microseconds), -1.5);
        assert_eq!(nearest(100_000_000, Seconds), 0.1);
        assert_eq!(nearest(1, Seconds), 1e-9);
        assert_eq!(nearest(i64::MAX, Nanoseconds), 9_223_372_036_854_775_808.0);
        assert_eq!(nearest(i64::MIN, Nanoseconds), -9_223_372_036_854_775_808.0);
        // 2^53 + 1 lies exactly between 2^53 and 2^53 + 2: the even significand is 2^53.
        assert_eq!(nearest((1 << 53) + 1, Nanoseconds), 9_007_199_254_740_992.0);
        // 2^53 + 3 lies exactly between 2^53 + 2 and 2^53 + 4: the even one is 2^53 + 4.
        assert_eq!(nearest((1 << 53) + 3, Nanoseconds), 9_007_199_254_740_996.0);
        assert_eq!(nearest(0, Microseconds), 0.0);
    }

    #[test]
    fn nearest_whole_reads_a_float_times_a_multiplier_exactly() {
        assert_eq!(nearest_whole(0.1, Seconds), NearestWhole::Of(100_000_000));
        assert_eq!(nearest_whole(-1.5, Microseconds), NearestWhole::Of(-1_500));
        assert_eq!(nearest_whole(-0.0, Nanoseconds), NearestWhole::Of(0));
        assert_eq!(nearest_whole(0.5, Nanoseconds), NearestWhole::Of(0));
        assert_eq!(nearest_whole(1.5, Nanoseconds), NearestWhole::Of(2));
        assert_eq!(nearest_whole(2.5, Nanoseconds), NearestWhole::Of(2));
        assert_eq!(nearest_whole(1e-300, Seconds), NearestWhole::Of(0));
        assert_eq!(
            nearest_whole(f64::MIN_POSITIVE / 4.0, Nanoseconds),
            NearestWhole::Of(0)
        );
        assert_eq!(
            nearest_whole(-9_223_372_036_854_775_808.0, Nanoseconds),
            NearestWhole::Of(i64::MIN)
        );
        assert_eq!(
            nearest_whole(9_223_372_036_854_775_808.0, Nanoseconds),
            NearestWhole::OutOfRange
        );
        assert_eq!(nearest_whole(1e300, Milliseconds), NearestWhole::OutOfRange);
        assert_eq!(
            nearest_whole(f64::NAN, Nanoseconds),
            NearestWhole::NotFinite
        );
        assert_eq!(
            nearest_whole(f64::NEG_INFINITY, Microseconds),
            NearestWhole::NotFinite
        );
    }
}
