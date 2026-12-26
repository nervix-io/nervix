//! Decimal rounding kernel tests.
//!
//! Layer: test harness.
//!
//! - **Owns.** Reference cases for `round(value, digits)` and `round_half_even(value, digits)`
//!   computed with exact decimal arithmetic, agreement between the significand arithmetic, the
//!   decimal expansion it falls back to and a reference over big integers, the integer overflow and
//!   halfway boundaries, and how the kernels treat digit columns, a shared count and nulls.
//! - **Depends on.** The decimal rounding kernels, Arrow arrays and big integers.
//! - **Must not know.** Programs, registers or how the runtime records a failed lane.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use arrow_array::{
    Float32Array, Float64Array, Int8Array, Int64Array, UInt8Array, UInt64Array,
    types::{Float32Type, Float64Type},
};
use bigdecimal::num_bigint::BigUint;
use nervix_approx_into::CheckedApproxInto as _;

use super::*;

const BOTH_RULES: [Halves; 2] = [Halves::AwayFromZero, Halves::ToEven];

/// `(value, digits, expected bits)`, where each expected value is the `F64` nearest to the exact
/// decimal rounding of the value's binary value, computed with Python's `decimal` module at 3000
/// digits of precision and `ROUND_HALF_UP`, which rounds halves away from zero.
const F64_REFERENCES: [(f64, i16, u64); 33] = [
    // 0.15 is stored below 0.15, so it rounds down although its decimal digits look like a tie.
    (0.15, 1, 0x3fb9_9999_9999_999a),
    (2.675, 2, 0x4005_5c28_f5c2_8f5c),
    (1.005, 2, 0x3ff0_0000_0000_0000),
    // 0.125 is exactly a tie at two places, and a tie rounds away from zero.
    (0.125, 2, 0x3fc0_a3d7_0a3d_70a4),
    (-0.125, 2, 0xbfc0_a3d7_0a3d_70a4),
    (2.5, 0, 0x4008_0000_0000_0000),
    (-2.5, 0, 0xc008_0000_0000_0000),
    (0.499_999_999_999_999_94, 0, 0x0000_0000_0000_0000),
    (1_234.567_8, -2, 0x4092_c000_0000_0000),
    (1_250.0, -2, 0x4094_5000_0000_0000),
    (-1_250.0, -2, 0xc094_5000_0000_0000),
    // A negative value that rounds to zero keeps its sign.
    (-0.004, 2, 0x8000_0000_0000_0000),
    (123_456_789.123_456_79, 4, 0x419d_6f34_547e_76c9),
    (5e-324, 323, 0x0000_0000_0000_0000),
    (5e-324, 324, 0x0000_0000_0000_0001),
    // Rounding the largest value to a multiple of 10^308 overflows to an infinity.
    (f64::MAX, -308, 0x7ff0_0000_0000_0000),
    (1e22, -22, 0x4480_f0cf_064d_d592),
    (4.5e22, -23, 0x0000_0000_0000_0000),
    // 5e22 is stored below 5e22, so it is below half of 10^23.
    (5e22, -23, 0x0000_0000_0000_0000),
    (5.5e22, -23, 0x44b5_2d02_c7e1_4af6),
    (1.234_567_890_123_456_8e-10, 25, 0x3de0_f7bf_e5e2_538c),
    (5.960_464_477_539_063e-8, 23, 0x3e70_0000_0000_0000),
    (-5.960_464_477_539_063e-8, 23, 0xbe70_0000_0000_0000),
    (1.2345e30, -25, 0x462f_29c4_eeb1_55e5),
    (1e23, -22, 0x44b5_2d02_c7e1_4af6),
    (0.1, 20, 0x3fb9_9999_9999_999a),
    (0.1, 17, 0x3fb9_9999_9999_999a),
    (1e-7, 7, 0x3e7a_d7f2_9abc_af48),
    (4.567_89, 3, 0x4012_45a1_cac0_8312),
    (-4.567_89, 3, 0xc012_45a1_cac0_8312),
    (6.022_140_76e23, -20, 0x44df_e154_f457_ea13),
    (1.5, -400, 0x0000_0000_0000_0000),
    (f64::MAX, 400, 0x7fef_ffff_ffff_ffff),
];

/// The same with `ROUND_HALF_EVEN`, which rounds halves to the neighbour whose last digit is even.
const F64_HALF_TO_EVEN_REFERENCES: [(f64, i16, u64); 28] = [
    // 0.125 and 0.375 are exact halves at two places, between 12 and 13 and between 37 and 38.
    (0.125, 2, 0x3fbe_b851_eb85_1eb8),
    (-0.125, 2, 0xbfbe_b851_eb85_1eb8),
    (0.375, 2, 0x3fd8_51eb_851e_b852),
    (0.5, 0, 0x0000_0000_0000_0000),
    // A negative half that rounds to zero keeps its sign.
    (-0.5, 0, 0x8000_0000_0000_0000),
    (1.5, 0, 0x4000_0000_0000_0000),
    (2.5, 0, 0x4000_0000_0000_0000),
    (-2.5, 0, 0xc000_0000_0000_0000),
    (3.5, 0, 0x4010_0000_0000_0000),
    (50.0, -2, 0x0000_0000_0000_0000),
    (150.0, -2, 0x4069_0000_0000_0000),
    (1_250.0, -2, 0x4092_c000_0000_0000),
    (-1_250.0, -2, 0xc092_c000_0000_0000),
    (1_350.0, -2, 0x4095_e000_0000_0000),
    // The F64 nearest to 2.345 is above it and the one nearest to 2.335 below it, so neither is a
    // half, nor are 2.675 and 0.15, whose nearest values are below them.
    (2.345, 2, 0x4002_cccc_cccc_cccd),
    (2.335, 2, 0x4002_a3d7_0a3d_70a4),
    (2.675, 2, 0x4005_5c28_f5c2_8f5c),
    (0.15, 1, 0x3fb9_9999_9999_999a),
    // Halves of the largest power of ten an F64 represents exactly, and one just below a half.
    (5e21, -22, 0x0000_0000_0000_0000),
    (1.5e22, -22, 0x4490_f0cf_064d_d592),
    (2.5e22, -22, 0x4490_f0cf_064d_d592),
    // 2^-24 and 3 × 2^-24 are halves at 23 places, which only the decimal expansion decides.
    (5.960_464_477_539_063e-8, 23, 0x3e6f_ffff_ffff_ffff),
    (-5.960_464_477_539_063e-8, 23, 0xbe6f_ffff_ffff_ffff),
    (1.788_139_343_261_718_8e-7, 23, 0x3e88_0000_0000_0000),
    // The largest halves an F64 holds.
    (4_503_599_627_370_494.5, 0, 0x432f_ffff_ffff_fffc),
    (4_503_599_627_370_495.5, 0, 0x4330_0000_0000_0000),
    (f64::MAX, -308, 0x7ff0_0000_0000_0000),
    (5e-324, 323, 0x0000_0000_0000_0000),
];

/// `(value bits, digits, expected bits)` for `F32`, where each expected value is the `F32` nearest
/// to the exact decimal rounding of the value's binary value, with halves away from zero.
const F32_REFERENCES: [(u32, i16, u32); 16] = [
    // The F32 nearest to 0.15 is above 0.15, so it rounds up.
    (0x3e19_999a, 1, 0x3e4c_cccd),
    (0x402b_3333, 2, 0x402a_e148),
    (0x3e00_0000, 2, 0x3e05_1eb8),
    (0xbe00_0000, 2, 0xbe05_1eb8),
    (0x4020_0000, 0, 0x4040_0000),
    (0x449a_522b, -2, 0x4496_0000),
    (0xbb83_126f, 2, 0x8000_0000),
    (0x0000_0001, 44, 0x0000_0000),
    (0x0000_0001, 45, 0x0000_0001),
    (0x7f7f_ffff, -38, 0x7f61_b1e6),
    (0x2f07_bdff, 15, 0x2f07_be0e),
    (0x7f7f_c99e, -10, 0x7f7f_c99e),
    (0x7f7f_c99e, -11, 0x7f7f_c99e),
    (0x4b80_0000, -1, 0x4b80_0002),
    (0x3dcc_cccd, 9, 0x3dcc_cccd),
    (0x3fc0_0000, -60, 0x0000_0000),
];

/// The same with halves to the neighbour whose last digit is even.
const F32_HALF_TO_EVEN_REFERENCES: [(u32, i16, u32); 12] = [
    // 0.125, its negation and 0.375, halves at two places.
    (0x3e00_0000, 2, 0x3df5_c28f),
    (0xbe00_0000, 2, 0xbdf5_c28f),
    (0x3ec0_0000, 2, 0x3ec2_8f5c),
    // 0.5, 2.5 and 3.5.
    (0x3f00_0000, 0, 0x0000_0000),
    (0x4020_0000, 0, 0x4000_0000),
    (0x4060_0000, 0, 0x4080_0000),
    // 1250 and 1350.
    (0x449c_4000, -2, 0x4496_0000),
    (0x44a8_c000, -2, 0x44af_0000),
    // 5 × 10^9, half of the largest power of ten an F32 represents exactly.
    (0x4f95_02f9, -10, 0x0000_0000),
    // The F32 nearest to 2.345 and the one nearest to 2.335 are both above them.
    (0x4016_147b, 2, 0x4016_6666),
    (0x4015_70a4, 2, 0x4015_c28f),
    // 2^-11, a half at ten places.
    (0x3a00_0000, 10, 0x39ff_fffe),
];

/// The references of each rule for halves.
fn f64_references() -> Vec<(Halves, f64, i16, u64)> {
    let away_from_zero = F64_REFERENCES
        .into_iter()
        .map(|(value, digits, expected)| (Halves::AwayFromZero, value, digits, expected));
    let to_even = F64_HALF_TO_EVEN_REFERENCES
        .into_iter()
        .map(|(value, digits, expected)| (Halves::ToEven, value, digits, expected));
    away_from_zero.chain(to_even).collect()
}

/// The references of each rule for halves.
fn f32_references() -> Vec<(Halves, f32, i16, u32)> {
    let away_from_zero = F32_REFERENCES.into_iter().map(|(bits, digits, expected)| {
        (Halves::AwayFromZero, f32::from_bits(bits), digits, expected)
    });
    let to_even = F32_HALF_TO_EVEN_REFERENCES
        .into_iter()
        .map(|(bits, digits, expected)| (Halves::ToEven, f32::from_bits(bits), digits, expected));
    away_from_zero.chain(to_even).collect()
}

#[test]
fn floats_round_exactly_to_the_reference_decimal_rounding() {
    for (halves, value, digits, expected) in f64_references() {
        let rounded = value.rounded_to_digits(digits, halves);
        assert_eq!(
            rounded.to_bits(),
            expected,
            "{value:e} to {digits} digits, halves {halves:?}, gave {rounded:e}, expected {:e}",
            f64::from_bits(expected)
        );
    }
    for (halves, value, digits, expected) in f32_references() {
        let rounded = value.rounded_to_digits(digits, halves);
        assert_eq!(
            rounded.to_bits(),
            expected,
            "{value:e} to {digits} digits, halves {halves:?}, gave {rounded:e}, expected {:e}",
            f32::from_bits(expected)
        );
    }
}

#[test]
fn the_decimal_expansion_reproduces_every_reference_including_halves() {
    for (halves, value, digits, expected) in f64_references() {
        let rounded = value.rounded_by_decimal_expansion(value.binary_parts(), digits, halves);
        assert_eq!(
            rounded.to_bits(),
            expected,
            "{value:e} to {digits} digits, halves {halves:?}"
        );
    }
    for (halves, value, digits, expected) in f32_references() {
        let rounded = value.rounded_by_decimal_expansion(value.binary_parts(), digits, halves);
        assert_eq!(
            rounded.to_bits(),
            expected,
            "{value:e} to {digits} digits, halves {halves:?}"
        );
    }
}

#[test]
fn the_big_integer_reference_reproduces_every_reference() {
    for (halves, value, digits, expected) in f64_references() {
        let rounded = reference_rounding(value, digits, halves);
        assert_eq!(rounded.to_bits(), expected, "{value:e} to {digits} digits");
    }
    for (halves, value, digits, expected) in f32_references() {
        let rounded = reference_rounding(value, digits, halves);
        assert_eq!(rounded.to_bits(), expected, "{value:e} to {digits} digits");
    }
}

// Exact decimal ROUND_HALF_UP references, including the saved F64 fuzz finding.
#[rstest::rstest]
#[case::fractional(0x0f80_0000_0000_0000, 249, 0x0f7f_ffff_ffff_ffff)]
#[case::integer(0x4580_0000_0000_0000, -11, 0x457f_ffff_ffff_ffff)]
fn wide_powers_of_two_round_to_the_nearest_float(
    #[case] bits: u64,
    #[case] digits: i16,
    #[case] expected: u64,
) {
    for sign in [0, 1_u64 << 63] {
        let value = f64::from_bits(bits | sign);
        for halves in BOTH_RULES {
            let rounded = value.rounded_to_digits(digits, halves);
            assert_eq!(
                rounded.to_bits(),
                expected | sign,
                "{value:e} to {digits} digits, halves {halves:?}"
            );
        }
    }
}

#[rstest::rstest]
#[case::fractional(0x0c00_0000, 38, 0x0bff_ffff)]
#[case::integer(0x6b00_0000, -19, 0x6aff_ffff)]
fn narrow_powers_of_two_round_to_the_nearest_float(
    #[case] bits: u32,
    #[case] digits: i16,
    #[case] expected: u32,
) {
    for sign in [0, 1_u32 << 31] {
        let value = f32::from_bits(bits | sign);
        for halves in BOTH_RULES {
            let rounded = value.rounded_to_digits(digits, halves);
            assert_eq!(
                rounded.to_bits(),
                expected | sign,
                "{value:e} to {digits} digits, halves {halves:?}"
            );
        }
    }
}

#[test]
fn every_binade_boundary_and_its_neighbors_match_the_decimal_expansion() {
    for biased_exponent in 1..2047_u64 {
        let bits = biased_exponent << 52;
        for neighbor in [bits - 1, bits, bits + 1] {
            let value = f64::from_bits(neighbor);
            assert_boundary_rounding(value);
            assert_boundary_rounding(-value);
        }
    }
    for biased_exponent in 1..255_u32 {
        let bits = biased_exponent << 23;
        for neighbor in [bits - 1, bits, bits + 1] {
            let value = f32::from_bits(neighbor);
            assert_boundary_rounding(value);
            assert_boundary_rounding(-value);
        }
    }
}

/// Checks the decimal steps near the float's unit, including the half-unit below a binade.
fn assert_boundary_rounding<F: FloatBits>(value: F) {
    let unit_exponent = f64::from(value.binary_parts().exponent);
    let approximate_digits = (-unit_exponent / std::f64::consts::LOG2_10).floor();
    let digits: i16 = approximate_digits
        .checked_approx_into()
        .assured("a float's unit exponent gives a decimal count within ±324");
    for digits in [digits - 1, digits, digits + 1] {
        for halves in BOTH_RULES {
            assert_scalar_rounding(value, digits, halves);
        }
    }
}

/// A digit count as a column writes it. Most counts lie within forty places either side, around
/// every exactly representable power of ten; the rest reach the whole bound and beyond it, where a
/// count reads as the nearer end of the bound.
#[derive(Debug, bolero::TypeGenerator)]
enum DigitCount {
    Near(i8),
    Within(i16),
    Beyond(i64),
}

impl DigitCount {
    fn written(&self) -> i64 {
        match self {
            Self::Near(count) => i64::from(*count % 41),
            Self::Within(count) => i64::from(*count % (DIGITS_BOUND + 1)),
            Self::Beyond(count) => *count,
        }
    }
}

/// The count a written digit count rounds with: the count itself within the bound, and the nearer
/// end of the bound beyond it.
fn bounded_count(written: i128) -> i16 {
    let bound = i128::from(DIGITS_BOUND);
    i16::try_from(written.clamp(-bound, bound)).assured("the clamp keeps the count within ±400")
}

/// A generated float to round and the digit count it is rounded with.
#[derive(Debug, bolero::TypeGenerator)]
enum RoundedValue {
    /// Any bit pattern of the type: subnormals, extremes, signed zeros and non-finite values.
    Bits { bits: u64, digits: DigitCount },
    /// Any `F64` bit pattern, narrowed to `F32`, rounded at a place within its own significant
    /// digits, so the rounding moves the value.
    Scaled { bits: u64, place: i8 },
    /// `significand × 10^exponent`, read as the nearest float of each type, rounded at a place
    /// within its digits: decimal digits that look like a tie, which the binary value lies to one
    /// side of.
    Decimal {
        significand: i32,
        exponent: i8,
        place: i8,
    },
    /// `±(2 × odd + 1) / 2^places`, an exact binary tie whose last decimal digit is a 5, rounded to
    /// one place fewer.
    Tie {
        odd: u32,
        places: u8,
        negative: bool,
    },
}

impl RoundedValue {
    fn wide(&self) -> f64 {
        match self {
            Self::Bits { bits, .. } | Self::Scaled { bits, .. } => f64::from_bits(*bits),
            Self::Decimal {
                significand,
                exponent,
                ..
            } => Self::decimal_text(*significand, *exponent)
                .parse()
                .assured("a signed integer significand and exponent are valid float syntax"),
            Self::Tie {
                odd,
                places,
                negative,
            } => {
                let doubled = u64::from(*odd)
                    .checked_mul(2)
                    .assured("twice a u32 is below 2^33");
                let numerator = doubled
                    .checked_add(1)
                    .assured("twice a u32 plus one is below 2^33");
                let numerator: f64 = numerator.approx_into();
                let exponent = -i32::from(Self::tie_places(*places));
                let magnitude = numerator * 2_f64.powi(exponent);
                if *negative { -magnitude } else { magnitude }
            }
        }
    }

    fn narrow(&self) -> f32 {
        match self {
            Self::Bits { bits, .. } => {
                let high = u32::try_from(bits >> 32).assured("the high half of a u64 fits u32");
                f32::from_bits(high)
            }
            Self::Decimal {
                significand,
                exponent,
                ..
            } => Self::decimal_text(*significand, *exponent)
                .parse()
                .assured("a signed integer significand and exponent are valid float syntax"),
            Self::Scaled { .. } | Self::Tie { .. } => self.wide().approx_into(),
        }
    }

    /// The digit count as the column writes it.
    fn written_digits(&self) -> i64 {
        match self {
            Self::Bits { digits, .. } => digits.written(),
            Self::Scaled { place, .. } => {
                let wide = self.wide();
                let place = i64::from(*place % 20);
                if !wide.is_finite() || wide == 0.0 {
                    return place;
                }
                // The power of ten of the value's leading digit, so the place counts the digits
                // kept after it; an estimate one off still lands within the significant digits.
                let scale = wide.abs().log10().floor();
                let scale: i64 = scale
                    .checked_approx_into()
                    .assured("the leading power of ten of a finite F64 is within ±324");
                place - scale
            }
            Self::Decimal {
                exponent, place, ..
            } => i64::from(*place % 10) - i64::from(*exponent % 31),
            Self::Tie { places, .. } => i64::from(Self::tie_places(*places)) - 1,
        }
    }

    fn decimal_text(significand: i32, exponent: i8) -> String {
        format!("{}e{}", significand % 10_000_000, exponent % 31)
    }

    /// Between one and sixty fractional binary places, so the tie is a normal value of both types.
    fn tie_places(places: u8) -> u8 {
        places % 60 + 1
    }
}

/// One lane of a generated column pair: the value, its digit count and whether either is null.
#[derive(Debug, bolero::TypeGenerator)]
struct FloatLane {
    value: RoundedValue,
    null_value: bool,
    null_digits: bool,
}

impl FloatLane {
    /// The lane's value as `value` reads it for the column's type, or a null.
    fn value_cell<T>(&self, value: &impl Fn(&RoundedValue) -> T) -> Option<T> {
        if self.null_value {
            return None;
        }
        Some(value(&self.value))
    }

    /// The lane's digit count as its column writes it, or a null.
    fn digits_cell(&self) -> Option<i64> {
        if self.null_digits {
            return None;
        }
        Some(self.value.written_digits())
    }

    /// Whether the value or the digit count of the lane is null.
    fn has_null(&self) -> bool {
        self.null_value || self.null_digits
    }
}

/// The bits of a float, which compare NaN payloads and signed zeros exactly.
trait FloatBits: DecimalRounding + Copy + std::fmt::Debug {
    fn bits(self) -> u64;
}

impl FloatBits for f64 {
    fn bits(self) -> u64 {
        self.to_bits()
    }
}

impl FloatBits for f32 {
    fn bits(self) -> u64 {
        u64::from(self.to_bits())
    }
}

impl BinaryParts {
    /// The fractional decimal digits of the value's exact expansion: a lowest set bit of `2^-n`
    /// gives exactly `n` of them.
    fn fraction_digits(self) -> i64 {
        let lowest_set_bit =
            i64::from(self.exponent) + i64::from(self.significand.trailing_zeros());
        if lowest_set_bit < 0 {
            -lowest_set_bit
        } else {
            0
        }
    }
}

/// The float nearest to the exact rounding of a finite nonzero `value`, over big integers and with
/// none of the kernel's own steps: the value is a fraction of two of them, counted in multiples of
/// the power of ten it is rounded to.
fn reference_rounding<F: FloatBits>(value: F, digits: i16, halves: Halves) -> F {
    let BinaryParts {
        negative,
        significand,
        exponent,
    } = value.binary_parts();
    let mut numerator = BigUint::from(significand);
    let mut denominator = BigUint::from(1_u8);
    let power_of_ten = BigUint::from(10_u8).pow(u32::from(digits.unsigned_abs()));
    if digits >= 0 {
        numerator *= power_of_ten;
    } else {
        denominator *= power_of_ten;
    }
    let power_of_two = BigUint::from(1_u8) << exponent.unsigned_abs();
    if exponent >= 0 {
        numerator *= power_of_two;
    } else {
        denominator *= power_of_two;
    }
    let whole = &numerator / &denominator;
    let doubled_remainder = (&numerator % &denominator) * 2_u8;
    let goes_up = match doubled_remainder.cmp(&denominator) {
        Ordering::Less => false,
        Ordering::Equal => match halves {
            Halves::AwayFromZero => true,
            Halves::ToEven => whole.bit(0),
        },
        Ordering::Greater => true,
    };
    let multiples = if goes_up { whole + 1_u8 } else { whole };
    let written = format!("{multiples}e{}", -i32::from(digits));
    let Ok(magnitude) = written.parse::<F>() else {
        panic!("{written} is a decimal number");
    };
    if negative { -magnitude } else { magnitude }
}

/// The scalar rounding of one value, checked against the exact decimal expansion and against the
/// reference over big integers: the value of the type nearest to the exact rounding. A value with no
/// more fractional digits than the count is already its own rounding, and rounding is symmetric
/// about zero.
fn assert_scalar_rounding<F: FloatBits>(value: F, digits: i16, halves: Halves) -> F {
    let rounded = value.rounded_to_digits(digits, halves);
    let case = format!("{value:?} to {digits} digits, halves {halves:?}");
    if value.is_nan_value() {
        assert!(rounded.is_nan_value(), "{case}, gave {rounded:?}");
        return rounded;
    }
    if !value.is_finite_value() || value == F::default() {
        assert_eq!(
            rounded.bits(),
            value.bits(),
            "{case}, changed an infinity or a zero to {rounded:?}"
        );
        return rounded;
    }
    let parts = value.binary_parts();
    let expanded = value.rounded_by_decimal_expansion(parts, digits, halves);
    assert_eq!(
        rounded.bits(),
        expanded.bits(),
        "{case}, gave {rounded:?}, the decimal expansion {expanded:?}"
    );
    let expected = reference_rounding(value, digits, halves);
    assert_eq!(
        rounded.bits(),
        expected.bits(),
        "{case}, gave {rounded:?}, the reference {expected:?}"
    );
    if i64::from(digits) >= parts.fraction_digits() {
        assert_eq!(
            rounded.bits(),
            value.bits(),
            "{case}, which hold every fractional digit of the value"
        );
    }
    let mirrored = (-value).rounded_to_digits(digits, halves);
    assert_eq!(
        mirrored.bits(),
        (-rounded).bits(),
        "{case}, is not symmetric about zero"
    );
    rounded
}

/// A column of digit counts as a kernel reads it.
fn digits_of<T: ArrowPrimitiveType>(counts: &PrimitiveArray<T>) -> RoundingDigits {
    RoundingDigits::of(Operand::Column(counts)).assured("an integer column holds digit counts")
}

/// One digit count, or a null, that every lane of a batch shares.
fn shared_digits(count: Option<i64>) -> RoundingDigits {
    let count = Int64Array::from(vec![count]);
    RoundingDigits::of(Operand::Scalar(&count)).assured("an integer holds a digit count")
}

/// A count the whole batch shares rounds as a column repeating it does, the values and the failed
/// lanes alike.
fn assert_shared_count<T: ArrowPrimitiveType>(
    count: Option<i64>,
    lanes: usize,
    round: impl Fn(&RoundingDigits) -> Checked<T>,
) {
    let from_shared = round(&shared_digits(count));
    let from_column = round(&digits_of(&Int64Array::from(vec![count; lanes])));
    assert_eq!(from_shared.column, from_column.column, "count {count:?}");
    assert!(
        from_shared.failed.lanes().eq(from_column.failed.lanes()),
        "count {count:?}"
    );
}

/// Rounds a column pair through the batch kernel and compares every lane with the scalar rounding
/// of its value: a null value or count makes the lane null without failing it, and a lane whose
/// value or result is NaN or an infinity fails and is null.
fn assert_rounded_column<T>(
    lanes: &[FloatLane],
    halves: Halves,
    value: impl Fn(&RoundedValue) -> T::Native,
) where
    T: ArrowPrimitiveType,
    T::Native: FloatBits,
{
    let values = PrimitiveArray::<T>::from_iter(lanes.iter().map(|lane| lane.value_cell(&value)));
    let digits = Int64Array::from_iter(lanes.iter().map(FloatLane::digits_cell));
    let rounded = digits_of(&digits).round_floats(&values, halves);
    if let Some(first) = lanes.first() {
        assert_shared_count(first.digits_cell(), lanes.len(), |digits| {
            digits.round_floats(&values, halves)
        });
    }
    let failed = rounded.failed.lanes().collect::<Vec<_>>();
    let mut expected_failed = Vec::new();
    for (index, lane) in lanes.iter().enumerate() {
        let digits = bounded_count(i128::from(lane.value.written_digits()));
        let scalar = assert_scalar_rounding(value(&lane.value), digits, halves);
        if lane.has_null() {
            assert!(
                rounded.column.is_null(index),
                "lane {index} has a null operand"
            );
            continue;
        }
        if !scalar.is_finite_value() {
            expected_failed.push(index);
            assert!(rounded.column.is_null(index), "failed lane {index} is null");
            continue;
        }
        assert!(rounded.column.is_valid(index), "lane {index}");
        assert_eq!(
            rounded.column.value(index).bits(),
            scalar.bits(),
            "lane {index}"
        );
    }
    assert_eq!(failed, expected_failed);
}

#[test]
fn bolero_rounded_float_columns_match_the_exact_decimal_expansion() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(1024)
        .with_type::<Vec<FloatLane>>()
        .for_each(|lanes| {
            for halves in BOTH_RULES {
                assert_rounded_column::<Float64Type>(lanes, halves, RoundedValue::wide);
                assert_rounded_column::<Float32Type>(lanes, halves, RoundedValue::narrow);
            }
        });
}

/// An integer type generated from raw bits, with the reference rounding computed in `i128`.
trait ReferenceInteger: IntegerRounding + Copy + std::fmt::Debug + PartialEq {
    type Arrow: ArrowPrimitiveType<Native = Self>;
    const MIN: Self;
    const MAX: Self;

    fn from_raw(raw: u64) -> Self;

    /// The value `wide` names, which lies within the type.
    fn from_wide(wide: i128) -> Self;

    /// The type's value nearest to `value`, as a column of digit counts of this type writes it.
    fn digits_from(value: i64) -> Self;
}

macro_rules! reference_integer {
    ($($native:ty => $arrow:ty);+ $(;)?) => {$(
        impl ReferenceInteger for $native {
            type Arrow = $arrow;
            const MIN: Self = <$native>::MIN;
            const MAX: Self = <$native>::MAX;

            fn from_raw(raw: u64) -> Self {
                let bytes = raw.to_le_bytes();
                let (low, _) = bytes.split_at(size_of::<Self>());
                Self::from_le_bytes(low.try_into().assured("the slice has the type's byte width"))
            }

            fn from_wide(wide: i128) -> Self {
                Self::try_from(wide).assured("the caller keeps the value within the type")
            }

            fn digits_from(value: i64) -> Self {
                let clamped = i128::from(value)
                    .clamp(i128::from(Self::MIN), i128::from(Self::MAX));
                Self::try_from(clamped).assured("the clamp keeps the value within the type")
            }
        }
    )+};
}

reference_integer!(
    u8 => UInt8Type;
    i8 => Int8Type;
    u16 => UInt16Type;
    i16 => Int16Type;
    u32 => UInt32Type;
    i32 => Int32Type;
    u64 => UInt64Type;
    i64 => Int64Type;
);

/// The multiple of `10^-digits` nearest to `value`, computed directly in 128-bit arithmetic, or
/// `None` where it falls outside the type.
fn reference_integer_rounding<N: ReferenceInteger>(
    value: N,
    digits: i16,
    halves: Halves,
) -> Option<N> {
    if digits >= 0 {
        return Some(value);
    }
    let exponent = u32::from(digits.unsigned_abs());
    // Half of a power of ten above 10^38 exceeds every value of every type.
    if exponent > 38 {
        return Some(N::default());
    }
    let power = 10_u128
        .checked_pow(exponent)
        .assured("every power of ten up to 10^38 is below 2^127");
    let wide: i128 = value.into();
    let magnitude = wide.unsigned_abs();
    let half = power / 2;
    let raised = magnitude
        .checked_add(half)
        .assured("a magnitude below 2^64 plus half of at most 10^38 is below 2^127");
    let mut multiples = raised / power;
    // Half of a power of ten more is a multiple of it only for a value exactly halfway.
    let is_halfway = raised % power == 0;
    if is_halfway && halves == Halves::ToEven && multiples % 2 == 1 {
        multiples -= 1;
    }
    let magnitude =
        i128::try_from(multiples * power).assured("the rounded magnitude is below 2^127");
    let signed = if wide < 0 { -magnitude } else { magnitude };
    N::try_from(signed).ok()
}

/// How a generated integer lane builds its value.
#[derive(Debug, bolero::TypeGenerator)]
enum IntegerValue {
    /// Any value of the type.
    Raw(u64),
    /// Within a short distance of the type's largest value, where rounding up overflows.
    NearMax(u16),
    /// Within a short distance of the type's smallest value.
    NearMin(u16),
    /// Exactly halfway between two multiples of `10^place`, rounded at that place.
    Halfway {
        place: u8,
        multiple: u16,
        negative: bool,
    },
}

/// A value exactly halfway between two multiples of `10^place`.
struct Halfway<N> {
    value: N,
    place: u32,
}

impl<N: ReferenceInteger> Halfway<N> {
    /// The halfway value the generated numbers name, with the place held to the powers of ten the
    /// type holds half of, and the multiple below the value to those that keep it within the type.
    fn new(place: u8, multiple: u16, negative: bool) -> Self {
        let greatest: i128 = N::MAX.into();
        let mut places = 1;
        while 10_i128.pow(places + 1) / 2 <= greatest {
            places += 1;
        }
        let place = u32::from(place) % places + 1;
        let power = 10_i128.pow(place);
        let half = power / 2;
        let multiples = (greatest - half) / power + 1;
        let magnitude = i128::from(multiple) % multiples * power + half;
        let least: i128 = N::MIN.into();
        let value = if negative && least < 0 {
            -magnitude
        } else {
            magnitude
        };
        Self {
            value: N::from_wide(value),
            place,
        }
    }
}

#[derive(Debug, bolero::TypeGenerator)]
struct IntegerLane {
    value: IntegerValue,
    digits: DigitCount,
    null_value: bool,
    null_digits: bool,
}

impl IntegerLane {
    /// The lane's value as a value of `N`, or a null.
    fn value_cell<N: ReferenceInteger>(&self) -> Option<N> {
        if self.null_value {
            return None;
        }
        Some(self.value.value::<N>())
    }

    /// The digit count a value of `N` is rounded with, as its column writes it. A halfway value is
    /// rounded at the place it is halfway at.
    fn written_digits<N: ReferenceInteger>(&self) -> i64 {
        match self.value {
            IntegerValue::Halfway {
                place,
                multiple,
                negative,
            } => -i64::from(Halfway::<N>::new(place, multiple, negative).place),
            IntegerValue::Raw(_) | IntegerValue::NearMax(_) | IntegerValue::NearMin(_) => {
                self.digits.written()
            }
        }
    }

    /// The lane's digit count as its column writes it, or a null.
    fn digits_cell<N: ReferenceInteger>(&self) -> Option<i64> {
        if self.null_digits {
            return None;
        }
        Some(self.written_digits::<N>())
    }

    /// Whether the value or the digit count of the lane is null.
    fn has_null(&self) -> bool {
        self.null_value || self.null_digits
    }
}

#[derive(Debug, bolero::TypeGenerator)]
struct IntegerColumn {
    width: u8,
    digits_width: u8,
    lanes: Vec<IntegerLane>,
}

impl IntegerValue {
    fn value<N: ReferenceInteger>(&self) -> N {
        let minimum: i128 = N::MIN.into();
        let maximum: i128 = N::MAX.into();
        match self {
            Self::Raw(raw) => N::from_raw(*raw),
            Self::NearMax(distance) => {
                let wide = maximum - i128::from(*distance);
                N::from_wide(wide.max(minimum))
            }
            Self::NearMin(distance) => {
                let wide = minimum + i128::from(*distance);
                N::from_wide(wide.min(maximum))
            }
            Self::Halfway {
                place,
                multiple,
                negative,
            } => Halfway::new(*place, *multiple, *negative).value,
        }
    }
}

/// Rounds a generated integer column through the batch kernel and compares every lane with the
/// scalar rounding and its 128-bit reference: a lane whose multiple does not fit the type fails and
/// is null, and a null value or count makes the lane null without failing it.
fn assert_rounded_integers<N: ReferenceInteger>(column: &IntegerColumn, halves: Halves) {
    let values = PrimitiveArray::<N::Arrow>::from_iter(
        column.lanes.iter().map(IntegerLane::value_cell::<N>),
    );
    let digits = Int64Array::from_iter(column.lanes.iter().map(IntegerLane::digits_cell::<N>));
    let rounded = digits_of(&digits).round_integers(&values, halves);
    if let Some(first) = column.lanes.first() {
        assert_shared_count(first.digits_cell::<N>(), column.lanes.len(), |digits| {
            digits.round_integers(&values, halves)
        });
    }
    let failed = rounded.failed.lanes().collect::<Vec<_>>();
    let mut expected_failed = Vec::new();
    for (index, lane) in column.lanes.iter().enumerate() {
        let value = lane.value.value::<N>();
        let digits = bounded_count(i128::from(lane.written_digits::<N>()));
        let expected = reference_integer_rounding(value, digits, halves);
        assert_eq!(
            value.rounded_to_digits(digits, halves),
            expected,
            "{value:?} to {digits} digits, halves {halves:?}"
        );
        if lane.has_null() {
            assert!(
                rounded.column.is_null(index),
                "lane {index} has a null operand"
            );
            continue;
        }
        let Some(expected) = expected else {
            expected_failed.push(index);
            assert!(rounded.column.is_null(index), "failed lane {index} is null");
            continue;
        };
        assert!(rounded.column.is_valid(index), "lane {index}");
        assert_eq!(rounded.column.value(index), expected, "lane {index}");
    }
    assert_eq!(failed, expected_failed);
}

/// Reads the generated digit counts through a column of type `N`, and the first of them as a count
/// every lane shares, and compares each with the count it rounds with: the value itself within the
/// bound and the nearer end beyond it, with every null kept.
fn assert_digit_operand<N: ReferenceInteger>(column: &IntegerColumn) {
    let mut written = Vec::with_capacity(column.lanes.len());
    for lane in &column.lanes {
        let count = if lane.null_digits {
            None
        } else {
            Some(N::digits_from(lane.digits.written()))
        };
        written.push(count);
    }
    let expected = written
        .iter()
        .map(|count| count.map(|count| bounded_count(count.into())))
        .collect::<Vec<_>>();
    let counts = PrimitiveArray::<N::Arrow>::from_iter(written);
    let RoundingDigits::PerLane(read) = digits_of(&counts) else {
        panic!("a column holds one count for each lane");
    };
    assert_eq!(read, Int16Array::from(expected.clone()));
    let Some(first) = expected.first() else {
        return;
    };
    let count = counts.slice(0, 1);
    let Some(RoundingDigits::Shared(read)) = RoundingDigits::of(Operand::Scalar(&count)) else {
        panic!("a scalar holds one count every lane shares");
    };
    assert_eq!(read, Int16Array::from(vec![*first]));
}

#[test]
fn bolero_rounded_integer_columns_match_a_wide_reference() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(1024)
        .with_type::<IntegerColumn>()
        .for_each(|column| {
            for halves in BOTH_RULES {
                match column.width % 8 {
                    0 => assert_rounded_integers::<u8>(column, halves),
                    1 => assert_rounded_integers::<i8>(column, halves),
                    2 => assert_rounded_integers::<u16>(column, halves),
                    3 => assert_rounded_integers::<i16>(column, halves),
                    4 => assert_rounded_integers::<u32>(column, halves),
                    5 => assert_rounded_integers::<i32>(column, halves),
                    6 => assert_rounded_integers::<u64>(column, halves),
                    _ => assert_rounded_integers::<i64>(column, halves),
                }
            }
            match column.digits_width % 8 {
                0 => assert_digit_operand::<u8>(column),
                1 => assert_digit_operand::<i8>(column),
                2 => assert_digit_operand::<u16>(column),
                3 => assert_digit_operand::<i16>(column),
                4 => assert_digit_operand::<u32>(column),
                5 => assert_digit_operand::<i32>(column),
                6 => assert_digit_operand::<u64>(column),
                _ => assert_digit_operand::<i64>(column),
            }
        });
}

#[test]
fn non_finite_values_and_zeros_are_returned_unchanged() {
    for digits in [-400, -3, 0, 2, 400] {
        for halves in BOTH_RULES {
            assert!(f64::NAN.rounded_to_digits(digits, halves).is_nan());
            assert_eq!(
                f64::INFINITY.rounded_to_digits(digits, halves),
                f64::INFINITY
            );
            assert_eq!(
                (-0.0_f64).rounded_to_digits(digits, halves).to_bits(),
                (-0.0_f64).to_bits()
            );
            assert_eq!(
                f32::NEG_INFINITY.rounded_to_digits(digits, halves),
                f32::NEG_INFINITY
            );
        }
    }
}

#[test]
fn the_power_of_two_exponent_of_each_power_of_ten_is_exact() {
    for exponent_of_ten in 0..=38_i32 {
        let power = 10_u128.pow(u32::try_from(exponent_of_ten).expect("nonnegative"));
        let expected = i32::try_from(power.ilog2()).expect("below 128");
        assert_eq!(
            binary_exponent_of_power_of_ten(exponent_of_ten),
            expected,
            "10^{exponent_of_ten}"
        );
    }
    for exponent_of_ten in 39..=i32::from(DIGITS_BOUND) {
        let expected = (f64::from(exponent_of_ten) * std::f64::consts::LOG2_10).floor();
        assert_eq!(
            f64::from(binary_exponent_of_power_of_ten(exponent_of_ten)),
            expected,
            "10^{exponent_of_ten}"
        );
    }
}

#[test]
fn integers_round_to_multiples_of_powers_of_ten() {
    // Away from zero and to even: the two rules differ only where the value is halfway.
    let cases: [(i64, i16, Option<i64>, Option<i64>); 16] = [
        (1_234, 0, Some(1_234), Some(1_234)),
        (1_234, 3, Some(1_234), Some(1_234)),
        (1_234, -1, Some(1_230), Some(1_230)),
        (1_235, -1, Some(1_240), Some(1_240)),
        (1_245, -1, Some(1_250), Some(1_240)),
        (-1_245, -1, Some(-1_250), Some(-1_240)),
        (-1_235, -1, Some(-1_240), Some(-1_240)),
        (-1_234, -2, Some(-1_200), Some(-1_200)),
        (499, -3, Some(0), Some(0)),
        (500, -3, Some(1_000), Some(0)),
        (501, -3, Some(1_000), Some(1_000)),
        (
            i64::MIN,
            -18,
            Some(-9_000_000_000_000_000_000),
            Some(-9_000_000_000_000_000_000),
        ),
        (5_000_000_000_000_000_000, -19, None, Some(0)),
        (i64::MAX, -19, None, None),
        (i64::MAX, -20, Some(0), Some(0)),
        (i64::MIN, -400, Some(0), Some(0)),
    ];
    for (value, digits, away_from_zero, to_even) in cases {
        assert_eq!(
            value.rounded_to_digits(digits, Halves::AwayFromZero),
            away_from_zero,
            "{value} to {digits} digits"
        );
        assert_eq!(
            value.rounded_to_digits(digits, Halves::ToEven),
            to_even,
            "{value} to {digits} digits, halves to even"
        );
    }
}

#[test]
fn a_multiple_the_integer_type_does_not_hold_is_no_result() {
    for halves in BOTH_RULES {
        assert_eq!(124_i8.rounded_to_digits(-1, halves), Some(120));
        assert_eq!(126_i8.rounded_to_digits(-1, halves), None);
        assert_eq!((-126_i8).rounded_to_digits(-1, halves), None);
        assert_eq!((-124_i8).rounded_to_digits(-1, halves), Some(-120));
        assert_eq!(254_u8.rounded_to_digits(-1, halves), Some(250));
        // Halfway between 250 and 260, and 26 is the even count of tens.
        assert_eq!(255_u8.rounded_to_digits(-1, halves), None);
        assert_eq!(249_u8.rounded_to_digits(-2, halves), Some(200));
        assert_eq!(
            14_999_999_999_999_999_999_u64.rounded_to_digits(-19, halves),
            Some(10_000_000_000_000_000_000)
        );
        assert_eq!(u64::MAX.rounded_to_digits(-19, halves), None);
    }
    // Halfway, so only the rule that goes away from zero leaves the type.
    assert_eq!(125_i8.rounded_to_digits(-1, Halves::AwayFromZero), None);
    assert_eq!(125_i8.rounded_to_digits(-1, Halves::ToEven), Some(120));
    assert_eq!((-125_i8).rounded_to_digits(-1, Halves::AwayFromZero), None);
    assert_eq!((-125_i8).rounded_to_digits(-1, Halves::ToEven), Some(-120));
    assert_eq!(250_u8.rounded_to_digits(-2, Halves::AwayFromZero), None);
    assert_eq!(250_u8.rounded_to_digits(-2, Halves::ToEven), Some(200));
}

#[test]
fn digit_counts_of_every_integer_type_are_held_within_the_bound() {
    let wide = digits_of(&Int64Array::from(vec![i64::MIN, -3, 2, i64::MAX]));
    let RoundingDigits::PerLane(counts) = wide else {
        panic!("a column holds one count for each lane");
    };
    assert_eq!(counts, Int16Array::from(vec![-400, -3, 2, 400]));

    let RoundingDigits::PerLane(counts) = digits_of(&UInt64Array::from(vec![0, u64::MAX])) else {
        panic!("a column holds one count for each lane");
    };
    assert_eq!(counts, Int16Array::from(vec![0, 400]));

    let RoundingDigits::PerLane(counts) = digits_of(&Int8Array::from(vec![-128, 127])) else {
        panic!("a column holds one count for each lane");
    };
    assert_eq!(counts, Int16Array::from(vec![-128, 127]));

    let RoundingDigits::Shared(count) = shared_digits(Some(i64::MAX)) else {
        panic!("a scalar holds one count every lane shares");
    };
    assert_eq!(count, Int16Array::from(vec![400]));

    let fractions = Float64Array::from(vec![1.0]);
    assert!(RoundingDigits::of(Operand::Column(&fractions)).is_none());
}

#[test]
fn a_null_value_or_digit_count_nulls_the_lane_without_failing_it() {
    let values = Float64Array::from(vec![Some(2.675), None, Some(f64::NAN), Some(1.25)]);
    let digits = digits_of(&UInt8Array::from(vec![Some(2), Some(2), Some(1), None]));

    let rounded = digits.round_floats(&values, Halves::AwayFromZero);

    assert_eq!(rounded.column.value(0).to_bits(), 2.67_f64.to_bits());
    assert!(rounded.column.is_null(1));
    assert!(rounded.column.is_null(3));
    assert_eq!(rounded.failed.lanes().collect::<Vec<_>>(), [2]);

    let narrow = Float32Array::from(vec![Some(0.125_f32), Some(f32::MAX)]);
    let negative_digits = digits_of(&Int64Array::from(vec![2, -38]));
    let rounded = negative_digits.round_floats(&narrow, Halves::AwayFromZero);
    assert_eq!(rounded.column.value(0).to_bits(), 0x3e05_1eb8);
    assert_eq!(rounded.column.value(1).to_bits(), 0x7f61_b1e6);
    assert_eq!(rounded.failed.lanes().count(), 0);

    let integers = Int8Array::from(vec![Some(125), Some(124), None]);
    let tens = shared_digits(Some(-1));
    let rounded = tens.round_integers(&integers, Halves::AwayFromZero);
    assert_eq!(rounded.failed.lanes().collect::<Vec<_>>(), [0]);
    assert!(rounded.column.is_null(0));
    assert_eq!(rounded.column.value(1), 120);
    assert!(rounded.column.is_null(2));

    // A null count every lane shares nulls them all, and none fails.
    let nothing = shared_digits(None).round_integers(&integers, Halves::ToEven);
    assert_eq!(nothing.column.null_count(), 3);
    assert_eq!(nothing.failed.lanes().count(), 0);
}
