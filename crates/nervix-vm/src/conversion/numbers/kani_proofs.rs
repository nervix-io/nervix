//! Proofs of the decisions a float conversion makes for every float: whether a float is a whole
//! number an integer type holds, and whether an `F64` has an `F32` inside the `F32` range.

use nervix_approx_into::CheckedApproxFrom;

use super::{SourceFloat, whole_number};

/// The integer the bits of an `F64` name, when it is finite, has no fraction and is below 2^64 in
/// magnitude, the bound of every integer type a conversion reaches. It reads the bits alone, so it
/// shares no floating-point operation with the decision it checks.
fn exact_integer(bits: u64) -> Option<i128> {
    let exponent = (bits >> 52) & 0x7FF;
    let mantissa = (bits & ((1_u64 << 52) - 1)) | (1_u64 << 52);
    let magnitude = match exponent {
        // Zero and the subnormals, all below one in magnitude, so only zero is whole.
        0 => {
            if bits & !(1_u64 << 63) != 0 {
                return None;
            }
            0
        }
        // Normal values below one in magnitude.
        1..=1022 => return None,
        // Values whose lowest `1075 - exponent` mantissa bits weigh less than one.
        1023..=1075 => {
            let fraction_bits = 1075 - exponent;
            if mantissa & ((1_u64 << fraction_bits) - 1) != 0 {
                return None;
            }
            mantissa >> fraction_bits
        }
        // Whole values below 2^64: a 53-bit mantissa shifted by at most 11 places.
        1076..=1086 => mantissa << (exponent - 1075),
        // 2^64 and beyond, the infinities and NaN.
        _ => return None,
    };
    let magnitude = i128::from(magnitude);
    if bits >> 63 == 1 {
        Some(-magnitude)
    } else {
        Some(magnitude)
    }
}

/// An integer type's range, and the floats on either side of its bounds that a proof must reach.
struct IntegerRange {
    low: i128,
    high: i128,
    /// The largest float inside the range.
    largest: f64,
    /// The smallest whole float above the range.
    past: f64,
    /// The smallest float inside the range.
    smallest: f64,
    /// The largest whole float below the range.
    below: f64,
    /// A float with a fraction whose integer part lies inside the range, so only the whole-number
    /// rule refuses it.
    truncated_inside: f64,
}

/// Checks the decision of whether an arbitrary `F64` converts to the integer type `I`, whose range
/// `range` describes, against the exact integer its bits name.
fn check_whole<I>(range: &IntegerRange)
where
    I: CheckedApproxFrom<f64> + Default + Into<i128>,
{
    let value: f64 = kani::any();
    kani::cover!(value == range.largest, "the largest float inside the range");
    kani::cover!(
        value == range.past,
        "the smallest whole float above the range"
    );
    kani::cover!(
        value == range.smallest,
        "the smallest float inside the range"
    );
    kani::cover!(
        value == range.below,
        "the largest whole float below the range"
    );
    kani::cover!(
        value == range.truncated_inside,
        "a fraction whose integer part lies inside the range"
    );
    kani::cover!(value.to_bits() == (-0.0_f64).to_bits(), "negative zero");
    kani::cover!(value.is_nan(), "NaN");
    let (converted, failed): (I, bool) = whole_number(value);
    match exact_integer(value.to_bits()) {
        Some(exact) if range.low <= exact && exact <= range.high => {
            assert!(!failed);
            assert!(converted.into() == exact);
        }
        _ => {
            // A fraction, NaN, an infinity, or a whole number outside the range fails, and the
            // failed lane holds the default value.
            assert!(failed);
            assert!(converted.into() == 0);
        }
    }
}

#[kani::proof]
fn f64_whole_numbers_inside_the_u8_range() {
    check_whole::<u8>(&IntegerRange {
        low: 0,
        high: i128::from(u8::MAX),
        largest: 255.0,
        past: 256.0,
        smallest: 0.0,
        below: -1.0,
        truncated_inside: 255.5,
    });
}

#[kani::proof]
fn f64_whole_numbers_inside_the_i8_range() {
    check_whole::<i8>(&IntegerRange {
        low: i128::from(i8::MIN),
        high: i128::from(i8::MAX),
        largest: 127.0,
        past: 128.0,
        smallest: -128.0,
        below: -129.0,
        truncated_inside: -128.5,
    });
}

#[kani::proof]
fn f64_whole_numbers_inside_the_u16_range() {
    check_whole::<u16>(&IntegerRange {
        low: 0,
        high: i128::from(u16::MAX),
        largest: 65_535.0,
        past: 65_536.0,
        smallest: 0.0,
        below: -1.0,
        truncated_inside: 65_535.5,
    });
}

#[kani::proof]
fn f64_whole_numbers_inside_the_i16_range() {
    check_whole::<i16>(&IntegerRange {
        low: i128::from(i16::MIN),
        high: i128::from(i16::MAX),
        largest: 32_767.0,
        past: 32_768.0,
        smallest: -32_768.0,
        below: -32_769.0,
        truncated_inside: -32_768.5,
    });
}

#[kani::proof]
fn f64_whole_numbers_inside_the_u32_range() {
    check_whole::<u32>(&IntegerRange {
        low: 0,
        high: i128::from(u32::MAX),
        largest: 4_294_967_295.0,
        past: 4_294_967_296.0,
        smallest: 0.0,
        below: -1.0,
        truncated_inside: 4_294_967_295.5,
    });
}

#[kani::proof]
fn f64_whole_numbers_inside_the_i32_range() {
    check_whole::<i32>(&IntegerRange {
        low: i128::from(i32::MIN),
        high: i128::from(i32::MAX),
        largest: 2_147_483_647.0,
        past: 2_147_483_648.0,
        smallest: -2_147_483_648.0,
        below: -2_147_483_649.0,
        truncated_inside: -2_147_483_648.5,
    });
}

#[kani::proof]
fn f64_whole_numbers_inside_the_u64_range() {
    check_whole::<u64>(&IntegerRange {
        low: 0,
        high: i128::from(u64::MAX),
        // 2^64 - 2048: above 2^63 floats are 2048 apart, so none lies between it and 2^64.
        largest: 18_446_744_073_709_549_568.0,
        past: 18_446_744_073_709_551_616.0,
        smallest: 0.0,
        below: -1.0,
        truncated_inside: -0.5,
    });
}

#[kani::proof]
fn f64_whole_numbers_inside_the_i64_range() {
    check_whole::<i64>(&IntegerRange {
        low: i128::from(i64::MIN),
        high: i128::from(i64::MAX),
        // 2^63 - 1024: below 2^63 floats are 1024 apart, and 2^63 itself is past `i64::MAX`.
        largest: 9_223_372_036_854_774_784.0,
        past: 9_223_372_036_854_775_808.0,
        smallest: -9_223_372_036_854_775_808.0,
        // -2^63 - 2048: beyond 2^63 in magnitude floats are 2048 apart.
        below: -9_223_372_036_854_777_856.0,
        truncated_inside: -0.5,
    });
}

/// The smallest magnitude whose closest `F32` is an infinity: halfway between the largest `F32`
/// and 2^128, which rounds to even, the power of two.
const F32_OVERFLOW: f64 = f64::from_bits(0x47EF_FFFF_F000_0000);

/// The largest magnitude whose closest `F32` is zero: 2^-150, halfway between zero and the
/// smallest `F32` subnormal, which rounds to even, zero.
const F32_UNDERFLOW: f64 = f64::from_bits(0x3690_0000_0000_0000);

#[kani::proof]
fn f64_narrows_to_an_f32_inside_its_range() {
    let value: f64 = kani::any();
    kani::cover!(
        value == F32_OVERFLOW,
        "the first magnitude that rounds to an infinity"
    );
    kani::cover!(
        value == f64::from_bits(F32_OVERFLOW.to_bits() - 1),
        "the largest magnitude that rounds to the largest F32"
    );
    kani::cover!(
        value == F32_UNDERFLOW,
        "the largest magnitude that rounds to zero"
    );
    kani::cover!(
        value == f64::from_bits(F32_UNDERFLOW.to_bits() + 1),
        "the smallest magnitude that rounds to the smallest subnormal"
    );
    kani::cover!(value.is_infinite(), "an infinity");
    kani::cover!(value.is_nan(), "NaN");
    let (narrowed, failed) = value.narrowed();
    let magnitude = value.abs();
    let overflows = value.is_finite() && magnitude >= F32_OVERFLOW;
    let underflows = value != 0.0 && magnitude <= F32_UNDERFLOW;
    assert!(failed == (overflows || underflows));
    if !failed {
        if value.is_nan() {
            assert!(narrowed.is_nan());
        } else {
            // The closest value keeps the sign and stays finite and nonzero where the input is.
            assert!(narrowed.is_sign_negative() == value.is_sign_negative());
            assert!(narrowed.is_finite() == value.is_finite());
            assert!((narrowed == 0.0) == (value == 0.0));
        }
    }
}
