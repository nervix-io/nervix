//! Examples of every decimal rule at its edges.
//!
//! Layer: test harness.
//!
//! - **Owns.** Worked examples of the digit bounds, fitting values, canonical text, reading text,
//!   comparison across digits, changing digits, arithmetic and its result digits, rounding, signs
//!   and the unscaled bytes, and the bits no decimal holds that a null lane may.
//! - **Depends on.** The public API of this crate.
//! - **Must not know.** Anything in Nervix.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::cmp::Ordering;

use meticulous::{OptionExt as _, ResultExt as _};

use crate::{
    Addition, BytesRefusal, DecimalDigits, DecimalValue, DecimalWidth, DigitsRefusal, Division,
    FixedPointBounds, FixedPointScale, FixedPointScaleRefusal, FixedPointWriteRefusal,
    Multiplication, ProductRefusal, Remainder, RescaleRefusal, Rounding, RoundingRule, Signs,
    TextRefusal, Unscaled, ValueRefusal, i256,
};

fn digits(precision: u64, scale: u64) -> DecimalDigits {
    DecimalDigits::new(precision, scale).assured("the test digits are within the bounds")
}

fn value(unscaled: i128, precision: u64, scale: u64) -> DecimalValue {
    DecimalValue::from_i128(unscaled, digits(precision, scale))
        .assured("the test value fits its digits")
}

/// Ten to the power `exponent` as a 256-bit integer.
fn ten_to(exponent: u32) -> i256 {
    i256::from_i128(10)
        .checked_pow(exponent)
        .assured("the test powers are at most the 76th")
}

#[test]
fn fixed_point_scales_and_conversions_keep_exact_digits_across_widths() {
    assert_eq!(FixedPointScale::new(0).map(FixedPointScale::scale), Ok(0));
    assert_eq!(FixedPointScale::new(76).map(FixedPointScale::scale), Ok(76));
    assert_eq!(
        FixedPointScale::new(77),
        Err(FixedPointScaleRefusal::Scale { scale: 77 })
    );

    let d6_2 = digits(6, 2);
    let d40_2 = digits(40, 2);
    let s0 = FixedPointScale::new(0).assured("scale 0");
    let s1 = FixedPointScale::new(1).assured("scale 1");
    let s3 = FixedPointScale::new(3).assured("scale 3");
    let i32_bounds = FixedPointBounds::new(i128::from(i32::MIN), i128::from(i32::MAX));
    let cbor_bounds = FixedPointBounds::new(-i128::from(u64::MAX) - 1, i128::from(u64::MAX));

    // Voltage example: 2307 at scale 1 -> 230.70 in DECIMAL<6, 2> -> 2307.
    let volts = DecimalValue::from_fixed_point(2307, s1, d6_2).assured("2307 -> 230.70");
    assert_eq!(volts.to_string(), "230.70");
    assert_eq!(volts.to_fixed_point(s1, i32_bounds), Ok(2307));

    // Zero, negative, scale 0, trailing-zero reduction from scale 3 -> scale 2.
    assert_eq!(
        DecimalValue::from_fixed_point(0, s1, d6_2)
            .assured("zero")
            .to_string(),
        "0.00"
    );
    let neg = DecimalValue::from_fixed_point(-2307, s1, d6_2).assured("-230.70");
    assert_eq!(neg.to_string(), "-230.70");
    assert_eq!(neg.to_fixed_point(s1, i32_bounds), Ok(-2307));
    assert_eq!(
        DecimalValue::from_fixed_point(2307, s0, d6_2)
            .assured("2307.00")
            .to_string(),
        "2307.00"
    );
    let reduced = DecimalValue::from_fixed_point(23070, s3, d6_2).assured("23.07");
    assert_eq!(reduced.to_string(), "23.07");
    assert_eq!(reduced.to_fixed_point(s3, i32_bounds), Ok(23070));

    // Lossy read and lossy write are refused without rounding.
    assert_eq!(
        DecimalValue::from_fixed_point(23075, s3, d6_2),
        Err(RescaleRefusal::LostDigit { scale: 2 })
    );
    let quarter = value(23075, 6, 2);
    assert_eq!(
        quarter.to_fixed_point(s1, i32_bounds),
        Err(FixedPointWriteRefusal::LostDigit { scale: 1 })
    );

    // 256-bit decimal round trip and out-of-range emission.
    let wide = DecimalValue::from_fixed_point(-i128::from(u64::MAX) - 1, s1, d40_2)
        .assured("CBOR minimum integer fits DECIMAL<40, 2>");
    assert_eq!(
        wide.to_fixed_point(s1, cbor_bounds),
        Ok(-i128::from(u64::MAX) - 1)
    );
    assert_eq!(
        wide.to_fixed_point(s1, i32_bounds),
        Err(FixedPointWriteRefusal::OutOfRange)
    );
    let huge = DecimalValue::new(ten_to(39), d40_2).assured("10^39 fits DECIMAL<40, 2>");
    assert_eq!(
        huge.to_fixed_point(s1, cbor_bounds),
        Err(FixedPointWriteRefusal::OutOfRange)
    );
}

#[test]
fn the_written_out_powers_of_ten_are_the_powers_an_arbitrary_precision_integer_computes() {
    for (exponent, power) in crate::powers_of_ten::POWERS_OF_TEN.iter().enumerate() {
        let exponent = u32::try_from(exponent).assured("the table holds 77 powers");
        let expected =
            crate::big_to_i256(&bigdecimal::num_bigint::BigInt::from(10_u8).pow(exponent))
                .assured("ten to the 76th fits 256 bits");
        assert_eq!(*power, expected, "ten to the {exponent}");
    }
}

#[test]
fn digits_hold_one_to_76_and_a_scale_up_to_the_precision() {
    for (precision, scale) in [
        (1, 0),
        (1, 1),
        (10, 2),
        (38, 38),
        (39, 0),
        (76, 0),
        (76, 76),
    ] {
        let named = digits(precision, scale);
        assert_eq!(
            (u64::from(named.precision()), u64::from(named.scale())),
            (precision, scale)
        );
    }
    for precision in [0, 77, 255, 256, u64::MAX] {
        assert_eq!(
            DecimalDigits::new(precision, 0),
            Err(DigitsRefusal::Precision { precision })
        );
    }
    for (precision, scale) in [(10, 11), (1, 2), (76, 77), (5, u64::MAX)] {
        assert_eq!(
            DecimalDigits::new(precision, scale),
            Err(DigitsRefusal::Scale {
                precision: u8::try_from(precision).assured("the test precisions fit a byte"),
                scale
            })
        );
    }
    assert_eq!(
        DigitsRefusal::Precision { precision: 77 }.to_string(),
        "precision 77 is outside 1 to 76, the digits a decimal holds"
    );
    assert_eq!(
        DigitsRefusal::Scale {
            precision: 10,
            scale: 11
        }
        .to_string(),
        "scale 11 is above precision 10: no more digits come after the point than the decimal \
         holds in total"
    );
}

#[test]
fn up_to_38_digits_are_stored_in_128_bits_and_more_in_256() {
    assert_eq!(digits(1, 0).width(), DecimalWidth::Bits128);
    assert_eq!(digits(38, 10).width(), DecimalWidth::Bits128);
    assert_eq!(digits(39, 0).width(), DecimalWidth::Bits256);
    assert_eq!(digits(76, 76).width(), DecimalWidth::Bits256);
    assert_eq!(DecimalWidth::Bits128.bytes(), 16);
    assert_eq!(DecimalWidth::Bits256.bytes(), 32);
}

#[test]
fn a_value_fits_exactly_as_many_digits_as_it_declares() {
    let two = digits(2, 0);
    for unscaled in [99, -99, 0, 1, -1] {
        assert!(DecimalValue::from_i128(unscaled, two).is_ok(), "{unscaled}");
    }
    for unscaled in [100, -100, i128::MAX, i128::MIN] {
        assert_eq!(
            DecimalValue::from_i128(unscaled, two),
            Err(ValueRefusal::TooManyDigits { precision: 2 }),
            "{unscaled}"
        );
    }
    let widest = digits(76, 0);
    let largest = ten_to(76)
        .checked_sub(i256::ONE)
        .assured("the largest 76-digit value");
    assert!(DecimalValue::new(largest, widest).is_ok());
    assert!(DecimalValue::new(largest.wrapping_neg(), widest).is_ok());
    assert!(DecimalValue::new(ten_to(76), widest).is_err());
    assert!(DecimalValue::new(i256::MAX, widest).is_err());
    assert!(DecimalValue::new(i256::MIN, widest).is_err());
}

#[test]
fn canonical_text_writes_every_digit_after_the_point_and_no_negative_zero() {
    for (written, text) in [
        (value(1990, 10, 2), "19.90"),
        (value(-5, 10, 2), "-0.05"),
        (value(0, 10, 2), "0.00"),
        (value(1999, 4, 2), "19.99"),
        (value(1990, 10, 0), "1990"),
        (value(-1, 1, 1), "-0.1"),
        (value(7, 1, 0), "7"),
        (value(1, 5, 5), "0.00001"),
        (value(-12_345, 5, 5), "-0.12345"),
    ] {
        assert_eq!(written.to_string(), text);
    }
    let largest = DecimalValue::new(
        ten_to(76)
            .checked_sub(i256::ONE)
            .assured("the largest 76-digit value"),
        digits(76, 2),
    )
    .assured("it fits 76 digits");
    assert_eq!(largest.to_string(), format!("{}.99", "9".repeat(74)));
    assert_eq!(largest.to_string().len(), 77);
}

#[test]
fn text_is_read_exactly() {
    let price = digits(10, 2);
    for (text, unscaled) in [
        ("19.99", 1999),
        ("19.9", 1990),
        ("19.900", 1990),
        ("19", 1900),
        ("-0.05", -5),
        ("0", 0),
        ("-0", 0),
        ("0.000", 0),
        ("+5", 500),
        ("1.5e3", 150_000),
        ("1500e-3", 150),
        ("99999999.99", 9_999_999_999),
    ] {
        assert_eq!(
            DecimalValue::read(text, price),
            Ok(value(unscaled, 10, 2)),
            "{text}"
        );
    }
    assert_eq!(
        DecimalValue::read("-0", price)
            .assured("negative zero reads as zero")
            .to_string(),
        "0.00"
    );
    for text in ["19.999", "0.001", "1e-3", "1e-999999999", "-0.005"] {
        assert_eq!(
            DecimalValue::read(text, price),
            Err(TextRefusal::LostDigit { scale: 2 }),
            "{text}"
        );
    }
    for text in [
        "100000000",
        "100000000.00",
        "1e8",
        "1e999999999",
        "-123456789",
    ] {
        assert_eq!(
            DecimalValue::read(text, price),
            Err(TextRefusal::TooManyDigits { precision: 10 }),
            "{text}"
        );
    }
    for text in [
        "", "abc", "1.2.3", "1e", "--1", "1 2", " 1", "1,5", "NaN", "inf",
    ] {
        assert_eq!(
            DecimalValue::read(text, price),
            Err(TextRefusal::Unreadable),
            "{text:?}"
        );
    }
}

#[test]
fn a_sign_right_after_the_point_makes_text_no_number() {
    let price = digits(10, 2);
    let read = |text| (text, DecimalValue::read(text, price));
    let refused = |text| (text, Err(TextRefusal::Unreadable));
    // Compared as one table, so a failure shows every text that is read as a number.
    let misplaced = [".-5", ".+5", ".-0e3", ".-5e1", ".+55", "1.-5", "-.-5"];
    assert_eq!(misplaced.map(read), misplaced.map(refused));
    // A sign before a leading point is the number's own, and one in the exponent is the exponent's.
    assert_eq!(
        [".5", "-.5", "+.5", ".5e-1"].map(read),
        [
            (".5", Ok(value(50, 10, 2))),
            ("-.5", Ok(value(-50, 10, 2))),
            ("+.5", Ok(value(50, 10, 2))),
            (".5e-1", Ok(value(5, 10, 2))),
        ]
    );
}

#[test]
fn values_of_any_digits_compare_by_their_numbers() {
    assert_eq!(
        value(1990, 10, 2).compare(&value(199_000, 40, 4)),
        Ordering::Equal
    );
    assert_eq!(
        value(150, 3, 2).compare(&value(149, 10, 2)),
        Ordering::Greater
    );
    assert_eq!(
        value(-150, 3, 2).compare(&value(-15, 5, 1)),
        Ordering::Equal
    );
    assert_eq!(value(-151, 3, 2).compare(&value(-15, 5, 1)), Ordering::Less);
    assert_eq!(
        value(1, 1, 0).compare(&value(99_999, 5, 5)),
        Ordering::Greater
    );
    assert_eq!(value(0, 1, 0).compare(&value(0, 76, 76)), Ordering::Equal);
    // Moving the whole number to 76 digits after the point overflows 256 bits, and its sign
    // decides.
    let huge = DecimalValue::new(ten_to(75), digits(76, 0)).assured("it fits 76 digits");
    let half = DecimalValue::new(
        ten_to(75)
            .checked_mul(i256::from_i128(5))
            .assured("5e75 fits 256 bits"),
        digits(76, 76),
    )
    .assured("it fits 76 digits");
    assert_eq!(huge.compare(&half), Ordering::Greater);
    assert_eq!(half.compare(&huge), Ordering::Less);
    let negative =
        DecimalValue::new(ten_to(75).wrapping_neg(), digits(76, 0)).assured("it fits 76 digits");
    assert_eq!(negative.compare(&half), Ordering::Less);
    assert_eq!(half.compare(&negative), Ordering::Greater);
}

#[test]
fn a_value_moves_to_other_digits_only_exactly() {
    let price = value(1990, 10, 2);
    assert_eq!(price.rescale(digits(12, 4)), Ok(value(199_000, 12, 4)));
    assert_eq!(value(199_000, 12, 4).rescale(digits(10, 2)), Ok(price));
    assert_eq!(
        value(199_000, 12, 4).rescale(digits(4, 1)),
        Ok(value(199, 4, 1))
    );
    assert_eq!(
        value(199_001, 12, 4).rescale(digits(10, 2)),
        Err(RescaleRefusal::LostDigit { scale: 2 })
    );
    assert_eq!(
        price.rescale(digits(4, 3)),
        Err(RescaleRefusal::TooManyDigits { precision: 4 })
    );
    let widest = DecimalValue::new(
        ten_to(76)
            .checked_sub(i256::ONE)
            .assured("the largest 76-digit value"),
        digits(76, 0),
    )
    .assured("it fits 76 digits");
    assert_eq!(
        widest.rescale(digits(76, 1)),
        Err(RescaleRefusal::TooManyDigits { precision: 76 })
    );
}

#[test]
fn unscaled_bytes_take_the_width_of_their_digits() {
    let narrow = value(-1990, 10, 2);
    let bytes = narrow.to_le_bytes();
    assert_eq!(bytes.as_slice().len(), 16);
    assert_eq!(bytes.as_slice(), (-1990_i128).to_le_bytes());
    assert_eq!(
        DecimalValue::from_le_bytes(bytes.as_slice(), digits(10, 2)),
        Ok(narrow)
    );
    let wide = value(1990, 40, 2);
    assert_eq!(wide.to_le_bytes().as_slice().len(), 32);
    assert_eq!(
        DecimalValue::from_le_bytes(wide.to_le_bytes().as_slice(), digits(40, 2)),
        Ok(wide)
    );
    assert_eq!(
        DecimalValue::from_le_bytes(bytes.as_slice(), digits(40, 2)),
        Err(BytesRefusal::Width {
            expected: 32,
            found: 16
        })
    );
    assert_eq!(
        DecimalValue::from_le_bytes(&[], digits(10, 2)),
        Err(BytesRefusal::Width {
            expected: 16,
            found: 0
        })
    );
    assert_eq!(
        DecimalValue::from_le_bytes(&i128::MAX.to_le_bytes(), digits(10, 2)),
        Err(BytesRefusal::TooManyDigits { precision: 10 })
    );
}

#[test]
fn a_coefficient_reads_exactly_even_with_a_scale_outside_i64() {
    use bigdecimal::num_bigint::BigInt;

    let target = digits(5, 2);
    for (coefficient, scale, expected) in [
        (-12_300, 4, Ok(value(-123, 5, 2))),
        (12, 1, Ok(value(120, 5, 2))),
        (12_301, 4, Err(RescaleRefusal::LostDigit { scale: 2 })),
        (
            100_000,
            2,
            Err(RescaleRefusal::TooManyDigits { precision: 5 }),
        ),
        (1, i128::MAX, Err(RescaleRefusal::LostDigit { scale: 2 })),
        (
            1,
            i128::MIN,
            Err(RescaleRefusal::TooManyDigits { precision: 5 }),
        ),
        (0, i128::MAX, Ok(DecimalValue::zero(target))),
        (0, i128::MIN, Ok(DecimalValue::zero(target))),
    ] {
        assert_eq!(
            DecimalValue::from_coefficient(BigInt::from(coefficient), scale, target),
            expected,
            "coefficient {coefficient}, scale {scale}"
        );
    }
}

#[test]
fn a_result_has_the_digits_its_rule_gives_up_to_the_limit_of_its_operands() {
    for (left, right, sum) in [
        (digits(10, 2), digits(10, 2), digits(11, 2)),
        (digits(10, 2), digits(5, 4), digits(13, 4)),
        (digits(38, 2), digits(38, 4), digits(38, 4)),
        (digits(38, 2), digits(39, 2), digits(40, 2)),
        (digits(76, 0), digits(76, 76), digits(76, 76)),
    ] {
        assert_eq!(DecimalDigits::of_sum(left, right), sum);
        assert_eq!(DecimalDigits::of_sum(right, left), sum);
    }
    for (left, right, product) in [
        (digits(10, 2), digits(5, 4), Ok(digits(16, 6))),
        (digits(38, 18), digits(38, 20), Ok(digits(38, 38))),
        (digits(38, 20), digits(39, 20), Ok(digits(76, 40))),
        (
            digits(38, 20),
            digits(38, 20),
            Err(ProductRefusal::TooManyDigitsAfterPoint {
                scale: 40,
                limit: 38,
            }),
        ),
        (
            digits(76, 76),
            digits(40, 38),
            Err(ProductRefusal::TooManyDigitsAfterPoint {
                scale: 114,
                limit: 76,
            }),
        ),
    ] {
        assert_eq!(DecimalDigits::of_product(left, right), product);
        assert_eq!(DecimalDigits::of_product(right, left), product);
    }
    for (dividend, divisor, quotient) in [
        (digits(10, 2), digits(10, 2), digits(16, 6)),
        (digits(38, 36), digits(10, 0), digits(38, 38)),
        (digits(76, 74), digits(10, 0), digits(76, 76)),
        // A narrow dividend over a divisor of 256 bits still gives a quotient 128 bits hold.
        (digits(10, 2), digits(40, 0), digits(14, 6)),
    ] {
        assert_eq!(DecimalDigits::of_quotient(dividend, divisor), quotient);
    }
    for (dividend, divisor, remainder) in [
        (digits(10, 2), digits(5, 4), digits(5, 4)),
        (digits(40, 2), digits(10, 2), digits(10, 2)),
        (digits(76, 0), digits(76, 76), digits(76, 76)),
    ] {
        assert_eq!(DecimalDigits::of_remainder(dividend, divisor), remainder);
    }
    assert_eq!(
        ProductRefusal::TooManyDigitsAfterPoint {
            scale: 40,
            limit: 38
        }
        .to_string(),
        "the product has 40 digits after the point, and a result of these operands holds at most \
         38"
    );
}

#[test]
fn a_price_times_a_tax_rate_is_exact_and_a_quotient_is_cut() {
    let (price, rate) = (digits(10, 2), digits(5, 4));
    let product = Multiplication::new(price, rate).assured("the product has six digits");
    assert_eq!(product.product(1999_i128, 825), Some(1_649_175));
    assert_eq!(product.product(-1999_i128, 825), Some(-1_649_175));

    let quotient = Division::new(price, price);
    assert_eq!(quotient.quotient(200_i128, 300), Some(666_666));
    assert_eq!(quotient.quotient(-200_i128, 300), Some(-666_666));
    assert_eq!(quotient.quotient(200_i128, 0), None);

    let sum = Addition::new(price, rate);
    assert_eq!(sum.sum(1999_i128, 825), Some(200_725));
    assert_eq!(sum.difference(1999_i128, 825), Some(199_075));
    assert_eq!(
        Addition::new(rate, price).difference(825_i128, 1999),
        Some(-199_075)
    );

    let remainder = Remainder::new(price, price);
    for (dividend, divisor, expected) in [
        (750_i128, 200, Some(150)),
        (-750, 200, Some(-150)),
        (750, -200, Some(150)),
        (-750, -200, Some(-150)),
        (750, 0, None),
    ] {
        assert_eq!(remainder.remainder(dividend, divisor), expected);
    }
}

#[test]
fn a_result_is_absent_exactly_when_it_has_one_digit_too_many() {
    let narrow = digits(38, 0);
    let most = i128::greatest(38);
    let sum = Addition::new(narrow, narrow);
    assert_eq!(sum.sum(most, 0), Some(most));
    assert_eq!(sum.sum(most, 1), None);
    assert_eq!(sum.sum(most, most), None);
    assert_eq!(sum.difference(-most, 0), Some(-most));
    assert_eq!(sum.difference(-most, 1), None);

    let widest = digits(76, 0);
    let most = i256::greatest(76);
    let sum = Addition::new(widest, widest);
    assert_eq!(sum.sum(most, i256::ZERO), Some(most));
    assert_eq!(sum.sum(most, i256::ONE), None);
    assert_eq!(sum.sum(most, most), None);
    let product = Multiplication::new(widest, widest).assured("the product has no digits after it");
    assert_eq!(product.product(most, i256::ONE), Some(most));
    assert_eq!(product.product(most, i256::from_i128(2)), None);
    assert_eq!(product.product(most, most), None);
}

#[test]
fn a_step_beyond_the_integer_is_repeated_in_the_next_wider_one() {
    // 1.8e34 at four digits after the point is 1.8e38, which 128 bits do not hold, and the other
    // value brings the sum back to 38 digits.
    let (coarse, fine) = (digits(38, 2), digits(38, 4));
    let sum = Addition::new(coarse, fine);
    let large = 18 * 10_i128.pow(35);
    let back = -9 * 10_i128.pow(37);
    assert_eq!(sum.sum(large, back), Some(9 * 10_i128.pow(37)));
    assert_eq!(sum.sum(large, 0), None);

    let whole = digits(38, 0);
    let quotient = Division::new(whole, fine);
    assert_eq!(
        quotient.quotient(10_i128.pow(33), 10_000),
        Some(10_i128.pow(37))
    );
    assert_eq!(quotient.quotient(10_i128.pow(37), 10_000), None);
    assert_eq!(quotient.quotient(i128::greatest(38), 1), None);

    let remainder = Remainder::new(whole, fine);
    assert_eq!(
        remainder.remainder(10_i128.pow(37) + 7, 30_000),
        Some(20_000)
    );

    // The same steps past 256 bits: a dividend of 76 digits moved by 42, and a remainder whose
    // dividend moves by 76.
    let (dividend, divisor) = (digits(76, 38), digits(76, 38));
    let quotient = Division::new(dividend, divisor);
    let most = i256::greatest(76);
    assert_eq!(
        quotient.quotient(most, most),
        i256::from_i128(10).checked_pow(42)
    );
    assert_eq!(quotient.quotient(most, i256::ONE), None);
    let remainder = Remainder::new(digits(76, 0), digits(76, 76));
    assert_eq!(
        remainder.remainder(most, i256::from_i128(7)),
        Some(i256::from_i128(5))
    );
}

#[test]
fn each_rule_picks_its_own_multiple_for_a_value_between_two() {
    let digits = digits(10, 3);
    let by_every_rule = |value: i128, kept: i16| {
        let rounding = Rounding::new(digits, kept);
        [
            RoundingRule::Up,
            RoundingRule::Down,
            RoundingRule::TowardZero,
            RoundingRule::HalfAwayFromZero,
            RoundingRule::HalfToEven,
        ]
        .map(|rule| {
            let wide = rounding_in_256_bits(digits, kept, value, rule);
            let narrow = rounding.round(value, rule);
            assert_eq!(wide, narrow, "{value} to {kept} digits, {rule:?}");
            narrow.assured("every value here rounds within ten digits")
        })
    };
    // 2.345 and 2.335 lie halfway between two hundredths, and 2.3451 would not.
    assert_eq!(by_every_rule(2345, 2), [2350, 2340, 2340, 2350, 2340]);
    assert_eq!(by_every_rule(2335, 2), [2340, 2330, 2330, 2340, 2340]);
    assert_eq!(by_every_rule(-2345, 2), [-2340, -2350, -2340, -2350, -2340]);
    assert_eq!(by_every_rule(-2335, 2), [-2330, -2340, -2330, -2340, -2340]);
    assert_eq!(by_every_rule(2346, 2), [2350, 2340, 2340, 2350, 2350]);
    assert_eq!(by_every_rule(2344, 2), [2350, 2340, 2340, 2340, 2340]);
    assert_eq!(by_every_rule(2340, 2), [2340; 5]);
    assert_eq!(by_every_rule(2500, 0), [3000, 2000, 2000, 3000, 2000]);
    assert_eq!(by_every_rule(3500, 0), [4000, 3000, 3000, 4000, 4000]);
    // Tens, hundreds, and a power of ten beyond every value.
    assert_eq!(
        by_every_rule(25_000, -1),
        [30_000, 20_000, 20_000, 30_000, 20_000]
    );
    assert_eq!(by_every_rule(2345, 3), [2345; 5]);
    assert_eq!(by_every_rule(2345, i16::MAX), [2345; 5]);
    let rounding = Rounding::new(digits, i16::MIN);
    assert_eq!(rounding.round(2345_i128, RoundingRule::HalfToEven), Some(0));
    assert_eq!(rounding.round(2345_i128, RoundingRule::Down), Some(0));
    assert_eq!(rounding.round(2345_i128, RoundingRule::Up), None);
    assert_eq!(rounding.round(-2345_i128, RoundingRule::Down), None);
}

fn rounding_in_256_bits(
    digits: DecimalDigits,
    kept: i16,
    value: i128,
    rule: RoundingRule,
) -> Option<i128> {
    Rounding::new(digits, kept)
        .round(i256::from_i128(value), rule)?
        .to_i128()
}

#[test]
fn a_rounded_value_with_one_digit_more_than_it_is_declared_with_is_absent() {
    let digits = digits(5, 2);
    let to_units = Rounding::new(digits, 0);
    assert_eq!(to_units.round(99_999_i128, RoundingRule::Up), None);
    assert_eq!(to_units.round(-99_999_i128, RoundingRule::Down), None);
    assert_eq!(
        to_units.round(99_950_i128, RoundingRule::HalfAwayFromZero),
        None
    );
    assert_eq!(to_units.round(99_950_i128, RoundingRule::HalfToEven), None);
    assert_eq!(
        to_units.round(99_850_i128, RoundingRule::HalfToEven),
        Some(99_800)
    );
    assert_eq!(
        to_units.round(99_999_i128, RoundingRule::TowardZero),
        Some(99_900)
    );
    // Half of the largest power of ten 256 bits hold still rounds away.
    let widest = crate::DecimalDigits::new(76, 76).assured("76 digits after the point");
    let half = i256::from_i128(5)
        .checked_mul(ten_to(75))
        .assured("5e75 fits 256 bits");
    let rounding = Rounding::new(widest, 0);
    assert_eq!(rounding.round(half, RoundingRule::HalfAwayFromZero), None);
    assert_eq!(
        rounding.round(half, RoundingRule::HalfToEven),
        Some(i256::ZERO)
    );
}

#[test]
fn a_value_moves_to_fewer_digits_by_the_rule_it_is_given() {
    let amount = value(99_999, 5, 2);
    // The rounded number has a digit more before the point, and fits where the target holds it.
    assert_eq!(
        amount.rescale_rounded(digits(4, 0), RoundingRule::HalfAwayFromZero),
        Ok(value(1000, 4, 0))
    );
    assert_eq!(
        amount.rescale_rounded(digits(3, 0), RoundingRule::HalfAwayFromZero),
        Err(ValueRefusal::TooManyDigits { precision: 3 })
    );
    assert_eq!(
        amount.rescale_rounded(digits(3, 0), RoundingRule::Down),
        Ok(value(999, 3, 0))
    );
    assert_eq!(
        amount.rescale_rounded(digits(40, 4), RoundingRule::HalfToEven),
        Ok(value(9_999_900, 40, 4))
    );
    assert_eq!(
        amount.rescale_rounded(digits(5, 4), RoundingRule::HalfToEven),
        Err(ValueRefusal::TooManyDigits { precision: 5 })
    );
    let smallest = value(-5, 3, 3);
    assert_eq!(
        smallest.rescale_rounded(digits(2, 2), RoundingRule::HalfToEven),
        Ok(value(0, 2, 2))
    );
    assert_eq!(
        smallest.rescale_rounded(digits(2, 2), RoundingRule::HalfAwayFromZero),
        Ok(value(-1, 2, 2))
    );
}

#[test]
fn a_sign_is_one_in_the_digits_of_its_value() {
    let price = Signs::new(digits(10, 2));
    assert_eq!(
        [1999_i128, 0, -5].map(|value| price.sign(value)),
        [Some(100), Some(0), Some(-100)]
    );
    // With every digit after the point one does not fit, and zero does.
    let fraction = Signs::new(digits(76, 76));
    assert_eq!(
        [i256::ONE, i256::ZERO, i256::MINUS_ONE].map(|value| fraction.sign(value)),
        [None, Some(i256::ZERO), None]
    );
}

/// Calculates every operation over `bits`, whose results mean nothing unless a decimal holds them.
fn calculate_over<N: Unscaled>(bits: [N; 4], widest: DecimalDigits, finest: DecimalDigits) {
    for (left, right) in [(widest, finest), (finest, widest), (widest, widest)] {
        let addition = Addition::new(left, right);
        let division = Division::new(left, right);
        let remainder = Remainder::new(left, right);
        let multiplication = Multiplication::new(widest, widest)
            .assured("the widest digits have none after the point");
        for left in bits {
            for right in bits {
                let results = [
                    addition.sum(left, right),
                    addition.difference(left, right),
                    multiplication.product(left, right),
                    division.quotient(left, right),
                ];
                for result in results.into_iter().flatten() {
                    assert!(result.is_within(N::greatest(76)), "{left:?} and {right:?}");
                }
                if right == N::ZERO {
                    assert_eq!(division.quotient(left, right), None);
                    assert_eq!(remainder.remainder(left, right), None);
                } else {
                    let _ = remainder.remainder(left, right);
                }
            }
        }
    }
    for value in bits {
        for kept in [i16::MIN, -40, -1, 0, 1, 40, i16::MAX] {
            for rule in [
                RoundingRule::Up,
                RoundingRule::Down,
                RoundingRule::TowardZero,
                RoundingRule::HalfAwayFromZero,
                RoundingRule::HalfToEven,
            ] {
                let _ = Rounding::new(finest, kept).round(value, rule);
            }
        }
        let _ = Signs::new(widest).sign(value);
        let _ = (value.negated(), value.magnitude());
    }
}

#[test]
fn the_bits_of_a_null_lane_end_in_an_answer() {
    calculate_over([i128::MIN, i128::MAX, -1, 0], digits(38, 0), digits(38, 38));
    calculate_over(
        [i256::MIN, i256::MAX, i256::MINUS_ONE, i256::ZERO],
        digits(76, 0),
        digits(76, 76),
    );
}
