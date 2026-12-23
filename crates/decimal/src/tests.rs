//! Examples of every decimal rule at its edges.
//!
//! Layer: test harness.
//!
//! - **Owns.** Worked examples of the digit bounds, fitting values, canonical text, reading text,
//!   comparison across digits, changing digits and the unscaled bytes.
//! - **Depends on.** The public API of this crate.
//! - **Must not know.** Anything in Nervix.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::cmp::Ordering;

use meticulous::{OptionExt as _, ResultExt as _};

use crate::{
    BytesRefusal, DecimalDigits, DecimalValue, DecimalWidth, DigitsRefusal, RescaleRefusal,
    TextRefusal, ValueRefusal, i256,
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
