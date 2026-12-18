//! Generated properties of every decimal conversion, each compared with an independent
//! big-integer reference.
//!
//! Layer: test harness.
//!
//! - **Owns.** The references the decimal rules are held to: the canonical text built digit by digit
//!   from a big integer, a separate reading of the decimal grammar bigdecimal reads into a big
//!   integer and a power of ten, and big-integer comparison and rescaling; and the values and texts
//!   drawn near the edges of every precision and scale, so that each reading meets text it reads as
//!   often as text it refuses.
//! - **Depends on.** The public API of this crate and big integers.
//! - **Must not know.** Anything in Nervix.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::cmp::Ordering;

use bigdecimal::{
    num_bigint::{BigInt, Sign},
    num_traits::{Signed as _, Zero as _},
};
use bolero::TypeGenerator;
use meticulous::{OptionExt as _, ResultExt as _};

use crate::{
    BytesRefusal, DecimalDigits, DecimalValue, RescaleRefusal, TextRefusal, compare_unscaled,
    compare_unscaled_i128, i256,
};

/// Digits drawn from any byte pair: a precision of 1 to 76 and a scale of 0 to it.
#[derive(Debug, Clone, Copy, Default, TypeGenerator)]
struct DigitsCase {
    precision: u8,
    scale: u8,
}

impl DigitsCase {
    fn digits(self) -> DecimalDigits {
        let precision = self.precision % DecimalDigits::MAX_PRECISION + 1;
        let scale = self.scale % (precision + 1);
        DecimalDigits::new(u64::from(precision), u64::from(scale))
            .assured("the drawn precision and scale are within the bounds")
    }
}

/// A value drawn near the edges of its digits: the largest and smallest it holds, zero, one unit
/// either side of zero, a power of ten, and any 256 bits brought into range.
#[derive(Debug, Clone, Copy, Default, TypeGenerator)]
struct ValueCase {
    digits: DigitsCase,
    shape: u8,
    low: u128,
    high: u128,
}

impl ValueCase {
    fn value(self) -> DecimalValue {
        let digits = self.digits.digits();
        let bound = ten_to(u32::from(digits.precision()));
        let largest = bound
            .checked_sub(i256::ONE)
            .assured("ten to a power is positive");
        let unscaled = match self.shape % 7 {
            0 => largest,
            1 => largest.wrapping_neg(),
            2 => i256::ZERO,
            3 => i256::ONE,
            4 => i256::MINUS_ONE,
            5 => ten_to(u32::from(self.low.to_le_bytes()[0]) % u32::from(digits.precision())),
            _ => i256::from_parts(self.low, i128::from_le_bytes(self.high.to_le_bytes()))
                .checked_rem(bound)
                .assured("a remainder by a positive power of ten never overflows"),
        };
        DecimalValue::new(unscaled, digits)
            .verified("every drawn unscaled value is below ten to the precision")
    }
}

/// Ten to the power `exponent`, at most the 76th.
fn ten_to(exponent: u32) -> i256 {
    i256::from_i128(10)
        .checked_pow(exponent)
        .assured("the powers drawn are at most the 76th")
}

fn big(value: i256) -> BigInt {
    BigInt::from_signed_bytes_le(&value.to_le_bytes())
}

fn big_ten_to(exponent: u64) -> BigInt {
    let exponent = u32::try_from(exponent).assured("the references raise ten to small powers");
    BigInt::from(10_u8).pow(exponent)
}

/// The canonical text the reference writes: the digits of the magnitude, padded with zeros so
/// that one stands before the point, the point before the last `scale` of them, and a `-` before a
/// value below zero.
fn reference_text(unscaled: &BigInt, scale: u8) -> String {
    let magnitude = unscaled.abs().to_string();
    let scale = usize::from(scale);
    let mut text = String::new();
    if unscaled.sign() == Sign::Minus {
        text.push('-');
    }
    if scale == 0 {
        text.push_str(&magnitude);
        return text;
    }
    let padded = format!("{magnitude:0>width$}", width = scale + 1);
    let point = padded.len() - scale;
    text.push_str(&padded[..point]);
    text.push('.');
    text.push_str(&padded[point..]);
    text
}

#[test]
fn bolero_canonical_text_reads_back_as_the_value_it_was_written_from() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(64)
        .with_type::<ValueCase>()
        .for_each(|case| {
            let value = case.value();
            let text = value.to_string();
            assert_eq!(
                text,
                reference_text(&big(value.unscaled()), value.digits().scale()),
                "{case:?}"
            );
            assert_eq!(
                DecimalValue::read(&text, value.digits()),
                Ok(value),
                "{text} reads back as its value"
            );
        });
}

/// A number the reference reads from text: `whole` units of ten to the power minus `scale`.
#[derive(Debug, Clone, PartialEq)]
struct ReferenceNumber {
    whole: BigInt,
    scale: i64,
}

/// A separate reading of the grammar bigdecimal reads: one optional sign, then digits with at most
/// one point, and an optional exponent of an `e` or `E`, an optional sign and digits. The digits
/// around the point together are not empty, start with no underscore, and hold digits and
/// underscores, which count for nothing; a point may end them.
fn reference_read(text: &str) -> Option<ReferenceNumber> {
    let (base, exponent) = match text.find(['e', 'E']) {
        None => (text, 0_i128),
        Some(at) => {
            let written = &text[at + 1..];
            (&text[..at], written.parse::<i128>().ok()?)
        }
    };
    let (sign, unsigned) = match base.as_bytes().first() {
        Some(b'-') => (Sign::Minus, &base[1..]),
        Some(b'+') => (Sign::Plus, &base[1..]),
        _ => (Sign::Plus, base),
    };
    let (lead, trail) = match unsigned.find('.') {
        None => (unsigned, ""),
        Some(at) => (&unsigned[..at], &unsigned[at + 1..]),
    };
    let written = format!("{lead}{trail}");
    let digit_or_separator = |byte: u8| byte.is_ascii_digit() || byte == b'_';
    if written.is_empty() || written.starts_with('_') || !written.bytes().all(digit_or_separator) {
        return None;
    }
    let digits: String = written.chars().filter(|written| *written != '_').collect();
    let magnitude = BigInt::parse_bytes(digits.as_bytes(), 10)?;
    let whole = if sign == Sign::Minus {
        -magnitude
    } else {
        magnitude
    };
    let fraction_digits = trail.chars().filter(|written| *written != '_').count();
    let fraction = i128::try_from(fraction_digits).ok()?;
    let scale = i64::try_from(fraction.checked_sub(exponent)?).ok()?;
    Some(ReferenceNumber { whole, scale })
}

/// What the reference finds when it moves `number` to `digits`: whether a digit after the point
/// is lost, whether more digits stand before the point than `digits` holds there, and, when
/// neither, the unscaled value. The reference never builds a number much larger than its text.
#[derive(Debug)]
struct ReferenceScaled {
    lost_digit: bool,
    too_many_digits: bool,
    unscaled: Option<BigInt>,
}

fn reference_scaled(number: &ReferenceNumber, digits: DecimalDigits) -> ReferenceScaled {
    if number.whole.is_zero() {
        return ReferenceScaled {
            lost_digit: false,
            too_many_digits: false,
            unscaled: Some(BigInt::zero()),
        };
    }
    let written_digits = i128::try_from(number.whole.abs().to_string().len())
        .assured("a text's digit count fits 128 bits");
    let scale = i128::from(number.scale);
    let target = i128::from(digits.scale());
    let too_many_digits = written_digits - scale > i128::from(digits.precision()) - target;
    let dropped = scale - target;
    let lost_digit = dropped > 0
        && (dropped >= written_digits
            || !(&number.whole
                % big_ten_to(
                    u64::try_from(dropped).assured("a positive count of dropped digits"),
                ))
            .is_zero());
    let unscaled = if lost_digit || too_many_digits {
        None
    } else if dropped > 0 {
        Some(&number.whole / big_ten_to(u64::try_from(dropped).assured("a positive count")))
    } else {
        let added = u64::try_from(-dropped).assured("the target scale is at least the written one");
        Some(&number.whole * big_ten_to(added))
    };
    ReferenceScaled {
        lost_digit,
        too_many_digits,
        unscaled,
    }
}

/// The pieces malformed and well-formed decimal text is written from.
const TEXT_PIECES: [&str; 24] = [
    "0",
    "1",
    "5",
    "9",
    "19",
    "99",
    "007",
    "123456789012345678901234567890",
    ".",
    ".",
    "-",
    "+",
    "e",
    "E",
    "e-",
    "e+",
    "e3",
    "e-3",
    "e40",
    "e-80",
    "e999999999",
    "x",
    " ",
    "1_0",
];

/// Text drawn from [`TEXT_PIECES`]: usually a sign, digits, a point and digits and an exponent in
/// that order, so most texts are numbers, and sometimes any pieces in any order.
#[derive(Debug, Clone, Default, TypeGenerator)]
struct TextCase {
    digits: DigitsCase,
    ordered: bool,
    pieces: Vec<u8>,
}

impl TextCase {
    fn text(&self) -> String {
        let piece = |byte: &u8| TEXT_PIECES[usize::from(*byte) % TEXT_PIECES.len()];
        if !self.ordered {
            return self.pieces.iter().take(12).map(piece).collect();
        }
        let mut text = String::new();
        let mut pieces = self.pieces.iter();
        if let Some(sign) = pieces.next() {
            match sign % 4 {
                0 => text.push('-'),
                1 => text.push('+'),
                _ => {}
            }
        }
        for byte in pieces.by_ref().take(3) {
            text.push_str(["0", "1", "5", "9", "19", "007"][usize::from(*byte) % 6]);
        }
        if let Some(point) = pieces.next()
            && point % 2 == 0
        {
            text.push('.');
            for byte in pieces.by_ref().take(3) {
                text.push_str(["0", "00", "5", "9", "25", "000001"][usize::from(*byte) % 6]);
            }
        }
        if let Some(exponent) = pieces.next() {
            match exponent % 6 {
                0 => text.push_str("e3"),
                1 => text.push_str("E-2"),
                2 => text.push_str("e-80"),
                3 => text.push_str("e999999999"),
                _ => {}
            }
        }
        text
    }
}

#[test]
fn bolero_decimal_text_is_read_exactly_or_refused() {
    bolero::check!()
        .with_iterations(512)
        .with_max_len(64)
        .with_type::<TextCase>()
        .for_each(|case| {
            let text = case.text();
            let digits = case.digits.digits();
            let read = DecimalValue::read(&text, digits);
            let Some(number) = reference_read(&text) else {
                assert_eq!(read, Err(TextRefusal::Unreadable), "{text:?}");
                return;
            };
            let reference = reference_scaled(&number, digits);
            match read {
                Ok(value) => {
                    assert_eq!(
                        Some(big(value.unscaled())),
                        reference.unscaled,
                        "{text:?} in {digits:?}"
                    );
                    assert_eq!(value.digits(), digits);
                }
                Err(TextRefusal::LostDigit { scale }) => {
                    assert!(
                        reference.lost_digit,
                        "{text:?} in {digits:?}: {reference:?}"
                    );
                    assert_eq!(scale, digits.scale());
                }
                Err(TextRefusal::TooManyDigits { precision }) => {
                    assert!(
                        reference.too_many_digits,
                        "{text:?} in {digits:?}: {reference:?}"
                    );
                    assert_eq!(precision, digits.precision());
                }
                Err(TextRefusal::Unreadable) => {
                    panic!("{text:?} reads as {number:?} by the reference")
                }
            }
        });
}

/// How two values compare by the reference: each moved to the larger of their scales in big
/// integers.
fn reference_compare(left: DecimalValue, right: DecimalValue) -> Ordering {
    let scale = left.digits().scale().max(right.digits().scale());
    let moved = |value: DecimalValue| {
        big(value.unscaled()) * big_ten_to(u64::from(scale.abs_diff(value.digits().scale())))
    };
    moved(left).cmp(&moved(right))
}

#[test]
fn bolero_values_of_any_digits_compare_as_big_integers_do() {
    bolero::check!()
        .with_iterations(512)
        .with_max_len(128)
        .with_type::<(ValueCase, ValueCase)>()
        .for_each(|(left, right)| {
            let (left, right) = (left.value(), right.value());
            let expected = reference_compare(left, right);
            assert_eq!(left.compare(&right), expected, "{left} against {right}");
            assert_eq!(
                right.compare(&left),
                expected.reverse(),
                "{right} against {left}"
            );
            assert_eq!(
                compare_unscaled(
                    left.unscaled(),
                    left.digits().scale(),
                    right.unscaled(),
                    right.digits().scale()
                ),
                expected
            );
            if let (Some(narrow_left), Some(narrow_right)) =
                (left.unscaled_i128(), right.unscaled_i128())
            {
                assert_eq!(
                    compare_unscaled_i128(
                        narrow_left,
                        left.digits().scale(),
                        narrow_right,
                        right.digits().scale()
                    ),
                    expected
                );
            }
        });
}

#[test]
fn bolero_a_value_moves_to_other_digits_exactly_or_is_refused() {
    bolero::check!()
        .with_iterations(512)
        .with_max_len(96)
        .with_type::<(ValueCase, DigitsCase)>()
        .for_each(|(case, target)| {
            let value = case.value();
            let target = target.digits();
            let number = ReferenceNumber {
                whole: big(value.unscaled()),
                scale: i64::from(value.digits().scale()),
            };
            let reference = reference_scaled(&number, target);
            match value.rescale(target) {
                Ok(moved) => {
                    assert_eq!(Some(big(moved.unscaled())), reference.unscaled, "{value}");
                    assert_eq!(moved.digits(), target);
                    assert_eq!(moved.compare(&value), Ordering::Equal);
                }
                Err(RescaleRefusal::LostDigit { scale }) => {
                    assert!(
                        reference.lost_digit,
                        "{value} into {target:?}: {reference:?}"
                    );
                    assert_eq!(scale, target.scale());
                }
                Err(RescaleRefusal::TooManyDigits { precision }) => {
                    assert!(
                        reference.too_many_digits,
                        "{value} into {target:?}: {reference:?}"
                    );
                    assert_eq!(precision, target.precision());
                }
            }
        });
}

/// Any bytes, 16 or 32 of them or another count, read into any digits.
#[derive(Debug, Clone, Default, TypeGenerator)]
struct BytesCase {
    digits: DigitsCase,
    bytes: Vec<u8>,
}

#[test]
fn bolero_unscaled_bytes_read_back_as_the_value_or_are_refused() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(96)
        .with_type::<(ValueCase, BytesCase)>()
        .for_each(|(case, raw)| {
            let value = case.value();
            let bytes = value.to_le_bytes();
            assert_eq!(bytes.as_slice().len(), value.digits().width().bytes());
            assert_eq!(
                DecimalValue::from_le_bytes(bytes.as_slice(), value.digits()),
                Ok(value)
            );
            let digits = raw.digits.digits();
            let width = digits.width().bytes();
            let read = DecimalValue::from_le_bytes(&raw.bytes, digits);
            if raw.bytes.len() != width {
                assert_eq!(
                    read,
                    Err(BytesRefusal::Width {
                        expected: width,
                        found: raw.bytes.len()
                    })
                );
                return;
            }
            let held = BigInt::from_signed_bytes_le(&raw.bytes);
            let bound = big(ten_to(u32::from(digits.precision())));
            if held.abs() < bound {
                let read = read.verified("bytes holding a fitting value read as it");
                assert_eq!(big(read.unscaled()), held);
            } else {
                assert_eq!(
                    read,
                    Err(BytesRefusal::TooManyDigits {
                        precision: digits.precision()
                    })
                );
            }
        });
}
