//! Generated properties of every decimal conversion, each compared with an independent
//! big-integer reference.
//!
//! Layer: test harness.
//!
//! - **Owns.** The references the decimal rules are held to: the canonical text built digit by digit
//!   from a big integer, a separate reading of the decimal grammar bigdecimal reads into a big
//!   integer and a power of ten, and big-integer comparison, rescaling, arithmetic and rounding; and
//!   the values and texts drawn near the edges of every precision and scale, so that each reading
//!   meets text it reads as often as text it refuses.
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
    Addition, BytesRefusal, DecimalDigits, DecimalValue, Division, FixedPointBounds,
    FixedPointScale, FixedPointWriteRefusal, Multiplication, ProductRefusal, Remainder,
    RescaleRefusal, Rounding, RoundingRule, ScaleComparison, TextRefusal, Unscaled, ValueRefusal,
    i256,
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
            let scales = ScaleComparison::new(left.digits().scale(), right.digits().scale());
            assert_eq!(scales.compare(left.unscaled(), right.unscaled()), expected);
            if let (Some(narrow_left), Some(narrow_right)) =
                (left.unscaled_i128(), right.unscaled_i128())
            {
                assert_eq!(scales.compare_i128(narrow_left, narrow_right), expected);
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

/// An operand of an operation: a value drawn near the edges of its digits, or what the last few of
/// those digits hold, so that small numbers are drawn as often as ones that fill their digits.
#[derive(Debug, Clone, Copy, Default, TypeGenerator)]
struct OperandCase {
    value: ValueCase,
    last_digits: u8,
}

impl OperandCase {
    fn value(self) -> DecimalValue {
        let value = self.value.value();
        let digits = value.digits();
        let kept = u32::from(self.last_digits) % (u32::from(digits.precision()) + 1);
        if kept == 0 {
            return value;
        }
        let last_digits = value
            .unscaled()
            .checked_rem(ten_to(kept))
            .assured("a remainder by a positive power of ten never overflows");
        DecimalValue::new(last_digits, digits)
            .assured("a remainder is no farther from zero than the value it is taken from")
    }
}

/// An operation between two decimals.
#[derive(Debug, Clone, Copy)]
enum Operation {
    Add,
    Subtract,
    Multiply,
    Divide,
    Remainder,
}

/// The precision and the scale the reference gives a result, before they are held within the most
/// digits a decimal has.
#[derive(Debug, Clone, Copy)]
struct ReferenceDigits {
    precision: u32,
    scale: u32,
}

impl Operation {
    const ALL: [Self; 5] = [
        Self::Add,
        Self::Subtract,
        Self::Multiply,
        Self::Divide,
        Self::Remainder,
    ];

    fn reference_digits(self, left: DecimalDigits, right: DecimalDigits) -> ReferenceDigits {
        let (left_precision, left_scale) = (u32::from(left.precision()), u32::from(left.scale()));
        let (right_precision, right_scale) =
            (u32::from(right.precision()), u32::from(right.scale()));
        let larger_scale = left_scale.max(right_scale);
        let whole_digits = [left_precision - left_scale, right_precision - right_scale];
        let [left_whole, right_whole] = whole_digits;
        match self {
            Self::Add | Self::Subtract => ReferenceDigits {
                precision: larger_scale + left_whole.max(right_whole) + 1,
                scale: larger_scale,
            },
            Self::Multiply => ReferenceDigits {
                precision: left_precision + right_precision + 1,
                scale: left_scale + right_scale,
            },
            Self::Divide => ReferenceDigits {
                precision: left_precision + right_scale + 4,
                scale: left_scale + 4,
            },
            Self::Remainder => ReferenceDigits {
                precision: larger_scale + left_whole.min(right_whole),
                scale: larger_scale,
            },
        }
    }

    fn digits(
        self,
        left: DecimalDigits,
        right: DecimalDigits,
    ) -> Result<DecimalDigits, ProductRefusal> {
        match self {
            Self::Add | Self::Subtract => Ok(DecimalDigits::of_sum(left, right)),
            Self::Multiply => DecimalDigits::of_product(left, right),
            Self::Divide => Ok(DecimalDigits::of_quotient(left, right)),
            Self::Remainder => Ok(DecimalDigits::of_remainder(left, right)),
        }
    }

    /// The exact result as units of the last digit of a result with `scale` digits after the point,
    /// a quotient cut toward zero, or none for a divisor of zero.
    fn reference(self, left: DecimalValue, right: DecimalValue, scale: u32) -> Option<BigInt> {
        let left_scale = u32::from(left.digits().scale());
        let right_scale = u32::from(right.digits().scale());
        let (left, right) = (big(left.unscaled()), big(right.unscaled()));
        let ten = BigInt::from(10_u8);
        match self {
            Self::Add => {
                Some(left * ten.pow(scale - left_scale) + right * ten.pow(scale - right_scale))
            }
            Self::Subtract => {
                Some(left * ten.pow(scale - left_scale) - right * ten.pow(scale - right_scale))
            }
            Self::Multiply => Some(left * right),
            Self::Divide if right.is_zero() => None,
            Self::Divide => Some(left * ten.pow(scale + right_scale - left_scale) / right),
            Self::Remainder if right.is_zero() => None,
            Self::Remainder => {
                let dividend = left * ten.pow(scale - left_scale);
                let divisor = right * ten.pow(scale - right_scale);
                Some(dividend % divisor)
            }
        }
    }

    /// The result the operation under test gives in `N`.
    fn calculate<N: Unscaled>(
        self,
        left: DecimalDigits,
        right: DecimalDigits,
        left_unscaled: N,
        right_unscaled: N,
    ) -> Option<N> {
        match self {
            Self::Add => Addition::new(left, right).sum(left_unscaled, right_unscaled),
            Self::Subtract => Addition::new(left, right).difference(left_unscaled, right_unscaled),
            Self::Multiply => Multiplication::new(left, right)
                .verified("the digits of the product were named before it is calculated")
                .product(left_unscaled, right_unscaled),
            Self::Divide => Division::new(left, right).quotient(left_unscaled, right_unscaled),
            Self::Remainder => Remainder::new(left, right).remainder(left_unscaled, right_unscaled),
        }
    }
}

#[test]
fn bolero_two_values_calculate_as_big_integers_do() {
    bolero::check!()
        .with_iterations(512)
        .with_max_len(128)
        .with_type::<(OperandCase, OperandCase)>()
        .for_each(|(left, right)| {
            let (left, right) = (left.value(), right.value());
            let widest = left.digits().precision().max(right.digits().precision());
            let limit = if widest <= 38 { 38 } else { 76 };
            for operation in Operation::ALL {
                let reference = operation.reference_digits(left.digits(), right.digits());
                let digits = match operation.digits(left.digits(), right.digits()) {
                    Ok(digits) => digits,
                    Err(ProductRefusal::TooManyDigitsAfterPoint {
                        scale,
                        limit: stated_limit,
                    }) => {
                        assert!(matches!(operation, Operation::Multiply));
                        assert!(reference.scale > limit, "{left} times {right}");
                        assert_eq!(u32::from(scale), reference.scale);
                        assert_eq!(u32::from(stated_limit), limit);
                        continue;
                    }
                };
                assert_eq!(
                    u32::from(digits.precision()),
                    reference.precision.min(limit)
                );
                assert_eq!(u32::from(digits.scale()), reference.scale.min(limit));

                let exact = operation.reference(left, right, u32::from(digits.scale()));
                let bound = big_ten_to(u64::from(digits.precision()));
                let expected = exact.filter(|exact| exact.abs() < bound);
                let wide = operation.calculate(
                    left.digits(),
                    right.digits(),
                    left.unscaled(),
                    right.unscaled(),
                );
                assert_eq!(wide.map(big), expected, "{operation:?} {left} and {right}");
                if limit == 38
                    && let (Some(narrow_left), Some(narrow_right)) =
                        (left.unscaled_i128(), right.unscaled_i128())
                {
                    let narrow = operation.calculate(
                        left.digits(),
                        right.digits(),
                        narrow_left,
                        narrow_right,
                    );
                    assert_eq!(
                        narrow.map(BigInt::from),
                        expected,
                        "{operation:?} {left} and {right} in 128 bits"
                    );
                }
            }
        });
}

/// A value to round to `kept` digits after the point, on a multiple of the power of ten the
/// rounding keeps, exactly between two of them, or one unit beside either.
#[derive(Debug, Clone, Copy, Default, TypeGenerator)]
struct RoundingCase {
    value: ValueCase,
    kept: i16,
    /// Whether `kept` is any 16-bit count, or one near the digits a decimal has.
    any_kept: bool,
    place: u8,
}

impl RoundingCase {
    fn kept(self) -> i16 {
        if self.any_kept {
            self.kept
        } else {
            self.kept % 80
        }
    }

    fn value(self) -> DecimalValue {
        let value = self.value.value();
        let digits = value.digits();
        let dropped = i32::from(digits.scale()) - i32::from(self.kept());
        let step = match u32::try_from(dropped) {
            Ok(dropped) if (1..=u32::from(digits.precision())).contains(&dropped) => {
                ten_to(dropped)
            }
            _ => return value,
        };
        let half = step
            .checked_div(i256::from_i128(2))
            .assured("dividing by two never overflows");
        let distance = match self.place % 7 {
            0 => return value,
            1 => i256::ZERO,
            2 => i256::ONE,
            3 => half.wrapping_sub(i256::ONE),
            4 => half,
            5 => half.wrapping_add(i256::ONE),
            _ => step.wrapping_sub(i256::ONE),
        };
        let past_multiple = value
            .unscaled()
            .checked_rem(step)
            .assured("a remainder by a positive power of ten never overflows");
        let multiple = value.unscaled().wrapping_sub(past_multiple);
        let placed = if value.unscaled().is_negative() {
            multiple.wrapping_sub(distance)
        } else {
            multiple.wrapping_add(distance)
        };
        DecimalValue::new(placed, digits).assured(
            "ten to the precision is a multiple of the step, so a value less than a step past a \
             smaller multiple is below it",
        )
    }
}

const ROUNDING_RULES: [RoundingRule; 5] = [
    RoundingRule::Up,
    RoundingRule::Down,
    RoundingRule::TowardZero,
    RoundingRule::HalfAwayFromZero,
    RoundingRule::HalfToEven,
];

/// How many steps of ten to the power `dropped` the reference rounds `value` to by `rule`: the two
/// whole numbers of steps around the value are found by a division cut downward, and the rule picks
/// one by how far each is.
fn reference_steps(value: &BigInt, dropped: u64, rule: RoundingRule) -> BigInt {
    let step = big_ten_to(dropped);
    let mut lesser = value / &step;
    if (value % &step).is_negative() {
        lesser -= 1;
    }
    let above_lesser = value - &lesser * &step;
    if above_lesser.is_zero() {
        return lesser;
    }
    let greater = &lesser + 1;
    let below_greater = &greater * &step - value;
    let closer_to_zero = if value.is_negative() {
        &greater
    } else {
        &lesser
    };
    let farther_from_zero = if value.is_negative() {
        &lesser
    } else {
        &greater
    };
    let nearer = match above_lesser.cmp(&below_greater) {
        Ordering::Less => Some(&lesser),
        Ordering::Greater => Some(&greater),
        Ordering::Equal => None,
    };
    let rounded = match rule {
        RoundingRule::Up => &greater,
        RoundingRule::Down => &lesser,
        RoundingRule::TowardZero => closer_to_zero,
        RoundingRule::HalfAwayFromZero => nearer.unwrap_or(farther_from_zero),
        RoundingRule::HalfToEven => {
            let even = if (&lesser % 2_u8).is_zero() {
                &lesser
            } else {
                &greater
            };
            nearer.unwrap_or(even)
        }
    };
    rounded.clone()
}

/// `value` moved from `from` digits after the point to `to` of them by the reference, rounded by
/// `rule` where digits are dropped.
fn reference_moved(value: &BigInt, from: i64, to: i64, rule: RoundingRule) -> BigInt {
    match u64::try_from(from - to) {
        Ok(dropped) => reference_steps(value, dropped, rule),
        Err(_) => value * big_ten_to((to - from).unsigned_abs()),
    }
}

#[test]
fn bolero_a_value_rounds_to_the_multiple_its_rule_names() {
    bolero::check!()
        .with_iterations(512)
        .with_max_len(96)
        .with_type::<(RoundingCase, DigitsCase)>()
        .for_each(|(case, target)| {
            let (value, kept) = (case.value(), case.kept());
            let (digits, target) = (value.digits(), target.digits());
            let unscaled = big(value.unscaled());
            let bound = big_ten_to(u64::from(digits.precision()));
            let target_bound = big_ten_to(u64::from(target.precision()));
            let scale = i64::from(digits.scale());
            for rule in ROUNDING_RULES {
                // Rounded to so many digits that every value is below half of the step, the count
                // no longer matters, so the reference raises ten to no larger power.
                let kept_or_none = i64::from(kept).max(-100);
                let expected = if kept_or_none >= scale {
                    unscaled.clone()
                } else {
                    let dropped = (scale - kept_or_none).unsigned_abs();
                    reference_steps(&unscaled, dropped, rule) * big_ten_to(dropped)
                };
                let expected = Some(expected).filter(|expected| expected.abs() < bound);
                let wide = Rounding::new(digits, kept).round(value.unscaled(), rule);
                assert_eq!(
                    wide.map(big),
                    expected,
                    "{value} to {kept} digits, {rule:?}"
                );
                if digits.precision() <= 38
                    && let Some(narrow) = value.unscaled_i128()
                {
                    let narrow = Rounding::new(digits, kept).round(narrow, rule);
                    assert_eq!(
                        narrow.map(BigInt::from),
                        expected,
                        "{value} to {kept} digits in 128 bits, {rule:?}"
                    );
                }

                let moved = reference_moved(&unscaled, scale, i64::from(target.scale()), rule);
                let expected = if moved.abs() < target_bound {
                    Ok(moved)
                } else {
                    Err(ValueRefusal::TooManyDigits {
                        precision: target.precision(),
                    })
                };
                let rescaled = value.rescale_rounded(target, rule);
                assert_eq!(
                    rescaled.map(|rescaled| big(rescaled.unscaled())),
                    expected,
                    "{value} into {target:?}, {rule:?}"
                );
                if let Ok(exact) = value.rescale(target) {
                    assert_eq!(rescaled, Ok(exact), "{value} moves exactly into {target:?}");
                }
            }
        });
}

#[derive(Debug, Clone, Copy, Default, TypeGenerator)]
struct FixedPointCase {
    value: ValueCase,
    wire_integer: i128,
    wire_scale_raw: u8,
    bound_choice: u8,
}

#[test]
fn bolero_fixed_point_conversions_match_the_big_integer_reference() {
    bolero::check!()
        .with_iterations(512)
        .with_max_len(96)
        .with_type::<FixedPointCase>()
        .for_each(|case| {
            let value = case.value.value();
            let digits = value.digits();
            let wire_scale_u8 = case.wire_scale_raw % (FixedPointScale::MAX_SCALE + 1);
            let wire_scale = FixedPointScale::new(u64::from(wire_scale_u8))
                .assured("drawn fixed-point scale is within 0..=76");
            let bounds = match case.bound_choice % 4 {
                0 => FixedPointBounds::new(i128::from(i32::MIN), i128::from(i32::MAX)),
                1 => FixedPointBounds::new(i128::from(i64::MIN), i128::from(i64::MAX)),
                2 => FixedPointBounds::new(i128::from(i64::MIN), i128::from(u64::MAX)),
                _ => FixedPointBounds::new(-i128::from(u64::MAX) - 1, i128::from(u64::MAX)),
            };

            // Read reference: wire_integer / 10^wire_scale into DECIMAL<p, s>.
            let raw = BigInt::from(case.wire_integer);
            let precision_bound = big_ten_to(u64::from(digits.precision()));
            let expected_read = match digits.scale().cmp(&wire_scale_u8) {
                Ordering::Equal => {
                    if raw.abs() < precision_bound {
                        Ok(raw)
                    } else {
                        Err(RescaleRefusal::TooManyDigits {
                            precision: digits.precision(),
                        })
                    }
                }
                Ordering::Greater => {
                    let scaled = raw * big_ten_to(u64::from(digits.scale() - wire_scale_u8));
                    if scaled.abs() < precision_bound {
                        Ok(scaled)
                    } else {
                        Err(RescaleRefusal::TooManyDigits {
                            precision: digits.precision(),
                        })
                    }
                }
                Ordering::Less => {
                    let factor = big_ten_to(u64::from(wire_scale_u8 - digits.scale()));
                    if !(&raw % &factor).is_zero() {
                        Err(RescaleRefusal::LostDigit {
                            scale: digits.scale(),
                        })
                    } else {
                        let scaled = raw / factor;
                        if scaled.abs() < precision_bound {
                            Ok(scaled)
                        } else {
                            Err(RescaleRefusal::TooManyDigits {
                                precision: digits.precision(),
                            })
                        }
                    }
                }
            };
            let actual_read = DecimalValue::from_fixed_point(case.wire_integer, wire_scale, digits);
            assert_eq!(
                actual_read.map(|decoded| big(decoded.unscaled())),
                expected_read,
                "read {} at scale {} into {:?}",
                case.wire_integer,
                wire_scale_u8,
                digits
            );

            // Write reference: value * 10^(wire_scale - s) within bounds.
            let unscaled = big(value.unscaled());
            let min_big = BigInt::from(bounds.min());
            let max_big = BigInt::from(bounds.max());
            let expected_write = match wire_scale_u8.cmp(&digits.scale()) {
                Ordering::Equal => {
                    if unscaled >= min_big && unscaled <= max_big {
                        Ok(unscaled)
                    } else {
                        Err(FixedPointWriteRefusal::OutOfRange)
                    }
                }
                Ordering::Greater => {
                    let scaled = unscaled * big_ten_to(u64::from(wire_scale_u8 - digits.scale()));
                    if scaled >= min_big && scaled <= max_big {
                        Ok(scaled)
                    } else {
                        Err(FixedPointWriteRefusal::OutOfRange)
                    }
                }
                Ordering::Less => {
                    let factor = big_ten_to(u64::from(digits.scale() - wire_scale_u8));
                    if !(&unscaled % &factor).is_zero() {
                        Err(FixedPointWriteRefusal::LostDigit {
                            scale: wire_scale_u8,
                        })
                    } else {
                        let scaled = unscaled / factor;
                        if scaled >= min_big && scaled <= max_big {
                            Ok(scaled)
                        } else {
                            Err(FixedPointWriteRefusal::OutOfRange)
                        }
                    }
                }
            };
            let actual_write = value.to_fixed_point(wire_scale, bounds);
            assert_eq!(
                actual_write.map(BigInt::from),
                expected_write,
                "write {value} at scale {} with {:?}",
                wire_scale_u8,
                bounds
            );
            if let Ok(written) = actual_write {
                assert_eq!(
                    DecimalValue::from_fixed_point(written, wire_scale, digits),
                    Ok(value),
                    "fixed-point round trip preserves {value}"
                );
            }
        });
}
