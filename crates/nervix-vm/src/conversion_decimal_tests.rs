//! Independent references for decimal conversions and their refusal boundaries.
//!
//! Layer: test harness.
//!
//! - **Owns.** The decimal conversion cases and their digit-based reference.
//! - **Depends on.** The conversion test helper, Arrow's test arrays and Plexus decimal types.
//! - **Must not know.** How a program compiles or presents a conversion failure.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use arrow_array::{Array, Decimal128Array, Decimal256Array, Float32Array, Float64Array};
use nervix_models::{DecimalType, DecimalWidth, i256};

use super::{IntegerType, IntegerValue, outcome, texts};
use crate::{batch::TypedArray, ir::RegisterType};

#[derive(Debug, bolero::TypeGenerator)]
struct DecimalCase {
    source: (u8, u8),
    target: (u8, u8),
    high: u128,
    low: u128,
    small: i64,
    use_small: bool,
    integer_type: IntegerType,
    integer: IntegerValue,
    float32: u32,
    float64: u64,
}

fn decimal_type((precision, scale): (u8, u8)) -> DecimalType {
    let precision = precision % 76 + 1;
    DecimalType::new(u64::from(precision), u64::from(scale % (precision + 1)))
        .expect("generated digits fit")
}

fn decimal_column(decimal: DecimalType, value: Option<i256>) -> TypedArray {
    let precision = decimal.precision();
    let scale = i8::try_from(decimal.scale()).expect("a decimal scale fits i8");
    match decimal.width() {
        DecimalWidth::Bits128 => Decimal128Array::from(vec![
            value.map(|value| value.to_i128().expect("38 digits fit i128")),
            None,
        ])
        .with_precision_and_scale(precision, scale)
        .expect("the generated type fits the narrow column")
        .into(),
        DecimalWidth::Bits256 => Decimal256Array::from(vec![value, None])
            .with_precision_and_scale(precision, scale)
            .expect("the generated type fits the wide column")
            .into(),
    }
}

fn write_scaled(digits: &str, scale: usize) -> String {
    let (sign, digits) = digits
        .strip_prefix('-')
        .map_or(("", digits), |rest| ("-", rest));
    if scale == 0 {
        return format!("{sign}{digits}");
    }
    let padded = format!("{digits:0>width$}", width = digits.len().max(scale + 1));
    let (whole, fraction) = padded.split_at(padded.len() - scale);
    format!("{sign}{whole}.{fraction}")
}

/// Quantize the written digits with string operations before assembling the integer. The VM
/// instead reads through the decimal owner and rescales the numeric value there.
fn reference_digits(text: &str, target: DecimalType, round: bool) -> Option<i256> {
    let unsigned = text.trim_start_matches(['+', '-']);
    let (whole, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
    let scale = usize::from(target.scale());
    let (kept, dropped) = fraction.split_at(scale.min(fraction.len()));
    if !round && dropped.bytes().any(|digit| digit != b'0') {
        return None;
    }
    let written = format!("{whole}{kept:0<scale$}");
    let significant = written.trim_start_matches('0');
    let precision = usize::from(target.precision());
    if significant.len() > precision {
        return None;
    }
    let mut coefficient = if significant.is_empty() {
        i256::ZERO
    } else {
        significant.parse::<i256>().expect("76 digits fit i256")
    };
    if round
        && dropped
            .as_bytes()
            .first()
            .is_some_and(|digit| *digit >= b'5')
    {
        coefficient = coefficient
            .checked_add(i256::ONE)
            .expect("one more still fits i256");
        if coefficient.to_string().len() > precision {
            return None;
        }
    }
    Some(if text.starts_with('-') {
        coefficient.wrapping_neg()
    } else {
        coefficient
    })
}

fn assert_decimal(input: &TypedArray, target: DecimalType, expected: Option<i256>) {
    let result = outcome(input, RegisterType::Decimal(target));
    assert_eq!(result.column, decimal_column(target, expected));
    assert_eq!(result.messages[0].is_some(), expected.is_none());
    assert_eq!(result.messages[1], None);
}

#[test]
fn float_cast_rounds_its_shortest_text_and_checks_the_rounded_result() {
    let cents = DecimalType::new(10, 2).expect("price type");
    for (source, unscaled) in [(2.349, 235), (2.345, 235), (1.005, 101), (-2.345, -235)] {
        let input = Float64Array::from(vec![Some(source), None]).into();
        assert_decimal(&input, cents, Some(i256::from_i128(unscaled)));
    }

    let whole = DecimalType::new(40, 0).expect("wide whole decimal type");
    assert_decimal(
        &Float64Array::from(vec![Some(9_007_199_254_740_991.0), None]).into(),
        whole,
        Some(i256::from_i128(9_007_199_254_740_991)),
    );
    assert_decimal(
        &Float32Array::from(vec![Some(16_777_216.0), None]).into(),
        whole,
        Some(i256::from_i128(16_777_216)),
    );

    let single_digit = DecimalType::new(3, 2).expect("one digit before the point");
    assert_decimal(
        &Float64Array::from(vec![Some(9.995), None]).into(),
        single_digit,
        None,
    );
    assert_decimal(
        &Float64Array::from(vec![Some(-f64::from_bits(1)), None]).into(),
        cents,
        Some(i256::ZERO),
    );
}

#[test]
fn decimal_to_float_checks_overflow_and_nonzero_underflow() {
    let tiny = DecimalType::new(76, 76).expect("a decimal may have 76 fractional digits");
    let tiny_input = decimal_column(tiny, Some(i256::ONE));
    let narrow_tiny = outcome(&tiny_input, RegisterType::Float32);
    let wide_tiny = outcome(&tiny_input, RegisterType::Float64);
    assert!(
        narrow_tiny
            .column
            .as_float32()
            .expect("F32 result")
            .is_null(0)
    );
    assert!(narrow_tiny.messages[0].is_some());
    assert_eq!(
        wide_tiny.column.as_float64().expect("F64 result").value(0),
        1e-76,
    );
    assert_eq!(wide_tiny.messages, [None, None]);

    let huge = DecimalType::new(76, 0).expect("a decimal may have 76 whole digits");
    let unscaled = "10000000000000000000000000000000000000000"
        .parse::<i256>()
        .expect("10 to the 40th fits a wide decimal");
    let huge_input = decimal_column(huge, Some(unscaled));
    let narrow_huge = outcome(&huge_input, RegisterType::Float32);
    let wide_huge = outcome(&huge_input, RegisterType::Float64);
    assert!(
        narrow_huge
            .column
            .as_float32()
            .expect("F32 result")
            .is_null(0)
    );
    assert!(narrow_huge.messages[0].is_some());
    assert_eq!(
        wide_huge.column.as_float64().expect("F64 result").value(0),
        1e40,
    );
    assert_eq!(wide_huge.messages, [None, None]);
}

/// An `F64` holds every integer up to 2^53 and every power of ten up to the 22nd. A value of more
/// units, or of more digits after the point, would be rounded twice if it were divided as well.
#[test]
fn a_decimal_casts_to_the_closest_float_on_either_side_of_the_exact_integers() {
    const LAST_WITHOUT_A_GAP: i64 = 1 << 53;
    for (precision, scales) in [(38, [0, 1, 2, 22, 23, 38]), (76, [0, 1, 2, 22, 23, 76])] {
        for scale in scales {
            let decimal = DecimalType::new(precision, scale).expect("the scale fits the precision");
            for magnitude in [
                0,
                1,
                3,
                LAST_WITHOUT_A_GAP - 1,
                LAST_WITHOUT_A_GAP,
                LAST_WITHOUT_A_GAP + 1,
                LAST_WITHOUT_A_GAP + 3,
                i64::MAX,
            ] {
                for units in [i256::from(magnitude), i256::from(-magnitude)] {
                    let written = write_scaled(&units.to_string(), usize::from(decimal.scale()));
                    let closest = written.parse::<f64>().expect("a decimal is numeric text");
                    let result =
                        outcome(&decimal_column(decimal, Some(units)), RegisterType::Float64);
                    let column = result.column.as_float64().expect("F64 result");
                    assert_eq!(column.value(0).to_bits(), closest.to_bits(), "{written}");
                    assert_eq!(result.messages, [None, None]);
                }
            }
        }
    }
}

#[test]
fn bolero_decimal_casts_and_exact_text_match_a_digit_reference() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(512)
        .with_type::<DecimalCase>()
        .for_each(|case| {
            let source = decimal_type(case.source);
            let target = decimal_type(case.target);
            let written = if case.use_small {
                case.small.to_string()
            } else {
                format!(
                    "{}{high}{low:039}",
                    if case.small < 0 { "-" } else { "" },
                    high = case.high,
                    low = case.low
                )
            };
            let digits = written.trim_start_matches('-');
            let offset = digits.len().saturating_sub(usize::from(source.precision()));
            let unsigned = digits[offset..].trim_start_matches('0');
            let unsigned = if unsigned.is_empty() { "0" } else { unsigned };
            let coefficient = unsigned.parse::<i256>().expect("fits source precision");
            let coefficient = if written.starts_with('-') {
                coefficient.wrapping_neg()
            } else {
                coefficient
            };
            let canonical = write_scaled(&coefficient.to_string(), usize::from(source.scale()));
            let input = decimal_column(source, Some(coefficient));
            let from_text = texts(&[Some(&canonical), None]);
            assert_decimal(&from_text, source, Some(coefficient));
            let exact = reference_digits(&canonical, target, false);
            assert_decimal(&from_text, target, exact);
            assert_decimal(&input, target, exact);
            let text = outcome(&input, RegisterType::Utf8);
            assert_eq!(text.column, from_text);
            assert_eq!(text.messages, [None, None]);

            let integer_type = case.integer_type;
            let integer = case.integer.value(integer_type);
            let integers = integer_type.column(&[Some(integer), None]);
            let expected = reference_digits(&integer.to_string(), target, false);
            assert_decimal(&integers, target, expected);

            let (whole, fraction) = canonical.split_once('.').unwrap_or((&canonical, ""));
            let (minimum, maximum) = integer_type.range();
            let expected = fraction
                .bytes()
                .all(|digit| digit == b'0')
                .then(|| whole.parse::<i128>().ok())
                .flatten()
                .filter(|value| (minimum..=maximum).contains(value));
            let integer_result = outcome(&input, integer_type.register());
            assert_eq!(
                integer_result.column,
                integer_type.column(&[expected, None])
            );
            assert_eq!(integer_result.messages[0].is_some(), expected.is_none());
            assert_eq!(integer_result.messages[1], None);

            let float32 = f32::from_bits(case.float32);
            let float64 = f64::from_bits(case.float64);
            assert_decimal(
                &Float32Array::from(vec![Some(float32), None]).into(),
                target,
                float32
                    .is_finite()
                    .then(|| reference_digits(&float32.to_string(), target, true))
                    .flatten(),
            );
            assert_decimal(
                &Float64Array::from(vec![Some(float64), None]).into(),
                target,
                float64
                    .is_finite()
                    .then(|| reference_digits(&float64.to_string(), target, true))
                    .flatten(),
            );

            let narrow = canonical.parse::<f32>().expect("a decimal is numeric text");
            let narrow_fits = narrow.is_finite() && (narrow != 0.0 || coefficient == i256::ZERO);
            let narrow_result = outcome(&input, RegisterType::Float32);
            let column = narrow_result.column.as_float32().expect("F32 result");
            assert_eq!(column.is_valid(0), narrow_fits);
            assert!(column.is_null(1));
            assert_eq!(narrow_result.messages[0].is_some(), !narrow_fits);
            assert_eq!(narrow_result.messages[1], None);
            if narrow_fits {
                assert_eq!(column.value(0).to_bits(), narrow.to_bits());
            }
            let wide = canonical.parse::<f64>().expect("a decimal is numeric text");
            let wide_result = outcome(&input, RegisterType::Float64);
            let column = wide_result.column.as_float64().expect("F64 result");
            assert!(column.is_valid(0));
            assert!(column.is_null(1));
            assert_eq!(column.value(0).to_bits(), wide.to_bits());
            assert_eq!(wide_result.messages, [None, None]);
        });
}

#[test]
fn bolero_malformed_decimal_text_is_refused() {
    let grammar = regex::Regex::new(r"\A[+-]?[0-9]+(?:\.[0-9]+)?\z").expect("valid pattern");
    let malformed = [
        "1e2", ".5", "5.", "1,5", " 19.99", "NaN", "", "1_000", "5\n", "-", "12.3.4",
    ];
    bolero::check!()
        .with_iterations(256)
        .with_max_len(512)
        .with_type::<((u8, u8), u8, String)>()
        .for_each(|(digits, which, suffix)| {
            let target = decimal_type(*digits);
            let malformed = malformed[usize::from(*which) % malformed.len()];
            let text = if which.is_multiple_of(2) {
                malformed.to_owned()
            } else {
                format!("{malformed}\t{suffix}")
            };
            assert!(!grammar.is_match(&text));
            let result = outcome(&texts(&[Some(&text), None]), RegisterType::Decimal(target));
            assert_eq!(result.column, decimal_column(target, None));
            let reason = result.messages[0].as_ref().expect("malformed input fails");
            assert!(reason.ends_with("is not a decimal number"), "{reason}");
            assert_eq!(result.messages[1], None);
        });
}
