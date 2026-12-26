//! Tests of the rules every `CAST` and `PARSE` follows.
//!
//! Layer: test harness.
//!
//! - **Owns.** Every cell of the two conversion tables, the reasons and the text of a failure with
//!   and without its value, nulls, the default beneath a failed row, sliced columns and shared
//!   values, and the registered properties that compare every numeric pair with an exact reference
//!   and every text reader with an independent one.
//! - **Depends on.** The conversion kernels, an independent float reader for each operation (the
//!   standard library's for `PARSE`, which reads floats with `lexical-core`, and `lexical-core` for
//!   `CAST`, which reads no text), the regular-expression crate as an independent recognizer of the
//!   accepted text, and arithmetic references written here.
//! - **Must not know.** Programs, registers or how a caller reports a failure.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::num::NonZeroUsize;

use arrow_array::{
    Array, BooleanArray, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array,
    StringArray, TimestampNanosecondArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use nervix_approx_into::ApproxInto as _;
use regex::Regex;

use super::{
    Converted, Disclosure, convert, convert_constant, failure,
    text::{ReadText as _, TextDefect},
};
use crate::{batch::TypedArray, error::RuntimeError, ir::RegisterType};

#[path = "conversion_decimal_tests.rs"]
mod decimal;

/// One converted column: its values, and the message of each row that failed, with the value shown.
struct Outcome {
    column: TypedArray,
    messages: Vec<Option<String>>,
}

fn outcome(input: &TypedArray, target: RegisterType) -> Outcome {
    outcome_with(input, target, Disclosure::Shown)
}

fn outcome_with(input: &TypedArray, target: RegisterType, disclosure: Disclosure) -> Outcome {
    let converted = convert(input, target, NonZeroUsize::MIN).expect("the pair has a kernel");
    let messages = messages(input, target, &converted, disclosure);
    Outcome {
        column: converted.column,
        messages,
    }
}

fn messages(
    input: &TypedArray,
    target: RegisterType,
    converted: &Converted,
    disclosure: Disclosure,
) -> Vec<Option<String>> {
    let mut messages = vec![None; input.len()];
    if let Some(failed) = converted.failed() {
        assert_eq!(failed.len(), input.len(), "one failure bit for each row");
        for row in failed.set_indices() {
            assert!(
                input.as_array().is_valid(row),
                "only a row holding a value fails"
            );
            let reason =
                failure(input, target, row, disclosure).expect("every reported row has a reason");
            messages[row] = Some(reason.to_string());
        }
    }
    messages
}

fn shown(messages: &[Option<&str>]) -> Vec<Option<String>> {
    messages
        .iter()
        .map(|message| message.map(str::to_owned))
        .collect()
}

fn texts(values: &[Option<&str>]) -> TypedArray {
    TypedArray::Utf8(StringArray::from(values.to_vec()))
}

fn instants(values: &[Option<i64>]) -> TypedArray {
    TypedArray::Datetime(TimestampNanosecondArray::from(values.to_vec()).with_timezone_utc())
}

#[test]
fn an_integer_converts_to_an_integer_type_only_inside_its_range() {
    let input = TypedArray::Int64(Int64Array::from(vec![
        Some(255),
        Some(256),
        Some(-1),
        None,
        Some(0),
    ]));
    let converted = outcome(&input, RegisterType::UInt8);
    assert_eq!(
        converted.column,
        TypedArray::UInt8(UInt8Array::from(vec![Some(255), None, None, None, Some(0)]))
    );
    assert_eq!(
        converted.messages,
        shown(&[
            None,
            Some("CAST number 256 does not fit U8"),
            Some("CAST number -1 does not fit U8"),
            None,
            None
        ])
    );

    let input = TypedArray::UInt64(UInt64Array::from(vec![
        Some(9_223_372_036_854_775_807),
        Some(u64::MAX),
    ]));
    let converted = outcome(&input, RegisterType::Int64);
    assert_eq!(
        converted.column,
        TypedArray::Int64(Int64Array::from(vec![Some(i64::MAX), None]))
    );
    assert_eq!(
        converted.messages,
        shown(&[
            None,
            Some("CAST number 18446744073709551615 does not fit I64")
        ])
    );

    let input = TypedArray::Int8(Int8Array::from(vec![Some(-128), Some(127)]));
    let converted = outcome(&input, RegisterType::UInt16);
    assert_eq!(
        converted.column,
        TypedArray::UInt16(UInt16Array::from(vec![None, Some(127)]))
    );
    assert_eq!(
        converted.messages,
        shown(&[Some("CAST number -128 does not fit U16"), None])
    );
}

#[test]
fn a_float_converts_to_an_integer_type_only_when_it_is_whole_and_inside_its_range() {
    let input = TypedArray::Float64(Float64Array::from(vec![
        Some(3.0),
        Some(-3.0),
        Some(-0.0),
        Some(2.5),
        Some(-0.5),
        Some(f64::NAN),
        Some(f64::INFINITY),
        Some(f64::NEG_INFINITY),
        Some(2_147_483_648.0),
        Some(-2_147_483_648.0),
        Some(2_147_483_647.5),
        None,
    ]));
    let converted = outcome(&input, RegisterType::Int32);
    assert_eq!(
        converted.column,
        TypedArray::Int32(Int32Array::from(vec![
            Some(3),
            Some(-3),
            Some(0),
            None,
            None,
            None,
            None,
            None,
            None,
            Some(i32::MIN),
            None,
            None,
        ]))
    );
    assert_eq!(
        converted.messages,
        shown(&[
            None,
            None,
            None,
            Some("CAST number 2.5 is not a whole number for I32"),
            Some("CAST number -0.5 is not a whole number for I32"),
            Some("CAST number NaN does not fit I32"),
            Some("CAST number inf does not fit I32"),
            Some("CAST number -inf does not fit I32"),
            Some("CAST number 2147483648.0 does not fit I32"),
            None,
            Some("CAST number 2147483647.5 is not a whole number for I32"),
            None,
        ])
    );

    // 2^64 is the first F32 above every U64, and the F32 below it is the largest it holds.
    let below = f32::from_bits(0x5F7F_FFFF);
    let input = TypedArray::Float32(Float32Array::from(vec![Some(below), Some(1.844_674_4e19)]));
    let converted = outcome(&input, RegisterType::UInt64);
    assert_eq!(
        converted.column,
        TypedArray::UInt64(UInt64Array::from(vec![
            Some(18_446_742_974_197_923_840),
            None
        ]))
    );
    assert_eq!(
        converted.messages,
        shown(&[None, Some("CAST number 1.8446744e19 does not fit U64")])
    );
}

#[test]
fn bool_converts_to_every_number_as_zero_or_one() {
    let input = TypedArray::Boolean(BooleanArray::from(vec![Some(true), Some(false), None]));
    for integer in INTEGER_TYPES {
        let converted = outcome(&input, integer.register());
        assert_eq!(
            converted.column,
            integer.column(&[Some(1), Some(0), None]),
            "{integer:?}"
        );
        assert_eq!(converted.messages, vec![None; 3], "{integer:?}");
    }
    assert_eq!(
        outcome(&input, RegisterType::Float32).column,
        TypedArray::Float32(Float32Array::from(vec![Some(1.0), Some(0.0), None]))
    );
    assert_eq!(
        outcome(&input, RegisterType::Float64).column,
        TypedArray::Float64(Float64Array::from(vec![Some(1.0), Some(0.0), None]))
    );
}

#[test]
fn an_instant_converts_to_an_integer_type_as_its_count_of_nanoseconds_inside_its_range() {
    let input = instants(&[Some(255), Some(256), Some(-1), None]);
    let converted = outcome(&input, RegisterType::UInt8);
    assert_eq!(
        converted.column,
        TypedArray::UInt8(UInt8Array::from(vec![Some(255), None, None, None]))
    );
    assert_eq!(
        converted.messages,
        shown(&[
            None,
            Some("CAST instant 1970-01-01T00:00:00.000000256+00:00 does not fit U8"),
            Some("CAST instant 1969-12-31T23:59:59.999999999+00:00 does not fit U8"),
            None,
        ])
    );
    assert_eq!(
        outcome(
            &instants(&[Some(i64::MIN), Some(i64::MAX)]),
            RegisterType::Int64
        )
        .column,
        TypedArray::Int64(Int64Array::from(vec![Some(i64::MIN), Some(i64::MAX)]))
    );
}

#[test]
fn a_number_converts_to_a_float_type_as_the_closest_value_of_the_type() {
    let input = TypedArray::Int64(Int64Array::from(vec![
        Some(16_777_217),
        Some(i64::MIN),
        Some(9_007_199_254_740_993),
    ]));
    assert_eq!(
        outcome(&input, RegisterType::Float32).column,
        TypedArray::Float32(Float32Array::from(vec![
            Some(16_777_216.0),
            Some(-9.223_372e18),
            Some(9.007_199e15),
        ]))
    );
    assert_eq!(
        outcome(&input, RegisterType::Float64).column,
        TypedArray::Float64(Float64Array::from(vec![
            Some(16_777_217.0),
            Some(-9.223_372_036_854_776e18),
            Some(9_007_199_254_740_992.0),
        ]))
    );
    let input = TypedArray::UInt64(UInt64Array::from(vec![Some(u64::MAX)]));
    assert_eq!(
        outcome(&input, RegisterType::Float32).column,
        TypedArray::Float32(Float32Array::from(vec![Some(1.844_674_4e19)]))
    );
    let input = instants(&[Some(1), Some(i64::MAX)]);
    assert_eq!(
        outcome(&input, RegisterType::Float64).column,
        TypedArray::Float64(Float64Array::from(vec![
            Some(1.0),
            Some(9.223_372_036_854_776e18)
        ]))
    );
    let input = instants(&[Some(16_777_217), Some(-1), Some(i64::MIN)]);
    assert_eq!(
        outcome(&input, RegisterType::Float32).column,
        TypedArray::Float32(Float32Array::from(vec![
            Some(16_777_216.0),
            Some(-1.0),
            Some(-9.223_372e18),
        ]))
    );
}

#[test]
fn an_f64_narrows_to_the_closest_f32_and_fails_only_outside_its_range() {
    // The F32 range ends halfway between the largest F32 and the next power of two: that halfway
    // value rounds to even, which is the power of two and so an infinity.
    let halfway = f64::from_bits(0x47EF_FFFF_F000_0000);
    let below_halfway = f64::from_bits(0x47EF_FFFF_EFFF_FFFF);
    let input = TypedArray::Float64(Float64Array::from(vec![
        Some(19.99),
        Some(1e300),
        Some(-1e300),
        Some(1e-300),
        Some(-1e-300),
        Some(1e-40),
        Some(f64::NAN),
        Some(f64::INFINITY),
        Some(-0.0),
        Some(halfway),
        Some(below_halfway),
        None,
    ]));
    let converted = outcome(&input, RegisterType::Float32);
    let TypedArray::Float32(values) = &converted.column else {
        panic!("a conversion to F32 yields F32");
    };
    assert_eq!(values.value(0), 19.99_f32);
    assert!(values.is_null(1) && values.is_null(2) && values.is_null(3) && values.is_null(4));
    assert!(values.value(5) > 0.0 && values.value(5).is_subnormal());
    assert!(values.value(6).is_nan());
    assert_eq!(values.value(7), f32::INFINITY);
    assert_eq!(values.value(8).to_bits(), (-0.0_f32).to_bits());
    assert!(values.is_null(9));
    assert_eq!(values.value(10), f32::MAX);
    assert!(values.is_null(11));
    assert_eq!(
        converted.messages,
        shown(&[
            None,
            Some("CAST number 1e300 does not fit F32"),
            Some("CAST number -1e300 does not fit F32"),
            Some("CAST number 1e-300 does not fit F32"),
            Some("CAST number -1e-300 does not fit F32"),
            None,
            None,
            None,
            None,
            Some("CAST number 3.4028235677973366e38 does not fit F32"),
            None,
            None,
        ])
    );
    let widened = outcome(
        &TypedArray::Float32(Float32Array::from(vec![Some(0.1), Some(f32::NAN)])),
        RegisterType::Float64,
    );
    let TypedArray::Float64(values) = widened.column else {
        panic!("a conversion to F64 yields F64");
    };
    assert_eq!(values.value(0), f64::from(0.1_f32));
    assert!(values.value(1).is_nan());
}

#[test]
fn only_zero_and_one_convert_to_bool() {
    let input = TypedArray::Int64(Int64Array::from(vec![
        Some(0),
        Some(1),
        Some(2),
        Some(-1),
        None,
    ]));
    let converted = outcome(&input, RegisterType::Boolean);
    assert_eq!(
        converted.column,
        TypedArray::Boolean(BooleanArray::from(vec![
            Some(false),
            Some(true),
            None,
            None,
            None
        ]))
    );
    assert_eq!(
        converted.messages,
        shown(&[
            None,
            None,
            Some("CAST number 2 does not fit BOOL"),
            Some("CAST number -1 does not fit BOOL"),
            None,
        ])
    );
    let input = TypedArray::Float64(Float64Array::from(vec![
        Some(0.0),
        Some(-0.0),
        Some(1.0),
        Some(0.5),
        Some(f64::NAN),
        Some(f64::INFINITY),
    ]));
    let converted = outcome(&input, RegisterType::Boolean);
    assert_eq!(
        converted.column,
        TypedArray::Boolean(BooleanArray::from(vec![
            Some(false),
            Some(false),
            Some(true),
            None,
            None,
            None
        ]))
    );
    assert_eq!(
        converted.messages,
        shown(&[
            None,
            None,
            None,
            Some("CAST number 0.5 does not fit BOOL"),
            Some("CAST number NaN does not fit BOOL"),
            Some("CAST number inf does not fit BOOL"),
        ])
    );
}

#[test]
fn a_whole_number_of_nanoseconds_inside_the_range_converts_to_datetime() {
    let input = TypedArray::UInt64(UInt64Array::from(vec![
        Some(2),
        Some(9_223_372_036_854_775_807),
        Some(9_223_372_036_854_775_808),
    ]));
    let converted = outcome(&input, RegisterType::Datetime);
    assert_eq!(converted.column, instants(&[Some(2), Some(i64::MAX), None]));
    assert_eq!(
        converted.messages,
        shown(&[
            None,
            None,
            Some("CAST number 9223372036854775808 does not fit DATETIME")
        ])
    );
    let input = TypedArray::Float64(Float64Array::from(vec![
        Some(3.0),
        Some(-1.0),
        Some(-9_223_372_036_854_775_808.0),
        Some(9_223_372_036_854_775_808.0),
        Some(1.5),
        Some(f64::NAN),
        Some(f64::NEG_INFINITY),
    ]));
    let converted = outcome(&input, RegisterType::Datetime);
    assert_eq!(
        converted.column,
        instants(&[Some(3), Some(-1), Some(i64::MIN), None, None, None, None])
    );
    assert_eq!(
        converted.messages,
        shown(&[
            None,
            None,
            None,
            Some("CAST number 9.223372036854776e18 does not fit DATETIME"),
            Some("CAST number 1.5 is not a whole number for DATETIME"),
            Some("CAST number NaN does not fit DATETIME"),
            Some("CAST number -inf does not fit DATETIME"),
        ])
    );
}

#[test]
fn every_value_writes_as_text_as_before() {
    let integers = TypedArray::Int64(Int64Array::from(vec![
        Some(0),
        Some(-5),
        Some(i64::MIN),
        None,
    ]));
    assert_eq!(
        outcome(&integers, RegisterType::Utf8).column,
        texts(&[Some("0"), Some("-5"), Some("-9223372036854775808"), None])
    );
    let unsigned = TypedArray::UInt64(UInt64Array::from(vec![Some(u64::MAX)]));
    assert_eq!(
        outcome(&unsigned, RegisterType::Utf8).column,
        texts(&[Some("18446744073709551615")])
    );
    let floats = TypedArray::Float64(Float64Array::from(vec![
        Some(1.0),
        Some(1e21),
        Some(0.1),
        Some(-0.0),
        Some(f64::NAN),
        Some(f64::INFINITY),
        Some(f64::NEG_INFINITY),
        None,
    ]));
    assert_eq!(
        outcome(&floats, RegisterType::Utf8).column,
        texts(&[
            Some("1"),
            Some("1000000000000000000000"),
            Some("0.1"),
            Some("-0"),
            Some("NaN"),
            Some("inf"),
            Some("-inf"),
            None
        ])
    );
    let narrow = TypedArray::Float32(Float32Array::from(vec![Some(19.99), Some(16_777_216.0)]));
    assert_eq!(
        outcome(&narrow, RegisterType::Utf8).column,
        texts(&[Some("19.99"), Some("16777216")])
    );
    let booleans = TypedArray::Boolean(BooleanArray::from(vec![Some(true), Some(false), None]));
    assert_eq!(
        outcome(&booleans, RegisterType::Utf8).column,
        texts(&[Some("true"), Some("false"), None])
    );
    let stamps = instants(&[
        Some(0),
        Some(1_500_000_000),
        Some(1_500),
        Some(1_000),
        Some(1_700_000_000_123_456_789),
        Some(i64::MIN),
    ]);
    assert_eq!(
        outcome(&stamps, RegisterType::Utf8).column,
        texts(&[
            Some("1970-01-01T00:00:00+00:00"),
            Some("1970-01-01T00:00:01.500+00:00"),
            Some("1970-01-01T00:00:00.000001500+00:00"),
            Some("1970-01-01T00:00:00.000001+00:00"),
            Some("2023-11-14T22:13:20.123456789+00:00"),
            Some("1677-09-21T00:12:43.145224192+00:00"),
        ])
    );
}

#[test]
fn an_integer_reads_from_an_optional_sign_and_decimal_digits_alone() {
    let input = texts(&[
        Some("+7"),
        Some("-0"),
        Some("-00"),
        Some("007"),
        Some("255"),
        Some("256"),
        Some("-5"),
        Some("-"),
        Some("+"),
        Some(""),
        Some(" 7"),
        Some("7 "),
        Some("2.0"),
        Some("1e3"),
        Some("1_000"),
        Some("0x10"),
        Some("-+5"),
        Some("٣"),
        None,
    ]);
    let converted = outcome(&input, RegisterType::UInt8);
    assert_eq!(
        converted.column,
        TypedArray::UInt8(UInt8Array::from(vec![
            Some(7),
            Some(0),
            Some(0),
            Some(7),
            Some(255),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        ]))
    );
    assert_eq!(
        converted.messages,
        shown(&[
            None,
            None,
            None,
            None,
            None,
            Some("PARSE number 256 does not fit U8"),
            Some("PARSE number -5 does not fit U8"),
            Some("PARSE text '-' is not an integer"),
            Some("PARSE text '+' is not an integer"),
            Some("PARSE text '' is not an integer"),
            Some("PARSE text ' 7' is not an integer"),
            Some("PARSE text '7 ' is not an integer"),
            Some("PARSE text '2.0' is not an integer"),
            Some("PARSE text '1e3' is not an integer"),
            Some("PARSE text '1_000' is not an integer"),
            Some("PARSE text '0x10' is not an integer"),
            Some("PARSE text '-+5' is not an integer"),
            Some("PARSE text '٣' is not an integer"),
            None,
        ])
    );
    let input = texts(&[
        Some("-9223372036854775808"),
        Some("9223372036854775808"),
        Some("-9223372036854775809"),
        Some("99999999999999999999999999999999999999999"),
    ]);
    let converted = outcome(&input, RegisterType::Int64);
    assert_eq!(
        converted.column,
        TypedArray::Int64(Int64Array::from(vec![Some(i64::MIN), None, None, None]))
    );
    assert_eq!(
        converted.messages,
        shown(&[
            None,
            Some("PARSE number 9223372036854775808 does not fit I64"),
            Some("PARSE number -9223372036854775809 does not fit I64"),
            Some("PARSE number 99999999999999999999999999999999999999999 does not fit I64"),
        ])
    );
}

#[test]
fn every_integer_type_reads_its_whole_range_and_names_itself_when_a_text_does_not_fit() {
    for integer in INTEGER_TYPES {
        let (low, high) = integer.range();
        let low_text = low.to_string();
        let high_text = high.to_string();
        let below = (low - 1).to_string();
        let above = (high + 1).to_string();
        let input = texts(&[
            Some(&low_text),
            Some(&high_text),
            Some(&below),
            Some(&above),
            Some("1e3"),
        ]);
        let converted = outcome(&input, integer.register());
        assert_eq!(
            converted.column,
            integer.column(&[Some(low), Some(high), None, None, None]),
            "{integer:?}"
        );
        let name = integer.register().plexus_name();
        assert_eq!(
            converted.messages,
            vec![
                None,
                None,
                Some(format!("PARSE number {below} does not fit {name}")),
                Some(format!("PARSE number {above} does not fit {name}")),
                Some("PARSE text '1e3' is not an integer".to_owned()),
            ],
            "{integer:?}"
        );
    }
}

#[test]
fn a_zero_reads_as_zero_with_the_sign_it_writes() {
    let input = texts(&[Some("0"), Some("-0.0"), Some("+0.000"), Some("00")]);
    let converted = outcome(&input, RegisterType::Float64);
    assert_eq!(converted.messages, vec![None; 4]);
    let TypedArray::Float64(values) = &converted.column else {
        panic!("a reading of F64 yields F64");
    };
    let bits: Vec<u64> = values
        .values()
        .iter()
        .map(|value| value.to_bits())
        .collect();
    assert_eq!(bits, [0.0_f64, -0.0, 0.0, 0.0].map(f64::to_bits));
    let converted = outcome(&input, RegisterType::Float32);
    assert_eq!(converted.messages, vec![None; 4]);
    let TypedArray::Float32(values) = &converted.column else {
        panic!("a reading of F32 yields F32");
    };
    let bits: Vec<u32> = values
        .values()
        .iter()
        .map(|value| value.to_bits())
        .collect();
    assert_eq!(bits, [0.0_f32, -0.0, 0.0, 0.0].map(f32::to_bits));
}

#[test]
fn a_float_reads_from_a_decimal_number_or_a_named_value_inside_its_range() {
    let input = texts(&[
        Some("1.5e3"),
        Some(".5"),
        Some("5."),
        Some("+1.5"),
        Some("-1.5E-3"),
        Some("inf"),
        Some("-Infinity"),
        Some("NaN"),
        Some("0e-400"),
        Some("-0.000e400"),
        Some("1,5"),
        Some("0x10"),
        Some(" 1.5"),
        Some("1.5 "),
        Some(""),
        Some("."),
        Some("e5"),
        Some("1e"),
        Some("infinite"),
        Some("1e400"),
        Some("-1e400"),
        Some("1e-400"),
        Some("-0.0000001e-320"),
    ]);
    let converted = outcome(&input, RegisterType::Float64);
    let TypedArray::Float64(values) = &converted.column else {
        panic!("a reading of F64 yields F64");
    };
    let read = [
        1500.0,
        0.5,
        5.0,
        1.5,
        -0.0015,
        f64::INFINITY,
        f64::NEG_INFINITY,
    ];
    for (row, expected) in read.iter().enumerate() {
        assert_eq!(values.value(row), *expected, "row {row}");
    }
    assert!(values.value(7).is_nan());
    assert_eq!(values.value(8).to_bits(), 0.0_f64.to_bits());
    assert_eq!(values.value(9).to_bits(), (-0.0_f64).to_bits());
    for row in 10..input.len() {
        assert!(values.is_null(row), "row {row}");
    }
    let mut expected = vec![None; 10];
    expected.extend([
        Some("PARSE text '1,5' is not a number".to_owned()),
        Some("PARSE text '0x10' is not a number".to_owned()),
        Some("PARSE text ' 1.5' is not a number".to_owned()),
        Some("PARSE text '1.5 ' is not a number".to_owned()),
        Some("PARSE text '' is not a number".to_owned()),
        Some("PARSE text '.' is not a number".to_owned()),
        Some("PARSE text 'e5' is not a number".to_owned()),
        Some("PARSE text '1e' is not a number".to_owned()),
        Some("PARSE text 'infinite' is not a number".to_owned()),
        Some("PARSE number 1e400 does not fit F64".to_owned()),
        Some("PARSE number -1e400 does not fit F64".to_owned()),
        Some("PARSE number 1e-400 does not fit F64".to_owned()),
        Some("PARSE number -0.0000001e-320 does not fit F64".to_owned()),
    ]);
    assert_eq!(converted.messages, expected);

    let input = texts(&[
        Some("3.4028235e38"),
        Some("3.5e38"),
        Some("1e-45"),
        Some("1e-46"),
        Some("16777217"),
    ]);
    let converted = outcome(&input, RegisterType::Float32);
    let TypedArray::Float32(values) = &converted.column else {
        panic!("a reading of F32 yields F32");
    };
    assert_eq!(values.value(0), f32::MAX);
    assert!(values.is_null(1));
    assert_eq!(values.value(2), f32::from_bits(1));
    assert!(values.is_null(3));
    assert_eq!(values.value(4), 16_777_216.0);
    assert_eq!(
        converted.messages,
        shown(&[
            None,
            Some("PARSE number 3.5e38 does not fit F32"),
            None,
            Some("PARSE number 1e-46 does not fit F32"),
            None,
        ])
    );
}

#[test]
fn bool_reads_from_true_or_false_in_any_letter_case_alone() {
    let input = texts(&[
        Some("true"),
        Some("TRUE"),
        Some("fAlSe"),
        Some("t"),
        Some("yes"),
        Some("1"),
        Some("0"),
        Some("on"),
        Some(" true"),
        Some("false "),
        Some(""),
        None,
    ]);
    let converted = outcome(&input, RegisterType::Boolean);
    assert_eq!(
        converted.column,
        TypedArray::Boolean(BooleanArray::from(vec![
            Some(true),
            Some(true),
            Some(false),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        ]))
    );
    assert_eq!(
        converted.messages,
        shown(&[
            None,
            None,
            None,
            Some("PARSE text 't' is not true or false"),
            Some("PARSE text 'yes' is not true or false"),
            Some("PARSE text '1' is not true or false"),
            Some("PARSE text '0' is not true or false"),
            Some("PARSE text 'on' is not true or false"),
            Some("PARSE text ' true' is not true or false"),
            Some("PARSE text 'false ' is not true or false"),
            Some("PARSE text '' is not true or false"),
            None,
        ])
    );
}

#[test]
fn datetime_reads_from_rfc_3339_with_an_offset_inside_the_range() {
    let input = texts(&[
        Some("2024-02-29T12:00:00Z"),
        Some("2024-02-29 13:00:00+01:00"),
        Some("2024-02-29T12:00:00.123456789Z"),
        Some("1677-09-21T00:12:43.145224192Z"),
        Some("2262-04-11T23:47:16.854775807Z"),
        Some("2262-04-12T00:00:00Z"),
        Some("1677-09-21T00:12:43.145224191Z"),
        Some("2024-02-29T12:00:00"),
        Some("2024-02-30T12:00:00Z"),
        Some(" 2024-02-29T12:00:00Z"),
        Some("yesterday"),
    ]);
    let converted = outcome(&input, RegisterType::Datetime);
    assert_eq!(
        converted.column,
        instants(&[
            Some(1_709_208_000_000_000_000),
            Some(1_709_208_000_000_000_000),
            Some(1_709_208_000_123_456_789),
            Some(i64::MIN),
            Some(i64::MAX),
            None,
            None,
            None,
            None,
            None,
            None,
        ])
    );
    assert_eq!(
        converted.messages,
        shown(&[
            None,
            None,
            None,
            None,
            None,
            Some("PARSE instant 2262-04-12T00:00:00Z does not fit DATETIME"),
            Some("PARSE instant 1677-09-21T00:12:43.145224191Z does not fit DATETIME"),
            Some("PARSE text '2024-02-29T12:00:00' is not an RFC 3339 date and time"),
            Some("PARSE text '2024-02-30T12:00:00Z' is not an RFC 3339 date and time"),
            Some("PARSE text ' 2024-02-29T12:00:00Z' is not an RFC 3339 date and time"),
            Some("PARSE text 'yesterday' is not an RFC 3339 date and time"),
        ])
    );
}

#[test]
fn a_withheld_value_leaves_only_the_operation_what_went_wrong_and_the_type() {
    let cases: [(TypedArray, RegisterType, &str); 5] = [
        (
            texts(&[Some("secret-4x2")]),
            RegisterType::Int64,
            "PARSE text is not an integer",
        ),
        (
            texts(&[Some("300")]),
            RegisterType::UInt8,
            "PARSE number does not fit U8",
        ),
        (
            TypedArray::Float64(Float64Array::from(vec![Some(2.5)])),
            RegisterType::Int32,
            "CAST number is not a whole number for I32",
        ),
        (
            instants(&[Some(256)]),
            RegisterType::UInt8,
            "CAST instant does not fit U8",
        ),
        (
            texts(&[Some("2262-04-12T00:00:00Z")]),
            RegisterType::Datetime,
            "PARSE instant does not fit DATETIME",
        ),
    ];
    for (input, target, expected) in cases {
        let converted = outcome_with(&input, target, Disclosure::Withheld);
        assert_eq!(converted.messages, vec![Some(expected.to_owned())]);
    }
}

/// Every row error, whatever function reports it, is stored at one size, so a conversion reason
/// that shows its value must keep that size where it was before reasons showed values.
#[cfg(target_pointer_width = "64")]
#[test]
fn a_conversion_reason_keeps_a_row_error_as_small_as_before() {
    assert!(
        std::mem::size_of::<crate::error::SideError>() <= 56,
        "a row error takes {} bytes",
        std::mem::size_of::<crate::error::SideError>()
    );
}

#[test]
fn a_shown_text_is_quoted_escaped_and_cut_to_its_first_64_characters() {
    let long = "é".repeat(70);
    let input = texts(&[Some("it's\n"), Some(&long)]);
    let converted = outcome(&input, RegisterType::Boolean);
    assert_eq!(
        converted.messages,
        vec![
            Some("PARSE text 'it\\'s\\n' is not true or false".to_owned()),
            Some(format!(
                "PARSE text '{}…' is not true or false",
                "é".repeat(64)
            )),
        ]
    );
    let digits = "9".repeat(70);
    let converted = outcome(&texts(&[Some(&digits)]), RegisterType::UInt8);
    assert_eq!(
        converted.messages,
        vec![Some(format!(
            "PARSE number {}… does not fit U8",
            "9".repeat(64)
        ))]
    );
}

#[test]
fn a_list_element_failure_names_its_place() {
    let reason = failure(
        &texts(&[Some("2.0")]),
        RegisterType::Int64,
        0,
        Disclosure::Shown,
    )
    .expect("the text does not read")
    .in_list();
    assert_eq!(
        reason.to_string(),
        "PARSE list element: text '2.0' is not an integer"
    );
}

#[test]
fn a_failed_row_is_null_above_the_default_value_of_its_type() {
    let input = TypedArray::Int64(Int64Array::from(vec![Some(300), Some(7)]));
    let converted = convert(&input, RegisterType::UInt8, NonZeroUsize::MIN).expect("I64 converts");
    let TypedArray::UInt8(values) = converted.column else {
        panic!("a conversion to U8 yields U8");
    };
    assert!(values.is_null(0));
    assert_eq!(values.values()[0], 0);
    let input = texts(&[Some("x"), Some("2024-02-29T12:00:00Z")]);
    let converted = convert(&input, RegisterType::Datetime, NonZeroUsize::MIN).expect("text reads");
    let TypedArray::Datetime(values) = converted.column else {
        panic!("a reading of DATETIME yields DATETIME");
    };
    assert!(values.is_null(0));
    assert_eq!(values.values()[0], 0);
}

#[test]
fn a_sliced_column_converts_and_fails_by_its_own_rows() {
    let full = Int64Array::from(vec![Some(300), Some(7), None, Some(-1), Some(8)]);
    let input = TypedArray::Int64(full.slice(1, 3));
    let converted = outcome(&input, RegisterType::UInt8);
    assert_eq!(
        converted.column,
        TypedArray::UInt8(UInt8Array::from(vec![Some(7), None, None]))
    );
    assert_eq!(
        converted.messages,
        shown(&[None, None, Some("CAST number -1 does not fit U8")])
    );
    let full = StringArray::from(vec![Some("x"), Some("1"), Some("y")]);
    let input = TypedArray::Utf8(full.slice(1, 2));
    let converted = outcome(&input, RegisterType::UInt8);
    assert_eq!(
        converted.column,
        TypedArray::UInt8(UInt8Array::from(vec![Some(1), None]))
    );
    assert_eq!(
        converted.messages,
        shown(&[None, Some("PARSE text 'y' is not an integer")])
    );
}

#[test]
fn a_value_every_row_shares_is_charged_for_every_row_of_its_text() {
    let input = TypedArray::Int64(Int64Array::from(vec![Some(12_345)]));
    let refused = convert(&input, RegisterType::Utf8, NonZeroUsize::MAX)
        .expect_err("a value standing for every row a usize counts cannot fit");
    assert!(matches!(
        refused.current_context(),
        RuntimeError::ConvertedTextTooLarge { rows: 1 }
    ));
    let rows = NonZeroUsize::new(1_000).expect("1,000 is nonzero");
    let written = convert(&input, RegisterType::Utf8, rows).expect("1,000 copies fit");
    assert_eq!(written.column, texts(&[Some("12345")]));
}

#[test]
fn a_constant_converts_by_the_same_rules_and_names_its_value() {
    assert_eq!(
        convert_constant(
            &TypedArray::Int64(Int64Array::from(vec![300])),
            RegisterType::UInt16
        ),
        Ok(TypedArray::UInt16(UInt16Array::from(vec![300])))
    );
    let refused = convert_constant(
        &TypedArray::Float64(Float64Array::from(vec![2.5])),
        RegisterType::Int32,
    )
    .expect_err("a fraction is not a whole number");
    assert_eq!(
        refused.to_string(),
        "CAST number 2.5 is not a whole number for I32"
    );
}

#[test]
fn identical_types_return_the_operand_unchanged() {
    let input = TypedArray::UInt32(UInt32Array::from(vec![Some(4_000_000_000), None]));
    let converted = convert(&input, RegisterType::UInt32, NonZeroUsize::MIN).expect("identity");
    assert_eq!(converted.column, input);
    assert!(converted.failed().is_none());
}

// Registered properties.

/// An integer column of one of the eight integer types, with values anywhere and beside both
/// limits of every type, and nulls.
#[derive(Debug, Clone, bolero::TypeGenerator)]
struct IntegerColumn {
    source: IntegerType,
    values: Vec<Option<IntegerValue>>,
    target: NumericTarget,
}

/// Every integer type, in the order the conversion tables list them.
const INTEGER_TYPES: [IntegerType; 8] = [
    IntegerType::U8,
    IntegerType::I8,
    IntegerType::U16,
    IntegerType::I16,
    IntegerType::U32,
    IntegerType::I32,
    IntegerType::U64,
    IntegerType::I64,
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, bolero::TypeGenerator)]
enum IntegerType {
    U8,
    I8,
    U16,
    I16,
    U32,
    I32,
    U64,
    I64,
}

/// A generated integer: any bits, or a deliberate boundary of some type.
#[derive(Debug, Clone, Copy, bolero::TypeGenerator)]
enum IntegerValue {
    Bits(u64),
    Boundary(u8),
    Small(i8),
}

/// Every boundary an integer conversion has: the limits of each type, one past them, zero and one.
const INTEGER_BOUNDARIES: [i128; 22] = [
    0,
    1,
    -1,
    2,
    127,
    128,
    -128,
    -129,
    255,
    256,
    32_767,
    32_768,
    -32_768,
    -32_769,
    65_535,
    65_536,
    2_147_483_647,
    2_147_483_648,
    -2_147_483_648,
    4_294_967_295,
    9_223_372_036_854_775_807,
    18_446_744_073_709_551_615,
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, bolero::TypeGenerator)]
enum NumericTarget {
    Integer(IntegerType),
    Float32,
    Float64,
    Boolean,
    Datetime,
}

impl IntegerType {
    fn range(self) -> (i128, i128) {
        match self {
            Self::U8 => (0, i128::from(u8::MAX)),
            Self::I8 => (i128::from(i8::MIN), i128::from(i8::MAX)),
            Self::U16 => (0, i128::from(u16::MAX)),
            Self::I16 => (i128::from(i16::MIN), i128::from(i16::MAX)),
            Self::U32 => (0, i128::from(u32::MAX)),
            Self::I32 => (i128::from(i32::MIN), i128::from(i32::MAX)),
            Self::U64 => (0, i128::from(u64::MAX)),
            Self::I64 => (i128::from(i64::MIN), i128::from(i64::MAX)),
        }
    }

    fn register(self) -> RegisterType {
        match self {
            Self::U8 => RegisterType::UInt8,
            Self::I8 => RegisterType::Int8,
            Self::U16 => RegisterType::UInt16,
            Self::I16 => RegisterType::Int16,
            Self::U32 => RegisterType::UInt32,
            Self::I32 => RegisterType::Int32,
            Self::U64 => RegisterType::UInt64,
            Self::I64 => RegisterType::Int64,
        }
    }

    /// `value`, brought into the type's range by wrapping it as the type's bits would.
    fn wrap(self, value: i128) -> i128 {
        let (low, high) = self.range();
        let span = high - low + 1;
        (value - low).rem_euclid(span) + low
    }

    /// A column of this type holding `values`, each already inside its range.
    fn column(self, values: &[Option<i128>]) -> TypedArray {
        fn narrow<T: TryFrom<i128>>(values: &[Option<i128>]) -> Vec<Option<T>> {
            values
                .iter()
                .map(|value| value.map(|value| T::try_from(value).ok().expect("in range")))
                .collect()
        }
        match self {
            Self::U8 => TypedArray::UInt8(UInt8Array::from(narrow::<u8>(values))),
            Self::I8 => TypedArray::Int8(Int8Array::from(narrow::<i8>(values))),
            Self::U16 => TypedArray::UInt16(UInt16Array::from(narrow::<u16>(values))),
            Self::I16 => TypedArray::Int16(Int16Array::from(narrow::<i16>(values))),
            Self::U32 => TypedArray::UInt32(UInt32Array::from(narrow::<u32>(values))),
            Self::I32 => TypedArray::Int32(Int32Array::from(narrow::<i32>(values))),
            Self::U64 => TypedArray::UInt64(UInt64Array::from(narrow::<u64>(values))),
            Self::I64 => TypedArray::Int64(Int64Array::from(narrow::<i64>(values))),
        }
    }
}

impl IntegerValue {
    fn value(self, source: IntegerType) -> i128 {
        let raw = match self {
            Self::Bits(bits) => i128::from(bits),
            Self::Boundary(index) => {
                INTEGER_BOUNDARIES[usize::from(index) % INTEGER_BOUNDARIES.len()]
            }
            Self::Small(value) => i128::from(value),
        };
        source.wrap(raw)
    }
}

/// The integer a lane of an integer, float, `BOOL` or `DATETIME` column holds, if it is one.
fn integer_lane(column: &TypedArray, row: usize) -> Option<i128> {
    let array = column.as_array();
    if array.is_null(row) {
        return None;
    }
    Some(match column {
        TypedArray::UInt8(values) => i128::from(values.value(row)),
        TypedArray::Int8(values) => i128::from(values.value(row)),
        TypedArray::UInt16(values) => i128::from(values.value(row)),
        TypedArray::Int16(values) => i128::from(values.value(row)),
        TypedArray::UInt32(values) => i128::from(values.value(row)),
        TypedArray::Int32(values) => i128::from(values.value(row)),
        TypedArray::UInt64(values) => i128::from(values.value(row)),
        TypedArray::Int64(values) => i128::from(values.value(row)),
        TypedArray::Datetime(values) => i128::from(values.value(row)),
        TypedArray::Boolean(values) => i128::from(values.value(row)),
        other => panic!("not an integer lane: {other:?}"),
    })
}

/// The closest float of an exact integer, read by an independent float reader from its decimal
/// digits.
fn closest_from_digits<F: lexical_core::FromLexical>(value: i128) -> F {
    lexical_core::parse::<F>(value.to_string().as_bytes()).expect("decimal digits read")
}

/// The failed lanes a conversion reported, as row indices.
fn failed_lanes(converted: &Converted) -> Vec<usize> {
    converted
        .failed()
        .map(|failed| failed.set_indices().collect())
        .unwrap_or_default()
}

/// Every lane of a generated integer column converts to every numeric, `BOOL` and `DATETIME` type
/// exactly as a 128-bit reference: the same integer where the target holds it, the closest float
/// an independent reader finds for its digits, `BOOL` for 0 and 1, and a failure exactly where the
/// target cannot hold the value, which the reason names as a number that does not fit.
#[test]
fn bolero_integer_conversions_match_an_exact_reference() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(1024)
        .with_type::<IntegerColumn>()
        .for_each(|case| {
            let values = case
                .values
                .iter()
                .map(|value| value.map(|value| value.value(case.source)))
                .collect::<Vec<_>>();
            let input = case.source.column(&values);
            let target = match case.target {
                NumericTarget::Integer(integer) => integer.register(),
                NumericTarget::Float32 => RegisterType::Float32,
                NumericTarget::Float64 => RegisterType::Float64,
                NumericTarget::Boolean => RegisterType::Boolean,
                NumericTarget::Datetime => RegisterType::Datetime,
            };
            let converted =
                convert(&input, target, NonZeroUsize::MIN).expect("every pair converts");
            let mut expected_failures = Vec::new();
            for (row, value) in values.iter().enumerate() {
                let Some(value) = *value else {
                    assert!(
                        converted.column.as_array().is_null(row),
                        "a null stays null"
                    );
                    continue;
                };
                let fits = match case.target {
                    NumericTarget::Integer(integer) => {
                        let (low, high) = integer.range();
                        (low..=high).contains(&value)
                    }
                    NumericTarget::Float32 | NumericTarget::Float64 => true,
                    NumericTarget::Boolean => value == 0 || value == 1,
                    NumericTarget::Datetime => i64::try_from(value).is_ok(),
                };
                if !fits {
                    expected_failures.push(row);
                    assert!(converted.column.as_array().is_null(row));
                    let reason = failure(&input, target, row, Disclosure::Shown)
                        .expect("a failed integer has a reason");
                    assert_eq!(
                        reason.to_string(),
                        format!("CAST number {value} does not fit {}", target.plexus_name())
                    );
                    continue;
                }
                match &converted.column {
                    TypedArray::Float32(floats) => assert_eq!(
                        floats.value(row).to_bits(),
                        closest_from_digits::<f32>(value).to_bits()
                    ),
                    TypedArray::Float64(floats) => assert_eq!(
                        floats.value(row).to_bits(),
                        closest_from_digits::<f64>(value).to_bits()
                    ),
                    column => assert_eq!(integer_lane(column, row), Some(value)),
                }
            }
            assert_eq!(failed_lanes(&converted), expected_failures);
        });
}

/// A generated float column: any bit pattern, or a value beside a boundary of some target.
#[derive(Debug, Clone, bolero::TypeGenerator)]
struct FloatColumn {
    double: bool,
    values: Vec<Option<FloatValue>>,
    target: NumericTarget,
}

#[derive(Debug, Clone, Copy, bolero::TypeGenerator)]
enum FloatValue {
    Bits(u64),
    Boundary(u8, i8),
    Fraction(i16, u8),
}

impl FloatValue {
    /// The generated value: a bit pattern, a boundary moved by a few units in the last place, or a
    /// small number with a fraction.
    fn value(self, double: bool) -> f64 {
        match self {
            Self::Bits(bits) => {
                if double {
                    f64::from_bits(bits)
                } else {
                    let bits =
                        u32::try_from(bits & u64::from(u32::MAX)).expect("masked to 32 bits");
                    f64::from(f32::from_bits(bits))
                }
            }
            Self::Boundary(index, steps) => {
                let boundary = INTEGER_BOUNDARIES[usize::from(index) % INTEGER_BOUNDARIES.len()];
                let boundary: f64 = closest_from_digits(boundary);
                let mut value = boundary;
                for _ in 0..steps.unsigned_abs() {
                    value = if steps > 0 {
                        value.next_up()
                    } else {
                        value.next_down()
                    };
                }
                value
            }
            Self::Fraction(whole, eighths) => f64::from(whole) + f64::from(eighths % 8) / 8.0,
        }
    }
}

/// The exact integer a finite whole float is, when it is below 2^100 in magnitude, which covers
/// every integer type's range and one beyond it.
fn exact_whole(value: f64) -> Option<i128> {
    if !value.is_finite() || value.trunc() != value {
        return None;
    }
    let bits = value.to_bits();
    let negative = bits >> 63 == 1;
    let exponent = i32::try_from((bits >> 52) & 0x7FF).expect("an 11-bit exponent");
    let fraction = bits & ((1 << 52) - 1);
    if exponent == 0 {
        // A whole subnormal is zero.
        return Some(0);
    }
    let mantissa = i128::from(fraction | (1 << 52));
    let shift = exponent - 1075;
    let magnitude = if shift >= 0 {
        if shift > 47 {
            return None;
        }
        mantissa << shift
    } else {
        mantissa >> -shift
    };
    Some(if negative { -magnitude } else { magnitude })
}

/// The closest `F32` of a finite `F64`, read by an independent reader from the `F64`'s exact
/// decimal expansion, which every finite float has within 1,100 fraction digits.
fn closest_f32_of(value: f64) -> f32 {
    let digits = format!("{value:.1100}");
    lexical_core::parse::<f32>(digits.as_bytes()).expect("an exact decimal expansion reads")
}

/// Every lane of a generated `F64` or `F32` column converts to every numeric, `BOOL` and
/// `DATETIME` type exactly as an exact reference: a whole value inside an integer target's range as
/// that integer, a fraction as a failure naming a fraction, the closest `F32` an independent reader
/// finds for the exact decimal expansion unless it is an infinity or zero for a finite or nonzero
/// value, `BOOL` for 0 and 1 alone, and every other value as a number that does not fit.
#[test]
fn bolero_float_conversions_match_an_exact_reference() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(1024)
        .with_type::<FloatColumn>()
        .for_each(|case| {
            let values = case
                .values
                .iter()
                .map(|value| value.map(|value| value.value(case.double)))
                .collect::<Vec<_>>();
            let input = if case.double {
                TypedArray::Float64(Float64Array::from(values.clone()))
            } else {
                let narrow = values
                    .iter()
                    .map(|value| value.map(|value| -> f32 { value.approx_into() }))
                    .collect::<Vec<_>>();
                TypedArray::Float32(Float32Array::from(narrow))
            };
            let target = match case.target {
                NumericTarget::Integer(integer) => integer.register(),
                NumericTarget::Float32 => RegisterType::Float32,
                NumericTarget::Float64 => RegisterType::Float64,
                NumericTarget::Boolean => RegisterType::Boolean,
                NumericTarget::Datetime => RegisterType::Datetime,
            };
            let converted =
                convert(&input, target, NonZeroUsize::MIN).expect("every pair converts");
            let mut expected_failures = Vec::new();
            for (row, value) in values.iter().enumerate() {
                let Some(value) = *value else {
                    assert!(converted.column.as_array().is_null(row));
                    continue;
                };
                // The `F32` column holds the generated value narrowed, which is exactly the value of
                // an `F32` bit pattern and the closest `F32` of any other value.
                let value = match &input {
                    TypedArray::Float32(floats) => f64::from(floats.value(row)),
                    _ => value,
                };
                let whole_range = |low: i128, high: i128| -> Result<i128, &'static str> {
                    if value.is_finite() && value.trunc() != value {
                        return Err("is not a whole number for");
                    }
                    match exact_whole(value) {
                        Some(exact) if (low..=high).contains(&exact) => Ok(exact),
                        _ => Err("does not fit"),
                    }
                };
                let outcome: Result<Option<i128>, &'static str> = match case.target {
                    NumericTarget::Integer(integer) => {
                        let (low, high) = integer.range();
                        whole_range(low, high).map(Some)
                    }
                    NumericTarget::Datetime => {
                        whole_range(i128::from(i64::MIN), i128::from(i64::MAX)).map(Some)
                    }
                    NumericTarget::Boolean => {
                        if value == 0.0 {
                            Ok(Some(0))
                        } else if value == 1.0 {
                            Ok(Some(1))
                        } else {
                            Err("does not fit")
                        }
                    }
                    NumericTarget::Float32 => {
                        if value.is_nan() {
                            Ok(None)
                        } else {
                            let closest = closest_f32_of(value);
                            let overflows = closest.is_infinite() && value.is_finite();
                            let underflows = closest == 0.0 && value != 0.0;
                            if overflows || underflows {
                                Err("does not fit")
                            } else {
                                let TypedArray::Float32(floats) = &converted.column else {
                                    panic!("F32 yields F32");
                                };
                                if value.is_infinite() {
                                    assert_eq!(f64::from(floats.value(row)), value);
                                } else {
                                    assert_eq!(floats.value(row).to_bits(), closest.to_bits());
                                }
                                Ok(None)
                            }
                        }
                    }
                    NumericTarget::Float64 => {
                        let TypedArray::Float64(floats) = &converted.column else {
                            panic!("F64 yields F64");
                        };
                        if value.is_nan() {
                            assert!(floats.value(row).is_nan());
                        } else {
                            assert_eq!(floats.value(row).to_bits(), value.to_bits());
                        }
                        Ok(None)
                    }
                };
                match outcome {
                    Ok(Some(exact)) => {
                        assert_eq!(integer_lane(&converted.column, row), Some(exact))
                    }
                    Ok(None) => {}
                    Err(defect) => {
                        expected_failures.push(row);
                        assert!(converted.column.as_array().is_null(row));
                        let reason = failure(&input, target, row, Disclosure::Withheld)
                            .expect("a failed float has a reason");
                        assert_eq!(
                            reason.to_string(),
                            format!("CAST number {defect} {}", target.plexus_name())
                        );
                    }
                }
            }
            assert_eq!(failed_lanes(&converted), expected_failures);
        });
}

/// A generated text built from the characters integer and float text is written in.
#[derive(Debug, Clone, bolero::TypeGenerator)]
struct NumberText {
    sign: u8,
    integer: Vec<u8>,
    point: bool,
    fraction: Vec<u8>,
    exponent: Option<(u8, u16)>,
}

impl NumberText {
    /// The text the parts write, every digit one of `0` to `9`.
    fn text(&self) -> String {
        let mut text = String::new();
        match self.sign % 3 {
            1 => text.push('+'),
            2 => text.push('-'),
            _ => {}
        }
        for digit in self.integer.iter().take(48) {
            text.push(char::from(b'0' + digit % 10));
        }
        if self.point {
            text.push('.');
        }
        for digit in self.fraction.iter().take(48) {
            text.push(char::from(b'0' + digit % 10));
        }
        if let Some((sign, magnitude)) = self.exponent {
            text.push(if sign % 2 == 0 { 'e' } else { 'E' });
            match sign % 3 {
                1 => text.push('+'),
                2 => text.push('-'),
                _ => {}
            }
            text.push_str(&(magnitude % 500).to_string());
        }
        text
    }
}

/// The integer an integer reader must read from `text`, computed digit by digit: `Ok` for a value
/// of the type, `DoesNotFit` for any other optional sign and digits, and `Unreadable` for anything
/// else, as an independent pattern recognizes the accepted text.
fn reference_integer(text: &str, range: (i128, i128)) -> Result<i128, TextDefect> {
    let accepted = Regex::new("^[+-]?[0-9]+$").expect("a valid pattern");
    if !accepted.is_match(text) {
        return Err(TextDefect::Unreadable);
    }
    let (negative, digits) = match text.as_bytes()[0] {
        b'-' => (true, &text[1..]),
        b'+' => (false, &text[1..]),
        _ => (false, text),
    };
    let mut magnitude: i128 = 0;
    for digit in digits.bytes() {
        let Some(next) = magnitude
            .checked_mul(10)
            .and_then(|value| value.checked_add(i128::from(digit - b'0')))
        else {
            return Err(TextDefect::DoesNotFit);
        };
        magnitude = next;
    }
    let value = if negative { -magnitude } else { magnitude };
    if (range.0..=range.1).contains(&value) {
        Ok(value)
    } else {
        Err(TextDefect::DoesNotFit)
    }
}

fn read_as(text: &str, integer: IntegerType) -> Result<i128, TextDefect> {
    match integer {
        IntegerType::U8 => u8::read_text(text).map(i128::from),
        IntegerType::I8 => i8::read_text(text).map(i128::from),
        IntegerType::U16 => u16::read_text(text).map(i128::from),
        IntegerType::I16 => i16::read_text(text).map(i128::from),
        IntegerType::U32 => u32::read_text(text).map(i128::from),
        IntegerType::I32 => i32::read_text(text).map(i128::from),
        IntegerType::U64 => u64::read_text(text).map(i128::from),
        IntegerType::I64 => i64::read_text(text).map(i128::from),
    }
}

/// Every generated integer text reads as every integer type exactly as an independent reader
/// computes it digit by digit: the value where the type holds it, a number that does not fit for
/// any other sign and digits, `-0` as zero for an unsigned type too, and unreadable text
/// otherwise.
#[test]
fn bolero_integer_text_reads_match_an_independent_reader() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(512)
        .with_type::<(NumberText, IntegerType)>()
        .for_each(|(number, integer)| {
            let mut text = number.clone();
            text.point = false;
            text.fraction.clear();
            text.exponent = None;
            let text = text.text();
            assert_eq!(
                read_as(&text, *integer),
                reference_integer(&text, integer.range()),
                "{text:?} as {integer:?}"
            );
        });
}

/// Whether an independent pattern recognizes `text` as a float the float reader reads.
fn reads_as_float(text: &str) -> bool {
    let accepted =
        Regex::new(r"^[+-]?(([0-9]+\.?[0-9]*|\.[0-9]+)([eE][+-]?[0-9]+)?|(?i:inf|infinity|nan))$")
            .expect("a valid pattern");
    accepted.is_match(text)
}

/// Every generated decimal text reads as `F64` and `F32` exactly as an independent reader does: the
/// accepted text an independent pattern recognizes, the closest value the standard library's reader
/// reads, bit for bit, and a number that does not fit where that value is an infinity or a zero the
/// text does not write.
#[test]
fn bolero_float_text_reads_match_an_independent_reader() {
    fn check<F>(text: &str, read: Result<F, TextDefect>)
    where
        F: std::str::FromStr + Copy + std::fmt::Debug + Into<f64>,
    {
        if !reads_as_float(text) {
            assert_eq!(
                read.map(Into::into),
                Err(TextDefect::Unreadable),
                "{text:?}"
            );
            return;
        }
        let Ok(reference) = text.parse::<F>() else {
            panic!("the independent reader reads the accepted text {text:?}");
        };
        let reference: f64 = reference.into();
        let writes_nonzero = text
            .split(['e', 'E'])
            .next()
            .is_some_and(|mantissa| mantissa.bytes().any(|byte| (b'1'..=b'9').contains(&byte)));
        if reference.is_infinite() || (reference == 0.0 && writes_nonzero) {
            assert_eq!(
                read.map(Into::into),
                Err(TextDefect::DoesNotFit),
                "{text:?}"
            );
            return;
        }
        let read: f64 = read
            .expect("an accepted text inside the range reads")
            .into();
        assert_eq!(read.to_bits(), reference.to_bits(), "{text:?}");
    }
    bolero::check!()
        .with_iterations(256)
        .with_max_len(512)
        .with_type::<NumberText>()
        .for_each(|number| {
            let text = number.text();
            check::<f64>(&text, f64::read_text(&text));
            check::<f32>(&text, f32::read_text(&text));
        });
}

/// A generated `BOOL` text: `true` or `false` with each letter's case chosen by a mask, or any
/// short text.
#[derive(Debug, Clone, bolero::TypeGenerator)]
enum BooleanText {
    Word { truth: bool, mask: u8 },
    Other(String),
}

impl BooleanText {
    fn text(&self) -> String {
        match self {
            Self::Word { truth, mask } => {
                let word = if *truth { "true" } else { "false" };
                word.chars()
                    .enumerate()
                    .map(|(index, letter)| {
                        if mask >> (index % 8) & 1 == 1 {
                            letter.to_ascii_uppercase()
                        } else {
                            letter
                        }
                    })
                    .collect()
            }
            Self::Other(text) => text.chars().take(16).collect(),
        }
    }
}

/// A generated RFC 3339 date and time: each part kept inside its field's own range, a day that may
/// not exist in its month, a fraction of up to nine digits, `T` or a space, and `Z` or an offset.
#[derive(Debug, Clone, bolero::TypeGenerator)]
struct InstantText {
    year: u16,
    month: u8,
    day: u8,
    hour: u8,
    minute: u8,
    second: u8,
    fraction: Vec<u8>,
    space: bool,
    offset: Option<(bool, u8, u8)>,
}

/// The days from `1970-01-01` to a date of the proleptic Gregorian calendar.
fn days_from_civil(year: i128, month: i128, day: i128) -> i128 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let year_of_era = year - era * 400;
    let month_index = (month + 9) % 12;
    let day_of_year = (153 * month_index + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}

fn days_in_month(year: i128, month: i128) -> i128 {
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    match month {
        2 if leap => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

impl InstantText {
    /// The text, and the count of nanoseconds since `1970-01-01T00:00:00Z` it names computed from
    /// its parts, or `None` for a day its month does not have.
    fn text_and_nanoseconds(&self) -> (String, Option<i128>) {
        let year = i128::from(self.year % 10_000);
        let month = i128::from(self.month % 12) + 1;
        let day = i128::from(self.day % 31) + 1;
        let hour = i128::from(self.hour % 24);
        let minute = i128::from(self.minute % 60);
        let second = i128::from(self.second % 60);
        let digits = self
            .fraction
            .iter()
            .take(9)
            .map(|digit| char::from(b'0' + digit % 10))
            .collect::<String>();
        let mut text = format!(
            "{year:04}-{month:02}-{day:02}{}{hour:02}:{minute:02}:{second:02}",
            if self.space { ' ' } else { 'T' }
        );
        let mut nanoseconds_of_second = 0_i128;
        if !digits.is_empty() {
            text.push('.');
            text.push_str(&digits);
            let scale = 10_i128.pow(9 - u32::try_from(digits.len()).expect("at most nine digits"));
            nanoseconds_of_second = digits.parse::<i128>().expect("digits") * scale;
        }
        let offset_seconds = match self.offset {
            None => {
                text.push('Z');
                0
            }
            Some((negative, hours, minutes)) => {
                let hours = i128::from(hours % 24);
                let minutes = i128::from(minutes % 60);
                let negative = negative && (hours, minutes) != (0, 0);
                text.push_str(&format!(
                    "{}{hours:02}:{minutes:02}",
                    if negative { '-' } else { '+' }
                ));
                let seconds = hours * 3_600 + minutes * 60;
                if negative { -seconds } else { seconds }
            }
        };
        if day > days_in_month(year, month) {
            return (text, None);
        }
        let local =
            days_from_civil(year, month, day) * 86_400 + hour * 3_600 + minute * 60 + second;
        let utc = local - offset_seconds;
        (text, Some(utc * 1_000_000_000 + nanoseconds_of_second))
    }
}

/// Every generated `BOOL` text reads as an independent lowercase comparison says, and every
/// generated RFC 3339 date and time reads as the count of nanoseconds computed from its parts,
/// with a day its month does not have unreadable and an instant outside the signed 64-bit count
/// a `DATETIME` holds a value that does not fit.
#[test]
fn bolero_boolean_and_instant_text_reads_match_an_independent_reader() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(256)
        .with_type::<(BooleanText, InstantText)>()
        .for_each(|(boolean, instant)| {
            let text = boolean.text();
            let expected = match text.to_ascii_lowercase().as_str() {
                "true" => Ok(true),
                "false" => Ok(false),
                _ => Err(TextDefect::Unreadable),
            };
            assert_eq!(bool::read_text(&text), expected, "{text:?}");

            let (text, nanoseconds) = instant.text_and_nanoseconds();
            let expected = match nanoseconds {
                None => Err(TextDefect::Unreadable),
                Some(nanoseconds) => match i64::try_from(nanoseconds) {
                    Ok(nanoseconds) => Ok(nanoseconds),
                    Err(_) => Err(TextDefect::DoesNotFit),
                },
            };
            assert_eq!(
                super::text::Instant::read_text(&text).map(|instant| instant.0),
                expected,
                "{text:?}"
            );
        });
}

/// A generated text that breaks the written form of every reader: a valid number, `BOOL` or
/// instant with one change no reader accepts.
#[derive(Debug, Clone, bolero::TypeGenerator)]
struct MalformedText {
    number: NumberText,
    instant: InstantText,
    change: Change,
    position: u8,
}

#[derive(Debug, Clone, Copy, bolero::TypeGenerator)]
enum Change {
    LeadingSpace,
    TrailingSpace,
    Inserted(u8),
    Doubled,
    Empty,
}

impl Change {
    /// `text` with the change applied at `position`.
    fn apply(self, text: &str, position: u8) -> String {
        const INSERTED: [char; 8] = [',', '_', 'x', ' ', '\n', '#', '\'', '\u{2009}'];
        let mut characters = text.chars().collect::<Vec<_>>();
        let at = usize::from(position) % (characters.len() + 1);
        match self {
            Self::LeadingSpace => characters.insert(0, ' '),
            Self::TrailingSpace => characters.push(' '),
            Self::Inserted(index) => {
                characters.insert(at, INSERTED[usize::from(index) % INSERTED.len()]);
            }
            Self::Doubled => {
                let repeated = characters.clone();
                characters.push('/');
                characters.extend(repeated);
            }
            Self::Empty => characters.clear(),
        }
        characters.into_iter().collect()
    }
}

/// Every generated text that an independent pattern does not recognize as a reader's written form
/// reads as nothing: every integer type, both float types, `BOOL` and `DATETIME` report it
/// unreadable rather than guessing a value.
#[test]
fn bolero_malformed_text_reads_as_nothing() {
    let integer = Regex::new("^[+-]?[0-9]+$").expect("a valid pattern");
    let instant = Regex::new(
        r"^[0-9]{4}-[0-9]{2}-[0-9]{2}[T ][0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?(Z|[+-][0-9]{2}:[0-9]{2})$",
    )
    .expect("a valid pattern");
    bolero::check!()
        .with_iterations(256)
        .with_max_len(512)
        .with_type::<MalformedText>()
        .for_each(|case| {
            let (instant_text, _) = case.instant.text_and_nanoseconds();
            for base in [case.number.text(), instant_text, "true".to_owned()] {
                let text = case.change.apply(&base, case.position);
                if !integer.is_match(&text) {
                    for integer_type in [
                        IntegerType::U8,
                        IntegerType::I8,
                        IntegerType::U32,
                        IntegerType::I64,
                        IntegerType::U64,
                    ] {
                        assert_eq!(
                            read_as(&text, integer_type),
                            Err(TextDefect::Unreadable),
                            "{text:?} as {integer_type:?}"
                        );
                    }
                }
                if !reads_as_float(&text) {
                    assert_eq!(
                        f64::read_text(&text),
                        Err(TextDefect::Unreadable),
                        "{text:?}"
                    );
                    assert_eq!(
                        f32::read_text(&text),
                        Err(TextDefect::Unreadable),
                        "{text:?}"
                    );
                }
                if !matches!(text.to_ascii_lowercase().as_str(), "true" | "false") {
                    assert_eq!(
                        bool::read_text(&text),
                        Err(TextDefect::Unreadable),
                        "{text:?}"
                    );
                }
                if !instant.is_match(&text) {
                    assert_eq!(
                        super::text::Instant::read_text(&text).map(|instant| instant.0),
                        Err(TextDefect::Unreadable),
                        "{text:?}"
                    );
                }
            }
        });
}

/// A generated value of every type `CAST` writes as `STRING`.
#[derive(Debug, Clone, Copy, bolero::TypeGenerator)]
enum WrittenValue {
    Integer(IntegerType, IntegerValue),
    Float64(u64),
    Float32(u32),
    Boolean(bool),
    Instant(i64),
}

/// Every generated number, `BOOL` and `DATETIME` written as `STRING` reads back as exactly the same
/// value, bit for bit for a float and NaN for NaN, so writing text loses nothing.
#[test]
fn bolero_written_values_read_back_unchanged() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(64)
        .with_type::<WrittenValue>()
        .for_each(|value| {
            let input = match *value {
                WrittenValue::Integer(integer, value) => {
                    integer.column(&[Some(value.value(integer))])
                }
                WrittenValue::Float64(bits) => {
                    TypedArray::Float64(Float64Array::from(vec![f64::from_bits(bits)]))
                }
                WrittenValue::Float32(bits) => {
                    TypedArray::Float32(Float32Array::from(vec![f32::from_bits(bits)]))
                }
                WrittenValue::Boolean(truth) => {
                    TypedArray::Boolean(BooleanArray::from(vec![truth]))
                }
                WrittenValue::Instant(nanoseconds) => instants(&[Some(nanoseconds)]),
            };
            let source = RegisterType::from_data_type(&input.data_type())
                .expect("every generated column has a register type");
            let written = convert(&input, RegisterType::Utf8, NonZeroUsize::MIN)
                .expect("every value writes as text");
            assert!(written.failed().is_none(), "writing text fails no value");
            let read = convert(&written.column, source, NonZeroUsize::MIN)
                .expect("text reads as every written type");
            assert!(read.failed().is_none(), "{:?} reads back", written.column);
            match (&input, &read.column) {
                (TypedArray::Float64(before), TypedArray::Float64(after)) => {
                    let (before, after) = (before.value(0), after.value(0));
                    assert!(
                        before.to_bits() == after.to_bits() || before.is_nan() && after.is_nan()
                    );
                }
                (TypedArray::Float32(before), TypedArray::Float32(after)) => {
                    let (before, after) = (before.value(0), after.value(0));
                    assert!(
                        before.to_bits() == after.to_bits() || before.is_nan() && after.is_nan()
                    );
                }
                (before, after) => assert_eq!(before, after),
            }
        });
}

/// A generated operand whose conversion may fail: any short text read as a generated type, or a
/// generated number cast to one.
#[derive(Debug, Clone, bolero::TypeGenerator)]
enum WithheldCase {
    Text(String, NumericTarget),
    Integer(IntegerType, IntegerValue, NumericTarget),
    Float(u64, NumericTarget),
    Instant(i64, IntegerType),
}

/// Every failed conversion of a generated operand names the same operation, failure and type with
/// and without its value, and the reason built without the value is exactly that fixed text, so no
/// error of a sensitive operand holds any part of its value.
#[test]
fn bolero_withheld_errors_never_hold_the_value() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(256)
        .with_type::<WithheldCase>()
        .for_each(|case| {
            let register = |target: NumericTarget| match target {
                NumericTarget::Integer(integer) => integer.register(),
                NumericTarget::Float32 => RegisterType::Float32,
                NumericTarget::Float64 => RegisterType::Float64,
                NumericTarget::Boolean => RegisterType::Boolean,
                NumericTarget::Datetime => RegisterType::Datetime,
            };
            let (input, target) = match case {
                WithheldCase::Text(text, target) => {
                    let text = text.chars().take(80).collect::<String>();
                    (texts(&[Some(&text)]), register(*target))
                }
                WithheldCase::Integer(integer, value, target) => (
                    integer.column(&[Some(value.value(*integer))]),
                    register(*target),
                ),
                WithheldCase::Float(bits, target) => (
                    TypedArray::Float64(Float64Array::from(vec![f64::from_bits(*bits)])),
                    register(*target),
                ),
                WithheldCase::Instant(nanoseconds, integer) => {
                    (instants(&[Some(*nanoseconds)]), integer.register())
                }
            };
            let converted = convert(&input, target, NonZeroUsize::MIN).expect("the pair converts");
            if converted.failed().is_none() {
                return;
            }
            let shown = failure(&input, target, 0, Disclosure::Shown)
                .expect("a failed value has a reason")
                .to_string();
            let withheld = failure(&input, target, 0, Disclosure::Withheld)
                .expect("a failed value has a reason")
                .to_string();
            let type_name = target.plexus_name();
            let templates = [
                "PARSE text is not an integer".to_owned(),
                "PARSE text is not a number".to_owned(),
                "PARSE text is not true or false".to_owned(),
                "PARSE text is not an RFC 3339 date and time".to_owned(),
                format!("PARSE number does not fit {type_name}"),
                format!("PARSE instant does not fit {type_name}"),
                format!("CAST number does not fit {type_name}"),
                format!("CAST number is not a whole number for {type_name}"),
                format!("CAST instant does not fit {type_name}"),
            ];
            assert!(templates.contains(&withheld), "{withheld:?}");
            let prefix = withheld
                .split(" is ")
                .next()
                .and_then(|head| head.split(" does ").next())
                .expect("a reason names its operation and operand");
            assert!(shown.starts_with(prefix), "{shown:?} and {withheld:?}");
            assert_ne!(shown, withheld, "a shown reason holds the value");
        });
}
