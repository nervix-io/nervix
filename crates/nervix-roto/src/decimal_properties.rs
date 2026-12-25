//! Decimal behavior through the compiled Roto entry.
//!
//! Layer: test harness.
//! - **Owns.** Comparing the returned types, values, nulls and row errors with the decimal owner.
//! - **Depends on.** The production UDF executor and the shared decimal value.
//! - **Must not know.** The graph that calls the function or how a side error is delivered.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::panic::AssertUnwindSafe;

use nervix_arbitrary::{Arbitrary, Domain};
use nervix_decimal::{Addition, Multiplication, RoundingRule};
use nervix_models::{DecimalDigits, DecimalType, DecimalValue, DecimalWidth, FieldName, i256};

use super::*;

fn program(
    name: &str,
    arguments: &[(&str, ParseAsType)],
    returns: ParseAsType,
    code: &str,
) -> UdfProgram {
    UdfProgram::new(
        UdfName::parse(name).assured("the property's function names are valid"),
        UdfLanguage::Roto0_13,
        arguments
            .iter()
            .map(|(name, ty)| UdfArgument {
                name: FieldName::parse(name).assured("the property's argument names are valid"),
                ty: ty.clone(),
                optional: true,
            })
            .collect(),
        UdfReturn {
            ty: returns,
            optional: true,
        },
        false,
        code.to_string(),
    )
}

fn compile(programs: impl IntoIterator<Item = UdfProgram>) -> UdfExecutor {
    UdfExecutor::compile_sync(
        programs,
        UdfCompileLimits {
            settings: UdfSettings::default(),
            budget: <nervix_models::UdfCompileBudget as nervix_models::SettingDefinition>::default_value(&()),
        },
        None,
    )
    .assured("the decimal column bridges and methods register and compile")
}

fn evaluate(
    executor: &UdfExecutor,
    name: &str,
    arguments: &[TypedArray],
    rows: usize,
) -> error_stack::Result<InjectedResult, RuntimeError> {
    executor.inject_with_context(
        &FunctionName::Udf(name.to_string()),
        arguments,
        &RowSelection::All(rows),
        (0..7).into(),
        Timestamp::from_unix_nanos(0),
        RowErrorMask::none(rows),
    )
}

fn array(decimal: DecimalType, values: &[Option<DecimalValue>]) -> TypedArray {
    let precision = decimal.precision();
    let scale = i8::try_from(decimal.scale()).assured("the decimal scale is at most 76");
    match decimal.width() {
        DecimalWidth::Bits128 => {
            let unscaled = values.iter().map(|value| {
                value.map(|value| {
                    value
                        .unscaled_i128()
                        .assured("a narrow value fits in 128 bits")
                })
            });
            TypedArray::Decimal128(
                Decimal128Array::from_iter(unscaled)
                    .with_precision_and_scale(precision, scale)
                    .assured("the declared digits fit Decimal128"),
            )
        }
        DecimalWidth::Bits256 => {
            let unscaled = values.iter().map(|value| value.map(DecimalValue::unscaled));
            TypedArray::Decimal256(
                Decimal256Array::from_iter(unscaled)
                    .with_precision_and_scale(precision, scale)
                    .assured("the declared digits fit Decimal256"),
            )
        }
    }
}

fn assert_result(result: InjectedResult, expected: &TypedArray, errors: &[(usize, ErrorCode)]) {
    assert_eq!(
        result.output.to_array_ref().as_ref(),
        expected.to_array_ref().as_ref()
    );
    assert_eq!(
        result
            .side_errors
            .iter()
            .map(|(row, error)| (*row, error.code()))
            .collect::<Vec<_>>(),
        errors,
    );
}

fn binary_program(
    name: &str,
    method: &str,
    left: DecimalType,
    right: DecimalType,
    result: DecimalDigits,
) -> UdfProgram {
    program(
        name,
        &[
            ("left", ParseAsType::Decimal(left)),
            ("right", ParseAsType::Decimal(right)),
        ],
        ParseAsType::Decimal(DecimalType::from(result)),
        &format!(
            "fn {name}(left: DecimalColumn, right: DecimalColumn) -> DecimalColumn {{ \
             left.{method}(right) }}"
        ),
    )
}

fn assert_binary(
    output: InjectedResult,
    digits: DecimalDigits,
    left: &[Option<DecimalValue>],
    right: &[Option<DecimalValue>],
    evaluate: impl Fn(i256, i256) -> Option<i256>,
) {
    let mut errors = Vec::new();
    let values = left
        .iter()
        .zip(right)
        .enumerate()
        .map(
            |(row, (&left, &right))| match evaluate(left?.unscaled(), right?.unscaled()) {
                Some(value) => Some(
                    DecimalValue::new(value, digits)
                        .assured("the owner returned a value of the result digits"),
                ),
                None => {
                    errors.push((row, ErrorCode::Overflow));
                    None
                }
            },
        )
        .collect::<Vec<_>>();
    assert_result(output, &array(DecimalType::from(digits), &values), &errors);
}

#[test]
fn bolero_udf_decimal_columns_follow_the_exact_decimal_owner() {
    let narrow = DecimalType::new(38, 2).assured("38 digits fit Decimal128");
    let wide = DecimalType::new(76, 4).assured("76 digits fit Decimal256");
    let narrow_type = ParseAsType::Decimal(narrow);
    let wide_type = ParseAsType::Decimal(wide);
    let narrow_arg = [("amount", narrow_type.clone())];
    let wide_arg = [("amount", wide_type.clone())];
    let narrow_sum_digits = DecimalDigits::of_sum(narrow.digits(), narrow.digits());
    let mixed_sum_digits = DecimalDigits::of_sum(narrow.digits(), wide.digits());
    let product_digits = DecimalDigits::of_product(narrow.digits(), wide.digits())
        .assured("the product has six fractional places");
    let narrow_add = Addition::<i256>::new(narrow.digits(), narrow.digits());
    let mixed_add = Addition::<i256>::new(narrow.digits(), wide.digits());
    let multiply = Multiplication::<i256>::new(narrow.digits(), wide.digits())
        .assured("the mixed product type exists");
    let executor = AssertUnwindSafe(compile([
        program(
            "narrow_text_roundtrip",
            &narrow_arg,
            narrow_type.clone(),
            "fn narrow_text_roundtrip(amount: DecimalColumn) -> DecimalColumn { \
             amount.text().decimal(38, 2) }",
        ),
        program(
            "wide_text_roundtrip",
            &wide_arg,
            wide_type.clone(),
            "fn wide_text_roundtrip(amount: DecimalColumn) -> DecimalColumn { \
             amount.text().decimal(76, 4) }",
        ),
        program(
            "wide_text",
            &wide_arg,
            ParseAsType::String,
            "fn wide_text(amount: DecimalColumn) -> StringColumn { amount.text() }",
        ),
        program(
            "exact_narrow",
            &wide_arg,
            narrow_type.clone(),
            r#"fn exact_narrow(amount: DecimalColumn) -> DecimalColumn { amount.rescale(38, 2, "exact") }"#,
        ),
        program(
            "round_narrow",
            &wide_arg,
            narrow_type.clone(),
            r#"fn round_narrow(amount: DecimalColumn) -> DecimalColumn { amount.rescale(38, 2, "half_even") }"#,
        ),
        program(
            "negate_wide",
            &wide_arg,
            wide_type.clone(),
            "fn negate_wide(amount: DecimalColumn) -> DecimalColumn { amount.neg() }",
        ),
        program(
            "mixed_less",
            &[("left", narrow_type), ("right", wide_type)],
            ParseAsType::Bool,
            "fn mixed_less(left: DecimalColumn, right: DecimalColumn) -> BoolColumn { \
             left.lt(right) }",
        ),
        binary_program("narrow_add", "add", narrow, narrow, narrow_sum_digits),
        binary_program("mixed_add", "add", narrow, wide, mixed_sum_digits),
        binary_program("mixed_sub", "sub", narrow, wide, mixed_sum_digits),
        binary_program("mixed_mul", "mul", narrow, wide, product_digits),
    ]));

    bolero::check!()
        .with_iterations(128)
        .with_max_len(2048)
        .for_each(|bytes| {
            let mut values = Arbitrary::new(bytes, Domain::Vocabulary);
            let rows = values.entropy().count(16);
            let small_values = (0..rows)
                .map(|_| (!values.entropy().flag()).then(|| values.decimal_value(narrow)))
                .collect::<Vec<_>>();
            let wide_values = (0..rows)
                .map(|_| (!values.entropy().flag()).then(|| values.decimal_value(wide)))
                .collect::<Vec<_>>();
            let small_input = array(narrow, &small_values);
            let wide_input = array(wide, &wide_values);
            let invoke = |name, inputs: &[TypedArray]| {
                evaluate(&executor, name, inputs, rows).assured("decimal refusals name their row")
            };
            for (name, input) in [
                ("narrow_text_roundtrip", &small_input),
                ("wide_text_roundtrip", &wide_input),
            ] {
                assert_result(invoke(name, std::slice::from_ref(input)), input, &[]);
            }
            let text = StringArray::from_iter(
                wide_values
                    .iter()
                    .map(|value| value.map(|value| value.to_string())),
            );
            let wide_arguments = std::slice::from_ref(&wide_input);
            assert_result(
                invoke("wide_text", wide_arguments),
                &TypedArray::Utf8(text),
                &[],
            );
            let negated = wide_values
                .iter()
                .map(|value| {
                    value.map(|value| {
                        let text = value.to_string();
                        let opposite = match text.strip_prefix('-') {
                            Some(absolute) => absolute.to_string(),
                            None => format!("-{text}"),
                        };
                        DecimalValue::read(&opposite, wide.digits())
                            .assured("changing the sign preserves the magnitude and scale")
                    })
                })
                .collect::<Vec<_>>();
            assert_result(
                invoke("negate_wide", wide_arguments),
                &array(wide, &negated),
                &[],
            );
            let mut errors = Vec::new();
            let narrowed = wide_values
                .iter()
                .enumerate()
                .map(|(row, value)| match (*value)?.rescale(narrow.digits()) {
                    Ok(value) => Some(value),
                    Err(refusal) => {
                        use nervix_models::DecimalRescaleRefusal;

                        let code = match refusal {
                            DecimalRescaleRefusal::LostDigit { .. } => ErrorCode::CastFailed,
                            DecimalRescaleRefusal::TooManyDigits { .. } => ErrorCode::Overflow,
                        };
                        errors.push((row, code));
                        None
                    }
                })
                .collect::<Vec<_>>();
            assert_result(
                invoke("exact_narrow", wide_arguments),
                &array(narrow, &narrowed),
                &errors,
            );
            errors.clear();
            let rounded = wide_values
                .iter()
                .enumerate()
                .map(|(row, value)| {
                    match (*value)?.rescale_rounded(narrow.digits(), RoundingRule::HalfToEven) {
                        Ok(value) => Some(value),
                        Err(_) => {
                            errors.push((row, ErrorCode::Overflow));
                            None
                        }
                    }
                })
                .collect::<Vec<_>>();
            assert_result(
                invoke("round_narrow", wide_arguments),
                &array(narrow, &rounded),
                &errors,
            );
            assert_binary(
                invoke("narrow_add", &[small_input.clone(), small_input.clone()]),
                narrow_sum_digits,
                &small_values,
                &small_values,
                |left, right| narrow_add.sum(left, right),
            );
            let mixed_inputs = [small_input, wide_input];
            assert_binary(
                invoke("mixed_add", &mixed_inputs),
                mixed_sum_digits,
                &small_values,
                &wide_values,
                |left, right| mixed_add.sum(left, right),
            );
            assert_binary(
                invoke("mixed_sub", &mixed_inputs),
                mixed_sum_digits,
                &small_values,
                &wide_values,
                |left, right| mixed_add.difference(left, right),
            );
            assert_binary(
                invoke("mixed_mul", &mixed_inputs),
                product_digits,
                &small_values,
                &wide_values,
                |left, right| multiply.product(left, right),
            );
            let compared = BooleanArray::from_iter(
                small_values
                    .iter()
                    .zip(&wide_values)
                    .map(|(left, right)| Some(left.as_ref()?.compare(right.as_ref()?).is_lt())),
            );
            assert_result(
                invoke("mixed_less", &mixed_inputs),
                &TypedArray::Boolean(compared),
                &[],
            );
        });
}

#[test]
fn decimal_rounding_names_agree_on_signs_ties_and_row_overflow() {
    let source = DecimalType::new(6, 3).assured("the source amounts use three decimal places");
    let target = DecimalType::new(4, 2).assured("the result amounts use two decimal places");
    let input = TypedArray::Decimal128(
        Decimal128Array::from(vec![
            Some(1235),
            Some(1245),
            Some(-1235),
            Some(-1245),
            Some(99_995),
            None,
            Some(7100),
        ])
        .with_precision_and_scale(6, 3)
        .assured("the source array has the declared digits"),
    );
    let cases = [
        (
            "round_upward",
            "up",
            [
                Some(124),
                Some(125),
                Some(-123),
                Some(-124),
                None,
                None,
                Some(710),
            ],
        ),
        (
            "round_downward",
            "down",
            [
                Some(123),
                Some(124),
                Some(-124),
                Some(-125),
                Some(9999),
                None,
                Some(710),
            ],
        ),
        (
            "round_toward_zero",
            "toward_zero",
            [
                Some(123),
                Some(124),
                Some(-123),
                Some(-124),
                Some(9999),
                None,
                Some(710),
            ],
        ),
        (
            "round_half_away",
            "half_away_from_zero",
            [
                Some(124),
                Some(125),
                Some(-124),
                Some(-125),
                None,
                None,
                Some(710),
            ],
        ),
        (
            "round_half_even",
            "half_even",
            [
                Some(124),
                Some(124),
                Some(-124),
                Some(-124),
                None,
                None,
                Some(710),
            ],
        ),
    ];
    let executor = compile(cases.iter().map(|(name, mode, _)| {
        program(
            name,
            &[("amount", ParseAsType::Decimal(source))],
            ParseAsType::Decimal(target),
            &format!(
                "fn {name}(amount: DecimalColumn) -> DecimalColumn {{ amount.rescale(4, 2, \
                 {mode:?}) }}"
            ),
        )
    }));
    for (name, _, values) in cases {
        let errors = values[4].is_none().then_some((4, ErrorCode::Overflow));
        let output = evaluate(&executor, name, std::slice::from_ref(&input), values.len())
            .assured("a value that rounds past the precision fails only its row");
        let expected = TypedArray::Decimal128(
            Decimal128Array::from(values.to_vec())
                .with_precision_and_scale(4, 2)
                .assured("the expected values have the declared result digits"),
        );
        assert_result(output, &expected, errors.as_slice());
    }
}

#[test]
fn decimal_text_refusals_keep_other_values_and_nulls() {
    let narrow = DecimalType::new(5, 2).assured("the declared digits describe an exact price");
    let executor = compile([program(
        "read_prices",
        &[("amount", ParseAsType::String)],
        ParseAsType::Decimal(narrow),
        "fn read_prices(amount: StringColumn) -> DecimalColumn { amount.decimal(5, 2) }",
    )]);
    let output = evaluate(
        &executor,
        "read_prices",
        &[TypedArray::Utf8(StringArray::from(vec![
            Some("19.99"),
            Some("invalid"),
            Some("1000.00"),
            Some("1.001"),
            None,
        ]))],
        5,
    )
    .assured("refusing a value does not fail the call");
    let expected = Decimal128Array::from(vec![Some(1_999), None, None, None, None])
        .with_precision_and_scale(5, 2)
        .assured("the expected Arrow result has the declared digits");
    assert_result(
        output,
        &TypedArray::Decimal128(expected),
        &[
            (1, ErrorCode::CastFailed),
            (2, ErrorCode::Overflow),
            (3, ErrorCode::CastFailed),
        ],
    );
}

#[test]
fn a_decimal_call_requires_valid_digits_and_the_declared_return_type() {
    let input_type = DecimalType::new(5, 2).assured("the declared input is a price");
    let return_type = DecimalType::new(7, 2).assured("the declared result is a larger price");
    let fractional = DecimalType::new(25, 20).assured("the example operand is a narrow decimal");
    let executor = compile([
        program(
            "invalid_digits",
            &[("amount", ParseAsType::String)],
            ParseAsType::Decimal(return_type),
            "fn invalid_digits(amount: StringColumn) -> DecimalColumn { amount.decimal(0, \
             0).neg() }",
        ),
        program(
            "keep_input_digits",
            &[("amount", ParseAsType::Decimal(input_type))],
            ParseAsType::Decimal(return_type),
            "fn keep_input_digits(amount: DecimalColumn) -> DecimalColumn { amount }",
        ),
        program(
            "invalid_rounding",
            &[("amount", ParseAsType::Decimal(input_type))],
            ParseAsType::Decimal(input_type),
            r#"fn invalid_rounding(amount: DecimalColumn) -> DecimalColumn { amount.rescale(5, 2, "nearest") }"#,
        ),
        binary_program(
            "invalid_product",
            "mul",
            fractional,
            fractional,
            fractional.digits(),
        ),
    ]);
    let invalid_configuration = evaluate(
        &executor,
        "invalid_digits",
        &[TypedArray::Utf8(StringArray::from(vec!["19.99"]))],
        1,
    )
    .expect_err("a scalar request for zero total digits fails the call");
    assert!(matches!(
        invalid_configuration.current_context(),
        RuntimeError::InjectedFunctionFailed { message, .. }
            if message.contains("invalid decimal digits")
    ));

    let value = DecimalValue::read("19.99", input_type.digits())
        .assured("the example price fits the input digits");
    let input = array(input_type, &[Some(value)]);
    let invalid_rounding = evaluate(
        &executor,
        "invalid_rounding",
        std::slice::from_ref(&input),
        1,
    )
    .expect_err("an unsupported rounding mode fails the call");
    assert!(matches!(
        invalid_rounding.current_context(),
        RuntimeError::InjectedFunctionFailed { message, .. }
            if message.contains("unsupported rounding mode \"nearest\"")
    ));
    let value = DecimalValue::read("0.125", fractional.digits())
        .assured("the example fraction fits its declared digits");
    let fractional_input = array(fractional, &[Some(value)]);
    let invalid_product = evaluate(
        &executor,
        "invalid_product",
        &[fractional_input.clone(), fractional_input],
        1,
    )
    .expect_err("the operands' scales exceed the narrow product's limit");
    assert!(matches!(
        invalid_product.current_context(),
        RuntimeError::InjectedFunctionFailed { message, .. }
            if message.contains("the product has 40 digits after the point")
    ));
    let wrong_return = evaluate(&executor, "keep_input_digits", &[input], 1)
        .expect_err("the returned column has different digits from the signature");
    assert!(matches!(
        wrong_return.current_context(),
        RuntimeError::InvalidInjectedResult {
            expected_type: DataType::Decimal128(7, 2),
            actual_type: DataType::Decimal128(5, 2),
            ..
        }
    ));
}
