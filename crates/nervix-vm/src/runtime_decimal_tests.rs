//! Execution tests for `DECIMAL` values: comparison of decimals of any digits, the conditional and
//! type-generic forms of one exact type, ranges and sets, the list functions, and the conversions,
//! operators and functions a decimal does not take.
//!
//! Layer: test harness.
//!
//! - **Owns.** The value and the null of every row a `DECIMAL` expression computes from Plexus
//!   source, and the statement refusals of what a decimal does not take.
//! - **Depends on.** The Plexus parser, the VM frontend, compiler and runtime entry points.
//! - **Must not know.** How the comparison kernel walks its Arrow buffers.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use arrow_array::{
    Array as _, Decimal128Array, Decimal256Array, Float64Array, ListArray, StringArray,
    builder::{Decimal128Builder, ListBuilder},
    cast::AsArray as _,
    types::Decimal128Type,
};
use arrow_schema::{DataType, Field, Schema};
use nervix_models::i256;
use nervix_primitives::sync::StdArc;

use super::execute_program_sync;
use crate::{
    CompileBinding, CompiledProgram, SemanticScopePolicy, TypedArray, TypedBatch,
    compile_program_for_bindings, lower_declared_route_construction,
};

fn price() -> DataType {
    DataType::Decimal128(10, 2)
}

fn wide() -> DataType {
    DataType::Decimal256(40, 4)
}

fn coarse() -> DataType {
    DataType::Decimal128(5, 1)
}

fn prices() -> DataType {
    DataType::List(StdArc::new(Field::new("item", price(), false)))
}

fn field(name: &str, data_type: DataType) -> Field {
    Field::new(name, data_type, true)
}

/// Compiles `source` over `input` into `outputs`, or returns the message of the stage that
/// refused it: lowering, which reads the Plexus, or compilation, which types it.
pub(super) fn compile(
    source: &str,
    input: &StdArc<Schema>,
    outputs: Vec<Field>,
) -> Result<CompiledProgram, String> {
    let construction =
        nervix_plexus::parse_route_construction(source).map_err(|error| error.to_string())?;
    let mut fields = input
        .fields()
        .iter()
        .map(|field| field.as_ref().clone())
        .collect::<Vec<_>>();
    fields.extend(outputs);
    let output = StdArc::new(Schema::new(fields));
    let program = lower_declared_route_construction(
        &construction,
        SemanticScopePolicy::read_write("input", "input"),
        &output,
    )
    .map_err(|error| error.to_string())?;
    compile_program_for_bindings(
        &program,
        output,
        [CompileBinding::writable("input", input.clone())],
    )
    .map_err(|error| format!("{error:#}"))
}

pub(super) fn column<'a>(batch: &'a TypedBatch, name: &str) -> &'a TypedArray {
    let index = batch
        .schema()
        .index_of(name)
        .expect("the output column must exist");
    batch.column(index)
}

fn flags(batch: &TypedBatch, name: &str) -> Vec<Option<bool>> {
    let TypedArray::Boolean(values) = column(batch, name) else {
        panic!("{name} must be a BOOL column");
    };
    values.iter().collect()
}

/// The unscaled values of a column of `DECIMAL<10, 2>`, and its type.
fn hundredths(batch: &TypedBatch, name: &str) -> Vec<Option<i128>> {
    let TypedArray::Decimal128(values) = column(batch, name) else {
        panic!("{name} must be a 128-bit DECIMAL column");
    };
    assert_eq!(values.data_type(), &price(), "{name} keeps its digits");
    values.iter().collect()
}

fn decimal128(values: Vec<Option<i128>>, data_type: DataType) -> Decimal128Array {
    Decimal128Array::from(values).with_data_type(data_type)
}

fn decimal256(values: Vec<Option<i128>>, data_type: DataType) -> Decimal256Array {
    Decimal256Array::from(
        values
            .into_iter()
            .map(|value| value.map(i256::from_i128))
            .collect::<Vec<_>>(),
    )
    .with_data_type(data_type)
}

/// Prices in hundredths, the same numbers in ten-thousandths of a wide decimal, a coarse decimal of
/// tenths, and a second price in hundredths:
///
/// | row | price  | wide     | coarse | other  |
/// | --- | ------ | -------- | ------ | ------ |
/// | 0   | 19.90  | 19.9000  | 19.9   | 5.00   |
/// | 1   | -0.05  | -0.0500  | -0.1   | -0.05  |
/// | 2   | null   | null     | 1.0    | null   |
/// | 3   | 0.00   | 0.0001   | 0.0    | 7.25   |
fn price_batch(input: &StdArc<Schema>) -> TypedBatch {
    TypedBatch::try_new(
        input.clone(),
        vec![
            TypedArray::Decimal128(decimal128(
                vec![Some(1_990), Some(-5), None, Some(0)],
                price(),
            )),
            TypedArray::Decimal256(decimal256(
                vec![Some(199_000), Some(-500), None, Some(1)],
                wide(),
            )),
            TypedArray::Decimal128(decimal128(
                vec![Some(199), Some(-1), Some(10), Some(0)],
                coarse(),
            )),
            TypedArray::Decimal128(decimal128(
                vec![Some(500), Some(-5), None, Some(725)],
                price(),
            )),
        ],
    )
    .expect("the batch must build")
}

fn price_schema() -> StdArc<Schema> {
    StdArc::new(Schema::new(vec![
        field("price", price()),
        field("wide", wide()),
        field("coarse", coarse()),
        field("other", price()),
    ]))
}

#[test]
fn exact_decimal_constants_execute_in_comparisons_sets_and_conditional_arms() {
    let input = price_schema();
    let compiled = compile(
        "SET above = input.price > PARSE::<DECIMAL<10, 2>>('0'), selected = CASE WHEN input.price \
         IN (PARSE::<DECIMAL<40, 4>>('19.9000'), TRY_PARSE::<DECIMAL<10, 2>>('1e2')) THEN \
         PARSE('2.50') ELSE input.price END, exact_wide = PARSE('1234567890123456.7800'), absent \
         = TRY_PARSE('1e2')",
        &input,
        vec![
            field("above", DataType::Boolean),
            field("selected", price()),
            field("exact_wide", wide()),
            field("absent", price()),
        ],
    )
    .expect("decimal constants compile across scalar contexts");
    let output =
        execute_program_sync(&compiled, &price_batch(&input)).expect("execution must succeed");
    assert_eq!(
        flags(&output, "above"),
        [Some(true), Some(false), None, Some(false)]
    );
    assert_eq!(
        hundredths(&output, "selected"),
        [Some(250), Some(-5), Some(250), Some(0)]
    );
    assert_eq!(hundredths(&output, "absent"), [None; 4]);
    let actual = column(&output, "exact_wide")
        .as_decimal256()
        .expect("a wide decimal column");
    assert_eq!(
        actual,
        &decimal256(vec![Some(12_345_678_901_234_567_800); 4], wide())
    );
}

#[test]
fn decimals_of_any_digits_compare_by_their_numbers() {
    let input = price_schema();
    let compiled = compile(
        "SET equal = input.price = input.wide, unequal = input.price != input.coarse, greater = \
         input.price > input.coarse, at_most = input.wide <= input.price, differs = input.price \
         IS DISTINCT FROM input.wide, same = input.price IS NOT DISTINCT FROM input.other, within \
         = input.price BETWEEN input.coarse AND input.wide, below = input.coarse < input.wide, \
         none = input.price IN (), only_null = input.price IN (NULL)",
        &input,
        vec![
            field("equal", DataType::Boolean),
            field("unequal", DataType::Boolean),
            field("greater", DataType::Boolean),
            field("at_most", DataType::Boolean),
            field("differs", DataType::Boolean),
            field("same", DataType::Boolean),
            field("within", DataType::Boolean),
            field("below", DataType::Boolean),
            field("none", DataType::Boolean),
            field("only_null", DataType::Boolean),
        ],
    )
    .expect("two decimals of any digits compare");
    let output =
        execute_program_sync(&compiled, &price_batch(&input)).expect("execution must succeed");
    // 19.90 equals 19.9000, -0.05 equals -0.0500, two nulls are equal, 0.00 is not 0.0001.
    assert_eq!(
        flags(&output, "equal"),
        [Some(true), Some(true), Some(true), Some(false)]
    );
    assert_eq!(
        flags(&output, "unequal"),
        [Some(false), Some(true), Some(true), Some(false)]
    );
    assert_eq!(
        flags(&output, "greater"),
        [Some(false), Some(true), None, Some(false)]
    );
    assert_eq!(
        flags(&output, "at_most"),
        [Some(true), Some(true), None, Some(false)]
    );
    assert_eq!(
        flags(&output, "differs"),
        [Some(false), Some(false), Some(false), Some(true)]
    );
    assert_eq!(
        flags(&output, "same"),
        [Some(false), Some(true), Some(true), Some(false)]
    );
    assert_eq!(
        flags(&output, "within"),
        [Some(true), Some(true), None, Some(true)]
    );
    assert_eq!(
        flags(&output, "below"),
        [Some(false), Some(true), None, Some(true)]
    );
    assert_eq!(flags(&output, "none"), [Some(false); 4]);
    assert_eq!(
        flags(&output, "only_null"),
        [Some(false), Some(false), Some(true), Some(false)]
    );
}

#[test]
fn the_conditional_and_type_generic_forms_take_one_exact_decimal_type() {
    let input = price_schema();
    let compiled = compile(
        "SET chosen = CASE WHEN input.price > input.other THEN input.price ELSE input.other END, \
         conditional = IF input.price < input.coarse THEN input.price ELSE input.other END, \
         fallback = coalesce(input.price, input.other), unless = nullif(input.price, \
         input.other), most = greatest(input.price, input.other), fewest = least(input.price, \
         input.other), clamped = clamp(input.price, input.other, input.other), unchanged = \
         CAST::<DECIMAL<10, 2>>(input.price), absent = is_null(input.price)",
        &input,
        vec![
            field("chosen", price()),
            field("conditional", price()),
            field("fallback", price()),
            field("unless", price()),
            field("most", price()),
            field("fewest", price()),
            field("clamped", price()),
            field("unchanged", price()),
            field("absent", DataType::Boolean),
        ],
    )
    .expect("every form takes one exact DECIMAL type");
    let output =
        execute_program_sync(&compiled, &price_batch(&input)).expect("execution must succeed");
    assert_eq!(
        hundredths(&output, "chosen"),
        [Some(1_990), Some(-5), None, Some(725)]
    );
    assert_eq!(
        hundredths(&output, "conditional"),
        [Some(500), Some(-5), None, Some(725)]
    );
    assert_eq!(
        hundredths(&output, "fallback"),
        [Some(1_990), Some(-5), None, Some(0)]
    );
    assert_eq!(
        hundredths(&output, "unless"),
        [Some(1_990), None, None, Some(0)]
    );
    assert_eq!(
        hundredths(&output, "most"),
        [Some(1_990), Some(-5), None, Some(725)]
    );
    assert_eq!(
        hundredths(&output, "fewest"),
        [Some(500), Some(-5), None, Some(0)]
    );
    assert_eq!(
        hundredths(&output, "clamped"),
        [Some(500), Some(-5), None, Some(725)]
    );
    assert_eq!(
        hundredths(&output, "unchanged"),
        [Some(1_990), Some(-5), None, Some(0)]
    );
    assert_eq!(
        flags(&output, "absent"),
        [Some(false), Some(false), Some(true), Some(false)]
    );
}

fn list_batch(input: &StdArc<Schema>) -> TypedBatch {
    let mut builder = ListBuilder::new(Decimal128Builder::new().with_data_type(price()))
        .with_field(Field::new("item", price(), false));
    builder.values().append_slice(&[1_990, -5, 725]);
    builder.append(true);
    builder.append(true);
    builder.append(false);
    let listed: ListArray = builder.finish();
    TypedBatch::try_new(
        input.clone(),
        vec![
            TypedArray::Generic(StdArc::new(listed)),
            TypedArray::Decimal128(decimal128(vec![Some(725), Some(0), None], price())),
        ],
    )
    .expect("the batch must build")
}

/// The unscaled elements of each row of a list of `DECIMAL<10, 2>`, or `None` for a null row.
fn listed_hundredths(batch: &TypedBatch, name: &str) -> Vec<Option<Vec<i128>>> {
    let array = column(batch, name).to_array_ref();
    array
        .as_list::<i32>()
        .iter()
        .map(|row| row.map(|values| values.as_primitive::<Decimal128Type>().values().to_vec()))
        .collect()
}

#[test]
fn decimal_lists_take_the_type_generic_list_functions() {
    let input = StdArc::new(Schema::new(vec![
        field("prices", prices()),
        field("price", price()),
    ]));
    let compiled = compile(
        "SET lowest = min(input.prices), highest = max(input.prices), head = first(input.prices), \
         tail = last(input.prices), size = count(input.prices), has = contains(input.prices, \
         input.price), copied = input.prices",
        &input,
        vec![
            field("lowest", price()),
            field("highest", price()),
            field("head", price()),
            field("tail", price()),
            field("size", DataType::Int64),
            field("has", DataType::Boolean),
            field("copied", prices()),
        ],
    )
    .expect("the type-generic list functions take a list of decimals");
    let output =
        execute_program_sync(&compiled, &list_batch(&input)).expect("execution must succeed");
    assert_eq!(hundredths(&output, "lowest"), [Some(-5), None, None]);
    assert_eq!(hundredths(&output, "highest"), [Some(1_990), None, None]);
    assert_eq!(hundredths(&output, "head"), [Some(1_990), None, None]);
    assert_eq!(hundredths(&output, "tail"), [Some(725), None, None]);
    assert_eq!(
        listed_hundredths(&output, "copied"),
        [Some(vec![1_990, -5, 725]), Some(vec![]), None]
    );
    let TypedArray::Boolean(has) = column(&output, "has") else {
        panic!("contains answers a BOOL");
    };
    assert!(has.value(0));
    assert!(!has.value(1));
}

/// Compiles `source` over a price, a wide decimal, a float and a list of prices into one output of
/// `output`, and returns the refusal.
fn refusal(source: &str, output: DataType) -> String {
    let input = StdArc::new(Schema::new(vec![
        field("price", price()),
        field("wide", wide()),
        field("fine", DataType::Decimal128(38, 20)),
        field("amount", DataType::Float64),
        field("count", DataType::Int64),
        field("prices", prices()),
        field("text", DataType::Utf8),
    ]));
    match compile(source, &input, vec![field("result", output)]) {
        Ok(_) => panic!("{source} compiled"),
        Err(message) => message,
    }
}

#[test]
fn an_operator_refuses_a_decimal_beside_another_kind_of_number() {
    let advice = "a DECIMAL combines only with a DECIMAL, so convert the other number with \
                  CAST::<DECIMAL<p, s>>(...), or write a constant as PARSE::<DECIMAL<p, s>>('...')";
    for source in [
        "SET result = input.price + input.count",
        "SET result = input.count - input.price",
        "SET result = input.price * input.amount",
        "SET result = input.amount / input.wide",
        "SET result = input.price % 2",
        "SET result = input.price * 1.1",
        "SET result = 2 * input.price",
    ] {
        let message = refusal(source, price());
        assert!(
            message.contains("requires matching operand types") && message.contains(advice),
            "{source}: {message}"
        );
    }
    for source in [
        "SET result = input.price > input.amount",
        "SET result = input.count = input.price",
        "SET result = input.wide IS DISTINCT FROM input.count",
    ] {
        let message = refusal(source, DataType::Boolean);
        assert!(
            message.contains("requires matching operand types") && message.contains(advice),
            "{source}: {message}"
        );
    }
}

#[test]
fn a_decimal_is_refused_where_nothing_calculates_with_it() {
    for (source, output, expected) in [
        (
            "SET result = input.fine * input.fine",
            price(),
            "the product has 40 digits after the point, and a result of these operands holds at \
             most 38",
        ),
        (
            "SET result = input.price + input.text",
            price(),
            "binary operator Add requires matching operand types, found Decimal128(10, 2) and Utf8",
        ),
        (
            "SET result = bitwise_and(input.price, input.price)",
            price(),
            "requires integer input",
        ),
        (
            "SET result = bitwise_not(input.price)",
            price(),
            "requires integer input",
        ),
        (
            "SET result = shift_left(input.price, 1)",
            price(),
            "requires integer input",
        ),
        (
            "SET result = bit_count(input.price)",
            DataType::Int64,
            "requires integer input",
        ),
        (
            "SET result = to_hex(input.price)",
            DataType::Utf8,
            "function 'to_hex' requires",
        ),
        (
            "SET result = is_nan(input.price)",
            DataType::Boolean,
            "requires floating-point input",
        ),
        (
            "SET result = is_finite(input.wide)",
            DataType::Boolean,
            "requires floating-point input",
        ),
        (
            "SET result = round(input.price, input.price)",
            price(),
            "requires integer input",
        ),
        (
            "SET result = sum::<I64>(input.prices)",
            DataType::Int64,
            "requires numeric input",
        ),
        (
            "SET result = mean::<F64>(input.prices)",
            DataType::Float64,
            "requires numeric input",
        ),
        (
            "SET result = list_add(input.prices, input.prices)",
            prices(),
            "numeric",
        ),
        (
            "SET result = list_add_scalar(input.prices, input.price)",
            prices(),
            "numeric",
        ),
        (
            "SET result = list_mul(input.prices, input.prices)",
            prices(),
            "numeric",
        ),
        ("SET result = list_abs(input.prices)", prices(), "numeric"),
        (
            "SET result = list_quantile(input.prices, 0.5)",
            price(),
            "numeric",
        ),
        (
            "SET result = input.price = 1",
            DataType::Boolean,
            "Use PARSE::<DECIMAL<10, 2>>('<original digits>')",
        ),
        (
            "SET result = input.price < 19.99",
            DataType::Boolean,
            "Use PARSE::<DECIMAL<10, 2>>('<original digits>')",
        ),
        (
            "SET result = 19.99 > input.price",
            DataType::Boolean,
            "Use PARSE::<DECIMAL<10, 2>>('<original digits>')",
        ),
        (
            "SET result = input.price BETWEEN 1 AND input.wide",
            DataType::Boolean,
            "one exact type",
        ),
        (
            "SET result = input.price IN (1)",
            DataType::Boolean,
            "IN set element 1 has type",
        ),
        (
            "SET result = greatest(input.price, input.wide)",
            price(),
            "requires matching operand types",
        ),
        (
            "SET result = coalesce(input.price, input.wide)",
            price(),
            "requires matching operand types",
        ),
    ] {
        let message = refusal(source, output);
        assert!(message.contains(expected), "{source}: {message}");
    }
}

#[test]
fn json_value_reads_both_decimal_widths_from_the_written_digits() {
    let input = StdArc::new(Schema::new(vec![field("text", DataType::Utf8)]));
    let compiled = compile(
        "SET result = JSON_VALUE::<DECIMAL<10, 2>>(input.text, '$.price'), wide_result = \
         JSON_VALUE::<DECIMAL<40, 4>>(input.text, '$.wide'), possible = \
         TRY_JSON_VALUE::<DECIMAL<10, 2>>(input.text, '$.possible')",
        &input,
        vec![
            field("result", price()),
            field("wide_result", wide()),
            field("possible", price()),
        ],
    )
    .expect("each JSON read has a decimal target");
    let batch = TypedBatch::try_new(
        input,
        vec![TypedArray::Utf8(StringArray::from(vec![
            r#"{"price":19.9,"wide":999999999999999999999999999999999999.1234,"possible":19.999}"#,
            r#"{"price":-0.05,"wide":0.0,"possible":1.99e1}"#,
        ]))],
    )
    .expect("the input contains one text column");
    let output = execute_program_sync(&compiled, &batch).expect("the JSON reads must run");
    assert_eq!(hundredths(&output, "result"), [Some(1_990), Some(-5)]);
    assert_eq!(hundredths(&output, "possible"), [None, Some(1_990)]);
    let TypedArray::Decimal256(values) = column(&output, "wide_result") else {
        panic!("the wide read produces a Decimal256 value");
    };
    let exact = "9999999999999999999999999999999999991234"
        .parse::<i256>()
        .expect("the exact coefficient fits Decimal256");
    assert_eq!(values.data_type(), &wide());
    assert_eq!(values.values().as_ref(), &[exact, i256::ZERO]);
}

#[test]
fn a_float_compared_with_a_float_stays_untouched_beside_decimals() {
    // A float column beside decimal ones keeps its own comparison.
    let input = StdArc::new(Schema::new(vec![
        field("price", price()),
        field("amount", DataType::Float64),
    ]));
    let compiled = compile(
        "SET above = input.amount > 1.5",
        &input,
        vec![field("above", DataType::Boolean)],
    )
    .expect("a float compares with a float");
    let batch = TypedBatch::try_new(
        input.clone(),
        vec![
            TypedArray::Decimal128(decimal128(vec![Some(1), Some(2)], price())),
            TypedArray::Float64(Float64Array::from(vec![Some(2.0), Some(1.0)])),
        ],
    )
    .expect("the batch must build");
    let output = execute_program_sync(&compiled, &batch).expect("execution must succeed");
    assert_eq!(flags(&output, "above"), [Some(true), Some(false)]);
}
