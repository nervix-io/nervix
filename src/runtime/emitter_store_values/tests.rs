use arrow_array::{
    ArrayRef, Float64Array, Int64Array, NullArray, RecordBatch, TimestampNanosecondArray,
    UInt64Array,
    builder::{FixedSizeListBuilder, ListBuilder, TimestampNanosecondBuilder},
};
use arrow_schema::{DataType, Field, Schema};
use nervix_models::{MONGODB_STORE_ENCODINGS, MYSQL_STORE_ENCODINGS, POSTGRES_STORE_ENCODINGS};
use nervix_primitives::sync::StdArc;

use super::*;

fn batch(columns: Vec<(&str, ArrayRef)>) -> RecordBatch {
    let fields: Vec<Field> = columns
        .iter()
        .map(|(name, array)| Field::new(*name, array.data_type().clone(), true))
        .collect();
    let arrays: Vec<ArrayRef> = columns.into_iter().map(|(_, array)| array).collect();
    RecordBatch::try_new(StdArc::new(Schema::new(fields)), arrays)
        .assured("each test column holds the same number of rows")
}

fn refused_rows(checks: &StoreValueChecks, batch: &RecordBatch) -> Vec<(usize, String)> {
    let mut refused = Vec::new();
    for row in 0..batch.num_rows() {
        let Some(error) = checks.refusal(batch, row, Timestamp::from_unix_nanos(0)) else {
            continue;
        };
        assert_eq!(error.class, RejectedErrorClass::Validation);
        assert_eq!(error.operation, MessageErrorOperation::Values);
        let field = error
            .fields
            .iter()
            .next()
            .assured("a refusal names its field")
            .as_str()
            .to_owned();
        refused.push((row, field));
    }
    refused
}

#[test]
fn a_column_whose_store_holds_every_value_of_its_type_needs_no_check() {
    let mapped = batch(vec![
        ("ratio", StdArc::new(Float64Array::from(vec![f64::NAN]))),
        ("count", StdArc::new(Int64Array::from(vec![i64::MIN]))),
    ]);
    let checks = StoreValueChecks::decide(
        "POSTGRES",
        "postgres",
        Some(&POSTGRES_STORE_ENCODINGS),
        mapped.schema().as_ref(),
    );
    assert!(checks.is_empty());
    let protocol = StoreValueChecks::decide("OTEL", "otel", None, mapped.schema().as_ref());
    assert!(protocol.is_empty());
}

#[test]
fn a_non_finite_float_is_refused_where_the_store_holds_none_naming_its_field_not_its_value() {
    let mapped = batch(vec![
        (
            "ratio",
            StdArc::new(Float64Array::from(vec![
                Some(1.5),
                Some(f64::NAN),
                None,
                Some(f64::NEG_INFINITY),
            ])),
        ),
        ("count", StdArc::new(Int64Array::from(vec![1, 2, 3, 4]))),
    ]);
    let checks = StoreValueChecks::decide(
        "MYSQL",
        "mysql",
        Some(&MYSQL_STORE_ENCODINGS),
        mapped.schema().as_ref(),
    );
    assert_eq!(
        refused_rows(&checks, &mapped),
        [(1, "mysql.ratio".to_owned()), (3, "mysql.ratio".to_owned())]
    );
    let error = checks
        .refusal(&mapped, 1, Timestamp::from_unix_nanos(0))
        .assured("row 1 holds a NaN");
    assert_eq!(error.operation_index, Some(0));
    assert_eq!(
        error.message,
        "MYSQL VALUES key 'ratio' holds a NaN or infinite float, which the store does not hold"
    );
    assert!(!error.message.contains("NaN,"));
}

#[test]
fn a_value_nested_at_any_depth_refuses_the_row_that_carries_it() {
    let mut times = ListBuilder::new(FixedSizeListBuilder::new(
        TimestampNanosecondBuilder::new(),
        2,
    ));
    // Row 0 holds whole microseconds, row 1 loses precision two levels down, row 2 is null.
    for pair in [[-1_000_i64, 2_000], [3_000, 4_001]] {
        times.values().values().append_slice(&pair);
        times.values().append(true);
        times.append(true);
    }
    times.append(false);
    let mapped = batch(vec![("pairs", StdArc::new(times.finish()))]);
    let checks = StoreValueChecks::decide(
        "POSTGRES",
        "postgres",
        Some(&POSTGRES_STORE_ENCODINGS),
        mapped.schema().as_ref(),
    );
    assert_eq!(
        refused_rows(&checks, &mapped),
        [(1, "postgres.pairs".to_owned())]
    );
}

#[test]
fn a_fixed_list_is_checked_behind_more_elements_than_an_i32_counts() {
    // Elements without a type take no memory, however many there are.
    let width = 1 << 10;
    let row = 1 << 21;
    let elements = NullArray::new(width * (row + 1));
    let element = StdArc::new(Field::new("item", DataType::Null, true));
    let length = width.try_into().assured("the width is small");
    let lists = FixedSizeListArray::new(element, length, StdArc::new(elements), None);
    assert!(holds(&lists, row, StorePrecision::Exact));
}

#[test]
fn mongodb_refuses_a_datetime_finer_than_a_millisecond_and_a_u64_beyond_int64() {
    let mut instants = ListBuilder::new(TimestampNanosecondBuilder::new());
    for values in [&[1_000_000_i64, -2_000_000][..], &[3_000_001], &[-1]] {
        instants.values().append_slice(values);
        instants.append(true);
    }
    let mapped = batch(vec![
        (
            "unsigned",
            StdArc::new(UInt64Array::from(vec![0, u64::MAX, 7])),
        ),
        (
            "at",
            StdArc::new(TimestampNanosecondArray::from(vec![
                -1_000_000_i64,
                0,
                1_000_500,
            ])),
        ),
        ("history", StdArc::new(instants.finish())),
    ]);
    let checks = StoreValueChecks::decide(
        "MONGODB",
        "mongodb",
        Some(&MONGODB_STORE_ENCODINGS),
        mapped.schema().as_ref(),
    );
    // Each row names the first column, in mapping order, whose value BSON does not hold.
    assert_eq!(
        refused_rows(&checks, &mapped),
        [
            (1, "mongodb.unsigned".to_owned()),
            (2, "mongodb.at".to_owned()),
        ]
    );
    let only_history = batch(vec![("history", mapped.column(2).clone())]);
    let checks = StoreValueChecks::decide(
        "MONGODB",
        "mongodb",
        Some(&MONGODB_STORE_ENCODINGS),
        only_history.schema().as_ref(),
    );
    assert_eq!(
        refused_rows(&checks, &only_history),
        [
            (1, "mongodb.history".to_owned()),
            (2, "mongodb.history".to_owned()),
        ]
    );
}
