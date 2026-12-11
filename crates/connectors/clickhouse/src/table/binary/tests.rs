//! The binary insert's selected row identities, native values and exact request size.

use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, FixedSizeListArray, Float32Array, Float64Array, Int8Array,
    Int16Array, Int32Array, Int64Array, RecordBatch, StringArray, TimestampNanosecondArray,
    UInt8Array, UInt16Array, UInt32Array, UInt64Array,
    builder::{BinaryBuilder, ListBuilder},
};
use clickhouse_rowbinary::{RowBinaryValueReader, Value};
use nervix_connector::MappedEmitterCarrier;
use nervix_models::{FieldPath, MessageErrorOperation, RejectedErrorClass, Timestamp};
use nervix_primitives::sync::StdArc;

use super::*;

fn mapped<'a>(
    names: &'a [String],
    batch: &'a RecordBatch,
    selected: &'a [usize],
) -> MappedEmitterRows<'a> {
    MappedEmitterRows {
        target_columns: names,
        carriers: vec![MappedEmitterCarrier {
            batch_index: 4,
            batch,
            selected_rows: selected,
            occurred_at: Timestamp::from_unix_nanos(12),
            acknowledgements: None,
        }],
    }
}

/// One request's bytes in upload order. Tests inspect its actual header and decode its rows.
fn taken_body(insert: InsertBody) -> Vec<u8> {
    let mut bytes = insert.first.to_vec();
    bytes.extend_from_slice(&insert.rest);
    bytes
}

#[test]
fn binary_rows_keep_null_elements_and_float_bits_in_mapping_order() {
    let mut chunks = ListBuilder::new(BinaryBuilder::new());
    chunks.values().append_value(b"\xff\0\"\\");
    chunks.values().append_null();
    chunks.append(true);
    chunks.append(true);
    let chunks = chunks.finish();
    let floats = [f32::from_bits(0x7fc0_abcd), -0.0_f32];
    let columns: [(&str, ArrayRef); 3] = [
        ("sample", StdArc::new(UInt64Array::from(vec![u64::MAX, 0]))),
        ("ratio", StdArc::new(Float32Array::from(floats.to_vec()))),
        ("chunks", StdArc::new(chunks)),
    ];
    let batch =
        RecordBatch::try_from_iter(columns).assured("the native test columns have two rows");
    let names = [
        "sample".to_string(),
        "ratio".to_string(),
        "chunks".to_string(),
    ];
    let types = BTreeMap::from([
        ("sample".to_string(), TypeDesc::UInt64),
        ("ratio".to_string(), TypeDesc::Float32),
        (
            "chunks".to_string(),
            TypeDesc::Array(Box::new(TypeDesc::Nullable(Box::new(TypeDesc::String)))),
        ),
    ]);
    let encoded = EncodedRows::encode(&mapped(&names, &batch, &[1, 0]), &types)
        .assured("each mapped value fits its column");
    assert!(encoded.rejected.is_empty());
    let body = taken_body(encoded.body(0..2));
    let reader = RowBinaryValueReader::new(body.as_slice(), FORMAT)
        .assured("the request describes its columns");
    let header = reader.header().assured("the chosen format has a header");
    assert_eq!(header.names, names);
    let mut rows = reader.rows();
    let first = rows
        .next()
        .assured("row 1 was selected")
        .assured("row 1 decodes");
    let second = rows
        .next()
        .assured("row 0 was selected")
        .assured("row 0 decodes");
    assert!(rows.next().is_none());
    let [Value::UInt64(0), Value::Float32(zero), Value::Array(empty)] = first.as_slice() else {
        panic!("the first row must be the second mapped row");
    };
    assert_eq!(zero.to_bits(), floats[1].to_bits());
    assert!(empty.is_empty());
    let [
        Value::UInt64(u64::MAX),
        Value::Float32(nan),
        Value::Array(actual),
    ] = second.as_slice()
    else {
        panic!("the second row must be the first mapped row");
    };
    assert_eq!(nan.to_bits(), floats[0].to_bits());
    assert_eq!(
        actual,
        &[
            Value::Nullable(Some(Box::new(Value::String(b"\xff\0\"\\".to_vec())))),
            Value::Nullable(None),
        ]
    );
}

#[test]
fn binary_rows_keep_each_declared_integer_width_and_both_float_widths() {
    let columns: [(&str, ArrayRef, Value); 11] = [
        (
            "flag",
            StdArc::new(BooleanArray::from(vec![true])),
            Value::Bool(true),
        ),
        (
            "u8",
            StdArc::new(UInt8Array::from(vec![u8::MAX])),
            Value::UInt8(u8::MAX),
        ),
        (
            "u16",
            StdArc::new(UInt16Array::from(vec![u16::MAX])),
            Value::UInt16(u16::MAX),
        ),
        (
            "u32",
            StdArc::new(UInt32Array::from(vec![u32::MAX])),
            Value::UInt32(u32::MAX),
        ),
        (
            "u64",
            StdArc::new(UInt64Array::from(vec![u64::MAX])),
            Value::UInt64(u64::MAX),
        ),
        (
            "i8",
            StdArc::new(Int8Array::from(vec![i8::MIN])),
            Value::Int8(i8::MIN),
        ),
        (
            "i16",
            StdArc::new(Int16Array::from(vec![i16::MIN])),
            Value::Int16(i16::MIN),
        ),
        (
            "i32",
            StdArc::new(Int32Array::from(vec![i32::MIN])),
            Value::Int32(i32::MIN),
        ),
        (
            "i64",
            StdArc::new(Int64Array::from(vec![i64::MIN])),
            Value::Int64(i64::MIN),
        ),
        (
            "f32",
            StdArc::new(Float32Array::from(vec![f32::INFINITY])),
            Value::Float32(f32::INFINITY),
        ),
        (
            "f64",
            StdArc::new(Float64Array::from(vec![f64::NEG_INFINITY])),
            Value::Float64(f64::NEG_INFINITY),
        ),
    ];
    let names: Vec<_> = columns
        .iter()
        .map(|(name, _, _)| name.to_string())
        .collect();
    let batch = RecordBatch::try_from_iter(
        columns
            .iter()
            .map(|(name, column, _)| (*name, column.clone())),
    )
    .assured("every native scalar column has one row");
    let encoded = EncodedRows::encode(&mapped(&names, &batch, &[0]), &BTreeMap::new())
        .assured("the inferred native types accept the entire row");
    assert!(encoded.rejected.is_empty());
    let body = taken_body(encoded.body(0..1));
    let reader = RowBinaryValueReader::new(body.as_slice(), FORMAT)
        .assured("the request describes each scalar column");
    let actual = reader
        .rows()
        .next()
        .assured("one row was sent")
        .assured("the row decodes");
    let expected: Vec<_> = columns.into_iter().map(|(_, _, value)| value).collect();
    assert_eq!(actual, expected);
}

#[test]
fn a_narrow_unsigned_column_refuses_negative_and_oversized_integers() {
    let names = ["sample".to_string()];
    let maximum = i64::from(u32::MAX);
    let values: ArrayRef = StdArc::new(Int64Array::from(vec![-1, maximum, maximum + 1]));
    let batch =
        RecordBatch::try_from_iter([("sample", values)]).assured("the input column has three rows");
    let encoded = EncodedRows::encode(
        &mapped(&names, &batch, &[0, 1, 2]),
        &BTreeMap::from([("sample".to_string(), TypeDesc::UInt32)]),
    )
    .assured("range refusals leave the other rows ready");
    assert_eq!(encoded.members.len(), 1);
    assert_eq!(encoded.members[0].row, 1);
    let rejected: Vec<_> = encoded
        .rejected
        .iter()
        .map(|row| row.id.row_index)
        .collect();
    assert_eq!(rejected, [0, 2]);
    let body = taken_body(encoded.body(0..1));
    let reader = RowBinaryValueReader::new(body.as_slice(), FORMAT)
        .assured("the request describes an unsigned 32-bit column");
    let rows = reader
        .rows()
        .collect::<Result<Vec<_>, _>>()
        .assured("the row decodes");
    assert_eq!(rows, [vec![Value::UInt32(u32::MAX)]]);
}

#[test]
fn text_and_inexact_timestamps_refuse_the_row_and_name_its_column() {
    let names = ["sample".to_string()];
    let text: ArrayRef = StdArc::new(StringArray::from(vec!["41"]));
    let strings =
        RecordBatch::try_from_iter([("sample", text)]).assured("the text test column has one row");
    let encoded = EncodedRows::encode(
        &mapped(&names, &strings, &[0]),
        &BTreeMap::from([("sample".to_string(), TypeDesc::UInt32)]),
    )
    .assured("a refused value does not fail the entire write");
    assert!(encoded.members.is_empty());
    let [refusal] = encoded.rejected.as_slice() else {
        panic!("the text value must be refused");
    };
    assert_eq!(refusal.error.class, RejectedErrorClass::Validation);
    assert_eq!(refusal.error.operation, MessageErrorOperation::Values);
    // The field keeps the lowercase connector namespace the host's mapped-value diagnostics use,
    // and the message names the column by the emitter's declared name.
    assert_eq!(
        refusal.error.fields.as_slice(),
        &[FieldPath::new("clickhouse.sample")]
    );
    assert_eq!(
        refusal.error.message,
        "CLICKHOUSE TABLE VALUES column 'sample': requires an explicit conversion from Utf8 to \
         UInt32"
    );
    assert!(!refusal.error.message.contains("41"));

    let instants: ArrayRef = StdArc::new(TimestampNanosecondArray::from(vec![
        -1_000_000, -1, 2_000_000,
    ]));
    let dates = RecordBatch::try_from_iter([("sample", instants)])
        .assured("the date test column has three rows");
    let encoded = EncodedRows::encode(
        &mapped(&names, &dates, &[0, 1, 2]),
        &BTreeMap::from([(
            "sample".to_string(),
            TypeDesc::DateTime64 {
                precision: 3,
                timezone: None,
            },
        )]),
    )
    .assured("a precision refusal leaves the other rows ready");
    assert_eq!(
        encoded
            .members
            .iter()
            .map(|member| member.row)
            .collect::<Vec<_>>(),
        [0, 2]
    );
    assert_eq!(encoded.rejected.len(), 1);
    assert_eq!(encoded.rejected[0].id.row_index, 1);
    let body = taken_body(encoded.body(0..2));
    let reader = RowBinaryValueReader::new(body.as_slice(), FORMAT)
        .assured("the request describes its time column");
    let rows = reader
        .rows()
        .collect::<Result<Vec<_>, _>>()
        .assured("each accepted timestamp decodes");
    assert_eq!(
        rows,
        [vec![Value::DateTime64(-1)], vec![Value::DateTime64(2)]]
    );
}

#[test]
fn writes_fixed_size_lists_and_infers_a_missing_nullable_column() {
    let pairs = FixedSizeListArray::try_new(
        StdArc::new(arrow_schema::Field::new("item", DataType::Int64, false)),
        2,
        StdArc::new(Int64Array::from(vec![1, 10, 2, 20])),
        None,
    )
    .assured("there are two pairs of integers");
    let octets = b"\x80\xff\0\"";
    let raw = BinaryArray::from(vec![Some(octets.as_slice()), None]);
    let columns: [(&str, ArrayRef); 2] = [("pair", StdArc::new(pairs)), ("raw", StdArc::new(raw))];
    let batch = RecordBatch::try_from_iter(columns).assured("both columns have two rows");
    let names = ["pair".to_string(), "raw".to_string()];
    let types = BTreeMap::from([(
        "pair".to_string(),
        TypeDesc::Array(Box::new(TypeDesc::Int64)),
    )]);
    let encoded = EncodedRows::encode(&mapped(&names, &batch, &[0, 1]), &types)
        .assured("the absent column can be sent for ClickHouse to check");
    let body = taken_body(encoded.body(0..2));
    let reader = RowBinaryValueReader::new(body.as_slice(), FORMAT)
        .assured("the request describes both columns");
    let rows = reader
        .rows()
        .collect::<Result<Vec<_>, _>>()
        .assured("the rows decode");
    assert_eq!(
        rows,
        [
            vec![
                Value::Array(vec![Value::Int64(1), Value::Int64(10)]),
                Value::Nullable(Some(Box::new(Value::String(octets.to_vec())))),
            ],
            vec![
                Value::Array(vec![Value::Int64(2), Value::Int64(20)]),
                Value::Nullable(None),
            ],
        ]
    );
}

#[test]
fn bolero_binary_request_size_includes_the_header_and_exact_selected_rows() {
    bolero::check!().for_each(|input: &[u8]| {
        let mut bytes = BinaryBuilder::new();
        bytes.append_value(input);
        bytes.append_value([]);
        bytes.append_value(input);
        let payload: ArrayRef = StdArc::new(bytes.finish());
        let batch = RecordBatch::try_from_iter([("payload", payload)])
            .assured("the three variable-length rows share one Arrow column");
        let names = ["payload".to_string()];
        let types = BTreeMap::from([("payload".to_string(), TypeDesc::String)]);
        let encoded = EncodedRows::encode(&mapped(&names, &batch, &[0, 1, 2]), &types)
            .assured("String carries every byte sequence");
        for range in [0..1, 0..3, 1..2, 1..3, 2..3] {
            let size = encoded.measure(range.clone());
            let insert = encoded.body(range.clone());
            assert!(insert.first.len() > encoded.header_end);
            let body = taken_body(insert);
            assert_eq!(
                size,
                u64::try_from(body.len()).assured("the test body fits u64")
            );
            let reader = RowBinaryValueReader::new(body.as_slice(), FORMAT)
                .assured("every request starts with a usable header");
            let rows = reader
                .rows()
                .collect::<Result<Vec<_>, _>>()
                .assured("every selected row decodes");
            let expected: Vec<_> = range
                .map(|index| {
                    vec![Value::String(if index == 1 {
                        vec![]
                    } else {
                        input.to_vec()
                    })]
                })
                .collect();
            assert_eq!(rows, expected);
        }
    });
}
