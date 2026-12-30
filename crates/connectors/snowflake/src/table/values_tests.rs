//! Outside the layer order: which mapped type a column takes, which values fit it exactly, and the
//! walk through the elements of a list.

use arrow_array::{
    ArrayRef, DurationNanosecondArray, Float32Array, NullArray,
    builder::{FixedSizeListBuilder, Float64Builder, Int64Builder, ListBuilder},
    new_empty_array,
};
use arrow_buffer::i256;
use arrow_schema::{DataType, Field, TimeUnit};
use nervix_primitives::sync::StdArc;

use super::*;

fn number(precision: u8, scale: u8) -> ColumnType {
    ColumnType::Number { precision, scale }
}

fn array(element: ColumnType) -> ColumnType {
    ColumnType::Array {
        element: Box::new(element),
        required: true,
    }
}

/// What a value is bound as in its column, or why it is not.
type Bound<'a> = Result<Option<Binding<'a>>, ValueRefusal>;

/// What every row of `values` is bound as in a column of the type `column_type`.
fn bound<'a>(values: &'a dyn Array, column_type: &ColumnType) -> Vec<Bound<'a>> {
    let Some(ColumnValues::Scalar(scalars)) = ColumnValues::pair(values, column_type) else {
        panic!("{column_type} takes {}", values.data_type());
    };
    (0..values.len()).map(|row| scalars.value(row)).collect()
}

#[test]
fn a_missing_value_stays_missing_and_an_empty_one_does_not() {
    let texts = StringArray::from(vec![Some(""), None, Some("null")]);
    assert_eq!(
        bound(&texts, &ColumnType::Text { characters: 4 }),
        [
            Ok(Some(Binding::Text(""))),
            Ok(None),
            Ok(Some(Binding::Text("null"))),
        ]
    );
    let bytes = BinaryArray::from(vec![Some(&b""[..]), None]);
    assert_eq!(
        bound(&bytes, &ColumnType::Binary { bytes: 1 }),
        [Ok(Some(Binding::Bytes(b""))), Ok(None)]
    );
    let truths = BooleanArray::from(vec![Some(true), Some(false), None]);
    assert_eq!(
        bound(&truths, &ColumnType::Boolean),
        [
            Ok(Some(Binding::Boolean(true))),
            Ok(Some(Binding::Boolean(false))),
            Ok(None),
        ]
    );
}

#[test]
fn every_integer_reaches_a_whole_number_unchanged() {
    let columns: [(ArrayRef, i128, i128); 8] = [
        (
            StdArc::new(Int8Array::from(vec![i8::MIN, i8::MAX])),
            i8::MIN.into(),
            i8::MAX.into(),
        ),
        (
            StdArc::new(Int16Array::from(vec![i16::MIN, i16::MAX])),
            i16::MIN.into(),
            i16::MAX.into(),
        ),
        (
            StdArc::new(Int32Array::from(vec![i32::MIN, i32::MAX])),
            i32::MIN.into(),
            i32::MAX.into(),
        ),
        (
            StdArc::new(Int64Array::from(vec![i64::MIN, i64::MAX])),
            i64::MIN.into(),
            i64::MAX.into(),
        ),
        (
            StdArc::new(UInt8Array::from(vec![u8::MIN, u8::MAX])),
            u8::MIN.into(),
            u8::MAX.into(),
        ),
        (
            StdArc::new(UInt16Array::from(vec![u16::MIN, u16::MAX])),
            u16::MIN.into(),
            u16::MAX.into(),
        ),
        (
            StdArc::new(UInt32Array::from(vec![u32::MIN, u32::MAX])),
            u32::MIN.into(),
            u32::MAX.into(),
        ),
        (
            StdArc::new(UInt64Array::from(vec![u64::MIN, u64::MAX])),
            u64::MIN.into(),
            u64::MAX.into(),
        ),
    ];
    for (values, least, most) in columns {
        for precision in [20, 38] {
            assert_eq!(
                bound(values.as_ref(), &number(precision, 0)),
                [
                    Ok(Some(Binding::Integer(least))),
                    Ok(Some(Binding::Integer(most))),
                ],
                "{}",
                values.data_type()
            );
        }
    }
}

#[test]
fn an_integer_with_more_digits_than_its_column_is_refused() {
    let values = Int64Array::from(vec![999, 1_000, -999, -1_000, 0]);
    let refused = Err(ValueRefusal::Integer { precision: 3 });
    assert_eq!(
        bound(&values, &number(3, 0)),
        [
            Ok(Some(Binding::Integer(999))),
            refused.clone(),
            Ok(Some(Binding::Integer(-999))),
            refused,
            Ok(Some(Binding::Integer(0))),
        ]
    );
    // The largest one has twenty digits.
    let values = UInt64Array::from(vec![u64::MAX]);
    assert_eq!(
        bound(&values, &number(19, 0)),
        [Err(ValueRefusal::Integer { precision: 19 })]
    );
}

#[test]
fn a_decimal_is_refused_where_its_column_would_drop_a_digit() {
    let values = Decimal128Array::from(vec![Some(12_50), Some(12_55), Some(-99_90), None])
        .with_precision_and_scale(4, 2)
        .expect("the type holds these amounts");
    let decimal = |text: &str| Ok(Some(Binding::Decimal(text.to_owned())));
    assert_eq!(
        bound(&values, &number(4, 2)),
        [
            decimal("12.50"),
            decimal("12.55"),
            decimal("-99.90"),
            Ok(None)
        ]
    );
    // A smaller scale takes exactly the amounts whose last digits are zeros.
    let rounding = Err(ValueRefusal::Decimal(SqlDecimalRefusal::Rounding));
    assert_eq!(
        bound(&values, &number(3, 1)),
        [
            decimal("12.5"),
            rounding.clone(),
            decimal("-99.9"),
            Ok(None)
        ]
    );
    assert_eq!(bound(&values, &number(38, 0))[0], rounding);
    assert_eq!(
        bound(&values, &number(3, 2))[0],
        Err(ValueRefusal::Decimal(SqlDecimalRefusal::Range))
    );
    // Every one of the 38 digits a column can have arrives.
    let digits = "9".repeat(38);
    let wide = Decimal256Array::from(vec![
        i256::from_string(&digits).expect("256 bits hold 38 digits"),
    ])
    .with_precision_and_scale(38, 37)
    .expect("the type holds this amount");
    let (whole, fraction) = digits.split_at(1);
    assert_eq!(
        bound(&wide, &number(38, 37)),
        [decimal(&format!("{whole}.{fraction}"))]
    );
}

#[test]
fn a_decimal_has_no_more_digits_than_its_column() {
    // Twelve and a half, zero, and the smallest amount the column has, each with 60 digits after
    // the point.
    let digits = |digits: &str| i256::from_string(digits).expect("256 bits hold the digits");
    let values = Decimal256Array::from(vec![
        digits(&format!("125{}", "0".repeat(59))),
        digits("0"),
        digits(&format!("-1{}", "0".repeat(58))),
    ])
    .with_precision_and_scale(76, 60)
    .expect("the type holds these amounts");
    let decimal = |text: &str| Ok(Some(Binding::Decimal(text.to_owned())));
    assert_eq!(
        bound(&values, &number(38, 2)),
        [decimal("12.50"), decimal("0.00"), decimal("-0.01")]
    );
    assert_eq!(bound(&values, &number(38, 0))[1], decimal("0"));
    // All 38 digits, and none of the 38 zeros after them.
    let nines = "9".repeat(38);
    let whole = Decimal256Array::from(vec![digits(&format!("-{nines}{}", "0".repeat(38)))])
        .with_precision_and_scale(76, 38)
        .expect("the type holds this amount");
    assert_eq!(
        bound(&whole, &number(38, 0)),
        [decimal(&format!("-{nines}"))]
    );
}

#[test]
fn a_double_keeps_every_bit_it_has() {
    let values = [
        f64::MAX,
        f64::MIN,
        f64::MIN_POSITIVE,
        f64::from_bits(1),
        0.1,
        -0.0,
        f64::NAN,
        f64::INFINITY,
        f64::NEG_INFINITY,
    ];
    let column = Float64Array::from(values.to_vec());
    for (bound, value) in bound(&column, &ColumnType::Double).into_iter().zip(values) {
        let Ok(Some(Binding::Double(bound))) = bound else {
            panic!("{value} is bound as a double: {bound:?}");
        };
        assert_eq!(bound.to_bits(), value.to_bits());
    }
}

#[test]
fn a_text_is_measured_in_characters_and_bytes_in_bytes() {
    let texts = StringArray::from(vec![
        "žluť",
        "žlutý",
        "\u{1F600}\u{1F600}\u{1F600}\u{1F600}",
    ]);
    assert_eq!(
        bound(&texts, &ColumnType::Text { characters: 4 }),
        [
            Ok(Some(Binding::Text("žluť"))),
            Err(ValueRefusal::Text { characters: 4 }),
            Ok(Some(Binding::Text("\u{1F600}\u{1F600}\u{1F600}\u{1F600}"))),
        ]
    );
    let bytes = BinaryArray::from(vec![&[1, 2][..], &[1, 2, 3]]);
    assert_eq!(
        bound(&bytes, &ColumnType::Binary { bytes: 2 }),
        [
            Ok(Some(Binding::Bytes(&[1, 2]))),
            Err(ValueRefusal::Bytes { bytes: 2 }),
        ]
    );
}

#[test]
fn an_instant_is_refused_where_its_column_would_cut_it() {
    let values = TimestampNanosecondArray::from(vec![
        1_000_000,
        1_000_001,
        -1_000_000,
        -1,
        0,
        i64::MIN,
        i64::MAX,
    ])
    .with_timezone("UTC");
    let instant = |nanoseconds: i64| Ok(Some(Binding::Instant(nanoseconds)));
    let every_digit = [
        instant(1_000_000),
        instant(1_000_001),
        instant(-1_000_000),
        instant(-1),
        instant(0),
        instant(i64::MIN),
        instant(i64::MAX),
    ];
    assert_eq!(
        bound(&values, &ColumnType::Instant { digits: 9 }),
        every_digit
    );
    let refused = Err(ValueRefusal::Instant { digits: 3 });
    assert_eq!(
        bound(&values, &ColumnType::Instant { digits: 3 }),
        [
            instant(1_000_000),
            refused.clone(),
            instant(-1_000_000),
            refused.clone(),
            instant(0),
            refused.clone(),
            refused,
        ]
    );
    let whole = TimestampNanosecondArray::from(vec![-1_000_000_000, 1_500_000_000]);
    assert_eq!(
        bound(&whole, &ColumnType::Instant { digits: 0 }),
        [
            instant(-1_000_000_000),
            Err(ValueRefusal::Instant { digits: 0 }),
        ]
    );
}

/// The mapped types a column of each type takes, and no other.
#[test]
fn a_column_takes_only_the_types_declared_for_it() {
    let list = |element: DataType| DataType::List(StdArc::new(Field::new("item", element, false)));
    let triple = |element: DataType| {
        DataType::FixedSizeList(StdArc::new(Field::new("item", element, false)), 3)
    };
    let mapped = [
        DataType::Boolean,
        DataType::Int8,
        DataType::UInt64,
        DataType::Decimal128(10, 2),
        DataType::Decimal256(40, 2),
        DataType::Float64,
        DataType::Utf8,
        DataType::Binary,
        DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
        list(DataType::Int64),
        triple(DataType::Int64),
        list(triple(DataType::Int64)),
        // These have no column type at all.
        DataType::Float32,
        DataType::Duration(TimeUnit::Nanosecond),
    ];
    let columns = [
        (ColumnType::Boolean, vec![0]),
        (number(20, 0), vec![1, 2, 3, 4]),
        (number(20, 2), vec![3, 4]),
        (ColumnType::Double, vec![5]),
        (ColumnType::Text { characters: 9 }, vec![6]),
        (ColumnType::Binary { bytes: 9 }, vec![7]),
        (ColumnType::Instant { digits: 9 }, vec![8]),
        (array(number(20, 0)), vec![9, 10]),
        (array(array(number(20, 0))), vec![11]),
        (array(ColumnType::Double), vec![]),
    ];
    for (column_type, takes) in columns {
        for (index, mapped) in mapped.iter().enumerate() {
            let values = new_empty_array(mapped);
            assert_eq!(
                ColumnValues::pair(values.as_ref(), &column_type).is_some(),
                takes.contains(&index),
                "{mapped} in a column of {column_type}"
            );
        }
    }
    let singles = Float32Array::from(vec![0.1_f32]);
    assert!(ColumnValues::pair(&singles, &ColumnType::Double).is_none());
    let durations = DurationNanosecondArray::from(vec![1]);
    assert!(ColumnValues::pair(&durations, &number(20, 0)).is_none());
}

/// An element of a list with the positions that lead to it, or an empty list with its own.
type Placed<'a> = (Vec<usize>, Option<Binding<'a>>);

/// The elements of every row of `values`, a column of the type `column_type`. A row without a list
/// has none at all.
fn walked<'a>(
    values: &'a dyn Array,
    column_type: &ColumnType,
) -> Vec<Option<Result<Vec<Placed<'a>>, RefusedValue>>> {
    let Some(ColumnValues::List(lists)) = ColumnValues::pair(values, column_type) else {
        panic!("{column_type} takes {}", values.data_type());
    };
    let mut rows = Vec::new();
    for row in 0..values.len() {
        if lists.is_missing(row) {
            rows.push(None);
            continue;
        }
        let mut elements = Vec::new();
        let walked = lists.walk(row, &mut |positions, element| {
            elements.push((positions.to_vec(), element));
        });
        rows.push(Some(walked.map(|()| elements)));
    }
    rows
}

fn integer(positions: &[usize], value: i128) -> Placed<'static> {
    (positions.to_vec(), Some(Binding::Integer(value)))
}

/// `[[8, 7], []]`, `[]`, no list, and `[[1]]`.
fn nested_lists() -> ListArray {
    let mut lists = ListBuilder::new(ListBuilder::new(Int64Builder::new()));
    lists.values().values().append_slice(&[8, 7]);
    lists.values().append(true);
    lists.values().append(true);
    lists.append(true);
    lists.append(true);
    lists.append(false);
    lists.values().values().append_value(1);
    lists.values().append(true);
    lists.append(true);
    lists.finish()
}

#[test]
fn a_list_is_walked_with_the_positions_of_its_elements() {
    let lists = nested_lists();
    let column = array(array(number(19, 0)));
    let first = Some(Ok(vec![
        integer(&[0, 0], 8),
        integer(&[0, 1], 7),
        (vec![1], None),
    ]));
    let empty = Some(Ok(vec![(Vec::new(), None)]));
    let last = Some(Ok(vec![integer(&[0, 0], 1)]));
    assert_eq!(
        walked(&lists, &column),
        [first, empty.clone(), None, last.clone()]
    );
    // A part of a batch shares its values with the whole.
    let part = lists.slice(1, 3);
    assert_eq!(walked(&part, &column), [empty, None, last]);
}

#[test]
fn a_fixed_array_is_walked_axis_by_axis() {
    let mut triples = FixedSizeListBuilder::new(Float64Builder::new(), 3);
    for axes in [[1.5, 2.25, -0.5], [0.0, 0.0, 9.0], [4.0, 5.0, 6.0]] {
        triples.values().append_slice(&axes);
        triples.append(true);
    }
    let triples = triples.finish();
    let column = array(ColumnType::Double);
    let row = |axes: [f64; 3]| {
        let mut elements = Vec::new();
        for (position, axis) in axes.into_iter().enumerate() {
            elements.push((vec![position], Some(Binding::Double(axis))));
        }
        Some(Ok(elements))
    };
    assert_eq!(
        walked(&triples, &column),
        [
            row([1.5, 2.25, -0.5]),
            row([0.0, 0.0, 9.0]),
            row([4.0, 5.0, 6.0]),
        ]
    );
    let part = triples.slice(1, 1);
    assert_eq!(walked(&part, &column), [row([0.0, 0.0, 9.0])]);
}

#[test]
fn a_fixed_array_is_found_behind_more_elements_than_an_i32_counts() {
    // Elements without a type take no memory, however many there are.
    let width = 1 << 10;
    let list = 1 << 21;
    let elements = NullArray::new(width * (list + 1));
    let element = StdArc::new(Field::new("item", DataType::Null, true));
    let length = width.try_into().expect("the width is small");
    let lists = FixedSizeListArray::new(element, length, StdArc::new(elements), None);
    let level = ListLevel::of(&lists).expect("the array holds lists");
    assert_eq!(level.elements_of(list), 1 << 31..(1 << 31) + width);
}

#[test]
fn a_refused_element_is_named_by_its_place_and_its_list_is_not_written() {
    let mut lists = ListBuilder::new(ListBuilder::new(Int64Builder::new()));
    // [[1], [2, nothing]]
    lists.values().values().append_value(1);
    lists.values().append(true);
    lists.values().values().append_value(2);
    lists.values().values().append_null();
    lists.values().append(true);
    lists.append(true);
    // [[1], nothing]
    lists.values().values().append_value(1);
    lists.values().append(true);
    lists.values().append(false);
    lists.append(true);
    // [[1000]]
    lists.values().values().append_value(1_000);
    lists.values().append(true);
    lists.append(true);
    let lists = lists.finish();
    let refused = |positions: &[usize], refusal| {
        Some(Err(RefusedValue {
            positions: positions.to_vec(),
            refusal,
        }))
    };
    let rows = walked(&lists, &array(array(number(3, 0))));
    assert_eq!(
        rows,
        [
            refused(&[1, 1], ValueRefusal::MissingElement),
            refused(&[1], ValueRefusal::MissingElement),
            refused(&[0, 0], ValueRefusal::Integer { precision: 3 }),
        ]
    );
    let mut said = Vec::new();
    for row in rows {
        let Some(Err(refused)) = row else {
            panic!("every row is refused above");
        };
        said.push(refused.to_string());
    }
    assert_eq!(
        said,
        [
            "element [1][1]: the list has no value here",
            "element [1]: the list has no value here",
            "element [0][0]: the column takes integers of at most 3 digits",
        ]
    );
    assert_eq!(
        RefusedValue::from(ValueRefusal::Missing).to_string(),
        "the column needs a value"
    );
}
