//! Outside the layer order: what each row adds to its insert, beside what the insert then has.

use std::ops::Range;

use arrow_array::{
    BinaryArray, BooleanArray, Decimal128Array, Float64Array, Int64Array, StringArray,
    TimestampNanosecondArray, UInt64Array,
    builder::{Float64Builder, Int64Builder, ListBuilder, StringBuilder},
};
use nervix_primitives::sync::StdArc;

use super::*;
use crate::{
    statement::{ColumnType, InsertColumn},
    table::{
        encode::body_size,
        test_table::{
            HandedBatch, HandedRows, batch, column, context, list, number, plan, required,
        },
    },
    test_allocations::allocated,
};

/// Values of every kind, each with a column that takes it: a row that has all of them, a row that
/// has none, and a row whose texts and lists are empty.
struct EveryKind {
    columns: Vec<InsertColumn>,
    batch: RecordBatch,
}

impl EveryKind {
    fn new() -> Self {
        let mut vectors = ListBuilder::new(Float64Builder::new());
        vectors.append_value([Some(0.1), Some(f64::MIN_POSITIVE), Some(f64::NAN)]);
        vectors.append_null();
        vectors.append_value([]);
        let mut words = ListBuilder::new(ListBuilder::new(StringBuilder::new()));
        words
            .values()
            .append_value([Some("a \"quoted\" word"), Some("\u{1F600}\n")]);
        words.values().append(true);
        words.values().append_value([Some("")]);
        words.append(true);
        words.append_null();
        words.append(true);
        let decimals = Decimal128Array::from(vec![Some(i128::from(i64::MIN)), None, Some(0)])
            .with_precision_and_scale(38, 9)
            .expect("38 digits hold any 64-bit number");
        let mapped: [(&str, ColumnType, ArrayRef); 9] = [
            (
                "Ok",
                ColumnType::Boolean,
                StdArc::new(BooleanArray::from(vec![Some(false), None, Some(true)])),
            ),
            (
                "Id",
                number(20, 0),
                StdArc::new(UInt64Array::from(vec![Some(u64::MAX), None, Some(0)])),
            ),
            ("Price", number(38, 9), StdArc::new(decimals)),
            (
                "Value",
                ColumnType::Double,
                StdArc::new(Float64Array::from(vec![Some(-1.5e300), None, Some(0.0)])),
            ),
            (
                "Note",
                ColumnType::Text { characters: 100 },
                StdArc::new(StringArray::from(vec![
                    Some("a \\ b\t\"c\""),
                    None,
                    Some(""),
                ])),
            ),
            (
                "Raw",
                ColumnType::Binary { bytes: 100 },
                StdArc::new(BinaryArray::from(vec![
                    Some(&b"\x00\xff"[..]),
                    None,
                    Some(b""),
                ])),
            ),
            (
                "At",
                ColumnType::Instant { digits: 9 },
                StdArc::new(TimestampNanosecondArray::from(vec![
                    Some(i64::MIN),
                    None,
                    Some(0),
                ])),
            ),
            (
                "Vector",
                list(ColumnType::Double),
                StdArc::new(vectors.finish()),
            ),
            (
                "Words",
                list(list(ColumnType::Text { characters: 100 })),
                StdArc::new(words.finish()),
            ),
        ];
        let mut columns = Vec::new();
        let mut values = Vec::new();
        for (name, column_type, array) in mapped {
            columns.push(column(name, column_type));
            values.push((name, array));
        }
        Self {
            columns,
            batch: batch(&values),
        }
    }

    /// The rows as often as `times` says.
    fn repeated(&self, times: usize) -> HandedRows {
        let mut selected_rows = Vec::new();
        for _ in 0..times {
            selected_rows.extend(0..self.batch.num_rows());
        }
        HandedRows::of(vec![HandedBatch {
            batch: self.batch.clone(),
            selected_rows,
        }])
    }
}

fn insert<'a>(typed: &TypedRows<'a>, rows: Range<usize>) -> BoundStatement<'a> {
    typed
        .insert(rows, &Cancellation::cooperative())
        .expect("the table takes every row")
}

#[test]
fn a_row_makes_a_request_at_least_as_much_longer_as_it_says() {
    let kinds = EveryKind::new();
    let plan = plan(kinds.columns.clone());
    let rows = OwnedRows::of(&kinds.repeated(4).rows());
    let typed = rows.beside(&plan);
    let context = context();
    let mut before = body_size(&insert(&typed, 0..0), &context);
    for row in 0..rows.len() {
        let end = row + 1;
        let after = body_size(&insert(&typed, 0..end), &context);
        let cost = typed.cost(row).expect("the table takes the row");
        let added = after - before;
        assert!(
            cost.body <= added && cost.body > 0,
            "row {row} adds {added} bytes and says {}",
            cost.body
        );
        before = after;
    }
}

#[test]
fn an_insert_takes_no_more_memory_than_its_rows_say() {
    let kinds = EveryKind::new();
    let plan = plan(kinds.columns.clone());
    for times in [1, 2, 100] {
        let rows = OwnedRows::of(&kinds.repeated(times).rows());
        let typed = rows.beside(&plan);
        let mut cost = RowCost::NONE;
        for row in 0..rows.len() {
            cost = cost.and(typed.cost(row).expect("the table takes the row"));
        }
        let (taken, statement) = allocated(|| insert(&typed, 0..rows.len()));
        drop(statement);
        let charged = plan.frame_bytes() + cost.memory;
        assert!(
            taken <= charged,
            "{} rows take {taken} bytes of {charged}",
            rows.len()
        );
    }
}

#[test]
fn rows_take_no_more_memory_beside_their_columns_than_they_say() {
    let mut columns = Vec::new();
    let mut values: Vec<(String, ArrayRef)> = Vec::new();
    for number_of_column in 0..50 {
        let mut column_type = number(19, 0);
        let mut array: ArrayRef = StdArc::new(Int64Array::from(vec![1]));
        for _ in 0..number_of_column % 33 {
            column_type = list(column_type);
            let field = StdArc::new(arrow_schema::Field::new_list_field(
                array.data_type().clone(),
                true,
            ));
            let offsets = arrow_buffer::OffsetBuffer::from_lengths([1]);
            array = StdArc::new(arrow_array::ListArray::new(field, offsets, array, None));
        }
        let name = number_of_column.to_string();
        columns.push(column(&name, column_type));
        values.push((name, array));
    }
    let mut named = Vec::new();
    for (name, array) in &values {
        named.push((name.as_str(), StdArc::clone(array)));
    }
    let handed = HandedRows::of(vec![
        HandedBatch {
            batch: batch(&named),
            selected_rows: vec![0; 3],
        };
        100
    ]);
    let plan = plan(columns);
    let rows = handed.rows();
    let (taken, held) = allocated(|| {
        let owned = OwnedRows::of(&rows);
        drop(owned.beside(&plan));
        owned
    });
    let charged = held.held_bytes(&plan);
    assert!(taken <= charged, "the rows take {taken} bytes of {charged}");
}

#[test]
fn the_longest_list_of_a_row_decides_how_many_constants_it_has() {
    let kinds = EveryKind::new();
    let plan = plan(kinds.columns.clone());
    let rows = OwnedRows::of(&kinds.repeated(1).rows());
    let typed = rows.beside(&plan);
    let mut constants = Vec::new();
    for row in 0..rows.len() {
        constants.push(typed.cost(row).expect("the table takes the row").constants);
    }
    // The words of the first row are two in its first list, none in its second and one in its
    // third, and an empty list takes a constant too.
    assert_eq!(constants, [4, 1, 1]);
}

#[test]
fn a_row_is_refused_for_a_value_its_column_needs_or_does_not_take() {
    let mut vectors = ListBuilder::new(Int64Builder::new());
    vectors.append_value([Some(1)]);
    vectors.append_value([Some(1)]);
    vectors.append_value([Some(1)]);
    vectors.append_null();
    vectors.append_value([Some(1), None]);
    vectors.append_value([Some(100)]);
    let handed = HandedRows::every(batch(&[
        (
            "Id",
            StdArc::new(Int64Array::from(vec![
                Some(1),
                None,
                Some(100),
                Some(1),
                Some(1),
                Some(1),
            ])),
        ),
        ("Vector", StdArc::new(vectors.finish())),
    ]));
    let plan = plan(vec![
        required("Id", number(2, 0)),
        required("Vector", list(number(2, 0))),
    ]);
    let rows = OwnedRows::of(&handed.rows());
    let typed = rows.beside(&plan);
    let mut refused = Vec::new();
    for row in 0..rows.len() {
        refused.push(typed.cost(row).err());
    }
    let cell = |column: usize, positions: Vec<usize>, refusal: ValueRefusal| {
        Some(RefusedCell {
            column,
            value: RefusedValue { positions, refusal },
        })
    };
    let too_long = ValueRefusal::Integer { precision: 2 };
    assert_eq!(
        refused,
        [
            None,
            cell(0, vec![], ValueRefusal::Missing),
            cell(0, vec![], too_long),
            cell(1, vec![], ValueRefusal::Missing),
            cell(1, vec![1], ValueRefusal::MissingElement),
            cell(1, vec![0], too_long),
        ]
    );
}

#[test]
fn rows_of_several_batches_are_written_in_the_order_they_were_handed_over() {
    let ids = |ids: Vec<i64>| {
        let ids: ArrayRef = StdArc::new(Int64Array::from(ids));
        batch(&[("Id", ids)])
    };
    let handed = HandedRows::of(vec![
        HandedBatch {
            batch: ids(vec![10, 11, 12, 13]),
            selected_rows: vec![3, 1],
        },
        HandedBatch {
            batch: ids(vec![20, 21]),
            selected_rows: vec![],
        },
        HandedBatch {
            batch: ids(vec![30, 31]),
            selected_rows: vec![0, 1],
        },
    ]);
    let plan = plan(vec![column("Id", number(19, 0))]);
    let rows = OwnedRows::of(&handed.rows());
    assert_eq!(rows.len(), 4);
    let typed = rows.beside(&plan);
    let written = |rows: Vec<usize>| {
        let count = rows.len();
        let statement = typed
            .insert(rows.into_iter(), &Cancellation::cooperative())
            .expect("the table takes every row");
        statement.bindings()[..count].to_vec()
    };
    let bound = |ids: &[i128]| {
        ids.iter()
            .copied()
            .map(Binding::Integer)
            .collect::<Vec<_>>()
    };
    assert_eq!(written(vec![0, 1, 2, 3]), bound(&[13, 11, 30, 31]));
    // A write has any of the rows, in the order it names them.
    assert_eq!(written(vec![1, 3]), bound(&[11, 31]));
}

#[test]
fn a_value_that_was_not_checked_is_no_part_of_an_insert() {
    let handed = HandedRows::every(batch(&[(
        "Id",
        StdArc::new(Int64Array::from(vec![1, 100])),
    )]));
    let plan = plan(vec![column("Id", number(2, 0))]);
    let rows = OwnedRows::of(&handed.rows());
    let refused = rows
        .beside(&plan)
        .insert(0..2, &Cancellation::cooperative())
        .expect_err("the column does not take the second row");
    assert_eq!(*refused.current_context(), EncodeError::Value);
    assert_eq!(
        format!("{refused:#}"),
        "the table does not take a value of the rows: the column takes integers of at most 2 \
         digits"
    );
}
