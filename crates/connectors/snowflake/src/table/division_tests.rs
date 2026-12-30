//! Outside the layer order: which rows are written together, and which are refused.

use arrow_array::{ArrayRef, BooleanArray, Int64Array, ListArray, StringArray};
use arrow_buffer::OffsetBuffer;
use arrow_schema::{DataType, Field};
use nervix_models::{BatchMessageLimit, EmitterBatchPolicy, PayloadSizeLimit};
use nervix_primitives::sync::StdArc;

use super::*;
use crate::{
    statement::ColumnType,
    table::{
        test_table::{HandedRows, batch, column, context, list, number, plan},
        values::{RefusedValue, ValueRefusal},
    },
    test_allocations::allocated,
};

/// More rows than any of these tests has.
const ANY_NUMBER: u32 = 65_536;
/// Larger than any request of these tests.
const ANY_SIZE: u64 = 64 * 1024 * 1024;

/// The division of the rows of `values`, each value in a column that takes it.
fn division(values: &[(&str, ColumnType, ArrayRef)], max_messages: u32, max_size: u64) -> Division {
    let mut columns = Vec::new();
    let mut arrays = Vec::new();
    for (name, column_type, array) in values {
        columns.push(column(name, column_type.clone()));
        arrays.push((*name, StdArc::clone(array)));
    }
    let handed = HandedRows::every(batch(&arrays));
    let max_size: PayloadSizeLimit = format!("{max_size}B")
        .parse()
        .expect("the size is positive");
    let policy = EmitterBatchPolicy {
        max_messages: BatchMessageLimit::try_from(max_messages).expect("the number is allowed"),
        max_size,
    };
    Division {
        rows: OwnedRows::of(&handed.rows()),
        plan: Arc::new(plan(columns)),
        context: context(),
        limits: RowRequestLimits::from(policy),
        max_size: max_size.bytes().get(),
    }
}

fn ids(count: i64) -> (&'static str, ColumnType, ArrayRef) {
    let ids = Int64Array::from_iter_values(0..count);
    ("Id", number(19, 0), StdArc::new(ids))
}

fn notes(notes: &[&str]) -> (&'static str, ColumnType, ArrayRef) {
    let notes = StringArray::from(notes.to_vec());
    let column_type = ColumnType::Text { characters: 1_000 };
    ("Note", column_type, StdArc::new(notes))
}

/// The exact size of the request that writes the rows numbered `rows`.
fn size(division: &Division, rows: Range<usize>) -> u64 {
    let typed = division.rows.beside(&division.plan);
    let statement = typed
        .insert(rows, &Cancellation::cooperative())
        .expect("the table takes every row");
    body_size(&statement, &division.context)
}

async fn divided(division: Division) -> DividedRows {
    division
        .run(&Executor::default())
        .await
        .expect("the node has the memory")
}

/// A charge that holds nothing yet, on a node with nothing else to do.
fn charge() -> GrowingCharge {
    GrowingCharge::new(Executor::default().charge_nothing(DataKind::Emitting))
}

/// The rows the table takes, where an insert may have `room` bytes for its rows.
fn accepted(
    division: &Division,
    typed: &TypedRows<'_>,
    room: u64,
    refused: &mut Vec<RefusedRow>,
) -> AcceptedRows {
    division
        .accepted(typed, room, &Cancellation::cooperative(), refused)
        .expect("nothing stops the division")
}

#[nervix_primitives::test]
async fn a_write_has_no_more_rows_than_max_messages() {
    let divided = divided(division(&[ids(5)], 2, ANY_SIZE)).await;
    assert_eq!(divided.writes, [vec![0, 1], vec![2, 3], vec![4]]);
    assert_eq!(divided.refused, []);
    assert_eq!(divided.subdivisions, 0);
}

#[nervix_primitives::test]
async fn a_request_may_have_exactly_max_size_and_not_a_byte_more() {
    let values = [notes(&["one", "two", "three", "four"])];
    let all = size(&division(&values, ANY_NUMBER, ANY_SIZE), 0..4);

    let whole = divided(division(&values, ANY_NUMBER, all)).await;
    assert_eq!(whole.writes, [vec![0, 1, 2, 3]]);
    assert_eq!(whole.subdivisions, 0);

    let halves = divided(division(&values, ANY_NUMBER, all - 1)).await;
    assert_eq!(halves.writes, [vec![0, 1], vec![2, 3]]);
    assert_eq!(halves.subdivisions, 1);
}

#[nervix_primitives::test]
async fn a_row_whose_request_alone_is_too_large_is_refused_with_its_size() {
    let long = "x".repeat(500);
    let values = [notes(&["one", &long, "three"])];
    let one = size(&division(&values, ANY_NUMBER, ANY_SIZE), 2..3);
    let alone = size(&division(&values, ANY_NUMBER, ANY_SIZE), 1..2);

    let divided = divided(division(&values, ANY_NUMBER, one)).await;
    assert_eq!(divided.writes, [vec![0], vec![2]]);
    let [RefusedRow { row: 1, refusal }] = divided.refused.as_slice() else {
        panic!("only the long row is refused: {:?}", divided.refused);
    };
    let RowRefusal::Size(oversize) = refusal else {
        panic!("the row is refused for its size: {refusal:?}");
    };
    assert_eq!(oversize.size, alone);
}

#[test]
fn rows_that_are_too_large_together_are_not_built_to_find_that_out() {
    let long = "x".repeat(1_000);
    let division = division(&[notes(&[long.as_str(); 8])], ANY_NUMBER, 3_000);
    let typed = division.rows.beside(&division.plan);
    let accepted = accepted(&division, &typed, u64::MAX, &mut Vec::new());
    let mut charge = charge();
    let cancellation = Cancellation::cooperative();
    let (taken, measured) =
        allocated(|| division.measure(&accepted.rows, &typed, &mut charge, &cancellation));
    let measured = measured.expect("the values alone are too large");
    assert!(measured.size > 8_000, "{}", measured.size);
    assert_eq!(taken, 0);
}

#[test]
fn rows_are_divided_by_the_memory_the_node_has_for_one_request() {
    let division = division(&[ids(5)], ANY_NUMBER, ANY_SIZE);
    let row = division
        .rows
        .beside(&division.plan)
        .cost(0)
        .expect("the table takes the row")
        .memory;
    let divide = |capacity: u64| {
        division
            .divide(capacity, &mut charge(), &Cancellation::cooperative())
            .expect("the node has the memory")
    };

    let pairs = divide(division.fixed_bytes() + 3 * row - 1);
    assert_eq!(pairs.writes, [vec![0, 1], vec![2, 3], vec![4]]);
    assert_eq!(pairs.refused, []);
    // The size of the requests has nothing to do with it.
    assert_eq!(pairs.subdivisions, 0);

    for capacity in [0, division.fixed_bytes() + row - 1] {
        let none = divide(capacity);
        assert_eq!(none.writes, [[0_usize; 0]; 0]);
        assert_eq!(none.refused.len(), 5);
        for refused in &none.refused {
            assert_eq!(refused.refusal, RowRefusal::Memory(row));
        }
        assert!(!none.refuses_values());
    }
}

#[test]
fn a_statement_has_no_more_constants_than_snowflake_takes() {
    let lengths = [150_000, 50_000, 1, 200_000, 200_001, 0];
    let elements = BooleanArray::from(vec![true; lengths.iter().sum()]);
    let field = StdArc::new(Field::new_list_field(DataType::Boolean, true));
    let offsets = OffsetBuffer::from_lengths(lengths);
    let lists = ListArray::new(field, offsets, StdArc::new(elements), None);
    let column_type = list(ColumnType::Boolean);
    let division = division(
        &[("Flags", column_type, StdArc::new(lists))],
        ANY_NUMBER,
        ANY_SIZE,
    );
    let typed = division.rows.beside(&division.plan);
    let mut refused = Vec::new();
    let accepted = accepted(&division, &typed, u64::MAX, &mut refused);
    let mut runs = Vec::new();
    for run in accepted.runs {
        let mut rows = Vec::new();
        for accepted in &accepted.rows[run] {
            rows.push(accepted.row);
        }
        runs.push(rows);
    }
    assert_eq!(runs, [vec![0, 1], vec![2], vec![3], vec![5]]);
    assert_eq!(
        refused,
        [RefusedRow {
            row: 4,
            refusal: RowRefusal::Elements(200_001),
        }]
    );
}

#[nervix_primitives::test]
async fn refused_rows_keep_the_order_they_came_in() {
    let long = "x".repeat(900);
    let longer = "x".repeat(1_001);
    let values = [notes(&[&long, &longer, "short", &long, &longer, "short"])];
    let small = division(&[notes(&["short", "short"])], ANY_NUMBER, ANY_SIZE);
    let divided = divided(division(&values, ANY_NUMBER, size(&small, 0..2))).await;
    assert_eq!(divided.writes, [vec![2], vec![5]]);
    let mut refused = Vec::new();
    for RefusedRow { row, refusal } in &divided.refused {
        let is_value = match refusal {
            RowRefusal::Value(cell) => {
                let refused = RefusedValue::from(ValueRefusal::Text { characters: 1_000 });
                assert_eq!((cell.column, &cell.value), (0, &refused));
                true
            }
            RowRefusal::Size(_) => false,
            other => panic!("the row is refused for its text or its size: {other:?}"),
        };
        refused.push((*row, is_value));
    }
    assert_eq!(refused, [(0, false), (1, true), (3, false), (4, true)]);
    assert!(divided.refuses_values());
}

#[test]
fn a_division_takes_no_more_memory_than_it_says() {
    // Lists of the deepest kind, each with one element that is refused, and rows that are written
    // alone. Lists of a power of two items are asked for twice at most while they grow.
    const ROWS: usize = 1_024;

    let mut column_type = number(1, 0);
    let mut lists: ArrayRef = StdArc::new(Int64Array::from(vec![10; ROWS]));
    for _ in 0..32 {
        column_type = list(column_type);
        let field = StdArc::new(Field::new_list_field(lists.data_type().clone(), true));
        let offsets = OffsetBuffer::from_lengths([1; ROWS]);
        lists = StdArc::new(ListArray::new(field, offsets, lists, None));
    }
    let refusing = division(&[("Deep", column_type, lists)], 1, ANY_SIZE);
    let cancellation = Cancellation::cooperative();
    let divide = |division: &Division| {
        let mut charge = charge();
        let (taken, divided) = allocated(|| division.divide(u64::MAX, &mut charge, &cancellation));
        (taken, divided.expect("the node has the memory"))
    };
    let (taken, divided) = divide(&refusing);
    assert_eq!(divided.refused.len(), ROWS);
    let held = refusing.held_bytes();
    assert!(
        taken <= held,
        "the refused rows take {taken} bytes of {held}"
    );

    let writing = division(&[ids(1_024)], 1, ANY_SIZE);
    let (taken, divided) = divide(&writing);
    assert_eq!(divided.writes.len(), ROWS);
    // Every row was measured once, in an insert of its own.
    let typed = writing.rows.beside(&writing.plan);
    let accepted = accepted(&writing, &typed, u64::MAX, &mut Vec::new());
    let mut inserts = 0;
    let mut charge = charge();
    for row in accepted.rows.chunks(1) {
        let (insert, measured) =
            allocated(|| writing.measure(row, &typed, &mut charge, &cancellation));
        measured.expect("the node has the memory");
        inserts += insert;
    }
    let held = writing.held_bytes();
    let taken = taken - inserts;
    assert!(
        taken <= held,
        "the written rows take {taken} bytes of {held}"
    );
}

#[nervix_primitives::test]
async fn a_division_gives_its_memory_back() {
    let executor = Executor::default();
    division(&[ids(5)], 2, ANY_SIZE)
        .run(&executor)
        .await
        .expect("the node has the memory");
    assert_eq!(executor.snapshot().data.total_bytes, 0);
}
