//! Outside the layer order: what inserts of every shape allocate, beside the figures that are
//! charged for them.

use super::*;
use crate::{
    statement::{BoundStatement, ColumnFacts, InsertColumn, RowInsert, TableFacts, TableReference},
    test_allocations::allocated,
};

fn short_name(number: usize) -> String {
    number.to_string()
}

/// The longest name Snowflake takes, in the longest characters there are.
fn longest_name(number: usize) -> String {
    let mut name = number.to_string();
    name.extend(std::iter::repeat_n('\u{1F600}', 255 - name.len()));
    name
}

fn nested(levels: usize) -> ColumnType {
    let mut column_type = ColumnType::Number {
        precision: 38,
        scale: 37,
    };
    for _ in 0..levels {
        column_type = ColumnType::Array {
            element: Box::new(column_type),
            required: true,
        };
    }
    column_type
}

/// A plan with one column for each entry of `levels`, which nests as many lists. Every name in it
/// is one that `name` gives.
fn plan(levels: &[usize], name: fn(usize) -> String) -> InsertPlan {
    let mut columns = Vec::new();
    let mut facts = Vec::new();
    for (number, levels) in levels.iter().enumerate() {
        columns.push(InsertColumn {
            name: name(number),
            column_type: nested(*levels),
            is_required: true,
        });
        facts.push(ColumnFacts {
            name: name(number),
            data_type: "TIMESTAMP_LTZ".to_owned(),
            sizes: [Some(i64::MAX); 3],
        });
    }
    let table = TableReference {
        database: name(0),
        schema: name(1),
        table: name(2),
    };
    let facts = TableFacts {
        table_type: "BASE TABLE".to_owned(),
        last_ddl: Some(i64::MAX),
        columns: facts,
    };
    InsertPlan::new(table, facts, columns)
}

/// The insert of `rows` rows. Each of their lists holds `elements` elements, all of them in the
/// first list of the innermost level.
fn insert<'a>(
    plan: &'a InsertPlan,
    levels: &[usize],
    rows: usize,
    elements: usize,
) -> BoundStatement<'a> {
    let value = || Some(Binding::Integer(i128::from(u64::MAX)));
    let scalars = levels.iter().filter(|levels| **levels == 0).count();
    let mut insert = RowInsert::begin(plan, rows);
    let mut positions = Vec::new();
    for _ in 0..rows {
        let row = insert.push_row(std::iter::repeat_with(value).take(scalars));
        for (list, levels) in levels.iter().filter(|levels| **levels > 0).enumerate() {
            for element in 0..elements {
                positions.clear();
                positions.resize(levels - 1, 0);
                positions.push(element);
                insert.push_element(list, row, &positions, value());
            }
        }
    }
    insert.finish()
}

fn hold_to_the_charge(name: fn(usize) -> String) {
    let shapes: [&[usize]; 10] = [
        &[0],
        &[0; 10],
        &[0; 200],
        &[1],
        &[2],
        &[8],
        &[32],
        &[1; 20],
        &[1; 100],
        &[0, 1, 2, 0, 3],
    ];
    for levels in shapes {
        let plan = plan(levels, name);
        // Lists without an element leave the row that fills an empty list of elements to the frame.
        for (rows, elements) in [(1, 0), (1, 1), (1, 1_000), (100, 3), (1_000, 1), (3_000, 0)] {
            let (taken, statement) = allocated(|| insert(&plan, levels, rows, elements));
            drop(statement);
            let mut charged = HeldBytes::default();
            charged.include(plan.frame_bytes());
            charged.add(rows, plan.row_bytes().arch_into());
            for levels in levels.iter().filter(|levels| **levels > 0) {
                charged.add(
                    rows * elements,
                    InsertPlan::element_bytes(*levels).arch_into(),
                );
            }
            let charged = charged.total();
            assert!(
                taken <= charged,
                "{rows} rows with {elements} elements in each list of columns nested {levels:?} \
                 take {taken} bytes of {charged}"
            );
        }
        let (taken, checked) = allocated(|| plan.check_text());
        checked.expect("the text is this statement");
        let charged = plan.text_check_bytes();
        assert!(
            taken <= charged,
            "reading back the insert for columns nested {levels:?} takes {taken} bytes of \
             {charged}"
        );
    }
}

#[test]
fn an_insert_of_any_shape_takes_no_more_than_is_charged_for_it() {
    hold_to_the_charge(short_name);
}

#[test]
fn an_insert_with_the_longest_names_takes_no_more_than_is_charged_for_it() {
    hold_to_the_charge(longest_name);
}
