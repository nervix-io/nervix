//! Outside the layer order: whatever a table and its columns are called, every statement names
//! exactly them, and its text reads back as the statement it was written from.

use nervix_arbitrary::{Arbitrary, Domain, Entropy};

use super::*;
use crate::{
    test_catalog::{AccountTable, GeneratedSizes},
    test_engine::Engine,
};

/// How a name is written that stands for itself, by Snowflake's rules for quoted names.
fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// A value that every column of this type takes.
fn value_for(column_type: &ColumnType) -> Binding<'static> {
    match column_type {
        ColumnType::Boolean => Binding::Boolean(true),
        ColumnType::Number { .. } => Binding::Integer(0),
        ColumnType::Double => Binding::Double(0.5),
        ColumnType::Text { .. } => Binding::Text("?"),
        ColumnType::Binary { .. } => Binding::Bytes(&[0x3F]),
        ColumnType::Instant { .. } => Binding::Instant(-1_000_000_000),
        ColumnType::Array { .. } => panic!("a list is written element by element"),
    }
}

/// What `statement` does in an account that holds `table` alone.
fn run<'a>(statement: &BoundStatement<'_>, tables: &'a [AccountTable]) -> Engine<'a> {
    let mut bindings = Vec::new();
    for binding in statement.bindings() {
        bindings.push(serde_json::to_value(binding).expect("a binding is written"));
    }
    Engine::reading(&statement.tree().to_string(), &bindings, tables)
}

fn check(bytes: &[u8]) {
    let (shape, names) = bytes.split_at(bytes.len() / 2);
    let mut entropy = Entropy::new(shape);
    let mut names = Arbitrary::new(names, Domain::Vocabulary);
    let tables = [AccountTable::generated(
        &mut names,
        &mut entropy,
        GeneratedSizes::Any,
        4,
        3,
    )];
    let [AccountTable { name: table, shown }] = &tables;
    let database = quoted(&table.database);
    let full_name = [&table.database, &table.schema, &table.table].map(|name| quoted(name));
    let full_name = full_name.join(".");

    let description = table.description();
    assert_eq!(
        description.tree().to_string(),
        format!("DESCRIBE TABLE {full_name}")
    );
    description
        .check_text()
        .expect("the description reads back");

    let lookup = facts_lookup(table);
    lookup.check_text().expect("the lookup reads back");
    let views = format!(
        " FROM {database}.INFORMATION_SCHEMA.TABLES AS T JOIN \
         {database}.INFORMATION_SCHEMA.COLUMNS AS C ON "
    );
    assert!(lookup.tree().to_string().contains(&views));
    assert_eq!(run(&lookup, &tables).rows().len(), shown.columns.len());

    let plan = shown.plan(table.clone());
    plan.check_text().expect("the insert of one row reads back");
    let mut columns = Vec::new();
    for column in &shown.columns {
        columns.push(column.name.clone());
    }
    let count = entropy.count(3) + 1;
    let mut insert = RowInsert::begin(&plan, count);
    for _ in 0..count {
        let mut scalars = Vec::new();
        for column in plan.columns() {
            let (leaf, depth) = column.column_type.innermost();
            if depth == 0 {
                let is_missing = !column.is_required && entropy.flag();
                scalars.push((!is_missing).then(|| value_for(leaf)));
            }
        }
        let row = insert.push_row(scalars);
        let lists = plan
            .columns()
            .iter()
            .filter(|column| column.column_type.innermost().1 > 0);
        for (list, column) in lists.enumerate() {
            let (leaf, depth) = column.column_type.innermost();
            match entropy.byte() % 3 {
                0 if !column.is_required => {}
                1 => insert.push_element(list, row, &vec![0; depth - 1], None),
                _ => insert.push_element(list, row, &vec![0; depth], Some(value_for(leaf))),
            }
        }
    }
    let statement = insert.finish();
    statement.check_text().expect("the insert reads back");
    let quoted_columns = columns.iter().map(|name| quoted(name)).collect::<Vec<_>>();
    let head = format!("INSERT INTO {full_name} ({}) ", quoted_columns.join(", "));
    assert!(statement.tree().to_string().starts_with(&head));
    let appended = run(&statement, &tables)
        .insert()
        .expect("every name exists");
    assert_eq!(appended.table, *table);
    assert_eq!(appended.columns, columns);
    assert_eq!(appended.rows.len(), count);
}

#[test]
fn bolero_every_statement_names_its_table_and_columns_exactly() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(1024)
        .for_each(check);
}
