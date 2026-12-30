//! Outside the layer order: the text of every statement, and what its rows read back as.

use serde_json::{Value as Json, json};

use super::{column_type::ColumnTypeError, *};
use crate::{
    test_catalog::{AccountTable, LAST_DDL, ShownColumn, ShownTable},
    test_engine::{Appended, Engine, Stored},
};

fn table() -> TableReference {
    TableReference {
        database: "LAB".to_owned(),
        schema: "PUBLIC".to_owned(),
        table: "Measurements".to_owned(),
    }
}

fn number(precision: u8, scale: u8) -> ColumnType {
    ColumnType::Number { precision, scale }
}

fn array(element: ColumnType) -> ColumnType {
    ColumnType::Array {
        element: Box::new(element),
        required: true,
    }
}

fn shown(columns: &[(&str, ColumnType)]) -> ShownTable {
    let mut shown = Vec::new();
    for (name, column_type) in columns {
        shown.push(ShownColumn::of_type(name, column_type));
    }
    ShownTable::with(shown)
}

fn plan(columns: &[(&str, ColumnType)]) -> InsertPlan {
    shown(columns).plan(table())
}

fn text(statement: &BoundStatement<'_>) -> String {
    statement.tree().to_string()
}

/// `text` with every run of blanks as one, as statements are written.
fn one_line(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// The guard of an insert into two columns, whose facts are written as `facts`.
fn guard(facts: &str) -> String {
    format!(
        r#"WHERE EXISTS (SELECT 1 FROM "LAB".INFORMATION_SCHEMA.TABLES AS T
    WHERE T.TABLE_SCHEMA = ? AND T.TABLE_NAME = ? AND T.TABLE_TYPE = ?
    AND DATE_PART(EPOCH_NANOSECOND, T.LAST_DDL) IS NOT DISTINCT FROM ?)
  AND (SELECT COUNT(*) FROM "LAB".INFORMATION_SCHEMA.COLUMNS AS C
    JOIN (VALUES {facts}) AS EXPECTED
      (COLUMN_NAME, DATA_TYPE, NUMERIC_PRECISION, NUMERIC_SCALE, CHARACTER_MAXIMUM_LENGTH)
    ON C.COLUMN_NAME = EXPECTED.COLUMN_NAME AND C.DATA_TYPE = EXPECTED.DATA_TYPE
      AND C.NUMERIC_PRECISION IS NOT DISTINCT FROM CAST(EXPECTED.NUMERIC_PRECISION AS NUMBER(38, 0))
      AND C.NUMERIC_SCALE IS NOT DISTINCT FROM CAST(EXPECTED.NUMERIC_SCALE AS NUMBER(38, 0))
      AND C.CHARACTER_MAXIMUM_LENGTH IS NOT DISTINCT FROM
        CAST(EXPECTED.CHARACTER_MAXIMUM_LENGTH AS NUMBER(38, 0))
    WHERE C.TABLE_SCHEMA = ? AND C.TABLE_NAME = ?) = 2"#
    )
}

#[test]
fn rows_are_inserted_as_typed_bound_values_behind_the_guard() {
    let plan = plan(&[("Device", number(19, 0)), ("Value", number(10, 2))]);
    let mut insert = RowInsert::begin(&plan, 2);
    insert.push_row([
        Some(Binding::Integer(7)),
        Some(Binding::Decimal("20.00".to_owned())),
    ]);
    insert.push_row([Some(Binding::Integer(7)), None]);
    let statement = insert.finish();
    let guard = guard("(?, ?, ?, ?, NULL), (?, ?, ?, ?, NULL)");
    let expected = one_line(&format!(
        r#"INSERT INTO "LAB"."PUBLIC"."Measurements" ("Device", "Value")
           SELECT CAST(INPUT.VALUE_1 AS NUMBER(19, 0)), CAST(INPUT.VALUE_2 AS NUMBER(10, 2))
           FROM (VALUES (?, ?), (?, NULL)) AS INPUT (VALUE_1, VALUE_2) {guard}"#
    ));
    assert_eq!(text(&statement), expected);
    let bindings = serde_json::to_value(statement.bindings()).expect("bindings are written");
    assert_eq!(
        bindings,
        json!([
            {"type": "FIXED", "value": "7"},
            {"type": "TEXT", "value": "20.00"},
            {"type": "FIXED", "value": "7"},
            {"type": "TEXT", "value": "PUBLIC"},
            {"type": "TEXT", "value": "Measurements"},
            {"type": "TEXT", "value": "BASE TABLE"},
            {"type": "FIXED", "value": "1796515200123456789"},
            {"type": "TEXT", "value": "Device"},
            {"type": "TEXT", "value": "NUMBER"},
            {"type": "FIXED", "value": "19"},
            {"type": "FIXED", "value": "0"},
            {"type": "TEXT", "value": "Value"},
            {"type": "TEXT", "value": "NUMBER"},
            {"type": "FIXED", "value": "10"},
            {"type": "FIXED", "value": "2"},
            {"type": "TEXT", "value": "PUBLIC"},
            {"type": "TEXT", "value": "Measurements"},
        ])
    );
    statement.check_text().expect("the text is this statement");
}

#[test]
fn text_and_bytes_are_cast_without_the_length_of_their_column() {
    let plan = plan(&[
        ("Name", ColumnType::Text { characters: 20 }),
        ("Raw", ColumnType::Binary { bytes: 8 }),
        ("Ok", ColumnType::Boolean),
        ("F", ColumnType::Double),
        ("At", ColumnType::Instant { digits: 9 }),
    ]);
    let mut insert = RowInsert::begin(&plan, 1);
    insert.push_row([None, None, None, None, None]);
    let written = text(&insert.finish());
    assert!(
        written.contains(
            "SELECT CAST(INPUT.VALUE_1 AS VARCHAR), TO_BINARY(INPUT.VALUE_2, 'HEX'), \
             CAST(INPUT.VALUE_3 AS BOOLEAN), CAST(INPUT.VALUE_4 AS FLOAT), CAST(INPUT.VALUE_5 AS \
             TIMESTAMP_LTZ(9)) FROM (VALUES (NULL, NULL, NULL, NULL, NULL)) AS INPUT"
        ),
        "{written}"
    );
}

#[test]
fn lists_are_put_together_from_the_rows_of_their_elements() {
    let plan = plan(&[("Id", number(19, 0)), ("Deep", array(array(number(20, 0))))]);
    let mut insert = RowInsert::begin(&plan, 2);
    let first = insert.push_row([Some(Binding::Integer(1))]);
    insert.push_element(0, first, &[0, 0], Some(Binding::Integer(7)));
    insert.push_element(0, first, &[1], None);
    let second = insert.push_row([Some(Binding::Integer(2))]);
    insert.push_element(0, second, &[], None);
    let statement = insert.finish();
    let guard = guard("(?, ?, ?, ?, NULL), (?, ?, NULL, NULL, NULL)");
    let expected = one_line(&format!(
        r#"INSERT INTO "LAB"."PUBLIC"."Measurements" ("Id", "Deep")
           WITH LIST_1_LEVEL_2 AS (SELECT ROW_ID, POSITION_1, POSITION_2,
               CAST(LEAF AS NUMBER(20, 0)) AS ITEM
               FROM (VALUES (0, 0, 0, ?), (0, 1, NULL, NULL), (1, NULL, NULL, NULL))
                 AS LEAVES (ROW_ID, POSITION_1, POSITION_2, LEAF)),
             LIST_1_LEVEL_1 AS (SELECT ROW_ID, POSITION_1,
               CASE WHEN POSITION_1 IS NULL THEN NULL ELSE
                 COALESCE(ARRAY_AGG(ITEM) WITHIN GROUP (ORDER BY POSITION_2), ARRAY_CONSTRUCT())
               END AS ITEM
               FROM LIST_1_LEVEL_2 GROUP BY ROW_ID, POSITION_1),
             LIST_1 AS (SELECT ROW_ID,
               COALESCE(ARRAY_AGG(ITEM) WITHIN GROUP (ORDER BY POSITION_1), ARRAY_CONSTRUCT())
               AS ITEM
               FROM LIST_1_LEVEL_1 GROUP BY ROW_ID)
           SELECT CAST(INPUT.VALUE_1 AS NUMBER(19, 0)),
             CAST(LIST_1.ITEM AS ARRAY(ARRAY(NUMBER(20, 0) NOT NULL) NOT NULL))
           FROM (VALUES (0, ?), (1, ?)) AS INPUT (ROW_ID, VALUE_1)
           LEFT JOIN LIST_1 ON LIST_1.ROW_ID = INPUT.ROW_ID {guard}"#
    ));
    assert_eq!(text(&statement), expected);
    statement.check_text().expect("the text is this statement");
}

#[test]
fn the_lookups_name_the_table_exactly() {
    let table = TableReference {
        database: "a\"b".to_owned(),
        schema: "O'Reilly".to_owned(),
        table: "two.words \u{1F600}".to_owned(),
    };
    let description = table.description();
    assert_eq!(
        text(&description),
        "DESCRIBE TABLE \"a\"\"b\".\"O'Reilly\".\"two.words \u{1F600}\""
    );
    assert!(description.bindings().is_empty());
    description
        .check_text()
        .expect("the text is this statement");

    let facts = facts_lookup(&table);
    assert_eq!(
        text(&facts),
        one_line(
            r#"SELECT T.TABLE_TYPE, DATE_PART(EPOCH_NANOSECOND, T.LAST_DDL), C.COLUMN_NAME,
                 C.DATA_TYPE, C.NUMERIC_PRECISION, C.NUMERIC_SCALE, C.CHARACTER_MAXIMUM_LENGTH,
                 C.IS_IDENTITY
               FROM "a""b".INFORMATION_SCHEMA.TABLES AS T
               JOIN "a""b".INFORMATION_SCHEMA.COLUMNS AS C
                 ON C.TABLE_SCHEMA = T.TABLE_SCHEMA AND C.TABLE_NAME = T.TABLE_NAME
               WHERE T.TABLE_SCHEMA = ? AND T.TABLE_NAME = ?"#
        )
    );
    assert_eq!(
        serde_json::to_value(facts.bindings()).expect("bindings are written"),
        json!([
            {"type": "TEXT", "value": "O'Reilly"},
            {"type": "TEXT", "value": "two.words \u{1F600}"},
        ])
    );
    facts.check_text().expect("the text is this statement");
}

#[test]
fn autocommit_is_asked_for_by_its_name_and_for_the_session() {
    let lookup = autocommit_lookup();
    assert_eq!(
        text(&lookup),
        "SHOW PARAMETERS LIKE 'AUTOCOMMIT' IN SESSION"
    );
    assert!(lookup.bindings().is_empty());
}

#[test]
fn a_row_of_facts_is_read_by_the_order_the_lookup_asks_in() {
    let row = [
        Some("BASE TABLE"),
        Some("1796515200123456789"),
        Some("Value"),
        Some("NUMBER"),
        Some("10"),
        Some("2"),
        None,
        Some("YES"),
    ];
    assert_eq!(row.len(), FACT_COLUMNS);
    let expected = FactRow {
        table_type: "BASE TABLE".to_owned(),
        last_ddl: Some(1_796_515_200_123_456_789),
        column: ColumnFacts {
            name: "Value".to_owned(),
            data_type: "NUMBER".to_owned(),
            sizes: [Some(10), Some(2), None],
        },
        is_identity: true,
    };
    assert_eq!(FactRow::of(&row), Some(expected.clone()));

    let mut unknown = row;
    unknown[1] = None;
    unknown[7] = Some("NO");
    let read = FactRow::of(&unknown).expect("a table can lack the time of its last change");
    assert_eq!(read.last_ddl, None);
    assert!(!read.is_identity);
    unknown[7] = None;
    assert_eq!(FactRow::of(&unknown), Some(read));

    for (cell, value) in [
        (0, None),
        (1, Some("yesterday")),
        (2, None),
        (3, None),
        (4, Some("10.5")),
        (6, Some("")),
    ] {
        let mut damaged = row;
        damaged[cell] = value;
        assert_eq!(FactRow::of(&damaged), None, "cell {cell}: {value:?}");
    }
    assert_eq!(FactRow::of(&row[..FACT_COLUMNS - 1]), None);
    assert_eq!(FactRow::of(&[]), None);
}

/// The deepest list a mapping may hold is one whose insert, and whose type, can be read back.
#[test]
fn the_deepest_declared_list_reads_back() {
    let mut deepest = number(20, 0);
    for _ in 0..nervix_models::SNOWFLAKE_LIST_LEVELS {
        deepest = array(deepest);
    }
    let written = deepest.data_type().to_string();
    assert_eq!(
        ColumnType::read(&written).expect("the type is read"),
        deepest
    );

    let positions = [0; nervix_models::SNOWFLAKE_LIST_LEVELS];
    let plan = plan(&[("Deep", deepest)]);
    let mut insert = RowInsert::begin(&plan, 1);
    let row = insert.push_row([]);
    insert.push_element(0, row, &positions, Some(Binding::Integer(7)));
    let statement = insert.finish();
    statement.check_text().expect("the text is this statement");
}

#[test]
fn a_type_deeper_than_the_library_follows_is_refused() {
    let mut deep = number(20, 0);
    for _ in 0..READ_DEPTH {
        deep = array(deep);
    }
    let refused =
        ColumnType::read(&deep.data_type().to_string()).expect_err("the type is too deep");
    assert!(matches!(
        refused.current_context(),
        ColumnTypeError::Unreadable
    ));
}

#[test]
fn a_name_the_library_writes_as_another_one_is_refused() {
    // Both are written with their quotes unchanged, so they read back as a shorter name.
    for name in ["a\"\"b", "a\\\"b"] {
        let table = TableReference {
            table: name.to_owned(),
            ..table()
        };
        let refused = table
            .description()
            .check_text()
            .expect_err("the name does not survive");
        assert!(
            matches!(
                refused.current_context(),
                StatementTextError::Changed | StatementTextError::Unreadable
            ),
            "{name}: {refused:?}"
        );
    }
}

/// An account with the table `shown` and others of the same name, whose definitions differ. Only the
/// table's own may count.
fn account(shown: &ShownTable) -> Vec<AccountTable> {
    let mut other = shown.clone();
    other.last_ddl = Some(LAST_DDL - 1);
    for column in &mut other.columns {
        column.data_type = "VARIANT".to_owned();
    }
    let elsewhere = TableReference {
        schema: "Public".to_owned(),
        ..table()
    };
    let in_another_database = TableReference {
        database: "lab".to_owned(),
        ..table()
    };
    let beside = TableReference {
        table: "MEASUREMENTS".to_owned(),
        ..table()
    };
    let mut tables = Vec::new();
    for name in [elsewhere, in_another_database, beside] {
        tables.push(AccountTable {
            name,
            shown: other.clone(),
        });
    }
    tables.push(AccountTable {
        name: table(),
        shown: shown.clone(),
    });
    tables
}

/// The values bound to `statement`, the first placeholder's first.
fn bound(statement: &BoundStatement<'_>) -> Vec<Json> {
    let mut bound = Vec::new();
    for binding in statement.bindings() {
        bound.push(serde_json::to_value(binding).expect("a binding is written"));
    }
    bound
}

/// What `statement` appends where the table is as `shown` says, in the order of the values.
fn appended(statement: &BoundStatement<'_>, shown: &ShownTable) -> Option<Appended> {
    let tables = account(shown);
    let mut appended = Engine::reading(&text(statement), &bound(statement), &tables).insert()?;
    appended.rows.sort();
    Some(appended)
}

fn stored(text: &str) -> Stored {
    Stored::Text(text.to_owned())
}

#[test]
fn every_value_is_stored_in_the_row_and_the_place_it_was_pushed_for() {
    let shown = shown(&[
        ("First", array(ColumnType::Double)),
        ("Name", ColumnType::Text { characters: 20 }),
        ("Second", array(array(ColumnType::Text { characters: 20 }))),
        ("Id", number(20, 0)),
    ]);
    let plan = shown.plan(table());
    let mut insert = RowInsert::begin(&plan, 3);
    let first = insert.push_row([Some(Binding::Text("a")), None]);
    insert.push_element(1, first, &[0, 0], Some(Binding::Text("deep")));
    insert.push_element(1, first, &[1], None);
    insert.push_element(1, first, &[2, 0], Some(Binding::Text("NULL")));
    insert.push_element(1, first, &[2, 1], Some(Binding::Text("")));
    insert.push_element(0, first, &[0], Some(Binding::Double(0.5)));
    let second = insert.push_row([Some(Binding::Text("b")), Some(Binding::Integer(2))]);
    insert.push_element(0, second, &[0], Some(Binding::Double(1.5)));
    insert.push_element(0, second, &[1], Some(Binding::Double(-0.0)));
    insert.push_element(0, second, &[2], Some(Binding::Double(f64::NAN)));
    let third = insert.push_row([None, Some(Binding::Integer(-3))]);
    insert.push_element(0, third, &[], None);
    insert.push_element(1, third, &[], None);

    let list = Stored::List;
    let appended = appended(&insert.finish(), &shown).expect("every name exists");
    assert_eq!(appended.table, table());
    assert_eq!(appended.columns, ["First", "Name", "Second", "Id"]);
    let mut expected = [
        vec![
            list(vec![Stored::double(0.5)]),
            stored("a"),
            list(vec![
                list(vec![stored("deep")]),
                list(Vec::new()),
                list(vec![stored("NULL"), stored("")]),
            ]),
            Stored::Null,
        ],
        vec![
            list(vec![
                Stored::double(1.5),
                Stored::double(-0.0),
                Stored::double(f64::NAN),
            ]),
            stored("b"),
            Stored::Null,
            Stored::integer(2),
        ],
        vec![
            list(Vec::new()),
            Stored::Null,
            list(Vec::new()),
            Stored::integer(-3),
        ],
    ];
    expected.sort();
    assert_eq!(appended.rows, expected);
}

#[test]
fn a_list_column_that_no_row_fills_stays_missing_in_every_row() {
    let shown = shown(&[
        ("Id", number(19, 0)),
        ("Flat", array(number(19, 0))),
        ("Deep", array(array(ColumnType::Double))),
    ]);
    let plan = shown.plan(table());
    let mut insert = RowInsert::begin(&plan, 2);
    insert.push_row([Some(Binding::Integer(1))]);
    let second = insert.push_row([Some(Binding::Integer(2))]);
    insert.push_element(0, second, &[0], Some(Binding::Integer(7)));
    let statement = insert.finish();
    statement.check_text().expect("the text is this statement");
    let appended = appended(&statement, &shown).expect("every name exists");
    let seven = Stored::List(vec![Stored::integer(7)]);
    assert_eq!(
        appended.rows,
        [
            vec![Stored::integer(1), Stored::Null, Stored::Null],
            vec![Stored::integer(2), seven, Stored::Null],
        ]
    );
}

/// The two rows that the guard lets through or holds back.
fn guarded(plan: &InsertPlan) -> BoundStatement<'_> {
    let mut insert = RowInsert::begin(plan, 2);
    for id in [1, 2] {
        insert.push_row([
            Some(Binding::Integer(id)),
            Some(Binding::Decimal("20.25".to_owned())),
            Some(Binding::Text("a")),
        ]);
    }
    insert.finish()
}

#[test]
fn the_guard_holds_every_row_back_once_the_table_is_another_one() {
    let mut checked = shown(&[
        ("Id", number(19, 0)),
        ("Value", number(10, 2)),
        ("Note", ColumnType::Text { characters: 20 }),
        ("Unmapped", ColumnType::Boolean),
    ]);
    hold_to_the_guard(&checked, Some(LAST_DDL + 1));
    hold_to_the_guard(&checked, None);
    // Snowflake states no time of the last change for a table that nothing changed for long.
    checked.last_ddl = None;
    hold_to_the_guard(&checked, Some(LAST_DDL));
}

/// Changes the table `checked` after its check in every way there is. `last_ddl` is another time of
/// its last change than the one it had then.
fn hold_to_the_guard(checked: &ShownTable, last_ddl: Option<i64>) {
    let mut mapped = checked.clone();
    mapped.columns.truncate(3);
    let plan = mapped.plan(table());
    let written = guarded(&plan);
    let rows = |shown: &ShownTable| {
        let appended = appended(&written, shown);
        appended.map(|appended| appended.rows.len())
    };
    assert_eq!(rows(checked), Some(2));

    let changed = |change: &dyn Fn(&mut ShownTable)| {
        let mut shown = checked.clone();
        change(&mut shown);
        rows(&shown)
    };
    let replaced = |place: usize, column_type: ColumnType| {
        changed(&|shown| {
            let name = shown.columns[place].name.clone();
            shown.columns[place] = ShownColumn::of_type(&name, &column_type);
        })
    };
    // The definition changed in a way that no other fact shows.
    assert_eq!(changed(&|shown| shown.last_ddl = last_ddl), Some(0));
    assert_eq!(
        changed(&|shown| shown.table_type = "VIEW".to_owned()),
        Some(0)
    );
    // The facts of a column changed, and the time of the change is not seen.
    assert_eq!(replaced(0, ColumnType::Double), Some(0));
    assert_eq!(replaced(0, number(18, 0)), Some(0));
    assert_eq!(replaced(1, number(10, 1)), Some(0));
    assert_eq!(replaced(1, number(12, 2)), Some(0));
    assert_eq!(replaced(2, ColumnType::Text { characters: 19 }), Some(0));
    assert_eq!(changed(&|shown| shown.columns[1].sizes[1] = None), Some(0));
    // Snowflake refuses a statement whose names are gone.
    assert_eq!(
        changed(&|shown| shown.columns[1].name = "value".to_owned()),
        None
    );
    assert_eq!(changed(&|shown| drop(shown.columns.remove(1))), None);
    let nowhere = Engine::reading(&text(&written), &bound(&written), &[]);
    assert_eq!(nowhere.insert(), None);
    // A column that is not written may change as it likes, as long as the time of the last change
    // is not known either.
    assert_eq!(replaced(3, number(1, 0)), Some(2));
}

#[test]
fn the_lookup_reads_the_facts_of_its_own_table() {
    let mut shown = shown(&[
        ("Id", number(19, 0)),
        ("Note", ColumnType::Text { characters: 20 }),
        ("Axes", array(ColumnType::Double)),
    ]);
    shown.columns[0].is_identity = true;
    let tables = account(&shown);
    let table = table();
    let lookup = facts_lookup(&table);
    let mut returned = Engine::reading(&text(&lookup), &bound(&lookup), &tables).rows();
    returned.sort();
    let mut expected = [
        vec![
            stored("Id"),
            stored("NUMBER"),
            Stored::integer(19),
            Stored::integer(0),
        ],
        vec![stored("Note"), stored("TEXT"), Stored::Null, Stored::Null],
        vec![stored("Axes"), stored("ARRAY"), Stored::Null, Stored::Null],
    ];
    for (place, row) in expected.iter_mut().enumerate() {
        row.push(match place {
            1 => Stored::integer(20),
            _ => Stored::Null,
        });
        row.push(stored(if place == 0 { "YES" } else { "NO" }));
        row.splice(
            0..0,
            [stored("BASE TABLE"), Stored::integer(LAST_DDL.into())],
        );
    }
    expected.sort();
    assert_eq!(returned, expected);
}

#[test]
fn a_table_nothing_changed_since_is_guarded_by_a_missing_change() {
    let mut plan = plan(&[("Id", number(19, 0))]);
    plan = InsertPlan::new(
        table(),
        TableFacts {
            last_ddl: None,
            table_type: "BASE TABLE".to_owned(),
            columns: vec![ColumnFacts {
                name: "Id".to_owned(),
                data_type: "NUMBER".to_owned(),
                sizes: [None; 3],
            }],
        },
        plan.columns().to_vec(),
    );
    let mut insert = RowInsert::begin(&plan, 1);
    insert.push_row([Some(Binding::Integer(1))]);
    let statement = insert.finish();
    let written = text(&statement);
    assert!(
        written.contains("DATE_PART(EPOCH_NANOSECOND, T.LAST_DDL) IS NOT DISTINCT FROM NULL"),
        "{written}"
    );
    assert!(
        written.contains("(VALUES (?, ?, NULL, NULL, NULL))"),
        "{written}"
    );
    statement.check_text().expect("the text is this statement");
}

#[test]
fn debug_never_shows_a_statement() {
    let shown = format!("{:?}", table().description());
    assert_eq!(shown, "BoundStatement { bindings: 0, .. }");
}
