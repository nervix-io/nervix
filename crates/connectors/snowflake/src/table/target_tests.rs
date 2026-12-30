//! Outside the layer order: which tables take the mapped values, what a check asks Snowflake, and
//! how a table that cannot be used reads.

use std::collections::BTreeSet;

use arrow_schema::{DataType, Field, TimeUnit};
use http::StatusCode;
use nervix_models::ExternalErrorCode;
use nervix_primitives::sync::StdArc;
use nervix_test_environment::snowflake::ScriptedReply;
use serde_json::{Value as Json, json};
use uuid::Uuid;

use super::*;
use crate::{
    sql_api::{Question, StatementAnswer},
    table::test_table::{list, mapped, measurements, number},
    test_account::{Cells, TestAccount, cells, failed, finished, refused, result},
    test_allocations::allocated,
    test_catalog::{
        DESCRIPTION, FACTS, LAST_DDL, PARAMETERS, ShownColumn, ShownTable, autocommit,
        parameter_row,
    },
};

/// What `O` reads of an answer with these rows.
fn answered<O: StatementOutput>(
    columns: &[&str],
    rows: &[Cells],
) -> error_stack::Result<O, AnswerError> {
    let body = result(columns, rows, &[]).to_string();
    let answer = StatementAnswer::read(Question::Submission, StatusCode::OK, body.as_bytes())?;
    let StatementAnswer::Finished(result) = answer else {
        panic!("the statement is finished");
    };
    O::read(&result)
}

/// What both lookups of `table` give.
fn looked_up(table: &ShownTable, values: &[(&str, DataType)]) -> TargetCheck {
    TargetCheck {
        table: measurements(),
        mapped: mapped(values),
        facts: answered(&FACTS, &table.fact_rows()).expect("the facts are readable"),
        description: answered(&DESCRIPTION, &table.description_rows())
            .expect("the description is readable"),
    }
}

fn check(
    table: &ShownTable,
    values: &[(&str, DataType)],
) -> error_stack::Result<InsertPlan, TargetError> {
    let nothing = Executor::default().charge_nothing(DataKind::Emitting);
    looked_up(table, values).run(&mut GrowingCharge::new(nothing))
}

fn readings() -> ShownTable {
    ShownTable::with(vec![
        ShownColumn::number("Device", 19, 0).required(),
        ShownColumn::number("Value", 5, 2),
        ShownColumn::text("Note", 100),
    ])
}

/// One value for each column of [`readings`], in another order.
fn values() -> Vec<(&'static str, DataType)> {
    vec![
        ("Note", DataType::Utf8),
        ("Device", DataType::Int64),
        ("Value", DataType::Decimal128(5, 2)),
    ]
}

/// The table as `change` leaves it.
fn changed(change: impl FnOnce(&mut ShownTable)) -> ShownTable {
    let mut table = readings();
    change(&mut table);
    table
}

#[test]
fn an_insert_fills_the_mapped_columns_and_keeps_what_the_table_showed_of_them() {
    let plan = check(&readings(), &values()).expect("the table takes every value");
    let mut shown = Vec::new();
    for column in plan.columns() {
        shown.push((
            column.name.as_str(),
            column.column_type.clone(),
            column.is_required,
        ));
    }
    assert_eq!(
        shown,
        [
            ("Note", ColumnType::Text { characters: 100 }, false),
            ("Device", number(19, 0), true),
            ("Value", number(5, 2), false),
        ]
    );
    let facts = |name: &str, data_type: &str, sizes| ColumnFacts {
        name: name.to_owned(),
        data_type: data_type.to_owned(),
        sizes,
    };
    let facts = TableFacts {
        table_type: "BASE TABLE".to_owned(),
        last_ddl: Some(LAST_DDL),
        columns: vec![
            facts("Note", "TEXT", [None, None, Some(100)]),
            facts("Device", "NUMBER", [Some(19), Some(0), None]),
            facts("Value", "NUMBER", [Some(5), Some(2), None]),
        ],
    };
    assert_eq!(
        plan,
        InsertPlan::new(measurements(), facts, plan.columns().to_vec())
    );
}

#[test]
fn a_table_without_a_time_of_its_last_change_is_still_usable() {
    // Snowflake shows none for a very old table until its next change.
    let table = changed(|table| table.last_ddl = None);
    check(&table, &values()).expect("the table takes every value");
}

#[test]
fn every_kind_of_value_finds_its_column() {
    let nanoseconds = DataType::Timestamp(TimeUnit::Nanosecond, None);
    let list_of =
        |element: DataType| DataType::List(StdArc::new(Field::new_list_field(element, true)));
    let array_of = |element: DataType, length| {
        DataType::FixedSizeList(StdArc::new(Field::new_list_field(element, true)), length)
    };
    let table = ShownTable::with(vec![
        ShownColumn::typed("Ok", "BOOLEAN", "BOOLEAN"),
        ShownColumn::number("Id", 20, 0),
        ShownColumn::typed("Value", "FLOAT", "FLOAT"),
        ShownColumn::typed("Raw", "BINARY(8388608)", "BINARY"),
        ShownColumn::typed("At", "TIMESTAMP_LTZ(9)", "TIMESTAMP_LTZ"),
        ShownColumn::typed("Axes", "ARRAY(FLOAT NOT NULL)", "ARRAY"),
        ShownColumn::typed("Deep", "ARRAY(ARRAY(NUMBER(19,0)))", "ARRAY"),
    ]);
    let values = [
        ("Ok", DataType::Boolean),
        ("Id", DataType::UInt64),
        ("Value", DataType::Float64),
        ("Raw", DataType::Binary),
        ("At", nanoseconds),
        ("Axes", array_of(DataType::Float64, 3)),
        ("Deep", list_of(list_of(DataType::Int64))),
    ];
    let plan = check(&table, &values).expect("the table takes every value");
    let mut types = Vec::new();
    for column in plan.columns() {
        types.push(column.column_type.clone());
    }
    let optional = |element: ColumnType| ColumnType::Array {
        element: Box::new(element),
        required: false,
    };
    assert_eq!(
        types,
        [
            ColumnType::Boolean,
            number(20, 0),
            ColumnType::Double,
            ColumnType::Binary { bytes: 8_388_608 },
            ColumnType::Instant { digits: 9 },
            list(ColumnType::Double),
            optional(optional(number(19, 0))),
        ]
    );
}

/// A table that cannot take the values mapped to it.
struct Mismatch {
    table: ShownTable,
    values: Vec<(&'static str, DataType)>,
    error: TargetError,
    /// The beginning of what is said about it.
    text: &'static str,
}

#[test]
fn a_table_that_cannot_take_the_values_says_why() {
    let column = |name: &str| name.to_owned();
    let replaced = |place: usize, shown: ShownColumn| changed(|table| table.columns[place] = shown);
    let cases = [
        Mismatch {
            table: changed(|table| table.table_type = "VIEW".to_owned()),
            values: values(),
            error: TargetError::Kind,
            text: "it is no BASE TABLE, the kind of table rows are inserted into",
        },
        Mismatch {
            table: readings(),
            values: vec![("Device", DataType::Int64), ("value", DataType::Int64)],
            error: TargetError::MissingColumn {
                column: column("value"),
            },
            text: "it has no column 'value'",
        },
        Mismatch {
            table: changed(|table| table.columns[1].kind = "VIRTUAL".to_owned()),
            values: values(),
            error: TargetError::ComputedColumn {
                column: column("Value"),
            },
            text: "its column 'Value' is computed and takes no value",
        },
        Mismatch {
            table: replaced(1, ShownColumn::typed("Value", "VARIANT", "VARIANT")),
            values: values(),
            error: TargetError::UnusableType {
                column: column("Value"),
            },
            text: "the type of its column 'Value' is not supported: no value can be written \
                   exactly to a column of this type",
        },
        Mismatch {
            table: readings(),
            values: vec![("Device", DataType::Int64), ("Value", DataType::Utf8)],
            error: TargetError::OtherType {
                column: column("Value"),
                column_type: number(5, 2),
            },
            text: "its column 'Value' is NUMBER(5, 2), which does not take the type mapped to it",
        },
        Mismatch {
            table: readings(),
            // A whole number would get a fraction it does not have.
            values: vec![("Device", DataType::Int64), ("Value", DataType::Int64)],
            error: TargetError::OtherType {
                column: column("Value"),
                column_type: number(5, 2),
            },
            text: "its column 'Value' is NUMBER(5, 2), which does not take the type mapped to it",
        },
        Mismatch {
            table: replaced(1, ShownColumn::typed("Value", "ARRAY(FLOAT)", "ARRAY")),
            values: vec![("Device", DataType::Int64), ("Value", DataType::Float64)],
            error: TargetError::OtherType {
                column: column("Value"),
                column_type: ColumnType::Array {
                    element: Box::new(ColumnType::Double),
                    required: false,
                },
            },
            text: "its column 'Value' is Array(FLOAT), which does not take the type mapped to it",
        },
        Mismatch {
            table: readings(),
            values: vec![("Value", DataType::Decimal128(5, 2))],
            error: TargetError::UnmappedColumn {
                column: column("Device"),
            },
            text: "its column 'Device' needs a value, and VALUES gives it none",
        },
        Mismatch {
            table: changed(|table| table.columns.push(ShownColumn::number("a\"\"b", 1, 0))),
            values: vec![("Device", DataType::Int64), ("a\"\"b", DataType::Int8)],
            error: TargetError::Name,
            text: "one of its names cannot be written in a statement: ",
        },
    ];
    for case in cases {
        let refused = check(&case.table, &case.values).expect_err(case.text);
        assert_eq!(*refused.current_context(), case.error);
        assert!(case.error.is_mismatch(), "{}", case.text);
        let said = format!("{refused:#}");
        assert!(said.starts_with(case.text), "{said}");
    }
}

#[test]
fn a_type_the_connector_cannot_read_is_not_taken_for_another() {
    for (shown, is_readable) in [
        ("GEOGRAPHY", true),
        ("TIMESTAMP_NTZ(9)", true),
        ("ARRAY", true),
        ("VECTOR(FLOAT, 3)", true),
        ("NUMBER(19,", false),
        ("NUMBER(19,0) NUMBER(19,0)", false),
        ("", false),
    ] {
        let table = changed(|table| table.columns[0] = ShownColumn::typed("Device", shown, "?"));
        let refused = check(&table, &values()).expect_err("no value is written to this type");
        assert_eq!(
            *refused.current_context(),
            TargetError::UnusableType {
                column: "Device".to_owned(),
            },
            "{shown}"
        );
        let reason = match is_readable {
            true => "no value can be written exactly to a column of this type",
            false => "the type of the column could not be read",
        };
        let said = format!("{refused:#}");
        assert!(said.contains(reason), "{shown}: {said}");
    }
}

#[test]
fn a_column_without_a_value_must_be_one_the_table_can_fill() {
    let extra = || ShownColumn::number("Extra", 19, 0).required();
    let defaulted = ShownColumn {
        default: Some("7".to_owned()),
        ..extra()
    };
    let identity = ShownColumn {
        is_identity: true,
        ..extra()
    };
    let computed = ShownColumn {
        kind: "VIRTUAL".to_owned(),
        ..extra()
    };
    for filled in [
        ShownColumn::number("Extra", 19, 0),
        defaulted,
        identity,
        computed,
        // Its type is one that no value could be written to.
        ShownColumn::typed("Extra", "VARIANT", "VARIANT"),
    ] {
        let table = changed(|table| table.columns.push(filled.clone()));
        let plan = check(&table, &values()).expect("the table fills the column");
        assert_eq!(plan.columns().len(), 3, "{filled:?}");
    }
    let table = changed(|table| table.columns.push(extra()));
    let refused = check(&table, &values()).expect_err("nothing fills the column");
    assert_eq!(
        *refused.current_context(),
        TargetError::UnmappedColumn {
            column: "Extra".to_owned(),
        }
    );
}

#[test]
fn a_table_that_changes_between_the_lookups_is_not_ruled_out() {
    let whole = readings();
    for (place, is_mapped) in [(1, true), (2, false)] {
        let mut without = readings();
        without.columns.remove(place);
        let mut values = values();
        if !is_mapped {
            values.retain(|(name, _)| *name != "Note");
        }
        for (first, second) in [(&whole, &without), (&without, &whole)] {
            let mut looked_up = looked_up(first, &values);
            looked_up.description = answered(&DESCRIPTION, &second.description_rows())
                .expect("the description is readable");
            let nothing = Executor::default().charge_nothing(DataKind::Emitting);
            let checked = looked_up.run(&mut GrowingCharge::new(nothing));
            // A column that no value is mapped to and that was dropped in between needs nothing.
            let is_dropped = first.columns.len() > second.columns.len();
            if !is_mapped && is_dropped {
                checked.expect("the insert does not name the column");
                continue;
            }
            let changing = checked.expect_err("the two lookups show two tables");
            assert_eq!(*changing.current_context(), TargetError::Changing);
            assert!(!changing.current_context().is_mismatch());
        }
    }
}

#[test]
fn a_check_takes_no_more_memory_than_it_says() {
    let mut deep = "FLOAT".to_owned();
    let mut deep_values = DataType::Float64;
    for _ in 0..32 {
        deep = format!("ARRAY({deep} NOT NULL)");
        deep_values = DataType::List(StdArc::new(Field::new_list_field(deep_values, true)));
    }
    for (count, described, data_type, value) in [
        (1, "NUMBER(19,0)", "NUMBER", DataType::Int64),
        (10, "NUMBER(19,0)", "NUMBER", DataType::Int64),
        (500, "NUMBER(19,0)", "NUMBER", DataType::Int64),
        (500, "BOOLEAN", "BOOLEAN", DataType::Boolean),
        (3, deep.as_str(), "ARRAY", deep_values.clone()),
    ] {
        let mut columns = Vec::new();
        let mut names = Vec::new();
        for number in 0..count {
            columns.push(ShownColumn::typed(
                &number.to_string(),
                described,
                data_type,
            ));
            names.push(number.to_string());
        }
        for number_of_mapped in [1, count] {
            let mut values = Vec::new();
            for name in &names[..number_of_mapped] {
                values.push((name.as_str(), value.clone()));
            }
            let looked_up = looked_up(&ShownTable::with(columns.clone()), &values);
            let nothing = Executor::default().charge_nothing(DataKind::Emitting);
            let mut charge = GrowingCharge::new(nothing);
            let (taken, plan) = allocated(|| looked_up.run(&mut charge));
            plan.expect("the table takes every value");
            let charged = charge.required();
            assert!(
                taken <= charged,
                "checking {number_of_mapped} of {count} columns takes {taken} bytes of {charged}"
            );
        }
    }
}

/// Checks the table of `account` for [`values`], and gives back all of the memory for it.
async fn look_up(
    account: &TestAccount,
) -> error_stack::Result<InsertPlan, EntityVerificationError> {
    let executor = Executor::default();
    let client = account.open(&account.settings(), &executor);
    let table = measurements();
    let lookup = TargetLookup {
        client: &client,
        table: &table,
        allowance: executor.clone(),
    };
    let checked = lookup.check(&mapped(&values())).await;
    assert_eq!(executor.snapshot().data.total_bytes, 0);
    checked
}

/// Checks a table that gives `replies`, which makes as many requests and does not succeed.
async fn unusable(replies: Vec<ScriptedReply>) -> Report<EntityVerificationError> {
    let expected = replies.len();
    let account = TestAccount::answering(replies).await;
    let report = look_up(&account)
        .await
        .expect_err("the table is not usable");
    assert_eq!(account.requests().len(), expected);
    report
}

fn code(report: &Report<EntityVerificationError>) -> Option<&str> {
    let code = report.downcast_ref::<ExternalErrorCode>()?;
    Some(code.as_str())
}

#[nervix_primitives::test]
async fn a_table_is_checked_by_three_read_only_statements() {
    let account = TestAccount::answering(readings().lookups().to_vec()).await;
    let plan = look_up(&account)
        .await
        .expect("the table takes every value");
    assert_eq!(plan, check(&readings(), &values()).expect("the same table"));

    let mut statements = Vec::new();
    let mut ids = BTreeSet::new();
    for request in account.requests() {
        assert_eq!(
            (request.method.as_str(), request.path.as_str()),
            ("POST", "/api/v2/statements")
        );
        let query = request.query.as_deref().expect("a request has an ID");
        // No lookup is the repetition of another one.
        let id = query.strip_prefix("requestId=").expect("the ID is first");
        let id = id
            .strip_suffix("&async=true")
            .expect("the statement is to be named at once");
        ids.insert(id.parse::<Uuid>().expect("nothing else is asked"));
        let body: Json = serde_json::from_slice(&request.body).expect("the body is JSON");
        statements.push(body["statement"].as_str().expect("a text").to_owned());
    }
    let [parameter, facts, description] = statements.as_slice() else {
        panic!("three statements check a table: {statements:?}");
    };
    assert_eq!(ids.len(), 3);
    assert_eq!(parameter, "SHOW PARAMETERS LIKE 'AUTOCOMMIT' IN SESSION");
    assert!(facts.starts_with("SELECT "), "{facts}");
    assert!(facts.contains("INFORMATION_SCHEMA"), "{facts}");
    assert_eq!(
        description,
        r#"DESCRIBE TABLE "LAB"."PUBLIC"."Measurements""#
    );
}

/// Snowflake gives a long result in parts, and a table of many columns has one.
#[nervix_primitives::test]
async fn a_table_whose_lookups_come_in_parts_is_read_whole() {
    let mut replies = vec![autocommit("true")];
    for (columns, rows) in [
        (FACTS.as_slice(), readings().fact_rows()),
        (DESCRIPTION.as_slice(), readings().description_rows()),
    ] {
        let (first, others) = rows.split_at(1);
        let answer = result(columns, first, &vec![1; others.len()]);
        replies.push(ScriptedReply::json(StatusCode::OK, answer));
        for row in others {
            let part = json!({"data": [row]});
            replies.push(ScriptedReply::json(StatusCode::OK, part));
        }
    }
    let account = TestAccount::answering(replies).await;
    let plan = look_up(&account)
        .await
        .expect("the table takes every value");
    assert_eq!(plan, check(&readings(), &values()).expect("the same table"));
    let mut methods = Vec::new();
    for request in account.requests() {
        methods.push(request.method);
    }
    assert_eq!(
        methods,
        ["POST", "POST", "GET", "GET", "POST", "GET", "GET"]
    );
}

#[nervix_primitives::test]
async fn a_user_whose_statements_do_not_commit_themselves_cannot_write() {
    for value in ["false", "FALSE"] {
        // No table is asked for before the user can write to one.
        let report = unusable(vec![autocommit(value)]).await;
        assert_eq!(
            EntityVerificationError::description(&report).as_deref(),
            Some(
                "table 'Measurements' cannot be used as configured: AUTOCOMMIT is FALSE for the \
                 client's user, and the SQL API needs it to be TRUE"
            )
        );
        assert_eq!(
            report.current_context().outcome(),
            ConnectorOutcome::Misconfiguration
        );
        assert_eq!(code(&report), None);
    }
    for value in ["true", "TRUE"] {
        let set = answered::<Autocommit>(&PARAMETERS, &[parameter_row("AUTOCOMMIT", value)]);
        assert!(set.expect("the parameter is there").is_on);
    }
}

#[test]
fn only_the_one_row_of_the_parameter_says_how_it_is_set() {
    let set = |value: &str| parameter_row("AUTOCOMMIT", value);
    let mut without_value = set("true");
    without_value[1] = None;
    for rows in [
        vec![],
        vec![set("true"), set("true")],
        vec![parameter_row("ABORT_DETACHED_QUERY", "true")],
        vec![set("1")],
        vec![set("")],
        vec![without_value],
    ] {
        let unclear = answered::<Autocommit>(&PARAMETERS, &rows).expect_err("nothing is said");
        assert_eq!(
            *unclear.current_context(),
            AnswerError::Contradictory(Contradiction::Parameter),
            "{rows:?}"
        );
    }
    let nameless = answered::<Autocommit>(&["key", "default"], &[cells(&["AUTOCOMMIT", "true"])]);
    assert_eq!(
        *nameless.expect_err("no value is shown").current_context(),
        AnswerError::Contradictory(Contradiction::Column)
    );
}

#[nervix_primitives::test]
async fn a_table_that_does_not_show_is_missing() {
    let missing = unusable(vec![autocommit("true"), finished(&FACTS, &[])]).await;
    assert_eq!(
        EntityVerificationError::description(&missing).as_deref(),
        Some("table 'Measurements' does not exist")
    );
    assert_eq!(
        missing.current_context().outcome(),
        ConnectorOutcome::Misconfiguration
    );
}

#[nervix_primitives::test]
async fn a_lookup_that_is_refused_names_the_code_and_what_to_change() {
    let unauthorized = || refused(StatusCode::UNAUTHORIZED, Some("390303"));
    for (replies, expected_code, reason) in [
        (
            vec![unauthorized()],
            "390303",
            "the request failed: the answer gives no outcome: the request was refused: HTTP \
             status 401 Unauthorized, 390303",
        ),
        (
            vec![refused(StatusCode::FORBIDDEN, None)],
            "403",
            "the request failed: the answer gives no outcome: the request was refused: HTTP \
             status 403 Forbidden, no code",
        ),
        (
            vec![refused(StatusCode::UNPROCESSABLE_ENTITY, Some("390201"))],
            "390201",
            "the request failed: the answer gives no outcome: the request was refused: HTTP \
             status 422 Unprocessable Entity, 390201",
        ),
        (
            vec![autocommit("true"), failed("000606", "57P03")],
            "000606 (57P03)",
            "the statement failed: 000606 (57P03)",
        ),
        (
            vec![
                autocommit("true"),
                readings().facts(),
                failed("002003", "42S02"),
            ],
            "002003 (42S02)",
            "the statement failed: 002003 (42S02)",
        ),
    ] {
        let report = unusable(replies).await;
        assert_eq!(code(&report), Some(expected_code));
        assert_eq!(
            report.current_context().outcome(),
            ConnectorOutcome::Misconfiguration
        );
        assert_eq!(
            EntityVerificationError::description(&report),
            Some(format!(
                "access to table 'Measurements' was refused: {reason}"
            ))
        );
    }
}

#[nervix_primitives::test]
async fn a_lookup_without_a_clear_answer_rules_nothing_out() {
    let mut seven_facts = readings().fact_rows();
    let mut late = readings().fact_rows();
    let mut maybe = readings().description_rows();
    for row in &mut seven_facts {
        row.pop();
    }
    late[0][1] = Some("yesterday".to_owned());
    maybe[2][3] = Some("maybe".to_owned());
    let contradicts =
        "the request failed: the answer gives no outcome: the answer contradicts itself: ";
    for (replies, expected_code, reason) in [
        (
            vec![refused(StatusCode::SERVICE_UNAVAILABLE, None)],
            Some("503"),
            "the request failed: ",
        ),
        (
            vec![failed("000603", "XX000")],
            Some("000603 (XX000)"),
            "the statement failed: ",
        ),
        (vec![finished(&PARAMETERS, &[])], None, contradicts),
        (
            vec![
                autocommit("true"),
                readings().facts(),
                refused(StatusCode::TOO_MANY_REQUESTS, None),
            ],
            Some("429"),
            "the request failed: ",
        ),
        (
            vec![ScriptedReply::Disconnect],
            None,
            "the request failed: ",
        ),
        (
            vec![autocommit("true"), finished(&FACTS[..7], &seven_facts)],
            None,
            contradicts,
        ),
        (
            vec![autocommit("true"), finished(&FACTS, &late)],
            None,
            contradicts,
        ),
        (
            vec![
                autocommit("true"),
                readings().facts(),
                finished(
                    &["name", "type", "kind"],
                    &[cells(&["Device", "FLOAT", "COLUMN"])],
                ),
            ],
            None,
            contradicts,
        ),
        (
            vec![
                autocommit("true"),
                readings().facts(),
                finished(&DESCRIPTION, &maybe),
            ],
            None,
            contradicts,
        ),
    ] {
        let report = unusable(replies).await;
        assert_eq!(code(&report), expected_code, "{report:#}");
        assert_eq!(
            report.current_context().outcome(),
            ConnectorOutcome::Transient
        );
        let said = EntityVerificationError::description(&report).expect("the table was asked for");
        let expected = format!("could not verify table 'Measurements': {reason}");
        assert!(said.starts_with(&expected), "{said}");
    }
}

#[nervix_primitives::test]
async fn a_table_that_does_not_match_is_ruled_out_with_the_reason() {
    let table = changed(|table| table.table_type = "VIEW".to_owned());
    let report = unusable(table.lookups().to_vec()).await;
    assert_eq!(
        EntityVerificationError::description(&report).as_deref(),
        Some(
            "table 'Measurements' cannot be used as configured: it is no BASE TABLE, the kind of \
             table rows are inserted into"
        )
    );
    assert_eq!(
        report.current_context().outcome(),
        ConnectorOutcome::Misconfiguration
    );
}
