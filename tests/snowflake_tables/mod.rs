//! Outside the layer order: the steps of the Snowflake scenarios, which append rows to a table of
//! the local service and check what it stored and what it was asked.
//!
//! - **Owns.** A scenario's own Snowflake database, schema and tables, the front its nodes reach
//!   the service through, the sign-in they mount, and the checks of stored rows and of the inserts
//!   that carried them.
//! - **Depends on.** The test environment's local Snowflake service, its scopes and its recording
//!   front, and the scenario's nodes for the directory of a mounted resource.
//! - **Must not know.** How an emitter builds a statement, divides rows or decides about an answer.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the scenario's Snowflake fixture")
)]

use nervix_test_environment::snowflake::{
    CompletedStatement, FrontAnswer, InsertIntervention, SYNTHETIC_BEARER_TOKEN,
    SnowflakeClientError, SnowflakeFront, SnowflakeIdentifier, SnowflakeOperation, SnowflakeScope,
    StatementRequest, contains_secret,
};
use serde_json::value::RawValue;

use super::{
    store_encodings::{column_list, eventually_rows, expected_rows},
    *,
};

/// The type Snowflake expects a request to name for a programmatic access token.
const TOKEN_TYPE: &str = "PROGRAMMATIC_ACCESS_TOKEN";

/// A scenario's part of the local Snowflake service, and the front its nodes reach it through.
pub(crate) struct SnowflakeTables {
    front: SnowflakeFront,
    scope: SnowflakeScope,
}

/// One insert as Snowflake received it.
struct SubmittedInsert {
    request_id: String,
    retry: bool,
    body: Vec<u8>,
    answer: Option<FrontAnswer>,
}

impl SnowflakeTables {
    /// Drops what the scenario created, once its nodes no longer write to it.
    pub(crate) async fn cleanup(self) -> error_stack::Result<(), SnowflakeClientError> {
        self.scope.cleanup().await
    }

    /// Every insert Snowflake received, in the order they arrived.
    fn inserts(&self) -> Vec<SubmittedInsert> {
        let mut inserts = Vec::new();
        for received in self.front.requests() {
            if !received.operation.is_insert() {
                continue;
            }
            let SnowflakeOperation::Submit {
                request_id, retry, ..
            } = received.operation
            else {
                continue;
            };
            inserts.push(SubmittedInsert {
                request_id: request_id.expect("every insert carries a request ID"),
                retry,
                body: received.request.body,
                answer: received.answer,
            });
        }
        inserts
    }

    /// A table of the scenario's own schema, as a statement names it.
    fn table(&self, table: &str) -> String {
        self.scope
            .qualified_table(table)
            .expect("the scenario gives the table a name Snowflake accepts")
    }
}

fn snowflake(world: &ScenarioWorld) -> &SnowflakeTables {
    world
        .snowflake
        .as_ref()
        .expect("Snowflake is unavailable; add 'Given Snowflake is running'")
}

/// A name spelled exactly, as a statement writes it.
fn quoted(name: &str) -> String {
    SnowflakeIdentifier::new(name)
        .expect("the scenario gives a name Snowflake accepts")
        .quote()
}

/// Starts the local Snowflake service with a database and a schema of the scenario's own, which its
/// commands name `{{snowflake_database}}` and `{{snowflake_schema}}`, and the front that its nodes
/// reach the service through at `{{snowflake_endpoint}}`.
#[given("Snowflake is running")]
async fn snowflake_is_running(world: &mut ScenarioWorld) {
    initialize_scenario_identity(world);
    let service = world
        .dependencies
        .start_snowflake(&world.test_id)
        .await
        .expect("the local Snowflake service should start");
    refresh_dependency_configuration(world);
    let front = SnowflakeFront::start(&service)
        .await
        .expect("the front before the local Snowflake service should start");
    let scope = service
        .create_scope(&world.test_id, 1)
        .await
        .expect("the local Snowflake service should create the scenario's database and schema");
    for (placeholder, value) in [
        ("snowflake_endpoint", front.origin()),
        ("snowflake_database", scope.database().to_owned()),
        ("snowflake_schema", scope.schema().to_owned()),
    ] {
        world.placeholders.insert(placeholder.to_owned(), value);
    }
    world.snowflake = Some(SnowflakeTables { front, scope });
}

/// Writes the files a Snowflake client mounts, `pat` with its access token and `ca.pem` with the
/// authority it trusts, into a directory that commands read as `{{<placeholder>}}`.
#[given(expr = "node {string} has the Snowflake sign-in in resource directory {string}")]
async fn mounted_sign_in(world: &mut ScenarioWorld, node: String, placeholder: String) {
    let node = expand_placeholders(world, &node);
    let authority = snowflake(world).front.ca_pem().to_vec();
    let directory = fresh_resource_directory(world, &node, &placeholder);
    std::fs::write(directory.join("pat"), format!("{SYNTHETIC_BEARER_TOKEN}\n"))
        .expect("the access token is written before its upload");
    std::fs::write(directory.join("ca.pem"), authority)
        .expect("the certificate authority is written before its upload");
}

/// Creates a table as its operator does, with the columns the step's table lists: each one's exact
/// name and its type.
///
/// The local service keeps no element type for a list column. It gets such a column as a plain
/// `ARRAY`, and the front shows the type the scenario declares.
#[given(expr = "Snowflake table {string} exists with columns")]
async fn table_with_columns(world: &mut ScenarioWorld, table: String, #[step] step: &Step) {
    let table = expand_placeholders(world, &table);
    let tables = snowflake(world);
    let reference = tables.table(&table);
    let declared = step.table.as_ref().expect("the step lists the columns");
    let mut columns = Vec::new();
    for row in declared.rows.iter().skip(1) {
        let [name, definition] = row.as_slice() else {
            panic!("a column has a name and a type: {row:?}");
        };
        let (data_type, constraint) = match definition.strip_suffix(" NOT NULL") {
            Some(data_type) => (data_type, " NOT NULL"),
            None => (definition.as_str(), ""),
        };
        let created = if data_type.starts_with("ARRAY(") {
            tables
                .front
                .describe_list_column(&reference, name, data_type);
            "ARRAY"
        } else {
            data_type
        };
        columns.push(format!("{} {created}{constraint}", quoted(name)));
    }
    let create = format!("CREATE TABLE {reference} ({})", columns.join(", "));
    tables
        .scope
        .execute_ok(StatementRequest::new(create))
        .await
        .expect("the local Snowflake service should create the table");
}

/// Lets the next insert reach Snowflake and be carried out, and closes the connection before the
/// answer leaves.
#[given("the connection ends before the answer to the next Snowflake insert arrives")]
#[when("the connection ends before the answer to the next Snowflake insert arrives")]
async fn next_answer_is_lost(world: &mut ScenarioWorld) {
    snowflake(world)
        .front
        .intervene_in_insert(InsertIntervention::LoseAnswer);
}

/// Checks the stored rows against the docstring, which writes one row per line with its values
/// separated by ` | `, a missing value as `NULL` and a list as JSON without spaces.
#[then(expr = "the Snowflake table {string} eventually holds exactly these rows of {string}")]
async fn table_holds_rows(
    world: &mut ScenarioWorld,
    table: String,
    columns: String,
    #[step] step: &Step,
) {
    let table = expand_placeholders(world, &table);
    let expected = expected_rows(world, step);
    let tables = snowflake(world);
    let mut selected = Vec::new();
    for column in column_list(&columns) {
        selected.push(quoted(&column));
    }
    let query = format!(
        "SELECT {} FROM {}",
        selected.join(", "),
        tables.table(&table)
    );
    eventually_rows("the Snowflake table", expected, || {
        let query = StatementRequest::new(query.clone());
        async move {
            let stored = tables
                .scope
                .execute_ok(query)
                .await
                .expect("the local Snowflake service should read the table");
            printed_rows(&stored)
        }
    })
    .await;
}

fn printed_rows(stored: &CompletedStatement) -> Vec<String> {
    let mut rows = Vec::new();
    for row in &stored.data {
        let mut values = Vec::new();
        for value in row {
            values.push(match value {
                Some(value) => printed_value(value),
                None => "NULL".to_owned(),
            });
        }
        rows.push(values.join(" | "));
    }
    rows
}

/// A stored value as the scenarios write it. A list loses the spaces and line breaks the service
/// puts into it, and each number in it keeps its digits.
fn printed_value(value: &str) -> String {
    let Ok(elements) = serde_json::from_str::<Vec<&RawValue>>(value) else {
        return value.to_owned();
    };
    let mut printed = Vec::new();
    for element in elements {
        printed.push(printed_value(element.get()));
    }
    format!("[{}]", printed.join(","))
}

#[then("Snowflake received every insert once")]
async fn every_insert_arrived_once(world: &mut ScenarioWorld) {
    let inserts = snowflake(world).inserts();
    assert!(!inserts.is_empty(), "no insert reached Snowflake");
    assert_separate_inserts(&inserts.iter().collect::<Vec<_>>());
}

/// Checks that the insert whose answer was lost was asked about again exactly once, under the same
/// request ID, marked as a repetition and with the same bytes, and that every other insert is new
/// work of its own.
#[then(
    "Snowflake received the insert whose answer was lost again, unchanged and under its request ID"
)]
async fn lost_insert_arrived_again(world: &mut ScenarioWorld) {
    let inserts = snowflake(world).inserts();
    let lost = inserts
        .iter()
        .find(|insert| matches!(insert.answer, Some(FrontAnswer::Lost(_))))
        .expect("the answer to one insert was lost");
    let mut separate = vec![lost];
    let mut repeats = Vec::new();
    for insert in &inserts {
        if insert.request_id != lost.request_id {
            separate.push(insert);
        } else if !std::ptr::eq(insert, lost) {
            repeats.push(insert);
        }
    }
    let [repeat] = repeats.as_slice() else {
        panic!(
            "the insert whose answer was lost arrived {} more times instead of once",
            repeats.len()
        );
    };
    assert!(repeat.retry, "the repeated insert is not marked as one");
    assert!(
        repeat.body == lost.body,
        "the repeated insert carries other content than the first one"
    );
    assert_separate_inserts(&separate);
}

/// Asserts that no insert repeats another one.
fn assert_separate_inserts(inserts: &[&SubmittedInsert]) {
    let mut request_ids = BTreeSet::new();
    for insert in inserts {
        let request_id = &insert.request_id;
        assert!(!insert.retry, "insert {request_id} is marked as repeated");
        assert!(
            request_ids.insert(request_id),
            "two inserts carry the request ID {request_id}"
        );
    }
}

/// Checks that every request signed in with the mounted token under the type Snowflake expects, and
/// that no request holds the token anywhere else.
#[then("every Snowflake request signed in with the mounted access token")]
async fn every_request_signed_in(world: &mut ScenarioWorld) {
    let requests = snowflake(world).front.requests();
    assert!(!requests.is_empty(), "no request reached Snowflake");
    for received in requests {
        let request = &received.request;
        assert!(request.has_authorization, "a request carries no credential");
        assert_eq!(request.token_type.as_deref(), Some(TOKEN_TYPE));
        assert_ne!(
            received.answer,
            Some(FrontAnswer::Sent(reqwest::StatusCode::UNAUTHORIZED)),
            "Snowflake refused the mounted token"
        );
        assert!(
            !contains_secret(&request.body),
            "a request's body holds the access token"
        );
        assert!(
            !contains_secret(request.path.as_bytes())
                && !contains_secret(request.query.as_deref().unwrap_or_default().as_bytes()),
            "a request's address holds the access token"
        );
    }
}
