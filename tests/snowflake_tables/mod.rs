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
    CompletedStatement, FrontAnswer, InsertIntervention, SYNTHETIC_BEARER_TOKEN, ScriptedReply,
    SnowflakeClientError, SnowflakeFront, SnowflakeIdentifier, SnowflakeOperation, SnowflakeScope,
    StatementRequest, SyntheticRsaKeyPair, contains_secret, generate_synthetic_rsa_key_pair,
};
use serde_json::value::RawValue;

use super::{
    store_encodings::{column_list, eventually_rows, expected_rows},
    *,
};

/// The type Snowflake expects a request to name for a programmatic access token.
const TOKEN_TYPE: &str = "PROGRAMMATIC_ACCESS_TOKEN";
/// The type Snowflake expects a request to name for key-pair JWT authentication.
const KEYPAIR_JWT_TYPE: &str = "KEYPAIR_JWT";

/// A scenario's part of the local Snowflake service, and the front its nodes reach it through.
pub(crate) struct SnowflakeTables {
    front: SnowflakeFront,
    scope: SnowflakeScope,
    /// Named disposable synthetic RSA key pairs created during this scenario, keyed by alias.
    key_pairs: BTreeMap<String, SyntheticRsaKeyPair>,
}

/// One insert as Snowflake received it.
struct SubmittedInsert {
    request_id: String,
    retry: bool,
    body: Vec<u8>,
    received_at: Instant,
    answer: Option<FrontAnswer>,
    /// How many rows Snowflake said it appended, where it answered that.
    appended_rows: Option<u64>,
}

impl SubmittedInsert {
    /// Whether the emitter never learned what became of the insert: its answer was lost on the way,
    /// or none was ever given.
    fn stayed_unanswered(&self) -> bool {
        matches!(self.answer, None | Some(FrontAnswer::Lost(_)))
    }

    /// Whether the emitter was told what became of the insert, or under which handle to ask for
    /// that. A refusal of the request tells it nothing about an insert that arrived before.
    fn is_answered(&self) -> bool {
        matches!(
            self.answer,
            Some(FrontAnswer::Sent(
                reqwest::StatusCode::OK | reqwest::StatusCode::ACCEPTED
            ))
        )
    }

    /// The table the insert names, as its statement writes it.
    fn target(&self) -> String {
        let submission: serde_json::Value =
            serde_json::from_slice(&self.body).expect("an insert is submitted as JSON");
        let statement = submission["statement"]
            .as_str()
            .expect("a submission carries its statement");
        let (_, named) = statement
            .split_once("INSERT INTO ")
            .expect("an insert names its table");
        let (target, _) = named
            .split_once(" (")
            .expect("an insert lists its columns after its table");
        target.to_owned()
    }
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
                received_at: received.received_at,
                answer: received.answer,
                appended_rows: received.appended_rows,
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
    world.snowflake = Some(SnowflakeTables {
        front,
        scope,
        key_pairs: BTreeMap::new(),
    });
}

/// Gives the front a host name in the nodes' DNS, under which commands reach it at
/// `{{snowflake_dns_endpoint}}`. Its certificate names `snowflake.nervix.test` and no other name.
#[given(expr = "the Snowflake endpoint is published under fixture DNS name {string}")]
async fn endpoint_has_a_name(world: &mut ScenarioWorld, name: String) {
    publish_fixture_name(world, "snowflake_endpoint", &name, "snowflake_dns_endpoint");
}

/// Writes the files a Snowflake client mounts, `pat` with its access token and `ca.pem` with the
/// authority it trusts, into a directory that commands read as `{{<placeholder>}}`.
#[given(expr = "node {string} has the Snowflake sign-in in resource directory {string}")]
async fn mounted_sign_in(world: &mut ScenarioWorld, node: String, placeholder: String) {
    write_sign_in(world, &node, &placeholder, SYNTHETIC_BEARER_TOKEN);
}

/// Writes the same files with `token` as their access token. An empty one leaves a file that holds
/// no token.
#[given(
    expr = "node {string} has a Snowflake sign-in with the access token {string} in resource \
            directory {string}"
)]
#[when(
    expr = "node {string} has a Snowflake sign-in with the access token {string} in resource \
            directory {string}"
)]
async fn mounted_sign_in_with_token(
    world: &mut ScenarioWorld,
    node: String,
    token: String,
    placeholder: String,
) {
    write_sign_in(world, &node, &placeholder, &token);
}

fn write_sign_in(world: &mut ScenarioWorld, node: &str, placeholder: &str, token: &str) {
    let node = expand_placeholders(world, node);
    let authority = snowflake(world).front.ca_pem().to_vec();
    let directory = fresh_resource_directory(world, &node, placeholder);
    std::fs::write(directory.join("pat"), format!("{token}\n"))
        .expect("the access token is written before its upload");
    std::fs::write(directory.join("ca.pem"), authority)
        .expect("the certificate authority is written before its upload");
}

/// Accepts a further token beside the one the scenario started with, as after an administrator
/// issued it.
#[when(expr = "Snowflake accepts the access token {string} as well")]
async fn further_token_accepted(world: &mut ScenarioWorld, token: String) {
    snowflake(world).front.accept_token(token);
}

/// Sets the parameter that has each statement of a session commit itself, as an administrator can
/// for a user.
#[given(expr = "AUTOCOMMIT is {word} for the Snowflake user")]
#[when(expr = "the administrator sets AUTOCOMMIT to {word} for the Snowflake user")]
async fn autocommit_is_set(world: &mut ScenarioWorld, value: String) {
    let is_on = match value.as_str() {
        "TRUE" => true,
        "FALSE" => false,
        other => panic!("AUTOCOMMIT is TRUE or FALSE, not {other}"),
    };
    snowflake(world).front.set_autocommit(is_on);
}

/// Refuses the token the scenario started with, as after it expired or an administrator revoked it.
#[when("Snowflake revokes the first access token")]
async fn first_token_revoked(world: &mut ScenarioWorld) {
    snowflake(world).front.revoke_token(SYNTHETIC_BEARER_TOKEN);
}

/// Creates a table as its operator does, with the columns the step's table lists: each one's exact
/// name and its type.
#[given(expr = "Snowflake table {string} exists with columns")]
#[when(expr = "the operator creates Snowflake table {string} with columns")]
async fn table_with_columns(world: &mut ScenarioWorld, table: String, #[step] step: &Step) {
    create_table(world, "CREATE TABLE", &table, step).await;
}

/// Puts an empty table with the listed columns in the place of the one that has the name.
#[when(expr = "the operator replaces Snowflake table {string} with one that has columns")]
async fn table_is_replaced(world: &mut ScenarioWorld, table: String, #[step] step: &Step) {
    create_table(world, "CREATE OR REPLACE TABLE", &table, step).await;
}

/// Runs `command` for a table with the columns the step's table lists.
///
/// The local service keeps no element type for a list column. It gets such a column as a plain
/// `ARRAY`, and the front shows the type the scenario declares.
async fn create_table(world: &ScenarioWorld, command: &str, table: &str, step: &Step) {
    let table = expand_placeholders(world, table);
    let tables = snowflake(world);
    let reference = tables.table(&table);
    let declared = step.table.as_ref().expect("the step lists the columns");
    let mut columns = Vec::new();
    let mut list_columns = BTreeMap::new();
    for row in declared.rows.iter().skip(1) {
        let [name, definition] = row.as_slice() else {
            panic!("a column has a name and a type: {row:?}");
        };
        let (data_type, constraint) = match definition.strip_suffix(" NOT NULL") {
            Some(data_type) => (data_type, " NOT NULL"),
            None => (definition.as_str(), ""),
        };
        let created = if data_type.starts_with("ARRAY(") {
            list_columns.insert(name.clone(), data_type.to_owned());
            "ARRAY"
        } else {
            data_type
        };
        columns.push(format!("{} {created}{constraint}", quoted(name)));
    }
    tables.front.describe_list_columns(&reference, list_columns);
    let create = format!("{command} {reference} ({})", columns.join(", "));
    tables
        .scope
        .execute_ok(StatementRequest::new(create))
        .await
        .expect("the local Snowflake service should create the table");
}

/// Changes a table as its operator does. Each line of the docstring is one change: what follows
/// `ALTER TABLE` and the table's name.
#[when(expr = "the operator alters Snowflake table {string}")]
async fn table_is_altered(world: &mut ScenarioWorld, table: String, #[step] step: &Step) {
    let table = expand_placeholders(world, &table);
    let changes = expand_placeholders(world, docstring(step));
    let tables = snowflake(world);
    let reference = tables.table(&table);
    for change in changes.lines() {
        nervix_primitives::task::consume_budget().await;
        let change = change.trim();
        if change.is_empty() {
            continue;
        }
        let alter = format!("ALTER TABLE {reference} {change}");
        tables
            .scope
            .execute_ok(StatementRequest::new(alter))
            .await
            .expect("the local Snowflake service should change the table");
    }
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

/// Takes every insert from now on and leaves it without any answer, on a connection that stays
/// open.
#[given("Snowflake leaves inserts without an answer")]
#[when("Snowflake leaves inserts without an answer")]
async fn inserts_stay_unanswered(world: &mut ScenarioWorld) {
    snowflake(world).front.leave_inserts_unanswered();
}

/// Answers the inserts that arrive from now on.
#[when("Snowflake answers inserts again")]
async fn inserts_are_answered(world: &mut ScenarioWorld) {
    snowflake(world).front.answer_inserts();
}

/// Refuses the next insert before Snowflake runs it, and asks its client to wait.
#[given(
    expr = "Snowflake refuses the next insert with HTTP status {int}, code {string} and a wait of \
            {int} second(s)"
)]
#[when(
    expr = "Snowflake refuses the next insert with HTTP status {int}, code {string} and a wait of \
            {int} second(s)"
)]
async fn next_insert_is_refused(world: &mut ScenarioWorld, status: u16, code: String, wait: u32) {
    let status = reqwest::StatusCode::from_u16(status).expect("the step names an HTTP status");
    let refusal =
        serde_json::json!({ "code": code, "message": "the scenario refuses this insert" });
    let headers = vec![("Retry-After".to_owned(), wait.to_string())];
    snowflake(world)
        .front
        .intervene_in_insert(InsertIntervention::Reply(ScriptedReply::json_with_headers(
            status, headers, refusal,
        )));
}

/// Lets Snowflake take the next insert and say that it still runs, until the scenario finishes it.
#[given("the next Snowflake insert keeps running until it is finished")]
#[when("the next Snowflake insert keeps running until it is finished")]
async fn next_insert_keeps_running(world: &mut ScenarioWorld) {
    snowflake(world)
        .front
        .intervene_in_insert(InsertIntervention::KeepRunningUntilFinished);
}

/// Lets Snowflake take the next insert and say that it still runs, until its client cancels it. The
/// insert stores nothing.
#[given("the next Snowflake insert keeps running until it is cancelled")]
#[when("the next Snowflake insert keeps running until it is cancelled")]
async fn next_insert_runs_until_cancelled(world: &mut ScenarioWorld) {
    snowflake(world)
        .front
        .intervene_in_insert(InsertIntervention::RunUntilCancelled);
}

/// Waits until Snowflake was asked to cancel exactly that many statements, each of them once.
#[then(expr = "within {string} Snowflake is asked to cancel {int} statement(s)")]
async fn statements_are_cancelled(world: &mut ScenarioWorld, within: String, expected: usize) {
    let within = parse_duration_text(&within).expect("within must be a valid duration");
    let front = &snowflake(world).front;
    let deadline = Instant::now() + within;
    loop {
        nervix_primitives::task::consume_budget().await;
        let mut cancelled = BTreeSet::new();
        for received in front.requests() {
            if let SnowflakeOperation::Cancel { handle } = received.operation {
                assert!(
                    cancelled.insert(handle),
                    "Snowflake is asked to cancel the same statement again"
                );
            }
        }
        if cancelled.len() == expected {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "Snowflake was asked to cancel {} statements instead of {expected} after {within:?}",
            cancelled.len()
        );
        nervix_primitives::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Waits until Snowflake runs exactly that many of the inserts the scenario keeps running.
#[then(expr = "within {string} Snowflake is running {int} insert(s)")]
async fn inserts_are_running(world: &mut ScenarioWorld, within: String, expected: usize) {
    let within = parse_duration_text(&within).expect("within must be a valid duration");
    let front = &snowflake(world).front;
    let deadline = Instant::now() + within;
    loop {
        nervix_primitives::task::consume_budget().await;
        let running = front.running_inserts();
        if running == expected {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "Snowflake runs {running} inserts instead of {expected} after {within:?}"
        );
        nervix_primitives::time::sleep(Duration::from_millis(50)).await;
    }
}

#[when(expr = "Snowflake finishes the running insert(s)")]
async fn running_inserts_finish(world: &mut ScenarioWorld) {
    let front = &snowflake(world).front;
    assert_ne!(
        front.running_inserts(),
        0,
        "the scenario finishes inserts that Snowflake runs"
    );
    // A statement that waits for these inserts can go on from here.
    world.background_plexus_unblocked_at = Some(Instant::now());
    snowflake(world).front.finish_running_inserts();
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

/// Checks that the insert the emitter learned no answer to was asked about again until an answer
/// arrived and not after that, each time under the same request ID, marked as a repetition and with
/// the same bytes, and that every other insert is new work of its own. A repetition that was
/// refused, or whose answer was lost too, left the insert without an answer.
#[then("Snowflake received the unanswered insert again, unchanged and under its request ID")]
async fn unanswered_insert_arrived_again(world: &mut ScenarioWorld) {
    let inserts = snowflake(world).inserts();
    let unanswered = inserts
        .iter()
        .find(|insert| insert.stayed_unanswered())
        .expect("one insert stayed without an answer");
    let mut separate = vec![unanswered];
    let mut repeats = Vec::new();
    for insert in &inserts {
        if insert.request_id != unanswered.request_id {
            separate.push(insert);
        } else if !std::ptr::eq(insert, unanswered) {
            repeats.push(insert);
        }
    }
    let Some((answered, unanswered_too)) = repeats.split_last() else {
        panic!("the unanswered insert never arrived again");
    };
    assert!(
        answered.is_answered(),
        "the last repetition stayed without an answer"
    );
    for repeat in unanswered_too {
        assert!(
            !repeat.is_answered(),
            "the insert arrived again after it was answered"
        );
    }
    for repeat in &repeats {
        assert!(repeat.retry, "the repeated insert is not marked as one");
        assert!(
            repeat.body == unanswered.body,
            "the repeated insert carries other content than the first one"
        );
    }
    assert_separate_inserts(&separate);
}

#[then(expr = "Snowflake received {int} insert(s)")]
async fn insert_count(world: &mut ScenarioWorld, expected: usize) {
    let inserts = snowflake(world).inserts();
    assert_eq!(inserts.len(), expected, "the inserts Snowflake received");
}

/// Counts every statement submitted to Snowflake: the inserts and the lookups of a table.
#[then(expr = "Snowflake received {int} statement(s)")]
async fn statement_count(world: &mut ScenarioWorld, expected: usize) {
    let mut submitted = Vec::new();
    for received in snowflake(world).front.requests() {
        if let SnowflakeOperation::Submit { keyword, .. } = received.operation {
            submitted.push(keyword);
        }
    }
    assert_eq!(
        submitted.len(),
        expected,
        "the statements Snowflake received: {submitted:?}"
    );
}

/// Checks that an emitter kept to the wait Snowflake asked for before it sent an insert again.
#[then(expr = "the second Snowflake insert arrived at least {string} after the first")]
async fn second_insert_waited(world: &mut ScenarioWorld, wait: String) {
    let wait = parse_duration_text(&wait).expect("the step names a duration");
    let inserts = snowflake(world).inserts();
    let [first, second, ..] = inserts.as_slice() else {
        panic!("two inserts arrive: {} did", inserts.len());
    };
    let apart = second.received_at.duration_since(first.received_at);
    assert!(
        apart >= wait,
        "the second insert arrived {apart:?} after the first"
    );
}

/// Checks that emitters sharing one request place got it in turn: of the inserts into the named
/// tables, no two that follow one another went to the same table.
#[then(expr = "the inserts into the Snowflake tables {string} took turns")]
async fn inserts_took_turns(world: &mut ScenarioWorld, tables: String) {
    let snowflake = snowflake(world);
    let mut shared = BTreeSet::new();
    for table in column_list(&tables) {
        shared.insert(snowflake.table(&table));
    }
    let mut previous = None;
    for insert in snowflake.inserts() {
        let target = insert.target();
        if !shared.contains(&target) {
            continue;
        }
        assert_ne!(
            previous.as_ref(),
            Some(&target),
            "two inserts into {target} follow one another"
        );
        previous = Some(target);
    }
    assert!(previous.is_some(), "no insert went to {tables}");
}

/// Checks how many rows Snowflake said each insert appended, in the order the inserts arrived. An
/// insert it did not answer with a number reads `-`.
#[then(expr = "the Snowflake inserts appended {string} rows")]
async fn appended_rows(world: &mut ScenarioWorld, expected: String) {
    let mut appended = Vec::new();
    for insert in snowflake(world).inserts() {
        appended.push(match insert.appended_rows {
            Some(rows) => rows.to_string(),
            None => "-".to_owned(),
        });
    }
    assert_eq!(appended.join(", "), expected);
}

/// Saves how many bytes the first insert carried, and one less, so that a `MAX SIZE` can name the
/// exact size of an insert.
#[then(
    expr = "the size of the first Snowflake insert is saved as placeholder {string} and one byte \
            less as placeholder {string}"
)]
async fn first_insert_size(world: &mut ScenarioWorld, exact: String, less: String) {
    let inserts = snowflake(world).inserts();
    let first = inserts.first().expect("an insert reached Snowflake");
    let carried = first.body.len();
    let below = carried.checked_sub(1).expect("an insert carries a body");
    world.placeholders.insert(exact, carried.to_string());
    world.placeholders.insert(less, below.to_string());
}

/// Checks the exact uncompressed body of every insert against a `MAX SIZE`.
#[then(expr = "every Snowflake insert carried at most {string}")]
async fn inserts_within(world: &mut ScenarioWorld, limit: String) {
    let limit = limit
        .parse::<ubyte::ByteUnit>()
        .expect("the step names a size")
        .as_u64();
    let inserts = snowflake(world).inserts();
    assert!(!inserts.is_empty(), "no insert reached Snowflake");
    for insert in inserts {
        let carried = u64::try_from(insert.body.len()).expect("a body's length fits in 64 bits");
        assert!(
            carried <= limit,
            "an insert carried {carried} bytes, above the limit of {limit}"
        );
    }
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

/// Writes a disposable synthetic RSA-2048 key pair into a resource directory (`writer.p8` +
/// `ca.pem`) and registers its public key on the local Snowflake front for `qualified_user`.
#[given(
    expr = "node {string} has a Snowflake key-pair sign-in {string} for {string} in resource \
            directory {string}"
)]
#[when(
    expr = "node {string} has a Snowflake key-pair sign-in {string} for {string} in resource \
            directory {string}"
)]
async fn mounted_key_pair_sign_in(
    world: &mut ScenarioWorld,
    node: String,
    key_alias: String,
    qualified_user: String,
    placeholder: String,
) {
    let node = expand_placeholders(world, &node);
    let key_pair = generate_synthetic_rsa_key_pair()
        .expect("disposable synthetic RSA-2048 key pair generates");
    let tables = world
        .snowflake
        .as_mut()
        .expect("Snowflake is unavailable; add 'Given Snowflake is running'");
    let authority = tables.front.ca_pem().to_vec();
    tables.front.register_public_key(
        qualified_user,
        key_pair.spki_der.clone(),
        key_pair.fingerprint.clone(),
    );
    let pem = key_pair.private_key_pem.clone();
    tables.key_pairs.insert(key_alias, key_pair);
    let directory = fresh_resource_directory(world, &node, &placeholder);
    std::fs::write(directory.join("writer.p8"), pem)
        .expect("the synthetic private key is written before upload");
    std::fs::write(directory.join("ca.pem"), authority)
        .expect("the certificate authority is written before upload");
}

/// Revokes a previously registered synthetic Snowflake key pair on the local front.
#[when(expr = "Snowflake revokes key-pair sign-in {string} for {string}")]
async fn key_pair_revoked(world: &mut ScenarioWorld, key_alias: String, qualified_user: String) {
    let tables = snowflake(world);
    let key_pair = tables
        .key_pairs
        .get(&key_alias)
        .unwrap_or_else(|| panic!("unknown Snowflake key-pair alias '{key_alias}'"));
    tables
        .front
        .revoke_public_key(&qualified_user, &key_pair.fingerprint);
}

/// Verifies every request to the local Snowflake front carried an independently verified RS256
/// `KEYPAIR_JWT` for `qualified_user`, signed by keys from the named aliases, and leaked no
/// private key material in paths, queries, or bodies.
#[then(
    expr = "every Snowflake request signed in with a verified KEYPAIR_JWT for {string} using \
            key-pair {string}"
)]
async fn every_request_verified_jwt_single(
    world: &mut ScenarioWorld,
    qualified_user: String,
    key_alias: String,
) {
    assert_verified_keypair_jwts(world, &qualified_user, &[key_alias.as_str()]);
}

#[then(
    expr = "every Snowflake request signed in with a verified KEYPAIR_JWT for {string} using \
            key-pairs {string} and {string}"
)]
async fn every_request_verified_jwt_pair(
    world: &mut ScenarioWorld,
    qualified_user: String,
    first_alias: String,
    second_alias: String,
) {
    assert_verified_keypair_jwts(
        world,
        &qualified_user,
        &[first_alias.as_str(), second_alias.as_str()],
    );
}

fn assert_verified_keypair_jwts(world: &ScenarioWorld, qualified_user: &str, aliases: &[&str]) {
    let tables = snowflake(world);
    let requests = tables.front.requests();
    assert!(!requests.is_empty(), "no request reached Snowflake");
    let expected_fps: BTreeSet<&str> = aliases
        .iter()
        .map(|alias| {
            tables
                .key_pairs
                .get(*alias)
                .unwrap_or_else(|| panic!("unknown Snowflake key-pair alias '{alias}'"))
                .fingerprint
                .as_str()
        })
        .collect();
    let mut observed_fps = BTreeSet::new();
    for received in &requests {
        let request = &received.request;
        assert!(request.has_authorization, "a request carries no credential");
        assert_eq!(request.token_type.as_deref(), Some(KEYPAIR_JWT_TYPE));
        assert_ne!(
            received.answer,
            Some(FrontAnswer::Sent(reqwest::StatusCode::UNAUTHORIZED)),
            "Snowflake refused the key-pair JWT"
        );
        let verified = received
            .verified_jwt
            .as_ref()
            .expect("the local front independently verified every KEYPAIR_JWT");
        assert_eq!(verified.algorithm, "RS256");
        assert_eq!(verified.subject, qualified_user);
        assert_eq!(
            verified.issuer,
            format!("{qualified_user}.SHA256:{}", verified.fingerprint)
        );
        assert!(
            verified.expires_at > verified.issued_at
                && verified.expires_at - verified.issued_at <= 3600,
            "JWT expiry window must stay within Snowflake's 1-hour maximum"
        );
        assert!(
            expected_fps.contains(verified.fingerprint.as_str()),
            "unexpected JWT public-key fingerprint {}",
            verified.fingerprint
        );
        observed_fps.insert(verified.fingerprint.as_str());
        assert!(
            !request.body.windows(16).any(|w| w == b"BEGIN PRIVATE KE"),
            "a request body leaked private key PEM"
        );
    }
    for alias in aliases {
        let fp = tables.key_pairs[*alias].fingerprint.as_str();
        assert!(
            observed_fps.contains(fp),
            "expected at least one verified Snowflake request signed by key-pair '{alias}'"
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
