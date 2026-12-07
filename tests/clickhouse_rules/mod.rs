//! Outside the layer order: the steps that exercise ClickHouse table answers and interruptions.
//!
//! - **Owns.** A user a ClickHouse client connects as and the privileges it holds on the
//!   scenario's table, the changes an operator makes while an emitter writes, and the observed
//!   rows and routed errors after an interruption.
//! - **Depends on.** The scenario's prepared ClickHouse table, public ClickHouse SQL through the
//!   observer's client, and the Nervix subscription carrying routed errors.
//! - **Must not know.** How an emitter verifies its table or what an answer of ClickHouse means to
//!   it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the ClickHouse answer scenario steps")
)]

use super::*;

/// One identifier as ClickHouse SQL writes it, quoted so that its spelling and case are kept.
fn quoted(identifier: &str) -> String {
    format!("`{}`", identifier.replace('\\', "\\\\").replace('`', "\\`"))
}

/// One string literal as ClickHouse SQL writes it.
fn literal(text: &str) -> String {
    format!("'{}'", text.replace('\\', "\\\\").replace('\'', "\\'"))
}

/// The table the scenario prepared, as its statements name it.
fn prepared_table(world: &ScenarioWorld) -> String {
    world
        .clickhouse_table
        .as_ref()
        .expect("a ClickHouse table is prepared before it is changed")
        .clone()
}

#[then(expr = "the ClickHouse table contains exactly the records {string}")]
async fn clickhouse_table_contains_exact_records(world: &mut ScenarioWorld, records: String) {
    let table = prepared_table(world);
    let query =
        format!("SELECT clickhouse_action FROM {table} ORDER BY clickhouse_action FORMAT TSVRaw");
    let observed = clickhouse_post_for_world(world, &query)
        .await
        .assured("the table remains readable after all requests completed");
    let expected = records.split_whitespace().collect::<Vec<_>>();
    assert_eq!(observed.lines().collect::<Vec<_>>(), expected);
}

#[then(expr = "the ClickHouse interruption routes exactly {int} errors for {string}")]
async fn clickhouse_routes_interrupted_records(
    world: &mut ScenarioWorld,
    count: usize,
    record: String,
) {
    let session = world
        .active_session
        .as_mut()
        .assured("the scenario created the failure subscription");
    for _ in 0..count {
        nervix_primitives::task::consume_budget().await;
        let event = session
            .try_next_subscription(Duration::from_secs(30))
            .await
            .assured("the failure subscription stays readable")
            .assured("the interrupted record reaches the failure subscription");
        assert_eq!(event.subscription.as_str(), "failed_subscription");
        let (key, payload) = event
            .payload
            .split_once(" payload=")
            .assured("the failed record carries its branch key and payload");
        assert_eq!(key, r#"key={"branch":"alpha"}"#);
        let mut actual: serde_json::Value =
            serde_json::from_str(payload).assured("the error relay sends a JSON record");
        let external_code = actual
            .as_object_mut()
            .assured("the error relay sends a JSON object")
            .remove("external_code");
        assert!(
            external_code
                .as_ref()
                .is_none_or(serde_json::Value::is_null),
            "the interrupted insert has no external code: {external_code:?}"
        );
        assert_eq!(
            actual,
            serde_json::json!({"record": record, "error_class": "unavailable", "operation": "publish"})
        );
    }
    let extra = session
        .try_next_subscription(Duration::from_millis(500))
        .await
        .assured("the failure subscription stays readable");
    assert!(extra.is_none(), "an extra failure was routed: {extra:?}");
}

/// Runs `statement` as the scenario's observer, the server's administrator.
async fn execute(world: &ScenarioWorld, statement: String) {
    clickhouse_post(world.dependencies.endpoints(), &statement)
        .await
        .unwrap_or_else(|error| panic!("ClickHouse refused {statement:?}: {error}"));
}

/// Names the scenario's table without creating it, so an emitter starts against a table the
/// operator has not provisioned yet.
#[given(expr = "ClickHouse table {string} does not exist")]
async fn clickhouse_table_does_not_exist(world: &mut ScenarioWorld, table: String) {
    let table = expand_placeholders(world, &table);
    execute(world, format!("DROP TABLE IF EXISTS {table}")).await;
    world.clickhouse_table = Some(table);
    world.clickhouse_tls = false;
}

/// Creates the scenario's table with the columns every ClickHouse scenario table has.
#[when(expr = "ClickHouse creates the table")]
#[when(expr = "ClickHouse creates the table again")]
async fn clickhouse_creates_the_table(world: &mut ScenarioWorld) {
    let table = prepared_table(world);
    execute(world, clickhouse_scenario_table(&table)).await;
}

#[when("ClickHouse drops the table")]
async fn clickhouse_drops_the_table(world: &mut ScenarioWorld) {
    let table = prepared_table(world);
    execute(world, format!("DROP TABLE {table}")).await;
}

#[given(expr = "ClickHouse drops column {string} of the table")]
#[when(expr = "ClickHouse drops column {string} of the table")]
async fn clickhouse_drops_column(world: &mut ScenarioWorld, column: String) {
    let table = prepared_table(world);
    let column = quoted(&column);
    execute(world, format!("ALTER TABLE {table} DROP COLUMN {column}")).await;
}

#[when(expr = "ClickHouse adds column {string} of type {string} to the table")]
async fn clickhouse_adds_column(world: &mut ScenarioWorld, column: String, ty: String) {
    let table = prepared_table(world);
    let column = quoted(&column);
    execute(
        world,
        format!("ALTER TABLE {table} ADD COLUMN {column} {ty}"),
    )
    .await;
}

/// A user an emitter's client can log in as, holding `privilege` on the scenario's table and
/// nothing else.
#[given(expr = "ClickHouse user {string} with password {string} may {word} the table")]
#[when(expr = "ClickHouse user {string} with password {string} may {word} the table")]
async fn clickhouse_user_may(
    world: &mut ScenarioWorld,
    user: String,
    password: String,
    privilege: String,
) {
    let user = quoted(&expand_placeholders(world, &user));
    let password = literal(&password);
    let privilege = match privilege.as_str() {
        "insert" => "INSERT",
        "read" => "SELECT",
        other => panic!("unknown ClickHouse table privilege {other:?}"),
    };
    let table = prepared_table(world);
    execute(
        world,
        format!("CREATE USER {user} IDENTIFIED WITH plaintext_password BY {password}"),
    )
    .await;
    execute(world, format!("GRANT {privilege} ON {table} TO {user}")).await;
}

#[when(expr = "ClickHouse grants INSERT on the table to user {string}")]
async fn clickhouse_grants_insert(world: &mut ScenarioWorld, user: String) {
    let user = quoted(&expand_placeholders(world, &user));
    let table = prepared_table(world);
    execute(world, format!("GRANT INSERT ON {table} TO {user}")).await;
}

/// ClickHouse's answer to an emitter's `EXISTS TABLE` lookup that finds its table, as a scripted
/// receiver writes it: a `RowBinaryWithNamesAndTypes` body of one `UInt8` column `result` holding
/// `1`, captured from the ClickHouse server the scenarios run. A scenario names it as the
/// placeholder `clickhouse_table_exists_answer`, so a feature table carries no escapes.
#[given("a scripted ClickHouse server answers that a table exists")]
async fn scripted_clickhouse_answers_that_a_table_exists(world: &mut ScenarioWorld) {
    world.placeholders.insert(
        "clickhouse_table_exists_answer".to_string(),
        r"raw HTTP/1.1 200 OK\r\nContent-Length: 15\r\n\r\n\x01\x06result\x05UInt8\x01".to_string(),
    );
}
