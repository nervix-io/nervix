//! Outside the layer order: the steps of the Postgres answer and table verification scenarios.
//!
//! - **Owns.** A login role a Postgres client connects as and the INSERT privilege it holds on the
//!   scenario's table, the changes an operator makes to that table while an emitter writes to it,
//!   the statements a role ran as the server's statement statistics count them, and the text one
//!   column of one row stores.
//! - **Depends on.** The scenario's prepared Postgres table, its observation clients and the SQLx
//!   driver.
//! - **Must not know.** How an emitter verifies its table or what an answer of Postgres means to it.

use super::*;

/// One identifier as SQL writes it, quoted so that its spelling and case are kept.
fn quoted(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}

/// One string literal as SQL writes it.
fn literal(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

/// The table the scenario prepared, as its statements name it.
fn prepared_table(world: &ScenarioWorld) -> String {
    world
        .postgres_table
        .as_ref()
        .expect("a Postgres table is prepared before it is changed")
        .clone()
}

/// Runs `statements` as the scenario's observer, which owns the table and every role it creates.
async fn execute(world: &ScenarioWorld, statements: String) {
    let client = world
        .dependencies
        .postgres_client(world.postgres_tls)
        .expect("failed to connect to Postgres");
    sqlx::raw_sql(SqlxAssertSqlSafe(statements.clone()))
        .execute(&client)
        .await
        .unwrap_or_else(|error| panic!("Postgres refused {statements:?}: {error}"));
}

/// A role an emitter's client can log in as. It is not a superuser, so the privileges it holds on
/// the table decide what Postgres lets it write.
#[given(expr = "Postgres login role {string} with password {string} may insert into the table")]
#[when(expr = "Postgres login role {string} with password {string} may insert into the table")]
async fn postgres_login_role_may_insert(world: &mut ScenarioWorld, role: String, password: String) {
    let role = quoted(&expand_placeholders(world, &role));
    let table = prepared_table(world);
    let password = literal(&password);
    execute(
        world,
        format!("CREATE ROLE {role} LOGIN PASSWORD {password}; GRANT INSERT ON {table} TO {role};"),
    )
    .await;
}

#[given(expr = "Postgres revokes INSERT on the table from role {string}")]
#[when(expr = "Postgres revokes INSERT on the table from role {string}")]
async fn postgres_revokes_insert(world: &mut ScenarioWorld, role: String) {
    let role = quoted(&expand_placeholders(world, &role));
    let table = prepared_table(world);
    execute(world, format!("REVOKE INSERT ON {table} FROM {role}")).await;
}

#[when(expr = "Postgres grants INSERT on the table to role {string}")]
async fn postgres_grants_insert(world: &mut ScenarioWorld, role: String) {
    let role = quoted(&expand_placeholders(world, &role));
    let table = prepared_table(world);
    execute(world, format!("GRANT INSERT ON {table} TO {role}")).await;
}

#[when("Postgres drops the table")]
async fn postgres_drops_the_table(world: &mut ScenarioWorld) {
    let table = prepared_table(world);
    execute(world, format!("DROP TABLE {table}")).await;
}

/// Creates the dropped table again with the columns it was prepared with.
#[when("Postgres creates the table again")]
async fn postgres_creates_the_table_again(world: &mut ScenarioWorld) {
    let table = prepared_table(world);
    let tls = world.postgres_tls;
    prepare_postgres_table_schema(world, table, tls, false).await;
}

#[given(expr = "Postgres drops column {string} of the table")]
#[when(expr = "Postgres drops column {string} of the table")]
async fn postgres_drops_column(world: &mut ScenarioWorld, column: String) {
    let table = prepared_table(world);
    let column = quoted(&column);
    execute(world, format!("ALTER TABLE {table} DROP COLUMN {column}")).await;
}

#[given(expr = "Postgres adds column {string} of type {string} to the table")]
#[when(expr = "Postgres adds column {string} of type {string} to the table")]
async fn postgres_adds_column(world: &mut ScenarioWorld, column: String, ty: String) {
    let table = prepared_table(world);
    let column = quoted(&column);
    execute(
        world,
        format!("ALTER TABLE {table} ADD COLUMN {column} {ty}"),
    )
    .await;
}

/// Changes the type of a column that already holds rows, converting each of them as a cast to the
/// new type does.
#[when(expr = "Postgres changes column {string} of the table to type {string}")]
async fn postgres_changes_column_type(world: &mut ScenarioWorld, column: String, ty: String) {
    let table = prepared_table(world);
    let column = quoted(&column);
    execute(
        world,
        format!("ALTER TABLE {table} ALTER COLUMN {column} TYPE {ty} USING {column}::{ty}"),
    )
    .await;
}

/// One statement a role ran, as the server's statement statistics normalize it, and how often.
struct RoleStatement {
    query: String,
    calls: i64,
}

impl RoleStatement {
    /// Every statement of `statements`, one per line, for a failure to show what the role ran.
    fn describe(statements: &[Self]) -> String {
        let mut lines = Vec::with_capacity(statements.len());
        for statement in statements {
            lines.push(format!("{} x {}", statement.calls, statement.query));
        }
        lines.join("\n")
    }
}

/// The statements one role ran, as `pg_stat_statements` counts the completed ones: each insert and
/// each query of its own, and no protocol ping or statement that failed.
async fn role_statements(world: &ScenarioWorld, role: &str) -> Vec<RoleStatement> {
    let client = world
        .dependencies
        .postgres_client(world.postgres_tls)
        .expect("failed to connect to Postgres");
    let rows = sqlx::query(
        "SELECT s.query, s.calls FROM pg_stat_statements s JOIN pg_roles r ON r.oid = s.userid \
         WHERE r.rolname = $1 ORDER BY s.query",
    )
    .bind(role)
    .fetch_all(&client)
    .await
    .expect("failed to read Postgres statement statistics");
    let mut statements = Vec::with_capacity(rows.len());
    for row in &rows {
        statements.push(RoleStatement {
            query: row.get(0),
            calls: row.get(1),
        });
    }
    statements
}

/// Each role in these scenarios is the scenario's own, so what it ran is what its emitter ran.
#[then(expr = "Postgres role {string} has run exactly {int} statements")]
async fn postgres_role_has_run_statements(world: &mut ScenarioWorld, role: String, expected: i64) {
    let role = expand_placeholders(world, &role);
    // The server counts a statement before it reports the statement finished, so every write the
    // scenario saw complete is counted; the wait covers only the observer's view of the counts.
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let statements = role_statements(world, &role).await;
        let ran: i64 = statements.iter().map(|statement| statement.calls).sum();
        assert!(
            ran <= expected,
            "Postgres role {role} ran {ran} statements, more than {expected}:\n{}",
            RoleStatement::describe(&statements)
        );
        if ran == expected {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "Postgres role {role} ran {ran} statements, not {expected}:\n{}",
            RoleStatement::describe(&statements)
        );
        nervix_primitives::time::sleep(Duration::from_millis(100)).await;
    }
}

/// The text a column of the row an emitter wrote for one user holds, as Postgres prints its value.
#[then(expr = "column {string} of the Postgres row for user {int} reads {string}")]
async fn postgres_row_column_reads(
    world: &mut ScenarioWorld,
    column: String,
    user: i32,
    expected: String,
) {
    let table = prepared_table(world);
    let column = quoted(&column);
    let client = world
        .dependencies
        .postgres_client(world.postgres_tls)
        .expect("failed to connect to Postgres");
    let value: Option<String> = sqlx::query(SqlxAssertSqlSafe(format!(
        "SELECT {column}::text FROM {table} WHERE postgres_user_id = $1"
    )))
    .bind(user)
    .fetch_one(&client)
    .await
    .unwrap_or_else(|error| panic!("failed to read the Postgres row for user {user}: {error}"))
    .get(0);
    assert_eq!(
        value.as_deref(),
        Some(expected.as_str()),
        "column {column} of the row for user {user}"
    );
}
