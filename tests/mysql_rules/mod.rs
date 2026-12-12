//! Outside the layer order: the steps of the MySQL answer and table verification scenarios.
//!
//! - **Owns.** A MySQL account a client logs in as, the address that names it, the password and
//!   authentication method it logs in with and the privileges it holds on the scenario's table,
//!   and the changes an operator makes to that table and that account while an emitter writes.
//! - **Depends on.** The scenario's prepared MySQL table, its MySQL endpoints and the `mysql_async`
//!   driver.
//! - **Must not know.** How an emitter verifies its table or what an answer of MySQL means to it.

use super::*;

/// One identifier as MySQL writes it, quoted so that its spelling is kept.
fn quoted(identifier: &str) -> String {
    format!("`{}`", identifier.replace('`', "``"))
}

/// One string literal as MySQL writes it.
fn literal(text: &str) -> String {
    format!("'{}'", text.replace('\\', "\\\\").replace('\'', "''"))
}

/// The table the scenario prepared, as its statements name it in the database of the scenario's
/// MySQL address.
fn prepared_table(world: &ScenarioWorld) -> String {
    let table = world
        .mysql_table
        .as_ref()
        .expect("a MySQL table is prepared before it is changed");
    quoted(table)
}

/// The account a scenario's `name` stands for, unique to the scenario and within the 32 characters
/// MySQL allows a user name.
fn account(world: &ScenarioWorld, name: &str) -> String {
    let suffix: String = world.test_id.chars().take(20).collect();
    format!("{name}_{suffix}")
}

/// The account a scenario's `name` stands for, as a MySQL statement names it from any host.
fn account_from_any_host(world: &ScenarioWorld, name: &str) -> String {
    format!("{}@'%'", literal(&account(world, name)))
}

/// Runs `statement` as `root`, which may change every table and account.
async fn execute_as_root(world: &ScenarioWorld, statement: String) {
    let pool = mysql_root_pool(world.dependencies.endpoints()).expect("the root endpoint is valid");
    let mut connection = pool.get_conn().await.expect("MySQL is running");
    connection
        .query_drop(&statement)
        .await
        .unwrap_or_else(|error| panic!("MySQL refused {statement:?}: {error}"));
    drop(connection);
    pool.disconnect()
        .await
        .expect("the fixture pool disconnects");
}

/// The address a client logs in with as the account `name` stands for, with `password`, whether
/// or not that account exists yet.
#[given(
    expr = "the MySQL address of account {string} with password {string} is saved as placeholder \
            {string}"
)]
async fn mysql_account_address(
    world: &mut ScenarioWorld,
    name: String,
    password: String,
    placeholder: String,
) {
    let user = account(world, &name);
    let endpoint = world
        .dependencies
        .endpoints()
        .get(MYSQL_ADDR)
        .expect("MySQL is running");
    let mut endpoint = url::Url::parse(endpoint).expect("the fixture endpoint is a URL");
    endpoint
        .set_username(&user)
        .expect("a MySQL URL accepts a user");
    endpoint
        .set_password(Some(&password))
        .expect("a MySQL URL accepts a password");
    world.placeholders.insert(placeholder, endpoint.to_string());
}

/// Creates the account `name` stands for, which logs in with `password` through the authentication
/// method `method` where one is named and through the server's default otherwise, and may insert
/// into the table and nothing more.
async fn create_inserting_account(
    world: &ScenarioWorld,
    name: &str,
    password: &str,
    method: Option<&str>,
) {
    let user = account_from_any_host(world, name);
    let table = prepared_table(world);
    let password = literal(password);
    let identified = match method {
        Some(method) => format!("IDENTIFIED WITH {} BY {password}", literal(method)),
        None => format!("IDENTIFIED BY {password}"),
    };
    execute_as_root(world, format!("CREATE USER {user} {identified}")).await;
    execute_as_root(world, format!("GRANT INSERT ON {table} TO {user}")).await;
}

/// An account an emitter's client can log in as, which may insert into the table and nothing more.
#[given(expr = "MySQL account {string} with password {string} may insert into the table")]
async fn mysql_account_may_insert(world: &mut ScenarioWorld, name: String, password: String) {
    create_inserting_account(world, &name, &password, None).await;
}

/// An account that logs in through the authentication method `method`, such as one the client does
/// not implement, and may insert into the table and nothing more.
#[given(
    expr = "MySQL account {string} with password {string} logging in with {string} may insert \
            into the table"
)]
async fn mysql_account_with_method_may_insert(
    world: &mut ScenarioWorld,
    name: String,
    password: String,
    method: String,
) {
    create_inserting_account(world, &name, &password, Some(&method)).await;
}

/// Gives the account `name` stands for the password `password`, through the method it logs in with.
#[when(expr = "MySQL changes the password of account {string} to {string}")]
async fn mysql_changes_password(world: &mut ScenarioWorld, name: String, password: String) {
    let user = account_from_any_host(world, &name);
    let password = literal(&password);
    execute_as_root(world, format!("ALTER USER {user} IDENTIFIED BY {password}")).await;
}

/// Moves the account `name` stands for to the authentication method `method`, with `password`.
#[when(expr = "MySQL account {string} logs in with {string} and password {string}")]
async fn mysql_account_logs_in_with(
    world: &mut ScenarioWorld,
    name: String,
    method: String,
    password: String,
) {
    let user = account_from_any_host(world, &name);
    let method = literal(&method);
    let password = literal(&password);
    execute_as_root(
        world,
        format!("ALTER USER {user} IDENTIFIED WITH {method} BY {password}"),
    )
    .await;
}

/// An account an emitter's client can log in as, which may read the table but not insert into it.
#[given(expr = "MySQL account {string} with password {string} may only read the table")]
async fn mysql_account_may_only_read(world: &mut ScenarioWorld, name: String, password: String) {
    let user = account_from_any_host(world, &name);
    let table = prepared_table(world);
    let password = literal(&password);
    execute_as_root(
        world,
        format!("CREATE USER {user} IDENTIFIED BY {password}"),
    )
    .await;
    execute_as_root(world, format!("GRANT SELECT ON {table} TO {user}")).await;
}

#[when(expr = "MySQL grants INSERT on the table to account {string}")]
async fn mysql_grants_insert(world: &mut ScenarioWorld, name: String) {
    let user = account_from_any_host(world, &name);
    let table = prepared_table(world);
    execute_as_root(world, format!("GRANT INSERT ON {table} TO {user}")).await;
}

#[given("MySQL drops the table")]
#[when("MySQL drops the table")]
async fn mysql_drops_the_table(world: &mut ScenarioWorld) {
    let table = prepared_table(world);
    execute_as_root(world, format!("DROP TABLE {table}")).await;
}

/// Creates the dropped table again with the columns it was prepared with.
#[when("MySQL creates the table again")]
async fn mysql_creates_the_table_again(world: &mut ScenarioWorld) {
    let table = world
        .mysql_table
        .as_ref()
        .expect("a MySQL table is prepared before it is created again")
        .clone();
    execute_as_root(world, mysql_table_definition(&table, false)).await;
}

#[given(expr = "MySQL drops column {string} of the table")]
async fn mysql_drops_column(world: &mut ScenarioWorld, column: String) {
    let table = prepared_table(world);
    let column = quoted(&column);
    execute_as_root(world, format!("ALTER TABLE {table} DROP COLUMN {column}")).await;
}

/// Adds `column` of the SQL type `ty` as MySQL writes it.
#[when(expr = "MySQL adds column {string} of type {string} to the table")]
async fn mysql_adds_column(world: &mut ScenarioWorld, column: String, ty: String) {
    let table = prepared_table(world);
    let column = quoted(&column);
    execute_as_root(
        world,
        format!("ALTER TABLE {table} ADD COLUMN {column} {ty}"),
    )
    .await;
}

/// Gives `column` the SQL type `ty` as MySQL writes it, such as an ENUM of the values it allows.
#[given(expr = "MySQL changes column {string} of the table to type {string}")]
async fn mysql_changes_column(world: &mut ScenarioWorld, column: String, ty: String) {
    let table = prepared_table(world);
    let column = quoted(&column);
    execute_as_root(
        world,
        format!("ALTER TABLE {table} MODIFY COLUMN {column} {ty}"),
    )
    .await;
}
