//! Outside the layer order: the steps of the store-encoding scenarios, which check that a row
//! emitter stores each value exactly or refuses its row.
//!
//! - **Owns.** Tables of the scenario's own column types in Postgres, MySQL and ClickHouse, the
//!   text each store prints for the values one row holds, and the documents of a MongoDB
//!   collection in relaxed extended JSON.
//! - **Depends on.** The scenario's dependency endpoints and the database drivers its observers use.
//! - **Must not know.** How an emitter encodes a value or what its store declares.

use nervix_test_environment::MARIADB_ADDR;

use super::*;

/// How long an observer waits for what an emitter writes. It ends as soon as the rows match.
const OBSERVATION: Duration = Duration::from_secs(30);

/// The rows a docstring lists, one per line with its values separated by ` | `, sorted.
pub(super) fn expected_rows(world: &ScenarioWorld, step: &Step) -> Vec<String> {
    let mut rows: Vec<String> = expand_placeholders(world, docstring(step))
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(str::to_owned)
        .collect();
    rows.sort();
    rows
}

/// The columns a step names, in the order it names them.
pub(super) fn column_list(columns: &str) -> Vec<String> {
    columns
        .split(',')
        .map(str::trim)
        .filter(|column| !column.is_empty())
        .map(str::to_owned)
        .collect()
}

/// Waits until `read` returns exactly `expected`, failing with the last rows it saw.
pub(super) async fn eventually_rows<F, Fut>(store: &str, expected: Vec<String>, mut read: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Vec<String>>,
{
    let deadline = Instant::now() + OBSERVATION;
    loop {
        let mut observed = read().await;
        observed.sort();
        if observed == expected {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{store} holds\n{}\ninstead of\n{}",
            observed.join("\n"),
            expected.join("\n")
        );
        nervix_primitives::time::sleep(Duration::from_millis(200)).await;
    }
}

#[given(expr = "Postgres table {string} exists with columns {string}")]
async fn postgres_table_with_columns(world: &mut ScenarioWorld, table: String, columns: String) {
    let table = expand_placeholders(world, &table);
    let client = world
        .dependencies
        .postgres_client(false)
        .expect("failed to connect to Postgres");
    sqlx::raw_sql(SqlxAssertSqlSafe(format!(
        "DROP TABLE IF EXISTS \"{table}\"; CREATE TABLE \"{table}\" ({columns});"
    )))
    .execute(&client)
    .await
    .expect("failed to create the Postgres table");
    world.postgres_table = Some(format!("\"{table}\""));
    world.postgres_tls = false;
}

#[then(expr = "the Postgres table {string} eventually holds exactly these rows of {string}")]
async fn postgres_table_holds_rows(
    world: &mut ScenarioWorld,
    table: String,
    columns: String,
    #[step] step: &Step,
) {
    let table = expand_placeholders(world, &table);
    let expected = expected_rows(world, step);
    let mut printed = Vec::new();
    for column in column_list(&columns) {
        printed.push(format!("coalesce(\"{column}\"::text, 'NULL')"));
    }
    let query = format!(
        "SELECT concat_ws(' | ', {}) FROM \"{table}\"",
        printed.join(", ")
    );
    let client = world
        .dependencies
        .postgres_client(false)
        .expect("failed to connect to Postgres");
    eventually_rows("the Postgres table", expected, || {
        let query = query.clone();
        let client = client.clone();
        async move {
            let rows = sqlx::query(SqlxAssertSqlSafe(query))
                .fetch_all(&client)
                .await
                .expect("failed to read the Postgres table");
            rows.iter().map(|row| row.get::<String, _>(0)).collect()
        }
    })
    .await;
}

#[given(expr = "MySQL table {string} exists with columns {string}")]
async fn mysql_table_with_columns(world: &mut ScenarioWorld, table: String, columns: String) {
    let pool = mysql_pool(world.dependencies.endpoints(), false).expect("failed to build a pool");
    mysql_store_table(world, &table, &columns, pool).await;
}

#[given("MariaDB is running")]
async fn mariadb_is_running(world: &mut ScenarioWorld) {
    initialize_scenario_identity(world);
    world
        .dependencies
        .start_mariadb(&world.test_id)
        .await
        .expect("MariaDB test container should start");
    refresh_dependency_configuration(world);
}

fn mariadb_pool(world: &ScenarioWorld) -> MySqlPool {
    let address = world
        .dependencies
        .endpoints()
        .get(MARIADB_ADDR)
        .expect("MariaDB is running");
    let options = MySqlOpts::from_url(address).expect("the MariaDB test address is valid");
    MySqlPool::new(options)
}

#[given(expr = "MariaDB table {string} exists with columns {string}")]
async fn mariadb_table_with_columns(world: &mut ScenarioWorld, table: String, columns: String) {
    let pool = mariadb_pool(world);
    mysql_store_table(world, &table, &columns, pool).await;
}

async fn mysql_store_table(world: &mut ScenarioWorld, table: &str, columns: &str, pool: MySqlPool) {
    let table = expand_placeholders(world, table);
    let mut conn = pool.get_conn().await.expect("failed to connect to MySQL");
    conn.query_drop(format!("DROP TABLE IF EXISTS `{table}`"))
        .await
        .expect("failed to drop the MySQL table");
    conn.query_drop(format!("CREATE TABLE `{table}` ({columns})"))
        .await
        .expect("failed to create the MySQL table");
    drop(conn);
    pool.disconnect().await.expect("failed to disconnect MySQL");
    world.mysql_table = Some(table);
    world.mysql_tls = false;
}

#[then(expr = "the MySQL table {string} eventually holds exactly these rows of {string}")]
async fn mysql_table_holds_rows(
    world: &mut ScenarioWorld,
    table: String,
    columns: String,
    #[step] step: &Step,
) {
    let pool = mysql_pool(world.dependencies.endpoints(), false).expect("failed to build a pool");
    mysql_store_holds_rows(world, &table, &columns, step, pool).await;
}

#[then(expr = "the MariaDB table {string} eventually holds exactly these rows of {string}")]
async fn mariadb_table_holds_rows(
    world: &mut ScenarioWorld,
    table: String,
    columns: String,
    #[step] step: &Step,
) {
    let pool = mariadb_pool(world);
    mysql_store_holds_rows(world, &table, &columns, step, pool).await;
}

async fn mysql_store_holds_rows(
    world: &ScenarioWorld,
    table: &str,
    columns: &str,
    step: &Step,
    pool: MySqlPool,
) {
    let table = expand_placeholders(world, table);
    let expected = expected_rows(world, step);
    let mut printed = Vec::new();
    for column in column_list(columns) {
        printed.push(format!("COALESCE(CAST(`{column}` AS CHAR), 'NULL')"));
    }
    let query = format!(
        "SELECT CONCAT_WS(' | ', {}) FROM `{table}`",
        printed.join(", ")
    );
    eventually_rows(&table, expected, || {
        let query = query.clone();
        let pool = pool.clone();
        async move {
            let mut conn = pool.get_conn().await.expect("failed to connect to MySQL");
            conn.query::<String, _>(query)
                .await
                .expect("failed to read the MySQL table")
        }
    })
    .await;
    pool.disconnect().await.expect("failed to disconnect MySQL");
}

#[when(expr = "the {word} store table {string} changes column {string} to {string}")]
async fn mysql_store_changes_column(
    world: &mut ScenarioWorld,
    store: String,
    table: String,
    column: String,
    ty: String,
) {
    let pool = match store.as_str() {
        "MySQL" => mysql_pool(world.dependencies.endpoints(), false).expect("MySQL is running"),
        "MariaDB" => mariadb_pool(world),
        _ => panic!("unsupported MySQL-compatible store '{store}'"),
    };
    let table = expand_placeholders(world, &table);
    let mut conn = pool.get_conn().await.expect("the store is running");
    conn.query_drop(format!(
        "ALTER TABLE `{table}` MODIFY COLUMN `{column}` {ty}"
    ))
    .await
    .expect("the test column accepts its new type");
    drop(conn);
    pool.disconnect()
        .await
        .expect("failed to disconnect the store");
}

#[then(expr = "the MySQL table {string} eventually holds exact datetime and bytes rows")]
async fn mysql_table_holds_native_rows(
    world: &mut ScenarioWorld,
    table: String,
    #[step] step: &Step,
) {
    let table = expand_placeholders(world, &table);
    let expected = expected_rows(world, step);
    let query = format!(
        "SELECT CONCAT_WS(' | ', tenant, id, DATE_FORMAT(happened_at, '%Y-%m-%d %H:%i:%s.%f'), \
         HEX(payload_bytes)) FROM `{table}`"
    );
    let pool = mysql_pool(world.dependencies.endpoints(), false).expect("failed to build a pool");
    eventually_rows("the MySQL table", expected, || {
        let query = query.clone();
        let pool = pool.clone();
        async move {
            let mut conn = pool.get_conn().await.expect("failed to connect to MySQL");
            conn.query::<String, _>(query)
                .await
                .expect("failed to read the MySQL table")
        }
    })
    .await;
    pool.disconnect().await.expect("failed to disconnect MySQL");
}

#[given(expr = "ClickHouse table {string} exists with columns {string}")]
async fn clickhouse_table_with_columns(world: &mut ScenarioWorld, table: String, columns: String) {
    let table = expand_placeholders(world, &table);
    clickhouse_post(
        world.dependencies.endpoints(),
        &format!("DROP TABLE IF EXISTS {table}"),
    )
    .await
    .expect("failed to drop the ClickHouse table");
    clickhouse_post(
        world.dependencies.endpoints(),
        &format!("CREATE TABLE {table} ({columns}) ENGINE = Memory"),
    )
    .await
    .expect("failed to create the ClickHouse table");
    world.clickhouse_table = Some(table);
    world.clickhouse_tls = false;
}

#[then(expr = "the ClickHouse table {string} eventually holds exactly these rows of {string}")]
async fn clickhouse_table_holds_rows(
    world: &mut ScenarioWorld,
    table: String,
    columns: String,
    #[step] step: &Step,
) {
    let table = expand_placeholders(world, &table);
    let expected = expected_rows(world, step);
    let mut printed = Vec::new();
    for column in column_list(&columns) {
        printed.push(format!("ifNull(toString({column}), 'NULL')"));
    }
    let query = format!(
        "SELECT concatWithSeparator(' | ', {}) FROM {table} FORMAT TabSeparatedRaw",
        printed.join(", ")
    );
    let endpoints = world.dependencies.endpoints();
    eventually_rows("the ClickHouse table", expected, || {
        let query = query.clone();
        async move {
            let body = clickhouse_post(endpoints, &query)
                .await
                .expect("failed to read the ClickHouse table");
            body.lines()
                .filter(|line| !line.is_empty())
                .map(str::to_owned)
                .collect()
        }
    })
    .await;
}

/// Every document of the scenario's collection in relaxed extended JSON, without its `_id`, with
/// its fields in sorted order so that equal documents print alike.
#[then("the MongoDB collection eventually holds exactly these extended JSON documents")]
async fn mongodb_collection_holds_documents(world: &mut ScenarioWorld, #[step] step: &Step) {
    let mut expected = Vec::new();
    for line in expected_rows(world, step) {
        let document: BTreeMap<String, serde_json::Value> = serde_json::from_str(&line)
            .unwrap_or_else(|error| panic!("{line:?} is not a JSON object: {error}"));
        expected.push(serde_json::to_string(&document).expect("a JSON object serializes"));
    }
    expected.sort();
    let prepared = world
        .mongodb_collection
        .clone()
        .expect("a MongoDB collection is prepared before it is read");
    let client = prepared.client(world.dependencies.endpoints()).await;
    let collection = client
        .database("nervix")
        .collection::<MongoDbDocument>(&prepared.name);
    eventually_rows("the MongoDB collection", expected, || {
        let collection = collection.clone();
        async move {
            let documents = collection
                .find(mongodb_doc! {})
                .await
                .expect("failed to query the MongoDB collection")
                .try_collect::<Vec<_>>()
                .await
                .expect("failed to read the MongoDB documents");
            let mut printed = Vec::with_capacity(documents.len());
            for mut document in documents {
                document.remove("_id");
                let json = MongoDbBson::Document(document).into_relaxed_extjson();
                let sorted: BTreeMap<String, serde_json::Value> =
                    serde_json::from_value(json).expect("a BSON document is a JSON object");
                printed.push(serde_json::to_string(&sorted).expect("a JSON object serializes"));
            }
            printed
        }
    })
    .await;
}
