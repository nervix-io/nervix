//! Public typed stateful processor reads across scenario nodes.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** Held-row, deadline, redaction, paging and count comparisons of processor state
//!   inspections through the native client.
//! - **Depends on.** The scenario world, verified inspection envelopes and Row presentation.
//! - **Must not know.** Branch tasks, their buffers or how an owner page crosses the interconnect.

use std::{collections::BTreeMap, time::Duration};

use cucumber::{gherkin::Step, then, when};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_core::{Client, CommandOutcome};
use nervix_client_wire::{
    CellView, StateInspection, StateInspectionResult, StateTableColumnScope, StateTablePage,
};
use nervix_models::parse_duration_text;
use nervix_primitives::time::{Instant, sleep};
use serde_json::Value;

use crate::{
    ScenarioWorld, docstring, expand_placeholders,
    materialized_state_inspection::{
        DescribedCounts, describe_entity, named_state_entity, table_cell_json,
    },
    state_reads_in_key_order::reply,
};

/// Columns whose values are domain times decided when the processor received or will release a
/// row, so a scenario compares them with dedicated steps instead of literal values.
const TIME_COLUMNS: [&str; 4] = ["received_at", "release_at", "timeout_at", "seen_at"];

/// What a saved page remembers to resume the same read.
#[derive(Debug, Default)]
pub(crate) struct Observations {
    continuation: Option<String>,
    resident: Option<nervix_models::ResidentStateMemory>,
    inference_publications: BTreeMap<(String, String), u64>,
}

mod inferencer;
mod partition_moves;
#[path = "published.rs"]
mod published;

/// One displayed row: its optional partition, branch key and state fields, and the key a
/// reorderer orders it by when its table carries one.
struct DisplayedRow {
    partition: Option<u32>,
    branch: Value,
    fields: serde_json::Map<String, Value>,
    /// The key the row carries after its `state` columns, under the name of its scope:
    /// `ordering_key` or `correlation_key`.
    key: Option<(&'static str, serde_json::Map<String, Value>)>,
}

/// The name a key column's scope displays under, or `None` for a column outside every key.
fn key_scope_name(scope: StateTableColumnScope) -> Option<&'static str> {
    match scope {
        StateTableColumnScope::OrderingKey => Some(nervix_models::ORDERING_KEY_SCOPE),
        StateTableColumnScope::CorrelationKey => Some(nervix_models::CORRELATION_KEY_SCOPE),
        StateTableColumnScope::Partition
        | StateTableColumnScope::Branch
        | StateTableColumnScope::State => None,
    }
}

/// The key column scope a step names by its role: `ordering` or `correlation`.
fn key_column_scope(role: &str) -> StateTableColumnScope {
    match role {
        "ordering" => StateTableColumnScope::OrderingKey,
        "correlation" => StateTableColumnScope::CorrelationKey,
        other => panic!("unknown key role {other:?}; use ordering or correlation"),
    }
}

fn statement_kind(kind: &str) -> &'static str {
    match kind {
        "inferencer" => "INFERENCER",
        "reorderer" => "REORDERER",
        "correlator" => "CORRELATOR",
        "deduplicator" => "DEDUPLICATOR",
        "window" => "WINDOW PROCESSOR",
        "wasm_processor" => "WASM PROCESSOR",
        other => panic!("the scenario names an inspected processor kind, got {other:?}"),
    }
}

fn primary_table(kind: &str) -> &'static str {
    match kind {
        "inferencer" => "state",
        "reorderer" => "pending",
        "correlator" => "left",
        "deduplicator" => "keys",
        "window" => "rows",
        other => panic!("the scenario names an inspected processor kind, got {other:?}"),
    }
}

fn last_state(world: &ScenarioWorld) -> &StateInspection {
    world
        .last_client_outcome
        .as_ref()
        .assured("a native command completed")
        .state
        .as_deref()
        .assured("the command returned typed state")
}

async fn resident(world: &ScenarioWorld) -> nervix_models::ResidentStateMemory {
    let entity = last_state(world).entity.clone();
    describe_entity(world, &entity)
        .await
        .resident_memory
        .assured("DESCRIBE measures resident memory")
}

#[then(expr = "the last state page reports private bytes and shared input")]
async fn state_page_reports_private_and_shared(world: &mut ScenarioWorld) {
    let memory = resident(world).await;
    assert!(
        memory.private_bytes > 0,
        "the fixture keeps private state: {memory:?}"
    );
    assert!(
        memory.shared_input_bytes > 0,
        "the fixture retains Arrow input: {memory:?}"
    );
    world.processor_state_observations.resident = Some(memory);
}

#[then(expr = "the last state page reports less shared input")]
async fn state_page_reports_less_shared(world: &mut ScenarioWorld) {
    let before = world
        .processor_state_observations
        .resident
        .assured("the scenario recorded the initial state reading");
    let after = resident(world).await;
    assert!(
        after.shared_input_bytes < before.shared_input_bytes,
        "before {before:?}, after {after:?}"
    );
}

#[then(expr = "the last state page reports {int} private state bytes and {int} shared input bytes")]
async fn state_page_exact_resident(world: &mut ScenarioWorld, private: u64, shared: u64) {
    assert_eq!(
        resident(world).await,
        nervix_models::ResidentStateMemory {
            private_bytes: private,
            shared_input_bytes: shared,
        }
    );
}

fn processor_kind(state: &StateInspection) -> nervix_models::ModelKind {
    state
        .entity
        .domain_node()
        .assured("a processor inspection names a domain node")
        .node
        .kind
}

fn displayed_table_rows(table: &StateTablePage) -> Vec<DisplayedRow> {
    assert!(
        table.valid_structure(),
        "state table structure is valid: {table:?}"
    );
    let partition_index = table
        .columns
        .iter()
        .position(|column| column.scope == StateTableColumnScope::Partition);
    let branch_indices: Vec<(usize, &str)> = table
        .columns
        .iter()
        .enumerate()
        .filter(|(_, column)| column.scope == StateTableColumnScope::Branch)
        .map(|(index, column)| (index, column.field.name.as_str()))
        .collect();
    let state_indices: Vec<(usize, &str)> = table
        .columns
        .iter()
        .enumerate()
        .filter(|(_, column)| column.scope == StateTableColumnScope::State)
        .map(|(index, column)| (index, column.field.name.as_str()))
        .collect();
    let mut key_scope = None;
    let mut key_indices: Vec<(usize, &str)> = Vec::new();
    for (index, column) in table.columns.iter().enumerate() {
        if let Some(scope) = key_scope_name(column.scope) {
            key_scope = Some(scope);
            key_indices.push((index, column.field.name.as_str()));
        }
    }
    let mut rows = Vec::new();
    for frame in &table.frames {
        assert!(
            frame.batch().branch_key().is_none(),
            "flat state table frames carry no separate branch key"
        );
        for row in frame.batch().rows() {
            let partition = partition_index.map(|index| match row.get(index) {
                Some(CellView::U32(value)) => value,
                other => panic!("partition column must carry U32, got {other:?}"),
            });
            let branch = if branch_indices.is_empty() {
                Value::Null
            } else {
                let mut map = serde_json::Map::new();
                for &(index, name) in &branch_indices {
                    if let Some(cell) = row.get(index)
                        && !matches!(cell, CellView::Null)
                    {
                        map.insert(
                            name.to_owned(),
                            table_cell_json(cell, &table.columns[index].field.ty),
                        );
                    }
                }
                Value::Object(map)
            };
            let mut fields = serde_json::Map::new();
            for &(index, name) in &state_indices {
                if let Some(cell) = row.get(index)
                    && !matches!(cell, CellView::Null)
                {
                    fields.insert(
                        name.to_owned(),
                        table_cell_json(cell, &table.columns[index].field.ty),
                    );
                }
            }
            let key = match key_scope {
                None => None,
                Some(scope) => {
                    let mut key = serde_json::Map::new();
                    for &(index, name) in &key_indices {
                        if let Some(cell) = row.get(index)
                            && !matches!(cell, CellView::Null)
                        {
                            key.insert(
                                name.to_owned(),
                                table_cell_json(cell, &table.columns[index].field.ty),
                            );
                        }
                    }
                    Some((scope, key))
                }
            };
            rows.push(DisplayedRow {
                partition,
                branch,
                fields,
                key,
            });
        }
    }
    rows
}

/// Returns the table `name` of the last inspected entity: directly from `last_state(world)` when
/// it already carries that table, or by reading `SHOW <kind> <id> STATE <name> FORMAT JSON;`.
async fn read_last_entity_table(world: &ScenarioWorld, name: &str) -> StateInspection {
    let last = last_state(world);
    if let StateInspectionResult::Table(table) = &last.result
        && table.table.as_str() == name
    {
        return last.clone();
    }
    let entity = last
        .entity
        .domain_node()
        .assured("a processor inspection names a domain node");
    let statement = format!(
        "SHOW {} {} STATE {name} FORMAT JSON;",
        entity.node.kind.keyword_phrase(),
        entity.node.identifier
    );
    let client = world
        .transaction_clients
        .values()
        .next()
        .assured("a scenario client is connected")
        .clone();
    let outcome = client
        .execute(statement.clone())
        .await
        .unwrap_or_else(|error| panic!("reading table {name:?}: {statement}: {error}"));
    assert!(
        outcome.succeeded(),
        "reading table {name:?} via {statement} failed: {}",
        outcome.message
    );
    *outcome
        .state
        .assured("state table read returns typed state")
}

/// Every row of the named table, without its time columns.
fn section_rows(state: &StateInspection, name: &str) -> Vec<Value> {
    let StateInspectionResult::Table(table) = &state.result else {
        panic!("expected a flat state table: {state:?}");
    };
    assert_eq!(table.table.as_str(), name);
    let key_timestamp = if name == "keys" {
        let field = table
            .columns
            .iter()
            .rev()
            .find(|column| column.scope == StateTableColumnScope::State)
            .assured("a deduplicator appends its first-seen time after the key fields");
        assert_eq!(field.field.ty, nervix_models::ParseAsType::Datetime);
        Some(field.field.name.as_str())
    } else {
        None
    };
    let mut rows = Vec::new();
    for mut row in displayed_table_rows(table) {
        if let Some(column) = key_timestamp {
            row.fields.remove(column);
        } else {
            for column in TIME_COLUMNS {
                row.fields.remove(column);
            }
        }
        let mut displayed = serde_json::json!({"branch": row.branch, "fields": row.fields});
        if let Some((scope, key)) = row.key {
            displayed[scope] = Value::Object(key);
        }
        rows.push(displayed);
    }
    rows
}

/// Every row of the table, in page order and with all of its columns.
pub(crate) fn complete_rows(state: &StateInspection) -> Vec<String> {
    let StateInspectionResult::Table(table) = &state.result else {
        panic!("expected a flat state table: {state:?}");
    };
    let mut rows = Vec::new();
    for row in displayed_table_rows(table) {
        let mut displayed = serde_json::json!({
            "table": table.table.as_str(),
            "partition": row.partition,
            "branch": row.branch,
            "fields": row.fields,
        });
        if let Some((scope, key)) = row.key {
            displayed[scope] = Value::Object(key);
        }
        rows.push(serde_json::to_string(&displayed).assured("a displayed row serializes"));
    }
    rows
}

fn sorted(mut rows: Vec<String>) -> Vec<String> {
    rows.sort();
    rows
}

fn rendered_rows(rows: &[Value]) -> Vec<String> {
    sorted(
        rows.iter()
            .map(|row| serde_json::to_string(&ordered_members(row)).assured("a row serializes"))
            .collect(),
    )
}

/// `value` with every object's members ordered by name. A JSON object's members are unordered, and
/// the Row presentation writes them by name while an expected row lists them as written, so rows
/// compare by their members' values alone.
fn ordered_members(value: &Value) -> Value {
    match value {
        Value::Object(members) => {
            let mut by_name = BTreeMap::new();
            for (name, member) in members {
                by_name.insert(name.clone(), ordered_members(member));
            }
            let mut ordered = serde_json::Map::new();
            for (name, member) in by_name {
                ordered.insert(name, member);
            }
            Value::Object(ordered)
        }
        Value::Array(items) => Value::Array(items.iter().map(ordered_members).collect()),
        other => other.clone(),
    }
}

/// The domain times of one column for every row of the named table, keyed by the row's branch.
fn section_times(state: &StateInspection, name: &str, column: &str) -> Vec<(String, i64)> {
    let StateInspectionResult::Table(table) = &state.result else {
        panic!("expected a flat state table: {state:?}");
    };
    assert_eq!(table.table.as_str(), name);
    let index = table
        .columns
        .iter()
        .position(|candidate| {
            candidate.scope == StateTableColumnScope::State
                && candidate.field.name.as_str() == column
        })
        .unwrap_or_else(|| panic!("table {name:?} has no state.{column:?} column"));
    let branch_indices: Vec<(usize, &str)> = table
        .columns
        .iter()
        .enumerate()
        .filter(|(_, candidate)| candidate.scope == StateTableColumnScope::Branch)
        .map(|(i, candidate)| (i, candidate.field.name.as_str()))
        .collect();
    let mut times = Vec::new();
    for frame in &table.frames {
        let batch = frame.batch();
        for row in batch.rows() {
            let Some(CellView::Datetime(time)) = row.get(index) else {
                panic!("{column:?} keeps its datetime type");
            };
            let key = if branch_indices.is_empty() {
                "null".to_string()
            } else {
                let mut map = serde_json::Map::new();
                for &(branch_index, branch_name) in &branch_indices {
                    if let Some(cell) = row.get(branch_index)
                        && !matches!(cell, CellView::Null)
                    {
                        map.insert(
                            branch_name.to_owned(),
                            table_cell_json(cell, &table.columns[branch_index].field.ty),
                        );
                    }
                }
                serde_json::to_string(&Value::Object(map)).assured("branch key serializes")
            };
            times.push((key, time.unix_nanos()));
        }
    }
    times
}

fn expected_rows(text: &str) -> Vec<Value> {
    text.lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| serde_json::from_str(line.trim()).assured("one expected row object per line"))
        .collect()
}

async fn execute(world: &ScenarioWorld, client: &str, statement: String) -> CommandOutcome {
    let client: Client = world
        .transaction_clients
        .get(client)
        .unwrap_or_else(|| panic!("client {client:?} must be connected"))
        .clone();
    reply(&client, &statement).await
}

fn record(world: &mut ScenarioWorld, outcome: CommandOutcome) {
    if outcome.succeeded() {
        world.last_command_output = Some(outcome.message.clone());
        world.last_command_error = None;
    } else {
        world.last_command_output = None;
        world.last_command_error = Some(outcome.message.clone());
    }
    world.last_client_outcome = Some(outcome);
}

fn table_rows_count(outcome: &CommandOutcome) -> Option<u64> {
    let state = outcome.state.as_deref()?;
    let StateInspectionResult::Table(table) = &state.result else {
        return None;
    };
    Some(table.rows)
}

/// How many rows a step waits for a processor to hold.
#[derive(Clone, Copy, Debug)]
enum AwaitedRows {
    Exactly(u64),
    AtLeast(u64),
}

impl AwaitedRows {
    fn are_held_by(self, rows: u64) -> bool {
        match self {
            Self::Exactly(awaited) => rows == awaited,
            Self::AtLeast(awaited) => rows >= awaited,
        }
    }
}

impl std::fmt::Display for AwaitedRows {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Exactly(rows) => write!(formatter, "{rows} rows"),
            Self::AtLeast(rows) => write!(formatter, "at least {rows} rows"),
        }
    }
}

/// One read of a processor's rows.
struct HeldRows {
    /// How many it holds in all branches, once its answer carries a table.
    count: Option<u64>,
    outcome: CommandOutcome,
}

async fn read_held_rows(world: &ScenarioWorld, client: &str, kind: &str, name: &str) -> HeldRows {
    let statement = format!(
        "SHOW {} {name} STATE {} FORMAT JSON;",
        statement_kind(kind),
        primary_table(kind)
    );
    let outcome = execute(world, client, statement).await;
    let mut count = table_rows_count(&outcome);
    // A correlator keeps the records of each of its two sides in a table of its own.
    if kind == "correlator"
        && let Some(left) = count
    {
        let statement = format!("SHOW CORRELATOR {name} STATE right FORMAT JSON;");
        let right = execute(world, client, statement).await;
        count = table_rows_count(&right).map(|right| left + right);
    }
    HeldRows { count, outcome }
}

async fn until_processor_holds(
    world: &mut ScenarioWorld,
    within: &str,
    client: &str,
    kind: &str,
    name: &str,
    awaited: AwaitedRows,
) {
    let bound = parse_duration_text(within).assured("the scenario names a valid bound");
    let name = expand_placeholders(world, name);
    let deadline = Instant::now() + bound;
    loop {
        nervix_primitives::task::consume_budget().await;
        let held = read_held_rows(world, client, kind, &name).await;
        if let Some(count) = held.count
            && awaited.are_held_by(count)
        {
            record(world, held.outcome);
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{kind} {name:?} never held {awaited} within the bound; last: {}",
            held.outcome.message
        );
        sleep(Duration::from_millis(100)).await;
    }
}

#[then(expr = "within {string} client {string} sees {word} {string} hold {int} rows")]
async fn holds(
    world: &mut ScenarioWorld,
    duration: String,
    client: String,
    kind: String,
    name: String,
    rows: u64,
) {
    until_processor_holds(
        world,
        &duration,
        &client,
        &kind,
        &name,
        AwaitedRows::Exactly(rows),
    )
    .await;
}

/// Waits for a number of rows that the processor's input may already have passed, as a number a
/// placeholder kept or a load that goes on reaches.
#[then(expr = "within {string} client {string} sees {word} {string} hold at least {string} rows")]
async fn holds_at_least(
    world: &mut ScenarioWorld,
    duration: String,
    client: String,
    kind: String,
    name: String,
    rows: String,
) {
    let rows = expand_placeholders(world, &rows)
        .parse()
        .assured("the scenario names a number of rows");
    until_processor_holds(
        world,
        &duration,
        &client,
        &kind,
        &name,
        AwaitedRows::AtLeast(rows),
    )
    .await;
}

/// Keeps how many rows a processor holds now, while its input may go on.
#[then(
    expr = "the rows client {string} sees {word} {string} hold are saved as placeholder {string}"
)]
async fn held_rows_are_saved(
    world: &mut ScenarioWorld,
    client: String,
    kind: String,
    name: String,
    placeholder: String,
) {
    let name = expand_placeholders(world, &name);
    let held = read_held_rows(world, &client, &kind, &name).await;
    let Some(count) = held.count else {
        panic!(
            "{kind} {name:?} answers with its rows: {}",
            held.outcome.message
        );
    };
    world.placeholders.insert(placeholder, count.to_string());
    record(world, held.outcome);
}

/// How long a processor that holds every payload of an ended load keeps being watched for one that
/// comes a second time.
const REPEAT_WATCH: Duration = Duration::from_secs(1);

/// Requires a processor that keeps every row it takes to hold each payload of the ended load once.
/// It holds fewer rows for a payload that was lost, and more for one that came twice.
#[then(
    expr = "within {string} client {string} sees {word} {string} hold one row for each payload \
            the HTTP load got admitted"
)]
async fn holds_every_load_payload_once(
    world: &mut ScenarioWorld,
    duration: String,
    client: String,
    kind: String,
    name: String,
) {
    let admitted = world.admitted_by_ended_http_load();
    until_processor_holds(
        world,
        &duration,
        &client,
        &kind,
        &name,
        AwaitedRows::Exactly(admitted),
    )
    .await;
    sleep(REPEAT_WATCH).await;
    let name = expand_placeholders(world, &name);
    let held = read_held_rows(world, &client, &kind, &name).await;
    assert_eq!(
        held.count,
        Some(admitted),
        "{kind} {name:?} holds every payload once: {}",
        held.outcome.message
    );
    record(world, held.outcome);
}

/// Reads the primary table of `kind` until it holds `rows` and `DESCRIBE` counts `branches`.
///
/// A branch part exists from the moment its partition creates the branch, so a branch no row has
/// reached yet counts in `DESCRIBE` while the table, which lists rows, has nothing of it.
#[then(
    expr = "within {string} client {string} sees {word} {string} hold {int} rows in {int} branches"
)]
async fn holds_in_branches(
    world: &mut ScenarioWorld,
    duration: String,
    client: String,
    kind: String,
    name: String,
    rows: u64,
    branches: u64,
) {
    let duration = parse_duration_text(&duration).assured("the scenario names a valid bound");
    let name = expand_placeholders(world, &name);
    let statement = format!(
        "SHOW {} {name} STATE {} FORMAT JSON;",
        statement_kind(&kind),
        primary_table(&kind)
    );
    let deadline = Instant::now() + duration;
    loop {
        nervix_primitives::task::consume_budget().await;
        let outcome = execute(world, &client, statement.clone()).await;
        let held = table_rows_count(&outcome);
        let described = match outcome.state.as_deref() {
            Some(state) if held == Some(rows) => {
                Some(describe_entity(world, &state.entity).await.branches)
            }
            _ => None,
        };
        if described == Some(branches) {
            record(world, outcome);
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{statement} never held {rows} rows in {branches} branches within the bound; last \
             rows {held:?}, branches {described:?}: {}",
            outcome.message
        );
        sleep(Duration::from_millis(100)).await;
    }
}

#[then(expr = "the last processor state counts {int} rows in {int} branches")]
async fn counts(world: &mut ScenarioWorld, rows: u64, branches: u64) {
    let state = last_state(world).clone();
    let StateInspectionResult::Table(table) = &state.result else {
        panic!("expected a flat state table: {state:?}");
    };
    let described = describe_entity(world, &state.entity).await;
    let is_correlator = processor_kind(&state) == nervix_models::ModelKind::Correlator;
    let distinct_branches = displayed_table_rows(table)
        .into_iter()
        .filter(|row| !row.branch.is_null())
        .map(|row| row.branch.to_string())
        .collect::<std::collections::BTreeSet<_>>()
        .len();
    let distinct_branches = u64::try_from(distinct_branches).assured("branch count fits u64");
    if table.rows == rows {
        if rows == 0 {
            assert_eq!(
                described.branches, branches,
                "empty table reports DESCRIBE branch count: {}",
                described.raw
            );
        } else {
            assert!(
                distinct_branches == branches || described.branches == branches,
                "expected {branches} branches (table has {distinct_branches}, DESCRIBE has {}): {}",
                described.branches,
                described.raw
            );
            assert!(
                described.bytes > 0,
                "retained state has positive byte charge: {}",
                described.raw
            );
        }
    } else if is_correlator && described.rows == rows && described.branches == branches {
        assert_eq!(described.bytes == 0, rows == 0, "{}", described.raw);
    } else {
        assert_eq!(table.rows, rows, "{state:?}");
        assert_eq!(distinct_branches, branches, "{}", described.raw);
    }
}

#[then(expr = "the last processor state section {string} rows match")]
async fn rows_match(world: &mut ScenarioWorld, name: String, #[step] step: &Step) {
    let state = read_last_entity_table(world, &name).await;
    let observed = section_rows(&state, &name);
    let expected = expected_rows(&expand_placeholders(world, docstring(step)));
    assert_eq!(rendered_rows(&observed), rendered_rows(&expected));
}

/// Each branch lists its rows in the order the table holds them, which for a reorderer is the order
/// they arrived in on each route, so the rows of one branch compare in order while branches compare
/// as a set.
#[then(
    expr = "the last processor state section {string} rows match in arrival order within each \
            branch"
)]
async fn rows_match_in_arrival_order(world: &mut ScenarioWorld, name: String, #[step] step: &Step) {
    let state = read_last_entity_table(world, &name).await;
    let observed = rows_by_branch(&section_rows(&state, &name));
    let expected = rows_by_branch(&expected_rows(&expand_placeholders(world, docstring(step))));
    assert_eq!(observed, expected);
}

/// The rows of each branch in their order, each rendered with its members ordered by name.
fn rows_by_branch(rows: &[Value]) -> BTreeMap<String, Vec<String>> {
    let mut branches = BTreeMap::<String, Vec<String>>::new();
    for row in rows {
        let branch = serde_json::to_string(&ordered_members(&row["branch"]))
            .assured("a branch key serializes");
        let rendered =
            serde_json::to_string(&ordered_members(row)).assured("a displayed row serializes");
        branches.entry(branch).or_default().push(rendered);
    }
    branches
}

/// The table's key columns, `ordering_key` or `correlation_key` by the key's `role`, are the named
/// fields of the key, in the key schema's order, each under its declared name, after every `state`
/// column.
#[then(expr = "the last processor state section {string} ends with the {word} key fields {string}")]
async fn ends_with_key_fields(
    world: &mut ScenarioWorld,
    name: String,
    role: String,
    expected: String,
) {
    let scope = key_column_scope(&role);
    let state = read_last_entity_table(world, &name).await;
    let StateInspectionResult::Table(table) = &state.result else {
        panic!("expected a flat state table: {state:?}");
    };
    assert!(table.valid_structure(), "{table:?}");
    let expected = expected.split(',').map(str::trim).collect::<Vec<_>>();
    let first_key = table.columns.len() - expected.len();
    let mut names = Vec::with_capacity(expected.len());
    for column in &table.columns[first_key..] {
        assert_eq!(column.scope, scope, "{column:?}");
        names.push(column.field.name.as_str());
    }
    assert_eq!(
        names, expected,
        "the key columns keep their declared names in key order"
    );
    assert!(
        table.columns[..first_key]
            .iter()
            .all(|column| key_scope_name(column.scope).is_none()),
        "the key's fields are the table's only key columns: {:?}",
        table.columns
    );
}

/// How many rows hold a typed null in one optional field of their key, `ordering` or
/// `correlation` by its role.
#[then(
    expr = "the last processor state section {string} has {int} null cells in {word} key field \
            {string}"
)]
async fn null_key_cells(
    world: &mut ScenarioWorld,
    name: String,
    expected: usize,
    role: String,
    field: String,
) {
    let scope = key_column_scope(&role);
    let state = read_last_entity_table(world, &name).await;
    let StateInspectionResult::Table(table) = &state.result else {
        panic!("expected a flat state table: {state:?}");
    };
    let index = table
        .columns
        .iter()
        .position(|column| column.scope == scope && column.field.name.as_str() == field)
        .unwrap_or_else(|| panic!("table {name:?} has no {role} key field {field:?}"));
    assert!(
        table.columns[index].field.optional,
        "only an optional key field holds a null"
    );
    let mut actual = 0;
    for frame in &table.frames {
        actual += frame
            .batch()
            .rows()
            .filter(|row| matches!(row.get(index), Some(CellView::Null)))
            .count();
    }
    assert_eq!(actual, expected);
}

#[then(
    expr = "within {string} client {string} sees {word} {string} section {string} rows matching"
)]
async fn rows_eventually_match(
    world: &mut ScenarioWorld,
    duration: String,
    client: String,
    kind: String,
    name: String,
    section: String,
    #[step] step: &Step,
) {
    let duration = parse_duration_text(&duration).assured("the scenario names a valid bound");
    let expected = rendered_rows(&expected_rows(&expand_placeholders(world, docstring(step))));
    let statement = format!(
        "SHOW {} {} STATE {section} FORMAT JSON;",
        statement_kind(&kind),
        expand_placeholders(world, &name)
    );
    let deadline = Instant::now() + duration;
    loop {
        nervix_primitives::task::consume_budget().await;
        let outcome = execute(world, &client, statement.clone()).await;
        let matched = outcome.state.as_deref().is_some_and(|state| {
            matches!(&state.result, StateInspectionResult::Table(_))
                && rendered_rows(&section_rows(state, &section)) == expected
        });
        if matched {
            record(world, outcome);
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{kind} {name:?} table {section:?} never matched {expected:?} within the bound; last: \
             {}",
            outcome.message
        );
        sleep(Duration::from_millis(100)).await;
    }
}

#[then(expr = "the last processor state has no {string} rows")]
async fn no_rows(world: &mut ScenarioWorld, name: String) {
    let state = read_last_entity_table(world, &name).await;
    let observed = section_rows(&state, &name);
    assert!(observed.is_empty(), "{observed:?}");
}

#[then(
    expr = "every {string} row of the last processor state times out {string} after it was \
            received"
)]
async fn timeouts(world: &mut ScenarioWorld, name: String, duration: String) {
    let duration = i64::try_from(
        parse_duration_text(&duration)
            .assured("the scenario names a valid duration")
            .as_nanos(),
    )
    .assured("a scenario duration fits nanoseconds");
    let state = read_last_entity_table(world, &name).await;
    let received = section_times(&state, &name, "received_at");
    let timeouts = section_times(&state, &name, "timeout_at");
    assert!(!received.is_empty(), "the table holds rows");
    assert_eq!(received.len(), timeouts.len());
    for ((_, received), (_, timeout)) in received.iter().zip(&timeouts) {
        assert_eq!(*timeout - *received, duration);
    }
}

#[then(
    expr = "the last processor state releases every {string} row {string} after the earliest held \
            row of its branch was received"
)]
async fn releases(world: &mut ScenarioWorld, name: String, duration: String) {
    let duration = i64::try_from(
        parse_duration_text(&duration)
            .assured("the scenario names a valid duration")
            .as_nanos(),
    )
    .assured("a scenario duration fits nanoseconds");
    let state = read_last_entity_table(world, &name).await;
    let received = section_times(&state, &name, "received_at");
    let releases = section_times(&state, &name, "release_at");
    assert!(!received.is_empty(), "the table holds rows");
    let mut earliest = BTreeMap::<String, i64>::new();
    for (branch, time) in &received {
        let entry = earliest.entry(branch.clone()).or_insert(*time);
        *entry = (*entry).min(*time);
    }
    for (branch, release) in &releases {
        let first = earliest
            .get(branch)
            .assured("every released row has a received time in its branch");
        assert_eq!(*release - *first, duration, "branch {branch}");
    }
}

#[then(
    expr = "the last processor state never carries the bytes of {string}, {string}, {string} or \
            {string}"
)]
fn redacted(world: &mut ScenarioWorld, first: String, second: String, third: String, last: String) {
    never_carries(world, &[&first, &second, &third, &last]);
}

#[then(expr = "the last processor state never carries the bytes of {string}")]
fn redacted_one(world: &mut ScenarioWorld, secret: String) {
    never_carries(world, &[&secret]);
}

/// Every sensitive cell of the last table is redacted, and no frame holds the bytes of a secret.
fn never_carries(world: &ScenarioWorld, secrets: &[&String]) {
    let StateInspectionResult::Table(table) = &last_state(world).result else {
        panic!("expected a flat state table");
    };
    let mut frames = 0;
    for frame in &table.frames {
        frames += 1;
        for row in frame.batch().rows() {
            for (index, column) in table.columns.iter().enumerate() {
                if column.field.sensitive {
                    assert_eq!(row.get(index), Some(CellView::Redacted));
                }
            }
        }
        for secret in secrets {
            assert!(
                !frame
                    .bytes()
                    .windows(secret.len())
                    .any(|bytes| bytes == secret.as_bytes()),
                "sensitive bytes never cross the wire"
            );
        }
    }
    assert!(frames > 0, "the inspection returned rows to check");
}

/// Reads the state one row per page. Only the page that ends the read may find no row left: a page
/// that leaves partitions unread carries a continuation whether or not they hold a row.
#[then(
    expr = "client {string} reads {word} {string} state one row per page with unchanged complete \
            counts"
)]
async fn pages(world: &mut ScenarioWorld, client: String, kind: String, name: String) {
    let name = expand_placeholders(world, &name);
    let statement_kind = statement_kind(&kind);
    let table_name = primary_table(&kind);
    let full = execute(
        world,
        &client,
        format!("SHOW {statement_kind} {name} STATE {table_name} FORMAT JSON;"),
    )
    .await;
    assert!(full.succeeded(), "{}", full.message);
    let full_state = full
        .state
        .as_deref()
        .assured("the read returned typed state");
    let StateInspectionResult::Table(full_table) = &full_state.result else {
        panic!("expected a table: {full_state:?}");
    };
    assert!(
        full_table.continuation.is_none(),
        "the default page holds every row"
    );
    let expected = sorted(complete_rows(full_state));
    assert_eq!(
        u64::try_from(expected.len()).assured("bounded rows"),
        full_table.rows
    );
    let mut observed = Vec::new();
    let mut after = None::<String>;
    loop {
        nervix_primitives::task::consume_budget().await;
        let statement = match &after {
            Some(token) => format!(
                "SHOW {statement_kind} {name} STATE {table_name} LIMIT 1 AFTER '{}' FORMAT JSON;",
                token.replace('\'', "''")
            ),
            None => format!("SHOW {statement_kind} {name} STATE {table_name} LIMIT 1 FORMAT JSON;"),
        };
        let outcome = execute(world, &client, statement).await;
        assert!(outcome.succeeded(), "{}", outcome.message);
        let state = outcome
            .state
            .as_deref()
            .assured("the read returned typed state");
        let StateInspectionResult::Table(table) = &state.result else {
            panic!("expected a table: {state:?}");
        };
        let rows = complete_rows(state);
        assert!(
            rows.len() == 1 || (rows.is_empty() && table.continuation.is_none()),
            "every page that goes on returns exactly one row, got {rows:?}"
        );
        observed.extend(rows);
        assert!(
            observed.len() <= expected.len(),
            "paging never returns more rows than the read holds"
        );
        match &table.continuation {
            Some(token) => after = Some(token.clone()),
            None => break,
        }
    }
    assert_eq!(sorted(observed), expected);
}

/// What reading a processor's state to its end at the node's default row bound returned.
struct DefaultLimitRead {
    /// Every returned retained row, in the order of the read.
    rows: Vec<String>,
    /// The complete row count reported by DESCRIBE.
    total: u64,
}

impl DefaultLimitRead {
    /// Requires the read to have returned every row the processor holds, each once.
    fn assert_every_row_once(&self, client: &str) {
        let mut distinct = sorted(self.rows.clone());
        distinct.dedup();
        assert_eq!(
            distinct.len(),
            self.rows.len(),
            "no row was returned twice to client {client:?}"
        );
        assert_eq!(
            u64::try_from(self.rows.len()).assured("bounded rows"),
            self.total,
            "the read returned every row to client {client:?}"
        );
    }
}

/// The rows one reply takes when a node starts without a bound of its own.
fn default_row_bound() -> usize {
    nervix_models::StateInspectionSettings::default()
        .max_rows
        .value()
        .get()
}

/// Reads a processor's state to its end at the node's default row bound. Every reply that goes on
/// must carry at least one row. The reply that ends the read may find no row left.
async fn read_at_default_limit(
    world: &ScenarioWorld,
    client: &str,
    kind: &str,
    name: &str,
    limit: usize,
) -> DefaultLimitRead {
    let stmt_kind = statement_kind(kind);
    let table_name = primary_table(kind);
    let mut rows = Vec::new();
    let mut after = None::<String>;
    let entity = loop {
        nervix_primitives::task::consume_budget().await;
        // A continuation resumes only behind an explicit LIMIT, here the node's default bound.
        let statement = match &after {
            Some(token) => format!(
                "SHOW {stmt_kind} {name} STATE {table_name} LIMIT {limit} AFTER '{}' FORMAT JSON;",
                token.replace('\'', "''")
            ),
            None => format!("SHOW {stmt_kind} {name} STATE {table_name} FORMAT JSON;"),
        };
        let outcome = execute(world, client, statement).await;
        assert!(
            outcome.succeeded(),
            "every reply of the read answers client {client:?}: {}",
            outcome.message
        );
        let state = outcome
            .state
            .as_deref()
            .assured("the read returned typed state");
        let StateInspectionResult::Table(table) = &state.result else {
            panic!("expected a table: {state:?}");
        };
        let returned = complete_rows(state);
        assert!(
            !returned.is_empty() || table.continuation.is_none(),
            "every reply that goes on returns at least one row"
        );
        rows.extend(returned);
        match &table.continuation {
            Some(token) => after = Some(token.clone()),
            None => break state.entity.clone(),
        }
    };
    let described = describe_entity(world, &entity).await;
    let total = if kind == "inferencer" {
        described.branches
    } else {
        described.rows
    };
    DefaultLimitRead { rows, total }
}

/// The client that reads from `node` for a step every node takes, connected on first use and named
/// after the node.
pub(crate) async fn node_reader(world: &mut ScenarioWorld, node: &str) -> String {
    let client = format!("{node}-reader");
    if !world.transaction_clients.contains_key(&client) {
        crate::connect_named_client_to_node(
            world,
            client.clone(),
            node.to_string(),
            Vec::new(),
            false,
        )
        .await;
    }
    client
}

/// Waits until a client of each cluster node in turn sees the processor hold `rows` rows. Every
/// node asks the unit's owner, so on more than one node some reads cross the interconnect whatever
/// the placement.
#[then(expr = "within {string} a client of every node sees {word} {string} hold {int} rows")]
async fn every_node_holds(
    world: &mut ScenarioWorld,
    duration: String,
    kind: String,
    name: String,
    rows: u64,
) {
    for node in world.cluster().node_ids() {
        let client = node_reader(world, &node).await;
        holds(
            world,
            duration.clone(),
            client,
            kind.clone(),
            name.clone(),
            rows,
        )
        .await;
    }
}

/// Reads a processor's state from a client of each cluster node at the node's default row bound,
/// and requires each read to return every row once although its owner answered it in several pages.
/// A page carries the rows that fit its bounds. The read goes on with the next page, whether the
/// owner presents the rows locally or sends them to another node.
#[then(
    expr = "a client of every node reads {word} {string} state at the default limit of {int} rows \
            with every row once from more than one page of its owner"
)]
async fn every_node_reads_in_owner_pages(
    world: &mut ScenarioWorld,
    kind: String,
    name: String,
    limit: usize,
) {
    let name = expand_placeholders(world, &name);
    let entity = named_state_entity(world, &kind, &name);
    let entity = entity
        .domain_node()
        .assured("a processor inspection names a domain node")
        .clone();
    for node in world.cluster().node_ids() {
        let client = node_reader(world, &node).await;
        world.fault_injection.count_examined_state(entity.clone());
        let read = read_at_default_limit(world, &client, &kind, &name, limit).await;
        let examined = world.fault_injection.examined_state(&entity);
        assert!(
            examined.pages > 1,
            "one page of the owner held every row for client {client:?}"
        );
        read.assert_every_row_once(&client);
    }
}

/// Reads a processor's state to its end from a client of each cluster node at the node's default row
/// bound, and requires each node's read to return every row once.
#[then(
    expr = "a client of every node reads {word} {string} state at the default limit with every \
            row once"
)]
async fn every_node_reads_every_row(world: &mut ScenarioWorld, kind: String, name: String) {
    let name = expand_placeholders(world, &name);
    for node in world.cluster().node_ids() {
        let client = node_reader(world, &node).await;
        let read = read_at_default_limit(world, &client, &kind, &name, default_row_bound()).await;
        read.assert_every_row_once(&client);
    }
}

/// Reads on the unit's owner so the page uses bulk memory for its columns and run records.
#[then(expr = "the owner reads {word} {string} state in one page with every row once")]
async fn owner_reads_in_one_page(world: &mut ScenarioWorld, kind: String, name: String) {
    let entity = last_state(world).entity.clone();
    let read_entity = entity
        .domain_node()
        .assured("a processor inspection names a domain node")
        .clone();
    let owner = describe_entity(world, &entity)
        .await
        .single_or_first_owner()
        .as_str()
        .to_owned();
    let name = expand_placeholders(world, &name);
    let client = node_reader(world, &owner).await;
    world
        .fault_injection
        .count_examined_state(read_entity.clone());
    let read = read_at_default_limit(world, &client, &kind, &name, default_row_bound()).await;
    let examined = world.fault_injection.examined_state(&read_entity);
    assert_eq!(examined.pages, 1, "the complete page fits on its owner");
    read.assert_every_row_once(&client);
}

/// Connects inspection client `name` to a node other than the owner of the unit the last read
/// inspected, so its next read crosses the interconnect, or to the first node when only the owner
/// runs.
#[when(
    expr = "inspection client {string} connects away from the last read processor's owner when \
            possible"
)]
async fn away_from_processor_owner(world: &mut ScenarioWorld, name: String) {
    crate::materialized_state_inspection::nonowner(world, name).await;
}

/// Holds every byte of bulk memory but `room` on the node that owns the one unit of the processor
/// the last read inspected, so that node's pages end where its memory runs out while every node
/// that reads them keeps the room it takes to receive them.
#[when(
    expr = "commands memory on the owner of the last read processor keeps only {string} bytes free"
)]
async fn owner_keeps_only_bytes_free(world: &mut ScenarioWorld, room: String) {
    let room = expand_placeholders(world, &room)
        .parse::<u64>()
        .assured("the scenario names the free bulk memory in bytes");
    let entity = last_state(world).entity.clone();
    let owner = describe_entity(world, &entity)
        .await
        .single_or_first_owner();
    world.fault_injection.hold_memory_leaving_room_on(
        &owner,
        nervix_execution::MemoryClass::Commands,
        room,
    );
}

#[when(expr = "client {string} saves a one row page of {word} {string} state")]
async fn save_page(world: &mut ScenarioWorld, client: String, kind: String, name: String) {
    let statement = format!(
        "SHOW {} {} STATE {} LIMIT 1 FORMAT JSON;",
        statement_kind(&kind),
        expand_placeholders(world, &name),
        primary_table(&kind)
    );
    let outcome = execute(world, &client, statement).await;
    assert!(outcome.succeeded(), "{}", outcome.message);
    let state = outcome
        .state
        .as_deref()
        .assured("the read returned typed state");
    let StateInspectionResult::Table(table) = &state.result else {
        panic!("expected a table: {state:?}");
    };
    world.processor_state_observations.continuation = Some(
        table
            .continuation
            .clone()
            .assured("a one-row table page of several rows continues"),
    );
    record(world, outcome);
}

#[when(expr = "client {string} resumes the saved {word} {string} state page")]
async fn resume(world: &mut ScenarioWorld, client: String, kind: String, name: String) {
    read_behind_saved_page(world, &client, &kind, &name, 1).await;
}

#[when(expr = "client {string} reads everything behind the saved {word} {string} state page")]
async fn read_the_rest(world: &mut ScenarioWorld, client: String, kind: String, name: String) {
    // A continuation resumes only behind an explicit LIMIT, here the node's default bound.
    read_behind_saved_page(world, &client, &kind, &name, default_row_bound()).await;
}

/// Reads at most `limit` rows behind the saved page.
async fn read_behind_saved_page(
    world: &mut ScenarioWorld,
    client: &str,
    kind: &str,
    name: &str,
    limit: usize,
) {
    let token = world
        .processor_state_observations
        .continuation
        .clone()
        .assured("a page was saved before it is resumed");
    let statement = format!(
        "SHOW {} {} STATE {} LIMIT {limit} AFTER '{}' FORMAT JSON;",
        statement_kind(kind),
        expand_placeholders(world, name),
        primary_table(kind),
        token.replace('\'', "''")
    );
    let outcome = execute(world, client, statement).await;
    record(world, outcome);
}

#[when(
    expr = "client {string} inspects reorderer {string} after each of these payloads posted to \
            node {string} with host {string} path {string}"
)]
async fn steady_input(
    world: &mut ScenarioWorld,
    client: String,
    name: String,
    node: String,
    host: String,
    path: String,
    #[step] step: &Step,
) {
    let statement = format!(
        "SHOW REORDERER {} STATE pending FORMAT JSON;",
        expand_placeholders(world, &name)
    );
    let node = expand_placeholders(world, &node);
    let host = expand_placeholders(world, &host);
    let path = expand_placeholders(world, &path);
    let payloads = expand_placeholders(world, docstring(step));
    for payload in payloads
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
    {
        nervix_primitives::task::consume_budget().await;
        world
            .cluster()
            .publish_http(&node, &host, &path, payload)
            .await
            .assured("the scenario node accepts its HTTP intake");
        let outcome = execute(world, &client, statement.clone()).await;
        assert!(
            table_rows_count(&outcome).is_some(),
            "an inspection during steady input reads a table: {}",
            outcome.message
        );
        record(world, outcome);
    }
}
