//! Public typed materialized-state observations across scenario nodes.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** Exact row, branch, redaction and watermark comparisons through the native client.
//! - **Depends on.** The scenario world, verified inspection envelopes and Row presentation.
//! - **Must not know.** Runtime state stores, snapshot encoding or materialized read internals.

use std::collections::{BTreeMap, BTreeSet};

use base64::Engine as _;
use cucumber::{gherkin::Step, then, when};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_core::Client;
use nervix_client_wire::{CellView, StateInspection, StateInspectionResult, StateTableColumnScope};
use nervix_models::{
    ClusterNodeName, DomainName, DomainNodeRef, ModelKind, ModelName, ParseAsType,
    ResidentStateMemory, StateInspectionEntity, parse_duration_text,
};
use nervix_primitives::time::{Instant, sleep};
use serde_json::Value;

use crate::{
    ScenarioWorld, client_connect_options, client_domain, docstring, expand_placeholders,
    state_reads_in_key_order::reply,
};

mod continuation_secret;
mod sealed_continuations;

/// A cell of a state-table column as JSON. A decimal cell is read under the digits of `ty`, its
/// column's type, at any list depth, and written as its canonical text.
pub(crate) fn table_cell_json(cell: CellView<'_>, ty: &ParseAsType) -> Value {
    match cell {
        CellView::Null => Value::Null,
        CellView::Redacted => Value::String("<masked>".to_owned()),
        CellView::U8(value) => Value::Number(value.into()),
        CellView::I8(value) => Value::Number(value.into()),
        CellView::U16(value) => Value::Number(value.into()),
        CellView::I16(value) => Value::Number(value.into()),
        CellView::U32(value) => Value::Number(value.into()),
        CellView::I32(value) => Value::Number(value.into()),
        CellView::U64(value) => Value::Number(value.into()),
        CellView::I64(value) => Value::Number(value.into()),
        CellView::F32(value) => {
            let widened = f64::from(value);
            match serde_json::Number::from_f64(widened) {
                Some(number) => Value::Number(number),
                None => Value::String(widened.to_string()),
            }
        }
        CellView::F64(value) => match serde_json::Number::from_f64(value) {
            Some(number) => Value::Number(number),
            None => Value::String(value.to_string()),
        },
        CellView::Bool(value) => Value::Bool(value),
        CellView::String(value) => Value::String(value.to_owned()),
        CellView::Bytes(value) => {
            Value::String(base64::engine::general_purpose::STANDARD.encode(value))
        }
        CellView::Datetime(value) => Value::String(value.as_datetime().to_rfc3339()),
        CellView::Duration(value) => Value::String(value.to_string()),
        CellView::Decimal(cell) => {
            let decimal = ty
                .innermost_decimal()
                .assured("the client held the frame to its table's columns, a decimal to DECIMAL");
            let value = cell
                .value(decimal)
                .assured("the client held every decimal of the frame to its column's digits");
            Value::String(value.to_string())
        }
        CellView::List(items) => {
            Value::Array(items.iter().map(|item| table_cell_json(item, ty)).collect())
        }
    }
}

pub(crate) struct DescribedCounts {
    pub(crate) branches: u64,
    pub(crate) rows: u64,
    pub(crate) bytes: u64,
    pub(crate) resident_memory: Option<ResidentStateMemory>,
    pub(crate) single_owner: Option<ClusterNodeName>,
    pub(crate) partition_owners: BTreeMap<u32, ClusterNodeName>,
    pub(crate) raw: String,
}

impl DescribedCounts {
    pub(crate) fn parse(output: &str) -> Self {
        let mut described = Self {
            branches: 0,
            rows: 0,
            bytes: 0,
            resident_memory: None,
            single_owner: None,
            partition_owners: BTreeMap::new(),
            raw: output.to_owned(),
        };
        for raw_line in output.lines() {
            let line = raw_line.trim();
            if let Some(rest) = line.strip_prefix("partition ")
                && let Some((part, tail)) = rest.split_once(' ')
            {
                let partition = part.trim_end_matches(':').parse::<u32>().ok();
                if let Some(owner_rest) = tail.strip_prefix("owner=") {
                    let owner = owner_rest.split_whitespace().next().unwrap_or("-");
                    if let Some(partition) = partition
                        && owner != "-"
                        && let Ok(name) = owner.parse::<ClusterNodeName>()
                    {
                        described.partition_owners.insert(partition, name);
                    }
                    continue;
                }
                if let Some(owner) = tail.strip_prefix("owner: ") {
                    let owner = owner.trim();
                    if let Some(partition) = partition
                        && owner != "-"
                        && let Ok(name) = owner.parse::<ClusterNodeName>()
                    {
                        described.partition_owners.insert(partition, name);
                    }
                    continue;
                }
                described.accumulate_metric(tail);
                continue;
            }
            if let Some(owner) = line.strip_prefix("owner: ") {
                let owner = owner.trim();
                if owner != "-"
                    && let Ok(name) = owner.parse::<ClusterNodeName>()
                {
                    described.single_owner = Some(name);
                }
                continue;
            }
            described.accumulate_metric(line);
        }
        described
    }

    fn accumulate_metric(&mut self, line: &str) {
        if let Some(value) = line
            .strip_prefix("branches: ")
            .and_then(|s| s.trim().parse::<u64>().ok())
        {
            self.branches += value;
        } else if let Some(value) = line
            .strip_prefix("rows: ")
            .or_else(|| line.strip_prefix("keys: "))
            .and_then(|s| s.trim().parse::<u64>().ok())
        {
            self.rows += value;
        } else if let Some(value) = line
            .strip_prefix("state bytes: ")
            .and_then(|s| s.trim().parse::<u64>().ok())
        {
            self.bytes += value;
        } else if let Some(value) = line
            .strip_prefix("private state bytes: ")
            .and_then(|s| s.trim().parse::<u64>().ok())
        {
            self.resident_memory
                .get_or_insert_with(ResidentStateMemory::default)
                .private_bytes += value;
        } else if let Some(value) = line
            .strip_prefix("shared memory held by node: ")
            .and_then(|s| s.trim().parse::<u64>().ok())
        {
            self.resident_memory
                .get_or_insert_with(ResidentStateMemory::default)
                .shared_input_bytes += value;
        }
    }

    pub(crate) fn single_or_first_owner(&self) -> ClusterNodeName {
        self.single_owner
            .clone()
            .or_else(|| self.partition_owners.values().next().cloned())
            .unwrap_or_else(|| panic!("DESCRIBE reported no live owner:\n{}", self.raw))
    }
}

pub(crate) fn named_state_entity(
    world: &ScenarioWorld,
    kind: &str,
    name: &str,
) -> StateInspectionEntity {
    let kind = match kind {
        "relay" => ModelKind::Relay,
        "inferencer" => ModelKind::Inferencer,
        "reorderer" => ModelKind::Reorderer,
        "window" => ModelKind::WindowProcessor,
        _ => panic!("unknown state fixture kind {kind:?}"),
    };
    let domain =
        DomainName::try_from(world.domain.as_str()).assured("the scenario has an active domain");
    let name = ModelName::try_from(name).assured("the scenario names a graph node");
    DomainNodeRef::node_in(domain, kind, name).into()
}

/// A paged read cannot report the number of rows it has yet to return. Check readiness through
/// DESCRIBE so that the scenario can deliberately request pages smaller than the resident state.
#[then(expr = "within {string} DESCRIBE {word} {string} reports {int} state rows")]
async fn described_state_reaches(
    world: &mut ScenarioWorld,
    duration: String,
    kind: String,
    name: String,
    expected: u64,
) {
    let bound = parse_duration_text(&duration).assured("the scenario names a valid bound");
    let entity = named_state_entity(world, &kind, &expand_placeholders(world, &name));
    let deadline = Instant::now() + bound;
    loop {
        nervix_primitives::task::consume_budget().await;
        let counts = describe_entity(world, &entity).await;
        let rows = if kind == "inferencer" {
            counts.branches
        } else {
            counts.rows
        };
        if rows == expected {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "DESCRIBE {kind} {name:?} reported {rows} rows, expected {expected}: {}",
            counts.raw
        );
        sleep(std::time::Duration::from_millis(100)).await;
    }
}

pub(crate) async fn describe_entity(
    world: &ScenarioWorld,
    entity: &StateInspectionEntity,
) -> DescribedCounts {
    let domain_node = entity
        .domain_node()
        .assured("state table inspection names a domain node");
    let statement = format!(
        "DESCRIBE {} {};",
        domain_node.node.kind.keyword_phrase(),
        domain_node.node.identifier
    );
    let mut last_error = None;
    if let Some(cluster) = &world.cluster {
        for node in cluster.node_ids() {
            let Ok(uri) = cluster.grpc_uri(&node) else {
                continue;
            };
            let Ok(options) = client_connect_options(&uri) else {
                continue;
            };
            match Client::connect_with_options(&uri, client_domain(&world.domain), options).await {
                Ok(client) => match client.execute(statement.clone()).await {
                    Ok(outcome) if outcome.succeeded() => {
                        return DescribedCounts::parse(&outcome.message);
                    }
                    Ok(outcome) => last_error = Some(outcome.message),
                    Err(error) => last_error = Some(error.to_string()),
                },
                Err(error) => last_error = Some(error.to_string()),
            }
        }
    } else {
        for client in world.transaction_clients.values() {
            match client.execute(statement.clone()).await {
                Ok(outcome) if outcome.succeeded() => {
                    return DescribedCounts::parse(&outcome.message);
                }
                Ok(outcome) => last_error = Some(outcome.message),
                Err(error) => last_error = Some(error.to_string()),
            }
        }
    }
    panic!("DESCRIBE {statement} failed across cluster nodes: {last_error:?}");
}

fn observed_rows(state: &StateInspection) -> Vec<Value> {
    let StateInspectionResult::Table(table) = &state.result else {
        panic!("expected a flat state table: {state:?}");
    };
    assert!(
        table.valid_structure(),
        "state table structure is valid: {table:?}"
    );
    assert_eq!(table.table.as_str(), "record");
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
    assert!(
        state_indices.len() >= 2,
        "materialized relay record table appends low and high watermark columns"
    );
    let low_index = state_indices[state_indices.len() - 2].0;
    let high_index = state_indices[state_indices.len() - 1].0;
    assert_eq!(table.columns[low_index].field.ty, ParseAsType::Datetime);
    assert_eq!(table.columns[high_index].field.ty, ParseAsType::Datetime);
    let payload_indices = &state_indices[..state_indices.len() - 2];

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
            for &(index, name) in payload_indices {
                if let Some(cell) = row.get(index)
                    && !matches!(cell, CellView::Null)
                {
                    fields.insert(
                        name.to_owned(),
                        table_cell_json(cell, &table.columns[index].field.ty),
                    );
                }
            }
            let low = table_cell_json(
                row.get(low_index).assured("low watermark cell"),
                &ParseAsType::Datetime,
            );
            let high = table_cell_json(
                row.get(high_index).assured("high watermark cell"),
                &ParseAsType::Datetime,
            );
            rows.push(serde_json::json!({
                "partition": partition,
                "branch": branch,
                "fields": fields,
                "watermarks": [low, high],
            }));
        }
    }
    rows
}

fn expected_rows(text: &str) -> Vec<Value> {
    text.lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| {
            serde_json::from_str(line.trim()).assured("one expected branch/fields object per line")
        })
        .collect()
}

fn row_matches(row: &Value, expected: &Value) -> bool {
    if row["branch"] != expected["branch"] {
        return false;
    }
    let fields = row["fields"].as_object().assured("observed fields");
    let Some(expected_fields) = expected.get("fields") else {
        // A branch-only observation waits for presence without prescribing its dynamic fields.
        return true;
    };
    let exact = expected_fields.as_object().assured("expected fields");
    let prefixes = expected.get("field_prefixes").and_then(Value::as_object);
    fields.len() == exact.len() + prefixes.map_or(0, |prefixes| prefixes.len())
        && exact
            .iter()
            .all(|(name, value)| fields.get(name) == Some(value))
        && prefixes
            .into_iter()
            .flat_map(|prefixes| prefixes.iter())
            .all(|(name, prefix)| {
                fields
                    .get(name)
                    .and_then(Value::as_str)
                    .zip(prefix.as_str())
                    .is_some_and(|(actual, prefix)| actual.starts_with(prefix))
            })
}

async fn client(world: &ScenarioWorld, node: &str) -> Client {
    let uri = world
        .cluster()
        .grpc_uri(node)
        .assured("the scenario names a live node");
    Client::connect_with_options(
        &uri,
        client_domain(&world.domain),
        client_connect_options(&uri).assured("fixture TLS options"),
    )
    .await
    .assured("the fixture native client connects")
}

#[then(
    expr = "within {string} node {string} eventually reports materialized state for relay \
            {string} containing"
)]
async fn node_reports_materialized_state(
    world: &mut ScenarioWorld,
    duration: String,
    node: String,
    relay: String,
    #[step] step: &Step,
) {
    let duration = parse_duration_text(&duration).assured("feature duration");
    let node = expand_placeholders(world, &node);
    let relay = expand_placeholders(world, &relay);
    let expected = expand_placeholders(world, docstring(step));
    let structured = expected
        .trim()
        .starts_with('{')
        .then(|| expected_rows(&expected));
    let client = client(world, &node).await;
    let deadline = Instant::now()
        .checked_add(duration)
        .assured("the feature's bounded wait fits");
    loop {
        nervix_primitives::task::consume_budget().await;
        let outcome = client
            .execute(format!(
                "SHOW RELAY {relay} MATERIALIZED STATE record FORMAT TEXT;"
            ))
            .await
            .assured("the public inspection completes");
        let matched = if outcome.succeeded() {
            match &structured {
                Some(expected) => {
                    let rows = observed_rows(
                        outcome
                            .state
                            .as_deref()
                            .assured("a typed state envelope accompanies TEXT"),
                    );
                    expected
                        .iter()
                        .all(|expected| rows.iter().any(|row| row_matches(row, expected)))
                }
                None => outcome.message.contains(expected.trim()),
            }
        } else {
            false
        };
        world.last_command_output = Some(outcome.message.clone());
        world.last_client_outcome = Some(outcome);
        if matched {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "node {node} did not report {expected}: {:?}",
            world.last_command_output
        );
        sleep(std::time::Duration::from_millis(100)).await;
    }
}

#[then(
    expr = "within {string} every node reports the same materialized records for relay {string} \
            with these rows"
)]
async fn every_node_reports_the_same_materialized_records(
    world: &mut ScenarioWorld,
    duration: String,
    relay: String,
    #[step] step: &Step,
) {
    let duration = parse_duration_text(&duration).assured("feature duration");
    let relay = expand_placeholders(world, &relay);
    let expected = expected_rows(&expand_placeholders(world, docstring(step)));
    assert!(!expected.is_empty(), "at least one expected row");
    let mut first = None;
    for node in world.cluster().node_ids() {
        let client = client(world, &node).await;
        let deadline = Instant::now()
            .checked_add(duration)
            .assured("bounded fixture wait");
        loop {
            nervix_primitives::task::consume_budget().await;
            let outcome = client
                .execute(format!(
                    "SHOW RELAY {relay} MATERIALIZED STATE record FORMAT TEXT;"
                ))
                .await
                .assured("the public inspection completes");
            if outcome.succeeded() {
                let rows = observed_rows(
                    outcome
                        .state
                        .as_deref()
                        .assured("TEXT carries a typed envelope"),
                );
                if rows.len() == expected.len()
                    && expected
                        .iter()
                        .all(|expected| rows.iter().any(|row| row_matches(row, expected)))
                {
                    let rows = rows
                        .iter()
                        .map(|row| serde_json::to_string(row).assured("bounded JSON observation"))
                        .collect::<BTreeSet<_>>();
                    assert_eq!(
                        rows.len(),
                        expected.len(),
                        "no duplicated materialized rows"
                    );
                    if let Some(first) = &first {
                        assert_eq!(
                            &rows, first,
                            "node {node} reports identical fields, redaction and watermarks"
                        );
                    } else {
                        first = Some(rows);
                    }
                    world.last_command_output = Some(outcome.message.clone());
                    world.last_client_outcome = Some(outcome);
                    break;
                }
            }
            world.last_command_output = Some(outcome.message.clone());
            world.last_client_outcome = Some(outcome);
            assert!(
                Instant::now() < deadline,
                "node {node} did not report the exact expected rows: {:?}",
                world.last_command_output
            );
            sleep(std::time::Duration::from_millis(100)).await;
        }
    }
}

#[derive(Debug, Default)]
pub(crate) struct Observations {
    cursor: Option<SavedContinuation>,
    /// The read the last resume went on with, for a step that follows it to its end.
    resumed: Option<ResumedRead>,
    /// Each continuation secret the cluster applied, by its generation, which no output, metric
    /// or archive may show.
    continuation_secrets: BTreeMap<u64, [u8; nervix_consensus::CONTINUATION_SECRET_LEN]>,
    full_rows: Vec<String>,
    rows: BTreeSet<String>,
    expected_complete_rows: Option<u64>,
    reader_node: Option<String>,
    remote_baseline: Option<f64>,
}

#[derive(Debug)]
struct SavedContinuation {
    token: String,
    first_page_rows: BTreeSet<String>,
}

/// A relay read a client goes on with.
#[derive(Debug, Clone)]
struct ResumedRead {
    client: String,
    relay: String,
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

#[then("the last typed state inspection is empty")]
fn empty(world: &mut ScenarioWorld) {
    let StateInspectionResult::Table(table) = &last_state(world).result else {
        panic!("empty inspection is a flat table");
    };
    assert_eq!(table.rows, 0);
    assert!(table.frames.is_empty());
    assert!(table.continuation.is_none());
}

#[then(expr = "the last typed inspection has {int} returned rows and {int} complete rows")]
async fn counts(world: &mut ScenarioWorld, returned: usize, complete: u64) {
    let state = last_state(world).clone();
    let StateInspectionResult::Table(table) = &state.result else {
        panic!("expected table: {state:?}");
    };
    let rows = observed_rows(&state);
    assert_eq!(rows.len(), returned);
    assert_eq!(
        table.rows,
        u64::try_from(returned).assured("bounded returned rows")
    );
    assert_eq!(
        serde_json::from_str::<Value>(&state.to_json()).assured("typed JSON")["rows"],
        returned
    );
    world.inspection_observations.expected_complete_rows = Some(complete);
    let described = describe_entity(world, &state.entity).await;
    assert!(
        described.rows >= complete,
        "DESCRIBE reports at least the complete selected rows: described={}, expected={complete}",
        described.rows
    );
    if table.continuation.is_some() {
        assert_eq!(
            described.rows, complete,
            "an unfiltered paged read's complete count matches DESCRIBE"
        );
    }
}

#[then("the last typed inspection rows match")]
fn rows_match(world: &mut ScenarioWorld, #[step] step: &Step) {
    let rows = observed_rows(last_state(world));
    let expected = expected_rows(&expand_placeholders(world, docstring(step)));
    assert_eq!(rows.len(), expected.len());
    assert!(
        expected
            .iter()
            .all(|expected| rows.iter().any(|row| row_matches(row, expected))),
        "{rows:?}"
    );
}

#[then(expr = "client {string} describes relay {string} with the last inspection's exact counts")]
async fn describe_counts(world: &mut ScenarioWorld, client: String, relay: String) {
    let StateInspectionResult::Table(table) = &last_state(world).result else {
        panic!("expected a materialized state table");
    };
    let expected_rows = world
        .inspection_observations
        .expected_complete_rows
        .unwrap_or(table.rows);
    let parametrized = table
        .columns
        .iter()
        .any(|column| column.scope == StateTableColumnScope::Branch);
    let statement = format!("DESCRIBE RELAY {};", expand_placeholders(world, &relay));
    let outcome = world
        .transaction_clients
        .get(&client)
        .assured("the inspection client is connected")
        .execute(statement)
        .await
        .assured("the public describe completes");
    assert!(outcome.state.is_none(), "DESCRIBE returned a state page");
    let described = DescribedCounts::parse(&outcome.message);
    assert_eq!(
        described.rows, expected_rows,
        "relay describe output:\n{}",
        outcome.message
    );
    assert_eq!(
        described.branches,
        if parametrized { expected_rows } else { 0 },
        "relay describe output:\n{}",
        outcome.message
    );
    assert_eq!(
        described.bytes == 0,
        expected_rows == 0,
        "relay describe output:\n{}",
        outcome.message
    );
}

#[then("the inspection continuation is saved with its complete counts and rows")]
fn save_cursor(world: &mut ScenarioWorld) {
    let state = last_state(world);
    let StateInspectionResult::Table(table) = &state.result else {
        panic!("table");
    };
    let cursor = table
        .continuation
        .clone()
        .assured("the bounded table has a continuation");
    let rows: BTreeSet<String> = observed_rows(state)
        .iter()
        .map(|row| serde_json::to_string(&values_for_page(row)).assured("bounded observation"))
        .collect();
    world.inspection_observations.cursor = Some(SavedContinuation {
        token: cursor,
        first_page_rows: rows.clone(),
    });
    world.inspection_observations.rows = rows;
}

fn values_for_page(row: &Value) -> Value {
    serde_json::json!({"branch":row["branch"],"fields":row["fields"]})
}

#[then("the relay's materialized rows changed after the saved page")]
fn rows_changed_after_the_saved_page(world: &mut ScenarioWorld) {
    let state = last_state(world);
    let StateInspectionResult::Table(_) = &state.result else {
        panic!("the publication observation returned a table");
    };
    let saved = &world
        .inspection_observations
        .cursor
        .as_ref()
        .assured("a prior page saved its continuation")
        .first_page_rows;
    let current: BTreeSet<String> = observed_rows(state)
        .iter()
        .map(|row| serde_json::to_string(&values_for_page(row)).assured("bounded observation"))
        .collect();
    assert!(
        saved.is_disjoint(&current),
        "a row of the saved page changed: saved={saved:?}, current={current:?}"
    );
}

#[when(expr = "inspection client {string} resumes relay {string} with the saved continuation")]
async fn resume(world: &mut ScenarioWorld, client: String, relay: String) {
    let token = world
        .inspection_observations
        .cursor
        .as_ref()
        .assured("a prior page saved its continuation")
        .token
        .clone();
    resume_with(world, &client, &relay, &token).await;
}

/// Continues the saved read of `relay` through `client` with `token` in place of its continuation.
async fn resume_with(world: &mut ScenarioWorld, client: &str, relay: &str, token: &str) {
    let resumed = ResumedRead {
        client: client.to_owned(),
        relay: relay.to_owned(),
    };
    let query = format!(
        "SHOW RELAY {} MATERIALIZED STATE record LIMIT 1 AFTER '{}' FORMAT JSON;",
        expand_placeholders(world, relay),
        token.replace('\'', "''")
    );
    let client = world
        .transaction_clients
        .get(client)
        .assured("the inspection client is connected")
        .clone();
    let outcome = client
        .execute(query)
        .await
        .assured("the public resume completes");
    world.last_command_output = Some(outcome.message.clone());
    world.last_client_outcome = Some(outcome);
    world.inspection_observations.resumed = Some(resumed);
}

/// Follows the resumed read to its end. A page that leaves partitions unread carries a
/// continuation whether or not they hold a row, so the pages after the last row may be empty.
#[then(
    expr = "the completed inspection has exactly {int} distinct rows with unchanged complete \
            counts"
)]
async fn complete_pages(world: &mut ScenarioWorld, expected: usize) {
    let resumed = world
        .inspection_observations
        .resumed
        .clone()
        .assured("a prior step resumed the read");
    let entity = loop {
        nervix_primitives::task::consume_budget().await;
        let state = last_state(world).clone();
        let StateInspectionResult::Table(table) = &state.result else {
            panic!("table");
        };
        for row in observed_rows(&state) {
            assert!(
                world.inspection_observations.rows.insert(
                    serde_json::to_string(&values_for_page(&row)).assured("bounded observation")
                ),
                "no duplicate across pages"
            );
        }
        let Some(token) = &table.continuation else {
            break state.entity;
        };
        resume_with(world, &resumed.client, &resumed.relay, token).await;
    };
    assert_eq!(world.inspection_observations.rows.len(), expected);
    assert_eq!(
        world.inspection_observations.rows,
        world
            .inspection_observations
            .full_rows
            .iter()
            .cloned()
            .collect()
    );
    let described = describe_entity(world, &entity).await;
    assert_eq!(
        described.rows,
        u64::try_from(expected).assured("bounded expected rows")
    );
}

#[then(expr = "the typed inspection refuses the read with {string}")]
fn refused(world: &mut ScenarioWorld, expected: String) {
    let outcome = world
        .last_client_outcome
        .as_ref()
        .assured("a command completed");
    assert!(
        !outcome.succeeded(),
        "a refused read retains the command failure disposition: expected={expected}, current={:?}",
        outcome.state
    );
    let state = last_state(world);
    let StateInspectionResult::Rejected(refusal) = &state.result else {
        panic!("typed refusal: {state:?}");
    };
    assert_eq!(refusal.reason.as_ref(), expected);
    let json: Value =
        serde_json::from_str(&outcome.message).assured("refusal is one JSON document");
    assert_eq!(json["rejection"], expected);
}

async fn received_page_bytes(world: &ScenarioWorld, node: &str) -> f64 {
    world
        .cluster()
        .read_observability_metric(
            node,
            "nervix_interconnect_bulk_bytes_total",
            &[
                "class=\"bulk\"".to_string(),
                "direction=\"received\"".to_string(),
            ],
        )
        .await
        .assured("the node exports received bulk bytes")
}

#[when(expr = "inspection client {string} connects away from the last relay owner when possible")]
pub(crate) async fn nonowner(world: &mut ScenarioWorld, name: String) {
    let entity = last_state(world).entity.clone();
    let owner = describe_entity(world, &entity)
        .await
        .single_or_first_owner();
    let nodes = world.cluster().node_ids();
    let node = nodes
        .iter()
        .find(|node| node.as_str() != owner.as_str())
        .cloned()
        .unwrap_or_else(|| nodes[0].clone());
    let client = client(world, &node).await;
    world.transaction_clients.insert(name, client);
    world.inspection_observations.remote_baseline = Some(received_page_bytes(world, &node).await);
    world.inspection_observations.reader_node = Some(node);
}

/// Connects inspection client `name` to the node that owns partition `partition` of the entity the
/// last read inspected, so its next read serves that partition itself.
#[when(
    expr = "inspection client {string} connects to the owner of partition {int} of the last read"
)]
async fn partition_owner(world: &mut ScenarioWorld, name: String, partition: u32) {
    let entity = last_state(world).entity.clone();
    let described = describe_entity(world, &entity).await;
    let owner = described
        .partition_owners
        .get(&partition)
        .unwrap_or_else(|| {
            panic!(
                "DESCRIBE lists partition {partition} owner:\n{}",
                described.raw
            )
        })
        .as_str()
        .to_owned();
    let client = client(world, &owner).await;
    world.transaction_clients.insert(name, client);
    world.inspection_observations.reader_node = Some(owner);
}

/// The node the inspection client reads through, as the last step that connected it chose.
pub(crate) fn reading_node(world: &ScenarioWorld) -> nervix_models::ClusterNodeName {
    let node = world
        .inspection_observations
        .reader_node
        .as_deref()
        .assured("a preceding step chose the node the inspection client reads through");
    crate::common::cluster::node_name(node)
}

/// The background read answered a JSON table that another node's unit owner served, returning
/// `returned` rows of the `complete` rows the entity holds.
#[then(expr = "the background read answered {int} row(s) of {int} from a remote owner")]
async fn background_page(world: &mut ScenarioWorld, returned: usize, complete: u64) {
    let output = world
        .last_command_output
        .as_deref()
        .assured("a preceding step finished the background read");
    let page: Value = serde_json::from_str(output).assured("the read answered one JSON document");
    assert_eq!(page["outcome"], "table", "{page}");
    assert_eq!(page["rows"], returned, "{page}");
    let reader = world
        .inspection_observations
        .reader_node
        .as_deref()
        .assured("a preceding step connected the inspection client away from the owner");
    let mut rows = 0;
    for frame in page["frames"]
        .as_array()
        .assured("a table lists its frames")
    {
        rows += frame["rows"]
            .as_array()
            .assured("a frame lists its rows")
            .len();
    }
    assert_eq!(rows, returned, "{page}");
    if let Some(entity) = world
        .last_client_outcome
        .as_ref()
        .and_then(|outcome| outcome.state.as_deref())
        .map(|state| state.entity.clone())
    {
        let described = describe_entity(world, &entity).await;
        assert_eq!(described.rows, complete, "{page}");
        if world.cluster().node_ids().len() > 1 {
            assert_ne!(
                described.single_or_first_owner().as_str(),
                reader,
                "another node's owner served the table: {page}"
            );
        }
    }
}

/// The node that owns the one unit of the relay the last read inspected.
async fn last_relay_owner(world: &ScenarioWorld) -> nervix_models::ClusterNodeName {
    let entity = last_state(world).entity.clone();
    describe_entity(world, &entity)
        .await
        .single_or_first_owner()
}

/// Waits until a client of each cluster node sees `relay` hold `rows` materialized rows, keeping
/// the last read for the steps that follow.
#[then(
    expr = "within {string} a client of every node sees relay {string} hold {int} materialized \
            rows"
)]
async fn every_node_sees_relay_rows(
    world: &mut ScenarioWorld,
    duration: String,
    relay: String,
    rows: u64,
) {
    let bound = parse_duration_text(&duration).assured("the scenario names a valid bound");
    let relay = expand_placeholders(world, &relay);
    let statement = format!("SHOW RELAY {relay} MATERIALIZED STATE record FORMAT JSON;");
    for node in world.cluster().node_ids() {
        let client = client(world, &node).await;
        let deadline = Instant::now() + bound;
        loop {
            nervix_primitives::task::consume_budget().await;
            let outcome = client
                .execute(statement.clone())
                .await
                .assured("the fixture client reaches its node");
            let held = match outcome.state.as_deref().map(|state| &state.result) {
                Some(StateInspectionResult::Table(table)) => Some(table.rows),
                _ => None,
            };
            if held == Some(rows) {
                world.last_client_outcome = Some(outcome);
                break;
            }
            assert!(
                Instant::now() < deadline,
                "node {node} saw relay {relay} hold {held:?} rows within {duration}, not {rows}"
            );
            sleep(std::time::Duration::from_millis(100)).await;
        }
    }
}

/// Holds every byte of bulk memory but `room` on the node that owns the one unit of the relay the
/// last read inspected, so the pages it sends other nodes end where that memory runs out.
#[when(expr = "commands memory on the owner of the last read relay keeps only {string} bytes free")]
async fn relay_owner_keeps_only_bytes_free(world: &mut ScenarioWorld, room: String) {
    let room = expand_placeholders(world, &room)
        .parse::<u64>()
        .assured("the scenario names the free bulk memory in bytes");
    let owner = last_relay_owner(world).await;
    world.fault_injection.hold_memory_leaving_room_on(
        &owner,
        nervix_execution::MemoryClass::Commands,
        room,
    );
}

/// Reads `relay`'s materialized state to its end from a client of each node that does not own the
/// relay's unit, at the node's default row bound. Each read must return every row once although the
/// owner answered it in more than one page, and only the reply that ends the read may find no row
/// left.
#[then(
    expr = "a client of every other node reads relay {string} materialized state at the default \
            limit with every row once from more than one page of its owner"
)]
async fn other_nodes_read_relay_in_owner_pages(world: &mut ScenarioWorld, relay: String) {
    let relay = expand_placeholders(world, &relay);
    let entity = named_state_entity(world, "relay", &relay);
    let read_entity = entity
        .domain_node()
        .assured("a relay inspection names a domain node")
        .clone();
    let described = describe_entity(world, &entity).await;
    let owner = described.single_or_first_owner();
    let total = described.rows;
    let limit = nervix_models::StateInspectionSettings::default()
        .max_rows
        .value()
        .get();
    let mut readers = 0_usize;
    for node in world.cluster().node_ids() {
        if node.as_str() == owner.as_str() {
            continue;
        }
        let client = client(world, &node).await;
        world
            .fault_injection
            .count_examined_state(read_entity.clone());
        let mut branches = Vec::new();
        let mut after = None::<String>;
        loop {
            nervix_primitives::task::consume_budget().await;
            // A continuation resumes only behind an explicit LIMIT, here the node's default bound.
            let statement = match &after {
                Some(token) => format!(
                    "SHOW RELAY {relay} MATERIALIZED STATE record LIMIT {limit} AFTER '{}' FORMAT \
                     JSON;",
                    token.replace('\'', "''")
                ),
                None => {
                    format!("SHOW RELAY {relay} MATERIALIZED STATE record FORMAT JSON;")
                }
            };
            let outcome = reply(&client, &statement).await;
            assert!(
                outcome.succeeded(),
                "every reply of the read answers node {node}: {}",
                outcome.message
            );
            let state = outcome
                .state
                .as_deref()
                .assured("the read returned typed state");
            let StateInspectionResult::Table(table) = &state.result else {
                panic!("expected a table: {state:?}");
            };
            let returned = observed_rows(state);
            assert!(
                !returned.is_empty() || table.continuation.is_none(),
                "every reply that goes on returns at least one row"
            );
            for row in returned {
                branches.push(row["branch"].to_string());
            }
            match &table.continuation {
                Some(token) => after = Some(token.clone()),
                None => break,
            }
        }
        let examined = world.fault_injection.examined_state(&read_entity);
        assert!(
            examined.pages > 1,
            "one page of the owner held every row for node {node}"
        );
        assert_eq!(
            u64::try_from(branches.len()).assured("bounded rows"),
            total,
            "the read returned every row to node {node}"
        );
        let returned = branches.len();
        branches.sort();
        branches.dedup();
        assert_eq!(
            branches.len(),
            returned,
            "no row was returned twice to node {node}"
        );
        readers += 1;
    }
    assert!(
        readers > 0,
        "some node reads the relay from another node's owner"
    );
}

#[then("the typed inspection used its unit owner and a remote page when the cluster permits it")]
async fn owner_and_page(world: &mut ScenarioWorld) {
    let node = world
        .inspection_observations
        .reader_node
        .as_deref()
        .assured("reader node")
        .to_owned();
    let entity = last_state(world).entity.clone();
    let described = describe_entity(world, &entity).await;
    if world.cluster().node_ids().len() > 1 {
        assert_ne!(described.single_or_first_owner().as_str(), node.as_str());
        assert!(
            received_page_bytes(world, &node).await
                > world
                    .inspection_observations
                    .remote_baseline
                    .assured("baseline"),
            "a bounded owner page crossed the interconnect bulk stream"
        );
    }
}

#[then("the last inspection JSON is the complete typed envelope")]
fn json_matches(world: &mut ScenarioWorld) {
    let outcome = world.last_client_outcome.as_ref().assured("native outcome");
    let rendered: Value = serde_json::from_str(&outcome.message).assured("one JSON document");
    assert_eq!(
        rendered,
        serde_json::to_value(last_state(world)).assured("the typed envelope is serializable")
    );
}

#[then("the last inspection TEXT uses its typed rows after the owner header")]
fn text_matches(world: &mut ScenarioWorld) {
    let outcome = world.last_client_outcome.as_ref().assured("native outcome");
    let state = last_state(world);
    let StateInspectionResult::Table(table) = &state.result else {
        panic!("table");
    };
    let expected = state.display_text().assured("typed table text renders");
    assert_eq!(outcome.message, expected);
    assert!(
        outcome
            .message
            .contains(&format!("table: {}\nrows: {}\n", table.table, table.rows)),
        "state table text header precedes typed rows:\n{}",
        outcome.message
    );
}

#[then("the typed inspection preserves redaction and distinct watermark columns")]
fn typed_cells(world: &mut ScenarioWorld) {
    let StateInspectionResult::Table(table) = &last_state(world).result else {
        panic!("table");
    };
    let branch_tenant = table
        .columns
        .iter()
        .position(|column| {
            column.scope == StateTableColumnScope::Branch && column.field.name.as_str() == "tenant"
        })
        .assured("branch.tenant column is present");
    assert!(table.columns[branch_tenant].field.sensitive);
    let state_indices: Vec<usize> = table
        .columns
        .iter()
        .enumerate()
        .filter(|(_, column)| column.scope == StateTableColumnScope::State)
        .map(|(index, _)| index)
        .collect();
    assert!(state_indices.len() >= 2);
    let low_index = state_indices[state_indices.len() - 2];
    let high_index = state_indices[state_indices.len() - 1];
    assert_ne!(low_index, high_index);
    let payload_low = table
        .columns
        .iter()
        .position(|column| {
            column.scope == StateTableColumnScope::State
                && column.field.name.as_str() == "ingested_at_low_watermark"
        })
        .assured("the payload's colliding name is retained");
    assert_ne!(payload_low, low_index);
    for frame in &table.frames {
        let batch = frame.batch();
        assert!(batch.branch_key().is_none());
        for row in batch.rows() {
            assert_eq!(row.get(branch_tenant), Some(CellView::Redacted));
            for (index, column) in table.columns.iter().enumerate() {
                if column.field.sensitive {
                    assert_eq!(row.get(index), Some(CellView::Redacted));
                }
            }
            let Some(CellView::Datetime(low)) = row.get(low_index) else {
                panic!("low watermark keeps its datetime type");
            };
            let Some(CellView::Datetime(high)) = row.get(high_index) else {
                panic!("high watermark keeps its datetime type");
            };
            assert!(low <= high);
            assert!(
                matches!(row.get(payload_low), Some(CellView::I64(_))),
                "the payload column retains its own type"
            );
        }
        for secret in [
            "alpha-private",
            "beta-private",
            "alpha-first",
            "alpha-final",
            "beta-first",
            "beta-final",
        ] {
            assert!(
                !frame
                    .bytes()
                    .windows(secret.len())
                    .any(|bytes| bytes == secret.as_bytes()),
                "sensitive bytes never cross the wire"
            );
        }
    }
}

#[then("the complete inspection row order is saved")]
fn save_full_rows(world: &mut ScenarioWorld) {
    world.inspection_observations.full_rows = observed_rows(last_state(world))
        .iter()
        .map(|row| serde_json::to_string(&values_for_page(row)).assured("bounded observation"))
        .collect();
}

#[then("the last inspection page is the saved complete inspection's first row")]
fn page_starts_at_first_row(world: &mut ScenarioWorld) {
    let rows = observed_rows(last_state(world));
    assert_eq!(rows.len(), 1);
    assert_eq!(
        serde_json::to_string(&values_for_page(&rows[0])).assured("bounded observation"),
        world.inspection_observations.full_rows[0]
    );
}
