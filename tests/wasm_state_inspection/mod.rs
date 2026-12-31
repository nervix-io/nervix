//! Public WASM guest state-table inspections read through Plexus and the flat table JSON/text
//! projections.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** Polling `SHOW WASM PROCESSOR ... STATE <table>`, asserting flat table rows,
//!   redactions, typed branch failures, continuations, CLI JSON output, and concurrent live-traffic
//!   paged scans.
//! - **Depends on.** The scenario world, leader command execution, placeholder expansion and HTTP
//!   publishing.
//! - **Must not know.** Checkpoint storage, owner page assembly or wire encoding internals.

use std::{collections::BTreeSet, time::Duration};

use cucumber::{gherkin::Step, then, when};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_core::wire::StateInspectionResult;
use nervix_models::parse_duration_text;
use nervix_primitives::time::{Instant, sleep};
use serde_json::Value;

mod revisions;

use crate::{
    ScenarioWorld, assert_json_values, current_leader_node, docstring, expand_placeholders,
    run_plexus_commands_on_node,
};

fn last_document(world: &ScenarioWorld) -> Value {
    let output = world
        .last_command_output
        .as_deref()
        .assured("a command output exists before it is read");
    serde_json::from_str(output).unwrap_or_else(|error| {
        panic!("the last command output is not one JSON document: {error}\n{output}")
    })
}

fn table_rows(document: &Value) -> Vec<Vec<Value>> {
    let mut rows = Vec::new();
    for frame in document["frames"].as_array().into_iter().flatten() {
        for row in frame["rows"].as_array().into_iter().flatten() {
            if let Some(cells) = row.as_array() {
                rows.push(cells.clone());
            }
        }
    }
    rows
}

fn column_index(document: &Value, display_name: &str) -> usize {
    document["columns"]
        .as_array()
        .assured("state table JSON has columns")
        .iter()
        .position(|column| column["display_name"].as_str() == Some(display_name))
        .unwrap_or_else(|| panic!("state table missing column '{display_name}': {document}"))
}

#[then("the last WASM state table contains these facts")]
fn last_table_has_facts(world: &mut ScenarioWorld, #[step] step: &Step) {
    assert_json_values(
        &expand_placeholders(world, docstring(step)),
        &last_document(world),
    );
}

#[then(expr = "the last WASM state table has {int} rows")]
fn last_table_has_row_count(world: &mut ScenarioWorld, expected: usize) {
    let document = last_document(world);
    assert_eq!(document["outcome"], "table", "{document}");
    assert_eq!(
        document["rows"].as_u64(),
        Some(u64::try_from(expected).assured("row count fits u64")),
        "{document}"
    );
    assert_eq!(table_rows(&document).len(), expected, "{document}");
}

#[then(expr = "the last WASM state table has {int} branch failures")]
fn last_table_has_branch_failures(world: &mut ScenarioWorld, expected: usize) {
    let document = last_document(world);
    assert_eq!(document["outcome"], "table", "{document}");
    let count = document
        .get("branch_failures")
        .and_then(Value::as_array)
        .map_or(0, Vec::len);
    assert_eq!(count, expected, "{document}");
}

#[then(
    expr = "the last WASM state table branch failure {int} has reason {string} and non-empty \
            detail"
)]
fn last_table_branch_failure_has_reason_and_detail(
    world: &mut ScenarioWorld,
    index: usize,
    reason: String,
) {
    let document = last_document(world);
    let failure = document["branch_failures"]
        .as_array()
        .and_then(|list| list.get(index))
        .unwrap_or_else(|| panic!("missing branch_failures[{index}] in {document}"));
    assert_eq!(
        failure["reason"].as_str(),
        Some(reason.as_str()),
        "{document}"
    );
    let detail = failure["detail"].as_str().unwrap_or("");
    assert!(
        !detail.is_empty(),
        "branch failure detail is empty: {document}"
    );
}

#[then(
    expr = "the last WASM state table branch failure {int} has branch fingerprint {string} and \
            reason {string}"
)]
fn last_table_branch_failure_has_fp_and_reason(
    world: &mut ScenarioWorld,
    index: usize,
    fingerprint: String,
    reason: String,
) {
    let document = last_document(world);
    let failure = document["branch_failures"]
        .as_array()
        .and_then(|list| list.get(index))
        .unwrap_or_else(|| panic!("missing branch_failures[{index}] in {document}"));
    assert_eq!(
        failure["branch_fingerprint"].as_str(),
        Some(fingerprint.as_str()),
        "{document}"
    );
    assert_eq!(
        failure["reason"].as_str(),
        Some(reason.as_str()),
        "{document}"
    );
}

#[then(expr = "the typed WASM state table read refuses with {string}")]
fn wasm_table_read_refuses(world: &mut ScenarioWorld, expected: String) {
    let outcome = world
        .last_client_outcome
        .as_ref()
        .assured("the client completed a read");
    assert!(!outcome.succeeded(), "a refused read fails the command");
    let state = outcome
        .state
        .as_ref()
        .assured("the refusal carries typed state");
    let StateInspectionResult::Rejected(refusal) = &state.result else {
        panic!("a refused read carries a typed reason: {state:?}");
    };
    assert_eq!(refusal.reason.as_ref(), expected);
}

#[then(expr = "the typed WASM state table read refuses with {string} containing {string}")]
fn wasm_table_read_refuses_containing(
    world: &mut ScenarioWorld,
    expected: String,
    fragment: String,
) {
    let outcome = world
        .last_client_outcome
        .as_ref()
        .assured("the client completed a read");
    assert!(!outcome.succeeded(), "a refused read fails the command");
    let state = outcome
        .state
        .as_ref()
        .assured("the refusal carries typed state");
    let StateInspectionResult::Rejected(refusal) = &state.result else {
        panic!("a refused read carries a typed reason: {state:?}");
    };
    assert_eq!(refusal.reason.as_ref(), expected);
    let detail = refusal.detail.as_deref().unwrap_or("");
    assert!(
        detail.contains(&fragment),
        "refusal detail '{detail}' did not contain '{fragment}'"
    );
}

#[then(expr = "the CLI reports a WASM state table {string} with {int} rows as JSON")]
fn cli_reports_table_json(world: &mut ScenarioWorld, table: String, expected: usize) {
    let output = world
        .last_cli_output
        .as_ref()
        .assured("the CLI ran the inspection");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = std::str::from_utf8(&output.stdout).assured("the CLI writes UTF-8 JSON");
    let document: Value = serde_json::from_str(stdout)
        .unwrap_or_else(|error| panic!("CLI output is not valid JSON: {error}\n{stdout}"));
    assert_eq!(document["outcome"], "table", "{document}");
    assert_eq!(document["table"], table, "{document}");
    assert_eq!(
        document["rows"].as_u64(),
        Some(u64::try_from(expected).assured("row count fits u64")),
        "{document}"
    );
    assert_eq!(table_rows(&document).len(), expected, "{document}");
}

#[then(
    expr = "within {string} SHOW WASM PROCESSOR {string} STATE header on the leader node contains"
)]
async fn within_show_wasm_processor_header_contains(
    world: &mut ScenarioWorld,
    duration: String,
    processor: String,
    #[step] step: &Step,
) {
    let duration = parse_duration_text(&duration).assured("the step duration is valid");
    let processor = expand_placeholders(world, &processor);
    let expected = expand_placeholders(world, docstring(step));
    let deadline = Instant::now() + duration;
    loop {
        nervix_primitives::task::consume_budget().await;
        let leader = current_leader_node(world).await;
        let observed = match run_plexus_commands_on_node(
            world,
            &leader,
            &format!("SHOW WASM PROCESSOR {processor} STATE header;"),
        )
        .await
        {
            Ok(output) => {
                world.last_command_output = Some(output.clone());
                if output.contains(expected.trim()) {
                    return;
                }
                output
            }
            Err(error) => format!("refused: {error}"),
        };
        assert!(
            Instant::now() < deadline,
            "timed out waiting for SHOW WASM PROCESSOR {processor} STATE header to contain {}. \
             last observation: {observed}",
            expected.trim()
        );
        sleep(Duration::from_millis(100)).await;
    }
}

#[then(expr = "the last command output JSON value at {string} is saved as placeholder {string}")]
fn json_value_is_saved(world: &mut ScenarioWorld, pointer: String, placeholder: String) {
    let document = last_document(world);
    let value = match document.pointer(&pointer) {
        Some(Value::String(value)) => value.clone(),
        _ => panic!("the JSON document has no string at {pointer}: {document}"),
    };
    world.placeholders.insert(placeholder, value);
}

#[then(expr = "the last DESCRIBE owner is saved as placeholder {string}")]
fn describe_owner_is_saved(world: &mut ScenarioWorld, placeholder: String) {
    let output = world
        .last_command_output
        .as_deref()
        .assured("DESCRIBE produced output");
    let owner = output
        .lines()
        .find_map(|line| {
            let trimmed = line.trim();
            trimmed.strip_prefix("owner: ").or_else(|| {
                trimmed
                    .split_once("owner=")
                    .map(|(_, rest)| rest.split_whitespace().next().unwrap_or(""))
            })
        })
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| panic!("DESCRIBE output had no owner line:\n{output}"));
    world.placeholders.insert(placeholder, owner.to_owned());
}

#[then(expr = "a cluster node other than placeholder {string} is saved as placeholder {string}")]
fn another_node_is_saved(world: &mut ScenarioWorld, excluded: String, placeholder: String) {
    let excluded = world
        .placeholders
        .get(&excluded)
        .unwrap_or_else(|| panic!("placeholder '{excluded}' was saved"))
        .clone();
    let node_ids = world.cluster().node_ids();
    let Some(other) = node_ids.iter().find(|node| **node != excluded) else {
        panic!("the cluster has a node other than {excluded}: {node_ids:?}");
    };
    world.placeholders.insert(placeholder, other.clone());
}

#[then(expr = "the last WASM state table branch values are saved as placeholder {string}")]
fn save_table_branch_values(world: &mut ScenarioWorld, placeholder: String) {
    let document = last_document(world);
    let idx = column_index(&document, "branch.tenant");
    let values: BTreeSet<String> = table_rows(&document)
        .into_iter()
        .map(|row| {
            row[idx]["value"]
                .as_str()
                .assured("branch.tenant is a string")
                .to_owned()
        })
        .collect();
    world.placeholders.insert(
        placeholder,
        serde_json::to_string(&values).assured("set serializes"),
    );
}

#[then(expr = "the last WASM state table branch values are disjoint from placeholder {string}")]
fn table_branch_values_are_disjoint(world: &mut ScenarioWorld, placeholder: String) {
    let saved: BTreeSet<String> = serde_json::from_str(
        world
            .placeholders
            .get(&placeholder)
            .unwrap_or_else(|| panic!("placeholder '{placeholder}' was saved")),
    )
    .assured("saved branch values are a JSON array");
    let document = last_document(world);
    let idx = column_index(&document, "branch.tenant");
    let current: BTreeSet<String> = table_rows(&document)
        .into_iter()
        .map(|row| {
            row[idx]["value"]
                .as_str()
                .assured("branch.tenant is a string")
                .to_owned()
        })
        .collect();
    assert!(
        saved.is_disjoint(&current),
        "resumed page repeated branches: earlier {saved:?}, now {current:?}"
    );
}

#[when(expr = "{int} tagged metrics are posted to host {string} path {string} for tenant {string}")]
async fn post_many_tagged_metrics(
    world: &mut ScenarioWorld,
    count: usize,
    host: String,
    path: String,
    tenant: String,
) {
    let host = expand_placeholders(world, &host);
    let path = expand_placeholders(world, &path);
    let tenant = expand_placeholders(world, &tenant);
    for index in 0..count {
        let value = i32::try_from(index * 2).assured("small count");
        let payload =
            format!(r#"{{"tenant":"{tenant}","value":{value},"secret_tag":"seed-{index}"}}"#);
        world
            .cluster()
            .publish_http("node-1", &host, &path, &payload)
            .await
            .unwrap_or_else(|error| panic!("seed publish {index} failed: {error}"));
    }
}

#[allow(clippy::too_many_arguments)]
#[then(
    expr = "reading WASM PROCESSOR {string} STATE {string} with LIMIT {int} while posting {int} \
            live events to host {string} path {string} for tenant {string} finishes with at least \
            {int} distinct entries"
)]
async fn page_large_table_under_live_traffic(
    world: &mut ScenarioWorld,
    processor: String,
    table: String,
    limit: usize,
    live_events: usize,
    host: String,
    path: String,
    tenant: String,
    min_distinct: usize,
) {
    let processor = expand_placeholders(world, &processor);
    let table = expand_placeholders(world, &table);
    let host = expand_placeholders(world, &host);
    let path = expand_placeholders(world, &path);
    let tenant = expand_placeholders(world, &tenant);
    let leader = current_leader_node(world).await;

    let mut seen: BTreeSet<(String, u64)> = BTreeSet::new();
    let mut continuation: Option<String> = None;
    let mut pages = 0usize;
    let mut posted = 0usize;

    loop {
        let query = match &continuation {
            Some(token) => format!(
                "SHOW WASM PROCESSOR {processor} STATE {table} LIMIT {limit} AFTER '{token}' \
                 FORMAT JSON;"
            ),
            None => {
                format!("SHOW WASM PROCESSOR {processor} STATE {table} LIMIT {limit} FORMAT JSON;")
            }
        };
        let output = run_plexus_commands_on_node(world, &leader, &query)
            .await
            .unwrap_or_else(|error| panic!("paged scan failed on page {pages}: {error}"));
        let document: Value = serde_json::from_str(&output)
            .unwrap_or_else(|error| panic!("page {pages} not JSON: {error}\n{output}"));
        assert_eq!(document["outcome"], "table", "{document}");
        let tenant_col = column_index(&document, "branch.tenant");
        let entry_id_col = column_index(&document, "state.entry_id");
        let rows = table_rows(&document);
        assert!(
            rows.len() <= limit,
            "page {pages} returned {} rows > LIMIT {limit}",
            rows.len()
        );
        for row in rows {
            let branch_tenant = row[tenant_col]["value"]
                .as_str()
                .assured("branch.tenant string")
                .to_owned();
            let entry_id = row[entry_id_col]["value"]
                .as_u64()
                .assured("state.entry_id u64");
            assert!(
                seen.insert((branch_tenant.clone(), entry_id)),
                "duplicate entry ({branch_tenant}, {entry_id}) across pages"
            );
        }
        pages += 1;
        if posted < live_events {
            let value = 10_000 + i32::try_from(posted).assured("small count");
            let payload =
                format!(r#"{{"tenant":"{tenant}","value":{value},"secret_tag":"live-{posted}"}}"#);
            world
                .cluster()
                .publish_http("node-1", &host, &path, &payload)
                .await
                .unwrap_or_else(|error| panic!("live publish {posted} failed: {error}"));
            posted += 1;
        }
        continuation = document["continuation"].as_str().map(ToOwned::to_owned);
        if continuation.is_none() {
            break;
        }
        assert!(pages < 200, "paged scan did not terminate after 200 pages");
    }

    assert!(
        pages >= 2,
        "expected a multi-page scan with LIMIT {limit}, finished in {pages} page(s)"
    );
    assert!(
        seen.len() >= min_distinct,
        "expected at least {min_distinct} distinct entries, saw {}",
        seen.len()
    );
}
