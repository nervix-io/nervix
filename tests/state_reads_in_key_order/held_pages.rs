//! Replies held before they ask one partition for a page, while the scenario moves that partition.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** Holding the next reply before a page and comparing, in order, the rows of a state
//!   table that a command returned as JSON.
//! - **Depends on.** The scenario world, the nodes' pause before a page and the JSON text of a state
//!   table.
//! - **Must not know.** How a reply is planned or which node answers for a partition.

use cucumber::when;
use nervix_models::Unit;
use nervix_primitives::time::timeout;

use super::*;
use crate::describe_summary::described_entity;

#[given(
    expr = "the next page of partition {int} of {word} {string} is held before a reply asks for it"
)]
fn page_held(world: &mut ScenarioWorld, partition: u32, kind: String, name: String) {
    let entity = described_entity(world, &kind, &name);
    world
        .fault_injection
        .pause_state_table_page(entity, Unit::partition(partition));
}

#[then(expr = "a reply is held before it asks for the page of partition {int} of {word} {string}")]
async fn reply_held(world: &mut ScenarioWorld, partition: u32, kind: String, name: String) {
    let entity = described_entity(world, &kind, &name);
    timeout(
        Duration::from_secs(60),
        world
            .fault_injection
            .wait_for_state_table_page_pause(&entity, Unit::partition(partition)),
    )
    .await
    .assured("a reply comes to the partition while the scenario holds its page");
}

#[when(expr = "the held page of partition {int} of {word} {string} is released")]
fn page_released(world: &mut ScenarioWorld, partition: u32, kind: String, name: String) {
    let entity = described_entity(world, &kind, &name);
    world
        .fault_injection
        .release_state_table_page_pause(&entity, Unit::partition(partition));
}

/// Compares the state table that the last command returned as JSON with the listed rows, by the
/// listed columns. The table has no other rows, stands in this order and came in one reply.
#[then("the last command output is a state table with exactly these rows in this order")]
fn rows_in_order(world: &mut ScenarioWorld, #[step] step: &Step) {
    let output = world
        .last_command_output
        .as_deref()
        .assured("a preceding step finished a command");
    let page: Value = serde_json::from_str(output).assured("the command answered with JSON");
    assert_eq!(page["outcome"], "table", "{page}");
    assert_eq!(page["continuation"], Value::Null, "one reply ends: {page}");
    let columns = listed_values(&page["columns"]);
    let listed = step.table.as_ref().assured("the step lists its rows");
    let mut lines = listed.rows.iter();
    let mut compared = Vec::new();
    for name in lines.next().assured("the table names its columns") {
        let index = columns
            .iter()
            .position(|column| column["display_name"] == name.as_str())
            .unwrap_or_else(|| panic!("the state table has a column {name:?}: {page}"));
        compared.push(index);
    }
    let mut expected = Vec::new();
    for line in lines {
        let mut row = Vec::new();
        for cell in line {
            // A number stands for itself, and everything else is a text.
            let value = match serde_json::from_str(cell) {
                Ok(value) => value,
                Err(_) => Value::String(cell.clone()),
            };
            row.push(value);
        }
        expected.push(row);
    }
    let mut returned = Vec::new();
    for frame in listed_values(&page["frames"]) {
        for cells in listed_values(&frame["rows"]) {
            let mut row = Vec::new();
            for &index in &compared {
                row.push(cells[index]["value"].clone());
            }
            returned.push(row);
        }
    }
    assert_eq!(returned, expected, "{page}");
}

fn listed_values(value: &Value) -> &[Value] {
    value
        .as_array()
        .assured("a JSON state table lists its columns, frames and rows")
}
