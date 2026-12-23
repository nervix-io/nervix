//! How many branches the reads of state tables looked at.
//!
//! Layer: test harness, outside the product layer order.
//! - **Owns.** Comparing the branches a read examined with those its condition can select.
//! - **Depends on.** The scenario world, native clients and the nodes' count of examined branches.
//! - **Must not know.** How a condition becomes a search or how branches are kept.

use super::*;

/// Reads each listed table under its condition, in one reply, and requires the owners of its
/// partitions to have looked at exactly the listed number of branches between them.
#[then(expr = "client {string} reads these state tables by examining only the branches listed")]
async fn examines_only_selected_branches(
    world: &mut ScenarioWorld,
    client: String,
    #[step] step: &Step,
) {
    let listed = step.table.as_ref().assured("the step lists its reads");
    let mut reads = listed.rows.iter();
    assert_eq!(
        reads
            .next()
            .assured("the table names its columns")
            .as_slice(),
        ["state table", "condition", "rows", "branches"]
    );
    let client = world
        .transaction_clients
        .get(&client)
        .assured("the reading client is connected")
        .clone();
    for read in reads {
        let [table, condition, rows, branches] = read.as_slice() else {
            panic!("each line names a state table, a condition, its rows and its branches");
        };
        let expected_rows: u64 = rows.parse().assured("the step counts rows");
        let expected_branches: u64 = branches.parse().assured("the step counts branches");
        let statement = format!("SHOW {table} WHERE {condition} FORMAT JSON;");
        let first = state_read(&client, statement.clone()).await;
        let entity = first
            .entity
            .domain_node()
            .assured("a state table belongs to a domain node")
            .clone();
        world
            .fault_injection
            .count_examined_branches(entity.clone());
        let state = state_read(&client, statement.clone()).await;
        let page = state_table(&state);
        assert!(page.continuation.is_none(), "one reply ends: {statement}");
        assert_eq!(page.rows, expected_rows, "rows of {statement}");
        assert_eq!(
            world.fault_injection.examined_branches(&entity),
            expected_branches,
            "branches examined by {statement}"
        );
    }
}
