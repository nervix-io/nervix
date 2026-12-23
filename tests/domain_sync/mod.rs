//! What a domain still remembers around a `SYNC`, read as a client of the cluster reads it.
//!
//! Layer: test harness.
//! - **Owns.** Counting the rows a materialized relay holds through a scenario's named client,
//!   which reaches a cluster of real server processes as well as one of in-process nodes.
//! - **Depends on.** The scenario world, its named clients and the typed state inspection.
//! - **Must not know.** How a domain saves or copies its state.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "tests own what they observe around a SYNC")
)]

use nervix_client_wire::StateInspectionResult;

use super::*;

/// How long a step waits between two reads of the relay.
const OBSERVATION_POLL_INTERVAL: Duration = Duration::from_millis(100);

/// Reads the relay through the named client until its state table holds exactly `rows` rows.
#[then(expr = "within {string} client {string} sees relay {string} hold {int} materialized rows")]
async fn then_client_sees_relay_hold_materialized_rows(
    world: &mut ScenarioWorld,
    within: String,
    client: String,
    relay: String,
    rows: u64,
) {
    let bound = parse_duration_text(&within).expect("the step names a valid duration");
    let relay = expand_placeholders(world, &relay);
    let client = world
        .transaction_clients
        .get(&client)
        .unwrap_or_else(|| panic!("client {client:?} must be connected"))
        .clone();
    let statement = format!("SHOW RELAY {relay} MATERIALIZED STATE record FORMAT JSON;");
    let deadline = Instant::now() + bound;
    loop {
        nervix_primitives::task::consume_budget().await;
        let outcome = client
            .execute(statement.clone())
            .await
            .unwrap_or_else(|error| panic!("the public read completes: {statement}: {error}"));
        let held = match outcome.state.as_deref().map(|state| &state.result) {
            Some(StateInspectionResult::Table(table)) => Some(table.rows),
            _ => None,
        };
        if held == Some(rows) {
            world.last_client_outcome = Some(outcome);
            return;
        }
        assert!(
            Instant::now() < deadline,
            "relay {relay} never held {rows} materialized rows within {within}, last {held:?}: {}",
            outcome.message
        );
        nervix_primitives::time::sleep(OBSERVATION_POLL_INTERVAL).await;
    }
}
