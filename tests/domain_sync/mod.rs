//! A `SYNC` that runs beside a scenario's steps, and what a domain remembers around one, read as a
//! client of the cluster reads it.
//!
//! Layer: test harness.
//! - **Owns.** Waiting for a command request in the background whichever way it ends, and polling
//!   what a statement answers and how many rows a materialized relay holds through a scenario's
//!   named client, which reaches a cluster of real server processes as well as one of in-process
//!   nodes.
//! - **Depends on.** The scenario world, its named clients and the typed state inspection.
//! - **Must not know.** How a domain saves or copies its state.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "tests own what they observe around a SYNC")
)]

use nervix_client_wire::StateInspectionResult;

use super::*;

/// How long a step waits between two reads of the same thing.
const OBSERVATION_POLL_INTERVAL: Duration = Duration::from_millis(100);

/// Waits for the command request in the background to end, successfully or not, and keeps its
/// typed outcome for the steps that follow.
#[then(expr = "within {string} the background command request ends")]
async fn then_background_command_request_ends(world: &mut ScenarioWorld, within: String) {
    let bound = parse_duration_text(&within).expect("the step names a valid duration");
    let request = world
        .background_command_result
        .take()
        .expect("a preceding step started a background command request");
    let outcome = match nervix_primitives::time::timeout(bound, request).await {
        Ok(ended) => ended
            .assured("the background command request task is owned by this scenario")
            .unwrap_or_else(|error| {
                panic!("the background command request's transport failed: {error}")
            }),
        Err(_) => panic!("the background command request still runs after {within}"),
    };
    if outcome.succeeded() {
        world.last_command_output = Some(outcome.message.clone());
        world.last_command_error = None;
    } else {
        world.last_command_output = None;
        world.last_command_error = Some(outcome.message.clone());
    }
    world.last_client_outcome = Some(ClientCommandOutcome::from(outcome));
}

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

/// Runs the statement through the named client until its answer contains every line listed.
#[then(expr = "within {string} client {string} eventually reads {string} with")]
async fn then_client_eventually_reads(
    world: &mut ScenarioWorld,
    within: String,
    client: String,
    statement: String,
    #[step] step: &Step,
) {
    let bound = parse_duration_text(&within).expect("the step names a valid duration");
    let statement = expand_placeholders(world, &statement);
    let expected = expand_placeholders(world, docstring(step));
    let client = world
        .transaction_clients
        .get(&client)
        .unwrap_or_else(|| panic!("client {client:?} must be connected"))
        .clone();
    let deadline = Instant::now() + bound;
    loop {
        nervix_primitives::task::consume_budget().await;
        let outcome = client
            .execute(statement.clone())
            .await
            .unwrap_or_else(|error| panic!("the public read completes: {statement}: {error}"));
        let missing = expected
            .lines()
            .map(str::trim)
            .find(|line| !outcome.message.contains(line));
        let Some(missing) = missing else {
            world.last_command_output = Some(outcome.message.clone());
            world.last_command_error = None;
            world.last_client_outcome = Some(outcome);
            return;
        };
        assert!(
            Instant::now() < deadline,
            "{statement} never answered with {missing:?} within {within}, last: {}",
            outcome.message
        );
        nervix_primitives::time::sleep(OBSERVATION_POLL_INTERVAL).await;
    }
}
