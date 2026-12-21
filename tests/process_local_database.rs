//! Local database failures in real server processes.
//!
//! Layer: test harness.
//! - **Owns.** Arming a local database failure in real server processes, triggering it in the one
//!   a scenario chooses, and observing that process end at once.
//! - **Depends on.** The process cluster fixture, its private test controls and the fatal shutdown
//!   steps' process start and exit checks.
//! - **Must not know.** How the node's owners classify a failure or how its watchdog ends the
//!   process.

use cucumber::{gherkin::Step, given, then, when};
use nervix_models::parse_duration_text;
use nervix_primitives::time::Instant;

use crate::{
    ScenarioWorld, common::server_process::ServerProcessOption, docstring, expand_placeholders,
    plexus_statements, process_fatal_shutdown,
};

#[given(expr = "a {int} node process cluster can fail local database operation {string}")]
async fn start_with_failure(world: &mut ScenarioWorld, nodes: usize, operation: String) {
    process_fatal_shutdown::start_processes(
        world,
        nodes,
        &[ServerProcessOption::LocalDatabaseFailures {
            operation: Some(operation),
        }],
    )
    .await;
}

#[given(
    expr = "a {int} node process cluster snapshots runtime state every {string} and can fail \
            local database operation {string}"
)]
async fn start_with_snapshots_and_failure(
    world: &mut ScenarioWorld,
    nodes: usize,
    interval: String,
    operation: String,
) {
    let interval = parse_duration_text(&interval).expect("the interval is a duration");
    process_fatal_shutdown::start_processes(
        world,
        nodes,
        &[
            ServerProcessOption::StateSnapshotInterval(interval),
            ServerProcessOption::LocalDatabaseFailures {
                operation: Some(operation),
            },
        ],
    )
    .await;
}

#[given(expr = "a {int} node process cluster can break a flush of its node database")]
async fn start_with_background_failure(world: &mut ScenarioWorld, nodes: usize) {
    process_fatal_shutdown::start_processes(
        world,
        nodes,
        &[ServerProcessOption::LocalDatabaseFailures { operation: None }],
    )
    .await;
}

#[given(expr = "a follower of the server process cluster is saved as placeholder {string}")]
async fn save_follower(world: &mut ScenarioWorld, placeholder: String) {
    let follower = world
        .server_process_cluster
        .as_ref()
        .expect("the cluster started")
        .follower()
        .await
        .expect("the process cluster has a running follower");
    world.placeholders.insert(placeholder, follower);
}

/// Runs each statement through the cluster's leader, as the cluster's configuration step does, once
/// the scenario has armed or triggered a failure.
#[when("these Plexus commands are executed on the server process cluster")]
async fn execute_commands(world: &mut ScenarioWorld, #[step] step: &Step) {
    let commands = expand_placeholders(world, docstring(step));
    let cluster = world
        .server_process_cluster
        .as_ref()
        .expect("the cluster started");
    for statement in plexus_statements(&commands) {
        let output = cluster
            .run_commands(&world.domain, &statement)
            .await
            .unwrap_or_else(|error| panic!("the process cluster rejected {statement:?}: {error}"));
        world.last_command_output = Some(output);
    }
}

#[when(expr = "the next armed local database operation of process node {string} fails")]
fn fail_next_operation(world: &mut ScenarioWorld, node: String) {
    trigger(world, &node, false);
}

#[when(expr = "the node database of process node {string} fails in its background work")]
fn fail_background_work(world: &mut ScenarioWorld, node: String) {
    trigger(world, &node, true);
}

fn trigger(world: &mut ScenarioWorld, node: &str, background: bool) {
    let node = expand_placeholders(world, node);
    world.fatal_service_triggered_at = Some(Instant::now());
    world
        .server_process_cluster
        .as_ref()
        .expect("the cluster started")
        .trigger_local_database_failure(&node, background)
        .expect("the fixture arms the local database failure");
}

#[then(
    expr = "process node {string} exits with failure within {string} after the database trigger"
)]
async fn verify_exit(world: &mut ScenarioWorld, node: String, maximum: String) {
    let node = expand_placeholders(world, &node);
    process_fatal_shutdown::verify_exit(world, node, "0s".to_string(), maximum).await;
}

#[then(expr = "the process log of node {string} contains {string}")]
fn verify_log_contains(world: &mut ScenarioWorld, node: String, fragment: String) {
    let (node, log) = node_log(world, &node);
    assert!(
        log.contains(&fragment),
        "{node} did not report {fragment:?}\n{log}"
    );
}

#[then(expr = "the process log of node {string} does not contain {string}")]
fn verify_log_omits(world: &mut ScenarioWorld, node: String, fragment: String) {
    let (node, log) = node_log(world, &node);
    assert!(
        !log.contains(&fragment),
        "{node} reported {fragment:?}\n{log}"
    );
}

fn node_log(world: &ScenarioWorld, node: &str) -> (String, String) {
    let node = expand_placeholders(world, node);
    let log = world
        .server_process_cluster
        .as_ref()
        .expect("the cluster started")
        .log(&node)
        .expect("the test reads the node's process log");
    (node, log)
}

/// A write whose sync failed may or may not have reached the disk: the restarted cluster reads
/// either no row or the one that was being saved, and nothing else.
#[then(expr = "the process cluster reads either no saved row or the saved row with sequence {int}")]
async fn verify_uncertain_row(world: &mut ScenarioWorld, sequence: i64) {
    let output = world
        .server_process_cluster
        .as_ref()
        .expect("the cluster started")
        .run_commands(
            &world.domain,
            "SHOW RELAY saved_events MATERIALIZED STATE record LIMIT 1 FORMAT JSON;",
        )
        .await
        .expect("the restarted process reads its recovered relay");
    let page: serde_json::Value =
        serde_json::from_str(output.trim()).expect("the reply is a JSON state table");
    match page.pointer("/rows").and_then(serde_json::Value::as_u64) {
        Some(0) => crate::append_cucumber_log_line("the uncertain write did not survive"),
        Some(1) => {
            assert_eq!(
                page.pointer("/frames/0/rows/0/0/value")
                    .and_then(serde_json::Value::as_i64),
                Some(sequence),
                "the one row that survived is the one being saved: {page}"
            );
            crate::append_cucumber_log_line("the uncertain write survived");
        }
        rows => panic!("the relay holds {rows:?} rows rather than none or one: {page}"),
    }
}
