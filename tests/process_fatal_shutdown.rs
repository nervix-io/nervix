//! Public shutdown evidence from real server processes.
//!
//! Layer: test harness.
//! - **Owns.** Triggering a vital service ending and observing the actual process status and time.
//! - **Depends on.** The process cluster fixture and its private test controls.
//! - **Must not know.** How a stop is recorded or how its watchdog ends the process.

use cucumber::{gherkin::Step, given, then, when};
use nervix_models::parse_duration_text;
use nervix_primitives::time::{Instant, timeout};
use nix::sys::signal::Signal;

use crate::{
    ScenarioWorld,
    common::{server_process::ServerProcessOption, server_process_cluster::ServerProcessCluster},
};

#[given(expr = "a {int} node process cluster uses the fatal shutdown default")]
async fn start_with_default(world: &mut ScenarioWorld, nodes: usize) {
    start_processes(world, nodes, &[ServerProcessOption::FatalShutdownTriggers]).await;
}

#[given(expr = "a {int} node process cluster gives fatal shutdown {string} and holds {string}")]
async fn start_with_held_phase(
    world: &mut ScenarioWorld,
    nodes: usize,
    bound: String,
    phase: String,
) {
    let options = [
        ServerProcessOption::FatalShutdownTriggers,
        ServerProcessOption::Written {
            option: "--shutdown-fatal-timeout".to_string(),
            value: bound,
        },
        ServerProcessOption::Written {
            option: "--shutdown-timeout".to_string(),
            value: "60s".to_string(),
        },
        ServerProcessOption::Environment {
            variable: "NERVIX_TEST_FATAL_STOP_STALL".to_string(),
            value: phase,
        },
    ];
    start_processes(world, nodes, &options).await;
}

#[given(
    expr = "a process cluster gives fatal shutdown {string} and blocks its log sink on failure"
)]
async fn start_with_blocked_logs(world: &mut ScenarioWorld, bound: String) {
    let options = [
        ServerProcessOption::FatalShutdownTriggers,
        ServerProcessOption::Environment {
            variable: "NERVIX_SHUTDOWN_FATAL_TIMEOUT".to_string(),
            value: bound,
        },
        ServerProcessOption::Environment {
            variable: "NERVIX_TEST_FATAL_BLOCK_LOG".to_string(),
            value: "1".to_string(),
        },
    ];
    start_processes(world, 1, &options).await;
}

pub(crate) async fn start_processes(
    world: &mut ScenarioWorld,
    nodes: usize,
    options: &[ServerProcessOption],
) {
    crate::initialize_scenario_identity(world);
    #[cfg(feature = "deloxide")]
    let cluster = ServerProcessCluster::start_diagnostic_with_options(nodes, options).await;
    #[cfg(not(feature = "deloxide"))]
    let cluster = ServerProcessCluster::start_sized(nodes, options).await;
    world.server_process_cluster =
        Some(cluster.expect("the real-process cluster starts and converges"));
}

fn held_phase_record(phase: &str) -> String {
    format!("fatal shutdown test is holding the phase phase={phase:?}")
}

#[given(
    expr = "process node {string} has begun an ordinary shutdown and reached its held {string}"
)]
async fn reach_ordinary_phase(world: &mut ScenarioWorld, node: String, phase: String) {
    let cluster = world
        .server_process_cluster
        .as_mut()
        .expect("the cluster started");
    cluster
        .signal(&node, Signal::SIGTERM)
        .expect("the node receives SIGTERM");
    cluster
        .wait_for_log(&node, &held_phase_record(&phase))
        .await
        .expect("the ordinary stop reached its held phase");
}

#[given(expr = "process node {string} has reached its held fatal save")]
async fn reach_fatal_save(world: &mut ScenarioWorld, node: String) {
    let cluster = world
        .server_process_cluster
        .as_mut()
        .expect("the cluster started");
    cluster
        .trigger_fatal_service_exit(&node, "public listener")
        .expect("the test ends a public listener");
    cluster
        .wait_for_log(&node, &held_phase_record("save"))
        .await
        .expect("the fatal stop reached its held save");
}

#[when(
    expr = "this HTTP payload is accepted on process node {string} at host {string} and path \
            {string}"
)]
async fn publish_event(
    world: &mut ScenarioWorld,
    node: String,
    host: String,
    path: String,
    #[step] step: &Step,
) {
    let host = crate::expand_placeholders(world, &host);
    let payload = crate::docstring(step);
    let cluster = world
        .server_process_cluster
        .as_mut()
        .expect("the cluster started");
    cluster
        .publish_http_eventually(&node, &host, &path, payload)
        .await
        .expect("the node accepts the payload before its vital service fails");
}

#[then(expr = "the process cluster reads a saved row with sequence {int}")]
async fn verify_saved_row(world: &mut ScenarioWorld, sequence: i64) {
    let cluster = world
        .server_process_cluster
        .as_ref()
        .expect("the cluster started");
    let output = cluster
        .run_commands(
            &world.domain,
            "SHOW RELAY saved_events MATERIALIZED STATE record LIMIT 1 FORMAT JSON;",
        )
        .await
        .expect("the process reads its recovered relay");
    let page: serde_json::Value =
        serde_json::from_str(output.trim()).expect("the reply is a JSON state table");
    assert_eq!(
        page.pointer("/rows").and_then(serde_json::Value::as_u64),
        Some(1)
    );
    assert_eq!(
        page.pointer("/frames/0/rows/0/0/value")
            .and_then(serde_json::Value::as_i64),
        Some(sequence),
        "the saved sequence is present in the table: {page}"
    );
}

#[when(expr = "the {string} of process node {string} ends unexpectedly")]
fn end_vital_service(world: &mut ScenarioWorld, service: String, node: String) {
    let cluster = world
        .server_process_cluster
        .as_ref()
        .expect("the cluster started");
    world.fatal_service_triggered_at = Some(Instant::now());
    cluster
        .trigger_fatal_service_exit(&node, &service)
        .expect("the fixture asks the service to end");
}

#[then(
    expr = "process node {string} exits with failure between {string} and {string} after the \
            service trigger"
)]
pub(crate) async fn verify_exit(
    world: &mut ScenarioWorld,
    node: String,
    minimum: String,
    maximum: String,
) {
    let node = crate::expand_placeholders(world, &node);
    let minimum = parse_duration_text(&minimum).expect("the minimum is a duration");
    let maximum = parse_duration_text(&maximum).expect("the maximum is a duration");
    let start = world
        .fatal_service_triggered_at
        .expect("the scenario triggered the failure");
    let cluster = world
        .server_process_cluster
        .as_mut()
        .expect("the cluster started");
    let remaining = maximum
        .checked_sub(start.elapsed())
        .expect("there is time to observe the exit");
    let status = timeout(remaining, cluster.wait_for_exit(&node))
        .await
        .unwrap_or_else(|_| panic!("{node} remained alive {maximum:?} after its service ended"))
        .expect("the harness reads the exit status");
    assert_eq!(status.code(), Some(1), "{node} exited with {status}");
    let elapsed = start.elapsed();
    assert!(
        (minimum..=maximum).contains(&elapsed),
        "{node} exited after {elapsed:?}, outside {minimum:?} through {maximum:?}"
    );
    crate::append_cucumber_log_line(&format!("{node} exited with status 1 after {elapsed:?}"));
}

#[then(expr = "the fatal shutdown log of process node {string} contains {string}")]
fn verify_record(world: &mut ScenarioWorld, node: String, fragment: String) {
    let node = crate::expand_placeholders(world, &node);
    let cluster = world
        .server_process_cluster
        .as_ref()
        .expect("the cluster started");
    let log = cluster
        .log(&node)
        .expect("the test reads the node's process log");
    assert!(
        log.contains(&fragment),
        "{node} did not report {fragment:?}\n{log}"
    );
}

#[then(expr = "process node {string} logged its held {string}")]
fn verify_held_phase(world: &mut ScenarioWorld, node: String, phase: String) {
    verify_record(world, node, held_phase_record(&phase));
}
