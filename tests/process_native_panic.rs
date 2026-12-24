//! Public evidence that a native panic ends a real server process at once.
//!
//! Layer: test harness.
//! - **Owns.** Asking a real process to make one of its owners panic, beginning the ordinary stop
//!   that panics, and observing the process's actual status, time and local record.
//! - **Depends on.** The process cluster fixture and its private test controls.
//! - **Must not know.** How the process reports a panic or ends.

use std::time::Duration;

use cucumber::{given, then, when};
use nervix_models::parse_duration_text;
use nervix_primitives::time::{Instant, sleep, timeout};
use nix::sys::signal::Signal;

use crate::{
    ScenarioWorld,
    common::{server_process::ServerProcessOption, server_process_cluster::ServerProcessCluster},
};

/// The line a process writes, once, when a native panic ends it.
const PANIC_RECORD: &str = "fatal failure requires immediate process exit: cause=native panic";

#[given(expr = "a {int} node process cluster can inject native panics")]
async fn start_with_triggers(world: &mut ScenarioWorld, nodes: usize) {
    start_processes(world, nodes, &[ServerProcessOption::NativePanicTriggers]).await;
}

#[given(expr = "a {int} node process cluster panics in its {string} phase when it stops")]
async fn start_panicking_in_phase(world: &mut ScenarioWorld, nodes: usize, phase: String) {
    let options = [
        ServerProcessOption::NativePanicTriggers,
        ServerProcessOption::Environment {
            variable: "NERVIX_TEST_PANIC_IN_PHASE".to_string(),
            value: phase,
        },
    ];
    start_processes(world, nodes, &options).await;
}

#[given(expr = "a process cluster can inject native panics and blocks its log sink before one")]
async fn start_with_blocked_logs(world: &mut ScenarioWorld) {
    let options = [
        ServerProcessOption::NativePanicTriggers,
        ServerProcessOption::Environment {
            variable: "NERVIX_TEST_PANIC_BLOCK_LOG".to_string(),
            value: "1".to_string(),
        },
    ];
    start_processes(world, 1, &options).await;
}

async fn start_processes(world: &mut ScenarioWorld, nodes: usize, options: &[ServerProcessOption]) {
    crate::initialize_scenario_identity(world);
    #[cfg(feature = "deloxide")]
    let cluster = ServerProcessCluster::start_diagnostic_with_options(nodes, options).await;
    #[cfg(not(feature = "deloxide"))]
    let cluster = ServerProcessCluster::start_sized(nodes, options).await;
    world.server_process_cluster =
        Some(cluster.expect("the real-process cluster starts and converges"));
}

#[when(expr = "the {string} of process node {string} panics")]
fn trigger_panic(world: &mut ScenarioWorld, owner: String, node: String) {
    let cluster = world
        .server_process_cluster
        .as_ref()
        .expect("the cluster started");
    world.native_panic_triggered_at = Some(Instant::now());
    cluster
        .trigger_native_panic(&node, &owner)
        .expect("the fixture asks the owner to panic");
}

#[when(expr = "process node {string} begins an ordinary stop")]
fn begin_stop(world: &mut ScenarioWorld, node: String) {
    let cluster = world
        .server_process_cluster
        .as_mut()
        .expect("the cluster started");
    world.native_panic_triggered_at = Some(Instant::now());
    cluster
        .signal(&node, Signal::SIGTERM)
        .expect("the node receives SIGTERM");
}

#[then(expr = "process node {string} exits with failure within {string} of the trigger")]
async fn verify_exit(world: &mut ScenarioWorld, node: String, maximum: String) {
    let maximum = parse_duration_text(&maximum).expect("the maximum is a duration");
    let start = world
        .native_panic_triggered_at
        .expect("the scenario triggered the panic");
    let cluster = world
        .server_process_cluster
        .as_mut()
        .expect("the cluster started");
    let remaining = maximum
        .checked_sub(start.elapsed())
        .expect("there is time to observe the exit");
    let status = timeout(remaining, cluster.wait_for_exit(&node))
        .await
        .unwrap_or_else(|_| {
            let log = cluster.log(&node).unwrap_or_default();
            panic!("{node} remained alive {maximum:?} after the trigger\n{log}")
        })
        .expect("the harness reads the exit status");
    assert_eq!(status.code(), Some(1), "{node} exited with {status}");
    let elapsed = start.elapsed();
    crate::append_cucumber_log_line(&format!("{node} exited with status 1 after {elapsed:?}"));
}

#[then(expr = "process node {string} recorded one native panic at {string}")]
fn verify_record(world: &mut ScenarioWorld, node: String, location: String) {
    let cluster = world
        .server_process_cluster
        .as_ref()
        .expect("the cluster started");
    let log = cluster
        .log(&node)
        .expect("the test reads the node's process log");
    let records: Vec<&str> = log
        .lines()
        .filter(|line| line.contains(PANIC_RECORD))
        .collect();
    assert_eq!(
        records.len(),
        1,
        "{node} wrote one native panic record, not {}\n{log}",
        records.len()
    );
    let record = records[0];
    assert!(
        record.contains(&location),
        "{node}'s record names the panic's location {location:?}: {record}"
    );
    assert!(
        record.ends_with("status=1"),
        "{node}'s record names the failure status: {record}"
    );
}

#[then(expr = "the native panic record of process node {string} shows its message {string}")]
fn verify_message(world: &mut ScenarioWorld, node: String, message: String) {
    let record = panic_record(world, &node);
    assert!(
        record.contains(&format!("message={message:?}")),
        "{node}'s record shows the panic's fixed message {message:?}: {record}"
    );
}

#[then(expr = "the native panic record of process node {string} withholds its message")]
fn verify_withheld(world: &mut ScenarioWorld, node: String) {
    let record = panic_record(world, &node);
    assert!(
        record.contains("message=withheld") && !record.contains("injected native panic in"),
        "{node}'s record withholds a message formatted at run time: {record}"
    );
}

#[then(expr = "process node {string} did nothing after its panic")]
fn verify_nothing_after(world: &mut ScenarioWorld, node: String) {
    let cluster = world
        .server_process_cluster
        .as_ref()
        .expect("the cluster started");
    let log = cluster
        .log(&node)
        .expect("the test reads the node's process log");
    for after in [
        "returned to its caller as a job failure",
        "shutdown save phase finished",
        "shutdown terminal-teardown phase finished",
    ] {
        assert!(
            !log.contains(after),
            "{node} went on after its panic: {after:?}\n{log}"
        );
    }
}

#[then(expr = "process node {string} did not finish its {string} phase")]
fn verify_unfinished_phase(world: &mut ScenarioWorld, node: String, phase: String) {
    let finished = match phase.as_str() {
        "save" => "shutdown save phase finished",
        "teardown" => "shutdown terminal-teardown phase finished",
        _ => panic!("unknown shutdown phase {phase:?}"),
    };
    let cluster = world
        .server_process_cluster
        .as_ref()
        .expect("the cluster started");
    let log = cluster
        .log(&node)
        .expect("the test reads the node's process log");
    assert!(
        !log.contains(finished),
        "{node} finished its {phase} phase after its panic\n{log}"
    );
}

fn panic_record(world: &ScenarioWorld, node: &str) -> String {
    let cluster = world
        .server_process_cluster
        .as_ref()
        .expect("the cluster started");
    let log = cluster
        .log(node)
        .expect("the test reads the node's process log");
    log.lines()
        .find(|line| line.contains(PANIC_RECORD))
        .unwrap_or_else(|| panic!("{node} wrote no native panic record\n{log}"))
        .to_string()
}

#[given(expr = "a 3 node process cluster whose leaders panic creating domain {string}")]
async fn start_with_doomed_domain(world: &mut ScenarioWorld, domain: String) {
    let options = [
        ServerProcessOption::NativePanicTriggers,
        ServerProcessOption::Environment {
            variable: "NERVIX_TEST_PANIC_CREATING_DOMAIN".to_string(),
            value: domain,
        },
    ];
    start_processes(world, 3, &options).await;
}

#[when(expr = "a client asks the process cluster to create domain {string}")]
async fn create_doomed_domain(world: &mut ScenarioWorld, domain: String) {
    let cluster = world
        .server_process_cluster
        .as_ref()
        .expect("the cluster started");
    let leader = cluster.leader_id().await.expect("the cluster has a leader");
    let server = cluster
        .grpc_uri(&leader)
        .expect("the leader serves client sessions");
    let session_domain = world.domain.clone();
    world.native_panic_triggered_at = Some(Instant::now());
    // The client never hears an outcome: every leader that applies the command ends with it.
    drop(nervix_primitives::task::spawn(async move {
        let command = format!("CREATE UNPACED DOMAIN {domain};");
        let attempt =
            crate::common::cluster::run_command_via_client(&server, &session_domain, &command);
        match timeout(Duration::from_secs(120), attempt).await {
            Ok(Ok(_) | Err(_)) | Err(_) => {}
        }
    }));
}

#[then(
    expr = "two process nodes in turn exit with failure within {string}, each recording one \
            native panic at {string}"
)]
async fn verify_two_leaders_end(world: &mut ScenarioWorld, maximum: String, location: String) {
    let maximum = parse_duration_text(&maximum).expect("the maximum is a duration");
    let start = world
        .native_panic_triggered_at
        .expect("the scenario asked for the command");
    let cluster = world
        .server_process_cluster
        .as_mut()
        .expect("the cluster started");
    let exited = loop {
        let exited = cluster
            .exited_members()
            .expect("the harness reads the members' statuses");
        if exited.len() >= 2 {
            break exited;
        }
        assert!(
            start.elapsed() < maximum,
            "only {exited:?} ended within {maximum:?} of the command"
        );
        sleep(Duration::from_millis(100)).await;
    };
    assert_eq!(
        exited.len(),
        2,
        "the last node, left without a quorum, keeps running: {exited:?}"
    );
    for (node, status) in &exited {
        assert_eq!(status.code(), Some(1), "{node} exited with {status}");
        let log = cluster
            .log(node)
            .expect("the test reads the node's process log");
        let records: Vec<&str> = log
            .lines()
            .filter(|line| line.contains(PANIC_RECORD))
            .collect();
        assert_eq!(
            records.len(),
            1,
            "{node} wrote one native panic record\n{log}"
        );
        assert!(
            records[0].contains(&location)
                && records[0].contains(
                    r#"message="injected native panic in a command every leader resumes""#
                ),
            "{node}'s record names the command's panic: {}",
            records[0]
        );
    }
    crate::append_cucumber_log_line(&format!(
        "{} leaders in turn ended on the same command: {exited:?}",
        exited.len()
    ));
}

#[when(expr = "a WASM processor whose guest traps on every batch runs on process node {string}")]
async fn run_trapping_guest(world: &mut ScenarioWorld, node: String) {
    let fixture = tempfile::Builder::new()
        .prefix("nervix-trapping-guest-")
        .tempdir()
        .expect("the test creates the guest's resource directory");
    std::fs::create_dir_all(fixture.path().join("processors"))
        .expect("the resource directory holds a processors directory");
    std::fs::write(
        fixture.path().join("processors").join("filter_even.wasm"),
        crate::trapping_wasm_fixture(),
    )
    .expect("the test writes the trapping guest");
    let domain = world.domain.clone();
    let host = format!("trap-{}.example.com", world.test_id);
    // Outside a transaction the server takes one statement at a time, and an upload reads a local
    // file, which the client executes as a statement of its own.
    let preparation =
        format!("CREATE UNPACED DOMAIN {domain};\nCREATE RESOURCE wasm_trapping_filter;");
    let upload = format!(
        "UPLOAD RESOURCE wasm_trapping_filter VERSION '{}';",
        fixture.path().display()
    );
    let graph = format!(
        "CREATE SCHEMA metric ( value I32 );
CREATE WIRE JSON SCHEMA metric_wire MODE STRICT ( value integer );
CREATE WIRE JSON CODEC metric_codec FROM WIRE SCHEMA metric_wire TO SCHEMA metric;
CREATE RELAY raw_metrics SCHEMA metric UNPARAMETRIZED;
CREATE RELAY filtered_metrics SCHEMA metric UNPARAMETRIZED;
CREATE VHOST edge {host};
CREATE HTTP ENDPOINT ingress ON edge PATH '/metrics';
CREATE HTTP ENDPOINT INGESTOR metric_ingestor FROM ingress MODE NO ACK
  ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING metric_codec
  TO raw_metrics INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
CREATE WASM PROCESSOR filter_even_rows FROM raw_metrics
  USING RESOURCE wasm_trapping_filter VERSION 1 FILE 'processors/filter_even.wasm'
  MAX FUEL 1000000000 MAX MEMORY 64MiB MAX TABLE ELEMENTS 4096
  UNPARAMETRIZED TO filtered_metrics SET value = value;
START;"
    );
    let cluster = world
        .server_process_cluster
        .as_mut()
        .expect("the cluster started");
    let mut statements = crate::plexus_statements(&preparation);
    statements.push(upload);
    statements.extend(crate::plexus_statements(&graph));
    for statement in statements {
        nervix_primitives::task::consume_budget().await;
        cluster
            .run_commands(&domain, &statement)
            .await
            .unwrap_or_else(|error| {
                panic!("the process node installs the trapping processor: {statement:?}: {error}")
            });
    }
    cluster
        .publish_http_eventually(&node, &host, "/metrics", r#"{"value":1}"#)
        .await
        .expect("the node accepts a row for the trapping guest");
    world.trapping_guest_fixture = Some(fixture);
}

#[then(expr = "process node {string} reports the guest's trap and keeps running")]
async fn verify_guest_trap_is_ordinary(world: &mut ScenarioWorld, node: String) {
    const TRAP: &str = "wasm trap: wasm `unreachable` instruction executed";
    let domain = world.domain.clone();
    let cluster = world
        .server_process_cluster
        .as_mut()
        .expect("the cluster started");
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let log = cluster
            .log(&node)
            .expect("the test reads the node's process log");
        if log.contains(TRAP) {
            assert!(
                !log.contains(PANIC_RECORD),
                "a guest's trap is no panic of the node\n{log}"
            );
            break;
        }
        assert!(
            Instant::now() < deadline,
            "{node} reported no trap of its guest within 60s\n{log}"
        );
        sleep(Duration::from_millis(100)).await;
    }
    assert!(
        cluster
            .exited_members()
            .expect("the harness reads the members' statuses")
            .is_empty(),
        "a guest's trap ends no process"
    );
    cluster
        .run_commands(&domain, "LIST DOMAINS;")
        .await
        .expect("the node still answers commands after its guest trapped");
}
