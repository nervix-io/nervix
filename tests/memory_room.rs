//! Scenario controls and observations of the memory room each server has.
//!
//! Outside the layer order: a harness module.
//! - **Owns.** Naming the RAM a scenario server reports and the control groups its node runs in,
//!   replacing those control groups while the node runs, and checking which run of a node took each
//!   reading and when.
//! - **Depends on.** The scenario cluster's memory doubles, its metrics endpoints and the typed
//!   node inspection of the public session interface.
//! - **Must not know.** How a node reads its server's memory, or how it works out its room.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "supplies server memory figures and observes the readings nodes take of them"
    )
)]

use std::time::Duration;

use cucumber::{gherkin::Step, given, then, when};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_approx_into::ApproxInto as _;
use nervix_models::{ClusterNodeIncarnation, InspectedNodeMemory, NodeInspection, Timestamp};
use ubyte::ByteUnit;

use crate::{
    ScenarioWorld,
    common::{
        phase_deadline::PhaseDeadline,
        server_memory::{ServedControlGroup, ServedFigure, ServerMemory},
        status_request::STATUS_WAIT_BUDGET,
    },
    expand_placeholders,
    node_record::table_rows,
};

/// How often a node that shows no reading of another one yet is asked again.
const POLL_INTERVAL: Duration = Duration::from_millis(200);

/// Unix seconds as Prometheus carries them, an `f64`, are exact to about a quarter of a
/// microsecond at this century's dates.
const SECONDS_PRECISION: f64 = 1e-6;

/// Has the server of a node report its RAM, and no control group that limits memory, from the
/// node's next start.
#[given(expr = "the server of node {string} has {word} of RAM with {word} available")]
fn given_server_has_ram(
    world: &mut ScenarioWorld,
    node_id: String,
    total: String,
    available: String,
) {
    let total = std::num::NonZeroU64::new(size(&total)).assured("a server has RAM");
    let memory = ServerMemory::with_ram(total, size(&available))
        .assured("the scenario host has room for a few small files");
    report_server_memory(world, &node_id, memory);
}

/// Has the server of a node report neither its RAM nor any control group from the node's next
/// start, as a platform without either does.
#[given(expr = "node {string} reports no memory")]
fn given_node_reports_no_memory(world: &mut ScenarioWorld, node_id: String) {
    let memory =
        ServerMemory::not_reported().assured("the scenario host has room for an empty directory");
    report_server_memory(world, &node_id, memory);
}

/// Runs a node in a control group whose limits, and those of the groups around it, the table gives.
/// A running node finds them at its next reading. A size is written like `8GiB`, a limit that is
/// not set as `none`, and a figure whose file the kernel refuses to read out as `unreadable`.
#[given(expr = "node {string} runs in control group {string} with these figures")]
#[when(expr = "node {string} runs in control group {string} with these figures")]
fn node_runs_in_control_group(
    world: &mut ScenarioWorld,
    node_id: String,
    own_group: String,
    #[step] step: &Step,
) {
    let node_id = expand_placeholders(world, &node_id);
    let mut groups = Vec::new();
    for row in table_rows(step, ["group", "limit", "used", "file cache"]) {
        let [path, limit, used, file_cache] = row;
        groups.push(ServedControlGroup {
            path: path.to_string(),
            limit: figure(limit),
            used: figure(used),
            file_cache: figure(file_cache),
        });
    }
    let memory = match world.cluster.as_ref() {
        Some(cluster) => cluster.server_memory(&node_id),
        None => world.cluster_config.server_memory.get(&node_id),
    };
    memory
        .assured("the scenario named the RAM of the node's server first")
        .serve_control_groups(&own_group, &groups)
        .assured("the scenario host has room for a few small files");
}

/// Asks every node for the memory of every node, and every metrics endpoint for its own node's. A
/// reading belongs to the run whose record the inspection shows beside it, and was taken after the
/// question was sent and before its answer arrived.
#[then("every node shows the memory of every node as its current run reads it when asked")]
async fn every_node_shows_current_readings(world: &mut ScenarioWorld) {
    let nodes = world.cluster().node_ids();
    for reader in &nodes {
        let incarnation = wait_for_current_readings(world, reader, &nodes).await;
        scraped_when_asked(world, reader, incarnation.to_string()).await;
    }
}

/// Asks `reader` until it shows a reading of every node, and returns the run of `reader` that
/// answered. A node that has not met a restarted one yet shows why it has no reading of it, and is
/// asked again. Every reading it does show has to be right the first time.
async fn wait_for_current_readings(
    world: &ScenarioWorld,
    reader: &str,
    nodes: &[String],
) -> ClusterNodeIncarnation {
    let observation = PhaseDeadline::after(STATUS_WAIT_BUDGET);
    loop {
        nervix_primitives::task::consume_budget().await;
        let asked = Timestamp::now();
        let inspection = inspect_nodes(world, reader).await;
        let answered = Timestamp::now();
        let mut own_run = None;
        let mut shown = Vec::new();
        let mut without_reading = Vec::new();
        for row in &inspection.nodes {
            let record = row
                .record
                .as_ref()
                .assured("every member announced its record before the cluster was ready");
            if row.name.as_str() == reader {
                own_run = Some(record.incarnation);
            }
            let Some(InspectedNodeMemory::Reported(reading)) = &row.memory else {
                without_reading.push(format!("{}: {:?}", row.name, row.memory));
                continue;
            };
            assert_eq!(
                reading.incarnation, record.incarnation,
                "{reader} shows the run that took the reading of {}",
                row.name
            );
            assert!(
                asked <= reading.observed_at && reading.observed_at <= answered,
                "{reader} asked for the memory of {} at {asked}, was answered at {answered} and \
                 shows a reading of {}",
                row.name,
                reading.observed_at
            );
            shown.push(row.name.as_str());
        }
        if without_reading.is_empty() {
            assert_eq!(shown, nodes, "{reader} shows a reading of every node");
            return own_run.assured("a node lists itself among the nodes");
        }
        assert!(
            !observation.has_passed(),
            "{reader} shows no reading of {without_reading:?} within {STATUS_WAIT_BUDGET:?}"
        );
        observation.pause(POLL_INTERVAL).await;
    }
}

/// Scrapes `node`, whose current run is `incarnation`, and checks which run took the reading the
/// scrape exposes, and when.
async fn scraped_when_asked(world: &ScenarioWorld, node: &str, incarnation: String) {
    let seconds = || -> f64 {
        let nanos: f64 = Timestamp::now().unix_nanos().approx_into();
        nanos / 1e9
    };
    let asked = seconds();
    let read_at = world
        .cluster()
        .read_observability_metric(
            node,
            "nervix_physical_memory_reading_timestamp_seconds",
            &[
                format!("physical_node_id=\"{node}\""),
                format!("incarnation=\"{incarnation}\""),
            ],
        )
        .await
        .assured("a scrape exposes the reading its node's current run took for it");
    let answered = seconds();
    assert!(
        asked - SECONDS_PRECISION <= read_at && read_at <= answered + SECONDS_PRECISION,
        "{node} was scraped at {asked}, answered at {answered} and exposes a reading of {read_at}"
    );
}

/// The typed answer of `reader` to `SHOW NODES`.
async fn inspect_nodes(world: &ScenarioWorld, reader: &str) -> NodeInspection {
    let mut session = world
        .cluster()
        .open_session(reader, "")
        .await
        .assured("a member serves sessions");
    let outcome = session
        .run_command_result("SHOW NODES;")
        .await
        .assured("a member answers the command");
    let outcome = nervix_client_core::CommandOutcome::from(outcome);
    assert!(
        outcome.succeeded(),
        "{reader} refused SHOW NODES: {}",
        outcome.message
    );
    *outcome
        .node_inspection
        .assured("the command's outcome carries its typed result")
}

fn report_server_memory(world: &mut ScenarioWorld, node_id: &str, memory: ServerMemory) {
    let node_id = expand_placeholders(world, node_id);
    match world.cluster.as_mut() {
        Some(cluster) => cluster.report_server_memory(&node_id, memory),
        None => {
            world.cluster_config.server_memory.insert(node_id, memory);
        }
    }
}

fn figure(text: &str) -> ServedFigure {
    match text {
        "none" => ServedFigure::NoLimit,
        "unreadable" => ServedFigure::Unreadable,
        bytes => ServedFigure::Bytes(size(bytes)),
    }
}

fn size(text: &str) -> u64 {
    text.parse::<ByteUnit>()
        .assured("a size is written like 8GiB")
        .as_u64()
}
