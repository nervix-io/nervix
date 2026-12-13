//! Scenario readings of the memory a node's graphs hold, as each surface that shows it reports it.
//!
//! Outside the layer order: a harness module.
//! - **Owns.** Reading a node's held memory, its total or one line of its breakdown, from the node's
//!   metrics, from `DESCRIBE CLUSTER` and from `SHOW NODES` asked of any node, and waiting until it
//!   lies within a stated range or the total holds nothing beside the relay channel watermarks the
//!   node retains.
//! - **Depends on.** The scenario cluster's metrics endpoints and the Plexus commands it runs on a
//!   node.
//! - **Must not know.** Which holder holds what, or how a node counts a buffer that batches share.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "reads the held memory a scenario's nodes report")
)]

use std::{ops::RangeInclusive, time::Duration};

use cucumber::then;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_approx_into::CheckedApproxInto as _;
use nervix_primitives::time::{Instant, sleep};

use crate::{
    ScenarioWorld, cluster_description_block, expand_placeholders, run_plexus_commands_on_node,
};

/// How long a node may take to report what a step expects: the figures change as soon as a holder
/// takes or gives back a batch, so this only covers the batch reaching its holder.
const SETTLE: Duration = Duration::from_secs(30);
const POLL: Duration = Duration::from_millis(200);

/// The total, or one kind of holder, as a step names it.
fn figure_name(world: &ScenarioWorld, figure: &str) -> String {
    let figure = expand_placeholders(world, figure);
    assert!(
        figure == "total"
            || nervix_models::HeldMemoryHolder::ALL
                .iter()
                .any(|holder| holder.as_str() == figure),
        "a step reads the total or one kind of holder, not '{figure}'"
    );
    figure
}

/// Whether the metric of `figure` on `node` lies in `range`, or the value it reports instead.
async fn metric_figure(
    world: &ScenarioWorld,
    node: &str,
    figure: &str,
    range: RangeInclusive<u32>,
) -> Result<Option<String>, String> {
    let (metric, labels) = if figure == "total" {
        ("nervix_held_memory_bytes", Vec::new())
    } else {
        (
            "nervix_held_memory_by_holder_bytes",
            vec![format!("holder=\"{figure}\"")],
        )
    };
    let value = world
        .cluster()
        .read_observability_metric(node, metric, &labels)
        .await
        .map_err(|error| format!("{metric} {labels:?} on {node}: {error}"))?;
    if value.fract() != 0.0 {
        return Err(format!(
            "{metric} {labels:?} on {node} is not a count of bytes: {value}"
        ));
    }
    if f64::from(*range.start()) <= value && value <= f64::from(*range.end()) {
        return Ok(None);
    }
    Ok(Some(format!("{node} reports {value}")))
}

/// What `node`'s total holds for the relay channel watermarks it retains. A node keeps one for each
/// channel its peers opened until the channel's retention passes, long after the last delivery:
/// that bookkeeping counts in the node's total and in no holder's line.
async fn retained_watermark_bytes(world: &ScenarioWorld, node: &str) -> Result<u64, String> {
    let metric = "nervix_interconnect_relay_channel_watermarks";
    let count = world
        .cluster()
        .read_observability_metric(node, metric, &[])
        .await
        .map_err(|error| format!("{metric} on {node}: {error}"))?;
    if count.fract() != 0.0 {
        return Err(format!("{metric} on {node} is not a count: {count}"));
    }
    let Some(count) = count.checked_approx_into::<u64>() else {
        return Err(format!("{metric} on {node} is not a count: {count}"));
    };
    count
        .checked_mul(nervix_interconnect::relay_channel_watermark_bytes())
        .ok_or_else(|| format!("{count} watermarks on {node} overflow a byte count"))
}

/// Whether the total `node` reports, `bytes`, is exactly what its retained watermarks hold.
fn only_watermarks(node: &str, bytes: u64, watermarks: u64) -> Option<String> {
    if bytes == watermarks {
        return None;
    }
    Some(format!(
        "{node} holds {bytes} bytes, its retained relay channel watermarks {watermarks}"
    ))
}

/// Whether `bytes` a reply shows for `node` lie in `range`, or what it shows instead.
fn bytes_within(node: &str, bytes: u64, range: &RangeInclusive<u32>) -> Option<String> {
    let range = u64::from(*range.start())..=u64::from(*range.end());
    if range.contains(&bytes) {
        None
    } else {
        Some(format!("{node} shows {bytes}"))
    }
}

/// The value of `figure` on a `held memory:` line, or why the line holds none.
fn line_figure(line: &str, figure: &str) -> Result<u64, String> {
    let Some(figures) = line.trim_start().strip_prefix("held memory: ") else {
        return Err(format!("'{line}' is not a held memory line"));
    };
    let prefix = format!("{figure}=");
    figures
        .split(' ')
        .find_map(|field| field.strip_prefix(&prefix))
        .ok_or_else(|| format!("'{line}' shows no {figure}"))?
        .parse::<u64>()
        .map_err(|error| format!("'{line}' shows {figure} that is not bytes: {error}"))
}

/// The held memory line of `node`'s block in a `DESCRIBE CLUSTER` reply.
fn described_figure(description: &str, node: &str, figure: &str) -> Result<u64, String> {
    let block = cluster_description_block(description, node);
    let line = block
        .iter()
        .find(|line| line.trim_start().starts_with("held memory:"))
        .ok_or_else(|| format!("DESCRIBE CLUSTER shows no held memory for {node}"))?;
    line_figure(line, figure)
}

/// The held memory line of `node`'s block in a `SHOW NODES` reply, whose blocks open with the node's
/// name and its liveness and go on indented.
fn shown_figure(inspection: &str, node: &str, figure: &str) -> Result<u64, String> {
    let header = format!("{node} live=");
    let mut inside = false;
    for line in inspection.lines() {
        if !line.starts_with("  ") {
            inside = line.starts_with(&header);
            continue;
        }
        if inside && line.trim_start().starts_with("held memory:") {
            return line_figure(line, figure);
        }
    }
    Err(format!("SHOW NODES shows no held memory for {node}"))
}

/// Wait until `read` finds every node's reading within its range: `Ok(None)` when it lies within,
/// `Ok(Some(_))` with the reading when it does not, and `Err` when the reading failed.
async fn until_within<F, Fut>(what: &str, nodes: &[String], read: F)
where
    F: Fn(String) -> Fut,
    Fut: Future<Output = Result<Option<String>, String>>,
{
    let deadline = Instant::now() + SETTLE;
    loop {
        nervix_primitives::task::consume_budget().await;
        let mut unmet = Vec::new();
        for node in nodes {
            match read(node.clone()).await {
                Ok(None) => {}
                Ok(Some(reading)) => unmet.push(reading),
                Err(error) => unmet.push(error),
            }
        }
        if unmet.is_empty() {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{what} did not settle within {SETTLE:?}: {}",
            unmet.join("; ")
        );
        sleep(POLL).await;
    }
}

/// The scenario's nodes but `excluded`, after their placeholders.
fn nodes_but(world: &ScenarioWorld, excluded: Option<&str>) -> Vec<String> {
    let excluded = excluded.map(|node| expand_placeholders(world, node));
    world
        .cluster()
        .node_ids()
        .into_iter()
        .filter(|node| Some(node) != excluded.as_ref())
        .collect()
}

async fn metric_within(
    world: &ScenarioWorld,
    nodes: Vec<String>,
    figure: &str,
    low: u32,
    high: u32,
) {
    let figure = figure_name(world, figure);
    let what = format!("the held memory metric '{figure}' between {low} and {high} bytes");
    until_within(&what, &nodes, |node| {
        let figure = figure.clone();
        async move { metric_figure(world, &node, &figure, low..=high).await }
    })
    .await;
}

async fn described_within(
    world: &ScenarioWorld,
    reader: &str,
    nodes: Vec<String>,
    figure: &str,
    low: u32,
    high: u32,
) {
    let reader = expand_placeholders(world, reader);
    let figure = figure_name(world, figure);
    let what = format!(
        "the held memory '{figure}' DESCRIBE CLUSTER shows on {reader} between {low} and {high} \
         bytes"
    );
    until_within(&what, &nodes, |node| {
        let (reader, figure) = (reader.clone(), figure.clone());
        async move {
            let description = run_plexus_commands_on_node(world, &reader, "DESCRIBE CLUSTER;")
                .await
                .map_err(|error| format!("DESCRIBE CLUSTER on {reader} failed: {error}"))?;
            let bytes = described_figure(&description, &node, &figure)
                .map_err(|error| format!("{error}\n{description}"))?;
            Ok(bytes_within(&node, bytes, &(low..=high)))
        }
    })
    .await;
}

async fn shown_within(
    world: &ScenarioWorld,
    reader: &str,
    nodes: Vec<String>,
    figure: &str,
    low: u32,
    high: u32,
) {
    let reader = expand_placeholders(world, reader);
    let figure = figure_name(world, figure);
    let what = format!(
        "the held memory '{figure}' SHOW NODES shows on {reader} between {low} and {high} bytes"
    );
    until_within(&what, &nodes, |node| {
        let (reader, figure) = (reader.clone(), figure.clone());
        async move {
            let inspection = run_plexus_commands_on_node(world, &reader, "SHOW NODES;")
                .await
                .map_err(|error| format!("SHOW NODES on {reader} failed: {error}"))?;
            let bytes = shown_figure(&inspection, &node, &figure)
                .map_err(|error| format!("{error}\n{inspection}"))?;
            Ok(bytes_within(&node, bytes, &(low..=high)))
        }
    })
    .await;
}

#[then(
    expr = "node {string} eventually reports held memory {string} between {int} and {int} bytes"
)]
async fn node_reports_held_memory(
    world: &mut ScenarioWorld,
    node: String,
    figure: String,
    low: u32,
    high: u32,
) {
    let node = expand_placeholders(world, &node);
    metric_within(world, vec![node], &figure, low, high).await;
}

/// Reads the metric of `figure` on `node` until `period` has passed, and fails on the first reading
/// outside its range: what a holder must not take while something else is paused.
#[then(
    expr = "node {string} keeps reporting held memory {string} between {int} and {int} bytes for \
            {string}"
)]
async fn node_keeps_reporting_held_memory(
    world: &mut ScenarioWorld,
    node: String,
    figure: String,
    low: u32,
    high: u32,
    period: String,
) {
    let node = expand_placeholders(world, &node);
    let figure = figure_name(world, &figure);
    let period = nervix_models::parse_duration_text(&period)
        .assured("the step names a valid observation period");
    let deadline = Instant::now() + period;
    loop {
        nervix_primitives::task::consume_budget().await;
        match metric_figure(world, &node, &figure, low..=high).await {
            Ok(None) => {}
            Ok(Some(reading)) => panic!(
                "the held memory metric '{figure}' left {low} to {high} bytes within {period:?}: \
                 {reading}"
            ),
            Err(error) => panic!("{error}"),
        }
        if Instant::now() >= deadline {
            return;
        }
        sleep(POLL).await;
    }
}

#[then(
    expr = "node {string} counts both owned copies of the request held by HTTP receiver {string}"
)]
async fn node_counts_the_pending_request(
    world: &mut ScenarioWorld,
    node: String,
    receiver: String,
) {
    let node = expand_placeholders(world, &node);
    let receiver = expand_placeholders(world, &receiver);
    let captured = crate::http_receiver(world, &receiver).captured();
    let [request] = captured.as_slice() else {
        panic!(
            "the receiver should hold one request, got {}",
            captured.len()
        );
    };
    assert!(
        !request.body.is_empty(),
        "the request carries an encoded body"
    );
    // The host keeps the prepared bytes for retry, and the current HTTP export owns an
    // independent copy of those bytes until it has an answer.
    let bytes = u32::try_from(request.body.len())
        .assured("the fixture sends one log record in a request bounded by 1 MiB")
        .checked_mul(2)
        .assured("two copies of a request bounded by 1 MiB fit u32");
    metric_within(world, vec![node.clone()], "emitters", bytes, u32::MAX).await;
    metric_within(world, vec![node], "total", bytes, u32::MAX).await;
}

/// Waits until every node's total holds nothing but the relay channel watermarks it retains: every
/// batch, reservation and line it held for the scenario's work is given back.
#[then(
    expr = "every node eventually holds nothing in its total but the relay channel watermarks it \
            retains"
)]
async fn every_node_holds_only_watermarks(world: &mut ScenarioWorld) {
    let nodes = nodes_but(world, None);
    let world = &*world;
    until_within(
        "the held memory metric 'total' holding only retained watermarks",
        &nodes,
        |node| async move {
            let watermarks = retained_watermark_bytes(world, &node).await?;
            let total = world
                .cluster()
                .read_observability_metric(&node, "nervix_held_memory_bytes", &[])
                .await
                .map_err(|error| format!("nervix_held_memory_bytes on {node}: {error}"))?;
            let Some(total) = total.checked_approx_into::<u64>() else {
                return Err(format!(
                    "nervix_held_memory_bytes on {node} is not a count: {total}"
                ));
            };
            Ok(only_watermarks(&node, total, watermarks))
        },
    )
    .await;
}

/// The same, as `DESCRIBE CLUSTER` or `SHOW NODES` asked of `reader` shows every node's total.
#[then(
    expr = "node {string} eventually {word} every node holding nothing in its total but the relay \
            channel watermarks it retains"
)]
async fn every_node_shown_holding_only_watermarks(
    world: &mut ScenarioWorld,
    reader: String,
    surface: String,
) {
    let reader = expand_placeholders(world, &reader);
    let command = match surface.as_str() {
        "describes" => "DESCRIBE CLUSTER;",
        "shows" => "SHOW NODES;",
        _ => panic!("a node describes or shows the cluster, not '{surface}'"),
    };
    let nodes = nodes_but(world, None);
    let world = &*world;
    let what =
        format!("the held memory 'total' {command} shows on {reader} holding only watermarks");
    until_within(&what, &nodes, |node| {
        let reader = reader.clone();
        async move {
            let watermarks = retained_watermark_bytes(world, &node).await?;
            let reply = run_plexus_commands_on_node(world, &reader, command)
                .await
                .map_err(|error| format!("{command} on {reader} failed: {error}"))?;
            let total = if command == "SHOW NODES;" {
                shown_figure(&reply, &node, "total")
            } else {
                described_figure(&reply, &node, "total")
            }
            .map_err(|error| format!("{error}\n{reply}"))?;
            Ok(only_watermarks(&node, total, watermarks))
        }
    })
    .await;
}

#[then(expr = "every node eventually reports held memory {string} between {int} and {int} bytes")]
async fn every_node_reports_held_memory(
    world: &mut ScenarioWorld,
    figure: String,
    low: u32,
    high: u32,
) {
    let nodes = nodes_but(world, None);
    metric_within(world, nodes, &figure, low, high).await;
}

#[then(
    expr = "node {string} eventually describes node {string} holding {string} between {int} and \
            {int} bytes"
)]
async fn node_describes_held_memory(
    world: &mut ScenarioWorld,
    reader: String,
    node: String,
    figure: String,
    low: u32,
    high: u32,
) {
    let node = expand_placeholders(world, &node);
    described_within(world, &reader, vec![node], &figure, low, high).await;
}

#[then(
    expr = "node {string} eventually describes every node but {string} holding {string} between \
            {int} and {int} bytes"
)]
async fn node_describes_others_held_memory(
    world: &mut ScenarioWorld,
    reader: String,
    excluded: String,
    figure: String,
    low: u32,
    high: u32,
) {
    let nodes = nodes_but(world, Some(&excluded));
    described_within(world, &reader, nodes, &figure, low, high).await;
}

#[then(
    expr = "node {string} eventually describes every node holding {string} between {int} and \
            {int} bytes"
)]
async fn node_describes_every_held_memory(
    world: &mut ScenarioWorld,
    reader: String,
    figure: String,
    low: u32,
    high: u32,
) {
    let nodes = nodes_but(world, None);
    described_within(world, &reader, nodes, &figure, low, high).await;
}

#[then(
    expr = "node {string} eventually shows node {string} holding {string} between {int} and {int} \
            bytes"
)]
async fn node_shows_held_memory(
    world: &mut ScenarioWorld,
    reader: String,
    node: String,
    figure: String,
    low: u32,
    high: u32,
) {
    let node = expand_placeholders(world, &node);
    shown_within(world, &reader, vec![node], &figure, low, high).await;
}

#[then(
    expr = "node {string} eventually shows every node but {string} holding {string} between {int} \
            and {int} bytes"
)]
async fn node_shows_others_held_memory(
    world: &mut ScenarioWorld,
    reader: String,
    excluded: String,
    figure: String,
    low: u32,
    high: u32,
) {
    let nodes = nodes_but(world, Some(&excluded));
    shown_within(world, &reader, nodes, &figure, low, high).await;
}

#[then(
    expr = "node {string} eventually shows every node holding {string} between {int} and {int} \
            bytes"
)]
async fn node_shows_every_held_memory(
    world: &mut ScenarioWorld,
    reader: String,
    figure: String,
    low: u32,
    high: u32,
) {
    let nodes = nodes_but(world, None);
    shown_within(world, &reader, nodes, &figure, low, high).await;
}
