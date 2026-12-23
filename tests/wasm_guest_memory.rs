//! Layer: harness.
//! Owns: bounded public assertions for the memory a WASM processor's guests hold, as
//! `DESCRIBE WASM PROCESSOR` reports it.
//! Depends on: the scenario cluster and its public command transport.
//! Must not know: the WASM host, its resource limiter or how a node counts a guest's bytes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "observes WASM guests through public sessions")
)]

use std::time::Duration;

use cucumber::then;
use meticulous::ResultExt as _;
use nervix_primitives::task::consume_budget;

use crate::{
    ScenarioWorld, common::phase_deadline::PhaseDeadline, expand_placeholders,
    run_plexus_commands_on_node,
};

/// The sum of the counts `output` reports on every line that starts with `label`: one line for each
/// execution unit of the processor.
fn reported_total(output: &str, label: &str) -> Option<u64> {
    let mut total = None::<u64>;
    for line in output.lines() {
        let Some(value) = line.trim().strip_prefix(label) else {
            continue;
        };
        let value = value.parse::<u64>().ok()?;
        let sum = total.unwrap_or(0).checked_add(value)?;
        total = Some(sum);
    }
    total
}

/// Waits until every node's `DESCRIBE WASM PROCESSOR` reports, across the processor's units, `guests`
/// live branch guests that hold from `least` to `most` bytes of linear memory and table together.
#[then(
    expr = "within {string} every node describes wasm processor {string} with {int} guests \
            holding from {int} to {int} bytes"
)]
async fn every_node_describes_wasm_guests(
    world: &mut ScenarioWorld,
    within: String,
    processor: String,
    guests: u64,
    least: u64,
    most: u64,
) {
    let duration = nervix_models::parse_duration_text(&within)
        .assured("the scenario declares a valid duration");
    let processor = expand_placeholders(world, &processor);
    let command = format!("DESCRIBE WASM PROCESSOR {processor};");
    let nodes = world.cluster().node_ids();
    for node in nodes {
        let deadline = PhaseDeadline::after(duration);
        let mut last = String::new();
        let mut described = false;
        while !described && !deadline.has_passed() {
            consume_budget().await;
            match run_plexus_commands_on_node(world, &node, &command).await {
                Ok(output) => {
                    let bytes = reported_total(&output, "guest bytes: ");
                    described = reported_total(&output, "guests: ") == Some(guests)
                        && bytes.is_some_and(|bytes| (least..=most).contains(&bytes));
                    last = output;
                }
                Err(error) => last = error,
            }
            if !described {
                deadline.pause(Duration::from_millis(50)).await;
            }
        }
        assert!(
            described,
            "node {node} did not describe wasm processor {processor} with {guests} guests holding \
             from {least} to {most} bytes: {last}"
        );
    }
}
