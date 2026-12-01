//! Scenario controls over the memory of one class of one node's executor.
//!
//! Outside the layer order: a harness module.
//! - **Owns.** Holding a node's memory of a class so that a later charge waits for room, returning
//!   it, and observing that a charge waits for room or that a node's whole class is free to take.
//! - **Depends on.** The scenario's fault injector, the nodes' executors and the node an inspection
//!   client reads through.
//! - **Must not know.** Which product work takes the memory, or in which order it takes classes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "controls testing-only holds of a node's executor memory"
    )
)]

use std::time::Duration;

use cucumber::{then, when};
use meticulous::ResultExt as _;
use nervix_execution::MemoryClass;
use nervix_models::{ClusterNodeName, parse_duration_text};
use nervix_primitives::time::{sleep, timeout};

use crate::{
    ScenarioWorld, common::cluster::node_name, expand_placeholders,
    materialized_state_inspection::reading_node,
};

/// The class a step names by its executor name, written with hyphens.
fn memory_class(name: &str) -> MemoryClass {
    for class in [
        MemoryClass::Bulk,
        MemoryClass::StateRead,
        MemoryClass::RestoreMetadata,
    ] {
        if class.as_str().replace('_', "-") == name {
            return class;
        }
    }
    panic!("a scenario holds bulk, state-read or restore-metadata memory, not '{name}'");
}

/// The node `node` names in a step, after its placeholders.
fn named_node(world: &ScenarioWorld, node: &str) -> ClusterNodeName {
    node_name(&expand_placeholders(world, node))
}

/// Hold every byte of `node`'s memory of `class` but `room`, so a charge that needs more room than
/// that waits until the scenario releases the hold.
fn keep_only_free(world: &ScenarioWorld, node: &ClusterNodeName, class: &str, room: &str) {
    let room = expand_placeholders(world, room)
        .parse::<u64>()
        .unwrap_or_else(|error| panic!("the free {class} memory '{room}' must be bytes: {error}"));
    world
        .fault_injection
        .hold_memory_leaving_room_on(node, memory_class(class), room);
}

/// Wait until a charge waits for room in `class` on `node`. A charge that waits for room takes every
/// byte its class has free, so the bytes the scenario left free are gone while one waits.
async fn until_a_charge_waits(
    world: &ScenarioWorld,
    node: &ClusterNodeName,
    class: &str,
    within: &str,
) {
    let bound = parse_duration_text(within).assured("the scenario names a valid bound");
    let executor = world.fault_injection.executor_on(node);
    let memory = memory_class(class);
    timeout(bound, async {
        while executor.memory(memory).available_bytes() != 0 {
            nervix_primitives::task::consume_budget().await;
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("no charge waited for {class} memory on '{node}' within {within}"));
}

/// Take the whole `class` of `node` within `within`, and return it. Work that holds part of the class
/// while it waits for something the scenario holds keeps the class from ever being free whole.
async fn grant_whole_class(
    world: &ScenarioWorld,
    node: &ClusterNodeName,
    class: &str,
    within: &str,
) {
    let bound = parse_duration_text(within).assured("the scenario names a valid bound");
    let executor = world.fault_injection.executor_on(node);
    let memory = memory_class(class);
    let capacity = executor.memory(memory).capacity_bytes;
    let granted = timeout(bound, executor.reserve(memory, capacity))
        .await
        .unwrap_or_else(|_| {
            panic!(
                "'{node}' did not grant its whole {class} memory within {within}: other work \
                 holds {} bytes of it",
                executor.memory(memory).reserved_bytes
            )
        });
    let whole = granted.assured("a running node grants a charge of a whole class once it is free");
    drop(whole);
}

#[when(expr = "{word} memory on node {string} keeps only {string} bytes free")]
fn when_node_memory_keeps_only_free(
    world: &mut ScenarioWorld,
    class: String,
    node: String,
    room: String,
) {
    let node = named_node(world, &node);
    keep_only_free(world, &node, &class, &room);
}

#[when(expr = "{word} memory on node {string} is released")]
fn when_node_memory_is_released(world: &mut ScenarioWorld, class: String, node: String) {
    let node = named_node(world, &node);
    world
        .fault_injection
        .release_memory_on(&node, memory_class(&class));
}

#[then(expr = "within {string} a charge waits for {word} memory on node {string}")]
async fn then_charge_waits_on_node(
    world: &mut ScenarioWorld,
    within: String,
    class: String,
    node: String,
) {
    let node = named_node(world, &node);
    until_a_charge_waits(world, &node, &class, &within).await;
}

#[then(expr = "within {string} node {string} grants its whole {word} memory")]
async fn then_node_grants_whole_class(
    world: &mut ScenarioWorld,
    within: String,
    node: String,
    class: String,
) {
    let node = named_node(world, &node);
    grant_whole_class(world, &node, &class, &within).await;
}

/// Hold memory on the node the inspection client reads through, so work it does there for a read
/// finds no room until the scenario releases it.
#[when(expr = "{word} memory on the reading node keeps only {string} bytes free")]
fn when_reading_node_memory_keeps_only_free(
    world: &mut ScenarioWorld,
    class: String,
    room: String,
) {
    let node = reading_node(world);
    keep_only_free(world, &node, &class, &room);
}

#[when(expr = "{word} memory on the reading node is released")]
fn when_reading_node_memory_is_released(world: &mut ScenarioWorld, class: String) {
    let node = reading_node(world);
    world
        .fault_injection
        .release_memory_on(&node, memory_class(&class));
}

#[then(expr = "within {string} a charge waits for {word} memory on the reading node")]
async fn then_charge_waits_on_reading_node(
    world: &mut ScenarioWorld,
    within: String,
    class: String,
) {
    let node = reading_node(world);
    until_a_charge_waits(world, &node, &class, &within).await;
}

#[then(expr = "within {string} the reading node grants its whole {word} memory")]
async fn then_reading_node_grants_whole_class(
    world: &mut ScenarioWorld,
    within: String,
    class: String,
) {
    let node = reading_node(world);
    grant_whole_class(world, &node, &class, &within).await;
}
