//! Scenario controls over the memory of one class of one node's executor.
//!
//! Outside the layer order: a harness module.
//! - **Owns.** Holding a node's memory of a class so that a later charge waits for room, returning
//!   it, asking for a node's whole class beside the work that holds part of it, and observing that a
//!   charge waits for room or that a node's whole class is free to take.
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
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::{Charge, DataKind, Executor, MemoryClass};
use nervix_models::{ClusterNodeName, parse_duration_text};
use nervix_primitives::{
    task::{AbortOnDropHandle, spawn},
    time::{sleep, timeout},
};

use crate::{
    ScenarioWorld, common::cluster::node_name, expand_placeholders,
    materialized_state_inspection::reading_node,
};

/// A charge of one node's whole class that a scenario asked for, as an operation that needs all of
/// it does. The node grants it once the work that held part of the class gave everything back, and
/// it is returned at once.
#[derive(Debug)]
pub(crate) struct WholeClassRequest {
    node: ClusterNodeName,
    class: Charge,
    granted: AbortOnDropHandle<()>,
}

/// The reservation a scenario names.
pub(crate) fn memory_class(name: &str) -> Charge {
    match name {
        "state-read" => MemoryClass::StateRead.into(),
        "commands" => MemoryClass::Commands.into(),
        "data" => DataKind::Source.into(),
        "transfer" => DataKind::Transfer.into(),
        "completion" => DataKind::Completion.into(),
        "quiesce" => DataKind::Quiesce.into(),
        "emitting" => DataKind::Emitting.into(),
        _ => panic!("unknown memory reservation '{name}' in scenario"),
    }
}

fn is_waiting(executor: &Executor, charge: Charge) -> bool {
    match charge {
        Charge::Class(class) => executor.memory(class).available_bytes() == 0,
        Charge::Data(kind) => executor.data_memory().waiting_of(kind) != 0,
    }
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
        while !is_waiting(&executor, memory) {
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
    let capacity = executor.budget_capacity(memory);
    let granted = timeout(bound, executor.reserve(memory, capacity))
        .await
        .unwrap_or_else(|_| {
            panic!(
                "'{node}' did not grant its whole {class} memory within {within}: other work \
                 holds {} bytes of it",
                executor.reserved(memory)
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

/// Ask for the whole `class` of `node` beside the work that holds part of it. The charge takes every
/// byte the class has free and waits for the rest, so a charge asked for after it waits behind it.
#[when(expr = "the whole {word} memory of node {string} is asked for")]
async fn when_whole_class_is_asked_for(world: &mut ScenarioWorld, class: String, node: String) {
    let node = named_node(world, &node);
    let memory = memory_class(&class);
    let executor = world.fault_injection.executor_on(&node);
    let capacity = executor.budget_capacity(memory);
    let asking = executor.clone();
    let granted = AbortOnDropHandle::new(spawn(async move {
        let whole = asking
            .reserve(memory, capacity)
            .await
            .assured("a running node grants a charge of a whole class once it is free");
        drop(whole);
    }));
    until_a_charge_waits(world, &node, &class, "30s").await;
    assert!(
        !granted.is_finished(),
        "other work holds part of the {class} memory of '{node}'"
    );
    world.whole_class_request = Some(WholeClassRequest {
        node,
        class: memory,
        granted,
    });
}

#[then(expr = "within {string} node {string} grants the {word} memory it was asked for")]
async fn then_whole_class_is_granted(
    world: &mut ScenarioWorld,
    within: String,
    node: String,
    class: String,
) {
    let bound = parse_duration_text(&within).assured("the scenario names a valid bound");
    let node = named_node(world, &node);
    let request = world
        .whole_class_request
        .take()
        .assured("a preceding step asked for a whole class");
    assert_eq!(
        request.node, node,
        "the class was asked for on another node"
    );
    assert_eq!(
        request.class,
        memory_class(&class),
        "another class was asked for"
    );
    let executor = world.fault_injection.executor_on(&node);
    timeout(bound, request.granted)
        .await
        .unwrap_or_else(|_| {
            panic!(
                "'{node}' did not grant its whole {class} memory within {within}: other work \
                 holds part of it ({:?})",
                executor.reserved(request.class)
            )
        })
        .assured("the task that asks for the class does not panic");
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

/// A charge waits for `class` on one of the cluster's nodes, where the scenario does not fix which
/// node runs the work.
#[then(expr = "within {string} a charge waits for {word} memory on some node")]
async fn then_charge_waits_on_some_node(world: &mut ScenarioWorld, within: String, class: String) {
    let bound = parse_duration_text(&within).assured("the scenario names a valid bound");
    let memory = memory_class(&class);
    let executors = world
        .cluster()
        .node_ids()
        .into_iter()
        .map(|node_id| {
            world
                .fault_injection
                .executor_on(&crate::common::cluster::node_name(&node_id))
        })
        .collect::<Vec<_>>();
    timeout(bound, async {
        while executors
            .iter()
            .all(|executor| !is_waiting(executor, memory))
        {
            nervix_primitives::task::consume_budget().await;
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("no charge waited for {class} memory on any node within {within}"));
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

#[then(expr = "within {string} every node has returned its {word} extra")]
async fn every_node_returns_extra(world: &mut ScenarioWorld, within: String, kind: String) {
    let extra = memory_class(&kind)
        .data_kind()
        .and_then(DataKind::extra)
        .assured("the scenario names a kind with a Data extra");
    let executors = world
        .cluster()
        .node_ids()
        .into_iter()
        .map(|node| world.fault_injection.executor_on(&node_name(&node)))
        .collect::<Vec<_>>();
    let bound = parse_duration_text(&within).assured("the scenario names a valid bound");
    timeout(bound, async {
        while executors
            .iter()
            .any(|executor| executor.data_memory().extra_used(extra) != 0)
        {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("a node still used the {kind} extra after {within}"));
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
