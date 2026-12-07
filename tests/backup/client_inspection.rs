//! Public restore progress while client inspection is held at its blocking dispatch.
//!
//! Layer: test harness.
//! - **Owns.** The client inspection boundary and the public restore outcome probe.
//! - **Depends on.** The command-pause registry and the scenario world.
//! - **Must not know.** Client validation or restore application implementation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use super::*;
use crate::common::cluster;

#[given(expr = "client inspection of domain {string} is held at its blocking dispatch")]
fn given_inspection_is_observed(world: &mut ScenarioWorld, domain: String) {
    let domain = DomainName::parse(&expand_placeholders(world, &domain)).assured("valid domain");
    world.fault_injection.observe_client_inspection_on(domain);
}

#[then(expr = "the restoring model batch pauses on node {string}")]
async fn then_restoring_model_batch_pauses(world: &mut ScenarioWorld, node: String) {
    let node = cluster::node_name(&expand_placeholders(world, &node));
    let fault = world.fault_injection.clone();
    let background = world
        .background_restore
        .as_mut()
        .assured("the public restore stream was started");
    nervix_primitives::time::timeout(Duration::from_secs(30), async {
        nervix_primitives::select! {
            () = fault.wait_for_command_admission_pause(&node) => {},
            ended = &mut background.task => panic!("restore ended before its model batch paused: {ended:?}"),
        }
    })
    .await
    .assured("the restoring batch reaches its admission pause");
}

#[then(expr = "client inspection of domain {string} reaches its blocking dispatch")]
async fn then_inspection_admission_is_polled(world: &mut ScenarioWorld, domain: String) {
    let domain = DomainName::parse(&expand_placeholders(world, &domain)).assured("valid domain");
    let fault = world.fault_injection.clone();
    let background = world
        .background_restore
        .as_mut()
        .assured("the public restore stream is active");
    nervix_primitives::time::timeout(Duration::from_secs(30), async {
        nervix_primitives::select! {
            biased;
            () = fault.wait_for_client_inspection_admission(&domain) => {},
            ended = &mut background.task => panic!("restore ended before inspecting its client: {ended:?}"),
        }
    })
    .await
    .assured("the inspector reaches its blocking dispatch");
}

#[when(expr = "client inspection of domain {string} is released")]
fn when_inspection_is_released(world: &mut ScenarioWorld, domain: String) {
    let domain = DomainName::parse(&expand_placeholders(world, &domain)).assured("valid domain");
    world
        .fault_injection
        .release_client_inspection_admission(&domain);
}
