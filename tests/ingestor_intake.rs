//! Holds an ingestor between what it read and its intake.
//!
//! Layer: test harness.
//! - **Owns.** The steps that pause an ingestor's loop once it read input, before its host takes any
//!   of it in, and the release of that pause.
//! - **Depends on.** The scenario world and its typed fault-injection probes.
//! - **Must not know.** Connectors, quiesce decisions, or what a drain waits for.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "holds a scenario's ingestor between its read and its intake"
    )
)]

use std::time::Duration;

use cucumber::{given, then, when};

use crate::ScenarioWorld;

#[given(expr = "ingestor {string} pauses before it takes in what it reads next")]
fn ingestor_pauses_before_intake(world: &mut ScenarioWorld, ingestor: String) {
    let ingestor = world.ingestor_dispatch_ref(&ingestor);
    world.fault_injection.pause_ingestor_intake(ingestor);
}

#[then(expr = "ingestor {string} reaches the intake pause")]
async fn ingestor_reaches_the_intake_pause(world: &mut ScenarioWorld, ingestor: String) {
    let ingestor = world.ingestor_dispatch_ref(&ingestor);
    let reached = nervix_primitives::time::timeout(
        Duration::from_secs(30),
        world
            .fault_injection
            .wait_for_ingestor_intake_pause(&ingestor),
    )
    .await;
    assert!(
        reached.is_ok(),
        "the scenario's ingestor read nothing within thirty seconds"
    );
}

#[when(expr = "ingestor {string} leaves the intake pause")]
fn ingestor_leaves_the_intake_pause(world: &mut ScenarioWorld, ingestor: String) {
    let ingestor = world.ingestor_dispatch_ref(&ingestor);
    world
        .fault_injection
        .release_ingestor_intake_pause(&ingestor);
}
