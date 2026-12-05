//! Public proofs that a stop waits for every unit of work it ends, however long the unit takes,
//! and that an enforced stop ends its units at once, outside the product layer order.
//!
//! Layer: test harness.
//! - **Owns.** The stop delays a scenario arms on the tasks of one processor or relay of its
//!   domain, on every node.
//! - **Depends on.** The scenario's fault injector, placeholders and domain.
//! - **Must not know.** What a task does at its stop, or how the stop waits for it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the public scenario boundary declared above")
)]

use std::str::FromStr as _;

use cucumber::{given, when};
use meticulous::ResultExt as _;
use nervix_models::{DomainName, DomainNodeRef, ModelKind, ModelName, parse_duration_text};

use super::{ScenarioWorld, expand_placeholders};

/// The entity of the scenario's domain of `kind` named `name`.
fn domain_entity(world: &ScenarioWorld, kind: ModelKind, name: &str) -> DomainNodeRef {
    let domain = DomainName::try_from(world.domain.as_str())
        .assured("the scenario domain is an identifier-shaped name");
    let name = ModelName::try_from(expand_placeholders(world, name).as_str())
        .assured("the scenario names its entity validly");
    DomainNodeRef::node_in(domain, kind, name)
}

fn step_duration(text: &str) -> std::time::Duration {
    parse_duration_text(text).assured("the step names a valid duration")
}

#[given(expr = "every branch of {word} {string} takes {string} to finish its stop")]
#[when(expr = "every branch of {word} {string} takes {string} to finish its stop")]
async fn given_processor_branches_take_long_to_finish_their_stop(
    world: &mut ScenarioWorld,
    kind: String,
    processor: String,
    delay: String,
) {
    let Ok(kind) = ModelKind::from_str(&kind) else {
        panic!("'{kind}' is not a model kind");
    };
    let processor = domain_entity(world, kind, &processor);
    world
        .fault_injection
        .delay_processor_branch_finish(processor, step_duration(&delay));
}

#[given(expr = "every owner task of relay {string} takes {string} to end its stop")]
#[when(expr = "every owner task of relay {string} takes {string} to end its stop")]
async fn given_relay_owner_tasks_take_long_to_end_their_stop(
    world: &mut ScenarioWorld,
    relay: String,
    delay: String,
) {
    let relay = domain_entity(world, ModelKind::Relay, &relay);
    world
        .fault_injection
        .delay_relay_owner_end(relay, step_duration(&delay));
}

#[given(expr = "every state task of relay {string} takes {string} to end its stop")]
#[when(expr = "every state task of relay {string} takes {string} to end its stop")]
async fn given_relay_state_tasks_take_long_to_end_their_stop(
    world: &mut ScenarioWorld,
    relay: String,
    delay: String,
) {
    let relay = domain_entity(world, ModelKind::Relay, &relay);
    world
        .fault_injection
        .delay_relay_state_end(relay, step_duration(&delay));
}
