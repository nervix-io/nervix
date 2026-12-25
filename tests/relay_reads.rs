//! Steps that keep a batch in its relay although its readers are there.
//!
//! Outside the layer order: a harness module.
//! - **Owns.** The wording of the holds a scenario puts on the readers of a domain's relays, and
//!   of their releases.
//! - **Depends on.** The scenario's shared fault injector and its placeholders.
//! - **Must not know.** How a relay stores a batch, how a reader takes one, or how a batch reaches
//!   another node.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "holds the readers of a scenario's relays")
)]

use cucumber::{given, when};

use crate::{ScenarioWorld, expand_placeholders};

#[given(expr = "relays of domain {string} hand nothing on")]
async fn relays_hand_nothing_on(world: &mut ScenarioWorld, domain: String) {
    let domain = expand_placeholders(world, &domain);
    world.fault_injection.hold_emitter_reads(&domain);
    world.fault_injection.hold_relay_forwards(&domain);
}

#[when(expr = "relays of domain {string} hand on what they hold")]
async fn relays_hand_on_what_they_hold(world: &mut ScenarioWorld, domain: String) {
    let domain = expand_placeholders(world, &domain);
    world.fault_injection.release_relay_forwards(&domain);
    world.fault_injection.release_emitter_reads(&domain);
}

#[given(expr = "emitters of domain {string} take nothing from their relays")]
async fn emitters_take_nothing_from_their_relays(world: &mut ScenarioWorld, domain: String) {
    let domain = expand_placeholders(world, &domain);
    world.fault_injection.hold_emitter_reads(&domain);
}

#[when(expr = "emitters of domain {string} take from their relays again")]
async fn emitters_take_from_their_relays_again(world: &mut ScenarioWorld, domain: String) {
    let domain = expand_placeholders(world, &domain);
    world.fault_injection.release_emitter_reads(&domain);
}
