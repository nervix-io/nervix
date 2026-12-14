//! Public checks of a Pulsar client's own receive limit: a broker that announces a larger maximum
//! message size than the client allows, and a message larger than the client allows.
//!
//! Outside the layer order: a scenario harness.
//! - **Owns.** Setting the maximum message size the scenario's Pulsar endpoint announces in its
//!   handshake, and publishing a message padded to a chosen size.
//! - **Depends on.** The stallable endpoint in front of the shared broker and the scenario
//!   cluster's Pulsar producer.
//! - **Must not know.** The connector, its driver or how a connection or a frame is refused.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns public Pulsar frame limit observations")
)]

use super::*;

fn stallable<'a>(world: &'a ScenarioWorld, name: &str) -> &'a StallableTcpProxy {
    world
        .stallable_tcp_proxies
        .get(name)
        .unwrap_or_else(|| panic!("stallable endpoint '{name}' is not configured"))
}

/// Every handshake the endpoint forwards from now on announces `bytes` as the broker's maximum
/// message size in place of the broker's own.
#[given(
    expr = "the stallable endpoint {string} announces a Pulsar maximum message size of {int} bytes"
)]
#[when(
    expr = "the stallable endpoint {string} announces a Pulsar maximum message size of {int} bytes"
)]
fn stallable_endpoint_announces_a_pulsar_maximum(
    world: &mut ScenarioWorld,
    name: String,
    bytes: i32,
) {
    stallable(world, &name).announce_pulsar_max_message_size(Some(bytes));
}

/// Every handshake the endpoint forwards from now on carries the broker's own maximum message
/// size, as once an operator changed the limit the broker announces.
#[when(
    expr = "the stallable endpoint {string} announces the Pulsar broker's own maximum message size"
)]
fn stallable_endpoint_announces_the_brokers_maximum(world: &mut ScenarioWorld, name: String) {
    stallable(world, &name).announce_pulsar_max_message_size(None);
}

/// Publishes `{"user_id":<user>}` padded with spaces inside its braces to `bytes` long.
#[when(
    expr = "a Pulsar message for user {int} padded to {int} bytes is published to topic {string}"
)]
async fn when_a_padded_pulsar_message_is_published(
    world: &mut ScenarioWorld,
    user: i64,
    bytes: usize,
    topic: String,
) {
    let topic = expand_placeholders(world, &topic);
    let mut payload = format!("{{\"user_id\":{user}");
    let padding = bytes
        .checked_sub(payload.len())
        .and_then(|room| room.checked_sub(1))
        .unwrap_or_else(|| panic!("{bytes} bytes cannot hold the payload of user {user}"));
    payload.push_str(&" ".repeat(padding));
    payload.push('}');
    world
        .cluster()
        .publish_pulsar(&topic, &payload)
        .await
        .unwrap_or_else(|error| panic!("failed to publish the padded Pulsar message: {error}"));
}
