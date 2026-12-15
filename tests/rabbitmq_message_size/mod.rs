//! Public checks of how a RabbitMQ ingestor treats a message larger than its client's
//! `max_message_size`.
//!
//! Outside the layer order: a scenario harness.
//! - **Owns.** Publishing a named JSON message, padded to an exact size, that the broker confirms.
//! - **Depends on.** The public broker protocol and the scenario's placeholders.
//! - **Must not know.** The connector, its driver or how it refuses a delivery.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns public RabbitMQ message size observations")
)]

use super::*;

/// The JSON object `{"name":"<name>"}` padded with spaces inside its braces to `bytes` long.
fn named_payload(name: &str, bytes: usize) -> Vec<u8> {
    let mut payload = format!("{{\"name\":\"{name}\"").into_bytes();
    let padding = bytes
        .checked_sub(payload.len())
        .and_then(|room| room.checked_sub(1))
        .unwrap_or_else(|| panic!("{bytes} bytes cannot hold the named payload {name}"));
    payload.resize(payload.len() + padding, b' ');
    payload.push(b'}');
    payload
}

#[when(
    expr = "a RabbitMQ message named {string} padded to {int} bytes is published to queue {string}"
)]
async fn when_named_padded_rabbitmq_message_is_published(
    world: &mut ScenarioWorld,
    name: String,
    bytes: usize,
    queue: String,
) {
    let queue = expand_placeholders(world, &queue);
    world
        .cluster()
        .publish_rabbitmq_confirmed(&queue, [named_payload(&name, bytes)])
        .await
        .unwrap_or_else(|error| panic!("RabbitMQ did not confirm message '{name}': {error}"));
}
