//! Public checks of how much a RabbitMQ ingestor in `MODE NO ACK` reads from its broker while it
//! waits, and of every message reaching its graph once.
//!
//! Outside the layer order: a scenario harness.
//! - **Owns.** Publishing a numbered backlog the broker confirms, an endpoint in front of the broker
//!   that counts what it delivered, sampling that count over a while, and counting numbered
//!   subscription payloads exactly once.
//! - **Depends on.** The public broker protocol, the scenario's session and Plexus steps.
//! - **Must not know.** The connector, its driver or how the node holds back its reads.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns public RabbitMQ NO ACK backlog observations")
)]

use super::*;

/// How often a held state is sampled while it has to stay within its bound.
const SAMPLE_INTERVAL: Duration = Duration::from_millis(100);

/// How many of the numbers that never arrived a failure names.
const MISSING_REPORTED: usize = 10;

/// The JSON object `{"<field>":<number>}` padded with spaces inside its braces to `bytes` long.
fn numbered_payload(field: &str, number: usize, bytes: usize) -> Vec<u8> {
    let mut payload = format!("{{\"{field}\":{number}").into_bytes();
    let padding = bytes
        .checked_sub(payload.len())
        .and_then(|room| room.checked_sub(1))
        .unwrap_or_else(|| panic!("{bytes} bytes cannot hold the numbered payload {number}"));
    payload.resize(payload.len() + padding, b' ');
    payload.push(b'}');
    payload
}

/// The stallable endpoint `rabbitmq` in front of the shared broker, at `{{rabbitmq_stallable_addr}}`,
/// whose connections to its clients send through a socket buffer of `kib` KiB. A client that stops
/// reading then holds the broker back after little more than that and its own receive buffer, so
/// what the endpoint delivered is what the client took, whatever buffers the host gives the broker.
#[given(expr = "a RabbitMQ endpoint sending through a {int} KiB socket buffer is configured")]
async fn given_rabbitmq_endpoint_sending_through(world: &mut ScenarioWorld, kib: u32) {
    let bytes = kib
        .checked_mul(1024)
        .unwrap_or_else(|| panic!("{kib} KiB fits no socket buffer"));
    configure_stallable_tcp_endpoint_sending_through(
        world,
        "rabbitmq",
        RABBITMQ_ADDR,
        "rabbitmq_stallable_addr",
        Some(bytes),
    )
    .await;
}

/// Every sample over `duration` finds the endpoint has delivered at most `mib` MiB to its clients.
#[then(
    expr = "the stallable endpoint {string} delivers at most {int} MiB to its clients for {string}"
)]
async fn then_stallable_endpoint_delivers_at_most(
    world: &mut ScenarioWorld,
    name: String,
    mib: u64,
    duration: String,
) {
    let limit = mib
        .checked_mul(1024 * 1024)
        .unwrap_or_else(|| panic!("{mib} MiB fits no byte count"));
    let duration = parse_duration_text(&duration).expect("step duration must be a valid duration");
    let started = Instant::now();
    loop {
        let delivered = world
            .stallable_tcp_proxies
            .get(&name)
            .unwrap_or_else(|| panic!("stallable endpoint '{name}' is not configured"))
            .delivered_bytes();
        let elapsed = started.elapsed();
        assert!(
            delivered <= limit,
            "the stallable endpoint '{name}' delivered {delivered} bytes {elapsed:?} into the \
             {duration:?} window, more than {mib} MiB"
        );
        if elapsed >= duration {
            return;
        }
        nervix_primitives::time::sleep(SAMPLE_INTERVAL).await;
    }
}

#[when(
    expr = "{int} RabbitMQ messages numbered by {string} and padded to {int} bytes are published \
            to queue {string}"
)]
async fn when_numbered_rabbitmq_messages_are_published(
    world: &mut ScenarioWorld,
    count: usize,
    field: String,
    bytes: usize,
    queue: String,
) {
    let queue = expand_placeholders(world, &queue);
    let payloads = (0..count).map(|number| numbered_payload(&field, number, bytes));
    world
        .cluster()
        .publish_rabbitmq_confirmed(&queue, payloads)
        .await
        .unwrap_or_else(|error| panic!("RabbitMQ did not confirm the numbered backlog: {error}"));
}

/// The number an unparametrized subscription payload carries in `field`, such as 7 in
/// `{"seq":7}`.
fn payload_number(payload: &str, field: &str) -> Option<usize> {
    let record: serde_json::Value = serde_json::from_str(payload).ok()?;
    let number = record.get(field)?.as_u64()?;
    usize::try_from(number).ok()
}

#[then(
    expr = "within {string} the relay subscription receives {int} payloads numbered by {string} \
            once"
)]
async fn then_relay_subscription_receives_numbered_payloads_once(
    world: &mut ScenarioWorld,
    duration: String,
    count: usize,
    field: String,
) {
    let duration = parse_duration_text(&duration).expect("step duration must be a valid duration");
    let deadline = Instant::now() + duration;
    let session = world
        .active_session
        .as_mut()
        .expect("an active session with subscription must exist");
    let mut seen = vec![false; count];
    let mut received = 0;
    while received < count {
        let wait = deadline.saturating_duration_since(Instant::now());
        let event = session
            .try_next_subscription(wait)
            .await
            .expect("failed while waiting for subscription payloads");
        let Some(event) = event else {
            let mut missing = Vec::new();
            for (number, arrived) in seen.iter().enumerate() {
                if missing.len() == MISSING_REPORTED {
                    break;
                }
                if !*arrived {
                    missing.push(number);
                }
            }
            panic!(
                "within {duration:?} the subscription received {received} of {count} numbered \
                 payloads; the first missing ones are {missing:?}"
            );
        };
        let number = payload_number(&event.payload, &field).unwrap_or_else(|| {
            panic!(
                "subscription payload {:?} carries no {field} number",
                event.payload
            )
        });
        let slot = seen
            .get_mut(number)
            .unwrap_or_else(|| panic!("payload number {number} is not one of the {count} sent"));
        assert!(!*slot, "payload number {number} arrived twice");
        *slot = true;
        received += 1;
    }
}
