//! Public checks of what a RabbitMQ ingestor in `MODE NO ACK` leaves in its broker's queue while it
//! waits, and of every message reaching its graph once.
//!
//! Outside the layer order: a scenario harness.
//! - **Owns.** Publishing a numbered backlog the broker confirms, sampling how many messages the
//!   queue keeps over a while, and counting numbered subscription payloads exactly once.
//! - **Depends on.** The public broker protocol, the scenario's session and Plexus steps.
//! - **Must not know.** The connector, its driver or how the node holds back its reads.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns public RabbitMQ NO ACK backlog observations")
)]

use super::*;

/// How often the queue's depth is sampled while it has to stay at least as deep as required.
const QUEUE_SAMPLE_INTERVAL: Duration = Duration::from_millis(100);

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

/// Every sample of the queue's ready messages over `duration` counts at least `minimum`: what the
/// broker has not sent stays in its queue.
#[then(expr = "RabbitMQ queue {string} keeps at least {int} messages for {string}")]
async fn then_rabbitmq_queue_keeps_at_least(
    world: &mut ScenarioWorld,
    queue: String,
    minimum: usize,
    duration: String,
) {
    let queue = expand_placeholders(world, &queue);
    let duration = parse_duration_text(&duration).expect("step duration must be a valid duration");
    let started = Instant::now();
    loop {
        let ready = world
            .cluster()
            .rabbitmq_queue_messages(&queue)
            .await
            .unwrap_or_else(|error| panic!("RabbitMQ queue '{queue}' cannot be read: {error}"));
        let elapsed = started.elapsed();
        assert!(
            ready >= minimum,
            "RabbitMQ queue '{queue}' kept {ready} messages {elapsed:?} into the {duration:?} \
             window, fewer than {minimum}"
        );
        if elapsed >= duration {
            return;
        }
        nervix_primitives::time::sleep(QUEUE_SAMPLE_INTERVAL).await;
    }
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
