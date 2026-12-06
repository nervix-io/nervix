//! Public NATS delivery and finish proofs, outside the product layer order.
//!
//! Layer: test harness.
//! - **Owns.** The wait for a client to find the scenario's controlled NATS endpoint down, a domain
//!   stop concurrent with that endpoint forwarding again, the observation that stopping waited
//!   before it reported what the client held as sent, and the error route's outcome for a broken
//!   Core NATS write.
//! - **Depends on.** The scenario's cluster, controlled endpoint and subscription, shared command
//!   steps and the shared STOP timing record.
//! - **Must not know.** The NATS emitter's private state or how its driver queues what it sends.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the public scenario boundary declared above")
)]

use std::{collections::BTreeSet, time::Duration};

use cucumber::{then, when};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_primitives::time::Instant;

use super::{
    NodeSession, ScenarioWorld, emitter_finish::StopTiming, execute_plexus_commands_on_leader,
    parse_duration_text,
};
use crate::common::nats_endpoint::NatsEndpoint;

/// How long a scenario waits for a client to find its controlled NATS endpoint down. Generous,
/// because the wait ends at the first connection the endpoint refuses.
const REFUSAL_TIMEOUT: Duration = Duration::from_secs(60);

#[then(expr = "within {string} the controlled NATS endpoint has stopped reading a publish")]
async fn controlled_endpoint_holds_a_publish(world: &mut ScenarioWorld, duration: String) {
    let duration = parse_duration_text(&duration).assured("the step supplies a valid duration");
    nervix_primitives::time::timeout(duration, controlled_endpoint(world).holding_a_publish())
        .await
        .assured("the controlled endpoint observes a held publish within the step's bound");
}

#[when(expr = "the controlled NATS connection is lost during {word}")]
async fn controlled_connection_is_lost(world: &mut ScenarioWorld, operation: String) {
    let reconnect = controlled_endpoint(world).reconnect_after_loss();
    let reconnect = nervix_primitives::time::timeout(REFUSAL_TIMEOUT, reconnect);
    match operation.as_str() {
        "publication" => {
            reconnect
                .await
                .assured("the NATS client attempts to reconnect");
        }
        "STOP" => {
            let stop = async {
                let result = execute_plexus_commands_on_leader(world, "STOP;").await;
                StoppedDomain {
                    result,
                    at: Instant::now(),
                }
            };
            let (stopped, forwarding_at) = tokio::join!(stop, reconnect);
            let _stopped = stopped
                .result
                .assured("STOP resolves the interrupted NATS write");
            let forwarding_at = forwarding_at.assured("the NATS client attempts to reconnect");
            let timing = StopTiming::new(stopped.at, forwarding_at);
            timing.assert_stop_followed_the_fault();
            world.stop_timing = Some(timing);
        }
        _ => panic!("the scenario must interrupt publication or STOP, not {operation:?}"),
    }
}

/// A retried Core NATS write may duplicate records, but every original member must arrive.
#[then(
    expr = "within {string} the observed broker receives every record from 1 to {int} by field \
            {string}, with {int} padding bytes"
)]
async fn observed_broker_receives_every_record(
    world: &mut ScenarioWorld,
    duration: String,
    count: u64,
    field: String,
    padding_bytes: usize,
) {
    let duration = parse_duration_text(&duration).assured("the step supplies a valid duration");
    let deadline = Instant::now()
        .checked_add(duration)
        .assured("the scenario's deadline fits the monotonic clock");
    let mut missing = (1..=count).collect::<std::collections::BTreeSet<_>>();
    let expected_padding = "x".repeat(padding_bytes);
    let observer = world
        .broker_observer
        .as_mut()
        .assured("the scenario configured a broker observer");
    while !missing.is_empty() {
        nervix_primitives::task::consume_budget().await;
        let now = Instant::now();
        let remaining = deadline.checked_duration_since(now).unwrap_or_default();
        let message = observer
            .try_next_message(remaining)
            .await
            .assured("the observer reads NATS messages");
        let Some(message) = message else {
            panic!(
                "the NATS write lost {} of {count} records; first missing: {:?}; {}",
                missing.len(),
                missing.iter().take(16).collect::<Vec<_>>(),
                observer.describe_client_receipts()
            );
        };
        let payload = serde_json::from_str::<serde_json::Value>(&message.payload)
            .assured("the codec emitted a JSON object");
        assert_eq!(
            payload.get("padding").and_then(serde_json::Value::as_str),
            Some(expected_padding.as_str()),
            "every external publish keeps the full backpressure padding",
        );
        let sequence = payload
            .get(&field)
            .assured("the output preserves the sequence field")
            .as_u64()
            .assured("the output sequence is an unsigned integer");
        assert!(
            (1..=count).contains(&sequence),
            "unexpected sequence {sequence}"
        );
        missing.remove(&sequence);
    }
}

struct StoppedDomain {
    result: Result<NodeSession, String>,
    at: Instant,
}

fn controlled_endpoint(world: &ScenarioWorld) -> &NatsEndpoint {
    world
        .nats_endpoint
        .as_ref()
        .expect("a NATS endpoint the scenario controls must be configured first")
}

/// A small Core NATS publish can finish its local socket flush before the proxy drops it. The
/// padded burst forces a broken write; its public occurrence and metric must count the same
/// positive number of uncertain records.
#[then(expr = "the NATS lost-in-flight observation confirms a positive count for {string}")]
fn lost_in_flight_observation_matches_metric(world: &mut ScenarioWorld, action: String) {
    let output = world
        .last_command_output
        .as_deref()
        .assured("the scenario described its emitter after the interrupted write");
    let last = output
        .lines()
        .find(|line| line.trim_start().starts_with("lost_in_flight_last{"))
        .assured("DESCRIBE EMITTER shows its latest lost-in-flight occurrence");
    assert!(
        last.contains(&format!("action={action} ")),
        "the broken write settled under another action: {last}"
    );
    let count = last
        .split_whitespace()
        .find_map(|word| word.strip_prefix("messages="))
        .assured("the occurrence names its message count")
        .parse::<usize>()
        .assured("the occurrence count is a nonnegative integer");
    let burst = world
        .placeholders
        .get("nats_burst_count")
        .assured("the scenario posted its padded burst")
        .parse::<usize>()
        .assured("the burst size is a nonnegative integer");
    assert!(
        count > 0 && count <= burst,
        "invalid lost count {count} of {burst}"
    );
    let label = format!("action=\"{action}\"");
    let metric = output
        .lines()
        .find(|line| {
            line.contains("nervix_emitter_records_lost_in_flight_total{") && line.contains(&label)
        })
        .assured("DESCRIBE EMITTER exposes the action's interaction metric");
    let total = metric
        .split_whitespace()
        .find_map(|word| word.strip_prefix("total="))
        .assured("the interaction metric names its total")
        .parse::<usize>()
        .assured("the interaction total is a nonnegative integer");
    assert_eq!(total, count, "the occurrence and metric disagree: {metric}");
    world
        .placeholders
        .insert("nats_lost_count".to_string(), count.to_string());
}

fn burst_number(record: &str) -> usize {
    record
        .strip_prefix("alpha-burst-")
        .assured("a burst record keeps its source branch and identity")
        .parse::<usize>()
        .assured("a burst record keeps its numeric identity")
}

/// The proxy held a publish before it reached the broker. RESEND must eventually make every
/// member visible, although a record already sent by the client may appear more than once. The
/// other actions do not promise which uncertain records reached the broker. Later records from
/// both branches must still arrive, in any order.
#[then(
    expr = "within {string} the observed broker receives the NATS burst and later branches \
            according to {string}"
)]
async fn broker_receives_burst_by_action(
    world: &mut ScenarioWorld,
    duration: String,
    action: String,
) {
    let duration = parse_duration_text(&duration).assured("the step supplies a valid duration");
    let deadline = Instant::now()
        .checked_add(duration)
        .assured("the scenario duration fits the monotonic clock");
    let burst = world
        .placeholders
        .get("nats_burst_count")
        .assured("the scenario posted its padded burst")
        .parse::<usize>()
        .assured("the burst size is a nonnegative integer");
    assert!(
        matches!(action.as_str(), "resend" | "assume_delivered" | "fail"),
        "the scenario names a declared lost-in-flight action"
    );
    let observer = world
        .broker_observer
        .as_mut()
        .assured("the scenario observes its NATS subject");
    let padding_bytes = world
        .placeholders
        .get("nats_padding_bytes")
        .assured("the scenario posted its padded burst")
        .parse::<usize>()
        .assured("the padding size is a nonnegative integer");
    let expected_padding = "x".repeat(padding_bytes);
    let mut received = BTreeSet::new();
    let mut later = BTreeSet::new();
    while later.len() < 2 || (action == "resend" && received.len() < burst) {
        nervix_primitives::task::consume_budget().await;
        let remaining = deadline.saturating_duration_since(Instant::now());
        let message = observer
            .try_next_message(remaining)
            .await
            .assured("the NATS observer stays readable")
            .assured("the expected NATS records arrive before the scenario deadline");
        let value = serde_json::from_str::<serde_json::Value>(&message.payload)
            .assured("the wire codec emits JSON objects");
        let record = value["record"]
            .as_str()
            .assured("the emitted record keeps its identity");
        let branch = value["branch"]
            .as_str()
            .assured("the emitted record keeps its branch");
        let padding = value["padding"]
            .as_str()
            .assured("the emitted record keeps its padding");
        if record.ends_with("-last") {
            assert!(
                (record == "alpha-last" && branch == "alpha")
                    || (record == "beta-last" && branch == "beta"),
                "unexpected later record {value}"
            );
            assert!(
                padding.is_empty(),
                "later records carry no padding: {value}"
            );
            assert!(
                later.insert(record.to_string()),
                "duplicate later record {value}"
            );
        } else {
            assert_eq!(branch, "alpha", "a burst record changed branch: {value}");
            assert_eq!(padding, expected_padding, "burst padding changed");
            let number = burst_number(record);
            assert!(
                (1..=burst).contains(&number),
                "burst number outside 1..={burst}"
            );
            received.insert(number);
        }
    }
    if action == "resend" {
        assert_eq!(
            received.len(),
            burst,
            "RESEND must deliver every burst record"
        );
    }
    assert_eq!(
        later,
        BTreeSet::from(["alpha-last".to_string(), "beta-last".to_string()])
    );
}

/// FAIL routes the uncertain burst members to their original branch. A failed member may also
/// have reached the broker: the outcome is unknown. RESEND and ASSUME DELIVERED route none.
#[then(expr = "the NATS lost-in-flight error route follows {string}")]
async fn lost_in_flight_errors_follow_the_record_branch(world: &mut ScenarioWorld, action: String) {
    let burst = world
        .placeholders
        .get("nats_burst_count")
        .assured("the scenario posted its padded burst")
        .parse::<usize>()
        .assured("the burst size is a nonnegative integer");
    let lost = world
        .placeholders
        .get("nats_lost_count")
        .assured("the scenario observed the broken write")
        .parse::<usize>()
        .assured("the lost count is a nonnegative integer");
    let expected_errors = if action == "fail" { lost } else { 0 };
    let session = world
        .active_session
        .as_mut()
        .assured("the scenario created the failure subscription");
    let mut failed = BTreeSet::new();
    for _ in 0..expected_errors {
        nervix_primitives::task::consume_budget().await;
        let event = session
            .try_next_subscription(Duration::from_secs(60))
            .await
            .assured("the failure subscription stays readable")
            .assured("the interrupted record reaches its failure subscription");
        assert_eq!(event.subscription.as_str(), "failed_subscription");
        let (key, payload) = event
            .payload
            .split_once(" payload=")
            .assured("a parametrized subscription displays its branch and payload");
        assert_eq!(key, r#"key={"branch":"alpha"}"#);
        let value = serde_json::from_str::<serde_json::Value>(payload)
            .assured("the failure subscription sends a JSON record");
        for (field, expected) in [
            ("branch", "alpha"),
            ("error_code", "unavailable"),
            ("operation", "publish"),
        ] {
            assert_eq!(
                value.get(field).and_then(serde_json::Value::as_str),
                Some(expected),
                "the error route changed {field}: {value}"
            );
        }
        let record = value["record"]
            .as_str()
            .assured("the error route keeps its source record identity");
        let number = burst_number(record);
        assert!(
            (1..=burst).contains(&number),
            "the failed record belongs to the burst"
        );
        assert!(
            failed.insert(number),
            "duplicate failure for record {number}"
        );
    }
    let extra = session
        .try_next_subscription(Duration::from_millis(500))
        .await
        .assured("the failure subscription stays readable");
    assert!(
        extra.is_none(),
        "an extra NATS failure was routed: {extra:?}"
    );
}

/// A client reconnecting through the endpoint after it went down is refused, so it holds what it
/// sends from now on until the endpoint forwards again.
#[then("the controlled NATS endpoint refuses a client that reconnects")]
async fn controlled_endpoint_refuses_a_reconnection(world: &mut ScenarioWorld) {
    let refused = nervix_primitives::time::timeout(
        REFUSAL_TIMEOUT,
        controlled_endpoint(world).refused_at_least(1),
    )
    .await;
    assert!(
        refused.is_ok(),
        "no client reconnected through the controlled NATS endpoint within {REFUSAL_TIMEOUT:?}"
    );
}

#[when(expr = "STOP runs while the controlled NATS endpoint forwards everything after {string}")]
async fn stop_while_controlled_endpoint_returns(world: &mut ScenarioWorld, delay: String) {
    let delay = parse_duration_text(&delay).expect("the scenario declares a valid fault duration");
    let forward = controlled_endpoint(world).forward_everything_after(delay);
    let stop = async {
        let result = execute_plexus_commands_on_leader(world, "STOP;").await;
        StoppedDomain {
            result,
            at: Instant::now(),
        }
    };
    let (stopped, forwarding_at) = tokio::join!(stop, forward);
    let _stopped = stopped
        .result
        .expect("STOP finishes what the NATS emitter's client held");
    world.stop_timing = Some(StopTiming::new(stopped.at, forwarding_at));
}

#[then("STOP completed after the controlled NATS endpoint forwarded everything")]
fn stop_waited_for_controlled_endpoint(world: &mut ScenarioWorld) {
    world
        .stop_timing
        .as_ref()
        .expect("the preceding action observed STOP and the endpoint forwarding again")
        .assert_stop_followed_the_fault();
}
