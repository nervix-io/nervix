//! What a Pulsar broker holds of an emitter's producer, observed from outside Nervix.
//!
//! Outside the layer order: a scenario harness.
//!
//! - **Owns.** A broker a scenario stops and starts again, the producers a broker reports for a
//!   topic and whether they are the ones it reported before, a producer of another client that
//!   holds the only place of a topic, unloading a topic, and what a subscription of the scenario's
//!   own broker delivers.
//! - **Depends on.** The broker's admin API, the Pulsar client, the restartable broker fixture and
//!   the scenario's Pulsar endpoint.
//! - **Must not know.** How the Pulsar connector registers its producer, or its private state.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the public broker observations declared above")
)]

use nervix_test_environment::restartable_pulsar::RestartablePulsar;
use pulsar::{
    ConsumerOptions as PulsarConsumerOptions, Producer, Pulsar, SubType as PulsarSubType,
    TokioExecutor, consumer::InitialPosition as PulsarInitialPosition,
};

use super::*;
use crate::common::dependencies::{DependencyEndpoints, PULSAR_ADMIN_ADDR};

/// How long a step waits for what must happen at a broker. Generous, because the wait ends as soon
/// as it happened.
const BROKER_PATIENCE: Duration = Duration::from_secs(60);

/// The scenario's own broker and what it knows of the producers on any broker.
#[derive(Default)]
pub(crate) struct PulsarProducers {
    broker: Option<RestartablePulsar>,
    /// The producers a step remembered, under the name it gave each.
    remembered: BTreeMap<String, ProducerIdentity>,
    /// The producers of other clients, under the topic each holds a place of.
    others: BTreeMap<String, Producer<TokioExecutor>>,
}

impl PulsarProducers {
    /// Removes the scenario's own broker, if it started one.
    pub(crate) async fn shutdown(
        &mut self,
    ) -> Option<Result<(), nervix_test_environment::TeardownFailures>> {
        self.others.clear();
        match self.broker.take() {
            Some(mut broker) => Some(broker.shutdown().await),
            None => None,
        }
    }
}

/// A producer as its broker knows it. A producer that registers again keeps both, while a producer
/// opened anew gets another id from its client and another name from the broker.
#[derive(Clone, Debug, PartialEq, Eq)]
struct ProducerIdentity {
    id: u64,
    name: String,
}

/// The endpoints of the broker a scenario observes: its own when it started one, or the one the
/// suite shares.
fn endpoints(world: &ScenarioWorld) -> &DependencyEndpoints {
    match &world.pulsar_producers.broker {
        Some(broker) => broker.endpoints(),
        None => world.dependencies.endpoints(),
    }
}

fn address(world: &ScenarioWorld) -> String {
    endpoints(world)
        .get(PULSAR_ADDR)
        .assured("the scenario started its Pulsar broker")
        .to_owned()
}

/// The topic as a client names it.
fn full_name(topic: &str) -> String {
    format!("persistent://public/default/{topic}")
}

fn admin_client() -> reqwest::Client {
    reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(30))
        .build()
        .assured("the harness bounds each admin request")
}

/// The admin address of `topic`, or of what `path` names of it.
fn admin_url(world: &ScenarioWorld, topic: &str, path: &[&str]) -> url::Url {
    let admin = endpoints(world)
        .get(PULSAR_ADMIN_ADDR)
        .assured("the scenario started its Pulsar broker");
    let mut url = url::Url::parse(admin).assured("the admin address is a URL");
    url.path_segments_mut()
        .assured("the admin address has a host")
        .clear()
        .extend(["admin", "v2", "persistent", "public", "default", topic])
        .extend(path);
    url
}

/// The producers the broker reports for `topic`. A topic the broker does not serve has none.
async fn producers(world: &ScenarioWorld, topic: &str) -> Result<Vec<ProducerIdentity>, String> {
    let response = admin_client()
        .get(admin_url(world, topic, &["stats"]))
        .send()
        .await
        .map_err(|error| format!("the stats request failed: {error}"))?;
    if response.status() == reqwest::StatusCode::NOT_FOUND {
        return Ok(Vec::new());
    }
    let stats: serde_json::Value = response
        .error_for_status()
        .map_err(|error| format!("the broker refused the stats request: {error}"))?
        .json()
        .await
        .map_err(|error| format!("the stats are not JSON: {error}"))?;
    let mut reported = Vec::new();
    for publisher in stats["publishers"].as_array().into_iter().flatten() {
        let (Some(id), Some(name)) = (
            publisher["producerId"].as_u64(),
            publisher["producerName"].as_str(),
        ) else {
            return Err(format!("a producer has no id or no name: {stats}"));
        };
        reported.push(ProducerIdentity {
            id,
            name: name.to_owned(),
        });
    }
    Ok(reported)
}

/// Waits until the broker reports exactly one producer of `topic`, and hands it over.
async fn only_producer(world: &ScenarioWorld, topic: &str, within: &str) -> ProducerIdentity {
    let deadline =
        Instant::now() + parse_duration_text(within).assured("the step declares a valid duration");
    loop {
        nervix_primitives::task::consume_budget().await;
        let observed = producers(world, topic).await;
        if let Ok([producer]) = observed.as_deref() {
            return producer.clone();
        }
        assert!(
            Instant::now() < deadline,
            "Pulsar topic '{topic}' did not report exactly one producer within {within}; last \
             observation: {observed:?}"
        );
        nervix_primitives::time::sleep(Duration::from_millis(100)).await;
    }
}

#[given("a scenario-owned Pulsar broker is running")]
async fn given_owned_broker(world: &mut ScenarioWorld) {
    initialize_scenario_identity(world);
    let broker = RestartablePulsar::start(format!("pulsar-{}", world.test_id))
        .await
        .assured("the scenario-owned Pulsar broker starts");
    let address = broker
        .endpoints()
        .get(PULSAR_ADDR)
        .assured("the broker started")
        .to_owned();
    world
        .placeholders
        .insert("owned_pulsar_addr".to_owned(), address);
    world.pulsar_producers.broker = Some(broker);
}

fn owned_broker(world: &ScenarioWorld) -> &RestartablePulsar {
    world
        .pulsar_producers
        .broker
        .as_ref()
        .assured("the scenario started its own broker")
}

#[when("the scenario-owned Pulsar broker stops")]
async fn when_owned_broker_stops(world: &mut ScenarioWorld) {
    owned_broker(world)
        .stop()
        .await
        .assured("the scenario-owned Pulsar broker stops");
}

#[when("the scenario-owned Pulsar broker starts again")]
async fn when_owned_broker_starts_again(world: &mut ScenarioWorld) {
    owned_broker(world)
        .start_again()
        .await
        .assured("the scenario-owned Pulsar broker starts again on its data");
}

/// Creates the topic and the subscription, which keeps every message published from now on until a
/// consumer of it acknowledges the message.
#[given(expr = "Pulsar topic {string} exists with subscription {string}")]
async fn given_topic_with_subscription(
    world: &mut ScenarioWorld,
    topic: String,
    subscription: String,
) {
    let topic = expand_placeholders(world, &topic);
    for path in [&[][..], &["subscription", subscription.as_str()][..]] {
        admin_client()
            .put(admin_url(world, &topic, path))
            .send()
            .await
            .assured("the broker answers its operator")
            .error_for_status()
            .assured("the operator provisions the topic and its subscription");
    }
}

#[then(expr = "within {string} Pulsar topic {string} has one producer, remembered as {string}")]
async fn then_topic_has_one_producer(
    world: &mut ScenarioWorld,
    within: String,
    topic: String,
    remembered: String,
) {
    let topic = expand_placeholders(world, &topic);
    let producer = only_producer(world, &topic, &within).await;
    world
        .pulsar_producers
        .remembered
        .insert(remembered, producer);
}

#[then(expr = "within {string} Pulsar topic {string} has only the producer {string} again")]
async fn then_topic_has_the_remembered_producer(
    world: &mut ScenarioWorld,
    within: String,
    topic: String,
    remembered: String,
) {
    let topic = expand_placeholders(world, &topic);
    let producer = only_producer(world, &topic, &within).await;
    let expected = world
        .pulsar_producers
        .remembered
        .get(&remembered)
        .unwrap_or_else(|| panic!("no step remembered a producer as '{remembered}'"));
    assert_eq!(
        &producer, expected,
        "the emitter opened another producer instead of registering the one it had"
    );
}

/// Every docstring line is one exact payload that must arrive, and no other payload may. A payload
/// may arrive more than once: a message whose receipt its connection did not bring is sent again.
#[then(
    expr = "within {string} subscription {string} of Pulsar topic {string} delivers these \
            payloads, each at least once"
)]
async fn then_subscription_delivers(
    world: &mut ScenarioWorld,
    within: String,
    subscription: String,
    topic: String,
    #[step] step: &Step,
) {
    let deadline =
        Instant::now() + parse_duration_text(&within).assured("the step declares a valid duration");
    let topic = expand_placeholders(world, &topic);
    let mut missing: BTreeSet<String> = docstring(step)
        .lines()
        .map(|line| expand_placeholders(world, line.trim()))
        .filter(|line| !line.is_empty())
        .collect();
    let expected = missing.clone();
    let client: Pulsar<_> = Pulsar::builder(address(world), TokioExecutor)
        .build()
        .await
        .assured("the broker accepts the observing client");
    let mut consumer = client
        .consumer()
        .with_topic(full_name(&topic))
        .with_subscription(&subscription)
        .with_subscription_type(PulsarSubType::Exclusive)
        .with_options(
            PulsarConsumerOptions::default().with_initial_position(PulsarInitialPosition::Earliest),
        )
        .build::<Vec<u8>>()
        .await
        .assured("the observing client joins the subscription");
    while !missing.is_empty() {
        nervix_primitives::task::consume_budget().await;
        let delivered = nervix_primitives::time::timeout(
            deadline.saturating_duration_since(Instant::now()),
            consumer.next(),
        )
        .await
        .unwrap_or_else(|_| {
            panic!(
                "subscription '{subscription}' did not deliver {missing:?} of {expected:?} within \
                 {within}"
            )
        });
        let message = delivered
            .assured("the subscription delivers while its consumer lives")
            .assured("the broker delivers readable messages");
        let payload = String::from_utf8(message.payload.data.clone())
            .assured("every payload of the scenario is JSON text");
        assert!(
            expected.contains(&payload),
            "subscription '{subscription}' delivered {payload}, which the emitter must not publish"
        );
        missing.remove(&payload);
        consumer
            .ack(&message)
            .await
            .assured("the observing client acknowledges what it read");
    }
}

/// The broker reports the policy before the step returns, so the next producer is counted against
/// it.
#[given(expr = "Pulsar topic {string} admits at most {int} producer")]
async fn given_topic_admits_producers(world: &mut ScenarioWorld, topic: String, maximum: u32) {
    let topic = expand_placeholders(world, &topic);
    let url = admin_url(world, &topic, &["maxProducers"]);
    admin_client()
        .post(url.clone())
        .json(&maximum)
        .send()
        .await
        .assured("the broker answers its operator")
        .error_for_status()
        .assured("the operator bounds the topic's producers");
    let deadline = Instant::now() + BROKER_PATIENCE;
    loop {
        nervix_primitives::task::consume_budget().await;
        let observed = match admin_client().get(url.clone()).send().await {
            Ok(response) => response.text().await,
            Err(error) => Err(error),
        };
        if let Ok(observed) = &observed
            && observed.trim() == maximum.to_string()
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "Pulsar topic '{topic}' did not report its bound of {maximum} producers within \
             {BROKER_PATIENCE:?}; last observation: {observed:?}"
        );
        nervix_primitives::time::sleep(Duration::from_millis(100)).await;
    }
}

/// The other client connects to the broker itself rather than through the scenario's endpoint, so
/// what happens to the endpoint's connections leaves its producer registered.
#[when(expr = "another client's producer takes the only place of Pulsar topic {string}")]
async fn when_another_producer_takes_the_place(world: &mut ScenarioWorld, topic: String) {
    let topic = expand_placeholders(world, &topic);
    let client: Pulsar<_> = Pulsar::builder(address(world), TokioExecutor)
        .build()
        .await
        .assured("the broker accepts the other client");
    let mut refusal = None;
    let registered = nervix_primitives::time::timeout(BROKER_PATIENCE, async {
        loop {
            nervix_primitives::task::consume_budget().await;
            let attempt = client
                .producer()
                .with_topic(full_name(&topic))
                .build()
                .await;
            match attempt {
                Ok(producer) => return producer,
                Err(error) => refusal = Some(error),
            }
            nervix_primitives::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    let producer = registered.unwrap_or_else(|_| {
        panic!(
            "the other client's producer was not registered within {BROKER_PATIENCE:?}; last \
             refusal: {refusal:?}"
        )
    });
    world.pulsar_producers.others.insert(topic, producer);
}

#[when(expr = "the other client's producer leaves Pulsar topic {string}")]
async fn when_the_other_producer_leaves(world: &mut ScenarioWorld, topic: String) {
    let topic = expand_placeholders(world, &topic);
    let mut producer = world
        .pulsar_producers
        .others
        .remove(&topic)
        .unwrap_or_else(|| panic!("no step registered a producer on topic '{topic}'"));
    producer
        .close()
        .await
        .assured("the broker removes the other client's producer");
}

/// The broker closes the topic with every producer and consumer on it, as it does when it moves the
/// topic to another broker, and serves the topic again when a client asks for it.
#[when(expr = "the operator unloads Pulsar topic {string}")]
async fn when_the_operator_unloads(world: &mut ScenarioWorld, topic: String) {
    let topic = expand_placeholders(world, &topic);
    admin_client()
        .put(admin_url(world, &topic, &["unload"]))
        .send()
        .await
        .assured("the broker answers its operator")
        .error_for_status()
        .assured("the broker unloads the topic");
}

#[then(expr = "within {string} the Pulsar endpoint has passed on a close of its producer")]
async fn then_endpoint_passed_on_a_close(world: &mut ScenarioWorld, within: String) {
    let within = parse_duration_text(&within).assured("the step declares a valid duration");
    world
        .stallable_tcp_proxies
        .get("pulsar")
        .assured("the scenario configured its Pulsar endpoint")
        .pulsar_producer_closed(within)
        .await
        .assured("the broker's close of the producer reaches its client");
}
