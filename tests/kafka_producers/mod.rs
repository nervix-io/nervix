//! What a Kafka broker knows of an emitter's producer, observed from outside Nervix.
//!
//! Outside the layer order: a scenario harness.
//!
//! - **Owns.** A broker a scenario stops and starts again, the producers it knows by id and whether
//!   they are the ones it knew before, and the records it stored.
//! - **Depends on.** The restartable broker fixture and a Kafka consumer of the harness.
//! - **Must not know.** How the Kafka connector keeps its producer, or its private state.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the public broker observations declared above")
)]

use nervix_connector_kafka::testing_rdkafka::config::ClientConfig;
use nervix_test_environment::restartable_kafka::{IdentifiedProducer, RestartableKafka};

use super::*;

/// The scenario's own broker and what it knows of the producers there.
#[derive(Default)]
pub(crate) struct KafkaProducers {
    broker: Option<RestartableKafka>,
    /// The producers a step remembered, under the name it gave each.
    remembered: BTreeMap<String, IdentifiedProducer>,
}

impl KafkaProducers {
    /// Removes the scenario's own broker, if it started one.
    pub(crate) async fn shutdown(
        &mut self,
    ) -> Option<Result<(), nervix_test_environment::TeardownFailures>> {
        match self.broker.take() {
            Some(mut broker) => Some(broker.shutdown().await),
            None => None,
        }
    }
}

fn owned_broker(world: &ScenarioWorld) -> &RestartableKafka {
    world
        .kafka_producers
        .broker
        .as_ref()
        .assured("the scenario started its own broker")
}

#[given("a scenario-owned Kafka broker is running")]
async fn given_owned_broker(world: &mut ScenarioWorld) {
    initialize_scenario_identity(world);
    let broker = RestartableKafka::start(format!("kafka-{}", world.test_id))
        .await
        .assured("the scenario-owned Kafka broker starts");
    let address = broker.address().assured("the broker started").to_owned();
    world
        .placeholders
        .insert("owned_kafka_addr".to_owned(), address);
    world.kafka_producers.broker = Some(broker);
}

#[given(expr = "the scenario-owned Kafka broker has topic {string}")]
async fn given_owned_topic(world: &mut ScenarioWorld, topic: String) {
    let topic = expand_placeholders(world, &topic);
    owned_broker(world)
        .create_topic(&topic)
        .await
        .assured("the operator provisions the topic");
}

#[when("the scenario-owned Kafka broker stops")]
async fn when_owned_broker_stops(world: &mut ScenarioWorld) {
    owned_broker(world)
        .stop()
        .await
        .assured("the scenario-owned Kafka broker stops");
}

#[when("the scenario-owned Kafka broker starts again")]
async fn when_owned_broker_starts_again(world: &mut ScenarioWorld) {
    owned_broker(world)
        .start_again()
        .await
        .assured("the scenario-owned Kafka broker starts again on its data");
}

/// Reads the producers the broker knows on the topic until there is one.
#[then(
    expr = "within {string} the scenario-owned Kafka broker knows one producer of topic {string}, \
            remembered as {string}"
)]
async fn then_topic_has_one_producer(
    world: &mut ScenarioWorld,
    within: String,
    topic: String,
    remembered: String,
) {
    let deadline =
        Instant::now() + parse_duration_text(&within).assured("the step declares a valid duration");
    let topic = expand_placeholders(world, &topic);
    let producer = loop {
        nervix_primitives::task::consume_budget().await;
        let known = owned_broker(world).identified_producers(&topic).await;
        if let Ok([producer]) = known.as_deref() {
            break *producer;
        }
        assert!(
            Instant::now() < deadline,
            "the broker did not know exactly one producer of topic '{topic}' within {within}; \
             last observation: {known:?}"
        );
        nervix_primitives::time::sleep(Duration::from_millis(100)).await;
    };
    world
        .kafka_producers
        .remembered
        .insert(remembered, producer);
}

/// A broker keeps every producer it knows for a day, across its restarts too, so a producer opened
/// anew stands beside the one it replaced.
#[then(
    expr = "the scenario-owned Kafka broker still knows only the producer {string} of topic \
            {string}"
)]
async fn then_topic_has_the_remembered_producer(
    world: &mut ScenarioWorld,
    remembered: String,
    topic: String,
) {
    let topic = expand_placeholders(world, &topic);
    let known = owned_broker(world)
        .identified_producers(&topic)
        .await
        .assured("the broker answers its operator");
    let expected = world
        .kafka_producers
        .remembered
        .get(&remembered)
        .unwrap_or_else(|| panic!("no step remembered a producer as '{remembered}'"));
    assert_eq!(
        known,
        [*expected],
        "the emitter opened another producer instead of keeping the one it had"
    );
}

/// Every docstring line is one exact payload the broker must have stored, and it may have stored no
/// other. A payload may be there more than once: an attempt whose answer did not arrive in time is
/// made again.
#[then(
    expr = "within {string} the scenario-owned Kafka broker has stored these payloads of topic \
            {string}, each at least once"
)]
async fn then_broker_stored(
    world: &mut ScenarioWorld,
    within: String,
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
    let mut config = ClientConfig::new();
    config
        .set(
            "bootstrap.servers",
            owned_broker(world)
                .address()
                .assured("the scenario's broker started"),
        )
        .set("broker.address.family", "v4");
    let mut observer = observe_kafka_through(config, &topic)
        .await
        .assured("the harness reads the topic from its beginning");
    while !missing.is_empty() {
        nervix_primitives::task::consume_budget().await;
        let stored = observer
            .try_next_payload(deadline.saturating_duration_since(Instant::now()))
            .await
            .assured("the harness's consumer lives as long as the step");
        let Some(payload) = stored else {
            panic!(
                "the broker had not stored {missing:?} of {expected:?} in topic '{topic}' within \
                 {within}"
            );
        };
        assert!(
            expected.contains(&payload),
            "the broker stored {payload} in topic '{topic}', which the emitter must not publish"
        );
        missing.remove(&payload);
    }
}
