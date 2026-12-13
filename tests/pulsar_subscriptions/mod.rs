//! Public Pulsar subscription ownership checks.
//!
//! Outside the layer order: a scenario harness.
//!
//! - **Owns.** Graph setup through Plexus for Pulsar ingestors, provisioning a subscription as an
//!   operator does, and broker observations of the subscriptions an ingestor reads and the names
//!   its consumers register under.
//! - **Depends on.** The public client, scenario fixtures and the broker's admin API.
//! - **Must not know.** Product runtime state or connector implementation details.

use super::*;
use crate::common::cluster::PulsarSubscriptionObservation;

/// Establish a disconnected writer and an observed reconnect before releasing a held rejection.
#[when(expr = "the stallable endpoint {string} resets its connections and observes a replacement")]
async fn when_stallable_endpoint_resets_and_observes_replacement(
    world: &mut ScenarioWorld,
    name: String,
) {
    let proxy = world
        .stallable_tcp_proxies
        .get(&name)
        .unwrap_or_else(|| panic!("stallable endpoint '{name}' is not configured"));
    proxy
        .reset_and_wait_for_replacement(Duration::from_secs(60))
        .await
        .assured("the driver observed the reset and started a replacement connection");
    append_cucumber_log_line(&format!(
        "endpoint '{name}' reset and observed a replacement: {}",
        endpoint_connection_timeline(proxy)
    ));
}

/// The delivery mode every scenario ingestor reads in. Its retry policy also paces how often a
/// missing provisioned subscription is checked again.
const SCENARIO_MODE: &str = "MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 2s";

/// The receive limit of the scenario graph's client, as its statement writes it: the scenario
/// broker's own maximum message size, which every connection it opens announces.
const SCENARIO_MAX_MESSAGE_SIZE: &str = "1048576";

#[given(expr = "a Pulsar domain graph reads through {string}")]
async fn given_pulsar_domain_graph(world: &mut ScenarioWorld, addr: String) {
    create_pulsar_domain_graph(world, SCENARIO_MAX_MESSAGE_SIZE, &addr).await;
}

/// A graph whose client receives messages of at most `max_message_size` bytes.
#[given(
    expr = "a Pulsar domain graph whose client receives at most {int} bytes reads through {string}"
)]
async fn given_pulsar_domain_graph_receiving_at_most(
    world: &mut ScenarioWorld,
    max_message_size: u32,
    addr: String,
) {
    create_pulsar_domain_graph(world, &max_message_size.to_string(), &addr).await;
}

async fn create_pulsar_domain_graph(world: &mut ScenarioWorld, max_message_size: &str, addr: &str) {
    let commands = expand_placeholders(
        world,
        &format!(
            r#"
            CREATE UNPACED DOMAIN {{{{domain}}}};
            CREATE SCHEMA item (user_id I64);
            CREATE WIRE JSON SCHEMA item_wire MODE STRICT (user_id integer);
            CREATE WIRE JSON CODEC item_codec FROM WIRE SCHEMA item_wire TO SCHEMA item;
            CREATE RELAY output SCHEMA item UNPARAMETRIZED;
            CREATE PULSAR CLIENT broker
              CONFIG {{ 'addr' = '{addr}', 'max_message_size' = {max_message_size} }};
            START;
            "#
        ),
    );
    let leader = current_leader_node(world).await;
    execute_plexus_commands_on_node(world, &leader, &commands)
        .await
        .assured("the public Pulsar graph is valid");
}

#[given(
    expr = "Pulsar ingestor {string} reads subscription {string} of topic {string} declared \
            {string}"
)]
#[when(
    expr = "Pulsar ingestor {string} reads subscription {string} of topic {string} declared \
            {string}"
)]
async fn pulsar_ingestor_reads_subscription(
    world: &mut ScenarioWorld,
    name: String,
    subscription: String,
    topic: String,
    ownership: String,
) {
    let commands = expand_placeholders(
        world,
        &format!(
            r#"
            CREATE PULSAR TOPIC INGESTOR {name}
              FROM broker TOPIC '{topic}' SUBSCRIPTION '{subscription}' {ownership}
              {SCENARIO_MODE}
              ON QUIESCE SUSPEND DECODE USING item_codec
              TO output INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
            "#
        ),
    );
    let leader = current_leader_node(world).await;
    execute_plexus_commands_on_node(world, &leader, &commands)
        .await
        .assured("the public Pulsar ingestor is valid");
}

/// The node the scenario pins the domain to: one that does not lead the cluster, so that the leader
/// waits for it as it waits for every other node, or the only node there is.
#[given(expr = "the node that runs the Pulsar ingestors is saved as placeholder {string}")]
async fn given_the_node_that_runs_the_ingestors(world: &mut ScenarioWorld, placeholder: String) {
    let leader = current_leader_node(world).await;
    let node_ids = world.cluster().node_ids();
    let runner = match node_ids.iter().find(|node| **node != leader) {
        Some(follower) => follower.clone(),
        None => leader,
    };
    world.placeholders.insert(placeholder, runner);
}

#[given(expr = "Pulsar subscription {string} of topic {string} is provisioned")]
#[when(expr = "Pulsar subscription {string} of topic {string} is provisioned")]
async fn pulsar_subscription_is_provisioned(
    world: &mut ScenarioWorld,
    subscription: String,
    topic: String,
) {
    let subscription = expand_placeholders(world, &subscription);
    let topic = expand_placeholders(world, &topic);
    world
        .cluster()
        .provision_pulsar_subscription(&topic, &subscription)
        .await
        .unwrap_or_else(|error| {
            panic!("failed to provision Pulsar subscription '{subscription}': {error}")
        });
}

#[then(
    expr = "within {string} Pulsar subscription {string} of topic {string} is consumed by {string}"
)]
async fn then_subscription_is_consumed_by(
    world: &mut ScenarioWorld,
    duration: String,
    subscription: String,
    topic: String,
    consumer: String,
) {
    let within = parse_duration_text(&duration).expect("step duration must be a valid duration");
    let subscription = expand_placeholders(world, &subscription);
    let topic = expand_placeholders(world, &topic);
    let consumer = expand_placeholders(world, &consumer);
    let expected = [consumer];
    world
        .cluster()
        .wait_for_pulsar_subscription(&topic, &subscription, within, |observed| {
            let Some(observation) = observed else {
                return false;
            };
            observation.durable && observation.consumer_names == expected
        })
        .await
        .unwrap_or_else(|error| {
            panic!("the subscription is not consumed by exactly {expected:?}: {error}")
        });
}

#[then(
    expr = "within {string} Pulsar subscription {string} of topic {string} has {int} consumer(s)"
)]
async fn then_subscription_has_consumers(
    world: &mut ScenarioWorld,
    duration: String,
    subscription: String,
    topic: String,
    consumers: usize,
) {
    let within = parse_duration_text(&duration).expect("step duration must be a valid duration");
    let subscription = expand_placeholders(world, &subscription);
    let topic = expand_placeholders(world, &topic);
    world
        .cluster()
        .wait_for_pulsar_subscription(&topic, &subscription, within, |observed| {
            let Some(observation) = observed else {
                return false;
            };
            observation.durable && observation.consumer_names.len() == consumers
        })
        .await
        .unwrap_or_else(|error| {
            panic!("the subscription does not have {consumers} consumers: {error}")
        });
}

#[then(expr = "within {string} Pulsar subscription {string} of topic {string} has no consumers")]
async fn then_subscription_has_no_consumers(
    world: &mut ScenarioWorld,
    duration: String,
    subscription: String,
    topic: String,
) {
    then_subscription_has_consumers(world, duration, subscription, topic, 0).await;
}

#[then(expr = "Pulsar topic {string} holds durable subscription {string}")]
async fn then_topic_holds_durable_subscription(
    world: &mut ScenarioWorld,
    topic: String,
    subscription: String,
) {
    let topic = expand_placeholders(world, &topic);
    let subscription = expand_placeholders(world, &subscription);
    let observed = observe_subscription(world, &topic, &subscription).await;
    assert!(
        matches!(
            observed,
            Some(PulsarSubscriptionObservation { durable: true, .. })
        ),
        "Pulsar topic '{topic}' must hold durable subscription '{subscription}', observed \
         {observed:?}"
    );
}

#[then(expr = "Pulsar topic {string} has no durable subscription {string}")]
async fn then_topic_has_no_durable_subscription(
    world: &mut ScenarioWorld,
    topic: String,
    subscription: String,
) {
    let topic = expand_placeholders(world, &topic);
    let subscription = expand_placeholders(world, &subscription);
    let observed = observe_subscription(world, &topic, &subscription).await;
    assert!(
        !matches!(
            observed,
            Some(PulsarSubscriptionObservation { durable: true, .. })
        ),
        "Pulsar topic '{topic}' still holds durable subscription '{subscription}': {observed:?}"
    );
}

#[then(expr = "within {string} Pulsar topic {string} has no durable subscription {string}")]
async fn then_topic_eventually_has_no_durable_subscription(
    world: &mut ScenarioWorld,
    duration: String,
    topic: String,
    subscription: String,
) {
    let within = parse_duration_text(&duration).expect("step duration must be a valid duration");
    let topic = expand_placeholders(world, &topic);
    let subscription = expand_placeholders(world, &subscription);
    world
        .cluster()
        .wait_for_pulsar_subscription(&topic, &subscription, within, |observed| {
            !matches!(
                observed,
                Some(PulsarSubscriptionObservation { durable: true, .. })
            )
        })
        .await
        .unwrap_or_else(|error| panic!("the durable subscription was not removed: {error}"));
}

#[then(
    expr = "Pulsar ingestors in domains {string} and {string} both deliver what topic {string} \
            carries"
)]
async fn then_both_domains_deliver(
    world: &mut ScenarioWorld,
    first: String,
    second: String,
    topic: String,
) {
    struct DomainSubscription {
        domain: String,
        session: TestSession,
    }

    let leader = current_leader_node(world).await;
    let mut subscriptions = Vec::new();
    for domain in [first, second] {
        nervix_primitives::task::consume_budget().await;
        let domain = expand_placeholders(world, &domain);
        let mut session = world
            .cluster()
            .open_session(&leader, &domain)
            .await
            .assured("each declared domain accepts a public session");
        session
            .run_command("CREATE SUBSCRIPTION observed TO output;")
            .await
            .assured("the graph exposes its output relay");
        subscriptions.push(DomainSubscription { domain, session });
    }
    let topic = expand_placeholders(world, &topic);
    world
        .cluster()
        .publish_pulsar(&topic, r#"{"user_id":41}"#)
        .await
        .assured("the fixture broker accepts the input");
    for mut subscription in subscriptions {
        nervix_primitives::task::consume_budget().await;
        let event = subscription
            .session
            .try_next_subscription(Duration::from_secs(30))
            .await
            .assured("the public subscription remains open");
        let event = event.assured("both domains deliver the published input");
        assert!(
            event.payload.contains(r#""user_id":41"#),
            "domain {} delivered {}",
            subscription.domain,
            event.payload
        );
    }
}

/// What the broker's admin API reports of `subscription` of `topic` now.
async fn observe_subscription(
    world: &ScenarioWorld,
    topic: &str,
    subscription: &str,
) -> Option<PulsarSubscriptionObservation> {
    world
        .cluster()
        .pulsar_subscription(topic, subscription)
        .await
        .unwrap_or_else(|error| {
            panic!("failed to observe Pulsar subscription '{subscription}' of '{topic}': {error}")
        })
}

/// The active session observes, in any order, one server error for each line of the step's
/// docstring, whose message contains it. Removals that run at once end in no particular order.
#[then(expr = "within {string} the active session observes a server error containing each line")]
async fn then_the_active_session_observes_a_server_error_for_each_line(
    world: &mut ScenarioWorld,
    duration: String,
    #[step] step: &Step,
) {
    let within = parse_duration_text(&duration).expect("step duration must be a valid duration");
    let mut expected = Vec::new();
    for line in expand_placeholders(world, docstring(step).trim()).lines() {
        expected.push(line.trim().to_string());
    }
    let session = world
        .active_session
        .as_mut()
        .expect("an active session must exist");
    let deadline = Instant::now() + within;
    let mut passed_over = Vec::new();
    while !expected.is_empty() {
        nervix_primitives::task::consume_budget().await;
        let remaining = deadline.saturating_duration_since(Instant::now());
        let event = session
            .try_next_server_error(remaining)
            .await
            .expect("failed while waiting for server errors");
        let Some(event) = event else {
            panic!(
                "timed out waiting for server errors containing {expected:?} within {within:?}; \
                 passed over: {passed_over:?}"
            );
        };
        append_cucumber_log_line(&format!(
            "observed runtime server error level={:?} message={}",
            event.level, event.message
        ));
        let before = expected.len();
        expected.retain(|line| !event.message.contains(line.as_str()));
        if expected.len() == before {
            passed_over.push(event.message);
        }
    }
}
