//! A Pulsar broker's setup that decides what it answers a Pulsar entity, outside the product layer
//! order.
//!
//! Layer: test harness.
//! - **Owns.** A namespace of the shared broker that creates no topics and no subscriptions, the
//!   topics and subscriptions an operator creates there, and a shadow topic, which refuses every
//!   message a producer sends it.
//! - **Depends on.** The shared broker's admin API and the scenario's placeholders.
//! - **Must not know.** How the Pulsar connector reads a broker's answers, or its private state.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the public scenario boundary declared above")
)]

use std::time::Duration;

use cucumber::{gherkin::Step, given, when};
use meticulous::{OptionExt as _, ResultExt as _};
use pulsar::{Pulsar, TokioExecutor};

use super::{ScenarioWorld, docstring, expand_placeholders};
use crate::common::dependencies::{PULSAR_ADDR, PULSAR_ADMIN_ADDR};

/// The tenant every namespace the scenarios name belongs to, which the standalone broker creates.
const TENANT: &str = "public";

/// The property that makes a topic the shadow of another, as Pulsar's admin client writes it.
const SHADOW_SOURCE: &str = "PULSAR.SHADOW_SOURCE";

fn admin_client() -> reqwest::Client {
    reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(30))
        .build()
        .assured("the harness bounds each admin request")
}

/// The admin address of what `segments` name under the shared broker's admin API.
fn admin_url(world: &ScenarioWorld, segments: &[&str]) -> url::Url {
    let admin = world
        .dependencies
        .endpoints()
        .get(PULSAR_ADMIN_ADDR)
        .assured("the scenario started the shared Pulsar broker");
    let mut url = url::Url::parse(admin).assured("the admin address is a URL");
    url.path_segments_mut()
        .assured("the admin address has a host")
        .clear()
        .extend(["admin", "v2"])
        .extend(segments);
    url
}

/// Sends an operator's request and requires the broker to carry it out.
async fn operate(request: reqwest::RequestBuilder, what: &str) {
    let response = request
        .send()
        .await
        .unwrap_or_else(|error| panic!("the broker answers its operator, who {what}: {error}"));
    let status = response.status();
    let body = response.text().await.unwrap_or_default();
    assert!(
        status.is_success(),
        "the operator {what}, and the broker answered {status}: {body}"
    );
}

/// The namespace's policies decide from its creation that the broker creates no topic a client
/// names and no subscription a consumer joins, so no broker serves the namespace under any other
/// policy.
#[given(expr = "Pulsar namespace {string} creates no topics or subscriptions")]
async fn given_namespace_creates_nothing(world: &mut ScenarioWorld, namespace: String) {
    let namespace = expand_placeholders(world, &namespace);
    let policies = serde_json::json!({
        "autoTopicCreationOverride": { "allowAutoTopicCreation": false },
        "autoSubscriptionCreationOverride": { "allowAutoSubscriptionCreation": false },
    });
    operate(
        admin_client()
            .put(admin_url(world, &["namespaces", TENANT, &namespace]))
            .json(&policies),
        "creates a namespace whose broker creates nothing in it",
    )
    .await;
    let response = admin_client()
        .get(admin_url(world, &["namespaces", TENANT, &namespace]))
        .send()
        .await
        .assured("the broker answers its operator")
        .error_for_status()
        .assured("the broker reports the namespace it created");
    let observed: serde_json::Value = response
        .json()
        .await
        .assured("the broker reports a namespace's policies as JSON");
    assert_eq!(
        observed["autoTopicCreationOverride"]["allowAutoTopicCreation"],
        serde_json::Value::Bool(false),
        "the namespace creates no topics: {observed}"
    );
    assert_eq!(
        observed["autoSubscriptionCreationOverride"]["allowAutoSubscriptionCreation"],
        serde_json::Value::Bool(false),
        "the namespace creates no subscriptions: {observed}"
    );
}

/// An operator creates the topic, which the broker of its namespace would not create itself.
#[given(expr = "Pulsar topic {string} of namespace {string} exists")]
#[when(expr = "Pulsar topic {string} of namespace {string} is created")]
async fn topic_of_namespace_is_created(
    world: &mut ScenarioWorld,
    topic: String,
    namespace: String,
) {
    let topic = expand_placeholders(world, &topic);
    let namespace = expand_placeholders(world, &namespace);
    operate(
        admin_client().put(admin_url(
            world,
            &["persistent", TENANT, &namespace, &topic],
        )),
        "creates a topic",
    )
    .await;
}

/// An operator creates the subscription, which the broker of its namespace would not create when a
/// consumer joins it.
#[when(expr = "Pulsar subscription {string} of topic {string} of namespace {string} is created")]
async fn subscription_of_namespace_is_created(
    world: &mut ScenarioWorld,
    subscription: String,
    topic: String,
    namespace: String,
) {
    let subscription = expand_placeholders(world, &subscription);
    let topic = expand_placeholders(world, &topic);
    let namespace = expand_placeholders(world, &namespace);
    operate(
        admin_client().put(admin_url(
            world,
            &[
                "persistent",
                TENANT,
                &namespace,
                &topic,
                "subscription",
                &subscription,
            ],
        )),
        "creates a subscription",
    )
    .await;
}

/// The shadow topic takes its messages from its source alone, so its broker refuses every message a
/// producer sends it with a `NotAllowedError` whose reason the Pulsar outcomes do not name.
#[given(expr = "Pulsar topic {string} is a shadow topic of {string}")]
async fn given_shadow_topic(world: &mut ScenarioWorld, shadow: String, source: String) {
    let shadow = expand_placeholders(world, &shadow);
    let source = expand_placeholders(world, &source);
    operate(
        admin_client().put(admin_url(
            world,
            &["persistent", TENANT, "default", &source],
        )),
        "creates the source topic",
    )
    .await;
    let properties = serde_json::json!({
        SHADOW_SOURCE: format!("persistent://{TENANT}/default/{source}"),
    });
    operate(
        admin_client()
            .put(admin_url(
                world,
                &["persistent", TENANT, "default", &shadow],
            ))
            .json(&properties),
        "creates the shadow topic of the source",
    )
    .await;
    let response = admin_client()
        .get(admin_url(
            world,
            &["persistent", TENANT, "default", &shadow, "properties"],
        ))
        .send()
        .await
        .assured("the broker answers its operator")
        .error_for_status()
        .assured("the broker reports the shadow topic's properties");
    let observed: serde_json::Value = response
        .json()
        .await
        .assured("the broker reports a topic's properties as JSON");
    let recorded = observed[SHADOW_SOURCE]
        .as_str()
        .verified("the broker records the shadow topic's source among its properties");
    assert!(
        recorded.ends_with(&source),
        "the shadow topic's source is '{recorded}', expected '{source}'"
    );
}

/// Another application publishes the message to the topic of the namespace, as one would.
#[when(expr = "Pulsar message is published to topic {string} of namespace {string}")]
async fn message_is_published_to_topic_of_namespace(
    world: &mut ScenarioWorld,
    topic: String,
    namespace: String,
    #[step] step: &Step,
) {
    let topic = expand_placeholders(world, &topic);
    let namespace = expand_placeholders(world, &namespace);
    let payload = expand_placeholders(world, docstring(step));
    let address = world
        .dependencies
        .endpoints()
        .get(PULSAR_ADDR)
        .assured("the scenario started the shared Pulsar broker")
        .to_owned();
    let client: Pulsar<TokioExecutor> = Pulsar::builder(address, TokioExecutor)
        .build()
        .await
        .assured("the shared broker accepts the scenario's client");
    let mut producer = client
        .producer()
        .with_topic(format!("persistent://{TENANT}/{namespace}/{topic}"))
        .build()
        .await
        .assured("the broker takes a producer of a topic that exists");
    producer
        .send_non_blocking(payload.into_bytes())
        .await
        .assured("the producer takes the message")
        .await
        .assured("the broker stores the message");
}
