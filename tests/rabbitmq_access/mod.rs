//! Scenario-owned RabbitMQ users and what the broker lets them do.
//!
//! Outside the layer order: a scenario harness.
//!
//! - **Owns.** The users a scenario creates on the shared broker, the address each one connects at,
//!   its permissions on the broker's virtual host, and the exchanges the operator deletes.
//! - **Depends on.** The scenario's RabbitMQ endpoint, the broker's management API and lapin's client.
//! - **Must not know.** Product connectors, how they classify an answer, or any runtime state.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns public RabbitMQ access provisioning")
)]

use lapin::{Connection, ConnectionProperties, options::ExchangeDeleteOptions};
use nervix_test_environment::RABBITMQ_MANAGEMENT_ADDR;

use super::*;

/// How long the broker may take to answer one management request.
const MANAGEMENT_BUDGET: Duration = Duration::from_secs(30);

/// A management request of the operator, who signs in as the broker's default administrator.
async fn manage(
    world: &ScenarioWorld,
    method: reqwest::Method,
    path: &[&str],
    body: Option<serde_json::Value>,
) -> reqwest::StatusCode {
    let address = world
        .dependencies
        .endpoints()
        .get(RABBITMQ_MANAGEMENT_ADDR)
        .assured("RabbitMQ is running");
    let mut endpoint =
        url::Url::parse(address).assured("the management address is an HTTP address");
    endpoint
        .path_segments_mut()
        .assured("an HTTP address takes path segments")
        .push("api")
        .extend(path);
    let client = reqwest::Client::builder()
        .timeout(MANAGEMENT_BUDGET)
        .build()
        .assured("the management client needs no configuration of its own");
    let mut request = client
        .request(method, endpoint)
        .basic_auth("guest", Some("guest"));
    if let Some(body) = body {
        request = request.json(&body);
    }
    let response = request
        .send()
        .await
        .unwrap_or_else(|error| panic!("RabbitMQ did not answer its management API: {error}"));
    response.status()
}

/// The password a scenario's user signs in with.
fn password(user: &str) -> String {
    format!("password-{user}")
}

/// The address `user` connects at, whether or not the broker knows the user yet.
#[given(expr = "RabbitMQ user {string} connects at placeholder {string}")]
async fn given_rabbitmq_user_address(world: &mut ScenarioWorld, user: String, placeholder: String) {
    let user = expand_placeholders(world, &user);
    let address = world
        .dependencies
        .endpoints()
        .get(RABBITMQ_ADDR)
        .assured("RabbitMQ is running");
    let mut address = url::Url::parse(address).assured("the broker's address is an AMQP address");
    address
        .set_username(&user)
        .assured("the broker's address names a host to sign in to");
    address
        .set_password(Some(&password(&user)))
        .assured("the broker's address names a host to sign in to");
    world.placeholders.insert(placeholder, address.into());
}

/// The broker refuses the login of a user it does not know.
#[given(expr = "RabbitMQ user {string} is unknown to the broker")]
async fn given_rabbitmq_user_is_unknown(world: &mut ScenarioWorld, user: String) {
    let user = expand_placeholders(world, &user);
    let status = manage(world, reqwest::Method::GET, &["users", &user], None).await;
    assert_eq!(
        status,
        reqwest::StatusCode::NOT_FOUND,
        "RabbitMQ already knows user '{user}'"
    );
}

/// The user may sign in, and configure, write and read `nothing` or `everything` on the broker's one
/// virtual host. The user is the scenario's own, so no other scenario's access changes.
#[given(expr = "RabbitMQ user {string} may access {word}")]
#[when(expr = "the operator lets RabbitMQ user {string} access {word}")]
async fn rabbitmq_user_may_access(world: &mut ScenarioWorld, user: String, access: String) {
    let user = expand_placeholders(world, &user);
    let names = match access.as_str() {
        "nothing" => "^$",
        "everything" => ".*",
        _ => panic!("a RabbitMQ user may access nothing or everything, not {access}"),
    };
    let created = manage(
        world,
        reqwest::Method::PUT,
        &["users", &user],
        Some(serde_json::json!({ "password": password(&user), "tags": "" })),
    )
    .await;
    assert!(
        created.is_success(),
        "RabbitMQ answered {created} to creating user '{user}'"
    );
    let permitted = manage(
        world,
        reqwest::Method::PUT,
        &["permissions", "/", &user],
        Some(serde_json::json!({ "configure": names, "write": names, "read": names })),
    )
    .await;
    assert!(
        permitted.is_success(),
        "RabbitMQ answered {permitted} to setting the permissions of user '{user}'"
    );
}

#[when(expr = "the operator deletes RabbitMQ exchange {string}")]
async fn when_rabbitmq_exchange_is_deleted(world: &mut ScenarioWorld, exchange: String) {
    let exchange = expand_placeholders(world, &exchange);
    let address = world
        .dependencies
        .endpoints()
        .get(RABBITMQ_ADDR)
        .assured("RabbitMQ is running");
    let deleted = async {
        let connection = Connection::connect(address, ConnectionProperties::default()).await?;
        let channel = connection.create_channel().await?;
        channel
            .exchange_delete(exchange.as_str().into(), ExchangeDeleteOptions::default())
            .await
    };
    deleted
        .await
        .unwrap_or_else(|error| panic!("failed to delete RabbitMQ exchange '{exchange}': {error}"));
}
