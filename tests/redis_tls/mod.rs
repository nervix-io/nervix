//! Steps for the TLS a Redis client speaks, in the subscription and the command pool alike.
//!
//! Layer: test harness.
//! - **Owns.** Standing a TLS endpoint with a restricted algorithm offer in front of the scenario's
//!   Redis, installing its authority on a node, judging what its handshakes came to, and starting
//!   real-process clusters whose host trust store cannot be read whole.
//! - **Depends on.** The restricted TLS endpoint, the real-process cluster fixture and the
//!   scenario's placeholders.
//! - **Must not know.** How a connector builds its TLS; scenarios observe that through the
//!   endpoint, the relayed records and public status.

use std::net::SocketAddr;

use cucumber::{given, then};

use super::*;

/// How long a step waits for what a node does with the endpoint. Generous, because a wait for
/// something to happen ends as soon as it does.
const RESTRICTED_ENDPOINT_WAIT: Duration = Duration::from_secs(60);

/// The endpoint the scenario stood in front of its Redis.
fn restricted_endpoint(world: &ScenarioWorld) -> &RestrictedTlsEndpoint {
    world
        .restricted_tls_endpoint
        .as_ref()
        .verified("an earlier step stood the restricted TLS endpoint")
}

/// Stands an endpoint in front of the plain Redis listener that offers only algorithms the default
/// outward TLS policy excludes, and records in placeholder `redis_restricted_tls_addr` the Redis
/// address that reaches the server through it.
#[given("Redis is reached through a TLS endpoint that offers only ChaCha20 and X25519")]
async fn given_redis_is_reached_through_restricted_tls(world: &mut ScenarioWorld) {
    let address = started_dependency(world, REDIS_ADDR);
    let url = url::Url::parse(&address).expect("the Redis address is a URL");
    let host = url
        .host_str()
        .expect("the Redis address has a host")
        .parse::<std::net::IpAddr>()
        .expect("the Redis listener is named by a literal address");
    let port = url.port().expect("the Redis address names its port");
    let endpoint = RestrictedTlsEndpoint::start(SocketAddr::new(host, port))
        .await
        .unwrap_or_else(|error| panic!("the TLS endpoint to {address} could not start: {error}"));
    world.placeholders.insert(
        "redis_restricted_tls_addr".to_string(),
        format!("rediss://{}:{}/", endpoint.host(), endpoint.local_port()),
    );
    world.restricted_tls_endpoint = Some(endpoint);
}

/// Records in `placeholder` the address of the Redis TLS listener under `scheme`, one of the schemes
/// the Redis driver reads a TLS address with.
#[given(expr = "the Redis TLS listener is addressed with scheme {string} as placeholder {string}")]
fn given_redis_tls_listener_is_addressed(
    world: &mut ScenarioWorld,
    scheme: String,
    placeholder: String,
) {
    let address = started_dependency(world, REDIS_TLS_ADDR);
    let listener = address
        .strip_prefix("rediss://")
        .expect("the Redis TLS address carries the rediss scheme");
    world
        .placeholders
        .insert(placeholder, format!("{scheme}://{listener}"));
}

#[given(
    expr = "node {string} has the authority of the restricted TLS endpoint in resource directory \
            {string}"
)]
async fn given_node_has_restricted_endpoint_authority(
    world: &mut ScenarioWorld,
    node_id: String,
    placeholder: String,
) {
    let resource_dir = world
        .cluster()
        .node_base_dir(&node_id)
        .expect("node base dir should exist")
        .join("fixtures")
        .join(&placeholder);
    std::fs::create_dir_all(&resource_dir).expect("fixture directory should be created");
    let file = RestrictedTlsEndpoint::ca_file_name();
    std::fs::copy(
        restricted_endpoint(world).files().join(file),
        resource_dir.join(file),
    )
    .unwrap_or_else(|error| panic!("failed to copy the endpoint's authority: {error}"));
    world
        .placeholders
        .insert(placeholder, resource_dir.display().to_string());
}

#[then("the restricted TLS endpoint refuses a handshake for lack of a common algorithm")]
async fn then_restricted_endpoint_refuses_a_handshake(world: &mut ScenarioWorld) {
    nervix_primitives::time::timeout(
        RESTRICTED_ENDPOINT_WAIT,
        restricted_endpoint(world).refused_at_least(1),
    )
    .await
    .expect("a client under the default policy shares no algorithm with the endpoint");
}

#[then("the restricted TLS endpoint has completed no handshake")]
fn then_restricted_endpoint_completed_no_handshake(world: &mut ScenarioWorld) {
    let completed = restricted_endpoint(world).completed();
    assert_eq!(
        completed, 0,
        "a Redis connection negotiated algorithms the cluster's outward TLS policy excludes"
    );
}

/// Only the child nodes receive these certificate paths, so the scenario runs beside every other
/// one without changing the runner's trust store.
#[given(
    expr = "a {int} node nervix-server process cluster is started with a host TLS trust store \
            that holds the dev authority and cannot be read whole"
)]
async fn given_server_process_cluster_with_partly_unreadable_trust_store_is_started(
    world: &mut ScenarioWorld,
    node_count: usize,
) {
    assert!(
        world.server_process_cluster.is_none(),
        "a scenario starts at most one real-process cluster"
    );
    initialize_scenario_identity(world);
    let authority = world
        .dependencies
        .tls_dir()
        .expect("a TLS dependency must be running")
        .join("ca.pem");
    let authority = std::fs::read(&authority)
        .unwrap_or_else(|error| panic!("failed to read the dev TLS authority: {error}"));
    let started =
        ServerProcessCluster::start_with_partly_unreadable_trust_store(node_count, &authority)
            .await;
    world.server_process_cluster = Some(
        started.unwrap_or_else(|error| panic!("failed to start the real-process cluster: {error}")),
    );
}
