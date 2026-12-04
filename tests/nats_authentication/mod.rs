//! NATS authentication and permissions through public Nervix commands and real enforcing brokers.
//!
//! Layer: test harness.
//! - **Owns.** Public test identities, mounted credentials, authenticated message publication, and
//!   the users of the server that refuses some subjects and lookups.
//! - **Depends on.** The scenario harness, test environment and NATS driver.
//! - **Must not know.** Private connector state or authentication implementation.

use std::time::Duration;

use cucumber::{gherkin::Step, given, then};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_primitives::time::Instant;
use nervix_test_environment::{
    NATS_CREDENTIALS_ADDR, NATS_NKEY_ADDR, NATS_PERMISSIONS_ADDR, NATS_TOKEN_ADDR,
};

use super::{
    ScenarioWorld, docstring, expand_placeholders, initialize_scenario_identity,
    parse_duration_text, refresh_dependency_configuration, try_capture_any_subscription_payload,
};

const TOKEN: &str = "nervix-test-token";
const NKEY: &str = include_str!("../../docker/nats/auth-user.nk");
const CREDENTIALS: &str = include_str!("../../docker/nats/auth-user.creds");
/// The seed of the user the permission-enforcing server refuses every publish and subscription on a
/// subject under `refused.`, as `docker/nats/nats-permissions.conf` declares it. Nervix's NATS
/// client logs in with an nkey, a token or credentials, so each restricted user is an nkey user.
const SUBJECTS_SEED: &str = include_str!("../../docker/nats/permissions-subjects.nk");
/// The seed of the user the permission-enforcing server refuses every lookup of a JetStream stream
/// or consumer.
const LOOKUPS_SEED: &str = include_str!("../../docker/nats/permissions-lookups.nk");

#[given("NATS authentication servers are running")]
async fn authentication_servers(world: &mut ScenarioWorld) {
    initialize_scenario_identity(world);
    world
        .dependencies
        .start_nats_auth(&world.test_id)
        .await
        .assured("the authentication- and permission-enforcing NATS servers start");
    refresh_dependency_configuration(world);
    world.placeholders.insert("nats_token".into(), TOKEN.into());
    world
        .placeholders
        .insert("nats_seed".into(), NKEY.trim().into());
}

/// Starts the NATS servers that enforce authentication, among them the one that refuses its users
/// some subjects and lookups at `nats_permissions_addr`, and names the seed of each of its users:
/// `nats_subjects_seed` for the user refused the subjects under `refused.`, and
/// `nats_lookups_seed` for the user refused every JetStream lookup.
#[given("a NATS server that refuses subjects and lookups is running")]
async fn permission_server(world: &mut ScenarioWorld) {
    initialize_scenario_identity(world);
    world
        .dependencies
        .start_nats_auth(&world.test_id)
        .await
        .assured("the authentication- and permission-enforcing NATS servers start");
    refresh_dependency_configuration(world);
    world
        .placeholders
        .insert("nats_subjects_seed".into(), SUBJECTS_SEED.trim().into());
    world
        .placeholders
        .insert("nats_lookups_seed".into(), LOOKUPS_SEED.trim().into());
}

/// Provisions JetStream stream `stream` capturing `subject` on the permission-enforcing server, as
/// its operator does, through the user refused the subjects under `refused.`, whom the server lets
/// manage streams.
#[given(
    expr = "NATS JetStream stream {string} exists for subject {string} on the server that refuses \
            subjects"
)]
async fn permitted_stream(world: &mut ScenarioWorld, stream: String, subject: String) {
    let stream = expand_placeholders(world, &stream);
    let subject = expand_placeholders(world, &subject);
    let address = world
        .dependencies
        .endpoints()
        .get(NATS_PERMISSIONS_ADDR)
        .assured("the permission-enforcing server is running");
    let client = async_nats::ConnectOptions::with_nkey(SUBJECTS_SEED.trim().into())
        .connect(address)
        .await
        .assured("the operator logs in to the permission-enforcing server");
    async_nats::jetstream::new(client)
        .create_stream(async_nats::jetstream::stream::Config {
            name: stream,
            subjects: vec![subject],
            storage: async_nats::jetstream::stream::StorageType::Memory,
            ..Default::default()
        })
        .await
        .assured("the operator provisions the stream");
}

#[given(expr = "node {string} has NATS credentials in resource directory {string}")]
async fn mounted_credentials(world: &mut ScenarioWorld, node: String, placeholder: String) {
    let directory = world
        .cluster()
        .node_base_dir(&node)
        .assured("the node has its own fixture directory")
        .join("fixtures")
        .join(&placeholder);
    std::fs::create_dir_all(&directory)
        .assured("the NATS credentials fixture directory is writable");
    std::fs::write(directory.join("user.creds"), CREDENTIALS)
        .assured("the public test credentials are written before upload");
    world
        .placeholders
        .insert(placeholder, directory.display().to_string());
}

#[then(
    expr = "within {string} repeatedly publishing an authenticated NATS {word} message to subject \
            {string} yields a relay subscription payload"
)]
async fn authenticated_publication(
    world: &mut ScenarioWorld,
    duration: String,
    method: String,
    subject: String,
    #[step] step: &Step,
) {
    let duration = parse_duration_text(&duration).assured("the scenario supplies a valid duration");
    let (endpoint, options) = match method.as_str() {
        "token" => (
            NATS_TOKEN_ADDR,
            async_nats::ConnectOptions::new().token(TOKEN.into()),
        ),
        "nkey" => (
            NATS_NKEY_ADDR,
            async_nats::ConnectOptions::new().nkey(NKEY.trim().into()),
        ),
        "credentials" => (
            NATS_CREDENTIALS_ADDR,
            async_nats::ConnectOptions::with_credentials(CREDENTIALS)
                .assured("the fixture holds an account-signed JWT and its user seed"),
        ),
        _ => panic!("the scenario names one of the three declared authentication methods"),
    };
    let address = world
        .dependencies
        .endpoints()
        .get(endpoint)
        .assured("the enforcing server is running");
    let client = options
        .connect(address)
        .await
        .assured("the fixture client authenticates to the real broker");
    let subject = expand_placeholders(world, &subject);
    let payload = expand_placeholders(world, docstring(step));
    let deadline = Instant::now()
        .checked_add(duration)
        .assured("the scenario deadline fits the clock");
    loop {
        nervix_primitives::task::consume_budget().await;
        client
            .publish(subject.clone(), payload.clone().into())
            .await
            .assured("the authenticated publisher queues the fixture");
        client
            .flush()
            .await
            .assured("the enforcing broker receives the fixture");
        if try_capture_any_subscription_payload(world, Duration::from_millis(500)).await {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "authenticated {method} publication did not traverse the Nervix ingestor and emitter"
        );
    }
}
