//! The external services the Nervix test and benchmark suites run against.
//!
//! Outside the layer order: a harness. It may name any layer, and no product code may name it.
//!
//! - **Owns.** Container lifecycle, the in-process DNS authority tests point resolvers at, the
//!   followed output of the OpenTelemetry Collector and the exports its debug exporter printed,
//!   the addresses and TLS material a run is given, its shared Postgres observation clients, and
//!   the parallelism budget it is allowed.
//! - **Depends on.** Container and process management, SQLx, and the DNS message grammar.
//! - **Must not know.** Nervix. It provisions what a test points Nervix at; the entities themselves
//!   are always provisioned explicitly, never as a side effect of the product starting.

#![cfg_attr(
    nervix_lint,
    nervix::context(
        outside,
        reason = "this harness provisions and observes external test services"
    )
)]

use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet},
    env,
    ffi::OsString,
    fmt, fs, io,
    num::NonZeroUsize,
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};

use arch_into::ArchInto as _;
use error_stack::Report;
use meticulous::OptionExt as _;
use nervix_primitives::sync::StdArc;
use nervix_recovery::Discarded as _;
use tempfile::{NamedTempFile, TempDir, tempdir, tempdir_in};
use testcontainers::{
    ContainerAsync, ContainerRequest, CopyTargetOptions, GenericBuildableImage, GenericImage,
    Image, ImageExt, ReuseDirective, TestcontainersError,
    bollard::{
        Docker, errors::Error as DockerError, query_parameters::RemoveContainerOptionsBuilder,
    },
    core::{
        BuildImageOptions, CmdWaitFor, ContainerPort, ContainerState, ExecCommand,
        IntoContainerPort, WaitFor,
        client::ClientError,
        wait::{HttpWaitStrategy, LogWaitStrategy},
    },
    runners::{AsyncBuilder, AsyncRunner},
};
use thiserror::Error;

pub mod collector_exports;
pub mod collector_output;
pub mod counting_redis;
pub mod dns_authority;
mod http_readiness;
mod kafka_token_server;
mod postgres_clients;
mod pulsar_auth;
mod reaper;
mod redis;
pub mod restartable_kafka;
pub mod restartable_pulsar;
pub mod restartable_rabbitmq;

use collector_output::{CollectorFollower, CollectorOutput};
use http_readiness::HttpReadiness;
pub use postgres_clients::PostgresClients;
use reaper::ResourceReaper;
use restartable_kafka::KafkaRun;

const STARTUP_TIMEOUT: Duration = Duration::from_secs(120);
const REUSABLE_READY_TIMEOUT: Duration = Duration::from_secs(30);
const TEST_CONCURRENCY_FACTOR_ENV: &str = "NERVIX_TEST_CONCURRENCY_FACTOR";
const TESTCONTAINERS_MODE_ENV: &str = "NERVIX_TESTCONTAINERS_MODE";
const TESTCONTAINERS_COMMAND_ENV: &str = "TESTCONTAINERS_COMMAND";
const TESTCONTAINERS_CONFIG_LABEL: &str = "com.nervix.testcontainers.config-hash";
const TESTCONTAINERS_ROLE_LABEL: &str = "com.nervix.testcontainers.role";
const TESTCONTAINERS_REUSABLE_LABEL: &str = "com.nervix.testcontainers.reusable";
const KAFKA_PLAINTEXT_PORT: ContainerPort = ContainerPort::Tcp(9092);
const KAFKA_TLS_PORT: ContainerPort = ContainerPort::Tcp(9094);
const KAFKA_SASL_PORT: ContainerPort = ContainerPort::Tcp(9096);
const KAFKA_SCRAM_PORT: ContainerPort = ContainerPort::Tcp(9097);
const KAFKA_OAUTH_PORT: ContainerPort = ContainerPort::Tcp(9098);
const KAFKA_START_SCRIPT: &str = "/opt/kafka/nervix_testcontainers_start.sh";
const KAFKA_KEYSTORE_PASSWORD: &str = "nervix-test-kafka";
/// Where the broker finds the key set the OAUTH listener verifies a token's signature with, one
/// path for both of its spellings below.
macro_rules! kafka_oauth_jwks_path {
    () => {
        "/etc/kafka/secrets/oauth-jwks.json"
    };
}
/// The key set's file in the broker's container. The broker reads it once, as the listener starts,
/// so the broker needs the token server neither to start nor to verify a token.
const KAFKA_OAUTH_JWKS_PATH: &str = kafka_oauth_jwks_path!();
/// The same file as the URL Kafka's token validator reads a key set from.
const KAFKA_OAUTH_JWKS_URL: &str = concat!("file://", kafka_oauth_jwks_path!());
/// The broker's listener inside its container, which Kafka's tools there use.
const KAFKA_CONTAINER_LISTENER: &str = "localhost:9093";
/// The fewest SCRAM-SHA-512 iterations Kafka accepts for a credential: a scenario's password
/// protects nothing, so a sign-in derives its key in as few rounds as the broker allows.
const KAFKA_SCRAM_ITERATIONS: u32 = 4096;
const OTEL_COLLECTOR_CONFIG: &[u8] =
    include_bytes!("../../../docker/opentelemetry-collector/config.yaml");
const DEPENDENCY_CONFIGURATION_SOURCE: &[u8] = include_bytes!("lib.rs");
const DEPENDENCY_CONFIGURATION_FILES: &[&[u8]] = &[
    include_bytes!("http_readiness.rs"),
    include_bytes!("kafka_token_server.rs"),
    include_bytes!("redis.rs"),
    include_bytes!("../../../docker/clickhouse/https.xml"),
    include_bytes!("../../../docker/mock-server/Dockerfile"),
    include_bytes!("../../../docker/mock-server/app.py"),
    include_bytes!("../../../docker/nats/nats-tls.conf"),
    include_bytes!("../../../docker/nats/nats-token.conf"),
    include_bytes!("../../../docker/nats/nats-nkey.conf"),
    include_bytes!("../../../docker/nats/nats-jwt.conf"),
    include_bytes!("../../../docker/nats/nats-permissions.conf"),
    OTEL_COLLECTOR_CONFIG,
    include_bytes!("../../../docker/prometheus/prometheus.yml"),
    include_bytes!("../../../docker/prometheus/web.yml"),
    include_bytes!("../../../docker/rabbitmq/rabbitmq.conf"),
    include_bytes!("../../../docker/redis/redis.conf"),
];

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TestParallelism {
    available_cpus: NonZeroUsize,
}

#[derive(Clone, Copy, Debug, clap::Args)]
pub struct TestParallelismArgs {
    /// Multiplier applied to the detected CPU count for default scenario concurrency.
    /// The absolute `--concurrency` option takes precedence when both are set.
    #[arg(
        long,
        env = TEST_CONCURRENCY_FACTOR_ENV,
        default_value = "1",
        value_name = "FACTOR"
    )]
    concurrency_factor: NonZeroUsize,
}

impl TestParallelismArgs {
    pub const fn concurrency_factor(self) -> NonZeroUsize {
        self.concurrency_factor
    }
}

impl TestParallelism {
    pub fn detect() -> Self {
        Self::from_available_cpus(
            nervix_primitives::thread::available_parallelism().unwrap_or(NonZeroUsize::MIN),
        )
    }

    const fn from_available_cpus(available_cpus: NonZeroUsize) -> Self {
        Self { available_cpus }
    }

    pub fn max_concurrent_scenarios(self, concurrency_factor: NonZeroUsize) -> usize {
        self.available_cpus
            .get()
            .checked_mul(concurrency_factor.get())
            .assured(
                "the test command line supplies a small scenario multiplier, not a value near \
                 usize::MAX",
            )
    }

    pub const fn tokio_worker_threads(self) -> usize {
        self.available_cpus.get()
    }
}

/// The root of the workspace this crate was built in, which holds the fixtures, tools and scripts
/// a test reads.
pub fn workspace_root() -> PathBuf {
    let crate_directory = Path::new(env!("CARGO_MANIFEST_DIR"));
    let root = crate_directory
        .ancestors()
        .nth(2)
        .assured("this crate lies in `crates/` of the workspace");
    root.to_path_buf()
}

pub const KAFKA_ADDR: &str = "kafka_addr";
pub const KAFKA_TLS_ADDR: &str = "kafka_tls_addr";
pub const KAFKA_SASL_ADDR: &str = "kafka_sasl_addr";
/// The broker's listener that signs a client in with SCRAM-SHA-512 over TLS. It presents the
/// scenario certificate authority's certificate for `localhost` and accepts the users a scenario
/// creates with [`DependencyEnvironment::create_kafka_scram_user`].
pub const KAFKA_SCRAM_ADDR: &str = "kafka_scram_addr";
/// The broker's listener that signs a client in with an OAUTHBEARER token over TLS. It presents the
/// scenario certificate authority's certificate for `localhost` and accepts only a token that the
/// token server at [`KAFKA_TOKEN_URL`] signed for the audience [`KAFKA_TOKEN_SCOPE`] names.
pub const KAFKA_OAUTH_ADDR: &str = "kafka_oauth_addr";
/// The token endpoint the OAUTH listener's tokens come from, over HTTPS with the scenario
/// certificate authority's certificate for `localhost`. It issues a token only to a client a
/// scenario admitted with its secret through [`DependencyEnvironment::admit_kafka_token_client`],
/// authenticated as RFC 6749 `client_secret_basic`.
pub const KAFKA_TOKEN_URL: &str = "kafka_token_url";
/// The scope a client asks [`KAFKA_TOKEN_URL`] for to get a token the OAUTH listener accepts: the
/// token server issues the token for the audience of that name. A token for any other scope is
/// refused by the broker.
pub const KAFKA_TOKEN_SCOPE: &str = "kafka_token_scope";
pub const KAFKA_DOCKER_ADDR: &str = "kafka_docker_addr";
pub const KAFKA_DOCKER_NETWORK: &str = "kafka_docker_network";
pub const PULSAR_ADDR: &str = "pulsar_addr";
pub const PULSAR_TLS_ADDR: &str = "pulsar_tls_addr";
pub const PULSAR_ADMIN_ADDR: &str = "pulsar_admin_addr";
/// The TLS port of the Pulsar broker, dialled through a loopback address its certificate does not
/// name.
pub const PULSAR_TLS_UNNAMED_ADDR: &str = "pulsar_tls_unnamed_addr";
/// The plaintext port of the broker that authenticates its clients, which refuses a client without
/// [`PULSAR_AUTH_TOKEN`].
pub const PULSAR_AUTH_ADDR: &str = "pulsar_auth_addr";
/// The TLS port of the broker that authenticates its clients, which refuses a client that presents
/// no certificate of the scenario certificate authority.
pub const PULSAR_AUTH_TLS_ADDR: &str = "pulsar_auth_tls_addr";
/// A token the broker at [`PULSAR_AUTH_ADDR`] accepts.
pub const PULSAR_AUTH_TOKEN: &str = "pulsar_auth_token";
/// A well-formed token signed by a key the broker at [`PULSAR_AUTH_ADDR`] does not hold.
pub const PULSAR_AUTH_FORGED_TOKEN: &str = "pulsar_auth_forged_token";
pub const RABBITMQ_ADDR: &str = "rabbitmq_addr";
pub const RABBITMQ_MANAGEMENT_ADDR: &str = "rabbitmq_management_addr";
pub const RABBITMQ_TLS_ADDR: &str = "rabbitmq_tls_addr";
pub const REDIS_ADDR: &str = "redis_addr";
pub const REDIS_TLS_ADDR: &str = "redis_tls_addr";
/// The plain port of the separate Redis instance that refuses a bulk string longer than one MiB.
pub const REDIS_SMALL_BULK_LIMIT_ADDR: &str = "redis_small_bulk_limit_addr";
pub const REDIS_REQUIRED_PASSWORD_ADDR: &str = "redis_required_password_addr";
pub const MQTT_ADDR: &str = "mqtt_addr";
pub const MQTT_TLS_ADDR: &str = "mqtt_tls_addr";
/// Listeners that cap subscription grants below the ordinary broker's QoS 2 maximum.
pub const MQTT_QOS0_ADDR: &str = "mqtt_qos0_addr";
pub const MQTT_QOS1_ADDR: &str = "mqtt_qos1_addr";
/// A listener of the same MQTT broker that holds a client to a keep-alive of
/// [`MQTT_SHORT_KEEPALIVE`]: it announces that keep-alive in every CONNACK, checks it every second,
/// and lets a subscriber hold as many unacknowledged publishes as its own Receive Maximum asks
/// for, where the default listener holds it to 32.
pub const MQTT_SHORT_KEEPALIVE_ADDR: &str = "mqtt_short_keepalive_addr";
/// The keep-alive the listener at [`MQTT_SHORT_KEEPALIVE_ADDR`] holds its clients to. The broker
/// closes a connection that sends nothing for one and a half of it.
pub const MQTT_SHORT_KEEPALIVE: Duration = Duration::from_secs(10);
/// A listener of the same MQTT broker that authenticates every client: it accepts only the user
/// named by [`MQTT_AUTH_USERNAME`] with the password named by [`MQTT_AUTH_PASSWORD`], and refuses a
/// client that writes no credentials or other ones. Every other listener admits clients without
/// credentials, and the broker routes publishes across all of them.
pub const MQTT_AUTH_ADDR: &str = "mqtt_auth_addr";
/// The username the listener at [`MQTT_AUTH_ADDR`] accepts.
pub const MQTT_AUTH_USERNAME: &str = "mqtt_auth_username";
/// The password the listener at [`MQTT_AUTH_ADDR`] accepts with [`MQTT_AUTH_USERNAME`].
pub const MQTT_AUTH_PASSWORD: &str = "mqtt_auth_password";
/// The broker's HTTP management API, which reports each connected client's identity, username and
/// negotiated keep-alive. A request authenticates with [`MQTT_API_KEY`] and [`MQTT_API_SECRET`].
pub const MQTT_API_ADDR: &str = "mqtt_api_addr";
/// The key of the management API credential the broker is started with.
pub const MQTT_API_KEY: &str = "nervix-scenarios";
/// The secret of the management API credential the broker is started with.
pub const MQTT_API_SECRET: &str = "nervix-scenarios-api-secret";
/// The values behind [`MQTT_AUTH_USERNAME`] and [`MQTT_AUTH_PASSWORD`].
const MQTT_AUTH_USERNAME_VALUE: &str = "nervix-mqtt-user";
const MQTT_AUTH_PASSWORD_VALUE: &str = "nervix-mqtt-password";
pub const NATS_ADDR: &str = "nats_addr";
pub const NATS_TLS_ADDR: &str = "nats_tls_addr";
pub const NATS_TOKEN_ADDR: &str = "nats_token_addr";
pub const NATS_NKEY_ADDR: &str = "nats_nkey_addr";
pub const NATS_CREDENTIALS_ADDR: &str = "nats_credentials_addr";
/// The JetStream server that refuses its public test users some subjects and lookups.
pub const NATS_PERMISSIONS_ADDR: &str = "nats_permissions_addr";
pub const SQS_ENDPOINT: &str = "sqs_endpoint";
pub const SQS_TLS_ENDPOINT: &str = "sqs_tls_endpoint";
pub const CLICKHOUSE_ADDR: &str = "clickhouse_addr";
pub const CLICKHOUSE_TLS_ADDR: &str = "clickhouse_tls_addr";
pub const POSTGRES_ADDR: &str = "postgres_addr";
pub const POSTGRES_TLS_ADDR: &str = "postgres_tls_addr";
pub const MYSQL_ADDR: &str = "mysql_addr";
pub const MYSQL_TLS_ADDR: &str = "mysql_tls_addr";
pub const MONGODB_ADDR: &str = "mongodb_addr";
pub const MONGODB_TLS_ADDR: &str = "mongodb_tls_addr";
pub const MONGODB_MTLS_ADDR: &str = "mongodb_mtls_addr";
pub const MONGODB_REPLICA_SET_ADDR: &str = "mongodb_replica_set_addr";
pub const PROMETHEUS_ADDR: &str = "prometheus_addr";
pub const PROMETHEUS_TLS_ADDR: &str = "prometheus_tls_addr";
pub const MOCK_HTTP_ADDR: &str = "mock_http_addr";
pub const MOCK_HTTPS_ADDR: &str = "mock_https_addr";
pub const MOCK_WS_ADDR: &str = "mock_ws_addr";
pub const MOCK_WSS_ADDR: &str = "mock_wss_addr";
pub const RUSTFS_ADDR: &str = "rustfs_addr";
/// RustFS behind a TLS front that presents the dev CA's node certificate and requires a client
/// certificate the same CA issued.
pub const RUSTFS_TLS_ADDR: &str = "rustfs_tls_addr";
pub const ICEBERG_REST_ADDR: &str = "iceberg_rest_addr";
/// The Iceberg REST catalog behind the TLS front of [`RUSTFS_TLS_ADDR`], with the same server and
/// client certificate rules.
pub const ICEBERG_REST_TLS_ADDR: &str = "iceberg_rest_tls_addr";
pub const GCS_ADDR: &str = "gcs_addr";
pub const AZURITE_ADDR: &str = "azurite_addr";
pub const QUICKWIT_ADDR: &str = "quickwit_addr";
pub const OTLP_ADDR: &str = "otlp_addr";
pub const OTEL_COLLECTOR_GRPC_ADDR: &str = "otel_collector_grpc_addr";
pub const OTEL_COLLECTOR_HTTP_ADDR: &str = "otel_collector_http_addr";
pub const JAEGER_ADDR: &str = "jaeger_addr";
pub const SENTRY_ADDR: &str = "sentry_addr";
pub const SENTRY_DSN: &str = "sentry_dsn";

#[derive(Clone, Default)]
pub struct DependencyEndpoints {
    values: BTreeMap<String, String>,
    tls_ca_pem: Option<Vec<u8>>,
    tls_ca_path: Option<PathBuf>,
    tls_identity_path: Option<PathBuf>,
}

impl fmt::Debug for DependencyEndpoints {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DependencyEndpoints")
            .field("endpoint_keys", &self.values.keys().collect::<Vec<_>>())
            .field("tls_configured", &self.tls_ca_pem.is_some())
            .finish()
    }
}

impl DependencyEndpoints {
    pub fn get(&self, key: &str) -> io::Result<&str> {
        let Some(value) = self.values.get(key) else {
            return Err(io::Error::other(format!(
                "dependency endpoint '{key}' is unavailable; start that dependency before \
                 requesting its endpoint"
            )));
        };
        Ok(value.as_str())
    }

    pub fn tls_ca_pem(&self) -> io::Result<Vec<u8>> {
        self.tls_ca_pem.clone().ok_or_else(|| {
            io::Error::other("TLS materials are unavailable; start a TLS dependency first")
        })
    }

    pub fn tls_ca_path(&self) -> io::Result<&Path> {
        self.tls_ca_path.as_deref().ok_or_else(|| {
            io::Error::other("TLS materials are unavailable; start a TLS dependency first")
        })
    }

    pub fn tls_identity_path(&self) -> io::Result<&Path> {
        self.tls_identity_path.as_deref().ok_or_else(|| {
            io::Error::other("TLS materials are unavailable; start a TLS dependency first")
        })
    }

    pub fn apply_placeholders(&self, placeholders: &mut BTreeMap<String, String>) {
        placeholders.extend(self.values.clone());
    }

    fn insert(&mut self, key: &str, value: String) {
        self.values.insert(key.to_string(), value);
    }

    fn set_tls(&mut self, tls: &TlsMaterials) {
        self.tls_ca_pem = Some(tls.ca_pem.clone());
        self.tls_ca_path = Some(tls.ca_path.clone());
        self.tls_identity_path = Some(tls.identity_path.clone());
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ContainerMode {
    Ephemeral,
    Reusable,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ContainerReadiness {
    MappedTcp(ContainerPort),
    Http {
        port: ContainerPort,
        path: &'static str,
        /// The token a dependency that authenticates its HTTP API takes for this request.
        bearer_token: Option<&'static str>,
    },
    Running,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ManagedContainerInfo {
    id: String,
    host_ports: Vec<(ContainerPort, u16)>,
}

impl ManagedContainerInfo {
    pub fn id(&self) -> &str {
        &self.id
    }

    pub fn host_port(&self, container_port: ContainerPort) -> Option<u16> {
        self.host_ports
            .iter()
            .find_map(|(port, host_port)| (*port == container_port).then_some(*host_port))
    }
}

impl ContainerMode {
    pub fn from_environment() -> Self {
        match env::var(TESTCONTAINERS_MODE_ENV).as_deref() {
            Err(env::VarError::NotPresent) | Ok("") | Ok("ephemeral") => Self::Ephemeral,
            Ok("reusable") => Self::Reusable,
            Ok(value) => panic!(
                "{TESTCONTAINERS_MODE_ENV} must be 'ephemeral' or 'reusable', found {value:?}"
            ),
            Err(env::VarError::NotUnicode(_)) => {
                panic!("{TESTCONTAINERS_MODE_ENV} must contain valid UTF-8")
            }
        }
    }

    fn is_reusable(self) -> bool {
        self == Self::Reusable
    }
}

pub fn configure_process_lifecycle(mode: ContainerMode) {
    let command = if mode.is_reusable() { "keep" } else { "remove" };
    // SAFETY: callers must invoke this before creating the Tokio runtime or any other worker
    // threads. Testcontainers reads this process-wide lifecycle setting lazily.
    unsafe { env::set_var(TESTCONTAINERS_COMMAND_ENV, command) };
}

#[derive(Debug)]
pub struct DependencyEnvironment {
    running: BTreeSet<&'static str>,
    containers: Vec<RunningContainer>,
    /// The follower of the OpenTelemetry Collector's output, once the Collector started.
    otel_collector_output: Option<CollectorFollower>,
    postgres_clients: Option<PostgresClients>,
    endpoints: DependencyEndpoints,
    tls: Option<TlsMaterials>,
    tls_configuration_hash: Option<String>,
    scope: String,
    mode: ContainerMode,
    reaper: ResourceReaper,
}

impl DependencyEnvironment {
    pub fn from_environment(scope: impl Into<String>) -> Self {
        Self::new(scope, ContainerMode::from_environment())
    }

    pub fn new(scope: impl Into<String>, mode: ContainerMode) -> Self {
        Self {
            running: BTreeSet::new(),
            containers: Vec::new(),
            otel_collector_output: None,
            postgres_clients: None,
            endpoints: DependencyEndpoints::default(),
            tls: None,
            tls_configuration_hash: None,
            scope: scope.into(),
            mode,
            reaper: ResourceReaper::new(!mode.is_reusable()),
        }
    }

    pub fn endpoints(&self) -> &DependencyEndpoints {
        &self.endpoints
    }

    /// The shared observation clients, once Postgres is ready on both transports.
    pub fn postgres_clients(&self) -> Option<PostgresClients> {
        self.postgres_clients.clone()
    }

    pub fn tls_dir(&self) -> io::Result<&Path> {
        let Some(tls) = &self.tls else {
            return Err(io::Error::other(
                "TLS materials are unavailable; start a TLS dependency first",
            ));
        };
        Ok(tls.dir.path())
    }

    pub fn container_ids(&self) -> Vec<String> {
        self.containers.iter().map(RunningContainer::id).collect()
    }

    pub fn reset_dependency(&mut self, dependency: &'static str) {
        self.running.remove(dependency);
    }

    pub async fn container_exists(id: &str) -> io::Result<bool> {
        container_exists_by_name_or_id(id).await
    }

    pub async fn force_remove_container(id: &str) -> io::Result<()> {
        remove_container_by_name_or_id(id).await
    }

    pub async fn start_generic<Build>(
        &mut self,
        role: &'static str,
        operation: &'static str,
        readiness: ContainerReadiness,
        mapped_ports: &[ContainerPort],
        build: Build,
    ) -> io::Result<ManagedContainerInfo>
    where
        Build: FnMut() -> ContainerRequest<GenericImage>,
    {
        if !self.mark_starting(role).await? {
            return Err(io::Error::other(format!(
                "dependency container role '{role}' is already running in this environment"
            )));
        }
        let result = self
            .start_container_with_readiness(role, readiness, operation, build)
            .await;
        let container = match result {
            Ok(container) => container,
            Err(error) => {
                self.running.remove(role);
                return Err(error);
            }
        };
        let mut host_ports = Vec::with_capacity(mapped_ports.len());
        for port in mapped_ports {
            let host_port = match container.get_host_port_ipv4(*port).await {
                Ok(host_port) => host_port,
                Err(error) => {
                    self.running.remove(role);
                    return Err(testcontainers_error(operation)(error));
                }
            };
            host_ports.push((*port, host_port));
        }
        let info = ManagedContainerInfo {
            id: container.id().to_string(),
            host_ports,
        };
        self.containers.push(RunningContainer::Generic(container));
        Ok(info)
    }

    pub async fn start_kafka(&mut self) -> io::Result<()> {
        self.start_kafka_running(KafkaRun::Once).await
    }

    async fn start_kafka_running(&mut self, run: KafkaRun) -> io::Result<()> {
        if !self.mark_starting("kafka").await? {
            return Ok(());
        }
        let tls = self.ensure_tls()?.clone();
        let network = self.network_name("kafka-stack");
        let container_name = self.container_name("kafka");
        let container = self
            .start_container("kafka", KAFKA_PLAINTEXT_PORT, "Kafka", || {
                let request = KafkaImage::new(container_name.clone(), run)
                    .with_container_name(&container_name)
                    .with_copy_to(
                        "/etc/kafka/secrets/kafka.keystore.p12",
                        tls.kafka_keystore.clone(),
                    )
                    .with_copy_to(
                        "/etc/kafka/secrets/kafka_keystore_creds",
                        KAFKA_KEYSTORE_PASSWORD.as_bytes().to_vec(),
                    )
                    .with_copy_to(
                        "/etc/kafka/secrets/kafka_key_creds",
                        KAFKA_KEYSTORE_PASSWORD.as_bytes().to_vec(),
                    )
                    .with_copy_to(KAFKA_OAUTH_JWKS_PATH, kafka_token_server::broker_key_set())
                    .with_startup_timeout(STARTUP_TIMEOUT);
                run.resolve_itself(request, &container_name, &network)
            })
            .await?;
        let plaintext_port = container
            .get_host_port_ipv4(KAFKA_PLAINTEXT_PORT)
            .await
            .map_err(testcontainers_error("Kafka plaintext port"))?;
        let tls_port = container
            .get_host_port_ipv4(KAFKA_TLS_PORT)
            .await
            .map_err(testcontainers_error("Kafka TLS port"))?;
        let sasl_port = container
            .get_host_port_ipv4(KAFKA_SASL_PORT)
            .await
            .map_err(testcontainers_error("Kafka SASL port"))?;
        let scram_port = container
            .get_host_port_ipv4(KAFKA_SCRAM_PORT)
            .await
            .map_err(testcontainers_error("Kafka SCRAM port"))?;
        let oauth_port = container
            .get_host_port_ipv4(KAFKA_OAUTH_PORT)
            .await
            .map_err(testcontainers_error("Kafka OAUTHBEARER port"))?;
        self.endpoints
            .insert(KAFKA_ADDR, format!("127.0.0.1:{plaintext_port}"));
        self.endpoints
            .insert(KAFKA_TLS_ADDR, format!("localhost:{tls_port}"));
        self.endpoints
            .insert(KAFKA_SASL_ADDR, format!("127.0.0.1:{sasl_port}"));
        self.endpoints
            .insert(KAFKA_SCRAM_ADDR, format!("localhost:{scram_port}"));
        self.endpoints
            .insert(KAFKA_OAUTH_ADDR, format!("localhost:{oauth_port}"));
        self.endpoints
            .insert(KAFKA_DOCKER_ADDR, format!("{container_name}:9093"));
        self.endpoints.insert(KAFKA_DOCKER_NETWORK, network);
        self.containers.push(RunningContainer::Kafka(container));
        Ok(())
    }

    /// Gives `user` a SCRAM-SHA-512 credential for `password` on the suite's broker, as an operator
    /// does with `kafka-configs.sh`, so the listener at [`KAFKA_SCRAM_ADDR`] signs it in. A
    /// credential the broker already holds for `user` is replaced.
    pub async fn create_kafka_scram_user(&self, user: &str, password: &str) -> io::Result<()> {
        // The tool reads a credential as `[key=value,...]`, so these characters would end the
        // password inside it instead of belonging to it.
        if user.is_empty() || password.is_empty() || password.contains([',', '=', '[', ']']) {
            return Err(io::Error::other(format!(
                "a Kafka SCRAM user needs a name and a password without ',', '=', '[' or ']'; \
                 found user {user:?}"
            )));
        }
        let container = self
            .containers
            .iter()
            .find_map(RunningContainer::kafka)
            .ok_or_else(|| {
                io::Error::other("Kafka is not running; add 'Given Kafka is running'")
            })?;
        execute_in(
            container,
            "Kafka SCRAM user creation",
            vec![
                "/opt/kafka/bin/kafka-configs.sh".to_string(),
                "--bootstrap-server".to_string(),
                KAFKA_CONTAINER_LISTENER.to_string(),
                "--alter".to_string(),
                "--add-config".to_string(),
                format!("SCRAM-SHA-512=[iterations={KAFKA_SCRAM_ITERATIONS},password={password}]"),
                "--entity-type".to_string(),
                "users".to_string(),
                "--entity-name".to_string(),
                user.to_string(),
            ],
        )
        .await?;
        Ok(())
    }

    pub async fn start_pulsar(&mut self) -> io::Result<()> {
        if !self.mark_starting("pulsar").await? {
            return Ok(());
        }
        let tls = self.ensure_tls()?.clone();
        // The broker announces a 1 MiB maxMessageSize instead of Pulsar's 5 MiB default, the limit
        // the MQTT and NATS test brokers keep too, so one scenario message exceeds each of them.
        let start_script = br#"#!/bin/sh
set -eu
config=/tmp/standalone-tls.conf
cp /pulsar/conf/standalone.conf "$config"
cat >>"$config" <<'EOF'
maxMessageSize=1048576
brokerServicePortTls=6651
webServicePortTls=8443
tlsEnabled=true
tlsCertificateFilePath=/pulsar/certs/node.pem
tlsKeyFilePath=/pulsar/certs/node-key.pem
tlsTrustCertsFilePath=/pulsar/certs/ca.pem
tlsAllowInsecureConnection=false
tlsRequireTrustedClientCertOnConnect=false
EOF
exec /pulsar/bin/pulsar standalone --no-functions-worker --no-stream-storage -c "$config"
"#;
        let namespace_path = "/admin/v2/namespaces/public/default";
        let readiness_client = HttpReadiness::client()?;
        let container = self
            .start_container_with_readiness(
                "pulsar",
                ContainerReadiness::Http {
                    port: 8080.tcp(),
                    path: namespace_path,
                    bearer_token: None,
                },
                "Pulsar public/default namespace",
                || {
                    GenericImage::new("apachepulsar/pulsar", "4.1.0")
                        .with_exposed_port(6650.tcp())
                        .with_exposed_port(6651.tcp())
                        .with_exposed_port(8080.tcp())
                        .with_wait_for(WaitFor::http(
                            HttpWaitStrategy::new(namespace_path)
                                .with_port(8080.tcp())
                                .with_client(readiness_client.clone())
                                .with_expected_status_code(200_u16),
                        ))
                        .with_copy_to(
                            CopyTargetOptions::new("/pulsar/bin/nervix-start-tls.sh")
                                .with_mode(0o755),
                            start_script.to_vec(),
                        )
                        .with_copy_to("/pulsar/certs/ca.pem", tls.ca_pem.clone())
                        .with_copy_to("/pulsar/certs/node.pem", tls.node_pem.clone())
                        .with_copy_to(
                            CopyTargetOptions::new("/pulsar/certs/node-key.pem").with_mode(0o644),
                            tls.node_key_pem.clone(),
                        )
                        .with_cmd(["sh", "/pulsar/bin/nervix-start-tls.sh"])
                        .with_startup_timeout(STARTUP_TIMEOUT)
                },
            )
            .await?;
        let plaintext_port = mapped_port(&container, 6650, "Pulsar").await?;
        let tls_port = mapped_port(&container, 6651, "Pulsar TLS").await?;
        let admin_port = mapped_port(&container, 8080, "Pulsar admin").await?;
        self.endpoints
            .insert(PULSAR_ADDR, format!("pulsar://127.0.0.1:{plaintext_port}"));
        self.endpoints.insert(
            PULSAR_TLS_ADDR,
            format!("pulsar+ssl://127.0.0.1:{tls_port}"),
        );
        self.endpoints.insert(
            PULSAR_TLS_UNNAMED_ADDR,
            format!("pulsar+ssl://127.0.0.2:{tls_port}"),
        );
        self.endpoints
            .insert(PULSAR_ADMIN_ADDR, format!("http://127.0.0.1:{admin_port}"));
        self.containers.push(RunningContainer::Generic(container));
        Ok(())
    }

    pub async fn start_rabbitmq(&mut self) -> io::Result<()> {
        if !self.mark_starting("rabbitmq").await? {
            return Ok(());
        }
        let tls = self.ensure_tls()?.clone();
        let container = self
            .start_container("rabbitmq", 5672.tcp(), "RabbitMQ", || {
                GenericImage::new("rabbitmq", "4.1-management")
                    .with_exposed_port(5672.tcp())
                    .with_exposed_port(5671.tcp())
                    .with_exposed_port(15672.tcp())
                    .with_wait_for(WaitFor::message_on_either_std("Server startup complete"))
                    .with_env_var("RABBITMQ_DEFAULT_USER", "guest")
                    .with_env_var("RABBITMQ_DEFAULT_PASS", "guest")
                    .with_copy_to(
                        "/etc/rabbitmq/rabbitmq.conf",
                        include_bytes!("../../../docker/rabbitmq/rabbitmq.conf").to_vec(),
                    )
                    .with_copy_to("/etc/rabbitmq/certs/ca.pem", tls.ca_pem.clone())
                    .with_copy_to("/etc/rabbitmq/certs/node.pem", tls.node_pem.clone())
                    .with_copy_to(
                        CopyTargetOptions::new("/etc/rabbitmq/certs/node-key.pem").with_mode(0o644),
                        tls.node_key_pem.clone(),
                    )
                    .with_startup_timeout(STARTUP_TIMEOUT)
            })
            .await?;
        let port = mapped_port(&container, 5672, "RabbitMQ").await?;
        let tls_port = mapped_port(&container, 5671, "RabbitMQ TLS").await?;
        let management_port = mapped_port(&container, 15672, "RabbitMQ management").await?;
        self.endpoints.insert(
            RABBITMQ_ADDR,
            format!("amqp://guest:guest@127.0.0.1:{port}/%2f"),
        );
        self.endpoints.insert(
            RABBITMQ_TLS_ADDR,
            format!("amqps://guest:guest@127.0.0.1:{tls_port}/%2f"),
        );
        self.endpoints.insert(
            RABBITMQ_MANAGEMENT_ADDR,
            format!("http://127.0.0.1:{management_port}"),
        );
        self.containers.push(RunningContainer::Generic(container));
        Ok(())
    }

    pub async fn start_mqtt(&mut self) -> io::Result<()> {
        if !self.mark_starting("mqtt").await? {
            return Ok(());
        }
        let tls = self.ensure_tls()?.clone();
        let short_keepalive = MQTT_SHORT_KEEPALIVE.as_secs().to_string();
        let users = format!(
            "user_id,password,is_superuser\n{MQTT_AUTH_USERNAME_VALUE},{MQTT_AUTH_PASSWORD_VALUE},\
             false\n"
        );
        let api_keys = format!("{MQTT_API_KEY}:{MQTT_API_SECRET}\n");
        let container = self
            .start_container("mqtt", 1883.tcp(), "MQTT", || {
                // Capped zones must report their grant in SUBACK (EMQX #14931).
                GenericImage::new("emqx/emqx", "5.9.0")
                    .with_exposed_port(1883.tcp())
                    .with_exposed_port(1884.tcp())
                    .with_exposed_port(1885.tcp())
                    .with_exposed_port(1886.tcp())
                    .with_exposed_port(1887.tcp())
                    .with_exposed_port(8883.tcp())
                    .with_exposed_port(18083.tcp())
                    .with_wait_for(WaitFor::message_on_either_std(
                        "EMQX Enterprise 5.9.0 is running now",
                    ))
                    // One password authenticator holds the users of the authenticating listener.
                    // Every other listener skips it and admits a client without credentials.
                    .with_env_var("EMQX_AUTHENTICATION__1__MECHANISM", "password_based")
                    .with_env_var("EMQX_AUTHENTICATION__1__BACKEND", "built_in_database")
                    .with_env_var("EMQX_AUTHENTICATION__1__USER_ID_TYPE", "username")
                    .with_env_var(
                        "EMQX_AUTHENTICATION__1__PASSWORD_HASH_ALGORITHM__NAME",
                        "plain",
                    )
                    .with_env_var(
                        "EMQX_AUTHENTICATION__1__PASSWORD_HASH_ALGORITHM__SALT_POSITION",
                        "disable",
                    )
                    .with_env_var("EMQX_AUTHENTICATION__1__BOOTSTRAP_TYPE", "plain")
                    .with_env_var(
                        "EMQX_AUTHENTICATION__1__BOOTSTRAP_FILE",
                        "/nervix/mqtt-users.csv",
                    )
                    .with_copy_to("/nervix/mqtt-users.csv", users.clone().into_bytes())
                    .with_env_var("EMQX_API_KEY__BOOTSTRAP_FILE", "/nervix/api-keys.txt")
                    .with_copy_to("/nervix/api-keys.txt", api_keys.clone().into_bytes())
                    .with_env_var("EMQX_LISTENERS__TCP__AUTH__BIND", "0.0.0.0:1885")
                    .with_env_var("EMQX_LISTENERS__TCP__AUTH__ENABLE_AUTHN", "true")
                    // Scenarios can deny one client's subscriptions without changing any other
                    // client's access. A policy change takes effect on the next attempt.
                    .with_env_var(
                        "EMQX_AUTHORIZATION__SOURCES",
                        "[{type = built_in_database, enable = true}]",
                    )
                    .with_env_var("EMQX_AUTHORIZATION__NO_MATCH", "allow")
                    .with_env_var("EMQX_AUTHORIZATION__DENY_ACTION", "ignore")
                    .with_env_var("EMQX_AUTHORIZATION__CACHE__ENABLE", "false")
                    .with_env_var("EMQX_LISTENERS__TCP__DEFAULT__ENABLE_AUTHN", "false")
                    .with_env_var(
                        "EMQX_LISTENERS__TCP__SHORT_KEEPALIVE__ENABLE_AUTHN",
                        "false",
                    )
                    .with_env_var("EMQX_LISTENERS__SSL__DEFAULT__ENABLE_AUTHN", "false")
                    .with_env_var("EMQX_LISTENERS__TCP__DEFAULT__BIND", "0.0.0.0:1883")
                    // The broker announces this keep-alive in every CONNACK of the zone's listener
                    // and checks every second whether a client sent anything within one and a half
                    // of it, where its own default check runs every 30 seconds.
                    .with_env_var(
                        "EMQX_ZONES__SHORT_KEEPALIVE__MQTT__SERVER_KEEPALIVE",
                        short_keepalive.as_str(),
                    )
                    .with_env_var(
                        "EMQX_ZONES__SHORT_KEEPALIVE__MQTT__KEEPALIVE_CHECK_INTERVAL",
                        "1s",
                    )
                    .with_env_var("EMQX_ZONES__SHORT_KEEPALIVE__MQTT__MAX_INFLIGHT", "65535")
                    .with_env_var("EMQX_LISTENERS__TCP__SHORT_KEEPALIVE__BIND", "0.0.0.0:1884")
                    .with_env_var(
                        "EMQX_LISTENERS__TCP__SHORT_KEEPALIVE__ZONE",
                        "short_keepalive",
                    )
                    .with_env_var("EMQX_ZONES__QOS0__MQTT__MAX_QOS_ALLOWED", "0")
                    .with_env_var("EMQX_LISTENERS__TCP__QOS0__BIND", "0.0.0.0:1886")
                    .with_env_var("EMQX_LISTENERS__TCP__QOS0__ZONE", "qos0")
                    .with_env_var("EMQX_LISTENERS__TCP__QOS0__ENABLE_AUTHN", "false")
                    .with_env_var("EMQX_ZONES__QOS1__MQTT__MAX_QOS_ALLOWED", "1")
                    .with_env_var("EMQX_LISTENERS__TCP__QOS1__BIND", "0.0.0.0:1887")
                    .with_env_var("EMQX_LISTENERS__TCP__QOS1__ZONE", "qos1")
                    .with_env_var("EMQX_LISTENERS__TCP__QOS1__ENABLE_AUTHN", "false")
                    .with_env_var("EMQX_LISTENERS__SSL__DEFAULT__BIND", "0.0.0.0:8883")
                    .with_env_var(
                        "EMQX_LISTENERS__SSL__DEFAULT__SSL_OPTIONS__CACERTFILE",
                        "/certs/ca.pem",
                    )
                    .with_env_var(
                        "EMQX_LISTENERS__SSL__DEFAULT__SSL_OPTIONS__CERTFILE",
                        "/certs/node.pem",
                    )
                    .with_env_var(
                        "EMQX_LISTENERS__SSL__DEFAULT__SSL_OPTIONS__KEYFILE",
                        "/certs/node-key.pem",
                    )
                    .with_env_var(
                        "EMQX_LISTENERS__SSL__DEFAULT__SSL_OPTIONS__VERIFY",
                        "verify_none",
                    )
                    .with_env_var(
                        "EMQX_LISTENERS__SSL__DEFAULT__SSL_OPTIONS__FAIL_IF_NO_PEER_CERT",
                        "false",
                    )
                    .with_copy_to("/certs/ca.pem", tls.ca_pem.clone())
                    .with_copy_to("/certs/node.pem", tls.node_pem.clone())
                    .with_copy_to(
                        CopyTargetOptions::new("/certs/node-key.pem").with_mode(0o644),
                        tls.node_key_pem.clone(),
                    )
                    .with_startup_timeout(STARTUP_TIMEOUT)
            })
            .await?;
        let port = mapped_port(&container, 1883, "MQTT").await?;
        let short_keepalive_port = mapped_port(&container, 1884, "MQTT short keep-alive").await?;
        let qos0_port = mapped_port(&container, 1886, "MQTT QoS 0").await?;
        let qos1_port = mapped_port(&container, 1887, "MQTT QoS 1").await?;
        let auth_port = mapped_port(&container, 1885, "MQTT authenticating").await?;
        let tls_port = mapped_port(&container, 8883, "MQTT TLS").await?;
        let api_port = mapped_port(&container, 18083, "MQTT management API").await?;
        self.endpoints
            .insert(MQTT_QOS0_ADDR, format!("mqtt://127.0.0.1:{qos0_port}"));
        self.endpoints
            .insert(MQTT_QOS1_ADDR, format!("mqtt://127.0.0.1:{qos1_port}"));
        self.endpoints
            .insert(MQTT_ADDR, format!("mqtt://127.0.0.1:{port}"));
        self.endpoints.insert(
            MQTT_SHORT_KEEPALIVE_ADDR,
            format!("mqtt://127.0.0.1:{short_keepalive_port}"),
        );
        self.endpoints
            .insert(MQTT_AUTH_ADDR, format!("mqtt://127.0.0.1:{auth_port}"));
        self.endpoints
            .insert(MQTT_AUTH_USERNAME, MQTT_AUTH_USERNAME_VALUE.to_string());
        self.endpoints
            .insert(MQTT_AUTH_PASSWORD, MQTT_AUTH_PASSWORD_VALUE.to_string());
        self.endpoints
            .insert(MQTT_API_ADDR, format!("http://127.0.0.1:{api_port}"));
        self.endpoints
            .insert(MQTT_TLS_ADDR, format!("mqtts://127.0.0.1:{tls_port}"));
        self.containers.push(RunningContainer::Generic(container));
        Ok(())
    }

    pub async fn start_clickhouse(&mut self) -> io::Result<()> {
        if !self.mark_starting("clickhouse").await? {
            return Ok(());
        }
        let tls = self.ensure_tls()?.clone();
        let container = self
            .start_container("clickhouse", 8123.tcp(), "ClickHouse", || {
                GenericImage::new("clickhouse/clickhouse-server", "25.3")
                    .with_exposed_port(8123.tcp())
                    .with_exposed_port(8443.tcp())
                    .with_wait_for(WaitFor::http(
                        HttpWaitStrategy::new("/ping")
                            .with_port(8123.tcp())
                            .with_expected_status_code(200_u16),
                    ))
                    .with_env_var("CLICKHOUSE_USER", "default")
                    .with_env_var("CLICKHOUSE_PASSWORD", "nervix")
                    .with_env_var("CLICKHOUSE_DB", "default")
                    // Scenarios create the users an emitter's client logs in as, and grant them
                    // the privileges a scenario needs.
                    .with_env_var("CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT", "1")
                    .with_copy_to(
                        "/etc/clickhouse-server/config.d/https.xml",
                        include_bytes!("../../../docker/clickhouse/https.xml").to_vec(),
                    )
                    .with_copy_to("/etc/clickhouse-server/certs/ca.pem", tls.ca_pem.clone())
                    .with_copy_to(
                        "/etc/clickhouse-server/certs/node.pem",
                        tls.node_pem.clone(),
                    )
                    .with_copy_to(
                        CopyTargetOptions::new("/etc/clickhouse-server/certs/node-key.pem")
                            .with_mode(0o644),
                        tls.node_key_pem.clone(),
                    )
                    .with_startup_timeout(STARTUP_TIMEOUT)
            })
            .await?;
        let port = mapped_port(&container, 8123, "ClickHouse").await?;
        let tls_port = mapped_port(&container, 8443, "ClickHouse TLS").await?;
        self.endpoints
            .insert(CLICKHOUSE_ADDR, format!("http://127.0.0.1:{port}"));
        self.endpoints
            .insert(CLICKHOUSE_TLS_ADDR, format!("https://127.0.0.1:{tls_port}"));
        self.containers.push(RunningContainer::Generic(container));
        Ok(())
    }

    pub async fn start_postgres(&mut self) -> io::Result<()> {
        if !self.mark_starting("postgres").await? {
            return Ok(());
        }
        let tls = self.ensure_tls()?.clone();
        let command = [
            "-c",
            "set -euo pipefail; cp /certs/node.pem /tmp/server.crt; cp /certs/node-key.pem \
             /tmp/server.key; cp /certs/ca.pem /tmp/ca.pem; chown postgres:postgres \
             /tmp/server.crt /tmp/server.key /tmp/ca.pem; chmod 600 /tmp/server.key; exec \
             docker-entrypoint.sh postgres -c ssl=on -c ssl_cert_file=/tmp/server.crt -c \
             ssl_key_file=/tmp/server.key -c ssl_ca_file=/tmp/ca.pem -c \
             shared_preload_libraries=pg_stat_statements",
        ];
        let container = self
            .start_container("postgres", 5432.tcp(), "Postgres", || {
                GenericImage::new("postgres", "17")
                    .with_exposed_port(5432.tcp())
                    .with_entrypoint("bash")
                    // Initialization starts a Unix-socket server first. Only the second ready
                    // message belongs to the TCP/TLS server the published endpoints address.
                    .with_wait_for(WaitFor::log(
                        LogWaitStrategy::stdout_or_stderr(
                            "database system is ready to accept connections",
                        )
                        .with_times(2),
                    ))
                    .with_env_var("POSTGRES_USER", "postgres")
                    .with_env_var("POSTGRES_PASSWORD", "nervix")
                    .with_env_var("POSTGRES_DB", "postgres")
                    // SQLx derives a SCRAM-SHA-256 key in as many rounds as the server's verifier
                    // names and yields to the scheduler after every fifth, so the image's 4096
                    // rounds poll an establishing connection more than 800 times. On the busy
                    // scenario runtime each poll waits for a worker's whole run queue, and one
                    // connection took longer to establish than the 30-second pool wait. One round
                    // keeps SCRAM authentication and establishes in a few polls.
                    .with_env_var("POSTGRES_INITDB_ARGS", "--set scram_iterations=1")
                    .with_copy_to("/certs/ca.pem", tls.ca_pem.clone())
                    .with_copy_to("/certs/node.pem", tls.node_pem.clone())
                    .with_copy_to(
                        CopyTargetOptions::new("/certs/node-key.pem").with_mode(0o600),
                        tls.node_key_pem.clone(),
                    )
                    .with_cmd(command)
                    .with_startup_timeout(STARTUP_TIMEOUT)
            })
            .await?;
        let port = mapped_port(&container, 5432, "Postgres").await?;
        self.endpoints.insert(
            POSTGRES_ADDR,
            format!("postgresql://postgres:nervix@127.0.0.1:{port}/postgres?sslmode=disable"),
        );
        self.endpoints.insert(
            POSTGRES_TLS_ADDR,
            format!("postgresql://postgres:nervix@localhost:{port}/postgres?sslmode=verify-full"),
        );
        self.postgres_clients = Some(PostgresClients::open(&self.endpoints).await?);
        self.containers.push(RunningContainer::Generic(container));
        Ok(())
    }

    pub async fn start_mysql(&mut self) -> io::Result<()> {
        if !self.mark_starting("mysql").await? {
            return Ok(());
        }
        let tls = self.ensure_tls()?.clone();
        let command = [
            "-c",
            "set -euo pipefail; cp /certs/node.pem /tmp/server.crt; cp /certs/node-key.pem \
             /tmp/server.key; cp /certs/ca.pem /tmp/ca.pem; chown mysql:mysql /tmp/server.crt \
             /tmp/server.key /tmp/ca.pem; chmod 600 /tmp/server.key; exec docker-entrypoint.sh \
             mysqld --ssl-ca=/tmp/ca.pem --ssl-cert=/tmp/server.crt --ssl-key=/tmp/server.key",
        ];
        let container = self
            .start_container("mysql", 3306.tcp(), "MySQL", || {
                GenericImage::new("mysql", "8.4")
                    .with_exposed_port(3306.tcp())
                    .with_entrypoint("bash")
                    .with_wait_for(WaitFor::message_on_either_std("port: 3306"))
                    .with_env_var("MYSQL_ROOT_PASSWORD", "nervix")
                    .with_env_var("MYSQL_DATABASE", "nervix")
                    .with_env_var("MYSQL_USER", "nervix")
                    .with_env_var("MYSQL_PASSWORD", "nervix")
                    .with_copy_to("/certs/ca.pem", tls.ca_pem.clone())
                    .with_copy_to("/certs/node.pem", tls.node_pem.clone())
                    .with_copy_to(
                        CopyTargetOptions::new("/certs/node-key.pem").with_mode(0o600),
                        tls.node_key_pem.clone(),
                    )
                    .with_cmd(command)
                    .with_startup_timeout(STARTUP_TIMEOUT)
            })
            .await?;
        let port = mapped_port(&container, 3306, "MySQL").await?;
        self.endpoints.insert(
            MYSQL_ADDR,
            format!("mysql://nervix:nervix@127.0.0.1:{port}/nervix"),
        );
        self.endpoints.insert(
            MYSQL_TLS_ADDR,
            format!("mysql://nervix:nervix@127.0.0.1:{port}/nervix?require_ssl=true"),
        );
        self.containers.push(RunningContainer::Generic(container));
        Ok(())
    }

    pub async fn start_mongodb(&mut self) -> io::Result<()> {
        self.start_mongodb_tls(MongoDbClientAuthentication::Optional)
            .await
    }

    /// An authenticated standalone server whose TLS connections require a client certificate.
    pub async fn start_mongodb_mutual_tls(&mut self) -> io::Result<()> {
        self.start_mongodb_tls(MongoDbClientAuthentication::Required)
            .await
    }

    async fn start_mongodb_tls(
        &mut self,
        authentication: MongoDbClientAuthentication,
    ) -> io::Result<()> {
        let service = authentication.service();
        if !self.mark_starting(service).await? {
            return Ok(());
        }
        let tls = self.ensure_tls()?.clone();
        let script = format!(
            "set -euo pipefail; cat /certs/node-key.pem /certs/node.pem > /tmp/server.pem; cp \
             /certs/ca.pem /tmp/ca.pem; chown mongodb:mongodb /tmp/server.pem /tmp/ca.pem; chmod \
             600 /tmp/server.pem; exec docker-entrypoint.sh mongod --bind_ip_all --tlsMode \
             preferTLS --tlsCertificateKeyFile /tmp/server.pem --tlsCAFile /tmp/ca.pem {}",
            authentication.server_option()
        );
        let command = ["-c", &script];
        let container = self
            .start_container(service, 27017.tcp(), "MongoDB", || {
                GenericImage::new("mongo", "8.2")
                    .with_exposed_port(27017.tcp())
                    .with_entrypoint("bash")
                    .with_wait_for(WaitFor::message_on_either_std("Waiting for connections"))
                    .with_env_var("GLIBC_TUNABLES", "glibc.pthread.rseq=1")
                    .with_env_var("MONGO_INITDB_ROOT_USERNAME", "root")
                    .with_env_var("MONGO_INITDB_ROOT_PASSWORD", "nervix")
                    .with_copy_to("/certs/ca.pem", tls.ca_pem.clone())
                    .with_copy_to("/certs/node.pem", tls.node_pem.clone())
                    .with_copy_to(
                        CopyTargetOptions::new("/certs/node-key.pem").with_mode(0o600),
                        tls.node_key_pem.clone(),
                    )
                    .with_cmd(command)
                    .with_startup_timeout(STARTUP_TIMEOUT)
            })
            .await?;
        let port = mapped_port(&container, 27017, "MongoDB").await?;
        match authentication {
            MongoDbClientAuthentication::Optional => {
                self.endpoints.insert(
                    MONGODB_ADDR,
                    format!("mongodb://root:nervix@127.0.0.1:{port}/nervix?authSource=admin"),
                );
                self.endpoints.insert(
                    MONGODB_TLS_ADDR,
                    format!(
                        "mongodb://root:nervix@127.0.0.1:{port}/nervix?authSource=admin&tls=true"
                    ),
                );
            }
            MongoDbClientAuthentication::Required => self.endpoints.insert(
                MONGODB_MTLS_ADDR,
                format!("mongodb://root:nervix@127.0.0.1:{port}/nervix?authSource=admin&tls=true"),
            ),
        }
        self.containers.push(RunningContainer::Generic(container));
        Ok(())
    }

    /// A MongoDB replica set of one member, which a client reaches directly, without
    /// authentication or TLS.
    ///
    /// The member is the set's only data-bearing node, so a write concern that asks for a second
    /// one is a write concern the set can never satisfy: the server applies the write and reports
    /// the write concern error beside it, exactly as it answers a write its lagging members never
    /// confirm. A standalone server refuses such a write before applying any of it instead.
    pub async fn start_mongodb_replica_set(&mut self) -> io::Result<()> {
        if !self.mark_starting("mongodb-replica-set").await? {
            return Ok(());
        }
        let container = self
            .start_container(
                "mongodb-replica-set",
                27017.tcp(),
                "MongoDB replica set",
                || {
                    GenericImage::new("mongo", "8.2")
                        .with_exposed_port(27017.tcp())
                        .with_wait_for(WaitFor::message_on_either_std("Waiting for connections"))
                        .with_env_var("GLIBC_TUNABLES", "glibc.pthread.rseq=1")
                        .with_cmd(["mongod", "--bind_ip_all", "--replSet", "nervix"])
                        .with_startup_timeout(STARTUP_TIMEOUT)
                },
            )
            .await?;
        // A reused container's set is already initiated. Either way, its member must have become
        // the writable primary within the startup budget before a scenario writes to it.
        let election = format!(
            "try {{ void rs.status(); }} catch (error) {{ if (error.codeName !== \
             'NotYetInitialized') {{ throw error; }} void rs.initiate({{ _id: 'nervix', members: \
             [{{ _id: 0, host: '127.0.0.1:27017' }}] }}); }} const deadline = Date.now() + {}; \
             while (!db.hello().isWritablePrimary) {{ if (Date.now() > deadline) {{ throw new \
             Error('the only member of the replica set did not become its primary'); }} \
             sleep(100); }}",
            STARTUP_TIMEOUT.as_millis()
        );
        let mut elected = container
            .exec(
                ExecCommand::new(["mongosh", "--quiet", "--eval", election.as_str()])
                    .with_cmd_ready_condition(CmdWaitFor::exit()),
            )
            .await
            .map_err(testcontainers_error("MongoDB replica set primary election"))?;
        let exit_code = elected
            .exit_code()
            .await
            .map_err(testcontainers_error("MongoDB replica set primary election"))?;
        if exit_code != Some(0) {
            let output = elected.stderr_to_vec().await.map_err(testcontainers_error(
                "MongoDB replica set primary election output",
            ))?;
            return Err(io::Error::other(format!(
                "MongoDB replica set primary election exited with {exit_code:?}: {}",
                String::from_utf8_lossy(&output)
            )));
        }
        let port = mapped_port(&container, 27017, "MongoDB replica set").await?;
        self.endpoints.insert(
            MONGODB_REPLICA_SET_ADDR,
            format!("mongodb://127.0.0.1:{port}/nervix?directConnection=true"),
        );
        self.containers.push(RunningContainer::Generic(container));
        Ok(())
    }

    pub async fn start_nats(&mut self) -> io::Result<()> {
        if !self.mark_starting("nats").await? {
            return Ok(());
        }
        let container = self
            .start_container("nats", 4222.tcp(), "NATS", || {
                GenericImage::new("nats", "2.11-alpine")
                    .with_exposed_port(4222.tcp())
                    .with_wait_for(WaitFor::message_on_either_std("Server is ready"))
                    .with_cmd(["--jetstream"])
                    .with_startup_timeout(STARTUP_TIMEOUT)
            })
            .await?;
        let port = mapped_port(&container, 4222, "NATS").await?;
        self.endpoints
            .insert(NATS_ADDR, format!("nats://127.0.0.1:{port}"));
        self.containers.push(RunningContainer::Generic(container));
        Ok(())
    }

    /// Independent servers enforce each public NATS authentication method, and one of them the
    /// permissions its users have: it refuses them some subjects and lookups with a notice of its
    /// own, as `docker/nats/nats-permissions.conf` declares.
    pub async fn start_nats_auth(&mut self) -> io::Result<()> {
        if !self.mark_starting("nats-auth").await? {
            return Ok(());
        }
        struct AuthenticationServer {
            role: &'static str,
            endpoint: &'static str,
            config: &'static [u8],
        }
        for AuthenticationServer {
            role,
            endpoint,
            config,
        } in [
            AuthenticationServer {
                role: "nats-token",
                endpoint: NATS_TOKEN_ADDR,
                config: include_bytes!("../../../docker/nats/nats-token.conf"),
            },
            AuthenticationServer {
                role: "nats-nkey",
                endpoint: NATS_NKEY_ADDR,
                config: include_bytes!("../../../docker/nats/nats-nkey.conf"),
            },
            AuthenticationServer {
                role: "nats-credentials",
                endpoint: NATS_CREDENTIALS_ADDR,
                config: include_bytes!("../../../docker/nats/nats-jwt.conf"),
            },
            AuthenticationServer {
                role: "nats-permissions",
                endpoint: NATS_PERMISSIONS_ADDR,
                config: include_bytes!("../../../docker/nats/nats-permissions.conf"),
            },
        ] {
            nervix_primitives::task::consume_budget().await;
            let container = self
                .start_container(role, 4222.tcp(), "authenticated NATS", || {
                    GenericImage::new("nats", "2.11-alpine")
                        .with_wait_for(WaitFor::message_on_either_std("Server is ready"))
                        .with_exposed_port(4222.tcp())
                        .with_copy_to("/etc/nats/auth.conf", config.to_vec())
                        .with_cmd(["-c", "/etc/nats/auth.conf"])
                        .with_startup_timeout(STARTUP_TIMEOUT)
                })
                .await?;
            let port = mapped_port(&container, 4222, "authenticated NATS").await?;
            self.endpoints
                .insert(endpoint, format!("nats://127.0.0.1:{port}"));
            self.containers.push(RunningContainer::Generic(container));
        }
        Ok(())
    }

    pub async fn start_nats_tls(&mut self) -> io::Result<()> {
        if !self.mark_starting("nats-tls").await? {
            return Ok(());
        }
        let tls = self.ensure_tls()?.clone();
        let container = self
            .start_container("nats-tls", 4223.tcp(), "NATS TLS", || {
                GenericImage::new("nats", "2.11-alpine")
                    .with_exposed_port(4223.tcp())
                    .with_wait_for(WaitFor::message_on_either_std("Server is ready"))
                    .with_copy_to(
                        "/etc/nats/nats-tls.conf",
                        include_bytes!("../../../docker/nats/nats-tls.conf").to_vec(),
                    )
                    .with_copy_to("/etc/nats/certs/ca.pem", tls.ca_pem.clone())
                    .with_copy_to("/etc/nats/certs/node.pem", tls.node_pem.clone())
                    .with_copy_to(
                        CopyTargetOptions::new("/etc/nats/certs/node-key.pem").with_mode(0o600),
                        tls.node_key_pem.clone(),
                    )
                    .with_cmd(["-c", "/etc/nats/nats-tls.conf"])
                    .with_startup_timeout(STARTUP_TIMEOUT)
            })
            .await?;
        let port = mapped_port(&container, 4223, "NATS TLS").await?;
        self.endpoints
            .insert(NATS_TLS_ADDR, format!("tls://127.0.0.1:{port}"));
        self.containers.push(RunningContainer::Generic(container));
        Ok(())
    }

    pub async fn start_prometheus(&mut self) -> io::Result<()> {
        if !self.mark_starting("prometheus").await? {
            return Ok(());
        }
        let container = self
            .start_container("prometheus", 9090.tcp(), "Prometheus", || {
                GenericImage::new("prom/prometheus", "v3.3.1")
                    .with_exposed_port(9090.tcp())
                    .with_wait_for(WaitFor::message_on_either_std("Server is ready to receive"))
                    .with_copy_to(
                        "/etc/prometheus/prometheus.yml",
                        include_bytes!("../../../docker/prometheus/prometheus.yml").to_vec(),
                    )
                    .with_cmd([
                        "--config.file=/etc/prometheus/prometheus.yml",
                        "--web.enable-lifecycle",
                    ])
                    .with_startup_timeout(STARTUP_TIMEOUT)
            })
            .await?;
        let port = mapped_port(&container, 9090, "Prometheus").await?;
        self.endpoints
            .insert(PROMETHEUS_ADDR, format!("http://127.0.0.1:{port}"));
        self.containers.push(RunningContainer::Generic(container));
        Ok(())
    }

    pub async fn start_prometheus_tls(&mut self) -> io::Result<()> {
        if !self.mark_starting("prometheus-tls").await? {
            return Ok(());
        }
        let tls = self.ensure_tls()?.clone();
        let container = self
            .start_container("prometheus-tls", 9443.tcp(), "Prometheus TLS", || {
                GenericImage::new("prom/prometheus", "v3.3.1")
                    .with_exposed_port(9443.tcp())
                    .with_wait_for(WaitFor::message_on_either_std("Server is ready to receive"))
                    .with_copy_to(
                        "/etc/prometheus/prometheus.yml",
                        include_bytes!("../../../docker/prometheus/prometheus.yml").to_vec(),
                    )
                    .with_copy_to(
                        "/etc/prometheus/web.yml",
                        include_bytes!("../../../docker/prometheus/web.yml").to_vec(),
                    )
                    .with_copy_to("/etc/prometheus/certs/ca.pem", tls.ca_pem.clone())
                    .with_copy_to("/etc/prometheus/certs/node.pem", tls.node_pem.clone())
                    .with_copy_to(
                        CopyTargetOptions::new("/etc/prometheus/certs/node-key.pem")
                            .with_mode(0o644),
                        tls.node_key_pem.clone(),
                    )
                    .with_cmd([
                        "--config.file=/etc/prometheus/prometheus.yml",
                        "--web.enable-lifecycle",
                        "--web.listen-address=:9443",
                        "--web.config.file=/etc/prometheus/web.yml",
                    ])
                    .with_startup_timeout(STARTUP_TIMEOUT)
            })
            .await?;
        let port = mapped_port(&container, 9443, "Prometheus TLS").await?;
        self.endpoints
            .insert(PROMETHEUS_TLS_ADDR, format!("https://127.0.0.1:{port}"));
        self.containers.push(RunningContainer::Generic(container));
        Ok(())
    }

    pub async fn start_sqs(&mut self) -> io::Result<()> {
        if !self.mark_starting("sqs").await? {
            return Ok(());
        }
        let tls = self.ensure_tls()?.clone();
        let network = self.network_name("sqs-stack");
        let elasticmq_name = self.container_name("elasticmq");
        let elasticmq = self
            .start_container("elasticmq", 9324.tcp(), "ElasticMQ", || {
                GenericImage::new("softwaremill/elasticmq-native", "1.7.1")
                    .with_exposed_port(9324.tcp())
                    .with_wait_for(WaitFor::message_on_either_std(
                        "ElasticMQ server (1.7.1) started",
                    ))
                    .with_container_name(&elasticmq_name)
                    .with_network(&network)
                    .with_startup_timeout(STARTUP_TIMEOUT)
            })
            .await?;
        let port = mapped_port(&elasticmq, 9324, "ElasticMQ").await?;

        let nginx_config = format!(
            "server {{\n  listen 9325 ssl;\n  server_name localhost;\n  ssl_certificate \
             /etc/nginx/certs/node.pem;\n  ssl_certificate_key \
             /etc/nginx/certs/node-key.pem;\n  location / {{\n    proxy_pass \
             http://{elasticmq_name}:9324;\n    proxy_set_header Host $host;\n    \
             proxy_set_header X-Forwarded-Proto https;\n  }}\n}}\n"
        );
        let proxy = self
            .start_container("elasticmq-tls", 9325.tcp(), "ElasticMQ TLS proxy", || {
                GenericImage::new("nginx", "1.27-alpine")
                    .with_exposed_port(9325.tcp())
                    .with_wait_for(WaitFor::message_on_either_std("start worker processes"))
                    .with_network(&network)
                    .with_copy_to(
                        "/etc/nginx/conf.d/default.conf",
                        nginx_config.clone().into_bytes(),
                    )
                    .with_copy_to("/etc/nginx/certs/ca.pem", tls.ca_pem.clone())
                    .with_copy_to("/etc/nginx/certs/node.pem", tls.node_pem.clone())
                    .with_copy_to(
                        CopyTargetOptions::new("/etc/nginx/certs/node-key.pem").with_mode(0o600),
                        tls.node_key_pem.clone(),
                    )
                    .with_startup_timeout(STARTUP_TIMEOUT)
            })
            .await?;
        let tls_port = mapped_port(&proxy, 9325, "ElasticMQ TLS").await?;
        self.endpoints
            .insert(SQS_ENDPOINT, format!("http://127.0.0.1:{port}"));
        self.endpoints
            .insert(SQS_TLS_ENDPOINT, format!("https://127.0.0.1:{tls_port}"));
        self.containers.push(RunningContainer::Generic(elasticmq));
        self.containers.push(RunningContainer::Generic(proxy));
        Ok(())
    }

    pub async fn start_mock_server(&mut self) -> io::Result<()> {
        if !self.mark_starting("mock-server").await? {
            return Ok(());
        }
        let tls = self.ensure_tls()?.clone();
        let workspace_root = workspace_root();
        let image = GenericBuildableImage::new(
            "nervix-cucumber-mock-server",
            "prometheus-undecodable-samples",
        )
        .with_dockerfile(workspace_root.join("docker/mock-server/Dockerfile"))
        .with_file(
            workspace_root.join("docker/mock-server/app.py"),
            "docker/mock-server/app.py",
        )
        .build_image_with(BuildImageOptions::new().with_skip_if_exists(true))
        .await
        .map_err(testcontainers_error("mock server image build"))?;
        let container = self
            .start_container("mock-server", 8080.tcp(), "mock server", || {
                image
                    .clone()
                    .with_exposed_port(8080.tcp())
                    .with_exposed_port(8443.tcp())
                    .with_wait_for(WaitFor::message_on_stdout("mock server ready"))
                    .with_copy_to("/certs/ca.pem", tls.ca_pem.clone())
                    .with_copy_to("/certs/node.pem", tls.node_pem.clone())
                    .with_copy_to(
                        CopyTargetOptions::new("/certs/node-key.pem").with_mode(0o600),
                        tls.node_key_pem.clone(),
                    )
                    .with_startup_timeout(STARTUP_TIMEOUT)
            })
            .await?;
        let port = mapped_port(&container, 8080, "mock HTTP server").await?;
        let tls_port = mapped_port(&container, 8443, "mock HTTPS server").await?;
        self.endpoints
            .insert(MOCK_HTTP_ADDR, format!("http://127.0.0.1:{port}"));
        self.endpoints
            .insert(MOCK_HTTPS_ADDR, format!("https://127.0.0.1:{tls_port}"));
        self.endpoints
            .insert(MOCK_WS_ADDR, format!("ws://127.0.0.1:{port}"));
        self.endpoints
            .insert(MOCK_WSS_ADDR, format!("wss://127.0.0.1:{tls_port}"));
        self.containers.push(RunningContainer::Generic(container));
        Ok(())
    }

    pub async fn start_iceberg(&mut self) -> io::Result<()> {
        if !self.mark_starting("iceberg").await? {
            return Ok(());
        }
        let tls = self.ensure_tls()?.clone();
        let network = self.network_name("iceberg-stack");
        let rustfs_name = self.container_name("rustfs");
        let rustfs = self
            .start_container("rustfs", 9000.tcp(), "RustFS", || {
                GenericImage::new("rustfs/rustfs", "latest")
                    .with_exposed_port(9000.tcp())
                    .with_wait_for(WaitFor::message_on_either_std("Starting: /usr/bin/rustfs"))
                    .with_container_name(&rustfs_name)
                    .with_network(&network)
                    .with_env_var("RUSTFS_ADDRESS", ":9000")
                    .with_env_var("RUSTFS_ACCESS_KEY", "rustfsadmin")
                    .with_env_var("RUSTFS_SECRET_KEY", "rustfsadmin")
                    .with_cmd(["/data"])
                    .with_startup_timeout(STARTUP_TIMEOUT)
            })
            .await?;
        let rustfs_port = mapped_port(&rustfs, 9000, "RustFS").await?;

        let init = GenericImage::new("amazon/aws-cli", "2.17.65")
            .with_entrypoint("/bin/sh")
            .with_wait_for(WaitFor::exit(
                testcontainers::core::wait::ExitWaitStrategy::default().with_exit_code(0),
            ))
            .with_network(&network)
            .with_env_var("AWS_ACCESS_KEY_ID", "rustfsadmin")
            .with_env_var("AWS_SECRET_ACCESS_KEY", "rustfsadmin")
            .with_env_var("AWS_DEFAULT_REGION", "us-east-1")
            .with_cmd([
                "-c",
                &format!(
                    "until aws --endpoint-url http://{rustfs_name}:9000 s3api create-bucket \
                     --bucket nervix-iceberg 2>/tmp/error || grep -q BucketAlready /tmp/error; do \
                     sleep 1; done"
                ),
            ])
            .with_startup_timeout(STARTUP_TIMEOUT);
        let init = self
            .configure_transient_container("rustfs-init", init)
            .start()
            .await
            .map_err(testcontainers_error("RustFS bucket initialization"))?;
        init.rm()
            .await
            .map_err(testcontainers_error("RustFS bucket initializer removal"))?;

        let iceberg_name = self.container_name("iceberg-rest");
        let iceberg = self
            .start_container("iceberg-rest", 8181.tcp(), "Iceberg REST", || {
                GenericImage::new("apache/iceberg-rest-fixture", "1.10.1")
                    .with_exposed_port(8181.tcp())
                    .with_wait_for(WaitFor::healthcheck())
                    .with_container_name(&iceberg_name)
                    .with_network(&network)
                    .with_env_var("AWS_ACCESS_KEY_ID", "rustfsadmin")
                    .with_env_var("AWS_SECRET_ACCESS_KEY", "rustfsadmin")
                    .with_env_var("AWS_REGION", "us-east-1")
                    .with_env_var("CATALOG_WAREHOUSE", "s3://nervix-iceberg/warehouse")
                    .with_env_var("CATALOG_IO__IMPL", "org.apache.iceberg.aws.s3.S3FileIO")
                    .with_env_var("CATALOG_S3_ENDPOINT", format!("http://{rustfs_name}:9000"))
                    .with_env_var("CATALOG_S3_PATH__STYLE__ACCESS", "true")
                    .with_startup_timeout(STARTUP_TIMEOUT)
            })
            .await?;
        let iceberg_port = mapped_port(&iceberg, 8181, "Iceberg REST").await?;

        // One front terminates TLS for the catalog and the object store. It presents the dev CA's
        // node certificate and accepts only a client certificate that CA issued, so a commit that
        // passes through it shows that each Iceberg client trusted the mounted CA and presented its
        // mounted identity. The original Host header reaches RustFS unchanged because S3 signs it.
        let tls_front_config = format!(
            "server {{\n  listen 8443 ssl;\n  server_name localhost;\n  ssl_certificate \
             /etc/nginx/certs/node.pem;\n  ssl_certificate_key /etc/nginx/certs/node-key.pem;\n  \
             ssl_client_certificate /etc/nginx/certs/ca.pem;\n  ssl_verify_client on;\n  \
             location / {{\n    proxy_pass http://{iceberg_name}:8181;\n    proxy_set_header Host \
             $http_host;\n    proxy_set_header X-Forwarded-Proto https;\n  }}\n}}\nserver {{\n  \
             listen 9443 ssl;\n  server_name localhost;\n  ssl_certificate \
             /etc/nginx/certs/node.pem;\n  ssl_certificate_key /etc/nginx/certs/node-key.pem;\n  \
             ssl_client_certificate /etc/nginx/certs/ca.pem;\n  ssl_verify_client on;\n  \
             client_max_body_size 0;\n  location / {{\n    proxy_pass \
             http://{rustfs_name}:9000;\n    proxy_http_version 1.1;\n    \
             proxy_request_buffering off;\n    proxy_set_header Host $http_host;\n  }}\n}}\n"
        );
        let tls_front = self
            .start_container("iceberg-tls", 8443.tcp(), "Iceberg TLS front", || {
                GenericImage::new("nginx", "1.27-alpine")
                    .with_exposed_port(8443.tcp())
                    .with_exposed_port(9443.tcp())
                    .with_wait_for(WaitFor::message_on_either_std("start worker processes"))
                    .with_network(&network)
                    .with_copy_to(
                        "/etc/nginx/conf.d/default.conf",
                        tls_front_config.clone().into_bytes(),
                    )
                    .with_copy_to("/etc/nginx/certs/ca.pem", tls.ca_pem.clone())
                    .with_copy_to("/etc/nginx/certs/node.pem", tls.node_pem.clone())
                    .with_copy_to(
                        CopyTargetOptions::new("/etc/nginx/certs/node-key.pem").with_mode(0o600),
                        tls.node_key_pem.clone(),
                    )
                    .with_startup_timeout(STARTUP_TIMEOUT)
            })
            .await?;
        let iceberg_tls_port = mapped_port(&tls_front, 8443, "Iceberg REST TLS").await?;
        let rustfs_tls_port = mapped_port(&tls_front, 9443, "RustFS TLS").await?;
        self.endpoints
            .insert(RUSTFS_ADDR, format!("http://127.0.0.1:{rustfs_port}"));
        self.endpoints.insert(
            RUSTFS_TLS_ADDR,
            format!("https://127.0.0.1:{rustfs_tls_port}"),
        );
        self.endpoints.insert(
            ICEBERG_REST_ADDR,
            format!("http://127.0.0.1:{iceberg_port}"),
        );
        self.endpoints.insert(
            ICEBERG_REST_TLS_ADDR,
            format!("https://127.0.0.1:{iceberg_tls_port}"),
        );
        self.containers.push(RunningContainer::Generic(rustfs));
        self.containers.push(RunningContainer::Generic(iceberg));
        self.containers.push(RunningContainer::Generic(tls_front));
        Ok(())
    }

    pub async fn start_gcs(&mut self) -> io::Result<()> {
        if !self.mark_starting("gcs").await? {
            return Ok(());
        }
        let container = self
            .start_container("gcs", 4443.tcp(), "fake GCS", || {
                GenericImage::new("fsouza/fake-gcs-server", "latest")
                    .with_exposed_port(4443.tcp())
                    .with_cmd(["-scheme", "http", "-port", "4443", "-backend", "memory"])
                    .with_startup_timeout(STARTUP_TIMEOUT)
            })
            .await?;
        let port = mapped_port(&container, 4443, "fake GCS").await?;
        let endpoint = format!("http://127.0.0.1:{port}");
        provision_gcs_bucket(&endpoint).await?;
        self.endpoints.insert(GCS_ADDR, endpoint);
        self.containers.push(RunningContainer::Generic(container));
        Ok(())
    }

    pub async fn start_azurite(&mut self) -> io::Result<()> {
        if !self.mark_starting("azurite").await? {
            return Ok(());
        }
        let network = self.network_name("azurite-stack");
        let azurite_name = self.container_name("azurite");
        let container = self
            .start_container("azurite", 10000.tcp(), "Azurite", || {
                GenericImage::new("mcr.microsoft.com/azure-storage/azurite", "latest")
                    .with_exposed_port(10000.tcp())
                    .with_wait_for(WaitFor::message_on_either_std(
                        "Azurite Blob service successfully listens",
                    ))
                    .with_container_name(&azurite_name)
                    .with_network(&network)
                    .with_cmd([
                        "azurite-blob",
                        "--blobHost",
                        "0.0.0.0",
                        "--loose",
                        "--skipApiVersionCheck",
                        "--location",
                        "/data",
                    ])
                    .with_startup_timeout(STARTUP_TIMEOUT)
            })
            .await?;
        let port = mapped_port(&container, 10000, "Azurite").await?;
        let connection_string = format!(
            "DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;\
             AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/\
             K1SZFPTOtr/KBHBeksoGMGw==;\
             BlobEndpoint=http://{azurite_name}:10000/devstoreaccount1;"
        );
        let init = GenericImage::new("mcr.microsoft.com/azure-cli", "latest")
            .with_entrypoint("/bin/sh")
            .with_wait_for(WaitFor::exit(
                testcontainers::core::wait::ExitWaitStrategy::default().with_exit_code(0),
            ))
            .with_network(&network)
            .with_env_var("AZURE_STORAGE_CONNECTION_STRING", connection_string)
            .with_cmd([
                "-c",
                "set -e; for attempt in $(seq 1 60); do if az storage container create --name \
                 nervix-iceberg --connection-string \"$AZURE_STORAGE_CONNECTION_STRING\"; then \
                 exit 0; fi; sleep 1; done; exit 1",
            ])
            .with_startup_timeout(STARTUP_TIMEOUT);
        let init = self
            .configure_transient_container("azurite-init", init)
            .start()
            .await
            .map_err(testcontainers_error("Azurite container initialization"))?;
        init.rm()
            .await
            .map_err(testcontainers_error("Azurite initializer removal"))?;
        self.endpoints.insert(
            AZURITE_ADDR,
            format!("http://127.0.0.1:{port}/devstoreaccount1"),
        );
        self.containers.push(RunningContainer::Generic(container));
        Ok(())
    }

    pub async fn start_quickwit(&mut self) -> io::Result<()> {
        if !self.mark_starting("quickwit").await? {
            return Ok(());
        }
        let network = self.network_name("observability-stack");
        let name = self.container_name("quickwit");
        let container = self
            .start_container("quickwit", 7280.tcp(), "Quickwit", || {
                GenericImage::new("quickwit/quickwit", "v0.8.2")
                    .with_exposed_port(7280.tcp())
                    .with_exposed_port(7281.tcp())
                    .with_wait_for(WaitFor::message_on_either_std("REST server is ready"))
                    .with_container_name(&name)
                    .with_network(&network)
                    .with_env_var("QW_ENABLE_OTLP_ENDPOINT", "true")
                    .with_env_var("QW_ENABLE_JAEGER_ENDPOINT", "true")
                    .with_env_var("QW_DISABLE_TELEMETRY", "1")
                    .with_cmd(["run"])
                    .with_startup_timeout(STARTUP_TIMEOUT)
            })
            .await?;
        let port = mapped_port(&container, 7280, "Quickwit").await?;
        let otlp_port = mapped_port(&container, 7281, "Quickwit OTLP").await?;
        self.endpoints
            .insert(QUICKWIT_ADDR, format!("http://127.0.0.1:{port}"));
        self.endpoints
            .insert(OTLP_ADDR, format!("http://127.0.0.1:{otlp_port}"));
        self.containers.push(RunningContainer::Generic(container));
        Ok(())
    }

    pub async fn start_otel_collector(&mut self) -> io::Result<()> {
        if !self.mark_starting("otel-collector").await? {
            return Ok(());
        }
        let container = self
            .start_container(
                "otel-collector",
                4317.tcp(),
                "OpenTelemetry Collector",
                || {
                    GenericImage::new("otel/opentelemetry-collector", "0.159.0")
                        .with_exposed_port(4317.tcp())
                        .with_exposed_port(4318.tcp())
                        .with_copy_to("/etc/otelcol/config.yaml", OTEL_COLLECTOR_CONFIG.to_vec())
                        .with_cmd(["--config=/etc/otelcol/config.yaml"])
                        .with_startup_timeout(STARTUP_TIMEOUT)
                },
            )
            .await?;
        let grpc_port = mapped_port(&container, 4317, "OpenTelemetry Collector gRPC").await?;
        let http_port = mapped_port(&container, 4318, "OpenTelemetry Collector HTTP").await?;
        self.endpoints.insert(
            OTEL_COLLECTOR_GRPC_ADDR,
            format!("http://127.0.0.1:{grpc_port}"),
        );
        self.endpoints.insert(
            OTEL_COLLECTOR_HTTP_ADDR,
            format!("http://127.0.0.1:{http_port}"),
        );
        self.otel_collector_output = Some(CollectorFollower::start(&container));
        self.containers.push(RunningContainer::Generic(container));
        Ok(())
    }

    /// The OpenTelemetry Collector's followed output, once the Collector started.
    pub fn otel_collector_output(&self) -> Option<CollectorOutput> {
        self.otel_collector_output
            .as_ref()
            .map(CollectorFollower::output)
    }

    pub async fn start_jaeger(&mut self) -> io::Result<()> {
        if let Err(error) = self.start_quickwit().await {
            self.running.remove("quickwit");
            return Err(error);
        }
        if !self.mark_starting("jaeger").await? {
            return Ok(());
        }
        let quickwit_name = self.container_name("quickwit");
        let network = self.network_name("observability-stack");
        let container = self
            .start_container("jaeger", 16686.tcp(), "Jaeger", || {
                GenericImage::new("jaegertracing/jaeger-query", "1.60")
                    .with_exposed_port(16686.tcp())
                    .with_wait_for(WaitFor::message_on_either_std("Query server started"))
                    .with_network(&network)
                    .with_env_var("SPAN_STORAGE_TYPE", "grpc")
                    .with_env_var("GRPC_STORAGE_SERVER", format!("{quickwit_name}:7281"))
                    .with_env_var("GRPC_STORAGE_TLS", "false")
                    .with_startup_timeout(STARTUP_TIMEOUT)
            })
            .await?;
        let port = mapped_port(&container, 16686, "Jaeger").await?;
        self.endpoints
            .insert(JAEGER_ADDR, format!("http://127.0.0.1:{port}"));
        self.containers.push(RunningContainer::Generic(container));
        Ok(())
    }

    pub async fn start_sentry(&mut self) -> io::Result<()> {
        if !self.mark_starting("sentry").await? {
            return Ok(());
        }
        let container = self
            .start_container("sentry", 8000.tcp(), "Sentry", || {
                GenericImage::new("bugsink/bugsink", "2.3.1")
                    .with_exposed_port(8000.tcp())
                    .with_wait_for(WaitFor::http(
                        HttpWaitStrategy::new("/health/ready")
                            .with_port(8000.tcp())
                            .with_expected_status_code(200_u16),
                    ))
                    .with_env_var(
                        "SECRET_KEY",
                        "nervix-cucumber-sentry-secret-key-000000000000000000000000000000",
                    )
                    .with_env_var("CREATE_SUPERUSER", "admin@example.org:admin")
                    .with_env_var("PORT", "8000")
                    .with_env_var("BASE_URL", "http://127.0.0.1:8000")
                    .with_startup_timeout(STARTUP_TIMEOUT)
            })
            .await?;
        let port = mapped_port(&container, 8000, "Sentry").await?;
        let mut setup = container
            .exec(
                ExecCommand::new([
                    "bugsink-manage",
                    "shell",
                    "-c",
                    "import json; from projects.models import Project; project, _ = \
                     Project.objects.get_or_create(slug='nervix-cucumber', defaults={'name': \
                     'Nervix Cucumber'}); print(json.dumps({'id': project.id, 'key': \
                     project.sentry_key.hex}))",
                ])
                .with_cmd_ready_condition(CmdWaitFor::exit_code(0)),
            )
            .await
            .map_err(testcontainers_error("Sentry project initialization"))?;
        let setup_output = setup
            .stdout_to_vec()
            .await
            .map_err(testcontainers_error("Sentry project initialization output"))?;
        let setup = String::from_utf8(setup_output).map_err(io::Error::other)?;
        let project = setup
            .lines()
            .rev()
            .find_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .ok_or_else(|| {
                io::Error::other(format!(
                    "Sentry project initialization returned no JSON configuration: {setup}"
                ))
            })?;
        let project_id = project["id"]
            .as_u64()
            .ok_or_else(|| io::Error::other("Sentry project initialization omitted its id"))?;
        let sentry_key = project["key"]
            .as_str()
            .ok_or_else(|| io::Error::other("Sentry project initialization omitted its key"))?;
        self.endpoints
            .insert(SENTRY_ADDR, format!("http://127.0.0.1:{port}"));
        self.endpoints.insert(
            SENTRY_DSN,
            format!("http://{sentry_key}@127.0.0.1:{port}/{project_id}"),
        );
        self.containers.push(RunningContainer::Sentry(container));
        Ok(())
    }

    pub async fn sentry_event(&self, environment: &str) -> io::Result<Option<serde_json::Value>> {
        let container = self
            .containers
            .iter()
            .find_map(RunningContainer::sentry)
            .ok_or_else(|| {
                io::Error::other(
                    "Sentry test container is unavailable; add 'Given Sentry is running'",
                )
            })?;
        let environment = serde_json::to_string(environment).map_err(io::Error::other)?;
        let script = format!(
            "import json; from events.models import Event; event = \
             Event.objects.filter(environment={environment}).order_by('-ingested_at').first(); \
             print(json.dumps(event.get_parsed_data() if event else None))"
        );
        let mut query = container
            .exec(
                ExecCommand::new(["bugsink-manage", "shell", "-c", script.as_str()])
                    .with_cmd_ready_condition(CmdWaitFor::exit_code(0)),
            )
            .await
            .map_err(testcontainers_error("Sentry event query"))?;
        let output = query
            .stdout_to_vec()
            .await
            .map_err(testcontainers_error("Sentry event query output"))?;
        let output = String::from_utf8(output).map_err(io::Error::other)?;
        let event = output
            .lines()
            .rev()
            .find_map(|line| serde_json::from_str::<serde_json::Value>(line).ok());
        let Some(event) = event else {
            return Err(io::Error::other(format!(
                "Sentry event query returned no JSON value: {output}"
            )));
        };
        if event.is_null() {
            Ok(None)
        } else {
            Ok(Some(event))
        }
    }

    /// Stops following the Collector's output, then stops and removes every container this
    /// environment started, then its Ryuk cleanup container. A container that fails to tear down
    /// does not stop the others from being torn down, and its failure is kept with the rest.
    pub async fn shutdown(&mut self) -> Result<(), TeardownFailures> {
        if let Some(clients) = self.postgres_clients.take() {
            clients.close().await;
        }
        if let Some(follower) = self.otel_collector_output.take() {
            follower.stop().await;
        }
        let mut failures = Vec::new();
        for container in std::mem::take(&mut self.containers).into_iter().rev() {
            if self.mode.is_reusable() {
                drop(container);
            } else if let Err(error) = container.stop_and_remove().await {
                failures.push(error);
            }
        }
        self.running.clear();
        self.endpoints = DependencyEndpoints::default();
        self.tls = None;
        self.tls_configuration_hash = None;
        if let Err(error) = self.reaper.shutdown(failures.is_empty()).await {
            failures.push(error);
        }
        match TeardownFailures::of(failures) {
            None => Ok(()),
            Some(failures) => Err(failures),
        }
    }

    async fn mark_starting(&mut self, dependency: &'static str) -> io::Result<bool> {
        Ok(self.running.insert(dependency))
    }

    fn ensure_tls(&mut self) -> io::Result<&TlsMaterials> {
        if self.tls.is_none() {
            let tls = TlsMaterials::generate(self.mode)?;
            self.tls_configuration_hash = Some(blake3::hash(&tls.ca_pem).to_hex().to_string());
            self.endpoints.set_tls(&tls);
            self.tls = Some(tls);
        }
        Ok(self
            .tls
            .as_ref()
            .verified("the branch above assigns the materials whenever they are absent"))
    }

    async fn start_container<I, Build>(
        &mut self,
        role: &'static str,
        ready_port: ContainerPort,
        operation: &'static str,
        build: Build,
    ) -> io::Result<ContainerAsync<I>>
    where
        I: Image,
        Build: FnMut() -> ContainerRequest<I>,
    {
        self.start_container_with_readiness(
            role,
            ContainerReadiness::MappedTcp(ready_port),
            operation,
            build,
        )
        .await
    }

    async fn start_container_with_readiness<I, Build>(
        &mut self,
        role: &'static str,
        readiness: ContainerReadiness,
        operation: &'static str,
        mut build: Build,
    ) -> io::Result<ContainerAsync<I>>
    where
        I: Image,
        Build: FnMut() -> ContainerRequest<I>,
    {
        self.reaper.ensure_running().await?;
        let _startup_lock = if self.mode.is_reusable() {
            Some(ReusableStartupLock::acquire(&self.configuration_hash(role), operation).await?)
        } else {
            None
        };
        let mut start_retries = 0_u8;
        let mut replaced_failed_start = false;
        let mut replaced_unhealthy = false;
        loop {
            nervix_primitives::task::consume_budget().await;
            let name = self.container_name(role);
            let reusable_was_running =
                self.mode.is_reusable() && container_is_running_by_name(&name).await?;
            let container = match self.configure_container(role, build()).start().await {
                Ok(container) => container,
                Err(error) if !reusable_was_running && host_port_bind_conflict(&error) => {
                    // Docker created the named container but could not claim its random host port.
                    // Remove it before another attempt can select a different port.
                    remove_container_by_name_or_id(&name).await?;
                    if start_retries < 3 {
                        start_retries += 1;
                        continue;
                    }
                    return Err(testcontainers_error(operation)(error));
                }
                Err(_error)
                    if self.mode.is_reusable() && reusable_was_running && start_retries < 3 =>
                {
                    start_retries += 1;
                    nervix_primitives::time::sleep(Duration::from_millis(250)).await;
                    continue;
                }
                Err(error) if self.mode.is_reusable() && reusable_was_running => {
                    return Err(io::Error::other(format!(
                        "{operation} could not attach to running reusable container {name} after \
                         {} attempts: {error}; the container was preserved because another test \
                         suite may be using it",
                        start_retries + 1
                    )));
                }
                Err(error)
                    if self.mode.is_reusable()
                        && !replaced_failed_start
                        && container_was_created(&error) =>
                {
                    remove_container_by_name_or_id(&name)
                        .await
                        .map_err(|remove_error| {
                            io::Error::other(format!(
                                "{operation} reusable container {name} failed during startup \
                                 ({error}) and could not be removed: {remove_error}"
                            ))
                        })?;
                    replaced_failed_start = true;
                    start_retries = 0;
                    continue;
                }
                Err(_error) if self.mode.is_reusable() && start_retries < 3 => {
                    // Another process may have won the deterministic-name race after our
                    // preflight inspect. Let it finish startup, then attach on the next attempt.
                    start_retries += 1;
                    nervix_primitives::time::sleep(Duration::from_millis(250)).await;
                    continue;
                }
                Err(error) => return Err(testcontainers_error(operation)(error)),
            };

            match wait_for_container(&container, readiness, operation).await {
                Ok(()) => return Ok(container),
                Err(probe_error)
                    if self.mode.is_reusable() && !reusable_was_running && !replaced_unhealthy =>
                {
                    let id = container.id().to_string();
                    container.rm().await.map_err(|remove_error| {
                        io::Error::other(format!(
                            "{operation} reusable container {id} failed its readiness probe \
                             ({probe_error}) and could not be removed: {remove_error}"
                        ))
                    })?;
                    replaced_unhealthy = true;
                }
                Err(error) if self.mode.is_reusable() && reusable_was_running => {
                    return Err(io::Error::other(format!(
                        "{operation} reusable container {name} failed its readiness probe \
                         ({error}); the container was preserved because another test suite may be \
                         using it"
                    )));
                }
                Err(error) => return Err(error),
            }
        }
    }

    fn configure_container<I: Image>(
        &self,
        role: &'static str,
        request: ContainerRequest<I>,
    ) -> ContainerRequest<I> {
        let config_hash = self.configuration_hash(role);
        let request = self.with_lifecycle_labels(role, self.mode.is_reusable(), request);
        if self.mode.is_reusable() {
            request
                .with_container_name(reusable_container_name(role, &config_hash))
                .with_reuse(ReuseDirective::Always)
        } else {
            // The suite registry retains this handle for the complete Cucumber run. Never gives
            // every ownership path Testcontainers' removal-on-drop fallback; shutdown() still
            // performs an explicit graceful stop and removal so teardown failures are reported.
            request.with_reuse(ReuseDirective::Never)
        }
    }

    fn configure_transient_container<I: Image>(
        &self,
        role: &'static str,
        request: ContainerRequest<I>,
    ) -> ContainerRequest<I> {
        self.with_lifecycle_labels(role, false, request)
            .with_reuse(ReuseDirective::Never)
    }

    fn with_lifecycle_labels<I: Image>(
        &self,
        role: &'static str,
        reusable: bool,
        request: ContainerRequest<I>,
    ) -> ContainerRequest<I> {
        let mut labels = BTreeMap::from([
            (
                TESTCONTAINERS_CONFIG_LABEL.to_string(),
                self.configuration_hash(role),
            ),
            (TESTCONTAINERS_ROLE_LABEL.to_string(), role.to_string()),
            (
                TESTCONTAINERS_REUSABLE_LABEL.to_string(),
                reusable.to_string(),
            ),
        ]);
        if let Some((label, session)) = self.reaper.session_label() {
            labels.insert(label.to_string(), session.to_string());
        }
        request.with_labels(labels)
    }

    fn network_name(&self, stack: &'static str) -> String {
        if self.mode.is_reusable() {
            let hash = self.configuration_hash(stack);
            format!("nervix-cucumber-{stack}-{}", short_hash(&hash))
        } else {
            format!("nervix-cucumber-{}", self.scope_token())
        }
    }

    fn container_name(&self, role: &'static str) -> String {
        if self.mode.is_reusable() {
            let hash = self.configuration_hash(role);
            reusable_container_name(role, &hash)
        } else {
            format!("nervix-{role}-{}", self.scope_token())
        }
    }

    fn scope_token(&self) -> &str {
        &self.scope
    }

    fn configuration_hash(&self, role: &str) -> String {
        let base_hash = dependency_configuration_hash(role);
        let Some(tls_hash) = &self.tls_configuration_hash else {
            return base_hash;
        };
        let mut hasher = blake3::Hasher::new();
        hasher.update(base_hash.as_bytes());
        hasher.update(b"\0tls-ca\0");
        hasher.update(tls_hash.as_bytes());
        hasher.finalize().to_hex().to_string()
    }
}

#[derive(Debug)]
struct TlsDirectory {
    path: PathBuf,
    _temporary: Option<TempDir>,
}

impl TlsDirectory {
    fn temporary(directory: TempDir) -> Self {
        Self {
            path: directory.path().to_path_buf(),
            _temporary: Some(directory),
        }
    }

    fn persistent(path: PathBuf) -> Self {
        Self {
            path,
            _temporary: None,
        }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

#[derive(Clone, Copy)]
enum MongoDbClientAuthentication {
    Optional,
    Required,
}

impl MongoDbClientAuthentication {
    fn service(self) -> &'static str {
        match self {
            Self::Optional => "mongodb",
            Self::Required => "mongodb-mutual-tls",
        }
    }

    fn server_option(self) -> &'static str {
        match self {
            Self::Optional => "--tlsAllowConnectionsWithoutCertificates",
            Self::Required => "",
        }
    }
}

#[derive(Clone, Debug)]
struct TlsMaterials {
    dir: StdArc<TlsDirectory>,
    ca_path: PathBuf,
    identity_path: PathBuf,
    ca_pem: Vec<u8>,
    node_pem: Vec<u8>,
    node_key_pem: Vec<u8>,
    kafka_keystore: Vec<u8>,
}

impl TlsMaterials {
    fn generate(mode: ContainerMode) -> io::Result<Self> {
        if !mode.is_reusable() {
            let directory = StdArc::new(TlsDirectory::temporary(tempdir()?));
            Self::generate_at(directory.path())?;
            return Self::load(directory);
        }

        let cache_root = workspace_root()
            .join(".nervix-deps")
            .join("testcontainers")
            .join("tls");
        fs::create_dir_all(&cache_root)?;
        let cache_path = cache_root.join(dependency_configuration_hash("tls-materials"));
        if cache_path.exists() {
            return Self::load(StdArc::new(TlsDirectory::persistent(cache_path)));
        }

        let staging = tempdir_in(&cache_root)?;
        Self::generate_at(staging.path())?;
        match fs::rename(staging.path(), &cache_path) {
            Ok(()) => {}
            Err(error) if cache_path.exists() => {
                // A concurrent test process won the race. Its directory was atomically renamed
                // only after every certificate and key had been written.
                drop(error);
            }
            Err(error) => return Err(error),
        }
        Self::load(StdArc::new(TlsDirectory::persistent(cache_path)))
    }

    fn generate_at(directory: &Path) -> io::Result<()> {
        let ca_path = directory.join("ca.pem");
        let ca_key_path = directory.join("ca-key.pem");
        let node_path = directory.join("node.pem");
        let node_key_path = directory.join("node-key.pem");
        let node_csr_path = directory.join("node.csr");
        let ca_config_path = directory.join("ca.cnf");
        let leaf_config_path = directory.join("leaf.cnf");
        let keystore_path = directory.join("kafka.keystore.p12");

        fs::write(
            &ca_config_path,
            r#"[ req ]
default_bits = 2048
distinguished_name = req_distinguished_name
prompt = no
x509_extensions = v3_ca

[ req_distinguished_name ]
CN = nervix-cucumber-ca

[ v3_ca ]
basicConstraints = critical, CA:TRUE
keyUsage = critical, keyCertSign, cRLSign
subjectKeyIdentifier = hash
"#,
        )?;
        // `*.nervix.test` is the zone the scenario DNS fixture answers, so a dependency reached
        // through a fixture name presents a certificate for the name its client dialled.
        fs::write(
            &leaf_config_path,
            r#"[ req ]
default_bits = 2048
distinguished_name = req_leaf_distinguished_name
prompt = no
req_extensions = v3_req

[ req_leaf_distinguished_name ]
CN = localhost

[ v3_req ]
basicConstraints = CA:FALSE
keyUsage = critical, digitalSignature, keyEncipherment
extendedKeyUsage = serverAuth, clientAuth
subjectAltName = @alt_names

[ alt_names ]
DNS.1 = localhost
DNS.2 = *.nervix.test
IP.1 = 127.0.0.1
"#,
        )?;

        run_openssl(
            vec![
                "req".into(),
                "-x509".into(),
                "-newkey".into(),
                "rsa:2048".into(),
                "-nodes".into(),
                "-keyout".into(),
                path_argument(&ca_key_path),
                "-out".into(),
                path_argument(&ca_path),
                "-days".into(),
                "3650".into(),
                "-config".into(),
                path_argument(&ca_config_path),
            ],
            "generate the scenario certificate authority",
        )?;
        run_openssl(
            vec![
                "req".into(),
                "-new".into(),
                "-newkey".into(),
                "rsa:2048".into(),
                "-nodes".into(),
                "-keyout".into(),
                path_argument(&node_key_path),
                "-out".into(),
                path_argument(&node_csr_path),
                "-config".into(),
                path_argument(&leaf_config_path),
            ],
            "generate the scenario server certificate request",
        )?;
        run_openssl(
            vec![
                "x509".into(),
                "-req".into(),
                "-in".into(),
                path_argument(&node_csr_path),
                "-CA".into(),
                path_argument(&ca_path),
                "-CAkey".into(),
                path_argument(&ca_key_path),
                "-CAcreateserial".into(),
                "-out".into(),
                path_argument(&node_path),
                "-days".into(),
                "3650".into(),
                "-extensions".into(),
                "v3_req".into(),
                "-extfile".into(),
                path_argument(&leaf_config_path),
            ],
            "sign the scenario server certificate",
        )?;
        run_openssl(
            vec![
                "pkcs12".into(),
                "-export".into(),
                "-in".into(),
                path_argument(&node_path),
                "-inkey".into(),
                path_argument(&node_key_path),
                "-name".into(),
                "kafka".into(),
                "-certfile".into(),
                path_argument(&ca_path),
                "-out".into(),
                path_argument(&keystore_path),
                "-passout".into(),
                format!("pass:{KAFKA_KEYSTORE_PASSWORD}").into(),
            ],
            "generate the Kafka PKCS#12 keystore",
        )?;

        Ok(())
    }

    fn load(dir: StdArc<TlsDirectory>) -> io::Result<Self> {
        use io::Write as _;

        let ca_path = dir.path().join("ca.pem");
        let ca_pem = fs::read(&ca_path)?;
        let node_pem = fs::read(dir.path().join("node.pem"))?;
        let node_key_pem = fs::read(dir.path().join("node-key.pem"))?;
        let identity_path = dir.path().join("client-identity.pem");
        let mut identity = NamedTempFile::new_in(dir.path())?;
        identity.write_all(&node_pem)?;
        identity.write_all(b"\n")?;
        identity.write_all(&node_key_pem)?;
        identity
            .persist(&identity_path)
            .map_err(|error| error.error)?;
        let kafka_keystore = fs::read(dir.path().join("kafka.keystore.p12"))?;
        Ok(Self {
            dir,
            ca_path,
            identity_path,
            ca_pem,
            node_pem,
            node_key_pem,
            kafka_keystore,
        })
    }
}

fn dependency_configuration_hash(role: &str) -> String {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"nervix-cucumber-testcontainer-v1\0");
    hasher.update(role.as_bytes());
    hasher.update(&[0]);
    hasher.update(DEPENDENCY_CONFIGURATION_SOURCE);
    for file in DEPENDENCY_CONFIGURATION_FILES {
        let file_len: u64 = file.len().arch_into();
        hasher.update(&file_len.to_le_bytes());
        hasher.update(file);
    }
    hasher.finalize().to_hex().to_string()
}

fn short_hash(hash: &str) -> &str {
    hash.get(..16)
        .assured("a BLAKE3 hex digest is always 64 ASCII characters")
}

fn reusable_container_name(role: &str, config_hash: &str) -> String {
    format!("nervix-cucumber-{role}-{}", short_hash(config_hash))
}

fn container_was_created(error: &TestcontainersError) -> bool {
    matches!(
        error,
        TestcontainersError::WaitContainer(_)
            | TestcontainersError::PortNotExposed { .. }
            | TestcontainersError::MissingInfo(_)
            | TestcontainersError::Exec(_)
    )
}

fn host_port_bind_conflict(error: &TestcontainersError) -> bool {
    matches!(
        error,
        TestcontainersError::Client(ClientError::StartContainer(
            DockerError::DockerResponseServerError { message, .. }
        )) if message.contains("address already in use")
    )
}

struct ReusableStartupLock(fs::File);

impl ReusableStartupLock {
    async fn acquire(configuration_hash: &str, operation: &str) -> io::Result<Self> {
        let path = env::temp_dir().join(format!(
            "nervix-testcontainers-{}.lock",
            short_hash(configuration_hash)
        ));
        let file = fs::OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&path)?;
        let deadline = nervix_primitives::time::Instant::now() + STARTUP_TIMEOUT;
        loop {
            nervix_primitives::task::consume_budget().await;
            match file.try_lock() {
                Ok(()) => return Ok(Self(file)),
                Err(fs::TryLockError::WouldBlock)
                    if nervix_primitives::time::Instant::now() < deadline =>
                {
                    nervix_primitives::time::sleep(Duration::from_millis(100)).await;
                }
                Err(fs::TryLockError::WouldBlock) => {
                    return Err(io::Error::other(format!(
                        "timed out waiting for another process to finish starting {operation} \
                         reusable container"
                    )));
                }
                Err(fs::TryLockError::Error(error)) => return Err(error),
            }
        }
    }
}

impl Drop for ReusableStartupLock {
    fn drop(&mut self) {
        self.0
            .unlock()
            .discarded("closing the file releases the lock, which happens as this guard drops");
    }
}

async fn container_is_running_by_name(name: &str) -> io::Result<bool> {
    let docker = Docker::connect_with_defaults().map_err(io::Error::other)?;
    match docker.inspect_container(name, None).await {
        Ok(container) => match container.state {
            Some(state) => Ok(state.running == Some(true)),
            None => Ok(false),
        },
        Err(testcontainers::bollard::errors::Error::DockerResponseServerError {
            status_code: 404,
            ..
        }) => Ok(false),
        Err(error) => Err(io::Error::other(error)),
    }
}

async fn container_exists_by_name_or_id(name_or_id: &str) -> io::Result<bool> {
    let docker = Docker::connect_with_defaults().map_err(io::Error::other)?;
    match docker.inspect_container(name_or_id, None).await {
        Ok(_) => Ok(true),
        Err(testcontainers::bollard::errors::Error::DockerResponseServerError {
            status_code: 404,
            ..
        }) => Ok(false),
        Err(error) => Err(io::Error::other(error)),
    }
}

async fn remove_container_by_name_or_id(name_or_id: &str) -> io::Result<()> {
    let docker = Docker::connect_with_defaults().map_err(io::Error::other)?;
    let options = RemoveContainerOptionsBuilder::new()
        .force(true)
        .v(true)
        .build();
    match docker.remove_container(name_or_id, Some(options)).await {
        Ok(()) => Ok(()),
        Err(testcontainers::bollard::errors::Error::DockerResponseServerError {
            status_code: 404,
            ..
        }) => Ok(()),
        Err(error) => Err(io::Error::other(error)),
    }
}

fn path_argument(path: &Path) -> OsString {
    path.as_os_str().to_owned()
}

fn run_openssl(arguments: Vec<OsString>, operation: &str) -> io::Result<()> {
    let output = Command::new("openssl")
        .args(arguments)
        .output()
        .map_err(io::Error::other)?;
    if output.status.success() {
        return Ok(());
    }
    Err(io::Error::other(format!(
        "openssl failed to {operation}: {}",
        String::from_utf8_lossy(&output.stderr).trim()
    )))
}

#[derive(Debug)]
enum RunningContainer {
    Generic(ContainerAsync<GenericImage>),
    Kafka(ContainerAsync<KafkaImage>),
    /// The front of the Kafka token server, which holds the clients it admits.
    KafkaTokenGate(ContainerAsync<GenericImage>),
    Sentry(ContainerAsync<GenericImage>),
}

impl RunningContainer {
    fn kafka(&self) -> Option<&ContainerAsync<KafkaImage>> {
        if let Self::Kafka(container) = self {
            Some(container)
        } else {
            None
        }
    }

    fn kafka_token_gate(&self) -> Option<&ContainerAsync<GenericImage>> {
        if let Self::KafkaTokenGate(container) = self {
            Some(container)
        } else {
            None
        }
    }

    fn sentry(&self) -> Option<&ContainerAsync<GenericImage>> {
        if let Self::Sentry(container) = self {
            Some(container)
        } else {
            None
        }
    }

    fn id(&self) -> String {
        match self {
            Self::Generic(container)
            | Self::KafkaTokenGate(container)
            | Self::Sentry(container) => container.id().to_string(),
            Self::Kafka(container) => container.id().to_string(),
        }
    }

    async fn stop_and_remove(self) -> error_stack::Result<(), ContainerTeardownError> {
        match self {
            Self::Generic(container)
            | Self::KafkaTokenGate(container)
            | Self::Sentry(container) => stop_and_remove(container).await,
            Self::Kafka(container) => stop_and_remove(container).await,
        }
    }
}

/// Runs `command` in `container` and hands over what it printed. A command that exits with any
/// status but zero fails with everything it printed.
async fn execute_in<I: Image>(
    container: &ContainerAsync<I>,
    operation: &'static str,
    command: Vec<String>,
) -> io::Result<String> {
    let mut executed = container
        .exec(ExecCommand::new(command).with_cmd_ready_condition(CmdWaitFor::exit()))
        .await
        .map_err(testcontainers_error(operation))?;
    let output = executed
        .stdout_to_vec()
        .await
        .map_err(testcontainers_error(operation))?;
    let exit_code = executed
        .exit_code()
        .await
        .map_err(testcontainers_error(operation))?;
    if exit_code == Some(0) {
        return String::from_utf8(output).map_err(io::Error::other);
    }
    let failure = executed
        .stderr_to_vec()
        .await
        .map_err(testcontainers_error(operation))?;
    Err(io::Error::other(format!(
        "{operation} exited with {exit_code:?}: {}{}",
        String::from_utf8_lossy(&output),
        String::from_utf8_lossy(&failure)
    )))
}

/// Why a test container could not be torn down. Removal is attempted even when the stop fails, so
/// one teardown can report both.
#[derive(Debug, Error)]
pub enum ContainerTeardownError {
    #[error("failed to stop test container {container}")]
    Stop { container: String },
    #[error("failed to remove test container {container}")]
    Remove { container: String },
    #[error("failed to remove Ryuk container {container}")]
    RemoveReaper { container: String },
}

/// What a teardown failed to do: the report of each container that would not stop or be removed,
/// in the order the teardown met them. It holds at least one.
#[derive(Debug)]
pub struct TeardownFailures(Vec<Report<ContainerTeardownError>>);

impl TeardownFailures {
    /// The failures among `reports`, or none when the teardown failed nothing.
    fn of(reports: Vec<Report<ContainerTeardownError>>) -> Option<Self> {
        if reports.is_empty() {
            None
        } else {
            Some(Self(reports))
        }
    }

    /// The report of every failure, in the order the teardown met them.
    pub fn reports(&self) -> &[Report<ContainerTeardownError>] {
        &self.0
    }
}

impl From<Report<ContainerTeardownError>> for TeardownFailures {
    fn from(failure: Report<ContainerTeardownError>) -> Self {
        Self(vec![failure])
    }
}

impl fmt::Display for TeardownFailures {
    /// Every failure with each cause beneath it, the failures separated by semicolons, so a
    /// teardown is reported on one line however many containers failed.
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (index, failure) in self.0.iter().enumerate() {
            if index > 0 {
                formatter.write_str("; ")?;
            }
            write!(formatter, "{failure:#}")?;
        }
        Ok(())
    }
}

async fn stop_and_remove<I: Image>(
    container: ContainerAsync<I>,
) -> error_stack::Result<(), ContainerTeardownError> {
    let id = container.id().to_string();
    let stopped = container.stop_with_timeout(Some(10)).await;
    let removed = container.rm().await;
    let stop_failure = match stopped {
        Ok(()) => None,
        Err(error) => Some(
            Report::new(error).change_context(ContainerTeardownError::Stop {
                container: id.clone(),
            }),
        ),
    };
    let remove_failure = match removed {
        Ok(()) => None,
        Err(error) => Some(
            Report::new(error).change_context(ContainerTeardownError::Remove { container: id }),
        ),
    };
    match (stop_failure, remove_failure) {
        (None, None) => Ok(()),
        (Some(failure), None) | (None, Some(failure)) => Err(failure),
        (Some(mut stop), Some(remove)) => {
            stop.extend_one(remove);
            Err(stop)
        }
    }
}

async fn wait_for_container<I: Image>(
    container: &ContainerAsync<I>,
    readiness: ContainerReadiness,
    dependency: &'static str,
) -> io::Result<()> {
    match readiness {
        ContainerReadiness::MappedTcp(port) => {
            wait_for_container_tcp(container, port, dependency).await
        }
        ContainerReadiness::Http {
            port,
            path,
            bearer_token,
        } => {
            let host_port = container
                .get_host_port_ipv4(port)
                .await
                .map_err(testcontainers_error(dependency))?;
            HttpReadiness::new(host_port, path, bearer_token)
                .wait(REUSABLE_READY_TIMEOUT)
                .await
                .map_err(|error| {
                    io::Error::other(format!(
                        "{dependency} container {} failed its readiness probe: {error}",
                        container.id()
                    ))
                })
        }
        ContainerReadiness::Running => container
            .is_running()
            .await
            .map_err(testcontainers_error(dependency))?
            .then_some(())
            .ok_or_else(|| {
                io::Error::other(format!(
                    "{dependency} container {} stopped during startup",
                    container.id()
                ))
            }),
    }
}

async fn wait_for_container_tcp<I: Image>(
    container: &ContainerAsync<I>,
    port: ContainerPort,
    dependency: &'static str,
) -> io::Result<()> {
    let host_port = container
        .get_host_port_ipv4(port)
        .await
        .map_err(testcontainers_error(dependency))?;
    let deadline = nervix_primitives::time::Instant::now() + REUSABLE_READY_TIMEOUT;
    loop {
        nervix_primitives::task::consume_budget().await;
        let connection_error =
            match nervix_primitives::net::TcpStream::connect(("127.0.0.1", host_port)).await {
                Ok(stream) => {
                    drop(stream);
                    return Ok(());
                }
                Err(error) => error,
            };
        if nervix_primitives::time::Instant::now() >= deadline {
            return Err(io::Error::other(format!(
                "{dependency} container {} did not accept TCP connections on random host port \
                 {host_port} within {} seconds: {}",
                container.id(),
                REUSABLE_READY_TIMEOUT.as_secs(),
                connection_error
            )));
        }
        nervix_primitives::time::sleep(Duration::from_millis(200)).await;
    }
}

async fn mapped_port<I: Image>(
    container: &ContainerAsync<I>,
    port: u16,
    dependency: &'static str,
) -> io::Result<u16> {
    container
        .get_host_port_ipv4(port.tcp())
        .await
        .map_err(testcontainers_error(dependency))
}

async fn provision_gcs_bucket(endpoint: &str) -> io::Result<()> {
    let client = reqwest::Client::new();
    let create_url = format!("{endpoint}/storage/v1/b?project=nervix");
    let inspect_url = format!("{endpoint}/storage/v1/b/nervix-iceberg");
    let deadline = nervix_primitives::time::Instant::now() + STARTUP_TIMEOUT;
    loop {
        nervix_primitives::task::consume_budget().await;
        let attempt_error = match client
            .post(&create_url)
            .json(&serde_json::json!({ "name": "nervix-iceberg" }))
            .send()
            .await
        {
            Ok(response) if response.status().is_success() => return Ok(()),
            Ok(response) => {
                let create_status = response.status();
                match client.get(&inspect_url).send().await {
                    Ok(response) if response.status().is_success() => return Ok(()),
                    Ok(response) => format!(
                        "create returned {create_status}; lookup returned {}",
                        response.status()
                    ),
                    Err(error) => {
                        format!("create returned {create_status}; lookup failed: {error}")
                    }
                }
            }
            Err(error) => error.to_string(),
        };
        if nervix_primitives::time::Instant::now() >= deadline {
            return Err(io::Error::other(format!(
                "fake GCS did not provision bucket 'nervix-iceberg' before timeout: \
                 {attempt_error}"
            )));
        }
        nervix_primitives::time::sleep(Duration::from_millis(200)).await;
    }
}

fn testcontainers_error(operation: &'static str) -> impl FnOnce(TestcontainersError) -> io::Error {
    move |error| io::Error::other(format!("{operation} test container failed: {error}"))
}

#[derive(Clone, Debug)]
struct KafkaImage {
    env: BTreeMap<String, String>,
    docker_host: String,
    run: KafkaRun,
}

impl KafkaImage {
    fn new(docker_host: String, run: KafkaRun) -> Self {
        let env = [
            ("KAFKA_NODE_ID", "1"),
            ("KAFKA_PROCESS_ROLES", "broker,controller"),
            (
                "KAFKA_LISTENERS",
                "PLAINTEXT://0.0.0.0:9092,BROKER://0.0.0.0:9093,SSL://0.0.0.0:9094,\
                 CONTROLLER://0.0.0.0:9095,AUTH://0.0.0.0:9096,SCRAM://0.0.0.0:9097,\
                 OAUTH://0.0.0.0:9098",
            ),
            (
                "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP",
                "PLAINTEXT:PLAINTEXT,BROKER:PLAINTEXT,SSL:SSL,CONTROLLER:PLAINTEXT,\
                 AUTH:SASL_PLAINTEXT,SCRAM:SASL_SSL,OAUTH:SASL_SSL",
            ),
            ("KAFKA_SASL_ENABLED_MECHANISMS", "PLAIN"),
            (
                "KAFKA_LISTENER_NAME_AUTH_PLAIN_SASL_JAAS_CONFIG",
                r#"org.apache.kafka.common.security.plain.PlainLoginModule required user_scenario="kafka-fixture-password";"#,
            ),
            // The SCRAM listener signs in the users a scenario creates, whose credentials the
            // broker keeps in its metadata.
            (
                "KAFKA_LISTENER_NAME_SCRAM_SASL_ENABLED_MECHANISMS",
                "SCRAM-SHA-512",
            ),
            (
                "KAFKA_LISTENER_NAME_SCRAM_SCRAM___SHA___512_SASL_JAAS_CONFIG",
                "org.apache.kafka.common.security.scram.ScramLoginModule required;",
            ),
            // The OAUTH listener verifies each token's signature with the token server's key, read
            // from a file, and accepts only a token for the expected audience.
            ("KAFKA_LISTENER_NAME_OAUTH_SASL_ENABLED_MECHANISMS", "OAUTHBEARER"),
            (
                "KAFKA_LISTENER_NAME_OAUTH_OAUTHBEARER_SASL_JAAS_CONFIG",
                "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule required;",
            ),
            (
                "KAFKA_LISTENER_NAME_OAUTH_OAUTHBEARER_SASL_SERVER_CALLBACK_HANDLER_CLASS",
                "org.apache.kafka.common.security.oauthbearer.OAuthBearerValidatorCallbackHandler",
            ),
            ("KAFKA_SASL_OAUTHBEARER_JWKS_ENDPOINT_URL", KAFKA_OAUTH_JWKS_URL),
            (
                "KAFKA_SASL_OAUTHBEARER_EXPECTED_AUDIENCE",
                kafka_token_server::AUDIENCE,
            ),
            ("KAFKA_INTER_BROKER_LISTENER_NAME", "BROKER"),
            ("KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER"),
            ("KAFKA_CONTROLLER_QUORUM_VOTERS", "1@localhost:9095"),
            ("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1"),
            ("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1"),
            ("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1"),
            ("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0"),
            ("KAFKA_SSL_KEYSTORE_FILENAME", "kafka.keystore.p12"),
            ("KAFKA_SSL_KEYSTORE_CREDENTIALS", "kafka_keystore_creds"),
            ("KAFKA_SSL_KEY_CREDENTIALS", "kafka_key_creds"),
            ("KAFKA_SSL_KEYSTORE_TYPE", "PKCS12"),
        ]
        .into_iter()
        .chain(run.heap())
        .map(|(key, value)| (key.to_string(), value.to_string()))
        .collect();
        Self {
            env,
            docker_host,
            run,
        }
    }

    /// Each listener as a client reaches it. A TLS listener names `localhost`, the name its
    /// certificate holds, so a client that checks the broker's name accepts it.
    fn advertised_listeners(&self, ports: KafkaHostPorts) -> String {
        let KafkaHostPorts {
            plaintext,
            tls,
            sasl,
            scram,
            oauth,
        } = ports;
        format!(
            "PLAINTEXT://127.0.0.1:{plaintext},BROKER://{}:9093,SSL://localhost:{tls},AUTH://127.\
             0.0.1:{sasl},SCRAM://localhost:{scram},OAUTH://localhost:{oauth}",
            self.docker_host
        )
    }
}

/// The host ports Docker published for the listeners a client outside the container reaches.
#[derive(Clone, Copy, Debug)]
struct KafkaHostPorts {
    plaintext: u16,
    tls: u16,
    sasl: u16,
    scram: u16,
    oauth: u16,
}

impl Image for KafkaImage {
    fn name(&self) -> &str {
        "apache/kafka"
    }

    fn tag(&self) -> &str {
        "3.9.1"
    }

    fn ready_conditions(&self) -> Vec<WaitFor> {
        Vec::new()
    }

    fn entrypoint(&self) -> Option<&str> {
        Some("bash")
    }

    fn env_vars(
        &self,
    ) -> impl IntoIterator<Item = (impl Into<Cow<'_, str>>, impl Into<Cow<'_, str>>)> {
        &self.env
    }

    fn cmd(&self) -> impl IntoIterator<Item = impl Into<Cow<'_, str>>> {
        [
            "-c".to_string(),
            format!(
                "while [ ! -f {KAFKA_START_SCRIPT} ]; do sleep 0.1; done; chmod 755 \
                 {KAFKA_START_SCRIPT}; exec {KAFKA_START_SCRIPT}"
            ),
        ]
    }

    fn expose_ports(&self) -> &[ContainerPort] {
        &[
            KAFKA_PLAINTEXT_PORT,
            KAFKA_TLS_PORT,
            KAFKA_SASL_PORT,
            KAFKA_SCRAM_PORT,
            KAFKA_OAUTH_PORT,
        ]
    }

    fn exec_after_start(
        &self,
        state: ContainerState,
    ) -> Result<Vec<ExecCommand>, TestcontainersError> {
        let advertised_listeners = self.advertised_listeners(KafkaHostPorts {
            plaintext: state.host_port_ipv4(KAFKA_PLAINTEXT_PORT)?,
            tls: state.host_port_ipv4(KAFKA_TLS_PORT)?,
            sasl: state.host_port_ipv4(KAFKA_SASL_PORT)?,
            scram: state.host_port_ipv4(KAFKA_SCRAM_PORT)?,
            oauth: state.host_port_ipv4(KAFKA_OAUTH_PORT)?,
        });
        let script = format!(
            "#!/usr/bin/env bash\nset -eu\nexport \
             KAFKA_ADVERTISED_LISTENERS={advertised_listeners}\n{}",
            self.run.launch()
        );
        Ok(vec![
            ExecCommand::new(vec![
                "sh".to_string(),
                "-c".to_string(),
                format!(
                    "printf '%s' '{}' > {KAFKA_START_SCRIPT}.tmp && chmod 755 \
                     {KAFKA_START_SCRIPT}.tmp && mv {KAFKA_START_SCRIPT}.tmp {KAFKA_START_SCRIPT}",
                    script.replace('\'', "'\\''")
                ),
            ])
            .with_container_ready_conditions(vec![WaitFor::message_on_stdout(
                "Kafka Server started",
            )]),
        ])
    }
}

#[cfg(test)]
mod tests {
    use std::{ffi::OsStr, num::NonZeroUsize};

    use clap::{CommandFactory as _, Parser as _};
    use error_stack::Report;

    use super::{
        ClientError, ContainerMode, ContainerTeardownError, DependencyEnvironment, DockerError,
        KAFKA_OAUTH_JWKS_PATH, KAFKA_OAUTH_JWKS_URL, KafkaHostPorts, KafkaImage, KafkaRun,
        TEST_CONCURRENCY_FACTOR_ENV, TeardownFailures, TestParallelism, TestParallelismArgs,
        TestcontainersError, host_port_bind_conflict,
    };

    #[derive(clap::Parser)]
    struct TestCli {
        #[command(flatten)]
        parallelism: TestParallelismArgs,
    }

    #[test]
    fn a_teardown_reports_every_failure_with_its_cause_on_one_line() {
        assert!(TeardownFailures::of(Vec::new()).is_none());

        let mut kafka = Report::new(std::io::Error::other("stop timed out")).change_context(
            ContainerTeardownError::Stop {
                container: "kafka".to_string(),
            },
        );
        kafka.extend_one(
            Report::new(std::io::Error::other("container is running")).change_context(
                ContainerTeardownError::Remove {
                    container: "kafka".to_string(),
                },
            ),
        );
        let reaper = Report::new(std::io::Error::other("no such container")).change_context(
            ContainerTeardownError::RemoveReaper {
                container: "ryuk".to_string(),
            },
        );
        let failures =
            TeardownFailures::of(vec![kafka, reaper]).expect("a teardown with failures keeps them");

        assert_eq!(failures.reports().len(), 2);
        assert!(matches!(
            failures.reports()[1].current_context(),
            ContainerTeardownError::RemoveReaper { container } if container == "ryuk"
        ));
        assert_eq!(
            failures.to_string(),
            "failed to stop test container kafka: stop timed out: failed to remove test container \
             kafka: container is running; failed to remove Ryuk container ryuk: no such container"
        );
    }

    #[test]
    fn test_parallelism_args_declare_default_and_accept_a_positive_factor() {
        let command = TestCli::command();
        let factor = command
            .get_arguments()
            .find(|argument| argument.get_id() == "concurrency_factor")
            .expect("concurrency factor argument should exist");
        let configured = TestCli::try_parse_from(["test", "--concurrency-factor", "3"])
            .expect("positive concurrency factor should parse");

        assert_eq!(factor.get_default_values(), [OsStr::new("1")]);
        assert_eq!(configured.parallelism.concurrency_factor().get(), 3);
        assert!(TestCli::try_parse_from(["test", "--concurrency-factor", "0"]).is_err());
    }

    #[test]
    fn test_parallelism_args_declare_the_environment_override() {
        let command = TestCli::command();
        let factor = command
            .get_arguments()
            .find(|argument| argument.get_id() == "concurrency_factor")
            .expect("concurrency factor argument should exist");

        assert_eq!(
            factor.get_env(),
            Some(OsStr::new(TEST_CONCURRENCY_FACTOR_ENV))
        );
    }

    #[test]
    fn test_parallelism_scales_from_available_cpus() {
        let parallelism = TestParallelism::from_available_cpus(
            NonZeroUsize::new(12).expect("test CPU count is non-zero"),
        );

        assert_eq!(
            parallelism
                .max_concurrent_scenarios(NonZeroUsize::new(3).expect("test factor is non-zero")),
            36
        );
        assert_eq!(parallelism.tokio_worker_threads(), 12);
    }

    #[test]
    fn kafka_advertises_separate_host_and_docker_listeners() {
        let image = KafkaImage::new("nervix-kafka-run".to_string(), KafkaRun::Once);

        assert_eq!(
            image.advertised_listeners(KafkaHostPorts {
                plaintext: 32_001,
                tls: 32_002,
                sasl: 32_003,
                scram: 32_004,
                oauth: 32_005,
            }),
            "PLAINTEXT://127.0.0.1:32001,BROKER://nervix-kafka-run:9093,SSL://localhost:32002,\
             AUTH://127.0.0.1:32003,SCRAM://localhost:32004,OAUTH://localhost:32005"
        );
    }

    #[test]
    fn the_oauth_listener_reads_the_key_set_the_broker_is_given() {
        assert_eq!(
            KAFKA_OAUTH_JWKS_URL,
            format!("file://{KAFKA_OAUTH_JWKS_PATH}")
        );
    }

    #[nervix_primitives::test]
    async fn a_scram_user_is_created_only_with_a_password_the_tool_reads_whole_on_a_running_broker()
    {
        let environment = DependencyEnvironment::new("kafka-scram-unit", ContainerMode::Ephemeral);
        for (user, password) in [
            ("", "hunter2"),
            ("reader", ""),
            ("reader", "hunter2,iterations=1"),
            ("reader", "hunter=2"),
            ("reader", "[hunter2"),
            ("reader", "hunter2]"),
        ] {
            let refusal = environment
                .create_kafka_scram_user(user, password)
                .await
                .expect_err("a credential the tool would read differently is refused");
            assert!(
                refusal
                    .to_string()
                    .contains("a password without ',', '=', '[' or ']'"),
                "{refusal}"
            );
            assert!(!refusal.to_string().contains("hunter"), "{refusal}");
        }

        let not_running = environment
            .create_kafka_scram_user("reader", "hunter2")
            .await
            .expect_err("no broker runs");
        assert!(
            not_running.to_string().contains("'Given Kafka is running'"),
            "{not_running}"
        );
    }

    #[test]
    fn only_a_docker_start_port_conflict_allows_container_replacement() {
        let docker_error = || DockerError::DockerResponseServerError {
            status_code: 500,
            message: "failed to listen on TCP socket: address already in use".to_string(),
        };
        assert!(host_port_bind_conflict(&TestcontainersError::Client(
            ClientError::StartContainer(docker_error())
        )));
        assert!(!host_port_bind_conflict(&TestcontainersError::Client(
            ClientError::CreateContainer(docker_error())
        )));
        assert!(!host_port_bind_conflict(&TestcontainersError::Client(
            ClientError::StartContainer(DockerError::DockerResponseServerError {
                status_code: 500,
                message: "image startup failed".to_string(),
            })
        )));
    }
}
