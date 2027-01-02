//! Outside the layer order: the scenario suite's shared external dependencies.
//!
//! - **Owns.** Suite startup and teardown, publishing endpoint snapshots, and sharing ready Postgres
//!   observation clients with scenarios.
//! - **Depends on.** The test environment's container, client, TLS, and observation contracts.
//! - **Must not know.** Product graph construction, connector plans, or node lifecycle policy.

use std::{
    fmt, io,
    path::{Path, PathBuf},
};

use nervix_primitives::sync::{Mutex, blocking::OnceLock};
pub(crate) use nervix_test_environment::{
    AWS_KMS_ACCOUNT, AWS_KMS_ENDPOINT, AWS_KMS_TLS_ENDPOINT, CLICKHOUSE_ADDR, CLICKHOUSE_TLS_ADDR,
    DependencyEndpoints, ICEBERG_REST_ADDR, KAFKA_ADDR, KAFKA_DOCKER_ADDR, KAFKA_DOCKER_NETWORK,
    MOCK_HTTP_ADDR, MOCK_WS_ADDR, MOCK_WSS_ADDR, MONGODB_ADDR, MONGODB_MTLS_ADDR,
    MONGODB_REPLICA_SET_ADDR, MONGODB_TLS_ADDR, MQTT_ADDR, MQTT_TLS_ADDR, MYSQL_ADDR,
    MYSQL_TLS_ADDR, NATS_ADDR, NATS_TLS_ADDR, PULSAR_ADDR, PULSAR_ADMIN_ADDR, PULSAR_AUTH_ADDR,
    PULSAR_AUTH_TOKEN, PULSAR_TLS_ADDR, QUICKWIT_ADDR, RABBITMQ_ADDR, RABBITMQ_MANAGEMENT_ADDR,
    RABBITMQ_TLS_ADDR, REDIS_ADDR, REDIS_REQUIRED_PASSWORD_ADDR, REDIS_SMALL_BULK_LIMIT_ADDR,
    REDIS_TLS_ADDR, RUSTFS_ADDR, SQS_ENDPOINT, SQS_TLS_ENDPOINT,
    collector_exports::CollectorSignal,
    collector_output::{CollectorOutput, CollectorWait},
};
use nervix_test_environment::{
    ContainerMode, DependencyEnvironment, PostgresClients, TeardownFailures,
    configure_process_lifecycle,
    elasticsearch::{Fixture as ElasticsearchFixture, peer::FaultProxy as ElasticsearchFaultProxy},
    snowflake::SnowflakeService,
};

use super::runner_observation::observe_off_the_runner;

static SUITE_DEPENDENCIES: OnceLock<Mutex<DependencyEnvironment>> = OnceLock::new();

#[derive(Clone, Default)]
pub(crate) struct TestDependencies {
    endpoints: DependencyEndpoints,
    tls_dir: Option<PathBuf>,
    /// The suite's view of the OpenTelemetry Collector's output, once the Collector started.
    otel_collector_output: Option<CollectorOutput>,
    postgres_clients: Option<PostgresClients>,
}

impl fmt::Debug for TestDependencies {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TestDependencies")
            .field("endpoints", &self.endpoints)
            .field("tls_materials_generated", &self.tls_dir.is_some())
            .field(
                "otel_collector_followed",
                &self.otel_collector_output.is_some(),
            )
            .finish()
    }
}

macro_rules! dependency_starters {
    ($($method:ident => $dependency:literal),+ $(,)?) => {
        $(
            pub(crate) async fn $method(&mut self, scope: &str) -> io::Result<()> {
                let mut environment = suite_dependencies(scope).lock().await;
                let result = environment.$method().await;
                if result.is_err() {
                    environment.reset_dependency($dependency);
                } else {
                    self.refresh_from(&environment);
                }
                result
            }
        )+
    };
}

impl TestDependencies {
    fn running_postgres_clients(&self) -> io::Result<&PostgresClients> {
        self.postgres_clients.as_ref().ok_or_else(|| {
            io::Error::other("Postgres clients are unavailable; add 'Given Postgres is running'")
        })
    }

    pub(crate) fn postgres_client(&self, tls: bool) -> io::Result<sqlx::PgPool> {
        Ok(self.running_postgres_clients()?.client(tls))
    }

    /// A lock controller connects on its own, so a held lock takes no observation connection.
    pub(crate) async fn postgres_lock_connection(
        &self,
        tls: bool,
    ) -> io::Result<sqlx::PgConnection> {
        self.running_postgres_clients()?.lock_connection(tls).await
    }

    pub(crate) fn configure_process_lifecycle() {
        configure_process_lifecycle(ContainerMode::from_environment());
    }

    pub(crate) fn endpoints(&self) -> &DependencyEndpoints {
        &self.endpoints
    }

    pub(crate) fn tls_dir(&self) -> io::Result<&Path> {
        self.tls_dir.as_deref().ok_or_else(|| {
            io::Error::other("scenario TLS materials are unavailable; start a TLS dependency first")
        })
    }

    fn clock_source_observations_url(&self, name: &str) -> io::Result<url::Url> {
        let base = self.endpoints.get(MOCK_HTTP_ADDR)?;
        let mut url = url::Url::parse(base)
            .map_err(|error| io::Error::other(format!("invalid HTTP mock endpoint: {error}")))?;
        let mut segments = url
            .path_segments_mut()
            .map_err(|()| io::Error::other("HTTP mock endpoint cannot hold path segments"))?;
        segments
            .clear()
            .push("clock-source-observations")
            .push(name);
        drop(segments);
        Ok(url)
    }

    pub(crate) async fn reset_clock_source(&self, name: &str) -> io::Result<()> {
        let url = self.clock_source_observations_url(name)?;
        reqwest::Client::new()
            .delete(url)
            .send()
            .await
            .map_err(|error| io::Error::other(format!("clock source reset failed: {error}")))?
            .error_for_status()
            .map_err(|error| io::Error::other(format!("clock source reset failed: {error}")))?;
        Ok(())
    }

    pub(crate) async fn clock_source_observations(
        &self,
        name: &str,
    ) -> io::Result<serde_json::Value> {
        let url = self.clock_source_observations_url(name)?;
        reqwest::get(url)
            .await
            .map_err(|error| io::Error::other(format!("clock source query failed: {error}")))?
            .error_for_status()
            .map_err(|error| io::Error::other(format!("clock source query failed: {error}")))?
            .json()
            .await
            .map_err(|error| {
                io::Error::other(format!("clock source response was not valid JSON: {error}"))
            })
    }

    /// Whether the HTTP mock has answered `name`'s one polled payload. It answers the first poll of
    /// a name with the payload two seconds after the request, and every later poll with no
    /// content.
    pub(crate) async fn http_poll_answered(&self, name: &str) -> io::Result<bool> {
        let base = self.endpoints.get(MOCK_HTTP_ADDR)?;
        let mut url = url::Url::parse(base)
            .map_err(|error| io::Error::other(format!("invalid HTTP mock endpoint: {error}")))?;
        let mut segments = url
            .path_segments_mut()
            .map_err(|()| io::Error::other("HTTP mock endpoint cannot hold path segments"))?;
        segments.clear().push("http-observations").push(name);
        drop(segments);
        let observations: serde_json::Value = reqwest::get(url)
            .await
            .map_err(|error| io::Error::other(format!("HTTP poll query failed: {error}")))?
            .error_for_status()
            .map_err(|error| io::Error::other(format!("HTTP poll query failed: {error}")))?
            .json()
            .await
            .map_err(|error| {
                io::Error::other(format!("HTTP poll response was not valid JSON: {error}"))
            })?;
        match observations.get("answered") {
            Some(serde_json::Value::Bool(answered)) => Ok(*answered),
            _ => Err(io::Error::other(format!(
                "HTTP poll observations carry no answered flag: {observations}"
            ))),
        }
    }

    dependency_starters! {
        start_kafka => "kafka",
        start_kafka_token_server => "kafka-token-server",
        start_pulsar => "pulsar",
        start_pulsar_auth => "pulsar-auth",
        start_rabbitmq => "rabbitmq",
        start_redis => "redis",
        start_redis_with_small_bulk_limit => "redis-small-bulk-limit",
        start_redis_that_requires_a_password => "redis-required-password",
        start_mqtt => "mqtt",
        start_clickhouse => "clickhouse",
        start_postgres => "postgres",
        start_mysql => "mysql",
        start_mariadb => "mariadb",
        start_mongodb => "mongodb",
        start_mongodb_mutual_tls => "mongodb-mutual-tls",
        start_mongodb_replica_set => "mongodb-replica-set",
        start_nats => "nats",
        start_nats_auth => "nats-auth",
        start_nats_tls => "nats-tls",
        start_prometheus => "prometheus",
        start_prometheus_tls => "prometheus-tls",
        start_sqs => "sqs",
        start_aws_kms => "aws-kms",
        start_mock_server => "mock-server",
        start_iceberg => "iceberg",
        start_gcs => "gcs",
        start_cloud_kms => "cloud-kms",
        start_azurite => "azurite",
        start_quickwit => "quickwit",
        start_otel_collector => "otel-collector",
        start_jaeger => "jaeger",
        start_sentry => "sentry",
        start_vault => "vault",
    }

    /// Starts the suite's local Snowflake service, or gives the running one to another scenario.
    pub(crate) async fn start_snowflake(&mut self, scope: &str) -> io::Result<SnowflakeService> {
        let mut environment = suite_dependencies(scope).lock().await;
        let started = environment.start_snowflake().await;
        if started.is_err() {
            environment.reset_dependency("snowflake");
        } else {
            self.refresh_from(&environment);
        }
        started
    }

    /// Starts the suite's local BigQuery service on a runtime worker. Testcontainers removes a
    /// network or incomplete container via an inner `block_on` in `Drop`, which on the Cucumber
    /// runner thread swallows wake-ups owed to other scenarios and stalls the suite.
    pub(crate) async fn start_bigquery(&mut self, scope: &str) -> io::Result<()> {
        let suite = suite_dependencies(scope);
        let dependencies = observe_off_the_runner(async move {
            let mut environment = suite.lock().await;
            if let Err(error) = environment.start_bigquery().await {
                environment.reset_dependency("bigquery");
                return Err(error);
            }
            let mut dependencies = Self::default();
            dependencies.refresh_from(&environment);
            Ok(dependencies)
        })
        .await?;
        *self = dependencies;
        Ok(())
    }

    /// Share the suite's service and open a fault proxy for this scenario. Testcontainers can
    /// wait synchronously for Docker while dropping an incomplete startup. A runtime worker
    /// owns that wait so the Cucumber runner can keep polling the other scenarios.
    pub(crate) async fn elasticsearch_fixture(
        &mut self,
        scope: &str,
    ) -> io::Result<(ElasticsearchFixture, ElasticsearchFaultProxy)> {
        let suite = suite_dependencies(scope);
        let (dependencies, fixture, proxy) = observe_off_the_runner(async move {
            let mut environment = suite.lock().await;
            if let Err(error) = environment.start_elasticsearch().await {
                environment.reset_dependency("elasticsearch");
                return Err(error);
            }
            let fixture = environment.elasticsearch()?.clone();
            let proxy = environment
                .start_elasticsearch_fault_proxy(Vec::new())
                .await?;
            let mut dependencies = Self::default();
            dependencies.refresh_from(&environment);
            Ok((dependencies, fixture, proxy))
        })
        .await?;
        *self = dependencies;
        Ok((fixture, proxy))
    }

    /// Gives `user` a SCRAM-SHA-512 credential for `password` on the suite's Kafka broker.
    pub(crate) async fn create_kafka_scram_user(
        &self,
        user: &str,
        password: &str,
    ) -> io::Result<()> {
        let suite = SUITE_DEPENDENCIES.get().ok_or_else(|| {
            io::Error::other("Kafka test container is unavailable; add 'Given Kafka is running'")
        })?;
        suite
            .lock()
            .await
            .create_kafka_scram_user(user, password)
            .await
    }

    /// Admits `client` with `secret` to the token endpoint of the Kafka token server.
    pub(crate) async fn admit_kafka_token_client(
        &self,
        client: &str,
        secret: &str,
    ) -> io::Result<()> {
        let suite = SUITE_DEPENDENCIES.get().ok_or_else(|| {
            io::Error::other(
                "the Kafka token server is unavailable; add 'Given the Kafka token server is \
                 running'",
            )
        })?;
        suite
            .lock()
            .await
            .admit_kafka_token_client(client, secret)
            .await
    }

    pub(crate) async fn sentry_event(
        &self,
        environment: &str,
    ) -> io::Result<Option<serde_json::Value>> {
        let suite = SUITE_DEPENDENCIES.get().ok_or_else(|| {
            io::Error::other("Sentry test container is unavailable; add 'Given Sentry is running'")
        })?;
        suite.lock().await.sentry_event(environment).await
    }

    pub(crate) async fn quickwit_index_contains(
        &self,
        index: &str,
        needle: &str,
    ) -> io::Result<bool> {
        let base = self.endpoints.get(QUICKWIT_ADDR)?;
        let mut url = url::Url::parse(base)
            .map_err(|error| io::Error::other(format!("invalid Quickwit endpoint: {error}")))?;
        url.set_path(&format!("/api/v1/{index}/search"));
        url.query_pairs_mut()
            .append_pair("query", "*")
            .append_pair("max_hits", "100");
        let response = reqwest::get(url)
            .await
            .map_err(|error| io::Error::other(format!("Quickwit search failed: {error}")))?;
        if response.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(false);
        }
        let response = response
            .error_for_status()
            .map_err(|error| io::Error::other(format!("Quickwit search failed: {error}")))?;
        let body = response
            .text()
            .await
            .map_err(|error| io::Error::other(format!("Quickwit search body failed: {error}")))?;
        Ok(body.contains(needle))
    }

    /// The OpenTelemetry Collector's followed output, once this scenario started the Collector.
    pub(crate) fn otel_collector_output(&self) -> io::Result<&CollectorOutput> {
        self.otel_collector_output.as_ref().ok_or_else(|| {
            io::Error::other(
                "OpenTelemetry Collector is unavailable; add 'Given OpenTelemetry Collector is \
                 running'",
            )
        })
    }

    pub(crate) async fn bigquery_authority(&self) -> io::Result<Vec<u8>> {
        let suite = SUITE_DEPENDENCIES.get().ok_or_else(|| {
            io::Error::other(
                "BigQuery test container is unavailable; add 'Given BigQuery is running'",
            )
        })?;
        Ok(suite.lock().await.bigquery()?.authority().to_vec())
    }

    pub(crate) async fn bigquery_rest(
        &self,
    ) -> io::Result<nervix_test_environment::bigquery::RestClient> {
        let suite = SUITE_DEPENDENCIES.get().ok_or_else(|| {
            io::Error::other(
                "BigQuery test container is unavailable; add 'Given BigQuery is running'",
            )
        })?;
        suite.lock().await.bigquery()?.rest()
    }

    /// Starts one scenario's stand-ins for Google's services in front of the suite's BigQuery
    /// service, on a runtime worker for the reason [`Self::start_bigquery`] gives.
    pub(crate) async fn start_google_front(
        &self,
        scope: &str,
        machines: &'static [&'static str],
    ) -> io::Result<nervix_test_environment::bigquery::google_front::GoogleFront> {
        let suite = SUITE_DEPENDENCIES.get().ok_or_else(|| {
            io::Error::other(
                "BigQuery test container is unavailable; add 'Given BigQuery is running'",
            )
        })?;
        let scope = scope.to_owned();
        observe_off_the_runner(async move {
            // The front has a container of its own, so its start must not hold up the scenarios
            // that wait for the suite's environment.
            let started = suite
                .lock()
                .await
                .bigquery()?
                .google_front(scope, machines)?;
            started.await
        })
        .await
    }

    pub(crate) async fn bigquery_prepare_default_stream(
        &self,
        dataset: &str,
        table: &str,
    ) -> io::Result<nervix_test_environment::bigquery::PreparedDefaultStream> {
        let suite = SUITE_DEPENDENCIES.get().ok_or_else(|| {
            io::Error::other(
                "BigQuery test container is unavailable; add 'Given BigQuery is running'",
            )
        })?;
        suite
            .lock()
            .await
            .bigquery()?
            .prepare_default_stream(dataset, table)
            .await
    }

    pub(crate) async fn shutdown_suite() -> Result<(), TeardownFailures> {
        let Some(suite) = SUITE_DEPENDENCIES.get() else {
            return Ok(());
        };
        suite.lock().await.shutdown().await
    }

    pub(crate) async fn container_exists(id: &str) -> io::Result<bool> {
        DependencyEnvironment::container_exists(id).await
    }

    pub(crate) async fn force_remove_container(id: &str) -> io::Result<()> {
        DependencyEnvironment::force_remove_container(id).await
    }

    fn refresh_from(&mut self, environment: &DependencyEnvironment) {
        self.endpoints = environment.endpoints().clone();
        self.tls_dir = environment.tls_dir().ok().map(Path::to_path_buf);
        self.otel_collector_output = environment.otel_collector_output();
        self.postgres_clients = environment.postgres_clients();
    }
}

fn suite_dependencies(scope: &str) -> &'static Mutex<DependencyEnvironment> {
    SUITE_DEPENDENCIES
        .get_or_init(|| Mutex::new(DependencyEnvironment::from_environment(scope.to_string())))
}
