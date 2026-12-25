//! Outside the layer order: the suite's Kafka broker.
//!
//! - **Owns.** The broker's image, which the shared broker and a scenario's restartable one both
//!   run, its listeners (plaintext, TLS, PLAIN without TLS, and SCRAM-SHA-512 and OAUTHBEARER over
//!   TLS) and the start script that advertises them, the key set its OAUTHBEARER listener verifies
//!   tokens with, starting the shared broker with its endpoints, and the SCRAM credentials a
//!   scenario gives its users.
//! - **Depends on.** The environment's container lifecycle and TLS material, the token server's key
//!   set and audience, how a run keeps or restarts its broker, Kafka's own tools in its container,
//!   and Testcontainers.
//! - **Must not know.** Nervix, its Kafka client declarations, or the topics and records of a
//!   scenario.

use std::{borrow::Cow, collections::BTreeMap, io};

use testcontainers::{
    Image, ImageExt, TestcontainersError,
    core::{ContainerPort, ContainerState, ExecCommand, ImageSelection, WaitFor},
};

use crate::{
    DependencyEnvironment, KAFKA_ADDR, KAFKA_DOCKER_ADDR, KAFKA_DOCKER_NETWORK,
    KAFKA_KEYSTORE_PASSWORD, KAFKA_OAUTH_ADDR, KAFKA_SASL_ADDR, KAFKA_SCRAM_ADDR, KAFKA_TLS_ADDR,
    RunningContainer, STARTUP_TIMEOUT, execute_in, kafka_token_server, restartable_kafka::KafkaRun,
    testcontainers_error,
};

const KAFKA_PLAINTEXT_PORT: ContainerPort = ContainerPort::Tcp(9092);
const KAFKA_TLS_PORT: ContainerPort = ContainerPort::Tcp(9094);
const KAFKA_SASL_PORT: ContainerPort = ContainerPort::Tcp(9096);
const KAFKA_SCRAM_PORT: ContainerPort = ContainerPort::Tcp(9097);
const KAFKA_OAUTH_PORT: ContainerPort = ContainerPort::Tcp(9098);
const KAFKA_START_SCRIPT: &str = "/opt/kafka/nervix_testcontainers_start.sh";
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
pub(super) const KAFKA_CONTAINER_LISTENER: &str = "localhost:9093";
/// The fewest SCRAM-SHA-512 iterations Kafka accepts for a credential: a scenario's password
/// protects nothing, so a sign-in derives its key in as few rounds as the broker allows.
const KAFKA_SCRAM_ITERATIONS: u32 = 4096;

impl DependencyEnvironment {
    pub async fn start_kafka(&mut self) -> io::Result<()> {
        self.start_kafka_running(KafkaRun::Once, true).await
    }

    pub(super) async fn start_kafka_running(
        &mut self,
        run: KafkaRun,
        auto_create: bool,
    ) -> io::Result<()> {
        if !self.mark_starting("kafka").await? {
            return Ok(());
        }
        let tls = self.ensure_tls()?.clone();
        let network = self.network_name("kafka-stack");
        let container_name = self.container_name("kafka");
        let container = self
            .start_container("kafka", KAFKA_PLAINTEXT_PORT, "Kafka", || {
                let request = KafkaImage::new(container_name.clone(), run, auto_create)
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
}

#[derive(Clone, Debug)]
pub(super) struct KafkaImage {
    env: BTreeMap<String, String>,
    docker_host: String,
    run: KafkaRun,
}

impl KafkaImage {
    fn new(docker_host: String, run: KafkaRun, auto_create_topics: bool) -> Self {
        let auto_create_topics = if auto_create_topics { "true" } else { "false" };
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
            ("KAFKA_AUTO_CREATE_TOPICS_ENABLE", auto_create_topics),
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

    fn image_selection(&self) -> ImageSelection {
        ImageSelection::Tag("3.9.1".to_owned())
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
    use super::{
        KAFKA_OAUTH_JWKS_PATH, KAFKA_OAUTH_JWKS_URL, KafkaHostPorts, KafkaImage, KafkaRun,
    };
    use crate::{ContainerMode, DependencyEnvironment};

    #[test]
    fn kafka_advertises_separate_host_and_docker_listeners() {
        let image = KafkaImage::new("nervix-kafka-run".to_string(), KafkaRun::Once, true);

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
}
