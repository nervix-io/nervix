//! A scenario-owned Kafka broker that stops and starts again where it was.
//!
//! Outside the layer order: a test harness.
//! - **Owns.** How a container runs its broker, and one ephemeral broker: its address and data, which
//!   outlast each run of the broker process, ending and starting that process, the topics an operator
//!   provisions on it, the producers it reports for a partition, and explicit teardown.
//! - **Depends on.** The test environment's Kafka container and cleanup, and Kafka's own tools in it.
//! - **Must not know.** Nervix graphs, plans or producers.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the isolated broker fixture")
)]

use super::*;

/// A few scenarios run on a broker of their own, so it takes far less memory than the shared one.
const HEAP: &str = "-Xms256m -Xmx512m";

/// Keeps the container, so its published ports and its data, across the broker's runs. A restarted
/// container would publish other ports, while a client declares one address.
const RUN_SCRIPT: &str = r#"trap 'exit 0' TERM
while true; do
    while [ -e /tmp/nervix-broker-held ]; do sleep 0.1; done
    /etc/kafka/docker/run &
    echo "$!" > /tmp/nervix-broker.pid
    wait "$!" || true
    rm /tmp/nervix-broker.pid
done
"#;
/// Ends the running broker as an operator does, and returns once it ended.
const STOP_SCRIPT: &str = r#"
set -eu
touch /tmp/nervix-broker-held
kill -TERM "$(cat /tmp/nervix-broker.pid)"
while [ -e /tmp/nervix-broker.pid ]; do sleep 0.1; done
"#;
const START_SCRIPT: &str = "rm /tmp/nervix-broker-held";

/// The broker's listener inside its container, which Kafka's tools there use.
const CONTAINER_LISTENER: &str = "localhost:9093";

/// How often a broker that starts again is asked whether it answers.
const READINESS_INTERVAL: Duration = Duration::from_millis(200);

/// How a Kafka container runs its broker.
#[derive(Clone, Copy, Debug)]
pub(super) enum KafkaRun {
    /// The container is its broker.
    Once,
    /// The container outlasts its broker and starts it again unless the broker is held.
    Restartable,
}

impl KafkaRun {
    /// What the container's start script does once it has exported the broker's addresses.
    pub(super) fn launch(self) -> &'static str {
        match self {
            Self::Once => "exec /etc/kafka/docker/run\n",
            Self::Restartable => RUN_SCRIPT,
        }
    }

    /// Lets the broker resolve the name it advertises to its own container. The suite's broker joins
    /// `network`, where its companions resolve that name too.
    ///
    /// A broker a scenario owns has no companions and joins no network. Testcontainers removes a
    /// network as its container is dropped, in a `block_on` of its own, and a scenario drops its
    /// broker on the thread that polls every scenario: that `block_on` takes the wake-ups the thread's
    /// own one is owed, and a suite that is owed no others never goes on.
    pub(super) fn resolve_itself(
        self,
        request: ContainerRequest<KafkaImage>,
        name: &str,
        network: &str,
    ) -> ContainerRequest<KafkaImage> {
        match self {
            Self::Once => request.with_network(network),
            Self::Restartable => request.with_hostname(name),
        }
    }

    /// The broker's heap as its image reads it, where it is not the image's own.
    pub(super) fn heap(self) -> Option<(&'static str, &'static str)> {
        match self {
            Self::Once => None,
            Self::Restartable => Some(("KAFKA_HEAP_OPTS", HEAP)),
        }
    }
}

/// A producer that gave its records the id the broker had given it, as an idempotent producer does.
/// Another producer gets another id, also when the same client opens it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IdentifiedProducer {
    pub id: u64,
}

#[derive(Debug)]
pub struct RestartableKafka {
    environment: DependencyEnvironment,
}

impl RestartableKafka {
    pub async fn start(scope: impl Into<String>) -> io::Result<Self> {
        Self::start_with_topic_creation(scope, true).await
    }

    /// Starts an isolated broker that refuses implicit topic creation.
    pub async fn start_without_topic_creation(scope: impl Into<String>) -> io::Result<Self> {
        Self::start_with_topic_creation(scope, false).await
    }

    async fn start_with_topic_creation(
        scope: impl Into<String>,
        auto_create_topics: bool,
    ) -> io::Result<Self> {
        let mut environment = DependencyEnvironment::new(scope, ContainerMode::Ephemeral);
        environment
            .start_kafka_running(KafkaRun::Restartable, auto_create_topics)
            .await?;
        Ok(Self { environment })
    }

    /// The broker's address, which stays the same when it starts again.
    pub fn address(&self) -> io::Result<&str> {
        self.environment.endpoints().get(KAFKA_ADDR)
    }

    /// Provisions `topic` with one partition, as an operator does.
    pub async fn create_topic(&self, topic: &str) -> io::Result<()> {
        self.tool(
            "kafka-topics.sh",
            &["--create", "--topic", topic, "--partitions", "1"],
        )
        .await?;
        Ok(())
    }

    /// Reads the broker's topic list without requesting metadata for a missing topic.
    pub async fn topic_exists(&self, topic: &str) -> io::Result<bool> {
        let topics = self.tool("kafka-topics.sh", &["--list"]).await?;
        Ok(topics.lines().any(|listed| listed == topic))
    }

    /// The producers the broker knows by the id it gave them on the one partition of `topic`.
    pub async fn identified_producers(&self, topic: &str) -> io::Result<Vec<IdentifiedProducer>> {
        let table = self
            .tool(
                "kafka-transactions.sh",
                &["describe-producers", "--topic", topic, "--partition", "0"],
            )
            .await?;
        producer_table(&table)
    }

    /// Ends the broker, which closes every connection it has.
    pub async fn stop(&self) -> io::Result<()> {
        self.run("isolated Kafka stop", STOP_SCRIPT.to_string())
            .await?;
        Ok(())
    }

    /// Starts the broker on the data it had, and returns once it answers.
    pub async fn start_again(&self) -> io::Result<()> {
        self.run("isolated Kafka start", START_SCRIPT.to_string())
            .await?;
        let deadline = nervix_primitives::time::Instant::now()
            .checked_add(STARTUP_TIMEOUT)
            .assured("the startup budget fits the monotonic clock");
        loop {
            nervix_primitives::task::consume_budget().await;
            let Err(unanswered) = self.tool("kafka-broker-api-versions.sh", &[]).await else {
                return Ok(());
            };
            if nervix_primitives::time::Instant::now() >= deadline {
                return Err(io::Error::other(format!(
                    "isolated Kafka did not answer within {STARTUP_TIMEOUT:?} after it started \
                     again: {unanswered}"
                )));
            }
            nervix_primitives::time::sleep(READINESS_INTERVAL).await;
        }
    }

    pub async fn shutdown(&mut self) -> Result<(), TeardownFailures> {
        self.environment.shutdown().await
    }

    fn container(&self) -> &ContainerAsync<KafkaImage> {
        let [RunningContainer::Kafka(container)] = self.environment.containers.as_slice() else {
            unreachable!("this private environment starts exactly one Kafka container");
        };
        container
    }

    /// Runs one of Kafka's tools against the broker and hands over what it printed.
    async fn tool(&self, tool: &'static str, arguments: &[&str]) -> io::Result<String> {
        let mut command = vec![
            format!("/opt/kafka/bin/{tool}"),
            "--bootstrap-server".to_string(),
            CONTAINER_LISTENER.to_string(),
        ];
        for argument in arguments {
            command.push((*argument).to_string());
        }
        self.execute(tool, command).await
    }

    async fn run(&self, operation: &'static str, script: String) -> io::Result<String> {
        self.execute(operation, vec!["sh".to_string(), "-c".to_string(), script])
            .await
    }

    async fn execute(&self, operation: &'static str, command: Vec<String>) -> io::Result<String> {
        let mut executed = self
            .container()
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
}

/// The producers of the table `kafka-transactions.sh describe-producers` prints: a heading, then a
/// line for each producer, whose first column is the producer's id.
fn producer_table(table: &str) -> io::Result<Vec<IdentifiedProducer>> {
    let mut lines = table.lines();
    let heading = lines.next().unwrap_or_default();
    if !heading.starts_with("ProducerId") {
        return Err(io::Error::other(format!(
            "the producers' table has no heading: {table:?}"
        )));
    }
    let mut producers = Vec::new();
    for line in lines {
        let id = line.split('\t').next().unwrap_or_default().trim();
        let id = id.parse().map_err(|error| {
            io::Error::other(format!("producer line {line:?} names no id: {error}"))
        })?;
        producers.push(IdentifiedProducer { id });
    }
    Ok(producers)
}

#[cfg(test)]
mod tests {
    use super::{IdentifiedProducer, producer_table};

    const HEADING: [&str; 7] = [
        "ProducerId",
        "ProducerEpoch",
        "LatestCoordinatorEpoch",
        "LastSequence",
        "LastTimestamp",
        "CurrentTransactionStartOffset",
        "",
    ];

    /// What the tool prints: its heading, then a line for each producer. It pads a producer's cells
    /// and ends each line with a tab.
    fn printed(producers: &[[&str; 7]]) -> String {
        let mut table = HEADING.join("\t");
        table.push('\n');
        for producer in producers {
            table.push_str(&producer.join("\t"));
            table.push('\n');
        }
        table
    }

    #[test]
    fn a_table_without_lines_reports_no_producer() {
        assert_eq!(
            producer_table(&printed(&[])).expect("a heading alone is a table"),
            Vec::new()
        );
    }

    #[test]
    fn every_line_reports_the_producer_its_first_column_names() {
        let table = printed(&[
            [
                "0         ",
                "0  ",
                "-1  ",
                "0  ",
                "1796094864628",
                "None ",
                "",
            ],
            [
                "1000      ",
                "3  ",
                "-1  ",
                "7  ",
                "1796094878896",
                "None ",
                "",
            ],
        ]);

        assert_eq!(
            producer_table(&table).expect("the tool's own output is a table"),
            vec![
                IdentifiedProducer { id: 0 },
                IdentifiedProducer { id: 1000 }
            ]
        );
    }

    #[test]
    fn output_that_is_no_table_is_refused() {
        for output in [
            String::new(),
            "Error: The topic does not exist".to_string(),
            printed(&[["none", "0", "-1", "0", "1796094864628", "None", ""]]),
        ] {
            assert!(
                producer_table(&output).is_err(),
                "{output:?} reports producers"
            );
        }
    }
}
