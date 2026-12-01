//! A scenario-owned Pulsar broker that stops and starts again where it was.
//!
//! Outside the layer order: a test harness.
//! - **Owns.** One ephemeral standalone broker, its endpoints and data, which outlast each run of
//!   the broker process, ending and starting that process, and explicit teardown.
//! - **Depends on.** The test environment's container provisioning, readiness probe and cleanup.
//! - **Must not know.** Nervix graphs, plans or producers.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the isolated broker fixture")
)]

use super::*;

/// A few scenarios run on a broker of their own, so it takes far less memory than the shared one.
const MEMORY: &str = "-Xms512m -Xmx1g -XX:MaxDirectMemorySize=1g";
const NAMESPACE_PATH: &str = "/admin/v2/namespaces/public/default";
const ADMIN_PORT: u16 = 8080;

/// Keeps the container, so its published ports and its data, across the broker's runs. A restarted
/// container would publish other ports, while a client declares one address.
const RUN_SCRIPT: &str = r#"#!/bin/sh
set -eu
trap 'exit 0' TERM
while true; do
    while [ -e /tmp/nervix-broker-held ]; do sleep 0.1; done
    /pulsar/bin/pulsar standalone --no-functions-worker --no-stream-storage &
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

#[derive(Debug)]
pub struct RestartablePulsar {
    environment: DependencyEnvironment,
}

impl RestartablePulsar {
    pub async fn start(scope: impl Into<String>) -> io::Result<Self> {
        let mut environment = DependencyEnvironment::new(scope, ContainerMode::Ephemeral);
        let readiness_client = HttpReadiness::client()?;
        let container = environment
            .start_container_with_readiness(
                "restartable-pulsar",
                ContainerReadiness::Http {
                    port: ADMIN_PORT.tcp(),
                    path: NAMESPACE_PATH,
                    bearer_token: None,
                },
                "isolated Pulsar public/default namespace",
                || {
                    GenericImage::new("apachepulsar/pulsar", "4.1.0")
                        .with_exposed_port(6650.tcp())
                        .with_exposed_port(ADMIN_PORT.tcp())
                        .with_wait_for(WaitFor::http(
                            HttpWaitStrategy::new(NAMESPACE_PATH)
                                .with_port(ADMIN_PORT.tcp())
                                .with_client(readiness_client.clone())
                                .with_expected_status_code(200_u16),
                        ))
                        .with_env_var("PULSAR_MEM", MEMORY)
                        .with_copy_to(
                            CopyTargetOptions::new("/pulsar/bin/nervix-run.sh").with_mode(0o755),
                            RUN_SCRIPT.as_bytes().to_vec(),
                        )
                        .with_cmd(["sh", "/pulsar/bin/nervix-run.sh"])
                        .with_startup_timeout(STARTUP_TIMEOUT)
                },
            )
            .await?;
        let port = mapped_port(&container, 6650, "isolated Pulsar").await?;
        let admin_port = mapped_port(&container, ADMIN_PORT, "isolated Pulsar admin").await?;
        environment
            .endpoints
            .insert(PULSAR_ADDR, format!("pulsar://127.0.0.1:{port}"));
        environment
            .endpoints
            .insert(PULSAR_ADMIN_ADDR, format!("http://127.0.0.1:{admin_port}"));
        environment
            .containers
            .push(RunningContainer::Generic(container));
        Ok(Self { environment })
    }

    /// The broker's addresses, which stay the same when it starts again.
    pub fn endpoints(&self) -> &DependencyEndpoints {
        self.environment.endpoints()
    }

    /// Ends the broker, which closes every producer and connection it has.
    pub async fn stop(&self) -> io::Result<()> {
        self.run("isolated Pulsar stop", STOP_SCRIPT).await
    }

    /// Starts the broker on the data it had, and returns once it serves its default namespace.
    pub async fn start_again(&self) -> io::Result<()> {
        self.run("isolated Pulsar start", START_SCRIPT).await?;
        let admin_port = mapped_port(
            self.container(),
            ADMIN_PORT,
            "isolated Pulsar that started again",
        )
        .await?;
        HttpReadiness::new(admin_port, NAMESPACE_PATH, None)
            .wait(STARTUP_TIMEOUT)
            .await
    }

    pub async fn shutdown(&mut self) -> Result<(), TeardownFailures> {
        self.environment.shutdown().await
    }

    fn container(&self) -> &ContainerAsync<GenericImage> {
        let [RunningContainer::Generic(container)] = self.environment.containers.as_slice() else {
            unreachable!("this private environment starts exactly one Pulsar container");
        };
        container
    }

    async fn run(&self, operation: &'static str, script: &str) -> io::Result<()> {
        let mut command = self
            .container()
            .exec(
                ExecCommand::new(["sh", "-c", script]).with_cmd_ready_condition(CmdWaitFor::exit()),
            )
            .await
            .map_err(testcontainers_error(operation))?;
        let exit_code = command
            .exit_code()
            .await
            .map_err(testcontainers_error(operation))?;
        if exit_code != Some(0) {
            let output = command
                .stderr_to_vec()
                .await
                .map_err(testcontainers_error(operation))?;
            return Err(io::Error::other(format!(
                "{operation} exited with {exit_code:?}: {}",
                String::from_utf8_lossy(&output)
            )));
        }
        Ok(())
    }
}
