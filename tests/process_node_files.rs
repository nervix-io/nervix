//! Public evidence that a storage fault in a node-owned file ends a real server process.
//!
//! Layer: test harness.
//! - **Owns.** Arming one injected storage fault in a real process, the resource steps that reach
//!   it, and the controls that show ordinary refusals on healthy storage.
//! - **Depends on.** The process cluster fixture, the native client and the shaped upload sender.
//! - **Must not know.** How the node classifies a fault or how its watchdog ends the process.

use std::{num::NonZeroU64, path::Path, time::Duration};

use cucumber::{gherkin::Step, given, then, when};
use meticulous::OptionExt as _;
use nervix_client_core::Client;
use nervix_primitives::time::{Instant, sleep, timeout};

use crate::{
    ScenarioWorld,
    common::{
        cluster::{client_connect_options, client_domain, run_command_via_client},
        raw_session::{TestUpload, TestUploadPart, send_upload},
        server_process::ServerProcessOption,
        server_process_cluster::ServerProcessCluster,
    },
};

/// How long a step that observes one node's resource copy waits for it.
const COPY_TIMEOUT: Duration = Duration::from_secs(60);
/// How long a step that sends a request to a node it expects to fail waits for the answer.
const DOOMED_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

fn cluster(world: &ScenarioWorld) -> &ServerProcessCluster {
    world
        .server_process_cluster
        .as_ref()
        .expect("the scenario started a real-process cluster")
}

#[given(expr = "a {int} node process cluster limits resource archives to {word}")]
async fn start_with_archive_limit(world: &mut ScenarioWorld, nodes: usize, limit: String) {
    crate::initialize_scenario_identity(world);
    let started =
        ServerProcessCluster::start_sized(nodes, &[ServerProcessOption::FatalShutdownTriggers])
            .await;
    world.server_process_cluster =
        Some(started.expect("the real-process cluster starts and converges"));
    // The quota is a committed cluster parameter, so every member enforces the same value.
    cluster(world)
        .run_commands(
            &world.domain,
            &format!("ALTER CLUSTER SET RESOURCE_MAX_ARCHIVE_BYTES = {limit};"),
        )
        .await
        .expect("the cluster commits its archive quota");
}

#[given(expr = "the {word} process node is saved as placeholder {string}")]
async fn save_role(world: &mut ScenarioWorld, role: String, placeholder: String) {
    let cluster = cluster(world);
    let leader = cluster
        .leader_id()
        .await
        .expect("the process cluster has a leader");
    let node = match role.as_str() {
        "leader" => leader,
        "follower" => cluster
            .node_ids()
            .into_iter()
            .find(|node| *node != leader)
            .expect("the process cluster has a follower"),
        _ => panic!("unknown process node role {role:?}"),
    };
    world.placeholders.insert(placeholder, node);
}

#[given(expr = "the process cluster has created resource {string}")]
async fn create_resource(world: &mut ScenarioWorld, resource: String) {
    let domain = cluster(world)
        .run_commands(
            &world.domain,
            &format!("CREATE UNPACED DOMAIN {};", world.domain),
        )
        .await;
    if let Err(error) = domain {
        assert!(
            error.to_string().contains("already exists"),
            "the process cluster creates the scenario's domain: {error}"
        );
    }
    cluster(world)
        .run_commands(&world.domain, &format!("CREATE RESOURCE {resource};"))
        .await
        .unwrap_or_else(|error| panic!("the process cluster creates {resource:?}: {error}"));
}

#[given(expr = "the process cluster holds resource {string} with file {string}")]
#[when(expr = "the process cluster holds resource {string} with file {string}")]
async fn hold_resource(world: &mut ScenarioWorld, resource: String, file: String) {
    install_resource_file(world, &resource, &file, b"node-owned file fault fixture\n").await;
}

#[given(expr = "the process cluster holds resource {string} with file {string} containing")]
async fn hold_resource_with_content(
    world: &mut ScenarioWorld,
    resource: String,
    file: String,
    #[step] step: &Step,
) {
    let content = crate::docstring(step);
    install_resource_file(world, &resource, &file, content.as_bytes()).await;
}

async fn install_resource_file(
    world: &mut ScenarioWorld,
    resource: &str,
    file: &str,
    bytes: &[u8],
) {
    create_resource_if_missing(world, resource).await;
    let directory = tempfile::tempdir().expect("the scenario creates its upload directory");
    std::fs::write(directory.path().join(file), bytes)
        .expect("the scenario writes its upload file");
    let outcome = upload(world, resource, directory.path())
        .await
        .unwrap_or_else(|error| panic!("the upload of {resource:?} was not answered: {error}"));
    assert!(
        outcome.succeeded(),
        "the process cluster installs {resource:?}: {}",
        outcome.message
    );
}

async fn create_resource_if_missing(world: &mut ScenarioWorld, resource: &str) {
    let described = cluster(world)
        .run_commands(&world.domain, &format!("DESCRIBE RESOURCE {resource};"))
        .await;
    if described.is_err() {
        create_resource(world, resource.to_string()).await;
    }
}

/// Uploads `directory` through the native client connected to the node that leads now.
async fn upload(
    world: &ScenarioWorld,
    resource: &str,
    directory: &Path,
) -> Result<nervix_client_core::CommandOutcome, String> {
    let uri = cluster(world)
        .leader_grpc_uri()
        .await
        .map_err(|error| error.to_string())?;
    upload_to(&uri, &world.domain, resource, directory).await
}

async fn upload_to(
    uri: &str,
    domain: &str,
    resource: &str,
    directory: &Path,
) -> Result<nervix_client_core::CommandOutcome, String> {
    let options = client_connect_options(uri).map_err(|error| error.to_string())?;
    let client = Client::connect_with_options(uri, client_domain(domain), options)
        .await
        .map_err(|error| format!("{error:?}"))?;
    client
        .upload_resource_from_directory(resource, directory, |_| {})
        .await
        .map_err(|error| format!("{error:?}"))
}

/// Sends `request` toward a node expected to stop, without waiting for its answer: the exit the
/// scenario observes next starts its clock now, and the answer may never come.
fn send_without_waiting(
    label: String,
    request: impl Future<Output = Result<String, String>> + Send + 'static,
) {
    drop(nervix_primitives::task::spawn(async move {
        let answer = timeout(DOOMED_REQUEST_TIMEOUT, request).await;
        crate::append_cucumber_log_line(&format!("{label} ended with {answer:?}"));
    }));
}

#[when(
    expr = "resource {string} is uploaded to the process cluster with file {string} whatever the \
            answer"
)]
async fn upload_to_failing_node(world: &mut ScenarioWorld, resource: String, file: String) {
    let directory = tempfile::tempdir().expect("the scenario creates its upload directory");
    std::fs::write(
        directory.path().join(&file),
        b"node-owned file fault fixture\n",
    )
    .expect("the scenario writes its upload file");
    let uri = cluster(world)
        .leader_grpc_uri()
        .await
        .expect("the process cluster has a leader");
    let domain = world.domain.clone();
    send_without_waiting(format!("the upload of {resource:?}"), async move {
        let outcome = upload_to(&uri, &domain, &resource, directory.path()).await?;
        Ok(outcome.message)
    });
}

#[when(expr = r"the next {string} {string} of process node {string} fails with an I\/O error")]
fn arm_fault(world: &mut ScenarioWorld, file: String, operation: String, node: String) {
    let node = crate::expand_placeholders(world, &node);
    world.fatal_service_triggered_at = Some(Instant::now());
    cluster(world)
        .fail_next_node_file(&node, &file, &operation)
        .expect("the fixture arms the node's injected storage fault");
}

#[when(expr = "resource {string} is described on process node {string} whatever the answer")]
fn describe_on_failing_node(world: &mut ScenarioWorld, resource: String, node: String) {
    let node = crate::expand_placeholders(world, &node);
    let uri = cluster(world)
        .grpc_uri(&node)
        .expect("the process cluster has the member");
    let domain = world.domain.clone();
    send_without_waiting(format!("describing {resource:?} on {node}"), async move {
        run_command_via_client(&uri, &domain, &format!("DESCRIBE RESOURCE {resource};"))
            .await
            .map_err(|error| error.to_string())
    });
}

#[when("this Plexus command is sent to the process cluster whatever the answer")]
async fn send_command_to_failing_cluster(world: &mut ScenarioWorld, #[step] step: &Step) {
    let command = crate::expand_placeholders(world, crate::docstring(step));
    let uri = cluster(world)
        .leader_grpc_uri()
        .await
        .expect("the process cluster has a leader");
    let domain = world.domain.clone();
    send_without_waiting(format!("the cluster command {command:?}"), async move {
        run_command_via_client(&uri, &domain, &command)
            .await
            .map_err(|error| error.to_string())
    });
}

#[when("this Plexus command is executed on the process cluster")]
async fn execute_cluster_command(world: &mut ScenarioWorld, #[step] step: &Step) {
    let command = crate::expand_placeholders(world, crate::docstring(step));
    let outcome = cluster(world).run_commands(&world.domain, &command).await;
    record_command_outcome(world, outcome);
}

#[when(expr = "this Plexus command is executed on process node {string}")]
async fn execute_member_command(world: &mut ScenarioWorld, node: String, #[step] step: &Step) {
    let node = crate::expand_placeholders(world, &node);
    let command = crate::expand_placeholders(world, crate::docstring(step));
    let outcome = cluster(world)
        .run_commands_on(&node, &world.domain, &command)
        .await;
    record_command_outcome(world, outcome);
}

fn record_command_outcome(world: &mut ScenarioWorld, outcome: std::io::Result<String>) {
    match outcome {
        Ok(output) => {
            world.last_command_output = Some(output);
            world.last_command_error = None;
        }
        Err(error) => {
            world.last_command_output = None;
            world.last_command_error = Some(error.to_string());
        }
    }
}

#[given(expr = "process node {string} lists file {string} of resource {string}")]
#[then(expr = "process node {string} lists file {string} of resource {string}")]
async fn lists_file(world: &mut ScenarioWorld, node: String, file: String, resource: String) {
    let node = crate::expand_placeholders(world, &node);
    let expected = format!("path={file} ");
    let deadline = Instant::now() + COPY_TIMEOUT;
    loop {
        let answer = cluster(world)
            .run_commands_on(
                &node,
                &world.domain,
                &format!("DESCRIBE RESOURCE {resource};"),
            )
            .await;
        let last = match answer {
            Ok(output) if output.contains(&expected) => return,
            Ok(output) => output,
            Err(error) => error.to_string(),
        };
        assert!(
            Instant::now() < deadline,
            "{node} did not list {file:?} of {resource:?} within {COPY_TIMEOUT:?}: {last}"
        );
        sleep(Duration::from_millis(250)).await;
    }
}

#[when(expr = "a malformed archive upload of resource {string} is sent to the process cluster")]
async fn send_malformed_upload(world: &mut ScenarioWorld, resource: String) {
    let uri = cluster(world)
        .leader_grpc_uri()
        .await
        .expect("the process cluster has a leader");
    // The declared byte count is correct; the archive itself has a truncated first tar block.
    let upload = TestUpload {
        domain: &world.domain,
        resource: &resource,
        identity: "malformed-archive",
        parts: vec![
            TestUploadPart::Start {
                declared_bytes: NonZeroU64::MIN,
            },
            TestUploadPart::Chunk(vec![0]),
        ],
    };
    let reply = send_upload(&uri, &upload)
        .await
        .expect("the leader answers the malformed upload");
    world.last_command_error = match reply.disposition {
        nervix_client_wire::UploadDisposition::Failed { .. } => Some(reply.message),
        _ => None,
    };
}

#[when(expr = "resource {string} is uploaded to the process cluster with {int} KiB of content")]
async fn upload_oversized(world: &mut ScenarioWorld, resource: String, kibibytes: usize) {
    let bytes = kibibytes
        .checked_mul(1024)
        .assured("a test fixture's size fits the address space");
    let directory = tempfile::tempdir().expect("the scenario creates its upload directory");
    let content = vec![b'x'; bytes];
    std::fs::write(directory.path().join("large.bin"), content)
        .expect("the scenario writes its oversized upload file");
    let outcome = upload(world, &resource, directory.path()).await;
    world.last_command_error = match outcome {
        Ok(outcome) if outcome.succeeded() => None,
        Ok(outcome) => Some(outcome.message),
        Err(error) => Some(error),
    };
}

#[then("the process cluster refuses the upload")]
fn refuses_upload(world: &mut ScenarioWorld) {
    assert!(
        world.last_command_error.is_some(),
        "the process cluster accepted an upload it should refuse"
    );
}

#[then(expr = "the process cluster refuses the upload with {string}")]
fn refuses_upload_with(world: &mut ScenarioWorld, fragment: String) {
    let refusal = world
        .last_command_error
        .as_deref()
        .expect("the process cluster refused the upload");
    assert!(
        refusal.contains(&fragment),
        "the refusal does not mention {fragment:?}: {refusal}"
    );
}

#[when(expr = "the installed copy of resource {string} is removed from process node {string}")]
fn remove_installed_copy(world: &mut ScenarioWorld, resource: String, node: String) {
    let node = crate::expand_placeholders(world, &node);
    let root = cluster(world)
        .resource_store_root(&node)
        .expect("the process cluster has the member");
    let versions = root.join(&world.domain).join(&resource);
    std::fs::remove_dir_all(&versions)
        .unwrap_or_else(|error| panic!("the scenario removes {}: {error}", versions.display()));
}

#[then(expr = "process node {string} reports resource {string} as not installed")]
async fn reports_not_installed(world: &mut ScenarioWorld, node: String, resource: String) {
    let node = crate::expand_placeholders(world, &node);
    let output = cluster(world)
        .run_commands_on(
            &node,
            &world.domain,
            &format!("DESCRIBE RESOURCE {resource};"),
        )
        .await
        .expect("a node on healthy storage answers the description");
    assert!(
        output.contains("resource version is not installed on this node"),
        "{node} did not report the absent copy as an ordinary absence: {output}"
    );
}

#[then("every process node is running")]
fn every_node_running(world: &mut ScenarioWorld) {
    let cluster = world
        .server_process_cluster
        .as_mut()
        .expect("the scenario started a real-process cluster");
    for node in cluster.node_ids() {
        assert!(
            cluster
                .is_running(&node)
                .expect("the harness observes the member"),
            "{node} stopped although its storage is healthy\n{}",
            cluster.log(&node).unwrap_or_default()
        );
    }
}
