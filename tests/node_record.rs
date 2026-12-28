//! Public observations of a node's committed record: its detected properties and its tags.
//!
//! Outside the layer order: a harness module.
//! - **Owns.** Naming what a scenario node's detection double reports, its GPUs one by one
//!   included, and waiting for record facts through `DESCRIBE CLUSTER` on running nodes.
//! - **Depends on.** The scenario world, the cluster harness and the public session interface.
//! - **Must not know.** Consensus stores or how a deployed node probes its host.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "observes committed node records through public sessions"
    )
)]

use cucumber::{gherkin::Step, given, then, when};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    Detected, GpuDevice, GpuMemory, GpuPartition, GpuPartitionUuid, GpuPartitions, GpuUuid,
    PropertyText,
};
use ubyte::ByteUnit;

use crate::{
    ScenarioWorld, cluster_description_block, common::node_reports::NodeReports, docstring,
    expand_placeholders,
};

/// How the `memory` column of a GPU table names a chip without memory of its own.
const USES_SERVER_RAM: &str = "the server's RAM";

/// Names a property a node's detection double reports from its next start: `gpu.count`,
/// `onnx.cuda` or `cpu.model`, as `DESCRIBE CLUSTER` names them.
#[given(regex = r"^(\S+) reports (\S+) = (\S+)$")]
fn given_node_reports(world: &mut ScenarioWorld, node_id: String, property: String, value: String) {
    node_reports_mut(world, &node_id).report_property(property, value);
}

/// Names the GPUs a node's detection double reports from its next start, in the order the driver
/// lists them: the identifier, the model, and either a size or the server's RAM as the memory.
#[given(expr = "node {string} has these GPUs")]
fn given_node_has_gpus(world: &mut ScenarioWorld, node_id: String, #[step] step: &Step) {
    let mut gpus = Vec::new();
    for row in table_rows(step, ["identifier", "model", "memory"]) {
        let [identifier, model, memory] = row;
        gpus.push(GpuDevice {
            model: Detected::Value(PropertyText::new(model).assured("a model is short text")),
            uuid: Detected::Value(
                GpuUuid::parse(identifier).assured("the first column is a GPU's identifier"),
            ),
            memory: if memory == USES_SERVER_RAM {
                GpuMemory::HostRam
            } else {
                GpuMemory::Dedicated {
                    bytes: Detected::Value(memory_size(memory)),
                }
            },
        });
    }
    node_reports_mut(world, &node_id).report_gpus(gpus);
}

/// Divides one of the GPUs the scenario named into partitions: each with its identifier, the GPU
/// instance whose memory it uses and the size of that memory.
#[given(expr = "GPU {string} of node {string} is divided into these partitions")]
fn given_gpu_is_divided(
    world: &mut ScenarioWorld,
    identifier: String,
    node_id: String,
    #[step] step: &Step,
) {
    let mut partitions = Vec::new();
    for row in table_rows(step, ["identifier", "GPU instance", "memory"]) {
        let [identifier, instance, memory] = row;
        partitions.push(GpuPartition {
            uuid: Detected::Value(
                GpuPartitionUuid::parse(identifier)
                    .assured("the first column is a partition's identifier"),
            ),
            instance: Detected::Value(instance.parse().assured("a GPU instance is a number")),
            memory_bytes: Detected::Value(memory_size(memory)),
        });
    }
    let gpu = GpuUuid::parse(&identifier).assured("the step names a GPU by its identifier");
    let device = node_reports_mut(world, &node_id)
        .named_gpus_mut()
        .assured("the scenario named the node's GPUs before it divides one")
        .iter_mut()
        .find(|device| device.uuid == Detected::Value(gpu))
        .assured("the scenario named the GPU it divides");
    let GpuMemory::Dedicated { bytes } = device.memory.clone() else {
        panic!("{identifier} has no memory of its own to divide");
    };
    device.memory = GpuMemory::Partitioned {
        bytes,
        partitions: Detected::Value(
            GpuPartitions::try_from(partitions).assured("a GPU has a bounded number of partitions"),
        ),
    };
}

/// What the detection double of `node_id` reports from its next start, for a step to change.
fn node_reports_mut<'world>(
    world: &'world mut ScenarioWorld,
    node_id: &str,
) -> &'world mut NodeReports {
    let node_id = expand_placeholders(world, node_id);
    match world.cluster.as_mut() {
        Some(cluster) => cluster.node_reports_mut(&node_id),
        None => world
            .cluster_config
            .node_reports
            .entry(node_id)
            .or_default(),
    }
}

/// The rows of a step's table below its header, which has to name exactly `columns`.
pub(crate) fn table_rows<'step, const COLUMNS: usize>(
    step: &'step Step,
    columns: [&str; COLUMNS],
) -> Vec<[&'step str; COLUMNS]> {
    let table = step.table.as_ref().assured("the step has a table");
    let mut rows = Vec::new();
    for row in &table.rows {
        let cells = row.iter().map(String::as_str).collect::<Vec<_>>();
        rows.push(<[&str; COLUMNS]>::try_from(cells).unwrap_or_else(|cells| {
            panic!("the table's columns are {columns:?}, and a row holds {cells:?}")
        }));
    }
    assert!(!rows.is_empty(), "the table names its columns");
    assert_eq!(rows.remove(0), columns, "the table names its columns");
    rows
}

fn memory_size(text: &str) -> std::num::NonZeroU64 {
    let size = text
        .parse::<ByteUnit>()
        .assured("a size is written like 24GiB");
    std::num::NonZeroU64::new(size.as_u64()).assured("a memory has a size")
}

#[then(expr = "every node eventually describes node {string} with tags {string}")]
async fn every_node_describes_tags(world: &mut ScenarioWorld, node: String, tags: String) {
    let node = expand_placeholders(world, &node);
    for reader in cluster_nodes(world) {
        wait_for_tags(world, &reader, &node, &tags).await;
    }
}

#[then(expr = "node {string} eventually describes node {string} with tags {string}")]
async fn node_describes_tags(
    world: &mut ScenarioWorld,
    reader: String,
    node: String,
    tags: String,
) {
    let reader = expand_placeholders(world, &reader);
    let node = expand_placeholders(world, &node);
    wait_for_tags(world, &reader, &node, &tags).await;
}

#[then(expr = "every node eventually describes node {string} with property {string} as {string}")]
async fn every_node_describes_property(
    world: &mut ScenarioWorld,
    node: String,
    property: String,
    value: String,
) {
    let node = expand_placeholders(world, &node);
    let exact = format!("    {property}: {value}");
    let explained = format!("{exact} (");
    for reader in cluster_nodes(world) {
        world
            .wait_for_cluster_description(&reader, |description| {
                cluster_description_block(description, &node)
                    .iter()
                    .any(|line| *line == exact || line.starts_with(&explained))
            })
            .await;
    }
}

/// Describes the cluster on every node until the block each of them prints for `node` holds a line.
#[then(expr = "every node eventually describes node {string} with {string}")]
async fn every_node_describes_line(world: &mut ScenarioWorld, node: String, line: String) {
    let node = expand_placeholders(world, &node);
    let expected = expand_placeholders(world, &line);
    for reader in cluster_nodes(world) {
        world
            .wait_for_cluster_description(&reader, |description| {
                cluster_description_block(description, &node)
                    .iter()
                    .any(|line| line.trim() == expected)
            })
            .await;
    }
}

#[then(expr = "node {string} eventually describes no record of node {string}")]
async fn node_describes_no_record(world: &mut ScenarioWorld, reader: String, node: String) {
    let reader = expand_placeholders(world, &reader);
    let node = expand_placeholders(world, &node);
    world
        .wait_for_cluster_description(&reader, |description| {
            let block = cluster_description_block(description, &node);
            !block
                .iter()
                .any(|line| line.starts_with("  record: revision "))
        })
        .await;
}

#[when("this Plexus command is sent without a domain to a follower or the only node")]
async fn inspect_cluster_on_non_leader(world: &mut ScenarioWorld, #[step] step: &Step) {
    let nodes = cluster_nodes(world);
    let node = if let [only] = nodes.as_slice() {
        only.clone()
    } else {
        world
            .cluster()
            .any_follower_node("node-1")
            .await
            .expect("the cluster has a follower")
    };
    let command = expand_placeholders(world, docstring(step));
    // A direct session uses the chosen node's answer without retrying on the leader.
    let mut session = world
        .cluster()
        .open_session(&node, "")
        .await
        .expect("a session with no domain connects to the chosen node");
    let result = session
        .run_command_result(&command)
        .await
        .expect("the request receives a command outcome");
    let result = nervix_client_core::CommandOutcome::from(result);
    assert!(
        result.succeeded(),
        "{node} refused {command}: {}",
        result.message
    );
    world.last_command_output = Some(result.message.clone());
    world.last_client_outcome = Some(result);
}

#[then(expr = "the typed node inspection lists {string}")]
fn typed_node_inspection_lists(world: &mut ScenarioWorld, names: String) {
    let outcome = world
        .last_client_outcome
        .as_ref()
        .expect("the scenario read the command outcome");
    let inspection = outcome
        .node_inspection
        .as_ref()
        .expect("a node preview carries its typed envelope");
    let actual: Vec<_> = inspection
        .nodes
        .iter()
        .map(|node| node.name.as_str())
        .collect();
    let expected: Vec<_> = names.split(',').filter(|name| !name.is_empty()).collect();
    assert_eq!(actual, expected);
}

/// Every node of the running cluster, by name.
fn cluster_nodes(world: &ScenarioWorld) -> Vec<String> {
    world
        .cluster
        .as_ref()
        .expect("the scenario started a cluster")
        .node_ids()
}

/// Waits until `reader` describes exactly `tags`, written as `--node-tags` takes them or `none`,
/// in the record of `node`.
async fn wait_for_tags(world: &mut ScenarioWorld, reader: &str, node: &str, tags: &str) {
    let expected = expected_tag_lines(tags);
    world
        .wait_for_cluster_description(reader, |description| {
            described_tag_lines(&cluster_description_block(description, node)) == expected
        })
        .await;
}

/// The lines `DESCRIBE CLUSTER` prints for `tags`: one `key=value` line per tag in key order under
/// `tags:`, or `tags: none`.
fn expected_tag_lines(tags: &str) -> Vec<String> {
    if tags == "none" {
        return vec!["  tags: none".to_string()];
    }
    let mut assignments = tags.split(',').collect::<Vec<_>>();
    assignments.sort_by_key(|assignment| tag_key(assignment));
    let mut lines = vec!["  tags:".to_string()];
    for assignment in assignments {
        lines.push(format!("    {assignment}"));
    }
    lines
}

/// The key of a `key=value` assignment.
fn tag_key(assignment: &str) -> &str {
    match assignment.split_once('=') {
        Some((key, _)) => key,
        None => assignment,
    }
}

/// The tag lines of one node's block, from its `tags` line to the end of its tags.
fn described_tag_lines(block: &[&str]) -> Vec<String> {
    let mut lines = Vec::new();
    for line in block {
        if line.starts_with("  tags:") {
            lines.push((*line).to_string());
            continue;
        }
        if lines.is_empty() {
            continue;
        }
        if !line.starts_with("    ") {
            break;
        }
        lines.push((*line).to_string());
    }
    lines
}
