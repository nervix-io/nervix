//! The description of the cluster a client asks for with `DESCRIBE CLUSTER`.
//!
//! Layer: control plane.
//!
//! - **Owns.** Rendering the public identity, prerequisites, leader/timing drift, committed
//!   live/departed node records (capacity claims, physical memory, detected properties and tags),
//!   each live node's memory reading and effective receive bounds as printable lines.
//! - **Depends on.** The cluster gossip view, coherent public consensus observations and the memory
//!   reading each live node gives when asked.
//! - **Must not know.** Private keys, record publication or how two records are judged.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        control_plane,
        reason = "owns the control plane boundary declared above"
    )
)]

use std::collections::BTreeMap;

use nervix_consensus::{ClusterIdentity, GossipNode, Observer};
use nervix_execution::CpuSemaphore;
use nervix_models::{
    ClusterNodeName, CommittedNodeRecord, CudaProviderRegistration, Detected, GpuInventory,
    InspectedNodeMemory, NodeCapabilityRecord, NodeLoss, NodePrerequisites, NodeProperties,
    NodeTags, PeerReceiveBounds, Prerequisite, PropertyText, SettingDefinition as _, timing_text,
};

use super::node_memory::{NodeMemoryDescription, NodeMemoryReader, PhysicalMemoryDescription};
use crate::cluster;

/// The public identity, leader, timing drift and each live node's published prerequisites.
pub(in crate::application) async fn describe_cluster(
    cluster: &cluster::ClusterHandle,
    consensus: &Observer,
    interconnect: &nervix_interconnect::Transport,
    runtime: &crate::runtime::Runtime,
    node_memory: &NodeMemoryReader,
) -> String {
    // A node can restart while it is asked, so the nodes are read again after the last answer, and
    // the answers are shown for the runs listed then.
    let asked = cluster.gossip_state().await.latest_nodes_by_id();
    let answers = node_memory.ask(asked.into_keys(), interconnect).await;
    let leader = consensus.current_leader().await;
    let gossip = cluster.gossip_state().await;
    let nodes = gossip.latest_nodes_by_id();
    let leader_record = match &leader {
        Some(leader) => match nodes.get(leader) {
            Some(node) => node.prerequisites.clone(),
            None => None,
        },
        None => None,
    };
    let memory = answers.of_live_runs(nodes.values().map(GossipNode::identity));
    let committed = consensus.committed_node_observations();
    let description = ClusterDescription {
        identity: consensus.cluster_identity(),
        leader,
        leader_record,
        nodes,
        losses: committed.losses,
        records: committed.records,
        memory,
    };
    let mut lines = description.lines();
    for (peer, record) in interconnect.peer_capability_records() {
        lines.push(format!(
            "adopted peer receive bounds: node={peer} incarnation={} {}",
            record.identity.incarnation(),
            bounds_line(record.capabilities.receive)
        ));
    }
    lines.extend(super::cluster_parameters::describe_parameters(cluster, consensus).await);
    lines.extend(LocalExecutionDescription { runtime }.lines());
    lines.join("\n")
}

struct LocalExecutionDescription<'runtime> {
    runtime: &'runtime crate::runtime::Runtime,
}

impl LocalExecutionDescription<'_> {
    fn lines(&self) -> Vec<String> {
        let runtime = self.runtime;
        let mut lines = Vec::new();
        lines.push("local execution capacity:".to_string());
        let executor = runtime.executor();
        let blocking = executor.blocking_capacity();
        let snapshot = executor.snapshot();
        lines.push(format!(
            "  blocking execution: threads={} connector_permits={} data_path_permits={} \
             password_permits={} control_permits={}",
            blocking.threads(),
            blocking.connector_permits().value(),
            snapshot.semaphore(CpuSemaphore::DataPath).permits,
            snapshot.semaphore(CpuSemaphore::Password).permits,
            snapshot.semaphore(CpuSemaphore::Control).permits,
        ));
        for (class, memory) in snapshot.memory_classes() {
            lines.push(format!(
                "  execution memory: class={} bytes={}",
                class.as_str(),
                memory.capacity_bytes
            ));
        }
        let data = snapshot.data;
        lines.push(format!(
            "  data memory: data={} completion_extra={} transfer_extra={} emitting_extra={} \
             quiesce_extra={} total={}",
            data.limits.data.as_u64(),
            data.limits.completion_extra.as_u64(),
            data.limits.transfer_extra.as_u64(),
            data.limits.emitting_extra.as_u64(),
            data.limits.quiesce_extra.as_u64(),
            data.total_bytes,
        ));
        let limits = runtime.executor().limits();
        lines.push(format!(
            "  execution operation limits: relay_encoded={} relay_decoded={} relay_scratch={} \
             resident_replication_batches={} bulk_chunk={}",
            limits.relay_encoded_bytes.as_u64(),
            limits.relay_decoded_bytes.as_u64(),
            limits.relay_scratch_bytes.as_u64(),
            limits.resident_replication_batches.get(),
            limits.bulk_chunk_bytes.as_u64()
        ));
        lines
    }
}

/// One view of the cluster, as the lines of `DESCRIBE CLUSTER` render it.
struct ClusterDescription {
    identity: Option<ClusterIdentity>,
    leader: Option<ClusterNodeName>,
    leader_record: Option<NodePrerequisites>,
    nodes: BTreeMap<ClusterNodeName, GossipNode>,
    losses: BTreeMap<ClusterNodeName, NodeLoss>,
    records: BTreeMap<ClusterNodeName, CommittedNodeRecord>,
    /// The memory of each run in `nodes`, as it answered this description.
    memory: BTreeMap<ClusterNodeName, InspectedNodeMemory>,
}

impl ClusterDescription {
    fn lines(&self) -> Vec<String> {
        let mut lines = Vec::new();
        match &self.leader {
            Some(leader) => lines.push(format!("leader: {leader}")),
            None => lines.push("leader: none".to_string()),
        }
        if let Some(identity) = &self.identity {
            lines.push(format!("cluster uid: {}", identity.cluster_uid));
            lines.push(format!("cluster key: {}", identity.kid));
            lines.push(format!(
                "cluster created: {}",
                identity.created_at.to_rfc3339()
            ));
        }
        lines.push(format!("timing drift: {}", self.drift_summary()));
        for (node_id, node) in &self.nodes {
            lines.extend(self.node_lines(node_id, node));
        }
        for (node_id, committed) in &self.records {
            if !self.nodes.contains_key(node_id) {
                lines.push(format!("node: {node_id} (departed)"));
                lines.push(format!(
                    "  incarnation: {}",
                    committed.record.identity().incarnation()
                ));
                lines.extend(self.losses.get(node_id).map(loss_line));
                lines.push(capability_line(&committed.record.claim));
                lines.push(interconnect_line(&committed.record.claim));
                lines.extend(infrastructure_lines(&committed.record.claim));
                lines.extend(record_lines(Some(committed)));
            }
        }
        let effective = self
            .records
            .iter()
            .filter_map(|(name, committed)| {
                let live = self.nodes.get(name)?;
                if live.incarnation == committed.record.identity().incarnation() {
                    Some(committed.record.capabilities().peer_receive_bounds())
                } else {
                    None
                }
            })
            .reduce(PeerReceiveBounds::intersection);
        match effective {
            Some(bounds) => lines.push(format!(
                "cluster-effective receive bounds: {}",
                bounds_line(bounds)
            )),
            None => lines.push(
                "cluster-effective receive bounds: awaiting committed live claims".to_string(),
            ),
        }
        lines
    }

    /// The nodes whose timings differ from the leader's, `none`, or why nothing was compared.
    fn drift_summary(&self) -> String {
        let Some(leader_record) = &self.leader_record else {
            return "unknown, no leader record is published".to_string();
        };
        let mut drifting = Vec::new();
        for (node_id, node) in &self.nodes {
            let Some(record) = &node.prerequisites else {
                continue;
            };
            if !record.timings.differing(&leader_record.timings).is_empty() {
                drifting.push(node_id.to_string());
            }
        }
        if drifting.is_empty() {
            return "none".to_string();
        }
        drifting.join(", ")
    }

    fn node_lines(&self, node_id: &ClusterNodeName, node: &GossipNode) -> Vec<String> {
        let is_leader = self.leader.as_ref() == Some(node_id);
        let mut lines = Vec::new();
        if is_leader {
            lines.push(format!("node: {node_id} (leader)"));
        } else {
            lines.push(format!("node: {node_id}"));
        }
        lines.push(format!("  incarnation: {}", node.incarnation));
        lines.extend(self.losses.get(node_id).map(loss_line));
        if let Some(memory) = self.memory.get(node_id) {
            lines.extend(NodeMemoryDescription { memory }.lines());
        }
        let committed = self.records.get(node_id);
        match committed {
            Some(committed) if committed.record.identity().incarnation() == node.incarnation => {
                lines.push(capability_line(&committed.record.claim));
                lines.push(interconnect_line(&committed.record.claim));
                lines.extend(infrastructure_lines(&committed.record.claim));
            }
            Some(committed) => lines.push(format!(
                "  capabilities: awaiting this incarnation; retained {}",
                committed.record.identity()
            )),
            None => lines.push("  capabilities: awaiting committed claim".to_string()),
        }
        if let Some(parameters) = node
            .parameters
            .and_then(|publication| publication.running())
        {
            let liveness =
                nervix_interconnect::InterconnectLiveness::from_parameters(&parameters.values);
            lines.push(format!(
                "  interconnect liveness: ping-interval={} ping-timeout={} probe-timeout={}",
                timing_text(liveness.ping_interval()),
                timing_text(liveness.ping_timeout()),
                timing_text(liveness.probe_timeout())
            ));
        }
        lines.extend(self.prerequisite_lines(is_leader, node));
        lines.extend(record_lines(committed));
        lines
    }

    /// The prerequisites the node publishes, each marked when it is a timing the leader holds
    /// differently.
    fn prerequisite_lines(&self, is_leader: bool, node: &GossipNode) -> Vec<String> {
        let Some(record) = &node.prerequisites else {
            return vec!["  prerequisites: not published".to_string()];
        };
        let mut lines = Vec::new();
        for described in record.described() {
            let drift = self.timing_drift(is_leader, record, described.prerequisite);
            match drift {
                Some(leader_value) => lines.push(format!(
                    "  {}: {}, the leader's {leader_value}",
                    described.prerequisite, described.value
                )),
                None => lines.push(format!("  {}: {}", described.prerequisite, described.value)),
            }
        }
        lines
    }

    /// The leader's value of `prerequisite` when it is a timing this non-leader record holds
    /// differently.
    fn timing_drift(
        &self,
        is_leader: bool,
        record: &NodePrerequisites,
        prerequisite: Prerequisite,
    ) -> Option<String> {
        if is_leader {
            return None;
        }
        let leader_record = self.leader_record.as_ref()?;
        for timing in record.timings.differing(&leader_record.timings) {
            if Prerequisite::from(timing) == prerequisite {
                return Some(timing_text(leader_record.timings.get(timing)));
            }
        }
        None
    }
}

fn bounds_line(bounds: PeerReceiveBounds) -> String {
    format!(
        "relay-batch-bytes={} relay-decoded-bytes={} bulk-chunk-bytes={} bulk-window-bytes={}",
        bounds.relay_batch_bytes,
        bounds.relay_decoded_bytes,
        bounds.bulk_chunk_bytes,
        bounds.bulk_window_bytes
    )
}

/// The verdict that a node's run is lost: the run, since when, and the leader term that recorded it.
pub(super) fn loss_line(loss: &NodeLoss) -> String {
    format!(
        "  lost: incarnation {} since {} (leader term {})",
        loss.incarnation,
        loss.since.to_rfc3339(),
        loss.term
    )
}

/// The committed record's revision and run, the memories of the server it describes, its detected
/// properties and its tags, or that the node has not announced one.
fn record_lines(committed: Option<&CommittedNodeRecord>) -> Vec<String> {
    let Some(committed) = committed else {
        return vec!["  record: not announced".to_string()];
    };
    let mut lines = vec![format!(
        "  record: revision {} (incarnation {})",
        committed.revision,
        committed.record.identity().incarnation()
    )];
    let physical = PhysicalMemoryDescription {
        host_memory: committed.record.capabilities().host_memory_bytes,
        gpus: &committed.record.properties.gpus,
    };
    lines.extend(physical.lines());
    lines.push("  properties:".to_string());
    lines.extend(property_lines(&committed.record.properties));
    lines.extend(tag_lines(&committed.record.tags));
    lines
}

/// One line per detected property, named as a node selector reads it, an undetected value with its
/// reason.
pub(super) fn property_lines(properties: &NodeProperties) -> Vec<String> {
    let mut lines = vec![
        format!("    architecture: {}", properties.architecture),
        format!(
            "    cpu.model: {}",
            detected_line(properties.cpu_model.as_ref())
        ),
    ];
    let gpus = &properties.gpus;
    match gpus {
        GpuInventory::Undetected(reason) => {
            lines.push(format!("    gpu.count: 0 (undetected: {reason})"));
        }
        GpuInventory::Devices { .. } | GpuInventory::NoDevice => {
            lines.push(format!("    gpu.count: {}", gpus.count()));
        }
    }
    let mut models = Vec::new();
    for device in gpus.devices() {
        models.push(detected_line(device.model.as_ref()));
    }
    if models.is_empty() {
        lines.push("    gpu.models: none".to_string());
    } else {
        lines.push(format!("    gpu.models: {}", models.join(", ")));
    }
    match gpus.smallest_memory_bytes() {
        Some(bytes) => lines.push(format!("    gpu.memory: {bytes}")),
        None => lines.push("    gpu.memory: none".to_string()),
    }
    match gpus.driver() {
        Some(driver) => lines.push(format!("    gpu.driver: {}", detected_line(driver))),
        None => lines.push("    gpu.driver: none".to_string()),
    }
    let runtime = &properties.onnx;
    lines.push(format!(
        "    onnx.version: {}",
        detected_line(runtime.version.as_ref())
    ));
    let providers = match &runtime.providers {
        Detected::Value(providers) if providers.as_slice().is_empty() => "none".to_string(),
        Detected::Value(providers) => {
            let mut names = Vec::new();
            for provider in providers.as_slice() {
                names.push(provider.as_str());
            }
            names.join(", ")
        }
        Detected::Undetected(reason) => format!("undetected ({reason})"),
    };
    lines.push(format!("    onnx.providers: {providers}"));
    match runtime.cuda {
        CudaProviderRegistration::Registered => {
            lines.push("    onnx.cuda: true".to_string());
        }
        refusal @ (CudaProviderRegistration::NotInLibrary
        | CudaProviderRegistration::RegistrationFailed) => {
            lines.push(format!("    onnx.cuda: false ({refusal})"));
        }
    }
    lines.push(format!(
        "    cuda.available: {}",
        properties.cuda_available()
    ));
    lines
}

fn infrastructure_lines(record: &NodeCapabilityRecord) -> Vec<String> {
    let claim = record.capabilities;
    let dns = claim.dns;
    let mut lines = vec![membership_line(record)];
    lines.push(format!(
        "  dns: cache-entries={} positive-max-ttl={} negative-max-ttl={} hook-budget={} \
         families={} trust-negative={} concurrent-lookups={}",
        dns.cache_entries,
        timing_text(dns.positive_max_ttl),
        timing_text(dns.negative_max_ttl),
        timing_text(dns.hook_lookup_budget),
        dns.address_families,
        dns.trust_negative_answers,
        dns.concurrent_lookups
    ));
    for (name, database) in [
        ("node database", claim.node_database),
        ("raft database", claim.consensus_database),
    ] {
        lines.push(format!(
            "  {name}: cache-bytes={} journal-bytes={} workers={} max-open-files={}",
            database.cache_bytes, database.journal_bytes, database.workers, database.max_open_files
        ));
    }
    let consensus = claim.consensus;
    lines.push(format!(
        "  consensus events: capacity={}",
        consensus.event_capacity
    ));
    lines.push(format!(
        "  consensus: {}",
        [
            format!("append-batch-entries={}", consensus.append_batch_entries),
            format!(
                "outstanding-append-batches={}",
                consensus.outstanding_append_batches
            ),
            format!(
                "outstanding-append-bytes={}",
                consensus.outstanding_append_bytes
            ),
            format!(
                "append-idle-bound={}",
                timing_text(consensus.append_idle_bound)
            ),
            format!(
                "snapshot-transfer-timeout={}",
                timing_text(consensus.snapshot_transfer_timeout)
            ),
            format!(
                "membership-mutation-timeout={}",
                timing_text(consensus.membership_mutation_timeout)
            ),
            format!(
                "retention-admission-timeout={}",
                timing_text(consensus.retention_admission_timeout)
            ),
            format!("purge-batch-entries={}", consensus.purge_batch_entries),
            format!("api-channel-capacity={}", consensus.api_channel_capacity),
            format!(
                "notification-channel-capacity={}",
                consensus.notification_channel_capacity
            ),
            format!(
                "state-machine-channel-capacity={}",
                consensus.state_machine_channel_capacity
            ),
            format!("api-batch-capacity={}", consensus.api_batch_capacity),
            format!("snapshot-chunk-bytes={}", consensus.snapshot_chunk_bytes),
            format!(
                "replication-backoff={}",
                timing_text(consensus.replication_backoff)
            ),
            format!(
                "replication-backoff-maximum={}",
                timing_text(consensus.replication_backoff_maximum)
            ),
            format!(
                "membership-step-down-delay={}",
                timing_text(consensus.membership_step_down_delay)
            ),
            format!(
                "replication-lag-threshold={}",
                consensus.replication_lag_threshold
            ),
        ]
        .join(" ")
    ));
    lines
}

/// One line per tag, `key=value` in key order, or that the node has none.
pub(super) fn tag_lines(tags: &NodeTags) -> Vec<String> {
    if tags.is_empty() {
        return vec!["  tags: none".to_string()];
    }
    let mut lines = vec!["  tags:".to_string()];
    for (key, value) in tags.iter() {
        lines.push(format!("    {key}={value}"));
    }
    lines
}

fn detected_line(detected: Detected<&PropertyText>) -> String {
    match detected {
        Detected::Value(text) => text.to_string(),
        Detected::Undetected(reason) => format!("undetected ({reason})"),
    }
}

fn interconnect_line(record: &NodeCapabilityRecord) -> String {
    let capacity = record.capabilities.interconnect;
    format!(
        "  interconnect: handshakes={} queue={} stream-window={} connection-window={} setup={} \
         backoff={} max-backoff={} jitter-permille={}",
        capacity.concurrent_handshakes,
        capacity.incoming_queue_capacity,
        capacity.stream_window_bytes,
        capacity.connection_window_bytes,
        timing_text(capacity.connection_setup_timeout),
        timing_text(capacity.reconnect_backoff),
        timing_text(capacity.max_reconnect_backoff),
        capacity.reconnect_jitter_permille
    )
}

fn capability_line(record: &NodeCapabilityRecord) -> String {
    let capabilities = record.capabilities;
    let cpu = match capabilities.cpu_count {
        Some(count) => count.to_string(),
        None => "unknown".to_string(),
    };
    let memory = match capabilities.memory_bytes {
        Some(bytes) => bytes.to_string(),
        None => "unknown".to_string(),
    };
    let operational = record
        .operational
        .described()
        .into_iter()
        .map(|(name, value)| format!("{name}={value}"))
        .collect::<Vec<_>>()
        .join(" ");
    format!(
        "  capabilities: committed {} node-cpu-count={cpu} memory-bytes={memory} \
         database-volume-bytes={} execution-data-path-permits={} execution-password-permits={} \
         execution-control-permits={} {}={} {}={} {}={} {}={} {}={} {} {} {} {} \
         shutdown-timeout={} shutdown-fatal-timeout={} shutdown-task-grace-period={} \
         listeners={:?} {operational}",
        record.identity,
        capabilities.database_volume_bytes,
        capabilities.cpu_permits.data_path,
        capabilities.cpu_permits.password,
        capabilities.cpu_permits.control,
        nervix_execution::DataMemory::NAME,
        capabilities.data_memory.data,
        nervix_execution::CompletionExtra::NAME,
        capabilities.data_memory.completion_extra,
        nervix_execution::TransferExtra::NAME,
        capabilities.data_memory.transfer_extra,
        nervix_execution::EmittingExtra::NAME,
        capabilities.data_memory.emitting_extra,
        nervix_execution::QuiesceExtra::NAME,
        capabilities.data_memory.quiesce_extra,
        bounds_line(capabilities.receive),
        engine_capability_line(capabilities.engines),
        connector_host_capability_line(capabilities.connector_host),
        capabilities
            .runtime
            .described()
            .into_iter()
            .map(|(name, value)| format!("{name}={value}"))
            .collect::<Vec<_>>()
            .join(" "),
        timing_text(capabilities.shutdown.shutdown_timeout),
        timing_text(capabilities.shutdown.fatal_shutdown_timeout),
        timing_text(capabilities.shutdown.task_grace_period),
        capabilities.listeners,
    )
}

fn engine_capability_line(values: nervix_models::EngineCapabilities) -> String {
    format!(
        "{}={} {}={} {}={} {}={} {}={} {}={} {}={} {}={} wasm-parallel-compilation={} {}={}",
        nervix_vm::VmInlineRowLimit::NAME,
        values.vm_inline_row_limit,
        nervix_vm::VmRegexSearchCacheBytes::NAME,
        values.vm_regex_search_cache_bytes,
        nervix_vm::VmDynamicPatternCacheCapacity::NAME,
        values.vm_dynamic_pattern_cache_capacity,
        nervix_vm::VmPatternSetsPerBatch::NAME,
        values.vm_pattern_sets_per_batch,
        nervix_wasm::WasmStackBytes::NAME,
        values.wasm_stack_bytes,
        nervix_wasm::WasmMemoryReservationBytes::NAME,
        values.wasm_memory_reservation_bytes,
        nervix_wasm::WasmMemoryGuardBytes::NAME,
        values.wasm_memory_guard_bytes,
        nervix_wasm::WasmMemoryGrowthReservationBytes::NAME,
        values.wasm_memory_growth_reservation_bytes,
        values.wasm_parallel_compilation,
        nervix_roto::UdfWatchdog::NAME,
        timing_text(values.udf_watchdog),
    )
}

fn connector_host_capability_line(values: nervix_models::ConnectorHostCapabilities) -> String {
    format!(
        "{}={} {}={} {}={} {}={} {}={}",
        nervix_connector::ConnectorRetryMultiplier::NAME,
        values.retry_multiplier,
        nervix_connector::ConnectorRetryJitterPercent::NAME,
        values.retry_jitter_percent,
        crate::runtime::PartitionTopologyPollInterval::NAME,
        humantime::format_duration(values.partition_topology_poll_interval),
        nervix_connector_syslog::SyslogIntakeQueueCapacity::NAME,
        values.syslog_intake_queue_capacity,
        nervix_connector_syslog::SyslogReadChunkBytes::NAME,
        values.syslog_read_chunk_bytes,
    )
}

/// The gossip bounds of one claim, each named by its definition.
fn membership_line(record: &NodeCapabilityRecord) -> String {
    let membership = record.capabilities.membership;
    format!(
        "  membership: {}={} {}={}",
        crate::cluster::GossipReceiveQueueCapacity::NAME,
        membership.gossip_receive_queue_capacity,
        crate::cluster::GossipTombstoneGracePeriod::NAME,
        timing_text(membership.gossip_tombstone_grace_period),
    )
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use nervix_models::{
        ClusterNodeIncarnation, ConsensusFloors, PrerequisiteTimings, RaftLogDurability,
        TrustRootFingerprint, WireContractFingerprint,
    };

    use super::*;

    fn name(node: &str) -> ClusterNodeName {
        ClusterNodeName::parse(node).expect("a valid node name")
    }

    fn record(heartbeat_millis: u64) -> NodePrerequisites {
        NodePrerequisites {
            cluster_identity: "cluster".to_string(),
            trust_root: TrustRootFingerprint::from_digest([1; 32]),
            wire_contract: WireContractFingerprint::from_digest([2; 32]),
            consensus_floors: ConsensusFloors {
                largest_command_bytes: 1 << 20,
                largest_management_event_bytes: 64 << 10,
            },
            durability: RaftLogDurability::FsyncEveryAppend,
            timings: PrerequisiteTimings {
                raft_heartbeat_interval: Duration::from_millis(heartbeat_millis),
                gossip_interval: Duration::from_millis(500),
                clock_skew_tolerance: Duration::from_millis(500),
            },
        }
    }

    fn node(node: &str, incarnation: u64, record: Option<NodePrerequisites>) -> GossipNode {
        GossipNode {
            licensing: None,
            parameters: None,
            node_id: name(node),
            incarnation: ClusterNodeIncarnation::new(incarnation),
            terminating: false,
            client_url: None,
            console_url: None,
            interconnect_endpoint: None,
            prerequisites: record,
        }
    }

    #[test]
    fn a_node_whose_timing_differs_from_the_leader_is_marked_with_both_values() {
        let description = ClusterDescription {
            records: BTreeMap::new(),
            losses: BTreeMap::new(),
            identity: None,
            leader: Some(name("node-1")),
            leader_record: Some(record(250)),
            nodes: BTreeMap::from([
                (name("node-1"), node("node-1", 7, Some(record(250)))),
                (name("node-2"), node("node-2", 8, Some(record(400)))),
                (name("node-3"), node("node-3", 9, None)),
            ]),
            memory: BTreeMap::new(),
        };
        let lines = description.lines();
        assert_eq!(lines[0], "leader: node-1");
        assert_eq!(lines[1], "timing drift: node-2");
        assert!(lines.contains(&"node: node-1 (leader)".to_string()));
        assert!(lines.contains(&"  raft-heartbeat-interval: 250ms".to_string()));
        assert!(
            lines.contains(&"  raft-heartbeat-interval: 400ms, the leader's 250ms".to_string())
        );
        assert!(lines.contains(&"  cluster identity: cluster".to_string()));
        assert!(lines.contains(&"  durability promise: fsync every append".to_string()));
        assert!(lines.contains(&"  prerequisites: not published".to_string()));
    }

    #[test]
    fn without_a_leader_record_no_drift_is_claimed() {
        let description = ClusterDescription {
            records: BTreeMap::new(),
            losses: BTreeMap::new(),
            identity: None,
            leader: None,
            leader_record: None,
            nodes: BTreeMap::from([(name("node-1"), node("node-1", 1, Some(record(250))))]),
            memory: BTreeMap::new(),
        };
        let lines = description.lines();
        assert_eq!(lines[0], "leader: none");
        assert_eq!(
            lines[1],
            "timing drift: unknown, no leader record is published"
        );
        assert!(lines.contains(&"  raft-heartbeat-interval: 250ms".to_string()));
    }

    #[test]
    fn matching_timings_report_no_drift() {
        let description = ClusterDescription {
            records: BTreeMap::new(),
            losses: BTreeMap::new(),
            identity: None,
            leader: Some(name("node-1")),
            leader_record: Some(record(250)),
            nodes: BTreeMap::from([
                (name("node-1"), node("node-1", 1, Some(record(250)))),
                (name("node-2"), node("node-2", 2, Some(record(250)))),
            ]),
            memory: BTreeMap::new(),
        };
        assert_eq!(description.lines()[1], "timing drift: none");
    }

    fn committed(claim: NodeCapabilityRecord, revision: u64, tags: &str) -> CommittedNodeRecord {
        use nervix_models::{NodeRecord, OnnxRuntime, UndetectedReason};

        CommittedNodeRecord {
            revision,
            record: NodeRecord {
                claim,
                properties: NodeProperties {
                    architecture: PropertyText::new("x86_64").expect("short printable text"),
                    cpu_model: Detected::Undetected(UndetectedReason::NotReported),
                    gpus: GpuInventory::Undetected(UndetectedReason::LibraryUnavailable),
                    onnx: OnnxRuntime {
                        version: Detected::Value(
                            PropertyText::new("1.30.0").expect("short printable text"),
                        ),
                        providers: Detected::Undetected(UndetectedReason::QueryFailed),
                        cuda: CudaProviderRegistration::NotInLibrary,
                    },
                },
                tags: if tags.is_empty() {
                    NodeTags::default()
                } else {
                    tags.parse().expect("valid tags")
                },
            },
        }
    }

    #[test]
    fn a_recorded_loss_is_described_with_its_run_and_since_when_listed_or_departed() {
        use nervix_arbitrary::{Arbitrary, Domain};
        use nervix_models::{ClusterNodeIdentity, Timestamp};

        let record = |node: &str, incarnation| {
            let mut committed = Arbitrary::new(&[], Domain::Vocabulary).committed_node_record();
            committed.record.claim.identity =
                ClusterNodeIdentity::new(name(node), ClusterNodeIncarnation::new(incarnation));
            (name(node), committed)
        };
        let loss = |incarnation| NodeLoss {
            incarnation: ClusterNodeIncarnation::new(incarnation),
            since: Timestamp::from_unix_nanos(1_790_000_000_500_000_000),
            term: 5,
        };
        let description = ClusterDescription {
            identity: None,
            leader: None,
            leader_record: None,
            nodes: BTreeMap::from([
                (name("node-1"), node("node-1", 1, None)),
                (name("node-2"), node("node-2", 2, None)),
            ]),
            losses: BTreeMap::from([(name("node-2"), loss(2)), (name("node-3"), loss(3))]),
            records: BTreeMap::from([
                record("node-1", 1),
                record("node-2", 2),
                record("node-3", 3),
            ]),
            memory: BTreeMap::new(),
        };
        let lines = description.lines();
        let line_after = |header: &str| {
            let at = lines
                .iter()
                .position(|line| line == header)
                .expect("the node is described");
            let incarnation_line = at.checked_add(1).expect("a short description");
            lines
                .get(
                    incarnation_line
                        .checked_add(1)
                        .expect("a short description"),
                )
                .cloned()
        };
        assert_eq!(
            line_after("node: node-2"),
            Some(
                "  lost: incarnation 2 since 2026-09-21T14:13:20.500Z (leader term 5)".to_string()
            )
        );
        assert_eq!(
            line_after("node: node-3 (departed)"),
            Some(
                "  lost: incarnation 3 since 2026-09-21T14:13:20.500Z (leader term 5)".to_string()
            )
        );
        assert_eq!(
            lines
                .iter()
                .filter(|line| line.starts_with("  lost: "))
                .count(),
            2,
            "a node without a verdict shows none"
        );
    }

    #[test]
    fn node_capabilities_keep_departed_claims_and_only_current_live_claims_set_effective_bounds() {
        use std::num::NonZeroU64;

        use nervix_models::{ClusterNodeIdentity, NodeCapabilities};

        let claim = |node: &str, incarnation, relay, chunk| {
            let mut receive = nervix_interconnect::PeerReceiveSettings::default().bounds();
            receive.relay_batch_bytes = NonZeroU64::new(relay).expect("positive relay bound");
            receive.bulk_chunk_bytes = NonZeroU64::new(chunk).expect("positive chunk bound");
            NodeCapabilityRecord {
                operational: Default::default(),
                identity: ClusterNodeIdentity::new(
                    name(node),
                    ClusterNodeIncarnation::new(incarnation),
                ),
                capabilities: NodeCapabilities {
                    runtime: nervix_models::DataPlaneSettings::default().capabilities(),
                    shutdown: nervix_models::ShutdownSettings::default().capabilities(),
                    interconnect: nervix_interconnect::TransportSettings::default().capabilities(),
                    dns: nervix_arbitrary::Arbitrary::new(
                        &[],
                        nervix_arbitrary::Domain::Vocabulary,
                    )
                    .node_capability_record()
                    .capabilities
                    .dns,
                    node_database: nervix_arbitrary::Arbitrary::new(
                        &[],
                        nervix_arbitrary::Domain::Vocabulary,
                    )
                    .node_capability_record()
                    .capabilities
                    .node_database,
                    consensus_database: nervix_arbitrary::Arbitrary::new(
                        &[],
                        nervix_arbitrary::Domain::Vocabulary,
                    )
                    .node_capability_record()
                    .capabilities
                    .consensus_database,
                    consensus: nervix_arbitrary::Arbitrary::new(
                        &[],
                        nervix_arbitrary::Domain::Vocabulary,
                    )
                    .node_capability_record()
                    .capabilities
                    .consensus,
                    engines: nervix_arbitrary::Arbitrary::new(
                        &[],
                        nervix_arbitrary::Domain::Vocabulary,
                    )
                    .node_engine_capabilities(),
                    connector_host: nervix_arbitrary::Arbitrary::new(
                        &[],
                        nervix_arbitrary::Domain::Vocabulary,
                    )
                    .node_connector_host_capabilities(),
                    membership: nervix_arbitrary::Arbitrary::new(
                        &[],
                        nervix_arbitrary::Domain::Vocabulary,
                    )
                    .node_membership_capabilities(),
                    cpu_permits: nervix_models::CpuPermitCapabilities {
                        data_path: std::num::NonZeroU64::MIN,
                        password: std::num::NonZeroU64::MIN,
                        control: std::num::NonZeroU64::MIN,
                    },
                    data_memory: nervix_models::DataMemoryCapabilities {
                        data: std::num::NonZeroU64::MIN,
                        completion_extra: std::num::NonZeroU64::MIN,
                        transfer_extra: std::num::NonZeroU64::MIN,
                        emitting_extra: std::num::NonZeroU64::MIN,
                        quiesce_extra: std::num::NonZeroU64::MIN,
                    },
                    listeners: crate::application::listener_settings::ListenerSettings::default()
                        .bounds(),
                    cpu_count: None,
                    memory_bytes: NonZeroU64::new(8 << 30),
                    host_memory_bytes: NonZeroU64::new(64 << 30),
                    database_volume_bytes: 1 << 40,
                    receive,
                },
            }
        };
        let first = claim("node-1", 1, 2048, 16384);
        let second = claim("node-2", 2, 4096, 8192);
        let stale = claim("node-3", 2, 1, 1);
        let departed = claim("node-4", 4, 1, 1);
        let description = ClusterDescription {
            identity: None,
            leader: None,
            leader_record: None,
            nodes: BTreeMap::from([
                (name("node-1"), node("node-1", 1, None)),
                (name("node-2"), node("node-2", 2, None)),
                (name("node-3"), node("node-3", 3, None)),
            ]),
            losses: BTreeMap::new(),
            records: [first.clone(), second.clone(), stale, departed.clone()]
                .into_iter()
                .map(|claim| (claim.identity.node_id().clone(), committed(claim, 7, "")))
                .collect(),
            memory: BTreeMap::new(),
        };
        let lines = description.lines();
        assert!(lines.contains(&capability_line(&first)));
        assert!(capability_line(&first).contains(
            "node-cpu-count=unknown memory-bytes=8589934592 database-volume-bytes=1099511627776 "
        ));
        assert!(lines.contains(&"node: node-4 (departed)".to_string()));
        assert!(lines.contains(&capability_line(&departed)));
        assert!(lines.contains(&membership_line(&first)));
        assert!(lines.contains(&membership_line(&departed)));
        let mut configured = first.clone();
        configured.capabilities.membership = nervix_models::MembershipCapabilities {
            gossip_receive_queue_capacity: std::num::NonZeroU64::new(512).expect("positive"),
            gossip_tombstone_grace_period: Duration::from_secs(90),
        };
        assert_eq!(
            membership_line(&configured),
            "  membership: gossip-receive-queue-capacity=512 gossip-tombstone-grace-period=1m 30s"
        );
        let effective = first
            .capabilities
            .receive
            .intersection(second.capabilities.receive);
        assert_eq!(effective.relay_batch_bytes.get(), 2048);
        assert_eq!(effective.bulk_chunk_bytes.get(), 8192);
        assert!(lines.contains(&format!(
            "cluster-effective receive bounds: {}",
            bounds_line(effective)
        )));
        assert!(
            lines.iter().any(
                |line| line.starts_with("  capabilities: awaiting this incarnation; retained ")
            )
        );
    }

    #[test]
    fn each_node_prints_its_record_properties_and_tags_after_its_prerequisites() {
        use std::num::NonZeroU64;

        use nervix_models::{
            ClusterNodeIdentity, ExecutionProviders, GpuDevice, GpuDevices, GpuMemory, GpuUuid,
            NodeCapabilities, OnnxRuntime, UndetectedReason,
        };

        let identity = |node: &str, incarnation| {
            ClusterNodeIdentity::new(name(node), ClusterNodeIncarnation::new(incarnation))
        };
        let claim = |node: &str, incarnation| NodeCapabilityRecord {
            operational: Default::default(),
            identity: identity(node, incarnation),
            capabilities: NodeCapabilities {
                runtime: nervix_models::DataPlaneSettings::default().capabilities(),
                shutdown: nervix_models::ShutdownSettings::default().capabilities(),
                interconnect: nervix_interconnect::TransportSettings::default().capabilities(),
                dns: nervix_arbitrary::Arbitrary::new(&[], nervix_arbitrary::Domain::Vocabulary)
                    .node_capability_record()
                    .capabilities
                    .dns,
                node_database: nervix_arbitrary::Arbitrary::new(
                    &[],
                    nervix_arbitrary::Domain::Vocabulary,
                )
                .node_capability_record()
                .capabilities
                .node_database,
                consensus_database: nervix_arbitrary::Arbitrary::new(
                    &[],
                    nervix_arbitrary::Domain::Vocabulary,
                )
                .node_capability_record()
                .capabilities
                .consensus_database,
                consensus: nervix_arbitrary::Arbitrary::new(
                    &[],
                    nervix_arbitrary::Domain::Vocabulary,
                )
                .node_capability_record()
                .capabilities
                .consensus,
                engines: nervix_arbitrary::Arbitrary::new(
                    &[],
                    nervix_arbitrary::Domain::Vocabulary,
                )
                .node_engine_capabilities(),
                connector_host: nervix_arbitrary::Arbitrary::new(
                    &[],
                    nervix_arbitrary::Domain::Vocabulary,
                )
                .node_connector_host_capabilities(),
                membership: nervix_arbitrary::Arbitrary::new(
                    &[],
                    nervix_arbitrary::Domain::Vocabulary,
                )
                .node_membership_capabilities(),
                cpu_permits: nervix_models::CpuPermitCapabilities {
                    data_path: std::num::NonZeroU64::MIN,
                    password: std::num::NonZeroU64::MIN,
                    control: std::num::NonZeroU64::MIN,
                },
                data_memory: nervix_models::DataMemoryCapabilities {
                    data: std::num::NonZeroU64::MIN,
                    completion_extra: std::num::NonZeroU64::MIN,
                    transfer_extra: std::num::NonZeroU64::MIN,
                    emitting_extra: std::num::NonZeroU64::MIN,
                    quiesce_extra: std::num::NonZeroU64::MIN,
                },
                listeners: crate::application::listener_settings::ListenerSettings::default()
                    .bounds(),
                cpu_count: NonZeroU64::new(4),
                memory_bytes: NonZeroU64::new(8 << 30),
                host_memory_bytes: NonZeroU64::new(64 << 30),
                database_volume_bytes: 1 << 40,
                receive: nervix_interconnect::PeerReceiveSettings::default().bounds(),
            },
        };
        let text = |text: &str| PropertyText::new(text).expect("short printable text");
        let card = |uuid: &str, gibibytes: u64| GpuDevice {
            model: Detected::Value(text("Test GPU")),
            uuid: Detected::Value(GpuUuid::parse(uuid).expect("a GPU identifier")),
            memory: GpuMemory::Dedicated {
                bytes: Detected::Value(NonZeroU64::new(gibibytes << 30).expect("positive")),
            },
        };
        let mut gpu_node = committed(claim("node-2", 5), 42, "zone=eu,pool=gpu");
        gpu_node.record.properties = NodeProperties {
            architecture: text("x86_64"),
            cpu_model: Detected::Value(text("Test CPU")),
            gpus: GpuInventory::Devices {
                devices: GpuDevices::try_from(vec![
                    card("GPU-00000000-0000-0000-0000-00000000000a", 16),
                    GpuDevice {
                        model: Detected::Undetected(UndetectedReason::QueryFailed),
                        ..card("GPU-00000000-0000-0000-0000-00000000000b", 8)
                    },
                ])
                .expect("two devices"),
                driver: Detected::Value(text("550.54")),
            },
            onnx: OnnxRuntime {
                version: Detected::Value(text("1.30.0")),
                providers: Detected::Value(
                    ExecutionProviders::try_from(vec![
                        text("CUDAExecutionProvider"),
                        text("CPUExecutionProvider"),
                    ])
                    .expect("two providers"),
                ),
                cuda: CudaProviderRegistration::Registered,
            },
        };
        let description = ClusterDescription {
            identity: None,
            leader: Some(name("node-1")),
            leader_record: Some(record(250)),
            nodes: BTreeMap::from([
                (name("node-1"), node("node-1", 1, Some(record(250)))),
                (name("node-2"), node("node-2", 5, Some(record(250)))),
                (name("node-3"), node("node-3", 6, None)),
            ]),
            losses: BTreeMap::new(),
            records: BTreeMap::from([
                (name("node-1"), committed(claim("node-1", 1), 3, "")),
                (name("node-2"), gpu_node),
            ]),
            memory: BTreeMap::new(),
        };
        let lines = description.lines();
        let block = |node: &str| -> Vec<String> {
            let header = format!("node: {node}");
            let start = lines
                .iter()
                .position(|line| line.starts_with(&header))
                .expect("the node has a block");
            lines[start..]
                .iter()
                .skip(1)
                .take_while(|line| line.starts_with("  "))
                .cloned()
                .collect()
        };
        let gpu_block = block("node-2");
        let record_at = gpu_block
            .iter()
            .position(|line| line == "  record: revision 42 (incarnation 5)")
            .expect("the record names its revision and run");
        let prerequisites_at = gpu_block
            .iter()
            .position(|line| line.starts_with("  raft-heartbeat-interval: "))
            .expect("the prerequisites are printed");
        assert!(
            prerequisites_at < record_at,
            "the record follows the prerequisites"
        );
        assert_eq!(
            gpu_block[record_at..].to_vec(),
            vec![
                "  record: revision 42 (incarnation 5)",
                "  physical memory:",
                "    host: 68719476736",
                "    GPU-00000000-0000-0000-0000-00000000000a (Test GPU): 17179869184, room not \
                 measured",
                "    GPU-00000000-0000-0000-0000-00000000000b (model undetected: the library \
                 refused the query): 8589934592, room not measured",
                "  properties:",
                "    architecture: x86_64",
                "    cpu.model: Test CPU",
                "    gpu.count: 2",
                "    gpu.models: Test GPU, undetected (the library refused the query)",
                "    gpu.memory: 8589934592",
                "    gpu.driver: 550.54",
                "    onnx.version: 1.30.0",
                "    onnx.providers: CUDAExecutionProvider, CPUExecutionProvider",
                "    onnx.cuda: true",
                "    cuda.available: true",
                "  tags:",
                "    pool=gpu",
                "    zone=eu",
            ]
        );
        let cpu_block = block("node-1");
        assert!(cpu_block.contains(
            &"    gpu.count: 0 (undetected: the library that reports it did not load)".to_string()
        ));
        for expected in [
            "    onnx.version: 1.30.0",
            "    onnx.providers: undetected (the library refused the query)",
            "    onnx.cuda: false (the loaded ONNX Runtime has no CUDA execution provider)",
        ] {
            assert!(
                cpu_block.contains(&expected.to_string()),
                "{expected} in {cpu_block:?}"
            );
        }
        assert!(cpu_block.contains(&"    cuda.available: false".to_string()));
        assert!(cpu_block.contains(&"  tags: none".to_string()));
        let unannounced = block("node-3");
        assert!(unannounced.contains(&"  prerequisites: not published".to_string()));
        assert!(unannounced.contains(&"  record: not announced".to_string()));
    }

    #[test]
    fn a_node_whose_nvml_reports_no_device_has_no_gpu_and_names_no_driver() {
        use nervix_models::{OnnxRuntime, UndetectedReason};

        let properties = NodeProperties {
            architecture: PropertyText::new("x86_64").expect("short printable text"),
            cpu_model: Detected::Undetected(UndetectedReason::NotReported),
            gpus: GpuInventory::NoDevice,
            onnx: OnnxRuntime {
                version: Detected::Undetected(UndetectedReason::NotReported),
                providers: Detected::Undetected(UndetectedReason::NotReported),
                cuda: CudaProviderRegistration::NotInLibrary,
            },
        };
        let lines = property_lines(&properties);
        for expected in [
            "    gpu.count: 0",
            "    gpu.models: none",
            "    gpu.memory: none",
            "    gpu.driver: none",
            "    cuda.available: false",
        ] {
            assert!(
                lines.contains(&expected.to_string()),
                "{expected} in {lines:?}"
            );
        }
    }
}
