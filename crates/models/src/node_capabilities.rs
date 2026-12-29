//! The resolved capacity claim of one concrete node run.
//!
//! Layer: vocabulary.
//! - **Owns.** CPU, memory and database volume capacity, transport, membership, DNS, database,
//!   consensus, engine, connector host, operational and listener limits, peer receive bounds and the
//!   incarnation-bound claim the node record holds.
//! - **Depends on.** Node identities and serialization primitives.
//! - **Must not know.** Detection, consensus, transport or placement policy.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::{num::NonZeroU64, time::Duration};

use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use serde::{Deserialize, Serialize};

use crate::ClusterNodeIdentity;

/// The engine limits one node has resolved for its compiled programs and guests.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct EngineCapabilities {
    pub vm_inline_row_limit: u64,
    pub vm_regex_search_cache_bytes: NonZeroU64,
    pub vm_dynamic_pattern_cache_capacity: NonZeroU64,
    pub vm_pattern_sets_per_batch: NonZeroU64,
    pub wasm_stack_bytes: NonZeroU64,
    pub wasm_memory_reservation_bytes: u64,
    pub wasm_memory_guard_bytes: u64,
    pub wasm_memory_growth_reservation_bytes: u64,
    pub wasm_parallel_compilation: bool,
    /// How long one call of a compiled Roto UDF may run on this node before its batch fails.
    pub udf_watchdog: Duration,
}

/// Local host cadence and intake limits, independent of external client configuration.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct ConnectorHostCapabilities {
    pub retry_multiplier: std::num::NonZeroU32,
    pub retry_jitter_percent: u8,
    pub partition_topology_poll_interval: std::time::Duration,
    pub syslog_intake_queue_capacity: NonZeroU64,
    pub syslog_read_chunk_bytes: NonZeroU64,
}

/// The local gossip bounds of one run: what it queues from its peers and how long it keeps a
/// deleted key's tombstone. Neither is a prerequisite, so peers run beside any value.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct MembershipCapabilities {
    pub gossip_receive_queue_capacity: NonZeroU64,
    pub gossip_tombstone_grace_period: Duration,
}

/// Positive limits the receiver enforces. They bound work; they never change cluster acceptance.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct PeerReceiveBounds {
    pub relay_batch_bytes: NonZeroU64,
    pub relay_decoded_bytes: NonZeroU64,
    pub bulk_chunk_bytes: NonZeroU64,
    pub bulk_window_bytes: NonZeroU64,
}

impl PeerReceiveBounds {
    /// The common safe bound, retaining each receiver's independent dimensions.
    pub fn intersection(self, other: Self) -> Self {
        Self {
            relay_batch_bytes: self.relay_batch_bytes.min(other.relay_batch_bytes),
            relay_decoded_bytes: self.relay_decoded_bytes.min(other.relay_decoded_bytes),
            bulk_chunk_bytes: self.bulk_chunk_bytes.min(other.bulk_chunk_bytes),
            bulk_window_bytes: self.bulk_window_bytes.min(other.bulk_window_bytes),
        }
    }
}

/// The immutable transport capacity and deadline claim of one run.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct InterconnectCapabilities {
    pub reconnect_jitter_permille: u16,
    pub concurrent_handshakes: NonZeroU64,
    pub incoming_queue_capacity: NonZeroU64,
    pub stream_window_bytes: u32,
    pub connection_window_bytes: u32,
    pub connection_setup_timeout: Duration,
    pub reconnect_backoff: Duration,
    pub max_reconnect_backoff: Duration,
}

/// The selected resolver address families, carried as part of a node's local policy claim.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
    strum::Display,
    strum::EnumString,
)]
#[strum(serialize_all = "kebab-case")]
pub enum DnsAddressFamilies {
    DualStack,
    Ipv4,
    Ipv6,
}
/// The resolved local DNS policy.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct DnsCapabilities {
    pub cache_entries: u64,
    pub positive_max_ttl: Duration,
    pub negative_max_ttl: Duration,
    pub hook_lookup_budget: Duration,
    pub address_families: DnsAddressFamilies,
    pub trust_negative_answers: bool,
    pub concurrent_lookups: NonZeroU64,
}
/// Local consensus engine capacities and deadlines, as this run constructs them.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct ConsensusCapabilities {
    pub event_capacity: u64,
    pub append_batch_entries: u64,
    pub outstanding_append_batches: u64,
    pub outstanding_append_bytes: u64,
    pub append_idle_bound: Duration,
    pub snapshot_transfer_timeout: Duration,
    pub membership_mutation_timeout: Duration,
    pub retention_admission_timeout: Duration,
    pub purge_batch_entries: u64,
    pub api_channel_capacity: u64,
    pub notification_channel_capacity: u64,
    pub state_machine_channel_capacity: u64,
    pub api_batch_capacity: u64,
    pub snapshot_chunk_bytes: u64,
    pub replication_backoff: Duration,
    pub replication_backoff_maximum: Duration,
    pub membership_step_down_delay: Duration,
    pub replication_lag_threshold: u64,
}

/// How many jobs of each kind of CPU work that cannot yield one node runs at once: the permits of its
/// data-path, password and control semaphores.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct CpuPermitCapabilities {
    /// Data-plane and interconnect work, operator code included.
    pub data_path: NonZeroU64,
    /// Password hashing and verification.
    pub password: NonZeroU64,
    /// Heavy control-plane work, such as compiling for a statement.
    pub control: NonZeroU64,
}

/// How much of one node's total of the memory its graphs hold they may hold: Data, the limit for
/// every request without an extra, and the room each of the four extras gives its kind of work this
/// node has accepted beyond it.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct DataMemoryCapabilities {
    /// Data, in bytes.
    pub data: NonZeroU64,
    /// The Data Completion Extra, which lets accepted work finish.
    pub completion_extra: NonZeroU64,
    /// The Transfer Extra, which covers transfer bytes on both nodes.
    pub transfer_extra: NonZeroU64,
    /// The Emitting Extra, which supports sends to external systems.
    pub emitting_extra: NonZeroU64,
    /// The Quiesce Extra, which lets a quiesce drain and keep what it holds.
    pub quiesce_extra: NonZeroU64,
}

/// What one node can carry. Unknown host measurements stay explicit.
///
/// This is also the sealed class of node-local capacity settings. Further sizing derivations
/// belong here and receive their policy inputs explicitly.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct NodeCapabilities {
    pub runtime: crate::DataPlaneCapabilities,
    pub shutdown: ShutdownCapabilities,
    pub engines: EngineCapabilities,
    pub connector_host: ConnectorHostCapabilities,
    pub membership: MembershipCapabilities,
    pub cpu_permits: CpuPermitCapabilities,
    pub data_memory: DataMemoryCapabilities,
    pub cpu_count: Option<NonZeroU64>,
    /// The memory the node may use, whether its operator set it or the operating system limits it.
    pub memory_bytes: Option<NonZeroU64>,
    /// The RAM of the server the node runs on, measured when this run started, whatever limits the
    /// node's share of it.
    pub host_memory_bytes: Option<NonZeroU64>,
    /// The total size of the volume that holds the node's database directory, measured when this
    /// run started. Every committed resource byte quota must fit it.
    pub database_volume_bytes: u64,
    pub receive: PeerReceiveBounds,
    pub interconnect: InterconnectCapabilities,
    pub dns: DnsCapabilities,
    pub node_database: crate::DatabaseCapabilities,
    pub consensus_database: crate::DatabaseCapabilities,
    pub consensus: ConsensusCapabilities,
    pub listeners: crate::ListenerBounds,
}

impl NodeCapabilities {
    /// The limits a peer may use for this receiver after its claim commits.
    pub const fn peer_receive_bounds(&self) -> PeerReceiveBounds {
        self.receive
    }
}

/// The capacity claim of one node run: who the run is and what it can carry. Peers adopt its receive
/// bounds; the [node record](crate::NodeRecord) holds it beside the run's properties and tags.
#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Archive, RkyvSerialize, RkyvDeserialize,
)]
pub struct NodeCapabilityRecord {
    pub identity: ClusterNodeIdentity,
    pub capabilities: NodeCapabilities,
    pub operational: nervix_primitives::sync::StdArc<crate::NodeOperationalCapabilities>,
}

/// The lifecycle budget one node run promises before terminal teardown.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    Archive,
    RkyvSerialize,
    RkyvDeserialize,
)]
pub struct ShutdownCapabilities {
    pub shutdown_timeout: Duration,
    pub fatal_shutdown_timeout: Duration,
    pub task_grace_period: Duration,
}
