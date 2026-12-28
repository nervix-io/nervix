//! The vocabulary records the control plane stores beside its Models: domains with their clock
//! mappings and authority, domain schedules, the resource catalog, and the identities of cluster
//! nodes, commands and uploads.
//!
//! Each value is built through the constructors and transitions production uses, so a storage
//! property compares what a node actually writes. A name that keys a stored record is drawn from
//! the whole name rule, delimiter-only spellings included, because a stored key holds it as text.

use std::{
    collections::{BTreeMap, BTreeSet},
    convert::Infallible,
};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    BranchKeyFingerprint, ClusterNodeIdentity, ClusterNodeIncarnation, ClusterNodeName,
    ClusterStatus, CommandExecutionReference, DiscardedWork, DiscardedWorkKind,
    DomainClockAuthority, DomainClockAuthorityRevision, DomainClockState, DomainConfig, DomainName,
    DomainPace, DomainStartPoint, DomainState, DomainStatus, DomainStop, DomainStopCause,
    DomainStopEnding, DomainStopReport, DomainStopping, DropReport, EndedMove, EndedMoveUnit,
    LicensingStopReason, Model, ModelName, MoveConclusion, MoveId, MoveKind, MovePhase, MoveWrite,
    NodeGraphs, NodeRef, NodeRun, NodeSchedule, NodeStopReport, NodeUnitRef, OperatorStopRequest,
    OwnershipStateComponent, OwnershipStateRecoveryOutcome, OwnershipStateReset,
    OwnershipStateResetCause, OwnershipTransition, PartitionSync, PartitionSyncOutcome,
    PlacementGroup, RecordGeneration, RecordedMove, RefusedGraphs, RequestedResourceVersion,
    ResolvedParametrization, ResourceId, ResourceNodeState, ResourceNodeStatus, ResourceReplicaKey,
    ResourceUpload, ResourceUploadIdentity, ResourceUploadKey, ResourceUploadState,
    ResourceVersion, RestoreStateAuthority, ScheduledDomain, SchemaFingerprint, StopCutKind,
    StopCuts, StopEnding, StopReport, StopRequestId, SyncCancellation, SyncDomain, SyncEnding,
    SyncFailure, SyncLevel, SyncReplicas, SyncReport, SyncTarget, SyncWait, SyncedPartition,
    Timestamp, UnitMove, WaitLimit, WasmSavedStateRejection, WasmStateRecoveryAdmission,
    WasmStateRecoveryOutcome, WasmStateResetPhase, WasmStateResetReason, WasmStateResetScope,
};

use crate::Arbitrary;

/// How many entries a generated collection of stored records holds at most.
const RECORDS: usize = 3;

/// The most partitions the parametrizer of a generated scheduled node declares. A schedule holds
/// one unit per partition, so a small bound keeps a generated schedule small while still covering a
/// single partition and several.
const SCHEDULED_PARTITIONS: u16 = 4;

/// The characters a command execution reference or a resource upload identity holds, case kept.
const IDENTITY_CHARACTERS: &[u8] =
    b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-";

/// The longest command execution reference or resource upload identity, in bytes.
const IDENTITY_BYTES: u64 = 128;

/// The characters a generated tag key starts with.
const TAG_KEY_LEADING: &[u8] = b"abcdefghijklmnopqrstuvwxyz0123456789";

/// The characters a generated tag key holds after its first.
const TAG_KEY_CHARACTERS: &[u8] = b"abcdefghijklmnopqrstuvwxyz0123456789._-";

/// Printable characters of one through four bytes, with the separators a tag's command-line
/// form uses.
const PRINTABLE_CHARACTERS: [char; 16] = [
    'a', 'Z', '0', ' ', '.', '-', '_', '=', ',', '/', ':', 'é', '中', '🎉', 'ß', '"',
];

/// Nanoseconds in one millisecond, the unit a UUIDv7 retry identity records its issue time in.
const NANOS_PER_MILLISECOND: u64 = 1_000_000;

/// The latest millisecond a UUIDv7 retry identity may carry while its issue time still fits the
/// signed Unix-nanosecond timestamp it is read back as.
const LATEST_RETRY_MILLISECOND: u64 = i64::MAX.unsigned_abs() / NANOS_PER_MILLISECOND;

/// The random bits below a UUIDv7's version nibble.
const UUID_RANDOM_A: u64 = 0x0fff;

/// The random bits below a UUIDv7's variant bits.
const UUID_RANDOM_B: u64 = 0x3fff_ffff_ffff_ffff;

impl Arbitrary<'_> {
    /// Current engine capabilities, with addressable positive counts, explicit local derivations
    /// and a positive UDF watchdog across the whole duration range.
    pub fn node_engine_capabilities(&mut self) -> nervix_models::EngineCapabilities {
        let inline = self.entropy.boundary_biased(0..=u64::MAX);
        let reservation = self.entropy.boundary_biased(0..=u64::MAX);
        let guard = self.entropy.boundary_biased(0..=u64::MAX);
        let growth_reservation = self.entropy.boundary_biased(0..=u64::MAX);
        let watchdog_seconds = self.entropy.boundary_biased(0..=u64::MAX);
        let watchdog_nanos = self.entropy.boundary_biased(0..=999_999_999);
        let watchdog_nanos = if watchdog_seconds == 0 {
            watchdog_nanos.max(1)
        } else {
            watchdog_nanos
        };
        let udf_watchdog = std::time::Duration::new(
            watchdog_seconds,
            u32::try_from(watchdog_nanos).assured("subsecond nanoseconds fit u32"),
        );
        let mut positive = || {
            std::num::NonZeroU64::new(self.entropy.boundary_biased(1..=u64::MAX))
                .assured("generated capacities are positive")
        };
        nervix_models::EngineCapabilities {
            vm_inline_row_limit: inline,
            vm_regex_search_cache_bytes: positive(),
            vm_dynamic_pattern_cache_capacity: positive(),
            vm_pattern_sets_per_batch: positive(),
            wasm_stack_bytes: positive(),
            wasm_memory_reservation_bytes: reservation,
            wasm_memory_guard_bytes: guard,
            wasm_memory_growth_reservation_bytes: growth_reservation,
            wasm_parallel_compilation: false,
            udf_watchdog,
        }
    }

    /// Current local connector capabilities; broker-dependent choices remain outside the record.
    pub fn node_connector_host_capabilities(&mut self) -> nervix_models::ConnectorHostCapabilities {
        let multiplier = std::num::NonZeroU32::new(
            u32::try_from(self.entropy.boundary_biased(1..=u64::from(u32::MAX)))
                .assured("the generated multiplier fits u32"),
        )
        .assured("the multiplier is positive");
        let jitter =
            u8::try_from(self.entropy.boundary_biased(0..=100)).assured("a percentage fits u8");
        let mut duration = || {
            let seconds = self.entropy.boundary_biased(0..=u64::from(u32::MAX));
            let nanos = self.entropy.boundary_biased(0..=999_999_999);
            let nanos = if seconds == 0 { nanos.max(1) } else { nanos };
            std::time::Duration::new(
                seconds,
                u32::try_from(nanos).assured("subsecond nanoseconds fit u32"),
            )
        };
        let topology_poll = duration();
        let mut positive = || {
            std::num::NonZeroU64::new(self.entropy.boundary_biased(1..=65_536))
                .assured("bounded intake capacities fit native channel and address limits")
        };
        nervix_models::ConnectorHostCapabilities {
            retry_multiplier: multiplier,
            retry_jitter_percent: jitter,
            partition_topology_poll_interval: topology_poll,
            syslog_intake_queue_capacity: positive(),
            syslog_read_chunk_bytes: positive(),
        }
    }

    /// Current local gossip capabilities: a positive receive queue within native channel limits
    /// and a positive tombstone grace of at most `u32::MAX` whole seconds.
    /// A complete current CPU permit claim: every semaphore has at least one permit, with the
    /// record's full positive range.
    pub fn node_cpu_permit_capabilities(&mut self) -> nervix_models::CpuPermitCapabilities {
        let mut permits = || {
            std::num::NonZeroU64::new(self.entropy.boundary_biased(1..=u64::MAX))
                .assured("the generated permit count is positive")
        };
        nervix_models::CpuPermitCapabilities {
            data_path: permits(),
            password: permits(),
            control: permits(),
        }
    }

    /// A complete current Data claim: Data and every extra positive, with the record's full positive
    /// range.
    pub fn node_data_memory_capabilities(&mut self) -> nervix_models::DataMemoryCapabilities {
        let mut bytes = || {
            std::num::NonZeroU64::new(self.entropy.boundary_biased(1..=u64::MAX))
                .assured("the generated size is positive")
        };
        nervix_models::DataMemoryCapabilities {
            data: bytes(),
            completion_extra: bytes(),
            transfer_extra: bytes(),
            emitting_extra: bytes(),
            quiesce_extra: bytes(),
        }
    }

    pub fn node_membership_capabilities(&mut self) -> nervix_models::MembershipCapabilities {
        let queue = std::num::NonZeroU64::new(self.entropy.boundary_biased(1..=65_536))
            .assured("the generated gossip queue is positive");
        let seconds = self.entropy.boundary_biased(0..=u64::from(u32::MAX));
        let nanos = self.entropy.boundary_biased(0..=999_999_999);
        let nanos = if seconds == 0 { nanos.max(1) } else { nanos };
        let grace = std::time::Duration::new(
            seconds,
            u32::try_from(nanos).assured("subsecond nanoseconds fit u32"),
        );
        nervix_models::MembershipCapabilities {
            gossip_receive_queue_capacity: queue,
            gossip_tombstone_grace_period: grace,
        }
    }

    /// A complete current listener claim, with bounded positive values and durations.
    pub fn listener_bounds(&mut self) -> nervix_models::ListenerBounds {
        nervix_models::ListenerBounds {
            max_connections: std::num::NonZeroU32::new(
                u32::try_from(self.entropy.between(1..=1024)).assured(
                    "the listener generator restricts counts to 1..=1024 or retries to 1..=127",
                ),
            )
            .assured("the listener generator restricts this quantity to a positive range"),
            buffer_bytes: std::num::NonZeroU64::new(self.entropy.between(8192..=67108864))
                .assured("the listener generator restricts this quantity to a positive range"),
            header_bytes: std::num::NonZeroU64::new(self.entropy.between(8192..=67108864))
                .assured("the listener generator restricts this quantity to a positive range"),
            max_headers: std::num::NonZeroU32::new(
                u32::try_from(self.entropy.between(1..=4096))
                    .assured("the listener generator restricts header counts to 1..=4096"),
            )
            .assured("the listener generator restricts this quantity to a positive range"),
            header_timeout: std::time::Duration::from_secs(self.entropy.between(1..=120)),
            tls_timeout: std::time::Duration::from_secs(self.entropy.between(1..=120)),
            idle_timeout: std::time::Duration::from_secs(self.entropy.between(1..=120)),
            accept_retry_delay: std::time::Duration::from_secs(self.entropy.between(1..=120)),
            http_keepalive: self.entropy.flag(),
            http_body_bytes: std::num::NonZeroU64::new(self.entropy.between(8192..=67108864))
                .assured("the listener generator restricts this quantity to a positive range"),
            http_body_copy_bytes: std::num::NonZeroU64::new(self.entropy.between(1..=67108864))
                .assured("the listener generator restricts this quantity to a positive range"),
            http_body_timeout: std::time::Duration::from_secs(self.entropy.between(1..=120)),
            http_refusal_drain_timeout: std::time::Duration::from_secs(
                self.entropy.between(1..=120),
            ),
            websocket_message_bytes: std::num::NonZeroU64::new(
                self.entropy.between(8192..=67108864),
            )
            .assured("the listener generator restricts this quantity to a positive range"),
            websocket_frame_bytes: std::num::NonZeroU64::new(self.entropy.between(8192..=67108864))
                .assured("the listener generator restricts this quantity to a positive range"),
            websocket_write_buffer_bytes: std::num::NonZeroU64::new(
                self.entropy.between(1..=67108864),
            )
            .assured("the listener generator restricts this quantity to a positive range"),
            grpc_header_bytes: std::num::NonZeroU64::new(self.entropy.between(8192..=67108864))
                .assured("the listener generator restricts this quantity to a positive range"),
            grpc_concurrency: std::num::NonZeroU32::new(
                u32::try_from(self.entropy.between(1..=1024)).assured(
                    "the listener generator restricts counts to 1..=1024 or retries to 1..=127",
                ),
            )
            .assured("the listener generator restricts this quantity to a positive range"),
            grpc_request_timeout: std::time::Duration::from_secs(self.entropy.between(1..=120)),
            grpc_max_streams: std::num::NonZeroU32::new(
                u32::try_from(self.entropy.between(1..=1024)).assured(
                    "the listener generator restricts counts to 1..=1024 or retries to 1..=127",
                ),
            )
            .assured("the listener generator restricts this quantity to a positive range"),
            // Every window HTTP/2 can advertise; a connection's starts at RFC 9113's 65,535.
            grpc_stream_window_bytes: std::num::NonZeroU64::new(
                self.entropy.boundary_biased(1..=2_147_483_647),
            )
            .assured("the listener generator restricts this quantity to a positive range"),
            grpc_connection_window_bytes: std::num::NonZeroU64::new(
                self.entropy.boundary_biased(65_535..=2_147_483_647),
            )
            .assured("the listener generator restricts this quantity to a positive range"),
            grpc_send_buffer_bytes: std::num::NonZeroU64::new(
                self.entropy.boundary_biased(1..=u64::from(u32::MAX)),
            )
            .assured("the listener generator restricts this quantity to a positive range"),
            grpc_max_pending_reset_streams: std::num::NonZeroU32::new(
                u32::try_from(self.entropy.between(1..=1024))
                    .assured("the listener generator restricts reset counts to 1..=1024"),
            )
            .assured("the listener generator restricts this quantity to a positive range"),
            grpc_max_error_reset_streams: std::num::NonZeroU32::new(
                u32::try_from(self.entropy.between(1..=65536))
                    .assured("the listener generator restricts reset counts to 1..=65536"),
            )
            .assured("the listener generator restricts this quantity to a positive range"),
            grpc_remembered_reset_streams: std::num::NonZeroU32::new(
                u32::try_from(self.entropy.between(1..=65536))
                    .assured("the listener generator restricts reset counts to 1..=65536"),
            )
            .assured("the listener generator restricts this quantity to a positive range"),
            grpc_reset_stream_duration: std::time::Duration::from_millis(
                self.entropy.between(1..=120_000),
            ),
            grpc_data_frame_budget_permille: std::num::NonZeroU32::new(
                u32::try_from(self.entropy.boundary_biased(1..=u64::from(u32::MAX)))
                    .assured("the listener generator restricts permilles to positive u32 values"),
            )
            .assured("the listener generator restricts this quantity to a positive range"),
            grpc_max_empty_data_frames: std::num::NonZeroU32::new(
                u32::try_from(self.entropy.between(1..=65536))
                    .assured("the listener generator restricts frame counts to 1..=65536"),
            )
            .assured("the listener generator restricts this quantity to a positive range"),
            grpc_keepalive_interval: std::time::Duration::from_secs(self.entropy.between(1..=120)),
            grpc_keepalive_timeout: std::time::Duration::from_secs(self.entropy.between(1..=120)),
            tcp_keepalive_time: std::time::Duration::from_secs(self.entropy.between(1..=120)),
            tcp_keepalive_interval: std::time::Duration::from_secs(self.entropy.between(1..=120)),
            tcp_keepalive_retries: std::num::NonZeroU32::new(
                u32::try_from(self.entropy.between(1..=127)).assured(
                    "the listener generator restricts counts to 1..=1024 or retries to 1..=127",
                ),
            )
            .assured("the listener generator restricts this quantity to a positive range"),
        }
    }

    /// A current incarnation-bound capacity claim, including unknown host measurements.
    pub fn node_capability_record(&mut self) -> nervix_models::NodeCapabilityRecord {
        use std::num::NonZeroU64;
        let cpu = if self.entropy.flag() {
            NonZeroU64::new(self.entropy.boundary_biased(1..=u64::MAX))
        } else {
            None
        };
        let memory = if self.entropy.flag() {
            NonZeroU64::new(self.entropy.boundary_biased(1..=u64::MAX))
        } else {
            None
        };
        let reconnect_jitter_permille =
            u16::try_from(self.entropy.up_to(1000)).verified("generated permille fits u16");
        let mut positive = || {
            NonZeroU64::new(self.entropy.boundary_biased(1..=u64::MAX))
                .assured("the generated count is positive")
        };
        let receive = nervix_models::PeerReceiveBounds {
            relay_batch_bytes: positive(),
            relay_decoded_bytes: positive(),
            bulk_chunk_bytes: positive(),
            bulk_window_bytes: positive(),
        };
        let interconnect = nervix_models::InterconnectCapabilities {
            reconnect_jitter_permille,
            concurrent_handshakes: positive(),
            incoming_queue_capacity: positive(),
            stream_window_bytes: u32::try_from(self.entropy.up_to(u64::from(u32::MAX)))
                .verified("the generated value fits u32"),
            connection_window_bytes: u32::try_from(self.entropy.up_to(u64::from(u32::MAX)))
                .verified("the generated value fits u32"),
            connection_setup_timeout: std::time::Duration::new(
                self.entropy.any_u64(),
                u32::try_from(self.entropy.up_to(u64::from(u32::MAX)))
                    .verified("the generated value fits u32")
                    % 1_000_000_000,
            ),
            reconnect_backoff: std::time::Duration::new(
                self.entropy.any_u64(),
                u32::try_from(self.entropy.up_to(u64::from(u32::MAX)))
                    .verified("the generated value fits u32")
                    % 1_000_000_000,
            ),
            max_reconnect_backoff: std::time::Duration::new(
                self.entropy.any_u64(),
                u32::try_from(self.entropy.up_to(u64::from(u32::MAX)))
                    .verified("the generated value fits u32")
                    % 1_000_000_000,
            ),
        };
        let database = nervix_models::DatabaseCapabilities {
            cache_bytes: self.entropy.any_u64(),
            journal_bytes: self.entropy.any_u64(),
            workers: NonZeroU64::new(self.entropy.boundary_biased(1..=u64::MAX))
                .assured("generated workers are positive"),
            max_open_files: NonZeroU64::new(self.entropy.boundary_biased(1..=u64::MAX))
                .assured("generated open-file limits are positive"),
        };
        let consensus_database = nervix_models::DatabaseCapabilities {
            cache_bytes: self.entropy.any_u64(),
            journal_bytes: self.entropy.any_u64(),
            workers: NonZeroU64::new(self.entropy.boundary_biased(1..=u64::MAX))
                .assured("generated workers are positive"),
            max_open_files: NonZeroU64::new(self.entropy.boundary_biased(1..=u64::MAX))
                .assured("generated open-file limits are positive"),
        };
        let dns = nervix_models::DnsCapabilities {
            cache_entries: self.entropy.any_u64(),
            positive_max_ttl: std::time::Duration::new(
                self.entropy.any_u64(),
                u32::try_from(self.entropy.up_to(999_999_999))
                    .verified("generated subsecond nanos fit u32"),
            ),
            negative_max_ttl: std::time::Duration::new(
                self.entropy.any_u64(),
                u32::try_from(self.entropy.up_to(999_999_999))
                    .verified("generated subsecond nanos fit u32"),
            ),
            hook_lookup_budget: std::time::Duration::new(
                self.entropy.any_u64(),
                u32::try_from(self.entropy.up_to(999_999_999))
                    .verified("generated subsecond nanos fit u32"),
            ),
            address_families: self.entropy.pick([
                nervix_models::DnsAddressFamilies::DualStack,
                nervix_models::DnsAddressFamilies::Ipv4,
                nervix_models::DnsAddressFamilies::Ipv6,
            ]),
            trust_negative_answers: self.entropy.flag(),
            concurrent_lookups: NonZeroU64::new(self.entropy.boundary_biased(1..=u64::MAX))
                .assured("generated concurrency is positive"),
        };
        let consensus = nervix_models::ConsensusCapabilities {
            event_capacity: self.entropy.any_u64(),
            append_batch_entries: self.entropy.any_u64(),
            outstanding_append_batches: self.entropy.any_u64(),
            outstanding_append_bytes: self.entropy.any_u64(),
            append_idle_bound: std::time::Duration::new(
                self.entropy.any_u64(),
                u32::try_from(self.entropy.up_to(999_999_999))
                    .verified("generated subsecond nanos fit u32"),
            ),
            snapshot_transfer_timeout: std::time::Duration::new(
                self.entropy.any_u64(),
                u32::try_from(self.entropy.up_to(999_999_999))
                    .verified("generated subsecond nanos fit u32"),
            ),
            membership_mutation_timeout: std::time::Duration::new(
                self.entropy.any_u64(),
                u32::try_from(self.entropy.up_to(999_999_999))
                    .verified("generated subsecond nanos fit u32"),
            ),
            retention_admission_timeout: std::time::Duration::new(
                self.entropy.any_u64(),
                u32::try_from(self.entropy.up_to(999_999_999))
                    .verified("generated subsecond nanos fit u32"),
            ),
            purge_batch_entries: self.entropy.any_u64(),
            api_channel_capacity: self.entropy.any_u64(),
            notification_channel_capacity: self.entropy.any_u64(),
            state_machine_channel_capacity: self.entropy.any_u64(),
            api_batch_capacity: self.entropy.any_u64(),
            snapshot_chunk_bytes: self.entropy.any_u64(),
            replication_backoff: std::time::Duration::new(
                self.entropy.any_u64(),
                u32::try_from(self.entropy.up_to(999_999_999))
                    .verified("generated subsecond nanos fit u32"),
            ),
            replication_backoff_maximum: std::time::Duration::new(
                self.entropy.any_u64(),
                u32::try_from(self.entropy.up_to(999_999_999))
                    .verified("generated subsecond nanos fit u32"),
            ),
            membership_step_down_delay: std::time::Duration::new(
                self.entropy.any_u64(),
                u32::try_from(self.entropy.up_to(999_999_999))
                    .verified("generated subsecond nanos fit u32"),
            ),
            replication_lag_threshold: self.entropy.any_u64(),
        };
        let mut record = nervix_models::NodeCapabilityRecord {
            operational: nervix_primitives::sync::StdArc::new(
                self.entropy.node_operational_capabilities(),
            ),
            identity: self.node_identity(),
            capabilities: nervix_models::NodeCapabilities {
                runtime: self.node_data_plane_capabilities(),
                shutdown: nervix_models::ShutdownSettings::default().capabilities(),
                interconnect,
                dns,
                node_database: database,
                consensus_database,
                consensus,
                engines: self.node_engine_capabilities(),
                connector_host: self.node_connector_host_capabilities(),
                membership: self.node_membership_capabilities(),
                cpu_permits: self.node_cpu_permit_capabilities(),
                data_memory: self.node_data_memory_capabilities(),
                cpu_count: cpu,
                memory_bytes: memory,
                receive,
                listeners: self.listener_bounds(),
                database_volume_bytes: self.entropy.boundary_biased(0..=u64::MAX),
                host_memory_bytes: None,
            },
        };
        // Keep every earlier capacity in the same place in the input.
        record.capabilities.shutdown.fatal_shutdown_timeout = self.physical_duration();
        record.capabilities.host_memory_bytes = self.entropy.flag().then(|| self.positive_u64());
        record
    }

    /// A current node record: a capacity claim, detected properties of every outcome and tags.
    pub fn node_record(&mut self) -> nervix_models::NodeRecord {
        nervix_models::NodeRecord {
            claim: self.node_capability_record(),
            properties: self.node_properties(),
            tags: self.node_tags(),
        }
    }

    /// A node record as consensus committed it, at any revision.
    pub fn committed_node_record(&mut self) -> nervix_models::CommittedNodeRecord {
        nervix_models::CommittedNodeRecord {
            revision: self.entropy.any_u64(),
            record: self.node_record(),
        }
    }

    /// A verdict that a node's run is lost, recorded at any time under any term.
    pub fn node_loss(&mut self) -> nervix_models::NodeLoss {
        nervix_models::NodeLoss {
            incarnation: self.incarnation(),
            since: self.timestamp(),
            term: self.entropy.any_u64(),
        }
    }

    /// What a node's graphs hold: any total, and a line of any byte count for every kind of holder
    /// in report order or for some of them in any order, as a peer of another revision may list.
    pub fn held_memory_report(&mut self) -> nervix_models::HeldMemoryReport {
        let mut lines = Vec::new();
        for holder in nervix_models::HeldMemoryHolder::ALL {
            if self.entropy.flag() {
                lines.push(nervix_models::HeldMemoryLine {
                    holder,
                    bytes: self.entropy.any_u64(),
                });
            }
        }
        if self.entropy.flag() {
            lines.reverse();
        }
        nervix_models::HeldMemoryReport {
            total_bytes: self.entropy.any_u64(),
            lines,
        }
    }

    /// An optional resident reading with both byte counts across their full wire width.
    pub fn resident_state_memory(&mut self) -> Option<nervix_models::ResidentStateMemory> {
        self.entropy
            .flag()
            .then(|| nervix_models::ResidentStateMemory {
                private_bytes: self.entropy.any_u64(),
                shared_input_bytes: self.entropy.any_u64(),
            })
    }

    /// What an inspection shows of a live node's memory: a reading of its current run, or why there
    /// is none.
    pub fn inspected_node_memory(&mut self) -> nervix_models::InspectedNodeMemory {
        if self.entropy.flag() {
            nervix_models::InspectedNodeMemory::Reported(self.node_memory_reading())
        } else {
            nervix_models::InspectedNodeMemory::Unavailable {
                reason: self.string(),
            }
        }
    }

    /// One reading of a node's memory, with every figure across its full width and each missing
    /// figure for any reason, whether or not the figures agree with one another.
    pub fn node_memory_reading(&mut self) -> nervix_models::NodeMemoryReading {
        let held = self.held_memory_report();
        let data_limit_bytes = self.positive_u64();
        let available_ram_bytes = self.measured(|arbitrary| arbitrary.entropy.any_u64());
        let control_groups = self.measured(|arbitrary| {
            let count = arbitrary.entropy.count(RECORDS);
            let mut groups = Vec::new();
            for _ in 0..count {
                groups.push(arbitrary.control_group_memory());
            }
            groups
        });
        nervix_models::NodeMemoryReading {
            incarnation: self.incarnation(),
            observed_at: self.timestamp(),
            held,
            data_limit_bytes,
            available_ram_bytes,
            control_groups,
        }
    }

    fn control_group_memory(&mut self) -> nervix_models::ControlGroupMemory {
        nervix_models::ControlGroupMemory {
            group: nervix_models::ControlGroup {
                hierarchy: self.entropy.pick([
                    nervix_models::ControlGroupHierarchy::Unified,
                    nervix_models::ControlGroupHierarchy::MemoryController,
                ]),
                path: self.string(),
            },
            limit_bytes: self.measured(|arbitrary| arbitrary.entropy.any_u64()),
            used_bytes: self.measured(|arbitrary| arbitrary.entropy.any_u64()),
            file_cache_bytes: self.measured(|arbitrary| arbitrary.entropy.any_u64()),
        }
    }

    fn measured<T>(&mut self, value: impl FnOnce(&mut Self) -> T) -> nervix_models::Measured<T> {
        if self.entropy.flag() {
            return nervix_models::Measured::Value(value(self));
        }
        nervix_models::Measured::Unmeasured(self.entropy.pick([
            nervix_models::UnmeasuredReason::NotReported,
            nervix_models::UnmeasuredReason::Unreadable,
            nervix_models::UnmeasuredReason::NotUnderstood,
            nervix_models::UnmeasuredReason::NotTaken,
        ]))
    }

    /// Operator tags: none, a few, or as many as a node holds, with keys and values drawn up to
    /// their byte bounds.
    pub fn node_tags(&mut self) -> nervix_models::NodeTags {
        let count = if self.entropy.flag() {
            self.entropy.count(RECORDS)
        } else {
            nervix_models::MAX_NODE_TAGS
        };
        let mut tags = std::collections::BTreeMap::new();
        for _ in 0..count {
            let key = self.tag_key();
            let value = self.tag_value(&key);
            tags.insert(key, value);
        }
        nervix_models::NodeTags::try_from(tags)
            .verified("each generated tag follows the tag rules and their count stays in bound")
    }

    /// A tag key: a leading lower-case letter or digit, then any of the key alphabet, from one
    /// byte through the key bound.
    pub fn tag_key(&mut self) -> nervix_models::TagKey {
        let max = u64::try_from(nervix_models::MAX_TAG_KEY_BYTES).assured("a small bound fits u64");
        let length = self.entropy.boundary_biased(1..=max);
        let mut key = String::new();
        key.push(self.table_character(TAG_KEY_LEADING));
        for _ in 1..length {
            key.push(self.table_character(TAG_KEY_CHARACTERS));
        }
        nervix_models::TagKey::parse(&key).verified("the key is drawn from the key alphabet")
    }

    /// The value of the tag keyed `key`: printable text without a comma, from one byte through
    /// the value bound.
    pub fn tag_value(&mut self, key: &nervix_models::TagKey) -> nervix_models::TagValue {
        let text = self.printable_text(nervix_models::MAX_TAG_VALUE_BYTES, &[',']);
        nervix_models::TagValue::parse(key, &text)
            .verified("printable text without a comma within the bound is a tag value")
    }

    /// Detected properties, each drawn across every detected and undetected outcome.
    pub fn node_properties(&mut self) -> nervix_models::NodeProperties {
        nervix_models::NodeProperties {
            architecture: self.property_text(),
            cpu_model: self.detected(|arbitrary| arbitrary.property_text()),
            gpus: self.gpu_inventory(),
            onnx: self.onnx_runtime(),
        }
    }

    fn gpu_inventory(&mut self) -> nervix_models::GpuInventory {
        match self.entropy.up_to(2) {
            0 => {
                let count = self.entropy.boundary_biased(
                    1..=u64::try_from(nervix_models::MAX_PROPERTY_LIST_ITEMS)
                        .assured("a small bound fits u64"),
                );
                let mut devices = Vec::new();
                for _ in 0..count {
                    devices.push(nervix_models::GpuDevice {
                        model: self.detected(|arbitrary| arbitrary.property_text()),
                        uuid: self.detected(Self::gpu_uuid),
                        memory: self.gpu_memory(),
                    });
                }
                nervix_models::GpuInventory::Devices {
                    devices: nervix_models::GpuDevices::try_from(devices)
                        .verified("one through the list bound of devices"),
                    driver: self.detected(|arbitrary| arbitrary.property_text()),
                }
            }
            1 => nervix_models::GpuInventory::NoDevice,
            _ => nervix_models::GpuInventory::Undetected(self.undetected_reason()),
        }
    }

    /// The identifier of a GPU: any UUID but the nil one.
    fn gpu_uuid(&mut self) -> nervix_models::GpuUuid {
        nervix_models::GpuUuid::from_bytes(self.identifier_bytes())
            .verified("the generated bytes are not all zero")
    }

    fn gpu_memory(&mut self) -> nervix_models::GpuMemory {
        match self.entropy.up_to(2) {
            0 => nervix_models::GpuMemory::Dedicated {
                bytes: self.detected(Self::positive_u64),
            },
            1 => nervix_models::GpuMemory::Partitioned {
                bytes: self.detected(Self::positive_u64),
                partitions: self.detected(Self::gpu_partitions),
            },
            _ => nervix_models::GpuMemory::HostRam,
        }
    }

    /// The partitions of one GPU, from none through their bound, with GPU instances that several
    /// partitions share.
    fn gpu_partitions(&mut self) -> nervix_models::GpuPartitions {
        let count = self.entropy.count(nervix_models::MAX_GPU_PARTITIONS);
        let mut partitions = Vec::new();
        for _ in 0..count {
            partitions.push(nervix_models::GpuPartition {
                uuid: self.detected(|arbitrary| {
                    nervix_models::GpuPartitionUuid::from_bytes(arbitrary.identifier_bytes())
                        .verified("the generated bytes are not all zero")
                }),
                instance: self.detected(|arbitrary| {
                    u32::try_from(arbitrary.entropy.boundary_biased(0..=u64::from(u32::MAX)))
                        .verified("the draw is at most the largest u32")
                }),
                memory_bytes: self.detected(Self::positive_u64),
            });
        }
        nervix_models::GpuPartitions::try_from(partitions)
            .verified("at most the partition bound of partitions")
    }

    /// Sixteen bytes of an identifier, not all zero.
    fn identifier_bytes(&mut self) -> [u8; 16] {
        let high = u128::from(self.positive_u64().get()) << 64;
        (high | u128::from(self.entropy.any_u64())).to_be_bytes()
    }

    fn onnx_runtime(&mut self) -> nervix_models::OnnxRuntime {
        let providers = self.detected(|arbitrary| {
            let count = arbitrary
                .entropy
                .count(nervix_models::MAX_PROPERTY_LIST_ITEMS);
            let mut providers = Vec::new();
            for _ in 0..count {
                providers.push(arbitrary.property_text());
            }
            nervix_models::ExecutionProviders::try_from(providers)
                .verified("at most the list bound of providers")
        });
        nervix_models::OnnxRuntime {
            version: self.detected(|arbitrary| arbitrary.property_text()),
            providers,
            cuda: self.entropy.pick([
                nervix_models::CudaProviderRegistration::Registered,
                nervix_models::CudaProviderRegistration::NotInLibrary,
                nervix_models::CudaProviderRegistration::RegistrationFailed,
            ]),
        }
    }

    fn detected<T>(&mut self, value: impl FnOnce(&mut Self) -> T) -> nervix_models::Detected<T> {
        if self.entropy.flag() {
            nervix_models::Detected::Value(value(self))
        } else {
            nervix_models::Detected::Undetected(self.undetected_reason())
        }
    }

    fn undetected_reason(&mut self) -> nervix_models::UndetectedReason {
        self.entropy.pick([
            nervix_models::UndetectedReason::NotReported,
            nervix_models::UndetectedReason::LibraryUnavailable,
            nervix_models::UndetectedReason::DriverUnavailable,
            nervix_models::UndetectedReason::QueryFailed,
            nervix_models::UndetectedReason::DetectionFailed,
            nervix_models::UndetectedReason::ExceedsRecordBound,
        ])
    }

    /// Detected property text: printable, from one byte through the property bound.
    pub fn property_text(&mut self) -> nervix_models::PropertyText {
        let text = self.printable_text(nervix_models::MAX_PROPERTY_TEXT_BYTES, &[]);
        nervix_models::PropertyText::new(text)
            .verified("printable text within the bound is a property value")
    }

    /// Printable text of one byte through `max` bytes, none of `refused`, mixing ASCII with
    /// multi-byte characters so a draw can end exactly at the bound or one character short of it.
    fn printable_text(&mut self, max: usize, refused: &[char]) -> String {
        let bound = u64::try_from(max).assured("a small bound fits u64");
        let target = usize::try_from(self.entropy.boundary_biased(1..=bound))
            .verified("the target is at most the bound, which is a usize");
        let mut text = String::new();
        while text.len() < target {
            let mut character = self.entropy.pick(PRINTABLE_CHARACTERS);
            if refused.contains(&character) {
                character = 'x';
            }
            let Some(length) = text.len().checked_add(character.len_utf8()) else {
                break;
            };
            if length > target {
                text.push('x');
                continue;
            }
            text.push(character);
        }
        text
    }

    /// One character of an ASCII table.
    fn table_character(&mut self, table: &[u8]) -> char {
        let last = u64::try_from(table.len())
            .assured("a small table fits in u64")
            .checked_sub(1)
            .assured("the table is not empty");
        let chosen =
            usize::try_from(self.entropy.up_to(last)).verified("an index below the table length");
        char::from(table[chosen])
    }
    /// Up to three values, each built by `record`, in the order they were built.
    pub fn records<T>(&mut self, mut record: impl FnMut(&mut Self) -> T) -> Vec<T> {
        let count = self.entropy.count(RECORDS);
        let mut records = Vec::with_capacity(count);
        for _ in 0..count {
            records.push(record(self));
        }
        records
    }

    /// Any instant a signed Unix-nanosecond timestamp holds, landing on the extremes as often as
    /// elsewhere.
    pub fn timestamp(&mut self) -> Timestamp {
        Timestamp::from_unix_nanos(self.entropy.any_i64())
    }

    /// A 32-byte digest: all zeros, all ones, one repeated byte, or 32 arbitrary bytes. A digest is
    /// accepted for its identity whatever its bytes, so the constant ones are as valid as any.
    pub fn digest(&mut self) -> [u8; 32] {
        match self.entropy.byte() % 4 {
            0 => [0; 32],
            1 => [u8::MAX; 32],
            2 => [self.entropy.byte(); 32],
            _ => {
                let mut digest = [0; 32];
                for byte in &mut digest {
                    *byte = self.entropy.byte();
                }
                digest
            }
        }
    }

    /// The fingerprint of the schemas a scheduled node's records are laid out by.
    pub fn schema_fingerprint(&mut self) -> SchemaFingerprint {
        SchemaFingerprint::from_digest(self.digest())
    }

    /// The fingerprint naming one branch.
    pub fn branch_fingerprint(&mut self) -> BranchKeyFingerprint {
        BranchKeyFingerprint::new(self.digest())
    }

    /// One process incarnation of a cluster node.
    pub fn incarnation(&mut self) -> ClusterNodeIncarnation {
        ClusterNodeIncarnation::new(self.entropy.any_u64())
    }

    /// One process incarnation of a named cluster node.
    pub fn node_identity(&mut self) -> ClusterNodeIdentity {
        let node = self.rule_name::<ClusterNodeName>();
        let incarnation = self.incarnation();
        ClusterNodeIdentity::new(node, incarnation)
    }

    /// The partition count of a generated relay's parametrizer, from one through
    /// [`SCHEDULED_PARTITIONS`], for a scheduled relay or a relay whose batches a case routes.
    pub fn scheduled_parametrizer_partitions(
        &mut self,
    ) -> nervix_models::ResolvedParametrizerPartitions {
        let count = self
            .entropy
            .boundary_biased(1..=u64::from(SCHEDULED_PARTITIONS));
        let count = u16::try_from(count).verified("the range above ends below u16::MAX");
        let count = std::num::NonZeroU16::new(count).verified("the range above starts at one");
        if self.entropy.flag() {
            nervix_models::ResolvedParametrizerPartitions::Inherited(count)
        } else {
            nervix_models::ResolvedParametrizerPartitions::Direct(count)
        }
    }

    /// A placement unit of a scheduled node: its one `Single` unit, or a partition or instance
    /// whose index is near either end of its range.
    pub fn unit(&mut self) -> nervix_models::Unit {
        match self.entropy.byte() % 3 {
            0 => nervix_models::Unit::SINGLE,
            1 => nervix_models::Unit::partition(self.unit_index()),
            _ => nervix_models::Unit::try_instance(
                self.entropy
                    .boundary_biased(0..=nervix_models::Unit::MAX_INSTANCE_INDEX),
            )
            .assured("the fixture index fits the execution-unit range"),
        }
    }

    /// A unit index, landing on zero and the largest index as often as elsewhere.
    pub(crate) fn unit_index(&mut self) -> u32 {
        let index = self.entropy.boundary_biased(0..=u64::from(u32::MAX));
        u32::try_from(index).verified("the range above ends at u32::MAX")
    }

    /// A cluster node's name, or none.
    pub fn optional_cluster_node(&mut self) -> Option<ClusterNodeName> {
        if self.entropy.flag() {
            Some(self.rule_name())
        } else {
            None
        }
    }

    /// Text of 1 through 128 bytes of ASCII letters, digits, `.`, `_` and `-`: the rule command
    /// execution references and resource upload identities share.
    pub fn identity_text(&mut self) -> String {
        let characters =
            u64::try_from(IDENTITY_CHARACTERS.len()).assured("a small table fits in u64");
        let last = characters
            .checked_sub(1)
            .assured("the identity characters are not empty");
        let length = self.entropy.boundary_biased(1..=IDENTITY_BYTES);
        let mut text = String::new();
        for _ in 0..length {
            let chosen = self.entropy.up_to(last);
            let chosen = usize::try_from(chosen).verified("an index below the table length");
            text.push(char::from(IDENTITY_CHARACTERS[chosen]));
        }
        text
    }

    /// A command execution reference: any text the reference rule admits, or a UUIDv7 retry
    /// identity as a client mints one.
    pub fn execution_reference(&mut self) -> CommandExecutionReference {
        if self.entropy.flag() {
            return self.retry_reference();
        }
        let text = self.identity_text();
        CommandExecutionReference::parse(text).assured("the text follows the reference rule")
    }

    /// A UUIDv7 retry identity whose issue time lies anywhere a timestamp holds, with arbitrary
    /// random bits. Durable command admission reads that issue time back, so only an identity of
    /// this shape enters the retry ledger.
    pub fn retry_reference(&mut self) -> CommandExecutionReference {
        let text = self.uuid_v7_text(LATEST_RETRY_MILLISECOND);
        CommandExecutionReference::parse(text)
            .assured("a UUID's text holds only hexadecimal digits and hyphens")
    }

    /// The lowercase text of a UUIDv7 whose millisecond is at most `latest_millisecond`, with any
    /// random bits below its version and variant bits.
    pub(crate) fn uuid_v7_text(&mut self, latest_millisecond: u64) -> String {
        let millisecond = self.entropy.boundary_biased(0..=latest_millisecond);
        let random_a = self.entropy.up_to(UUID_RANDOM_A);
        let random_b = self.entropy.up_to(UUID_RANDOM_B);
        format!(
            "{:08x}-{:04x}-7{:03x}-{:04x}-{:012x}",
            millisecond >> 16,
            millisecond & 0xffff,
            random_a,
            0x8000 | (random_b >> 48),
            random_b & 0xffff_ffff_ffff,
        )
    }

    /// The identity a client chose for one administrative upload attempt.
    pub fn upload_identity(&mut self) -> ResourceUploadIdentity {
        let text = self.identity_text();
        ResourceUploadIdentity::parse(text).assured("the text follows the upload identity rule")
    }

    /// A domain's pace: paced with any period and skew, or unpaced.
    pub fn domain_pace(&mut self) -> DomainPace {
        if !self.entropy.flag() {
            return DomainPace::Unpaced;
        }
        let period = self.clock_period();
        let skew = self.clock_skew();
        DomainPace::Paced { period, skew }
    }

    /// Where a domain starts: where it stopped, now, or at a requested logical instant, with any
    /// positive finite time rate.
    pub fn start_point(&mut self) -> DomainStartPoint {
        match self.entropy.byte() % 3 {
            0 => DomainStartPoint::Resume,
            1 => DomainStartPoint::Now {
                time_rate: self.time_rate(),
            },
            _ => DomainStartPoint::At {
                timestamp: Timestamp::from_unix_nanos(self.entropy.any_i64()),
                time_rate: self.time_rate(),
            },
        }
    }

    /// The limit a waiting operation takes: none, or an ending forced through or called off after
    /// a duration, at once (zero) or after any span a Plexus duration literal reads back.
    pub fn wait_limit(&mut self) -> Option<WaitLimit> {
        let after = if self.entropy.flag() {
            std::time::Duration::ZERO
        } else {
            std::time::Duration::from_nanos(self.entropy.any_u64())
        };
        match self.entropy.byte() % 3 {
            0 => None,
            1 => Some(WaitLimit::Enforce { after }),
            _ => Some(WaitLimit::Cancel { after }),
        }
    }

    /// A request to save and copy a domain's state now, at any level the statement can spell.
    pub fn sync_domain(&mut self) -> SyncDomain {
        SyncDomain {
            level: self.sync_level(),
            cancel_after: self.wait_limit().map(WaitLimit::after),
        }
    }

    /// The safety a `SYNC` asks for.
    pub fn sync_level(&mut self) -> SyncLevel {
        match self.entropy.byte() % 3 {
            0 => SyncLevel::Durable(SyncTarget::Owner),
            1 => SyncLevel::Durable(SyncTarget::Replicas(self.sync_replicas())),
            _ => SyncLevel::InMemory(self.sync_replicas()),
        }
    }

    fn sync_replicas(&mut self) -> SyncReplicas {
        if self.entropy.flag() {
            return SyncReplicas::All;
        }
        let count = self.entropy.boundary_biased(1..=u64::from(u32::MAX));
        let count = u32::try_from(count).verified("the range above ends at the largest u32");
        SyncReplicas::Count(
            std::num::NonZeroU32::new(count).verified("the range above starts at one"),
        )
    }

    /// The mapping a running paced generation projects logical time through.
    pub fn domain_clock_state(&mut self) -> DomainClockState {
        let wall_started_at = self.timestamp();
        let logical_start = self.timestamp();
        let time_rate = self.time_rate();
        DomainClockState::new(wall_started_at, logical_start, time_rate)
    }

    /// The revision of a domain clock's authority fence.
    ///
    /// The vocabulary has no constructor for an arbitrary revision on purpose: a cluster only ever
    /// advances one from the initial revision. A stored revision is the archived `u64` it holds, so
    /// one is read back from that archive here.
    pub fn authority_revision(&mut self) -> DomainClockAuthorityRevision {
        let value = self.entropy.any_u64();
        let archived = rkyv::to_bytes::<rkyv::rancor::Error>(&value)
            .assured("a u64 archives into eight bytes");
        rkyv::from_bytes::<DomainClockAuthorityRevision, rkyv::rancor::Error>(&archived)
            .assured("a revision archives as the u64 it holds")
    }

    /// A domain clock's authority fence, unassigned or held by one node process.
    pub fn domain_clock_authority(&mut self) -> DomainClockAuthority {
        let revision = self.authority_revision();
        if !self.entropy.flag() {
            return DomainClockAuthority::unassigned(revision);
        }
        let owner = self.node_identity();
        DomainClockAuthority::assigned(revision, owner)
    }

    /// The replicated state of the domain named `id`: its configuration, lifecycle and generation,
    /// the start it last committed, and the clock mapping of a running paced generation.
    pub fn domain_state_of(&mut self, id: DomainName) -> DomainState {
        let pace = self.domain_pace();
        let status = self.entropy.pick([
            DomainStatus::Stopped,
            DomainStatus::Running,
            DomainStatus::Paused,
            DomainStatus::Stopping,
        ]);
        let start_version = self.entropy.any_u64();
        let last_start = self.start_point();
        let clock = if self.entropy.flag() {
            Some(self.domain_clock_state())
        } else {
            None
        };
        // A stopping domain holds its requests, a stopped one may keep how its stop ended, and a
        // start clears either.
        let stop = match status {
            DomainStatus::Stopping => Some(DomainStop::Stopping(self.domain_stopping())),
            DomainStatus::Stopped => self.domain_stop_ending().map(DomainStop::Ended),
            DomainStatus::Running | DomainStatus::Paused => None,
        };
        DomainState {
            labels: nervix_models::EntityLabels::default(),
            id,
            config: DomainConfig { pace },
            status,
            start_version,
            last_start,
            clock,
            stop,
        }
    }

    /// The requests of a stopping domain: up to three operators' and, or alone, the licensing
    /// stop gate's. A stopping domain always holds at least one.
    pub fn domain_stopping(&mut self) -> DomainStopping {
        let mut stopping = DomainStopping {
            began_at_revision: self.entropy.any_u64(),
            operators: std::collections::BTreeMap::new(),
            licensing: None,
        };
        for _ in 0..self.entropy.count(3) {
            let reference = self.execution_reference();
            let request = self.operator_stop_request();
            stopping.operators.insert(reference, request);
        }
        if stopping.operators.is_empty() || self.entropy.flag() {
            stopping.licensing = Some(self.licensing_stop_reason());
        }
        stopping
    }

    /// One operator's stop request, made at any instant, with or without its clause.
    pub fn operator_stop_request(&mut self) -> OperatorStopRequest {
        OperatorStopRequest {
            requested_at: self.timestamp(),
            limit: self.wait_limit(),
        }
    }

    /// The identity of any stop request.
    pub fn stop_request_id(&mut self) -> StopRequestId {
        if self.entropy.flag() {
            StopRequestId::Licensing
        } else {
            StopRequestId::Operator(self.execution_reference())
        }
    }

    /// How a stopped domain's stop ended, if it keeps one: none for a domain created or restored
    /// stopped. An ending resolves up to three requests and may still wait for its report.
    pub fn domain_stop_ending(&mut self) -> Option<DomainStopEnding> {
        if self.entropy.flag() {
            return None;
        }
        let cause = self.stop_cause();
        let ending = if self.entropy.flag() {
            StopEnding::Completed
        } else {
            StopEnding::Enforced {
                by: self.stop_request_id(),
            }
        };
        let mut resolved = Vec::new();
        for _ in 0..self.entropy.count(3) {
            resolved.push(self.stop_request_id());
        }
        let report = if self.entropy.flag() {
            Some(self.domain_stop_report())
        } else {
            None
        };
        Some(DomainStopEnding {
            cause,
            ending,
            resolved,
            report,
        })
    }

    /// What a stop's teardown cut on up to three nodes: each reported up to three cuts, or did
    /// not report.
    pub fn domain_stop_report(&mut self) -> DomainStopReport {
        let mut report = DomainStopReport::default();
        for _ in 0..self.entropy.count(3) {
            let node = self.cluster_node();
            let node_report = if self.entropy.flag() {
                NodeStopReport::Reported {
                    cuts: self.stop_cuts(),
                }
            } else {
                NodeStopReport::Unreported
            };
            report.nodes.insert(node, node_report);
        }
        report
    }

    /// What a teardown cut of up to three entities of any kind, each in up to three kinds of any
    /// size.
    pub fn stop_cuts(&mut self) -> StopCuts {
        let mut cuts = StopCuts::default();
        for _ in 0..self.entropy.count(3) {
            let entity = NodeRef::new(self.model_kind(), self.name::<ModelName>());
            for _ in 0..self.entropy.count(3) {
                let kind = self.stop_cut_kind();
                cuts.add(entity.clone(), kind, self.entropy.any_u64());
            }
        }
        cuts
    }

    /// Any kind of cut, in motion or held.
    pub fn stop_cut_kind(&mut self) -> StopCutKind {
        self.entropy.pick([
            StopCutKind::NodeWorkInMotion,
            StopCutKind::RelayBatchesInMotion,
            StopCutKind::RelayAdmitting,
            StopCutKind::EmitterRecordsInMotion,
            StopCutKind::PublishOnTheWire,
            StopCutKind::ReordererRows,
            StopCutKind::CorrelatorRecords,
            StopCutKind::RequiredWaitMessages,
            StopCutKind::EmitterUndelivered,
            StopCutKind::BranchLimitEntry,
            StopCutKind::RelayBatches,
            StopCutKind::NodeBatches,
            StopCutKind::IngestorPauseBuffer,
        ])
    }

    /// What the nodes discarded for up to three dropped entities: each discarded up to three kinds
    /// of any size, or nothing, and up to three nodes did not report.
    pub fn drop_report(&mut self) -> DropReport {
        let mut dropped = Vec::new();
        for _ in 0..self.entropy.count(3) {
            dropped.push(NodeRef::new(self.model_kind(), self.name::<ModelName>()));
        }
        let mut report = DropReport::of(dropped.clone());
        for entity in dropped {
            for _ in 0..self.entropy.count(3) {
                let kind = self.discarded_work_kind();
                report.add(DiscardedWork {
                    entity_kind: entity.kind,
                    entity: entity.identifier.clone(),
                    kind,
                    items: self.entropy.any_u64(),
                });
            }
        }
        for _ in 0..self.entropy.count(3) {
            let node = self.cluster_node();
            report.unreported.insert(node);
        }
        report
    }

    /// Work of any kind a dropped entity can hold.
    fn discarded_work_kind(&mut self) -> DiscardedWorkKind {
        self.entropy.pick([
            DiscardedWorkKind::UndeliveredRecords,
            DiscardedWorkKind::HeldRows,
            DiscardedWorkKind::WaitingRecords,
            DiscardedWorkKind::WaitingMessages,
            DiscardedWorkKind::RetainedPayloads,
            DiscardedWorkKind::RelayMessages,
            DiscardedWorkKind::UnprocessedMessages,
        ])
    }

    /// What a cluster status says of any node: any revision loaded or none, any newer revision
    /// refused for any domain and reason or none, and any sorted set of under-replicated stateful
    /// units whose assigned replica counts stay strictly below their requested counts.
    pub fn cluster_status(&mut self) -> ClusterStatus {
        let node = self.cluster_node();
        let loaded_revision = if self.entropy.flag() {
            Some(self.entropy.any_u64())
        } else {
            None
        };
        let refused = if self.entropy.flag() {
            Some(RefusedGraphs {
                revision: self.entropy.any_u64(),
                domain: self.name(),
                reason: self.string(),
            })
        } else {
            None
        };
        let count = usize::from(self.entropy.byte() % 5);
        let mut units = std::collections::BTreeMap::new();
        for _ in 0..count {
            let domain: nervix_models::DomainName = self.name();
            let node_ref = NodeRef::new(self.model_kind(), self.name::<nervix_models::ModelName>());
            let unit = self.unit();
            let requested_replicas =
                u32::try_from(self.entropy.boundary_biased(1..=u64::from(u32::MAX)))
                    .assured("the generated requested replica count fits in u32");
            let max_replicas = u64::from(
                requested_replicas
                    .checked_sub(1)
                    .assured("requested_replicas is at least 1"),
            );
            let replicas = u32::try_from(self.entropy.boundary_biased(0..=max_replicas))
                .assured("the generated replica count fits in u32");
            units.insert(
                (domain.clone(), node_ref.clone(), unit),
                nervix_models::UnderReplicatedUnit {
                    domain,
                    node: node_ref,
                    unit,
                    replicas,
                    requested_replicas,
                },
            );
        }
        ClusterStatus {
            node,
            graphs: NodeGraphs {
                loaded_revision,
                refused,
            },
            under_replicated_units: units.into_values().collect(),
        }
    }

    /// How a stop of any domain ended, completed or enforced by any request, and what its teardown
    /// cut.
    pub fn stop_report(&mut self) -> StopReport {
        let domain = self.name();
        let ending = if self.entropy.flag() {
            StopEnding::Completed
        } else {
            StopEnding::Enforced {
                by: self.stop_request_id(),
            }
        };
        StopReport {
            domain,
            ending,
            teardown: self.domain_stop_report(),
        }
    }

    /// How a `SYNC` of any domain ended, at any level: up to three partitions with every outcome,
    /// and up to three graph nodes that keep states with no saved form.
    ///
    /// A partition after the first can be another unit of the graph node before it, or the same
    /// unit on another server, so neighbours differ in each part of what tells two apart.
    pub fn sync_report(&mut self) -> SyncReport {
        let domain = self.name();
        let level = self.sync_level();
        let ending = self.sync_ending();
        let mut partitions = BTreeMap::new();
        let mut previous: Option<NodeUnitRef> = None;
        for _ in 0..self.entropy.count(RECORDS) {
            let unit = self.synced_unit(previous.as_ref());
            previous = Some(unit.clone());
            let owner = self.optional_cluster_node();
            partitions.insert(SyncedPartition { unit, owner }, self.partition_sync());
        }
        let mut unsaved = BTreeMap::new();
        for _ in 0..self.entropy.count(RECORDS) {
            let entity = NodeRef::new(self.model_kind(), self.name::<ModelName>());
            unsaved.insert(entity, self.kept_states());
        }
        SyncReport {
            domain,
            level,
            ending,
            partitions,
            unsaved,
        }
    }

    /// How a `SYNC` ended, called off for any reason and after any limit included.
    fn sync_ending(&mut self) -> SyncEnding {
        match self.entropy.byte() % 3 {
            0 => SyncEnding::Reached,
            1 => SyncEnding::Failed,
            _ => SyncEnding::Cancelled(self.sync_cancellation()),
        }
    }

    fn sync_cancellation(&mut self) -> SyncCancellation {
        match self.entropy.byte() % 4 {
            0 => SyncCancellation::Requested,
            1 => SyncCancellation::Limit {
                after: std::time::Duration::from_nanos(self.entropy.any_u64()),
            },
            2 => SyncCancellation::DomainStopped,
            _ => SyncCancellation::LeadershipLost,
        }
    }

    /// The unit of one partition a `SYNC` covered: `previous` again, another unit of its graph
    /// node, or any unit of any graph node.
    fn synced_unit(&mut self, previous: Option<&NodeUnitRef>) -> NodeUnitRef {
        let choice = self.entropy.byte() % 3;
        let entity = match previous {
            Some(unit) if choice == 1 => return unit.clone(),
            Some(unit) if choice == 2 => unit.node.clone(),
            Some(_) | None => NodeRef::new(self.model_kind(), self.name::<ModelName>()),
        };
        NodeUnitRef::new(entity, self.unit())
    }

    /// How one partition ended with its `SYNC`, with any number of replicas asked and confirmed.
    fn partition_sync(&mut self) -> PartitionSync {
        let confirmed = self.replica_count();
        let asked = self.replica_count();
        let outcome = match self.entropy.byte() % 4 {
            0 => PartitionSyncOutcome::Reached,
            1 => PartitionSyncOutcome::Failed {
                reason: self
                    .entropy
                    .pick([SyncFailure::OwnerLost, SyncFailure::SaveFailed]),
            },
            _ => PartitionSyncOutcome::Cancelled {
                waiting_for: self.sync_wait(),
            },
        };
        PartitionSync {
            confirmed,
            asked,
            outcome,
        }
    }

    /// Whatever a partition of a running `SYNC` can wait for. Each list holds one to three entries,
    /// because a partition that waits for nothing does not wait.
    fn sync_wait(&mut self) -> SyncWait {
        match self.entropy.byte() % 6 {
            0 => SyncWait::NoOwner,
            1 => SyncWait::Owner,
            2 => SyncWait::Save {
                states: self.kept_states(),
            },
            3 => SyncWait::Capacity {
                states: self.kept_states(),
            },
            4 => SyncWait::Servers {
                assigned: self.replica_count(),
            },
            _ => {
                let mut nodes = BTreeSet::from([self.cluster_node()]);
                for _ in 1..RECORDS {
                    if self.entropy.flag() {
                        nodes.insert(self.cluster_node());
                    }
                }
                SyncWait::Replicas { nodes }
            }
        }
    }

    /// One to three of the states a graph node keeps.
    fn kept_states(&mut self) -> BTreeSet<OwnershipStateComponent> {
        let mut states = BTreeSet::from([self.variant()]);
        for _ in 1..RECORDS {
            if self.entropy.flag() {
                states.insert(self.variant());
            }
        }
        states
    }

    /// A number of replicas, landing on none and the most a `u32` holds as often as elsewhere.
    fn replica_count(&mut self) -> u32 {
        let count = self.entropy.boundary_biased(0..=u64::from(u32::MAX));
        u32::try_from(count).verified("the range above ends at u32::MAX")
    }

    /// The cause a stop records: an operator's stop, or the licensing stop gate at any instant.
    fn stop_cause(&mut self) -> DomainStopCause {
        if self.entropy.flag() {
            DomainStopCause::Operator
        } else {
            DomainStopCause::Licensing(self.licensing_stop_reason())
        }
    }

    /// The one licensing stop reason, at any instant.
    pub fn licensing_stop_reason(&mut self) -> LicensingStopReason {
        LicensingStopReason::EphemeralExpired {
            expired_at: self.timestamp(),
        }
    }

    /// Any Model with every resource version it binds pinned to a number, as a stored Model holds
    /// it.
    pub fn pinned_model(&mut self) -> Model {
        let requested = self.model();
        self.pinned(requested)
    }

    /// `requested` with every resource version it binds pinned to a number: the number it asked
    /// for, or for `LATEST` any number.
    pub(crate) fn pinned(&mut self, requested: Model<RequestedResourceVersion>) -> Model {
        let pinned: Result<Model, Infallible> =
            requested.try_map_resource_versions(|_, version| match version {
                RequestedResourceVersion::Number(number) => Ok(number),
                RequestedResourceVersion::Latest => Ok(self.entropy.any_u64()),
            });
        let Ok(model) = pinned;
        model
    }

    /// The parametrization a scheduled node carries: none resolved yet, unparametrized, or parametrized
    /// by a named parametrizer with its complete key schema and its partition count.
    fn resolved_parametrization(&mut self) -> Option<ResolvedParametrization> {
        match self.entropy.byte() % 4 {
            0 => None,
            1 => Some(ResolvedParametrization::unparametrized()),
            2 => Some(ResolvedParametrization::awaiting_topology(
                self.name(),
                self.create_schema(),
            )),
            _ => {
                let parametrizer = self.name();
                let schema = self.create_schema();
                let partitions = self.scheduled_parametrizer_partitions();
                Some(ResolvedParametrization::parametrized(
                    parametrizer,
                    schema,
                    partitions,
                ))
            }
        }
    }

    /// One component an ownership move reset, and why.
    pub fn ownership_state_reset(&mut self) -> OwnershipStateReset {
        let component = self.entropy.pick([
            OwnershipStateComponent::BranchAggregated,
            OwnershipStateComponent::BranchLifecycle,
            OwnershipStateComponent::Deduplicator,
            OwnershipStateComponent::KafkaOffsets,
            OwnershipStateComponent::MaterializedRelay,
            OwnershipStateComponent::WasmProcessor,
            OwnershipStateComponent::WindowProcessor,
            OwnershipStateComponent::Inferencer,
            OwnershipStateComponent::ReordererRows,
            OwnershipStateComponent::CorrelatorRecords,
            OwnershipStateComponent::RequiredWaitMessages,
            OwnershipStateComponent::EmitterUncommittedRecords,
            OwnershipStateComponent::IcebergStagedRows,
            OwnershipStateComponent::RateLimitAllowances,
        ]);
        let cause = self.entropy.pick([
            OwnershipStateResetCause::MissingCheckpoint,
            OwnershipStateResetCause::InvalidCheckpoint,
            OwnershipStateResetCause::ConflictingCheckpoint,
            OwnershipStateResetCause::ExpiredBranchMetadata,
            OwnershipStateResetCause::NoReplica,
        ]);
        OwnershipStateReset { component, cause }
    }

    /// An ownership move in progress for one scheduled node.
    fn ownership_transition(&mut self) -> OwnershipTransition {
        let id = self.string();
        let source = self.rule_name();
        let destination = self.rule_name();
        let state_recovery = self.entropy.pick([
            OwnershipStateRecoveryOutcome::Complete,
            OwnershipStateRecoveryOutcome::Unverified,
            OwnershipStateRecoveryOutcome::Reset,
        ]);
        let resets = self.records(Self::ownership_state_reset);
        OwnershipTransition {
            id,
            source,
            destination,
            state_recovery,
            resets,
        }
    }

    /// The guest-state scope a coordinated reset or a recovery attempt selects.
    fn reset_scope(&mut self) -> WasmStateResetScope {
        match self.entropy.byte() % 3 {
            0 => WasmStateResetScope::Unparametrized,
            1 => WasmStateResetScope::Branch(self.branch_fingerprint()),
            _ => WasmStateResetScope::AllBranches,
        }
    }

    /// Records what a scheduled WASM processor published about its guest state, through the same
    /// transitions the control plane applies: new lifetimes for every branch or one branch,
    /// coordinated resets begun and completed, and recovery attempts admitted and settled. Every
    /// other kind of node holds no guest state and is left as it is.
    fn advance_wasm_state(&mut self, scheduled: &mut NodeSchedule) {
        if scheduled.node.wasm_processor().is_none() {
            return;
        }
        let parametrization = scheduled.node.resolved_parametrization.clone();
        let parametrization = parametrization.as_ref();
        let steps = self.entropy.count(RECORDS);
        for _ in 0..steps {
            match self.entropy.byte() % 5 {
                0 => scheduled.placement.begin_wasm_state_generation(),
                1 => {
                    let branch = self.branch_fingerprint();
                    scheduled
                        .placement
                        .begin_wasm_branch_state_generation(branch, parametrization);
                }
                2 => {
                    let request = self.execution_reference();
                    let scope = self.reset_scope();
                    let reason = self.entropy.pick([
                        WasmStateResetReason::Operator,
                        WasmStateResetReason::Transaction,
                        WasmStateResetReason::Guest,
                        WasmStateResetReason::RejectedSnapshot,
                    ]);
                    scheduled.placement.begin_wasm_state_reset(
                        request,
                        scope,
                        reason,
                        parametrization,
                    );
                }
                3 => {
                    let Some(reset) = scheduled
                        .placement
                        .units
                        .values()
                        .filter_map(|unit| unit.wasm_state_reset.as_ref())
                        .find(|reset| reset.phase() == WasmStateResetPhase::Publishing)
                    else {
                        continue;
                    };
                    let request = reset.request().clone();
                    scheduled.placement.complete_wasm_state_reset(&request);
                }
                _ => self.attempt_wasm_state_recovery(scheduled),
            }
        }
    }

    /// Admits a recovery attempt for a refused lifetime of one scope of `scheduled`, and settles it
    /// with an outcome when the admission recorded or resumed one.
    fn attempt_wasm_state_recovery(&mut self, scheduled: &mut NodeSchedule) {
        let scope = self.reset_scope();
        let branch = match &scope {
            WasmStateResetScope::Branch(branch) => Some(branch),
            WasmStateResetScope::Unparametrized => None,
            WasmStateResetScope::AllBranches => return,
        };
        let origin = match (
            branch,
            scheduled
                .node
                .resolved_parametrization
                .as_ref()
                .and_then(|parametrization| parametrization.partitions()),
        ) {
            (Some(_), Some(partitions)) if partitions.is_inherited() => {
                let partition =
                    nervix_models::ExternalPartition::new(u32::from(self.entropy.byte()));
                Some(nervix_models::InheritedPartitionOrigin {
                    partition,
                    epoch: nervix_models::PartitionEpochNumber::FIRST,
                    unit: partitions.unit_of(partition.seed()),
                })
            }
            _ => None,
        };
        let unit = match origin {
            Some(origin) => origin.unit,
            None => match scheduled.placed().unit_of_branch(branch) {
                Some(unit) => unit,
                None => return,
            },
        };
        let Some(generations) = scheduled
            .placed()
            .wasm_state_generations_of_key(branch, Some(unit))
        else {
            return;
        };
        let generation = generations.of_reset_scope(&scope);
        let rejection = self.entropy.pick([
            WasmSavedStateRejection::SnapshotEnvelope,
            WasmSavedStateRejection::ApplicationState,
        ]);
        let admission = scheduled
            .placement
            .admit_wasm_state_recovery(scope, generation, rejection, unit);
        let request = match admission {
            Some(
                WasmStateRecoveryAdmission::Admitted(request)
                | WasmStateRecoveryAdmission::Resumed(request),
            ) => request,
            Some(
                WasmStateRecoveryAdmission::AlreadyRecovered
                | WasmStateRecoveryAdmission::Exhausted,
            )
            | None => return,
        };
        if !self.entropy.flag() {
            return;
        }
        let outcome = self.entropy.pick([
            WasmStateRecoveryOutcome::Attempted,
            WasmStateRecoveryOutcome::Recovered,
            WasmStateRecoveryOutcome::Failed,
        ]);
        scheduled
            .placement
            .settle_wasm_state_recovery(&scope, &request, outcome, unit);
    }

    /// One node of a domain, built the way the scheduler builds one: any Model with its resource
    /// versions pinned, its schema fingerprint and resolved or pending parametrization, and beside
    /// it where each of its units is placed, an ownership move in progress, and for a WASM
    /// processor the guest-state lifetimes, resets and recovery attempts it has published. A Model
    /// nothing schedules has no units.
    pub fn scheduled_node(&mut self) -> NodeSchedule {
        let config = self.pinned_model();
        let fingerprint = self.schema_fingerprint();
        let parametrization = self.resolved_parametrization();
        let mut scheduled =
            NodeSchedule::new(config, fingerprint).with_resolved_parametrization(parametrization);
        let primary = self.optional_cluster_node();
        let assigned = self.records(Self::rule_name::<ClusterNodeName>);
        scheduled = scheduled.placed_on(primary, assigned);
        if let Some(units) = std::num::NonZeroUsize::new(scheduled.placement.units.len())
            && self.entropy.flag()
        {
            let transition = self.ownership_transition();
            let moving = self.entropy.index(units);
            let unit = scheduled
                .placement
                .units
                .values_mut()
                .nth(moving)
                .verified("the index above is below the unit count");
            unit.ownership_transition = Some(transition);
        }
        self.advance_wasm_state(&mut scheduled);
        scheduled
    }

    /// One hard colocation group of a domain: the units that run on one cluster node together.
    fn placement_group(&mut self) -> PlacementGroup {
        let members = self.records(|arbitrary| {
            let kind = arbitrary.model_kind();
            let node = NodeRef::new(kind, arbitrary.name::<ModelName>());
            NodeUnitRef::new(node, arbitrary.unit())
        });
        PlacementGroup { members }
    }

    /// The domain named `domain` as its committed records describe it: its scheduled nodes in the
    /// order the registry emitted them, its placement groups, and where its units run.
    pub fn scheduled_domain_of(&mut self, domain: DomainName) -> ScheduledDomain {
        let nodes = self.records(Self::scheduled_node);
        let placement_groups = self.records(Self::placement_group);
        let mut partition_epochs = std::collections::BTreeMap::new();
        for epoch in self.records(Self::parametrizer_partition_epoch) {
            partition_epochs.insert(self.name::<nervix_models::ParametrizerName>(), epoch);
        }
        ScheduledDomain::new(domain, nodes, placement_groups)
            .with_partition_epochs(partition_epochs)
            .with_partition_topology(self.partition_topology())
    }

    /// The generation of one committed record, its first write and the last one it could have
    /// included.
    pub fn record_generation(&mut self) -> RecordGeneration {
        let number = self.entropy.boundary_biased(1..=u64::MAX);
        RecordGeneration::new(
            std::num::NonZeroU64::new(number).verified("the range above starts at one"),
        )
    }

    /// The identity of one recorded move, from all 128 bits of a UUID.
    pub fn move_id(&mut self) -> MoveId {
        let high = u128::from(self.entropy.any_u64());
        let low = u128::from(self.entropy.any_u64());
        MoveId::from_u128((high << 64) | low)
    }

    /// One run of a named cluster node.
    pub fn node_run(&mut self) -> NodeRun {
        NodeRun {
            node: self.rule_name::<ClusterNodeName>(),
            incarnation: self.incarnation(),
        }
    }

    /// One unit's part in a recorded move: every optional part present or absent, and the command
    /// that asked for it named or not.
    pub fn unit_move(&mut self) -> UnitMove {
        let id = self.move_id();
        let source = self.node_run();
        let destination = self.entropy.flag().then(|| self.node_run());
        let planned_against = self.entropy.flag().then(|| self.record_generation());
        let origin = self.entropy.flag().then(|| self.execution_reference());
        UnitMove {
            id,
            kind: MoveKind::Planned,
            source,
            destination,
            planned_against,
            origin,
        }
    }

    /// What a unit's record holds of a move, in either phase.
    pub fn recorded_move(&mut self) -> RecordedMove {
        let unit_move = self.unit_move();
        let phase = self
            .entropy
            .pick([MovePhase::Preparing, MovePhase::Switched]);
        let begun_at = self.entropy.any_u64();
        RecordedMove {
            unit_move,
            phase,
            begun_at,
        }
    }

    /// One change's write of the move a unit's record holds: a begin, a switch or an end.
    pub fn move_write(&mut self) -> MoveWrite {
        match self.entropy.byte() % 3 {
            0 => MoveWrite::Begin(Box::new(self.unit_move())),
            1 => MoveWrite::Switch(Box::new(self.unit_move())),
            _ => MoveWrite::End {
                id: self.move_id(),
                from: self
                    .entropy
                    .pick([MovePhase::Preparing, MovePhase::Switched]),
            },
        }
    }

    /// What the end of a move records for the command that asked for it.
    pub fn ended_move(&mut self) -> EndedMove {
        let id = self.move_id();
        let conclusion = self
            .entropy
            .pick([MoveConclusion::Switched, MoveConclusion::NotSwitched]);
        let units = self.records(|arbitrary| EndedMoveUnit {
            unit: NodeUnitRef::new(
                NodeRef::new(arbitrary.model_kind(), arbitrary.name::<ModelName>()),
                arbitrary.unit(),
            ),
            node: arbitrary
                .entropy
                .flag()
                .then(|| arbitrary.rule_name::<ClusterNodeName>()),
        });
        EndedMove {
            id,
            conclusion,
            units,
        }
    }

    pub fn partition_topology(&mut self) -> nervix_models::PartitionTopology {
        use nervix_models::{
            InheritedPartitionLayout, PartitionSourceFingerprint, PartitionTopology,
            SourcePartitionObservation,
        };
        let mut topology = PartitionTopology::default();
        for _ in 0..self.entropy.count(3) {
            let name = self.rule_name();
            let configuration =
                PartitionSourceFingerprint::from_digest(std::array::from_fn(|_| {
                    self.entropy.byte()
                }));
            let partitions = if self.entropy.flag() {
                Some(self.external_partition_set())
            } else {
                None
            };
            topology.sources.insert(
                name,
                SourcePartitionObservation {
                    configuration,
                    partitions,
                    epoch: self.entropy.any_u64(),
                },
            );
        }
        for _ in 0..self.entropy.count(3) {
            let groups = self.scheduled_parametrizer_partitions().count();
            let layout = if self.entropy.flag() {
                InheritedPartitionLayout::Identity(groups)
            } else {
                InheritedPartitionLayout::Grouped {
                    source_count: self.external_partition_set().count(),
                    groups,
                }
            };
            topology.parametrizers.insert(self.rule_name(), layout);
        }
        for name in topology.sources.keys() {
            if self.entropy.flag() {
                topology.suspended.insert(name.clone());
            }
        }
        topology
    }

    pub fn external_partition_set(&mut self) -> nervix_models::ExternalPartitionSet {
        use nervix_models::ExternalPartitionSet;
        if self.entropy.flag() {
            ExternalPartitionSet::Unpartitioned
        } else {
            let count = u32::try_from(self.entropy.boundary_biased(1..=u64::from(u32::MAX)))
                .verified("count is within u32");
            ExternalPartitionSet::Partitioned(
                std::num::NonZeroU32::new(count).verified("positive partition count"),
            )
        }
    }

    /// The partition epoch of one parametrizer whose count changed since it was created: a later
    /// epoch, settled or in a transition from the count before it.
    pub fn parametrizer_partition_epoch(&mut self) -> nervix_models::ParametrizerPartitionEpoch {
        let number = self.entropy.boundary_biased(1..=u64::MAX);
        let number = nervix_models::PartitionEpochNumber::new(
            std::num::NonZeroU64::new(number).verified("the range above starts at one"),
        );
        let partitions = self.resolved_parametrizer_partitions();
        let transition = if self.entropy.flag() {
            Some(nervix_models::PartitionTransition {
                previous: self.resolved_parametrizer_partitions(),
            })
        } else {
            None
        };
        nervix_models::ParametrizerPartitionEpoch {
            number,
            partitions,
            transition,
        }
    }

    /// The authority a leader grants one restore to install a domain's state under: its tenure, the
    /// restore's execution, the mutation revision that admitted it, and the state generation.
    pub fn restore_state_authority(&mut self) -> RestoreStateAuthority {
        let leader = self.rule_name();
        let term = self.entropy.any_u64();
        let execution = self.execution_reference();
        let mutation_revision = self.entropy.any_u64();
        let generation = self.entropy.any_u64();
        RestoreStateAuthority {
            leader,
            term,
            execution,
            mutation_revision,
            generation,
        }
    }

    /// The text a checksum, a reason or an error message holds, or none.
    fn optional_string(&mut self) -> Option<String> {
        if self.entropy.flag() {
            Some(self.string())
        } else {
            None
        }
    }

    /// The published metadata of the resource version `id`.
    pub fn resource_version_of(&mut self, id: ResourceId) -> ResourceVersion {
        let root_checksum = self.string();
        let manifest_checksum = self.string();
        let file_count = self.entropy.any_u64();
        let total_bytes = self.entropy.any_u64();
        let archive_bytes = self.entropy.any_u64();
        let created_at = self.timestamp();
        let created_by_node = self.rule_name();
        ResourceVersion {
            id,
            root_checksum,
            manifest_checksum,
            file_count,
            total_bytes,
            archive_bytes,
            created_at,
            created_by_node,
        }
    }

    /// What one node process recorded about its copy of a resource version.
    pub fn resource_node_status_of(&mut self, key: ResourceReplicaKey) -> ResourceNodeStatus {
        let state = self.entropy.pick([
            ResourceNodeState::Pending,
            ResourceNodeState::Ready,
            ResourceNodeState::Failed,
        ]);
        let root_checksum = self.optional_string();
        let last_verified_at = if self.entropy.flag() {
            Some(self.timestamp())
        } else {
            None
        };
        let source_node = if self.entropy.flag() {
            Some(self.node_identity())
        } else {
            None
        };
        let error = self.optional_string();
        ResourceNodeStatus {
            key,
            state,
            root_checksum,
            last_verified_at,
            source_node,
            error,
        }
    }

    /// The installation outcome of one upload: applying, or terminal with the revision that
    /// recorded it.
    pub fn resource_upload_state(&mut self) -> ResourceUploadState {
        let root_checksum = self.string();
        match self.entropy.byte() % 3 {
            0 => ResourceUploadState::Applying { root_checksum },
            1 => ResourceUploadState::Completed {
                root_checksum,
                outcome_revision: self.entropy.any_u64(),
            },
            _ => ResourceUploadState::Failed {
                root_checksum,
                outcome_revision: self.entropy.any_u64(),
                reason: self.string(),
            },
        }
    }

    /// The durable assignment of the upload `key` to `version`, and its installation outcome.
    pub fn resource_upload_of(&mut self, key: ResourceUploadKey, version: u64) -> ResourceUpload {
        let state = self.resource_upload_state();
        ResourceUpload {
            key,
            version,
            state,
        }
    }
}
