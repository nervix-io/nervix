//! Optional execution capacities on the server command line.
//!
//! Layer: edges.
//! - **Owns.** Reading and rendering local execution overrides before machine detection.
//! - **Depends on.** The execution setting declarations and the edge's byte representation.
//! - **Must not know.** Worker execution, memory admission or machine detection.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns execution command-line options")
)]

use std::num::{NonZeroU32, NonZeroUsize};

use nervix_execution::{
    BulkChunkBytes, BulkMemory, BulkWindowMemory, CommandsMemory, CompletionExtra,
    ConnectorBlockingPermits, ControlPermits, CredentialsMemory, DataMemory, DataPathPermits,
    EmittingExtra, ExecutionOverrides, GraphMemory, ManagementMemory, PasswordPermits,
    QuiesceExtra, RelayDecodedBytes, RelayEncodedBytes, RelayScratchBytes,
    ResidentReplicationBatches, RestoreMetadataMemory, StateReadCacheMemory, StateReadMemory,
    TransferExtra,
};
use nervix_models::SettingDefinition;

use super::settings::CommandLine;
use crate::application::{
    RuntimeThreadOverrides, RuntimeThreadStackSize, RuntimeWorkerThreads, cli_values::HumanBytes,
};

#[derive(clap::Args, Debug, Clone, Default, PartialEq)]
#[command(next_help_heading = "Execution")]
pub struct ExecutionArgs {
    #[arg(value_name = super::value_kind::COUNT, id = RuntimeWorkerThreads::NAME, long = RuntimeWorkerThreads::NAME, env = "NERVIX_EXECUTION_ASYNC_WORKER_THREADS", help = "Native runtime worker threads; defaults to resolved CPU count")]
    pub runtime_worker_threads: Option<NonZeroUsize>,
    #[arg(value_name = super::value_kind::BYTES, id = RuntimeThreadStackSize::NAME, long = RuntimeThreadStackSize::NAME, env = "NERVIX_EXECUTION_THREAD_STACK_BYTES", help = format!("Stack capacity per native runtime worker; defaults to {}", RuntimeThreadStackSize::default_bytes()))]
    pub runtime_thread_stack_size: Option<HumanBytes>,
    #[arg(value_name = super::value_kind::COUNT, id = DataPathPermits::NAME, long = DataPathPermits::NAME, env = "NERVIX_EXECUTION_DATA_PATH_PERMITS", help = "Simultaneous data-path jobs that consume CPU and cannot yield, such as user-defined functions, JAQ transformations and model runs; defaults to one for each resolved CPU")]
    pub data_path_permits: Option<NonZeroUsize>,
    #[arg(value_name = super::value_kind::COUNT, id = PasswordPermits::NAME, long = PasswordPermits::NAME, env = "NERVIX_EXECUTION_PASSWORD_PERMITS", help = "Simultaneous password hashes and verifications; defaults to one")]
    pub password_permits: Option<NonZeroUsize>,
    #[arg(value_name = super::value_kind::COUNT, id = ControlPermits::NAME, long = ControlPermits::NAME, env = "NERVIX_EXECUTION_CONTROL_PERMITS", help = "Simultaneous heavy control-plane jobs that consume CPU and cannot yield, such as compiling a user-defined function, a WASM module, a protobuf descriptor or an ONNX model for a statement; defaults to one")]
    pub control_permits: Option<NonZeroUsize>,
    #[arg(value_name = super::value_kind::COUNT, id = ConnectorBlockingPermits::NAME, long = ConnectorBlockingPermits::NAME, env = "NERVIX_EXECUTION_CONNECTOR_BLOCKING_PERMITS", help = "Simultaneous synchronous connector calls; defaults to half of the derived blocking-thread ceiling")]
    pub connector_blocking_permits: Option<NonZeroUsize>,
    #[arg(value_name = super::value_kind::BYTES, id = ManagementMemory::NAME, long = ManagementMemory::NAME, env = "NERVIX_EXECUTION_MANAGEMENT_MEMORY_BYTES", help = "Reserved management capacity; omitted values derive from node memory")]
    pub management_memory_bytes: Option<HumanBytes>,
    #[arg(value_name = super::value_kind::BYTES, id = CommandsMemory::NAME, long = CommandsMemory::NAME, env = "NERVIX_EXECUTION_COMMANDS_MEMORY_BYTES", help = "Reserved commands capacity; omitted values derive from node memory")]
    pub commands_memory_bytes: Option<HumanBytes>,
    #[arg(value_name = super::value_kind::BYTES, id = GraphMemory::NAME, long = GraphMemory::NAME, env = "NERVIX_EXECUTION_GRAPH_MEMORY_BYTES", help = "The most the node's graphs may hold, Data and the four extras together; defaults to 70% of node-memory-limit's value")]
    pub graph_memory_bytes: Option<HumanBytes>,
    #[arg(value_name = super::value_kind::BYTES, id = DataMemory::NAME, long = DataMemory::NAME, env = "NERVIX_EXECUTION_DATA_MEMORY_BYTES", help = "Data, the limit on the node's total for sources and batches arriving from other nodes; defaults to 80% of execution-graph-memory-bytes")]
    pub data_memory_bytes: Option<HumanBytes>,
    #[arg(value_name = super::value_kind::BYTES, id = CompletionExtra::NAME, long = CompletionExtra::NAME, env = "NERVIX_EXECUTION_COMPLETION_EXTRA_BYTES", help = "How far accepted work may take the total past Data to finish; defaults to 5% of execution-graph-memory-bytes")]
    pub completion_extra_bytes: Option<HumanBytes>,
    #[arg(value_name = super::value_kind::BYTES, id = TransferExtra::NAME, long = TransferExtra::NAME, env = "NERVIX_EXECUTION_TRANSFER_EXTRA_BYTES", help = "How far transfers between nodes may take the total past Data; defaults to 5% of execution-graph-memory-bytes")]
    pub transfer_extra_bytes: Option<HumanBytes>,
    #[arg(value_name = super::value_kind::BYTES, id = EmittingExtra::NAME, long = EmittingExtra::NAME, env = "NERVIX_EXECUTION_EMITTING_EXTRA_BYTES", help = "How far sends to external systems may take the total past Data; defaults to 5% of execution-graph-memory-bytes")]
    pub emitting_extra_bytes: Option<HumanBytes>,
    #[arg(value_name = super::value_kind::BYTES, id = QuiesceExtra::NAME, long = QuiesceExtra::NAME, env = "NERVIX_EXECUTION_QUIESCE_EXTRA_BYTES", help = "How far the work a quiesce holds may take the total past Data and its own extra; defaults to 5% of execution-graph-memory-bytes")]
    pub quiesce_extra_bytes: Option<HumanBytes>,
    #[arg(value_name = super::value_kind::BYTES, id = StateReadMemory::NAME, long = StateReadMemory::NAME, env = "NERVIX_EXECUTION_STATE_READ_MEMORY_BYTES", help = "Reserved state read capacity; omitted values derive from node memory")]
    pub state_read_memory_bytes: Option<HumanBytes>,
    #[arg(value_name = super::value_kind::BYTES, id = StateReadCacheMemory::NAME, long = StateReadCacheMemory::NAME, env = "NERVIX_EXECUTION_STATE_READ_CACHE_MEMORY_BYTES", help = "Reserved state read cache capacity; omitted values derive from node memory")]
    pub state_read_cache_memory_bytes: Option<HumanBytes>,
    #[arg(value_name = super::value_kind::BYTES, id = BulkMemory::NAME, long = BulkMemory::NAME, env = "NERVIX_EXECUTION_BULK_MEMORY_BYTES", help = "Reserved bulk capacity; omitted values derive from node memory")]
    pub bulk_memory_bytes: Option<HumanBytes>,
    #[arg(value_name = super::value_kind::BYTES, id = BulkWindowMemory::NAME, long = BulkWindowMemory::NAME, env = "NERVIX_EXECUTION_BULK_WINDOW_MEMORY_BYTES", help = "Reserved bulk window capacity; omitted values derive from node memory")]
    pub bulk_window_memory_bytes: Option<HumanBytes>,
    #[arg(value_name = super::value_kind::BYTES, id = RestoreMetadataMemory::NAME, long = RestoreMetadataMemory::NAME, env = "NERVIX_EXECUTION_RESTORE_METADATA_MEMORY_BYTES", help = "Reserved restore metadata capacity; omitted values derive from node memory")]
    pub restore_metadata_memory_bytes: Option<HumanBytes>,
    #[arg(value_name = super::value_kind::BYTES, id = CredentialsMemory::NAME, long = CredentialsMemory::NAME, env = "NERVIX_EXECUTION_CREDENTIALS_MEMORY_BYTES", help = "Reserved credentials capacity; omitted values derive from node memory")]
    pub credentials_memory_bytes: Option<HumanBytes>,
    #[arg(value_name = super::value_kind::BYTES, id = RelayEncodedBytes::NAME, long = RelayEncodedBytes::NAME, env = "NERVIX_EXECUTION_RELAY_ENCODED_BYTES", help = "Local relay encoded bytes bound; omitted values derive from node memory")]
    pub relay_encoded_bytes: Option<HumanBytes>,
    #[arg(value_name = super::value_kind::BYTES, id = RelayDecodedBytes::NAME, long = RelayDecodedBytes::NAME, env = "NERVIX_EXECUTION_RELAY_DECODED_BYTES", help = "Local relay decoded bytes bound; omitted values derive from node memory")]
    pub relay_decoded_bytes: Option<HumanBytes>,
    #[arg(value_name = super::value_kind::BYTES, id = RelayScratchBytes::NAME, long = RelayScratchBytes::NAME, env = "NERVIX_EXECUTION_RELAY_SCRATCH_BYTES", help = "Local relay scratch bytes bound; omitted values derive from node memory")]
    pub relay_scratch_bytes: Option<HumanBytes>,
    #[arg(value_name = super::value_kind::COUNT, id = ResidentReplicationBatches::NAME, long = ResidentReplicationBatches::NAME, env = "NERVIX_EXECUTION_RESIDENT_REPLICATION_BATCHES", help = "Local resident replication batches bound; omitted values fit the resolved class budget")]
    pub resident_replication_batches: Option<NonZeroU32>,
    #[arg(value_name = super::value_kind::BYTES, id = BulkChunkBytes::NAME, long = BulkChunkBytes::NAME, env = "NERVIX_EXECUTION_BULK_CHUNK_BYTES", help = "Local bulk chunk bytes bound; omitted values fit the resolved class budget")]
    pub bulk_chunk_bytes: Option<HumanBytes>,
}

impl ExecutionArgs {
    pub(super) fn runtime_threads(&self) -> RuntimeThreadOverrides {
        RuntimeThreadOverrides {
            worker_threads: self.runtime_worker_threads,
            thread_stack_size: self.runtime_thread_stack_size.map(|bytes| bytes.0),
        }
    }
    pub(super) fn overrides(&self) -> ExecutionOverrides {
        ExecutionOverrides {
            data_path_permits: self.data_path_permits,
            password_permits: self.password_permits,
            control_permits: self.control_permits,
            connector_blocking_permits: self.connector_blocking_permits,
            management_memory_bytes: self.management_memory_bytes.map(|bytes| bytes.0),
            commands_memory_bytes: self.commands_memory_bytes.map(|bytes| bytes.0),
            graph_memory_bytes: self.graph_memory_bytes.map(|bytes| bytes.0),
            data_memory_bytes: self.data_memory_bytes.map(|bytes| bytes.0),
            completion_extra_bytes: self.completion_extra_bytes.map(|bytes| bytes.0),
            transfer_extra_bytes: self.transfer_extra_bytes.map(|bytes| bytes.0),
            emitting_extra_bytes: self.emitting_extra_bytes.map(|bytes| bytes.0),
            quiesce_extra_bytes: self.quiesce_extra_bytes.map(|bytes| bytes.0),
            state_read_memory_bytes: self.state_read_memory_bytes.map(|bytes| bytes.0),
            state_read_cache_memory_bytes: self.state_read_cache_memory_bytes.map(|bytes| bytes.0),
            bulk_memory_bytes: self.bulk_memory_bytes.map(|bytes| bytes.0),
            bulk_window_memory_bytes: self.bulk_window_memory_bytes.map(|bytes| bytes.0),
            restore_metadata_memory_bytes: self.restore_metadata_memory_bytes.map(|bytes| bytes.0),
            credentials_memory_bytes: self.credentials_memory_bytes.map(|bytes| bytes.0),
            relay_encoded_bytes: self.relay_encoded_bytes.map(|bytes| bytes.0),
            relay_decoded_bytes: self.relay_decoded_bytes.map(|bytes| bytes.0),
            relay_scratch_bytes: self.relay_scratch_bytes.map(|bytes| bytes.0),
            resident_replication_batches: self.resident_replication_batches,
            bulk_chunk_bytes: self.bulk_chunk_bytes.map(|bytes| bytes.0),
        }
    }

    pub(super) fn from_overrides(
        settings: &ExecutionOverrides,
        runtime: &RuntimeThreadOverrides,
    ) -> Self {
        Self {
            runtime_worker_threads: runtime.worker_threads,
            runtime_thread_stack_size: runtime.thread_stack_size.map(HumanBytes),
            data_path_permits: settings.data_path_permits,
            password_permits: settings.password_permits,
            control_permits: settings.control_permits,
            connector_blocking_permits: settings.connector_blocking_permits,
            management_memory_bytes: settings.management_memory_bytes.map(HumanBytes),
            commands_memory_bytes: settings.commands_memory_bytes.map(HumanBytes),
            graph_memory_bytes: settings.graph_memory_bytes.map(HumanBytes),
            data_memory_bytes: settings.data_memory_bytes.map(HumanBytes),
            completion_extra_bytes: settings.completion_extra_bytes.map(HumanBytes),
            transfer_extra_bytes: settings.transfer_extra_bytes.map(HumanBytes),
            emitting_extra_bytes: settings.emitting_extra_bytes.map(HumanBytes),
            quiesce_extra_bytes: settings.quiesce_extra_bytes.map(HumanBytes),
            state_read_memory_bytes: settings.state_read_memory_bytes.map(HumanBytes),
            state_read_cache_memory_bytes: settings.state_read_cache_memory_bytes.map(HumanBytes),
            bulk_memory_bytes: settings.bulk_memory_bytes.map(HumanBytes),
            bulk_window_memory_bytes: settings.bulk_window_memory_bytes.map(HumanBytes),
            restore_metadata_memory_bytes: settings.restore_metadata_memory_bytes.map(HumanBytes),
            credentials_memory_bytes: settings.credentials_memory_bytes.map(HumanBytes),
            relay_encoded_bytes: settings.relay_encoded_bytes.map(HumanBytes),
            relay_decoded_bytes: settings.relay_decoded_bytes.map(HumanBytes),
            relay_scratch_bytes: settings.relay_scratch_bytes.map(HumanBytes),
            resident_replication_batches: settings.resident_replication_batches,
            bulk_chunk_bytes: settings.bulk_chunk_bytes.map(HumanBytes),
        }
    }

    pub(super) fn render(&self, command_line: &mut CommandLine) {
        command_line.optional(RuntimeWorkerThreads::NAME, self.runtime_worker_threads);
        command_line.optional(RuntimeThreadStackSize::NAME, self.runtime_thread_stack_size);
        command_line.optional(DataPathPermits::NAME, self.data_path_permits);
        command_line.optional(PasswordPermits::NAME, self.password_permits);
        command_line.optional(ControlPermits::NAME, self.control_permits);
        command_line.optional(
            ConnectorBlockingPermits::NAME,
            self.connector_blocking_permits,
        );
        command_line.optional(ManagementMemory::NAME, self.management_memory_bytes);
        command_line.optional(CommandsMemory::NAME, self.commands_memory_bytes);
        command_line.optional(GraphMemory::NAME, self.graph_memory_bytes);
        command_line.optional(DataMemory::NAME, self.data_memory_bytes);
        command_line.optional(CompletionExtra::NAME, self.completion_extra_bytes);
        command_line.optional(TransferExtra::NAME, self.transfer_extra_bytes);
        command_line.optional(EmittingExtra::NAME, self.emitting_extra_bytes);
        command_line.optional(QuiesceExtra::NAME, self.quiesce_extra_bytes);
        command_line.optional(StateReadMemory::NAME, self.state_read_memory_bytes);
        command_line.optional(
            StateReadCacheMemory::NAME,
            self.state_read_cache_memory_bytes,
        );
        command_line.optional(BulkMemory::NAME, self.bulk_memory_bytes);
        command_line.optional(BulkWindowMemory::NAME, self.bulk_window_memory_bytes);
        command_line.optional(
            RestoreMetadataMemory::NAME,
            self.restore_metadata_memory_bytes,
        );
        command_line.optional(CredentialsMemory::NAME, self.credentials_memory_bytes);
        command_line.optional(RelayEncodedBytes::NAME, self.relay_encoded_bytes);
        command_line.optional(RelayDecodedBytes::NAME, self.relay_decoded_bytes);
        command_line.optional(RelayScratchBytes::NAME, self.relay_scratch_bytes);
        command_line.optional(
            ResidentReplicationBatches::NAME,
            self.resident_replication_batches,
        );
        command_line.optional(BulkChunkBytes::NAME, self.bulk_chunk_bytes);
    }
}
