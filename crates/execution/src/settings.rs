//! Capability-derived execution settings and their checked projection into executor limits.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Execution setting declarations, CPU semaphore permits and memory derivations, Data
//!   and the four extras included.
//! - **Depends on.** Typed node capabilities, setting definitions and the executor's limits.
//! - **Must not know.** Detection, command-line parsing, graphs, peers or running tasks.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns capability-derived executor configuration")
)]

use std::num::{NonZeroU32, NonZeroU64, NonZeroUsize};

use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{NodeCapabilities, Setting, SettingDefinition};
use nervix_primitives::sync::Semaphore;
use ubyte::ByteUnit;

use crate::{
    CpuPermitCounts, DataLimits, ExecutionConfig, ExecutionConfigError, MemoryBudgets,
    OperationLimits,
};

/// Local overrides kept optional until the node has resolved its detected capabilities.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ExecutionOverrides {
    pub data_path_permits: Option<NonZeroUsize>,
    pub password_permits: Option<NonZeroUsize>,
    pub control_permits: Option<NonZeroUsize>,
    pub connector_blocking_permits: Option<NonZeroUsize>,
    pub management_memory_bytes: Option<ByteUnit>,
    pub commands_memory_bytes: Option<ByteUnit>,
    pub graph_memory_bytes: Option<ByteUnit>,
    pub data_memory_bytes: Option<ByteUnit>,
    pub completion_extra_bytes: Option<ByteUnit>,
    pub transfer_extra_bytes: Option<ByteUnit>,
    pub emitting_extra_bytes: Option<ByteUnit>,
    pub quiesce_extra_bytes: Option<ByteUnit>,
    pub state_read_memory_bytes: Option<ByteUnit>,
    pub state_read_cache_memory_bytes: Option<ByteUnit>,
    pub bulk_memory_bytes: Option<ByteUnit>,
    pub bulk_window_memory_bytes: Option<ByteUnit>,
    pub restore_metadata_memory_bytes: Option<ByteUnit>,
    pub credentials_memory_bytes: Option<ByteUnit>,
    pub relay_encoded_bytes: Option<ByteUnit>,
    pub relay_decoded_bytes: Option<ByteUnit>,
    pub relay_scratch_bytes: Option<ByteUnit>,
    pub resident_replication_batches: Option<NonZeroU32>,
    pub bulk_chunk_bytes: Option<ByteUnit>,
}

/// The resolved CPU count the data-path semaphore's default permits follow.
#[derive(Debug)]
pub struct PermitDefaults {
    cpu_count: NonZeroUsize,
}

impl PermitDefaults {
    fn resolve(cpus: Option<NonZeroU64>) -> Result<Self, Report<ExecutionConfigError>> {
        let cpu_count = match cpus {
            Some(cpus) => NonZeroUsize::new(usize::try_from(cpus.get()).map_err(|_| {
                Report::new(ExecutionConfigError::CpuCountTooLarge { cpus: cpus.get() })
            })?)
            .verified("a positive CPU count stays positive as a count of places"),
            None => NonZeroUsize::MIN,
        };
        Ok(Self { cpu_count })
    }
}

fn validate_permits(
    name: &'static str,
    value: NonZeroUsize,
) -> Result<(), Report<ExecutionConfigError>> {
    if value.get() > Semaphore::MAX_PERMITS {
        return Err(Report::new(ExecutionConfigError::PermitCountTooLarge {
            setting: name,
            permits: value.get(),
            maximum: Semaphore::MAX_PERMITS,
        }));
    }
    Ok(())
}

/// How many jobs of data-path work that consumes CPU and cannot yield, such as operator code the
/// node cannot bound, run at once.
pub struct DataPathPermits;

impl SettingDefinition for DataPathPermits {
    type Class = NodeCapabilities;
    type Value = NonZeroUsize;
    type Context = PermitDefaults;
    type Error = ExecutionConfigError;

    const NAME: &'static str = "execution-data-path-permits";
    const DERIVATION: Option<&'static str> =
        Some("one permit for each resolved CPU, or one when the CPU count is unknown");

    fn default_value(context: &PermitDefaults) -> NonZeroUsize {
        context.cpu_count
    }

    fn validate(value: &NonZeroUsize, _: &PermitDefaults) -> Result<(), Report<Self::Error>> {
        validate_permits(Self::NAME, *value)
    }
}

/// How many pieces of heavy control-plane work that consumes CPU and cannot yield run at once, such
/// as compiling a user-defined function, a WASM module, a protobuf descriptor or an ONNX model for a
/// statement. One permit keeps compiles from piling up on the node's CPUs, and a statement never
/// waits behind operator code, which holds data-path permits.
pub struct ControlPermits;

impl SettingDefinition for ControlPermits {
    type Class = NodeCapabilities;
    type Value = NonZeroUsize;
    type Context = PermitDefaults;
    type Error = ExecutionConfigError;

    const NAME: &'static str = "execution-control-permits";
    const DERIVATION: Option<&'static str> = None;

    fn default_value(_: &PermitDefaults) -> NonZeroUsize {
        NonZeroUsize::MIN
    }

    fn validate(value: &NonZeroUsize, _: &PermitDefaults) -> Result<(), Report<Self::Error>> {
        validate_permits(Self::NAME, *value)
    }
}

/// How many password hashes and verifications run at once.
pub struct PasswordPermits;

impl SettingDefinition for PasswordPermits {
    type Class = NodeCapabilities;
    type Value = NonZeroUsize;
    type Context = PermitDefaults;
    type Error = ExecutionConfigError;

    const NAME: &'static str = "execution-password-permits";
    const DERIVATION: Option<&'static str> = None;

    fn default_value(_: &PermitDefaults) -> NonZeroUsize {
        NonZeroUsize::MIN
    }

    fn validate(value: &NonZeroUsize, _: &PermitDefaults) -> Result<(), Report<Self::Error>> {
        validate_permits(Self::NAME, *value)
    }
}

macro_rules! memory_setting {
    ($definition:ident, $name:literal, $default:expr, $divisor:expr, $minimum:expr) => {
        pub struct $definition;
        impl SettingDefinition for $definition {
            type Class = NodeCapabilities;
            type Value = ByteUnit;
            type Context = Option<NonZeroU64>;
            type Error = ExecutionConfigError;
            const NAME: &'static str = $name;
            const DERIVATION: Option<&'static str> = Some(
                "a bounded fraction of the node memory, retaining the class's minimum working set",
            );
            fn default_value(memory: &Self::Context) -> ByteUnit {
                match memory {
                    Some(memory) => ByteUnit::Byte(
                        memory
                            .get()
                            .checked_div($divisor)
                            .assured("a memory fraction has a positive divisor")
                            .max($minimum)
                            .min(u64::from(u32::MAX)),
                    ),
                    None => ByteUnit::Mebibyte($default),
                }
            }
            fn validate(value: &ByteUnit, _: &Self::Context) -> Result<(), Report<Self::Error>> {
                validate_bytes(Self::NAME, *value)
            }
        }
    };
}

/// Data and the four extras together: the most the node's graphs can hold. The node's memory is
/// `node-memory-limit`'s value; a node whose memory is unknown is refused at startup before this
/// default is used, so the default for unknown memory serves a standalone executor alone.
pub struct GraphMemory;

impl SettingDefinition for GraphMemory {
    type Class = NodeCapabilities;
    type Value = ByteUnit;
    type Context = Option<NonZeroU64>;
    type Error = ExecutionConfigError;
    const NAME: &'static str = "execution-graph-memory-bytes";
    const DERIVATION: Option<&'static str> = Some(
        "70% of the node's memory, node-memory-limit's value; 320 MiB for a standalone executor, \
         whose memory is unknown",
    );
    fn default_value(memory: &Self::Context) -> ByteUnit {
        match memory {
            Some(memory) => ByteUnit::Byte(share_of(memory.get(), 7, 10)),
            None => ByteUnit::Mebibyte(320),
        }
    }
    fn validate(value: &ByteUnit, _: &Self::Context) -> Result<(), Report<Self::Error>> {
        validate_size(Self::NAME, *value)
    }
}

/// `numerator / denominator` of `bytes`, rounded down, without overflowing.
fn share_of(bytes: u64, numerator: u64, denominator: u64) -> u64 {
    let share = u128::from(bytes)
        .checked_mul(u128::from(numerator))
        .assured("a u64 times a small numerator fits u128")
        .checked_div(u128::from(denominator))
        .assured("a share has a positive denominator");
    u64::try_from(share).assured("a share of at most the whole of a u64 fits u64")
}

/// Data: the limit on the node's total for every request without an extra, and the line past
/// which only work the node has accepted may go.
pub struct DataMemory;

impl SettingDefinition for DataMemory {
    type Class = NodeCapabilities;
    type Value = ByteUnit;
    type Context = ByteUnit;
    type Error = ExecutionConfigError;
    const NAME: &'static str = "execution-data-memory-bytes";
    const DERIVATION: Option<&'static str> =
        Some("80% of execution-graph-memory-bytes, Data and the four extras together");
    fn default_value(graph: &ByteUnit) -> ByteUnit {
        ByteUnit::Byte(share_of(graph.as_u64(), 4, 5))
    }
    fn validate(value: &ByteUnit, _: &ByteUnit) -> Result<(), Report<Self::Error>> {
        validate_size(Self::NAME, *value)
    }
}

macro_rules! extra_setting {
    ($definition:ident, $name:literal, $what:literal) => {
        #[doc = $what]
        pub struct $definition;
        impl SettingDefinition for $definition {
            type Class = NodeCapabilities;
            type Value = ByteUnit;
            type Context = ByteUnit;
            type Error = ExecutionConfigError;
            const NAME: &'static str = $name;
            const DERIVATION: Option<&'static str> =
                Some("5% of execution-graph-memory-bytes, Data and the four extras together");
            fn default_value(graph: &ByteUnit) -> ByteUnit {
                ByteUnit::Byte(share_of(graph.as_u64(), 1, 20))
            }
            fn validate(value: &ByteUnit, _: &ByteUnit) -> Result<(), Report<Self::Error>> {
                validate_size(Self::NAME, *value)
            }
        }
    };
}

extra_setting!(
    CompletionExtra,
    "execution-completion-extra-bytes",
    "How far work the node has accepted may take its total past Data to finish: the Data \
     Completion Extra."
);
extra_setting!(
    TransferExtra,
    "execution-transfer-extra-bytes",
    "How far the bytes of transfers between nodes, on either node, may take the total past Data: \
     the Transfer Extra."
);
extra_setting!(
    EmittingExtra,
    "execution-emitting-extra-bytes",
    "How far sends to external systems may take the total past Data: the Emitting Extra."
);
extra_setting!(
    QuiesceExtra,
    "execution-quiesce-extra-bytes",
    "How far the work a quiesce holds may take the total past Data and its own extra: the Quiesce \
     Extra."
);

/// A size of the node's total: positive, and any size a node's memory can have.
fn validate_size(name: &'static str, bytes: ByteUnit) -> Result<(), Report<ExecutionConfigError>> {
    if bytes.as_u64() == 0 {
        return Err(Report::new(ExecutionConfigError::EmptyBudget {
            class: name,
        }));
    }
    Ok(())
}

fn validate_bytes(name: &'static str, bytes: ByteUnit) -> Result<(), Report<ExecutionConfigError>> {
    if bytes.as_u64() == 0 {
        return Err(Report::new(ExecutionConfigError::EmptyBudget {
            class: name,
        }));
    }
    if bytes.as_u64() > u64::from(u32::MAX) {
        return Err(Report::new(ExecutionConfigError::BudgetTooLarge {
            class: name,
            budget: bytes.as_u64(),
        }));
    }
    Ok(())
}

// The management class's minimum working set is one consensus vote or metadata write, which the
// executor validates every management budget against.
memory_setting!(
    ManagementMemory,
    "execution-management-memory-bytes",
    8,
    128,
    OperationLimits::default()
        .management_storage_working_bytes()
        .assured("one default management event times the storage multiplier fits a u64")
);
memory_setting!(
    CommandsMemory,
    "execution-commands-memory-bytes",
    24,
    32,
    24 * 1024 * 1024
);
memory_setting!(
    StateReadMemory,
    "execution-state-read-memory-bytes",
    192,
    16,
    1
);
memory_setting!(
    StateReadCacheMemory,
    "execution-state-read-cache-memory-bytes",
    192,
    16,
    1
);
memory_setting!(
    BulkMemory,
    "execution-bulk-memory-bytes",
    32,
    32,
    32 * 1024 * 1024
);
memory_setting!(
    BulkWindowMemory,
    "execution-bulk-window-memory-bytes",
    16,
    64,
    16 * 1024 * 1024
);
memory_setting!(
    RestoreMetadataMemory,
    "execution-restore-metadata-memory-bytes",
    2048,
    8,
    1
);
memory_setting!(
    CredentialsMemory,
    "execution-credentials-memory-bytes",
    19,
    256,
    19 * 1024 * 1024
);

macro_rules! relay_limit_setting {
    ($definition:ident, $name:literal, $field:ident, $divisor:expr) => {
        pub struct $definition;
        impl SettingDefinition for $definition {
            type Class = NodeCapabilities;
            type Value = ByteUnit;
            type Context = Option<NonZeroU64>;
            type Error = ExecutionConfigError;
            const NAME: &'static str = $name;
            const DERIVATION: Option<&'static str> = Some(
                "a share of the node's memory, capped by the declared operation default, which is \
                 also the default when the memory is unknown",
            );
            fn default_value(memory: &Self::Context) -> ByteUnit {
                let declared = OperationLimits::default().$field.as_u64();
                match memory {
                    Some(memory) => ByteUnit::Byte(
                        memory
                            .get()
                            .checked_div($divisor)
                            .assured("the memory fraction has a positive divisor")
                            .max(1)
                            .min(declared),
                    ),
                    None => ByteUnit::Byte(declared),
                }
            }
            fn validate(value: &ByteUnit, _: &Self::Context) -> Result<(), Report<Self::Error>> {
                validate_bytes(Self::NAME, *value)
            }
        }
    };
}
relay_limit_setting!(
    RelayEncodedBytes,
    "execution-relay-encoded-bytes",
    relay_encoded_bytes,
    96
);
relay_limit_setting!(
    RelayDecodedBytes,
    "execution-relay-decoded-bytes",
    relay_decoded_bytes,
    96
);
relay_limit_setting!(
    RelayScratchBytes,
    "execution-relay-scratch-bytes",
    relay_scratch_bytes,
    192
);

pub struct ResidentReplicationBatches;
impl SettingDefinition for ResidentReplicationBatches {
    type Class = NodeCapabilities;
    type Value = NonZeroU32;
    type Context = ByteUnit;
    type Error = ExecutionConfigError;
    const NAME: &'static str = "execution-resident-replication-batches";
    const DERIVATION: Option<&'static str> =
        Some("the command budget beside one encoded replication batch");
    fn default_value(budget: &ByteUnit) -> NonZeroU32 {
        let limits = OperationLimits::default();
        let held = budget
            .as_u64()
            .checked_div(limits.replication_batch_bytes.as_u64())
            .assured("the replication batch is positive");
        // Keep the answer's batch outside the resident window.
        let available = match held.checked_sub(1) {
            Some(remaining) => remaining.max(1),
            None => 1,
        };
        let batches = available.min(u64::from(limits.resident_replication_batches.get()));
        NonZeroU32::new(
            u32::try_from(batches).verified("the default resident count bounds this value"),
        )
        .verified("the resident count is positive")
    }
    fn validate(_: &NonZeroU32, _: &ByteUnit) -> Result<(), Report<Self::Error>> {
        Ok(())
    }
}

pub struct BulkChunkBytes;
impl SettingDefinition for BulkChunkBytes {
    type Class = NodeCapabilities;
    type Value = ByteUnit;
    type Context = ByteUnit;
    type Error = ExecutionConfigError;
    const NAME: &'static str = "execution-bulk-chunk-bytes";
    const DERIVATION: Option<&'static str> =
        Some("the bulk budget beside one sealed snapshot section");
    fn default_value(budget: &ByteUnit) -> ByteUnit {
        ByteUnit::Byte(
            budget
                .as_u64()
                .checked_div(512)
                .assured("the bulk fraction has a positive divisor")
                .max(1)
                .min(OperationLimits::default().bulk_chunk_bytes.as_u64()),
        )
    }
    fn validate(value: &ByteUnit, _: &ByteUnit) -> Result<(), Report<Self::Error>> {
        validate_bytes(Self::NAME, *value)
    }
}

/// Resolved CPU semaphore permits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PermitSettings {
    pub data_path_permits: Setting<DataPathPermits>,
    pub password_permits: Setting<PasswordPermits>,
    pub control_permits: Setting<ControlPermits>,
}

impl PermitSettings {
    pub fn resolve(
        overrides: &ExecutionOverrides,
        cpus: Option<NonZeroU64>,
    ) -> Result<Self, Report<ExecutionConfigError>> {
        let defaults = PermitDefaults::resolve(cpus)?;
        let data_path_permits =
            Setting::<DataPathPermits>::resolve(overrides.data_path_permits, &defaults)?;
        let password_permits =
            Setting::<PasswordPermits>::resolve(overrides.password_permits, &defaults)?;
        let control_permits =
            Setting::<ControlPermits>::resolve(overrides.control_permits, &defaults)?;
        Ok(Self {
            data_path_permits,
            password_permits,
            control_permits,
        })
    }

    pub fn counts(&self) -> CpuPermitCounts {
        CpuPermitCounts {
            data_path: *self.data_path_permits.value(),
            password: *self.password_permits.value(),
            control: *self.control_permits.value(),
        }
    }

    /// The permits this node announces in its capability record.
    pub fn capabilities(&self) -> nervix_models::CpuPermitCapabilities {
        let announced = |permits: NonZeroUsize| {
            NonZeroU64::new(u64::try_from(permits.get()).assured(
                "a permit count the semaphore can represent fits u64 on supported targets",
            ))
            .assured("a positive permit count stays positive")
        };
        nervix_models::CpuPermitCapabilities {
            data_path: announced(*self.data_path_permits.value()),
            password: announced(*self.password_permits.value()),
            control: announced(*self.control_permits.value()),
        }
    }
}

/// Resolved, class-typed settings; the executor receives only their checked numeric projection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExecutionSettings {
    pub permits: PermitSettings,
    connector_blocking_permits: Option<NonZeroUsize>,
    pub management_memory_bytes: Setting<ManagementMemory>,
    pub commands_memory_bytes: Setting<CommandsMemory>,
    pub graph_memory_bytes: Setting<GraphMemory>,
    pub data_memory_bytes: Setting<DataMemory>,
    pub completion_extra_bytes: Setting<CompletionExtra>,
    pub transfer_extra_bytes: Setting<TransferExtra>,
    pub emitting_extra_bytes: Setting<EmittingExtra>,
    pub quiesce_extra_bytes: Setting<QuiesceExtra>,
    pub state_read_memory_bytes: Setting<StateReadMemory>,
    pub state_read_cache_memory_bytes: Setting<StateReadCacheMemory>,
    pub bulk_memory_bytes: Setting<BulkMemory>,
    pub bulk_window_memory_bytes: Setting<BulkWindowMemory>,
    pub restore_metadata_memory_bytes: Setting<RestoreMetadataMemory>,
    pub credentials_memory_bytes: Setting<CredentialsMemory>,
    pub relay_encoded_bytes: Setting<RelayEncodedBytes>,
    pub relay_decoded_bytes: Setting<RelayDecodedBytes>,
    pub relay_scratch_bytes: Setting<RelayScratchBytes>,
    pub resident_replication_batches: Setting<ResidentReplicationBatches>,
    pub bulk_chunk_bytes: Setting<BulkChunkBytes>,
}

impl ExecutionSettings {
    pub fn resolve(
        overrides: ExecutionOverrides,
        cpus: Option<NonZeroU64>,
        memory: Option<NonZeroU64>,
    ) -> Result<Self, Report<ExecutionConfigError>> {
        let permits = PermitSettings::resolve(&overrides, cpus)?;
        let graph_memory_bytes =
            Setting::<GraphMemory>::resolve(overrides.graph_memory_bytes, &memory)?;
        let graph = graph_memory_bytes.value();
        let data_memory_bytes = Setting::<DataMemory>::resolve(overrides.data_memory_bytes, graph)?;
        let completion_extra_bytes =
            Setting::<CompletionExtra>::resolve(overrides.completion_extra_bytes, graph)?;
        let transfer_extra_bytes =
            Setting::<TransferExtra>::resolve(overrides.transfer_extra_bytes, graph)?;
        let emitting_extra_bytes =
            Setting::<EmittingExtra>::resolve(overrides.emitting_extra_bytes, graph)?;
        let quiesce_extra_bytes =
            Setting::<QuiesceExtra>::resolve(overrides.quiesce_extra_bytes, graph)?;
        let management_memory_bytes =
            Setting::<ManagementMemory>::resolve(overrides.management_memory_bytes, &memory)?;
        let commands_memory_bytes =
            Setting::<CommandsMemory>::resolve(overrides.commands_memory_bytes, &memory)?;
        let state_read_memory_bytes =
            Setting::<StateReadMemory>::resolve(overrides.state_read_memory_bytes, &memory)?;
        let state_read_cache_memory_bytes = Setting::<StateReadCacheMemory>::resolve(
            overrides.state_read_cache_memory_bytes,
            &memory,
        )?;
        let bulk_memory_bytes =
            Setting::<BulkMemory>::resolve(overrides.bulk_memory_bytes, &memory)?;
        let bulk_window_memory_bytes =
            Setting::<BulkWindowMemory>::resolve(overrides.bulk_window_memory_bytes, &memory)?;
        let restore_metadata_memory_bytes = Setting::<RestoreMetadataMemory>::resolve(
            overrides.restore_metadata_memory_bytes,
            &memory,
        )?;
        let credentials_memory_bytes =
            Setting::<CredentialsMemory>::resolve(overrides.credentials_memory_bytes, &memory)?;
        let settings = Self {
            permits,
            connector_blocking_permits: overrides.connector_blocking_permits,
            management_memory_bytes,
            commands_memory_bytes,
            graph_memory_bytes,
            data_memory_bytes,
            completion_extra_bytes,
            transfer_extra_bytes,
            emitting_extra_bytes,
            quiesce_extra_bytes,
            state_read_memory_bytes,
            state_read_cache_memory_bytes,
            bulk_memory_bytes,
            bulk_window_memory_bytes,
            restore_metadata_memory_bytes,
            credentials_memory_bytes,
            relay_encoded_bytes: Setting::resolve(overrides.relay_encoded_bytes, &memory)?,
            relay_decoded_bytes: Setting::resolve(overrides.relay_decoded_bytes, &memory)?,
            relay_scratch_bytes: Setting::resolve(overrides.relay_scratch_bytes, &memory)?,
            resident_replication_batches: Setting::resolve(
                overrides.resident_replication_batches,
                commands_memory_bytes.value(),
            )?,
            bulk_chunk_bytes: Setting::resolve(
                overrides.bulk_chunk_bytes,
                bulk_memory_bytes.value(),
            )?,
        };
        let config = settings.config();
        // Data and the extras share the one size for all five, so explicit values that add up to
        // more than it ask for more than the node's graphs may hold.
        let Some(data_and_extras) = config.data.total() else {
            return Err(Report::new(ExecutionConfigError::UnaddressableData));
        };
        if data_and_extras > *graph {
            return Err(Report::new(ExecutionConfigError::DataAboveGraphMemory {
                data_and_extras,
                graph: *graph,
            }));
        }
        config.validate()?;
        Ok(settings)
    }

    /// Data and the four extras, as this node announces them in its capability record.
    pub fn data_capabilities(&self) -> nervix_models::DataMemoryCapabilities {
        let announced = |bytes: &ByteUnit| {
            NonZeroU64::new(bytes.as_u64())
                .verified("every size of the total is validated positive")
        };
        nervix_models::DataMemoryCapabilities {
            data: announced(self.data_memory_bytes.value()),
            completion_extra: announced(self.completion_extra_bytes.value()),
            transfer_extra: announced(self.transfer_extra_bytes.value()),
            emitting_extra: announced(self.emitting_extra_bytes.value()),
            quiesce_extra: announced(self.quiesce_extra_bytes.value()),
        }
    }

    /// The validated configuration consumed by the executor; all defaults live in declarations.
    pub fn config(&self) -> ExecutionConfig {
        ExecutionConfig {
            permits: self.permits.counts(),
            connector_blocking_permits: self.connector_blocking_permits,
            budgets: MemoryBudgets {
                management: *self.management_memory_bytes.value(),
                commands: *self.commands_memory_bytes.value(),
                state_read: *self.state_read_memory_bytes.value(),
                state_read_cache: *self.state_read_cache_memory_bytes.value(),
                bulk: *self.bulk_memory_bytes.value(),
                bulk_window: *self.bulk_window_memory_bytes.value(),
                restore_metadata: *self.restore_metadata_memory_bytes.value(),
                credentials: *self.credentials_memory_bytes.value(),
            },
            data: DataLimits {
                data: *self.data_memory_bytes.value(),
                completion_extra: *self.completion_extra_bytes.value(),
                transfer_extra: *self.transfer_extra_bytes.value(),
                emitting_extra: *self.emitting_extra_bytes.value(),
                quiesce_extra: *self.quiesce_extra_bytes.value(),
            },
            limits: OperationLimits {
                relay_encoded_bytes: *self.relay_encoded_bytes.value(),
                relay_decoded_bytes: *self.relay_decoded_bytes.value(),
                relay_scratch_bytes: *self.relay_scratch_bytes.value(),
                resident_replication_batches: *self.resident_replication_batches.value(),
                bulk_chunk_bytes: *self.bulk_chunk_bytes.value(),
                ..OperationLimits::default()
            },
        }
    }
}

/// The same declared defaults when a standalone caller has no machine measurements.
pub(crate) fn default_config() -> ExecutionConfig {
    ExecutionSettings::resolve(ExecutionOverrides::default(), None, None)
        .assured("the declarations' defaults satisfy every executor relationship")
        .config()
}

impl ExecutionOverrides {
    /// Reject invalid explicit scalar requests before startup performs any I/O.
    pub fn validate(&self) -> Result<(), Report<ExecutionConfigError>> {
        for (name, value) in [
            (DataPathPermits::NAME, self.data_path_permits),
            (PasswordPermits::NAME, self.password_permits),
            (ControlPermits::NAME, self.control_permits),
        ] {
            if let Some(value) = value {
                validate_permits(name, value)?;
            }
        }
        if let Some(permits) = self.connector_blocking_permits {
            crate::ConnectorBlockingPermits::validate(&permits, &permits)?;
        }
        for (name, value) in [
            (GraphMemory::NAME, self.graph_memory_bytes),
            (DataMemory::NAME, self.data_memory_bytes),
            (CompletionExtra::NAME, self.completion_extra_bytes),
            (TransferExtra::NAME, self.transfer_extra_bytes),
            (EmittingExtra::NAME, self.emitting_extra_bytes),
            (QuiesceExtra::NAME, self.quiesce_extra_bytes),
        ] {
            if let Some(value) = value {
                validate_size(name, value)?;
            }
        }
        for (name, value) in [
            (ManagementMemory::NAME, self.management_memory_bytes),
            (CommandsMemory::NAME, self.commands_memory_bytes),
            (StateReadMemory::NAME, self.state_read_memory_bytes),
            (
                StateReadCacheMemory::NAME,
                self.state_read_cache_memory_bytes,
            ),
            (BulkMemory::NAME, self.bulk_memory_bytes),
            (BulkWindowMemory::NAME, self.bulk_window_memory_bytes),
            (
                RestoreMetadataMemory::NAME,
                self.restore_metadata_memory_bytes,
            ),
            (CredentialsMemory::NAME, self.credentials_memory_bytes),
            (RelayEncodedBytes::NAME, self.relay_encoded_bytes),
            (RelayDecodedBytes::NAME, self.relay_decoded_bytes),
            (RelayScratchBytes::NAME, self.relay_scratch_bytes),
            (BulkChunkBytes::NAME, self.bulk_chunk_bytes),
        ] {
            if let Some(value) = value {
                validate_bytes(name, value)?;
            }
        }
        Ok(())
    }
}
