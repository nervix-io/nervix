//! The classes a node admits work into and the limits that bound them, validated together.

use std::num::{NonZeroU32, NonZeroUsize};

use error_stack::Report;
use meticulous::OptionExt as _;
use nervix_models::{NodeCapabilities, Setting, SettingDefinition};
use nervix_primitives::sync::Semaphore;
use thiserror::Error;
use ubyte::ByteUnit;

/// Working memory for one command's normalized state records and the database journal beside it.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the consensus storage chapter gives an applied command a 16 MiB working \
                  reservation, sixteen of its 1 MiB commands, with 8 MiB for normalized records \
                  and the other half for the journal"
    )
)]
const COMMAND_STATE_STORAGE_RESERVATION_MULTIPLIER: u64 = 16;
const _: () = assert!(
    COMMAND_STATE_STORAGE_RESERVATION_MULTIPLIER.is_multiple_of(2),
    "command state storage splits its reservation evenly between payload and journal",
);

/// Working memory every consensus vote and metadata read or write reserves from the management
/// class, as a multiple of one management event. A durable batch charges at most half of its
/// reservation, two events, to the records and keys it writes, which holds a record as large as a
/// whole event while its encoding buffer doubles; the other half is kept for Fjall's journal
/// encoding and the moving batch descriptors.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the consensus storage chapter's Management working set is four largest \
                  management events: two for a durable batch's records and keys, two for Fjall's \
                  journal encoding beside them"
    )
)]
const MANAGEMENT_STORAGE_RESERVATION_MULTIPLIER: u64 = 4;
const _: () = assert!(
    MANAGEMENT_STORAGE_RESERVATION_MULTIPLIER >= 1,
    "a consensus vote or metadata write holds at least one management event, so a management \
     budget that holds the vote also holds every operation bounded by one event",
);

/// One management or discovery event, its typed request fields and envelope included. The largest
/// is a gossip exchange: one message of the gossip library, at most 65,510 bytes whatever carries
/// it, the largest IPv4 UDP payload the library budgets each message that carries state to and the
/// 3-byte header it writes outside that budget. The event leaves 4 KiB beyond that message for the
/// exchange's other fields and its request envelope, and a node refuses to start when its bound
/// cannot carry the largest exchange.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the Cluster Interconnect chapter carries each gossip message, at most the \
                  65,510 bytes the gossip library builds, as one management event with 4 KiB for \
                  its typed request fields and envelope"
    )
)]
const MANAGEMENT_EVENT_BYTES: ByteUnit = ByteUnit::Kibibyte(68);

/// AWS-LC's constant-time verifier allocates one buffer for the profile's 512-bit digest.
/// Native PBKDF2 HMAC scratch is fixed stack state on the already bounded credentials worker.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the PBKDF2-HMAC-SHA-512 credential profile has one 64-byte digest and aws-lc-rs \
                  verification allocates exactly that output length"
    )
)]
const CREDENTIAL_WORKING_BYTES: ByteUnit = ByteUnit::Byte(64);

/// A bounded share of CPU admission onto the blocking pool in production, or onto the simulated
/// scheduler in the Turmoil test build.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CpuClass {
    /// Control-plane and consensus work. Its share of admission is its own, so saturated data or
    /// bulk work cannot take the slot a heartbeat, a vote, an acknowledgement or an administrative
    /// reply needs. The slot is not a reserved thread; see the crate documentation.
    Control,
    /// Password hashing and verification. Anyone who can reach a listener can make a node verify a
    /// password, so this work holds only its own workers and budget: a burst of attempts never
    /// takes what a heartbeat, a batch or a transfer needs, and saturated data, extension or bulk
    /// work never keeps an operator from authenticating.
    Credentials,
    /// Per-message data-plane work the node bounds itself: relay body encoding and decoding,
    /// validation and hashing, expression programs over large batches, branch preparation and
    /// model inference.
    Data,
    /// Operator-supplied code the node runs but cannot bound: user-defined function calls and
    /// codec transformations. Its share of admission is its own, so a program that never returns
    /// holds only this class's workers and leaves the data class its whole capacity.
    Extension,
    /// Whole-transfer work: resource archives, snapshots and other large read results, and the
    /// whole-file compilations and hashes that are not per message.
    Bulk,
}

/// A bounded share of admission onto the blocking pool for synchronous storage and connector I/O.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StorageClass {
    /// Consensus storage, admitted one job at a time. Admission is granted in the order it was
    /// requested and the next job cannot start until the previous one exits, so appends, deletions
    /// and applied positions reach the durable barrier in the order they were admitted.
    Consensus,
    /// Every other synchronous filesystem and database operation.
    Filesystem,
    /// Blocking connector control I/O. A driver may retain a call after its caller stops waiting,
    /// so these jobs never take filesystem or consensus worker permits.
    Connector,
}

/// A reserved transient-memory budget. A class cannot borrow beyond its own ceiling, so a
/// saturated relay or bulk transfer leaves management and command capacity untouched.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MemoryClass {
    /// Retained public request input, independent from the workers which decode it.
    Intake,
    Management,
    Commands,
    Relay,
    /// Transient decoded materialized snapshots. Independent admission lets their readers
    /// evaluate and dispatch through the relay pool while the source columns stay charged. What a
    /// state inspection keeps from one page to the next, such as its census of a moving partition, is
    /// charged here too: an operation takes this class first, so the inspection keeps it while it
    /// waits for the memory its pages take.
    StateRead,
    /// Optional retained materialized-source views. This pool has the relay pool's capacity but
    /// independent admission, so a cached view cannot hold up live relay work. Retention never
    /// waits for this pool: a reader without room keeps only its current uncached read.
    StateReadCache,
    Bulk,
    /// The receive window every open bulk stream grants its sender: what the transport may hold
    /// for that stream before its reader takes it. A stream holds its window from before its
    /// request leaves until the stream ends, and the chunks its reader takes are charged to `Bulk`.
    /// Kept apart from `Bulk`, a stream waiting for a window never takes the room an open stream's
    /// next chunk needs, and an open stream needs nothing more from this class to finish.
    BulkWindow,
    /// Retained archive descriptions, restore planning, native conversion and serializer scratch.
    /// This reservation follows the description until its last reader exits; bounded I/O and
    /// generation publication use Bulk independently.
    RestoreMetadata,
    Credentials,
}

impl MemoryClass {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Management => "management",
            Self::Intake => "intake",
            Self::Commands => "commands",
            Self::Relay => "relay",
            Self::StateRead => "state_read",
            Self::StateReadCache => "state_read_cache",
            Self::Bulk => "bulk",
            Self::BulkWindow => "bulk_window",
            Self::RestoreMetadata => "restore_metadata",
            Self::Credentials => "credentials",
        }
    }
}

/// The class one worker pool admits. Its kind also selects the simulation execution strategy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WorkerClassName {
    Cpu(CpuClass),
    Storage(StorageClass),
}

impl WorkerClassName {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Cpu(CpuClass::Control) => "control_cpu",
            Self::Cpu(CpuClass::Credentials) => "credentials_cpu",
            Self::Cpu(CpuClass::Data) => "data_cpu",
            Self::Cpu(CpuClass::Extension) => "extension_cpu",
            Self::Cpu(CpuClass::Bulk) => "bulk_cpu",
            Self::Storage(StorageClass::Consensus) => "consensus_storage",
            Self::Storage(StorageClass::Filesystem) => "filesystem_storage",
            Self::Storage(StorageClass::Connector) => "connector_storage",
        }
    }
}

impl From<CpuClass> for WorkerClassName {
    fn from(class: CpuClass) -> Self {
        Self::Cpu(class)
    }
}

impl From<StorageClass> for WorkerClassName {
    fn from(class: StorageClass) -> Self {
        Self::Storage(class)
    }
}

/// How many jobs each class may have running at once. A job that finds every worker of its class
/// busy waits for one, and nothing bounds how many jobs wait.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkerCounts {
    pub control_cpu: NonZeroUsize,
    pub credentials_cpu: NonZeroUsize,
    pub data_cpu: NonZeroUsize,
    pub extension_cpu: NonZeroUsize,
    pub bulk_cpu: NonZeroUsize,
    pub consensus_storage: NonZeroUsize,
    pub filesystem_storage: NonZeroUsize,
    pub connector_storage: Setting<ConnectorStorageWorkers>,
}

impl Default for WorkerCounts {
    fn default() -> Self {
        crate::settings::default_config().workers
    }
}

/// Node-local capacity for synchronous connector control I/O.
pub struct ConnectorStorageWorkers;

impl SettingDefinition for ConnectorStorageWorkers {
    type Class = NodeCapabilities;
    type Value = NonZeroUsize;
    type Context = ();
    type Error = ExecutionConfigError;

    const NAME: &'static str = "execution-connector-storage-workers";
    const DERIVATION: Option<&'static str> = None;

    fn default_value(_: &()) -> NonZeroUsize {
        NonZeroUsize::new(2).verified("two connector workers are nonzero")
    }

    fn validate(value: &NonZeroUsize, _: &()) -> Result<(), Report<ExecutionConfigError>> {
        if value.get() > Semaphore::MAX_PERMITS {
            return Err(Report::new(ExecutionConfigError::WorkerCountTooLarge {
                class: WorkerClassName::Storage(StorageClass::Connector).as_str(),
                workers: value.get(),
                maximum: Semaphore::MAX_PERMITS,
            }));
        }
        Ok(())
    }
}

impl ConnectorStorageWorkers {
    /// Resolve the default or a local capacity claim through the same validation boundary.
    pub fn resolve(
        value: Option<NonZeroUsize>,
    ) -> Result<Setting<Self>, Report<ExecutionConfigError>> {
        Setting::resolve(value, &())
    }
}

/// The transient memory a node divides among its classes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemoryBudgets {
    pub intake: ByteUnit,
    pub management: ByteUnit,
    pub commands: ByteUnit,
    pub relay: ByteUnit,
    pub state_read: ByteUnit,
    pub state_read_cache: ByteUnit,
    pub bulk: ByteUnit,
    /// The receive windows of the bulk streams a node has open at once.
    pub bulk_window: ByteUnit,
    pub restore_metadata: ByteUnit,
    /// Shared capacity for password operations and mounted credentials files.
    pub credentials: ByteUnit,
}

impl MemoryBudgets {
    /// Every class's budget together, or `None` when they do not add up to a byte count.
    pub fn total(&self) -> Option<ByteUnit> {
        // The pattern names every field without a rest pattern, so a class added to the budgets
        // does not compile here until the total counts it.
        let Self {
            intake,
            management,
            commands,
            relay,
            state_read,
            state_read_cache,
            bulk,
            bulk_window,
            restore_metadata,
            credentials,
        } = *self;
        let mut total = 0_u64;
        for budget in [
            intake,
            management,
            commands,
            relay,
            state_read,
            state_read_cache,
            bulk,
            bulk_window,
            restore_metadata,
            credentials,
        ] {
            total = total.checked_add(budget.as_u64())?;
        }
        Some(ByteUnit::Byte(total))
    }
}

impl Default for MemoryBudgets {
    fn default() -> Self {
        crate::settings::default_config().budgets
    }
}

/// The largest single operation of each kind a node accepts. Every decoder bounds an untrusted
/// count against these before it allocates, and every incremental writer fails at them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OperationLimits {
    /// The complete encoded body of one relay batch, including its metadata.
    pub relay_encoded_bytes: ByteUnit,
    /// The decoded data one relay batch retains.
    pub relay_decoded_bytes: ByteUnit,
    /// The serialization and validation scratch one relay batch may occupy while it is converted.
    pub relay_scratch_bytes: ByteUnit,
    /// One semantic command.
    pub command_bytes: ByteUnit,
    /// The complete encoded body of one Raft replication batch. A batch carries whole commands, so
    /// it must hold the largest one beside the entries already gathered ahead of it.
    pub replication_batch_bytes: ByteUnit,
    /// How many decoded replication batches one follower keeps resident while its Raft core has
    /// not answered them. A follower answers a batch only after appending it durably, so batches
    /// decoded ahead of that answer stay charged; this is what bounds how many may.
    pub resident_replication_batches: NonZeroU32,
    /// One management or discovery event.
    pub management_event_bytes: ByteUnit,
    /// The application body a bulk transfer submits at a time.
    pub bulk_chunk_bytes: ByteUnit,
    /// The complete encoded header of one sealed runtime snapshot.
    pub snapshot_header_bytes: ByteUnit,
    /// The data one Arrow section of a sealed runtime snapshot decodes into. A snapshot larger
    /// than this is carried as more sections, never as one larger section.
    pub snapshot_section_bytes: ByteUnit,
    /// The data one non-Arrow record of a sealed runtime snapshot decodes into.
    pub snapshot_record_bytes: ByteUnit,
    /// How deeply a decoder may nest before it refuses the input.
    pub decoder_depth: NonZeroU32,
    /// The working memory one password hash or verification may allocate. A stored hash whose
    /// parameters need more is refused rather than verified outside the credentials budget.
    pub credential_working_bytes: ByteUnit,
}

impl Default for OperationLimits {
    fn default() -> Self {
        Self {
            relay_encoded_bytes: ByteUnit::Mebibyte(32),
            relay_decoded_bytes: ByteUnit::Mebibyte(32),
            relay_scratch_bytes: ByteUnit::Mebibyte(16),
            command_bytes: ByteUnit::Mebibyte(1),
            replication_batch_bytes: ByteUnit::Mebibyte(2),
            resident_replication_batches: NonZeroU32::new(4).unwrap_or(NonZeroU32::MIN),
            management_event_bytes: MANAGEMENT_EVENT_BYTES,
            bulk_chunk_bytes: ByteUnit::Kibibyte(64),
            snapshot_header_bytes: ByteUnit::Kibibyte(64),
            snapshot_section_bytes: ByteUnit::Mebibyte(8),
            snapshot_record_bytes: ByteUnit::Mebibyte(1),
            decoder_depth: NonZeroU32::new(64).unwrap_or(NonZeroU32::MIN),
            credential_working_bytes: CREDENTIAL_WORKING_BYTES,
        }
    }
}

impl OperationLimits {
    /// Everything one relay operation may hold at once: its encoded body, the data it decodes into
    /// and the scratch the conversion overlaps them with. Limits whose sum does not fit an address
    /// are a contradiction the node reports instead of a number it silently clamps.
    pub fn relay_operation_bytes(&self) -> Option<u64> {
        self.relay_encoded_bytes
            .as_u64()
            .checked_add(self.relay_decoded_bytes.as_u64())?
            .checked_add(self.relay_scratch_bytes.as_u64())
    }

    /// The working set for one sealed-snapshot section: its encoded form and the values it is
    /// built from or decoded into, plus bounded framing and collection overhead.
    pub fn snapshot_section_working_bytes(&self) -> Option<u64> {
        self.snapshot_section_bytes
            .as_u64()
            .checked_mul(2)?
            .checked_add(self.snapshot_header_bytes.as_u64())
    }

    /// One section working set beside the chunk a transfer is submitting at the same time.
    pub fn snapshot_section_operation_bytes(&self) -> Option<u64> {
        self.snapshot_section_working_bytes()?
            .checked_add(self.bulk_chunk_bytes.as_u64())
    }

    /// The normalized records and database journal one semantic command may hold while its
    /// applied state is synchronized. Normalization can turn one report archive into many keyed
    /// records, so this is wider than the encoded command itself while remaining fixed.
    pub fn command_state_storage_working_bytes(&self) -> Option<u64> {
        self.command_bytes
            .as_u64()
            .checked_mul(COMMAND_STATE_STORAGE_RESERVATION_MULTIPLIER)
    }

    /// The working memory each consensus vote and metadata read or write reserves from the
    /// management class: four management events. Every other management charge holds at most one
    /// event, so this is the class's largest operation and the smallest management budget a node
    /// can start with.
    pub fn management_storage_working_bytes(&self) -> Option<u64> {
        self.management_event_bytes
            .as_u64()
            .checked_mul(MANAGEMENT_STORAGE_RESERVATION_MULTIPLIER)
    }
}

/// The settings a node's executor is built from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExecutionConfig {
    pub workers: WorkerCounts,
    pub budgets: MemoryBudgets,
    pub limits: OperationLimits,
}

impl Default for ExecutionConfig {
    fn default() -> Self {
        crate::settings::default_config()
    }
}

/// The same settings after they have been checked against each other, with every byte budget
/// narrowed to the width a permit count is expressed in.
pub(crate) struct ValidatedConfig {
    pub(crate) workers: WorkerCounts,
    pub(crate) budgets: ValidatedBudgets,
    pub(crate) limits: OperationLimits,
}

pub(crate) struct ValidatedBudgets {
    pub(crate) intake: u32,
    pub(crate) management: u32,
    pub(crate) commands: u32,
    pub(crate) relay: u32,
    pub(crate) state_read: u32,
    pub(crate) state_read_cache: u32,
    pub(crate) bulk: u32,
    pub(crate) bulk_window: u32,
    pub(crate) restore_metadata: u32,
    pub(crate) credentials: u32,
}

/// A node whose limits contradict each other never starts, so no operation discovers the
/// contradiction by waiting forever for a budget that cannot hold it.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum ExecutionConfigError {
    #[error("the execution memory budgets of {budgets} exceed node memory {memory}")]
    MemoryBudgetExceeded { budgets: ByteUnit, memory: ByteUnit },
    #[error("CPU count {cpus} cannot be represented on this host")]
    CpuCountTooLarge { cpus: u64 },
    #[error("the execution worker counts do not add up to an addressable total")]
    UnaddressableWorkers,
    #[error(
        "the {workers} CPU admission places exceed CPU count {cpus}; each of the five independent \
         classes needs at least one place"
    )]
    CpuBudgetExceeded { workers: usize, cpus: u64 },
    #[error("the {class} worker count {workers} exceeds the primitive's {maximum} permits")]
    WorkerCountTooLarge {
        class: &'static str,
        workers: usize,
        maximum: usize,
    },
    #[error(
        "the {class} memory budget of {budget} bytes cannot hold its largest {operation} of \
         {required} bytes"
    )]
    BudgetBelowOperation {
        class: &'static str,
        operation: &'static str,
        budget: u64,
        required: u64,
    },
    #[error("the {class} memory budget of {budget} bytes cannot be counted in permits")]
    BudgetTooLarge { class: &'static str, budget: u64 },
    #[error("the {class} memory budget must be greater than zero")]
    EmptyBudget { class: &'static str },
    #[error("the configured relay operation limits do not add up to an addressable size")]
    UnaddressableRelayOperation,
    #[error("the configured snapshot section limits do not add up to an addressable size")]
    UnaddressableSnapshotSection,
    #[error(
        "one replication batch of {batch} bytes cannot hold a semantic command of {command} bytes \
         beside the entries gathered ahead of it"
    )]
    ReplicationBatchBelowCommandPair { batch: u64, command: u64 },
    #[error("the configured replication batch limits do not add up to an addressable size")]
    UnaddressableReplicationBatch,
    #[error("the configured command storage limits do not add up to an addressable size")]
    UnaddressableCommandStorage,
    #[error("the configured management storage limits do not add up to an addressable size")]
    UnaddressableManagementStorage,
}

impl ExecutionConfig {
    pub(crate) fn validate(self) -> Result<ValidatedConfig, Report<ExecutionConfigError>> {
        // A blocked channel must not exhaust the capacity another maximum-size channel needs, so
        // the relay budget holds two independent maximum-size operations.
        let relay_required = match self.limits.relay_operation_bytes() {
            Some(operation) => match operation.checked_mul(2) {
                Some(pair) => pair,
                None => {
                    return Err(Report::new(
                        ExecutionConfigError::UnaddressableRelayOperation,
                    ));
                }
            },
            None => {
                return Err(Report::new(
                    ExecutionConfigError::UnaddressableRelayOperation,
                ));
            }
        };
        // A bulk transfer holds one sealed section and the chunk it is moving at the same time, so
        // the bulk budget is validated against that pair rather than against the chunk alone.
        let Some(bulk_required) = self.limits.snapshot_section_operation_bytes() else {
            return Err(Report::new(
                ExecutionConfigError::UnaddressableSnapshotSection,
            ));
        };
        // A replication batch gathers entries up to one command's worth and then admits the next
        // whole command, so it has to hold that pair. The command budget holds one batch being
        // encoded beside one being decoded.
        let command_pair = self
            .limits
            .command_bytes
            .as_u64()
            .checked_mul(2)
            .ok_or_else(|| Report::new(ExecutionConfigError::UnaddressableReplicationBatch))?;
        if self.limits.replication_batch_bytes.as_u64() < command_pair {
            return Err(Report::new(
                ExecutionConfigError::ReplicationBatchBelowCommandPair {
                    batch: self.limits.replication_batch_bytes.as_u64(),
                    command: self.limits.command_bytes.as_u64(),
                },
            ));
        }
        // A follower keeps every decoded batch charged until its Raft core answers it, and it
        // encodes that answer against this same class. The budget therefore has to hold the whole
        // resident window beside one batch being encoded: a window that filled the class would
        // leave no room to produce the answer that releases it.
        let resident_batches = u64::from(self.limits.resident_replication_batches.get());
        let Some(charged_batches) = resident_batches.checked_add(1) else {
            return Err(Report::new(
                ExecutionConfigError::UnaddressableReplicationBatch,
            ));
        };
        let Some(replication_required) =
            charged_batches.checked_mul(self.limits.replication_batch_bytes.as_u64())
        else {
            return Err(Report::new(
                ExecutionConfigError::UnaddressableReplicationBatch,
            ));
        };
        let Some(storage_required) = self.limits.command_state_storage_working_bytes() else {
            return Err(Report::new(
                ExecutionConfigError::UnaddressableCommandStorage,
            ));
        };
        // A follower keeps its resident window charged while the durable append of those entries
        // waits for one command state storage working set from this same class. The budget holds
        // both at once, so that append never waits for room only its own window can release; it
        // waits only for room other work frees.
        let Some(resident_window) =
            resident_batches.checked_mul(self.limits.replication_batch_bytes.as_u64())
        else {
            return Err(Report::new(
                ExecutionConfigError::UnaddressableReplicationBatch,
            ));
        };
        let Some(follower_required) = resident_window.checked_add(storage_required) else {
            return Err(Report::new(
                ExecutionConfigError::UnaddressableCommandStorage,
            ));
        };
        let (commands_operation, commands_required) = if follower_required >= replication_required {
            (
                "resident replication batches beside one command state storage working set",
                follower_required,
            )
        } else {
            (
                "resident replication batches beside one being encoded",
                replication_required,
            )
        };
        // Every consensus vote and metadata read or write reserves the management storage working
        // set, the class's largest operation. A budget below it would let the node open its stores
        // and then fail each of those operations, so the node refuses to start instead.
        let Some(management_required) = self.limits.management_storage_working_bytes() else {
            return Err(Report::new(
                ExecutionConfigError::UnaddressableManagementStorage,
            ));
        };
        Ok(ValidatedConfig {
            workers: self.workers,
            budgets: ValidatedBudgets {
                intake: permits(
                    MemoryClass::Intake.as_str(),
                    self.budgets.intake,
                    "request input",
                    1,
                )?,
                management: permits(
                    MemoryClass::Management.as_str(),
                    self.budgets.management,
                    "consensus vote or metadata write",
                    management_required,
                )?,
                commands: permits(
                    MemoryClass::Commands.as_str(),
                    self.budgets.commands,
                    commands_operation,
                    commands_required,
                )?,
                relay: permits(
                    MemoryClass::Relay.as_str(),
                    self.budgets.relay,
                    "pair of relay operations",
                    relay_required,
                )?,
                state_read: permits(
                    MemoryClass::StateRead.as_str(),
                    self.budgets.state_read,
                    "pair of relay operations",
                    relay_required,
                )?,
                state_read_cache: permits(
                    MemoryClass::StateReadCache.as_str(),
                    self.budgets.state_read_cache,
                    "pair of relay operations",
                    relay_required,
                )?,
                bulk: permits(
                    MemoryClass::Bulk.as_str(),
                    self.budgets.bulk,
                    "sealed snapshot section beside one body chunk",
                    bulk_required,
                )?,
                // The window each bulk stream backs is the transport's setting, so the transport
                // checks that this budget holds one when it binds.
                bulk_window: permits(
                    MemoryClass::BulkWindow.as_str(),
                    self.budgets.bulk_window,
                    "bulk stream receive window",
                    1,
                )?,
                restore_metadata: permits(
                    MemoryClass::RestoreMetadata.as_str(),
                    self.budgets.restore_metadata,
                    "retained archive metadata",
                    1,
                )?,
                credentials: permits(
                    MemoryClass::Credentials.as_str(),
                    self.budgets.credentials,
                    "password hash",
                    self.limits.credential_working_bytes.as_u64(),
                )?,
            },
            limits: self.limits,
        })
    }
}

fn permits(
    class: &'static str,
    budget: ByteUnit,
    operation: &'static str,
    required: u64,
) -> Result<u32, Report<ExecutionConfigError>> {
    let budget = budget.as_u64();
    if budget == 0 {
        return Err(Report::new(ExecutionConfigError::EmptyBudget { class }));
    }
    if budget < required {
        return Err(Report::new(ExecutionConfigError::BudgetBelowOperation {
            class,
            operation,
            budget,
            required,
        }));
    }
    u32::try_from(budget)
        .map_err(|_| Report::new(ExecutionConfigError::BudgetTooLarge { class, budget }))
}
