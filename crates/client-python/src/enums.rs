//! The enumerations a Python host reads and passes, with the stable value of every variant.
//!
//! Layer: edges.
//! - **Owns.** One Python class per enumeration of the host session runtime, whose members are
//!   spelled as constants and compare equal to the runtime's stable values, and the conversions
//!   between each class and the runtime's own enumeration.
//! - **Depends on.** The host session runtime's enumerations and the Rust client's TLS
//!   requirement.
//! - **Must not know.** What any value means; the runtime and the Rust client decide that.

use nervix_client_core::TlsRequirement;
use nervix_client_host as host;
use pyo3::prelude::*;

/// Declares a Python enumeration over one of the host session runtime's, with the same stable
/// values, and the conversions between the two.
macro_rules! host_enum {
    (
        $(#[$meta:meta])*
        $name:ident from $host:ident {
            $($variant:ident = $value:literal as $python:literal,)+
        }
    ) => {
        $(#[$meta])*
        #[pyclass(eq, eq_int, frozen, hash, from_py_object, module = "nervix_client")]
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
        pub(crate) enum $name {
            $(#[pyo3(name = $python)] $variant = $value,)+
        }

        impl From<host::$host> for $name {
            fn from(value: host::$host) -> Self {
                match value {
                    $(host::$host::$variant => Self::$variant,)+
                }
            }
        }

        impl From<$name> for host::$host {
            fn from(value: $name) -> Self {
                match value {
                    $($name::$variant => Self::$variant,)+
                }
            }
        }
    };
}

host_enum! { EntityLabelViewKind from EntityLabelViewKind {
    Committed = 1 as "COMMITTED",
    Staged = 2 as "STAGED",
} }

host_enum! { UserInspectionKind from UserInspectionKind {
    Directory = 1 as "DIRECTORY",
    CurrentUser = 2 as "CURRENT_USER",
    Description = 3 as "DESCRIPTION",
    CreateDeclaration = 4 as "CREATE_DECLARATION",
    Refused = 5 as "REFUSED",
} }

host_enum! { UserAccessStatus from UserAccessStatus {
    Enabled = 1 as "ENABLED",
    Disabled = 2 as "DISABLED",
} }

host_enum! { UserInspectionRefusal from UserInspectionRefusal {
    InvalidLimit = 1 as "INVALID_LIMIT",
    UserNotFound = 2 as "USER_NOT_FOUND",
    ReplyTooLarge = 3 as "REPLY_TOO_LARGE",
} }

host_enum! { DiscardedWorkKind from DiscardedWorkKind {
    UndeliveredRecords = 1 as "UNDELIVERED_RECORDS",
    HeldRows = 2 as "HELD_ROWS",
    WaitingRecords = 3 as "WAITING_RECORDS",
    WaitingMessages = 4 as "WAITING_MESSAGES",
    RetainedPayloads = 5 as "RETAINED_PAYLOADS",
    RelayMessages = 6 as "RELAY_MESSAGES",
    UnprocessedMessages = 7 as "UNPROCESSED_MESSAGES",
} }

host_enum! { StopEnding from StopEnding {
    Completed = 1 as "COMPLETED",
    EnforcedByOperator = 2 as "ENFORCED_BY_OPERATOR",
    EnforcedByLicensing = 3 as "ENFORCED_BY_LICENSING",
} }

host_enum! { StopCutKind from StopCutKind {
    NodeWorkInMotion = 1 as "NODE_WORK_IN_MOTION",
    RelayBatchesInMotion = 2 as "RELAY_BATCHES_IN_MOTION",
    RelayAdmitting = 3 as "RELAY_ADMITTING",
    EmitterRecordsInMotion = 4 as "EMITTER_RECORDS_IN_MOTION",
    PublishOnTheWire = 5 as "PUBLISH_ON_THE_WIRE",
    ReordererRows = 6 as "REORDERER_ROWS",
    CorrelatorRecords = 7 as "CORRELATOR_RECORDS",
    RequiredWaitMessages = 8 as "REQUIRED_WAIT_MESSAGES",
    EmitterUndelivered = 9 as "EMITTER_UNDELIVERED",
    BranchLimitEntry = 10 as "BRANCH_LIMIT_ENTRY",
    RelayBatches = 11 as "RELAY_BATCHES",
    NodeBatches = 12 as "NODE_BATCHES",
    IngestorPauseBuffer = 13 as "INGESTOR_PAUSE_BUFFER",
} }

host_enum! { StopCutReason from StopCutReason {
    Enforcement = 1 as "ENFORCEMENT",
    NotSavedYet = 2 as "NOT_SAVED_YET",
    SessionEnded = 3 as "SESSION_ENDED",
} }

host_enum! { StateChangeOperation from StateChangeOperation {
    Delete = 1 as "DELETE",
    Update = 2 as "UPDATE",
} }

host_enum! { PartitionChangeOutcome from PartitionChangeOutcome {
    Applied = 1 as "APPLIED",
    Cancelled = 2 as "CANCELLED",
    Failed = 3 as "FAILED",
} }

host_enum! { StateChangeCancellation from StateChangeCancellation {
    Requested = 1 as "REQUESTED",
    LimitPassed = 2 as "LIMIT_PASSED",
    TargetChanged = 3 as "TARGET_CHANGED",
} }

host_enum! { StateChangeFailure from StateChangeFailure {
    ConditionFailed = 1 as "CONDITION_FAILED",
    RowsTooLarge = 2 as "ROWS_TOO_LARGE",
    Interrupted = 3 as "INTERRUPTED",
    Refused = 4 as "REFUSED",
    AssignmentFailed = 5 as "ASSIGNMENT_FAILED",
    GuestRefused = 6 as "GUEST_REFUSED",
    GuestTrapped = 7 as "GUEST_TRAPPED",
    GuestLimitExceeded = 8 as "GUEST_LIMIT_EXCEEDED",
    GuestInvalidReply = 9 as "GUEST_INVALID_REPLY",
    GuestFailed = 10 as "GUEST_FAILED",
} }

host_enum! { SyncLevel from SyncLevel {
    DurableToOwner = 1 as "DURABLE_TO_OWNER",
    DurableToReplicas = 2 as "DURABLE_TO_REPLICAS",
    DurableToAllReplicas = 3 as "DURABLE_TO_ALL_REPLICAS",
    InMemoryToReplicas = 4 as "IN_MEMORY_TO_REPLICAS",
    InMemoryToAllReplicas = 5 as "IN_MEMORY_TO_ALL_REPLICAS",
} }

host_enum! { SyncEnding from SyncEnding {
    Reached = 1 as "REACHED",
    CancelledByRequest = 2 as "CANCELLED_BY_REQUEST",
    CancelledByLimit = 3 as "CANCELLED_BY_LIMIT",
    CancelledByStop = 4 as "CANCELLED_BY_STOP",
    CancelledByLeadershipLoss = 5 as "CANCELLED_BY_LEADERSHIP_LOSS",
    Failed = 6 as "FAILED",
} }

host_enum! { PartitionSyncOutcome from PartitionSyncOutcome {
    Reached = 1 as "REACHED",
    Cancelled = 2 as "CANCELLED",
    Failed = 3 as "FAILED",
} }

host_enum! { SyncWaitKind from SyncWaitKind {
    NoOwner = 1 as "NO_OWNER",
    Owner = 2 as "OWNER",
    Save = 3 as "SAVE",
    Capacity = 4 as "CAPACITY",
    Servers = 5 as "SERVERS",
    Replicas = 6 as "REPLICAS",
} }

host_enum! { SyncFailure from SyncFailure {
    OwnerLost = 1 as "OWNER_LOST",
    SaveFailed = 2 as "SAVE_FAILED",
} }

host_enum! { OwnershipStateComponent from OwnershipStateComponent {
    BranchAggregated = 1 as "BRANCH_AGGREGATED",
    BranchLifecycle = 2 as "BRANCH_LIFECYCLE",
    Deduplicator = 3 as "DEDUPLICATOR",
    KafkaOffsets = 4 as "KAFKA_OFFSETS",
    MaterializedRelay = 5 as "MATERIALIZED_RELAY",
    WasmProcessor = 6 as "WASM_PROCESSOR",
    WindowProcessor = 7 as "WINDOW_PROCESSOR",
    Inferencer = 8 as "INFERENCER",
    ReordererRows = 9 as "REORDERER_ROWS",
    CorrelatorRecords = 10 as "CORRELATOR_RECORDS",
    RequiredWaitMessages = 11 as "REQUIRED_WAIT_MESSAGES",
    EmitterUncommittedRecords = 12 as "EMITTER_UNCOMMITTED_RECORDS",
    IcebergStagedRows = 13 as "ICEBERG_STAGED_ROWS",
    RateLimitAllowances = 14 as "RATE_LIMIT_ALLOWANCES",
} }

host_enum! { PlanBasis from PlanBasis {
    Request = 1 as "REQUEST",
    Maximum = 2 as "MAXIMUM",
} }

host_enum! { MemoryRoomBound from MemoryRoomBound {
    Data = 1 as "DATA",
    AvailableRam = 2 as "AVAILABLE_RAM",
    ControlGroup = 3 as "CONTROL_GROUP",
} }

host_enum! { PhysicalMemoryClass from PhysicalMemoryClass {
    Host = 1 as "HOST",
    Gpu = 2 as "GPU",
} }

host_enum! { LimitedResource from LimitedResource {
    WindowState = 1 as "WINDOW_STATE",
    CarriedState = 2 as "CARRIED_STATE",
    GuestMemory = 3 as "GUEST_MEMORY",
    GuestTables = 4 as "GUEST_TABLES",
} }

host_enum! { UncountedReason from UncountedReason {
    WithoutServer = 1 as "WITHOUT_SERVER",
    Unanswered = 2 as "UNANSWERED",
    NotInstalled = 3 as "NOT_INSTALLED",
} }

host_enum! { InspectionRejection from InspectionRejection {
    UnknownEntity = 1 as "UNKNOWN_ENTITY",
    NotMaterialized = 2 as "NOT_MATERIALIZED",
    InvalidSelection = 3 as "INVALID_SELECTION",
    InvalidLimit = 4 as "INVALID_LIMIT",
    StaleContinuation = 5 as "STALE_CONTINUATION",
    OwnerUnavailable = 6 as "OWNER_UNAVAILABLE",
    NotReady = 7 as "NOT_READY",
    Deadline = 8 as "DEADLINE",
    ReplyTooLarge = 9 as "REPLY_TOO_LARGE",
    UnknownTable = 10 as "UNKNOWN_TABLE",
    UnknownColumn = 11 as "UNKNOWN_COLUMN",
    InvalidCondition = 12 as "INVALID_CONDITION",
} }

host_enum! { InspectionColumnScope from InspectionColumnScope {
    Partition = 1 as "PARTITION",
    Branch = 2 as "BRANCH",
    State = 3 as "STATE",
    OrderingKey = 4 as "ORDERING_KEY",
    CorrelationKey = 5 as "CORRELATION_KEY",
} }

host_enum! { InspectionBranchFailureReason from InspectionBranchFailureReason {
    ModuleCompilation = 1 as "MODULE_COMPILATION",
    Instantiation = 2 as "INSTANTIATION",
    Initialization = 3 as "INITIALIZATION",
    StateRestore = 4 as "STATE_RESTORE",
    Trap = 5 as "TRAP",
    LimitExceeded = 6 as "LIMIT_EXCEEDED",
    InvalidReply = 7 as "INVALID_REPLY",
    GuestRefused = 8 as "GUEST_REFUSED",
    Deadline = 9 as "DEADLINE",
} }

host_enum! { InspectionStage from InspectionStage {
    Live = 1 as "LIVE",
    Stored = 2 as "STORED",
} }

host_enum! { InspectionUnitKind from InspectionUnitKind {
    Single = 1 as "SINGLE",
    Partition = 2 as "PARTITION",
    Instance = 3 as "INSTANCE",
} }

host_enum! {
    /// The kind of a failure, which names the exception class it raises.
    FailureKind from FailureKind {
        InvalidArgument = 1 as "INVALID_ARGUMENT",
        Connect = 2 as "CONNECT",
        Transport = 3 as "TRANSPORT",
        Uncertain = 4 as "UNCERTAIN",
        Rejected = 5 as "REJECTED",
        Deadline = 6 as "DEADLINE",
        Cancelled = 7 as "CANCELLED",
        Overflow = 8 as "OVERFLOW",
        Protocol = 9 as "PROTOCOL",
        Type = 10 as "TYPE",
        Closed = 11 as "CLOSED",
        Interrupted = 12 as "INTERRUPTED",
        ReopenRequired = 13 as "REOPEN_REQUIRED",
        Fatal = 14 as "FATAL",
        AuthenticationRevoked = 15 as "AUTHENTICATION_REVOKED",
    }
}

host_enum! {
    /// What became of a command.
    Disposition from Disposition {
        Completed = 1 as "COMPLETED",
        Failed = 2 as "FAILED",
        NotLeader = 3 as "NOT_LEADER",
        TransactionDetached = 4 as "TRANSACTION_DETACHED",
        TransactionTakenOver = 5 as "TRANSACTION_TAKEN_OVER",
        OutcomeUnknown = 6 as "OUTCOME_UNKNOWN",
        ExecutionReferenceConflict = 7 as "EXECUTION_REFERENCE_CONFLICT",
        ExecutionReferenceExpired = 8 as "EXECUTION_REFERENCE_EXPIRED",
        PreviewStale = 9 as "PREVIEW_STALE",
        UserNotFound = 10 as "USER_NOT_FOUND",
        PasswordTooShort = 11 as "PASSWORD_TOO_SHORT",
        PasswordTooLong = 12 as "PASSWORD_TOO_LONG",
        Unchanged = 13 as "UNCHANGED",
        UserAccessSelfTarget = 14 as "USER_ACCESS_SELF_TARGET",
        LastEnabledUser = 15 as "LAST_ENABLED_USER",
    }
}

host_enum! {
    /// Why a resource upload failed.
    UploadFailure from UploadFailure {
        InvalidStream = 1 as "INVALID_STREAM",
        ResourceNotDeclared = 2 as "RESOURCE_NOT_DECLARED",
        SizeMismatch = 3 as "SIZE_MISMATCH",
        QuotaExceeded = 4 as "QUOTA_EXCEEDED",
        InstallationFailed = 5 as "INSTALLATION_FAILED",
        IdentityConflict = 6 as "IDENTITY_CONFLICT",
    }
}

host_enum! {
    /// What a subscription event reports.
    EventKind from EventKind {
        Rows = 1 as "ROWS",
        DeliveryLost = 2 as "DELIVERY_LOST",
        RowsSkipped = 3 as "ROWS_SKIPPED",
        Ended = 4 as "ENDED",
        Interrupted = 5 as "INTERRUPTED",
        ConsumerOverflow = 6 as "CONSUMER_OVERFLOW",
        RestorationFailed = 7 as "RESTORATION_FAILED",
    }
}

host_enum! {
    /// Why a subscription's generation ended: the server ended it, or a new session refused for
    /// good to open it again.
    EndReason from EndReason {
        RelayRemoved = 1 as "RELAY_REMOVED",
        RelayChanged = 2 as "RELAY_CHANGED",
    }
}

host_enum! {
    /// Why a session refused for now to open an interrupted subscription again, or to attach an
    /// interrupted clock again. A clock's restoration reports only `IN_TRANSACTION`, `REJECTED`
    /// or `FAILED`.
    RestorationCause from RestorationCause {
        InTransaction = 1 as "IN_TRANSACTION",
        InvalidStatement = 2 as "INVALID_STATEMENT",
        NameInUse = 3 as "NAME_IN_USE",
        InvalidFilter = 4 as "INVALID_FILTER",
        Unavailable = 5 as "UNAVAILABLE",
        Rejected = 6 as "REJECTED",
        Failed = 7 as "FAILED",
    }
}

host_enum! {
    /// What a restoration the session refused for now waits for before the session sends it
    /// again. Only `RETRY` has a length; every other wait ends at its event. A clock's
    /// restoration never waits for `ANNOUNCEMENT`.
    RestorationWait from RestorationWaitKind {
        Announcement = 1 as "ANNOUNCEMENT",
        TransactionEnd = 2 as "TRANSACTION_END",
        RequestAnswered = 3 as "REQUEST_ANSWERED",
        Retry = 4 as "RETRY",
    }
}

host_enum! {
    /// What a cell holds: a value, a null, or a value the server withheld.
    CellState from CellState {
        Value = 1 as "VALUE",
        Null = 2 as "NULL",
        Redacted = 3 as "REDACTED",
    }
}

host_enum! {
    /// One level of a field's type: a scalar, a decimal of its level's digits, or one of the two
    /// kinds of list.
    FieldType from FieldType {
        U8 = 1 as "U8",
        I8 = 2 as "I8",
        U16 = 3 as "U16",
        I16 = 4 as "I16",
        U32 = 5 as "U32",
        I32 = 6 as "I32",
        U64 = 7 as "U64",
        I64 = 8 as "I64",
        F32 = 9 as "F32",
        F64 = 10 as "F64",
        Bool = 11 as "BOOL",
        String = 12 as "STRING",
        Bytes = 13 as "BYTES",
        Datetime = 14 as "DATETIME",
        FixedList = 15 as "FIXED_LIST",
        List = 16 as "LIST",
        Duration = 17 as "DURATION",
        Decimal = 18 as "DECIMAL",
    }
}

host_enum! {
    /// Which cells of an event a column is read from: its rows, or its branch key.
    Part from Part {
        Rows = 1 as "ROWS",
        BranchKey = 2 as "BRANCH_KEY",
    }
}

host_enum! {
    /// What a domain clock event reports.
    ClockEventKind from ClockEventKind {
        State = 1 as "STATE",
        Tick = 2 as "TICK",
        Ended = 3 as "ENDED",
        Interrupted = 4 as "INTERRUPTED",
        RestorationFailed = 5 as "RESTORATION_FAILED",
    }
}

host_enum! {
    /// The installation state of one clock generation.
    ClockState from ClockState {
        Stopped = 1 as "STOPPED",
        Uninstalled = 2 as "UNINSTALLED",
        Unpaced = 3 as "UNPACED",
        Paced = 4 as "PACED",
    }
}

host_enum! {
    /// Why the server ended an attachment to a domain clock.
    ClockEndReason from ClockEndReason {
        DomainRemoved = 1 as "DOMAIN_REMOVED",
    }
}

host_enum! {
    /// How urgently a server notice asks for an operator's attention.
    NoticeLevel from NoticeLevel {
        Info = 1 as "INFO",
        Warning = 2 as "WARNING",
        Error = 3 as "ERROR",
    }
}

host_enum! {
    /// What a server notice reports, which a host routes the notice by instead of its text.
    NoticeKind from NoticeKind {
        Membership = 1 as "MEMBERSHIP",
        Leadership = 2 as "LEADERSHIP",
        ClusterParameters = 3 as "CLUSTER_PARAMETERS",
        Runtime = 4 as "RUNTIME",
        ControlPlane = 5 as "CONTROL_PLANE",
        Licensing = 6 as "LICENSING",
    }
}

host_enum! {
    /// Whether a producer or a consumer is attached.
    EndpointState from EndpointState {
        Active = 1 as "ACTIVE",
        Interrupted = 2 as "INTERRUPTED",
        Restoring = 3 as "RESTORING",
        ReopenRequired = 4 as "REOPEN_REQUIRED",
        Closed = 5 as "CLOSED",
    }
}

host_enum! {
    /// Why the server refused to open a producer or a consumer.
    OpenRefusal from OpenRefusal {
        DomainNotFound = 1 as "DOMAIN_NOT_FOUND",
        DomainStopped = 2 as "DOMAIN_STOPPED",
        EndpointNotFound = 3 as "ENDPOINT_NOT_FOUND",
        NotClientEndpoint = 4 as "NOT_CLIENT_ENDPOINT",
        EndpointUnavailable = 5 as "ENDPOINT_UNAVAILABLE",
        SchemaMismatch = 6 as "SCHEMA_MISMATCH",
        TooManyEndpoints = 7 as "TOO_MANY_ENDPOINTS",
        SessionCapacityExhausted = 8 as "SESSION_CAPACITY_EXHAUSTED",
        InvalidLimits = 9 as "INVALID_LIMITS",
        InTransaction = 10 as "IN_TRANSACTION",
    }
}

host_enum! {
    /// Why a producer or a consumer has to be opened again.
    ReopenReason from ReopenReason {
        DomainStopped = 1 as "DOMAIN_STOPPED",
        EndpointRemoved = 2 as "ENDPOINT_REMOVED",
        SchemaChanged = 3 as "SCHEMA_CHANGED",
        ContractChanged = 4 as "CONTRACT_CHANGED",
        GenerationChanged = 5 as "GENERATION_CHANGED",
        ProtocolViolated = 6 as "PROTOCOL_VIOLATED",
        Refused = 7 as "REFUSED",
    }
}

host_enum! {
    /// How an endpoint's acknowledgements may be outstanding.
    WindowKind from WindowKind {
        Sequential = 1 as "SEQUENTIAL",
        Parallel = 2 as "PARALLEL",
    }
}

host_enum! {
    /// Whether a producer's batches are admitted.
    Admission from Admission {
        Open = 1 as "OPEN",
        Suspended = 2 as "SUSPENDED",
    }
}

host_enum! {
    /// What the server did with a settlement of a delivery.
    Settlement from Settlement {
        Confirmed = 1 as "CONFIRMED",
        StaleReference = 2 as "STALE_REFERENCE",
        WrongConsumer = 3 as "WRONG_CONSUMER",
        InvalidReason = 4 as "INVALID_REASON",
        ConsumerEnded = 5 as "CONSUMER_ENDED",
    }
}

host_enum! {
    /// What became of a submitted batch.
    SubmissionResult from SubmissionResult {
        NotAdmitted = 1 as "NOT_ADMITTED",
        Completed = 2 as "COMPLETED",
        RowOutcomes = 3 as "ROW_OUTCOMES",
        OutcomeUnknown = 4 as "OUTCOME_UNKNOWN",
    }
}

host_enum! {
    /// Why a batch was not admitted.
    SubmissionRefusal from SubmissionRefusal {
        InvalidBatch = 1 as "INVALID_BATCH",
        Suspended = 2 as "SUSPENDED",
        Busy = 3 as "BUSY",
        Draining = 4 as "DRAINING",
        ProducerEnded = 5 as "PRODUCER_ENDED",
        CreditExceeded = 6 as "CREDIT_EXCEEDED",
    }
}

host_enum! {
    /// What made a refused batch invalid.
    BatchDefect from BatchDefect {
        Malformed = 1 as "MALFORMED",
        UnexpectedMessage = 2 as "UNEXPECTED_MESSAGE",
        Compressed = 3 as "COMPRESSED",
        SchemaMismatch = 4 as "SCHEMA_MISMATCH",
        NotOneBatch = 5 as "NOT_ONE_BATCH",
        TooManyRows = 6 as "TOO_MANY_ROWS",
        TooLarge = 7 as "TOO_LARGE",
        InvalidData = 8 as "INVALID_DATA",
    }
}

host_enum! {
    /// The result of a submitted row that did not complete.
    SubmissionRowResult from SubmissionRowResult {
        AckTimedOut = 1 as "ACK_TIMED_OUT",
        Rejected = 2 as "REJECTED",
        Interrupted = 3 as "INTERRUPTED",
        Throttled = 4 as "THROTTLED",
        NotTaken = 5 as "NOT_TAKEN",
    }
}

host_enum! {
    /// Why no terminal result could be established for a batch.
    Uncertainty from Uncertainty {
        OwnerLost = 2 as "OWNER_LOST",
        SessionLost = 3 as "SESSION_LOST",
    }
}

host_enum! {
    /// Whether a completion page could be computed.
    CompletionStatus from CompletionStatus {
        Ready = 1 as "READY",
        MissingContext = 2 as "MISSING_CONTEXT",
        StaleContext = 3 as "STALE_CONTEXT",
        LookupFailed = 4 as "LOOKUP_FAILED",
    }
}

host_enum! {
    /// What a completion candidate inserts.
    CompletionKind from CompletionKind {
        Text = 1 as "TEXT",
        LocalDirectoryLookup = 2 as "LOCAL_DIRECTORY_LOOKUP",
    }
}

/// Whether a session may reach its server over plaintext.
#[pyclass(eq, eq_int, frozen, hash, from_py_object, module = "nervix_client")]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Tls {
    /// TLS is used when the server's address asks for it.
    #[pyo3(name = "PREFERRED")]
    Preferred = 1,
    /// A server address that is not TLS is refused before anything is sent.
    #[pyo3(name = "REQUIRED")]
    Required = 2,
}

impl From<Tls> for TlsRequirement {
    fn from(tls: Tls) -> Self {
        match tls {
            Tls::Preferred => Self::Preferred,
            Tls::Required => Self::Required,
        }
    }
}

/// Adds the shared vocabulary used by typed inspection views, in declaration order.
fn register_inspection_enums(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<EntityLabelViewKind>()?;
    module.add_class::<InspectionRejection>()?;
    module.add_class::<InspectionColumnScope>()?;
    module.add_class::<InspectionBranchFailureReason>()?;
    module.add_class::<InspectionStage>()?;
    module.add_class::<InspectionUnitKind>()?;
    module.add_class::<UserInspectionKind>()?;
    module.add_class::<UserAccessStatus>()?;
    module.add_class::<UserInspectionRefusal>()?;
    Ok(())
}

/// Adds the vocabulary the typed command reports use, in declaration order.
fn register_report_enums(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<DiscardedWorkKind>()?;
    module.add_class::<StopEnding>()?;
    module.add_class::<StopCutKind>()?;
    module.add_class::<StopCutReason>()?;
    module.add_class::<StateChangeOperation>()?;
    module.add_class::<PartitionChangeOutcome>()?;
    module.add_class::<StateChangeCancellation>()?;
    module.add_class::<StateChangeFailure>()?;
    module.add_class::<SyncLevel>()?;
    module.add_class::<SyncEnding>()?;
    module.add_class::<PartitionSyncOutcome>()?;
    module.add_class::<SyncWaitKind>()?;
    module.add_class::<SyncFailure>()?;
    module.add_class::<OwnershipStateComponent>()?;
    module.add_class::<PlanBasis>()?;
    module.add_class::<MemoryRoomBound>()?;
    module.add_class::<PhysicalMemoryClass>()?;
    module.add_class::<LimitedResource>()?;
    module.add_class::<UncountedReason>()?;
    Ok(())
}

/// Adds the vocabulary of producers and their submissions, in declaration order.
fn register_producer_enums(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<Admission>()?;
    module.add_class::<Settlement>()?;
    module.add_class::<SubmissionResult>()?;
    module.add_class::<SubmissionRefusal>()?;
    module.add_class::<BatchDefect>()?;
    module.add_class::<SubmissionRowResult>()?;
    module.add_class::<Uncertainty>()?;
    Ok(())
}

/// Adds every enumeration to the module.
pub(crate) fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    register_inspection_enums(module)?;
    register_report_enums(module)?;
    module.add_class::<FailureKind>()?;
    module.add_class::<Disposition>()?;
    module.add_class::<UploadFailure>()?;
    module.add_class::<EventKind>()?;
    module.add_class::<EndReason>()?;
    module.add_class::<RestorationCause>()?;
    module.add_class::<RestorationWait>()?;
    module.add_class::<CellState>()?;
    module.add_class::<FieldType>()?;
    module.add_class::<Part>()?;
    module.add_class::<ClockEventKind>()?;
    module.add_class::<ClockState>()?;
    module.add_class::<ClockEndReason>()?;
    module.add_class::<NoticeLevel>()?;
    module.add_class::<NoticeKind>()?;
    module.add_class::<EndpointState>()?;
    module.add_class::<OpenRefusal>()?;
    module.add_class::<ReopenReason>()?;
    module.add_class::<WindowKind>()?;
    register_producer_enums(module)?;
    module.add_class::<CompletionStatus>()?;
    module.add_class::<CompletionKind>()?;
    module.add_class::<Tls>()?;
    Ok(())
}
