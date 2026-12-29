//! The bounded execution and transient-memory admission a Nervix node runs its variable-size work
//! through.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The data-path, password and control semaphores, native blocking dispatch, the
//!   connector semaphore, the mechanism for the consensus store's ordered lane, the byte budgets
//!   that back the allocations that job performs, the cancellation boundary it checks between
//!   bounded units, and the incremental writer that fails at its budget boundary instead of
//!   growing past it. It is the only entry point for variable-size encoding, decoding, validation,
//!   hashing, compilation, program execution, snapshot construction, synchronous filesystem or
//!   database work and admitted connector control I/O. It also owns the node's total of the memory
//!   its graphs hold, with a line for each kind of holder, which holders report to through handles
//!   they resolve when they are bound, and the node's limit on that total, Data, with the four
//!   extras beyond it and the order in which waiting work is served. It also declares the caller-driven native
//!   runtime profile, validating its threads and stacks against the same CPU, semaphore and
//!   connector capacities before constructing a runtime. Work that consumes CPU and cannot yield,
//!   password hashing and connector driver calls run behind semaphores of their own because they
//!   can retain a thread beyond other work's latency or cancellation budget.
//! - **Depends on.** The primitive boundary for its atomics, semaphores and clock and for the
//!   mechanisms that run a job on the runtime's blocking threads or on the selected modeled
//!   scheduler. Also the byte
//!   vocabulary its budgets are configured in and the vocabulary's typed setting declarations.
//! - **Must not know.** What a job computes. It admits, charges, runs and cancels; it decides
//!   nothing about relays, branches, domains, peers, graphs or the cluster.
//!
//! Reserve the memory an operation will allocate before submitting its blocking job. A submission
//! that is dropped before a worker takes it releases its
//! reservation with it; a submission already running keeps its reservation until the work actually
//! exits, because the memory is still allocated until then.
//!
//! Work in motion reserves in the node's total, by its kind ([`DataKind`]): a source's new work and
//! a batch arriving from another node within Data, work the node has accepted within Data and its
//! own extra. Accepted work is served first, then arriving batches, then sources, so a source whose
//! read finds no room stops reading while the work the node took in finishes. Other memory is
//! charged to a memory class.
//!
//! A full class or total is backpressure, never a refusal. A memory charge waits for room, and
//! a job that finds every permit of its semaphore held waits for one, ahead of any job asking
//! afterwards. Nothing bounds how many jobs wait. The caller bounds either wait
//! by dropping the future, which gives up its place in line and returns what it holds. Admission
//! fails only for an operation larger than its whole class or than its kind may ever hold of the
//! total, which could never fit, and once the executor admits no more work.
//!
//! Nothing waits for room while it holds part of the same budget: a queued charge of a class takes
//! every byte its class frees until it is satisfied, and a request of the total waits for its whole
//! size, so either could stall behind the very bytes its owner holds. An
//! owner takes the whole charge an operation needs at once, and a synchronous job, which cannot
//! wait at all, that outgrows its charge gives everything back and reports the charge it needs: its
//! owner waits for that charge while holding nothing and runs the job again under it
//! ([`Executor::run_growing`]). An owner that goes on with more bytes of the class once its job has
//! ended takes them together with the job's charge ([`Executor::run_growing_beside`]).
//!
//! An owner that must keep serving others while its own work waits submits through a handle that
//! tells it, with [`CapacityWaits`], while that work waits for a permit or for memory room.
//!
//! There are no worker classes and no CPU priorities. Work that can yield runs cooperatively on the
//! async workers, in bounded units with a yield between them, and submits nothing here. Work that
//! cannot yield runs in a [`CpuForm`]: inline when its largest input is small, or on a blocking
//! thread behind a semaphore. Data-plane and interconnect work, operator code the node cannot bound
//! (user-defined functions, JAQ transformations, inferencer model runs) included, runs behind the
//! data-path semaphore, one permit for each CPU by default; heavy control-plane work, such as
//! compiling for a statement, behind the control semaphore, one permit by default; and password
//! hashing behind the password semaphore, one permit by default. A job waits for a permit holding
//! no thread and runs on a blocking thread once granted one.
//!
//! The jobs the CPU semaphores admit and one consensus job use a protected
//! native blocking pool sized to their combined capacity. Ordinary file and database jobs and admitted connector calls use
//! the shared blocking pool. An embedded node supplies this pool itself. This pool is also available to the limited owners in
//! `crates/primitives/blocking-permissions.toml`. At node startup the derived total sizes both
//! pools, leaving room for a file read and a state write even when every connector permit is held.
//!
//! The consensus store's ordered lane has one worker. When it finishes a job it takes the next
//! waiting job itself, in the order the jobs asked, so the lane never waits for an async wake-up to
//! hand on its place. Submission and the worker's idle transition share one bounded fence over the
//! waiting jobs; callbacks and charge release run outside it. A withdrawn waiting job is removed
//! exactly.
//!
//! In the Turmoil test build, the boundary runs an admitted CPU job on the simulated scheduler, so
//! each bounded synchronous job body is one scheduling step. Storage jobs still use the blocking
//! pool and are outside the simulated target. The same admission, cancellation and charge ownership
//! apply in every build mode, and this executor is the only caller of the CPU-job mechanism.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

mod blocking;
mod blocking_capacity;
mod cancellation;
mod capacity_waits;
mod cooperative;
mod cpu_semaphore;
mod data;
mod executor;
mod growing;
mod held;
mod limits;
mod memory;
mod runtime_capacity;
mod settings;
mod workers;

pub use runtime_capacity::{
    RuntimeThreadError, RuntimeThreadOverrides, RuntimeThreadSettings, RuntimeThreadStackSize,
    RuntimeWorkerThreads,
};
pub use settings::{
    BulkChunkBytes, BulkMemory, BulkWindowMemory, CommandsMemory, CompletionExtra, ControlPermits,
    CredentialsMemory, DataMemory, DataPathPermits, EmittingExtra, ExecutionOverrides,
    ExecutionSettings, GraphMemory, ManagementMemory, PasswordPermits, PermitSettings,
    QuiesceExtra, RelayDecodedBytes, RelayEncodedBytes, RelayScratchBytes,
    ResidentReplicationBatches, RestoreMetadataMemory, StateReadCacheMemory, StateReadMemory,
    TransferExtra,
};

pub use crate::{
    blocking::{
        BlockingIoSnapshot, BlockingRuntime, ConnectorBlockingPermit, ConnectorBlockingSnapshot,
    },
    blocking_capacity::{BlockingCapacity, ConnectorBlockingPermits},
    cancellation::{Cancellation, Cancelled},
    capacity_waits::CapacityWaits,
    cooperative::{COOPERATIVE_UNIT_BYTES, COOPERATIVE_UNIT_ITEMS, CooperativeUnits, yield_unit},
    cpu_semaphore::{CpuSemaphore, CpuSemaphoreSnapshot},
    data::{DataExtra, DataKind, DataLimits, DataSnapshot, QuiesceEngagement, QuiesceScope},
    executor::{
        ADMISSION_TOKEN_BYTES, CpuForm, DeferredBlockingCleanup, ExecutionFailure, Executor,
        ExecutorSnapshot, INLINE_JOB_BYTES,
    },
    growing::{Attempt, ChargeBeside, GrownBeside},
    held::{HeldBytes, HeldClaim, HeldGrowth, HeldLine, HeldMemory},
    limits::{
        CpuPermitCounts, ExecutionConfig, ExecutionConfigError, MemoryBudgets, MemoryClass,
        OperationLimits,
    },
    memory::{
        AdmissionError, BudgetedBuffer, BufferGrowthError, BufferLimitExceeded, Charge,
        ChargeReturn, ChargedBytes, GrowingCharge, MemoryBudgetSnapshot, Reservation, Shortfall,
    },
    workers::{ExecutionError, OrderedConsensusIo, OrderedLaneSnapshot},
};

// The ordinary tests build executors whose atomics would be Loom's in a Loom build, outside any
// model. That build runs only the cancellation models.
#[cfg(all(test, not(feature = "loom")))]
mod tests;

// These capacity tests construct complete executors outside a model execution. Modeled admission
// is exercised by the registered production-owner checks.
#[cfg(all(test, not(any(feature = "loom", feature = "shuttle"))))]
mod settings_tests;
