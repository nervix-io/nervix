//! The executor: every CPU semaphore and memory budget of a node behind one shared handle.

use arch_into::ArchInto as _;
use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_primitives::{
    runtime::Handle,
    sync::{Arc, StdArc},
    task::{TaskTracker, TaskTrackerToken},
};
use thiserror::Error;

use crate::{
    AdmissionError, BlockingCapacity, BlockingIoSnapshot, BlockingRuntime, COOPERATIVE_UNIT_ITEMS,
    Cancellation, CapacityWaits, Charge, ChargedBytes, ConnectorBlockingPermit,
    ConnectorBlockingSnapshot, CpuSemaphore, CpuSemaphoreSnapshot, DataKind, DataLimits,
    DataSnapshot, ExecutionConfig, ExecutionConfigError, ExecutionError, HeldMemory,
    MemoryBudgetSnapshot, MemoryClass, OperationLimits, QuiesceScope, Reservation, blocking,
    cpu_semaphore::CpuPermits,
    data::DataRequest,
    limits::ValidatedConfig,
    memory::{Allowance, DataAllowance, MemoryBudget},
};

/// What admits a job whose memory its caller cannot charge up front, such as code a library
/// generates and keeps, or a write that streams what its caller already holds: an admission token,
/// not an estimate of its memory. The token waits in line behind the class's earlier charges as
/// every charge does, so such jobs still enter in the class's order, while
/// [`Executor::charge_nothing`], for an owner that already holds part of the class, never waits.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "a reservation of no bytes takes no permit and never waits, so one byte is the \
                  least charge that admits a job in its class's order"
    )
)]
pub const ADMISSION_TOKEN_BYTES: u64 = 1;

/// Where one piece of CPU work runs.
///
/// Work that can yield is not submitted at all: it runs on the async worker that owns it, in
/// bounded units with a yield between them. Of the work that cannot yield, what is small and
/// bounded runs inline in its caller's poll, and whatever else consumes CPU runs on a protected
/// blocking thread behind the semaphore of its kind: [`CpuSemaphore::DataPath`] for data-plane and
/// interconnect work, [`CpuSemaphore::Control`] for heavy control-plane work and
/// [`CpuSemaphore::Password`] for password work.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CpuForm {
    /// In the caller's own poll, on the async worker that runs it. Only work whose largest input
    /// is small enough to take no longer than a cooperative unit runs this way.
    Inline,
    /// On a protected blocking thread, once the semaphore grants it a permit.
    Behind(CpuSemaphore),
    /// Inline while the job's charge is at most [`INLINE_JOB_BYTES`], and behind the semaphore
    /// otherwise: for work, such as decoding or encoding one message, whose time follows the bytes
    /// it holds and which is usually small.
    BySize(CpuSemaphore),
}

/// The most a job of [`CpuForm::BySize`] may hold and still run inline. Decoding or encoding 64 KiB
/// of the densest message shape measured, many small records, takes about 26 µs (45 µs at the
/// 99th percentile), and copying, hashing or encoding Arrow columns of that size less; so an
/// inline job keeps an async worker from other tasks for well under the 0.1 ms between yields a
/// cooperative unit is allowed.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the cooperative unit of the bounded executor: work this size stays under the \
                  0.1 ms an async worker may run between two yields, as measured and recorded in \
                  docs/src/execution-primitives.md"
    )
)]
pub const INLINE_JOB_BYTES: u64 = 64 * 1024;

impl CpuForm {
    /// The form of a job whose time follows how many `items` it visits, each of them no slower than
    /// an item of a cooperative loop: inline while they fit one cooperative unit, and behind
    /// `semaphore` otherwise. A job that visits items takes little memory for them, so its charge
    /// says nothing about its time.
    pub fn for_items(items: usize, semaphore: CpuSemaphore) -> Self {
        if items <= COOPERATIVE_UNIT_ITEMS {
            Self::Inline
        } else {
            Self::Behind(semaphore)
        }
    }

    /// Whether a job holding `bytes` runs inline only because its charge is small: its growth
    /// must then stay small too.
    pub(crate) fn inline_by_size(self, bytes: u64) -> bool {
        matches!(self, Self::BySize(_)) && bytes <= INLINE_JOB_BYTES
    }

    /// The form a job holding `bytes` runs in: inline, or behind its semaphore.
    fn resolved(self, bytes: u64) -> Option<CpuSemaphore> {
        match self {
            Self::Inline => None,
            Self::Behind(semaphore) => Some(semaphore),
            Self::BySize(semaphore) => (bytes > INLINE_JOB_BYTES).then_some(semaphore),
        }
    }
}

/// The node's execution and memory admission, shared by every owner that runs variable-size work.
///
/// Cloning it is one refcount: every class, semaphore, budget and counter lives behind the single
/// inner allocation. An executor within an allowance ([`Executor::reserve_allowance`]) also carries the
/// allowances it draws from, a handle from [`Self::reporting_waits_to`] holds its owner's
/// [`CapacityWaits`], a second refcount, because that owner keeps the count to watch it, and a
/// handle from [`Self::within_quiesce_scope`] holds the quiesce scope of the work it runs, another,
/// because the scope's owner engages it. A charge against the node's total keeps one refcount, on
/// the quiesce scope it was taken within, which also leads to the held memory the charge counts in:
/// the node's, or an account of it for the part of the node the scope was made for.
#[derive(Clone, Debug)]
pub struct Executor {
    inner: Arc<ExecutorInner>,
    scope: Option<StdArc<AllowanceScope>>,
    /// The owner told while work submitted through this handle waits for capacity. Only a handle
    /// from [`Self::reporting_waits_to`], and the handles drawn from it, have one.
    waits: Option<CapacityWaits>,
    /// The quiesce scope of the work this handle runs: while a quiesce holds it, that work's
    /// charges against the node's total may go on into the Quiesce Extra. Only a handle from
    /// [`Self::within_quiesce_scope`], and the handles drawn from it, have one, and it belongs to
    /// this node.
    quiesce: Option<QuiesceScope>,
}

/// The allowances an executor draws from, innermost first.
#[derive(Debug)]
struct AllowanceScope {
    allowance: Allowance,
    outer: Option<StdArc<AllowanceScope>>,
}

#[derive(Debug)]
struct ExecutorInner {
    limits: OperationLimits,
    data_path: CpuPermits,
    password: CpuPermits,
    control: CpuPermits,
    blocking_runtime: BlockingRuntime,
    connector: blocking::ConnectorBlocking,
    ordinary_io: Arc<blocking::BlockingCallCounts>,
    blocking_cleanups: TaskTracker,
    management_memory: MemoryBudget,
    commands_memory: MemoryBudget,
    state_read_memory: MemoryBudget,
    state_read_cache_memory: MemoryBudget,
    credentials_memory: MemoryBudget,
    /// What the node's graphs hold, and its limit, Data, with the four extras beyond it.
    held: HeldMemory,
    /// The quiesce scope of work that belongs to no unit's, which no quiesce engages: a charge
    /// taken through a handle without a scope of its own keeps it, and through it `held`.
    node_scope: QuiesceScope,
}

/// A blocking resource registered before it can outlive the task that created it.
///
/// Dropping an unused registration retires it. An owner that created a resource transfers the
/// registration to its cleanup when it releases the resource.
pub struct DeferredBlockingCleanup {
    executor: Executor,
    runtime: Handle,
    registration: TaskTrackerToken,
}

impl DeferredBlockingCleanup {
    /// Start cleanup on the registering runtime. The registration lives until the cleanup ends.
    /// The cleanup submits its blocking work through the executor it receives.
    pub fn spawn<F>(self, cleanup: impl FnOnce(Executor) -> F + Send + 'static)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let Self {
            executor,
            runtime,
            registration,
        } = self;
        drop(runtime.spawn(async move {
            let _registration = registration;
            cleanup(executor).await;
        }));
    }
}

/// Everything the executor's semaphores, memory classes and the node's total are currently doing,
/// for metrics and for tests that need a progress guarantee rather than a sleep.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExecutorSnapshot {
    pub limits: OperationLimits,
    pub data_path: CpuSemaphoreSnapshot,
    pub password: CpuSemaphoreSnapshot,
    pub control: CpuSemaphoreSnapshot,
    pub management_memory: MemoryBudgetSnapshot,
    pub commands_memory: MemoryBudgetSnapshot,
    pub state_read_memory: MemoryBudgetSnapshot,
    pub state_read_cache_memory: MemoryBudgetSnapshot,
    pub credentials_memory: MemoryBudgetSnapshot,
    /// The node's total against Data and the extras, and the requests that wait for room in it.
    pub data: DataSnapshot,
}

impl ExecutorSnapshot {
    /// What every CPU semaphore is doing, and its configured permits.
    pub fn semaphores(&self) -> [(CpuSemaphore, CpuSemaphoreSnapshot); 3] {
        [
            (CpuSemaphore::DataPath, self.data_path),
            (CpuSemaphore::Password, self.password),
            (CpuSemaphore::Control, self.control),
        ]
    }

    /// What one CPU semaphore is doing.
    pub fn semaphore(&self, semaphore: CpuSemaphore) -> CpuSemaphoreSnapshot {
        match semaphore {
            CpuSemaphore::DataPath => self.data_path,
            CpuSemaphore::Password => self.password,
            CpuSemaphore::Control => self.control,
        }
    }

    /// All independent memory pools, including active and retained materialized reads.
    pub fn memory_classes(&self) -> [(MemoryClass, MemoryBudgetSnapshot); 5] {
        [
            (MemoryClass::Management, self.management_memory),
            (MemoryClass::Commands, self.commands_memory),
            (MemoryClass::StateRead, self.state_read_memory),
            (MemoryClass::StateReadCache, self.state_read_cache_memory),
            (MemoryClass::Credentials, self.credentials_memory),
        ]
    }
}

impl Default for Executor {
    /// The limits this proposal ships with, which are validated against each other by the crate's
    /// own tests.
    fn default() -> Self {
        Self::new(ExecutionConfig::default())
            .assured("the default budgets are defined to hold the default operation limits")
    }
}

impl Executor {
    /// A handle on the same semaphores, budgets and allowances that tells `waits` while work
    /// submitted through it waits for a permit of a semaphore whose permits are all held, or for room
    /// in a memory class. It admits exactly as this handle does; only the telling is added.
    pub fn reporting_waits_to(&self, waits: &CapacityWaits) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
            scope: self.scope.clone(),
            waits: Some(waits.clone()),
            quiesce: self.quiesce.clone(),
        }
    }

    /// A new quiesce scope of this node, for the work of one unit. Its owner engages it while a
    /// quiesce holds the unit, and the unit's work runs through [`Self::within_quiesce_scope`],
    /// which counts what the work holds where this handle counts it.
    pub fn quiesce_scope(&self) -> QuiesceScope {
        QuiesceScope::of(self.held_memory().clone())
    }

    /// A handle on the same semaphores, budgets and allowances whose charges against the node's
    /// total, and the holders that resolve their line through it, count for `memory`, an account of
    /// this node. It admits as the node's own work is admitted: no quiesce engages it. A held memory
    /// of another node leaves what the handle counts for as it is.
    pub fn counting_for(&self, memory: &HeldMemory) -> Self {
        self.within_quiesce_scope(&QuiesceScope::of(memory.clone()))
    }

    /// This handle for work its unit does beside what a quiesce of the unit holds: it is admitted
    /// as the node's own work is, also while the scope this handle runs within is engaged. What it
    /// holds counts where this handle counts it.
    pub fn outside_quiesce(&self) -> Self {
        self.counting_for(self.held_memory())
    }

    /// The scope a charge taken through this handle keeps: its own, or the node's.
    pub(crate) fn charge_scope(&self) -> &QuiesceScope {
        self.quiesce.as_ref().unwrap_or(&self.inner.node_scope)
    }

    /// A handle on the same semaphores, budgets and allowances whose charges against the node's
    /// total belong to the work `scope` stands for: while a quiesce holds the scope, a charge of
    /// accepted work whose own extra is full may go on into the Quiesce Extra. It admits exactly as
    /// this handle does otherwise, and counts what its work holds where the scope was made to count
    /// it. A scope of no executor, or of another node, leaves the handle's own scope: engaging it
    /// lets nothing through here.
    pub fn within_quiesce_scope(&self, scope: &QuiesceScope) -> Self {
        let quiesce = if scope.belongs_to(&self.inner.held) {
            Some(scope.clone())
        } else {
            self.quiesce.clone()
        };
        Self {
            inner: Arc::clone(&self.inner),
            scope: self.scope.clone(),
            waits: self.waits.clone(),
            quiesce,
        }
    }

    /// Validate the budgets and use the submitting runtime's blocking dispatch. This lets a
    /// standalone caller supply its own scheduler and clock. Node startup uses
    /// [`Self::with_blocking_runtime`] with the node's resolved thread capacity.
    pub fn new(config: ExecutionConfig) -> Result<Self, Report<ExecutionConfigError>> {
        let validated = config.validate()?;
        let blocking = BlockingRuntime::on_caller_runtime(validated.blocking);
        Ok(Self::from_validated(validated, blocking))
    }

    /// Use the blocking dispatch constructed by node startup for the same resolved capacity.
    pub fn with_blocking_runtime(
        config: ExecutionConfig,
        blocking_runtime: BlockingRuntime,
    ) -> Result<Self, Report<ExecutionConfigError>> {
        let validated = config.validate()?;
        if validated.blocking != blocking_runtime.capacity() {
            return Err(Report::new(ExecutionConfigError::BlockingCapacityMismatch));
        }
        Ok(Self::from_validated(validated, blocking_runtime))
    }

    fn from_validated(validated: ValidatedConfig, blocking_runtime: BlockingRuntime) -> Self {
        let held = HeldMemory::limited(validated.data);
        let node_scope = QuiesceScope::of(held.clone());
        Self {
            scope: None,
            quiesce: None,
            inner: Arc::new(ExecutorInner {
                data_path: CpuPermits::new(CpuSemaphore::DataPath, validated.permits.data_path),
                password: CpuPermits::new(CpuSemaphore::Password, validated.permits.password),
                control: CpuPermits::new(CpuSemaphore::Control, validated.permits.control),
                connector: blocking::ConnectorBlocking::new(
                    validated.blocking.connector_permits().value().get(),
                ),
                ordinary_io: Arc::default(),
                blocking_cleanups: TaskTracker::new(),
                blocking_runtime,
                management_memory: MemoryBudget::new(
                    MemoryClass::Management,
                    validated.budgets.management,
                ),
                commands_memory: MemoryBudget::new(
                    MemoryClass::Commands,
                    validated.budgets.commands,
                ),
                state_read_memory: MemoryBudget::new(
                    MemoryClass::StateRead,
                    validated.budgets.state_read,
                ),
                state_read_cache_memory: MemoryBudget::new(
                    MemoryClass::StateReadCache,
                    validated.budgets.state_read_cache,
                ),
                credentials_memory: MemoryBudget::new(
                    MemoryClass::Credentials,
                    validated.budgets.credentials,
                ),
                limits: validated.limits,
                held,
                node_scope,
            }),
            waits: None,
        }
    }

    /// The memory the node's graphs hold, with a line for each kind of holder, as this handle counts
    /// it: for the account its quiesce scope was made for, or for the node alone. A holder resolves
    /// its line here when it is bound.
    pub fn held_memory(&self) -> &HeldMemory {
        let of_scope = self.quiesce.as_ref().and_then(QuiesceScope::memory);
        of_scope.unwrap_or(&self.inner.held)
    }

    /// The per-operation maxima every decoder and writer bounds itself by.
    pub fn limits(&self) -> &OperationLimits {
        &self.inner.limits
    }

    /// Charge `bytes` to `charge` only if its budget has room for them now, without waiting.
    ///
    /// This is for an optional extra that proceeds without its charge, such as a read cache that
    /// retains a snapshot only when room is free. Work that needs its charge waits for it with
    /// [`Self::reserve`]: a full budget is backpressure, never a reason to refuse work.
    pub fn try_reserve(
        &self,
        charge: impl Into<Charge>,
        bytes: u64,
    ) -> Result<Reservation, Report<AdmissionError>> {
        match charge.into() {
            Charge::Class(class) => self.budget(class).try_reserve(bytes),
            Charge::Data(kind) => {
                if let Some(allowance) = self.data_allowance(kind) {
                    return allowance.reserve(bytes, false);
                }
                let above = self
                    .inner
                    .held
                    .total()
                    .try_take(bytes, self.request(kind))?;
                Ok(self.data_reservation(kind, bytes, above))
            }
        }
    }

    /// A charge of no bytes to `charge`, for a job that allocates nothing beyond input that carries
    /// its own charge. It is granted at once whatever the budget holds, so an owner that holds part
    /// of the budget never waits for it.
    pub fn charge_nothing(&self, charge: impl Into<Charge>) -> Reservation {
        match charge.into() {
            Charge::Class(class) => self.budget(class).nothing(),
            Charge::Data(kind) => match self.data_allowance(kind) {
                Some(allowance) => allowance.nothing(),
                None => self.data_reservation(kind, 0, Default::default()),
            },
        }
    }

    /// Charge `bytes` to `charge`, waiting for room behind the requests that come first. The
    /// caller's own deadline bounds the wait: dropping this future releases the place in line.
    pub async fn reserve(
        &self,
        charge: impl Into<Charge>,
        bytes: u64,
    ) -> Result<Reservation, Report<AdmissionError>> {
        match charge.into() {
            Charge::Class(class) => self.budget(class).reserve(bytes, self.waits.as_ref()).await,
            Charge::Data(kind) => {
                if let Some(allowance) = self.data_allowance(kind) {
                    return allowance.reserve(bytes, true);
                }
                let above = self
                    .inner
                    .held
                    .total()
                    .take(bytes, self.request(kind), self.waits.as_ref())
                    .await?;
                Ok(self.data_reservation(kind, bytes, above))
            }
        }
    }

    /// Charge `charge` the admission token, [`ADMISSION_TOKEN_BYTES`], for a job whose memory the
    /// caller cannot charge up front, waiting for room as [`Self::reserve`] does.
    pub async fn reserve_admission(
        &self,
        charge: impl Into<Charge>,
    ) -> Result<Reservation, Report<AdmissionError>> {
        self.reserve(charge, ADMISSION_TOKEN_BYTES).await
    }

    /// Back an incoming transfer before opening it. If it uses the Transfer Extra,
    /// leave room for a response to an already backed stream in the other direction.
    /// The fixed charge uses the node's normal transfer accounting and can be split into
    /// the window and the receive buffers it covers.
    pub async fn reserve_transfer_receive(
        &self,
        bytes: u64,
        send_headroom: u64,
    ) -> Result<Reservation, Report<AdmissionError>> {
        let kind = DataKind::Transfer;
        let limits = self.data_limits();
        let capacity = limits
            .ceiling(kind)
            .verified("the executor validated the transfer ceiling")
            .checked_sub(send_headroom.min(limits.transfer_extra.as_u64()))
            .verified("transfer capacity includes the transfer extra");
        if bytes > capacity {
            return Err(Report::new(AdmissionError::ExceedsBudget {
                class: Charge::Data(kind).as_str(),
                requested: bytes,
                capacity,
            }));
        }
        let request = DataRequest {
            kind,
            quiesce: None,
            receive_headroom: Some(send_headroom),
        };
        let above = self
            .inner
            .held
            .total()
            .take(bytes, request, self.waits.as_ref())
            .await?;
        Ok(self.data_reservation(kind, bytes, above))
    }

    /// Charge `charge` for an allocation the caller already holds, and take ownership of it. The
    /// bytes are not copied: the charge simply starts covering them.
    pub async fn charge_owned(
        &self,
        charge: impl Into<Charge>,
        bytes: Vec<u8>,
    ) -> Result<ChargedBytes, Report<AdmissionError>> {
        let reservation = self.reserve(charge, bytes.len().arch_into()).await?;
        Ok(ChargedBytes::from_owned(bytes, reservation))
    }

    /// The same, refusing rather than waiting when the budget is full.
    pub fn try_charge_owned(
        &self,
        charge: impl Into<Charge>,
        bytes: Vec<u8>,
    ) -> Result<ChargedBytes, Report<AdmissionError>> {
        let reservation = self.try_reserve(charge, bytes.len().arch_into())?;
        Ok(ChargedBytes::from_owned(bytes, reservation))
    }

    /// What a request of `kind` through this handle asks the node's total for.
    fn request(&self, kind: DataKind) -> DataRequest<'_> {
        DataRequest {
            kind,
            quiesce: self.quiesce.as_ref(),
            receive_headroom: None,
        }
    }

    /// A charge of `bytes` of `kind` the node's total granted with `above` past Data.
    fn data_reservation(
        &self,
        kind: DataKind,
        bytes: u64,
        above: crate::data::DataAbove,
    ) -> Reservation {
        Reservation::data(kind, bytes, above, self.charge_scope().clone())
    }

    /// The node's Data and extras.
    pub fn data_limits(&self) -> DataLimits {
        self.inner
            .held
            .total()
            .limits()
            .assured("an executor's total is always limited")
    }

    /// What the node's total holds against Data and the extras now, and what waits for room in it.
    pub fn data_memory(&self) -> DataSnapshot {
        self.inner
            .held
            .total()
            .snapshot()
            .assured("an executor's total is always limited")
    }

    /// Run one CPU job that cannot yield in `form`, holding `reservation` until the work exits. An
    /// inline job runs to its end in the caller's poll, and its cancellation is never raised; a job
    /// behind a semaphore runs as [`Self::run_behind`] runs it.
    pub async fn run<T>(
        &self,
        form: CpuForm,
        reservation: Reservation,
        job: impl FnOnce(Reservation, &Cancellation) -> T + Send + 'static,
    ) -> Result<T, Report<ExecutionError>>
    where
        T: Send + 'static,
    {
        match form.resolved(reservation.bytes()) {
            None => Ok(job(reservation, &Cancellation::cooperative())),
            Some(semaphore) => self.run_behind(semaphore, reservation, job).await,
        }
    }

    /// Run one CPU job that cannot yield behind `semaphore`, holding `reservation` until the work
    /// actually exits.
    ///
    /// The job waits for one of the semaphore's permits holding no thread, behind every job that
    /// asked before it, and nothing bounds how many jobs wait. Once granted a permit it runs on the
    /// node's protected blocking threads, or, in a Turmoil build, as one task on the simulated
    /// scheduler, and it gives the permit back before its caller hears the outcome. It is handed
    /// the reservation it allocates under, and a [`Cancellation`] to check between its own bounded
    /// units: when the caller stops awaiting, the flag is raised, but the charge and the permit
    /// stay held until the job returns, because its work is still running. A caller that stops
    /// awaiting before the job runs withdraws it, and the job's charge returns to its class.
    pub async fn run_behind<T>(
        &self,
        semaphore: CpuSemaphore,
        reservation: Reservation,
        job: impl FnOnce(Reservation, &Cancellation) -> T + Send + 'static,
    ) -> Result<T, Report<ExecutionError>>
    where
        T: Send + 'static,
    {
        self.permits(semaphore)
            .run(
                &self.inner.blocking_runtime,
                self.waits.as_ref(),
                reservation,
                job,
            )
            .await
    }

    /// Run one CPU job behind `semaphore` that carries `state` for its caller, admitted as
    /// [`Self::run_behind`] admits a job. The job hands the state back with its outcome, and the
    /// state is the caller's again in `home` whenever the job ends without the caller losing it:
    /// when the caller withdraws the job before it runs, and when the job returns. A caller that
    /// moves state it must keep into a job, such as an inferencer's native session, therefore keeps
    /// it however long the job waits for a permit, and no thread is held for it meanwhile. Only a
    /// job that panicked takes the state with it.
    pub async fn run_behind_carrying<S, T>(
        &self,
        semaphore: CpuSemaphore,
        reservation: Reservation,
        state: S,
        home: &mut Option<S>,
        job: impl FnOnce(S, Reservation, &Cancellation) -> (S, T) + Send + 'static,
    ) -> Result<T, Report<ExecutionError>>
    where
        S: Send + 'static,
        T: Send + 'static,
    {
        self.permits(semaphore)
            .run_carrying(
                &self.inner.blocking_runtime,
                self.waits.as_ref(),
                reservation,
                state,
                home,
                job,
            )
            .await
    }

    /// Run synchronous file or database work on the runtime's shared blocking threads.
    /// The job keeps its working charge until it ends, including after caller cancellation.
    pub async fn run_blocking<T: Send + 'static>(
        &self,
        reservation: Reservation,
        job: impl FnOnce(Reservation, &Cancellation) -> T + Send + 'static,
    ) -> Result<T, Report<ExecutionError>> {
        blocking::BlockingCallCounts::run(
            &self.inner.ordinary_io,
            &self.inner.blocking_runtime.shared,
            reservation,
            job,
        )
        .await
    }

    /// Run synchronous file work as [`Self::run_blocking`] does, but only while a shared thread is
    /// free. With every thread taken the job never starts and the caller learns so at once, so work
    /// that only observes the node waits behind no call that already holds a thread. The count of
    /// jobs keeps no place: a job handed over at the same moment can take the last free thread, and
    /// this one then waits for a thread as any other does.
    pub async fn run_blocking_if_free<T: Send + 'static>(
        &self,
        reservation: Reservation,
        job: impl FnOnce(Reservation, &Cancellation) -> T + Send + 'static,
    ) -> Result<Option<T>, Report<ExecutionError>> {
        if !self.inner.blocking_runtime.has_free_shared_thread() {
            return Ok(None);
        }
        let outcome = self.run_blocking(reservation, job).await?;
        Ok(Some(outcome))
    }

    /// Register cleanup on the submitting runtime before creating a resource that needs blocking
    /// cleanup. The resource can be released from any thread, including an executor worker.
    pub fn defer_blocking_cleanup(&self) -> DeferredBlockingCleanup {
        DeferredBlockingCleanup {
            executor: self.clone(),
            runtime: Handle::current(),
            registration: self.inner.blocking_cleanups.token(),
        }
    }

    /// After the owners that create resources have stopped, wait for their registered blocking
    /// cleanups before tearing down the executor's runtime.
    pub async fn wait_for_blocking_cleanups(&self) {
        self.inner.blocking_cleanups.close();
        self.inner.blocking_cleanups.wait().await;
    }

    /// Take the node-wide connector turn in FIFO order. The waiter takes no blocking thread.
    pub async fn connector_blocking_permit(&self) -> ConnectorBlockingPermit {
        self.inner
            .connector
            .acquire(self.waits.as_ref(), &self.inner.blocking_runtime.shared)
            .await
    }

    pub fn blocking_capacity(&self) -> BlockingCapacity {
        self.inner.blocking_runtime.capacity()
    }

    pub fn connector_blocking(&self) -> ConnectorBlockingSnapshot {
        self.inner.connector.snapshot()
    }

    pub fn ordinary_blocking(&self) -> BlockingIoSnapshot {
        self.inner.ordinary_io.snapshot()
    }

    /// Create the lane that one consensus store owns and shares with its log and state machine.
    pub fn ordered_consensus_io(&self) -> crate::OrderedConsensusIo {
        crate::OrderedConsensusIo::new(self.inner.blocking_runtime.clone(), self.waits.clone())
    }

    pub fn snapshot(&self) -> ExecutorSnapshot {
        ExecutorSnapshot {
            limits: self.inner.limits,
            data_path: self.inner.data_path.snapshot(),
            password: self.inner.password.snapshot(),
            control: self.inner.control.snapshot(),
            management_memory: self.inner.management_memory.snapshot(),
            commands_memory: self.inner.commands_memory.snapshot(),
            state_read_memory: self.inner.state_read_memory.snapshot(),
            state_read_cache_memory: self.inner.state_read_cache_memory.snapshot(),
            credentials_memory: self.inner.credentials_memory.snapshot(),
            data: self.data_memory(),
        }
    }

    /// What one memory class holds now.
    ///
    /// An owner that must not take a place in the class's queue reads this to tell whether its
    /// charge fits before it asks for one. A place in the queue takes every byte the class releases
    /// until that place is satisfied, so an owner whose room is released by other work of the same
    /// class would hold that work up behind itself. While another charge waits in the queue, the
    /// class reports no room, so reading it never overtakes that charge. It reports the class
    /// itself, not an allowance this executor draws from.
    pub fn memory(&self, class: MemoryClass) -> MemoryBudgetSnapshot {
        self.class_budget(class).snapshot()
    }

    /// What the budget of `charge` holds now: what its class reserves, or the node's total, which
    /// holds every charge of work in motion and the bytes its holders keep.
    pub fn reserved(&self, charge: impl Into<Charge>) -> u64 {
        match charge.into() {
            Charge::Class(class) => self.memory(class).reserved_bytes,
            Charge::Data(_) => self.inner.held.total().bytes(),
        }
    }

    /// Wait for `bytes` against `charge` for one operation's whole working set, and return
    /// an executor through which every reservation of that kind the operation takes is drawn from the
    /// share.
    ///
    /// Nothing waits within the share: a charge it has no room for fails with the
    /// [`Shortfall`](crate::Shortfall)
    /// the operation needs, everything it holds included, and the operation's owner gives
    /// everything back and waits for a share that large. So the operation waits for room once,
    /// while it holds none of the share, and never behind its own charges. Other budgets, the
    /// workers and the limits are this executor's. The share is held until the returned executor
    /// and everything drawn through it are gone.
    pub async fn reserve_allowance(
        &self,
        charge: impl Into<Charge>,
        bytes: u64,
    ) -> Result<Executor, Report<AdmissionError>> {
        let share = self.reserve(charge, bytes).await?;
        Ok(self.allowance_of(share))
    }

    /// An executor through which reservations of the same kind as `share` are drawn from it.
    /// Use this when an operation admits a working set and another allocation together.
    pub fn allowance_of(&self, share: Reservation) -> Executor {
        Self {
            inner: Arc::clone(&self.inner),
            scope: Some(StdArc::new(AllowanceScope {
                allowance: Allowance::new(share),
                outer: self.scope.clone(),
            })),
            // Work drawn from the allowance still tells this handle's owner while it waits, and
            // still belongs to its quiesce scope.
            waits: self.waits.clone(),
            quiesce: self.quiesce.clone(),
        }
    }

    /// Give one bounded operation its own scratch limit. Its buffers never wait on a node
    /// memory class. Use only where the operation itself bounds what it can retain.
    pub fn within_bounded_scratch(&self, class: MemoryClass, max_bytes: u32) -> Executor {
        let max_bytes = max_bytes.min(
            u32::try_from(nervix_primitives::sync::Semaphore::MAX_PERMITS).unwrap_or(u32::MAX),
        );
        let mut executor = self.clone();
        executor.scope = Some(StdArc::new(AllowanceScope {
            allowance: Allowance::Class(MemoryBudget::bounded_scratch(class, max_bytes)),
            outer: self.scope.clone(),
        }));
        executor
    }

    /// The budget a charge of `class` taken through this executor comes from: the innermost
    /// allowance of that class it draws from, or the class itself.
    fn budget(&self, class: MemoryClass) -> &MemoryBudget {
        let mut scope = self.scope.as_deref();
        while let Some(allowance) = scope {
            if let Allowance::Class(budget) = &allowance.allowance
                && budget.class() == class
            {
                return budget;
            }
            scope = allowance.outer.as_deref();
        }
        self.class_budget(class)
    }

    fn data_allowance(&self, kind: DataKind) -> Option<&StdArc<DataAllowance>> {
        let mut scope = self.scope.as_deref();
        while let Some(allowance) = scope {
            if let Allowance::Data(data) = &allowance.allowance
                && data.kind() == kind
            {
                return Some(data);
            }
            scope = allowance.outer.as_deref();
        }
        None
    }

    /// The kind already admitted for the operation calling a shared codec or storage helper.
    /// A helper called on its own uses its usual kind.
    pub fn working_data_kind(&self, default: DataKind) -> DataKind {
        let mut scope = self.scope.as_deref();
        while let Some(allowance) = scope {
            if let Allowance::Data(data) = &allowance.allowance {
                return data.kind();
            }
            scope = allowance.outer.as_deref();
        }
        default
    }

    /// The most a charge of `charge` taken through this executor can ever be: the share of the
    /// innermost allowance of its class it draws from, or the whole class, or the most its kind may
    /// ever hold of the node's total.
    pub fn budget_capacity(&self, charge: impl Into<Charge>) -> u64 {
        match charge.into() {
            Charge::Class(class) => self.budget(class).capacity_bytes(),
            Charge::Data(kind) => match self.data_allowance(kind) {
                Some(allowance) => allowance.capacity_bytes(),
                None => self
                    .data_limits()
                    .ceiling(kind)
                    .assured("an executor's limits were validated to add up to a byte count"),
            },
        }
    }

    /// The largest share that a required reservation against `charge` could not draw
    /// from this executor's allowance.
    ///
    /// The operation the allowance belongs to runs again within a larger share, whatever it made of
    /// the refusal. An operation of independent steps reads this to stop at the step that ran short,
    /// rather than take steps whose outcome is dropped.
    pub fn allowance_shortfall(&self, charge: impl Into<Charge>) -> Option<u64> {
        match charge.into() {
            Charge::Class(class) => self.budget(class).allowance_hold()?.shortfall(),
            Charge::Data(kind) => self.data_allowance(kind)?.shortfall(),
        }
    }

    fn class_budget(&self, class: MemoryClass) -> &MemoryBudget {
        match class {
            MemoryClass::Management => &self.inner.management_memory,
            MemoryClass::Commands => &self.inner.commands_memory,
            MemoryClass::StateRead => &self.inner.state_read_memory,
            MemoryClass::StateReadCache => &self.inner.state_read_cache_memory,
            MemoryClass::Credentials => &self.inner.credentials_memory,
        }
    }

    /// Hold a permit of `semaphore` in the test itself, parking no thread, until the hold drops.
    #[cfg(all(test, not(any(feature = "loom", feature = "shuttle"))))]
    pub(crate) async fn hold_permit(
        &self,
        semaphore: CpuSemaphore,
    ) -> crate::cpu_semaphore::HeldPermit {
        self.permits(semaphore).hold().await
    }

    fn permits(&self, semaphore: CpuSemaphore) -> &CpuPermits {
        match semaphore {
            CpuSemaphore::DataPath => &self.inner.data_path,
            CpuSemaphore::Password => &self.inner.password,
            CpuSemaphore::Control => &self.inner.control,
        }
    }
}

/// Why a job run through [`Executor::run_behind_growing`] produced no outcome. The cause beneath says
/// which charge or which execution failed.
#[derive(Debug, Error)]
pub enum ExecutionFailure {
    /// A charge the job needed was not granted: it is larger than the whole class, or the class
    /// was closed. The [`AdmissionError`] is beneath.
    #[error("a charge the job needed was not granted")]
    Admission,
    /// The job was not run to its end. The [`ExecutionError`] is beneath.
    #[error("the job was not run to its end")]
    Execution,
}

/// The standard-library shared pointer the Tokio semaphores require. Every other shared value in
/// this crate uses `triomphe::Arc`.
pub(crate) type SemaphoreRef = StdArc<nervix_primitives::sync::Semaphore>;
