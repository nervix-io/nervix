//! Native blocking dispatch and the lifetime of an admitted connector call.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The protected runtime, plain blocking dispatch and a connector's permit while it runs.
//! - **Depends on.** The primitive boundary, resolved capacity and job cancellation.
//! - **Must not know.** Graphs, database formats or connector protocols.

use std::{future::Future as _, pin::pin};

use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_primitives::{
    sync::{
        Arc, OwnedSemaphorePermit, Semaphore, StdArc,
        atomic::{AtomicU64, AtomicUsize, Ordering},
        blocking::Mutex,
    },
    task::{self, AbortOnDropHandle, JoinHandle},
};
#[cfg(not(any(feature = "shuttle", feature = "loom", feature = "turmoil")))]
use {
    error_stack::ResultExt as _,
    nervix_primitives::runtime::{Builder, Handle, Runtime},
    std::num::NonZeroUsize,
};

use crate::{
    BlockingCapacity, Cancellation, CapacityWaits, ExecutionConfigError, ExecutionError,
    Reservation,
};

/// A standalone executor uses its caller's blocking runtime. Node startup supplies protected
/// capacity, and an embedded node also supplies its own shared I/O pool. Model builds dispatch
/// through their selected primitives.
#[derive(Debug, Clone)]
pub struct BlockingRuntime {
    #[cfg(not(any(feature = "shuttle", feature = "loom", feature = "turmoil")))]
    protected: Option<Arc<NativePool>>,
    pub(crate) shared: SharedBlockingPool,
    capacity: BlockingCapacity,
}

#[cfg(not(any(feature = "shuttle", feature = "loom", feature = "turmoil")))]
#[derive(Debug)]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        reason = "the native process takes its blocking runtime once after application teardown",
        key = "one native blocking pool",
        bound = "one take of the runtime, with the lock released before joining threads"
    )
)]
struct NativePool {
    runtime: Mutex<Option<Runtime>>,
    handle: Handle,
}

#[cfg(not(any(feature = "shuttle", feature = "loom", feature = "turmoil")))]
impl NativePool {
    fn new(
        threads: NonZeroUsize,
        stack_size: usize,
    ) -> Result<Arc<Self>, Report<ExecutionConfigError>> {
        let runtime = Builder::new_current_thread()
            .max_blocking_threads(threads.get())
            .thread_stack_size(stack_size)
            .build()
            .change_context(ExecutionConfigError::StartBlockingRuntime)?;
        let handle = runtime.handle().clone();
        Ok(Arc::new(Self {
            runtime: Mutex::new(Some(runtime)),
            handle,
        }))
    }

    fn join(&self) {
        let runtime = self.runtime.lock().take();
        drop(runtime);
    }
}

#[cfg(not(any(feature = "shuttle", feature = "loom", feature = "turmoil")))]
impl Drop for NativePool {
    fn drop(&mut self) {
        // An executor embedded in another runtime may be dropped in an async task. Running
        // blocking jobs keep their work and charge until they return.
        if let Some(runtime) = self.runtime.get_mut().take() {
            runtime.shutdown_background();
        }
    }
}

impl BlockingRuntime {
    pub(crate) fn on_caller_runtime(capacity: BlockingCapacity) -> Self {
        Self {
            #[cfg(not(any(feature = "shuttle", feature = "loom", feature = "turmoil")))]
            protected: None,
            shared: SharedBlockingPool::default(),
            capacity,
        }
    }

    pub(crate) fn new(
        capacity: BlockingCapacity,
        stack_size: usize,
        own_shared_io: bool,
    ) -> Result<Self, Report<ExecutionConfigError>> {
        #[cfg(not(any(feature = "shuttle", feature = "loom", feature = "turmoil")))]
        {
            let protected = NativePool::new(capacity.protected_threads(), stack_size)?;
            let owned = if own_shared_io {
                Some(NativePool::new(capacity.shared_threads(), stack_size)?)
            } else {
                None
            };
            Ok(Self {
                protected: Some(protected),
                shared: SharedBlockingPool {
                    owned,
                    outstanding: Arc::default(),
                },
                capacity,
            })
        }
        #[cfg(any(feature = "shuttle", feature = "loom", feature = "turmoil"))]
        {
            let _ = (stack_size, own_shared_io);
            Ok(Self::on_caller_runtime(capacity))
        }
    }

    pub(crate) fn capacity(&self) -> BlockingCapacity {
        self.capacity
    }

    /// Whether a job handed to the shared threads now finds one free, going by the jobs this owner
    /// handed them.
    pub(crate) fn has_free_shared_thread(&self) -> bool {
        self.shared.outstanding() < self.capacity.shared_threads().get()
    }

    /// Join outstanding jobs from the native process entry point, outside its async runtime.
    pub fn shutdown(self) {
        #[cfg(not(any(feature = "shuttle", feature = "loom", feature = "turmoil")))]
        {
            if let Some(protected) = &self.protected {
                protected.join();
            }
            if let Some(shared) = &self.shared.owned {
                shared.join();
            }
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "invokes the worker owner's callback on the selected blocking primitive. The \
                      callback selects and runs one admitted job."
        )
    )]
    pub(crate) fn dispatch(&self, next: impl FnMut() -> bool + Send + 'static) -> JoinHandle<()> {
        #[cfg(feature = "turmoil")]
        {
            task::spawn_cpu(next)
        }
        #[cfg(not(feature = "turmoil"))]
        {
            let mut next = next;
            #[cfg(not(any(feature = "shuttle", feature = "loom")))]
            if let Some(protected) = &self.protected {
                return task::spawn_blocking_on(&protected.handle, move || while next() {});
            }
            task::spawn_blocking(move || while next() {})
        }
    }

    /// Run one CPU job a semaphore already admitted: on the protected blocking threads, which hold
    /// a thread for every permit, or, without them, where an admitted CPU worker runs in this build.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "invokes the semaphore owner's callback once on the selected blocking \
                      primitive. The callback runs the one job its permit admitted."
        )
    )]
    pub(crate) fn dispatch_admitted(&self, job: impl FnOnce() + Send + 'static) -> JoinHandle<()> {
        #[cfg(not(any(feature = "shuttle", feature = "loom", feature = "turmoil")))]
        if let Some(protected) = &self.protected {
            return task::spawn_blocking_on(&protected.handle, job);
        }
        let mut job = Some(job);
        task::spawn_cpu(move || {
            if let Some(job) = job.take() {
                job();
            }
            false
        })
    }
}

#[derive(Debug, Default, Clone)]
pub(crate) struct SharedBlockingPool {
    #[cfg(not(any(feature = "shuttle", feature = "loom", feature = "turmoil")))]
    owned: Option<Arc<NativePool>>,
    /// The jobs handed to the pool that hold one of its threads or wait for one. A count that
    /// orders nothing else.
    outstanding: Arc<AtomicUsize>,
}

/// One job in a pool's count, from the moment it is handed over until it ran or was withdrawn.
struct OutstandingJob(Arc<AtomicUsize>);

impl OutstandingJob {
    fn count(outstanding: &Arc<AtomicUsize>) -> Self {
        outstanding.fetch_add(1, Ordering::Relaxed);
        Self(Arc::clone(outstanding))
    }
}

impl Drop for OutstandingJob {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

impl SharedBlockingPool {
    fn outstanding(&self) -> usize {
        self.outstanding.load(Ordering::Relaxed)
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "invokes its caller's one job on a shared blocking thread, \
                                   whose effects the caller's contract states, and only counts \
                                   the job around it")
    )]
    fn spawn<T: Send + 'static>(&self, job: impl FnOnce() -> T + Send + 'static) -> JoinHandle<T> {
        let outstanding = OutstandingJob::count(&self.outstanding);
        let job = move || {
            let _outstanding = outstanding;
            job()
        };
        #[cfg(not(any(feature = "shuttle", feature = "loom", feature = "turmoil")))]
        if let Some(pool) = &self.owned {
            return task::spawn_blocking_on(&pool.handle, job);
        }
        task::spawn_blocking(job)
    }
}

/// A turn on the node-wide connector semaphore. The blocking call owns the turn until it returns.
pub struct ConnectorBlockingPermit {
    permit: OwnedSemaphorePermit,
    counts: Arc<BlockingCallCounts>,
    shared: SharedBlockingPool,
}

impl ConnectorBlockingPermit {
    pub async fn run<T: Send + 'static>(
        self,
        reservation: Reservation,
        job: impl FnOnce(Reservation, &Cancellation) -> T + Send + 'static,
    ) -> Result<T, Report<ExecutionError>> {
        let Self {
            permit,
            counts,
            shared,
        } = self;
        run(
            &shared,
            "connector blocking",
            reservation,
            move |charge, cancellation| {
                let _permit = permit;
                let _completed = CompletedCall(counts);
                job(charge, cancellation)
            },
        )
        .await
    }
}

#[derive(Debug, Default)]
pub(crate) struct BlockingCallCounts {
    submitted: AtomicU64,
    completed: AtomicU64,
}

#[derive(Debug, Clone, Copy)]
pub struct BlockingIoSnapshot {
    pub submitted: u64,
    pub completed: u64,
}

impl BlockingCallCounts {
    pub(crate) fn snapshot(&self) -> BlockingIoSnapshot {
        BlockingIoSnapshot {
            submitted: self.submitted.load(Ordering::Acquire),
            completed: self.completed.load(Ordering::Acquire),
        }
    }

    pub(crate) async fn run<T: Send + 'static>(
        counts: &Arc<Self>,
        pool: &SharedBlockingPool,
        reservation: Reservation,
        job: impl FnOnce(Reservation, &Cancellation) -> T + Send + 'static,
    ) -> Result<T, Report<ExecutionError>> {
        counts.submitted.fetch_add(1, Ordering::Relaxed);
        let counts = Arc::clone(counts);
        run(
            pool,
            "ordinary blocking",
            reservation,
            move |charge, cancellation| {
                let _completed = CompletedCall(counts);
                job(charge, cancellation)
            },
        )
        .await
    }
}

struct CompletedCall(Arc<BlockingCallCounts>);

impl Drop for CompletedCall {
    fn drop(&mut self) {
        self.0.completed.fetch_add(1, Ordering::Release);
    }
}

struct WaitingForConnector<'a>(&'a AtomicUsize);

impl Drop for WaitingForConnector<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

#[derive(Debug)]
pub(crate) struct ConnectorBlocking {
    permits: StdArc<Semaphore>,
    capacity: usize,
    counts: Arc<BlockingCallCounts>,
    waiting: AtomicUsize,
}

/// Observation of the node-wide connector admission and completed blocking calls.
#[derive(Debug, Clone, Copy)]
pub struct ConnectorBlockingSnapshot {
    pub available: usize,
    pub active: usize,
    pub waiting: usize,
    pub submitted: u64,
    pub completed: u64,
}

impl ConnectorBlocking {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            permits: StdArc::new(Semaphore::new(capacity)),
            capacity,
            counts: Arc::default(),
            waiting: AtomicUsize::new(0),
        }
    }

    pub(crate) async fn acquire(
        &self,
        owner: Option<&CapacityWaits>,
        shared: &SharedBlockingPool,
    ) -> ConnectorBlockingPermit {
        self.counts.submitted.fetch_add(1, Ordering::Relaxed);
        let mut acquire = pin!(StdArc::clone(&self.permits).acquire_owned());
        let mut waiting = None;
        let acquire = std::future::poll_fn(|context| {
            let result = acquire.as_mut().poll(context);
            if result.is_pending() && waiting.is_none() {
                self.waiting.fetch_add(1, Ordering::AcqRel);
                waiting = Some(WaitingForConnector(&self.waiting));
            }
            result
        });
        let permit = match owner {
            Some(waits) => waits.report(acquire).await,
            None => acquire.await,
        }
        .assured("the connector semaphore stays open for the node's lifetime");
        drop(waiting);
        ConnectorBlockingPermit {
            permit,
            counts: Arc::clone(&self.counts),
            shared: shared.clone(),
        }
    }

    pub(crate) fn snapshot(&self) -> ConnectorBlockingSnapshot {
        let available = self.permits.available_permits();
        ConnectorBlockingSnapshot {
            available,
            active: self
                .capacity
                .checked_sub(available)
                .assured("the connector semaphore cannot gain permits"),
            waiting: self.waiting.load(Ordering::Acquire),
            submitted: self.counts.submitted.load(Ordering::Acquire),
            completed: self.counts.completed.load(Ordering::Acquire),
        }
    }
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        reason = "a dispatched job takes ownership from its own caller exactly once",
        key = "one blocking job",
        bound = "one take of the closure and charge, followed by the callback outside the lock"
    ),
    nervix::dispatch(
        reason = "invokes one caller-owned callback on a blocking thread, after releasing the \
                  handoff lock"
    )
)]
async fn run<T: Send + 'static>(
    pool: &SharedBlockingPool,
    operation: &'static str,
    reservation: Reservation,
    job: impl FnOnce(Reservation, &Cancellation) -> T + Send + 'static,
) -> Result<T, Report<ExecutionError>> {
    let armed = Cancellation::armed();
    let signal = armed.signal;
    let work = Arc::new(Mutex::new(Some((reservation, job))));
    let mut waiting = WaitingWork(Some(Arc::clone(&work)));
    let job = pool.spawn(move || {
        let work = work.lock().take();
        let (reservation, job) = work?;
        Some(job(reservation, &signal))
    });
    let outcome = AbortOnDropHandle::new(job).await;
    waiting.0 = None;
    armed.obligation.disarm();
    // A job's panic is never its outcome: joining the job re-raises it, which a process with a
    // panic endpoint never reaches. The join's only error is the runtime dropping the job.
    let outcome = match outcome {
        Ok(outcome) => outcome,
        Err(cause) => {
            return Err(
                Report::new(cause).change_context(ExecutionError::PoolClosed { class: operation })
            );
        }
    };
    Ok(outcome.assured("only a caller that stops waiting can withdraw a queued blocking job"))
}

/// The caller can take the exact charge and closure back while the runtime is still waiting
/// to dispatch it. Once taken by a thread the job keeps both until it returns.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        reason = "a withdrawing caller takes back only its own queued job",
        key = "one blocking job",
        bound = "one take with destruction and reservation release outside the lock"
    )
)]
struct WaitingWork<T>(Option<Arc<Mutex<Option<T>>>>);

impl<T> Drop for WaitingWork<T> {
    fn drop(&mut self) {
        if let Some(work) = self.0.take() {
            let withdrawn = work.lock().take();
            drop(withdrawn);
        }
    }
}
