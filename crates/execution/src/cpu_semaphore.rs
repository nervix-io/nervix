//! The CPU semaphores: one for data-path work that consumes CPU and cannot yield, one for password
//! work and one for heavy control-plane work that cannot yield. A job waits for a permit holding no thread, in the order the jobs asked, and runs on the
//! node's protected blocking threads while it holds the permit.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** One semaphore's permits; the jobs waiting for one, in the order they asked; running
//!   an admitted job and giving its permit back before its caller hears the outcome; and what a job
//!   its caller withdrew before it ran hands back to that caller.
//! - **Depends on.** The primitive boundary's semaphore, atomics, lock, channel and clock, the
//!   executor's dispatch onto blocking threads, job cancellation and memory charges.
//! - **Must not know.** What a job computes, or which graph, domain or peer submitted it.

use std::{num::NonZeroUsize, time::Duration};

use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_primitives::{
    sync::{
        Arc, OwnedSemaphorePermit, Semaphore, StdArc, TryAcquireError,
        atomic::{AtomicU64, AtomicUsize, Ordering},
        blocking::Mutex,
        oneshot,
    },
    task::{AbortOnDropHandle, Cancelled},
    time::Instant,
};
use nervix_recovery::NoReceiver as _;

use crate::{
    BlockingRuntime, Cancellation, CapacityWaits, ExecutionError, Reservation,
    cancellation::ArmedCancellation,
};

/// A semaphore a CPU job that cannot yield takes a permit of before it runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CpuSemaphore {
    /// Data-path work that consumes CPU and cannot yield: operator code the node cannot bound, which
    /// is user-defined function calls, JAQ transformations, inferencer model runs and the render of
    /// a WASM guest's state, and every other piece of data-plane or interconnect work too large to
    /// run inline that cannot be cut into units, such as a whole relay body's encoding. It has one
    /// permit for each CPU by default, so a graph of such work can use the whole machine, and a
    /// program that never returns holds only its own permit.
    DataPath,
    /// Password hashing and verification. Anyone who can reach a listener can make a node verify a
    /// password, so this work holds only its own permits: a burst of attempts never takes what
    /// data-path work needs, and data-path work that holds every one of its permits never keeps an
    /// operator from authenticating.
    Password,
    /// Heavy control-plane work that consumes CPU and cannot yield: what a statement, a
    /// transaction, a restore or the node's start needs and that does not run for each message,
    /// such as compiling a user-defined function, a WASM module, a protobuf descriptor or an ONNX
    /// model. It has one permit by default, so compiles never pile up on the node's CPUs, and a
    /// statement never waits behind operator code.
    Control,
}

impl CpuSemaphore {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::DataPath => "data_path",
            Self::Password => "password",
            Self::Control => "control",
        }
    }
}

/// What one CPU semaphore is doing now, and how much it has done.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CpuSemaphoreSnapshot {
    /// The jobs it lets run at once.
    pub permits: usize,
    /// Permits held: by jobs that run, and by jobs granted one that their task has not taken yet.
    pub running: usize,
    /// Jobs waiting for a permit: each found every permit held. A job stops counting here once its
    /// task takes the permit granted to it, or once its caller stops waiting.
    pub waiting: usize,
    /// Jobs granted a permit since the node started. A caller that must prove it submitted one job
    /// rather than several reads the difference across its own operation.
    pub admitted: u64,
    /// Jobs that gave their permit back, whether they produced a value or their caller stopped
    /// waiting.
    pub completed: u64,
    /// Time admitted jobs spent waiting for their permit. Divided by `admitted` it is the wait such
    /// a job currently pays before it starts.
    pub waited: Duration,
    /// Time jobs spent running while they held a permit.
    pub worked: Duration,
}

/// One CPU semaphore and the counts it reports.
#[derive(Debug)]
pub(crate) struct CpuPermits {
    semaphore: CpuSemaphore,
    permits: StdArc<Semaphore>,
    capacity: usize,
    counts: Arc<PermitCounts>,
}

#[derive(Debug, Default)]
struct PermitCounts {
    waiting: AtomicUsize,
    admitted: AtomicU64,
    completed: AtomicU64,
    waited_nanos: AtomicU64,
    worked_nanos: AtomicU64,
}

impl CpuPermits {
    pub(crate) fn new(semaphore: CpuSemaphore, permits: NonZeroUsize) -> Self {
        Self {
            semaphore,
            permits: StdArc::new(Semaphore::new(permits.get())),
            capacity: permits.get(),
            counts: Arc::default(),
        }
    }

    pub(crate) fn snapshot(&self) -> CpuSemaphoreSnapshot {
        let available = self.permits.available_permits();
        CpuSemaphoreSnapshot {
            permits: self.capacity,
            running: self
                .capacity
                .checked_sub(available)
                .assured("a CPU semaphore never gains permits beyond its capacity"),
            waiting: self.counts.waiting.load(Ordering::Acquire),
            admitted: self.counts.admitted.load(Ordering::Acquire),
            completed: self.counts.completed.load(Ordering::Acquire),
            waited: Duration::from_nanos(self.counts.waited_nanos.load(Ordering::Acquire)),
            worked: Duration::from_nanos(self.counts.worked_nanos.load(Ordering::Acquire)),
        }
    }

    pub(crate) async fn run<T>(
        &self,
        runtime: &BlockingRuntime,
        waits: Option<&CapacityWaits>,
        reservation: Reservation,
        job: impl FnOnce(Reservation, &Cancellation) -> T + Send + 'static,
    ) -> Result<T, Report<ExecutionError>>
    where
        T: Send + 'static,
    {
        let mut home = None;
        self.run_carrying(
            runtime,
            waits,
            reservation,
            (),
            &mut home,
            move |(), reservation, cancellation| ((), job(reservation, cancellation)),
        )
        .await
    }

    /// Run `job` with `state`, which the job hands back with its outcome, once a permit is granted
    /// to it. The state is the caller's again in `home` whenever the job ends without the caller
    /// losing it: when the caller withdraws the job before it runs, while it waits for a permit or
    /// before a blocking thread starts it, and when the job returns. Only a job that panicked takes
    /// the state with it.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "a dispatched job takes what its caller handed over from that caller exactly \
                      once",
            key = "one CPU semaphore job",
            bound = "one take of the job, its charge and its state, followed by the callback \
                     outside the lock"
        ),
        nervix::dispatch(reason = "invokes one caller-owned callback on a blocking thread, \
                                   after releasing the handoff lock")
    )]
    pub(crate) async fn run_carrying<S, T>(
        &self,
        runtime: &BlockingRuntime,
        waits: Option<&CapacityWaits>,
        reservation: Reservation,
        state: S,
        home: &mut Option<S>,
        job: impl FnOnce(S, Reservation, &Cancellation) -> (S, T) + Send + 'static,
    ) -> Result<T, Report<ExecutionError>>
    where
        S: Send + 'static,
        T: Send + 'static,
    {
        // Until a blocking thread starts the job, its caller can take everything it handed over
        // back: the state goes home and the charge returns to its class.
        let slot = Arc::new(Mutex::new(Some(HandedOver {
            state,
            reservation,
            job,
        })));
        let withdrawal = Withdrawal {
            slot: Arc::clone(&slot),
            home: Some(home),
        };
        let held = self.acquire(waits).await;
        let ArmedCancellation { obligation, signal } = Cancellation::armed();
        let (outcome, outcome_received) = oneshot::channel();
        let dispatched = runtime.dispatch_admitted(move || {
            let handed_over = slot.lock().take();
            let Some(HandedOver {
                state,
                reservation,
                job,
            }) = handed_over
            else {
                // The caller withdrew the job before it ran and took back what it handed over.
                drop(held);
                return;
            };
            let started_at = Instant::now();
            // A panic in the job ends the process through its executable's panic endpoint, before
            // its caller hears of it.
            let carried = job(state, reservation, &signal);
            // Give the permit back before the caller hears the outcome, so an observer of the
            // outcome sees the permit returned.
            held.finish(started_at);
            outcome
                .send(carried)
                .means_peer_left("the caller awaiting a CPU semaphore job's outcome");
        });
        // A dispatch its caller withdraws from before a thread starts it never runs.
        let dispatched = AbortOnDropHandle::new(dispatched);
        let ran = match outcome_received.await {
            Ok(ran) => {
                drop(dispatched);
                ran
            }
            Err(cause) => {
                // No outcome came. Where no panic endpoint ended the process, the job may have
                // panicked, and joining its dispatch re-raises that panic here. Otherwise the job
                // never ran: the runtime dropped its dispatch. The withdrawal hands the state back
                // and returns the charge.
                match dispatched.await {
                    Ok(()) | Err(Cancelled) => {}
                }
                drop(withdrawal);
                return Err(
                    Report::new(cause).change_context(ExecutionError::PoolClosed {
                        class: self.semaphore.as_str(),
                    }),
                );
            }
        };
        let home = withdrawal.disarm();
        obligation.disarm();
        let (state, value) = ran;
        *home = Some(state);
        Ok(value)
    }

    /// Take a free permit at once, or wait for one, holding no thread, behind every job that asked
    /// before. A job that finds every permit held counts as waiting, to this semaphore and to the
    /// owner `waits` reports to, until its task takes the permit granted to it or the wait is
    /// dropped. A permit freed between the two looks is not missed: the wait registers before it
    /// reads whether a permit is free.
    async fn acquire(&self, waits: Option<&CapacityWaits>) -> HeldPermit {
        let requested_at = Instant::now();
        let immediate = StdArc::clone(&self.permits).try_acquire_owned();
        let permit = match immediate {
            Ok(permit) => permit,
            // A semaphore stays open for the executor's lifetime, and the wait asserts it.
            Err(TryAcquireError::NoPermits | TryAcquireError::Closed) => {
                self.wait_for_permit(waits).await
            }
        };
        self.counts
            .waited_nanos
            .fetch_add(elapsed_nanos(requested_at), Ordering::AcqRel);
        self.counts.admitted.fetch_add(1, Ordering::AcqRel);
        HeldPermit {
            permit: Some(permit),
            counts: Arc::clone(&self.counts),
        }
    }

    /// A permit held by the test itself, parking no thread, until the returned hold is dropped. In
    /// the Turmoil build a blocking job runs as one step of the simulated scheduler, so a job that
    /// blocked until the test released it would stop the only thread the release can run on.
    #[cfg(all(test, not(any(feature = "loom", feature = "shuttle"))))]
    pub(crate) async fn hold(&self) -> HeldPermit {
        self.acquire(None).await
    }

    async fn wait_for_permit(&self, waits: Option<&CapacityWaits>) -> OwnedSemaphorePermit {
        self.counts.waiting.fetch_add(1, Ordering::AcqRel);
        let waiting = WaitingForPermit(&self.counts.waiting);
        let told = waits.map(CapacityWaits::begin_wait);
        let permit = StdArc::clone(&self.permits)
            .acquire_owned()
            .await
            .assured("a CPU semaphore stays open for the executor's lifetime");
        drop(told);
        drop(waiting);
        permit
    }
}

/// Everything a caller hands over to its job: the job itself, the charge it runs under and the
/// state it carries for the caller.
struct HandedOver<S, F> {
    state: S,
    reservation: Reservation,
    job: F,
}

/// The caller's claim on what it handed over, until a blocking thread starts the job. Dropping it
/// before then takes everything back: the state goes home and the charge returns to its class.
/// Once a thread started the job, the job keeps all of it until it returns.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        bounded,
        reason = "a withdrawing caller takes back only its own job, before a thread starts it",
        key = "one CPU semaphore job",
        bound = "one take, with the state's return, destruction and the charge's release outside \
                 the lock"
    )
)]
struct Withdrawal<'a, S, F> {
    slot: Arc<Mutex<Option<HandedOver<S, F>>>>,
    /// The caller's home for the state, held until the job has run.
    home: Option<&'a mut Option<S>>,
}

impl<'a, S, F> Withdrawal<'a, S, F> {
    /// The job ran: nothing is left to take back, and `home` is the caller's again.
    fn disarm(mut self) -> &'a mut Option<S> {
        self.home
            .take()
            .verified("a withdrawal holds the caller's home until it is disarmed, once")
    }
}

impl<S, F> Drop for Withdrawal<'_, S, F> {
    fn drop(&mut self) {
        let Some(home) = self.home.take() else {
            return;
        };
        let withdrawn = self.slot.lock().take();
        // Hand the state back, and destroy the job and its charge, outside the lock.
        if let Some(HandedOver { state, .. }) = withdrawn {
            *home = Some(state);
        }
    }
}

/// A granted permit, counted as completed and returned to its semaphore when dropped.
pub(crate) struct HeldPermit {
    permit: Option<OwnedSemaphorePermit>,
    counts: Arc<PermitCounts>,
}

impl HeldPermit {
    /// The job ran from `started_at` until now: count its work, then give the permit back.
    fn finish(self, started_at: Instant) {
        self.counts
            .worked_nanos
            .fetch_add(elapsed_nanos(started_at), Ordering::AcqRel);
        drop(self);
    }
}

impl Drop for HeldPermit {
    fn drop(&mut self) {
        // The counts are observations for metrics and checks: no reader orders another read by
        // them, so the permit's return and the count make no claim about each other's visibility.
        drop(self.permit.take());
        self.counts.completed.fetch_add(1, Ordering::AcqRel);
    }
}

/// One job's wait for a permit, counted from when it found every permit held.
struct WaitingForPermit<'a>(&'a AtomicUsize);

impl Drop for WaitingForPermit<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

fn elapsed_nanos(started_at: Instant) -> u64 {
    u64::try_from(started_at.elapsed().as_nanos()).assured(
        "a node would have to run for 584 years for one wait or job to overflow nanosecond \
         counting",
    )
}

#[cfg(all(
    test,
    not(any(feature = "loom", feature = "shuttle", feature = "turmoil"))
))]
#[path = "cpu_semaphore_tests.rs"]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "cpu_semaphore_checks.rs"]
mod shuttle_checks;
