//! Async tasks, selected for the build's execution mode: spawning and joining them, yielding and
//! the cooperative budget, aborting them, and tracking a group of them.
//!
//! Every async loop whose body performs async work calls [`consume_budget`] once per iteration near
//! the top of its body, so a loop that always has work ready still lets the scheduler run other
//! tasks.
//!
//! A task's join never returns its panic as a value. A panic ends the process where it starts,
//! through the endpoint its executable installs ([`crate::panic_endpoint`]), so a join is never
//! reached in such a process. Where no endpoint is installed, in a test or a library's host, the
//! runtime still catches the panic of the task it ran; [`JoinHandle`] and [`JoinSet`] then re-raise
//! it in the task that awaits the join, with its original payload. The only error a join returns
//! is [`Cancelled`]: the task was aborted, or its runtime shut down, before it finished.
//!
//! [`unconstrained`] polls a future outside the cooperative budget. Once a task has spent its
//! budget, Tokio's channels and timers read as not ready even when their value has arrived, so an
//! owner that must learn what has already arrived without waiting for anything polls through it:
//! a confirmation window settling every answer its broker gave before a publish failed is one. A
//! future polled this way is never made to yield, so its owner bounds how much it polls. Shuttle
//! has no cooperative budget, and there it only forwards the poll.
//!
//! [`within_budget`] is for the futures of a task that polls many of them through one set. It ends
//! the task's turn once the budget is spent, where the set would go on to poll each of its other
//! ready futures to be told by each that nothing is ready.
//!
//! [`spawn_blocking`] is the runtime's mechanism, not a policy: variable-size and blocking work
//! belongs to the bounded executor, which charges and cancels it and runs blocking I/O here.
//! `just validate-primitive-boundary` rejects it outside the executor's dispatch owner unless
//! `crates/primitives/blocking-permissions.toml` lists it for the file that names it, with the
//! owner, why that owner stays outside the executor, and what bounds its work instead.
//!
//! `block_in_place` blocks the runtime worker thread that calls it without any of the executor's
//! admission, charges or cancellation, so no file owns it by default: the check rejects it unless a
//! blocking permission lists it for the file that names it, with that owner's reason and bound. A
//! Shuttle build does not provide it.
//!
//! [`spawn_cpu`] runs an admitted CPU worker. Each callback runs one bounded job and says whether
//! another is ready. Ordinary workers drain on the executor's protected blocking runtime, Shuttle
//! workers use its modeled blocking pool, and Turmoil workers yield on the simulated scheduler
//! between jobs. The executor owns admission and termination. `just validate-primitive-boundary`
//! confines worker dispatch to the executor.

use std::{
    fmt,
    future::Future,
    pin::Pin,
    task::{Context, Poll, ready},
};

use pin_project_lite::pin_project;
#[cfg(feature = "shuttle")]
use shuttle_tokio::task::coop::has_budget_remaining;
#[cfg(feature = "shuttle")]
pub use shuttle_tokio::task::coop::unconstrained;
#[cfg(feature = "shuttle")]
pub use shuttle_tokio::task::{AbortHandle, consume_budget, yield_now};
#[cfg(feature = "shuttle")]
pub use shuttle_tokio_util::task::TaskTracker;
#[cfg(feature = "shuttle")]
pub use shuttle_tokio_util::task::task_tracker::TaskTrackerToken;
#[cfg(not(feature = "shuttle"))]
use tokio::task::coop::has_budget_remaining;
#[cfg(not(feature = "shuttle"))]
pub use tokio::task::coop::unconstrained;
#[cfg(not(feature = "shuttle"))]
pub use tokio::task::{AbortHandle, block_in_place, consume_budget, yield_now};
#[cfg(not(feature = "shuttle"))]
pub use tokio_util::task::TaskTracker;
#[cfg(not(feature = "shuttle"))]
pub use tokio_util::task::task_tracker::TaskTrackerToken;

/// The backend's own join types, which can return a task's panic as a value. Nothing outside this
/// module names them. An ordinary build's are Tokio's own, which the join wraps and nothing else.
mod backend {
    #[cfg(feature = "shuttle")]
    pub(super) use shuttle_tokio::task::{JoinError, JoinHandle, JoinSet, spawn, spawn_blocking};
    #[cfg(not(any(feature = "shuttle", feature = "turmoil")))]
    pub(super) use tokio::task::spawn_blocking;
    #[cfg(not(feature = "shuttle"))]
    pub(super) use tokio::task::{JoinError, JoinHandle, JoinSet, spawn};

    // An ordinary build's join wraps Tokio's own handle and set, never another type.
    #[cfg(not(any(feature = "shuttle", feature = "turmoil", feature = "loom")))]
    const _: fn(JoinHandle<()>) -> tokio::task::JoinHandle<()> = |handle| handle;
    #[cfg(not(any(feature = "shuttle", feature = "turmoil", feature = "loom")))]
    const _: fn(JoinSet<()>) -> tokio::task::JoinSet<()> = |set| set;
}

/// Why a task's join ended without the task's output: the task was aborted, or its runtime shut
/// down, before it finished. A task's panic is never a reason: it ends the process, or re-raises in
/// the task awaiting the join.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "a join's cancellation is the ordinary signal that its task was aborted or its \
                  runtime stopped before the task finished"
    )
)]
pub struct Cancelled;

impl fmt::Display for Cancelled {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("the task was cancelled before it finished")
    }
}

impl std::error::Error for Cancelled {}

/// Reads a backend join error: a cancellation becomes [`Cancelled`], and a panic the runtime caught
/// is re-raised, with its original payload, in the task that awaits the join.
#[cfg_attr(
    nervix_lint,
    nervix::panic_boundary(
        join,
        reason = "the runtime contains a task's panic; the join re-raises it in its awaiting task \
                  instead of returning it as a value"
    )
)]
fn rejoined(ended: backend::JoinError) -> Cancelled {
    // A cancellation is read first: Shuttle's join error cannot hand over a panic, and a Shuttle
    // execution already ends at a task's first panic, so only a cancellation reaches a join there.
    if ended.is_cancelled() {
        return Cancelled;
    }
    match ended.try_into_panic() {
        Ok(payload) => std::panic::resume_unwind(payload),
        Err(_cancelled) => Cancelled,
    }
}

/// Start `future` as a task on the current runtime.
pub fn spawn<F>(future: F) -> JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    JoinHandle(backend::spawn(future))
}

/// Start `future` as a task on the runtime `handle` names.
#[cfg(not(feature = "shuttle"))]
pub fn spawn_on<F>(handle: &crate::runtime::Handle, future: F) -> JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    JoinHandle(handle.spawn(future))
}

/// Run `job` on the runtime's blocking threads.
#[cfg(not(feature = "turmoil"))]
pub fn spawn_blocking<F, T>(job: F) -> JoinHandle<T>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    JoinHandle(backend::spawn_blocking(job))
}

/// Run one synchronous job on the simulated host. Its real filesystem operations finish at
/// this scheduler step. Host I/O completion on a separate thread cannot advance simulated time.
#[cfg(all(feature = "turmoil", not(feature = "shuttle")))]
pub fn spawn_blocking<T: Send + 'static>(
    job: impl FnOnce() -> T + Send + 'static,
) -> JoinHandle<T> {
    spawn(async move { job() })
}

/// Dispatch work on an executor-owned native blocking runtime, entering the submitting runtime
/// while it runs so a job sees the same timers and services as its caller.
#[cfg(not(any(feature = "shuttle", feature = "loom", feature = "turmoil")))]
pub fn spawn_blocking_on<T: Send + 'static>(
    target: &crate::runtime::Handle,
    job: impl FnOnce() -> T + Send + 'static,
) -> JoinHandle<T> {
    let caller = crate::runtime::Handle::current();
    JoinHandle(target.spawn_blocking(move || {
        let _entered = caller.enter();
        job()
    }))
}

/// A task's handle: awaiting it joins the task. Dropping it detaches the task, which runs on.
pub struct JoinHandle<T>(backend::JoinHandle<T>);

impl<T> JoinHandle<T> {
    /// Abort the task. Its join then ends with [`Cancelled`], unless it finished first.
    pub fn abort(&self) {
        self.0.abort();
    }

    /// Whether the task has finished, by returning, panicking or being aborted.
    pub fn is_finished(&self) -> bool {
        self.0.is_finished()
    }

    /// A handle that aborts the task without joining it.
    pub fn abort_handle(&self) -> AbortHandle {
        self.0.abort_handle()
    }
}

impl<T> fmt::Debug for JoinHandle<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_tuple("JoinHandle").finish_non_exhaustive()
    }
}

impl<T> Future for JoinHandle<T> {
    type Output = Result<T, Cancelled>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let joined = ready!(Pin::new(&mut self.get_mut().0).poll(context));
        Poll::Ready(joined.map_err(rejoined))
    }
}

/// A set of tasks, joined in the order they finish.
pub struct JoinSet<T>(backend::JoinSet<T>);

impl<T> Default for JoinSet<T> {
    fn default() -> Self {
        Self(backend::JoinSet::default())
    }
}

impl<T> fmt::Debug for JoinSet<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("JoinSet")
            .field("len", &self.0.len())
            .finish()
    }
}

impl<T: 'static> JoinSet<T> {
    pub fn new() -> Self {
        Self(backend::JoinSet::new())
    }

    /// Start `future` as a task of this set on the current runtime.
    pub fn spawn<F>(&mut self, future: F) -> AbortHandle
    where
        F: Future<Output = T> + Send + 'static,
        T: Send,
    {
        self.0.spawn(future)
    }

    /// Join the next task to finish, or `None` when the set is empty.
    pub async fn join_next(&mut self) -> Option<Result<T, Cancelled>> {
        let joined = self.0.join_next().await?;
        Some(joined.map_err(rejoined))
    }

    /// Join a task that has already finished, without waiting. Shuttle's set has no such join.
    #[cfg(not(feature = "shuttle"))]
    pub fn try_join_next(&mut self) -> Option<Result<T, Cancelled>> {
        let joined = self.0.try_join_next()?;
        Some(joined.map_err(rejoined))
    }

    /// Abort every task in the set; each one's join then ends with [`Cancelled`].
    pub fn abort_all(&mut self) {
        self.0.abort_all();
    }

    /// Abort every task and wait for each to end.
    pub async fn shutdown(&mut self) {
        self.abort_all();
        while self.join_next().await.is_some() {}
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

pin_project! {
    /// A future polled only while its task has cooperative budget left. See [`within_budget`].
    #[derive(Debug)]
    #[must_use = "futures do nothing unless they are polled"]
    pub struct WithinBudget<F> {
        #[pin]
        future: F,
    }
}

/// Polls `future` only while its task has cooperative budget left, and ends the task's turn
/// otherwise. A task that polls many futures through one set, such as `FuturesUnordered`, wraps
/// each of them.
///
/// Once a task has spent its budget, Tokio's channels and timers read as not ready and ask for
/// another poll on the task's next turn. A set cannot tell that from a future that waits, so it
/// goes on through all its ready futures, and each is woken again for the next turn. A turn then
/// costs as much as the set is long and still moves on only the few futures the budget covers:
/// the set as a whole costs the square of its length. A future wrapped here wakes itself instead,
/// which a set takes as the wish to yield it is, so the turn ends and the next one starts with a
/// fresh budget.
///
/// Shuttle keeps no cooperative budget, and there this only forwards the poll.
pub fn within_budget<F: Future>(future: F) -> WithinBudget<F> {
    WithinBudget { future }
}

impl<F: Future> Future for WithinBudget<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        if !has_budget_remaining() {
            context.waker().wake_by_ref();
            return Poll::Pending;
        }
        self.project().future.poll(context)
    }
}

/// A task handle that aborts its task when dropped.
#[must_use = "dropping the handle aborts the task immediately"]
pub struct AbortOnDropHandle<T>(JoinHandle<T>);

impl<T> AbortOnDropHandle<T> {
    pub fn new(handle: JoinHandle<T>) -> Self {
        Self(handle)
    }

    /// End the task now, while keeping the handle to await its cancellation.
    pub fn abort(&self) {
        self.0.abort();
    }

    /// Whether the task has finished.
    pub fn is_finished(&self) -> bool {
        self.0.is_finished()
    }
}

impl<T> Drop for AbortOnDropHandle<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl<T> fmt::Debug for AbortOnDropHandle<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_tuple("AbortOnDropHandle")
            .field(&self.0)
            .finish()
    }
}

impl<T> Future for AbortOnDropHandle<T> {
    type Output = Result<T, Cancelled>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.get_mut().0).poll(context)
    }
}

/// Run the executor's callback once per admitted job until it returns false. A callback that
/// drains a lane also owns that lane's empty-to-idle transition.
///
/// Ordinary and Shuttle builds retain one blocking-pool dispatch for the worker's whole backlog.
/// Turmoil keeps each callback on the simulated host and yields between callbacks, so each bounded
/// job remains a separate simulation step. No worker thread waits for more work after it is idle.
#[cfg(not(feature = "turmoil"))]
pub fn spawn_cpu(mut run_next: impl FnMut() -> bool + Send + 'static) -> JoinHandle<()> {
    spawn_blocking(move || while run_next() {})
}

/// Run admitted jobs on the simulated host, yielding between callbacks that have more work.
#[cfg(all(feature = "turmoil", not(feature = "shuttle")))]
pub fn spawn_cpu(mut run_next: impl FnMut() -> bool + Send + 'static) -> JoinHandle<()> {
    spawn(async move {
        loop {
            consume_budget().await;
            if !run_next() {
                break;
            }
            yield_now().await;
        }
    })
}
