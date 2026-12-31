//! What one loaded model session holds, counted where ONNX Runtime takes it.
//!
//! Layer: data plane.
//! Owns: the measure of a session's load on the thread that runs it, and the count of a loaded
//! session's native memory: what its load left allocated and what its memory pool took since, in
//! the node's held memory and in the figures every unit whose branches run the session read.
//! Depends on: the process allocator's counters of the calling thread, ONNX Runtime's statistics of
//! a session's pool, the units' session count and the node's held memory.
//! Must not know: Models, tensors, what a run computes or how the count is shown.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "counts what a node's loaded model sessions hold")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "reads a retained pool after the admitted jobs of a branch task"
    )
)]

use std::ffi::CStr;

use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::{HeldBytes, HeldGrowth, HeldLine, HeldMemory};
use nervix_models::{HeldMemoryHolder, InferencerWorkingMemory};
use nervix_primitives::sync::StdArc;
use nervix_recovery::Reported as _;
use ort::{
    AsPointer as _,
    memory::{AllocationDevice, Allocator, AllocatorType, MemoryInfo, MemoryType},
    session::Session,
};
use tikv_jemalloc_ctl::thread::{self, ThreadLocal};

use crate::metrics::InferencerSessionCount;

/// Why ONNX Runtime's figures for a session's memory pool could not be read. The session runs all
/// the same, so this only leaves its count as it was.
#[derive(Debug, thiserror::Error)]
enum SessionPoolError {
    #[error("ONNX Runtime did not open the session's memory pool")]
    Open,
    #[error("ONNX Runtime refused to report the session's memory pool with status {status:?}")]
    Refused { status: ort::ErrorCode },
    #[error("ONNX Runtime reports no byte count {statistic:?} for the session's memory pool")]
    Statistic { statistic: &'static CStr },
}

/// What one of the process allocator's two counters of the calling thread has risen by since
/// [`Self::taken`] or [`Self::returned`] began it. The counters cover every allocation of the
/// thread, a C library's included, since the server's C libraries allocate through jemalloc too.
pub(super) struct ThreadCount {
    counter: ThreadLocal<u64>,
    before: u64,
}

impl ThreadCount {
    /// Counts the bytes the calling thread takes from here on.
    fn taken() -> Self {
        Self::of(thread::allocatedp::read().assured("the server's process allocator is jemalloc"))
    }

    /// Counts the bytes the calling thread returns from here on.
    fn returned() -> Self {
        Self::of(thread::deallocatedp::read().assured("the server's process allocator is jemalloc"))
    }

    fn of(counter: ThreadLocal<u64>) -> Self {
        // SAFETY: The calling thread just acquired its own counter for this measurement.
        let before = unsafe { counter.get() };
        Self { counter, before }
    }

    fn bytes(&self) -> u64 {
        // SAFETY: ThreadLocal cannot leave its owning thread. The load or inference job reads
        // the counter before its synchronous work returns and before thread-local cleanup.
        let after = unsafe { self.counter.get() };
        after
            .checked_sub(self.before)
            .assured("jemalloc only raises a thread's counters")
    }
}

/// The memory the calling thread takes and keeps while it loads a session.
///
/// ONNX Runtime does not say what a session holds. Its statistics cover only the pool of a session
/// that retains its working memory, and leave out every weight the library reads as the model
/// stores it. The thread that loads the session can tell: a session has no threads of its own, so
/// its whole load runs on one.
struct LoadCount {
    taken: ThreadCount,
    returned: ThreadCount,
}

impl LoadCount {
    fn begin() -> Self {
        Self {
            taken: ThreadCount::taken(),
            returned: ThreadCount::returned(),
        }
    }

    fn kept(&self) -> u64 {
        nervix_primitives::expect_lint!(
            nervix::clamped_arithmetic,
            "a load that returned more than it took, freeing what another left, keeps nothing",
            self.taken.bytes().saturating_sub(self.returned.bytes())
        )
    }
}

/// What the memory pool of one session that retains its working memory has taken from the process
/// allocator, as ONNX Runtime counts it. The pool belongs to that session alone, so nothing another
/// session or a thread keeps is in the figure.
struct PoolTaken;

impl PoolTaken {
    /// The bytes the pool has taken from the process allocator, under ONNX Runtime's name for them.
    const TAKEN: &'static CStr = c"TotalAllocated";

    fn read(session: &Session) -> error_stack::Result<u64, SessionPoolError> {
        let memory = MemoryInfo::new(
            AllocationDevice::CPU,
            0,
            AllocatorType::Arena,
            MemoryType::Default,
        )
        .change_context(SessionPoolError::Open)?;
        let allocator = Allocator::new(session, memory).change_context(SessionPoolError::Open)?;
        PoolStatistics::read(&allocator)?.bytes(Self::TAKEN)
    }
}

/// What ONNX Runtime reports of one pool at one moment.
struct PoolStatistics(*mut ort::sys::OrtKeyValuePairs);

impl PoolStatistics {
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "ONNX Runtime's function table copies a pool's counters into a collection, \
                      without running a model or waiting"
        )
    )]
    fn read(pool: &Allocator) -> error_stack::Result<Self, SessionPoolError> {
        let api = ort::api();
        let mut statistics = std::ptr::null_mut();
        // SAFETY: `pool` is a live allocator for this call, which either writes a collection the
        // caller owns or answers a status the caller owns.
        let status = unsafe { (api.AllocatorGetStats)(pool.ptr(), &mut statistics) };
        if !status.0.is_null() {
            // SAFETY: a non-null status is valid until it is released below.
            let code = unsafe { (api.GetErrorCode)(status.0) };
            // SAFETY: a non-null status belongs to the caller, released exactly once.
            unsafe { (api.ReleaseStatus)(status.0) };
            return Err(Report::new(SessionPoolError::Refused {
                status: code.into(),
            }));
        }
        Ok(Self(statistics))
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "ONNX Runtime's function table looks one name up in a \
                                   collection this value owns")
    )]
    fn bytes(&self, statistic: &'static CStr) -> error_stack::Result<u64, SessionPoolError> {
        if self.0.is_null() {
            return Err(Report::new(SessionPoolError::Statistic { statistic }));
        }
        // SAFETY: the collection is live until `self` is dropped, and the key is NUL-terminated.
        let value = unsafe { (ort::api().GetKeyValue)(self.0, statistic.as_ptr()) };
        if value.is_null() {
            return Err(Report::new(SessionPoolError::Statistic { statistic }));
        }
        // SAFETY: a value the collection holds is NUL-terminated and lives as long as it does.
        let value = unsafe { CStr::from_ptr(value) };
        let value = value
            .to_str()
            .change_context_lazy(|| SessionPoolError::Statistic { statistic })?;
        value
            .parse::<u64>()
            .change_context_lazy(|| SessionPoolError::Statistic { statistic })
    }
}

impl Drop for PoolStatistics {
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "ONNX Runtime's function table frees the collection this value owns"
        )
    )]
    fn drop(&mut self) {
        if !self.0.is_null() {
            // SAFETY: the collection belongs to this value, released exactly once.
            unsafe { (ort::api().ReleaseKeyValuePairs)(self.0) };
        }
    }
}

/// A session's load being measured on the thread that runs it, from before its first allocation.
pub(super) struct LoadMeasure {
    count: LoadCount,
    working_memory: InferencerWorkingMemory,
}

impl LoadMeasure {
    /// Begins measuring a load on the calling thread, which runs all of it.
    pub(super) fn begin(working_memory: InferencerWorkingMemory) -> Self {
        Self {
            count: LoadCount::begin(),
            working_memory,
        }
    }

    /// Ends the measure on the same thread once the load has `session`, and counts what the load
    /// left allocated, in the units' figures and on the `sessions` line of `held`, for as long as
    /// the returned count lives.
    pub(super) fn end(self, session: &Session, held: &HeldMemory) -> SessionMemory {
        let loaded = self.count.kept();
        let sessions = held.line(HeldMemoryHolder::Sessions);
        let at_load = match self.working_memory {
            InferencerWorkingMemory::Released => None,
            InferencerWorkingMemory::Retained => match PoolTaken::read(session) {
                Ok(taken) => Some(taken),
                Err(error) => {
                    Err::<(), _>(error).reported("read a loaded inference session's memory pool");
                    None
                }
            },
        };
        let count = StdArc::new(InferencerSessionCount::new(loaded));
        let pool = at_load.map(|at_load| {
            StdArc::new(SessionPool {
                at_load,
                grown: sessions.hold_growing(),
                count: StdArc::clone(&count),
                state: held.line(HeldMemoryHolder::State),
            })
        });
        SessionMemory {
            _loaded: sessions.hold(loaded),
            count,
            pool,
        }
    }
}

/// The count of one loaded session's native memory, in the node's held memory and in the figures
/// of every unit whose branches run the session. The session holds it, so the count of its load
/// leaves both when the session ends.
pub(super) struct SessionMemory {
    /// What the session's load left allocated: the model's weights, its graph and kernels, the
    /// copies ONNX Runtime packed of the weights and the pool as the load left it. It stays as long
    /// as the session.
    _loaded: HeldBytes,
    /// What the units whose branches run the session read: the load, and what the pool took since.
    count: StdArc<InferencerSessionCount>,
    /// Nothing for a session that releases its working memory: it keeps none between runs.
    pool: Option<StdArc<SessionPool>>,
}

impl SessionMemory {
    /// What the units whose branches run the session read.
    pub(super) fn count(&self) -> &StdArc<InferencerSessionCount> {
        &self.count
    }

    /// The session's pool, for a session that keeps its working memory.
    pub(super) fn pool(&self) -> Option<&StdArc<SessionPool>> {
        self.pool.as_ref()
    }
}

/// The memory pool of one session that keeps its working memory, counted by what it has taken
/// beyond what the session's load left.
///
/// The pool keeps every run's working memory for the runs after it, whichever branch's they are,
/// and never gives memory back, so what it has taken only grows. Each read of it raises the count
/// to what it has taken: reads that branches running at once make in any order leave the count at
/// the latest, and what the runs use at the moment of a read does not change it. The state tensors
/// the session's runs return to the branches that carry state live in the pool too: they count
/// here, once, and in the state line of the node's held memory alone. That line counts them for
/// whom the session counts, so an inferencer that shows the session it runs beside its own memory
/// shows them once. Such a tensor can outlive the session, as a checkpoint's can, and ONNX Runtime
/// keeps the pool for as long as one does, so each holds the pool's count.
pub(super) struct SessionPool {
    /// What the pool had taken when the load ended, which the load's count holds already.
    at_load: u64,
    /// What it has taken since, on the node's line for sessions.
    grown: HeldGrowth,
    /// What the units whose branches run the session read.
    count: StdArc<InferencerSessionCount>,
    /// Where the state tensors that live in the pool show as state.
    state: HeldLine,
}

impl SessionPool {
    /// Shows `bytes` of a state tensor that lives in the pool as state, for as long as the returned
    /// count lives. The pool's own count holds its memory in the node's total.
    pub(super) fn hold_state(&self, bytes: u64) -> HeldBytes {
        self.state.hold_shared(bytes)
    }

    /// How far the count of a session may lag what its pool took, for each branch that runs it.
    /// Reading the pool's figures takes microseconds, which a branch's small jobs share this way:
    /// one that takes less leaves the read to a later job. ONNX Runtime grows a pool by a mebibyte
    /// or more at a time, so the job that grew it reads it.
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "the precision docs/src/capacity-planning.md states for a session's count, \
                      under What A Model Session Holds"
        )
    )]
    const LAG: u64 = 1024 * 1024;

    /// Counts again what the pool of `session` has taken, and tells whether it could. Figures that
    /// cannot be read leave the count as it was.
    fn read(&self, session: &Session) -> bool {
        match PoolTaken::read(session) {
            Ok(taken) => {
                let grown = nervix_primitives::expect_lint!(
                    nervix::clamped_arithmetic,
                    "a pool that the load left larger than it reports now, which ONNX Runtime's \
                     pool never does, has grown by nothing since",
                    taken.saturating_sub(self.at_load)
                );
                let raised = self.grown.raise_to(grown);
                if raised != 0 {
                    self.count.add(raised);
                }
                true
            }
            Err(error) => {
                Err::<(), _>(error).reported("read an inference session's memory pool");
                false
            }
        }
    }
}

/// What one branch's jobs took from the process allocator since it last read the pool of the
/// session it runs. A branch owns its own, so no other branch's jobs touch it.
#[derive(Default)]
pub(super) struct PoolReads {
    unread: u64,
}

impl PoolReads {
    /// Begins one admitted job of the branch on the calling thread.
    pub(super) fn begin_job() -> ThreadCount {
        ThreadCount::taken()
    }

    /// Ends the job that `taken` began, on the same thread, once its runs are over and it has
    /// dropped the tensors they answered with. Reads the pool of `session` again when the branch's
    /// jobs since its last read can have grown it by [`SessionPool::LAG`]: the pool grows only by
    /// memory a job takes, so it has grown by no more than they took.
    pub(super) fn end_job(&mut self, pool: &SessionPool, session: &Session, taken: ThreadCount) {
        self.unread = self
            .unread
            .checked_add(taken.bytes())
            .assured("one process never takes 2^64 bytes");
        if self.unread >= SessionPool::LAG && pool.read(session) {
            self.unread = 0;
        }
    }
}

#[cfg(test)]
mod tests;
