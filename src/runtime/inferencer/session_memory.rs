//! What one native session holds, counted where ONNX Runtime takes it.
//!
//! Layer: data plane.
//! Owns: the measure of a load on the thread that runs it, and the count of a session's native
//! memory: what its load left allocated of its own, beside the model it shares, and what its memory
//! pool keeps for a later run.
//! Depends on: the process allocator's counters of the calling thread, ONNX Runtime's statistics of
//! a session's pool, the unit's inference recorder and the node's held memory.
//! Must not know: Models, tensors, what a run computes or how the count is shown.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "counts what a branch's native session holds")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "reads a retained pool after each admitted job of a branch task"
    )
)]

use std::ffi::CStr;

use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_execution::{HeldBytes, HeldLine};
use nervix_models::InferencerWorkingMemory;
use nervix_recovery::Reported as _;
use ort::{
    AsPointer as _,
    memory::{AllocationDevice, Allocator, AllocatorType, MemoryInfo, MemoryType},
    session::Session,
};
use tikv_jemalloc_ctl::thread::{self, ThreadLocal};

use crate::metrics::{InferencerSessionBytes, InferencerStateMetrics};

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
    #[error("the session's memory pool reports {in_use} bytes in use of the {taken} it took")]
    InUse { taken: u64, in_use: u64 },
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
        Self {
            counter,
            before: counter.get(),
        }
    }

    fn bytes(&self) -> u64 {
        self.counter
            .get()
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

/// What is known of the memory pool of one session that retains its working memory. The pool belongs
/// to that session alone, so nothing another session or a thread keeps is in its figures. A thread's
/// counters could not stand in for them: a thread keeps some scratch memory of its own after it ran
/// a model.
struct SessionPool {
    /// What the pool kept for a later run when it was last read.
    idle: u64,
    /// What the jobs since took from the process allocator. The pool grows only by memory a job
    /// takes, so it has grown by no more than this.
    unread: u64,
}

impl SessionPool {
    /// How far the count of a session may lag what its pool took. Reading the pool's figures takes
    /// microseconds, which small jobs share this way: one that takes less leaves the read to a
    /// later job. ONNX Runtime grows a pool by a mebibyte or more at a time, so the job that grew it
    /// reads it.
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "the precision docs/src/capacity-planning.md states for a session's count, \
                      under What A Model Session Holds"
        )
    )]
    const LAG: u64 = 1024 * 1024;
    /// The bytes the pool has taken from the process allocator, under ONNX Runtime's name for them.
    const TAKEN: &'static CStr = c"TotalAllocated";
    /// The bytes of the pool in use, under ONNX Runtime's name for them.
    const IN_USE: &'static CStr = c"InUse";

    /// Reads what the pool of `session` keeps for a later run: what it has taken, less what is in
    /// use. In use are the weights the library packed, which the load already counted, and the state
    /// tensors the branch still holds, which are its state and not its session's.
    fn read(session: &Session) -> error_stack::Result<Self, SessionPoolError> {
        let memory = MemoryInfo::new(
            AllocationDevice::CPU,
            0,
            AllocatorType::Arena,
            MemoryType::Default,
        )
        .change_context(SessionPoolError::Open)?;
        let allocator = Allocator::new(session, memory).change_context(SessionPoolError::Open)?;
        let statistics = PoolStatistics::read(&allocator)?;
        let taken = statistics.bytes(Self::TAKEN)?;
        let in_use = statistics.bytes(Self::IN_USE)?;
        let idle = taken
            .checked_sub(in_use)
            .ok_or_else(|| Report::new(SessionPoolError::InUse { taken, in_use }))?;
        Ok(Self { idle, unread: 0 })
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

/// A load being measured on the thread that runs it, from before its first allocation: a session's
/// load, and whatever that thread reads for it on the way, such as the weights of a model its
/// session shares.
pub(super) struct LoadMeasure {
    count: LoadCount,
    working_memory: InferencerWorkingMemory,
}

/// What a measured load left allocated beside the pool of the session it loaded, and that pool.
pub(super) struct MeasuredLoad {
    /// It stays allocated for as long as what the load produced lives.
    kept: u64,
    /// Nothing for a session that releases its working memory: it keeps none between runs.
    pool: Option<SessionPool>,
}

impl LoadMeasure {
    /// Begins measuring a load on the calling thread, which runs all of it.
    pub(super) fn begin(working_memory: InferencerWorkingMemory) -> Self {
        Self {
            count: LoadCount::begin(),
            working_memory,
        }
    }

    /// Ends the measure on the same thread once the load has `session`.
    pub(super) fn end(self, session: &Session) -> MeasuredLoad {
        let loaded = self.count.kept();
        let pool = match self.working_memory {
            InferencerWorkingMemory::Released => None,
            InferencerWorkingMemory::Retained => match SessionPool::read(session) {
                Ok(pool) => Some(pool),
                Err(error) => {
                    Err::<(), _>(error).reported("read a loaded inference session's memory pool");
                    None
                }
            },
        };
        let kept = match &pool {
            None => loaded,
            Some(pool) => nervix_primitives::expect_lint!(
                nervix::clamped_arithmetic,
                "the thread counted the load and the library its pool, and a load keeps no less \
                 than nothing however the two disagree",
                loaded.saturating_sub(pool.idle)
            ),
        };
        MeasuredLoad { kept, pool }
    }
}

impl MeasuredLoad {
    /// Counts the session this load loaded as holding all of what the load left: a session that
    /// loaded nothing it shares.
    pub(super) fn into_own(
        self,
        metrics: &InferencerStateMetrics,
        sessions: &HeldLine,
    ) -> SessionMemory {
        let Self { kept, pool } = self;
        SessionMemory::new(kept, pool, metrics, sessions)
    }

    /// Counts the session this load loaded as holding nothing of its own beside its pool, and
    /// returns what the load left for the model loaded with the session, whose count takes it
    /// whole: the weights it read and the packed copies, and with them the graph and kernels of
    /// this first session of the model.
    pub(super) fn into_model(
        self,
        metrics: &InferencerStateMetrics,
        sessions: &HeldLine,
    ) -> (SessionMemory, u64) {
        let Self { kept, pool } = self;
        (SessionMemory::new(0, pool, metrics, sessions), kept)
    }
}

/// The count of one session's native memory beside the model it runs, in the figures of its
/// inferencer's unit and in the node's held memory. The session holds it, so the count leaves both
/// whenever the session ends, with a panicked run included.
pub(super) struct SessionMemory {
    /// What the session holds of its own beside its pool and the model it shares: its graph and
    /// kernels. Nothing for the session whose load loaded the model: the model's count took that
    /// load whole. It stays as long as the session.
    own: u64,
    /// Nothing for a session that releases its working memory: it keeps none between runs.
    pool: Option<SessionPool>,
    counted: InferencerSessionBytes,
    /// The same bytes in the node's held memory, on its line for sessions.
    held: HeldBytes,
}

impl SessionMemory {
    /// Counts a session that holds `own` bytes beside `pool`, in the figures of `metrics` and on
    /// the node's `sessions` line.
    fn new(
        own: u64,
        pool: Option<SessionPool>,
        metrics: &InferencerStateMetrics,
        sessions: &HeldLine,
    ) -> Self {
        let held = match &pool {
            None => own,
            Some(pool) => own
                .checked_add(pool.idle)
                .assured("one process never holds 2^64 bytes"),
        };
        Self {
            own,
            pool,
            counted: metrics.track_session(held),
            held: sessions.hold(held),
        }
    }

    /// Begins one admitted job of the session on the calling thread. A session without a pool holds
    /// the same after every job, so there is nothing to count.
    pub(super) fn begin_job(&self) -> Option<ThreadCount> {
        self.pool.as_ref().map(|_| ThreadCount::taken())
    }

    /// Ends the job of `session` that `taken` began, on the same thread, once its runs are over and
    /// it has dropped the tensors they answered with. Counts again what the session's pool keeps
    /// when the jobs since the last count can have grown it by [`SessionPool::LAG`].
    pub(super) fn end_job(&mut self, session: &Session, taken: Option<ThreadCount>) {
        let (Some(pool), Some(taken)) = (&mut self.pool, taken) else {
            return;
        };
        pool.unread = pool
            .unread
            .checked_add(taken.bytes())
            .assured("one process never takes 2^64 bytes");
        if pool.unread >= SessionPool::LAG {
            self.recount(session);
        }
    }

    /// Counts again what the pool of `session` keeps. Figures that cannot be read leave the last
    /// count in place.
    fn recount(&mut self, session: &Session) {
        match SessionPool::read(session) {
            Ok(pool) => {
                let held = self
                    .own
                    .checked_add(pool.idle)
                    .assured("one process never holds 2^64 bytes");
                self.pool = Some(pool);
                self.counted.set(held);
                self.held.resize(held);
            }
            Err(error) => {
                Err::<(), _>(error).reported("read an inference session's memory pool");
            }
        }
    }
}

#[cfg(test)]
mod tests;
