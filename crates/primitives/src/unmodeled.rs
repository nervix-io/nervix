//! Real primitives that stay outside every model, in every mode.
//!
//! Some state has to be real even in a build that runs a model checker. A runner keeps statistics
//! across the many model executions it starts, and a model execution cannot own them. An external
//! library can require the exact type of the library it was written against. A thread the model
//! does not run, such as a timer thread the operating system schedules, cannot touch a modeled
//! primitive at all. A harness's real-time bound must not follow a paused or simulated clock, and
//! the ports a harness reserves for real processes must be the operating system's.
//!
//! Every use of this module is a permission: `crates/primitives/unmodeled-permissions.toml` names
//! the file, the items it uses, the owner that needs them, why a real primitive is required and
//! what that leaves unverified, and `just validate-primitive-boundary` rejects any use without one.
//! A real primitive supports runner bookkeeping, external interoperability, or state a check
//! excludes from its claim. It never carries the protocol under test, chooses its branches, supplies
//! its wakeups, or establishes an ordering an assertion relies on.
//!
//! The atomics, the one-time initialization and the [`futures`] families are portable; the rest is
//! the `native` capability, like the selected families.

pub mod sync {
    //! Real synchronization primitives.

    /// The standard library's one-time initialization, for process-wide state a model never owns:
    /// a value detected or installed once per process, or a fixture cached for every test in it.
    pub use std::sync::{LazyLock, Once, OnceLock};

    /// Tokio's own lock and channels, for an external library whose interface takes them.
    #[cfg(feature = "native")]
    pub use tokio::sync::{Mutex, mpsc, watch};

    pub mod atomic {
        //! The standard library's atomics, whatever the execution mode.
        //!
        //! [`Ordering`] is the standard library's in every mode, so it is the same type as the
        //! selected one.

        pub use std::sync::atomic::{
            AtomicBool, AtomicI8, AtomicI16, AtomicI32, AtomicI64, AtomicIsize, AtomicPtr,
            AtomicU8, AtomicU16, AtomicU32, AtomicU64, AtomicUsize, Ordering,
        };
    }
}

#[cfg(feature = "native")]
pub mod runtime {
    //! Tokio's own runtime, for an owner whose runtime is its external contract rather than
    //! something a model runs.

    pub use tokio::runtime::{Builder, Runtime};
}

#[cfg(feature = "native")]
pub mod thread {
    //! The operating system's threads, for a thread no model runs.

    pub use std::thread::{Builder, Thread, park_timeout, sleep};
}

#[cfg(feature = "native")]
pub mod task {
    //! Tokio's own tasks, for work that runs on the runtime of an external library and waits on
    //! its real primitives.

    pub use tokio::task::{consume_budget, spawn};
}

#[cfg(feature = "native")]
pub mod time {
    //! Real time, whatever the execution mode.

    /// The operating system's monotonic clock, which no runtime pauses and no simulation advances,
    /// for a harness bound that decides only when a run fails, never how it proceeds.
    pub use std::time::Instant;

    /// Tokio's own timer, for a task of [`task`](super::task) that runs on the runtime of an
    /// external library.
    pub use tokio::time::sleep;
}

#[cfg(feature = "native")]
pub mod net {
    //! The operating system's blocking sockets, for a harness that reserves real ports for real
    //! processes. No simulation carries them.

    pub use std::net::TcpListener;
}

pub mod futures {
    //! The `futures` crate's own channels, `select!` and abort handles, for a program whose event
    //! loop no execution mode runs: the browser console. A native build selects these families
    //! from Tokio instead, so a native task reaches the boundary's `sync`, `task` and `select!`.
    //! Portable, like the atomics.

    pub use futures_channel::mpsc;
    pub use futures_util::{
        future::{AbortHandle, Abortable},
        select,
    };
}

/// The standard library's thread-local storage, for code no model runs that every thread reaches,
/// such as a process allocator's bookkeeping: a modeled thread-local would enter the model from
/// outside it. Each operating-system thread has its own value, whatever the mode.
#[cfg(feature = "native")]
pub use std::thread_local;

/// Tokio's own `select!`, for a task of [`task`] that waits on real primitives.
#[cfg(feature = "native")]
pub use tokio::select;
/// Tokio's own task-local storage. No model isolates it: under Shuttle every task shares the
/// storage a scope sets while it is polled.
#[cfg(feature = "native")]
pub use tokio::task_local;
