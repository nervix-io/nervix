//! Timers and the monotonic clock, selected for the build's execution mode: waiting for a duration
//! or until an instant, bounding a future by a deadline, recurring intervals, and the instant all of
//! them are measured in.
//!
//! Ordinary execution, Turmoil and Loom take Tokio's timers. [`Instant::now`] and every timer follow
//! the clock of the runtime that polls them: the operating system's monotonic clock, unless a test
//! paused that runtime's clock, and the simulated clock of the host that runs the caller in a
//! Turmoil build, so a deadline a simulated host arms expires in simulated time. Loom models no
//! timer: a Loom build takes Tokio's, outside every model, and its model code may not name them.
//!
//! Shuttle does not model elapsed time. A Shuttle build takes Shuttle's timers: a sleep and an
//! interval's tick are one scheduling point each and take no time, and a timeout never measures
//! its deadline. It expires only when a check calls `trigger_timeouts` for the task that armed it,
//! which only a Shuttle build has, so a check chooses whether a deadline wins instead of waiting
//! for it. [`Instant::now`] still reads the operating system's clock there.
//!
//! A duration is a value rather than a primitive, so it is the standard library's `Duration` in
//! every mode. `pause`, `advance` and `resume` exist only with the `test-util` capability, which
//! an ordinary test enables when it checks the elapsed-time behavior of a timer on a paused
//! runtime. The wall clock reads the system clock in ordinary execution and the configured epoch
//! plus elapsed time on the current host in Turmoil. Actual UTC and physical deadlines keep the
//! owners `scripts/check_clock_boundaries.py` declares. Native time-ordered UUIDs use that same
//! clock and the UUID library's sequence to order IDs issued at the same millisecond.

use std::time::SystemTime;

mod pausable_deadline;
#[cfg(feature = "turmoil")]
use meticulous::{OptionExt as _, ResultExt as _};
pub use pausable_deadline::{DeadlinePause, PausableDeadline};
use uuid::Uuid;

#[cfg(feature = "turmoil")]
std::thread_local! {
    // Turmoil runs every host of a run on one scheduler thread. Keep the library's ordered
    // sequence on that thread so issuing two IDs at the same virtual millisecond stays ordered.
    static SIMULATION_UUID_SEQUENCE: uuid::ContextV7 = const { uuid::ContextV7::new() };
}

/// Observe wall time on the selected backend. In Turmoil this requires a running simulated host.
#[cfg(feature = "turmoil")]
pub fn system_time() -> SystemTime {
    let elapsed = turmoil::since_epoch().assured("the wall clock is read on a simulated host");
    std::time::UNIX_EPOCH
        .checked_add(elapsed)
        .assured("the simulated wall clock is within the system time range")
}

/// Observe the operating system's wall clock.
#[cfg(not(feature = "turmoil"))]
#[inline]
pub fn system_time() -> SystemTime {
    SystemTime::now()
}

/// Issue a time-ordered UUID using the current host's selected wall clock.
#[cfg(feature = "turmoil")]
pub fn uuid_v7() -> Uuid {
    let elapsed = system_time()
        .duration_since(std::time::UNIX_EPOCH)
        .assured("the simulated epoch and its elapsed time are nonnegative");
    SIMULATION_UUID_SEQUENCE.with(|sequence| {
        let timestamp =
            uuid::Timestamp::from_unix(sequence, elapsed.as_secs(), elapsed.subsec_nanos());
        Uuid::new_v7(timestamp)
    })
}

/// Issue a time-ordered UUID using the operating system's wall clock.
#[cfg(not(feature = "turmoil"))]
#[inline]
pub fn uuid_v7() -> Uuid {
    Uuid::now_v7()
}

#[cfg(feature = "shuttle")]
pub use shuttle_tokio::time::{
    Instant, Interval, MissedTickBehavior, Sleep, Timeout, clear_triggers, error, interval,
    interval_at, sleep, sleep_until, timeout, timeout_at, trigger_timeouts,
};
#[cfg(all(feature = "shuttle", feature = "test-util"))]
pub use shuttle_tokio::time::{advance, pause, resume};
#[cfg(not(feature = "shuttle"))]
pub use tokio::time::{
    Instant, Interval, MissedTickBehavior, Sleep, Timeout, error, interval, interval_at, sleep,
    sleep_until, timeout, timeout_at,
};
#[cfg(all(not(feature = "shuttle"), feature = "test-util"))]
pub use tokio::time::{advance, pause, resume};
