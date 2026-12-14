//! How the server process ends.
//!
//! Layer: edges.
//!
//! - **Owns.** Ending the process at once with a status its caller chose, after a log record whose
//!   wait is bounded, so standard output that has stopped draining cannot keep the process alive.
//! - **Depends on.** `signal-hook`'s immediate exit.
//! - **Must not know.** Why the process ends, or what work ending it abandons.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use std::{ffi::c_int, time::Duration};

use nervix_primitives::thread;
use signal_hook::low_level;

/// How long a forced exit waits for its log record before exiting without it. Writing the record
/// normally takes microseconds; the bound matters only when standard output has stopped draining.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the shutdown chapter bounds a forced exit's wait for its log record at one \
                  second"
    )
)]
pub(in crate::application) const FORCED_EXIT_REPORT_BUDGET: Duration = Duration::from_secs(1);

const FORCED_EXIT_WATCHDOG_THREAD: &str = "nervix-forced-exit";

/// How a forced exit ends the process it runs in.
///
/// A forced exit reaches the process only through this boundary, and the server names
/// [`ServerProcess`] once, where it decides how its process ends. A test ends a process that
/// records how it ended instead, so the forced exit it checks is the one the server runs.
pub(in crate::application) trait ProcessExit:
    Clone + Send + Sync + 'static
{
    /// Ends the process at once with `status`. No destructor, exit handler, or other thread runs
    /// afterwards.
    fn exit(&self, status: c_int) -> !;

    /// Ends the process at once with `status`, once `report` has logged why.
    ///
    /// The record is written within a bound: a watchdog thread exits with the same status once the
    /// report budget passes, so standard output that has stopped draining cannot keep the process
    /// alive.
    fn exit_after_report(&self, status: c_int, report: impl FnOnce()) -> ! {
        let watchdog_process = self.clone();
        let watchdog = thread::spawn_detached(FORCED_EXIT_WATCHDOG_THREAD, move || {
            nervix_primitives::declare_timer!(
                deadline,
                "Watchdog thread that bounds a forced exit's log record",
                thread::sleep(FORCED_EXIT_REPORT_BUDGET)
            );
            watchdog_process.exit(status);
        });
        let Ok(()) = watchdog else {
            // Nothing could bound the log record, and the exit itself must stay bounded.
            self.exit(status)
        };
        report();
        self.exit(status)
    }
}

/// The operating-system process the server runs as.
#[derive(Clone, Copy)]
pub(in crate::application) struct ServerProcess;

impl ProcessExit for ServerProcess {
    fn exit(&self, status: c_int) -> ! {
        low_level::exit(status)
    }
}

/// A process whose exits stop only the calling thread, for tests of what ends a process.
#[cfg(test)]
pub(in crate::application) mod unwinding {
    use std::ffi::c_int;

    use nervix_primitives::sync::blocking::mpsc;
    use nervix_recovery::NoReceiver as _;

    use super::ProcessExit;

    /// How one thread that went through a forced exit stopped: it ended the process with this
    /// status.
    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub(in crate::application) struct Exited(pub(in crate::application) c_int);

    /// A process whose exits stop only the calling thread: each reports how the thread stopped,
    /// then unwinds it, so a forced exit runs to its end without ending the test binary.
    #[derive(Clone)]
    pub(in crate::application) struct UnwindingProcess {
        endings: mpsc::Sender<Exited>,
    }

    impl UnwindingProcess {
        pub(in crate::application) fn with_endings() -> (Self, mpsc::Receiver<Exited>) {
            let (endings, reported) = mpsc::channel();
            (Self { endings }, reported)
        }
    }

    impl ProcessExit for UnwindingProcess {
        fn exit(&self, status: c_int) -> ! {
            let ending = Exited(status);
            // A watchdog can fire after the test that started its forced exit has returned.
            self.endings
                .send(ending)
                .means_peer_left("the test that already observed the endings it asserts on");
            std::panic::resume_unwind(Box::new(ending))
        }
    }

    /// Runs `forced_exit` on a thread of its own, which the forced exit stops, and returns how that
    /// thread stopped.
    pub(in crate::application) fn ending_of(forced_exit: impl FnOnce() + Send + 'static) -> Exited {
        let joined = nervix_primitives::thread::spawn(forced_exit).join();
        let Err(unwound) = joined else {
            panic!("a forced exit must not return to its thread");
        };
        *unwound
            .downcast::<Exited>()
            .expect("an unwinding process stops a thread with how it stopped")
    }
}

#[cfg(test)]
mod tests {
    use nervix_primitives::time::Instant;

    use super::{
        unwinding::{Exited, UnwindingProcess, ending_of},
        *,
    };

    /// How long a test waits for a forced exit to report how its thread stopped. Only a stalled
    /// test waits it out, because every wait ends as soon as the report arrives.
    const FORCED_EXIT_WAIT: Duration = Duration::from_secs(60);

    /// The status the forced exit under test ends its process with.
    const STATUS: c_int = 130;

    #[test]
    fn the_forced_exit_watchdog_exits_with_the_same_status_once_the_report_budget_passes() {
        let (process, endings) = UnwindingProcess::with_endings();
        let started = Instant::now();

        let exiting = ending_of(move || {
            process.exit_after_report(STATUS, || {});
        });
        let first_report = endings
            .recv_timeout(FORCED_EXIT_WAIT)
            .expect("the forced exit and its watchdog both report their exit");
        let second_report = endings
            .recv_timeout(FORCED_EXIT_WAIT)
            .expect("the forced exit and its watchdog both report their exit");

        assert_eq!(exiting, Exited(STATUS));
        assert_eq!(first_report, Exited(STATUS));
        assert_eq!(second_report, Exited(STATUS));
        assert!(
            started.elapsed() >= FORCED_EXIT_REPORT_BUDGET,
            "the watchdog must wait out the report budget before it exits"
        );
    }
}
