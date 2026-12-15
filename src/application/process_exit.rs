//! How the server process ends.
//!
//! Layer: edges.
//!
//! - **Owns.** The exit bound, which gives the process the task grace period to exit once its node
//!   has stopped and names the step a process that outlives it is on; ending the process at once
//!   with a status its caller chose, after a log record whose wait is bounded, so neither a wait
//!   that never ends nor standard output that has stopped draining can keep it alive; and ending it
//!   at once after a record written straight to standard error, for a process whose dynamic loader
//!   may be held forever, where neither a thread nor a log record can be relied on.
//! - **Depends on.** The moment terminal teardown finished and the task grace period, from the
//!   shutdown coordinator, and `signal-hook`'s immediate exit.
//! - **Must not know.** Why the process ends, or what the waits it abandons wait for.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use std::{ffi::c_int, os::fd::AsFd, time::Duration};

use meticulous::OptionExt as _;
use nervix_primitives::thread;
#[cfg(not(feature = "shuttle"))]
use nervix_primitives::{sync::watch, time::Instant};
use signal_hook::low_level;
#[cfg(not(feature = "shuttle"))]
use tracing::warn;

#[cfg(not(feature = "shuttle"))]
pub(in crate::application) mod fatal;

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
#[cfg(not(feature = "shuttle"))]
const EXIT_BOUND_WATCHDOG_THREAD: &str = "nervix-exit";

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

    /// Ends the process at once with `status`, once `record` has been written straight to standard
    /// error.
    ///
    /// For a process whose dynamic loader may be held forever, as by a library load that never
    /// returns: starting a thread and a thread's first log record can each wait for the loader's
    /// lock, so this exit starts no watchdog and logs nothing. The record goes out through plain
    /// `write` calls, and standard error that refuses it leaves only the status to say why. With no
    /// watchdog, standard error that has stopped draining holds this exit up.
    fn exit_after_writing(&self, status: c_int, record: &str) -> ! {
        UnloggedRecord(record).write_to(std::io::stderr());
        self.exit(status)
    }
}

/// A record an exit writes straight to its output through plain `write` calls, with no log record,
/// lock or thread on the way.
struct UnloggedRecord<'a>(&'a str);

impl UnloggedRecord<'_> {
    /// Writes the whole record to `output`, or as much of it as `output` takes before it refuses
    /// the rest.
    fn write_to(&self, output: impl AsFd) {
        let output = output.as_fd();
        let mut unwritten = self.0.as_bytes();
        while !unwritten.is_empty() {
            match nix::unistd::write(output, unwritten) {
                // An output that takes nothing more would take nothing on another try either.
                Ok(0) => return,
                Ok(written) => {
                    unwritten = unwritten
                        .get(written..)
                        .assured("write(2) reports at most the bytes it was given");
                }
                Err(nix::errno::Errno::EINTR) => {}
                // An output that refuses the record leaves only the exit status to say why.
                Err(_) => return,
            }
        }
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

/// What the process still does once its node has stopped, in the order it does it.
#[cfg(not(feature = "shuttle"))]
#[derive(Clone, Copy, Debug, Eq, PartialEq, strum::Display)]
pub(in crate::application) enum ExitStep {
    /// The CPU jobs the protected blocking threads still run finish.
    #[strum(to_string = "finishing the jobs on the protected blocking threads")]
    ProtectedBlocking,
    /// The node's trace collector takes the spans still queued.
    #[strum(to_string = "flushing the trace export")]
    TraceExport,
    /// The native runtime stops, once the blocking calls its blocking threads run have returned.
    #[strum(to_string = "stopping the native runtime and its blocking threads")]
    NativeRuntime,
    /// The process has returned from `main`, and the C library runs the exit handlers of the
    /// libraries the process loaded.
    #[strum(to_string = "running the exit handlers of the libraries the process loaded")]
    ExitHandlers,
}

/// The bound on the process's exit once its node has stopped: the task grace period, counted from
/// the moment terminal teardown finished, or from the end of the node's run when its shutdown never
/// began. Every wait of the exit shares it.
///
/// A watchdog thread ends the process once the bound passes, with the status the node's run chose,
/// after logging the step the exit was on. A process that exits within the bound never hears from
/// it.
#[cfg(not(feature = "shuttle"))]
pub(in crate::application) struct ExitBound {
    started_at: Instant,
    grace_period: Duration,
    step: watch::Sender<ExitStep>,
}

#[cfg(not(feature = "shuttle"))]
impl ExitBound {
    /// Arms the bound of a process whose node's run ended with `run`, and whose terminal teardown,
    /// if its shutdown began, finished at `teardown_finished_at`. The exit starts on
    /// [`ExitStep::ProtectedBlocking`].
    pub(in crate::application) fn arm<P: ProcessExit, T, E>(
        process: P,
        teardown_finished_at: Option<Instant>,
        grace_period: Duration,
        run: &Result<T, E>,
    ) -> Self {
        let started_at = teardown_finished_at.unwrap_or_else(Instant::now);
        let status = Self::status_of(run);
        let (step, watched) = watch::channel(ExitStep::ProtectedBlocking);
        let bound = Self {
            started_at,
            grace_period,
            step,
        };
        let remaining = bound.remaining();
        let watchdog_process = process.clone();
        let watchdog = thread::spawn_detached(EXIT_BOUND_WATCHDOG_THREAD, move || {
            nervix_primitives::declare_timer!(
                deadline,
                "Watchdog thread that bounds the process's exit once its node has stopped",
                thread::sleep(remaining)
            );
            let overrun = ExitOverrun {
                step: *watched.borrow(),
                grace_period,
                status,
            };
            watchdog_process.exit_after_report(status, || overrun.report());
        });
        if let Err(error) = watchdog {
            // Nothing could bound the exit, so it ends now: the node has stopped, and every wait
            // left is one the bound would end.
            process.exit_after_report(status, || {
                warn!(
                    error = %error,
                    exit_status = status,
                    "the process could not bound its exit once its node stopped; exiting now"
                );
            });
        }
        bound
    }

    /// Moves the exit on to `step`, the one a bound that passes names.
    pub(in crate::application) fn enter(&self, step: ExitStep) {
        self.step.send_replace(step);
    }

    /// The time left before the bound passes, which is zero once it has.
    pub(in crate::application) fn remaining(&self) -> Duration {
        self.grace_period
            .checked_sub(self.started_at.elapsed())
            .unwrap_or(Duration::ZERO)
    }

    /// The status Rust's `main` reports for the result it returns, so a process the bound ends
    /// reports what it would have reported had it exited on its own.
    fn status_of<T, E>(run: &Result<T, E>) -> c_int {
        match run {
            Ok(_) => libc::EXIT_SUCCESS,
            Err(_) => libc::EXIT_FAILURE,
        }
    }
}

/// An exit bound that passed before the process exited: the step the exit was on, the bound, and
/// the status the process ends with.
#[cfg(not(feature = "shuttle"))]
#[derive(Clone, Copy, Debug)]
struct ExitOverrun {
    step: ExitStep,
    grace_period: Duration,
    status: c_int,
}

#[cfg(not(feature = "shuttle"))]
impl ExitOverrun {
    fn report(self) {
        warn!(
            step = %self.step,
            shutdown_task_grace_period = %humantime::format_duration(self.grace_period),
            exit_status = self.status,
            "the process did not exit within the task grace period after its node stopped; \
             exiting now"
        );
    }
}

/// The variable with which a real-process scenario gives this process an exit handler that never
/// returns.
#[cfg(all(feature = "testing", not(feature = "shuttle")))]
const EXIT_HANDLER_NEVER_RETURNS: &str = "NERVIX_TEST_EXIT_HANDLER_NEVER_RETURNS";

#[cfg(all(feature = "testing", not(feature = "shuttle")))]
impl ServerProcess {
    /// Registers an exit handler that never returns, when a real-process scenario asks for one.
    ///
    /// It stands in for a library the process loads whose own exit handler waits forever, as ONNX
    /// Runtime's did for a thread of the library that was stuck: the C library runs every exit
    /// handler once `main` has returned, so such a handler keeps a process alive after its node has
    /// stopped. A refused registration is logged, and the scenario that asked then finds no exit
    /// handler named in the record it expects.
    pub(in crate::application) fn register_exit_handler_that_never_returns_if_asked() {
        if std::env::var(EXIT_HANDLER_NEVER_RETURNS).as_deref() != Ok("1") {
            return;
        }
        // SAFETY: `atexit` only records the handler, a function that takes nothing, returns
        // nothing and unwinds nothing, for the C library to call once `main` has returned.
        let registered = unsafe { libc::atexit(Self::exit_handler_that_never_returns) };
        if registered != 0 {
            tracing::error!("the C library refused the scenario's exit handler that never returns");
        }
    }

    extern "C" fn exit_handler_that_never_returns() {
        loop {
            thread::park();
        }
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
    use std::io::Read as _;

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

    #[test]
    fn an_exit_after_writing_ends_the_process_with_its_status_and_starts_no_watchdog() {
        let (process, endings) = UnwindingProcess::with_endings();

        let exiting = ending_of(move || {
            process.exit_after_writing(STATUS, "");
        });
        let report = endings
            .recv_timeout(FORCED_EXIT_WAIT)
            .expect("the exit after writing reports its exit");
        // The exiting thread has stopped and dropped its process, so only a watchdog could still
        // hold one, and a watchdog would report a second exit once the report budget passed.
        let second_report = endings.recv_timeout(FORCED_EXIT_WAIT);

        assert_eq!(exiting, Exited(STATUS));
        assert_eq!(report, Exited(STATUS));
        assert!(
            second_report.is_err(),
            "an exit after writing must start no watchdog, since a held loader lock can keep a \
             new thread from starting: {second_report:?}"
        );
    }

    #[test]
    fn an_unlogged_record_reaches_its_output_whole() {
        let record = "the startup preflight refused this node: a probe did not answer\n";
        let (reader, writer) = nix::unistd::pipe2(nix::fcntl::OFlag::O_CLOEXEC)
            .expect("a test process can open a pipe");

        UnloggedRecord(record).write_to(&writer);
        drop(writer);
        let mut received = String::new();
        std::fs::File::from(reader)
            .read_to_string(&mut received)
            .expect("the pipe holds what was written to it");

        assert_eq!(received, record);
    }

    #[test]
    fn an_unlogged_record_stops_once_its_output_refuses_it() {
        let (reader, writer) = nix::unistd::pipe2(nix::fcntl::OFlag::O_CLOEXEC)
            .expect("a test process can open a pipe");
        drop(reader);

        // A pipe nobody reads refuses every write, as `EPIPE`, since a Rust process ignores
        // `SIGPIPE`; the write gives up rather than trying again.
        UnloggedRecord("a record nobody reads\n").write_to(&writer);
    }

    /// The bound the exit-bound tests give their process: long enough that a watchdog that waits
    /// it out is told apart from one that fires at once.
    #[cfg(not(feature = "shuttle"))]
    const EXIT_GRACE: Duration = Duration::from_millis(200);

    #[cfg(not(feature = "shuttle"))]
    #[test]
    fn the_exit_bound_ends_the_process_with_the_status_of_its_run_once_the_grace_period_passes() {
        let (process, endings) = UnwindingProcess::with_endings();
        let started = Instant::now();

        let bound = ExitBound::arm(process, None, EXIT_GRACE, &Err::<(), ()>(()));
        bound.enter(ExitStep::ExitHandlers);
        let ending = endings
            .recv_timeout(FORCED_EXIT_WAIT)
            .expect("the exit bound ends the process once its grace period passes");

        assert_eq!(ending, Exited(libc::EXIT_FAILURE));
        assert!(
            started.elapsed() >= EXIT_GRACE,
            "the exit bound must wait out its grace period before it ends the process"
        );
    }

    #[cfg(not(feature = "shuttle"))]
    #[test]
    fn the_exit_bound_counts_its_grace_period_from_the_end_of_terminal_teardown() {
        let (process, endings) = UnwindingProcess::with_endings();
        let teardown_finished_at = Instant::now()
            .checked_sub(EXIT_GRACE)
            .expect("the monotonic clock has run for longer than the grace period");

        let bound = ExitBound::arm(
            process,
            Some(teardown_finished_at),
            EXIT_GRACE,
            &Ok::<(), ()>(()),
        );

        assert_eq!(bound.remaining(), Duration::ZERO);
        let ending = endings
            .recv_timeout(FORCED_EXIT_WAIT)
            .expect("a bound that has already passed ends the process at once");
        assert_eq!(ending, Exited(libc::EXIT_SUCCESS));
    }

    #[cfg(not(feature = "shuttle"))]
    #[test]
    fn an_exit_overrun_names_its_step_its_bound_and_the_status_the_process_ends_with() {
        let overrun = ExitOverrun {
            step: ExitStep::NativeRuntime,
            grace_period: Duration::from_secs(3),
            status: libc::EXIT_FAILURE,
        };

        let logs = crate::captured_logs::CapturedLogs::of(|| overrun.report());

        assert!(
            logs.contains(
                "the process did not exit within the task grace period after its node stopped; \
                 exiting now step=stopping the native runtime and its blocking threads \
                 shutdown_task_grace_period=3s exit_status=1"
            ),
            "{logs}"
        );
    }
}
