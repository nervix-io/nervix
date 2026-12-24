//! What the server process does when it is asked to terminate or to reload its files.
//!
//! Layer: edges.
//!
//! - **Owns.** SIGINT, SIGTERM and SIGHUP for the whole life of the process: registering them,
//!   turning the first termination signal into a graceful stop request and every later one into an
//!   immediate forced exit whose status names the signal that forced it, and turning each SIGHUP
//!   into a request to reload the node's files, unless the node's stop was requested.
//! - **Depends on.** `signal-hook` for registration and delivery, the shutdown coordinator's stop
//!   request and phase, the node's reload requests, and the bounded record and immediate exit of a
//!   forced exit.
//! - **Must not know.** Which services observe a shutdown phase, how long a phase may take, what
//!   work a forced exit abandons, or what a reload reads.
//!
//! Signal delivery runs on a dedicated operating-system thread rather than a Tokio task. A forced
//! exit is for a process whose graceful shutdown has stopped making progress, and such a process
//! may have no runtime worker free to poll a task; a thread blocked reading the signal pipe still
//! wakes. A reload request never waits: the node's reload owner serves it, so a reload that reads
//! slowly never holds up the next termination signal.
//!
//! Nothing unregisters the signals. Removing the handler would not restore the default action: the
//! signal registry keeps its own handler installed, so a later signal would simply be ignored.
//! Supervision therefore lasts until the process exits, and the first signal does not end it.
//! Registering SIGHUP takes away its default action, which ends a process at once.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use std::ffi::c_int;

use error_stack::{Report, ResultExt as _};
use meticulous::OptionExt as _;
use nervix_primitives::thread;
use signal_hook::{
    consts::{SIGHUP, SIGINT, SIGTERM},
    iterator::Signals,
};
use tracing::{info, warn};

use super::{
    error::AppError,
    node_file_reload::FileReloadRequests,
    process_exit::{ProcessExit, ServerProcess},
    shutdown::{ShutdownCoordinator, ShutdownPhase, ShutdownRequestOutcome},
};

/// A shell reports a process that a signal terminated as exiting with this base plus the signal
/// number, and a forced exit reports itself the same way.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "a POSIX shell reports a process a signal ended as 128 plus the signal number"
    )
)]
const SIGNALLED_EXIT_STATUS_BASE: c_int = 128;
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the shutdown chapter's exit status for a repeated SIGINT is the shell's 130"
    )
)]
const INTERRUPT_EXIT_STATUS: c_int = SIGNALLED_EXIT_STATUS_BASE + SIGINT;
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the shutdown chapter's exit status for a repeated SIGTERM is the shell's 143"
    )
)]
const TERMINATE_EXIT_STATUS: c_int = SIGNALLED_EXIT_STATUS_BASE + SIGTERM;

const SIGNAL_SUPERVISOR_THREAD: &str = "nervix-process-signals";

/// A signal that asks the process to terminate.
#[derive(Clone, Copy, Debug, Eq, PartialEq, strum::Display, strum::FromRepr)]
#[repr(i32)]
enum TerminationSignal {
    #[strum(serialize = "SIGINT")]
    Interrupt = SIGINT,
    #[strum(serialize = "SIGTERM")]
    Terminate = SIGTERM,
}

impl TerminationSignal {
    const ALL: [Self; 2] = [Self::Interrupt, Self::Terminate];

    const fn number(self) -> c_int {
        match self {
            Self::Interrupt => SIGINT,
            Self::Terminate => SIGTERM,
        }
    }

    /// The status a shell reports for a process this signal terminated.
    const fn forced_exit_status(self) -> c_int {
        match self {
            Self::Interrupt => INTERRUPT_EXIT_STATUS,
            Self::Terminate => TERMINATE_EXIT_STATUS,
        }
    }
}

/// A signal the process registers, by what it asks of the process.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ProcessSignal {
    Termination(TerminationSignal),
    /// SIGHUP: reload the node's files.
    FileReload,
}

impl ProcessSignal {
    const NUMBERS: [c_int; 3] = {
        let [interrupt, terminate] = TerminationSignal::ALL;
        [interrupt.number(), terminate.number(), SIGHUP]
    };

    fn of(number: c_int) -> Option<Self> {
        if number == SIGHUP {
            return Some(Self::FileReload);
        }
        TerminationSignal::from_repr(number).map(Self::Termination)
    }
}

/// SIGINT, SIGTERM and SIGHUP, registered for the rest of the process and waiting to be
/// supervised.
///
/// Registration and supervision are separate steps because the process registers before the
/// coordinator a signal stops exists. A signal that arrives in between is held rather than lost,
/// and it is delivered as soon as supervision starts.
pub struct ProcessSignals {
    signals: Signals,
}

impl ProcessSignals {
    /// Registers the three signals. From here on none can end the process by its default action.
    pub fn register() -> Result<Self, Report<AppError>> {
        let signals = Signals::new(ProcessSignal::NUMBERS)
            .change_context(AppError::RegisterProcessSignals)?;
        Ok(Self { signals })
    }

    /// Delivers every registered signal on a dedicated thread until the process exits: a
    /// termination signal to `shutdown`, and SIGHUP to the node's `reloads`.
    pub(in crate::application) fn supervise(
        self,
        shutdown: ShutdownCoordinator,
        reloads: FileReloadRequests,
    ) -> Result<(), Report<AppError>> {
        let signals = SignalSupervision::new(shutdown, reloads, ServerProcess);
        // The signal supervisor must outlive every other part of the process, because a stopped
        // supervisor would leave every signal ignored.
        thread::spawn_detached(SIGNAL_SUPERVISOR_THREAD, move || self.deliver_to(signals))
            .change_context(AppError::SuperviseProcessSignals)?;
        Ok(())
    }

    fn deliver_to<P: ProcessExit>(mut self, mut supervision: SignalSupervision<P>) {
        for number in self.signals.forever() {
            let signal = ProcessSignal::of(number)
                .assured("signal-hook delivers only the signals this registration named");
            match signal {
                ProcessSignal::Termination(signal) => supervision.deliver(signal),
                ProcessSignal::FileReload => supervision.request_reload(),
            }
        }
        None::<()>.assured(
            "the delivery iterator ends only when its handle is closed, and nothing takes that \
             handle",
        );
    }
}

/// The termination signals one process has received so far, the coordinator they stop, and the
/// node's reload requests.
struct SignalSupervision<P> {
    shutdown: ShutdownCoordinator,
    reloads: FileReloadRequests,
    first_signal: Option<TerminationSignal>,
    process: P,
}

/// What one SIGHUP did.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ReloadDisposition {
    /// The node was asked to reload its files.
    Requested,
    /// The node's stop was requested, so it reloads nothing.
    Stopping,
}

impl<P: ProcessExit> SignalSupervision<P> {
    fn new(shutdown: ShutdownCoordinator, reloads: FileReloadRequests, process: P) -> Self {
        Self {
            shutdown,
            reloads,
            first_signal: None,
            process,
        }
    }

    /// Asks the node to reload its files, unless its stop was requested. Never waits.
    fn request_reload(&self) {
        match self.reload() {
            ReloadDisposition::Requested => {
                info!(signal = %"SIGHUP", "file reload signal received; reloading the node's files");
            }
            ReloadDisposition::Stopping => {
                info!(
                    signal = %"SIGHUP",
                    "file reload signal received while the node is stopping; reloading nothing"
                );
            }
        }
    }

    fn reload(&self) -> ReloadDisposition {
        if self.shutdown.request().is_some() {
            return ReloadDisposition::Stopping;
        }
        self.reloads.request();
        ReloadDisposition::Requested
    }

    /// Carries out what one received signal asks for. A signal that forces an exit does not
    /// return.
    fn deliver(&mut self, signal: TerminationSignal) {
        let disposition = self.receive(signal);
        self.carry_out(disposition);
    }

    /// Decides what one received signal asks for: the first starts graceful shutdown, and every
    /// later one forces the process to exit.
    fn receive(&mut self, signal: TerminationSignal) -> SignalDisposition {
        let Some(first) = self.first_signal else {
            self.first_signal = Some(signal);
            let request = self.shutdown.request_stop();
            return SignalDisposition::GracefulShutdown { signal, request };
        };
        SignalDisposition::ForcedExit(ForcedExit {
            first,
            repeated: signal,
            phase: self.shutdown.phase(),
        })
    }

    /// Carries a disposition out. A forced exit does not return.
    fn carry_out(&self, disposition: SignalDisposition) {
        match disposition {
            SignalDisposition::GracefulShutdown {
                signal,
                request: ShutdownRequestOutcome::Accepted(_),
            } => {
                info!(
                    %signal,
                    "termination signal received; requesting graceful shutdown"
                );
            }
            SignalDisposition::GracefulShutdown {
                signal,
                request: ShutdownRequestOutcome::AlreadyRequested(_),
            } => {
                info!(
                    %signal,
                    "termination signal received while graceful shutdown is already in progress"
                );
            }
            SignalDisposition::ForcedExit(forced_exit) => forced_exit.exit(&self.process),
        }
    }
}

/// What receiving one termination signal asks of the process.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum SignalDisposition {
    /// The first termination signal, and what the coordinator did with its stop request.
    GracefulShutdown {
        signal: TerminationSignal,
        request: ShutdownRequestOutcome,
    },
    /// A later termination signal, which abandons graceful shutdown.
    ForcedExit(ForcedExit),
}

/// A forced end of the process by a termination signal after the one that started graceful
/// shutdown, and the graceful shutdown it abandons.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct ForcedExit {
    /// The signal that started graceful shutdown.
    first: TerminationSignal,
    /// The signal that forces the exit.
    repeated: TerminationSignal,
    /// The phase graceful shutdown had reached when it was abandoned.
    phase: ShutdownPhase,
}

impl ForcedExit {
    fn status(self) -> c_int {
        self.repeated.forced_exit_status()
    }

    /// Ends the process at once. No destructor, exit handler, or remaining shutdown phase runs, so
    /// work still in progress is abandoned exactly as a crash would abandon it. The exit is logged
    /// first, within the bound of a forced exit's record.
    fn exit<P: ProcessExit>(self, process: &P) -> ! {
        let status = self.status();
        process.exit_after_report(status, || self.report(status))
    }

    fn report(self, status: c_int) {
        warn!(
            signal = %self.repeated,
            first_signal = %self.first,
            phase = ?self.phase,
            exit_status = status,
            "repeated termination signal received; abandoning graceful shutdown"
        );
    }
}

#[cfg(test)]
mod tests {
    use signal_hook::consts::SIGHUP;

    use super::*;
    use crate::application::process_exit::unwinding::{Exited, UnwindingProcess, ending_of};

    #[test]
    fn the_first_signal_requests_graceful_shutdown() {
        let shutdown = ShutdownCoordinator::default();
        let mut supervision = SignalSupervision::new(
            shutdown.clone(),
            FileReloadRequests::default(),
            ServerProcess,
        );

        let disposition = supervision.receive(TerminationSignal::Terminate);

        let request = shutdown
            .request()
            .expect("the first signal must have requested shutdown");
        assert_eq!(
            disposition,
            SignalDisposition::GracefulShutdown {
                signal: TerminationSignal::Terminate,
                request: ShutdownRequestOutcome::Accepted(request),
            }
        );
        assert_eq!(shutdown.phase(), ShutdownPhase::StopRequested);
    }

    #[test]
    fn every_signal_after_the_first_forces_an_exit_named_by_that_signal() {
        let shutdown = ShutdownCoordinator::default();
        let mut supervision =
            SignalSupervision::new(shutdown, FileReloadRequests::default(), ServerProcess);
        let first = supervision.receive(TerminationSignal::Interrupt);
        assert!(
            matches!(first, SignalDisposition::GracefulShutdown { .. }),
            "the first signal must not force an exit, got {first:?}"
        );

        let second = supervision.receive(TerminationSignal::Terminate);
        let third = supervision.receive(TerminationSignal::Interrupt);

        let expected_second = ForcedExit {
            first: TerminationSignal::Interrupt,
            repeated: TerminationSignal::Terminate,
            phase: ShutdownPhase::StopRequested,
        };
        let expected_third = ForcedExit {
            first: TerminationSignal::Interrupt,
            repeated: TerminationSignal::Interrupt,
            phase: ShutdownPhase::StopRequested,
        };
        assert_eq!(second, SignalDisposition::ForcedExit(expected_second));
        assert_eq!(third, SignalDisposition::ForcedExit(expected_third));
        assert_eq!(expected_second.status(), 143);
        assert_eq!(expected_third.status(), 130);
    }

    #[test]
    fn a_first_signal_joins_a_shutdown_already_in_progress() {
        let shutdown = ShutdownCoordinator::default();
        shutdown.request_stop();
        let request = shutdown
            .request()
            .expect("the stop request above must be recorded");
        let mut supervision =
            SignalSupervision::new(shutdown, FileReloadRequests::default(), ServerProcess);

        let disposition = supervision.receive(TerminationSignal::Interrupt);

        assert_eq!(
            disposition,
            SignalDisposition::GracefulShutdown {
                signal: TerminationSignal::Interrupt,
                request: ShutdownRequestOutcome::AlreadyRequested(request),
            }
        );
    }

    #[test]
    fn a_forced_exit_status_is_what_a_shell_reports_for_its_signal() {
        assert_eq!(TerminationSignal::Interrupt.forced_exit_status(), 130);
        assert_eq!(TerminationSignal::Terminate.forced_exit_status(), 143);
    }

    #[test]
    fn every_registered_signal_asks_for_termination_or_a_file_reload() {
        for signal in TerminationSignal::ALL {
            assert_eq!(TerminationSignal::from_repr(signal.number()), Some(signal));
            assert_eq!(
                ProcessSignal::of(signal.number()),
                Some(ProcessSignal::Termination(signal))
            );
        }
        assert_eq!(TerminationSignal::from_repr(SIGHUP), None);
        assert_eq!(ProcessSignal::of(SIGHUP), Some(ProcessSignal::FileReload));
        for number in ProcessSignal::NUMBERS {
            assert!(ProcessSignal::of(number).is_some());
        }
    }

    #[nervix_primitives::test]
    async fn sighup_requests_a_reload_and_a_stopping_node_reloads_nothing() {
        let shutdown = ShutdownCoordinator::default();
        let reloads = FileReloadRequests::default();
        let mut served = reloads.unserved();
        let mut supervision =
            SignalSupervision::new(shutdown.clone(), reloads.clone(), ServerProcess);

        assert_eq!(supervision.reload(), ReloadDisposition::Requested);
        assert_eq!(supervision.reload(), ReloadDisposition::Requested);
        assert!(
            served.has_changed().expect("the requests are held open"),
            "SIGHUP asks for a reload"
        );
        served.mark_unchanged();

        supervision.receive(TerminationSignal::Terminate);
        assert_eq!(supervision.reload(), ReloadDisposition::Stopping);
        assert!(
            !served.has_changed().expect("the requests are held open"),
            "a stopping node is asked for no reload"
        );
        assert_eq!(shutdown.phase(), ShutdownPhase::StopRequested);
    }

    #[test]
    fn a_repeated_signal_ends_the_process_with_the_status_of_the_repeated_signal() {
        let (process, _endings) = UnwindingProcess::with_endings();
        let shutdown = ShutdownCoordinator::default();
        let mut supervision =
            SignalSupervision::new(shutdown.clone(), FileReloadRequests::default(), process);

        let ending = ending_of(move || {
            supervision.deliver(TerminationSignal::Terminate);
            supervision.deliver(TerminationSignal::Interrupt);
        });

        assert_eq!(ending, Exited(INTERRUPT_EXIT_STATUS));
        assert_eq!(shutdown.phase(), ShutdownPhase::StopRequested);
    }
}
