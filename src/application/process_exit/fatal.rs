//! Physical process supervision from the first fatal failure until exit.
//!
//! Layer: edges.
//! - **Owns.** Waking from a fatal stop on a native thread, the forced exit and its diagnostic.
//! - **Depends on.** Typed reports from the shutdown owner and the immediate process exit.
//! - **Must not know.** How the server saves work or waits for any shutdown phase.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the native fatal shutdown watchdog")
)]

use std::time::Duration;

use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_primitives::{sync::blocking::mpsc, thread, unmodeled::sync::OnceLock};

use super::{ProcessExit, ServerProcess, UnloggedRecord};
use crate::application::{
    AppError,
    shutdown::{FatalCause, FatalReport, ShutdownCoordinator},
};

/// Scheduling allowance to let the diagnostic thread write one record before forced exit.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the fatal exit diagnostic gets one bounded scheduling turn"
    )
)]
const RECORD_BUDGET: Duration = Duration::from_millis(25);
static PROCESS_SHUTDOWN: OnceLock<ShutdownCoordinator> = OnceLock::new();

/// Starts both native threads before the runtime or a library loader can stall. The watchdog never
/// enters a runtime, acquires a tracing lock, writes output or creates a thread on the exit path.
pub(in crate::application) fn supervise(
    shutdown: &ShutdownCoordinator,
) -> Result<(), Report<AppError>> {
    let reports = shutdown.fatal_process_reports();
    let (diagnostic, records) = mpsc::channel();
    let (written, completion) = mpsc::channel();
    thread::spawn_detached("nervix-fatal-report", move || {
        if let Ok(forced) = records.recv() {
            write_diagnostic(forced);
            // The watchdog may have expired while this thread was writing the record.
            match written.send(()) {
                Ok(()) | Err(mpsc::SendError(())) => {}
            }
        }
    })
    .change_context(AppError::SuperviseFatalShutdown)?;

    thread::spawn_detached("nervix-fatal-watchdog", move || {
        if let Ok(first) = reports.recv() {
            let forced = await_forced_exit(first, &reports);
            if matches!(
                forced,
                ForcedExit::Immediate(FatalCause::NodePropertyDetection)
            ) {
                // The preflight already writes its exact list of unfinished probes directly to
                // stderr. Bound that write without racing it with a second diagnostic.
                nervix_primitives::declare_timer!(
                    deadline,
                    "bounds the preflight's direct fatal report",
                    thread::sleep(RECORD_BUDGET)
                );
            } else if diagnostic.send(forced).is_ok() {
                let budget = nervix_primitives::declare_timer!(
                    deadline,
                    "bounds the fatal watchdog's wait for the diagnostic thread",
                    completion.recv_timeout(RECORD_BUDGET)
                );
                match budget {
                    Ok(())
                    | Err(mpsc::RecvTimeoutError::Timeout | mpsc::RecvTimeoutError::Disconnected) =>
                        {}
                }
            }
            ServerProcess.exit(libc::EXIT_FAILURE);
        }
    })
    .change_context(AppError::SuperviseFatalShutdown)?;
    PROCESS_SHUTDOWN
        .set(shutdown.clone())
        .assured("the process has exactly one shutdown owner");
    nervix_crypto::random::install_failure_handler(stop_after_entropy_failure)
        .assured("the process installs the entropy failure handler once");
    Ok(())
}

/// Keeps the thread that met a failure the process exits for from going on, once this process's
/// watchdog will exit it: the caller may not turn the failure into a retry, a warning or an
/// acknowledgement before the exit. A node without a process watchdog, such as one a test runs in
/// its own process, records the failure and returns its error instead.
pub(in crate::application) fn hold_until_exit() {
    if PROCESS_SHUTDOWN.get().is_none() {
        return;
    }
    loop {
        // The native watchdog exits even when the reporting thread cannot write to stderr.
        thread::park();
    }
}

fn stop_after_entropy_failure() -> ! {
    let Some(shutdown) = PROCESS_SHUTDOWN.get() else {
        ServerProcess.exit(libc::EXIT_FAILURE);
    };
    shutdown.require_immediate_fatal_exit(FatalCause::SecureRandomness);
    loop {
        // The native watchdog exits even when the reporting thread cannot write to stderr.
        thread::park();
    }
}

#[cfg(feature = "testing")]
pub(in crate::application) fn inject_startup_failure_if_asked() {
    if std::env::var_os("NERVIX_TEST_NATIVE_FATAL_AT_START").is_some() {
        stop_after_entropy_failure();
    }
}

#[cfg(feature = "testing")]
pub(in crate::application) fn inject_generator_failure() -> ! {
    stop_after_entropy_failure();
}

enum ForcedExit {
    Immediate(FatalCause),
    Deadline(FatalReport),
}

fn await_forced_exit(first: FatalReport, reports: &mpsc::Receiver<FatalReport>) -> ForcedExit {
    if let Some(cause) = first.immediate {
        return ForcedExit::Immediate(cause);
    }

    let next = nervix_primitives::declare_timer!(
        deadline,
        "the process's whole fatal shutdown deadline",
        reports.recv_timeout(first.deadline.remaining())
    );
    match next {
        Ok(report) => ForcedExit::Immediate(
            report
                .immediate
                .assured("the second report can only escalate the first"),
        ),
        Err(mpsc::RecvTimeoutError::Timeout) => ForcedExit::Deadline(first),
        Err(mpsc::RecvTimeoutError::Disconnected) => {
            // Application owners may already be gone while a library's exit handler is stuck.
            nervix_primitives::declare_timer!(
                deadline,
                "the process's fatal shutdown deadline outlives the application",
                thread::sleep(first.deadline.remaining())
            );
            ForcedExit::Deadline(first)
        }
    }
}

fn write_diagnostic(forced: ForcedExit) {
    let message = match forced {
        ForcedExit::Deadline(report) => format!(
            "fatal shutdown deadline expired; forcing process exit: cause={} timeout={} status=1\n",
            report.primary,
            humantime::format_duration(report.deadline.timeout()),
        ),
        ForcedExit::Immediate(cause) => {
            format!("fatal failure requires immediate process exit: cause={cause} status=1\n")
        }
    };
    UnloggedRecord(&message).write_to(std::io::stderr());
}
