//! Native panic injection for the real-process panic scenarios.
//!
//! Layer: edges.
//! - **Owns.** The fixture's process-local controls that make one representative owner of the node
//!   panic: a detached task, a CPU job behind the data-path semaphore, a job on the shared blocking
//!   threads, the process's main thread and a phase of an ordinary shutdown.
//! - **Depends on.** The testing process's environment, its private trigger directory and the
//!   node's executor.
//! - **Must not know.** How the process reports a panic or ends.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "controls real test processes")
)]

use std::{future::pending, path::PathBuf, time::Duration};

use meticulous::ResultExt as _;
use nervix_execution::{CpuSemaphore, Executor, MemoryClass};
use nervix_primitives::{sync::CancellationToken, task::JoinHandle};

/// The variable naming the directory in which the fixture writes one file per owner to panic.
const TRIGGERS: &str = "NERVIX_TEST_PANIC_TRIGGERS";
/// The variable naming the ordinary shutdown phase that panics when it starts.
const PHASE: &str = "NERVIX_TEST_PANIC_IN_PHASE";

#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the process fixture checks its private triggers regularly"
    )
)]
const TRIGGER_POLL: Duration = Duration::from_millis(10);

/// Waits until the fixture writes `trigger` into the private directory, and consumes it. Never
/// ends in a process the fixture did not arm.
async fn requested(trigger: &str) {
    let Some(directory) = std::env::var_os(TRIGGERS) else {
        return pending().await;
    };
    let trigger = PathBuf::from(directory).join(trigger);
    while !trigger.is_file() {
        nervix_primitives::declare_timer!(
            cadence,
            "test process waits for its private native panic trigger",
            nervix_primitives::time::sleep(TRIGGER_POLL)
        )
        .await;
    }
    std::fs::remove_file(trigger).assured("the test's panic trigger is used once");
}

/// Spawns the task that makes the owner the fixture names panic, when the fixture armed its
/// triggers. The task ends with `shutdown`.
pub(in crate::application) fn spawn(
    shutdown: &CancellationToken,
    executor: &Executor,
) -> Option<JoinHandle<()>> {
    std::env::var_os(TRIGGERS)?;
    let shutdown = shutdown.clone();
    let executor = executor.clone();
    Some(nervix_primitives::task::spawn(async move {
        nervix_primitives::select! {
            biased;
            () = shutdown.cancelled() => {},
            () = panic_running_owners(executor) => {},
        }
    }))
}

/// Makes the owner the fixture names panic: a detached task the node spawns and never joins, a
/// CPU job behind the data-path semaphore, or a job on the executor's shared blocking threads. The
/// jobs' panic messages carry text formatted at run time, which the process's report withholds.
async fn panic_running_owners(executor: Executor) {
    nervix_primitives::select! {
        () = requested("detached-task") => {
            block_log_sink_if_asked();
            drop(nervix_primitives::task::spawn(async {
                panic!("injected native panic in a detached task");
            }));
        },
        () = requested("executor-job") => {
            block_log_sink_if_asked();
            let reservation = executor.charge_nothing(MemoryClass::Management);
            let ran = executor
                .run_behind::<()>(CpuSemaphore::DataPath, reservation, |_, _| {
                    let owner = "a CPU job behind the data-path semaphore";
                    panic!("injected native panic in {owner}");
                })
                .await;
            report_survival("CPU job", ran);
        },
        () = requested("blocking-job") => {
            block_log_sink_if_asked();
            let reservation = executor.charge_nothing(MemoryClass::Management);
            let ran = executor
                .run_blocking::<()>(reservation, |_, _| {
                    let owner = "a job on the shared blocking threads";
                    panic!("injected native panic in {owner}");
                })
                .await;
            report_survival("blocking job", ran);
        },
    }
}

/// Turns the process's standard output and error into a full pipe before the panic, when the
/// fixture asks, so the panic's record cannot be written.
fn block_log_sink_if_asked() {
    if std::env::var_os("NERVIX_TEST_PANIC_BLOCK_LOG").is_some() {
        crate::application::fatal_shutdown_testing::block_log_sink();
    }
}

/// Records that a job's panic came back to its caller as an outcome, which only a process that
/// survived the panic can do.
fn report_survival(
    job: &'static str,
    ran: Result<(), error_stack::Report<nervix_execution::ExecutionError>>,
) {
    match ran {
        Ok(()) => tracing::warn!(job, "the injected job returned"),
        Err(report) => tracing::warn!(
            job,
            error = %format_args!("{report:#}"),
            "the injected job's panic returned to its caller as a job failure"
        ),
    }
}

/// Panics on the thread that polls it once the fixture asks for a main-thread panic: the process
/// entry point polls it on the main thread, beside the node it runs.
pub(in crate::application) async fn panic_main_thread_when_asked() -> std::convert::Infallible {
    requested("main-thread").await;
    panic!("injected native panic on the main thread");
}

/// Panics when the leader applies the creation of the domain the fixture names, whether it begins
/// the command or resumes it after an earlier leader ended, so every leader that applies it ends.
pub(in crate::application) fn panic_creating_domain_if_asked(domain: &str) {
    if std::env::var("NERVIX_TEST_PANIC_CREATING_DOMAIN").as_deref() == Ok(domain) {
        panic!("injected native panic in a command every leader resumes");
    }
}

/// Panics when an ordinary shutdown reaches `phase` and the fixture asked for that phase.
pub(in crate::application) fn panic_in_phase_if_asked(phase: &str) {
    if std::env::var(PHASE).as_deref() == Ok(phase) {
        tracing::info!(phase, "native panic test is panicking in the phase");
        panic!("injected native panic in a shutdown phase");
    }
}
