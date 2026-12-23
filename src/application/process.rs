//! Process and caller-owned runtime entry points at the server edge.
//!
//! Layer: edges.
//! - **Owns.** Command-line startup, native runtime construction and application supervision, and
//!   in a testing build the controls that make one of the process's owners panic.
//! - **Depends on.** Parsed arguments, resolved runtime settings, tracing and termination signals.
//! - **Must not know.** Graph planning, branch routing, connector internals or stored shapes.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns process startup at the server edge")
)]

#[cfg(all(
    feature = "testing",
    not(any(feature = "shuttle", feature = "turmoil"))
))]
pub(super) mod native_panic_testing;

#[cfg(not(feature = "shuttle"))]
use clap::Parser as _;
use error_stack::Report;
#[cfg(not(feature = "shuttle"))]
use error_stack::ResultExt as _;
use meticulous::ResultExt as _;

#[cfg(not(feature = "shuttle"))]
use super::process_exit::{ExitBound, ExitStep, ProcessExit as _, ServerProcess, fatal};
use super::{
    AppError, Application, Args, Command, ProcessSignals, TracingGuard,
    cli_completions::print_completions,
};
#[cfg(not(feature = "shuttle"))]
use super::{RuntimeThreadOverrides, RuntimeThreadSettings, init_tracing};
#[cfg(not(feature = "shuttle"))]
use crate::runtime::OnnxRuntimeTelemetry;

/// Runs this process as the server, from its own command line to its exit. The `nervix-server`
/// executable is this call, and a test process that re-executes itself under the server's name
/// makes the same call, so a real process in a test starts the way a deployed one does. No Shuttle
/// model runs a whole process and Shuttle's runtime has no stack size to set, so a Shuttle build has
/// no such entry point.
#[cfg(not(feature = "shuttle"))]
pub fn run_server_process() -> Result<(), Report<AppError>> {
    // Every node loads ONNX Runtime at startup to detect what it can run, and the library reads
    // its telemetry switch once, when it first loads.
    // SAFETY: this is the process's first step. The `nervix-server` executable's `main` and a test
    // process re-executed under the server's name make this call before anything else, so no other
    // thread exists yet; every thread of the process, the termination-signal thread first, starts
    // below.
    unsafe { OnnxRuntimeTelemetry::disable_before_any_thread() };
    // From here on a panic on any thread ends the process with one record, before anything
    // unwinds: the endpoint's watchdog is the first thread this process starts.
    #[cfg(not(feature = "loom"))]
    nervix_primitives::panic_endpoint::install().change_context(AppError::InstallPanicEndpoint)?;
    // Reading the module starts no thread and needs no runtime, signal, setting or node option.
    if Args::requests_crypto_module(std::env::args_os()) {
        return report_crypto_module();
    }
    let args = Args::parse();
    // Registered before any other thread exists, so neither SIGINT nor SIGTERM can end the process
    // by its default action at any later point in its life.
    let termination_signals = ProcessSignals::register()?;
    // A diagnostic node installs its deadlock detector before any tracked lock or runtime worker
    // exists, and after the signals, so the detector's threads never see one by its default action.
    #[cfg(feature = "deloxide")]
    nervix_deadlock::DiagnosticRun::start_selected(
        args.diagnostics
            .deadlock_evidence
            .clone()
            .map(nervix_deadlock::EvidenceDirectory::new),
        nervix_primitives::deadlock::DiagnosticSelection::for_build(
            args.diagnostics.deadlock_active_only,
        ),
    )
    .change_context(AppError::StartDeadlockDiagnostics)?;
    if let Some(Command::Completions { shell }) = args.subcommand.clone() {
        let cpus = crate::capacity::CpuCount::detect();
        let overrides = nervix_execution::ExecutionOverrides::default();
        let permits = nervix_execution::PermitSettings::resolve(&overrides, cpus)
            .change_context(AppError::InvalidExecutionSettings)?
            .counts();
        let settings = RuntimeThreadSettings::resolve(
            RuntimeThreadOverrides::default(),
            cpus,
            permits,
            None,
            None,
        )
        .change_context(AppError::InvalidRuntimeCapacity)?;
        let runtime = settings.build().change_context(AppError::BuildRuntime)?;
        // Completions read no settings, so they export no traces.
        let tracing_guard = {
            let _entered = runtime.enter();
            init_tracing(None)?
        };
        runtime.block_on(async {
            print_completions(shell);
        });
        drop(tracing_guard);
        return Ok(());
    }
    let mut application = Application::try_from(args)?;
    fatal::supervise(&application.shutdown)?;
    #[cfg(feature = "testing")]
    fatal::inject_startup_failure_if_asked();
    let cpus = application
        .settings
        .capacity
        .effective_cpu_count(crate::capacity::CpuCount::detect());
    application.cpu_detection = crate::capacity::CpuDetection::Resolved(cpus);
    let permits = nervix_execution::PermitSettings::resolve(&application.settings.execution, cpus)
        .change_context(AppError::InvalidExecutionSettings)?
        .counts();
    let memory = application
        .settings
        .capacity
        .memory_limit()
        .and_then(|memory| std::num::NonZeroU64::new(memory.as_u64()));
    let runtime_settings = RuntimeThreadSettings::resolve(
        application.settings.runtime_threads,
        cpus,
        permits,
        application.settings.execution.connector_blocking_permits,
        memory,
    )
    .change_context(AppError::InvalidRuntimeCapacity)?;
    let runtime = runtime_settings
        .build()
        .change_context(AppError::BuildRuntime)?;
    let protected_blocking = runtime_settings
        .start_protected_blocking()
        .change_context(AppError::BuildRuntime)?;
    let tracing_guard = {
        let _entered = runtime.enter();
        init_tracing(application.trace_export())?
    };
    #[cfg(feature = "testing")]
    ServerProcess::register_exit_handler_that_never_returns_if_asked();
    let shutdown = application.shutdown.clone();
    let result = runtime.block_on(async {
        let blocking = runtime_settings.blocking_capacity();
        tracing::info!(
            target: "nervix_server::application",
            execution_async_worker_threads = runtime_settings.worker_threads().get(),
            blocking_pool_thread_ceiling = blocking.threads().get(),
            execution_connector_blocking_permits = blocking.connector_permits().value().get(),
            execution_data_path_permits = permits.data_path.get(),
            execution_password_permits = permits.password.get(),
            execution_control_permits = permits.control.get(),
            execution_thread_stack_bytes = %runtime_settings.thread_stack_size(),
            "the native runtime capacity was resolved"
        );
        tracing::info!(
            shutdown_fatal_timeout = %humantime::format_duration(application.settings.shutdown.fatal_shutdown_timeout()),
            "the fatal shutdown timeout was resolved"
        );
        termination_signals.supervise(
            application.shutdown.clone(),
            application.file_reloads.clone(),
        )?;
        let running =
            application.run_with_tracing(Some(&tracing_guard), Some(protected_blocking.clone()));
        #[cfg(feature = "testing")]
        let running = async {
            nervix_primitives::select! {
                biased;
                ran = running => ran,
                never = native_panic_testing::panic_main_thread_when_asked() => match never {},
            }
        };
        running.await
    });
    if shutdown.fatal_report().is_some() {
        ServerProcess.exit(libc::EXIT_FAILURE);
    }
    // The node has stopped. Whatever the process still waits for shares the exit bound, which
    // ends the process with the status this run chose once the task grace period has passed.
    let exit = ExitBound::arm(
        ServerProcess,
        shutdown.teardown_finished_at(),
        shutdown.task_grace_period(),
        &result,
    );
    protected_blocking.shutdown();
    exit.enter(ExitStep::TraceExport);
    tracing_guard.flush_within(exit.remaining());
    exit.enter(ExitStep::NativeRuntime);
    drop(runtime);
    exit.enter(ExitStep::ExitHandlers);
    result
}

/// Runs the command line on a runtime the caller owns, with termination signals registered
/// before that runtime started. The native process entry point sizes its runtime before entering it.
/// The caller's process keeps ONNX Runtime's telemetry off before it starts any thread
/// ([`OnnxRuntimeTelemetry`](crate::runtime::OnnxRuntimeTelemetry)), as the native one does.
pub async fn run_cli(
    args: Args,
    termination_signals: ProcessSignals,
    tracing: &TracingGuard,
) -> Result<(), Report<AppError>> {
    match args.subcommand.clone() {
        Some(Command::Completions { shell }) => {
            print_completions(shell);
            return Ok(());
        }
        Some(Command::CryptoModule) => return report_crypto_module(),
        None => {}
    }
    let application = Application::try_from(args)?;
    termination_signals.supervise(
        application.shutdown.clone(),
        application.file_reloads.clone(),
    )?;
    application.run_with_tracing(Some(tracing), None).await
}

/// Print the AWS-LC module this executable runs as one JSON object, and fail when a FIPS build's
/// module fails a check: its report then says it does not run in approved mode.
fn report_crypto_module() -> Result<(), Report<AppError>> {
    let reading = nervix_crypto::provider::read_module();
    let report = serde_json::to_string(&reading.report)
        .assured("a module report holds only text and a flag, which JSON always encodes");
    println!("{report}");
    match reading.refusal {
        Some(refusal) => Err(refusal.change_context(AppError::CryptoModule)),
        None => Ok(()),
    }
}
