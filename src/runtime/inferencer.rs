//! ONNX inference at the data-plane boundary.
//!
//! Layer: data plane.
//! Owns: the one inference implementation every inferencer runs, with or without `STATE`: native
//! sessions, tensor conversion at the Arrow boundary, branch-owned explicit state, safe
//! diagnostics, the one load of the process's ONNX Runtime library a node's startup makes, with
//! the environment every session shares, its first session and what the library reports about
//! itself, and the switch that keeps the library's own telemetry off. Nothing after that load
//! opens the library or runs its one-time initialization.
//! Depends on: typed tensor plans, Arrow batches, the bounded executor and ONNX Runtime.
//! Must not know: semantic Models, graph validation or placement decisions.

#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "inferencer preparation resolves the retained compiled session before branch \
                  processing"
    )
)]

use std::{
    ffi::OsStr,
    path::{Path, PathBuf},
};

use arch_into::ArchInto as _;
use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_crypto::provider::{ModuleMode, module_mode};
use nervix_execution::{Cancellation, Cancelled, Reservation};
use nervix_models::{
    CudaProviderRegistration, Detected, ExecutionProviders, InferencerTensorDimension,
    InferencerTensorSchema, OnnxRuntime, PropertyText, UndetectedReason,
};
use nervix_primitives::{sync::StdArc, unmodeled::sync::OnceLock};
use ort::{
    editor::{Graph, Model, Node, ONNX_DOMAIN, Opset},
    environment::Environment,
    session::Session,
    value::{Outlet, Shape, SymbolicDimensions, TensorElementType, ValueType},
};

use crate::runtime_schema::RuntimeValue;

mod columns;
mod loaded_models;
mod session;
mod session_memory;
mod session_options;
mod stateful;
pub(crate) use loaded_models::{LoadedModels, ModelIdentity};
pub(super) use session::{
    InferenceRun, InferenceSession, MessageRefusal, PreparedInference, PreparedInferenceInit,
};
pub(crate) use session_options::OnnxSessionOptions;
pub(super) use stateful::{CarriedState, NativeGeneration};

/// Every way ONNX inference fails, from loading a model to reshaping one tensor axis. A model's
/// refusal keeps only ONNX Runtime's status: its native text can quote tensor values.
#[derive(Debug, thiserror::Error)]
pub(super) enum InferencerError {
    #[error("failed to initialize ONNX session")]
    InitializeSession,
    #[error("failed to load ONNX model '{}'", .path.display())]
    LoadModel { path: PathBuf },
    #[error("the node's bounded execution did not load the ONNX model")]
    LoadExecution,
    #[error("the node's bounded execution did not run the ONNX model")]
    RunExecution,
    #[error("the node's bounded execution did not prepare the INITIAL tensors")]
    InitialExecution,
    #[error("the caller stopped waiting between two ONNX model invocations")]
    Cancelled,
    #[error("the branch's ONNX session was not loaded")]
    SessionUnavailable,
    #[error("the ONNX model refused the batched call with status {status:?}")]
    Refused { status: ort::ErrorCode },
    #[error("model port '{port}' is unavailable")]
    Port { port: String },
    #[error("a batched model reads a STATE port")]
    BatchWithState,
    #[error("failed to prepare INITIAL tensors")]
    Initial,
    #[error("published state tensor {index} is unavailable or has an invalid type")]
    StateTensor { index: usize },
    #[error(
        "the declared state holds {bytes} bytes, exceeding one configured snapshot section \
         ({limit} bytes)"
    )]
    StateSize { bytes: u64, limit: u64 },
    #[error("the inference working set exceeds the configured relay operation limit")]
    WorkingSet,
    #[error("input tensor '{port}' is unavailable")]
    InputPort { port: String },
    #[error("input tensor '{port}' contains null values")]
    NullInput { port: String },
    #[error("input tensor '{port}' has an invalid Arrow type {actual:?}")]
    InputType {
        port: String,
        actual: arrow_schema::DataType,
    },
    #[error("input tensor '{port}' has an invalid shape")]
    InputShape { port: String },
    #[error("failed to build a native input tensor")]
    BuildInput,
    #[error("model output '{port}' has an invalid tensor type or shape")]
    OutputTensor { port: String },
    #[error("ONNX output tensor returned a negative shape {shape:?}")]
    NegativeOutputShape { shape: Vec<i64> },
    #[error("output tensor has an invalid Arrow type {actual:?}")]
    OutputType { actual: arrow_schema::DataType },
    #[error("output tensor size exceeds the supported size")]
    OutputSize,
    #[error("failed to build the output Arrow arrays")]
    OutputArray,
    #[error("failed to build the output Arrow batch")]
    OutputBatch,
    #[error("batched tensor schema has no dimensions")]
    BatchedSchemaWithoutDimensions,
    #[error("batched tensor schema has no BATCH axis")]
    MissingBatchAxis,
    #[error("tensor slice rank {actual} does not match declared rank {expected}")]
    SliceRankMismatch { actual: usize, expected: usize },
    #[error("tensor shape {shape:?} does not match declared dimensions {dimensions:?}")]
    ShapeDimensionCountMismatch {
        shape: Vec<usize>,
        dimensions: Vec<InferencerTensorDimension>,
    },
    #[error("tensor shape {shape:?} has dimension {actual}, expected {expected}")]
    ShapeDimensionMismatch {
        shape: Vec<usize>,
        actual: usize,
        expected: std::num::NonZeroU32,
    },
    #[error("tensor shape {shape:?} has batch dimension {actual}, expected {batch_size}")]
    ShapeBatchMismatch {
        shape: Vec<usize>,
        actual: usize,
        batch_size: usize,
    },
    #[error("batched tensor outer element count overflowed")]
    OuterCountOverflow,
    #[error("batched tensor inner element count overflowed")]
    InnerCountOverflow,
    #[error("batched tensor slice element count overflowed")]
    SliceCountOverflow,
    #[error("batched tensor slice contains {actual} values, expected {expected}")]
    SliceValueCount { actual: usize, expected: usize },
    #[error("batched tensor joined element count overflowed")]
    JoinedCountOverflow,
    #[error("batched tensor holds {actual} values, expected {expected}")]
    BatchedValueCount { actual: usize, expected: usize },
    #[error("tensor element requires F32, got {value:?}")]
    ElementRequiresF32 { value: RuntimeValue },
    #[error("tensor ARRAY axis contains {actual} values, expected {expected}")]
    FixedAxisLength {
        actual: usize,
        expected: std::num::NonZeroU32,
    },
    #[error("fixed tensor axis requires ARRAY, got {value:?}")]
    FixedAxisRequiresArray { value: RuntimeValue },
    #[error("dynamic tensor axis requires VEC, got {value:?}")]
    DynamicAxisRequiresVec { value: RuntimeValue },
    #[error("dense tensor is ragged: child shapes {expected:?} and {actual:?} differ")]
    RaggedChildShapes {
        expected: Vec<usize>,
        actual: Vec<usize>,
    },
    #[error("cannot infer an inner DYNAMIC axis from an empty outer vector")]
    InnerDynamicFromEmpty,
    #[error("tensor contains {actual} values, expected {expected} for shape {shape:?}")]
    ValueCountForShape {
        actual: usize,
        expected: usize,
        shape: Vec<usize>,
    },
}

const PACKAGED_ONNX_RUNTIME: &str = "/usr/local/lib/libonnxruntime.so";

/// ONNX Runtime's own telemetry, which every Nervix process keeps off.
///
/// The official ONNX Runtime builds send telemetry to Microsoft by default. On Linux and macOS the
/// library starts an uploader when a process first loads it. The uploader sends a report about the
/// machine over HTTPS and keeps a device identifier and a queue of unsent events under the user's
/// cache directory, and the library's exit handler waits, without a limit, for an upload that has
/// not finished. One environment variable, read once when the library first loads, keeps all of
/// it from starting. The library's API switch, which the environment builder also turns off, only
/// mutes some events and leaves the uploader running.
pub struct OnnxRuntimeTelemetry;

impl OnnxRuntimeTelemetry {
    /// The environment variable ONNX Runtime reads for its telemetry.
    const SWITCH: &str = "ORT_DISABLE_TELEMETRY";
    /// The value of [`Self::SWITCH`] that keeps the library's uploader from starting.
    const OFF: &str = "1";

    /// Keeps ONNX Runtime's telemetry off for the rest of this process, whatever value of the
    /// switch the process was started with.
    ///
    /// # Safety
    ///
    /// The process has no thread but the caller's. Changing the environment while another thread
    /// reads it, as any thread may through the C library, is undefined behaviour, so a process
    /// entry point calls this as its first step.
    pub unsafe fn disable_before_any_thread() {
        // SAFETY: the caller guarantees that no other thread exists to read or write the
        // environment while it changes.
        unsafe { std::env::set_var(Self::SWITCH, Self::OFF) };
    }
}

/// Why this process has no ONNX Runtime environment to create a session in.
///
/// Every node loads ONNX Runtime when it starts, and a node whose load fails does not start, so a
/// serving node meets none of these: the loading step that failed refuses the start instead.
#[derive(Debug, thiserror::Error)]
pub(crate) enum OnnxEnvironmentError {
    #[error(
        "the FIPS image refuses to load an unqualified ONNX Runtime library. Use the packaged \
         library at {PACKAGED_ONNX_RUNTIME}"
    )]
    UnqualifiedLibrary,
    #[error("could not load the ONNX Runtime library {library}", library = .library.display())]
    LoadLibrary { library: PathBuf },
    #[error("the ONNX Runtime environment was not created")]
    BuildEnvironment,
    #[error("ONNX Runtime did not create a session in its environment")]
    CreateSession,
    #[error("this process did not load ONNX Runtime when it started")]
    NotLoaded,
    #[error("the load of ONNX Runtime this process made when it started failed")]
    StartupLoadFailed,
}

/// The library the startup load opens. The ordinary build follows the ORT loader's path rules. The
/// FIPS image selects the library covered by its image evidence.
fn onnx_runtime_library_path() -> error_stack::Result<PathBuf, OnnxEnvironmentError> {
    let mode = module_mode();
    // Real-process scenarios can exercise the stricter policy on an ordinary test build.
    #[cfg(feature = "testing")]
    let mode = match std::env::var("NERVIX_TEST_REQUIRE_PACKAGED_ONNX_RUNTIME").as_deref() {
        Ok("1") => ModuleMode::Fips,
        _ => mode,
    };
    let configured = std::env::var_os("ORT_DYLIB_PATH");
    select_onnx_runtime_library(mode, configured.as_deref())
}

fn select_onnx_runtime_library(
    mode: ModuleMode,
    configured: Option<&OsStr>,
) -> error_stack::Result<PathBuf, OnnxEnvironmentError> {
    if mode == ModuleMode::Fips {
        if let Some(path) = configured
            && !path.is_empty()
            && path != OsStr::new(PACKAGED_ONNX_RUNTIME)
        {
            return Err(Report::new(OnnxEnvironmentError::UnqualifiedLibrary));
        }
        return Ok(PathBuf::from(PACKAGED_ONNX_RUNTIME));
    }
    let path = match configured {
        Some(path) if !path.is_empty() && path.to_str().is_some() => PathBuf::from(path),
        _ => PathBuf::from(format!(
            "{}onnxruntime{}",
            std::env::consts::DLL_PREFIX,
            std::env::consts::DLL_SUFFIX,
        )),
    };
    Ok(path)
}

/// How the one load of ONNX Runtime this process made when it started ended.
enum StartupLoad {
    /// The library loaded, and the environment every session shares exists.
    Loaded(StdArc<Environment>),
    /// The library did not load or its environment was not created. The start that made the load
    /// received the whole report and refused to serve.
    Failed,
}

/// The outcome of this process's one load of ONNX Runtime, recorded when a node's startup made it.
///
/// ONNX Runtime creates every session in an environment and allows a process one, refusing another
/// even after the first is dropped. A node loads the library and creates the environment once,
/// before it serves ([`load_onnx_runtime`]), and every node the process runs and every model
/// inspection share it until the process exits. The outcome is fixed for the process's run: nothing
/// after startup opens the library, and a load that failed is never tried again, so a library
/// installed later is found by the next start and never by a running graph.
static ONNX_ENVIRONMENT: OnceLock<StartupLoad> = OnceLock::new();

/// The environment this process loaded at startup, which every ONNX session and model inspection
/// is created in. It never loads the library: a process whose startup did not load ONNX Runtime
/// gets the reason instead.
pub(crate) fn onnx_environment() -> error_stack::Result<&'static Environment, OnnxEnvironmentError>
{
    match ONNX_ENVIRONMENT.get() {
        Some(StartupLoad::Loaded(environment)) => Ok(environment.as_ref()),
        Some(StartupLoad::Failed) => Err(Report::new(OnnxEnvironmentError::StartupLoadFailed)),
        None => Err(Report::new(OnnxEnvironmentError::NotLoaded)),
    }
}

/// Loads ONNX Runtime into this process as a node's startup does, at most once, and returns the
/// environment every session is created in. Tests and benchmarks that create sessions without
/// starting a node call it before they do.
#[cfg(any(test, feature = "benchmarks"))]
pub(crate) fn loaded_onnx_environment() -> &'static Environment {
    let executor = nervix_execution::Executor::default();
    let charge = executor
        .try_reserve(
            nervix_execution::MemoryClass::Bulk,
            executor.limits().bulk_chunk_bytes.as_u64(),
        )
        .assured("an idle bulk class admits the load's image buffer");
    match load_onnx_runtime(&charge, &Cancellation::cooperative()) {
        Ok(OnnxRuntimeLoad::Loaded(_)) => {}
        Ok(OnnxRuntimeLoad::Refused(refusal)) => {
            panic!("this process loads ONNX Runtime from ORT_DYLIB_PATH: {refusal:#}")
        }
        Err(Cancelled) => panic!("a cooperative cancellation is never raised"),
    }
    onnx_environment().assured("the load above recorded the process's environment")
}

/// What loading ONNX Runtime at a node's startup gave the process.
#[derive(Debug)]
pub(crate) enum OnnxRuntimeLoad {
    /// The library loaded and the process's environment exists: what the library reports about
    /// itself, and how the one attempt to register the CUDA execution provider ended.
    Loaded(OnnxRuntime),
    /// The library did not load, its environment was not created, or it created no session in it:
    /// the node cannot start.
    Refused(Report<OnnxEnvironmentError>),
}

/// Loads ONNX Runtime into this process, as every node does once before it serves: reads the
/// library image the policy selects ahead of the loader, opens the library, creates the environment
/// every session shares and its first session ([`FirstSession`]), reads the version and execution
/// providers the library reports and makes one attempt to register the CUDA execution provider in a
/// session builder that is then dropped, which loads the provider library and the CUDA runtime as a
/// session would. Only a node's startup
/// calls it, as a plain blocking call that holds `charge` for the image buffer, since opening a
/// library may never return.
///
/// The library is opened at most once per process: a later call takes the outcome of the first,
/// a failure included, and never opens it again. A caller that stopped waiting cancels the load
/// before the image's next read and before the CUDA step, which is then not begun.
pub(crate) fn load_onnx_runtime(
    charge: &Reservation,
    cancellation: &Cancellation,
) -> Result<OnnxRuntimeLoad, Cancelled> {
    OnnxRuntimeProbe::run(charge, cancellation)
}

/// The steps of the startup probe, each reading the library this process loaded.
struct OnnxRuntimeProbe;

impl OnnxRuntimeProbe {
    /// What the library reports once it is loaded, the refusal of a library that did not load, or
    /// the cancellation of a caller that stopped waiting, which only a start given up makes: the
    /// CUDA step, which can load the provider library and the CUDA runtime, is not begun then.
    fn run(
        charge: &Reservation,
        cancellation: &Cancellation,
    ) -> Result<OnnxRuntimeLoad, Cancelled> {
        let environment = match Self::environment(charge, cancellation)? {
            Ok(environment) => environment,
            Err(refusal) => return Ok(OnnxRuntimeLoad::Refused(refusal)),
        };
        let version = Self::version();
        let providers = Self::providers();
        cancellation.check()?;
        let cuda = Self::cuda(environment);
        Ok(OnnxRuntimeLoad::Loaded(OnnxRuntime {
            version,
            providers,
            cuda,
        }))
    }

    /// The process's environment: the one the first call loads, reading the image ahead of the
    /// loader, or the outcome an earlier call recorded, a refusal included. Only the first call
    /// opens the library, and only it receives the whole report of a load that failed: a call made
    /// while it loads waits for its outcome.
    fn environment(
        charge: &Reservation,
        cancellation: &Cancellation,
    ) -> Result<error_stack::Result<&'static Environment, OnnxEnvironmentError>, Cancelled> {
        if ONNX_ENVIRONMENT.get().is_some() {
            return Ok(onnx_environment());
        }
        let library = onnx_runtime_library_path();
        if let Ok(library) = &library {
            OnnxRuntimeImage::read_ahead(library, charge, cancellation)?;
        }
        let mut refusal = None;
        let recorded = ONNX_ENVIRONMENT.get_or_init(|| {
            let opened = match library {
                Ok(library) => Self::open(library),
                Err(unqualified) => Err(unqualified),
            };
            match opened {
                Ok(environment) => StartupLoad::Loaded(environment),
                Err(report) => {
                    refusal = Some(report);
                    StartupLoad::Failed
                }
            }
        });
        if let StartupLoad::Loaded(environment) = recorded {
            return Ok(Ok(environment.as_ref()));
        }
        // This call's own load failed and its report keeps every cause; another call's failure
        // reached only that call.
        let refusal = match refusal {
            Some(report) => report,
            None => Report::new(OnnxEnvironmentError::StartupLoadFailed),
        };
        Ok(Err(refusal))
    }

    /// Opens the library at `library`, creates the process's environment in it, commits it as the
    /// one `ort` creates every session in, and creates the environment's first session
    /// ([`FirstSession`]).
    fn open(library: PathBuf) -> error_stack::Result<StdArc<Environment>, OnnxEnvironmentError> {
        let builder = ort::init_from(&library).map_err(|error| {
            Report::new(error).change_context(OnnxEnvironmentError::LoadLibrary { library })
        })?;
        // `ort` turns the library's telemetry events on unless told otherwise; the process already
        // kept the uploader from starting (`OnnxRuntimeTelemetry`).
        let environment = builder
            .with_logger(StdArc::new(report_native_diagnostic))
            .with_telemetry(false)
            .commit()
            .map_err(|refusal| {
                Report::new(refusal).change_context(OnnxEnvironmentError::BuildEnvironment)
            })?;
        FirstSession::create(&environment)?;
        Ok(environment)
    }

    /// The version the loaded library reports through `OrtGetApiBase()->GetVersionString()`. `ort`
    /// loads the library itself and exposes only its API table, so the probe finds the image that
    /// holds that table and reads the version from the same image.
    #[cfg(unix)]
    fn version() -> Detected<PropertyText> {
        use std::ffi::{CStr, c_void};

        let api: &'static ort::sys::OrtApi = ort::api();
        let anchor = std::ptr::from_ref(api).cast::<c_void>();
        let mut image = std::mem::MaybeUninit::<libc::Dl_info>::zeroed();
        // SAFETY: `anchor` points into the API table of the library `ort` loaded, which stays
        // loaded for the process's life; dladdr only fills `image` from the loader's records.
        let found = unsafe { libc::dladdr(anchor, image.as_mut_ptr()) };
        if found == 0 {
            return Detected::Undetected(UndetectedReason::NotReported);
        }
        // SAFETY: a non-zero answer means dladdr filled `image`, which was zeroed before.
        let image = unsafe { image.assume_init() };
        if image.dli_fname.is_null() {
            return Detected::Undetected(UndetectedReason::NotReported);
        }
        // SAFETY: RTLD_NOLOAD loads nothing: it returns a new reference to the image the process
        // already holds, named by the path dladdr reported, or null.
        let handle = unsafe { libc::dlopen(image.dli_fname, libc::RTLD_NOLOAD | libc::RTLD_LAZY) };
        if handle.is_null() {
            return Detected::Undetected(UndetectedReason::NotReported);
        }
        // SAFETY: the handle names the loaded library; dlsym only reads its symbol table.
        let symbol = unsafe { libc::dlsym(handle, c"OrtGetApiBase".as_ptr()) };
        let version = if symbol.is_null() {
            Detected::Undetected(UndetectedReason::NotReported)
        } else {
            // SAFETY: `OrtGetApiBase` takes nothing and returns the library's static
            // `OrtApiBase`, as the C API header every release ships declares it.
            let get_api_base = unsafe {
                std::mem::transmute::<
                    *mut c_void,
                    unsafe extern "system" fn() -> *const ort::sys::OrtApiBase,
                >(symbol)
            };
            // SAFETY: calling the library's own entry point, which has no preconditions.
            let base = unsafe { get_api_base() };
            if base.is_null() {
                Detected::Undetected(UndetectedReason::NotReported)
            } else {
                // SAFETY: `base` is the library's static API base; GetVersionString returns a
                // static NUL-terminated string the caller must not free.
                let text = unsafe { ((*base).GetVersionString)() };
                if text.is_null() {
                    Detected::Undetected(UndetectedReason::NotReported)
                } else {
                    // SAFETY: a non-null answer is a NUL-terminated static string.
                    let text = unsafe { CStr::from_ptr(text) };
                    match text.to_str() {
                        Ok(text) => Self::text(text),
                        Err(_) => Detected::Undetected(UndetectedReason::QueryFailed),
                    }
                }
            }
        };
        // SAFETY: releases only the reference the dlopen above took; `ort` keeps its own.
        unsafe { libc::dlclose(handle) };
        version
    }

    #[cfg(not(unix))]
    fn version() -> Detected<PropertyText> {
        Detected::Undetected(UndetectedReason::NotReported)
    }

    /// The execution providers the loaded library reports, in the order it reports them.
    fn providers() -> Detected<ExecutionProviders> {
        use std::ffi::{CStr, c_char, c_int};

        let api = ort::api();
        let mut names: *mut *mut c_char = std::ptr::null_mut();
        let mut count: c_int = 0;
        // SAFETY: GetAvailableProviders writes an array of `count` NUL-terminated names it
        // allocated, or answers a status the caller owns.
        let status = unsafe { (api.GetAvailableProviders)(&mut names, &mut count) };
        if !status.0.is_null() {
            // SAFETY: a non-null status belongs to the caller, released exactly once.
            unsafe { (api.ReleaseStatus)(status.0) };
            return Detected::Undetected(UndetectedReason::QueryFailed);
        }
        if names.is_null() {
            return Detected::Undetected(UndetectedReason::NotReported);
        }
        let mut refusal = None;
        let listed = match usize::try_from(count) {
            Ok(listed) => listed,
            Err(_) => {
                refusal = Some(UndetectedReason::QueryFailed);
                0
            }
        };
        let mut providers = Vec::new();
        for index in 0..listed {
            // SAFETY: `names` holds `count` valid NUL-terminated names until it is released below.
            let name = unsafe { CStr::from_ptr(*names.add(index)) };
            let Ok(name) = name.to_str() else {
                refusal = Some(UndetectedReason::QueryFailed);
                continue;
            };
            match Self::text(name) {
                Detected::Value(name) => providers.push(name),
                Detected::Undetected(reason) => refusal = Some(reason),
            }
        }
        // SAFETY: releases exactly the array GetAvailableProviders returned, with its count.
        let released = unsafe { (api.ReleaseAvailableProviders)(names, count) };
        if !released.0.is_null() {
            // SAFETY: a non-null status belongs to the caller, released exactly once.
            unsafe { (api.ReleaseStatus)(released.0) };
        }
        if let Some(reason) = refusal {
            return Detected::Undetected(reason);
        }
        match ExecutionProviders::try_from(providers) {
            Ok(providers) => Detected::Value(providers),
            Err(_) => Detected::Undetected(UndetectedReason::ExceedsRecordBound),
        }
    }

    /// One attempt to register the CUDA execution provider in a session builder of the process's
    /// environment, `_environment`, which `ort` creates the builder in as the one the startup
    /// committed. The builder is dropped without a session; what registration loaded stays loaded,
    /// as it would for a session.
    fn cuda(_environment: &'static Environment) -> CudaProviderRegistration {
        use ort::ep::ExecutionProvider as _;

        match ort::ep::CUDA::is_available() {
            Ok(true) => {}
            Ok(false) => return CudaProviderRegistration::NotInLibrary,
            Err(error) => {
                tracing::info!(%error, "the ONNX Runtime did not list its execution providers");
                return CudaProviderRegistration::RegistrationFailed;
            }
        }
        let mut builder = match Session::builder() {
            Ok(builder) => builder,
            Err(error) => {
                tracing::info!(%error, "the ONNX Runtime did not create a session builder");
                return CudaProviderRegistration::RegistrationFailed;
            }
        };
        match ort::ep::CUDA::default().register(&mut builder) {
            Ok(()) => CudaProviderRegistration::Registered,
            Err(error) => {
                tracing::info!(%error, "the CUDA execution provider did not register");
                CudaProviderRegistration::RegistrationFailed
            }
        }
    }

    /// Detected text, nothing when the library reported none, or the bound it breaks.
    fn text(text: &str) -> Detected<PropertyText> {
        match PropertyText::new(text.trim()) {
            Ok(text) => Detected::Value(text),
            Err(nervix_models::PropertyValueError::Empty) => {
                Detected::Undetected(UndetectedReason::NotReported)
            }
            Err(_) => Detected::Undetected(UndetectedReason::ExceedsRecordBound),
        }
    }
}

/// The first session the startup load creates in the process's environment, and drops.
///
/// ONNX Runtime initializes some of its own state once per process, when a session first needs it,
/// rather than when it creates the environment: the registry of its CPU kernels, which faults in
/// code from across the library's image. Creating one session as part of the load runs that
/// initialization while the node starts, right after the image was read ahead, so no model
/// inspection or inference session of a serving node runs it. It also proves that the loaded
/// library creates sessions, which every node must, since placement assumes any node can run an
/// inferencer. The session uses the options every Nervix session uses, so it starts no thread of
/// ONNX Runtime's own, and its model is a single `Identity` operator that ONNX Runtime's model
/// editor builds in memory. The session never runs.
struct FirstSession;

impl FirstSession {
    /// The ONNX operator set of the first session's model.
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "ONNX opset 21 defines Identity, and every ONNX Runtime release that offers \
                      the API version Nervix requires implements it"
        )
    )]
    const OPSET: u32 = 21;

    /// Creates the first session in `environment` and drops it.
    fn create(environment: &Environment) -> error_stack::Result<(), OnnxEnvironmentError> {
        let options = OnnxSessionOptions::inspection(environment)
            .map_err(|refusal| refusal.change_context(OnnxEnvironmentError::CreateSession))?;
        let model = Self::model().map_err(|refusal| {
            Report::new(refusal).change_context(OnnxEnvironmentError::CreateSession)
        })?;
        let session = model.into_session(&options).map_err(|refusal| {
            Report::new(refusal).change_context(OnnxEnvironmentError::CreateSession)
        })?;
        drop(session);
        Ok(())
    }

    /// A model whose graph passes its one float input to its output through `Identity`.
    fn model() -> ort::Result<Model> {
        let mut graph = Graph::new()?;
        graph.set_inputs([Outlet::new("input", Self::tensor())])?;
        graph.set_outputs([Outlet::new("output", Self::tensor())])?;
        graph.add_node(Node::new(
            "Identity",
            ONNX_DOMAIN,
            "identity",
            ["input"],
            ["output"],
            [],
        )?)?;
        let mut model = Model::new([Opset::new(ONNX_DOMAIN, Self::OPSET)?])?;
        model.set_graph(graph)?;
        Ok(model)
    }

    /// The type of the model's input and output: a float tensor of one element.
    fn tensor() -> ValueType {
        ValueType::Tensor {
            ty: TensorElementType::Float32,
            shape: Shape::new([1]),
            dimension_symbols: SymbolicDimensions::empty(1),
        }
    }
}

/// The library image the startup load reads ahead of the dynamic loader.
///
/// Opening a shared library maps it, and the library's own initialization and the first session's
/// kernel registration then fault its code pages one at a time, in native call order. Reading an
/// explicitly configured image sequentially first, on the startup load's admitted job, puts it in
/// the page cache in one pass. This is advisory I/O, inside the startup's detection timeout: the
/// library policy selects the path, and the loader owns every load error.
struct OnnxRuntimeImage;

impl OnnxRuntimeImage {
    /// Reads the image at `path` to its end when it is an absolute path to a regular file; any
    /// other path, or an image that does not open, is left to the loader.
    fn read_ahead(
        path: &Path,
        charge: &Reservation,
        cancellation: &Cancellation,
    ) -> Result<(), Cancelled> {
        cancellation.check()?;
        if !path.is_absolute() {
            return cancellation.check();
        }
        let Ok(mut image) = std::fs::File::open(path) else {
            return cancellation.check();
        };
        if !matches!(image.metadata(), Ok(metadata) if metadata.is_file()) {
            return cancellation.check();
        }
        Self::read(&mut image, charge, cancellation)
    }

    /// Reads `image` to its end through a buffer as large as `charge`, the job's whole memory
    /// charge, checking `cancellation` before every read. A read that fails ends the read-ahead.
    fn read(
        image: &mut impl std::io::Read,
        charge: &Reservation,
        cancellation: &Cancellation,
    ) -> Result<(), Cancelled> {
        cancellation.check()?;
        let buffer_bytes = usize::try_from(charge.bytes()).assured(
            "a reservation holds at most u32::MAX bytes, which fits every supported usize",
        );
        let mut buffer = vec![0; buffer_bytes];
        loop {
            cancellation.check()?;
            match image.read(&mut buffer) {
                Ok(0) => break,
                Ok(_) => {}
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
                Err(_) => break,
            }
        }
        cancellation.check()
    }
}

/// Projects native diagnostics at their reporting boundary: native text can contain tensor values.
/// Severity, the tracing target and the native code site remain available to operators.
fn report_native_diagnostic(
    level: ort::logging::LogLevel,
    _category: &str,
    id: &str,
    site: &str,
    _message: &str,
) {
    let span = tracing::span!(
        target: "ort::logging",
        tracing::Level::TRACE,
        "ort",
        id,
        location = site
    );
    macro_rules! report {
        ($severity:expr) => {
            tracing::event!(
                target: "ort::logging",
                parent: &span,
                $severity,
                native_level = ?level,
                native_site = site,
                "native ONNX diagnostic"
            )
        };
    }
    match level {
        ort::logging::LogLevel::Verbose => report!(tracing::Level::TRACE),
        ort::logging::LogLevel::Info => report!(tracing::Level::INFO),
        ort::logging::LogLevel::Warning => report!(tracing::Level::WARN),
        ort::logging::LogLevel::Error | ort::logging::LogLevel::Fatal => {
            report!(tracing::Level::ERROR);
        }
    }
}

struct RuntimeTensorSlice {
    shape: Vec<usize>,
    values: Vec<f32>,
}

/// Tensor-shape rules of a declared tensor schema: reading a configuration constant as a tensor,
/// and checking concrete shapes against the declared axes.
trait RuntimeTensorSchema {
    fn tensor_from_runtime_value(
        &self,
        value: &RuntimeValue,
    ) -> error_stack::Result<RuntimeTensorSlice, InferencerError>;
    fn batch_shape(
        &self,
        slice_shape: &[usize],
        batch_size: usize,
    ) -> error_stack::Result<Vec<usize>, InferencerError>;
    fn validate_concrete_shape(
        &self,
        shape: &[usize],
        batch_size: usize,
        include_batch: bool,
    ) -> error_stack::Result<(), InferencerError>;
    fn tensor_from_dimensions(
        &self,
        dimensions: &[InferencerTensorDimension],
        value: &RuntimeValue,
    ) -> error_stack::Result<RuntimeTensorSlice, InferencerError>;
    fn shape_from_dimensions_without_values(
        &self,
        dimensions: &[InferencerTensorDimension],
    ) -> error_stack::Result<Vec<usize>, InferencerError>;
}

impl RuntimeTensorSchema for InferencerTensorSchema {
    fn tensor_from_runtime_value(
        &self,
        value: &RuntimeValue,
    ) -> error_stack::Result<RuntimeTensorSlice, InferencerError> {
        self.tensor_from_dimensions(&self.dimensions, value)
    }

    fn batch_shape(
        &self,
        slice_shape: &[usize],
        batch_size: usize,
    ) -> error_stack::Result<Vec<usize>, InferencerError> {
        let expected_slice_rank = self
            .dimensions
            .len()
            .checked_sub(1)
            .ok_or_else(|| Report::new(InferencerError::BatchedSchemaWithoutDimensions))?;
        if slice_shape.len() != expected_slice_rank {
            return Err(Report::new(InferencerError::SliceRankMismatch {
                actual: slice_shape.len(),
                expected: expected_slice_rank,
            }));
        }
        let mut shape = Vec::with_capacity(self.dimensions.len());
        let mut slice_dimensions = slice_shape.iter();
        for dimension in &self.dimensions {
            if let InferencerTensorDimension::Batch = dimension {
                shape.push(batch_size);
            } else {
                shape.push(*slice_dimensions.next().verified(
                    "the rank check above rejected a slice shape with too few dimensions",
                ));
            }
        }
        self.validate_concrete_shape(&shape, batch_size, true)?;
        Ok(shape)
    }

    fn validate_concrete_shape(
        &self,
        shape: &[usize],
        batch_size: usize,
        include_batch: bool,
    ) -> error_stack::Result<(), InferencerError> {
        let dimensions = self
            .dimensions
            .iter()
            .filter(|dimension| include_batch || !dimension.is_batch());
        if shape.len() != dimensions.clone().count() {
            return Err(Report::new(InferencerError::ShapeDimensionCountMismatch {
                shape: shape.to_vec(),
                dimensions: self.dimensions.clone(),
            }));
        }
        for (actual, declared) in shape.iter().zip(dimensions) {
            match declared {
                InferencerTensorDimension::Fixed(expected)
                    if *actual != expected.get().arch_into() =>
                {
                    return Err(Report::new(InferencerError::ShapeDimensionMismatch {
                        shape: shape.to_vec(),
                        actual: *actual,
                        expected: *expected,
                    }));
                }
                InferencerTensorDimension::Batch if *actual != batch_size => {
                    return Err(Report::new(InferencerError::ShapeBatchMismatch {
                        shape: shape.to_vec(),
                        actual: *actual,
                        batch_size,
                    }));
                }
                InferencerTensorDimension::Fixed(_)
                | InferencerTensorDimension::Dynamic
                | InferencerTensorDimension::Batch => {}
            }
        }
        Ok(())
    }

    fn tensor_from_dimensions(
        &self,
        dimensions: &[InferencerTensorDimension],
        value: &RuntimeValue,
    ) -> error_stack::Result<RuntimeTensorSlice, InferencerError> {
        let Some((dimension, remaining)) = dimensions.split_first() else {
            let RuntimeValue::F32(value) = value else {
                return Err(Report::new(InferencerError::ElementRequiresF32 {
                    value: value.clone(),
                }));
            };
            return Ok(RuntimeTensorSlice {
                shape: Vec::new(),
                values: vec![value.into_inner()],
            });
        };
        if let InferencerTensorDimension::Batch = dimension {
            return self.tensor_from_dimensions(remaining, value);
        }
        let (values, size) = match (dimension, value) {
            (InferencerTensorDimension::Fixed(expected), RuntimeValue::Array(values))
                if values.len() == expected.get().arch_into() =>
            {
                (values, expected.get().arch_into())
            }
            (InferencerTensorDimension::Fixed(expected), RuntimeValue::Array(values)) => {
                return Err(Report::new(InferencerError::FixedAxisLength {
                    actual: values.len(),
                    expected: *expected,
                }));
            }
            (InferencerTensorDimension::Dynamic, RuntimeValue::Vec(values)) => {
                (values, values.len())
            }
            (InferencerTensorDimension::Fixed(_), value) => {
                return Err(Report::new(InferencerError::FixedAxisRequiresArray {
                    value: value.clone(),
                }));
            }
            (InferencerTensorDimension::Dynamic, value) => {
                return Err(Report::new(InferencerError::DynamicAxisRequiresVec {
                    value: value.clone(),
                }));
            }
            (InferencerTensorDimension::Batch, _) => unreachable!(),
        };
        let mut child_shape: Option<Vec<usize>> = None;
        let mut flattened = Vec::new();
        for child in values {
            let child = self.tensor_from_dimensions(remaining, child)?;
            if let Some(expected) = &child_shape
                && expected != &child.shape
            {
                return Err(Report::new(InferencerError::RaggedChildShapes {
                    expected: expected.clone(),
                    actual: child.shape.clone(),
                }));
            }
            child_shape.get_or_insert_with(|| child.shape.clone());
            flattened.extend(child.values);
        }
        let child_shape = match child_shape {
            Some(shape) => shape,
            None => self.shape_from_dimensions_without_values(remaining)?,
        };
        // This level's dimension, ahead of its children's.
        let leading = [size];
        let dimensions = child_shape
            .len()
            .checked_add(leading.len())
            .assured("a shape holds at most isize::MAX dimensions, so one more fits usize");
        let mut shape = Vec::with_capacity(dimensions);
        shape.extend(leading);
        shape.extend(child_shape);
        Ok(RuntimeTensorSlice {
            shape,
            values: flattened,
        })
    }

    fn shape_from_dimensions_without_values(
        &self,
        dimensions: &[InferencerTensorDimension],
    ) -> error_stack::Result<Vec<usize>, InferencerError> {
        let mut shape = Vec::new();
        for dimension in dimensions {
            match dimension {
                InferencerTensorDimension::Fixed(size) => shape.push(size.get().arch_into()),
                InferencerTensorDimension::Dynamic => {
                    return Err(Report::new(InferencerError::InnerDynamicFromEmpty));
                }
                InferencerTensorDimension::Batch => {}
            }
        }
        Ok(shape)
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::{
        ffi::OsStr,
        path::{Path, PathBuf},
    };

    use nervix_crypto::provider::ModuleMode;
    use nervix_execution::{Executor, MemoryClass};
    use nervix_models::{
        InferencerTensorDimension, InferencerTensorElementType, InferencerTensorRepresentation,
        InferencerTensorSchema, ParseAsType,
    };
    use nonzero_ext::nonzero;
    use ordered_float::OrderedFloat;

    use super::{
        OnnxEnvironmentError, OnnxRuntimeLoad, PACKAGED_ONNX_RUNTIME, RuntimeTensorSchema,
        select_onnx_runtime_library,
    };
    use crate::{
        runtime::{
            CompiledInferencerInputProgram,
            test_fixtures::{expression, named, test_schema},
        },
        runtime_schema::RuntimeValue,
    };

    #[test]
    fn an_ordinary_build_loads_the_library_ort_would_load() {
        let platform_name = PathBuf::from(format!(
            "{}onnxruntime{}",
            std::env::consts::DLL_PREFIX,
            std::env::consts::DLL_SUFFIX
        ));
        let supplied = OsStr::new("/opt/ort/lib/libonnxruntime.so");
        let selected = select_onnx_runtime_library(ModuleMode::Ordinary, Some(supplied))
            .expect("an ordinary build accepts a replacement path");
        assert_eq!(selected, PathBuf::from(supplied));
        for configured in [None, Some(OsStr::new(""))] {
            let selected = select_onnx_runtime_library(ModuleMode::Ordinary, configured)
                .expect("an ordinary build accepts the platform library name");
            assert_eq!(selected, platform_name);
        }
    }

    #[test]
    fn a_fips_build_selects_only_the_packaged_model_library() {
        let packaged = OsStr::new(PACKAGED_ONNX_RUNTIME);
        for configured in [None, Some(OsStr::new("")), Some(packaged)] {
            let selected = select_onnx_runtime_library(ModuleMode::Fips, configured)
                .expect("the packaged model library is in the image qualification");
            assert_eq!(selected, PathBuf::from(packaged));
        }
        for replacement in [
            "/opt/ort/lib/libonnxruntime.so",
            "libonnxruntime.so",
            "/usr/local/lib/../lib/libonnxruntime.so",
        ] {
            let refusal =
                select_onnx_runtime_library(ModuleMode::Fips, Some(OsStr::new(replacement)))
                    .expect_err("the FIPS build refuses a replacement library");
            assert!(matches!(
                refusal.current_context(),
                OnnxEnvironmentError::UnqualifiedLibrary
            ));
        }
    }

    #[cfg(unix)]
    #[test]
    fn a_fips_build_refuses_a_non_text_override() {
        use std::os::unix::ffi::OsStrExt as _;

        let replacement = OsStr::from_bytes(b"/opt/ort/\xff");
        let refusal = select_onnx_runtime_library(ModuleMode::Fips, Some(replacement))
            .expect_err("the FIPS build refuses a non-text override");
        assert!(matches!(
            refusal.current_context(),
            OnnxEnvironmentError::UnqualifiedLibrary
        ));
        let ordinary = select_onnx_runtime_library(ModuleMode::Ordinary, Some(replacement))
            .expect("the ordinary ORT loader uses the platform name when the override is not text");
        let default = select_onnx_runtime_library(ModuleMode::Ordinary, None)
            .expect("the ordinary ORT loader uses the platform name without an override");
        assert_eq!(ordinary, default);
    }

    /// One bulk chunk of `executor`'s bulk class, the charge the startup load reads the image with.
    fn image_charge(executor: &Executor) -> nervix_execution::Reservation {
        executor
            .try_reserve(
                MemoryClass::Bulk,
                executor.limits().bulk_chunk_bytes.as_u64(),
            )
            .expect("an idle bulk class admits one image buffer")
    }

    #[nervix_primitives::test]
    async fn the_startup_load_reports_what_the_loaded_library_reports() {
        use nervix_models::{CudaProviderRegistration, Detected, PropertyText};

        let executor = Executor::default();
        let load = executor
            .run_blocking(image_charge(&executor), |charge, cancellation| {
                super::load_onnx_runtime(&charge, cancellation)
            })
            .await
            .expect("the blocking runtime runs the load")
            .expect("the load's caller waits for it");
        let OnnxRuntimeLoad::Loaded(runtime) = &load else {
            panic!("the test process loads ONNX Runtime from ORT_DYLIB_PATH: {load:?}");
        };
        let Detected::Value(version) = &runtime.version else {
            panic!(
                "the loaded library reports its version: {:?}",
                runtime.version
            );
        };
        assert!(version.as_str().starts_with("1."), "{version}");
        let Detected::Value(providers) = &runtime.providers else {
            panic!(
                "the loaded library lists its providers: {:?}",
                runtime.providers
            );
        };
        let names = providers
            .as_slice()
            .iter()
            .map(PropertyText::as_str)
            .collect::<Vec<_>>();
        assert!(names.contains(&"CPUExecutionProvider"), "{names:?}");
        if !names.contains(&"CUDAExecutionProvider") {
            assert_eq!(runtime.cuda, CudaProviderRegistration::NotInLibrary);
        }
        super::onnx_environment().expect("the load recorded the process's environment");
        assert_eq!(executor.snapshot().bulk_memory.reserved_bytes, 0);
    }

    #[test]
    fn the_first_session_is_created_in_the_loaded_environment() {
        super::FirstSession::create(crate::runtime::loaded_onnx_environment())
            .expect("the loaded library creates a session of the one-operator model");
    }

    #[cfg(not(any(feature = "shuttle", feature = "loom")))]
    #[nervix_primitives::test]
    async fn the_read_ahead_reads_through_its_charge_and_leaves_load_errors_to_the_loader() {
        struct Image {
            bytes: std::io::Cursor<Vec<u8>>,
            requests: Vec<usize>,
            interrupted: bool,
            fail: bool,
        }
        impl std::io::Read for Image {
            fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
                self.requests.push(buffer.len());
                if !self.interrupted {
                    self.interrupted = true;
                    return Err(std::io::ErrorKind::Interrupted.into());
                }
                if self.fail {
                    return Err(std::io::ErrorKind::PermissionDenied.into());
                }
                std::io::Read::read(&mut self.bytes, buffer)
            }
        }
        for fail in [false, true] {
            let executor = Executor::default();
            let charge = image_charge(&executor);
            let size = usize::try_from(charge.bytes()).expect("the bulk chunk fits this target");
            let image = executor
                .run_blocking(charge, move |charge, cancellation| {
                    let mut image = Image {
                        bytes: std::io::Cursor::new(vec![9; size * 2 + 1]),
                        requests: Vec::new(),
                        interrupted: false,
                        fail,
                    };
                    super::OnnxRuntimeImage::read(&mut image, &charge, cancellation)
                        .expect("a read-ahead does not take over the loader's errors");
                    image
                })
                .await
                .expect("the read-ahead runs on its admitted job");
            assert!(!image.requests.is_empty());
            assert!(
                image
                    .requests
                    .iter()
                    .all(|request| *request > 0 && *request <= size)
            );
            let expected_position = if fail { 0 } else { size * 2 + 1 };
            assert_eq!(
                image.bytes.position(),
                u64::try_from(expected_position).expect("a bounded fixture length fits u64")
            );
            assert_eq!(executor.snapshot().bulk_memory.reserved_bytes, 0);
        }
    }

    #[cfg(not(any(feature = "shuttle", feature = "loom")))]
    #[nervix_primitives::test]
    async fn cancelling_the_read_ahead_stops_before_the_next_read_and_releases_its_charge() {
        use nervix_execution::Cancelled;
        use nervix_primitives::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
            blocking::mpsc,
            oneshot,
        };
        enum ReadState {
            Held {
                entered: oneshot::Sender<()>,
                release: mpsc::Receiver<()>,
            },
            Released,
        }
        struct Image {
            state: ReadState,
            reads: Arc<AtomicUsize>,
        }
        impl std::io::Read for Image {
            fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
                self.reads.fetch_add(1, Ordering::Relaxed);
                match std::mem::replace(&mut self.state, ReadState::Released) {
                    ReadState::Held { entered, release } => {
                        entered
                            .send(())
                            .expect("the cancelling caller awaits the read's start");
                        release
                            .recv()
                            .expect("the cancelling caller releases this read");
                    }
                    ReadState::Released => panic!("a cancelled read-ahead attempted another read"),
                }
                Ok(buffer.len())
            }
        }
        let executor = Executor::default();
        let charge = image_charge(&executor);
        let charged = charge.bytes();
        let reads = Arc::new(AtomicUsize::new(0));
        let image_reads = reads.clone();
        let (entered, reading) = oneshot::channel();
        let (release, released) = mpsc::channel();
        let (finished, cancellation) = oneshot::channel();
        let worker = executor.clone();
        let awaiting = nervix_primitives::task::spawn(async move {
            worker
                .run_blocking(charge, move |charge, signal| {
                    let mut image = Image {
                        state: ReadState::Held {
                            entered,
                            release: released,
                        },
                        reads: image_reads,
                    };
                    let outcome = super::OnnxRuntimeImage::read(&mut image, &charge, signal);
                    finished
                        .send(outcome)
                        .expect("the cancelling caller observes the read-ahead's outcome");
                })
                .await
        });
        reading
            .await
            .expect("the read-ahead entered its first read");
        assert_eq!(executor.snapshot().bulk_memory.reserved_bytes, charged);
        awaiting.abort();
        assert!(
            awaiting
                .await
                .expect_err("the awaiting task was aborted")
                .is_cancelled()
        );
        assert_eq!(executor.snapshot().bulk_memory.reserved_bytes, charged);
        release
            .send(())
            .expect("the admitted job still owns its read");
        assert_eq!(
            cancellation
                .await
                .expect("the job reported its cancellation"),
            Err(Cancelled)
        );
        assert_eq!(reads.load(Ordering::Relaxed), 1);
        nervix_primitives::time::timeout(std::time::Duration::from_secs(30), async {
            loop {
                nervix_primitives::task::consume_budget().await;
                if executor.snapshot().bulk_memory.reserved_bytes == 0 {
                    break;
                }
                nervix_primitives::task::yield_now().await;
            }
        })
        .await
        .expect("the cancelled read-ahead returns its charge");
    }

    #[cfg(not(any(feature = "shuttle", feature = "loom")))]
    #[nervix_primitives::test]
    async fn the_read_ahead_leaves_path_selection_and_load_errors_to_the_loader() {
        let directory = tempfile::tempdir().expect("the read-ahead fixture has a directory");
        let image = directory.path().join("native-image");
        std::fs::write(&image, vec![1; 20_000]).expect("the fixture writes its private image");
        for configured in [
            PathBuf::from("native-image"),
            directory.path().join("unavailable-image"),
            directory.path().to_path_buf(),
            image.clone(),
        ] {
            let executor = Executor::default();
            executor
                .run_blocking(image_charge(&executor), move |charge, cancellation| {
                    super::OnnxRuntimeImage::read_ahead(&configured, &charge, cancellation)
                        .expect("the loader owns path selection and image load failures");
                })
                .await
                .expect("the read-ahead job completes");
            assert_eq!(executor.snapshot().bulk_memory.reserved_bytes, 0);
        }
    }

    /// The variable that makes this test process the child that runs [`failed_load::check`] alone,
    /// naming the loadable library the check installs once the load has failed.
    #[cfg(target_os = "linux")]
    const LOADABLE_LIBRARY_CHILD: &str = "NERVIX_TEST_ONNX_RUNTIME_LOADABLE_LIBRARY";

    /// A process whose startup load of ONNX Runtime failed keeps that outcome for its run: a
    /// library installed afterwards at the configured path is never loaded, neither by a later
    /// load nor by the environment every session and inspection reads, and nothing reads the
    /// environment into existence before startup loads it. The outcome is process-wide, so the
    /// check runs alone in a child process whose configured library is missing when it starts.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_failed_startup_load_is_never_tried_again() {
        if let Some(loadable) = std::env::var_os(LOADABLE_LIBRARY_CHILD) {
            failed_load::check(&PathBuf::from(loadable));
            return;
        }
        let loadable =
            std::env::var_os("ORT_DYLIB_PATH").expect("the test recipe supplies ONNX Runtime");
        let directory = tempfile::tempdir().expect("the check owns its library directory");
        let configured = directory.path().join("libonnxruntime.so");
        let executable = std::env::current_exe().expect("the running test has an executable");
        let output = std::process::Command::new(executable)
            .args([
                "--exact",
                "runtime::inferencer::tests::a_failed_startup_load_is_never_tried_again",
                "--nocapture",
                "--test-threads=1",
            ])
            .env(LOADABLE_LIBRARY_CHILD, &loadable)
            .env("ORT_DYLIB_PATH", &configured)
            .output()
            .expect("the child process starts");
        let reported = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && reported.contains("1 passed"),
            "{reported}{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    /// The child process's check of a failed startup load.
    #[cfg(target_os = "linux")]
    mod failed_load {
        use super::*;
        use crate::runtime::inferencer::{OnnxRuntimeLoad, load_onnx_runtime, onnx_environment};

        /// Whether this process maps an ONNX Runtime library, which only loading it does.
        fn onnx_runtime_mapped() -> bool {
            let maps = std::fs::read_to_string("/proc/self/maps")
                .expect("Linux lists the current process's mappings");
            maps.lines()
                .any(|mapping| mapping.contains("libonnxruntime"))
        }

        /// The refusal one more load returns while the configured library is missing.
        fn refused(executor: &Executor) -> error_stack::Report<OnnxEnvironmentError> {
            let load = load_onnx_runtime(
                &image_charge(executor),
                &nervix_execution::Cancellation::cooperative(),
            )
            .expect("a cooperative cancellation is never raised");
            let OnnxRuntimeLoad::Refused(refusal) = load else {
                panic!("the configured library is missing: {load:?}");
            };
            refusal
        }

        pub(super) fn check(loadable: &Path) {
            let configured = PathBuf::from(
                std::env::var_os("ORT_DYLIB_PATH").expect("the parent configures the library"),
            );
            let before = onnx_environment().expect_err("no startup load has run yet");
            assert!(
                matches!(before.current_context(), OnnxEnvironmentError::NotLoaded),
                "{before:#}"
            );
            assert!(
                !onnx_runtime_mapped(),
                "reading the environment loaded the library"
            );

            let executor = Executor::default();
            let first = refused(&executor);
            assert!(
                matches!(first.current_context(), OnnxEnvironmentError::LoadLibrary { library } if library == &configured),
                "{first:#}"
            );

            std::os::unix::fs::symlink(loadable, &configured)
                .expect("the check installs a loadable library where the node looked");
            let again = refused(&executor);
            assert!(
                matches!(
                    again.current_context(),
                    OnnxEnvironmentError::StartupLoadFailed
                ),
                "{again:#}"
            );
            let read = onnx_environment().expect_err("the startup outcome stays a refusal");
            assert!(
                matches!(
                    read.current_context(),
                    OnnxEnvironmentError::StartupLoadFailed
                ),
                "{read:#}"
            );
            assert!(
                !onnx_runtime_mapped(),
                "the library installed after the failed load was loaded"
            );
            assert_eq!(executor.snapshot().bulk_memory.reserved_bytes, 0);
        }
    }

    #[test]
    fn a_constant_tensor_keeps_its_nested_array_shape_and_row_major_values() {
        let schema = dense(vec![
            InferencerTensorDimension::Fixed(nonzero!(2u32)),
            InferencerTensorDimension::Fixed(nonzero!(3u32)),
        ]);
        let value = RuntimeValue::Array(vec![
            RuntimeValue::Array(vec![
                RuntimeValue::F32(OrderedFloat(1.0)),
                RuntimeValue::F32(OrderedFloat(2.0)),
                RuntimeValue::F32(OrderedFloat(3.0)),
            ]),
            RuntimeValue::Array(vec![
                RuntimeValue::F32(OrderedFloat(4.0)),
                RuntimeValue::F32(OrderedFloat(5.0)),
                RuntimeValue::F32(OrderedFloat(6.0)),
            ]),
        ]);

        let tensor = schema.tensor_from_runtime_value(&value).unwrap();

        assert_eq!(tensor.shape, vec![2, 3]);
        assert_eq!(tensor.values, vec![1.0, 2.0, 3.0, 4.0, 5.0, 6.0]);
    }

    #[test]
    fn dynamic_dense_tensor_rejects_ragged_vectors() {
        let schema = dense(vec![
            InferencerTensorDimension::Dynamic,
            InferencerTensorDimension::Dynamic,
        ]);
        let value = RuntimeValue::Vec(vec![
            RuntimeValue::Vec(vec![RuntimeValue::F32(OrderedFloat(1.0))]),
            RuntimeValue::Vec(vec![
                RuntimeValue::F32(OrderedFloat(2.0)),
                RuntimeValue::F32(OrderedFloat(3.0)),
            ]),
        ]);

        assert!(schema.tensor_from_runtime_value(&value).is_err());
    }

    fn dense(dimensions: Vec<InferencerTensorDimension>) -> InferencerTensorSchema {
        InferencerTensorSchema {
            representation: InferencerTensorRepresentation::Dense,
            element_type: InferencerTensorElementType::F32,
            dimensions,
        }
    }

    /// The message a failed operation reports to the processor that called it.
    fn failure<T, C: error_stack::Context>(result: error_stack::Result<T, C>) -> String {
        let Err(error) = result else {
            panic!("the operation must fail");
        };
        error.current_context().to_string()
    }

    #[test]
    fn tensor_elements_and_axes_reject_values_the_schema_does_not_describe() {
        let scalar = dense(Vec::new());
        assert_eq!(
            failure(scalar.tensor_from_runtime_value(&RuntimeValue::I64(1))),
            "tensor element requires F32, got I64(1)"
        );

        let pair = dense(vec![InferencerTensorDimension::Fixed(nonzero!(2u32))]);
        let three = RuntimeValue::Array(vec![RuntimeValue::F32(OrderedFloat(1.0)); 3]);
        assert_eq!(
            failure(pair.tensor_from_runtime_value(&three)),
            "tensor ARRAY axis contains 3 values, expected 2"
        );
        assert_eq!(
            failure(pair.tensor_from_runtime_value(&RuntimeValue::I64(1))),
            "fixed tensor axis requires ARRAY, got I64(1)"
        );

        let dynamic = dense(vec![InferencerTensorDimension::Dynamic]);
        assert_eq!(
            failure(dynamic.tensor_from_runtime_value(&RuntimeValue::I64(1))),
            "dynamic tensor axis requires VEC, got I64(1)"
        );

        let nested = dense(vec![
            InferencerTensorDimension::Dynamic,
            InferencerTensorDimension::Dynamic,
        ]);
        assert_eq!(
            failure(nested.tensor_from_runtime_value(&RuntimeValue::Vec(Vec::new()))),
            "cannot infer an inner DYNAMIC axis from an empty outer vector"
        );
    }

    #[test]
    fn batched_tensor_shapes_reject_mismatched_ranks_and_dimensions() {
        let schema = dense(vec![
            InferencerTensorDimension::Batch,
            InferencerTensorDimension::Fixed(nonzero!(2u32)),
        ]);
        assert_eq!(
            failure(schema.batch_shape(&[2, 1], 3)),
            "tensor slice rank 2 does not match declared rank 1"
        );
        assert_eq!(
            failure(schema.validate_concrete_shape(&[3], 3, true)),
            "tensor shape [3] does not match declared dimensions [Batch, Fixed(2)]"
        );
        assert_eq!(
            failure(schema.validate_concrete_shape(&[3, 4], 3, true)),
            "tensor shape [3, 4] has dimension 4, expected 2"
        );
        assert_eq!(
            failure(schema.validate_concrete_shape(&[4, 2], 3, true)),
            "tensor shape [4, 2] has batch dimension 4, expected 3"
        );
        assert_eq!(
            schema
                .batch_shape(&[2], 3)
                .expect("a pair joins along the leading BATCH axis"),
            vec![3, 2]
        );
    }

    #[test]
    fn inferencer_inputs_reject_tensor_names_that_are_not_fields() {
        let mapping = crate::registry::InferencerMessageInputPlan {
            tensor: "not a field".to_string(),
            schema: dense(Vec::new()),
            expression: expression("input.score"),
        };
        let input_schema = test_schema(&[("score", ParseAsType::F32)]);
        assert_eq!(
            failure(CompiledInferencerInputProgram::compile(
                &named("score_events"),
                std::slice::from_ref(&mapping),
                &input_schema,
                None,
                nervix_vm::VmSettings::default(),
            )),
            "inferencer 'score_events' tensor name 'not a field' is not a valid field"
        );
    }
}
