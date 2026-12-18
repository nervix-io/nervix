//! Steps for the native libraries a server process loads before it serves.
//!
//! Layer: test harness.
//! - **Owns.** The ONNX Runtime library a scenario's server process is configured with, the record
//!   its dynamic loader keeps of every library it looks for and loads, and the assertions over both.
//! - **Depends on.** The server process fixture and the dynamic loader's own debugging output.
//! - **Must not know.** How the node loads ONNX Runtime or which code paths use it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        harness,
        reason = "observes a real server process's dynamic loader from the scenario process"
    )
)]

use std::path::{Path, PathBuf};

use tempfile::TempDir;

use super::*;

/// What a scenario's steps keep about the native libraries of its server process.
#[derive(Debug, Default)]
pub(crate) struct NativeLibraryWorld {
    /// The directory of the scenario's library path and loader record.
    directory: Option<TempDir>,
    /// The ONNX Runtime library the server process is configured with, missing when it started.
    configured_library: Option<PathBuf>,
    /// The loader's record of the server process.
    loader: Option<LoaderRecord>,
}

impl NativeLibraryWorld {
    /// The scenario's directory, created on first use.
    async fn directory(&mut self) -> PathBuf {
        if let Some(directory) = &self.directory {
            return directory.path().to_path_buf();
        }
        let directory = crate::common::runner_offload::off_the_runner(|| {
            tempfile::Builder::new()
                .prefix("nervix-native-libraries-")
                .tempdir()
                .expect("the scenario owns its native library directory")
        })
        .await;
        let path = directory.path().to_path_buf();
        self.directory = Some(directory);
        path
    }
}

/// The dynamic loader's record of one server process: every library it looks for, every one it
/// loads and every initializer it runs, which the loader writes as `LD_DEBUG=files,libs` asks to
/// the file `LD_DEBUG_OUTPUT` names, suffixed with the process id.
#[derive(Debug)]
struct LoaderRecord {
    /// The prefix the loader appends the process id to.
    prefix: PathBuf,
    /// How many bytes of the record the scenario had read when it noted the process's activity.
    noted: Option<u64>,
}

impl LoaderRecord {
    /// The record of the process with `process_id`.
    fn path(&self, process_id: u32) -> PathBuf {
        let mut path = self.prefix.clone().into_os_string();
        path.push(format!(".{process_id}"));
        PathBuf::from(path)
    }

    /// The lines of the record that show the loader looking for a library or loading one.
    fn activity(record: &str) -> Vec<&str> {
        record
            .lines()
            .filter(|line| {
                line.contains("file=")
                    || line.contains("find library=")
                    || line.contains("trying file=")
                    || line.contains("calling init:")
            })
            .collect()
    }
}

/// The ONNX Runtime library the scenario process itself was given, which a scenario installs
/// where a server process looks for its own.
fn supplied_onnx_runtime_library() -> PathBuf {
    let library = std::env::var_os("ORT_DYLIB_PATH")
        .map(PathBuf::from)
        .expect("the scenario recipe supplies ONNX Runtime through ORT_DYLIB_PATH");
    assert!(
        library.is_file(),
        "ORT_DYLIB_PATH names no library: {}",
        library.display()
    );
    library
}

/// Starts a server process whose `ORT_DYLIB_PATH` names a library in a directory of the
/// scenario's own that does not hold it, without waiting for a readiness it never reaches.
#[when("a nervix-server process is started whose ONNX Runtime library is missing")]
async fn when_server_process_without_onnx_runtime_is_started(world: &mut ScenarioWorld) {
    let directory = world.native_libraries.directory().await;
    let library = directory.join("libonnxruntime.so");
    world.native_libraries.configured_library = Some(library.clone());
    let options = [ServerProcessOption::Environment {
        variable: "ORT_DYLIB_PATH".to_owned(),
        value: library.display().to_string(),
    }];
    start_server_process_without_waiting(world, ServerProcessLaunch::Direct, &options).await;
}

/// The refusal names the requirement, the library the process looked for and the loader's own
/// cause, in the record the node logs at `error` with the refusal's whole chain.
#[then("the server process refused its start because its ONNX Runtime library is missing")]
fn then_server_process_refused_its_start_without_onnx_runtime(world: &mut ScenarioWorld) {
    let library = world
        .native_libraries
        .configured_library
        .clone()
        .expect("a preceding step configured the missing library");
    let process = world
        .server_process
        .as_ref()
        .expect("a nervix-server process must be started first");
    let log = process
        .log()
        .unwrap_or_else(|error| panic!("the server process log is unreadable: {error}"));
    let refusal = format!(
        "the startup preflight refused this node error=\"this node cannot start without ONNX \
         Runtime, which every node loads before it serves: ONNX Runtime did not load: could not \
         load the ONNX Runtime library {}: ",
        library.display()
    );
    assert!(
        log.lines().any(|line| line.contains(&refusal)),
        "nervix-server did not refuse its start with {refusal:?}\n{}",
        process.log_tail()
    );
}

/// Places the scenario process's own ONNX Runtime library at the path the server process was
/// configured with.
#[when("the ONNX Runtime library is installed where the server process looked for it")]
async fn when_onnx_runtime_is_installed_where_the_server_process_looked(world: &mut ScenarioWorld) {
    let library = world
        .native_libraries
        .configured_library
        .clone()
        .expect("a preceding step configured the missing library");
    let supplied = supplied_onnx_runtime_library();
    crate::common::runner_offload::off_the_runner(move || {
        std::os::unix::fs::symlink(&supplied, &library).unwrap_or_else(|error| {
            panic!(
                "failed to install {} at {}: {error}",
                supplied.display(),
                library.display()
            )
        });
    })
    .await;
}

/// A server process that refused to start because a FIPS image refuses any ONNX Runtime library
/// but the packaged one: the policy a FIPS server enforces, selected in a testing build, with the
/// scenario's real library configured in its place.
#[when(
    "a nervix-server process enforcing the FIPS model library policy is started with a \
     replacement library"
)]
async fn when_server_process_enforcing_fips_policy_is_started(world: &mut ScenarioWorld) {
    let replacement = supplied_onnx_runtime_library();
    assert_ne!(replacement, Path::new("/usr/local/lib/libonnxruntime.so"));
    let options = [
        ServerProcessOption::Environment {
            variable: "NERVIX_TEST_REQUIRE_PACKAGED_ONNX_RUNTIME".to_owned(),
            value: "1".to_owned(),
        },
        ServerProcessOption::Environment {
            variable: "ORT_DYLIB_PATH".to_owned(),
            value: replacement.display().to_string(),
        },
    ];
    start_server_process_without_waiting(world, ServerProcessLaunch::Direct, &options).await;
}

/// Starts a ready server process whose dynamic loader records, from the process's first
/// instruction, every library it looks for and loads.
#[given("a nervix-server process is started with its dynamic loader's activity recorded")]
async fn given_server_process_with_loader_activity_recorded(world: &mut ScenarioWorld) {
    let directory = world.native_libraries.directory().await;
    let prefix = directory.join("loader");
    let options = [
        ServerProcessOption::Environment {
            variable: "LD_DEBUG".to_owned(),
            value: "files,libs".to_owned(),
        },
        ServerProcessOption::Environment {
            variable: "LD_DEBUG_OUTPUT".to_owned(),
            value: prefix.display().to_string(),
        },
    ];
    world.native_libraries.loader = Some(LoaderRecord {
        prefix,
        noted: None,
    });
    start_ready_server_process(world, &options).await;
}

/// Notes how far the loader's record of the ready server process reaches, and that it loaded
/// ONNX Runtime by then.
#[when("the server process's loader activity so far is noted")]
async fn when_server_process_loader_activity_is_noted(world: &mut ScenarioWorld) {
    let process_id = world
        .server_process
        .as_ref()
        .expect("a nervix-server process must be started first")
        .process_id()
        .unwrap_or_else(|error| panic!("the server process has no id: {error}"));
    let loader = world
        .native_libraries
        .loader
        .as_mut()
        .expect("the server process records its loader's activity");
    let path = loader.path(process_id);
    let record = crate::common::runner_offload::off_the_runner(move || {
        std::fs::read_to_string(&path).unwrap_or_else(|error| {
            panic!(
                "the loader's record {} is unreadable: {error}",
                path.display()
            )
        })
    })
    .await;
    assert!(
        LoaderRecord::activity(&record)
            .iter()
            .any(|line| line.contains("calling init:") && line.contains("libonnxruntime")),
        "the ready server process has not loaded ONNX Runtime:\n{record}"
    );
    loader.noted = Some(u64::try_from(record.len()).expect("a record's length fits u64"));
}

/// Nothing the loader recorded after the note shows it looking for a library or loading one.
#[then("the server process opened no library since its loader activity was noted")]
async fn then_server_process_opened_no_library_since_noted(world: &mut ScenarioWorld) {
    let process_id = world
        .server_process
        .as_ref()
        .expect("a nervix-server process must be started first")
        .process_id()
        .unwrap_or_else(|error| panic!("the server process has no id: {error}"));
    let loader = world
        .native_libraries
        .loader
        .as_ref()
        .expect("the server process records its loader's activity");
    let noted = loader
        .noted
        .expect("a preceding step noted the loader's activity");
    let path = loader.path(process_id);
    let record = crate::common::runner_offload::off_the_runner(move || {
        std::fs::read(&path).unwrap_or_else(|error| {
            panic!(
                "the loader's record {} is unreadable: {error}",
                path.display()
            )
        })
    })
    .await;
    let noted = usize::try_from(noted).expect("a noted length fits usize");
    let since = String::from_utf8_lossy(record.get(noted..).unwrap_or_default());
    let activity = LoaderRecord::activity(&since);
    assert!(
        activity.is_empty(),
        "the server process looked for or loaded a library after it was ready:\n{}",
        activity.join("\n")
    );
}
