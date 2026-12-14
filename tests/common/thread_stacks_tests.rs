//! Regressions for reading the thread stacks of a running process through the debugger.
//!
//! Layer: test harness.
//! - **Owns.** A stand-in child process launched the way the harness launches a server, and the
//!   bound on what a description quotes.
//! - **Depends on.** The thread stack reader, Tokio's process module and the host's `PATH`.
//! - **Must not know.** What a server process runs or why a scenario reads its stacks.

use std::path::Path;

use meticulous::{OptionExt as _, ResultExt as _};
use tokio::process::Command;

use crate::thread_stacks::ThreadStacks;

/// Whether the host has an executable `gdb` on its `PATH`, as the reader's launch looks it up.
fn host_has_gdb() -> bool {
    let Some(path) = std::env::var_os("PATH") else {
        return false;
    };
    std::env::split_paths(&path).any(|directory| Path::new(&directory).join("gdb").is_file())
}

#[nervix_primitives::test]
async fn a_launched_child_is_read_through_the_debugger_or_described_without_it() {
    let mut command = Command::new("sleep");
    command.arg("600").kill_on_drop(true);
    ThreadStacks::permit_attach(&mut command);
    let child = command.spawn().assured("the test host runs sleep");
    let pid = child
        .id()
        .assured("a child that was just spawned has a process id");

    let description = ThreadStacks::of(pid).await.to_string();

    if host_has_gdb() {
        // Every libc sleeps in `nanosleep` or `clock_nanosleep`, whatever `sleep` the host has and
        // whether or not its own frames carry names.
        assert!(
            description.starts_with(&format!("thread stacks of process {pid}:\n")),
            "a launched child grants the harness's debugger its attach: {description}"
        );
        assert!(
            description.contains("1 thread(s) named "),
            "the one thread is described once: {description}"
        );
        assert!(
            description.contains("nanosleep"),
            "the stack names the call the child sleeps in: {description}"
        );
    } else {
        assert!(
            description.starts_with(&format!(
                "the thread stacks of process {pid} were not read: gdb could not be started: "
            )),
            "a host without gdb says why the stacks are missing: {description}"
        );
    }
    drop(child);
}

#[test]
fn a_description_quotes_at_most_its_bound_and_counts_the_rest() {
    let short = "1 thread(s) named main:\n    #0 main\n";
    assert_eq!(ThreadStacks::bounded(short), (short.to_string(), 0));

    // A three-byte character straddles the bound, so the cut moves back to its start.
    let filler = "x".repeat(ThreadStacks::MAX_DESCRIPTION_BYTES - 1);
    let long = format!("{filler}€tail");
    let (quoted, omitted) = ThreadStacks::bounded(&long);
    assert_eq!(quoted, filler);
    assert_eq!(omitted, "€tail".len());
    let rest = long
        .get(quoted.len()..)
        .assured("the cut lies on a character boundary");
    assert_eq!(rest.len(), omitted);
}
