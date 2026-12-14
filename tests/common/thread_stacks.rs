//! The stack of every thread of one running process, as a debugger reads it.
//!
//! Outside the layer order: a harness. It may name any layer, and no product code may name it.
//!
//! - **Owns.** Letting this harness's own descendants attach to a process it launches, asking the
//!   host's `gdb` for every thread's stack within a fixed time, and describing what it answered, or
//!   why it answered nothing, within a fixed size.
//! - **Depends on.** The `gdb` the host provides on `PATH`, with its Python scripting, and Linux
//!   `prctl(PR_SET_PTRACER)`, through which a process names the tracer a Yama `ptrace_scope` of one
//!   would otherwise refuse.
//! - **Must not know.** What the process runs, why it is read, or what a test decides from it.
//!
//! A procfs observation tells what each thread waits in without stopping the process, but not which
//! code waits: the runtime threads of a server share one name, and a blocking call that never
//! returns sleeps in the same futex as an idle worker. A process that outstays a bound it must keep,
//! such as its exit once its shutdown finished, is read here before the harness kills it, which
//! stops it only for the moment the debugger reads it. A host without `gdb` gets the observation
//! alone, and the description says why the stacks are missing.
//!
//! The debugger loads the executable the process runs, named through procfs, with its debug
//! information: without that information it neither names a frame of the executable nor unwinds
//! through one, and with it, the debug test build takes about a minute to load. Threads whose
//! stacks are the same are described once, with their count and names, so the idle runtime workers
//! of a server take one entry.

use std::{
    fmt, io, io::Write as _, os::unix::process::ExitStatusExt as _, process::Stdio, time::Duration,
};

use meticulous::OptionExt as _;
use nervix_primitives::time::timeout;
use tokio::process::Command;

/// How long the debugger may take to load the executable, attach, read every stack and detach.
/// Policy input: loading the debug test build's debug information takes about a minute on an idle
/// development host, and the bound leaves room for a host busy with a whole suite.
const READ_BUDGET: Duration = Duration::from_secs(180);

/// The script the debugger runs once attached: every thread's frames by function name, innermost
/// first, or by the library a frame without a name lies in, with threads whose frames are the same
/// grouped under one entry. An attach the kernel
/// refused leaves no thread to read, which fails the script and so the debugger's exit status.
const GROUPED_STACKS_SCRIPT: &str = r#"
import gdb

threads = [thread for inferior in gdb.inferiors() for thread in inferior.threads()]
if not threads:
    raise gdb.GdbError("no thread to read: the debugger did not attach")

groups = {}
order = []
for thread in threads:
    thread.switch()
    frames = []
    try:
        frame = gdb.newest_frame()
        while frame is not None:
            name = frame.name()
            if name is None:
                # A frame of a library without symbols is named by the library itself.
                name = "?? in %s" % (gdb.solib_name(frame.pc()) or "the executable")
            frames.append(name)
            frame = frame.older()
    except gdb.error as error:
        frames.append("<unwinding stopped: %s>" % error)
    key = tuple(frames)
    if key not in groups:
        groups[key] = []
        order.append(key)
    groups[key].append(thread.name or "unnamed")

for key in order:
    names = groups[key]
    distinct = sorted(set(names))
    print("%d thread(s) named %s:" % (len(names), ", ".join(distinct)))
    for depth, name in enumerate(key):
        print("    #%d %s" % (depth, name))
"#;

/// The stacks of every thread of one process, or why they could not be read.
#[derive(Debug)]
pub(crate) struct ThreadStacks {
    pid: u32,
    reading: StackReading,
}

/// What the debugger answered.
#[derive(Debug)]
enum StackReading {
    /// The grouped stacks, as the debugger printed them, and how much of them the bound left out.
    Read {
        stacks: String,
        omitted_bytes: usize,
    },
    /// The debugger's script could not be written for it.
    NoScript(io::ErrorKind),
    /// No debugger could be started, most often because the host has none on `PATH`.
    NoDebugger(io::ErrorKind),
    /// The debugger did not finish within its budget.
    OutOfTime,
    /// The debugger ran and failed; what it reported, bounded.
    Failed { status: String, report: String },
}

impl ThreadStacks {
    /// The most a description quotes of what the debugger printed. Policy input: grouping
    /// identical stacks leaves a few dozen entries for a server, well under this; the bound only
    /// shortens the description of an unusual process.
    pub(crate) const MAX_DESCRIPTION_BYTES: usize = 64 * 1024;

    /// Lets a descendant of this harness, such as the debugger it starts, attach to the process
    /// `command` launches.
    ///
    /// Under a Yama `ptrace_scope` of one, only an ancestor of a process may attach to it, and the
    /// debugger is the harness's child, the process's sibling. The process names the harness as its
    /// tracer before it executes, which admits the harness's descendants; Yama keeps that across
    /// `execve`. Without Yama, or under a scope that refuses every attach, the call changes nothing
    /// and the launch goes on.
    pub(crate) fn permit_attach(command: &mut Command) {
        // SAFETY: the hook runs in the forked child before it executes, where only
        // async-signal-safe calls are sound; `getppid` and `prctl` are plain system calls that
        // allocate nothing and take no lock.
        unsafe {
            command.pre_exec(|| {
                // The forked child's parent is this harness, whatever thread forked it.
                if let Ok(harness) = libc::c_ulong::try_from(libc::getppid()) {
                    // A kernel without Yama refuses the option, which leaves attaching to the
                    // kernel's other rules; the launch goes on either way.
                    libc::prctl(libc::PR_SET_PTRACER, harness, 0, 0, 0);
                }
                Ok(())
            });
        }
    }

    /// Reads the stacks of every thread of process `pid`.
    pub(crate) async fn of(pid: u32) -> Self {
        let reading = Self::read(pid).await;
        Self { pid, reading }
    }

    async fn read(pid: u32) -> StackReading {
        let mut script = match tempfile::Builder::new().suffix(".py").tempfile() {
            Ok(script) => script,
            Err(error) => return StackReading::NoScript(error.kind()),
        };
        if let Err(error) = script.write_all(GROUPED_STACKS_SCRIPT.as_bytes()) {
            return StackReading::NoScript(error.kind());
        }
        let mut command = Command::new("gdb");
        command
            .args(["--batch", "--nx"])
            .arg(format!("/proc/{pid}/exe"))
            .arg("-p")
            .arg(pid.to_string())
            .arg("-x")
            .arg(script.path())
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        let debugger = match command.spawn() {
            Ok(debugger) => debugger,
            Err(error) => return StackReading::NoDebugger(error.kind()),
        };
        let finished = match timeout(READ_BUDGET, debugger.wait_with_output()).await {
            Ok(finished) => finished,
            Err(_) => return StackReading::OutOfTime,
        };
        let output = match finished {
            Ok(output) => output,
            Err(error) => return StackReading::NoDebugger(error.kind()),
        };
        let printed = String::from_utf8_lossy(&output.stdout);
        if output.status.success() {
            let (stacks, omitted_bytes) = Self::bounded(&printed);
            return StackReading::Read {
                stacks,
                omitted_bytes,
            };
        }
        let status = match output.status.code() {
            Some(code) => format!("exit status {code}"),
            None => format!(
                "signal {}",
                output
                    .status
                    .signal()
                    .assured("a process ends with an exit status or a signal")
            ),
        };
        let reported = String::from_utf8_lossy(&output.stderr);
        let (report, _) = Self::bounded(&format!("{reported}{printed}"));
        StackReading::Failed { status, report }
    }

    /// `text` cut at a character boundary within the description bound, and how much was left out.
    pub(crate) fn bounded(text: &str) -> (String, usize) {
        if text.len() <= Self::MAX_DESCRIPTION_BYTES {
            return (text.to_string(), 0);
        }
        let mut end = Self::MAX_DESCRIPTION_BYTES;
        while !text.is_char_boundary(end) {
            end = end
                .checked_sub(1)
                .assured("index zero is always a character boundary, so the walk stops there");
        }
        let omitted = text
            .len()
            .checked_sub(end)
            .assured("the cut lies inside the text");
        (text[..end].to_string(), omitted)
    }
}

impl fmt::Display for ThreadStacks {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.reading {
            StackReading::Read {
                stacks,
                omitted_bytes,
            } => {
                write!(
                    formatter,
                    "thread stacks of process {}:\n{stacks}",
                    self.pid
                )?;
                if *omitted_bytes > 0 {
                    write!(formatter, "\n… {omitted_bytes} more bytes left out")?;
                }
                Ok(())
            }
            StackReading::NoScript(kind) => write!(
                formatter,
                "the thread stacks of process {} were not read: the debugger's script could not \
                 be written: {kind}",
                self.pid
            ),
            StackReading::NoDebugger(kind) => write!(
                formatter,
                "the thread stacks of process {} were not read: gdb could not be started: {kind}",
                self.pid
            ),
            StackReading::OutOfTime => write!(
                formatter,
                "the thread stacks of process {} were not read: gdb did not finish within {}",
                self.pid,
                humantime::format_duration(READ_BUDGET)
            ),
            StackReading::Failed { status, report } => write!(
                formatter,
                "the thread stacks of process {} were not read: gdb ended with {status}:\n{report}",
                self.pid
            ),
        }
    }
}
