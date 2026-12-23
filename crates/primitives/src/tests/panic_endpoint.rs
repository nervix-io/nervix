//! The panic endpoint, shown on real processes: this test binary runs itself again with one case
//! selected, the case installs the endpoint and panics, and the parent reads the child's status and
//! standard error. A panic's exit is established by a process that ends, never by a modeled panic.

use std::{
    io::Read as _,
    os::fd::OwnedFd,
    process::{Command, Stdio},
    time::{Duration, Instant},
};

use meticulous::ResultExt as _;

use crate::panic_endpoint;

/// The variable that selects the case a child process runs.
const CASE: &str = "NERVIX_PANIC_ENDPOINT_CASE";

/// The line the endpoint writes, once, before it ends the process.
const RECORD: &str = "fatal failure requires immediate process exit: cause=native panic thread=";

/// The child's side: does nothing in an ordinary test run, and runs the selected case in a child.
#[test]
fn child() {
    let Ok(case) = std::env::var(CASE) else {
        return;
    };
    panic_endpoint::install().assured("the child can start the watchdog thread");
    match case.as_str() {
        "fixed" => panic!("a panic whose message the source fixed"),
        "formatted" => {
            let value = "a value only known at run time";
            panic!("a panic that formats {value}");
        }
        "thread" => {
            let spawned = std::thread::Builder::new()
                .name("panicking-worker".to_string())
                .spawn(|| panic!("a panic on another thread"))
                .assured("the child can start a thread");
            // The endpoint ends the process before this join can return.
            spawned
                .join()
                .assured("the endpoint exits before the join returns");
        }
        "concurrent" => {
            /// One of the threads that panic at once.
            fn concurrent_panic() {
                panic!("one of many concurrent panics")
            }
            let threads: Vec<_> = (0..8)
                .map(|_| std::thread::spawn(concurrent_panic))
                .collect();
            for thread in threads {
                thread
                    .join()
                    .assured("the endpoint exits before the join returns");
            }
        }
        "reinstalled" => {
            panic_endpoint::install().assured("a second installation keeps the first");
            panic!("a panic after a second installation");
        }
        "long" => {
            // A message the source fixed, longer than the whole record, with characters of two
            // bytes so the cut has to fall between characters.
            let message: &'static str = "ünïcödé fills the record ".repeat(64).leak();
            std::panic::panic_any(message);
        }
        _ => panic!("unknown endpoint case {case}"),
    }
    unreachable!("every case panics");
}

/// Runs `case` in a child process and returns its exit code and what it wrote to standard error.
fn run(case: &str) -> (Option<i32>, String) {
    let output = child_command(case)
        .output()
        .assured("the test binary can run itself");
    let stderr = String::from_utf8(output.stderr).assured("the record is UTF-8 text");
    (output.status.code(), stderr)
}

fn child_command(case: &str) -> Command {
    let mut command =
        Command::new(std::env::current_exe().assured("a running test knows its executable"));
    command
        .args([
            "--exact",
            "tests::panic_endpoint::child",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(CASE, case)
        .env_remove("RUST_BACKTRACE");
    command
}

fn records(stderr: &str) -> Vec<&str> {
    stderr
        .lines()
        .filter(|line| line.starts_with(RECORD))
        .collect()
}

#[test]
fn a_panic_with_a_fixed_message_ends_the_process_with_one_record_that_shows_it() {
    let (code, stderr) = run("fixed");
    assert_eq!(code, Some(1), "{stderr}");
    let records = records(&stderr);
    assert_eq!(records.len(), 1, "{stderr}");
    let record = records[0];
    assert!(
        record.contains("location=crates/primitives/src/tests/panic_endpoint.rs:"),
        "{record}"
    );
    assert!(
        record.ends_with(r#"message="a panic whose message the source fixed" status=1"#),
        "{record}"
    );
    assert!(
        !stderr.contains("panicked at"),
        "the endpoint replaces the standard report: {stderr}"
    );
}

#[test]
fn a_message_longer_than_the_record_is_cut_and_the_record_keeps_its_status() {
    let (code, stderr) = run("long");
    assert_eq!(code, Some(1), "{stderr}");
    let records = records(&stderr);
    assert_eq!(records.len(), 1, "{stderr}");
    let record = records[0];
    assert!(
        record.contains(r#" message="ünïcödé fills the record ünïcödé"#),
        "{record}"
    );
    assert!(record.ends_with(" status=1"), "{record}");
    // The record and its newline fit the record's room.
    assert!(
        record.len() < panic_endpoint::RECORD_BYTES,
        "{} bytes: {record}",
        record.len()
    );
}

#[test]
fn a_formatted_message_is_withheld() {
    let (code, stderr) = run("formatted");
    assert_eq!(code, Some(1), "{stderr}");
    let records = records(&stderr);
    assert_eq!(records.len(), 1, "{stderr}");
    assert!(
        records[0].ends_with(" message=withheld status=1"),
        "{stderr}"
    );
    assert!(!stderr.contains("only known at run time"), "{stderr}");
}

#[test]
fn a_panic_on_another_thread_names_that_thread_and_ends_the_whole_process() {
    let (code, stderr) = run("thread");
    assert_eq!(code, Some(1), "{stderr}");
    let records = records(&stderr);
    assert_eq!(records.len(), 1, "{stderr}");
    assert!(
        records[0].starts_with(&format!("{RECORD}panicking-worker ")),
        "{stderr}"
    );
}

#[test]
fn concurrent_panics_write_one_record() {
    let (code, stderr) = run("concurrent");
    assert_eq!(code, Some(1), "{stderr}");
    assert_eq!(records(&stderr).len(), 1, "{stderr}");
}

#[test]
fn a_second_installation_keeps_the_first_endpoint() {
    let (code, stderr) = run("reinstalled");
    assert_eq!(code, Some(1), "{stderr}");
    assert_eq!(records(&stderr).len(), 1, "{stderr}");
}

/// A full pipe on standard error cannot keep a panicking process alive: the watchdog ends it after
/// the record's budget.
#[test]
fn a_blocked_standard_error_cannot_keep_the_process_alive() {
    let (mut reader, writer) = std::io::pipe().assured("the test can create a pipe");
    let writer = fill(writer);
    let started = Instant::now();
    let mut child = child_command("fixed")
        .stdout(Stdio::null())
        .stderr(Stdio::from(writer))
        .spawn()
        .assured("the test binary can run itself");
    let status = loop {
        if let Some(status) = child.try_wait().assured("the test can poll its child") {
            break status;
        }
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "the child outlived its blocked record"
        );
        std::thread::sleep(Duration::from_millis(5));
    };
    assert_eq!(status.code(), Some(1));
    // The pipe still holds the bytes that filled it, and nothing of the record.
    let mut held = Vec::new();
    reader
        .read_to_end(&mut held)
        .assured("the pipe drains once every writer is gone");
    assert!(!String::from_utf8_lossy(&held).contains(RECORD));
}

/// Fills `writer`'s pipe until a write would block, and hands it back blocking again.
fn fill(writer: std::io::PipeWriter) -> OwnedFd {
    use std::os::fd::AsRawFd as _;
    let writer = OwnedFd::from(writer);
    let descriptor = writer.as_raw_fd();
    // SAFETY: `descriptor` is the open pipe `writer` owns for the whole function.
    let flags = unsafe { libc::fcntl(descriptor, libc::F_GETFL) };
    assert!(flags >= 0, "a pipe has status flags");
    // SAFETY: as above; the flags are the pipe's own with O_NONBLOCK added.
    let set = unsafe { libc::fcntl(descriptor, libc::F_SETFL, flags | libc::O_NONBLOCK) };
    assert_eq!(set, 0, "a pipe accepts non-blocking writes");
    let bytes = [b'x'; 4096];
    loop {
        // SAFETY: `bytes` is a live buffer of its length, and `descriptor` is open.
        let written = unsafe { libc::write(descriptor, bytes.as_ptr().cast(), bytes.len()) };
        if written < 0 {
            let error = std::io::Error::last_os_error();
            match error.kind() {
                std::io::ErrorKind::Interrupted => continue,
                std::io::ErrorKind::WouldBlock => break,
                _ => panic!("the test could not fill its pipe: {error}"),
            }
        }
    }
    // SAFETY: as above; the pipe's own flags, blocking again.
    let set = unsafe { libc::fcntl(descriptor, libc::F_SETFL, flags) };
    assert_eq!(set, 0, "a pipe accepts blocking writes again");
    writer
}
