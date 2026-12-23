//! The process's panic endpoint: once an executable installs it, a panic on any thread of the
//! process writes one record to standard error and ends the process with status 1, before anything
//! unwinds.
//!
//! A panic is a defect in the process's own code, and the code that panicked may have left shared
//! state half changed. Nothing below the process's top level may contain it: not a runtime that
//! would end only the task, not a pool that would replace its thread, not a caller awaiting the
//! work. Each executable installs this endpoint itself, early in `main`. A library never installs
//! it for the process that loads it.
//!
//! The endpoint is the process's panic hook, which runs on the panicking thread before the panic
//! unwinds. It claims the process's one report, wakes the watchdog thread [`install`] started,
//! writes its record with no allocation, lock or log call, and exits without running exit
//! handlers, which could block on a full pipe. A second panic, on another thread or inside the
//! report, parks until the first one's exit, and a panic inside the hook itself aborts. The
//! watchdog exits after [`RECORD_BUDGET`] when the write blocks, as it does on a full log pipe.
//!
//! The record names the panic's thread and location. It shows the panic's message only when the
//! source fixed it, as `panic!("text")` does: a message formatted at run time can carry any value,
//! so it is withheld.
//!
//! Only ordinary and diagnostic builds have it: a model checker or a simulator reports a panic as
//! the failure of the run it explores, and no product binary builds in their modes.

use std::{
    io,
    panic::PanicHookInfo,
    sync::{
        OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    thread::Thread,
    time::Duration,
};

/// How long the watchdog lets the panicking thread write its record before it ends the process
/// itself.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "a panic's record gets one bounded scheduling turn before the forced exit"
    )
)]
pub const RECORD_BUDGET: Duration = Duration::from_millis(25);

/// The record's room. A longer message or location is cut, and the record still ends with its
/// status.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the panic record is built in one fixed buffer on the panicking thread's stack, \
                  since the hook may not allocate"
    )
)]
const RECORD_BYTES: usize = 1024;

/// What the record ends with, kept out of the room the fields may fill.
const STATUS: &str = " status=1\n";

/// Set once, by the first panic to reach the endpoint.
static REPORTING: AtomicBool = AtomicBool::new(false);
/// Set by the first panic before it wakes the watchdog.
static DUE: AtomicBool = AtomicBool::new(false);
/// The watchdog thread, started by [`install`].
static WATCHDOG: OnceLock<Thread> = OnceLock::new();

/// Installs the panic endpoint for this process: starts its watchdog thread and makes it the
/// process's panic hook. An executable calls it once, before anything that could panic; a second
/// call keeps the endpoint already installed.
///
/// Fails only when the operating system refuses the watchdog thread, and then installs nothing.
#[cfg_attr(
    nervix_lint,
    nervix::panic_boundary(
        process,
        reason = "the executable's endpoint reports a panic once and ends the process before it \
                  unwinds"
    )
)]
pub fn install() -> io::Result<()> {
    if WATCHDOG.get().is_some() {
        return Ok(());
    }
    let watchdog = std::thread::Builder::new()
        .name("nervix-panic-watchdog".to_string())
        .spawn(watch)?;
    if WATCHDOG.set(watchdog.thread().clone()).is_err() {
        // A concurrent installation won; its watchdog serves the process, and this one parks.
        return Ok(());
    }
    std::panic::set_hook(Box::new(report_and_exit));
    Ok(())
}

/// The watchdog's whole life: wait without a lock until a panic is due, give its record
/// [`RECORD_BUDGET`], then end the process.
fn watch() {
    while !DUE.load(Ordering::Acquire) {
        std::thread::park();
    }
    #[cfg_attr(
        nervix_lint,
        nervix::timer(
            deadline,
            reason = "bounds how long a panic's record may take to write before the forced exit"
        )
    )]
    std::thread::sleep(RECORD_BUDGET);
    exit_with_failure();
}

fn report_and_exit(panic: &PanicHookInfo<'_>) {
    if REPORTING.swap(true, Ordering::AcqRel) {
        // The first panic's report ends the process, this thread with it.
        loop {
            std::thread::park();
        }
    }
    DUE.store(true, Ordering::Release);
    if let Some(watchdog) = WATCHDOG.get() {
        watchdog.unpark();
    }
    let mut record = Record::new();
    record.push("fatal failure requires immediate process exit: cause=native panic thread=");
    let current = std::thread::current();
    record.push(current.name().unwrap_or("unnamed"));
    record.push(" location=");
    match panic.location() {
        Some(location) => {
            record.push(location.file());
            record.push(":");
            record.push_number(location.line());
            record.push(":");
            record.push_number(location.column());
        }
        None => record.push("unknown"),
    }
    record.push(" message=");
    match panic.payload().downcast_ref::<&'static str>() {
        Some(message) => record.push_quoted(message),
        None => record.push("withheld"),
    }
    record.write_to_standard_error();
    exit_with_failure();
}

fn exit_with_failure() -> ! {
    // SAFETY: `_exit` ends the process without running exit handlers or touching any state this
    // process holds; it is safe to call from any thread at any time.
    unsafe { libc::_exit(libc::EXIT_FAILURE) }
}

/// One record, built on the panicking thread's stack.
struct Record {
    bytes: [u8; RECORD_BYTES],
    length: usize,
}

impl Record {
    fn new() -> Self {
        Self {
            bytes: [0; RECORD_BYTES],
            length: 0,
        }
    }

    /// The room the fields may still fill, leaving the status's.
    fn room(&self) -> usize {
        let fields = crate::expect_lint!(
            nervix::clamped_arithmetic,
            "the status is shorter than the record, so the fields keep the rest of its room",
            RECORD_BYTES.saturating_sub(STATUS.len())
        );
        crate::expect_lint!(
            nervix::clamped_arithmetic,
            "a record whose fields fill their room has none left, and pushing stops",
            fields.saturating_sub(self.length)
        )
    }

    /// Appends `text`, cut at a character boundary when the record is full.
    fn push(&mut self, text: &str) {
        for character in text.chars() {
            if !self.push_char(character) {
                return;
            }
        }
    }

    /// Appends one character if it fits, and says whether it did.
    fn push_char(&mut self, character: char) -> bool {
        let mut encoded = [0; 4];
        let encoded = character.encode_utf8(&mut encoded).as_bytes();
        if encoded.len() > self.room() {
            return false;
        }
        let end = self.length + encoded.len();
        self.bytes[self.length..end].copy_from_slice(encoded);
        self.length = end;
        true
    }

    /// Appends `text` quoted, with the escapes Rust's debug formatting of a string uses.
    fn push_quoted(&mut self, text: &str) {
        self.push("\"");
        for character in text.escape_debug() {
            if !self.push_char(character) {
                return;
            }
        }
        self.push("\"");
    }

    fn push_number(&mut self, number: u32) {
        let mut digits = [0_u8; 10];
        let mut remaining = number;
        let mut start = digits.len();
        loop {
            start -= 1;
            // A digit is the remainder of a division by ten.
            digits[start] = b'0' + u8::try_from(remaining % 10).unwrap_or(0);
            remaining /= 10;
            if remaining == 0 {
                break;
            }
        }
        for digit in &digits[start..] {
            self.push_char(char::from(*digit));
        }
    }

    /// Writes the record and its status to standard error, retrying an interrupted or partial
    /// write. A failed write leaves the exit to the caller.
    fn write_to_standard_error(mut self) {
        for byte in STATUS.bytes() {
            self.bytes[self.length] = byte;
            self.length += 1;
        }
        let mut written = 0;
        while written < self.length {
            let remaining = &self.bytes[written..self.length];
            // SAFETY: `remaining` is a live, initialized buffer of `remaining.len()` bytes, and the
            // standard error descriptor stays open until the process exits.
            let result = unsafe {
                libc::write(
                    libc::STDERR_FILENO,
                    remaining.as_ptr().cast(),
                    remaining.len(),
                )
            };
            match usize::try_from(result) {
                Ok(0) => return,
                Ok(count) => written += count,
                Err(_) if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted => {}
                Err(_) => return,
            }
        }
    }
}
