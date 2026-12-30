//! A session a Python host holds, the commands it prepares and runs, and what became of them.
//!
//! Layer: edges.
//! - **Owns.** Opening a session with the connection options a host passes, preparing and
//!   executing commands, waiting for subscription and domain clock events and for server notices,
//!   reading the clock of a followed domain, completion pages, opening producers and consumers,
//!   and reading a command's outcome, diagnostics, upload failure, subscription, backup archive
//!   and restore report.
//! - **Depends on.** The host session runtime's session, outcome and completion page, the
//!   cancellation token, and the event, clock, notice, schema and endpoint classes it returns.
//! - **Must not know.** How the session reaches its server, retries or recovers; the Rust client
//!   decides all of it through the host session runtime.
//!
//! Every call that waits releases the GIL for as long as it waits, so another Python thread runs
//! meanwhile and may cancel it through its token.
//!
//! A session is a context manager. Leaving its `with` block releases the host's share of it, as
//! collecting it does; a call another thread is in keeps its own share until it returns, so the
//! release never waits for it, and every later call raises `ClosedError`.

use std::{
    num::{NonZeroU32, NonZeroUsize},
    time::Duration,
};

use nervix_client_core::{CommandExecutionReference, ConnectOptions, DomainName, SourceSpan};
use nervix_client_host as host;
use pyo3::{prelude::*, pybacked::PyBackedBytes};
use url::Url;

use crate::{
    clock::{ClockEvent, DomainClock},
    endpoint::{Consumer, Producer},
    enums::{CompletionKind, CompletionStatus, Disposition, Tls, UploadFailure},
    errors,
    event::{Event, Subscription},
    notice::Notice,
    schema::{Fields, Schema},
};

/// A cancellation token, with the deadline it expires at when it has one.
///
/// A token is triggered from any thread, and every call it was passed to returns with
/// `CancelledError`, or with `DeadlineError` once its deadline passes. Cancelling a wait never
/// rolls back admitted work.
#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct Cancel {
    cancel: host::Cancel,
}

impl Cancel {
    pub(crate) fn token(&self) -> &host::Cancel {
        &self.cancel
    }
}

/// The token a call takes, borrowed from the Python object the host passed.
pub(crate) fn token<'a>(cancel: Option<&'a PyRef<'_, Cancel>>) -> Option<&'a host::Cancel> {
    cancel.map(|cancel| cancel.token())
}

/// A duration a host passed in seconds.
pub(crate) fn seconds(py: Python<'_>, argument: &'static str, seconds: f64) -> PyResult<Duration> {
    match Duration::try_from_secs_f64(seconds) {
        Ok(duration) => Ok(duration),
        Err(error) => Err(errors::invalid_argument(
            py,
            argument,
            &format!("must be a finite number of seconds that is not negative: {error}"),
        )),
    }
}

#[pymethods]
impl Cancel {
    /// A token, which also expires `deadline` seconds from now when it is given: from one
    /// millisecond through one day, the deadlines the Rust client accepts.
    #[new]
    #[pyo3(signature = (*, deadline = None))]
    fn new(py: Python<'_>, deadline: Option<f64>) -> PyResult<Self> {
        crate::errors::guarded(None, || {
            let Some(deadline) = deadline else {
                return Ok(Self {
                    cancel: host::Cancel::default(),
                });
            };
            let deadline = seconds(py, "deadline", deadline)?;
            match host::Cancel::with_deadline(deadline) {
                Ok(cancel) => Ok(Self { cancel }),
                Err(failure) => Err(errors::raise(py, failure)),
            }
        })
    }

    /// Makes every call waiting on the token, now or later, return `CancelledError`.
    fn trigger(&self) -> PyResult<()> {
        crate::errors::guarded_value(None, || {
            self.cancel.trigger();
        })
    }
}

/// An open session.
///
/// It is released when its `with` block ends or Python collects it; its producers, consumers and
/// deliveries keep it running until they are released too.
#[pyclass(module = "nervix_client", weakref)]
pub(crate) struct Session {
    /// The host's share of the session, until its `with` block releases it.
    session: Option<host::Session>,
}

/// One command, with the durable execution identity it keeps across every attempt.
#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct Execution {
    execution: host::Execution,
}

#[pymethods]
impl Execution {
    /// The command's durable execution reference.
    #[getter]
    fn reference(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.execution.reference())
    }
}

/// The connection options a host passed, as the Rust client takes them.
struct Connection<'a> {
    username: Option<&'a str>,
    password: Option<&'a str>,
    tls: Option<Tls>,
    ca_certificate: Option<PyBackedBytes>,
    seeds: Vec<String>,
    connect_timeout: Option<f64>,
    request_timeout: Option<f64>,
    retry_timeout: Option<f64>,
    backup_wait_timeout: Option<f64>,
    keepalive_interval: Option<f64>,
    keepalive_timeout: Option<f64>,
    stream_window_bytes: Option<i64>,
    connection_window_bytes: Option<i64>,
    transport: TransportLimits,
}

/// The connection's HTTP/2 and connector limits a host passed: the call queue, the header list
/// and send buffer in bytes, the reset-stream counts and duration, the data frame budget in
/// thousandths of the connection window, the empty DATA frame count and the connection attempt
/// delay in seconds.
struct TransportLimits {
    call_queue_capacity: Option<i64>,
    header_list_bytes: Option<i64>,
    send_buffer_bytes: Option<i64>,
    max_error_reset_streams: Option<i64>,
    remembered_reset_streams: Option<i64>,
    reset_stream_duration: Option<f64>,
    data_frame_budget_permille: Option<i64>,
    max_empty_data_frames: Option<i64>,
    connection_attempt_delay: Option<f64>,
}

impl TransportLimits {
    /// `options` with every limit the host passed; the Rust client's default for every other.
    fn apply(self, py: Python<'_>, mut options: ConnectOptions) -> PyResult<ConnectOptions> {
        if let Some(capacity) = self.call_queue_capacity {
            options.call_queue_capacity = queue(py, "call_queue_capacity", capacity)?;
        }
        if let Some(bytes) = self.header_list_bytes {
            options.header_list_bytes = byte_bound(py, "header_list_bytes", bytes)?;
        }
        if let Some(bytes) = self.send_buffer_bytes {
            options.send_buffer_bytes = byte_bound(py, "send_buffer_bytes", bytes)?;
        }
        if let Some(streams) = self.max_error_reset_streams {
            options.max_error_reset_streams =
                streams_count(py, "max_error_reset_streams", streams)?;
        }
        if let Some(streams) = self.remembered_reset_streams {
            options.remembered_reset_streams =
                streams_count(py, "remembered_reset_streams", streams)?;
        }
        if let Some(duration) = self.reset_stream_duration {
            options.reset_stream_duration = seconds(py, "reset_stream_duration", duration)?;
        }
        if let Some(thousandths) = self.data_frame_budget_permille {
            options.data_frame_budget_permille =
                permille(py, "data_frame_budget_permille", thousandths)?;
        }
        if let Some(frames) = self.max_empty_data_frames {
            options.max_empty_data_frames = frames_count(py, "max_empty_data_frames", frames)?;
        }
        if let Some(delay) = self.connection_attempt_delay {
            options.connection_attempt_delay = seconds(py, "connection_attempt_delay", delay)?;
        }
        Ok(options)
    }
}

impl Connection<'_> {
    /// The Rust client's options: its own default for every option the host left out.
    fn options(self, py: Python<'_>) -> PyResult<ConnectOptions> {
        let mut options = ConnectOptions::default();
        match (self.username, self.password) {
            (Some(username), Some(password)) => {
                options = options.with_basic_auth(username, password);
            }
            (None, None) => {}
            (Some(_), None) | (None, Some(_)) => {
                return Err(errors::invalid_argument(
                    py,
                    "username",
                    "and `password` must both be present or both be absent",
                ));
            }
        }
        if let Some(tls) = self.tls {
            options.tls_requirement = Some(tls.into());
        }
        if let Some(pem) = self.ca_certificate {
            options.ca_certificate_pem = Some(pem.to_vec());
        }
        let mut seeds = Vec::with_capacity(self.seeds.len());
        for seed in &self.seeds {
            match Url::parse(seed) {
                Ok(url) => seeds.push(url),
                Err(error) => {
                    return Err(errors::invalid_argument(
                        py,
                        "seeds",
                        &format!("holds '{seed}', which is not a URL: {error}"),
                    ));
                }
            }
        }
        options.seed_servers = seeds;
        if let Some(timeout) = self.connect_timeout {
            options.connect_timeout = seconds(py, "connect_timeout", timeout)?;
        }
        if let Some(timeout) = self.request_timeout {
            options.request_timeout = seconds(py, "request_timeout", timeout)?;
        }
        if let Some(timeout) = self.retry_timeout {
            options.retry_timeout = seconds(py, "retry_timeout", timeout)?;
        }
        if let Some(timeout) = self.backup_wait_timeout {
            options.backup_wait_timeout = seconds(py, "backup_wait_timeout", timeout)?;
        }
        if let Some(interval) = self.keepalive_interval {
            options.keepalive_interval = seconds(py, "keepalive_interval", interval)?;
        }
        if let Some(timeout) = self.keepalive_timeout {
            options.keepalive_timeout = seconds(py, "keepalive_timeout", timeout)?;
        }
        if let Some(bytes) = self.stream_window_bytes {
            options.stream_window_bytes = byte_bound(py, "stream_window_bytes", bytes)?;
        }
        if let Some(bytes) = self.connection_window_bytes {
            options.connection_window_bytes = byte_bound(py, "connection_window_bytes", bytes)?;
        }
        self.transport.apply(py, options)
    }
}

/// A byte bound a host passed: a receive window, header list or send buffer.
fn byte_bound(py: Python<'_>, argument: &'static str, bytes: i64) -> PyResult<NonZeroU32> {
    host::Session::byte_bound(argument, bytes).map_err(|failure| errors::raise(py, failure))
}

/// A count of HTTP/2 streams a host passed.
fn streams_count(py: Python<'_>, argument: &'static str, streams: i64) -> PyResult<NonZeroU32> {
    host::Session::stream_count(argument, streams).map_err(|failure| errors::raise(py, failure))
}

/// A count of HTTP/2 frames a host passed.
fn frames_count(py: Python<'_>, argument: &'static str, frames: i64) -> PyResult<NonZeroU32> {
    host::Session::frame_count(argument, frames).map_err(|failure| errors::raise(py, failure))
}

/// A share in thousandths a host passed.
fn permille(py: Python<'_>, argument: &'static str, thousandths: i64) -> PyResult<NonZeroU32> {
    host::Session::permille(argument, thousandths).map_err(|failure| errors::raise(py, failure))
}

/// A queue capacity a host passed.
fn queue(py: Python<'_>, argument: &'static str, capacity: i64) -> PyResult<NonZeroUsize> {
    host::Session::queue_capacity(argument, capacity).map_err(|failure| errors::raise(py, failure))
}

impl Session {
    /// The session a call on the session is made on, until its `with` block releases it.
    pub(crate) fn boundary(&self) -> Option<host::SessionBoundary> {
        self.session.as_ref().map(host::Session::boundary)
    }

    /// The session a call on the session is made on, while no other call holds it mutably; that
    /// call reports the conflict itself.
    fn boundary_of(slf: &Bound<'_, Self>) -> Option<host::SessionBoundary> {
        match slf.try_borrow() {
            Ok(held) => held.boundary(),
            Err(_held_mutably) => None,
        }
    }

    /// The session a call runs on, as a share of its own: a `with` block another thread leaves
    /// while the call waits releases the object without waiting for the call.
    fn held(slf: &Bound<'_, Self>) -> PyResult<host::Session> {
        let session = slf.try_borrow()?;
        match &session.session {
            Some(held) => Ok(held.clone()),
            None => Err(errors::released(slf.py(), "session")),
        }
    }
}

#[pymethods]
impl Session {
    /// Opens a session on `server`, blocking until it is open.
    ///
    /// Every option the host leaves out takes the Rust client's default. `seeds` are further
    /// servers the session may reach, the timeouts, keepalive values, reset-stream duration and
    /// connection attempt delay are in seconds, the receive windows, header list and send buffer
    /// in bytes, and the data frame budget in thousandths of the connection window.
    #[new]
    #[pyo3(signature = (
        server,
        *,
        domain = None,
        username = None,
        password = None,
        tls = None,
        ca_certificate = None,
        seeds = Vec::new(),
        connect_timeout = None,
        request_timeout = None,
        retry_timeout = None,
        backup_wait_timeout = None,
        keepalive_interval = None,
        keepalive_timeout = None,
        stream_window_bytes = None,
        connection_window_bytes = None,
        call_queue_capacity = None,
        header_list_bytes = None,
        send_buffer_bytes = None,
        max_error_reset_streams = None,
        remembered_reset_streams = None,
        reset_stream_duration = None,
        data_frame_budget_permille = None,
        max_empty_data_frames = None,
        connection_attempt_delay = None,
        cancel = None,
    ))]
    #[expect(
        clippy::too_many_arguments,
        reason = "a Python constructor takes every connection option as its own keyword"
    )]
    fn connect(
        py: Python<'_>,
        server: &str,
        domain: Option<&str>,
        username: Option<&str>,
        password: Option<&str>,
        tls: Option<Tls>,
        ca_certificate: Option<PyBackedBytes>,
        seeds: Vec<String>,
        connect_timeout: Option<f64>,
        request_timeout: Option<f64>,
        retry_timeout: Option<f64>,
        backup_wait_timeout: Option<f64>,
        keepalive_interval: Option<f64>,
        keepalive_timeout: Option<f64>,
        stream_window_bytes: Option<i64>,
        connection_window_bytes: Option<i64>,
        call_queue_capacity: Option<i64>,
        header_list_bytes: Option<i64>,
        send_buffer_bytes: Option<i64>,
        max_error_reset_streams: Option<i64>,
        remembered_reset_streams: Option<i64>,
        reset_stream_duration: Option<f64>,
        data_frame_budget_permille: Option<i64>,
        max_empty_data_frames: Option<i64>,
        connection_attempt_delay: Option<f64>,
        cancel: Option<PyRef<'_, Cancel>>,
    ) -> PyResult<Self> {
        crate::errors::guarded(None, || {
            let connection = Connection {
                username,
                password,
                tls,
                ca_certificate,
                seeds,
                connect_timeout,
                request_timeout,
                retry_timeout,
                backup_wait_timeout,
                keepalive_interval,
                keepalive_timeout,
                stream_window_bytes,
                connection_window_bytes,
                transport: TransportLimits {
                    call_queue_capacity,
                    header_list_bytes,
                    send_buffer_bytes,
                    max_error_reset_streams,
                    remembered_reset_streams,
                    reset_stream_duration,
                    data_frame_budget_permille,
                    max_empty_data_frames,
                    connection_attempt_delay,
                },
            };
            let options = connection.options(py)?;
            let cancel = token(cancel.as_ref());
            let connected = py.detach(|| host::Session::connect(server, domain, options, cancel));
            match connected {
                Ok(session) => Ok(Self {
                    session: Some(session),
                }),
                Err(failure) => Err(errors::raise(py, failure)),
            }
        })
    }

    /// The session itself, which leaving the block releases.
    fn __enter__(slf: Bound<'_, Self>) -> PyResult<Bound<'_, Self>> {
        crate::errors::guarded(Self::boundary_of(&slf), || {
            Self::held(&slf)?;
            Ok(slf)
        })
    }

    /// Releases the host's share of the session. The session ends once every producer, consumer
    /// and delivery opened on it is released too. An exception raised in the block is never
    /// suppressed.
    fn __exit__(
        &mut self,
        _exception_type: &Bound<'_, PyAny>,
        _exception: &Bound<'_, PyAny>,
        _traceback: &Bound<'_, PyAny>,
    ) -> PyResult<bool> {
        crate::errors::guarded_value(self.boundary(), || {
            self.session = None;
            false
        })
    }

    /// Captures `query` and a fresh execution identity before anything is sent.
    #[pyo3(signature = (query, *, cancel = None))]
    fn prepare(
        slf: &Bound<'_, Self>,
        query: &str,
        cancel: Option<PyRef<'_, Cancel>>,
    ) -> PyResult<Execution> {
        crate::errors::guarded(None, || {
            let py = slf.py();
            let session = Self::held(slf)?;
            let cancel = token(cancel.as_ref());
            let prepared = py.detach(|| session.prepare(query, cancel));
            match prepared {
                Ok(execution) => Ok(Execution { execution }),
                Err(failure) => Err(errors::raise(py, failure)),
            }
        })
    }

    /// Runs a prepared command. A failure that leaves its outcome open names its execution
    /// reference, and running the same execution again recovers that outcome instead of running
    /// the command twice.
    #[pyo3(signature = (execution, *, cancel = None))]
    fn execute(
        slf: &Bound<'_, Self>,
        execution: PyRef<'_, Execution>,
        cancel: Option<PyRef<'_, Cancel>>,
    ) -> PyResult<Outcome> {
        crate::errors::guarded(None, || {
            let py = slf.py();
            let session = Self::held(slf)?;
            let cancel = token(cancel.as_ref());
            let execution = &execution.execution;
            let executed = py.detach(|| session.execute(execution, cancel));
            match executed {
                Ok(outcome) => Ok(Outcome { outcome }),
                Err(failure) => Err(errors::raise(py, failure)),
            }
        })
    }

    /// Waits for the next event of any subscription the session holds, continuing across a lost
    /// session.
    #[pyo3(signature = (*, cancel = None))]
    fn next_event(slf: &Bound<'_, Self>, cancel: Option<PyRef<'_, Cancel>>) -> PyResult<Event> {
        crate::errors::guarded(Self::boundary_of(slf), || {
            let py = slf.py();
            let session = Self::held(slf)?;
            let cancel = token(cancel.as_ref());
            let waited = py.detach(|| session.next_event(cancel));
            match waited {
                Ok(event) => Ok(Event::new(event)),
                Err(failure) => Err(errors::raise(py, failure)),
            }
        })
    }

    /// Waits for the next event about the domain clocks the session follows.
    #[pyo3(signature = (*, cancel = None))]
    fn next_clock_event(
        slf: &Bound<'_, Self>,
        cancel: Option<PyRef<'_, Cancel>>,
    ) -> PyResult<ClockEvent> {
        crate::errors::guarded(None, || {
            let py = slf.py();
            let session = Self::held(slf)?;
            let cancel = token(cancel.as_ref());
            let waited = py.detach(|| session.next_clock_event(cancel));
            match waited {
                Ok(event) => Ok(ClockEvent::new(event)),
                Err(failure) => Err(errors::raise(py, failure)),
            }
        })
    }

    /// Waits for the next server notice, continuing across a lost session: the notices of a
    /// session end with it, unread ones included, and the notices of the session the client opens
    /// next follow. Notices that arrived faster than they were read raise `EventOverflowError`,
    /// and the next call returns the notices after that gap.
    #[pyo3(signature = (*, cancel = None))]
    fn next_notice(slf: &Bound<'_, Self>, cancel: Option<PyRef<'_, Cancel>>) -> PyResult<Notice> {
        crate::errors::guarded(Self::boundary_of(slf), || {
            let py = slf.py();
            let session = Self::held(slf)?;
            let cancel = token(cancel.as_ref());
            let waited = py.detach(|| session.next_notice(cancel));
            match waited {
                Ok(notice) => Ok(Notice::new(notice)),
                Err(failure) => Err(errors::raise(py, failure)),
            }
        })
    }

    /// The clock of `domain` as the session last received it, or `None` when it follows no clock
    /// of that domain. It reads what the session already holds, so it never waits.
    fn domain_clock(&self, py: Python<'_>, domain: &str) -> PyResult<Option<DomainClock>> {
        crate::errors::guarded(self.boundary(), || {
            let Some(session) = &self.session else {
                return Err(errors::released(py, "session"));
            };
            let domain = match DomainName::try_from(domain) {
                Ok(domain) => domain,
                Err(error) => {
                    return Err(errors::invalid_argument(py, "domain", &error.to_string()));
                }
            };
            let clock = session.domain_clock(&domain);
            match clock {
                Some(clock) => Ok(Some(DomainClock::new(clock))),
                None => Ok(None),
            }
        })
    }

    /// Reads one page of completion candidates for `input` at `cursor` from the session's
    /// current context, continuing an earlier page when `continuation` is given.
    #[pyo3(signature = (input, cursor, page_size, continuation = None, *, cancel = None))]
    fn suggest(
        slf: &Bound<'_, Self>,
        input: &str,
        cursor: usize,
        page_size: u16,
        continuation: Option<&str>,
        cancel: Option<PyRef<'_, Cancel>>,
    ) -> PyResult<Suggestions> {
        crate::errors::guarded(None, || {
            let py = slf.py();
            let session = Self::held(slf)?;
            let cancel = token(cancel.as_ref());
            let suggested =
                py.detach(|| session.suggest_page(input, cursor, page_size, continuation, cancel));
            match suggested {
                Ok(outcome) => Ok(Suggestions {
                    page: host::Suggestions::new(outcome),
                }),
                Err(failure) => Err(errors::raise(py, failure)),
            }
        })
    }

    /// Opens a producer on client ingestor `ingestor` of `domain`, expecting exactly `fields`
    /// and asking for credit of `batches` batches and `bytes` bytes.
    #[pyo3(signature = (domain, ingestor, fields, *, batches, bytes, cancel = None))]
    fn open_ingestor(
        slf: &Bound<'_, Self>,
        domain: &str,
        ingestor: &str,
        fields: PyRef<'_, Fields>,
        batches: u32,
        bytes: u64,
        cancel: Option<PyRef<'_, Cancel>>,
    ) -> PyResult<Producer> {
        crate::errors::guarded(None, || {
            let session = Self::held(slf)?;
            Producer::open(
                slf.py(),
                &session,
                domain,
                ingestor,
                &fields,
                batches,
                bytes,
                token(cancel.as_ref()),
            )
        })
    }

    /// Opens a consumer on client emitter `emitter` of `domain`, expecting exactly `fields` and
    /// asking for credit of `batches` batches and `bytes` bytes.
    #[pyo3(signature = (domain, emitter, fields, *, batches, bytes, cancel = None))]
    fn subscribe_emitter(
        slf: &Bound<'_, Self>,
        domain: &str,
        emitter: &str,
        fields: PyRef<'_, Fields>,
        batches: u32,
        bytes: u64,
        cancel: Option<PyRef<'_, Cancel>>,
    ) -> PyResult<Consumer> {
        crate::errors::guarded(None, || {
            let session = Self::held(slf)?;
            Consumer::open(
                slf.py(),
                &session,
                domain,
                emitter,
                &fields,
                batches,
                bytes,
                token(cancel.as_ref()),
            )
        })
    }
}

/// What became of a command.
#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct Outcome {
    outcome: host::Outcome,
}

/// One diagnostic of a command, with the span of the source it concerns when it names one.
#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct Diagnostic {
    message: String,
    span: Option<SourceSpan>,
}

#[pymethods]
impl Diagnostic {
    #[getter]
    fn message(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.message.as_str())
    }

    /// The `(start, end)` byte offsets of the source the diagnostic concerns, or `None`.
    #[getter]
    fn span(&self) -> PyResult<Option<(u32, u32)>> {
        crate::errors::guarded_value(None, || {
            let span = self.span?;
            Some((span.start(), span.end()))
        })
    }
}

/// The archive a backup command left to download.
#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct Backup {
    total_bytes: u64,
    digest: [u8; 32],
}

#[pymethods]
impl Backup {
    /// The exact size of the archive.
    #[getter]
    fn total_bytes(&self) -> PyResult<u64> {
        crate::errors::guarded_value(None, || self.total_bytes)
    }

    /// The archive's 32-byte BLAKE3 digest, which the client checked the downloaded archive
    /// against.
    #[getter]
    fn digest(&self) -> PyResult<&[u8]> {
        crate::errors::guarded_value(None, || self.digest.as_slice())
    }
}

/// What a restore command did, or would do for a dry run.
#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct Restore {
    summary: host::RestoreSummary,
}

#[pymethods]
impl Restore {
    #[getter]
    fn dry_run(&self) -> PyResult<bool> {
        crate::errors::guarded_value(None, || self.summary.dry_run)
    }

    #[getter]
    fn domains(&self) -> PyResult<u64> {
        crate::errors::guarded_value(None, || self.summary.domains)
    }

    #[getter]
    fn resource_versions(&self) -> PyResult<u64> {
        crate::errors::guarded_value(None, || self.summary.resource_versions)
    }

    #[getter]
    fn models(&self) -> PyResult<u64> {
        crate::errors::guarded_value(None, || self.summary.models)
    }

    /// Whether a step of the restore failed.
    #[getter]
    fn failed(&self) -> PyResult<bool> {
        crate::errors::guarded_value(None, || self.summary.failed)
    }
}

#[pymethods]
impl Outcome {
    #[getter]
    fn node_inspection(&self) -> PyResult<Option<crate::node_inspection::NodeInspection>> {
        crate::errors::guarded_value(None, || {
            self.outcome
                .node_inspection()
                .map(crate::node_inspection::NodeInspection::new)
        })
    }

    #[getter]
    fn user_inspection(&self) -> PyResult<Option<crate::user_inspection::UserInspection>> {
        crate::errors::guarded_value(None, || {
            self.outcome
                .user_inspection()
                .map(crate::user_inspection::UserInspection::new)
        })
    }

    #[getter]
    fn drop_report(&self) -> PyResult<Option<crate::command_reports::DropReport>> {
        crate::errors::guarded_value(None, || {
            self.outcome
                .drop_report()
                .map(crate::command_reports::DropReport::new)
        })
    }

    #[getter]
    fn stop_report(&self) -> PyResult<Option<crate::command_reports::StopReport>> {
        crate::errors::guarded_value(None, || {
            self.outcome
                .stop_report()
                .map(crate::command_reports::StopReport::new)
        })
    }

    /// How the `SYNC` the command ran ended and how far each partition came, whether it completed,
    /// was cancelled or failed, or `None` for another command.
    #[getter]
    fn sync_report(&self) -> PyResult<Option<crate::sync_report::SyncReport>> {
        crate::errors::guarded_value(None, || {
            self.outcome
                .sync_report()
                .map(crate::sync_report::SyncReport::new)
        })
    }

    #[getter]
    fn state_change(&self) -> PyResult<Option<crate::state_change::StateChangeReport>> {
        crate::errors::guarded_value(None, || {
            self.outcome
                .state_change()
                .map(crate::state_change::StateChangeReport::new)
        })
    }

    #[getter]
    fn memory_warnings(&self) -> PyResult<Option<crate::memory_warnings::MemoryWarnings>> {
        crate::errors::guarded_value(None, || {
            self.outcome
                .memory_warnings()
                .map(crate::memory_warnings::MemoryWarnings::new)
        })
    }

    #[getter]
    fn domain_memory(&self) -> PyResult<Option<crate::domain_memory::DomainMemory>> {
        crate::errors::guarded_value(None, || {
            self.outcome
                .domain_memory()
                .map(crate::domain_memory::DomainMemory::new)
        })
    }

    #[getter]
    fn cluster_status(&self) -> PyResult<Option<crate::cluster_status::ClusterStatus>> {
        crate::errors::guarded_value(None, || {
            self.outcome
                .cluster_status()
                .map(crate::cluster_status::ClusterStatus::new)
        })
    }

    #[getter]
    fn entity_labels(&self) -> PyResult<Option<crate::entity_labels::EntityLabelsInspection>> {
        crate::errors::guarded_value(None, || {
            self.outcome
                .entity_labels()
                .map(crate::entity_labels::EntityLabelsInspection::new)
        })
    }

    #[getter]
    fn state_inspection(&self) -> PyResult<Option<crate::inspection::Inspection>> {
        crate::errors::guarded_value(None, || {
            self.outcome
                .state_inspection()
                .map(crate::inspection::Inspection::new)
        })
    }

    #[getter]
    fn disposition(&self) -> PyResult<Disposition> {
        crate::errors::guarded_value(None, || Disposition::from(self.outcome.disposition()))
    }

    /// The typed upload failure, or `None` for a completed upload or another command.
    #[getter]
    fn upload_failure(&self) -> PyResult<Option<UploadFailure>> {
        crate::errors::guarded_value(None, || {
            self.outcome.upload_failure().map(UploadFailure::from)
        })
    }

    #[getter]
    fn message(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.outcome.command().message.as_str())
    }

    /// The command's execution reference, when the server reported one.
    #[getter]
    fn execution_reference(&self) -> PyResult<Option<&str>> {
        crate::errors::guarded_value(None, || {
            let reference: &CommandExecutionReference =
                self.outcome.command().execution_reference.as_ref()?;
            Some(reference.as_str())
        })
    }

    #[getter]
    fn diagnostics(&self) -> PyResult<Vec<Diagnostic>> {
        crate::errors::guarded_value(None, || {
            self.outcome
                .command()
                .diagnostics
                .iter()
                .map(|diagnostic| Diagnostic {
                    message: diagnostic.message.clone(),
                    span: diagnostic.span,
                })
                .collect()
        })
    }

    /// The subscription the command opened, or `None`.
    #[getter]
    fn subscription(&self) -> PyResult<Option<Subscription>> {
        crate::errors::guarded_value(None, || {
            let opened = self.outcome.command().subscription.as_ref()?;
            Some(Subscription::of(&opened.subscription))
        })
    }

    /// The schema of the subscription the command opened, or `None`.
    #[getter]
    fn schema(&self) -> PyResult<Option<Schema>> {
        crate::errors::guarded_value(None, || {
            let schema = self.outcome.opened_schema()?;
            Some(Schema::new(schema.clone()))
        })
    }

    /// The archive a backup command left to download, or `None`.
    #[getter]
    fn backup(&self) -> PyResult<Option<Backup>> {
        crate::errors::guarded_value(None, || {
            let summary = self.outcome.command().backup.as_ref()?;
            Some(Backup {
                total_bytes: summary.total_bytes.get(),
                digest: *summary.digest.as_bytes(),
            })
        })
    }

    /// What a restore command did, or `None`.
    #[getter]
    fn restore(&self) -> PyResult<Option<Restore>> {
        crate::errors::guarded_value(None, || {
            let summary = self.outcome.restore_summary()?;
            Some(Restore { summary })
        })
    }
}

/// One page of completion candidates.
#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct Suggestions {
    page: host::Suggestions,
}

/// One completion candidate, and the edit of the input that applies it.
#[pyclass(frozen, module = "nervix_client")]
pub(crate) struct Suggestion {
    value: String,
    kind: CompletionKind,
    start: u32,
    end: u32,
    replacement: String,
}

#[pymethods]
impl Suggestion {
    #[getter]
    fn value(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.value.as_str())
    }

    #[getter]
    fn kind(&self) -> PyResult<CompletionKind> {
        crate::errors::guarded_value(None, || self.kind)
    }

    /// The `(start, end)` byte offsets of the input the candidate replaces.
    #[getter]
    fn span(&self) -> PyResult<(u32, u32)> {
        crate::errors::guarded_value(None, || (self.start, self.end))
    }

    #[getter]
    fn replacement(&self) -> PyResult<&str> {
        crate::errors::guarded_value(None, || self.replacement.as_str())
    }
}

#[pymethods]
impl Suggestions {
    #[getter]
    fn status(&self) -> PyResult<CompletionStatus> {
        crate::errors::guarded_value(None, || {
            CompletionStatus::from(host::CompletionStatus::from(self.page.outcome().status))
        })
    }

    #[getter]
    fn suggestions(&self) -> PyResult<Vec<Suggestion>> {
        crate::errors::guarded_value(None, || {
            self.page
                .outcome()
                .suggestions
                .iter()
                .map(|suggestion| Suggestion {
                    value: suggestion.value.clone(),
                    kind: CompletionKind::from(host::CompletionKind::from(suggestion.kind)),
                    start: suggestion.edit.start,
                    end: suggestion.edit.end,
                    replacement: suggestion.edit.replacement.clone(),
                })
                .collect()
        })
    }

    /// The token that continues with the next page, or `None` on the last page.
    #[getter]
    fn continuation(&self) -> PyResult<Option<&str>> {
        crate::errors::guarded_value(None, || self.page.outcome().continuation.as_deref())
    }
}

/// Adds the session, command, outcome and completion classes to the module.
pub(crate) fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<Cancel>()?;
    module.add_class::<Session>()?;
    module.add_class::<Execution>()?;
    module.add_class::<Outcome>()?;
    module.add_class::<Diagnostic>()?;
    module.add_class::<Backup>()?;
    module.add_class::<Restore>()?;
    module.add_class::<Suggestions>()?;
    module.add_class::<Suggestion>()?;
    Ok(())
}
