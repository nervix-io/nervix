//! Ruby sessions, prepared commands, outcomes and completion pages.
//!
//! Layer: edges.
//! - **Owns.** Connection options, Ruby cancellation and command objects, and released-GVL waits.
//! - **Depends on.** The host session runtime, typed outcomes and magnus keyword conversion.
//! - **Must not know.** Server state, routing, request correlation or recovery decisions.

use std::{
    cell::RefCell,
    num::{NonZeroU32, NonZeroUsize},
    time::Duration,
};

use magnus::{
    DataTypeFunctions, Error, RArray, RHash, RModule, RString, Ruby, TypedData, Value, function,
    method,
    prelude::*,
    scan_args::{get_kwargs, scan_args},
    typed_data::Obj,
};
use meticulous::ResultExt as _;
use nervix_client_core::{ConnectOptions, DomainName, SourceSpan, TlsRequirement};
use nervix_client_host as host;
use nervix_primitives::sync::Arc;
use url::Url;

use crate::{
    clocks::{ClockEvent, DomainClock},
    enums, errors, gvl,
    notices::Notice,
    schema::Schema,
    subscriptions::{Event, Subscription},
    values,
};

pub(crate) fn seconds(argument: &'static str, value: f64) -> Result<Duration, Error> {
    Duration::try_from_secs_f64(value).map_err(|error| {
        errors::invalid(
            argument,
            &format!("must be finite non-negative seconds: {error}"),
        )
    })
}

/// A byte bound a host passed: a receive window, header list or send buffer.
fn byte_bound(argument: &'static str, bytes: i64) -> Result<NonZeroU32, Error> {
    host::Session::byte_bound(argument, bytes).map_err(errors::raise)
}

/// A count of HTTP/2 streams a host passed.
fn stream_count(argument: &'static str, streams: i64) -> Result<NonZeroU32, Error> {
    host::Session::stream_count(argument, streams).map_err(errors::raise)
}

/// A count of HTTP/2 frames a host passed.
fn frame_count(argument: &'static str, frames: i64) -> Result<NonZeroU32, Error> {
    host::Session::frame_count(argument, frames).map_err(errors::raise)
}

/// A share in thousandths a host passed.
fn permille(argument: &'static str, thousandths: i64) -> Result<NonZeroU32, Error> {
    host::Session::permille(argument, thousandths).map_err(errors::raise)
}

/// A queue capacity a host passed.
fn queue_capacity(argument: &'static str, capacity: i64) -> Result<NonZeroUsize, Error> {
    host::Session::queue_capacity(argument, capacity).map_err(errors::raise)
}

#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::Cancel", free_immediately)]
pub(crate) struct Cancel {
    cancel: host::Cancel,
}

impl Cancel {
    fn new(args: &[Value]) -> Result<Self, Error> {
        crate::errors::guarded(None, || {
            let args = scan_args::<(), (), (), (), RHash, ()>(args)?;
            let kwargs =
                get_kwargs::<_, (), (Option<Option<f64>>,), ()>(args.keywords, &[], &["deadline"])?;
            let deadline = kwargs.optional.0.flatten();
            let cancel = match deadline {
                Some(deadline) => host::Cancel::with_deadline(seconds("deadline", deadline)?)
                    .map_err(errors::raise)?,
                None => host::Cancel::default(),
            };
            Ok(Self { cancel })
        })
    }
    fn trigger(&self) -> Result<(), Error> {
        crate::errors::guarded_value(None, || {
            self.cancel.trigger();
        })
    }
    pub(crate) fn child(&self) -> host::Cancel {
        // Finish every borrow into Ruby-owned typed data before releasing the GVL. The call
        // keeps this native child even if an ephemeral keyword token becomes collectible.
        self.cancel.child()
    }
    pub(crate) fn keyword(keywords: RHash) -> Result<Option<host::Cancel>, Error> {
        let kwargs =
            get_kwargs::<_, (), (Option<Option<Obj<Self>>>,), ()>(keywords, &[], &["cancel"])?;
        Ok(kwargs.optional.0.flatten().map(|cancel| cancel.child()))
    }
}

#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::Execution", free_immediately)]
pub(crate) struct Execution {
    // A released-GVL call holds a second native owner until the execution attempt returns.
    execution: Arc<host::Execution>,
}

impl Execution {
    fn reference(&self) -> Result<&str, Error> {
        crate::errors::guarded_value(None, || self.execution.reference())
    }
}

struct Connection {
    server: String,
    domain: Option<String>,
    options: ConnectOptions,
    cancel: Option<host::Cancel>,
}

/// The keywords naming who connects and where: credentials, TLS and the servers to reach.
struct ConnectAccess {
    username: Option<String>,
    password: Option<String>,
    tls: Option<i32>,
    ca_certificate: Option<RString>,
    seeds: Option<Vec<String>>,
}

impl ConnectAccess {
    fn apply(self, options: ConnectOptions) -> Result<ConnectOptions, Error> {
        let mut options = match (self.username, self.password) {
            (Some(username), Some(password)) => options.with_basic_auth(username, password),
            (None, None) => options,
            _ => {
                return Err(errors::invalid(
                    "username",
                    "and password must both be supplied or both be absent",
                ));
            }
        };
        if let Some(tls) = self.tls {
            let requirement = match tls {
                1 => TlsRequirement::Preferred,
                2 => TlsRequirement::Required,
                _ => {
                    return Err(errors::invalid(
                        "tls",
                        "must be Tls::PREFERRED or Tls::REQUIRED",
                    ));
                }
            };
            options.tls_requirement = Some(requirement);
        }
        if let Some(certificate) = self.ca_certificate {
            options.ca_certificate_pem = Some(values::bytes(certificate));
        }
        if let Some(seeds) = self.seeds {
            let mut parsed = Vec::with_capacity(seeds.len());
            for seed in seeds {
                let seed = Url::parse(&seed).map_err(|error| {
                    errors::invalid("seeds", &format!("contains an invalid URL: {error}"))
                })?;
                parsed.push(seed);
            }
            options.seed_servers = parsed;
        }
        Ok(options)
    }
}

/// The keywords bounding the connection: its deadlines in seconds, its keepalive and its receive
/// windows in bytes.
struct ConnectLimits {
    connect_timeout: Option<f64>,
    request_timeout: Option<f64>,
    retry_timeout: Option<f64>,
    backup_wait_timeout: Option<f64>,
    keepalive_interval: Option<f64>,
    keepalive_timeout: Option<f64>,
    stream_window_bytes: Option<i64>,
    connection_window_bytes: Option<i64>,
}

impl ConnectLimits {
    fn apply(self, mut options: ConnectOptions) -> Result<ConnectOptions, Error> {
        if let Some(timeout) = self.connect_timeout {
            options.connect_timeout = seconds("connect_timeout", timeout)?;
        }
        if let Some(timeout) = self.request_timeout {
            options.request_timeout = seconds("request_timeout", timeout)?;
        }
        if let Some(timeout) = self.retry_timeout {
            options.retry_timeout = seconds("retry_timeout", timeout)?;
        }
        if let Some(timeout) = self.backup_wait_timeout {
            options.backup_wait_timeout = seconds("backup_wait_timeout", timeout)?;
        }
        if let Some(interval) = self.keepalive_interval {
            options.keepalive_interval = seconds("keepalive_interval", interval)?;
        }
        if let Some(timeout) = self.keepalive_timeout {
            options.keepalive_timeout = seconds("keepalive_timeout", timeout)?;
        }
        if let Some(bytes) = self.stream_window_bytes {
            options.stream_window_bytes = byte_bound("stream_window_bytes", bytes)?;
        }
        if let Some(bytes) = self.connection_window_bytes {
            options.connection_window_bytes = byte_bound("connection_window_bytes", bytes)?;
        }
        Ok(options)
    }
}

/// The keywords naming the connection's HTTP/2 and connector limits: the call queue, the header
/// list and send buffer in bytes, the reset-stream counts and duration, the data frame budget in
/// thousandths of the connection window, the empty DATA frame count and the connection attempt
/// delay in seconds.
struct ConnectTransport {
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

impl ConnectTransport {
    fn apply(self, mut options: ConnectOptions) -> Result<ConnectOptions, Error> {
        if let Some(capacity) = self.call_queue_capacity {
            options.call_queue_capacity = queue_capacity("call_queue_capacity", capacity)?;
        }
        if let Some(bytes) = self.header_list_bytes {
            options.header_list_bytes = byte_bound("header_list_bytes", bytes)?;
        }
        if let Some(bytes) = self.send_buffer_bytes {
            options.send_buffer_bytes = byte_bound("send_buffer_bytes", bytes)?;
        }
        if let Some(streams) = self.max_error_reset_streams {
            options.max_error_reset_streams = stream_count("max_error_reset_streams", streams)?;
        }
        if let Some(streams) = self.remembered_reset_streams {
            options.remembered_reset_streams = stream_count("remembered_reset_streams", streams)?;
        }
        if let Some(duration) = self.reset_stream_duration {
            options.reset_stream_duration = seconds("reset_stream_duration", duration)?;
        }
        if let Some(thousandths) = self.data_frame_budget_permille {
            options.data_frame_budget_permille =
                permille("data_frame_budget_permille", thousandths)?;
        }
        if let Some(frames) = self.max_empty_data_frames {
            options.max_empty_data_frames = frame_count("max_empty_data_frames", frames)?;
        }
        if let Some(delay) = self.connection_attempt_delay {
            options.connection_attempt_delay = seconds("connection_attempt_delay", delay)?;
        }
        Ok(options)
    }
}

impl Connection {
    fn parse(args: &[Value]) -> Result<Self, Error> {
        let args = scan_args::<(String,), (), (), (), RHash, ()>(args)?;
        let (server,) = args.required;
        // Magnus's fixed keyword-scanner interface uses a tuple; native connection state is
        // named and no Ruby value is retained in the options handed to the host runtime.
        let kwargs = get_kwargs::<
            _,
            (),
            (
                Option<Option<String>>,
                Option<Option<String>>,
                Option<Option<String>>,
                Option<Option<i32>>,
                Option<Option<RString>>,
                Option<Option<Vec<String>>>,
                Option<Option<f64>>,
                Option<Option<f64>>,
                Option<Option<f64>>,
            ),
            RHash,
        >(
            args.keywords,
            &[],
            &[
                "domain",
                "username",
                "password",
                "tls",
                "ca_certificate",
                "seeds",
                "connect_timeout",
                "request_timeout",
                "retry_timeout",
            ],
        )?;
        let (
            domain,
            username,
            password,
            tls,
            ca_certificate,
            seeds,
            connect_timeout,
            request_timeout,
            retry_timeout,
        ) = kwargs.optional;
        let more = get_kwargs::<
            _,
            (),
            (
                Option<Option<f64>>,
                Option<Option<Obj<Cancel>>>,
                Option<Option<f64>>,
                Option<Option<f64>>,
                Option<Option<i64>>,
                Option<Option<i64>>,
            ),
            RHash,
        >(
            kwargs.splat,
            &[],
            &[
                "backup_wait_timeout",
                "cancel",
                "keepalive_interval",
                "keepalive_timeout",
                "stream_window_bytes",
                "connection_window_bytes",
            ],
        )?;
        let (
            backup_wait_timeout,
            cancel,
            keepalive_interval,
            keepalive_timeout,
            stream_window_bytes,
            connection_window_bytes,
        ) = more.optional;
        let transport = get_kwargs::<
            _,
            (),
            (
                Option<Option<i64>>,
                Option<Option<i64>>,
                Option<Option<i64>>,
                Option<Option<i64>>,
                Option<Option<i64>>,
                Option<Option<f64>>,
                Option<Option<i64>>,
                Option<Option<i64>>,
                Option<Option<f64>>,
            ),
            (),
        >(
            more.splat,
            &[],
            &[
                "call_queue_capacity",
                "header_list_bytes",
                "send_buffer_bytes",
                "max_error_reset_streams",
                "remembered_reset_streams",
                "reset_stream_duration",
                "data_frame_budget_permille",
                "max_empty_data_frames",
                "connection_attempt_delay",
            ],
        )?;
        let (
            call_queue_capacity,
            header_list_bytes,
            send_buffer_bytes,
            max_error_reset_streams,
            remembered_reset_streams,
            reset_stream_duration,
            data_frame_budget_permille,
            max_empty_data_frames,
            connection_attempt_delay,
        ) = transport.optional;
        let access = ConnectAccess {
            username: username.flatten(),
            password: password.flatten(),
            tls: tls.flatten(),
            ca_certificate: ca_certificate.flatten(),
            seeds: seeds.flatten(),
        };
        let limits = ConnectLimits {
            connect_timeout: connect_timeout.flatten(),
            request_timeout: request_timeout.flatten(),
            retry_timeout: retry_timeout.flatten(),
            backup_wait_timeout: backup_wait_timeout.flatten(),
            keepalive_interval: keepalive_interval.flatten(),
            keepalive_timeout: keepalive_timeout.flatten(),
            stream_window_bytes: stream_window_bytes.flatten(),
            connection_window_bytes: connection_window_bytes.flatten(),
        };
        let transport = ConnectTransport {
            call_queue_capacity: call_queue_capacity.flatten(),
            header_list_bytes: header_list_bytes.flatten(),
            send_buffer_bytes: send_buffer_bytes.flatten(),
            max_error_reset_streams: max_error_reset_streams.flatten(),
            remembered_reset_streams: remembered_reset_streams.flatten(),
            reset_stream_duration: reset_stream_duration.flatten(),
            data_frame_budget_permille: data_frame_budget_permille.flatten(),
            max_empty_data_frames: max_empty_data_frames.flatten(),
            connection_attempt_delay: connection_attempt_delay.flatten(),
        };
        let options = access.apply(ConnectOptions::default())?;
        let options = limits.apply(options)?;
        let options = transport.apply(options)?;
        Ok(Self {
            server,
            domain: domain.flatten(),
            options,
            cancel: cancel.flatten().map(|cancel| cancel.child()),
        })
    }

    fn connect(self) -> Result<Session, Error> {
        let token = self.cancel;
        let session = gvl::without_gvl(None, token, |cancel| {
            host::Session::connect(
                &self.server,
                self.domain.as_deref(),
                self.options,
                Some(cancel),
            )
        })?;
        Ok(Session {
            session: RefCell::new(Some(session)),
        })
    }
}

#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::Session", free_immediately)]
pub(crate) struct Session {
    session: RefCell<Option<host::Session>>,
}

impl Session {
    fn connect(args: &[Value]) -> Result<Value, Error> {
        crate::errors::guarded(None, || {
            let ruby = Ruby::get().assured("a native Ruby callback holds the GVL");
            let session = ruby.obj_wrap(Connection::parse(args)?.connect()?);
            if !ruby.block_given() {
                return Ok(session.as_value());
            }
            let result = ruby.yield_value(session);
            session.close()?;
            result
        })
    }
    /// The session a call on it is made on, until it is closed. A call that finds it borrowed
    /// reports the conflict itself.
    pub(crate) fn boundary(&self) -> Option<host::SessionBoundary> {
        match self.session.try_borrow() {
            Ok(held) => held.as_ref().map(host::Session::boundary),
            Err(_borrowed) => None,
        }
    }

    pub(crate) fn held(&self) -> Result<host::Session, Error> {
        let session = self
            .session
            .try_borrow()
            .map_err(|_| errors::borrowed("session"))?;
        match session.as_ref() {
            Some(session) => Ok(session.clone()),
            None => Err(errors::closed("session")),
        }
    }
    fn close(&self) -> Result<(), Error> {
        crate::errors::guarded(self.boundary(), || {
            let session = self
                .session
                .try_borrow_mut()
                .map_err(|_| errors::borrowed("session"))?
                .take();
            drop(session);
            Ok(())
        })
    }
    fn prepare(&self, args: &[Value]) -> Result<Execution, Error> {
        crate::errors::guarded(self.boundary(), || {
            let args = scan_args::<(String,), (), (), (), RHash, ()>(args)?;
            let (query,) = args.required;
            let token = Cancel::keyword(args.keywords)?;
            let session = self.held()?;
            let execution = gvl::without_gvl(self.boundary(), token, |cancel| {
                session.prepare(&query, Some(cancel))
            })?;
            Ok(Execution {
                execution: Arc::new(execution),
            })
        })
    }
    fn execute(&self, args: &[Value]) -> Result<Outcome, Error> {
        crate::errors::guarded(self.boundary(), || {
            let args = scan_args::<(Obj<Execution>,), (), (), (), RHash, ()>(args)?;
            let (execution,) = args.required;
            let execution = execution.execution.clone();
            let token = Cancel::keyword(args.keywords)?;
            let session = self.held()?;
            let outcome = gvl::without_gvl(self.boundary(), token, |cancel| {
                session.execute(&execution, Some(cancel))
            })?;
            Ok(Outcome { outcome })
        })
    }
    fn next_event(&self, args: &[Value]) -> Result<Event, Error> {
        crate::errors::guarded(self.boundary(), || {
            let args = scan_args::<(), (), (), (), RHash, ()>(args)?;
            let token = Cancel::keyword(args.keywords)?;
            let session = self.held()?;
            let event = gvl::without_gvl(self.boundary(), token, |cancel| {
                session.next_event(Some(cancel))
            })?;
            Ok(Event::new(event))
        })
    }
    fn next_clock_event(&self, args: &[Value]) -> Result<ClockEvent, Error> {
        crate::errors::guarded(self.boundary(), || {
            let args = scan_args::<(), (), (), (), RHash, ()>(args)?;
            let token = Cancel::keyword(args.keywords)?;
            let session = self.held()?;
            let event = gvl::without_gvl(self.boundary(), token, |cancel| {
                session.next_clock_event(Some(cancel))
            })?;
            Ok(ClockEvent::new(event))
        })
    }
    fn next_notice(&self, args: &[Value]) -> Result<Notice, Error> {
        crate::errors::guarded(self.boundary(), || {
            let args = scan_args::<(), (), (), (), RHash, ()>(args)?;
            let token = Cancel::keyword(args.keywords)?;
            let session = self.held()?;
            let notice = gvl::without_gvl(self.boundary(), token, |cancel| {
                session.next_notice(Some(cancel))
            })?;
            Ok(Notice::new(notice))
        })
    }
    fn domain_clock(&self, domain: String) -> Result<Option<DomainClock>, Error> {
        crate::errors::guarded(self.boundary(), || {
            let domain = DomainName::try_from(domain)
                .map_err(|error| errors::invalid("domain", &error.to_string()))?;
            Ok(self.held()?.domain_clock(&domain).map(DomainClock::new))
        })
    }
    fn suggest(&self, args: &[Value]) -> Result<Suggestions, Error> {
        crate::errors::guarded(self.boundary(), || {
            let args =
                scan_args::<(String, usize, u16), (Option<Option<String>>,), (), (), RHash, ()>(
                    args,
                )?;
            let (input, cursor, page_size) = args.required;
            let continuation = args.optional.0.flatten();
            let token = Cancel::keyword(args.keywords)?;
            let session = self.held()?;
            let page = gvl::without_gvl(self.boundary(), token, |cancel| {
                session.suggest_page(
                    &input,
                    cursor,
                    page_size,
                    continuation.as_deref(),
                    Some(cancel),
                )
            })?;
            Ok(Suggestions {
                page: host::Suggestions::new(page),
            })
        })
    }
}

#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::Outcome", free_immediately)]
struct Outcome {
    outcome: host::Outcome,
}

impl Outcome {
    fn node_inspection(&self) -> Result<Option<crate::node_inspection::NodeInspection>, Error> {
        crate::errors::guarded_value(None, || {
            self.outcome
                .node_inspection()
                .map(crate::node_inspection::NodeInspection::new)
        })
    }

    fn user_inspection(&self) -> Result<Option<crate::user_inspection::UserInspection>, Error> {
        crate::errors::guarded_value(None, || {
            self.outcome
                .user_inspection()
                .map(crate::user_inspection::UserInspection::new)
        })
    }

    fn drop_report(&self) -> Result<Option<crate::command_reports::DropReport>, Error> {
        crate::errors::guarded_value(None, || {
            self.outcome
                .drop_report()
                .map(crate::command_reports::DropReport::new)
        })
    }

    fn stop_report(&self) -> Result<Option<crate::command_reports::StopReport>, Error> {
        crate::errors::guarded_value(None, || {
            self.outcome
                .stop_report()
                .map(crate::command_reports::StopReport::new)
        })
    }

    fn state_change(&self) -> Result<Option<crate::state_change::StateChangeReport>, Error> {
        crate::errors::guarded_value(None, || {
            self.outcome
                .state_change()
                .map(crate::state_change::StateChangeReport::new)
        })
    }

    fn memory_warnings(&self) -> Result<Option<crate::memory_warnings::MemoryWarnings>, Error> {
        crate::errors::guarded_value(None, || {
            self.outcome
                .memory_warnings()
                .map(crate::memory_warnings::MemoryWarnings::new)
        })
    }

    fn domain_memory(&self) -> Result<Option<crate::domain_memory::DomainMemory>, Error> {
        crate::errors::guarded_value(None, || {
            self.outcome
                .domain_memory()
                .map(crate::domain_memory::DomainMemory::new)
        })
    }

    fn cluster_status(&self) -> Result<Option<crate::cluster_status::ClusterStatus>, Error> {
        crate::errors::guarded_value(None, || {
            self.outcome
                .cluster_status()
                .map(crate::cluster_status::ClusterStatus::new)
        })
    }

    fn sync_report(&self) -> Result<Option<crate::command_reports::SyncReport>, Error> {
        crate::errors::guarded_value(None, || {
            self.outcome
                .sync_report()
                .map(crate::command_reports::SyncReport::new)
        })
    }

    fn entity_labels(&self) -> Result<Option<crate::entity_labels::EntityLabelsInspection>, Error> {
        crate::errors::guarded_value(None, || {
            self.outcome
                .entity_labels()
                .map(crate::entity_labels::EntityLabelsInspection::new)
        })
    }

    fn state_inspection(&self) -> Result<Option<crate::inspection::Inspection>, Error> {
        crate::errors::guarded_value(None, || {
            self.outcome
                .state_inspection()
                .map(crate::inspection::Inspection::new)
        })
    }

    fn disposition(&self) -> Result<i32, Error> {
        crate::errors::guarded_value(None, || {
            enums::Disposition::code(self.outcome.disposition())
        })
    }
    fn message(&self) -> Result<&str, Error> {
        crate::errors::guarded_value(None, || self.outcome.command().message.as_str())
    }
    fn execution_reference(&self) -> Result<Option<&str>, Error> {
        crate::errors::guarded_value(None, || {
            Some(
                self.outcome
                    .command()
                    .execution_reference
                    .as_ref()?
                    .as_str(),
            )
        })
    }
    fn upload_failure(&self) -> Result<Option<i32>, Error> {
        crate::errors::guarded_value(None, || {
            self.outcome
                .upload_failure()
                .map(enums::UploadFailure::code)
        })
    }
    fn diagnostics(&self) -> Result<RArray, Error> {
        crate::errors::guarded_value(None, || {
            let ruby = Ruby::get().assured("a native Ruby method holds the GVL");
            ruby.ary_from_iter(self.outcome.command().diagnostics.iter().map(|diagnostic| {
                Diagnostic {
                    message: diagnostic.message.clone(),
                    span: diagnostic.span,
                }
            }))
        })
    }
    fn subscription(&self) -> Result<Option<Subscription>, Error> {
        crate::errors::guarded_value(None, || {
            Some(Subscription::new(
                &self.outcome.command().subscription.as_ref()?.subscription,
            ))
        })
    }
    fn schema(&self) -> Result<Option<Schema>, Error> {
        crate::errors::guarded_value(None, || {
            Some(Schema::new(self.outcome.opened_schema()?.clone()))
        })
    }
    fn backup(&self) -> Result<Option<Backup>, Error> {
        crate::errors::guarded_value(None, || {
            let backup = self.outcome.command().backup.as_ref()?;
            Some(Backup {
                total_bytes: backup.total_bytes.get(),
                digest: *backup.digest.as_bytes(),
            })
        })
    }
    fn restore(&self) -> Result<Option<Restore>, Error> {
        crate::errors::guarded_value(None, || {
            Some(Restore {
                summary: self.outcome.restore_summary()?,
            })
        })
    }
}

#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::Diagnostic", free_immediately)]
struct Diagnostic {
    message: String,
    span: Option<SourceSpan>,
}
impl Diagnostic {
    fn message(&self) -> Result<&str, Error> {
        crate::errors::guarded_value(None, || self.message.as_str())
    }
    fn span(&self) -> Result<Option<(u32, u32)>, Error> {
        crate::errors::guarded_value(None, || {
            let span = self.span?;
            Some((span.start(), span.end()))
        })
    }
}

#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::Backup", free_immediately)]
struct Backup {
    total_bytes: u64,
    digest: [u8; 32],
}
impl Backup {
    fn total_bytes(&self) -> Result<u64, Error> {
        crate::errors::guarded_value(None, || self.total_bytes)
    }
    fn digest(&self) -> Result<RString, Error> {
        crate::errors::guarded_value(None, || {
            Ruby::get()
                .assured("a native Ruby method holds the GVL")
                .str_from_slice(&self.digest)
        })
    }
}

#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::Restore", free_immediately)]
struct Restore {
    summary: host::RestoreSummary,
}
impl Restore {
    fn dry_run(&self) -> Result<bool, Error> {
        crate::errors::guarded_value(None, || self.summary.dry_run)
    }
    fn domains(&self) -> Result<u64, Error> {
        crate::errors::guarded_value(None, || self.summary.domains)
    }
    fn resource_versions(&self) -> Result<u64, Error> {
        crate::errors::guarded_value(None, || self.summary.resource_versions)
    }
    fn models(&self) -> Result<u64, Error> {
        crate::errors::guarded_value(None, || self.summary.models)
    }
    fn failed(&self) -> Result<bool, Error> {
        crate::errors::guarded_value(None, || self.summary.failed)
    }
}

#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::Suggestions", free_immediately)]
struct Suggestions {
    page: host::Suggestions,
}
impl Suggestions {
    fn status(&self) -> Result<i32, Error> {
        crate::errors::guarded_value(None, || {
            enums::CompletionStatus::code(self.page.outcome().status.into())
        })
    }
    fn continuation(&self) -> Result<Option<&str>, Error> {
        crate::errors::guarded_value(None, || self.page.outcome().continuation.as_deref())
    }
    fn suggestions(&self) -> Result<RArray, Error> {
        crate::errors::guarded_value(None, || {
            let ruby = Ruby::get().assured("a native Ruby method holds the GVL");
            ruby.ary_from_iter(
                self.page
                    .outcome()
                    .suggestions
                    .iter()
                    .map(|item| Suggestion {
                        value: item.value.clone(),
                        kind: item.kind.into(),
                        start: item.edit.start,
                        end: item.edit.end,
                        replacement: item.edit.replacement.clone(),
                    }),
            )
        })
    }
}

#[derive(DataTypeFunctions, TypedData)]
#[magnus(class = "Nervix::Client::Suggestion", free_immediately)]
struct Suggestion {
    value: String,
    kind: host::CompletionKind,
    start: u32,
    end: u32,
    replacement: String,
}
impl Suggestion {
    fn value(&self) -> Result<&str, Error> {
        crate::errors::guarded_value(None, || self.value.as_str())
    }
    fn kind(&self) -> Result<i32, Error> {
        crate::errors::guarded_value(None, || enums::CompletionKind::code(self.kind))
    }
    fn span(&self) -> Result<(u32, u32), Error> {
        crate::errors::guarded_value(None, || (self.start, self.end))
    }
    fn replacement(&self) -> Result<&str, Error> {
        crate::errors::guarded_value(None, || self.replacement.as_str())
    }
}

pub(crate) fn register(ruby: &Ruby, module: RModule) -> Result<(), Error> {
    Cancel::register(ruby, module)?;
    Execution::register(ruby, module)?;
    Session::register(ruby, module)?;
    Outcome::register(ruby, module)?;
    Diagnostic::register(ruby, module)?;
    Backup::register(ruby, module)?;
    Restore::register(ruby, module)?;
    Suggestions::register(ruby, module)?;
    Suggestion::register(ruby, module)?;
    Ok(())
}

impl Cancel {
    fn register(ruby: &Ruby, module: RModule) -> Result<(), Error> {
        let cancel = crate::class(ruby, module, "Cancel")?;
        cancel.define_singleton_method("new", function!(Cancel::new, -1))?;
        cancel.define_method("trigger", method!(Cancel::trigger, 0))?;
        Ok(())
    }
}

impl Execution {
    fn register(ruby: &Ruby, module: RModule) -> Result<(), Error> {
        let execution = crate::class(ruby, module, "Execution")?;
        execution.define_method("reference", method!(Execution::reference, 0))?;
        Ok(())
    }
}

impl Session {
    fn register(ruby: &Ruby, module: RModule) -> Result<(), Error> {
        let session = crate::class(ruby, module, "Session")?;
        session.define_singleton_method("connect", function!(Session::connect, -1))?;
        session.define_method("close", method!(Session::close, 0))?;
        session.define_method("prepare", method!(Session::prepare, -1))?;
        session.define_method("execute", method!(Session::execute, -1))?;
        session.define_method("next_event", method!(Session::next_event, -1))?;
        session.define_method("next_clock_event", method!(Session::next_clock_event, -1))?;
        session.define_method("next_notice", method!(Session::next_notice, -1))?;
        session.define_method("domain_clock", method!(Session::domain_clock, 1))?;
        session.define_method("suggest", method!(Session::suggest, -1))?;
        Ok(())
    }
}

impl Outcome {
    fn register(ruby: &Ruby, module: RModule) -> Result<(), Error> {
        let outcome = crate::class(ruby, module, "Outcome")?;
        outcome.define_method("disposition", method!(Outcome::disposition, 0))?;
        outcome.define_method("entity_labels", method!(Outcome::entity_labels, 0))?;
        outcome.define_method("state_inspection", method!(Outcome::state_inspection, 0))?;
        outcome.define_method("node_inspection", method!(Outcome::node_inspection, 0))?;
        outcome.define_method("user_inspection", method!(Outcome::user_inspection, 0))?;
        outcome.define_method("drop_report", method!(Outcome::drop_report, 0))?;
        outcome.define_method("stop_report", method!(Outcome::stop_report, 0))?;
        outcome.define_method("state_change", method!(Outcome::state_change, 0))?;
        outcome.define_method("memory_warnings", method!(Outcome::memory_warnings, 0))?;
        outcome.define_method("domain_memory", method!(Outcome::domain_memory, 0))?;
        outcome.define_method("cluster_status", method!(Outcome::cluster_status, 0))?;
        outcome.define_method("sync_report", method!(Outcome::sync_report, 0))?;
        outcome.define_method("message", method!(Outcome::message, 0))?;
        outcome.define_method(
            "execution_reference",
            method!(Outcome::execution_reference, 0),
        )?;
        outcome.define_method("upload_failure", method!(Outcome::upload_failure, 0))?;
        outcome.define_method("diagnostics", method!(Outcome::diagnostics, 0))?;
        outcome.define_method("subscription", method!(Outcome::subscription, 0))?;
        outcome.define_method("schema", method!(Outcome::schema, 0))?;
        outcome.define_method("backup", method!(Outcome::backup, 0))?;
        outcome.define_method("restore", method!(Outcome::restore, 0))?;
        Ok(())
    }
}

impl Diagnostic {
    fn register(ruby: &Ruby, module: RModule) -> Result<(), Error> {
        let diagnostic = crate::class(ruby, module, "Diagnostic")?;
        diagnostic.define_method("message", method!(Diagnostic::message, 0))?;
        diagnostic.define_method("span", method!(Diagnostic::span, 0))?;
        Ok(())
    }
}

impl Backup {
    fn register(ruby: &Ruby, module: RModule) -> Result<(), Error> {
        let backup = crate::class(ruby, module, "Backup")?;
        backup.define_method("total_bytes", method!(Backup::total_bytes, 0))?;
        backup.define_method("digest", method!(Backup::digest, 0))?;
        Ok(())
    }
}

impl Restore {
    fn register(ruby: &Ruby, module: RModule) -> Result<(), Error> {
        let restore = crate::class(ruby, module, "Restore")?;
        restore.define_method("dry_run", method!(Restore::dry_run, 0))?;
        restore.define_method("domains", method!(Restore::domains, 0))?;
        restore.define_method("resource_versions", method!(Restore::resource_versions, 0))?;
        restore.define_method("models", method!(Restore::models, 0))?;
        restore.define_method("failed", method!(Restore::failed, 0))?;
        Ok(())
    }
}

impl Suggestions {
    fn register(ruby: &Ruby, module: RModule) -> Result<(), Error> {
        let suggestions = crate::class(ruby, module, "Suggestions")?;
        suggestions.define_method("status", method!(Suggestions::status, 0))?;
        suggestions.define_method("suggestions", method!(Suggestions::suggestions, 0))?;
        suggestions.define_method("continuation", method!(Suggestions::continuation, 0))?;
        Ok(())
    }
}

impl Suggestion {
    fn register(ruby: &Ruby, module: RModule) -> Result<(), Error> {
        let suggestion = crate::class(ruby, module, "Suggestion")?;
        suggestion.define_method("value", method!(Suggestion::value, 0))?;
        suggestion.define_method("kind", method!(Suggestion::kind, 0))?;
        suggestion.define_method("span", method!(Suggestion::span, 0))?;
        suggestion.define_method("replacement", method!(Suggestion::replacement, 0))?;
        Ok(())
    }
}
