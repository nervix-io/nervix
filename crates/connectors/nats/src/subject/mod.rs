//! The `NATS SUBJECT` entities of Core NATS: the emitter here and the ingestor in a module of its
//! own, and how every NATS emitter's client connects.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** How a NATS emitter's client connects and reconnects, for the `NATS SUBJECT` and the
//!   `NATS STREAM` emitter alike: in the background, after the delay its emitter's `RETRY POLICY`
//!   sets, handing each refusal notice of the server to the emitter's entity, with a refused login
//!   failing the resume as a misconfiguration. The Core emitter: publishing each record to its
//!   subject with its reply subject and headers, the client's refusal of a payload above the
//!   server's `max_payload` or of a reply subject as a rejection of that record, holding a core
//!   write the server refused as a misconfiguration, the bound the client's `timeout_ms` sets on a
//!   core write, and the records a core client still holds unflushed, which `finish` flushes on
//!   their connection.
//! - **Depends on.** The connector contract's record emitter, host handle, deadlines and retry
//!   pacing, the crate's client connection options and its reading of its server's refusals, the
//!   node's bounded executor, vocabulary names and declared outcomes, `error-stack`,
//!   `futures-util`'s sinks, the primitives boundary's atomics, instants and timers, and
//!   `async-nats`.
//! - **Must not know.** How an ingestor subscribes, runtime batches, relays, branches, schedules,
//!   registry state, or another connector implementation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::input(plans, reason = "the host supplies a validated connector plan")
)]
#![cfg_attr(
    nervix_lint,
    nervix::host_services(
        executor,
        cancellation,
        reason = "the NATS subject emitter runs its client's credential work and the look at its \
                  refused TLS files on its node's bounded executor, and stops its instance on a \
                  receive-limit failure"
    )
)]

mod ingestor;
impl nervix_connector::ConnectorDeclarations for NatsSubjectEmitter {
    const DEFINED_NAMES: nervix_connector::ConnectorDefinedNames =
        nervix_connector_nats_declarations::NatsDeclarations::DEFINED_NAMES;
}

impl nervix_connector::EmitterConnector for NatsSubjectEmitter {
    const KIND: nervix_models::EmitterEntityKind = Self::KIND;
    type Plan = NatsSubjectEmitterConfig;
    async fn open(plan: Self::Plan, host: EmitterHost) -> EmitterStartResult<Self> {
        Self::prepare(plan, host).await
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
pub(crate) mod scripted_server;

use std::{num::NonZeroU64, time::Duration};

use async_nats::{
    Client as NatsClient, PublishError as NatsPublishError,
    PublishErrorKind as NatsPublishErrorKind, Subject, message::OutboundMessage,
};
use async_trait::async_trait;
use error_stack::{Report, ResultExt as _};
use futures_util::SinkExt;
pub use ingestor::{
    NatsMessageHeaders, NatsSubjectIngestor, NatsSubjectIngestorError, NatsSubjectIngestorMessage,
    NatsSubjectIngestorPlan,
};
pub(crate) use ingestor::{NatsSubscriptionCapacity, PENDING_LOSS_SIGNALS};
use meticulous::OptionExt as _;
use nervix_connector::{
    ClientConfigReader, ConfiguredDeadline, EmitterFinish, EmitterFinishError, EmitterFinishResult,
    EmitterHost, EmitterLifecycle, EmitterOpenError, EmitterRecord, EmitterRecordId,
    EmitterStartResult, EmitterWriteError, ParsedRetryPolicy, PerRecordOutcome, RecordEmitter,
    RejectedEmitterMember,
};
use nervix_connector_nats_declarations::NatsDeclarations;
use nervix_execution::Executor;
use nervix_models::{
    ClientConfigEntry, ConnectorKind, EmitterEntityCapabilities, NatsPublishSubjectName,
};
use nervix_primitives::{
    sync::{
        StdArc,
        atomic::{AtomicBool, Ordering},
    },
    time::Instant,
};

use crate::{
    answer::{NatsAnswer, NatsRefusalWatch, NatsRefusals},
    client::{NatsClientOptions, NatsClientOptionsError},
};

/// What one NATS SUBJECT emitter publishes through: its client entries, subject and reconnect
/// backoff.
pub struct NatsSubjectEmitterConfig {
    pub config: Vec<ClientConfigEntry>,
    pub subject: NatsPublishSubjectName,
    pub retry_policy: ParsedRetryPolicy,
}

pub struct NatsSubjectEmitter {
    client: Option<NatsClient>,
    prepared: Option<NatsClientOptions>,
    writes: CoreWrites,
    subject: Subject,
    /// The server's refusal of a publish to the subject, which it states only in a notice of its
    /// own after it read the publish.
    refusals: NatsRefusalWatch,
}

/// The wait the client's `timeout_ms` bounds, as a write that runs out of it names the wait.
const CORE_WRITE: &str = "a core NATS publish and its flush";

/// The core writes of one emitter: the bound the client's `timeout_ms` sets on each, and the records
/// the client took whose flush has not completed on their connection.
///
/// A core write delivers only after its connection flushes. A replacement connection cannot
/// certify the preceding connection's discarded bytes. A timed-out attempt keeps its count and
/// connection expectation until a later flush drains the client or reports the loss.
struct CoreWrites {
    /// The client's `timeout_ms`, which bounds each write, the hand-over and the flush included.
    /// Without the key a write waits for its flush.
    timeout: Option<ConfiguredDeadline>,
    pending: CoreBuffer,
}

/// The connection that must flush one write. A write queued while disconnected belongs to the
/// next successful connection; a second reconnect makes its outcome uncertain again.
#[derive(Clone, Copy)]
enum CoreConnection {
    Connected { generation: u64 },
    Reconnecting { after: u64 },
}

impl CoreConnection {
    fn capture(client: &NatsClient) -> Self {
        let generation = client.connection_generation();
        match client.connection_state() {
            async_nats::connection::State::Connected => Self::Connected { generation },
            async_nats::connection::State::Pending
            | async_nats::connection::State::Disconnected => {
                Self::Reconnecting { after: generation }
            }
        }
    }

    fn accepts(self, generation: u64) -> bool {
        match self {
            Self::Connected {
                generation: expected,
            } => generation == expected,
            Self::Reconnecting { after } => after.checked_add(1) == Some(generation),
        }
    }
}

/// A pending count always carries the connection whose flush can settle it.
enum CoreBuffer {
    Empty,
    Pending {
        records: NonZeroU64,
        connection: CoreConnection,
    },
}

impl CoreBuffer {
    fn records(&self) -> u64 {
        match self {
            Self::Empty => 0,
            Self::Pending { records, .. } => records.get(),
        }
    }

    fn accepted(&mut self, connection: CoreConnection) {
        match self {
            Self::Empty => {
                *self = Self::Pending {
                    records: NonZeroU64::MIN,
                    connection,
                };
            }
            Self::Pending { records, .. } => {
                *records = records.checked_add(1).assured(
                    "the records one client holds are in memory, far fewer than u64 counts",
                );
            }
        }
    }

    /// A completed driver flush leaves no queued bytes, even when reconnection discarded part
    /// of this attempt. Clear that drained state; the attempt that handed over those records
    /// reports its uncertain members to the host for the declared lost-in-flight action.
    fn flushed(&mut self, generation: u64) -> Result<(), Report<NatsEmitterError>> {
        let pending = std::mem::replace(self, Self::Empty);
        match pending {
            Self::Empty => Ok(()),
            Self::Pending {
                records,
                connection,
            } => {
                if connection.accepts(generation) {
                    Ok(())
                } else {
                    Err(Report::new(NatsEmitterError::ConnectionChanged { records }))
                }
            }
        }
    }
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
enum NatsEmitterError {
    #[error("failed to queue a record on the {connector} client", connector = ConnectorKind::Nats)]
    Publish,
    #[error(
        "{} client failed to flush its pending records",
        nervix_models::ConnectorKind::Nats
    )]
    ClientFlush,
    #[error(
        "{} connection changed before {records} pending records were flushed",
        nervix_models::ConnectorKind::Nats
    )]
    ConnectionChanged { records: NonZeroU64 },
}

impl CoreWrites {
    /// Core writes bounded by `timeout`, of a client that holds nothing yet.
    fn new(timeout: Option<ConfiguredDeadline>) -> Self {
        Self {
            timeout,
            pending: CoreBuffer::Empty,
        }
    }

    /// Writes `records` to `subject` through `client` within the client's `timeout_ms`, and
    /// answers for each of them.
    ///
    /// A Core NATS server answers a publish it refuses with nothing but a notice of its own, which
    /// arrives after the publish reached it. A refusal that arrived before the write, or by the
    /// time its flush completed, is the setup's: it fails the write as misconfigured, so its
    /// records stay for the host's retry. A refusal that arrives later fails the next write, while
    /// the records already flushed count as delivered, as every flushed core write's do.
    async fn publish(
        &mut self,
        client: &NatsClient,
        subject: &Subject,
        records: Vec<EmitterRecord>,
        refusals: &mut NatsRefusalWatch,
    ) -> PerRecordOutcome<EmitterRecordId> {
        let mut outcome = PerRecordOutcome::with_capacity(records.len());
        if let Some(refusal) = refusals.take() {
            outcome.fail(Self::refused(refusal));
            return outcome;
        }
        let timeout = self.timeout;
        // The deadline can cancel `write` while its flush is pending. Keep the IDs outside that
        // future so cancellation cannot discard the membership of the transfer it already made.
        let mut handed_over = Vec::with_capacity(records.len());
        let write = self.write(client, subject, records, &mut handed_over, &mut outcome);
        let written = match timeout {
            Some(timeout) => {
                let bounded = nervix_primitives::declare_timer!(
                    deadline,
                    "Bounds the wait by the operation's deadline",
                    nervix_primitives::time::timeout(timeout.bound(), write)
                )
                .await;
                match bounded {
                    Ok(written) => written,
                    Err(_elapsed) => Err(Self::elapsed(timeout)),
                }
            }
            None => write.await,
        };
        match written {
            Ok(()) => match refusals.take() {
                Some(refusal) => outcome.fail(Self::refused(refusal)),
                None => {
                    for record_id in handed_over {
                        outcome.deliver(record_id);
                    }
                }
            },
            Err(failure) => {
                if handed_over.is_empty() {
                    outcome.fail(failure);
                } else {
                    outcome.fail_in_flight(failure, handed_over);
                }
            }
        }
        outcome
    }

    /// Reports the refused write as `misconfigured:` and leaves its records for the host to retry
    /// with a delay that grows from `BACKOFF` to `MAX`.
    fn refused(refusal: NatsAnswer) -> Report<EmitterWriteError> {
        let description = refusal.to_string();
        Report::new(refusal)
            .change_context(EmitterWriteError::Misconfigured {
                connector: ConnectorKind::Nats.keyword(),
            })
            .attach_printable(description)
    }

    /// Hands `records` to `client` and flushes them to its socket, after it flushed what an
    /// earlier write left with the client. Records each ID it handed over outside the future so a
    /// failed or timed-out flush can still report the transfer's members. Records each member
    /// NATS refuses for good in `outcome`.
    ///
    /// A cut-short write retains both its count and the connection that must complete its flush.
    async fn write(
        &mut self,
        client: &NatsClient,
        subject: &Subject,
        records: Vec<EmitterRecord>,
        handed_over: &mut Vec<EmitterRecordId>,
        outcome: &mut PerRecordOutcome<EmitterRecordId>,
    ) -> Result<(), Report<EmitterWriteError>> {
        // Records handed over before what the client still holds is flushed would queue behind
        // it, and a write that retries those records would queue a second copy of each.
        if let CoreBuffer::Pending { .. } = self.pending {
            self.flush(client).await.map_err(Self::publish_failure)?;
        }
        let connection = CoreConnection::capture(client);
        let mut connector = client.clone();
        for record in records {
            nervix_primitives::task::consume_budget().await;
            let record_id = record.id;
            let occurred_at = record.occurred_at;
            let reply = match record.envelope.reply_to {
                Some(reply) => match NatsPublishSubjectName::try_from(reply) {
                    Ok(reply) => Some(Subject::from(reply.to_string())),
                    Err(cause) => {
                        let report = Report::new(cause);
                        // The client refused the reply subject itself; a Core NATS server answers
                        // no publish, so no record carries a code.
                        outcome.reject(RejectedEmitterMember::external(
                            record_id,
                            occurred_at,
                            format!("{} reply subject rejected: {report:#}", ConnectorKind::Nats),
                            None,
                        ));
                        continue;
                    }
                },
                None => None,
            };
            let headers = if record.headers.is_empty() {
                None
            } else {
                Some(NatsSubjectEmitter::header_map(record.headers))
            };
            let result = connector
                .feed(OutboundMessage {
                    subject: subject.clone(),
                    reply,
                    payload: record.payload.into(),
                    headers,
                })
                .await;
            match result {
                Ok(()) => {
                    handed_over.push(record_id);
                    self.pending.accepted(connection);
                }
                // The client refused a payload above the server's `max_payload` before writing
                // it, so no server answered it with a code.
                Err(error) if NatsSubjectEmitter::is_core_record_rejection(&error) => {
                    outcome.reject(RejectedEmitterMember::over_destination_limit(
                        record_id,
                        occurred_at,
                        format!("{error:#}"),
                        None,
                    ));
                }
                Err(error) => {
                    let failure = Report::new(error).change_context(NatsEmitterError::Publish);
                    return Err(Self::publish_failure(failure));
                }
            }
        }
        self.flush(client).await.map_err(Self::publish_failure)?;
        Ok(())
    }

    /// Drains the client's queued bytes, then checks the connection that flushed them. The
    /// driver's completed flush orders its generation observation; its private atomics and socket
    /// remain outside Nervix's modeled execution.
    async fn flush(&mut self, client: &NatsClient) -> Result<(), Report<NatsEmitterError>> {
        if let CoreBuffer::Empty = self.pending {
            return Ok(());
        }
        client
            .flush()
            .await
            .change_context(NatsEmitterError::ClientFlush)?;
        self.pending.flushed(client.connection_generation())
    }

    fn publish_failure(error: Report<NatsEmitterError>) -> Report<EmitterWriteError> {
        let description = format!("{error:#}");
        error
            .change_context(EmitterWriteError::Publish {
                connector: ConnectorKind::Nats.keyword(),
            })
            .attach_printable(description)
    }

    /// The failure of a write that ran out of the client's `timeout_ms`. An emitter shows the
    /// message its emitter attached, so the deadline leads.
    fn elapsed(timeout: ConfiguredDeadline) -> Report<EmitterWriteError> {
        let elapsed = timeout.elapsed(CORE_WRITE);
        Report::new(elapsed)
            .change_context(EmitterWriteError::Publish {
                connector: ConnectorKind::Nats.keyword(),
            })
            .attach_printable(elapsed.to_string())
    }

    /// Flushes what the client still holds of the records writes handed it, by `deadline`.
    async fn finish(&mut self, client: &NatsClient, deadline: Instant) -> EmitterFinishResult {
        let records = self.pending.records();
        if let CoreBuffer::Empty = self.pending {
            return Ok(EmitterFinish::NothingHeld);
        }
        let flushed = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            nervix_primitives::time::timeout_at(deadline, self.flush(client))
        )
        .await;
        match flushed {
            Ok(Ok(())) => Ok(EmitterFinish::Flushed),
            Ok(Err(error)) => {
                let description = format!("{error:#}");
                Err(error
                    .change_context(EmitterFinishError::Flush {
                        connector: ConnectorKind::Nats.keyword(),
                    })
                    .attach_printable(description))
            }
            Err(_elapsed) => Err(Report::new(EmitterFinishError::Unsent {
                connector: ConnectorKind::Nats.keyword(),
                records,
            })),
        }
    }
}

impl NatsSubjectEmitter {
    async fn prepare(
        config: NatsSubjectEmitterConfig,
        host: EmitterHost,
    ) -> EmitterStartResult<Self> {
        // Read before the client connects, so a value that breaks the deadline rule fails the
        // start as configuration whether or not the server answers.
        let write_timeout = Self::write_timeout(&config.config)?;
        let (refusals, refused) =
            NatsRefusals::channel(EmitterEntityCapabilities::external_outcomes_of(Self::KIND));
        let prepared = Self::prepare_client(
            &host.executor(),
            &config.config,
            config.retry_policy,
            refusals,
            host.client_receive_stop(),
        )
        .await?;
        Ok(Self {
            client: None,
            prepared: Some(prepared),
            writes: CoreWrites::new(write_timeout),
            subject: Subject::from(config.subject.as_str().to_string()),
            refusals: refused,
        })
    }

    /// The bound the client's `timeout_ms` sets on each core write, where it sets one.
    fn write_timeout(
        config: &[ClientConfigEntry],
    ) -> EmitterStartResult<Option<ConfiguredDeadline>> {
        let reader = ClientConfigReader::for_connector::<NatsDeclarations>(config);
        ConfiguredDeadline::timeout(reader).change_context(EmitterOpenError::InvalidConfiguration {
            connector: ConnectorKind::Nats.keyword(),
        })
    }

    /// Prepares the connection options of an emitter's client: its configuration, its reconnect
    /// delay from `retry_policy`, and an event callback that leaves in `refusals` each notice of
    /// its server that refuses one of its publishes or subscriptions.
    pub(crate) async fn prepare_client(
        executor: &Executor,
        config: &[ClientConfigEntry],
        retry_policy: ParsedRetryPolicy,
        refusals: NatsRefusals,
        receive_stop: nervix_connector::ClientReceiveStop,
    ) -> EmitterStartResult<NatsClientOptions> {
        let prepared = match NatsClientOptions::from_config(executor, config).await {
            Ok(prepared) => prepared,
            Err(report) => {
                let description = *report.current_context();
                let context = match description {
                    NatsClientOptionsError::CredentialsPreparation => {
                        EmitterOpenError::Initialize {
                            connector: ConnectorKind::Nats.keyword(),
                        }
                    }
                    _ => EmitterOpenError::InvalidConfiguration {
                        connector: ConnectorKind::Nats.keyword(),
                    },
                };
                return Err(report.change_context(context).attach_printable(description));
            }
        };
        let connected_once = StdArc::new(AtomicBool::new(false));
        let event_connected_once = connected_once.clone();
        let delay_connected_once = connected_once;
        let mut prepared = prepared.stopping_on_receive_limit(receive_stop);
        prepared.options = prepared
            .options
            .event_callback(move |event| {
                let connected_once = event_connected_once.clone();
                let refusals = refusals.clone();
                async move {
                    refusals.observe(&event);
                    if let async_nats::Event::Connected = event {
                        connected_once.store(true, Ordering::Relaxed);
                    }
                }
            })
            .reconnect_delay_callback(move |attempts| {
                Self::connection_delay(
                    retry_policy,
                    attempts,
                    delay_connected_once.load(Ordering::Relaxed),
                )
            });
        Ok(prepared)
    }

    pub(crate) async fn connect_client(
        prepared: &NatsClientOptions,
    ) -> EmitterStartResult<NatsClient> {
        let connected = prepared
            .options
            .clone()
            .connect(prepared.address.clone())
            .await;
        let source = match connected {
            Ok(client) => return Ok(client),
            Err(source) => source,
        };
        match prepared.tls_files.refusal(&source).await {
            Some(refused) => Err(refused.change_context(EmitterOpenError::Initialize {
                connector: ConnectorKind::Nats.keyword(),
            })),
            None => Err(Self::connection_failure(source)),
        }
    }

    /// The failure of a connection the server or the network refused. A refused login is the
    /// server's answer that the emitter's setup prevents it, which states the cause by itself; the
    /// driver's error that carries it would state it a second time.
    fn connection_failure(source: async_nats::ConnectError) -> Report<EmitterOpenError> {
        if let Some(answer) = NatsAnswer::of_connection(&source) {
            let description = answer.to_string();
            return Report::new(answer)
                .change_context(EmitterOpenError::DestinationMisconfigured {
                    connector: ConnectorKind::Nats.keyword(),
                })
                .attach_printable(description);
        }
        let description = source.to_string();
        Report::new(source)
            .change_context(EmitterOpenError::Initialize {
                connector: ConnectorKind::Nats.keyword(),
            })
            .attach_printable(description)
    }

    fn connection_delay(
        policy: ParsedRetryPolicy,
        attempts: usize,
        connected_once: bool,
    ) -> Duration {
        // The client counts reconnect attempts from one. The first attempt after a connection
        // that never succeeded retries immediately; from the first delayed attempt onward each
        // further attempt doubles the configured backoff.
        let first_delayed_attempt = if connected_once { 1 } else { 2 };
        let Some(retries) = attempts.checked_sub(first_delayed_attempt) else {
            return Duration::ZERO;
        };
        let mut delay = policy.backoff;
        for _ in 0..retries {
            if delay >= policy.max_backoff {
                return policy.max_backoff;
            }
            // Saturation is the policy here: the backoff doubles until it reaches the configured
            // ceiling and stays there, so a doubling that leaves `Duration` clamps to it too.
            let doubled = nervix_primitives::expect_lint!(
                nervix::hidden_tunable,
                "the backoff keeps doubling until its repair task decides how it grows \
                 https://app.clickup.com/t/86bd8j4cq",
                nervix_primitives::expect_lint!(
                    nervix::clamped_arithmetic,
                    "doubling past Duration MAX must remain at the configured retry ceiling",
                    delay.saturating_mul(2)
                )
            );
            delay = doubled.min(policy.max_backoff);
        }
        delay
    }

    pub(crate) fn header_map(headers: Vec<(String, String)>) -> async_nats::HeaderMap {
        async_nats::HeaderMap::from_ordered(headers)
    }

    fn is_core_record_rejection(error: &NatsPublishError) -> bool {
        matches!(error.kind(), NatsPublishErrorKind::MaxPayloadExceeded)
    }
}

impl NatsSubjectEmitter {
    pub const KIND: nervix_models::EmitterEntityKind =
        nervix_models::EmitterEntityKind::Nats(nervix_models::NatsEmitterEntity::Subject);

    /// Keeps the cause of a connection failure when the emitter resumes. A refused setup is
    /// `misconfigured:`, and the host retries with a delay that grows from `BACKOFF` to `MAX`.
    /// Other connection failures are reported as a failed resume.
    pub(crate) fn resume_failure(
        error: Report<EmitterOpenError>,
    ) -> Report<nervix_connector::EmitterLifecycleError> {
        let context = match error.current_context().outcome() {
            nervix_models::ConnectorOutcome::Misconfiguration => {
                nervix_connector::EmitterLifecycleError::ResumeMisconfigured {
                    connector: ConnectorKind::Nats.keyword(),
                }
            }
            nervix_models::ConnectorOutcome::RecordRejection
            | nervix_models::ConnectorOutcome::Transient => {
                nervix_connector::EmitterLifecycleError::Resume {
                    connector: ConnectorKind::Nats.keyword(),
                }
            }
        };
        error.change_context(context)
    }
}

#[async_trait]
impl EmitterLifecycle for NatsSubjectEmitter {
    fn kind(&self) -> nervix_models::EmitterEntityKind {
        Self::KIND
    }

    fn needs_resume(&mut self) -> bool {
        self.client.is_none()
    }

    fn resume(
        &mut self,
    ) -> nervix_connector::EmitterLifecycleStep<'_, nervix_connector::EmitterResume> {
        if !self.needs_resume() {
            return nervix_connector::EmitterLifecycleStep::ready(Ok(
                nervix_connector::EmitterResume::Ready,
            ));
        }
        nervix_connector::EmitterLifecycleStep::run(async move {
            if let Some(prepared) = &self.prepared {
                let connected = Self::connect_client(prepared).await;
                let client = match connected {
                    Ok(client) => client,
                    Err(error) => return Err(Self::resume_failure(error)),
                };
                self.client = Some(client);
                self.prepared = None;
            }
            Ok(nervix_connector::EmitterResume::Ready)
        })
    }

    /// A failed or timed-out core write retains its count and connection expectation. Finishing
    /// validates that connection's flush by `deadline`; a replacement connection cannot certify
    /// discarded bytes.
    async fn finish(&mut self, deadline: Instant) -> EmitterFinishResult {
        match &self.client {
            Some(client) => self.writes.finish(client, deadline).await,
            None => Ok(EmitterFinish::NothingHeld),
        }
    }
}

#[async_trait]
impl RecordEmitter for NatsSubjectEmitter {
    async fn publish(&mut self, records: Vec<EmitterRecord>) -> PerRecordOutcome<EmitterRecordId> {
        self.writes
            .publish(
                self.client
                    .as_ref()
                    .verified("the host resumes the emitter before publishing"),
                &self.subject,
                records,
                &mut self.refusals,
            )
            .await
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::future::Future;

    use async_nats::connection::State;
    use meticulous::ResultExt as _;
    use nervix_connector::{ClientConfigKey, DeadlineElapsed, EmitterFinishError};
    use nervix_models::Timestamp;

    use super::*;
    use crate::subject::scripted_server::{DownServer, ScriptedServer, close_client};

    #[nervix_primitives::test]
    async fn credentials_admission_refusal_is_an_emitter_initialization_failure() {
        use nervix_execution::{AdmissionError, Executor, MemoryClass};

        let executor = Executor::default();
        let held = executor
            .try_reserve(
                MemoryClass::Credentials,
                executor.memory(MemoryClass::Credentials).capacity_bytes,
            )
            .expect("the fixture occupies the credentials class without allocating its capacity");
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../../docker/nats/auth-user.creds"
        );
        let policy = ParsedRetryPolicy {
            backoff: Duration::from_millis(100),
            max_backoff: Duration::from_secs(1),
        };
        let result = NatsSubjectEmitter::prepare_client(
            &executor,
            &[
                ClientConfigEntry {
                    key: "addr".into(),
                    value: "nats://127.0.0.1:1".into(),
                },
                ClientConfigEntry {
                    key: "max_message_size".into(),
                    value: "1048576".into(),
                },
                ClientConfigEntry {
                    key: "credentials_file".into(),
                    value: path.into(),
                },
            ],
            policy,
            NatsRefusals::channel(EmitterEntityCapabilities::external_outcomes_of(
                NatsSubjectEmitter::KIND,
            ))
            .0,
            nervix_connector::ClientReceiveStop::default(),
        )
        .await;
        let error = match result {
            Err(error) => error,
            Ok(_) => panic!("no bytes can be read without admission"),
        };
        assert_eq!(
            error.current_context(),
            &EmitterOpenError::Initialize {
                connector: ConnectorKind::Nats.keyword()
            }
        );
        assert!(matches!(
            error.downcast_ref::<AdmissionError>(),
            Some(AdmissionError::BudgetExhausted {
                class: "credentials",
                ..
            })
        ));
        assert!(!format!("{error:#}").contains(path));
        assert_eq!(executor.ordinary_blocking().submitted, 1);
        drop(held);
        assert_eq!(executor.memory(MemoryClass::Credentials).reserved_bytes, 0);
    }

    /// How long a check waits for what the client or the scripted server must do. Generous,
    /// because each wait ends as soon as what it waits for has happened.
    const CHECK_BOUND: Duration = Duration::from_secs(30);

    /// The `timeout_ms` of the clients whose core writes the checks hold up.
    const WRITE_TIMEOUT_MS: &str = "200";

    /// `operation`, which must end within [`CHECK_BOUND`].
    async fn bounded<T>(operation: impl Future<Output = T>) -> T {
        nervix_primitives::time::timeout(CHECK_BOUND, operation)
            .await
            .expect("the operation ends well within the check's bound")
    }

    /// A deadline [`CHECK_BOUND`] from now.
    fn check_deadline() -> Instant {
        Instant::now()
            .checked_add(CHECK_BOUND)
            .expect("thirty seconds from now is within the monotonic clock's range")
    }

    /// A core emitter publishing to subject `events` through the server at `addr`, with the client
    /// entries `config` adds to its address. Its `max_message_size` is 1 MiB unless `config` sets
    /// it.
    async fn core_emitter(addr: &str, config: &[(&str, &str)]) -> NatsSubjectEmitter {
        let policy = ParsedRetryPolicy {
            backoff: Duration::from_millis(50),
            max_backoff: Duration::from_millis(200),
        };
        let mut entries = vec![ClientConfigEntry {
            key: "addr".to_string(),
            value: addr.to_string(),
        }];
        if !config.iter().any(|(key, _)| *key == "max_message_size") {
            entries.push(ClientConfigEntry {
                key: "max_message_size".into(),
                value: "1048576".into(),
            });
        }
        for (key, value) in config {
            entries.push(ClientConfigEntry {
                key: (*key).to_string(),
                value: (*value).to_string(),
            });
        }
        let write_timeout = NatsSubjectEmitter::write_timeout(&entries)
            .expect("the checks configure a valid timeout_ms");
        let (refusals, refused) = NatsRefusals::channel(
            EmitterEntityCapabilities::external_outcomes_of(NatsSubjectEmitter::KIND),
        );
        let prepared = NatsSubjectEmitter::prepare_client(
            &nervix_execution::Executor::default(),
            &entries,
            policy,
            refusals,
            nervix_connector::ClientReceiveStop::default(),
        )
        .await
        .assured("the emitter configuration prepares");
        let client = NatsSubjectEmitter::connect_client(&prepared)
            .await
            .assured("the emitter connects to the scripted server");
        NatsSubjectEmitter {
            writes: CoreWrites::new(write_timeout),
            client: Some(client),
            prepared: None,
            subject: Subject::from("events"),
            refusals: refused,
        }
    }

    #[nervix_primitives::test]
    async fn a_refused_login_fails_the_resume_as_the_setup_s() {
        let server = ScriptedServer::start().await;
        let entries = [
            ClientConfigEntry {
                key: "addr".to_string(),
                value: server.addr(),
            },
            ClientConfigEntry {
                key: "max_message_size".into(),
                value: "1048576".into(),
            },
        ];
        let (refusals, refused) = NatsRefusals::channel(
            EmitterEntityCapabilities::external_outcomes_of(NatsSubjectEmitter::KIND),
        );
        let prepared = NatsSubjectEmitter::prepare_client(
            &nervix_execution::Executor::default(),
            &entries,
            ParsedRetryPolicy {
                backoff: Duration::from_millis(50),
                max_backoff: Duration::from_millis(200),
            },
            refusals,
            nervix_connector::ClientReceiveStop::default(),
        )
        .await
        .assured("the emitter configuration prepares");
        let mut connector = NatsSubjectEmitter {
            writes: CoreWrites::new(None),
            client: None,
            prepared: Some(prepared),
            subject: Subject::from("events"),
            refusals: refused,
        };
        let (resumed, ()) = bounded(futures_util::future::join(
            connector.resume(),
            server.refuse_login(),
        ))
        .await;
        let error = resumed.expect_err("a refused login opens no connection");
        assert_eq!(
            error.current_context(),
            &nervix_connector::EmitterLifecycleError::ResumeMisconfigured {
                connector: ConnectorKind::Nats.keyword()
            }
        );
        assert_eq!(
            error.downcast_ref::<NatsAnswer>(),
            Some(&NatsAnswer::LoginRefused)
        );
        assert!(
            connector.needs_resume(),
            "a refused login leaves the emitter unconnected"
        );
    }

    #[nervix_primitives::test]
    async fn a_refusal_the_server_sent_fails_the_next_write_and_keeps_its_records() {
        let server = ScriptedServer::start().await;
        let addr = server.addr();
        let (refused, observed) = nervix_primitives::sync::oneshot::channel();
        let script = nervix_primitives::task::spawn(async move {
            let mut connection = server.accept(1024 * 1024).await;
            connection
                .refuse("Permissions Violation for Publish to \"events\"")
                .await;
            // The client answers a ping only once it read the notice sent before it.
            connection.ping_client().await;
            refused.send(()).assured("the check waits for the refusal");
            connection
        });
        let mut connector = core_emitter(&addr, &[]).await;
        bounded(observed)
            .await
            .assured("the server sent its refusal");
        wait_for_refusal(&connector).await;
        let outcome = bounded(connector.publish(vec![record(0, b"held", &[])])).await;
        let failure = outcome
            .infrastructure_error()
            .assured("the server refused the subject, so the write stays pending");
        assert_eq!(
            failure.current_context(),
            &EmitterWriteError::Misconfigured {
                connector: ConnectorKind::Nats.keyword()
            }
        );
        assert_eq!(
            failure.downcast_ref::<NatsAnswer>(),
            Some(&NatsAnswer::Refused {
                notice: "Permissions Violation for Publish to \"events\"".to_owned(),
            })
        );
        let outcome = outcome.into_parts();
        assert!(
            outcome.delivered.is_empty(),
            "the held write delivered nothing"
        );
        assert_eq!(
            connector.writes.pending.records(),
            0,
            "the held write handed nothing to the client"
        );
        let _connection = script.await.expect("the scripted server ran");
    }

    /// Waits until the refusal the server sent reached `connector`'s watch through its client's
    /// event callback, which runs on the client's own task. A fork has read what the emitter has
    /// read, so it sees the refusal whether it arrived already or arrives later, and the emitter's
    /// own view keeps it unread until its next write takes it.
    async fn wait_for_refusal(connector: &NatsSubjectEmitter) {
        let mut fork = connector.refusals.fork();
        bounded(fork.next()).await;
    }

    /// A core emitter whose server went down after the emitter connected: the server ended the
    /// connection and refuses every one its client opens to reconnect, until it comes back.
    struct StrandedEmitter {
        connector: NatsSubjectEmitter,
        server: DownServer,
    }

    /// A [`StrandedEmitter`] whose client sets `config`, returned once its client noticed that its
    /// server went down.
    async fn stranded_core_emitter(config: &[(&str, &str)]) -> StrandedEmitter {
        let server = ScriptedServer::start().await;
        let addr = server.addr();
        let script = nervix_primitives::task::spawn(async move {
            let connection = server.greet(1024 * 1024).await;
            connection.end().await;
            server.go_down()
        });
        let connector = core_emitter(&addr, config).await;
        let server = script.await.expect("the scripted server ran");
        wait_for_state(
            connector
                .client
                .as_ref()
                .assured("the fixture is connected"),
            State::Disconnected,
        )
        .await;
        StrandedEmitter { connector, server }
    }

    /// Waits until `client`'s connection is in `state`.
    async fn wait_for_state(client: &NatsClient, state: State) {
        let reached = nervix_primitives::time::timeout(CHECK_BOUND, async {
            while client.connection_state() != state {
                nervix_primitives::task::consume_budget().await;
                nervix_primitives::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        assert!(
            reached.is_ok(),
            "the client's connection did not become {state:?}"
        );
    }

    fn record(index: usize, payload: &[u8], headers: &[(&str, &str)]) -> EmitterRecord {
        let headers = headers
            .iter()
            .map(|(name, value)| ((*name).to_string(), (*value).to_string()))
            .collect();
        EmitterRecord::new(
            EmitterRecordId::new(index),
            None,
            payload.to_vec(),
            headers,
            Timestamp::from_unix_nanos(0),
        )
    }

    #[nervix_primitives::test]
    async fn a_core_write_keeps_each_reply_subject_and_rejects_an_invalid_one() {
        let server = ScriptedServer::start().await;
        let addr = server.addr();
        let script = nervix_primitives::task::spawn(async move {
            let mut connection = server.accept(1024 * 1024).await;
            let first = connection.expect_publish().await;
            let second = connection.expect_publish().await;
            (first, second, connection)
        });
        let mut connector = core_emitter(&addr, &[]).await;
        let mut first = record(0, b"first", &[]);
        first.envelope.reply_to = Some("reply.first".to_string());
        let mut second = record(1, b"second", &[("trace", "a")]);
        second.envelope.reply_to = Some("reply.second".to_string());
        let mut invalid = record(2, b"refused", &[]);
        invalid.envelope.reply_to = Some("reply.*".to_string());
        let outcome = bounded(connector.publish(vec![first, second, invalid]))
            .await
            .into_parts();
        assert_eq!(
            outcome.delivered,
            vec![EmitterRecordId::new(0), EmitterRecordId::new(1)]
        );
        assert_eq!(outcome.rejected.len(), 1);
        assert_eq!(outcome.rejected[0].id, EmitterRecordId::new(2));
        assert!(outcome.infrastructure_error.is_none());
        let (first, second, _connection) =
            script.await.expect("both valid records reached the server");
        assert_eq!(first.reply.as_deref(), Some("reply.first"));
        assert_eq!(second.reply.as_deref(), Some("reply.second"));
        assert_eq!(first.message, b"first");
        assert_eq!(second.message, b"NATS/1.0\r\ntrace: a\r\n\r\nsecond");
    }

    /// A core write whose client cannot flush, because its server went down and refuses every
    /// reconnection, fails within the client's `timeout_ms` and names the records handed over.
    /// The failure also names the deadline it ran out of.
    #[nervix_primitives::test]
    async fn a_core_write_its_client_cannot_flush_fails_within_timeout_ms() {
        let StrandedEmitter {
            mut connector,
            server: _down,
        } = stranded_core_emitter(&[("timeout_ms", WRITE_TIMEOUT_MS)]).await;

        let outcome = bounded(connector.publish(vec![record(0, b"held", &[])]))
            .await
            .into_parts();

        assert!(
            outcome.delivered.is_empty(),
            "a record its client did not flush is not delivered"
        );
        assert!(outcome.rejected.is_empty());
        assert_eq!(outcome.lost_in_flight, vec![EmitterRecordId::new(0)]);
        let failure = outcome
            .infrastructure_error
            .expect("the flush the client could not finish fails the write");
        assert!(matches!(
            failure.current_context(),
            EmitterWriteError::Publish { connector } if *connector == ConnectorKind::Nats.keyword()
        ));
        let elapsed = failure
            .downcast_ref::<DeadlineElapsed>()
            .expect("the failure names the deadline the write ran out of");
        assert_eq!(elapsed.key, &ClientConfigKey::TIMEOUT);
        assert_eq!(elapsed.bound, Duration::from_millis(200));
        assert_eq!(printable_description(&failure), Some(elapsed.to_string()));
    }

    /// Only records handed to the client belong to the broken transfer. A locally rejected
    /// record keeps its own outcome even when the surrounding write runs out of time.
    #[nervix_primitives::test]
    async fn a_timed_out_core_write_reports_only_the_members_handed_to_its_client() {
        let StrandedEmitter {
            mut connector,
            server: _down,
        } = stranded_core_emitter(&[("timeout_ms", WRITE_TIMEOUT_MS)]).await;
        let mut rejected = record(1, b"rejected", &[]);
        rejected.envelope.reply_to = Some("reply.*".to_string());

        let outcome = bounded(connector.publish(vec![
            record(0, b"first", &[]),
            rejected,
            record(2, b"last", &[]),
        ]))
        .await
        .into_parts();

        assert!(outcome.delivered.is_empty());
        assert_eq!(outcome.rejected.len(), 1);
        assert_eq!(outcome.rejected[0].id, EmitterRecordId::new(1));
        assert_eq!(
            outcome.lost_in_flight,
            vec![EmitterRecordId::new(0), EmitterRecordId::new(2)]
        );
        let failure = outcome
            .infrastructure_error
            .assured("the write exhausted its configured deadline");
        assert!(failure.downcast_ref::<DeadlineElapsed>().is_some());
    }

    /// A reconnect discards the partly written record. Flushing the replacement connection
    /// cannot establish that this write sent the record it handed to the failed connection.
    #[nervix_primitives::test]
    async fn a_core_write_does_not_deliver_a_record_its_failed_connection_discarded() {
        const PAYLOAD_BYTES: usize = 16 * 1024 * 1024;
        const PAYLOAD_LIMIT: &str = "16777216";
        let server = ScriptedServer::with_receive_buffer(4_096).await;
        let addr = server.addr();
        let script = nervix_primitives::task::spawn(async move {
            let mut connection = server.greet(PAYLOAD_BYTES).await;
            let bytes = connection.expect_publish_prefix(b"discarded").await;
            assert_eq!(bytes, PAYLOAD_BYTES);
            connection.end().await;
            server.accept(PAYLOAD_BYTES).await
        });
        // The client takes the 16 MiB the server announces, which a 1 MiB client would refuse.
        let mut connector = core_emitter(&addr, &[("max_message_size", PAYLOAD_LIMIT)]).await;
        let mut payload = vec![b'x'; PAYLOAD_BYTES];
        payload[..9].copy_from_slice(b"discarded");

        let (outcome, connection) = bounded(async {
            futures_util::join!(connector.publish(vec![record(0, &payload, &[])]), script)
        })
        .await;

        let outcome = outcome.into_parts();
        assert!(
            outcome.delivered.is_empty(),
            "a replacement connection cannot flush the record the failed connection discarded"
        );
        assert!(outcome.rejected.is_empty());
        assert_eq!(outcome.lost_in_flight, vec![EmitterRecordId::new(0)]);
        let failure = outcome
            .infrastructure_error
            .assured("the interrupted write reports its uncertainty");
        assert_eq!(
            failure.downcast_ref::<NatsEmitterError>(),
            Some(&NatsEmitterError::ConnectionChanged {
                records: NonZeroU64::MIN,
            })
        );
        let mut connection = connection.assured("the replacement connection is greeted");
        let (retried, received) = bounded(async {
            futures_util::join!(
                connector.publish(vec![record(0, b"retry", &[])]),
                connection.expect_publish()
            )
        })
        .await;
        let retried = retried.into_parts();
        assert_eq!(retried.delivered, vec![EmitterRecordId::new(0)]);
        assert!(retried.infrastructure_error.is_none());
        assert_eq!(received.message, b"retry");
    }

    /// Finishing cannot certify the outstanding record when the connection holding its
    /// unwritten suffix ends while finish is waiting for that suffix to flush.
    #[nervix_primitives::test]
    async fn a_core_finish_does_not_certify_records_its_failed_connection_discarded() {
        const PAYLOAD_BYTES: usize = 16 * 1024 * 1024;
        const PAYLOAD_LIMIT: &str = "16777216";
        let server = ScriptedServer::with_receive_buffer(4_096).await;
        let addr = server.addr();
        let (end, ended) = nervix_primitives::sync::oneshot::channel();
        let script = nervix_primitives::task::spawn(async move {
            let mut connection = server.greet(PAYLOAD_BYTES).await;
            let bytes = connection.expect_publish_prefix(b"discarded").await;
            assert_eq!(bytes, PAYLOAD_BYTES);
            ended
                .await
                .assured("the check ends the original connection");
            connection.end().await;
            server.accept(PAYLOAD_BYTES).await
        });
        // The client takes the 16 MiB the server announces, which a 1 MiB client would refuse.
        let mut connector = core_emitter(
            &addr,
            &[
                ("timeout_ms", WRITE_TIMEOUT_MS),
                ("max_message_size", PAYLOAD_LIMIT),
            ],
        )
        .await;
        let mut payload = vec![b'x'; PAYLOAD_BYTES];
        payload[..9].copy_from_slice(b"discarded");
        let outcome = bounded(connector.publish(vec![record(0, &payload, &[])]))
            .await
            .into_parts();
        assert!(outcome.delivered.is_empty());
        assert!(outcome.infrastructure_error.is_some());

        let finish = connector.finish(check_deadline());
        futures_util::pin_mut!(finish);
        assert!(futures_util::poll!(finish.as_mut()).is_pending());
        end.send(()).assured("the original connection waits to end");
        let (finished, connection) = bounded(async { futures_util::join!(finish, script) }).await;
        let _connection = connection.assured("the replacement connection is greeted");

        let failure = match finished {
            Err(failure) => failure,
            Ok(finished) => panic!("the interrupted connection cannot certify {finished:?}"),
        };
        assert_eq!(
            *failure.current_context(),
            EmitterFinishError::Flush {
                connector: ConnectorKind::Nats.keyword()
            }
        );
        assert_eq!(
            failure.downcast_ref::<NatsEmitterError>(),
            Some(&NatsEmitterError::ConnectionChanged {
                records: NonZeroU64::MIN,
            })
        );
    }

    /// A write after one that ran out of `timeout_ms` first waits for the client to flush what it
    /// still holds, and hands the client none of its own records while it cannot. The client
    /// therefore never queues a second copy behind the record it holds: once its server is back it
    /// sends that record once, and then the record of the write that found it flushed.
    #[nervix_primitives::test]
    async fn a_core_write_flushes_what_its_client_still_holds_before_it_hands_over_more() {
        let StrandedEmitter {
            mut connector,
            server,
        } = stranded_core_emitter(&[("timeout_ms", WRITE_TIMEOUT_MS)]).await;
        let held = bounded(connector.publish(vec![record(0, b"held", &[])]))
            .await
            .into_parts();
        assert!(
            held.infrastructure_error.is_some(),
            "the first write runs out of timeout_ms"
        );
        let refused = bounded(connector.publish(vec![record(0, b"refused", &[])]))
            .await
            .into_parts();
        assert!(refused.delivered.is_empty());
        assert!(refused.lost_in_flight.is_empty());
        assert!(
            refused.infrastructure_error.is_some(),
            "the client still cannot flush the record it holds"
        );

        let script = nervix_primitives::task::spawn(async move {
            let server = server.come_back().await;
            let mut connection = server.accept(1024 * 1024).await;
            let first = connection.expect_publish().await;
            let second = connection.expect_publish().await;
            (first.message, second.message, connection)
        });
        wait_for_state(
            connector
                .client
                .as_ref()
                .assured("the fixture is connected"),
            State::Connected,
        )
        .await;
        let next = bounded(connector.publish(vec![record(0, b"next", &[])]))
            .await
            .into_parts();

        assert_eq!(next.delivered, vec![EmitterRecordId::new(0)]);
        assert!(next.infrastructure_error.is_none());
        let (first, second, _connection) = script.await.expect("the scripted server ran");
        assert_eq!(first, b"held");
        assert_eq!(
            second, b"next",
            "the write that found the client holding a record handed over none of its own"
        );
    }

    /// Finishing a core emitter whose write ran out of `timeout_ms` flushes what its client still
    /// holds by the finish deadline, which sends the record once the server is back.
    #[nervix_primitives::test]
    async fn finishing_a_core_emitter_sends_what_a_stalled_write_left_with_its_client() {
        let StrandedEmitter {
            mut connector,
            server,
        } = stranded_core_emitter(&[("timeout_ms", WRITE_TIMEOUT_MS)]).await;
        let held = bounded(connector.publish(vec![record(0, b"held", &[])]))
            .await
            .into_parts();
        assert!(
            held.infrastructure_error.is_some(),
            "the write runs out of timeout_ms"
        );

        let script = nervix_primitives::task::spawn(async move {
            let server = server.come_back().await;
            let mut connection = server.accept(1024 * 1024).await;
            let publish = connection.expect_publish().await;
            (publish.message, connection)
        });
        let finished = bounded(connector.finish(check_deadline())).await;

        assert!(
            matches!(finished, Ok(EmitterFinish::Flushed)),
            "{finished:?}"
        );
        let (message, _connection) = script.await.expect("the scripted server ran");
        assert_eq!(message, b"held");
    }

    /// Finishing a core emitter whose client still holds the records of a write that ran out of
    /// `timeout_ms` when the finish deadline passes counts them.
    #[nervix_primitives::test]
    async fn finishing_a_core_emitter_counts_what_its_client_still_holds_at_the_deadline() {
        let StrandedEmitter {
            mut connector,
            server: _down,
        } = stranded_core_emitter(&[("timeout_ms", WRITE_TIMEOUT_MS)]).await;
        let held =
            bounded(connector.publish(vec![record(0, b"first", &[]), record(1, b"second", &[])]))
                .await
                .into_parts();
        assert!(
            held.infrastructure_error.is_some(),
            "the write runs out of timeout_ms"
        );

        let deadline = Instant::now()
            .checked_add(Duration::from_millis(200))
            .expect("a moment from now is within the monotonic clock's range");
        let finished = bounded(connector.finish(deadline)).await;

        let failure = match finished {
            Ok(finished) => {
                panic!("a client that cannot flush leaves its records unsent, not {finished:?}")
            }
            Err(failure) => failure,
        };
        assert_eq!(
            *failure.current_context(),
            EmitterFinishError::Unsent {
                connector: ConnectorKind::Nats.keyword(),
                records: 2
            }
        );
    }

    /// A core write delivers the records its client flushed, writes a record's headers into its
    /// message and refuses for good a record above the server's `max_payload`.
    #[nervix_primitives::test]
    async fn a_core_write_delivers_what_its_client_flushed_and_refuses_a_record_above_max_payload()
    {
        let server = ScriptedServer::start().await;
        let addr = server.addr();
        let script = nervix_primitives::task::spawn(async move {
            let mut connection = server.accept(64).await;
            let plain = connection.expect_publish().await;
            let tagged = connection.expect_publish().await;
            (plain.message, tagged.message, connection)
        });
        let mut connector = core_emitter(&addr, &[("timeout_ms", WRITE_TIMEOUT_MS)]).await;

        let outcome = bounded(connector.publish(vec![
            record(0, b"plain", &[]),
            record(1, &[b'x'; 128], &[]),
            record(2, b"tagged", &[("trace", "a")]),
        ]))
        .await
        .into_parts();

        assert_eq!(
            outcome.delivered,
            vec![EmitterRecordId::new(0), EmitterRecordId::new(2)]
        );
        let rejected = outcome
            .rejected
            .iter()
            .map(|rejected| (rejected.id, rejected.error.class))
            .collect::<Vec<_>>();
        assert_eq!(
            rejected,
            vec![(
                EmitterRecordId::new(1),
                nervix_models::RejectedErrorClass::DestinationLimit
            )]
        );
        assert!(outcome.infrastructure_error.is_none());
        let (plain, tagged, _connection) = script.await.expect("the scripted server ran");
        assert_eq!(plain, b"plain");
        assert_eq!(tagged, b"NATS/1.0\r\ntrace: a\r\n\r\ntagged");
    }

    /// A client without `timeout_ms` bounds no core write: a write whose client cannot flush
    /// waits until its server is back, and then delivers its record.
    #[nervix_primitives::test]
    async fn a_core_write_without_timeout_ms_waits_until_its_server_is_back() {
        let StrandedEmitter {
            mut connector,
            server,
        } = stranded_core_emitter(&[]).await;
        let script = async move {
            // The outage outlasts the bound the other checks configure.
            nervix_primitives::time::sleep(Duration::from_millis(500)).await;
            let server = server.come_back().await;
            let mut connection = server.accept(1024 * 1024).await;
            let publish = connection.expect_publish().await;
            (publish.message, connection)
        };

        let (outcome, (message, _connection)) = bounded(async {
            futures_util::join!(connector.publish(vec![record(0, b"waited", &[])]), script)
        })
        .await;

        let outcome = outcome.into_parts();
        assert_eq!(outcome.delivered, vec![EmitterRecordId::new(0)]);
        assert!(outcome.infrastructure_error.is_none());
        assert_eq!(message, b"waited");
    }

    #[nervix_primitives::test]
    async fn a_core_write_to_a_closed_client_keeps_the_driver_publish_error() {
        let server = ScriptedServer::start().await;
        let addr = server.addr();
        let script = nervix_primitives::task::spawn(server.accept(1024 * 1024));
        let mut emitter = bounded(core_emitter(&addr, &[])).await;
        let _connection = script.await.assured("the server greeted the client");
        close_client(
            emitter.client.as_ref().assured("the fixture is connected"),
            CHECK_BOUND,
        )
        .await;

        let outcome = bounded(emitter.publish(vec![record(0, b"event", &[])]))
            .await
            .into_parts();
        assert!(outcome.delivered.is_empty());
        assert!(outcome.rejected.is_empty());
        assert!(outcome.lost_in_flight.is_empty());
        let failure = outcome
            .infrastructure_error
            .assured("the client refused the publish");
        assert!(matches!(
            failure.current_context(),
            EmitterWriteError::Publish { .. }
        ));
        assert_eq!(
            failure.downcast_ref::<NatsEmitterError>(),
            Some(&NatsEmitterError::Publish)
        );
        let driver = failure
            .downcast_ref::<NatsPublishError>()
            .assured("the report keeps the driver's publish error");
        assert_eq!(driver.kind(), NatsPublishErrorKind::Send);
    }

    /// Finishing a core emitter whose client closed while it still held a record reports the
    /// client's failure with the driver's flush error beneath.
    #[nervix_primitives::test]
    async fn finishing_a_core_emitter_whose_client_closed_reports_its_failed_flush() {
        let StrandedEmitter {
            mut connector,
            server,
        } = stranded_core_emitter(&[("timeout_ms", WRITE_TIMEOUT_MS)]).await;
        let held = bounded(connector.publish(vec![record(0, b"held", &[])]))
            .await
            .into_parts();
        assert!(
            held.infrastructure_error.is_some(),
            "the write runs out of timeout_ms"
        );
        let script = nervix_primitives::task::spawn(async move {
            let server = server.come_back().await;
            let mut connection = server.accept(1024 * 1024).await;
            let publish = connection.expect_publish().await;
            (publish.message, connection)
        });
        let (message, _connection) = script.await.expect("the scripted server ran");
        assert_eq!(message, b"held");
        close_client(
            connector
                .client
                .as_ref()
                .assured("the fixture is connected"),
            CHECK_BOUND,
        )
        .await;

        let finished = bounded(connector.finish(check_deadline())).await;

        let failure = match finished {
            Ok(finished) => panic!("a closed client cannot flush, not {finished:?}"),
            Err(failure) => failure,
        };
        assert_eq!(
            *failure.current_context(),
            EmitterFinishError::Flush {
                connector: ConnectorKind::Nats.keyword()
            }
        );
        assert!(
            failure
                .downcast_ref::<async_nats::client::FlushError>()
                .is_some(),
            "the failure keeps the driver's flush error: {failure:?}"
        );
    }

    /// Every record of a completed core write was flushed to the client's socket, so finishing
    /// the emitter has nothing to send.
    #[nervix_primitives::test]
    async fn finishing_a_core_emitter_whose_writes_flushed_has_nothing_to_send() {
        let server = ScriptedServer::start().await;
        let addr = server.addr();
        let script = nervix_primitives::task::spawn(async move {
            let mut connection = server.accept(1024 * 1024).await;
            let publish = connection.expect_publish().await;
            (publish.message, connection)
        });
        let mut connector = core_emitter(&addr, &[("timeout_ms", WRITE_TIMEOUT_MS)]).await;

        let outcome = bounded(connector.publish(vec![record(0, b"sent", &[])]))
            .await
            .into_parts();
        let finished = bounded(connector.finish(check_deadline())).await;

        assert_eq!(outcome.delivered, vec![EmitterRecordId::new(0)]);
        assert!(
            matches!(finished, Ok(EmitterFinish::NothingHeld)),
            "{finished:?}"
        );
        let (message, _connection) = script.await.expect("the scripted server ran");
        assert_eq!(message, b"sent");
    }

    #[test]
    fn a_core_write_takes_the_bound_the_clients_timeout_ms_sets() {
        let configured = NatsSubjectEmitter::write_timeout(&[ClientConfigEntry {
            key: "timeout_ms".to_string(),
            value: "1500".to_string(),
        }])
        .expect("1500 ms is a valid deadline")
        .expect("the client sets timeout_ms");
        assert_eq!(configured.key(), &ClientConfigKey::TIMEOUT);
        assert_eq!(configured.bound(), Duration::from_millis(1500));

        let omitted =
            NatsSubjectEmitter::write_timeout(&[]).expect("a client may leave timeout_ms out");
        assert_eq!(
            omitted, None,
            "without the key a core write waits for its flush"
        );
    }

    #[test]
    fn a_timeout_ms_that_breaks_the_deadline_rule_fails_the_start_as_configuration() {
        for value in ["0", "-1", "1.5", "1s", ""] {
            let failure = NatsSubjectEmitter::write_timeout(&[ClientConfigEntry {
                key: "timeout_ms".to_string(),
                value: value.to_string(),
            }])
            .expect_err("the value breaks the deadline rule");
            assert_eq!(
                *failure.current_context(),
                EmitterOpenError::InvalidConfiguration {
                    connector: ConnectorKind::Nats.keyword()
                },
                "{value:?}"
            );
            assert!(
                matches!(
                    failure.downcast_ref::<nervix_connector::ClientConfigError>(),
                    Some(nervix_connector::ClientConfigError::InvalidDeadline {
                        key: "timeout_ms"
                    })
                ),
                "{value:?}: {failure:?}"
            );
        }
    }

    #[test]
    fn only_core_max_payload_is_a_record_rejection() {
        let oversized = NatsPublishError::new(NatsPublishErrorKind::MaxPayloadExceeded);
        let invalid_subject = NatsPublishError::new(NatsPublishErrorKind::InvalidSubject);

        assert!(NatsSubjectEmitter::is_core_record_rejection(&oversized));
        assert!(!NatsSubjectEmitter::is_core_record_rejection(
            &invalid_subject
        ));
    }

    /// The first printable attachment of `failure`: the description an emitter shows as its
    /// transient error.
    fn printable_description(failure: &Report<EmitterWriteError>) -> Option<String> {
        for frame in failure.frames() {
            if let error_stack::FrameKind::Attachment(error_stack::AttachmentKind::Printable(
                attachment,
            )) = frame.kind()
            {
                return Some(attachment.to_string());
            }
        }
        None
    }

    #[test]
    fn connection_delay_uses_declared_exponential_policy() {
        let policy = ParsedRetryPolicy {
            backoff: Duration::from_millis(125),
            max_backoff: Duration::from_secs(1),
        };

        assert_eq!(
            NatsSubjectEmitter::connection_delay(policy, 1, false),
            Duration::ZERO
        );
        assert_eq!(
            NatsSubjectEmitter::connection_delay(policy, 2, false),
            Duration::from_millis(125)
        );
        assert_eq!(
            NatsSubjectEmitter::connection_delay(policy, 1, true),
            Duration::from_millis(125)
        );
        assert_eq!(
            NatsSubjectEmitter::connection_delay(policy, 2, true),
            Duration::from_millis(250)
        );
        assert_eq!(
            NatsSubjectEmitter::connection_delay(policy, 4, true),
            Duration::from_secs(1)
        );
        assert_eq!(
            NatsSubjectEmitter::connection_delay(policy, 50, true),
            Duration::from_secs(1)
        );
    }
}
