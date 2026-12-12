//! Kafka ingestor and emitter connector.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Kafka consumer and producer configuration, ingestor polling and offset handling,
//!   consumer and producer retirement off the async workers, record and header publication, the
//!   create time each record carries from its envelope's `TIMESTAMP`, read-only destination
//!   verification, native queue capacity and
//!   admission backpressure, delivery-report classification, the records the producer holds until
//!   their delivery reports are served, the delivery bound a confirmed publish gives the producer,
//!   the purge through which a failed confirmed publish gives up the records the producer still
//!   holds, the end librdkafka puts to a producer and the producer an emitter opens in its place,
//!   and producer queue shutdown.
//! - **Depends on.** The connector contract and its confirmation window, vocabulary values, the
//!   bounded executor, `error-stack`, Tokio, and `rust-rdkafka`.
//! - **Must not know.** Runtime batches, relays, branches, schedules, registry state, or another
//!   connector implementation.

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
        reason = "the Kafka topic emitter admits producer creation, partition lookups and \
                  destruction through its node's bounded executor"
    )
)]

#[cfg(feature = "testing")]
#[doc(hidden)]
pub use rdkafka as testing_rdkafka;

mod delivery;
mod ingestor;
mod outcomes;
mod retirement;
mod settings;
use std::{
    convert::Infallible,
    future::Future,
    num::{NonZeroU32, NonZeroU64},
    ops::Deref,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

use arch_into::ArchInto as _;
use async_trait::async_trait;
use delivery::{HandedOverRecord, KafkaDeliveryReport, KafkaProducerContext};
use error_stack::{Report, ResultExt as _};
pub use ingestor::{
    KafkaGroupCommit, KafkaTopicIngestor, KafkaTopicIngestorError, KafkaTopicIngestorMessage,
    KafkaTopicIngestorOffsetMode, KafkaTopicIngestorPlan, TopicPartitionInspector,
};
// Criterion measures the per-partition folds an acknowledgement and a rejection run.
#[cfg(feature = "benchmarks")]
pub use ingestor::{earliest_message_offsets, latest_positions};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector::{
    AckConfirmation, BrokerAnswer, BrokerPublishingMode, BrokerVerdict, ConfirmationWindow,
    EmitterFinish, EmitterFinishError, EmitterFinishResult, EmitterHost, EmitterLifecycle,
    EmitterLifecycleError, EmitterLifecycleResult, EmitterLifecycleStep, EmitterOpenError,
    EmitterRecord, EmitterRecordId, EmitterResume, EmitterStartResult, EmitterWriteError,
    EmitterWriteResult, EntityVerification, EntityVerificationError, MissingExternalEntity,
    PerRecordOutcome, RecordEmitter, RejectedEmitterMember,
};
use nervix_execution::{Executor, MemoryClass};
use nervix_models::{
    ClientConfigBlock, ClientConfigEntry, ClientConfigOwner, ClientConfigPresence, ConnectorKind,
    ConnectorOutcome, ExternalErrorCode, KafkaTopicName, Timestamp,
};
use nervix_primitives::{
    sync::{StdArc, oneshot},
    time::{Instant, sleep, timeout_at},
};
use outcomes::{emitter_outcome, names_missing_topic};
use rdkafka::{
    config::ClientConfig,
    error::{KafkaError, RDKafkaErrorCode},
    message::{Header as KafkaHeader, OwnedHeaders},
    producer::{BaseRecord, Producer, PurgeConfig, ThreadedProducer},
};
use retirement::{NativeClient, RetirementCharge, Retiring};
pub use settings::{
    KafkaDomainAssignmentRetry, KafkaTopicIngestorSettings, KafkaTopicSettingsError,
};
use thiserror::Error;
use tracing::warn;

/// What a Kafka emitter calls the entity it writes to, where it names a topic that does not exist
/// or that it may not use.
const TOPIC: &str = "topic";

/// The librdkafka property that bounds how long the producer keeps trying to deliver a record it
/// took, its own retries included, under the one name a Kafka client accepts for it.
const DELIVERY_TIMEOUT_PROPERTY: &str = "delivery.timeout.ms";

/// The librdkafka property that, set to `true`, withholds the delivery report of every record the
/// broker took.
const ONLY_ERROR_REPORTS_PROPERTY: &str = "delivery.report.only.error";

/// The longest `delivery.timeout.ms` librdkafka accepts, which it holds as a C `int` of
/// milliseconds.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "librdkafka holds delivery.timeout.ms as a C int of milliseconds, so i32::MAX \
                  milliseconds is the longest it accepts"
    )
)]
const LONGEST_MESSAGE_TIMEOUT_MILLIS: u32 = i32::MAX.unsigned_abs();

/// Nanoseconds in one millisecond, the unit `delivery.timeout.ms` counts in.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "a millisecond, the unit delivery.timeout.ms and a Kafka record's timestamp \
                  count in, is a million nanoseconds"
    )
)]
const NANOS_PER_MILLI: u32 = 1_000_000;

/// Applies the shared and use-specific entries the host prepared, followed by the missing driver
/// defaults from the same declaration. The defaults record librdkafka's current byte bounds.
fn driver_config(entries: &[ClientConfigEntry], block: ClientConfigBlock) -> ClientConfig {
    let mut config = ClientConfig::new();
    for entry in entries {
        config.set(&entry.key, &entry.value);
    }
    let schema = ConnectorKind::Kafka
        .client()
        .assured("the Kafka connector declares a configured client")
        .config;
    for key in schema.keys() {
        if key.owner == ClientConfigOwner::Driver
            && (key.block == ClientConfigBlock::Global || key.block == block)
            && let ClientConfigPresence::Defaulted(default) = key.presence
            && config.get(key.name).is_none()
        {
            config.set(key.name, default);
        }
    }
    config
}

/// The native queue byte limit, expressed by librdkafka in kibibytes.
const QUEUE_CAPACITY_PROPERTY: &str = "queue.buffering.max.kbytes";

/// A delivery callback can wake its waiter before librdkafka frees the native message's queue
/// place. Recheck that short interval cooperatively; ACK TIMEOUT bounds the complete wait.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the connector contract publishes that a confirmed Kafka publish checks queue \
                  admission again at one-millisecond intervals once no window answer remains"
    )
)]
const QUEUE_RECHECK_INTERVAL: Duration = Duration::from_millis(1);

pub struct KafkaTopicEmitterConfig {
    pub config: Vec<ClientConfigEntry>,
    pub topic: KafkaTopicName,
    pub mode: BrokerPublishingMode,
    pub partition_from_branch: bool,
}

/// The librdkafka producer a Kafka emitter publishes through.
struct KafkaProducer {
    native: ThreadedProducer<KafkaProducerContext>,
    /// Closes once `native` is destroyed, since fields drop in the order they are declared, which
    /// is what a [`KafkaProducerDestruction`] waits for. Nothing is ever sent through it.
    _destroyed: oneshot::Sender<Infallible>,
}

impl Deref for KafkaProducer {
    type Target = ThreadedProducer<KafkaProducerContext>;

    fn deref(&self) -> &Self::Target {
        &self.native
    }
}

/// Destroying a producer is native work that waits. rust-rdkafka first stops the producer's
/// polling thread, which finishes its current poll of up to 100 milliseconds and any delivery
/// callback it is serving. It then purges the records the producer still queues or has in flight
/// and flushes for up to 500 milliseconds so their reports are served, and librdkafka joins its
/// threads last.
impl NativeClient for KafkaProducer {
    const ROLE: &'static str = "producer";
}

/// Resolves once the producer it was created with is destroyed.
struct KafkaProducerDestruction {
    destroyed: oneshot::Receiver<Infallible>,
}

impl Future for KafkaProducerDestruction {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<()> {
        match Pin::new(&mut self.destroyed).poll(context) {
            Poll::Ready(Ok(never)) => match never {},
            Poll::Ready(Err(_closed)) => Poll::Ready(()),
            Poll::Pending => Poll::Pending,
        }
    }
}

/// What an emitter creates its producers from, and what it knows of the one it has. Publishing
/// reads hardly any of it, so it stays in one box beside the producer.
struct KafkaProducerPreparation {
    config: StdArc<ClientConfig>,
    executor: Executor,
    metadata: KafkaTopicMetadata,
    partition_from_branch: bool,
    /// Resolves once the last creation fails or its producer is destroyed. Taking this before
    /// creation also orders a retry after native work whose caller stopped waiting.
    destruction: Option<KafkaProducerDestruction>,
    standing: KafkaProducerStanding,
}

/// How far a `NO ACK` publish trusts the emitter's producer with records it keeps no copy of.
///
/// A producer takes a record into its queue before its broker refuses it an id, and gives the
/// record up once it did. A `NO ACK` publish delivers a record once the producer takes it, so one
/// that handed everything to each producer it opens would lose everything for as long as the broker
/// refuses them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum KafkaProducerStanding {
    /// Every record is handed over without awaiting its report.
    Trusted,
    /// The producer replaced one librdkafka ended, and its broker has not answered a record of it
    /// yet. A publish hands it one record and keeps it until the broker answers.
    OnTrial,
}

/// Why librdkafka ended a producer for good.
///
/// Only an idempotent producer is ended: librdkafka ends it when it can no longer promise that the
/// broker stores each record once and in order, such as when the broker answers a record out of
/// sequence, or when the broker does not let it write idempotently at all. An ended producer takes
/// no record any more. librdkafka gives back the records it queued, and answers the ones it sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error("librdkafka ended the {connector} producer for good: {code}", connector = ConnectorKind::Kafka)]
struct KafkaProducerEnded {
    code: RDKafkaErrorCode,
}

#[derive(Debug, Error)]
#[error("{connector} producer dropped the record without a delivery report", connector = ConnectorKind::Kafka)]
struct KafkaDeliveryReportDropped;

/// The end of a producer, with librdkafka's own account of it.
struct KafkaProducerEnd {
    ended: KafkaProducerEnded,
    reason: String,
}

impl KafkaProducerEnd {
    /// How librdkafka ended `producer`, or nothing while it takes records.
    fn of(producer: &KafkaProducer) -> Option<Self> {
        let (code, reason) = producer.client().fatal_error()?;
        Some(Self {
            ended: KafkaProducerEnded { code },
            reason,
        })
    }

    /// Whether the broker refuses the client, which its operator repairs, rather than one producer
    /// of it, which another one replaces.
    fn outcome(&self) -> ConnectorOutcome {
        match emitter_outcome(Some(self.ended.code)) {
            ConnectorOutcome::Misconfiguration => ConnectorOutcome::Misconfiguration,
            ConnectorOutcome::RecordRejection | ConnectorOutcome::Transient => {
                ConnectorOutcome::Transient
            }
        }
    }

    /// How the emitter describes the end.
    fn description(&self) -> String {
        format!(
            "{} producer ended for good: {}",
            ConnectorKind::Kafka,
            self.reason
        )
    }

    /// `failure`, the failure of a publish whose producer ended this way, as the emitter reports
    /// it: under the end, which every record the producer gave back shares, and the code the broker
    /// ended it with, where one did.
    fn explain(self, failure: Report<EmitterWriteError>) -> Report<EmitterWriteError> {
        let failed = match self.outcome() {
            ConnectorOutcome::Misconfiguration => EmitterWriteError::Misconfigured {
                connector: ConnectorKind::Kafka.keyword(),
            },
            ConnectorOutcome::Transient | ConnectorOutcome::RecordRejection => {
                EmitterWriteError::Publish {
                    connector: ConnectorKind::Kafka.keyword(),
                }
            }
        };
        let description = self.description();
        let code = KafkaTopicEmitter::broker_code_name(self.ended.code);
        let mut failure = failure.change_context(self.ended).change_context(failed);
        if let Some(code) = code {
            failure = failure.attach(code);
        }
        failure.attach_printable(description)
    }

    /// The failure of a resume that cannot replace the producer yet, because the broker has not
    /// answered `records` of the records it sent.
    fn unanswered(self, records: u64) -> Report<EmitterLifecycleError> {
        let failed = match self.outcome() {
            ConnectorOutcome::Misconfiguration => EmitterLifecycleError::ResumeMisconfigured {
                connector: ConnectorKind::Kafka.keyword(),
            },
            ConnectorOutcome::Transient | ConnectorOutcome::RecordRejection => {
                EmitterLifecycleError::Resume {
                    connector: ConnectorKind::Kafka.keyword(),
                }
            }
        };
        let description = format!(
            "{}; the broker has not answered {records} of the records it sent",
            self.description()
        );
        Report::new(self.ended)
            .change_context(KafkaProducerUnanswered { records })
            .change_context(failed)
            .attach_printable(description)
    }
}

/// Why a Kafka emitter keeps a producer librdkafka ended for now: destroying it would give up
/// records it sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error("the ended {connector} producer awaits the answers to {records} records it sent", connector = ConnectorKind::Kafka)]
struct KafkaProducerUnanswered {
    records: u64,
}

pub struct KafkaTopicEmitter {
    /// Absent until the emitter's first resume, and while a resume replaces a producer librdkafka
    /// ended. Shared with the partition lookups the emitter admits, and whichever lets the producer
    /// go last retires it.
    producer: Option<Retiring<KafkaProducer>>,
    preparation: Box<KafkaProducerPreparation>,
    topic: Box<str>,
    mode: BrokerPublishingMode,
    /// librdkafka's validated payload-byte capacity, resolved once with the producer's config.
    #[cfg_attr(
        nervix_lint,
        nervix::state(
            installed,
            reason = "the producer's native queue capacity is resolved once at construction"
        )
    )]
    queue_capacity_bytes: NonZeroU64,
}

/// The bounded metadata lookup used for destination verification and explicit partition routing.
struct KafkaTopicMetadata {
    timeout: Duration,
}

#[derive(Debug, Error)]
enum KafkaTopicMetadataError {
    #[error("{connector} partition metadata admission failed", connector = ConnectorKind::Kafka)]
    Admission,
    #[error("{connector} partition metadata execution failed", connector = ConnectorKind::Kafka)]
    Execution,
    #[error("{connector} partition metadata was cancelled", connector = ConnectorKind::Kafka)]
    Cancelled,
    #[error("{connector} topic '{topic}' has no usable destination partitions", connector = ConnectorKind::Kafka)]
    Partitions { topic: Box<str> },
}

impl KafkaTopicMetadata {
    fn new(native: &rdkafka::config::NativeClientConfig) -> EmitterStartResult<Self> {
        let value = native
            .get("socket.timeout.ms")
            .map_err(KafkaTopicEmitter::invalid_configuration)?;
        let milliseconds = value
            .parse::<u32>()
            .assured("librdkafka validates and renders a bounded positive socket timeout");
        Ok(Self {
            timeout: Duration::from_millis(u64::from(milliseconds)),
        })
    }

    async fn partition_count(
        &self,
        executor: &Executor,
        producer: &Retiring<KafkaProducer>,
        topic: &str,
    ) -> Result<u32, Report<KafkaTopicMetadataError>> {
        let timeout = self.timeout;
        let producer = producer.clone();
        let topic = topic.to_owned().into_boxed_str();
        let topic_bytes = topic.len();
        let operation =
            move |_charge: nervix_execution::Reservation,
                  cancellation: &nervix_execution::Cancellation| {
                if cancellation.is_cancelled() {
                    return Err(Report::new(KafkaTopicMetadataError::Cancelled));
                }
                // The broker's own `socket.timeout.ms` bounds the metadata call from when it
                // starts; the wait for a connector worker before it is this node's backpressure.
                let metadata = producer.client().fetch_metadata(Some(&topic), timeout);
                if cancellation.is_cancelled() {
                    return Err(Report::new(KafkaTopicMetadataError::Cancelled));
                }
                let metadata = metadata
                    .map_err(|source| producer.context().explain_metadata_failure(source))
                    .change_context_lazy(|| KafkaTopicMetadataError::Partitions {
                        topic: topic.clone(),
                    })?;
                producer.context().clear_authentication_failure();
                let topic_metadata = metadata
                    .topics()
                    .iter()
                    .find(|candidate| candidate.name() == topic.as_ref())
                    .ok_or_else(|| {
                        Report::new(KafkaTopicMetadataError::Partitions {
                            topic: topic.clone(),
                        })
                    })?;
                if let Some(error) = topic_metadata.error() {
                    return Err(Report::new(KafkaError::MetadataFetch(error.into()))
                        .change_context(KafkaTopicMetadataError::Partitions { topic }));
                }
                let count = u32::try_from(topic_metadata.partitions().len())
                    .assured("native partition counts fit u32");
                if count == 0 {
                    return Err(Report::new(KafkaTopicMetadataError::Partitions { topic }));
                }
                Ok(count)
            };
        let charge_bytes = std::mem::size_of_val(&operation)
            .checked_add(topic_bytes)
            .assured("the charged job is held in memory");
        // A full commands class holds the lookup back like a full queue: this node's own
        // backpressure, which the broker's timeout does not count.
        let charge = executor
            .reserve(MemoryClass::Commands, charge_bytes.arch_into())
            .await
            .change_context(KafkaTopicMetadataError::Admission)?;
        executor
            .connector_blocking_permit()
            .await
            .run(charge, operation)
            .await
            .change_context(KafkaTopicMetadataError::Execution)?
    }
}

/// Why a Kafka emitter could not create its producer, beneath the emitter's start failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
enum KafkaProducerStartError {
    /// The node's commands budget did not grant the charge of the job that will destroy the
    /// producer, so the producer is not created. A full budget only holds the creation back; this
    /// is a charge the budget can never grant, and it judged nothing of the emitter.
    #[error(
        "the {connector} producer cannot reserve the job that will destroy it",
        connector = ConnectorKind::Kafka
    )]
    RetirementAdmission,
    #[error("the {connector} producer's creation job failed", connector = ConnectorKind::Kafka)]
    CreationJob,
    #[error("librdkafka could not create the {connector} producer", connector = ConnectorKind::Kafka)]
    Creation,
}

/// Why a full native queue could not provide a place after every current-window answer settled.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
enum KafkaQueueWaitError {
    #[error("{connector} producer queue did not admit the record within ACK TIMEOUT {}", humantime::format_duration(*.timeout), connector = ConnectorKind::Kafka)]
    TimedOut { timeout: Duration },
    #[error("ACK TIMEOUT {} for {connector} producer queue admission is past the monotonic clock's range", humantime::format_duration(*.timeout), connector = ConnectorKind::Kafka)]
    DeadlineOutOfRange { timeout: Duration },
}

/// How long librdkafka keeps trying to deliver a record a confirmed publish handed it, in the
/// whole milliseconds `delivery.timeout.ms` counts.
///
/// A confirmed publish stops waiting for a record's answer `ACK TIMEOUT` after it handed the
/// record over, so librdkafka stops trying to deliver it after the same `ACK TIMEOUT`, rounded up
/// to the millisecond it counts in, instead of retrying for its five-minute default. librdkafka
/// checks that bound only about once a second, though, so a publish that stops waiting also gives
/// up what the producer still holds before the host's retry sends the record again; see
/// [`KafkaTopicEmitter::give_up`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct KafkaMessageTimeout {
    millis: u32,
}

/// Why a confirmed publish's `ACK TIMEOUT` cannot bound how long librdkafka tries to deliver a
/// record.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "the conversion returns a pure range validation refusal"
    )
)]
enum KafkaMessageTimeoutError {
    /// A zero `ACK TIMEOUT` would set `delivery.timeout.ms` to `0`, which librdkafka reads as no
    /// bound at all.
    #[error("ACK TIMEOUT 0s cannot bound librdkafka's delivery of a record")]
    Zero,
    /// librdkafka cannot hold a `delivery.timeout.ms` this long.
    #[error(
        "ACK TIMEOUT {} is longer than the {LONGEST_MESSAGE_TIMEOUT_MILLIS}ms librdkafka's \
         delivery.timeout.ms can hold",
        humantime::format_duration(*.timeout)
    )]
    TooLong { timeout: Duration },
}

impl TryFrom<Duration> for KafkaMessageTimeout {
    type Error = KafkaMessageTimeoutError;

    fn try_from(timeout: Duration) -> Result<Self, Self::Error> {
        let whole_millis = timeout.as_millis();
        let rounded_millis = if timeout.subsec_nanos().is_multiple_of(NANOS_PER_MILLI) {
            whole_millis
        } else {
            whole_millis
                .checked_add(1)
                .assured("a duration's whole milliseconds stay far below u128::MAX")
        };
        let Ok(millis) = u32::try_from(rounded_millis) else {
            return Err(KafkaMessageTimeoutError::TooLong { timeout });
        };
        if millis > LONGEST_MESSAGE_TIMEOUT_MILLIS {
            return Err(KafkaMessageTimeoutError::TooLong { timeout });
        }
        if millis == 0 {
            return Err(KafkaMessageTimeoutError::Zero);
        }
        Ok(Self { millis })
    }
}

/// The earliest time a Kafka record carries, in Unix milliseconds: the Unix epoch's first
/// millisecond. librdkafka reads a zero timestamp as the time it takes the record, and a Kafka
/// record carries no time before the epoch.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "librdkafka reads a zero record timestamp as the time it takes the record, and a \
                  Kafka record carries no time before the Unix epoch"
    )
)]
const FIRST_RECORD_MILLIS: i64 = 1;

/// The time a Kafka record carries as its `CreateTime`, in the whole Unix milliseconds Kafka
/// counts, from the `TIMESTAMP` its record's envelope sets.
///
/// A timestamp counts nanoseconds, so a record carries the millisecond that contains it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct KafkaCreateTime {
    /// At least [`FIRST_RECORD_MILLIS`].
    unix_millis: i64,
}

/// Why a record's `TIMESTAMP` cannot be the time its Kafka record carries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "the conversion returns a pure range validation refusal"
    )
)]
enum KafkaCreateTimeError {
    /// The millisecond that contains the timestamp is not after the Unix epoch.
    #[error(
        "{connector} record timestamp {} precedes {}, the earliest time a {connector} record carries",
        .timestamp.to_rfc3339(),
        KafkaCreateTime::FIRST.timestamp().to_rfc3339(),
        connector = ConnectorKind::Kafka
    )]
    BeforeFirstMillisecond { timestamp: Timestamp },
}

impl KafkaCreateTime {
    /// The earliest time a Kafka record carries.
    const FIRST: Self = Self {
        unix_millis: FIRST_RECORD_MILLIS,
    };

    /// The time the Kafka record of `record` carries: the one its envelope's `TIMESTAMP` sets, or
    /// none, where librdkafka gives the record the time it takes it.
    fn of(record: &EmitterRecord) -> Result<Option<Self>, KafkaCreateTimeError> {
        let Some(timestamp) = record.envelope.timestamp else {
            return Ok(None);
        };
        Self::try_from(timestamp).map(Some)
    }

    /// The instant at the start of this record time's millisecond.
    fn timestamp(self) -> Timestamp {
        let unix_nanos = self
            .unix_millis
            .checked_mul(i64::from(NANOS_PER_MILLI))
            .assured("a record time is the millisecond of a signed Unix-nanosecond timestamp");
        Timestamp::from_unix_nanos(unix_nanos)
    }
}

impl TryFrom<Timestamp> for KafkaCreateTime {
    type Error = KafkaCreateTimeError;

    fn try_from(timestamp: Timestamp) -> Result<Self, Self::Error> {
        let unix_millis = timestamp
            .unix_nanos()
            .div_euclid(i64::from(NANOS_PER_MILLI));
        if unix_millis < FIRST_RECORD_MILLIS {
            return Err(KafkaCreateTimeError::BeforeFirstMillisecond { timestamp });
        }
        Ok(Self { unix_millis })
    }
}

/// The broker's answer for one record the emitter handed to its producer, read from the delivery
/// report librdkafka gives for it.
struct KafkaAnswer<'a> {
    report: oneshot::Receiver<KafkaDeliveryReport>,
    /// The emitter whose topic the record was written to, which a failure that says the topic
    /// does not exist names.
    emitter: &'a KafkaTopicEmitter,
}

impl Future for KafkaAnswer<'_> {
    type Output = BrokerAnswer;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<BrokerAnswer> {
        let report = match Pin::new(&mut self.report).poll(context) {
            Poll::Ready(report) => report,
            Poll::Pending => return Poll::Pending,
        };
        Poll::Ready(KafkaTopicEmitter::broker_answer(
            &self.emitter.topic,
            report,
        ))
    }
}

/// Maps a resolved source ordinal into the broker's positive, native partition count.
impl KafkaTopicEmitter {
    fn destination_partition(source: u64, count: NonZeroU32) -> i32 {
        i32::try_from(source % u64::from(count.get()))
            .assured("native destination partition counts fit i32")
    }
}

impl KafkaTopicEmitter {
    pub const KIND: nervix_models::EmitterEntityKind =
        nervix_models::EmitterEntityKind::Kafka(nervix_models::KafkaEmitterEntity::Topic);

    fn prepare(config: KafkaTopicEmitterConfig, host: EmitterHost) -> EmitterStartResult<Self> {
        let producer_config = Self::producer_config(&config.config, config.mode)?;
        let (queue_capacity_bytes, metadata) = Self::producer_limits(&producer_config)?;
        let executor = host.executor();
        Ok(Self {
            producer: None,
            preparation: Box::new(KafkaProducerPreparation {
                config: StdArc::new(producer_config),
                executor,
                metadata,
                partition_from_branch: config.partition_from_branch,
                destruction: None,
                standing: KafkaProducerStanding::Trusted,
            }),
            topic: config.topic.into_boxed_str(),
            mode: config.mode,
            queue_capacity_bytes,
        })
    }

    /// Reads the effective native limit, including librdkafka's default, without a second default
    /// table. Native configuration validation has already constrained this field to a positive
    /// C integer before its decimal representation is read.
    fn producer_limits(
        config: &ClientConfig,
    ) -> EmitterStartResult<(NonZeroU64, KafkaTopicMetadata)> {
        let native = config
            .create_native_config()
            .map_err(Self::invalid_configuration)?;
        let value = native
            .get(QUEUE_CAPACITY_PROPERTY)
            .map_err(Self::invalid_configuration)?;
        let kibibytes = value.parse::<u32>().assured(
            "librdkafka renders its validated positive C-integer queue limit as decimal digits",
        );
        let bytes = u64::from(kibibytes)
            .checked_mul(1024)
            .assured("a C-integer kibibyte limit times 1024 fits u64");
        let capacity =
            NonZeroU64::new(bytes).assured("librdkafka validates a positive queue byte limit");
        Ok((capacity, KafkaTopicMetadata::new(&native)?))
    }

    fn producer(&self) -> &Retiring<KafkaProducer> {
        self.producer
            .as_ref()
            .verified("the host resumes the emitter before publishing")
    }

    async fn destination_partitions(
        &self,
        producer: &Retiring<KafkaProducer>,
    ) -> Result<u32, Report<EntityVerificationError>> {
        self.preparation
            .metadata
            .partition_count(&self.preparation.executor, producer, &self.topic)
            .await
            .map_err(|failure| self.explain_topic_lookup(failure))
    }

    fn explain_topic_lookup(
        &self,
        failure: Report<KafkaTopicMetadataError>,
    ) -> Report<EntityVerificationError> {
        let code = failure
            .downcast_ref::<KafkaError>()
            .and_then(KafkaError::rdkafka_error_code);
        let name = self.topic.to_string();
        let context = match emitter_outcome(code) {
            ConnectorOutcome::Misconfiguration if code.is_some_and(names_missing_topic) => {
                EntityVerificationError::Missing(MissingExternalEntity { kind: TOPIC, name })
            }
            ConnectorOutcome::Misconfiguration => {
                EntityVerificationError::Refused { kind: TOPIC, name }
            }
            ConnectorOutcome::Transient | ConnectorOutcome::RecordRejection => {
                EntityVerificationError::Unavailable { kind: TOPIC, name }
            }
        };
        let failure = failure.change_context(context);
        match code.and_then(Self::broker_code_name) {
            Some(external) => failure.attach(external),
            None => failure,
        }
    }

    fn invalid_configuration(error: KafkaError) -> Report<EmitterOpenError> {
        let description = error.to_string();
        Report::new(error)
            .change_context(EmitterOpenError::InvalidConfiguration {
                connector: ConnectorKind::Kafka.keyword(),
            })
            .attach_printable(description)
    }

    /// A payload exceeding the entire native byte capacity cannot be admitted on any retry.
    /// librdkafka's queue accounting charges the payload alone, separately from wire-size checks.
    fn queue_size_rejection(
        &self,
        record: &EmitterRecord,
    ) -> Option<RejectedEmitterMember<EmitterRecordId>> {
        let bytes: u64 = record.payload.len().arch_into();
        if bytes <= self.queue_capacity_bytes.get() {
            return None;
        }
        // The connector measured the payload itself and never handed it over, so no broker
        // answered it with a code.
        Some(record.over_destination_limit(
            format!(
                "{connector} record payload is {bytes} bytes, exceeding {QUEUE_CAPACITY_PROPERTY} \
                 capacity {} bytes",
                self.queue_capacity_bytes,
                connector = ConnectorKind::Kafka,
            ),
            None,
        ))
    }

    /// The configuration of a producer that publishes in `mode` through a client whose entries are
    /// `entries`.
    ///
    /// The entries pass through as written, except that the producer always asks for the delivery
    /// report of every record: a record stays retained until its report is served, so a record the
    /// broker took without a report would count as unsent forever. A confirmed publish then sets
    /// `delivery.timeout.ms` to its `ACK TIMEOUT`, replacing the client's own entry. A Kafka client
    /// accepts that bound under this one name, so no entry can keep the producer trying to deliver
    /// a record after the publish stopped waiting for it.
    fn producer_config(
        entries: &[ClientConfigEntry],
        mode: BrokerPublishingMode,
    ) -> EmitterStartResult<ClientConfig> {
        let mut config = driver_config(entries, ClientConfigBlock::Emitter);
        config.set(ONLY_ERROR_REPORTS_PROPERTY, "false");
        let BrokerPublishingMode::Ack(settings) = mode else {
            return Ok(config);
        };
        let message_timeout = match KafkaMessageTimeout::try_from(settings.timeout) {
            Ok(message_timeout) => message_timeout,
            Err(error) => {
                let description = error.to_string();
                return Err(Report::new(error)
                    .change_context(EmitterOpenError::InvalidConfiguration {
                        connector: ConnectorKind::Kafka.keyword(),
                    })
                    .attach_printable(description));
            }
        };
        config.set(
            DELIVERY_TIMEOUT_PROPERTY,
            message_timeout.millis.to_string(),
        );
        Ok(config)
    }

    /// Creates the producer on a connector worker with the charge for its eventual destruction.
    async fn create_producer(
        config: StdArc<ClientConfig>,
        executor: Executor,
        closes_with_the_producer: oneshot::Sender<Infallible>,
    ) -> EmitterStartResult<Retiring<KafkaProducer>> {
        let result = async {
            let retirement = RetirementCharge::reserve(executor)
                .await
                .change_context(KafkaProducerStartError::RetirementAdmission)?;
            retirement
                .create(move || {
                    let native = config.create_with_context(KafkaProducerContext::new())?;
                    Ok(KafkaProducer {
                        native,
                        _destroyed: closes_with_the_producer,
                    })
                })
                .await
                .change_context(KafkaProducerStartError::CreationJob)?
                .change_context(KafkaProducerStartError::Creation)
        }
        .await;
        match result {
            Ok(producer) => Ok(producer),
            Err(error) => {
                let description = match error.downcast_ref::<KafkaError>() {
                    Some(native) => native.to_string(),
                    None => format!("{error:#}"),
                };
                Err(error
                    .change_context(EmitterOpenError::Initialize {
                        connector: ConnectorKind::Kafka.keyword(),
                    })
                    .attach_printable(description))
            }
        }
    }

    /// Opens the emitter's producer: its first one, or another in place of one librdkafka ended.
    ///
    /// An ended producer answers no record it was not already sending, so it is let go once its
    /// broker answered those. It is destroyed before the next one is created, which then waits for
    /// room for its own retirement charge while the emitter holds no other. If a resume stops
    /// waiting while the constructor is running, the next resume waits for its result to retire.
    async fn open_producer(&mut self) -> EmitterLifecycleResult<EmitterResume> {
        if let Some(producer) = &self.producer
            && let Some(end) = KafkaProducerEnd::of(producer)
        {
            let unanswered = producer.context().retained_records();
            if unanswered > 0 {
                // librdkafka gave back what the producer queued as it ended, and puts the records
                // of a request that fails later into the queue again, though it never sends them.
                producer.purge(PurgeConfig::default().queue().non_blocking());
                return Err(end.unanswered(unanswered));
            }
            warn!(
                topic = %self.topic,
                code = ?end.ended.code,
                reason = %end.reason,
                "librdkafka ended the {} producer for good; opening another one",
                ConnectorKind::Kafka
            );
            self.producer = None;
            self.preparation.standing = KafkaProducerStanding::OnTrial;
        }
        if let Some(destruction) = &mut self.preparation.destruction {
            destruction.await;
            self.preparation.destruction = None;
        }
        let (closes_with_the_producer, destroyed) = oneshot::channel();
        self.preparation.destruction = Some(KafkaProducerDestruction { destroyed });
        let producer = Self::create_producer(
            StdArc::clone(&self.preparation.config),
            self.preparation.executor.clone(),
            closes_with_the_producer,
        )
        .await
        .change_context(EmitterLifecycleError::Resume {
            connector: ConnectorKind::Kafka.keyword(),
        })?;
        self.producer = Some(producer);
        Ok(EmitterResume::Ready)
    }

    /// Publishes `records` without awaiting delivery reports: the producer taking a record into
    /// its queue delivers it.
    ///
    /// A producer on trial is handed one record, which the emitter keeps until the broker answers
    /// it. The answer ends the trial, recorded in `standing`, and the rest follow as usual. A
    /// producer that ends on trial leaves the record and the rest unresolved, so they reach the
    /// next one.
    async fn publish_unconfirmed(
        &self,
        producer: &Retiring<KafkaProducer>,
        records: Vec<EmitterRecord>,
        partitions: Option<u32>,
        standing: &mut KafkaProducerStanding,
    ) -> PerRecordOutcome<EmitterRecordId> {
        let mut outcome = PerRecordOutcome::with_capacity(records.len());
        for record in records {
            nervix_primitives::task::consume_budget().await;
            if let Some(rejected) = self.queue_size_rejection(&record) {
                outcome.reject(rejected);
                continue;
            }
            let create_time = match KafkaCreateTime::of(&record) {
                Ok(create_time) => create_time,
                Err(refusal) => {
                    outcome.reject(record.unrepresentable(refusal.to_string()));
                    continue;
                }
            };
            let mut awaited = None;
            let answer = match *standing {
                KafkaProducerStanding::Trusted => None,
                KafkaProducerStanding::OnTrial => {
                    let (answer, report) = oneshot::channel();
                    awaited = Some(KafkaAnswer {
                        report,
                        emitter: self,
                    });
                    Some(answer)
                }
            };
            match self.hand_over(producer, &record, create_time, answer, partitions) {
                Ok(()) => {}
                // librdkafka refused the record itself as it was handed over, before any broker
                // saw it, so no broker answered it with a code.
                Err(error) if Self::is_record_rejection(&error) => {
                    outcome.reject(Self::handed_over_rejection(&record, &error));
                    continue;
                }
                Err(error) => {
                    let failure = Self::refused_hand_over(&self.topic, error);
                    outcome.fail(Self::explained(producer, failure));
                    return outcome;
                }
            }
            let Some(awaited) = awaited else {
                outcome.deliver(record.id);
                continue;
            };
            // A lingering producer sends the record at once, since every other one waits for it.
            let flush = producer.flush_in_background();
            let answered = awaited.await;
            drop(flush);
            match answered {
                Ok(verdict) => {
                    *standing = KafkaProducerStanding::Trusted;
                    verdict.settle(record.id, record.occurred_at, &mut outcome);
                }
                Err(failure) => {
                    outcome.fail(Self::explained(producer, failure));
                    return outcome;
                }
            }
        }
        outcome
    }

    /// `failure`, which ended a publish through `producer`, as the emitter reports it: under why
    /// librdkafka ended the producer, where it did, since every record it was handed failed for
    /// that.
    fn explained(
        producer: &KafkaProducer,
        failure: Report<EmitterWriteError>,
    ) -> Report<EmitterWriteError> {
        match KafkaProducerEnd::of(producer) {
            Some(end) => end.explain(failure),
            None => failure,
        }
    }

    /// Publishes `records` and awaits librdkafka's delivery report for each through the
    /// confirmation window `settings` declare.
    ///
    /// Every way the publish can fail ends it through [`KafkaTopicEmitter::give_up`]: the producer
    /// gives up every record it still holds, and the window settles each answer the broker gave
    /// before that, so the host's retry never resends a record the broker confirmed and never races
    /// a copy the producer could still deliver. A full producer queue waits for an outstanding
    /// answer before trying the same record again.
    async fn publish_confirmed(
        &self,
        producer: &Retiring<KafkaProducer>,
        records: Vec<EmitterRecord>,
        settings: AckConfirmation,
        partitions: Option<u32>,
    ) -> PerRecordOutcome<EmitterRecordId> {
        let mut window: ConfirmationWindow<KafkaAnswer<'_>> =
            ConfirmationWindow::new(ConnectorKind::Kafka.keyword(), settings, records.len());
        for record in records {
            nervix_primitives::task::consume_budget().await;
            if let Some(rejected) = self.queue_size_rejection(&record) {
                window.reject(rejected);
                continue;
            }
            let create_time = match KafkaCreateTime::of(&record) {
                Ok(create_time) => create_time,
                Err(refusal) => {
                    window.reject(record.unrepresentable(refusal.to_string()));
                    continue;
                }
            };
            let answer = match self
                .hand_over_confirmed(
                    producer,
                    &record,
                    create_time,
                    &mut window,
                    settings.timeout,
                    partitions,
                )
                .await
            {
                Ok(answer) => answer,
                Err(failure) => {
                    // librdkafka refused the record itself as it was handed over, before any
                    // broker saw it, so no broker answered it with a code.
                    if let Some(error) = failure.downcast_ref::<KafkaError>()
                        && Self::is_record_rejection(error)
                    {
                        window.reject(Self::handed_over_rejection(&record, error));
                        continue;
                    }
                    return Self::give_up(producer, window, failure).await;
                }
            };
            if let Err(failure) = window.admit(record.id, record.occurred_at, answer).await {
                return Self::give_up(producer, window, failure).await;
            }
        }
        if let Err(failure) = window.settle_awaited().await {
            return Self::give_up(producer, window, failure).await;
        }
        window.finish().await
    }

    /// Ends a confirmed publish with `failure` once the producer gave up every record it still
    /// holds.
    ///
    /// librdkafka keeps trying to deliver a record until its `delivery.timeout.ms` passes, checks
    /// that bound only about once a second, and still sends a record whose bound has passed until
    /// that check fails it. The host's retry sends every record this publish leaves unresolved
    /// again, so a copy the producer still held could reach the broker beside the retry's. The
    /// producer therefore purges every record it queues or has in flight, which ends each record's
    /// delivery with a report, and the window settles the reports that arrive within `ACK TIMEOUT`:
    /// a record the broker took before the purge is confirmed by its report instead of being sent
    /// again. A record already on its way to the broker when the purge ran stays ambiguous, as any
    /// unanswered record is, because the broker may still store it.
    ///
    /// The purge does not wait for librdkafka's broker threads, so it parks no asynchronous worker;
    /// the window waits for the reports instead.
    async fn give_up(
        producer: &Retiring<KafkaProducer>,
        window: ConfirmationWindow<KafkaAnswer<'_>>,
        failure: Report<EmitterWriteError>,
    ) -> PerRecordOutcome<EmitterRecordId> {
        let failure = Self::explained(producer, failure);
        producer.purge(PurgeConfig::default().queue().inflight().non_blocking());
        window.fail_once_given_up(failure).await
    }

    /// Retries a refused enqueue after settling the oldest outstanding answer. A native callback
    /// may still occupy its place after the last answer was read; only that empty-window wait gets
    /// a separate admission deadline, without extending any handed-over record's deadline.
    async fn hand_over_confirmed<'a>(
        &'a self,
        producer: &Retiring<KafkaProducer>,
        record: &EmitterRecord,
        create_time: Option<KafkaCreateTime>,
        window: &mut ConfirmationWindow<KafkaAnswer<'a>>,
        timeout: Duration,
        partitions: Option<u32>,
    ) -> EmitterWriteResult<KafkaAnswer<'a>> {
        let mut queue_deadline = None;
        loop {
            nervix_primitives::task::consume_budget().await;
            let (answer, report) = oneshot::channel();
            match self.hand_over(producer, record, create_time, Some(answer), partitions) {
                Ok(()) => {
                    return Ok(KafkaAnswer {
                        report,
                        emitter: self,
                    });
                }
                Err(error @ KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull)) => {
                    if window.settle_next().await?.is_some() {
                        continue;
                    }
                    let deadline = match queue_deadline {
                        Some(deadline) => deadline,
                        None => {
                            let Some(deadline) = Instant::now().checked_add(timeout) else {
                                return Err(Self::queue_wait_failed(
                                    error,
                                    KafkaQueueWaitError::DeadlineOutOfRange { timeout },
                                ));
                            };
                            queue_deadline = Some(deadline);
                            deadline
                        }
                    };
                    if nervix_primitives::expect_lint!(nervix::undeclared_timer, "Retries a QueueFull enqueue every millisecond because librdkafka frees the place after its callback. https://app.clickup.com/t/86bd9gmv4", timeout_at(deadline, nervix_primitives::expect_lint!(nervix::undeclared_timer, "Retries a QueueFull enqueue every millisecond because librdkafka frees the place after its callback. https://app.clickup.com/t/86bd9gmv4", sleep(QUEUE_RECHECK_INTERVAL))))
                        .await
                        .is_err()
                    {
                        return Err(Self::queue_wait_failed(
                            error,
                            KafkaQueueWaitError::TimedOut { timeout },
                        ));
                    }
                }
                Err(error) => return Err(Self::refused_hand_over(&self.topic, error)),
            }
        }
    }

    fn queue_wait_failed(
        error: KafkaError,
        failure: KafkaQueueWaitError,
    ) -> Report<EmitterWriteError> {
        let description = failure.to_string();
        Report::new(error)
            .change_context(failure)
            .change_context(EmitterWriteError::Publish {
                connector: ConnectorKind::Kafka.keyword(),
            })
            .attach_printable(description)
    }

    /// Hands `message` to the producer, which retains it until librdkafka serves its delivery
    /// report.
    ///
    /// `create_time` is the time the record carries, where its envelope sets one; without it,
    /// librdkafka gives the record the time it takes it. `answer` is where a confirmed publish
    /// awaits that report; a `NO ACK` publish awaits none. A record the producer refuses is never
    /// retained: its delivery opaque comes back with the refusal and is dropped here.
    fn hand_over(
        &self,
        producer: &Retiring<KafkaProducer>,
        message: &EmitterRecord,
        create_time: Option<KafkaCreateTime>,
        answer: Option<oneshot::Sender<KafkaDeliveryReport>>,
        partitions: Option<u32>,
    ) -> Result<(), KafkaError> {
        let handed_over = producer.context().retain(answer);
        let mut record = BaseRecord::<[u8], [u8], Box<HandedOverRecord>>::with_opaque_to(
            self.topic.as_ref(),
            handed_over,
        )
        .payload(message.payload.as_slice());
        if let Some(destination) = &message.destination {
            if let Some(key) = &destination.key {
                record = record.key(key.as_bytes());
            }
            if let Some(source) = destination.source_partition {
                let count = partitions.verified("an explicit destination has a metadata snapshot");
                let partition = Self::destination_partition(
                    source,
                    NonZeroU32::new(count).verified("metadata resolved a positive partition count"),
                );
                record = record.partition(partition);
            }
        }
        if !message.headers.is_empty() {
            record = record.headers(Self::owned_headers(&message.headers));
        }
        if let Some(create_time) = create_time {
            record = record.timestamp(create_time.unix_millis);
        }
        producer.send(record).map_err(|(source, _record)| source)
    }

    /// The record headers a record's header writes become: every write in the order written, a
    /// repeated name once for each of its values.
    fn owned_headers(headers: &[(String, String)]) -> OwnedHeaders {
        let mut owned_headers = OwnedHeaders::new_with_capacity(headers.len());
        for (key, value) in headers {
            owned_headers = owned_headers.insert(KafkaHeader {
                key,
                value: Some(value.as_str()),
            });
        }
        owned_headers
    }

    /// The broker's answer for a record written to `topic` whose delivery report is `report`.
    ///
    /// A delivered record is confirmed, and a delivery error about the record itself refuses it
    /// for good. Any other ending leaves the record's outcome unknown: the broker, the connection
    /// or the producer failed, or the producer dropped the record without a report.
    fn broker_answer(
        topic: &str,
        report: Result<KafkaDeliveryReport, oneshot::error::RecvError>,
    ) -> BrokerAnswer {
        match report {
            Ok(KafkaDeliveryReport::Delivered) => Ok(BrokerVerdict::Confirmed),
            Ok(KafkaDeliveryReport::Failed(error)) if Self::is_record_rejection(&error) => {
                let message = format!("{error:#}");
                let external_code = Self::broker_code(&error);
                Ok(if Self::is_size_rejection(&error) {
                    BrokerVerdict::OverDestinationLimit {
                        message,
                        external_code,
                    }
                } else {
                    BrokerVerdict::Rejected {
                        message,
                        external_code,
                    }
                })
            }
            Ok(KafkaDeliveryReport::Failed(error)) => {
                let description = format!("{} delivery failed: {error}", ConnectorKind::Kafka);
                let code = Self::broker_code(&error);
                let mut failure = Self::unresolved_write_failure(topic, error);
                if let Some(code) = code {
                    failure = failure.attach(code);
                }
                Err(failure.attach_printable(description))
            }
            Err(dropped) => Err(Report::new(dropped)
                .change_context(EmitterWriteError::Publish {
                    connector: ConnectorKind::Kafka.keyword(),
                })
                .attach_printable(KafkaDeliveryReportDropped)),
        }
    }

    /// The failure that ends a publish whose record the producer refused to take for a reason
    /// that is not the record's own, such as a full producer queue or a topic that does not exist.
    fn refused_hand_over(topic: &str, error: KafkaError) -> Report<EmitterWriteError> {
        let description = format!(
            "{} producer refused the record: {error}",
            ConnectorKind::Kafka
        );
        Self::unresolved_write_failure(topic, error).attach_printable(description)
    }

    /// The failure of a write to `topic` that `error` left unresolved, under the outcome the Kafka
    /// outcome table gives its code.
    ///
    /// A code that says the topic does not exist keeps the topic beneath that outcome as a missing
    /// entity, so a write to a topic that disappeared names it as an emitter whose topic was
    /// missing from the start does.
    fn unresolved_write_failure(topic: &str, error: KafkaError) -> Report<EmitterWriteError> {
        let code = error.rdkafka_error_code();
        let context = Self::unresolved_write(emitter_outcome(code));
        let failure = Report::new(error);
        match Self::missing_topic(topic, code) {
            Some(missing) => failure.change_context(missing).change_context(context),
            None => failure.change_context(context),
        }
    }

    /// `topic`, as the entity `code` says does not exist, or nothing where it says something else.
    fn missing_topic(topic: &str, code: Option<RDKafkaErrorCode>) -> Option<MissingExternalEntity> {
        let code = code?;
        if !names_missing_topic(code) {
            return None;
        }
        Some(MissingExternalEntity {
            kind: TOPIC,
            name: topic.to_owned(),
        })
    }

    fn unresolved_write(outcome: ConnectorOutcome) -> EmitterWriteError {
        match outcome {
            ConnectorOutcome::Misconfiguration => EmitterWriteError::Misconfigured {
                connector: ConnectorKind::Kafka.keyword(),
            },
            ConnectorOutcome::RecordRejection | ConnectorOutcome::Transient => {
                EmitterWriteError::Publish {
                    connector: ConnectorKind::Kafka.keyword(),
                }
            }
        }
    }

    /// How many records the producer holds whose delivery report librdkafka has not served yet.
    ///
    /// The errors, statistics and other events waiting in the producer's queue are not records, so
    /// this is not librdkafka's own out-queue length, which counts them too.
    fn retained_records(&self) -> u64 {
        match &self.producer {
            Some(producer) => producer.context().retained_records(),
            None => 0,
        }
    }

    /// librdkafka's name for the code a broker answered `error` with, as `error.external_code`
    /// holds it, such as `MSG_SIZE_TOO_LARGE`. An error librdkafka raised itself names no broker
    /// answer, so it has none.
    fn broker_code(error: &KafkaError) -> Option<ExternalErrorCode> {
        Self::broker_code_name(error.rdkafka_error_code()?)
    }

    /// librdkafka's name for `code`, where a broker answered with it.
    fn broker_code_name(code: RDKafkaErrorCode) -> Option<ExternalErrorCode> {
        if !code.is_broker_error() {
            return None;
        }
        ExternalErrorCode::new(code.name()?)
    }

    /// The rejection of `record`, which librdkafka refused with `error` as it was handed over,
    /// before any broker saw it, so no broker answered it with a code: one larger than the
    /// producer sends is over the destination's limit, and every other one is refused.
    fn handed_over_rejection(
        record: &EmitterRecord,
        error: &KafkaError,
    ) -> RejectedEmitterMember<EmitterRecordId> {
        let message = format!("{error:#}");
        if Self::is_size_rejection(error) {
            record.over_destination_limit(message, None)
        } else {
            record.rejected(message, None)
        }
    }

    /// Whether `error` refuses a record as larger than the topic or the producer takes:
    /// `message.max.bytes`, which librdkafka checks before it sends and a broker checks again.
    fn is_size_rejection(error: &KafkaError) -> bool {
        matches!(
            error,
            KafkaError::MessageProduction(RDKafkaErrorCode::MessageSizeTooLarge)
        )
    }

    fn is_record_rejection(error: &KafkaError) -> bool {
        let KafkaError::MessageProduction(code) = error else {
            return false;
        };
        emitter_outcome(Some(*code)) == ConnectorOutcome::RecordRejection
    }
}

#[async_trait]
impl EmitterLifecycle for KafkaTopicEmitter {
    fn kind(&self) -> nervix_models::EmitterEntityKind {
        Self::KIND
    }

    /// A producer librdkafka ended takes no record any more, so the emitter needs another one.
    fn needs_resume(&mut self) -> bool {
        match &self.producer {
            Some(producer) => producer.client().fatal_error().is_some(),
            None => true,
        }
    }

    fn resume(&mut self) -> EmitterLifecycleStep<'_, EmitterResume> {
        if !self.needs_resume() {
            return EmitterLifecycleStep::ready(Ok(EmitterResume::Ready));
        }
        EmitterLifecycleStep::run(self.open_producer())
    }

    fn verify_entity(&mut self) -> Option<EntityVerification<'_>> {
        Some(Box::pin(async {
            self.destination_partitions(self.producer()).await.map(drop)
        }))
    }

    /// Flushes the producer's queue, which holds the records a `NO ACK` publish delivered and
    /// librdkafka has not sent yet, and the records of a confirmed publish its caller stopped
    /// awaiting before it ended. The flush sends them at once, whatever `linger.ms` says.
    ///
    /// librdkafka sends lingering records at once only while a call to its flush is in progress, and
    /// that call parks its thread. The producer's own polling thread makes it, in turn with serving
    /// the delivery reports, so a finish waits for the last report without a thread of its own:
    /// nothing else on the node delays it, and it delays nothing else. A finish that is dropped ends
    /// the flush, and the records that remain linger again.
    ///
    /// The outcome counts records alone, each until librdkafka serves its delivery report, and never
    /// the events waiting in the producer's queue beside them.
    async fn finish(&mut self, deadline: Instant) -> EmitterFinishResult {
        if self.retained_records() == 0 {
            return Ok(EmitterFinish::NothingHeld);
        }
        let producer = self.producer();
        let flush = producer.flush_in_background();
        let drained = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            timeout_at(deadline, producer.context().drained())
        )
        .await;
        drop(flush);
        if drained.is_ok() {
            return Ok(EmitterFinish::Flushed);
        }
        let records = self.retained_records();
        if records == 0 {
            // The last report was served as the deadline passed.
            return Ok(EmitterFinish::Flushed);
        }
        Err(Report::new(EmitterFinishError::Unsent {
            connector: ConnectorKind::Kafka.keyword(),
            records,
        }))
    }
}

#[async_trait]
impl RecordEmitter for KafkaTopicEmitter {
    async fn publish(&mut self, records: Vec<EmitterRecord>) -> PerRecordOutcome<EmitterRecordId> {
        let Some(producer) = &self.producer else {
            let mut outcome = PerRecordOutcome::with_capacity(records.len());
            outcome.fail(Report::new(EmitterWriteError::NotInitialized {
                connector: ConnectorKind::Kafka.keyword(),
            }));
            return outcome;
        };
        let partitions = if self.preparation.partition_from_branch {
            match self.destination_partitions(producer).await {
                Ok(count) => Some(count),
                Err(failure) => {
                    let context = Self::unresolved_write(failure.current_context().outcome());
                    let mut outcome = PerRecordOutcome::with_capacity(records.len());
                    outcome.fail(Self::explained(producer, failure.change_context(context)));
                    return outcome;
                }
            }
        } else {
            None
        };
        match self.mode {
            BrokerPublishingMode::NoAck => {
                let mut standing = self.preparation.standing;
                let outcome = self
                    .publish_unconfirmed(producer, records, partitions, &mut standing)
                    .await;
                self.preparation.standing = standing;
                outcome
            }
            BrokerPublishingMode::Ack(settings) => {
                self.publish_confirmed(producer, records, settings, partitions)
                    .await
            }
        }
    }
}

impl nervix_connector::EmitterConnector for KafkaTopicEmitter {
    const KIND: nervix_models::EmitterEntityKind = Self::KIND;
    type Plan = KafkaTopicEmitterConfig;
    async fn open(plan: Self::Plan, host: EmitterHost) -> EmitterStartResult<Self> {
        Self::prepare(plan, host)
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::{num::NonZeroUsize, time::Duration};

    use error_stack::{AttachmentKind, Context, FrameKind, Report};
    use meticulous::ResultExt as _;
    use nervix_connector::{
        AckConfirmation, BrokerPublishingMode, BrokerVerdict, EmitterOpenError, EmitterWriteError,
        MissingExternalEntity,
    };
    use nervix_execution::Executor;
    use nervix_models::{ClientConfigEntry, ConnectorKind, ExternalErrorCode};
    use nervix_primitives::sync::{StdArc, oneshot};
    use rdkafka::{
        config::ClientConfig,
        error::{KafkaError, RDKafkaErrorCode},
    };

    use super::{
        KafkaDeliveryReport, KafkaMessageTimeout, KafkaMessageTimeoutError, KafkaTopicEmitter,
        LONGEST_MESSAGE_TIMEOUT_MILLIS,
    };

    /// The topic the records of these tests were written to.
    const TOPIC_NAME: &str = "orders";

    /// The test topic, as the missing entity a failed write names.
    fn missing_topic() -> MissingExternalEntity {
        MissingExternalEntity {
            kind: "topic",
            name: TOPIC_NAME.to_string(),
        }
    }

    /// Whether `failure`'s contexts begin, from the top, with the misconfigured write, the missing
    /// topic and librdkafka's error. Only the causes librdkafka's error keeps of its own follow.
    fn names_the_missing_topic_beneath_the_write(failure: &Report<EmitterWriteError>) -> bool {
        let mut contexts = failure
            .frames()
            .filter(|frame| matches!(frame.kind(), FrameKind::Context(_)));
        let write = contexts.next().is_some_and(|frame| {
            frame.downcast_ref::<EmitterWriteError>()
                == Some(&EmitterWriteError::Misconfigured {
                    connector: ConnectorKind::Kafka.keyword(),
                })
        });
        let missing = contexts.next().is_some_and(|frame| {
            frame.downcast_ref::<MissingExternalEntity>() == Some(&missing_topic())
        });
        let driver = contexts
            .next()
            .is_some_and(|frame| frame.downcast_ref::<KafkaError>().is_some());
        write && missing && driver
    }

    fn entry(key: &str, value: &str) -> ClientConfigEntry {
        ClientConfigEntry {
            key: key.to_string(),
            value: value.to_string(),
        }
    }

    fn confirmed(timeout: Duration) -> BrokerPublishingMode {
        BrokerPublishingMode::Ack(AckConfirmation {
            max_in_flight: NonZeroUsize::MIN,
            timeout,
        })
    }

    /// How an emitter describes `report`: its first printable attachment.
    fn description<C: Context>(report: &Report<C>) -> Option<String> {
        report.frames().find_map(|frame| match frame.kind() {
            FrameKind::Attachment(AttachmentKind::Printable(attachment)) => {
                Some(attachment.to_string())
            }
            FrameKind::Context(_) | FrameKind::Attachment(_) => None,
        })
    }

    #[test]
    fn a_delivered_record_is_confirmed() {
        let answer =
            KafkaTopicEmitter::broker_answer(TOPIC_NAME, Ok(KafkaDeliveryReport::Delivered));

        let Ok(verdict) = answer else {
            panic!("a delivered record has an answer, got {answer:?}");
        };
        assert_eq!(verdict, BrokerVerdict::Confirmed);
    }

    #[test]
    fn a_delivery_error_about_the_record_refuses_it_for_good() {
        let error = KafkaError::MessageProduction(RDKafkaErrorCode::MessageSizeTooLarge);

        let answer = KafkaTopicEmitter::broker_answer(
            TOPIC_NAME,
            Ok(KafkaDeliveryReport::Failed(error.clone())),
        );

        let Ok(verdict) = answer else {
            panic!("a refused record has an answer, got {answer:?}");
        };
        assert_eq!(
            verdict,
            BrokerVerdict::OverDestinationLimit {
                message: format!("{error:#}"),
                external_code: ExternalErrorCode::new("MSG_SIZE_TOO_LARGE"),
            },
            "a record larger than the topic takes is over its limit, with librdkafka's name for \
             the broker's code"
        );
    }

    #[test]
    fn a_delivery_error_about_the_record_other_than_its_size_is_refused() {
        let error = KafkaError::MessageProduction(RDKafkaErrorCode::InvalidTimestamp);

        let answer = KafkaTopicEmitter::broker_answer(
            TOPIC_NAME,
            Ok(KafkaDeliveryReport::Failed(error.clone())),
        );

        let Ok(verdict) = answer else {
            panic!("a refused record has an answer, got {answer:?}");
        };
        assert_eq!(
            verdict,
            BrokerVerdict::Rejected {
                message: format!("{error:#}"),
                external_code: ExternalErrorCode::new("INVALID_TIMESTAMP"),
            }
        );
    }

    #[test]
    fn any_other_delivery_error_leaves_the_record_unknown_under_its_typed_cause() {
        let error = KafkaError::MessageProduction(RDKafkaErrorCode::MessageTimedOut);

        let answer = KafkaTopicEmitter::broker_answer(
            TOPIC_NAME,
            Ok(KafkaDeliveryReport::Failed(error.clone())),
        );

        let Err(failure) = answer else {
            panic!("a timed out record has no answer, got {answer:?}");
        };
        assert_eq!(
            failure.current_context(),
            &EmitterWriteError::Publish {
                connector: ConnectorKind::Kafka.keyword()
            }
        );
        assert_eq!(failure.downcast_ref::<KafkaError>(), Some(&error));
        assert_eq!(
            description(&failure),
            Some(format!("KAFKA delivery failed: {error}"))
        );
        assert_eq!(
            failure.downcast_ref::<ExternalErrorCode>(),
            None,
            "an error librdkafka raised itself names no broker answer"
        );
    }

    /// A delivery the broker failed with a code of its own keeps librdkafka's name for it, which a
    /// record the emitter gives up on reports as `error.external_code`.
    #[test]
    fn a_delivery_the_broker_failed_keeps_its_code() {
        let error = KafkaError::MessageProduction(RDKafkaErrorCode::NotEnoughReplicas);

        let answer =
            KafkaTopicEmitter::broker_answer(TOPIC_NAME, Ok(KafkaDeliveryReport::Failed(error)));

        let Err(failure) = answer else {
            panic!("a record the broker could not replicate has no answer, got {answer:?}");
        };
        assert_eq!(
            failure.downcast_ref::<ExternalErrorCode>(),
            ExternalErrorCode::new("NOT_ENOUGH_REPLICAS").as_ref()
        );
    }

    /// A delivery report that says the record's topic does not exist, as librdkafka gives one when
    /// the topic was deleted while the emitter wrote to it, leaves the record unknown under a
    /// misconfigured write, with the topic beneath it as a missing entity, so the write names the
    /// topic an operator has to provision again.
    #[test]
    fn a_delivery_whose_topic_does_not_exist_names_the_missing_topic() {
        for (code, broker_code) in [
            (
                RDKafkaErrorCode::UnknownTopicOrPartition,
                ExternalErrorCode::new("UNKNOWN_TOPIC_OR_PART"),
            ),
            (RDKafkaErrorCode::UnknownTopic, None),
        ] {
            let error = KafkaError::MessageProduction(code);

            let answer = KafkaTopicEmitter::broker_answer(
                TOPIC_NAME,
                Ok(KafkaDeliveryReport::Failed(error.clone())),
            );

            let Err(failure) = answer else {
                panic!("a record whose topic does not exist has no answer, got {answer:?}");
            };
            assert!(
                names_the_missing_topic_beneath_the_write(&failure),
                "{code:?}: {failure:?}"
            );
            assert_eq!(failure.downcast_ref::<KafkaError>(), Some(&error));
            assert_eq!(
                failure.downcast_ref::<ExternalErrorCode>(),
                broker_code.as_ref(),
                "{code:?}"
            );
            assert_eq!(
                description(&failure),
                Some(format!("KAFKA delivery failed: {error}"))
            );
        }
    }

    /// A delivery that fails for any other reason names no missing topic, a refused access to the
    /// topic and a missing partition of it included.
    #[test]
    fn a_delivery_that_fails_for_another_reason_names_no_missing_topic() {
        for code in [
            RDKafkaErrorCode::TopicAuthorizationFailed,
            RDKafkaErrorCode::UnknownPartition,
            RDKafkaErrorCode::NotEnoughReplicas,
            RDKafkaErrorCode::MessageTimedOut,
        ] {
            let answer = KafkaTopicEmitter::broker_answer(
                TOPIC_NAME,
                Ok(KafkaDeliveryReport::Failed(KafkaError::MessageProduction(
                    code,
                ))),
            );

            let Err(failure) = answer else {
                panic!("{code:?} gives the record no answer, got {answer:?}");
            };
            assert_eq!(
                failure.downcast_ref::<MissingExternalEntity>(),
                None,
                "{code:?}"
            );
        }
    }

    /// A producer that refuses to take a record because its topic does not exist names the topic
    /// as a delivery report does.
    #[test]
    fn a_hand_over_refused_for_a_topic_that_does_not_exist_names_the_missing_topic() {
        let error = KafkaError::MessageProduction(RDKafkaErrorCode::UnknownTopic);

        let failure = KafkaTopicEmitter::refused_hand_over(TOPIC_NAME, error.clone());

        assert!(
            names_the_missing_topic_beneath_the_write(&failure),
            "{failure:?}"
        );
        assert_eq!(failure.downcast_ref::<KafkaError>(), Some(&error));
        assert_eq!(
            description(&failure),
            Some(format!("KAFKA producer refused the record: {error}"))
        );
    }

    #[nervix_primitives::test]
    async fn a_report_the_producer_dropped_leaves_the_record_unknown() {
        let (answer, report) = oneshot::channel::<KafkaDeliveryReport>();
        drop(answer);
        let dropped = report.await;

        let answer = KafkaTopicEmitter::broker_answer(TOPIC_NAME, dropped);

        let Err(failure) = answer else {
            panic!("a record without a report has no answer, got {answer:?}");
        };
        assert_eq!(
            failure.current_context(),
            &EmitterWriteError::Publish {
                connector: ConnectorKind::Kafka.keyword()
            }
        );
        assert!(
            failure
                .downcast_ref::<oneshot::error::RecvError>()
                .is_some(),
            "the closed report channel stays beneath the publish failure"
        );
        assert_eq!(
            description(&failure),
            Some("KAFKA producer dropped the record without a delivery report".to_string())
        );
    }

    #[test]
    fn a_refused_hand_over_keeps_the_producer_error_beneath_the_publish_failure() {
        let error = KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull);

        let failure = KafkaTopicEmitter::refused_hand_over(TOPIC_NAME, error.clone());

        assert_eq!(
            failure.current_context(),
            &EmitterWriteError::Publish {
                connector: ConnectorKind::Kafka.keyword()
            }
        );
        assert_eq!(failure.downcast_ref::<KafkaError>(), Some(&error));
        assert_eq!(
            description(&failure),
            Some(format!("KAFKA producer refused the record: {error}"))
        );
    }

    #[test]
    fn the_message_timeout_is_ack_timeout_rounded_up_to_its_millisecond() {
        let longest = Duration::from_millis(u64::from(LONGEST_MESSAGE_TIMEOUT_MILLIS));
        for (timeout, millis) in [
            (Duration::from_secs(3), 3_000),
            (Duration::from_millis(1_500), 1_500),
            (Duration::from_micros(1_500), 2),
            (Duration::from_nanos(1), 1),
            (longest, LONGEST_MESSAGE_TIMEOUT_MILLIS),
        ] {
            assert_eq!(
                KafkaMessageTimeout::try_from(timeout),
                Ok(KafkaMessageTimeout { millis }),
                "ACK TIMEOUT {timeout:?}"
            );
        }
    }

    #[test]
    fn an_ack_timeout_librdkafka_cannot_hold_is_refused() {
        let longest = Duration::from_millis(u64::from(LONGEST_MESSAGE_TIMEOUT_MILLIS));
        for timeout in [
            longest + Duration::from_nanos(1),
            longest + Duration::from_millis(1),
            Duration::MAX,
        ] {
            assert_eq!(
                KafkaMessageTimeout::try_from(timeout),
                Err(KafkaMessageTimeoutError::TooLong { timeout }),
                "ACK TIMEOUT {timeout:?}"
            );
        }
        assert_eq!(
            KafkaMessageTimeout::try_from(Duration::ZERO),
            Err(KafkaMessageTimeoutError::Zero)
        );
    }

    #[test]
    fn a_confirmed_producer_gives_up_on_a_record_after_ack_timeout() {
        let entries = [
            entry("bootstrap.servers", "127.0.0.1:9092"),
            entry("delivery.timeout.ms", "300000"),
        ];

        let config =
            KafkaTopicEmitter::producer_config(&entries, confirmed(Duration::from_millis(2_500)))
                .expect("an ACK TIMEOUT of seconds fits librdkafka's delivery timeout");

        assert_eq!(config.get("delivery.timeout.ms"), Some("2500"));
        assert_eq!(config.get("bootstrap.servers"), Some("127.0.0.1:9092"));
        let native = config
            .create_native_config()
            .expect("librdkafka accepts the confirmed producer's configuration");
        assert_eq!(
            native
                .get("delivery.timeout.ms")
                .expect("librdkafka reads its delivery timeout"),
            "2500"
        );
    }

    #[test]
    fn an_unconfirmed_producer_keeps_the_client_delivery_bound() {
        let entries = [
            entry("bootstrap.servers", "127.0.0.1:9092"),
            entry("delivery.timeout.ms", "300000"),
        ];

        let config = KafkaTopicEmitter::producer_config(&entries, BrokerPublishingMode::NoAck)
            .expect("the client entries pass through");

        assert_eq!(config.get("delivery.timeout.ms"), Some("300000"));
    }

    /// A producer is created with its queue's byte bound set explicitly: the client's own value,
    /// or librdkafka 2.12.1's declared default. A consumer's prefetch bounds are left out.
    #[test]
    fn a_producer_sets_its_queue_byte_bound_explicitly_and_keeps_the_clients_own() {
        let defaults = KafkaTopicEmitter::producer_config(
            &[entry("bootstrap.servers", "127.0.0.1:9092")],
            BrokerPublishingMode::NoAck,
        )
        .expect("the client entries pass through");
        assert_eq!(defaults.get("queue.buffering.max.kbytes"), Some("1048576"));
        assert_eq!(defaults.get("queued.max.messages.kbytes"), None);
        let configured = KafkaTopicEmitter::producer_config(
            &[
                entry("bootstrap.servers", "127.0.0.1:9092"),
                entry("queue.buffering.max.kbytes", "4096"),
            ],
            BrokerPublishingMode::NoAck,
        )
        .expect("the client entries pass through");
        assert_eq!(configured.get("queue.buffering.max.kbytes"), Some("4096"));
        let (capacity, _) = KafkaTopicEmitter::producer_limits(&configured)
            .unwrap_or_else(|error| panic!("librdkafka accepts the queue bound: {error:?}"));
        assert_eq!(capacity.get(), 4096 * 1024);
    }

    #[test]
    fn a_producer_leaves_topic_creation_to_librdkafka_and_the_client() {
        for mode in [
            BrokerPublishingMode::NoAck,
            confirmed(Duration::from_secs(5)),
        ] {
            let default = KafkaTopicEmitter::producer_config(&[], mode)
                .assured("the producer accepts its default configuration");
            assert_eq!(default.get("allow.auto.create.topics"), None);
            for value in ["true", "false"] {
                let config = KafkaTopicEmitter::producer_config(
                    &[entry("allow.auto.create.topics", value)],
                    mode,
                )
                .assured("the producer accepts the client's setting");
                assert_eq!(config.get("allow.auto.create.topics"), Some(value));
            }
        }
    }

    #[test]
    fn a_producer_reports_every_record_in_every_delivery_mode() {
        let entries = [entry("bootstrap.servers", "127.0.0.1:9092")];

        for mode in [
            BrokerPublishingMode::NoAck,
            confirmed(Duration::from_secs(5)),
        ] {
            let config = KafkaTopicEmitter::producer_config(&entries, mode)
                .expect("the client entries pass through");

            assert_eq!(
                config.get("delivery.report.only.error"),
                Some("false"),
                "a record stays retained until its report is served, in {mode:?}"
            );
            assert_eq!(config.get("bootstrap.servers"), Some("127.0.0.1:9092"));
        }
    }

    /// The resend and ordering settings the Emitters manual declares for a producer whose client
    /// sets none of them: librdkafka sends a failed batch again until the record's delivery bound,
    /// with up to a million requests in flight and idempotence off, so a resend can overtake a later
    /// batch.
    #[test]
    fn a_producer_keeps_librdkafkas_resend_defaults_when_its_client_sets_none() {
        let entries = [entry("bootstrap.servers", "127.0.0.1:9092")];

        for mode in [
            BrokerPublishingMode::NoAck,
            confirmed(Duration::from_secs(5)),
        ] {
            let native = KafkaTopicEmitter::producer_config(&entries, mode)
                .assured("the client entries pass through")
                .create_native_config()
                .assured("librdkafka accepts a producer with its own defaults");
            for (property, declared) in [
                ("enable.idempotence", "false"),
                ("max.in.flight.requests.per.connection", "1000000"),
                ("retries", "2147483647"),
                ("retry.backoff.ms", "100"),
            ] {
                assert_eq!(
                    native
                        .get(property)
                        .assured("librdkafka reads every producer property it declares"),
                    declared,
                    "{property} in {mode:?}"
                );
            }
        }
    }

    /// Idempotence, acknowledgements, requests in flight and resends are the operator's choices in
    /// the client's `CONFIG`, so every mode hands them to librdkafka as written.
    #[test]
    fn a_producer_takes_its_clients_resend_and_ordering_settings_as_written() {
        let entries = [
            entry("bootstrap.servers", "127.0.0.1:9092"),
            entry("enable.idempotence", "true"),
            entry("acks", "-1"),
            entry("max.in.flight.requests.per.connection", "5"),
            entry("retries", "10"),
            entry("retry.backoff.ms", "250"),
        ];

        for mode in [
            BrokerPublishingMode::NoAck,
            confirmed(Duration::from_secs(5)),
        ] {
            let native = KafkaTopicEmitter::producer_config(&entries, mode)
                .assured("the client entries pass through")
                .create_native_config()
                .assured("librdkafka accepts the client's resend and ordering settings");
            for written in &entries[1..] {
                assert_eq!(
                    native
                        .get(&written.key)
                        .assured("librdkafka reads every producer property it declares"),
                    written.value,
                    "{} in {mode:?}",
                    written.key
                );
            }
        }
    }

    #[test]
    fn native_queue_configuration_installs_a_positive_capacity_or_its_typed_failure() {
        let config = KafkaTopicEmitter::producer_config(
            &[entry("queue.buffering.max.kbytes", "1")],
            BrokerPublishingMode::NoAck,
        )
        .assured("NO ACK configuration does not perform a fallible conversion");
        assert_eq!(
            KafkaTopicEmitter::producer_limits(&config)
                .assured("one KiB is within librdkafka's positive C-integer queue range")
                .0
                .get(),
            1024
        );

        for value in ["0", "-1", "not-a-capacity"] {
            let config = KafkaTopicEmitter::producer_config(
                &[entry("queue.buffering.max.kbytes", value)],
                BrokerPublishingMode::NoAck,
            )
            .assured("NO ACK configuration does not perform a fallible conversion");
            let Err(failure) = KafkaTopicEmitter::producer_limits(&config) else {
                panic!("native validation must refuse queue capacity {value}");
            };
            assert_eq!(
                failure.current_context(),
                &EmitterOpenError::InvalidConfiguration {
                    connector: ConnectorKind::Kafka.keyword()
                }
            );
            assert!(failure.contains::<KafkaError>());
            assert!(format!("{failure:#}").contains("queue.buffering.max.kbytes"));
        }
    }

    #[nervix_primitives::test]
    async fn a_producer_initialization_failure_uses_the_connector_keyword() {
        let mut config = ClientConfig::new();
        config.set("queue.buffering.max.kbytes", "0");
        let (closes_with_the_producer, _destroyed) = oneshot::channel();
        let Err(failure) = KafkaTopicEmitter::create_producer(
            StdArc::new(config),
            Executor::default(),
            closes_with_the_producer,
        )
        .await
        else {
            panic!("librdkafka refuses a zero queue capacity");
        };

        assert_eq!(
            failure.current_context(),
            &EmitterOpenError::Initialize {
                connector: ConnectorKind::Kafka.keyword(),
            }
        );
        assert!(failure.contains::<KafkaError>());
    }

    #[test]
    fn an_ack_timeout_librdkafka_cannot_hold_refuses_the_emitter_configuration() {
        let timeout = Duration::from_secs(30 * 24 * 60 * 60);

        let Err(error) = KafkaTopicEmitter::producer_config(&[], confirmed(timeout)) else {
            panic!("an ACK TIMEOUT of 30 days exceeds librdkafka's message timeout");
        };

        assert_eq!(
            error.current_context(),
            &EmitterOpenError::InvalidConfiguration {
                connector: ConnectorKind::Kafka.keyword()
            }
        );
        assert_eq!(
            error.downcast_ref::<KafkaMessageTimeoutError>(),
            Some(&KafkaMessageTimeoutError::TooLong { timeout })
        );
        assert_eq!(
            description(&error),
            Some(KafkaMessageTimeoutError::TooLong { timeout }.to_string())
        );
    }

    #[test]
    fn oversized_and_invalid_records_are_definitive_rejections() {
        for code in [
            RDKafkaErrorCode::InvalidMessage,
            RDKafkaErrorCode::InvalidMessageSize,
            RDKafkaErrorCode::MessageSizeTooLarge,
            RDKafkaErrorCode::InvalidTimestamp,
            RDKafkaErrorCode::InvalidRecord,
        ] {
            assert!(KafkaTopicEmitter::is_record_rejection(
                &KafkaError::MessageProduction(code)
            ));
        }
    }

    #[test]
    fn broker_availability_errors_remain_infrastructure_failures() {
        for code in [
            RDKafkaErrorCode::QueueFull,
            RDKafkaErrorCode::UnknownTopicOrPartition,
            RDKafkaErrorCode::AllBrokersDown,
            RDKafkaErrorCode::MessageTimedOut,
        ] {
            assert!(!KafkaTopicEmitter::is_record_rejection(
                &KafkaError::MessageProduction(code)
            ));
        }
    }

    #[test]
    fn broker_setup_refusals_do_not_settle_the_record() {
        for code in [
            RDKafkaErrorCode::Authentication,
            RDKafkaErrorCode::SaslAuthenticationFailed,
            RDKafkaErrorCode::TopicAuthorizationFailed,
            RDKafkaErrorCode::UnknownTopicOrPartition,
            RDKafkaErrorCode::UnknownPartition,
        ] {
            let error = KafkaError::MessageProduction(code);
            let answer = KafkaTopicEmitter::broker_answer(
                TOPIC_NAME,
                Ok(KafkaDeliveryReport::Failed(error.clone())),
            );
            let Err(failure) = answer else {
                panic!("{code:?} does not give the record a terminal answer");
            };
            assert_eq!(
                failure.current_context().outcome(),
                nervix_models::ConnectorOutcome::Misconfiguration,
                "{code:?}",
            );
            assert_eq!(failure.downcast_ref::<KafkaError>(), Some(&error));
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "create_time_tests.rs"]
mod create_time_tests;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "publish_tests.rs"]
mod publish_tests;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod retirement_tests;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "emitter_retirement_tests.rs"]
mod emitter_retirement_tests;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "producer_end_tests.rs"]
mod producer_end_tests;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "verification_tests.rs"]
mod verification_tests;

#[cfg(test)]
mod destination_properties;

#[cfg(test)]
mod outcome_properties;
