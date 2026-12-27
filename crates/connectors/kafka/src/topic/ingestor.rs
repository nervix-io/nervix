//! The Kafka topic ingestor and its driver-side partition inspector.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Kafka consumer configuration, polling, headers and metadata, applying partition
//!   assignments to the consumer, offset acknowledgement, partition metadata lookups and consumer
//!   retirement.
//! - **Depends on.** The connector contract, Kafka vocabulary values, the primitive boundary,
//!   `error-stack` and `rust-rdkafka`. `IngestorHost` supplies the bounded executor and the
//!   `DomainOffsets` service for domain-offset mode. `PartitionInspectorHost` supplies the
//!   executor for the inspector's metadata lookups and consumer retirement.
//! - **Must not know.** Runtime offset-state types, domain execution maps, relays, branches,
//!   how the cluster observes and schedules partitions, or registry state.

#![cfg_attr(
    nervix_lint,
    nervix::input(plans, reason = "connector host supplies validated plans")
)]
#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::host_services(
        domain_offsets,
        executor,
        reason = "the Kafka topic ingestor admits its consumer's driver jobs and destruction \
                  through its node's bounded executor, and a domain-offset instance keeps its \
                  positions in the domain-owned offsets its host keeps for it"
    )
)]

#[path = "ingestor_allowance.rs"]
mod allowance;
#[path = "ingestor_control.rs"]
mod control;
#[path = "ingestor_rejection.rs"]
mod rejection;
#[path = "ingestor_retirement.rs"]
mod retirement;

#[cfg(test)]
#[path = "ingestor_metadata_tests.rs"]
mod metadata_tests;

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    num::NonZeroUsize,
    time::Duration,
};

use allowance::{KafkaAllowanceHold, refused_partition};
use async_trait::async_trait;
use control::{CommitTask, ControlBudget, KafkaControl};
use error_stack::{Report, ResultExt as _};
use meticulous::OptionExt as _;
use nervix_connector::{
    BrokerIngestorConnector, DomainOffsetPosition, DomainOffsetResult, DomainOffsetStart,
    DomainOffsets, IngestMessageHeaders, IngestMessageMetadata, IngestMetadataRow,
    IngestMetadataValues, IngestRowHeaders, IngestTransportPosition, IngestorAckPolicy,
    IngestorBatch, IngestorBatchRequest, IngestorConnector, IngestorError, IngestorHost,
    IngestorMessage, IngestorReadCancellation, IngestorReadHold, IngestorResult, IngestorResume,
    PartitionInspectorHost,
};
use nervix_connector_kafka_declarations::{
    KafkaDeclarations, RESERVED_AUTO_OFFSET_RESET, RESERVED_ENABLE_AUTO_COMMIT,
    RESERVED_ENABLE_PARTITION_EOF, RESERVED_GROUP_ID,
};
use nervix_models::{
    ClientConfigEntry, ConnectorKind, ConnectorOutcome, ExternalPartition,
    ExternalPartitionAssignment, ExternalPartitionSet, IngestStartPosition, IngestorMetadataType,
    KAFKA_COMMIT_ANSWER_DEADLINE, KafkaTopicName, Timestamp,
};
use nervix_primitives::time::{Instant, sleep_until, timeout};
use nervix_recovery::{Discarded as _, Reported as _};
use rdkafka::{
    config::ClientConfig,
    consumer::{CommitMode, Consumer},
    error::{KafkaError, KafkaResult, RDKafkaErrorCode},
    message::{Headers, Message as KafkaMessage},
    topic_partition_list::{Offset, TopicPartitionList},
};
use rejection::KafkaConsumer;
use retirement::KafkaConsumerHandle;
use thiserror::Error;
use tracing::debug;

use super::outcomes::{ingestor_outcome, names_missing_topic};

/// How one Kafka ingestor records the offsets it has accepted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KafkaTopicIngestorOffsetMode {
    ConsumerGroup {
        group_id: String,
        commit: KafkaGroupCommit,
        /// Where a partition without a usable committed offset starts.
        start_at: IngestStartPosition,
        /// The topic's partitions as the host committed them before the instance opens, which takes
        /// in no record of any other. Absent while the instance reads whatever its group assigns it.
        committed_partitions: Option<ExternalPartitionSet>,
    },
    /// The ingestor's domain keeps its offsets. An instance reads, replaces and commits them
    /// through the domain-owned offsets its host handle hands over when it opens.
    Domain { group_id: String },
}

impl KafkaTopicIngestorOffsetMode {
    /// Whether the driver commits the positions it delivers on its own cadence.
    fn driver_commits(&self) -> bool {
        matches!(
            self,
            Self::ConsumerGroup {
                commit: KafkaGroupCommit::DriverCadence,
                ..
            }
        )
    }

    /// Where librdkafka moves a partition that has no usable position. A consumer group has
    /// declared it. A domain-offset consumer is assigned explicit offsets, so this reaches it only
    /// when retention passes the position it reads, and the next record it can read is the
    /// earliest one the partition still holds.
    fn offset_reset(&self) -> &'static str {
        let reset_to = match self {
            Self::ConsumerGroup { start_at, .. } => *start_at,
            Self::Domain { .. } => IngestStartPosition::Earliest,
        };
        match reset_to {
            IngestStartPosition::Earliest => "earliest",
            IngestStartPosition::Latest => "latest",
        }
    }

    /// The configuration of the consumer this mode reads through.
    fn consumer_config(&self, entries: &[ClientConfigEntry]) -> ClientConfig {
        let group_id = match self {
            Self::ConsumerGroup { group_id, .. } | Self::Domain { group_id, .. } => group_id,
        };
        let mut config = consumer_config(entries, group_id, self.driver_commits());
        config.set(RESERVED_AUTO_OFFSET_RESET, self.offset_reset());
        // Consumer groups store offsets only in `acknowledge` (for accepted and skipped records),
        // never on receive, so auto-commit in MODE NO ACK never passes a returned record or an
        // unadmitted inherited partition.
        if matches!(self, Self::ConsumerGroup { .. }) {
            config.set("enable.auto.offset.store", "false");
        }
        config
    }
}

/// An inherited group reader's fixed observation and at most one unadmitted native position.
/// Its broker offset remains unstored while pause and rewind run through the bounded executor.
struct KafkaGroupPartitionRead {
    partitions: ExternalPartitionSet,
    pending: Option<DomainOffsetPosition>,
    /// The partitions whose native pause belongs to topology. A hold ending must not reopen them.
    paused_for_topology: BTreeSet<i32>,
}

impl KafkaGroupPartitionRead {
    /// The reader of the topic's `partitions`, as the host committed them.
    fn new(partitions: ExternalPartitionSet) -> Self {
        Self {
            partitions,
            pending: None,
            paused_for_topology: BTreeSet::new(),
        }
    }

    /// Keep the first unadmitted record as the broker's next unread offset before a reader
    /// lifetime ends. No commit passes that record, even when the next join starts at LATEST.
    async fn finish_pending(
        &mut self,
        consumer: &KafkaConsumerHandle,
        control: &KafkaControl,
        commits: &mut GroupCommits,
        group_id: &str,
    ) -> Result<(), Report<KafkaTopicIngestorError>> {
        if let Some(position) = self.pending.clone() {
            self.paused_for_topology.insert(position.partition);
            control
                .run(consumer, {
                    let position = position.clone();
                    move |consumer, budget| {
                        let mut paused = TopicPartitionList::new();
                        paused.add_partition(&position.topic, position.partition);
                        budget.remaining()?;
                        consumer.pause(&paused).change_context(
                            KafkaTopicIngestorError::PausePartition {
                                topic: position.topic.clone(),
                                partition: position.partition,
                            },
                        )?;
                        for partition in paused.elements() {
                            partition.error().change_context(
                                KafkaTopicIngestorError::PausePartition {
                                    topic: position.topic.clone(),
                                    partition: position.partition,
                                },
                            )?;
                        }
                        consumer
                            .seek(
                                &position.topic,
                                position.partition,
                                Offset::Offset(position.offset),
                                budget.remaining()?,
                            )
                            .change_context(KafkaTopicIngestorError::Seek {
                                topic: position.topic.clone(),
                                partition: position.partition,
                            })?;
                        paused
                            .set_partition_offset(
                                &position.topic,
                                position.partition,
                                Offset::Offset(position.offset),
                            )
                            .change_context(KafkaTopicIngestorError::BuildOffsetCommit {
                                topic: position.topic,
                                partition: position.partition,
                            })?;
                        consumer
                            .store_offsets(&paused)
                            .change_context(KafkaTopicIngestorError::StoreGroupOffset)
                    }
                })
                .await?;
            let request = GroupCommitRequest::starting(&position)?;
            commits.commit(control, consumer, group_id, request).await?;
            self.pending = None;
        }
        Ok(())
    }

    async fn receive<'a>(
        &mut self,
        consumer: &'a KafkaConsumerHandle,
        control: &mut KafkaControl,
        topic: &KafkaTopicName,
        commits: &mut GroupCommits,
        group_id: &str,
    ) -> Result<rdkafka::message::BorrowedMessage<'a>, Report<KafkaTopicIngestorError>> {
        loop {
            self.finish_pending(consumer, control, commits, group_id)
                .await?;
            let message = KafkaTopicIngestor::receive_message(consumer, control, topic).await?;
            if u32::try_from(message.partition())
                .is_ok_and(|index| self.partitions.contains(ExternalPartition::new(index)))
            {
                if message.offset().checked_add(1).is_none() {
                    return Err(Report::new(KafkaTopicIngestorError::OffsetOverflow {
                        topic: message.topic().to_owned(),
                        partition: message.partition(),
                    }));
                }
                return Ok(message);
            }
            self.pending = Some(DomainOffsetPosition {
                topic: message.topic().to_owned(),
                partition: message.partition(),
                offset: message.offset(),
            });
            drop(message);
        }
    }
}

/// Who commits a consumer group's offsets, which the ingestor's acknowledgement mode decides.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KafkaGroupCommit {
    /// `MODE NO ACK`: the driver commits the positions it delivered on its own cadence,
    /// `auto.commit.interval.ms`, so acknowledging them confirms nothing on the transport.
    /// Leaving the group commits what that cadence has not committed yet.
    DriverCadence,
    /// An `ACK` mode: the ingestor commits each acknowledged batch's positions and acknowledging
    /// returns once the group's coordinator answered the commit.
    EachAcknowledgedBatch,
}

impl KafkaGroupCommit {
    /// Who commits under `acknowledgement`.
    pub fn for_acknowledgement(acknowledgement: IngestorAckPolicy) -> Self {
        match acknowledgement {
            IngestorAckPolicy::None => Self::DriverCadence,
            IngestorAckPolicy::Sequential { .. } | IngestorAckPolicy::Parallel { .. } => {
                Self::EachAcknowledgedBatch
            }
        }
    }
}

/// The complete connector-owned plan for opening Kafka ingestor instances.
///
/// The plan carries configuration only. Each instance takes from its host handle the node-owned
/// executor it admits its driver jobs through, which the node also hands its partition
/// inspectors, and in domain-offset mode the domain-owned offsets its host keeps for it.
#[derive(Clone)]
pub struct KafkaTopicIngestorPlan {
    pub config: Vec<ClientConfigEntry>,
    pub topic: KafkaTopicName,
    pub offset_mode: KafkaTopicIngestorOffsetMode,
}

#[derive(Debug, Error)]
pub enum KafkaTopicIngestorError {
    #[error(
        "failed to pause {connector} topic '{topic}' partition {partition} until its topology is \
         committed", connector = ConnectorKind::Kafka
    )]
    PausePartition { topic: String, partition: i32 },
    #[error("failed to pause {connector} topic '{topic}' while the host holds the ingestor's reads", connector = ConnectorKind::Kafka)]
    PauseForAllowance { topic: String },
    #[error("failed to pause the {connector} partitions a consumer group assigned while the host holds the ingestor's reads", connector = ConnectorKind::Kafka)]
    PauseHeldAssignment,
    #[error("failed to resume {connector} topic '{topic}' once the host stopped holding the ingestor's reads", connector = ConnectorKind::Kafka)]
    ResumeAfterAllowance { topic: String },
    #[error("failed to store a {connector} group's next unread offset", connector = ConnectorKind::Kafka)]
    StoreGroupOffset,
    #[error("scheduled {connector} partition {partition} exceeds the transport's signed coordinate", connector = ConnectorKind::Kafka)]
    PartitionCoordinate { partition: u32 },
    #[error("the {connector} ingestor cannot admit its control call", connector = ConnectorKind::Kafka)]
    ControlAdmission,
    #[error("the {connector} ingestor control call could not run", connector = ConnectorKind::Kafka)]
    ControlExecution,
    #[error("the {connector} control call did not finish within socket.timeout.ms {bound}", connector = ConnectorKind::Kafka, bound = humantime::format_duration(*timeout))]
    ControlTimeout { timeout: Duration },
    #[error("the {connector} control call was cancelled", connector = ConnectorKind::Kafka)]
    ControlCancelled,
    #[error(
        "the {connector} consumer cannot reserve the job that will destroy it",
        connector = ConnectorKind::Kafka
    )]
    RetirementAdmission,
    #[error("the {connector} consumer's creation job failed", connector = ConnectorKind::Kafka)]
    CreateConsumer,
    #[error("failed to initialize {connector} consumer", connector = ConnectorKind::Kafka)]
    Initialize,
    #[error("failed to receive from {connector} topic '{topic}'", connector = ConnectorKind::Kafka)]
    Receive { topic: String },
    #[error(
        "the {connector} start generation {accepted_generation} was accepted, but initialization \
         still requests an explicit start for generation {observed_generation}",
        connector = ConnectorKind::Kafka
    )]
    UnresolvedDomainStart {
        accepted_generation: u64,
        observed_generation: u64,
    },
    #[error("failed to subscribe to {connector} topic '{topic}'", connector = ConnectorKind::Kafka)]
    Subscribe { topic: String },
    #[error("failed to build {connector} offset commit for topic '{topic}' partition {partition}", connector = ConnectorKind::Kafka)]
    BuildOffsetCommit { topic: String, partition: i32 },
    #[error("{connector} did not commit the offsets of consumer group '{group}'", connector = ConnectorKind::Kafka)]
    CommitOffset { group: String },
    #[error("{connector} offset commit task for consumer group '{group}' failed", connector = ConnectorKind::Kafka)]
    CommitTask { group: String },
    #[error(
        "{connector} consumer group '{group}' did not answer an offset commit within {}",
        humantime::format_duration(*deadline),
        connector = ConnectorKind::Kafka
    )]
    CommitUnanswered { group: String, deadline: Duration },
    #[error("failed to build {connector} assignment for topic '{topic}' partition {partition}", connector = ConnectorKind::Kafka)]
    BuildAssignment { topic: String, partition: i32 },
    #[error("failed to assign {connector} partitions for topic '{topic}'", connector = ConnectorKind::Kafka)]
    Assign { topic: String },
    #[error("failed to clear {connector} partition assignment for topic '{topic}'", connector = ConnectorKind::Kafka)]
    Unassign { topic: String },
    #[error("failed to fetch {connector} metadata for topic '{topic}'", connector = ConnectorKind::Kafka)]
    FetchMetadata { topic: String },
    #[error("{connector} partition inspection task failed", connector = ConnectorKind::Kafka)]
    InspectPartitions,
    #[error("{connector} returned no metadata for topic '{topic}'", connector = ConnectorKind::Kafka)]
    MissingMetadata { topic: String },
    /// Kafka gives every topic at least one partition and answers a topic it is creating, or does
    /// not know, with an error code; a topic listed with none is an answer the resume retries on
    /// the ingestor's declared cadence.
    #[error("{connector} listed no partition of topic '{topic}'", connector = ConnectorKind::Kafka)]
    NoPartitions { topic: String },
    /// Nervix provisions nothing in Kafka, so a consumer reports a topic the broker does not have
    /// rather than letting the broker create it.
    #[error("{connector} topic '{topic}' does not exist", connector = ConnectorKind::Kafka)]
    MissingTopic { topic: String },
    #[error("failed to build {connector} timestamp query for topic '{topic}' partition {partition}", connector = ConnectorKind::Kafka)]
    BuildTimestampQuery { topic: String, partition: i32 },
    #[error("failed to resolve {connector} offsets by timestamp for topic '{topic}'", connector = ConnectorKind::Kafka)]
    ResolveTimestampOffsets { topic: String },
    #[error("failed to fetch {connector} watermarks for topic '{topic}' partition {partition}", connector = ConnectorKind::Kafka)]
    FetchWatermarks { topic: String, partition: i32 },
    #[error("unsupported {connector} domain offset for topic '{topic}' partition {partition}", connector = ConnectorKind::Kafka)]
    UnsupportedDomainOffset { topic: String, partition: i32 },
    #[error("failed to seek {connector} topic '{topic}' partition {partition}", connector = ConnectorKind::Kafka)]
    Seek { topic: String, partition: i32 },
    #[error("failed to read the {connector} partition assignment for topic '{topic}'", connector = ConnectorKind::Kafka)]
    ReadAssignment { topic: String },
    #[error("{connector} topic '{topic}' partition {partition} returned the maximum offset", connector = ConnectorKind::Kafka)]
    OffsetOverflow { topic: String, partition: i32 },
    #[error("{connector} topic '{topic}' partition {partition} has no offset before its minimum offset", connector = ConnectorKind::Kafka)]
    OffsetUnderflow { topic: String, partition: i32 },
    #[error("{connector} batch timeout exceeds the monotonic clock range", connector = ConnectorKind::Kafka)]
    BatchDeadline,
}

/// The offset of a partition's earliest retained record and the offset the next record produced to
/// it will take.
struct PartitionWatermarks {
    low: i64,
    high: i64,
}

impl PartitionWatermarks {
    fn fetch(
        consumer: &KafkaConsumer,
        topic: &str,
        partition: i32,
        budget: &ControlBudget<'_>,
    ) -> Result<Self, Report<KafkaTopicIngestorError>> {
        let (low, high) = consumer
            .fetch_watermarks(topic, partition, budget.remaining()?)
            .map_err(|source| {
                Report::new(source).change_context(KafkaTopicIngestorError::FetchWatermarks {
                    topic: topic.to_string(),
                    partition,
                })
            })?;
        Ok(Self { low, high })
    }
}

impl KafkaTopicIngestorError {
    /// Whether the failure is a topic the broker does not have.
    pub fn is_missing_topic(&self) -> bool {
        matches!(self, Self::MissingTopic { .. })
    }
}

#[derive(Debug, Default, PartialEq)]
enum KafkaConsumerAssignment {
    #[default]
    Unknown,
    Cleared,
    Partitions(TopicPartitionList),
}

impl KafkaConsumerAssignment {
    fn is_current(&self, assignment: &TopicPartitionList) -> bool {
        match self {
            Self::Unknown => false,
            Self::Cleared => assignment.count() == 0,
            Self::Partitions(current) => current == assignment,
        }
    }

    fn apply(
        &mut self,
        consumer: &KafkaConsumer,
        topic: &str,
        assignment: &TopicPartitionList,
    ) -> Result<(), Report<KafkaTopicIngestorError>> {
        if self.is_current(assignment) {
            return Ok(());
        }
        if assignment.count() == 0 {
            return self.clear(consumer, topic);
        }
        consumer.assign(assignment).map_err(|source| {
            Report::new(source).change_context(KafkaTopicIngestorError::Assign {
                topic: topic.to_string(),
            })
        })?;
        *self = Self::Partitions(assignment.clone());
        Ok(())
    }

    fn clear(
        &mut self,
        consumer: &KafkaConsumer,
        topic: &str,
    ) -> Result<(), Report<KafkaTopicIngestorError>> {
        if *self == Self::Cleared {
            return Ok(());
        }
        consumer.unassign().map_err(|source| {
            Report::new(source).change_context(KafkaTopicIngestorError::Unassign {
                topic: topic.to_string(),
            })
        })?;
        *self = Self::Cleared;
        Ok(())
    }
}

/// The driver's unavailable time, or the milliseconds a record carries with their original kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum KafkaRecordTimestamp {
    Unavailable,
    CreateTime(KafkaTimestampMillis),
    LogAppendTime(KafkaTimestampMillis),
}

impl From<rdkafka::Timestamp> for KafkaRecordTimestamp {
    fn from(source: rdkafka::Timestamp) -> Self {
        // The driver's own conversion resolves Kafka's external unavailable encoding.
        let Some(unix_millis) = source.to_millis() else {
            return Self::Unavailable;
        };
        let millis = KafkaTimestampMillis(unix_millis);
        match source {
            rdkafka::Timestamp::NotAvailable => Self::Unavailable,
            rdkafka::Timestamp::CreateTime(_) => Self::CreateTime(millis),
            rdkafka::Timestamp::LogAppendTime(_) => Self::LogAppendTime(millis),
        }
    }
}

/// A Kafka record timestamp as Kafka writes it: a signed count of milliseconds since the Unix epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct KafkaTimestampMillis(i64);

impl KafkaTimestampMillis {
    /// The instant these milliseconds name, or `None` before 1677-09-21 and after 2262-04-11,
    /// outside the instants a signed count of nanoseconds holds.
    fn instant(self) -> Option<Timestamp> {
        let unix_nanos = self.0.checked_mul(i64::from(super::NANOS_PER_MILLI))?;
        Some(Timestamp::from_unix_nanos(unix_nanos))
    }

    /// Hands these milliseconds over as the `DATETIME` they name, or as unrepresentable where no
    /// `DATETIME` holds that instant, so that the record is refused only where a program reads it.
    fn visit(self, values: &mut dyn IngestMetadataValues) {
        match self.instant() {
            Some(instant) => values.datetime(instant),
            None => values.unrepresentable(IngestorMetadataType::Datetime, &self),
        }
    }
}

impl fmt::Display for KafkaTimestampMillis {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let distance = self.0.unsigned_abs();
        if self.0 < 0 {
            write!(
                formatter,
                "the {connector} timestamp {distance} milliseconds before the Unix epoch",
                connector = ConnectorKind::Kafka
            )
        } else {
            write!(
                formatter,
                "the {connector} timestamp {distance} milliseconds after the Unix epoch",
                connector = ConnectorKind::Kafka
            )
        }
    }
}

pub struct KafkaTopicIngestorMessage {
    message: rdkafka::message::OwnedMessage,
    position: DomainOffsetPosition,
}

impl KafkaTopicIngestorMessage {
    fn from_message(
        message: rdkafka::message::OwnedMessage,
    ) -> Result<Self, Report<KafkaTopicIngestorError>> {
        let next_offset = message.offset().checked_add(1).ok_or_else(|| {
            Report::new(KafkaTopicIngestorError::OffsetOverflow {
                topic: message.topic().to_string(),
                partition: message.partition(),
            })
        })?;
        let position = DomainOffsetPosition {
            topic: message.topic().to_string(),
            partition: message.partition(),
            offset: next_offset,
        };
        Ok(Self { message, position })
    }
}

impl IngestMessageHeaders for KafkaTopicIngestorMessage {
    fn visit(&self, visit: &mut dyn FnMut(&str, &str)) {
        let Some(headers) = self.message.headers() else {
            return;
        };
        // The driver reads each name whole, zero bytes included, and skips a header whose name is
        // not UTF-8: Kafka does not check names, and no STRING given to read_header names it.
        for header in headers.iter() {
            let value = match header.value {
                Some(value) => String::from_utf8_lossy(value),
                None => std::borrow::Cow::Borrowed(""),
            };
            visit(header.key, value.as_ref());
        }
    }
}

impl IngestorMessage for KafkaTopicIngestorMessage {
    type Position = DomainOffsetPosition;

    fn payload(&self) -> &[u8] {
        self.message.payload().unwrap_or_default()
    }

    fn position(&self) -> &Self::Position {
        &self.position
    }

    fn headers(&self) -> &dyn IngestMessageHeaders {
        self
    }

    fn metadata(&self) -> IngestMetadataRow<'_> {
        IngestMetadataRow {
            fields: self,
            headers: IngestRowHeaders::Borrowed(self),
            position: Some(IngestTransportPosition::Kafka {
                topic: self.message.topic(),
                partition: self.message.partition(),
                offset: self.message.offset(),
            }),
        }
    }
}

/// The values of the metadata `KAFKA TOPIC` declares, in its order: the record's topic, partition
/// and offset, binary key, timestamp and kind, and whether its value is null. The timestamp is
/// converted here, when the host visits the record's metadata, never when the record is read.
impl IngestMessageMetadata for KafkaTopicIngestorMessage {
    fn payload_bytes(&self) -> usize {
        nervix_connector::IngestorMessage::payload(self).len()
    }

    fn visit_metadata(&self, values: &mut dyn IngestMetadataValues) {
        values.string(self.message.topic());
        values.i32(self.message.partition());
        values.i64(self.message.offset());
        match self.message.key() {
            Some(key) => values.bytes(key),
            None => values.absent(),
        }
        match KafkaRecordTimestamp::from(self.message.timestamp()) {
            KafkaRecordTimestamp::Unavailable => {
                values.absent();
                values.absent();
            }
            KafkaRecordTimestamp::CreateTime(millis) => {
                millis.visit(values);
                values.string("create_time");
            }
            KafkaRecordTimestamp::LogAppendTime(millis) => {
                millis.visit(values);
                values.string("log_append_time");
            }
        }
        values.bool(self.message.payload().is_none());
    }
}

/// How one open Kafka ingestor instance records the offsets it has accepted: what its plan's
/// [`KafkaTopicIngestorOffsetMode`] declares for the instance to act on, and what the instance
/// took from its host handle for that mode when it opened.
enum InstanceOffsetMode {
    ConsumerGroup {
        group_id: String,
        commit: KafkaGroupCommit,
        /// What this reader keeps of the topic's committed partitions: the position it has not
        /// admitted yet and the partitions it paused for topology.
        committed_partitions: Option<KafkaGroupPartitionRead>,
    },
    Domain {
        /// The domain-owned offsets the host keeps for this ingestor, which the instance took from
        /// its host handle when it opened and reads, replaces and commits its positions through.
        offsets: DomainOffsets,
    },
}

pub struct KafkaTopicIngestor {
    control: KafkaControl,
    /// Shared with the driver jobs the ingestor admits. A commit in flight keeps the consumer open
    /// until librdkafka answers it, and whichever holder lets it go last retires it.
    consumer: KafkaConsumerHandle,
    topic: nervix_models::KafkaTopicName,
    offset_mode: InstanceOffsetMode,
    commits: GroupCommits,
    /// Whether a rejection's floor may still be outstanding in the consumer's context, so an
    /// acknowledged commit confirms it.
    rejections_outstanding: bool,
    instance_index: u64,
    assignment: KafkaConsumerAssignment,
    observed_generation: Option<u64>,
    allowance_hold: Option<KafkaAllowanceHold>,
    /// A failure after a gathered prefix, reported by the next admitted read.
    pending_read_error: Option<Report<KafkaTopicIngestorError>>,
}

impl nervix_connector::ConnectorDeclarations for KafkaTopicIngestor {
    const DEFINED_NAMES: nervix_connector::ConnectorDefinedNames = KafkaDeclarations::DEFINED_NAMES;
}

#[async_trait]
impl IngestorConnector for KafkaTopicIngestor {
    const KIND: nervix_models::IngestorEntityKind =
        nervix_models::IngestorEntityKind::Kafka(nervix_models::KafkaIngestorEntity::Topic);

    type Plan = KafkaTopicIngestorPlan;

    /// Opens one instance, which keeps what it takes from its host handle for as long as it
    /// lives: the node-owned executor it admits its driver jobs and its consumer's retirement
    /// through, and in domain-offset mode the domain-owned offsets it keeps its positions in.
    #[expect(
        clippy::manual_async_fn,
        reason = "async_trait boxes the other lifecycle methods"
    )]
    fn open(
        plan: Self::Plan,
        host: &IngestorHost,
        instance_index: u64,
    ) -> impl Future<Output = IngestorResult<Self>> + Send {
        async move {
            let KafkaTopicIngestorPlan {
                config: entries,
                topic,
                offset_mode,
            } = plan;
            Box::pin(async move {
                let config = offset_mode.consumer_config(&entries);
                let connector = ConnectorKind::Kafka.keyword();
                let control = KafkaControl::new(&config, host.executor())
                    .change_context(IngestorError::Open { connector })?;
                // A consumer-group member services its group during a read allowance hold and
                // while a payload waits for a data-path permit.
                let allowance_hold = match &offset_mode {
                    KafkaTopicIngestorOffsetMode::ConsumerGroup { .. } => Some(
                        KafkaAllowanceHold::new(&config)
                            .change_context(IngestorError::Open { connector })?,
                    ),
                    KafkaTopicIngestorOffsetMode::Domain { .. } => None,
                };
                let consumer = KafkaConsumerHandle::create(config, host.executor())
                    .await
                    .change_context(IngestorError::Open { connector })?;
                let offset_mode = match offset_mode {
                    KafkaTopicIngestorOffsetMode::ConsumerGroup {
                        group_id,
                        commit,
                        // The consumer's configuration above starts the group there.
                        start_at: _,
                        committed_partitions,
                    } => InstanceOffsetMode::ConsumerGroup {
                        group_id,
                        commit,
                        committed_partitions: committed_partitions
                            .map(KafkaGroupPartitionRead::new),
                    },
                    KafkaTopicIngestorOffsetMode::Domain { group_id: _ } => {
                        let offsets = host
                            .domain_offsets()
                            .change_context(IngestorError::Open { connector })?;
                        InstanceOffsetMode::Domain { offsets }
                    }
                };
                Ok(Self {
                    control,
                    consumer,
                    topic,
                    offset_mode,
                    // librdkafka keeps retrying a commit it could not send for as long as the group has no
                    // reachable coordinator, so the ingestor stops waiting at the entity's declared commit
                    // wait and the commit fails. The commit stays the instance's one commit in flight,
                    // which the next commit waits for first.
                    commits: GroupCommits::new(KAFKA_COMMIT_ANSWER_DEADLINE),
                    rejections_outstanding: false,
                    instance_index,
                    assignment: KafkaConsumerAssignment::default(),
                    observed_generation: None,
                    allowance_hold,
                    pending_read_error: None,
                })
            })
            .await
        }
    }

    fn needs_resume(&mut self) -> bool {
        let InstanceOffsetMode::Domain { offsets } = &self.offset_mode else {
            return false;
        };
        offsets.generation() != self.observed_generation
    }

    async fn suspend(&mut self) -> IngestorResult<()> {
        self.control
            .finish_rebalance(&self.consumer)
            .await
            .change_context(IngestorError::Suspend {
                connector: ConnectorKind::Kafka.keyword(),
            })?;
        self.finish_unadmitted_partition()
            .await
            .change_context(IngestorError::Suspend {
                connector: ConnectorKind::Kafka.keyword(),
            })?;
        match &self.offset_mode {
            InstanceOffsetMode::ConsumerGroup {
                group_id, commit, ..
            } => self
                .commits
                .leave_group(&self.control, &self.consumer, group_id, *commit)
                .await
                .change_context(IngestorError::Suspend {
                    connector: ConnectorKind::Kafka.keyword(),
                }),
            InstanceOffsetMode::Domain { .. } => {
                self.clear_assignment()
                    .await
                    .change_context(IngestorError::Suspend {
                        connector: ConnectorKind::Kafka.keyword(),
                    })
            }
        }
    }

    async fn resume(&mut self, _host: &IngestorHost) -> IngestorResult<IngestorResume> {
        if let InstanceOffsetMode::ConsumerGroup { .. } = &self.offset_mode {
            self.control
                .finish_rebalance(&self.consumer)
                .await
                .change_context(IngestorError::Resume {
                    connector: ConnectorKind::Kafka.keyword(),
                })?;
            let topic = self.topic.as_str().to_owned();
            self.control
                .run(&self.consumer, move |consumer, _budget| {
                    consumer
                        .subscribe(&[&topic])
                        .change_context(KafkaTopicIngestorError::Subscribe { topic })
                })
                .await
                .map_err(|failure| {
                    ingestor_failure(
                        failure,
                        IngestorError::Resume {
                            connector: ConnectorKind::Kafka.keyword(),
                        },
                    )
                })?;
            if let Some(hold) = &mut self.allowance_hold {
                hold.subscribed();
            }
            return Ok(IngestorResume::Ready);
        }

        let offsets = match &mut self.offset_mode {
            InstanceOffsetMode::Domain { offsets } => offsets.clone(),
            InstanceOffsetMode::ConsumerGroup { .. } => {
                return Ok(IngestorResume::Ready);
            }
        };
        // Registered before the assignment is read, so an assignment the node installs between the
        // read and the host's wait still ends the wait.
        let assignment_change = nervix_primitives::expect_lint!(
            nervix::lifecycle_call,
            "a resume registers once for the next change of its assignment, before it reads the \
             assignment; the host retains the registration it answers while the resume waits",
            offsets.assignment_change()
        );
        let assigned = self.initialize_domain_offsets(&offsets).await?;
        if assigned {
            Ok(IngestorResume::Ready)
        } else {
            Ok(IngestorResume::Waiting {
                until: assignment_change,
            })
        }
    }

    async fn close(&mut self) -> IngestorResult<()> {
        self.control
            .finish_rebalance(&self.consumer)
            .await
            .change_context(IngestorError::Close {
                connector: ConnectorKind::Kafka.keyword(),
            })?;
        self.finish_unadmitted_partition()
            .await
            .change_context(IngestorError::Close {
                connector: ConnectorKind::Kafka.keyword(),
            })?;
        match &self.offset_mode {
            InstanceOffsetMode::ConsumerGroup {
                group_id, commit, ..
            } => self
                .commits
                .leave_group(&self.control, &self.consumer, group_id, *commit)
                .await
                .change_context(IngestorError::Close {
                    connector: ConnectorKind::Kafka.keyword(),
                }),
            InstanceOffsetMode::Domain { .. } => {
                self.clear_assignment()
                    .await
                    .change_context(IngestorError::Close {
                        connector: ConnectorKind::Kafka.keyword(),
                    })
            }
        }
    }
}

#[async_trait]
impl BrokerIngestorConnector for KafkaTopicIngestor {
    type Message = KafkaTopicIngestorMessage;
    type Position = DomainOffsetPosition;

    fn hold_maintenance(&mut self) -> Option<&mut dyn IngestorReadHold> {
        if self.allowance_hold.is_some() {
            Some(self)
        } else {
            None
        }
    }

    async fn next_batch(
        &mut self,
        _host: &IngestorHost,
        request: IngestorBatchRequest,
        cancellation: &IngestorReadCancellation,
    ) -> IngestorResult<IngestorBatch<Self::Message>> {
        if self.pending_read_error.is_some() && cancellation.is_cancelled() {
            return Ok(IngestorBatch::Interrupted {
                gathered: Vec::new(),
            });
        }
        if let Some(error) = self.pending_read_error.take() {
            return Err(ingestor_failure(
                error,
                IngestorError::Read {
                    connector: ConnectorKind::Kafka.keyword(),
                },
            ));
        }
        if self.needs_resume_fetches() {
            let Some(resumed) = cancellation
                .unless_cancelled(self.resume_after_allowance())
                .await
            else {
                return Ok(IngestorBatch::Interrupted {
                    gathered: Vec::new(),
                });
            };
            resumed.map_err(|failure| {
                ingestor_failure(
                    failure,
                    IngestorError::Read {
                        connector: ConnectorKind::Kafka.keyword(),
                    },
                )
            })?;
        }
        let first = match &mut self.offset_mode {
            InstanceOffsetMode::Domain { .. } => {
                nervix_primitives::select! {
                    message = Self::receive_message(&self.consumer, &mut self.control, &self.topic) => message,
                    () = cancellation.cancelled() => {
                        return Ok(IngestorBatch::Interrupted {
                            gathered: Vec::new(),
                        });
                    }
                }
            }
            InstanceOffsetMode::ConsumerGroup {
                committed_partitions,
                group_id,
                ..
            } => {
                let read = Self::receive_group(
                    &self.consumer,
                    &mut self.control,
                    &self.topic,
                    committed_partitions.as_mut(),
                    &mut self.commits,
                    group_id,
                );
                let Some(message) = cancellation.unless_cancelled(read).await else {
                    return Ok(IngestorBatch::Interrupted {
                        gathered: Vec::new(),
                    });
                };
                message
            }
        };
        let first = first
            .map_err(|failure| {
                ingestor_failure(
                    failure,
                    IngestorError::Read {
                        connector: ConnectorKind::Kafka.keyword(),
                    },
                )
            })?
            .detach();
        // A read that hands over a record has just polled the driver; a failed read may have
        // failed before it polled, so it leaves the hold's last recorded poll as it was.
        if let Some(hold) = &mut self.allowance_hold {
            hold.polled();
        }
        let first =
            KafkaTopicIngestorMessage::from_message(first).change_context(IngestorError::Read {
                connector: ConnectorKind::Kafka.keyword(),
            })?;
        let mut messages = Vec::with_capacity(request.max_messages.get());
        messages.push(first);
        if request.max_messages == NonZeroUsize::MIN {
            return Ok(IngestorBatch::Messages(messages));
        }
        let Some(batch_timeout) = request.batch_timeout else {
            return Ok(IngestorBatch::Messages(messages));
        };
        let Some(deadline) = Instant::now().checked_add(batch_timeout) else {
            self.pending_read_error = Some(Report::new(KafkaTopicIngestorError::BatchDeadline));
            return Ok(IngestorBatch::Messages(messages));
        };
        // Only a gather that ends on a record has just polled the driver. One that waits out its
        // batch deadline or stops at a failure leaves the service a hold owes the group due from
        // the first record's poll, which is no later than the driver's last poll.
        let mut ended_on_record = true;
        while messages.len() < request.max_messages.get() {
            nervix_primitives::task::consume_budget().await;
            nervix_primitives::select! {
                _ = nervix_primitives::declare_timer!(cadence, "Gathers further records after the first until the batch window closes", sleep_until(deadline)) => {
                    ended_on_record = false;
                    break;
                }
                next = Self::receive_next(&self.consumer, &mut self.control, &self.topic, &mut self.offset_mode, &mut self.commits) => {
                    match next {
                        Ok(message) => {
                            match KafkaTopicIngestorMessage::from_message(message.detach()) {
                                Ok(message) => messages.push(message),
                                Err(error) => {
                                    self.pending_read_error = Some(error);
                                    break;
                                }
                            }
                        }
                        Err(error) => {
                            self.pending_read_error = Some(error);
                            ended_on_record = false;
                            break;
                        }
                    }
                }
                () = cancellation.cancelled() => {
                    return Ok(IngestorBatch::Interrupted { gathered: messages });
                }
            }
        }
        if ended_on_record && let Some(hold) = &mut self.allowance_hold {
            hold.polled();
        }
        Ok(IngestorBatch::Messages(messages))
    }

    async fn acknowledge(&mut self, positions: &[Self::Position]) -> IngestorResult<()> {
        self.control
            .finish_rebalance(&self.consumer)
            .await
            .change_context(IngestorError::Acknowledge {
                connector: ConnectorKind::Kafka.keyword(),
            })?;
        let positions = latest_positions(positions);
        match &self.offset_mode {
            // MODE NO ACK: the driver commits stored offsets on its own cadence and on leave_group.
            // Storing offsets only here (never on receive) ensures the stored offset never passes a
            // record returned by RATE LIMIT PAUSE or an unadmitted inherited partition.
            InstanceOffsetMode::ConsumerGroup {
                commit: KafkaGroupCommit::DriverCadence,
                ..
            } => {
                if positions.is_empty() {
                    return Ok(());
                }
                let topic = self.topic.as_str().to_owned();
                let to_store = positions.clone();
                self.control
                    .run(&self.consumer, move |consumer, budget| {
                        let assignment = consumer.assignment().change_context(
                            KafkaTopicIngestorError::ReadAssignment {
                                topic: topic.clone(),
                            },
                        )?;
                        let assigned = AssignedPartitions::of_topic(&topic, &assignment);
                        let mut offsets = TopicPartitionList::new();
                        for position in &to_store {
                            budget.remaining()?;
                            if !assigned.contains(position) {
                                continue;
                            }
                            offsets
                                .add_partition_offset(
                                    &position.topic,
                                    position.partition,
                                    Offset::Offset(position.offset),
                                )
                                .change_context(KafkaTopicIngestorError::BuildOffsetCommit {
                                    topic: position.topic.clone(),
                                    partition: position.partition,
                                })?;
                        }
                        if offsets.count() > 0 {
                            consumer
                                .store_offsets(&offsets)
                                .change_context(KafkaTopicIngestorError::StoreGroupOffset)?;
                        }
                        Ok(())
                    })
                    .await
                    .map_err(|failure| {
                        ingestor_failure(
                            failure,
                            IngestorError::Acknowledge {
                                connector: ConnectorKind::Kafka.keyword(),
                            },
                        )
                    })?;
                if self.rejections_outstanding {
                    self.rejections_outstanding =
                        self.consumer.context().confirm_commit(&positions);
                }
                Ok(())
            }
            InstanceOffsetMode::ConsumerGroup {
                group_id,
                commit: KafkaGroupCommit::EachAcknowledgedBatch,
                ..
            } => {
                let request = GroupCommitRequest::positions(&positions).change_context(
                    IngestorError::Acknowledge {
                        connector: ConnectorKind::Kafka.keyword(),
                    },
                )?;
                self.commits
                    .commit(&self.control, &self.consumer, group_id, request)
                    .await
                    .map_err(|failure| {
                        ingestor_failure(
                            failure,
                            IngestorError::Acknowledge {
                                connector: ConnectorKind::Kafka.keyword(),
                            },
                        )
                    })?;
                // A commit past a rejected record confirms the record was delivered again, so the
                // group may resume its partition from the committed offset from now on.
                if self.rejections_outstanding {
                    self.rejections_outstanding =
                        self.consumer.context().confirm_commit(&positions);
                }
                Ok(())
            }
            InstanceOffsetMode::Domain { offsets } => {
                for position in positions {
                    nervix_primitives::task::consume_budget().await;
                    offsets
                        .commit(position)
                        .await
                        .change_context(IngestorError::Acknowledge {
                            connector: ConnectorKind::Kafka.keyword(),
                        })?;
                }
                Ok(())
            }
        }
    }

    async fn reject(&mut self, positions: &[Self::Position]) -> IngestorResult<()> {
        self.control
            .finish_rebalance(&self.consumer)
            .await
            .change_context(IngestorError::Reject {
                connector: ConnectorKind::Kafka.keyword(),
            })?;
        let starts = earliest_message_offsets(positions).change_context(IngestorError::Reject {
            connector: ConnectorKind::Kafka.keyword(),
        })?;
        // A consumer group can revoke a partition before its rewound records are read again, and
        // then resumes it from a committed offset past them, or from where its `START AT` places
        // a partition the group committed nothing for. The floor starts the partition at its
        // earliest rejected record whenever the group assigns it to this consumer, until a commit
        // passes that record. Domain offsets need none: they record only acknowledged positions,
        // which never pass a rejected record.
        if let InstanceOffsetMode::ConsumerGroup { .. } = &self.offset_mode {
            self.consumer.context().record_rejection(&starts);
            self.rejections_outstanding = true;
        }
        let topic = self.topic.as_str().to_owned();
        self.control
            .run(&self.consumer, move |consumer, budget| {
                let assignment = consumer.assignment().change_context(
                    KafkaTopicIngestorError::ReadAssignment {
                        topic: topic.clone(),
                    },
                )?;
                let assigned = AssignedPartitions::of_topic(&topic, &assignment);
                for position in starts {
                    budget.remaining()?;
                    if !assigned.contains(&position) {
                        debug!(
                            topic = position.topic.as_str(),
                            partition = position.partition,
                            offset = position.offset,
                            "rejected {connector} partition is not assigned to this consumer, so \
                             it is not sought now",
                            connector = ConnectorKind::Kafka
                        );
                        continue;
                    }
                    consumer
                        .seek(
                            &position.topic,
                            position.partition,
                            Offset::Offset(position.offset),
                            budget.remaining()?,
                        )
                        .change_context(KafkaTopicIngestorError::Seek {
                            topic: position.topic,
                            partition: position.partition,
                        })?;
                }
                Ok(())
            })
            .await
            .map_err(|failure| {
                ingestor_failure(
                    failure,
                    IngestorError::Reject {
                        connector: ConnectorKind::Kafka.keyword(),
                    },
                )
            })
    }

    async fn return_positions(&mut self, positions: &[Self::Position]) -> IngestorResult<()> {
        self.control
            .finish_rebalance(&self.consumer)
            .await
            .change_context(IngestorError::Return {
                connector: ConnectorKind::Kafka.keyword(),
            })?;
        let starts = earliest_message_offsets(positions).change_context(IngestorError::Return {
            connector: ConnectorKind::Kafka.keyword(),
        })?;
        if let InstanceOffsetMode::ConsumerGroup { .. } = &self.offset_mode {
            self.consumer.context().record_rejection(&starts);
            self.rejections_outstanding = true;
        }
        let topic = self.topic.as_str().to_owned();
        self.control
            .run(&self.consumer, move |consumer, budget| {
                let assignment = consumer.assignment().change_context(
                    KafkaTopicIngestorError::ReadAssignment {
                        topic: topic.clone(),
                    },
                )?;
                let assigned = AssignedPartitions::of_topic(&topic, &assignment);
                let mut to_pause = TopicPartitionList::new();
                for position in &starts {
                    if assigned.contains(position) {
                        to_pause.add_partition(&position.topic, position.partition);
                    }
                }
                if to_pause.count() > 0 {
                    consumer.context().record_return_paused(&to_pause);
                    consumer.pause(&to_pause).change_context(
                        KafkaTopicIngestorError::PauseForAllowance {
                            topic: topic.clone(),
                        },
                    )?;
                    refused_partition(&to_pause).change_context(
                        KafkaTopicIngestorError::PauseForAllowance {
                            topic: topic.clone(),
                        },
                    )?;
                }
                for position in starts {
                    budget.remaining()?;
                    if !assigned.contains(&position) {
                        debug!(
                            topic = position.topic.as_str(),
                            partition = position.partition,
                            offset = position.offset,
                            "returned {connector} partition is not assigned to this consumer, so \
                             it is not sought now",
                            connector = ConnectorKind::Kafka
                        );
                        continue;
                    }
                    consumer
                        .seek(
                            &position.topic,
                            position.partition,
                            Offset::Offset(position.offset),
                            budget.remaining()?,
                        )
                        .change_context(KafkaTopicIngestorError::Seek {
                            topic: position.topic,
                            partition: position.partition,
                        })?;
                }
                Ok(())
            })
            .await
            .map_err(|failure| {
                ingestor_failure(
                    failure,
                    IngestorError::Return {
                        connector: ConnectorKind::Kafka.keyword(),
                    },
                )
            })
    }
}

impl KafkaTopicIngestor {
    async fn receive_message<'a>(
        consumer: &'a KafkaConsumerHandle,
        control: &mut KafkaControl,
        topic: &KafkaTopicName,
    ) -> Result<rdkafka::message::BorrowedMessage<'a>, Report<KafkaTopicIngestorError>> {
        control
            .receive(consumer)
            .await?
            .map_err(|source| Self::receive_failure(topic, source))
    }

    async fn finish_unadmitted_partition(&mut self) -> Result<(), Report<KafkaTopicIngestorError>> {
        if let InstanceOffsetMode::ConsumerGroup {
            committed_partitions: Some(partitions),
            group_id,
            ..
        } = &mut self.offset_mode
        {
            partitions
                .finish_pending(&self.consumer, &self.control, &mut self.commits, group_id)
                .await?;
        }
        Ok(())
    }

    async fn receive_group<'a>(
        consumer: &'a KafkaConsumerHandle,
        control: &mut KafkaControl,
        topic: &KafkaTopicName,
        partitions: Option<&mut KafkaGroupPartitionRead>,
        commits: &mut GroupCommits,
        group_id: &str,
    ) -> Result<rdkafka::message::BorrowedMessage<'a>, Report<KafkaTopicIngestorError>> {
        match partitions {
            Some(partitions) => {
                partitions
                    .receive(consumer, control, topic, commits, group_id)
                    .await
            }
            None => Self::receive_message(consumer, control, topic).await,
        }
    }

    async fn receive_next<'a>(
        consumer: &'a KafkaConsumerHandle,
        control: &mut KafkaControl,
        topic: &KafkaTopicName,
        mode: &mut InstanceOffsetMode,
        commits: &mut GroupCommits,
    ) -> Result<rdkafka::message::BorrowedMessage<'a>, Report<KafkaTopicIngestorError>> {
        match mode {
            InstanceOffsetMode::ConsumerGroup {
                committed_partitions,
                group_id,
                ..
            } => {
                Self::receive_group(
                    consumer,
                    control,
                    topic,
                    committed_partitions.as_mut(),
                    commits,
                    group_id,
                )
                .await
            }
            InstanceOffsetMode::Domain { .. } => {
                Self::receive_message(consumer, control, topic).await
            }
        }
    }

    /// The failure a receive reports. A topic the broker does not have is reported by name, since
    /// the consumer never lets the broker create it.
    fn receive_failure(
        topic: &KafkaTopicName,
        source: KafkaError,
    ) -> Report<KafkaTopicIngestorError> {
        if source.rdkafka_error_code().is_some_and(names_missing_topic) {
            return Report::new(KafkaTopicIngestorError::MissingTopic {
                topic: topic.as_str().to_string(),
            })
            .attach(source);
        }
        Report::new(source).change_context(KafkaTopicIngestorError::Receive {
            topic: topic.as_str().to_string(),
        })
    }

    async fn clear_assignment(&mut self) -> Result<(), Report<KafkaTopicIngestorError>> {
        let mut assignment = std::mem::take(&mut self.assignment);
        let topic = self.topic.as_str().to_owned();
        self.assignment = self
            .control
            .run(&self.consumer, move |consumer, _budget| {
                let paused = consumer.context().return_paused();
                if !paused.is_empty() {
                    let mut to_resume = TopicPartitionList::new();
                    for partition in paused {
                        to_resume.add_partition(&topic, partition);
                    }
                    consumer
                        .resume(&to_resume)
                        .discarded("clearing return pause before unassigning domain partitions");
                    consumer.context().clear_return_paused();
                }
                assignment.clear(consumer, &topic)?;
                Ok(assignment)
            })
            .await?;
        Ok(())
    }

    /// Places this instance's partitions at the positions its domain keeps, and answers whether the
    /// cluster has committed the partitions it reads. Until it has, the instance reads none.
    async fn initialize_domain_offsets(&mut self, host: &DomainOffsets) -> IngestorResult<bool> {
        let mut accepted_start = None;
        loop {
            nervix_primitives::task::consume_budget().await;
            let topic = self.topic.as_str().to_owned();
            let partitions = self
                .control
                .run(&self.consumer, move |consumer, budget| {
                    let partitions = topic_partitions(consumer, &topic, budget)?;
                    if partitions.is_empty() {
                        return Err(Report::new(KafkaTopicIngestorError::NoPartitions { topic }));
                    }
                    Ok(partitions)
                })
                .await
                .map_err(|failure| {
                    ingestor_failure(
                        failure,
                        IngestorError::Resume {
                            connector: ConnectorKind::Kafka.keyword(),
                        },
                    )
                })?;
            let initialization = nervix_primitives::expect_lint!(
                nervix::lifecycle_call,
                "a resume installs its exact domain-offset placement before polling; the ingestor \
                 retains the resulting position",
                host.initialization(&partitions)
            )
            .await
            .change_context(IngestorError::Resume {
                connector: ConnectorKind::Kafka.keyword(),
            })?;
            let generation = initialization.generation;
            if let Some(accepted_generation) = accepted_start
                && matches!(&initialization.start, DomainOffsetStart::At(_))
            {
                return Err(Report::new(KafkaTopicIngestorError::UnresolvedDomainStart {
                    accepted_generation,
                    observed_generation: generation,
                })
                .change_context(IngestorError::Resume {
                    connector: ConnectorKind::Kafka.keyword(),
                }));
            }
            let topic = self.topic.as_str().to_owned();
            let instance_index = self.instance_index;
            let mut assignment = std::mem::take(&mut self.assignment);
            struct InitializedOffsets {
                /// Whether the cluster has committed the partitions this instance reads.
                assigned: bool,
                assignment: KafkaConsumerAssignment,
                record: DomainOffsetRecord,
            }
            let initialized = self
                .control
                .run(&self.consumer, move |consumer, budget| {
                    let assigned = initialization.assignment.is_some();
                    let scheduled = ScheduledPartitions {
                        topic: &topic,
                        partitions: &partitions,
                        assigned: scheduled_partitions(
                            initialization.assignment.as_ref(),
                            instance_index,
                        )?,
                    };
                    let start =
                        DomainStart::resolve(consumer, &scheduled, initialization.start, budget)?;
                    let paused = consumer.context().return_paused();
                    if !paused.is_empty() {
                        let mut to_resume = TopicPartitionList::new();
                        for partition in paused {
                            to_resume.add_partition(&topic, partition);
                        }
                        consumer.resume(&to_resume).discarded(
                            "clearing return pause before reassigning domain partitions",
                        );
                        consumer.context().clear_return_paused();
                    }
                    assign_offsets_for_instance(
                        consumer,
                        &scheduled,
                        start.offsets(),
                        &mut assignment,
                        budget,
                    )?;
                    Ok(InitializedOffsets {
                        assigned,
                        assignment,
                        record: start.into_record(&topic, generation),
                    })
                })
                .await
                .map_err(|failure| {
                    ingestor_failure(
                        failure,
                        IngestorError::Resume {
                            connector: ConnectorKind::Kafka.keyword(),
                        },
                    )
                })?;
            self.assignment = initialized.assignment;
            let applied_start = matches!(&initialized.record, DomainOffsetRecord::Reset { .. });
            initialized
                .record
                .store(host)
                .await
                .change_context(IngestorError::Resume {
                    connector: ConnectorKind::Kafka.keyword(),
                })?;
            if applied_start {
                // Another initializer may have accepted a different start while this instance was
                // resolving timestamps. Assign its canonical stored positions before polling.
                accepted_start = Some(generation);
                continue;
            }
            self.observed_generation = Some(generation);
            return Ok(initialized.assigned);
        }
    }
}

/// The partitions of an ingestor's topic, and which of them the domain's schedule assigns one
/// instance.
struct ScheduledPartitions<'a> {
    topic: &'a str,
    partitions: &'a [i32],
    assigned: BTreeSet<i32>,
}

/// Where a partition that has no domain offset starts.
enum UnrecordedPartitionStart {
    /// At its first record at or after a paced domain's current logical time.
    At(Timestamp),
    /// At its earliest retained record, because an unpaced domain's plain `START` places nothing.
    Earliest,
}

impl UnrecordedPartitionStart {
    /// The next offset each of `partitions` of `topic` starts at.
    fn starts(
        &self,
        consumer: &KafkaConsumer,
        topic: &str,
        partitions: &BTreeSet<i32>,
        budget: &ControlBudget<'_>,
    ) -> Result<BTreeMap<i32, i64>, Report<KafkaTopicIngestorError>> {
        if partitions.is_empty() {
            return Ok(BTreeMap::new());
        }
        match self {
            Self::At(timestamp) => offsets_at(consumer, topic, partitions, *timestamp, budget),
            Self::Earliest => earliest_offsets(consumer, topic, partitions, budget),
        }
    }
}

/// The offset of the earliest record each of `partitions` of `topic` retains.
fn earliest_offsets(
    consumer: &KafkaConsumer,
    topic: &str,
    partitions: &BTreeSet<i32>,
    budget: &ControlBudget<'_>,
) -> Result<BTreeMap<i32, i64>, Report<KafkaTopicIngestorError>> {
    let mut starts = BTreeMap::new();
    for partition in partitions {
        budget.remaining()?;
        let watermarks = PartitionWatermarks::fetch(consumer, topic, *partition, budget)?;
        starts.insert(*partition, watermarks.low);
    }
    Ok(starts)
}

/// Where the partitions a domain-offset instance reads start after it resumed.
enum DomainStart {
    /// The instance's partitions resume from their domain offsets; those in `unrecorded` had none
    /// and start where the domain's time places them, or at their earliest retained record.
    Resumed {
        offsets: BTreeMap<i32, i64>,
        unrecorded: BTreeSet<i32>,
    },
    /// A new start point places every topic partition in one canonical cut before any instance
    /// consumes its assigned slice.
    Reset { offsets: BTreeMap<i32, i64> },
}

impl DomainStart {
    fn resolve(
        consumer: &KafkaConsumer,
        scheduled: &ScheduledPartitions<'_>,
        start: DomainOffsetStart,
        budget: &ControlBudget<'_>,
    ) -> Result<Self, Report<KafkaTopicIngestorError>> {
        match start {
            DomainOffsetStart::Resume {
                positions,
                missing_partition_timestamp,
            } => {
                let unrecorded_start = match missing_partition_timestamp {
                    Some(timestamp) => UnrecordedPartitionStart::At(timestamp),
                    None => UnrecordedPartitionStart::Earliest,
                };
                Self::resume(consumer, scheduled, positions, &unrecorded_start, budget)
            }
            DomainOffsetStart::At(timestamp) => {
                let offsets = offsets_at(
                    consumer,
                    scheduled.topic,
                    &scheduled.partitions.iter().copied().collect(),
                    timestamp,
                    budget,
                )?;
                Ok(Self::Reset { offsets })
            }
        }
    }

    /// Resumes each partition the schedule assigns the instance from its domain offset, clamped to
    /// what the partition still retains, and starts each one that has none where
    /// `unrecorded_start` places it.
    fn resume(
        consumer: &KafkaConsumer,
        scheduled: &ScheduledPartitions<'_>,
        positions: Vec<DomainOffsetPosition>,
        unrecorded_start: &UnrecordedPartitionStart,
        budget: &ControlBudget<'_>,
    ) -> Result<Self, Report<KafkaTopicIngestorError>> {
        let mut recorded = BTreeMap::new();
        for position in positions {
            if position.topic == scheduled.topic {
                recorded.insert(position.partition, position.offset);
            }
        }
        let mut offsets = BTreeMap::new();
        let mut unrecorded = BTreeSet::new();
        for partition in scheduled.partitions {
            budget.remaining()?;
            if !scheduled.assigned.contains(partition) {
                continue;
            }
            let Some(next_offset) = recorded.get(partition) else {
                unrecorded.insert(*partition);
                continue;
            };
            let watermarks =
                PartitionWatermarks::fetch(consumer, scheduled.topic, *partition, budget)?;
            offsets.insert(
                *partition,
                (*next_offset).clamp(watermarks.low, watermarks.high),
            );
        }
        let starts = unrecorded_start.starts(consumer, scheduled.topic, &unrecorded, budget)?;
        offsets.extend(starts);
        Ok(Self::Resumed {
            offsets,
            unrecorded,
        })
    }

    fn offsets(&self) -> &BTreeMap<i32, i64> {
        match self {
            Self::Resumed { offsets, .. } | Self::Reset { offsets } => offsets,
        }
    }

    /// What the instance records in its domain offsets once it took its partitions up.
    fn into_record(self, topic: &str, generation: u64) -> DomainOffsetRecord {
        match self {
            Self::Resumed {
                offsets,
                unrecorded,
            } => {
                let mut starts = Vec::with_capacity(unrecorded.len());
                for (partition, offset) in offsets {
                    if unrecorded.contains(&partition) {
                        starts.push(DomainOffsetPosition {
                            topic: topic.to_string(),
                            partition,
                            offset,
                        });
                    }
                }
                DomainOffsetRecord::Starts(starts)
            }
            Self::Reset { offsets } => {
                let mut positions = Vec::with_capacity(offsets.len());
                for (partition, offset) in offsets {
                    positions.push(DomainOffsetPosition {
                        topic: topic.to_string(),
                        partition,
                        offset,
                    });
                }
                DomainOffsetRecord::Reset {
                    generation,
                    positions,
                }
            }
        }
    }
}

/// What a domain-offset instance records in its domain offsets once it took its partitions up.
enum DomainOffsetRecord {
    /// The start of each partition it took up without a domain offset, so a later resume restarts
    /// the partition there instead of placing it again, past what it has not acknowledged.
    Starts(Vec<DomainOffsetPosition>),
    /// Every partition's start at a new start point, replacing what the domain offsets recorded.
    Reset {
        generation: u64,
        positions: Vec<DomainOffsetPosition>,
    },
}

impl DomainOffsetRecord {
    async fn store(self, host: &DomainOffsets) -> DomainOffsetResult<()> {
        match self {
            Self::Starts(positions) => {
                for position in positions {
                    nervix_primitives::task::consume_budget().await;
                    host.commit(position).await?;
                }
                Ok(())
            }
            Self::Reset {
                generation,
                positions,
            } => {
                nervix_primitives::expect_lint!(
                    nervix::lifecycle_call,
                    "initialization selects one explicit starting cut before polling; recurring \
                     record acknowledgements call commit instead",
                    host.reset(generation, positions)
                )
                .await
            }
        }
    }
}

/// What one consumer-group commit commits.
enum GroupCommitRequest {
    /// A fixed next-offset cut: acknowledged records, or an unadmitted partition's starting cut.
    Positions(TopicPartitionList),
    /// The positions the driver delivered since its last commit.
    Delivered,
}

impl GroupCommitRequest {
    /// The exact next unread `positions` to retain in the broker's group cursor.
    fn positions(
        positions: &[DomainOffsetPosition],
    ) -> Result<Self, Report<KafkaTopicIngestorError>> {
        let mut offsets = TopicPartitionList::new();
        for position in positions {
            offsets
                .add_partition_offset(
                    &position.topic,
                    position.partition,
                    Offset::Offset(position.offset),
                )
                .map_err(|source| {
                    Report::new(source).change_context(KafkaTopicIngestorError::BuildOffsetCommit {
                        topic: position.topic.clone(),
                        partition: position.partition,
                    })
                })?;
        }
        Ok(Self::Positions(offsets))
    }

    /// An unadmitted partition's exact next unread offset, which a replacement must not skip.
    fn starting(position: &DomainOffsetPosition) -> Result<Self, Report<KafkaTopicIngestorError>> {
        Self::positions(std::slice::from_ref(position))
    }

    /// Commits through `consumer` and returns the coordinator's answer.
    ///
    /// librdkafka's synchronous commit parks the calling thread until the coordinator answers.
    fn commit(self, consumer: &KafkaConsumer) -> KafkaResult<()> {
        match self {
            Self::Positions(offsets) => consumer.commit(&offsets, CommitMode::Sync),
            Self::Delivered => {
                let committed = consumer.commit_consumer_state(CommitMode::Sync);
                match committed {
                    // The driver delivered nothing since its last commit.
                    Err(KafkaError::ConsumerCommit(RDKafkaErrorCode::NoOffset)) => Ok(()),
                    other => other,
                }
            }
        }
    }
}

/// One ingestor instance's consumer-group commits, which run one at a time.
///
/// A commit parks a blocking-pool thread until its coordinator answers, and the ingestor waits for
/// that answer at most `deadline`. A commit whose answer outlasts the deadline stays in flight
/// until librdkafka answers it, and the next commit waits for it first, so an instance never parks
/// more than one thread.
struct GroupCommits {
    deadline: Duration,
    /// The exact submitted commit, retained until this owner consumes its answer.
    unanswered: Option<CommitTask>,
}

impl GroupCommits {
    fn new(deadline: Duration) -> Self {
        Self {
            deadline,
            unanswered: None,
        }
    }

    /// Commits `request` for consumer group `group_id` through `consumer`, and returns once the
    /// group's coordinator answered it, or fails when the deadline passes first.
    async fn commit(
        &mut self,
        control: &KafkaControl,
        consumer: &KafkaConsumerHandle,
        group_id: &str,
        request: GroupCommitRequest,
    ) -> Result<(), Report<KafkaTopicIngestorError>> {
        if let Some(unanswered) = self.unanswered.as_mut() {
            let earlier = nervix_primitives::declare_timer!(
                deadline,
                "Bounds the wait by the operation's deadline",
                timeout(self.deadline, unanswered)
            )
            .await;
            let Ok(earlier) = earlier else {
                return Err(self.unanswered_failure(group_id));
            };
            self.unanswered = None;
            earlier.discarded(
                "the acknowledgement or leave that started this commit already timed out or was \
                 cancelled, so its late answer owes nothing",
            );
        }
        // Install before awaiting: cancellation of this future must not detach an untracked
        // commit and let the next request submit another one.
        self.unanswered = Some(control.start_commit(consumer, request));
        let pending = self
            .unanswered
            .as_mut()
            .verified("the exact commit was installed above");
        let answered = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            timeout(self.deadline, pending)
        )
        .await;
        let Ok(joined) = answered else {
            return Err(self.unanswered_failure(group_id));
        };
        self.unanswered = None;
        let executed = joined.change_context(KafkaTopicIngestorError::CommitTask {
            group: group_id.to_owned(),
        })?;
        let committed = executed?;
        committed.change_context(KafkaTopicIngestorError::CommitOffset {
            group: group_id.to_owned(),
        })
    }

    /// Leaves consumer group `group_id` through `consumer`, first committing what `commit` leaves
    /// outstanding.
    ///
    /// An acknowledged group has nothing outstanding: acknowledging a batch returned only once its
    /// commit was answered. The driver's cadence leaves the positions it delivered since its last
    /// commit, which are committed and answered before the group can hand the partitions to
    /// another member. A failed commit is returned once the consumer left the group all the same.
    async fn leave_group(
        &mut self,
        control: &KafkaControl,
        consumer: &KafkaConsumerHandle,
        group_id: &str,
        commit: KafkaGroupCommit,
    ) -> Result<(), Report<KafkaTopicIngestorError>> {
        let committed = match commit {
            KafkaGroupCommit::DriverCadence => {
                self.commit(control, consumer, group_id, GroupCommitRequest::Delivered)
                    .await
            }
            KafkaGroupCommit::EachAcknowledgedBatch => Ok(()),
        };
        let left = control
            .run(consumer, move |consumer, _budget| {
                consumer.unsubscribe();
                Ok(())
            })
            .await;
        match committed {
            Ok(()) => left,
            Err(error) => {
                left.reported("unsubscribe after a failed consumer-group commit");
                Err(error)
            }
        }
    }

    fn unanswered_failure(&self, group_id: &str) -> Report<KafkaTopicIngestorError> {
        Report::new(KafkaTopicIngestorError::CommitUnanswered {
            group: group_id.to_string(),
            deadline: self.deadline,
        })
    }
}

/// The partitions of the ingestor topic that the consumer's current assignment holds.
struct AssignedPartitions {
    topic: String,
    partitions: BTreeSet<i32>,
}

impl AssignedPartitions {
    fn of_topic(topic: &str, assignment: &TopicPartitionList) -> Self {
        let partitions = assignment
            .elements_for_topic(topic)
            .iter()
            .map(|element| element.partition())
            .collect();
        Self {
            topic: topic.to_string(),
            partitions,
        }
    }

    fn contains(&self, position: &DomainOffsetPosition) -> bool {
        position.topic == self.topic && self.partitions.contains(&position.partition)
    }
}

/// The latest acknowledged offset of every partition, ordered by topic and partition, which the
/// ingestor commits.
pub fn latest_positions(positions: &[DomainOffsetPosition]) -> Vec<DomainOffsetPosition> {
    let mut topics = BTreeMap::<String, BTreeMap<i32, i64>>::new();
    for position in positions {
        // A topic is found by its borrowed name, so only its first position copies the name. A
        // partition is found before it is inserted rather than through an entry: positions arrive
        // in runs from a few partitions, where the lookup measured faster (`bench-kafka-offsets`).
        if let Some(partitions) = topics.get_mut(&position.topic) {
            if let Some(offset) = partitions.get_mut(&position.partition) {
                *offset = (*offset).max(position.offset);
            } else {
                partitions.insert(position.partition, position.offset);
            }
        } else {
            topics.insert(
                position.topic.clone(),
                BTreeMap::from([(position.partition, position.offset)]),
            );
        }
    }
    let mut latest = Vec::new();
    for (topic, partitions) in topics {
        for (partition, offset) in partitions {
            latest.push(DomainOffsetPosition {
                topic: topic.clone(),
                partition,
                offset,
            });
        }
    }
    latest
}

/// The earliest rejected message of every partition, ordered by topic and partition, from which the
/// ingestor reads again.
pub fn earliest_message_offsets(
    positions: &[DomainOffsetPosition],
) -> Result<Vec<DomainOffsetPosition>, Report<KafkaTopicIngestorError>> {
    let mut topics = BTreeMap::<String, BTreeMap<i32, i64>>::new();
    for position in positions {
        let offset = position.offset.checked_sub(1).ok_or_else(|| {
            Report::new(KafkaTopicIngestorError::OffsetUnderflow {
                topic: position.topic.clone(),
                partition: position.partition,
            })
        })?;
        // Folded as in `latest_positions`, for the same measured reason.
        if let Some(partitions) = topics.get_mut(&position.topic) {
            if let Some(current) = partitions.get_mut(&position.partition) {
                *current = (*current).min(offset);
            } else {
                partitions.insert(position.partition, offset);
            }
        } else {
            topics.insert(
                position.topic.clone(),
                BTreeMap::from([(position.partition, offset)]),
            );
        }
    }
    let mut earliest = Vec::new();
    for (topic, partitions) in topics {
        for (partition, offset) in partitions {
            earliest.push(DomainOffsetPosition {
                topic: topic.clone(),
                partition,
                offset,
            });
        }
    }
    Ok(earliest)
}

/// The configuration of every Kafka consumer Nervix runs: the client's pass-through entries, then
/// the keys Nervix decides, which override any entry of the same name. Topic creation follows the
/// client's setting or librdkafka's consumer default; Nervix sends no explicit creation request.
fn consumer_config(
    entries: &[ClientConfigEntry],
    group_id: &str,
    enable_auto_commit: bool,
) -> ClientConfig {
    let mut config = super::driver_config(entries, nervix_models::ClientConfigBlock::Ingestor);
    let auto_commit = if enable_auto_commit { "true" } else { "false" };
    config.set(RESERVED_GROUP_ID, group_id);
    config.set(RESERVED_ENABLE_PARTITION_EOF, "false");
    config.set(RESERVED_ENABLE_AUTO_COMMIT, auto_commit);
    config
}

/// Whether the driver reported an error the Kafka declaration classifies as a setup problem.
fn is_setup_refusal(failure: &Report<KafkaTopicIngestorError>) -> bool {
    let code = failure
        .downcast_ref::<KafkaError>()
        .and_then(KafkaError::rdkafka_error_code);
    ingestor_outcome(code) == ConnectorOutcome::Misconfiguration
}

fn ingestor_failure(
    failure: Report<KafkaTopicIngestorError>,
    operation: IngestorError,
) -> Report<IngestorError> {
    let context = if is_setup_refusal(&failure) {
        IngestorError::Misconfigured {
            connector: ConnectorKind::Kafka.keyword(),
        }
    } else {
        operation
    };
    failure.change_context(context)
}

fn topic_partitions(
    consumer: &KafkaConsumer,
    topic: &str,
    budget: &ControlBudget<'_>,
) -> Result<Vec<i32>, Report<KafkaTopicIngestorError>> {
    let metadata = consumer
        .fetch_metadata(Some(topic), budget.remaining()?)
        .map_err(|source| {
            Report::new(source).change_context(KafkaTopicIngestorError::FetchMetadata {
                topic: topic.to_string(),
            })
        })?;
    let Some(topic_metadata) = metadata.topics().iter().find(|entry| entry.name() == topic) else {
        return Err(Report::new(KafkaTopicIngestorError::MissingMetadata {
            topic: topic.to_string(),
        }));
    };
    if let Some(error) = topic_metadata.error() {
        let code = error.into();
        let source = KafkaError::MetadataFetch(code);
        if names_missing_topic(code) {
            return Err(Report::new(KafkaTopicIngestorError::MissingTopic {
                topic: topic.to_string(),
            })
            .attach(source));
        }
        return Err(
            Report::new(source).change_context(KafkaTopicIngestorError::FetchMetadata {
                topic: topic.to_string(),
            }),
        );
    }
    Ok(topic_metadata
        .partitions()
        .iter()
        .map(|partition| partition.id())
        .collect())
}

/// The next offset of each of `partitions` of `topic` at `timestamp`: its first record at or after
/// the timestamp, or, when it has none yet, its end as it stood before the lookup, so a record
/// produced after the lookup is read rather than skipped.
fn offsets_at(
    consumer: &KafkaConsumer,
    topic: &str,
    partitions: &BTreeSet<i32>,
    timestamp: Timestamp,
    budget: &ControlBudget<'_>,
) -> Result<BTreeMap<i32, i64>, Report<KafkaTopicIngestorError>> {
    let timestamp_ms = timestamp.unix_nanos().div_euclid(1_000_000);
    let mut ends = BTreeMap::new();
    let mut query = TopicPartitionList::new();
    for partition in partitions {
        budget.remaining()?;
        let watermarks = PartitionWatermarks::fetch(consumer, topic, *partition, budget)?;
        ends.insert(*partition, watermarks.high);
        query
            .add_partition_offset(topic, *partition, Offset::Offset(timestamp_ms))
            .map_err(|source| {
                Report::new(source).change_context(KafkaTopicIngestorError::BuildTimestampQuery {
                    topic: topic.to_string(),
                    partition: *partition,
                })
            })?;
    }
    let resolved = consumer
        .offsets_for_times(query, budget.remaining()?)
        .map_err(|source| {
            Report::new(source).change_context(KafkaTopicIngestorError::ResolveTimestampOffsets {
                topic: topic.to_string(),
            })
        })?;
    let mut offsets = BTreeMap::new();
    for element in resolved.elements() {
        budget.remaining()?;
        let partition = element.partition();
        element.error().map_err(|source| {
            Report::new(source).change_context(KafkaTopicIngestorError::ResolveTimestampOffsets {
                topic: topic.to_string(),
            })
        })?;
        // The lookup answers only for the partitions it was asked about.
        let Some(end) = ends.get(&partition) else {
            return Err(Report::new(
                KafkaTopicIngestorError::ResolveTimestampOffsets {
                    topic: topic.to_string(),
                },
            ));
        };
        let offset = match element.offset() {
            Offset::Offset(offset) => offset,
            // No record of the partition is at or after the timestamp yet.
            Offset::End | Offset::Invalid => *end,
            Offset::Beginning | Offset::Stored | Offset::OffsetTail(_) => {
                return Err(Report::new(
                    KafkaTopicIngestorError::UnsupportedDomainOffset {
                        topic: topic.to_string(),
                        partition,
                    },
                ));
            }
        };
        offsets.insert(partition, offset);
    }
    Ok(offsets)
}

/// The partitions the domain's schedule assigns instance `instance_index`, none without a schedule.
fn scheduled_partitions(
    assignment: Option<&ExternalPartitionAssignment>,
    instance_index: u64,
) -> Result<BTreeSet<i32>, Report<KafkaTopicIngestorError>> {
    let Some(assignment) = assignment else {
        return Ok(BTreeSet::new());
    };
    let mut partitions = BTreeSet::new();
    for index in 0..assignment.partitions.count().get() {
        if !assignment.contains(instance_index, nervix_models::ExternalPartition::new(index)) {
            continue;
        }
        let partition = i32::try_from(index).map_err(|cause| {
            Report::new(cause)
                .change_context(KafkaTopicIngestorError::PartitionCoordinate { partition: index })
        })?;
        partitions.insert(partition);
    }
    Ok(partitions)
}

/// Assigns the consumer each partition `scheduled` gives the instance, at its offset in `offsets`.
fn assign_offsets_for_instance(
    consumer: &KafkaConsumer,
    scheduled: &ScheduledPartitions<'_>,
    offsets: &BTreeMap<i32, i64>,
    consumer_assignment: &mut KafkaConsumerAssignment,
    budget: &ControlBudget<'_>,
) -> Result<(), Report<KafkaTopicIngestorError>> {
    let mut assignment = TopicPartitionList::new();
    for (partition, offset) in offsets {
        budget.remaining()?;
        if scheduled.assigned.contains(partition) {
            assignment
                .add_partition_offset(scheduled.topic, *partition, Offset::Offset(*offset))
                .map_err(|source| {
                    Report::new(source).change_context(KafkaTopicIngestorError::BuildAssignment {
                        topic: scheduled.topic.to_string(),
                        partition: *partition,
                    })
                })?;
        }
    }
    budget.remaining()?;
    consumer_assignment.apply(consumer, scheduled.topic, &assignment)
}

pub struct TopicPartitionInspector {
    control: KafkaControl,
    consumer: KafkaConsumerHandle,
}

impl nervix_connector::ConnectorDeclarations for TopicPartitionInspector {
    const DEFINED_NAMES: nervix_connector::ConnectorDefinedNames = KafkaDeclarations::DEFINED_NAMES;
}

impl nervix_connector::PartitionInspector for TopicPartitionInspector {
    const CONNECTOR: ConnectorKind = ConnectorKind::Kafka;
}

#[cfg_attr(
    nervix_lint,
    nervix::host_services(
        executor,
        reason = "a Kafka partition inspector admits its consumer's metadata lookups and \
                  destruction through its node's bounded executor"
    )
)]
impl TopicPartitionInspector {
    /// Opens the inspector's consumer under `group_id`, taking from `host` the executor its
    /// metadata lookups and the consumer's destruction run on.
    pub async fn new(
        config: &[ClientConfigEntry],
        group_id: String,
        host: &PartitionInspectorHost,
    ) -> Result<Self, Report<KafkaTopicIngestorError>> {
        let client_config = consumer_config(config, &group_id, false);
        let executor = host.executor();
        let control = KafkaControl::new(&client_config, executor.clone())?;
        let consumer = KafkaConsumerHandle::create(client_config, executor.clone()).await?;
        Ok(Self { control, consumer })
    }

    pub async fn partitions(
        &self,
        topic: &str,
    ) -> Result<Vec<i32>, Report<KafkaTopicIngestorError>> {
        let topic = topic.to_owned();
        self.control
            .run(&self.consumer, move |consumer, budget| {
                topic_partitions(consumer, &topic, budget)
            })
            .await
            .map_err(|report| {
                if report.current_context().is_missing_topic() {
                    report
                } else {
                    report.change_context(KafkaTopicIngestorError::InspectPartitions)
                }
            })
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use meticulous::ResultExt as _;

    use super::*;

    fn assignment_at(offset: i64) -> TopicPartitionList {
        let mut assignment = TopicPartitionList::new();
        assignment
            .add_partition_offset("events", 0, Offset::Offset(offset))
            .assured("the test uses a nonnegative literal Kafka offset");
        assignment
    }

    fn read_written_headers(written: &[(String, String)]) -> Vec<(String, String)> {
        read_native_headers(crate::KafkaTopicEmitter::owned_headers(written))
    }

    fn read_native_headers(headers: rdkafka::message::OwnedHeaders) -> Vec<(String, String)> {
        let message = rdkafka::message::OwnedMessage::new(
            Some(b"{}".to_vec()),
            None,
            "events".to_string(),
            rdkafka::Timestamp::NotAvailable,
            0,
            0,
            Some(headers),
        );
        let message = KafkaTopicIngestorMessage::from_message(message)
            .assured("offset zero has a next offset");
        let mut visited = Vec::new();
        message.visit(&mut |name, value| visited.push((name.to_string(), value.to_string())));
        visited
    }

    #[test]
    fn written_headers_read_back_in_write_order_with_every_repeat() {
        let written = [
            ("trace", "a"),
            ("Tenant", "x"),
            ("trace", "b"),
            ("tenant", "y"),
            ("trace", ""),
            ("trace", "with\0a zero byte"),
        ]
        .map(|(name, value)| (name.to_string(), value.to_string()));
        assert_eq!(read_written_headers(&written), written);
    }

    /// A header name is read whole, a zero byte included, so a name that begins like another
    /// one stays apart from it.
    #[test]
    fn a_header_name_with_a_zero_byte_reads_whole_and_apart_from_its_prefix() {
        let written = [
            ("tenant\0id", "orders"),
            ("tenant", "acme"),
            ("tenant\0id", "invoices"),
            ("\0lead", "zero first"),
            ("", "empty"),
        ]
        .map(|(name, value)| (name.to_string(), value.to_string()));
        assert_eq!(read_written_headers(&written), written);
    }

    /// A header whose name is not UTF-8 is skipped, and the record keeps every other header in
    /// its place.
    #[test]
    fn a_header_name_that_is_not_utf8_is_skipped_and_the_others_kept() {
        use rdkafka::message::{OwnedHeaders, RawHeader};

        let written = [
            (&b"route"[..], &b"primary"[..]),
            (&b"\xffroute"[..], &b"hidden"[..]),
            (&b"tenant\0id"[..], &b"orders"[..]),
            (&b"route"[..], &b"secondary"[..]),
        ];
        let mut headers = OwnedHeaders::new_with_capacity(written.len());
        for (key, value) in written {
            headers = headers.insert_raw(RawHeader {
                key,
                value: Some(value),
            });
        }
        let expected = [
            ("route", "primary"),
            ("tenant\0id", "orders"),
            ("route", "secondary"),
        ]
        .map(|(name, value)| (name.to_string(), value.to_string()));
        assert_eq!(read_native_headers(headers), expected);
    }

    #[test]
    fn unreadable_and_null_header_values_keep_their_positions_among_repeats() {
        use rdkafka::message::{OwnedHeaders, RawHeader};

        let headers = OwnedHeaders::new()
            .insert_raw(RawHeader {
                key: b"route",
                value: Some(b"bad-\xf0\x9f/value"),
            })
            .insert_raw(RawHeader {
                key: b"label",
                value: Some("café".as_bytes()),
            })
            .insert_raw(RawHeader {
                key: b"route",
                value: None,
            })
            .insert_raw(RawHeader {
                key: b"route",
                value: Some(b""),
            })
            .insert_raw(RawHeader {
                key: b"route",
                value: Some(b"orders"),
            });
        let expected = [
            ("route", "bad-\u{fffd}/value"),
            ("label", "café"),
            ("route", ""),
            ("route", ""),
            ("route", "orders"),
        ]
        .map(|(name, value)| (name.to_string(), value.to_string()));
        assert_eq!(read_native_headers(headers), expected);
    }

    #[derive(Debug, bolero::TypeGenerator)]
    struct GeneratedHeaderWrite {
        name_index: u8,
        #[generator(bolero::generator::produce_with::<Vec<char>>().len(0_usize..=16))]
        value: Vec<char>,
    }

    #[derive(Debug, bolero::TypeGenerator)]
    struct GeneratedHeaderWrites {
        #[generator(bolero::generator::produce_with::<Vec<char>>().len(0_usize..=16))]
        custom_name: Vec<char>,
        #[generator(bolero::generator::produce_with::<Vec<GeneratedHeaderWrite>>().len(0_usize..=8))]
        entries: Vec<GeneratedHeaderWrite>,
    }

    #[test]
    fn bolero_written_kafka_headers_read_back_in_exact_order() {
        bolero::check!()
            .with_iterations(256)
            .with_max_len(1024)
            .with_type::<GeneratedHeaderWrites>()
            .for_each(|generated| {
                // A name is read whole by its length, so a zero byte anywhere in it stays.
                let custom_name: String = generated.custom_name.iter().copied().collect();
                let names = [
                    "trace",
                    "Trace",
                    "",
                    "trace\0id",
                    "\0trace",
                    custom_name.as_str(),
                ];
                let written: Vec<_> = generated
                    .entries
                    .iter()
                    .map(|entry| {
                        let name = names[usize::from(entry.name_index) % names.len()];
                        (name.to_string(), entry.value.iter().copied().collect())
                    })
                    .collect();
                assert_eq!(read_written_headers(&written), written);
            });
    }

    /// A record hands over the values of the metadata KAFKA TOPIC declares, of the declared types
    /// and in the declared order, and names its topic, partition and offset as its position.
    #[test]
    fn a_record_hands_over_its_declared_metadata_and_names_its_position() {
        use nervix_connector::{RetainedIngestMetadata, RetainedIngestMetadataValue as Value};
        use nervix_models::{IngestorEntityKind, KafkaIngestorEntity};

        let message = rdkafka::message::OwnedMessage::new(
            Some(b"{}".to_vec()),
            Some(vec![0, 255]),
            "orders".to_string(),
            rdkafka::Timestamp::CreateTime(1_234),
            3,
            42,
            None,
        );
        let message =
            KafkaTopicIngestorMessage::from_message(message).assured("offset 42 has a next offset");
        let metadata = message.metadata();

        let retained = RetainedIngestMetadata::capture(metadata.fields);
        assert_eq!(
            retained.values(),
            [
                Value::String("orders".to_string()),
                Value::I32(3),
                Value::I64(42),
                Value::Bytes(vec![0, 255]),
                Value::Datetime(Timestamp::from_unix_nanos(1_234_000_000)),
                Value::String("create_time".to_string()),
                Value::Bool(false),
            ]
        );
        let declared = nervix_models::IngestorEntityCapabilities::of(IngestorEntityKind::Kafka(
            KafkaIngestorEntity::Topic,
        ))
        .metadata;
        let declared_types = declared
            .fields()
            .iter()
            .map(|field| Some(field.ty()))
            .collect::<Vec<_>>();
        let handed_types = retained.values().iter().map(Value::ty).collect::<Vec<_>>();
        assert_eq!(handed_types, declared_types);
        assert_eq!(
            metadata.position,
            Some(IngestTransportPosition::Kafka {
                topic: "orders",
                partition: 3,
                offset: 42,
            })
        );
    }

    #[test]
    fn a_consumer_keeps_the_clients_topic_creation_setting() {
        let entries = [
            ClientConfigEntry {
                key: "bootstrap.servers".to_string(),
                value: "127.0.0.1:9092".to_string(),
            },
            ClientConfigEntry {
                key: "allow.auto.create.topics".to_string(),
                value: "true".to_string(),
            },
            ClientConfigEntry {
                key: "group.id".to_string(),
                value: "operator".to_string(),
            },
        ];

        let config = consumer_config(&entries, "nervix_domain_orders_events", true);

        assert_eq!(config.get("allow.auto.create.topics"), Some("true"));
        assert_eq!(config.get("group.id"), Some("nervix_domain_orders_events"));
        assert_eq!(config.get("enable.auto.commit"), Some("true"));
        assert_eq!(config.get("enable.partition.eof"), Some("false"));
        assert_eq!(config.get("bootstrap.servers"), Some("127.0.0.1:9092"));
        let manual = consumer_config(&entries, "nervix_domain_orders_events", false);
        assert_eq!(manual.get("enable.auto.commit"), Some("false"));
        assert_eq!(manual.get("allow.auto.create.topics"), Some("true"));
        let default = consumer_config(&entries[..1], "nervix_domain_orders_events", true);
        assert_eq!(default.get("allow.auto.create.topics"), None);
    }

    /// A consumer is created with the bounds of what it prefetches set explicitly: the client's
    /// own value where it writes one, and librdkafka 2.12.1's declared default otherwise. A
    /// producer's queue bound is not a consumer property and is left out.
    #[test]
    fn a_consumer_sets_every_prefetch_bound_explicitly_and_keeps_the_clients_own() {
        let entry = |key: &str, value: &str| ClientConfigEntry {
            key: key.to_string(),
            value: value.to_string(),
        };
        let defaults = consumer_config(
            &[entry("bootstrap.servers", "127.0.0.1:9092")],
            "nervix_domain_orders_events",
            false,
        );
        assert_eq!(defaults.get("queued.max.messages.kbytes"), Some("65536"));
        assert_eq!(defaults.get("queued.min.messages"), Some("100000"));
        assert_eq!(defaults.get("max.partition.fetch.bytes"), Some("1048576"));
        assert_eq!(defaults.get("queue.buffering.max.kbytes"), None);
        // fetch.max.bytes and receive.message.max.bytes stay librdkafka's derivation from the
        // queue bound unless the client writes them.
        assert_eq!(defaults.get("fetch.max.bytes"), None);
        assert_eq!(defaults.get("receive.message.max.bytes"), None);

        let configured = consumer_config(
            &[
                entry("bootstrap.servers", "127.0.0.1:9092"),
                entry("queued.max.messages.kbytes", "16384"),
            ],
            "nervix_domain_orders_events",
            false,
        );
        assert_eq!(configured.get("queued.max.messages.kbytes"), Some("16384"));
        configured
            .create_native_config()
            .expect("librdkafka accepts the consumer's bounds");
    }

    #[test]
    fn only_an_unknown_topic_names_a_missing_topic() {
        assert!(names_missing_topic(
            RDKafkaErrorCode::UnknownTopicOrPartition
        ));
        assert!(names_missing_topic(RDKafkaErrorCode::UnknownTopic));
        for code in [
            RDKafkaErrorCode::UnknownPartition,
            RDKafkaErrorCode::TopicAuthorizationFailed,
            RDKafkaErrorCode::LeaderNotAvailable,
            RDKafkaErrorCode::AllBrokersDown,
        ] {
            assert!(!names_missing_topic(code), "{code:?}");
        }
    }

    #[test]
    fn kafka_assignment_state_suppresses_only_identical_requests() {
        let assignment = assignment_at(10);
        let changed_offset = assignment_at(11);
        let empty = TopicPartitionList::new();
        let current = KafkaConsumerAssignment::Partitions(assignment.clone());

        assert!(current.is_current(&assignment));
        assert!(!current.is_current(&changed_offset));
        assert!(!current.is_current(&empty));
        assert!(KafkaConsumerAssignment::Cleared.is_current(&empty));
        assert!(!KafkaConsumerAssignment::Unknown.is_current(&assignment));
    }

    /// A generated acknowledged or rejected position over a few topics and partitions.
    #[derive(Debug, bolero::TypeGenerator)]
    struct GeneratedPosition {
        topic: u8,
        partition: u8,
        offset: i64,
    }

    #[derive(Debug, bolero::TypeGenerator)]
    struct GeneratedPositions {
        #[generator(bolero::generator::produce_with::<Vec<GeneratedPosition>>().len(0_usize..=64))]
        positions: Vec<GeneratedPosition>,
    }

    /// The topic partition the reference folds offsets under.
    #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
    struct PartitionKey {
        topic: String,
        partition: i32,
    }

    impl GeneratedPositions {
        fn positions(&self) -> Vec<DomainOffsetPosition> {
            self.positions
                .iter()
                .map(|position| DomainOffsetPosition {
                    topic: format!("topic-{}", position.topic % 3),
                    partition: i32::from(position.partition % 4),
                    offset: position.offset,
                })
                .collect()
        }
    }

    fn key(position: &DomainOffsetPosition) -> PartitionKey {
        PartitionKey {
            topic: position.topic.clone(),
            partition: position.partition,
        }
    }

    fn ordered(folded: BTreeMap<PartitionKey, i64>) -> Vec<DomainOffsetPosition> {
        folded
            .into_iter()
            .map(|(key, offset)| DomainOffsetPosition {
                topic: key.topic,
                partition: key.partition,
                offset,
            })
            .collect()
    }

    /// The greatest acknowledged offset of every topic partition, ordered by topic and partition.
    fn latest_reference(positions: &[DomainOffsetPosition]) -> Vec<DomainOffsetPosition> {
        let mut folded = BTreeMap::new();
        for position in positions {
            let current = folded.entry(key(position)).or_insert(position.offset);
            *current = (*current).max(position.offset);
        }
        ordered(folded)
    }

    /// The offset of the earliest rejected message of every topic partition, or absent when a
    /// position has no message before it.
    fn earliest_reference(positions: &[DomainOffsetPosition]) -> Option<Vec<DomainOffsetPosition>> {
        let mut folded = BTreeMap::new();
        for position in positions {
            let offset = position.offset.checked_sub(1)?;
            let current = folded.entry(key(position)).or_insert(offset);
            *current = (*current).min(offset);
        }
        Some(ordered(folded))
    }

    /// Acknowledged positions fold to each partition's latest offset and rejected positions to
    /// each partition's earliest message, in topic and partition order, whatever the order and
    /// repetition of the positions; a position with no message before it is refused.
    #[test]
    fn bolero_partition_offsets_fold_to_the_latest_and_earliest_per_partition() {
        bolero::check!()
            .with_iterations(256)
            .with_max_len(1024)
            .with_type::<GeneratedPositions>()
            .for_each(|generated| {
                let positions = generated.positions();
                assert_eq!(latest_positions(&positions), latest_reference(&positions));
                let expected = earliest_reference(&positions);
                match earliest_message_offsets(&positions) {
                    Ok(earliest) => assert_eq!(Some(earliest), expected),
                    Err(report) => {
                        assert_eq!(expected, None);
                        assert!(matches!(
                            report.current_context(),
                            KafkaTopicIngestorError::OffsetUnderflow { .. }
                        ));
                    }
                }
            });
    }

    #[test]
    fn kafka_positions_keep_latest_commits_and_earliest_rejections() {
        let positions = vec![
            DomainOffsetPosition {
                topic: "events".to_string(),
                partition: 0,
                offset: 12,
            },
            DomainOffsetPosition {
                topic: "events".to_string(),
                partition: 0,
                offset: 15,
            },
        ];
        assert_eq!(latest_positions(&positions)[0].offset, 15);
        assert_eq!(
            earliest_message_offsets(&positions).assured("the positions are positive")[0].offset,
            11,
        );
    }

    #[test]
    fn kafka_rewinds_only_partitions_the_consumer_is_assigned() {
        let mut assignment = TopicPartitionList::new();
        assignment.add_partition("events", 0);
        assignment.add_partition("events", 2);
        assignment.add_partition("audit", 1);
        let assigned = AssignedPartitions::of_topic("events", &assignment);

        let assigned_start = DomainOffsetPosition {
            topic: "events".to_string(),
            partition: 2,
            offset: 7,
        };
        let moved_start = DomainOffsetPosition {
            topic: "events".to_string(),
            partition: 1,
            offset: 7,
        };
        let other_topic_start = DomainOffsetPosition {
            topic: "audit".to_string(),
            partition: 1,
            offset: 7,
        };
        assert!(assigned.contains(&assigned_start));
        assert!(!assigned.contains(&moved_start));
        assert!(!assigned.contains(&other_topic_start));
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "ingestor_commit_tests.rs"]
mod commit_tests;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "ingestor_read_tests.rs"]
mod read_tests;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "ingestor_control_tests.rs"]
mod control_tests;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "ingestor_rejection_tests.rs"]
mod rejection_tests;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "ingestor_assignment_tests.rs"]
mod assignment_tests;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "ingestor_retirement_tests.rs"]
mod retirement_tests;
