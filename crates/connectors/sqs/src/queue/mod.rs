//! SQS queue emitter and the public entry points for the queue connector.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Opening the emitter from its plan, looking its queue URL up as the host's
//!   verification, validating message bodies, attributes and envelopes, grouping records into SQS
//!   requests, and reporting per-record outcomes, with the queue service's answer to a whole
//!   request or one batch entry classified by the outcomes the emitter declares.
//! - **Depends on.** The connector contract, vocabulary values, the shared SQS client builder,
//!   the kernel crate's XML character check and the AWS SQS SDK.
//! - **Must not know.** Runtime batches, relays, branches, schedules, registry state, or another
//!   connector implementation. The host evaluates the attribute and envelope values before
//!   handing the records to the emitter.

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
        dns,
        reason = "the SQS queue emitter builds its client over its node's resolver when it opens"
    )
)]

mod address;
mod answer;
mod connection;
mod ingestor;
mod offline_config;

use std::{error::Error as StdError, fmt};

use address::QueueAddress;
use ahash::{HashMap, HashMapExt, HashSet, HashSetExt};
use answer::SqsAnswer;
use async_trait::async_trait;
use aws_sdk_sqs::{
    error::ProvideErrorMetadata,
    types::{MessageAttributeValue, SendMessageBatchRequestEntry},
};
pub use connection::InvalidSqsClientKey;
use connection::{FailedRequest, SqsClientConfig, SqsRequest, SqsServiceClient};
use error_stack::{Report, ResultExt as _};
pub use ingestor::{
    SqsMessageAttributes, SqsQueueIngestor, SqsQueueIngestorError, SqsQueueIngestorMessage,
    SqsQueueIngestorPlan, SqsQueueIngestorPosition,
};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector::{
    EmitterFinish, EmitterFinishResult, EmitterHost, EmitterLifecycle, EmitterOpenError,
    EmitterRecord, EmitterRecordId, EmitterStartResult, EmitterWriteError, EntityVerification,
    PerRecordOutcome, PropertyValue, RecordEmitter, RejectedEmitterMember, TypedRecordHeader,
};
use nervix_dns::DnsResolver;
use nervix_models::{
    ClientConfigEntry, ConnectorKind, ConnectorOutcome, PropertyType, SQS_ATTRIBUTE_VALUES,
    SQS_DELAY_MAXIMUM, SQS_EMITTER_OUTCOMES, SQS_MESSAGE_SIZE_MAXIMUM, SqsSend, Timestamp,
};
use nervix_primitives::time::Instant;
use nervix_simd_kernels::{XmlChars, XmlCharsError};
pub use offline_config::validate_client_configuration;
use thiserror::Error;

const SQS: ConnectorKind = ConnectorKind::Sqs;
/// The most entries one SQS batch request carries.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "SQS takes at most ten entries in a SendMessageBatch, DeleteMessageBatch or \
                  ChangeMessageVisibilityBatch request"
    )
)]
const SQS_MAX_BATCH_ENTRIES: usize = 10;
/// The longest message group or deduplication id SQS accepts, in characters.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "SQS limits a FIFO message group and a deduplication id to 128 characters"
    )
)]
const SQS_FIFO_IDENTIFIER_MAX_CHARACTERS: usize = 128;

/// The most bytes one SQS message, and one batch request, carries, as the vocabulary declares it.
fn max_request_bytes() -> usize {
    usize::try_from(SQS_MESSAGE_SIZE_MAXIMUM.bytes().get())
        .assured("1 MiB fits the address space of every target Nervix builds for")
}

/// What one SQS emitter sends to: its client entries, queue name and request shape.
///
/// The node resolver every connection of the client resolves the endpoint host through reaches
/// the emitter through its host handle.
pub struct SqsQueueEmitterConfig {
    pub config: Vec<ClientConfigEntry>,
    pub queue: nervix_models::SqsQueueName,
    pub send: SqsSend,
}

pub struct SqsQueueEmitter {
    client: SqsServiceClient,
    /// The URL every send addresses, which the host's verification resolves.
    address: QueueAddress,
    queue: nervix_models::SqsQueueName,
    send: SqsSend,
}

/// Why the emitter could not construct a send request.
#[derive(Debug, Error)]
enum SqsPublishError {
    #[error("the {} queue URL has not been resolved", SQS)]
    UnresolvedQueueUrl,
    #[error("failed to build {} batch request entry m{index}", SQS)]
    BuildBatchEntry { index: usize },
}

/// Why one record is not a message this emitter can send.
#[derive(Debug, PartialEq, Eq, Error)]
enum SqsRecordError {
    #[error("SQS message body is not valid UTF-8")]
    InvalidBodyEncoding,
    #[error("SQS message body contains a character the service forbids")]
    ForbiddenBodyCharacter,
    #[error("SQS message has {count} attributes; the service permits at most {maximum}")]
    AttributeCount { count: usize, maximum: usize },
    #[error("SQS message attribute names must contain 1 to 256 bytes")]
    AttributeNameLength,
    #[error("SQS message attribute name '{name}' uses a reserved prefix")]
    ReservedAttributePrefix { name: String },
    #[error("invalid SQS message attribute name '{name}'")]
    InvalidAttributeName { name: String },
    #[error("SQS message attribute '{name}' contains a forbidden character")]
    ForbiddenAttributeCharacter { name: String },
    #[error("SQS message attribute '{name}' has an empty value, which SQS does not accept")]
    EmptyAttributeValue { name: String },
    #[error("invalid SQS message attribute '{name}'")]
    BuildAttribute { name: String },
    #[error("SQS FIFO message group must contain 1 to 128 characters")]
    MessageGroupLength,
    #[error("SQS FIFO message group contains an unsupported character")]
    MessageGroupCharacter,
    #[error("SQS message attribute '{name}' has a {ty} value, which SQS QUEUE does not declare")]
    UndeclaredAttributeType { name: String, ty: PropertyType },
    #[error("SQS deduplication id must contain 1 to 128 characters")]
    DeduplicationIdLength,
    #[error(
        "SQS deduplication id contains a character other than an ASCII letter, digit or \
         punctuation mark"
    )]
    DeduplicationIdCharacter,
    #[error("SQS DELAY {delay:?} is not a whole number of seconds from 0 to 900")]
    Delay { delay: std::time::Duration },
    #[error(
        "SQS message is {bytes} bytes counting its attributes and message group; SQS accepts at \
         most {maximum} bytes"
    )]
    RequestSize { bytes: usize, maximum: usize },
}

type SqsRecordResult<T> = Result<T, Report<SqsRecordError>>;

impl SqsRecordError {
    /// The rejection of record `record`, which `error` refuses before it is sent, so no queue
    /// answered it with a code: a message larger than SQS accepts, or with more attributes than it
    /// carries, is over the destination's limit, and every other refusal names a value SQS cannot
    /// hold.
    fn rejected(
        error: &Report<Self>,
        record: EmitterRecordId,
        occurred_at: Timestamp,
    ) -> RejectedEmitterMember<EmitterRecordId> {
        let message = format!("{error:#}");
        match error.current_context() {
            Self::AttributeCount { .. } | Self::RequestSize { .. } => {
                RejectedEmitterMember::over_destination_limit(record, occurred_at, message, None)
            }
            Self::InvalidBodyEncoding
            | Self::ForbiddenBodyCharacter
            | Self::AttributeNameLength
            | Self::ReservedAttributePrefix { .. }
            | Self::InvalidAttributeName { .. }
            | Self::ForbiddenAttributeCharacter { .. }
            | Self::EmptyAttributeValue { .. }
            | Self::BuildAttribute { .. }
            | Self::MessageGroupLength
            | Self::MessageGroupCharacter
            | Self::UndeclaredAttributeType { .. }
            | Self::DeduplicationIdLength
            | Self::DeduplicationIdCharacter
            | Self::Delay { .. } => {
                RejectedEmitterMember::unrepresentable(record, occurred_at, message)
            }
        }
    }
}

#[derive(Debug)]
struct PreparedSqsRecord {
    record: EmitterRecordId,
    occurred_at: Timestamp,
    body: String,
    attributes: HashMap<String, MessageAttributeValue>,
    group_id: Option<String>,
    deduplication_id: Option<String>,
    delay_seconds: Option<i32>,
    encoded_bytes: usize,
}

impl PreparedSqsRecord {
    fn new(record: EmitterRecord) -> SqsRecordResult<Self> {
        const ENCODED_IN_MEMORY: &str =
            "every term counts bytes of a record this node already holds in memory";

        // SQS QUEUE declares typed attribute values, so the host hands a record's writes over in
        // `typed_headers` and leaves its text `headers` empty. Of the envelope it declares only the
        // delay and the deduplication id.
        let EmitterRecord {
            id: record,
            destination: _,
            payload,
            headers: _,
            typed_headers,
            message_group: group_id,
            envelope,
            occurred_at,
        } = record;
        let body = match XmlChars::into_string(payload) {
            Ok(body) => body,
            Err(report) => {
                let issue = match report.current_context() {
                    XmlCharsError::InvalidUtf8 => SqsRecordError::InvalidBodyEncoding,
                    XmlCharsError::ExcludedCharacter => SqsRecordError::ForbiddenBodyCharacter,
                };
                return Err(report.change_context(issue));
            }
        };
        // A later write of a name replaces the earlier value, so the message carries one attribute
        // per name and SQS counts those, after the writes have collapsed.
        let mut attributes = HashMap::with_capacity(typed_headers.len());
        for header in typed_headers {
            let (name, attribute) = SqsQueueEmitter::attribute(header)?;
            attributes.insert(name, attribute);
        }
        if attributes.len() > 10 {
            return Err(Report::new(SqsRecordError::AttributeCount {
                count: attributes.len(),
                maximum: 10,
            }));
        }
        if let Some(group_id) = group_id.as_deref() {
            SqsQueueEmitter::validate_group_id(group_id)?;
        }
        let deduplication_id = envelope.deduplication_id;
        if let Some(deduplication_id) = deduplication_id.as_deref() {
            SqsQueueEmitter::validate_deduplication_id(deduplication_id)?;
        }
        let delay_seconds = match envelope.delay {
            Some(delay) => Some(SqsQueueEmitter::delay_seconds(delay)?),
            None => None,
        };
        let body_bytes = body.len();
        let mut attribute_bytes = 0_usize;
        for (name, attribute) in &attributes {
            // Read the value first to retain the original contribution-evaluation order.
            let value_bytes = SqsQueueEmitter::attribute_value_bytes(attribute);
            let name_bytes = name.len();
            let data_type_bytes = attribute.data_type().len();
            let name_and_type_bytes = name_bytes
                .checked_add(data_type_bytes)
                .assured(ENCODED_IN_MEMORY);
            let attribute_total_bytes = name_and_type_bytes
                .checked_add(value_bytes)
                .assured(ENCODED_IN_MEMORY);
            attribute_bytes = attribute_bytes
                .checked_add(attribute_total_bytes)
                .assured(ENCODED_IN_MEMORY);
        }
        let group_bytes = match group_id.as_ref() {
            Some(group_id) => group_id.len(),
            None => 0,
        };
        let body_and_attribute_bytes = body_bytes
            .checked_add(attribute_bytes)
            .assured(ENCODED_IN_MEMORY);
        let encoded_bytes = body_and_attribute_bytes
            .checked_add(group_bytes)
            .assured(ENCODED_IN_MEMORY);
        let maximum = max_request_bytes();
        if encoded_bytes > maximum {
            return Err(Report::new(SqsRecordError::RequestSize {
                bytes: encoded_bytes,
                maximum,
            }));
        }
        Ok(Self {
            record,
            occurred_at,
            body,
            attributes,
            group_id,
            deduplication_id,
            delay_seconds,
            encoded_bytes,
        })
    }

    /// The rejection of this record, which the queue service refused with `answer`: over the
    /// destination's limit for a message longer than the queue accepts, and otherwise a message
    /// the queue refused, worded alike whichever request shape carried it and naming the service's
    /// code.
    fn refused(&self, answer: &SqsAnswer) -> RejectedEmitterMember<EmitterRecordId> {
        let reason = answer.refusal_reason();
        let code = Some(answer.external_code());
        if answer.is_message_too_long() {
            return RejectedEmitterMember::over_destination_limit(
                self.record,
                self.occurred_at,
                reason,
                code,
            );
        }
        RejectedEmitterMember::external(self.record, self.occurred_at, reason, code)
    }
}

/// Which list in the service's response named an entry absent from the request.
#[derive(Debug, PartialEq, Eq)]
enum BatchEntryResult {
    Successful,
    Failed,
}

/// What the service's answer could not settle for one request entry or response result.
#[derive(Debug, PartialEq, Eq)]
enum BatchEntryFailure {
    Failed {
        index: usize,
        answer: SqsAnswer,
    },
    FailedWithoutCode {
        index: usize,
    },
    Duplicate {
        index: usize,
    },
    Unknown {
        result: BatchEntryResult,
        index: Option<usize>,
    },
    Omitted {
        index: usize,
    },
}

impl fmt::Display for BatchEntryFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Failed { index, answer } => {
                write!(
                    formatter,
                    "{SQS} batch entry m{index} failed with {}",
                    answer.code()
                )
            }
            Self::FailedWithoutCode { index } => {
                write!(
                    formatter,
                    "{SQS} batch entry m{index} failed without an error code"
                )
            }
            Self::Duplicate { index } => {
                write!(
                    formatter,
                    "{SQS} returned duplicate result for batch entry m{index}"
                )
            }
            Self::Unknown { result, index } => {
                let result = match result {
                    BatchEntryResult::Successful => "successful",
                    BatchEntryResult::Failed => "failed",
                };
                write!(
                    formatter,
                    "{SQS} returned an unknown {result} batch entry id"
                )?;
                // Only a request-shaped entry number is safe to print from an unrecognized ID.
                if let Some(index) = index {
                    write!(formatter, " 'm{index}'")?;
                }
                Ok(())
            }
            Self::Omitted { index } => {
                write!(formatter, "{SQS} omitted a result for batch entry m{index}")
            }
        }
    }
}

/// The entries of a batch request the queue's answer left unresolved, which fail the request.
#[derive(Debug, Default)]
struct UnresolvedBatch {
    reasons: Vec<BatchEntryFailure>,
}

impl UnresolvedBatch {
    /// The first failed entry with a code, giving precedence to a misconfiguration because it
    /// sets how long the host waits. Its code becomes `error.external_code` if the host gives up.
    fn primary_answer(&self) -> Option<&SqsAnswer> {
        let mut first = None;
        for reason in &self.reasons {
            let BatchEntryFailure::Failed { answer, .. } = reason else {
                continue;
            };
            if answer.outcome(SQS_EMITTER_OUTCOMES) == ConnectorOutcome::Misconfiguration {
                return Some(answer);
            }
            if first.is_none() {
                first = Some(answer);
            }
        }
        first
    }
}

impl fmt::Display for UnresolvedBatch {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (index, reason) in self.reasons.iter().enumerate() {
            if index != 0 {
                formatter.write_str("; ")?;
            }
            write!(formatter, "{reason}")?;
        }
        Ok(())
    }
}

impl StdError for UnresolvedBatch {}

impl SqsQueueEmitter {
    async fn prepare(config: SqsQueueEmitterConfig, host: EmitterHost) -> EmitterStartResult<Self> {
        // A node without its resolver cannot open the emitter at all, so that is reported before
        // anything its configuration says.
        let dns = host.dns().change_context(EmitterOpenError::Initialize {
            connector: SQS.keyword(),
        })?;
        let SqsQueueEmitterConfig {
            config,
            queue,
            send,
        } = config;
        let client = Self::client_from_config(&config, dns).await?;
        Ok(Self {
            client,
            address: QueueAddress::Unresolved,
            queue,
            send,
        })
    }

    /// The client `config` declares, built the same way an SQS ingestor builds its own.
    async fn client_from_config(
        config: &[ClientConfigEntry],
        dns: DnsResolver,
    ) -> EmitterStartResult<SqsServiceClient> {
        let config = SqsClientConfig::parse(config).map_err(Self::configuration_error)?;
        Ok(config.client(dns).await)
    }

    /// A key the client's connections cannot use as the emitter's configuration failure, with its
    /// chain leading the report, which `DESCRIBE EMITTER` shows.
    fn configuration_error(report: Report<InvalidSqsClientKey>) -> Report<EmitterOpenError> {
        let message = format!("{report:#}");
        report
            .change_context(EmitterOpenError::InvalidConfiguration {
                connector: SQS.keyword(),
            })
            .attach_printable(message)
    }

    /// The URL a send addresses.
    fn queue_url(&self) -> error_stack::Result<&str, SqsPublishError> {
        let Some(url) = self.address.resolved() else {
            return Err(Report::new(SqsPublishError::UnresolvedQueueUrl));
        };
        Ok(url)
    }

    /// Describes why a request could not be built in the emitter's operator-facing status.
    fn publish_error(error: Report<SqsPublishError>) -> Report<EmitterWriteError> {
        let message = format!("{error:#}");
        error
            .change_context(EmitterWriteError::Publish {
                connector: SQS.keyword(),
            })
            .attach_printable(message)
    }

    /// What `failure`, the failure of a whole request, fails the publish with: a misconfiguration
    /// where the emitter declares the service's answer one, and otherwise a failure the host
    /// retries, a refusal of a message included, since a whole batch request names no entry.
    fn request_failure<E, R>(&mut self, failure: FailedRequest<E, R>) -> Report<EmitterWriteError>
    where
        E: StdError + ProvideErrorMetadata + Send + Sync + 'static,
        R: fmt::Debug + Send + Sync + 'static,
    {
        let context = self.write_failure(failure.answer());
        failure.report(context)
    }

    /// Reports the typed per-entry causes, with the same message in the emitter's status.
    fn batch_response_failure(&mut self, batch: UnresolvedBatch) -> Report<EmitterWriteError> {
        let answer = batch.primary_answer();
        let context = self.write_failure(answer);
        let answer = answer.cloned();
        let message = batch.to_string();
        let report = Report::new(batch);
        let report = match answer {
            Some(answer) => {
                let code = answer.external_code();
                report
                    .change_context(answer)
                    .attach(code)
                    .change_context(context)
            }
            None => report.change_context(context),
        };
        report.attach_printable(message)
    }

    /// The failure a write ends with where `answer` is what the service answered, if it answered.
    /// An answer naming a queue the service does not have leaves the address stale, so the emitter
    /// looks its queue up again before it sends anything more.
    fn write_failure(&mut self, answer: Option<&SqsAnswer>) -> EmitterWriteError {
        let Some(answer) = answer else {
            return EmitterWriteError::Publish {
                connector: SQS.keyword(),
            };
        };
        if answer.names_a_missing_queue() {
            self.address.mark_stale();
        }
        match answer.outcome(SQS_EMITTER_OUTCOMES) {
            ConnectorOutcome::Misconfiguration => EmitterWriteError::Misconfigured {
                connector: SQS.keyword(),
            },
            ConnectorOutcome::RecordRejection | ConnectorOutcome::Transient => {
                EmitterWriteError::Publish {
                    connector: SQS.keyword(),
                }
            }
        }
    }

    async fn publish_single(
        &mut self,
        records: Vec<PreparedSqsRecord>,
        outcome: &mut PerRecordOutcome<EmitterRecordId>,
    ) {
        for record in records {
            nervix_primitives::task::consume_budget().await;
            let url = match self.queue_url() {
                Ok(url) => url,
                Err(error) => {
                    outcome.fail(Self::publish_error(error));
                    return;
                }
            };
            let mut request = self
                .client
                .sdk()
                .send_message()
                .queue_url(url)
                .message_body(&record.body)
                .set_message_attributes(
                    (!record.attributes.is_empty())
                        .then(|| record.attributes.clone().into_iter().collect()),
                );
            if let Some(group_id) = record.group_id.as_deref() {
                request = request.message_group_id(group_id);
            }
            if let Some(deduplication_id) = record.deduplication_id.as_deref() {
                request = request.message_deduplication_id(deduplication_id);
            }
            if let Some(delay_seconds) = record.delay_seconds {
                request = request.delay_seconds(delay_seconds);
            }
            let error = match request.send().await {
                Ok(_) => {
                    outcome.deliver(record.record);
                    continue;
                }
                Err(error) => error,
            };
            let failure = self.client.failed(SqsRequest::Send, error);
            if let Some(answer) = failure.answer()
                && answer.outcome(SQS_EMITTER_OUTCOMES) == ConnectorOutcome::RecordRejection
            {
                outcome.reject(record.refused(answer));
                continue;
            }
            outcome.fail(self.request_failure(failure));
            return;
        }
    }

    async fn publish_batches(
        &mut self,
        records: Vec<PreparedSqsRecord>,
        outcome: &mut PerRecordOutcome<EmitterRecordId>,
    ) {
        for records in Self::batch_chunks(records) {
            nervix_primitives::task::consume_budget().await;
            let url = match self.queue_url() {
                Ok(url) => url,
                Err(error) => {
                    outcome.fail(Self::publish_error(error));
                    return;
                }
            };
            let mut request = self.client.sdk().send_message_batch().queue_url(url);
            for (index, record) in records.iter().enumerate() {
                let entry = match Self::batch_entry(index, record) {
                    Ok(entry) => entry,
                    Err(error) => {
                        outcome.fail(Self::publish_error(error));
                        return;
                    }
                };
                request = request.entries(entry);
            }
            let response = match request.send().await {
                Ok(response) => response,
                Err(error) => {
                    let failure = self.client.failed(SqsRequest::SendBatch, error);
                    outcome.fail(self.request_failure(failure));
                    return;
                }
            };
            if let Some(unresolved) = Self::apply_batch_response(&records, &response, outcome) {
                outcome.fail(self.batch_response_failure(unresolved));
                return;
            }
        }
    }

    fn batch_chunks(records: Vec<PreparedSqsRecord>) -> Vec<Vec<PreparedSqsRecord>> {
        let mut chunks = Vec::new();
        let mut current = Vec::new();
        let mut current_bytes = 0_usize;
        let mut current_fifo_groups = HashSet::new();
        for record in records {
            let would_exceed_count = current.len() == SQS_MAX_BATCH_ENTRIES;
            let would_exceed_bytes = !current.is_empty()
                && record.encoded_bytes
                    > max_request_bytes().checked_sub(current_bytes).verified(
                        "PreparedSqsRecord::new rejects a record above the request limit, so a \
                         chunk's running total never passes it",
                    );
            let would_repeat_fifo_group = record
                .group_id
                .as_ref()
                .is_some_and(|group| current_fifo_groups.contains(group));
            if would_exceed_count || would_exceed_bytes || would_repeat_fifo_group {
                chunks.push(std::mem::take(&mut current));
                current_bytes = 0;
                current_fifo_groups.clear();
            }
            current_bytes = current_bytes
                .checked_add(record.encoded_bytes)
                .assured("both counts total bytes of records this node already holds in memory");
            if let Some(group) = record.group_id.as_ref() {
                current_fifo_groups.insert(group.clone());
            }
            current.push(record);
        }
        if !current.is_empty() {
            chunks.push(current);
        }
        chunks
    }

    /// Answers each record of `records` the service's `response` answered for: a delivered entry
    /// delivers its record, and a failed entry whose answer the emitter declares a refusal of the
    /// message rejects it. Every other entry, and every result the response repeats, does not know
    /// or omits, is unresolved, and fails the request.
    fn apply_batch_response(
        records: &[PreparedSqsRecord],
        response: &aws_sdk_sqs::operation::send_message_batch::SendMessageBatchOutput,
        outcome: &mut PerRecordOutcome<EmitterRecordId>,
    ) -> Option<UnresolvedBatch> {
        let mut accounted = vec![false; records.len()];
        let mut unresolved = UnresolvedBatch::default();
        for success in response.successful() {
            match Self::batch_entry_index(success.id()) {
                Some(index) if index < records.len() && !accounted[index] => {
                    accounted[index] = true;
                    outcome.deliver(records[index].record);
                }
                Some(index) if index < records.len() => {
                    unresolved
                        .reasons
                        .push(BatchEntryFailure::Duplicate { index });
                }
                index => unresolved.reasons.push(BatchEntryFailure::Unknown {
                    result: BatchEntryResult::Successful,
                    index,
                }),
            }
        }
        for failure in response.failed() {
            match Self::batch_entry_index(failure.id()) {
                Some(index) if index < records.len() && !accounted[index] => {
                    accounted[index] = true;
                    let Some(answer) = SqsAnswer::of_entry(SqsRequest::SendBatch, failure) else {
                        unresolved
                            .reasons
                            .push(BatchEntryFailure::FailedWithoutCode { index });
                        continue;
                    };
                    if answer.outcome(SQS_EMITTER_OUTCOMES) == ConnectorOutcome::RecordRejection {
                        outcome.reject(records[index].refused(&answer));
                        continue;
                    }
                    unresolved
                        .reasons
                        .push(BatchEntryFailure::Failed { index, answer });
                }
                Some(index) if index < records.len() => {
                    unresolved
                        .reasons
                        .push(BatchEntryFailure::Duplicate { index });
                }
                index => unresolved.reasons.push(BatchEntryFailure::Unknown {
                    result: BatchEntryResult::Failed,
                    index,
                }),
            }
        }
        for (index, accounted) in accounted.into_iter().enumerate() {
            if !accounted {
                unresolved
                    .reasons
                    .push(BatchEntryFailure::Omitted { index });
            }
        }
        if unresolved.reasons.is_empty() {
            return None;
        }
        Some(unresolved)
    }

    fn batch_entry_id(index: usize) -> String {
        format!("m{index}")
    }

    /// The entry of a batch request that sends `record` as the request's entry `index`, with its
    /// attributes, FIFO group, deduplication id and delay.
    fn batch_entry(
        index: usize,
        record: &PreparedSqsRecord,
    ) -> error_stack::Result<SendMessageBatchRequestEntry, SqsPublishError> {
        let mut entry = SendMessageBatchRequestEntry::builder()
            .id(Self::batch_entry_id(index))
            .message_body(&record.body)
            .set_message_attributes(
                (!record.attributes.is_empty())
                    .then(|| record.attributes.clone().into_iter().collect()),
            );
        if let Some(group_id) = record.group_id.as_deref() {
            entry = entry.message_group_id(group_id);
        }
        if let Some(deduplication_id) = record.deduplication_id.as_deref() {
            entry = entry.message_deduplication_id(deduplication_id);
        }
        if let Some(delay_seconds) = record.delay_seconds {
            entry = entry.delay_seconds(delay_seconds);
        }
        entry
            .build()
            .change_context(SqsPublishError::BuildBatchEntry { index })
    }

    /// The SQS message attribute one typed header write becomes: a `String`, `Number` or `Binary`
    /// value under the data type the vocabulary declares for the write's exact type, an integer
    /// carried as its decimal digits.
    fn attribute(header: TypedRecordHeader) -> SqsRecordResult<(String, MessageAttributeValue)> {
        let TypedRecordHeader { name, value } = header;
        Self::validate_attribute_name(&name)?;
        let ty = value.ty();
        let Some(data_type) = Self::declared_data_type(ty) else {
            return Err(Report::new(SqsRecordError::UndeclaredAttributeType {
                name,
                ty,
            }));
        };
        let builder = MessageAttributeValue::builder().data_type(data_type);
        let builder = match value {
            PropertyValue::String(text) => {
                Self::validate_attribute_text(&name, &text)?;
                builder.string_value(text)
            }
            PropertyValue::U8(number) => builder.string_value(number.to_string()),
            PropertyValue::I8(number) => builder.string_value(number.to_string()),
            PropertyValue::U16(number) => builder.string_value(number.to_string()),
            PropertyValue::I16(number) => builder.string_value(number.to_string()),
            PropertyValue::U32(number) => builder.string_value(number.to_string()),
            PropertyValue::I32(number) => builder.string_value(number.to_string()),
            PropertyValue::U64(number) => builder.string_value(number.to_string()),
            PropertyValue::I64(number) => builder.string_value(number.to_string()),
            PropertyValue::Bytes(bytes) => {
                if bytes.is_empty() {
                    return Err(Report::new(SqsRecordError::EmptyAttributeValue { name }));
                }
                builder.binary_value(aws_sdk_sqs::primitives::Blob::new(bytes))
            }
            PropertyValue::Bool(_) | PropertyValue::Datetime(_) => {
                return Err(Report::new(SqsRecordError::UndeclaredAttributeType {
                    name,
                    ty,
                }));
            }
        };
        let attribute = builder.build().map_err(|error| {
            Report::new(SqsRecordError::BuildAttribute { name: name.clone() })
                .attach_printable(error)
        })?;
        Ok((name, attribute))
    }

    /// The SQS data type the vocabulary declares for an attribute value of exact type `ty`.
    ///
    /// The declaration lists the ten types an attribute carries, so scanning it is bounded by the
    /// declaration rather than by any record.
    fn declared_data_type(ty: PropertyType) -> Option<&'static str> {
        for declared in SQS_ATTRIBUTE_VALUES {
            if declared.ty == ty {
                return Some(declared.carried_as);
            }
        }
        None
    }

    /// The bytes SQS counts for an attribute's value: its text, or its binary value.
    fn attribute_value_bytes(attribute: &MessageAttributeValue) -> usize {
        if let Some(value) = attribute.string_value() {
            return value.len();
        }
        match attribute.binary_value() {
            Some(value) => value.as_ref().len(),
            None => 0,
        }
    }

    /// The `DelaySeconds` a record's `DELAY` becomes: whole seconds, at most SQS's maximum.
    fn delay_seconds(delay: std::time::Duration) -> SqsRecordResult<i32> {
        if delay.subsec_nanos() != 0 || delay > SQS_DELAY_MAXIMUM {
            return Err(Report::new(SqsRecordError::Delay { delay }));
        }
        let seconds = i32::try_from(delay.as_secs())
            .verified("the check above holds the delay to SQS's 900-second maximum");
        Ok(seconds)
    }

    fn batch_entry_index(id: &str) -> Option<usize> {
        let index = id.strip_prefix('m')?;
        index.parse().ok()
    }

    fn validate_attribute_name(name: &str) -> SqsRecordResult<()> {
        let normalized = name.to_ascii_lowercase();
        if name.is_empty() || name.len() > 256 {
            return Err(Report::new(SqsRecordError::AttributeNameLength));
        }
        if normalized.starts_with("aws.") || normalized.starts_with("amazon.") {
            return Err(Report::new(SqsRecordError::ReservedAttributePrefix {
                name: name.to_string(),
            }));
        }
        if name.starts_with('.')
            || name.ends_with('.')
            || name.contains("..")
            || !name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
        {
            return Err(Report::new(SqsRecordError::InvalidAttributeName {
                name: name.to_string(),
            }));
        }
        Ok(())
    }

    /// Checks a `String` attribute value: SQS refuses an empty one and the characters XML forbids.
    fn validate_attribute_text(name: &str, value: &str) -> SqsRecordResult<()> {
        if value.is_empty() {
            return Err(Report::new(SqsRecordError::EmptyAttributeValue {
                name: name.to_string(),
            }));
        }
        if !XmlChars::admits(value) {
            return Err(Report::new(SqsRecordError::ForbiddenAttributeCharacter {
                name: name.to_string(),
            }));
        }
        Ok(())
    }

    fn validate_group_id(group_id: &str) -> SqsRecordResult<()> {
        if group_id.is_empty() || group_id.chars().count() > SQS_FIFO_IDENTIFIER_MAX_CHARACTERS {
            return Err(Report::new(SqsRecordError::MessageGroupLength));
        }
        if !group_id.chars().all(Self::is_fifo_identifier_character) {
            return Err(Report::new(SqsRecordError::MessageGroupCharacter));
        }
        Ok(())
    }

    fn validate_deduplication_id(deduplication_id: &str) -> SqsRecordResult<()> {
        if deduplication_id.is_empty()
            || deduplication_id.chars().count() > SQS_FIFO_IDENTIFIER_MAX_CHARACTERS
        {
            return Err(Report::new(SqsRecordError::DeduplicationIdLength));
        }
        if !deduplication_id
            .chars()
            .all(Self::is_fifo_identifier_character)
        {
            return Err(Report::new(SqsRecordError::DeduplicationIdCharacter));
        }
        Ok(())
    }

    /// Whether SQS accepts `character` in a FIFO message group or deduplication id: an ASCII
    /// letter, digit or punctuation mark.
    fn is_fifo_identifier_character(character: char) -> bool {
        character.is_ascii_alphanumeric() || character.is_ascii_punctuation()
    }
}

impl SqsQueueEmitter {
    pub const KIND: nervix_models::EmitterEntityKind =
        nervix_models::EmitterEntityKind::Sqs(nervix_models::SqsEmitterEntity::Queue);
}

#[async_trait]
impl EmitterLifecycle for SqsQueueEmitter {
    fn kind(&self) -> nervix_models::EmitterEntityKind {
        Self::KIND
    }

    /// An emitter that has not resolved its queue, or whose queue an answer left stale, looks it up
    /// before it sends anything.
    fn needs_resume(&mut self) -> bool {
        self.address.needs_lookup()
    }

    /// Looks the queue up, once the host has resumed the emitter, where the emitter holds no
    /// resolved URL: when it first resumes, and after the service answered a send with a queue it
    /// does not have. An emitter that holds its URL keeps it and sends no lookup.
    fn verify_entity(&mut self) -> Option<EntityVerification<'_>> {
        if !self.address.needs_lookup() {
            return None;
        }
        Some(Box::pin(self.address.look_up(
            &self.client,
            self.queue.as_str(),
            SQS_EMITTER_OUTCOMES,
        )))
    }

    /// Each send is answered before the publish returns, so the client holds nothing.
    async fn finish(&mut self, _deadline: Instant) -> EmitterFinishResult {
        Ok(EmitterFinish::NothingHeld)
    }
}

#[async_trait]
impl RecordEmitter for SqsQueueEmitter {
    async fn publish(&mut self, records: Vec<EmitterRecord>) -> PerRecordOutcome<EmitterRecordId> {
        let mut outcome = PerRecordOutcome::with_capacity(records.len());
        let mut prepared = Vec::with_capacity(records.len());
        for record in records {
            nervix_primitives::task::consume_budget().await;
            let record_id = record.id;
            let occurred_at = record.occurred_at;
            match PreparedSqsRecord::new(record) {
                Ok(record) => prepared.push(record),
                Err(error) => {
                    outcome.reject(SqsRecordError::rejected(&error, record_id, occurred_at))
                }
            }
        }
        match self.send {
            SqsSend::Single => self.publish_single(prepared, &mut outcome).await,
            SqsSend::Batch => self.publish_batches(prepared, &mut outcome).await,
        }
        outcome
    }
}

impl nervix_connector::ConnectorDeclarations for SqsQueueEmitter {
    const DEFINED_NAMES: nervix_connector::ConnectorDefinedNames =
        nervix_connector_sqs_declarations::SqsDeclarations::DEFINED_NAMES;
}

impl nervix_connector::EmitterConnector for SqsQueueEmitter {
    const KIND: nervix_models::EmitterEntityKind = Self::KIND;
    type Plan = SqsQueueEmitterConfig;
    async fn open(plan: Self::Plan, host: EmitterHost) -> EmitterStartResult<Self> {
        Self::prepare(plan, host).await
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod connection_tests;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::{collections::BTreeMap, time::Duration};

    use nervix_connector::RecordEnvelope;
    use nervix_models::{ExternalErrorCode, MessageErrorOperation, RejectedErrorClass};

    use super::*;
    use crate::queue::connection_tests::Fixture;

    fn client_config(timeout_ms: &str) -> Vec<ClientConfigEntry> {
        let mut config = crate::queue::connection_tests::client_config("http://127.0.0.1:9324");
        config.push(ClientConfigEntry {
            key: "timeout_ms".to_string(),
            value: timeout_ms.to_string(),
        });
        config
    }

    fn record(index: usize, payload: Vec<u8>) -> EmitterRecord {
        EmitterRecord::new(
            EmitterRecordId::new(index),
            None,
            payload,
            Vec::new(),
            Timestamp::from_unix_nanos(0),
        )
    }

    /// Header writes of `STRING` values, as the host hands an SQS emitter its typed writes.
    fn string_headers(pairs: Vec<(String, String)>) -> Vec<TypedRecordHeader> {
        let mut headers = Vec::with_capacity(pairs.len());
        for (name, value) in pairs {
            headers.push(TypedRecordHeader {
                name,
                value: PropertyValue::String(value),
            });
        }
        headers
    }

    /// A message larger than SQS accepts, or with more attributes than it carries, is over the
    /// destination's limit; a value SQS cannot hold is a `validation` refusal of `publish`. Each is
    /// found before sending, so none carries a code.
    #[test]
    fn a_local_refusal_is_over_the_destination_limit_or_a_value_sqs_cannot_hold() {
        let ten_attributes = (0..11)
            .map(|index| (format!("attribute_{index}"), "value".to_string()))
            .collect::<Vec<_>>();
        let crowded =
            record(0, b"body".to_vec()).with_typed_headers(string_headers(ten_attributes));
        let empty_value = record(1, b"body".to_vec())
            .with_typed_headers(string_headers(vec![("tenant".to_string(), String::new())]));
        let oversized = record(2, vec![b'x'; max_request_bytes() + 1]);
        for (record, class, refusal) in [
            (
                crowded,
                RejectedErrorClass::DestinationLimit,
                "SQS message has 11 attributes; the service permits at most 10",
            ),
            (
                empty_value,
                RejectedErrorClass::Validation,
                "SQS message attribute 'tenant' has an empty value, which SQS does not accept",
            ),
            (
                oversized,
                RejectedErrorClass::DestinationLimit,
                "SQS message is",
            ),
        ] {
            let id = record.id;
            let occurred_at = record.occurred_at;
            let Err(error) = PreparedSqsRecord::new(record) else {
                panic!("record {id:?} is refused before it is sent");
            };
            let rejection = SqsRecordError::rejected(&error, id, occurred_at);
            assert_eq!(rejection.id, id);
            assert_eq!(rejection.error.class, class, "{refusal}");
            assert_eq!(rejection.error.operation, MessageErrorOperation::Publish);
            assert_eq!(rejection.error.external_code, None);
            assert!(
                rejection.error.message.starts_with(refusal),
                "{}",
                rejection.error.message
            );
        }
    }

    fn prepared(payload_bytes: usize) -> PreparedSqsRecord {
        PreparedSqsRecord::new(record(0, vec![b'x'; payload_bytes]))
            .expect("test SQS record should be valid")
    }

    fn prepared_as(index: usize, payload_bytes: usize) -> PreparedSqsRecord {
        PreparedSqsRecord::new(record(index, vec![b'x'; payload_bytes]))
            .expect("test SQS record should be valid")
    }

    fn prepared_in_group(index: usize, group: &str) -> PreparedSqsRecord {
        PreparedSqsRecord::new(record(index, vec![b'x']).with_message_group(group.to_string()))
            .expect("test SQS FIFO record should be valid")
    }

    #[test]
    fn rejects_a_record_larger_than_the_declared_sqs_protocol_limit() {
        let error = PreparedSqsRecord::new(record(0, vec![b'x'; max_request_bytes() + 1]))
            .expect_err("oversized SQS record should be rejected");

        assert_eq!(
            *error.current_context(),
            SqsRecordError::RequestSize {
                bytes: max_request_bytes() + 1,
                maximum: max_request_bytes(),
            }
        );
    }

    #[test]
    fn rejects_invalid_sqs_body_and_attribute_shapes_with_typed_errors() {
        let build = |payload: Vec<u8>, headers: Vec<(String, String)>| {
            let mut record = record(0, payload);
            record.typed_headers = string_headers(headers);
            PreparedSqsRecord::new(record)
        };

        let body =
            build(vec![0], Vec::new()).expect_err("SQS must reject a forbidden body character");
        assert_eq!(
            body.current_context(),
            &SqsRecordError::ForbiddenBodyCharacter
        );

        let too_many = (0..11)
            .map(|index| (format!("attribute_{index}"), "value".to_string()))
            .collect();
        let count =
            build(vec![b'x'], too_many).expect_err("SQS must reject more than ten attributes");
        assert_eq!(
            count.current_context(),
            &SqsRecordError::AttributeCount {
                count: 11,
                maximum: 10,
            }
        );

        let empty = build(vec![b'x'], vec![(String::new(), "value".to_string())])
            .expect_err("SQS attribute names cannot be empty");
        assert_eq!(
            empty.current_context(),
            &SqsRecordError::AttributeNameLength
        );

        let reserved = build(
            vec![b'x'],
            vec![("AWS.trace".to_string(), "value".to_string())],
        )
        .expect_err("SQS attribute names cannot use reserved prefixes");
        assert!(matches!(
            reserved.current_context(),
            SqsRecordError::ReservedAttributePrefix { .. }
        ));

        let name = build(
            vec![b'x'],
            vec![("bad..name".to_string(), "value".to_string())],
        )
        .expect_err("SQS attribute names cannot contain repeated dots");
        assert!(matches!(
            name.current_context(),
            SqsRecordError::InvalidAttributeName { .. }
        ));

        let value = build(vec![b'x'], vec![("valid".to_string(), "\0".to_string())])
            .expect_err("SQS attribute values cannot contain forbidden characters");
        assert!(matches!(
            value.current_context(),
            SqsRecordError::ForbiddenAttributeCharacter { .. }
        ));

        let empty_value = build(vec![b'x'], vec![("tenant".to_string(), String::new())])
            .expect_err("SQS refuses a message attribute without a value");
        assert_eq!(
            empty_value.current_context(),
            &SqsRecordError::EmptyAttributeValue {
                name: "tenant".to_string()
            }
        );
    }

    /// SQS keeps one attribute per name, the last one written, so ten names written in eleven
    /// writes make a message of ten attributes, which SQS accepts, and the count refuses only
    /// eleven distinct names.
    #[test]
    fn attributes_are_counted_after_a_repeated_name_keeps_its_last_value() {
        let mut headers = Vec::new();
        for index in 0..10 {
            headers.push((format!("attribute_{index}"), format!("value_{index}")));
        }
        headers.push(("attribute_3".to_string(), "replaced".to_string()));
        let mut repeated = record(0, vec![b'x']);
        repeated.typed_headers = string_headers(headers.clone());
        let prepared = PreparedSqsRecord::new(repeated)
            .expect("ten distinct names are within the attribute limit");
        assert_eq!(prepared.attributes.len(), 10);
        let replaced = prepared
            .attributes
            .get("attribute_3")
            .and_then(MessageAttributeValue::string_value);
        assert_eq!(replaced, Some("replaced"));

        headers.push(("attribute_10".to_string(), "value_10".to_string()));
        let mut eleven = record(0, vec![b'x']);
        eleven.typed_headers = string_headers(headers);
        let refused =
            PreparedSqsRecord::new(eleven).expect_err("eleven distinct names exceed the limit");
        assert_eq!(
            refused.current_context(),
            &SqsRecordError::AttributeCount {
                count: 11,
                maximum: 10,
            }
        );
    }

    #[test]
    fn bodies_admit_xml_characters_and_reject_noncharacters_and_invalid_utf8() {
        let prepare = |body: &[u8]| PreparedSqsRecord::new(record(0, body.to_vec()));
        for admitted in [
            "{\"note\":\"tab\tline\nreturn\r\"}",
            "\u{7F}\u{9F}\u{D7FF}\u{E000}\u{FDD0}\u{FFFD}",
            "\u{1_0000}\u{1F600}\u{1_FFFE}\u{10_FFFF}",
            "",
        ] {
            let prepared = prepare(admitted.as_bytes()).expect("SQS admits every character");
            assert_eq!(prepared.body, admitted);
        }
        for excluded in [
            "\u{FFFE}",
            "before \u{FFFF} after",
            "\u{0}",
            "\u{B}",
            "\u{1F}",
        ] {
            let error = prepare(excluded.as_bytes())
                .expect_err("SQS forbids noncharacters U+FFFE and U+FFFF and C0 controls");
            assert_eq!(
                error.current_context(),
                &SqsRecordError::ForbiddenBodyCharacter
            );
        }
        let mut forbidden_then_invalid = "\u{FFFF}".as_bytes().to_vec();
        forbidden_then_invalid.push(0xFF);
        let mut invalid_then_forbidden = vec![0xED, 0xA0, 0x80];
        invalid_then_forbidden.extend_from_slice("\u{0}".as_bytes());
        for invalid in [forbidden_then_invalid, invalid_then_forbidden] {
            let error = prepare(&invalid).expect_err("the body is not UTF-8");
            assert_eq!(
                error.current_context(),
                &SqsRecordError::InvalidBodyEncoding
            );
        }

        let mut noncharacter_value = record(0, vec![b'x']);
        noncharacter_value.typed_headers =
            string_headers(vec![("tenant".to_string(), "\u{FFFF}".to_string())]);
        let error = PreparedSqsRecord::new(noncharacter_value)
            .expect_err("SQS forbids a noncharacter in an attribute value");
        assert_eq!(
            error.current_context(),
            &SqsRecordError::ForbiddenAttributeCharacter {
                name: "tenant".to_string()
            }
        );
    }

    #[test]
    fn request_size_counts_attribute_names_types_values_and_the_fifo_group() {
        const ATTRIBUTE_NAME: &str = "tenant";
        const ATTRIBUTE_VALUE: &str = "acme";
        const GROUP_ID: &str = "orders";

        // Every attribute the emitter builds declares the "String" data type, so those bytes count
        // against the protocol limit alongside the attribute name and value.
        let attribute_bytes = ATTRIBUTE_NAME.len() + "String".len() + ATTRIBUTE_VALUE.len();
        let body_bytes = max_request_bytes() - attribute_bytes - GROUP_ID.len();
        let headers = vec![(ATTRIBUTE_NAME.to_string(), ATTRIBUTE_VALUE.to_string())];
        let fitting = |payload_bytes: usize| {
            let mut record =
                record(0, vec![b'x'; payload_bytes]).with_message_group(GROUP_ID.to_string());
            record.typed_headers = string_headers(headers.clone());
            PreparedSqsRecord::new(record)
        };

        let record = fitting(body_bytes)
            .expect("a record that exactly fills the protocol limit should be accepted");

        assert_eq!(record.encoded_bytes, max_request_bytes());

        let error = fitting(body_bytes + 1)
            .expect_err("one byte past the protocol limit should be rejected");

        assert_eq!(
            *error.current_context(),
            SqsRecordError::RequestSize {
                bytes: max_request_bytes() + 1,
                maximum: max_request_bytes(),
            }
        );
    }

    /// A record carrying `headers` as its typed writes and `envelope` beside its payload.
    fn typed_record(headers: Vec<TypedRecordHeader>, envelope: RecordEnvelope) -> EmitterRecord {
        let mut record = record(0, vec![b'x']).with_envelope(envelope);
        record.typed_headers = headers;
        record
    }

    fn header(name: &str, value: PropertyValue) -> TypedRecordHeader {
        TypedRecordHeader {
            name: name.to_string(),
            value,
        }
    }

    #[test]
    fn typed_writes_become_attributes_of_the_data_type_their_exact_type_declares() {
        let prepared = PreparedSqsRecord::new(typed_record(
            vec![
                header("tenant", PropertyValue::String("acme".to_string())),
                header("attempt", PropertyValue::U8(3)),
                header("offset", PropertyValue::I64(-42)),
                header("total", PropertyValue::U64(u64::MAX)),
                header("digest", PropertyValue::Bytes(vec![0x00, 0xFF, 0x10])),
            ],
            RecordEnvelope::default(),
        ))
        .expect("strings, integers and bytes are the attribute types SQS QUEUE declares");

        let attribute = |name: &str| {
            let Some(attribute) = prepared.attributes.get(name) else {
                panic!("attribute {name} is written");
            };
            attribute.clone()
        };
        assert_eq!(attribute("tenant").data_type(), "String");
        assert_eq!(attribute("tenant").string_value(), Some("acme"));
        assert_eq!(attribute("attempt").data_type(), "Number");
        assert_eq!(attribute("attempt").string_value(), Some("3"));
        assert_eq!(attribute("offset").string_value(), Some("-42"));
        assert_eq!(
            attribute("total").string_value(),
            Some("18446744073709551615")
        );
        assert_eq!(attribute("digest").data_type(), "Binary");
        assert_eq!(
            attribute("digest")
                .binary_value()
                .map(|value| value.as_ref().to_vec()),
            Some(vec![0x00, 0xFF, 0x10])
        );
        // Each attribute counts its name, its data type and its value: the digits of a number
        // and the bytes of a binary value.
        let attributes = ("tenant".len() + "String".len() + "acme".len())
            + ("attempt".len() + "Number".len() + "3".len())
            + ("offset".len() + "Number".len() + "-42".len())
            + ("total".len() + "Number".len() + "18446744073709551615".len())
            + ("digest".len() + "Binary".len() + 3);
        assert_eq!(prepared.encoded_bytes, 1 + attributes);
    }

    #[test]
    fn every_integer_width_is_a_number_attribute_of_its_decimal_digits() {
        let widths = [
            (PropertyValue::I8(i8::MIN), "-128"),
            (PropertyValue::U16(u16::MAX), "65535"),
            (PropertyValue::I16(i16::MIN), "-32768"),
            (PropertyValue::U32(u32::MAX), "4294967295"),
            (PropertyValue::I32(i32::MIN), "-2147483648"),
        ];
        for (value, digits) in widths {
            let prepared = PreparedSqsRecord::new(typed_record(
                vec![header("width", value.clone())],
                RecordEnvelope::default(),
            ))
            .expect("every integer width is an attribute type SQS QUEUE declares");
            let Some(attribute) = prepared.attributes.get("width") else {
                panic!("the attribute is written for {value:?}");
            };
            assert_eq!(attribute.data_type(), "Number", "{value:?}");
            assert_eq!(attribute.string_value(), Some(digits), "{value:?}");
        }
    }

    #[test]
    fn refuses_an_empty_binary_value_and_a_type_sqs_queue_does_not_declare() {
        let empty = PreparedSqsRecord::new(typed_record(
            vec![header("digest", PropertyValue::Bytes(Vec::new()))],
            RecordEnvelope::default(),
        ))
        .expect_err("SQS refuses an empty attribute value");
        assert_eq!(
            empty.current_context(),
            &SqsRecordError::EmptyAttributeValue {
                name: "digest".to_string()
            }
        );

        let flag = PreparedSqsRecord::new(typed_record(
            vec![header("flag", PropertyValue::Bool(true))],
            RecordEnvelope::default(),
        ))
        .expect_err("no SQS data type carries a BOOL exactly");
        assert_eq!(
            flag.current_context(),
            &SqsRecordError::UndeclaredAttributeType {
                name: "flag".to_string(),
                ty: PropertyType::Bool,
            }
        );
    }

    #[test]
    fn a_batch_entry_carries_the_records_deduplication_id_delay_and_attributes() {
        let deduplicated = PreparedSqsRecord::new(
            typed_record(
                vec![header("attempt", PropertyValue::I32(2))],
                RecordEnvelope {
                    deduplication_id: Some("order-1".to_string()),
                    ..RecordEnvelope::default()
                },
            )
            .with_message_group("orders".to_string()),
        )
        .expect("a deduplication id of ASCII letters, digits and punctuation is valid");
        let entry = SqsQueueEmitter::batch_entry(3, &deduplicated)
            .expect("a prepared record builds its batch entry");
        assert_eq!(entry.id(), "m3");
        assert_eq!(entry.message_group_id(), Some("orders"));
        assert_eq!(entry.message_deduplication_id(), Some("order-1"));
        assert_eq!(entry.delay_seconds(), None);
        let attributes = entry
            .message_attributes()
            .expect("the record's attribute is sent");
        assert_eq!(attributes["attempt"].data_type(), "Number");

        let delayed = PreparedSqsRecord::new(typed_record(
            Vec::new(),
            RecordEnvelope {
                delay: Some(Duration::from_secs(900)),
                ..RecordEnvelope::default()
            },
        ))
        .expect("SQS delays a message by up to 900 seconds");
        let entry = SqsQueueEmitter::batch_entry(0, &delayed)
            .expect("a prepared record builds its batch entry");
        assert_eq!(entry.delay_seconds(), Some(900));
        assert_eq!(entry.message_deduplication_id(), None);
        assert_eq!(entry.message_attributes(), None);
    }

    #[test]
    fn refuses_a_deduplication_id_or_a_delay_sqs_does_not_accept() {
        let prepare =
            |envelope: RecordEnvelope| PreparedSqsRecord::new(typed_record(Vec::new(), envelope));
        let deduplication = |id: &str| RecordEnvelope {
            deduplication_id: Some(id.to_string()),
            ..RecordEnvelope::default()
        };
        let delay = |delay: Duration| RecordEnvelope {
            delay: Some(delay),
            ..RecordEnvelope::default()
        };

        prepare(deduplication(&"d".repeat(128)))
            .expect("a deduplication id of 128 characters is valid");
        for (id, expected) in [
            (String::new(), SqsRecordError::DeduplicationIdLength),
            ("d".repeat(129), SqsRecordError::DeduplicationIdLength),
            (
                "order 1".to_string(),
                SqsRecordError::DeduplicationIdCharacter,
            ),
            (
                "заказ".to_string(),
                SqsRecordError::DeduplicationIdCharacter,
            ),
        ] {
            let error = prepare(deduplication(&id)).expect_err("SQS refuses the deduplication id");
            assert_eq!(error.current_context(), &expected, "{id:?}");
        }

        prepare(delay(Duration::ZERO)).expect("a zero delay is valid");
        for refused in [Duration::from_millis(1500), Duration::from_secs(901)] {
            let error = prepare(delay(refused)).expect_err("SQS refuses the delay");
            assert_eq!(
                error.current_context(),
                &SqsRecordError::Delay { delay: refused }
            );
        }
    }

    #[test]
    fn batch_chunks_respect_entry_and_byte_limits_without_reordering() {
        let mut records = (0..11)
            .map(|index| prepared_as(index, 1))
            .collect::<Vec<_>>();
        records.push(prepared(max_request_bytes()));
        records.push(prepared(2));

        let chunks = SqsQueueEmitter::batch_chunks(records);
        let records = chunks
            .iter()
            .flatten()
            .map(|record| record.record)
            .collect::<Vec<_>>();

        assert_eq!(
            chunks.iter().map(Vec::len).collect::<Vec<_>>(),
            [10, 1, 1, 1]
        );
        assert_eq!(records[0], EmitterRecordId::new(0));
        assert_eq!(records[10], EmitterRecordId::new(10));
    }

    #[test]
    fn batch_chunks_never_send_two_records_from_one_fifo_group_together() {
        let records = vec![
            prepared_in_group(0, "acme"),
            prepared_in_group(1, "beta"),
            prepared_in_group(2, "acme"),
            prepared_in_group(3, "beta"),
        ];

        let chunks = SqsQueueEmitter::batch_chunks(records);
        let records = chunks
            .iter()
            .map(|chunk| {
                chunk
                    .iter()
                    .map(|record| record.record.index())
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();

        assert_eq!(records, [vec![0, 1], vec![2, 3]]);
    }

    /// The attribute names a generated record draws from.
    const ATTRIBUTE_NAMES: [&str; 5] = ["tenant", "trace-id", "a.b", "x_1", "Region"];

    /// The FIFO message groups a generated record draws from.
    const MESSAGE_GROUPS: [&str; 4] = ["orders", "b", "group-with-a-longer-name", "#1"];

    /// What a generated body repeats: characters of one, two, three and four UTF-8 bytes, and the
    /// whitespace XML admits.
    const BODY_PIECES: [&str; 6] = ["x", "é", "日", "😀", "\t", "\n"];

    /// The first selector value that draws a near-limit body: one value in eight.
    const NEAR_LIMIT_FROM: u8 = 224;

    /// A generated body length: small, or, for one body in eight, within a few bytes either side
    /// of what fills the request limit beside the record's attributes and message group. A
    /// near-limit body holds about a mebibyte, so drawing it rarely keeps one case within a few
    /// mebibytes while most cases still carry one.
    #[derive(Debug, bolero::TypeGenerator)]
    struct BodyLength {
        pieces: u16,
        piece: u8,
        near_limit: u8,
        offset: i16,
    }

    /// A generated attribute value of each type SQS QUEUE declares: text, an integer SQS carries
    /// as its decimal digits, and bytes.
    #[derive(Debug, bolero::TypeGenerator)]
    enum GeneratedValue {
        Text { bytes: u8 },
        Number(i64),
        Binary { bytes: u8 },
    }

    #[derive(Debug, bolero::TypeGenerator)]
    struct GeneratedAttribute {
        name: u8,
        value: GeneratedValue,
    }

    #[derive(Debug, bolero::TypeGenerator)]
    struct GeneratedRecord {
        body: BodyLength,
        #[generator(bolero::generator::produce_with::<Vec<GeneratedAttribute>>().len(0_usize..=4))]
        attributes: Vec<GeneratedAttribute>,
        group: Option<u8>,
    }

    impl GeneratedRecord {
        /// The record's attributes, each name once, the last value written for a name kept.
        fn headers(&self) -> Vec<TypedRecordHeader> {
            let mut values = BTreeMap::new();
            for attribute in &self.attributes {
                let name = ATTRIBUTE_NAMES[usize::from(attribute.name) % ATTRIBUTE_NAMES.len()];
                let value = match attribute.value {
                    GeneratedValue::Text { bytes } => {
                        PropertyValue::String("v".repeat(usize::from(bytes % 64) + 1))
                    }
                    GeneratedValue::Number(number) => PropertyValue::I64(number),
                    GeneratedValue::Binary { bytes } => {
                        PropertyValue::Bytes(vec![0xAB; usize::from(bytes % 64) + 1])
                    }
                };
                values.insert(name, value);
            }
            let mut headers = Vec::with_capacity(values.len());
            for (name, value) in values {
                headers.push(TypedRecordHeader {
                    name: name.to_string(),
                    value,
                });
            }
            headers
        }

        fn group(&self) -> Option<String> {
            self.group
                .map(|group| MESSAGE_GROUPS[usize::from(group) % MESSAGE_GROUPS.len()].to_string())
        }

        /// The bytes SQS counts for everything but the body: each attribute's name, its data type
        /// and its value, and the message group.
        fn envelope_bytes(&self) -> usize {
            let mut bytes = 0;
            for header in self.headers() {
                let (data_type, value) = match &header.value {
                    PropertyValue::String(text) => ("String", text.len()),
                    PropertyValue::I64(number) => ("Number", number.to_string().len()),
                    PropertyValue::Bytes(bytes) => ("Binary", bytes.len()),
                    other => panic!("the generator writes no {other:?}"),
                };
                bytes += header.name.len() + data_type.len() + value;
            }
            if let Some(group) = self.group() {
                bytes += group.len();
            }
            bytes
        }

        /// The body as the piece it repeats and how many times it repeats it, so the property
        /// measures a near-limit body without building it twice.
        fn body_pieces(&self, envelope_bytes: usize) -> (&'static str, usize) {
            let BodyLength {
                pieces,
                piece,
                near_limit,
                offset,
            } = self.body;
            // The top eighth of the selector's values draws a near-limit body, so an input the
            // generator has run out of, which reads as zero, draws small ones.
            if near_limit < NEAR_LIMIT_FROM {
                let piece = BODY_PIECES[usize::from(piece) % BODY_PIECES.len()];
                return (piece, usize::from(pieces % 2048));
            }
            let target = i64::try_from(max_request_bytes() - envelope_bytes)
                .assured("the request limit fits i64");
            let length = (target + i64::from(offset % 64)).max(0);
            (
                "x",
                usize::try_from(length).assured("the length is not negative"),
            )
        }

        fn record(&self, index: usize, body: String) -> EmitterRecord {
            let mut record = record(index, body.into_bytes());
            record.typed_headers = self.headers();
            if let Some(group) = self.group() {
                record = record.with_message_group(group);
            }
            record
        }
    }

    /// A record's measured size is its body, every attribute's name, data type and value, and its
    /// message group, and a record above 1 MiB is refused with that size. Batch requests take the
    /// accepted records in order, never more than ten, never more than 1 MiB together and never two
    /// of one message group, and a request ends only where the next record would break one of
    /// those limits.
    #[test]
    fn bolero_batch_requests_hold_their_records_within_every_sqs_limit() {
        /// What one batch request held, which decides whether the request after it began early.
        struct HeldRequest {
            records: usize,
            bytes: usize,
            groups: HashSet<String>,
        }

        // Up to 24 records fill at least two batch requests while every case fits its input bytes.
        let records = bolero::generator::produce_with::<Vec<GeneratedRecord>>().len(0_usize..=24);
        bolero::check!()
            .with_iterations(256)
            .with_max_len(1024)
            .with_generator(records)
            .for_each(|generated| {
                let mut accepted = Vec::new();
                for (index, generated) in generated.iter().enumerate() {
                    let envelope_bytes = generated.envelope_bytes();
                    let (piece, pieces) = generated.body_pieces(envelope_bytes);
                    let size = piece.len() * pieces + envelope_bytes;
                    let body = piece.repeat(pieces);
                    match PreparedSqsRecord::new(generated.record(index, body)) {
                        Ok(prepared) => {
                            assert!(
                                size <= max_request_bytes(),
                                "record {index} of {size} bytes"
                            );
                            assert_eq!(prepared.encoded_bytes, size, "record {index}");
                            accepted.push(prepared);
                        }
                        Err(report) => {
                            assert_eq!(
                                report.current_context(),
                                &SqsRecordError::RequestSize {
                                    bytes: size,
                                    maximum: max_request_bytes(),
                                },
                                "record {index}"
                            );
                        }
                    }
                }
                let order = accepted
                    .iter()
                    .map(|record| record.record)
                    .collect::<Vec<_>>();
                let chunks = SqsQueueEmitter::batch_chunks(accepted);
                let mut chunked = Vec::new();
                let mut previous: Option<HeldRequest> = None;
                for chunk in &chunks {
                    assert!(!chunk.is_empty() && chunk.len() <= SQS_MAX_BATCH_ENTRIES);
                    let mut held = HeldRequest {
                        records: chunk.len(),
                        bytes: 0,
                        groups: HashSet::new(),
                    };
                    for record in chunk {
                        held.bytes += record.encoded_bytes;
                        if let Some(group) = &record.group_id {
                            assert!(held.groups.insert(group.clone()), "two records of {group}");
                        }
                        chunked.push(record.record);
                    }
                    assert!(held.bytes <= max_request_bytes());
                    if let Some(previous) = &previous {
                        let next = &chunk[0];
                        let full = previous.records == SQS_MAX_BATCH_ENTRIES;
                        let too_large = previous.bytes + next.encoded_bytes > max_request_bytes();
                        let repeats = match &next.group_id {
                            Some(group) => previous.groups.contains(group),
                            None => false,
                        };
                        assert!(full || too_large || repeats, "a request ended early");
                    }
                    previous = Some(held);
                }
                assert_eq!(chunked, order);
            });
    }

    fn delivered_entry(id: &str) -> aws_sdk_sqs::types::SendMessageBatchResultEntry {
        aws_sdk_sqs::types::SendMessageBatchResultEntry::builder()
            .id(id)
            .message_id(format!("message-{id}"))
            .md5_of_message_body("unchecked")
            .build()
            .expect("the test entry names every required field")
    }

    fn failed_entry(
        id: &str,
        sender_fault: bool,
        code: &str,
        message: Option<&str>,
    ) -> aws_sdk_sqs::types::BatchResultErrorEntry {
        let mut entry = aws_sdk_sqs::types::BatchResultErrorEntry::builder()
            .id(id)
            .sender_fault(sender_fault)
            .code(code);
        if let Some(message) = message {
            entry = entry.message(message);
        }
        entry
            .build()
            .expect("the test entry names every required field")
    }

    /// An entry is rejected exactly where the emitter declares the service's answer a refusal of
    /// the message, by its code and, for a code that covers several refusals, by its text; every
    /// other entry fails the request. A misconfiguration among them decides the answer the
    /// failure names.
    #[test]
    fn a_batch_entry_is_rejected_only_where_the_emitter_declares_its_answer_a_refused_message() {
        let records = (0..7)
            .map(|index| prepared_as(index, 16))
            .collect::<Vec<_>>();
        let response =
            aws_sdk_sqs::operation::send_message_batch::SendMessageBatchOutput::builder()
                .set_successful(Some(Vec::new()))
                .failed(failed_entry(
                    "m0",
                    true,
                    "InvalidMessageContents",
                    Some("message contains an invalid character"),
                ))
                .failed(failed_entry(
                    "m1",
                    true,
                    "InvalidParameterValue",
                    Some("MessageGroupId contains an invalid character"),
                ))
                .failed(failed_entry("m2", true, "MessageTooLong", None))
                .failed(failed_entry(
                    "m3",
                    true,
                    "InvalidParameterValue",
                    Some("ContentBasedDeduplication is not enabled"),
                ))
                .failed(failed_entry("m4", false, "InvalidMessageContents", None))
                .failed(failed_entry("m5", true, "UnknownSenderFault", None))
                .failed(failed_entry("m6", true, "AccessDenied", None))
                .build()
                .expect("the test response names every required field");
        let mut outcome = PerRecordOutcome::empty();

        let unresolved = SqsQueueEmitter::apply_batch_response(&records, &response, &mut outcome)
            .expect("the entries the emitter does not reject fail the request");
        let outcome = outcome.into_parts();

        assert!(outcome.delivered.is_empty());
        let mut rejected = BTreeMap::new();
        for rejection in &outcome.rejected {
            rejected.insert(
                rejection.id,
                (rejection.error.class, rejection.error.external_code.clone()),
            );
        }
        assert_eq!(
            rejected,
            BTreeMap::from([
                (
                    EmitterRecordId::new(0),
                    (
                        RejectedErrorClass::Refused,
                        ExternalErrorCode::new("InvalidMessageContents")
                    )
                ),
                (
                    EmitterRecordId::new(1),
                    (
                        RejectedErrorClass::Refused,
                        ExternalErrorCode::new("InvalidParameterValue")
                    )
                ),
                (
                    EmitterRecordId::new(2),
                    (
                        RejectedErrorClass::DestinationLimit,
                        ExternalErrorCode::new("MessageTooLong")
                    )
                ),
            ])
        );
        assert_eq!(unresolved.reasons.len(), 4, "{:?}", unresolved.reasons);
        assert_eq!(
            unresolved.primary_answer().map(SqsAnswer::external_code),
            ExternalErrorCode::new("AccessDenied"),
            "a misconfiguration takes the place of the transient answers before it"
        );
    }

    /// An entry the response answers twice keeps its first answer, so no record is delivered
    /// twice, and neither a repeated answer nor one for an entry the request did not hold names
    /// the answer the request fails with, nor does an entry failed without a code. The request
    /// fails for a retry, with every unresolved entry's reason as its message.
    #[nervix_primitives::test]
    async fn a_batch_response_that_misnames_its_entries_fails_the_request_without_an_answer() {
        let private_id = "unexpected-entry-payload";
        let records = (0..3)
            .map(|index| prepared_as(index, 16))
            .collect::<Vec<_>>();
        let response =
            aws_sdk_sqs::operation::send_message_batch::SendMessageBatchOutput::builder()
                .successful(delivered_entry("m0"))
                .successful(delivered_entry("m0"))
                .successful(delivered_entry("m7"))
                .successful(delivered_entry(private_id))
                .failed(failed_entry("m1", true, "", None))
                .failed(failed_entry("m1", true, "AccessDenied", None))
                .failed(failed_entry("m8", true, "AccessDenied", None))
                .build()
                .expect("the test response names every required field");
        let mut outcome = PerRecordOutcome::empty();

        let unresolved = SqsQueueEmitter::apply_batch_response(&records, &response, &mut outcome)
            .expect("a misnamed entry fails the request");
        let outcome = outcome.into_parts();

        assert_eq!(outcome.delivered, vec![EmitterRecordId::new(0)]);
        assert!(outcome.rejected.is_empty());
        assert_eq!(
            unresolved.reasons,
            vec![
                BatchEntryFailure::Duplicate { index: 0 },
                BatchEntryFailure::Unknown {
                    result: BatchEntryResult::Successful,
                    index: Some(7),
                },
                BatchEntryFailure::Unknown {
                    result: BatchEntryResult::Successful,
                    index: None,
                },
                BatchEntryFailure::FailedWithoutCode { index: 1 },
                BatchEntryFailure::Duplicate { index: 1 },
                BatchEntryFailure::Unknown {
                    result: BatchEntryResult::Failed,
                    index: Some(8),
                },
                BatchEntryFailure::Omitted { index: 2 },
            ]
        );
        assert!(unresolved.primary_answer().is_none());
        let fixture = connection_tests::Fixture::start().await;
        let host = nervix_connector_fake::FakeEmitterHost::default()
            .with_dns(fixture.dns())
            .host();
        let mut emitter = SqsQueueEmitter::prepare(
            SqsQueueEmitterConfig {
                config: connection_tests::client_config("http://127.0.0.1:9324"),
                queue: orders_queue(),
                send: SqsSend::Batch,
            },
            host,
        )
        .await
        .expect("opening the emitter builds its SDK client");
        let failure = emitter.batch_response_failure(unresolved);
        assert_eq!(
            failure.current_context(),
            &EmitterWriteError::Publish {
                connector: SQS.keyword()
            }
        );
        assert!(failure.downcast_ref::<SqsAnswer>().is_none());
        assert!(failure.downcast_ref::<ExternalErrorCode>().is_none());
        let message = format!("{failure:#}");
        assert!(message.contains("unknown successful batch entry id 'm7'"));
        assert!(!message.contains(private_id));
        assert!(!format!("{failure:?}").contains(private_id));
    }

    #[test]
    fn fifo_group_ids_accept_branch_json_and_reject_invalid_values() {
        assert!(SqsQueueEmitter::validate_group_id(r#"{"tenant":"acme"}"#).is_ok());
        assert!(SqsQueueEmitter::validate_group_id("").is_err());
        assert!(SqsQueueEmitter::validate_group_id(&"x".repeat(129)).is_err());
        assert!(SqsQueueEmitter::validate_group_id("contains space").is_err());
    }

    #[nervix_primitives::test]
    async fn client_timeout_bounds_each_request_while_sdk_retries_stay_disabled() {
        let fixture = Fixture::start().await;
        let client = SqsQueueEmitter::client_from_config(&client_config("275"), fixture.dns())
            .await
            .expect("SQS client config should be valid");
        let timeout = client
            .sdk()
            .config()
            .timeout_config()
            .expect("SQS client should have a request timeout");

        assert_eq!(
            timeout.operation_timeout(),
            Some(Duration::from_millis(275))
        );
        assert_eq!(
            timeout.operation_attempt_timeout(),
            Some(Duration::from_millis(275))
        );
        assert_eq!(
            client
                .sdk()
                .config()
                .retry_config()
                .expect("SQS retry config should be explicit")
                .max_attempts(),
            1
        );
    }

    #[nervix_primitives::test]
    async fn client_rejects_an_invalid_request_timeout() {
        let fixture = Fixture::start().await;
        for value in ["later", "0"] {
            let error = SqsQueueEmitter::client_from_config(&client_config(value), fixture.dns())
                .await
                .expect_err("invalid SQS timeout should fail client initialization");

            assert!(
                error.frames().any(|frame| matches!(
                    frame.downcast_ref::<nervix_connector::ClientConfigError>(),
                    Some(nervix_connector::ClientConfigError::InvalidDeadline {
                        key: "timeout_ms"
                    })
                )),
                "{value}: unexpected error: {error:?}"
            );
        }
    }

    fn orders_queue() -> nervix_models::SqsQueueName {
        nervix_models::SqsQueueName::parse(crate::queue::connection_tests::QUEUE)
            .expect("a fixed queue name is valid")
    }

    #[nervix_primitives::test]
    async fn an_emitter_on_a_node_without_its_resolver_fails_to_open_and_names_the_resolver() {
        let opened = <SqsQueueEmitter as nervix_connector::EmitterConnector>::open(
            SqsQueueEmitterConfig {
                // The entries name no endpoint, which alone is a configuration failure the host
                // gives up on: the node's missing resolver is reported before it.
                config: Vec::new(),
                queue: orders_queue(),
                send: SqsSend::Single,
            },
            nervix_connector_fake::FakeEmitterHost::default().host(),
        )
        .await;
        let error = match opened {
            Ok(_) => panic!("an emitter that dials its endpoint by name needs its node's resolver"),
            Err(error) => error,
        };

        // The failure is the node's, not the configuration's, so the host opens the emitter again.
        assert_eq!(
            *error.current_context(),
            EmitterOpenError::Initialize {
                connector: SQS.keyword()
            }
        );
        assert_eq!(
            error
                .frames()
                .find_map(|frame| frame.downcast_ref::<nervix_connector::HostServiceError>()),
            Some(&nervix_connector::HostServiceError::DnsNotInstalled)
        );
    }

    #[nervix_primitives::test]
    async fn an_emitter_builds_its_client_over_the_resolver_of_the_handle_it_is_opened_with() {
        let fixture = Fixture::start().await;
        let mut opened = <SqsQueueEmitter as nervix_connector::EmitterConnector>::open(
            SqsQueueEmitterConfig {
                config: client_config("275"),
                queue: orders_queue(),
                send: SqsSend::Single,
            },
            nervix_connector_fake::FakeEmitterHost::default()
                .with_dns(fixture.dns())
                .host(),
        )
        .await
        .expect("the node provides the resolver the client dials through");

        // Opening built the client alone: the emitter looks its queue up when it resumes.
        assert!(opened.needs_resume());
        let timeout = opened
            .client
            .sdk()
            .config()
            .timeout_config()
            .expect("SQS client should have a request timeout");
        assert_eq!(
            timeout.operation_timeout(),
            Some(Duration::from_millis(275))
        );
    }
}
