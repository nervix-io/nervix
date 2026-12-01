//! SQS ingestor transport.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The queue-URL lookup each instance makes when it resumes, long polling, gathering a
//!   batch of up to the ten messages one receive returns, the deadline a receive keeps beyond its
//!   long poll and how a receive in flight completes when the host cancels a read, message
//!   attributes as ingest headers, checked system metadata and its borrowed projection, deleting
//!   messages in batches once they are acknowledged, and making rejected messages visible again at
//!   once.
//! - **Depends on.** The connector contract, the SQS client both directions build, typed client
//!   configuration entries, `error-stack`, Tokio, the node resolver, and the AWS SQS SDK.
//! - **Must not know.** Runtime collectors, relays, branches, schedules, registry state, or Plexus.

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
        dns,
        reason = "the SQS queue ingestor builds its client over its node's resolver when its host \
                  composes its plan"
    )
)]

use std::{borrow::Cow, fmt::Debug, future::Future, num::NonZeroUsize, pin::pin, time::Duration};

use async_trait::async_trait;
use aws_sdk_sqs::{
    error::SdkError,
    operation::get_queue_url::GetQueueUrlError,
    types::{
        BatchResultErrorEntry, ChangeMessageVisibilityBatchRequestEntry,
        DeleteMessageBatchRequestEntry, Message as SqsMessage, MessageAttributeValue,
        MessageSystemAttributeName,
    },
};
use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector::{
    BrokerIngestorConnector, IngestMessageHeaders, IngestMessageMetadata, IngestMetadataRow,
    IngestMetadataValues, IngestRowHeaders, IngestorBatch, IngestorBatchRequest, IngestorConnector,
    IngestorError, IngestorHost, IngestorMessage, IngestorReadCancellation, IngestorResult,
    IngestorResume,
};
use nervix_models::{ClientConfigEntry, ConnectorKind, SqsQueueName, SqsReceiveMax, Timestamp};
use nervix_primitives::time::{Instant, timeout};
use thiserror::Error;

use super::SQS_MAX_BATCH_ENTRIES;
use crate::queue::connection::{SqsClientConfig, SqsRequest, SqsServiceClient};

const SQS: &str = "sqs";
/// How long one receive request waits for a message before the service answers empty, in the whole
/// seconds the request carries.
#[cfg_attr(
    nervix_lint,
    expect(
        nervix::hidden_tunable,
        reason = "how long a receive should long-poll depends on the queue's traffic and the \
                  drain latency its workload needs; it stays fixed until its repair task declares \
                  it on the SQS QUEUE ingestor's Plexus surface https://app.clickup.com/t/86bd5vvdg"
    )
)]
const LONG_POLL_SECONDS: i32 = 1;
/// The long poll as a duration.
#[cfg_attr(
    nervix_lint,
    expect(
        nervix::hidden_tunable,
        reason = "the long poll's duration follows its retained seconds until their repair task \
                  declares them https://app.clickup.com/t/86bd5vvdg"
    )
)]
const LONG_POLL: Duration =
    match Duration::from_secs(1).checked_mul(LONG_POLL_SECONDS.unsigned_abs()) {
        Some(long_poll) => long_poll,
        None => panic!("a long poll of a few seconds fits a duration"),
    };
const _: () = assert!(LONG_POLL_SECONDS > 0, "every receive long-polls");
/// How long the service may take beyond the long poll to answer a receive: the request's and the
/// answer's round trip on a loaded service.
#[cfg_attr(
    nervix_lint,
    expect(
        nervix::hidden_tunable,
        reason = "how long the service takes to answer a receive depends on its latency and load; \
                  the allowance stays fixed until its repair task declares it in the SQS QUEUE \
                  ingestor's bounds https://app.clickup.com/t/86bd5vvdg"
    )
)]
const RECEIVE_ANSWER_ALLOWANCE: Duration = Duration::from_secs(9);
/// How long a read the host cancelled still waits for its receive in flight: the rest of the
/// receive's long poll and its answer. A service that has not answered by then is not answering.
#[cfg_attr(
    nervix_lint,
    expect(
        nervix::hidden_tunable,
        reason = "the cancelled receive's budget follows the retained long poll and answer \
                  allowance until their repair task declares them \
                  https://app.clickup.com/t/86bd5vvdg"
    )
)]
const CANCELLED_RECEIVE_BUDGET: Duration = match LONG_POLL.checked_add(RECEIVE_ANSWER_ALLOWANCE) {
    Some(budget) => budget,
    None => panic!("a long poll and its answer allowance of a few seconds fit a duration"),
};
/// The JSON protocol's error type for a queue the service does not have.
const QUEUE_DOES_NOT_EXIST: &str = "QueueDoesNotExist";

/// Why an SQS ingestor could not build its client, look its queue up, receive from it, or settle
/// the messages it received.
#[derive(Debug, PartialEq, Eq, Error)]
pub enum SqsQueueIngestorError {
    #[error("invalid SQS client configuration")]
    ClientConfig,
    /// The ingestor's host handle handed over no node resolver for the client's connections to
    /// resolve the endpoint host through; the refusal beneath it says why.
    #[error("no node resolver for the SQS client to resolve its endpoint host through")]
    NodeResolverUnavailable,
    #[error("failed to resolve SQS queue '{queue}'")]
    ResolveQueue { queue: String },
    #[error("SQS queue '{queue}' does not exist")]
    MissingQueue { queue: String },
    #[error("SQS queue '{queue}' has no URL")]
    MissingQueueUrl { queue: String },
    #[error("failed to receive SQS messages")]
    Receive,
    /// The service answered a receive with a message it gave no receipt handle, so the message can
    /// be neither deleted nor made visible again. It reappears once its visibility timeout ends.
    #[error("SQS returned a message without the receipt handle that settles it")]
    MissingReceiptHandle { message_id: Option<String> },
    #[error("invalid {} system attribute '{attribute}'", ConnectorKind::Sqs)]
    SystemAttribute {
        attribute: MessageSystemAttributeName,
    },
    #[error(
        "the SQS receive in flight did not answer within {budget:?} of its read's cancellation"
    )]
    CancelledReceiveUnanswered { budget: Duration },
    #[error("failed to delete acknowledged SQS messages")]
    Delete,
    #[error(
        "SQS did not delete {refused} of {requested} acknowledged messages; the first failed with \
         {code}"
    )]
    DeleteRefused {
        refused: NonZeroUsize,
        requested: usize,
        code: String,
    },
    #[error("failed to make rejected SQS messages visible again")]
    ChangeVisibility,
    #[error(
        "SQS failed to make {failed} of {requested} rejected messages visible again; the first \
         failed with {code}"
    )]
    VisibilityFailed {
        failed: NonZeroUsize,
        requested: usize,
        code: String,
    },
}

type SqsQueueIngestorResult<T> = Result<T, Report<SqsQueueIngestorError>>;

/// One SQS ingestor's client and the queue every instance polls.
///
/// The client is built once, from configuration, TLS material and the node resolver its host's
/// handle hands over, the same way an SQS emitter builds its own, and each instance polls through
/// a clone. Building the plan sends no request: each instance looks the queue up when it resumes.
#[derive(Clone)]
pub struct SqsQueueIngestorPlan {
    client: SqsServiceClient,
    queue: SqsQueueName,
}

impl SqsQueueIngestorPlan {
    /// The client `config` declares, whose every connection resolves the endpoint host through
    /// the node resolver `host` hands over, polling `queue`.
    pub async fn new(
        config: &[ClientConfigEntry],
        queue: SqsQueueName,
        host: &IngestorHost,
    ) -> SqsQueueIngestorResult<Self> {
        // A node without its resolver cannot build the client at all, so that is reported before
        // anything its configuration says.
        let dns = host
            .dns()
            .change_context(SqsQueueIngestorError::NodeResolverUnavailable)?;
        let client = SqsClientConfig::parse(config)
            .change_context(SqsQueueIngestorError::ClientConfig)?
            .client(dns)
            .await;
        Ok(Self { client, queue })
    }
}

/// The receipt handle that deletes one received message once it is acknowledged, or makes it
/// visible again once it is rejected.
#[derive(Debug, Clone)]
pub struct SqsQueueIngestorPosition {
    receipt_handle: String,
}

/// One received SQS message, whose message attributes are its ingest headers.
///
/// Reading them visits the attributes in place, so a message without attributes costs nothing and
/// a value only allocates when its type is not already a string.
pub struct SqsMessageAttributes {
    message: SqsMessage,
}

impl SqsMessageAttributes {
    fn attribute_value(value: &MessageAttributeValue) -> Cow<'_, str> {
        if let Some(value) = value.string_value() {
            return Cow::Borrowed(value);
        }
        if let Some(value) = value.binary_value() {
            return String::from_utf8_lossy(value.as_ref());
        }
        if !value.string_list_values().is_empty() {
            return Cow::Owned(value.string_list_values().join(","));
        }
        if !value.binary_list_values().is_empty() {
            return Cow::Owned(
                value
                    .binary_list_values()
                    .iter()
                    .map(|value| String::from_utf8_lossy(value.as_ref()).to_string())
                    .collect::<Vec<_>>()
                    .join(","),
            );
        }
        Cow::Borrowed("")
    }
}

impl IngestMessageHeaders for SqsMessageAttributes {
    fn visit(&self, visit: &mut dyn FnMut(&str, &str)) {
        let Some(attributes) = self.message.message_attributes() else {
            return;
        };
        for (name, value) in attributes {
            visit(name, Self::attribute_value(value).as_ref());
        }
    }
}

pub struct SqsQueueIngestorMessage {
    attributes: SqsMessageAttributes,
    position: SqsQueueIngestorPosition,
    sent_at: Option<Timestamp>,
    receive_count: Option<u32>,
    first_received_at: Option<Timestamp>,
}

impl SqsQueueIngestorMessage {
    /// A message a receive brought, which the ingestor can settle only through its receipt handle.
    fn new(message: SqsMessage) -> SqsQueueIngestorResult<Self> {
        let Some(receipt_handle) = message.receipt_handle().map(ToOwned::to_owned) else {
            return Err(Report::new(SqsQueueIngestorError::MissingReceiptHandle {
                message_id: message.message_id().map(ToOwned::to_owned),
            }));
        };
        let sent_at =
            Self::timestamp_attribute(&message, MessageSystemAttributeName::SentTimestamp)?;
        let receive_count = Self::receive_count(&message)?;
        let first_received_at = Self::timestamp_attribute(
            &message,
            MessageSystemAttributeName::ApproximateFirstReceiveTimestamp,
        )?;
        Ok(Self {
            attributes: SqsMessageAttributes { message },
            position: SqsQueueIngestorPosition { receipt_handle },
            sent_at,
            receive_count,
            first_received_at,
        })
    }

    fn attribute<'message>(
        message: &'message SqsMessage,
        attribute: &MessageSystemAttributeName,
    ) -> Option<&'message str> {
        let attributes = message.attributes()?;
        attributes.get(attribute).map(String::as_str)
    }

    fn receive_count(message: &SqsMessage) -> SqsQueueIngestorResult<Option<u32>> {
        let attribute = MessageSystemAttributeName::ApproximateReceiveCount;
        let Some(value) = Self::attribute(message, &attribute) else {
            return Ok(None);
        };
        let count = value
            .parse::<u32>()
            .change_context(SqsQueueIngestorError::SystemAttribute { attribute })?;
        Ok(Some(count))
    }

    fn timestamp_attribute(
        message: &SqsMessage,
        attribute: MessageSystemAttributeName,
    ) -> SqsQueueIngestorResult<Option<Timestamp>> {
        let Some(value) = Self::attribute(message, &attribute) else {
            return Ok(None);
        };
        let milliseconds =
            value
                .parse::<i64>()
                .change_context(SqsQueueIngestorError::SystemAttribute {
                    attribute: attribute.clone(),
                })?;
        // SQS counts Unix milliseconds; the internal timestamp validates the complete signed
        // nanosecond range before the value can reach a metadata visitor.
        let distance = Duration::from_millis(milliseconds.unsigned_abs());
        let epoch = Timestamp::from_unix_nanos(0);
        let timestamp = if milliseconds.is_negative() {
            epoch.checked_sub(distance)
        } else {
            epoch.checked_add(distance)
        };
        let timestamp =
            timestamp.change_context(SqsQueueIngestorError::SystemAttribute { attribute })?;
        Ok(Some(timestamp))
    }
}

impl IngestMessageMetadata for SqsQueueIngestorMessage {
    fn payload_bytes(&self) -> usize {
        nervix_connector::IngestorMessage::payload(self).len()
    }

    fn visit_metadata(&self, values: &mut dyn IngestMetadataValues) {
        let message = &self.attributes.message;
        match message.message_id() {
            Some(value) => values.string(value),
            None => values.absent(),
        }
        match self.sent_at {
            Some(value) => values.datetime(value),
            None => values.absent(),
        }
        match self.receive_count {
            Some(value) => values.u32(value),
            None => values.absent(),
        }
        match self.first_received_at {
            Some(value) => values.datetime(value),
            None => values.absent(),
        }
        for attribute in [
            MessageSystemAttributeName::MessageGroupId,
            MessageSystemAttributeName::MessageDeduplicationId,
            MessageSystemAttributeName::SequenceNumber,
            MessageSystemAttributeName::SenderId,
        ] {
            match Self::attribute(message, &attribute) {
                Some(value) => values.string(value),
                None => values.absent(),
            }
        }
    }
}

impl IngestorMessage for SqsQueueIngestorMessage {
    type Position = SqsQueueIngestorPosition;

    fn payload(&self) -> &[u8] {
        self.attributes
            .message
            .body()
            .unwrap_or_default()
            .as_bytes()
    }

    fn position(&self) -> &Self::Position {
        &self.position
    }

    fn headers(&self) -> &dyn IngestMessageHeaders {
        &self.attributes
    }

    fn metadata(&self) -> IngestMetadataRow<'_> {
        IngestMetadataRow {
            fields: self,
            headers: IngestRowHeaders::Borrowed(&self.attributes),
            position: None,
        }
    }
}

/// One SQS ingestor instance polling the shared client's queue.
pub struct SqsQueueIngestor {
    client: SqsServiceClient,
    queue: SqsQueueName,
    /// The URL every receive, deletion and visibility change addresses: absent until `resume`
    /// looks the queue up, and kept from then on, because a named queue keeps its URL.
    queue_url: Option<String>,
    /// A failure the last read met after it had already taken messages off the queue. Those
    /// messages reached the host with that read, and the next read reports the failure.
    failure: Option<Report<SqsQueueIngestorError>>,
}

/// How long one receive waits for a message to arrive.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReceiveWait {
    /// The long poll, which the service ends as soon as a message arrives.
    LongPoll,
    /// None: the service answers at once with the messages it holds.
    Immediate,
}

impl ReceiveWait {
    /// The whole seconds the receive's request carries.
    const fn seconds(self) -> i32 {
        match self {
            Self::LongPoll => LONG_POLL_SECONDS,
            Self::Immediate => 0,
        }
    }

    /// How long the service holds the receive before it answers empty, which the client's
    /// `timeout_ms` counts from.
    const fn duration(self) -> Duration {
        match self {
            Self::LongPoll => LONG_POLL,
            Self::Immediate => Duration::ZERO,
        }
    }

    /// The wait of a receive that tops a batch up within a window with `remaining` left: the long
    /// poll while a whole one fits, and no wait after that, so the batch never outlasts its window
    /// by more than one answer's round trip.
    fn within(remaining: Duration) -> Self {
        if remaining >= LONG_POLL {
            return Self::LongPoll;
        }
        Self::Immediate
    }
}

/// One receive: how many messages it asks for, never more than one receive returns, and how long
/// it waits for the first of them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ReceiveRequest {
    count: i32,
    wait: ReceiveWait,
}

impl ReceiveRequest {
    /// A receive for `count` messages, or for as many of them as one receive returns.
    fn new(count: NonZeroUsize, wait: ReceiveWait) -> Self {
        let bounded = count.min(NonZeroUsize::from(SqsReceiveMax::LARGEST));
        let count = i32::try_from(bounded.get())
            .assured("a count of at most the ten messages one receive returns fits its request");
        Self { count, wait }
    }
}

/// The messages one read has taken off the queue so far, and a failure it met after taking some.
struct BatchUnderway {
    /// How many messages the batch takes: the host's request, within what one receive returns.
    wanted: NonZeroUsize,
    messages: Vec<SqsQueueIngestorMessage>,
    deferred: Option<Report<SqsQueueIngestorError>>,
}

impl BatchUnderway {
    fn new(wanted: NonZeroUsize) -> Self {
        Self {
            wanted,
            messages: Vec::with_capacity(wanted.get()),
            deferred: None,
        }
    }

    /// Takes in what one receive brought. A message without a receipt handle stays off the batch,
    /// because the ingestor could neither delete it nor make it visible again, and the first such
    /// message becomes the failure the next read reports.
    fn take(&mut self, received: Vec<SqsMessage>) {
        for message in received {
            match SqsQueueIngestorMessage::new(message) {
                Ok(message) => self.messages.push(message),
                Err(failure) => {
                    if self.deferred.is_none() {
                        self.deferred = Some(failure);
                    }
                }
            }
        }
    }

    /// How many more messages the batch takes, where it is not full yet. A service that answered a
    /// receive with more messages than it asked for leaves none missing, and the batch keeps them
    /// all rather than lose any.
    fn missing(&self) -> Option<NonZeroUsize> {
        let missing = self.wanted.get().checked_sub(self.messages.len())?;
        NonZeroUsize::new(missing)
    }

    /// What the read hands the host: every message it took, as an interrupted batch where the
    /// host cancelled the read.
    fn into_gathered(self, cancelled: bool) -> GatheredBatch {
        let batch = if cancelled {
            IngestorBatch::Interrupted {
                gathered: self.messages,
            }
        } else {
            IngestorBatch::Messages(self.messages)
        };
        GatheredBatch {
            batch,
            deferred: self.deferred,
        }
    }
}

/// What one read hands the host, and a failure it met after it had taken messages, which the next
/// read reports so that those messages reach the host first.
struct GatheredBatch {
    batch: IngestorBatch<SqsQueueIngestorMessage>,
    deferred: Option<Report<SqsQueueIngestorError>>,
}

/// The entries of one batch request that the service did not carry out: how many, and the code
/// the first of them failed with, as the service names it.
struct FailedEntries {
    count: NonZeroUsize,
    first_code: String,
}

impl FailedEntries {
    /// The entries of `failed`, or `None` where there are none.
    fn of(failed: &[&BatchResultErrorEntry]) -> Option<Self> {
        let (first, rest) = failed.split_first()?;
        let count = NonZeroUsize::MIN
            .checked_add(rest.len())
            .assured("a batch request holds at most ten entries");
        Some(Self {
            count,
            first_code: first.code().to_string(),
        })
    }
}

impl SqsQueueIngestor {
    /// Deletes the message `position` names with one `DeleteMessage` request.
    async fn delete(
        &self,
        queue_url: &str,
        position: &SqsQueueIngestorPosition,
    ) -> SqsQueueIngestorResult<()> {
        let deleted = self
            .client
            .sdk()
            .delete_message()
            .queue_url(queue_url)
            .receipt_handle(&position.receipt_handle)
            .send()
            .await;
        if let Err(error) = deleted {
            return Err(self
                .client
                .failed(SqsRequest::Delete, &error)
                .report(SqsQueueIngestorError::Delete));
        }
        Ok(())
    }

    /// Deletes the messages of `batch`, at most ten, with one `DeleteMessageBatch` request. An
    /// entry the service did not delete fails the deletion with the service's code.
    async fn delete_batch(
        &self,
        queue_url: &str,
        batch: &[SqsQueueIngestorPosition],
    ) -> SqsQueueIngestorResult<()> {
        let mut entries = Vec::with_capacity(batch.len());
        for (index, position) in batch.iter().enumerate() {
            let entry = DeleteMessageBatchRequestEntry::builder()
                .id(index.to_string())
                .receipt_handle(&position.receipt_handle)
                .build()
                .assured("an entry sets its id and receipt handle, every field it requires");
            entries.push(entry);
        }
        let answered = self
            .client
            .sdk()
            .delete_message_batch()
            .queue_url(queue_url)
            .set_entries(Some(entries))
            .send()
            .await;
        let answer = match answered {
            Ok(answer) => answer,
            Err(error) => {
                return Err(self
                    .client
                    .failed(SqsRequest::DeleteBatch, &error)
                    .report(SqsQueueIngestorError::Delete));
            }
        };
        let undeleted: Vec<&BatchResultErrorEntry> = answer.failed().iter().collect();
        if let Some(failed) = FailedEntries::of(&undeleted) {
            return Err(Report::new(SqsQueueIngestorError::DeleteRefused {
                refused: failed.count,
                requested: batch.len(),
                code: failed.first_code,
            }));
        }
        Ok(())
    }

    /// The URL of `queue`, which must already exist.
    async fn queue_url(client: &SqsServiceClient, queue: &str) -> SqsQueueIngestorResult<String> {
        let response = match client.sdk().get_queue_url().queue_name(queue).send().await {
            Ok(response) => response,
            Err(error) => return Err(Self::queue_lookup_error(client, queue, &error)),
        };
        Self::require_queue_url(queue, response.queue_url().map(ToOwned::to_owned))
    }

    fn queue_lookup_error<R: Debug + 'static>(
        client: &SqsServiceClient,
        queue: &str,
        error: &SdkError<GetQueueUrlError, R>,
    ) -> Report<SqsQueueIngestorError> {
        let failure = client.failed(SqsRequest::QueueLookup, error);
        let missing = error
            .as_service_error()
            .is_some_and(Self::names_a_missing_queue);
        if missing {
            return Report::new(SqsQueueIngestorError::MissingQueue {
                queue: queue.to_string(),
            })
            .attach_printable(failure.description());
        }
        failure.report(SqsQueueIngestorError::ResolveQueue {
            queue: queue.to_string(),
        })
    }

    /// Whether the service answered a lookup that its queue does not exist. The SDK recognises the
    /// query-compatible code AWS sends beside the answer; an SQS-compatible service that sends only
    /// the JSON protocol's error type gives the same answer.
    fn names_a_missing_queue(error: &GetQueueUrlError) -> bool {
        if error.is_queue_does_not_exist() {
            return true;
        }
        error.meta().code() == Some(QUEUE_DOES_NOT_EXIST)
    }

    fn require_queue_url(queue: &str, queue_url: Option<String>) -> SqsQueueIngestorResult<String> {
        match queue_url {
            Some(queue_url) => Ok(queue_url),
            None => Err(Report::new(SqsQueueIngestorError::MissingQueueUrl {
                queue: queue.to_string(),
            })),
        }
    }

    /// Long-polls `queue` until the service returns at least one message, or the host cancels the
    /// read, asking each receive for the host's `request.max_messages`, within the ten one receive
    /// returns. Where the host asks for several and gives them a batch timeout, further receives
    /// then top the batch up until it is full or its window has passed. The cancellation is
    /// observed between receives, so a cancelled read sends no further receive, and a receive
    /// already in flight still completes and hands over what it brought. A failure met after the
    /// read took messages ends the gathering: the read hands those messages over and leaves the
    /// failure for the next read.
    async fn read_batch<Q: QueueReceive>(
        queue: &Q,
        request: IngestorBatchRequest,
        cancellation: &IngestorReadCancellation,
    ) -> IngestorResult<GatheredBatch> {
        let wanted = request
            .max_messages
            .min(NonZeroUsize::from(SqsReceiveMax::LARGEST));
        let first = loop {
            nervix_primitives::task::consume_budget().await;
            if cancellation.is_cancelled() {
                return Ok(BatchUnderway::new(wanted).into_gathered(true));
            }
            let receive = ReceiveRequest::new(wanted, ReceiveWait::LongPoll);
            let received = Self::complete_receive(queue.receive(receive), cancellation)
                .await
                .change_context(IngestorError::Read { connector: SQS })?;
            if !received.is_empty() {
                break received;
            }
        };
        let mut batch = BatchUnderway::new(wanted);
        batch.take(first);
        if batch.messages.is_empty() {
            let failure = batch
                .deferred
                .verified("an answer with messages, none of which joined the batch, left why");
            return Err(failure.change_context(IngestorError::Read { connector: SQS }));
        }
        if let Some(window) = request.batch_timeout {
            Self::top_up(queue, &mut batch, window, cancellation).await;
        }
        Ok(batch.into_gathered(cancellation.is_cancelled()))
    }

    /// Tops `batch` up with further receives until it is full, the window `window` opened when its
    /// first message arrived has passed, a receive that does not wait brings nothing, a receive
    /// fails, or the host cancels the read. A receive is never sent once the window has passed and
    /// never abandoned once it was sent.
    async fn top_up<Q: QueueReceive>(
        queue: &Q,
        batch: &mut BatchUnderway,
        window: Duration,
        cancellation: &IngestorReadCancellation,
    ) {
        // A window longer than the clock can represent never ends before the batch is full.
        let deadline = Instant::now().checked_add(window);
        loop {
            nervix_primitives::task::consume_budget().await;
            if cancellation.is_cancelled() || batch.deferred.is_some() {
                return;
            }
            let Some(missing) = batch.missing() else {
                return;
            };
            let wait = match deadline {
                Some(deadline) => {
                    // A deadline that has passed leaves no time at all.
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        return;
                    }
                    ReceiveWait::within(remaining)
                }
                None => ReceiveWait::LongPoll,
            };
            let receive = ReceiveRequest::new(missing, wait);
            let received = match Self::complete_receive(queue.receive(receive), cancellation).await
            {
                Ok(received) => received,
                Err(failure) => {
                    batch.deferred = Some(failure);
                    return;
                }
            };
            let answered_empty = received.is_empty();
            batch.take(received);
            if answered_empty && wait == ReceiveWait::Immediate {
                return;
            }
        }
    }

    /// Waits for `receive`, which the host's cancellation does not abandon: the service takes the
    /// messages it answers with off the queue, so an abandoned answer would leave them invisible
    /// until their visibility timeout. A receive the host cancels while it waits is awaited for at
    /// most `CANCELLED_RECEIVE_BUDGET` more, the rest of its long poll and the answer's round trip;
    /// a service that has not answered by then has stopped answering, and the receive is abandoned
    /// with a typed failure. A client's `timeout_ms` ends the receive itself at the end of its long
    /// poll and that timeout, which comes first when it is shorter.
    async fn complete_receive<F>(
        receive: F,
        cancellation: &IngestorReadCancellation,
    ) -> SqsQueueIngestorResult<Vec<SqsMessage>>
    where
        F: Future<Output = SqsQueueIngestorResult<Vec<SqsMessage>>>,
    {
        let mut receive = pin!(receive);
        if let Some(received) = cancellation.unless_cancelled(&mut receive).await {
            return received;
        }
        match timeout(CANCELLED_RECEIVE_BUDGET, receive).await {
            Ok(received) => received,
            Err(elapsed) => Err(Report::new(elapsed).change_context(
                SqsQueueIngestorError::CancelledReceiveUnanswered {
                    budget: CANCELLED_RECEIVE_BUDGET,
                },
            )),
        }
    }
}

/// One long-polling receive from a queue: the request an ingestor instance sends through its SDK
/// client, and a fake service in the checks of how a read meets the host's cancellation.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "each steady poll of an ingestor's read sends its receives through its queue"
    )
)]
trait QueueReceive: Sync {
    /// Asks the queue for `receive.count` messages with all of their attributes, waiting as
    /// `receive.wait` says for the first to arrive, and returns the messages the service answered
    /// with, possibly none.
    fn receive(
        &self,
        receive: ReceiveRequest,
    ) -> impl Future<Output = SqsQueueIngestorResult<Vec<SqsMessage>>> + Send;
}

/// The queue an ingestor instance receives from through its SDK client.
struct SdkQueue<'a> {
    client: &'a SqsServiceClient,
    url: &'a str,
}

impl QueueReceive for SdkQueue<'_> {
    /// The client's `timeout_ms` bounds the receive once the wait it asks the service to hold it
    /// for has passed, because a service with no message holds the request for that whole wait
    /// before it answers.
    fn receive(
        &self,
        receive: ReceiveRequest,
    ) -> impl Future<Output = SqsQueueIngestorResult<Vec<SqsMessage>>> + Send {
        let client = self.client;
        let request = client
            .sdk()
            .receive_message()
            .queue_url(self.url)
            .max_number_of_messages(receive.count)
            .message_attribute_names("All")
            .message_system_attribute_names(MessageSystemAttributeName::SentTimestamp)
            .message_system_attribute_names(MessageSystemAttributeName::ApproximateReceiveCount)
            .message_system_attribute_names(
                MessageSystemAttributeName::ApproximateFirstReceiveTimestamp,
            )
            .message_system_attribute_names(MessageSystemAttributeName::MessageGroupId)
            .message_system_attribute_names(MessageSystemAttributeName::MessageDeduplicationId)
            .message_system_attribute_names(MessageSystemAttributeName::SequenceNumber)
            .message_system_attribute_names(MessageSystemAttributeName::SenderId)
            .wait_time_seconds(receive.wait.seconds())
            .customize()
            .config_override(client.receive_override(receive.wait.duration()))
            .send();
        async move {
            match request.await {
                Ok(response) => Ok(response.messages.unwrap_or_default()),
                Err(error) => Err(client
                    .failed(SqsRequest::Receive, &error)
                    .report(SqsQueueIngestorError::Receive)),
            }
        }
    }
}

#[async_trait]
impl IngestorConnector for SqsQueueIngestor {
    const KIND: nervix_models::IngestorEntityKind =
        nervix_models::IngestorEntityKind::Sqs(nervix_models::SqsIngestorEntity::Queue);

    type Plan = SqsQueueIngestorPlan;

    #[expect(
        clippy::manual_async_fn,
        reason = "async_trait boxes the other lifecycle methods"
    )]
    fn open(
        plan: Self::Plan,
        _host: &IngestorHost,
        _instance_index: u64,
    ) -> impl Future<Output = IngestorResult<Self>> + Send {
        async move {
            Ok(Self {
                client: plan.client,
                queue: plan.queue,
                queue_url: None,
                failure: None,
            })
        }
    }

    fn needs_resume(&mut self) -> bool {
        self.queue_url.is_none()
    }

    /// Looks the queue up the first time the instance resumes. A service that cannot be reached
    /// and a queue the service does not have both fail the resume, which the host retries on the
    /// ingestor's policy; neither creates the queue.
    async fn resume(&mut self, _host: &IngestorHost) -> IngestorResult<IngestorResume> {
        if self.queue_url.is_some() {
            return Ok(IngestorResume::Ready);
        }
        let queue_url = Self::queue_url(&self.client, self.queue.as_str())
            .await
            .change_context(IngestorError::Resume { connector: SQS })?;
        self.queue_url = Some(queue_url);
        Ok(IngestorResume::Ready)
    }
}

#[async_trait]
impl BrokerIngestorConnector for SqsQueueIngestor {
    type Message = SqsQueueIngestorMessage;
    type Position = SqsQueueIngestorPosition;

    /// Long-polls until the service returns at least one message, and gathers up to the host's
    /// `request` from there. Every receive asks for the messages the batch still needs with all
    /// of their attributes. A failure the previous read met after it had taken messages fails this
    /// read before it sends a receive.
    async fn next_batch(
        &mut self,
        _host: &IngestorHost,
        request: IngestorBatchRequest,
        cancellation: &IngestorReadCancellation,
    ) -> IngestorResult<IngestorBatch<Self::Message>> {
        if let Some(failure) = self.failure.take() {
            return Err(failure.change_context(IngestorError::Read { connector: SQS }));
        }
        let Some(url) = self.queue_url.as_deref() else {
            return Ok(IngestorBatch::ResumeRequired);
        };
        let queue = SdkQueue {
            client: &self.client,
            url,
        };
        let gathered = Self::read_batch(&queue, request, cancellation).await?;
        self.failure = gathered.deferred;
        Ok(gathered.batch)
    }

    /// Deletes the acknowledged messages, and returns once the service answered every request. Ten
    /// at a time take one `DeleteMessageBatch` request, and a message left alone, as every batch
    /// `ACK SEQUENTIAL` reads is, takes one `DeleteMessage` request. A request that fails, or an
    /// entry the service did not delete, fails the acknowledgement, and the message stays on the
    /// queue for the rejection that follows a failed acknowledgement.
    async fn acknowledge(&mut self, positions: &[Self::Position]) -> IngestorResult<()> {
        for batch in positions.chunks(SQS_MAX_BATCH_ENTRIES) {
            nervix_primitives::task::consume_budget().await;
            let queue_url = self.queue_url.as_deref().assured(
                "a position comes from a receive, which addressed the URL `resume` looked up, and \
                 nothing clears it",
            );
            if let [position] = batch {
                self.delete(queue_url, position)
                    .await
                    .change_context(IngestorError::Acknowledge { connector: SQS })?;
                continue;
            }
            self.delete_batch(queue_url, batch)
                .await
                .change_context(IngestorError::Acknowledge { connector: SQS })?;
        }
        Ok(())
    }

    /// Makes the rejected messages visible again at once, with one `ChangeMessageVisibilityBatch`
    /// request per ten of them, so a receive takes them back on the ingestor's `RETRY POLICY`
    /// instead of after the queue's visibility timeout. An entry the service refuses as the
    /// sender's fault names a receipt handle that no longer holds a message invisible: the message
    /// was deleted, or its visibility timeout ended and it is visible already, so nothing is left
    /// to do for it. A request that fails, or an entry the service fails on its side, fails the
    /// rejection, and such a message is received again once its visibility timeout ends.
    async fn reject(&mut self, positions: &[Self::Position]) -> IngestorResult<()> {
        for batch in positions.chunks(SQS_MAX_BATCH_ENTRIES) {
            nervix_primitives::task::consume_budget().await;
            let queue_url = self.queue_url.as_deref().assured(
                "a position comes from a receive, which addressed the URL `resume` looked up, and \
                 nothing clears it",
            );
            let mut entries = Vec::with_capacity(batch.len());
            for (index, position) in batch.iter().enumerate() {
                let entry = ChangeMessageVisibilityBatchRequestEntry::builder()
                    .id(index.to_string())
                    .receipt_handle(&position.receipt_handle)
                    .visibility_timeout(0)
                    .build()
                    .assured("an entry sets its id and receipt handle, every field it requires");
                entries.push(entry);
            }
            let answered = self
                .client
                .sdk()
                .change_message_visibility_batch()
                .queue_url(queue_url)
                .set_entries(Some(entries))
                .send()
                .await;
            let answer = match answered {
                Ok(answer) => answer,
                Err(error) => {
                    let failure = self
                        .client
                        .failed(SqsRequest::ChangeVisibilityBatch, &error)
                        .report(SqsQueueIngestorError::ChangeVisibility);
                    return Err(failure.change_context(IngestorError::Reject { connector: SQS }));
                }
            };
            let mut service_failures = Vec::new();
            for failed in answer.failed() {
                if !failed.sender_fault() {
                    service_failures.push(failed);
                }
            }
            if let Some(failed) = FailedEntries::of(&service_failures) {
                let failure = Report::new(SqsQueueIngestorError::VisibilityFailed {
                    failed: failed.count,
                    requested: batch.len(),
                    code: failed.first_code,
                });
                return Err(failure.change_context(IngestorError::Reject { connector: SQS }));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use aws_sdk_sqs::{
        error::{ConnectorError, ErrorMetadata},
        types::error::QueueDoesNotExist,
    };

    use super::*;
    use crate::queue::connection_tests::{Fixture, client_config};

    #[nervix_primitives::test]
    async fn queue_lookup_failures_are_distinct_and_keep_their_source_message() {
        let fixture = Fixture::start().await;
        let client = SqsClientConfig::parse(&client_config("http://127.0.0.1:9324"))
            .expect("the client configuration is valid")
            .client(fixture.dns())
            .await;
        let missing = SdkError::<GetQueueUrlError, ()>::service_error(
            GetQueueUrlError::QueueDoesNotExist(QueueDoesNotExist::builder().build()),
            (),
        );
        let missing = SqsQueueIngestor::queue_lookup_error(&client, "missing-queue", &missing);
        assert!(matches!(
            missing.current_context(),
            SqsQueueIngestorError::MissingQueue { queue } if queue == "missing-queue"
        ));
        assert!(format!("{missing:?}").contains("service error"));

        let missing_by_type = SdkError::<GetQueueUrlError, ()>::service_error(
            GetQueueUrlError::generic(
                ErrorMetadata::builder()
                    .code("QueueDoesNotExist")
                    .message("The specified queue does not exist.")
                    .build(),
            ),
            (),
        );
        let missing_by_type =
            SqsQueueIngestor::queue_lookup_error(&client, "missing-queue", &missing_by_type);
        assert!(matches!(
            missing_by_type.current_context(),
            SqsQueueIngestorError::MissingQueue { queue } if queue == "missing-queue"
        ));
        let denied = SdkError::<GetQueueUrlError, ()>::service_error(
            GetQueueUrlError::generic(ErrorMetadata::builder().code("AccessDenied").build()),
            (),
        );
        let denied = SqsQueueIngestor::queue_lookup_error(&client, "orders", &denied);
        assert!(matches!(
            denied.current_context(),
            SqsQueueIngestorError::ResolveQueue { queue } if queue == "orders"
        ));

        let refused = SdkError::<GetQueueUrlError, ()>::dispatch_failure(ConnectorError::io(
            "connection refused".into(),
        ));
        let connection = SqsQueueIngestor::queue_lookup_error(&client, "orders", &refused);
        assert!(matches!(
            connection.current_context(),
            SqsQueueIngestorError::ResolveQueue { queue } if queue == "orders"
        ));
        assert!(format!("{connection:?}").contains("connection refused"));

        let lookup = nervix_dns::DnsLookupError::new(
            "sqs.nervix.test",
            nervix_dns::DnsLookupFailure::Timeout,
        );
        // The Smithy hook hands the SDK the lookup's whole report, as `DnsLookupReport`.
        let carried = nervix_dns::DnsLookupReport::from(Report::new(lookup));
        let unresolved = SdkError::<GetQueueUrlError, ()>::dispatch_failure(ConnectorError::io(
            Box::new(carried),
        ));
        let unresolved = SqsQueueIngestor::queue_lookup_error(&client, "orders", &unresolved);
        assert!(matches!(
            unresolved.current_context(),
            SqsQueueIngestorError::ResolveQueue { queue } if queue == "orders"
        ));
        assert_eq!(
            format!("{unresolved:#}"),
            "failed to resolve SQS queue 'orders': resolving 'sqs.nervix.test' failed: no answer \
             arrived in time"
        );

        assert_eq!(
            SqsQueueIngestor::require_queue_url("orders", Some("queue-url".to_string()))
                .expect("a returned queue URL should be accepted"),
            "queue-url"
        );
        let no_url = SqsQueueIngestor::require_queue_url("orders", None)
            .expect_err("a successful response without a queue URL must fail");
        assert!(matches!(
            no_url.current_context(),
            SqsQueueIngestorError::MissingQueueUrl { queue } if queue == "orders"
        ));
    }

    #[test]
    fn attribute_values_render_strings_binaries_and_lists() {
        let string = MessageAttributeValue::builder()
            .data_type("String")
            .string_value("value")
            .build()
            .expect("a string attribute builds");
        assert_eq!(SqsMessageAttributes::attribute_value(&string), "value");

        let binary = MessageAttributeValue::builder()
            .data_type("Binary")
            .binary_value(aws_sdk_sqs::primitives::Blob::new(b"bytes".to_vec()))
            .build()
            .expect("a binary attribute builds");
        assert_eq!(SqsMessageAttributes::attribute_value(&binary), "bytes");

        let list = MessageAttributeValue::builder()
            .data_type("String")
            .string_list_values("a")
            .string_list_values("b")
            .build()
            .expect("a string list attribute builds");
        assert_eq!(SqsMessageAttributes::attribute_value(&list), "a,b");
    }

    /// Both SQS QUEUE sides declare last wins with exact names: a record's header writes become
    /// one attribute per name, the last value written for it, and a reader of the sent message
    /// finds exactly those attributes, names that differ in letter case staying two names.
    #[test]
    fn written_headers_read_back_as_one_attribute_per_name_holding_the_last_value() {
        let mut written = Vec::new();
        for (name, value) in [
            ("trace", "a"),
            ("Tenant", "x"),
            ("trace", "b"),
            ("tenant", "y"),
        ] {
            written.push(nervix_connector::TypedRecordHeader {
                name: name.to_string(),
                value: nervix_connector::PropertyValue::String(value.to_string()),
            });
        }
        let record = nervix_connector::EmitterRecord::new(
            nervix_connector::EmitterRecordId::new(0),
            None,
            b"{}".to_vec(),
            Vec::new(),
            nervix_models::Timestamp::from_unix_nanos(0),
        )
        .with_typed_headers(written);
        let prepared = crate::queue::PreparedSqsRecord::new(record)
            .expect("four writes of three valid names make a valid message");
        // The message carries the attributes the request sent, one entry per name.
        let mut message = SqsMessage::builder().body("{}");
        for (name, attribute) in prepared.attributes {
            message = message.message_attributes(name, attribute);
        }
        let message = message.build();
        let headers = SqsMessageAttributes { message };
        let mut visited = std::collections::BTreeMap::new();
        headers.visit(&mut |name, value| {
            let earlier = visited.insert(name.to_string(), value.to_string());
            assert_eq!(
                earlier, None,
                "a message carries one attribute named {name}"
            );
        });
        let expected = std::collections::BTreeMap::from([
            ("Tenant".to_string(), "x".to_string()),
            ("tenant".to_string(), "y".to_string()),
            ("trace".to_string(), "b".to_string()),
        ]);
        assert_eq!(visited, expected);
    }
}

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
#[path = "ingestor_batch_tests.rs"]
mod batch_tests;

#[cfg(test)]
#[path = "ingestor_metadata_tests.rs"]
mod metadata_tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "ingestor_shuttle_tests.rs"]
mod shuttle_tests;
