//! RabbitMQ queue ingestor.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The AMQP connection, channel and consumer each ingestor instance reads through, the
//!   queue its consumer finds missing or refused, what the broker's other answers mean for the
//!   ingestor's setup, its declared consumer mode and prefetch window, the largest delivery body
//!   its client lets the consumer assemble and the settlement and report of a delivery refused
//!   above it, AMQP headers as ingest headers, the delivery's envelope and basic properties as its
//!   typed metadata, and per-delivery acknowledgement and requeue.
//! - **Depends on.** The connector contract and the host handle through which an instance takes
//!   the node resolver each time it connects, typed client configuration entries, the crate's
//!   broker connection and answer owners, the outcomes the RabbitMQ vocabulary declares,
//!   `error-stack` and `lapin`, and the primitives boundary's cooperative budget.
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
        reason = "the RabbitMQ queue ingestor resolves its broker host through its node's \
                  resolver each time it connects"
    )
)]

mod reader;

use std::{
    borrow::Cow,
    collections::VecDeque,
    fmt,
    num::{NonZeroU16, NonZeroUsize},
    time::Duration,
};

use async_trait::async_trait;
use error_stack::{Report, ResultExt as _};
use lapin::{
    Acker, Channel, Connection, Consumer,
    message::{Delivery, OversizedDelivery},
    options::{
        BasicAckOptions, BasicCancelOptions, BasicConsumeOptions, BasicNackOptions,
        BasicQosOptions, BasicRejectOptions,
    },
    types::{AMQPValue, FieldTable, ShortString},
};
use meticulous::OptionExt as _;
use nervix_connector::{
    BrokerIngestorConnector, ClientConfigReader, ClientConfigReaderExt as _, ConfiguredDeadline,
    ConnectorDeclarations, ConnectorDefinedNames, IngestMessageHeaders, IngestMessageMetadata,
    IngestMetadataRow, IngestMetadataValues, IngestRowHeaders, IngestorBatch, IngestorBatchRequest,
    IngestorConnector, IngestorError, IngestorHost, IngestorMessage, IngestorReadCancellation,
    IngestorResult, IngestorResume, MissingExternalEntity,
};
use nervix_connector_rabbitmq_declarations::{
    MAX_MESSAGE_SIZE as MAX_MESSAGE_SIZE_KEY, NO_ACK_BUFFER_MESSAGES, RabbitMqDeclarations,
};
use nervix_dns::DnsResolver;
use nervix_models::{
    ClientConfigEntry, ConnectorOutcome, IngestorEntityCapabilities, IngestorMetadataType,
    RabbitMqQueueName, Timestamp,
};
use reader::{RabbitMqBatchReader, RabbitMqRead};
use thiserror::Error;

use crate::{
    answer::BrokerAnswer,
    connection::{CloseSocket, OpenedConnection, OpeningStepFailure, RabbitMqBroker},
};

/// Why a RabbitMQ ingestor could not connect, consume, or settle a delivery.
#[derive(Debug, Error)]
pub enum RabbitMqQueueIngestorError {
    /// The ingestor could not open a connection; the [`crate::RabbitMqConnectError`] beneath it
    /// says why.
    #[error("failed to connect {connector} client", connector = crate::CONNECTOR)]
    Connect,
    #[error("failed to open a {connector} channel", connector = crate::CONNECTOR)]
    Channel,
    #[error(
        "failed to configure the {connector} prefetch window",
        connector = crate::CONNECTOR
    )]
    Qos,
    /// The consumer of the queue did not start; the queue is named by its entity's phrase, such as
    /// `RABBITMQ QUEUE`.
    #[error(
        "failed to consume {entity} '{queue}'",
        entity = <RabbitMqQueueIngestor as IngestorConnector>::KIND
    )]
    Consume { queue: String },
    #[error("failed to receive a {connector} delivery", connector = crate::CONNECTOR)]
    Receive,
    #[error("{connector} consumer closed", connector = crate::CONNECTOR)]
    ConsumerClosed,
    #[error("failed to acknowledge a {connector} delivery", connector = crate::CONNECTOR)]
    Acknowledge,
    #[error("failed to requeue a {connector} delivery", connector = crate::CONNECTOR)]
    Requeue,
    #[error(
        "failed to cancel the {connector} consumer for a rate-limit pause",
        connector = crate::CONNECTOR
    )]
    Cancel,
    #[error(
        "timed out waiting for {connector} to confirm cancelling the consumer",
        connector = crate::CONNECTOR
    )]
    CancelTimeout,
    #[error(
        "timed out waiting for {connector} to reopen consumer on queue '{queue}'",
        connector = crate::CONNECTOR
    )]
    ReopenTimeout { queue: String },
    /// The consumer refused a delivery of `queue` whose content header announced a body of
    /// `bytes` bytes, larger than the client's `max_message_size`: Lapin read the body past
    /// without assembling it.
    #[error(
        "{connector} delivery from queue '{queue}' has a body of {bytes} bytes, larger than the \
         client's {key} of {limit} bytes",
        connector = crate::CONNECTOR,
        key = MAX_MESSAGE_SIZE_KEY.name
    )]
    OversizedDelivery {
        queue: String,
        bytes: u64,
        limit: NonZeroUsize,
    },
    #[error(
        "failed to reject an oversized {connector} delivery without requeue",
        connector = crate::CONNECTOR
    )]
    RejectOversized,
    #[error(
        "the {connector} delivery was already settled or its channel closed",
        connector = crate::CONNECTOR
    )]
    DeliverySettled,
    #[error(
        "{connector} batch timeout exceeds the monotonic clock range",
        connector = crate::CONNECTOR
    )]
    BatchDeadline,
    /// The client's `no_ack_buffer_messages` is no count of deliveries this node can hold.
    #[error(
        "invalid {connector} client config key '{key}' value '{value}'",
        connector = crate::CONNECTOR,
        key = NO_ACK_BUFFER_MESSAGES.name
    )]
    NoAckBuffer { value: String },
    /// The client's `max_message_size` is no byte count this node can hold.
    #[error(
        "invalid {connector} client config key '{key}' value '{value}'",
        connector = crate::CONNECTOR,
        key = MAX_MESSAGE_SIZE_KEY.name
    )]
    MaxMessageSize { value: String },
}

type RabbitMqQueueIngestorResult<T> = Result<T, Report<RabbitMqQueueIngestorError>>;

impl RabbitMqQueueIngestorError {
    /// `failure` beneath the contract's failure of the operation it ended: a misconfiguration when
    /// the broker's answer is declared as one, and otherwise `operation`, which the instance tries
    /// again on its schedule.
    fn beneath_operation(failure: Report<Self>, operation: IngestorError) -> Report<IngestorError> {
        let outcome = match BrokerAnswer::beneath(&failure) {
            Some(answer) => answer.outcome(IngestorEntityCapabilities::external_outcomes_of(
                RabbitMqQueueIngestor::KIND,
            )),
            None => ConnectorOutcome::Transient,
        };
        match outcome {
            ConnectorOutcome::Misconfiguration => {
                failure.change_context(IngestorError::Misconfigured {
                    connector: crate::CONNECTOR.keyword(),
                })
            }
            ConnectorOutcome::RecordRejection | ConnectorOutcome::Transient => {
                failure.change_context(operation)
            }
        }
    }
}

/// The consumer's transport policy, resolved before the connector is composed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RabbitMqConsumerMode {
    /// RabbitMQ considers a delivery complete as soon as it sends it, and sends every message the
    /// moment it is queued: Lapin stops reading the connection once it holds `buffer` deliveries
    /// the ingestor has not taken, so that TCP holds the broker back, and reads again once half of
    /// them are taken.
    NoAck { buffer: NonZeroUsize },
    /// Each delivery is settled on its own channel; prefetch bounds outstanding deliveries.
    Ack { prefetch: NonZeroU16 },
}

impl RabbitMqConsumerMode {
    /// The `NO ACK` mode the client's `no_ack_buffer_messages` sizes, its declared default where
    /// the client leaves it out.
    pub fn no_ack(config: &[ClientConfigEntry]) -> RabbitMqQueueIngestorResult<Self> {
        let reader = ClientConfigReader::for_connector::<RabbitMqDeclarations>(config);
        let value = reader.defaulted(&NO_ACK_BUFFER_MESSAGES);
        let buffer = value.parse::<NonZeroUsize>().change_context_lazy(|| {
            RabbitMqQueueIngestorError::NoAckBuffer {
                value: value.to_string(),
            }
        })?;
        Ok(Self::NoAck { buffer })
    }

    /// How many deliveries the consumer's connection lets it buffer before Lapin stops reading the
    /// connection: the `NO ACK` window, and none of its own in an acknowledged mode, whose
    /// prefetch window the broker already keeps.
    fn consumer_buffer(self) -> Option<NonZeroUsize> {
        match self {
            Self::NoAck { buffer } => Some(buffer),
            Self::Ack { .. } => None,
        }
    }
}

/// What one RabbitMQ ingestor consumes: its resolved client entries, the queue, and the consumer
/// tag each instance registers under, suffixed with its instance index.
///
/// The node resolver its broker host resolves through reaches each instance through its host
/// handle, which hands it over every time the instance connects.
#[derive(Clone)]
pub struct RabbitMqQueueIngestorPlan {
    config: Vec<ClientConfigEntry>,
    queue: RabbitMqQueueName,
    consumer_tag: String,
    mode: RabbitMqConsumerMode,
}

/// The AMQP session one instance consumes through, kept together because dropping the channel
/// or the connection requeues every delivery it holds unacknowledged.
struct RabbitMqConsumer {
    connection: Connection,
    socket: CloseSocket,
    close_timeout: ConfiguredDeadline,
    channel: Channel,
    consumer_tag: ShortString,
    /// Active consumer stream on `channel`; absent while paused after `return_positions`
    /// cancelled the consumer until the next `next_batch` reopens it.
    reader: Option<RabbitMqBatchReader<Consumer>>,
    /// Oversized deliveries deferred during a read or drained when cancelling the consumer for a
    /// rate-limit pause, settled and reported on the next read.
    pending_refused: VecDeque<OversizedDelivery>,
}

impl RabbitMqConsumer {
    /// Closes the AMQP connection and awaits `Connection.Close-Ok` within the client's
    /// `connect_timeout_ms`, before dropping the consumer and channel so no stray cancel or
    /// channel-close frame races with `Connection.Close`. If the broker does not confirm the close
    /// in time or the close fails, falls back to shutting down the TCP socket so Lapin's IO loop
    /// terminates promptly.
    async fn close(mut self) {
        let closed = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait for RabbitMQ to confirm closing the consumer connection",
            nervix_primitives::time::timeout(
                self.close_timeout.bound(),
                self.connection
                    .close(lapin::protocol::constants::REPLY_SUCCESS, "OK".into()),
            )
        )
        .await;
        match closed {
            Ok(Ok(())) => {}
            Ok(Err(_)) | Err(_) => self.socket.shutdown(),
        }
        drop(self.reader);
        drop(self.channel);
        drop(self.connection);
    }

    /// Cancels the active consumer on the open channel and drains every unread delivery or
    /// oversized refusal Lapin already buffered before `Basic.Cancel-Ok`. Leaves the channel and
    /// connection open so already-accepted deliveries settle on this channel and heartbeats run.
    async fn cancel_and_drain(&mut self) -> RabbitMqQueueIngestorResult<Vec<Acker>> {
        let Some(reader) = self.reader.take() else {
            return Ok(Vec::new());
        };
        let cancelled = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait for RabbitMQ to confirm cancelling the consumer for a rate-limit \
             pause",
            nervix_primitives::time::timeout(
                self.close_timeout.bound(),
                self.channel.basic_cancel(
                    self.consumer_tag.clone(),
                    BasicCancelOptions { nowait: false },
                ),
            )
        )
        .await;
        match cancelled {
            Ok(Ok(())) => {}
            Ok(Err(source)) => {
                return Err(BrokerAnswer::cause_beneath(
                    source,
                    RabbitMqQueueIngestorError::Cancel,
                ));
            }
            Err(_) => {
                return Err(Report::new(RabbitMqQueueIngestorError::CancelTimeout));
            }
        }
        let drained = reader.drain_after_cancel().await?;
        self.pending_refused.extend(drained.refused);
        Ok(drained
            .deliveries
            .into_iter()
            .map(|delivery| delivery.acker)
            .collect())
    }

    /// Starts `basic.consume` again on the open channel after a rate-limit pause ends, bounded by
    /// the client's `connect_timeout_ms`.
    async fn reopen(
        &mut self,
        queue: &RabbitMqQueueName,
        no_ack: bool,
    ) -> RabbitMqQueueIngestorResult<()> {
        let consumer = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait for RabbitMQ to reopen a paused consumer",
            nervix_primitives::time::timeout(
                self.close_timeout.bound(),
                self.channel.basic_consume(
                    queue.as_str().into(),
                    self.consumer_tag.clone(),
                    BasicConsumeOptions {
                        no_ack,
                        ..BasicConsumeOptions::default()
                    },
                    FieldTable::default(),
                ),
            )
        )
        .await;
        match consumer {
            Ok(Ok(consumer)) => {
                self.reader = Some(RabbitMqBatchReader::new(consumer));
                Ok(())
            }
            Ok(Err(source)) => Err(BrokerAnswer::cause_beneath(
                source,
                RabbitMqQueueIngestorError::Consume {
                    queue: queue.as_str().to_string(),
                },
            )),
            Err(_) => Err(Report::new(RabbitMqQueueIngestorError::ReopenTimeout {
                queue: queue.as_str().to_string(),
            })),
        }
    }
}

impl RabbitMqQueueIngestorPlan {
    pub fn new(
        config: Vec<ClientConfigEntry>,
        queue: RabbitMqQueueName,
        consumer_tag: String,
        mode: RabbitMqConsumerMode,
    ) -> Self {
        Self {
            config,
            queue,
            consumer_tag,
            mode,
        }
    }

    /// The client's `max_message_size`: the largest delivery body, in bytes, the consumer
    /// assembles. A queue ingestor requires it.
    fn max_message_size(&self) -> error_stack::Result<NonZeroUsize, IngestorError> {
        let misconfigured = IngestorError::Misconfigured {
            connector: crate::CONNECTOR.keyword(),
        };
        let reader = ClientConfigReader::for_connector::<RabbitMqDeclarations>(&self.config);
        let value = reader
            .required_config(&MAX_MESSAGE_SIZE_KEY)
            .change_context(misconfigured)?;
        value
            .parse::<NonZeroUsize>()
            .change_context_lazy(|| RabbitMqQueueIngestorError::MaxMessageSize {
                value: value.to_string(),
            })
            .change_context(misconfigured)
    }

    /// Connects and starts the consumer of one instance, resolving the broker host through `dns`,
    /// the node resolver the instance's host handle handed over, every step within the client's
    /// `connect_timeout_ms`. The consumer refuses a delivery whose body is larger than
    /// `max_message_size` bytes without assembling it.
    async fn consume(
        &self,
        dns: DnsResolver,
        instance_index: u64,
        max_message_size: NonZeroUsize,
    ) -> RabbitMqQueueIngestorResult<RabbitMqConsumer> {
        let broker = RabbitMqBroker::from_config(&self.config, dns)
            .change_context(RabbitMqQueueIngestorError::Connect)?
            .with_consumer_buffer(self.mode.consumer_buffer())
            .with_max_delivery_size(max_message_size);
        let opening = broker
            .connect()
            .await
            .change_context(RabbitMqQueueIngestorError::Connect)?;
        let channel = opening
            .within_budget(
                "opening the consumer's channel",
                opening.connection().create_channel(),
            )
            .await
            .map_err(|failure| failure.beneath(RabbitMqQueueIngestorError::Channel))?;
        let no_ack = match self.mode {
            RabbitMqConsumerMode::NoAck { .. } => true,
            RabbitMqConsumerMode::Ack { prefetch } => {
                opening
                    .within_budget(
                        "setting the prefetch window",
                        channel.basic_qos(prefetch.get(), BasicQosOptions::default()),
                    )
                    .await
                    .map_err(|failure| failure.beneath(RabbitMqQueueIngestorError::Qos))?;
                false
            }
        };
        let consumer_tag: ShortString = format!("{}-{instance_index}", self.consumer_tag).into();
        let consumer = opening
            .within_budget(
                "starting the consumer",
                channel.basic_consume(
                    self.queue.as_str().into(),
                    consumer_tag.clone(),
                    BasicConsumeOptions {
                        no_ack,
                        ..BasicConsumeOptions::default()
                    },
                    FieldTable::default(),
                ),
            )
            .await
            .map_err(|failure| Self::consume_failure(&self.queue, failure))?;
        let OpenedConnection {
            connection,
            socket,
            close_timeout,
        } = opening.opened_closable();
        Ok(RabbitMqConsumer {
            connection,
            socket,
            close_timeout,
            channel,
            consumer_tag,
            reader: Some(RabbitMqBatchReader::new(consumer)),
            pending_refused: VecDeque::new(),
        })
    }

    /// The failed start of a consumer on `queue`, which is also how the instance looks its queue up:
    /// the broker answers a queue it does not have, or does not let the user read, where it would
    /// otherwise start the consumer. Such an answer names the queue beneath the failure, above the
    /// answer itself.
    fn consume_failure(
        queue: &RabbitMqQueueName,
        failure: OpeningStepFailure,
    ) -> Report<RabbitMqQueueIngestorError> {
        let consume = RabbitMqQueueIngestorError::Consume {
            queue: queue.as_str().to_string(),
        };
        let Some(answer) = failure.answer() else {
            return failure.beneath(consume);
        };
        let entity = MissingExternalEntity {
            kind: RabbitMqQueueIngestor::KIND.phrase(),
            name: queue.as_str().to_string(),
        };
        let declared =
            IngestorEntityCapabilities::external_outcomes_of(RabbitMqQueueIngestor::KIND);
        let verification = answer.verification(entity, declared);
        if verification.outcome() == ConnectorOutcome::Misconfiguration {
            failure.beneath(verification).change_context(consume)
        } else {
            failure.beneath(consume)
        }
    }
}

/// The acknowledgement handle of one delivery, which settles it on the channel it arrived on.
#[derive(Debug, Clone)]
pub struct RabbitMqQueueIngestorPosition {
    acker: Acker,
}

/// One received delivery, whose AMQP headers are its ingest headers.
///
/// Reading them visits the delivery properties in place, so a delivery without headers costs
/// nothing and a value only allocates when its AMQP type is not already a string.
pub struct RabbitMqDeliveryHeaders {
    delivery: Delivery,
}

impl RabbitMqDeliveryHeaders {
    fn header_value(value: &AMQPValue) -> Cow<'_, str> {
        match value {
            AMQPValue::Boolean(value) => Cow::Owned(value.to_string()),
            AMQPValue::ShortShortInt(value) => Cow::Owned(value.to_string()),
            AMQPValue::ShortShortUInt(value) => Cow::Owned(value.to_string()),
            AMQPValue::ShortInt(value) => Cow::Owned(value.to_string()),
            AMQPValue::ShortUInt(value) => Cow::Owned(value.to_string()),
            AMQPValue::LongInt(value) => Cow::Owned(value.to_string()),
            AMQPValue::LongUInt(value) => Cow::Owned(value.to_string()),
            AMQPValue::LongLongInt(value) => Cow::Owned(value.to_string()),
            AMQPValue::Float(value) => Cow::Owned(value.to_string()),
            AMQPValue::Double(value) => Cow::Owned(value.to_string()),
            AMQPValue::DecimalValue(value) => {
                Cow::Owned(format!("{}:{}", value.scale, value.value))
            }
            AMQPValue::ShortString(value) => Cow::Borrowed(value.as_str()),
            AMQPValue::LongString(value) => String::from_utf8_lossy(value.as_bytes()),
            AMQPValue::FieldArray(value) => Cow::Owned(
                value
                    .as_slice()
                    .iter()
                    .map(|value| Self::header_value(value).into_owned())
                    .collect::<Vec<_>>()
                    .join(","),
            ),
            AMQPValue::FieldTable(value) => Cow::Owned(
                value
                    .into_iter()
                    .map(|(name, value)| format!("{}={}", name.as_str(), Self::header_value(value)))
                    .collect::<Vec<_>>()
                    .join(","),
            ),
            AMQPValue::Timestamp(value) => Cow::Owned(value.to_string()),
            AMQPValue::ByteArray(value) => String::from_utf8_lossy(value.as_slice()),
            AMQPValue::Void => Cow::Borrowed(""),
        }
    }
}

impl IngestMessageHeaders for RabbitMqDeliveryHeaders {
    fn visit(&self, visit: &mut dyn FnMut(&str, &str)) {
        let Some(headers) = self.delivery.properties.headers().as_ref() else {
            return;
        };
        for (name, value) in headers {
            visit(name.as_str(), Self::header_value(value).as_ref());
        }
    }
}

/// The AMQP timestamp of a delivery: a count of whole seconds since the Unix epoch, as AMQP 0-9-1
/// writes it.
#[derive(Debug, Clone, Copy)]
struct AmqpTimestamp(u64);

impl AmqpTimestamp {
    /// The instant this timestamp names, or `None` past 2262-04-11, the last whole second a signed
    /// count of nanoseconds holds.
    fn instant(self) -> Option<Timestamp> {
        let nanos = Duration::from_secs(self.0).as_nanos();
        let Ok(nanos) = i64::try_from(nanos) else {
            return None;
        };
        Some(Timestamp::from_unix_nanos(nanos))
    }
}

impl fmt::Display for AmqpTimestamp {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "the AMQP timestamp {} seconds after the Unix epoch",
            self.0
        )
    }
}

/// One received delivery: its payload, its AMQP headers, its envelope and basic properties as its
/// metadata, and the position that settles it.
pub struct RabbitMqQueueIngestorMessage {
    headers: RabbitMqDeliveryHeaders,
    position: RabbitMqQueueIngestorPosition,
}

impl RabbitMqQueueIngestorMessage {
    fn new(delivery: Delivery) -> Self {
        let position = RabbitMqQueueIngestorPosition {
            acker: delivery.acker.clone(),
        };
        Self {
            headers: RabbitMqDeliveryHeaders { delivery },
            position,
        }
    }

    /// Hands over a text property, absent where the publisher left it unset.
    fn visit_text(values: &mut dyn IngestMetadataValues, property: Option<&ShortString>) {
        match property {
            Some(text) => values.string(text.as_str()),
            None => values.absent(),
        }
    }

    /// Hands over the AMQP timestamp as the instant it names, absent where the publisher left it
    /// unset, and unrepresentable where no `DATETIME` holds that instant.
    fn visit_timestamp(values: &mut dyn IngestMetadataValues, property: Option<u64>) {
        let Some(seconds) = property else {
            values.absent();
            return;
        };
        let timestamp = AmqpTimestamp(seconds);
        match timestamp.instant() {
            Some(instant) => values.datetime(instant),
            None => values.unrepresentable(IngestorMetadataType::Datetime, &timestamp),
        }
    }
}

/// The values of the metadata `RABBITMQ QUEUE` declares, in its order: the delivery's exchange,
/// routing key, delivery tag and redelivery flag, then the basic properties it carries. Each value is
/// read from the borrowed delivery, so handing them over copies nothing.
impl IngestMessageMetadata for RabbitMqQueueIngestorMessage {
    fn payload_bytes(&self) -> usize {
        nervix_connector::IngestorMessage::payload(self).len()
    }

    fn visit_metadata(&self, values: &mut dyn IngestMetadataValues) {
        let delivery = &self.headers.delivery;
        values.string(delivery.exchange.as_str());
        values.string(delivery.routing_key.as_str());
        values.u64(delivery.delivery_tag);
        values.bool(delivery.redelivered);
        let properties = &delivery.properties;
        Self::visit_text(values, properties.content_type().as_ref());
        Self::visit_text(values, properties.content_encoding().as_ref());
        Self::visit_text(values, properties.message_id().as_ref());
        Self::visit_text(values, properties.correlation_id().as_ref());
        Self::visit_text(values, properties.reply_to().as_ref());
        Self::visit_text(values, properties.kind().as_ref());
        Self::visit_text(values, properties.app_id().as_ref());
        Self::visit_text(values, properties.user_id().as_ref());
        match properties.priority() {
            Some(priority) => values.u8(*priority),
            None => values.absent(),
        }
        Self::visit_text(values, properties.expiration().as_ref());
        Self::visit_timestamp(values, *properties.timestamp());
    }
}

impl IngestorMessage for RabbitMqQueueIngestorMessage {
    type Position = RabbitMqQueueIngestorPosition;

    fn payload(&self) -> &[u8] {
        &self.headers.delivery.data
    }

    fn position(&self) -> &Self::Position {
        &self.position
    }

    fn headers(&self) -> &dyn IngestMessageHeaders {
        &self.headers
    }

    fn metadata(&self) -> IngestMetadataRow<'_> {
        IngestMetadataRow {
            fields: self,
            headers: IngestRowHeaders::Borrowed(&self.headers),
            position: None,
        }
    }
}

/// One RabbitMQ ingestor instance: its AMQP session, absent while suspended or reconnecting.
pub struct RabbitMqQueueIngestor {
    plan: RabbitMqQueueIngestorPlan,
    instance_index: u64,
    /// The client's `max_message_size`, read once when the instance opens.
    max_message_size: NonZeroUsize,
    consumer: Option<RabbitMqConsumer>,
}

impl RabbitMqQueueIngestor {
    async fn close_consumer(&mut self) {
        if let Some(consumer) = self.consumer.take() {
            consumer.close().await;
        }
    }
}

impl ConnectorDeclarations for RabbitMqQueueIngestor {
    const DEFINED_NAMES: ConnectorDefinedNames = RabbitMqDeclarations::DEFINED_NAMES;
}

#[async_trait]
impl IngestorConnector for RabbitMqQueueIngestor {
    const KIND: nervix_models::IngestorEntityKind =
        nervix_models::IngestorEntityKind::RabbitMq(nervix_models::RabbitMqIngestorEntity::Queue);

    type Plan = RabbitMqQueueIngestorPlan;

    #[expect(
        clippy::manual_async_fn,
        reason = "async_trait boxes the other lifecycle methods"
    )]
    fn open(
        plan: Self::Plan,
        _host: &IngestorHost,
        instance_index: u64,
    ) -> impl Future<Output = IngestorResult<Self>> + Send {
        async move {
            let max_message_size = plan.max_message_size()?;
            Ok(Self {
                plan,
                instance_index,
                max_message_size,
                consumer: None,
            })
        }
    }

    fn needs_resume(&mut self) -> bool {
        self.consumer.is_none()
    }

    /// Suspension cancels the consumer by closing its AMQP connection and awaiting broker
    /// confirmation within `connect_timeout_ms` (falling back to shutting down the socket), which
    /// removes the consumer and requeues every delivery still unacknowledged on it.
    async fn suspend(&mut self) -> IngestorResult<()> {
        self.close_consumer().await;
        Ok(())
    }

    /// Connects when the instance has no consumer, taking the node resolver the broker host
    /// resolves through from `host` for that connection.
    async fn resume(&mut self, host: &IngestorHost) -> IngestorResult<IngestorResume> {
        if self.consumer.is_none() {
            let resuming = IngestorError::Resume {
                connector: crate::CONNECTOR.keyword(),
            };
            let dns = host.dns().change_context(resuming)?;
            match self
                .plan
                .consume(dns, self.instance_index, self.max_message_size)
                .await
            {
                Ok(consumer) => self.consumer = Some(consumer),
                Err(failure) => {
                    return Err(RabbitMqQueueIngestorError::beneath_operation(
                        failure, resuming,
                    ));
                }
            }
        }
        Ok(IngestorResume::Ready)
    }

    async fn close(&mut self) -> IngestorResult<()> {
        self.close_consumer().await;
        Ok(())
    }
}

#[async_trait]
impl BrokerIngestorConnector for RabbitMqQueueIngestor {
    type Message = RabbitMqQueueIngestorMessage;
    type Position = RabbitMqQueueIngestorPosition;

    const SETTLEMENT: nervix_connector::IngestorSettlement =
        nervix_connector::IngestorSettlement::Individual;

    async fn next_batch(
        &mut self,
        _host: &IngestorHost,
        request: IngestorBatchRequest,
        cancellation: &IngestorReadCancellation,
    ) -> IngestorResult<IngestorBatch<Self::Message>> {
        let Some(consumer) = self.consumer.as_mut() else {
            return Ok(IngestorBatch::ResumeRequired);
        };
        if let Some(refused) = consumer.pending_refused.pop_front() {
            return match self.refuse(refused).await {
                Ok(batch) => Ok(batch),
                Err(failure) => {
                    self.close_consumer().await;
                    Err(RabbitMqQueueIngestorError::beneath_operation(
                        failure,
                        IngestorError::Read {
                            connector: crate::CONNECTOR.keyword(),
                        },
                    ))
                }
            };
        }
        if consumer.reader.is_none() {
            if cancellation.is_cancelled() {
                return Ok(IngestorBatch::Interrupted {
                    gathered: Vec::new(),
                });
            }
            let no_ack = matches!(self.plan.mode, RabbitMqConsumerMode::NoAck { .. });
            if let Err(failure) = consumer.reopen(&self.plan.queue, no_ack).await {
                self.close_consumer().await;
                return Err(RabbitMqQueueIngestorError::beneath_operation(
                    failure,
                    IngestorError::Read {
                        connector: crate::CONNECTOR.keyword(),
                    },
                ));
            }
        }
        let reader = consumer
            .reader
            .as_mut()
            .verified("consumer reader is open after reopening");
        let read = match reader.read(request, cancellation).await {
            Ok(RabbitMqRead::Batch(batch)) => return Ok(batch),
            Ok(RabbitMqRead::Refused(refused)) => self.refuse(*refused).await,
            Err(failure) => Err(failure),
        };
        match read {
            Ok(batch) => Ok(batch),
            Err(failure) => {
                self.close_consumer().await;
                Err(RabbitMqQueueIngestorError::beneath_operation(
                    failure,
                    IngestorError::Read {
                        connector: crate::CONNECTOR.keyword(),
                    },
                ))
            }
        }
    }

    async fn acknowledge(&mut self, positions: &[Self::Position]) -> IngestorResult<()> {
        if let RabbitMqConsumerMode::NoAck { .. } = self.plan.mode {
            return Ok(());
        }
        for position in positions {
            nervix_primitives::task::consume_budget().await;
            let settled = position
                .acker
                .ack(BasicAckOptions::default())
                .await
                .map_err(|source| {
                    RabbitMqQueueIngestorError::beneath_operation(
                        BrokerAnswer::cause_beneath(
                            source,
                            RabbitMqQueueIngestorError::Acknowledge,
                        ),
                        IngestorError::Acknowledge {
                            connector: crate::CONNECTOR.keyword(),
                        },
                    )
                })?;
            if !settled {
                return Err(Report::new(RabbitMqQueueIngestorError::DeliverySettled)
                    .change_context(IngestorError::Acknowledge {
                        connector: crate::CONNECTOR.keyword(),
                    }));
            }
        }
        Ok(())
    }

    /// A rejected delivery is negatively acknowledged with requeue, so the broker delivers it
    /// again rather than holding it against the prefetch window forever. A delivery the consumer
    /// refused for its size never reaches the host, and [`Self::refuse`] settles it instead.
    async fn reject(&mut self, positions: &[Self::Position]) -> IngestorResult<()> {
        if let RabbitMqConsumerMode::NoAck { .. } = self.plan.mode {
            return Ok(());
        }
        for position in positions {
            nervix_primitives::task::consume_budget().await;
            let settled = position
                .acker
                .nack(BasicNackOptions {
                    multiple: false,
                    requeue: true,
                })
                .await
                .map_err(|source| {
                    RabbitMqQueueIngestorError::beneath_operation(
                        BrokerAnswer::cause_beneath(source, RabbitMqQueueIngestorError::Requeue),
                        IngestorError::Reject {
                            connector: crate::CONNECTOR.keyword(),
                        },
                    )
                })?;
            if !settled {
                return Err(Report::new(RabbitMqQueueIngestorError::DeliverySettled)
                    .change_context(IngestorError::Reject {
                        connector: crate::CONNECTOR.keyword(),
                    }));
            }
        }
        Ok(())
    }

    /// Returns deliveries that a `RATE LIMIT … PAUSE` clause refused by cancelling the active
    /// AMQP consumer first so the broker does not push requeued deliveries straight back, draining
    /// any unread deliveries already buffered in Lapin, and negatively acknowledging each returned
    /// and unread delivery with requeue on its channel. Keeps the channel and connection open so
    /// already-accepted deliveries settle on this channel and heartbeats continue through the
    /// pause.
    async fn return_positions(&mut self, positions: &[Self::Position]) -> IngestorResult<()> {
        if positions.is_empty() || matches!(self.plan.mode, RabbitMqConsumerMode::NoAck { .. }) {
            return Ok(());
        }
        let return_error = IngestorError::Return {
            connector: crate::CONNECTOR.keyword(),
        };
        let Some(consumer) = self.consumer.as_mut() else {
            return Err(Report::new(RabbitMqQueueIngestorError::ConsumerClosed)
                .change_context(return_error));
        };
        let unread_ackers = match consumer.cancel_and_drain().await {
            Ok(ackers) => ackers,
            Err(failure) => {
                self.close_consumer().await;
                return Err(RabbitMqQueueIngestorError::beneath_operation(
                    failure,
                    return_error,
                ));
            }
        };
        for acker in positions
            .iter()
            .map(|position| &position.acker)
            .chain(unread_ackers.iter())
        {
            nervix_primitives::task::consume_budget().await;
            let settled = match acker
                .nack(BasicNackOptions {
                    multiple: false,
                    requeue: true,
                })
                .await
            {
                Ok(settled) => settled,
                Err(source) => {
                    self.close_consumer().await;
                    return Err(RabbitMqQueueIngestorError::beneath_operation(
                        BrokerAnswer::cause_beneath(source, RabbitMqQueueIngestorError::Requeue),
                        return_error,
                    ));
                }
            };
            if !settled {
                self.close_consumer().await;
                return Err(Report::new(RabbitMqQueueIngestorError::DeliverySettled)
                    .change_context(return_error));
            }
        }
        Ok(())
    }
}

impl RabbitMqQueueIngestor {
    /// Settles a delivery the consumer refused for a body larger than the client's
    /// `max_message_size`, and hands the host the rejection it counts and reports as a failure
    /// that names no row.
    ///
    /// In an acknowledged mode the delivery is rejected without requeue, so the broker drops it,
    /// or routes it to the queue's dead-letter exchange where one is configured, rather than
    /// delivering it again. Under `NO ACK` the broker removed it when it sent it.
    async fn refuse(
        &self,
        refused: OversizedDelivery,
    ) -> RabbitMqQueueIngestorResult<IngestorBatch<RabbitMqQueueIngestorMessage>> {
        if let RabbitMqConsumerMode::Ack { .. } = self.plan.mode {
            let settled = refused
                .acker
                .reject(BasicRejectOptions { requeue: false })
                .await
                .map_err(|source| {
                    BrokerAnswer::cause_beneath(source, RabbitMqQueueIngestorError::RejectOversized)
                })?;
            if !settled {
                return Err(Report::new(RabbitMqQueueIngestorError::DeliverySettled)
                    .change_context(RabbitMqQueueIngestorError::RejectOversized));
            }
        }
        let rejection = Report::new(RabbitMqQueueIngestorError::OversizedDelivery {
            queue: self.plan.queue.as_str().to_string(),
            bytes: refused.body_size,
            limit: refused.limit,
        })
        .change_context(IngestorError::Oversized {
            connector: crate::CONNECTOR.keyword(),
        });
        Ok(IngestorBatch::OversizedRejection(rejection))
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::num::NonZeroUsize;

    use lapin::{
        BasicProperties, ChannelState, ErrorKind,
        protocol::{AMQPError, basic},
    };
    use meticulous::ResultExt as _;
    use nervix_connector::{
        EntityVerificationError, RetainedIngestMetadata, RetainedIngestMetadataValue as Value,
    };

    use super::*;
    use crate::{
        RABBITMQ,
        stand_in_broker::{LiteralAddressResolver, Script, ServedEvent, StandInBroker, Step},
    };

    /// A delivery of the `orders.exchange` exchange with routing key `orders.created`, tag 7,
    /// delivered before, carrying `properties`.
    fn delivered(properties: BasicProperties) -> RabbitMqQueueIngestorMessage {
        let mut delivery = Delivery::mock(
            7,
            "orders.exchange".into(),
            "orders.created".into(),
            true,
            b"{}".to_vec(),
        );
        delivery.properties = properties;
        RabbitMqQueueIngestorMessage::new(delivery)
    }

    /// The last whole second after the Unix epoch that a signed count of nanoseconds holds.
    fn last_datetime_second() -> u64 {
        let nanos_per_second = Duration::from_secs(1).as_nanos();
        let last = u128::try_from(i64::MAX)
            .assured("i64::MAX is positive")
            .checked_div(nanos_per_second)
            .assured("one second is a nonzero count of nanoseconds");
        u64::try_from(last).assured("a quotient of i64::MAX fits in a u64")
    }

    fn instant_of(seconds: u64) -> Timestamp {
        let nanos = i64::try_from(Duration::from_secs(seconds).as_nanos())
            .assured("the fixture's seconds lie inside the DATETIME range");
        Timestamp::from_unix_nanos(nanos)
    }

    #[test]
    fn a_delivery_hands_over_its_envelope_and_every_basic_property_in_declared_order() {
        let message = delivered(
            BasicProperties::default()
                .with_content_type("application/json".into())
                .with_content_encoding("identity".into())
                .with_message_id("order-42".into())
                .with_correlation_id("request-7".into())
                .with_reply_to("order-replies".into())
                .with_type("order.created".into())
                .with_app_id("billing".into())
                .with_user_id("guest".into())
                .with_priority(u8::MAX)
                .with_expiration("600000".into())
                .with_timestamp(946_684_800)
                .with_delivery_mode(2)
                .with_cluster_id("unused".into()),
        );

        let retained = RetainedIngestMetadata::capture(&message);

        assert_eq!(
            retained.values(),
            [
                Value::String("orders.exchange".to_string()),
                Value::String("orders.created".to_string()),
                Value::U64(7),
                Value::Bool(true),
                Value::String("application/json".to_string()),
                Value::String("identity".to_string()),
                Value::String("order-42".to_string()),
                Value::String("request-7".to_string()),
                Value::String("order-replies".to_string()),
                Value::String("order.created".to_string()),
                Value::String("billing".to_string()),
                Value::String("guest".to_string()),
                Value::U8(u8::MAX),
                Value::String("600000".to_string()),
                Value::Datetime(instant_of(946_684_800)),
            ]
        );
        let declared = IngestorEntityCapabilities::of(RabbitMqQueueIngestor::KIND).metadata;
        assert_eq!(declared.fields().len(), retained.values().len());
        for (field, value) in declared.fields().iter().zip(retained.values()) {
            assert_eq!(value.ty(), Some(field.ty()), "metadata.{}", field.name());
        }
    }

    #[test]
    fn a_delivery_without_properties_hands_over_its_envelope_and_absent_properties() {
        let message = RabbitMqQueueIngestorMessage::new(Delivery::mock(
            1,
            "".into(),
            "orders".into(),
            false,
            Vec::new(),
        ));

        let retained = RetainedIngestMetadata::capture(&message);

        let mut expected = vec![
            Value::String(String::new()),
            Value::String("orders".to_string()),
            Value::U64(1),
            Value::Bool(false),
        ];
        expected.extend(std::iter::repeat_n(Value::Absent, 11));
        assert_eq!(retained.values(), expected.as_slice());
    }

    #[test]
    fn an_amqp_timestamp_past_the_last_datetime_second_is_handed_over_unrepresentable() {
        let last = last_datetime_second();
        let past = last
            .checked_add(1)
            .assured("the last DATETIME second lies far below u64::MAX");
        for (seconds, expected) in [
            (0, Value::Datetime(instant_of(0))),
            (last, Value::Datetime(instant_of(last))),
            (
                past,
                Value::Unrepresentable {
                    ty: IngestorMetadataType::Datetime,
                    value: format!("the AMQP timestamp {past} seconds after the Unix epoch"),
                },
            ),
            (
                u64::MAX,
                Value::Unrepresentable {
                    ty: IngestorMetadataType::Datetime,
                    value: format!(
                        "the AMQP timestamp {} seconds after the Unix epoch",
                        u64::MAX
                    ),
                },
            ),
        ] {
            let message = delivered(BasicProperties::default().with_timestamp(seconds));
            let retained = RetainedIngestMetadata::capture(&message);
            let timestamp = retained
                .values()
                .last()
                .verified("the declaration ends with metadata.timestamp");
            assert_eq!(timestamp, &expected, "{seconds} seconds");
        }
    }

    #[test]
    fn a_message_lends_its_metadata_and_headers_from_the_delivery() {
        let mut headers = FieldTable::default();
        headers.insert("tenant".into(), AMQPValue::LongString("north".into()));
        let message = delivered(BasicProperties::default().with_headers(headers));

        let row = message.metadata();

        assert_eq!(
            RetainedIngestMetadata::capture(row.fields),
            RetainedIngestMetadata::capture(&message)
        );
        let mut visited = Vec::new();
        row.headers
            .headers()
            .visit(&mut |name, value| visited.push(format!("{name}={value}")));
        assert_eq!(visited, ["tenant=north"]);
        assert!(row.position.is_none());
    }

    /// The largest delivery body the fixtures' clients let a consumer assemble.
    const MAX_MESSAGE_SIZE: usize = 1_048_576;

    /// The client `config` with the `max_message_size` of `bytes` a queue ingestor requires.
    fn limited_to(mut config: Vec<ClientConfigEntry>, bytes: usize) -> Vec<ClientConfigEntry> {
        config.push(ClientConfigEntry {
            key: MAX_MESSAGE_SIZE_KEY.name.to_string(),
            value: bytes.to_string(),
        });
        config
    }

    /// An ingestor of the queue `orders` that reads through the client `config`, which lets its
    /// consumer assemble bodies of up to [`MAX_MESSAGE_SIZE`] bytes.
    async fn ingestor_on(
        config: Vec<ClientConfigEntry>,
        host: &IngestorHost,
    ) -> RabbitMqQueueIngestor {
        let plan = RabbitMqQueueIngestorPlan::new(
            limited_to(config, MAX_MESSAGE_SIZE),
            RabbitMqQueueName::parse("orders").assured("a fixed queue name is valid"),
            "orders".to_string(),
            RabbitMqConsumerMode::Ack {
                prefetch: NonZeroU16::MIN,
            },
        );
        RabbitMqQueueIngestor::open(plan, host, 0)
            .await
            .assured("opening a RabbitMQ ingestor connects nothing")
    }

    #[nervix_primitives::test]
    async fn failed_connections_keep_their_typed_cause_and_leave_the_ingestor_to_resume() {
        let resolver = LiteralAddressResolver::load().await;
        let refusing = nervix_primitives::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("a loopback port is available");
        let port = refusing
            .local_addr()
            .expect("a bound listener has an address")
            .port();
        drop(refusing);
        let cases = [
            (format!("amqp://guest:guest@127.0.0.1:{port}/%2f"), false),
            ("not a url".to_string(), true),
        ];
        for (addr, configuration) in cases {
            let host = nervix_connector_fake::FakeIngestorHost::default()
                .with_dns(resolver.dns.clone())
                .host();
            let config = vec![ClientConfigEntry {
                key: "addr".to_string(),
                value: addr.clone(),
            }];
            let mut ingestor = ingestor_on(config, &host).await;
            let error = ingestor
                .resume(&host)
                .await
                .expect_err("a broker that cannot be reached fails the resume");
            assert!(matches!(
                error.current_context(),
                IngestorError::Resume {
                    connector: RABBITMQ
                }
            ));
            assert!(matches!(
                error.downcast_ref::<RabbitMqQueueIngestorError>(),
                Some(RabbitMqQueueIngestorError::Connect)
            ));
            let cause = error
                .downcast_ref::<crate::RabbitMqConnectError>()
                .expect("the connection failure stays beneath the ingestor failure");
            assert_eq!(cause.is_configuration(), configuration, "{addr}");
            assert!(ingestor.needs_resume(), "{addr}");
        }
    }

    /// Starting the consumer is how the ingestor looks its queue up, so the broker's answer to it
    /// names a queue that is missing or that the user may not read. An answer that decides neither
    /// is the failed start itself.
    #[nervix_primitives::test]
    async fn a_consumer_the_broker_refuses_names_its_queue_and_lets_its_connection_go() {
        let resolver = LiteralAddressResolver::load().await;
        for (code, text, expected, entity) in [
            (
                404,
                "NOT_FOUND - no queue 'orders' in vhost '/'",
                ConnectorOutcome::Misconfiguration,
                Some(EntityVerificationError::Missing(MissingExternalEntity {
                    kind: "RABBITMQ QUEUE",
                    name: "orders".to_string(),
                })),
            ),
            (
                403,
                "ACCESS_REFUSED - read access to queue 'orders' in vhost '/' refused for user \
                 'guest'",
                ConnectorOutcome::Misconfiguration,
                Some(EntityVerificationError::Refused {
                    kind: "RABBITMQ QUEUE",
                    name: "orders".to_string(),
                }),
            ),
            (
                405,
                "RESOURCE_LOCKED - cannot obtain exclusive access to locked queue 'orders'",
                ConnectorOutcome::Transient,
                None,
            ),
        ] {
            let broker =
                StandInBroker::start(vec![Script::consume(Step::Refuse { code, text })]).await;
            let host = nervix_connector_fake::FakeIngestorHost::default()
                .with_dns(resolver.dns.clone())
                .host();
            let mut ingestor = ingestor_on(broker.client(), &host).await;

            let error = ingestor
                .resume(&host)
                .await
                .expect_err("a broker that refuses the consumer fails the resume");

            assert_eq!(error.current_context().outcome(), expected, "{error:?}");
            assert_eq!(
                error.downcast_ref::<EntityVerificationError>(),
                entity.as_ref()
            );
            assert!(matches!(
                error.downcast_ref::<RabbitMqQueueIngestorError>(),
                Some(RabbitMqQueueIngestorError::Consume { queue }) if queue == "orders"
            ));
            let answer =
                BrokerAnswer::beneath(&error).assured("the broker's answer stays the typed cause");
            assert_eq!((answer.code(), answer.text()), (code, text));
            assert!(ingestor.needs_resume());
            broker.every_connection_ended().await;
        }
    }

    /// A consumer reads the deliveries the broker sends and settles each on the channel it arrived
    /// on, once: an acknowledgement for a delivery the graph took, and a negative acknowledgement
    /// that requeues one it refused. Under `NO ACK` the broker settled each delivery when it sent
    /// it, so the consumer writes nothing back.
    #[nervix_primitives::test]
    async fn a_consumer_settles_each_delivery_it_read_on_its_channel_as_its_mode_declares() {
        let resolver = LiteralAddressResolver::load().await;
        let prefetch = NonZeroU16::new(2).assured("two is not zero");
        let taken = basic::Ack {
            delivery_tag: 1,
            multiple: false,
        };
        let requeued = basic::Nack {
            delivery_tag: 2,
            multiple: false,
            requeue: true,
        };
        for (mode, acknowledged, rejected) in [
            (
                RabbitMqConsumerMode::Ack { prefetch },
                vec![taken],
                vec![requeued],
            ),
            (
                RabbitMqConsumerMode::no_ack(&[]).expect("the declared default is a window"),
                Vec::new(),
                Vec::new(),
            ),
        ] {
            let script = Script {
                deliveries: &[b"first", b"second"],
                ..Script::ACCEPTING
            };
            let broker = StandInBroker::start(vec![script]).await;
            let host = nervix_connector_fake::FakeIngestorHost::default()
                .with_dns(resolver.dns.clone())
                .host();
            let plan = RabbitMqQueueIngestorPlan::new(
                limited_to(broker.client(), MAX_MESSAGE_SIZE),
                RabbitMqQueueName::parse("orders").assured("a fixed queue name is valid"),
                "orders".to_string(),
                mode,
            );
            let mut ingestor = RabbitMqQueueIngestor::open(plan, &host, 0)
                .await
                .assured("opening a RabbitMQ ingestor connects nothing");
            let resumed = ingestor.resume(&host).await;
            assert!(matches!(resumed, Ok(IngestorResume::Ready)), "{mode:?}");

            let request = IngestorBatchRequest {
                max_messages: NonZeroUsize::new(2).assured("two is not zero"),
                batch_timeout: Some(Duration::from_secs(30)),
            };
            let read = ingestor
                .next_batch(&host, request, &IngestorReadCancellation::new())
                .await;
            let Ok(IngestorBatch::Messages(messages)) = read else {
                panic!("the consumer reads both deliveries in one batch: {mode:?}");
            };
            let [first, second] = messages.as_slice() else {
                panic!("the broker delivered two messages: {mode:?}");
            };
            assert_eq!(
                (first.payload(), second.payload()),
                (b"first".as_slice(), b"second".as_slice())
            );
            ingestor
                .acknowledge(std::slice::from_ref(first.position()))
                .await
                .assured("the channel takes the acknowledgement");
            ingestor
                .reject(std::slice::from_ref(second.position()))
                .await
                .assured("the channel takes the requeue");
            ingestor
                .close()
                .await
                .assured("closing an ingestor drops its consumer");
            drop(messages);
            drop(ingestor);

            let served = broker.every_connection_ended().await;
            assert_eq!(served.acknowledged, acknowledged, "{mode:?}");
            assert_eq!(served.rejected, rejected, "{mode:?}");
        }
    }

    /// A delivery whose body is larger than the client's `max_message_size` never reaches the host.
    /// The consumer reads it past, the deliveries before it reach the host first, and the
    /// ingestor's next read settles it and hands the host its rejection, naming the queue and both
    /// sizes. In an acknowledged mode it is rejected without requeue, so the broker never delivers
    /// it again; under `NO ACK` the broker already removed it. The delivery after it arrives as
    /// usual.
    #[nervix_primitives::test]
    async fn a_delivery_above_the_client_limit_is_settled_for_good_reported_and_read_past() {
        let resolver = LiteralAddressResolver::load().await;
        let prefetch = NonZeroU16::new(4).assured("four is not zero");
        // The second body, 21 bytes, is larger than the client's limit of 8.
        const DELIVERED: &[&[u8]] = &[b"first", b"a body past the limit", b"after"];
        let refused = basic::Reject {
            delivery_tag: 2,
            requeue: false,
        };
        for (mode, acknowledged, refusals) in [
            (
                RabbitMqConsumerMode::Ack { prefetch },
                vec![1, 3],
                vec![refused],
            ),
            (
                RabbitMqConsumerMode::no_ack(&[]).expect("the declared default is a window"),
                Vec::new(),
                Vec::new(),
            ),
        ] {
            let script = Script {
                deliveries: DELIVERED,
                ..Script::ACCEPTING
            };
            let broker = StandInBroker::start(vec![script]).await;
            let host = nervix_connector_fake::FakeIngestorHost::default()
                .with_dns(resolver.dns.clone())
                .host();
            let plan = RabbitMqQueueIngestorPlan::new(
                limited_to(broker.client(), 8),
                RabbitMqQueueName::parse("orders").assured("a fixed queue name is valid"),
                "orders".to_string(),
                mode,
            );
            let mut ingestor = RabbitMqQueueIngestor::open(plan, &host, 0)
                .await
                .assured("opening a RabbitMQ ingestor connects nothing");
            let resumed = ingestor.resume(&host).await;
            assert!(matches!(resumed, Ok(IngestorResume::Ready)), "{mode:?}");
            let request = IngestorBatchRequest {
                max_messages: NonZeroUsize::new(4).assured("four is not zero"),
                batch_timeout: Some(Duration::from_secs(30)),
            };
            let cancellation = IngestorReadCancellation::new();

            let Ok(IngestorBatch::Messages(before)) =
                ingestor.next_batch(&host, request, &cancellation).await
            else {
                panic!("the delivery before the oversized one is read first: {mode:?}");
            };
            assert_eq!(
                before
                    .iter()
                    .map(IngestorMessage::payload)
                    .collect::<Vec<_>>(),
                [b"first".as_slice()],
                "{mode:?}"
            );
            let Ok(IngestorBatch::OversizedRejection(rejection)) =
                ingestor.next_batch(&host, request, &cancellation).await
            else {
                panic!("the oversized delivery is settled and reported next: {mode:?}");
            };
            assert_eq!(
                *rejection.current_context(),
                IngestorError::Oversized {
                    connector: RABBITMQ
                }
            );
            assert_eq!(
                rejection.current_context().outcome(),
                ConnectorOutcome::RecordRejection
            );
            assert!(
                matches!(
                    rejection.downcast_ref::<RabbitMqQueueIngestorError>(),
                    Some(RabbitMqQueueIngestorError::OversizedDelivery { queue, bytes: 21, limit })
                        if queue == "orders" && limit.get() == 8
                ),
                "{rejection:?}"
            );
            assert!(
                format!("{rejection:#}").contains(
                    "delivery from queue 'orders' has a body of 21 bytes, larger than the \
                     client's max_message_size of 8 bytes"
                ),
                "{rejection:#}"
            );
            // One message, so the read returns at once rather than at the batch timeout.
            let last = IngestorBatchRequest {
                max_messages: NonZeroUsize::MIN,
                ..request
            };
            let Ok(IngestorBatch::Messages(after)) =
                ingestor.next_batch(&host, last, &cancellation).await
            else {
                panic!("the delivery after the oversized one arrives as usual: {mode:?}");
            };
            assert_eq!(
                after
                    .iter()
                    .map(IngestorMessage::payload)
                    .collect::<Vec<_>>(),
                [b"after".as_slice()],
                "{mode:?}"
            );
            let positions = before
                .iter()
                .chain(&after)
                .map(|message| message.position().clone())
                .collect::<Vec<_>>();
            ingestor
                .acknowledge(&positions)
                .await
                .assured("the channel takes the acknowledgements");
            ingestor
                .close()
                .await
                .assured("closing an ingestor drops its consumer");
            drop((before, after, ingestor));

            let served = broker.every_connection_ended().await;
            assert_eq!(
                served
                    .acknowledged
                    .iter()
                    .map(|ack| ack.delivery_tag)
                    .collect::<Vec<_>>(),
                acknowledged,
                "{mode:?}"
            );
            assert_eq!(served.refused, refusals, "{mode:?}");
            assert!(served.rejected.is_empty(), "nothing is requeued: {mode:?}");
        }
    }

    /// A refused delivery whose acker can no longer settle it, because it was already used or its
    /// channel closed, fails the refusal, so the read fails and the instance reconnects; the broker,
    /// which still holds the delivery unacknowledged, delivers it again to be refused once more.
    /// Under `NO ACK` the broker settled the delivery when it sent it, so nothing is written.
    #[nervix_primitives::test]
    async fn a_refusal_that_cannot_be_settled_fails_and_an_automatic_one_settles_nothing() {
        let host = nervix_connector_fake::FakeIngestorHost::default().host();
        let refused = || {
            OversizedDelivery::mock(
                2,
                "".into(),
                "orders".into(),
                false,
                21,
                NonZeroUsize::new(8).assured("eight is not zero"),
            )
        };

        let acknowledged = ingestor_on(Vec::new(), &host).await;
        let settled_before = refused();
        assert!(
            settled_before
                .acker
                .reject(BasicRejectOptions { requeue: false })
                .await
                .assured("a mocked acker settles once"),
        );
        let Err(failure) = acknowledged.refuse(settled_before).await else {
            panic!("an acker that cannot settle the delivery fails the refusal");
        };
        assert!(matches!(
            failure.current_context(),
            RabbitMqQueueIngestorError::RejectOversized
        ));
        assert!(
            failure.frames().any(|frame| matches!(
                frame.downcast_ref::<RabbitMqQueueIngestorError>(),
                Some(RabbitMqQueueIngestorError::DeliverySettled)
            )),
            "{failure:?}"
        );

        let plan = RabbitMqQueueIngestorPlan::new(
            limited_to(Vec::new(), MAX_MESSAGE_SIZE),
            RabbitMqQueueName::parse("orders").assured("a fixed queue name is valid"),
            "orders".to_string(),
            RabbitMqConsumerMode::no_ack(&[]).expect("the declared default is a window"),
        );
        let automatic = RabbitMqQueueIngestor::open(plan, &host, 0)
            .await
            .assured("opening a RabbitMQ ingestor connects nothing");
        let untouched = refused();
        let batch = automatic
            .refuse(untouched.clone())
            .await
            .assured("an automatic delivery needs no settlement");
        assert!(matches!(batch, IngestorBatch::OversizedRejection(_)));
        assert!(
            untouched.acker.usable(),
            "an automatic delivery has no rejection to send"
        );
    }

    /// Every `max_message_size` the vocabulary's declaration accepts for a queue ingestor, written
    /// as plain decimal digits from one byte to the largest count it admits, leading zeroes
    /// included, opens the ingestor with exactly that limit. The one count it refuses, zero, the
    /// ingestor refuses too.
    #[test]
    fn bolero_an_ingestor_opens_with_exactly_the_max_message_size_its_declaration_accepts() {
        let schema = nervix_models::ClientDeclaration::of(crate::CONNECTOR)
            .assured("the RabbitMQ connector declares its configured client")
            .config;
        let queue_ingestor =
            nervix_models::ClientConfigEntity::Ingestor(RabbitMqQueueIngestor::KIND);
        bolero::check!()
            .with_iterations(256)
            .with_max_len(16)
            .with_type::<(u64, u8)>()
            .for_each(|&(count, zeroes)| {
                let value = format!("{}{count}", "0".repeat(usize::from(zeroes % 4)));
                let config = vec![
                    ClientConfigEntry {
                        key: "addr".to_string(),
                        value: "amqp://guest:guest@127.0.0.1:5672/%2f".to_string(),
                    },
                    ClientConfigEntry {
                        key: MAX_MESSAGE_SIZE_KEY.name.to_string(),
                        value: value.clone(),
                    },
                ];
                let declared = schema.validate(&config).is_ok()
                    && schema
                        .validate_entity_requirements(&config, queue_ingestor)
                        .is_ok();
                assert_eq!(declared, count != 0, "{value}");
                let plan = RabbitMqQueueIngestorPlan::new(
                    config,
                    RabbitMqQueueName::parse("orders").assured("a fixed queue name is valid"),
                    "orders".to_string(),
                    RabbitMqConsumerMode::Ack {
                        prefetch: NonZeroU16::MIN,
                    },
                );
                match plan.max_message_size() {
                    Ok(limit) => {
                        assert!(
                            declared,
                            "{value} opens although it is refused before commit"
                        );
                        assert_eq!(u64::try_from(limit.get()).ok(), Some(count), "{value}");
                    }
                    Err(error) => {
                        assert!(!declared, "{value} is accepted before commit: {error:?}");
                        assert!(
                            matches!(
                                error.downcast_ref::<RabbitMqQueueIngestorError>(),
                                Some(RabbitMqQueueIngestorError::MaxMessageSize { value: refused })
                                    if *refused == value
                            ),
                            "{error:?}"
                        );
                    }
                }
            });
    }

    /// A queue ingestor needs its client's `max_message_size` to start its consumer. Without it,
    /// or with a value no node can hold, opening it is a misconfiguration that names the key.
    #[nervix_primitives::test]
    async fn an_ingestor_without_a_usable_max_message_size_is_misconfigured() {
        let host = nervix_connector_fake::FakeIngestorHost::default().host();
        let address = ClientConfigEntry {
            key: "addr".to_string(),
            value: "amqp://guest:guest@127.0.0.1:5672/%2f".to_string(),
        };
        for (config, invalid) in [
            (vec![address.clone()], None),
            (
                vec![
                    address.clone(),
                    ClientConfigEntry {
                        key: MAX_MESSAGE_SIZE_KEY.name.to_string(),
                        value: "0".to_string(),
                    },
                ],
                Some("0"),
            ),
        ] {
            let plan = RabbitMqQueueIngestorPlan::new(
                config,
                RabbitMqQueueName::parse("orders").assured("a fixed queue name is valid"),
                "orders".to_string(),
                RabbitMqConsumerMode::Ack {
                    prefetch: NonZeroU16::MIN,
                },
            );
            let Err(error) = RabbitMqQueueIngestor::open(plan, &host, 0).await else {
                panic!("an ingestor needs a usable max_message_size: {invalid:?}");
            };
            assert_eq!(
                *error.current_context(),
                IngestorError::Misconfigured {
                    connector: RABBITMQ
                }
            );
            assert!(
                format!("{error:#}").contains("max_message_size"),
                "{error:#}"
            );
            assert_eq!(
                error.downcast_ref::<RabbitMqQueueIngestorError>().and_then(
                    |failure| match failure {
                        RabbitMqQueueIngestorError::MaxMessageSize { value } => {
                            Some(value.as_str())
                        }
                        _ => None,
                    }
                ),
                invalid
            );
        }
    }

    /// A connection lost after its deliveries hands those deliveries to the host first. The next
    /// read reports the loss as a failed read and lets the consumer go, so the instance takes the
    /// broker up again on its retry cadence.
    #[nervix_primitives::test]
    async fn a_lost_connection_fails_the_read_after_its_deliveries_and_needs_a_resume() {
        let resolver = LiteralAddressResolver::load().await;
        let script = Script {
            deliveries: &[b"first", b"second"],
            hang_up_after_deliveries: true,
            ..Script::ACCEPTING
        };
        let broker = StandInBroker::start(vec![script]).await;
        let host = nervix_connector_fake::FakeIngestorHost::default()
            .with_dns(resolver.dns.clone())
            .host();
        let mut ingestor = ingestor_on(broker.client(), &host).await;
        let resumed = ingestor.resume(&host).await;
        assert!(matches!(resumed, Ok(IngestorResume::Ready)));
        let request = IngestorBatchRequest {
            max_messages: NonZeroUsize::new(4).assured("four is not zero"),
            batch_timeout: Some(Duration::from_secs(30)),
        };
        let cancellation = IngestorReadCancellation::new();

        let Ok(IngestorBatch::Messages(delivered)) =
            ingestor.next_batch(&host, request, &cancellation).await
        else {
            panic!("the deliveries the broker sent before it hung up reach the host first");
        };
        assert_eq!(
            delivered
                .iter()
                .map(IngestorMessage::payload)
                .collect::<Vec<_>>(),
            [b"first".as_slice(), b"second".as_slice()]
        );
        let Err(failure) = ingestor.next_batch(&host, request, &cancellation).await else {
            panic!("the lost connection fails the next read");
        };
        assert_eq!(
            *failure.current_context(),
            IngestorError::Read {
                connector: RABBITMQ
            }
        );
        assert!(ingestor.needs_resume(), "the instance lets its consumer go");
        drop(delivered);
        broker.every_connection_ended().await;
    }

    /// A login the broker refuses needs the operator. A virtual host it does not have, and every
    /// other answer the vocabulary declares nothing for, is tried again like an outage.
    #[nervix_primitives::test]
    async fn a_session_the_broker_refuses_is_classified_by_its_declared_outcome() {
        let resolver = LiteralAddressResolver::load().await;
        for (script, code, expected) in [
            (
                Script::login(Step::Refuse {
                    code: 403,
                    text: "ACCESS_REFUSED - Login was refused using authentication mechanism PLAIN",
                }),
                403,
                IngestorError::Misconfigured {
                    connector: RABBITMQ,
                },
            ),
            (
                Script::login(Step::Refuse {
                    code: 530,
                    text: "NOT_ALLOWED - vhost orders not found",
                }),
                530,
                IngestorError::Resume {
                    connector: RABBITMQ,
                },
            ),
            (
                Script::channel(Step::Refuse {
                    code: 504,
                    text: "CHANNEL_ERROR - the channel could not be opened",
                }),
                504,
                IngestorError::Resume {
                    connector: RABBITMQ,
                },
            ),
        ] {
            let broker = StandInBroker::start(vec![script]).await;
            let host = nervix_connector_fake::FakeIngestorHost::default()
                .with_dns(resolver.dns.clone())
                .host();
            let mut ingestor = ingestor_on(broker.client(), &host).await;

            let error = ingestor
                .resume(&host)
                .await
                .expect_err("a broker that refuses the session fails the resume");

            assert_eq!(*error.current_context(), expected, "{code}");
            let answer =
                BrokerAnswer::beneath(&error).assured("the broker's answer stays the typed cause");
            assert_eq!(answer.code(), code);
            assert!(error.downcast_ref::<EntityVerificationError>().is_none());
            assert!(ingestor.needs_resume());
            broker.every_connection_ended().await;
        }
    }

    /// Every operation of a running consumer reads the broker's answer the same way, and a failure
    /// the broker did not answer stays the operation's own.
    #[test]
    fn a_failed_operation_is_a_misconfiguration_only_where_the_brokers_answer_declares_one() {
        let closed = |code: u16| {
            let close = AMQPError::from_id(code, "the broker's reply text".into())
                .assured("AMQP defines an error for the code");
            lapin::Error::from(ErrorKind::ProtocolError(close))
        };
        let lost = || {
            lapin::Error::from(ErrorKind::InvalidChannelState(
                ChannelState::Closed,
                "basic.ack",
            ))
        };
        for (source, misconfigured) in [
            (closed(403), true),
            (closed(404), true),
            (closed(406), false),
            (closed(320), false),
            (lost(), false),
        ] {
            let operation = IngestorError::Acknowledge {
                connector: RABBITMQ,
            };
            let described = source.to_string();
            // The broker's answer is the typed cause where it answered, as on every other path of
            // the crate, and the driver's own error where none did.
            let answered = BrokerAnswer::of(&source);
            let failure =
                BrokerAnswer::cause_beneath(source, RabbitMqQueueIngestorError::Acknowledge);
            match &answered {
                Some(answer) => {
                    assert_eq!(failure.downcast_ref::<BrokerAnswer>(), Some(answer));
                    assert!(failure.downcast_ref::<lapin::Error>().is_none());
                }
                None => {
                    assert_eq!(failure.downcast_ref::<lapin::Error>(), Some(&lost()));
                    assert!(BrokerAnswer::beneath(&failure).is_none());
                }
            }
            let error = RabbitMqQueueIngestorError::beneath_operation(failure, operation);
            let expected = if misconfigured {
                IngestorError::Misconfigured {
                    connector: RABBITMQ,
                }
            } else {
                operation
            };
            assert_eq!(*error.current_context(), expected, "{described}");
            assert!(matches!(
                error.downcast_ref::<RabbitMqQueueIngestorError>(),
                Some(RabbitMqQueueIngestorError::Acknowledge)
            ));
        }
    }

    #[nervix_primitives::test]
    async fn an_ingestor_on_a_node_without_its_resolver_fails_its_resume_and_names_the_resolver() {
        let plan = RabbitMqQueueIngestorPlan::new(
            limited_to(
                vec![ClientConfigEntry {
                    key: "addr".to_string(),
                    value: "amqp://guest:guest@127.0.0.1:5672/%2f".to_string(),
                }],
                MAX_MESSAGE_SIZE,
            ),
            RabbitMqQueueName::parse("orders").expect("a fixed queue name is valid"),
            "orders".to_string(),
            RabbitMqConsumerMode::Ack {
                prefetch: NonZeroU16::MIN,
            },
        );
        let host = nervix_connector_fake::FakeIngestorHost::default().host();
        let mut ingestor = RabbitMqQueueIngestor::open(plan, &host, 0)
            .await
            .expect("opening a RabbitMQ ingestor connects nothing and takes nothing from its node");

        let error = ingestor
            .resume(&host)
            .await
            .expect_err("an ingestor that dials its broker by name needs its node's resolver");

        assert_eq!(
            *error.current_context(),
            IngestorError::Resume {
                connector: RABBITMQ
            }
        );
        assert_eq!(
            error.downcast_ref::<nervix_connector::HostServiceError>(),
            Some(&nervix_connector::HostServiceError::DnsNotInstalled)
        );
        assert!(
            error.downcast_ref::<RabbitMqQueueIngestorError>().is_none(),
            "the node refused its resolver before the ingestor read its client or dialled: \
             {error:?}"
        );
        assert!(ingestor.needs_resume());
    }

    #[test]
    fn a_no_ack_consumer_buffers_what_its_client_sets_and_eight_where_it_sets_nothing() {
        let window = |config: &[ClientConfigEntry]| {
            RabbitMqConsumerMode::no_ack(config)
                .expect("a positive count is a window")
                .consumer_buffer()
        };
        assert_eq!(window(&[]), NonZeroUsize::new(8));
        let configured = [ClientConfigEntry {
            key: NO_ACK_BUFFER_MESSAGES.name.to_string(),
            value: "3".to_string(),
        }];
        assert_eq!(window(&configured), NonZeroUsize::new(3));
        let prefetch = NonZeroU16::new(4).expect("four is positive");
        assert_eq!(
            RabbitMqConsumerMode::Ack { prefetch }.consumer_buffer(),
            None,
            "the broker's prefetch window bounds an acknowledging consumer"
        );
    }

    #[test]
    fn a_no_ack_window_that_counts_no_delivery_is_refused_naming_its_value() {
        let configured = [ClientConfigEntry {
            key: NO_ACK_BUFFER_MESSAGES.name.to_string(),
            value: "0".to_string(),
        }];
        let error = RabbitMqConsumerMode::no_ack(&configured)
            .expect_err("a window of no delivery holds nothing back");
        assert!(
            matches!(
                error.current_context(),
                RabbitMqQueueIngestorError::NoAckBuffer { value } if value == "0"
            ),
            "{error:?}"
        );
    }

    #[nervix_primitives::test]
    async fn automatic_consumption_never_uses_a_deliveries_transport_acknowledgement() {
        let plan = RabbitMqQueueIngestorPlan::new(
            limited_to(Vec::new(), MAX_MESSAGE_SIZE),
            RabbitMqQueueName::parse("orders").expect("a fixed queue name is valid"),
            "orders".into(),
            RabbitMqConsumerMode::no_ack(&[]).expect("the declared default is a window"),
        );
        // Opening, acknowledging and rejecting take nothing from the node.
        let host = nervix_connector_fake::FakeIngestorHost::default().host();
        let mut ingestor = RabbitMqQueueIngestor::open(plan, &host, 0)
            .await
            .expect("opening connects nothing");
        let delivery = Delivery::mock(1, "".into(), "orders".into(), false, vec![1]);
        let position = RabbitMqQueueIngestorPosition {
            acker: delivery.acker,
        };
        ingestor
            .acknowledge(std::slice::from_ref(&position))
            .await
            .expect("an automatic delivery has no acknowledgement to send");
        ingestor
            .reject(std::slice::from_ref(&position))
            .await
            .expect("an automatic delivery has no rejection to send");
        assert!(
            position.acker.usable(),
            "neither host operation may consume the AMQP acker"
        );
    }

    #[test]
    fn header_values_render_scalars_and_collections_as_strings() {
        assert_eq!(
            RabbitMqDeliveryHeaders::header_value(&AMQPValue::LongInt(-7)),
            "-7"
        );
        assert_eq!(
            RabbitMqDeliveryHeaders::header_value(&AMQPValue::LongString("v".into())),
            "v"
        );
        assert_eq!(
            RabbitMqDeliveryHeaders::header_value(&AMQPValue::FieldArray(
                vec![AMQPValue::Boolean(true), AMQPValue::ShortString("x".into())].into()
            )),
            "true,x"
        );
        assert_eq!(RabbitMqDeliveryHeaders::header_value(&AMQPValue::Void), "");
    }

    /// Both RabbitMQ QUEUE sides declare sorted by name with exact names: the AMQP field table a
    /// emitter writes keeps one value per name, the last one written, and a reader of the published
    /// message visits the names in ascending byte order, names that differ in letter case staying
    /// two names.
    #[test]
    fn written_headers_read_back_one_value_per_name_in_ascending_name_order() {
        let mut written = Vec::new();
        for (name, value) in [
            ("trace", "a"),
            ("Tenant", "x"),
            ("trace", "b"),
            ("tenant", "y"),
        ] {
            written.push((name.to_string(), value.to_string()));
        }
        let mut delivery = Delivery::mock(0, "".into(), "orders".into(), false, Vec::new());
        delivery.properties = crate::publisher::RabbitMqChannel::properties(&written);
        let headers = RabbitMqDeliveryHeaders { delivery };
        let mut visited = Vec::new();
        headers.visit(&mut |name, value| visited.push(format!("{name}={value}")));
        assert_eq!(visited, ["Tenant=x", "tenant=y", "trace=b"]);
    }

    /// Both `close()` and `suspend()` send AMQP `Connection.Close` and wait for the broker's
    /// `Connection.Close-Ok` before returning, so RabbitMQ has removed the consumer and requeued
    /// unacknowledged deliveries before Nervix reports the ingestor stopped or suspended.
    #[nervix_primitives::test]
    async fn close_and_suspend_wait_for_amqp_connection_close_confirmation() {
        let resolver = LiteralAddressResolver::load().await;
        for close_in_place in [true, false] {
            let script = Script {
                deliveries: &[b"unconfirmed"],
                hold_close_ok: true,
                ..Script::ACCEPTING
            };
            let broker = StandInBroker::start(vec![script]).await;
            let host = nervix_connector_fake::FakeIngestorHost::default()
                .with_dns(resolver.dns.clone())
                .host();
            let mut ingestor = ingestor_on(broker.client(), &host).await;
            let resumed = ingestor.resume(&host).await;
            assert!(matches!(resumed, Ok(IngestorResume::Ready)));
            let request = IngestorBatchRequest {
                max_messages: NonZeroUsize::MIN,
                batch_timeout: None,
            };
            let cancellation = IngestorReadCancellation::new();
            let Ok(IngestorBatch::Messages(delivered)) =
                ingestor.next_batch(&host, request, &cancellation).await
            else {
                panic!("the consumer delivers the unconfirmed message");
            };
            assert_eq!(delivered.len(), 1);

            let closing = nervix_primitives::task::spawn(async move {
                if close_in_place {
                    ingestor.close().await.expect("close succeeds");
                } else {
                    ingestor.suspend().await.expect("suspend succeeds");
                }
                ingestor
            });
            broker.wait_for_close_request().await;
            for _ in 0..16 {
                nervix_primitives::task::yield_now().await;
            }
            assert!(
                !closing.is_finished(),
                "close_in_place={close_in_place}: must wait for AMQP Connection.Close-Ok before \
                 returning"
            );
            broker.release_close_ok();
            let mut ingestor = closing.await.expect("closing task did not panic");
            assert!(
                ingestor.needs_resume(),
                "closing or suspending releases the consumer"
            );
            drop(delivered);
            let served = broker.every_connection_ended().await;
            assert_eq!(served.close_requests, 1);
            assert!(served.acknowledged.is_empty());
            assert!(served.rejected.is_empty());
        }
    }

    /// When a silent broker ignores `Connection.Close`, both `close()` and `suspend()` bound the
    /// wait by the client's `connect_timeout_ms` and shut down the socket so Lapin's IO loop ends.
    #[nervix_primitives::test]
    async fn close_and_suspend_bound_wait_when_broker_ignores_connection_close() {
        let resolver = LiteralAddressResolver::load().await;
        for close_in_place in [true, false] {
            let script = Script {
                deliveries: &[b"unconfirmed"],
                close: Step::Ignore,
                ..Script::ACCEPTING
            };
            let broker = StandInBroker::start(vec![script]).await;
            let mut config = broker.client();
            config.push(ClientConfigEntry {
                key: "connect_timeout_ms".to_string(),
                value: "100".to_string(),
            });
            let host = nervix_connector_fake::FakeIngestorHost::default()
                .with_dns(resolver.dns.clone())
                .host();
            let mut ingestor = ingestor_on(config, &host).await;
            let resumed = ingestor.resume(&host).await;
            assert!(matches!(resumed, Ok(IngestorResume::Ready)));
            let request = IngestorBatchRequest {
                max_messages: NonZeroUsize::MIN,
                batch_timeout: None,
            };
            let cancellation = IngestorReadCancellation::new();
            let Ok(IngestorBatch::Messages(delivered)) =
                ingestor.next_batch(&host, request, &cancellation).await
            else {
                panic!("the consumer delivers the unconfirmed message");
            };
            assert_eq!(delivered.len(), 1);

            let closing = nervix_primitives::task::spawn(async move {
                if close_in_place {
                    ingestor
                        .close()
                        .await
                        .expect("close returns after fallback");
                } else {
                    ingestor
                        .suspend()
                        .await
                        .expect("suspend returns after fallback");
                }
                ingestor
            });
            broker.left_unanswered().await;
            let mut ingestor = nervix_primitives::time::timeout(Duration::from_secs(5), closing)
                .await
                .expect("close/suspend must bound the wait for Connection.Close-Ok")
                .expect("closing task did not panic");
            assert!(ingestor.needs_resume());
            drop(delivered);
            let served = broker.every_connection_ended().await;
            assert_eq!(served.close_requests, 1);
        }
    }

    /// Returning excess deliveries on `RATE LIMIT … PAUSE` cancels the consumer first so the
    /// broker does not push requeued deliveries straight back, drains any unread deliveries
    /// already buffered in Lapin and requeues them with the returned suffix, leaves the AMQP
    /// channel and connection open so already-accepted deliveries are acknowledged on the same
    /// channel, and reopens `basic.consume` on that channel when the next read begins.
    #[nervix_primitives::test]
    async fn returning_positions_cancels_consumer_requeues_returned_and_unread_and_keeps_channel_open()
     {
        let resolver = LiteralAddressResolver::load().await;
        let script = Script {
            deliveries: &[b"m1", b"m2", b"m3", b"m4"],
            reopen_deliveries: &[b"m2", b"m3", b"m4"],
            ..Script::ACCEPTING
        };
        let broker = StandInBroker::start(vec![script]).await;
        let host = nervix_connector_fake::FakeIngestorHost::default()
            .with_dns(resolver.dns.clone())
            .host();
        let plan = RabbitMqQueueIngestorPlan::new(
            limited_to(broker.client(), MAX_MESSAGE_SIZE),
            RabbitMqQueueName::parse("orders").assured("a fixed queue name is valid"),
            "orders".to_string(),
            RabbitMqConsumerMode::Ack {
                prefetch: NonZeroU16::new(4).assured("four is not zero"),
            },
        );
        let mut ingestor = RabbitMqQueueIngestor::open(plan, &host, 0)
            .await
            .assured("opening connects nothing");
        let resumed = ingestor.resume(&host).await;
        assert!(matches!(resumed, Ok(IngestorResume::Ready)));
        let cancellation = IngestorReadCancellation::new();

        // Read 3 of the 4 delivered messages so delivery 4 remains unread in Lapin's queue.
        let Ok(IngestorBatch::Messages(batch)) = ingestor
            .next_batch(
                &host,
                IngestorBatchRequest {
                    max_messages: NonZeroUsize::new(3).assured("three is not zero"),
                    batch_timeout: Some(Duration::from_secs(30)),
                },
                &cancellation,
            )
            .await
        else {
            panic!("the first read delivers three messages");
        };
        assert_eq!(batch.len(), 3);
        let accepted = batch[0].position().clone();
        let returned = vec![batch[1].position().clone(), batch[2].position().clone()];
        drop(batch);

        // Return deliveries 2 and 3 while delivery 1 is still in flight in the graph.
        ingestor
            .return_positions(&returned)
            .await
            .assured("returning positions cancels the consumer and requeues suffix plus unread");
        assert!(
            !ingestor.needs_resume(),
            "pausing keeps the AMQP connection and channel open"
        );

        // Delivery 1 finishes in the graph and acknowledges on the same open channel.
        ingestor
            .acknowledge(std::slice::from_ref(&accepted))
            .await
            .assured("accepted delivery still settles on the open channel after basic.cancel");

        // After the pause, the next read reopens the consumer on the existing channel.
        let Ok(IngestorBatch::Messages(redelivered)) = ingestor
            .next_batch(
                &host,
                IngestorBatchRequest {
                    max_messages: NonZeroUsize::new(3).assured("three is not zero"),
                    batch_timeout: Some(Duration::from_secs(30)),
                },
                &cancellation,
            )
            .await
        else {
            panic!("reopening after a pause reads the redelivered messages");
        };
        assert_eq!(
            redelivered
                .iter()
                .map(IngestorMessage::payload)
                .collect::<Vec<_>>(),
            [b"m2".as_slice(), b"m3".as_slice(), b"m4".as_slice()]
        );
        let redelivered_positions: Vec<_> = redelivered
            .iter()
            .map(|message| message.position().clone())
            .collect();
        ingestor
            .acknowledge(&redelivered_positions)
            .await
            .assured("redelivered messages acknowledge on the reopened consumer's channel");
        ingestor.close().await.assured("closing ends the session");
        drop((redelivered, ingestor));

        let served = broker.every_connection_ended().await;
        assert_eq!(
            served.qos_requests, 1,
            "reopen reuses the single connection"
        );
        assert_eq!(served.consume_requests, 2);
        assert_eq!(served.cancel_requests.len(), 1);
        assert_eq!(
            served.events,
            vec![
                ServedEvent::Consume,
                ServedEvent::Cancel,
                ServedEvent::Nack {
                    delivery_tag: 2,
                    requeue: true,
                },
                ServedEvent::Nack {
                    delivery_tag: 3,
                    requeue: true,
                },
                ServedEvent::Nack {
                    delivery_tag: 4,
                    requeue: true,
                },
                ServedEvent::Ack { delivery_tag: 1 },
                ServedEvent::Consume,
                ServedEvent::Ack { delivery_tag: 5 },
                ServedEvent::Ack { delivery_tag: 6 },
                ServedEvent::Ack { delivery_tag: 7 },
            ]
        );
    }

    /// If the broker drops the connection while the consumer is paused, the next read fails on
    /// reopen, drops the dead session so `needs_resume()` becomes true, and a subsequent `resume()`
    /// reconnects and delivers the remaining messages.
    #[nervix_primitives::test]
    async fn reopening_after_broker_loss_during_pause_fails_read_and_reconnects() {
        let resolver = LiteralAddressResolver::load().await;
        let first_connection = Script {
            deliveries: &[b"m1", b"m2"],
            hang_up_after_nacks: Some(1),
            ..Script::ACCEPTING
        };
        let second_connection = Script {
            deliveries: &[b"m2"],
            ..Script::ACCEPTING
        };
        let broker = StandInBroker::start(vec![first_connection, second_connection]).await;
        let host = nervix_connector_fake::FakeIngestorHost::default()
            .with_dns(resolver.dns.clone())
            .host();
        let plan = RabbitMqQueueIngestorPlan::new(
            limited_to(broker.client(), MAX_MESSAGE_SIZE),
            RabbitMqQueueName::parse("orders").assured("a fixed queue name is valid"),
            "orders".to_string(),
            RabbitMqConsumerMode::Ack {
                prefetch: NonZeroU16::new(2).assured("two is not zero"),
            },
        );
        let mut ingestor = RabbitMqQueueIngestor::open(plan, &host, 0)
            .await
            .assured("opening connects nothing");
        assert!(matches!(
            ingestor.resume(&host).await,
            Ok(IngestorResume::Ready)
        ));
        let cancellation = IngestorReadCancellation::new();
        let Ok(IngestorBatch::Messages(batch)) = ingestor
            .next_batch(
                &host,
                IngestorBatchRequest {
                    max_messages: NonZeroUsize::new(2).assured("two is not zero"),
                    batch_timeout: Some(Duration::from_secs(30)),
                },
                &cancellation,
            )
            .await
        else {
            panic!("first read returns two messages");
        };
        let returned = vec![batch[1].position().clone()];
        drop(batch);

        ingestor
            .return_positions(&returned)
            .await
            .assured("return writes cancel and nack before the broker hangs up");

        // Give the broker loop a moment to close the TCP connection after observing the nack.
        let reopen_err = nervix_primitives::time::timeout(Duration::from_secs(5), async {
            loop {
                nervix_primitives::task::consume_budget().await;
                if let Err(error) = ingestor
                    .next_batch(
                        &host,
                        IngestorBatchRequest {
                            max_messages: NonZeroUsize::MIN,
                            batch_timeout: None,
                        },
                        &cancellation,
                    )
                    .await
                {
                    return error;
                }
            }
        })
        .await
        .assured("reopening on a closed connection reports a read failure");
        assert_eq!(
            *reopen_err.current_context(),
            IngestorError::Read {
                connector: RABBITMQ
            }
        );
        assert!(
            ingestor.needs_resume(),
            "failed reopen drops the dead session"
        );

        assert!(matches!(
            ingestor.resume(&host).await,
            Ok(IngestorResume::Ready)
        ));
        let Ok(IngestorBatch::Messages(recovered)) = ingestor
            .next_batch(
                &host,
                IngestorBatchRequest {
                    max_messages: NonZeroUsize::MIN,
                    batch_timeout: None,
                },
                &cancellation,
            )
            .await
        else {
            panic!("reconnected consumer reads the remaining message");
        };
        assert_eq!(recovered[0].payload(), b"m2");
        ingestor
            .acknowledge(std::slice::from_ref(recovered[0].position()))
            .await
            .assured("recovered message acknowledges");
        ingestor.close().await.assured("closing ends the session");
        drop((recovered, ingestor));

        let served = broker.every_connection_ended().await;
        assert_eq!(served.consume_requests, 2);
        assert_eq!(served.acknowledged.len(), 1);
    }

    /// `close()` and `suspend()` while the consumer is paused still send `Connection.Close` and
    /// await `Connection.Close-Ok` cleanly.
    #[nervix_primitives::test]
    async fn close_and_suspend_while_paused_close_the_connection_cleanly() {
        let resolver = LiteralAddressResolver::load().await;
        for close_in_place in [true, false] {
            let script = Script {
                deliveries: &[b"m1"],
                ..Script::ACCEPTING
            };
            let broker = StandInBroker::start(vec![script]).await;
            let host = nervix_connector_fake::FakeIngestorHost::default()
                .with_dns(resolver.dns.clone())
                .host();
            let mut ingestor = ingestor_on(broker.client(), &host).await;
            assert!(matches!(
                ingestor.resume(&host).await,
                Ok(IngestorResume::Ready)
            ));
            let cancellation = IngestorReadCancellation::new();
            let Ok(IngestorBatch::Messages(batch)) = ingestor
                .next_batch(
                    &host,
                    IngestorBatchRequest {
                        max_messages: NonZeroUsize::MIN,
                        batch_timeout: None,
                    },
                    &cancellation,
                )
                .await
            else {
                panic!("first read returns one message");
            };
            let returned = vec![batch[0].position().clone()];
            drop(batch);
            ingestor
                .return_positions(&returned)
                .await
                .assured("returning pauses the consumer");
            if close_in_place {
                ingestor
                    .close()
                    .await
                    .assured("close succeeds while paused");
            } else {
                ingestor
                    .suspend()
                    .await
                    .assured("suspend succeeds while paused");
            }
            assert!(ingestor.needs_resume());
            drop(ingestor);
            let served = broker.every_connection_ended().await;
            assert_eq!(served.cancel_requests.len(), 1);
            assert_eq!(served.close_requests, 1);
        }
    }

    /// If a silent broker ignores `Basic.Cancel`, `return_positions` bounds the wait by
    /// `connect_timeout_ms`, closes the session, and reports `IngestorError::Return`.
    #[nervix_primitives::test]
    async fn returning_positions_bounds_wait_when_broker_ignores_basic_cancel() {
        let resolver = LiteralAddressResolver::load().await;
        let script = Script {
            deliveries: &[b"m1"],
            cancel: Step::Ignore,
            close: Step::Ignore,
            ..Script::ACCEPTING
        };
        let broker = StandInBroker::start(vec![script]).await;
        let mut config = broker.client();
        config.push(ClientConfigEntry {
            key: "connect_timeout_ms".to_string(),
            value: "100".to_string(),
        });
        let host = nervix_connector_fake::FakeIngestorHost::default()
            .with_dns(resolver.dns.clone())
            .host();
        let mut ingestor = ingestor_on(config, &host).await;
        assert!(matches!(
            ingestor.resume(&host).await,
            Ok(IngestorResume::Ready)
        ));
        let cancellation = IngestorReadCancellation::new();
        let Ok(IngestorBatch::Messages(batch)) = ingestor
            .next_batch(
                &host,
                IngestorBatchRequest {
                    max_messages: NonZeroUsize::MIN,
                    batch_timeout: None,
                },
                &cancellation,
            )
            .await
        else {
            panic!("first read returns one message");
        };
        let returned = vec![batch[0].position().clone()];
        drop(batch);

        let error = nervix_primitives::time::timeout(
            Duration::from_secs(5),
            ingestor.return_positions(&returned),
        )
        .await
        .assured("return_positions bounds a silent basic.cancel")
        .expect_err("a timed-out basic.cancel fails return_positions");
        assert_eq!(
            *error.current_context(),
            IngestorError::Return {
                connector: RABBITMQ
            }
        );
        assert!(ingestor.needs_resume());
        drop(ingestor);
        let served = broker.every_connection_ended().await;
        assert_eq!(served.cancel_requests.len(), 1);
    }
}
