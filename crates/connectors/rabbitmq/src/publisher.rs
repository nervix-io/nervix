//! Publishing to a RabbitMQ broker, for every emitter entity.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The channel an emitter publishes through, which its queue or exchange has to be
//!   verified for first, where each message goes and under which routing key, AMQP headers on the
//!   messages it writes, mandatory publishing and the messages the broker returns, the publisher
//!   confirms it reads as a group through the contract's window and settles, the channel round trip
//!   that completes a `NO ACK` write and the client `timeout_ms` that bounds it, the broker's refusal
//!   of a message above its `max_message_size`, and what the broker's other answers mean for the
//!   emitter's setup.
//! - **Depends on.** The connector contract with its shared confirmation window, vocabulary values
//!   and the outcomes they declare, the crate's connection, answer and channel-closure owners, the
//!   node resolver, `error-stack`, `lapin`, and the primitives boundary's timers.
//! - **Must not know.** Runtime batches, relays, branches, schedules, registry state, or another
//!   connector implementation.
//!
//! # A destination before its first publish
//!
//! Resuming opens the connection and its channel and publishes nothing. The host verifies the
//! destination next: the `unverified` module looks the queue or the exchange up on that channel with
//! a passive declaration, and only a destination the broker found makes the channel the one the
//! emitter publishes through. A connection the emitter replaces is verified again the same way.
//!
//! # An answer about the setup
//!
//! The `answer` module reads what the broker closed a channel or a connection with against the
//! outcomes the RabbitMQ vocabulary declares. A login, a lookup or a publish it answers with a
//! declared misconfiguration fails the resume, the verification or the write as one, and the host
//! tries again after its longest wait, because only the operator repairs the setup. The broker takes
//! nothing of a publish it refuses that way, so the write's messages stay unresolved for the next
//! attempt. Every other close is an outage.
//!
//! # A message the broker refuses
//!
//! RabbitMQ's `max_message_size` is a broker setting that AMQP 0-9-1 never tells a client, so the
//! emitter cannot measure a message against it before writing. The broker refuses a larger body by
//! closing the channel the message arrived on, and it discards every message written on that
//! channel after the refused one. The `channel_closure` module reads the broker's reason for every
//! channel the emitter loses. When the reason is that refusal, the first message of the write the
//! broker had not answered whose body exceeds the limit it names is the one it refused: the emitter
//! rejects it, settles the messages before it, and writes the messages after it again on a new
//! channel of the same connection, which the refusal left open. A message the broker answered
//! first stays answered, and an unanswered message written before the refused one leaves the write
//! to the host's retry, because it may have reached its queue.
//!
//! The emitter does not remember the limit a refusal named, and checks no later message against it:
//! the broker's setting may change, and a message is rejected only on the broker's own answer.
//!
//! # A message the broker returns
//!
//! A queue emitter publishes to the default exchange under its queue's name, and an exchange
//! emitter to its exchange under the routing key the host evaluated for each record. A record whose
//! envelope carries `MANDATORY` is published mandatory, so the broker returns its message when no
//! binding routes it, instead of dropping it, and the emitter rejects the record. Under `ACK` the
//! return arrives ahead of the message's publisher confirm, but the driver can attach it to any
//! confirm. The confirmation owner attributes all returns across the bounded window before
//! reporting mandatory delivery or refilling it. Under `NO ACK` a return arrives ahead of the
//! broker's answer to the round trip that ends the write. The emitter drains the returns already
//! received even if that answer does not arrive. A return identifies a message by its exchange,
//! routing key, properties and body. The emitter assigns each return to the first matching
//! mandatory message in the window or write, in written order. An unmatched return fails the
//! write.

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

mod confirmation_window;
mod unverified;

use std::{cmp::Ordering, collections::VecDeque};

use error_stack::Report;
use lapin::{
    Confirmation, PublisherConfirm,
    message::BasicReturnMessage,
    options::{BasicPublishOptions, BasicQosOptions, ConfirmSelectOptions},
    types::{AMQPValue, FieldTable, MAX_SHORT_STRING_LENGTH, ShortString, ShortStringError},
};
use meticulous::OptionExt as _;
use nervix_connector::{
    AckConfirmation, BrokerPublishingMode, ClientConfigError, ClientConfigReader,
    ConfiguredDeadline, ConfirmationReply, ConfirmationWindow, ConfirmationWindowError,
    DeadlineElapsed, EmitterFinish, EmitterFinishResult, EmitterLifecycleError,
    EmitterLifecycleResult, EmitterOpenError, EmitterRecord, EmitterRecordId, EmitterResume,
    EmitterStartResult, EmitterWriteError, EmitterWriteResult, EntityVerification,
    MissingExternalEntity, PerRecordOutcome, RejectedEmitterMember,
};
use nervix_connector_rabbitmq_declarations::RabbitMqDeclarations;
use nervix_dns::DnsResolver;
use nervix_models::{
    ClientConfigEntry, ConnectorOutcome, EmitterEntityKind, ExternalErrorCode,
    RABBITMQ_REPLY_CODES, RabbitMqExchangeName, RabbitMqQueueName,
};
use nervix_primitives::time::timeout;
use thiserror::Error;
use unverified::{UnverifiedChannel, VerifiedChannel};

use crate::{
    RabbitMqExchangeEmitter, RabbitMqQueueEmitter,
    answer::BrokerAnswer,
    channel_closure::{ChannelClosure, ChannelClosures},
    connection::{PublishProgress, RabbitMqBroker, RabbitMqConnectError},
};

mod properties;
#[cfg(test)]
mod properties_tests;
#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod unconfirmed_tests;

/// An AMQP reply code as `error.external_code` holds it: its decimal value, such as `312` for
/// `NO_ROUTE`.
fn reply_code(code: u16) -> Option<ExternalErrorCode> {
    ExternalErrorCode::new(code.to_string())
}

/// The reply code the broker closed a channel with, as `error.external_code` holds it, where the
/// broker closed it rather than the connection failing.
fn closure_code(reason: &lapin::Error) -> Option<ExternalErrorCode> {
    let answer = BrokerAnswer::of(reason)?;
    answer.external_code()
}

/// Where a RabbitMQ emitter's messages go.
#[derive(Clone)]
pub(crate) enum RabbitMqDestination {
    /// The broker's default exchange, which routes a message to the queue its routing key names:
    /// this queue.
    Queue(RabbitMqQueueName),
    /// A declared exchange, which routes each message by the key the host evaluated for its record.
    Exchange(RabbitMqExchangeName),
}

impl RabbitMqDestination {
    /// The exchange a message is published to: the default exchange's empty name for a queue.
    fn exchange(&self) -> &str {
        match self {
            Self::Queue(_) => "",
            Self::Exchange(exchange) => exchange.as_str(),
        }
    }

    /// The entity this destination is, as its emitter declares it.
    fn kind(&self) -> EmitterEntityKind {
        match self {
            Self::Queue(_) => RabbitMqQueueEmitter::KIND,
            Self::Exchange(_) => RabbitMqExchangeEmitter::KIND,
        }
    }

    /// The entity the operator provisions for the emitter, as a lookup the broker answers names it:
    /// by its entity's phrase, such as `RABBITMQ QUEUE`, and its name.
    fn entity(&self) -> MissingExternalEntity {
        let name = match self {
            Self::Queue(queue) => queue.as_str(),
            Self::Exchange(exchange) => exchange.as_str(),
        };
        MissingExternalEntity {
            kind: self.kind().phrase(),
            name: name.to_string(),
        }
    }

    /// The entity a publish the broker answers as `NOT_FOUND` says it no longer has: the exchange the
    /// publish names. The default exchange a queue emitter publishes to always exists, and it drops
    /// or returns a message for a queue it no longer has.
    fn entity_missing_on_publish(&self) -> Option<MissingExternalEntity> {
        match self {
            Self::Queue(_) => None,
            Self::Exchange(_) => Some(self.entity()),
        }
    }

    /// `record` as the message its destination publishes: under its queue's name for the default
    /// exchange, or under the routing key the host evaluated for it for an exchange.
    #[expect(
        clippy::result_large_err,
        reason = "the success value is at least as large as the typed rejection, as asserted \
                  below; boxing the rejection would add an allocation without shrinking this \
                  Result"
    )]
    fn message(&self, record: EmitterRecord) -> Result<RabbitMqMessage, Unaddressed> {
        let key = match self {
            Self::Queue(queue) => queue.as_str(),
            Self::Exchange(_) => match record.envelope.routing_key.as_deref() {
                Some(key) => key,
                None => {
                    return Err(Unaddressed::Missing(
                        RabbitMqWriteError::MissingRoutingKey.report(),
                    ));
                }
            },
        };
        let key_bytes = key.len();
        match ShortString::try_new(key) {
            Ok(routing_key) => match RabbitMqMessage::properties(&record) {
                Ok(properties) => Ok(RabbitMqMessage {
                    record,
                    routing_key,
                    properties,
                }),
                // The connector refused the record itself and never wrote it, so no broker
                // answered it with a code.
                Err(error) => Err(Unaddressed::Rejected(
                    record.unrepresentable(format!("{error:#}")),
                )),
            },
            Err(source) => {
                let error = RabbitMqRecordError::RoutingKeyTooLong { key_bytes, source };
                Err(Unaddressed::Rejected(
                    record.unrepresentable(format!("{error:#}")),
                ))
            }
        }
    }
}

/// What one RabbitMQ emitter publishes through: its client entries, where its messages go and its
/// publishing mode.
pub(crate) struct RabbitMqPublisherConfig {
    pub(crate) config: Vec<ClientConfigEntry>,
    pub(crate) destination: RabbitMqDestination,
    pub(crate) mode: BrokerPublishingMode,
}

/// A retained publisher, including its prepared TLS broker and exact external destination.
pub(crate) struct RabbitMqPublisher {
    broker: RabbitMqBroker,
    destination: RabbitMqDestination,
    mode: BrokerPublishingMode,
    round_trip: Option<ConfiguredDeadline>,
    transport: PublisherTransport,
}

/// How far a publisher's transport is.
enum PublisherTransport {
    /// No connection: the publisher has not connected yet, or let its last connection go.
    Closed,
    /// The channel is open, and the host has yet to verify the destination.
    Unverified(UnverifiedChannel),
    /// The channel the publisher publishes through, whose destination the broker found.
    Verified(RabbitMqChannel),
}

impl RabbitMqPublisher {
    /// The publisher `config` describes, whose broker host every connection resolves through
    /// `dns`, the node resolver its emitter took from its host handle.
    pub(crate) fn open(
        config: RabbitMqPublisherConfig,
        dns: DnsResolver,
    ) -> EmitterStartResult<Self> {
        let reader = ClientConfigReader::for_connector::<RabbitMqDeclarations>(&config.config);
        let round_trip =
            ConfiguredDeadline::timeout(reader).map_err(RabbitMqChannel::configuration_error)?;
        let broker = RabbitMqBroker::from_config(&config.config, dns)
            .map_err(RabbitMqChannel::connect_error)?;
        Ok(Self {
            broker,
            destination: config.destination,
            mode: config.mode,
            round_trip,
            transport: PublisherTransport::Closed,
        })
    }

    /// An uncertain write must not share pending returns or confirmations with its retry.
    pub(crate) fn suspend(&mut self) {
        self.transport = PublisherTransport::Closed;
    }

    /// Whether the publisher has no channel it can publish through. A channel whose destination was
    /// never verified is replaced, because its connection's budget kept running meanwhile.
    pub(crate) fn needs_resume(&self) -> bool {
        match &self.transport {
            PublisherTransport::Verified(channel) => !channel.connected(),
            PublisherTransport::Closed | PublisherTransport::Unverified(_) => true,
        }
    }

    /// Connects and opens the publishing channel, every step within the client's
    /// `connect_timeout_ms`. Nothing is published through it until the host verified its
    /// destination.
    pub(crate) async fn resume(&mut self) -> EmitterLifecycleResult<EmitterResume> {
        if !self.needs_resume() {
            return Ok(EmitterResume::Ready);
        }
        self.transport = PublisherTransport::Closed;
        match UnverifiedChannel::open(&self.broker, self.mode).await {
            Ok(unverified) => {
                self.transport = PublisherTransport::Unverified(unverified);
                Ok(EmitterResume::Ready)
            }
            Err(failure) => Err(Self::resume_failure(failure)),
        }
    }

    /// The lookup of the destination through the channel [`Self::resume`] opened, within what remains
    /// of its budget. A destination the broker does not confirm lets the connection go, and a
    /// publisher that holds no unverified channel has nothing to look up.
    pub(crate) fn verify_destination(&mut self) -> Option<EntityVerification<'_>> {
        let held = std::mem::replace(&mut self.transport, PublisherTransport::Closed);
        let unverified = match held {
            PublisherTransport::Unverified(unverified) => unverified,
            held => {
                self.transport = held;
                return None;
            }
        };
        Some(Box::pin(async move {
            let VerifiedChannel {
                connection,
                closures,
                channel,
                mode,
            } = unverified.verify(&self.destination).await?;
            self.transport = PublisherTransport::Verified(RabbitMqChannel {
                connection,
                closures,
                channel,
                destination: self.destination.clone(),
                mode,
                round_trip: self.round_trip,
            });
            Ok(())
        }))
    }

    /// A connection or channel that could not be opened as the failure to resume: a misconfiguration
    /// when the broker's answer says the setup is at fault, as a refused login does, and otherwise an
    /// outage. A reply code the broker answered with is the emitter's external code.
    fn resume_failure(failure: Report<EmitterOpenError>) -> Report<EmitterLifecycleError> {
        let mut outcome = failure.current_context().outcome();
        let mut code = None;
        if let Some(answer) = BrokerAnswer::beneath(&failure) {
            outcome = answer.outcome(RABBITMQ_REPLY_CODES.outcomes);
            code = answer.external_code();
        }
        let connector = crate::CONNECTOR.keyword();
        let resuming = match outcome {
            ConnectorOutcome::Misconfiguration => {
                EmitterLifecycleError::ResumeMisconfigured { connector }
            }
            ConnectorOutcome::RecordRejection | ConnectorOutcome::Transient => {
                EmitterLifecycleError::Resume { connector }
            }
        };
        let report = failure.change_context(resuming);
        match code {
            Some(code) => report.attach(code),
            None => report,
        }
    }

    pub(crate) fn finish(&self) -> EmitterFinishResult {
        match &self.transport {
            PublisherTransport::Verified(channel) => channel.finish(),
            PublisherTransport::Closed | PublisherTransport::Unverified(_) => {
                Ok(EmitterFinish::NothingHeld)
            }
        }
    }

    pub(crate) async fn publish(
        &mut self,
        records: Vec<EmitterRecord>,
    ) -> PerRecordOutcome<EmitterRecordId> {
        match &mut self.transport {
            PublisherTransport::Verified(channel) => channel.publish(records).await,
            PublisherTransport::Closed | PublisherTransport::Unverified(_) => {
                let mut outcome = PerRecordOutcome::with_capacity(records.len());
                outcome.fail(Report::new(EmitterWriteError::NotInitialized {
                    connector: crate::CONNECTOR.keyword(),
                }));
                outcome
            }
        }
    }
}

/// The connection and channel one RabbitMQ emitter publishes through, whichever entity it is.
pub(crate) struct RabbitMqChannel {
    /// The connection the emitter's channels run on. The broker's refusal of a message closes only
    /// the channel, so the emitter opens the next channel on the same connection.
    connection: lapin::Connection,
    /// Why the broker closed each channel the emitter loses. Its event stream is `Send` but not
    /// `Sync`, so the methods that await while they borrow the emitter borrow it mutably.
    closures: ChannelClosures,
    channel: lapin::Channel,
    destination: RabbitMqDestination,
    mode: ChannelMode,
    /// The client's `timeout_ms`, which bounds the round trip that ends a `NO ACK` write when the
    /// client sets it.
    round_trip: Option<ConfiguredDeadline>,
}

#[derive(Clone)]
enum ChannelMode {
    NoAck(PublishProgress),
    Ack(AckConfirmation),
}

impl ChannelMode {
    fn broker_mode(&self) -> BrokerPublishingMode {
        match self {
            Self::NoAck(_) => BrokerPublishingMode::NoAck,
            Self::Ack(confirmation) => BrokerPublishingMode::Ack(*confirmation),
        }
    }
}

/// Why one record cannot reach its destination.
#[derive(Debug, Error)]
enum RabbitMqRecordError {
    /// The broker returned the message unrouted under `MANDATORY`, naming why with its reply code
    /// and text.
    #[error(
        "{connector} returned the message unrouted with reply code {reply_code}: {reply_text}",
        connector = crate::CONNECTOR
    )]
    Returned {
        reply_code: u16,
        reply_text: ShortString,
    },
    /// The broker refused the message's body as larger than its `max_message_size`.
    #[error(
        "message body of {body_bytes} bytes exceeds the broker's max_message_size of {limit} bytes"
    )]
    AboveMaxMessageSize { body_bytes: usize, limit: usize },
    /// The record's routing key does not fit the short string AMQP carries a routing key in.
    #[error(
        "routing key of {key_bytes} bytes is longer than the {MAX_SHORT_STRING_LENGTH} bytes an \
         AMQP short string carries"
    )]
    RoutingKeyTooLong {
        key_bytes: usize,
        #[source]
        source: ShortStringError,
    },
}

/// Why a RabbitMQ write failed for a reason of the emitter's own, which no single record and no close
/// of the broker explains.
#[derive(Debug, Error)]
enum RabbitMqWriteError {
    /// The host handed an exchange emitter a record without the routing key its `ROUTING KEY`
    /// computes, which no write of the emitter can then be trusted with.
    #[error(
        "a {kind} emitter received a record without the routing key its ROUTING KEY computes",
        kind = RabbitMqExchangeEmitter::KIND
    )]
    MissingRoutingKey,
    /// The broker returned a message that no message of the write carries, so the record it stands
    /// for cannot be named.
    #[error(
        "{connector} returned a message the write did not publish, with reply code {reply_code}: \
         {reply_text}",
        connector = crate::CONNECTOR
    )]
    UnattributedReturn {
        reply_code: u16,
        reply_text: ShortString,
    },
    /// The broker answered a publisher confirm with a nack.
    #[error("{connector} publisher confirm returned nack", connector = crate::CONNECTOR)]
    Nack,
    /// The channel answered a confirmed publish as one it never asked the broker to confirm.
    #[error("{connector} publisher confirms were not enabled", connector = crate::CONNECTOR)]
    NotRequested,
    /// The confirmation window ended before it could attribute every return of its mandatory
    /// messages, so a positive answer cannot settle one of them.
    #[error(
        "{connector} confirmation window ended before mandatory returns could be fully attributed",
        connector = crate::CONNECTOR
    )]
    IncompleteAttribution,
    /// The broker refused a message for its size and closed the channel before it confirmed a
    /// message written ahead of that one, which it may have queued.
    #[error(
        "{connector} closed the channel before confirming a message written ahead of the one it \
         refused",
        connector = crate::CONNECTOR
    )]
    UnconfirmedAheadOfRefusal,
}

impl RabbitMqWriteError {
    /// This condition as the failure of the write it ends, with its text leading the report. A
    /// record without the routing key its `ROUTING KEY` computes is a misconfigured write, and every
    /// other condition a failed publish. A return no message carries keeps the broker's reply code,
    /// so a write the emitter gives up on names it as `error.external_code`.
    fn report(self) -> Report<EmitterWriteError> {
        let connector = crate::CONNECTOR.keyword();
        let failed = match self {
            Self::MissingRoutingKey => EmitterWriteError::Misconfigured { connector },
            Self::UnattributedReturn { .. }
            | Self::Nack
            | Self::NotRequested
            | Self::IncompleteAttribution
            | Self::UnconfirmedAheadOfRefusal => EmitterWriteError::Publish { connector },
        };
        let code = match &self {
            Self::UnattributedReturn {
                reply_code: returned_with,
                ..
            } => reply_code(*returned_with),
            Self::MissingRoutingKey
            | Self::Nack
            | Self::NotRequested
            | Self::IncompleteAttribution
            | Self::UnconfirmedAheadOfRefusal => None,
        };
        let message = self.to_string();
        let mut failure = Report::new(self).change_context(failed);
        if let Some(code) = code {
            failure = failure.attach(code);
        }
        failure.attach_printable(message)
    }

    /// The failure of a write the broker `returned` a message to that none of the write's messages
    /// carries.
    fn unattributed(returned: &BasicReturnMessage) -> Report<EmitterWriteError> {
        Self::UnattributedReturn {
            reply_code: returned.reply_code,
            reply_text: returned.reply_text.clone(),
        }
        .report()
    }
}

/// One record ready for the channel, with the routing key its destination routes it by.
struct RabbitMqMessage {
    /// The whole record, because the broker may discard the message and it is then written again.
    record: EmitterRecord,
    routing_key: ShortString,
    properties: lapin::BasicProperties,
}

impl RabbitMqMessage {
    /// Whether `returned` is this message coming back unrouted from `exchange`: the broker returns
    /// a message with the exchange, routing key, properties and body it was published with.
    fn is_returned_by(&self, exchange: &str, returned: &BasicReturnMessage) -> bool {
        let delivery = &returned.delivery;
        delivery.exchange.as_str() == exchange
            && delivery.routing_key == self.routing_key
            && delivery.data == self.record.payload
            && delivery.properties == self.properties
    }
}

/// Why a record cannot be written under the routing key its destination routes it by.
enum Unaddressed {
    /// Its routing key is longer than AMQP carries, which rejects the record alone.
    Rejected(RejectedEmitterMember<EmitterRecordId>),
    /// The host handed an exchange emitter a record without the routing key its `ROUTING KEY`
    /// computes, which no write of the emitter can then be trusted with.
    Missing(Report<EmitterWriteError>),
}

const _: () = assert!(
    std::mem::size_of::<RabbitMqMessage>() >= std::mem::size_of::<Unaddressed>(),
    "RabbitMQ message results must not grow when they carry an inline rejection"
);

/// A message a confirmed write had on its channel when the channel was lost, with the broker's
/// answer for it when the broker answered first.
type AnsweredMessage = ConfirmationReply<RabbitMqMessage, Option<Confirmation>>;

/// Why a `NO ACK` write stopped before the broker answered its round trip.
enum UnconfirmedStop {
    /// The channel is gone, as the failure the emitter saw shows. The messages written on it stay
    /// unresolved until the loss is settled.
    ChannelLost(lapin::Error),
    /// The broker did not answer the round trip within the client's `timeout_ms`.
    RoundTripElapsed(DeadlineElapsed),
}

/// What a NO ACK write knows about its messages after reading the broker's returns.
enum UnconfirmedCompletion {
    Taken,
    Lost(Report<EmitterWriteError>),
    Refused(Report<EmitterWriteError>),
}

#[derive(Debug, PartialEq, Eq)]
enum UnconfirmedRecovery {
    ReplaceChannel,
    Finished,
}

/// Why a confirmed write stopped writing on its channel.
enum ConfirmedStop {
    /// The write failed for a reason other than a lost channel: a nack, a return that does not
    /// reject the message itself, or `ACK TIMEOUT`. What the broker answered meanwhile is settled.
    Failed(Report<EmitterWriteError>),
    /// The channel is gone, as the failure the emitter saw shows. The messages written on it stay in
    /// the confirmation window.
    ChannelLost {
        observed: lapin::Error,
        answered: Vec<AnsweredMessage>,
    },
}

impl RabbitMqChannel {
    /// Whether the broker still holds both the connection and the channel open.
    fn connected(&self) -> bool {
        self.connection.status().connected() && self.channel.status().connected()
    }

    /// A new channel on `connection`, in confirm mode for `MODE ACK`.
    async fn open_channel(
        connection: &lapin::Connection,
        mode: BrokerPublishingMode,
    ) -> lapin::Result<lapin::Channel> {
        let channel = connection.create_channel().await?;
        if let BrokerPublishingMode::Ack { .. } = mode {
            channel
                .confirm_select(ConfirmSelectOptions::default())
                .await?;
        }
        Ok(channel)
    }

    /// Replaces the channel the broker closed with a new one on the same connection.
    async fn replace_channel(&mut self) -> EmitterWriteResult<()> {
        match Self::open_channel(&self.connection, self.mode.broker_mode()).await {
            Ok(channel) => {
                self.channel = channel;
                Ok(())
            }
            Err(error) => Err(Self::closed_channel_error(&self.destination, error)),
        }
    }

    pub(crate) fn properties(headers: &[(String, String)]) -> lapin::BasicProperties {
        if headers.is_empty() {
            lapin::BasicProperties::default()
        } else {
            let mut table = FieldTable::default();
            for (name, value) in headers {
                table.insert(
                    name.as_str().into(),
                    AMQPValue::LongString(value.as_str().into()),
                );
            }
            lapin::BasicProperties::default().with_headers(table)
        }
    }

    async fn publish_message(
        &mut self,
        message: &RabbitMqMessage,
    ) -> lapin::Result<PublisherConfirm> {
        self.channel
            .basic_publish(
                self.destination.exchange().into(),
                message.routing_key.clone(),
                BasicPublishOptions {
                    mandatory: message.record.envelope.mandatory,
                    ..Default::default()
                },
                &message.record.payload,
                message.properties.clone(),
            )
            .await
    }

    /// Every message the broker returned on the channel since the emitter last asked, in the order it
    /// returned them. Outside confirm mode no confirm is outstanding, so Lapin hands them over without
    /// waiting. It borrows the publisher mutably, as every method that awaits does, because the
    /// closure listener is not `Sync`.
    async fn returned_messages(&mut self) -> lapin::Result<Vec<BasicReturnMessage>> {
        self.channel.wait_for_confirms().await
    }

    /// `MODE NO ACK`: the channel is not in confirm mode, so the broker answers no message on its
    /// own. Once the messages are written, the emitter asks the channel for one round trip, which the
    /// broker answers only after it has taken every message written before the request, and that
    /// answer delivers them. A write therefore costs one round trip, however many messages it
    /// carries. If that answer is lost or late, the host receives the messages whose write started
    /// and whose outcomes are still unknown. The broker's attributed returns keep their answers.
    async fn publish_unconfirmed(
        &mut self,
        mut unsent: VecDeque<RabbitMqMessage>,
        progress: &PublishProgress,
        outcome: &mut PerRecordOutcome<EmitterRecordId>,
    ) {
        loop {
            nervix_primitives::task::consume_budget().await;
            let mut written = Vec::with_capacity(unsent.len());
            let completion = match self
                .write_unconfirmed(&mut unsent, &mut written, progress)
                .await
            {
                Ok(()) => UnconfirmedCompletion::Taken,
                Err(UnconfirmedStop::RoundTripElapsed(elapsed)) => {
                    UnconfirmedCompletion::Lost(Self::round_trip_error(elapsed))
                }
                Err(UnconfirmedStop::ChannelLost(observed)) => {
                    match self
                        .recover_unconfirmed_channel(observed, written, &mut unsent, outcome)
                        .await
                    {
                        Ok(UnconfirmedRecovery::ReplaceChannel) => continue,
                        Ok(UnconfirmedRecovery::Finished) => return,
                        Err(error) => {
                            outcome.fail(error);
                            return;
                        }
                    }
                }
            };
            let settled = match self.returned_messages().await {
                Ok(returned) => Self::settle_unconfirmed_messages(
                    self.destination.exchange(),
                    written,
                    returned,
                    completion,
                    outcome,
                ),
                Err(error) => Err(Self::closed_channel_error(&self.destination, error)),
            };
            if let Err(error) = settled {
                outcome.fail(error);
            }
            return;
        }
    }

    async fn recover_unconfirmed_channel(
        &mut self,
        observed: lapin::Error,
        written: Vec<RabbitMqMessage>,
        unsent: &mut VecDeque<RabbitMqMessage>,
        outcome: &mut PerRecordOutcome<EmitterRecordId>,
    ) -> EmitterWriteResult<UnconfirmedRecovery> {
        let closure = self
            .closures
            .next(&self.connection, &self.channel, observed)
            .await;
        // Returns the broker sent before closing the channel remain available.
        let returned = self
            .returned_messages()
            .await
            .map_err(|error| Self::closed_channel_error(&self.destination, error))?;
        let recovery = Self::settle_unconfirmed_loss(
            &self.destination,
            closure,
            written,
            returned,
            unsent,
            outcome,
        )?;
        if recovery == UnconfirmedRecovery::ReplaceChannel {
            self.replace_channel().await?;
        }
        Ok(recovery)
    }

    /// Writes the messages in order, then asks for the channel's round trip. A failed publish
    /// belongs to the interrupted write if its first frame reached the stream.
    async fn write_unconfirmed(
        &mut self,
        unsent: &mut VecDeque<RabbitMqMessage>,
        written: &mut Vec<RabbitMqMessage>,
        progress: &PublishProgress,
    ) -> Result<(), UnconfirmedStop> {
        while let Some(message) = unsent.pop_front() {
            nervix_primitives::task::consume_budget().await;
            let before = progress.started();
            match self.publish_message(&message).await {
                // Outside confirm mode Lapin resolves the confirm at once, and it carries nothing.
                Ok(_not_requested) => written.push(message),
                Err(error) => {
                    if progress.started() != before {
                        written.push(message);
                    } else {
                        unsent.push_front(message);
                    }
                    return Err(UnconfirmedStop::ChannelLost(error));
                }
            }
        }
        if written.is_empty() {
            return Ok(());
        }
        self.round_trip().await
    }

    /// The channel's round trip that ends a `NO ACK` write, within the client's `timeout_ms` when
    /// it sets one.
    async fn round_trip(&mut self) -> Result<(), UnconfirmedStop> {
        let answered = self.channel.basic_qos(0, BasicQosOptions::default());
        Self::answered_within(self.round_trip, answered).await
    }

    /// The broker's answer to a round trip, `answered`, within `deadline` when the client sets
    /// one; a failed answer is the channel's.
    async fn answered_within(
        deadline: Option<ConfiguredDeadline>,
        answered: impl Future<Output = lapin::Result<()>>,
    ) -> Result<(), UnconfirmedStop> {
        let Some(deadline) = deadline else {
            return answered.await.map_err(UnconfirmedStop::ChannelLost);
        };
        match nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            timeout(deadline.bound(), answered)
        )
        .await
        {
            Ok(answer) => answer.map_err(UnconfirmedStop::ChannelLost),
            Err(_) => Err(UnconfirmedStop::RoundTripElapsed(
                deadline.elapsed("the round trip that ends a NO ACK write"),
            )),
        }
    }

    /// Settles the messages a `NO ACK` write had on a channel it lost.
    ///
    /// When the broker refused a message for its size, the first message of `written` whose body
    /// exceeds the limit is that message; the broker took every message before it, which delivers
    /// them but for those it `returned`, and discarded every message after it, which return to the
    /// front of `unsent` to be written on a new channel. A loss with no broker answer reports every
    /// unresolved written message to the host. An explicit refusal retains its retry outcome.
    fn settle_unconfirmed_loss(
        destination: &RabbitMqDestination,
        closure: ChannelClosure,
        written: Vec<RabbitMqMessage>,
        returned: Vec<BasicReturnMessage>,
        unsent: &mut VecDeque<RabbitMqMessage>,
        outcome: &mut PerRecordOutcome<EmitterRecordId>,
    ) -> EmitterWriteResult<UnconfirmedRecovery> {
        let (limit, reason) = match closure {
            ChannelClosure::MessageTooLarge { limit, reason } => (limit, reason),
            ChannelClosure::Unattributed(reason) => {
                let failure = Self::closed_channel_error(destination, reason);
                let completion =
                    if failure.current_context().outcome() == ConnectorOutcome::Misconfiguration {
                        UnconfirmedCompletion::Refused(failure)
                    } else {
                        UnconfirmedCompletion::Lost(failure)
                    };
                Self::settle_unconfirmed_messages(
                    destination.exchange(),
                    written,
                    returned,
                    completion,
                    outcome,
                )?;
                return Ok(UnconfirmedRecovery::Finished);
            }
        };
        let code = closure_code(&reason);
        // The scan walks this write's messages on the lost channel, in the order they were written.
        let Some(refused) = written
            .iter()
            .position(|message| message.record.payload.len() > limit)
        else {
            return Err(Self::closed_channel_error(destination, reason));
        };
        // The broker took every message before the refused one and discarded every message after it,
        // and the outcome settles them in the order they were written.
        let mut taken = written;
        let mut discarded = taken.split_off(refused).into_iter();
        let refused_message = discarded
            .next()
            .verified("`refused` is the position of a message of `written`");
        Self::settle_taken(destination.exchange(), taken, returned, outcome)?;
        outcome.reject(Self::refused_for_size(&refused_message.record, limit, code));
        for message in discarded.rev() {
            unsent.push_front(message);
        }
        Ok(UnconfirmedRecovery::ReplaceChannel)
    }

    /// Settles the messages the broker took of a `NO ACK` write, in written order, together with
    /// the messages it `returned` of them: each returned message is rejected and every other one
    /// delivered.
    ///
    /// The broker returns messages in the order it took them, so each return belongs to the first
    /// message after the previous return's that carries it. A return no message of `taken` carries
    /// fails the write and settles none of it, because the message it stands for cannot be named.
    fn settle_taken(
        exchange: &str,
        taken: Vec<RabbitMqMessage>,
        returned: Vec<BasicReturnMessage>,
        outcome: &mut PerRecordOutcome<EmitterRecordId>,
    ) -> EmitterWriteResult<()> {
        Self::settle_unconfirmed_messages(
            exchange,
            taken,
            returned,
            UnconfirmedCompletion::Taken,
            outcome,
        )
    }

    fn settle_unconfirmed_messages(
        exchange: &str,
        written: Vec<RabbitMqMessage>,
        returned: Vec<BasicReturnMessage>,
        completion: UnconfirmedCompletion,
        outcome: &mut PerRecordOutcome<EmitterRecordId>,
    ) -> EmitterWriteResult<()> {
        let mut returns = returned.into_iter().peekable();
        let mut answers = Vec::with_capacity(written.len());
        for message in &written {
            let returned_here = match returns.peek() {
                Some(next) => {
                    message.record.envelope.mandatory && message.is_returned_by(exchange, next)
                }
                None => false,
            };
            if returned_here {
                answers.push(returns.next());
            } else {
                answers.push(None);
            }
        }
        if let Some(stray) = returns.next() {
            return Err(RabbitMqWriteError::unattributed(&stray));
        }
        let mut lost = Vec::new();
        for (message, answer) in written.into_iter().zip(answers) {
            match answer {
                Some(returned) => outcome.reject(message.record.rejected(
                    Self::returned_message_reason(&returned),
                    reply_code(returned.reply_code),
                )),
                None => match &completion {
                    UnconfirmedCompletion::Taken => outcome.deliver(message.record.id),
                    UnconfirmedCompletion::Lost(_) => lost.push(message.record.id),
                    UnconfirmedCompletion::Refused(_) => {}
                },
            }
        }
        match completion {
            UnconfirmedCompletion::Taken => {}
            UnconfirmedCompletion::Lost(failure) => outcome.fail_in_flight(failure, lost),
            UnconfirmedCompletion::Refused(failure) => outcome.fail(failure),
        }
        Ok(())
    }

    /// `MODE ACK`: publish at most MAX messages together, then attribute every return across
    /// that window before refilling it. The driver can attach a return to another message's
    /// confirm, so an individual positive answer cannot settle a mandatory record on its own.
    async fn publish_confirmed(
        &mut self,
        mut unsent: VecDeque<RabbitMqMessage>,
        confirmation: AckConfirmation,
        outcome: &mut PerRecordOutcome<EmitterRecordId>,
    ) {
        loop {
            nervix_primitives::task::consume_budget().await;
            let (observed, answered) = match self
                .write_confirmed(&mut unsent, confirmation, outcome)
                .await
            {
                Ok(()) => return,
                Err(ConfirmedStop::Failed(error)) => {
                    outcome.fail(error);
                    return;
                }
                Err(ConfirmedStop::ChannelLost { observed, answered }) => (observed, answered),
            };
            let closure = self
                .closures
                .next(&self.connection, &self.channel, observed)
                .await;
            if let Err(error) = Self::settle_confirmed_loss(
                &self.destination,
                closure,
                answered,
                &mut unsent,
                outcome,
            ) {
                outcome.fail(error);
                return;
            }
            if let Err(error) = self.replace_channel().await {
                outcome.fail(error);
                return;
            }
        }
    }

    async fn write_confirmed(
        &mut self,
        unsent: &mut VecDeque<RabbitMqMessage>,
        settings: AckConfirmation,
        outcome: &mut PerRecordOutcome<EmitterRecordId>,
    ) -> Result<(), ConfirmedStop> {
        let mut window = ConfirmationWindow::grouped(settings);
        while let Some(message) = unsent.pop_front() {
            nervix_primitives::task::consume_budget().await;
            let confirmation = match self.publish_message(&message).await {
                Ok(confirmation) => confirmation,
                Err(observed) => {
                    unsent.push_front(message);
                    return Err(ConfirmedStop::ChannelLost {
                        observed,
                        answered: window.take_given_group(),
                    });
                }
            };
            if let Err(error) = window.track(message, confirmation) {
                return Err(ConfirmedStop::Failed(Self::confirmation_window_error(
                    error,
                )));
            }
            if window.is_full() {
                Self::settle_confirmation_group(&mut window, self.destination.exchange(), outcome)
                    .await?;
            }
        }
        if !window.is_empty() {
            Self::settle_confirmation_group(&mut window, self.destination.exchange(), outcome)
                .await?;
        }
        Ok(())
    }

    /// Settle all attributable answers before deciding whether a broker size refusal permits
    /// the channel's discarded suffix to be written again. A mandatory answer without complete
    /// attribution remains unresolved; a known return is a definitive rejection.
    fn settle_confirmed_loss(
        destination: &RabbitMqDestination,
        closure: ChannelClosure,
        answered: Vec<AnsweredMessage>,
        unsent: &mut VecDeque<RabbitMqMessage>,
        outcome: &mut PerRecordOutcome<EmitterRecordId>,
    ) -> EmitterWriteResult<()> {
        let settlement = Self::settle_answered(destination.exchange(), &answered, outcome);
        let (limit, reason) = match closure {
            ChannelClosure::MessageTooLarge { limit, reason } => (limit, reason),
            ChannelClosure::Unattributed(reason) => {
                settlement?;
                return Err(Self::closed_channel_error(destination, reason));
            }
        };
        let code = closure_code(&reason);
        // This is the current bounded window in publication order, not a shared lookup.
        let Some(refused) = answered
            .iter()
            .position(|entry| entry.answer.is_none() && entry.record.record.payload.len() > limit)
        else {
            settlement?;
            return Err(Self::closed_channel_error(destination, reason));
        };
        let mut failure = match settlement {
            Ok(attribution) => attribution.require_decided().err(),
            Err(error) => Some(error),
        };
        let mut discarded = Vec::new();
        for (
            index,
            AnsweredMessage {
                record: message,
                answer,
            },
        ) in answered.into_iter().enumerate()
        {
            if answer.is_some() {
                continue;
            }
            match index.cmp(&refused) {
                Ordering::Less => {
                    failure.get_or_insert_with(|| {
                        RabbitMqWriteError::UnconfirmedAheadOfRefusal.report()
                    });
                }
                Ordering::Equal => {
                    outcome.reject(Self::refused_for_size(&message.record, limit, code.clone()))
                }
                Ordering::Greater => discarded.push(message),
            }
        }
        if let Some(error) = failure {
            return Err(error.attach_printable(reason));
        }
        for message in discarded.into_iter().rev() {
            unsent.push_front(message);
        }
        Ok(())
    }

    /// `record` rejected because the broker refused its body as larger than `limit`, its
    /// `max_message_size`, with the reply code `code` the broker closed the channel with.
    fn refused_for_size(
        record: &EmitterRecord,
        limit: usize,
        code: Option<ExternalErrorCode>,
    ) -> RejectedEmitterMember<EmitterRecordId> {
        let error = RabbitMqRecordError::AboveMaxMessageSize {
            body_bytes: record.payload.len(),
            limit,
        };
        record.over_destination_limit(format!("{error:#}"), code)
    }

    /// The failure of a write whose channel the broker closed, or whose connection failed, for a
    /// reason no single message explains: a misconfiguration when the broker's answer says the setup
    /// is at fault, as a refused publish does, and otherwise an infrastructure failure. It keeps the
    /// answer as its typed cause, naming an exchange the broker no longer has above it, and the reply
    /// code, so a write the emitter gives up on names it as `error.external_code`. A failure no broker
    /// answered keeps the driver's error, typed, as the attachment that leads the report.
    fn closed_channel_error(
        destination: &RabbitMqDestination,
        reason: lapin::Error,
    ) -> Report<EmitterWriteError> {
        let connector = crate::CONNECTOR.keyword();
        let Some(answer) = BrokerAnswer::of(&reason) else {
            return Report::new(EmitterWriteError::Publish { connector }).attach_printable(reason);
        };
        let failed = match answer.outcome(RABBITMQ_REPLY_CODES.outcomes) {
            ConnectorOutcome::Misconfiguration => EmitterWriteError::Misconfigured { connector },
            // A close that rejects a message without saying which one leaves the write unresolved.
            ConnectorOutcome::RecordRejection | ConnectorOutcome::Transient => {
                EmitterWriteError::Publish { connector }
            }
        };
        let mut missing = None;
        if answer.is_not_found() {
            missing = destination.entity_missing_on_publish();
        }
        let code = answer.external_code();
        let message = answer.to_string();
        let report = Report::new(answer);
        let failure = match missing {
            Some(missing) => report.change_context(missing).change_context(failed),
            None => report.change_context(failed),
        };
        let failure = failure.attach_printable(message);
        match code {
            Some(code) => failure.attach(code),
            None => failure,
        }
    }

    /// Why the record whose message the broker `returned` unrouted is rejected, naming the broker's
    /// reply code and text and never the record.
    fn returned_message_reason(returned: &BasicReturnMessage) -> String {
        let error = RabbitMqRecordError::Returned {
            reply_code: returned.reply_code,
            reply_text: returned.reply_text.clone(),
        };
        format!("{error:#}")
    }

    /// A confirmation window that stopped waiting for the broker as the write's failure. The
    /// window's failure stays its typed cause, and its text leads the report, as the window writes it
    /// for every brokered emitter.
    fn confirmation_window_error(
        error: Report<ConfirmationWindowError>,
    ) -> Report<EmitterWriteError> {
        let message = error.current_context().to_string();
        error
            .change_context(EmitterWriteError::Publish {
                connector: crate::CONNECTOR.keyword(),
            })
            .attach_printable(message)
    }

    /// A round trip that ran out of the client's `timeout_ms`. The deadline stays its typed cause.
    fn round_trip_error(elapsed: DeadlineElapsed) -> Report<EmitterWriteError> {
        let message = elapsed.to_string();
        Report::new(elapsed)
            .change_context(EmitterWriteError::Publish {
                connector: crate::CONNECTOR.keyword(),
            })
            .attach_printable(message)
    }

    /// A client configuration key the emitter cannot read as a configuration failure, with its chain
    /// leading the report.
    fn configuration_error(report: Report<ClientConfigError>) -> Report<EmitterOpenError> {
        let message = format!("{report:#}");
        report
            .change_context(EmitterOpenError::InvalidConfiguration {
                connector: crate::CONNECTOR.keyword(),
            })
            .attach_printable(message)
    }

    /// A failed connection as a start failure: the client's configuration when it is at fault,
    /// otherwise the emitter's initialization, which the host retries. The connection failure is kept
    /// as the typed cause, and its chain, down to a `connect_timeout_ms` it ran out of, leads the
    /// report.
    fn connect_error(report: Report<RabbitMqConnectError>) -> Report<EmitterOpenError> {
        let connector = crate::CONNECTOR.keyword();
        let context = if report.current_context().is_configuration() {
            EmitterOpenError::InvalidConfiguration { connector }
        } else {
            EmitterOpenError::Initialize { connector }
        };
        let message = format!("{report:#}");
        report.change_context(context).attach_printable(message)
    }
}

impl RabbitMqChannel {
    /// A `NO ACK` write ends with a round trip the broker answers only after it took every
    /// message written before it, and a confirmed write awaits each confirm, so the channel holds
    /// nothing once a publish returns.
    pub(crate) fn finish(&self) -> EmitterFinishResult {
        Ok(EmitterFinish::NothingHeld)
    }

    /// Publishes `records` and answers for each of them: a record whose routing key AMQP cannot
    /// carry is rejected before anything is written, and the rest are written in order.
    pub(crate) async fn publish(
        &mut self,
        records: Vec<EmitterRecord>,
    ) -> PerRecordOutcome<EmitterRecordId> {
        let mut outcome = PerRecordOutcome::with_capacity(records.len());
        let mut unsent = VecDeque::with_capacity(records.len());
        for record in records {
            match self.destination.message(record) {
                Ok(message) => unsent.push_back(message),
                Err(Unaddressed::Rejected(rejected)) => outcome.reject(rejected),
                Err(Unaddressed::Missing(error)) => {
                    outcome.fail(error);
                    return outcome;
                }
            }
        }
        match self.mode.clone() {
            ChannelMode::NoAck(progress) => {
                self.publish_unconfirmed(unsent, &progress, &mut outcome)
                    .await;
            }
            ChannelMode::Ack(confirmation) => {
                self.publish_confirmed(unsent, confirmation, &mut outcome)
                    .await;
            }
        }
        outcome
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::{num::NonZeroUsize, time::Duration};

    use error_stack::{AttachmentKind, FrameKind};
    use lapin::{
        ChannelState, ErrorKind,
        message::Delivery,
        protocol::{AMQPError, AMQPErrorKind, AMQPHardError, AMQPSoftError},
    };
    use meticulous::ResultExt as _;
    use nervix_connector::{
        AckConfirmation, ClientConfigKey, EntityVerificationError, RecordEnvelope,
    };
    use nervix_dns::DnsLookupFailure;
    use nervix_models::{MessageErrorOperation, RejectedErrorClass, Timestamp};

    use super::*;
    use crate::{
        RABBITMQ,
        connection::OpeningStepFailure,
        stand_in_broker::{LiteralAddressResolver, Script, StandInBroker, Step},
    };

    /// The `max_message_size` every refusal below names.
    const LIMIT: usize = 1000;

    pub(super) fn record(index: usize, body_bytes: usize) -> EmitterRecord {
        EmitterRecord::new(
            EmitterRecordId::new(index),
            None,
            vec![b'x'; body_bytes],
            Vec::new(),
            Timestamp::from_unix_nanos(0),
        )
    }

    /// The routing key every message below goes under.
    const QUEUE: &str = "notifications";

    fn message(index: usize, body_bytes: usize) -> RabbitMqMessage {
        let record = record(index, body_bytes);
        let properties =
            RabbitMqMessage::properties(&record).assured("the fixture envelope is valid");
        RabbitMqMessage {
            record,
            routing_key: QUEUE.into(),
            properties,
        }
    }

    /// A mandatory message written under `routing_key`, whose body is `body`.
    pub(super) fn keyed(index: usize, routing_key: &str, body: &[u8]) -> RabbitMqMessage {
        let mut record = record(index, 0);
        record.payload = body.to_vec();
        record.envelope.mandatory = true;
        let properties =
            RabbitMqMessage::properties(&record).assured("the fixture envelope is valid");
        RabbitMqMessage {
            record,
            routing_key: routing_key.into(),
            properties,
        }
    }

    /// `message` as the broker returns it unrouted from `exchange`.
    pub(super) fn returned(exchange: &str, message: &RabbitMqMessage) -> BasicReturnMessage {
        let mut delivery = Delivery::mock(
            0,
            exchange.into(),
            message.routing_key.clone(),
            false,
            message.record.payload.clone(),
        );
        delivery.properties = message.properties.clone();
        BasicReturnMessage {
            delivery,
            reply_code: 312,
            reply_text: "NO_ROUTE".into(),
        }
    }

    fn answered(index: usize, body_bytes: usize, answer: Option<Confirmation>) -> AnsweredMessage {
        AnsweredMessage {
            record: message(index, body_bytes),
            answer,
        }
    }

    fn lost_channel() -> lapin::Error {
        lapin::Error::from(ErrorKind::InvalidChannelState(
            ChannelState::Closed,
            "basic.publish",
        ))
    }

    fn size_refusal() -> ChannelClosure {
        ChannelClosure::MessageTooLarge {
            limit: LIMIT,
            reason: lost_channel(),
        }
    }

    fn ids(messages: &VecDeque<RabbitMqMessage>) -> Vec<usize> {
        messages
            .iter()
            .map(|message| message.record.id.index())
            .collect()
    }

    /// What `outcome` delivered and rejected, by record index, with each rejection's message.
    pub(super) fn settled(
        outcome: PerRecordOutcome<EmitterRecordId>,
    ) -> (Vec<usize>, Vec<(usize, String)>) {
        let parts = outcome.into_parts();
        assert!(parts.infrastructure_error.is_none());
        let delivered = parts.delivered.iter().map(|id| id.index()).collect();
        let rejected = parts
            .rejected
            .into_iter()
            .map(|rejected| (rejected.id.index(), rejected.error.message))
            .collect();
        (delivered, rejected)
    }

    pub(super) fn no_route() -> String {
        "RABBITMQ returned the message unrouted with reply code 312: NO_ROUTE".to_string()
    }

    #[test]
    fn a_multiple_confirmation_rejects_only_the_message_the_broker_returned() {
        let routed = keyed(0, "order.created", b"first");
        let unrouted = keyed(1, "order.unrouted", b"second");
        // Lapin can attach the return to either confirm covered by a multiple acknowledgement.
        let returned = returned("events", &unrouted);
        let answered = vec![
            AnsweredMessage {
                record: routed,
                answer: Some(Confirmation::Ack(Some(returned))),
            },
            AnsweredMessage {
                record: unrouted,
                answer: Some(Confirmation::Ack(None)),
            },
        ];
        let mut outcome = PerRecordOutcome::empty();

        RabbitMqChannel::settle_answered("events", &answered, &mut outcome)
            .assured("every return names a message in this window");

        assert_eq!(settled(outcome), (vec![0], vec![(1, no_route())]));
    }

    #[test]
    fn a_return_carried_by_a_later_confirm_still_rejects_the_first_message() {
        let unrouted = keyed(0, "order.unrouted", b"first");
        let routed = keyed(1, "order.created", b"second");
        let returned = returned("events", &unrouted);
        let answered = vec![
            AnsweredMessage {
                record: unrouted,
                answer: Some(Confirmation::Ack(None)),
            },
            AnsweredMessage {
                record: routed,
                answer: Some(Confirmation::Ack(Some(returned))),
            },
        ];
        let mut outcome = PerRecordOutcome::empty();
        RabbitMqChannel::settle_answered("events", &answered, &mut outcome)
            .assured("every return names a message in this window");
        assert_eq!(settled(outcome), (vec![1], vec![(0, no_route())]));
    }

    #[test]
    fn indistinguishable_confirmed_messages_take_returns_in_written_order() {
        let first = keyed(0, "order.created", b"same");
        let second = keyed(1, "order.created", b"same");
        let returned = returned("events", &second);
        let answered = vec![
            AnsweredMessage {
                record: first,
                answer: Some(Confirmation::Ack(None)),
            },
            AnsweredMessage {
                record: second,
                answer: Some(Confirmation::Ack(Some(returned))),
            },
        ];
        let mut outcome = PerRecordOutcome::empty();
        RabbitMqChannel::settle_answered("events", &answered, &mut outcome)
            .assured("every return names a message in this window");
        assert_eq!(settled(outcome), (vec![1], vec![(0, no_route())]));
    }

    #[test]
    fn return_attribution_compares_properties_when_the_key_and_body_are_identical() {
        let mut first = keyed(0, "order.created", b"same");
        first.record.headers = vec![("event".to_string(), "first".to_string())];
        first.properties = RabbitMqMessage::properties(&first.record).assured("valid headers");
        let mut second = keyed(1, "order.created", b"same");
        second.record.headers = vec![("event".to_string(), "second".to_string())];
        second.properties = RabbitMqMessage::properties(&second.record).assured("valid headers");
        let returned = returned("events", &second);
        let answered = vec![
            AnsweredMessage {
                record: first,
                answer: Some(Confirmation::Ack(Some(returned))),
            },
            AnsweredMessage {
                record: second,
                answer: Some(Confirmation::Ack(None)),
            },
        ];
        let mut outcome = PerRecordOutcome::empty();
        RabbitMqChannel::settle_answered("events", &answered, &mut outcome)
            .assured("every return names a message in this window");
        assert_eq!(settled(outcome), (vec![0], vec![(1, no_route())]));
    }

    fn too_large(body_bytes: usize) -> String {
        format!(
            "message body of {body_bytes} bytes exceeds the broker's max_message_size of {LIMIT} \
             bytes"
        )
    }

    #[test]
    fn a_body_above_max_message_size_is_over_the_destination_limit_with_the_reply_code() {
        let record = message(0, 2000).record;

        let rejected =
            RabbitMqChannel::refused_for_size(&record, LIMIT, ExternalErrorCode::new("406"));

        assert_eq!(rejected.error.class, RejectedErrorClass::DestinationLimit);
        assert_eq!(rejected.error.operation, MessageErrorOperation::Publish);
        assert_eq!(rejected.error.external_code, ExternalErrorCode::new("406"));
        assert_eq!(rejected.error.message, too_large(2000));
    }

    #[test]
    fn an_unconfirmed_refusal_delivers_what_came_before_and_writes_the_rest_again() {
        let written = vec![
            message(0, 10),
            message(1, 2000),
            message(2, 10),
            message(3, 5000),
        ];
        let mut unsent = VecDeque::from([message(4, 10)]);
        let mut outcome = PerRecordOutcome::empty();

        RabbitMqChannel::settle_unconfirmed_loss(
            &queue(),
            size_refusal(),
            written,
            Vec::new(),
            &mut unsent,
            &mut outcome,
        )
        .assured("the refused message is among the written ones");

        assert_eq!(ids(&unsent), vec![2, 3, 4]);
        assert_eq!(settled(outcome), (vec![0], vec![(1, too_large(2000))]));
    }

    #[test]
    fn a_lost_channel_reports_only_the_messages_the_write_started() {
        let written = vec![message(0, 10), message(1, LIMIT)];
        let mut unsent = VecDeque::from([message(2, 10)]);
        let mut outcome = PerRecordOutcome::empty();
        let recovery = RabbitMqChannel::settle_unconfirmed_loss(
            &queue(),
            ChannelClosure::Unattributed(lost_channel()),
            written,
            Vec::new(),
            &mut unsent,
            &mut outcome,
        )
        .assured("an unambiguous loss can report which messages started");

        assert_eq!(recovery, UnconfirmedRecovery::Finished);
        assert_eq!(ids(&unsent), vec![2]);
        let parts = outcome.into_parts();
        let lost: Vec<_> = parts.lost_in_flight.iter().map(|id| id.index()).collect();
        assert_eq!(lost, vec![0, 1]);
        assert!(parts.infrastructure_error.is_some());
        assert!(parts.delivered.is_empty());
        assert!(parts.rejected.is_empty());
    }

    #[test]
    fn a_size_refusal_that_matches_no_message_leaves_the_write_unsettled() {
        let written = vec![message(0, 10), message(1, LIMIT)];
        let mut unsent = VecDeque::from([message(2, 10)]);
        let mut outcome = PerRecordOutcome::empty();
        let settled_loss = RabbitMqChannel::settle_unconfirmed_loss(
            &queue(),
            size_refusal(),
            written,
            Vec::new(),
            &mut unsent,
            &mut outcome,
        );
        assert!(settled_loss.is_err());
        assert_eq!(ids(&unsent), vec![2]);
        assert_eq!(settled(outcome), (Vec::new(), Vec::new()));
    }

    #[test]
    fn a_confirmed_refusal_keeps_earlier_answers_and_writes_the_discarded_messages_again() {
        let mut rejected = message(1, 10);
        rejected.record.envelope.mandatory = true;
        let mut returned = returned("", &rejected);
        returned.reply_code = 311;
        returned.reply_text = "CONTENT_TOO_LARGE".into();
        let answered = vec![
            answered(0, 10, Some(Confirmation::Ack(None))),
            AnsweredMessage {
                record: rejected,
                answer: Some(Confirmation::Ack(Some(returned))),
            },
            answered(2, 2000, None),
            answered(3, 10, None),
        ];
        let mut unsent = VecDeque::from([message(4, 10)]);
        let mut outcome = PerRecordOutcome::empty();

        RabbitMqChannel::settle_confirmed_loss(
            &queue(),
            size_refusal(),
            answered,
            &mut unsent,
            &mut outcome,
        )
        .assured("every message ahead of the refused one was answered");

        assert_eq!(ids(&unsent), vec![3, 4]);
        assert_eq!(
            settled(outcome),
            (
                vec![0],
                vec![
                    (
                        1,
                        "RABBITMQ returned the message unrouted with reply code 311: \
                         CONTENT_TOO_LARGE"
                            .to_string()
                    ),
                    (2, too_large(2000)),
                ]
            )
        );
    }

    #[test]
    fn a_confirmed_refusal_behind_an_open_question_leaves_the_rest_to_the_retry() {
        for ahead in [
            // The broker may have queued it and lost only its confirm, as a quorum queue can.
            None,
            // A nack fails the write wherever it stands.
            Some(Confirmation::Nack(None)),
        ] {
            let answered = vec![
                answered(0, 10, ahead),
                answered(1, 2000, None),
                answered(2, 10, None),
            ];
            let mut unsent = VecDeque::from([message(3, 10)]);
            let mut outcome = PerRecordOutcome::empty();

            let settled_loss = RabbitMqChannel::settle_confirmed_loss(
                &queue(),
                size_refusal(),
                answered,
                &mut unsent,
                &mut outcome,
            );

            assert!(settled_loss.is_err());
            assert_eq!(ids(&unsent), vec![3]);
            assert_eq!(settled(outcome), (Vec::new(), vec![(1, too_large(2000))]));
        }
    }

    #[test]
    fn size_recovery_keeps_a_partially_attributed_mandatory_prefix_for_retry() {
        let mut first = message(0, 10);
        first.record.envelope.mandatory = true;
        let answered = vec![
            AnsweredMessage {
                record: first,
                answer: Some(Confirmation::Ack(None)),
            },
            answered(1, 2000, None),
            answered(2, 10, None),
        ];
        let mut unsent = VecDeque::from([message(3, 10)]);
        let mut outcome = PerRecordOutcome::empty();
        let result = RabbitMqChannel::settle_confirmed_loss(
            &queue(),
            size_refusal(),
            answered,
            &mut unsent,
            &mut outcome,
        );
        assert!(
            result.is_err(),
            "the mandatory prefix still has an unknown return outcome"
        );
        assert_eq!(ids(&unsent), vec![3]);
        assert_eq!(settled(outcome), (Vec::new(), vec![(1, too_large(2000))]));
    }

    #[test]
    fn a_confirmed_loss_no_refusal_explains_settles_only_the_answers() {
        for closure in [
            ChannelClosure::Unattributed(lost_channel()),
            // The one body above the limit was confirmed, so the broker did not refuse it.
            size_refusal(),
        ] {
            let answered = vec![
                answered(0, 2000, Some(Confirmation::Ack(None))),
                answered(1, 10, None),
            ];
            let mut unsent = VecDeque::from([message(2, 10)]);
            let mut outcome = PerRecordOutcome::empty();

            let settled_loss = RabbitMqChannel::settle_confirmed_loss(
                &queue(),
                closure,
                answered,
                &mut unsent,
                &mut outcome,
            );

            assert!(settled_loss.is_err());
            assert_eq!(ids(&unsent), vec![2]);
            assert_eq!(settled(outcome), (vec![0], Vec::new()));
        }
    }

    #[test]
    fn a_no_ack_write_rejects_each_returned_message_and_delivers_the_rest() {
        let taken = vec![
            keyed(0, "order.created", b"first"),
            keyed(1, "order.unrouted", b"second"),
            keyed(2, "order.created", b"third"),
        ];
        let returns = vec![returned("events", &taken[1])];
        let mut outcome = PerRecordOutcome::empty();

        RabbitMqChannel::settle_taken("events", taken, returns, &mut outcome)
            .assured("the write's one return is its second message");

        assert_eq!(settled(outcome), (vec![0, 2], vec![(1, no_route())]));
    }

    /// Two messages identical in exchange, routing key, properties and body cannot be told apart by
    /// their return, so the earlier one takes it, and the later one is delivered.
    #[test]
    fn identical_messages_take_their_returns_in_written_order() {
        let taken = vec![
            keyed(0, "order.created", b"same"),
            keyed(1, "order.created", b"same"),
            keyed(2, "order.created", b"other"),
        ];
        let returns = vec![returned("events", &taken[0]), returned("events", &taken[2])];
        let mut outcome = PerRecordOutcome::empty();

        RabbitMqChannel::settle_taken("events", taken, returns, &mut outcome)
            .assured("both returns match a message of the write in order");

        assert_eq!(
            settled(outcome),
            (vec![1], vec![(0, no_route()), (2, no_route())])
        );
    }

    #[test]
    fn an_identical_nonmandatory_message_cannot_take_a_mandatory_return() {
        let mut nonmandatory = keyed(0, "order.created", b"same");
        nonmandatory.record.envelope.mandatory = false;
        let mandatory = keyed(1, "order.created", b"same");
        let returns = vec![returned("events", &mandatory)];
        let mut outcome = PerRecordOutcome::empty();
        RabbitMqChannel::settle_taken(
            "events",
            vec![nonmandatory, mandatory],
            returns,
            &mut outcome,
        )
        .assured("the return belongs to the only mandatory record");
        assert_eq!(settled(outcome), (vec![0], vec![(1, no_route())]));
    }

    #[test]
    fn a_return_matches_the_complete_prepared_properties() {
        let first = keyed(0, "order.created", b"same");
        let mut second = keyed(1, "order.created", b"same");
        second.record.envelope = RecordEnvelope {
            mandatory: true,
            persistent: true,
            timestamp: Some(Timestamp::from_unix_nanos(0)),
            properties: vec![nervix_connector::RecordProperty {
                name: "message_id",
                value: nervix_connector::PropertyValue::String("second".to_owned()),
            }],
            ..Default::default()
        };
        second.properties =
            RabbitMqMessage::properties(&second.record).assured("the envelope is valid");
        let returned = returned("events", &second);
        assert!(!first.is_returned_by("events", &returned));
        assert!(second.is_returned_by("events", &returned));
        let mut outcome = PerRecordOutcome::empty();
        RabbitMqChannel::settle_answered(
            "events",
            &[
                AnsweredMessage {
                    record: first,
                    answer: Some(Confirmation::Ack(Some(returned))),
                },
                AnsweredMessage {
                    record: second,
                    answer: Some(Confirmation::Ack(None)),
                },
            ],
            &mut outcome,
        )
        .assured("only the second message carries the returned properties");
        assert_eq!(settled(outcome), (vec![0], vec![(1, no_route())]));
    }

    #[test]
    fn a_return_no_message_of_the_write_carries_fails_the_write_and_settles_nothing() {
        let written = keyed(0, "order.created", b"first");
        for stray in [
            // Another body.
            returned("events", &keyed(9, "order.created", b"elsewhere")),
            // Another routing key.
            returned("events", &keyed(9, "order.other", b"first")),
            // Another exchange.
            returned("audit", &written),
        ] {
            let mut outcome = PerRecordOutcome::empty();
            let settled_write = RabbitMqChannel::settle_taken(
                "events",
                vec![keyed(0, "order.created", b"first")],
                vec![stray],
                &mut outcome,
            );

            assert!(settled_write.is_err());
            assert_eq!(settled(outcome), (Vec::new(), Vec::new()));
        }
    }

    /// A returned message carries the broker's reply code as `error.external_code`, and a message
    /// the broker refused for its size carries the code the broker closed the channel with.
    #[test]
    fn a_refused_message_carries_the_reply_code_the_broker_answered_with() {
        let mut written = vec![message(0, 20), message(1, 2000)];
        written[0].record.envelope.mandatory = true;
        let returns = vec![returned("", &written[0])];
        let mut unsent = VecDeque::new();
        let mut outcome = PerRecordOutcome::empty();
        let refusal = ChannelClosure::from(lapin::Error::from(ErrorKind::ProtocolError(
            lapin::protocol::AMQPError::new(
                AMQPErrorKind::Soft(AMQPSoftError::PRECONDITIONFAILED),
                format!(
                    "PRECONDITION_FAILED - message size 2000 is larger than configured max size \
                     {LIMIT}"
                )
                .as_str()
                .into(),
            ),
        )));

        RabbitMqChannel::settle_unconfirmed_loss(
            &queue(),
            refusal,
            written,
            returns,
            &mut unsent,
            &mut outcome,
        )
        .assured("the broker returned the first message and refused the second");

        let parts = outcome.into_parts();
        let codes: Vec<(usize, Option<ExternalErrorCode>)> = parts
            .rejected
            .iter()
            .map(|rejected| (rejected.id.index(), rejected.error.external_code.clone()))
            .collect();
        assert_eq!(
            codes,
            vec![
                (0, ExternalErrorCode::new("312")),
                (1, ExternalErrorCode::new("406")),
            ]
        );
    }

    #[test]
    fn a_return_ahead_of_a_size_refusal_rejects_its_message_with_the_refused_one() {
        let mut written = vec![
            message(0, 10),
            message(1, 20),
            message(2, 2000),
            message(3, 10),
        ];
        written[1].record.envelope.mandatory = true;
        let returns = vec![returned("", &written[1])];
        let mut unsent = VecDeque::new();
        let mut outcome = PerRecordOutcome::empty();

        RabbitMqChannel::settle_unconfirmed_loss(
            &queue(),
            size_refusal(),
            written,
            returns,
            &mut unsent,
            &mut outcome,
        )
        .assured("the broker refused the third message and returned the second");

        assert_eq!(ids(&unsent), vec![3]);
        assert_eq!(
            settled(outcome),
            (vec![0], vec![(1, no_route()), (2, too_large(2000))])
        );
    }

    fn keyed_record(routing_key: Option<String>) -> EmitterRecord {
        record(0, 10).with_envelope(RecordEnvelope {
            routing_key,
            ..RecordEnvelope::default()
        })
    }

    pub(super) fn queue() -> RabbitMqDestination {
        RabbitMqDestination::Queue(
            RabbitMqQueueName::parse(QUEUE).assured("notifications is a queue name"),
        )
    }

    pub(super) fn exchange() -> RabbitMqDestination {
        RabbitMqDestination::Exchange(
            RabbitMqExchangeName::parse("events").assured("events is an exchange name"),
        )
    }

    #[test]
    fn a_queue_routes_by_its_name_and_an_exchange_by_each_record_key() {
        let queue = queue();
        let Ok(queued) = queue.message(keyed_record(Some("ignored".to_string()))) else {
            panic!("a queue routes every record by its name");
        };
        assert_eq!((queue.exchange(), queued.routing_key.as_str()), ("", QUEUE));

        let longest = "k".repeat(255);
        let destination = exchange();
        let Ok(routed) = destination.message(keyed_record(Some(longest.clone()))) else {
            panic!("a 255-byte key fits an AMQP short string");
        };
        assert_eq!(
            (destination.exchange(), routed.routing_key.as_str()),
            ("events", longest.as_str())
        );
    }

    #[test]
    fn a_routing_key_longer_than_a_short_string_rejects_its_record() {
        // 128 two-byte characters: 256 bytes in 128 characters.
        for key in ["k".repeat(256), "é".repeat(128)] {
            let Err(Unaddressed::Rejected(rejected)) = exchange().message(keyed_record(Some(key)))
            else {
                panic!("a 256-byte key does not fit an AMQP short string");
            };
            assert_eq!(rejected.id.index(), 0);
            assert_eq!(rejected.error.class, RejectedErrorClass::Validation);
            assert_eq!(rejected.error.operation, MessageErrorOperation::Publish);
            assert_eq!(
                rejected.error.message,
                "routing key of 256 bytes is longer than the 255 bytes an AMQP short string \
                 carries"
            );
        }
    }

    #[test]
    fn an_exchange_record_without_its_routing_key_is_a_misconfigured_write() {
        let Err(Unaddressed::Missing(error)) = exchange().message(keyed_record(None)) else {
            panic!("an exchange record carries the key its ROUTING KEY computes");
        };
        assert!(matches!(
            error.current_context(),
            EmitterWriteError::Misconfigured {
                connector: RABBITMQ
            }
        ));
    }

    fn protocol_error(kind: AMQPErrorKind, text: &str) -> lapin::Error {
        lapin::Error::from(ErrorKind::ProtocolError(AMQPError::new(kind, text.into())))
    }

    /// One destination of each entity, with how a lookup names what the operator provisions.
    fn destinations() -> [(RabbitMqDestination, MissingExternalEntity); 2] {
        [
            (
                queue(),
                MissingExternalEntity {
                    kind: "RABBITMQ QUEUE",
                    name: QUEUE.to_string(),
                },
            ),
            (
                exchange(),
                MissingExternalEntity {
                    kind: "RABBITMQ EXCHANGE",
                    name: "events".to_string(),
                },
            ),
        ]
    }

    /// A publisher to `destination` on the stand-in `broker`, which has not connected yet.
    fn publisher_on(
        broker: &StandInBroker,
        resolver: &LiteralAddressResolver,
        destination: RabbitMqDestination,
    ) -> RabbitMqPublisher {
        RabbitMqPublisher::open(
            RabbitMqPublisherConfig {
                config: broker.client(),
                destination,
                mode: BrokerPublishingMode::Ack(AckConfirmation {
                    max_in_flight: NonZeroUsize::MIN,
                    timeout: Duration::from_secs(30),
                }),
            },
            resolver.dns.clone(),
        )
        .assured("the stand-in's client entries are valid")
    }

    /// The external code a report carries for the host.
    pub(super) fn attached_code<C>(report: &Report<C>) -> Option<&ExternalErrorCode> {
        report
            .frames()
            .find_map(|frame| frame.downcast_ref::<ExternalErrorCode>())
    }

    /// What an emitter shows of `report` as its error: the report's first printable attachment, as
    /// the host reads it.
    pub(super) fn emitter_description<C>(report: &Report<C>) -> Option<String> {
        report.frames().find_map(|frame| match frame.kind() {
            FrameKind::Attachment(AttachmentKind::Printable(attachment)) => {
                Some(attachment.to_string())
            }
            FrameKind::Context(_) | FrameKind::Attachment(_) => None,
        })
    }

    /// The broker's answer to the passive declaration says whether the destination is missing,
    /// refused or undecided, and an emitter that got no confirmation publishes nothing and lets its
    /// connection go.
    #[nervix_primitives::test]
    async fn a_destination_the_broker_does_not_confirm_is_named_and_nothing_is_published_to_it() {
        let resolver = LiteralAddressResolver::load().await;
        for (destination, entity) in destinations() {
            let MissingExternalEntity { kind, name } = entity.clone();
            for (code, text, expected) in [
                (
                    404,
                    "NOT_FOUND - no such destination in vhost '/'",
                    EntityVerificationError::Missing(entity.clone()),
                ),
                (
                    403,
                    "ACCESS_REFUSED - configure access refused for user 'guest'",
                    EntityVerificationError::Refused {
                        kind,
                        name: name.clone(),
                    },
                ),
                (
                    405,
                    "RESOURCE_LOCKED - cannot obtain exclusive access to the locked destination",
                    EntityVerificationError::Unavailable {
                        kind,
                        name: name.clone(),
                    },
                ),
            ] {
                let script = Script::lookup(Step::Refuse { code, text });
                let broker = StandInBroker::start(vec![script]).await;
                let mut publisher = publisher_on(&broker, &resolver, destination.clone());
                assert!(publisher.needs_resume());
                assert!(publisher.verify_destination().is_none());
                let resumed = publisher.resume().await;
                assert!(matches!(resumed, Ok(EmitterResume::Ready)), "{resumed:?}");
                assert!(
                    publisher.needs_resume(),
                    "a destination nobody verified is not published to"
                );

                let verification = publisher
                    .verify_destination()
                    .assured("a resumed publisher has its destination to look up");
                let Err(refused) = verification.await else {
                    panic!("{code} does not confirm {kind} '{name}'");
                };

                assert_eq!(refused.current_context(), &expected);
                let answer = BrokerAnswer::beneath(&refused)
                    .assured("the broker's answer stays the typed cause");
                assert_eq!((answer.code(), answer.text()), (code, text));
                assert_eq!(
                    attached_code(&refused),
                    ExternalErrorCode::new(code.to_string()).as_ref()
                );
                assert!(publisher.needs_resume());
                assert!(publisher.verify_destination().is_none());
                let written = publisher.publish(vec![record(0, 10)]).await.into_parts();
                let failure = written
                    .infrastructure_error
                    .assured("a publisher without a verified channel publishes nothing");
                assert!(matches!(
                    failure.current_context(),
                    EmitterWriteError::NotInitialized {
                        connector: RABBITMQ
                    }
                ));
                assert!(matches!(publisher.finish(), Ok(EmitterFinish::NothingHeld)));
                broker.every_connection_ended().await;
            }
        }
    }

    #[nervix_primitives::test]
    async fn a_verified_destination_keeps_its_channel_and_is_looked_up_once() {
        let resolver = LiteralAddressResolver::load().await;
        for (destination, _entity) in destinations() {
            let broker = StandInBroker::start(vec![Script::ACCEPTING]).await;
            let mut publisher = publisher_on(&broker, &resolver, destination);
            let resumed = publisher.resume().await;
            assert!(matches!(resumed, Ok(EmitterResume::Ready)), "{resumed:?}");
            let verification = publisher
                .verify_destination()
                .assured("a resumed publisher has its destination to look up");
            let verified = verification.await;
            assert!(verified.is_ok(), "{verified:?}");

            assert!(!publisher.needs_resume());
            assert!(publisher.verify_destination().is_none());
            let resumed = publisher.resume().await;
            assert!(matches!(resumed, Ok(EmitterResume::Ready)), "{resumed:?}");
            assert!(matches!(publisher.finish(), Ok(EmitterFinish::NothingHeld)));

            publisher.suspend();
            assert!(publisher.needs_resume());
            broker.every_connection_ended().await;
        }
    }

    #[nervix_primitives::test]
    async fn a_lookup_its_host_stops_waiting_for_ends_its_connection() {
        let resolver = LiteralAddressResolver::load().await;
        for (destination, _entity) in destinations() {
            let broker = StandInBroker::start(vec![Script::lookup(Step::Ignore)]).await;
            let mut publisher = publisher_on(&broker, &resolver, destination);
            let resumed = publisher.resume().await;
            assert!(matches!(resumed, Ok(EmitterResume::Ready)), "{resumed:?}");
            let verification = publisher
                .verify_destination()
                .assured("a resumed publisher has its destination to look up");
            nervix_primitives::select! {
                _ = verification => panic!("a lookup the broker never answers cannot end"),
                () = broker.left_unanswered() => {}
            }
            assert!(publisher.needs_resume());
            broker.every_connection_ended().await;
        }
    }

    /// A lookup that decided nothing keeps what interrupted it as its typed cause and carries no
    /// code, because no broker answered it.
    #[test]
    fn a_lookup_no_broker_answered_leaves_its_destination_undecided() {
        let connect_timeout = ConfiguredDeadline::connect(ClientConfigReader::for_connector::<
            RabbitMqDeclarations,
        >(&[]))
        .assured("a client without the key takes the default");
        for (_destination, entity) in destinations() {
            let expected = EntityVerificationError::Unavailable {
                kind: entity.kind,
                name: entity.name.clone(),
            };
            let lost = UnverifiedChannel::lookup_failure(
                entity.clone(),
                OpeningStepFailure::Failed(lost_channel()),
            );
            assert_eq!(lost.current_context(), &expected);
            assert!(lost.downcast_ref::<lapin::Error>().is_some());
            assert!(attached_code(&lost).is_none());

            let elapsed = connect_timeout.elapsed("checking the destination");
            let overdue =
                UnverifiedChannel::lookup_failure(entity, OpeningStepFailure::Elapsed(elapsed));
            assert_eq!(overdue.current_context(), &expected);
            assert_eq!(
                overdue.downcast_ref::<DeadlineElapsed>().copied(),
                Some(elapsed)
            );
            assert!(attached_code(&overdue).is_none());
        }
    }

    /// What the broker answers a login or a channel with decides whether the emitter waits for the
    /// operator or tries again on its schedule.
    #[nervix_primitives::test]
    async fn a_resume_the_broker_refuses_is_classified_by_its_declared_outcome() {
        let resolver = LiteralAddressResolver::load().await;
        for (script, code, outcome) in [
            (
                Script::login(Step::Refuse {
                    code: 403,
                    text: "ACCESS_REFUSED - Login was refused using authentication mechanism PLAIN",
                }),
                "403",
                ConnectorOutcome::Misconfiguration,
            ),
            (
                Script::login(Step::Refuse {
                    code: 530,
                    text: "NOT_ALLOWED - vhost orders not found",
                }),
                "530",
                ConnectorOutcome::Transient,
            ),
            (
                Script::channel(Step::Refuse {
                    code: 504,
                    text: "CHANNEL_ERROR - the channel could not be opened",
                }),
                "504",
                ConnectorOutcome::Transient,
            ),
        ] {
            let broker = StandInBroker::start(vec![script]).await;
            let mut publisher = publisher_on(&broker, &resolver, queue());
            let Err(refused) = publisher.resume().await else {
                panic!("a broker that answers {code} opens no channel");
            };
            assert_eq!(
                refused.current_context().outcome(),
                outcome,
                "{code}: {refused:?}"
            );
            assert_eq!(
                attached_code(&refused).map(ExternalErrorCode::as_str),
                Some(code)
            );
            assert!(publisher.needs_resume());
            assert!(publisher.verify_destination().is_none());
            broker.every_connection_ended().await;
        }
    }

    /// A resume no broker answered takes its outcome from the opening failure itself, and carries no
    /// code.
    #[test]
    fn a_resume_no_broker_answered_follows_its_opening_failure() {
        for (opening, outcome) in [
            (
                EmitterOpenError::InvalidConfiguration {
                    connector: RABBITMQ,
                },
                ConnectorOutcome::Misconfiguration,
            ),
            (
                EmitterOpenError::Initialize {
                    connector: RABBITMQ,
                },
                ConnectorOutcome::Transient,
            ),
        ] {
            let resuming = RabbitMqPublisher::resume_failure(Report::new(opening));
            assert_eq!(resuming.current_context().outcome(), outcome);
            assert!(attached_code(&resuming).is_none());
        }
    }

    /// A channel the broker closed while the emitter wrote: its reply code says whether the setup is
    /// at fault, and a 404 names the exchange the publish was for. A queue emitter publishes to the
    /// default exchange, which a broker always has.
    #[test]
    fn a_channel_closed_beneath_a_write_is_classified_by_its_declared_outcome() {
        for (destination, kind, code, outcome, missing) in [
            (
                exchange(),
                AMQPErrorKind::Soft(AMQPSoftError::NOTFOUND),
                "404",
                ConnectorOutcome::Misconfiguration,
                Some("RABBITMQ EXCHANGE 'events' does not exist"),
            ),
            (
                queue(),
                AMQPErrorKind::Soft(AMQPSoftError::NOTFOUND),
                "404",
                ConnectorOutcome::Misconfiguration,
                None,
            ),
            (
                exchange(),
                AMQPErrorKind::Soft(AMQPSoftError::ACCESSREFUSED),
                "403",
                ConnectorOutcome::Misconfiguration,
                None,
            ),
            (
                queue(),
                AMQPErrorKind::Soft(AMQPSoftError::PRECONDITIONFAILED),
                "406",
                ConnectorOutcome::Transient,
                None,
            ),
            (
                queue(),
                AMQPErrorKind::Hard(AMQPHardError::CONNECTIONFORCED),
                "320",
                ConnectorOutcome::Transient,
                None,
            ),
        ] {
            let closed = RabbitMqChannel::closed_channel_error(
                &destination,
                protocol_error(kind, "the broker's reply text"),
            );
            assert_eq!(closed.current_context().outcome(), outcome, "{code}");
            assert_eq!(
                attached_code(&closed).map(ExternalErrorCode::as_str),
                Some(code)
            );
            let named = closed
                .downcast_ref::<MissingExternalEntity>()
                .map(ToString::to_string);
            assert_eq!(named.as_deref(), missing, "{code}");
            let answered = format!("RABBITMQ answered {code}: the broker's reply text");
            assert_eq!(
                closed
                    .downcast_ref::<BrokerAnswer>()
                    .map(ToString::to_string),
                Some(answered.clone())
            );
            let leading = closed
                .frames()
                .find_map(|frame| frame.downcast_ref::<String>());
            assert_eq!(leading, Some(&answered));
        }

        // A failure no broker answered keeps the driver's error, typed, and leads the report with it.
        let lost = RabbitMqChannel::closed_channel_error(&exchange(), lost_channel());
        assert_eq!(
            lost.current_context(),
            &EmitterWriteError::Publish {
                connector: RABBITMQ
            }
        );
        assert_eq!(
            lost.current_context().outcome(),
            ConnectorOutcome::Transient
        );
        assert!(attached_code(&lost).is_none());
        assert!(BrokerAnswer::beneath(&lost).is_none());
        assert_eq!(lost.downcast_ref::<lapin::Error>(), Some(&lost_channel()));
        assert_eq!(emitter_description(&lost), Some(lost_channel().to_string()));
    }

    #[test]
    fn connection_failures_start_as_configuration_or_initialization_failures() {
        let invalid =
            RabbitMqChannel::connect_error(Report::new(RabbitMqConnectError::InvalidCaCertificate));
        assert!(matches!(
            invalid.current_context(),
            EmitterOpenError::InvalidConfiguration {
                connector: RABBITMQ
            }
        ));

        let unresolved =
            RabbitMqChannel::connect_error(Report::new(RabbitMqConnectError::Resolve {
                host: "rabbitmq.nervix.test".to_string(),
                failure: DnsLookupFailure::NameNotFound,
            }));
        assert!(matches!(
            unresolved.current_context(),
            EmitterOpenError::Initialize {
                connector: RABBITMQ
            }
        ));
        let leading = unresolved
            .frames()
            .find_map(|frame| frame.downcast_ref::<String>());
        assert_eq!(
            leading.map(String::as_str),
            Some("resolving RABBITMQ host 'rabbitmq.nervix.test' failed: the name does not exist")
        );
        assert!(unresolved.downcast_ref::<RabbitMqConnectError>().is_some());

        let connect_timeout =
            nervix_connector::ConfiguredDeadline::connect(ClientConfigReader::for_connector::<
                RabbitMqDeclarations,
            >(&[]))
            .expect("a client without the key takes the default");
        let stalled = RabbitMqChannel::connect_error(
            Report::new(connect_timeout.elapsed("the TLS handshake with the broker"))
                .change_context(RabbitMqConnectError::TlsHandshake {
                    host: "rabbitmq.nervix.test".to_string(),
                }),
        );
        let leading = stalled
            .frames()
            .find_map(|frame| frame.downcast_ref::<String>());
        assert_eq!(
            leading.map(String::as_str),
            Some(
                "the TLS handshake with RABBITMQ host 'rabbitmq.nervix.test' failed: the TLS \
                 handshake with the broker did not finish within connect_timeout_ms 30s"
            )
        );
    }

    pub(super) fn timeout_ms(value: &str) -> Vec<ClientConfigEntry> {
        vec![ClientConfigEntry {
            key: "timeout_ms".to_string(),
            value: value.to_string(),
        }]
    }

    #[nervix_primitives::test]
    async fn a_no_ack_round_trip_the_broker_does_not_answer_ends_within_timeout_ms() {
        let entries = timeout_ms("50");
        let deadline = ConfiguredDeadline::timeout(ClientConfigReader::for_connector::<
            RabbitMqDeclarations,
        >(&entries))
        .assured("50 ms is a valid deadline")
        .assured("the entries set timeout_ms");

        let stalled =
            RabbitMqChannel::answered_within(Some(deadline), std::future::pending()).await;
        let Err(UnconfirmedStop::RoundTripElapsed(elapsed)) = stalled else {
            panic!("a round trip the broker never answers runs out of timeout_ms");
        };
        assert_eq!(
            (elapsed.key, elapsed.bound),
            (&ClientConfigKey::TIMEOUT, Duration::from_millis(50))
        );
        let report = RabbitMqChannel::round_trip_error(elapsed);
        assert!(matches!(
            report.current_context(),
            EmitterWriteError::Publish {
                connector: RABBITMQ
            }
        ));
        assert_eq!(
            report.downcast_ref::<DeadlineElapsed>().copied(),
            Some(elapsed)
        );
        let leading = report
            .frames()
            .find_map(|frame| frame.downcast_ref::<String>());
        assert_eq!(
            leading.map(String::as_str),
            Some("the round trip that ends a NO ACK write did not finish within timeout_ms 50ms")
        );

        for deadline in [Some(deadline), None] {
            let answered = RabbitMqChannel::answered_within(deadline, async { Ok(()) }).await;
            assert!(matches!(answered, Ok(())));
            let lost =
                RabbitMqChannel::answered_within(deadline, async { Err(lost_channel()) }).await;
            assert!(matches!(lost, Err(UnconfirmedStop::ChannelLost(_))));
        }
    }

    #[test]
    fn a_timeout_ms_that_breaks_the_deadline_rule_is_a_configuration_failure() {
        let entries = timeout_ms("0");
        let Err(invalid) = ConfiguredDeadline::timeout(ClientConfigReader::for_connector::<
            RabbitMqDeclarations,
        >(&entries)) else {
            panic!("zero milliseconds is not a deadline");
        };
        let report = RabbitMqChannel::configuration_error(invalid);
        assert!(matches!(
            report.current_context(),
            EmitterOpenError::InvalidConfiguration {
                connector: RABBITMQ
            }
        ));
        let leading = report
            .frames()
            .find_map(|frame| frame.downcast_ref::<String>());
        assert_eq!(
            leading.map(String::as_str),
            Some(
                "invalid client config key 'timeout_ms': not a positive whole number of \
                 milliseconds"
            )
        );
    }
}
