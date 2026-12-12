//! A publishing channel whose destination the broker has not confirmed yet.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The connection and channel an emitter opened and has yet to verify, the passive
//!   declaration that looks its queue or its exchange up, and what the broker's answer says about
//!   it.
//! - **Depends on.** The crate's opening connection, answer and channel-closure owners, the
//!   publisher's channel and destination, the connector contract's publishing mode and verification
//!   outcomes, and the outcomes the RabbitMQ vocabulary declares.
//! - **Must not know.** Records, what a publishing mode asks of a publish, confirmations, or the
//!   host's retry policy.
//!
//! The lookup runs on the channel the emitter is about to publish through, within what remains of
//! the client's `connect_timeout_ms`. Until the broker answers it, the connection stays in its
//! opening state: dropping it, because the lookup failed, ran out of the budget or was cancelled,
//! shuts its socket down.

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

use error_stack::Report;
use lapin::{
    ExchangeKind,
    options::{ExchangeDeclareOptions, QueueDeclareOptions},
    types::FieldTable,
};
use nervix_connector::{
    BrokerPublishingMode, EmitterOpenError, EmitterStartResult, EntityVerificationError,
    MissingExternalEntity,
};
use nervix_models::RABBITMQ_REPLY_CODES;

use super::{ChannelMode, RabbitMqChannel, RabbitMqDestination};
use crate::{
    answer::BrokerAnswer,
    channel_closure::ChannelClosures,
    connection::{OpeningConnection, OpeningStepFailure, PublishProgress, RabbitMqBroker},
};

/// A connection whose channel is open and whose destination the host has yet to verify.
pub(super) struct UnverifiedChannel {
    opening: OpeningConnection,
    closures: ChannelClosures,
    channel: lapin::Channel,
    mode: ChannelMode,
}

/// The connection and channel an emitter publishes through once its destination was found.
pub(super) struct VerifiedChannel {
    pub(super) connection: lapin::Connection,
    pub(super) closures: ChannelClosures,
    pub(super) channel: lapin::Channel,
    pub(super) mode: ChannelMode,
}

impl UnverifiedChannel {
    /// Connects and opens the channel the emitter publishes through, every step within the client's
    /// `connect_timeout_ms`.
    pub(super) async fn open(
        broker: &RabbitMqBroker,
        mode: BrokerPublishingMode,
    ) -> EmitterStartResult<Self> {
        let (opening, channel_mode) = match mode {
            BrokerPublishingMode::NoAck => {
                let progress = PublishProgress::default();
                let opening = broker.connect_observing_publishes(progress.clone()).await;
                (opening, ChannelMode::NoAck(progress))
            }
            BrokerPublishingMode::Ack(confirmation) => {
                let opening = broker.connect().await;
                (opening, ChannelMode::Ack(confirmation))
            }
        };
        let opening = opening.map_err(RabbitMqChannel::connect_error)?;
        let closures = ChannelClosures::listen(opening.connection());
        let channel = opening
            .within_budget(
                "opening the publishing channel",
                RabbitMqChannel::open_channel(opening.connection(), mode),
            )
            .await
            .map_err(|failure| {
                failure.beneath(EmitterOpenError::Initialize {
                    connector: crate::CONNECTOR.keyword(),
                })
            })?;
        Ok(Self {
            opening,
            closures,
            channel,
            mode: channel_mode,
        })
    }

    /// Looks `destination` up with a passive declaration, which creates nothing and changes nothing,
    /// and hands the channel over once the broker found it.
    pub(super) async fn verify(
        self,
        destination: &RabbitMqDestination,
    ) -> Result<VerifiedChannel, Report<EntityVerificationError>> {
        let Self {
            opening,
            closures,
            channel,
            mode,
        } = self;
        let lookup = match destination {
            RabbitMqDestination::Queue(queue) => {
                let declared = opening
                    .within_budget(
                        "checking the queue",
                        channel.queue_declare(
                            queue.as_str().into(),
                            QueueDeclareOptions {
                                passive: true,
                                ..Default::default()
                            },
                            FieldTable::default(),
                        ),
                    )
                    .await;
                declared.map(|_queue| ())
            }
            RabbitMqDestination::Exchange(exchange) => {
                // A passive declaration only looks the exchange up, so the broker reads no type.
                opening
                    .within_budget(
                        "checking the exchange",
                        channel.exchange_declare(
                            exchange.as_str().into(),
                            ExchangeKind::Direct,
                            ExchangeDeclareOptions {
                                passive: true,
                                ..Default::default()
                            },
                            FieldTable::default(),
                        ),
                    )
                    .await
            }
        };
        match lookup {
            Ok(()) => Ok(VerifiedChannel {
                connection: opening.opened(),
                closures,
                channel,
                mode,
            }),
            Err(failure) => Err(Self::lookup_failure(destination.entity(), failure)),
        }
    }

    /// The failed lookup of `entity`: the broker's answer names it missing or refused, and any other
    /// failure leaves the lookup undecided. The failure stays the typed cause beneath it, and a reply
    /// code the broker answered with is the emitter's external code.
    pub(super) fn lookup_failure(
        entity: MissingExternalEntity,
        failure: OpeningStepFailure,
    ) -> Report<EntityVerificationError> {
        let undecided = EntityVerificationError::Unavailable {
            kind: entity.kind,
            name: entity.name.clone(),
        };
        let error = match failure {
            OpeningStepFailure::Failed(error) => error,
            OpeningStepFailure::Elapsed(elapsed) => {
                return Report::new(elapsed).change_context(undecided);
            }
        };
        let Some(answer) = BrokerAnswer::of(&error) else {
            return Report::new(error).change_context(undecided);
        };
        let code = answer.external_code();
        let verification = answer.verification(entity, RABBITMQ_REPLY_CODES.outcomes);
        let report = Report::new(answer).change_context(verification);
        match code {
            Some(code) => report.attach(code),
            None => report,
        }
    }
}
