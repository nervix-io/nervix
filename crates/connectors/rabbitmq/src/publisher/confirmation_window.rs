//! Attribution of RabbitMQ returns across a group of broker replies.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Attribution of every return before any positive mandatory answer is reported
//!   delivered.
//! - **Depends on.** The shared confirmation window, the publisher's messages and outcomes, and
//!   the Lapin confirmation contract.
//! - **Must not know.** Graph state, retry scheduling, another window, or the driver's locks.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the publisher confirmation boundary")
)]

use std::{
    collections::{BTreeMap, VecDeque},
    future::Future,
};

use error_stack::Report;
use lapin::{Confirmation, message::BasicReturnMessage, types::ShortString};
use meticulous::OptionExt as _;
use nervix_connector::{
    ConfirmationGroupEnd, ConfirmationWindow, EmitterRecordId, EmitterWriteError,
    EmitterWriteResult, PerRecordOutcome,
};
use nervix_models::ConnectorKind;
use thiserror::Error;

use super::{AnsweredMessage, ConfirmedStop, RABBITMQ, RabbitMqChannel, RabbitMqMessage};

#[cfg(all(test, not(feature = "shuttle")))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "ordinary confirmation-owner tests")
)]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "modeled confirmation-owner tests")
)]
mod shuttle_tests;

/// Whether every positive mandatory answer has a decidable per-record outcome.
pub(super) enum PositiveAnswerAttribution {
    Decided,
    Incomplete,
}

impl PositiveAnswerAttribution {
    pub(super) fn require_decided(self) -> EmitterWriteResult<()> {
        match self {
            Self::Decided => Ok(()),
            Self::Incomplete => Err(RabbitMqConfirmationError::IncompleteAttribution.report()),
        }
    }
}

impl RabbitMqChannel {
    /// A positive mandatory confirm can be attributed only after reading the whole group.
    /// An interruption still settles returns and safe answers the driver already supplied.
    pub(super) async fn settle_confirmation_group<A>(
        window: &mut ConfirmationWindow<A, RabbitMqMessage, ()>,
        exchange: &str,
        outcome: &mut PerRecordOutcome<EmitterRecordId>,
    ) -> Result<(), ConfirmedStop>
    where
        A: Future<Output = lapin::Result<Confirmation>> + Unpin,
    {
        let group = window.read_group().await;
        match group.end {
            ConfirmationGroupEnd::Answered => {
                let attribution = Self::settle_answered(exchange, &group.replies, outcome)
                    .map_err(ConfirmedStop::Failed)?;
                attribution.require_decided().map_err(ConfirmedStop::Failed)
            }
            ConfirmationGroupEnd::TimedOut(error) => {
                Self::settle_answered(exchange, &group.replies, outcome)
                    .map_err(ConfirmedStop::Failed)?;
                Err(ConfirmedStop::Failed(Self::confirmation_window_error(
                    error,
                )))
            }
            ConfirmationGroupEnd::AnswerFailed(observed) => Err(ConfirmedStop::ChannelLost {
                observed,
                answered: group.replies,
            }),
        }
    }
}

#[derive(Debug, Error)]
enum RabbitMqConfirmationError {
    #[error(
        "{connector} returned a message this window did not publish, with reply code {reply_code}: \
         {reply_text}", connector = ConnectorKind::RabbitMq
    )]
    UnattributedReturn {
        reply_code: u16,
        reply_text: ShortString,
    },
    #[error("{connector} publisher confirm returned nack", connector = ConnectorKind::RabbitMq)]
    Nack,
    #[error("{connector} publisher confirms were not enabled", connector = ConnectorKind::RabbitMq)]
    NotRequested,
    #[error(
        "{connector} confirmation window ended before mandatory returns could be fully attributed",
        connector = ConnectorKind::RabbitMq
    )]
    IncompleteAttribution,
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct ReturnKey<'a> {
    routing_key: &'a str,
    body: &'a [u8],
}

struct ReturnedRecord<'a> {
    message: &'a RabbitMqMessage,
    answer: &'a Option<Confirmation>,
    returned: Option<&'a BasicReturnMessage>,
}

impl ReturnedRecord<'_> {
    fn settle(
        self,
        complete: bool,
        outcome: &mut PerRecordOutcome<EmitterRecordId>,
    ) -> EmitterWriteResult<PositiveAnswerAttribution> {
        if let Some(returned) = self.returned {
            outcome.reject(self.message.record.rejected(
                RabbitMqChannel::returned_message_reason(returned),
                super::reply_code(returned.reply_code),
            ));
            return Ok(PositiveAnswerAttribution::Decided);
        }
        match self.answer {
            Some(Confirmation::Ack(_)) => {
                // A return for an acknowledged mandatory message can still be hidden in a future
                // that failed or did not resolve. Keep that record for the host's retry.
                if complete || !self.message.record.envelope.mandatory {
                    outcome.deliver(self.message.record.id);
                    Ok(PositiveAnswerAttribution::Decided)
                } else {
                    Ok(PositiveAnswerAttribution::Incomplete)
                }
            }
            Some(Confirmation::Nack(_)) => Err(RabbitMqConfirmationError::Nack.report()),
            Some(Confirmation::NotRequested) => {
                Err(RabbitMqConfirmationError::NotRequested.report())
            }
            None => Ok(PositiveAnswerAttribution::Decided),
        }
    }
}

impl RabbitMqConfirmationError {
    /// The failure this is. A return no message of the window carries keeps the broker's reply
    /// code, so a write the emitter gives up on names it as `error.external_code`.
    fn report(self) -> Report<EmitterWriteError> {
        let message = self.to_string();
        let code = match &self {
            Self::UnattributedReturn { reply_code, .. } => super::reply_code(*reply_code),
            Self::Nack | Self::NotRequested | Self::IncompleteAttribution => None,
        };
        let mut failure = Report::new(self).change_context(EmitterWriteError::Publish {
            connector: RABBITMQ,
        });
        if let Some(code) = code {
            failure = failure.attach(code);
        }
        failure.attach_printable(message)
    }

    fn unattributed(returned: &BasicReturnMessage) -> Report<EmitterWriteError> {
        Self::UnattributedReturn {
            reply_code: returned.reply_code,
            reply_text: returned.reply_text.clone(),
        }
        .report()
    }
}

impl RabbitMqChannel {
    /// At most one window's messages, each settled once. Returned-message attachment and the
    /// publisher acknowledgement are independent facts; only message content attributes a return.
    pub(super) fn settle_answered(
        exchange: &str,
        answered: &[AnsweredMessage],
        outcome: &mut PerRecordOutcome<EmitterRecordId>,
    ) -> EmitterWriteResult<PositiveAnswerAttribution> {
        let mut records: Vec<_> = answered
            .iter()
            .map(|entry| ReturnedRecord {
                message: &entry.record,
                answer: &entry.answer,
                returned: None,
            })
            .collect();
        let mut candidates: BTreeMap<ReturnKey<'_>, VecDeque<&mut ReturnedRecord<'_>>> =
            BTreeMap::new();
        for target in &mut records {
            let message = target.message;
            if !message.record.envelope.mandatory {
                continue;
            }
            let key = ReturnKey {
                routing_key: message.routing_key.as_str(),
                body: &message.record.payload,
            };
            candidates.entry(key).or_default().push_back(target);
        }
        for entry in answered {
            let Some(Confirmation::Ack(Some(returned)) | Confirmation::Nack(Some(returned))) =
                &entry.answer
            else {
                continue;
            };
            if returned.delivery.exchange.as_str() != exchange {
                return Err(RabbitMqConfirmationError::unattributed(returned));
            }
            let key = ReturnKey {
                routing_key: returned.delivery.routing_key.as_str(),
                body: &returned.delivery.data,
            };
            let Some(bucket) = candidates.get_mut(&key) else {
                return Err(RabbitMqConfirmationError::unattributed(returned));
            };
            // Only identical routing keys and bodies share this bucket. The remaining exact
            // properties comparison is bounded by the configured confirmation window's members.
            let Some(index) = bucket
                .iter()
                .position(|target| target.message.is_returned_by(exchange, returned))
            else {
                return Err(RabbitMqConfirmationError::unattributed(returned));
            };
            let target = bucket.remove(index).verified(
                "the matching index came from this same bucket, with no intervening mutation",
            );
            target.returned = Some(returned);
        }
        drop(candidates);
        let complete = answered.iter().all(|entry| entry.answer.is_some());
        let mut failure = None;
        let mut attribution = PositiveAnswerAttribution::Decided;
        for record in records {
            match record.settle(complete, outcome) {
                Ok(PositiveAnswerAttribution::Decided) => {}
                Ok(PositiveAnswerAttribution::Incomplete) => {
                    attribution = PositiveAnswerAttribution::Incomplete;
                }
                Err(error) => {
                    failure.get_or_insert(error);
                }
            }
        }
        match failure {
            Some(error) => Err(error),
            None => Ok(attribution),
        }
    }
}
