//! What a RabbitMQ broker's answer means for the work it answers.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Reading the reply code and the reply text the broker closed a channel or a connection
//!   with, the outcome an entity declares for them, what they say about an entity a step looked up,
//!   and the typed cause a failed operation keeps: the answer, or the driver's error where no broker
//!   answered.
//! - **Depends on.** Lapin's errors, the connector contract's verification outcomes, and the
//!   connector kind and the outcomes the RabbitMQ vocabulary declares.
//! - **Must not know.** Records, publishing modes, consumers, or the host's retry policy.
//!
//! # One reading of every answer
//!
//! RabbitMQ refuses a step by closing what it arrived on, and names the refusal with a reply code
//! and a reply text: a `channel.close` for a declaration, a consumer or a publish, and a
//! `connection.close` for a login. The code decides where the entity declares an outcome for it. A
//! code that covers several refusals, such as 406, is told apart by the text the entity declares,
//! because AMQP carries nothing else. An answer the entity declares nothing for is transient, and so
//! is a failure without an answer, such as a lost connection or an elapsed deadline, which says
//! nothing about the setup. The answer is the typed cause of the failure it ends a step with. The
//! driver's error that carries it prints its own cause, so a report that kept that error would show
//! the answer twice. A failure no broker answered keeps the driver's own error, typed, where the
//! answer would be.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::input(plans, reason = "connector host supplies validated plans")
)]

use error_stack::{Context, Report};
use lapin::{
    ErrorKind,
    protocol::{AMQPError, AMQPErrorKind, AMQPSoftError},
};
use nervix_connector::{EntityVerificationError, MissingExternalEntity};
use nervix_models::{
    ConnectorOutcome, ExternalErrorCode, ExternalOutcomeDeclaration, ExternalResponseCode,
};
use thiserror::Error;

/// The reply code and the reply text the broker closed a channel or a connection with.
#[derive(Debug, Clone, PartialEq, Error)]
#[error(
    "{connector} answered {}: {}",
    .close.get_id(),
    .close.get_message(),
    connector = crate::CONNECTOR
)]
pub(crate) struct BrokerAnswer {
    close: AMQPError,
}

impl BrokerAnswer {
    /// The answer `error` carries, and nothing for a failure no broker answered, such as a lost
    /// connection or a call on a channel that is already gone.
    pub(crate) fn of(error: &lapin::Error) -> Option<Self> {
        let ErrorKind::ProtocolError(close) = error.kind() else {
            return None;
        };
        Some(Self {
            close: close.clone(),
        })
    }

    /// The answer beneath `report`. Every owner keeps the answer itself, never the driver's error
    /// that carries it, so a report without one ended on a failure no broker answered.
    pub(crate) fn beneath<C>(report: &Report<C>) -> Option<Self> {
        report.downcast_ref::<Self>().cloned()
    }

    /// `error`, which ended an operation, as the typed cause beneath `context`, the operation's
    /// own failure: the broker's answer where the broker refused the operation, and otherwise the
    /// driver's error, which no answer explains.
    pub(crate) fn cause_beneath<C: Context>(error: lapin::Error, context: C) -> Report<C> {
        match Self::of(&error) {
            Some(answer) => Report::new(answer).change_context(context),
            None => Report::new(error).change_context(context),
        }
    }

    /// The reply code, as AMQP numbers it.
    pub(crate) fn code(&self) -> u16 {
        self.close.get_id()
    }

    /// The reply text, which every broker writes for people and which alone tells apart the
    /// refusals one code covers.
    pub(crate) fn text(&self) -> &str {
        self.close.get_message().as_str()
    }

    /// The reply code as `error.external_code` holds it: its decimal value, such as `403`.
    pub(crate) fn external_code(&self) -> Option<ExternalErrorCode> {
        ExternalErrorCode::new(self.code().to_string())
    }

    /// Whether the broker has no entity of the name it was asked for.
    pub(crate) fn is_not_found(&self) -> bool {
        *self.close.kind() == AMQPErrorKind::Soft(AMQPSoftError::NOTFOUND)
    }

    /// Whether the broker refused something a precondition of it ruled out, of which the reply text
    /// alone says what.
    pub(crate) fn is_failed_precondition(&self) -> bool {
        *self.close.kind() == AMQPErrorKind::Soft(AMQPSoftError::PRECONDITIONFAILED)
    }

    /// The outcome `declared` gives this answer, by its code and otherwise by its text. An answer it
    /// names neither way is transient.
    pub(crate) fn outcome(&self, declared: &[ExternalOutcomeDeclaration]) -> ConnectorOutcome {
        let code = ExternalResponseCode::Number(self.code().into());
        if let Some(outcome) = ExternalOutcomeDeclaration::outcome_of(declared, code) {
            return outcome;
        }
        let text = ExternalResponseCode::Text(self.text());
        match ExternalOutcomeDeclaration::outcome_of(declared, text) {
            Some(outcome) => outcome,
            None => ConnectorOutcome::Transient,
        }
    }

    /// What this answer to a lookup of `entity` says about it: that the broker does not have it, that
    /// the client may not reach it, or that the lookup decided nothing.
    pub(crate) fn verification(
        &self,
        entity: MissingExternalEntity,
        declared: &[ExternalOutcomeDeclaration],
    ) -> EntityVerificationError {
        if self.is_not_found() {
            return EntityVerificationError::Missing(entity);
        }
        let MissingExternalEntity { kind, name } = entity;
        match self.outcome(declared) {
            ConnectorOutcome::Misconfiguration => EntityVerificationError::Refused { kind, name },
            ConnectorOutcome::RecordRejection | ConnectorOutcome::Transient => {
                EntityVerificationError::Unavailable { kind, name }
            }
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests;
