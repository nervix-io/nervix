//! An answer that did not take the envelope it answers, and what it means for the event.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The classification of such an answer by its status, the rejection or the failure it
//!   ends its event's attempt with, and the status as that failure's typed cause and external code.
//! - **Depends on.** The outcomes the Sentry vocabulary declares, the vocabulary's external codes
//!   and timestamps, the connector contract's write failures and rejections, the back-off hint its
//!   emitter reads from the answer's headers, `reqwest`'s status and header types, `error-stack`
//!   and `thiserror`.
//! - **Must not know.** How an envelope is prepared or sent, other records of its write, or the
//!   host's retry policy.
//!
//! # One reading of every answer
//!
//! Sentry answers each envelope with one HTTP status, and the status alone decides the event the
//! envelope carries, by the outcome the event entity declares for it. A status the entity declares
//! nothing for is transient, such as a server error or a redirect, so its event stays and is sent
//! again. Only a transient answer keeps the back-off hint its headers state: a rejected event is
//! final, and the time a server names never ends a misconfiguration.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use error_stack::Report;
use nervix_connector::{
    EmitterRecord, EmitterRecordId, EmitterWriteError, EmitterWriteResult, RejectedEmitterMember,
};
use nervix_models::{
    ConnectorOutcome, ExternalErrorCode, ExternalResponseCode, SENTRY_EVENT_STATUS_CODES, Timestamp,
};
use reqwest::{StatusCode, header::HeaderMap};
use thiserror::Error;

use super::SentryEventEmitter;

/// Why an answer left its event unsent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error("Sentry envelope request returned HTTP status {status}")]
pub(super) struct UnsentEnvelope {
    status: StatusCode,
}

/// An answer that did not take the envelope it answers.
#[derive(Debug, Clone, Copy)]
pub(super) struct RefusedEnvelope<'answer> {
    pub(super) status: StatusCode,
    pub(super) headers: &'answer HeaderMap,
    /// The actual UTC at which the answer arrived, which a `Retry-After` date is taken against.
    pub(super) received_at: Timestamp,
}

impl RefusedEnvelope<'_> {
    /// What the status says of the event: the outcome the event entity declares for it, and a
    /// transient one where the entity declares none.
    fn outcome(&self) -> ConnectorOutcome {
        let answer = ExternalResponseCode::Number(u32::from(self.status.as_u16()));
        match SENTRY_EVENT_STATUS_CODES.outcome_of(answer) {
            Some(declared) => declared,
            None => ConnectorOutcome::Transient,
        }
    }

    /// The status as `error.external_code` holds it: its three decimal digits, such as `400`.
    fn external_code(&self) -> Option<ExternalErrorCode> {
        ExternalErrorCode::new(self.status.as_str())
    }

    /// Settles `record`, whose envelope this answers: its rejection where its own event is refused
    /// for good, and otherwise the failure that leaves it, and every later record of its write,
    /// unsent.
    pub(super) fn settle(
        &self,
        record: &EmitterRecord,
    ) -> EmitterWriteResult<RejectedEmitterMember<EmitterRecordId>> {
        let connector = SentryEventEmitter::connector_label();
        match self.outcome() {
            ConnectorOutcome::RecordRejection => Ok(self.rejection(record)),
            ConnectorOutcome::Misconfiguration => {
                Err(self.unsent(EmitterWriteError::Misconfigured { connector }))
            }
            ConnectorOutcome::Transient => {
                let failure = self.unsent(EmitterWriteError::Publish { connector });
                match SentryEventEmitter::backoff_hint(self.headers, self.received_at) {
                    Some(hint) => Err(failure.attach(hint)),
                    None => Err(failure),
                }
            }
        }
    }

    /// The rejection of `record`. A `413` refuses an event larger than Sentry takes.
    fn rejection(&self, record: &EmitterRecord) -> RejectedEmitterMember<EmitterRecordId> {
        let message = format!("Sentry rejected the event with HTTP status {}", self.status);
        let code = self.external_code();
        if self.status == StatusCode::PAYLOAD_TOO_LARGE {
            return record.over_destination_limit(message, code);
        }
        record.rejected(message, code)
    }

    /// The failure that leaves the event unsent, reported as `context`. The status stays with it, so
    /// an event the emitter gives up on names it as `error.external_code`.
    fn unsent(&self, context: EmitterWriteError) -> Report<EmitterWriteError> {
        let cause = UnsentEnvelope {
            status: self.status,
        };
        let description = cause.to_string();
        let mut failure = Report::new(cause).change_context(context);
        if let Some(code) = self.external_code() {
            failure = failure.attach(code);
        }
        failure.attach_printable(description)
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests;
