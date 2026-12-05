//! What the SQS queue service's answer means for the work it answers.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** Reading the error code and the message the queue service refused a request or one
//!   entry of a batch request with, and whose fault it says the refusal was; the outcome an entity
//!   declares for that answer; and what the answer says about a queue a lookup asked for.
//! - **Depends on.** The AWS SDK's error metadata and batch entries, the connector contract's
//!   verification outcomes, and the outcomes the SQS vocabulary declares.
//! - **Must not know.** Records, the contents of a request, receipt handles, or the host's retry
//!   policy.
//!
//! # One reading of every answer
//!
//! The queue service refuses a request, or one entry of a batch request, with an error code and a
//! message. The code decides where the entity declares an outcome for it. A code that covers
//! several refusals, such as `InvalidParameterValue`, is told apart by the text the entity
//! declares, because the service's answer carries nothing else. An answer the entity declares
//! nothing for is transient, and so is a failure without an answer, such as a request no response
//! answered or a deadline that ran out, which says nothing about the setup.
//!
//! The service also says whose fault a refusal was: a batch entry by its `SenderFault`, and a
//! request, when the service stays compatible with the query protocol as AWS does, by the type in
//! its `x-amzn-query-error` header. A refusal the service puts down to its own side is transient
//! whatever its code, because nothing the sender changes would make it succeed.
//!
//! The answer is the typed cause of the failure it ends a step with. It never prints the service's
//! message, which can repeat what the request carried, only the request and the code, neither as
//! its description nor when it is debugged.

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

use std::fmt;

use aws_sdk_sqs::{error::ProvideErrorMetadata, types::BatchResultErrorEntry};
use error_stack::{Context, Report};
use nervix_connector::{EntityVerificationError, MissingExternalEntity};
use nervix_models::{
    ConnectorOutcome, ExternalErrorCode, ExternalOutcomeDeclaration, ExternalResponseCode,
};
use thiserror::Error;

use crate::queue::connection::SqsRequest;

/// The extra field of an answer's metadata that holds the fault the query-compatible header names.
const QUERY_ERROR_FAULT: &str = "type";
/// The fault the query-compatible header names when the service puts a refusal down to its own
/// side.
const SERVICE_FAULT: &str = "Receiver";

/// Whose fault the queue service says a refusal was.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SqsFault {
    /// The sender's, or the service named no fault, so the code alone decides.
    Sender,
    /// The service's own, so the refusal is transient whatever its code.
    Service,
}

/// One answer the queue service refused a request, or one entry of a batch request, with.
#[derive(Clone, PartialEq, Eq, Error)]
#[error("{}: the queue service answered {}", .request.failure(), .code.as_str())]
pub(crate) struct SqsAnswer {
    /// The request the answer refused, or whose entry it refused.
    request: SqsRequest,
    code: ExternalErrorCode,
    /// The message the service wrote, which alone tells apart the refusals one code covers. It is
    /// never printed, because it can repeat what the request carried.
    message: Option<String>,
    fault: SqsFault,
}

impl SqsAnswer {
    /// The answer `error`, the service's refusal of `request`, names, and nothing for one that
    /// names no code.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "reads the code, message and fault the external AWS SDK \
                                   parsed from the queue service's error answer; no internal \
                                   runtime ownership is inferred")
    )]
    pub(crate) fn of_request(
        request: SqsRequest,
        error: &impl ProvideErrorMetadata,
    ) -> Option<Self> {
        let code = ExternalErrorCode::new(error.code()?)?;
        let fault = match error.meta().extra(QUERY_ERROR_FAULT) {
            Some(SERVICE_FAULT) => SqsFault::Service,
            Some(_) | None => SqsFault::Sender,
        };
        Some(Self {
            request,
            code,
            message: error.message().map(ToOwned::to_owned),
            fault,
        })
    }

    /// The answer the service refused one entry of the batch `request` with, and nothing for an
    /// entry that names no code.
    pub(crate) fn of_entry(request: SqsRequest, entry: &BatchResultErrorEntry) -> Option<Self> {
        let code = ExternalErrorCode::new(entry.code())?;
        let fault = if entry.sender_fault() {
            SqsFault::Sender
        } else {
            SqsFault::Service
        };
        Some(Self {
            request,
            code,
            message: entry.message().map(ToOwned::to_owned),
            fault,
        })
    }

    /// The answer beneath `report`, when the failure it reports was one.
    pub(crate) fn beneath<C>(report: &Report<C>) -> Option<&Self> {
        report.downcast_ref::<Self>()
    }

    /// The code as `error.external_code` holds it, such as `InvalidParameterValue`.
    pub(crate) fn external_code(&self) -> ExternalErrorCode {
        self.code.clone()
    }

    /// The service's code without the response text that may quote a message.
    pub(crate) fn code(&self) -> &str {
        self.code.as_str()
    }

    /// A report of `context` whose typed cause is this answer, which its message names, with the
    /// answer's code beside it as `error.external_code`.
    pub(crate) fn report<C: Context>(&self, context: C) -> Report<C> {
        Report::new(self.clone())
            .attach(self.external_code())
            .change_context(context)
            .attach_printable(self.to_string())
    }

    /// The outcome `declared` gives this answer, by its code and, where a declaration names one, by
    /// a fragment of its message. A refusal the service puts down to its own side, and an answer
    /// `declared` names no way, are transient.
    pub(crate) fn outcome(&self, declared: &[ExternalOutcomeDeclaration]) -> ConnectorOutcome {
        if self.fault == SqsFault::Service {
            return ConnectorOutcome::Transient;
        }
        let answer = match self.message.as_deref() {
            Some(text) => ExternalResponseCode::CodeWithText {
                code: self.code.as_str(),
                text,
            },
            None => ExternalResponseCode::Code(self.code.as_str()),
        };
        match ExternalOutcomeDeclaration::outcome_of(declared, answer) {
            Some(outcome) => outcome,
            None => ConnectorOutcome::Transient,
        }
    }

    /// Whether the service has no queue the request named, in either of the forms the vocabulary
    /// declares for it.
    pub(crate) fn names_a_missing_queue(&self) -> bool {
        matches!(
            self.code.as_str(),
            nervix_models::SQS_NON_EXISTENT_QUEUE_CODE
                | nervix_models::SQS_QUEUE_DOES_NOT_EXIST_CODE
        )
    }

    /// Whether the service refused a message as longer than the queue accepts, which is over the
    /// destination's limit rather than a value the queue cannot hold.
    pub(crate) fn is_message_too_long(&self) -> bool {
        self.code.as_str() == nervix_models::SQS_MESSAGE_TOO_LONG_CODE
    }

    /// Why the service refused the one message this answer names, worded the same whichever request
    /// shape carried it.
    pub(crate) fn refusal_reason(&self) -> String {
        format!(
            "the queue service refused the message with {}",
            self.code.as_str()
        )
    }

    /// What this answer to a lookup of `entity` says about it: that the service does not have it,
    /// that the client may not reach it, or that the lookup decided nothing.
    pub(crate) fn verification(
        &self,
        entity: MissingExternalEntity,
        declared: &[ExternalOutcomeDeclaration],
    ) -> EntityVerificationError {
        if self.names_a_missing_queue() {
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

/// Shows everything but the service's message, which can repeat what the request carried.
impl fmt::Debug for SqsAnswer {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SqsAnswer")
            .field("request", &self.request)
            .field("code", &self.code)
            .field("fault", &self.fault)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "answer_tests.rs"]
mod tests;
