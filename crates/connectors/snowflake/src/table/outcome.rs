//! What the end of a statement means for the rows of a write.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** What the end of an insert shows about its rows, the reason a statement gives for not
//!   having done its work, the connector outcome of that reason by the entity's declared answers,
//!   and the code it is published with.
//! - **Depends on.** The answers of the SQL API, the vocabulary's declared answers and the judgment
//!   of what an attempt at a write proves.
//! - **Must not know.** SQL, Arrow, which rows a write carries, or when a write is made again.
//!
//! A write counts as made only when Snowflake states exactly as many appended rows as it carries.
//! It counts as not made only when an answer proves that. Everything in between stays open.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the outcomes of the Snowflake table emitter")
)]

use std::num::NonZeroU64;

use error_stack::Report;
use http::StatusCode;
use nervix_connector_snowflake_writes::{Evidence, WriteState};
use nervix_models::{
    ConnectorOutcome, ExternalErrorCode, ExternalResponseCode, SNOWFLAKE_ERROR_CODES,
};
use thiserror::Error;

use crate::sql_api::{
    AnswerError, Contradiction, OutcomeCodes, RequestError, ResultRows, StatementEnd,
    StatementOutput, StatementResult,
};

/// How many rows an insert says it appended, which is all that is kept of its result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct AppendedRows(u64);

impl AppendedRows {
    /// What `end` shows about the rows of a write, the end of an insert that was asked about.
    fn evidence(end: &error_stack::Result<StatementEnd<Self>, RequestError>) -> Evidence {
        let unanswered = match end {
            Ok(StatementEnd::Finished(Self(stated))) => return Evidence::Appended(*stated),
            Ok(StatementEnd::Failed(_) | StatementEnd::Cancelled(_)) => return Evidence::Failed,
            Ok(StatementEnd::Unknown) => return Evidence::Unclear,
            Err(unanswered) => unanswered,
        };
        match unanswered.current_context() {
            RequestError::NotSent | RequestError::NotSigned => Evidence::NotTaken,
            RequestError::NoOutcome => match unanswered.downcast_ref::<AnswerError>() {
                Some(AnswerError::Refused { .. }) => Evidence::NotTaken,
                // A server or a proxy before it refuses a body for its size without taking it.
                Some(AnswerError::Undocumented {
                    status: StatusCode::PAYLOAD_TOO_LARGE,
                }) => Evidence::NotTaken,
                _ => Evidence::Unclear,
            },
            RequestError::Interrupted
            | RequestError::OutOfTime
            | RequestError::Oversized { .. }
            | RequestError::NoRoom { .. }
            | RequestError::Stopped => Evidence::Unclear,
        }
    }
}

impl StatementOutput for AppendedRows {
    fn read(result: &StatementResult<'_>) -> error_stack::Result<Self, AnswerError> {
        Ok(Self(result.inserted_rows()?))
    }

    fn read_part(&mut self, _rows: ResultRows<'_>) -> error_stack::Result<(), AnswerError> {
        // The number of appended rows is a result of one row, which has no further part.
        Err(Report::new(AnswerError::Contradictory(Contradiction::Part)))
    }

    fn held_bytes(&self) -> u64 {
        0
    }
}

/// Why a statement did not do its work, or cannot be said to have done it.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub(super) enum StatementFailure {
    /// It failed, and changed nothing.
    #[error("the statement failed: {0}")]
    Failed(OutcomeCodes),
    /// It was ended because its attempt was out of time, and changed nothing. What the attempt
    /// waited for is beneath.
    #[error("the statement took too long and was cancelled")]
    Cancelled,
    /// Snowflake no longer has a statement it had.
    #[error("the statement is no longer known")]
    Forgotten,
    /// A request about the statement did not say how it ended. The [`RequestError`] is beneath.
    #[error("the request failed")]
    Request,
    /// An insert of `sent` rows states another number of appended rows.
    #[error("the statement states {stated} appended rows instead of {sent}")]
    Count { stated: u64, sent: u64 },
    /// The guard of an insert found another definition than the one that was checked.
    #[error("the table changed after it was checked, so no row was appended")]
    TableChanged,
}

impl StatementFailure {
    /// What a statement gave that finished, or why it gave nothing.
    pub(super) fn or_output<O>(
        end: error_stack::Result<StatementEnd<O>, RequestError>,
    ) -> error_stack::Result<O, Self> {
        match end {
            Ok(StatementEnd::Finished(output)) => Ok(output),
            Ok(StatementEnd::Failed(codes)) => Err(Report::new(Self::Failed(codes))),
            Ok(StatementEnd::Cancelled(late)) => Err(late.change_context(Self::Cancelled)),
            Ok(StatementEnd::Unknown) => Err(Report::new(Self::Forgotten)),
            Err(unanswered) => Err(unanswered.change_context(Self::Request)),
        }
    }
}

/// An answer in which Snowflake refuses something: a statement, or the request that carried it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Refusal<'a> {
    /// The statement was taken and failed.
    Statement(&'a OutcomeCodes),
    /// The request got this HTTP status and nothing about its statement.
    Request {
        status: StatusCode,
        codes: Option<&'a OutcomeCodes>,
    },
}

impl<'a> Refusal<'a> {
    /// The refusal `report` was made for, where one was its cause.
    pub(super) fn beneath<C>(report: &'a Report<C>) -> Option<Self> {
        for frame in report.frames() {
            if let Some(StatementFailure::Failed(codes)) = frame.downcast_ref() {
                return Some(Self::Statement(codes));
            }
            let Some(answer) = frame.downcast_ref::<AnswerError>() else {
                continue;
            };
            return match answer {
                AnswerError::Refused { status, codes }
                | AnswerError::Unavailable { status, codes } => Some(Self::Request {
                    status: *status,
                    codes: Some(codes),
                }),
                AnswerError::Undocumented { status } => Some(Self::Request {
                    status: *status,
                    codes: None,
                }),
                AnswerError::Malformed { .. } | AnswerError::Contradictory(_) => None,
            };
        }
        None
    }

    fn codes(self) -> Option<&'a OutcomeCodes> {
        match self {
            Self::Statement(codes) => Some(codes),
            Self::Request { codes, .. } => codes,
        }
    }

    /// The HTTP status of a refused request. That of a failed statement says no more than that it
    /// failed.
    fn status(self) -> Option<StatusCode> {
        match self {
            Self::Statement(_) => None,
            Self::Request { status, .. } => Some(status),
        }
    }

    /// What the refusal is for the host, by the answers the entity declares. Snowflake's codes say
    /// more than the HTTP status of a refused request, so they decide first. An answer the entity
    /// does not declare is transient, so its rows are never lost to a guess.
    pub(super) fn outcome(self) -> ConnectorOutcome {
        if let Some(codes) = self.codes()
            && let Some(outcome) = Self::declared_for(codes)
        {
            return outcome;
        }
        if let Some(status) = self.status() {
            let answer = ExternalResponseCode::Number(u32::from(status.as_u16()));
            if let Some(outcome) = SNOWFLAKE_ERROR_CODES.outcome_of(answer) {
                return outcome;
            }
        }
        ConnectorOutcome::Transient
    }

    /// Snowflake's own code says more than the SQLSTATE beside it, so it decides where it is
    /// declared. It is compared whole: a declared class of SQLSTATEs is a prefix, and one of
    /// Snowflake's codes can begin with the same digits.
    fn declared_for(codes: &OutcomeCodes) -> Option<ConnectorOutcome> {
        if let Some(code) = codes.code.as_deref() {
            for declared in SNOWFLAKE_ERROR_CODES.outcomes {
                if declared.answer == ExternalResponseCode::Code(code) {
                    return Some(declared.outcome);
                }
            }
        }
        let sql_state = codes.sql_state.as_deref()?;
        SNOWFLAKE_ERROR_CODES.outcome_of(ExternalResponseCode::Code(sql_state))
    }

    /// The code the refusal is published with, in the form the entity declares.
    pub(super) fn external_code(self) -> Option<ExternalErrorCode> {
        if let Some(codes) = self.codes()
            && codes.code.is_some()
        {
            return ExternalErrorCode::new(codes.to_string());
        }
        ExternalErrorCode::new(self.status()?.as_str())
    }

    /// Whether the request was refused because of its size alone.
    pub(super) fn is_too_large(self) -> bool {
        self.status() == Some(StatusCode::PAYLOAD_TOO_LARGE)
    }
}

/// A write after an attempt at it, with the reason where its rows are not known to be in the table.
#[derive(Debug)]
pub(super) enum AttemptedWrite {
    /// All of its rows are in the table.
    Written,
    /// None of its rows is in the table.
    NotWritten(Report<StatementFailure>),
    /// Its rows may be in the table, so only the same write under the same key may be made.
    Open(Report<StatementFailure>),
}

impl AttemptedWrite {
    /// A write of `rows` rows whose latest attempt ended with `end`. `may_have` says whether
    /// Snowflake may have taken the write before that.
    pub(super) fn after(
        end: error_stack::Result<StatementEnd<AppendedRows>, RequestError>,
        rows: NonZeroU64,
        may_have: bool,
    ) -> Self {
        let state = WriteState::after(AppendedRows::evidence(&end), rows, may_have);
        if state == WriteState::Written {
            return Self::Written;
        }
        let failure = match StatementFailure::or_output(end) {
            Ok(AppendedRows(0)) => Report::new(StatementFailure::TableChanged),
            Ok(AppendedRows(stated)) => Report::new(StatementFailure::Count {
                stated,
                sent: rows.get(),
            }),
            Err(failure) => failure,
        };
        match state {
            WriteState::NotWritten => Self::NotWritten(failure),
            WriteState::Written | WriteState::Open => Self::Open(failure),
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "outcome_tests.rs"]
mod tests;
