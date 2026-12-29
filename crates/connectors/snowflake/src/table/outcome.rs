//! What the end of a statement means for the rows of a write.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** What an insert's end proves about its rows, the reason a statement gives for not
//!   having done its work, the connector outcome of that reason by the entity's declared answers,
//!   and the code it is published with.
//! - **Depends on.** The answers of the SQL API and the vocabulary's declared answers.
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
    /// The request was refused with this HTTP status, so its statement was not taken.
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

    /// What the refusal is for the host, by the answers the entity declares. An answer it does not
    /// declare is transient, so its rows are never lost to a guess.
    pub(super) fn outcome(self) -> ConnectorOutcome {
        let declared = match self {
            Self::Statement(codes) => Self::declared_for(codes),
            Self::Request { status, .. } => SNOWFLAKE_ERROR_CODES
                .outcome_of(ExternalResponseCode::Number(u32::from(status.as_u16()))),
        };
        match declared {
            Some(outcome) => outcome,
            None => ConnectorOutcome::Transient,
        }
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
        let codes = match self {
            Self::Statement(codes) => Some(codes),
            Self::Request { codes, .. } => codes,
        };
        if let Some(codes) = codes
            && codes.code.is_some()
        {
            return ExternalErrorCode::new(codes.to_string());
        }
        match self {
            Self::Statement(_) => None,
            Self::Request { status, .. } => ExternalErrorCode::new(status.as_str()),
        }
    }

    /// Whether the request was refused because of its size alone.
    pub(super) fn is_too_large(self) -> bool {
        match self {
            Self::Statement(_) => false,
            Self::Request { status, .. } => status == StatusCode::PAYLOAD_TOO_LARGE,
        }
    }
}

/// What the latest attempt at a write shows about its rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Evidence {
    /// The insert finished and states this many appended rows.
    Appended(u64),
    /// The insert failed or was cancelled, so it appended nothing.
    Failed,
    /// Snowflake did not take the request of this attempt.
    NotTaken,
    /// Nothing certain.
    Unclear,
}

impl Evidence {
    /// What `end` shows, the end of an insert that was asked about.
    fn of(end: &error_stack::Result<StatementEnd<AppendedRows>, RequestError>) -> Self {
        let unanswered = match end {
            Ok(StatementEnd::Finished(AppendedRows(stated))) => return Self::Appended(*stated),
            Ok(StatementEnd::Failed(_) | StatementEnd::Cancelled(_)) => return Self::Failed,
            Ok(StatementEnd::Unknown) => return Self::Unclear,
            Err(unanswered) => unanswered,
        };
        match unanswered.current_context() {
            RequestError::NotSent => Self::NotTaken,
            RequestError::NoOutcome => match unanswered.downcast_ref::<AnswerError>() {
                Some(AnswerError::Refused { .. }) => Self::NotTaken,
                // A server or a proxy before it refuses a body for its size without taking it.
                Some(AnswerError::Undocumented {
                    status: StatusCode::PAYLOAD_TOO_LARGE,
                }) => Self::NotTaken,
                _ => Self::Unclear,
            },
            RequestError::Interrupted
            | RequestError::OutOfTime
            | RequestError::Oversized { .. }
            | RequestError::NoRoom { .. }
            | RequestError::Stopped => Self::Unclear,
        }
    }
}

/// What is known of a write after an attempt at it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WriteState {
    /// All of its rows are in the table.
    Written,
    /// None of its rows is in the table.
    NotWritten,
    /// Its rows may be in the table, so only the same write under the same key may be made.
    Open,
}

impl WriteState {
    /// What is known of a write of `rows` rows once its latest attempt gave `evidence`. `may_have`
    /// says whether Snowflake may have taken the write in an earlier attempt.
    fn after(evidence: Evidence, rows: NonZeroU64, may_have: bool) -> Self {
        match evidence {
            Evidence::Appended(stated) if stated == rows.get() => Self::Written,
            // The guard does not look at the rows, so it lets all of them through or none.
            Evidence::Appended(0) => Self::NotWritten,
            // No insert of these rows can append another number of them.
            Evidence::Appended(_) => Self::Open,
            // A repeated insert is not made again after it has succeeded, so one that was made and
            // failed has never succeeded.
            Evidence::Failed => Self::NotWritten,
            // The refusal of this request says nothing about an earlier one.
            Evidence::NotTaken if may_have => Self::Open,
            Evidence::NotTaken => Self::NotWritten,
            Evidence::Unclear => Self::Open,
        }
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
        let state = WriteState::after(Evidence::of(&end), rows, may_have);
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
