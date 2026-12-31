//! The outcome of one submitted batch, as a host reads it.
//!
//! - **Owns.** The outcome classes, refusals, batch defects, row results and uncertainties a
//!   host reads, and reading them and the server's messages from an outcome.
//! - **Depends on.** The Rust client's producer outcomes and the vocabulary's submission causes.
//! - **Must not know.** How the outcome was decided, or what a host does about it.

use nervix_client_core::{
    ClientBatchDefect, ClientProcessingFailure, ClientRowOutcome, ClientRowResult,
    ClientSubmissionRefusal, ClientSubmissionRows, ProducerOutcome, SubmissionUncertainty,
};

use crate::failure::{Failure, FailureKind};

/// What became of a submitted batch, with its stable values.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub enum SubmissionResult {
    NotAdmitted = 1,
    Completed = 2,
    RowOutcomes = 3,
    OutcomeUnknown = 4,
}

/// Why a batch was not admitted, with its stable values.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub enum SubmissionRefusal {
    InvalidBatch = 1,
    Suspended = 2,
    Busy = 3,
    Draining = 4,
    ProducerEnded = 5,
    CreditExceeded = 6,
}

impl From<ClientSubmissionRefusal> for SubmissionRefusal {
    fn from(refusal: ClientSubmissionRefusal) -> Self {
        match refusal {
            ClientSubmissionRefusal::InvalidBatch(_) => Self::InvalidBatch,
            ClientSubmissionRefusal::Suspended => Self::Suspended,
            ClientSubmissionRefusal::Busy => Self::Busy,
            ClientSubmissionRefusal::Draining => Self::Draining,
            ClientSubmissionRefusal::ProducerEnded => Self::ProducerEnded,
            ClientSubmissionRefusal::CreditExceeded => Self::CreditExceeded,
        }
    }
}

/// What made a refused batch invalid, with its stable values.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub enum BatchDefect {
    Malformed = 1,
    UnexpectedMessage = 2,
    Compressed = 3,
    SchemaMismatch = 4,
    NotOneBatch = 5,
    TooManyRows = 6,
    TooLarge = 7,
    InvalidData = 8,
}

impl From<ClientBatchDefect> for BatchDefect {
    fn from(defect: ClientBatchDefect) -> Self {
        match defect {
            ClientBatchDefect::Malformed => Self::Malformed,
            ClientBatchDefect::UnexpectedMessage => Self::UnexpectedMessage,
            ClientBatchDefect::Compressed => Self::Compressed,
            ClientBatchDefect::SchemaMismatch => Self::SchemaMismatch,
            ClientBatchDefect::NotOneBatch => Self::NotOneBatch,
            ClientBatchDefect::TooManyRows => Self::TooManyRows,
            ClientBatchDefect::TooLarge => Self::TooLarge,
            ClientBatchDefect::InvalidData => Self::InvalidData,
        }
    }
}

/// The result of a submitted row that did not complete, with stable values for hosts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub enum SubmissionRowResult {
    AckTimedOut = 1,
    Rejected = 2,
    Interrupted = 3,
    Throttled = 4,
    NotTaken = 5,
}

/// A typed row result read from its owning submission outcome.
#[derive(Debug, Clone, Copy)]
pub struct SubmissionRow<'a> {
    pub row: u32,
    pub result: SubmissionRowResult,
    pub message: &'a str,
    pub retry_after_nanos: Option<i64>,
}

impl<'a> From<&'a ClientRowOutcome> for SubmissionRow<'a> {
    fn from(entry: &'a ClientRowOutcome) -> Self {
        let (result, message, retry_after_nanos) = match &entry.result {
            ClientRowResult::Failed { failure, message } => {
                let result = match failure {
                    ClientProcessingFailure::AckTimedOut => SubmissionRowResult::AckTimedOut,
                    ClientProcessingFailure::Rejected => SubmissionRowResult::Rejected,
                };
                (result, message.as_str(), None)
            }
            ClientRowResult::Interrupted => (SubmissionRowResult::Interrupted, "", None),
            ClientRowResult::Throttled { retry_after } => (
                SubmissionRowResult::Throttled,
                "",
                Some(retry_after.nanoseconds()),
            ),
            ClientRowResult::NotTaken => (SubmissionRowResult::NotTaken, "", None),
        };
        Self {
            row: entry.row,
            result,
            message,
            retry_after_nanos,
        }
    }
}

/// Why no terminal result could be established for a batch, with its stable values.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub enum Uncertainty {
    OwnerLost = 2,
    SessionLost = 3,
}

impl From<SubmissionUncertainty> for Uncertainty {
    fn from(uncertainty: SubmissionUncertainty) -> Self {
        match uncertainty {
            SubmissionUncertainty::OwnerLost => Self::OwnerLost,
            SubmissionUncertainty::SessionLost => Self::SessionLost,
        }
    }
}

/// The terminal outcome of one submitted batch, which a host owns once it takes it.
#[derive(Debug)]
pub struct SubmissionOutcome {
    outcome: ProducerOutcome,
}

impl SubmissionOutcome {
    pub fn new(outcome: ProducerOutcome) -> Self {
        Self { outcome }
    }

    pub fn result(&self) -> SubmissionResult {
        match &self.outcome {
            ProducerOutcome::NotAdmitted { .. } => SubmissionResult::NotAdmitted,
            ProducerOutcome::Completed => SubmissionResult::Completed,
            ProducerOutcome::Rows(_) => SubmissionResult::RowOutcomes,
            ProducerOutcome::OutcomeUnknown { .. } => SubmissionResult::OutcomeUnknown,
        }
    }

    /// The server's bounded, non-sensitive description of the outcome; empty for a completed
    /// batch.
    pub fn message(&self) -> &str {
        match &self.outcome {
            ProducerOutcome::NotAdmitted { message, .. }
            | ProducerOutcome::OutcomeUnknown { message, .. } => message,
            ProducerOutcome::Completed | ProducerOutcome::Rows(_) => "",
        }
    }

    fn not_carried(&self, what: &str) -> Failure {
        Failure::new(
            FailureKind::Type,
            format!("a {:?} outcome carries no {what}", self.result()),
        )
    }

    fn refusal_cause(&self) -> Result<ClientSubmissionRefusal, Failure> {
        match &self.outcome {
            ProducerOutcome::NotAdmitted { refusal, .. } => Ok(*refusal),
            ProducerOutcome::Completed
            | ProducerOutcome::Rows(_)
            | ProducerOutcome::OutcomeUnknown { .. } => Err(self.not_carried("refusal")),
        }
    }

    pub fn refusal(&self) -> Result<SubmissionRefusal, Failure> {
        Ok(SubmissionRefusal::from(self.refusal_cause()?))
    }

    pub fn defect(&self) -> Result<BatchDefect, Failure> {
        match self.refusal_cause()? {
            ClientSubmissionRefusal::InvalidBatch(defect) => Ok(BatchDefect::from(defect)),
            ClientSubmissionRefusal::Suspended
            | ClientSubmissionRefusal::Busy
            | ClientSubmissionRefusal::Draining
            | ClientSubmissionRefusal::ProducerEnded
            | ClientSubmissionRefusal::CreditExceeded => Err(Failure::new(
                FailureKind::Type,
                "a refusal other than an invalid batch carries no defect",
            )),
        }
    }

    fn row_outcomes(&self) -> Option<&ClientSubmissionRows> {
        match &self.outcome {
            ProducerOutcome::Rows(rows) => Some(rows),
            _ => None,
        }
    }

    /// The submitted row count when the server returned individual results.
    pub fn row_count(&self) -> Option<u32> {
        self.row_outcomes().map(|rows| rows.row_count.get())
    }

    /// How many rows failed or were interrupted, in original row order.
    pub fn incomplete_count(&self) -> usize {
        self.incomplete().len()
    }

    pub fn incomplete(&self) -> impl ExactSizeIterator<Item = SubmissionRow<'_>> {
        let rows = match self.row_outcomes() {
            Some(rows) => rows.incomplete.as_slice(),
            None => &[],
        };
        rows.iter().map(SubmissionRow::from)
    }

    pub fn row(&self, position: usize) -> Result<SubmissionRow<'_>, Failure> {
        let rows = self
            .row_outcomes()
            .ok_or_else(|| self.not_carried("row outcomes"))?;
        let entry = rows.incomplete.get(position).ok_or_else(|| {
            Failure::new(
                FailureKind::Type,
                format!("row outcome position {position} is out of range"),
            )
        })?;
        Ok(SubmissionRow::from(entry))
    }

    /// The wait duration in nanoseconds for a `Throttled` row at `position`.
    pub fn row_retry_after_nanos(&self, position: usize) -> Result<i64, Failure> {
        let row = self.row(position)?;
        row.retry_after_nanos.ok_or_else(|| {
            Failure::new(
                FailureKind::Type,
                format!("a {:?} row outcome carries no retry_after", row.result),
            )
        })
    }

    pub fn uncertainty(&self) -> Result<Uncertainty, Failure> {
        match &self.outcome {
            ProducerOutcome::OutcomeUnknown { cause, .. } => Ok(Uncertainty::from(*cause)),
            ProducerOutcome::NotAdmitted { .. }
            | ProducerOutcome::Completed
            | ProducerOutcome::Rows(_) => Err(self.not_carried("uncertainty")),
        }
    }
}
