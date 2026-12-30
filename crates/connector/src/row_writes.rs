//! The contract of an emitter whose destination takes one write of mapped rows whole or not at all,
//! and which asks about that same write again when its answer never arrives.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The row write emitter trait, the key a write keeps for as long as nobody knows its
//!   outcome, the writes an emitter plans from mapped rows, and what a destination's answer says of
//!   a write: it took every row, it took none because of rows it names or of data it does not place
//!   in a row, or it took none for a reason outside the rows.
//! - **Depends on.** The emitter contract's lifecycle, mapped rows, identities, rejections and write
//!   failures, and the primitive boundary's time-ordered UUID.
//! - **Must not know.** How an emitter encodes, measures or submits a write, which destination takes
//!   it, or how the host keeps a write, divides a refused one or paces its retries.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::num::NonZeroUsize;

use async_trait::async_trait;
use error_stack::Report;
use meticulous::OptionExt as _;
use nervix_models::{ExternalErrorCode, RaisedMessageError, RejectedErrorClass};
use nervix_primitives::time::uuid_v7;
use uuid::Uuid;

use crate::emitter::{
    EmitterLifecycle, EmitterRecordId, EmitterRecordPosition, EmitterWriteError,
    EmitterWriteResult, MappedEmitterRows, RejectedEmitterMember,
};

/// The identity a row write keeps over every attempt to make it.
///
/// One key always means one exact content: the same rows, in the same order, with the same mapped
/// values. The host issues a new key for every write it hands over for the first time, so the parts
/// of a write its destination refused, and rows it plans again, never travel under a key the
/// destination may know. An emitter whose destination recognizes a repeated request by an identity
/// sends the key as that identity; any other emitter ignores it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EmitterRowWriteKey(Uuid);

impl EmitterRowWriteKey {
    /// A key no write has had.
    pub fn issue() -> Self {
        Self(uuid_v7())
    }
}

impl From<EmitterRowWriteKey> for Uuid {
    fn from(key: EmitterRowWriteKey) -> Self {
        key.0
    }
}

/// One write of mapped rows, handed over until the emitter says what became of it.
pub struct EmitterRowWrite<'a> {
    /// The write's place in this call, which the emitter answers for it under.
    pub id: EmitterRecordId,
    /// The identity the write keeps over every attempt.
    pub key: EmitterRowWriteKey,
    /// The rows the emitter planned for this write, in that order, with the values mapped for them
    /// when it planned it. Every attempt carries exactly these.
    pub rows: MappedEmitterRows<'a>,
}

impl EmitterRowWrite<'_> {
    /// The answer that the destination refused this write as a whole, with the code that system gave
    /// the refusal, or `None` where its answer carries no code.
    pub fn refused(
        &self,
        message: String,
        external_code: Option<ExternalErrorCode>,
    ) -> RowWriteAnswer {
        let first = self
            .rows
            .carriers
            .first()
            .assured("the host hands over only writes that carry a row");
        let RejectedEmitterMember { id: _, error } =
            RejectedEmitterMember::external(self.id, first.occurred_at, message, external_code);
        RowWriteAnswer::Refused(error)
    }
}

/// One write a row write emitter planned.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedRowWrite {
    /// The source rows the write carries, in the order it carries them.
    pub members: Vec<EmitterRecordPosition>,
}

/// The writes a row write emitter planned from one run of mapped rows.
///
/// Every selected row is a member of exactly one write or refused, and every member of a write
/// follows the members of the writes before it in source order. The host checks both before it hands
/// a write over.
#[derive(Debug, Default)]
pub struct RowWritePreparation {
    /// The writes that carry the rows the emitter accepted, in the order it makes them.
    pub writes: Vec<PreparedRowWrite>,
    /// The rows the emitter refused, each with the message error the host delivers for it.
    pub rejected: Vec<RejectedEmitterMember<EmitterRecordPosition>>,
}

/// What a destination's answer says of one write. No variant says that it took part of a write.
#[derive(Debug)]
pub enum RowWriteAnswer {
    /// It took every row.
    Delivered,
    /// It took no row and names these as the reason, each a row of the write and at least one of
    /// them. The host rejects each named row with its error and hands the others over again as one
    /// new write.
    RowsRefused(Vec<RejectedEmitterMember<EmitterRecordPosition>>),
    /// It took no row because of data in the write and names no row. The host rejects the row of a
    /// write of one with this error, and hands a longer write over again as two halves, each a new
    /// write, in order, before any later one. A row that causes the refusal therefore ends up alone.
    Refused(RaisedMessageError<RejectedErrorClass>),
    /// It took no row for a reason outside them, such as a table whose columns changed or a
    /// connection that was never made. The failure the outcome carries says why, and the host plans
    /// the rows again on its next attempt, with rows that arrived since.
    NotWritten,
}

/// The answer to one write of a [`RowWriteEmitter::publish`] call.
#[derive(Debug)]
pub struct AnsweredRowWrite {
    pub id: EmitterRecordId,
    pub answer: RowWriteAnswer,
}

/// What an emitter learned about the writes one [`RowWriteEmitter::publish`] call handed over.
///
/// A write without an answer may have been taken: a response was lost, a deadline passed or nothing
/// readable came back. Only an infrastructure failure explains such a write, and one that was not
/// written.
#[derive(Debug, Default)]
pub struct RowWriteOutcome {
    answers: Vec<AnsweredRowWrite>,
    infrastructure_error: Option<Report<EmitterWriteError>>,
}

/// The named parts of a [`RowWriteOutcome`] consumed by the host.
#[derive(Debug)]
pub struct RowWriteOutcomeParts {
    /// The answers, in the order the emitter gave them.
    pub answers: Vec<AnsweredRowWrite>,
    pub infrastructure_error: Option<Report<EmitterWriteError>>,
}

impl RowWriteOutcome {
    pub fn with_capacity(writes: usize) -> Self {
        Self {
            answers: Vec::with_capacity(writes),
            infrastructure_error: None,
        }
    }

    /// The destination's answer to the write `id`.
    pub fn answer(&mut self, id: EmitterRecordId, answer: RowWriteAnswer) {
        self.answers.push(AnsweredRowWrite { id, answer });
    }

    /// Why the call left writes unanswered or not written, which the host retries.
    pub fn fail(&mut self, error: Report<EmitterWriteError>) {
        self.infrastructure_error = Some(error);
    }

    /// Whether this call already failed for a reason the host must retry, which an emitter making
    /// several writes reads before it starts the next one.
    pub fn has_infrastructure_error(&self) -> bool {
        self.infrastructure_error.is_some()
    }

    pub fn into_parts(self) -> RowWriteOutcomeParts {
        RowWriteOutcomeParts {
            answers: self.answers,
            infrastructure_error: self.infrastructure_error,
        }
    }
}

/// A connector whose destination takes each write of mapped rows whole or not at all, and which
/// repeats a write unchanged until it learns what became of it.
///
/// The emitter plans writes from the mapped rows, and the host hands each one over under a key of
/// its own. A write whose outcome the emitter does not learn stays with the host: its rows and the
/// values mapped for them, as the Arrow columns `VALUES` evaluated to and never as encoded bytes.
/// The host hands it over again before anything else, and evaluates `VALUES` for it no second time,
/// so a mapping that gives another value on every evaluation, such as `uuid_v4()`, repeats the
/// content the destination may already hold.
#[async_trait]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "connector host drives this contract for admitted records, polls, commits or \
                  acknowledgements"
    )
)]
pub trait RowWriteEmitter: EmitterLifecycle {
    /// The most writes one [`Self::publish`] call is handed, which the emitter may have open at its
    /// destination at the same time.
    fn outstanding_writes(&self) -> NonZeroUsize {
        NonZeroUsize::MIN
    }

    /// Plans the writes that carry the selected rows, and refuses the rows it cannot carry. A
    /// failure plans nothing, and the host asks for the same rows again on its next attempt.
    async fn prepare(
        &mut self,
        rows: MappedEmitterRows<'_>,
    ) -> EmitterWriteResult<RowWritePreparation>;

    /// Makes `writes`, starting them in the order they are handed over, and answers for each of them
    /// whose outcome it learns.
    ///
    /// The next calls hand a write without an answer over again, under its key and with the same
    /// rows and values, until the emitter answers for it or the host gives it up. Whatever else its
    /// destination needs to recognize the write, such as the statement text it travelled in, the
    /// emitter keeps under that key from before it first sends the write. The host may end this call
    /// at any await, which leaves every write without an answer.
    async fn publish(&mut self, writes: Vec<EmitterRowWrite<'_>>) -> RowWriteOutcome;
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::collections::BTreeSet;

    use arrow_array::RecordBatch;
    use arrow_schema::Schema;
    use nervix_models::{MessageErrorOperation, Timestamp};
    use nervix_primitives::sync::StdArc;

    use super::*;
    use crate::emitter::MappedEmitterCarrier;

    #[test]
    fn every_issued_key_is_its_own() {
        let keys = std::iter::repeat_with(EmitterRowWriteKey::issue)
            .take(1_000)
            .collect::<BTreeSet<_>>();
        assert_eq!(keys.len(), 1_000);
    }

    /// A write its destination refuses as a whole is a `refused` error of `publish` that keeps the
    /// destination's code and the instant its first row was mapped at, and names no field.
    #[test]
    fn a_refused_write_keeps_its_code_and_the_time_its_first_row_was_mapped_at() {
        let mapped = RecordBatch::new_empty(StdArc::new(Schema::empty()));
        let carrier = |batch_index, selected_rows, nanos| MappedEmitterCarrier {
            batch_index,
            batch: &mapped,
            selected_rows,
            occurred_at: Timestamp::from_unix_nanos(nanos),
            acknowledgements: None,
        };
        let write = EmitterRowWrite {
            id: EmitterRecordId::new(2),
            key: EmitterRowWriteKey::issue(),
            rows: MappedEmitterRows {
                target_columns: &[],
                carriers: vec![carrier(4, &[1, 3], 11), carrier(5, &[0], 12)],
            },
        };
        let code = ExternalErrorCode::new("100038");

        let RowWriteAnswer::Refused(refused) =
            write.refused("the value is not numeric".to_string(), code.clone())
        else {
            panic!("a refusal of the write as a whole names no row");
        };

        assert_eq!(refused.class, RejectedErrorClass::Refused);
        assert_eq!(refused.operation, MessageErrorOperation::Publish);
        assert_eq!(refused.external_code, code);
        assert_eq!(refused.occurred_at, Timestamp::from_unix_nanos(11));
        assert_eq!(refused.message, "the value is not numeric");
        assert!(refused.fields.is_empty());
    }

    #[test]
    fn an_outcome_hands_the_host_every_answer_in_order_and_the_failure_beside_them() {
        let row = EmitterRecordPosition {
            batch_index: 1,
            row_index: 7,
        };
        let refusal = || {
            RejectedEmitterMember::external(
                row,
                Timestamp::from_unix_nanos(1),
                "refused".to_string(),
                None,
            )
        };
        let mut outcome = RowWriteOutcome::with_capacity(4);
        outcome.answer(EmitterRecordId::new(0), RowWriteAnswer::Delivered);
        outcome.answer(
            EmitterRecordId::new(1),
            RowWriteAnswer::RowsRefused(vec![refusal()]),
        );
        outcome.answer(
            EmitterRecordId::new(2),
            RowWriteAnswer::Refused(refusal().error),
        );
        assert!(!outcome.has_infrastructure_error());
        outcome.answer(EmitterRecordId::new(3), RowWriteAnswer::NotWritten);
        outcome.fail(Report::new(EmitterWriteError::Misconfigured {
            connector: "scripted",
        }));
        assert!(outcome.has_infrastructure_error());

        let RowWriteOutcomeParts {
            answers,
            infrastructure_error,
        } = outcome.into_parts();

        let mut answered = Vec::with_capacity(answers.len());
        for AnsweredRowWrite { id, answer } in answers {
            let answer = match answer {
                RowWriteAnswer::Delivered => "delivered".to_string(),
                RowWriteAnswer::RowsRefused(rows) => {
                    let rows = rows.into_iter().map(|row| row.id).collect::<Vec<_>>();
                    format!("refused {rows:?}")
                }
                RowWriteAnswer::Refused(error) => error.message,
                RowWriteAnswer::NotWritten => "not written".to_string(),
            };
            answered.push((id.index(), answer));
        }
        assert_eq!(
            answered,
            vec![
                (0, "delivered".to_string()),
                (1, format!("refused {:?}", vec![row])),
                (2, "refused".to_string()),
                (3, "not written".to_string()),
            ]
        );
        let failure = infrastructure_error.assured("the outcome recorded a failure above");
        assert_eq!(
            *failure.current_context(),
            EmitterWriteError::Misconfigured {
                connector: "scripted",
            }
        );
    }
}
