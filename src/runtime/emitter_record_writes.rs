//! The records one write hands an emitter, and what the emitter's answers for them resolve.
//!
//! Layer: data plane.
//! - **Owns.** The identity an emitter answers for each record of a write under and the source rows
//!   each record carries: one row, every member of a batch payload, the one row of a prepared HTTP
//!   request, or the rows of a request a row request emitter prepared, which the emitter retains
//!   verbatim — bytes, envelope or request fields, and members — until the emitter answers for it.
//!   Checking a row request emitter's preparation against the rows it was handed, checking an emitter's
//!   answers against the write they answer, and applying them: a delivered record delivers every
//!   row it carries, a rejected one rejects each of them with the one error the emitter gave it, a
//!   record a broken transfer had written is kept or resolved by the emitter's `ON LOST IN FLIGHT`,
//!   and a payload the emitter left unanswered stays retained for the next attempt.
//! - **Depends on.** The emitter's buffered batches and the state of their rows, the request fields
//!   an HTTP emitter admitted a row with, the connector contract's record identity, prepared
//!   requests, written values and outcome, and the node's message-error delivery.
//! - **Must not know.** How rows are encoded or packed into payloads, how request fields were
//!   evaluated, which connector writes them, or when the emitter retries.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::num::NonZeroUsize;

use nervix_connector::{
    EmitterHttpRequest, EmitterRecord, EmitterRecordId, EmitterRecordPosition, EmitterRowRequest,
    PerRecordOutcome, PreparedRowRequest, RecordEnvelope, RejectedEmitterMember,
    RowRequestDivision, RowRequestOutcome, RowRequestOutcomeParts, RowRequestPart,
    RowRequestPreparation, RowRequestWriteEnd,
};
use nervix_models::{FailedErrorClass, LostInFlightAction};

use super::{
    emitter_envelope::BatchEnvelope,
    internal_batch_payloads::{
        AttemptAnswers, InvalidPayloadAnswer, InvalidPayloadDivision, PayloadObservation,
        PayloadPart, PreparedContent, RetainedContent, RetainedPayloads, WrittenPayloads,
    },
    *,
};
use crate::metrics::{EmitterInteractionMetrics, EmitterWork, EmitterWorkKind};

/// A record emitter's answers for one write, checked against the records the write handed over.
struct CheckedAnswers {
    delivered: Vec<EmitterRecordId>,
    rejected: Vec<RejectedEmitterMember<EmitterRecordId>>,
    /// The records a transfer that broke had at least partly written, with the action the emitter
    /// declares for them; absent when no transfer broke after writing a record.
    lost_in_flight: Option<LostInFlightRecords>,
    /// Why the write left records unresolved: the failure the emitter reported, or, when it reported
    /// none, how many records it did not answer for. Nothing says an unanswered record was not
    /// written, so either way the attempt failed in a way the emitter retries.
    unresolved: Option<Report<EmitterRuntimeError>>,
}

/// The failure of an attempt over `records` records whose answers name one it did not carry, or one
/// twice.
pub(super) fn invalid_answer(
    invalid: InvalidPayloadAnswer,
    records: usize,
) -> Report<EmitterRuntimeError> {
    Report::new(match invalid {
        InvalidPayloadAnswer::Unknown { record } => {
            EmitterRuntimeError::UnknownEmitterRecord { record, records }
        }
        InvalidPayloadAnswer::Repeated { record } => {
            EmitterRuntimeError::EmitterRecordAnsweredTwice { record }
        }
    })
}

/// The records of one write a transfer that broke had at least partly written, and the action the
/// emitter declares for them.
struct LostInFlightRecords {
    action: LostInFlightAction,
    /// The records, in the order the transfer wrote them.
    records: Vec<EmitterRecordId>,
}

impl CheckedAnswers {
    /// Checks that `outcome` answers only for the `records` the write handed over, and for each
    /// of them at most once, and that records lost in flight come only from an emitter that
    /// `declared` what happens to them.
    fn check(
        outcome: PerRecordOutcome<EmitterRecordId>,
        records: usize,
        declared: Option<LostInFlightAction>,
    ) -> EmitterRuntimeResult<Self> {
        let parts = outcome.into_parts();
        let mut answers = AttemptAnswers::new(records);
        let report = |invalid| invalid_answer(invalid, records);
        for record in &parts.delivered {
            answers.record(record.index()).map_err(report)?;
        }
        for member in &parts.rejected {
            answers.record(member.id.index()).map_err(report)?;
        }
        for record in &parts.lost_in_flight {
            answers.record(record.index()).map_err(report)?;
        }
        let lost_in_flight = if parts.lost_in_flight.is_empty() {
            None
        } else {
            let action = LostInFlightRows::declared_action(declared, parts.lost_in_flight.len())?;
            Some(LostInFlightRecords {
                action,
                records: parts.lost_in_flight,
            })
        };
        let answered_records = parts
            .delivered
            .len()
            .checked_add(parts.rejected.len())
            .assured("both counts total answers this node already holds in memory");
        let unresolved = match parts.infrastructure_error {
            Some(error) => Some(emitter_publish_failure(error)),
            None if answered_records < records => {
                let unanswered = records
                    .checked_sub(answered_records)
                    .verified("the guard above admits fewer answers than records");
                Some(Report::new(EmitterRuntimeError::UnansweredEmitterRecords {
                    unanswered,
                    records,
                }))
            }
            None => None,
        };
        Ok(Self {
            delivered: parts.delivered,
            rejected: parts.rejected,
            lost_in_flight,
            unresolved,
        })
    }
}

/// What one write resolved, by the source row each answer applies to.
#[derive(Debug)]
pub(super) struct RowAnswers {
    delivered: Vec<EmitterRecordPosition>,
    rejected: Vec<RejectedEmitterRecord>,
    /// The rows a transfer that broke had at least partly written, which the emitter's `ON LOST IN
    /// FLIGHT` settles; absent when no transfer broke after writing a row.
    lost_in_flight: Option<LostInFlightRows>,
    /// Why the write left rows unresolved, which the emitter retries.
    unresolved: Option<Report<EmitterRuntimeError>>,
}

impl RowAnswers {
    /// A row emitter's answers, which name every row by its source position already, with the
    /// action the emitter `declared` for rows a broken transfer wrote.
    pub(super) fn of_rows(
        outcome: PerRecordOutcome<EmitterRecordPosition>,
        declared: Option<LostInFlightAction>,
    ) -> EmitterRuntimeResult<Self> {
        let parts = outcome.into_parts();
        let mut rejected = Vec::with_capacity(parts.rejected.len());
        for RejectedEmitterMember { id, error } in parts.rejected {
            rejected.push(RejectedEmitterRecord::member(id, error));
        }
        let lost_in_flight = if parts.lost_in_flight.is_empty() {
            None
        } else {
            let action = LostInFlightRows::declared_action(declared, parts.lost_in_flight.len())?;
            Some(LostInFlightRows::new(action, parts.lost_in_flight))
        };
        Ok(Self {
            delivered: parts.delivered,
            rejected,
            lost_in_flight,
            unresolved: parts.infrastructure_error.map(emitter_publish_failure),
        })
    }

    /// Applies these answers to the rows they name: `acknowledgements` says who acknowledges a
    /// delivered row, a rejected row follows the emitter's error arms, and a row a broken transfer
    /// wrote is settled by the emitter's `ON LOST IN FLIGHT`. The write's failure, when it has
    /// one, is returned once all of them are applied.
    pub(super) async fn apply(
        self,
        context: &EmitterConnectorContext,
        batches: &mut [EmitterPublishBatch],
        acknowledgements: DeliveredAcknowledgements,
    ) -> EmitterRuntimeResult<()> {
        for EmitterRecordPosition {
            batch_index,
            row_index,
        } in self.delivered
        {
            let batch = batches.get_mut(batch_index).ok_or_else(|| {
                Report::new(EmitterRuntimeError::EncodeBatch).attach_printable(format!(
                    "emitter confirmation references missing emitter batch {batch_index}"
                ))
            })?;
            batch.mark_delivered(row_index, acknowledgements)?;
        }
        // Rows assumed delivered resolve before anything is awaited, as confirmed rows do.
        if let Some(lost) = &self.lost_in_flight {
            lost.deliver_assumed(batches, acknowledgements)?;
            lost.observe(context, batches)?;
        }
        finish_rejected_records(
            context,
            batches,
            self.rejected,
            MessageErrorOperation::Publish,
        )
        .await?;
        if let Some(lost) = self.lost_in_flight {
            lost.fail(context, batches).await?;
        }
        match self.unresolved {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
}

/// A payload for a record emitter, carrying one row or, with `BATCH`, one packed candidate: the
/// envelope every member shares, which every attempt writes unchanged, and exactly the bytes the
/// connector prepared from the codec output.
#[derive(Debug)]
pub(super) struct EncodedPayload {
    /// The key, headers, ordering group and envelope clauses every member shares.
    pub(super) envelope: BatchEnvelope,
    /// Exactly the external bytes the connector prepared from the codec output. Every attempt
    /// writes these bytes, so a duplicate a retry produces is the payload the destination may
    /// already hold.
    pub(super) payload: Vec<u8>,
}

impl RetainedContent for EncodedPayload {
    fn prepared_bytes(&self) -> usize {
        self.payload.len()
    }
}

impl PreparedContent for EncodedPayload {
    type Written = EmitterRecord;

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the external write outcome converts into the connector-owned prepared \
                      payload representation"
        )
    )]
    fn written(&self, index: usize, occurred_at: Timestamp) -> EmitterRecord {
        let record = EmitterRecordId::new(index);
        // A record carries its writes in the one form its entity's header model declares.
        let emitter_record = match &self.envelope.headers {
            EmitterHeaders::Text(headers) => EmitterRecord::new(
                record,
                self.envelope.destination.clone(),
                self.payload.clone(),
                headers.clone(),
                occurred_at,
            ),
            EmitterHeaders::Typed(headers) => EmitterRecord::new(
                record,
                self.envelope.destination.clone(),
                self.payload.clone(),
                Vec::new(),
                occurred_at,
            )
            .with_typed_headers(headers.clone()),
        };
        let emitter_record = match &self.envelope.clauses {
            Some(clauses) => emitter_record.with_envelope(RecordEnvelope::clone(clauses)),
            None => emitter_record,
        };
        match &self.envelope.message_group {
            Some(message_group) => emitter_record.with_message_group(message_group.clone()),
            None => emitter_record,
        }
    }
}

/// The body of an HTTP request for an HTTP emitter, which the connector sends with the head its
/// plan fixes.
#[derive(Debug)]
pub(super) struct PreparedHttpRequest {
    /// Exactly the bytes the codec produced, or nothing for an emitter declared `WITHOUT BODY`.
    /// Every attempt sends these bytes, so the codec never runs again for a retry.
    pub(super) body: Option<Vec<u8>>,
}

impl RetainedContent for PreparedHttpRequest {
    fn prepared_bytes(&self) -> usize {
        match &self.body {
            Some(body) => body.len(),
            None => 0,
        }
    }
}

impl PreparedContent for PreparedHttpRequest {
    type Written = EmitterHttpRequest;

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the external write outcome converts into the connector-owned prepared \
                      payload representation"
        )
    )]
    fn written(&self, index: usize, occurred_at: Timestamp) -> EmitterHttpRequest {
        let record = EmitterRecordId::new(index);
        EmitterHttpRequest {
            id: record,
            body: self.body.clone(),
            occurred_at,
        }
    }
}

/// A request a row request emitter prepared from mapped rows, or a part of one it divided: exactly
/// the bytes it prepared.
#[derive(Debug)]
pub(super) struct RowRequestBody {
    /// Exactly the bytes the emitter prepared. Every attempt sends these bytes, so the rows the request
    /// carries are never mapped or prepared again for a retry.
    pub(super) body: Vec<u8>,
    /// How many rows the request carries, which every attempt tells the emitter.
    pub(super) members: NonZeroUsize,
}

impl RetainedContent for RowRequestBody {
    fn prepared_bytes(&self) -> usize {
        self.body.len()
    }

    fn copied_bytes(&self) -> usize {
        // A row request emitter counts each body it is handed in the request buffer its entity
        // declares, until it has sent the body.
        0
    }
}

impl PreparedContent for RowRequestBody {
    type Written = EmitterRowRequest;

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the external write outcome converts into the connector-owned prepared \
                      payload representation"
        )
    )]
    fn written(&self, index: usize, occurred_at: Timestamp) -> EmitterRowRequest {
        let record = EmitterRecordId::new(index);
        EmitterRowRequest {
            id: record,
            members: self.members,
            body: self.body.clone(),
            occurred_at,
        }
    }
}

/// How a row request emitter's division of a request it was handed broke the contract it is checked
/// against.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub(in crate::runtime) enum RowRequestDivisionViolation {
    #[error("the write did not hand that request over")]
    Unknown,
    #[error("it divided the request into {parts} part(s) rather than at least two")]
    TooFewParts { parts: usize },
    #[error("its parts do not carry the request's {divided} rows, each once")]
    Members { divided: usize },
}

impl From<InvalidPayloadDivision> for RowRequestDivisionViolation {
    fn from(invalid: InvalidPayloadDivision) -> Self {
        match invalid {
            InvalidPayloadDivision::Unknown { .. } => Self::Unknown,
            InvalidPayloadDivision::TooFewParts { parts } => Self::TooFewParts { parts },
            InvalidPayloadDivision::Members { divided } => Self::Members { divided },
        }
    }
}

/// What one write of a row request emitter resolved, and whether retained requests need another
/// write before the host can finish this publication.
pub(super) struct RowRequestAnswers {
    pub(super) answers: RowAnswers,
    /// A divided request or an unreadable response ends one write before its remaining requests.
    /// The host sends those requests in the next write after settling this outcome.
    pub(super) continue_writing: bool,
}

/// How a connector's preparation of the mapped rows it was handed broke the contract it is checked
/// against.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub(in crate::runtime) enum RowPreparationViolation {
    #[error("it answered for row {row} of batch {batch}, which the write did not hand over")]
    Unselected { batch: usize, row: usize },
    #[error("it answered twice for row {row} of batch {batch}")]
    AnsweredTwice { batch: usize, row: usize },
    #[error("it prepared row {row} of batch {batch} after a row that follows it")]
    OutOfOrder { batch: usize, row: usize },
    #[error("it prepared a request that carries no row")]
    EmptyRequest,
    #[error("it left {unanswered} of the {rows} rows it was handed unanswered")]
    Unanswered { unanswered: usize, rows: usize },
}

/// One batch of the mapped rows a connector was handed to prepare, and which of them its
/// preparation has answered for so far.
struct HandedRows<'a> {
    batch_index: usize,
    /// The rows handed over. A projection selects them in ascending row order, so each is found by
    /// a binary search.
    selected_rows: &'a [usize],
    answered: Vec<bool>,
}

/// What a connector's preparation has answered for so far, checked against the mapped rows it was
/// handed.
#[derive(Default)]
pub(super) struct PreparedRowAnswers<'a> {
    /// The batches handed over, in ascending order, so each is found by a binary search.
    carriers: Vec<HandedRows<'a>>,
    /// The row the latest request carries last, which the rows of every later one follow.
    last_carried: Option<EmitterRecordPosition>,
}

impl<'a> PreparedRowAnswers<'a> {
    /// Hands over the rows `selected_rows` of batch `batch_index`, which follows every batch
    /// handed over before it.
    pub(super) fn hand_over(&mut self, batch_index: usize, selected_rows: &'a [usize]) {
        self.carriers.push(HandedRows {
            batch_index,
            selected_rows,
            answered: vec![false; selected_rows.len()],
        });
    }

    /// Records the rows one prepared request carries: at least one, and each a row that was handed
    /// over, that nothing else answers for, and that follows the rows of every request before it
    /// in source order.
    pub(super) fn carry(&mut self, members: &[EmitterRecordPosition]) -> EmitterRuntimeResult<()> {
        if members.is_empty() {
            return Err(self.violation(RowPreparationViolation::EmptyRequest));
        }
        for member in members {
            self.answer(*member)?;
            if let Some(last_carried) = self.last_carried
                && *member < last_carried
            {
                return Err(self.violation(RowPreparationViolation::OutOfOrder {
                    batch: member.batch_index,
                    row: member.row_index,
                }));
            }
            self.last_carried = Some(*member);
        }
        Ok(())
    }

    /// Records the rows the connector refused, each with the message error it gave the row, and
    /// fails unless the preparation has now answered for every row it was handed.
    pub(super) fn refuse_and_finish(
        mut self,
        rejected: Vec<RejectedEmitterMember<EmitterRecordPosition>>,
    ) -> EmitterRuntimeResult<Vec<RejectedEmitterRecord>> {
        let mut checked = Vec::with_capacity(rejected.len());
        for RejectedEmitterMember { id, error } in rejected {
            self.answer(id)?;
            checked.push(RejectedEmitterRecord::member(id, error));
        }
        let mut rows = 0_usize;
        let mut unanswered = 0_usize;
        for carrier in &self.carriers {
            for answered in &carrier.answered {
                rows = rows
                    .checked_add(1)
                    .assured("the rows of one preparation are held in memory");
                if !answered {
                    unanswered = unanswered
                        .checked_add(1)
                        .assured("the rows of one preparation are held in memory");
                }
            }
        }
        if unanswered > 0 {
            return Err(self.violation(RowPreparationViolation::Unanswered { unanswered, rows }));
        }
        Ok(checked)
    }

    /// Records the one answer the preparation may give for the row at `position`.
    fn answer(&mut self, position: EmitterRecordPosition) -> EmitterRuntimeResult<()> {
        let EmitterRecordPosition {
            batch_index: batch,
            row_index: row,
        } = position;
        let unselected = RowPreparationViolation::Unselected { batch, row };
        let Ok(carrier) = self
            .carriers
            .binary_search_by_key(&batch, |carrier| carrier.batch_index)
        else {
            return Err(self.violation(unselected));
        };
        let carrier = self
            .carriers
            .get_mut(carrier)
            .verified("a binary search returns an index into the batches it searched");
        let Ok(slot) = carrier.selected_rows.binary_search(&row) else {
            return Err(self.violation(unselected));
        };
        let answered = carrier
            .answered
            .get_mut(slot)
            .verified("a binary search returns an index into the rows it searched");
        if *answered {
            return Err(self.violation(RowPreparationViolation::AnsweredTwice { batch, row }));
        }
        *answered = true;
        Ok(())
    }

    fn violation(&self, violation: RowPreparationViolation) -> Report<EmitterRuntimeError> {
        let first = self
            .carriers
            .first()
            .assured("a preparation is handed the rows of at least one batch");
        Report::new(EmitterRuntimeError::RowPreparation {
            batch_index: first.batch_index,
            violation,
        })
    }
}

/// A row request emitter's preparation of one projected batch, checked against the rows the write
/// handed it.
#[derive(Debug)]
pub(super) struct CheckedPreparation {
    /// The prepared requests with the rows each carries, in the order the emitter sends them.
    pub(super) requests: Vec<PreparedPayload<RowRequestBody>>,
    /// The rows the emitter refused, each with the message error the emitter gave it.
    pub(super) rejected: Vec<RejectedEmitterRecord>,
}

impl CheckedPreparation {
    /// Checks `preparation` of the rows `selected_rows` of batch `batch_index`, whose mapping was
    /// evaluated at `occurred_at`.
    ///
    /// Every handed-over row must be a member of exactly one request or refused, every request must
    /// carry at least one row, and every member must follow the members before it in source order,
    /// so the requests retained by their first member are sent in the order the emitter prepared them.
    /// A preparation that breaks any of these fails the attempt without a retry and resolves
    /// nothing, because the same emitter would prepare the same rows the same way again.
    pub(super) fn check(
        preparation: RowRequestPreparation,
        batch_index: usize,
        selected_rows: &[usize],
        occurred_at: Timestamp,
    ) -> EmitterRuntimeResult<Self> {
        let RowRequestPreparation { requests, rejected } = preparation;
        let mut answers = PreparedRowAnswers::default();
        answers.hand_over(batch_index, selected_rows);
        let mut checked_requests = Vec::with_capacity(requests.len());
        for PreparedRowRequest { members, body } in requests {
            answers.carry(&members)?;
            let carried = NonZeroUsize::new(members.len())
                .verified("a request without members is refused above");
            checked_requests.push(PreparedPayload {
                members,
                occurred_at,
                content: RowRequestBody {
                    body,
                    members: carried,
                },
            });
        }
        Ok(Self {
            requests: checked_requests,
            rejected: answers.refuse_and_finish(rejected)?,
        })
    }
}

impl PayloadObservation for EmitterWork {
    fn scope(&self) -> Self {
        EmitterWork::scope(self)
    }

    fn clear(&mut self) {
        EmitterWork::clear(self);
    }

    #[inline]
    fn retained(&mut self, members: u64, bytes: u64) {
        self.add(EmitterWorkKind::Prepared, members);
        self.add(EmitterWorkKind::Payloads, 1);
        self.add(EmitterWorkKind::Bytes, bytes);
    }

    #[inline]
    fn released(&mut self, members: u64, bytes: u64) {
        self.remove(EmitterWorkKind::Prepared, members);
        self.remove(EmitterWorkKind::Payloads, 1);
        self.remove(EmitterWorkKind::Bytes, bytes);
    }

    fn in_flight(&mut self, members: u64) {
        self.set(EmitterWorkKind::InFlight, members);
    }
}

/// The shared prepared store with the emitter's observation handle.
pub(super) type PreparedPayloads<Content> = RetainedPayloads<Content, EmitterWork>;

impl<Content: RetainedContent> RetainedPayloads<Content, EmitterWork> {
    pub(super) fn observed(metrics: &EmitterInteractionMetrics) -> Self {
        Self::with_observations(metrics.work())
    }

    /// Marks the members before making the payload available to attempts.
    pub(super) fn retain(
        &mut self,
        payload: PreparedPayload<Content>,
        batches: &mut [EmitterPublishBatch],
    ) -> EmitterRuntimeResult<()> {
        self.retain_with(payload, |member| {
            let batch = batches.get_mut(member.batch_index).ok_or_else(|| {
                Report::new(EmitterRuntimeError::EncodeBatch).attach_printable(format!(
                    "a prepared payload references missing emitter batch {}",
                    member.batch_index
                ))
            })?;
            batch.mark_prepared(member.row_index)
        })
    }

    /// The emitter's answers for one write, applied to the members of the payloads they name.
    ///
    /// A confirmed payload delivers every member here, in the same step that stops retaining it. A
    /// rejected payload rejects every member with the error the emitter gave it, so its one reference
    /// shows that they failed together, while each member keeps its own execution time, branch and
    /// acknowledgement; its members wait for their message errors as pending rows, so a delivery
    /// the stop deadline cuts short leaves them for the next attempt rather than for a payload that
    /// is gone. A payload a broken transfer had written is settled by `lost_in_flight`, the action
    /// the emitter declares: `RESEND` keeps it retained, `ASSUME DELIVERED` delivers every member as
    /// a confirmed payload does, and `FAIL` returns its members to the pending rows as a rejected
    /// payload does, until their message errors are delivered. A payload the emitter left
    /// unanswered stays retained with its bytes and members, and the answers carry the write's
    /// failure.
    pub(super) fn answers(
        &mut self,
        batches: &mut [EmitterPublishBatch],
        payloads: WrittenPayloads<EmitterWork>,
        outcome: PerRecordOutcome<EmitterRecordId>,
        lost_in_flight: Option<LostInFlightAction>,
    ) -> EmitterRuntimeResult<RowAnswers> {
        let checked = CheckedAnswers::check(outcome, payloads.record_count(), lost_in_flight)?;
        for record in checked.delivered {
            self.confirm_written(batches, &payloads, record)?;
        }
        let mut rejected = Vec::new();
        for answer in checked.rejected {
            self.reject_written(batches, &payloads, answer, &mut rejected)?;
        }
        let lost_in_flight = match checked.lost_in_flight {
            Some(lost) => Some(self.settle_lost_in_flight(batches, &payloads, lost)?),
            None => None,
        };
        Ok(RowAnswers {
            delivered: Vec::new(),
            rejected,
            lost_in_flight,
            unresolved: checked.unresolved,
        })
    }

    /// Releases a confirmed payload and resolves its rows as soon as its answer reaches the host.
    pub(super) fn confirm_written(
        &mut self,
        batches: &mut [EmitterPublishBatch],
        payloads: &WrittenPayloads<EmitterWork>,
        record: EmitterRecordId,
    ) -> EmitterRuntimeResult<()> {
        let payload = self.take_answered(payloads, record.index());
        for member in payload.members {
            let batch = batches.get_mut(member.batch_index).ok_or_else(|| {
                Report::new(EmitterRuntimeError::EncodeBatch).attach_printable(format!(
                    "emitter confirmation references missing emitter batch {}",
                    member.batch_index
                ))
            })?;
            batch.mark_delivered(member.row_index, DeliveredAcknowledgements::Host)?;
        }
        Ok(())
    }

    /// Stops retaining the payload written as `record` and returns its rows to the pending ones.
    pub(super) fn release_written(
        &mut self,
        batches: &mut [EmitterPublishBatch],
        payloads: &WrittenPayloads<EmitterWork>,
        record: EmitterRecordId,
    ) -> EmitterRuntimeResult<PreparedPayload<Content>> {
        let payload = self.take_answered(payloads, record.index());
        for member in &payload.members {
            let batch = batches.get_mut(member.batch_index).ok_or_else(|| {
                Report::new(EmitterRuntimeError::EncodeBatch).attach_printable(format!(
                    "a released payload references missing emitter batch {}",
                    member.batch_index
                ))
            })?;
            batch.release_prepared(member.row_index)?;
        }
        Ok(payload)
    }

    /// Releases a rejected payload and returns its rows to the emitter's message error handling.
    pub(super) fn reject_written(
        &mut self,
        batches: &mut [EmitterPublishBatch],
        payloads: &WrittenPayloads<EmitterWork>,
        answer: RejectedEmitterMember<EmitterRecordId>,
        rejected: &mut Vec<RejectedEmitterRecord>,
    ) -> EmitterRuntimeResult<()> {
        let RejectedEmitterMember { id, error } = answer;
        let payload = self.release_written(batches, payloads, id)?;
        for member in payload.members {
            let mut member_error = error.clone();
            member_error.occurred_at = row_execution_time(batches, member)?;
            rejected.push(RejectedEmitterRecord::member(member, member_error));
        }
        Ok(())
    }

    /// Keeps or stops retaining the payloads of the records a broken transfer had written, by the
    /// action the emitter declares for them, and answers the source rows they carry.
    fn settle_lost_in_flight(
        &mut self,
        batches: &mut [EmitterPublishBatch],
        payloads: &WrittenPayloads<EmitterWork>,
        lost: LostInFlightRecords,
    ) -> EmitterRuntimeResult<LostInFlightRows> {
        let LostInFlightRecords { action, records } = lost;
        let mut rows = Vec::with_capacity(records.len());
        for record in records {
            match action {
                LostInFlightAction::Resend => {
                    // The payload stays retained with its bytes and members, so the next attempt
                    // writes it again.
                    let payload = self.payload_at(payloads, record.index()).verified(
                        "answer validation admits only records the write handed over, each \
                         answered once",
                    );
                    rows.extend(payload.members.iter().copied());
                }
                LostInFlightAction::AssumeDelivered => {
                    let payload = self.take_answered(payloads, record.index());
                    for member in payload.members {
                        let batch = batches.get_mut(member.batch_index).ok_or_else(|| {
                            Report::new(EmitterRuntimeError::EncodeBatch).attach_printable(format!(
                                "a record lost in flight references missing emitter batch {}",
                                member.batch_index
                            ))
                        })?;
                        batch.mark_delivered(member.row_index, DeliveredAcknowledgements::Host)?;
                        rows.push(member);
                    }
                }
                LostInFlightAction::Fail => {
                    let payload = self.release_written(batches, payloads, record)?;
                    rows.extend(payload.members);
                }
            }
        }
        Ok(LostInFlightRows::new(action, rows))
    }

    /// Gives up every batch whose rows the payload written as `record` carries, because the
    /// destination's own delivery owner gave that payload up after measuring the emitter's
    /// `GIVE UP AFTER` itself. The payload stays retained until the emitter gives its batches up.
    pub(super) fn give_up_written(
        &self,
        batches: &mut [EmitterPublishBatch],
        payloads: &WrittenPayloads<EmitterWork>,
        record: EmitterRecordId,
    ) -> EmitterRuntimeResult<()> {
        let payload = self.payload_at(payloads, record.index()).ok_or_else(|| {
            Report::new(EmitterRuntimeError::UnknownEmitterRecord {
                record: record.index(),
                records: payloads.record_count(),
            })
        })?;
        for member in &payload.members {
            let batch = batches.get_mut(member.batch_index).ok_or_else(|| {
                Report::new(EmitterRuntimeError::EncodeBatch).attach_printable(format!(
                    "a given-up payload references missing emitter batch {}",
                    member.batch_index
                ))
            })?;
            batch.give_up_now();
        }
        Ok(())
    }
}

/// A terminal export has left the retryable store but its source rows remain prepared until their
/// unavailable message errors finish. A cancelled drain can resume this error delivery safely.
struct PendingUnavailableRequest {
    members: Vec<EmitterRecordPosition>,
    next: usize,
    error: RaisedMessageError<FailedErrorClass>,
}

#[derive(Default)]
pub(super) struct RowRequestStore {
    ready: PreparedPayloads<RowRequestBody>,
    unavailable: Option<PendingUnavailableRequest>,
}

impl RowRequestStore {
    pub(super) fn observed(context: &EmitterConnectorContext) -> Self {
        Self {
            ready: PreparedPayloads::observed(&context.interactions),
            unavailable: None,
        }
    }

    pub(super) fn held_in(mut self, line: &nervix_execution::HeldLine) -> Self {
        self.ready = self.ready.held_in(line);
        self
    }

    pub(super) fn clear(&mut self) {
        self.ready.clear();
        self.unavailable = None;
    }

    pub(super) fn is_empty(&self) -> bool {
        self.ready.is_empty() && self.unavailable.is_none()
    }

    pub(super) fn spread_over_members(&self, taken: &mut [bool]) -> bool {
        // Preparation names one source batch. Thus a terminal request cannot join two batches
        // when the buffer selects the batches it will remove together.
        self.ready.spread_over_members(taken)
    }

    pub(super) async fn remap_batches(&mut self, positions: &[Option<usize>]) {
        self.ready.remap_batches(positions).await;
        if let Some(pending) = &mut self.unavailable {
            let first = pending
                .members
                .first()
                .verified("a prepared request carries at least one row");
            let target = positions
                .get(first.batch_index)
                .verified("an unavailable request names a buffered source batch");
            if let Some(index) = target {
                for member in &mut pending.members {
                    member.batch_index = *index;
                }
            } else {
                self.unavailable = None;
            }
        }
    }

    pub(super) fn retain(
        &mut self,
        payload: PreparedPayload<RowRequestBody>,
        batches: &mut [EmitterPublishBatch],
    ) -> EmitterRuntimeResult<()> {
        self.ready.retain(payload, batches)
    }

    pub(super) fn next_write(&self) -> PreparedWrite<EmitterRowRequest, EmitterWork> {
        self.ready.next_write()
    }

    pub(super) async fn report_unavailable(
        &mut self,
        context: &EmitterConnectorContext,
        batches: &mut [EmitterPublishBatch],
    ) -> EmitterRuntimeResult<()> {
        if self.unavailable.is_none() {
            return Ok(());
        }
        let mut outcomes = context.interactions.record_outcomes();
        while let Some(pending) = &self.unavailable {
            nervix_primitives::task::consume_budget().await;
            let Some(position) = pending.members.get(pending.next).copied() else {
                self.unavailable = None;
                break;
            };
            let mut error = pending.error.clone().widen();
            error.occurred_at = row_execution_time(batches, position)?;
            let newly_failed = route_row_error(context, batches, position, error).await?;
            if newly_failed {
                outcomes.fail();
            }
            let pending = self
                .unavailable
                .as_mut()
                .verified("the pending request survives message error delivery");
            pending.next = pending
                .next
                .checked_add(1)
                .assured("the pending index advances through a vector already in memory");
        }
        Ok(())
    }

    /// A row request emitter's answers for one write, applied to the members of the requests they
    /// name, as the ready payload store applies its other answers.
    ///
    /// A write that divided a request ended at it. It answers for the requests before that one
    /// alone, and the requests after it stay retained unanswered, which is no failure. The divided
    /// request leaves the store, and its parts take its place: each a run of its rows, in order,
    /// with the bytes the emitter prepared for it and the execution time of the request, so the
    /// next write sends the parts and then the requests after them. A division that names a request
    /// the write did not hand over, or whose parts do not carry its rows once each in at least two
    /// parts, breaks the contract and resolves nothing.
    pub(super) fn row_request_answers(
        &mut self,
        batches: &mut [EmitterPublishBatch],
        payloads: WrittenPayloads<EmitterWork>,
        outcome: RowRequestOutcome,
        lost_in_flight: Option<LostInFlightAction>,
    ) -> EmitterRuntimeResult<RowRequestAnswers> {
        let RowRequestOutcomeParts { answers, end } = outcome.into_parts();
        let Some(end) = end else {
            let answers = self
                .ready
                .answers(batches, payloads, answers, lost_in_flight)?;
            return Ok(RowRequestAnswers {
                answers,
                continue_writing: false,
            });
        };
        let id = match &end {
            RowRequestWriteEnd::Divide(division) => division.id,
            RowRequestWriteEnd::Unavailable(unavailable) => unavailable.id,
        };
        let record = id.index();
        match end {
            RowRequestWriteEnd::Unavailable(unavailable) => {
                if record >= payloads.record_count() {
                    return Err(Report::new(EmitterRuntimeError::UnknownEmitterRecord {
                        record,
                        records: payloads.record_count(),
                    }));
                }
                let prefix = payloads.prefix(record);
                let answers = self
                    .ready
                    .answers(batches, prefix, answers, lost_in_flight)?;
                let payload = self.ready.take_answered(&payloads, record);
                self.unavailable = Some(PendingUnavailableRequest {
                    members: payload.members,
                    next: 0,
                    error: (*unavailable).into_error(),
                });
                Ok(RowRequestAnswers {
                    answers,
                    continue_writing: true,
                })
            }
            RowRequestWriteEnd::Divide(RowRequestDivision { parts, .. }) => {
                let mut payload_parts = Vec::with_capacity(parts.len());
                for RowRequestPart { members, body } in parts {
                    payload_parts.push(PayloadPart {
                        members,
                        content: RowRequestBody { body, members },
                    });
                }
                let division = self
                    .ready
                    .check_division(&payloads, record, payload_parts)
                    .map_err(|invalid| {
                        Report::new(EmitterRuntimeError::RowRequestDivision {
                            record,
                            violation: RowRequestDivisionViolation::from(invalid),
                        })
                    })?;
                let answers = self.ready.answers(
                    batches,
                    payloads.before(record),
                    answers,
                    lost_in_flight,
                )?;
                self.ready.divide(division);
                Ok(RowRequestAnswers {
                    answers,
                    continue_writing: true,
                })
            }
        }
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[path = "emitter_record_writes_shuttle_tests.rs"]
mod shuttle_tests;

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use nervix_connector::{EmitterWriteError, UnavailableRowRequest};

    use super::*;
    use crate::runtime::test_fixtures::{acknowledged_batch as batch, emitter_context};

    fn position(batch_index: usize, row_index: usize) -> EmitterRecordPosition {
        EmitterRecordPosition {
            batch_index,
            row_index,
        }
    }

    fn assert_work(
        context: &EmitterConnectorContext,
        prepared: u64,
        in_flight: u64,
        payloads: u64,
        bytes: u64,
    ) {
        let expected = format!(
            "work: buffered=0 prepared={prepared} in_flight={in_flight} staged=0 \
             prepared_payloads={payloads} prepared_bytes={bytes} "
        );
        let lines = context.interactions.describe_lines();
        assert!(
            lines.iter().any(|line| line.starts_with(&expected)),
            "{lines:?}"
        );
    }

    fn payload(members: &[EmitterRecordPosition], bytes: &str) -> PreparedPayload<EncodedPayload> {
        PreparedPayload {
            members: members.to_vec(),
            occurred_at: Timestamp::from_unix_nanos(1),
            content: EncodedPayload {
                envelope: BatchEnvelope {
                    destination: Some(Arc::new(nervix_connector::RecordDestination {
                        key: Some(nervix_connector::RecordKey::String("key".to_string())),
                        source_partition: None,
                    })),
                    headers: EmitterHeaders::Text(vec![("source".to_string(), "a".to_string())]),
                    message_group: Some("group".to_string()),
                    clauses: None,
                },
                payload: bytes.as_bytes().to_vec(),
            },
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the external write outcome converts into the connector-owned prepared \
                      payload representation"
        )
    )]
    fn written(write: &PreparedWrite<EmitterRecord, EmitterWork>) -> Vec<(usize, Vec<u8>)> {
        write
            .records
            .iter()
            .map(|record| (record.id.index(), record.payload.clone()))
            .collect()
    }

    #[nervix_primitives::test]
    async fn branch_compaction_preserves_prepared_bytes_members_and_execution_time() {
        let context = emitter_context();
        let (discard, _) = batch(&[1], 10);
        let (first, first_acks) = batch(&[2, 3], 20);
        let (middle, _) = batch(&[4], 30);
        let (last, last_acks) = batch(&[5], 40);
        let mut batches = vec![discard, first, middle, last];
        let mut prepared = PreparedPayloads::observed(&context.interactions);
        for candidate in [
            payload(&[position(0, 0)], "[1]"),
            payload(&[position(1, 0), position(1, 1), position(3, 0)], "[2,3,5]"),
            payload(&[position(2, 0)], "[4]"),
        ] {
            prepared
                .retain(candidate, &mut batches)
                .assured("these members name distinct pending rows in the fixture batches");
        }
        assert_work(&context, 5, 0, 3, 13);
        prepared
            .remap_batches(&[None, Some(0), None, Some(1)])
            .await;
        assert_work(&context, 3, 0, 1, 7);
        let mut survivors = batches
            .into_iter()
            .enumerate()
            .filter_map(|(index, batch)| [1, 3].contains(&index).then_some(batch))
            .collect::<Vec<_>>();
        let write = prepared.next_write();
        assert_work(&context, 3, 3, 1, 7);
        assert_eq!(written(&write), vec![(0, b"[2,3,5]".to_vec())]);
        let record = &write.records[0];
        assert_eq!(record.occurred_at, Timestamp::from_unix_nanos(1));
        assert_eq!(
            record.key().map(nervix_connector::RecordKey::as_bytes),
            Some(b"key".as_slice())
        );
        assert_eq!(record.message_group.as_deref(), Some("group"));
        assert_eq!(
            record.headers,
            vec![("source".to_string(), "a".to_string())]
        );
        let mut outcome = PerRecordOutcome::with_capacity(1);
        outcome.deliver(EmitterRecordId::new(0));
        let answers = prepared
            .answers(&mut survivors, write.payloads, outcome, None)
            .assured("the remapped write names the surviving fixture rows");
        assert!(answers.unresolved.is_none());
        assert!(answers.rejected.is_empty());
        assert!(prepared.is_empty());
        assert_work(&context, 0, 0, 0, 0);
        for completion in first_acks.into_iter().chain(last_acks) {
            assert_eq!(completion.wait().await, AckOutcome::Ack);
        }
        assert_eq!(survivors[0].execution_now(), Timestamp::from_unix_nanos(20));
        assert_eq!(survivors[1].execution_now(), Timestamp::from_unix_nanos(40));
    }

    #[nervix_primitives::test]
    async fn prepared_payloads_count_in_the_emitters_line_until_they_are_answered_or_cleared() {
        let context = emitter_context();
        let memory = nervix_execution::HeldMemory::new();
        let held = |memory: &nervix_execution::HeldMemory| {
            let report = memory.report();
            let emitters = report
                .bytes_of(nervix_models::HeldMemoryHolder::Emitters)
                .assured("a report lists every kind of holder");
            (emitters, report.total_bytes)
        };
        let (discard, _) = batch(&[1], 10);
        let (first, first_acks) = batch(&[2, 3], 20);
        let (middle, _) = batch(&[4], 30);
        let (last, last_acks) = batch(&[5], 40);
        let mut batches = vec![discard, first, middle, last];
        let mut prepared = PreparedPayloads::observed(&context.interactions)
            .held_in(&memory.line(nervix_models::HeldMemoryHolder::Emitters));
        for candidate in [
            payload(&[position(0, 0)], "[1]"),
            payload(&[position(1, 0), position(1, 1), position(3, 0)], "[2,3,5]"),
            payload(&[position(2, 0)], "[4]"),
        ] {
            prepared
                .retain(candidate, &mut batches)
                .assured("these members name distinct pending rows in the fixture batches");
        }
        assert_eq!(
            held(&memory),
            (13, 13),
            "each prepared payload counts its own encoded bytes in the line and the total"
        );
        prepared
            .remap_batches(&[None, Some(0), None, Some(1)])
            .await;
        assert_eq!(
            held(&memory),
            (7, 7),
            "the payloads of discarded batches leave the count with them"
        );
        let mut survivors = batches
            .into_iter()
            .enumerate()
            .filter_map(|(index, batch)| [1, 3].contains(&index).then_some(batch))
            .collect::<Vec<_>>();
        let write = prepared.next_write();
        assert_eq!(
            held(&memory),
            (14, 14),
            "a payload out for writing is still held, and so is the copy the attempt sends"
        );
        drop(write);
        assert_eq!(
            held(&memory),
            (7, 7),
            "an attempt given up gives back its copy, and the payload waits for the next one"
        );
        let write = prepared.next_write();
        let mut outcome = PerRecordOutcome::with_capacity(1);
        outcome.deliver(EmitterRecordId::new(0));
        let answers = prepared
            .answers(&mut survivors, write.payloads, outcome, None)
            .assured("the remapped write names the surviving fixture rows");
        assert!(answers.unresolved.is_none());
        assert!(prepared.is_empty());
        assert_eq!(
            held(&memory),
            (0, 0),
            "an answered payload leaves the count"
        );
        for completion in first_acks.into_iter().chain(last_acks) {
            assert_eq!(completion.wait().await, AckOutcome::Ack);
        }

        let (next, _completions) = batch(&[6], 50);
        let mut batches = vec![next];
        prepared
            .retain(payload(&[position(0, 0)], "[6]"), &mut batches)
            .assured("the replacement batch has one pending row");
        assert_eq!(held(&memory), (3, 3));
        prepared.clear();
        assert_eq!(held(&memory), (0, 0), "a cleared store holds nothing");
        let (again, _completions) = batch(&[7], 60);
        let mut batches = vec![again];
        prepared
            .retain(payload(&[position(0, 0)], "[7]"), &mut batches)
            .assured("the next batch has one pending row");
        assert_eq!(held(&memory), (3, 3));
        drop(prepared);
        assert_eq!(
            held(&memory),
            (0, 0),
            "a dropped store gives back what it counted"
        );
    }

    #[test]
    fn cancelling_a_write_keeps_its_prepared_work_until_clear_or_store_drop() {
        let context = emitter_context();
        let (first, _completions) = batch(&[1, 2], 10);
        let mut batches = vec![first];
        let mut prepared = PreparedPayloads::observed(&context.interactions);
        prepared
            .retain(
                payload(&[position(0, 0), position(0, 1)], "[1,2]"),
                &mut batches,
            )
            .assured("the payload carries the two distinct pending rows");
        assert_work(&context, 2, 0, 1, 5);
        let write = prepared.next_write();
        assert_work(&context, 2, 2, 1, 5);
        drop(write);
        assert_work(&context, 2, 0, 1, 5);
        let retry = prepared.next_write();
        assert_eq!(written(&retry), vec![(0, b"[1,2]".to_vec())]);
        assert_work(&context, 2, 2, 1, 5);
        drop(retry);
        prepared.clear();
        assert_work(&context, 0, 0, 0, 0);

        let (next, _completions) = batch(&[3], 20);
        let mut batches = vec![next];
        prepared
            .retain(payload(&[position(0, 0)], "[3]"), &mut batches)
            .assured("the replacement batch has one pending row");
        assert_work(&context, 1, 0, 1, 3);
        drop(prepared);
        assert_work(&context, 0, 0, 0, 0);
    }

    #[nervix_primitives::test]
    async fn a_confirmed_payload_delivers_every_member_and_an_unanswered_one_is_written_unchanged()
    {
        let (first, first_completions) = batch(&[1, 2, 3], 10);
        let (second, second_completions) = batch(&[4, 5], 20);
        let mut batches = vec![first, second];
        let mut prepared = PreparedPayloads::default();
        for retained in [
            payload(&[position(0, 0), position(0, 1)], "[1,2]"),
            payload(&[position(0, 2), position(1, 0)], "[3,4]"),
            payload(&[position(1, 1)], "[5]"),
        ] {
            prepared
                .retain(retained, &mut batches)
                .expect("every member is a pending row of a buffered batch");
        }
        assert!(
            batches
                .iter()
                .all(|batch| batch.pending_record_rows().is_empty())
        );

        let write = prepared.next_write();
        assert_eq!(
            written(&write),
            vec![
                (0, b"[1,2]".to_vec()),
                (1, b"[3,4]".to_vec()),
                (2, b"[5]".to_vec()),
            ]
        );
        let first_record = write
            .records
            .first()
            .expect("the write carries three records");
        assert_eq!(
            first_record
                .destination
                .as_ref()
                .and_then(|destination| destination.key.as_ref())
                .map(nervix_connector::RecordKey::as_bytes),
            Some(b"key".as_slice())
        );
        assert_eq!(first_record.message_group.as_deref(), Some("group"));
        assert_eq!(
            first_record.headers,
            vec![("source".to_string(), "a".to_string())]
        );
        let mut outcome = PerRecordOutcome::with_capacity(1);
        outcome.deliver(EmitterRecordId::new(0));
        outcome.fail(Report::new(EmitterWriteError::Publish {
            connector: "test",
        }));

        let answers = prepared
            .answers(&mut batches, write.payloads, outcome, None)
            .expect("the answers name records of this write");
        assert!(answers.rejected.is_empty());
        let unresolved = answers
            .unresolved
            .expect("the emitter failed before answering for every record");
        assert!(emitter_publish_error_is_retryable(&unresolved));
        let [first_row, second_row, third_row] = first_completions
            .try_into()
            .expect("the first batch has three rows");
        assert_eq!(first_row.wait().await, AckOutcome::Ack);
        assert_eq!(second_row.wait().await, AckOutcome::Ack);
        assert_eq!(batches[0].resolved_rows(), vec![true, true, false]);
        assert_eq!(batches[1].resolved_rows(), vec![false, false]);

        let retry = prepared.next_write();
        assert_eq!(
            written(&retry),
            vec![(0, b"[3,4]".to_vec()), (1, b"[5]".to_vec())],
            "a retry writes exactly the unanswered payloads, in their order"
        );
        let mut outcome = PerRecordOutcome::with_capacity(2);
        outcome.deliver(EmitterRecordId::new(1));
        outcome.deliver(EmitterRecordId::new(0));
        let answers = prepared
            .answers(&mut batches, retry.payloads, outcome, None)
            .expect("the answers name records of this write");
        assert!(answers.unresolved.is_none());
        assert!(prepared.is_empty());
        assert_eq!(third_row.wait().await, AckOutcome::Ack);
        for completion in second_completions {
            assert_eq!(completion.wait().await, AckOutcome::Ack);
        }
    }

    #[nervix_primitives::test]
    async fn a_rejected_payload_rejects_every_member_with_one_reference_and_its_own_time() {
        let (first, first_completions) = batch(&[1], 10);
        let (second, second_completions) = batch(&[2], 20);
        let mut batches = vec![first, second];
        let mut prepared = PreparedPayloads::default();
        prepared
            .retain(
                payload(&[position(0, 0), position(1, 0)], "[1,2]"),
                &mut batches,
            )
            .expect("both members are pending rows of buffered batches");
        let write = prepared.next_write();
        let mut outcome = PerRecordOutcome::with_capacity(0);
        outcome.reject(RejectedEmitterMember::external(
            EmitterRecordId::new(0),
            Timestamp::from_unix_nanos(1),
            "refused".to_string(),
            None,
        ));

        let answers = prepared
            .answers(&mut batches, write.payloads, outcome, None)
            .expect("the answers name records of this write");

        assert!(prepared.is_empty());
        assert!(answers.unresolved.is_none());
        let rejected = answers
            .rejected
            .iter()
            .map(|rejected| {
                let error = rejected
                    .structured_error()
                    .expect("an emitter rejection carries its structured error");
                (rejected.position, error.reference, error.occurred_at)
            })
            .collect::<Vec<_>>();
        let reference = rejected[0].1;
        assert_eq!(
            rejected,
            vec![
                (position(0, 0), reference, Timestamp::from_unix_nanos(10)),
                (position(1, 0), reference, Timestamp::from_unix_nanos(20)),
            ]
        );
        assert_eq!(
            batches[0].pending_record_rows(),
            vec![0],
            "a member waits for its message error as a pending row"
        );

        answers
            .apply(
                &emitter_context(),
                &mut batches,
                DeliveredAcknowledgements::Host,
            )
            .await
            .expect("delivering both message errors succeeds");
        assert!(
            batches
                .iter()
                .all(|batch| batch.resolved_rows() == vec![true])
        );
        for completion in first_completions.into_iter().chain(second_completions) {
            assert_eq!(
                completion.wait().await,
                AckOutcome::NoAck("refused".to_string())
            );
        }
    }

    #[test]
    fn retained_payloads_are_written_in_packing_order() {
        let (first, _first_completions) = batch(&[1], 10);
        let (second, _second_completions) = batch(&[2], 20);
        let mut batches = vec![first, second];
        let mut prepared = PreparedPayloads::default();
        prepared
            .retain(payload(&[position(1, 0)], "later"), &mut batches)
            .expect("the member is a pending row");
        prepared
            .retain(payload(&[position(0, 0)], "earlier"), &mut batches)
            .expect("the member is a pending row");

        assert_eq!(
            written(&prepared.next_write()),
            vec![(0, b"earlier".to_vec()), (1, b"later".to_vec())]
        );
    }

    #[test]
    fn a_row_is_carried_by_one_payload_at_a_time() {
        let (first, _completions) = batch(&[1, 2], 10);
        let mut batches = vec![first];
        let mut prepared = PreparedPayloads::default();
        prepared
            .retain(payload(&[position(0, 0)], "first"), &mut batches)
            .expect("the member is a pending row");

        let error = prepared
            .retain(
                payload(&[position(0, 1), position(0, 0)], "second"),
                &mut batches,
            )
            .expect_err("a prepared row cannot join a second payload");
        assert_eq!(
            *error.current_context(),
            EmitterRuntimeError::RowAlreadyPrepared { row: 0 }
        );
        let missing = prepared
            .retain(payload(&[position(1, 0)], "missing"), &mut batches)
            .expect_err("a member must be a row of a buffered batch");
        assert_eq!(*missing.current_context(), EmitterRuntimeError::EncodeBatch);
    }

    #[test]
    fn answers_for_records_outside_the_write_or_given_twice_break_the_contract() {
        let (first, _completions) = batch(&[1, 2], 10);
        let mut batches = vec![first];
        let mut prepared = PreparedPayloads::default();
        prepared
            .retain(payload(&[position(0, 0)], "first"), &mut batches)
            .expect("the member is a pending row");
        prepared
            .retain(payload(&[position(0, 1)], "second"), &mut batches)
            .expect("the member is a pending row");

        let mut unknown = PerRecordOutcome::with_capacity(1);
        unknown.deliver(EmitterRecordId::new(5));
        let error = prepared
            .answers(&mut batches, prepared.next_write().payloads, unknown, None)
            .expect_err("record 5 is not part of a two-record write");
        assert_eq!(
            *error.current_context(),
            EmitterRuntimeError::UnknownEmitterRecord {
                record: 5,
                records: 2,
            }
        );

        let mut twice = PerRecordOutcome::with_capacity(1);
        twice.deliver(EmitterRecordId::new(0));
        twice.reject(RejectedEmitterMember::external(
            EmitterRecordId::new(0),
            Timestamp::from_unix_nanos(1),
            "refused".to_string(),
            None,
        ));
        let error = prepared
            .answers(&mut batches, prepared.next_write().payloads, twice, None)
            .expect_err("one record has one answer");
        assert_eq!(
            *error.current_context(),
            EmitterRuntimeError::EmitterRecordAnsweredTwice { record: 0 }
        );
        assert!(!emitter_publish_error_is_retryable(&error));
        assert_eq!(
            prepared.next_write().records.len(),
            2,
            "an outcome that breaks the contract resolves nothing"
        );
        assert_eq!(batches[0].resolved_rows(), vec![false, false]);
    }

    #[test]
    fn a_write_left_partly_unanswered_without_a_failure_is_retried() {
        let (first, _completions) = batch(&[1, 2], 10);
        let mut batches = vec![first];
        let mut prepared = PreparedPayloads::default();
        prepared
            .retain(payload(&[position(0, 0)], "first"), &mut batches)
            .expect("the member is a pending row");
        prepared
            .retain(payload(&[position(0, 1)], "second"), &mut batches)
            .expect("the member is a pending row");
        let mut outcome = PerRecordOutcome::with_capacity(1);
        outcome.deliver(EmitterRecordId::new(0));

        let answers = prepared
            .answers(&mut batches, prepared.next_write().payloads, outcome, None)
            .expect("the answer names a record of this write");

        let unresolved = answers
            .unresolved
            .expect("an unanswered record leaves the write unresolved");
        assert_eq!(
            *unresolved.current_context(),
            EmitterRuntimeError::UnansweredEmitterRecords {
                unanswered: 1,
                records: 2,
            }
        );
        assert!(emitter_publish_error_is_retryable(&unresolved));
        assert_eq!(
            written(&prepared.next_write()),
            vec![(0, b"second".to_vec())]
        );
    }

    /// Retains a row request carrying `rows` of batch 0, whose mapping was evaluated at 30.
    fn retain_row_request(
        prepared: &mut PreparedPayloads<RowRequestBody>,
        batches: &mut [EmitterPublishBatch],
        rows: &[usize],
        body: &str,
    ) {
        let mut members = Vec::with_capacity(rows.len());
        for row in rows {
            members.push(position(0, *row));
        }
        prepared
            .retain(
                PreparedPayload {
                    members,
                    occurred_at: Timestamp::from_unix_nanos(30),
                    content: RowRequestBody {
                        body: body.as_bytes().to_vec(),
                        members: NonZeroUsize::new(rows.len())
                            .expect("a test request carries a row"),
                    },
                },
                batches,
            )
            .expect("each row is carried by one request");
    }

    /// The division of the request written as `record` into parts carrying `members` rows each,
    /// with the bytes `part <n>`.
    fn division(record: usize, members: &[usize]) -> RowRequestOutcome {
        let mut parts = Vec::with_capacity(members.len());
        for (index, count) in members.iter().enumerate() {
            parts.push(RowRequestPart {
                members: NonZeroUsize::new(*count).expect("a test part carries a row"),
                body: format!("part {index}").into_bytes(),
            });
        }
        let mut outcome = RowRequestOutcome::with_capacity(0);
        outcome.divide(RowRequestDivision {
            id: EmitterRecordId::new(record),
            parts,
        });
        outcome
    }

    #[test]
    fn a_divided_request_is_replaced_by_its_parts_ahead_of_the_requests_after_it() {
        let context = emitter_context();
        let (first, _completions) = batch(&[1, 2, 3, 4], 10);
        let mut batches = vec![first];
        let mut prepared = RowRequestStore::observed(&context);
        retain_row_request(&mut prepared.ready, &mut batches, &[0], "first");
        retain_row_request(&mut prepared.ready, &mut batches, &[1, 2], "second");
        retain_row_request(&mut prepared.ready, &mut batches, &[3], "third");
        let write = prepared.next_write();

        let mut outcome = division(1, &[1, 1]);
        outcome.deliver(EmitterRecordId::new(0));
        let answered = prepared
            .row_request_answers(&mut batches, write.payloads, outcome, None)
            .expect("the division carries its request's rows once each");

        assert!(answered.continue_writing);
        assert!(
            answered.answers.unresolved.is_none(),
            "the requests after a division are no failure"
        );
        assert_eq!(batches[0].resolved_rows(), vec![true, false, false, false]);
        // "part 0", "part 1" and "third" carry rows 1, 2 and 3.
        assert_work(&context, 3, 0, 3, 17);
        let next = prepared.next_write();
        let mut handed = Vec::with_capacity(next.records.len());
        for request in &next.records {
            handed.push((
                request.id,
                request.members,
                request.occurred_at,
                String::from_utf8(request.body.clone()).expect("test bodies are text"),
            ));
        }
        assert_eq!(
            handed,
            vec![
                (
                    EmitterRecordId::new(0),
                    NonZeroUsize::MIN,
                    Timestamp::from_unix_nanos(30),
                    "part 0".to_string()
                ),
                (
                    EmitterRecordId::new(1),
                    NonZeroUsize::MIN,
                    Timestamp::from_unix_nanos(30),
                    "part 1".to_string()
                ),
                (
                    EmitterRecordId::new(2),
                    NonZeroUsize::MIN,
                    Timestamp::from_unix_nanos(30),
                    "third".to_string()
                ),
            ],
            "the parts take their request's place, ahead of the request packed after it"
        );
    }

    #[nervix_primitives::test]
    async fn an_unreadable_response_leaves_no_retryable_request_while_its_error_is_reported() {
        let context = emitter_context();
        let memory = nervix_execution::HeldMemory::new();
        let (batch, _completions) = batch(&[1, 2, 3], 10);
        let mut batches = vec![batch];
        let mut prepared = RowRequestStore::observed(&context)
            .held_in(&memory.line(nervix_models::HeldMemoryHolder::Emitters));
        retain_row_request(&mut prepared.ready, &mut batches, &[0, 1], "accepted");
        retain_row_request(&mut prepared.ready, &mut batches, &[2], "next");
        assert_eq!(memory.report().total_bytes, 12);
        let write = prepared.next_write();
        let mut outcome = RowRequestOutcome::with_capacity(2);
        outcome.unavailable(UnavailableRowRequest::new(
            EmitterRecordId::new(0),
            Timestamp::from_unix_nanos(10),
            "collector response exceeded receive limit".to_string(),
        ));

        let answered = prepared
            .row_request_answers(&mut batches, write.payloads, outcome, None)
            .assured("the terminal request names the first request in this write");
        assert!(answered.continue_writing);
        assert!(answered.answers.unresolved.is_none());
        assert_eq!(batches[0].resolved_rows(), [false, false, false]);
        assert_eq!(
            memory.report().total_bytes,
            4,
            "the terminal export frees its encoded request while the later request stays held"
        );
        let retryable = prepared.next_write();
        assert_eq!(retryable.records.len(), 1);
        assert_eq!(retryable.records[0].body, b"next");
        drop(retryable);

        prepared
            .report_unavailable(&context, &mut batches)
            .await
            .assured("the fixture has no error arm to fail delivery");
        assert_eq!(batches[0].resolved_rows(), [true, true, false]);
        let after = prepared.next_write();
        assert_eq!(after.records.len(), 1);
        assert_eq!(after.records[0].body, b"next");
        drop(after);
        drop(prepared);
        assert_eq!(memory.report().total_bytes, 0);
    }

    #[test]
    fn a_division_that_does_not_carry_its_requests_rows_once_each_in_parts_breaks_the_contract() {
        for (record, members, violation) in [
            (3, vec![1, 1], RowRequestDivisionViolation::Unknown),
            (
                1,
                vec![3],
                RowRequestDivisionViolation::TooFewParts { parts: 1 },
            ),
            // Parts that carry more rows than the request did, in their rows or in their count.
            (
                1,
                vec![1, 3],
                RowRequestDivisionViolation::Members { divided: 3 },
            ),
            (
                1,
                vec![1, 1, 1, 1],
                RowRequestDivisionViolation::Members { divided: 3 },
            ),
            // Parts that leave a row of the request out.
            (
                1,
                vec![1, 1],
                RowRequestDivisionViolation::Members { divided: 3 },
            ),
        ] {
            let context = emitter_context();
            let (first, _completions) = batch(&[1, 2, 3, 4], 10);
            let mut batches = vec![first];
            let mut prepared = RowRequestStore::observed(&context);
            retain_row_request(&mut prepared.ready, &mut batches, &[0], "first");
            retain_row_request(&mut prepared.ready, &mut batches, &[1, 2, 3], "second");
            let write = prepared.next_write();

            let mut outcome = division(record, &members);
            outcome.deliver(EmitterRecordId::new(0));
            let Err(error) =
                prepared.row_request_answers(&mut batches, write.payloads, outcome, None)
            else {
                panic!("dividing record {record} into {members:?} breaks the contract");
            };

            assert_eq!(
                *error.current_context(),
                EmitterRuntimeError::RowRequestDivision { record, violation }
            );
            assert!(!emitter_publish_error_is_retryable(&error));
            assert_eq!(
                batches[0].resolved_rows(),
                vec![false; 4],
                "a broken division resolves nothing"
            );
            assert_eq!(prepared.next_write().records.len(), 2);
            assert_work(&context, 4, 0, 2, 11);
        }
    }

    fn row_request(rows: &[usize], body: &str) -> PreparedRowRequest {
        let mut members = Vec::with_capacity(rows.len());
        for row in rows {
            members.push(position(2, *row));
        }
        PreparedRowRequest {
            members,
            body: body.as_bytes().to_vec(),
        }
    }

    fn refused(row: usize) -> RejectedEmitterMember<EmitterRecordPosition> {
        RejectedEmitterMember::invalid(
            position(2, row),
            Timestamp::from_unix_nanos(1),
            "refused".to_string(),
            [],
        )
    }

    /// Checks a preparation of rows 0, 1, 3 and 4 of batch 2, whose mapping was evaluated at 30.
    fn check(preparation: RowRequestPreparation) -> EmitterRuntimeResult<CheckedPreparation> {
        CheckedPreparation::check(
            preparation,
            2,
            &[0, 1, 3, 4],
            Timestamp::from_unix_nanos(30),
        )
    }

    #[test]
    fn a_preparation_that_answers_every_row_once_in_order_is_kept_as_it_was_prepared() {
        let checked = check(RowRequestPreparation {
            requests: vec![row_request(&[0, 1], "first"), row_request(&[4], "second")],
            rejected: vec![refused(3)],
        })
        .expect("every row is answered once and the requests follow source order");

        let requests = checked
            .requests
            .iter()
            .map(|request| {
                (
                    request.members.clone(),
                    request.occurred_at,
                    request.content.body.clone(),
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(
            requests,
            vec![
                (
                    vec![position(2, 0), position(2, 1)],
                    Timestamp::from_unix_nanos(30),
                    b"first".to_vec()
                ),
                (
                    vec![position(2, 4)],
                    Timestamp::from_unix_nanos(30),
                    b"second".to_vec()
                ),
            ]
        );
        let [refusal] = checked.rejected.as_slice() else {
            panic!("the one refused row is delivered with its own error");
        };
        assert_eq!(refusal.position, position(2, 3));
        assert_eq!(
            refusal
                .structured_error()
                .map(|error| error.message.as_str()),
            Some("refused")
        );
    }

    #[test]
    fn a_preparation_that_breaks_its_contract_fails_without_a_retry() {
        let foreign_row = RowRequestPreparation {
            requests: vec![
                row_request(&[0, 1, 3], "first"),
                PreparedRowRequest {
                    members: vec![position(5, 4)],
                    body: b"second".to_vec(),
                },
            ],
            rejected: Vec::new(),
        };
        let cases = [
            (
                foreign_row,
                RowPreparationViolation::Unselected { batch: 5, row: 4 },
            ),
            (
                RowRequestPreparation {
                    requests: vec![row_request(&[0, 1, 2, 3, 4], "first")],
                    rejected: Vec::new(),
                },
                RowPreparationViolation::Unselected { batch: 2, row: 2 },
            ),
            (
                RowRequestPreparation {
                    requests: vec![
                        row_request(&[0, 1], "first"),
                        row_request(&[1, 3, 4], "second"),
                    ],
                    rejected: Vec::new(),
                },
                RowPreparationViolation::AnsweredTwice { batch: 2, row: 1 },
            ),
            (
                RowRequestPreparation {
                    requests: vec![row_request(&[0, 1, 3, 4], "first")],
                    rejected: vec![refused(3)],
                },
                RowPreparationViolation::AnsweredTwice { batch: 2, row: 3 },
            ),
            (
                RowRequestPreparation {
                    requests: vec![
                        row_request(&[3, 4], "first"),
                        row_request(&[0, 1], "second"),
                    ],
                    rejected: Vec::new(),
                },
                RowPreparationViolation::OutOfOrder { batch: 2, row: 0 },
            ),
            (
                RowRequestPreparation {
                    requests: vec![
                        row_request(&[0, 1, 3, 4], "first"),
                        row_request(&[], "empty"),
                    ],
                    rejected: Vec::new(),
                },
                RowPreparationViolation::EmptyRequest,
            ),
            (
                RowRequestPreparation {
                    requests: vec![row_request(&[0, 1], "first")],
                    rejected: vec![refused(4)],
                },
                RowPreparationViolation::Unanswered {
                    unanswered: 1,
                    rows: 4,
                },
            ),
        ];
        for (preparation, violation) in cases {
            let error = check(preparation).expect_err("the preparation breaks its contract");
            assert_eq!(
                *error.current_context(),
                EmitterRuntimeError::RowPreparation {
                    batch_index: 2,
                    violation,
                }
            );
            assert!(
                !emitter_publish_error_is_retryable(&error),
                "the same emitter would prepare the same rows the same way again"
            );
        }
    }

    /// How a generated preparation is spoiled after it was built answering every row once in
    /// order, so both kept and refused preparations are reached.
    #[derive(Debug, bolero::TypeGenerator)]
    enum PreparationDefect {
        /// A member is carried again at the end of a request.
        RepeatMember { member: u8, request: u8 },
        /// Two members trade places.
        SwapMembers { first: u8, second: u8 },
        /// A member is left out of its request.
        DropMember { member: u8 },
        /// A request carries no row.
        EmptyRequest { at: u8 },
        /// A request carries a row the write did not hand over, or a row of another batch.
        ForeignMember {
            request: u8,
            row: u8,
            other_batch: bool,
        },
        /// A member of a request is refused as well.
        RefuseMember { member: u8 },
    }

    /// Where one member of a preparation sits: its request and its place in that request.
    #[derive(Debug, Clone, Copy)]
    struct MemberSlot {
        request: usize,
        slot: usize,
    }

    impl MemberSlot {
        /// Every member of `requests`, request by request.
        fn all(requests: &[PreparedRowRequest]) -> Vec<Self> {
            let mut members = Vec::new();
            for (request, prepared) in requests.iter().enumerate() {
                for slot in 0..prepared.members.len() {
                    members.push(Self { request, slot });
                }
            }
            members
        }
    }

    impl PreparationDefect {
        /// Spoils a preparation of the rows `handed` hands over. A defect that names a member or a
        /// request leaves a preparation without one as it is.
        fn apply(
            &self,
            requests: &mut Vec<PreparedRowRequest>,
            rejected: &mut Vec<RejectedEmitterMember<EmitterRecordPosition>>,
            handed: &[HandedBatch],
        ) {
            let members = MemberSlot::all(requests);
            match self {
                Self::RepeatMember { member, request } => {
                    if members.is_empty() {
                        return;
                    }
                    let from = members[usize::from(*member) % members.len()];
                    let repeated = requests[from.request].members[from.slot];
                    let into = usize::from(*request) % requests.len();
                    requests[into].members.push(repeated);
                }
                Self::SwapMembers { first, second } => {
                    if members.is_empty() {
                        return;
                    }
                    let first = members[usize::from(*first) % members.len()];
                    let second = members[usize::from(*second) % members.len()];
                    let first_position = requests[first.request].members[first.slot];
                    let second_position = requests[second.request].members[second.slot];
                    requests[first.request].members[first.slot] = second_position;
                    requests[second.request].members[second.slot] = first_position;
                }
                Self::DropMember { member } => {
                    if members.is_empty() {
                        return;
                    }
                    let dropped = members[usize::from(*member) % members.len()];
                    requests[dropped.request].members.remove(dropped.slot);
                }
                Self::EmptyRequest { at } => {
                    let at = usize::from(*at) % (requests.len() + 1);
                    requests.insert(
                        at,
                        PreparedRowRequest {
                            members: Vec::new(),
                            body: b"empty".to_vec(),
                        },
                    );
                }
                Self::ForeignMember {
                    request,
                    row,
                    other_batch,
                } => {
                    if requests.is_empty() {
                        return;
                    }
                    let batch = &handed[usize::from(*request) % handed.len()];
                    let position = if *other_batch {
                        let last = &handed[handed.len() - 1];
                        EmitterRecordPosition {
                            batch_index: last.batch_index + 1,
                            row_index: usize::from(*row % 24),
                        }
                    } else {
                        let mut row = usize::from(*row % 24);
                        while batch.rows.contains(&row) {
                            row += 1;
                        }
                        EmitterRecordPosition {
                            batch_index: batch.batch_index,
                            row_index: row,
                        }
                    };
                    let into = usize::from(*request) % requests.len();
                    requests[into].members.push(position);
                }
                Self::RefuseMember { member } => {
                    if members.is_empty() {
                        return;
                    }
                    let refused = members[usize::from(*member) % members.len()];
                    rejected.push(RejectedEmitterMember::invalid(
                        requests[refused.request].members[refused.slot],
                        Timestamp::from_unix_nanos(1),
                        "refused twice".to_string(),
                        [],
                    ));
                }
            }
        }
    }

    /// The rows one batch of a run hands over, ascending and distinct as a projection selects them.
    struct HandedBatch {
        batch_index: usize,
        rows: Vec<usize>,
    }

    impl HandedBatch {
        fn of(batch_index: usize, rows: &[u8]) -> Self {
            let rows = rows
                .iter()
                .map(|row| usize::from(row % 24))
                .collect::<BTreeSet<_>>();
            Self {
                batch_index,
                rows: rows.into_iter().collect(),
            }
        }
    }

    /// A batch of a generated run that follows another one.
    #[derive(Debug, bolero::TypeGenerator)]
    struct FollowingBatch {
        /// How many batches lie between this one and the one before it.
        skipped: u8,
        #[generator(bolero::generator::produce_with::<Vec<u8>>().len(0_usize..=6))]
        rows: Vec<u8>,
    }

    /// A generated preparation of the rows a run of one to three batches hands over: a plan that
    /// sends each row in the open request, in a new request, or refuses it, then defects.
    #[derive(Debug, bolero::TypeGenerator)]
    struct PreparationCase {
        batch_index: u8,
        #[generator(bolero::generator::produce_with::<Vec<u8>>().len(0_usize..=12))]
        rows: Vec<u8>,
        #[generator(bolero::generator::produce_with::<Vec<u8>>().len(0_usize..=12))]
        plan: Vec<u8>,
        #[generator(bolero::generator::produce_with::<Vec<PreparationDefect>>().len(0_usize..=2))]
        defects: Vec<PreparationDefect>,
        #[generator(bolero::generator::produce_with::<Vec<FollowingBatch>>().len(0_usize..=2))]
        following: Vec<FollowingBatch>,
    }

    impl PreparationCase {
        fn handed(&self) -> Vec<HandedBatch> {
            let mut batch_index = usize::from(self.batch_index % 4);
            let mut handed = vec![HandedBatch::of(batch_index, &self.rows)];
            for following in &self.following {
                batch_index += 1 + usize::from(following.skipped % 3);
                handed.push(HandedBatch::of(batch_index, &following.rows));
            }
            handed
        }

        fn preparation(&self, handed: &[HandedBatch]) -> RowRequestPreparation {
            let mut requests: Vec<PreparedRowRequest> = Vec::new();
            let mut rejected = Vec::new();
            let mut plan = self.plan.iter();
            for batch in handed {
                for row in &batch.rows {
                    let position = EmitterRecordPosition {
                        batch_index: batch.batch_index,
                        row_index: *row,
                    };
                    let choice = match plan.next() {
                        Some(choice) => choice % 3,
                        None => 0,
                    };
                    if choice == 2 {
                        rejected.push(RejectedEmitterMember::invalid(
                            position,
                            Timestamp::from_unix_nanos(1),
                            format!("refused {row}"),
                            [],
                        ));
                        continue;
                    }
                    if choice == 0
                        && let Some(open) = requests.last_mut()
                    {
                        open.members.push(position);
                        continue;
                    }
                    let body = format!("request {}", requests.len()).into_bytes();
                    requests.push(PreparedRowRequest {
                        members: vec![position],
                        body,
                    });
                }
            }
            for defect in &self.defects {
                defect.apply(&mut requests, &mut rejected, handed);
            }
            RowRequestPreparation { requests, rejected }
        }
    }

    /// The rows handed over, each with whether the reference has read an answer for it.
    struct AnsweredRows(BTreeMap<EmitterRecordPosition, bool>);

    impl AnsweredRows {
        fn new(handed: &[HandedBatch]) -> Self {
            let mut rows = BTreeMap::new();
            for batch in handed {
                for row in &batch.rows {
                    rows.insert(
                        EmitterRecordPosition {
                            batch_index: batch.batch_index,
                            row_index: *row,
                        },
                        false,
                    );
                }
            }
            Self(rows)
        }

        /// Answers for the row at `position`, or names how answering for it breaks the contract.
        fn answer(&mut self, position: EmitterRecordPosition) -> Option<RowPreparationViolation> {
            let batch = position.batch_index;
            let row = position.row_index;
            let Some(answered) = self.0.get_mut(&position) else {
                return Some(RowPreparationViolation::Unselected { batch, row });
            };
            if *answered {
                return Some(RowPreparationViolation::AnsweredTwice { batch, row });
            }
            *answered = true;
            None
        }

        /// The violation of leaving selected rows unanswered, when any are.
        fn unanswered(&self) -> Option<RowPreparationViolation> {
            let unanswered = self.0.values().filter(|answered| !**answered).count();
            if unanswered == 0 {
                return None;
            }
            Some(RowPreparationViolation::Unanswered {
                unanswered,
                rows: self.0.len(),
            })
        }
    }

    /// The first way `preparation` breaks its contract, in the order the requests, their members
    /// and then the refusals are read, before the rows left unanswered are counted.
    fn reference_violation(
        preparation: &RowRequestPreparation,
        handed: &[HandedBatch],
    ) -> Option<RowPreparationViolation> {
        let mut answered = AnsweredRows::new(handed);
        let mut previous: Option<EmitterRecordPosition> = None;
        for request in &preparation.requests {
            if request.members.is_empty() {
                return Some(RowPreparationViolation::EmptyRequest);
            }
            for member in &request.members {
                if let Some(violation) = answered.answer(*member) {
                    return Some(violation);
                }
                if let Some(previous) = previous
                    && *member < previous
                {
                    return Some(RowPreparationViolation::OutOfOrder {
                        batch: member.batch_index,
                        row: member.row_index,
                    });
                }
                previous = Some(*member);
            }
        }
        for refusal in &preparation.rejected {
            if let Some(violation) = answered.answer(refusal.id) {
                return Some(violation);
            }
        }
        answered.unanswered()
    }

    /// Checks `preparation` as the host does: that of one batch as a row request emitter's, whose
    /// requests it keeps as they are, and that of a longer run as a row write emitter's.
    fn checked_refusals(
        preparation: RowRequestPreparation,
        handed: &[HandedBatch],
    ) -> EmitterRuntimeResult<Vec<RejectedEmitterRecord>> {
        if let [batch] = handed {
            let mut requests = Vec::with_capacity(preparation.requests.len());
            for request in &preparation.requests {
                requests.push((request.members.clone(), request.body.clone()));
            }
            let occurred_at = Timestamp::from_unix_nanos(30);
            let checked = CheckedPreparation::check(
                preparation,
                batch.batch_index,
                &batch.rows,
                occurred_at,
            )?;
            let mut kept = Vec::with_capacity(checked.requests.len());
            for request in checked.requests {
                assert_eq!(request.occurred_at, occurred_at);
                kept.push((request.members, request.content.body));
            }
            assert_eq!(kept, requests);
            return Ok(checked.rejected);
        }
        let mut answers = PreparedRowAnswers::default();
        for batch in handed {
            answers.hand_over(batch.batch_index, &batch.rows);
        }
        for request in &preparation.requests {
            answers.carry(&request.members)?;
        }
        answers.refuse_and_finish(preparation.rejected)
    }

    /// A preparation of one batch or of a run of them is kept, request by request and byte for
    /// byte, exactly when every row handed over is a member of one request or refused, no request is
    /// empty and the members follow source order; otherwise it fails with the first violation and
    /// no retry.
    #[test]
    fn bolero_preparations_are_kept_exactly_when_every_row_is_answered_once_in_order() {
        bolero::check!()
            .with_iterations(256)
            .with_max_len(256)
            .with_type::<PreparationCase>()
            .for_each(|case| {
                let handed = case.handed();
                let preparation = case.preparation(&handed);
                let expected = reference_violation(&preparation, &handed);
                let refusals = preparation
                    .rejected
                    .iter()
                    .map(|refusal| (refusal.id, refusal.error.message.clone()))
                    .collect::<Vec<_>>();
                match (checked_refusals(preparation, &handed), expected) {
                    (Ok(checked), None) => {
                        let mut kept = Vec::with_capacity(checked.len());
                        for refusal in &checked {
                            let error = refusal
                                .structured_error()
                                .assured("a refused row keeps the emitter's error");
                            kept.push((refusal.position, error.message.clone()));
                        }
                        assert_eq!(kept, refusals);
                    }
                    (Err(error), Some(violation)) => {
                        assert_eq!(
                            *error.current_context(),
                            EmitterRuntimeError::RowPreparation {
                                batch_index: handed[0].batch_index,
                                violation,
                            }
                        );
                        assert!(!emitter_publish_error_is_retryable(&error));
                    }
                    (checked, expected) => {
                        panic!("checked {checked:?}, expected the violation {expected:?}")
                    }
                }
            });
    }

    /// The rows of the batches a retention sequence buffers, in batch order.
    const RETAINED_BATCH_ROWS: [usize; 3] = [3, 1, 4];

    /// One generated step over the payloads retained for an emitter.
    #[derive(Debug, bolero::TypeGenerator)]
    enum RetentionStep {
        /// The next rows of the buffered batches, in packing order, are prepared as one payload.
        Pack { members: u8, envelope: u8 },
        /// One write of every retained payload, answered record by record, and possibly failed.
        Write {
            #[generator(bolero::generator::produce_with::<Vec<u8>>().len(0_usize..=8))]
            answers: Vec<u8>,
            failed: bool,
        },
    }

    /// What the model retains for one payload: its members, bytes and envelope.
    #[derive(Debug, Clone, PartialEq)]
    struct RetainedModel {
        members: Vec<EmitterRecordPosition>,
        payload: Vec<u8>,
        envelope: BatchEnvelope,
    }

    fn envelope_variant(variant: u8) -> BatchEnvelope {
        match variant % 9 {
            0 => BatchEnvelope {
                destination: None,
                headers: EmitterHeaders::Text(Vec::new()),
                message_group: None,
                clauses: None,
            },
            1 => BatchEnvelope {
                destination: Some(Arc::new(nervix_connector::RecordDestination {
                    key: Some(nervix_connector::RecordKey::String(format!(
                        "key-{variant}"
                    ))),
                    source_partition: None,
                })),
                headers: EmitterHeaders::Text(vec![("trace".to_string(), variant.to_string())]),
                message_group: None,
                clauses: None,
            },
            2 => BatchEnvelope {
                destination: None,
                headers: EmitterHeaders::Text(Vec::new()),
                message_group: Some(format!("group-{variant}")),
                clauses: None,
            },
            3 => BatchEnvelope {
                destination: None,
                headers: EmitterHeaders::Typed(vec![
                    nervix_connector::TypedRecordHeader {
                        name: "attempt".to_string(),
                        value: nervix_connector::PropertyValue::I64(i64::from(variant)),
                    },
                    nervix_connector::TypedRecordHeader {
                        name: "digest".to_string(),
                        value: nervix_connector::PropertyValue::Bytes(vec![variant, 0]),
                    },
                ]),
                message_group: None,
                clauses: None,
            },
            5..=7 => BatchEnvelope {
                destination: Some(Arc::new(nervix_connector::RecordDestination {
                    key: match variant % 9 {
                        5 => Some(nervix_connector::RecordKey::Bytes(vec![0, 255, variant])),
                        6 => Some(nervix_connector::RecordKey::String(String::new())),
                        _ => None,
                    },
                    source_partition: Some(u64::from(variant)),
                })),
                headers: EmitterHeaders::Text(Vec::new()),
                message_group: None,
                clauses: None,
            },
            4 => BatchEnvelope {
                destination: None,
                headers: EmitterHeaders::Text(vec![
                    ("trace".to_owned(), "first".to_owned()),
                    ("trace".to_owned(), "second".to_owned()),
                ]),
                message_group: None,
                clauses: Some(Arc::new(nervix_connector::RecordEnvelope {
                    retain: true,
                    properties: vec![
                        nervix_connector::RecordProperty {
                            name: "content_type",
                            value: nervix_connector::PropertyValue::String(
                                "application/json".to_owned(),
                            ),
                        },
                        nervix_connector::RecordProperty {
                            name: "message_expiry",
                            value: nervix_connector::PropertyValue::U32(u32::from(variant)),
                        },
                        nervix_connector::RecordProperty {
                            name: "response_topic",
                            value: nervix_connector::PropertyValue::String(format!(
                                "responses/{variant}"
                            )),
                        },
                        nervix_connector::RecordProperty {
                            name: "correlation_data",
                            value: nervix_connector::PropertyValue::Bytes(vec![variant, 0, 255]),
                        },
                    ],
                    ..Default::default()
                })),
            },
            _ => BatchEnvelope {
                destination: None,
                headers: EmitterHeaders::Text(Vec::new()),
                message_group: None,
                clauses: Some(
                    RecordEnvelope {
                        message_id: Some(format!("message-{variant}")),
                        reply_to: Some(format!("reply-{variant}")),
                        ..RecordEnvelope::default()
                    }
                    .into(),
                ),
            },
        }
    }

    /// The payloads retained for an emitter beside a model of them: the payloads the model still
    /// retains by their first member, the members it resolved, and the members of rejected
    /// payloads that wait for their message error.
    struct RetentionCheck {
        batches: Vec<EmitterPublishBatch>,
        positions: Vec<EmitterRecordPosition>,
        next_position: usize,
        prepared: PreparedPayloads<EncodedPayload>,
        retained: BTreeMap<EmitterRecordPosition, RetainedModel>,
        resolved: Vec<EmitterRecordPosition>,
        awaiting_errors: Vec<EmitterRecordPosition>,
        /// The completions of every row's acknowledgement root, held until the sequence ends.
        _completions: Vec<Vec<AckCompletion>>,
    }

    impl RetentionCheck {
        /// The batches of [`RETAINED_BATCH_ROWS`] buffered, with nothing prepared.
        fn new() -> Self {
            let mut batches = Vec::with_capacity(RETAINED_BATCH_ROWS.len());
            let mut completions = Vec::with_capacity(RETAINED_BATCH_ROWS.len());
            let mut positions = Vec::new();
            for (batch_index, rows) in RETAINED_BATCH_ROWS.into_iter().enumerate() {
                let values = (0..rows)
                    .map(|row| i64::try_from(row).assured("a few rows fit i64"))
                    .collect::<Vec<_>>();
                let now = i64::try_from(batch_index * 10 + 10).assured("a small time fits i64");
                let (batch, batch_completions) = batch(&values, now);
                batches.push(batch);
                completions.push(batch_completions);
                for row in 0..rows {
                    positions.push(position(batch_index, row));
                }
            }
            Self {
                batches,
                positions,
                next_position: 0,
                prepared: PreparedPayloads::default(),
                retained: BTreeMap::new(),
                resolved: Vec::new(),
                awaiting_errors: Vec::new(),
                _completions: completions,
            }
        }

        fn apply(&mut self, step_index: usize, step: &RetentionStep) {
            match step {
                RetentionStep::Pack { members, envelope } => {
                    self.pack(step_index, *members, *envelope);
                }
                RetentionStep::Write { answers, failed } => self.write(answers, *failed),
            }
        }

        /// Prepares the next one to three rows in packing order as one payload, which the model
        /// retains by its first member.
        fn pack(&mut self, step_index: usize, members: u8, envelope: u8) {
            let count = usize::from(members % 3) + 1;
            let end = (self.next_position + count).min(self.positions.len());
            if self.next_position == end {
                return;
            }
            let members = self.positions[self.next_position..end].to_vec();
            self.next_position = end;
            let model = RetainedModel {
                members: members.clone(),
                payload: format!("payload {step_index} {members:?}").into_bytes(),
                envelope: envelope_variant(envelope),
            };
            self.prepared
                .retain(
                    PreparedPayload {
                        members: members.clone(),
                        occurred_at: Timestamp::from_unix_nanos(1),
                        content: EncodedPayload {
                            envelope: model.envelope.clone(),
                            payload: model.payload.clone(),
                        },
                    },
                    &mut self.batches,
                )
                .assured("every member is a pending row of a buffered batch");
            self.retained.insert(members[0], model);
        }

        /// Writes every retained payload and answers each record as `answers` says: delivered,
        /// rejected, or unanswered once the answers run out, with the whole write failed when
        /// `failed` is set.
        fn write(&mut self, answers: &[u8], failed: bool) {
            let write = self.prepared.next_write();
            self.assert_written_unchanged(&write);
            let first_members = self.retained.keys().copied().collect::<Vec<_>>();
            let mut outcome = PerRecordOutcome::with_capacity(first_members.len());
            let mut delivered = Vec::new();
            let mut rejected = Vec::new();
            for (index, first_member) in first_members.iter().enumerate() {
                let answer = match answers.get(index) {
                    Some(answer) => answer % 3,
                    None => 2,
                };
                match answer {
                    0 => {
                        outcome.deliver(EmitterRecordId::new(index));
                        delivered.push(*first_member);
                    }
                    1 => {
                        outcome.reject(RejectedEmitterMember::external(
                            EmitterRecordId::new(index),
                            Timestamp::from_unix_nanos(1),
                            format!("refused {index}"),
                            None,
                        ));
                        rejected.push(*first_member);
                    }
                    _ => {}
                }
            }
            if failed {
                outcome.fail(Report::new(EmitterWriteError::Publish {
                    connector: "test",
                }));
            }
            let unanswered = first_members.len() - delivered.len() - rejected.len();
            let answered = self
                .prepared
                .answers(&mut self.batches, write.payloads, outcome, None)
                .assured("the answers name records of this write once each");
            assert_eq!(answered.unresolved.is_some(), failed || unanswered > 0);

            let mut expected_rejections = Vec::new();
            let mut payload_of = BTreeMap::new();
            for first_member in &rejected {
                let model = self
                    .retained
                    .remove(first_member)
                    .assured("the model retains every written payload");
                for member in model.members {
                    expected_rejections.push(member);
                    self.awaiting_errors.push(member);
                    payload_of.insert(member, *first_member);
                }
            }
            let rejections = answered
                .rejected
                .iter()
                .map(|rejection| rejection.position)
                .collect::<Vec<_>>();
            assert_eq!(rejections, expected_rejections);
            let mut references = BTreeMap::new();
            for rejection in &answered.rejected {
                let error = rejection
                    .structured_error()
                    .assured("an emitter rejection carries its structured error");
                let batch = &self.batches[rejection.position.batch_index];
                assert_eq!(error.occurred_at, batch.execution_now());
                let payload = payload_of
                    .get(&rejection.position)
                    .assured("every rejected member belongs to a rejected payload");
                let reference = references.entry(*payload).or_insert(error.reference);
                assert_eq!(*reference, error.reference, "one error per payload");
            }
            for first_member in &delivered {
                let model = self
                    .retained
                    .remove(first_member)
                    .assured("the model retains every written payload");
                self.resolved.extend(model.members);
            }
        }

        /// The records one write hands the emitter, compared with the retained payloads in packing
        /// order: each carries exactly the bytes, key, headers and ordering group it was prepared
        /// with.
        fn assert_written_unchanged(&self, write: &PreparedWrite<EmitterRecord, EmitterWork>) {
            assert_eq!(write.records.len(), self.retained.len());
            for (index, (record, model)) in
                write.records.iter().zip(self.retained.values()).enumerate()
            {
                assert_eq!(record.id, EmitterRecordId::new(index));
                assert_eq!(record.payload, model.payload);
                assert_eq!(record.destination, model.envelope.destination);
                match &model.envelope.headers {
                    EmitterHeaders::Text(headers) => {
                        assert_eq!(&record.headers, headers);
                        assert!(record.typed_headers.is_empty());
                    }
                    EmitterHeaders::Typed(headers) => {
                        assert!(record.headers.is_empty());
                        assert_eq!(&record.typed_headers, headers);
                    }
                }
                assert_eq!(record.message_group, model.envelope.message_group);
                match &model.envelope.clauses {
                    Some(clauses) => assert_eq!(&record.envelope, clauses.as_ref()),
                    None => {
                        assert_eq!(record.envelope, nervix_connector::RecordEnvelope::default())
                    }
                }
            }
        }

        /// Compares the next write and every buffered row with the model: resolved members stay
        /// resolved, members of rejected payloads stay pending for their message error, and
        /// members still retained are neither.
        fn check_state(&self) {
            self.assert_written_unchanged(&self.prepared.next_write());
            let mut resolved_rows = Vec::with_capacity(self.batches.len());
            let mut pending_rows = Vec::with_capacity(self.batches.len());
            for batch in &self.batches {
                resolved_rows.push(batch.resolved_rows());
                pending_rows.push(
                    batch
                        .pending_record_rows()
                        .into_iter()
                        .collect::<BTreeSet<_>>(),
                );
            }
            for member in &self.resolved {
                assert!(resolved_rows[member.batch_index][member.row_index]);
            }
            for member in &self.awaiting_errors {
                assert!(
                    pending_rows[member.batch_index].contains(&member.row_index),
                    "{member:?} awaits its error"
                );
            }
            for model in self.retained.values() {
                for member in &model.members {
                    assert!(!resolved_rows[member.batch_index][member.row_index]);
                    assert!(!pending_rows[member.batch_index].contains(&member.row_index));
                }
            }
        }
    }

    /// Retained payloads are written in packing order, each with exactly the members and bytes it
    /// was prepared with, write after write, until the emitter answers for it. A confirmed payload
    /// resolves every member; a rejected one rejects every member with its one error and leaves
    /// them waiting for that message error; one left unanswered stays retained unchanged and the
    /// write reports itself unresolved.
    #[test]
    fn bolero_retained_payloads_are_written_unchanged_until_answered() {
        bolero::check!()
            .with_iterations(256)
            .with_max_len(512)
            .with_type::<Vec<RetentionStep>>()
            .for_each(|steps| {
                let mut check = RetentionCheck::new();
                for (step_index, step) in steps.iter().enumerate() {
                    check.apply(step_index, step);
                    check.check_state();
                }
            });
    }
}
