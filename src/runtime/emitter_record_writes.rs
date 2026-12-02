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

use std::collections::BTreeMap;

use nervix_connector::{
    EmitterHttpRequest, EmitterRecord, EmitterRecordId, EmitterRecordPosition, EmitterRowRequest,
    PerRecordOutcome, PreparedRowRequest, RecordEnvelope, RejectedEmitterMember,
    RowRequestPreparation,
};
use nervix_models::LostInFlightAction;

use super::{emitter_batch_packing::BatchEnvelope, *};
use crate::metrics::{EmitterInteractionMetrics, EmitterWork, EmitterWorkKind};

/// The guarantee every lookup of an answered record relies on.
const CHECKED_RECORD: &str =
    "CheckedAnswers::check admits only records this write handed over, each answered once";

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
        let mut answered = vec![false; records];
        for record in &parts.delivered {
            Self::record_answer(&mut answered, *record)?;
        }
        for rejected in &parts.rejected {
            Self::record_answer(&mut answered, rejected.id)?;
        }
        for record in &parts.lost_in_flight {
            Self::record_answer(&mut answered, *record)?;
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

    fn record_answer(answered: &mut [bool], record: EmitterRecordId) -> EmitterRuntimeResult<()> {
        let records = answered.len();
        let Some(slot) = answered.get_mut(record.index()) else {
            return Err(Report::new(EmitterRuntimeError::UnknownEmitterRecord {
                record: record.index(),
                records,
            }));
        };
        if *slot {
            return Err(Report::new(
                EmitterRuntimeError::EmitterRecordAnsweredTwice {
                    record: record.index(),
                },
            ));
        }
        *slot = true;
        Ok(())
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

/// What a prepared payload hands its emitter on every attempt, prepared once and written unchanged.
pub(super) trait PreparedContent {
    /// The value one write hands the emitter for the payload.
    type Written;

    /// Content bytes retained for another write, before driver framing or compression.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "payload ownership transitions read the retained content length without \
                      allocation or synchronization"
        )
    )]
    fn prepared_bytes(&self) -> usize;

    /// The value the write hands the emitter for this payload under `record`. The emitter takes its own
    /// copy, so the payload stays retained until an answer resolves it.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the external write outcome converts into the connector-owned prepared \
                      payload representation"
        )
    )]
    fn written(&self, record: EmitterRecordId, occurred_at: Timestamp) -> Self::Written;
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

impl PreparedContent for EncodedPayload {
    type Written = EmitterRecord;

    fn prepared_bytes(&self) -> usize {
        self.payload.len()
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the external write outcome converts into the connector-owned prepared \
                      payload representation"
        )
    )]
    fn written(&self, record: EmitterRecordId, occurred_at: Timestamp) -> EmitterRecord {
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

/// An HTTP request for an HTTP emitter: the request fields its one record was admitted with, and its
/// body.
#[derive(Debug)]
pub(super) struct PreparedHttpRequest {
    pub(super) fields: HttpRequestFields,
    /// Exactly the bytes the codec produced, or nothing for an emitter declared `WITHOUT BODY`.
    /// Every attempt sends these bytes, so the codec never runs again for a retry.
    pub(super) body: Option<Vec<u8>>,
}

impl PreparedContent for PreparedHttpRequest {
    type Written = EmitterHttpRequest;

    fn prepared_bytes(&self) -> usize {
        match &self.body {
            Some(body) => body.len(),
            None => 0,
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the external write outcome converts into the connector-owned prepared \
                      payload representation"
        )
    )]
    fn written(&self, record: EmitterRecordId, occurred_at: Timestamp) -> EmitterHttpRequest {
        EmitterHttpRequest {
            id: record,
            method: self.fields.method.clone(),
            target: self.fields.target.clone(),
            headers: self.fields.headers.clone(),
            body: self.body.clone(),
            occurred_at,
        }
    }
}

/// A request a row request emitter prepared from mapped rows: exactly the bytes it prepared.
#[derive(Debug)]
pub(super) struct RowRequestBody {
    /// Exactly the bytes the emitter prepared. Every attempt sends these bytes, so the rows the request
    /// carries are never mapped or prepared again for a retry.
    pub(super) body: Vec<u8>,
}

impl PreparedContent for RowRequestBody {
    type Written = EmitterRowRequest;

    fn prepared_bytes(&self) -> usize {
        self.body.len()
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the external write outcome converts into the connector-owned prepared \
                      payload representation"
        )
    )]
    fn written(&self, record: EmitterRecordId, occurred_at: Timestamp) -> EmitterRowRequest {
        EmitterRowRequest {
            id: record,
            body: self.body.clone(),
            occurred_at,
        }
    }
}

/// How a row request emitter's preparation of one projected batch broke the contract it is checked
/// against.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub(in crate::runtime) enum RowPreparationViolation {
    #[error("it answered for row {row} of batch {batch}, which the write did not hand over")]
    Unselected { batch: usize, row: usize },
    #[error("it answered twice for row {row}")]
    AnsweredTwice { row: usize },
    #[error("it prepared row {row} after a row that follows it")]
    OutOfOrder { row: usize },
    #[error("it prepared a request that carries no row")]
    EmptyRequest,
    #[error("it left {unanswered} of the {rows} rows it was handed unanswered")]
    Unanswered { unanswered: usize, rows: usize },
}

/// The rows of one write a row request emitter's preparation has answered for so far.
struct PreparedRowAnswers<'a> {
    batch_index: usize,
    /// The rows the write handed over. A projection selects them in ascending row order, so each is
    /// found by a binary search.
    selected_rows: &'a [usize],
    answered: Vec<bool>,
}

impl PreparedRowAnswers<'_> {
    /// Records the one answer the preparation may give for the row at `position`.
    fn answer(&mut self, position: EmitterRecordPosition) -> EmitterRuntimeResult<()> {
        let unselected = RowPreparationViolation::Unselected {
            batch: position.batch_index,
            row: position.row_index,
        };
        if position.batch_index != self.batch_index {
            return Err(self.violation(unselected));
        }
        let Ok(slot) = self.selected_rows.binary_search(&position.row_index) else {
            return Err(self.violation(unselected));
        };
        let answered = self
            .answered
            .get_mut(slot)
            .verified("a binary search returns an index into the rows it searched");
        if *answered {
            return Err(self.violation(RowPreparationViolation::AnsweredTwice {
                row: position.row_index,
            }));
        }
        *answered = true;
        Ok(())
    }

    /// Fails unless the preparation answered for every row the write handed over.
    fn finish(&self) -> EmitterRuntimeResult<()> {
        let unanswered = self.answered.iter().filter(|answered| !**answered).count();
        if unanswered > 0 {
            return Err(self.violation(RowPreparationViolation::Unanswered {
                unanswered,
                rows: self.answered.len(),
            }));
        }
        Ok(())
    }

    fn violation(&self, violation: RowPreparationViolation) -> Report<EmitterRuntimeError> {
        Report::new(EmitterRuntimeError::RowPreparation {
            batch_index: self.batch_index,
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
        let mut answers = PreparedRowAnswers {
            batch_index,
            selected_rows,
            answered: vec![false; selected_rows.len()],
        };
        let mut previous_member = None;
        let mut checked_requests = Vec::with_capacity(requests.len());
        for PreparedRowRequest { members, body } in requests {
            if members.is_empty() {
                return Err(answers.violation(RowPreparationViolation::EmptyRequest));
            }
            for member in &members {
                answers.answer(*member)?;
                if let Some(previous) = previous_member
                    && *member < previous
                {
                    return Err(answers.violation(RowPreparationViolation::OutOfOrder {
                        row: member.row_index,
                    }));
                }
                previous_member = Some(*member);
            }
            checked_requests.push(PreparedPayload {
                members,
                occurred_at,
                content: RowRequestBody { body },
            });
        }
        let mut checked_rejections = Vec::with_capacity(rejected.len());
        for RejectedEmitterMember { id, error } in rejected {
            answers.answer(id)?;
            checked_rejections.push(RejectedEmitterRecord::member(id, error));
        }
        answers.finish()?;
        Ok(Self {
            requests: checked_requests,
            rejected: checked_rejections,
        })
    }
}

/// A payload prepared for an emitter, retained with everything it is written with until the emitter
/// answers for it.
#[derive(Debug)]
pub(super) struct PreparedPayload<Content> {
    /// The source rows the payload carries, in packing order. A payload always carries one.
    pub(super) members: Vec<EmitterRecordPosition>,
    /// The execution time of the batch the first member came from, which the emitter reports the
    /// payload's rejection with. Each member's own replaces it when the rejection is routed.
    pub(super) occurred_at: Timestamp,
    /// What every attempt hands the emitter for the payload.
    pub(super) content: Content,
}

impl<Content: PreparedContent> PreparedPayload<Content> {
    fn observe_retained(&self, work: &mut EmitterWork) {
        work.add(EmitterWorkKind::Prepared, self.members.len().arch_into());
        work.add(EmitterWorkKind::Payloads, 1);
        work.add(
            EmitterWorkKind::Bytes,
            self.content.prepared_bytes().arch_into(),
        );
    }

    fn observe_released(&self, work: &mut EmitterWork) {
        work.remove(EmitterWorkKind::Prepared, self.members.len().arch_into());
        work.remove(EmitterWorkKind::Payloads, 1);
        work.remove(
            EmitterWorkKind::Bytes,
            self.content.prepared_bytes().arch_into(),
        );
    }

    fn first_member(&self) -> EmitterRecordPosition {
        *self
            .members
            .first()
            .assured("a payload is prepared only from a candidate with at least one member")
    }

    /// The value one write hands the emitter for this payload.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the external write outcome converts into the connector-owned prepared \
                      payload representation"
        )
    )]
    fn written(&self, record: EmitterRecordId) -> Content::Written {
        self.content.written(record, self.occurred_at)
    }
}

/// The payloads prepared for an emitter and not yet answered for, in packing order.
///
/// Payloads are keyed by their first member. No two payloads share a member, and every member of a
/// payload follows the members of the payloads packed before it, so their first members order them
/// the way they were packed. A retry therefore writes the retained payloads in their own order and
/// before any payload packed after them.
#[derive(Debug)]
pub(super) struct PreparedPayloads<Content> {
    retained: BTreeMap<EmitterRecordPosition, PreparedPayload<Content>>,
    /// Production stores retain their task's metric handle; pure harness stores need no observer.
    observations: Option<EmitterWork>,
}

impl<Content> Default for PreparedPayloads<Content> {
    fn default() -> Self {
        Self {
            retained: BTreeMap::new(),
            observations: None,
        }
    }
}

/// The values one write hands an emitter for the retained payloads, and which payload each carries.
pub(super) struct PreparedWrite<Written> {
    pub(super) records: Vec<Written>,
    pub(super) payloads: WrittenPayloads,
}

/// The payload each record of one write carries, by the record's identity.
pub(super) struct WrittenPayloads {
    first_members: Vec<EmitterRecordPosition>,
    /// This write owns its in-flight contribution through answers, errors and cancellation.
    _in_flight: Option<EmitterWork>,
}

impl<Content: PreparedContent> PreparedPayloads<Content> {
    pub(super) fn observed(metrics: &EmitterInteractionMetrics) -> Self {
        Self {
            retained: BTreeMap::new(),
            observations: Some(metrics.work()),
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.retained.is_empty()
    }

    pub(super) fn clear(&mut self) {
        self.retained.clear();
        if let Some(work) = &mut self.observations {
            work.clear();
        }
    }

    /// Extends `taken`, one flag for each buffered batch, to every batch a retained payload carries
    /// rows of, whenever the payload carries rows of a batch already taken: a payload is written
    /// again with exactly the members it was first written with, so it leaves the buffer whole.
    /// Answers whether it took any further batch.
    pub(super) fn spread_over_members(&self, taken: &mut [bool]) -> bool {
        let mut spread = false;
        for payload in self.retained.values() {
            let mut carries_taken = false;
            for member in &payload.members {
                let member_taken = taken
                    .get(member.batch_index)
                    .verified("retained members name batches in the buffer they were packed from");
                carries_taken |= *member_taken;
            }
            if !carries_taken {
                continue;
            }
            for member in &payload.members {
                let member_taken = taken
                    .get_mut(member.batch_index)
                    .verified("retained members name batches in the buffer they were packed from");
                if !*member_taken {
                    *member_taken = true;
                    spread = true;
                }
            }
        }
        spread
    }

    /// Rebinds private storage positions after carriers leave the buffer. Every carrier of a
    /// payload leaves with it: branch retirement removes a whole source branch, which every
    /// production payload stays inside, and a give-up removes every carrier of a payload it gives
    /// up. Contents and execution time move unchanged; no request is prepared or encoded here.
    pub(super) async fn remap_batches(&mut self, positions: &[Option<usize>]) {
        // The iterator owns the payloads still being moved. Its observation leaves with it if
        // this future is cancelled; the store separately owns the survivors already inserted.
        let mut moving_work = self.observations.take();
        if let Some(work) = &moving_work {
            self.observations = Some(work.scope());
        }
        for mut payload in std::mem::take(&mut self.retained).into_values() {
            nervix_primitives::task::consume_budget().await;
            let keep = positions
                .get(payload.first_member().batch_index)
                .verified("retained members name batches in the buffer being compacted")
                .is_some();
            for member in &mut payload.members {
                let position = positions
                    .get(member.batch_index)
                    .verified("retained members name batches in the buffer being compacted");
                if keep {
                    member.batch_index = position
                        .verified("every carrier of a payload leaves the buffer together with it");
                } else {
                    position
                        .is_none()
                        .then_some(())
                        .verified("every carrier of a payload leaves the buffer together with it");
                }
            }
            if let Some(work) = &mut moving_work {
                payload.observe_released(work);
            }
            if keep {
                if let Some(work) = &mut self.observations {
                    payload.observe_retained(work);
                }
                self.retained.insert(payload.first_member(), payload);
            }
        }
    }

    /// Retains `payload` and marks every row it carries as prepared, so no later attempt packs a
    /// member again while the payload waits for its answer.
    pub(super) fn retain(
        &mut self,
        payload: PreparedPayload<Content>,
        batches: &mut [EmitterPublishBatch],
    ) -> EmitterRuntimeResult<()> {
        for member in &payload.members {
            let batch = batches.get_mut(member.batch_index).ok_or_else(|| {
                Report::new(EmitterRuntimeError::EncodeBatch).attach_printable(format!(
                    "a prepared payload references missing emitter batch {}",
                    member.batch_index
                ))
            })?;
            batch.mark_prepared(member.row_index)?;
        }
        if let Some(work) = &mut self.observations {
            payload.observe_retained(work);
        }
        self.retained.insert(payload.first_member(), payload);
        Ok(())
    }

    /// One record for every retained payload, in packing order, each carrying what its payload
    /// was prepared with.
    pub(super) fn next_write(&self) -> PreparedWrite<Content::Written> {
        let mut records = Vec::with_capacity(self.retained.len());
        let mut first_members = Vec::with_capacity(self.retained.len());
        let mut messages = 0_u64;
        for (first_member, payload) in &self.retained {
            records.push(payload.written(EmitterRecordId::new(records.len())));
            first_members.push(*first_member);
            messages = messages
                .checked_add(payload.members.len().arch_into())
                .assured("one write counts source memberships already retained in memory");
        }
        PreparedWrite {
            records,
            payloads: WrittenPayloads {
                first_members,
                _in_flight: self.in_flight(messages),
            },
        }
    }

    /// A write of the first retained payload alone, in packing order, for an emitter that is handed
    /// its payloads one at a time so that each answer is applied before the next payload is sent.
    /// Absent when no payload is retained.
    pub(super) fn next_payload_write(&self) -> Option<PreparedWrite<Content::Written>> {
        let (first_member, payload) = self.retained.first_key_value()?;
        Some(PreparedWrite {
            records: vec![payload.written(EmitterRecordId::new(0))],
            payloads: WrittenPayloads {
                first_members: vec![*first_member],
                _in_flight: self.in_flight(payload.members.len().arch_into()),
            },
        })
    }

    /// The contribution of one write that hands its emitter `messages` source rows.
    fn in_flight(&self, messages: u64) -> Option<EmitterWork> {
        let work = self.observations.as_ref()?;
        let mut write = work.scope();
        write.set(EmitterWorkKind::InFlight, messages);
        Some(write)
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
        payloads: WrittenPayloads,
        outcome: PerRecordOutcome<EmitterRecordId>,
        lost_in_flight: Option<LostInFlightAction>,
    ) -> EmitterRuntimeResult<RowAnswers> {
        let checked = CheckedAnswers::check(outcome, payloads.first_members.len(), lost_in_flight)?;
        for record in checked.delivered {
            let payload = self.take(&payloads, record);
            for member in payload.members {
                let batch = batches.get_mut(member.batch_index).ok_or_else(|| {
                    Report::new(EmitterRuntimeError::EncodeBatch).attach_printable(format!(
                        "emitter confirmation references missing emitter batch {}",
                        member.batch_index
                    ))
                })?;
                batch.mark_delivered(member.row_index, DeliveredAcknowledgements::Host)?;
            }
        }
        let mut rejected = Vec::new();
        for RejectedEmitterMember { id, error } in checked.rejected {
            let payload = self.take(&payloads, id);
            for member in payload.members {
                let batch = batches.get_mut(member.batch_index).ok_or_else(|| {
                    Report::new(EmitterRuntimeError::EncodeBatch).attach_printable(format!(
                        "emitter rejection references missing emitter batch {}",
                        member.batch_index
                    ))
                })?;
                batch.release_prepared(member.row_index)?;
                let mut member_error = error.clone();
                member_error.occurred_at = batch.execution_now();
                rejected.push(RejectedEmitterRecord::member(member, member_error));
            }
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

    /// Keeps or stops retaining the payloads of the records a broken transfer had written, by the
    /// action the emitter declares for them, and answers the source rows they carry.
    fn settle_lost_in_flight(
        &mut self,
        batches: &mut [EmitterPublishBatch],
        payloads: &WrittenPayloads,
        lost: LostInFlightRecords,
    ) -> EmitterRuntimeResult<LostInFlightRows> {
        let LostInFlightRecords { action, records } = lost;
        let mut rows = Vec::with_capacity(records.len());
        for record in records {
            match action {
                LostInFlightAction::Resend => {
                    // The payload stays retained with its bytes and members, so the next attempt
                    // writes it again.
                    let payload = self.retained_payload(payloads, record);
                    rows.extend(payload.members.iter().copied());
                }
                LostInFlightAction::AssumeDelivered => {
                    let payload = self.take(payloads, record);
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
                    let payload = self.take(payloads, record);
                    for member in payload.members {
                        let batch = batches.get_mut(member.batch_index).ok_or_else(|| {
                            Report::new(EmitterRuntimeError::EncodeBatch).attach_printable(format!(
                                "a record lost in flight references missing emitter batch {}",
                                member.batch_index
                            ))
                        })?;
                        batch.release_prepared(member.row_index)?;
                        rows.push(member);
                    }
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
        payloads: &WrittenPayloads,
        record: EmitterRecordId,
    ) -> EmitterRuntimeResult<()> {
        let first_member = payloads.first_members.get(record.index()).ok_or_else(|| {
            Report::new(EmitterRuntimeError::UnknownEmitterRecord {
                record: record.index(),
                records: payloads.first_members.len(),
            })
        })?;
        let payload = self.retained.get(first_member).verified(
            "the write was built from the retained payloads, and a payload its destination gave \
             up stays retained until the emitter gives its batches up",
        );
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

    /// The payload `record` carried, which stays retained.
    fn retained_payload(
        &self,
        payloads: &WrittenPayloads,
        record: EmitterRecordId,
    ) -> &PreparedPayload<Content> {
        let first_member = payloads
            .first_members
            .get(record.index())
            .verified(CHECKED_RECORD);
        self.retained.get(first_member).verified(
            "the write was built from the retained payloads, and a payload leaves them only once \
             an answer resolves it",
        )
    }

    /// Takes the payload `record` carried out of the retained ones, now that the emitter answered for
    /// it.
    fn take(
        &mut self,
        payloads: &WrittenPayloads,
        record: EmitterRecordId,
    ) -> PreparedPayload<Content> {
        let first_member = payloads
            .first_members
            .get(record.index())
            .verified(CHECKED_RECORD);
        let payload = self.retained.remove(first_member).verified(
            "the write was built from the retained payloads, and an answered payload leaves them \
             only here, once",
        );
        if let Some(work) = &mut self.observations {
            payload.observe_released(work);
        }
        payload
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
    use std::collections::BTreeSet;

    use nervix_connector::EmitterWriteError;

    use super::*;
    use crate::runtime::test_fixtures::{emitter_context, input_schema};

    /// One buffered batch whose rows each carry an acknowledgement root of their own, and the
    /// completions of those roots in row order.
    fn batch(values: &[i64], execution_now: i64) -> (EmitterPublishBatch, Vec<AckCompletion>) {
        let mut messages = Vec::with_capacity(values.len());
        let mut completions = Vec::with_capacity(values.len());
        for value in values {
            let (acks, completion) = AckSet::root();
            messages.push(RelayMessage {
                key: None,
                record: test_runtime_row([("value".to_string(), RuntimeValue::I64(*value))]),
                acks,
            });
            completions.push(completion);
        }
        let batch = RelayRecordBatch::from_messages(input_schema(), messages)
            .expect("the test rows match the emitter input schema");
        (
            EmitterPublishBatch::from_batch(batch, Timestamp::from_unix_nanos(execution_now)),
            completions,
        )
    }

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
    fn written(write: &PreparedWrite<EmitterRecord>) -> Vec<(usize, Vec<u8>)> {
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
                RowPreparationViolation::AnsweredTwice { row: 1 },
            ),
            (
                RowRequestPreparation {
                    requests: vec![row_request(&[0, 1, 3, 4], "first")],
                    rejected: vec![refused(3)],
                },
                RowPreparationViolation::AnsweredTwice { row: 3 },
            ),
            (
                RowRequestPreparation {
                    requests: vec![
                        row_request(&[3, 4], "first"),
                        row_request(&[0, 1], "second"),
                    ],
                    rejected: Vec::new(),
                },
                RowPreparationViolation::OutOfOrder { row: 0 },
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
        /// Spoils a preparation of the rows `selected` selects from batch `batch_index`. A defect
        /// that names a member or a request leaves a preparation without one as it is.
        fn apply(
            &self,
            requests: &mut Vec<PreparedRowRequest>,
            rejected: &mut Vec<RejectedEmitterMember<EmitterRecordPosition>>,
            batch_index: usize,
            selected: &[usize],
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
                    let position = if *other_batch {
                        EmitterRecordPosition {
                            batch_index: batch_index + 1,
                            row_index: usize::from(*row % 24),
                        }
                    } else {
                        let mut row = usize::from(*row % 24);
                        while selected.binary_search(&row).is_ok() {
                            row += 1;
                        }
                        EmitterRecordPosition {
                            batch_index,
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

    /// A generated preparation of the rows `rows` select from batch `batch_index`: a plan that
    /// sends each selected row in the open request, in a new request, or refuses it, then defects.
    #[derive(Debug, bolero::TypeGenerator)]
    struct PreparationCase {
        batch_index: u8,
        #[generator(bolero::generator::produce_with::<Vec<u8>>().len(0_usize..=12))]
        rows: Vec<u8>,
        #[generator(bolero::generator::produce_with::<Vec<u8>>().len(0_usize..=12))]
        plan: Vec<u8>,
        #[generator(bolero::generator::produce_with::<Vec<PreparationDefect>>().len(0_usize..=2))]
        defects: Vec<PreparationDefect>,
    }

    impl PreparationCase {
        fn batch_index(&self) -> usize {
            usize::from(self.batch_index % 4)
        }

        /// The selected rows, ascending and distinct as a projection selects them.
        fn selected(&self) -> Vec<usize> {
            let mut rows = self
                .rows
                .iter()
                .map(|row| usize::from(row % 24))
                .collect::<Vec<_>>();
            rows.sort_unstable();
            rows.dedup();
            rows
        }

        fn preparation(&self, selected: &[usize]) -> RowRequestPreparation {
            let batch_index = self.batch_index();
            let mut requests: Vec<PreparedRowRequest> = Vec::new();
            let mut rejected = Vec::new();
            for (index, row) in selected.iter().enumerate() {
                let position = EmitterRecordPosition {
                    batch_index,
                    row_index: *row,
                };
                let choice = match self.plan.get(index) {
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
            for defect in &self.defects {
                defect.apply(&mut requests, &mut rejected, batch_index, selected);
            }
            RowRequestPreparation { requests, rejected }
        }
    }

    /// The selected rows a preparation has answered for, in the order the reference reads them.
    struct AnsweredRows<'a> {
        batch_index: usize,
        selected: &'a [usize],
        answered: Vec<bool>,
    }

    impl<'a> AnsweredRows<'a> {
        fn new(batch_index: usize, selected: &'a [usize]) -> Self {
            Self {
                batch_index,
                selected,
                answered: vec![false; selected.len()],
            }
        }

        /// Answers for the row at `position`, or names how answering for it breaks the contract.
        fn answer(&mut self, position: EmitterRecordPosition) -> Option<RowPreparationViolation> {
            let unselected = RowPreparationViolation::Unselected {
                batch: position.batch_index,
                row: position.row_index,
            };
            if position.batch_index != self.batch_index {
                return Some(unselected);
            }
            let Ok(slot) = self.selected.binary_search(&position.row_index) else {
                return Some(unselected);
            };
            if self.answered[slot] {
                return Some(RowPreparationViolation::AnsweredTwice {
                    row: position.row_index,
                });
            }
            self.answered[slot] = true;
            None
        }

        /// The violation of leaving selected rows unanswered, when any are.
        fn unanswered(&self) -> Option<RowPreparationViolation> {
            let unanswered = self.answered.iter().filter(|answered| !**answered).count();
            if unanswered == 0 {
                return None;
            }
            Some(RowPreparationViolation::Unanswered {
                unanswered,
                rows: self.selected.len(),
            })
        }
    }

    /// The first way `preparation` breaks its contract, in the order the requests, their members
    /// and then the refusals are read, before the rows left unanswered are counted.
    fn reference_violation(
        preparation: &RowRequestPreparation,
        batch_index: usize,
        selected: &[usize],
    ) -> Option<RowPreparationViolation> {
        let mut answered = AnsweredRows::new(batch_index, selected);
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

    /// A row request emitter's preparation is kept, request by request and byte for byte, exactly
    /// when every selected row is a member of one request or refused, no request is empty and the
    /// members follow source order; otherwise it fails with the first violation and no retry.
    #[test]
    fn bolero_preparations_are_kept_exactly_when_every_row_is_answered_once_in_order() {
        bolero::check!()
            .with_iterations(256)
            .with_max_len(256)
            .with_type::<PreparationCase>()
            .for_each(|case| {
                let selected = case.selected();
                let batch_index = case.batch_index();
                let preparation = case.preparation(&selected);
                let expected = reference_violation(&preparation, batch_index, &selected);
                let requests = preparation
                    .requests
                    .iter()
                    .map(|request| (request.members.clone(), request.body.clone()))
                    .collect::<Vec<_>>();
                let refusals = preparation
                    .rejected
                    .iter()
                    .map(|refusal| (refusal.id, refusal.error.message.clone()))
                    .collect::<Vec<_>>();
                let occurred_at = Timestamp::from_unix_nanos(30);
                let checked =
                    CheckedPreparation::check(preparation, batch_index, &selected, occurred_at);
                match (checked, expected) {
                    (Ok(checked), None) => {
                        let kept = checked
                            .requests
                            .iter()
                            .map(|request| (request.members.clone(), request.content.body.clone()))
                            .collect::<Vec<_>>();
                        assert_eq!(kept, requests);
                        for request in &checked.requests {
                            assert_eq!(request.occurred_at, occurred_at);
                        }
                        let mut kept_refusals = Vec::with_capacity(checked.rejected.len());
                        for refusal in &checked.rejected {
                            let error = refusal
                                .structured_error()
                                .assured("a refused row keeps the emitter's error");
                            kept_refusals.push((refusal.position, error.message.clone()));
                        }
                        assert_eq!(kept_refusals, refusals);
                    }
                    (Err(error), Some(violation)) => {
                        assert_eq!(
                            *error.current_context(),
                            EmitterRuntimeError::RowPreparation {
                                batch_index,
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
        fn assert_written_unchanged(&self, write: &PreparedWrite<EmitterRecord>) {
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
