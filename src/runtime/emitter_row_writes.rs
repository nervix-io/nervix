//! The writes a row write emitter makes whole or not at all, and what the host keeps of each until
//! the emitter learns what became of it.
//!
//! Layer: data plane.
//! - **Owns.** Handing a row write emitter every run of projected batches to plan writes from, the
//!   key each write is handed over under, the source rows and mapped columns a write without an
//!   answer keeps, handing that write over again unchanged and before anything else, the check of
//!   the emitter's answers, and the new writes made from the rows of one its destination refused.
//! - **Depends on.** The host's values projection, the shared retained payload store and
//!   preparation check, the state of the emitter's buffered rows, the connector contract's row
//!   write emitter, the node's held memory, and Arrow batches.
//! - **Must not know.** Which destination takes a write, how an emitter encodes, measures or
//!   submits one, what else it keeps under a write's key, or when the host retries.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::{
    collections::{BTreeSet, VecDeque},
    num::NonZeroUsize,
};

use arrow_array::RecordBatch;
use async_trait::async_trait;
use nervix_connector::{
    AnsweredRowWrite, EmitterLifecycle, EmitterRecordId, EmitterRecordPosition, EmitterRowWrite,
    EmitterRowWriteKey, MappedEmitterCarrier, MappedEmitterRows, PreparedRowWrite,
    RejectedEmitterMember, RowWriteAnswer, RowWriteEmitter, RowWriteOutcome, RowWriteOutcomeParts,
    RowWritePreparation,
};
use nervix_execution::HeldBytes;

use super::{
    emitter_record_writes::{PreparedRowAnswers, invalid_answer},
    emitter_values::{CarrierRuns, CarrierSource},
    held_batches::HeldBatchLine,
    internal_batch_payloads::{AttemptAnswers, RetainedContent, WrittenPayloads},
    *,
};
use crate::metrics::EmitterWork;

/// How an answer that names the rows a destination refused a write for broke the contract it is
/// checked against.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub(in crate::runtime) enum RowRefusalViolation {
    #[error("it names no row")]
    NoRow,
    #[error("it names row {row} of batch {batch}, which the write does not carry")]
    NotCarried { batch: usize, row: usize },
    #[error("it names row {row} of batch {batch} twice")]
    NamedTwice { batch: usize, row: usize },
}

/// The columns `VALUES` evaluated to for one source batch, kept while a write that carries its rows
/// may still be made. Every write that carries some of its rows shares them.
struct MappedColumns {
    batch: RecordBatch,
    /// When the rows were mapped.
    occurred_at: Timestamp,
    /// The columns the mapping computed. A column passed through unchanged is the source batch's
    /// own memory, which the emitter's buffer counts already.
    _held: HeldBytes,
}

/// Rows of one source batch with the columns that hold their mapped values.
struct CarriedRows {
    columns: Arc<MappedColumns>,
    /// The rows, ascending.
    rows: Vec<usize>,
}

impl CarriedRows {
    /// These rows as an emitter receives them, of the source batch now at `batch_index`.
    fn emitter_carrier(&self, batch_index: usize) -> MappedEmitterCarrier<'_> {
        MappedEmitterCarrier {
            batch_index,
            batch: &self.columns.batch,
            selected_rows: &self.rows,
            occurred_at: self.columns.occurred_at,
            acknowledgements: None,
        }
    }
}

/// One source batch of the run an emitter plans writes from.
struct RunCarrier {
    batch_index: usize,
    carried: CarriedRows,
}

/// A write that was not handed over yet, or that its destination refused. The host keeps it only
/// within one attempt: its rows are still pending, so an attempt that ends plans them again.
#[derive(Default)]
struct PlannedRowWrite {
    /// The source rows the write carries, in source order.
    members: Vec<EmitterRecordPosition>,
    /// The same rows, in the same order, with their mapped values.
    carriers: Vec<CarriedRows>,
}

impl PlannedRowWrite {
    /// The write of `members`, whose values the source batches of `run` hold. The preparation check
    /// admits only rows of that run, in source order.
    fn of(members: Vec<EmitterRecordPosition>, run: &[RunCarrier]) -> Self {
        let mut carriers = Vec::new();
        for rows in members.chunk_by(|left, right| left.batch_index == right.batch_index) {
            let first = rows
                .first()
                .assured("a chunk of a sequence carries at least one of its elements");
            let carrier = run
                .binary_search_by_key(&first.batch_index, |carrier| carrier.batch_index)
                .ok()
                .and_then(|found| run.get(found))
                .verified("the preparation check admitted only rows of the run's batches");
            carriers.push(CarriedRows {
                columns: carrier.carried.columns.clone(),
                rows: rows.iter().map(|member| member.row_index).collect(),
            });
        }
        Self { members, carriers }
    }

    /// The write of the rows of this one that `kept` keeps, given the place and the source position
    /// of each. Every row keeps the values mapped for it.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "a divided or refused write chooses the rows of its \
                                   successor; local callback bodies remain checked")
    )]
    fn only(&self, kept: impl Fn(usize, EmitterRecordPosition) -> bool) -> Self {
        let mut write = Self::default();
        let mut members = self.members.iter().copied().enumerate();
        for carrier in &self.carriers {
            let mut rows = Vec::new();
            for (place, member) in members.by_ref().take(carrier.rows.len()) {
                if kept(place, member) {
                    rows.push(member.row_index);
                    write.members.push(member);
                }
            }
            if !rows.is_empty() {
                write.carriers.push(CarriedRows {
                    columns: carrier.columns.clone(),
                    rows,
                });
            }
        }
        write
    }

    /// The two halves of this write, in order, which together carry every row of it.
    fn halves(&self) -> [Self; 2] {
        let half = self
            .members
            .len()
            .checked_div(2)
            .assured("two is not zero, so the division is defined");
        [
            self.only(|place, _| place < half),
            self.only(|place, _| place >= half),
        ]
    }
}

/// What the host keeps of a write it handed over, beside the source rows it carries.
pub(super) struct RowWriteContent {
    key: EmitterRowWriteKey,
    /// The write's rows, in order, with the values every attempt to make it carries.
    carriers: Vec<CarriedRows>,
}

impl RetainedContent for RowWriteContent {
    /// A write keeps mapped columns rather than encoded bytes, and [`MappedColumns`] counts those
    /// once for all the writes that share them.
    fn prepared_bytes(&self) -> usize {
        0
    }
}

impl PreparedPayload<RowWriteContent> {
    /// This write as an emitter receives it, at place `index` of the attempt.
    fn emitter_write<'a>(
        &'a self,
        index: usize,
        target_columns: &'a [String],
    ) -> EmitterRowWrite<'a> {
        let mut carriers = Vec::with_capacity(self.content.carriers.len());
        let mut first_row = 0_usize;
        for carried in &self.content.carriers {
            // The buffer moves a source batch when it gives up one before it, and renames the
            // batch in the write's members alone.
            let member = self
                .members
                .get(first_row)
                .assured("a write's members and carriers hold the same rows in the same order");
            carriers.push(carried.emitter_carrier(member.batch_index));
            first_row = first_row
                .checked_add(carried.rows.len())
                .assured("the rows of one write are held in memory");
        }
        EmitterRowWrite {
            id: EmitterRecordId::new(index),
            key: self.content.key,
            rows: MappedEmitterRows {
                target_columns,
                carriers,
            },
        }
    }
}

/// The writes that were handed over and have no answer, each kept until the emitter answers for it
/// or the host gives it up.
pub(super) struct RowWriteStore {
    writes: PreparedPayloads<RowWriteContent>,
    /// Where the columns a mapping computed are counted for as long as a write keeps them.
    held: HeldBatchLine,
}

/// A store that reports to no node's held memory, for a test that builds a buffer on its own.
#[cfg(test)]
impl Default for RowWriteStore {
    fn default() -> Self {
        Self {
            writes: PreparedPayloads::default(),
            held: HeldBatchLine::detached(nervix_models::HeldMemoryHolder::Emitters),
        }
    }
}

/// What the answers for the writes of one attempt resolved.
struct SettledRowWrites {
    /// The rows their destination refused, each with the message error the emitter gave it.
    rejected: Vec<RejectedEmitterRecord>,
    /// The writes to make next, from the other rows of refused writes, in source order.
    again: Vec<PlannedRowWrite>,
    /// How many source rows the answered writes carry.
    answered_rows: u64,
    /// Why some write has no answer or was not written, which the host retries.
    unresolved: Option<Report<EmitterRuntimeError>>,
}

/// The emitter's answers for one attempt, checked against the writes it was handed.
struct CheckedRowWriteAnswers {
    /// The answers, in the order the writes were handed over.
    answers: Vec<AnsweredRowWrite>,
    unresolved: Option<Report<EmitterRuntimeError>>,
}

impl RowWriteStore {
    pub(super) fn observed(context: &EmitterConnectorContext) -> Self {
        Self {
            writes: PreparedPayloads::observed(&context.interactions),
            held: HeldBatchLine::of(&context.executor, nervix_models::HeldMemoryHolder::Emitters),
        }
    }

    pub(super) fn clear(&mut self) {
        self.writes.clear();
    }

    pub(super) fn is_empty(&self) -> bool {
        self.writes.is_empty()
    }

    pub(super) fn spread_over_members(&self, taken: &mut [bool]) -> bool {
        self.writes.spread_over_members(taken)
    }

    pub(super) async fn remap_batches(&mut self, positions: &[Option<usize>]) {
        self.writes.remap_batches(positions).await;
    }

    /// The rows `projected` selects, counting the columns their mapping computed from `source` for
    /// as long as something keeps them.
    fn run_carrier(&self, projected: ProjectedValueRows, source: &RecordBatch) -> RunCarrier {
        let ProjectedValueRows {
            batch_index,
            batch,
            selected_rows,
            execution_now,
            ..
        } = projected;
        let held = self.held.hold_computed(&batch, source);
        RunCarrier {
            batch_index,
            carried: CarriedRows {
                columns: Arc::new(MappedColumns {
                    batch,
                    occurred_at: execution_now,
                    _held: held,
                }),
                rows: selected_rows,
            },
        }
    }

    /// Keeps `write` until it is answered for, under a key no write has had. This precedes the
    /// attempt that hands it over, because an attempt the host ends early may have sent it.
    fn hand_over(
        &mut self,
        write: PlannedRowWrite,
        batches: &mut [EmitterPublishBatch],
    ) -> EmitterRuntimeResult<()> {
        let PlannedRowWrite { members, carriers } = write;
        let occurred_at = carriers
            .first()
            .verified("the preparation check admits only writes that carry a row")
            .columns
            .occurred_at;
        self.writes.retain(
            PreparedPayload {
                members,
                occurred_at,
                content: RowWriteContent {
                    key: EmitterRowWriteKey::issue(),
                    carriers,
                },
            },
            batches,
        )
    }

    /// The first `limit` writes without an answer, as one call hands them to the emitter.
    fn attempt<'a>(
        &'a self,
        limit: NonZeroUsize,
        target_columns: &'a [String],
    ) -> PreparedWrite<EmitterRowWrite<'a>, EmitterWork> {
        self.writes.attempt(limit, |index, write| {
            write.emitter_write(index, target_columns)
        })
    }

    /// Checks that `outcome` answers only for the `written` writes, for each at most once, and that
    /// an answer that names rows names some of its own write, each once.
    fn check(
        &self,
        written: &WrittenPayloads<EmitterWork>,
        outcome: RowWriteOutcome,
    ) -> EmitterRuntimeResult<CheckedRowWriteAnswers> {
        let RowWriteOutcomeParts {
            mut answers,
            infrastructure_error,
        } = outcome.into_parts();
        let writes = written.record_count();
        let mut answered = AttemptAnswers::new(writes);
        let mut unresolved = writes;
        for AnsweredRowWrite { id, answer } in &answers {
            answered
                .record(id.index())
                .map_err(|invalid| invalid_answer(invalid, writes))?;
            if let RowWriteAnswer::RowsRefused(rows) = answer {
                self.check_refused_rows(written, *id, rows)?;
            }
            if !matches!(answer, RowWriteAnswer::NotWritten) {
                unresolved = unresolved
                    .checked_sub(1)
                    .verified("the check above admits one answer for each write");
            }
        }
        answers.sort_by_key(|answered| answered.id);
        let unresolved = match infrastructure_error {
            Some(error) => Some(emitter_publish_failure(error)),
            None if unresolved > 0 => {
                Some(Report::new(EmitterRuntimeError::UnansweredEmitterRecords {
                    unanswered: unresolved,
                    records: writes,
                }))
            }
            None => None,
        };
        Ok(CheckedRowWriteAnswers {
            answers,
            unresolved,
        })
    }

    fn check_refused_rows(
        &self,
        written: &WrittenPayloads<EmitterWork>,
        id: EmitterRecordId,
        refused: &[RejectedEmitterMember<EmitterRecordPosition>],
    ) -> EmitterRuntimeResult<()> {
        let write = self
            .writes
            .payload_at(written, id.index())
            .verified("the answer check admitted this write as one the attempt handed over");
        let violation = |violation| {
            Report::new(EmitterRuntimeError::RowRefusal {
                write: id.index(),
                violation,
            })
        };
        if refused.is_empty() {
            return Err(violation(RowRefusalViolation::NoRow));
        }
        let mut named = BTreeSet::new();
        for RejectedEmitterMember { id: position, .. } in refused {
            let EmitterRecordPosition {
                batch_index: batch,
                row_index: row,
            } = *position;
            if write.members.binary_search(position).is_err() {
                return Err(violation(RowRefusalViolation::NotCarried { batch, row }));
            }
            if !named.insert(*position) {
                return Err(violation(RowRefusalViolation::NamedTwice { batch, row }));
            }
        }
        Ok(())
    }

    /// Applies the emitter's answers for the `written` writes to the rows each carries.
    ///
    /// A confirmed write delivers its rows. Every other answer says that the destination took none
    /// of them, so they return to the pending rows: the rows it names are rejected and the others
    /// become one new write, a write refused without a named row becomes two, or rejects its row
    /// when it carries one alone, and a write that was not made is planned again by the next
    /// attempt. A write without an answer stays as it is. Answers that break the contract resolve
    /// nothing.
    fn settle(
        &mut self,
        batches: &mut [EmitterPublishBatch],
        written: &WrittenPayloads<EmitterWork>,
        outcome: RowWriteOutcome,
    ) -> EmitterRuntimeResult<SettledRowWrites> {
        let CheckedRowWriteAnswers {
            answers,
            unresolved,
        } = self.check(written, outcome)?;
        let mut settled = SettledRowWrites {
            rejected: Vec::new(),
            again: Vec::new(),
            answered_rows: 0,
            unresolved,
        };
        for AnsweredRowWrite { id, answer } in answers {
            let rows = self
                .writes
                .payload_at(written, id.index())
                .verified("the answer check admitted this write once")
                .members
                .len();
            settled.answered_rows = settled
                .answered_rows
                .checked_add(rows.arch_into())
                .assured("the rows of one attempt are held in memory");
            match answer {
                RowWriteAnswer::Delivered => self.writes.confirm_written(batches, written, id)?,
                RowWriteAnswer::NotWritten => {
                    self.release(batches, written, id)?;
                }
                RowWriteAnswer::RowsRefused(rows) => {
                    let write = self.release(batches, written, id)?;
                    let refused = rows.iter().map(|row| row.id).collect::<BTreeSet<_>>();
                    let others = write.only(|_, member| !refused.contains(&member));
                    if !others.members.is_empty() {
                        settled.again.push(others);
                    }
                    for RejectedEmitterMember { id: member, error } in rows {
                        settled
                            .rejected
                            .push(RejectedEmitterRecord::member(member, error));
                    }
                }
                RowWriteAnswer::Refused(error) => {
                    let write = self.release(batches, written, id)?;
                    match write.members.as_slice() {
                        [row] => settled
                            .rejected
                            .push(RejectedEmitterRecord::member(*row, error)),
                        _ => settled.again.extend(write.halves()),
                    }
                }
            }
        }
        Ok(settled)
    }

    /// Stops keeping a write its destination took no row of, and returns its rows to the pending
    /// ones.
    fn release(
        &mut self,
        batches: &mut [EmitterPublishBatch],
        written: &WrittenPayloads<EmitterWork>,
        id: EmitterRecordId,
    ) -> EmitterRuntimeResult<PlannedRowWrite> {
        let PreparedPayload {
            members, content, ..
        } = self.writes.release_written(batches, written, id)?;
        Ok(PlannedRowWrite {
            members,
            carriers: content.carriers,
        })
    }
}

/// A row write emitter and the host projection whose mapped columns it plans writes from.
///
/// The mapping is evaluated here, once for each write: what it gave a row stays with the row until
/// the emitter knows what became of the write that carries it.
pub(in crate::runtime) struct MappedRowWriteEmitter {
    connector: Box<dyn RowWriteEmitter>,
    projection: MappedValuesProjection,
}

impl MappedRowWriteEmitter {
    pub(in crate::runtime) fn new(
        connector: Box<dyn RowWriteEmitter>,
        projection: MappedValuesProjection,
    ) -> Self {
        Self {
            connector,
            projection,
        }
    }
}

#[async_trait]
impl EmitterConnector for MappedRowWriteEmitter {
    fn lifecycle(&self) -> &dyn EmitterLifecycle {
        &*self.connector
    }

    fn lifecycle_mut(&mut self) -> &mut dyn EmitterLifecycle {
        &mut *self.connector
    }

    /// Makes the writes earlier attempts left without an answer, exactly as they were, and only
    /// once each of those is settled plans writes from every other buffered row, one run of
    /// successive batches of one source relay and branch at a time.
    async fn publish_batches(
        &mut self,
        context: &EmitterConnectorContext,
        publication: EmitterPublication<'_>,
    ) -> EmitterRuntimeResult<()> {
        let EmitterPublication {
            batches,
            row_writes,
            ..
        } = publication;
        self.write_out(context, batches, row_writes, VecDeque::new())
            .await?;
        let mut runs = CarrierRuns::default();
        for batch_index in 0..batches.len() {
            nervix_primitives::task::consume_budget().await;
            let Some(projected) = self
                .projection
                .project_pending(context, batches, batch_index)
                .await?
            else {
                continue;
            };
            let batch = &batches[batch_index];
            let carrier = row_writes.run_carrier(projected, batch.relay_batch().batch.batch());
            if let Some(run) = runs.take_in(CarrierSource::of(batch), carrier) {
                self.write_run(context, batches, row_writes, run).await?;
            }
        }
        match runs.finish() {
            Some(run) => self.write_run(context, batches, row_writes, run).await,
            None => Ok(()),
        }
    }
}

impl MappedRowWriteEmitter {
    /// Has the emitter plan writes from the rows of `run`, and makes them.
    async fn write_run(
        &mut self,
        context: &EmitterConnectorContext,
        batches: &mut [EmitterPublishBatch],
        store: &mut RowWriteStore,
        run: Vec<RunCarrier>,
    ) -> EmitterRuntimeResult<()> {
        let mut answers = PreparedRowAnswers::default();
        let mut carriers = Vec::with_capacity(run.len());
        for RunCarrier {
            batch_index,
            carried,
        } in &run
        {
            answers.hand_over(*batch_index, &carried.rows);
            carriers.push(carried.emitter_carrier(*batch_index));
        }
        let RowWritePreparation { writes, rejected } = self
            .connector
            .prepare(MappedEmitterRows {
                target_columns: self.projection.target_columns(),
                carriers,
            })
            .await
            .map_err(emitter_publish_failure)?;
        let mut planned = VecDeque::with_capacity(writes.len());
        for PreparedRowWrite { members } in writes {
            answers.carry(&members)?;
            planned.push_back(PlannedRowWrite::of(members, &run));
        }
        let rejected = answers.refuse_and_finish(rejected)?;
        // Only the planned writes keep the mapped columns from here on.
        drop(run);
        finish_rejected_records(context, batches, rejected, MessageErrorOperation::Publish).await?;
        self.write_out(context, batches, store, planned).await
    }

    /// Makes every write `store` keeps and then every one `planned`, in order.
    ///
    /// A refused write is settled, and the writes made from its rows go out before any later one.
    /// Each of those carries fewer rows than the write it came from, so the attempts end.
    async fn write_out(
        &mut self,
        context: &EmitterConnectorContext,
        batches: &mut [EmitterPublishBatch],
        store: &mut RowWriteStore,
        mut planned: VecDeque<PlannedRowWrite>,
    ) -> EmitterRuntimeResult<()> {
        let outstanding = self.connector.outstanding_writes();
        loop {
            nervix_primitives::task::consume_budget().await;
            // New rows never join a write whose outcome nobody knows, and none is made beside it.
            if store.is_empty() {
                for _ in 0..outstanding.get() {
                    let Some(write) = planned.pop_front() else {
                        break;
                    };
                    store.hand_over(write, batches)?;
                }
                if store.is_empty() {
                    return Ok(());
                }
            }
            let PreparedWrite {
                records: writes,
                payloads: written,
            } = store.attempt(outstanding, self.projection.target_columns());
            let handed = writes.len();
            let mut rows = 0_u64;
            for write in &writes {
                rows = rows
                    .checked_add(write.rows.member_count().arch_into())
                    .assured("the rows of one attempt are held in memory");
            }
            let mut owed = context.interactions.owe_answers(rows);
            let outcome = self.connector.publish(writes).await;
            let outcome = context.received_row_write_outcome(
                self.connector.kind().connector(),
                handed,
                outcome,
            );
            let SettledRowWrites {
                rejected,
                again,
                answered_rows,
                unresolved,
            } = store.settle(batches, &written, outcome)?;
            owed.answered(answered_rows);
            drop(owed);
            drop(written);
            for write in again.into_iter().rev() {
                planned.push_front(write);
            }
            finish_rejected_records(context, batches, rejected, MessageErrorOperation::Publish)
                .await?;
            if let Some(failure) = unresolved {
                return Err(failure);
            }
        }
    }
}

#[cfg(test)]
#[path = "emitter_row_writes_tests.rs"]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "emitter_row_writes_shuttle_tests.rs"]
mod shuttle_tests;
