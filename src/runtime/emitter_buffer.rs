//! The batches an emitter holds between receiving and publishing them.
//!
//! Layer: data plane.
//! - **Owns.** The emitter's buffer of released batches with their source relay and branch, the
//!   request an HTTP emitter admitted each row with, what the error route of a row that fails after
//!   the emitter's route ran reads (the source row the route built it from, the record it built and
//!   the materialized state its batch was admitted with) and the bound on what the buffer keeps for
//!   it, message and byte accounting, the two counts of what the emitter holds that its node reads
//!   (the messages every wait for the emitter reads, and the ones a stop reports as undelivered),
//!   where every row stands in its publication and which rows its emitter delivered, what a flush
//!   reports as sent, the batch payloads, HTTP requests and prepared row requests retained for the
//!   rows they carry, and flush cadence.
//! - **Depends on.** Relay batches and their acknowledgements, the emitter's flush policy, and the
//!   domain clock its cadence is resolved against.
//! - **Must not know.** Which connector publishes the batches, how their rows are encoded or
//!   mapped, or how a failed publish is retried.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use error_stack::ResultExt as _;
use nervix_connector::{RecordEnvelope, physical_time::PhysicalDeadline};

use super::{
    emitter_envelope::BatchEnvelope,
    emitter_task::branch_retention::EmitterBranchRetirements,
    internal_batch::{
        BatchRole, GiveUpClock, InternalBatchHost, RetainedBatchPayloads, RetryCarrier,
    },
    relay_batch::{RelayRecordBatchError, RelayRecordBatchFailure},
    *,
};
use crate::{
    metrics::{EmitterWork, EmitterWorkKind},
    runtime_drain_count::DrainCount,
};

/// What one emitter unit holds, as its task publishes it for the rest of its node.
///
/// The two counts answer different questions about the same batches, so each is read on its own
/// and nothing relies on reading both at one instant.
#[derive(Debug, Default)]
pub(in crate::runtime) struct EmitterHeldMessages {
    /// The total of what the unit's buffers publish, which wakes a drain registered with it when it
    /// falls, and when a buffer takes messages a force flush releases.
    held: DrainCount,
    undelivered: AtomicUsize,
    /// How often a buffer of the unit took messages, which only rises. A drain that releases work
    /// with force flushes compares it across its flushes: messages a buffer took after the
    /// emitter ran the flush wait for another one, even when every count stayed where it was.
    admissions: AtomicU64,
}

impl EmitterHeldMessages {
    /// What every wait for the emitter reads: the messages of each batch the emitter has not
    /// finished, and the messages its connector staged for a commit. It is zero only while the
    /// emitter holds nothing.
    ///
    /// A batch counts whole until the emitter lets it go, because a row that is resolved still
    /// belongs to a batch the emitter has to finish: only then does it report what it sent and free
    /// the batch. A drain, an entity gate and the emitter's own loop therefore never find the
    /// emitter at rest while a batch of it is unfinished.
    pub(in crate::runtime) fn held(&self) -> usize {
        self.held.load(Ordering::Acquire)
    }

    /// The count of `held`, which a drain registers with to wake when the emitter lets messages go
    /// or a buffer takes messages.
    pub(in crate::runtime) fn drain_count(&self) -> &DrainCount {
        &self.held
    }

    /// How often a buffer of the unit took messages so far.
    pub(in crate::runtime) fn admissions(&self) -> u64 {
        self.admissions.load(Ordering::Relaxed)
    }

    /// What a stop reports: the messages the emitter holds that are neither delivered nor
    /// rejected. A message its connector confirmed as delivered leaves this count at once, and one
    /// it rejected once its message error is handled, while the rest of their batch stays. A
    /// message the connector staged is not delivered before its commit ends, so it stays until
    /// then.
    pub(in crate::runtime) fn undelivered(&self) -> usize {
        self.undelivered.load(Ordering::Acquire)
    }

    /// The counts of an emitter that holds `held` messages, `undelivered` of them undelivered.
    #[cfg(test)]
    pub(in crate::runtime) fn counting(held: usize, undelivered: usize) -> Self {
        let counts = Self {
            held: DrainCount::default(),
            undelivered: AtomicUsize::new(undelivered),
            admissions: AtomicU64::new(0),
        };
        counts.held.add(held);
        counts
    }
}

/// The bound every message count in this module relies on.
const MESSAGES_IN_MEMORY: &str =
    "every count totals messages of batches this node already holds in memory";

/// What one emitter task still holds: the batches its own buffer collected, where their rows
/// stand, and the rows an emitter that publishes on its commit boundary staged out of that buffer.
///
/// Only the emitter's task changes it, through its buffer and the batches the buffer holds, and
/// each change publishes the totals.
#[derive(Debug)]
pub(super) struct EmitterBufferedMessages {
    /// The node's registry holds the same counts, and keeps them between two tasks of one unit.
    published: Arc<EmitterHeldMessages>,
    /// What this buffer last added to the published `held` count. Each buffer adds and withdraws
    /// only its own share, so a drain sees every fall of the total, and a buffer that ends without
    /// clearing withdraws its share as it is dropped.
    contribution: AtomicUsize,
    /// The messages of the batches the buffer holds, each batch counted whole.
    buffered: AtomicUsize,
    /// The messages of those batches the emitter has neither resolved nor handed to its connector
    /// to stage.
    unresolved: AtomicUsize,
    /// The messages the connector staged since it last said how many it holds, which that number
    /// does not include yet.
    staging: AtomicUsize,
    /// The messages the connector staged and has not committed, as it last said.
    staged: AtomicUsize,
}

impl EmitterBufferedMessages {
    pub(super) fn new(published: Arc<EmitterHeldMessages>) -> Self {
        Self {
            published,
            contribution: AtomicUsize::new(0),
            buffered: AtomicUsize::new(0),
            unresolved: AtomicUsize::new(0),
            staging: AtomicUsize::new(0),
            staged: AtomicUsize::new(0),
        }
    }

    fn set_buffered(&self, messages: usize) {
        self.buffered.store(messages, Ordering::Relaxed);
        self.publish();
    }

    /// Counts `messages` more that the emitter has not resolved, which a batch brings into its
    /// buffer. The batch publishes them with the whole it counts.
    fn add_unresolved(&self, messages: usize) {
        let unresolved = self
            .unresolved
            .load(Ordering::Relaxed)
            .checked_add(messages)
            .assured(MESSAGES_IN_MEMORY);
        self.unresolved.store(unresolved, Ordering::Relaxed);
    }

    /// Takes back `messages` the emitter had not resolved when their batch left its buffer. The
    /// buffer publishes what is left with the whole it counts.
    fn remove_unresolved(&self, messages: usize) {
        let unresolved = self
            .unresolved
            .load(Ordering::Relaxed)
            .checked_sub(messages)
            .assured(
                "each message was counted when its batch entered the buffer, and is taken back \
                 once",
            );
        self.unresolved.store(unresolved, Ordering::Relaxed);
    }

    /// Takes back every message the emitter had not resolved, because every batch left its buffer.
    fn remove_every_unresolved(&self) {
        self.unresolved.store(0, Ordering::Relaxed);
    }

    /// One message of a buffered batch is delivered or rejected.
    fn resolve(&self) {
        self.remove_unresolved(1);
        self.publish_undelivered();
    }

    /// The connector staged one message of a buffered batch. It stays undelivered, counted here
    /// until the connector's own number includes it.
    fn stage(&self) {
        self.remove_unresolved(1);
        let staging = self
            .staging
            .load(Ordering::Relaxed)
            .checked_add(1)
            .assured(MESSAGES_IN_MEMORY);
        self.staging.store(staging, Ordering::Relaxed);
    }

    /// The connector staged and has not committed `messages`, every one it staged so far included.
    fn set_staged(&self, messages: usize) {
        self.staging.store(0, Ordering::Relaxed);
        self.staged.store(messages, Ordering::Relaxed);
        self.publish();
    }

    /// Publishes that the emitter holds nothing: its buffer and the rows its emitter staged are
    /// gone with its task.
    fn clear(&self) {
        self.buffered.store(0, Ordering::Relaxed);
        self.unresolved.store(0, Ordering::Relaxed);
        self.staging.store(0, Ordering::Relaxed);
        self.staged.store(0, Ordering::Relaxed);
        self.publish();
    }

    fn publish(&self) {
        self.publish_undelivered();
        let held = self
            .buffered
            .load(Ordering::Relaxed)
            .checked_add(self.staged.load(Ordering::Relaxed))
            .assured(MESSAGES_IN_MEMORY);
        self.contribute(held);
    }

    /// Replaces this buffer's share of the published `held` count with `held`. Only the emitter's
    /// task writes the share, as it writes every count of its buffer.
    fn contribute(&self, held: usize) {
        let previous = self.contribution.load(Ordering::Relaxed);
        self.contribution.store(held, Ordering::Relaxed);
        if held > previous {
            // A standalone count that orders nothing: a drain that sees it changed flushes again.
            // A billion arrivals a second take over five centuries to reach its limit.
            self.published.admissions.fetch_add(1, Ordering::Relaxed);
            self.published.held.add_announced(held - previous);
        } else if previous > held {
            self.published.held.subtract(previous - held);
        }
    }

    /// Sets what the buffer holds to `messages`, as a check that drives the emitter's counts
    /// without an emitter task does.
    #[cfg(all(test, feature = "shuttle"))]
    pub(in crate::runtime) fn hold_for_test(&self, messages: usize) {
        self.set_buffered(messages);
    }

    fn publish_undelivered(&self) {
        let undelivered = self
            .unresolved
            .load(Ordering::Relaxed)
            .checked_add(self.staging.load(Ordering::Relaxed))
            .assured(MESSAGES_IN_MEMORY)
            .checked_add(self.staged.load(Ordering::Relaxed))
            .assured(MESSAGES_IN_MEMORY);
        self.published
            .undelivered
            .store(undelivered, Ordering::Release);
    }
}

impl Default for EmitterBufferedMessages {
    fn default() -> Self {
        Self::new(Arc::new(EmitterHeldMessages::default()))
    }
}

impl Drop for EmitterBufferedMessages {
    fn drop(&mut self) {
        self.contribute(0);
    }
}

/// The counts of the buffer that holds a batch, which the batch's rows leave as they resolve.
#[derive(Debug, Default)]
struct HoldingCounts(Option<Arc<EmitterBufferedMessages>>);

impl Clone for HoldingCounts {
    /// A buffer holds the batch it was given and no copy of it, so a copy counts nowhere.
    fn clone(&self) -> Self {
        Self(None)
    }
}

/// What a buffered batch carries, in the node's line for emitters, for as long as the buffer that
/// was given the batch holds it.
#[derive(Debug, Default)]
struct BufferHeld {
    /// Gives the batch's bytes back when the batch leaves the buffer.
    _held: Option<nervix_execution::HeldBytes>,
}

impl Clone for BufferHeld {
    /// As with [`HoldingCounts`], a buffer holds the batch it was given and no copy of it, so a
    /// copy counts nowhere.
    fn clone(&self) -> Self {
        Self::default()
    }
}

impl HoldingCounts {
    /// One row of the batch is delivered or rejected.
    fn resolve_row(&self) {
        if let Some(counts) = &self.0 {
            counts.resolve();
        }
    }

    /// The connector staged one row of the batch.
    fn stage_row(&self) {
        if let Some(counts) = &self.0 {
            counts.stage();
        }
    }
}

#[derive(Clone)]
pub(super) struct EmitterPublishBatch {
    /// A relay has one fixed named parametrization, so this name and `batch.key` together
    /// identify the exact source branch even when another relay has an equal concrete key.
    source_relay: RelayName,
    batch: RelayRecordBatch,
    execution_now: Timestamp,
    headers: Option<Vec<EmitterHeaders>>,
    /// The ordering group of every row, absent when the emitter declares none.
    ordering_groups: Option<OrderingGroups>,
    /// The envelope of every row, absent when the emitter writes none.
    envelopes: Option<RowEnvelopes>,
    /// Whether the rows are published without a body, as an emitter declared `WITHOUT BODY`
    /// publishes them, so a delivered row carries no payload bytes.
    without_body: bool,
    /// What the error arms read of every row once the row fails after the emitter's route ran,
    /// present only for an emitter whose arms read rows and whose rows need more than they hold
    /// themselves.
    error_route_inputs: Option<ErrorRouteInputs>,
    /// Where every row stands in its publication.
    rows: Vec<BufferedRow>,
    /// The counts of the buffer this batch is in, which its rows leave as they resolve.
    holding: HoldingCounts,
    /// What the batch carries, in the node's line for emitters, while the buffer holds it.
    held: BufferHeld,
    /// When the emitter's `GIVE UP AFTER` stops retrying this batch.
    give_up: GiveUpClock,
}

impl RetryCarrier for EmitterPublishBatch {
    fn give_up_clock(&self) -> GiveUpClock {
        self.give_up
    }

    fn give_up_clock_mut(&mut self) -> &mut GiveUpClock {
        &mut self.give_up
    }
}

/// Where one buffered row stands between the emitter receiving it and the emitter owning nothing
/// of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BufferedRow {
    /// No attempt has prepared the row for its emitter yet, or the attempt that did left it for the
    /// next one.
    Pending,
    /// A batch payload, HTTP request or prepared row request the emitter retains carries the row,
    /// so only the emitter's answer for it resolves the row.
    Prepared,
    /// The emitter delivered the row, which the emitter's sent counters count once.
    Delivered,
    /// An emitter that publishes on its own commit accepted the row and took its acknowledgements, so
    /// that commit, not this buffer, counts it as sent.
    Staged,
    /// The row was rejected once its message error was delivered.
    Rejected,
}

impl BufferedRow {
    /// Whether the row is resolved, so no attempt carries it again.
    fn is_resolved(self) -> bool {
        match self {
            Self::Pending | Self::Prepared => false,
            Self::Delivered | Self::Staged | Self::Rejected => true,
        }
    }

    /// Whether the host still owes an answer for the acknowledgement at `row` of a batch whose rows
    /// stand at `rows`, as [`EmitterPublishBatch::owed_acks`] describes.
    fn owes(rows: &[Self], row: usize) -> bool {
        match rows.get(row) {
            Some(state) => !state.is_resolved(),
            None => true,
        }
    }

    /// Of `acks`, a batch's acknowledgements in row order beside `rows`, the states of its rows,
    /// the ones the host still owes an answer.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the caller supplies iteration over one batch's retained \
                                   acknowledgements, borrowed or taken, in row order")
    )]
    fn owed<T>(rows: &[Self], acks: impl IntoIterator<Item = T>) -> Vec<T> {
        let mut owed = Vec::new();
        for (row, row_acks) in acks.into_iter().enumerate() {
            if Self::owes(rows, row) {
                owed.push(row_acks);
            }
        }
        owed
    }
}

/// A batch that failed as a whole and cannot be split into its messages: why, and the
/// acknowledgements the failure still owes, as [`EmitterPublishBatch::owed_acks`] describes.
pub(super) struct UnsplitFailedBatch {
    pub(super) error: Report<RelayRecordBatchError>,
    pub(super) owed: Vec<AckSet>,
}

/// The bound every byte estimate in this module relies on: each term counts bytes of a batch,
/// header, or group identifier this node already holds in memory, so their total is bounded by the
/// address space those values occupy.
const BYTES_IN_MEMORY: &str =
    "every term counts bytes of a value this node already holds in memory";

/// The guarantee measuring the delivered rows of a batch relies on: they are read from the batch's
/// own row states, which it holds one for each of its rows, so they are distinct rows of it in row
/// order, and a batch of some of its rows rebuilds from its own columns under its own schema.
const DELIVERED_ROWS: &str =
    "delivered rows are distinct rows of their batch, read from its states one per row";

/// The source records of one batch, kept while its route runs so that the envelope of each record
/// the route keeps reads the original input, and then, where the emitter's error arms read rows,
/// with the records it admitted until they complete, so that a later failure reports it as well.
#[derive(Clone)]
pub(in crate::runtime) struct SourceRecords {
    batch: Arc<RuntimeRecordBatch>,
    metadata: RecordMetadataColumns,
}

impl SourceRecords {
    pub(in crate::runtime) fn of(batch: &RelayRecordBatch) -> Self {
        Self {
            batch: batch.batch.clone(),
            metadata: batch.metadata.clone(),
        }
    }

    /// Row `row`, without copying its values.
    pub(in crate::runtime) fn row(
        &self,
        row: usize,
    ) -> error_stack::Result<RuntimeRow, RuntimeSchemaError> {
        let Some(metadata) = self.metadata.row(row) else {
            return Err(Report::new(RuntimeSchemaError::RowOutOfBounds {
                row,
                rows: self.metadata.len(),
            }));
        };
        RuntimeRow::new(self.batch.clone(), row, metadata)
    }

    /// The logical Arrow bytes of the whole source batch, which these records keep alive however
    /// few of its rows a caller reads.
    pub(in crate::runtime) fn estimated_bytes(&self) -> u64 {
        self.batch.estimated_bytes()
    }

    /// The rows `rows` names, in that order. Rows that are every row in order share this batch's
    /// columns.
    pub(in crate::runtime) fn selected(
        &self,
        rows: &[usize],
    ) -> error_stack::Result<Arc<RuntimeRecordBatch>, RuntimeSchemaError> {
        let row_count = self.batch.batch().num_rows();
        if rows.len() == row_count && rows.iter().copied().eq(0..row_count) {
            return Ok(self.batch.clone());
        }
        Ok(Arc::new(self.batch.take(rows)?))
    }
}

/// The source rows a route built the published rows of one batch from, one for each published row
/// in row order. They share the source batch's columns rather than copying them.
#[derive(Clone)]
pub(in crate::runtime) struct RouteSourceRows {
    records: SourceRecords,
    /// The source row of each published row, in row order.
    rows: Vec<usize>,
}

impl RouteSourceRows {
    pub(in crate::runtime) fn new(records: SourceRecords, rows: Vec<usize>) -> Self {
        Self { records, rows }
    }

    /// The source row published row `row` was built from, without copying its values.
    fn source_row(&self, row: usize) -> EmitterRuntimeResult<RuntimeRow> {
        let Some(source_row) = self.rows.get(row) else {
            return Err(Report::new(EmitterRuntimeError::MissingSourceRow { row }));
        };
        self.records
            .row(*source_row)
            .change_context(EmitterRuntimeError::MissingSourceRow { row })
    }
}

/// What the error route of each row of one batch reads besides the error once the row fails after
/// the emitter's route ran: the source row the route built the row from, when the route built
/// one, and the materialized state the batch was admitted with. The record the route built is the
/// row the batch publishes, so it is never kept twice.
#[derive(Clone)]
pub(in crate::runtime) struct ErrorRouteInputs {
    /// Absent when the published rows are their own source rows.
    built_from: Option<RouteSourceRows>,
    materialized_state: HashMap<String, RuntimeValue>,
}

impl ErrorRouteInputs {
    pub(in crate::runtime) fn new(
        built_from: Option<RouteSourceRows>,
        materialized_state: HashMap<String, RuntimeValue>,
    ) -> Self {
        Self {
            built_from,
            materialized_state,
        }
    }

    /// Whether these inputs name nothing beyond what the published rows hold themselves.
    pub(in crate::runtime) fn is_empty(&self) -> bool {
        self.built_from.is_none() && self.materialized_state.is_empty()
    }

    /// The bytes these inputs keep alive: the Arrow data of the whole source batch the route built
    /// from, which they hold however few of its rows they name, and the state snapshot.
    fn retained_bytes(&self) -> u64 {
        let source_bytes = match &self.built_from {
            Some(built_from) => built_from.records.estimated_bytes(),
            None => 0,
        };
        source_bytes
            .checked_add(state_bytes(&self.materialized_state))
            .assured(BYTES_IN_MEMORY)
    }

    /// What the error route of row `row` of `published`, the batch these inputs were kept with,
    /// reads besides the error: the source row the route built it from and the built row as
    /// `partial_output`, or the row itself when the route built none, with the state snapshot.
    pub(in crate::runtime) fn rejected_record(
        &self,
        published: &RelayRecordBatch,
        row: usize,
    ) -> EmitterRuntimeResult<RejectedRecordInput> {
        let (record, partial_output) = match &self.built_from {
            Some(built_from) => (
                built_from.source_row(row)?,
                finalized_partial_output(&published.batch, row),
            ),
            None => (
                published
                    .runtime_row(row)
                    .change_context(EmitterRuntimeError::EncodeBatch)?,
                None,
            ),
        };
        Ok(RejectedRecordInput {
            record,
            partial_output,
            materialized_state: self.materialized_state.clone(),
        })
    }
}

/// The bytes a materialized-state snapshot holds: each name and the data of each value.
fn state_bytes(state: &HashMap<String, RuntimeValue>) -> u64 {
    let mut bytes = 0_u64;
    for (name, value) in state {
        let name_bytes: u64 = name.len().arch_into();
        bytes = bytes
            .checked_add(name_bytes)
            .assured(BYTES_IN_MEMORY)
            .checked_add(value_bytes(value))
            .assured(BYTES_IN_MEMORY);
    }
    bytes
}

/// The bytes one value holds: the text of a string, the values of a list, and the width a column
/// of its type stores it in otherwise.
fn value_bytes(value: &RuntimeValue) -> u64 {
    match value {
        RuntimeValue::String(text) => text.len().arch_into(),
        RuntimeValue::Array(values) | RuntimeValue::Vec(values) => {
            let mut bytes = 0_u64;
            for value in values {
                bytes = bytes
                    .checked_add(value_bytes(value))
                    .assured(BYTES_IN_MEMORY);
            }
            bytes
        }
        RuntimeValue::U8(_) | RuntimeValue::I8(_) | RuntimeValue::Bool(_) => 1,
        RuntimeValue::U16(_) | RuntimeValue::I16(_) => 2,
        RuntimeValue::U32(_) | RuntimeValue::I32(_) | RuntimeValue::F32(_) => 4,
        RuntimeValue::U64(_)
        | RuntimeValue::I64(_)
        | RuntimeValue::F64(_)
        | RuntimeValue::Datetime(_)
        | RuntimeValue::Duration(_) => 8,
    }
}

impl EmitterPublishBatch {
    pub(super) fn from_input(
        source_relay: RelayName,
        batch: RelayRecordBatch,
        execution_now: Timestamp,
    ) -> Self {
        let row_count = batch.batch.batch().num_rows();
        Self {
            source_relay,
            batch,
            execution_now,
            headers: None,
            ordering_groups: None,
            envelopes: None,
            without_body: false,
            error_route_inputs: None,
            rows: vec![BufferedRow::Pending; row_count],
            holding: HoldingCounts::default(),
            held: BufferHeld::default(),
            give_up: GiveUpClock::NotStarted,
        }
    }

    pub(super) fn new(
        source_relay: RelayName,
        batch: RelayRecordBatch,
        headers: Option<Vec<EmitterHeaders>>,
        execution_now: Timestamp,
    ) -> EmitterRuntimeResult<Self> {
        let row_count = batch.batch.batch().num_rows();
        if let Some(headers) = &headers
            && row_count != headers.len()
        {
            return Err(Report::new(EmitterRuntimeError::HeaderCountMismatch {
                header_count: headers.len(),
                row_count,
            }));
        }
        Ok(Self {
            source_relay,
            batch,
            execution_now,
            headers,
            ordering_groups: None,
            envelopes: None,
            without_body: false,
            error_route_inputs: None,
            rows: vec![BufferedRow::Pending; row_count],
            holding: HoldingCounts::default(),
            held: BufferHeld::default(),
            give_up: GiveUpClock::NotStarted,
        })
    }

    #[cfg(test)]
    pub(super) fn from_batch(batch: RelayRecordBatch, execution_now: Timestamp) -> Self {
        Self::from_input(
            RelayName::parse("test_relay")
                .assured("the fixed test relay name satisfies the name grammar"),
            batch,
            execution_now,
        )
    }

    /// This batch with the ordering group of each of its rows.
    pub(super) fn with_ordering_groups(
        mut self,
        groups: OrderingGroups,
    ) -> EmitterRuntimeResult<Self> {
        let row_count = self.batch.batch.batch().num_rows();
        if let Some(group_count) = groups.row_count()
            && group_count != row_count
        {
            return Err(Report::new(
                EmitterRuntimeError::OrderingGroupCountMismatch {
                    group_count,
                    row_count,
                },
            ));
        }
        self.ordering_groups = Some(groups);
        Ok(self)
    }

    /// This batch with the envelope `envelope` evaluates for each of its rows, reading `input` as
    /// the source records of its rows.
    ///
    /// Fails only when the envelope cannot be evaluated over the batch at all. A row whose own
    /// envelope cannot be evaluated keeps its reason, and the emitter rejects it when it publishes.
    pub(super) async fn with_evaluated_envelopes(
        mut self,
        envelope: &CompiledEnvelope,
        executor: &Executor,
        ack_timing: &SharedRemoteAckTiming,
        input: EnvelopeInput<'_>,
        side_inputs: &HashMap<String, RuntimeValue>,
        execution_now: Timestamp,
    ) -> Result<Self, PlannedGeneralFailure> {
        let envelopes = envelope
            .evaluate(
                ProgramRun {
                    executor,
                    now: execution_now,
                    ack_timing,
                },
                &self.source_relay,
                &mut self.batch,
                input,
                side_inputs,
            )
            .await?;
        self.envelopes = Some(envelopes);
        Ok(self)
    }

    /// This batch with `envelopes` as the envelope of each of its rows.
    #[cfg(test)]
    pub(super) fn with_envelopes(mut self, envelopes: RowEnvelopes) -> Self {
        if let Some(envelope_count) = envelopes.row_count() {
            assert_eq!(
                envelope_count,
                self.batch.batch.batch().num_rows(),
                "a test gives every row of the batch one envelope"
            );
        }
        self.envelopes = Some(envelopes);
        self
    }

    /// This batch with its rows published without a body.
    pub(super) fn published_without_body(mut self) -> Self {
        self.without_body = true;
        self
    }

    /// This batch with what the error route of each of its rows reads once the row fails after the
    /// emitter's route ran.
    pub(super) fn with_error_route_inputs(
        mut self,
        inputs: ErrorRouteInputs,
    ) -> EmitterRuntimeResult<Self> {
        let row_count = self.batch.batch.batch().num_rows();
        if let Some(built_from) = &inputs.built_from
            && built_from.rows.len() != row_count
        {
            return Err(Report::new(EmitterRuntimeError::SourceRowCountMismatch {
                source_rows: built_from.rows.len(),
                row_count,
            }));
        }
        self.error_route_inputs = Some(inputs);
        Ok(self)
    }

    /// What the message error of row `row` reads besides the error once the row is rejected or
    /// fails after admission: what the emitter kept for its error route, or, for an emitter that
    /// kept nothing because no policy of it reads more, the row as this batch holds it.
    pub(super) fn rejected_record_input(
        &self,
        row: usize,
    ) -> EmitterRuntimeResult<RejectedRecordInput> {
        if let Some(inputs) = &self.error_route_inputs {
            return inputs.rejected_record(&self.batch, row);
        }
        let record = self
            .batch
            .runtime_row(row)
            .change_context(EmitterRuntimeError::EncodeBatch)?;
        Ok(RejectedRecordInput {
            record,
            partial_output: None,
            materialized_state: HashMap::default(),
        })
    }

    /// What the message error of each row reads once the emitter fails this batch as a whole, in
    /// row order, as [`Self::rejected_record_input`] names it: nothing for a row already resolved,
    /// which the failure leaves alone.
    pub(super) fn unresolved_row_inputs(
        &self,
    ) -> EmitterRuntimeResult<Vec<Option<RejectedRecordInput>>> {
        let mut inputs = Vec::with_capacity(self.rows.len());
        for (row, state) in self.rows.iter().enumerate() {
            let input = match state.is_resolved() {
                true => None,
                false => Some(self.rejected_record_input(row)?),
            };
            inputs.push(input);
        }
        Ok(inputs)
    }

    /// The bytes this batch keeps for its error route beside what it publishes. The buffer bounds
    /// them apart from the batch's own bytes, and they are never part of what the emitter reports
    /// as sent.
    fn retained_bytes(&self) -> u64 {
        match &self.error_route_inputs {
            Some(inputs) => inputs.retained_bytes(),
            None => 0,
        }
    }

    /// The ordering group row `row` is published under, absent when the emitter declares none, or
    /// why the row has none.
    pub(super) fn ordering_group(
        &self,
        row: usize,
    ) -> EmitterRuntimeResult<Result<Option<String>, OrderingGroupError>> {
        let Some(groups) = &self.ordering_groups else {
            return Ok(Ok(None));
        };
        match groups.group(row) {
            Some(Ok(group)) => Ok(Ok(Some(group.to_string()))),
            Some(Err(failure)) => Ok(Err(failure.clone())),
            None => Err(
                Report::new(EmitterRuntimeError::EncodeBatch).attach_printable(format!(
                    "emitter batch row {row} has no ordering group entry"
                )),
            ),
        }
    }

    /// The envelope row `row` is published with, absent when the emitter writes none, or why the
    /// row has none. The row shares it with this batch rather than copying it.
    pub(super) fn envelope(
        &self,
        row: usize,
    ) -> EmitterRuntimeResult<Result<Option<Arc<RecordEnvelope>>, EnvelopeError>> {
        let Some(envelopes) = &self.envelopes else {
            return Ok(Ok(None));
        };
        match envelopes.envelope(row) {
            Some(Ok(envelope)) => Ok(Ok(Some(Arc::clone(envelope)))),
            Some(Err(failure)) => Ok(Err(failure.clone())),
            None => Err(Report::new(EmitterRuntimeError::EncodeBatch)
                .attach_printable(format!("emitter batch row {row} has no envelope entry"))),
        }
    }

    pub(super) fn destination(
        &self,
        row: usize,
    ) -> Option<Arc<nervix_connector::RecordDestination>> {
        self.envelopes.as_ref()?.destination(row).cloned()
    }

    fn estimated_bytes(&self) -> u64 {
        let mut header_bytes = 0_u64;
        if let Some(headers) = &self.headers {
            for row_headers in headers {
                header_bytes = header_bytes
                    .checked_add(Self::header_bytes(row_headers))
                    .assured(BYTES_IN_MEMORY);
            }
        }
        let group_bytes = match &self.ordering_groups {
            Some(groups) => groups.estimated_bytes(),
            None => 0,
        };
        let envelope_bytes = match &self.envelopes {
            Some(envelopes) => envelopes.estimated_bytes(),
            None => 0,
        };
        self.batch
            .estimated_bytes()
            .checked_add(header_bytes)
            .assured(BYTES_IN_MEMORY)
            .checked_add(group_bytes)
            .assured(BYTES_IN_MEMORY)
            .checked_add(envelope_bytes)
            .assured(BYTES_IN_MEMORY)
    }

    /// The name and value bytes of `headers`, which one row is published with.
    fn header_bytes(headers: &EmitterHeaders) -> u64 {
        let mut bytes = 0_u64;
        match headers {
            EmitterHeaders::Text(headers) => {
                for (name, value) in headers {
                    let name_len: u64 = name.len().arch_into();
                    let value_len: u64 = value.len().arch_into();
                    bytes = bytes
                        .checked_add(name_len)
                        .assured(BYTES_IN_MEMORY)
                        .checked_add(value_len)
                        .assured(BYTES_IN_MEMORY);
                }
            }
            EmitterHeaders::Typed(headers) => {
                for header in headers {
                    bytes = bytes
                        .checked_add(header.held_bytes())
                        .assured(BYTES_IN_MEMORY);
                }
            }
        }
        bytes
    }

    /// The rows of this batch its emitter delivered, in row order.
    fn delivered_rows(&self) -> Vec<usize> {
        let mut delivered = Vec::with_capacity(self.rows.len());
        for (row, state) in self.rows.iter().enumerate() {
            if *state == BufferedRow::Delivered {
                delivered.push(row);
            }
        }
        delivered
    }

    /// What this batch adds to its emitter's sent counters: every row its emitter delivered, counted
    /// once however many attempts it took, and the payload bytes those rows carry. A row the emitter
    /// rejected is not sent, and a row an emitter staged is counted by its commit, so a batch the emitter
    /// delivered none of reports nothing.
    pub(super) fn delivered_report(&self) -> Option<PublishReport> {
        let delivered = self.delivered_rows();
        if delivered.is_empty() {
            return None;
        }
        let messages: u64 = delivered.len().arch_into();
        let bytes = self.delivered_payload_bytes(&delivered);
        let domain_timestamp = self.domain_timestamp().unwrap_or(self.execution_now);
        Some(PublishReport::flushed(messages, bytes, domain_timestamp))
    }

    /// The payload bytes `delivered`, rows of this batch in row order, carry: the Arrow data of
    /// their records with the headers, ordering groups and envelopes they were published with,
    /// which is how the buffer measures the whole batch.
    ///
    /// A row published without a body carries none: an HTTP request's head is request metadata
    /// rather than payload.
    fn delivered_payload_bytes(&self, delivered: &[usize]) -> u64 {
        if self.without_body {
            return 0;
        }
        if delivered.len() == self.rows.len() {
            return self.estimated_bytes();
        }
        let mut header_bytes = 0_u64;
        if let Some(headers) = &self.headers {
            for row in delivered {
                let row_headers = headers
                    .get(*row)
                    .verified("the batch was built with one set of headers for each of its rows");
                header_bytes = header_bytes
                    .checked_add(Self::header_bytes(row_headers))
                    .assured(BYTES_IN_MEMORY);
            }
        }
        let group_bytes = match &self.ordering_groups {
            Some(groups) => groups.estimated_bytes_of_rows(delivered),
            None => 0,
        };
        let envelope_bytes = match &self.envelopes {
            Some(envelopes) => envelopes.estimated_bytes_of_rows(delivered),
            None => 0,
        };
        self.batch
            .payload_bytes_of_rows(delivered)
            .assured(DELIVERED_ROWS)
            .checked_add(header_bytes)
            .assured(BYTES_IN_MEMORY)
            .checked_add(group_bytes)
            .assured(BYTES_IN_MEMORY)
            .checked_add(envelope_bytes)
            .assured(BYTES_IN_MEMORY)
    }

    pub(super) fn headers_for_row(&self, row: usize) -> Option<&EmitterHeaders> {
        // The headers of a row whose emitter's route makes no write.
        static EMPTY: EmitterHeaders = EmitterHeaders::Text(Vec::new());

        match &self.headers {
            Some(headers) => headers.get(row),
            None if row < self.batch.keys.len() => Some(&EMPTY),
            None => None,
        }
    }

    pub(super) fn source_relay(&self) -> &RelayName {
        &self.source_relay
    }

    pub(super) fn relay_batch(&self) -> &RelayRecordBatch {
        &self.batch
    }

    /// Splits this batch, which failed as a whole, into its messages. A batch that cannot be split
    /// answers why, with the acknowledgements the failure still owes.
    pub(super) fn into_failed_messages(self) -> Result<Vec<RelayMessage>, UnsplitFailedBatch> {
        let Self { batch, rows, .. } = self;
        match batch.try_into_messages() {
            Ok(messages) => Ok(messages),
            Err(failure) => {
                let RelayRecordBatchFailure { error, preserved } = *failure;
                Err(UnsplitFailedBatch {
                    error,
                    owed: BufferedRow::owed(&rows, preserved.acks),
                })
            }
        }
    }

    pub(super) fn execution_now(&self) -> Timestamp {
        self.execution_now
    }

    /// Whether each row is resolved, so a failure that takes the batch back routes only the rest.
    #[cfg(test)]
    pub(super) fn resolved_rows(&self) -> Vec<bool> {
        self.rows.iter().map(|row| row.is_resolved()).collect()
    }

    pub(super) fn message_count(&self) -> u64 {
        self.batch.message_count()
    }

    fn unresolved_messages(&self) -> u64 {
        let mut messages = 0;
        for row in &self.rows {
            if !row.is_resolved() {
                messages += 1;
            }
        }
        messages
    }

    fn domain_timestamp(&self) -> Option<Timestamp> {
        self.batch.domain_timestamp()
    }

    /// Gives this batch up at once, because the destination's own delivery owner gave up a payload
    /// that carries one of its rows after measuring the limit itself.
    pub(super) fn give_up_now(&mut self) {
        self.give_up = GiveUpClock::RanOut;
    }

    pub(super) fn merged_acks(&self) -> AckSet {
        self.batch.merged_acks()
    }

    /// Releases every row the emitter has not resolved as done, as the drop that destroys the
    /// emitter does, and answers how many they were. Staged rows belong to the connector, which
    /// releases them itself.
    fn release_unresolved_as_done(&self) -> u64 {
        let mut released = 0_u64;
        for (row, state) in self.rows.iter().enumerate() {
            if state.is_resolved() {
                continue;
            }
            self.batch
                .acks
                .get(row)
                .verified("a buffered row retains the ACK validated with its source batch")
                .ack_success();
            released = released
                .checked_add(1)
                .assured("the rows of one buffered batch are fewer than u64::MAX");
        }
        released
    }

    /// The acknowledgements the host still owes an answer, in row order: those of the rows no
    /// attempt resolved, the rows a retained payload carries included. A delivered or rejected row
    /// was answered once, as it resolved, and a staged row's acknowledgement belongs to the
    /// connector, which acknowledges it at its commit or rejects it when it ends uncommitted. An
    /// acknowledgement beyond the batch's rows, which only a batch whose sidecars disagree holds,
    /// belongs to no row an attempt resolved, so it is owed too.
    pub(super) fn owed_acks(&self) -> Vec<&AckSet> {
        BufferedRow::owed(&self.rows, &self.batch.acks)
    }

    /// Fails every acknowledgement this batch still owes with `reason`, because nothing will
    /// answer it otherwise: the emitter's task ends with the batch, or the batch's source branch
    /// retired.
    fn fail_owed(&self, reason: &str) {
        for (row, acks) in self.batch.acks.iter().enumerate() {
            if BufferedRow::owes(&self.rows, row) {
                acks.no_ack(reason);
            }
        }
    }

    /// Resolves `row` as delivered. A row resolves once, so delivering it again changes nothing
    /// and never resolves its acknowledgement a second time.
    pub(super) fn mark_delivered(
        &mut self,
        row: usize,
        acknowledgements: DeliveredAcknowledgements,
    ) -> EmitterRuntimeResult<()> {
        let row_count = self.rows.len();
        let state = self.rows.get_mut(row).ok_or_else(|| {
            Report::new(EmitterRuntimeError::DeliveryRowOutOfBounds { row, row_count })
        })?;
        if state.is_resolved() {
            return Ok(());
        }
        let ack_rows = self.batch.acks.len();
        let acks = self.batch.acks.get(row).ok_or_else(|| {
            Report::new(EmitterRuntimeError::AcknowledgementRowOutOfBounds {
                row,
                row_count: ack_rows,
            })
        })?;
        match acknowledgements {
            DeliveredAcknowledgements::Host => {
                acks.ack_success();
                *state = BufferedRow::Delivered;
                self.holding.resolve_row();
            }
            DeliveredAcknowledgements::Connector => {
                *state = BufferedRow::Staged;
                self.holding.stage_row();
            }
        }
        Ok(())
    }

    /// Resolves `row` as rejected. A row resolves once, so rejecting a row already resolved
    /// changes nothing, and a delivered row stays delivered.
    fn mark_rejected(&mut self, row: usize) -> EmitterRuntimeResult<bool> {
        let row_count = self.rows.len();
        let state = self.rows.get_mut(row).ok_or_else(|| {
            Report::new(EmitterRuntimeError::RejectionRowOutOfBounds { row, row_count })
        })?;
        if state.is_resolved() {
            return Ok(false);
        }
        *state = BufferedRow::Rejected;
        self.holding.resolve_row();
        Ok(true)
    }

    /// Records that a retained batch payload, HTTP request or prepared row request carries `row`,
    /// which only the emitter's answer for it resolves from now on.
    pub(super) fn mark_prepared(&mut self, row: usize) -> EmitterRuntimeResult<()> {
        let row_count = self.rows.len();
        let state = self.rows.get_mut(row).ok_or_else(|| {
            Report::new(EmitterRuntimeError::PreparedRowOutOfBounds { row, row_count })
        })?;
        if *state != BufferedRow::Pending {
            return Err(Report::new(EmitterRuntimeError::RowAlreadyPrepared { row }));
        }
        *state = BufferedRow::Prepared;
        Ok(())
    }

    /// Returns a row whose payload the emitter definitively rejected to the rows still pending, until
    /// its own message error is delivered.
    ///
    /// No payload carries the row any more, so a delivery the emitter's stop deadline cuts short
    /// leaves it for the next attempt to prepare again rather than for a payload that is gone.
    pub(super) fn release_prepared(&mut self, row: usize) -> EmitterRuntimeResult<()> {
        let row_count = self.rows.len();
        let state = self.rows.get_mut(row).ok_or_else(|| {
            Report::new(EmitterRuntimeError::RejectionRowOutOfBounds { row, row_count })
        })?;
        if *state == BufferedRow::Prepared {
            *state = BufferedRow::Pending;
        }
        Ok(())
    }

    pub(super) async fn mark_rejected_after_delivery(
        &mut self,
        row: usize,
        delivery: impl std::future::Future<Output = ()>,
    ) -> EmitterRuntimeResult<bool> {
        delivery.await;
        self.mark_rejected(row)
    }

    /// Every unresolved row in row order, as batch packing reads them: a pending row it may pack,
    /// or a row a retained payload carries, which a payload packed now must not span.
    pub(super) fn rows_to_pack(&self) -> Vec<RowToPack> {
        let mut rows = Vec::with_capacity(self.rows.len());
        for (row, state) in self.rows.iter().enumerate() {
            match state {
                BufferedRow::Pending => rows.push(RowToPack::Pending(row)),
                BufferedRow::Prepared => rows.push(RowToPack::Retained),
                BufferedRow::Delivered | BufferedRow::Staged | BufferedRow::Rejected => {}
            }
        }
        rows
    }

    /// The rows no attempt has prepared yet and nothing has resolved.
    pub(super) fn pending_record_rows(&self) -> Vec<usize> {
        let mut pending = Vec::with_capacity(self.rows.len());
        for (row, state) in self.rows.iter().enumerate() {
            if *state == BufferedRow::Pending {
                pending.push(row);
            }
        }
        pending
    }

    /// The acknowledgements of `rows`, for an emitter that takes them with the write.
    pub(super) fn acks_for_rows(&self, rows: &[usize]) -> AckSet {
        AckSet::merged(
            rows.iter()
                .filter_map(|row| self.batch.acks.get(*row).cloned()),
        )
    }
}

/// One unresolved row of a buffered batch, as batch packing reads it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RowToPack {
    /// A row no payload carries yet, by its index in the batch.
    Pending(usize),
    /// A row a retained payload carries.
    Retained,
}

/// Who resolves the acknowledgements of the rows one write delivered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DeliveredAcknowledgements {
    /// The host resolves them as the write returns.
    Host,
    /// The emitter took them with the rows and resolves them when its own commit succeeds.
    Connector,
}

pub(in crate::runtime) struct PublishReport {
    pub(super) messages: u64,
    pub(super) bytes: u64,
    pub(super) domain_timestamp: Timestamp,
}

impl PublishReport {
    pub(super) fn flushed(messages: u64, bytes: u64, domain_timestamp: Timestamp) -> Self {
        Self {
            messages,
            bytes,
            domain_timestamp,
        }
    }

    fn merge(self, other: Self) -> Self {
        Self {
            messages: self
                .messages
                .checked_add(other.messages)
                .assured("both counts total messages this node already published"),
            bytes: self.bytes.checked_add(other.bytes).assured(BYTES_IN_MEMORY),
            domain_timestamp: self.domain_timestamp.max(other.domain_timestamp),
        }
    }

    pub(super) fn merge_optional(left: Option<Self>, right: Option<Self>) -> Option<Self> {
        match (left, right) {
            (Some(left), Some(right)) => Some(left.merge(right)),
            (Some(report), None) | (None, Some(report)) => Some(report),
            (None, None) => None,
        }
    }
}

/// The emitter's own buffer of published batches and the cadence deadline that releases them.
///
/// The cadence is the emitter's explicit `FLUSH EACH` or `FLUSH IMMEDIATE` policy and nothing
/// else. Retry backoff and acknowledgement keepalive are owned by [`EmitterRetrySchedule`], so a
/// failed publish attempt leaves this buffer's pending batches, acknowledgements and cadence
/// deadline exactly as they were.
///
/// The emitter keeps cadence, ACK accounting and its four payload shapes beside the shared
/// host that retains pending work across attempts.
pub(super) struct EmitterBatchBuffer {
    flush_policy: Option<RuntimeFlushPolicy>,
    host: InternalBatchHost<EmitterBatchRole>,
    pending_messages: u64,
    pending_bytes: u64,
    /// The bytes the pending batches keep for their error routes, which the flush policy's
    /// `MAX BATCH SIZE` bounds apart from `pending_bytes`.
    retained_bytes: u64,
    cadence: BranchBufferTimer,
    buffered_messages: Arc<EmitterBufferedMessages>,
    observations: Option<EmitterWork>,
    /// The node's line for emitters, resolved when the buffer was opened.
    held: super::held_batches::HeldBatchLine,
}

/// A buffer that reports to no node's held memory, for a test that builds one on its own.
#[cfg(test)]
impl Default for EmitterBatchBuffer {
    fn default() -> Self {
        Self {
            flush_policy: None,
            host: InternalBatchHost::default(),
            pending_messages: 0,
            pending_bytes: 0,
            retained_bytes: 0,
            cadence: BranchBufferTimer::default(),
            buffered_messages: Arc::default(),
            observations: None,
            held: super::held_batches::HeldBatchLine::detached(
                nervix_models::HeldMemoryHolder::Emitters,
            ),
        }
    }
}

/// The emitter supplies ACK-bearing carriers and its existing four payload shapes.
pub(super) struct EmitterBatchRole;

impl BatchRole for EmitterBatchRole {
    type Group = BatchEnvelope;
    type Carrier = EmitterPublishBatch;
    type Payloads = EmitterPreparedPayloads;
}

/// One emitter writes through one adapter, so at most one store holds prepared payloads.
#[derive(Default)]
pub(super) struct EmitterPreparedPayloads {
    records: PreparedPayloads<EncodedPayload>,
    client: PreparedPayloads<ClientPayload>,
    http: PreparedPayloads<PreparedHttpRequest>,
    row_requests: RowRequestStore,
}

impl EmitterPreparedPayloads {
    fn observed(context: &EmitterConnectorContext) -> Self {
        let held = context
            .runtime
            .executor()
            .held_memory()
            .line(nervix_models::HeldMemoryHolder::Emitters);
        Self {
            records: PreparedPayloads::observed(&context.interactions).held_in(&held),
            client: PreparedPayloads::observed(&context.interactions).held_in(&held),
            http: PreparedPayloads::observed(&context.interactions).held_in(&held),
            row_requests: RowRequestStore::observed(context).held_in(&held),
        }
    }

    fn clear(&mut self) {
        self.records.clear();
        self.client.clear();
        self.http.clear();
        self.row_requests.clear();
    }
}

impl RetainedBatchPayloads for EmitterPreparedPayloads {
    fn spread_over_members(&self, taken: &mut [bool]) -> bool {
        let mut spread = self.records.spread_over_members(taken);
        spread |= self.client.spread_over_members(taken);
        spread |= self.http.spread_over_members(taken);
        spread |= self.row_requests.spread_over_members(taken);
        spread
    }

    async fn remap_batches(&mut self, positions: &[Option<usize>]) {
        self.records.remap_batches(positions).await;
        self.client.remap_batches(positions).await;
        self.http.remap_batches(positions).await;
        self.row_requests.remap_batches(positions).await;
    }
}

/// What one flush hands the emitter's connector: the buffered batches, and the batch payloads, HTTP
/// requests or row requests earlier attempts prepared from their rows and retained.
pub(super) struct EmitterPublication<'a> {
    pub(super) batches: &'a mut [EmitterPublishBatch],
    pub(super) payloads: &'a mut PreparedPayloads<EncodedPayload>,
    pub(super) client_payloads: &'a mut PreparedPayloads<ClientPayload>,
    pub(super) requests: &'a mut PreparedPayloads<PreparedHttpRequest>,
    pub(super) row_requests: &'a mut RowRequestStore,
}

impl EmitterBatchBuffer {
    pub(super) fn new(
        context: &EmitterConnectorContext,
        flush_policy: &FlushPolicy,
        buffered_messages: Arc<EmitterBufferedMessages>,
    ) -> Self {
        Self {
            flush_policy: context.parse_flush_policy(flush_policy),
            host: InternalBatchHost::new(EmitterPreparedPayloads::observed(context)),
            pending_messages: 0,
            pending_bytes: 0,
            retained_bytes: 0,
            cadence: BranchBufferTimer::default(),
            buffered_messages,
            observations: Some(context.interactions.work()),
            held: super::held_batches::HeldBatchLine::of(
                context.runtime.executor(),
                nervix_models::HeldMemoryHolder::Emitters,
            ),
        }
    }

    fn update_buffered_messages(&mut self) {
        self.buffered_messages
            .set_buffered(self.pending_messages.arch_into());
        if let Some(work) = &mut self.observations {
            work.set(EmitterWorkKind::Buffered, self.pending_messages);
        }
    }

    /// Publishes what an emitter that commits separately still holds, which a drain and a stop read
    /// together with this buffer's own pending batches.
    pub(super) fn report_staged_messages(&mut self, messages: u64) {
        self.buffered_messages.set_staged(messages.arch_into());
        if let Some(work) = &mut self.observations {
            work.set(EmitterWorkKind::Staged, messages);
        }
    }

    /// Counts only rows still owned by a publish, without allocating a resolution bitmap.
    pub(super) fn unresolved_messages(&self) -> u64 {
        let mut messages = 0;
        for batch in &self.host.pending {
            messages += batch.unresolved_messages();
        }
        messages
    }

    pub(super) fn reconfigure(
        &mut self,
        context: &EmitterConnectorContext,
        flush_policy: &FlushPolicy,
    ) -> EmitterRuntimeResult<()> {
        self.flush_policy = context.parse_flush_policy(flush_policy);
        self.cadence.clear();
        if self.host.pending.is_empty() {
            return Ok(());
        }
        let Some(flush_policy) = self.flush_policy else {
            return Ok(());
        };
        self.arm_cadence(context, flush_policy)
    }

    /// Starts the cadence for a buffer that just stopped being empty.
    ///
    /// An armed cadence is left alone, so a later batch joining the same buffer neither brings the
    /// deadline forward nor pays for a clock read.
    fn arm_cadence(
        &mut self,
        context: &EmitterConnectorContext,
        flush_policy: RuntimeFlushPolicy,
    ) -> EmitterRuntimeResult<()> {
        if self.cadence.is_armed() {
            return Ok(());
        }
        let snapshot = context.execution_snapshot()?;
        self.cadence
            .arm_flush(flush_policy, &context.clock, &snapshot)
            .change_context(EmitterRuntimeError::FlushTiming)
    }

    pub(super) fn is_empty(&self) -> bool {
        self.host.pending.is_empty()
    }

    pub(super) fn publication_mut(&mut self) -> EmitterPublication<'_> {
        EmitterPublication {
            batches: self.host.pending.as_mut_slice(),
            payloads: &mut self.host.payloads.records,
            client_payloads: &mut self.host.payloads.client,
            requests: &mut self.host.payloads.http,
            row_requests: &mut self.host.payloads.row_requests,
        }
    }

    #[cfg(test)]
    pub(super) fn pending(&self) -> &[EmitterPublishBatch] {
        self.host.pending.as_slice()
    }

    #[cfg(test)]
    pub(super) fn set_flush_policy(&mut self, flush_policy: RuntimeFlushPolicy) {
        self.flush_policy = Some(flush_policy);
    }

    /// An empty buffer flushing on `flush_policy` that reports what it holds to
    /// `buffered_messages`, as the node's drain reads it.
    #[cfg(all(test, feature = "shuttle"))]
    pub(super) fn reporting_to(
        buffered_messages: Arc<EmitterBufferedMessages>,
        flush_policy: RuntimeFlushPolicy,
    ) -> Self {
        Self {
            flush_policy: Some(flush_policy),
            host: InternalBatchHost::default(),
            pending_messages: 0,
            pending_bytes: 0,
            retained_bytes: 0,
            cadence: BranchBufferTimer::default(),
            buffered_messages,
            observations: None,
            held: super::held_batches::HeldBatchLine::detached(
                nervix_models::HeldMemoryHolder::Emitters,
            ),
        }
    }

    pub(super) fn deadline(&self) -> Option<BranchBufferDeadline> {
        self.cadence.deadline()
    }

    pub(super) fn push(
        &mut self,
        context: &EmitterConnectorContext,
        batch: EmitterPublishBatch,
    ) -> EmitterRuntimeResult<bool> {
        let Some(flush_policy) = self.flush_policy else {
            return Err(Report::new(EmitterRuntimeError::FlushPolicyNotInitialized));
        };
        self.retain(batch);
        self.arm_cadence(context, flush_policy)?;
        // What the batches keep for their error routes has an allowance of its own, so a buffer
        // holds at most about twice the bound, and batching changes only where the kept rows
        // outweigh the records the emitter publishes.
        Ok(flush_policy.size_boundary_reached(self.pending_bytes)
            || flush_policy.size_boundary_reached(self.retained_bytes))
    }

    /// Retains a batch whose release the caller already owns.
    ///
    /// A drain publishes everything the emitter holds, and a batch put back after a failed
    /// transfer is released by the retry that failure schedules. Neither needs a cadence deadline,
    /// and leaving the clock out keeps both paths working for a domain that has already
    /// uninstalled it.
    pub(super) fn retain_without_cadence(
        &mut self,
        batch: EmitterPublishBatch,
    ) -> EmitterRuntimeResult<()> {
        if self.flush_policy.is_none() {
            return Err(Report::new(EmitterRuntimeError::FlushPolicyNotInitialized));
        }
        self.retain(batch);
        Ok(())
    }

    fn retain(&mut self, mut batch: EmitterPublishBatch) {
        self.buffered_messages
            .add_unresolved(batch.unresolved_messages().arch_into());
        batch.holding = HoldingCounts(Some(self.buffered_messages.clone()));
        // A route's output is new here; the buffer claims it, and counts what the batch carries
        // until the batch leaves the buffer, whatever way it leaves.
        batch.held = BufferHeld {
            _held: Some(self.held.hold(&mut batch.batch)),
        };
        self.pending_messages = self
            .pending_messages
            .checked_add(batch.message_count())
            .assured("both counts total messages this emitter already holds in memory");
        self.pending_bytes = self
            .pending_bytes
            .checked_add(batch.estimated_bytes())
            .assured("both counts estimate bytes of batches this node already holds in memory");
        self.retained_bytes = self
            .retained_bytes
            .checked_add(batch.retained_bytes())
            .assured("both counts estimate bytes of batches this node already holds in memory");
        self.host.pending.push(batch);
        self.update_buffered_messages();
    }

    fn is_due(&self, context: &EmitterConnectorContext) -> EmitterRuntimeResult<bool> {
        let snapshot = context.execution_snapshot()?;
        self.cadence
            .is_due(&context.clock, &snapshot)
            .change_context(EmitterRuntimeError::FlushTiming)
    }

    pub(super) fn should_flush(
        &self,
        context: &EmitterConnectorContext,
        force: bool,
    ) -> EmitterRuntimeResult<bool> {
        if self.host.pending.is_empty() {
            return Ok(false);
        }
        if force {
            return Ok(true);
        }
        self.is_due(context)
    }

    pub(super) fn pending_acks(&self) -> AckSet {
        AckSet::merged(
            self.host
                .pending
                .iter()
                .map(EmitterPublishBatch::merged_acks),
        )
    }

    /// Releases every row the buffer holds unresolved as done, as the drop that destroys the
    /// emitter does, and answers how many they were. The buffer holds nothing afterwards.
    pub(super) fn release_as_done(&mut self) -> u64 {
        let mut released = 0_u64;
        for batch in self.drain_pending() {
            released = released
                .checked_add(batch.release_unresolved_as_done())
                .assured("the rows one emitter buffers are fewer than u64::MAX");
        }
        released
    }

    /// Takes every batch back, together with the rows the retained payloads and requests carry,
    /// which are still unresolved in the batches returned.
    pub(super) fn drain_pending(&mut self) -> Vec<EmitterPublishBatch> {
        let mut pending = std::mem::take(&mut self.host.pending);
        for batch in &mut pending {
            batch.holding = HoldingCounts::default();
        }
        self.buffered_messages.remove_every_unresolved();
        self.host.payloads.clear();
        self.pending_messages = 0;
        self.pending_bytes = 0;
        self.retained_bytes = 0;
        self.cadence.clear();
        self.update_buffered_messages();
        pending
    }

    pub(super) fn clear(&mut self) {
        self.host.pending.clear();
        self.buffered_messages.remove_every_unresolved();
        self.host.payloads.clear();
        self.pending_messages = 0;
        self.pending_bytes = 0;
        self.retained_bytes = 0;
        self.cadence.clear();
        self.update_buffered_messages();
    }

    /// Ends only the named source branches. Stable in-place compaction keeps carrier order and
    /// remaps every prepared store before publishing the reduced buffer depth. The task owns
    /// this operation exclusively; yielding between carriers lets terminal teardown cancel it.
    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "the task supplies a synchronous observer of rows already \
                                   delivered; local observer bodies retain their \
                                   recurring-execution checks")
    )]
    pub(super) async fn retire_branches(
        &mut self,
        retired: &EmitterBranchRetirements,
        observe_sent: &mut impl FnMut(&PublishReport),
    ) {
        if retired.is_empty() {
            return;
        }
        let Some(first) = self
            .host
            .pending
            .iter()
            .position(|batch| retired.contains(batch.source_relay(), &batch.relay_batch().key))
        else {
            return;
        };
        let Self {
            flush_policy: _,
            host,
            pending_messages,
            pending_bytes,
            retained_bytes,
            cadence,
            buffered_messages,
            observations,
            held: _,
        } = self;
        let InternalBatchHost { pending, payloads } = host;
        let mut positions = (0..first).map(Some).collect::<Vec<_>>();
        positions.reserve(
            pending
                .len()
                .checked_sub(first)
                .verified("first is an index returned by this pending sequence"),
        );
        let mut next = first;
        for index in first..pending.len() {
            nervix_primitives::task::consume_budget().await;
            let batch = &pending[index];
            if retired.contains(batch.source_relay(), &batch.relay_batch().key) {
                if let Some(report) = batch.delivered_report() {
                    observe_sent(&report);
                }
                batch.fail_owed("emitter source branch retired");
                buffered_messages.remove_unresolved(batch.unresolved_messages().arch_into());
                *pending_messages = pending_messages
                    .checked_sub(batch.message_count())
                    .assured("retired messages were included when their batch entered this buffer");
                *pending_bytes = pending_bytes
                    .checked_sub(batch.estimated_bytes())
                    .assured("retired bytes were included when their batch entered this buffer");
                *retained_bytes = retained_bytes
                    .checked_sub(batch.retained_bytes())
                    .assured("retired bytes were included when their batch entered this buffer");
                positions.push(None);
            } else {
                positions.push(Some(next));
                pending.swap(index, next);
                next = next
                    .checked_add(1)
                    .assured("surviving carriers fit in the buffer already allocated");
            }
        }
        pending.truncate(next);
        payloads.remap_batches(&positions).await;
        if pending.is_empty() {
            cadence.clear();
        }
        buffered_messages.set_buffered((*pending_messages).arch_into());
        if let Some(work) = observations {
            work.set(EmitterWorkKind::Buffered, *pending_messages);
        }
    }

    /// Moves from `retired` into `kept` every branch this buffer still holds an unresolved row of:
    /// the emitter holds that branch's work, so the branch stays.
    pub(super) fn keep_branches_with_held_work(
        &self,
        retired: &mut EmitterBranchRetirements,
        kept: &mut EmitterBranchRetirements,
    ) {
        for batch in &self.host.pending {
            if batch.unresolved_messages() == 0 {
                continue;
            }
            let key = &batch.relay_batch().key;
            if retired.remove(batch.source_relay(), key)
                && let Some(key) = key
            {
                kept.insert(batch.source_relay().clone(), [key.clone()]);
            }
        }
    }

    pub(super) fn start_give_up_clocks(&mut self, clock: GiveUpClock) {
        self.host.start_give_up_clocks(clock);
    }

    pub(super) fn exclude_client_wait(&mut self, waited: Duration) {
        if !waited.is_zero() {
            self.host.exclude_client_wait(waited);
        }
    }

    pub(super) fn next_give_up(&self) -> Option<PhysicalDeadline> {
        self.host.next_give_up()
    }

    /// Removes expired carriers with all the work they share, returning their unresolved rows
    /// to the emitter's outcome boundary.
    pub(super) async fn take_given_up(
        &mut self,
        now: PhysicalDeadline,
    ) -> Vec<EmitterPublishBatch> {
        let Self {
            host,
            pending_messages,
            pending_bytes,
            retained_bytes,
            cadence,
            buffered_messages,
            observations,
            ..
        } = self;
        let given_up = host
            .take_given_up(now, |batch| {
                buffered_messages.remove_unresolved(batch.unresolved_messages().arch_into());
                batch.holding = HoldingCounts::default();
                *pending_messages = pending_messages
                    .checked_sub(batch.message_count())
                    .assured("given-up messages were counted when their batch entered this buffer");
                *pending_bytes = pending_bytes
                    .checked_sub(batch.estimated_bytes())
                    .assured("given-up bytes were counted when their batch entered this buffer");
                *retained_bytes = retained_bytes
                    .checked_sub(batch.retained_bytes())
                    .assured("given-up bytes were counted when their batch entered this buffer");
            })
            .await;
        let Some(given_up) = given_up else {
            return Vec::new();
        };
        if host.pending.is_empty() {
            cadence.clear();
        }
        buffered_messages.set_buffered((*pending_messages).arch_into());
        if let Some(work) = observations {
            work.set(EmitterWorkKind::Buffered, *pending_messages);
        }
        given_up
    }

    /// What a flush that just completed published: every row its emitter delivered while this buffer
    /// held it, over every attempt the flush took, each counted once, and the payload bytes they
    /// carry. Absent when the emitter delivered none of them.
    pub(super) fn delivered_report(&self) -> Option<PublishReport> {
        let mut report = None;
        for batch in &self.host.pending {
            report = PublishReport::merge_optional(report, batch.delivered_report());
        }
        report
    }
}

impl Drop for EmitterBatchBuffer {
    /// The buffer lives as long as its emitter task, so dropping it ends what the task held: it
    /// fails every acknowledgement its buffered batches still owe. A row already answered keeps its
    /// answer, and the connector that staged a row ends with the same task and rejects what it
    /// staged and has not committed.
    fn drop(&mut self) {
        for batch in &self.host.pending {
            batch.fail_owed("emitter dropped buffered batch");
        }
        self.buffered_messages.clear();
    }
}

#[cfg(test)]
#[path = "emitter_buffer_tests.rs"]
mod tests;
