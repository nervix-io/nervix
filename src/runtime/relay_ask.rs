//! One question to another node whether it takes some rows of a relay batch, prepared whole.
//!
//! Layer: data plane.
//!
//! - **Owns.** Everything that one ask holds until its receiver decided it, the order in which the
//!   ask takes it, and that it goes back whole: the places its answers come back to, its turn
//!   towards the receiver, and the relay memory of its records, its encoded batch and its encoded
//!   request. How a batch is described on its way between nodes, which is the same on its way to the
//!   relay's owner and to the relay's readers. The encoded batch that asks of one batch share.
//! - **Depends on.** The registry of remote acknowledgements, the transport's turns and its encoded
//!   asks, the writer of relay bodies, execution admission, and the part of the relay that the batch
//!   belongs to.
//! - **Must not know.** What the receiver answered, how many rows it takes at once, when a delivery
//!   asks again, or what becomes of rows that nobody took.
//!
//! An ask takes relay memory in one charge, as the last thing it waits for, and holds none while it
//! waits. Whoever holds relay memory for a delivery therefore waits only for the receiver's streams
//! and its answer, and never for memory, a place or a turn that another delivery holds.
//!
//! The charge at the head of the line for relay memory takes every byte that comes back until it has
//! them all, and work behind it may have to finish first before it gives back what it holds. So an
//! ask for several rows waits there for no more than comes back without such work. It takes a larger
//! charge only when the node has the room at once, and otherwise its rows go in smaller parts.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "every batch that goes to another node is asked for at least once"
    )
)]

use std::mem::size_of;

use arrow_buffer::BooleanBuffer;
use error_stack::ResultExt as _;
use nervix_execution::{
    AdmissionError, Attempt, Cancellation, ChargeBeside, CpuForm, CpuSemaphore, GrownBeside,
    HeldLine, MemoryClass, Reservation,
};
use nervix_interconnect::{
    RelayAsk, RelayAskWriter, RelayDelivery, RelayMetadata, RelayPayloadBranch, RelayPayloadRoute,
    RelayTurn, TransportError,
};
use nervix_models::{RemoteAckTiming, RemoteRuntimeRecordMetadata};
use nervix_primitives::sync::{Mutex, MutexGuard, StdWeak, blocking::OnceLock};
use nervix_recovery::Discarded as _;

use super::{
    relay_part::RelayPart,
    remote_ack_owner::{RecordsReturn, ReservedPosition},
    remote_dispatch::{RelayAdmissionUpdate, RemoteDispatchError},
    *,
};
use crate::runtime_schema::{ArrowBodyError, RelayBodyWriter, batch_payload_bytes};

/// One batch on its way to one other node.
#[derive(Clone, Copy)]
pub(super) struct OutboundBatch<'a> {
    pub(super) domain: &'a DomainName,
    pub(super) relay: &'a RelayName,
    /// The part of this node that the batch belongs to.
    pub(super) part: &'a RelayPart,
    pub(super) records: &'a RelayRecordBatch,
    pub(super) route: &'a RelayPayloadRoute,
    pub(super) shares: OutboundShares<'a>,
    /// What the batch's deliveries to several nodes share.
    pub(super) body: &'a SharedRelayBody,
    /// The policy the delivery captured as it started.
    pub(super) timing: RemoteAckTiming,
}

/// Who waits for an answer to the rows of a batch, and what stands for that in this node's registry
/// while a receiver has the rows.
#[derive(Clone, Copy)]
pub(super) enum OutboundShares<'a> {
    /// The batch's own shares. The receiver's answer resolves them.
    Own(&'a [AckSet]),
    /// One further share of each row. The batch's sender keeps the batch's own.
    Forwarded(&'a [AckSet]),
    /// Nobody waits for an answer.
    Unanswered,
}

/// The rows of a batch that one ask names.
pub(super) struct AskedRows {
    /// The first of them in the batch.
    first: usize,
    rows: Arc<RuntimeRecordBatch>,
    /// What the rows take once they are decoded.
    decoded_bytes: u64,
    /// Whether these are all rows of the batch, whose encoded form its deliveries share.
    whole: bool,
}

/// What the deliveries of one batch share while they take its rows whole.
///
/// The encoded batch lives as long as an ask has it, so deliveries that overlap carry one
/// allocation. A delivery that asks after the others ended encodes the batch again: a batch that
/// waits in the queue of a slow node holds its rows there and nothing beside them.
#[derive(Debug)]
pub(super) struct SharedRelayBody {
    /// An ask that is being prepared holds this, so the next one finds what it wrote.
    encoded: Mutex<StdWeak<ChargedBytes>>,
    decoded_bytes: OnceLock<u64>,
}

/// An ask that can be sent, with everything that is its own until its receiver decided it.
#[must_use = "a prepared ask holds its receiver's turn and relay memory"]
pub(super) struct PreparedAsk {
    ask: RelayAsk,
    /// Keeps the encoded batch where the batch's other deliveries find it.
    body: StdArc<ChargedBytes>,
    _turn: RelayTurn,
    undecided: UndecidedAsk,
}

/// What an ask keeps on this node once its receiver has the rows, until the receiver decided it.
#[must_use = "an undecided ask ends with its receiver's decision"]
pub(super) struct UndecidedAsk {
    /// `None` when nobody waits for an answer to the rows.
    pub(super) records: Option<WaitingRecords>,
    pub(super) admission: PendingAdmission,
}

/// The records of an ask's rows, which wait in this node's registry for the receiver's answers.
///
/// They are the ask's until its receiver decided it. An ask that ends without a decision, as its
/// delivery is dropped in the middle of it, answers them as not processed.
pub(super) struct WaitingRecords {
    registry: Arc<RemoteDispatchRegistry>,
    /// The identities of the ask's rows, in their order. A row nobody waits for holds nothing under
    /// its own.
    rows: std::ops::Range<u64>,
    /// Whether the records hold shares beside the batch's own.
    forwarded: bool,
    decided: bool,
}

/// Where the receiver's decision about an ask arrives, for as long as somebody waits for it.
pub(super) struct PendingAdmission {
    registry: Arc<RemoteDispatchRegistry>,
    id: u64,
    updates: watch::Receiver<RelayAdmissionUpdate>,
}

/// The relay memory an ask takes while it is written, by what takes it.
#[derive(Debug, Clone, Copy)]
struct AskNeed {
    /// The description of the rows before it is encoded.
    description: u64,
    /// The encoded request.
    request: u64,
    /// The encoded batch, unless another ask has it already.
    body: u64,
}

/// An ask before it is written.
struct AskContent {
    /// The description of the batch. Its rows are described only while an attempt writes them.
    described: RelayMetadata,
    parts: AskParts,
}

/// What an ask is written from, beside its description.
struct AskParts {
    /// This node, whose limits the encoded batch and the request keep to.
    asking: ClusterNodeName,
    target: ClusterNodeName,
    delivery: RelayDelivery,
    rows: Arc<RuntimeRecordBatch>,
    described_rows: RowDescriptions,
    /// The encoded batch, if another ask of it still has it by the time this one is written.
    encoded: StdWeak<ChargedBytes>,
    bodies: RelayBodyWriter,
    requests: RelayAskWriter,
    /// The node's line for deliveries between nodes, in which an encoded batch shows.
    held: HeldLine,
    need: AskNeed,
}

/// What an ask says about each of its rows.
struct RowDescriptions {
    watermarks: RecordMetadataColumns,
    /// `None` when nobody waits for an answer to the rows.
    answers: Option<AwaitedAnswers>,
}

/// Which rows of an ask wait for an answer, and where the answers go.
struct AwaitedAnswers {
    /// The identity of the ask's first row. The others follow it in their order.
    first: u64,
    /// One bit for each row.
    waiting: BooleanBuffer,
    registrar: ClusterNodeIdentity,
}

/// Rows whose answers somebody waits for.
#[derive(Clone, Copy)]
struct AnsweredRows<'a> {
    /// The share of each row.
    shares: &'a [AckSet],
    /// Whether the registry holds a further share of each row, because the batch's sender keeps the
    /// batch's own.
    forwarded: bool,
}

/// The place in which the records of an ask's rows are going to wait.
struct RecordsPlace<'a> {
    rows: AnsweredRows<'a>,
    position: ReservedPosition<'a>,
    /// The relay memory the records take.
    bytes: u64,
}

/// A written ask.
struct WrittenAsk {
    ask: RelayAsk,
    body: StdArc<ChargedBytes>,
}

impl<'a> OutboundShares<'a> {
    /// The rows `rows` of the batch with what waits for their answers, unless nobody does.
    fn answered(self, rows: std::ops::Range<usize>) -> Option<AnsweredRows<'a>> {
        match self {
            Self::Own(shares) => Some(AnsweredRows {
                shares: &shares[rows],
                forwarded: false,
            }),
            Self::Forwarded(shares) => Some(AnsweredRows {
                shares: &shares[rows],
                forwarded: true,
            }),
            Self::Unanswered => None,
        }
    }
}

impl OutboundBatch<'_> {
    /// Describes the rows `asked` to their receiver, which sends its decision about them to
    /// `admission`. What the description says about each row is added as the ask is written.
    fn described(&self, asked: &AskedRows, admission: RemoteAckRegistration) -> RelayMetadata {
        let first: u64 = asked.first.arch_into();
        let route = self
            .route
            .at_offset(first)
            .verified("the relay gave every row of the batch its position");
        RelayMetadata {
            ack_timing: self.timing,
            decoded_bytes: asked.decoded_bytes,
            route,
            domain: self.domain.clone(),
            relay: self.relay.clone(),
            unit: self.part.unit().unit(),
            branch: RelayPayloadBranch::new(
                BranchKey::to_remote_key(&self.records.key),
                self.part.incarnation(),
            ),
            metadata: Vec::new(),
            acks: Vec::new(),
            admission: Some(admission),
        }
    }

    /// The payload that the receiver of an ask for every row rebuilds from it and from `body`. The
    /// receiver's decision goes to `admission`, and the answer to the first row to `first_answer`,
    /// whose identity the other rows' follow.
    #[cfg(test)]
    pub(super) fn payload_for_test(
        &self,
        delivery: RelayDelivery,
        first_answer: RemoteAckRegistration,
        admission: RemoteAckRegistration,
        body: ChargedBytes,
    ) -> RelayPayload {
        let asked = AskedRows::of(self, 0, self.records.batch.batch().num_rows());
        let answers = self.shares.answered(asked.range()).map(|rows| {
            AwaitedAnswers::of(rows.shares, first_answer.ack_id, first_answer.registrar)
        });
        let mut described = self.described(&asked, admission);
        RowDescriptions::of(self, &asked, answers).add_to(&mut described);
        described.into_payload(delivery, body)
    }
}

impl RecordsPlace<'_> {
    /// Stores the records of the rows, whose answers `receiver` sends, under the charge `memory`
    /// that was taken for them.
    fn store(
        self,
        registry: &Arc<RemoteDispatchRegistry>,
        receiver: &ClusterNodeName,
        memory: Reservation,
        timing: RemoteAckTiming,
    ) -> error_stack::Result<WaitingRecords, RemoteDispatchError> {
        let Self { rows, position, .. } = self;
        let AnsweredRows { shares, forwarded } = rows;
        let identities = position.id()..position.row_id(shares.len());
        if forwarded {
            let shares = shares.iter().map(AckSet::attached);
            position.store_records(receiver, shares, memory, timing, Instant::now)?;
        } else {
            let shares = shares.iter().cloned();
            position.store_records(receiver, shares, memory, timing, Instant::now)?;
        }
        Ok(WaitingRecords {
            registry: registry.clone(),
            rows: identities,
            forwarded,
            decided: false,
        })
    }
}

impl AskedRows {
    /// The `count` rows of `batch` from `first` on.
    pub(super) fn of(batch: &OutboundBatch<'_>, first: usize, count: usize) -> Self {
        let all = &batch.records.batch;
        if count == all.batch().num_rows() {
            return Self {
                first,
                rows: all.clone(),
                decoded_bytes: batch.body.decoded_bytes(all),
                whole: true,
            };
        }
        let rows = all
            .slice(first, count)
            .verified("the caller names rows of this batch");
        let decoded_bytes = batch_payload_bytes(rows.batch());
        Self {
            first,
            rows: Arc::new(rows),
            decoded_bytes,
            whole: false,
        }
    }

    /// What the rows take once they are decoded.
    pub(super) fn decoded_bytes(&self) -> u64 {
        self.decoded_bytes
    }

    pub(super) fn count(&self) -> usize {
        self.rows.batch().num_rows()
    }

    fn range(&self) -> std::ops::Range<usize> {
        let end = self
            .first
            .checked_add(self.count())
            .verified("the rows were taken from their batch");
        self.first..end
    }
}

impl Default for SharedRelayBody {
    fn default() -> Self {
        Self {
            encoded: Mutex::new(StdWeak::new()),
            decoded_bytes: OnceLock::new(),
        }
    }
}

impl SharedRelayBody {
    /// What all rows of `batch`, the batch this belongs to, take once they are decoded. The first
    /// delivery measures it for all of them.
    fn decoded_bytes(&self, batch: &RuntimeRecordBatch) -> u64 {
        if let Some(bytes) = self.decoded_bytes.get() {
            return *bytes;
        }
        let bytes = batch_payload_bytes(batch.batch());
        self.decoded_bytes
            .set(bytes)
            .discarded("another delivery of the batch measured the same rows at the same time");
        bytes
    }

    /// The encoded batch as the last ask left it, for the ask that is prepared next.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            bounded,
            reason = "deliveries of one batch that overlap encode it once",
            key = "one batch on its way to other nodes",
            bound = "the admission bound of the delivery that prepares its ask, which writes the \
                     batch once and then lets go"
        )
    )]
    async fn for_next_ask(&self) -> MutexGuard<'_, StdWeak<ChargedBytes>> {
        self.encoded.lock().await
    }
}

impl AskNeed {
    /// Everything the ask takes at once, when another ask `has_body` or when this one writes it.
    fn charge(self, has_body: bool) -> u64 {
        let written = if has_body { 0 } else { self.body };
        self.description
            .checked_add(self.request)
            .and_then(|described| described.checked_add(written))
            .assured("the description and the encoded form of one batch in memory fit in u64")
    }
}

impl RowDescriptions {
    fn of(batch: &OutboundBatch<'_>, asked: &AskedRows, answers: Option<AwaitedAnswers>) -> Self {
        Self {
            watermarks: batch.records.metadata.slice(asked.first, asked.count()),
            answers,
        }
    }

    fn add_to(&self, described: &mut RelayMetadata) {
        described.metadata = self.watermarks.to_remote();
        described.acks = match &self.answers {
            Some(answers) => answers.registrations(),
            None => vec![None; self.watermarks.len()],
        };
    }
}

impl AwaitedAnswers {
    /// The answers to rows with `shares`, of which `registrar` waits for the first one under
    /// `first`. A row nobody waits for has an empty share.
    fn of(shares: &[AckSet], first: u64, registrar: ClusterNodeIdentity) -> Self {
        Self {
            first,
            waiting: BooleanBuffer::collect_bool(shares.len(), |row| !shares[row].is_empty()),
            registrar,
        }
    }

    /// Where each row's answer goes, in the order of the rows.
    fn registrations(&self) -> Vec<Option<RemoteAckRegistration>> {
        let mut registrations = Vec::with_capacity(self.waiting.len());
        for (row, waits) in self.waiting.iter().enumerate() {
            if !waits {
                registrations.push(None);
                continue;
            }
            let row: u64 = row.arch_into();
            registrations.push(Some(RemoteAckRegistration {
                ack_id: self
                    .first
                    .checked_add(row)
                    .assured("the identity of a delivery leaves room for its rows"),
                registrar: self.registrar.clone(),
            }));
        }
        registrations
    }
}

impl AskParts {
    fn failed<C>(&self, failure: Report<C>) -> Report<RemoteDispatchError> {
        failure.change_context(RemoteDispatchError::Encoding {
            target: self.target.clone(),
        })
    }

    /// The end of an ask whose batch was not encoded.
    fn body_failed(&self, failure: Report<ArrowBodyError>) -> Report<RemoteDispatchError> {
        let ArrowBodyError::EncodedPastLimit { .. } = failure.current_context() else {
            return self.failed(failure);
        };
        failure.change_context(RemoteDispatchError::ExceedsEncodedLimit {
            target: self.target.clone(),
        })
    }

    /// The end of an ask whose request was not encoded.
    fn request_failed(&self, failure: Report<TransportError>) -> Report<RemoteDispatchError> {
        let TransportError::RelayRowDescriptions { .. } = failure.current_context() else {
            return self.failed(failure);
        };
        failure.change_context(RemoteDispatchError::DescriptionLimit {
            target: self.target.clone(),
            limited_by: self.asking.clone(),
        })
    }
}

impl AskContent {
    /// One attempt at writing the ask under `charge`. An attempt without room for it lets go of
    /// everything it wrote and says how much the whole ask needs.
    fn write(
        self,
        charge: Reservation,
        cancellation: &Cancellation,
    ) -> Attempt<Result<WrittenAsk, Report<RemoteDispatchError>>, Self> {
        let Self {
            mut described,
            mut parts,
        } = self;
        if let Err(cancelled) = cancellation.check() {
            return Attempt::Finished(Err(parts.failed(Report::new(cancelled))));
        }
        let shared = parts.encoded.upgrade();
        let needed = parts.need.charge(shared.is_some());
        if charge.bytes() < needed {
            // The ask that had the encoded batch is over by now, so this one writes it.
            return Attempt::Short {
                input: Self { described, parts },
                needed,
            };
        }
        let (description, charge) = charge
            .split(parts.need.description)
            .verified("the charge was compared with everything the ask needs");
        let (request, body) = match shared {
            Some(body) => (charge, body),
            None => {
                let (request, charge) = charge
                    .split(parts.need.request)
                    .verified("the charge was compared with everything the ask needs");
                match parts.bodies.write(&parts.rows, charge) {
                    Attempt::Finished(Ok(body)) => {
                        (request, StdArc::new(body.held_as(&parts.held)))
                    }
                    Attempt::Finished(Err(error)) => {
                        return Attempt::Finished(Err(parts.body_failed(error)));
                    }
                    Attempt::Short { input: (), needed } => {
                        parts.need.body = needed;
                        let needed = parts.need.charge(false);
                        return Attempt::Short {
                            input: Self { described, parts },
                            needed,
                        };
                    }
                }
            }
        };
        if let Err(cancelled) = cancellation.check() {
            return Attempt::Finished(Err(parts.failed(Report::new(cancelled))));
        }
        parts.described_rows.add_to(&mut described);
        let written = parts.requests.write(
            parts.delivery,
            described,
            (*body).clone(),
            request,
            cancellation,
        );
        // The description of the rows is encoded by now, or goes with this attempt.
        match written {
            Attempt::Finished(Ok(ask)) => {
                drop(description);
                Attempt::Finished(Ok(WrittenAsk { ask, body }))
            }
            Attempt::Finished(Err(error)) => Attempt::Finished(Err(parts.request_failed(error))),
            Attempt::Short {
                input: mut described,
                needed,
            } => {
                described.metadata = Vec::new();
                described.acks = Vec::new();
                drop(description);
                drop(body);
                parts.need.request = needed;
                let needed = parts.need.charge(parts.encoded.strong_count() > 0);
                Attempt::Short {
                    input: Self { described, parts },
                    needed,
                }
            }
        }
    }
}

impl WaitingRecords {
    /// The receiver's run with process epoch `receiver_run` admitted the rows, which wait for that
    /// run's answers from now on.
    pub(super) fn admitted(mut self, receiver_run: u64) {
        for row in self.rows.clone() {
            self.registry.admit_ack(row, receiver_run);
        }
        self.decided = true;
    }

    /// Takes the records back without an answer, because the receiver did not take their rows. The
    /// batch's own shares stay with whoever has the batch.
    pub(super) fn take_back(mut self) {
        for row in self.rows.clone() {
            if self.forwarded {
                self.registry.release_ack(row);
            } else {
                self.registry.clear_ack(row);
            }
        }
        self.decided = true;
    }
}

impl Drop for WaitingRecords {
    fn drop(&mut self) {
        if self.decided {
            return;
        }
        for row in self.rows.clone() {
            self.registry.resolve_ack(
                row,
                AckOutcome::NoAck("remote delivery ended before admission".to_string()),
            );
        }
    }
}

impl PendingAdmission {
    pub(super) fn updates(&self) -> watch::Receiver<RelayAdmissionUpdate> {
        self.updates.clone()
    }
}

impl Drop for PendingAdmission {
    fn drop(&mut self) {
        self.registry.clear_ack(self.id);
    }
}

impl UndecidedAsk {
    fn take_back(self) {
        if let Some(records) = self.records {
            records.take_back();
        }
    }
}

impl PreparedAsk {
    pub(super) fn ask(&self) -> &RelayAsk {
        &self.ask
    }

    /// How long the encoded batch is.
    pub(super) fn body_bytes(&self) -> usize {
        self.body.len()
    }

    /// The return of the records the ask stored, or `None` when none of them is there.
    pub(super) fn records_return(&self) -> Option<RecordsReturn> {
        let records = self.undecided.records.as_ref()?;
        records.registry.records_return(records.rows.start)
    }

    /// The receiver has the whole ask. What only the sending needed goes back.
    pub(super) fn taken(self) -> UndecidedAsk {
        self.undecided
    }

    /// The receiver holds nothing of the ask, so everything goes back, and the rows are as they were
    /// before it.
    pub(super) fn take_back(self) {
        self.undecided.take_back();
    }
}

impl RemoteDispatcher {
    /// Prepares the ask for `node` to take the rows `asked` of `batch` under the channel position
    /// `delivery`.
    ///
    /// The ask waits for what it needs in one order. First comes the place its records will wait
    /// in, because the answers to them can take as long as their graph does: deliveries that wait
    /// for such a place then hold no turn that a delivery without acknowledgements could use. Next
    /// comes the turn towards the receiver, so a receiver that takes nothing ties up no more on this
    /// node than its own turns. The place for the receiver's decision follows. Relay memory is the
    /// last, in one charge for the records, the encoded batch and the encoded request, taken while
    /// the ask holds none.
    ///
    /// Rows whose ask is too large for this node end the preparation with an error that
    /// [asks for parts](RemoteDispatchError::asks_for_parts): the ask takes more relay memory than
    /// the node has altogether, or more than [it waits for](Self::longest_charge_waited_for) and than
    /// the node has at once, or its encoded batch or its request outgrows what the node writes for
    /// one relay operation. A single row has no smaller part, so its ask waits for any charge the node
    /// can grant. Dropping the future gives everything back, and the caller bounds the waits by that.
    pub(super) async fn prepare_ask(
        &self,
        node: &ClusterNodeName,
        batch: &OutboundBatch<'_>,
        asked: &AskedRows,
        delivery: RelayDelivery,
    ) -> error_stack::Result<PreparedAsk, RemoteDispatchError> {
        let records = self.place_for_records(node, batch, asked).await?;
        let turn = self
            .interconnect
            .relay_turn(node)
            .await
            .change_context_lazy(|| RemoteDispatchError::Send {
                target: node.clone(),
            })?;
        let admission = self.registry.reserve_admission().await?;
        let mut encoded = if asked.whole {
            Some(batch.body.for_next_ask().await)
        } else {
            None
        };
        if records.is_some() {
            self.fault_injection
                .fill_relay_memory_before_record_storage_if_armed(
                    self.local_node_id(),
                    &self.executor,
                );
        }
        let content = self.content_of(
            node,
            batch,
            asked,
            AskIdentities {
                delivery,
                records: records.as_ref(),
                admission: &admission,
            },
            match &encoded {
                Some(encoded) => StdWeak::clone(encoded),
                None => StdWeak::new(),
            },
        )?;
        let charge = ChargeBeside {
            kept: match &records {
                Some(place) => place.bytes,
                None => 0,
            },
            initial: content
                .parts
                .need
                .charge(content.parts.encoded.strong_count() > 0),
            longest_wait: if asked.count() > 1 {
                Some(self.longest_charge_waited_for())
            } else {
                None
            },
        };
        let written = self
            .executor
            .run_growing_beside(
                CpuForm::BySize(CpuSemaphore::DataPath),
                MemoryClass::Relay,
                charge,
                content,
                AskContent::write,
            )
            .await;
        let GrownBeside { outcome, kept } = match written {
            Ok(written) => written,
            Err(failure) => {
                let target = node.clone();
                let context = match failure.downcast_ref::<AdmissionError>() {
                    Some(AdmissionError::ExceedsBudget { .. }) => {
                        RemoteDispatchError::ExceedsRelayMemory { target }
                    }
                    Some(AdmissionError::BudgetExhausted { .. }) => {
                        RemoteDispatchError::NoRoomAtOnce { target }
                    }
                    _ => RemoteDispatchError::Encoding { target },
                };
                return Err(failure.change_context(context));
            }
        };
        let WrittenAsk { ask, body } = outcome?;
        if let Some(encoded) = &mut encoded {
            **encoded = StdArc::downgrade(&body);
        }
        drop(encoded);
        let records = match records {
            Some(place) => Some(place.store(&self.registry, node, kept, batch.timing)?),
            None => None,
        };
        let id = admission.id();
        let updates = match admission.store_admission() {
            Ok(updates) => updates,
            Err(error) => {
                if let Some(records) = records {
                    records.take_back();
                }
                return Err(error);
            }
        };
        Ok(PreparedAsk {
            ask,
            body,
            _turn: turn,
            undecided: UndecidedAsk {
                records,
                admission: PendingAdmission {
                    registry: self.registry.clone(),
                    id,
                    updates,
                },
            },
        })
    }

    /// How many rows of a batch that this node can never ask for whole go to `node` at a time: as
    /// many as have their records in what an ask waits for, and at least one.
    ///
    /// The records of a part are there until the node answered every one of its rows. As few as
    /// these leave the rest of the relay memory to what other nodes send here meanwhile, the part's
    /// own rows included when their way leads back.
    pub(super) fn rows_in_a_part(&self, node: &ClusterNodeName) -> usize {
        RemoteDispatchRegistry::rows_recorded_within(node, self.longest_charge_waited_for()).max(1)
    }

    /// The largest charge an ask for several rows waits for: what this node takes to decode one batch
    /// another node sends it, beside the encoded batch. The node has that much back after every batch
    /// it took in, however many of the rows it still has to work through.
    fn longest_charge_waited_for(&self) -> u64 {
        self.executor
            .limits()
            .relay_decoding_bytes()
            .assured("a node starts only with relay limits whose sum fits in u64")
    }

    /// Waits for the place in which the records of the rows `asked` are going to wait for the
    /// answers of `node`. Rows that nobody waits for take none.
    async fn place_for_records<'a>(
        &'a self,
        node: &ClusterNodeName,
        batch: &OutboundBatch<'a>,
        asked: &AskedRows,
    ) -> error_stack::Result<Option<RecordsPlace<'a>>, RemoteDispatchError> {
        let Some(rows) = batch.shares.answered(asked.range()) else {
            return Ok(None);
        };
        let Some(bytes) = RemoteDispatchRegistry::record_storage_bytes(node, rows.shares)? else {
            return Ok(None);
        };
        let position = self.registry.reserve_records().await?;
        Ok(Some(RecordsPlace {
            rows,
            position,
            bytes,
        }))
    }

    /// Describes one ask, with everything a job needs to write it.
    fn content_of(
        &self,
        node: &ClusterNodeName,
        batch: &OutboundBatch<'_>,
        asked: &AskedRows,
        identities: AskIdentities<'_>,
        encoded: StdWeak<ChargedBytes>,
    ) -> error_stack::Result<AskContent, RemoteDispatchError> {
        let AskIdentities {
            delivery,
            records,
            admission,
        } = identities;
        let count = asked.count();
        let (answers, registrar) = match records {
            Some(place) => (
                Some(AwaitedAnswers::of(
                    place.rows.shares,
                    place.position.id(),
                    self.local_identity(),
                )),
                Some(self.local_node_id()),
            ),
            None => (None, None),
        };
        let bodies = RelayBodyWriter::new(&self.executor);
        let requests = self.interconnect.relay_ask_writer();
        let body = if asked.whole {
            bodies.estimate(&asked.rows)
        } else {
            bodies
                .estimate_part(&asked.rows, asked.decoded_bytes)
                .change_context_lazy(|| RemoteDispatchError::Encoding {
                    target: node.clone(),
                })?
        };
        let described_row = size_of::<RemoteRuntimeRecordMetadata>()
            .checked_add(size_of::<Option<RemoteAckRegistration>>())
            .assured("the description of one row fits in usize");
        let need = AskNeed {
            description: count
                .checked_mul(described_row)
                .assured("the rows of one batch are held in memory, and so is what describes them")
                .arch_into(),
            request: requests.estimate(count, registrar),
            body,
        };
        Ok(AskContent {
            described: batch.described(asked, self.registration(admission.id())),
            parts: AskParts {
                asking: self.local_node_id().clone(),
                target: node.clone(),
                delivery,
                rows: asked.rows.clone(),
                described_rows: RowDescriptions::of(batch, asked, answers),
                encoded,
                bodies,
                requests,
                held: self.held_deliveries.clone(),
                need,
            },
        })
    }
}

/// The identities one ask travels under and its answers come back to.
struct AskIdentities<'a> {
    delivery: RelayDelivery,
    /// `None` when nobody waits for an answer to the rows.
    records: Option<&'a RecordsPlace<'a>>,
    admission: &'a ReservedPosition<'a>,
}

#[cfg(test)]
#[path = "relay_ask_tests.rs"]
mod tests;
