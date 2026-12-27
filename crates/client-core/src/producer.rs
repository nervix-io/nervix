//! Producers: typed batches an application submits to a client ingestor, and their outcomes.
//!
//! Layer: edges.
//!
//! - **Owns.** Opening a producer on the session's current exchange, the window the server granted
//!   it and the order batches wait for it in, asking for credit for each batch before sending it,
//!   every submission from the moment it waits for the window until the application observes its
//!   terminal outcome, sending a batch the server holds nothing of until it is admitted, on this
//!   attachment or a later one, the producer's admission state and end, and closing it.
//! - **Depends on.** The exchange's request identities and reply routing, the wire contract's
//!   producer operations, and the client producer vocabulary.
//! - **Must not know.** How the server admits a batch, which node executes the ingestor, or Arrow,
//!   apart from encoding a record batch as the canonical stream under the `arrow` feature.
//!
//! A producer keeps its desired endpoint across session exchanges. Each attachment and every
//! submission attempt remains bound to the exchange that carried it. Restoration only installs a
//! fresh attachment after its generation and endpoint contract match the producer's first open.
//!
//! A batch the server certainly holds nothing of belongs to the producer rather than to one
//! attachment. It was never sent, or the server refused it for a reason that is not the batch's:
//! admission is suspended, the node is busy, or the attachment ends. Such a batch waits until the
//! attachment admits it, or for the next attachment, and while it waits the client restores the
//! session without another call. It ends not admitted only when the producer itself ends, or when
//! no other session can follow: the client knows no server to open one on, or its own defect ended
//! the session. A batch that was sent and whose outcome is missing may have been admitted, so it is
//! never sent again.
//!
//! A submission keeps its share of the window until the application observes its outcome through
//! [`Producer::send`] or [`Producer::rejoin`], or releases it. Cancelling a wait therefore never
//! loses an outcome or the batch: [`Producer::pending_submissions`] lists it, and a producer whose
//! application stops reading outcomes stops finding room for new batches. Every attempt first asks
//! the server for credit for the batch's exact bytes and sends the batch under that credit once the
//! server granted it, which it does once it holds those bytes in memory: while memory is short the
//! attempt waits, and the producer with it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    num::{NonZeroU32, NonZeroU64},
    time::Duration,
};

use ahash::HashMap;
use arch_into::ArchInto as _;
use bytes::Bytes;
use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_wire::{
    ClientMessage, ClientRequest, CloseIngestorRequest, OpenIngestorDisposition,
    OpenIngestorRequest, ProducerAdmissionChanged, ProducerCreditDisposition, ProducerCreditId,
    ProducerCreditRefusal, ProducerCreditRequest, ProducerEnded, ProducerId, ReplyBody, RequestId,
    SubmissionOutcome as WireSubmissionOutcome, SubmitBatchRequest,
};
use nervix_models::{
    ClientBatchDefect, ClientOutcomeUncertainty, ClientProducerAdmission,
    ClientProducerDescription, ClientProducerEndReason, ClientProducerLimits, ClientRowOutcome,
    ClientRowResult, ClientSubmissionOutcome, ClientSubmissionRefusal, ClientSubmissionRows,
    DomainName, IngestorName, SchemaField,
};
use nervix_primitives::sync::{Arc, Notify, StdArc, StdWeak, blocking::Mutex as SyncMutex, watch};
use nervix_recovery::Discarded as _;
use thiserror::Error;
use tracing::debug;

use crate::{
    client::{Client, RecoveryDeadline, RecoveryMode, SessionRecovery},
    error::{ClientError, RequestKind},
    exchange::{ExchangeRequests, PendingRequest},
};

mod slots;

use slots::SubmissionSlots;

/// The identity of one submission within its producer. It stays the same when the producer sends
/// again a batch the server holds nothing of.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SubmissionId(NonZeroU64);

impl SubmissionId {
    pub const fn get(self) -> NonZeroU64 {
        self.0
    }
}

/// The submission a host names by the identity its producer gave it.
impl From<NonZeroU64> for SubmissionId {
    fn from(id: NonZeroU64) -> Self {
        Self(id)
    }
}

impl fmt::Display for SubmissionId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

/// Why no terminal result could be established for a submitted batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SubmissionUncertainty {
    /// The server reports that the node executing the ingestor, or the connection to it, was lost.
    OwnerLost,
    /// The session that carried the batch ended before its outcome arrived.
    SessionLost,
}

impl From<ClientOutcomeUncertainty> for SubmissionUncertainty {
    fn from(uncertainty: ClientOutcomeUncertainty) -> Self {
        match uncertainty {
            ClientOutcomeUncertainty::OwnerLost => Self::OwnerLost,
        }
    }
}

/// The terminal outcome of one submitted batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProducerOutcome {
    /// No row of the batch entered the graph, and the producer no longer sends it.
    ///
    /// The refusal says why. [`ClientSubmissionRefusal::InvalidBatch`] and
    /// [`ClientSubmissionRefusal::CreditExceeded`] are the server's answer to the batch as it was
    /// sent. [`ClientSubmissionRefusal::ProducerEnded`] is a batch the producer still held when it
    /// was closed, dropped or needed a new open, or when no other session could follow the lost one,
    /// because the client knew no server to open it on or a defect of its own had ended the session.
    /// The producer reports no other refusal: it keeps the batch and sends it again.
    NotAdmitted {
        refusal: ClientSubmissionRefusal,
        message: String,
    },
    /// Every row completed under the graph's acknowledgement rules.
    Completed,
    /// At least one admitted row failed or was interrupted. Rows absent from the list completed.
    Rows(Box<ClientSubmissionRows>),
    /// The batch may have been admitted and processed. Replaying it may duplicate its effects.
    OutcomeUnknown {
        cause: SubmissionUncertainty,
        message: String,
    },
}

impl ProducerOutcome {
    fn from_wire(outcome: WireSubmissionOutcome) -> Self {
        let WireSubmissionOutcome { outcome, message } = outcome;
        match outcome {
            ClientSubmissionOutcome::NotAdmitted(refusal) => Self::NotAdmitted { refusal, message },
            ClientSubmissionOutcome::Completed => Self::Completed,
            ClientSubmissionOutcome::Rows(rows) => Self::Rows(rows),
            ClientSubmissionOutcome::OutcomeUnknown(cause) => Self::OutcomeUnknown {
                cause: cause.into(),
                message,
            },
        }
    }

    /// A batch the server holds nothing of and the producer no longer sends.
    fn not_sent(message: String) -> Self {
        Self::NotAdmitted {
            refusal: ClientSubmissionRefusal::ProducerEnded,
            message,
        }
    }
}

/// How a producer ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProducerEnd {
    /// The application closed it.
    Closed,
    /// The server ended it.
    Ended {
        reason: ClientProducerEndReason,
        message: String,
    },
    /// The session that held it ended.
    SessionLost,
    /// The original endpoint contract or domain generation no longer exists. The application
    /// must open a new producer and inspect its contract before sending again.
    ReopenRequired(ProducerReopenReason),
}

/// Why restoration cannot keep the contract of an existing producer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProducerReopenReason {
    DomainStopped,
    EndpointRemoved,
    SchemaChanged,
    ContractChanged,
    GenerationChanged,
    ProtocolViolated,
    Refused(nervix_models::ClientProducerRefusal),
}

/// The connectivity of a producer handle. An interrupted handle remains desired until closed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProducerConnection {
    Active,
    Interrupted,
    Restoring,
    ReopenRequired,
    Closed,
}

/// Why a producer operation failed. None of these sends anything to the server.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ProducerError {
    #[error("the producer ended: {0:?}")]
    Ended(ProducerEnd),
    #[error("a batch of {size} bytes exceeds the {limit} bytes one submission may carry")]
    BatchTooLarge { size: usize, limit: u64 },
    #[error("a batch is empty")]
    EmptyBatch,
    #[error("the producer holds no submission {0}")]
    UnknownSubmission(SubmissionId),
    #[error("the producer's session could not be restored before the retry deadline")]
    SessionUnavailable,
    /// A panic in the client's own code ended the producer's session: a defect in the Nervix
    /// client, never an outcome of the call. The failure beneath names the work that panicked. Stop
    /// the process.
    #[error("the producer's session ended for good")]
    Fatal,
    #[cfg(feature = "arrow")]
    #[error("the batch's schema differs from the producer's")]
    SchemaMismatch,
    #[cfg(feature = "arrow")]
    #[error("the batch has {rows} rows, more than the {limit} one batch may carry")]
    TooManyRows { rows: usize, limit: u32 },
    #[cfg(feature = "arrow")]
    #[error("the batch could not be encoded as an Arrow IPC stream")]
    Encode,
}

/// One batch, as the canonical Arrow IPC stream the server accepts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProducerBatch {
    ipc: Bytes,
}

impl ProducerBatch {
    /// A batch already written as one canonical Arrow IPC stream: its schema message, one record
    /// batch message and the end-of-stream marker, uncompressed and without dictionaries.
    pub fn from_arrow_ipc(ipc: Bytes) -> Self {
        Self { ipc }
    }

    /// The stream the producer submits, exactly as it goes onto the wire.
    pub fn arrow_ipc(&self) -> &Bytes {
        &self.ipc
    }

    pub fn len(&self) -> usize {
        self.ipc.len()
    }

    pub fn is_empty(&self) -> bool {
        self.ipc.is_empty()
    }
}

/// A submission the producer holds, and its outcome once it has one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingSubmission {
    pub id: SubmissionId,
    /// `None` while the batch waits to be sent, for its producer's restoration included, or for
    /// its outcome.
    pub outcome: Option<ProducerOutcome>,
}

/// The events of producers the server opened on one exchange: admission changes and ends.
#[derive(Clone, Default)]
pub(crate) struct ProducerRegistry {
    state: Arc<SyncMutex<ProducerRegistryState>>,
}

#[derive(Default)]
struct ProducerRegistryState {
    producers: HashMap<ProducerKey, RegisteredProducer>,
    /// Handles are weak so dropping a client application handle releases its desired entry.
    desired: BTreeMap<usize, StdWeak<ProducerInner>>,
    current: HashMap<ProducerKey, StdWeak<ProducerInner>>,
}

/// A producer of one exchange. Request identities restart with every exchange, so the exchange is
/// part of the key; the registered producer keeps that exchange's generation alive, so its address
/// names it for as long as the entry exists.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct ProducerKey {
    exchange: usize,
    producer: ProducerId,
}

impl ProducerKey {
    fn new(generation: &Arc<()>, producer: ProducerId) -> Self {
        Self {
            exchange: Arc::as_ptr(generation).addr(),
            producer,
        }
    }
}

struct RegisteredProducer {
    _generation: Arc<()>,
    signals: Arc<ProducerSignals>,
}

/// What the exchange reader tells one producer.
pub(crate) struct ProducerSignals {
    admission: watch::Sender<ClientProducerAdmission>,
    end: watch::Sender<Option<ProducerEnd>>,
}

/// Whether a producer had ended when one waiter looked, and otherwise how it observes the end.
enum ProducerEndWatch {
    Ended(ProducerEnd),
    /// The producer was running; the receiver observes its end.
    Running(watch::Receiver<Option<ProducerEnd>>),
}

impl ProducerSignals {
    /// Reports the producer's end, or a subscription that observes it.
    ///
    /// It subscribes before it reads: a subscription marks the end published so far as seen, so an
    /// end published between a read and a later subscription would never reach the waiter.
    fn watch_end(&self) -> ProducerEndWatch {
        let mut end = self.end.subscribe();
        if let Some(ended) = end.borrow_and_update().clone() {
            return ProducerEndWatch::Ended(ended);
        }
        ProducerEndWatch::Running(end)
    }
}

impl ProducerRegistry {
    /// Registers the producer an open reply announced, before the reply reaches its waiter, so no
    /// event the server sent after the reply can arrive before the producer is registered.
    pub(crate) fn opened(
        &self,
        generation: &Arc<()>,
        producer: ProducerId,
        admission: ClientProducerAdmission,
    ) {
        let (admission, _) = watch::channel(admission);
        let (end, _) = watch::channel(None);
        let registered = RegisteredProducer {
            _generation: generation.clone(),
            signals: Arc::new(ProducerSignals { admission, end }),
        };
        self.state
            .lock()
            .producers
            .insert(ProducerKey::new(generation, producer), registered)
            .discarded("a request identity opens at most one producer on its exchange");
    }

    fn signals(&self, generation: &Arc<()>, producer: ProducerId) -> Option<Arc<ProducerSignals>> {
        let state = self.state.lock();
        let registered = state
            .producers
            .get(&ProducerKey::new(generation, producer))?;
        Some(registered.signals.clone())
    }

    fn bind(&self, handle: &StdArc<ProducerInner>, attachment: &ProducerAttachment) {
        let key = ProducerKey::new(&attachment.generation, attachment.id);
        let mut state = self.state.lock();
        state
            .desired
            .insert(StdArc::as_ptr(handle).addr(), StdArc::downgrade(handle));
        state.current.insert(key, StdArc::downgrade(handle));
    }

    fn unbind(&self, handle: &ProducerInner, attachment: Option<&ProducerAttachment>) {
        let mut state = self.state.lock();
        state.desired.remove(&std::ptr::from_ref(handle).addr());
        if let Some(attachment) = attachment {
            state
                .current
                .remove(&ProducerKey::new(&attachment.generation, attachment.id));
        }
    }

    pub(crate) fn restorable(&self) -> Vec<StdArc<ProducerInner>> {
        let mut state = self.state.lock();
        state.desired.retain(|_, handle| handle.strong_count() > 0);
        state
            .desired
            .values()
            .filter_map(StdWeak::upgrade)
            .collect()
    }

    pub(crate) fn admission(&self, generation: &Arc<()>, changed: ProducerAdmissionChanged) {
        let Some(signals) = self.signals(generation, changed.producer) else {
            return;
        };
        signals.admission.send_replace(changed.admission);
    }

    pub(crate) fn ended(&self, generation: &Arc<()>, ended: ProducerEnded) {
        let key = ProducerKey::new(generation, ended.producer);
        let (removed, handle) = {
            let mut state = self.state.lock();
            let removed = state.producers.remove(&key);
            let handle = state
                .current
                .remove(&key)
                .and_then(|handle| handle.upgrade());
            (removed, handle)
        };
        let Some(removed) = removed else {
            return;
        };
        let terminal = ProducerEnd::Ended {
            reason: ended.reason,
            message: ended.message,
        };
        removed.signals.end.send_replace(Some(terminal.clone()));
        if let Some(handle) = handle {
            handle.attachment_ended(generation, ended.producer, terminal);
        }
    }

    /// Stops following a producer the application closed.
    fn closed(&self, generation: &Arc<()>, producer: ProducerId) {
        let key = ProducerKey::new(generation, producer);
        let removed = {
            let mut state = self.state.lock();
            state.current.remove(&key);
            state.producers.remove(&key)
        };
        if let Some(removed) = removed {
            removed.signals.end.send_replace(Some(ProducerEnd::Closed));
        }
    }

    /// Ends every producer of an exchange that ended.
    pub(crate) fn exchange_ended(&self, generation: &Arc<()>) {
        let exchange = Arc::as_ptr(generation).addr();
        let mut ended = Vec::new();
        let desired = {
            let mut state = self.state.lock();
            let keys = state
                .producers
                .keys()
                .filter(|key| key.exchange == exchange)
                .copied()
                .collect::<Vec<_>>();
            for key in keys {
                state.current.remove(&key);
                if let Some(removed) = state.producers.remove(&key) {
                    ended.push(removed);
                }
            }
            state.desired.retain(|_, handle| handle.strong_count() > 0);
            state
                .desired
                .values()
                .filter_map(StdWeak::upgrade)
                .collect::<Vec<_>>()
        };
        for removed in ended {
            removed
                .signals
                .end
                .send_replace(Some(ProducerEnd::SessionLost));
        }
        for handle in desired {
            handle.exchange_ended(generation);
        }
    }
}

/// A producer attached to a client ingestor. Dropping it closes it without waiting.
pub struct Producer {
    inner: StdArc<ProducerInner>,
}

pub(crate) struct ProducerInner {
    initial_id: ProducerId,
    domain: DomainName,
    ingestor: IngestorName,
    request: OpenIngestorRequest,
    pinned: ClientProducerDescription,
    client: Client,
    registry: ProducerRegistry,
    /// Submission identities and credit survive an attachment replacement. Old attempts resolve
    /// through their own exchange before they can release a slot for a new attempt.
    slots: SubmissionSlots,
    /// Coordinates wire submission order and ensures `NotTaken` continuations of an earlier
    /// submission are sent ahead of any later batch of this producer.
    order: SubmissionOrder,
    lifecycle: ProducerLifecycle,
}

/// Per-producer submission ordering and continuation gate.
///
/// Submissions are ordered strictly by their monotonically increasing [`SubmissionId`]. Each
/// submission waits until every earlier submission has put its first attempt on the wire (keeping
/// submission order while allowing `ACK PARALLEL` pipelining), and whenever an earlier submission
/// holds `NotTaken` rows or a later submission retries after a suspension/refusal, the later
/// submission waits until every earlier submission completes so no later batch ever overtakes
/// rows not taken.
#[derive(Default)]
struct SubmissionOrder {
    state: SyncMutex<SubmissionOrderState>,
    changed: Notify,
}

#[derive(Default)]
struct SubmissionOrderState {
    in_flight: BTreeSet<SubmissionId>,
    sent_initial: BTreeSet<SubmissionId>,
    continuing: BTreeSet<SubmissionId>,
}

struct SubmissionOrderGuard<'a> {
    order: &'a SubmissionOrder,
    id: SubmissionId,
}

impl Drop for SubmissionOrderGuard<'_> {
    fn drop(&mut self) {
        let mut state = self.order.state.lock();
        state.in_flight.remove(&self.id);
        state.sent_initial.remove(&self.id);
        state.continuing.remove(&self.id);
        drop(state);
        self.order.changed.notify_waiters();
    }
}

impl SubmissionOrder {
    fn register(&self, id: SubmissionId) {
        self.state.lock().in_flight.insert(id);
    }

    fn guard(&self, id: SubmissionId) -> SubmissionOrderGuard<'_> {
        SubmissionOrderGuard { order: self, id }
    }

    fn mark_sent_initial(&self, id: SubmissionId) {
        let mut state = self.state.lock();
        if state.in_flight.contains(&id) && state.sent_initial.insert(id) {
            drop(state);
            self.changed.notify_waiters();
        }
    }

    fn mark_continuing(&self, id: SubmissionId) {
        let mut state = self.state.lock();
        if state.in_flight.contains(&id) && state.continuing.insert(id) {
            drop(state);
            self.changed.notify_waiters();
        }
    }

    fn must_wait(&self, id: SubmissionId, wait_for_earlier_completion: bool) -> bool {
        let state = self.state.lock();
        for &earlier in state.in_flight.range(..id) {
            if wait_for_earlier_completion
                || state.continuing.contains(&earlier)
                || !state.sent_initial.contains(&earlier)
            {
                return true;
            }
        }
        false
    }

    async fn wait_for_turn(&self, id: SubmissionId, wait_for_earlier_completion: bool) {
        loop {
            nervix_primitives::task::consume_budget().await;
            let notified = self.changed.notified();
            let mut notified = std::pin::pin!(notified);
            notified.as_mut().enable();
            if !self.must_wait(id, wait_for_earlier_completion) {
                return;
            }
            notified.await;
        }
    }
}

/// The desired producer's selected primitive owner of attachment and close transitions.
struct ProducerLifecycle {
    phase: SyncMutex<ProducerPhase>,
    changed: watch::Sender<()>,
}

struct ProducerAttachment {
    id: ProducerId,
    description: ClientProducerDescription,
    exchange: Arc<ExchangeRequests>,
    generation: Arc<()>,
    signals: Arc<ProducerSignals>,
}

enum ProducerPhase {
    Active(Arc<ProducerAttachment>),
    Interrupted,
    Restoring(Arc<()>),
    ReopenRequired(ProducerReopenReason),
    Closed,
}

/// Where a producer that does not wait for its restoration stands.
enum Settled {
    Attached(Arc<ProducerAttachment>),
    Ended(ProducerEnd),
}

/// What became of a batch on one attachment.
enum Delivery {
    Resolved(ProducerOutcome),
    /// The attachment ended, and the server holds nothing of the batch.
    Unsent,
}

/// What became of one attempt to send a batch.
enum Attempt {
    Answered(ProducerOutcome),
    /// The server holds nothing of the batch, and may admit it on this attachment later.
    Refused,
    /// The server holds nothing of the batch, and the attachment is ending.
    Ending,
    /// The exchange ended after the batch was sent and before its outcome arrived.
    Lost,
}

impl Attempt {
    /// What the server's answer to a sent batch means for it.
    fn answered(answer: WireSubmissionOutcome) -> Self {
        if let ClientSubmissionOutcome::NotAdmitted(refusal) = &answer.outcome {
            match refusal {
                ClientSubmissionRefusal::Suspended
                | ClientSubmissionRefusal::Busy
                | ClientSubmissionRefusal::Draining => return Self::Refused,
                ClientSubmissionRefusal::ProducerEnded => return Self::Ending,
                ClientSubmissionRefusal::InvalidBatch(_)
                | ClientSubmissionRefusal::CreditExceeded => {}
            }
        }
        Self::Answered(ProducerOutcome::from_wire(answer))
    }
}

/// What became of a request for credit to send one batch.
enum CreditAnswer {
    /// The server holds the batch's bytes; the batch may be sent naming this credit.
    Granted(ProducerCreditId),
    /// Nothing is held, and the batch has this terminal outcome without being sent.
    Refused(ProducerOutcome),
    /// Nothing is held, and the attachment is ending: it grants nothing more, or its exchange
    /// ended.
    Ending,
}

impl Client {
    /// Attaches a producer to a client ingestor of `domain`.
    ///
    /// The producer is bound to `domain`; a later `USE` does not move it. Its wire attachment is
    /// bound to one exchange, while the handle restores that attachment after a session loss if
    /// the domain generation and endpoint contract still match. `expected_fields` must be exactly
    /// the ingestor's input schema, including each field's optionality and sensitivity. A refusal
    /// is [`ClientError::ProducerRefused`] and leaves nothing attached. An open interrupted by a
    /// lost exchange is sent again on the next one because that exchange ended its attachments.
    pub async fn open_ingestor(
        &self,
        domain: DomainName,
        ingestor: IngestorName,
        expected_fields: Vec<SchemaField>,
        limits: ClientProducerLimits,
    ) -> error_stack::Result<Producer, ClientError> {
        let request = OpenIngestorRequest {
            domain: domain.clone(),
            ingestor: ingestor.clone(),
            expected_fields,
            limits,
        };
        let opened = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            nervix_primitives::time::timeout(self.inner.connector.retry_timeout(), async {
                let routing_attempts = self.inner.connector.capabilities().routing_attempts();
                for _ in 0..routing_attempts.get() {
                    nervix_primitives::task::consume_budget().await;
                    let attempt = self.open_on_current_exchange(request.clone()).await;
                    let report = match attempt {
                        Ok(producer) => return Ok(producer),
                        Err(report) => report,
                    };
                    if !report.current_context().retryable_session_failure() {
                        return Err(report);
                    }
                    match self
                        .recover_session(RecoveryMode::IfClosed, RecoveryDeadline::RetryBudget)
                        .await?
                    {
                        SessionRecovery::Ready => {}
                        SessionRecovery::Unavailable => return Err(report),
                    }
                }
                // Only a session that closed again on the last attempt leaves the loop.
                Err(Report::new(ClientError::SessionClosed))
            })
        )
        .await;
        match opened {
            Ok(result) => result,
            Err(_) => Err(Report::new(ClientError::RetryDeadline)),
        }
    }

    /// Sends one open on the current exchange and waits for its answer.
    async fn open_on_current_exchange(
        &self,
        request: OpenIngestorRequest,
    ) -> error_stack::Result<Producer, ClientError> {
        let (exchange, generation) = {
            let exchange = self.inner.exchange.lock().await;
            (exchange.requests(), exchange.generation.clone())
        };
        let registry = self.inner.events.emitters.producers.clone();
        let client = self.clone();
        // The open runs in a task of its own, so a caller that stops waiting leaves behind a task
        // that closes a producer the server opens anyway.
        let poison = self.inner.events.emitters.poison.clone();
        poison
            .run_to_its_end("a producer's open", async move {
                let sent = request_on_exchange(
                    &exchange,
                    ClientRequest::OpenIngestor(request.clone()),
                    RequestKind::OpenIngestor,
                )
                .await;
                match sent {
                    Ok(sent) => {
                        ProducerInner::opened(sent, request, client, exchange, generation, registry)
                    }
                    Err(error) => Err(error),
                }
            })
            .await?
    }
}

/// A reply and the identity of the request it answers.
pub(crate) struct Answered {
    pub(crate) request_id: RequestId,
    pub(crate) body: ReplyBody,
}

/// Sends one request on `exchange` and waits for its reply without a deadline of its own, and
/// without closing the exchange when the caller stops waiting.
pub(crate) async fn request_on_exchange(
    exchange: &ExchangeRequests,
    request: ClientRequest,
    kind: RequestKind,
) -> error_stack::Result<Answered, ClientError> {
    let mut registered = send_on_exchange(exchange, request, kind).await?;
    let request_id = registered.request_id;
    match registered.receive().await {
        Some(body) => Ok(Answered { request_id, body }),
        None => Err(Report::new(ClientError::RequestInterrupted {
            request: kind,
        })),
    }
}

/// Registers the waiter of one request on `exchange` and sends its frame, returning the waiter
/// its reply completes. A caller that stops waiting before the frame is sent sends nothing.
pub(crate) async fn send_on_exchange(
    exchange: &ExchangeRequests,
    request: ClientRequest,
    kind: RequestKind,
) -> error_stack::Result<PendingRequest, ClientError> {
    let Some(registered) = exchange.register_for(&request) else {
        return Err(Report::new(exchange.pending.lock().failure()));
    };
    let message = ClientMessage {
        request_id: registered.request_id,
        request,
        progress: None,
    };
    let frame = message
        .encode(&exchange.limits)
        .change_context(ClientError::EncodeRequest { request: kind })?;
    if exchange.frames.send(frame).await.is_err() {
        return Err(Report::new(exchange.pending.lock().failure()));
    }
    Ok(registered)
}

/// Releases one wire attachment even when the application stopped awaiting its close. A silent
/// server cannot retain the caller's cleanup task without bound; expiring the request also marks
/// the exchange unusable so a later operation installs a replacement session.
async fn close_attachment(
    attachment: Arc<ProducerAttachment>,
    deadline: Duration,
) -> error_stack::Result<(), ClientError> {
    let request = ClientRequest::CloseIngestor(CloseIngestorRequest {
        producer: attachment.id,
    });
    let answered = nervix_primitives::declare_timer!(
        deadline,
        "Bounds the wait by the operation's deadline",
        nervix_primitives::time::timeout(
            deadline,
            request_on_exchange(&attachment.exchange, request, RequestKind::CloseIngestor),
        )
    )
    .await;
    let answered = match answered {
        Ok(answered) => answered?,
        Err(_) => {
            attachment.exchange.pending.lock().close();
            return Err(Report::new(ClientError::RequestDeadline {
                request: RequestKind::CloseIngestor,
            }));
        }
    };
    match answered.body {
        ReplyBody::CloseIngestor(_) => Ok(()),
        other => Err(Report::new(ClientError::unexpected_reply(
            RequestKind::CloseIngestor,
            other,
        ))),
    }
}

impl ProducerLifecycle {
    fn new(phase: ProducerPhase) -> Self {
        let (changed, _) = watch::channel(());
        Self {
            phase: SyncMutex::new(phase),
            changed,
        }
    }

    fn connection(&self) -> ProducerConnection {
        match &*self.phase.lock() {
            ProducerPhase::Active(_) => ProducerConnection::Active,
            ProducerPhase::Interrupted => ProducerConnection::Interrupted,
            ProducerPhase::Restoring(_) => ProducerConnection::Restoring,
            ProducerPhase::ReopenRequired(_) => ProducerConnection::ReopenRequired,
            ProducerPhase::Closed => ProducerConnection::Closed,
        }
    }

    fn end(&self) -> Option<ProducerEnd> {
        match &*self.phase.lock() {
            ProducerPhase::ReopenRequired(reason) => {
                Some(ProducerEnd::ReopenRequired(reason.clone()))
            }
            ProducerPhase::Closed => Some(ProducerEnd::Closed),
            _ => None,
        }
    }

    fn current(&self) -> Option<Arc<ProducerAttachment>> {
        match &*self.phase.lock() {
            ProducerPhase::Active(attachment) => Some(attachment.clone()),
            _ => None,
        }
    }

    fn exchange_ended(&self, generation: &Arc<()>) {
        let mut phase = self.phase.lock();
        let matches = match &*phase {
            ProducerPhase::Active(attachment) => Arc::ptr_eq(&attachment.generation, generation),
            ProducerPhase::Restoring(restoring) => Arc::ptr_eq(restoring, generation),
            _ => false,
        };
        if matches {
            *phase = ProducerPhase::Interrupted;
            drop(phase);
            self.changed.send_replace(());
        }
    }

    fn begin_restore(&self, generation: &Arc<()>) -> bool {
        let mut phase = self.phase.lock();
        if !matches!(&*phase, ProducerPhase::Interrupted) {
            return false;
        }
        *phase = ProducerPhase::Restoring(generation.clone());
        drop(phase);
        self.changed.send_replace(());
        true
    }

    fn close(&self) -> Option<Arc<ProducerAttachment>> {
        let mut phase = self.phase.lock();
        let current = match &*phase {
            ProducerPhase::Active(attachment) => Some(attachment.clone()),
            _ => None,
        };
        *phase = ProducerPhase::Closed;
        drop(phase);
        self.changed.send_replace(());
        current
    }
}

impl ProducerInner {
    /// The producer an open reply announced, or the error the reply stands for.
    fn opened(
        sent: Answered,
        request: OpenIngestorRequest,
        client: Client,
        exchange: Arc<ExchangeRequests>,
        generation: Arc<()>,
        registry: ProducerRegistry,
    ) -> error_stack::Result<Producer, ClientError> {
        let deadline = client.inner.connector.request_timeout();
        let attachment =
            ProducerAttachment::opened(sent, &request, exchange, generation, &registry, deadline)?;
        let description = attachment.description.clone();
        if description.fields != request.expected_fields {
            ProducerAttachment::discard(attachment, registry, deadline);
            return Err(Report::new(ClientError::UnexpectedReply {
                request: RequestKind::OpenIngestor,
            }));
        }
        let batches: usize = description.grant.batches.get().arch_into();
        let bytes = usize::try_from(description.grant.bytes.get())
            .verified("the granted bytes are within the session budget, checked at decode");
        let inner = StdArc::new(Self {
            initial_id: attachment.id,
            domain: request.domain.clone(),
            ingestor: request.ingestor.clone(),
            request,
            pinned: description,
            client,
            registry: registry.clone(),
            slots: SubmissionSlots::new(batches, bytes),
            order: SubmissionOrder::default(),
            lifecycle: ProducerLifecycle::new(ProducerPhase::Active(attachment.clone())),
        });
        registry.bind(&inner, &attachment);
        if attachment.signals.end.borrow().is_some() {
            inner.exchange_ended(&attachment.generation);
        }
        Ok(Producer { inner })
    }

    fn connection(&self) -> ProducerConnection {
        self.lifecycle.connection()
    }

    fn end(&self) -> Option<ProducerEnd> {
        self.lifecycle.end()
    }

    fn current(&self) -> Option<Arc<ProducerAttachment>> {
        self.lifecycle.current()
    }

    pub(crate) fn exchange_ended(&self, generation: &Arc<()>) {
        self.lifecycle.exchange_ended(generation);
    }

    fn attachment_ended(&self, generation: &Arc<()>, id: ProducerId, end: ProducerEnd) {
        let mut phase = self.lifecycle.phase.lock();
        let ProducerPhase::Active(attachment) = &*phase else {
            return;
        };
        if !Arc::ptr_eq(&attachment.generation, generation) || attachment.id != id {
            return;
        }
        let next = match end {
            ProducerEnd::Ended {
                reason: ClientProducerEndReason::EndpointChanged,
                ..
            } => ProducerPhase::ReopenRequired(ProducerReopenReason::ContractChanged),
            ProducerEnd::Ended {
                reason: ClientProducerEndReason::EndpointRemoved,
                ..
            } => ProducerPhase::ReopenRequired(ProducerReopenReason::EndpointRemoved),
            ProducerEnd::Ended {
                reason: ClientProducerEndReason::DomainStopped,
                ..
            } => ProducerPhase::ReopenRequired(ProducerReopenReason::DomainStopped),
            ProducerEnd::Ended {
                reason: ClientProducerEndReason::ProtocolViolated,
                ..
            } => ProducerPhase::ReopenRequired(ProducerReopenReason::ProtocolViolated),
            _ => ProducerPhase::Interrupted,
        };
        *phase = next;
        drop(phase);
        self.lifecycle.changed.send_replace(());
    }

    pub(crate) fn begin_restore(&self, generation: &Arc<()>) -> Option<OpenIngestorRequest> {
        self.lifecycle
            .begin_restore(generation)
            .then(|| self.request.clone())
    }

    pub(crate) fn is_restoring(&self, generation: &Arc<()>) -> bool {
        let phase = self.lifecycle.phase.lock();
        matches!(&*phase, ProducerPhase::Restoring(current) if Arc::ptr_eq(current, generation))
    }

    pub(crate) fn watch(&self) -> watch::Receiver<()> {
        self.lifecycle.changed.subscribe()
    }

    pub(crate) fn restore_request(&self) -> OpenIngestorRequest {
        self.request.clone()
    }

    pub(crate) fn domain(&self) -> &DomainName {
        &self.domain
    }

    pub(crate) fn ingestor(&self) -> &IngestorName {
        &self.ingestor
    }

    pub(crate) fn restoration_failed(&self, generation: &Arc<()>) {
        let mut phase = self.lifecycle.phase.lock();
        if !matches!(&*phase, ProducerPhase::Restoring(current) if Arc::ptr_eq(current, generation))
        {
            return;
        }
        *phase = ProducerPhase::ReopenRequired(ProducerReopenReason::ProtocolViolated);
        drop(phase);
        self.lifecycle.changed.send_replace(());
    }

    pub(crate) fn restoration_refused(
        &self,
        generation: &Arc<()>,
        refusal: nervix_models::ClientProducerRefusal,
    ) -> bool {
        let mut phase = self.lifecycle.phase.lock();
        if !matches!(&*phase, ProducerPhase::Restoring(current) if Arc::ptr_eq(current, generation))
        {
            return false;
        }
        let terminal = match refusal {
            nervix_models::ClientProducerRefusal::DomainNotFound
            | nervix_models::ClientProducerRefusal::DomainStopped => {
                Some(ProducerReopenReason::DomainStopped)
            }
            nervix_models::ClientProducerRefusal::IngestorNotFound
            | nervix_models::ClientProducerRefusal::NotClientIngestor => {
                Some(ProducerReopenReason::EndpointRemoved)
            }
            nervix_models::ClientProducerRefusal::SchemaMismatch => {
                Some(ProducerReopenReason::SchemaChanged)
            }
            nervix_models::ClientProducerRefusal::InvalidLimits
            | nervix_models::ClientProducerRefusal::InTransaction => {
                Some(ProducerReopenReason::Refused(refusal))
            }
            nervix_models::ClientProducerRefusal::EndpointUnavailable
            | nervix_models::ClientProducerRefusal::TooManyProducers
            | nervix_models::ClientProducerRefusal::SessionCapacityExhausted => None,
        };
        if let Some(reason) = terminal {
            *phase = ProducerPhase::ReopenRequired(reason);
            drop(phase);
            self.lifecycle.changed.send_replace(());
            debug!(
                domain = self.domain.as_str(),
                ingestor = self.ingestor.as_str(),
                refusal = refusal.as_ref(),
                "a producer restoration was refused for good"
            );
            return false;
        }
        true
    }

    pub(crate) async fn restored(
        self: &StdArc<Self>,
        sent: Answered,
        exchange: Arc<ExchangeRequests>,
        generation: Arc<()>,
    ) -> error_stack::Result<bool, ClientError> {
        let attachment = ProducerAttachment::opened(
            sent,
            &self.request,
            exchange,
            generation.clone(),
            &self.registry,
            self.client.inner.connector.request_timeout(),
        )?;
        let description = &attachment.description;
        let reason = if description.generation != self.pinned.generation {
            Some(ProducerReopenReason::GenerationChanged)
        } else if description.fields != self.pinned.fields {
            Some(ProducerReopenReason::SchemaChanged)
        } else if description.contract != self.pinned.contract
            || description.policy != self.pinned.policy
            || description.grant != self.pinned.grant
        {
            Some(ProducerReopenReason::ContractChanged)
        } else {
            None
        };
        let valid = {
            let mut phase = self.lifecycle.phase.lock();
            let valid = matches!(&*phase, ProducerPhase::Restoring(current) if Arc::ptr_eq(current, &generation));
            if valid {
                if let Some(reason) = reason.clone() {
                    *phase = ProducerPhase::ReopenRequired(reason);
                } else {
                    *phase = ProducerPhase::Active(attachment.clone());
                    // Keep the phase lock while publishing the desired binding. A concurrent
                    // close removes it only after this insertion, so a late open cannot leave
                    // a desired entry behind after the handle was closed.
                    self.registry.bind(self, &attachment);
                }
            }
            valid
        };
        if valid && reason.is_none() {
            if let Some(ended) = attachment.end() {
                self.attachment_ended(&generation, attachment.id, ended);
            }
            self.lifecycle.changed.send_replace(());
            return Ok(true);
        }
        self.lifecycle.changed.send_replace(());
        close_attachment(
            attachment.clone(),
            self.client.inner.connector.request_timeout(),
        )
        .await
        .discarded("a restoration that lost its handle releases its new attachment");
        self.registry.closed(&attachment.generation, attachment.id);
        Ok(false)
    }

    /// Where the producer stands, or `None` while it waits for its restoration.
    fn settlement(&self) -> Option<Settled> {
        if let Some(attachment) = self.current() {
            let Some(end) = attachment.end() else {
                return Some(Settled::Attached(attachment));
            };
            // The end reaches the attachment's signals before it reaches the handle.
            self.attachment_ended(&attachment.generation, attachment.id, end);
        }
        self.end().map(Settled::Ended)
    }

    /// Waits until the producer is attached or ended for good.
    async fn settled(&self) -> Settled {
        loop {
            nervix_primitives::task::consume_budget().await;
            let mut changed = self.lifecycle.changed.subscribe();
            if let Some(settled) = self.settlement() {
                return settled;
            }
            changed
                .changed()
                .await
                .discarded("the producer still holds its restoration notifier");
        }
    }

    fn is_interrupted(&self) -> bool {
        matches!(self.connection(), ProducerConnection::Interrupted)
    }

    /// Restores the producer each time it is interrupted, without a limit of its own: whoever
    /// needs the restoration stops waiting for it once the producer settled or ended, or the
    /// session is poisoned. Returns only when the client knows no server to restore the session on.
    async fn keep_restoring(&self) {
        loop {
            nervix_primitives::task::consume_budget().await;
            let mut changed = self.lifecycle.changed.subscribe();
            if !self.is_interrupted() {
                changed
                    .changed()
                    .await
                    .discarded("the producer still holds its restoration notifier");
                continue;
            }
            match self.client.restore_in_turn(|| self.is_interrupted()).await {
                Ok(SessionRecovery::Ready) => {}
                Ok(SessionRecovery::Unavailable) => return,
                Err(error) => debug!(
                    domain = self.domain.as_str(),
                    ingestor = self.ingestor.as_str(),
                    error = %format_args!("{error:#}"),
                    "a session with an unsent batch could not be restored yet"
                ),
            }
        }
    }

    /// The attachment that follows one that ended, or the outcome of a batch no attachment will
    /// carry.
    async fn next_attachment(&self) -> Result<Arc<ProducerAttachment>, ProducerOutcome> {
        let poison = &self.client.inner.events.emitters.poison;
        nervix_primitives::select! {
            biased;
            settled = self.settled() => match settled {
                Settled::Attached(attachment) => Ok(attachment),
                Settled::Ended(end) => Err(ProducerOutcome::not_sent(format!(
                    "the producer ended: {end:?}"
                ))),
            },
            // A poisoned session opens no other, so nothing would ever restore the producer.
            fatal = poison.poisoned() => Err(ProducerOutcome::not_sent(format!("{fatal:#}"))),
            () = self.keep_restoring() => Err(ProducerOutcome::not_sent(
                "the session ended, and the client knows no server to restore the producer on"
                    .to_string(),
            )),
        }
    }

    /// Sends a batch until every row has an outcome: on `attachment`, and on each one after it for
    /// as long as the server holds nothing of the remaining rows.
    ///
    /// When the server answers some suffix as [`ClientRowResult::NotTaken`], the producer slices
    /// those rows out of the batch, waits for admission to open, asks for fresh credit, and sends
    /// them as the continuation of the same submission ahead of any later batch of this producer.
    async fn deliver(
        &self,
        id: SubmissionId,
        attachment: Arc<ProducerAttachment>,
        batch: Bytes,
    ) -> ProducerOutcome {
        let _guard = self.order.guard(id);
        let mut attachment = attachment;
        let mut current_ipc = batch;
        let mut original_row_count: Option<NonZeroU32> = None;
        let mut row_map: Option<Vec<u32>> = None;
        let mut settled_incomplete: BTreeMap<u32, ClientRowResult> = BTreeMap::new();
        let mut has_continuation = false;
        let mut retry_after_refusal = false;

        loop {
            nervix_primitives::task::consume_budget().await;
            let policy = attachment.description.policy;
            let mut backoff = policy.retry_backoff;
            let delivery = loop {
                nervix_primitives::task::consume_budget().await;
                let suspended_now =
                    *attachment.signals.admission.borrow() == ClientProducerAdmission::Suspended;
                if suspended_now {
                    retry_after_refusal = true;
                }
                self.order
                    .wait_for_turn(id, retry_after_refusal && !has_continuation)
                    .await;
                if attachment.admitting().await.is_err() {
                    break Delivery::Unsent;
                }
                // Re-check after waiting for admission so a continuation of an earlier submission
                // that arrived during the suspension always goes ahead of this batch.
                self.order
                    .wait_for_turn(id, retry_after_refusal && !has_continuation)
                    .await;
                if *attachment.signals.admission.borrow() != ClientProducerAdmission::Open {
                    continue;
                }
                match attachment
                    .attempt(&current_ipc, || self.order.mark_sent_initial(id))
                    .await
                {
                    Attempt::Answered(outcome) => break Delivery::Resolved(outcome),
                    Attempt::Refused => {
                        retry_after_refusal = true;
                    }
                    Attempt::Ending => {
                        attachment.ended().await;
                        break Delivery::Unsent;
                    }
                    Attempt::Lost => {
                        break Delivery::Resolved(ProducerOutcome::OutcomeUnknown {
                            cause: SubmissionUncertainty::SessionLost,
                            message: "the session ended before the batch's outcome arrived"
                                .to_string(),
                        });
                    }
                }
                // If admission already transitioned to Suspended, return to the top of the loop
                // and wait directly for ProducerAdmissionChanged(Open) instead of sleeping an
                // extra backoff after a rate-limit pause.
                if *attachment.signals.admission.borrow() == ClientProducerAdmission::Suspended {
                    continue;
                }
                let mut admission = attachment.signals.admission.subscribe();
                nervix_primitives::select! {
                    () = nervix_primitives::declare_timer!(pacing, "Re-sends a batch the server did not admit for now", nervix_primitives::time::sleep(backoff)) => {}
                    changed = admission.changed() => {
                        changed.discarded("the attachment holds the sender of its admission");
                    }
                    () = attachment.ended() => break Delivery::Unsent,
                }
                backoff = next_backoff(backoff, policy.retry_max_backoff);
            };

            match delivery {
                Delivery::Unsent => match self.next_attachment().await {
                    Ok(next) => {
                        attachment = next;
                        retry_after_refusal = true;
                        continue;
                    }
                    Err(not_sent) => {
                        if has_continuation {
                            return finalize_with_not_taken(
                                original_row_count
                                    .verified("a continuation recorded the original row count"),
                                settled_incomplete,
                                row_map.as_deref().verified(
                                    "a continuation records the remaining original row indices",
                                ),
                            );
                        }
                        return not_sent;
                    }
                },
                Delivery::Resolved(ProducerOutcome::Completed) => {
                    if settled_incomplete.is_empty() {
                        return ProducerOutcome::Completed;
                    }
                    return finalize_settled(
                        original_row_count
                            .verified("settled incomplete rows recorded the original row count"),
                        settled_incomplete,
                    );
                }
                Delivery::Resolved(ProducerOutcome::Rows(rows)) => {
                    let original_rows = *original_row_count.get_or_insert(rows.row_count);
                    let mut not_taken_positions = Vec::new();
                    for entry in rows.incomplete {
                        if matches!(entry.result, ClientRowResult::NotTaken) {
                            not_taken_positions.push(entry.row);
                        } else {
                            let original = match &row_map {
                                Some(map) => {
                                    let position: usize = entry.row.arch_into();
                                    map[position]
                                }
                                None => entry.row,
                            };
                            settled_incomplete.insert(original, entry.result);
                        }
                    }
                    if not_taken_positions.is_empty() {
                        if settled_incomplete.is_empty() {
                            return ProducerOutcome::Completed;
                        }
                        return finalize_settled(original_rows, settled_incomplete);
                    }
                    let current_rows = rows.row_count.get();
                    let next_ipc = if u32::try_from(not_taken_positions.len()) == Ok(current_rows) {
                        Some(current_ipc.clone())
                    } else {
                        slice_not_taken_ipc(&current_ipc, &not_taken_positions, current_rows)
                    };
                    let Some(next_ipc) = next_ipc else {
                        // Without Arrow slicing (or on non-contiguous synthetic wire input),
                        // return the exact row outcomes rather than dropping rows.
                        for position in not_taken_positions {
                            let original = match &row_map {
                                Some(map) => {
                                    let index: usize = position.arch_into();
                                    map[index]
                                }
                                None => position,
                            };
                            settled_incomplete.insert(original, ClientRowResult::NotTaken);
                        }
                        return finalize_settled(original_rows, settled_incomplete);
                    };
                    let next_map: Vec<u32> = not_taken_positions
                        .into_iter()
                        .map(|position| match &row_map {
                            Some(map) => {
                                let index: usize = position.arch_into();
                                map[index]
                            }
                            None => position,
                        })
                        .collect();
                    current_ipc = next_ipc;
                    row_map = Some(next_map);
                    has_continuation = true;
                    self.order.mark_continuing(id);
                }
                Delivery::Resolved(ProducerOutcome::NotAdmitted {
                    refusal: ClientSubmissionRefusal::ProducerEnded,
                    ..
                }) if has_continuation => {
                    return finalize_with_not_taken(
                        original_row_count
                            .verified("a continuation recorded the original row count"),
                        settled_incomplete,
                        row_map
                            .as_deref()
                            .verified("a continuation records the remaining original row indices"),
                    );
                }
                Delivery::Resolved(other) => return other,
            }
        }
    }

    /// The attachment a new batch is sent on, which restores a lost session within the client's
    /// retry budget. A poisoned session opens no other, so it takes no new batch.
    async fn attachment(&self) -> error_stack::Result<Arc<ProducerAttachment>, ProducerError> {
        let poison = &self.client.inner.events.emitters.poison;
        nervix_primitives::select! {
            biased;
            fatal = poison.poisoned() => Err(fatal.change_context(ProducerError::Fatal)),
            attached = self.attached() => attached,
        }
    }

    /// Restores the producer until it is attached, ended or out of the client's retry budget.
    async fn attached(&self) -> error_stack::Result<Arc<ProducerAttachment>, ProducerError> {
        loop {
            nervix_primitives::task::consume_budget().await;
            let mut changed = self.lifecycle.changed.subscribe();
            match self.settlement() {
                Some(Settled::Attached(attachment)) => return Ok(attachment),
                Some(Settled::Ended(end)) => return Err(Report::new(ProducerError::Ended(end))),
                None => {}
            }
            let recovered = self
                .client
                .recover_session(RecoveryMode::IfClosed, RecoveryDeadline::RetryBudget)
                .await;
            if !matches!(recovered, Ok(SessionRecovery::Ready)) {
                return Err(Report::new(ProducerError::SessionUnavailable));
            }
            self.client
                .restore_interrupted_endpoints()
                .await
                .change_context(ProducerError::SessionUnavailable)?;
            if let Some(attachment) = self.current() {
                return Ok(attachment);
            }
            changed
                .changed()
                .await
                .discarded("the producer still holds its restoration notifier");
        }
    }

    fn stop(&self) -> Option<Arc<ProducerAttachment>> {
        let current = self.lifecycle.close();
        self.registry.unbind(self, current.as_deref());
        if let Some(attachment) = &current {
            self.registry.closed(&attachment.generation, attachment.id);
        }
        self.slots.close();
        current
    }
}

impl ProducerAttachment {
    fn opened(
        sent: Answered,
        request: &OpenIngestorRequest,
        exchange: Arc<ExchangeRequests>,
        generation: Arc<()>,
        registry: &ProducerRegistry,
        deadline: Duration,
    ) -> error_stack::Result<Arc<Self>, ClientError> {
        let Answered { request_id, body } = sent;
        let ReplyBody::OpenIngestor(outcome) = body else {
            return Err(Report::new(ClientError::unexpected_reply(
                RequestKind::OpenIngestor,
                body,
            )));
        };
        let opened = match outcome.disposition {
            OpenIngestorDisposition::Opened(opened) => opened,
            OpenIngestorDisposition::Refused { refusal, .. } => {
                return Err(Report::new(ClientError::ProducerRefused {
                    refusal,
                    message: outcome.message,
                }));
            }
        };
        let id = ProducerId::opened_by(request_id);
        let Some(signals) = registry.signals(&generation, id) else {
            // The exchange ended between the reply and this read, which ended the producer too.
            return Err(Report::new(ClientError::SessionClosed));
        };
        let attachment = Arc::new(Self {
            id,
            description: opened.description,
            exchange,
            generation,
            signals,
        });
        // An inconsistent reply may still represent a server attachment. Release that attachment
        // before returning the protocol error, including when this was a cancelled initial open.
        if opened.domain != request.domain
            || opened.ingestor != request.ingestor
            || attachment.description.grant.batches > request.limits.batches
            || attachment.description.grant.bytes > request.limits.bytes
        {
            Self::discard(attachment, registry.clone(), deadline);
            return Err(Report::new(ClientError::UnexpectedReply {
                request: RequestKind::OpenIngestor,
            }));
        }
        Ok(attachment)
    }

    fn discard(attachment: Arc<Self>, registry: ProducerRegistry, deadline: Duration) {
        let poison = attachment.exchange.poison.clone();
        poison.spawn("a refused producer's release", async move {
            close_attachment(attachment.clone(), deadline)
                .await
                .discarded("an invalid producer open still releases its attachment");
            registry.closed(&attachment.generation, attachment.id);
        });
    }

    fn end(&self) -> Option<ProducerEnd> {
        self.signals.end.borrow().clone()
    }

    /// Waits until the attachment ended.
    async fn ended(&self) {
        if let ProducerEndWatch::Running(mut end) = self.signals.watch_end() {
            end.changed()
                .await
                .assured("the attachment holds the sender of its end");
        }
    }

    /// Ends the exchange once it takes no more frames, as any request that finds it so does. Its
    /// reader then ends every attachment it carried.
    fn exchange_stopped(&self) {
        self.exchange.pending.lock().close();
    }

    /// Waits until the producer's batches are admitted, or until it ends.
    async fn admitting(&self) -> Result<(), ProducerEnd> {
        let mut admission = self.signals.admission.subscribe();
        let mut end = self.signals.end.subscribe();
        loop {
            nervix_primitives::task::consume_budget().await;
            if let Some(ended) = end.borrow_and_update().clone() {
                return Err(ended);
            }
            if let ClientProducerAdmission::Open = *admission.borrow_and_update() {
                return Ok(());
            }
            nervix_primitives::select! {
                changed = admission.changed() => changed.assured("the producer holds the sender of its admission"),
                changed = end.changed() => changed.assured("the producer holds the sender of its end"),
            }
        }
    }

    /// Asks the server for credit to send `batch`, and waits until it is granted or not.
    async fn credit(&self, batch: &Bytes) -> CreditAnswer {
        let bytes: u64 = batch.len().arch_into();
        let bytes = NonZeroU64::new(bytes)
            .verified("a submitted batch is never empty, which `Producer::submit` checked");
        let request = ClientRequest::ProducerCredit(ProducerCreditRequest {
            producer: self.id,
            bytes,
        });
        let Some(mut registered) = self.exchange.register_for(&request) else {
            self.exchange_stopped();
            return CreditAnswer::Ending;
        };
        let credit = ProducerCreditId::requested_by(registered.request_id);
        let message = ClientMessage {
            request_id: registered.request_id,
            request,
            progress: None,
        };
        let frame = match message.encode(&self.exchange.limits) {
            Ok(frame) => frame,
            Err(error) => {
                return CreditAnswer::Refused(ProducerOutcome::not_sent(format!(
                    "the credit request does not fit a session frame: {}",
                    error.current_context()
                )));
            }
        };
        if self.exchange.frames.send(frame).await.is_err() {
            self.exchange_stopped();
            return CreditAnswer::Ending;
        }
        match registered.receive().await {
            Some(ReplyBody::ProducerCredit(outcome)) => match outcome.disposition {
                ProducerCreditDisposition::Granted => CreditAnswer::Granted(credit),
                ProducerCreditDisposition::NotGranted(ProducerCreditRefusal::ProducerEnded) => {
                    CreditAnswer::Ending
                }
                ProducerCreditDisposition::NotGranted(ProducerCreditRefusal::BatchTooLarge) => {
                    CreditAnswer::Refused(ProducerOutcome::NotAdmitted {
                        refusal: ClientSubmissionRefusal::InvalidBatch(ClientBatchDefect::TooLarge),
                        message: outcome.message,
                    })
                }
            },
            Some(ReplyBody::Rejected(rejected)) => {
                CreditAnswer::Refused(ProducerOutcome::not_sent(rejected.message))
            }
            Some(_) => CreditAnswer::Refused(ProducerOutcome::not_sent(
                "the server answered the credit request with a reply of another kind".to_string(),
            )),
            None => CreditAnswer::Ending,
        }
    }

    /// Sends one attempt of a batch under credit granted for it, and waits for its outcome.
    async fn attempt(&self, batch: &Bytes, on_sent: impl FnOnce()) -> Attempt {
        let credit = match self.credit(batch).await {
            CreditAnswer::Granted(credit) => credit,
            CreditAnswer::Refused(outcome) => return Attempt::Answered(outcome),
            CreditAnswer::Ending => return Attempt::Ending,
        };
        let request = ClientRequest::SubmitBatch(SubmitBatchRequest {
            producer: self.id,
            credit,
            batch: batch.clone(),
        });
        let Some(mut registered) = self
            .exchange
            .register_submission(&request, self.description.grant.max_batch_rows)
        else {
            self.exchange_stopped();
            return Attempt::Ending;
        };
        let message = ClientMessage {
            request_id: registered.request_id,
            request,
            progress: None,
        };
        let frame = match message.encode(&self.exchange.limits) {
            Ok(frame) => frame,
            Err(error) => {
                return Attempt::Answered(ProducerOutcome::not_sent(format!(
                    "the batch does not fit a session frame: {}",
                    error.current_context()
                )));
            }
        };
        if self.exchange.frames.send(frame).await.is_err() {
            self.exchange_stopped();
            return Attempt::Ending;
        }
        on_sent();
        match registered.receive().await {
            Some(ReplyBody::Submission(answer)) => Attempt::answered(answer),
            Some(ReplyBody::Rejected(rejected)) => {
                Attempt::Answered(ProducerOutcome::not_sent(rejected.message))
            }
            Some(_) => Attempt::Answered(ProducerOutcome::not_sent(
                "the server answered the batch with a reply of another kind".to_string(),
            )),
            None => Attempt::Lost,
        }
    }
}

fn finalize_settled(
    row_count: NonZeroU32,
    settled: BTreeMap<u32, ClientRowResult>,
) -> ProducerOutcome {
    ProducerOutcome::Rows(Box::new(ClientSubmissionRows {
        row_count,
        incomplete: settled
            .into_iter()
            .map(|(row, result)| ClientRowOutcome { row, result })
            .collect(),
    }))
}

fn finalize_with_not_taken(
    row_count: NonZeroU32,
    mut settled: BTreeMap<u32, ClientRowResult>,
    remaining: &[u32],
) -> ProducerOutcome {
    for &row in remaining {
        settled.insert(row, ClientRowResult::NotTaken);
    }
    finalize_settled(row_count, settled)
}

/// Slices a contiguous suffix of `NotTaken` rows out of `ipc` as a fresh canonical Arrow IPC
/// stream. Returns `None` when the `arrow` feature is disabled, the positions are not a contiguous
/// suffix, or the IPC bytes cannot be decoded into one batch.
#[cfg(feature = "arrow")]
fn slice_not_taken_ipc(ipc: &Bytes, positions: &[u32], current_rows: u32) -> Option<Bytes> {
    let first = *positions.first()?;
    let expected_len = current_rows.checked_sub(first)?;
    if u32::try_from(positions.len()).ok()? != expected_len {
        return None;
    }
    for (offset, &row) in positions.iter().enumerate() {
        let expected = first.checked_add(u32::try_from(offset).ok()?)?;
        if row != expected {
            return None;
        }
    }
    let reader = arrow_ipc::reader::StreamReader::try_new(std::io::Cursor::new(ipc), None).ok()?;
    let schema = reader.schema();
    let start: usize = first.arch_into();
    let end = start.checked_add(expected_len.arch_into())?;
    let mut seen: usize = 0;
    let mut sliced_batches = Vec::new();
    for next in reader {
        let batch = next.ok()?;
        let batch_rows = batch.num_rows();
        let batch_end = seen.checked_add(batch_rows)?;
        let overlap_start = start.max(seen);
        let overlap_end = end.min(batch_end);
        if overlap_start < overlap_end {
            sliced_batches.push(batch.slice(overlap_start - seen, overlap_end - overlap_start));
        }
        seen = batch_end;
    }
    if seen != usize::try_from(current_rows).ok()? || sliced_batches.is_empty() {
        return None;
    }
    if sliced_batches.len() == 1 {
        return ProducerBatch::from_record_batch(&sliced_batches[0])
            .ok()
            .map(|batch| batch.ipc);
    }
    let mut encoded = Vec::new();
    let mut writer = arrow_ipc::writer::StreamWriter::try_new(&mut encoded, &schema).ok()?;
    for batch in &sliced_batches {
        writer.write(batch).ok()?;
    }
    writer.finish().ok()?;
    Some(Bytes::from(encoded))
}

#[cfg(not(feature = "arrow"))]
fn slice_not_taken_ipc(_ipc: &Bytes, _positions: &[u32], _current_rows: u32) -> Option<Bytes> {
    None
}

/// The delay after `current` that the retry policy allows: twice as long, up to `maximum`.
fn next_backoff(current: Duration, maximum: Duration) -> Duration {
    let doubled = nervix_primitives::expect_lint!(
        nervix::hidden_tunable,
        "the producer's retry backoff keeps doubling until its repair task decides how it grows \
         https://app.clickup.com/t/86bd8j4cq",
        current.checked_mul(2)
    );
    match doubled {
        Some(doubled) => doubled.min(maximum),
        None => maximum,
    }
}

impl Producer {
    /// The producer's identity within its session.
    pub fn id(&self) -> ProducerId {
        match self.inner.current() {
            Some(attachment) => attachment.id,
            None => self.inner.initial_id,
        }
    }

    pub fn domain(&self) -> &DomainName {
        &self.inner.domain
    }

    pub fn ingestor(&self) -> &IngestorName {
        &self.inner.ingestor
    }

    /// The original open description. Its schema, domain generation, endpoint contract, policy,
    /// and grant are pinned across restoration. Its attachment and admission are snapshots of the
    /// first open; use [`Producer::id`] and [`Producer::admission`] for their current values.
    pub fn description(&self) -> &ClientProducerDescription {
        &self.inner.pinned
    }

    /// Whether the handle has an attachment, is waiting for one, or needs an explicit new open.
    pub fn connection(&self) -> ProducerConnection {
        self.inner.connection()
    }

    /// Whether the producer's batches are admitted right now.
    pub fn admission(&self) -> ClientProducerAdmission {
        let Some(attachment) = self.inner.current() else {
            return ClientProducerAdmission::Suspended;
        };
        *attachment.signals.admission.borrow()
    }

    /// How the producer ended, or `None` while it is open.
    pub fn end(&self) -> Option<ProducerEnd> {
        self.inner.end()
    }

    /// Waits for credit, submits one batch, and returns its terminal outcome.
    ///
    /// The producer keeps a batch the server holds nothing of. It sends the batch again after the
    /// declared backoff when admission is suspended or the node is busy, and on its next attachment
    /// when the one it submitted the batch on ended first; it restores that attachment by itself.
    /// The wait has no limit of its own. Cancelling it leaves the submission with the producer,
    /// which [`Producer::pending_submissions`] lists and [`Producer::rejoin`] resumes.
    pub async fn send(
        &self,
        batch: ProducerBatch,
    ) -> error_stack::Result<ProducerOutcome, ProducerError> {
        let id = self.submit(batch).await?;
        self.rejoin(id).await
    }

    /// Waits for credit and submits one batch, returning its identity once the producer holds it.
    /// Its outcome is observed through [`Producer::rejoin`].
    pub async fn submit(
        &self,
        batch: ProducerBatch,
    ) -> error_stack::Result<SubmissionId, ProducerError> {
        let ProducerBatch { ipc } = batch;
        if ipc.is_empty() {
            return Err(Report::new(ProducerError::EmptyBatch));
        }
        loop {
            nervix_primitives::task::consume_budget().await;
            let attachment = self.inner.attachment().await?;
            let limit = attachment.description.grant.max_batch_bytes.get();
            let size: u64 = ipc.len().arch_into();
            if size > limit {
                return Err(Report::new(ProducerError::BatchTooLarge {
                    size: ipc.len(),
                    limit,
                }));
            }
            let bytes = u32::try_from(ipc.len()).assured(
                "a batch within the granted bytes, which one session's budget bounds, fits u32",
            );
            let mut end = match attachment.signals.watch_end() {
                ProducerEndWatch::Ended(ended) => {
                    self.inner
                        .attachment_ended(&attachment.generation, attachment.id, ended);
                    continue;
                }
                ProducerEndWatch::Running(end) => end,
            };
            let credit = nervix_primitives::select! {
                acquired = self.inner.slots.credit(bytes) => {
                    let Some(credit) = acquired else {
                        let ended = attachment.end().unwrap_or(ProducerEnd::Closed);
                        return Err(Report::new(ProducerError::Ended(ended)));
                    };
                    Some(credit)
                }
                changed = end.changed() => {
                    changed.assured("the producer holds the sender of its end");
                    let ended = attachment.end().unwrap_or(ProducerEnd::Closed);
                    self.inner.attachment_ended(&attachment.generation, attachment.id, ended);
                    None
                }
            };
            let Some(credit) = credit else {
                continue;
            };
            let id = self.inner.slots.hold();
            self.inner.order.register(id);
            let inner = self.inner.clone();
            let poison = attachment.exchange.poison.clone();
            poison.spawn("a producer's delivery", async move {
                let submission = inner.slots.unresolved(id, credit);
                let outcome = inner.deliver(id, attachment, ipc).await;
                submission.resolve(outcome);
            });
            return Ok(id);
        }
    }

    /// Waits for a submission's terminal outcome and takes it, which returns its credit.
    pub async fn rejoin(
        &self,
        id: SubmissionId,
    ) -> error_stack::Result<ProducerOutcome, ProducerError> {
        self.inner.slots.rejoin(id).await
    }

    /// Every submission the producer holds, in submission order, with the outcome of each that has
    /// one.
    pub fn pending_submissions(&self) -> Vec<PendingSubmission> {
        self.inner.slots.pending()
    }

    /// Lets go of a submission. A resolved one returns its outcome and its credit now; an unresolved
    /// one returns its credit once its outcome arrives, and nobody observes that outcome.
    pub fn release(
        &self,
        id: SubmissionId,
    ) -> error_stack::Result<Option<ProducerOutcome>, ProducerError> {
        self.inner.slots.release(id)
    }

    /// Stops admission for the producer and waits until the server released it. Every batch the
    /// producer sent has its outcome by then, and a batch the server holds nothing of ends as not
    /// admitted.
    ///
    /// Only the first close releases the attachment; a later one, or one while the producer waits
    /// to be restored, finds nothing attached and returns at once. A caller that stops waiting
    /// leaves the release running.
    pub async fn close(&self) -> error_stack::Result<(), ClientError> {
        let Some(attachment) = self.inner.stop() else {
            return Ok(());
        };
        let deadline = self.inner.client.inner.connector.request_timeout();
        let poison = attachment.exchange.poison.clone();
        poison
            .run_to_its_end("a producer's close", close_attachment(attachment, deadline))
            .await?
    }
}

impl Drop for Producer {
    fn drop(&mut self) {
        // A producer the application closed, or one waiting to be restored, has no attachment
        // left to release.
        let Some(attachment) = self.inner.stop() else {
            return;
        };
        let Ok(runtime) = nervix_primitives::runtime::Handle::try_current() else {
            return;
        };
        let deadline = self.inner.client.inner.connector.request_timeout();
        let poison = attachment.exchange.poison.clone();
        poison.spawn_detached_on(&runtime, "a dropped producer's release", async move {
            // A producer dropped by its application is released without anyone waiting for it.
            close_attachment(attachment, deadline)
                .await
                .discarded("a dropped producer's close has nobody left to tell");
        });
    }
}

#[cfg(feature = "arrow")]
mod arrow_batch {
    //! Encoding a record batch as the canonical stream a producer submits.

    use arrow_array::RecordBatch;
    use arrow_ipc::writer::StreamWriter;
    use arrow_schema::Schema;
    use bytes::Bytes;
    use error_stack::Report;
    use nervix_models::SchemaField;

    use super::{Producer, ProducerBatch, ProducerError};

    impl ProducerBatch {
        /// Writes `batch` as one canonical Arrow IPC stream: its schema, the batch and the
        /// end-of-stream marker, uncompressed.
        pub fn from_record_batch(batch: &RecordBatch) -> error_stack::Result<Self, ProducerError> {
            let mut writer = StreamWriter::try_new(Vec::new(), batch.schema_ref())
                .map_err(|error| Report::new(ProducerError::Encode).attach_printable(error))?;
            writer
                .write(batch)
                .map_err(|error| Report::new(ProducerError::Encode).attach_printable(error))?;
            writer
                .finish()
                .map_err(|error| Report::new(ProducerError::Encode).attach_printable(error))?;
            let bytes = writer
                .into_inner()
                .map_err(|error| Report::new(ProducerError::Encode).attach_printable(error))?;
            Ok(Self {
                ipc: Bytes::from(bytes),
            })
        }
    }

    impl Producer {
        /// The Arrow schema every batch of this producer carries: the ingestor's input schema in
        /// declared order, without metadata.
        pub fn arrow_schema(&self) -> Schema {
            SchemaField::arrow_schema(&self.description().fields)
        }

        /// Checks `batch` against the producer's schema and row limit and writes it as the
        /// canonical stream, without sending it.
        pub fn batch(
            &self,
            batch: &RecordBatch,
        ) -> error_stack::Result<ProducerBatch, ProducerError> {
            let expected = self.arrow_schema();
            if batch.schema_ref().as_ref() != &expected {
                return Err(Report::new(ProducerError::SchemaMismatch));
            }
            let limit = self.description().grant.max_batch_rows.get();
            let rows = batch.num_rows();
            let within = match u32::try_from(rows) {
                Ok(rows) => rows <= limit,
                Err(_) => false,
            };
            if !within {
                return Err(Report::new(ProducerError::TooManyRows { rows, limit }));
            }
            ProducerBatch::from_record_batch(batch)
        }
    }
}

#[cfg(all(test, feature = "shuttle"))]
mod shuttle_tests {
    use std::num::NonZeroU64;

    use nervix_client_wire::RequestId;
    use nervix_model_harness::shuttle::check_random_and_pct;

    use super::*;

    /// A submission checks whether its producer ended while the application closes it: the
    /// submission sees the end, or its wait for the end observes it.
    #[test]
    fn shuttle_a_submission_racing_its_producers_end_observes_the_end() {
        check_random_and_pct(|| {
            shuttle::future::block_on(async {
                let registry = ProducerRegistry::default();
                let generation = Arc::new(());
                let producer = ProducerId::opened_by(RequestId::new(NonZeroU64::MIN));
                registry.opened(&generation, producer, ClientProducerAdmission::Open);
                let signals = registry
                    .signals(&generation, producer)
                    .assured("the producer was registered above");
                let submitting = nervix_primitives::task::spawn(async move {
                    match signals.watch_end() {
                        ProducerEndWatch::Ended(_) => {}
                        ProducerEndWatch::Running(mut end) => {
                            end.changed()
                                .await
                                .assured("the signals keep the sender of the producer's end");
                        }
                    }
                });
                let closing = nervix_primitives::task::spawn(async move {
                    registry.closed(&generation, producer);
                });
                closing
                    .await
                    .assured("the closing side only closes the producer");
                submitting
                    .await
                    .assured("the submitting side only waits for the end");
            });
        });
    }

    #[test]
    fn shuttle_close_fences_a_producer_restore_started_on_the_same_exchange() {
        check_random_and_pct(|| {
            shuttle::future::block_on(async {
                let lifecycle = StdArc::new(ProducerLifecycle::new(ProducerPhase::Interrupted));
                let generation = Arc::new(());
                let restoring = {
                    let lifecycle = lifecycle.clone();
                    let generation = generation.clone();
                    nervix_primitives::task::spawn(
                        async move { lifecycle.begin_restore(&generation) },
                    )
                };
                let closing = {
                    let lifecycle = lifecycle.clone();
                    nervix_primitives::task::spawn(async move { lifecycle.close() })
                };
                assert!(restoring.await.is_ok());
                assert!(matches!(closing.await, Ok(None)));
                assert_eq!(lifecycle.connection(), ProducerConnection::Closed);
                assert!(!lifecycle.begin_restore(&Arc::new(())));
            });
        });
    }

    #[test]
    fn shuttle_close_fences_a_producer_restore_interrupted_by_another_loss() {
        check_random_and_pct(|| {
            shuttle::future::block_on(async {
                let generation = Arc::new(());
                let lifecycle = StdArc::new(ProducerLifecycle::new(ProducerPhase::Restoring(
                    generation.clone(),
                )));
                let ending = {
                    let lifecycle = lifecycle.clone();
                    let generation = generation.clone();
                    nervix_primitives::task::spawn(async move {
                        lifecycle.exchange_ended(&generation);
                    })
                };
                let closing = {
                    let lifecycle = lifecycle.clone();
                    nervix_primitives::task::spawn(async move { lifecycle.close() })
                };
                assert!(ending.await.is_ok());
                assert!(matches!(closing.await, Ok(None)));
                assert_eq!(lifecycle.connection(), ProducerConnection::Closed);
                assert!(!lifecycle.begin_restore(&Arc::new(())));
            });
        });
    }
}

#[cfg(all(test, feature = "shuttle"))]
mod unsent_shuttle_tests;

#[cfg(test)]
#[path = "producer_tests.rs"]
mod tests;
