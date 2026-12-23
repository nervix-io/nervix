//! Application consumers of native client emitter output.
//!
//! Layer: edges.
//! - **Owns.** Desired emitter consumers across session exchanges, reading Arrow deliveries,
//!   keeping a read whose caller stopped waiting for the next read of the same attachment,
//!   settling each attempt only through the attachment that delivered it, and closing attachments.
//! - **Depends on.** The session request exchange and typed consumer wire contract.
//! - **Must not know.** Which node executes the emitter or how its output is produced.
//!
//! The server assigns an attempt to the consumer before any read asks for it, and the attempt's
//! ACK timeout runs from then; a read the server answers with a batch hands that attempt to the
//! client. A caller that stops waiting for a read therefore parks it with its consumer, and the
//! next read of the same attachment takes it over instead of asking for another batch, so a
//! cancelled wait never strands an attempt until its ACK timeout ends the consumer.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use std::{
    collections::{BTreeMap, VecDeque},
    time::Duration,
};

use bytes::Bytes;
use error_stack::{Report, ResultExt as _};
use meticulous::OptionExt as _;
use nervix_client_wire::{
    ClientRequest, CloseEmitterRequest, ConsumerId, EmitterBatchDecision, EmitterCloseDisposition,
    EmitterOpenRefusal, EmitterOpened, EmitterSettlement, OpenEmitterDisposition,
    OpenEmitterRequest, ReadEmitterBatchRequest, ReadEmitterDisposition, ReplyBody,
    SettleEmitterBatchRequest,
};
use nervix_models::{
    ClientConsumerLimits, DomainName, EmitterName, RelayName, SchemaField, Timestamp,
};
use nervix_primitives::sync::{
    Arc, StdArc, StdWeak,
    atomic::{AtomicBool, Ordering},
    blocking::Mutex as SyncMutex,
    oneshot, watch,
};
use nervix_recovery::Discarded as _;
use tracing::debug;
use uuid::Uuid;

use crate::{
    client::{Client, RecoveryDeadline, RecoveryMode, SessionRecovery},
    error::{ClientError, RequestKind},
    exchange::{ExchangeRequests, PendingRequest},
    producer::{Answered, request_on_exchange, send_on_exchange},
};

struct ConsumerAttachment {
    id: ConsumerId,
    #[cfg(feature = "arrow")]
    description: EmitterOpened,
    exchange: Arc<ExchangeRequests>,
    generation: Arc<()>,
    closed: AtomicBool,
}

pub(crate) struct ConsumerHandle {
    client: Client,
    request: OpenEmitterRequest,
    pinned: EmitterOpened,
    registry: DesiredConsumers,
    initial_id: ConsumerId,
    lifecycle: ConsumerLifecycle,
    parked: ParkedReads,
}

/// Reads whose callers stopped waiting before their replies arrived, oldest first. Each is taken
/// over by a later read of its attachment; the rest end with their attachment.
#[derive(Default)]
struct ParkedReads {
    reads: SyncMutex<VecDeque<ParkedRead>>,
}

/// A batch read sent on one attachment, whose reply nobody waits for right now.
struct ParkedRead {
    attachment: Arc<ConsumerAttachment>,
    request: PendingRequest,
}

/// The wait for one read's reply. Dropping it before the reply arrives parks the read with its
/// consumer.
struct WaitingRead<'a> {
    handle: &'a ConsumerHandle,
    read: Option<ParkedRead>,
}

/// The selected primitive owner of a desired consumer's attachment and close fence. It is kept
/// independent of the transport so its state transitions can be checked under Shuttle.
struct ConsumerLifecycle {
    state: SyncMutex<ConsumerState>,
    changed: watch::Sender<()>,
}

/// What the consumer's lock guards. The phase and the gap still to report change together, so the
/// end of an exchange, the decision a read's reply makes, and the next read's report of the gap are
/// ordered by the lock and report each gap exactly once.
struct ConsumerState {
    phase: ConsumerPhase,
    /// The first read after an attachment gap reports it before any restored delivery.
    interruption_pending: bool,
}

enum ConsumerPhase {
    Active(Arc<ConsumerAttachment>),
    Interrupted,
    Restoring(Arc<()>),
    ReopenRequired(ConsumerReopenReason),
    Closed,
}

/// Where a read starts, decided under the consumer's lock together with the gap it reports first.
enum ReadStart {
    /// The attachment ended since a read last reported a gap: this read reports it.
    Gap,
    /// The read goes through this attachment.
    Attached(Arc<ConsumerAttachment>),
    Closed,
    ReopenRequired(ConsumerReopenReason),
    /// The session has to recover and restore an attachment before the read.
    Unattached,
}

/// Why a consumer must explicitly open a new endpoint instead of following its former one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConsumerReopenReason {
    DomainStopped,
    EndpointRemoved,
    SchemaChanged,
    ContractChanged,
    GenerationChanged,
    Refused(EmitterOpenRefusal),
    ProtocolViolated,
}

/// Connectivity of a consumer handle, independently of deliveries already given to the caller.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConsumerConnection {
    Active,
    Interrupted,
    Restoring,
    ReopenRequired,
    Closed,
}

#[derive(Clone, Default)]
pub(crate) struct DesiredConsumers {
    desired: Arc<SyncMutex<BTreeMap<usize, StdWeak<ConsumerHandle>>>>,
}

/// One competing application consumer attached to an emitter on a single session exchange.
pub struct EmitterConsumer {
    inner: StdArc<ConsumerHandle>,
}

/// One Arrow batch attempt. A retry or timeout may deliver the same identity again with a fresh
/// reference; only the current reference can settle it.
pub struct EmitterDelivery {
    inner: Arc<ConsumerAttachment>,
    pub identity: Uuid,
    pub reference: Uuid,
    pub source_relay: RelayName,
    pub branch_fingerprint: Option<[u8; 32]>,
    pub batch: Bytes,
    pub members: u32,
    pub execution_now: Timestamp,
}

impl Client {
    /// Opens a competing consumer with an exact output schema. A lost exchange is restored before
    /// retrying the open. The returned consumer follows an unchanged endpoint across exchanges.
    pub async fn subscribe_emitter(
        &self,
        domain: DomainName,
        emitter: EmitterName,
        expected_fields: Vec<SchemaField>,
        limits: ClientConsumerLimits,
    ) -> error_stack::Result<EmitterConsumer, ClientError> {
        let request = OpenEmitterRequest {
            domain,
            emitter,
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
                    let (exchange, generation) = {
                        let exchange = self.inner.exchange.lock().await;
                        (exchange.requests(), exchange.generation.clone())
                    };
                    let (answer, answered) = oneshot::channel();
                    let request = request.clone();
                    let client = self.clone();
                    let poison = self.inner.events.emitters.poison.clone();
                    poison.spawn("an emitter consumer's open", async move {
                        let result = async {
                            let reply = request_on_exchange(
                                &exchange,
                                ClientRequest::OpenEmitter(request.clone()),
                                RequestKind::OpenEmitter,
                            )
                            .await?;
                            let ReplyBody::OpenEmitter(outcome) = reply.body else {
                                return Err(Report::new(ClientError::unexpected_reply(
                                    RequestKind::OpenEmitter,
                                    reply.body,
                                )));
                            };
                            let description = match outcome.disposition {
                                OpenEmitterDisposition::Opened(opened) => *opened,
                                OpenEmitterDisposition::Refused { refusal, .. } => {
                                    return Err(Report::new(ClientError::ConsumerRefused {
                                        refusal,
                                        message: outcome.message,
                                    }));
                                }
                            };
                            let id = ConsumerId::opened_by(reply.request_id);
                            if description.domain != request.domain
                                || description.emitter != request.emitter
                                || description.fields != request.expected_fields
                                || description.granted.batches > request.limits.batches
                                || description.granted.bytes > request.limits.bytes
                            {
                                close_consumer(
                                    exchange.clone(),
                                    id,
                                    client.inner.connector.request_timeout(),
                                )
                                .await
                                .discarded(
                                    "an invalid consumer open still releases its attachment",
                                );
                                return Err(Report::new(ClientError::UnexpectedReply {
                                    request: RequestKind::OpenEmitter,
                                }));
                            }
                            let attachment = Arc::new(ConsumerAttachment {
                                id,
                                #[cfg(feature = "arrow")]
                                description: description.clone(),
                                exchange,
                                generation,
                                closed: AtomicBool::new(false),
                            });
                            let registry = client.inner.events.emitters.consumers.clone();
                            let inner = StdArc::new(ConsumerHandle {
                                client,
                                request,
                                pinned: description,
                                registry: registry.clone(),
                                initial_id: id,
                                lifecycle: ConsumerLifecycle::new(ConsumerPhase::Active(
                                    attachment.clone(),
                                )),
                                parked: ParkedReads::default(),
                            });
                            registry.register(&inner);
                            if !attachment.exchange.pending.lock().is_open() {
                                inner.exchange_ended(&attachment.generation);
                            }
                            Ok(EmitterConsumer { inner })
                        }
                        .await;
                        if let Err(Ok(consumer)) = answer.send(result) {
                            drop(consumer);
                        }
                    });
                    let attempt = answered
                        .await
                        .unwrap_or_else(|_| Err(Report::new(ClientError::SessionClosed)));
                    let report = match attempt {
                        Ok(consumer) => return Ok(consumer),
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
                Err(Report::new(ClientError::SessionClosed))
            })
        )
        .await;
        opened.unwrap_or_else(|_| Err(Report::new(ClientError::RetryDeadline)))
    }
}

impl DesiredConsumers {
    fn register(&self, handle: &StdArc<ConsumerHandle>) {
        self.desired
            .lock()
            .insert(StdArc::as_ptr(handle).addr(), StdArc::downgrade(handle));
    }

    fn unregister(&self, handle: &ConsumerHandle) {
        self.desired
            .lock()
            .remove(&std::ptr::from_ref(handle).addr());
    }

    pub(crate) fn restorable(&self) -> Vec<StdArc<ConsumerHandle>> {
        let mut desired = self.desired.lock();
        desired.retain(|_, handle| handle.strong_count() > 0);
        desired.values().filter_map(StdWeak::upgrade).collect()
    }

    pub(crate) fn exchange_ended(&self, generation: &Arc<()>) {
        for handle in self.restorable() {
            handle.exchange_ended(generation);
        }
    }
}

async fn close_consumer(
    exchange: Arc<ExchangeRequests>,
    id: ConsumerId,
    deadline: Duration,
) -> error_stack::Result<EmitterCloseDisposition, ClientError> {
    let request = ClientRequest::CloseEmitter(CloseEmitterRequest { consumer: id });
    let reply = nervix_primitives::declare_timer!(
        deadline,
        "Bounds the wait by the operation's deadline",
        nervix_primitives::time::timeout(
            deadline,
            request_on_exchange(&exchange, request, RequestKind::CloseEmitter),
        )
    )
    .await;
    let reply = match reply {
        Ok(reply) => reply,
        Err(_) => {
            exchange.pending.lock().close();
            return Err(Report::new(ClientError::RequestDeadline {
                request: RequestKind::CloseEmitter,
            }));
        }
    }?;
    let ReplyBody::CloseEmitter(outcome) = reply.body else {
        return Err(Report::new(ClientError::unexpected_reply(
            RequestKind::CloseEmitter,
            reply.body,
        )));
    };
    Ok(outcome.disposition)
}

impl ConsumerLifecycle {
    fn new(phase: ConsumerPhase) -> Self {
        let (changed, _) = watch::channel(());
        Self {
            state: SyncMutex::new(ConsumerState {
                phase,
                interruption_pending: false,
            }),
            changed,
        }
    }

    fn connection(&self) -> ConsumerConnection {
        match &self.state.lock().phase {
            ConsumerPhase::Active(_) => ConsumerConnection::Active,
            ConsumerPhase::Interrupted => ConsumerConnection::Interrupted,
            ConsumerPhase::Restoring(_) => ConsumerConnection::Restoring,
            ConsumerPhase::ReopenRequired(_) => ConsumerConnection::ReopenRequired,
            ConsumerPhase::Closed => ConsumerConnection::Closed,
        }
    }

    fn current(&self) -> Option<Arc<ConsumerAttachment>> {
        match &self.state.lock().phase {
            ConsumerPhase::Active(attachment) => Some(attachment.clone()),
            _ => None,
        }
    }

    fn reopen_reason(&self) -> Option<ConsumerReopenReason> {
        match &self.state.lock().phase {
            ConsumerPhase::ReopenRequired(reason) => Some(reason.clone()),
            _ => None,
        }
    }

    fn exchange_ended(&self, generation: &Arc<()>) {
        let mut state = self.state.lock();
        let had_attachment = matches!(&state.phase, ConsumerPhase::Active(_));
        if state.end_exchange(generation) {
            // A replacement exchange that ends before opening the consumer leaves the same gap.
            state.interruption_pending |= had_attachment;
            drop(state);
            self.changed.send_replace(());
        }
    }

    /// Takes the gap an earlier end of the attachment left unreported, if any.
    fn take_interruption(&self) -> bool {
        std::mem::take(&mut self.state.lock().interruption_pending)
    }

    /// Decides where a read starts. A gap still to report comes first, under the same lock that
    /// reads the phase, so a read that starts as its exchange ends reports the gap before any
    /// recovery or restoration begins.
    fn read_start(&self) -> ReadStart {
        let mut state = self.state.lock();
        if std::mem::take(&mut state.interruption_pending) {
            return ReadStart::Gap;
        }
        match &state.phase {
            ConsumerPhase::Active(attachment) => ReadStart::Attached(attachment.clone()),
            ConsumerPhase::Closed => ReadStart::Closed,
            ConsumerPhase::ReopenRequired(reason) => ReadStart::ReopenRequired(reason.clone()),
            ConsumerPhase::Interrupted | ConsumerPhase::Restoring(_) => ReadStart::Unattached,
        }
    }

    /// Whether a reply read on `attachment` arrived after the attachment ended. Such a read reports
    /// the gap itself, so the gap is not reported again.
    fn reply_after_gap(&self, attachment: &Arc<ConsumerAttachment>) -> bool {
        let mut state = self.state.lock();
        if let ConsumerPhase::Active(current) = &state.phase
            && Arc::ptr_eq(current, attachment)
        {
            return false;
        }
        state.interruption_pending = false;
        true
    }

    /// Ends the attachment made on the exchange `generation` because a read on it ended, and
    /// reports the gap through that read.
    fn exchange_ended_by_read(&self, generation: &Arc<()>) {
        let mut state = self.state.lock();
        let ended = state.end_exchange(generation);
        state.interruption_pending = false;
        drop(state);
        if ended {
            self.changed.send_replace(());
        }
    }

    fn begin_restore(&self, generation: &Arc<()>) -> bool {
        let mut state = self.state.lock();
        if !matches!(&state.phase, ConsumerPhase::Interrupted) {
            return false;
        }
        state.phase = ConsumerPhase::Restoring(generation.clone());
        drop(state);
        self.changed.send_replace(());
        true
    }

    fn close(&self) -> Option<Arc<ConsumerAttachment>> {
        let mut state = self.state.lock();
        let attachment = match &state.phase {
            ConsumerPhase::Active(attachment) => Some(attachment.clone()),
            _ => None,
        };
        state.phase = ConsumerPhase::Closed;
        drop(state);
        if let Some(attachment) = &attachment {
            attachment.closed.store(true, Ordering::Release);
        }
        self.changed.send_replace(());
        attachment
    }
}

impl ConsumerState {
    /// Interrupts the attachment made on the exchange `generation`, or the restoration running on
    /// it. Returns whether it did.
    fn end_exchange(&mut self, generation: &Arc<()>) -> bool {
        let matches = match &self.phase {
            ConsumerPhase::Active(attachment) => Arc::ptr_eq(&attachment.generation, generation),
            ConsumerPhase::Restoring(current) => Arc::ptr_eq(current, generation),
            _ => false,
        };
        if matches {
            if let ConsumerPhase::Active(attachment) = &self.phase {
                attachment.closed.store(true, Ordering::Release);
            }
            self.phase = ConsumerPhase::Interrupted;
        }
        matches
    }
}

impl ConsumerHandle {
    fn connection(&self) -> ConsumerConnection {
        self.lifecycle.connection()
    }

    fn current(&self) -> Option<Arc<ConsumerAttachment>> {
        self.lifecycle.current()
    }

    pub(crate) fn exchange_ended(&self, generation: &Arc<()>) {
        self.lifecycle.exchange_ended(generation);
    }

    pub(crate) fn begin_restore(&self, generation: &Arc<()>) -> Option<OpenEmitterRequest> {
        self.lifecycle
            .begin_restore(generation)
            .then(|| self.request.clone())
    }

    pub(crate) fn is_restoring(&self, generation: &Arc<()>) -> bool {
        matches!(&self.lifecycle.state.lock().phase, ConsumerPhase::Restoring(current) if Arc::ptr_eq(current, generation))
    }

    pub(crate) fn watch(&self) -> watch::Receiver<()> {
        self.lifecycle.changed.subscribe()
    }

    pub(crate) fn restore_request(&self) -> OpenEmitterRequest {
        self.request.clone()
    }

    pub(crate) fn domain(&self) -> &DomainName {
        &self.request.domain
    }

    pub(crate) fn emitter(&self) -> &EmitterName {
        &self.request.emitter
    }

    pub(crate) fn restoration_failed(&self, generation: &Arc<()>) {
        let mut state = self.lifecycle.state.lock();
        if !matches!(&state.phase, ConsumerPhase::Restoring(current) if Arc::ptr_eq(current, generation))
        {
            return;
        }
        state.phase = ConsumerPhase::ReopenRequired(ConsumerReopenReason::ProtocolViolated);
        drop(state);
        self.lifecycle.changed.send_replace(());
    }

    pub(crate) fn restoration_refused(
        &self,
        generation: &Arc<()>,
        refusal: EmitterOpenRefusal,
    ) -> bool {
        let mut state = self.lifecycle.state.lock();
        if !matches!(&state.phase, ConsumerPhase::Restoring(current) if Arc::ptr_eq(current, generation))
        {
            return false;
        }
        let terminal = match refusal {
            EmitterOpenRefusal::DomainNotFound | EmitterOpenRefusal::DomainStopped => {
                Some(ConsumerReopenReason::DomainStopped)
            }
            EmitterOpenRefusal::EmitterNotFound | EmitterOpenRefusal::NotClientEmitter => {
                Some(ConsumerReopenReason::EndpointRemoved)
            }
            EmitterOpenRefusal::SchemaMismatch => Some(ConsumerReopenReason::SchemaChanged),
            EmitterOpenRefusal::InvalidLimits | EmitterOpenRefusal::InTransaction => {
                Some(ConsumerReopenReason::Refused(refusal))
            }
            EmitterOpenRefusal::EndpointUnavailable
            | EmitterOpenRefusal::TooManyConsumers
            | EmitterOpenRefusal::SessionCapacityExhausted => None,
        };
        if let Some(reason) = terminal {
            state.phase = ConsumerPhase::ReopenRequired(reason);
            drop(state);
            self.lifecycle.changed.send_replace(());
            debug!(
                domain = self.request.domain.as_str(),
                emitter = self.request.emitter.as_str(),
                refusal = ?refusal,
                "a consumer restoration was refused for good"
            );
            return false;
        }
        true
    }

    pub(crate) async fn restored(
        self: &StdArc<Self>,
        id: ConsumerId,
        description: EmitterOpened,
        exchange: Arc<ExchangeRequests>,
        generation: Arc<()>,
    ) {
        let reason = if description.domain != self.request.domain
            || description.emitter != self.request.emitter
        {
            Some(ConsumerReopenReason::ProtocolViolated)
        } else if description.generation != self.pinned.generation {
            Some(ConsumerReopenReason::GenerationChanged)
        } else if description.fields != self.pinned.fields {
            Some(ConsumerReopenReason::SchemaChanged)
        } else if description.contract != self.pinned.contract
            || description.window != self.pinned.window
            || description.ack_timeout != self.pinned.ack_timeout
            || description.retry_backoff != self.pinned.retry_backoff
            || description.retry_max_backoff != self.pinned.retry_max_backoff
            || description.granted != self.pinned.granted
            || description.max_batch_bytes != self.pinned.max_batch_bytes
            || description.max_batch_rows != self.pinned.max_batch_rows
        {
            Some(ConsumerReopenReason::ContractChanged)
        } else {
            None
        };
        let attachment = Arc::new(ConsumerAttachment {
            id,
            #[cfg(feature = "arrow")]
            description,
            exchange,
            generation: generation.clone(),
            closed: AtomicBool::new(false),
        });
        let installed = {
            let mut state = self.lifecycle.state.lock();
            let valid = matches!(&state.phase, ConsumerPhase::Restoring(current) if Arc::ptr_eq(current, &generation));
            if valid {
                state.phase = match reason {
                    Some(reason) => ConsumerPhase::ReopenRequired(reason),
                    None => ConsumerPhase::Active(attachment.clone()),
                };
            }
            valid && matches!(&state.phase, ConsumerPhase::Active(_))
        };
        self.lifecycle.changed.send_replace(());
        debug!(
            domain = self.request.domain.as_str(),
            emitter = self.request.emitter.as_str(),
            consumer = %id,
            installed,
            "a consumer restoration was opened"
        );
        if !installed {
            attachment.closed.store(true, Ordering::Release);
            close_consumer(
                attachment.exchange.clone(),
                id,
                self.client.inner.connector.request_timeout(),
            )
            .await
            .discarded("a refused or late consumer restoration releases its new attachment");
        }
    }

    /// Waits for an attachment to read through, recovering the session and restoring the consumer
    /// when it has none. A gap that arises meanwhile is reported instead of restored past.
    async fn attachment(&self) -> error_stack::Result<Arc<ConsumerAttachment>, ClientError> {
        loop {
            nervix_primitives::task::consume_budget().await;
            let mut changed = self.lifecycle.changed.subscribe();
            match self.lifecycle.read_start() {
                ReadStart::Gap => return Err(Report::new(ClientError::ConsumerInterrupted)),
                ReadStart::Attached(attachment) => return Ok(attachment),
                ReadStart::Closed => return Err(Report::new(ClientError::SessionClosed)),
                ReadStart::ReopenRequired(reason) => {
                    return Err(Report::new(ClientError::ConsumerReopenRequired(reason)));
                }
                ReadStart::Unattached => {}
            }
            if !matches!(
                self.client
                    .recover_session(RecoveryMode::IfClosed, RecoveryDeadline::RetryBudget)
                    .await,
                Ok(SessionRecovery::Ready)
            ) {
                return Err(Report::new(ClientError::ConsumerSessionUnavailable));
            }
            self.client
                .restore_interrupted_endpoints()
                .await
                .change_context(ClientError::ConsumerSessionUnavailable)?;
            if self.current().is_some() {
                continue;
            }
            debug!(
                domain = self.request.domain.as_str(),
                emitter = self.request.emitter.as_str(),
                "a consumer read waits for its restoration"
            );
            changed
                .changed()
                .await
                .discarded("the consumer still holds its restoration notifier");
        }
    }

    fn stop(&self) -> Option<Arc<ConsumerAttachment>> {
        let attachment = self.parked.close(&self.lifecycle);
        self.registry.unregister(self);
        attachment
    }

    /// Waits for the reply of a batch read on `attachment`: one a caller stopped waiting for
    /// earlier, or else a new one.
    async fn read(
        &self,
        attachment: &Arc<ConsumerAttachment>,
    ) -> error_stack::Result<Answered, ClientError> {
        let request = match self.parked.adopt(attachment) {
            Some(request) => request,
            None => {
                let read = ClientRequest::ReadEmitterBatch(ReadEmitterBatchRequest {
                    consumer: attachment.id,
                });
                send_on_exchange(&attachment.exchange, read, RequestKind::ReadEmitterBatch).await?
            }
        };
        let waiting = WaitingRead {
            handle: self,
            read: Some(ParkedRead {
                attachment: attachment.clone(),
                request,
            }),
        };
        waiting.reply().await
    }
}

impl ParkedReads {
    /// Takes over the oldest parked read of `attachment`. Parked reads of an earlier attachment
    /// ended with it, and are dropped on the way.
    fn adopt(&self, attachment: &Arc<ConsumerAttachment>) -> Option<PendingRequest> {
        let mut stale = Vec::new();
        let adopted = {
            let mut parked = self.reads.lock();
            loop {
                let Some(read) = parked.pop_front() else {
                    break None;
                };
                if Arc::ptr_eq(&read.attachment, attachment) {
                    break Some(read.request);
                }
                stale.push(read);
            }
        };
        drop(stale);
        adopted
    }

    /// Keeps a read whose caller stopped waiting for a later read of its attachment. A read of an
    /// attachment that already ended has no reply left to take over.
    ///
    /// The attachment is checked under the lock [`Self::close`] takes after ending it, so a read
    /// either parks before a close revokes every parked read or finds its attachment ended.
    fn park(&self, read: ParkedRead) {
        let mut reads = self.reads.lock();
        if read.attachment.closed.load(Ordering::Acquire) {
            drop(reads);
            drop(read);
            return;
        }
        reads.push_back(read);
    }

    /// Closes the consumer `lifecycle` follows, and revokes every parked read: a closed consumer
    /// reads nothing again, so the attempts its parked reads may hold end with its attachment.
    fn close(&self, lifecycle: &ConsumerLifecycle) -> Option<Arc<ConsumerAttachment>> {
        let attachment = lifecycle.close();
        let parked = std::mem::take(&mut *self.reads.lock());
        drop(parked);
        attachment
    }
}

impl WaitingRead<'_> {
    async fn reply(mut self) -> error_stack::Result<Answered, ClientError> {
        let read = self
            .read
            .as_mut()
            .verified("a waiting read holds its request until its reply arrives");
        let request_id = read.request.request_id;
        let body = read.request.receive().await;
        // The reply arrived, or the exchange ended without one: either way nothing is left to
        // take over.
        self.read = None;
        match body {
            Some(body) => Ok(Answered { request_id, body }),
            None => Err(Report::new(ClientError::RequestInterrupted {
                request: RequestKind::ReadEmitterBatch,
            })),
        }
    }
}

impl Drop for WaitingRead<'_> {
    fn drop(&mut self) {
        if let Some(read) = self.read.take() {
            self.handle.parked.park(read);
        }
    }
}

impl EmitterConsumer {
    pub fn description(&self) -> &EmitterOpened {
        &self.inner.pinned
    }

    pub fn id(&self) -> ConsumerId {
        match self.inner.current() {
            Some(attachment) => attachment.id,
            None => self.inner.initial_id,
        }
    }

    pub fn connection(&self) -> ConsumerConnection {
        self.inner.connection()
    }

    /// Why the consumer needs an explicit new open, once it does.
    pub fn reopen_reason(&self) -> Option<ConsumerReopenReason> {
        self.inner.lifecycle.reopen_reason()
    }

    /// Reads one attempt. The first read after the attachment ends reports that gap once, before
    /// the consumer is restored, and a later read restores the attachment and reads on.
    ///
    /// A caller that stops waiting leaves the read with the consumer, and the next read of the
    /// same attachment receives its reply, so no attempt the server assigned is stranded.
    pub async fn next_batch(&self) -> error_stack::Result<Option<EmitterDelivery>, ClientError> {
        self.inner
            .client
            .unless_poisoned(async {
                let attachment = match self.inner.lifecycle.read_start() {
                    ReadStart::Gap => return Err(Report::new(ClientError::ConsumerInterrupted)),
                    ReadStart::Closed => return Ok(None),
                    ReadStart::ReopenRequired(reason) => {
                        return Err(Report::new(ClientError::ConsumerReopenRequired(reason)));
                    }
                    ReadStart::Attached(attachment) => attachment,
                    ReadStart::Unattached => self.inner.attachment().await?,
                };
                if self.inner.lifecycle.take_interruption() {
                    return Err(Report::new(ClientError::ConsumerInterrupted));
                }
                let reply = self.inner.read(&attachment).await;
                let reply = match reply {
                    Ok(reply) => reply,
                    Err(report) if report.current_context().retryable_session_failure() => {
                        self.inner
                            .lifecycle
                            .exchange_ended_by_read(&attachment.generation);
                        return Err(Report::new(ClientError::ConsumerInterrupted));
                    }
                    Err(report) => return Err(report),
                };
                let ReplyBody::ReadEmitterBatch(outcome) = reply.body else {
                    return Err(Report::new(ClientError::unexpected_reply(
                        RequestKind::ReadEmitterBatch,
                        reply.body,
                    )));
                };
                if self.inner.lifecycle.reply_after_gap(&attachment) {
                    return Err(Report::new(ClientError::ConsumerInterrupted));
                }
                match outcome.disposition {
                    ReadEmitterDisposition::Ended => {
                        // The wire end does not distinguish relocation from a removed endpoint. A fresh
                        // open checks the pinned contract and generation, and its refusal supplies the
                        // terminal reason when the endpoint really disappeared.
                        self.inner
                            .lifecycle
                            .exchange_ended_by_read(&attachment.generation);
                        Err(Report::new(ClientError::ConsumerInterrupted))
                    }
                    ReadEmitterDisposition::Batch(batch) => Ok(Some(EmitterDelivery {
                        inner: attachment,
                        identity: batch.identity,
                        reference: batch.reference,
                        source_relay: batch.source_relay,
                        branch_fingerprint: batch.branch_fingerprint,
                        batch: batch.batch,
                        members: batch.members,
                        execution_now: batch.execution_now,
                    })),
                }
            })
            .await
    }

    /// Closes the desired consumer and releases its current attachment.
    ///
    /// Only the first close releases the attachment; a later one, or one while the consumer waits
    /// to be restored, finds nothing attached and returns at once. A caller that stops waiting
    /// leaves the release running.
    pub async fn close(&self) -> error_stack::Result<EmitterCloseDisposition, ClientError> {
        let Some(attachment) = self.inner.stop() else {
            return Ok(EmitterCloseDisposition::Closed);
        };
        let deadline = self.inner.client.inner.connector.request_timeout();
        let (answer, answered) = oneshot::channel();
        let poison = attachment.exchange.poison.clone();
        poison.spawn("an emitter consumer's close", async move {
            let closed = close_consumer(attachment.exchange.clone(), attachment.id, deadline).await;
            answer
                .send(closed)
                .discarded("a cancelled close still releases its attachment");
        });
        match answered.await {
            Ok(closed) => closed,
            // The close's task ended without an answer: its panic poisoned the session, or the
            // session closed.
            Err(_) => {
                poison.check()?;
                Err(Report::new(ClientError::SessionClosed))
            }
        }
    }
}

impl Drop for EmitterConsumer {
    fn drop(&mut self) {
        let Some(attachment) = self.inner.stop() else {
            return;
        };
        let deadline = self.inner.client.inner.connector.request_timeout();
        if let Ok(runtime) = nervix_primitives::runtime::Handle::try_current() {
            let poison = attachment.exchange.poison.clone();
            poison.spawn_detached_on(&runtime, "an emitter consumer's release", async move {
                close_consumer(attachment.exchange.clone(), attachment.id, deadline)
                    .await
                    .discarded("consumer Drop cannot report a close error to its former caller");
            });
        }
    }
}

impl EmitterDelivery {
    pub async fn ack(&self) -> error_stack::Result<EmitterSettlement, ClientError> {
        self.settle(EmitterBatchDecision::Ack).await
    }

    pub async fn retry(&self) -> error_stack::Result<EmitterSettlement, ClientError> {
        self.settle(EmitterBatchDecision::Retry).await
    }

    pub async fn reject(
        &self,
        reason: impl Into<String>,
    ) -> error_stack::Result<EmitterSettlement, ClientError> {
        self.settle(EmitterBatchDecision::Reject(reason.into()))
            .await
    }

    async fn settle(
        &self,
        decision: EmitterBatchDecision,
    ) -> error_stack::Result<EmitterSettlement, ClientError> {
        if self.inner.closed.load(Ordering::Acquire) {
            return Err(Report::new(ClientError::DeliveryReferenceExpired {
                reference: self.reference,
            }));
        }
        let request = ClientRequest::SettleEmitterBatch(SettleEmitterBatchRequest {
            consumer: self.inner.id,
            reference: self.reference,
            decision,
        });
        let reply = request_on_exchange(
            &self.inner.exchange,
            request,
            RequestKind::SettleEmitterBatch,
        )
        .await;
        let reply = match reply {
            Ok(reply) => reply,
            Err(report) if report.current_context().retryable_session_failure() => {
                return Err(Report::new(ClientError::SettlementUnknown {
                    reference: self.reference,
                }));
            }
            Err(report) => return Err(report),
        };
        let ReplyBody::SettleEmitterBatch(outcome) = reply.body else {
            return Err(Report::new(ClientError::unexpected_reply(
                RequestKind::SettleEmitterBatch,
                reply.body,
            )));
        };
        Ok(outcome.disposition)
    }
}

#[cfg(all(test, not(feature = "shuttle")))]
#[path = "consumer_tests.rs"]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
mod shuttle_tests {
    use std::num::NonZeroU64;

    use meticulous::ResultExt as _;
    use nervix_client_wire::RequestId;
    use nervix_model_harness::shuttle::check_random_and_pct;
    use nervix_primitives::sync::mpsc;

    use super::*;
    use crate::exchange::PendingReplies;

    /// An attachment made on the exchange `generation`, which no server answers.
    fn attachment_on(generation: &Arc<()>) -> Arc<ConsumerAttachment> {
        let (frames, _unanswered) = mpsc::channel(1);
        Arc::new(ConsumerAttachment {
            id: ConsumerId::opened_by(RequestId::new(NonZeroU64::MIN)),
            #[cfg(feature = "arrow")]
            description: EmitterOpened {
                domain: DomainName::parse("tenant").assured("literal domain"),
                emitter: EmitterName::parse("app_output").assured("literal emitter"),
                fields: vec![],
                generation: 1,
                contract: nervix_models::ClientEndpointContract::from_digest([7; 32]),
                window: nervix_models::AckWindow::Sequential,
                ack_timeout: Duration::from_secs(30),
                retry_backoff: Duration::from_millis(100),
                retry_max_backoff: Duration::from_secs(1),
                granted: ClientConsumerLimits {
                    batches: std::num::NonZeroU32::MIN,
                    bytes: NonZeroU64::MIN,
                },
                max_batch_bytes: 1,
                max_batch_rows: 1,
            },
            exchange: Arc::new(ExchangeRequests {
                limits: nervix_client_wire::SessionLimits::DEFAULT,
                frames,
                pending: Arc::new(SyncMutex::new(PendingReplies::new())),
                poison: crate::poison::Poison::default(),
            }),
            generation: generation.clone(),
            closed: AtomicBool::new(false),
        })
    }

    /// A read's reply arrives while its exchange ends: whichever of them comes first, the
    /// consumer reports the gap exactly once, through the read or through the next one.
    #[test]
    fn shuttle_a_reply_racing_the_end_of_its_exchange_reports_the_gap_once() {
        check_random_and_pct(|| {
            shuttle::future::block_on(async {
                let generation = Arc::new(());
                let attachment = attachment_on(&generation);
                let lifecycle = StdArc::new(ConsumerLifecycle::new(ConsumerPhase::Active(
                    attachment.clone(),
                )));
                let ending = {
                    let lifecycle = lifecycle.clone();
                    nervix_primitives::task::spawn(async move {
                        lifecycle.exchange_ended(&generation);
                    })
                };
                let replying = {
                    let lifecycle = lifecycle.clone();
                    nervix_primitives::task::spawn(
                        async move { lifecycle.reply_after_gap(&attachment) },
                    )
                };
                ending
                    .await
                    .assured("the ending side only ends the exchange");
                let reported_by_the_reply = replying
                    .await
                    .assured("the replying side only decides what its reply reports");
                let reported_by_the_next_read = lifecycle.take_interruption();
                assert_eq!(
                    usize::from(reported_by_the_reply) + usize::from(reported_by_the_next_read),
                    1,
                    "one attachment gap was not reported exactly once"
                );
            });
        });
    }

    /// A read starts while its exchange ends: the read reports the gap, or it starts on the
    /// attachment before the end and the next read reports it. No read starts restoring the
    /// consumer while the gap is unreported.
    #[test]
    fn shuttle_a_read_starting_as_its_exchange_ends_reports_the_gap_before_restoring() {
        check_random_and_pct(|| {
            shuttle::future::block_on(async {
                let generation = Arc::new(());
                let attachment = attachment_on(&generation);
                let lifecycle = StdArc::new(ConsumerLifecycle::new(ConsumerPhase::Active(
                    attachment.clone(),
                )));
                let ending = {
                    let lifecycle = lifecycle.clone();
                    nervix_primitives::task::spawn(async move {
                        lifecycle.exchange_ended(&generation);
                    })
                };
                let starting = {
                    let lifecycle = lifecycle.clone();
                    nervix_primitives::task::spawn(async move { lifecycle.read_start() })
                };
                ending
                    .await
                    .assured("the ending side only ends the exchange");
                let start = starting
                    .await
                    .assured("the starting side only decides where its read starts");
                let reported_by_the_next_read = lifecycle.take_interruption();
                match start {
                    ReadStart::Gap => assert!(
                        !reported_by_the_next_read,
                        "one attachment gap was reported twice"
                    ),
                    ReadStart::Attached(started_on) => {
                        assert!(
                            Arc::ptr_eq(&started_on, &attachment),
                            "a read started on an attachment the consumer never had"
                        );
                        assert!(
                            reported_by_the_next_read,
                            "a read that started before the end left its gap unreported"
                        );
                    }
                    ReadStart::Unattached | ReadStart::Closed | ReadStart::ReopenRequired(_) => {
                        panic!("a read started past an unreported attachment gap");
                    }
                }
            });
        });
    }

    /// A read whose caller stops waiting parks while the consumer closes: the close revokes it,
    /// or the read finds the attachment ended and never parks.
    #[test]
    fn shuttle_a_read_parked_while_its_consumer_closes_does_not_outlive_the_close() {
        check_random_and_pct(|| {
            shuttle::future::block_on(async {
                let generation = Arc::new(());
                let attachment = attachment_on(&generation);
                let lifecycle = StdArc::new(ConsumerLifecycle::new(ConsumerPhase::Active(
                    attachment.clone(),
                )));
                let parked = StdArc::new(ParkedReads::default());
                let read = ClientRequest::ReadEmitterBatch(ReadEmitterBatchRequest {
                    consumer: attachment.id,
                });
                let request = attachment
                    .exchange
                    .register_for(&read)
                    .assured("a fresh exchange registers requests");
                let parking = {
                    let parked = parked.clone();
                    nervix_primitives::task::spawn(async move {
                        parked.park(ParkedRead {
                            attachment,
                            request,
                        });
                    })
                };
                let closing = {
                    let parked = parked.clone();
                    nervix_primitives::task::spawn(async move { parked.close(&lifecycle) })
                };
                parking
                    .await
                    .assured("the parking side only parks its read");
                closing
                    .await
                    .assured("the closing side only closes the consumer");
                assert!(
                    parked.reads.lock().is_empty(),
                    "a read parked while its consumer closed outlived the close"
                );
            });
        });
    }

    #[test]
    fn shuttle_close_fences_a_consumer_restore_started_on_the_same_exchange() {
        check_random_and_pct(|| {
            shuttle::future::block_on(async {
                let lifecycle = StdArc::new(ConsumerLifecycle::new(ConsumerPhase::Interrupted));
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
                assert_eq!(lifecycle.connection(), ConsumerConnection::Closed);
                assert!(!lifecycle.begin_restore(&Arc::new(())));
            });
        });
    }

    #[test]
    fn shuttle_close_fences_a_consumer_restore_interrupted_by_another_loss() {
        check_random_and_pct(|| {
            shuttle::future::block_on(async {
                let generation = Arc::new(());
                let lifecycle = StdArc::new(ConsumerLifecycle::new(ConsumerPhase::Restoring(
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
                assert_eq!(lifecycle.connection(), ConsumerConnection::Closed);
                assert!(!lifecycle.begin_restore(&Arc::new(())));
            });
        });
    }
}

/// Why bytes do not encode the one canonical Arrow batch a caller declared.
///
/// The decoder does not decide whether these are application arguments or server data. Its caller
/// supplies that context, and Arrow's typed cause stays below the failure that owns it.
#[cfg(feature = "arrow")]
#[derive(Debug, thiserror::Error)]
pub enum EmitterBatchDecodeError {
    #[error("failed to open the Arrow IPC stream")]
    OpenStream,
    #[error("the Arrow IPC stream schema does not match the declared fields")]
    SchemaMismatch,
    #[error("the Arrow IPC stream contains no record batch")]
    MissingBatch,
    #[error("failed to read a record batch from the Arrow IPC stream")]
    ReadBatch,
    #[error("the Arrow IPC stream contains more than one record batch")]
    ExtraBatch,
    #[error("the Arrow IPC batch has {actual} rows; the caller declared {expected}")]
    RowCount { expected: u32, actual: usize },
}

#[cfg(feature = "arrow")]
impl EmitterDelivery {
    /// Decodes the canonical Arrow stream and checks every field against the emitter's declared
    /// output schema before yielding it to the application.
    pub fn record_batch(
        &self,
    ) -> error_stack::Result<arrow_array::RecordBatch, EmitterBatchDecodeError> {
        Self::decode_record_batch(&self.inner.description.fields, &self.batch, self.members)
    }

    /// Decodes the canonical Arrow stream one delivery carried: `batch` must declare exactly the
    /// Arrow schema of `fields`, the output schema its emitter declares, and hold one record batch
    /// of `members` rows. [`Self::record_batch`] decodes a delivery through this, and an
    /// application that kept a delivery's bytes and row count beside its consumer's description
    /// decodes them the same way.
    ///
    /// The typed refusal describes the stream independently of its origin:
    ///
    /// ```
    /// use bytes::Bytes;
    /// use nervix_client_core::{EmitterBatchDecodeError, EmitterDelivery};
    /// let decoded: error_stack::Result<_, EmitterBatchDecodeError> =
    ///     EmitterDelivery::decode_record_batch(&[], &Bytes::new(), 0);
    /// assert!(decoded.is_err());
    /// ```
    ///
    /// Fields are the shared typed vocabulary, rather than field-name strings:
    ///
    /// ```compile_fail
    /// use bytes::Bytes;
    /// use nervix_client_core::EmitterDelivery;
    /// EmitterDelivery::decode_record_batch(&["id"], &Bytes::new(), 1);
    /// ```
    pub fn decode_record_batch(
        fields: &[SchemaField],
        batch: &Bytes,
        members: u32,
    ) -> error_stack::Result<arrow_array::RecordBatch, EmitterBatchDecodeError> {
        use arrow_ipc::reader::StreamReader;
        let expected = SchemaField::arrow_schema(fields);
        let mut reader =
            StreamReader::try_new(std::io::Cursor::new(batch), None).map_err(|cause| {
                Report::new(cause).change_context(EmitterBatchDecodeError::OpenStream)
            })?;
        if reader.schema().as_ref() != &expected {
            return Err(Report::new(EmitterBatchDecodeError::SchemaMismatch));
        }
        let Some(rows) = reader.next() else {
            return Err(Report::new(EmitterBatchDecodeError::MissingBatch));
        };
        let rows = rows.map_err(|cause| {
            Report::new(cause).change_context(EmitterBatchDecodeError::ReadBatch)
        })?;
        if let Some(next) = reader.next() {
            if let Err(cause) = next {
                return Err(Report::new(cause).change_context(EmitterBatchDecodeError::ReadBatch));
            }
            return Err(Report::new(EmitterBatchDecodeError::ExtraBatch));
        }
        let expected_rows = meticulous::ResultExt::assured(
            usize::try_from(members),
            "a u32 row count fits in supported client targets",
        );
        if rows.num_rows() != expected_rows {
            return Err(Report::new(EmitterBatchDecodeError::RowCount {
                expected: members,
                actual: rows.num_rows(),
            }));
        }
        Ok(rows)
    }
}
