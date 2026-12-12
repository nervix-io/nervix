//! Volatile application delivery from one executing client emitter.
//!
//! Layer: data plane.
//! - **Owns.** Competing consumer assignments, attempt revocation, physical retry deadlines,
//!   bounded retained Arrow bytes, and the application result that releases source work.
//! - **Depends on.** Typed emitter plans, Arrow schema contracts, the execution-sensitive
//!   primitive boundary, and physical time.
//! - **Must not know.** Sessions, their wire format, Plexus text, or a client's transport.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "client emitter attachment installation resolves the concrete consumer lifetime"
    )
)]

use std::{collections::VecDeque, num::NonZeroU64, time::Duration};

use ahash::HashMap;
use bytes::Bytes;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    AckWindow, DomainName, EmitterName, ModelKind, RelayName, SchemaField, Timestamp,
};
use nervix_primitives::{
    sync::{
        Arc, Notify,
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc, oneshot,
    },
    time::{Instant, sleep_until},
};
use nervix_recovery::NoReceiver as _;
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use uuid::Uuid;

use super::{BranchKey, DomainClock, DomainNodeRef, Runtime};
use crate::metrics::ClientEmitterSeries;

/// A reservation for Arrow bytes still awaiting application processing.
#[derive(Clone)]
pub(crate) struct ClientEmitterBudget {
    inner: Arc<ClientEmitterBudgetInner>,
}

struct ClientEmitterBudgetInner {
    used: AtomicU64,
    granted: AtomicU64,
    changed: Notify,
    capacity: u64,
}

impl Default for ClientEmitterBudget {
    fn default() -> Self {
        Self::new(super::ClientEndpointSettings::default().consumer_node_bytes)
    }
}

impl ClientEmitterBudget {
    pub(crate) fn new(capacity: nervix_models::Setting<super::ClientConsumerNodeBytes>) -> Self {
        Self {
            inner: Arc::new(ClientEmitterBudgetInner {
                used: AtomicU64::new(0),
                granted: AtomicU64::new(0),
                changed: Notify::new(),
                capacity: capacity.value().as_u64(),
            }),
        }
    }

    pub(crate) fn capacity(&self) -> u64 {
        self.inner.capacity
    }

    pub(crate) fn try_grant(&self, bytes: NonZeroU64) -> Option<ClientEmitterGrant> {
        let mut current = self.inner.granted.load(Ordering::Acquire);
        loop {
            let next = current.checked_add(bytes.get())?;
            if next > self.capacity() {
                return None;
            }
            match self.inner.granted.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    return Some(ClientEmitterGrant {
                        budget: self.clone(),
                        bytes,
                    });
                }
                Err(actual) => current = actual,
            }
        }
    }

    pub(crate) async fn reserve(&self, bytes: NonZeroU64) -> Option<ClientEmitterReservation> {
        if bytes.get() > self.capacity() {
            return None;
        }
        loop {
            let notified = self.inner.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let mut current = self.inner.used.load(Ordering::Acquire);
            loop {
                let next = current.checked_add(bytes.get())?;
                if next > self.capacity() {
                    break;
                }
                match self.inner.used.compare_exchange_weak(
                    current,
                    next,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => {
                        return Some(ClientEmitterReservation {
                            budget: self.clone(),
                            bytes,
                        });
                    }
                    Err(actual) => current = actual,
                }
            }
            notified.await;
        }
    }

    #[cfg(test)]
    pub(crate) fn used(&self) -> u64 {
        self.inner.used.load(Ordering::Acquire)
    }
}

pub(crate) struct ClientEmitterGrant {
    budget: ClientEmitterBudget,
    bytes: NonZeroU64,
}

impl Drop for ClientEmitterGrant {
    fn drop(&mut self) {
        self.budget
            .inner
            .granted
            .fetch_sub(self.bytes.get(), Ordering::AcqRel);
    }
}

pub(crate) struct ClientEmitterReservation {
    budget: ClientEmitterBudget,
    bytes: NonZeroU64,
}

impl Drop for ClientEmitterReservation {
    fn drop(&mut self) {
        self.budget
            .inner
            .used
            .fetch_sub(self.bytes.get(), Ordering::AcqRel);
        self.budget.inner.changed.notify_waiters();
    }
}

/// The source identity and exact Arrow IPC bytes prepared once for a delivery.
#[derive(Debug, Clone)]
pub(crate) struct ClientEmitterPayload {
    pub(crate) identity: Uuid,
    pub(crate) source: RelayName,
    pub(crate) branch: Option<BranchKey>,
    pub(crate) body: Bytes,
    pub(crate) members: usize,
    pub(crate) execution_now: Timestamp,
}

/// One attempt sent to a consumer. Its reference changes whenever it is reassigned.
#[derive(Debug, Clone)]
pub(crate) struct ClientEmitterDelivery {
    pub(crate) payload: ClientEmitterPayload,
    pub(crate) reference: Uuid,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ClientEmitterResult {
    Acknowledged,
    Rejected(String),
    /// No consumer was attached to take the delivery while its domain stopped, so nothing but a
    /// consumer that attaches could move it on. It returns to its emitter, which holds it for a
    /// retry, so a stop or a node's save cuts it as held work instead of waiting for it.
    Unconsumed,
    /// The emitter's `GIVE UP AFTER` passed since the delivery's first failed attempt, so the
    /// emitter stops offering it, and its rows fail. It names the latest failed attempt.
    GivenUp(ClientAttemptFailure),
}

/// How one attempt of a client emitter delivery ended without the consumer's acknowledgement or
/// rejection, which the delivery is retried after.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[cfg_attr(
    nervix_lint,
    nervix::error_boundary(
        outcome,
        reason = "a failed attempt of a client emitter delivery is a semantic retry outcome the \
                  delivery owner records and its emitter reports when it gives the delivery up"
    )
)]
pub(crate) enum ClientAttemptFailure {
    /// The consumer answered that it wants the delivery again.
    #[error("the consumer asked to receive the delivery again")]
    AskedToRetry,
    /// The consumer did not answer within the emitter's `ACK TIMEOUT`.
    #[error("the consumer did not answer the delivery within ACK TIMEOUT")]
    Unanswered,
    /// The consumer detached while it held the attempt.
    #[error("the consumer detached before it answered the delivery")]
    Detached,
}

#[derive(Debug, Clone, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
pub(crate) enum ClientEmitterAnswer {
    Ack,
    Retry,
    Reject(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
pub(crate) enum ClientEmitterRefusal {
    Closed,
    SchemaMismatch,
    InvalidWindow,
    NodeBudgetFull,
    StaleReference,
    WrongConsumer,
    InvalidReason,
}

pub(crate) struct ClientEmitterEndpoint {
    commands: mpsc::UnboundedSender<Command>,
    description: ClientEmitterDescription,
    budget: ClientEmitterBudget,
    series: ClientEmitterSeries,
}

#[derive(Debug, Clone, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
pub(crate) struct ClientEmitterDescription {
    pub(crate) fields: Vec<SchemaField>,
    pub(crate) maximum_payload_bytes: u64,
    pub(crate) maximum_payload_rows: u32,
    pub(crate) window: AckWindow,
    pub(crate) ack_timeout: Duration,
    pub(crate) retry_backoff: Duration,
    pub(crate) retry_max_backoff: Duration,
    /// The emitter's `GIVE UP AFTER`, after which a delivery that keeps failing is offered no
    /// more; absent when the emitter retries a delivery until a consumer takes it.
    pub(crate) give_up_after: Option<Duration>,
}

pub(crate) struct ClientEmitterConsumer {
    responder: ClientEmitterResponder,
    pub(crate) deliveries: mpsc::UnboundedReceiver<ClientEmitterDelivery>,
}

#[derive(Clone)]
pub(crate) struct ClientEmitterResponder {
    inner: Arc<ConsumerResponderInner>,
}

struct ConsumerResponderInner {
    commands: mpsc::UnboundedSender<Command>,
    id: u64,
    closed: AtomicBool,
}

impl Drop for ConsumerResponderInner {
    fn drop(&mut self) {
        if !self.closed.swap(true, Ordering::AcqRel) {
            self.commands
                .send(Command::Detach(self.id))
                .means_shutdown("client emitter delivery owner");
        }
    }
}

impl ClientEmitterResponder {
    pub(crate) async fn answer(
        &self,
        reference: Uuid,
        answer: ClientEmitterAnswer,
    ) -> Result<(), ClientEmitterRefusal> {
        let (reply, result) = oneshot::channel();
        self.inner
            .commands
            .send(Command::Answer {
                consumer: self.inner.id,
                reference,
                answer,
                reply,
            })
            .map_err(|_| ClientEmitterRefusal::Closed)?;
        result.await.unwrap_or(Err(ClientEmitterRefusal::Closed))
    }

    pub(crate) fn close(&self) {
        if !self.inner.closed.swap(true, Ordering::AcqRel) {
            self.inner
                .commands
                .send(Command::Detach(self.inner.id))
                .means_shutdown("client emitter delivery owner");
        }
    }
}

impl ClientEmitterConsumer {
    #[cfg(test)]
    pub(crate) async fn answer(
        &self,
        reference: Uuid,
        answer: ClientEmitterAnswer,
    ) -> Result<(), ClientEmitterRefusal> {
        self.responder.answer(reference, answer).await
    }

    pub(crate) fn split(
        self,
    ) -> (
        ClientEmitterResponder,
        mpsc::UnboundedReceiver<ClientEmitterDelivery>,
    ) {
        (self.responder, self.deliveries)
    }
}

impl ClientEmitterEndpoint {
    /// The endpoint of `emitter` in `domain`. Its delivery owner's events carry both names, so a
    /// consumer's attachment and every attempt it was assigned can be followed in the log.
    pub(crate) fn of_emitter(
        domain: &DomainName,
        emitter: &EmitterName,
        description: ClientEmitterDescription,
        budget: ClientEmitterBudget,
        series: ClientEmitterSeries,
        clock: DomainClock,
    ) -> Self {
        let span = tracing::debug_span!(
            "client_emitter",
            domain = domain.as_str(),
            emitter = emitter.as_str()
        );
        Self::new_with_references(description, budget, series, Uuid::now_v7, true, span, clock)
    }

    #[cfg(test)]
    pub(crate) fn new(
        description: ClientEmitterDescription,
        budget: ClientEmitterBudget,
        series: ClientEmitterSeries,
    ) -> Self {
        Self::new_on(
            description,
            budget,
            series,
            super::test_domain_clock(&super::domain("test")),
        )
    }

    /// An endpoint whose delivery owner reads `clock`, as a running or stopping domain's would.
    #[cfg(test)]
    pub(crate) fn new_on(
        description: ClientEmitterDescription,
        budget: ClientEmitterBudget,
        series: ClientEmitterSeries,
        clock: DomainClock,
    ) -> Self {
        Self::new_with_references(
            description,
            budget,
            series,
            Uuid::now_v7,
            true,
            tracing::Span::none(),
            clock,
        )
    }

    fn new_with_references<R>(
        description: ClientEmitterDescription,
        budget: ClientEmitterBudget,
        series: ClientEmitterSeries,
        references: R,
        deadline_wakes: bool,
        span: tracing::Span,
        clock: DomainClock,
    ) -> Self
    where
        R: FnMut() -> Uuid + Send + 'static,
    {
        series.reset_gauges();
        let (commands, receiver) = mpsc::unbounded_channel();
        nervix_primitives::task::spawn(tracing::Instrument::instrument(
            Owner {
                commands: receiver,
                deliveries: HashMap::default(),
                pending: VecDeque::new(),
                consumers: HashMap::default(),
                consumer_order: VecDeque::new(),
                attempts: HashMap::default(),
                attempt_order: VecDeque::new(),
                next_consumer: 1,
                next_sequence: 1,
                window: description.window,
                ack_timeout: description.ack_timeout,
                retry_backoff: description.retry_backoff,
                retry_max_backoff: description.retry_max_backoff,
                give_up_after: description.give_up_after,
                series: series.clone(),
                references,
                deadline_wakes,
                clock,
            }
            .run(),
            span,
        ));
        Self {
            commands,
            description,
            budget,
            series,
        }
    }

    pub(crate) fn description(&self) -> ClientEmitterDescription {
        self.description.clone()
    }

    pub(crate) async fn open(
        &self,
        expected_fields: &[SchemaField],
        max_batches: u32,
        max_bytes: NonZeroU64,
        forwarded: bool,
    ) -> Result<ClientEmitterConsumer, ClientEmitterRefusal> {
        if expected_fields != self.description.fields {
            return Err(ClientEmitterRefusal::SchemaMismatch);
        }
        if max_batches == 0 || max_bytes.get() < self.description.maximum_payload_bytes {
            return Err(ClientEmitterRefusal::InvalidWindow);
        }
        let (reply, result) = oneshot::channel();
        self.commands
            .send(Command::Attach {
                max_batches,
                max_bytes: max_bytes.get(),
                forwarded,
                reply,
            })
            .map_err(|_| ClientEmitterRefusal::Closed)?;
        let (id, deliveries) = result.await.map_err(|_| ClientEmitterRefusal::Closed)?;
        Ok(ClientEmitterConsumer {
            responder: ClientEmitterResponder {
                inner: Arc::new(ConsumerResponderInner {
                    commands: self.commands.clone(),
                    id,
                    closed: AtomicBool::new(false),
                }),
            },
            deliveries,
        })
    }

    /// Keeps the exact prepared payload alive until the application ACKs or rejects it. Dropping
    /// this future cancels the delivery and revokes its current attempt.
    pub(crate) async fn publish(
        &self,
        payload: ClientEmitterPayload,
    ) -> Result<ClientEmitterResult, ClientEmitterRefusal> {
        let bytes = NonZeroU64::new(
            u64::try_from(payload.body.len())
                .assured("an in-memory IPC payload length fits in u64"),
        )
        .ok_or(ClientEmitterRefusal::InvalidWindow)?;
        if bytes.get() > self.description.maximum_payload_bytes {
            return Err(ClientEmitterRefusal::InvalidWindow);
        }
        let reservation = self
            .budget
            .reserve(bytes)
            .await
            .ok_or(ClientEmitterRefusal::InvalidWindow)?;
        let (reply, result) = oneshot::channel();
        let identity = payload.identity;
        let mut guard = PublishGuard {
            commands: self.commands.clone(),
            identity,
            armed: true,
        };
        self.commands
            .send(Command::Publish {
                payload,
                reservation,
                reply,
            })
            .map_err(|_| ClientEmitterRefusal::Closed)?;
        let outcome = result.await.map_err(|_| ClientEmitterRefusal::Closed)?;
        guard.armed = false;
        Ok(outcome)
    }

    pub(crate) fn end(&self) {
        self.commands
            .send(Command::End {
                reset_metrics: true,
            })
            .means_shutdown("client emitter delivery owner");
    }

    pub(crate) fn replace(&self) {
        self.commands
            .send(Command::End {
                reset_metrics: false,
            })
            .means_shutdown("replaced client emitter delivery owner");
    }

    /// Has the delivery owner look at its domain clock again, after the domain began or stopped
    /// stopping on this node.
    pub(in crate::runtime) fn observe_domain_lifecycle(&self) {
        self.commands
            .send(Command::Lifecycle)
            .means_shutdown("ended client emitter delivery owner");
    }

    pub(crate) fn metric_lines(&self) -> Vec<String> {
        self.series.describe_lines()
    }
}

impl Runtime {
    pub(crate) fn client_emitter_budget(&self) -> ClientEmitterBudget {
        self.inner.client_emitter_budget.clone()
    }

    pub(crate) async fn open_client_consumer(
        &self,
        domain: &DomainName,
        emitter: &EmitterName,
        expected_fields: &[SchemaField],
        max_batches: u32,
        max_bytes: NonZeroU64,
        forwarded: bool,
    ) -> Result<(ClientEmitterDescription, ClientEmitterConsumer), ClientEmitterRefusal> {
        if max_bytes.get() > self.cluster_parameters().client_consumer_session_bytes() {
            return Err(ClientEmitterRefusal::InvalidWindow);
        }

        let key = DomainNodeRef::node_in(domain.clone(), ModelKind::Emitter, emitter.clone());
        let Some(registered) = self.inner.client_emitters.get(&key) else {
            return Err(ClientEmitterRefusal::Closed);
        };
        let endpoint = registered.value().clone();
        // The registry guard ends before the open waits for the endpoint's owner: an ending endpoint
        // removes itself under the shard's write side, which a guard held across the wait would block.
        drop(registered);
        let description = endpoint.description();
        let consumer = endpoint
            .open(expected_fields, max_batches, max_bytes, forwarded)
            .await?;
        Ok((description, consumer))
    }
}

struct PublishGuard {
    commands: mpsc::UnboundedSender<Command>,
    identity: Uuid,
    armed: bool,
}
impl Drop for PublishGuard {
    fn drop(&mut self) {
        if self.armed {
            self.commands
                .send(Command::Cancel(self.identity))
                .means_shutdown("client emitter delivery owner");
        }
    }
}

enum Command {
    Attach {
        max_batches: u32,
        max_bytes: u64,
        forwarded: bool,
        reply: oneshot::Sender<(u64, mpsc::UnboundedReceiver<ClientEmitterDelivery>)>,
    },
    Detach(u64),
    Publish {
        payload: ClientEmitterPayload,
        reservation: ClientEmitterReservation,
        reply: oneshot::Sender<ClientEmitterResult>,
    },
    Cancel(Uuid),
    Answer {
        consumer: u64,
        reference: Uuid,
        answer: ClientEmitterAnswer,
        reply: oneshot::Sender<Result<(), ClientEmitterRefusal>>,
    },
    End {
        reset_metrics: bool,
    },
    /// Whether the domain stops may have changed, so the owner looks at its clock again.
    Lifecycle,
}

struct Consumer {
    events: mpsc::UnboundedSender<ClientEmitterDelivery>,
    max_batches: u32,
    max_bytes: u64,
    forwarded: bool,
    used_batches: u32,
    used_bytes: u64,
}

enum DeliveryPhase {
    Pending {
        due: Instant,
    },
    Assigned {
        consumer: u64,
        reference: Uuid,
        deadline: Instant,
    },
}

struct RetainedDelivery {
    payload: ClientEmitterPayload,
    sequence: u64,
    _reservation: ClientEmitterReservation,
    reply: oneshot::Sender<ClientEmitterResult>,
    phase: DeliveryPhase,
    retries: u32,
    /// The attempts of this delivery that failed, absent until the first one does.
    failed: Option<FailedAttempts>,
}

/// What the failed attempts of one delivery decide: when the emitter gives it up, and how the
/// latest one ended.
#[derive(Debug, Clone, Copy)]
struct FailedAttempts {
    /// When `GIVE UP AFTER` has passed since the first failed attempt, absent when the emitter
    /// declares no limit or the limit ends beyond every instant the monotonic clock reports.
    give_up_at: Option<Instant>,
    /// How the latest failed attempt ended.
    latest: ClientAttemptFailure,
}

impl FailedAttempts {
    /// Whether the delivery's limit has passed at `now`.
    fn has_run_out(&self, now: Instant) -> bool {
        match self.give_up_at {
            Some(give_up_at) => give_up_at <= now,
            None => false,
        }
    }
}

#[derive(Clone, PartialEq, Eq)]
enum AttemptHistory {
    Live { identity: Uuid, consumer: u64 },
    Acknowledged { consumer: u64 },
    Retried { consumer: u64 },
    Rejected { consumer: u64 },
    Stale,
}

struct Owner<R> {
    commands: mpsc::UnboundedReceiver<Command>,
    deliveries: HashMap<Uuid, RetainedDelivery>,
    pending: VecDeque<Uuid>,
    consumers: HashMap<u64, Consumer>,
    consumer_order: VecDeque<u64>,
    attempts: HashMap<Uuid, AttemptHistory>,
    attempt_order: VecDeque<Uuid>,
    next_consumer: u64,
    next_sequence: u64,
    window: AckWindow,
    ack_timeout: Duration,
    retry_backoff: Duration,
    retry_max_backoff: Duration,
    /// The emitter's `GIVE UP AFTER`, absent when it retries a delivery until a consumer takes it.
    give_up_after: Option<Duration>,
    series: ClientEmitterSeries,
    references: R,
    deadline_wakes: bool,
    /// The emitter's bound domain clock, which reads as stopping during a stop of the domain or
    /// the save of the node it runs on.
    clock: DomainClock,
}

impl<R: FnMut() -> Uuid + Send + 'static> Owner<R> {
    async fn run(mut self) {
        loop {
            self.expire();
            self.return_unconsumable();
            self.dispatch();
            let wake = self.next_wake();
            let command = match wake {
                Some(wake) => nervix_primitives::select! {
                    command = self.commands.recv() => command,
                    _ = nervix_primitives::declare_timer!(deadline, "Delivery owner. earliest deadline of its deliveries", sleep_until(wake)) => continue,
                },
                None => self.commands.recv().await,
            };
            let Some(command) = command else {
                self.series.reset_gauges();
                break;
            };
            if self.command(command) {
                break;
            }
        }
    }

    fn command(&mut self, command: Command) -> bool {
        match command {
            Command::Attach {
                max_batches,
                max_bytes,
                forwarded,
                reply,
            } => {
                let id = self.next_consumer;
                self.next_consumer = self
                    .next_consumer
                    .checked_add(1)
                    .verified("a node cannot attach u64::MAX consumers during its lifetime");
                let (events, receiver) = mpsc::unbounded_channel();
                self.consumers.insert(
                    id,
                    Consumer {
                        events,
                        max_batches,
                        max_bytes,
                        forwarded,
                        used_batches: 0,
                        used_bytes: 0,
                    },
                );
                self.consumer_order.push_back(id);
                self.series.attach(forwarded, max_bytes);
                tracing::debug!(
                    consumer = id,
                    forwarded,
                    max_batches,
                    "attached a client emitter consumer"
                );
                if reply.send((id, receiver)).is_err() {
                    self.detach(id);
                }
            }
            Command::Detach(id) => self.detach(id),
            Command::Lifecycle => {}
            Command::Publish {
                payload,
                reservation,
                reply,
            } => {
                let identity = payload.identity;
                if self.deliveries.contains_key(&identity) {
                    return false;
                }
                self.series.retain(payload.body.len());
                let sequence = self.next_sequence;
                self.next_sequence = self
                    .next_sequence
                    .checked_add(1)
                    .verified("a node cannot retain u64::MAX client batches during its lifetime");
                self.deliveries.insert(
                    identity,
                    RetainedDelivery {
                        payload,
                        sequence,
                        _reservation: reservation,
                        reply,
                        phase: DeliveryPhase::Pending {
                            due: Instant::now(),
                        },
                        retries: 0,
                        failed: None,
                    },
                );
                self.pending.push_back(identity);
                tracing::debug!(
                    %identity,
                    consumers = self.consumers.len(),
                    "retained a client emitter delivery"
                );
            }
            Command::Cancel(identity) => self.cancel(identity),
            Command::Answer {
                consumer,
                reference,
                answer,
                reply,
            } => {
                reply
                    .send(self.answer(consumer, reference, answer))
                    .means_peer_left("client emitter settlement requester");
            }
            Command::End { reset_metrics } => {
                if reset_metrics {
                    self.series.reset_gauges();
                }
                return true;
            }
        }
        false
    }

    fn answer(
        &mut self,
        consumer: u64,
        reference: Uuid,
        answer: ClientEmitterAnswer,
    ) -> Result<(), ClientEmitterRefusal> {
        if let ClientEmitterAnswer::Reject(reason) = &answer
            && (reason.is_empty() || reason.len() > 1024)
        {
            return Err(ClientEmitterRefusal::InvalidReason);
        }
        let history = self
            .attempts
            .get(&reference)
            .cloned()
            .ok_or(ClientEmitterRefusal::StaleReference)?;
        let AttemptHistory::Live {
            identity,
            consumer: owner,
        } = history
        else {
            return match (history, answer) {
                (AttemptHistory::Acknowledged { consumer: owner }, ClientEmitterAnswer::Ack)
                | (AttemptHistory::Retried { consumer: owner }, ClientEmitterAnswer::Retry)
                | (AttemptHistory::Rejected { consumer: owner }, ClientEmitterAnswer::Reject(_))
                    if owner == consumer =>
                {
                    Ok(())
                }
                _ => Err(ClientEmitterRefusal::StaleReference),
            };
        };
        if owner != consumer {
            return Err(ClientEmitterRefusal::WrongConsumer);
        }
        let Some(delivery) = self.deliveries.get(&identity) else {
            return Err(ClientEmitterRefusal::StaleReference);
        };
        if !matches!(delivery.phase, DeliveryPhase::Assigned { reference: active, .. } if active == reference)
        {
            return Err(ClientEmitterRefusal::StaleReference);
        }
        self.release_assignment(identity);
        let history = match answer {
            ClientEmitterAnswer::Ack => {
                self.series.ack();
                self.complete(identity, ClientEmitterResult::Acknowledged);
                AttemptHistory::Acknowledged { consumer }
            }
            ClientEmitterAnswer::Retry => {
                self.retry(identity, ClientAttemptFailure::AskedToRetry);
                AttemptHistory::Retried { consumer }
            }
            ClientEmitterAnswer::Reject(reason) => {
                self.series.reject();
                self.complete(identity, ClientEmitterResult::Rejected(reason));
                AttemptHistory::Rejected { consumer }
            }
        };
        self.attempts.insert(reference, history);
        self.remember_result(reference);
        Ok(())
    }

    /// Returns every waiting delivery to its emitter as unconsumed while the domain stops and no
    /// consumer is attached, because only a consumer that attaches could take it. A delivery waits
    /// as long as any consumer is attached, even one whose window is full, since that consumer
    /// takes it once it answers the batches it holds.
    fn return_unconsumable(&mut self) {
        if !self.consumers.is_empty() || !self.clock.is_stopping() {
            return;
        }
        let waiting = std::mem::take(&mut self.pending);
        for identity in waiting {
            let Some(delivery) = self.deliveries.get(&identity) else {
                continue;
            };
            if let DeliveryPhase::Pending { .. } = delivery.phase {
                tracing::debug!(
                    %identity,
                    "returned a client emitter delivery no consumer can take while its domain stops"
                );
                self.complete(identity, ClientEmitterResult::Unconsumed);
            }
        }
    }

    fn complete(&mut self, identity: Uuid, result: ClientEmitterResult) {
        if let Some(delivery) = self.deliveries.remove(&identity) {
            self.series.release(delivery.payload.body.len());
            delivery
                .reply
                .send(result)
                .means_peer_left("client emitter publisher");
        }
    }

    /// Offers the delivery again after the attempt that ended with `failure`, or gives it up once
    /// the emitter's `GIVE UP AFTER` has passed since its first failed attempt.
    fn retry(&mut self, identity: Uuid, failure: ClientAttemptFailure) {
        let now = Instant::now();
        let give_up_after = self.give_up_after;
        let Some(delivery) = self.deliveries.get_mut(&identity) else {
            return;
        };
        let failed = match delivery.failed {
            Some(earlier) => FailedAttempts {
                give_up_at: earlier.give_up_at,
                latest: failure,
            },
            None => {
                let give_up_at = match give_up_after {
                    Some(limit) => now.checked_add(limit),
                    None => None,
                };
                FailedAttempts {
                    give_up_at,
                    latest: failure,
                }
            }
        };
        delivery.failed = Some(failed);
        if failed.has_run_out(now) {
            self.give_up(identity, failure);
            return;
        }
        if let Some(delivery) = self.deliveries.get_mut(&identity) {
            self.series.retry();
            if delivery.retries < 9 {
                delivery.retries += 1;
            }
            let multiplier = 1_u32 << (delivery.retries - 1);
            let delay = self
                .retry_backoff
                .checked_mul(multiplier)
                .unwrap_or(self.retry_max_backoff)
                .min(self.retry_max_backoff);
            delivery.phase = DeliveryPhase::Pending {
                due: Instant::now() + delay,
            };
            self.pending.push_back(identity);
        }
    }

    fn release_assignment(&mut self, identity: Uuid) {
        let Some(delivery) = self.deliveries.get(&identity) else {
            return;
        };
        let DeliveryPhase::Assigned { consumer, .. } = delivery.phase else {
            return;
        };
        if let Some(worker) = self.consumers.get_mut(&consumer) {
            worker.used_batches -= 1;
            worker.used_bytes -= u64::try_from(delivery.payload.body.len())
                .assured("an in-memory IPC payload length fits in u64");
            self.series
                .unassign(delivery.payload.body.len(), worker.forwarded);
        }
    }

    fn detach(&mut self, id: u64) {
        let assigned = self
            .deliveries
            .iter()
            .filter_map(|(identity, delivery)| {
                matches!(delivery.phase, DeliveryPhase::Assigned { consumer, .. } if consumer == id)
                    .then_some(*identity)
            })
            .collect::<Vec<_>>();
        let revoked = assigned.len();
        for identity in assigned {
            self.revoke(identity, ClientAttemptFailure::Detached);
        }
        if let Some(consumer) = self.consumers.remove(&id) {
            self.series.detach(consumer.forwarded, consumer.max_bytes);
            tracing::debug!(consumer = id, revoked, "detached a client emitter consumer");
        }
        self.consumer_order.retain(|candidate| *candidate != id);
    }

    fn cancel(&mut self, identity: Uuid) {
        if let Some(delivery) = self.deliveries.get(&identity)
            && let DeliveryPhase::Assigned { reference, .. } = delivery.phase
        {
            self.attempts.insert(reference, AttemptHistory::Stale);
            self.remember_result(reference);
            self.release_assignment(identity);
        }
        if let Some(delivery) = self.deliveries.remove(&identity) {
            self.series.release(delivery.payload.body.len());
        }
    }

    fn revoke(&mut self, identity: Uuid, failure: ClientAttemptFailure) {
        if let Some(delivery) = self.deliveries.get(&identity)
            && let DeliveryPhase::Assigned { reference, .. } = delivery.phase
        {
            tracing::debug!(%identity, %reference, "revoked a client emitter attempt");
            self.attempts.insert(reference, AttemptHistory::Stale);
            self.remember_result(reference);
            self.release_assignment(identity);
        }
        self.retry(identity, failure);
    }

    /// Ends the delivery as given up: the emitter offers it no more, and its rows fail.
    fn give_up(&mut self, identity: Uuid, latest: ClientAttemptFailure) {
        tracing::debug!(%identity, %latest, "gave up a client emitter delivery");
        self.complete(identity, ClientEmitterResult::GivenUp(latest));
    }

    /// Revokes every attempt its consumer left unanswered past its `ACK TIMEOUT`, and gives up
    /// every delivery that waits for its next attempt after its limit has passed. An attempt in
    /// flight is decided by its own answer first, so a delivery its consumer acknowledges is never
    /// given up.
    fn expire(&mut self) {
        let now = Instant::now();
        let mut expired = Vec::new();
        let mut given_up = Vec::new();
        for (identity, delivery) in &self.deliveries {
            match delivery.phase {
                DeliveryPhase::Assigned { deadline, .. } => {
                    if deadline <= now {
                        expired.push(*identity);
                    }
                }
                DeliveryPhase::Pending { .. } => {
                    if let Some(failed) = delivery.failed
                        && failed.has_run_out(now)
                    {
                        given_up.push((*identity, failed.latest));
                    }
                }
            }
        }
        for identity in expired {
            self.revoke(identity, ClientAttemptFailure::Unanswered);
        }
        for (identity, latest) in given_up {
            self.give_up(identity, latest);
        }
    }

    fn next_wake(&self) -> Option<Instant> {
        if !self.deadline_wakes {
            return None;
        }
        let now = Instant::now();
        let mut wake: Option<Instant> = None;
        for delivery in self.deliveries.values() {
            let candidate = match delivery.phase {
                DeliveryPhase::Assigned { deadline, .. } => Some(deadline),
                DeliveryPhase::Pending { due } => {
                    // A delivery waiting for its next attempt is given up once its limit passes,
                    // which may come before that attempt is due.
                    let give_up_at = match delivery.failed {
                        Some(failed) => failed.give_up_at,
                        None => None,
                    };
                    if let Some(give_up_at) = give_up_at
                        && give_up_at < due
                    {
                        Some(give_up_at)
                    } else if due > now {
                        Some(due)
                    } else {
                        None
                    }
                }
            };
            if let Some(candidate) = candidate {
                wake = Some(match wake {
                    Some(earlier) => earlier.min(candidate),
                    None => candidate,
                });
            }
        }
        wake
    }

    fn stream_capacity(&self, identity: Uuid) -> bool {
        let Some(delivery) = self.deliveries.get(&identity) else {
            return false;
        };
        if matches!(self.window, AckWindow::Sequential)
            && self.deliveries.values().any(|candidate| {
                candidate.sequence < delivery.sequence
                    && candidate.payload.source == delivery.payload.source
                    && candidate.payload.branch == delivery.payload.branch
            })
        {
            return false;
        }
        let active = u64::try_from(
            self.deliveries
                .values()
                .filter(|candidate| {
                    matches!(candidate.phase, DeliveryPhase::Assigned { .. })
                        && candidate.payload.source == delivery.payload.source
                        && candidate.payload.branch == delivery.payload.branch
                })
                .count(),
        )
        .assured("the in-memory number of active attempts fits in u64");
        let limit = match self.window {
            AckWindow::Sequential => 1,
            AckWindow::Parallel { max } => max.get(),
        };
        active < limit
    }

    fn available_consumer(&mut self, bytes: u64) -> Option<u64> {
        for _ in 0..self.consumer_order.len() {
            let id = self.consumer_order.pop_front()?;
            self.consumer_order.push_back(id);
            let Some(consumer) = self.consumers.get(&id) else {
                continue;
            };
            if consumer.used_batches < consumer.max_batches
                && consumer
                    .used_bytes
                    .checked_add(bytes)
                    .is_some_and(|used| used <= consumer.max_bytes)
            {
                return Some(id);
            }
        }
        None
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(
            reason = "the retained delivery owner invokes its reference allocator; local \
                      allocator bodies remain checked"
        )
    )]
    fn dispatch(&mut self) {
        let rounds = self.pending.len();
        for _ in 0..rounds {
            let Some(identity) = self.pending.pop_front() else {
                break;
            };
            let Some(delivery) = self.deliveries.get(&identity) else {
                continue;
            };
            let DeliveryPhase::Pending { due } = delivery.phase else {
                continue;
            };
            let bytes = u64::try_from(delivery.payload.body.len())
                .assured("an in-memory IPC payload length fits in u64");
            if due > Instant::now() || !self.stream_capacity(identity) {
                self.pending.push_back(identity);
                continue;
            }
            let Some(consumer) = self.available_consumer(bytes) else {
                self.pending.push_back(identity);
                continue;
            };
            let reference = (self.references)();
            let delivery = self
                .deliveries
                .get_mut(&identity)
                .verified("the pending queue only contains retained delivery identities");
            delivery.phase = DeliveryPhase::Assigned {
                consumer,
                reference,
                deadline: Instant::now() + self.ack_timeout,
            };
            let event = ClientEmitterDelivery {
                payload: delivery.payload.clone(),
                reference,
            };
            let worker = self
                .consumers
                .get_mut(&consumer)
                .verified("the chosen consumer remains attached until this dispatch ends");
            worker.used_batches += 1;
            worker.used_bytes += bytes;
            self.series
                .assign(delivery.payload.body.len(), worker.forwarded);
            tracing::debug!(
                %identity,
                %reference,
                consumer,
                "assigned a client emitter attempt"
            );
            self.attempts
                .insert(reference, AttemptHistory::Live { identity, consumer });
            if worker.events.send(event).is_err() {
                self.detach(consumer);
            }
        }
    }

    fn retained_results_limit() -> usize {
        usize::try_from(nervix_models::MAX_CLIENT_CONSUMER_BATCHES)
            .assured("the consumer batch bound fits the native address space")
            .checked_mul(2)
            .assured("two consumer batch windows fit the native address space")
    }

    fn remember_result(&mut self, reference: Uuid) {
        self.attempt_order.push_back(reference);
        while self.attempt_order.len() > Self::retained_results_limit() {
            if let Some(expired) = self.attempt_order.pop_front() {
                self.attempts.remove(&expired);
            }
        }
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::num::NonZeroU64;

    use nervix_models::{FieldName, ParseAsType};

    use super::*;
    use crate::runtime::RuntimeValue;

    fn fields() -> Vec<SchemaField> {
        vec![SchemaField {
            name: FieldName::parse("id").assured("literal field name"),
            ty: ParseAsType::String,
            optional: false,
            sensitive: false,
        }]
    }

    fn description(window: AckWindow, ack_timeout: Duration) -> ClientEmitterDescription {
        ClientEmitterDescription {
            fields: fields(),
            maximum_payload_bytes: 1024,
            maximum_payload_rows: 64,
            window,
            ack_timeout,
            retry_backoff: Duration::from_millis(1),
            retry_max_backoff: Duration::from_millis(8),
            give_up_after: None,
        }
    }

    fn series() -> ClientEmitterSeries {
        crate::metrics::RuntimeMetrics::default().client_emitter_series(
            &DomainName::parse("test").assured("literal domain name"),
            &EmitterName::parse("output").assured("literal emitter name"),
        )
    }

    #[nervix_primitives::test]
    async fn consumers_require_the_exact_output_contract_and_enough_credit() {
        let budget = ClientEmitterBudget::default();
        let endpoint = ClientEmitterEndpoint::new(
            description(AckWindow::Sequential, Duration::from_secs(2)),
            budget.clone(),
            series(),
        );
        let mut different = fields();
        different[0].sensitive = true;
        let credit = NonZeroU64::new(1024).assured("literal credit");
        assert!(matches!(
            endpoint.open(&different, 1, credit, false).await,
            Err(ClientEmitterRefusal::SchemaMismatch)
        ));
        assert!(matches!(
            endpoint.open(&fields(), 0, credit, false).await,
            Err(ClientEmitterRefusal::InvalidWindow)
        ));
        assert!(matches!(
            endpoint
                .open(
                    &fields(),
                    1,
                    NonZeroU64::new(1023).assured("literal credit"),
                    false,
                )
                .await,
            Err(ClientEmitterRefusal::InvalidWindow)
        ));
        let full = NonZeroU64::new(budget.capacity()).assured("node credit is nonzero");
        let grant = budget
            .try_grant(full)
            .expect("full node budget is available");
        assert!(budget.try_grant(credit).is_none());
        drop(grant);
        assert!(budget.try_grant(credit).is_some());
    }

    fn test_payload() -> ClientEmitterPayload {
        ClientEmitterPayload {
            identity: Uuid::now_v7(),
            source: RelayName::parse("orders").assured("literal relay name"),
            branch: None,
            body: Bytes::from_static(b"arrow ipc test bytes"),
            members: 1,
            execution_now: Timestamp::now(),
        }
    }

    /// A clock bound to a domain that stops on this node, as a stopping node's save makes it.
    fn stopping_clock() -> DomainClock {
        let domain = super::super::domain("stopping");
        let lifecycle = super::super::DomainClockLifecycle::new(domain.clone());
        lifecycle.mark_node_saving();
        lifecycle.synchronize(
            &super::super::unpaced_domain_state(domain.as_str()),
            &super::super::test_domain_clock_authority(),
        );
        lifecycle
            .bind()
            .assured("the fixture installs an unpaced domain clock")
    }

    #[nervix_primitives::test(start_paused = true)]
    async fn a_delivery_no_consumer_can_take_while_its_domain_stops_returns_to_its_emitter() {
        let endpoint = ClientEmitterEndpoint::new_on(
            description(AckWindow::Sequential, Duration::from_secs(2)),
            ClientEmitterBudget::default(),
            series(),
            stopping_clock(),
        );

        let result = nervix_primitives::time::timeout(
            Duration::from_secs(60),
            endpoint.publish(test_payload()),
        )
        .await
        .expect("a stopping domain's delivery with no consumer returns at once");

        assert_eq!(result, Ok(ClientEmitterResult::Unconsumed));
    }

    #[nervix_primitives::test(start_paused = true)]
    async fn a_running_domain_keeps_a_delivery_until_a_consumer_takes_it() {
        let endpoint = Arc::new(ClientEmitterEndpoint::new(
            description(AckWindow::Sequential, Duration::from_secs(2)),
            ClientEmitterBudget::default(),
            series(),
        ));
        let publisher = nervix_primitives::task::spawn({
            let endpoint = endpoint.clone();
            async move { endpoint.publish(test_payload()).await }
        });
        nervix_primitives::time::sleep(Duration::from_secs(60)).await;
        assert!(
            !publisher.is_finished(),
            "a running domain's delivery waits for a consumer"
        );

        let mut consumer = endpoint
            .open(
                &fields(),
                1,
                NonZeroU64::new(1024).assured("literal credit"),
                false,
            )
            .await
            .expect("consumer opens");
        let attempt = consumer
            .deliveries
            .recv()
            .await
            .expect("the waiting delivery reaches the consumer that attached");
        consumer
            .answer(attempt.reference, ClientEmitterAnswer::Ack)
            .await
            .expect("acknowledgement confirmed");
        assert_eq!(
            publisher.await.expect("publisher runs"),
            Ok(ClientEmitterResult::Acknowledged)
        );
    }

    /// `GIVE UP AFTER 0s` never offers a delivery again: the consumer's first request to receive it
    /// again gives it up, its reservation returns, and the emitter learns how the attempt ended.
    #[nervix_primitives::test]
    async fn a_zero_limit_gives_a_delivery_up_at_its_first_failed_attempt() {
        let budget = ClientEmitterBudget::default();
        let endpoint = Arc::new(ClientEmitterEndpoint::new(
            ClientEmitterDescription {
                give_up_after: Some(Duration::ZERO),
                ..description(AckWindow::Sequential, Duration::from_secs(2))
            },
            budget.clone(),
            series(),
        ));
        let mut consumer = endpoint
            .open(
                &fields(),
                1,
                NonZeroU64::new(1024).assured("literal credit"),
                false,
            )
            .await
            .assured("consumer opens");
        let publisher = nervix_primitives::task::spawn({
            let endpoint = endpoint.clone();
            async move { endpoint.publish(test_payload()).await }
        });
        let attempt = consumer
            .deliveries
            .recv()
            .await
            .assured("the delivery reaches the attached consumer");
        consumer
            .answer(attempt.reference, ClientEmitterAnswer::Retry)
            .await
            .assured("the request to receive it again is accepted");

        assert_eq!(
            publisher.await.assured("publisher runs"),
            Ok(ClientEmitterResult::GivenUp(
                ClientAttemptFailure::AskedToRetry
            ))
        );
        assert_eq!(
            budget.used(),
            0,
            "a given-up delivery returns its reservation"
        );
        assert!(
            consumer.deliveries.try_recv().is_err(),
            "a given-up delivery is offered no more"
        );
    }

    /// A delivery retried before its limit passes is offered again, and the limit counts from its
    /// first failed attempt: once it has passed, the delivery waiting for its next attempt is given
    /// up at the limit, naming the latest attempt, without being offered once more.
    #[nervix_primitives::test(start_paused = true)]
    async fn a_retried_delivery_is_given_up_once_its_limit_passes_since_the_first_failure() {
        let limit = Duration::from_secs(10);
        let endpoint = Arc::new(ClientEmitterEndpoint::new(
            ClientEmitterDescription {
                retry_backoff: Duration::from_secs(4),
                retry_max_backoff: Duration::from_secs(8),
                give_up_after: Some(limit),
                ..description(AckWindow::Sequential, Duration::from_secs(2))
            },
            ClientEmitterBudget::default(),
            series(),
        ));
        let mut consumer = endpoint
            .open(
                &fields(),
                1,
                NonZeroU64::new(1024).assured("literal credit"),
                false,
            )
            .await
            .assured("consumer opens");
        let publisher = nervix_primitives::task::spawn({
            let endpoint = endpoint.clone();
            async move { endpoint.publish(test_payload()).await }
        });
        let first = consumer
            .deliveries
            .recv()
            .await
            .assured("the first attempt reaches the consumer");
        let first_failure = nervix_primitives::time::Instant::now();
        consumer
            .answer(first.reference, ClientEmitterAnswer::Retry)
            .await
            .assured("the request to receive it again is accepted");
        // The second attempt comes after the first backoff and is left unanswered, so its ACK
        // TIMEOUT revokes it: a failed attempt before the limit, which schedules the next one.
        let second = consumer
            .deliveries
            .recv()
            .await
            .assured("a delivery retried before its limit is offered again");
        assert_eq!(second.payload.identity, first.payload.identity);

        let result = publisher.await.assured("publisher runs");
        let given_up_after = first_failure.elapsed();
        assert_eq!(
            result,
            Ok(ClientEmitterResult::GivenUp(
                ClientAttemptFailure::Unanswered
            ))
        );
        assert!(
            given_up_after >= limit,
            "the delivery was given up {given_up_after:?} after its first failed attempt, before \
             its limit of {limit:?}"
        );
        assert!(
            given_up_after < limit + Duration::from_secs(8),
            "the delivery waited for an attempt due after its limit: given up after \
             {given_up_after:?}"
        );
        assert!(
            consumer.deliveries.try_recv().is_err(),
            "a delivery whose limit passed while it waited is not offered once more"
        );
    }

    #[nervix_primitives::test]
    async fn rejecting_a_live_attempt_returns_the_application_reason_to_the_source() {
        let endpoint = ClientEmitterEndpoint::new(
            description(AckWindow::Sequential, Duration::from_secs(2)),
            ClientEmitterBudget::default(),
            series(),
        );
        let mut consumer = endpoint
            .open(
                &fields(),
                1,
                NonZeroU64::new(1024).assured("literal credit"),
                false,
            )
            .await
            .expect("consumer opens");
        let publisher = nervix_primitives::task::spawn(async move {
            endpoint
                .publish(ClientEmitterPayload {
                    identity: Uuid::now_v7(),
                    source: RelayName::parse("orders").assured("literal relay name"),
                    branch: None,
                    body: Bytes::from_static(b"arrow ipc test bytes"),
                    members: 1,
                    execution_now: Timestamp::now(),
                })
                .await
        });
        let attempt =
            nervix_primitives::time::timeout(Duration::from_secs(1), consumer.deliveries.recv())
                .await
                .expect("attempt arrives")
                .expect("consumer stays open");
        assert_eq!(
            consumer
                .answer(
                    attempt.reference,
                    ClientEmitterAnswer::Reject(String::new())
                )
                .await,
            Err(ClientEmitterRefusal::InvalidReason)
        );
        consumer
            .answer(
                attempt.reference,
                ClientEmitterAnswer::Reject("application rejected".into()),
            )
            .await
            .expect("rejection confirmed");
        assert_eq!(
            publisher.await.expect("publisher runs"),
            Ok(ClientEmitterResult::Rejected("application rejected".into()))
        );
        consumer
            .answer(
                attempt.reference,
                ClientEmitterAnswer::Reject("same result".into()),
            )
            .await
            .expect("duplicate rejection is confirmed while retained");
    }

    #[nervix_primitives::test]
    async fn a_retry_revokes_the_first_worker_and_keeps_the_payload_until_ack() {
        let budget = ClientEmitterBudget::default();
        let endpoint = ClientEmitterEndpoint::new(
            description(AckWindow::Sequential, Duration::from_secs(2)),
            budget.clone(),
            series(),
        );
        let credit = NonZeroU64::new(1024).assured("literal credit");
        let mut first = endpoint
            .open(&fields(), 1, credit, false)
            .await
            .expect("first consumer opens");
        let mut second = endpoint
            .open(&fields(), 1, credit, false)
            .await
            .expect("second consumer opens");
        let body = Bytes::from_static(b"arrow ipc test bytes");
        let identity = Uuid::now_v7();
        let producer = nervix_primitives::task::spawn(async move {
            endpoint
                .publish(ClientEmitterPayload {
                    identity,
                    source: RelayName::parse("orders").assured("literal relay name"),
                    branch: None,
                    body,
                    members: 1,
                    execution_now: Timestamp::now(),
                })
                .await
        });
        let attempt =
            nervix_primitives::time::timeout(Duration::from_secs(1), first.deliveries.recv())
                .await
                .expect("first attempt arrives")
                .expect("consumer stays open");
        assert_eq!(attempt.payload.identity, identity);
        assert_eq!(
            budget.used(),
            u64::try_from(attempt.payload.body.len()).assured("test payload length fits in u64")
        );
        first
            .answer(attempt.reference, ClientEmitterAnswer::Retry)
            .await
            .expect("retry accepted");
        let replacement =
            nervix_primitives::time::timeout(Duration::from_secs(1), second.deliveries.recv())
                .await
                .expect("replacement arrives")
                .expect("consumer stays open");
        assert_eq!(replacement.payload.identity, attempt.payload.identity);
        assert_eq!(replacement.payload.body, attempt.payload.body);
        assert_ne!(replacement.reference, attempt.reference);
        assert_eq!(
            first
                .answer(attempt.reference, ClientEmitterAnswer::Ack)
                .await,
            Err(ClientEmitterRefusal::StaleReference)
        );
        second
            .answer(replacement.reference, ClientEmitterAnswer::Ack)
            .await
            .expect("ACK accepted");
        assert_eq!(
            producer.await.expect("publisher runs"),
            Ok(ClientEmitterResult::Acknowledged)
        );
        assert_eq!(budget.used(), 0);
        second
            .answer(replacement.reference, ClientEmitterAnswer::Ack)
            .await
            .expect("duplicate ACK remains idempotent while retained");
    }

    #[nervix_primitives::test]
    async fn sequential_output_blocks_only_its_own_source_and_branch() {
        let endpoint = Arc::new(ClientEmitterEndpoint::new(
            description(AckWindow::Sequential, Duration::from_secs(2)),
            ClientEmitterBudget::default(),
            series(),
        ));
        let credit = NonZeroU64::new(1024).assured("literal credit");
        let mut first = endpoint
            .open(&fields(), 1, credit, false)
            .await
            .expect("first consumer opens");
        let mut second = endpoint
            .open(&fields(), 1, credit, false)
            .await
            .expect("second consumer opens");
        let publish = |source: &'static str| {
            let endpoint = endpoint.clone();
            nervix_primitives::task::spawn(async move {
                endpoint
                    .publish(ClientEmitterPayload {
                        identity: Uuid::now_v7(),
                        source: RelayName::parse(source).assured("literal relay name"),
                        branch: None,
                        body: Bytes::from_static(b"arrow ipc test bytes"),
                        members: 1,
                        execution_now: Timestamp::now(),
                    })
                    .await
            })
        };
        let first_publisher = publish("orders");
        let first_attempt =
            nervix_primitives::time::timeout(Duration::from_secs(1), first.deliveries.recv())
                .await
                .expect("first attempt arrives")
                .expect("first consumer stays open");
        let second_publisher = publish("orders");
        let independent_publisher = publish("invoices");
        let independent_attempt =
            nervix_primitives::time::timeout(Duration::from_secs(1), second.deliveries.recv())
                .await
                .expect("independent source arrives")
                .expect("second consumer stays open");
        assert_eq!(independent_attempt.payload.source.as_str(), "invoices");
        assert!(matches!(
            first.deliveries.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
        first
            .answer(first_attempt.reference, ClientEmitterAnswer::Ack)
            .await
            .expect("first ACK");
        let second_attempt =
            nervix_primitives::time::timeout(Duration::from_secs(1), first.deliveries.recv())
                .await
                .expect("second source attempt arrives after ACK")
                .expect("first consumer stays open");
        assert_eq!(second_attempt.payload.source.as_str(), "orders");
        first
            .answer(second_attempt.reference, ClientEmitterAnswer::Ack)
            .await
            .expect("second ACK");
        second
            .answer(independent_attempt.reference, ClientEmitterAnswer::Ack)
            .await
            .expect("independent ACK");
        for publisher in [first_publisher, second_publisher, independent_publisher] {
            assert_eq!(
                publisher.await.expect("publisher runs"),
                Ok(ClientEmitterResult::Acknowledged)
            );
        }
    }

    #[nervix_primitives::test]
    async fn sequential_output_assigns_distinct_branches_independently() {
        let endpoint = Arc::new(ClientEmitterEndpoint::new(
            description(AckWindow::Sequential, Duration::from_secs(2)),
            ClientEmitterBudget::default(),
            series(),
        ));
        let credit = NonZeroU64::new(1024).assured("literal credit");
        let mut first = endpoint
            .open(&fields(), 1, credit, false)
            .await
            .expect("first consumer opens");
        let mut second = endpoint
            .open(&fields(), 1, credit, false)
            .await
            .expect("second consumer opens");
        let publish = |tenant: &'static str| {
            let endpoint = endpoint.clone();
            nervix_primitives::task::spawn(async move {
                endpoint
                    .publish(ClientEmitterPayload {
                        identity: Uuid::now_v7(),
                        source: RelayName::parse("orders").assured("literal relay name"),
                        branch: Some(
                            BranchKey::from_fields([(
                                FieldName::parse("tenant").assured("literal branch field"),
                                RuntimeValue::String(tenant.to_string()),
                            )])
                            .assured("branch key"),
                        ),
                        body: Bytes::from_static(b"arrow ipc test bytes"),
                        members: 1,
                        execution_now: Timestamp::now(),
                    })
                    .await
            })
        };
        let first_publisher = publish("acme");
        let first_attempt =
            nervix_primitives::time::timeout(Duration::from_secs(1), first.deliveries.recv())
                .await
                .expect("first branch arrives")
                .expect("first consumer stays open");
        let second_publisher = publish("beta");
        let second_attempt =
            nervix_primitives::time::timeout(Duration::from_secs(1), second.deliveries.recv())
                .await
                .expect("other branch arrives before first ACK")
                .expect("second consumer stays open");
        assert_ne!(first_attempt.payload.branch, second_attempt.payload.branch);
        first
            .answer(first_attempt.reference, ClientEmitterAnswer::Ack)
            .await
            .expect("first ACK");
        second
            .answer(second_attempt.reference, ClientEmitterAnswer::Ack)
            .await
            .expect("second ACK");
        assert_eq!(
            first_publisher.await.expect("publisher runs"),
            Ok(ClientEmitterResult::Acknowledged)
        );
        assert_eq!(
            second_publisher.await.expect("publisher runs"),
            Ok(ClientEmitterResult::Acknowledged)
        );
    }

    #[nervix_primitives::test]
    async fn parallel_window_and_timeout_reassignment_keep_one_live_attempt_per_delivery() {
        let endpoint = Arc::new(ClientEmitterEndpoint::new(
            description(
                AckWindow::Parallel {
                    max: NonZeroU64::new(2).assured("literal window"),
                },
                Duration::from_millis(500),
            ),
            ClientEmitterBudget::default(),
            series(),
        ));
        let credit = NonZeroU64::new(1024).assured("literal credit");
        let mut first = endpoint
            .open(&fields(), 2, credit, false)
            .await
            .expect("first consumer opens");
        let mut second = endpoint
            .open(&fields(), 2, credit, false)
            .await
            .expect("second consumer opens");
        let publish = || {
            let endpoint = endpoint.clone();
            nervix_primitives::task::spawn(async move {
                endpoint
                    .publish(ClientEmitterPayload {
                        identity: Uuid::now_v7(),
                        source: RelayName::parse("orders").assured("literal relay name"),
                        branch: None,
                        body: Bytes::from_static(b"arrow ipc test bytes"),
                        members: 1,
                        execution_now: Timestamp::now(),
                    })
                    .await
            })
        };
        let first_publisher = publish();
        let first_attempt =
            nervix_primitives::time::timeout(Duration::from_secs(1), first.deliveries.recv())
                .await
                .expect("first attempt arrives")
                .expect("first consumer stays open");
        let second_publisher = publish();
        let second_attempt =
            nervix_primitives::time::timeout(Duration::from_secs(1), second.deliveries.recv())
                .await
                .expect("second attempt arrives")
                .expect("second consumer stays open");
        let third_publisher = publish();
        nervix_primitives::task::yield_now().await;
        assert!(matches!(
            first.deliveries.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
        assert!(matches!(
            second.deliveries.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
        first
            .answer(first_attempt.reference, ClientEmitterAnswer::Ack)
            .await
            .expect("first ACK");
        let third_attempt =
            nervix_primitives::time::timeout(Duration::from_secs(1), first.deliveries.recv())
                .await
                .expect("third attempt starts after the first ACK")
                .expect("first consumer stays open");
        assert_ne!(
            third_attempt.payload.identity,
            first_attempt.payload.identity
        );
        second
            .answer(second_attempt.reference, ClientEmitterAnswer::Ack)
            .await
            .expect("second ACK");
        first
            .answer(third_attempt.reference, ClientEmitterAnswer::Ack)
            .await
            .expect("third ACK");
        for publisher in [first_publisher, second_publisher, third_publisher] {
            assert_eq!(
                publisher.await.expect("publisher runs"),
                Ok(ClientEmitterResult::Acknowledged)
            );
        }

        let retry_publisher = publish();
        let timed_attempt =
            nervix_primitives::time::timeout(Duration::from_secs(1), second.deliveries.recv())
                .await
                .expect("timed attempt arrives")
                .expect("second consumer stays open");
        let replacement =
            nervix_primitives::time::timeout(Duration::from_secs(2), first.deliveries.recv())
                .await
                .expect("replacement arrives after timeout")
                .expect("first consumer stays open");
        assert_eq!(replacement.payload.identity, timed_attempt.payload.identity);
        assert_ne!(replacement.reference, timed_attempt.reference);
        assert_eq!(
            second
                .answer(timed_attempt.reference, ClientEmitterAnswer::Ack)
                .await,
            Err(ClientEmitterRefusal::StaleReference)
        );
        first
            .answer(replacement.reference, ClientEmitterAnswer::Ack)
            .await
            .expect("replacement ACK");
        assert_eq!(
            retry_publisher.await.expect("publisher runs"),
            Ok(ClientEmitterResult::Acknowledged)
        );
    }

    #[nervix_primitives::test]
    async fn opening_a_consumer_holds_no_registry_guard_while_its_endpoint_answers() {
        let runtime = Runtime::new();
        let domain = DomainName::parse("test").assured("literal domain name");
        let emitter = EmitterName::parse("output").assured("literal emitter name");
        let key = DomainNodeRef::node_in(domain.clone(), ModelKind::Emitter, emitter.clone());
        let endpoint = Arc::new(ClientEmitterEndpoint::new(
            description(AckWindow::Sequential, Duration::from_secs(2)),
            ClientEmitterBudget::default(),
            series(),
        ));
        runtime.inner.client_emitters.insert(key.clone(), endpoint);
        let credit = NonZeroU64::new(1024).assured("literal credit");
        let expected_fields = fields();
        let opening =
            runtime.open_client_consumer(&domain, &emitter, &expected_fields, 1, credit, false);
        let mut opening = std::pin::pin!(opening);

        // The first poll takes the endpoint and asks its owner to attach a consumer. This task has
        // not yielded since, so the owner has not answered and the open is waiting for it.
        assert!(futures_util::poll!(&mut opening).is_pending());
        // An ending endpoint removes itself from the registry under the shard's write side, so that
        // side stays free while an open waits for the owner.
        assert!(
            runtime.inner.client_emitters.try_get_mut(&key).is_present(),
            "a waiting open holds no registry guard"
        );

        let (_, consumer) = opening.await.expect("the consumer opens");
        drop(consumer);
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[path = "client_emitter_shuttle_tests.rs"]
mod shuttle_tests;
