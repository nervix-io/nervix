//! One exchange with a server, and the dispatcher that routes every frame it receives.
//!
//! Layer: edges.
//!
//! Every request of an exchange takes an identity that is non-zero and never reused on that
//! exchange, and its waiter is registered under that identity before its frame is sent. Every
//! reply names the identity it answers, so the reader completes exactly the waiter it belongs to,
//! whatever order replies arrive in. Each exchange owns its identities and waiters, so a reply of
//! an earlier exchange can never complete a request of a later one.
//!
//! - **Owns.** Request correlation, including the reply kind each request accepts and the execution
//!   a command's outcome must name, the waiters of an exchange, the reassembly of replies too large
//!   for one frame, the subscriptions an exchange holds, and unsolicited messages and domain clock
//!   replies to the client's event emitters.
//! - **Depends on.** The wire contract's frames and tonic's gRPC client.
//! - **Must not know.** Query semantics, how an outcome is routed, or how a lost exchange is
//!   recovered.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use std::{
    collections::VecDeque,
    fmt::Display,
    num::{NonZeroU32, NonZeroU64},
    time::Duration,
};

use ahash::{HashMap, HashSet};
use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_wire::{
    self as wire, AttachDisposition, BufferedWasmStateRead, CancelRequest, ClientFrame,
    ClientMessage, ClientRequest, ClientRequestKind, DescribeRecord, DomainInfo, EncodedFrame,
    Leadership, OpenIngestorDisposition, ProducerId, RefusedOpenAvailable, RefusedOpenKind, Reply,
    ReplyBody, ReplyBodyKind, RequestId, RowSchema, ServerFrame, ServerMessage, SessionLimits,
    SubmissionRowsAssembly, SubmissionRowsPart, SubscribeDisposition, SubscriptionHandle,
    SubscriptionOpened, TransferAssembly, TransferPart, UnsubscribeDisposition, VerifiedFrame,
    WaitingOperation, WasmStateReadSequence, WasmStateRecord, grpc::EXCHANGE_PATH,
};
use nervix_models::{
    ClientSubmissionOutcome, ClientSubmissionRows, CommandExecutionReference, RelayName,
    TransactionStatus,
};
use nervix_primitives::{
    stream::{Stream, StreamExt as _, wrappers::ReceiverStream},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
        blocking::Mutex as SyncMutex,
        mpsc, oneshot, watch,
    },
    task::{AbortOnDropHandle, JoinHandle},
    time::Instant,
};
use nervix_recovery::{Discarded as _, NoReceiver as _, Reported as _};
use tonic::{Request, Status, codegen::http::uri::PathAndQuery, transport::Channel};

use crate::{
    call_deadline::CallDeadline,
    connection::GrpcConnector,
    domain_clock::DomainClockAttachments,
    error::{ClientError, RequestKind},
    events::{ServerEvent, SubscriptionEvent, SubscriptionRowsEvent},
    leader_retry::{LeaderRetry, LeadershipAnnouncements},
    poison::Poison,
    producer::ProducerRegistry,
    refused_opens::RefusedOpenWaiters,
    subscriptions::DesiredSubscriptions,
};

/// Explicit default policy used by isolated protocol fixtures.
#[cfg(test)]
pub(crate) const SESSION_LIMITS: SessionLimits = SessionLimits::DEFAULT;

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(crate) enum EventQueueError {
    /// Events arrived faster than they were read, and the queue dropped the ones it held. The
    /// events that arrive after the gap follow it.
    #[error("the event queue dropped events that were not read in time")]
    Overflow,
    /// The generation the read began on ended.
    #[error("the session of the event queue ended")]
    Closed,
}

/// Whether a generation's queue delivers events, owes its reader a gap, or has ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum QueueCondition {
    /// Events are retained in the order they arrived.
    Delivering,
    /// An event did not fit, so the queue dropped it and every event it held. Events that arrive
    /// later are retained behind the gap, which the next read reports first.
    Overflowed,
    /// The generation ended, and the queue retains nothing more for it.
    Closed,
}

struct QueuedEvent<T> {
    value: T,
    bytes: usize,
}

#[derive(Clone, Copy)]
struct QueueByteLimits {
    total: usize,
    per_subscription: Option<usize>,
}

/// A subscription budget is installed once with its exchange generation.
#[derive(Clone, Copy)]
enum QueueBudget {
    Fixed(usize),
    SessionSubscriptions {
        retained_frames: std::num::NonZeroUsize,
        subscriptions: std::num::NonZeroUsize,
    },
}

impl QueueBudget {
    fn resolve(self, limits: &SessionLimits) -> Result<QueueByteLimits, Report<ClientError>> {
        match self {
            Self::Fixed(total) => Ok(QueueByteLimits {
                total,
                per_subscription: None,
            }),
            Self::SessionSubscriptions {
                retained_frames,
                subscriptions,
            } => {
                let (bytes, total_bytes) = crate::capabilities::subscription_byte_limits(
                    limits,
                    retained_frames,
                    subscriptions,
                )?;
                Ok(QueueByteLimits {
                    total: total_bytes,
                    per_subscription: Some(bytes),
                })
            }
        }
    }
}

struct EventQueueState<T> {
    byte_limits: Option<QueueByteLimits>,
    generation: Arc<()>,
    events: VecDeque<QueuedEvent<T>>,
    bytes: usize,
    condition: QueueCondition,
    subscription_usage: HashMap<SubscriptionHandle, QueueUsage>,
    overflowed_subscriptions: HashSet<SubscriptionHandle>,
    overflow_events: VecDeque<T>,
}

impl<T> EventQueueState<T> {
    fn push_subscription(
        &mut self,
        value: T,
        bytes: usize,
        policy: &SubscriptionQueuePolicy<T>,
        max_records: usize,
        limits: QueueByteLimits,
    ) -> bool {
        let key = (policy.key)(&value);
        if self.overflowed_subscriptions.contains(&key) {
            return false;
        }
        let (records, retained_bytes) = match self.subscription_usage.get(&key) {
            Some(usage) => (usage.records, usage.bytes),
            None => (0, 0),
        };
        let next_subscription_bytes = retained_bytes.checked_add(bytes);
        let next_total_bytes = self.bytes.checked_add(bytes);
        let subscription_fits = records < policy.max_records
            && next_subscription_bytes.is_some_and(|next| {
                next <= limits.per_subscription.assured(
                    "subscription queues install a per-subscription budget with their generation",
                )
            });
        let total_fits = self.events.len() < max_records
            && next_total_bytes.is_some_and(|next| next <= limits.total);
        if !subscription_fits || !total_fits {
            let mut retained = VecDeque::new();
            while let Some(event) = self.events.pop_front() {
                if (policy.key)(&event.value) == key {
                    self.bytes = self.bytes.checked_sub(event.bytes).assured(
                        "global retained bytes include every subscription event until removal",
                    );
                } else {
                    retained.push_back(event);
                }
            }
            self.events = retained;
            self.subscription_usage.remove(&key).discarded(
                "an event overflows its subscription whether or not that subscription already \
                 retained events",
            );
            self.overflowed_subscriptions.insert(key);
            self.overflow_events.push_back((policy.overflow)(&value));
            return true;
        }
        let usage = self.subscription_usage.entry(key).or_default();
        usage.records = usage
            .records
            .checked_add(1)
            .assured("a subscription record count below its finite capacity has room for one more");
        usage.bytes =
            next_subscription_bytes.assured("a subscription event fits its retained byte capacity");
        self.bytes = next_total_bytes.assured("a subscription event fits the global byte capacity");
        self.events.push_back(QueuedEvent { value, bytes });
        false
    }

    fn pop_event(&mut self, policy: Option<&SubscriptionQueuePolicy<T>>) -> Option<T> {
        if let Some(overflow) = self.overflow_events.pop_front() {
            return Some(overflow);
        }
        let event = self.events.pop_front()?;
        self.bytes = self
            .bytes
            .checked_sub(event.bytes)
            .assured("queued bytes include every retained event until it is removed");
        if let Some(policy) = policy {
            let key = (policy.key)(&event.value);
            let usage = self
                .subscription_usage
                .get_mut(&key)
                .assured("every retained subscription event has a usage entry");
            usage.records = usage
                .records
                .checked_sub(1)
                .assured("a retained subscription event contributes one to its record count");
            usage.bytes = usage
                .bytes
                .checked_sub(event.bytes)
                .assured("a retained subscription event contributes its bytes to the subscription");
            if usage.records == 0 {
                self.subscription_usage.remove(&key).discarded(
                    "the popped event already removed the subscription's final retained record",
                );
            }
        }
        Some(event.value)
    }
}

#[derive(Default)]
struct QueueUsage {
    records: usize,
    bytes: usize,
}

struct SubscriptionQueuePolicy<T> {
    key: fn(&T) -> SubscriptionHandle,
    overflow: fn(&T) -> T,
    max_records: usize,
}

struct EventQueueInner<T> {
    state: SyncMutex<EventQueueState<T>>,
    changed: watch::Sender<()>,
    max_records: usize,
    budget: QueueBudget,
    subscription: Option<SubscriptionQueuePolicy<T>>,
}

/// A generation-scoped event queue. An unread consumer cannot hold the exchange reader: when the
/// bounded queue fills, it drops what it held and reports the gap to its reader, and the exchange
/// reader keeps routing replies.
pub(crate) struct EventQueue<T> {
    inner: Arc<EventQueueInner<T>>,
}

impl<T> Clone for EventQueue<T> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<T> EventQueue<T> {
    pub(crate) fn new(max_records: usize, max_bytes: usize) -> Self {
        Self::with_policy(max_records, QueueBudget::Fixed(max_bytes), None)
    }

    fn with_policy(
        max_records: usize,
        budget: QueueBudget,
        subscription: Option<SubscriptionQueuePolicy<T>>,
    ) -> Self {
        let (changed, _) = watch::channel(());
        Self {
            inner: Arc::new(EventQueueInner {
                state: SyncMutex::new(EventQueueState {
                    byte_limits: match budget {
                        QueueBudget::Fixed(total) => Some(QueueByteLimits {
                            total,
                            per_subscription: None,
                        }),
                        QueueBudget::SessionSubscriptions { .. } => None,
                    },
                    generation: Arc::new(()),
                    events: VecDeque::new(),
                    bytes: 0,
                    condition: match budget {
                        QueueBudget::Fixed(_) => QueueCondition::Delivering,
                        QueueBudget::SessionSubscriptions { .. } => QueueCondition::Closed,
                    },
                    subscription_usage: HashMap::default(),
                    overflowed_subscriptions: HashSet::default(),
                    overflow_events: VecDeque::new(),
                }),
                changed,
                max_records,
                budget,
                subscription,
            }),
        }
    }

    pub(crate) fn begin(
        &self,
        generation: &Arc<()>,
        limits: &SessionLimits,
    ) -> Result<(), Report<ClientError>> {
        let byte_limits = self.inner.budget.resolve(limits)?;
        let mut state = self.inner.state.lock();
        state.byte_limits = Some(byte_limits);
        state.generation = generation.clone();
        state.events.clear();
        state.bytes = 0;
        state.condition = QueueCondition::Delivering;
        state.subscription_usage.clear();
        state.overflowed_subscriptions.clear();
        state.overflow_events.clear();
        drop(state);
        self.inner.changed.send_replace(());
        Ok(())
    }

    fn close(&self, generation: &Arc<()>) {
        let mut state = self.inner.state.lock();
        if !Arc::ptr_eq(&state.generation, generation) {
            return;
        }
        state.events.clear();
        state.bytes = 0;
        state.condition = QueueCondition::Closed;
        state.subscription_usage.clear();
        state.overflowed_subscriptions.clear();
        state.overflow_events.clear();
        drop(state);
        self.inner.changed.send_replace(());
    }

    /// Retains one event without waiting on its consumer. Subscription overflow ends only the
    /// affected subscription's delivery; any other overflow drops every event the queue holds and
    /// leaves a gap that its next read reports.
    pub(crate) fn push(&self, generation: &Arc<()>, value: T, bytes: usize) -> bool {
        let mut state = self.inner.state.lock();
        if !Arc::ptr_eq(&state.generation, generation) || state.condition == QueueCondition::Closed
        {
            return false;
        }
        let limits = state
            .byte_limits
            .assured("an active queue has its generation budget installed");
        if let Some(policy) = &self.inner.subscription {
            let overflowed =
                state.push_subscription(value, bytes, policy, self.inner.max_records, limits);
            drop(state);
            self.inner.changed.send_replace(());
            return overflowed;
        }
        let next_bytes = state.bytes.checked_add(bytes);
        let exceeds_bytes = match next_bytes {
            Some(next) => next > limits.total,
            None => true,
        };
        if state.events.len() >= self.inner.max_records || exceeds_bytes {
            state.events.clear();
            state.bytes = 0;
            state.condition = QueueCondition::Overflowed;
        } else if let Some(next_bytes) = next_bytes {
            state.bytes = next_bytes;
            state.events.push_back(QueuedEvent { value, bytes });
        }
        drop(state);
        self.inner.changed.send_replace(());
        false
    }

    /// Waits for the next event of the current generation. A gap is reported once, before the
    /// events that follow it; `Closed` reports that the generation the read began on ended.
    pub(crate) async fn next(&self) -> error_stack::Result<T, EventQueueError> {
        let mut changed = self.inner.changed.subscribe();
        let generation = self.inner.state.lock().generation.clone();
        loop {
            nervix_primitives::task::consume_budget().await;
            {
                let mut state = self.inner.state.lock();
                if !Arc::ptr_eq(&state.generation, &generation) {
                    return Err(error_stack::Report::new(EventQueueError::Closed));
                }
                match state.condition {
                    QueueCondition::Delivering => {}
                    QueueCondition::Overflowed => {
                        state.condition = QueueCondition::Delivering;
                        return Err(error_stack::Report::new(EventQueueError::Overflow));
                    }
                    QueueCondition::Closed => {
                        return Err(error_stack::Report::new(EventQueueError::Closed));
                    }
                }
                if let Some(event) = state.pop_event(self.inner.subscription.as_ref()) {
                    return Ok(event);
                }
            }
            if changed.changed().await.is_err() {
                return Err(error_stack::Report::new(EventQueueError::Closed));
            }
        }
    }

    /// Waits until the queue belongs to a generation that has not ended: at once while the current
    /// one delivers, and otherwise until the next exchange begins one.
    pub(crate) async fn resumed(&self) {
        let mut changed = self.inner.changed.subscribe();
        loop {
            nervix_primitives::task::consume_budget().await;
            if self.inner.state.lock().condition != QueueCondition::Closed {
                return;
            }
            changed
                .changed()
                .await
                .assured("the queue holds the sender of its own notifications");
        }
    }

    #[cfg(test)]
    pub(crate) fn try_next(&self) -> Option<T> {
        let mut state = self.inner.state.lock();
        state.pop_event(self.inner.subscription.as_ref())
    }

    #[cfg(test)]
    pub(crate) fn close_current(&self) {
        let generation = self.inner.state.lock().generation.clone();
        self.close(&generation);
    }

    /// Whether the generation the queue belongs to has ended.
    #[cfg(all(test, not(feature = "shuttle")))]
    pub(crate) fn is_closed(&self) -> bool {
        self.inner.state.lock().condition == QueueCondition::Closed
    }
}

impl EventQueue<SubscriptionEvent> {
    pub(crate) fn for_subscriptions(capabilities: crate::ClientCapabilities) -> Self {
        let limits = capabilities.subscription_record_limits();
        Self::with_policy(
            limits.total_records,
            QueueBudget::SessionSubscriptions {
                retained_frames: capabilities.subscription_retained_frames(),
                subscriptions: capabilities.subscriptions_retained_in_full(),
            },
            Some(SubscriptionQueuePolicy {
                key: |event| event.subscription().clone(),
                overflow: |event| SubscriptionEvent::ConsumerOverflow(event.subscription().clone()),
                max_records: limits.records,
            }),
        )
    }
}

/// Where the unsolicited messages of every exchange of one client go.
#[derive(Clone)]
pub(crate) struct EventTargets {
    pub(crate) subscriptions: EventQueue<SubscriptionEvent>,
    pub(crate) desired: DesiredSubscriptions,
    pub(crate) notices: EventQueue<ServerEvent>,
    /// The latest leadership observation. It is replaced rather than queued, so an observation
    /// nobody read can never hold the exchange up.
    pub(crate) leadership: watch::Sender<Option<Leadership>>,
    /// The latest complete domain list, replaced the same way.
    pub(crate) domains: watch::Sender<Option<Vec<DomainInfo>>>,
    /// The domain clocks the client follows, and the events about them.
    pub(crate) clocks: DomainClockAttachments,
    /// The producers opened on each exchange, and the events about them.
    pub(crate) producers: ProducerRegistry,
    /// Desired native emitter consumers and their current attachments.
    pub(crate) consumers: crate::consumer::DesiredConsumers,
    /// The transaction the client last learned its session holds. It is published only when it
    /// changes, so a restoration the session refused while it holds a transaction can wait for
    /// the transaction to end.
    pub(crate) transaction: watch::Sender<Option<TransactionStatus>>,
    /// Whether a panic in the client's own code poisoned the session, which every task of the
    /// session poisons as it unwinds and every request and wait of the session reads.
    pub(crate) poison: Poison,
}

impl EventTargets {
    pub(crate) fn begin_generation(
        &self,
        limits: &SessionLimits,
    ) -> Result<Arc<()>, Report<ClientError>> {
        let generation = Arc::new(());
        self.subscriptions.begin(&generation, limits)?;
        self.notices.begin(&generation, limits)?;
        Ok(generation)
    }

    /// Records the transaction the client learned its session holds, and publishes it only when
    /// it changed, so a waiter woken by its own reading of an unchanged status never wakes again.
    pub(crate) fn publish_transaction(&self, status: Option<TransactionStatus>) {
        self.transaction.send_if_modified(|current| {
            if *current == status {
                return false;
            }
            *current = status;
            true
        });
    }

    pub(crate) fn close_generation(&self, generation: &Arc<()>) {
        self.desired.ended(generation);
        self.clocks.exchange_ended(generation);
        self.producers.exchange_ended(generation);
        self.consumers.exchange_ended(generation);
        self.subscriptions.close(generation);
        self.notices.close(generation);
    }
}

/// The client's event emitters together with the receiving ends its callers read.
pub(crate) struct SessionEvents {
    pub(crate) emitters: EventTargets,
    pub(crate) leadership: watch::Receiver<Option<Leadership>>,
    pub(crate) domains: Mutex<watch::Receiver<Option<Vec<DomainInfo>>>>,
}

impl SessionEvents {
    pub(crate) fn new(capabilities: crate::ClientCapabilities) -> Self {
        let desired = DesiredSubscriptions::new();
        let subscriptions = EventQueue::for_subscriptions(capabilities);
        // Server notices retained for one exchange, bounded both by records and retained bytes.
        let notices = EventQueue::new(
            capabilities.notice_capacity().get(),
            capabilities.notice_bytes().get(),
        );
        let (leadership, observed_leadership) = watch::channel(None);
        let (domains, observed_domains) = watch::channel(None);
        Self {
            emitters: EventTargets {
                subscriptions: subscriptions.clone(),
                desired,
                notices: notices.clone(),
                leadership,
                domains,
                clocks: DomainClockAttachments::new(),
                producers: ProducerRegistry::default(),
                consumers: crate::consumer::DesiredConsumers::default(),
                transaction: watch::channel(None).0,
                poison: Poison::default(),
            },
            leadership: observed_leadership,
            domains: Mutex::new(observed_domains),
        }
    }
}

/// One exchange with a server and its reader's lifetime.
pub(crate) struct Exchange {
    pub(crate) requests: Arc<ExchangeRequests>,
    /// The reader still to join. It is cleared after joining; dropping the exchange aborts it.
    pub(crate) reader: Option<JoinHandle<()>>,
    pub(crate) emitters: EventTargets,
    pub(crate) generation: Arc<()>,
    /// The channel the exchange runs on, which resource uploads share.
    pub(crate) channel: Channel,
    pub(crate) leadership_announcements: LeadershipAnnouncements,
    /// The registry drops this watch's only sender when the exchange ends.
    pub(crate) ending: watch::Receiver<()>,
    /// Ends every request of the exchange with the fatal failure once the session is poisoned,
    /// whichever task's panic poisoned it. Dropping the exchange ends it.
    pub(crate) _poison_watch: AbortOnDropHandle<()>,
}

/// What a request needs of the exchange it is sent on.
pub(crate) struct ExchangeRequests {
    pub(crate) limits: SessionLimits,
    pub(crate) frames: mpsc::Sender<EncodedFrame<ClientFrame>>,
    /// The waiters of the exchange's requests. The exchange's reader shares the registry: it
    /// completes each waiter as its reply arrives and closes the registry when the exchange ends.
    pub(crate) pending: Arc<SyncMutex<PendingReplies>>,
    /// The session's poison, which the tasks the exchange's requests start report to.
    pub(crate) poison: Poison,
}

impl ExchangeRequests {
    /// Registers the waiter of `request`, with what its reply must be to answer it. The waiter is
    /// removed if its awaiting future is cancelled.
    pub(crate) fn register_for(&self, request: &ClientRequest) -> Option<PendingRequest> {
        self.register_observed(request, RequestObservers::default())
    }

    pub(crate) fn register_observed(
        &self,
        request: &ClientRequest,
        observers: RequestObservers,
    ) -> Option<PendingRequest> {
        self.register_expected(ExpectedReply::of(request), observers)
    }

    pub(crate) fn register_submission(
        &self,
        request: &ClientRequest,
        max_rows: NonZeroU32,
    ) -> Option<PendingRequest> {
        let mut expected = ExpectedReply::of(request);
        expected.submission_rows = Some(max_rows);
        self.register_expected(expected, RequestObservers::default())
    }

    fn register_expected(
        &self,
        expected: ExpectedReply,
        observers: RequestObservers,
    ) -> Option<PendingRequest> {
        let mut pending = self.pending.lock();
        let registered = pending.register(expected)?;
        if let PendingReplies::Open { waiters, .. } = &mut *pending
            && let Some(waiter) = waiters.get_mut(&registered.request_id)
        {
            waiter.observers = observers;
        }
        Some(PendingRequest {
            request_id: registered.request_id,
            reply: registered.reply,
            progress: registered.progress,
            pending: self.pending.clone(),
        })
    }

    /// Registers the waiter of an open `request_id` sends for the server's announcement that it can
    /// be sent again, before the open's frame is sent. `None` once the exchange has ended.
    pub(crate) fn await_refused_open(
        &self,
        kind: RefusedOpenKind,
        request_id: RequestId,
    ) -> Option<RefusedOpenWait> {
        let announced = self.pending.lock().await_refused_open(kind, request_id)?;
        Some(RefusedOpenWait {
            kind,
            request_id,
            announced,
            pending: self.pending.clone(),
        })
    }

    /// Asks the server to cancel `target`, a request of this exchange that waits for its reply,
    /// under an identity of the cancellation's own. The server answers the cancellation and ends
    /// `target` with a terminal reply of its own, which alone decides what became of it, so the
    /// cancellation's outcome is only given a waiter to arrive at. `None` when the exchange has
    /// ended, which ends `target`'s wait as well.
    pub(crate) async fn cancel(&self, target: RequestId) -> Option<PendingRequest> {
        let request = ClientRequest::Cancel(CancelRequest { target });
        let cancellation = self.register_for(&request)?;
        let message = ClientMessage {
            request_id: cancellation.request_id,
            request,
            progress: None,
        };
        let frame = message
            .encode(&self.limits)
            .assured("a cancellation names one request identity, far within the frame limit");
        if self.frames.send(frame).await.is_err() {
            self.pending.lock().close();
            return None;
        }
        Some(cancellation)
    }
}

/// The wait of one refused open for the server's announcement that it can be sent again. Dropping
/// it withdraws the open's waiter, so an open whose restoration ended leaves none behind.
pub(crate) struct RefusedOpenWait {
    kind: RefusedOpenKind,
    request_id: RequestId,
    announced: oneshot::Receiver<()>,
    pending: Arc<SyncMutex<PendingReplies>>,
}

/// How the wait of a refused open ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RefusedOpenWaitEnd {
    /// The server announced that the open can be sent again.
    Announced,
    /// The exchange ended, and no announcement follows.
    ExchangeEnded,
}

impl RefusedOpenWait {
    /// Waits for the announcement. It ends at once when the announcement arrived before the wait.
    pub(crate) async fn announced(&mut self) -> RefusedOpenWaitEnd {
        match (&mut self.announced).await {
            Ok(()) => RefusedOpenWaitEnd::Announced,
            Err(_) => RefusedOpenWaitEnd::ExchangeEnded,
        }
    }
}

impl Drop for RefusedOpenWait {
    fn drop(&mut self) {
        self.pending
            .lock()
            .withdraw_refused_open(self.kind, self.request_id);
    }
}

pub(crate) struct PendingRequest {
    pub(crate) request_id: RequestId,
    reply: oneshot::Receiver<ReplyBody>,
    /// Changes at each report that the server still serves the request.
    progress: watch::Receiver<()>,
    pending: Arc<SyncMutex<PendingReplies>>,
}

impl PendingRequest {
    pub(crate) async fn receive(&mut self) -> Option<ReplyBody> {
        (&mut self.reply).await.ok()
    }

    /// Waits for the request's terminal reply, or `None` when the exchange ended without one.
    /// Every report that the server still serves the request starts `silence` again, and `call`
    /// with it, so the wait gives up only once `silence` passes with neither the reply nor a
    /// report. A reply that has already arrived answers the request even when its wait has passed,
    /// and once the request has no waiter left, because the exchange ended, the reply side observes
    /// that end.
    pub(crate) async fn reply_within(
        &mut self,
        silence: &mut RequestSilence,
        call: Option<&CallDeadline>,
    ) -> Result<Option<ReplyBody>, RequestSilenceElapsed> {
        loop {
            nervix_primitives::task::consume_budget().await;
            let progressed = async {
                if self.progress.changed().await.is_err() {
                    std::future::pending::<()>().await;
                }
            };
            nervix_primitives::select! {
                biased;
                reply = &mut self.reply => return Ok(reply.ok()),
                () = progressed => {
                    silence.restart();
                    if let Some(call) = call {
                        call.restart();
                    }
                }
                () = silence.elapsed() => return Err(RequestSilenceElapsed),
            }
        }
    }
}

/// How long a request may go without its terminal reply or a report that the server still serves
/// it: its whole wait, started again at every report.
pub(crate) struct RequestSilence {
    wait: Duration,
    /// When the wait gives up unless a report restarts it, or `None` when no instant can hold it.
    until: Option<Instant>,
}

/// The request went its whole wait without its terminal reply or a progress report.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RequestSilenceElapsed;

impl RequestSilence {
    pub(crate) fn starting_now(wait: Duration) -> Self {
        Self {
            wait,
            until: Instant::now().checked_add(wait),
        }
    }

    fn restart(&mut self) {
        self.until = Instant::now().checked_add(self.wait);
    }

    async fn elapsed(&self) {
        match self.until {
            Some(until) => {
                nervix_primitives::declare_timer!(
                    silence,
                    "Request silence detector",
                    nervix_primitives::time::sleep_until(until)
                )
                .await
            }
            None => std::future::pending::<()>().await,
        }
    }
}

impl Drop for PendingRequest {
    fn drop(&mut self) {
        self.pending
            .lock()
            .take(self.request_id)
            .discarded("the request completed or its waiter was cancelled");
    }
}

impl Exchange {
    /// Opens an exchange on `channel` and starts routing the frames the server sends on it.
    pub(crate) async fn open(
        channel: Channel,
        connector: &GrpcConnector,
        emitters: EventTargets,
    ) -> error_stack::Result<Self, ClientError> {
        // A poisoned session opens no exchange, so it never reconnects past its defect.
        emitters.poison.check()?;
        let mut opening_channel = channel.clone();
        // Request frames queued for the exchange before a sender waits for the transport.
        let (frames, outbound) =
            mpsc::channel(connector.capabilities().request_frame_capacity().get());
        let mut request = Request::new(ReceiverStream::new(outbound));
        connector.authentication.check()?;
        connector.authorize(&mut request).map_err(|status| {
            if connector.authentication.refused(&status) {
                Report::new(ClientError::AuthenticationRevoked)
            } else {
                Report::new(ClientError::StartSession(Box::new(status)))
            }
        })?;
        let opened = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            nervix_primitives::time::timeout(connector.connect_timeout(), async {
                crate::session_open::ready(&mut opening_channel)
                    .await
                    .map_err(|error| Report::new(ClientError::ConnectServer(error)))?;
                crate::session_open::open::<wire::ClientFrame, wire::ServerFrame>(
                    &mut opening_channel,
                    request,
                    PathAndQuery::from_static(EXCHANGE_PATH),
                    crate::session_open::OutboundBounds::Announced,
                )
                .await
                .map_err(|status| {
                    if connector.authentication.refused(&status) {
                        Report::new(ClientError::AuthenticationRevoked)
                    } else {
                        Report::new(ClientError::StartSession(Box::new(status)))
                    }
                })
            })
        )
        .await
        .map_err(|_| Report::new(ClientError::SessionOpenDeadline))??;
        let limits = opened.limits;
        let revision = opened
            .credential_revision()
            .map_err(|status| Report::new(ClientError::StartSession(Box::new(status))))?;
        connector.authentication.confirm(revision)?;
        let pending = PendingReplies::new();
        let ending = pending
            .observe_end()
            .assured("a new exchange's registry is open");
        let pending = Arc::new(SyncMutex::new(pending));
        let generation = emitters.begin_generation(&limits)?;
        let mut reader = ExchangeReader::new(
            pending.clone(),
            emitters.clone(),
            generation.clone(),
            limits,
        );
        reader.authentication = Some(connector.authentication.clone());
        let leadership_announcements = reader.leadership_announcements.clone();
        let poison = emitters.poison.clone();
        let reader = poison.spawn("the session's reader", reader.run(opened.frames));
        let poison_watch = Self::end_when_poisoned(&poison, &pending);
        Ok(Self {
            requests: Arc::new(ExchangeRequests {
                frames,
                pending,
                limits,
                poison,
            }),
            reader: Some(reader),
            emitters,
            generation,
            channel,
            leadership_announcements,
            ending,
            _poison_watch: poison_watch,
        })
    }

    /// Ends every request of the exchange, `pending`, with the fatal failure once `poison` poisons
    /// its session, whichever task's panic poisoned it.
    pub(crate) fn end_when_poisoned(
        poison: &Poison,
        pending: &Arc<SyncMutex<PendingReplies>>,
    ) -> AbortOnDropHandle<()> {
        let poison = poison.clone();
        let pending = pending.clone();
        AbortOnDropHandle::new(nervix_primitives::task::spawn(async move {
            let work = poison.wait().await;
            pending.lock().end(ExchangeEnd::Poisoned { work });
        }))
    }

    pub(crate) fn observe_leader_retry(&self) -> LeaderRetry {
        self.leadership_announcements.observe(&self.ending)
    }

    /// The request side of the exchange, for one request to be sent on.
    pub(crate) fn requests(&self) -> Arc<ExchangeRequests> {
        self.requests.clone()
    }

    /// Ends the exchange. Every request still waiting on it observes the closed session.
    ///
    /// The reader stops before the generation ends, so nothing it routes can follow that end: an
    /// attach reply or an acknowledgement it applied is interrupted with the rest of the exchange
    /// rather than left looking held by an exchange that is gone.
    pub(crate) async fn close(mut self) {
        self.interrupt(ExchangeEnd::Closed).await;
    }

    /// Stops this exact reader and waits for its lifetime cleanup, retaining the exchange handle.
    pub(crate) async fn interrupt(&mut self, end: ExchangeEnd) {
        self.requests.pending.lock().end(end);
        let Some(reader) = &mut self.reader else {
            return;
        };
        reader.abort();
        let joined = reader.await;
        self.reader = None;
        joined.discarded(
            "an aborted reader ends cancelled, and one that ended first already closed its \
             requests",
        );
    }
}

impl Drop for Exchange {
    fn drop(&mut self) {
        // Nothing reads an exchange's replies once it is gone, and stopping its reader releases
        // the server's session. Its waiters observe the closed session instead of waiting out
        // their deadlines.
        if let Some(reader) = &self.reader {
            reader.abort();
        }
        self.requests.pending.lock().close();
    }
}

/// The requests of one exchange that wait for their replies.
pub(crate) enum PendingReplies {
    Open {
        /// The identity the next request takes, or `None` once the exchange has handed out every
        /// identity. Identities start at 1 and are never reused on the exchange.
        next_request_id: Option<RequestId>,
        waiters: HashMap<RequestId, PendingReply>,
        /// The open state alone keeps the frame reader waiting. Dropping it ends that wait even
        /// when the transport never sends another frame.
        reader_ending: watch::Sender<()>,
        /// How many terminal replies the exchange received while someone watched, wrapping. Each
        /// frees the place its request held among the session's requests in flight. Dropping it
        /// with the open state tells every subscriber that the exchange ended.
        answered: watch::Sender<u64>,
        /// The refused opens that wait for the server to announce they can be sent again. They are
        /// dropped with the open state, so each waiter observes the end of its exchange.
        refused: RefusedOpenWaiters,
        takeover: Takeover,
    },
    /// The exchange ended. Its waiters were dropped, so each observed the closed session once,
    /// and a request registered now would never be answered.
    Closed(ExchangeEnd),
}

/// How far an exchange's session has taken over what the client holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Takeover {
    /// The client is still sending what it restores here. A session that holds a transaction
    /// refuses to open anything, so nothing that gives it one is sent yet.
    Restoring,
    /// Everything was sent. No reply has shown yet that the session holds the client's
    /// transaction.
    TransactionOwed,
    /// The session holds whatever transaction the client holds.
    Complete,
}

/// One outstanding reply and what it must be to answer its request.
pub(crate) struct PendingReply {
    reply: oneshot::Sender<ReplyBody>,
    expected: ExpectedReply,
    /// Tells the request's waiter that the server reported it still serves the request.
    progress: watch::Sender<()>,
    observers: RequestObservers,
}

/// Who a request's caller gave to hear what arrives before its terminal reply.
#[derive(Debug, Clone, Default)]
pub(crate) struct RequestObservers {
    /// Takes each record of a guest-state read.
    pub(crate) wasm_records: Option<Arc<WasmRecordObserver>>,
    /// Takes each part of a streamed `DESCRIBE`.
    pub(crate) describe_records: Option<Arc<DescribeRecordObserver>>,
    /// Hears the operation the request's command waits with.
    pub(crate) waits: Option<Arc<WaitObserver>>,
}

/// Hears the operation a command waits with, at each report that it waits.
pub(crate) struct WaitObserver {
    observe: Box<dyn Fn(WaitingOperation) + Send + Sync>,
}

impl WaitObserver {
    pub(crate) fn new(observe: impl Fn(WaitingOperation) + Send + Sync + 'static) -> Self {
        Self {
            observe: Box::new(observe),
        }
    }

    pub(crate) fn hear(&self, waiting: WaitingOperation) {
        (self.observe)(waiting);
    }
}

impl std::fmt::Debug for WaitObserver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WaitObserver").finish_non_exhaustive()
    }
}

pub(crate) struct WasmRecordObserver {
    receive: Box<dyn Fn(WasmStateRecord) + Send + Sync>,
    delivered: AtomicBool,
}

impl WasmRecordObserver {
    pub(crate) fn new(receive: impl Fn(WasmStateRecord) + Send + Sync + 'static) -> Self {
        Self {
            receive: Box::new(receive),
            delivered: AtomicBool::new(false),
        }
    }

    fn write(&self, record: WasmStateRecord) {
        (self.receive)(record);
    }

    pub(crate) fn delivered(&self) -> bool {
        self.delivered.load(Ordering::Acquire)
    }
}

impl RequestObservers {
    /// Whether the caller has already been given a record of the request, so a retry would show
    /// it again.
    pub(crate) fn delivered_records(&self) -> bool {
        let wasm = match &self.wasm_records {
            Some(observer) => observer.delivered(),
            None => false,
        };
        let describe = match &self.describe_records {
            Some(observer) => observer.delivered(),
            None => false,
        };
        wasm || describe
    }
}

/// Takes each part of a streamed `DESCRIBE` as it arrives.
pub(crate) struct DescribeRecordObserver {
    receive: Box<dyn Fn(DescribeRecord) + Send + Sync>,
    delivered: AtomicBool,
}

impl DescribeRecordObserver {
    pub(crate) fn new(receive: impl Fn(DescribeRecord) + Send + Sync + 'static) -> Self {
        Self {
            receive: Box::new(receive),
            delivered: AtomicBool::new(false),
        }
    }

    fn write(&self, record: DescribeRecord) {
        (self.receive)(record);
    }

    pub(crate) fn delivered(&self) -> bool {
        self.delivered.load(Ordering::Acquire)
    }
}

impl std::fmt::Debug for DescribeRecordObserver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DescribeRecordObserver")
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for WasmRecordObserver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WasmRecordObserver").finish_non_exhaustive()
    }
}

/// What a reply must be to answer the request registered under its identity.
pub(crate) struct ExpectedReply {
    request: ClientRequestKind,
    /// The execution a command's outcome must name; `None` for every other request.
    execution_reference: Option<CommandExecutionReference>,
    submission_rows: Option<NonZeroU32>,
}

impl ExpectedReply {
    pub(crate) fn of(request: &ClientRequest) -> Self {
        let execution_reference = match request {
            ClientRequest::Command(command) => Some(command.execution_reference.clone()),
            _ => None,
        };
        Self {
            request: ClientRequestKind::from(request),
            execution_reference,
            submission_rows: None,
        }
    }

    /// The end a reply forces on its exchange when it cannot answer this request: a reply of
    /// another kind, or a command outcome that names another execution. `None` when it answers it.
    fn violated_by(&self, body: &ReplyBody) -> Option<ExchangeEnd> {
        let reply = ReplyBodyKind::from(body);
        if !self.request.is_answered_by(reply) {
            return Some(ExchangeEnd::ReplyKindMismatch {
                request: self.request,
                reply,
            });
        }
        // Only a command is answered by a command outcome, and a command's expectation always
        // names its execution.
        match (&self.execution_reference, body) {
            (Some(expected), ReplyBody::Command(outcome))
                if expected != &outcome.execution_reference =>
            {
                Some(ExchangeEnd::ExecutionMismatch {
                    expected: expected.clone(),
                    received: outcome.execution_reference.clone(),
                })
            }
            _ => None,
        }
    }
}

/// The first reason an exchange ended, shared by every interrupted waiter.
pub(crate) enum ExchangeEnd {
    Closed,
    AuthenticationRevoked,
    Transport(Status),
    ExecutionMismatch {
        expected: CommandExecutionReference,
        received: CommandExecutionReference,
    },
    /// A reply of a kind that cannot answer the request waiting under its identity.
    ReplyKindMismatch {
        request: ClientRequestKind,
        reply: ReplyBodyKind,
    },
    /// A panic in the client's own code, in `work`, poisoned the session.
    Poisoned {
        work: &'static str,
    },
}

/// A request registered with its exchange, before its frame is sent.
pub(crate) struct RegisteredRequest {
    pub(crate) request_id: RequestId,
    pub(crate) reply: oneshot::Receiver<ReplyBody>,
    pub(crate) progress: watch::Receiver<()>,
}

impl PendingReplies {
    pub(crate) fn is_open(&self) -> bool {
        matches!(self, Self::Open { .. })
    }

    pub(crate) fn new() -> Self {
        Self::Open {
            next_request_id: Some(RequestId::new(NonZeroU64::MIN)),
            waiters: HashMap::default(),
            reader_ending: watch::channel(()).0,
            answered: watch::channel(0).0,
            refused: RefusedOpenWaiters::default(),
            takeover: Takeover::Complete,
        }
    }

    /// Notes that the exchange takes over from another one: the client restores here what it holds,
    /// and the session holds no transaction yet.
    pub(crate) fn take_over(&mut self) {
        if let Self::Open { takeover, .. } = self {
            *takeover = Takeover::Restoring;
        }
    }

    /// Notes that everything the client restores here was sent.
    pub(crate) fn restoration_sent(&mut self) {
        if let Self::Open { takeover, .. } = self
            && let Takeover::Restoring = takeover
        {
            *takeover = Takeover::TransactionOwed;
        }
    }

    /// Notes what a reply shows of the exchange's session: one that attached a transaction, or
    /// answered a command with the transaction it began or ran in, holds it.
    pub(crate) fn observe_transaction(&mut self, reply: &ReplyBody) {
        let held = match reply {
            ReplyBody::Attach(outcome) => {
                matches!(outcome.disposition, AttachDisposition::Attached(_))
            }
            ReplyBody::Command(outcome) => match &outcome.transaction {
                Some(status) => status.lifecycle().is_active(),
                None => false,
            },
            _ => false,
        };
        if held && let Self::Open { takeover, .. } = self {
            *takeover = Takeover::Complete;
        }
    }

    /// How far the exchange has taken over from the one before it. An exchange that ended takes
    /// over nothing more: a request sent on it fails.
    pub(crate) fn takeover(&self) -> Takeover {
        match self {
            Self::Open { takeover, .. } => *takeover,
            Self::Closed(_) => Takeover::Complete,
        }
    }

    /// Registers before the reader waits for frames. An already closed registry needs no wait.
    /// Nothing is sent on it: its receiver's wait ends only once the exchange ends.
    pub(crate) fn observe_end(&self) -> Option<watch::Receiver<()>> {
        match self {
            Self::Open { reader_ending, .. } => Some(reader_ending.subscribe()),
            Self::Closed(_) => None,
        }
    }

    /// Subscribes to the count of terminal replies the exchange receives from now on: only how
    /// far it moved since the subscription means anything. Its receiver's wait fails once the
    /// exchange ends; `None` when it already has.
    pub(crate) fn observe_answers(&self) -> Option<watch::Receiver<u64>> {
        match self {
            Self::Open { answered, .. } => Some(answered.subscribe()),
            Self::Closed(_) => None,
        }
    }

    /// Registers the waiter of an open `request_id` sends for the announcement that it can be
    /// sent again. `None` once the exchange has ended, which no announcement follows.
    fn await_refused_open(
        &mut self,
        kind: RefusedOpenKind,
        request_id: RequestId,
    ) -> Option<oneshot::Receiver<()>> {
        match self {
            Self::Open { refused, .. } => Some(refused.register(kind, request_id)),
            Self::Closed(_) => None,
        }
    }

    fn withdraw_refused_open(&mut self, kind: RefusedOpenKind, request_id: RequestId) {
        if let Self::Open { refused, .. } = self {
            refused.withdraw(kind, request_id);
        }
    }

    /// Hands the server's announcement to the refused open it names.
    pub(crate) fn announce_refused_open(&mut self, available: RefusedOpenAvailable) {
        if let Self::Open { refused, .. } = self {
            refused.announce(available);
        }
    }

    /// How many refused opens wait for an announcement.
    #[cfg(test)]
    pub(crate) fn refused_opens_waiting(&self) -> usize {
        match self {
            Self::Open { refused, .. } => refused.waiting(),
            Self::Closed(_) => 0,
        }
    }

    /// Takes the next identity and registers a waiter for its reply, which must be what
    /// `expected` describes.
    ///
    /// `None` once the exchange has ended, or has handed out every identity and has to be
    /// replaced; either way a request sent on it would never be answered.
    pub(crate) fn register(&mut self, expected: ExpectedReply) -> Option<RegisteredRequest> {
        let Self::Open {
            next_request_id,
            waiters,
            ..
        } = self
        else {
            return None;
        };
        let request_id = next_request_id.take()?;
        *next_request_id = request_id.get().checked_add(1).map(RequestId::new);
        let (waiter, reply) = oneshot::channel();
        let (progressed, progress) = watch::channel(());
        waiters
            .insert(
                request_id,
                PendingReply {
                    reply: waiter,
                    expected,
                    progress: progressed,
                    observers: RequestObservers::default(),
                },
            )
            .discarded("an identity is handed out once, so no earlier waiter holds it");
        Some(RegisteredRequest {
            request_id,
            reply,
            progress,
        })
    }

    /// Tells the waiter of `request_id` that the server still serves its request. A report for a
    /// request no waiter waits on any more is ignored: the server can queue one just before the
    /// request's terminal reply, so it may arrive after the reply took the waiter.
    ///
    /// Returns whoever hears what the request's command waits with, to be told once the registry is
    /// no longer locked.
    pub(crate) fn report_progress(&self, request_id: RequestId) -> Option<Arc<WaitObserver>> {
        let Self::Open { waiters, .. } = self else {
            return None;
        };
        let waiter = waiters.get(&request_id)?;
        waiter.progress.send_replace(());
        waiter.observers.waits.clone()
    }

    /// Removes the waiter of `request_id`, because its reply arrived or its frame was never sent.
    pub(crate) fn take(&mut self, request_id: RequestId) -> Option<oneshot::Sender<ReplyBody>> {
        self.take_waiter(request_id).map(|waiter| waiter.reply)
    }

    fn take_waiter(&mut self, request_id: RequestId) -> Option<PendingReply> {
        match self {
            Self::Open { waiters, .. } => waiters.remove(&request_id),
            Self::Closed(_) => None,
        }
    }

    /// Removes the waiter of `request_id` because its terminal reply arrived, and tells whoever
    /// waits for one of the session's requests to be answered. Every terminal reply frees a place
    /// among the session's requests in flight, so it is told even when no waiter is left.
    fn answer_waiter(&mut self, request_id: RequestId) -> Option<PendingReply> {
        let Self::Open {
            waiters, answered, ..
        } = self
        else {
            return None;
        };
        let waiter = waiters.remove(&request_id);
        // Receivers subscribe under the registry's lock, which the reader holds here, so a reply
        // that finds none has nobody to tell.
        if answered.receiver_count() > 0 {
            answered.send_modify(|answers| {
                *answers = nervix_primitives::expect_lint!(
                    nervix::clamped_arithmetic,
                    "the count is modular: a subscriber reads only its distance from the count it \
                     started at",
                    answers.wrapping_add(1)
                );
            });
        }
        waiter
    }

    /// Takes the waiter of `request_id` for its terminal reply, as the reader does when the reply
    /// arrives.
    #[cfg(test)]
    pub(crate) fn answer(&mut self, request_id: RequestId) -> Option<oneshot::Sender<ReplyBody>> {
        self.answer_waiter(request_id).map(|waiter| waiter.reply)
    }

    /// Ends the exchange's requests. Every waiter is dropped, so each observes the closed session
    /// exactly once.
    pub(crate) fn close(&mut self) {
        self.close_with(None);
    }

    pub(crate) fn close_with(&mut self, status: Option<Status>) {
        let end = match status {
            Some(status) => ExchangeEnd::Transport(status),
            None => ExchangeEnd::Closed,
        };
        self.end(end);
    }

    fn end(&mut self, end: ExchangeEnd) {
        let Self::Open { waiters, .. } = self else {
            return;
        };
        // Only ending pays for ordering. Registration and ordinary replies retain their hash
        // lookups, while waking waiters must not depend on the map's random hash seed.
        let mut ordered: Vec<_> = waiters.drain().collect();
        ordered.sort_unstable_by_key(|(request_id, _)| *request_id);
        for (_, waiter) in ordered {
            drop(waiter);
        }
        // The reader-ending sender is released after every remaining request, as on any close.
        *self = Self::Closed(end);
    }

    pub(crate) fn failure(&self) -> ClientError {
        match self {
            Self::Closed(ExchangeEnd::AuthenticationRevoked) => ClientError::AuthenticationRevoked,
            Self::Closed(ExchangeEnd::Transport(status)) => {
                ClientError::Transport(Box::new(status.clone()))
            }
            Self::Closed(ExchangeEnd::ExecutionMismatch { expected, received }) => {
                ClientError::ExecutionReferenceMismatch {
                    expected: expected.clone(),
                    received: received.clone(),
                }
            }
            Self::Closed(ExchangeEnd::Poisoned { work }) => ClientError::Fatal { work },
            Self::Closed(ExchangeEnd::ReplyKindMismatch { request, reply }) => {
                ClientError::ReplyKindMismatch {
                    request: RequestKind::from(*request),
                    reply: *reply,
                }
            }
            Self::Open { .. } | Self::Closed(ExchangeEnd::Closed) => ClientError::SessionClosed,
        }
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "exchange/shuttle_tests.rs"]
mod shuttle_tests;

/// Whether an exchange goes on after a frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReaderFlow {
    Continue,
    End,
}

/// Routes the frames of one exchange: each reply to the request that waits for it, each transfer
/// part into the reply it reassembles, and each unsolicited message to the client's event emitters.
pub(crate) struct ExchangeReader {
    limits: SessionLimits,
    pending: Arc<SyncMutex<PendingReplies>>,
    emitters: EventTargets,
    pub(crate) leadership_announcements: LeadershipAnnouncements,
    generation: Arc<()>,
    subscriptions: SubscriptionRegistry,
    transfers: HashMap<RequestId, TransferAssembly>,
    wasm_reads: HashMap<RequestId, BufferedWasmStateRead>,
    wasm_sequences: HashMap<RequestId, WasmStateReadSequence>,
    submission_rows: HashMap<RequestId, SubmissionRowsAssembly>,
    failure: Option<Status>,
    authentication: Option<crate::connection::SessionAuthentication>,
}

impl Drop for ExchangeReader {
    fn drop(&mut self) {
        self.pending.lock().close_with(self.failure.take());
        self.emitters.close_generation(&self.generation);
    }
}

impl ExchangeReader {
    pub(crate) fn new(
        pending: Arc<SyncMutex<PendingReplies>>,
        emitters: EventTargets,
        generation: Arc<()>,
        limits: SessionLimits,
    ) -> Self {
        Self {
            limits,
            pending,
            emitters,
            leadership_announcements: LeadershipAnnouncements::new(),
            generation,
            subscriptions: SubscriptionRegistry::default(),
            transfers: HashMap::default(),
            wasm_reads: HashMap::default(),
            wasm_sequences: HashMap::default(),
            submission_rows: HashMap::default(),
            failure: None,
            authentication: None,
        }
    }

    /// Routes frames until the transport or the request registry ends, then interrupts this
    /// generation after routing has stopped.
    pub(crate) async fn run<S>(mut self, mut frames: S)
    where
        S: Stream<Item = Result<VerifiedFrame<ServerFrame>, Status>> + Unpin,
    {
        let ending = self.pending.lock().observe_end();
        if let Some(mut ending) = ending {
            let authentication = self.authentication.clone();
            let mut revoked = std::pin::pin!(async move {
                match authentication {
                    Some(authentication) => authentication.revoked().await,
                    None => std::future::pending().await,
                }
            });
            // One registration remains live across frames. The open registry never sends a value,
            // so this wait ends with its sender.
            let mut ended = std::pin::pin!(ending.changed());
            loop {
                nervix_primitives::task::consume_budget().await;
                let received = nervix_primitives::select! {
                    biased;
                    () = revoked.as_mut() => {
                        self.pending.lock().end(ExchangeEnd::AuthenticationRevoked);
                        break;
                    }
                    closed = &mut ended => {
                        closed.discarded("dropping the open registry's only sender ends its frame reader");
                        break;
                    }
                    received = frames.next() => received,
                };
                let frame = match received {
                    Some(Ok(frame)) => frame,
                    Some(Err(status)) => {
                        if let Some(authentication) = &self.authentication
                            && authentication.refused(&status)
                        {
                            self.pending.lock().end(ExchangeEnd::AuthenticationRevoked);
                            break;
                        }
                        Result::<(), _>::Err(status.clone())
                            .reported("reading the session exchange");
                        self.failure = Some(status);
                        break;
                    }
                    // The server ended the exchange.
                    None => break,
                };
                if let ReaderFlow::End = self.route(frame).await {
                    break;
                }
            }
        }
    }

    /// Routes one frame of the exchange.
    pub(crate) async fn route(&mut self, frame: VerifiedFrame<ServerFrame>) -> ReaderFlow {
        let message = match ServerMessage::decode(&frame) {
            Ok(message) => message,
            Err(violation) => return Self::violated(violation, "decoding a session frame"),
        };
        match message {
            ServerMessage::Reply(reply) => self.deliver(reply).await,
            ServerMessage::TransferPart(part) => self.assemble(part).await,
            ServerMessage::Progress(progress) => {
                let observer = self.pending.lock().report_progress(progress.request_id);
                if let (Some(observer), Some(waiting)) = (observer, progress.waiting) {
                    observer.hear(waiting);
                }
                ReaderFlow::Continue
            }
            ServerMessage::Event(event) => self.publish(event).await,
        }
    }

    /// Ends the exchange over a frame the session contract does not describe. Nothing later on the
    /// exchange can be trusted, and the exchange is the violation's only witness, so it is
    /// reported here.
    fn violated(violation: impl Display, operation: &str) -> ReaderFlow {
        Result::<(), _>::Err(violation).reported(operation);
        ReaderFlow::End
    }

    /// Completes the waiter of the request a reply answers, once the reply is shown to answer it.
    ///
    /// A reply that cannot answer the request waiting under its identity ends the exchange before
    /// anything it carries is applied. A reply no request waits for completes nothing, and what it
    /// opens is still followed.
    async fn deliver(&mut self, mut reply: Reply) -> ReaderFlow {
        if let ReplyBody::SubmissionRowsPart(part) = reply.body {
            match self.submission_part(reply.request_id, *part) {
                Ok(Some(rows)) => {
                    reply.body = ReplyBody::Submission(wire::SubmissionOutcome {
                        outcome: ClientSubmissionOutcome::Rows(Box::new(rows)),
                        message: String::new(),
                    });
                }
                Ok(None) => return ReaderFlow::Continue,
                Err(error) => return Self::violated(error, "assembling a submission outcome"),
            }
        } else if !self.submission_rows.is_empty()
            && self.submission_rows.remove(&reply.request_id).is_some()
        {
            return Self::violated(
                "the server ended a submission before delivering all of its row results",
                "assembling a submission outcome",
            );
        }
        if let ReplyBody::WasmStateRecord(record) = reply.body {
            return self.wasm_record(reply.request_id, *record);
        }
        if let ReplyBody::DescribeRecord(record) = reply.body {
            return self.describe_record(reply.request_id, *record);
        }
        // A read can expire during an individual record transfer. Its terminal reply frees the
        // incomplete record, and every complete record already delivered stays with the reader.
        self.transfers.remove(&reply.request_id);
        if let Some(sequence) = self.wasm_sequences.remove(&reply.request_id)
            && let ReplyBody::Command(outcome) = &reply.body
            && let Err(error) = sequence.finish(outcome)
        {
            return Self::violated(error, "finishing a streamed WASM state command");
        }
        if let Some(read) = self.wasm_reads.remove(&reply.request_id)
            && let ReplyBody::Command(outcome) = &mut reply.body
            && let Err(error) = read.finish(outcome)
        {
            return Self::violated(error, "finishing a streamed WASM state command");
        }
        let mut pending = self.pending.lock();
        let waiter = pending.answer_waiter(reply.request_id);
        if let Some(waiter) = &waiter
            && let Some(end) = waiter.expected.violated_by(&reply.body)
        {
            pending.end(end);
            let violation = pending.failure();
            drop(pending);
            return Self::violated(
                violation,
                "validating a reply against the request it answers",
            );
        }
        drop(pending);
        if let ReplyBody::Subscribe(outcome) = &reply.body
            && let SubscribeDisposition::Opened(opened) = &outcome.disposition
        {
            // The stream reads rows against the announced schema, and the desired subscription
            // expects it when it is restored, so both share one copy of it.
            let schema = Arc::new(opened.schema.clone());
            self.emitters
                .desired
                .acknowledge(&opened.subscription, &schema, &self.generation);
            self.subscriptions.open(opened, schema);
        }
        self.subscriptions.track(&reply.body);
        match &reply.body {
            ReplyBody::DomainClockAttach(outcome) => {
                self.emitters.clocks.apply_attach(outcome, &self.generation);
            }
            ReplyBody::DomainClockDetach(outcome) => self.emitters.clocks.apply_detach(outcome),
            ReplyBody::OpenIngestor(outcome) => {
                if let OpenIngestorDisposition::Opened(opened) = &outcome.disposition {
                    self.emitters.producers.opened(
                        &self.generation,
                        ProducerId::opened_by(reply.request_id),
                        opened.description.admission,
                    );
                }
            }
            _ => {}
        }
        let Some(waiter) = waiter else {
            // No request of this exchange waits under the identity, so no one is owed the reply.
            return ReaderFlow::Continue;
        };
        waiter
            .reply
            .send(reply.body)
            .means_peer_left("session request waiter");
        ReaderFlow::Continue
    }

    fn submission_part(
        &mut self,
        request_id: RequestId,
        part: SubmissionRowsPart,
    ) -> Result<Option<ClientSubmissionRows>, Report<wire::WireDecodeError>> {
        let pending = self.pending.lock();
        let PendingReplies::Open { waiters, .. } = &*pending else {
            return Ok(None);
        };
        // Remove incomplete results for cancelled requests before opening any more results.
        if self.submission_rows.len() >= waiters.len() {
            self.submission_rows
                .retain(|id, _| waiters.contains_key(id));
        }
        let Some(waiter) = waiters.get(&request_id) else {
            self.submission_rows.remove(&request_id);
            return Ok(None);
        };
        let Some(max_rows) = waiter.expected.submission_rows else {
            return Err(Report::new(wire::WireDecodeError::InvalidValue {
                field: "SubmissionRowsPart",
                kind: "reply to a submitted producer batch",
            }));
        };
        waiter.progress.send_replace(());
        drop(pending);
        if let Some(assembly) = self.submission_rows.get_mut(&request_id) {
            assembly.append(part)?;
            if !assembly.is_complete() {
                return Ok(None);
            }
            return Ok(self
                .submission_rows
                .remove(&request_id)
                .and_then(SubmissionRowsAssembly::finish));
        }
        let assembly = SubmissionRowsAssembly::start(part, max_rows)?;
        if assembly.is_complete() {
            return Ok(assembly.finish());
        }
        self.submission_rows.insert(request_id, assembly);
        Ok(None)
    }

    fn wasm_record(&mut self, request_id: RequestId, record: WasmStateRecord) -> ReaderFlow {
        let observer = {
            let mut pending = self.pending.lock();
            let PendingReplies::Open { waiters, .. } = &*pending else {
                return ReaderFlow::Continue;
            };
            let Some(waiter) = waiters.get(&request_id) else {
                self.wasm_reads.remove(&request_id);
                self.wasm_sequences.remove(&request_id);
                return ReaderFlow::Continue;
            };
            if waiter.expected.request != ClientRequestKind::Command {
                let end = ExchangeEnd::ReplyKindMismatch {
                    request: waiter.expected.request,
                    reply: ReplyBodyKind::WasmStateRecord,
                };
                pending.end(end);
                let violation = pending.failure();
                drop(pending);
                return Self::violated(violation, "routing WASM state");
            }
            if let Some(observer) = &waiter.observers.wasm_records {
                // Claim the record before releasing the waiter lock. A cancelled or closed
                // request racing this callback must see that its read can no longer be replayed.
                observer.delivered.store(true, Ordering::Release);
            }
            waiter.progress.send_replace(());
            waiter.observers.wasm_records.clone()
        };
        if let Some(observer) = observer {
            if let Err(error) = self
                .wasm_sequences
                .entry(request_id)
                .or_default()
                .accept(&record, &self.limits)
            {
                return Self::violated(error, "checking streamed WASM state for a command");
            }
            observer.write(record);
        } else if let Err(error) = self
            .wasm_reads
            .entry(request_id)
            .or_default()
            .push(record, &self.limits)
        {
            return Self::violated(error, "capturing streamed WASM state for a command");
        }
        ReaderFlow::Continue
    }

    /// Passes a part of a streamed `DESCRIBE` to its caller, when the caller asked to see them. A
    /// caller that did not still receives the complete description in the terminal reply.
    fn describe_record(&mut self, request_id: RequestId, record: DescribeRecord) -> ReaderFlow {
        let observer = {
            let mut pending = self.pending.lock();
            let PendingReplies::Open { waiters, .. } = &*pending else {
                return ReaderFlow::Continue;
            };
            let Some(waiter) = waiters.get(&request_id) else {
                return ReaderFlow::Continue;
            };
            if waiter.expected.request != ClientRequestKind::Command {
                let end = ExchangeEnd::ReplyKindMismatch {
                    request: waiter.expected.request,
                    reply: ReplyBodyKind::DescribeRecord,
                };
                pending.end(end);
                let violation = pending.failure();
                drop(pending);
                return Self::violated(violation, "routing a DESCRIBE record");
            }
            if let Some(observer) = &waiter.observers.describe_records {
                // Claim the record before releasing the waiter lock, so a racing retry sees that
                // the caller already holds part of this command's answer.
                observer.delivered.store(true, Ordering::Release);
            }
            waiter.progress.send_replace(());
            waiter.observers.describe_records.clone()
        };
        if let Some(observer) = observer {
            observer.write(record);
        }
        ReaderFlow::Continue
    }

    /// Adds a part to the reply it reassembles, and delivers the reply once it is complete.
    async fn assemble(&mut self, part: TransferPart) -> ReaderFlow {
        let request_id = part.request_id();
        let assembly = self
            .transfers
            .entry(request_id)
            .or_insert_with(|| TransferAssembly::new(request_id, &self.limits));
        if let Err(violation) = assembly.append(&part) {
            return Self::violated(violation, "reassembling a transferred reply");
        }
        if !assembly.is_complete() {
            return ReaderFlow::Continue;
        }
        let assembly = self
            .transfers
            .remove(&request_id)
            .verified("the assembly found complete above is held under its request");
        let reply = match assembly.finish() {
            Ok(reply) => reply,
            Err(violation) => return Self::violated(violation, "finishing a transferred reply"),
        };
        self.deliver(reply).await
    }

    /// Delivers an unsolicited message to the client's event emitters.
    async fn publish(&mut self, event: wire::ServerEvent) -> ReaderFlow {
        match event {
            wire::ServerEvent::SessionOpened(_) => Self::violated(
                wire::WireDecodeError::UnexpectedMessage {
                    expected: "ordinary exchange event",
                    actual: "WebSocket session opening",
                },
                "routing an exchange event",
            ),
            wire::ServerEvent::Notice(notice) => self.notify(ServerEvent::from(notice)),
            wire::ServerEvent::Leadership(observed) => {
                self.leadership_announcements
                    .publish_leadership(observed.leadership.clone());
                self.emitters
                    .leadership
                    .send_replace(Some(observed.leadership));
                ReaderFlow::Continue
            }
            wire::ServerEvent::LeaderWriteReady => {
                self.leadership_announcements.publish_write_readiness();
                ReaderFlow::Continue
            }
            wire::ServerEvent::Domains(observed) => {
                self.emitters.domains.send_replace(Some(observed.domains));
                ReaderFlow::Continue
            }
            // Observations of one domain follow a domain selection, which this client never sends.
            wire::ServerEvent::DomainSnapshot(_) | wire::ServerEvent::Cluster(_) => {
                ReaderFlow::Continue
            }
            wire::ServerEvent::SubscriptionRows(rows) => {
                let Some(stream) = self.subscriptions.stream(rows.subscription()) else {
                    // The rows belong to a generation this client does not hold.
                    return ReaderFlow::Continue;
                };
                let event = SubscriptionEvent::Rows(SubscriptionRowsEvent {
                    relay: stream.relay.clone(),
                    schema: stream.schema.clone(),
                    rows,
                });
                self.forward(event)
            }
            wire::ServerEvent::SubscriptionDeliveryLost(lost) => {
                if !self.subscriptions.holds(&lost.subscription) {
                    return ReaderFlow::Continue;
                }
                self.forward(SubscriptionEvent::DeliveryLost(lost))
            }
            wire::ServerEvent::SubscriptionRowsSkipped(skipped) => {
                if !self.subscriptions.holds(&skipped.subscription) {
                    return ReaderFlow::Continue;
                }
                self.forward(SubscriptionEvent::RowsSkipped(skipped))
            }
            wire::ServerEvent::SubscriptionEnded(ended) => {
                if !self.subscriptions.close(&ended.subscription) {
                    return ReaderFlow::Continue;
                }
                // The end is applied before its event is queued, so no caller reads an end the
                // client does not hold, and a session lost before the end is read cannot restore
                // the generation it ended.
                self.emitters.desired.end(&ended, &self.generation);
                self.forward(SubscriptionEvent::Ended(ended))
            }
            wire::ServerEvent::DomainClockObserved(observed) => {
                self.emitters
                    .clocks
                    .apply_observed(observed, &self.generation);
                ReaderFlow::Continue
            }
            wire::ServerEvent::DomainClockTicked(ticked) => {
                self.emitters.clocks.apply_ticked(ticked, &self.generation);
                ReaderFlow::Continue
            }
            wire::ServerEvent::DomainClockAttachmentEnded(ended) => {
                self.emitters.clocks.apply_ended(ended, &self.generation);
                ReaderFlow::Continue
            }
            wire::ServerEvent::ProducerAdmissionChanged(changed) => {
                self.emitters.producers.admission(&self.generation, changed);
                ReaderFlow::Continue
            }
            wire::ServerEvent::ProducerEnded(ended) => {
                self.emitters.producers.ended(&self.generation, ended);
                ReaderFlow::Continue
            }
            wire::ServerEvent::RefusedOpenAvailable(available) => {
                self.pending.lock().announce_refused_open(available);
                ReaderFlow::Continue
            }
            // No reply follows for any request still in flight; the waiters observe the closed
            // session when the exchange ends.
            wire::ServerEvent::SessionEnding(ending) => {
                if let wire::SessionEndReason::AuthenticationRevoked = ending.reason {
                    if let Some(authentication) = &self.authentication {
                        authentication.revoke();
                    }
                    self.pending.lock().end(ExchangeEnd::AuthenticationRevoked);
                }
                ReaderFlow::End
            }
        }
    }

    /// Hands a subscription event to its bounded queue without delaying another reply.
    fn forward(&self, event: SubscriptionEvent) -> ReaderFlow {
        let handle = event.subscription().clone();
        let bytes = event.queued_bytes();
        let overflowed = self
            .emitters
            .subscriptions
            .push(&self.generation, event, bytes);
        if overflowed {
            self.emitters.desired.overflow(&handle, &self.generation);
        }
        ReaderFlow::Continue
    }

    /// Hands a notice to its bounded queue without delaying another reply.
    fn notify(&self, notice: ServerEvent) -> ReaderFlow {
        let bytes = notice.queued_bytes();
        self.emitters.notices.push(&self.generation, notice, bytes);
        ReaderFlow::Continue
    }
}

/// The subscriptions an exchange holds, by handle, with what their rows are read against.
#[derive(Default)]
struct SubscriptionRegistry {
    streams: HashMap<SubscriptionHandle, SubscriptionStream>,
}

/// The relay an opened subscription reads and the schema its rows follow.
struct SubscriptionStream {
    relay: RelayName,
    schema: Arc<RowSchema>,
}

impl SubscriptionRegistry {
    /// Follows the subscriptions a reply deletes.
    fn track(&mut self, body: &ReplyBody) {
        if let ReplyBody::Unsubscribe(outcome) = body
            && let UnsubscribeDisposition::Deleted(subscription) = &outcome.disposition
        {
            self.close(subscription);
        }
    }

    /// Follows a subscription a reply opened, whose rows follow `schema`.
    ///
    /// The reader calls this before the reply reaches its waiter and before it routes any later
    /// frame, and the server sends a subscription's opening reply before any of its rows, so the
    /// rows of an opened subscription always find it here.
    fn open(&mut self, opened: &SubscriptionOpened, schema: Arc<RowSchema>) {
        let stream = SubscriptionStream {
            relay: opened.relay.clone(),
            schema,
        };
        self.streams
            .insert(opened.subscription.clone(), stream)
            .discarded(
                "a generation opens once, and an opening reply repeated for it only restates the \
                 stream it replaces",
            );
    }

    /// Stops holding a subscription, and says whether it was held.
    fn close(&mut self, subscription: &SubscriptionHandle) -> bool {
        self.streams.remove(subscription).is_some()
    }

    fn holds(&self, subscription: &SubscriptionHandle) -> bool {
        self.streams.contains_key(subscription)
    }

    fn stream(&self, subscription: &SubscriptionHandle) -> Option<&SubscriptionStream> {
        self.streams.get(subscription)
    }
}
