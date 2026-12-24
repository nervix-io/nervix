//! Restoring on a new exchange what a client holds: followed domain clocks, subscriptions the
//! server acknowledged and did not end, and native producer and consumer endpoint attachments.
//!
//! Layer: edges.
//!
//! - **Owns.** Sending the restoration requests of a new exchange in the order the protocol
//!   requires, waiting for their replies, deciding from a typed refusal whether a subscription's
//!   restoration ends or is tried again, deciding what a restoration the exchange refused for now
//!   waits for, and sending it again once that happens: the server's announcement, the end of the
//!   session's transaction, an answer to one of the session's requests, or, for a refusal nothing
//!   announces, a declared retry that doubles with each such refusal.
//! - **Depends on.** The exchange's request registry and refused-open announcements, the
//!   transaction the client learned its session holds, the followed domain clocks, desired
//!   subscriptions and endpoint handles, and the wire contract.
//! - **Must not know.** How a lost session is detected, which server the new exchange opened on,
//!   or how the exchange routes its frames.
//!
//! Clocks are attached before the new exchange is published, so no other request of the client
//! precedes them on it. Subscriptions and native endpoints are opened again once the previous
//! exchange has ended and interrupted its attachments. Their opens are sent before reconnect
//! returns, and so before the transaction it attaches next: a session holding a transaction
//! refuses them.
//!
//! A clock whose detach is in flight is not attached: its restoration waits until the detach has
//! ended and then decides again. A detach of a clock waits for the attaches already decided for
//! it, which reach their session first: an attach sent before publication counts as sent once the
//! exchange is published, because a detach the client sends afterwards uses that exchange.
//!
//! The exchange reader applies replies to followed clocks and desired subscriptions as they
//! arrive. Each endpoint's restoration task checks its own open reply against the pinned contract
//! before publishing a new attachment. A restoration task waits for the replies of its own
//! requests and sends a transient refusal again while the exchange stays open. It subscribes to
//! everything a refusal can wait for before it sends each request, so an announcement or a local
//! event that arrives between the refusal and the wait still ends the wait, and it stops waiting at
//! once when the caller releases what it restores or the exchange ends. A subscription
//! refused because its relay or domain no longer exists, or because its relay announces another
//! schema than the one its restoration expects, ends with the reason the server would have ended
//! it with, and is never sent again. A clock's
//! restoration task whose exchange stops taking requests, as one whose attach outlives the request
//! timeout does, wakes the caller waiting for clock events so that it opens the next session.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use std::{fmt, pin::pin, time::Duration};

use ahash::HashSet;
use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_wire::{
    AttachDomainClockRequest, ClientMessage, ClientRequest, ConsumerId,
    DomainClockAttachDisposition, OpenEmitterDisposition, OpenIngestorDisposition,
    ProgressInterval, RefusalRecovery, RefusedOpenKind, ReplyBody, RequestRejection,
    SubscribeDisposition, SubscriptionEndReason, SubscriptionRefusal,
};
use nervix_models::{DomainName, TransactionStatus};
use nervix_primitives::{
    sync::{Arc, StdArc, watch},
    time::sleep,
};
use tracing::debug;

use crate::{
    ClientCapabilities,
    consumer::ConsumerHandle,
    domain_clock::{
        ClockRestorationAttempt, ClockRestorationScope, ClockRestorationStep,
        DomainClockAttachments, DomainClockRestorationCause,
    },
    error::{ClientError, RequestKind},
    exchange::{
        EventTargets, Exchange, ExchangeRequests, PendingRequest, RefusedOpenWait,
        RefusedOpenWaitEnd, RequestSilence,
    },
    producer::{Answered, ProducerInner},
    subscriptions::{DesiredSubscriptions, RestoreAttempt, SubscriptionRestorationCause},
};

/// What a restoration the session refused for now waits for before the client sends it again.
///
/// The client waits for the event that can clear the refusal: the server's announcement, the end
/// of the session's transaction, or the answer to one of its own requests. Only a refusal whose
/// recovery nothing announces waits for a declared retry, whose length starts at the client's
/// `restoration-backoff` and doubles after each such wait up to its `restoration-max-backoff`. A
/// restoration whose subscription, clock or endpoint the caller released, or whose session ended,
/// stops waiting at once.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RestorationWait {
    /// The server registered the refusal and announces when its cause has passed.
    Announcement,
    /// The session holds a transaction: the client waits until the transaction it learned the
    /// session holds is no longer active, and sends the restoration again at once when it holds
    /// none.
    TransactionEnd,
    /// The session already had as many requests in flight as it admits: the client waits until
    /// one of its requests on the session has its terminal reply.
    RequestAnswered,
    /// Nothing announces that the cause of the refusal has passed: the client sends the restoration
    /// again after `after`.
    Retry { after: Duration },
}

impl fmt::Display for RestorationWait {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Announcement => {
                formatter.write_str("once the server announces that it can be opened")
            }
            Self::TransactionEnd => formatter.write_str("once the session's transaction ends"),
            Self::RequestAnswered => {
                formatter.write_str("once one of the session's requests is answered")
            }
            Self::Retry { after } => write!(formatter, "in {after:?}"),
        }
    }
}

/// What a refused attempt says can clear its refusal, before the backoff gives a declared retry its
/// length.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AwaitedRecovery {
    Announcement,
    TransactionEnd,
    RequestAnswered,
    Retry,
}

impl AwaitedRecovery {
    /// What an endpoint open's refusal waits for: the announcement the server promised, or a
    /// declared retry.
    fn of_recovery(recovery: RefusalRecovery) -> Self {
        match recovery {
            RefusalRecovery::Announced => Self::Announcement,
            RefusalRecovery::Retry => Self::Retry,
        }
    }

    /// What a rejected restoration waits for. Only a full set of requests in flight ends when the
    /// client's own request is answered; nothing announces the end of any other rejection.
    fn of_rejection(rejection: RequestRejection) -> Self {
        match rejection {
            RequestRejection::TooManyRequestsInFlight => Self::RequestAnswered,
            RequestRejection::InvalidRequest
            | RequestRejection::UnsupportedRequest
            | RequestRejection::UnsupportedValue
            | RequestRejection::DuplicateRequestId
            | RequestRejection::ReplyTooLarge
            | RequestRejection::ServerBusy => Self::Retry,
        }
    }

    /// What a rejected endpoint restoration waits for, or `None` when the rejection says the
    /// request itself is wrong, which no later attempt changes.
    fn of_endpoint_rejection(rejection: RequestRejection) -> Option<Self> {
        match rejection {
            RequestRejection::TooManyRequestsInFlight => Some(Self::RequestAnswered),
            RequestRejection::ServerBusy => Some(Self::Retry),
            RequestRejection::InvalidRequest
            | RequestRejection::UnsupportedRequest
            | RequestRejection::UnsupportedValue
            | RequestRejection::DuplicateRequestId
            | RequestRejection::ReplyTooLarge => None,
        }
    }

    /// What a refused subscription restoration waits for. A transaction ends on the client's own
    /// command, so the server never announces it.
    fn of_subscription_refusal(
        cause: SubscriptionRestorationCause,
        recovery: RefusalRecovery,
    ) -> Self {
        match (recovery, cause) {
            (RefusalRecovery::Announced, _) => Self::Announcement,
            (RefusalRecovery::Retry, SubscriptionRestorationCause::InTransaction) => {
                Self::TransactionEnd
            }
            (RefusalRecovery::Retry, _) => Self::Retry,
        }
    }

    /// What a refused clock attach waits for. No clock attach is announced.
    fn of_clock_cause(cause: DomainClockRestorationCause) -> Self {
        match cause {
            DomainClockRestorationCause::InTransaction => Self::TransactionEnd,
            DomainClockRestorationCause::Rejected(rejection) => Self::of_rejection(rejection),
            DomainClockRestorationCause::Failed => Self::Retry,
        }
    }
}

/// What a typed refusal of a subscription's restoration says about opening it again.
enum RefusedRestoration {
    /// Opening it again would be refused the same way, because its relay or domain no longer
    /// exists or its relay announces another schema: the subscription ends as the server's end of
    /// its generation would end it.
    Ended(SubscriptionEndReason),
    /// A later attempt may open it.
    Retried(SubscriptionRestorationCause),
}

impl From<SubscriptionRefusal> for RefusedRestoration {
    fn from(refusal: SubscriptionRefusal) -> Self {
        match refusal {
            SubscriptionRefusal::DomainNotFound | SubscriptionRefusal::RelayNotFound => {
                Self::Ended(SubscriptionEndReason::RelayRemoved)
            }
            SubscriptionRefusal::RelayChanged => Self::Ended(SubscriptionEndReason::RelayChanged),
            SubscriptionRefusal::InTransaction => {
                Self::Retried(SubscriptionRestorationCause::InTransaction)
            }
            SubscriptionRefusal::InvalidStatement => {
                Self::Retried(SubscriptionRestorationCause::InvalidStatement)
            }
            SubscriptionRefusal::NameInUse => {
                Self::Retried(SubscriptionRestorationCause::NameInUse)
            }
            SubscriptionRefusal::InvalidFilter => {
                Self::Retried(SubscriptionRestorationCause::InvalidFilter)
            }
            SubscriptionRefusal::Unavailable => {
                Self::Retried(SubscriptionRestorationCause::Unavailable)
            }
        }
    }
}

/// A restoration attempt the session refused for now: why, what its message says, and what can
/// clear the refusal.
struct RetriedAttempt<C> {
    cause: C,
    message: String,
    awaited: AwaitedRecovery,
}

/// The waits between the attempts of a restoration its exchange refused with nothing to announce
/// its recovery: the client's `restoration-backoff` first, doubled after each such wait up to its
/// `restoration-max-backoff`. The client's capabilities validate that the first wait is within the
/// limit.
#[derive(Clone, Copy)]
struct RestorationBackoff {
    first: Duration,
    limit: Duration,
}

impl RestorationBackoff {
    fn of(capabilities: ClientCapabilities) -> Self {
        Self {
            first: capabilities.restoration_backoff(),
            limit: capabilities.restoration_max_backoff(),
        }
    }
}

/// The declared retry before a restoration whose recovery nothing announces is sent again. It
/// starts at the first backoff and doubles after each such retry on the same exchange up to the
/// limit, one second and thirty seconds by default, so a refusal that clears soon is retried
/// promptly, while one that lasts costs one request per limit. A wait for an event leaves it
/// unchanged.
struct RestorationDelay {
    next: Duration,
    limit: Duration,
}

impl RestorationDelay {
    fn starting(backoff: RestorationBackoff) -> Self {
        Self {
            next: backoff.first,
            limit: backoff.limit,
        }
    }

    /// The wait before the next declared retry. Each call doubles the wait after it, up to the
    /// limit.
    fn advance(&mut self) -> Duration {
        let current = self.next;
        let doubled = nervix_primitives::expect_lint!(
            nervix::hidden_tunable,
            "the restoration's wait keeps doubling until its repair task decides how it grows \
             https://app.clickup.com/t/86bd8j4cq",
            current.checked_mul(2)
        );
        let doubled =
            doubled.assured("a validated wait of at most one day doubles within Duration's range");
        self.next = doubled.min(self.limit);
        current
    }

    /// The wait for what `awaited` names. Only a declared retry takes, and doubles, the backoff.
    fn wait_for(&mut self, awaited: AwaitedRecovery) -> RestorationWait {
        match awaited {
            AwaitedRecovery::Announcement => RestorationWait::Announcement,
            AwaitedRecovery::TransactionEnd => RestorationWait::TransactionEnd,
            AwaitedRecovery::RequestAnswered => RestorationWait::RequestAnswered,
            AwaitedRecovery::Retry => RestorationWait::Retry {
                after: self.advance(),
            },
        }
    }
}

/// What a restoration restores, as the wait after a refusal observes it.
trait RestorationHolder {
    /// Subscribes to every change of what the restoration restores.
    fn changes(&self) -> watch::Receiver<()>;

    /// Whether the restoration still has something to restore on its exchange: the caller still
    /// holds what it restores, and no other attempt restored it.
    fn awaits_restoration(&self) -> bool;
}

/// How the wait after a refusal ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WaitEnd {
    /// What the wait waited for happened: the restoration is sent again.
    Ready,
    /// The caller released what the restoration restores, or another attempt restored it.
    Released,
    /// The exchange ended, and the next one restores what this one could not.
    ExchangeEnded,
}

/// The terminal replies of an exchange counted from before a restoration's request was sent.
struct AnswersSince {
    answers: watch::Receiver<u64>,
    sent_at: u64,
}

impl AnswersSince {
    fn starting(mut answers: watch::Receiver<u64>) -> Self {
        let sent_at = *answers.borrow_and_update();
        Self { answers, sent_at }
    }

    /// Waits until a request other than the restoration's own has its terminal reply since the
    /// restoration was sent. A reply that came between the refusal and this wait counts, so the
    /// wait never misses one, at the cost of at most one attempt the session refuses again.
    async fn another_answered(&mut self) -> WaitEnd {
        loop {
            nervix_primitives::task::consume_budget().await;
            let counted = *self.answers.borrow_and_update();
            let answers = nervix_primitives::expect_lint!(
                nervix::clamped_arithmetic,
                "the exchange's count of answers is modular, so its distance from the count at \
                 sending wraps with it",
                counted.wrapping_sub(self.sent_at)
            );
            // One of them is the reply that refused the restoration.
            if answers > 1 {
                return WaitEnd::Ready;
            }
            if self.answers.changed().await.is_err() {
                return WaitEnd::ExchangeEnded;
            }
        }
    }
}

/// Everything a refused restoration can wait for, each subscribed before the restoration's request
/// was sent, so an event that comes between the refusal and the wait still ends the wait.
struct RestorationWakes {
    /// Ends only when the exchange ends; `None` when it had ended before the request.
    ended: Option<watch::Receiver<()>>,
    /// The count of the exchange's terminal replies, and where it stood before the request was
    /// sent; `None` when the exchange had ended before the request.
    answered: Option<AnswersSince>,
    /// The transaction the client learned its session holds.
    transaction: watch::Receiver<Option<TransactionStatus>>,
    /// The announcement that the refused open can be sent again: `None` for a request the server
    /// never announces, and when the exchange had ended before the request.
    announcement: Option<RefusedOpenWait>,
}

impl RestorationWakes {
    /// Waits for what `wait` names, for the release of what `holder` restores, or for the end of
    /// the exchange, whichever comes first.
    async fn wait(&mut self, wait: RestorationWait, holder: &impl RestorationHolder) -> WaitEnd {
        let Self {
            ended,
            answered,
            transaction,
            announcement,
        } = self;
        let Some(ended) = ended else {
            return WaitEnd::ExchangeEnded;
        };
        let mut changes = holder.changes();
        let mut awaited = pin!(Self::awaited(wait, announcement, answered, transaction));
        loop {
            nervix_primitives::task::consume_budget().await;
            if !holder.awaits_restoration() {
                return WaitEnd::Released;
            }
            nervix_primitives::select! {
                biased;
                // Nothing is sent on it, so its wait ends only with the exchange.
                _ = ended.changed() => return WaitEnd::ExchangeEnded,
                changed = changes.changed() => {
                    if changed.is_err() {
                        return WaitEnd::Released;
                    }
                }
                end = &mut awaited => return end,
            }
        }
    }

    /// Waits for the event `wait` names, or for the declared retry it names.
    async fn awaited(
        wait: RestorationWait,
        announcement: &mut Option<RefusedOpenWait>,
        answered: &mut Option<AnswersSince>,
        transaction: &mut watch::Receiver<Option<TransactionStatus>>,
    ) -> WaitEnd {
        match wait {
            RestorationWait::Announcement => {
                let Some(announcement) = announcement else {
                    return WaitEnd::ExchangeEnded;
                };
                match announcement.announced().await {
                    RefusedOpenWaitEnd::Announced => WaitEnd::Ready,
                    RefusedOpenWaitEnd::ExchangeEnded => WaitEnd::ExchangeEnded,
                }
            }
            RestorationWait::TransactionEnd => Self::transaction_ended(transaction).await,
            RestorationWait::RequestAnswered => {
                let Some(answered) = answered else {
                    return WaitEnd::ExchangeEnded;
                };
                answered.another_answered().await
            }
            RestorationWait::Retry { after } => {
                nervix_primitives::declare_timer!(
                    retry,
                    "Sends a refused restoration again when nothing announces that the cause of \
                     its refusal has passed",
                    setting = "restoration-backoff, restoration-max-backoff" => sleep(after)
                )
                .await;
                WaitEnd::Ready
            }
        }
    }

    /// Waits until the transaction the client learned its session holds is no longer active, or
    /// ends at once when it holds none now. The client learns of its session's transaction from
    /// the replies to its own commands, which arrive in order before a later refusal, so its status
    /// is current when the refusal is read. The status is read after the subscription that the
    /// wait watches, so an end between the refusal and the wait is never missed.
    async fn transaction_ended(
        transaction: &mut watch::Receiver<Option<TransactionStatus>>,
    ) -> WaitEnd {
        loop {
            nervix_primitives::task::consume_budget().await;
            let active = match &*transaction.borrow_and_update() {
                Some(status) => status.lifecycle().is_active(),
                None => false,
            };
            if !active {
                return WaitEnd::Ready;
            }
            transaction
                .changed()
                .await
                .assured("the restoration channel holds a sender of the transaction it waits on");
        }
    }
}

/// A restoration request as it was sent: its reply's waiter, and everything a refusal of it can
/// wait for.
struct SentRestoration {
    wakes: RestorationWakes,
    pending: error_stack::Result<PendingRequest, ClientError>,
}

/// The exchange a restoration is sent on.
#[derive(Clone)]
struct RestorationChannel {
    requests: Arc<ExchangeRequests>,
    request_timeout: Duration,
    /// The waits between the attempts this exchange refuses with nothing to announce their
    /// recovery.
    backoff: RestorationBackoff,
    /// The transaction the client learned its session holds.
    transaction: watch::Sender<Option<TransactionStatus>>,
}

impl RestorationChannel {
    /// Subscribes to everything a refusal of `request` can wait for, registers the waiter of its
    /// reply, then sends its frame, so neither its reply nor any event that ends a wait after its
    /// refusal can arrive before its waiter.
    async fn send(&self, request: ClientRequest) -> SentRestoration {
        let mut wakes = self.subscribe();
        let kind = RequestKind::from(&request);
        let Some(registered) = self.requests.register_for(&request) else {
            let failure = self.requests.pending.lock().failure();
            return SentRestoration {
                wakes,
                pending: Err(Report::new(failure)),
            };
        };
        if let Some(open) = Self::announced_open(&request) {
            wakes.announcement = self
                .requests
                .await_refused_open(open, registered.request_id);
        }
        let message = ClientMessage {
            request_id: registered.request_id,
            request,
            progress: Some(ProgressInterval::within(self.request_timeout)),
        };
        let frame = match message.encode(&self.requests.limits) {
            Ok(frame) => frame,
            Err(report) => {
                return SentRestoration {
                    wakes,
                    pending: Err(
                        report.change_context(ClientError::EncodeRequest { request: kind })
                    ),
                };
            }
        };
        let sent = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            nervix_primitives::time::timeout(
                self.request_timeout,
                self.requests.frames.send(frame),
            )
        )
        .await;
        // A session that takes no request for as long as it may leave one unanswered is dead.
        if !matches!(sent, Ok(Ok(()))) {
            self.requests.pending.lock().close();
            let failure = self.requests.pending.lock().failure();
            return SentRestoration {
                wakes,
                pending: Err(Report::new(failure)),
            };
        }
        SentRestoration {
            wakes,
            pending: Ok(registered),
        }
    }

    /// The kind of open the server may announce for `request`, or `None` for a request no
    /// announcement names.
    fn announced_open(request: &ClientRequest) -> Option<RefusedOpenKind> {
        match request {
            ClientRequest::OpenIngestor(_) => Some(RefusedOpenKind::Producer),
            ClientRequest::OpenEmitter(_) => Some(RefusedOpenKind::Consumer),
            ClientRequest::Subscribe(_) => Some(RefusedOpenKind::Subscription),
            _ => None,
        }
    }

    /// Subscribes to the end of the exchange, its terminal replies and the session's transaction.
    fn subscribe(&self) -> RestorationWakes {
        let pending = self.requests.pending.lock();
        let ended = pending.observe_end();
        let answers = pending.observe_answers();
        drop(pending);
        let answered = answers.map(AnswersSince::starting);
        RestorationWakes {
            ended,
            answered,
            transaction: self.transaction.subscribe(),
            announcement: None,
        }
    }

    /// Waits for the reply of a request `send` sent.
    ///
    /// A request that goes the request timeout without its reply or a report that the server
    /// still serves it is the only sign that the session is dead, so it ends every request still
    /// waiting on the exchange, exactly as any other request does.
    async fn reply(
        &self,
        sent: error_stack::Result<PendingRequest, ClientError>,
        kind: RequestKind,
    ) -> error_stack::Result<ReplyBody, ClientError> {
        let mut waiter = sent?;
        let mut silence = RequestSilence::starting_now(self.request_timeout);
        let Ok(received) = waiter.reply_within(&mut silence, None).await else {
            self.requests.pending.lock().close();
            return Err(Report::new(ClientError::RequestDeadline { request: kind }));
        };
        if let Some(body) = received {
            return Ok(body);
        }
        let failure = self.requests.pending.lock().failure();
        match failure {
            ClientError::SessionClosed => Err(Report::new(ClientError::RequestInterrupted {
                request: kind,
            })),
            failure => Err(Report::new(failure)),
        }
    }

    fn is_open(&self) -> bool {
        self.requests.pending.lock().is_open()
    }
}

/// What a client restores on one new exchange, in the order it sends it.
pub(crate) struct Restoration {
    channel: RestorationChannel,
    generation: Arc<()>,
    emitters: EventTargets,
    /// The domains whose clocks this exchange restores: an attach was sent, or one waits for a
    /// detach of the clock to end.
    attached: HashSet<DomainName>,
    clocks: Vec<ClockRestoration>,
    /// The attaches sent before the exchange is published. Each stays an attempt until the
    /// exchange is published, so a detach decided meanwhile is sent on this exchange behind it.
    unpublished: Vec<ClockRestorationAttempt>,
    subscriptions: Vec<SubscriptionRestoration>,
    producers: Vec<ProducerRestoration>,
    consumers: Vec<ConsumerRestoration>,
}

/// The restoration of one followed clock on the exchange.
struct ClockRestoration {
    domain: DomainName,
    start: ClockFollowerStart,
}

/// Where the restoration of one clock begins.
enum ClockFollowerStart {
    /// The attach was sent, and its reply is awaited.
    Sent(SentRestoration),
    /// A detach of the clock was in flight, so no attach was sent: the restoration decides again
    /// once the detach has ended.
    AwaitingRelease,
}

/// The subscribe request restoring one desired subscription, as it was sent.
struct SubscriptionRestoration {
    attempt: RestoreAttempt,
    sent: SentRestoration,
}

struct ProducerRestoration {
    handle: StdArc<ProducerInner>,
    sent: SentRestoration,
}

struct ConsumerRestoration {
    handle: StdArc<ConsumerHandle>,
    sent: SentRestoration,
}

impl Restoration {
    pub(crate) fn new(exchange: &Exchange, capabilities: ClientCapabilities) -> Self {
        Self {
            channel: RestorationChannel {
                requests: exchange.requests(),
                request_timeout: capabilities.request_timeout(),
                backoff: RestorationBackoff::of(capabilities),
                transaction: exchange.emitters.transaction.clone(),
            },
            generation: exchange.generation.clone(),
            emitters: exchange.emitters.clone(),
            attached: HashSet::default(),
            clocks: Vec::new(),
            unpublished: Vec::new(),
            subscriptions: Vec::new(),
            producers: Vec::new(),
            consumers: Vec::new(),
        }
    }

    /// Attaches every clock the client follows, before the exchange is published. A clock whose
    /// detach is in flight waits for it instead.
    pub(crate) async fn attach_followed_clocks(&mut self) {
        for domain in self.emitters.clocks.followed_domains() {
            nervix_primitives::task::consume_budget().await;
            let step = self
                .emitters
                .clocks
                .restoration_step(&domain, ClockRestorationScope::Followed);
            match step {
                ClockRestorationStep::Attach(attempt) => {
                    self.attach_clock(domain).await;
                    self.unpublished.push(attempt);
                }
                ClockRestorationStep::AwaitRelease => self.defer_clock(domain),
                ClockRestorationStep::Done => {}
            }
        }
    }

    /// Records that the exchange is published: a detach that waited for the attaches sent before
    /// is sent on this exchange now, behind them.
    pub(crate) fn published(&mut self) {
        self.unpublished.clear();
    }

    /// Attaches the clocks the end of the previous exchange interrupted that this exchange does
    /// not restore yet: a clock the client began to follow there while this exchange was opening.
    pub(crate) async fn attach_interrupted_clocks(&mut self) {
        for domain in self.emitters.clocks.interrupted_domains() {
            nervix_primitives::task::consume_budget().await;
            if self.attached.contains(&domain) {
                continue;
            }
            let step = self
                .emitters
                .clocks
                .restoration_step(&domain, ClockRestorationScope::Interrupted);
            match step {
                ClockRestorationStep::Attach(attempt) => {
                    self.attach_clock(domain).await;
                    drop(attempt);
                }
                ClockRestorationStep::AwaitRelease => self.defer_clock(domain),
                ClockRestorationStep::Done => {}
            }
        }
    }

    async fn attach_clock(&mut self, domain: DomainName) {
        let request = ClientRequest::AttachDomainClock(AttachDomainClockRequest {
            domain: domain.clone(),
        });
        let sent = self.channel.send(request).await;
        self.attached.insert(domain.clone());
        self.clocks.push(ClockRestoration {
            domain,
            start: ClockFollowerStart::Sent(sent),
        });
    }

    /// Leaves the clock of `domain` to its restoration task, which attaches it once the detach in
    /// flight has ended and the clock still waits to be attached.
    fn defer_clock(&mut self, domain: DomainName) {
        self.attached.insert(domain.clone());
        self.clocks.push(ClockRestoration {
            domain,
            start: ClockFollowerStart::AwaitingRelease,
        });
    }

    /// Opens every acknowledged subscription the end of the previous exchange interrupted, each
    /// as a new generation.
    pub(crate) async fn open_subscriptions(&mut self) {
        for attempt in self.emitters.desired.restore(self.generation.clone()) {
            nervix_primitives::task::consume_budget().await;
            let request = ClientRequest::Subscribe(attempt.request());
            let sent = self.channel.send(request).await;
            self.subscriptions
                .push(SubscriptionRestoration { attempt, sent });
        }
    }

    /// Opens every desired producer whose prior attachment was interrupted. The open reply is
    /// fenced by its exchange and checked against the original endpoint contract before the
    /// application may send through it.
    pub(crate) async fn open_producers(&mut self) {
        for handle in self.emitters.producers.restorable() {
            nervix_primitives::task::consume_budget().await;
            let Some(request) = handle.begin_restore(&self.generation) else {
                continue;
            };
            let sent = self
                .channel
                .send(ClientRequest::OpenIngestor(request))
                .await;
            self.producers.push(ProducerRestoration { handle, sent });
        }
    }

    /// Restores native emitter consumers with fresh request identities on this exchange.
    pub(crate) async fn open_consumers(&mut self) {
        for handle in self.emitters.consumers.restorable() {
            nervix_primitives::task::consume_budget().await;
            let Some(request) = handle.begin_restore(&self.generation) else {
                continue;
            };
            let sent = self.channel.send(ClientRequest::OpenEmitter(request)).await;
            self.consumers.push(ConsumerRestoration { handle, sent });
        }
    }

    /// Waits for every reply on a task of its own, which sends a refused restoration again for
    /// as long as the exchange stays open.
    pub(crate) fn follow(self) {
        for clock in self.clocks {
            let follower = ClockFollower {
                channel: self.channel.clone(),
                clocks: self.emitters.clocks.clone(),
                domain: clock.domain,
            };
            drop(
                self.emitters
                    .poison
                    .spawn("a domain clock's restoration", follower.run(clock.start)),
            );
        }
        for subscription in self.subscriptions {
            let follower = SubscriptionFollower {
                channel: self.channel.clone(),
                desired: self.emitters.desired.clone(),
                generation: self.generation.clone(),
            };
            drop(self.emitters.poison.spawn(
                "a subscription's restoration",
                follower.run(subscription.attempt, subscription.sent),
            ));
        }
        for producer in self.producers {
            let follower = ProducerFollower {
                channel: self.channel.clone(),
                generation: self.generation.clone(),
                handle: producer.handle,
            };
            drop(
                self.emitters
                    .poison
                    .spawn("a producer's restoration", follower.run(producer.sent)),
            );
        }
        for consumer in self.consumers {
            let follower = ConsumerFollower {
                channel: self.channel.clone(),
                generation: self.generation.clone(),
                handle: consumer.handle,
            };
            drop(
                self.emitters
                    .poison
                    .spawn("a consumer's restoration", follower.run(consumer.sent)),
            );
        }
    }
}

struct ConsumerFollower {
    channel: RestorationChannel,
    generation: Arc<()>,
    handle: StdArc<ConsumerHandle>,
}

impl RestorationHolder for ConsumerFollower {
    fn changes(&self) -> watch::Receiver<()> {
        self.handle.watch()
    }

    fn awaits_restoration(&self) -> bool {
        self.handle.is_restoring(&self.generation)
    }
}

impl ConsumerFollower {
    async fn run(self, sent: SentRestoration) {
        let mut sent = sent;
        let mut delay = RestorationDelay::starting(self.channel.backoff);
        loop {
            nervix_primitives::task::consume_budget().await;
            let SentRestoration { mut wakes, pending } = sent;
            let Some(awaited) = self.answered(pending).await else {
                return;
            };
            let wait = delay.wait_for(awaited);
            debug!(
                domain = self.handle.domain().as_str(),
                emitter = self.handle.emitter().as_str(),
                wait = ?wait,
                "a refused consumer restoration waits before it is sent again"
            );
            match wakes.wait(wait, &self).await {
                WaitEnd::Ready => {}
                WaitEnd::Released => return,
                WaitEnd::ExchangeEnded => {
                    self.handle.exchange_ended(&self.generation);
                    return;
                }
            }
            drop(wakes);
            sent = self
                .channel
                .send(ClientRequest::OpenEmitter(self.handle.restore_request()))
                .await;
        }
    }

    /// Applies the reply to an open the follower sent. What can clear a refusal the consumer waits
    /// out, or `None` once the follower has nothing more to send on its exchange.
    async fn answered(
        &self,
        pending: error_stack::Result<PendingRequest, ClientError>,
    ) -> Option<AwaitedRecovery> {
        let request_id = match &pending {
            Ok(pending) => Some(pending.request_id),
            Err(_) => None,
        };
        let reply = self.channel.reply(pending, RequestKind::OpenEmitter).await;
        match reply {
            Ok(ReplyBody::OpenEmitter(outcome)) => match outcome.disposition {
                OpenEmitterDisposition::Opened(opened) => {
                    let Some(request_id) = request_id else {
                        self.handle.restoration_failed(&self.generation);
                        return None;
                    };
                    self.handle
                        .restored(
                            ConsumerId::opened_by(request_id),
                            *opened,
                            self.channel.requests.clone(),
                            self.generation.clone(),
                        )
                        .await;
                    None
                }
                OpenEmitterDisposition::Refused { refusal, recovery } => {
                    debug!(
                        domain = self.handle.domain().as_str(),
                        emitter = self.handle.emitter().as_str(),
                        refusal = ?refusal,
                        recovery = ?recovery,
                        message = outcome.message.as_str(),
                        "the session refused to restore a consumer"
                    );
                    if !self.handle.restoration_refused(&self.generation, refusal) {
                        return None;
                    }
                    Some(AwaitedRecovery::of_recovery(recovery))
                }
            },
            Ok(ReplyBody::Rejected(rejected)) => {
                debug!(
                    domain = self.handle.domain().as_str(),
                    emitter = self.handle.emitter().as_str(),
                    rejection = ?rejected.rejection,
                    message = rejected.message.as_str(),
                    "the session rejected a consumer restoration"
                );
                let Some(awaited) = AwaitedRecovery::of_endpoint_rejection(rejected.rejection)
                else {
                    self.handle.restoration_failed(&self.generation);
                    return None;
                };
                Some(awaited)
            }
            Ok(_) => {
                self.handle.restoration_failed(&self.generation);
                None
            }
            Err(report) if report.current_context().retryable_session_failure() => {
                debug!(
                    domain = self.handle.domain().as_str(),
                    emitter = self.handle.emitter().as_str(),
                    error = %format_args!("{report:#}"),
                    "a consumer restoration ended with its exchange"
                );
                self.handle.exchange_ended(&self.generation);
                None
            }
            Err(report) => {
                debug!(
                    domain = self.handle.domain().as_str(),
                    emitter = self.handle.emitter().as_str(),
                    error = %format_args!("{report:#}"),
                    "a consumer restoration failed"
                );
                self.handle.restoration_failed(&self.generation);
                None
            }
        }
    }
}

struct ProducerFollower {
    channel: RestorationChannel,
    generation: Arc<()>,
    handle: StdArc<ProducerInner>,
}

impl RestorationHolder for ProducerFollower {
    fn changes(&self) -> watch::Receiver<()> {
        self.handle.watch()
    }

    fn awaits_restoration(&self) -> bool {
        self.handle.is_restoring(&self.generation)
    }
}

impl ProducerFollower {
    async fn run(self, sent: SentRestoration) {
        let mut sent = sent;
        let mut delay = RestorationDelay::starting(self.channel.backoff);
        loop {
            nervix_primitives::task::consume_budget().await;
            let SentRestoration { mut wakes, pending } = sent;
            let Some(awaited) = self.answered(pending).await else {
                return;
            };
            let wait = delay.wait_for(awaited);
            debug!(
                domain = self.handle.domain().as_str(),
                ingestor = self.handle.ingestor().as_str(),
                wait = ?wait,
                "a refused producer restoration waits before it is sent again"
            );
            match wakes.wait(wait, &self).await {
                WaitEnd::Ready => {}
                WaitEnd::Released => return,
                WaitEnd::ExchangeEnded => {
                    self.handle.exchange_ended(&self.generation);
                    return;
                }
            }
            drop(wakes);
            let request = ClientRequest::OpenIngestor(self.handle.restore_request());
            sent = self.channel.send(request).await;
        }
    }

    /// Applies the reply to an open the follower sent. What can clear a refusal the producer waits
    /// out, or `None` once the follower has nothing more to send on its exchange.
    async fn answered(
        &self,
        pending: error_stack::Result<PendingRequest, ClientError>,
    ) -> Option<AwaitedRecovery> {
        let request_id = match &pending {
            Ok(pending) => Some(pending.request_id),
            Err(_) => None,
        };
        let reply = self.channel.reply(pending, RequestKind::OpenIngestor).await;
        match reply {
            Ok(ReplyBody::OpenIngestor(outcome)) => match outcome.disposition {
                OpenIngestorDisposition::Opened(opened) => {
                    let Some(request_id) = request_id else {
                        self.handle.restoration_failed(&self.generation);
                        return None;
                    };
                    let answer = Answered {
                        request_id,
                        body: ReplyBody::OpenIngestor(nervix_client_wire::OpenIngestorOutcome {
                            disposition: OpenIngestorDisposition::Opened(opened),
                            message: outcome.message,
                        }),
                    };
                    self.install(answer).await;
                    None
                }
                OpenIngestorDisposition::Refused { refusal, recovery } => {
                    debug!(
                        domain = self.handle.domain().as_str(),
                        ingestor = self.handle.ingestor().as_str(),
                        refusal = refusal.as_ref(),
                        recovery = ?recovery,
                        message = outcome.message.as_str(),
                        "the session refused to restore a producer"
                    );
                    if !self.handle.restoration_refused(&self.generation, refusal) {
                        return None;
                    }
                    Some(AwaitedRecovery::of_recovery(recovery))
                }
            },
            Ok(ReplyBody::Rejected(rejected)) => {
                debug!(
                    domain = self.handle.domain().as_str(),
                    ingestor = self.handle.ingestor().as_str(),
                    rejection = ?rejected.rejection,
                    message = rejected.message.as_str(),
                    "the session rejected a producer restoration"
                );
                let Some(awaited) = AwaitedRecovery::of_endpoint_rejection(rejected.rejection)
                else {
                    self.handle.restoration_failed(&self.generation);
                    return None;
                };
                Some(awaited)
            }
            Ok(_) => {
                self.handle.restoration_failed(&self.generation);
                None
            }
            Err(report) if report.current_context().retryable_session_failure() => {
                debug!(
                    domain = self.handle.domain().as_str(),
                    ingestor = self.handle.ingestor().as_str(),
                    error = %format_args!("{report:#}"),
                    "a producer restoration ended with its exchange"
                );
                self.handle.exchange_ended(&self.generation);
                None
            }
            Err(report) => {
                debug!(
                    domain = self.handle.domain().as_str(),
                    ingestor = self.handle.ingestor().as_str(),
                    error = %format_args!("{report:#}"),
                    "a producer restoration failed"
                );
                self.handle.restoration_failed(&self.generation);
                None
            }
        }
    }

    /// Installs the attachment an open restored, once its reply holds to the producer's contract.
    async fn install(&self, answer: Answered) {
        let restored = self
            .handle
            .restored(
                answer,
                self.channel.requests.clone(),
                self.generation.clone(),
            )
            .await;
        match restored {
            Ok(installed) => debug!(
                domain = self.handle.domain().as_str(),
                ingestor = self.handle.ingestor().as_str(),
                installed,
                "a producer restoration was opened"
            ),
            Err(report) => {
                debug!(
                    domain = self.handle.domain().as_str(),
                    ingestor = self.handle.ingestor().as_str(),
                    error = %format_args!("{report:#}"),
                    "a producer restoration was opened and could not be installed"
                );
                self.handle.restoration_failed(&self.generation);
            }
        }
    }
}

/// Follows the restoration of one clock on its exchange.
struct ClockFollower {
    channel: RestorationChannel,
    clocks: DomainClockAttachments,
    domain: DomainName,
}

impl RestorationHolder for ClockFollower {
    fn changes(&self) -> watch::Receiver<()> {
        self.clocks.watch()
    }

    fn awaits_restoration(&self) -> bool {
        self.clocks.awaits_attach(&self.domain)
    }
}

impl ClockFollower {
    async fn run(self, start: ClockFollowerStart) {
        let mut sent = match start {
            ClockFollowerStart::Sent(sent) => sent,
            ClockFollowerStart::AwaitingRelease => {
                let Some(sent) = self.attach_again().await else {
                    return;
                };
                sent
            }
        };
        let mut delay = RestorationDelay::starting(self.channel.backoff);
        loop {
            nervix_primitives::task::consume_budget().await;
            let SentRestoration { mut wakes, pending } = sent;
            let Some(wait) = self.refusal(pending, &mut delay).await else {
                return;
            };
            match wakes.wait(wait, &self).await {
                WaitEnd::Ready => {}
                WaitEnd::Released => return,
                WaitEnd::ExchangeEnded => {
                    self.clocks.restoration_abandoned();
                    return;
                }
            }
            drop(wakes);
            let Some(next) = self.attach_again().await else {
                return;
            };
            sent = next;
        }
    }

    /// Waits for the reply to an attach the follower sent. A refusal is reported with what the
    /// next attempt waits for, which is returned while the exchange stays open. `None` once the
    /// follower has nothing more to send on its exchange: the attach was answered, or the exchange
    /// takes no more requests and the next one attaches the clock again.
    async fn refusal(
        &self,
        pending: error_stack::Result<PendingRequest, ClientError>,
        delay: &mut RestorationDelay,
    ) -> Option<RestorationWait> {
        let reply = self
            .channel
            .reply(pending, RequestKind::AttachDomainClock)
            .await;
        let retried = match reply {
            Ok(ReplyBody::DomainClockAttach(outcome)) => match outcome.disposition {
                // The reader applied each of these as the reply arrived.
                DomainClockAttachDisposition::Attached { .. }
                | DomainClockAttachDisposition::AlreadyAttached(_)
                | DomainClockAttachDisposition::DomainNotFound(_) => return None,
                DomainClockAttachDisposition::Refused(refusal) => {
                    let cause = DomainClockRestorationCause::from(refusal);
                    RetriedAttempt {
                        cause,
                        message: outcome.message,
                        awaited: AwaitedRecovery::of_clock_cause(cause),
                    }
                }
            },
            Ok(ReplyBody::Rejected(rejected)) => {
                let cause = DomainClockRestorationCause::Rejected(rejected.rejection);
                RetriedAttempt {
                    cause,
                    message: rejected.message,
                    awaited: AwaitedRecovery::of_clock_cause(cause),
                }
            }
            Ok(other) => RetriedAttempt {
                cause: DomainClockRestorationCause::Failed,
                message: ClientError::unexpected_reply(RequestKind::AttachDomainClock, other)
                    .to_string(),
                awaited: AwaitedRecovery::Retry,
            },
            Err(report) if report.current_context().retryable_session_failure() => {
                self.clocks.restoration_abandoned();
                return None;
            }
            Err(report) => RetriedAttempt {
                cause: DomainClockRestorationCause::Failed,
                message: format!("{report:#}"),
                awaited: AwaitedRecovery::Retry,
            },
        };
        if !self.channel.is_open() {
            self.clocks.restoration_abandoned();
            return None;
        }
        let wait = delay.wait_for(retried.awaited);
        if !self
            .clocks
            .restoration_failed(&self.domain, retried.cause, retried.message, wait)
        {
            return None;
        }
        Some(wait)
    }

    /// Sends the attach again once the clock waits for one and no detach of it is in flight.
    /// `None` when the clock needs no attach any more, or the exchange takes no more requests.
    async fn attach_again(&self) -> Option<SentRestoration> {
        loop {
            nervix_primitives::task::consume_budget().await;
            let mut changed = self.clocks.watch();
            let step = self
                .clocks
                .restoration_step(&self.domain, ClockRestorationScope::Interrupted);
            match step {
                ClockRestorationStep::Attach(attempt) => {
                    let request = ClientRequest::AttachDomainClock(AttachDomainClockRequest {
                        domain: self.domain.clone(),
                    });
                    let sent = self.channel.send(request).await;
                    drop(attempt);
                    return Some(sent);
                }
                ClockRestorationStep::AwaitRelease => {
                    if !self.channel.is_open() {
                        self.clocks.restoration_abandoned();
                        return None;
                    }
                    changed
                        .changed()
                        .await
                        .assured("the attachments hold the sender of their own notifications");
                }
                ClockRestorationStep::Done => return None,
            }
        }
    }
}

/// Follows the restoration of one subscription on its exchange.
struct SubscriptionFollower {
    channel: RestorationChannel,
    desired: DesiredSubscriptions,
    generation: Arc<()>,
}

/// One attempt of a subscription's restoration, as the wait after its refusal observes it.
struct SubscriptionAttemptHolder<'a> {
    desired: &'a DesiredSubscriptions,
    attempt: &'a RestoreAttempt,
}

impl RestorationHolder for SubscriptionAttemptHolder<'_> {
    fn changes(&self) -> watch::Receiver<()> {
        self.desired.watch()
    }

    fn awaits_restoration(&self) -> bool {
        self.desired.awaits_restoration(self.attempt)
    }
}

impl SubscriptionFollower {
    async fn run(self, attempt: RestoreAttempt, sent: SentRestoration) {
        let name = attempt.contract.create.name.clone();
        let mut attempt = attempt;
        let mut sent = sent;
        let mut delay = RestorationDelay::starting(self.channel.backoff);
        loop {
            nervix_primitives::task::consume_budget().await;
            let SentRestoration { mut wakes, pending } = sent;
            let Some(retried) = self.refusal(&attempt, pending).await else {
                return;
            };
            if !self.channel.is_open() {
                return;
            }
            let wait = delay.wait_for(retried.awaited);
            if !self
                .desired
                .restoration_failed(&attempt, retried.cause, retried.message, wait)
            {
                return;
            }
            let holder = SubscriptionAttemptHolder {
                desired: &self.desired,
                attempt: &attempt,
            };
            if wakes.wait(wait, &holder).await != WaitEnd::Ready {
                return;
            }
            drop(wakes);
            let Some(next) = self.desired.retry(&name, &self.generation) else {
                return;
            };
            attempt = next;
            let request = ClientRequest::Subscribe(attempt.request());
            sent = self.channel.send(request).await;
        }
    }

    /// Applies the reply to a subscribe the follower sent. The refusal a later attempt may
    /// overcome, or `None` once the attempt opened the subscription or ended it for good, or its
    /// exchange ended and the next one opens it again.
    async fn refusal(
        &self,
        attempt: &RestoreAttempt,
        pending: error_stack::Result<PendingRequest, ClientError>,
    ) -> Option<RetriedAttempt<SubscriptionRestorationCause>> {
        let reply = self.channel.reply(pending, RequestKind::Subscribe).await;
        let retried = match reply {
            Ok(ReplyBody::Subscribe(outcome)) => match outcome.disposition {
                SubscribeDisposition::Opened(opened) => {
                    self.desired.created(attempt, Some(&opened));
                    return None;
                }
                SubscribeDisposition::Refused { refusal, recovery } => {
                    self.desired.created(attempt, None);
                    match RefusedRestoration::from(refusal) {
                        RefusedRestoration::Ended(reason) => {
                            self.desired
                                .restoration_ended(attempt, reason, outcome.message);
                            return None;
                        }
                        RefusedRestoration::Retried(cause) => RetriedAttempt {
                            cause,
                            message: outcome.message,
                            awaited: AwaitedRecovery::of_subscription_refusal(cause, recovery),
                        },
                    }
                }
            },
            Ok(ReplyBody::Rejected(rejected)) => {
                self.desired.created(attempt, None);
                RetriedAttempt {
                    cause: SubscriptionRestorationCause::Rejected(rejected.rejection),
                    message: rejected.message,
                    awaited: AwaitedRecovery::of_rejection(rejected.rejection),
                }
            }
            Ok(other) => {
                self.desired.created(attempt, None);
                RetriedAttempt {
                    cause: SubscriptionRestorationCause::Failed,
                    message: ClientError::unexpected_reply(RequestKind::Subscribe, other)
                        .to_string(),
                    awaited: AwaitedRecovery::Retry,
                }
            }
            // The exchange ended, and the next one opens the subscription again.
            Err(report) if report.current_context().retryable_session_failure() => {
                self.desired.created(attempt, None);
                return None;
            }
            Err(report) => {
                self.desired.created(attempt, None);
                RetriedAttempt {
                    cause: SubscriptionRestorationCause::Failed,
                    message: format!("{report:#}"),
                    awaited: AwaitedRecovery::Retry,
                }
            }
        };
        Some(retried)
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
#[path = "restoration/shuttle_tests.rs"]
mod shuttle_tests;

#[cfg(test)]
mod tests {
    use super::*;

    const REJECTIONS: [RequestRejection; 7] = [
        RequestRejection::InvalidRequest,
        RequestRejection::UnsupportedRequest,
        RequestRejection::UnsupportedValue,
        RequestRejection::DuplicateRequestId,
        RequestRejection::ReplyTooLarge,
        RequestRejection::TooManyRequestsInFlight,
        RequestRejection::ServerBusy,
    ];

    fn default_delay() -> RestorationDelay {
        RestorationDelay::starting(RestorationBackoff::of(ClientCapabilities::default()))
    }

    #[test]
    fn only_a_declared_retry_takes_the_backoff_and_doubles_it() {
        let mut delay = default_delay();
        assert_eq!(
            delay.wait_for(AwaitedRecovery::Retry),
            RestorationWait::Retry {
                after: Duration::from_secs(1)
            }
        );
        assert_eq!(
            delay.wait_for(AwaitedRecovery::Announcement),
            RestorationWait::Announcement
        );
        assert_eq!(
            delay.wait_for(AwaitedRecovery::TransactionEnd),
            RestorationWait::TransactionEnd
        );
        assert_eq!(
            delay.wait_for(AwaitedRecovery::RequestAnswered),
            RestorationWait::RequestAnswered
        );
        assert_eq!(
            delay.wait_for(AwaitedRecovery::Retry),
            RestorationWait::Retry {
                after: Duration::from_secs(2)
            },
            "a wait for an event leaves the next declared retry where the last one left it"
        );
    }

    #[test]
    fn an_endpoint_refusal_waits_for_the_announcement_its_recovery_promises() {
        assert_eq!(
            AwaitedRecovery::of_recovery(RefusalRecovery::Announced),
            AwaitedRecovery::Announcement
        );
        assert_eq!(
            AwaitedRecovery::of_recovery(RefusalRecovery::Retry),
            AwaitedRecovery::Retry
        );
    }

    #[test]
    fn a_subscription_refusal_waits_for_its_announcement_its_transaction_or_a_declared_retry() {
        let causes = [
            SubscriptionRestorationCause::InTransaction,
            SubscriptionRestorationCause::InvalidStatement,
            SubscriptionRestorationCause::NameInUse,
            SubscriptionRestorationCause::InvalidFilter,
            SubscriptionRestorationCause::Unavailable,
        ];
        for cause in causes {
            assert_eq!(
                AwaitedRecovery::of_subscription_refusal(cause, RefusalRecovery::Announced),
                AwaitedRecovery::Announcement,
                "{cause:?} the server announces"
            );
            let unannounced = match cause {
                SubscriptionRestorationCause::InTransaction => AwaitedRecovery::TransactionEnd,
                _ => AwaitedRecovery::Retry,
            };
            assert_eq!(
                AwaitedRecovery::of_subscription_refusal(cause, RefusalRecovery::Retry),
                unannounced,
                "{cause:?} nothing announces"
            );
        }
    }

    #[test]
    fn a_rejection_waits_for_an_answer_only_when_the_session_had_too_many_requests_in_flight() {
        for rejection in REJECTIONS {
            let expected = match rejection {
                RequestRejection::TooManyRequestsInFlight => AwaitedRecovery::RequestAnswered,
                _ => AwaitedRecovery::Retry,
            };
            assert_eq!(
                AwaitedRecovery::of_rejection(rejection),
                expected,
                "{rejection:?}"
            );
        }
    }

    #[test]
    fn an_endpoint_restoration_waits_only_for_a_rejection_a_later_attempt_can_overcome() {
        for rejection in REJECTIONS {
            let expected = match rejection {
                RequestRejection::TooManyRequestsInFlight => Some(AwaitedRecovery::RequestAnswered),
                RequestRejection::ServerBusy => Some(AwaitedRecovery::Retry),
                _ => None,
            };
            assert_eq!(
                AwaitedRecovery::of_endpoint_rejection(rejection),
                expected,
                "{rejection:?}"
            );
        }
    }

    #[test]
    fn a_refused_clock_attach_waits_for_its_transaction_an_answer_or_a_declared_retry() {
        assert_eq!(
            AwaitedRecovery::of_clock_cause(DomainClockRestorationCause::InTransaction),
            AwaitedRecovery::TransactionEnd
        );
        assert_eq!(
            AwaitedRecovery::of_clock_cause(DomainClockRestorationCause::Rejected(
                RequestRejection::TooManyRequestsInFlight
            )),
            AwaitedRecovery::RequestAnswered
        );
        assert_eq!(
            AwaitedRecovery::of_clock_cause(DomainClockRestorationCause::Rejected(
                RequestRejection::ServerBusy
            )),
            AwaitedRecovery::Retry
        );
        assert_eq!(
            AwaitedRecovery::of_clock_cause(DomainClockRestorationCause::Failed),
            AwaitedRecovery::Retry
        );
    }

    #[test]
    fn a_restoration_wait_reads_as_what_the_next_attempt_follows() {
        assert_eq!(
            RestorationWait::Announcement.to_string(),
            "once the server announces that it can be opened"
        );
        assert_eq!(
            RestorationWait::TransactionEnd.to_string(),
            "once the session's transaction ends"
        );
        assert_eq!(
            RestorationWait::RequestAnswered.to_string(),
            "once one of the session's requests is answered"
        );
        assert_eq!(
            RestorationWait::Retry {
                after: Duration::from_secs(2)
            }
            .to_string(),
            "in 2s"
        );
    }

    #[test]
    fn a_refused_restoration_waits_twice_as_long_each_time_up_to_the_limit() {
        let mut delay =
            RestorationDelay::starting(RestorationBackoff::of(ClientCapabilities::default()));
        let mut waits = Vec::new();
        for _ in 0..7 {
            waits.push(delay.advance().as_secs());
        }
        assert_eq!(waits, [1, 2, 4, 8, 16, 30, 30]);
    }

    #[test]
    fn configured_restoration_waits_start_at_the_first_backoff_and_stop_at_the_ceiling() {
        let options = crate::ConnectOptions {
            restoration_backoff: Duration::from_millis(250),
            restoration_max_backoff: Duration::from_millis(900),
            ..crate::ConnectOptions::default()
        };
        let capabilities = ClientCapabilities::from_options(&options)
            .assured("the configured restoration waits validate");
        let mut delay = RestorationDelay::starting(RestorationBackoff::of(capabilities));
        let mut waits = Vec::new();
        for _ in 0..4 {
            waits.push(delay.advance());
        }
        assert_eq!(
            waits,
            [
                Duration::from_millis(250),
                Duration::from_millis(500),
                Duration::from_millis(900),
                Duration::from_millis(900),
            ]
        );
    }
}
