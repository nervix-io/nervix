//! Restoring on a new exchange what a client holds: followed domain clocks, subscriptions the
//! server acknowledged and did not end, and native producer and consumer endpoint attachments.
//!
//! Layer: edges.
//!
//! - **Owns.** Sending the restoration requests of a new exchange in the order the protocol
//!   requires, waiting for their replies, deciding from a typed refusal whether a subscription's
//!   restoration ends or is tried again, and sending a restoration the exchange refused for now
//!   again after a wait that doubles with each refusal.
//! - **Depends on.** The exchange's request registry, the followed domain clocks and desired
//!   subscriptions, and the wire contract.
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
//! requests and sends a transient refusal again while the exchange stays open. A subscription
//! refused because its relay or domain no longer exists, or because its relay announces another
//! schema than the one its restoration expects, ends with the reason the server would have ended
//! it with, and is never sent again. A clock's
//! restoration task whose exchange stops taking requests, as one whose attach outlives the request
//! timeout does, wakes the caller waiting for clock events so that it opens the next session.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use std::time::Duration;

use ahash::HashSet;
use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_wire::{
    AttachDomainClockRequest, ClientMessage, ClientRequest, ConsumerId,
    DomainClockAttachDisposition, OpenEmitterDisposition, OpenIngestorDisposition,
    ProgressInterval, ReplyBody, SubscribeDisposition, SubscriptionEndReason, SubscriptionRefusal,
};
use nervix_models::DomainName;
use nervix_primitives::{
    sync::{Arc, StdArc},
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
    exchange::{EventTargets, Exchange, ExchangeRequests, PendingRequest, RequestSilence},
    producer::{Answered, ProducerInner},
    subscriptions::{DesiredSubscriptions, RestoreAttempt, SubscriptionRestorationCause},
};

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

/// A restoration attempt the session refused for now: why, and what its message says.
struct RetriedAttempt<C> {
    cause: C,
    message: String,
}

/// The waits between the attempts of a restoration its exchange refused: the client's
/// `restoration-backoff` first, doubled after each refusal up to its `restoration-max-backoff`.
/// The client's capabilities validate that the first wait is within the limit.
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

/// The wait before a restoration its exchange refused is sent again. It starts at the first
/// backoff and doubles after each refusal on the same exchange up to the limit, one second and
/// thirty seconds by default, so a refusal that clears soon, such as a relay that is still
/// starting, is retried promptly, while one that lasts, such as a removed relay, costs one request
/// per limit.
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

    /// The wait before the next attempt. Each call doubles the wait after it, up to the limit.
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
}

/// The exchange a restoration is sent on.
#[derive(Clone)]
struct RestorationChannel {
    requests: Arc<ExchangeRequests>,
    request_timeout: Duration,
    /// The waits between the attempts this exchange refuses.
    backoff: RestorationBackoff,
}

impl RestorationChannel {
    /// Registers the waiter of `request`, then sends its frame, so its reply can never arrive
    /// before its waiter.
    async fn send(
        &self,
        request: ClientRequest,
    ) -> error_stack::Result<PendingRequest, ClientError> {
        let kind = RequestKind::from(&request);
        let Some(registered) = self.requests.register_for(&request) else {
            let failure = self.requests.pending.lock().failure();
            return Err(Report::new(failure));
        };
        let message = ClientMessage {
            request_id: registered.request_id,
            request,
            progress: Some(ProgressInterval::within(self.request_timeout)),
        };
        let frame = match message.encode(&self.requests.limits) {
            Ok(frame) => frame,
            Err(report) => {
                return Err(report.change_context(ClientError::EncodeRequest { request: kind }));
            }
        };
        if self.requests.frames.send(frame).await.is_err() {
            self.requests.pending.lock().close();
            let failure = self.requests.pending.lock().failure();
            return Err(Report::new(failure));
        }
        Ok(registered)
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
    Sent(error_stack::Result<PendingRequest, ClientError>),
    /// A detach of the clock was in flight, so no attach was sent: the restoration decides again
    /// once the detach has ended.
    AwaitingRelease,
}

/// The subscribe request restoring one desired subscription, as it was sent.
struct SubscriptionRestoration {
    attempt: RestoreAttempt,
    sent: error_stack::Result<PendingRequest, ClientError>,
}

struct ProducerRestoration {
    handle: StdArc<ProducerInner>,
    sent: error_stack::Result<PendingRequest, ClientError>,
}

struct ConsumerRestoration {
    handle: StdArc<ConsumerHandle>,
    sent: error_stack::Result<PendingRequest, ClientError>,
}

impl Restoration {
    pub(crate) fn new(exchange: &Exchange, capabilities: ClientCapabilities) -> Self {
        Self {
            channel: RestorationChannel {
                requests: exchange.requests(),
                request_timeout: capabilities.request_timeout(),
                backoff: RestorationBackoff::of(capabilities),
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
            nervix_primitives::task::spawn(follower.run(clock.start));
        }
        for subscription in self.subscriptions {
            let follower = SubscriptionFollower {
                channel: self.channel.clone(),
                desired: self.emitters.desired.clone(),
                generation: self.generation.clone(),
            };
            nervix_primitives::task::spawn(follower.run(subscription.attempt, subscription.sent));
        }
        for producer in self.producers {
            let follower = ProducerFollower {
                channel: self.channel.clone(),
                generation: self.generation.clone(),
                handle: producer.handle,
            };
            nervix_primitives::task::spawn(follower.run(producer.sent));
        }
        for consumer in self.consumers {
            let follower = ConsumerFollower {
                channel: self.channel.clone(),
                generation: self.generation.clone(),
                handle: consumer.handle,
            };
            nervix_primitives::task::spawn(follower.run(consumer.sent));
        }
    }
}

struct ConsumerFollower {
    channel: RestorationChannel,
    generation: Arc<()>,
    handle: StdArc<ConsumerHandle>,
}

impl ConsumerFollower {
    async fn run(self, sent: error_stack::Result<PendingRequest, ClientError>) {
        let mut sent = sent;
        let mut delay = RestorationDelay::starting(self.channel.backoff);
        loop {
            nervix_primitives::task::consume_budget().await;
            let request_id = sent.as_ref().ok().map(|pending| pending.request_id);
            let reply = self.channel.reply(sent, RequestKind::OpenEmitter).await;
            let retry = match reply {
                Ok(ReplyBody::OpenEmitter(outcome)) => match outcome.disposition {
                    OpenEmitterDisposition::Opened(opened) => {
                        let Some(request_id) = request_id else {
                            self.handle.restoration_failed(&self.generation);
                            return;
                        };
                        self.handle
                            .restored(
                                ConsumerId::opened_by(request_id),
                                *opened,
                                self.channel.requests.clone(),
                                self.generation.clone(),
                            )
                            .await;
                        return;
                    }
                    OpenEmitterDisposition::Refused(refusal) => {
                        debug!(
                            domain = self.handle.domain().as_str(),
                            emitter = self.handle.emitter().as_str(),
                            refusal = ?refusal,
                            message = outcome.message.as_str(),
                            "the session refused to restore a consumer"
                        );
                        self.handle.restoration_refused(&self.generation, refusal)
                    }
                },
                Ok(_) => {
                    self.handle.restoration_failed(&self.generation);
                    return;
                }
                Err(report) if report.current_context().retryable_session_failure() => {
                    debug!(
                        domain = self.handle.domain().as_str(),
                        emitter = self.handle.emitter().as_str(),
                        error = %format_args!("{report:#}"),
                        "a consumer restoration ended with its exchange"
                    );
                    self.handle.exchange_ended(&self.generation);
                    return;
                }
                Err(report) => {
                    debug!(
                        domain = self.handle.domain().as_str(),
                        emitter = self.handle.emitter().as_str(),
                        error = %format_args!("{report:#}"),
                        "a consumer restoration failed"
                    );
                    self.handle.restoration_failed(&self.generation);
                    return;
                }
            };
            if !retry || !self.channel.is_open() {
                return;
            }
            let retry_after = delay.advance();
            debug!(
                domain = self.handle.domain().as_str(),
                emitter = self.handle.emitter().as_str(),
                retry_after = ?retry_after,
                "a refused consumer restoration is sent again after its wait"
            );
            let mut changed = self.handle.watch();
            nervix_primitives::select! {
                () = nervix_primitives::expect_lint!(nervix::undeclared_timer, "Re-sends a refused consumer (OpenEmitter) restoration. https://app.clickup.com/t/86bd9gqqp", sleep(retry_after)) => {}
                _ = changed.changed() => {}
            }
            if !self.handle.is_restoring(&self.generation) {
                return;
            }
            sent = self
                .channel
                .send(ClientRequest::OpenEmitter(self.handle.restore_request()))
                .await;
        }
    }
}

struct ProducerFollower {
    channel: RestorationChannel,
    generation: Arc<()>,
    handle: StdArc<ProducerInner>,
}

impl ProducerFollower {
    async fn run(self, sent: error_stack::Result<PendingRequest, ClientError>) {
        let mut sent = sent;
        let mut delay = RestorationDelay::starting(self.channel.backoff);
        loop {
            nervix_primitives::task::consume_budget().await;
            let request_id = sent.as_ref().ok().map(|pending| pending.request_id);
            let reply = self.channel.reply(sent, RequestKind::OpenIngestor).await;
            let retry = match reply {
                Ok(ReplyBody::OpenIngestor(outcome)) => match outcome.disposition {
                    OpenIngestorDisposition::Opened(opened) => {
                        let Some(request_id) = request_id else {
                            self.handle.restoration_failed(&self.generation);
                            return;
                        };
                        let answer = Answered {
                            request_id,
                            body: ReplyBody::OpenIngestor(
                                nervix_client_wire::OpenIngestorOutcome {
                                    disposition: OpenIngestorDisposition::Opened(opened),
                                    message: outcome.message,
                                },
                            ),
                        };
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
                        return;
                    }
                    OpenIngestorDisposition::Refused(refusal) => {
                        debug!(
                            domain = self.handle.domain().as_str(),
                            ingestor = self.handle.ingestor().as_str(),
                            refusal = refusal.as_ref(),
                            message = outcome.message.as_str(),
                            "the session refused to restore a producer"
                        );
                        self.handle.restoration_refused(&self.generation, refusal)
                    }
                },
                Ok(_) => {
                    self.handle.restoration_failed(&self.generation);
                    return;
                }
                Err(report) if report.current_context().retryable_session_failure() => {
                    debug!(
                        domain = self.handle.domain().as_str(),
                        ingestor = self.handle.ingestor().as_str(),
                        error = %format_args!("{report:#}"),
                        "a producer restoration ended with its exchange"
                    );
                    self.handle.exchange_ended(&self.generation);
                    return;
                }
                Err(report) => {
                    debug!(
                        domain = self.handle.domain().as_str(),
                        ingestor = self.handle.ingestor().as_str(),
                        error = %format_args!("{report:#}"),
                        "a producer restoration failed"
                    );
                    self.handle.restoration_failed(&self.generation);
                    return;
                }
            };
            if !retry || !self.channel.is_open() {
                return;
            }
            let retry_after = delay.advance();
            debug!(
                domain = self.handle.domain().as_str(),
                ingestor = self.handle.ingestor().as_str(),
                retry_after = ?retry_after,
                "a refused producer restoration is sent again after its wait"
            );
            let mut changed = self.handle.watch();
            nervix_primitives::select! {
                () = nervix_primitives::expect_lint!(nervix::undeclared_timer, "Re-sends a refused producer (OpenIngestor) restoration. https://app.clickup.com/t/86bd9gqqp", sleep(retry_after)) => {}
                _ = changed.changed() => {}
            }
            if !self.handle.is_restoring(&self.generation) {
                return;
            }
            let request = ClientRequest::OpenIngestor(self.handle.restore_request());
            sent = self.channel.send(request).await;
        }
    }
}

/// Follows the restoration of one clock on its exchange.
struct ClockFollower {
    channel: RestorationChannel,
    clocks: DomainClockAttachments,
    domain: DomainName,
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
            let Some(retry_after) = self.refusal(sent, &mut delay).await else {
                return;
            };
            nervix_primitives::expect_lint!(
                nervix::undeclared_timer,
                "Re-sends a refused domain-clock attach. https://app.clickup.com/t/86bd9gqqp",
                sleep(retry_after)
            )
            .await;
            let Some(next) = self.attach_again().await else {
                return;
            };
            sent = next;
        }
    }

    /// Waits for the reply to an attach the follower sent. A refusal is reported, and the wait
    /// before the next attempt is returned while the exchange stays open. `None` once the follower
    /// has nothing more to send on its exchange: the attach was answered, or the exchange takes no
    /// more requests and the next one attaches the clock again.
    async fn refusal(
        &self,
        sent: error_stack::Result<PendingRequest, ClientError>,
        delay: &mut RestorationDelay,
    ) -> Option<Duration> {
        let reply = self
            .channel
            .reply(sent, RequestKind::AttachDomainClock)
            .await;
        let retried = match reply {
            Ok(ReplyBody::DomainClockAttach(outcome)) => match outcome.disposition {
                // The reader applied each of these as the reply arrived.
                DomainClockAttachDisposition::Attached { .. }
                | DomainClockAttachDisposition::AlreadyAttached(_)
                | DomainClockAttachDisposition::DomainNotFound(_) => return None,
                DomainClockAttachDisposition::Refused(refusal) => RetriedAttempt {
                    cause: DomainClockRestorationCause::from(refusal),
                    message: outcome.message,
                },
            },
            Ok(ReplyBody::Rejected(rejected)) => RetriedAttempt {
                cause: DomainClockRestorationCause::Rejected(rejected.rejection),
                message: rejected.message,
            },
            Ok(other) => RetriedAttempt {
                cause: DomainClockRestorationCause::Failed,
                message: ClientError::unexpected_reply(RequestKind::AttachDomainClock, other)
                    .to_string(),
            },
            Err(report) if report.current_context().retryable_session_failure() => {
                self.clocks.restoration_abandoned();
                return None;
            }
            Err(report) => RetriedAttempt {
                cause: DomainClockRestorationCause::Failed,
                message: format!("{report:#}"),
            },
        };
        if !self.channel.is_open() {
            self.clocks.restoration_abandoned();
            return None;
        }
        let retry_after = delay.advance();
        if !self.clocks.restoration_failed(
            &self.domain,
            retried.cause,
            retried.message,
            retry_after,
        ) {
            return None;
        }
        Some(retry_after)
    }

    /// Sends the attach again once the clock waits for one and no detach of it is in flight.
    /// `None` when the clock needs no attach any more, or the exchange takes no more requests.
    async fn attach_again(&self) -> Option<error_stack::Result<PendingRequest, ClientError>> {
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

impl SubscriptionFollower {
    async fn run(
        self,
        attempt: RestoreAttempt,
        sent: error_stack::Result<PendingRequest, ClientError>,
    ) {
        let name = attempt.contract.create.name.clone();
        let mut attempt = attempt;
        let mut sent = sent;
        let mut delay = RestorationDelay::starting(self.channel.backoff);
        loop {
            nervix_primitives::task::consume_budget().await;
            let reply = self.channel.reply(sent, RequestKind::Subscribe).await;
            let retried = match reply {
                Ok(ReplyBody::Subscribe(outcome)) => match outcome.disposition {
                    SubscribeDisposition::Opened(opened) => {
                        self.desired.created(&attempt, Some(&opened));
                        return;
                    }
                    SubscribeDisposition::Refused(refusal) => {
                        self.desired.created(&attempt, None);
                        match RefusedRestoration::from(refusal) {
                            RefusedRestoration::Ended(reason) => {
                                self.desired
                                    .restoration_ended(&attempt, reason, outcome.message);
                                return;
                            }
                            RefusedRestoration::Retried(cause) => RetriedAttempt {
                                cause,
                                message: outcome.message,
                            },
                        }
                    }
                },
                Ok(ReplyBody::Rejected(rejected)) => {
                    self.desired.created(&attempt, None);
                    RetriedAttempt {
                        cause: SubscriptionRestorationCause::Rejected(rejected.rejection),
                        message: rejected.message,
                    }
                }
                Ok(other) => {
                    self.desired.created(&attempt, None);
                    RetriedAttempt {
                        cause: SubscriptionRestorationCause::Failed,
                        message: ClientError::unexpected_reply(RequestKind::Subscribe, other)
                            .to_string(),
                    }
                }
                // The exchange ended, and the next one opens the subscription again.
                Err(report) if report.current_context().retryable_session_failure() => {
                    self.desired.created(&attempt, None);
                    return;
                }
                Err(report) => {
                    self.desired.created(&attempt, None);
                    RetriedAttempt {
                        cause: SubscriptionRestorationCause::Failed,
                        message: format!("{report:#}"),
                    }
                }
            };
            if !self.channel.is_open() {
                return;
            }
            let retry_after = delay.advance();
            if !self.desired.restoration_failed(
                &attempt,
                retried.cause,
                retried.message,
                retry_after,
            ) {
                return;
            }
            nervix_primitives::expect_lint!(
                nervix::undeclared_timer,
                "Re-sends a refused subscription restoration. https://app.clickup.com/t/86bd9gqqp",
                sleep(retry_after)
            )
            .await;
            let Some(next) = self.desired.retry(&name, &self.generation) else {
                return;
            };
            attempt = next;
            let request = ClientRequest::Subscribe(attempt.request());
            sent = self.channel.send(request).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
