//! Sending a request that failed on the way again, and the pause before every retry towards
//! another node.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The one back-off every retry towards another node waits out, which failures of a
//!   request are sent again, what ends the retries, and the wait between two sends of a request.
//! - **Depends on.** The link to each member the transport publishes, its membership, run and
//!   shutdown waits, and the reconnect settings.
//! - **Must not know.** What a request asks, or whether a peer lives: pings, health probes and
//!   membership alone decide that.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{future::Future, time::Duration};

use error_stack::Report;
use meticulous::OptionExt as _;
use nervix_models::ClusterNodeName;
use nervix_primitives::{
    sync::{CancellationToken, watch},
    time::{Instant, sleep_until},
};
use thiserror::Error;
use tracing::debug;

use crate::{
    InterconnectDuplexRequest, InterconnectRequest, PoolClass, RemoteRequestFailure, RequestError,
    Transport, TransportError, TransportOptions, connection::MemberLink,
};

/// The pause before each retry towards another node: the first delay, doubling after each pause
/// up to the ceiling, each pause shortened by the jitter. A redial and a request sent again both
/// wait it out, so one set of settings paces every retry towards another node.
#[derive(Debug, Clone)]
pub(crate) struct RetryBackoff {
    first: Duration,
    ceiling: Duration,
    next: Duration,
}

impl RetryBackoff {
    pub(crate) fn new(options: &TransportOptions) -> Self {
        Self {
            first: options.reconnect_backoff,
            ceiling: options.max_reconnect_backoff,
            next: options.reconnect_backoff,
        }
    }

    /// The first delay, which is also the least pause between two retries.
    pub(crate) fn first(&self) -> Duration {
        self.first
    }

    /// Starts the pauses again from the first delay.
    pub(crate) fn reset(&mut self) {
        self.next = self.first;
    }

    /// The next pause, shortened by `options`' jitter, and grows the pause after it.
    pub(crate) fn next_pause(&mut self, options: &TransportOptions) -> Duration {
        let pause = options.retry_delay(self.next);
        let doubled = nervix_primitives::expect_lint!(
            nervix::hidden_tunable,
            "the retry backoff keeps doubling until its repair task decides how it grows \
             https://app.clickup.com/t/86bd8j4cq",
            self.next.checked_mul(2)
        );
        self.next = match doubled {
            Some(doubled) => doubled.min(self.ceiling),
            None => self.ceiling,
        };
        pause
    }
}

/// Why the retries of a request ended without an answer. A failed retried request carries it
/// beside the failure it ended on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum RetryEnd {
    /// Membership no longer lists the member a request that requires it live was addressed to.
    #[error("the request was not sent again: its member left the cluster")]
    MemberLeft,
    /// The run of the member the request was addressed to ended.
    #[error("the request was not sent again: the run it was addressed to ended")]
    RunEnded,
    /// This node's transport stopped.
    #[error("the request was not sent again: this node's transport stopped")]
    TransportStopped,
    /// The deadline the caller named passed.
    #[error("the request was not sent again: its deadline passed")]
    DeadlinePassed,
    /// The caller stopped waiting for an answer.
    #[error("the request was not sent again: its caller stopped")]
    CallerStopped,
    /// No later send of the request avoids its failure.
    #[error("the request was not sent again: no later send avoids its failure")]
    Unavoidable,
}

impl RetryEnd {
    /// What a retried request does after the failure `error` reports: `None` when a later send
    /// can avoid it, so the request is sent again, and otherwise why its retries end.
    ///
    /// A later send can avoid a failed or closed connection, a full pool or queue, and a refusal
    /// by a peer that has not registered the request's handler yet or is stopping, whether it
    /// refused a request or a stream opening. Every other
    /// failure ends the retries: this node stopping, the member leaving or its run ending, the
    /// caller's deadline, and a failure every later send meets the same way, such as a request or
    /// an answer that cannot be encoded or decoded.
    pub fn after<C>(error: &Report<C>) -> Option<Self> {
        let Some(request) = error.downcast_ref::<RequestError>() else {
            return Some(Self::Unavoidable);
        };
        match request {
            RequestError::Transport { .. } => match error.downcast_ref::<TransportError>() {
                Some(transport) if transport.is_transient() => None,
                Some(_) | None => Some(Self::Unavoidable),
            },
            RequestError::ConnectionCapacityExhausted { .. } => None,
            RequestError::RemoteRejected { failure, .. } => {
                if failure.later_send_may_avoid() {
                    None
                } else {
                    Some(Self::Unavoidable)
                }
            }
            RequestError::PeerProcessChanged { .. } => Some(Self::RunEnded),
            RequestError::TargetLeft { .. } => Some(Self::MemberLeft),
            RequestError::ShuttingDown { .. } => Some(Self::TransportStopped),
            RequestError::DeadlinePassed { .. } => Some(Self::DeadlinePassed),
            RequestError::Stream { .. } => match error.downcast_ref::<TransportError>() {
                Some(transport) if transport.refused_until_later() => None,
                Some(_) | None => Some(Self::Unavoidable),
            },
            RequestError::Encode { .. }
            | RequestError::Decode { .. }
            | RequestError::ResponseMismatch { .. }
            | RequestError::StreamPreconditionChanged { .. }
            | RequestError::StreamLengthMismatch { .. }
            | RequestError::StreamChunkBound { .. } => Some(Self::Unavoidable),
        }
    }

    /// Why the retries of the request that failed with `error` ended, as the retries recorded it.
    pub fn of<C>(error: &Report<C>) -> Option<Self> {
        error.downcast_ref::<Self>().copied()
    }
}

impl RemoteRequestFailure {
    /// Whether a later send of the same request can find the peer able to answer it: the peer has
    /// not registered the request's handler yet, or its memory budget or execution pool closed
    /// because it is stopping. Every other refusal meets every later send the same way.
    pub fn later_send_may_avoid(&self) -> bool {
        match self {
            Self::HandlerNotRegistered
            | Self::MemoryBudgetClosed { .. }
            | Self::ExecutionPoolClosed { .. } => true,
            Self::InvalidPayload(_)
            | Self::ResponseEncode(_)
            | Self::WrongPoolClass { .. }
            | Self::PayloadTooLarge { .. }
            | Self::MemoryBudgetExceeded { .. }
            | Self::CoordinationIdentityMismatch
            | Self::PreconditionChanged => false,
        }
    }
}

/// The state of this node's link to one member, as the transport publishes it, from the moment
/// it was subscribed.
pub struct LinkState {
    transport: Transport,
    node: ClusterNodeName,
    subscription: watch::Receiver<MemberLink>,
}

impl LinkState {
    /// The link as the transport publishes it now. Reading it marks it seen, so
    /// [`Self::changed`] waits for a later change.
    pub fn current(&mut self) -> MemberLink {
        *self.subscription.borrow_and_update()
    }

    /// Resolves at the first change of the link after the last one this subscription read, or
    /// with `false` once the transport stopped publishing it.
    pub async fn changed(&mut self) -> bool {
        self.subscription.changed().await.is_ok()
    }

    /// Resolves once a connection to the member that can carry a new request of `class` exists,
    /// at once when one exists now, or with `false` once the transport stopped publishing the
    /// link. A class the transport dials only for a request starts dialing.
    pub async fn usable(&mut self, class: PoolClass) -> bool {
        self.transport.inner.ensure_link_slots(&self.node, class);
        until_usable(&mut self.subscription, class).await
    }
}

/// Resolves once the link `subscription` follows can carry a new request of `class`, at once when
/// it can now, or with `false` once its publication ended. The subscription marks every link it
/// reads seen, so a change between a read and the wait that follows it ends that wait.
pub(crate) async fn until_usable(
    subscription: &mut watch::Receiver<MemberLink>,
    class: PoolClass,
) -> bool {
    loop {
        nervix_primitives::task::consume_budget().await;
        if subscription.borrow_and_update().is_usable(class) {
            return true;
        }
        if subscription.changed().await.is_err() {
            return false;
        }
    }
}

/// A request to one member that is sent until the member answers it.
///
/// After a failure on the way that a later send can avoid, the request is sent again:
///
/// - at once, when a connection to the member that can carry it was established after it was
///   sent, and the pauses start again from the first delay;
/// - once such a connection exists, while none does, with no timer armed;
/// - otherwise after the next pause of the back-off every retry towards another node waits.
///
/// An answer ends the retries, whatever it says. The member leaving, for a request that requires
/// membership to list it live, the end of the run the request is addressed to, this node's
/// transport stopping, the caller's stop, or a failure no later send avoids ends them unanswered,
/// with the last failure and its [`RetryEnd`].
#[must_use = "a retried request is sent only by `until_answered`"]
pub struct PeerRetry<'a> {
    transport: &'a Transport,
    node: &'a ClusterNodeName,
    request: &'static str,
    class: PoolClass,
    requires_live_target: bool,
    run: Option<u64>,
    caller_stop: Option<&'a CancellationToken>,
}

impl Transport {
    /// Subscribes to the state of this node's link to `node`: whether a connection that can carry
    /// a new request of each pool class exists. Subscribe before sending a request whose failure
    /// may have to wait for the link, so a change while it is on its way counts.
    ///
    /// The link reports the connection lifecycle that pings, health probes and membership already
    /// govern. It is not liveness, and it arms no timer.
    pub fn link(&self, node: &ClusterNodeName) -> LinkState {
        LinkState {
            transport: self.clone(),
            node: node.clone(),
            subscription: self.inner.subscribe_link(node),
        }
    }

    /// The retries of a request of kind `M` to `node`, sent until `node` answers it.
    pub fn retry<'a, M: InterconnectRequest>(&'a self, node: &'a ClusterNodeName) -> PeerRetry<'a> {
        PeerRetry {
            transport: self,
            node,
            request: M::NAME,
            class: M::CLASS,
            requires_live_target: M::REQUIRES_LIVE_TARGET,
            run: None,
            caller_stop: None,
        }
    }

    /// The retries of opening a duplex stream of kind `M` to `node`, opened until `node` takes
    /// it: an opening the peer refused because it has not registered the stream's handler yet,
    /// as a peer that is starting has not, is opened again as a failed request is sent again.
    pub fn retry_duplex<'a, M: InterconnectDuplexRequest>(
        &'a self,
        node: &'a ClusterNodeName,
    ) -> PeerRetry<'a> {
        PeerRetry {
            transport: self,
            node,
            request: M::NAME,
            class: M::CLASS,
            requires_live_target: M::REQUIRES_LIVE_TARGET,
            run: None,
            caller_stop: None,
        }
    }
}

impl<'a> PeerRetry<'a> {
    /// Addresses the request to the run of the member with process epoch `epoch`, as
    /// [`Transport::request_to_process`] sends it: the run's end ends the retries.
    pub fn to_run(mut self, epoch: u64) -> Self {
        self.run = Some(epoch);
        self
    }

    /// Ends the retries when `stop` is cancelled while they wait to send the request again.
    pub fn ended_by(mut self, stop: &'a CancellationToken) -> Self {
        self.caller_stop = Some(stop);
        self
    }

    /// Sends `attempt` until the member answers it, and returns the answer or the failure the
    /// retries ended on, with its [`RetryEnd`]. Each send calls `attempt` anew, so it sends the
    /// request as it stands then.
    pub async fn until_answered<T, C, F, Fut>(self, attempt: F) -> Result<T, Report<C>>
    where
        C: error_stack::Context,
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T, Report<C>>>,
    {
        let mut link = self.transport.link(self.node);
        self.until_answered_on(&mut link, attempt).await
    }

    /// Sends `attempt` as [`Self::until_answered`] does, following `link`, the member's link the
    /// caller subscribed to already. A caller that sends to one member again and again subscribes
    /// once and keeps the subscription.
    pub async fn until_answered_on<T, C, F, Fut>(
        self,
        link: &mut LinkState,
        mut attempt: F,
    ) -> Result<T, Report<C>>
    where
        C: error_stack::Context,
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T, Report<C>>>,
    {
        let subscription = &mut link.subscription;
        let options = self.transport.inner.options();
        let mut backoff = RetryBackoff::new(options);
        loop {
            nervix_primitives::task::consume_budget().await;
            let sent = *subscription.borrow_and_update();
            let error = match attempt().await {
                Ok(answer) => return Ok(answer),
                Err(error) => error,
            };
            if let Some(end) = RetryEnd::after(&error) {
                return Err(error.attach_printable(end));
            }
            debug!(
                node = %self.node,
                request = self.request,
                error = %format_args!("{error:#}"),
                "a request that failed on the way is sent again"
            );
            let next = wait_to_send_again(
                subscription,
                &sent,
                self.class,
                &mut backoff,
                options,
                self.ended(),
            )
            .await;
            if let NextSend::Ended(end) = next {
                return Err(error.attach_printable(end));
            }
        }
    }

    /// Resolves with what ends the retries once it happens: this node's transport stopping, the
    /// caller's stop, the member leaving, for a request that requires it live, or the end of the
    /// run the request is addressed to.
    async fn ended(&self) -> RetryEnd {
        let shutdown = self.transport.inner.shutdown_token();
        let caller_stopped = async {
            match self.caller_stop {
                Some(stop) => stop.cancelled().await,
                None => std::future::pending::<()>().await,
            }
        };
        let member_left = async {
            if self.requires_live_target {
                self.transport.target_left(self.node).await;
            } else {
                std::future::pending::<()>().await;
            }
        };
        let run_ended = async {
            match self.run {
                Some(epoch) => self.transport.peer_run_ended(self.node, epoch).await,
                None => std::future::pending::<()>().await,
            }
        };
        nervix_primitives::select! {
            biased;
            _ = shutdown.cancelled() => RetryEnd::TransportStopped,
            () = caller_stopped => RetryEnd::CallerStopped,
            () = member_left => RetryEnd::MemberLeft,
            () = run_ended => RetryEnd::RunEnded,
        }
    }
}

/// What a wait between two sends of a retried request came to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NextSend {
    /// The request is sent again now.
    Now,
    /// The retries end, for this reason, without sending the request again.
    Ended(RetryEnd),
}

/// What ended a wait between two sends of a retried request.
enum Woken {
    /// The link changed: read it again.
    LinkChanged,
    /// The pause before the next send passed.
    Due,
}

/// Waits until a request that failed after the link `sent` was read should be sent again: at once
/// when a connection of `class` was established since, once one is while none can carry the
/// request, and otherwise after the next pause of `backoff` while the link stays. `ended` resolves
/// with what ends the retries; when it comes first, the wait comes to [`NextSend::Ended`] with it.
pub(crate) async fn wait_to_send_again(
    subscription: &mut watch::Receiver<MemberLink>,
    sent: &MemberLink,
    class: PoolClass,
    backoff: &mut RetryBackoff,
    options: &TransportOptions,
    ended: impl Future<Output = RetryEnd>,
) -> NextSend {
    let mut ended = std::pin::pin!(ended);
    let mut due = None;
    loop {
        nervix_primitives::task::consume_budget().await;
        let current = *subscription.borrow_and_update();
        if !current.is_usable(class) {
            // No connection can carry the request: it waits for one with no timer armed.
            due = None;
        } else if current.established_since(sent, class) {
            // A connection came after the request was sent: it goes at once, and the pauses
            // start again from the first delay.
            backoff.reset();
            return NextSend::Now;
        } else if due.is_none() {
            // The connection that carried the failure is still there: the request waits out the
            // next pause while that link stays.
            let resend_at = Instant::now()
                .checked_add(backoff.next_pause(options))
                .assured("a validated retry pause fits the monotonic clock");
            due = Some(resend_at);
        }
        let pause = async {
            match due {
                Some(resend_at) => {
                    nervix_primitives::declare_timer!(
                        retry,
                        "Waits before a request that failed on the way over a link that stays is \
                         sent again",
                        setting = "interconnect-reconnect-backoff, \
                                   interconnect-max-reconnect-backoff, \
                                   interconnect-reconnect-jitter-permille" => sleep_until(resend_at)
                    )
                    .await;
                }
                None => std::future::pending::<()>().await,
            }
        };
        let woken = nervix_primitives::select! {
            biased;
            end = &mut ended => return NextSend::Ended(end),
            changed = subscription.changed() => {
                if changed.is_err() {
                    return NextSend::Ended(RetryEnd::TransportStopped);
                }
                Woken::LinkChanged
            }
            () = pause => Woken::Due,
        };
        if let Woken::Due = woken {
            return NextSend::Now;
        }
    }
}

#[cfg(all(test, not(any(feature = "shuttle", feature = "turmoil"))))]
#[path = "retry_tests.rs"]
mod tests;
