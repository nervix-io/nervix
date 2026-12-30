//! The pull a NATS STREAM ingestor instance reads its durable consumer's deliveries through.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** One instance's connection, the inbox its pull requests deliver to and how much it
//!   holds, the pull request outstanding on it within that capacity and the consumer's
//!   `MaxRequestBatch` and `MaxRequestExpires`, gathering a
//!   requested batch with its physical deadline and cancellation handover, a transport failure
//!   deferred until every gathered delivery has reached the host, the acknowledgement and negative
//!   acknowledgement of a delivery as requests the server answers, the end of a wait on the
//!   server's refusal of a step, and returning what is in transit when the instance lets its pull
//!   go, within the client's `timeout_ms` or until its connection is lost.
//! - **Depends on.** The connector contract's read and deadline types, the stream ingestor's
//!   messages, positions and errors, the crate's reading of its server's refusals, the recovery
//!   classes, `error-stack`, the primitives boundary's clock and channels, and the `async-nats`
//!   core client, pull consumer and acknowledgement encoding.
//! - **Must not know.** Graphs, acknowledgement trees, placement, or Plexus Models.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns one instance's pull of its durable consumer")
)]

use std::{
    num::{NonZeroU64, NonZeroUsize},
    time::Duration,
};

use async_nats::{
    BoundedDelivery, Client as NatsClient, Message as NatsMessage, OversizedDelivery, StatusCode,
    Subject, Subscriber,
    jetstream::{
        AckKind,
        consumer::{Config as ConsumerConfig, PullConsumer, pull::BatchConfig},
        message::Info,
    },
};
use error_stack::{Report, ResultExt as _};
use futures_util::StreamExt as _;
use meticulous::OptionExt as _;
use nervix_connector::{
    ConfiguredDeadline, IngestorBatch, IngestorBatchRequest, IngestorError,
    IngestorReadCancellation,
};
use nervix_models::ConnectorKind;
use nervix_primitives::{
    sync::mpsc,
    time::{Instant, timeout, timeout_at},
};
use nervix_recovery::Reported as _;

use super::ingestor::{
    NatsPullRefusal, NatsStreamIngestorError, NatsStreamIngestorMessage,
    NatsStreamIngestorPosition, NatsStreamIngestorResult,
};
use crate::answer::{NatsAnswer, NatsRefusalWatch};

/// The most messages one subscription of the driver holds: async-nats keeps each subscription's
/// messages in a Tokio channel, whose capacity Tokio's semaphore bounds.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "async-nats keeps each subscription in a Tokio channel, which refuses a capacity \
                  above Tokio's Semaphore::MAX_PERMITS, usize::MAX >> 3"
    )
)]
const DRIVER_SUBSCRIPTION_CAPACITY_MAX: NonZeroUsize = match NonZeroUsize::new(usize::MAX >> 3) {
    Some(capacity) => capacity,
    None => panic!("usize::MAX >> 3 is positive on every target"),
};

/// JetStream can send one completion status after the final delivery. The prior request's
/// status can still be at the front of the inbox when the next request brings its deliveries.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "one completion status from each of two consecutive pulls"
    )
)]
const COMPLETION_SLOTS: usize = 2;

/// The deliveries that fit in the driver's largest inbox after reserving its completion slots.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the driver's subscription capacity minus the two JetStream completion slots"
    )
)]
const MAX_PULL_DELIVERIES: NonZeroUsize =
    match NonZeroUsize::new(DRIVER_SUBSCRIPTION_CAPACITY_MAX.get() - COMPLETION_SLOTS) {
        Some(deliveries) => deliveries,
        None => panic!("the driver has room beyond the two completion statuses"),
    };

/// The inbox one instance's pull requests deliver to: how many messages the driver's subscription
/// to it holds before the instance reads them.
///
/// It holds every delivery one read of the host may take, its delivery window, and a pull request
/// asks for no more than it holds, so the driver, which drops what does not fit a subscription,
/// drops no delivery. A status that ends a request early takes the place of a delivery that never
/// came, so it fits too.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct NatsPullInbox {
    deliveries: NonZeroUsize,
}

impl NatsPullInbox {
    /// The inbox of an instance whose reads take at most `window` deliveries: it holds all of them,
    /// as far as a subscription of the driver can hold.
    pub(super) fn for_window(window: NonZeroUsize) -> Self {
        Self {
            deliveries: window.min(MAX_PULL_DELIVERIES),
        }
    }

    /// The messages the driver's subscription to the inbox holds.
    pub(super) fn capacity(self) -> NonZeroUsize {
        self.deliveries
            .checked_add(COMPLETION_SLOTS)
            .assured("the delivery limit leaves room for the two completion statuses")
    }
}

/// What one pull request may ask for: as many deliveries as the instance's inbox holds, and what the
/// consumer an instance pulls from allows, as its operator configured it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct NatsPullLimits {
    /// The inbox the deliveries arrive in, which no pull request asks beyond.
    inbox: NatsPullInbox,
    /// The most deliveries one pull request may ask for, where the consumer sets a
    /// `MaxRequestBatch`.
    batch: Option<NonZeroUsize>,
    /// The longest a pull request may wait for deliveries, where the consumer sets a
    /// `MaxRequestExpires`. A pull request waits without expiry otherwise.
    expires: Option<Duration>,
    bytes: NonZeroUsize,
}

impl NatsPullLimits {
    /// The limits of a pull into `inbox` from a consumer configured as `config`. JetStream reads a
    /// nonpositive `MaxRequestBatch` and a zero `MaxRequestExpires` as no limit.
    pub(super) fn of(inbox: NatsPullInbox, config: &ConsumerConfig, bytes: NonZeroUsize) -> Self {
        let batch = match usize::try_from(config.max_batch) {
            Ok(batch) => NonZeroUsize::new(batch),
            // A negative limit is JetStream's spelling of no limit, and one beyond the address
            // space limits nothing a request can ask for.
            Err(_) => None,
        };
        let expires = if config.max_expires.is_zero() {
            None
        } else {
            Some(config.max_expires)
        };
        Self {
            inbox,
            batch,
            expires,
            bytes,
        }
    }

    /// The deliveries one pull request asks for when the host can take `wanted` of them.
    pub(super) fn batch_of(self, wanted: NonZeroUsize) -> NonZeroUsize {
        let held = wanted.min(self.inbox.deliveries);
        match self.batch {
            Some(limit) => held.min(limit),
            None => held,
        }
    }
}

/// What a message on the pull's inbox is.
#[derive(Debug, PartialEq, Eq)]
enum PullStatus {
    /// A delivery of the consumer.
    Delivery,
    /// The server ended the pull request: it expired, or it found nothing to deliver at once. A
    /// new pull request asks again.
    Ended,
    /// An idle heartbeat, which says only that the pull request is still waiting.
    Heartbeat,
    /// The next delivery exceeds the amount of the request's byte budget that remains.
    OutOfBytes,
    /// The requested delivery count arrived and the server reports the unused byte budget.
    Completed,
    /// The server refused the pull request with this status, or ended it in a way a new pull
    /// request on the same connection does not repair, such as a deleted consumer or a leadership
    /// change.
    Refused(StatusCode),
}

impl PullStatus {
    fn of(message: &NatsMessage) -> Self {
        let Some(status) = message.status else {
            return Self::Delivery;
        };
        if status == StatusCode::OK {
            return Self::Delivery;
        }
        if status == StatusCode::IDLE_HEARTBEAT {
            return Self::Heartbeat;
        }
        if status == StatusCode::TIMEOUT || status == StatusCode::NOT_FOUND {
            return Self::Ended;
        }
        if status == StatusCode::REQUEST_TERMINATED {
            match message.description.as_deref() {
                Some("Message Size Exceeds MaxBytes") => return Self::OutOfBytes,
                Some("Batch Completed") => return Self::Completed,
                _ => {}
            }
        }
        Self::Refused(status)
    }
}

/// What one wait on the pull's inbox ended with.
enum PullReceipt {
    /// A delivery of the consumer, as the client received it.
    Delivery(NatsMessage),
    /// The pull request ended without the deliveries it asked for, so the next one asks again.
    Ended,
    Oversized(OversizedDelivery),
}

#[derive(Clone, Copy)]
enum PullState {
    Idle,
    Batch {
        messages: NonZeroUsize,
        bytes: NonZeroUsize,
    },
    CheckNext,
    Checking,
}

impl PullState {
    fn is_waiting(self) -> bool {
        matches!(self, Self::Batch { .. } | Self::Checking)
    }
}

/// One instance's pull of its durable consumer: the connection it pulls on, the consumer, the
/// inbox every pull request delivers to, and how many deliveries the pull request outstanding on
/// that inbox may still bring.
///
/// At most one pull request is outstanding, and a new one is sent only once the previous one has
/// brought everything it asked for or ended, so the instance never holds more deliveries ahead of
/// the host than one request asks for.
pub(super) struct NatsStreamPull {
    client: NatsClient,
    consumer: PullConsumer,
    inbox: Subject,
    deliveries: Subscriber<BoundedDelivery>,
    /// Receives a signal when the client loses its connection to the server, and ends once the
    /// client's connection task has ended.
    connection_lost: mpsc::Receiver<()>,
    /// The server's refusal of a pull request, an acknowledgement or the inbox subscription, each
    /// of which it states only in a notice of its own: a refused pull brings no delivery, and a
    /// refused acknowledgement gets no answer.
    refusals: NatsRefusalWatch,
    limits: NatsPullLimits,
    state: PullState,
    /// A failure found while gathering a batch that already held deliveries, returned by the next
    /// read once those deliveries have reached the host.
    failure: Option<Report<NatsStreamIngestorError>>,
}

impl NatsStreamPull {
    pub(super) fn new(
        client: NatsClient,
        consumer: PullConsumer,
        deliveries: Subscriber<BoundedDelivery>,
        inbox: Subject,
        connection_lost: mpsc::Receiver<()>,
        refusals: NatsRefusalWatch,
        limits: NatsPullLimits,
    ) -> Self {
        Self {
            client,
            consumer,
            inbox,
            deliveries,
            connection_lost,
            refusals,
            limits,
            state: PullState::Idle,
            failure: None,
        }
    }

    #[cfg_attr(
        nervix_lint,
        nervix::dispatch(reason = "polls the connector-owned inbox subscription at its driver \
                                   boundary; the pull owns the batch, deadline and cancellation \
                                   handover")
    )]
    pub(super) async fn read(
        &mut self,
        request: IngestorBatchRequest,
        cancellation: &IngestorReadCancellation,
    ) -> NatsStreamIngestorResult<IngestorBatch<NatsStreamIngestorMessage>> {
        if let Some(failure) = self.failure.take() {
            return Err(failure);
        }
        let wanted = self.limits.batch_of(request.max_messages);
        // The batch grows with what arrives: a statement's window bounds it, and reserving that
        // window up front would allocate for deliveries that may never come.
        let mut gathered = Vec::new();
        loop {
            nervix_primitives::task::consume_budget().await;
            self.request_deliveries(wanted).await?;
            let Some(receipt) = cancellation.unless_cancelled(self.next_receipt()).await else {
                return Ok(IngestorBatch::Interrupted { gathered });
            };
            match receipt? {
                PullReceipt::Delivery(message) => {
                    gathered.push(NatsStreamIngestorMessage::delivered(message)?);
                    break;
                }
                PullReceipt::Ended => {}
                PullReceipt::Oversized(delivery) => return self.skip(delivery).await,
            }
        }
        if cancellation.is_cancelled() {
            return Ok(IngestorBatch::Interrupted { gathered });
        }
        let Some(batch_timeout) = request.batch_timeout else {
            return Ok(IngestorBatch::Messages(gathered));
        };
        let Some(deadline) = Instant::now().checked_add(batch_timeout) else {
            self.failure = Some(Report::new(NatsStreamIngestorError::BatchDeadline));
            return Ok(IngestorBatch::Messages(gathered));
        };
        // A batch gathers only what the pull request that brought its first delivery still brings,
        // so the instance never asks for more than one request ahead of the host.
        while gathered.len() < wanted.get() && self.state.is_waiting() {
            nervix_primitives::task::consume_budget().await;
            if cancellation.is_cancelled() {
                return Ok(IngestorBatch::Interrupted { gathered });
            }
            let next = cancellation
                .unless_cancelled(nervix_primitives::declare_timer!(
                    cadence,
                    "Batch gather window",
                    timeout_at(deadline, self.next_receipt())
                ))
                .await;
            let Some(received) = next else {
                return Ok(IngestorBatch::Interrupted { gathered });
            };
            let Ok(receipt) = received else {
                break;
            };
            let message = match receipt {
                Ok(PullReceipt::Delivery(message)) => message,
                Ok(PullReceipt::Ended) => break,
                Ok(PullReceipt::Oversized(_)) => {
                    self.failure = Some(Report::new(NatsStreamIngestorError::UnrequestedDelivery));
                    break;
                }
                Err(failure) => {
                    self.failure = Some(failure);
                    break;
                }
            };
            match NatsStreamIngestorMessage::delivered(message) {
                Ok(delivered) => gathered.push(delivered),
                Err(failure) => {
                    self.failure = Some(failure);
                    break;
                }
            }
        }
        Ok(IngestorBatch::Messages(gathered))
    }

    /// Sends a pull request for `wanted` deliveries unless one is still outstanding.
    async fn request_deliveries(&mut self, wanted: NonZeroUsize) -> NatsStreamIngestorResult<()> {
        let (request, next) = match self.state {
            PullState::Idle => (
                BatchConfig {
                    batch: wanted.get(),
                    expires: self.limits.expires,
                    max_bytes: self.limits.bytes.get(),
                    ..BatchConfig::default()
                },
                PullState::Batch {
                    messages: wanted,
                    bytes: self.limits.bytes,
                },
            ),
            PullState::CheckNext => (
                BatchConfig {
                    batch: 1,
                    no_wait: true,
                    ..BatchConfig::default()
                },
                PullState::Checking,
            ),
            PullState::Batch { .. } | PullState::Checking => return Ok(()),
        };
        nervix_primitives::declare_timer!(
            outside,
            "JetStream holds its pull server-side until it fills or the request expires",
            self.consumer.request_batch(request, self.inbox.clone())
        )
        .await
        .map_err(|source| Report::new(source).change_context(NatsStreamIngestorError::Pull))?;
        self.state = next;
        Ok(())
    }

    /// Waits for what the inbox carries next that the read acts on, for the connection to end, or
    /// for the server's refusal of a step of the pull.
    ///
    /// A delivery the client already received is taken before a lost connection or a refusal ends
    /// the pull, so neither discards what reached the client before it.
    async fn next_receipt(&mut self) -> NatsStreamIngestorResult<PullReceipt> {
        loop {
            nervix_primitives::task::consume_budget().await;
            let received = nervix_primitives::select! {
                biased;
                message = self.deliveries.next() => message,
                refusal = self.refusals.next() => {
                    self.state = PullState::Idle;
                    return Err(Self::refused(refusal));
                }
                _ = self.connection_lost.recv() => None,
            };
            // The client ends a subscription's stream only when its connection task ended, which
            // a lost connection the client did not restore does.
            let Some(received) = received else {
                return Err(Report::new(NatsStreamIngestorError::ConnectionLost));
            };
            let message = match received {
                BoundedDelivery::Message(message) => message,
                BoundedDelivery::Oversized(delivery) => {
                    self.take_delivery(delivery.length)?;
                    return Ok(PullReceipt::Oversized(delivery));
                }
            };
            match PullStatus::of(&message) {
                PullStatus::Delivery => {
                    self.take_delivery(message.length)?;
                    return Ok(PullReceipt::Delivery(message));
                }
                PullStatus::Ended => {
                    self.state = PullState::Idle;
                    return Ok(PullReceipt::Ended);
                }
                PullStatus::OutOfBytes if matches!(self.state, PullState::Batch { .. }) => {
                    self.state = PullState::CheckNext;
                    return Ok(PullReceipt::Ended);
                }
                PullStatus::Heartbeat | PullStatus::Completed => {}
                PullStatus::OutOfBytes => {
                    return Err(
                        self.refused_pull(StatusCode::REQUEST_TERMINATED, message.description)
                    );
                }
                PullStatus::Refused(status) => {
                    return Err(self.refused_pull(status, message.description));
                }
            }
        }
    }

    fn refused_pull(
        &mut self,
        status: StatusCode,
        description: Option<String>,
    ) -> Report<NatsStreamIngestorError> {
        self.state = PullState::Idle;
        Report::new(NatsStreamIngestorError::PullRefused {
            refusal: NatsPullRefusal {
                status: status.as_u16(),
                description,
            },
        })
    }

    /// A pull finishes at either limit. JetStream sends no completion status on an exact byte fit.
    fn take_delivery(&mut self, received: usize) -> NatsStreamIngestorResult<()> {
        match self.state {
            PullState::Batch { messages, bytes } => {
                let Some(remaining) = bytes.get().checked_sub(received) else {
                    return Err(Report::new(NatsStreamIngestorError::PullBudgetExceeded {
                        received,
                        remaining: bytes.get(),
                    }));
                };
                let messages = messages
                    .get()
                    .checked_sub(1)
                    .assured("a pull awaiting a delivery has at least one remaining");
                self.state = match (NonZeroUsize::new(messages), NonZeroUsize::new(remaining)) {
                    (Some(messages), Some(bytes)) => PullState::Batch { messages, bytes },
                    _ => PullState::Idle,
                };
            }
            PullState::Checking => self.state = PullState::Idle,
            PullState::Idle | PullState::CheckNext => {
                return Err(Report::new(NatsStreamIngestorError::UnrequestedDelivery));
            }
        }
        Ok(())
    }

    /// The driver already started discarding this body. The host sees one permanent rejection
    /// once JetStream confirms that this delivery will no longer be redelivered.
    async fn skip(
        &mut self,
        delivery: OversizedDelivery,
    ) -> NatsStreamIngestorResult<IngestorBatch<NatsStreamIngestorMessage>> {
        let info = Info::from_reply(delivery.reply.as_str())
            .map_err(|source| Report::new(NatsStreamIngestorError::OversizedAddress { source }))?;
        let Some(sequence) = NonZeroU64::new(info.stream_sequence) else {
            return Err(Report::new(NatsStreamIngestorError::OversizedSequence));
        };
        self.settle(
            delivery.reply,
            AckKind::Term,
            NatsStreamIngestorError::TerminateOversizedDelivery,
        )
        .await?;
        let rejection = Report::new(NatsStreamIngestorError::OversizedDelivery {
            sequence,
            bytes: delivery.length,
            limit: delivery.limit,
        })
        .change_context(IngestorError::Oversized {
            connector: ConnectorKind::Nats.keyword(),
        });
        Ok(IngestorBatch::OversizedRejection(rejection))
    }

    /// Acknowledges the delivery at `position` and returns once the server answered.
    ///
    /// The acknowledgement is the client's `AckKind` encoding sent as a request, which fails when
    /// nothing answers it. The client's `double_ack` would count any reply as the answer, the
    /// server's no-responders status included, so it could return without the confirmation the
    /// consumer recorded the acknowledgement.
    pub(super) async fn acknowledge(
        &mut self,
        position: &NatsStreamIngestorPosition,
    ) -> NatsStreamIngestorResult<()> {
        self.settle(
            position.acknowledgement_subject(),
            AckKind::Ack,
            NatsStreamIngestorError::Acknowledge,
        )
        .await
    }

    /// The failure of a step the server refused in `refusal`.
    fn refused(refusal: NatsAnswer) -> Report<NatsStreamIngestorError> {
        Report::new(refusal).change_context(NatsStreamIngestorError::Refused)
    }

    /// Negatively acknowledges the delivery at `position`, so the consumer delivers it again at
    /// once, and returns once the server answered, as [`Self::acknowledge`] does.
    pub(super) async fn reject(
        &mut self,
        position: &NatsStreamIngestorPosition,
    ) -> NatsStreamIngestorResult<()> {
        self.settle(
            position.acknowledgement_subject(),
            AckKind::Nak(None),
            NatsStreamIngestorError::NegativelyAcknowledge,
        )
        .await
    }

    /// Returns `positions` to the consumer unconsumed for a `RATE LIMIT … PAUSE` stop.
    ///
    /// If a pull request is still outstanding on the current inbox, replaces the inbox first and
    /// drains the old inbox so the server delivers nothing into this client during the pause wait,
    /// then negatively acknowledges both any in-transit deliveries from the retired inbox and
    /// every position in `positions`, answering once the server answered each `-NAK`.
    pub(super) async fn return_positions(
        &mut self,
        positions: &[NatsStreamIngestorPosition],
        deadline: Option<ConfiguredDeadline>,
    ) -> NatsStreamIngestorResult<()> {
        let in_transit = if self.state.is_waiting() {
            self.retire_open_pull(deadline).await?
        } else {
            self.state = PullState::Idle;
            Vec::new()
        };
        for reply in in_transit {
            nervix_primitives::task::consume_budget().await;
            self.settle(
                reply,
                AckKind::Nak(None),
                NatsStreamIngestorError::NegativelyAcknowledge,
            )
            .await?;
        }
        for position in positions {
            nervix_primitives::task::consume_budget().await;
            self.settle(
                position.acknowledgement_subject(),
                AckKind::Nak(None),
                NatsStreamIngestorError::NegativelyAcknowledge,
            )
            .await?;
        }
        Ok(())
    }

    /// Replaces the pull's inbox subscription with a fresh one, drains the retired inbox so no
    /// delivery from the prior pull arrives during a pause, and returns the acknowledgement
    /// subjects of any deliveries that had already reached the client before drain completed.
    async fn retire_open_pull(
        &mut self,
        deadline: Option<ConfiguredDeadline>,
    ) -> NatsStreamIngestorResult<Vec<Subject>> {
        let fresh_inbox = Subject::from(self.client.new_inbox());
        let fresh_deliveries = self
            .client
            .subscribe_with_jetstream_delivery_limit(fresh_inbox.clone(), self.limits.bytes)
            .await
            .map_err(|source| {
                Report::new(source).change_context(NatsStreamIngestorError::Release)
            })?;
        self.inbox = fresh_inbox;
        let mut old_deliveries = std::mem::replace(&mut self.deliveries, fresh_deliveries);
        self.state = PullState::Idle;

        let drain = async {
            nervix_primitives::select! {
                biased;
                result = Self::collect_in_transit(&mut old_deliveries) => result,
                refusal = self.refusals.next() => Err(Self::refused(refusal)),
                _ = self.connection_lost.recv() => {
                    Err(Report::new(NatsStreamIngestorError::ConnectionLost))
                }
            }
        };
        let Some(deadline) = deadline else {
            return drain.await;
        };
        match nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            timeout(deadline.bound(), drain)
        )
        .await
        {
            Ok(result) => result,
            Err(_) => {
                let elapsed = deadline.elapsed("retiring the NATS JetStream pull for a pause");
                Err(Report::new(elapsed).change_context(NatsStreamIngestorError::Release))
            }
        }
    }

    /// Unsubscribes and drains `deliveries`, returning the acknowledgement subject of every
    /// delivery the driver had already placed in the inbox before unsubscription completed.
    async fn collect_in_transit(
        deliveries: &mut Subscriber<BoundedDelivery>,
    ) -> NatsStreamIngestorResult<Vec<Subject>> {
        deliveries
            .drain()
            .await
            .change_context(NatsStreamIngestorError::DrainInbox)?;
        let mut replies = Vec::new();
        while let Some(delivery) = deliveries.next().await {
            nervix_primitives::task::consume_budget().await;
            let reply = match delivery {
                BoundedDelivery::Message(message)
                    if PullStatus::of(&message) == PullStatus::Delivery =>
                {
                    message.reply
                }
                BoundedDelivery::Message(_) => None,
                BoundedDelivery::Oversized(delivery) => Some(delivery.reply),
            };
            if let Some(reply) = reply {
                replies.push(reply);
            }
        }
        Ok(replies)
    }

    async fn settle(
        &mut self,
        reply: Subject,
        acknowledgement: AckKind,
        failure: NatsStreamIngestorError,
    ) -> NatsStreamIngestorResult<()> {
        let answered = nervix_primitives::select! {
            biased;
            answered = self.client.request(reply, acknowledgement.into()) => answered,
            refusal = self.refusals.next() => return Err(Self::refused(refusal)),
        };
        answered.change_context(failure)?;
        Ok(())
    }

    /// Releases an outstanding pull when the instance suspends or closes.
    ///
    /// The original connection's loss ends every wait, even during driver reconnect. An operator
    /// who sets a timeout gives the entire release one budget. A delivery the server did not
    /// receive a negative acknowledgement for remains eligible for redelivery at its `AckWait`
    /// within the consumer's delivery and the stream's retention limits.
    pub(super) async fn release(
        mut self,
        deadline: Option<ConfiguredDeadline>,
    ) -> NatsStreamIngestorResult<()> {
        if !self.state.is_waiting() {
            return Ok(());
        }

        let release = async {
            nervix_primitives::select! {
                biased;
                result = Self::return_received(&self.client, &mut self.deliveries) => result,
                _ = self.connection_lost.recv() => {
                    Err(Report::new(NatsStreamIngestorError::ConnectionLost))
                }
            }
        };
        let Some(deadline) = deadline else {
            return release.await;
        };
        match nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            timeout(deadline.bound(), release)
        )
        .await
        {
            Ok(result) => result,
            Err(_) => {
                let elapsed = deadline.elapsed("releasing the NATS JetStream pull");
                Err(Report::new(elapsed).change_context(NatsStreamIngestorError::Release))
            }
        }
    }

    /// Queues unsubscription, returns deliveries the driver handed to the inbox, and flushes the
    /// resulting writes to the socket. A received `-NAK` makes a delivery eligible immediately.
    async fn return_received(
        client: &NatsClient,
        deliveries: &mut Subscriber<BoundedDelivery>,
    ) -> NatsStreamIngestorResult<()> {
        deliveries
            .drain()
            .await
            .change_context(NatsStreamIngestorError::DrainInbox)?;
        while let Some(delivery) = deliveries.next().await {
            nervix_primitives::task::consume_budget().await;
            let reply = match delivery {
                BoundedDelivery::Message(message)
                    if PullStatus::of(&message) == PullStatus::Delivery =>
                {
                    message.reply
                }
                BoundedDelivery::Message(_) => None,
                BoundedDelivery::Oversized(delivery) => Some(delivery.reply),
            };
            let Some(reply) = reply else {
                continue;
            };
            client
                .publish(reply, AckKind::Nak(None).into())
                .await
                .change_context(NatsStreamIngestorError::NegativelyAcknowledge)
                .reported("returning a received NATS JetStream delivery to its consumer");
        }
        client
            .flush()
            .await
            .change_context(NatsStreamIngestorError::FlushRelease)
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use async_nats::Subject;
    use bytes::Bytes;
    use meticulous::ResultExt as _;

    use super::*;

    /// The window of 64 deliveries the checks' host reads with.
    const WINDOW: NonZeroUsize = match NonZeroUsize::new(64) {
        Some(window) => window,
        None => panic!("a window of 64 is positive"),
    };
    const BYTES: NonZeroUsize = WINDOW;

    fn limits(max_batch: i64, max_expires: Duration) -> NatsPullLimits {
        NatsPullLimits::of(
            NatsPullInbox::for_window(WINDOW),
            &ConsumerConfig {
                max_batch,
                max_expires,
                ..ConsumerConfig::default()
            },
            BYTES,
        )
    }

    #[test]
    fn a_consumer_without_request_limits_lets_a_pull_ask_for_the_hosts_whole_window() {
        for unlimited in [limits(0, Duration::ZERO), limits(-1, Duration::ZERO)] {
            assert_eq!(unlimited.batch_of(WINDOW), WINDOW);
            assert_eq!(unlimited.expires, None);
        }
    }

    #[test]
    fn a_pull_asks_for_at_most_the_consumers_max_request_batch_and_waits_its_max_expires() {
        let limited = limits(8, Duration::from_secs(2));
        let below = NonZeroUsize::new(3).assured("a fixed window of 3 is positive");
        assert_eq!(limited.batch_of(WINDOW).get(), 8);
        assert_eq!(limited.batch_of(below), below);
        assert_eq!(limited.expires, Some(Duration::from_secs(2)));
    }

    #[test]
    fn an_inbox_holds_the_whole_window_as_far_as_a_driver_subscription_can() {
        assert_eq!(
            NatsPullInbox::for_window(WINDOW).capacity().get(),
            WINDOW.get() + COMPLETION_SLOTS,
        );
        assert_eq!(
            NatsPullInbox::for_window(NonZeroUsize::MIN)
                .capacity()
                .get(),
            1 + COMPLETION_SLOTS,
            "a sequential instance's inbox holds one delivery and the completion statuses"
        );
        assert_eq!(
            NatsPullInbox::for_window(NonZeroUsize::MAX).capacity(),
            DRIVER_SUBSCRIPTION_CAPACITY_MAX,
        );
    }

    #[test]
    fn a_pull_asks_for_no_more_deliveries_than_its_inbox_holds() {
        let inbox = NatsPullInbox::for_window(
            NonZeroUsize::new(8).assured("a fixed window of 8 is positive"),
        );
        let unlimited = NatsPullLimits::of(inbox, &ConsumerConfig::default(), BYTES);
        let below = NonZeroUsize::new(3).assured("a fixed window of 3 is positive");
        assert_eq!(unlimited.batch_of(WINDOW), inbox.deliveries);
        assert_eq!(unlimited.batch_of(below), below);
        let generous = NatsPullLimits::of(
            inbox,
            &ConsumerConfig {
                max_batch: 32,
                ..ConsumerConfig::default()
            },
            BYTES,
        );
        assert_eq!(
            generous.batch_of(WINDOW),
            inbox.deliveries,
            "a consumer that allows more than the inbox holds still gets a pull the inbox holds"
        );
    }

    fn message(status: Option<StatusCode>) -> NatsMessage {
        NatsMessage {
            subject: Subject::from("_INBOX.pull"),
            reply: None,
            payload: Bytes::new(),
            headers: None,
            status,
            description: None,
            length: 0,
        }
    }

    #[test]
    fn the_inbox_tells_a_delivery_from_the_pull_requests_statuses() {
        assert_eq!(PullStatus::of(&message(None)), PullStatus::Delivery);
        assert_eq!(
            PullStatus::of(&message(Some(StatusCode::OK))),
            PullStatus::Delivery
        );
        assert_eq!(
            PullStatus::of(&message(Some(StatusCode::IDLE_HEARTBEAT))),
            PullStatus::Heartbeat
        );
        assert_eq!(
            PullStatus::of(&message(Some(StatusCode::TIMEOUT))),
            PullStatus::Ended
        );
        assert_eq!(
            PullStatus::of(&message(Some(StatusCode::NOT_FOUND))),
            PullStatus::Ended
        );
        let bad_request =
            StatusCode::from_u16(400).assured("400 is a status code the protocol defines");
        for refused in [
            StatusCode::REQUEST_TERMINATED,
            StatusCode::NO_RESPONDERS,
            bad_request,
        ] {
            assert_eq!(
                PullStatus::of(&message(Some(refused))),
                PullStatus::Refused(refused)
            );
        }
    }

    #[test]
    fn a_delivery_is_acknowledged_on_the_subject_it_arrived_with() {
        let mut delivery = message(None);
        delivery.reply = Some(Subject::from("$JS.ACK.orders.nervix.1.7.3.0.0"));
        let delivered = NatsStreamIngestorMessage::delivered(delivery)
            .assured("a delivery with a reply subject can be acknowledged");
        assert_eq!(
            nervix_connector::IngestorMessage::position(&delivered)
                .acknowledgement_subject()
                .as_str(),
            "$JS.ACK.orders.nervix.1.7.3.0.0"
        );
        let Err(refused) = NatsStreamIngestorMessage::delivered(message(None)) else {
            panic!("a delivery without a reply subject cannot be acknowledged");
        };
        assert!(matches!(
            refused.current_context(),
            NatsStreamIngestorError::UnacknowledgeableDelivery
        ));
    }
}
