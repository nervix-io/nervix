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

use std::{num::NonZeroUsize, time::Duration};

use async_nats::{
    Client as NatsClient, Message as NatsMessage, StatusCode, Subject, Subscriber,
    jetstream::{
        AckKind,
        consumer::{Config as ConsumerConfig, PullConsumer, pull::BatchConfig},
    },
};
use error_stack::{Report, ResultExt as _};
use futures_util::StreamExt as _;
use nervix_connector::{
    ConfiguredDeadline, IngestorBatch, IngestorBatchRequest, IngestorReadCancellation,
};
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

/// The inbox one instance's pull requests deliver to: how many messages the driver's subscription
/// to it holds before the instance reads them.
///
/// It holds every delivery one read of the host may take, its delivery window, and a pull request
/// asks for no more than it holds, so the driver, which drops what does not fit a subscription,
/// drops no delivery. A status that ends a request early takes the place of a delivery that never
/// came, so it fits too.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct NatsPullInbox {
    capacity: NonZeroUsize,
}

impl NatsPullInbox {
    /// The inbox of an instance whose reads take at most `window` deliveries: it holds all of them,
    /// as far as a subscription of the driver can hold.
    pub(super) fn for_window(window: NonZeroUsize) -> Self {
        Self {
            capacity: window.min(DRIVER_SUBSCRIPTION_CAPACITY_MAX),
        }
    }

    /// The messages the driver's subscription to the inbox holds.
    pub(super) fn capacity(self) -> NonZeroUsize {
        self.capacity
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
}

impl NatsPullLimits {
    /// The limits of a pull into `inbox` from a consumer configured as `config`. JetStream reads a
    /// nonpositive `MaxRequestBatch` and a zero `MaxRequestExpires` as no limit.
    pub(super) fn of(inbox: NatsPullInbox, config: &ConsumerConfig) -> Self {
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
        }
    }

    /// The deliveries one pull request asks for when the host can take `wanted` of them.
    pub(super) fn batch_of(self, wanted: NonZeroUsize) -> NonZeroUsize {
        let held = wanted.min(self.inbox.capacity());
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
        Self::Refused(status)
    }
}

/// What one wait on the pull's inbox ended with.
enum PullReceipt {
    /// A delivery of the consumer, as the client received it.
    Delivery(NatsMessage),
    /// The pull request ended without the deliveries it asked for, so the next one asks again.
    Ended,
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
    deliveries: Subscriber,
    /// Receives a signal when the client loses its connection to the server, and ends once the
    /// client's connection task has ended.
    connection_lost: mpsc::Receiver<()>,
    /// The server's refusal of a pull request, an acknowledgement or the inbox subscription, each
    /// of which it states only in a notice of its own: a refused pull brings no delivery, and a
    /// refused acknowledgement gets no answer.
    refusals: NatsRefusalWatch,
    limits: NatsPullLimits,
    /// The deliveries the outstanding pull request may still bring, zero when none is outstanding.
    outstanding: usize,
    /// A failure found while gathering a batch that already held deliveries, returned by the next
    /// read once those deliveries have reached the host.
    failure: Option<Report<NatsStreamIngestorError>>,
}

impl NatsStreamPull {
    pub(super) fn new(
        client: NatsClient,
        consumer: PullConsumer,
        deliveries: Subscriber,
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
            outstanding: 0,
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
        while gathered.len() < wanted.get() && self.outstanding > 0 {
            nervix_primitives::task::consume_budget().await;
            if cancellation.is_cancelled() {
                return Ok(IngestorBatch::Interrupted { gathered });
            }
            let next = cancellation
                .unless_cancelled(timeout_at(deadline, self.next_receipt()))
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
        if self.outstanding > 0 {
            return Ok(());
        }
        let request = BatchConfig {
            batch: wanted.get(),
            expires: self.limits.expires,
            ..BatchConfig::default()
        };
        self.consumer
            .request_batch(request, self.inbox.clone())
            .await
            .map_err(|source| Report::new(source).change_context(NatsStreamIngestorError::Pull))?;
        self.outstanding = wanted.get();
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
                    self.outstanding = 0;
                    return Err(Self::refused(refusal));
                }
                _ = self.connection_lost.recv() => None,
            };
            // The client ends a subscription's stream only when its connection task ended, which
            // a lost connection the client did not restore does.
            let Some(message) = received else {
                return Err(Report::new(NatsStreamIngestorError::ConnectionLost));
            };
            match PullStatus::of(&message) {
                PullStatus::Delivery => {
                    let Some(remaining) = self.outstanding.checked_sub(1) else {
                        return Err(Report::new(NatsStreamIngestorError::UnrequestedDelivery));
                    };
                    self.outstanding = remaining;
                    return Ok(PullReceipt::Delivery(message));
                }
                PullStatus::Ended => {
                    self.outstanding = 0;
                    return Ok(PullReceipt::Ended);
                }
                PullStatus::Heartbeat => {}
                PullStatus::Refused(status) => {
                    self.outstanding = 0;
                    let refusal = NatsPullRefusal {
                        status: status.as_u16(),
                        description: message.description,
                    };
                    return Err(Report::new(NatsStreamIngestorError::PullRefused {
                        refusal,
                    }));
                }
            }
        }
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
        let answered = nervix_primitives::select! {
            biased;
            answered = self.client.request(position.acknowledgement_subject(), AckKind::Ack.into()) => answered,
            refusal = self.refusals.next() => return Err(Self::refused(refusal)),
        };
        answered.map_err(|source| {
            Report::new(source).change_context(NatsStreamIngestorError::Acknowledge)
        })?;
        Ok(())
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
        let answered = nervix_primitives::select! {
            biased;
            answered = self.client.request(
                position.acknowledgement_subject(),
                AckKind::Nak(None).into(),
            ) => answered,
            refusal = self.refusals.next() => return Err(Self::refused(refusal)),
        };
        answered.map_err(|source| {
            Report::new(source).change_context(NatsStreamIngestorError::NegativelyAcknowledge)
        })?;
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
        if self.outstanding == 0 {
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
        match timeout(deadline.bound(), release).await {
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
        deliveries: &mut Subscriber,
    ) -> NatsStreamIngestorResult<()> {
        deliveries
            .drain()
            .await
            .change_context(NatsStreamIngestorError::DrainInbox)?;
        while let Some(message) = deliveries.next().await {
            nervix_primitives::task::consume_budget().await;
            if PullStatus::of(&message) != PullStatus::Delivery {
                continue;
            }
            let Some(reply) = message.reply else {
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
    use meticulous::{OptionExt as _, ResultExt as _};

    use super::*;

    /// The window of 64 deliveries the checks' host reads with.
    const WINDOW: NonZeroUsize = match NonZeroUsize::new(64) {
        Some(window) => window,
        None => panic!("a window of 64 is positive"),
    };

    fn limits(max_batch: i64, max_expires: Duration) -> NatsPullLimits {
        NatsPullLimits::of(
            NatsPullInbox::for_window(WINDOW),
            &ConsumerConfig {
                max_batch,
                max_expires,
                ..ConsumerConfig::default()
            },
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
        assert_eq!(NatsPullInbox::for_window(WINDOW).capacity(), WINDOW);
        assert_eq!(
            NatsPullInbox::for_window(NonZeroUsize::MIN).capacity(),
            NonZeroUsize::MIN,
            "a sequential instance's inbox holds the one delivery its pull asks for"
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
        let unlimited = NatsPullLimits::of(inbox, &ConsumerConfig::default());
        let below = NonZeroUsize::new(3).assured("a fixed window of 3 is positive");
        assert_eq!(unlimited.batch_of(WINDOW), inbox.capacity());
        assert_eq!(unlimited.batch_of(below), below);
        let generous = NatsPullLimits::of(
            inbox,
            &ConsumerConfig {
                max_batch: 32,
                ..ConsumerConfig::default()
            },
        );
        assert_eq!(
            generous.batch_of(WINDOW),
            inbox.capacity(),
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
