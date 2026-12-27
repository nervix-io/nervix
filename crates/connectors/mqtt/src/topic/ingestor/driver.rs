//! The task that drives one MQTT ingestor connection.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** One connection's event loop, a publish handoff for each active read, bounded
//!   publish admission, the confirmation of writes and the report of how the connection ended.
//! - **Depends on.** The ingestor's typed errors and positions, the MQTT driver's event loop,
//!   requests and events, and the boundary's task, channel, watch and timer primitives.
//! - **Must not know.** The host, its batches, acknowledgement trees, metrics or delivery decisions.
//!
//! The event loop writes pings and requested acknowledgements even while there is no read.
//! A read posts its interest in one publish. If cancellation races with that publish, the next
//! read takes the same reply. A new publish requires a new request, which the ingestor posts only
//! after taking the preceding reply. The MQTT driver holds the unread stream between requests.

#![cfg_attr(
    nervix_lint,
    nervix::input(plans, reason = "connector host supplies validated plans")
)]
#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{
    future::Future,
    num::{NonZeroU32, NonZeroU64},
    time::Duration,
};

use arch_into::ArchInto as _;
use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_primitives::{
    sync::{
        mpsc::{self, error::TrySendError},
        watch,
    },
    task::AbortOnDropHandle,
    time::{Instant, timeout, timeout_at},
};
use nervix_recovery::Discarded as _;
use rumqttc::{
    AckMode, AsyncClient, ClientError, ConnectionError, Event, EventLoop, Incoming, ManualAck,
    Outgoing, Publish, PublishPoll, QoS,
};

use super::{
    GatherPublishOutcome, MqttTopicIngestorError, MqttTopicIngestorPosition,
    MqttTopicIngestorResult, PublishRead, PublishReadOutcome, acknowledgement,
};

/// The one reply an active read requested from its connection.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "a read takes its one reply before the driver can admit the next publish"
    )
)]
const READ_REPLY_CAPACITY: usize = 1;

/// The events one connection yields: the client's event loop, and a fake event loop in the checks
/// of how the driver meets the ingestor's reads and acknowledgements.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "the driver polls its connection for every packet the connection carries"
    )
)]
pub(super) trait ConnectionEvents: Send + 'static {
    /// Drives protocol traffic and takes a publish only when a read is waiting for it.
    fn next_event(
        &mut self,
        allow_publish: bool,
        interest_changed: impl Future<Output = ()> + Send,
    ) -> impl Future<Output = Result<PublishPoll, ConnectionError>> + Send;
}

impl ConnectionEvents for EventLoop {
    async fn next_event(
        &mut self,
        allow_publish: bool,
        interest_changed: impl Future<Output = ()> + Send,
    ) -> Result<PublishPoll, ConnectionError> {
        self.poll_with_publish_control(allow_publish, interest_changed)
            .await
    }
}

/// Fallback bound for waiting on `UNSUBACK` while draining a live MQTT subscription before
/// suspending when the broker disabled keep-alive.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "fallback bound when keep-alive is zero so an unresponsive broker never stalls \
                  suspension indefinitely"
    )
)]
const DEFAULT_UNSUBSCRIBE_DRAIN_BUDGET: Duration = Duration::from_secs(5);

/// Where an ingestor requests the acknowledgement of a publish: the client, which queues it for the
/// event loop to write, and a fake client in the checks.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "an ingestor requests the acknowledgement of every publish the host accepted"
    )
)]
pub(super) trait AcknowledgementRequests: Send + Sync + 'static {
    /// Queues a prepared acknowledgement without retaining its publish's bytes.
    fn request(
        &self,
        acknowledgement: &ManualAck,
    ) -> impl Future<Output = Result<(), ClientError>> + Send;

    /// Queues an `UNSUBSCRIBE` for `filter` so the broker stops routing new publishes to this
    /// connection and confirms with `UNSUBACK`.
    fn unsubscribe(&self, _filter: &str) -> impl Future<Output = Result<(), ClientError>> + Send {
        async { Ok(()) }
    }
}

impl AcknowledgementRequests for AsyncClient {
    async fn request(&self, acknowledgement: &ManualAck) -> Result<(), ClientError> {
        self.manual_ack(acknowledgement.clone()).await
    }

    async fn unsubscribe(&self, filter: &str) -> Result<(), ClientError> {
        AsyncClient::unsubscribe(self, filter).await
    }
}

/// What the driver retains after classifying one decoded publish.
pub(super) enum IngestorPacket {
    Message(Publish),
    Oversized(Option<ManualAck>),
    Unsubscribed,
}

impl IngestorPacket {
    /// Admits `publish` when its complete packet holds at most `admission` bytes, and otherwise
    /// keeps only the acknowledgement its quality of service needs under `mode`.
    pub(super) fn classify(mut publish: Publish, mode: AckMode, admission: NonZeroU32) -> Self {
        let packet_bytes: u64 = publish.size().arch_into();
        if packet_bytes > u64::from(admission.get()) {
            let acknowledgement = match mode {
                AckMode::Automatic => None,
                AckMode::Manual => acknowledgement(&publish),
            };
            return Self::Oversized(acknowledgement);
        }
        // The decoder slices a shared frame allocation. Independent admitted bytes prevent a
        // small topic or payload from pinning an oversized neighbouring packet's allocation.
        publish.topic = publish.topic.to_vec().into();
        publish.payload = publish.payload.to_vec().into();
        if let Some(properties) = publish.properties.as_mut()
            && let Some(data) = properties.correlation_data.as_mut()
        {
            *data = data.to_vec().into();
        }
        Self::Message(publish)
    }
}

/// The original physical bound of a discard acknowledgement, retained across read cancellation.
#[derive(Clone, Copy)]
struct AcknowledgementDeadline {
    at: Instant,
    keep_alive: Duration,
}

/// One discard's progress. The connection changes each state before yielding after queue admission
/// or write confirmation, so cancelling a read never queues its acknowledgement twice.
#[derive(Clone)]
enum PendingOversized {
    Deferred(Option<ManualAck>),
    Unrequested {
        acknowledgement: ManualAck,
        deadline: Option<AcknowledgementDeadline>,
    },
    Requested {
        target: u64,
        deadline: Option<AcknowledgementDeadline>,
    },
}

impl PendingOversized {
    fn start(acknowledgement: ManualAck, keep_alive: Option<Duration>) -> Self {
        let deadline = keep_alive.map(|keep_alive| AcknowledgementDeadline {
            at: Instant::now()
                .checked_add(keep_alive)
                .assured("MQTT's sixteen-bit keep-alive seconds fit the monotonic clock range"),
            keep_alive,
        });
        Self::Unrequested {
            acknowledgement,
            deadline,
        }
    }
}

/// What a connection's driver is doing, as the ingestor that owns the connection observes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DriverActivity {
    /// The event loop can read the stream and write to it.
    Polling,
    /// A publish is next on the stream. The driver can still write and needs a read request
    /// before it can reach any further broker packets, including a pending SUBACK.
    PublishWaiting,
    /// The connection ended, and the driver's report says how.
    Ended,
}

/// What a connection's driver publishes to the ingestor that owns the connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct DriverProgress {
    /// How many acknowledgements the event loop has written to the connection.
    written: u64,
    activity: DriverActivity,
    /// Whether the broker granted the subscription the connection delivers under.
    granted: bool,
}

/// The subscription a connection's driver starts with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SubscriptionGrant {
    /// The broker granted it before the driver started.
    Held,
    /// Its SUBSCRIBE at this quality of service is queued, and the driver reads the answer.
    Requested(QoS),
}

/// One read's interest. The next read reuses the same sequence if cancellation interrupts this
/// one before it takes its reply. A completed read consumes the reply and advances the sequence.
struct ReadInterest<'a>(&'a watch::Sender<Option<NonZeroU64>>);

impl<'a> ReadInterest<'a> {
    fn open(sender: &'a watch::Sender<Option<NonZeroU64>>, sequence: NonZeroU64) -> Self {
        sender.send_replace(Some(sequence));
        Self(sender)
    }
}

impl Drop for ReadInterest<'_> {
    fn drop(&mut self) {
        self.0.send_replace(None);
    }
}

/// The task that owns one connection's event loop.
struct ConnectionDriver<E> {
    events: E,
    replies: mpsc::Sender<IngestorPacket>,
    interest: watch::Receiver<Option<NonZeroU64>>,
    last_reply: Option<NonZeroU64>,
    acknowledgement: AckMode,
    /// The largest complete publish the client's configuration admits.
    admission: NonZeroU32,
    grant: SubscriptionGrant,
    progress: watch::Sender<DriverProgress>,
}

impl<E: ConnectionEvents> ConnectionDriver<E> {
    /// Polls the connection until it ends, and returns how it ended.
    async fn run(mut self) -> Report<MqttTopicIngestorError> {
        loop {
            nervix_primitives::task::consume_budget().await;
            let requested = (*self.interest.borrow_and_update())
                .filter(|&sequence| Some(sequence) != self.last_reply);
            let interest = &mut self.interest;
            let event = self
                .events
                .next_event(requested.is_some(), async {
                    interest.changed().await.discarded(
                        "the ingestor owns the interest sender and aborts the driver when it \
                         closes",
                    );
                })
                .await;
            let event = match event {
                Ok(PublishPoll::Event(event)) => event,
                Ok(PublishPoll::PublishWaiting) => {
                    self.progress.send_modify(|progress| {
                        progress.activity = DriverActivity::PublishWaiting;
                    });
                    continue;
                }
                Ok(PublishPoll::InterestChanged) => continue,
                Err(error) => return self.end(MqttTopicIngestorError::lost_connection(error)),
            };
            match event {
                Event::Incoming(Incoming::Publish(publish)) => {
                    let sequence = requested
                        .assured("the event loop yields publishes only for an active request");
                    let packet =
                        IngestorPacket::classify(publish, self.acknowledgement, self.admission);
                    let sent = self.replies.try_send(packet);
                    if matches!(sent, Err(TrySendError::Closed(_))) {
                        return self.end(Report::new(MqttTopicIngestorError::Disconnected));
                    }
                    sent.assured("a read takes its reply before requesting another");
                    self.last_reply = Some(sequence);
                    self.progress.send_if_modified(|progress| {
                        if progress.activity == DriverActivity::PublishWaiting {
                            progress.activity = DriverActivity::Polling;
                            true
                        } else {
                            false
                        }
                    });
                }
                Event::Outgoing(Outgoing::PubAck(_) | Outgoing::PubRec(_)) => {
                    self.progress.send_modify(|progress| {
                        progress.written = progress.written.checked_add(1).assured(
                            "a connection cannot write 2^64 acknowledgements in the lifetime of a \
                             node",
                        );
                    });
                }
                Event::Incoming(Incoming::SubAck(suback)) => {
                    let SubscriptionGrant::Requested(qos) = self.grant else {
                        continue;
                    };
                    if let Err(refusal) = MqttTopicIngestorError::subscription_answer(suback, qos) {
                        return self.end(refusal);
                    }
                    self.grant = SubscriptionGrant::Held;
                    self.progress
                        .send_modify(|progress| progress.granted = true);
                }
                Event::Incoming(Incoming::UnsubAck(_)) => {
                    if self
                        .replies
                        .send(IngestorPacket::Unsubscribed)
                        .await
                        .is_err()
                    {
                        return self.end(Report::new(MqttTopicIngestorError::Disconnected));
                    }
                }
                Event::Incoming(_) | Event::Outgoing(_) | Event::Auth(_) => {}
            }
        }
    }

    /// Publishes that the connection ended, before the driver returns `report`.
    fn end(&self, report: Report<MqttTopicIngestorError>) -> Report<MqttTopicIngestorError> {
        self.progress
            .send_modify(|progress| progress.activity = DriverActivity::Ended);
        report
    }
}

/// One ingestor connection, its read handoff and the client for writing acknowledgements.
/// Dropping the connection aborts the driver and closes the broker connection.
pub(super) struct MqttConnection<R = AsyncClient> {
    requests: R,
    replies: mpsc::Receiver<IngestorPacket>,
    interest: watch::Sender<Option<NonZeroU64>>,
    sequence: NonZeroU64,
    pending_oversized: Option<PendingOversized>,
    progress: watch::Receiver<DriverProgress>,
    /// The driver task, until the ingestor took the report of how the connection ended.
    driver: Option<AbortOnDropHandle<Report<MqttTopicIngestorError>>>,
    /// How many acknowledgements the ingestor requested on this connection.
    requested: u64,
    /// The keep-alive the connection keeps to, which bounds every acknowledgement, unless the
    /// broker disabled it.
    keep_alive: Option<Duration>,
}

impl<R: AcknowledgementRequests> MqttConnection<R> {
    /// Starts the driver with the current subscription grant, acknowledgement policy, negotiated
    /// keep-alive and local admission bound.
    pub(super) fn start<E: ConnectionEvents>(
        requests: R,
        events: E,
        acknowledgement: AckMode,
        keep_alive: Option<Duration>,
        admission: NonZeroU32,
        grant: SubscriptionGrant,
    ) -> Self {
        // This slot is reserved by an active read for its one reply.
        let (replies, incoming) = mpsc::channel(READ_REPLY_CAPACITY);
        let (interest, requested) = watch::channel(None);
        let (progress, observed) = watch::channel(DriverProgress {
            written: 0,
            activity: DriverActivity::Polling,
            granted: grant == SubscriptionGrant::Held,
        });
        let driver = ConnectionDriver {
            events,
            replies,
            interest: requested,
            last_reply: None,
            acknowledgement,
            admission,
            grant,
            progress,
        };
        let driver = AbortOnDropHandle::new(nervix_primitives::task::spawn(driver.run()));
        Self {
            requests,
            replies: incoming,
            interest,
            sequence: NonZeroU64::MIN,
            pending_oversized: None,
            progress: observed,
            driver: Some(driver),
            requested: 0,
            keep_alive,
        }
    }

    /// Whether the connection ended, so that nothing it delivered can be acknowledged on it.
    pub(super) fn has_ended(&self) -> bool {
        self.progress.borrow().activity == DriverActivity::Ended
    }

    /// Whether the broker granted the subscription the connection delivers under.
    pub(super) fn subscription_granted(&self) -> bool {
        self.progress.borrow().granted
    }

    /// Waits until the broker granted the requested subscription or the ingestor must read before
    /// the driver can poll for the answer. A refusal fails once the ingestor has nothing the
    /// session delivered left to read; until then the read that takes the last of it reports it.
    pub(super) async fn subscription_answered(&mut self) -> MqttTopicIngestorResult<()> {
        let ended = {
            let answered = self
                .progress
                .wait_for(|progress| {
                    progress.granted || progress.activity != DriverActivity::Polling
                })
                .await;
            match answered {
                Ok(progress) => !progress.granted && progress.activity == DriverActivity::Ended,
                // The driver drops its end only once it ended.
                Err(_) => true,
            }
        };
        if ended && self.replies.is_empty() {
            return Err(self.ended().await);
        }
        Ok(())
    }

    /// Requests the acknowledgement of every publish of `positions` that asks for one, and returns
    /// once the event loop has written every acknowledgement requested on the connection.
    ///
    /// It fails if the connection ends, or if the negotiated keep-alive interval passes without
    /// the writes. A paused read does not prevent the event loop from writing.
    pub(super) async fn acknowledge(
        &mut self,
        positions: &[MqttTopicIngestorPosition],
    ) -> MqttTopicIngestorResult<()> {
        let Some(keep_alive) = self.keep_alive else {
            return self.write_acknowledgements(positions).await;
        };
        let acknowledged = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            timeout(keep_alive, self.write_acknowledgements(positions))
        )
        .await;
        let Ok(acknowledged) = acknowledged else {
            return Err(Report::new(
                MqttTopicIngestorError::AcknowledgementDeadline { keep_alive },
            ));
        };
        acknowledged
    }

    /// Requests the acknowledgement of every publish of `positions` that asks for one, and waits
    /// until the event loop has written every acknowledgement requested on the connection.
    async fn write_acknowledgements(
        &mut self,
        positions: &[MqttTopicIngestorPosition],
    ) -> MqttTopicIngestorResult<()> {
        for position in positions {
            nervix_primitives::task::consume_budget().await;
            let Some(acknowledgement) = acknowledgement(position.publish()) else {
                continue;
            };
            self.enqueue(&acknowledgement).await?;
        }
        self.write_wait(self.requested).await
    }

    /// Waits for the requested writes or returns how the connection ended.
    async fn write_wait(&mut self, requested: u64) -> MqttTopicIngestorResult<()> {
        let written = self
            .progress
            .wait_for(|progress| {
                progress.written >= requested || progress.activity == DriverActivity::Ended
            })
            .await
            .is_ok_and(|progress| progress.written >= requested);
        if written {
            return Ok(());
        }
        Err(self.unwritten().await)
    }

    /// Advances the shared acknowledgement count in the same poll that admits the request.
    async fn enqueue(&mut self, acknowledgement: &ManualAck) -> MqttTopicIngestorResult<u64> {
        let requested = self
            .requested
            .checked_add(1)
            .assured("a connection cannot request 2^64 acknowledgements in the lifetime of a node");
        let requests = &self.requests;
        let progress = &mut self.progress;
        let accepted = nervix_primitives::select! {
            biased;
            result = requests.request(acknowledgement) => match result {
                Ok(()) => true,
                Err(ClientError::RequestChannelDisconnected(_)) => false,
                Err(error) => return Err(
                    Report::new(error).change_context(MqttTopicIngestorError::Acknowledge)
                ),
            },
            _ = progress.wait_for(|progress| progress.activity == DriverActivity::Ended) => false,
        };
        if !accepted {
            return Err(self.unwritten().await);
        }
        self.requested = requested;
        Ok(requested)
    }

    /// Completes the retained discard, using the same queue, write confirmation and deadline as
    /// ordinary acknowledgements. Only the state lives across a cancelled read, never its bytes.
    async fn finish_oversized(&mut self) -> MqttTopicIngestorResult<PublishReadOutcome> {
        loop {
            let pending = self
                .pending_oversized
                .clone()
                .verified("a discard is installed before its acknowledgement is driven");
            match pending {
                PendingOversized::Deferred(acknowledgement) => {
                    let Some(acknowledgement) = acknowledgement else {
                        self.pending_oversized = None;
                        return Ok(PublishReadOutcome::Oversized);
                    };
                    self.pending_oversized =
                        Some(PendingOversized::start(acknowledgement, self.keep_alive));
                }
                PendingOversized::Unrequested {
                    acknowledgement,
                    deadline,
                } => {
                    let enqueue = self.enqueue(&acknowledgement);
                    let target = match deadline {
                        Some(deadline) => match nervix_primitives::declare_timer!(
                            deadline,
                            "Bounds the wait by the operation's deadline",
                            timeout_at(deadline.at, enqueue)
                        )
                        .await
                        {
                            Ok(queued) => queued?,
                            Err(_) => {
                                return Err(Report::new(
                                    MqttTopicIngestorError::AcknowledgementDeadline {
                                        keep_alive: deadline.keep_alive,
                                    },
                                ));
                            }
                        },
                        None => enqueue.await?,
                    };
                    self.pending_oversized = Some(PendingOversized::Requested { target, deadline });
                }
                PendingOversized::Requested { target, deadline } => {
                    let wait = self.write_wait(target);
                    let written = match deadline {
                        Some(deadline) => match nervix_primitives::declare_timer!(
                            deadline,
                            "Bounds the wait by the operation's deadline",
                            timeout_at(deadline.at, wait)
                        )
                        .await
                        {
                            Ok(written) => written,
                            Err(_) => {
                                return Err(Report::new(
                                    MqttTopicIngestorError::AcknowledgementDeadline {
                                        keep_alive: deadline.keep_alive,
                                    },
                                ));
                            }
                        },
                        None => wait.await,
                    };
                    written?;
                    self.pending_oversized = None;
                    return Ok(PublishReadOutcome::Oversized);
                }
            }
        }
    }

    /// The connection failed before writing the requested acknowledgements.
    async fn unwritten(&mut self) -> Report<MqttTopicIngestorError> {
        self.ended()
            .await
            .change_context(MqttTopicIngestorError::Acknowledge)
    }

    /// How the connection ended, which the driver reports once.
    async fn ended(&mut self) -> Report<MqttTopicIngestorError> {
        let Some(driver) = self.driver.as_mut() else {
            return Report::new(MqttTopicIngestorError::Disconnected);
        };
        let ended = driver.await;
        self.driver = None;
        match ended {
            Ok(report) => report,
            Err(failure) => Report::new(failure).change_context(MqttTopicIngestorError::Driver),
        }
    }

    /// Unsubscribes `filter` on the live connection and collects every publish that arrived before
    /// the broker's `UNSUBACK`, leaving the connection open so callers can still acknowledge those
    /// publishes before disconnecting.
    pub(super) async fn unsubscribe_and_drain(&mut self, filter: &str) -> Vec<Publish> {
        let budget = match self.keep_alive {
            Some(keep_alive) => keep_alive.min(DEFAULT_UNSUBSCRIBE_DRAIN_BUDGET),
            None => DEFAULT_UNSUBSCRIBE_DRAIN_BUDGET,
        };
        let Some(deadline) = Instant::now().checked_add(budget) else {
            return Vec::new();
        };
        let requested = nervix_primitives::declare_timer!(
            deadline,
            "Bounds queuing an MQTT UNSUBSCRIBE before suspending",
            timeout_at(deadline, self.requests.unsubscribe(filter))
        )
        .await;
        if !matches!(requested, Ok(Ok(()))) {
            return Vec::new();
        }
        let mut drained = Vec::new();
        loop {
            nervix_primitives::task::consume_budget().await;
            if self.pending_oversized.is_some() {
                let finished = nervix_primitives::declare_timer!(
                    deadline,
                    "Bounds settling an oversized publish while draining an MQTT unsubscribe",
                    timeout_at(deadline, self.finish_oversized())
                )
                .await;
                if !matches!(finished, Ok(Ok(_))) {
                    break;
                }
                continue;
            }
            let packet = nervix_primitives::declare_timer!(
                deadline,
                "Bounds draining publishes ahead of MQTT UNSUBACK",
                timeout_at(deadline, self.take_packet())
            )
            .await;
            match packet {
                Ok(Ok(IngestorPacket::Message(publish))) => drained.push(publish),
                Ok(Ok(IngestorPacket::Oversized(acknowledgement))) => {
                    self.pending_oversized = Some(PendingOversized::Deferred(acknowledgement));
                }
                Ok(Ok(IngestorPacket::Unsubscribed)) | Ok(Err(_)) | Err(_) => break,
            }
        }
        drained
    }

    /// Takes the next classified outcome without advancing a discard's acknowledgement.
    async fn take_packet(&mut self) -> MqttTopicIngestorResult<IngestorPacket> {
        let reply = {
            let _interest = ReadInterest::open(&self.interest, self.sequence);
            self.replies.recv().await
        };
        let Some(packet) = reply else {
            return Err(self.ended().await);
        };
        self.sequence = self
            .sequence
            .checked_add(1)
            .assured("a connection cannot read 2^64 publishes in the lifetime of a node");
        Ok(packet)
    }
}

impl<R: AcknowledgementRequests> PublishRead for MqttConnection<R> {
    async fn next_publish(&mut self) -> MqttTopicIngestorResult<PublishReadOutcome> {
        if self.pending_oversized.is_some() {
            return self.finish_oversized().await;
        }
        match self.take_packet().await? {
            IngestorPacket::Message(publish) => Ok(PublishReadOutcome::Message(Box::new(publish))),
            IngestorPacket::Oversized(acknowledgement) => {
                self.pending_oversized = Some(PendingOversized::Deferred(acknowledgement));
                self.finish_oversized().await
            }
            IngestorPacket::Unsubscribed => Err(Report::new(MqttTopicIngestorError::Disconnected)),
        }
    }

    async fn gather_publish(&mut self) -> MqttTopicIngestorResult<GatherPublishOutcome> {
        match self.take_packet().await? {
            IngestorPacket::Message(publish) => {
                Ok(GatherPublishOutcome::Message(Box::new(publish)))
            }
            IngestorPacket::Oversized(acknowledgement) => {
                // Return the ordinary prefix before requesting this ACK: MQTT requires ACKs in
                // receive order. Its physical deadline starts when the following read begins it.
                self.pending_oversized = Some(PendingOversized::Deferred(acknowledgement));
                Ok(GatherPublishOutcome::Boundary)
            }
            IngestorPacket::Unsubscribed => Err(Report::new(MqttTopicIngestorError::Disconnected)),
        }
    }
}

#[cfg(test)]
#[path = "driver_tests.rs"]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "driver_shuttle_tests.rs"]
mod shuttle_tests;
