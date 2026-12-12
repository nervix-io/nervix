//! How an MQTT ingestor connection's driver meets the ingestor's reads and acknowledgements, explored
//! under Shuttle.
//!
//! Layer: test harness.
//! - **Owns.** Read interest and cancellation, packet order, acknowledgement writes during a
//!   pause or a connection ending, compact discard progress, and subscriptions whose answers
//!   follow publishes on the broker stream.
//! - **Depends on.** The connection and its driver, a fake event loop that writes the
//!   acknowledgements the ingestor requested ahead of what it reads, as the client's does, and the
//!   model harness's Shuttle runner.
//! - **Must not know.** The MQTT client, the broker's protocol, or the host that acknowledges.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{
    future::{Future, poll_fn},
    io,
    num::{NonZeroU32, NonZeroUsize},
    pin::pin,
    task::Poll,
    time::Duration,
};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector::{
    IngestorBatch, IngestorBatchRequest, IngestorMessage as _, IngestorReadCancellation,
};
use nervix_model_harness::shuttle::check_interleavings;
use nervix_models::{ClientConfigEntry, MqttClientConfig};
use nervix_primitives::{
    sync::{Arc, mpsc},
    task::JoinHandle,
};
use rumqttc::{
    AckMode, ClientError, ConnectionError, Event, Incoming, ManualAck, Outgoing, PubAck, Publish,
    PublishPoll, QoS, Request, SubAck, SubscribeReasonCode,
};

use super::{
    AcknowledgementRequests, ConnectionEvents, DriverActivity, MqttConnection, SubscriptionGrant,
};

/// The largest complete publish a client that leaves `max_packet_size` out admits, below the checks'
/// 20 KiB publishes, so those are discards.
fn default_admission() -> NonZeroU32 {
    let client = [ClientConfigEntry {
        key: "addr".to_string(),
        value: "mqtt://127.0.0.1:1883".to_string(),
    }];
    MqttClientConfig::parse(&client)
        .assured("an address alone is a valid MQTT client configuration")
        .max_packet_size()
}

use crate::topic::ingestor::{
    MqttTopicIngestor, MqttTopicIngestorError, MqttTopicIngestorPosition, PublishRead as _,
    PublishReadOutcome,
};

const CHECK_TASK_JOINS: &str =
    "a check task that panics fails the execution before its join returns";

/// A connection's event loop, which writes every acknowledgement the ingestor requested before it
/// reads what the broker delivered, as the client's event loop admits its requests ahead of the
/// network, and ends once the broker's end of the connection closes.
struct FakeEventLoop {
    requests: mpsc::UnboundedReceiver<u16>,
    deliveries: mpsc::UnboundedReceiver<Publish>,
    waiting: Option<Publish>,
    /// Every acknowledgement the loop wrote to the connection, in the order it wrote them.
    written: mpsc::UnboundedSender<u16>,
}

impl ConnectionEvents for FakeEventLoop {
    async fn next_event(
        &mut self,
        allow_publish: bool,
        interest_changed: impl Future<Output = ()> + Send,
    ) -> Result<PublishPoll, ConnectionError> {
        if allow_publish && let Some(publish) = self.waiting.take() {
            return Ok(PublishPoll::Event(Event::Incoming(Incoming::Publish(
                publish,
            ))));
        }
        nervix_primitives::select! {
            biased;
            () = interest_changed => Ok(PublishPoll::InterestChanged),
            requested = self.requests.recv() => {
                let packet_id = requested.ok_or_else(closed)?;
                self.written
                    .send(packet_id)
                    .assured("the check keeps the record of writes until it ends");
                Ok(PublishPoll::Event(Event::Outgoing(Outgoing::PubAck(packet_id))))
            }
            delivered = self.deliveries.recv(), if self.waiting.is_none() => {
                let publish = delivered.ok_or_else(closed)?;
                if allow_publish {
                    return Ok(PublishPoll::Event(Event::Incoming(Incoming::Publish(publish))));
                }
                self.waiting = Some(publish);
                Ok(PublishPoll::PublishWaiting)
            },
        }
    }
}

fn closed() -> ConnectionError {
    ConnectionError::Io(io::Error::new(
        io::ErrorKind::ConnectionReset,
        "the broker closed the connection",
    ))
}

/// A client that hands every requested acknowledgement to the fake event loop, and fails once the
/// loop is gone, as the client's request channel ends with its event loop.
struct FakeClient {
    requests: mpsc::UnboundedSender<u16>,
}

impl AcknowledgementRequests for FakeClient {
    async fn request(&self, acknowledgement: &ManualAck) -> Result<(), ClientError> {
        let packet_id = match acknowledgement {
            ManualAck::PubAck(ack) => ack.pkid,
            ManualAck::PubRec(rec) => rec.pkid,
        };
        self.requests.send(packet_id).map_err(|_| {
            ClientError::RequestChannelDisconnected(Box::new(Request::PubAck(PubAck::new(
                packet_id, None,
            ))))
        })
    }
}

/// A publish whose payload and packet identifier are both `id`.
fn publish(id: u8, qos: QoS) -> Publish {
    let mut publish = Publish::new("events", qos, vec![id], None);
    if qos != QoS::AtMostOnce {
        publish.pkid = u16::from(id);
    }
    publish
}

/// The id a check's publish carries as its one byte of payload.
fn id(publish: &Publish) -> u8 {
    let [id] = &publish.payload[..] else {
        panic!("a check's payload is the one byte of its publish's id");
    };
    *id
}

/// A connection over a fake event loop, the broker's end to deliver publishes through, and the
/// record of written acknowledgements.
fn connection() -> (
    MqttConnection<FakeClient>,
    mpsc::UnboundedSender<Publish>,
    mpsc::UnboundedReceiver<u16>,
) {
    let (requests, requested) = mpsc::unbounded_channel();
    let (deliveries, delivered) = mpsc::unbounded_channel();
    let (written, record) = mpsc::unbounded_channel();
    let events = FakeEventLoop {
        requests: requested,
        deliveries: delivered,
        waiting: None,
        written,
    };
    // The checks explore the driver's interleavings rather than its deadline, so the connection
    // keeps no keep-alive.
    let connection = MqttConnection::start(
        FakeClient { requests },
        events,
        AckMode::Manual,
        None,
        default_admission(),
        super::SubscriptionGrant::Held,
    );
    (connection, deliveries, record)
}

/// Delivers `publishes` one scheduling point apart, and returns the broker's end of the connection
/// so the connection stays open after the last.
fn deliver(
    deliveries: mpsc::UnboundedSender<Publish>,
    publishes: Vec<Publish>,
) -> JoinHandle<mpsc::UnboundedSender<Publish>> {
    nervix_primitives::task::spawn(async move {
        for publish in publishes {
            nervix_primitives::task::consume_budget().await;
            deliveries
                .send(publish)
                .assured("the fake event loop reads the connection until the check ends");
        }
        deliveries
    })
}

/// Every acknowledgement the loop has written so far.
fn written(record: &mut mpsc::UnboundedReceiver<u16>) -> Vec<u16> {
    let mut written = Vec::new();
    loop {
        let Ok(packet_id) = record.try_recv() else {
            return written;
        };
        written.push(packet_id);
    }
}

/// An ingestor reads three publishes and acknowledges them while the broker delivers two more.
fn an_acknowledgement_returns_once_the_loop_wrote_every_acknowledgement_it_requested() {
    shuttle::future::block_on(async {
        let (mut connection, deliveries, mut record) = connection();
        let mut publishes = Vec::new();
        for id in 1..=5 {
            publishes.push(publish(id, QoS::AtLeastOnce));
        }
        let broker = deliver(deliveries, publishes);

        let mut read = Vec::new();
        for _ in 0..3 {
            let publish = connection
                .next_publish()
                .await
                .assured("a connection the broker keeps open fails no read");
            let PublishReadOutcome::Message(publish) = publish else {
                panic!("the ordinary fixture yields an admitted publish");
            };
            let publish = *publish;
            read.push(MqttTopicIngestorPosition { publish });
        }
        connection
            .acknowledge(&read)
            .await
            .assured("a connection that keeps polling writes every acknowledgement");

        assert_eq!(
            written(&mut record),
            [1, 2, 3],
            "an acknowledgement returns only once the loop wrote every acknowledgement it \
             requested, and nothing more"
        );
        let mut ids = Vec::new();
        for position in &read {
            ids.push(id(position.publish()));
        }
        for _ in 0..2 {
            let publish = connection
                .next_publish()
                .await
                .assured("a connection the broker keeps open fails no read");
            let PublishReadOutcome::Message(publish) = publish else {
                panic!("the ordinary fixture yields an admitted publish");
            };
            let publish = *publish;
            ids.push(id(&publish));
        }
        assert_eq!(
            ids,
            [1, 2, 3, 4, 5],
            "every publish the broker delivered reaches the ingestor exactly once, in order"
        );
        drop(broker.await.assured(CHECK_TASK_JOINS));
    });
}

/// Hold a later publish at the driver while the first is acknowledged. Only a new read
/// admits the waiting publish.
fn an_acknowledgement_stays_writable_while_reads_are_paused() {
    shuttle::future::block_on(async {
        let (mut connection, deliveries, mut record) = connection();
        let broker = deliver(
            deliveries,
            vec![
                publish(1, QoS::AtLeastOnce),
                publish(2, QoS::AtMostOnce),
                publish(3, QoS::AtLeastOnce),
            ],
        );
        let first = connection
            .next_publish()
            .await
            .assured("the broker delivered a publish");
        let PublishReadOutcome::Message(first) = first else {
            panic!("the first publish fits");
        };
        connection
            .progress
            .wait_for(|progress| progress.activity == DriverActivity::PublishWaiting)
            .await
            .assured("the broker delivered the next publish while the read was paused");
        assert!(connection.replies.is_empty());
        connection
            .acknowledge(&[MqttTopicIngestorPosition { publish: *first }])
            .await
            .assured("the driver writes the acknowledgement during the pause");
        assert_eq!(written(&mut record), [1]);
        for expected in [2, 3] {
            let next = connection
                .next_publish()
                .await
                .assured("the next read resumes the stream");
            let PublishReadOutcome::Message(next) = next else {
                panic!("the following publishes fit");
            };
            assert_eq!(id(&next), expected);
        }
        drop(broker.await.assured(CHECK_TASK_JOINS));
    });
}

/// Cancel the active read while the broker is delivering its response. The read that resumes gets
/// the first publish exactly once, whether or not it was handed over during cancellation.
fn a_cancelled_demand_reuses_its_reply() {
    shuttle::future::block_on(async {
        let (mut connection, deliveries, _record) = connection();
        let first = {
            let mut read = pin!(connection.next_publish());
            // Drive the actual read once, while the broker has sent nothing.
            poll_fn(|cx| {
                assert!(read.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            let broker = deliver(
                deliveries,
                vec![publish(1, QoS::AtMostOnce), publish(2, QoS::AtMostOnce)],
            );
            nervix_primitives::task::consume_budget().await;
            broker
        };
        for expected in [1, 2] {
            let next = connection
                .next_publish()
                .await
                .assured("withdrawn demand keeps its publish");
            let PublishReadOutcome::Message(next) = next else {
                panic!("the small publishes fit");
            };
            assert_eq!(id(&next), expected);
        }
        drop(first.await.assured(CHECK_TASK_JOINS));
    });
}

/// Admitted publishes stay in stream order across an acknowledgement.
fn admitted_publishes_keep_order_while_the_first_acknowledgement_is_written() {
    shuttle::future::block_on(async {
        let (mut connection, deliveries, mut record) = connection();
        let mut publishes = vec![publish(1, QoS::AtLeastOnce)];
        for id in 2..=3 {
            publishes.push(publish(id, QoS::AtMostOnce));
        }
        let broker = deliver(deliveries, publishes);
        let mut read = Vec::new();
        for _ in 0..2 {
            let publish = connection
                .next_publish()
                .await
                .assured("a connection the broker keeps open fails no read");
            let PublishReadOutcome::Message(publish) = publish else {
                panic!("the ordinary fixture yields an admitted publish");
            };
            let publish = *publish;
            read.push(MqttTopicIngestorPosition { publish });
        }

        connection.acknowledge(&read).await.assured(
            "a driver whose held publish the ingestor made room for polls again and writes the \
             acknowledgement",
        );

        assert_eq!(
            written(&mut record),
            [1],
            "an acknowledgement returns only once the loop wrote the one acknowledgement it \
             requested"
        );
        let last = connection
            .next_publish()
            .await
            .assured("a connection the broker keeps open fails no read");
        let PublishReadOutcome::Message(last) = last else {
            panic!("the ordinary fixture yields an admitted publish");
        };
        let last = *last;
        let mut ids = Vec::new();
        for position in &read {
            ids.push(id(position.publish()));
        }
        ids.push(id(&last));
        assert_eq!(
            ids,
            [1, 2, 3],
            "every publish the broker delivered reaches the ingestor exactly once, in order"
        );
        drop(broker.await.assured(CHECK_TASK_JOINS));
    });
}

/// An ingestor acknowledges a publish while the broker closes the connection at any point.
fn an_acknowledgement_whose_connection_ends_fails_with_the_loss() {
    shuttle::future::block_on(async {
        let (mut connection, deliveries, mut record) = connection();
        let broker = deliver(deliveries, vec![publish(1, QoS::AtLeastOnce)]);
        let first = connection
            .next_publish()
            .await
            .assured("the broker delivered the publish before it closed the connection");
        let PublishReadOutcome::Message(first) = first else {
            panic!("the ordinary fixture yields an admitted publish");
        };
        let first = *first;
        // The broker's end closes once the delivery task returns it, at any point of the
        // acknowledgement.
        let closing = nervix_primitives::task::spawn(async move {
            drop(broker.await.assured(CHECK_TASK_JOINS));
        });

        let acknowledged = connection
            .acknowledge(&[MqttTopicIngestorPosition { publish: first }])
            .await;

        match acknowledged {
            Ok(()) => {
                assert_eq!(
                    written(&mut record),
                    [1],
                    "an acknowledgement that returned was written"
                );
                let Err(error) = connection.next_publish().await else {
                    panic!("a connection the broker closed delivers nothing more");
                };
                assert!(
                    matches!(error.current_context(), MqttTopicIngestorError::Receive),
                    "the read after the end reports the lost connection: {error:?}"
                );
            }
            Err(error) => {
                assert!(
                    matches!(error.current_context(), MqttTopicIngestorError::Acknowledge),
                    "an acknowledgement whose connection ended fails as an acknowledgement: \
                     {error:?}"
                );
                assert!(
                    error.frames().any(|frame| matches!(
                        frame.downcast_ref::<MqttTopicIngestorError>(),
                        Some(MqttTopicIngestorError::Receive)
                    )),
                    "the lost connection is the cause beneath the acknowledgement: {error:?}"
                );
                assert!(
                    written(&mut record).is_empty(),
                    "an acknowledgement that failed was not written"
                );
            }
        }
        closing.await.assured(CHECK_TASK_JOINS);
    });
}

/// An ordinary prefix is acknowledged before its intervening discard starts. Cancellation of
/// either read must preserve packet order, one discard ACK and one size outcome.
fn a_cancelled_discard_preserves_acknowledgement_and_batch_order() {
    shuttle::future::block_on(async {
        let (mut connection, deliveries, mut record) = connection();
        let mut oversized = publish(2, QoS::AtLeastOnce);
        oversized.payload = vec![2; 20_480].into();
        let broker = deliver(
            deliveries,
            vec![
                publish(1, QoS::AtLeastOnce),
                oversized,
                publish(3, QoS::AtLeastOnce),
            ],
        );
        let cancellation = Arc::new(IngestorReadCancellation::new());
        let host = nervix_primitives::task::spawn({
            let cancellation = Arc::clone(&cancellation);
            async move {
                cancellation.cancel();
            }
        });
        let request = IngestorBatchRequest {
            max_messages: NonZeroUsize::new(3)
                .assured("the batch can gather the ordinary neighbours"),
            batch_timeout: Some(Duration::from_secs(3_600)),
        };
        let first = MqttTopicIngestor::read_batch(&mut connection, request, &cancellation)
            .await
            .assured("the broker keeps the connection open");
        host.await.assured(CHECK_TASK_JOINS);
        let prefix = match first {
            IngestorBatch::Messages(messages)
            | IngestorBatch::Interrupted { gathered: messages } => messages,
            _ => panic!("the first packet is an ordinary publish"),
        };
        let prefix = if prefix.is_empty() {
            match MqttTopicIngestor::read_batch(
                &mut connection,
                request,
                &IngestorReadCancellation::new(),
            )
            .await
            .assured("the uncancelled read takes the prefix")
            {
                IngestorBatch::Messages(messages) => messages,
                _ => panic!("the uncancelled batch ends at the discard"),
            }
        } else {
            prefix
        };
        assert_eq!(prefix.len(), 1);
        assert_eq!(prefix[0].payload(), &[1]);
        let positions = prefix
            .iter()
            .map(|message| message.position().clone())
            .collect::<Vec<_>>();
        connection
            .acknowledge(&positions)
            .await
            .assured("both queued acknowledgements can be written");

        let single = IngestorBatchRequest {
            max_messages: NonZeroUsize::MIN,
            batch_timeout: None,
        };
        let discard_cancellation = Arc::new(IngestorReadCancellation::new());
        let host = nervix_primitives::task::spawn({
            let cancellation = Arc::clone(&discard_cancellation);
            async move {
                cancellation.cancel();
            }
        });
        let size = MqttTopicIngestor::read_batch(&mut connection, single, &discard_cancellation)
            .await
            .assured("a discard read survives cancellation");
        host.await.assured(CHECK_TASK_JOINS);
        let size = match size {
            IngestorBatch::Interrupted { gathered } => {
                assert!(gathered.is_empty());
                MqttTopicIngestor::read_batch(
                    &mut connection,
                    single,
                    &IngestorReadCancellation::new(),
                )
                .await
                .assured("the next read completes the retained discard")
            }
            size => size,
        };
        assert!(matches!(size, IngestorBatch::Oversized { payloads } if payloads.get() == 1));
        let mut writes = written(&mut record);
        assert_eq!(
            writes,
            [1, 2],
            "the ordinary prefix is acknowledged before the discard, which is counted only after \
             its ACK is written"
        );
        let next = MqttTopicIngestor::read_batch(
            &mut connection,
            single,
            &IngestorReadCancellation::new(),
        )
        .await
        .assured("the following publish is retained");
        let IngestorBatch::Messages(messages) = next else {
            panic!("the discard notification is delivered once");
        };
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].payload(), &[3]);
        connection
            .acknowledge(&[messages[0].position().clone()])
            .await
            .assured("the following publish is acknowledged");
        writes.extend(written(&mut record));
        assert_eq!(writes, [1, 2, 3]);
        drop(broker.await.assured(CHECK_TASK_JOINS));
    });
}

/// A kept session's connection, whose broker answers the SUBSCRIBE queued before the driver started
/// in the same ordered stream as its publishes, and ends once the broker's end closes. It writes
/// every acknowledgement the ingestor requested before it reads what the broker sent, as the
/// client's event loop does.
struct KeptSessionEventLoop {
    requests: mpsc::UnboundedReceiver<u16>,
    incoming: mpsc::UnboundedReceiver<Incoming>,
    waiting: Option<Publish>,
}

impl ConnectionEvents for KeptSessionEventLoop {
    async fn next_event(
        &mut self,
        allow_publish: bool,
        interest_changed: impl Future<Output = ()> + Send,
    ) -> Result<PublishPoll, ConnectionError> {
        if allow_publish && let Some(publish) = self.waiting.take() {
            return Ok(PublishPoll::Event(Event::Incoming(Incoming::Publish(
                publish,
            ))));
        }
        nervix_primitives::select! {
            biased;
            () = interest_changed => Ok(PublishPoll::InterestChanged),
            requested = self.requests.recv() => {
                let packet_id = requested.ok_or_else(closed)?;
                Ok(PublishPoll::Event(Event::Outgoing(Outgoing::PubAck(packet_id))))
            },
            received = self.incoming.recv(), if self.waiting.is_none() => {
                let incoming = received.ok_or_else(closed)?;
                match incoming {
                    Incoming::Publish(publish) if !allow_publish => {
                        self.waiting = Some(publish);
                        Ok(PublishPoll::PublishWaiting)
                    }
                    incoming => Ok(PublishPoll::Event(Event::Incoming(incoming))),
                }
            },
        }
    }
}

/// The answer to the one-filter SUBSCRIBE, granting QoS 1 or refusing it.
fn subscription_answer(granted: bool) -> Incoming {
    let reason = if granted {
        SubscribeReasonCode::Success(QoS::AtLeastOnce)
    } else {
        SubscribeReasonCode::NotAuthorized
    };
    Incoming::SubAck(SubAck {
        pkid: 1,
        return_codes: vec![reason],
        properties: None,
    })
}

/// A kept session whose QoS 1 SUBSCRIBE waits for its answer, and the broker's end of it.
fn kept_session() -> (MqttConnection<FakeClient>, mpsc::UnboundedSender<Incoming>) {
    let (requests, requested) = mpsc::unbounded_channel();
    let (broker, incoming) = mpsc::unbounded_channel();
    let connection = MqttConnection::start(
        FakeClient { requests },
        KeptSessionEventLoop {
            requests: requested,
            incoming,
            waiting: None,
        },
        AckMode::Manual,
        None,
        default_admission(),
        SubscriptionGrant::Requested(QoS::AtLeastOnce),
    );
    (connection, broker)
}

/// Sends `incoming` one scheduling point apart, and returns the broker's end so the connection
/// stays open after the last.
fn send(
    broker: mpsc::UnboundedSender<Incoming>,
    incoming: Vec<Incoming>,
) -> JoinHandle<mpsc::UnboundedSender<Incoming>> {
    nervix_primitives::task::spawn(async move {
        for packet in incoming {
            nervix_primitives::task::consume_budget().await;
            broker
                .send(packet)
                .assured("the fake event loop reads the connection until the check ends");
        }
        broker
    })
}

/// The kept session delivers two publishes, grants the subscription and delivers two more, while the
/// ingestor waits for the answer and then reads.
fn a_granted_subscription_on_a_kept_session_keeps_every_publish_around_its_answer() {
    shuttle::future::block_on(async {
        let (mut connection, broker) = kept_session();
        let broker = send(
            broker,
            vec![
                Incoming::Publish(publish(1, QoS::AtLeastOnce)),
                Incoming::Publish(publish(2, QoS::AtLeastOnce)),
                subscription_answer(true),
                Incoming::Publish(publish(3, QoS::AtLeastOnce)),
                Incoming::Publish(publish(4, QoS::AtLeastOnce)),
            ],
        );
        connection
            .subscription_answered()
            .await
            .assured("a granted subscription ends the wait without a failure");
        assert!(
            !connection.subscription_granted(),
            "the grant follows the waiting publishes"
        );
        let mut ids = Vec::new();
        for _ in 0..4 {
            let read = connection
                .next_publish()
                .await
                .assured("a connection the broker keeps open fails no read");
            let PublishReadOutcome::Message(publish) = read else {
                panic!("the ordinary fixture yields an admitted publish");
            };
            ids.push(id(&publish));
        }
        assert_eq!(
            ids,
            [1, 2, 3, 4],
            "every publish the session delivered around its answer is read exactly once, in order"
        );
        assert!(connection.subscription_granted());
        drop(broker.await.assured(CHECK_TASK_JOINS));
    });
}

/// The kept session delivers a publish and then refuses the subscription, while the ingestor waits
/// for the answer and then reads.
fn a_refused_subscription_on_a_kept_session_is_reported_after_what_it_delivered() {
    shuttle::future::block_on(async {
        let (mut connection, broker) = kept_session();
        let broker = send(
            broker,
            vec![
                Incoming::Publish(publish(1, QoS::AtLeastOnce)),
                subscription_answer(false),
            ],
        );
        connection
            .subscription_answered()
            .await
            .assured("a publish is left to read, so the wait reports no refusal yet");
        assert!(!connection.subscription_granted());
        let read = connection
            .next_publish()
            .await
            .assured("the publish delivered before the refusal is read first");
        let PublishReadOutcome::Message(publish) = read else {
            panic!("the ordinary fixture yields an admitted publish");
        };
        assert_eq!(id(&publish), 1);
        let Err(error) = connection.next_publish().await else {
            panic!("the read after the last delivered publish reports the refusal");
        };
        assert!(
            matches!(
                error.current_context(),
                MqttTopicIngestorError::SubscriptionRefused { .. }
            ),
            "the refusal, not a lost connection, ends the reads: {error:?}"
        );
        drop(broker.await.assured(CHECK_TASK_JOINS));
    });
}

/// Every publish the kept session delivered around its subscription grant is read in order.
#[test]
fn shuttle_a_granted_subscription_on_a_kept_session_keeps_every_publish_around_its_answer() {
    check_interleavings(
        a_granted_subscription_on_a_kept_session_keeps_every_publish_around_its_answer,
    );
}

/// A kept session's refused subscription is reported only after the publishes it delivered first,
/// which are read.
#[test]
fn shuttle_a_refused_subscription_on_a_kept_session_is_reported_after_what_it_delivered() {
    check_interleavings(
        a_refused_subscription_on_a_kept_session_is_reported_after_what_it_delivered,
    );
}

#[test]
fn shuttle_a_cancelled_discard_preserves_acknowledgement_and_batch_order() {
    check_interleavings(a_cancelled_discard_preserves_acknowledgement_and_batch_order);
}

/// An acknowledgement returns only once the connection's event loop wrote every acknowledgement it
/// requested, while later broker deliveries wait for the next read.
#[test]
fn shuttle_an_acknowledgement_returns_once_the_loop_wrote_every_acknowledgement_it_requested() {
    check_interleavings(
        an_acknowledgement_returns_once_the_loop_wrote_every_acknowledgement_it_requested,
    );
}

#[test]
fn shuttle_an_acknowledgement_stays_writable_while_reads_are_paused() {
    check_interleavings(an_acknowledgement_stays_writable_while_reads_are_paused);
}

#[test]
fn shuttle_a_cancelled_demand_reuses_its_reply() {
    check_interleavings(a_cancelled_demand_reuses_its_reply);
}

/// Admitted publishes retain packet order while the first acknowledgement is written.
#[test]
fn shuttle_admitted_publishes_keep_order_while_the_first_acknowledgement_is_written() {
    check_interleavings(admitted_publishes_keep_order_while_the_first_acknowledgement_is_written);
}

/// An acknowledgement whose connection ends before the loop wrote it fails with the lost
/// connection beneath it, and one written first returns before the read after it reports the loss.
#[test]
fn shuttle_an_acknowledgement_whose_connection_ends_fails_with_the_loss() {
    check_interleavings(an_acknowledgement_whose_connection_ends_fails_with_the_loss);
}
