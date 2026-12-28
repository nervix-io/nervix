//! MQTT ingestor packet admission and discard acknowledgement checks.
//!
//! Layer: test harness.
//! - **Owns.** Complete-packet admission, independent admitted bytes, compact discard ACKs and
//!   their progress and original deadline across cancellation or a connection ending.
//! - **Depends on.** The ingestor connection and driver, controlled event loops and request queues,
//!   MQTT packet types, and the paused clock of the boundary's runtime.
//! - **Must not know.** A real MQTT client or broker, the host's graph, or its ACK trees.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{
    future::Future,
    num::{NonZeroU32, NonZeroUsize},
    time::Duration,
};

use bytes::Bytes;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector::{
    IngestorBatch, IngestorBatchRequest, IngestorMessage as _, IngestorReadCancellation,
};
use nervix_models::{ClientConfigEntry, MqttClientConfig};
use nervix_primitives::{
    sync::mpsc,
    time::{Instant, sleep},
};
use rumqttc::{
    AckMode, ClientError, ConnectionError, Event, Incoming, ManualAck, Outgoing, PubAck, Publish,
    PublishPoll, PublishProperties, QoS,
};

use super::{AcknowledgementRequests, ConnectionEvents, IngestorPacket, MqttConnection};
use crate::topic::ingestor::{
    MqttTopicIngestor, MqttTopicIngestorError, MqttTopicIngestorPosition,
};

/// The largest complete publish a client that leaves `max_packet_size` out admits.
fn default_admission() -> NonZeroU32 {
    let client = [ClientConfigEntry {
        key: "addr".to_string(),
        value: "mqtt://127.0.0.1:1883".to_string(),
    }];
    MqttClientConfig::parse(&client)
        .assured("an address alone is a valid MQTT client configuration")
        .max_packet_size()
}

/// The event loop of a connection whose broker stopped reading it: it writes nothing and yields
/// nothing.
struct StalledEventLoop;

impl ConnectionEvents for StalledEventLoop {
    async fn next_event(
        &mut self,
        allow_publish: bool,
        interest_changed: impl Future<Output = ()> + Send,
    ) -> Result<PublishPoll, ConnectionError> {
        let _ = allow_publish;
        interest_changed.await;
        Ok(PublishPoll::InterestChanged)
    }
}

/// A client that queues every acknowledgement the ingestor requests.
struct QueueingClient;

impl AcknowledgementRequests for QueueingClient {
    async fn request(&self, _acknowledgement: &ManualAck) -> Result<(), ClientError> {
        Ok(())
    }
}

#[nervix_primitives::test(start_paused = true)]
async fn an_acknowledgement_its_connection_cannot_write_fails_after_one_keep_alive_interval() {
    let keep_alive = Duration::from_secs(10);
    let mut connection = MqttConnection::start(
        QueueingClient,
        StalledEventLoop,
        AckMode::Manual,
        Some(keep_alive),
        default_admission(),
        super::SubscriptionGrant::Held,
    );
    let mut publish = Publish::new("events", QoS::AtLeastOnce, vec![1], None);
    publish.pkid = 1;
    let started = Instant::now();

    let Err(error) = connection
        .acknowledge(&[MqttTopicIngestorPosition { publish }])
        .await
    else {
        panic!("a connection that writes nothing confirms no acknowledgement");
    };

    assert!(
        matches!(
            error.current_context(),
            MqttTopicIngestorError::AcknowledgementDeadline { keep_alive: bound } if *bound == keep_alive
        ),
        "an acknowledgement its connection cannot write fails at the keep-alive: {error:?}"
    );
    assert!(
        started.elapsed() >= keep_alive,
        "the acknowledgement waits one whole keep-alive interval before it fails"
    );
}

#[test]
fn admission_bounds_the_complete_packet_and_retains_only_a_discard_acknowledgement() {
    let admission = default_admission();
    let maximum = usize::try_from(admission.get()).assured("the default bound fits usize");
    for qos in [QoS::AtMostOnce, QoS::AtLeastOnce, QoS::ExactlyOnce] {
        let mut publish = Publish::new("events", qos, vec![7; maximum], None);
        publish.pkid = if qos == QoS::AtMostOnce { 0 } else { 7 };
        let payload_bytes = maximum - (publish.size() - maximum);
        publish.payload = publish.payload.slice(..payload_bytes);
        assert_eq!(publish.size(), maximum);
        let manual = AckMode::Manual;
        let IngestorPacket::Message(admitted) =
            IngestorPacket::classify(publish.clone(), manual, admission)
        else {
            panic!("a packet at the admission bound is delivered");
        };
        assert_eq!(admitted, publish);
        publish.payload = vec![7; payload_bytes + 1].into();
        assert_eq!(publish.size(), maximum + 1);
        let IngestorPacket::Oversized(acknowledgement) =
            IngestorPacket::classify(publish.clone(), manual, admission)
        else {
            panic!("a complete packet above the bound is counted without its bytes");
        };
        match (qos, acknowledgement) {
            (QoS::AtMostOnce, None) => {}
            (QoS::AtLeastOnce, Some(ManualAck::PubAck(ack))) => assert_eq!(ack.pkid, 7),
            (QoS::ExactlyOnce, Some(ManualAck::PubRec(rec))) => assert_eq!(rec.pkid, 7),
            pair => panic!("the discard retains the acknowledgement its QoS needs: {pair:?}"),
        }
        assert!(matches!(
            IngestorPacket::classify(publish, AckMode::Automatic, admission),
            IngestorPacket::Oversized(None)
        ));
    }
}

#[test]
fn admission_follows_the_bound_the_client_declares() {
    let publish = Publish::new("events", QoS::AtLeastOnce, vec![7; 20_480], None);
    let mut acknowledged = publish.clone();
    acknowledged.pkid = 7;
    assert!(matches!(
        IngestorPacket::classify(acknowledged.clone(), AckMode::Manual, default_admission()),
        IngestorPacket::Oversized(Some(ManualAck::PubAck(_)))
    ));
    let declared = NonZeroU32::new(32_768).assured("the declared bound is positive");
    let IngestorPacket::Message(admitted) =
        IngestorPacket::classify(acknowledged.clone(), AckMode::Manual, declared)
    else {
        panic!("a 20 KiB publish fits a 32 KiB bound");
    };
    assert_eq!(admitted, acknowledged);
    let exact = NonZeroU32::new(u32::try_from(publish.size()).assured("a 20 KiB packet fits"))
        .assured("a packet has bytes");
    assert!(matches!(
        IngestorPacket::classify(publish.clone(), AckMode::Automatic, exact),
        IngestorPacket::Message(_)
    ));
    let below = NonZeroU32::new(exact.get() - 1).assured("the packet is larger than one byte");
    assert!(matches!(
        IngestorPacket::classify(publish, AckMode::Automatic, below),
        IngestorPacket::Oversized(None)
    ));
}

#[test]
fn an_admitted_publish_owns_its_topic_payload_and_correlation_bytes() {
    let frame = Bytes::from(vec![b'a'; 20_480]);
    let publish = Publish {
        topic: frame.slice(0..6),
        payload: frame.slice(6..7),
        properties: Some(PublishProperties {
            correlation_data: Some(frame.slice(7..8)),
            ..Default::default()
        }),
        ..Publish::new("events", QoS::AtMostOnce, Vec::new(), None)
    };
    let IngestorPacket::Message(admitted) =
        IngestorPacket::classify(publish.clone(), AckMode::Automatic, default_admission())
    else {
        panic!("a small packet is admitted");
    };
    assert_eq!(admitted, publish);
    assert_ne!(admitted.topic.as_ptr(), publish.topic.as_ptr());
    assert_ne!(admitted.payload.as_ptr(), publish.payload.as_ptr());
    let admitted_data = admitted
        .properties
        .as_ref()
        .and_then(|p| p.correlation_data.as_ref())
        .assured("the fixture keeps correlation data");
    let frame_data = publish
        .properties
        .as_ref()
        .and_then(|p| p.correlation_data.as_ref())
        .assured("the fixture keeps correlation data");
    assert_ne!(admitted_data.as_ptr(), frame_data.as_ptr());
}

struct OnePublishEventLoop(Option<Publish>);

impl ConnectionEvents for OnePublishEventLoop {
    async fn next_event(
        &mut self,
        allow_publish: bool,
        interest_changed: impl Future<Output = ()> + Send,
    ) -> Result<PublishPoll, ConnectionError> {
        if allow_publish && let Some(publish) = self.0.take() {
            return Ok(PublishPoll::Event(Event::Incoming(Incoming::Publish(
                publish,
            ))));
        }
        interest_changed.await;
        Ok(PublishPoll::InterestChanged)
    }
}

struct RecordingClient(mpsc::Sender<ManualAck>);

impl AcknowledgementRequests for RecordingClient {
    async fn request(&self, acknowledgement: &ManualAck) -> Result<(), ClientError> {
        self.0
            .send(acknowledgement.clone())
            .await
            .assured("the check retains its acknowledgement receiver");
        Ok(())
    }
}

#[nervix_primitives::test(start_paused = true)]
async fn a_cancelled_discard_keeps_its_acknowledgement_progress_and_original_deadline() {
    for queued_before_cancel in [false, true] {
        let keep_alive = Duration::from_secs(10);
        let mut publish = Publish::new("events", QoS::AtLeastOnce, vec![7; 20_480], None);
        publish.pkid = 7;
        let (requests, mut queued) = mpsc::channel(1);
        if !queued_before_cancel {
            requests
                .send(ManualAck::PubAck(PubAck::new(99, None)))
                .await
                .assured("the fixture occupies the request slot");
        }
        let mut connection = MqttConnection::start(
            RecordingClient(requests),
            OnePublishEventLoop(Some(publish)),
            AckMode::Manual,
            Some(keep_alive),
            default_admission(),
            super::SubscriptionGrant::Held,
        );
        let cancellation = IngestorReadCancellation::new();
        let request = IngestorBatchRequest {
            max_messages: NonZeroUsize::MIN,
            batch_timeout: None,
        };
        let started = Instant::now();
        let host = async {
            if queued_before_cancel {
                assert!(
                    matches!(queued.recv().await, Some(ManualAck::PubAck(ack)) if ack.pkid == 7)
                );
            } else {
                sleep(Duration::from_secs(1)).await;
            }
            cancellation.cancel();
        };
        let (read, ()) = tokio::join!(
            MqttTopicIngestor::read_batch(&mut connection, request, &cancellation),
            host
        );
        assert!(
            matches!(read.assured("cancellation returns the empty batch"), IngestorBatch::Interrupted { gathered } if gathered.is_empty())
        );
        sleep(Duration::from_secs(3)).await;
        let Err(error) = MqttTopicIngestor::read_batch(
            &mut connection,
            request,
            &IngestorReadCancellation::new(),
        )
        .await
        else {
            panic!(
                "a discard whose acknowledgement is never written reaches its physical deadline"
            );
        };
        assert!(
            matches!(error.current_context(), MqttTopicIngestorError::AcknowledgementDeadline { keep_alive: bound } if *bound == keep_alive)
        );
        assert_eq!(started.elapsed(), keep_alive);
        if !queued_before_cancel {
            assert!(matches!(queued.try_recv(), Ok(ManualAck::PubAck(ack)) if ack.pkid == 99));
        }
        assert!(matches!(
            queued.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
    }
}

struct ClosingEventLoop(Option<Publish>);

impl ConnectionEvents for ClosingEventLoop {
    async fn next_event(
        &mut self,
        allow_publish: bool,
        interest_changed: impl Future<Output = ()> + Send,
    ) -> Result<PublishPoll, ConnectionError> {
        if !allow_publish && self.0.is_some() {
            interest_changed.await;
            return Ok(PublishPoll::InterestChanged);
        }
        match self.0.take() {
            Some(publish) => Ok(PublishPoll::Event(Event::Incoming(Incoming::Publish(
                publish,
            )))),
            None => Err(ConnectionError::Io(std::io::Error::new(
                std::io::ErrorKind::ConnectionReset,
                "the scripted connection ended",
            ))),
        }
    }
}

#[nervix_primitives::test]
async fn a_discard_whose_connection_ends_preserves_the_acknowledgement_failure_cause() {
    let mut publish = Publish::new("events", QoS::AtLeastOnce, vec![7; 20_480], None);
    publish.pkid = 7;
    let (requests, _queued) = mpsc::channel(1);
    let mut connection = MqttConnection::start(
        RecordingClient(requests),
        ClosingEventLoop(Some(publish)),
        AckMode::Manual,
        None,
        default_admission(),
        super::SubscriptionGrant::Held,
    );
    let request = IngestorBatchRequest {
        max_messages: NonZeroUsize::MIN,
        batch_timeout: None,
    };
    let Err(error) =
        MqttTopicIngestor::read_batch(&mut connection, request, &IngestorReadCancellation::new())
            .await
    else {
        panic!("a discard cannot confirm an acknowledgement after its connection ended");
    };
    assert!(matches!(
        error.current_context(),
        MqttTopicIngestorError::Acknowledge
    ));
    assert!(error.frames().any(|frame| matches!(
        frame.downcast_ref::<MqttTopicIngestorError>(),
        Some(MqttTopicIngestorError::Receive)
    )));
}

/// Reads its supplied packets, then confirms each queued acknowledgement as an outgoing event.
struct AcknowledgingEventLoop {
    publishes: std::collections::VecDeque<Publish>,
    requests: mpsc::Receiver<ManualAck>,
}

impl ConnectionEvents for AcknowledgingEventLoop {
    async fn next_event(
        &mut self,
        allow_publish: bool,
        interest_changed: impl Future<Output = ()> + Send,
    ) -> Result<PublishPoll, ConnectionError> {
        if allow_publish && let Some(publish) = self.publishes.pop_front() {
            return Ok(PublishPoll::Event(Event::Incoming(Incoming::Publish(
                publish,
            ))));
        }
        nervix_primitives::select! {
            biased;
            () = interest_changed => Ok(PublishPoll::InterestChanged),
            acknowledgement = self.requests.recv() => {
                let acknowledgement = acknowledgement.assured("the connection keeps its client");
                let outgoing = match acknowledgement {
                    ManualAck::PubAck(ack) => Outgoing::PubAck(ack.pkid),
                    ManualAck::PubRec(rec) => Outgoing::PubRec(rec.pkid),
                };
                Ok(PublishPoll::Event(Event::Outgoing(outgoing)))
            }
        }
    }
}

#[nervix_primitives::test(start_paused = true)]
async fn a_discard_deadline_starts_after_the_host_settles_its_ordinary_prefix() {
    let keep_alive = Duration::from_secs(10);
    let mut first = Publish::new("events", QoS::AtLeastOnce, vec![1], None);
    first.pkid = 1;
    let mut oversized = Publish::new("events", QoS::AtLeastOnce, vec![2; 20_480], None);
    oversized.pkid = 2;
    let (requests, queued) = mpsc::channel(2);
    let events = AcknowledgingEventLoop {
        publishes: [first, oversized].into(),
        requests: queued,
    };
    let mut connection = MqttConnection::start(
        RecordingClient(requests),
        events,
        AckMode::Manual,
        Some(keep_alive),
        default_admission(),
        super::SubscriptionGrant::Held,
    );
    let request = IngestorBatchRequest {
        max_messages: NonZeroUsize::new(3).assured("three is nonzero"),
        batch_timeout: Some(Duration::from_secs(3_600)),
    };
    let batch =
        MqttTopicIngestor::read_batch(&mut connection, request, &IngestorReadCancellation::new())
            .await
            .assured("the discard ends the ordinary prefix");
    let IngestorBatch::Messages(prefix) = batch else {
        panic!("the ordinary prefix is returned first");
    };
    assert_eq!(prefix.len(), 1);
    assert_eq!(prefix[0].payload(), &[1]);
    sleep(keep_alive + Duration::from_secs(5)).await;
    connection
        .acknowledge(&[prefix[0].position().clone()])
        .await
        .assured("the ordinary prefix is acknowledged first");
    let size =
        MqttTopicIngestor::read_batch(&mut connection, request, &IngestorReadCancellation::new())
            .await
            .assured("the discard has its own acknowledgement deadline after prefix processing");
    assert!(matches!(size, IngestorBatch::Oversized { payloads } if payloads.get() == 1));
}

#[nervix_primitives::test]
async fn unsubscribe_and_drain_collects_publishes_until_unsuback() {
    struct UnsubEvents {
        events: mpsc::Receiver<Event>,
    }

    impl ConnectionEvents for UnsubEvents {
        async fn next_event(
            &mut self,
            allow_publish: bool,
            interest_changed: impl Future<Output = ()> + Send,
        ) -> Result<PublishPoll, ConnectionError> {
            if !allow_publish {
                interest_changed.await;
                return Ok(PublishPoll::InterestChanged);
            }
            match self.events.recv().await {
                Some(event) => Ok(PublishPoll::Event(event)),
                None => Err(ConnectionError::Io(
                    std::io::ErrorKind::ConnectionReset.into(),
                )),
            }
        }
    }

    struct UnsubClient {
        unsubscribed:
            nervix_primitives::sync::Arc<nervix_primitives::sync::blocking::Mutex<Vec<String>>>,
        events_tx: mpsc::Sender<Event>,
    }

    impl AcknowledgementRequests for UnsubClient {
        async fn request(&self, _acknowledgement: &ManualAck) -> Result<(), ClientError> {
            Ok(())
        }

        async fn unsubscribe(&self, filter: &str) -> Result<(), ClientError> {
            self.unsubscribed.lock().push(filter.to_string());
            let _ = self
                .events_tx
                .send(Event::Incoming(Incoming::Publish(Publish::new(
                    "sensors/a",
                    QoS::AtMostOnce,
                    b"first".to_vec(),
                    None,
                ))))
                .await;
            let _ = self
                .events_tx
                .send(Event::Incoming(Incoming::Publish(Publish::new(
                    "sensors/a",
                    QoS::AtMostOnce,
                    b"second".to_vec(),
                    None,
                ))))
                .await;
            let _ = self
                .events_tx
                .send(Event::Incoming(Incoming::UnsubAck(rumqttc::UnsubAck {
                    pkid: 1,
                    reasons: vec![rumqttc::UnsubAckReason::Success],
                    properties: None,
                })))
                .await;
            Ok(())
        }
    }

    let (events_tx, events) = mpsc::channel(8);
    let unsubscribed = nervix_primitives::sync::Arc::new(
        nervix_primitives::sync::blocking::Mutex::new(Vec::new()),
    );
    let mut connection = MqttConnection::start(
        UnsubClient {
            unsubscribed: unsubscribed.clone(),
            events_tx,
        },
        UnsubEvents { events },
        AckMode::Automatic,
        Some(Duration::from_secs(5)),
        default_admission(),
        super::SubscriptionGrant::Held,
    );

    let drained = connection.unsubscribe_and_drain("$share/g/sensors/#").await;
    assert_eq!(*unsubscribed.lock(), vec!["$share/g/sensors/#"]);
    let payloads: Vec<&[u8]> = drained.iter().map(|p| p.payload.as_ref()).collect();
    assert_eq!(payloads, vec![b"first".as_slice(), b"second".as_slice()]);
}
