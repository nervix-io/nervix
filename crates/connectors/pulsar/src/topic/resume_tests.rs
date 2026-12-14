//! What a Pulsar emitter does once its broker no longer holds its producer, against a scripted
//! broker.
//!
//! Layer: test harness.
//! - **Owns.** A loopback broker that takes, refuses and closes producers, drops and holds its
//!   connections and stores what a registered producer sends, and the emitter's lifecycle steps
//!   against it.
//! - **Depends on.** The production emitter through its connector contract, and the driver's wire
//!   codec.
//! - **Must not know.** The host's retry cadence or the driver's private state.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{
    collections::{BTreeSet, VecDeque},
    num::NonZeroUsize,
    time::Duration,
};

use futures_util::{SinkExt as _, StreamExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector::{
    AckConfirmation, BrokerPublishingMode, EmitterConnector as _, EmitterLifecycle as _,
    EmitterLifecycleError, EmitterRecord, EmitterRecordId, EmitterResume, EntityVerificationError,
    PerRecordOutcomeParts, RecordEmitter as _,
};
use nervix_connector_fake::FakeEmitterHost;
use nervix_models::{ClientConfigEntry, ExternalErrorCode, PulsarTopicName, Timestamp};
use nervix_primitives::{
    net::{TcpListener, TcpStream},
    sync::{Arc, blocking::Mutex, mpsc, watch},
    task,
    time::{sleep, timeout},
};
use pulsar::message::{
    Codec as PulsarCodec, Message as PulsarFrame,
    proto::{
        BaseCommand, CommandCloseProducer, CommandConnected, CommandError,
        CommandLookupTopicResponse, CommandPartitionedTopicMetadataResponse, CommandPong,
        CommandProducer, CommandProducerSuccess, CommandSend, CommandSendReceipt, CommandSuccess,
        MessageIdData, ServerError as PulsarServerError, base_command::Type as CommandType,
        command_lookup_topic_response::LookupType as TopicLookupType,
        command_partitioned_topic_metadata_response::LookupType as PartitionLookupType,
    },
};
use tokio_util::codec::Framed;

use super::{PULSAR, PulsarTopicEmitter, PulsarTopicEmitterConfig};

/// How long a test waits for what must happen. Nothing a test asserts on takes a part of it.
const PATIENCE: Duration = Duration::from_secs(20);
/// Longer than any test runs, so no test passes because a receipt timed out.
const ACK_TIMEOUT: Duration = Duration::from_secs(600);
/// The name the broker gives a producer that asks for none.
const ASSIGNED_NAME: &str = "assigned-by-the-broker";
/// The receipt timeout of an emitter whose connection stalls, after which its driver stops using
/// that connection.
const STALLED_RECEIPT_TIMEOUT: Duration = Duration::from_millis(300);

/// What reached the broker, in the order it reached it.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Event {
    Registered(ProducerIdentity),
    Refused(ProducerIdentity),
    Stored {
        producer_id: u64,
        sequence_id: u64,
        payload: Vec<u8>,
    },
    /// A message of a producer its connection holds no registration of, which a broker ignores.
    Ignored {
        payload: Vec<u8>,
    },
    /// A message the broker leaves unanswered, after which its connection answers nothing more.
    Stalled {
        payload: Vec<u8>,
    },
    /// A request to close a producer that reached a connection which answers nothing any more.
    CloseUnanswered {
        producer_id: u64,
    },
    /// The client closed a connection that answers nothing any more.
    Ended,
}

/// A producer as it asks to be registered: its id, and the name it has if a broker gave it one.
#[derive(Clone, Debug, PartialEq, Eq)]
struct ProducerIdentity {
    id: u64,
    name: Option<String>,
}

/// What a test has the broker do next.
#[derive(Default)]
struct Script {
    /// The refusal of each next registration, in order. Every other one is taken.
    refusals: VecDeque<PulsarServerError>,
    /// Whether the broker closes the producer of the next message instead of answering it.
    closes_next_sender: bool,
    /// Whether the connection that carries the next message stops answering from then on, as a
    /// connection that stalls without ending does.
    stalls_next_sender: bool,
}

struct ProducerBroker {
    service_url: String,
    events: mpsc::UnboundedReceiver<Event>,
    script: Arc<Mutex<Script>>,
    /// Every connection accepted before a change is dropped by it.
    drops: watch::Sender<u64>,
    /// Every producer registered before a change is closed by it, on a connection that stays open.
    closes: watch::Sender<u64>,
    /// Whether the handshake of a connection waits unanswered.
    holds_handshakes: watch::Sender<bool>,
}

impl ProducerBroker {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .assured("a loopback port is available");
        let address = listener
            .local_addr()
            .assured("a bound listener has an address");
        let service_url = format!("pulsar://{address}");
        let (events_tx, events) = mpsc::unbounded_channel();
        let script = Arc::new(Mutex::new(Script::default()));
        let (drops, drops_rx) = watch::channel(0);
        let (closes, closes_rx) = watch::channel(0);
        let (holds_handshakes, holds_rx) = watch::channel(false);
        let served_script = script.clone();
        let lookup_url = service_url.clone();
        task::spawn(async move {
            loop {
                task::consume_budget().await;
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                let mut drops = drops_rx.clone();
                drops.mark_unchanged();
                let mut closes = closes_rx.clone();
                closes.mark_unchanged();
                let connection = ServedConnection {
                    frames: Framed::new(stream, PulsarCodec::default()),
                    service_url: lookup_url.clone(),
                    events: events_tx.clone(),
                    script: served_script.clone(),
                    closes,
                    holds_handshakes: holds_rx.clone(),
                    registered: BTreeSet::new(),
                    stalled: false,
                };
                task::spawn(async move {
                    nervix_primitives::select! {
                        _ = drops.changed() => {}
                        () = connection.serve() => {}
                    }
                });
            }
        });
        Self {
            service_url,
            events,
            script,
            drops,
            closes,
            holds_handshakes,
        }
    }

    fn drop_connections(&self) {
        self.drops.send_modify(|drops| *drops += 1);
    }

    fn close_producers(&self) {
        self.closes.send_modify(|closes| *closes += 1);
    }

    fn refuse_next_registration(&self, error: PulsarServerError) {
        self.script.lock().refusals.push_back(error);
    }

    fn close_the_producer_of_the_next_message(&self) {
        self.script.lock().closes_next_sender = true;
    }

    fn stall_the_connection_of_the_next_message(&self) {
        self.script.lock().stalls_next_sender = true;
    }

    async fn next_event(&mut self) -> Event {
        timeout(PATIENCE, self.events.recv())
            .await
            .assured("the broker is reached in time")
            .assured("the broker runs while its test does")
    }

    async fn registered(&mut self) -> ProducerIdentity {
        match self.next_event().await {
            Event::Registered(producer) => producer,
            event => panic!("the emitter registers its producer before anything else: {event:?}"),
        }
    }

    async fn refused(&mut self) -> ProducerIdentity {
        match self.next_event().await {
            Event::Refused(producer) => producer,
            event => panic!("the emitter asks for its producer's registration: {event:?}"),
        }
    }

    /// The payload the broker stores next, with the id and sequence it stores it under.
    async fn stored(&mut self) -> (Vec<u8>, u64, u64) {
        match self.next_event().await {
            Event::Stored {
                producer_id,
                sequence_id,
                payload,
            } => (payload, producer_id, sequence_id),
            event => panic!("the broker stores the emitter's record: {event:?}"),
        }
    }

    async fn emitter(&self, mode: BrokerPublishingMode) -> PulsarTopicEmitter {
        let config = PulsarTopicEmitterConfig {
            config: vec![
                ClientConfigEntry {
                    key: "addr".to_owned(),
                    value: self.service_url.clone(),
                },
                ClientConfigEntry {
                    key: "max_message_size".to_owned(),
                    value: "5242880".to_owned(),
                },
            ],
            topic: PulsarTopicName::parse("kept").assured("the fixture names a valid topic"),
            mode,
            partition_from_branch: false,
        };
        PulsarTopicEmitter::open(config, FakeEmitterHost::default().host())
            .await
            .assured("the scripted broker's configuration is valid")
    }
}

/// One connection the broker accepted, with the producers it registered there.
struct ServedConnection {
    frames: Framed<TcpStream, PulsarCodec>,
    service_url: String,
    events: mpsc::UnboundedSender<Event>,
    script: Arc<Mutex<Script>>,
    closes: watch::Receiver<u64>,
    holds_handshakes: watch::Receiver<bool>,
    registered: BTreeSet<u64>,
    /// Whether the connection stopped answering: it still reads what the client sends, and answers
    /// none of it.
    stalled: bool,
}

impl ServedConnection {
    async fn serve(mut self) {
        loop {
            task::consume_budget().await;
            let frame = nervix_primitives::select! {
                closed = self.closes.changed() => {
                    if closed.is_err() {
                        return;
                    }
                    for producer_id in std::mem::take(&mut self.registered) {
                        task::consume_budget().await;
                        if self.frames.send(Self::closed(producer_id)).await.is_err() {
                            return;
                        }
                    }
                    continue;
                }
                frame = self.frames.next() => frame,
            };
            let Some(Ok(frame)) = frame else {
                if self.stalled {
                    self.report(Event::Ended);
                }
                return;
            };
            if self.stalled {
                if let Some(request) = frame.command.close_producer {
                    self.report(Event::CloseUnanswered {
                        producer_id: request.producer_id,
                    });
                }
                continue;
            }
            if frame.command.connect.is_some()
                && self
                    .holds_handshakes
                    .wait_for(|holds| !*holds)
                    .await
                    .is_err()
            {
                return;
            }
            let Some(answer) = self.answer(frame) else {
                continue;
            };
            let sent = self.frames.send(PulsarFrame {
                command: answer,
                payload: None,
            });
            if sent.await.is_err() {
                return;
            }
        }
    }

    fn closed(producer_id: u64) -> PulsarFrame {
        PulsarFrame {
            command: BaseCommand {
                r#type: i32::from(CommandType::CloseProducer),
                close_producer: Some(CommandCloseProducer {
                    producer_id,
                    request_id: u64::MAX,
                }),
                ..Default::default()
            },
            payload: None,
        }
    }

    fn report(&self, event: Event) {
        // A test that ended reads no events any more.
        let _ = self.events.send(event);
    }

    fn answer(&mut self, frame: PulsarFrame) -> Option<BaseCommand> {
        let command = frame.command;
        if command.connect.is_some() {
            return Some(BaseCommand {
                r#type: i32::from(CommandType::Connected),
                connected: Some(CommandConnected {
                    server_version: "scripted".to_owned(),
                    protocol_version: Some(12),
                    max_message_size: None,
                }),
                ..Default::default()
            });
        }
        if let Some(request) = command.partition_metadata {
            return Some(BaseCommand {
                r#type: i32::from(CommandType::PartitionedMetadataResponse),
                partition_metadata_response: Some(CommandPartitionedTopicMetadataResponse {
                    partitions: Some(0),
                    request_id: request.request_id,
                    response: Some(i32::from(PartitionLookupType::Success)),
                    ..Default::default()
                }),
                ..Default::default()
            });
        }
        if let Some(request) = command.lookup_topic {
            return Some(BaseCommand {
                r#type: i32::from(CommandType::LookupResponse),
                lookup_topic_response: Some(CommandLookupTopicResponse {
                    broker_service_url: Some(self.service_url.clone()),
                    response: Some(i32::from(TopicLookupType::Connect)),
                    request_id: request.request_id,
                    authoritative: Some(true),
                    proxy_through_service_url: Some(false),
                    ..Default::default()
                }),
                ..Default::default()
            });
        }
        if let Some(request) = command.producer {
            return Some(self.register(request));
        }
        if let Some(request) = command.send {
            let payload = frame.payload.assured("a send carries its message").data;
            return self.store(request, payload);
        }
        if let Some(request) = command.close_producer {
            self.registered.remove(&request.producer_id);
            return Some(BaseCommand {
                r#type: i32::from(CommandType::Success),
                success: Some(CommandSuccess {
                    request_id: request.request_id,
                    schema: None,
                }),
                ..Default::default()
            });
        }
        if command.ping.is_some() {
            return Some(BaseCommand {
                r#type: i32::from(CommandType::Pong),
                pong: Some(CommandPong {}),
                ..Default::default()
            });
        }
        None
    }

    fn register(&mut self, request: CommandProducer) -> BaseCommand {
        let producer = ProducerIdentity {
            id: request.producer_id,
            name: request.producer_name,
        };
        let refusal = self.script.lock().refusals.pop_front();
        if let Some(error) = refusal {
            self.report(Event::Refused(producer));
            return BaseCommand {
                r#type: i32::from(CommandType::Error),
                error: Some(CommandError {
                    request_id: request.request_id,
                    error: i32::from(error),
                    message: "not now".to_owned(),
                }),
                ..Default::default()
            };
        }
        let name = match &producer.name {
            Some(name) => name.clone(),
            None => ASSIGNED_NAME.to_owned(),
        };
        self.registered.insert(producer.id);
        self.report(Event::Registered(producer));
        BaseCommand {
            r#type: i32::from(CommandType::ProducerSuccess),
            producer_success: Some(CommandProducerSuccess {
                request_id: request.request_id,
                producer_name: name,
                last_sequence_id: Some(-1),
                producer_ready: Some(true),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    fn store(&mut self, request: CommandSend, payload: Vec<u8>) -> Option<BaseCommand> {
        if !self.registered.contains(&request.producer_id) {
            self.report(Event::Ignored { payload });
            return None;
        }
        if std::mem::take(&mut self.script.lock().stalls_next_sender) {
            self.stalled = true;
            self.report(Event::Stalled { payload });
            return None;
        }
        if std::mem::take(&mut self.script.lock().closes_next_sender) {
            self.registered.remove(&request.producer_id);
            return Some(Self::closed(request.producer_id).command);
        }
        self.report(Event::Stored {
            producer_id: request.producer_id,
            sequence_id: request.sequence_id,
            payload,
        });
        Some(BaseCommand {
            r#type: i32::from(CommandType::SendReceipt),
            send_receipt: Some(CommandSendReceipt {
                producer_id: request.producer_id,
                sequence_id: request.sequence_id,
                message_id: Some(MessageIdData {
                    ledger_id: 1,
                    entry_id: request.sequence_id,
                    ..Default::default()
                }),
                highest_sequence_id: None,
            }),
            ..Default::default()
        })
    }
}

/// Every way an emitter waits for its records: one at a time, several at once, and not at all.
fn modes() -> [BrokerPublishingMode; 3] {
    let confirming = |max_in_flight| {
        BrokerPublishingMode::Ack(AckConfirmation {
            max_in_flight: NonZeroUsize::new(max_in_flight)
                .assured("the fixture's window holds one"),
            timeout: ACK_TIMEOUT,
        })
    };
    [confirming(1), confirming(4), BrokerPublishingMode::NoAck]
}

async fn resume(
    emitter: &mut PulsarTopicEmitter,
) -> Result<(), error_stack::Report<EmitterLifecycleError>> {
    let resumed = timeout(PATIENCE, emitter.resume())
        .await
        .assured("a resume ends in time")?;
    assert_eq!(resumed, EmitterResume::Ready);
    Ok(())
}

/// Waits until the emitter knows that its broker no longer holds its producer.
async fn lost(emitter: &mut PulsarTopicEmitter) {
    let learned = timeout(PATIENCE, async {
        while !emitter.needs_resume() {
            task::consume_budget().await;
            sleep(Duration::from_millis(1)).await;
        }
    });
    learned
        .await
        .assured("the emitter learns that its broker no longer holds its producer");
}

/// How the publish of one record ends. No test waits for `ACK TIMEOUT`.
async fn publish_outcome(
    emitter: &mut PulsarTopicEmitter,
    payload: &str,
) -> PerRecordOutcomeParts<EmitterRecordId> {
    let record = EmitterRecord::new(
        EmitterRecordId::new(0),
        None,
        payload.as_bytes().to_vec(),
        Vec::new(),
        Timestamp::from_unix_nanos(0),
    );
    timeout(PATIENCE, emitter.publish(vec![record]))
        .await
        .assured("the broker or its connection ends every publish in time")
        .into_parts()
}

/// Publishes one record, which the broker must take.
async fn publish(emitter: &mut PulsarTopicEmitter, payload: &str) {
    let outcome = publish_outcome(emitter, payload).await;
    assert_eq!(outcome.delivered, [EmitterRecordId::new(0)]);
    assert!(outcome.rejected.is_empty());
    assert!(outcome.infrastructure_error.is_none());
}

#[nervix_primitives::test]
async fn an_emitter_whose_connection_ended_resumes_the_producer_it_had() {
    for mode in modes() {
        let mut broker = ProducerBroker::start().await;
        let mut emitter = broker.emitter(mode).await;
        resume(&mut emitter)
            .await
            .assured("the broker takes the producer");
        let opened = broker.registered().await;
        assert_eq!(opened.name, None, "the broker names the emitter's producer");
        assert!(!emitter.needs_resume());
        resume(&mut emitter)
            .await
            .assured("a held producer is left as it is");
        publish(&mut emitter, "before").await;
        let (_, _, sequence_before) = broker.stored().await;

        broker.drop_connections();
        lost(&mut emitter).await;
        resume(&mut emitter)
            .await
            .assured("the broker takes the producer back");

        assert!(!emitter.needs_resume());
        assert_eq!(
            broker.registered().await,
            ProducerIdentity {
                id: opened.id,
                name: Some(ASSIGNED_NAME.to_owned()),
            },
            "{mode:?}"
        );
        publish(&mut emitter, "after").await;
        let (payload, producer_id, sequence_after) = broker.stored().await;
        assert_eq!(payload, b"after");
        assert_eq!(producer_id, opened.id);
        assert!(
            sequence_after > sequence_before,
            "a broker that deduplicates reads the producer's sequence as it goes on"
        );
    }
}

#[nervix_primitives::test]
async fn a_refused_emitter_publishes_nothing_until_its_broker_takes_its_producer_back() {
    for mode in modes() {
        let mut broker = ProducerBroker::start().await;
        let mut emitter = broker.emitter(mode).await;
        resume(&mut emitter)
            .await
            .assured("the broker takes the producer");
        let opened = broker.registered().await;

        let refusals = [
            PulsarServerError::ProducerBusy,
            PulsarServerError::ServiceNotReady,
        ];
        for refusal in refusals {
            broker.refuse_next_registration(refusal);
        }
        broker.drop_connections();
        lost(&mut emitter).await;

        for refusal in refusals {
            let Err(refused) = resume(&mut emitter).await else {
                panic!("the broker refused the producer with {refusal:?}");
            };
            assert!(matches!(
                refused.current_context(),
                EmitterLifecycleError::Resume { .. }
            ));
            assert_eq!(
                refused.downcast_ref::<ExternalErrorCode>(),
                ExternalErrorCode::new(refusal.as_str_name()).as_ref(),
                "the refusal keeps the broker's server error"
            );
            assert!(emitter.needs_resume());
            assert_eq!(broker.refused().await.id, opened.id);
        }

        resume(&mut emitter)
            .await
            .assured("the broker takes the producer back");
        assert_eq!(broker.registered().await.id, opened.id);
        publish(&mut emitter, "kept").await;
        let (payload, ..) = broker.stored().await;
        assert_eq!(payload, b"kept", "{mode:?}");
    }
}

/// A connection whose broker stopped answering a message is ended when the emitter registers its
/// producer again: nothing more is asked of it, so no close of the producer waits there for an
/// answer that never comes, and the broker takes the producer on a new connection.
#[nervix_primitives::test]
async fn a_stalled_connection_is_ended_rather_than_asked_to_close_its_producer() {
    let mut broker = ProducerBroker::start().await;
    let mut emitter = broker
        .emitter(BrokerPublishingMode::Ack(AckConfirmation {
            max_in_flight: NonZeroUsize::MIN,
            timeout: STALLED_RECEIPT_TIMEOUT,
        }))
        .await;
    resume(&mut emitter)
        .await
        .assured("the broker takes the producer");
    let opened = broker.registered().await;

    broker.stall_the_connection_of_the_next_message();
    let unanswered = publish_outcome(&mut emitter, "unanswered").await;
    assert!(
        unanswered.delivered.is_empty(),
        "the broker never answered the message"
    );
    assert_eq!(
        broker.next_event().await,
        Event::Stalled {
            payload: b"unanswered".to_vec()
        }
    );
    lost(&mut emitter).await;

    resume(&mut emitter)
        .await
        .assured("the broker takes the producer on a new connection");
    let mut ended = false;
    let mut registered = None;
    while !ended || registered.is_none() {
        match broker.next_event().await {
            Event::Ended => ended = true,
            Event::Registered(producer) => registered = Some(producer),
            event => panic!("the stalled connection is ended without a request first: {event:?}"),
        }
    }
    assert_eq!(registered.map(|producer| producer.id), Some(opened.id));
    publish(&mut emitter, "after").await;
    let (payload, ..) = broker.stored().await;
    assert_eq!(payload, b"after");
}

/// A broker that does not have the topic, and creates none in its namespace, refuses the first
/// registration of the producer: the resume names the missing topic as the emitter's setup, and a
/// later one registers the producer once an operator has created the topic.
#[nervix_primitives::test]
async fn a_first_registration_refused_for_a_missing_topic_names_it_until_the_topic_exists() {
    let mut broker = ProducerBroker::start().await;
    let mut emitter = broker.emitter(BrokerPublishingMode::NoAck).await;
    broker.refuse_next_registration(PulsarServerError::TopicNotFound);

    let Err(missing) = resume(&mut emitter).await else {
        panic!("the broker refused the producer with TopicNotFound");
    };
    assert_eq!(
        missing.current_context(),
        &EmitterLifecycleError::ResumeMisconfigured {
            connector: PULSAR.keyword()
        }
    );
    assert_eq!(
        EntityVerificationError::description(&missing).as_deref(),
        Some("topic 'persistent://public/default/kept' does not exist")
    );
    assert!(emitter.needs_resume());
    broker.refused().await;

    resume(&mut emitter)
        .await
        .assured("the broker takes the producer once the topic exists");
    broker.registered().await;
    publish(&mut emitter, "kept").await;
    let (payload, ..) = broker.stored().await;
    assert_eq!(payload, b"kept");
}

#[nervix_primitives::test]
async fn an_emitter_whose_broker_closed_its_producer_registers_it_again_before_it_publishes() {
    for mode in modes() {
        let mut broker = ProducerBroker::start().await;
        let mut emitter = broker.emitter(mode).await;
        resume(&mut emitter)
            .await
            .assured("the broker takes the producer");
        let opened = broker.registered().await;

        broker.close_producers();
        lost(&mut emitter).await;
        resume(&mut emitter)
            .await
            .assured("the broker takes the producer back");

        assert_eq!(broker.registered().await.id, opened.id);
        publish(&mut emitter, "after the close").await;
        let (payload, ..) = broker.stored().await;
        assert_eq!(payload, b"after the close", "{mode:?}");
    }
}

/// Whether the broker stored the record is unknown, so it is neither delivered nor rejected and the
/// host sends it again. It does not wait for its receipt until `ACK TIMEOUT`.
#[nervix_primitives::test]
async fn a_record_in_flight_when_its_broker_closes_the_producer_stays_unresolved() {
    for mode in modes() {
        if mode == BrokerPublishingMode::NoAck {
            // The producer taking the record already delivered it.
            continue;
        }
        let mut broker = ProducerBroker::start().await;
        let mut emitter = broker.emitter(mode).await;
        resume(&mut emitter)
            .await
            .assured("the broker takes the producer");
        let opened = broker.registered().await;

        broker.close_the_producer_of_the_next_message();
        let outcome = publish_outcome(&mut emitter, "in flight").await;
        assert!(outcome.delivered.is_empty());
        assert!(outcome.rejected.is_empty());
        assert!(outcome.infrastructure_error.is_some(), "{mode:?}");

        assert!(emitter.needs_resume());
        resume(&mut emitter)
            .await
            .assured("the broker takes the producer back");
        assert_eq!(broker.registered().await.id, opened.id);
        publish(&mut emitter, "in flight").await;
        let (payload, ..) = broker.stored().await;
        assert_eq!(payload, b"in flight");
    }
}

#[nervix_primitives::test]
async fn a_cancelled_resume_leaves_a_later_one_to_register_the_producer() {
    let mut broker = ProducerBroker::start().await;
    let mut emitter = broker.emitter(BrokerPublishingMode::NoAck).await;
    resume(&mut emitter)
        .await
        .assured("the broker takes the producer");
    let opened = broker.registered().await;

    broker.holds_handshakes.send_replace(true);
    broker.drop_connections();
    lost(&mut emitter).await;
    let cancelled = timeout(Duration::from_millis(50), emitter.resume()).await;
    assert!(cancelled.is_err(), "the broker answers no handshake yet");
    assert!(emitter.needs_resume());

    broker.holds_handshakes.send_replace(false);
    resume(&mut emitter)
        .await
        .assured("the broker takes the producer back");
    assert_eq!(broker.registered().await.id, opened.id);
    publish(&mut emitter, "after the cancelled resume").await;
}
