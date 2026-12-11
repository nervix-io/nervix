//! The Pulsar ingestor's subscriptions, its reads that the host cancels, and its acknowledgements and
//! redelivery requests, against a broker on loopback.
//!
//! Each test drives the production ingestor through the client's real consumer, which subscribes to
//! a broker that delivers the messages a test asks for and answers each acknowledgement,
//! non-durable subscribe and unsubscribe as the test chooses, so an acknowledgement counts as
//! confirmed only once the broker answered it. The broker serves only its first connection unless a
//! test says otherwise: a later one, such as a reconnection, is accepted and never answered, as a
//! broker the client cannot reach would leave it.

use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet},
    num::{NonZeroU32, NonZeroUsize},
    pin::Pin,
    time::Duration,
};

use futures_util::{SinkExt as _, StreamExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector::{
    BrokerIngestorConnector, IngestorBatch, IngestorBatchRequest, IngestorConnector, IngestorError,
    IngestorHost, IngestorMessage, IngestorReadCancellation, IngestorResult, IngestorResume,
    OutwardTlsPolicy,
};
use nervix_connector_fake::FakeIngestorHost;
use nervix_models::{
    ClientConfigEntry, ConnectorKind, ExternalPartitionRead, ExternalPartitionSet,
    PulsarSubscription, PulsarSubscriptionName, PulsarSubscriptionOwnership,
    PulsarSubscriptionType, PulsarTopicName,
};
use nervix_primitives::{
    net::{TcpListener, TcpStream},
    sync::{Arc, Mutex, Notify, mpsc},
    time::{Instant, sleep, timeout},
};
use pulsar::{
    Error as PulsarError, SubType as PulsarSubType,
    error::{
        ConnectionError as PulsarConnectionError, ConsumerError as PulsarConsumerError,
        ServiceDiscoveryError as PulsarServiceDiscoveryError,
    },
    message::{
        Codec as PulsarCodec, Message as PulsarFrame, Payload as PulsarPayload,
        proto::{
            BaseCommand, CommandAckResponse, CommandConnected, CommandError,
            CommandLookupTopicResponse, CommandMessage, CommandPartitionedTopicMetadataResponse,
            CommandPong, CommandSuccess, MessageIdData, MessageMetadata,
            base_command::Type as CommandType,
            command_lookup_topic_response::LookupType as TopicLookupType,
            command_partitioned_topic_metadata_response::LookupType as PartitionLookupType,
        },
    },
};
use tokio_util::codec::Framed;

use super::{
    DURABLE_SUBSCRIPTION_EXISTS, PulsarAckReceipts, PulsarClientError, PulsarIngestorConnection,
    PulsarIngestorSubscription, PulsarRefusal, PulsarServerError, PulsarSubscriptionRemoval,
    PulsarTopicIngestor, PulsarTopicIngestorError, PulsarTopicIngestorPlan,
    PulsarTopicIngestorPosition, PulsarTopicIngestorSettings, PulsarUnresolvedRequest,
    RefusedFrame, resume_failure,
};

const TOPIC: &str = "persistent://public/default/orders";
const FIRST_PARTITION: &str = "persistent://public/default/orders-partition-0";
const SECOND_PARTITION: &str = "persistent://public/default/orders-partition-1";
const PARTITION_COUNT: NonZeroU32 = NonZeroU32::new(2).expect("two partitions are nonzero");
const PARTITIONED_BATCH_SIZE: NonZeroUsize =
    NonZeroUsize::new(3).expect("three messages are nonzero");

/// The client's operation timeout in these tests, which bounds every answer the consumer awaits.
const OPERATION_TIMEOUT: Duration = Duration::from_millis(500);

/// How long a test waits for something the broker or the ingestor reports.
const DEADLINE: Duration = Duration::from_secs(30);

/// How the broker answers an acknowledgement.
#[derive(Clone, Debug)]
enum AckAnswer {
    /// The broker confirms it.
    Confirm,
    /// The broker confirms it after the test releases the answer.
    ConfirmAfter(Arc<Notify>),
    /// The broker refuses it with this server error and reason.
    Refuse(PulsarServerError, &'static str),
    /// The broker never answers it, as a broker does for a consumer it no longer knows.
    Ignore,
    /// The broker closes the connection that carried it.
    CloseConnection,
}

impl AckAnswer {
    async fn receipt(&self, consumer_id: u64, request_id: u64) -> Option<PulsarFrame> {
        match self {
            Self::Confirm => {}
            Self::ConfirmAfter(release) => release.notified().await,
            Self::Refuse(error, reason) => {
                return Some(LoopbackBroker::ack_refusal(
                    consumer_id,
                    request_id,
                    *error,
                    reason,
                ));
            }
            Self::Ignore | Self::CloseConnection => return None,
        }
        Some(LoopbackBroker::ack_confirmation(consumer_id, request_id))
    }
}

/// What the broker received from the consumer, in the order it arrived.
#[derive(Debug, PartialEq, Eq)]
enum Received {
    /// One acknowledgement command and the topic of the consumer that sent it.
    Ack {
        topic: String,
        message_ids: Vec<MessageIdData>,
        carried_request_id: bool,
    },
    /// One redelivery request and the topic of the consumer that sent it.
    Redelivery {
        topic: String,
        message_ids: Vec<MessageIdData>,
    },
    /// A connection after the first, such as one a reconnection opened.
    Reconnection,
}

impl Received {
    fn ack_with_receipt(topic: &str, entries: &[u64]) -> Self {
        Self::Ack {
            topic: topic.to_owned(),
            message_ids: entries.iter().copied().map(message_id).collect(),
            carried_request_id: true,
        }
    }
}

/// How the broker answers a subscribe command, or an unsubscribe.
#[derive(Clone, Copy, Debug)]
enum CommandAnswer {
    /// The broker carries it out.
    Accept,
    /// The broker refuses it with this server error and reason.
    Refuse(PulsarServerError, &'static str),
}

/// How the broker answers the subscription commands of the consumers it serves.
#[derive(Clone, Copy, Debug)]
struct SubscriptionAnswers {
    /// How it answers a non-durable subscribe, whose refusal can say that a durable subscription
    /// of the same name exists.
    non_durable: CommandAnswer,
    unsubscribe: CommandAnswer,
    /// How it answers a consumer's close.
    close: CommandAnswer,
    /// The refusal it answers the first durable subscribes with, and how many of them it refuses.
    /// A later durable subscribe is accepted.
    durable_refusal: Option<(PulsarServerError, &'static str, u32)>,
}

impl SubscriptionAnswers {
    /// Answers for a subscription that does not exist and is removed when asked.
    const ABSENT: Self = Self {
        non_durable: CommandAnswer::Accept,
        unsubscribe: CommandAnswer::Accept,
        close: CommandAnswer::Accept,
        durable_refusal: None,
    };
    /// Answers for a subscription an operator provisioned, as the broker refuses a non-durable
    /// subscribe of its name.
    const PROVISIONED: Self = Self {
        non_durable: CommandAnswer::Refuse(
            PulsarServerError::NotAllowedError,
            "Durable subscription with the same name already exists.",
        ),
        unsubscribe: CommandAnswer::Accept,
        close: CommandAnswer::Accept,
        durable_refusal: None,
    };

    /// Answers for a subscription a broker refuses the first `refusals` durable subscribes of.
    const fn refusing(error: PulsarServerError, reason: &'static str, refusals: u32) -> Self {
        Self {
            durable_refusal: Some((error, reason, refusals)),
            ..Self::ABSENT
        }
    }

    /// Answers for a subscription whose consumers the broker refuses to close.
    const fn refusing_close(error: PulsarServerError, reason: &'static str) -> Self {
        Self {
            close: CommandAnswer::Refuse(error, reason),
            ..Self::ABSENT
        }
    }
}

/// A subscription command the broker received, in the order consumers sent them.
#[derive(Clone, Debug, PartialEq, Eq)]
enum SubscriptionCommand {
    Subscribe {
        durable: bool,
        consumer_name: Option<String>,
        subscription_type: PulsarSubType,
    },
    Unsubscribe,
    CloseConsumer,
}

/// What the broker tells a test it received, on two channels: the acknowledgements and redelivery
/// requests of the consumer it serves, and the subscription commands of every consumer.
struct Observed {
    /// The number of the connection, which tells the consumers of different ones apart.
    connection: u64,
    received: mpsc::UnboundedSender<Received>,
    subscriptions: mpsc::UnboundedSender<SubscriptionCommand>,
}

/// The durable consumers connected to one subscription, each by the connection it joined through and
/// the id it has there. Pulsar refuses to unsubscribe while another consumer is connected.
#[derive(Clone, Default)]
struct Occupants(Arc<Mutex<Occupancy>>);

#[derive(Default)]
struct Occupancy {
    connected: std::collections::BTreeSet<(u64, u64)>,
    /// How many consumers ever joined, which says how far the test's removals have come.
    joins: usize,
}

impl Occupants {
    async fn join(&self, consumer: (u64, u64)) {
        let mut occupancy = self.0.lock().await;
        occupancy.connected.insert(consumer);
        occupancy.joins += 1;
    }

    async fn leave(&self, consumer: (u64, u64)) {
        self.0.lock().await.connected.remove(&consumer);
    }

    async fn occupied_beside(&self, consumer: (u64, u64)) -> bool {
        self.0
            .lock()
            .await
            .connected
            .iter()
            .any(|occupant| *occupant != consumer)
    }

    /// Waits until `joins` consumers joined.
    async fn joined(&self, joins: usize) {
        while self.0.lock().await.joins < joins {
            nervix_primitives::task::consume_budget().await;
            sleep(Duration::from_millis(5)).await;
        }
    }
}

/// Which of the connections a client opens the broker serves, and how it answers them.
#[derive(Clone)]
enum ServedConnections {
    /// The first one only: a later one, such as a reconnection, is accepted and never answered.
    First,
    /// Every one, such as the one each of several removals opens.
    Every,
    /// Every one, of consumers that occupy one subscription. The broker answers an unsubscribe once
    /// `joins` consumers have joined, and refuses it while another one is connected.
    Occupied { joins: usize, occupants: Occupants },
    /// Every one, answering only the handshake, as a broker that stops answering does.
    Handshake,
    /// Every one, whose handshake announces `bytes` as the broker's maximum message size.
    Announcing { bytes: i32 },
}

impl ServedConnections {
    /// The maximum message size each handshake announces, when the broker announces one.
    fn announced_max_message_size(&self) -> Option<i32> {
        match self {
            Self::Announcing { bytes } => Some(*bytes),
            Self::First | Self::Every | Self::Occupied { .. } | Self::Handshake => None,
        }
    }

    /// Whether the broker answers nothing after a connection's handshake.
    fn stops_answering(&self) -> bool {
        matches!(self, Self::Handshake)
    }

    /// Records that `consumer` joined the subscription, when its consumers occupy it.
    async fn joined(&self, consumer: (u64, u64)) {
        if let Self::Occupied { occupants, .. } = self {
            occupants.join(consumer).await;
        }
    }

    /// Records that `consumer` left the subscription, when its consumers occupy it.
    async fn left(&self, consumer: (u64, u64)) {
        if let Self::Occupied { occupants, .. } = self {
            occupants.leave(consumer).await;
        }
    }

    /// How the broker answers `consumer`'s unsubscribe, when it refuses one while another consumer is
    /// connected; otherwise `answer`.
    async fn unsubscribe_answer(
        &self,
        consumer: (u64, u64),
        answer: CommandAnswer,
    ) -> CommandAnswer {
        let Self::Occupied { joins, occupants } = self else {
            return answer;
        };
        occupants.joined(*joins).await;
        if occupants.occupied_beside(consumer).await {
            return CommandAnswer::Refuse(
                PulsarServerError::MetadataError,
                "Unconnected or shared consumer attempting to unsubscribe",
            );
        }
        occupants.leave(consumer).await;
        answer
    }
}

/// The message a loopback delivery carries before a real consumer id is selected.
#[derive(Clone)]
struct Delivery {
    entry_id: u64,
    redelivery_count: Option<u32>,
    metadata: MessageMetadata,
    /// The body, where it is not the standard JSON record of its entry.
    data: Option<Vec<u8>>,
}

impl Delivery {
    fn standard(entry_id: u64) -> Self {
        Self {
            entry_id,
            redelivery_count: Some(0),
            metadata: MessageMetadata {
                producer_name: "loopback-producer".to_owned(),
                sequence_id: entry_id,
                publish_time: 1,
                ..Default::default()
            },
            data: None,
        }
    }

    /// A delivery whose body is `bytes` long.
    fn sized(entry_id: u64, bytes: usize) -> Self {
        Self {
            data: Some(vec![b' '; bytes]),
            ..Self::standard(entry_id)
        }
    }

    fn frame(&self, consumer_id: u64) -> PulsarFrame {
        PulsarFrame {
            command: BaseCommand {
                r#type: i32::from(CommandType::Message),
                message: Some(CommandMessage {
                    consumer_id,
                    message_id: message_id(self.entry_id),
                    redelivery_count: self.redelivery_count,
                    ..Default::default()
                }),
                ..Default::default()
            },
            payload: Some(PulsarPayload {
                metadata: self.metadata.clone(),
                data: match &self.data {
                    Some(data) => data.clone(),
                    None => format!("{{\"user_id\":{}}}", self.entry_id).into_bytes(),
                },
            }),
        }
    }
}

/// Deliveries and acknowledgement answers for one topic or partition.
#[derive(Clone)]
struct TopicFixture {
    deliveries: Vec<Delivery>,
    answer: AckAnswer,
}

/// The topics this broker serves.
#[derive(Clone)]
enum BrokerTopics {
    Unpartitioned(TopicFixture),
    Partitioned {
        first: TopicFixture,
        second: TopicFixture,
    },
}

impl BrokerTopics {
    fn empty() -> Self {
        Self::Unpartitioned(TopicFixture {
            deliveries: Vec::new(),
            answer: AckAnswer::Confirm,
        })
    }

    fn partition_count(&self, topic: &str) -> u32 {
        match self {
            Self::Partitioned { .. } if topic == TOPIC => PARTITION_COUNT.get(),
            _ => 0,
        }
    }

    fn fixture_for(&self, topic: &str) -> &TopicFixture {
        match (self, topic) {
            (Self::Unpartitioned(fixture), _) => fixture,
            (Self::Partitioned { first, .. }, FIRST_PARTITION) => first,
            (Self::Partitioned { second, .. }, SECOND_PARTITION) => second,
            (Self::Partitioned { .. }, _) => panic!("the broker has no partition named {topic}"),
        }
    }
}

/// A Pulsar broker on loopback that serves shared-subscription consumers. It delivers each topic's
/// messages when its first durable consumer asks for them and reports the commands it receives.
struct LoopbackBroker {
    service_url: String,
    received: mpsc::UnboundedReceiver<Received>,
    subscriptions: mpsc::UnboundedReceiver<SubscriptionCommand>,
}

impl LoopbackBroker {
    async fn start(messages: u64, answer: AckAnswer) -> Self {
        Self::start_with(messages, answer, SubscriptionAnswers::ABSENT).await
    }

    async fn start_with(
        messages: u64,
        answer: AckAnswer,
        subscriptions: SubscriptionAnswers,
    ) -> Self {
        let deliveries = (0..messages).map(Delivery::standard).collect();
        Self::start_deliveries(deliveries, answer, subscriptions).await
    }

    async fn start_deliveries(
        deliveries: Vec<Delivery>,
        answer: AckAnswer,
        subscriptions: SubscriptionAnswers,
    ) -> Self {
        Self::start_serving(
            BrokerTopics::Unpartitioned(TopicFixture { deliveries, answer }),
            subscriptions,
            ServedConnections::First,
        )
        .await
    }

    /// Serves both partitions from the same broker. Entries 0 and 2 belong to partition 0, so
    /// settling the entries in number order interleaves partitions.
    async fn start_partitioned(first: AckAnswer, second: AckAnswer) -> Self {
        let topics = BrokerTopics::Partitioned {
            first: TopicFixture {
                deliveries: vec![Delivery::standard(0), Delivery::standard(2)],
                answer: first,
            },
            second: TopicFixture {
                deliveries: vec![Delivery::standard(1)],
                answer: second,
            },
        };
        Self::start_serving(
            topics,
            SubscriptionAnswers::ABSENT,
            ServedConnections::First,
        )
        .await
    }

    /// Serves the connection of every removal, and refuses an unsubscribe while another consumer of
    /// the subscription is connected, once `joins` consumers joined it.
    async fn start_occupied(joins: usize) -> Self {
        Self::start_serving(
            BrokerTopics::empty(),
            SubscriptionAnswers::ABSENT,
            ServedConnections::Occupied {
                joins,
                occupants: Occupants::default(),
            },
        )
        .await
    }

    /// Serves the connection of every removal, and answers every unsubscribe with `answers`.
    async fn start_removals(answers: SubscriptionAnswers) -> Self {
        Self::start_serving(BrokerTopics::empty(), answers, ServedConnections::Every).await
    }

    /// Serves the handshake of every connection, and answers nothing after it.
    async fn start_silent_after_handshake() -> Self {
        Self::start_serving(
            BrokerTopics::empty(),
            SubscriptionAnswers::ABSENT,
            ServedConnections::Handshake,
        )
        .await
    }

    /// Announces `bytes` as its maximum message size and delivers `deliveries`, as a broker whose
    /// limit was lowered after they were stored does.
    async fn start_announcing(deliveries: Vec<Delivery>, bytes: i32) -> Self {
        Self::start_serving(
            BrokerTopics::Unpartitioned(TopicFixture {
                deliveries,
                answer: AckAnswer::Confirm,
            }),
            SubscriptionAnswers::ABSENT,
            ServedConnections::Announcing { bytes },
        )
        .await
    }

    async fn start_serving(
        topics: BrokerTopics,
        subscriptions: SubscriptionAnswers,
        served: ServedConnections,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("a loopback port is available");
        let addr = listener
            .local_addr()
            .expect("a bound listener has an address");
        let service_url = format!("pulsar://{addr}");
        let (received_tx, received) = mpsc::unbounded_channel();
        let (subscriptions_tx, subscriptions_rx) = mpsc::unbounded_channel();
        let lookup_url = service_url.clone();
        nervix_primitives::task::spawn(async move {
            let mut connections = 0;
            loop {
                nervix_primitives::task::consume_budget().await;
                let Ok((connection, _)) = listener.accept().await else {
                    return;
                };
                connections += 1;
                let serves = match &served {
                    ServedConnections::First => connections == 1,
                    ServedConnections::Every
                    | ServedConnections::Occupied { .. }
                    | ServedConnections::Handshake
                    | ServedConnections::Announcing { .. } => true,
                };
                if serves {
                    let observed = Observed {
                        connection: connections,
                        received: received_tx.clone(),
                        subscriptions: subscriptions_tx.clone(),
                    };
                    nervix_primitives::task::spawn(Self::serve(
                        Framed::new(connection, PulsarCodec::default()),
                        lookup_url.clone(),
                        topics.clone(),
                        subscriptions,
                        served.clone(),
                        observed,
                    ));
                    continue;
                }
                if received_tx.send(Received::Reconnection).is_err() {
                    return;
                }
                nervix_primitives::task::spawn(Self::hold_unanswered(connection));
            }
        });
        Self {
            service_url,
            received,
            subscriptions: subscriptions_rx,
        }
    }

    async fn serve(
        mut connection: Framed<TcpStream, PulsarCodec>,
        service_url: String,
        topics: BrokerTopics,
        subscriptions: SubscriptionAnswers,
        served: ServedConnections,
        observed: Observed,
    ) {
        let mut delivered = BTreeSet::new();
        // Only a durable consumer reads the messages: a non-durable probe is closed unread.
        let mut durable_consumers = BTreeMap::new();
        let mut durable_refusal = subscriptions.durable_refusal;
        while let Some(Ok(frame)) = connection.next().await {
            nervix_primitives::task::consume_budget().await;
            let command = frame.command;
            let mut replies = Vec::new();
            if command.connect.is_some() {
                replies.push(Self::connected(served.announced_max_message_size()));
            } else if served.stops_answering() {
                // Nothing is answered after the handshake.
            } else if let Some(request) = command.partition_metadata {
                let partitions = topics.partition_count(&request.topic);
                replies.push(Self::partition_metadata(request.request_id, partitions));
            } else if let Some(request) = command.lookup_topic {
                replies.push(Self::served_here(&service_url, request.request_id));
            } else if let Some(request) = command.subscribe {
                let durable = request.durable.unwrap_or(true);
                let subscription_type = PulsarSubType::try_from(request.sub_type)
                    .expect("the client sends a subscription type the protocol names");
                let subscribed = SubscriptionCommand::Subscribe {
                    durable,
                    consumer_name: request.consumer_name,
                    subscription_type,
                };
                if observed.subscriptions.send(subscribed).is_err() {
                    return;
                }
                let answer = match (durable, durable_refusal) {
                    (false, _) => subscriptions.non_durable,
                    (true, Some((error, reason, refusals))) if refusals > 0 => {
                        durable_refusal = Some((error, reason, refusals - 1));
                        CommandAnswer::Refuse(error, reason)
                    }
                    (true, _) => {
                        durable_consumers.insert(request.consumer_id, request.topic);
                        served
                            .joined((observed.connection, request.consumer_id))
                            .await;
                        CommandAnswer::Accept
                    }
                };
                replies.push(Self::answer(request.request_id, answer));
            } else if let Some(request) = command.unsubscribe {
                if observed
                    .subscriptions
                    .send(SubscriptionCommand::Unsubscribe)
                    .is_err()
                {
                    return;
                }
                let consumer = (observed.connection, request.consumer_id);
                let unsubscribe = served
                    .unsubscribe_answer(consumer, subscriptions.unsubscribe)
                    .await;
                replies.push(Self::answer(request.request_id, unsubscribe));
            } else if let Some(flow) = command.flow {
                if let Some(topic) = durable_consumers.get(&flow.consumer_id)
                    && delivered.insert(topic.clone())
                {
                    replies.extend(
                        topics
                            .fixture_for(topic)
                            .deliveries
                            .iter()
                            .map(|delivery| delivery.frame(flow.consumer_id)),
                    );
                }
            } else if let Some(ack) = command.ack {
                let topic = durable_consumers
                    .get(&ack.consumer_id)
                    .expect("the acknowledging consumer subscribed to a topic");
                let acknowledged = Received::Ack {
                    topic: topic.clone(),
                    message_ids: ack.message_id,
                    carried_request_id: ack.request_id.is_some(),
                };
                if observed.received.send(acknowledged).is_err() {
                    return;
                }
                let answer = &topics.fixture_for(topic).answer;
                if let AckAnswer::CloseConnection = answer {
                    return;
                }
                if let Some(request_id) = ack.request_id {
                    replies.extend(answer.receipt(ack.consumer_id, request_id).await);
                }
            } else if let Some(redelivery) = command.redeliver_unacknowledged_messages {
                let topic = durable_consumers
                    .get(&redelivery.consumer_id)
                    .expect("the redelivery consumer subscribed to a topic");
                let requested = Received::Redelivery {
                    topic: topic.clone(),
                    message_ids: redelivery.message_ids,
                };
                if observed.received.send(requested).is_err() {
                    return;
                }
            } else if let Some(request) = command.close_consumer {
                if observed
                    .subscriptions
                    .send(SubscriptionCommand::CloseConsumer)
                    .is_err()
                {
                    return;
                }
                // A consumer whose close the broker refuses stays connected to the subscription.
                if let CommandAnswer::Accept = subscriptions.close {
                    durable_consumers.remove(&request.consumer_id);
                    served
                        .left((observed.connection, request.consumer_id))
                        .await;
                }
                replies.push(Self::answer(request.request_id, subscriptions.close));
            } else if command.ping.is_some() {
                replies.push(Self::pong());
            }
            for reply in replies {
                if connection.send(reply).await.is_err() {
                    return;
                }
            }
        }
    }

    /// Reads what a later connection writes and never answers it, so the client's handshake on it
    /// waits for its connection timeout.
    async fn hold_unanswered(connection: TcpStream) {
        let mut connection = Framed::new(connection, PulsarCodec::default());
        while let Some(Ok(_)) = connection.next().await {
            nervix_primitives::task::consume_budget().await;
        }
    }

    fn frame(command: BaseCommand) -> PulsarFrame {
        PulsarFrame {
            command,
            payload: None,
        }
    }

    fn connected(max_message_size: Option<i32>) -> PulsarFrame {
        Self::frame(BaseCommand {
            r#type: i32::from(CommandType::Connected),
            connected: Some(CommandConnected {
                server_version: "loopback".to_string(),
                protocol_version: Some(12),
                max_message_size,
            }),
            ..Default::default()
        })
    }

    fn partition_metadata(request_id: u64, partitions: u32) -> PulsarFrame {
        Self::frame(BaseCommand {
            r#type: i32::from(CommandType::PartitionedMetadataResponse),
            partition_metadata_response: Some(CommandPartitionedTopicMetadataResponse {
                partitions: Some(partitions),
                request_id,
                response: Some(i32::from(PartitionLookupType::Success)),
                ..Default::default()
            }),
            ..Default::default()
        })
    }

    fn served_here(service_url: &str, request_id: u64) -> PulsarFrame {
        Self::frame(BaseCommand {
            r#type: i32::from(CommandType::LookupResponse),
            lookup_topic_response: Some(CommandLookupTopicResponse {
                broker_service_url: Some(service_url.to_string()),
                response: Some(i32::from(TopicLookupType::Connect)),
                request_id,
                authoritative: Some(true),
                proxy_through_service_url: Some(false),
                ..Default::default()
            }),
            ..Default::default()
        })
    }

    fn success(request_id: u64) -> PulsarFrame {
        Self::frame(BaseCommand {
            r#type: i32::from(CommandType::Success),
            success: Some(CommandSuccess {
                request_id,
                schema: None,
            }),
            ..Default::default()
        })
    }

    /// The broker's answer to the request `request_id`: its success, or the refusal `answer`
    /// names.
    fn answer(request_id: u64, answer: CommandAnswer) -> PulsarFrame {
        let CommandAnswer::Refuse(error, reason) = answer else {
            return Self::success(request_id);
        };
        Self::frame(BaseCommand {
            r#type: i32::from(CommandType::Error),
            error: Some(CommandError {
                request_id,
                error: i32::from(error),
                message: reason.to_string(),
            }),
            ..Default::default()
        })
    }

    fn ack_confirmation(consumer_id: u64, request_id: u64) -> PulsarFrame {
        Self::frame(BaseCommand {
            r#type: i32::from(CommandType::AckResponse),
            ack_response: Some(CommandAckResponse {
                consumer_id,
                request_id: Some(request_id),
                ..Default::default()
            }),
            ..Default::default()
        })
    }

    fn ack_refusal(
        consumer_id: u64,
        request_id: u64,
        error: PulsarServerError,
        reason: &str,
    ) -> PulsarFrame {
        Self::frame(BaseCommand {
            r#type: i32::from(CommandType::AckResponse),
            ack_response: Some(CommandAckResponse {
                consumer_id,
                error: Some(i32::from(error)),
                message: Some(reason.to_string()),
                request_id: Some(request_id),
                ..Default::default()
            }),
            ..Default::default()
        })
    }

    fn pong() -> PulsarFrame {
        Self::frame(BaseCommand {
            r#type: i32::from(CommandType::Pong),
            pong: Some(CommandPong {}),
            ..Default::default()
        })
    }

    /// The next thing the broker received from the consumer.
    async fn next_received(&mut self) -> Received {
        timeout(DEADLINE, self.received.recv())
            .await
            .expect("the broker receives the consumer's next command")
            .expect("the broker keeps listening while the test runs")
    }

    /// Drives the ingestor until the broker sees the next command while acknowledgement is pending.
    async fn command_before_acknowledging(
        &mut self,
        acknowledging: Pin<&mut impl Future<Output = IngestorResult<()>>>,
    ) -> Received {
        nervix_primitives::select! {
            biased;
            result = acknowledging => panic!("acknowledging finished before the broker answered: {result:?}"),
            command = self.next_received() => command,
        }
    }

    /// The next subscription command the broker received from any consumer.
    async fn next_subscription_command(&mut self) -> SubscriptionCommand {
        timeout(DEADLINE, self.subscriptions.recv())
            .await
            .expect("the broker receives the next subscription command")
            .expect("the broker keeps listening while the test runs")
    }

    /// The client entries of an ingestor that reads through this broker.
    fn config(&self) -> Vec<ClientConfigEntry> {
        vec![ClientConfigEntry {
            key: "addr".to_string(),
            value: self.service_url.clone(),
        }]
    }
}

/// The id of the loopback broker's message at `entry_id`.
fn message_id(entry_id: u64) -> MessageIdData {
    MessageIdData {
        ledger_id: 7,
        entry_id,
        ..Default::default()
    }
}

/// The handle a test opens, resumes and reads its ingestor with.
fn host() -> IngestorHost {
    FakeIngestorHost::default().host()
}

/// The ingestor of one instance under an `ACK` mode, subscribed on `broker` through a client whose
/// operation timeout is short enough for a test to outlast.
async fn open(broker: &LoopbackBroker, host: &IngestorHost) -> PulsarTopicIngestor {
    open_with(broker, host, PulsarAckReceipts::Awaited).await
}

async fn open_with(
    broker: &LoopbackBroker,
    host: &IngestorHost,
    ack_receipts: PulsarAckReceipts,
) -> PulsarTopicIngestor {
    let plan = plan(
        broker,
        ack_receipts,
        PulsarSubscriptionOwnership::Ingestor {
            start_at: nervix_models::IngestStartPosition::Earliest,
        },
    );
    resume_plan(plan, host, OPERATION_TIMEOUT).await
}

async fn open_partitioned(broker: &LoopbackBroker, host: &IngestorHost) -> PulsarTopicIngestor {
    let mut plan = plan(
        broker,
        PulsarAckReceipts::Awaited,
        PulsarSubscriptionOwnership::Ingestor {
            start_at: nervix_models::IngestStartPosition::Earliest,
        },
    );
    plan.assignment = Some(ExternalPartitionRead::All(
        ExternalPartitionSet::Partitioned(PARTITION_COUNT),
    ));
    resume_plan(plan, host, DEADLINE).await
}

async fn resume_plan(
    plan: PulsarTopicIngestorPlan,
    host: &IngestorHost,
    operation_timeout: Duration,
) -> PulsarTopicIngestor {
    let mut ingestor =
        PulsarTopicIngestor::prepare(plan, &host.tls_policy(), 0, Some(operation_timeout))
            .assured("the loopback address is valid");
    ingestor
        .resume(host)
        .await
        .assured("the loopback broker serves the subscription");
    ingestor
}

/// The plan of an ingestor reading a subscription on the loopback broker.
fn plan(
    broker: &LoopbackBroker,
    ack_receipts: PulsarAckReceipts,
    ownership: PulsarSubscriptionOwnership,
) -> PulsarTopicIngestorPlan {
    let topic = topic();
    PulsarTopicIngestorPlan::new(PulsarTopicIngestorSettings {
        assignment: None,
        config: Cow::Owned(broker.config()),
        topic: &topic,
        subscription: subscription(ownership),
        consumer_name: "orders".to_string(),
        ack_receipts,
    })
}

/// The subscription every test ingestor reads through, owned as `ownership` says.
fn subscription(ownership: PulsarSubscriptionOwnership) -> PulsarSubscription {
    PulsarSubscription {
        name: PulsarSubscriptionName::parse("orders-ingestor")
            .expect("the test subscription is a valid Pulsar subscription name"),
        ownership,
        kind: PulsarSubscriptionType::Shared,
    }
}

/// The topic every test ingestor reads.
fn topic() -> PulsarTopicName {
    PulsarTopicName::parse(TOPIC).expect("the test topic is a valid Pulsar topic name")
}

/// The settings that remove the owned subscription of an ingestor on the broker `config` names.
fn removal_settings<'a>(
    config: &'a [ClientConfigEntry],
    topic: &'a PulsarTopicName,
) -> PulsarTopicIngestorSettings<'a> {
    PulsarTopicIngestorSettings {
        assignment: None,
        config: Cow::Borrowed(config),
        topic,
        subscription: subscription(PulsarSubscriptionOwnership::Ingestor {
            start_at: nervix_models::IngestStartPosition::Earliest,
        }),
        consumer_name: "orders".to_string(),
        ack_receipts: PulsarAckReceipts::Awaited,
    }
}

/// Removes the subscription `settings` declare within `budget`, alone, as one retired ingestor's
/// removal is.
async fn remove_within(
    settings: PulsarTopicIngestorSettings<'_>,
    budget: Duration,
) -> Result<(), error_stack::Report<PulsarTopicIngestorError>> {
    let tls_policy = OutwardTlsPolicy::default();
    let connecting = PulsarSubscriptionRemoval::connect_within(settings, budget, &tls_policy);
    PulsarSubscriptionRemoval::remove_each(vec![connecting])
        .await
        .into_iter()
        .next()
        .assured("one removal has one outcome")
}

/// Removes at once, each through its client's entries and within its budget, the subscription of one
/// topic that several ingestors owned.
async fn remove_each_within(
    removals: &[(&[ClientConfigEntry], Duration)],
) -> Vec<Result<(), error_stack::Report<PulsarTopicIngestorError>>> {
    let topic = topic();
    let tls_policy = OutwardTlsPolicy::default();
    let connecting = removals
        .iter()
        .map(|(config, budget)| {
            PulsarSubscriptionRemoval::connect_within(
                removal_settings(config, &topic),
                *budget,
                &tls_policy,
            )
        })
        .collect();
    PulsarSubscriptionRemoval::remove_each(connecting).await
}

/// The positions of the first `count` messages the ingestor reads.
async fn read(
    ingestor: &mut PulsarTopicIngestor,
    host: &IngestorHost,
    count: usize,
) -> Vec<PulsarTopicIngestorPosition> {
    let mut positions = Vec::new();
    while positions.len() < count {
        let request = IngestorBatchRequest {
            max_messages: std::num::NonZeroUsize::MIN,
            batch_timeout: None,
        };
        let batch = timeout(
            DEADLINE,
            ingestor.next_batch(host, request, &IngestorReadCancellation::new()),
        )
        .await
        .expect("the ingestor reads the broker's next message")
        .expect("the loopback broker delivers its messages");
        let IngestorBatch::Messages(messages) = batch else {
            panic!("an open ingestor reads messages");
        };
        positions.extend(messages.iter().map(|message| message.position().clone()));
    }
    positions
}

/// Reads one batch through the production ingestor and interleaves the two partitions for
/// settlement independently of which consumer was ready to deliver first.
async fn read_partitioned_batch(
    ingestor: &mut PulsarTopicIngestor,
    host: &IngestorHost,
) -> Vec<PulsarTopicIngestorPosition> {
    let request = IngestorBatchRequest {
        max_messages: PARTITIONED_BATCH_SIZE,
        batch_timeout: Some(DEADLINE),
    };
    let batch = timeout(
        DEADLINE,
        ingestor.next_batch(host, request, &IngestorReadCancellation::new()),
    )
    .await
    .expect("the ingestor reads all three messages from the two partitions")
    .expect("the loopback broker delivers the partitioned batch");
    let IngestorBatch::Messages(messages) = batch else {
        panic!("an open ingestor reads messages");
    };
    assert_eq!(messages.len(), PARTITIONED_BATCH_SIZE.get());
    let mut positions: Vec<_> = messages
        .iter()
        .map(|message| message.position().clone())
        .collect();
    positions.sort_by_key(|position| position.message_id.entry_id);
    positions
}

/// How long a test lets the consumer receive before it reads again.
const RECEIVE_INTERVAL: Duration = Duration::from_millis(10);

#[nervix_primitives::test]
async fn a_frame_above_the_announced_size_fails_the_read_as_misconfigured_and_ends_the_consumer() {
    // A broker whose announced limit was lowered after it stored a message of 64 KiB: the client
    // reads at most the 1 KiB it announces and 10 KiB of room for the frame's command and metadata.
    let broker = LoopbackBroker::start_announcing(
        vec![Delivery::standard(0), Delivery::sized(1, 64 * 1024)],
        1024,
    )
    .await;
    let host = host();
    let mut ingestor = open(&broker, &host).await;
    let request = || IngestorBatchRequest {
        max_messages: std::num::NonZeroUsize::MIN,
        batch_timeout: None,
    };

    let batch = timeout(
        DEADLINE,
        ingestor.next_batch(&host, request(), &IngestorReadCancellation::new()),
    )
    .await
    .assured("the loopback broker delivers its first message")
    .assured("a frame within the announced size is read");
    let IngestorBatch::Messages(messages) = batch else {
        panic!("an open ingestor reads messages");
    };
    assert_eq!(messages.len(), 1);

    let read = timeout(
        DEADLINE,
        ingestor.next_batch(&host, request(), &IngestorReadCancellation::new()),
    )
    .await
    .assured("the refused frame ends the read");
    let Err(error) = read else {
        panic!("a frame above the announced size is refused");
    };
    assert!(
        matches!(error.current_context(), IngestorError::Misconfigured { .. }),
        "{error:?}"
    );
    let refused = error
        .downcast_ref::<PulsarTopicIngestorError>()
        .assured("the ingestor names the refused frame");
    let PulsarTopicIngestorError::FrameTooLarge {
        size,
        max_frame_size,
    } = refused
    else {
        panic!("the refusal names both sizes: {error:?}");
    };
    assert_eq!(*max_frame_size, 1024 + 10 * 1024);
    assert!(*size > 64 * 1024, "{size}");

    let next = timeout(
        DEADLINE,
        ingestor.next_batch(&host, request(), &IngestorReadCancellation::new()),
    )
    .await
    .assured("a read after the refusal answers at once")
    .assured("the ingestor asks to resume");
    assert!(
        matches!(next, IngestorBatch::ResumeRequired),
        "a consumer that would read the same message again is not kept"
    );
}

/// An `ACK` mode acknowledges a message before it reads the next one, so the acknowledgement is
/// what finds the consumer stopped by the refused frame behind it: it reports the refusal, the
/// redelivery request after it needs none, and the next read resumes.
#[nervix_primitives::test]
async fn an_acknowledgement_after_a_refused_frame_reports_the_refusal_and_the_next_read_resumes() {
    let broker = LoopbackBroker::start_announcing(
        vec![Delivery::standard(0), Delivery::sized(1, 64 * 1024)],
        1024,
    )
    .await;
    let host = host();
    let mut ingestor = open(&broker, &host).await;
    let positions = read(&mut ingestor, &host, 1).await;

    let acknowledged = timeout(DEADLINE, ingestor.acknowledge(&positions))
        .await
        .assured("the acknowledgement ends once its connection stopped");
    let error = acknowledged.expect_err("a stopped consumer confirms no acknowledgement");
    assert!(
        matches!(error.current_context(), IngestorError::Misconfigured { .. }),
        "{error:?}"
    );
    let refused = error
        .downcast_ref::<PulsarTopicIngestorError>()
        .assured("the ingestor names the refused frame");
    assert!(
        matches!(
            refused,
            PulsarTopicIngestorError::FrameTooLarge { max_frame_size, .. }
                if *max_frame_size == 1024 + 10 * 1024
        ),
        "{error:?}"
    );

    timeout(DEADLINE, ingestor.reject(&positions))
        .await
        .assured("the redelivery request ends at once")
        .assured("the broker delivers the message again once its connection is gone");
    let next = timeout(
        DEADLINE,
        ingestor.next_batch(
            &host,
            IngestorBatchRequest {
                max_messages: std::num::NonZeroUsize::MIN,
                batch_timeout: None,
            },
            &IngestorReadCancellation::new(),
        ),
    )
    .await
    .assured("a read after the refusal answers at once")
    .assured("the ingestor asks to resume");
    assert!(matches!(next, IngestorBatch::ResumeRequired));
}

/// A request can reach the connection after it refused a frame and before the consumer's engine
/// stopped, and then names the refusal itself: the ingestor keeps it, reports it from the
/// acknowledgement, asks the broker for nothing more and resumes on its next read.
#[nervix_primitives::test]
async fn a_request_that_names_the_refused_frame_leaves_the_ingestor_to_resume() {
    let broker = LoopbackBroker::start_announcing(vec![Delivery::standard(0)], 1024).await;
    let host = host();
    let mut ingestor = open(&broker, &host).await;
    let positions = read(&mut ingestor, &host, 1).await;
    let refusal = PulsarConsumerError::Connection(PulsarConnectionError::FrameTooLarge {
        size: 65_600,
        max_frame_size: 11_264,
    });

    assert_eq!(
        ingestor.refused_frame_behind(&refusal).await,
        Some(RefusedFrame {
            size: 65_600,
            max_frame_size: 11_264,
        })
    );

    let acknowledged = timeout(DEADLINE, ingestor.acknowledge(&positions))
        .await
        .assured("an acknowledgement after the refusal answers at once");
    let error = acknowledged.expect_err("a refused consumer confirms no acknowledgement");
    assert!(
        matches!(error.current_context(), IngestorError::Misconfigured { .. }),
        "{error:?}"
    );
    assert!(
        matches!(
            error.downcast_ref::<PulsarTopicIngestorError>(),
            Some(PulsarTopicIngestorError::FrameTooLarge {
                size: 65_600,
                max_frame_size: 11_264,
            })
        ),
        "{error:?}"
    );
    timeout(DEADLINE, ingestor.reject(&positions))
        .await
        .assured("the redelivery request ends at once")
        .assured("the broker delivers the message again once its connection is gone");
    let next = timeout(
        DEADLINE,
        ingestor.next_batch(
            &host,
            IngestorBatchRequest {
                max_messages: std::num::NonZeroUsize::MIN,
                batch_timeout: None,
            },
            &IngestorReadCancellation::new(),
        ),
    )
    .await
    .assured("a read after the refusal answers at once")
    .assured("the ingestor asks to resume");
    assert!(matches!(next, IngestorBatch::ResumeRequired));
}

#[test]
fn only_a_refused_frame_makes_a_failure_the_refusal() {
    let refused = PulsarTopicIngestorError::receive_failure(PulsarError::Connection(
        PulsarConnectionError::FrameTooLarge {
            size: 65_600,
            max_frame_size: 11_264,
        },
    ));
    assert_eq!(
        refused.current_context().refused_frame(),
        Some(RefusedFrame {
            size: 65_600,
            max_frame_size: 11_264,
        })
    );

    let disconnected = PulsarTopicIngestorError::receive_failure(PulsarError::Connection(
        PulsarConnectionError::Disconnected,
    ));
    assert!(matches!(
        disconnected.current_context(),
        PulsarTopicIngestorError::Receive
    ));
    assert!(disconnected.contains::<PulsarError>());
    assert_eq!(disconnected.current_context().refused_frame(), None);

    let request = PulsarConsumerError::Connection(PulsarConnectionError::FrameTooLarge {
        size: 65_600,
        max_frame_size: 11_264,
    });
    assert_eq!(
        RefusedFrame::of_request(&request),
        Some(RefusedFrame {
            size: 65_600,
            max_frame_size: 11_264,
        })
    );
    for other in [
        PulsarConsumerError::Closed,
        PulsarConsumerError::Connection(PulsarConnectionError::Disconnected),
    ] {
        assert_eq!(RefusedFrame::of_request(&other), None);
    }
}

/// A consumer's engine can take in messages before its connection refuses a frame, and the
/// refusal then waits behind them in the consumer's queue.
#[nervix_primitives::test]
async fn the_refusal_a_stopped_consumer_holds_is_found_behind_the_messages_it_took_in() {
    let refusal = || {
        PulsarError::Connection(PulsarConnectionError::FrameTooLarge {
            size: 65_600,
            max_frame_size: 11_264,
        })
    };
    let mut held = futures_util::stream::iter(vec![Ok(0), Ok(1), Err(refusal()), Ok(2)]);
    assert_eq!(
        RefusedFrame::among(&mut held).await,
        Some(RefusedFrame {
            size: 65_600,
            max_frame_size: 11_264,
        })
    );
    assert!(
        matches!(held.next().await, Some(Ok(2))),
        "the drain ends at the refusal"
    );

    let mut stopped_otherwise = futures_util::stream::iter(vec![
        Ok(0),
        Err(PulsarError::Connection(PulsarConnectionError::Disconnected)),
    ]);
    assert_eq!(RefusedFrame::among(&mut stopped_otherwise).await, None);

    let mut waiting = futures_util::stream::pending::<Result<u8, PulsarError>>();
    assert_eq!(
        RefusedFrame::among(&mut waiting).await,
        None,
        "a queue that holds nothing yet ends the drain without waiting"
    );
}

#[nervix_primitives::test]
async fn broker_redelivery_counts_reach_the_message_metadata_with_the_protocol_default() {
    use nervix_connector::{RetainedIngestMetadata, RetainedIngestMetadataValue as Value};

    let counts = [None, Some(0), Some(1), Some(u32::MAX)];
    let mut deliveries = Vec::new();
    for (index, count) in counts.into_iter().enumerate() {
        let entry = u64::try_from(index).assured("the four fixture deliveries fit u64");
        let mut delivery = Delivery::standard(entry);
        delivery.redelivery_count = count;
        deliveries.push(delivery);
    }
    let broker = LoopbackBroker::start_deliveries(
        deliveries,
        AckAnswer::Confirm,
        SubscriptionAnswers::ABSENT,
    )
    .await;
    let host = host();
    let mut ingestor = open(&broker, &host).await;
    for count in counts {
        nervix_primitives::task::consume_budget().await;
        let batch = timeout(
            DEADLINE,
            ingestor.next_batch(
                &host,
                IngestorBatchRequest {
                    max_messages: std::num::NonZeroUsize::MIN,
                    batch_timeout: None,
                },
                &IngestorReadCancellation::new(),
            ),
        )
        .await
        .assured("the loopback broker delivers the selected packet")
        .assured("each selected packet has representable metadata");
        let IngestorBatch::Messages(messages) = batch else {
            panic!("the packet must reach its message owner");
        };
        assert_eq!(messages.len(), 1);
        let captured = RetainedIngestMetadata::capture(messages[0].metadata().fields);
        let expected = match count {
            Some(count) => Value::I64(i64::from(count)),
            None => Value::I64(0),
        };
        assert_eq!(captured.values().get(8), Some(&expected));
    }
}

#[nervix_primitives::test]
async fn metadata_failure_returns_the_gathered_prefix_and_survives_a_cancelled_read() {
    let mut invalid = Delivery::standard(1);
    invalid.metadata.publish_time = u64::MAX;
    let deliveries = vec![Delivery::standard(0), invalid, Delivery::standard(2)];
    let broker = LoopbackBroker::start_deliveries(
        deliveries,
        AckAnswer::Confirm,
        SubscriptionAnswers::ABSENT,
    )
    .await;
    let host = host();
    let mut ingestor = open(&broker, &host).await;
    let request = IngestorBatchRequest {
        max_messages: std::num::NonZeroUsize::new(3).assured("three is nonzero"),
        batch_timeout: Some(Duration::from_secs(1)),
    };
    let first = timeout(
        DEADLINE,
        ingestor.next_batch(&host, request, &IngestorReadCancellation::new()),
    )
    .await
    .assured("the broker sends the entire fixture")
    .assured("the valid prefix must be returned before the metadata failure");
    let IngestorBatch::Messages(messages) = first else {
        panic!("the first read must return its prefix");
    };
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].payload(), br#"{"user_id":0}"#);
    let cancelled = IngestorReadCancellation::new();
    cancelled.cancel();
    let interrupted = ingestor
        .next_batch(&host, request, &cancelled)
        .await
        .assured("cancellation keeps the deferred failure");
    assert!(matches!(interrupted, IngestorBatch::Interrupted { gathered } if gathered.is_empty()));
    let Err(error) = ingestor
        .next_batch(&host, request, &IngestorReadCancellation::new())
        .await
    else {
        panic!("the exact metadata failure must remain pending after cancellation");
    };
    assert!(error.contains::<nervix_models::TimestampError>());
    assert!(matches!(
        error.current_context(),
        IngestorError::Read { .. }
    ));
    let next = timeout(
        DEADLINE,
        ingestor.next_batch(
            &host,
            IngestorBatchRequest {
                max_messages: std::num::NonZeroUsize::MIN,
                batch_timeout: None,
            },
            &IngestorReadCancellation::new(),
        ),
    )
    .await
    .assured("the next current packet remains readable")
    .assured("the metadata failure is reported exactly once");
    let IngestorBatch::Messages(messages) = next else {
        panic!("the next packet must remain a message");
    };
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].payload(), br#"{"user_id":2}"#);
}

#[nervix_primitives::test]
async fn a_cancelled_parallel_read_returns_every_message_it_gathered() {
    let broker = LoopbackBroker::start(4, AckAnswer::Confirm).await;
    let host = host();
    let mut ingestor = open(&broker, &host).await;
    // The first read waits until the broker has delivered its messages.
    let mut entries = Vec::new();
    for position in read(&mut ingestor, &host, 1).await {
        entries.push(position.message_id.entry_id);
    }

    // A read the host has already cancelled takes only what the consumer holds and then ends, so
    // the test reads again until the consumer has received every message.
    let cancellation = IngestorReadCancellation::new();
    cancellation.cancel();
    let request = IngestorBatchRequest {
        max_messages: std::num::NonZeroUsize::new(8).expect("eight is a nonzero batch bound"),
        batch_timeout: Some(Duration::from_secs(3600)),
    };
    let deadline = Instant::now()
        .checked_add(DEADLINE)
        .expect("thirty seconds after now fits the monotonic clock");
    while entries.len() < 4 {
        let batch = ingestor
            .next_batch(&host, request, &cancellation)
            .await
            .expect("the loopback broker delivers its messages");
        let IngestorBatch::Interrupted { gathered } = batch else {
            panic!("a read the host cancelled ends as interrupted");
        };
        if gathered.is_empty() {
            assert!(
                Instant::now() < deadline,
                "the consumer received the delivered messages within the deadline"
            );
            sleep(RECEIVE_INTERVAL).await;
            continue;
        }
        for message in &gathered {
            entries.push(message.position().message_id.entry_id);
        }
    }

    assert_eq!(
        entries,
        [0, 1, 2, 3],
        "the interrupted reads returned every message they took, each exactly once"
    );
}

/// The Pulsar failure an ingestor operation reports beneath its connector context.
fn pulsar_failure(error: &error_stack::Report<IngestorError>) -> &PulsarTopicIngestorError {
    error
        .downcast_ref::<PulsarTopicIngestorError>()
        .expect("a Pulsar ingestor failure carries its Pulsar cause")
}

/// The name every failure of a Pulsar ingestor gives its connector: the vocabulary's, as Plexus
/// spells it.
fn pulsar_keyword() -> &'static str {
    ConnectorKind::Pulsar.keyword()
}

#[nervix_primitives::test]
async fn acknowledging_returns_once_the_broker_confirmed_the_acknowledgement() {
    let mut broker = LoopbackBroker::start(1, AckAnswer::Confirm).await;
    let host = host();
    let mut ingestor = open(&broker, &host).await;
    let positions = read(&mut ingestor, &host, 1).await;

    ingestor
        .acknowledge(&positions)
        .await
        .expect("the broker confirms the acknowledgement");

    assert_eq!(
        broker.next_received().await,
        Received::ack_with_receipt(TOPIC, &[0]),
    );
}

#[nervix_primitives::test]
async fn the_positions_of_one_topic_are_confirmed_by_one_acknowledgement() {
    let mut broker = LoopbackBroker::start(3, AckAnswer::Confirm).await;
    let host = host();
    let mut ingestor = open(&broker, &host).await;
    let positions = read(&mut ingestor, &host, 3).await;

    ingestor
        .acknowledge(&positions)
        .await
        .expect("the broker confirms the acknowledgement");

    assert_eq!(
        broker.next_received().await,
        Received::ack_with_receipt(TOPIC, &[0, 1, 2]),
    );
}

#[nervix_primitives::test]
async fn acknowledging_a_partitioned_batch_waits_for_both_partitions() {
    let first_answer = Arc::new(Notify::new());
    let second_answer = Arc::new(Notify::new());
    let mut broker = LoopbackBroker::start_partitioned(
        AckAnswer::ConfirmAfter(first_answer.clone()),
        AckAnswer::ConfirmAfter(second_answer.clone()),
    )
    .await;
    let host = host();
    let mut ingestor = open_partitioned(&broker, &host).await;
    let positions = read_partitioned_batch(&mut ingestor, &host).await;

    {
        let mut acknowledging = std::pin::pin!(ingestor.acknowledge(&positions));
        assert_eq!(
            broker
                .command_before_acknowledging(acknowledging.as_mut())
                .await,
            Received::ack_with_receipt(FIRST_PARTITION, &[0, 2]),
        );
        assert!(
            futures_util::poll!(acknowledging.as_mut()).is_pending(),
            "the first partition has not answered"
        );
        first_answer.notify_one();

        assert_eq!(
            broker
                .command_before_acknowledging(acknowledging.as_mut())
                .await,
            Received::ack_with_receipt(SECOND_PARTITION, &[1]),
        );
        assert!(
            futures_util::poll!(acknowledging.as_mut()).is_pending(),
            "the second partition has not answered"
        );
        second_answer.notify_one();

        timeout(DEADLINE, acknowledging)
            .await
            .expect("acknowledging completes after the second answer")
            .expect("both partitions confirmed the acknowledgement");
    }
    ingestor
        .close()
        .await
        .expect("the broker closes the consumers");
    assert!(
        broker.received.is_empty(),
        "only two commands settle the batch"
    );
}

#[nervix_primitives::test]
async fn acknowledging_a_partitioned_batch_reports_the_second_partitions_refusal() {
    const REASON: &str = "the second partition's subscription is being deleted";
    let mut broker = LoopbackBroker::start_partitioned(
        AckAnswer::Confirm,
        AckAnswer::Refuse(PulsarServerError::NotAllowedError, REASON),
    )
    .await;
    let host = host();
    let mut ingestor = open_partitioned(&broker, &host).await;
    let positions = read_partitioned_batch(&mut ingestor, &host).await;

    let error = ingestor
        .acknowledge(&positions)
        .await
        .expect_err("the second partition refuses the acknowledgement");
    assert_eq!(
        broker.next_received().await,
        Received::ack_with_receipt(FIRST_PARTITION, &[0, 2]),
    );
    assert_eq!(
        broker.next_received().await,
        Received::ack_with_receipt(SECOND_PARTITION, &[1]),
    );
    let PulsarTopicIngestorError::AcknowledgementRefused { refusal } = pulsar_failure(&error)
    else {
        panic!("the second partition's refusal keeps the broker's answer, got {error:?}");
    };
    assert_eq!(
        refusal,
        &PulsarRefusal {
            error: Some(PulsarServerError::NotAllowedError),
            reason: Some(REASON.to_owned()),
        },
    );
    ingestor
        .close()
        .await
        .expect("the broker closes the consumers");
    assert!(
        broker.received.is_empty(),
        "the refusal ends acknowledgement"
    );
}

#[nervix_primitives::test]
async fn rejecting_a_partitioned_batch_requests_each_message_from_its_own_partition() {
    let mut broker =
        LoopbackBroker::start_partitioned(AckAnswer::Confirm, AckAnswer::Confirm).await;
    let host = host();
    let mut ingestor = open_partitioned(&broker, &host).await;
    let positions = read_partitioned_batch(&mut ingestor, &host).await;

    ingestor
        .reject(&positions)
        .await
        .expect("each consumer sends its redelivery requests");

    for (topic, entry) in [
        (FIRST_PARTITION, 0),
        (SECOND_PARTITION, 1),
        (FIRST_PARTITION, 2),
    ] {
        assert_eq!(
            broker.next_received().await,
            Received::Redelivery {
                topic: topic.to_owned(),
                message_ids: vec![message_id(entry)],
            },
        );
    }
    ingestor
        .close()
        .await
        .expect("the broker closes the consumers");
    assert!(
        broker.received.is_empty(),
        "one redelivery request per position"
    );
}

#[nervix_primitives::test]
async fn an_acknowledgement_the_broker_refuses_reports_its_server_error_and_reason() {
    let broker = LoopbackBroker::start(
        1,
        AckAnswer::Refuse(
            PulsarServerError::NotAllowedError,
            "the subscription is being deleted",
        ),
    )
    .await;
    let host = host();
    let mut ingestor = open(&broker, &host).await;
    let positions = read(&mut ingestor, &host, 1).await;

    let error = ingestor
        .acknowledge(&positions)
        .await
        .expect_err("the broker refuses the acknowledgement");

    let PulsarTopicIngestorError::AcknowledgementRefused { refusal } = pulsar_failure(&error)
    else {
        panic!("a refused acknowledgement names the refusal, got {error:?}");
    };
    assert_eq!(
        refusal,
        &PulsarRefusal {
            error: Some(PulsarServerError::NotAllowedError),
            reason: Some("the subscription is being deleted".to_string()),
        }
    );
    assert_eq!(
        error.current_context(),
        &IngestorError::Acknowledge {
            connector: pulsar_keyword()
        }
    );
}

#[nervix_primitives::test]
async fn an_acknowledgement_the_broker_does_not_answer_is_unconfirmed_after_the_operation_timeout()
{
    let broker = LoopbackBroker::start(1, AckAnswer::Ignore).await;
    let host = host();
    let mut ingestor = open(&broker, &host).await;
    let positions = read(&mut ingestor, &host, 1).await;

    let error = ingestor
        .acknowledge(&positions)
        .await
        .expect_err("an unanswered acknowledgement is not confirmed");

    assert!(
        matches!(
            pulsar_failure(&error),
            PulsarTopicIngestorError::AcknowledgementUnconfirmed {
                unresolved: PulsarUnresolvedRequest::OperationTimeout
            }
        ),
        "an unanswered acknowledgement waits out the operation timeout, got {error:?}"
    );
}

#[nervix_primitives::test]
async fn a_redelivery_request_the_consumer_cannot_send_is_reported_after_its_connection_closed() {
    let mut broker = LoopbackBroker::start(1, AckAnswer::CloseConnection).await;
    let host = host();
    let mut ingestor = open(&broker, &host).await;
    let positions = read(&mut ingestor, &host, 1).await;

    let error = ingestor
        .acknowledge(&positions)
        .await
        .expect_err("an acknowledgement whose connection closed is not confirmed");
    assert!(
        matches!(
            pulsar_failure(&error),
            PulsarTopicIngestorError::AcknowledgementUnconfirmed {
                unresolved: PulsarUnresolvedRequest::ConnectionClosed
            }
        ),
        "the closed connection leaves the acknowledgement unconfirmed, got {error:?}"
    );
    assert!(matches!(
        broker.next_received().await,
        Received::Ack {
            carried_request_id: true,
            ..
        }
    ));
    // The consumer reconnects to a broker that never answers the new connection, which holds every
    // request it was asked to send behind the reconnection.
    assert_eq!(broker.next_received().await, Received::Reconnection);

    let error = ingestor
        .reject(&positions)
        .await
        .expect_err("a consumer that cannot reach its broker does not send the request");

    assert!(
        matches!(
            pulsar_failure(&error),
            PulsarTopicIngestorError::RedeliveryRequestUnsent {
                unresolved: PulsarUnresolvedRequest::OperationTimeout
            }
        ),
        "the reconnection holds the redelivery request past the operation timeout, got {error:?}"
    );
    assert_eq!(
        error.current_context(),
        &IngestorError::Reject {
            connector: pulsar_keyword()
        }
    );
}

#[nervix_primitives::test]
async fn a_mode_without_an_acknowledgement_tree_does_not_wait_for_the_broker() {
    let mut broker = LoopbackBroker::start(1, AckAnswer::Ignore).await;
    let host = host();
    let mut ingestor = open_with(&broker, &host, PulsarAckReceipts::Unawaited).await;
    let positions = read(&mut ingestor, &host, 1).await;

    ingestor
        .acknowledge(&positions)
        .await
        .expect("an acknowledgement the broker never answers returns once queued");

    assert_eq!(
        broker.next_received().await,
        Received::Ack {
            topic: TOPIC.to_owned(),
            message_ids: vec![message_id(0)],
            carried_request_id: false,
        }
    );
}

#[nervix_primitives::test]
async fn rejecting_sends_a_redelivery_request_for_the_rejected_message() {
    let mut broker = LoopbackBroker::start(1, AckAnswer::Confirm).await;
    let host = host();
    let mut ingestor = open(&broker, &host).await;
    let positions = read(&mut ingestor, &host, 1).await;

    ingestor
        .reject(&positions)
        .await
        .expect("the consumer sends the redelivery request");

    assert_eq!(
        broker.next_received().await,
        Received::Redelivery {
            topic: TOPIC.to_owned(),
            message_ids: vec![message_id(0)],
        }
    );
}

/// A suspended ingestor holds no consumer until it resumes, so it neither acknowledges nor rejects
/// the positions it read before: both fail at once and name the consumer that is gone.
#[nervix_primitives::test]
async fn a_suspended_ingestor_settles_no_position_until_it_resumes() {
    let broker = LoopbackBroker::start(1, AckAnswer::Confirm).await;
    let host = host();
    let mut ingestor = open(&broker, &host).await;
    let positions = read(&mut ingestor, &host, 1).await;
    ingestor
        .suspend()
        .await
        .expect("the broker closes the consumer");

    let acknowledged = ingestor
        .acknowledge(&positions)
        .await
        .expect_err("a suspended ingestor has no consumer to acknowledge through");
    assert_eq!(
        acknowledged.current_context(),
        &IngestorError::Acknowledge {
            connector: pulsar_keyword()
        }
    );
    assert!(
        matches!(
            pulsar_failure(&acknowledged),
            PulsarTopicIngestorError::ConsumerClosed
        ),
        "{acknowledged:?}"
    );
    assert_eq!(
        format!("{acknowledged:#}"),
        "failed to acknowledge PULSAR ingestor positions: PULSAR consumer closed"
    );

    let rejected = ingestor
        .reject(&positions)
        .await
        .expect_err("a suspended ingestor has no consumer to send a redelivery request through");
    assert_eq!(
        rejected.current_context(),
        &IngestorError::Reject {
            connector: pulsar_keyword()
        }
    );
    assert!(
        matches!(
            pulsar_failure(&rejected),
            PulsarTopicIngestorError::ConsumerClosed
        ),
        "{rejected:?}"
    );
    assert_eq!(
        format!("{rejected:#}"),
        "failed to reject PULSAR ingestor positions: PULSAR consumer closed"
    );
}

/// The reason the loopback broker gives when it refuses to close a consumer.
const CLOSE_REFUSAL: &str = "Consumer not found";

/// Suspending and closing an ingestor both close its consumer. A close the broker refuses keeps the
/// client's error, with the broker's server error and reason, beneath the ingestor's failure, so a
/// caller reads the typed cause and the rendered chain names it after each context.
#[nervix_primitives::test]
async fn a_close_the_broker_refuses_keeps_the_client_error_beneath_the_suspend_and_the_close() {
    let broker = LoopbackBroker::start_with(
        0,
        AckAnswer::Confirm,
        SubscriptionAnswers::refusing_close(PulsarServerError::MetadataError, CLOSE_REFUSAL),
    )
    .await;
    let host = host();
    let mut ingestor = open(&broker, &host).await;

    let suspended = ingestor
        .suspend()
        .await
        .expect_err("the broker refuses to close the consumer");
    assert_refused_close(
        &suspended,
        &IngestorError::Suspend {
            connector: pulsar_keyword(),
        },
        "failed to suspend PULSAR ingestor: failed to close the PULSAR consumer: Connection \
         error: Server error (Some(MetadataError)): Consumer not found",
    );

    assert!(
        ingestor.needs_resume(),
        "a suspension that failed still let its consumer go"
    );
    ingestor
        .resume(&host)
        .await
        .expect("the ingestor joins its subscription again");
    let closed = ingestor
        .close()
        .await
        .expect_err("the broker refuses to close the consumer");
    assert_refused_close(
        &closed,
        &IngestorError::Close {
            connector: pulsar_keyword(),
        },
        "failed to close PULSAR ingestor: failed to close the PULSAR consumer: Connection error: \
         Server error (Some(MetadataError)): Consumer not found",
    );
}

/// Asserts that `failure` is the ingestor `operation` whose consumer close the loopback broker
/// refused: the client's typed error beneath the ingestor's close, and the whole chain `rendered`.
fn assert_refused_close(
    failure: &error_stack::Report<IngestorError>,
    operation: &IngestorError,
    rendered: &str,
) {
    assert_eq!(failure.current_context(), operation);
    assert!(
        matches!(pulsar_failure(failure), PulsarTopicIngestorError::Close),
        "the consumer's close is the failure beneath the operation, got {failure:?}"
    );
    let Some(PulsarError::Connection(PulsarConnectionError::PulsarError(code, reason))) =
        failure.downcast_ref::<PulsarError>()
    else {
        panic!("the client's error stays beneath the close, got {failure:?}");
    };
    assert_eq!(*code, Some(PulsarServerError::MetadataError));
    assert_eq!(reason.as_deref(), Some(CLOSE_REFUSAL));
    assert_eq!(format!("{failure:#}"), rendered);
}

#[test]
fn a_client_failure_is_classified_by_what_it_says_about_the_request() {
    let timed_out = PulsarConsumerError::Connection(PulsarConnectionError::Io(
        std::io::Error::new(std::io::ErrorKind::TimedOut, "no answer"),
    ));
    assert_eq!(
        PulsarUnresolvedRequest::of(&timed_out),
        Some(PulsarUnresolvedRequest::OperationTimeout)
    );
    for closed in [
        PulsarConnectionError::Disconnected,
        PulsarConnectionError::Canceled,
        PulsarConnectionError::Shutdown,
    ] {
        assert_eq!(
            PulsarUnresolvedRequest::of(&PulsarConsumerError::Connection(closed)),
            Some(PulsarUnresolvedRequest::ConnectionClosed)
        );
    }
    assert_eq!(
        PulsarUnresolvedRequest::of(&PulsarConsumerError::Closed),
        Some(PulsarUnresolvedRequest::ConsumerStopped)
    );
    let refused = PulsarConsumerError::Connection(PulsarConnectionError::PulsarError(
        Some(PulsarServerError::NotAllowedError),
        Some("fenced".to_string()),
    ));
    assert_eq!(PulsarUnresolvedRequest::of(&refused), None);
    let failed_io = PulsarConsumerError::Connection(PulsarConnectionError::Io(
        std::io::Error::new(std::io::ErrorKind::BrokenPipe, "broken"),
    ));
    assert_eq!(PulsarUnresolvedRequest::of(&failed_io), None);
}

#[test]
fn a_failure_the_ingestor_does_not_classify_keeps_the_client_error_beneath_it() {
    let unclassified = || {
        PulsarConsumerError::Connection(PulsarConnectionError::Unexpected(
            "a response the client cannot read".to_string(),
        ))
    };

    let acknowledgement = PulsarTopicIngestorError::unsettled_acknowledgement(unclassified());
    assert!(matches!(
        acknowledgement.current_context(),
        PulsarTopicIngestorError::Acknowledge
    ));
    assert!(acknowledgement.contains::<PulsarConsumerError>());

    let redelivery = PulsarTopicIngestorError::unsent_redelivery_request(unclassified());
    assert!(matches!(
        redelivery.current_context(),
        PulsarTopicIngestorError::NegativelyAcknowledge
    ));
    assert!(redelivery.contains::<PulsarConsumerError>());

    // The broker answers no redelivery request, so a refusal can only come from an
    // acknowledgement.
    let refused = PulsarConsumerError::Connection(PulsarConnectionError::PulsarError(
        Some(PulsarServerError::ServiceNotReady),
        None,
    ));
    assert!(matches!(
        PulsarTopicIngestorError::unsent_redelivery_request(refused).current_context(),
        PulsarTopicIngestorError::NegativelyAcknowledge
    ));
}

#[test]
fn a_refusal_names_the_server_error_and_the_reason_the_broker_gave() {
    let refusal = PulsarRefusal {
        error: Some(PulsarServerError::NotAllowedError),
        reason: Some("the subscription is being deleted".to_string()),
    };
    assert_eq!(
        refusal.to_string(),
        "NotAllowedError: the subscription is being deleted"
    );
    let unknown = PulsarRefusal {
        error: None,
        reason: None,
    };
    assert_eq!(
        unknown.to_string(),
        "a server error this client does not know"
    );
    assert_eq!(
        PulsarTopicIngestorError::AcknowledgementUnconfirmed {
            unresolved: PulsarUnresolvedRequest::OperationTimeout
        }
        .to_string(),
        "the PULSAR broker did not confirm an acknowledgement: the client's operation timeout \
         passed first"
    );
}

/// Whether `error` holds the Pulsar failure `matches` accepts in any of its frames.
fn holds_pulsar_failure(
    error: &error_stack::Report<PulsarTopicIngestorError>,
    matches: impl Fn(&PulsarTopicIngestorError) -> bool,
) -> bool {
    error
        .frames()
        .filter_map(|frame| frame.downcast_ref::<PulsarTopicIngestorError>())
        .any(matches)
}

#[nervix_primitives::test]
async fn an_instance_joins_its_owned_subscription_on_resume_under_its_indexed_consumer_name() {
    let mut broker = LoopbackBroker::start(0, AckAnswer::Confirm).await;
    let plan = plan(
        &broker,
        PulsarAckReceipts::Awaited,
        PulsarSubscriptionOwnership::Ingestor {
            start_at: nervix_models::IngestStartPosition::Earliest,
        },
    );

    let host = host();
    let mut ingestor = PulsarTopicIngestor::open(plan, &host, 1)
        .await
        .expect("the ingestor opens from its configuration");

    assert!(
        ingestor.needs_resume(),
        "the host resumes the ingestor to join its owned subscription"
    );
    assert!(matches!(
        ingestor
            .resume(&host)
            .await
            .expect("the broker accepts the join"),
        IngestorResume::Ready
    ));
    assert_eq!(
        broker.next_subscription_command().await,
        SubscriptionCommand::Subscribe {
            durable: true,
            consumer_name: Some("orders-1".to_string()),
            subscription_type: PulsarSubType::Shared,
        }
    );
}

#[nervix_primitives::test]
async fn an_instance_joins_as_the_declared_type() {
    for (kind, expected) in [
        (PulsarSubscriptionType::Shared, PulsarSubType::Shared),
        (PulsarSubscriptionType::KeyShared, PulsarSubType::KeyShared),
        (PulsarSubscriptionType::Failover, PulsarSubType::Failover),
        (PulsarSubscriptionType::Exclusive, PulsarSubType::Exclusive),
    ] {
        let mut broker = LoopbackBroker::start(0, AckAnswer::Confirm).await;
        let mut plan = plan(
            &broker,
            PulsarAckReceipts::Awaited,
            PulsarSubscriptionOwnership::Ingestor {
                start_at: nervix_models::IngestStartPosition::Earliest,
            },
        );
        plan.subscription.subscription.kind = kind;

        let host = host();
        let mut ingestor = PulsarTopicIngestor::open(plan, &host, 0)
            .await
            .expect("the ingestor opens from its configuration");
        ingestor
            .resume(&host)
            .await
            .expect("the broker accepts the join");

        assert_eq!(
            broker.next_subscription_command().await,
            SubscriptionCommand::Subscribe {
                durable: true,
                consumer_name: Some("orders-0".to_string()),
                subscription_type: expected,
            }
        );
    }
}

#[nervix_primitives::test]
async fn a_subscription_another_consumer_holds_is_left_to_resume_and_reported_until_it_is_free() {
    const HELD: &str = "Exclusive consumer is already connected";
    let broker = LoopbackBroker::start_with(
        1,
        AckAnswer::Confirm,
        SubscriptionAnswers::refusing(PulsarServerError::ConsumerBusy, HELD, 1),
    )
    .await;
    let mut plan = plan(
        &broker,
        PulsarAckReceipts::Awaited,
        PulsarSubscriptionOwnership::Ingestor {
            start_at: nervix_models::IngestStartPosition::Earliest,
        },
    );
    plan.subscription.subscription.kind = PulsarSubscriptionType::Exclusive;
    let host = host();

    let mut ingestor = PulsarTopicIngestor::open(plan, &host, 0)
        .await
        .expect("a held subscription does not keep the ingestor from starting");
    assert!(
        ingestor.needs_resume(),
        "the first join takes place on resume"
    );

    let refused = ingestor
        .resume(&host)
        .await
        .expect_err("the broker refuses the first join");
    let PulsarTopicIngestorError::SubscriptionRefused {
        subscription,
        topic,
        refusal,
    } = pulsar_failure(&refused)
    else {
        panic!("the resume reports the broker's refusal: {refused:?}");
    };
    assert_eq!(subscription.as_str(), "orders-ingestor");
    assert_eq!(topic, TOPIC);
    assert_eq!(
        refusal,
        &PulsarRefusal {
            error: Some(PulsarServerError::ConsumerBusy),
            reason: Some(HELD.to_string()),
        }
    );
    assert_eq!(
        refused.current_context(),
        &IngestorError::Resume {
            connector: pulsar_keyword()
        },
        "a subscription another consumer holds is held only for now, got {refused:?}"
    );
    assert!(ingestor.needs_resume(), "the refused join is tried again");

    let resumed = ingestor
        .resume(&host)
        .await
        .expect("the consumer that held the subscription left");
    assert!(matches!(resumed, IngestorResume::Ready));
    assert_eq!(read(&mut ingestor, &host, 1).await.len(), 1);
}

#[nervix_primitives::test]
async fn an_unauthorized_join_is_reported_on_resume_and_can_be_retried() {
    const DENIED: &str = "Client is not authorized to subscribe";
    let broker = LoopbackBroker::start_with(
        0,
        AckAnswer::Confirm,
        SubscriptionAnswers::refusing(PulsarServerError::AuthorizationError, DENIED, 1),
    )
    .await;
    let plan = plan(
        &broker,
        PulsarAckReceipts::Awaited,
        PulsarSubscriptionOwnership::Ingestor {
            start_at: nervix_models::IngestStartPosition::Earliest,
        },
    );

    let host = host();
    let mut ingestor = PulsarTopicIngestor::open(plan, &host, 0)
        .await
        .expect("the broker's authorization decision belongs to resume");
    let failure = ingestor
        .resume(&host)
        .await
        .expect_err("the broker denies the join");

    let PulsarTopicIngestorError::SubscriptionRefused { refusal, .. } = pulsar_failure(&failure)
    else {
        panic!("resume reports the broker's refusal: {failure:?}");
    };
    assert_eq!(refusal.error, Some(PulsarServerError::AuthorizationError));
    assert_eq!(refusal.reason.as_deref(), Some(DENIED));
    assert_eq!(
        failure.current_context(),
        &IngestorError::Misconfigured {
            connector: pulsar_keyword()
        },
        "a role the broker refuses is the ingestor's setup, got {failure:?}"
    );
    assert!(matches!(
        ingestor
            .resume(&host)
            .await
            .expect("the broker accepts the next join"),
        IngestorResume::Ready
    ));
}

/// A broker whose namespace creates no topics or subscriptions answers an owned subscription's join
/// with `TopicNotFound` or `SubscriptionNotFound`. The ingestor names what is missing, as its setup,
/// and joins once an operator provides it.
#[nervix_primitives::test]
async fn a_join_the_broker_answers_with_a_missing_entity_names_it_as_the_setups() {
    for (answer, missing) in [
        (
            PulsarServerError::TopicNotFound,
            format!("PULSAR topic '{TOPIC}' does not exist"),
        ),
        (
            PulsarServerError::SubscriptionNotFound,
            format!("PULSAR subscription 'orders-ingestor' of topic '{TOPIC}' does not exist"),
        ),
    ] {
        let broker = LoopbackBroker::start_with(
            0,
            AckAnswer::Confirm,
            SubscriptionAnswers::refusing(answer, "does not exist", 1),
        )
        .await;
        let plan = plan(
            &broker,
            PulsarAckReceipts::Awaited,
            PulsarSubscriptionOwnership::Ingestor {
                start_at: nervix_models::IngestStartPosition::Earliest,
            },
        );
        let host = host();
        let mut ingestor = PulsarTopicIngestor::open(plan, &host, 0)
            .await
            .expect("whether the topic exists is the broker's answer to the join");

        let failure = ingestor
            .resume(&host)
            .await
            .expect_err("the broker does not have what the join names");

        assert_eq!(pulsar_failure(&failure).to_string(), missing);
        assert_eq!(
            failure.current_context(),
            &IngestorError::Misconfigured {
                connector: pulsar_keyword()
            },
            "{answer:?} is the ingestor's setup, got {failure:?}"
        );
        assert_eq!(
            failure
                .downcast_ref::<PulsarRefusal>()
                .and_then(|refusal| refusal.error),
            Some(answer),
            "the broker's answer stays with the failure"
        );
        assert!(matches!(
            ingestor
                .resume(&host)
                .await
                .expect("the broker has it once an operator provided it"),
            IngestorResume::Ready
        ));
    }
}

/// A probe the broker refuses for the ingestor's setup says what a refused join would: a topic it
/// does not have is named, and a role it refuses keeps the broker's answer, both the ingestor's
/// setup.
#[nervix_primitives::test]
async fn a_probe_refused_for_the_setup_is_the_ingestors_misconfiguration() {
    for (answer, reason, described) in [
        (
            PulsarServerError::TopicNotFound,
            "Topic does not exist",
            format!("PULSAR topic '{TOPIC}' does not exist"),
        ),
        (
            PulsarServerError::AuthorizationError,
            "Client is not authorized to Consume",
            format!(
                "the PULSAR broker refused a consumer of subscription 'orders-ingestor' of topic \
                 '{TOPIC}' with AuthorizationError: Client is not authorized to Consume"
            ),
        ),
    ] {
        let answers = SubscriptionAnswers {
            non_durable: CommandAnswer::Refuse(answer, reason),
            ..SubscriptionAnswers::ABSENT
        };
        let broker = LoopbackBroker::start_with(0, AckAnswer::Confirm, answers).await;
        let plan = plan(
            &broker,
            PulsarAckReceipts::Awaited,
            PulsarSubscriptionOwnership::Provisioned,
        );
        let host = host();
        let mut ingestor = PulsarTopicIngestor::open(plan, &host, 0)
            .await
            .expect("opening a provisioned subscription asks the broker nothing");

        let failure = ingestor
            .resume(&host)
            .await
            .expect_err("the broker refused the probe for the ingestor's setup");

        assert_eq!(pulsar_failure(&failure).to_string(), described);
        assert_eq!(
            failure.current_context(),
            &IngestorError::Misconfigured {
                connector: pulsar_keyword()
            },
            "{answer:?} is the ingestor's setup, got {failure:?}"
        );
        assert!(ingestor.needs_resume(), "the ingestor joined nothing");
    }
}

/// What a failed lookup of the topic's partitions says: a topic the broker does not have is named
/// as the ingestor's setup, a refused role is its setup too, another refusal is transient, and a
/// failure no broker answered keeps the client's error beneath it.
#[test]
fn a_partition_lookup_the_broker_refuses_is_classified_by_its_answer() {
    let lookup = |answer: PulsarServerError, reason: &str| {
        PulsarIngestorConnection::lookup_failure(
            PulsarError::ServiceDiscovery(PulsarServiceDiscoveryError::Query(
                Some(answer),
                Some(reason.to_owned()),
            )),
            TOPIC,
        )
    };

    let missing = lookup(PulsarServerError::TopicNotFound, "Topic does not exist");
    assert_eq!(
        missing.current_context().to_string(),
        format!("PULSAR topic '{TOPIC}' does not exist")
    );
    assert_eq!(
        missing
            .downcast_ref::<PulsarRefusal>()
            .and_then(|refusal| refusal.error),
        Some(PulsarServerError::TopicNotFound),
        "the broker's answer stays with the failure"
    );
    assert_eq!(
        resume_failure(missing).current_context(),
        &IngestorError::Misconfigured {
            connector: pulsar_keyword()
        }
    );

    let refused = lookup(
        PulsarServerError::AuthorizationError,
        "Client is not authorized to Lookup",
    );
    assert_eq!(
        refused.current_context().to_string(),
        format!(
            "the PULSAR broker refused the lookup of topic '{TOPIC}' with AuthorizationError: \
             Client is not authorized to Lookup"
        )
    );
    assert_eq!(
        resume_failure(refused).current_context(),
        &IngestorError::Misconfigured {
            connector: pulsar_keyword()
        }
    );

    let unready = lookup(
        PulsarServerError::ServiceNotReady,
        "Namespace bundle is being unloaded",
    );
    assert!(matches!(
        unready.current_context(),
        PulsarTopicIngestorError::LookupRefused { .. }
    ));
    assert_eq!(
        resume_failure(unready).current_context(),
        &IngestorError::Resume {
            connector: pulsar_keyword()
        }
    );

    let unanswered = PulsarIngestorConnection::lookup_failure(
        PulsarError::Connection(PulsarConnectionError::Disconnected),
        TOPIC,
    );
    assert!(matches!(
        unanswered.current_context(),
        PulsarTopicIngestorError::Subscribe { topic } if topic == TOPIC
    ));
    assert!(
        unanswered.contains::<PulsarError>(),
        "the client's error stays beneath the failure"
    );
    assert_eq!(
        resume_failure(unanswered).current_context(),
        &IngestorError::Resume {
            connector: pulsar_keyword()
        }
    );
}

/// A resume whose client did not connect follows what the broker answered the connection with: a
/// refused credential and a client its entries cannot describe are the ingestor's setup, while
/// another refusal, a server error this client does not know and a connection that never opened
/// are transient.
#[test]
fn a_resume_whose_client_did_not_connect_follows_the_declared_outcomes() {
    let refused = |error| PulsarClientError::Refused {
        refusal: PulsarRefusal {
            error,
            reason: Some("refused".to_owned()),
        },
    };
    for (failure, misconfigured) in [
        (refused(Some(PulsarServerError::AuthenticationError)), true),
        (PulsarClientError::Configuration, true),
        (refused(Some(PulsarServerError::ServiceNotReady)), false),
        (refused(None), false),
        (PulsarClientError::NotOpened, false),
    ] {
        let described = format!("{failure:?}");
        let resumed = resume_failure(
            error_stack::Report::new(failure).change_context(PulsarTopicIngestorError::Connect),
        );
        if misconfigured {
            assert_eq!(
                resumed.current_context(),
                &IngestorError::Misconfigured {
                    connector: pulsar_keyword()
                },
                "{described} is the ingestor's setup"
            );
        } else {
            assert_eq!(
                resumed.current_context(),
                &IngestorError::Resume {
                    connector: pulsar_keyword()
                },
                "{described} is transient"
            );
        }
    }
}

#[test]
fn a_join_failure_is_a_refusal_only_when_the_broker_answered_one() {
    let refusal = |error, reason: &str| (Some(error), Some(reason.to_string()));
    let (busy_code, busy_reason) = refusal(PulsarServerError::ConsumerBusy, "held");
    let refused_subscribe = PulsarError::Connection(PulsarConnectionError::PulsarError(
        busy_code,
        busy_reason.clone(),
    ));
    let refused_consumer = PulsarError::Consumer(PulsarConsumerError::Connection(
        PulsarConnectionError::PulsarError(busy_code, busy_reason.clone()),
    ));
    let (not_ready_code, not_ready_reason) = refusal(PulsarServerError::ServiceNotReady, "loading");
    let refused_lookup = PulsarError::ServiceDiscovery(PulsarServiceDiscoveryError::Query(
        not_ready_code,
        not_ready_reason.clone(),
    ));

    for (error, expected) in [
        (
            &refused_subscribe,
            PulsarRefusal {
                error: busy_code,
                reason: busy_reason.clone(),
            },
        ),
        (
            &refused_consumer,
            PulsarRefusal {
                error: busy_code,
                reason: busy_reason.clone(),
            },
        ),
        (
            &refused_lookup,
            PulsarRefusal {
                error: not_ready_code,
                reason: not_ready_reason.clone(),
            },
        ),
    ] {
        let refusal = PulsarRefusal::of_request(error).expect("the broker answered a refusal");
        assert!(refusal.holds_only_for_now(), "{refusal}");
        assert_eq!(refusal, expected);
    }

    let lost = PulsarError::Connection(PulsarConnectionError::Disconnected);
    assert_eq!(PulsarRefusal::of_request(&lost), None);
    let denied = PulsarRefusal {
        error: Some(PulsarServerError::AuthorizationError),
        reason: None,
    };
    assert!(!denied.holds_only_for_now());
    let unknown = PulsarRefusal {
        error: None,
        reason: None,
    };
    assert!(!unknown.holds_only_for_now());
}

#[nervix_primitives::test]
async fn a_join_failure_the_broker_did_not_answer_keeps_the_driver_error_beneath_the_subscribe() {
    let broker = LoopbackBroker::start(0, AckAnswer::Confirm).await;
    let plan = plan(
        &broker,
        PulsarAckReceipts::Awaited,
        PulsarSubscriptionOwnership::Ingestor {
            start_at: nervix_models::IngestStartPosition::Earliest,
        },
    );

    let failure = plan
        .subscription
        .join_failure(PulsarError::Connection(PulsarConnectionError::Disconnected));

    let PulsarTopicIngestorError::Subscribe { topic } = failure.current_context() else {
        panic!("a join the broker did not refuse fails as a subscribe: {failure:?}");
    };
    assert_eq!(topic, TOPIC);
    assert!(
        matches!(
            failure.downcast_ref::<PulsarError>(),
            Some(PulsarError::Connection(PulsarConnectionError::Disconnected))
        ),
        "the driver's error stays beneath the subscribe: {failure:?}"
    );
}

#[nervix_primitives::test]
async fn a_provisioned_subscription_is_verified_then_joined_on_resume() {
    let mut broker =
        LoopbackBroker::start_with(1, AckAnswer::Confirm, SubscriptionAnswers::PROVISIONED).await;
    let plan = plan(
        &broker,
        PulsarAckReceipts::Awaited,
        PulsarSubscriptionOwnership::Provisioned,
    );
    let host = host();
    let mut ingestor = PulsarTopicIngestor::open(plan, &host, 0)
        .await
        .expect("opening a provisioned subscription asks the broker nothing");
    assert!(
        ingestor.needs_resume(),
        "a provisioned subscription is joined on resume"
    );

    let resumed = ingestor
        .resume(&host)
        .await
        .expect("the broker refuses the probe because the subscription exists");

    assert!(matches!(resumed, IngestorResume::Ready));
    assert_eq!(
        broker.next_subscription_command().await,
        SubscriptionCommand::Subscribe {
            durable: false,
            consumer_name: Some("orders-0".to_string()),
            subscription_type: PulsarSubType::Shared,
        }
    );
    assert_eq!(
        broker.next_subscription_command().await,
        SubscriptionCommand::Subscribe {
            durable: true,
            consumer_name: Some("orders-0".to_string()),
            subscription_type: PulsarSubType::Shared,
        }
    );
    assert_eq!(read(&mut ingestor, &host, 1).await.len(), 1);
}

#[nervix_primitives::test]
async fn a_missing_provisioned_subscription_is_reported_and_never_created() {
    let mut broker =
        LoopbackBroker::start_with(1, AckAnswer::Confirm, SubscriptionAnswers::ABSENT).await;
    let plan = plan(
        &broker,
        PulsarAckReceipts::Awaited,
        PulsarSubscriptionOwnership::Provisioned,
    );
    let host = host();
    let mut ingestor = PulsarTopicIngestor::open(plan, &host, 0)
        .await
        .expect("opening a provisioned subscription asks the broker nothing");

    let error = ingestor
        .resume(&host)
        .await
        .expect_err("a subscription nobody provisioned is missing");

    let PulsarTopicIngestorError::MissingSubscription {
        subscription,
        topic,
    } = pulsar_failure(&error)
    else {
        panic!("a missing subscription is named, got {error:?}");
    };
    assert_eq!(subscription.as_str(), "orders-ingestor");
    assert_eq!(topic, TOPIC);
    assert_eq!(
        error.current_context(),
        &IngestorError::Misconfigured {
            connector: pulsar_keyword()
        },
        "a provisioned subscription that does not exist is the ingestor's setup, got {error:?}"
    );
    assert_eq!(
        pulsar_failure(&error).to_string(),
        "PULSAR subscription 'orders-ingestor' of topic 'persistent://public/default/orders' does \
         not exist"
    );
    assert_eq!(
        broker.next_subscription_command().await,
        SubscriptionCommand::Subscribe {
            durable: false,
            consumer_name: Some("orders-0".to_string()),
            subscription_type: PulsarSubType::Shared,
        }
    );
    assert_eq!(
        broker.next_subscription_command().await,
        SubscriptionCommand::CloseConsumer
    );
    assert!(
        ingestor.needs_resume(),
        "the ingestor joins no subscription it would create"
    );
}

#[nervix_primitives::test]
async fn a_probe_refused_for_another_reason_does_not_say_the_subscription_exists() {
    let answers = SubscriptionAnswers {
        non_durable: CommandAnswer::Refuse(
            PulsarServerError::NotAllowedError,
            "Exceed the maximum number of subscriptions of the topic: \
             persistent://public/default/orders",
        ),
        ..SubscriptionAnswers::ABSENT
    };
    let mut broker = LoopbackBroker::start_with(0, AckAnswer::Confirm, answers).await;
    let plan = plan(
        &broker,
        PulsarAckReceipts::Awaited,
        PulsarSubscriptionOwnership::Provisioned,
    );
    let host = host();
    let mut ingestor = PulsarTopicIngestor::open(plan, &host, 0)
        .await
        .expect("opening a provisioned subscription asks the broker nothing");

    let error = ingestor
        .resume(&host)
        .await
        .expect_err("a refused probe leaves the subscription unverified");

    assert!(
        matches!(
            pulsar_failure(&error),
            PulsarTopicIngestorError::VerifySubscription { .. }
        ),
        "the refusal is a verification failure, got {error:?}"
    );
    assert!(
        error.contains::<PulsarError>(),
        "the refusal stays beneath the failure"
    );
    assert_eq!(
        broker.next_subscription_command().await,
        SubscriptionCommand::Subscribe {
            durable: false,
            consumer_name: Some("orders-0".to_string()),
            subscription_type: PulsarSubType::Shared,
        }
    );
    assert!(ingestor.needs_resume());
}

/// The socket holds any incoming handshake unanswered until the test ends.
#[nervix_primitives::test]
async fn an_ingestor_opens_while_the_broker_cannot_answer() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .assured("the loopback listener can bind");
    let address = listener
        .local_addr()
        .assured("the listener has a local address");
    let config = vec![ClientConfigEntry {
        key: "addr".to_string(),
        value: format!("pulsar://{address}"),
    }];
    let topic = topic();
    let settings = PulsarTopicIngestorSettings {
        assignment: None,
        config: Cow::Owned(config),
        topic: &topic,
        subscription: subscription(PulsarSubscriptionOwnership::Ingestor {
            start_at: nervix_models::IngestStartPosition::Earliest,
        }),
        consumer_name: "orders".to_string(),
        ack_receipts: PulsarAckReceipts::Awaited,
    };
    let host = host();

    let plan = PulsarTopicIngestorPlan::new(settings);
    let mut ingestor = PulsarTopicIngestor::open(plan, &host, 0)
        .await
        .assured("opening prepares the client's local configuration");

    assert!(
        ingestor.needs_resume(),
        "the host still needs to drive the broker connection"
    );
}

#[nervix_primitives::test]
async fn removing_an_owned_subscription_joins_it_and_unsubscribes() {
    let mut broker = LoopbackBroker::start(0, AckAnswer::Confirm).await;
    let config = broker.config();
    let topic = topic();

    remove_within(removal_settings(&config, &topic), DEADLINE)
        .await
        .expect("the broker removes the subscription");

    assert_eq!(
        broker.next_subscription_command().await,
        SubscriptionCommand::Subscribe {
            durable: true,
            consumer_name: Some("orders-removal".to_string()),
            subscription_type: PulsarSubType::Shared,
        }
    );
    assert_eq!(
        broker.next_subscription_command().await,
        SubscriptionCommand::Unsubscribe
    );
}

#[nervix_primitives::test]
async fn an_unsubscribe_the_broker_refuses_is_reported_and_closes_the_joined_consumer() {
    let answers = SubscriptionAnswers {
        unsubscribe: CommandAnswer::Refuse(
            PulsarServerError::MetadataError,
            "Unconnected or shared consumer attempting to unsubscribe",
        ),
        ..SubscriptionAnswers::ABSENT
    };
    let mut broker = LoopbackBroker::start_with(0, AckAnswer::Confirm, answers).await;
    let config = broker.config();
    let topic = topic();

    let error = remove_within(removal_settings(&config, &topic), DEADLINE)
        .await
        .expect_err("the broker refuses the unsubscribe");

    let PulsarTopicIngestorError::RemoveSubscription {
        subscription,
        topic,
    } = error.current_context()
    else {
        panic!("a failed removal names its subscription, got {error:?}");
    };
    assert_eq!(subscription.as_str(), "orders-ingestor");
    assert_eq!(topic, TOPIC);
    assert!(
        holds_pulsar_failure(&error, |failure| matches!(
            failure,
            PulsarTopicIngestorError::Unsubscribe
        )),
        "the refused unsubscribe is beneath the removal, got {error:?}"
    );
    assert!(
        error.contains::<PulsarError>(),
        "the refusal stays beneath the failure"
    );
    assert_eq!(
        broker.next_subscription_command().await,
        SubscriptionCommand::Subscribe {
            durable: true,
            consumer_name: Some("orders-removal".to_string()),
            subscription_type: PulsarSubType::Shared,
        }
    );
    assert_eq!(
        broker.next_subscription_command().await,
        SubscriptionCommand::Unsubscribe
    );
    assert_eq!(
        broker.next_subscription_command().await,
        SubscriptionCommand::CloseConsumer
    );
}

#[nervix_primitives::test]
async fn a_removal_the_broker_never_answers_ends_at_its_budget() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a loopback port is available");
    let addr = listener
        .local_addr()
        .expect("a bound listener has an address");
    nervix_primitives::task::spawn(async move {
        loop {
            nervix_primitives::task::consume_budget().await;
            let Ok((connection, _)) = listener.accept().await else {
                return;
            };
            nervix_primitives::task::spawn(LoopbackBroker::hold_unanswered(connection));
        }
    });
    let config = vec![ClientConfigEntry {
        key: "addr".to_string(),
        value: format!("pulsar://{addr}"),
    }];
    let topic = topic();
    let budget = Duration::from_millis(200);
    let started = Instant::now();

    let error = remove_within(removal_settings(&config, &topic), budget)
        .await
        .expect_err("a broker that never answers removes nothing");

    assert!(started.elapsed() >= budget);
    assert!(matches!(
        error.current_context(),
        PulsarTopicIngestorError::RemoveSubscription { .. }
    ));
    assert!(
        holds_pulsar_failure(&error, |failure| matches!(
            failure,
            PulsarTopicIngestorError::RemovalDeadline { budget: actual } if *actual == budget
        )),
        "the removal ends at its budget, got {error:?}"
    );
}

#[nervix_primitives::test]
async fn a_removal_the_broker_refuses_while_another_is_connected_tries_again() {
    // The broker answers an unsubscribe once both removals joined the subscription, and refuses it
    // while the other one is still connected, so at least one of them is refused.
    let mut broker = LoopbackBroker::start_occupied(2).await;
    let config = broker.config();

    let removed = remove_each_within(&[(&config, DEADLINE), (&config, DEADLINE)]).await;

    assert_eq!(removed.len(), 2);
    for removed in removed {
        removed.expect("a refused removal unsubscribes once the other one has ended");
    }
    let mut unsubscribes = 0;
    while let Ok(command) = broker.subscriptions.try_recv() {
        if command == SubscriptionCommand::Unsubscribe {
            unsubscribes += 1;
        }
    }
    assert!(
        unsubscribes >= 3,
        "each removal unsubscribes and a refused one tries again, got {unsubscribes}"
    );
}

#[nervix_primitives::test]
async fn a_lone_removal_the_broker_refuses_does_not_try_again() {
    let answers = SubscriptionAnswers {
        unsubscribe: CommandAnswer::Refuse(
            PulsarServerError::MetadataError,
            "Unconnected or shared consumer attempting to unsubscribe",
        ),
        ..SubscriptionAnswers::ABSENT
    };
    let mut broker = LoopbackBroker::start_removals(answers).await;
    let config = broker.config();

    let removed = remove_each_within(&[(&config, DEADLINE)]).await;

    assert!(
        matches!(removed.as_slice(), [Err(_)]),
        "someone else is connected to the subscription, which another attempt would not change"
    );
    let mut unsubscribes = 0;
    while let Ok(command) = broker.subscriptions.try_recv() {
        if command == SubscriptionCommand::Unsubscribe {
            unsubscribes += 1;
        }
    }
    assert_eq!(
        unsubscribes, 1,
        "a lone refused removal is reported at once"
    );
}

#[nervix_primitives::test]
async fn a_removal_is_not_held_up_by_one_whose_broker_stopped_answering() {
    // One broker answers the connection and nothing after it, and another one, of another cluster,
    // answers everything. The removals are of subscriptions of one topic and one name.
    let budget = Duration::from_secs(4);
    let silent = LoopbackBroker::start_silent_after_handshake().await;
    let mut answering = LoopbackBroker::start_removals(SubscriptionAnswers::ABSENT).await;
    let silent_config = silent.config();
    let answering_config = answering.config();
    let removals = [
        (silent_config.as_slice(), budget),
        (answering_config.as_slice(), budget),
    ];

    let (removed, unsubscribed) = futures_util::future::join(
        remove_each_within(&removals),
        timeout(budget / 2, async {
            while answering.next_subscription_command().await != SubscriptionCommand::Unsubscribe {}
        }),
    )
    .await;

    unsubscribed.expect("the answering broker's removal ends while the other one waits");
    let [held, removed]: [_; 2] = removed.try_into().assured("two removals have two outcomes");
    removed.expect("the answering broker's subscription is removed");
    let held = held.expect_err("a broker that stopped answering removes nothing");
    assert!(
        holds_pulsar_failure(&held, |failure| matches!(
            failure,
            PulsarTopicIngestorError::RemovalDeadline { budget: actual } if *actual == budget
        )),
        "the other removal ends at its budget, got {held:?}"
    );
}

#[nervix_primitives::test]
async fn a_refused_removal_whose_time_is_over_when_the_others_ended_ends_at_its_budget() {
    let answers = SubscriptionAnswers {
        unsubscribe: CommandAnswer::Refuse(
            PulsarServerError::MetadataError,
            "Unconnected or shared consumer attempting to unsubscribe",
        ),
        ..SubscriptionAnswers::ABSENT
    };
    let refusing = LoopbackBroker::start_removals(answers).await;
    let silent = LoopbackBroker::start_silent_after_handshake().await;
    let refusing_config = refusing.config();
    let silent_config = silent.config();
    let short = Duration::from_secs(1);
    let long = Duration::from_secs(3);

    let removed = remove_each_within(&[
        (refusing_config.as_slice(), short),
        (silent_config.as_slice(), long),
    ])
    .await;

    let [refused, silent]: [_; 2] = removed.try_into().assured("two removals have two outcomes");
    let refused = refused.expect_err("the broker never unsubscribes for a removal it refuses");
    assert!(matches!(
        refused.current_context(),
        PulsarTopicIngestorError::RemoveSubscription { .. }
    ));
    assert!(
        holds_pulsar_failure(&refused, |failure| matches!(
            failure,
            PulsarTopicIngestorError::RemovalDeadline { budget: actual } if *actual == short
        )),
        "the second attempt has no time left, got {refused:?}"
    );
    assert!(
        silent.is_err(),
        "a broker that stopped answering removes nothing"
    );
}

#[test]
fn only_a_refusal_for_a_durable_subscription_says_the_subscription_exists() {
    let exists = format!("{DURABLE_SUBSCRIPTION_EXISTS}.");
    let refusal = |error: PulsarServerError, reason: &str| {
        PulsarConnectionError::PulsarError(Some(error), Some(reason.to_string()))
    };
    let found = [
        PulsarError::Connection(refusal(PulsarServerError::NotAllowedError, &exists)),
        PulsarError::Consumer(PulsarConsumerError::Connection(refusal(
            PulsarServerError::NotAllowedError,
            &exists,
        ))),
    ];
    for error in &found {
        assert!(
            PulsarIngestorSubscription::refused_for_a_durable_subscription(error),
            "{error}"
        );
    }
    let not_found = [
        PulsarError::Connection(refusal(
            PulsarServerError::NotAllowedError,
            "Exceed the maximum number of subscriptions of the topic: orders",
        )),
        PulsarError::Connection(refusal(PulsarServerError::ServiceNotReady, &exists)),
        PulsarError::Connection(PulsarConnectionError::PulsarError(
            Some(PulsarServerError::NotAllowedError),
            None,
        )),
        PulsarError::Connection(PulsarConnectionError::Disconnected),
    ];
    for error in &not_found {
        assert!(
            !PulsarIngestorSubscription::refused_for_a_durable_subscription(error),
            "{error}"
        );
    }
}
