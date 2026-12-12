//! How an MQTT ingestor reads one batch: its first publish, the publishes it gathers after it under
//! a batch timeout, and how a read ends when the host cancels it; and how the connection it reads
//! through acknowledges what the host accepted and keeps itself alive meanwhile.
//!
//! Most checks read from a fake connection the check feeds through a channel, on a paused clock,
//! so a batch timeout passes only once nothing else can happen. The last read and acknowledge
//! through the client's event loop and a scripted broker, on the real clock.

use std::{num::NonZeroU64, time::Duration};

use error_stack::Report;
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_connector::{
    BrokerIngestorConnector as _, IngestorBatch, IngestorBatchRequest, IngestorConnector as _,
    IngestorError, IngestorHost, IngestorMessage as _, IngestorReadCancellation,
    RetainedIngestMetadata, RetainedIngestMetadataValue, SessionRetirement,
    SessionRetirementRecordError, SessionRetirementServices,
};
use nervix_connector_fake::FakeIngestorHost;
use nervix_models::{ClientConfigEntry, MqttClientConfig, MqttQos, MqttSession};
use nervix_primitives::{
    sync::{
        StdArc,
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc,
    },
    time::{Instant, sleep, timeout},
};
use rumqttc::{Publish, QoS, SubscribeReasonCode};

use super::{
    GatherPublishOutcome, MqttTopicIngestor, MqttTopicIngestorError, MqttTopicIngestorMessage,
    MqttTopicIngestorPlan, MqttTopicIngestorResult, MqttTopicIngestorSettings, PublishRead,
    PublishReadOutcome,
};
use crate::topic::{
    scripted_broker::{ScriptedBroker, ScriptedConnection},
    test_fixtures::{DnsFixture, ingestor_client_id},
};

/// A batch timeout that only a full batch or the host's cancellation ends a gathering before.
const LONG_BATCH_TIMEOUT: Duration = Duration::from_secs(3_600);

/// How long a check through the client waits for a read, and for the publishes the scripted
/// broker wrote to reach the client.
const OBSERVATION_BUDGET: Duration = Duration::from_secs(30);

/// How long a check through the client lets the client receive before it reads again.
const RECEIVE_INTERVAL: Duration = Duration::from_millis(10);

/// A connection whose publishes the check delivers through a channel, as the connection's driver
/// hands them to the ingestor on request: a read that stops waiting for the next publish
/// loses nothing a later read would have returned.
struct DeliveredPublishes {
    publishes: mpsc::UnboundedReceiver<Publish>,
}

impl DeliveredPublishes {
    async fn receive(&mut self) -> MqttTopicIngestorResult<Publish> {
        match self.publishes.recv().await {
            Some(publish) => Ok(publish),
            None => Err(Report::new(MqttTopicIngestorError::Receive)),
        }
    }
}

impl PublishRead for DeliveredPublishes {
    async fn next_publish(&mut self) -> MqttTopicIngestorResult<PublishReadOutcome> {
        Ok(PublishReadOutcome::Message(Box::new(self.receive().await?)))
    }

    async fn gather_publish(&mut self) -> MqttTopicIngestorResult<GatherPublishOutcome> {
        Ok(GatherPublishOutcome::Message(Box::new(
            self.receive().await?,
        )))
    }
}

/// A connection the check has already delivered the publishes `ids` to, and the end it delivers
/// more through.
fn delivered(ids: &[u8]) -> (mpsc::UnboundedSender<Publish>, DeliveredPublishes) {
    let (deliveries, publishes) = mpsc::unbounded_channel();
    for id in ids {
        deliveries
            .send(Publish::new("events", QoS::AtLeastOnce, vec![*id], None))
            .assured("the connection holds the receiving end");
    }
    (deliveries, DeliveredPublishes { publishes })
}

/// A request for up to `max_messages` publishes, gathered under `batch_timeout` when it has one.
fn request(max_messages: usize, batch_timeout: Option<Duration>) -> IngestorBatchRequest {
    IngestorBatchRequest {
        max_messages: std::num::NonZeroUsize::new(max_messages)
            .assured("a check asks for at least one message"),
        batch_timeout,
    }
}

/// What a read handed the host, by the ids of its publishes.
#[derive(Debug, PartialEq, Eq)]
enum Read {
    /// A batch the read completed: it is full, or its batch timeout passed.
    Completed(Vec<u8>),
    /// A read the host's cancellation ended, with what it had gathered.
    Interrupted(Vec<u8>),
}

impl Read {
    fn of(batch: IngestorBatch<MqttTopicIngestorMessage>) -> Self {
        match batch {
            IngestorBatch::Messages(messages) => Self::Completed(Self::ids(&messages)),
            IngestorBatch::Interrupted { gathered } => Self::Interrupted(Self::ids(&gathered)),
            IngestorBatch::Oversized { payloads } => {
                panic!("this ordinary-publish fixture unexpectedly dropped {payloads}")
            }
            IngestorBatch::OversizedRejection(error) => {
                panic!("this ordinary-publish fixture unexpectedly rejected a message: {error:#}")
            }
            IngestorBatch::ResumeRequired | IngestorBatch::Closed => {
                panic!("a read from a connection neither resumes nor closes")
            }
        }
    }

    fn ids(messages: &[MqttTopicIngestorMessage]) -> Vec<u8> {
        let mut ids = Vec::with_capacity(messages.len());
        for message in messages {
            let [id] = message.payload() else {
                panic!("a check's payload is the one byte of its publish's id");
            };
            ids.push(*id);
        }
        ids
    }
}

/// Reads one batch from `connection`, which never fails while the check keeps its end.
async fn read_batch(
    connection: &mut DeliveredPublishes,
    request: IngestorBatchRequest,
    cancellation: &IngestorReadCancellation,
) -> Read {
    let batch = MqttTopicIngestor::read_batch(connection, request, cancellation)
        .await
        .assured("a connection whose end the check keeps fails no read");
    Read::of(batch)
}

#[nervix_primitives::test(start_paused = true)]
async fn a_read_the_host_cancelled_ends_without_waiting_with_every_publish_it_took() {
    let (_deliveries, mut connection) = delivered(&[1, 2]);
    let cancellation = IngestorReadCancellation::new();
    cancellation.cancel();
    let started = Instant::now();

    let read = read_batch(
        &mut connection,
        request(8, Some(LONG_BATCH_TIMEOUT)),
        &cancellation,
    )
    .await;

    assert_eq!(
        read,
        Read::Interrupted(vec![1, 2]),
        "a read the host cancelled hands over every publish it took"
    );
    assert_eq!(
        started.elapsed(),
        Duration::ZERO,
        "a read the host cancelled ends without waiting for its batch timeout"
    );
}

#[nervix_primitives::test(start_paused = true)]
async fn a_read_cancelled_while_it_waits_for_the_next_publish_ends_with_what_it_took() {
    let (_deliveries, mut connection) = delivered(&[1]);
    let cancellation = IngestorReadCancellation::new();
    let started = Instant::now();
    // The read takes the delivered publish at once and then waits for the next one, so the clock
    // moves only while it waits.
    let host = async {
        sleep(Duration::from_secs(1)).await;
        cancellation.cancel();
    };

    let (read, ()) = tokio::join!(
        read_batch(
            &mut connection,
            request(8, Some(LONG_BATCH_TIMEOUT)),
            &cancellation,
        ),
        host
    );

    assert_eq!(read, Read::Interrupted(vec![1]));
    assert_eq!(
        started.elapsed(),
        Duration::from_secs(1),
        "the read ended when the host cancelled it, not when its batch timeout passed"
    );
}

#[nervix_primitives::test(start_paused = true)]
async fn a_read_cancelled_before_its_first_publish_takes_nothing() {
    let (_deliveries, mut connection) = delivered(&[]);
    let cancellation = IngestorReadCancellation::new();
    cancellation.cancel();

    let read = read_batch(
        &mut connection,
        request(8, Some(LONG_BATCH_TIMEOUT)),
        &cancellation,
    )
    .await;

    assert_eq!(read, Read::Interrupted(Vec::new()));
}

#[nervix_primitives::test(start_paused = true)]
async fn a_read_whose_batch_timeout_passes_completes_with_every_publish_it_gathered() {
    let (_deliveries, mut connection) = delivered(&[1, 2]);
    let started = Instant::now();

    let read = read_batch(
        &mut connection,
        request(8, Some(Duration::from_millis(100))),
        &IngestorReadCancellation::new(),
    )
    .await;

    assert_eq!(read, Read::Completed(vec![1, 2]));
    assert_eq!(
        started.elapsed(),
        Duration::from_millis(100),
        "an uncancelled read gathers until its batch timeout passes"
    );
}

#[nervix_primitives::test(start_paused = true)]
async fn a_read_that_fills_its_batch_completes_at_once_and_leaves_the_rest_for_the_next() {
    let (_deliveries, mut connection) = delivered(&[1, 2, 3, 4]);
    let cancellation = IngestorReadCancellation::new();
    let started = Instant::now();

    let first = read_batch(
        &mut connection,
        request(3, Some(LONG_BATCH_TIMEOUT)),
        &cancellation,
    )
    .await;
    let next = read_batch(&mut connection, request(1, None), &cancellation).await;

    assert_eq!(first, Read::Completed(vec![1, 2, 3]));
    assert_eq!(next, Read::Completed(vec![4]));
    assert_eq!(started.elapsed(), Duration::ZERO);
}

#[nervix_primitives::test(start_paused = true)]
async fn a_read_of_one_message_or_without_a_batch_timeout_completes_with_its_first_publish() {
    let (_deliveries, mut connection) = delivered(&[1, 2]);
    let cancellation = IngestorReadCancellation::new();

    let single = read_batch(
        &mut connection,
        request(1, Some(LONG_BATCH_TIMEOUT)),
        &cancellation,
    )
    .await;
    let untimed = read_batch(&mut connection, request(8, None), &cancellation).await;

    assert_eq!(single, Read::Completed(vec![1]));
    assert_eq!(untimed, Read::Completed(vec![2]));
}

#[nervix_primitives::test(start_paused = true)]
async fn a_connection_lost_while_a_batch_gathers_fails_the_read() {
    let (deliveries, mut connection) = delivered(&[1]);
    drop(deliveries);

    let failed = MqttTopicIngestor::read_batch(
        &mut connection,
        request(8, Some(LONG_BATCH_TIMEOUT)),
        &IngestorReadCancellation::new(),
    )
    .await;

    let Err(error) = failed else {
        panic!("a read whose connection is lost while it gathers fails");
    };
    assert!(matches!(
        error.current_context(),
        MqttTopicIngestorError::Receive
    ));
}

#[nervix_primitives::test(start_paused = true)]
async fn a_batch_timeout_beyond_the_clock_fails_the_read() {
    let (_deliveries, mut connection) = delivered(&[1, 2]);

    let failed = MqttTopicIngestor::read_batch(
        &mut connection,
        request(8, Some(Duration::MAX)),
        &IngestorReadCancellation::new(),
    )
    .await;

    let Err(error) = failed else {
        panic!("a batch deadline the clock cannot hold fails the read");
    };
    assert!(matches!(
        error.current_context(),
        MqttTopicIngestorError::BatchDeadline
    ));
}

/// The largest complete publish, in bytes, a client that leaves `max_packet_size` out admits.
fn default_admission_bytes() -> usize {
    let client = [ClientConfigEntry {
        key: "addr".to_string(),
        value: "mqtt://127.0.0.1:1883".to_string(),
    }];
    let admission = MqttClientConfig::parse(&client)
        .assured("an address alone is a valid MQTT client configuration")
        .max_packet_size();
    usize::try_from(admission.get()).assured("the declared admission bound fits the address space")
}

/// The handle of an ingestor instance on a node whose resolver is `fixture`'s, which a check hands
/// to the instance's open and to every resume and read it drives.
fn resolving_host(fixture: &DnsFixture) -> IngestorHost {
    FakeIngestorHost::default()
        .with_dns(fixture.dns.clone())
        .host()
}

/// One ACK-mode ingestor instance subscribing to `events` at QoS 1 through `addr`, whose publishes
/// wait on their acknowledgements `window` at a time.
fn acknowledged_plan(addr: &str, window: NonZeroU64) -> MqttTopicIngestorPlan {
    acknowledged_plan_at(addr, window, MqttQos::Qos1)
}

/// One ACK-mode ingestor instance subscribing to `events` at `qos` through `addr`, whose publishes
/// wait on their acknowledgements `window` at a time.
fn acknowledged_plan_at(addr: &str, window: NonZeroU64, qos: MqttQos) -> MqttTopicIngestorPlan {
    MqttTopicIngestorPlan::new(MqttTopicIngestorSettings {
        instances: vec![vec![ClientConfigEntry {
            key: "addr".to_string(),
            value: addr.to_string(),
        }]]
        .into(),
        default_client_id: ingestor_client_id("default", "ingestor"),
        share_group: "default~ingestor".to_string(),
        topic: "events".to_string(),
        session: MqttSession::Persistent,
        qos,
        acknowledgement_window: Some(window),
    })
}

/// The acknowledgement policy of a client that acknowledges on receipt.
fn on_receipt() -> super::IngestorAcknowledgement {
    super::IngestorAcknowledgement::OnReceipt
}

/// An ingestor of `plan`, opened and resumed with `host`, that `broker` granted its subscription at
/// QoS 1, and the broker's end of the ingestor's connection.
async fn subscribed(
    plan: MqttTopicIngestorPlan,
    host: &IngestorHost,
    broker: &ScriptedBroker,
) -> (MqttTopicIngestor, ScriptedConnection) {
    subscribed_at(plan, host, broker, 1).await
}

/// An ingestor of `plan`, opened and resumed with `host`, that `broker` granted its subscription at
/// the QoS `granted`, and the broker's end of the ingestor's connection.
async fn subscribed_at(
    plan: MqttTopicIngestorPlan,
    host: &IngestorHost,
    broker: &ScriptedBroker,
    granted: u8,
) -> (MqttTopicIngestor, ScriptedConnection) {
    let mut ingestor = MqttTopicIngestor::open(plan, host, 0)
        .await
        .assured("an MQTT ingestor opens without connecting");
    let grant = async {
        let mut connection = broker.accept().await;
        connection.grant_subscription_at(granted).await;
        connection
    };
    let (resumed, connection) = tokio::join!(ingestor.resume(host), grant);
    resumed.assured("the scripted broker granted the subscription");
    (ingestor, connection)
}

#[nervix_primitives::test]
async fn cancelled_reads_through_the_client_hand_over_every_publish_the_broker_sent_once() {
    let fixture = DnsFixture::start().await;
    let host = resolving_host(&fixture);
    let broker = ScriptedBroker::start().await;
    let plan = on_receipt_plan(&broker.addr());
    let (mut ingestor, mut connection) = subscribed(plan, &host, &broker).await;
    connection.write_publish(1, b"1").await;

    // A cancelled read with no active request takes nothing from the socket.
    let cancelled = IngestorReadCancellation::new();
    cancelled.cancel();
    let batch = ingestor
        .next_batch(&host, request(8, Some(LONG_BATCH_TIMEOUT)), &cancelled)
        .await
        .assured("the scripted broker keeps the connection open");
    assert!(matches!(batch, IngestorBatch::Interrupted { gathered } if gathered.is_empty()));

    let cancellation = IngestorReadCancellation::new();
    let cancel_on_delivery = async {
        assert_eq!(connection.read_puback().await, 1);
        cancellation.cancel();
    };
    let (batch, ()) = timeout(OBSERVATION_BUDGET, async {
        tokio::join!(
            ingestor.next_batch(&host, request(8, Some(LONG_BATCH_TIMEOUT)), &cancellation),
            cancel_on_delivery,
        )
    })
    .await
    .assured("the active read delivers a publish, then finishes on cancellation");
    let IngestorBatch::Interrupted { gathered } =
        batch.assured("the scripted broker keeps the connection open")
    else {
        panic!("cancellation ends the active read without waiting for the batch timeout");
    };
    let mut handed_over = gathered
        .iter()
        .map(|message| message.payload().to_vec())
        .collect::<Vec<_>>();

    connection.write_publish(2, b"2").await;
    for _ in handed_over.len()..2 {
        let batch = read_whole_batch(&mut ingestor, &host, 1).await;
        handed_over.extend(batch.iter().map(|message| message.payload().to_vec()));
    }
    assert_eq!(handed_over, [b"1".to_vec(), b"2".to_vec()]);
}

#[nervix_primitives::test]
async fn oversized_publishes_are_counted_and_acknowledged_before_the_next_publish() {
    for manual in [false, true] {
        nervix_primitives::task::consume_budget().await;
        let fixture = DnsFixture::start().await;
        let host = resolving_host(&fixture);
        let broker = ScriptedBroker::start().await;
        let mut plan = acknowledged_plan(&broker.addr(), NonZeroU64::MIN);
        if !manual {
            plan.acknowledgement = on_receipt();
        }
        let (mut ingestor, mut connection) = subscribed(plan, &host, &broker).await;
        let maximum = default_admission_bytes();
        // The payload fills the admission bound, so its complete packet exceeds it.
        connection.write_publish(1, &vec![b'x'; maximum]).await;
        connection.write_publish(2, b"2").await;

        let cancellation = IngestorReadCancellation::new();
        let read = ingestor.next_batch(&host, request(8, Some(LONG_BATCH_TIMEOUT)), &cancellation);
        let Ok(result) = timeout(OBSERVATION_BUDGET, read).await else {
            panic!("the oversized publish was not consumed within {OBSERVATION_BUDGET:?}");
        };
        let batch = result.assured("a bounded oversized publish keeps its broker connection");
        let IngestorBatch::Oversized { payloads } = batch else {
            panic!("the ingestor reports the consumed oversized payload before ordinary messages");
        };
        assert_eq!(payloads.get(), 1);
        let Ok(packet_id) = timeout(OBSERVATION_BUDGET, connection.read_puback()).await else {
            panic!("the oversized publish's PUBACK was not written within {OBSERVATION_BUDGET:?}");
        };
        assert_eq!(packet_id, 1);

        let messages = read_whole_batch(&mut ingestor, &host, 1).await;
        assert_eq!(messages[0].payload(), b"2");
        if manual {
            ingestor
                .acknowledge(&positions(&messages))
                .await
                .assured("the connected ingestor writes the ordinary publish's acknowledgement");
        }
        let Ok(packet_id) = timeout(OBSERVATION_BUDGET, connection.read_puback()).await else {
            panic!("the ordinary publish's PUBACK was not written within {OBSERVATION_BUDGET:?}");
        };
        assert_eq!(packet_id, 2);
    }
}

#[nervix_primitives::test]
async fn a_declared_max_packet_size_admits_a_publish_above_the_default_bound() {
    let fixture = DnsFixture::start().await;
    let host = resolving_host(&fixture);
    let broker = ScriptedBroker::start().await;
    let mut plan = acknowledged_plan(&broker.addr(), NonZeroU64::MIN);
    plan.instances = vec![vec![
        ClientConfigEntry {
            key: "addr".to_string(),
            value: broker.addr(),
        },
        ClientConfigEntry {
            key: "max_packet_size".to_string(),
            value: "32768".to_string(),
        },
    ]]
    .into();
    let (mut ingestor, mut connection) = subscribed(plan, &host, &broker).await;
    // The payload alone fills the default bound, so only the declared one admits its packet.
    let payload = vec![b'x'; default_admission_bytes()];
    connection.write_publish(1, &payload).await;

    let messages = read_whole_batch(&mut ingestor, &host, 1).await;
    assert_eq!(messages[0].payload(), payload.as_slice());
    ingestor
        .acknowledge(&positions(&messages))
        .await
        .assured("the connected ingestor writes the admitted publish's acknowledgement");
    let Ok(packet_id) = timeout(OBSERVATION_BUDGET, connection.read_puback()).await else {
        panic!("the admitted publish's PUBACK was not written within {OBSERVATION_BUDGET:?}");
    };
    assert_eq!(packet_id, 1);
}

#[nervix_primitives::test]
async fn an_oversized_publish_splits_a_parallel_batch_without_losing_its_neighbours() {
    let fixture = DnsFixture::start().await;
    let host = resolving_host(&fixture);
    let broker = ScriptedBroker::start().await;
    let plan = acknowledged_plan(&broker.addr(), nonzero_ext::nonzero!(3_u64));
    let (mut ingestor, mut connection) = subscribed(plan, &host, &broker).await;
    let maximum = default_admission_bytes();
    connection.write_publish(1, b"1").await;
    connection.write_publish(2, &vec![b'x'; maximum]).await;
    connection.write_publish(3, b"3").await;

    let cancellation = IngestorReadCancellation::new();
    let reading = ingestor.next_batch(&host, request(3, Some(LONG_BATCH_TIMEOUT)), &cancellation);
    let Ok(result) = timeout(OBSERVATION_BUDGET, reading).await else {
        panic!("the partial batch was not returned within {OBSERVATION_BUDGET:?}");
    };
    let batch = result.assured("an oversized publish does not fail a partial batch");
    let IngestorBatch::Messages(first) = batch else {
        panic!("the ordinary publish before the oversized one completes its partial batch");
    };
    assert_eq!(Read::ids(&first), vec![b'1']);
    ingestor
        .acknowledge(&positions(&first))
        .await
        .assured("the first ordinary publish's acknowledgement is written");
    let Ok(packet_id) = timeout(OBSERVATION_BUDGET, connection.read_puback()).await else {
        panic!("the first ordinary acknowledgement did not reach the broker");
    };
    assert_eq!(packet_id, 1);

    let batch = ingestor
        .next_batch(
            &host,
            request(3, Some(LONG_BATCH_TIMEOUT)),
            &IngestorReadCancellation::new(),
        )
        .await
        .assured("the consumed oversized notification is retained");
    let IngestorBatch::Oversized { payloads } = batch else {
        panic!("the next read reports the oversized publish exactly once");
    };
    assert_eq!(payloads.get(), 1);
    let Ok(packet_id) = timeout(OBSERVATION_BUDGET, connection.read_puback()).await else {
        panic!("the oversized acknowledgement did not reach the broker");
    };
    assert_eq!(packet_id, 2);
    let last = read_whole_batch(&mut ingestor, &host, 1).await;
    assert_eq!(Read::ids(&last), vec![b'3']);
    ingestor
        .acknowledge(&positions(&last))
        .await
        .assured("the final ordinary publish's acknowledgement is written");
    let Ok(packet_id) = timeout(OBSERVATION_BUDGET, connection.read_puback()).await else {
        panic!("the final ordinary acknowledgement did not reach the broker");
    };
    assert_eq!(packet_id, 3);
}

#[nervix_primitives::test]
async fn a_connection_the_broker_closes_fails_the_read_and_is_dropped() {
    let fixture = DnsFixture::start().await;
    let host = resolving_host(&fixture);
    let broker = ScriptedBroker::start().await;
    let plan = acknowledged_plan(&broker.addr(), NonZeroU64::MIN);
    let (mut ingestor, mut connection) = subscribed(plan, &host, &broker).await;
    connection.write_publish(1, b"1").await;
    drop(connection);

    let cancellation = IngestorReadCancellation::new();
    let reading = ingestor.next_batch(&host, request(8, Some(LONG_BATCH_TIMEOUT)), &cancellation);
    let Ok(read) = timeout(OBSERVATION_BUDGET, reading).await else {
        panic!(
            "a read whose connection the broker closed was still waiting after \
             {OBSERVATION_BUDGET:?}"
        );
    };

    let Err(error) = read else {
        panic!("a read whose connection the broker closed fails");
    };
    assert!(matches!(
        error.current_context(),
        IngestorError::Read { connector: "MQTT" }
    ));
    assert!(matches!(
        error.downcast_ref::<MqttTopicIngestorError>(),
        Some(MqttTopicIngestorError::Receive)
    ));
    assert!(
        ingestor.needs_resume(),
        "a read that lost its connection drops it, so the ingestor resumes before it reads again"
    );
}

/// The control packet type of PINGREQ, which the high nibble of a packet's first byte holds.
const PINGREQ: u8 = 12;

/// Reads one complete batch of `messages` publishes the scripted broker already wrote, through the
/// client, with the `host` the ingestor was opened with.
async fn read_whole_batch(
    ingestor: &mut MqttTopicIngestor,
    host: &IngestorHost,
    messages: usize,
) -> Vec<MqttTopicIngestorMessage> {
    let cancellation = IngestorReadCancellation::new();
    let reading = ingestor.next_batch(
        host,
        request(messages, Some(LONG_BATCH_TIMEOUT)),
        &cancellation,
    );
    let Ok(batch) = timeout(OBSERVATION_BUDGET, reading).await else {
        panic!("the client received {messages} publishes within {OBSERVATION_BUDGET:?}");
    };
    let batch = batch.assured("the scripted broker keeps the connection open");
    let IngestorBatch::Messages(read) = batch else {
        panic!("an uncancelled read of a full batch completes with its messages");
    };
    assert_eq!(
        read.len(),
        messages,
        "the batch holds every publish it asked for"
    );
    read
}

/// The positions of `messages`, which the host acknowledges or rejects together.
fn positions(messages: &[MqttTopicIngestorMessage]) -> Vec<super::MqttTopicIngestorPosition> {
    let mut positions = Vec::with_capacity(messages.len());
    for message in messages {
        positions.push(message.position().clone());
    }
    positions
}

/// Reads the `count` PUBACKs the client sends next, and returns the packet identifiers they
/// acknowledge, in the order the client wrote them.
async fn read_pubacks(connection: &mut ScriptedConnection, count: usize) -> Vec<u16> {
    let mut acknowledged = Vec::with_capacity(count);
    for _ in 0..count {
        nervix_primitives::task::consume_budget().await;
        let Ok(packet_id) = timeout(OBSERVATION_BUDGET, connection.read_puback()).await else {
            panic!("the client wrote {count} PUBACKs within {OBSERVATION_BUDGET:?}");
        };
        acknowledged.push(packet_id);
    }
    acknowledged
}

#[nervix_primitives::test]
async fn an_acknowledged_batch_has_written_every_puback_it_asks_for() {
    let fixture = DnsFixture::start().await;
    let host = resolving_host(&fixture);
    let broker = ScriptedBroker::start().await;
    let window = NonZeroU64::new(3).assured("three is non-zero");
    let plan = acknowledged_plan(&broker.addr(), window);
    let (mut ingestor, mut connection) = subscribed(plan, &host, &broker).await;
    for packet_id in 1..=3_u16 {
        connection.write_publish(packet_id, b"x").await;
    }
    let read = read_whole_batch(&mut ingestor, &host, 3).await;

    let positions = positions(&read);
    let acknowledging = ingestor.acknowledge(&positions);
    let Ok(acknowledged) = timeout(OBSERVATION_BUDGET, acknowledging).await else {
        panic!("an acknowledgement through a polled connection returned within its budget");
    };
    acknowledged.assured("the connection wrote every PUBACK the batch asks for");

    assert_eq!(
        read_pubacks(&mut connection, 3).await,
        [1, 2, 3],
        "the broker received every PUBACK the batch asks for, in order"
    );
}

/// Reads the `count` PUBRECs the client sends next, and returns the packet identifiers they record,
/// in the order the client wrote them.
async fn read_pubrecs(connection: &mut ScriptedConnection, count: usize) -> Vec<u16> {
    let mut recorded = Vec::with_capacity(count);
    for _ in 0..count {
        nervix_primitives::task::consume_budget().await;
        let Ok(packet_id) = timeout(OBSERVATION_BUDGET, connection.read_pubrec()).await else {
            panic!("the client wrote {count} PUBRECs within {OBSERVATION_BUDGET:?}");
        };
        recorded.push(packet_id);
    }
    recorded
}

/// Releases each of `packet_ids` with a PUBREL and returns the packet identifiers the client's
/// PUBCOMPs complete, in the order the client wrote them.
async fn release(connection: &mut ScriptedConnection, packet_ids: &[u16]) -> Vec<u16> {
    for packet_id in packet_ids {
        connection.pubrel(*packet_id).await;
    }
    let mut completed = Vec::with_capacity(packet_ids.len());
    for _ in packet_ids {
        nervix_primitives::task::consume_budget().await;
        let Ok(packet_id) = timeout(OBSERVATION_BUDGET, connection.read_pubcomp()).await else {
            panic!(
                "the client wrote {} PUBCOMPs within {OBSERVATION_BUDGET:?}",
                packet_ids.len()
            );
        };
        completed.push(packet_id);
    }
    completed
}

#[nervix_primitives::test]
async fn an_acknowledged_exactly_once_batch_has_written_every_pubrec_and_completes_each_release() {
    let fixture = DnsFixture::start().await;
    let host = resolving_host(&fixture);
    let broker = ScriptedBroker::start().await;
    let window = NonZeroU64::new(3).assured("three is non-zero");
    let plan = acknowledged_plan_at(&broker.addr(), window, MqttQos::Qos2);
    let (mut ingestor, mut connection) = subscribed_at(plan, &host, &broker, 2).await;
    for packet_id in 1..=3_u16 {
        connection.write_publish_exactly_once(packet_id, b"x").await;
    }
    let read = read_whole_batch(&mut ingestor, &host, 3).await;
    for message in &read {
        assert_eq!(message.position().publish().qos, QoS::ExactlyOnce);
    }

    let positions = positions(&read);
    let acknowledging = ingestor.acknowledge(&positions);
    let Ok(acknowledged) = timeout(OBSERVATION_BUDGET, acknowledging).await else {
        panic!("an acknowledgement through a polled connection returned within its budget");
    };
    acknowledged.assured("the connection wrote every PUBREC the batch asks for");

    assert_eq!(
        read_pubrecs(&mut connection, 3).await,
        [1, 2, 3],
        "the broker received every PUBREC the batch asks for, in order"
    );
    assert_eq!(
        release(&mut connection, &[1, 2, 3]).await,
        [1, 2, 3],
        "the connection completed every release the broker sent"
    );
}

/// The Retain As Published option of an MQTT 5 subscription, in its options byte.
const RETAIN_AS_PUBLISHED: u8 = 0b0000_1000;

#[nervix_primitives::test]
async fn a_subscription_asks_the_broker_to_keep_the_retain_flag_its_publisher_wrote() {
    let fixture = DnsFixture::start().await;
    let host = resolving_host(&fixture);
    let broker = ScriptedBroker::start().await;
    let plan = acknowledged_plan(&broker.addr(), NonZeroU64::MIN);
    let mut ingestor = MqttTopicIngestor::open(plan, &host, 0)
        .await
        .assured("an MQTT ingestor opens without connecting");
    let subscribing = async {
        let mut connection = broker.accept().await;
        let (packet_type, subscribe) = connection.read_packet().await;
        assert_eq!(packet_type, 8, "the client subscribes once connected");
        // SUBACK: the SUBSCRIBE's packet identifier, an empty property section, QoS 1 granted.
        connection
            .write(&[0x90, 0x04, subscribe[0], subscribe[1], 0, 1])
            .await;
        subscribe
    };
    let (resumed, subscribe) = tokio::join!(ingestor.resume(&host), subscribing);
    resumed.assured("the scripted broker granted the subscription");

    // The packet identifier, an empty property section, and the filter with its two-byte length
    // come before the filter's options.
    let filter_bytes = usize::from(u16::from_be_bytes([subscribe[3], subscribe[4]]));
    let filter = &subscribe[5..5 + filter_bytes];
    assert_eq!(filter, b"$share/default~ingestor/events");
    let options = subscribe[5 + filter_bytes];
    assert_eq!(options, RETAIN_AS_PUBLISHED | 1, "QoS 1, as published");
}

#[nervix_primitives::test]
async fn a_rejected_publish_is_read_again_with_the_row_its_packet_arrived_with() {
    let fixture = DnsFixture::start().await;
    let host = resolving_host(&fixture);
    let broker = ScriptedBroker::start().await;
    let window = NonZeroU64::new(2).assured("two is non-zero");
    let plan = acknowledged_plan(&broker.addr(), window);
    let (mut ingestor, mut connection) = subscribed(plan, &host, &broker).await;
    connection.write_publish(7, b"first delivery").await;
    connection
        .write_duplicate_retained_publish(8, b"delivered again")
        .await;

    let first = read_whole_batch(&mut ingestor, &host, 2).await;
    let rows = [
        RetainedIngestMetadata::capture(first[0].metadata().fields),
        RetainedIngestMetadata::capture(first[1].metadata().fields),
    ];
    let first_positions = positions(&first);
    let rejecting = ingestor.reject(&first_positions);
    let Ok(rejected) = timeout(OBSERVATION_BUDGET, rejecting).await else {
        panic!("a rejection on a live connection returned within its budget");
    };
    rejected.assured("a live connection replays what the host rejected");
    let again = read_whole_batch(&mut ingestor, &host, 2).await;

    assert_eq!(
        RetainedIngestMetadata::capture(again[0].metadata().fields),
        rows[0],
        "reading a publish again locally is no redelivery by the broker"
    );
    assert_eq!(
        RetainedIngestMetadata::capture(again[1].metadata().fields),
        rows[1]
    );
    let retain_and_duplicate =
        |row: &RetainedIngestMetadata| (row.values()[1].clone(), row.values()[3].clone());
    let flagged = RetainedIngestMetadataValue::Bool(true);
    let unflagged = RetainedIngestMetadataValue::Bool(false);
    assert_eq!(
        retain_and_duplicate(&rows[0]),
        (unflagged.clone(), unflagged)
    );
    assert_eq!(retain_and_duplicate(&rows[1]), (flagged.clone(), flagged));
}

#[nervix_primitives::test]
async fn a_rejected_exactly_once_publish_is_read_again_and_recorded_once_it_is_acknowledged() {
    let fixture = DnsFixture::start().await;
    let host = resolving_host(&fixture);
    let broker = ScriptedBroker::start().await;
    let plan = acknowledged_plan_at(&broker.addr(), NonZeroU64::MIN, MqttQos::Qos2);
    let (mut ingestor, mut connection) = subscribed_at(plan, &host, &broker, 2).await;
    connection.write_publish_exactly_once(7, b"retried").await;
    let first = read_whole_batch(&mut ingestor, &host, 1).await;
    let first_positions = positions(&first);
    let rejecting = ingestor.reject(&first_positions);
    let Ok(rejected) = timeout(OBSERVATION_BUDGET, rejecting).await else {
        panic!("a rejection on a live connection returned within its budget");
    };
    rejected.assured("a live connection replays what the host rejected");

    let again = read_whole_batch(&mut ingestor, &host, 1).await;
    assert_eq!(
        again[0].payload(),
        b"retried",
        "the rejected publish is read again ahead of anything the broker sends next"
    );
    let again_positions = positions(&again);
    let acknowledging = ingestor.acknowledge(&again_positions);
    let Ok(acknowledged) = timeout(OBSERVATION_BUDGET, acknowledging).await else {
        panic!("an acknowledgement through a polled connection returned within its budget");
    };
    acknowledged.assured("the connection wrote the PUBREC the publish asks for");

    // The client wrote nothing for the rejection, so the first packet the broker reads records the
    // acknowledged publish, and the one after it completes its release.
    assert_eq!(read_pubrecs(&mut connection, 1).await, [7]);
    assert_eq!(release(&mut connection, &[7]).await, [7]);
}

#[nervix_primitives::test]
async fn a_connection_sends_its_keep_alive_while_its_ingestor_reads_nothing() {
    let fixture = DnsFixture::start().await;
    let host = resolving_host(&fixture);
    let broker = ScriptedBroker::start().await;
    let plan = acknowledged_plan(&broker.addr(), NonZeroU64::MIN);
    let mut ingestor = MqttTopicIngestor::open(plan, &host, 0)
        .await
        .assured("an MQTT ingestor opens without connecting");
    let grant = async {
        let mut connection = broker.accept_announcing_keep_alive(1).await;
        connection.grant_subscription().await;
        connection
    };
    let (resumed, mut connection) = tokio::join!(ingestor.resume(&host), grant);
    resumed.assured("the scripted broker granted the subscription");

    // From here on the ingestor reads nothing, as while its host waits on acknowledgement trees.
    let Ok((packet_type, _)) = timeout(OBSERVATION_BUDGET, connection.read_packet()).await else {
        panic!(
            "a connection whose broker announced a one-second keep-alive sent nothing within \
             {OBSERVATION_BUDGET:?}"
        );
    };
    assert_eq!(
        packet_type, PINGREQ,
        "the connection keeps its keep-alive while its ingestor reads nothing"
    );
    assert!(!ingestor.needs_resume());
}

#[nervix_primitives::test]
async fn a_batch_of_a_whole_window_of_publishes_is_acknowledged_without_waiting_for_room() {
    let fixture = DnsFixture::start().await;
    let host = resolving_host(&fixture);
    let broker = ScriptedBroker::start().await;
    let window = NonZeroU64::new(1_500).assured("1,500 is non-zero");
    let plan = acknowledged_plan(&broker.addr(), window);
    let (mut ingestor, mut connection) = subscribed(plan, &host, &broker).await;
    for packet_id in 1..=1_500_u16 {
        connection.write_publish(packet_id, b"x").await;
    }
    let read = read_whole_batch(&mut ingestor, &host, 1_500).await;

    let positions = positions(&read);
    let acknowledging = ingestor.acknowledge(&positions);
    let Ok(acknowledged) = timeout(OBSERVATION_BUDGET, acknowledging).await else {
        panic!(
            "acknowledging a whole window of 1,500 publishes still waited after \
             {OBSERVATION_BUDGET:?}"
        );
    };
    acknowledged.assured("the connection wrote every PUBACK the batch asks for");

    let mut expected = Vec::with_capacity(1_500);
    expected.extend(1..=1_500_u16);
    assert_eq!(read_pubacks(&mut connection, 1_500).await, expected);
}

#[nervix_primitives::test]
async fn an_acknowledgement_after_its_connection_ended_fails_and_drops_the_connection() {
    let fixture = DnsFixture::start().await;
    let host = resolving_host(&fixture);
    let broker = ScriptedBroker::start().await;
    let plan = acknowledged_plan(&broker.addr(), NonZeroU64::MIN);
    let (mut ingestor, mut connection) = subscribed(plan, &host, &broker).await;
    connection.write_publish(1, b"x").await;
    let read = read_whole_batch(&mut ingestor, &host, 1).await;
    drop(connection);
    let deadline = Instant::now()
        .checked_add(OBSERVATION_BUDGET)
        .assured("thirty seconds after now fits the monotonic clock");
    loop {
        nervix_primitives::task::consume_budget().await;
        let ended = match &ingestor.connection {
            super::MqttIngestorConnection::Running { connection, .. } => connection.has_ended(),
            super::MqttIngestorConnection::Disconnected
            | super::MqttIngestorConnection::RetiringSubscription
            | super::MqttIngestorConnection::Establishing(_)
            | super::MqttIngestorConnection::Confirming(_) => {
                panic!("the ingestor keeps its connection until it reads or acknowledges")
            }
        };
        if ended {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the connection noticed the broker closed it within {OBSERVATION_BUDGET:?}"
        );
        sleep(RECEIVE_INTERVAL).await;
    }

    let Err(error) = ingestor.acknowledge(&positions(&read)).await else {
        panic!("an acknowledgement whose connection ended cannot be written");
    };
    assert!(matches!(
        error.current_context(),
        IngestorError::Acknowledge { connector: "MQTT" }
    ));
    assert!(
        error.frames().any(|frame| matches!(
            frame.downcast_ref::<MqttTopicIngestorError>(),
            Some(MqttTopicIngestorError::Receive)
        )),
        "the lost connection is the cause beneath the acknowledgement: {error:?}"
    );
    assert!(
        ingestor.needs_resume(),
        "an acknowledgement that failed drops its connection, so the ingestor resumes first"
    );
    let Err(rejected) = ingestor.reject(&positions(&read)).await else {
        panic!("a publish whose connection ended cannot be rejected on another one");
    };
    assert!(matches!(
        rejected.current_context(),
        IngestorError::Reject { connector: "MQTT" }
    ));
}

#[nervix_primitives::test]
async fn every_downgraded_subscription_fails_before_the_ingestor_is_ready() {
    let fixture = DnsFixture::start().await;
    let host = resolving_host(&fixture);
    for (requested, granted) in [(MqttQos::Qos1, 0), (MqttQos::Qos2, 0), (MqttQos::Qos2, 1)] {
        nervix_primitives::task::consume_budget().await;
        for manual in [false, true] {
            nervix_primitives::task::consume_budget().await;
            let broker = ScriptedBroker::start().await;
            let mut plan = acknowledged_plan_at(&broker.addr(), NonZeroU64::MIN, requested);
            if !manual {
                plan.acknowledgement = on_receipt();
            }
            let mut ingestor = MqttTopicIngestor::open(plan, &host, 0)
                .await
                .assured("opening does not connect");
            let grant = async {
                let mut connection = broker.accept().await;
                connection.grant_subscription_at(granted).await;
                connection
            };
            let Ok((resumed, _connection)) = timeout(OBSERVATION_BUDGET, async {
                tokio::join!(ingestor.resume(&host), grant)
            })
            .await
            else {
                panic!("the broker did not answer the subscription within {OBSERVATION_BUDGET:?}");
            };
            let error = resumed.expect_err("a grant below the declared QoS refuses readiness");
            assert!(format!("{error:#}").contains(&format!(
                "the MQTT broker granted QOS {granted} below requested QOS {}",
                requested.spelling()
            )));
            let cause = error
                .downcast_ref::<MqttTopicIngestorError>()
                .expect("the resume report retains its typed subscription cause");
            let MqttTopicIngestorError::SubscriptionDowngraded {
                requested: observed_requested,
                granted: observed_granted,
            } = cause
            else {
                panic!("expected the typed downgrade, got {error:?}");
            };
            assert_eq!(*observed_requested, requested);
            assert_eq!(observed_granted.level(), granted);
            assert!(
                ingestor.needs_resume(),
                "a refused subscription installs no running connection"
            );
            assert!(matches!(
                ingestor.connection,
                super::MqttIngestorConnection::RetiringSubscription
            ));
            ingestor
                .suspend()
                .await
                .assured("suspension just drops the connection");
            assert!(
                matches!(
                    ingestor.connection,
                    super::MqttIngestorConnection::RetiringSubscription
                ),
                "suspension preserves the retirement before another resume"
            );
        }
    }
}

#[test]
fn subscription_setup_keeps_the_connection_phase_within_two_words() {
    assert_eq!(
        std::mem::size_of::<super::MqttIngestorConnection>(),
        2 * std::mem::size_of::<usize>(),
        "pending setup adds no space to an established ingestor's connection phase",
    );
}

#[nervix_primitives::test]
async fn cancelled_connection_setup_before_connack_releases_startup_resources() {
    for replacement in [false, true] {
        let fixture = DnsFixture::start().await;
        let host = resolving_host(&fixture);
        let broker = ScriptedBroker::start().await;
        let plan = acknowledged_plan(&broker.addr(), NonZeroU64::MIN);
        let mut ingestor = MqttTopicIngestor::open(plan, &host, 0)
            .await
            .assured("opening does not connect");
        if replacement {
            let refusal = async {
                let mut connection = broker.accept().await;
                connection.refuse_subscription().await;
                connection
            };
            let (result, connection) = timeout(OBSERVATION_BUDGET, async {
                tokio::join!(ingestor.resume(&host), refusal)
            })
            .await
            .assured("the initial refusal completes");
            assert!(result.is_err());
            drop(connection);
        }
        let mut connection =
            {
                let pending = async {
                    if replacement {
                        let mut cleanup = broker.accept_expiring_session().await;
                        let (packet, body) = cleanup.read_packet().await;
                        assert_eq!(packet, 10);
                        cleanup.write(&[0xb0, 4, body[0], body[1], 0, 0]).await;
                        cleanup.expect_session_expiry_zero().await;
                    }
                    broker.accept_without_reply().await
                };
                let mut resuming = ingestor.resume(&host);
                timeout(OBSERVATION_BUDGET, async {
                nervix_primitives::select! {
                    result = &mut resuming => panic!("setup finished before CONNACK: {result:?}"),
                    connection = pending => connection,
                }
            }).await.assured("the client sends CONNECT")
            };
        timeout(OBSERVATION_BUDGET, connection.expect_closed())
            .await
            .expect("cancelling setup before CONNACK promptly releases its transport");
        assert!(ingestor.needs_resume());
        if replacement {
            assert!(
                matches!(
                    ingestor.connection,
                    super::MqttIngestorConnection::RetiringSubscription
                ),
                "cancelling the replacement connection keeps retirement pending"
            );
        }
    }
}

#[nervix_primitives::test]
async fn cancelled_subscription_setup_keeps_a_replacement_refusal() {
    let fixture = DnsFixture::start().await;
    let host = resolving_host(&fixture);
    let broker = ScriptedBroker::start().await;
    let plan = acknowledged_plan(&broker.addr(), NonZeroU64::MIN);
    let mut ingestor = MqttTopicIngestor::open(plan, &host, 0)
        .await
        .assured("opening does not connect");
    let refusal = async {
        let mut connection = broker.accept().await;
        connection.refuse_subscription().await;
        connection
    };
    let (result, connection) = timeout(OBSERVATION_BUDGET, async {
        tokio::join!(ingestor.resume(&host), refusal)
    })
    .await
    .assured("the initial refusal completes");
    assert!(result.is_err());
    drop(connection);
    let (mut connection, packet_id) =
        {
            let pending = async {
                let mut cleanup = broker.accept_expiring_session().await;
                let (packet, body) = cleanup.read_packet().await;
                assert_eq!(packet, 10);
                cleanup.write(&[0xb0, 4, body[0], body[1], 0, 0]).await;
                cleanup.expect_session_expiry_zero().await;
                let mut connection = broker.accept().await;
                let (packet, body) = connection.read_packet().await;
                assert_eq!(packet, 8, "the replacement is waiting for its SUBACK");
                (connection, [body[0], body[1]])
            };
            let mut resuming = ingestor.resume(&host);
            timeout(OBSERVATION_BUDGET, async {
            nervix_primitives::select! {
                result = &mut resuming => panic!("setup finished before its SUBACK: {result:?}"),
                pending = pending => pending,
            }
        }).await.assured("retirement completes and the replacement asks to subscribe")
        };
    // Dropping only the caller's wait must keep this pending protocol exchange on its owner.
    connection
        .write(&[0x90, 4, packet_id[0], packet_id[1], 0, 0x87])
        .await;
    let result = timeout(OBSERVATION_BUDGET, async {
        let mut resuming = ingestor.resume(&host);
        nervix_primitives::select! {
            result = &mut resuming => result,
            retained = broker.accept_retained_session() => {
                let result = resuming.await;
                drop(retained);
                result
            }
        }
    })
    .await
    .assured("the next wait settles the pending subscription");
    let error = result.expect_err("a cancelled wait cannot turn the refused subscription ready");
    assert!(matches!(
        error.downcast_ref::<MqttTopicIngestorError>(),
        Some(MqttTopicIngestorError::SubscriptionRefused { reasons })
            if reasons == &[SubscribeReasonCode::NotAuthorized]
    ));
    assert!(ingestor.needs_resume());
}

#[nervix_primitives::test]
async fn cancelled_subscription_setup_keeps_a_granted_publish() {
    let fixture = DnsFixture::start().await;
    let host = resolving_host(&fixture);
    let broker = ScriptedBroker::start().await;
    let plan = acknowledged_plan(&broker.addr(), NonZeroU64::MIN);
    let mut ingestor = MqttTopicIngestor::open(plan, &host, 0)
        .await
        .assured("opening does not connect");
    let (mut connection, packet_id) =
        {
            let pending = async {
                let mut connection = broker.accept().await;
                let (packet, body) = connection.read_packet().await;
                assert_eq!(packet, 8, "the initial session is waiting for its SUBACK");
                (connection, [body[0], body[1]])
            };
            let mut resuming = ingestor.resume(&host);
            timeout(OBSERVATION_BUDGET, async {
            nervix_primitives::select! {
                result = &mut resuming => panic!("setup finished before its SUBACK: {result:?}"),
                pending = pending => pending,
            }
        }).await.assured("the initial session asks to subscribe")
        };
    connection
        .write(&[0x90, 4, packet_id[0], packet_id[1], 0, 1])
        .await;
    connection.write_publish(17, &[91]).await;
    timeout(OBSERVATION_BUDGET, async {
        let mut resuming = ingestor.resume(&host);
        nervix_primitives::select! {
            result = &mut resuming => result,
            retained = broker.accept_retained_session() => {
                let result = resuming.await;
                drop(retained);
                result
            }
        }
    })
    .await
    .assured("the next wait observes the granted subscription")
    .assured("the granted subscription becomes ready");
    let cancellation = IngestorReadCancellation::new();
    let batch = timeout(
        OBSERVATION_BUDGET,
        ingestor.next_batch(&host, request(1, None), &cancellation),
    )
    .await
    .assured("the granted session retains its queued publish")
    .assured("the queued publish remains readable");
    assert_eq!(Read::of(batch), Read::Completed(vec![91]));
}

#[nervix_primitives::test]
async fn closing_pending_subscription_setup_releases_its_connection() {
    let fixture = DnsFixture::start().await;
    let host = resolving_host(&fixture);
    let broker = ScriptedBroker::start().await;
    let plan = acknowledged_plan(&broker.addr(), NonZeroU64::MIN);
    let mut ingestor = MqttTopicIngestor::open(plan, &host, 0)
        .await
        .assured("opening does not connect");
    let mut connection = {
        let pending = async {
            let mut connection = broker.accept().await;
            let (packet, _) = connection.read_packet().await;
            assert_eq!(packet, 8, "the subscription is awaiting SUBACK");
            connection
        };
        let mut resuming = ingestor.resume(&host);
        timeout(OBSERVATION_BUDGET, async {
            nervix_primitives::select! {
                result = &mut resuming => panic!("setup finished before SUBACK: {result:?}"),
                connection = pending => connection,
            }
        })
        .await
        .assured("the client sends SUBSCRIBE")
    };
    ingestor
        .close()
        .await
        .assured("closing drops the pending exchange");
    timeout(OBSERVATION_BUDGET, connection.expect_closed())
        .await
        .expect("terminal close releases the pending subscription's transport");
    assert!(ingestor.needs_resume());
}

#[nervix_primitives::test]
async fn an_accepted_retained_subscription_delivers_its_queued_publish() {
    let fixture = DnsFixture::start().await;
    let host = resolving_host(&fixture);
    let broker = ScriptedBroker::start().await;
    let plan = acknowledged_plan(&broker.addr(), NonZeroU64::MIN);
    let (mut ingestor, connection) = subscribed(plan, &host, &broker).await;
    ingestor
        .suspend()
        .await
        .assured("the broker keeps the accepted persistent subscription");
    drop(connection);
    let retained_session = async {
        let mut connection = broker.accept_retained_session().await;
        connection.write_publish(17, &[91]).await;
        connection
    };
    let (result, _connection) = timeout(OBSERVATION_BUDGET, async {
        tokio::join!(ingestor.resume(&host), retained_session)
    })
    .await
    .assured("the accepted session resumes without another SUBSCRIBE");
    result.assured("the accepted persistent subscription becomes ready at CONNACK");
    let cancellation = IngestorReadCancellation::new();
    let batch = timeout(
        OBSERVATION_BUDGET,
        ingestor.next_batch(&host, request(1, None), &cancellation),
    )
    .await
    .assured("the queued publish reaches the resumed connection")
    .assured("reading the accepted subscription succeeds");
    assert_eq!(Read::of(batch), Read::Completed(vec![91]));
}

#[nervix_primitives::test]
async fn a_connack_without_shared_subscription_support_refuses_the_ingestor_connection() {
    let fixture = DnsFixture::start().await;
    let broker = ScriptedBroker::start().await;
    let plan = acknowledged_plan(&broker.addr(), NonZeroU64::MIN);
    let mut connection = plan
        .client(0, &fixture.dns)
        .assured("the test client opens");
    let (result, _peer) = timeout(OBSERVATION_BUDGET, async {
        tokio::join!(
            connection.connect(),
            broker.accept_without_shared_subscriptions()
        )
    })
    .await
    .assured("the broker answers the connection attempt");
    let error = result.expect_err("the broker cannot accept the ingestor's shared subscription");
    assert!(matches!(
        error.current_context(),
        MqttTopicIngestorError::SharedSubscriptionsNotSupported
    ));
    assert_eq!(
        MqttTopicIngestorError::report_resume(error).current_context(),
        &IngestorError::Misconfigured { connector: "MQTT" }
    );
}

#[nervix_primitives::test]
async fn a_refused_subscription_cannot_become_ready_from_a_retained_session() {
    let fixture = DnsFixture::start().await;
    let host = resolving_host(&fixture);
    let broker = ScriptedBroker::start().await;
    let plan = acknowledged_plan(&broker.addr(), NonZeroU64::MIN);
    let mut ingestor = MqttTopicIngestor::open(plan, &host, 0)
        .await
        .assured("opening does not connect");
    let refusal = async {
        let mut connection = broker.accept().await;
        connection.refuse_subscription().await;
        connection
    };
    let (result, connection) = timeout(OBSERVATION_BUDGET, async {
        tokio::join!(ingestor.resume(&host), refusal)
    })
    .await
    .assured("the scripted broker answers the subscription within the observation budget");
    let error = result.expect_err("the broker explicitly refused the subscription");
    assert_eq!(
        error.current_context(),
        &IngestorError::Misconfigured { connector: "MQTT" }
    );
    assert!(matches!(
        error.downcast_ref::<MqttTopicIngestorError>(),
        Some(MqttTopicIngestorError::SubscriptionRefused { reasons })
            if reasons == &[SubscribeReasonCode::NotAuthorized]
    ));
    drop(connection);

    // The peer retains the empty session after refusing SUBACK, then ends the retry connection.
    // Cleanup must fail rather than admitting that session as an accepted subscription.
    let retained_session = async {
        let _connection = broker.accept_retained_session().await;
    };
    let (result, ()) = timeout(OBSERVATION_BUDGET, async {
        tokio::join!(ingestor.resume(&host), retained_session)
    })
    .await
    .assured("the retained-session answer and closed peer end the retry within the budget");
    assert!(
        result.is_err(),
        "a retained empty session cannot make a refused subscription ready"
    );
    assert!(ingestor.needs_resume());
    ingestor
        .suspend()
        .await
        .assured("suspension preserves pending subscription retirement");
    assert!(matches!(
        ingestor.connection,
        super::MqttIngestorConnection::RetiringSubscription
    ));
}

#[nervix_primitives::test]
async fn a_refused_subscription_retires_before_a_new_grant() {
    let fixture = DnsFixture::start().await;
    let host = resolving_host(&fixture);
    let broker = ScriptedBroker::start().await;
    let plan = acknowledged_plan(&broker.addr(), NonZeroU64::MIN);
    let mut ingestor = MqttTopicIngestor::open(plan, &host, 0)
        .await
        .assured("opening does not connect");
    let refusal = async {
        let mut connection = broker.accept().await;
        connection.refuse_subscription().await;
        connection
    };
    let (result, connection) = timeout(OBSERVATION_BUDGET, async {
        tokio::join!(ingestor.resume(&host), refusal)
    })
    .await
    .assured("the scripted broker answers the subscription within the observation budget");
    let error = result.expect_err("the broker explicitly refused the subscription");
    assert!(matches!(
        error.downcast_ref::<MqttTopicIngestorError>(),
        Some(MqttTopicIngestorError::SubscriptionRefused { reasons })
            if reasons == &[SubscribeReasonCode::NotAuthorized]
    ));
    drop(connection);
    ingestor
        .suspend()
        .await
        .assured("suspension preserves pending subscription retirement");

    let cleanup_and_grant = async {
        let mut cleanup = broker.accept_expiring_session().await;
        let (packet_type, body) = cleanup.read_packet().await;
        assert_eq!(
            packet_type, 10,
            "retirement unsubscribes the refused filter"
        );
        cleanup.write(&[0xb0, 4, body[0], body[1], 0, 0]).await;
        cleanup.expect_session_expiry_zero().await;
        let mut replacement = broker.accept().await;
        replacement.grant_subscription().await;
        replacement
    };
    let (result, _replacement) = timeout(OBSERVATION_BUDGET, async {
        tokio::join!(ingestor.resume(&host), cleanup_and_grant)
    })
    .await
    .assured("retirement and a new subscription complete within the observation budget");
    result.assured("an accepted replacement subscription becomes ready");
    assert!(!ingestor.needs_resume());
}

#[nervix_primitives::test]
async fn a_downgraded_subscription_retires_its_session_before_another_attempt() {
    let fixture = DnsFixture::start().await;
    let host = resolving_host(&fixture);
    let broker = ScriptedBroker::start().await;
    let plan = acknowledged_plan(&broker.addr(), NonZeroU64::MIN);
    let mut ingestor = MqttTopicIngestor::open(plan, &host, 0)
        .await
        .assured("opening does not connect");
    let refused = async {
        let mut connection = broker.accept().await;
        connection.grant_subscription_at(0).await;
        connection
    };
    let Ok((result, connection)) = timeout(OBSERVATION_BUDGET, async {
        tokio::join!(ingestor.resume(&host), refused)
    })
    .await
    else {
        panic!("the first subscription did not complete within {OBSERVATION_BUDGET:?}");
    };
    assert!(result.is_err(), "the first grant is below the declaration");
    drop(connection);

    // A failed retirement must keep the pending phase, even if the connector is suspended.
    let failed_cleanup = async {
        let _connection = broker.accept_without_reply().await;
    };
    let Ok((result, ())) = timeout(OBSERVATION_BUDGET, async {
        tokio::join!(ingestor.resume(&host), failed_cleanup)
    })
    .await
    else {
        panic!("the failed cleanup did not complete within {OBSERVATION_BUDGET:?}");
    };
    assert!(
        result.is_err(),
        "a peer that closes before CONNACK cannot confirm retirement"
    );
    ingestor
        .suspend()
        .await
        .assured("suspension just drops the running connection");
    assert!(matches!(
        ingestor.connection,
        super::MqttIngestorConnection::RetiringSubscription
    ));

    let cleanup_and_grant = async {
        let mut cleanup = broker.accept_expiring_session().await;
        let (packet_type, body) = cleanup.read_packet().await;
        assert_eq!(
            packet_type, 10,
            "the rejected filter is unsubscribed before retrying"
        );
        cleanup.write(&[0xb0, 4, body[0], body[1], 0, 0]).await;
        cleanup.expect_session_expiry_zero().await;
        let mut replacement = broker.accept().await;
        replacement.grant_subscription_at(1).await;
        replacement
    };
    let Ok((result, _replacement)) = timeout(OBSERVATION_BUDGET, async {
        tokio::join!(ingestor.resume(&host), cleanup_and_grant)
    })
    .await
    else {
        panic!(
            "the cleanup and replacement subscription did not complete within \
             {OBSERVATION_BUDGET:?}"
        );
    };
    result.assured("the broker retired the rejected session and granted the declared QoS");
    assert!(
        !ingestor.needs_resume(),
        "only the accepted replacement becomes ready"
    );
}

/// Answers the cleanup connection of an instance that retires its session: a clean start, the
/// declared filter's `UNSUBSCRIBE`, and `DISCONNECT` with session expiry zero.
async fn answer_retirement(broker: &ScriptedBroker) {
    let mut cleanup = broker.accept_expiring_session().await;
    let (packet_type, body) = cleanup.read_packet().await;
    assert_eq!(
        packet_type, 10,
        "retirement unsubscribes the declared filter"
    );
    cleanup.write(&[0xb0, 4, body[0], body[1], 0, 0]).await;
    cleanup.expect_session_expiry_zero().await;
}

/// The host's record of an instance's retirements: how many it recorded, and whether it refuses the
/// next one.
#[derive(Debug, Default)]
struct RetirementLedger {
    recorded: AtomicU64,
    refuses: AtomicBool,
}

impl RetirementLedger {
    fn recorded(&self) -> u64 {
        self.recorded.load(Ordering::Relaxed)
    }
}

/// The host side of a retirement, recording into the ledger a check reads.
struct LedgerRecord(StdArc<RetirementLedger>);

#[async_trait::async_trait]
impl SessionRetirementServices for LedgerRecord {
    async fn record_retired(&self) -> Result<(), Report<SessionRetirementRecordError>> {
        if self.0.refuses.swap(false, Ordering::Relaxed) {
            return Err(Report::new(SessionRetirementRecordError));
        }
        self.0.recorded.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

/// The handle of an instance on a node whose resolver is `fixture`'s, whose host hands it a
/// retirement it owes, made by the host already when `retired_by_host`, and the ledger it records
/// into.
fn owing_host(
    fixture: &DnsFixture,
    retired_by_host: bool,
) -> (IngestorHost, StdArc<RetirementLedger>) {
    let ledger = StdArc::new(RetirementLedger::default());
    let record = LedgerRecord(ledger.clone());
    let retirement = if retired_by_host {
        SessionRetirement::retired_by_host(record)
    } else {
        SessionRetirement::owed(record)
    };
    let host = FakeIngestorHost::default()
        .with_dns(fixture.dns.clone())
        .with_session_retirement(retirement)
        .host();
    (host, ledger)
}

/// Whether `ingestor` still owes its session the retirement its host handed it.
fn owes_retirement(ingestor: &MqttTopicIngestor) -> bool {
    match &ingestor.retirement {
        Some(retirement) => retirement.is_outstanding(),
        None => false,
    }
}

#[nervix_primitives::test]
async fn an_instance_owing_its_session_a_retirement_records_it_before_it_first_subscribes() {
    let fixture = DnsFixture::start().await;
    let (host, ledger) = owing_host(&fixture, false);
    let broker = ScriptedBroker::start().await;
    let plan = acknowledged_plan(&broker.addr(), NonZeroU64::MIN);
    let mut ingestor = MqttTopicIngestor::open(plan, &host, 0)
        .await
        .assured("opening does not connect");

    let retirement_and_grant = async {
        answer_retirement(&broker).await;
        let mut replacement = broker.accept_persistent_session().await;
        let (packet_type, body) = replacement.read_packet().await;
        assert_eq!(packet_type, 8, "the instance subscribes its filter");
        assert_eq!(
            ledger.recorded(),
            1,
            "the retirement is recorded before the instance subscribes"
        );
        replacement.write(&[0x90, 4, body[0], body[1], 0, 1]).await;
        replacement
    };
    let (result, _replacement) = timeout(OBSERVATION_BUDGET, async {
        tokio::join!(ingestor.resume(&host), retirement_and_grant)
    })
    .await
    .assured("retirement and the first subscription complete within the observation budget");
    result.assured("the instance subscribes once it retired its session and recorded it");
    assert!(!ingestor.needs_resume());
    assert!(!owes_retirement(&ingestor));
    assert_eq!(ledger.recorded(), 1);
}

#[nervix_primitives::test]
async fn an_instance_whose_host_retired_its_session_records_it_without_retiring_again() {
    let fixture = DnsFixture::start().await;
    let (host, ledger) = owing_host(&fixture, true);
    let broker = ScriptedBroker::start().await;
    let plan = acknowledged_plan(&broker.addr(), NonZeroU64::MIN);
    let mut ingestor = MqttTopicIngestor::open(plan, &host, 0)
        .await
        .assured("opening does not connect");

    // The first connection keeps its session: the host retired it, so a clean start would only
    // repeat that.
    let grant = async {
        let mut connection = broker.accept_persistent_session().await;
        let (packet_type, body) = connection.read_packet().await;
        assert_eq!(packet_type, 8, "the instance subscribes its filter");
        assert_eq!(
            ledger.recorded(),
            1,
            "the record comes before the subscription"
        );
        connection.write(&[0x90, 4, body[0], body[1], 0, 1]).await;
        connection
    };
    let (result, _connection) = timeout(OBSERVATION_BUDGET, async {
        tokio::join!(ingestor.resume(&host), grant)
    })
    .await
    .assured("the first subscription completes within the observation budget");
    result.assured("the instance records the host's retirement and subscribes");
    assert!(!owes_retirement(&ingestor));
}

#[nervix_primitives::test]
async fn a_retirement_the_host_could_not_record_is_retired_again_with_nothing_subscribed() {
    let fixture = DnsFixture::start().await;
    let (host, ledger) = owing_host(&fixture, false);
    let broker = ScriptedBroker::start().await;
    ledger.refuses.store(true, Ordering::Relaxed);
    let plan = acknowledged_plan(&broker.addr(), NonZeroU64::MIN);
    let mut ingestor = MqttTopicIngestor::open(plan, &host, 0)
        .await
        .assured("opening does not connect");

    let (result, ()) = timeout(OBSERVATION_BUDGET, async {
        tokio::join!(ingestor.resume(&host), answer_retirement(&broker))
    })
    .await
    .assured("the retirement ends within the observation budget");
    let error = result.expect_err("an unrecorded retirement fails the resume before it subscribes");
    assert!(matches!(
        error.downcast_ref::<MqttTopicIngestorError>(),
        Some(MqttTopicIngestorError::RecordRetirement { instance: 0 })
    ));
    assert!(owes_retirement(&ingestor));
    assert!(matches!(
        ingestor.connection,
        super::MqttIngestorConnection::RetiringSubscription
    ));

    let retirement_and_grant = async {
        answer_retirement(&broker).await;
        let mut replacement = broker.accept_persistent_session().await;
        replacement.grant_subscription().await;
        replacement
    };
    let (result, _replacement) = timeout(OBSERVATION_BUDGET, async {
        tokio::join!(ingestor.resume(&host), retirement_and_grant)
    })
    .await
    .assured("retirement and the subscription complete within the observation budget");
    result.assured("the instance retires the session again, records it and subscribes");
    assert!(!owes_retirement(&ingestor));
    assert_eq!(ledger.recorded(), 1);
}

#[nervix_primitives::test]
async fn a_subscription_setup_lost_after_the_record_subscribes_on_the_session_it_left() {
    let fixture = DnsFixture::start().await;
    let (host, ledger) = owing_host(&fixture, false);
    let broker = ScriptedBroker::start().await;
    let plan = acknowledged_plan(&broker.addr(), NonZeroU64::MIN);
    let mut ingestor = MqttTopicIngestor::open(plan, &host, 0)
        .await
        .assured("opening does not connect");

    // The persistent connection that follows the retirement ends before SUBACK, after its
    // connection created a session that may hold no subscription.
    let retirement_then_lost_setup = async {
        answer_retirement(&broker).await;
        let mut replacement = broker.accept_persistent_session().await;
        let (packet_type, _) = replacement.read_packet().await;
        assert_eq!(packet_type, 8, "the instance subscribes its filter");
    };
    let (result, ()) = timeout(OBSERVATION_BUDGET, async {
        tokio::join!(ingestor.resume(&host), retirement_then_lost_setup)
    })
    .await
    .assured("the lost setup ends within the observation budget");
    assert!(
        result.is_err(),
        "a setup that ends without SUBACK fails the resume"
    );
    assert!(
        !owes_retirement(&ingestor),
        "the record was made before the setup"
    );

    // The next attempt never retires the session again: the broker kept the empty session, and the
    // instance subscribes in it.
    let kept_and_granted = async {
        let mut kept = broker.accept_retained_session().await;
        kept.grant_subscription().await;
        kept
    };
    let (result, _kept) = timeout(OBSERVATION_BUDGET, async {
        tokio::join!(ingestor.resume(&host), kept_and_granted)
    })
    .await
    .assured("the subscription on the kept session completes within the observation budget");
    result.assured("the instance subscribes in the session it left empty");
    assert_eq!(ledger.recorded(), 1);
}

/// A NO ACK ingestor instance subscribing to `events` at QoS 1 through `addr`, whose client
/// acknowledges every publish on receipt.
fn on_receipt_plan(addr: &str) -> MqttTopicIngestorPlan {
    MqttTopicIngestorPlan::new(MqttTopicIngestorSettings {
        instances: vec![vec![ClientConfigEntry {
            key: "addr".to_string(),
            value: addr.to_string(),
        }]]
        .into(),
        default_client_id: ingestor_client_id("default", "ingestor"),
        share_group: "default~ingestor".to_string(),
        topic: "events".to_string(),
        session: MqttSession::Persistent,
        qos: MqttQos::Qos1,
        acknowledgement_window: None,
    })
}

/// Reads one publish of an ingestor that is ready to read.
async fn read_one(ingestor: &mut MqttTopicIngestor, host: &IngestorHost) -> Read {
    let cancellation = IngestorReadCancellation::new();
    let batch = timeout(
        OBSERVATION_BUDGET,
        ingestor.next_batch(host, request(1, None), &cancellation),
    )
    .await
    .assured("the publish reaches the ingestor within the observation budget")
    .assured("reading the connection succeeds");
    Read::of(batch)
}

#[nervix_primitives::test]
async fn a_started_instance_subscribes_on_the_session_its_broker_kept() {
    let fixture = DnsFixture::start().await;
    let host = resolving_host(&fixture);
    let broker = ScriptedBroker::start().await;
    let plan = acknowledged_plan(&broker.addr(), NonZeroU64::MIN);
    let mut ingestor = MqttTopicIngestor::open(plan.clone(), &host, 0)
        .await
        .assured("opening does not connect");

    // The session may be one a previous start created and never subscribed in.
    let grant = async {
        let mut connection = broker.accept_retained_session().await;
        connection.grant_subscription().await;
        connection
    };
    let (result, _connection) = timeout(OBSERVATION_BUDGET, async {
        tokio::join!(ingestor.resume(&host), grant)
    })
    .await
    .assured("the instance subscribes on the kept session within the observation budget");
    result.assured("the granted subscription becomes ready");
}

#[nervix_primitives::test]
async fn a_started_instance_keeps_the_publishes_a_kept_session_delivers_before_its_grant() {
    let fixture = DnsFixture::start().await;
    let host = resolving_host(&fixture);
    let broker = ScriptedBroker::start().await;
    for plan in [
        acknowledged_plan(&broker.addr(), NonZeroU64::MIN),
        on_receipt_plan(&broker.addr()),
    ] {
        let mut ingestor = MqttTopicIngestor::open(plan.clone(), &host, 0)
            .await
            .assured("opening does not connect");
        let grant = async {
            let mut connection = broker.accept_retained_session().await;
            connection.write_publish(17, &[91]).await;
            connection.grant_subscription().await;
            connection
        };
        let (result, _connection) = timeout(OBSERVATION_BUDGET, async {
            tokio::join!(ingestor.resume(&host), grant)
        })
        .await
        .assured("the instance subscribes on the kept session within the observation budget");
        result.assured("the granted subscription becomes ready");
        assert_eq!(
            read_one(&mut ingestor, &host).await,
            Read::Completed(vec![91])
        );
    }
}

#[nervix_primitives::test]
async fn a_started_instance_reads_publishes_that_precede_the_subscription_grant() {
    for kept in [false, true] {
        let fixture = DnsFixture::start().await;
        let host = resolving_host(&fixture);
        let broker = ScriptedBroker::start().await;
        let plan = on_receipt_plan(&broker.addr());
        let mut ingestor = MqttTopicIngestor::open(plan, &host, 0)
            .await
            .assured("opening does not connect");
        let delivery = async {
            let mut connection = if kept {
                broker.accept_retained_session().await
            } else {
                broker.accept().await
            };
            connection.write_publish(1, &[1]).await;
            connection.write_publish(2, &[2]).await;
            connection.grant_subscription().await;
            connection.write_publish(3, &[3]).await;
            connection
        };
        let (result, _connection) = timeout(OBSERVATION_BUDGET, async {
            tokio::join!(ingestor.resume(&host), delivery)
        })
        .await
        .assured("resume makes the publishes available even when they precede the grant");
        result.assured("the session's publishes are ready to read");
        for payload in 1..=3 {
            assert_eq!(
                read_one(&mut ingestor, &host).await,
                Read::Completed(vec![payload])
            );
        }
    }
}

#[nervix_primitives::test]
async fn a_late_downgrade_of_a_fresh_subscription_still_requires_retirement() {
    let fixture = DnsFixture::start().await;
    let host = resolving_host(&fixture);
    let broker = ScriptedBroker::start().await;
    let plan = acknowledged_plan_at(&broker.addr(), NonZeroU64::MIN, MqttQos::Qos2);
    let mut ingestor = MqttTopicIngestor::open(plan, &host, 0)
        .await
        .assured("opening does not connect");
    let downgraded = async {
        let mut connection = broker.accept().await;
        connection.write_publish(1, &[1]).await;
        connection.grant_subscription_at(1).await;
        connection
    };
    let (resumed, _connection) = timeout(OBSERVATION_BUDGET, async {
        tokio::join!(ingestor.resume(&host), downgraded)
    })
    .await
    .assured("the first publish lets the ingestor start reading");
    resumed.assured("the waiting publish precedes the subscription answer");
    assert_eq!(
        read_one(&mut ingestor, &host).await,
        Read::Completed(vec![1])
    );
    let error = timeout(
        OBSERVATION_BUDGET,
        ingestor.next_batch(&host, request(1, None), &IngestorReadCancellation::new()),
    )
    .await
    .assured("the answer follows the publish")
    .err()
    .assured("the lower grant stops delivery");
    assert!(matches!(
        error.downcast_ref::<MqttTopicIngestorError>(),
        Some(MqttTopicIngestorError::SubscriptionDowngraded {
            requested: MqttQos::Qos2,
            granted: MqttQos::Qos1,
        })
    ));
    assert!(matches!(
        ingestor.connection,
        super::MqttIngestorConnection::RetiringSubscription
    ));
}

#[nervix_primitives::test]
async fn a_subscription_refused_on_a_kept_session_never_discards_the_session() {
    let fixture = DnsFixture::start().await;
    let host = resolving_host(&fixture);
    let broker = ScriptedBroker::start().await;
    let plan = acknowledged_plan(&broker.addr(), NonZeroU64::MIN);
    let mut ingestor = MqttTopicIngestor::open(plan.clone(), &host, 0)
        .await
        .assured("opening does not connect");
    let refusal = async {
        let mut connection = broker.accept_retained_session().await;
        connection.refuse_subscription().await;
        connection
    };
    let (result, connection) = timeout(OBSERVATION_BUDGET, async {
        tokio::join!(ingestor.resume(&host), refusal)
    })
    .await
    .assured("the broker answers the subscription within the observation budget");
    let error = result.expect_err("a refused subscription is not ready");
    assert!(matches!(
        error.downcast_ref::<MqttTopicIngestorError>(),
        Some(MqttTopicIngestorError::SubscriptionRefused { .. })
    ));
    drop(connection);

    // The session may hold publishes queued for this ingestor, so the next attempt keeps it, and
    // asks again because this start has no grant yet.
    let grant = async {
        let mut connection = broker.accept_persistent_session().await;
        connection.grant_subscription().await;
        connection
    };
    let (result, _connection) = timeout(OBSERVATION_BUDGET, async {
        tokio::join!(ingestor.resume(&host), grant)
    })
    .await
    .assured("the next attempt subscribes within the observation budget");
    result.assured("the granted subscription becomes ready");
}
