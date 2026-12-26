//! Scripted ingestors of each declared entity, for tests of what a host reads from a declaration.
//!
//! Layer: test harness.
//! - **Owns.** A scripted ingestor that implements one declared entity, and the entities it can
//!   implement.
//! - **Depends on.** The scripted ingestor, the connector contract and vocabulary.
//! - **Must not know.** Runtime composition, host loops, or a real driver.

use std::marker::PhantomData;

use async_trait::async_trait;
use nervix_connector::*;
use nervix_models::{
    HttpIngestorEntity, IngestorEntityKind, KafkaIngestorEntity, MqttIngestorEntity,
    NatsIngestorEntity, PrometheusIngestorEntity, PulsarIngestorEntity, RabbitMqIngestorEntity,
    RedisIngestorEntity, SqsIngestorEntity, SyslogIngestorEntity, Timestamp,
    WebsocketsIngestorEntity, ZeroMqIngestorEntity,
};

use crate::{FakeIngestor, FakeIngestorPlan, FakeMessage};

/// A declared entity a scripted ingestor implements.
pub trait FakeIngestorEntity: Send + Sync + 'static {
    const KIND: IngestorEntityKind;
}

macro_rules! fake_entities {
    ($($(#[$doc:meta])* $name:ident => $kind:expr;)+) => {
        $(
            $(#[$doc])*
            pub struct $name;

            impl FakeIngestorEntity for $name {
                const KIND: IngestorEntityKind = $kind;
            }
        )+
    };
}

fake_entities! {
    /// A polled HTTP resource.
    FakeHttpRequest => IngestorEntityKind::Http(HttpIngestorEntity::Request);
    /// A Kafka topic.
    FakeKafkaTopic => IngestorEntityKind::Kafka(KafkaIngestorEntity::Topic);
    /// A Pulsar topic.
    FakePulsarTopic => IngestorEntityKind::Pulsar(PulsarIngestorEntity::Topic);
    /// An MQTT topic filter.
    FakeMqttTopic => IngestorEntityKind::Mqtt(MqttIngestorEntity::Topic);
    /// A NATS subject.
    FakeNatsSubject => IngestorEntityKind::Nats(NatsIngestorEntity::Subject);
    /// A JetStream stream.
    FakeNatsStream => IngestorEntityKind::Nats(NatsIngestorEntity::Stream);
    /// A RabbitMQ queue.
    FakeRabbitMqQueue => IngestorEntityKind::RabbitMq(RabbitMqIngestorEntity::Queue);
    /// A Redis Pub/Sub subscription.
    FakeRedisPubSub => IngestorEntityKind::Redis(RedisIngestorEntity::PubSub);
    /// A Prometheus query.
    FakePrometheusQuery => IngestorEntityKind::Prometheus(PrometheusIngestorEntity::Query);
    /// A ZeroMQ pull socket.
    FakeZeroMqPull => IngestorEntityKind::ZeroMq(ZeroMqIngestorEntity::Pull);
    /// An SQS queue.
    FakeSqsQueue => IngestorEntityKind::Sqs(SqsIngestorEntity::Queue);
    /// A WebSocket connection.
    FakeWebsocketsConnection =>
        IngestorEntityKind::Websockets(WebsocketsIngestorEntity::Connection);
    /// A Syslog listener.
    FakeSyslogListener => IngestorEntityKind::Syslog(SyslogIngestorEntity::Listener);
}

/// The scripted ingestor of the entity `E`: its transport is the [`FakeIngestor`] it holds, and a
/// host runs it by what `E` declares.
pub struct FakeEntityIngestor<E> {
    ingestor: FakeIngestor,
    entity: PhantomData<E>,
}

impl<E> ConnectorDeclarations for FakeEntityIngestor<E>
where
    E: FakeIngestorEntity,
{
    const DEFINED_NAMES: ConnectorDefinedNames = nervix_models::defined_names(E::KIND.connector());
}

#[async_trait]
impl<E> IngestorConnector for FakeEntityIngestor<E>
where
    E: FakeIngestorEntity,
{
    const KIND: IngestorEntityKind = E::KIND;

    type Plan = FakeIngestorPlan;

    #[expect(
        clippy::manual_async_fn,
        reason = "async_trait boxes the other lifecycle methods"
    )]
    fn open(
        plan: Self::Plan,
        host: &IngestorHost,
        instance_index: u64,
    ) -> impl Future<Output = IngestorResult<Self>> + Send {
        async move {
            let ingestor = FakeIngestor::open(plan, host, instance_index).await?;
            Ok(Self {
                ingestor,
                entity: PhantomData,
            })
        }
    }

    fn needs_resume(&mut self) -> bool {
        self.ingestor.needs_resume()
    }

    async fn suspend(&mut self) -> IngestorResult<()> {
        self.ingestor.suspend().await
    }

    async fn resume(&mut self, host: &IngestorHost) -> IngestorResult<IngestorResume> {
        self.ingestor.resume(host).await
    }

    fn verify_entity<'a>(&'a mut self, host: &'a IngestorHost) -> Option<EntityVerification<'a>> {
        self.ingestor.verify_entity(host)
    }

    async fn close(&mut self) -> IngestorResult<()> {
        self.ingestor.close().await
    }
}

#[async_trait]
impl<E> BrokerIngestorConnector for FakeEntityIngestor<E>
where
    E: FakeIngestorEntity,
{
    type Message = FakeMessage;
    type Position = u64;

    async fn next_batch(
        &mut self,
        host: &IngestorHost,
        request: IngestorBatchRequest,
        cancellation: &IngestorReadCancellation,
    ) -> IngestorResult<IngestorBatch<Self::Message>> {
        self.ingestor.next_batch(host, request, cancellation).await
    }

    async fn acknowledge(&mut self, positions: &[Self::Position]) -> IngestorResult<()> {
        self.ingestor.acknowledge(positions).await
    }

    async fn reject(&mut self, positions: &[Self::Position]) -> IngestorResult<()> {
        self.ingestor.reject(positions).await
    }
}

#[async_trait]
impl<E> PacedIngestorConnector for FakeEntityIngestor<E>
where
    E: FakeIngestorEntity,
{
    async fn poll(
        &mut self,
        host: &IngestorHost,
        scheduled_at: Timestamp,
    ) -> IngestorResult<IngestorPoll> {
        self.ingestor.poll(host, scheduled_at).await
    }
}
