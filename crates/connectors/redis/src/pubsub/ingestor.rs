//! Redis Pub/Sub ingestor.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The dedicated subscription connection each ingestor instance reads a channel or the
//!   channels of a pattern through: reading its client and the bounds of its reader once, when the
//!   instance opens, trying the server's addresses in turn, and keeping Redis's setup of the
//!   subscription within the same `connect_timeout_ms` as its opening. The rule for
//!   `max_message_size`, reading the subscription only when its host asks for a batch, and the
//!   channel and pattern each delivered message carries as metadata.
//! - **Depends on.** The connector contract's broker ingestor and its host handle, this crate's
//!   connections of a client and its subscription, the node's DNS resolver, typed client
//!   configuration entries, the vocabulary's subscription target, `error-stack`, and the primitives
//!   boundary's timers.
//! - **Must not know.** How a name is looked up, an address dialled or a connection secured, how
//!   Redis's protocol is spoken, the command pool, runtime collectors, relays, branches, schedules,
//!   registry state, or Plexus.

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
#![cfg_attr(
    nervix_lint,
    nervix::host_services(
        dns,
        executor,
        tls_policy,
        reason = "the Redis Pub/Sub ingestor dials its subscription through its node's resolver \
                  under the node's outward TLS policy, and reads TLS files on the node's bounded \
                  executor"
    )
)]

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod plan_tests;
mod subscription;

use std::num::NonZeroUsize;

use async_trait::async_trait;
use error_stack::{Report, ResultExt as _};
use nervix_connector::{
    BrokerIngestorConnector, ClientConfigReader, ConfiguredDeadline, ConnectorDeclarations,
    ConnectorDefinedNames, HostTrustReading, IngestMessageHeaders, IngestMessageMetadata,
    IngestMetadataRow, IngestMetadataValues, IngestRowHeaders, IngestorBatch, IngestorBatchRequest,
    IngestorConnector, IngestorError, IngestorHost, IngestorMessage, IngestorReadCancellation,
    IngestorResult, IngestorResume, NoIngestHeaders,
};
use nervix_connector_redis_declarations::{IDLE_TIMEOUT, MAX_MESSAGE_SIZE, RedisDeclarations};
use nervix_dns::{DnsResolver, LookupShare};
use nervix_models::{
    ClientConfigEntry, ConnectorKind, IngestorEntityCapabilities, RedisSubscriptionTarget,
};
use nervix_primitives::time::timeout;
use subscription::{DeliveredMessage, Delivery, RedisSubscription};
use thiserror::Error;

use super::outcomes;
use crate::connection::{Dialling, RedisServer};

/// Why a Redis Pub/Sub ingestor could not open, or lost its subscription.
#[derive(Debug, Error)]
pub enum RedisPubSubIngestorError {
    /// The plan's client could not be opened, as its cause beneath says.
    #[error("failed to open the {connector} client of the subscription", connector = ConnectorKind::Redis)]
    Client,
    #[error("invalid {connector} client idle_timeout_ms", connector = ConnectorKind::Redis)]
    InvalidIdleTimeout,
    #[error("{connector} subscription requires client config key '{key}'", connector = ConnectorKind::Redis)]
    MissingConfiguration { key: &'static str },
    #[error("{connector} max_message_size must be a whole number of bytes between 1 and {maximum}", connector = ConnectorKind::Redis)]
    InvalidMaxMessageSize { maximum: usize },
    /// The subscription's connection could not be opened, or Redis's setup of it ran out of the
    /// client's `connect_timeout_ms`, as the client's cause beneath says.
    #[error("failed to connect the {connector} subscription", connector = ConnectorKind::Redis)]
    Connect,
    #[error("failed to subscribe to {connector} {subscription}", connector = ConnectorKind::Redis)]
    Subscribe {
        subscription: RedisSubscriptionTarget,
    },
    #[error("failed to initialize the {connector} subscription protocol", connector = ConnectorKind::Redis)]
    SubscriptionSetup,
    #[error("failed to read the {connector} subscription", connector = ConnectorKind::Redis)]
    SubscriptionRead,
    #[error("{connector} subscription idle probe failed", connector = ConnectorKind::Redis)]
    IdleProbe,
    #[error("unexpected {connector} subscription response during {operation}", connector = ConnectorKind::Redis)]
    UnexpectedResponse { operation: &'static str },
    /// Redis answered a command of the subscription's setup with a reply longer than the client's
    /// `max_message_size`, which the reader discarded.
    #[error("the {connector} reply to {operation} is longer than the client's max_message_size of {max_message_size} bytes", connector = ConnectorKind::Redis)]
    OversizedReply {
        operation: &'static str,
        max_message_size: NonZeroUsize,
    },
    #[error("{connector} subscription closed", connector = ConnectorKind::Redis)]
    SubscriptionClosed,
}

type RedisPubSubIngestorResult<T> = Result<T, Report<RedisPubSubIngestorError>>;

/// What one Redis Pub/Sub ingestor subscribes to: its client's resolved entries, and the channel or
/// pattern.
///
/// What an instance takes from its node to connect, its resolver, its bounded executor and its
/// outward TLS policy, reaches it through its host handle when it opens and resumes.
#[derive(Clone)]
pub struct RedisPubSubIngestorPlan {
    config: Vec<ClientConfigEntry>,
    subscription: RedisSubscriptionTarget,
}

impl RedisPubSubIngestorPlan {
    pub fn new(config: Vec<ClientConfigEntry>, subscription: RedisSubscriptionTarget) -> Self {
        Self {
            config,
            subscription,
        }
    }

    /// The client's `max_message_size`: the longest reply, in bytes as Redis sends it, the
    /// subscription reads. A subscription requires it.
    pub(crate) fn max_message_size(
        config: &[ClientConfigEntry],
    ) -> RedisPubSubIngestorResult<NonZeroUsize> {
        let reader = ClientConfigReader::for_connector::<RedisDeclarations>(config);
        let Some(value) = reader.optional(&MAX_MESSAGE_SIZE) else {
            return Err(Report::new(
                RedisPubSubIngestorError::MissingConfiguration {
                    key: MAX_MESSAGE_SIZE.name,
                },
            ));
        };
        // Rust allocates at most isize::MAX bytes at once, so the reader could not hold a larger
        // reply.
        let maximum = isize::MAX.cast_unsigned();
        let invalid = || RedisPubSubIngestorError::InvalidMaxMessageSize { maximum };
        if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(Report::new(invalid()));
        }
        let size = value.parse::<NonZeroUsize>().change_context(invalid())?;
        if size.get() > maximum {
            return Err(Report::new(invalid()));
        }
        Ok(size)
    }
}

/// The bounds a plan's client entries set on the subscription's reader.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SubscriptionBounds {
    idle_timeout: ConfiguredDeadline,
    max_message_size: NonZeroUsize,
}

impl SubscriptionBounds {
    fn read(config: &[ClientConfigEntry]) -> RedisPubSubIngestorResult<Self> {
        let reader = ClientConfigReader::for_connector::<RedisDeclarations>(config);
        let idle_timeout = ConfiguredDeadline::idle(reader)
            .change_context(RedisPubSubIngestorError::InvalidIdleTimeout)?;
        let Some(idle_timeout) = idle_timeout else {
            return Err(Report::new(
                RedisPubSubIngestorError::MissingConfiguration {
                    key: IDLE_TIMEOUT.name,
                },
            ));
        };
        let max_message_size = RedisPubSubIngestorPlan::max_message_size(config)?;
        Ok(Self {
            idle_timeout,
            max_message_size,
        })
    }
}

/// What one opened instance subscribes with: the server its client reaches, what it subscribes to,
/// and the bounds of the reader.
struct Subscriber {
    server: RedisServer,
    subscription: RedisSubscriptionTarget,
    bounds: SubscriptionBounds,
}

impl Subscriber {
    /// The subscriber of `plan`, whose client opens through the services of `host`.
    ///
    /// Everything its subscriptions trust is read here, so a subscription that comes back after a
    /// disconnect waits for no file of the node.
    async fn open(
        plan: &RedisPubSubIngestorPlan,
        host: &IngestorHost,
    ) -> RedisPubSubIngestorResult<Self> {
        let server = RedisServer::open(
            &plan.config,
            HostTrustReading::AtOpen,
            &host.tls_policy(),
            &host.executor(),
        )
        .await
        .change_context(RedisPubSubIngestorError::Client)?;
        let bounds = SubscriptionBounds::read(&plan.config)?;
        Ok(Self {
            server,
            subscription: plan.subscription.clone(),
            bounds,
        })
    }

    /// Establishes the subscription on a connection of its own, dialling a named server through
    /// `dns`, the node's resolver.
    async fn subscribe(&self, dns: &DnsResolver) -> RedisPubSubIngestorResult<RedisSubscription> {
        // Nothing can start before the lookup answers, so it may take all of the deadline.
        let budget = self.server.budget(LookupShare::Whole);
        let stream = self
            .server
            .connect(dns, Dialling::InTurn, &budget)
            .await
            .change_context(RedisPubSubIngestorError::Connect)?;
        let subscribed = nervix_primitives::declare_timer!(
            deadline,
            "Bounds the wait by the operation's deadline",
            timeout(
                budget.remaining(),
                RedisSubscription::open(
                    stream,
                    self.server.settings(),
                    &self.subscription,
                    self.bounds.max_message_size,
                    self.bounds.idle_timeout,
                ),
            )
        )
        .await;
        match subscribed {
            Ok(Ok(subscription)) => Ok(subscription),
            Ok(Err(error)) => Err(error.change_context(RedisPubSubIngestorError::Subscribe {
                subscription: self.subscription.clone(),
            })),
            Err(_) => Err(self
                .server
                .not_established("Redis's setup of the subscription")
                .change_context(RedisPubSubIngestorError::Connect)),
        }
    }
}

/// One received message, with the channel it was published to and the pattern that matched it.
/// Redis Pub/Sub carries no headers.
pub struct RedisPubSubIngestorMessage {
    message: DeliveredMessage,
    position: (),
    headers: NoIngestHeaders,
}

impl IngestorMessage for RedisPubSubIngestorMessage {
    type Position = ();

    fn payload(&self) -> &[u8] {
        self.message.payload()
    }

    fn position(&self) -> &Self::Position {
        &self.position
    }

    fn headers(&self) -> &dyn IngestMessageHeaders {
        &self.headers
    }

    fn metadata(&self) -> IngestMetadataRow<'_> {
        IngestMetadataRow {
            fields: self,
            headers: IngestRowHeaders::Borrowed(&self.headers),
            position: None,
        }
    }
}

/// `metadata.channel`, then `metadata.pattern`, as the entity declares them. A channel whose bytes
/// are not UTF-8 text has no `STRING` value and reads as null, and a channel subscription has no
/// pattern.
impl IngestMessageMetadata for RedisPubSubIngestorMessage {
    fn payload_bytes(&self) -> usize {
        nervix_connector::IngestorMessage::payload(self).len()
    }

    fn visit_metadata(&self, values: &mut dyn IngestMetadataValues) {
        match std::str::from_utf8(self.message.channel()) {
            Ok(channel) => values.string(channel),
            Err(_) => values.absent(),
        }
        let Some(pattern) = self.message.pattern() else {
            values.absent();
            return;
        };
        match std::str::from_utf8(pattern) {
            Ok(pattern) => values.string(pattern),
            Err(_) => values.absent(),
        }
    }
}

/// One Redis Pub/Sub ingestor instance: its subscription stream, absent while reconnecting.
pub struct RedisPubSubIngestor {
    subscriber: Subscriber,
    stream: Option<RedisSubscription>,
}

impl RedisPubSubIngestor {
    fn transport_failure(
        error: Report<RedisPubSubIngestorError>,
        operation: IngestorError,
    ) -> Report<IngestorError> {
        let declared = IngestorEntityCapabilities::external_outcomes_of(Self::KIND);
        if outcomes::misconfiguration(declared, &error).is_some() {
            return error.change_context(IngestorError::Misconfigured {
                connector: Self::KIND.connector().keyword(),
            });
        }
        error.change_context(operation)
    }
}

impl ConnectorDeclarations for RedisPubSubIngestor {
    const DEFINED_NAMES: ConnectorDefinedNames = RedisDeclarations::DEFINED_NAMES;
}

#[async_trait]
impl IngestorConnector for RedisPubSubIngestor {
    const KIND: nervix_models::IngestorEntityKind =
        nervix_models::IngestorEntityKind::Redis(nervix_models::RedisIngestorEntity::PubSub);

    type Plan = RedisPubSubIngestorPlan;

    #[expect(
        clippy::manual_async_fn,
        reason = "async_trait boxes the other lifecycle methods"
    )]
    fn open(
        plan: Self::Plan,
        host: &IngestorHost,
        _instance_index: u64,
    ) -> impl Future<Output = IngestorResult<Self>> + Send {
        async move {
            let subscriber = Box::pin(Subscriber::open(&plan, host))
                .await
                .change_context(IngestorError::Open {
                    connector: Self::KIND.connector().keyword(),
                })?;
            Ok(Self {
                subscriber,
                stream: None,
            })
        }
    }

    fn needs_resume(&mut self) -> bool {
        self.stream.is_none()
    }

    async fn suspend(&mut self) -> IngestorResult<()> {
        // Nothing reads ahead of the host, so closing the connection discards no message the
        // ingestor holds.
        self.stream = None;
        Ok(())
    }

    async fn resume(&mut self, host: &IngestorHost) -> IngestorResult<IngestorResume> {
        if self.stream.is_none() {
            // Every subscription this instance establishes dials through the node's resolver, as
            // the handle it is resumed with hands it over.
            let connector = Self::KIND.connector().keyword();
            let dns = host
                .dns()
                .change_context(IngestorError::Resume { connector })?;
            let stream = self.subscriber.subscribe(&dns).await.map_err(|error| {
                Self::transport_failure(error, IngestorError::Resume { connector })
            })?;
            self.stream = Some(stream);
        }
        Ok(IngestorResume::Ready)
    }

    async fn close(&mut self) -> IngestorResult<()> {
        self.stream = None;
        Ok(())
    }
}

#[async_trait]
impl BrokerIngestorConnector for RedisPubSubIngestor {
    type Message = RedisPubSubIngestorMessage;
    type Position = ();

    async fn next_batch(
        &mut self,
        _host: &IngestorHost,
        _request: IngestorBatchRequest,
        cancellation: &IngestorReadCancellation,
    ) -> IngestorResult<IngestorBatch<Self::Message>> {
        let Some(stream) = self.stream.as_mut() else {
            return Ok(IngestorBatch::ResumeRequired);
        };
        // The subscription reads the socket only here, one reply at a time, and keeps a cancelled
        // read's progress for the next one.
        let Some(received) = cancellation.unless_cancelled(stream.next_delivery()).await else {
            return Ok(IngestorBatch::Interrupted {
                gathered: Vec::new(),
            });
        };
        let message = match received {
            Ok(Delivery::Message(message)) => message,
            Ok(Delivery::Oversized) => {
                return Ok(IngestorBatch::Oversized {
                    payloads: NonZeroUsize::MIN,
                });
            }
            Err(error) => {
                self.stream = None;
                return Err(Self::transport_failure(
                    error,
                    IngestorError::Read {
                        connector: Self::KIND.connector().keyword(),
                    },
                ));
            }
        };
        Ok(IngestorBatch::Messages(vec![RedisPubSubIngestorMessage {
            message,
            position: (),
            headers: NoIngestHeaders,
        }]))
    }

    async fn acknowledge(&mut self, _positions: &[Self::Position]) -> IngestorResult<()> {
        Ok(())
    }

    async fn reject(&mut self, _positions: &[Self::Position]) -> IngestorResult<()> {
        Ok(())
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::{net::Ipv4Addr, time::Duration};

    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_connector::{ClientConfigKey, DeadlineElapsed, TlsClientConfigError};
    use nervix_dns::{DnsLookupError, DnsLookupFailure};
    use nervix_execution::Executor;
    use nervix_primitives::net::TcpListener;
    use nervix_test_environment::dns_authority::DnsAnswer;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    use super::*;
    use crate::{
        connection::{RedisClientError, tests::entry},
        pubsub::test_fixture::Fixture,
    };

    #[test]
    fn max_message_size_is_a_positive_whole_number_of_bytes_one_allocation_holds() {
        let largest = isize::MAX.cast_unsigned();
        for size in [1, 64, 1 << 20, largest] {
            let value = size.to_string();
            let parsed =
                RedisPubSubIngestorPlan::max_message_size(&[entry(MAX_MESSAGE_SIZE.name, &value)])
                    .assured("the table contains admitted message sizes");
            assert_eq!(parsed.get(), size);
        }
        let above_one_allocation = largest
            .checked_add(1)
            .assured("isize::MAX is below usize::MAX")
            .to_string();
        for value in [
            "0",
            "-1",
            "+2",
            "1.5",
            "",
            "1 MiB",
            above_one_allocation.as_str(),
            "18446744073709551616",
        ] {
            let error =
                RedisPubSubIngestorPlan::max_message_size(&[entry(MAX_MESSAGE_SIZE.name, value)])
                    .expect_err("the value is not an admitted positive message size");
            assert!(
                matches!(
                    error.current_context(),
                    RedisPubSubIngestorError::InvalidMaxMessageSize { maximum } if *maximum == largest
                ),
                "{value}: {error:?}"
            );
        }
        let missing = RedisPubSubIngestorPlan::max_message_size(&[])
            .expect_err("a subscription requires max_message_size");
        assert!(matches!(
            missing.current_context(),
            RedisPubSubIngestorError::MissingConfiguration { key }
                if *key == MAX_MESSAGE_SIZE.name
        ));
    }

    fn plan(addr: &str) -> RedisPubSubIngestorPlan {
        plan_subscribing(addr, events())
    }

    /// A plan of `subscription` through the Redis server at `addr`.
    fn plan_subscribing(
        addr: &str,
        subscription: RedisSubscriptionTarget,
    ) -> RedisPubSubIngestorPlan {
        RedisPubSubIngestorPlan::new(
            vec![
                entry("addr", addr),
                entry(MAX_MESSAGE_SIZE.name, "1048576"),
                entry("idle_timeout_ms", "30000"),
            ],
            subscription,
        )
    }

    /// The subscriber an instance of `plan` opens.
    async fn subscriber(plan: &RedisPubSubIngestorPlan, fixture: &Fixture) -> Subscriber {
        Subscriber::open(plan, &fixture.ingestor_host())
            .await
            .assured("the fixture's plan is valid")
    }

    /// Why an instance of `plan` does not open.
    async fn refusal(plan: RedisPubSubIngestorPlan) -> Report<IngestorError> {
        let host = nervix_connector_fake::FakeIngestorHost::on(Executor::default()).host();
        let error = match RedisPubSubIngestor::open(plan, &host, 0).await {
            Ok(_) => panic!("the fixture's plan opens no instance"),
            Err(error) => error,
        };
        assert_eq!(
            *error.current_context(),
            IngestorError::Open {
                connector: ConnectorKind::Redis.keyword(),
            }
        );
        error
    }

    /// The channel subscription the fixtures plan.
    fn events() -> RedisSubscriptionTarget {
        RedisSubscriptionTarget::Channel(
            nervix_models::RedisChannelName::parse("events").expect("a plain channel name parses"),
        )
    }

    /// The metadata values `delivery`, a reply Redis sent, hands the host.
    fn handed_over(delivery: redis::Value) -> Vec<nervix_connector::RetainedIngestMetadataValue> {
        let message = RedisPubSubIngestorMessage {
            message: DeliveredMessage::from_value(delivery)
                .assured("the fixture reply is a delivered message"),
            position: (),
            headers: NoIngestHeaders,
        };
        nervix_connector::RetainedIngestMetadata::capture(&message)
            .values()
            .to_vec()
    }

    /// One delivery Redis may send a subscription: its channel, the pattern that matched it for a
    /// pattern subscription, its payload, and whether RESP3 pushes it rather than RESP2 framing it
    /// as an array.
    #[derive(Debug, bolero::TypeGenerator)]
    struct Delivery {
        channel: Vec<u8>,
        pattern: Option<Vec<u8>>,
        payload: Vec<u8>,
        pushed: bool,
    }

    impl Delivery {
        /// The reply Redis sends for this delivery.
        fn reply(&self) -> redis::Value {
            let bulk = |bytes: &[u8]| redis::Value::BulkString(bytes.to_vec());
            let mut parts = Vec::new();
            if let Some(pattern) = &self.pattern {
                parts.push(bulk(pattern));
            }
            parts.push(bulk(&self.channel));
            parts.push(bulk(&self.payload));
            let (kind, name): (redis::PushKind, &[u8]) = match self.pattern {
                Some(_) => (redis::PushKind::PMessage, b"pmessage"),
                None => (redis::PushKind::Message, b"message"),
            };
            if self.pushed {
                redis::Value::Push { kind, data: parts }
            } else {
                parts.insert(0, redis::Value::BulkString(name.to_vec()));
                redis::Value::Array(parts)
            }
        }

        /// What the metadata visit hands over for `bytes`: their text, or null where they are not
        /// UTF-8.
        fn text_or_null(bytes: &[u8]) -> nervix_connector::RetainedIngestMetadataValue {
            match std::str::from_utf8(bytes) {
                Ok(text) => nervix_connector::RetainedIngestMetadataValue::String(text.to_owned()),
                Err(_) => nervix_connector::RetainedIngestMetadataValue::Absent,
            }
        }

        /// The ingestor hands over exactly the delivered bytes, and the channel and pattern as the
        /// declaration orders them.
        fn check(&self) {
            let message = RedisPubSubIngestorMessage {
                message: DeliveredMessage::from_value(self.reply())
                    .assured("every framed channel or pattern delivery is a delivered message"),
                position: (),
                headers: NoIngestHeaders,
            };
            assert_eq!(message.payload(), self.payload);
            assert_eq!(message.message.channel(), self.channel);
            assert_eq!(message.message.pattern(), self.pattern.as_deref());
            let pattern = match &self.pattern {
                Some(pattern) => Self::text_or_null(pattern),
                None => nervix_connector::RetainedIngestMetadataValue::Absent,
            };
            assert_eq!(
                nervix_connector::RetainedIngestMetadata::capture(&message).values(),
                [Self::text_or_null(&self.channel), pattern]
            );
        }
    }

    #[test]
    fn bolero_delivered_messages_keep_their_exact_bytes_and_metadata() {
        bolero::check!()
            .with_iterations(256)
            .with_max_len(512)
            .with_type::<Delivery>()
            .for_each(Delivery::check);
    }

    #[test]
    fn a_delivered_message_hands_over_its_channel_then_its_pattern_as_declared() {
        use nervix_connector::RetainedIngestMetadataValue::{Absent, String as Text};
        let declared: Vec<_> =
            IngestorEntityCapabilities::of(<RedisPubSubIngestor as IngestorConnector>::KIND)
                .metadata
                .fields()
                .iter()
                .map(|field| field.name())
                .collect();
        assert_eq!(declared, ["channel", "pattern"]);
        let bulk = |bytes: &[u8]| redis::Value::BulkString(bytes.to_vec());
        assert_eq!(
            handed_over(redis::Value::Array(vec![
                bulk(b"pmessage"),
                bulk(b"orders.*"),
                bulk(b"orders.eu"),
                bulk(b"{}"),
            ])),
            [Text("orders.eu".to_string()), Text("orders.*".to_string())]
        );
        assert_eq!(
            handed_over(redis::Value::Array(vec![
                bulk(b"message"),
                bulk(b"events"),
                bulk(b"{}"),
            ])),
            [Text("events".to_string()), Absent]
        );
        assert_eq!(
            handed_over(redis::Value::Array(vec![
                bulk(b"pmessage"),
                bulk(b"orders.*"),
                bulk(b"orders.\xff"),
                bulk(b"{}"),
            ])),
            [Absent, Text("orders.*".to_string())]
        );
    }

    #[nervix_primitives::test]
    async fn an_instance_refuses_a_client_it_cannot_open_and_names_the_cause() {
        let missing = refusal(RedisPubSubIngestorPlan::new(Vec::new(), events())).await;
        assert!(matches!(
            missing.downcast_ref::<RedisClientError>(),
            Some(RedisClientError::MissingConfig { key: "addr" })
        ));
        for value in ["0", "1.5", "soon"] {
            let plan = RedisPubSubIngestorPlan::new(
                vec![
                    entry("addr", "redis://127.0.0.1:6379"),
                    entry("connect_timeout_ms", value),
                    entry(MAX_MESSAGE_SIZE.name, "1048576"),
                    entry("idle_timeout_ms", "30000"),
                ],
                events(),
            );
            let invalid = refusal(plan).await;
            assert!(
                matches!(
                    invalid.downcast_ref::<RedisClientError>(),
                    Some(RedisClientError::InvalidConnectTimeout)
                ),
                "{value}: {invalid:?}"
            );
        }
        for key in [IDLE_TIMEOUT.name, MAX_MESSAGE_SIZE.name] {
            let mut entries = vec![
                entry("addr", "redis://127.0.0.1:6379"),
                entry(MAX_MESSAGE_SIZE.name, "1048576"),
                entry("idle_timeout_ms", "30000"),
            ];
            entries.retain(|entry| entry.key != key);
            let omitted = refusal(RedisPubSubIngestorPlan::new(entries, events())).await;
            assert!(
                matches!(
                    omitted.downcast_ref::<RedisPubSubIngestorError>(),
                    Some(RedisPubSubIngestorError::MissingConfiguration { key: named })
                        if *named == key
                ),
                "{key}: {omitted:?}"
            );
        }
    }

    #[nervix_primitives::test]
    async fn an_instance_reads_the_tls_files_of_a_secure_client_when_it_opens() {
        let directory = tempfile::tempdir().assured("a temporary directory can be created");
        let missing = directory.path().join("missing.pem");
        let plan = |addr: &str| {
            RedisPubSubIngestorPlan::new(
                vec![
                    entry("addr", addr),
                    entry("tls_ca_file", &missing.to_string_lossy()),
                    entry(MAX_MESSAGE_SIZE.name, "1048576"),
                    entry("idle_timeout_ms", "30000"),
                ],
                events(),
            )
        };
        let refused = refusal(plan("rediss://redis.nervix.test:6380")).await;
        assert!(matches!(
            refused.downcast_ref::<TlsClientConfigError>(),
            Some(TlsClientConfigError::ReadCaCertificate { path }) if *path == missing
        ));
        let host = nervix_connector_fake::FakeIngestorHost::on(Executor::default()).host();
        RedisPubSubIngestor::open(plan("redis://redis.nervix.test:6379"), &host, 0)
            .await
            .map(|_| ())
            .assured("a plaintext address reads no TLS file");
    }

    #[test]
    #[cfg(not(feature = "shuttle"))]
    fn a_subscription_that_trusts_its_host_dials_while_the_blocking_pool_is_full() {
        use crate::{connection::RedisAttemptError, pubsub::test_fixture::HeldBlockingThread};

        let runtime = nervix_primitives::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .assured("the fixture has one blocking thread");
        runtime.block_on(async {
            let fixture = Fixture::start().await;
            let executor = Executor::default();
            let host = fixture.ingestor_host_on(executor.clone());
            let subscriber = Subscriber::open(&plan("rediss://127.0.0.1:1"), &host)
                .await
                .assured("a client without TLS files trusts its host");
            // Nothing listens at this address. A direct connection attempt returns a refusal
            // while a subscription that rereads a file would wait for the held thread.
            let _held = HeldBlockingThread::take(&executor).await;
            for _ in 0..2 {
                let refused = timeout(Duration::from_secs(10), subscriber.subscribe(&fixture.dns))
                    .await
                    .assured("subscribing reaches the address while the blocking pool is full");
                let Err(error) = refused else {
                    panic!("nothing listens at the fixture's address");
                };
                assert!(
                    matches!(
                        error.downcast_ref(),
                        Some(RedisAttemptError::Address { failure, .. })
                            if failure.kind() == std::io::ErrorKind::ConnectionRefused
                    ),
                    "{error:?}"
                );
            }
        });
    }

    #[nervix_primitives::test]
    async fn a_server_that_never_answers_is_reported_within_connect_timeout() {
        let fixture = Fixture::start().await;
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .expect("a loopback listener can bind");
        let port = listener
            .local_addr()
            .expect("listener has an address")
            .port();
        // Accepts the subscription's connection and holds it without ever answering.
        let silent = nervix_primitives::task::spawn(async move {
            let (held, _) = listener.accept().await.expect("the listener accepts it");
            std::future::pending::<()>().await;
            drop(held);
        });
        let plan = RedisPubSubIngestorPlan::new(
            vec![
                entry("addr", &format!("redis://127.0.0.1:{port}")),
                entry("connect_timeout_ms", "200"),
                entry(MAX_MESSAGE_SIZE.name, "1048576"),
                entry("idle_timeout_ms", "30000"),
            ],
            events(),
        );
        let subscriber = subscriber(&plan, &fixture).await;
        let subscribing = subscriber.subscribe(&fixture.dns);
        let error = nervix_primitives::time::timeout(Duration::from_secs(10), subscribing)
            .await
            .expect("connect_timeout_ms bounds the subscription")
            .expect_err("a server that never answers cannot be subscribed to");
        let elapsed = error
            .frames()
            .find_map(|frame| frame.downcast_ref::<DeadlineElapsed>())
            .expect("the elapsed deadline is the innermost cause");
        assert_eq!(elapsed.key, &ClientConfigKey::CONNECT_TIMEOUT);
        assert_eq!(elapsed.bound, Duration::from_millis(200));
        assert!(
            format!("{error:#}").contains("within connect_timeout_ms 200ms"),
            "{error:#}"
        );
        silent.abort();
    }

    #[nervix_primitives::test]
    async fn a_refused_pattern_subscription_names_its_pattern_above_the_servers_typed_cause() {
        let fixture = Fixture::start().await;
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .assured("a loopback listener can bind an ephemeral port");
        let port = listener
            .local_addr()
            .assured("a bound listener has an address")
            .port();
        let server = nervix_primitives::task::spawn(async move {
            let (mut stream, _) = listener
                .accept()
                .await
                .assured("the ingestor connects to its Redis server");
            let command = b"*2\r\n$10\r\nPSUBSCRIBE\r\n$8\r\norders.*\r\n";
            let mut received = vec![0; command.len()];
            stream
                .read_exact(&mut received)
                .await
                .assured("the ingestor asks for its pattern subscription");
            assert_eq!(received, command);
            stream
                .write_all(
                    b"-NOPERM this user has no permissions to access one of the channels\r\n",
                )
                .await
                .assured("the refusal reaches the ingestor");
        });
        let subscription = RedisSubscriptionTarget::Pattern(
            nervix_models::RedisChannelPattern::parse("orders.*")
                .assured("a glob pattern is within the bound"),
        );
        let plan = plan_subscribing(&format!("redis://127.0.0.1:{port}"), subscription.clone());
        let host = fixture.ingestor_host();
        let mut ingestor = RedisPubSubIngestor::open(plan, &host, 0)
            .await
            .assured("opening the ingestor does not yet subscribe");
        let error = ingestor
            .resume(&host)
            .await
            .expect_err("the server refused the pattern subscription");
        assert_eq!(
            *error.current_context(),
            IngestorError::Misconfigured {
                connector: ConnectorKind::Redis.keyword(),
            }
        );
        assert!(matches!(
            error.downcast_ref::<RedisPubSubIngestorError>(),
            Some(RedisPubSubIngestorError::Subscribe { subscription: refused })
                if refused == &subscription
        ));
        let cause = error
            .downcast_ref::<redis::RedisError>()
            .assured("the refusal retains the Redis driver's typed cause");
        assert_eq!(cause.code(), Some("NOPERM"));
        server.await.assured("the refusing server finishes");
    }

    #[nervix_primitives::test]
    async fn an_open_ingestor_delivers_a_loopback_subscription_payload_and_channel() {
        use nervix_connector::RetainedIngestMetadataValue::{Absent, String as Text};
        use nervix_primitives::task::{AbortOnDropHandle, spawn};

        let fixture = Fixture::start().await;
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .assured("a loopback listener can bind an ephemeral port");
        let address = listener
            .local_addr()
            .assured("a bound listener has an address");
        let server = AbortOnDropHandle::new(spawn(async move {
            let (mut stream, _) = listener
                .accept()
                .await
                .assured("the ingestor connects to its Redis server");
            const COMMAND: &[u8] = b"*2\r\n$9\r\nSUBSCRIBE\r\n$6\r\nevents\r\n";
            let mut received = [0; COMMAND.len()];
            stream
                .read_exact(&mut received)
                .await
                .assured("the ingestor asks for its channel subscription");
            assert_eq!(&received, COMMAND);
            stream
                .write_all(
                    b"*3\r\n$9\r\nsubscribe\r\n$6\r\nevents\r\n:1\r\n\
                      *3\r\n$7\r\nmessage\r\n$6\r\nevents\r\n$3\r\n\xffa\0\r\n",
                )
                .await
                .assured("the confirmation and message reach the ingestor");
        }));
        let host = fixture.ingestor_host();
        let plan = plan(&format!("redis://{address}"));
        let mut ingestor = RedisPubSubIngestor::open(plan, &host, 0)
            .await
            .assured("opening the ingestor does not yet subscribe");
        let resumed = ingestor
            .resume(&host)
            .await
            .assured("the peer confirms the subscription");
        assert!(matches!(resumed, IngestorResume::Ready));
        let request = IngestorBatchRequest {
            max_messages: NonZeroUsize::MIN,
            batch_timeout: None,
        };
        let cancellation = IngestorReadCancellation::new();
        let read = ingestor.next_batch(&host, request, &cancellation);
        let batch = timeout(Duration::from_secs(10), read)
            .await
            .assured("the loopback peer sent the message alongside its confirmation")
            .assured("reading the subscription succeeds");
        let IngestorBatch::Messages(messages) = batch else {
            panic!("the read returns the peer's message");
        };
        let [message] = messages.as_slice() else {
            panic!("the read returns precisely one message");
        };
        assert_eq!(message.payload(), b"\xffa\0");
        let metadata = nervix_connector::RetainedIngestMetadata::capture(message);
        assert_eq!(metadata.values(), [Text("events".to_string()), Absent]);
        server.await.assured("the loopback server finishes");
    }

    #[nervix_primitives::test]
    async fn an_open_ingestor_reports_a_message_above_max_message_size_and_reads_the_next() {
        use nervix_primitives::task::{AbortOnDropHandle, spawn};

        let fixture = Fixture::start().await;
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .assured("a loopback listener can bind an ephemeral port");
        let address = listener
            .local_addr()
            .assured("a bound listener has an address");
        let server = AbortOnDropHandle::new(spawn(async move {
            let (mut stream, _) = listener
                .accept()
                .await
                .assured("the ingestor connects to its Redis server");
            const COMMAND: &[u8] = b"*2\r\n$9\r\nSUBSCRIBE\r\n$6\r\nevents\r\n";
            let mut received = [0; COMMAND.len()];
            stream
                .read_exact(&mut received)
                .await
                .assured("the ingestor asks for its channel subscription");
            assert_eq!(&received, COMMAND);
            let mut replies = b"*3\r\n$9\r\nsubscribe\r\n$6\r\nevents\r\n:1\r\n".to_vec();
            replies.extend_from_slice(b"*3\r\n$7\r\nmessage\r\n$6\r\nevents\r\n$65536\r\n");
            replies.extend_from_slice(&[b'x'; 65536]);
            replies.extend_from_slice(b"\r\n*3\r\n$7\r\nmessage\r\n$6\r\nevents\r\n$2\r\nok\r\n");
            stream
                .write_all(&replies)
                .await
                .assured("the confirmation and both messages reach the ingestor");
        }));
        let host = fixture.ingestor_host();
        let plan = RedisPubSubIngestorPlan::new(
            vec![
                entry("addr", &format!("redis://{address}")),
                entry(MAX_MESSAGE_SIZE.name, "64"),
                entry("idle_timeout_ms", "30000"),
            ],
            events(),
        );
        let mut ingestor = RedisPubSubIngestor::open(plan, &host, 0)
            .await
            .assured("opening the ingestor does not yet subscribe");
        ingestor
            .resume(&host)
            .await
            .assured("the peer confirms the subscription");
        let request = IngestorBatchRequest {
            max_messages: NonZeroUsize::MIN,
            batch_timeout: None,
        };
        let cancellation = IngestorReadCancellation::new();
        let oversized = timeout(
            Duration::from_secs(10),
            ingestor.next_batch(&host, request, &cancellation),
        )
        .await
        .assured("the loopback peer sent the oversized message")
        .assured("reading past an oversized message succeeds");
        let IngestorBatch::Oversized { payloads } = oversized else {
            panic!("the read reports the message above max_message_size");
        };
        assert_eq!(payloads.get(), 1);
        assert!(!ingestor.needs_resume(), "the subscription stays open");
        let next = timeout(
            Duration::from_secs(10),
            ingestor.next_batch(&host, request, &cancellation),
        )
        .await
        .assured("the loopback peer sent a message after the oversized one")
        .assured("reading the subscription succeeds");
        let IngestorBatch::Messages(messages) = next else {
            panic!("the read after the oversized message returns the next message");
        };
        let [message] = messages.as_slice() else {
            panic!("the read returns precisely one message");
        };
        assert_eq!(message.payload(), b"ok");
        server.await.assured("the loopback server finishes");
    }

    #[nervix_primitives::test]
    async fn an_ingestor_on_a_node_without_its_resolver_fails_to_resume_and_names_the_resolver() {
        let host = nervix_connector_fake::FakeIngestorHost::on(Executor::default()).host();
        let plan = plan("redis://redis.nervix.test:6379");
        let mut ingestor = RedisPubSubIngestor::open(plan, &host, 0)
            .await
            .expect("opening the ingestor dials nothing");
        assert!(ingestor.needs_resume());

        let error = ingestor
            .resume(&host)
            .await
            .expect_err("an ingestor that dials by name needs its node's resolver");

        assert_eq!(
            *error.current_context(),
            IngestorError::Resume {
                connector: ConnectorKind::Redis.keyword(),
            }
        );
        assert_eq!(
            error.downcast_ref::<nervix_connector::HostServiceError>(),
            Some(&nervix_connector::HostServiceError::DnsNotInstalled)
        );
        assert!(
            ingestor.needs_resume(),
            "an ingestor that established no subscription still needs its resume"
        );
    }

    #[nervix_primitives::test]
    async fn an_ingestor_dials_through_the_resolver_of_the_handle_it_is_resumed_with() {
        let fixture = Fixture::start().await;
        let name = "missing.nervix.test";
        fixture.authority.set(
            name,
            DnsAnswer::NameNotFound {
                negative_ttl: Duration::from_secs(1),
            },
        );
        let host = fixture.ingestor_host();
        let plan = plan(&format!("redis://{name}:6379"));
        let mut ingestor = RedisPubSubIngestor::open(plan, &host, 0)
            .await
            .expect("opening the ingestor dials nothing");

        let error = ingestor
            .resume(&host)
            .await
            .expect_err("the missing name cannot be subscribed to");

        assert_eq!(
            *error.current_context(),
            IngestorError::Resume {
                connector: ConnectorKind::Redis.keyword(),
            }
        );
        assert!(matches!(
            error.downcast_ref::<DnsLookupError>(),
            Some(lookup) if lookup.name() == name
                && lookup.failure() == DnsLookupFailure::NameNotFound
        ));
        assert!(fixture.authority.questions_for(name) > 0);
    }
}
