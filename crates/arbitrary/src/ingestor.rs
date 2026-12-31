//! Ingestors: the transport or client source they read, and the routes that build their records.

use std::num::{NonZeroU16, NonZeroU64, NonZeroUsize};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    AckWindow, ClientIngestMode, ClientIngestorEntity, ClientProducerIngestor, CreateIngestor,
    EndpointIngestMode, HttpEndpointIngestor, HttpIngestorEntity, HttpRequestIngestMode,
    HttpRequestIngestor, IngestQuiesceKind, IngestQuiesceMode, IngestQuiesceOverflow,
    IngestTimestampSource, IngestorDeclaration, IngestorEntity, IngestorEntityBody,
    IngestorEntityKind, IngestorInput, KafkaIngestMode, KafkaIngestorEntity, KafkaOffsetMode,
    KafkaTopicIngestor, MqttIngestMode, MqttIngestorEntity, MqttQos, MqttSession,
    MqttTopicIngestor, NatsIngestMode, NatsIngestorEntity, NatsStreamIngestMode,
    NatsStreamIngestor, NatsSubjectIngestor, PrometheusIngestMode, PrometheusIngestorEntity,
    PrometheusQueryIngestor, PulsarIngestMode, PulsarIngestorEntity, PulsarSubscription,
    PulsarSubscriptionOwnership, PulsarTopicIngestor, RabbitMqIngestMode, RabbitMqIngestorEntity,
    RabbitMqQueueIngestor, RateLimit, RateLimitBehavior, RateLimits, RateQuantity,
    RedisIngestorEntity, RedisPubSubIngestMode, RedisPubSubIngestor, RedisSubscriptionTarget,
    RetryPolicy, SqsIngestMode, SqsIngestorEntity, SqsQueueIngestor, SqsReceiveMax,
    SyslogIngestMode, SyslogIngestorEntity, SyslogListenerIngestor, TransportIngestorInput,
    WebsocketsConnectionIngestor, WebsocketsEndpointIngestor, WebsocketsIngestMode,
    WebsocketsIngestorEntity, ZeroMqIngestMode, ZeroMqIngestorEntity, ZeroMqPullIngestor,
};

use crate::{
    Arbitrary,
    route::{ParametrizationScope, RouteFlush, RouteShape},
};

/// JAQ programs an arm tests a body with, or takes a code from one with. Each compiles; among them
/// are ones that accept a body, refuse it, yield nothing and fail, and ones whose text holds each
/// quote, both, and a line break, which a statement has to carry.
const BODY_PROGRAMS: [&str; 10] = [
    ".ok == false",
    ".ok == false and .error == \"ratelimited\"",
    ".error",
    ".items | length > 1",
    "if type == \"object\" then .error // \"it's unnamed\" else . end",
    "# the service's own \"code\"\n.error",
    "true, false",
    "null",
    "empty",
    "error(\"not a 'body'\")",
];

impl Arbitrary<'_> {
    /// An ingestor over a source of any connector and entity, whose every route constructs its
    /// own outgoing branch.
    pub fn create_ingestor(&mut self) -> CreateIngestor {
        let kind = self.ingest_source_kind();
        self.create_ingestor_from(kind)
    }

    /// Any connector and entity an ingestor reads.
    pub fn ingest_source_kind(&mut self) -> IngestorEntityKind {
        let kinds = IngestorEntityKind::all().collect::<Vec<_>>();
        let count = NonZeroUsize::new(kinds.len()).assured("the vocabulary declares sources");
        kinds[self.entropy.index(count)]
    }

    /// An ingestor over a source of the requested connector and entity.
    pub fn create_ingestor_from(&mut self, kind: IngestorEntityKind) -> CreateIngestor {
        let input = self.ingestor_input_of(kind);
        let timestamp_source = match self.entropy.byte() % 4 {
            0 => None,
            1 => Some(IngestTimestampSource::Now),
            2 => Some(IngestTimestampSource::At(self.name())),
            _ => Some(IngestTimestampSource::AtMetadata(self.name())),
        };
        CreateIngestor {
            error_arms: self.error_arms(),
            labels: Default::default(),
            memory_request: self.memory_request(),
            name: self.name(),
            output_routes: self.processor_outputs(
                RouteShape::Transforming,
                RouteFlush::Required,
                ParametrizationScope::PerRoute,
            ),
            input,
            timestamp_source,
            filter_where: self.optional_expression(),
        }
    }

    /// The input of the requested connector and entity: a transport with the codec that decodes
    /// it, or the batches session producers submit.
    pub fn ingestor_input_of(&mut self, kind: IngestorEntityKind) -> IngestorInput {
        match self.ingest_source_of(kind) {
            Some(source) => IngestorInput::Transport(TransportIngestorInput {
                source,
                codec: self.name(),
            }),
            None => IngestorInput::Client(self.client_producer_source()),
        }
    }

    /// The batches session producers submit into a client ingestor.
    pub fn client_producer_source(&mut self) -> ClientProducerIngestor {
        let mode = ClientIngestMode {
            window: self.ack_window(),
            ack_timeout: self.duration(),
            retry_policy: self.retry_policy(),
        };
        let allowed = ClientProducerIngestor::CAPABILITIES
            .rate_limit
            .allowed_behaviors(mode.kind());
        ClientProducerIngestor {
            schema: self.name(),
            mode,
            rate_limits: self.rate_limits_for(allowed),
        }
    }

    /// A transport source of any connector and entity, quiescing in a mode it supports.
    pub fn ingest_source(&mut self) -> IngestorEntity {
        let kinds = IngestorEntityKind::modeled().collect::<Vec<_>>();
        let count =
            NonZeroUsize::new(kinds.len()).assured("the vocabulary declares transport sources");
        let kind = kinds[self.entropy.index(count)];
        self.ingest_source_of(kind)
            .verified("the kind was chosen among those the transport union holds a Model of")
    }

    /// The transport source of the requested connector and entity, quiescing in a mode it
    /// supports. A client producer is no transport, so it has none.
    ///
    /// The match is exhaustive, so a new pair does not compile until the generator is taught to
    /// build it.
    pub fn ingest_source_of(&mut self, kind: IngestorEntityKind) -> Option<IngestorEntity> {
        let source = match kind {
            IngestorEntityKind::Client(ClientIngestorEntity::Producer) => return None,
            IngestorEntityKind::Http(HttpIngestorEntity::Request) => {
                self.http_request_source().into()
            }
            IngestorEntityKind::Http(HttpIngestorEntity::Endpoint) => {
                self.http_endpoint_source().into()
            }
            IngestorEntityKind::Kafka(KafkaIngestorEntity::Topic) => {
                self.kafka_topic_source().into()
            }
            IngestorEntityKind::Pulsar(PulsarIngestorEntity::Topic) => {
                self.pulsar_topic_source().into()
            }
            IngestorEntityKind::Mqtt(MqttIngestorEntity::Topic) => self.mqtt_topic_source().into(),
            IngestorEntityKind::Nats(NatsIngestorEntity::Subject) => {
                self.nats_subject_source().into()
            }
            IngestorEntityKind::Nats(NatsIngestorEntity::Stream) => {
                self.nats_stream_source().into()
            }
            IngestorEntityKind::RabbitMq(RabbitMqIngestorEntity::Queue) => {
                self.rabbitmq_queue_source().into()
            }
            IngestorEntityKind::Redis(RedisIngestorEntity::PubSub) => {
                self.redis_pubsub_source().into()
            }
            IngestorEntityKind::Prometheus(PrometheusIngestorEntity::Query) => {
                self.prometheus_query_source().into()
            }
            IngestorEntityKind::ZeroMq(ZeroMqIngestorEntity::Pull) => {
                self.zeromq_pull_source().into()
            }
            IngestorEntityKind::Sqs(SqsIngestorEntity::Queue) => self.sqs_queue_source().into(),
            IngestorEntityKind::Websockets(WebsocketsIngestorEntity::Connection) => {
                self.websockets_connection_source().into()
            }
            IngestorEntityKind::Websockets(WebsocketsIngestorEntity::Endpoint) => {
                self.websockets_endpoint_source().into()
            }
            IngestorEntityKind::Syslog(SyslogIngestorEntity::Listener) => {
                self.syslog_listener_source().into()
            }
        };
        Some(source)
    }

    /// The `HEADERS` of an HTTP request: up to two, each a literal or a client secret.
    pub fn http_request_headers(&mut self) -> Vec<nervix_models::HttpRequestHeader> {
        let mut headers = Vec::new();
        for index in 0..(self.entropy().byte() % 3) {
            let value = if self.entropy.flag() {
                let prefix = nervix_models::defined_names(nervix_models::ConnectorKind::Http)
                    .client_schema(nervix_models::ConnectorKind::Http)
                    .assured("HTTP declares a client schema")
                    .secret_key_prefix()
                    .assured("HTTP declares a secret key prefix");
                nervix_models::HttpRequestHeaderValue::ClientSecret(format!(
                    "{prefix}fixture-{}'\"\\",
                    self.entropy().byte()
                ))
            } else {
                nervix_models::HttpRequestHeaderValue::Literal(format!(
                    "fixture-{}'\"\\",
                    self.entropy().byte()
                ))
            };
            headers.push(nervix_models::HttpRequestHeader {
                name: format!("x-nervix-event-{index}"),
                value,
            });
        }
        headers
    }

    /// A complete list of `ON RESPONSE` arms of the statement `reader` describes: up to four arms
    /// of one to three patterns each, statuses and hundreds at their edges included, with no
    /// pattern an earlier arm already decides, and the final `ANY` arm. About half of the lists test
    /// bodies: some of their arms, at least one, have a condition, some of those take a code from
    /// the body, and the list says how a body is read.
    pub fn http_response_rules(
        &mut self,
        reader: nervix_models::HttpResponseReader,
    ) -> nervix_models::HttpResponseRules {
        use nervix_models::{
            HttpJudgedBody, HttpResponseArm, HttpResponseFormat, HttpResponseOutcome,
            HttpResponseReader, HttpStatusPattern,
        };
        let tests_bodies = self.entropy().flag();
        let mut decided: Vec<HttpStatusPattern> = Vec::new();
        let mut arms = Vec::new();
        for _ in 0..self.entropy().count(4) {
            let mut patterns = Vec::new();
            for _ in 0..self.entropy().between(1..=3) {
                let pattern = if self.entropy().flag() {
                    let status = self.entropy().boundary_biased(
                        u64::from(nervix_models::HTTP_LOWEST_STATUS)
                            ..=u64::from(nervix_models::HTTP_HIGHEST_STATUS),
                    );
                    HttpStatusPattern::Status(
                        u16::try_from(status).verified("the range above ends at 599"),
                    )
                } else {
                    let digit = self.entropy().between(1..=5);
                    HttpStatusPattern::Hundred(
                        u8::try_from(digit).verified("the range above ends at 5"),
                    )
                };
                let reachable = !decided
                    .iter()
                    .chain(&patterns)
                    .any(|earlier: &HttpStatusPattern| earlier.covers(pattern));
                if reachable {
                    patterns.push(pattern);
                }
            }
            if patterns.is_empty() {
                continue;
            }
            let outcome = self.entropy().pick(HttpResponseOutcome::ALL);
            let condition = if tests_bodies && self.entropy().flag() {
                Some(self.http_body_condition(outcome))
            } else {
                // Without a condition the arm decides every answer its patterns cover.
                decided.extend(&patterns);
                None
            };
            arms.push(HttpResponseArm {
                statuses: patterns,
                condition,
                outcome,
            });
        }
        let body = if arms.iter().any(|arm| arm.condition.is_some()) {
            Some(HttpJudgedBody {
                format: self.entropy().pick(HttpResponseFormat::ALL),
                max_size: match reader {
                    HttpResponseReader::Emitter => Some(self.payload_size_limit()),
                    HttpResponseReader::PollingIngestor => None,
                },
            })
        } else {
            None
        };
        nervix_models::HttpResponseRules {
            body,
            arms,
            any: self.entropy().pick(HttpResponseOutcome::ALL),
        }
    }

    /// The test an arm of `outcome` puts a body to, with a code program on about half of the arms
    /// whose answers are errors.
    fn http_body_condition(
        &mut self,
        outcome: nervix_models::HttpResponseOutcome,
    ) -> nervix_models::HttpBodyCondition {
        let takes_code = outcome != nervix_models::HttpResponseOutcome::Ok && self.entropy().flag();
        nervix_models::HttpBodyCondition {
            matcher: self.entropy().pick(BODY_PROGRAMS).to_owned(),
            code: takes_code.then(|| self.entropy().pick(BODY_PROGRAMS).to_owned()),
        }
    }

    /// An HTTP request polled on a cadence of domain time.
    pub fn http_request_source(&mut self) -> HttpRequestIngestor {
        let method =
            ["GET", "HEAD", "POST", "PATCH"][usize::from(self.entropy().byte() % 4)].to_owned();
        let headers = self.http_request_headers();
        let max_body_size = if self.entropy.flag() {
            Some(self.payload_size_limit())
        } else {
            None
        };
        let source = HttpRequestIngestor {
            client: self.name(),
            method,
            headers,
            max_body_size,
            responses: self.http_response_rules(nervix_models::HttpResponseReader::PollingIngestor),
            every: self.clock_period(),
            mode: HttpRequestIngestMode::NoAck,
            quiesce: IngestQuiesceMode::Suspend,
        };
        self.quiescing_as_supported(source)
    }

    /// An HTTP endpoint the cluster serves.
    pub fn http_endpoint_source(&mut self) -> HttpEndpointIngestor {
        let source = HttpEndpointIngestor {
            endpoint: self.name(),
            mode: self.endpoint_mode(),
            quiesce: IngestQuiesceMode::Suspend,
        };
        self.quiescing_as_supported(source)
    }

    /// A small instancing declaration of an entity whose transport keeps partitions, for generated
    /// graphs. Encoding boundary checks cover the full count range without allocating its execution
    /// units.
    pub fn ingestor_instances(&mut self) -> nervix_models::IngestorInstances {
        if self.entropy.flag() {
            nervix_models::IngestorInstances::PerTransportPartition
        } else {
            self.ingestor_instance_count()
        }
    }

    /// A fixed count of instances, what an entity whose transport keeps no partitions declares.
    pub fn ingestor_instance_count(&mut self) -> nervix_models::IngestorInstances {
        let count = self.entropy.pick([1u64, 2, 3, 4]);
        nervix_models::IngestorInstances::Count(
            std::num::NonZeroU64::new(count).assured("every declared count choice is positive"),
        )
    }

    /// A Kafka topic, its offsets kept by a consumer group or by the domain.
    pub fn kafka_topic_source(&mut self) -> KafkaTopicIngestor {
        let offset_mode = if self.entropy.flag() {
            KafkaOffsetMode::ConsumerGroup {
                group: self.kafka_consumer_group_name(),
                start_at: self.ingest_start_position(),
            }
        } else {
            KafkaOffsetMode::Domain
        };
        let instances = match offset_mode {
            KafkaOffsetMode::ConsumerGroup { .. } => self.ingestor_instance_count(),
            KafkaOffsetMode::Domain => self.ingestor_instances(),
        };
        let source = KafkaTopicIngestor {
            client: self.name(),
            topic: self.kafka_topic_name(),
            offset_mode,
            instances,
            mode: self.kafka_mode(),
            rate_limits: RateLimits::NONE,
            quiesce: IngestQuiesceMode::Suspend,
        };
        self.quiescing_as_supported(source)
    }

    /// A Pulsar topic read through a subscription that the ingestor owns or an operator
    /// provisioned, in any type, by the instances that type can serve.
    pub fn pulsar_topic_source(&mut self) -> PulsarTopicIngestor {
        let client = self.name();
        let topic = self.pulsar_topic_name();
        let name = self.pulsar_subscription_name();
        let ownership = if self.entropy.flag() {
            let start_at = self.ingest_start_position();
            PulsarSubscriptionOwnership::Ingestor { start_at }
        } else {
            PulsarSubscriptionOwnership::Provisioned
        };
        let subscription = PulsarSubscription {
            name,
            ownership,
            kind: self.pulsar_subscription_type(),
        };
        // The declaration admits a count above one only beside a type more than one consumer reads;
        // beside the others one consumer per topic remains: one fixed instance, or the partition
        // topics dealt among the instances.
        let competing = <PulsarTopicIngestor as nervix_models::IngestorDeclaration>::CAPABILITIES
            .instancing
            .competing_requires();
        let several_fit = nervix_models::ChoiceRequirement::all_met(competing, &|option| {
            PulsarTopicIngestor::subscription_choice(&subscription, option)
        });
        let instances = if several_fit {
            self.ingestor_instances()
        } else if self.entropy.flag() {
            nervix_models::IngestorInstances::PerTransportPartition
        } else {
            nervix_models::IngestorInstances::Count(NonZeroU64::MIN)
        };
        let source = PulsarTopicIngestor {
            client,
            topic,
            subscription,
            instances,
            mode: self.pulsar_mode(),
            rate_limits: RateLimits::NONE,
            quiesce: IngestQuiesceMode::Suspend,
        };
        self.quiescing_as_supported(source)
    }

    /// A source's explicit `START AT` position.
    pub fn ingest_start_position(&mut self) -> nervix_models::IngestStartPosition {
        if self.entropy.flag() {
            nervix_models::IngestStartPosition::Earliest
        } else {
            nervix_models::IngestStartPosition::Latest
        }
    }

    /// The declared type of a Pulsar subscription.
    pub fn pulsar_subscription_type(&mut self) -> nervix_models::PulsarSubscriptionType {
        match self.entropy.byte() % 4 {
            0 => nervix_models::PulsarSubscriptionType::Shared,
            1 => nervix_models::PulsarSubscriptionType::KeyShared,
            2 => nervix_models::PulsarSubscriptionType::Failover,
            _ => nervix_models::PulsarSubscriptionType::Exclusive,
        }
    }

    /// An MQTT topic filter read in any session, quality of service and delivery mode a
    /// statement can pair: an acknowledged mode subscribes through a persistent session at QoS 1
    /// or 2.
    pub fn mqtt_topic_source(&mut self) -> MqttTopicIngestor {
        let client = self.name();
        let topic = self.mqtt_topic_filter();
        let instances = self.ingestor_instance_count();
        let mode = self.mqtt_mode();
        let acknowledged = mode.is_ack();
        let session = if acknowledged {
            MqttSession::Persistent
        } else {
            self.entropy
                .pick([MqttSession::Clean, MqttSession::Persistent])
        };
        let qos = if acknowledged {
            self.entropy.pick([MqttQos::Qos1, MqttQos::Qos2])
        } else {
            self.entropy
                .pick([MqttQos::Qos0, MqttQos::Qos1, MqttQos::Qos2])
        };
        let source = MqttTopicIngestor {
            client,
            topic,
            instances,
            session,
            qos,
            mode,
            rate_limits: RateLimits::NONE,
            quiesce: IngestQuiesceMode::Suspend,
        };
        self.quiescing_as_supported(source)
    }

    /// A NATS subject read as a member of a queue group.
    pub fn nats_subject_source(&mut self) -> NatsSubjectIngestor {
        let source = NatsSubjectIngestor {
            client: self.name(),
            subject: self.nats_subject_name(),
            queue_group: self.nats_queue_group_name(),
            instances: self.ingestor_instance_count(),
            mode: NatsIngestMode::NoAck,
            rate_limits: RateLimits::NONE,
            quiesce: IngestQuiesceMode::Suspend,
        };
        self.quiescing_as_supported(source)
    }

    /// A durable pull consumer of a JetStream stream.
    pub fn nats_stream_source(&mut self) -> NatsStreamIngestor {
        let source = NatsStreamIngestor {
            client: self.name(),
            stream: self.nats_stream_name(),
            consumer: self.nats_consumer_name(),
            mode: self.nats_stream_mode(),
            rate_limits: RateLimits::NONE,
            quiesce: IngestQuiesceMode::Suspend,
        };
        self.quiescing_as_supported(source)
    }

    /// A RabbitMQ queue.
    pub fn rabbitmq_queue_source(&mut self) -> RabbitMqQueueIngestor {
        let source = RabbitMqQueueIngestor {
            client: self.name(),
            queue: self.rabbitmq_queue_name(),
            instances: self.ingestor_instance_count(),
            mode: self.rabbitmq_mode(),
            rate_limits: RateLimits::NONE,
            quiesce: IngestQuiesceMode::Suspend,
        };
        self.quiescing_as_supported(source)
    }

    /// A Redis Pub/Sub subscription to a channel or to the channels a pattern matches.
    pub fn redis_pubsub_source(&mut self) -> RedisPubSubIngestor {
        let source = RedisPubSubIngestor {
            client: self.name(),
            subscription: self.redis_subscription_target(),
            mode: RedisPubSubIngestMode::NoAck,
            rate_limits: RateLimits::NONE,
            quiesce: IngestQuiesceMode::Suspend,
        };
        self.quiescing_as_supported(source)
    }

    /// What a Redis Pub/Sub source subscribes to: a channel, or the channels a pattern matches.
    pub fn redis_subscription_target(&mut self) -> RedisSubscriptionTarget {
        if self.entropy.flag() {
            RedisSubscriptionTarget::Pattern(self.redis_channel_pattern())
        } else {
            RedisSubscriptionTarget::Channel(self.redis_channel_name())
        }
    }

    /// A PromQL query evaluated on a cadence of domain time, with or without its response bound.
    pub fn prometheus_query_source(&mut self) -> PrometheusQueryIngestor {
        let client = self.name();
        let query = self.string();
        let max_body_size = if self.entropy.flag() {
            Some(self.payload_size_limit())
        } else {
            None
        };
        let source = PrometheusQueryIngestor {
            client,
            query,
            max_body_size,
            every: self.clock_period(),
            mode: PrometheusIngestMode::NoAck,
            quiesce: IngestQuiesceMode::Suspend,
        };
        self.quiescing_as_supported(source)
    }

    /// A ZeroMQ pull socket.
    pub fn zeromq_pull_source(&mut self) -> ZeroMqPullIngestor {
        let source = ZeroMqPullIngestor {
            client: self.name(),
            mode: ZeroMqIngestMode::NoAck,
            rate_limits: RateLimits::NONE,
            quiesce: IngestQuiesceMode::Suspend,
        };
        self.quiescing_as_supported(source)
    }

    /// An SQS queue.
    pub fn sqs_queue_source(&mut self) -> SqsQueueIngestor {
        let source = SqsQueueIngestor {
            client: self.name(),
            queue: self.sqs_queue_name(),
            instances: self.ingestor_instance_count(),
            mode: self.sqs_mode(),
            rate_limits: RateLimits::NONE,
            quiesce: IngestQuiesceMode::Suspend,
        };
        self.quiescing_as_supported(source)
    }

    /// The connection a WebSockets client opens.
    pub fn websockets_connection_source(&mut self) -> WebsocketsConnectionIngestor {
        let mut headers = Vec::new();
        for index in 0..(self.entropy().byte() % 3) {
            headers.push(nervix_models::WebsocketsUpgradeHeader {
                name: format!("x-nervix-event-{index}"),
                value: format!("fixture-{}'\"\\", self.entropy().byte()),
            });
        }
        let source = WebsocketsConnectionIngestor {
            client: self.name(),
            headers,
            mode: WebsocketsIngestMode::NoAck,
            rate_limits: RateLimits::NONE,
            quiesce: IngestQuiesceMode::Suspend,
        };
        self.quiescing_as_supported(source)
    }

    /// A WebSockets endpoint the cluster serves.
    pub fn websockets_endpoint_source(&mut self) -> WebsocketsEndpointIngestor {
        let source = WebsocketsEndpointIngestor {
            endpoint: self.name(),
            mode: self.endpoint_mode(),
            quiesce: IngestQuiesceMode::Suspend,
        };
        self.quiescing_as_supported(source)
    }

    /// The listener a syslog client binds.
    pub fn syslog_listener_source(&mut self) -> SyslogListenerIngestor {
        let source = SyslogListenerIngestor {
            client: self.name(),
            mode: SyslogIngestMode::NoAck,
            rate_limits: RateLimits::NONE,
            quiesce: IngestQuiesceMode::Suspend,
        };
        self.quiescing_as_supported(source)
    }

    /// `source` quiescing in one of the modes it supports, and writing `RATE LIMIT` clauses with
    /// behaviors its entity accepts in its delivery mode.
    fn quiescing_as_supported<Source: IngestorEntityBody + IngestorDeclaration>(
        &mut self,
        mut source: Source,
    ) -> Source {
        let quiesce = self.supported_quiesce(&source);
        *source.quiesce_mut() = quiesce;
        let delivery = source.acknowledgement().kind();
        let allowed = Source::CAPABILITIES.rate_limit.allowed_behaviors(delivery);
        if !allowed.is_empty() {
            let limits = self.rate_limits_for(allowed);
            if let Some(written) = source.rate_limits_mut() {
                *written = limits;
            }
        }
        source
    }

    /// Up to two `RATE LIMIT` clauses, none included, using behaviors from `allowed`.
    pub fn rate_limits_for(&mut self, allowed: &[RateLimitBehavior]) -> RateLimits {
        let count = self.entropy.byte() % 3;
        let mut clauses = Vec::with_capacity(usize::from(count));
        for _ in 0..count {
            clauses.push(self.rate_limit_for(allowed));
        }
        RateLimits::from(clauses)
    }

    /// Up to two `RATE LIMIT` clauses, none included, using either `PAUSE` or `SKIP`.
    pub fn rate_limits(&mut self) -> RateLimits {
        self.rate_limits_for(&[RateLimitBehavior::Pause, RateLimitBehavior::Skip])
    }

    /// The one or two clauses a `SET RATE LIMIT` writes, which replaces every clause with at least
    /// one, using behaviors from `allowed`.
    pub fn written_rate_limits_for(&mut self, allowed: &[RateLimitBehavior]) -> RateLimits {
        let count = 1 + self.entropy.byte() % 2;
        let mut clauses = Vec::with_capacity(usize::from(count));
        for _ in 0..count {
            clauses.push(self.rate_limit_for(allowed));
        }
        RateLimits::from(clauses)
    }

    /// One `RATE LIMIT` clause as a statement writes it: positive counts, a period longer than
    /// zero, a measure or none, and a behavior chosen from `allowed`. In `Domain::Plexus`, a
    /// `PAUSE` clause stays unmeasured while measured `PAUSE` is refused.
    pub fn rate_limit_for(&mut self, allowed: &[RateLimitBehavior]) -> RateLimit {
        let behavior = if let Some(count) = NonZeroUsize::new(allowed.len()) {
            allowed[self.entropy.index(count)]
        } else if self.entropy.flag() {
            RateLimitBehavior::Pause
        } else {
            RateLimitBehavior::Skip
        };
        let measure =
            if behavior == RateLimitBehavior::Pause && self.domain == crate::Domain::Plexus {
                None
            } else {
                self.optional_expression()
            };
        RateLimit {
            count: self.rate_quantity(),
            measure,
            period: self.positive_duration(),
            burst: self.rate_quantity(),
            behavior,
        }
    }

    /// A positive `RATE LIMIT` count: a whole number, or a byte size spelled as written.
    pub fn rate_quantity(&mut self) -> RateQuantity {
        let text = if self.entropy.flag() {
            self.entropy.boundary_biased(1..=u64::MAX).to_string()
        } else {
            self.positive_byte_size()
        };
        RateQuantity::parse(&text).assured("a positive whole number or byte size is a count")
    }

    /// Any quiesce mode a statement can write.
    pub fn quiesce_mode(&mut self) -> IngestQuiesceMode {
        let candidates = self.quiesce_candidates();
        let count = NonZeroUsize::new(candidates.len()).assured("ingestors declare quiesce modes");
        let chosen = self.entropy.index(count);
        candidates[chosen].clone()
    }

    /// One of the quiesce modes `source` supports, as its entity declares them.
    fn supported_quiesce<Source: IngestorEntityBody + IngestorDeclaration>(
        &mut self,
        source: &Source,
    ) -> IngestQuiesceMode {
        let candidates = self.quiesce_candidates();
        let mut supported = Vec::with_capacity(candidates.len());
        for candidate in candidates {
            if source.supports_quiesce(&candidate) {
                supported.push(candidate);
            }
        }
        let count = NonZeroUsize::new(supported.len())
            .assured("every transport supports at least one quiesce mode");
        let chosen = self.entropy.index(count);
        supported.swap_remove(chosen)
    }

    /// A quiesce mode of `kind`, with its own sizes and durations.
    pub(crate) fn quiesce_mode_of(&mut self, kind: IngestQuiesceKind) -> IngestQuiesceMode {
        match kind {
            IngestQuiesceKind::Suspend => IngestQuiesceMode::Suspend,
            IngestQuiesceKind::Buffer => IngestQuiesceMode::Buffer {
                max_size: self.positive_byte_size(),
                overflow: self.entropy.pick([
                    IngestQuiesceOverflow::DropOldest,
                    IngestQuiesceOverflow::DropNewest,
                ]),
            },
            IngestQuiesceKind::Drop => IngestQuiesceMode::Drop,
            IngestQuiesceKind::Reject => IngestQuiesceMode::Reject {
                retry_after: self.duration(),
            },
            IngestQuiesceKind::EndpointBufferImmediate
            | IngestQuiesceKind::EndpointBufferAfterResume => IngestQuiesceMode::EndpointBuffer {
                max_size: self.positive_byte_size(),
                response: kind
                    .endpoint_response()
                    .assured("this is an endpoint buffer"),
            },
        }
    }

    /// Every quiesce mode, each with its own sizes and durations.
    fn quiesce_candidates(&mut self) -> [IngestQuiesceMode; 6] {
        [
            IngestQuiesceKind::Suspend,
            IngestQuiesceKind::Buffer,
            IngestQuiesceKind::Drop,
            IngestQuiesceKind::Reject,
            IngestQuiesceKind::EndpointBufferImmediate,
            IngestQuiesceKind::EndpointBufferAfterResume,
        ]
        .map(|kind| self.quiesce_mode_of(kind))
    }

    fn endpoint_mode(&mut self) -> EndpointIngestMode {
        if self.entropy.flag() {
            let count = self.entropy.pick([1u16, 8, 256, u16::MAX]);
            EndpointIngestMode::Ack {
                max: NonZeroU16::new(count).assured("every declared window boundary is positive"),
                timeout: self.duration(),
            }
        } else {
            EndpointIngestMode::NoAck
        }
    }

    fn kafka_mode(&mut self) -> KafkaIngestMode {
        match self.entropy.byte() % 3 {
            0 => KafkaIngestMode::AckParallel {
                max: self.positive_u64(),
                batch_timeout: self.duration(),
                timeout: self.duration(),
                retry_policy: self.retry_policy(),
            },
            1 => KafkaIngestMode::AckSequential {
                timeout: self.duration(),
                retry_policy: self.retry_policy(),
            },
            _ => KafkaIngestMode::NoAck,
        }
    }

    fn pulsar_mode(&mut self) -> PulsarIngestMode {
        match self.entropy.byte() % 3 {
            0 => PulsarIngestMode::AckParallel {
                max: self.positive_u64(),
                batch_timeout: self.duration(),
                timeout: self.duration(),
                retry_policy: self.retry_policy(),
            },
            1 => PulsarIngestMode::AckSequential {
                timeout: self.duration(),
                retry_policy: self.retry_policy(),
            },
            _ => PulsarIngestMode::NoAck,
        }
    }

    fn sqs_mode(&mut self) -> SqsIngestMode {
        if self.entropy.flag() {
            return SqsIngestMode::AckSequential {
                timeout: self.duration(),
                retry_policy: self.retry_policy(),
            };
        }
        let value = self
            .entropy
            .boundary_biased(1..=u64::from(SqsReceiveMax::MAX));
        let max = SqsReceiveMax::try_from(value)
            .verified("the sampled range is the receive window's whole range");
        SqsIngestMode::AckParallel {
            max,
            batch_timeout: self.duration(),
            timeout: self.duration(),
            retry_policy: self.retry_policy(),
        }
    }

    fn rabbitmq_mode(&mut self) -> RabbitMqIngestMode {
        match self.entropy.byte() % 3 {
            0 => RabbitMqIngestMode::NoAck,
            1 => RabbitMqIngestMode::AckSequential {
                timeout: self.duration(),
                retry_policy: self.retry_policy(),
            },
            _ => {
                let value = self.entropy.boundary_biased(1..=u64::from(u16::MAX));
                let count =
                    u16::try_from(value).verified("the sampled range fits AMQP's prefetch field");
                let max = NonZeroU16::new(count).verified("the sampled range starts at one");
                RabbitMqIngestMode::AckParallel {
                    max,
                    batch_timeout: self.duration(),
                    timeout: self.duration(),
                    retry_policy: self.retry_policy(),
                }
            }
        }
    }

    fn nats_stream_mode(&mut self) -> NatsStreamIngestMode {
        if self.entropy.flag() {
            return NatsStreamIngestMode::AckSequential {
                timeout: self.duration(),
                retry_policy: self.retry_policy(),
            };
        }
        NatsStreamIngestMode::AckParallel {
            max: self.positive_u64(),
            batch_timeout: self.duration(),
            timeout: self.duration(),
            retry_policy: self.retry_policy(),
        }
    }

    fn mqtt_mode(&mut self) -> MqttIngestMode {
        match self.entropy.byte() % 3 {
            0 => MqttIngestMode::NoAck,
            1 => MqttIngestMode::AckSequential {
                timeout: self.duration(),
                retry_policy: self.retry_policy(),
            },
            _ => MqttIngestMode::AckParallel {
                max: self.positive_u64(),
                batch_timeout: self.duration(),
                timeout: self.duration(),
                retry_policy: self.retry_policy(),
            },
        }
    }

    /// A retry policy: the first backoff and the most it grows to.
    pub fn retry_policy(&mut self) -> RetryPolicy {
        RetryPolicy {
            backoff: self.duration(),
            max_backoff: self.duration(),
        }
    }

    /// An acknowledgement window: one at a time, or up to a positive count in parallel.
    pub fn ack_window(&mut self) -> AckWindow {
        if self.entropy.flag() {
            AckWindow::Sequential
        } else {
            AckWindow::Parallel {
                max: self.positive_u64(),
            }
        }
    }
}
