//! Incomplete entity settings for a visual ingestor.
//!
//! Layer: edges.
//!
//! - **Owns.** Source-specific fields, explicit delivery and quiesce selections, the ordered
//!   `RATE LIMIT` rows of an entity that holds its source back, and their conversion to one current
//!   `IngestorEntity` variant.
//! - **Depends on.** Source vocabulary, typed names, and selected browser references.
//! - **Must not know.** Connector drivers, registry snapshots, or runtime quiescence.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns the edges boundary declared above")
)]

use std::num::{NonZeroU16, NonZeroU64};

use error_stack::{Report, ResultExt as _};
use meticulous::OptionExt as _;
use nervix_models::{
    ChoiceRequirement, ClientIngestorEntity, ClientName, DomainClockPeriod, EndpointIngestMode,
    EndpointName, HTTP_RESPONSE_ARM_CLAUSE, HttpEndpointIngestor, HttpIngestorEntity,
    HttpRequestHeader, HttpRequestHeaderValue, HttpRequestIngestMode, HttpRequestIngestor,
    HttpResponseReader, HttpResponseRules, IngestDeliveryKind, IngestQuiesceKind,
    IngestQuiesceMode, IngestQuiesceOverflow, IngestStartPosition, IngestorEntity,
    IngestorEntityCapabilities, IngestorEntityKind, KafkaConsumerGroupName, KafkaIngestMode,
    KafkaIngestorEntity, KafkaOffsetMode, KafkaTopicIngestor, KafkaTopicName, ModelName,
    MqttIngestMode, MqttIngestorEntity, MqttQos, MqttSession, MqttTopicFilter, MqttTopicIngestor,
    NatsConsumerName, NatsIngestMode, NatsIngestorEntity, NatsQueueGroupName, NatsStreamIngestMode,
    NatsStreamIngestor, NatsStreamName, NatsSubjectIngestor, NatsSubjectName, NodeRef,
    PayloadSizeLimit, PrometheusIngestMode, PrometheusIngestorEntity, PrometheusQueryIngestor,
    PulsarIngestMode, PulsarIngestorEntity, PulsarSubscription, PulsarSubscriptionName,
    PulsarSubscriptionOwnership, PulsarSubscriptionType, PulsarTopicIngestor, PulsarTopicName,
    RabbitMqIngestMode, RabbitMqIngestorEntity, RabbitMqQueueIngestor, RabbitMqQueueName,
    RateLimit, RateLimitBehavior, RateLimitRefusal, RateLimits, RateQuantity, RedisChannelName,
    RedisChannelPattern, RedisIngestorEntity, RedisPubSubIngestMode, RedisPubSubIngestor,
    RedisSubscriptionTarget, RetryPolicy, SqsIngestMode, SqsIngestorEntity, SqsQueueIngestor,
    SqsQueueName, SqsReceiveMax, SyslogIngestMode, SyslogIngestorEntity, SyslogListenerIngestor,
    WebsocketsConnectionIngestor, WebsocketsEndpointIngestor, WebsocketsIngestMode,
    WebsocketsIngestorEntity, WebsocketsUpgradeHeader, WebsocketsUpgradeHeaders, ZeroMqIngestMode,
    ZeroMqIngestorEntity, ZeroMqPullIngestor,
};
use nervix_plexus::parse_expression;
use strum::IntoEnumIterator as _;
use thiserror::Error;

use super::{
    SelectedReference,
    response_arms::{ResponseArmsDraft, ResponseArmsDraftError},
};

/// The `INSTANCES` choice of an entity whose transport keeps partitions, spelled as the vocabulary
/// spells it.
pub(super) const TRANSPORT_PARTITION_INSTANCES: &str =
    nervix_models::IngestorInstances::PerTransportPartition.choice();

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum OffsetChoice {
    Domain,
    ConsumerGroup(IngestStartPosition),
}

impl OffsetChoice {
    /// Every choice the `OFFSET BY` declaration offers.
    const CHOICES: [Self; 3] = [
        Self::Domain,
        Self::ConsumerGroup(IngestStartPosition::Earliest),
        Self::ConsumerGroup(IngestStartPosition::Latest),
    ];

    /// The name the declaration gives this choice.
    fn name(self) -> &'static str {
        match self {
            Self::Domain => KafkaOffsetMode::DOMAIN_CHOICE,
            Self::ConsumerGroup(IngestStartPosition::Earliest) => {
                KafkaOffsetMode::GROUP_FROM_EARLIEST_CHOICE
            }
            Self::ConsumerGroup(IngestStartPosition::Latest) => {
                KafkaOffsetMode::GROUP_FROM_LATEST_CHOICE
            }
        }
    }

    pub(super) fn names_a_consumer_group(self) -> bool {
        matches!(self, Self::ConsumerGroup(_))
    }
}

/// One polled request header as a form edits it: its value is what the statement writes, either
/// the header's value or the client key that holds it.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) struct RequestHeaderDraft {
    pub(super) name: String,
    pub(super) value: String,
    pub(super) client_secret: bool,
}

impl From<&RequestHeaderDraft> for HttpRequestHeader {
    fn from(draft: &RequestHeaderDraft) -> Self {
        let value = if draft.client_secret {
            HttpRequestHeaderValue::ClientSecret(draft.value.clone())
        } else {
            HttpRequestHeaderValue::Literal(draft.value.clone())
        };
        Self {
            name: draft.name.clone(),
            value,
        }
    }
}

impl From<&HttpRequestHeader> for RequestHeaderDraft {
    fn from(header: &HttpRequestHeader) -> Self {
        match &header.value {
            HttpRequestHeaderValue::Literal(value) => Self {
                name: header.name.clone(),
                value: value.clone(),
                client_secret: false,
            },
            HttpRequestHeaderValue::ClientSecret(key) => Self {
                name: header.name.clone(),
                value: key.clone(),
                client_secret: true,
            },
        }
    }
}

/// One `RATE LIMIT` clause as a form edits it, every part as its author writes it: the count, the
/// optional `OF` measure expression, the `PER` period, the `BURST`, and the required `PAUSE` or
/// `SKIP` behavior.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) struct RateLimitDraft {
    pub(super) count: String,
    pub(super) measure: String,
    pub(super) period: String,
    pub(super) burst: String,
    pub(super) behavior: Option<RateLimitBehavior>,
}

impl RateLimitDraft {
    /// The clause this row writes, as the clause at `clause` of its body, from 1.
    fn build(
        &self,
        clause: usize,
        kind: IngestorEntityKind,
        delivery: IngestDeliveryKind,
    ) -> error_stack::Result<RateLimit, IngestorEntityDraftError> {
        let count = RateQuantity::parse(self.count.trim())
            .change_context(IngestorEntityDraftError::RateLimitCount { clause })?;
        let measure = if self.measure.trim().is_empty() {
            None
        } else {
            let measure = parse_expression(self.measure.trim())
                .change_context(IngestorEntityDraftError::RateLimitMeasure { clause })?;
            Some(measure)
        };
        let burst = RateQuantity::parse(self.burst.trim())
            .change_context(IngestorEntityDraftError::RateLimitBurst { clause })?;
        let Some(behavior) = self.behavior else {
            return Err(Report::new(IngestorEntityDraftError::RateLimitBehavior {
                clause,
            }));
        };
        if let Some(refusal) = IngestorEntityCapabilities::of(kind)
            .rate_limit
            .behavior_refusal(kind, delivery, behavior, measure.is_some())
        {
            return Err(Report::new(IngestorEntityDraftError::RateLimitRefused(
                refusal,
            )));
        }
        let limit = RateLimit {
            count,
            measure,
            period: self.period.trim().to_owned(),
            burst,
            behavior,
        };
        limit
            .period()
            .change_context(IngestorEntityDraftError::RateLimitPeriod { clause })?;
        Ok(limit)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) struct IngestorEntityDraft {
    pub(super) kind: Option<IngestorEntityKind>,
    pub(super) reference: Option<SelectedReference<ModelName>>,
    pub(super) topic: String,
    pub(super) queue: String,
    pub(super) channel: String,
    pub(super) pattern: String,
    pub(super) subject: String,
    pub(super) queue_group: String,
    pub(super) stream: String,
    pub(super) consumer: String,
    pub(super) subscription: String,
    pub(super) subscription_ownership: Option<PulsarSubscriptionOwnership>,
    pub(super) subscription_type: Option<PulsarSubscriptionType>,
    pub(super) query: String,
    pub(super) method: String,
    pub(super) request_headers: Vec<RequestHeaderDraft>,
    pub(super) max_body_size: String,
    /// The `ON RESPONSE` arms that say what each answer to an HTTP request ingestor's poll means.
    pub(super) responses: ResponseArmsDraft,
    pub(super) upgrade_headers: Vec<WebsocketsUpgradeHeader>,
    pub(super) every: String,
    pub(super) instances: String,
    pub(super) offset: Option<OffsetChoice>,
    pub(super) consumer_group: String,
    pub(super) delivery: Option<IngestDeliveryKind>,
    pub(super) ack_max: String,
    pub(super) batch_timeout: String,
    pub(super) ack_timeout: String,
    pub(super) retry_backoff: String,
    pub(super) retry_max: String,
    pub(super) mqtt_session: Option<MqttSession>,
    pub(super) mqtt_qos: Option<MqttQos>,
    pub(super) quiesce: Option<IngestQuiesceKind>,
    pub(super) buffer_size: String,
    pub(super) overflow: Option<IngestQuiesceOverflow>,
    pub(super) retry_after: String,
    /// The `RATE LIMIT` clauses in the order the body writes them.
    pub(super) rate_limits: Vec<RateLimitDraft>,
}

impl IngestorEntityDraft {
    /// Whether the chosen entity holds its source back in some delivery mode, so the form offers
    /// `RATE LIMIT` rows for it.
    pub(super) fn offers_rate_limits(&self) -> bool {
        let Some(kind) = self.kind else {
            return false;
        };
        IngestorEntityCapabilities::of(kind)
            .rate_limit
            .accepts_in_some_mode()
    }

    /// The refusal the chosen entity's declaration gives a `RATE LIMIT` in the chosen delivery
    /// mode, where that mode cannot hold the source back.
    pub(super) fn rate_limit_refusal(&self) -> Option<RateLimitRefusal> {
        let kind = self.kind?;
        let mode = self.delivery?;
        IngestorEntityCapabilities::of(kind)
            .rate_limit
            .refusal(kind, mode)
    }

    /// Whether a `RATE LIMIT` row may be added: the chosen delivery mode accepts a `RATE LIMIT`.
    pub(super) fn rate_limits_enabled(&self) -> bool {
        self.offers_rate_limits() && self.delivery.is_some() && self.rate_limit_refusal().is_none()
    }

    /// The `PAUSE`/`SKIP` words the chosen entity offers in at least one delivery mode.
    pub(super) fn available_rate_limit_behaviors(&self) -> &'static [RateLimitBehavior] {
        let Some(kind) = self.kind else {
            return &[];
        };
        IngestorEntityCapabilities::of(kind)
            .rate_limit
            .allowed_behaviors_in_any_mode()
    }

    /// Whether `behavior` is enabled for a row whose measure field is `measured` under the chosen
    /// entity and delivery mode.
    pub(super) fn rate_limit_behavior_enabled(
        &self,
        behavior: RateLimitBehavior,
        measured: bool,
    ) -> bool {
        let (Some(kind), Some(delivery)) = (self.kind, self.delivery) else {
            return false;
        };
        IngestorEntityCapabilities::of(kind)
            .rate_limit
            .behavior_refusal(kind, delivery, behavior, measured)
            .is_none()
    }

    /// The clauses the rows write, in order. Rows the chosen mode cannot honor are refused with the
    /// declaration's own reason.
    fn rate_limits(&self) -> error_stack::Result<RateLimits, IngestorEntityDraftError> {
        if self.rate_limits.is_empty() {
            return Ok(RateLimits::NONE);
        }
        if let Some(refusal) = self.rate_limit_refusal() {
            return Err(Report::new(IngestorEntityDraftError::RateLimitRefused(
                refusal,
            )));
        }
        let kind = self
            .kind
            .ok_or_else(|| Report::new(IngestorEntityDraftError::Kind))?;
        let delivery = self
            .delivery
            .ok_or_else(|| Report::new(IngestorEntityDraftError::Mode))?;
        let mut clauses = Vec::with_capacity(self.rate_limits.len());
        for (index, row) in self.rate_limits.iter().enumerate() {
            let clause = index
                .checked_add(1)
                .assured("a vector holds fewer than usize::MAX rows");
            clauses.push(row.build(clause, kind, delivery)?);
        }
        Ok(RateLimits::from(clauses))
    }

    pub(super) fn choose_kind(&mut self, kind: IngestorEntityKind) {
        if self.kind != Some(kind) {
            *self = Self {
                kind: Some(kind),
                delivery: IngestorEntityCapabilities::of(kind)
                    .delivery
                    .first()
                    .map(|delivery| delivery.kind),
                ..Self::default()
            };
        }
    }

    pub(super) fn select_reference(&mut self, node: &NodeRef) {
        let Some(kind) = self.kind else {
            return;
        };
        let expected = IngestorEntityCapabilities::of(kind).reference.model_kind();
        if node.kind == expected {
            self.reference = Some(SelectedReference::chosen(node.identifier.clone()));
        }
    }

    pub(super) fn selects_reference(&self, node: &NodeRef) -> bool {
        let Some(kind) = self.kind else {
            return false;
        };
        let expected = IngestorEntityCapabilities::of(kind).reference.model_kind();
        self.reference.as_ref().is_some_and(|reference| {
            reference.is_current() && node.kind == expected && reference.name() == &node.identifier
        })
    }

    pub(super) fn invalidate_references(&mut self) {
        if let Some(reference) = &mut self.reference {
            reference.invalidate();
        }
    }

    /// Whether the chosen pair reads an endpoint this cluster serves rather than a client.
    pub(super) fn reads_endpoint(&self) -> bool {
        let Some(kind) = self.kind else {
            return false;
        };
        IngestorEntityCapabilities::of(kind)
            .reference
            .endpoint_type()
            .is_some()
    }

    pub(super) fn current_reference(&self) -> Option<&ModelName> {
        self.reference
            .as_ref()
            .and_then(SelectedReference::current_name)
    }

    pub(super) fn available_modes(&self) -> Vec<IngestDeliveryKind> {
        let Some(kind) = self.kind else {
            return Vec::new();
        };
        IngestorEntityCapabilities::of(kind)
            .delivery
            .iter()
            .map(|delivery| delivery.kind)
            .collect()
    }

    pub(super) fn available_quiesce(&self) -> Vec<IngestQuiesceKind> {
        let Some(kind) = self.kind else {
            return Vec::new();
        };
        IngestorEntityCapabilities::of(kind)
            .quiesce
            .iter()
            .map(|quiesce| quiesce.kind)
            .collect()
    }

    fn option_default(&self, keywords: &str) -> Option<&'static str> {
        let option = IngestorEntityCapabilities::of(self.kind?).option(keywords)?;
        match option.presence {
            nervix_models::OptionPresence::Required => None,
            nervix_models::OptionPresence::Optional { default } => default,
        }
    }

    pub(super) fn chosen_option(&self, keywords: &str) -> Option<&'static str> {
        let selected = match keywords {
            "INSTANCES" => Some(
                if self
                    .instances
                    .trim()
                    .eq_ignore_ascii_case(TRANSPORT_PARTITION_INSTANCES)
                {
                    TRANSPORT_PARTITION_INSTANCES
                } else {
                    "<count>"
                },
            ),
            "SESSION" => self.mqtt_session.map(|session| session.keyword()),
            "QOS" => self.mqtt_qos.map(|qos| qos.spelling()),
            "SUBSCRIPTION" => self
                .subscription_ownership
                .map(|ownership| ownership.keywords()),
            "TYPE" => self.subscription_type.map(PulsarSubscriptionType::keyword),
            "OFFSET BY" => self.offset.map(OffsetChoice::name),
            HTTP_RESPONSE_ARM_CLAUSE => Some(self.responses.choice()),
            _ => None,
        };
        selected.or_else(|| self.option_default(keywords))
    }

    pub(super) fn choose_option(&mut self, keywords: &str, choice: &str) {
        match keywords {
            "INSTANCES" => match choice {
                TRANSPORT_PARTITION_INSTANCES => {
                    self.instances = TRANSPORT_PARTITION_INSTANCES.to_owned()
                }
                "<count>"
                    if self
                        .instances
                        .trim()
                        .eq_ignore_ascii_case(TRANSPORT_PARTITION_INSTANCES) =>
                {
                    self.instances.clear()
                }
                _ => {}
            },
            "SESSION" => {
                self.mqtt_session = MqttSession::iter().find(|value| value.keyword() == choice)
            }
            "QOS" => self.mqtt_qos = MqttQos::iter().find(|value| value.spelling() == choice),
            "SUBSCRIPTION" => {
                self.subscription_ownership = PulsarSubscriptionOwnership::CHOICES
                    .into_iter()
                    .find(|value| value.keywords() == choice)
            }
            "TYPE" => {
                self.subscription_type =
                    PulsarSubscriptionType::iter().find(|value| value.keyword() == choice)
            }
            "OFFSET BY" => {
                self.offset = OffsetChoice::CHOICES
                    .into_iter()
                    .find(|offset| offset.name() == choice)
            }
            HTTP_RESPONSE_ARM_CLAUSE => self.responses.choose(choice),
            _ => {}
        }
    }

    fn requirement_met(&self, requirement: &ChoiceRequirement) -> bool {
        let Some(chosen) = self.chosen_option(requirement.option) else {
            return false;
        };
        requirement.accepts(chosen)
    }

    /// Whether the form offers `choice` of the option `keywords` opens beside the choices made so
    /// far. `INSTANCES PER TRANSPORT PARTITION` needs the choices its entity declares for it; every
    /// other choice an option declares needs none. A count stays offered beside every choice, since
    /// one instance needs none; a count above one is refused when the draft is built.
    pub(super) fn choice_enabled(&self, keywords: &str, choice: &str) -> bool {
        let Some(kind) = self.kind else {
            return false;
        };
        if keywords != "INSTANCES" || choice != TRANSPORT_PARTITION_INSTANCES {
            return true;
        }
        IngestorEntityCapabilities::of(kind)
            .instancing
            .requires(nervix_models::IngestorInstances::PerTransportPartition)
            .iter()
            .all(|requirement| self.requirement_met(requirement))
    }

    pub(super) fn mode_enabled(&self, mode: IngestDeliveryKind) -> bool {
        let Some(kind) = self.kind else {
            return false;
        };
        let Some(delivery) = IngestorEntityCapabilities::of(kind).declared_delivery(mode) else {
            return false;
        };
        delivery
            .requires
            .iter()
            .all(|requirement| self.requirement_met(requirement))
    }

    pub(super) fn quiesce_enabled(&self, choice: IngestQuiesceKind) -> bool {
        let Some(kind) = self.kind else {
            return false;
        };
        let Some(mode) = self.delivery else {
            return false;
        };
        let Some(quiesce) = IngestorEntityCapabilities::of(kind).declared_quiesce(choice) else {
            return false;
        };
        quiesce.allows_delivery(mode)
            && quiesce
                .requires
                .iter()
                .all(|requirement| self.requirement_met(requirement))
    }

    pub(super) fn build(&self) -> error_stack::Result<IngestorEntity, IngestorEntityDraftError> {
        let kind = self
            .kind
            .ok_or_else(|| Report::new(IngestorEntityDraftError::Kind))?;
        // The form offers transport ingestors only; a client input names no client or endpoint.
        if let IngestorEntityKind::Client(ClientIngestorEntity::Producer) = kind {
            return Err(Report::new(IngestorEntityDraftError::ClientInput));
        }
        if self.current_reference().is_none() {
            return Err(Report::new(if self.reference.is_some() {
                IngestorEntityDraftError::ReferenceChanged
            } else {
                IngestorEntityDraftError::Reference
            }));
        }
        let mode = self
            .delivery
            .ok_or_else(|| Report::new(IngestorEntityDraftError::Mode))?;
        let Some(delivery) = IngestorEntityCapabilities::of(kind).declared_delivery(mode) else {
            return Err(Report::new(IngestorEntityDraftError::Mode));
        };
        for requirement in delivery.requires {
            if !self.requirement_met(requirement) {
                return Err(Report::new(IngestorEntityDraftError::OptionRequirement {
                    requirement: *requirement,
                }));
            }
        }
        let quiesce = self.build_quiesce()?;
        // Rows an entity or mode cannot honor are refused here, also for a body that writes none.
        let rate_limits = self.rate_limits()?;
        let source: IngestorEntity = match kind {
            IngestorEntityKind::Client(ClientIngestorEntity::Producer) => {
                return Err(Report::new(IngestorEntityDraftError::ClientInput));
            }
            IngestorEntityKind::Http(HttpIngestorEntity::Request) => HttpRequestIngestor {
                client: self.client()?,
                method: self.required(&self.method, IngestorEntityDraftError::Method)?,
                headers: self
                    .request_headers
                    .iter()
                    .map(HttpRequestHeader::from)
                    .collect(),
                max_body_size: self.max_body_size()?,
                responses: self.responses()?,
                every: self.every()?,
                mode: HttpRequestIngestMode::NoAck,
                quiesce,
            }
            .into(),
            IngestorEntityKind::Http(HttpIngestorEntity::Endpoint) => HttpEndpointIngestor {
                endpoint: self.endpoint()?,
                mode: self.endpoint_mode()?,
                quiesce,
            }
            .into(),
            IngestorEntityKind::Kafka(KafkaIngestorEntity::Topic) => KafkaTopicIngestor {
                client: self.client()?,
                topic: KafkaTopicName::parse(&self.topic)
                    .change_context(IngestorEntityDraftError::Topic)?,
                offset_mode: self.offset_mode()?,
                instances: self.instances()?,
                mode: self.kafka_mode()?,
                rate_limits,
                quiesce,
            }
            .into(),
            IngestorEntityKind::Pulsar(PulsarIngestorEntity::Topic) => PulsarTopicIngestor {
                client: self.client()?,
                topic: PulsarTopicName::parse(&self.topic)
                    .change_context(IngestorEntityDraftError::Topic)?,
                subscription: self.pulsar_subscription()?,
                instances: self.instances()?,
                mode: self.pulsar_mode()?,
                rate_limits,
                quiesce,
            }
            .into(),
            IngestorEntityKind::Mqtt(MqttIngestorEntity::Topic) => MqttTopicIngestor {
                client: self.client()?,
                topic: MqttTopicFilter::parse(&self.topic)
                    .change_context(IngestorEntityDraftError::Topic)?,
                instances: self.instances()?,
                session: self.mqtt_session()?,
                qos: self.mqtt_qos()?,
                mode: self.mqtt_mode()?,
                rate_limits,
                quiesce,
            }
            .into(),
            IngestorEntityKind::Nats(NatsIngestorEntity::Subject) => NatsSubjectIngestor {
                client: self.client()?,
                subject: NatsSubjectName::parse(&self.subject)
                    .change_context(IngestorEntityDraftError::Subject)?,
                queue_group: NatsQueueGroupName::parse(&self.queue_group)
                    .change_context(IngestorEntityDraftError::QueueGroup)?,
                instances: self.instances()?,
                mode: NatsIngestMode::NoAck,
                rate_limits,
                quiesce,
            }
            .into(),
            IngestorEntityKind::Nats(NatsIngestorEntity::Stream) => NatsStreamIngestor {
                client: self.client()?,
                stream: NatsStreamName::parse(&self.stream)
                    .change_context(IngestorEntityDraftError::Stream)?,
                consumer: NatsConsumerName::parse(&self.consumer)
                    .change_context(IngestorEntityDraftError::Consumer)?,
                mode: self.nats_stream_mode()?,
                rate_limits,
                quiesce,
            }
            .into(),
            IngestorEntityKind::RabbitMq(RabbitMqIngestorEntity::Queue) => RabbitMqQueueIngestor {
                client: self.client()?,
                queue: RabbitMqQueueName::parse(&self.queue)
                    .change_context(IngestorEntityDraftError::Queue)?,
                instances: self.instances()?,
                mode: self.rabbitmq_mode()?,
                rate_limits,
                quiesce,
            }
            .into(),
            IngestorEntityKind::Redis(RedisIngestorEntity::PubSub) => RedisPubSubIngestor {
                client: self.client()?,
                subscription: self.redis_subscription()?,
                mode: RedisPubSubIngestMode::NoAck,
                rate_limits,
                quiesce,
            }
            .into(),
            IngestorEntityKind::Prometheus(PrometheusIngestorEntity::Query) => {
                PrometheusQueryIngestor {
                    client: self.client()?,
                    query: self.required(&self.query, IngestorEntityDraftError::Query)?,
                    max_body_size: self.max_body_size()?,
                    every: self.every()?,
                    mode: PrometheusIngestMode::NoAck,
                    quiesce,
                }
                .into()
            }
            IngestorEntityKind::ZeroMq(ZeroMqIngestorEntity::Pull) => ZeroMqPullIngestor {
                client: self.client()?,
                mode: ZeroMqIngestMode::NoAck,
                rate_limits,
                quiesce,
            }
            .into(),
            IngestorEntityKind::Sqs(SqsIngestorEntity::Queue) => SqsQueueIngestor {
                client: self.client()?,
                queue: SqsQueueName::parse(&self.queue)
                    .change_context(IngestorEntityDraftError::Queue)?,
                instances: self.instances()?,
                mode: self.sqs_mode()?,
                rate_limits,
                quiesce,
            }
            .into(),
            IngestorEntityKind::Websockets(WebsocketsIngestorEntity::Connection) => {
                WebsocketsConnectionIngestor {
                    client: self.client()?,
                    headers: self.build_upgrade_headers()?,
                    mode: WebsocketsIngestMode::NoAck,
                    rate_limits,
                    quiesce,
                }
                .into()
            }
            IngestorEntityKind::Websockets(WebsocketsIngestorEntity::Endpoint) => {
                WebsocketsEndpointIngestor {
                    endpoint: self.endpoint()?,
                    mode: self.endpoint_mode()?,
                    quiesce,
                }
                .into()
            }
            IngestorEntityKind::Syslog(SyslogIngestorEntity::Listener) => SyslogListenerIngestor {
                client: self.client()?,
                mode: SyslogIngestMode::NoAck,
                rate_limits,
                quiesce,
            }
            .into(),
        };
        if !source.supports_quiesce(source.quiesce()) {
            return Err(Report::new(IngestorEntityDraftError::UnsupportedQuiesce));
        }
        Ok(source)
    }

    /// The subscription the Redis fields write: the pattern where one is written, otherwise the
    /// channel. A form that writes both names two subscriptions, which no ingestor holds.
    fn redis_subscription(
        &self,
    ) -> error_stack::Result<RedisSubscriptionTarget, IngestorEntityDraftError> {
        if self.pattern.is_empty() {
            let channel = RedisChannelName::parse(&self.channel)
                .change_context(IngestorEntityDraftError::Channel)?;
            return Ok(RedisSubscriptionTarget::Channel(channel));
        }
        if !self.channel.is_empty() {
            return Err(Report::new(IngestorEntityDraftError::ChannelAndPattern));
        }
        let pattern = RedisChannelPattern::parse(&self.pattern)
            .change_context(IngestorEntityDraftError::Pattern)?;
        Ok(RedisSubscriptionTarget::Pattern(pattern))
    }

    fn client(&self) -> error_stack::Result<ClientName, IngestorEntityDraftError> {
        let reference = self.current_reference().ok_or_else(|| {
            Report::new(if self.reference.is_some() {
                IngestorEntityDraftError::ReferenceChanged
            } else {
                IngestorEntityDraftError::Reference
            })
        })?;
        Ok(ClientName::from(reference))
    }

    fn endpoint(&self) -> error_stack::Result<EndpointName, IngestorEntityDraftError> {
        let reference = self.current_reference().ok_or_else(|| {
            Report::new(if self.reference.is_some() {
                IngestorEntityDraftError::ReferenceChanged
            } else {
                IngestorEntityDraftError::Reference
            })
        })?;
        Ok(EndpointName::from(reference))
    }

    /// The `ON RESPONSE` arms of an HTTP request ingestor, refused by the arm that is wrong.
    fn responses(&self) -> error_stack::Result<HttpResponseRules, IngestorEntityDraftError> {
        self.responses.build(
            HttpResponseReader::PollingIngestor,
            IngestorEntityDraftError::ResponseArms,
        )
    }

    fn required(
        &self,
        value: &str,
        error: IngestorEntityDraftError,
    ) -> error_stack::Result<String, IngestorEntityDraftError> {
        if value.trim().is_empty() {
            return Err(Report::new(error));
        }
        Ok(value.trim().to_string())
    }

    fn instances(
        &self,
    ) -> error_stack::Result<nervix_models::IngestorInstances, IngestorEntityDraftError> {
        let value = if self.instances.trim().is_empty() {
            self.option_default("INSTANCES").unwrap_or("")
        } else {
            self.instances.trim()
        };
        let declared = if value.eq_ignore_ascii_case(TRANSPORT_PARTITION_INSTANCES) {
            nervix_models::IngestorInstances::PerTransportPartition
        } else {
            let count = value.parse::<NonZeroU64>().map_err(|cause| {
                Report::new(cause).change_context(IngestorEntityDraftError::Instances)
            })?;
            nervix_models::IngestorInstances::Count(count)
        };
        // Only an entity whose transport keeps partitions offers the transport-partition form, and
        // each form only beside the choices its entity declares the form requires.
        let Some(kind) = self.kind else {
            return Err(Report::new(IngestorEntityDraftError::Instances));
        };
        let capability = IngestorEntityCapabilities::of(kind).instancing;
        if !capability.permits(declared) {
            return Err(Report::new(IngestorEntityDraftError::Instances));
        }
        for requirement in capability.requires(declared) {
            if !self.requirement_met(requirement) {
                return Err(Report::new(
                    IngestorEntityDraftError::InstancingRequirement {
                        instances: declared,
                        requirement: *requirement,
                    },
                ));
            }
        }
        Ok(declared)
    }

    fn every(&self) -> error_stack::Result<DomainClockPeriod, IngestorEntityDraftError> {
        self.every
            .trim()
            .parse()
            .map_err(|_| Report::new(IngestorEntityDraftError::Every))
    }

    /// The subscription a Pulsar ingestor reads through, who the draft says owns it, and the type it
    /// reads it as, which every statement declares.
    fn pulsar_subscription(
        &self,
    ) -> error_stack::Result<PulsarSubscription, IngestorEntityDraftError> {
        let name = PulsarSubscriptionName::parse(&self.subscription)
            .change_context(IngestorEntityDraftError::Subscription)?;
        let Some(ownership) = self.subscription_ownership else {
            return Err(Report::new(IngestorEntityDraftError::SubscriptionOwnership));
        };
        let Some(kind) = self.subscription_type else {
            return Err(Report::new(IngestorEntityDraftError::SubscriptionType));
        };
        Ok(PulsarSubscription {
            name,
            ownership,
            kind,
        })
    }

    fn offset_mode(&self) -> error_stack::Result<KafkaOffsetMode, IngestorEntityDraftError> {
        match self.offset {
            Some(OffsetChoice::Domain) => Ok(KafkaOffsetMode::Domain),
            Some(OffsetChoice::ConsumerGroup(start_at)) => Ok(KafkaOffsetMode::ConsumerGroup {
                group: KafkaConsumerGroupName::parse(&self.consumer_group)
                    .change_context(IngestorEntityDraftError::ConsumerGroup)?,
                start_at,
            }),
            None => Err(Report::new(IngestorEntityDraftError::Offset)),
        }
    }

    fn retry_policy(&self) -> error_stack::Result<RetryPolicy, IngestorEntityDraftError> {
        Ok(RetryPolicy {
            backoff: self.required(&self.retry_backoff, IngestorEntityDraftError::RetryBackoff)?,
            max_backoff: self.required(&self.retry_max, IngestorEntityDraftError::RetryMax)?,
        })
    }

    fn ack_timeout(&self) -> error_stack::Result<String, IngestorEntityDraftError> {
        self.required(&self.ack_timeout, IngestorEntityDraftError::AckTimeout)
    }

    fn ack_max(&self) -> error_stack::Result<NonZeroU64, IngestorEntityDraftError> {
        self.ack_max
            .trim()
            .parse()
            .map_err(|cause| Report::new(cause).change_context(IngestorEntityDraftError::AckMax))
    }

    fn kafka_mode(&self) -> error_stack::Result<KafkaIngestMode, IngestorEntityDraftError> {
        match self.delivery {
            Some(IngestDeliveryKind::AckSequential) => Ok(KafkaIngestMode::AckSequential {
                timeout: self.ack_timeout()?,
                retry_policy: self.retry_policy()?,
            }),
            Some(IngestDeliveryKind::AckParallel) => Ok(KafkaIngestMode::AckParallel {
                max: self.ack_max()?,
                batch_timeout: self
                    .required(&self.batch_timeout, IngestorEntityDraftError::BatchTimeout)?,
                timeout: self.ack_timeout()?,
                retry_policy: self.retry_policy()?,
            }),
            Some(IngestDeliveryKind::NoAck) => Ok(KafkaIngestMode::NoAck),
            Some(IngestDeliveryKind::AckRequest) | None => {
                Err(Report::new(IngestorEntityDraftError::Mode))
            }
        }
    }

    fn pulsar_mode(&self) -> error_stack::Result<PulsarIngestMode, IngestorEntityDraftError> {
        match self.delivery {
            Some(IngestDeliveryKind::AckSequential) => Ok(PulsarIngestMode::AckSequential {
                timeout: self.ack_timeout()?,
                retry_policy: self.retry_policy()?,
            }),
            Some(IngestDeliveryKind::AckParallel) => Ok(PulsarIngestMode::AckParallel {
                max: self.ack_max()?,
                batch_timeout: self
                    .required(&self.batch_timeout, IngestorEntityDraftError::BatchTimeout)?,
                timeout: self.ack_timeout()?,
                retry_policy: self.retry_policy()?,
            }),
            Some(IngestDeliveryKind::NoAck) => Ok(PulsarIngestMode::NoAck),
            Some(IngestDeliveryKind::AckRequest) | None => {
                Err(Report::new(IngestorEntityDraftError::Mode))
            }
        }
    }

    fn endpoint_mode(&self) -> error_stack::Result<EndpointIngestMode, IngestorEntityDraftError> {
        match self.delivery {
            Some(IngestDeliveryKind::NoAck) => Ok(EndpointIngestMode::NoAck),
            Some(IngestDeliveryKind::AckRequest) => {
                let max = self
                    .ack_max
                    .trim()
                    .parse::<NonZeroU16>()
                    .change_context(IngestorEntityDraftError::AckMax)?;
                Ok(EndpointIngestMode::Ack {
                    max,
                    timeout: self.ack_timeout()?,
                })
            }
            Some(IngestDeliveryKind::AckSequential | IngestDeliveryKind::AckParallel) | None => {
                Err(Report::new(IngestorEntityDraftError::Mode))
            }
        }
    }

    fn max_body_size(
        &self,
    ) -> error_stack::Result<Option<PayloadSizeLimit>, IngestorEntityDraftError> {
        if self.max_body_size.trim().is_empty() {
            return Ok(None);
        }
        let limit = self
            .max_body_size
            .trim()
            .parse::<PayloadSizeLimit>()
            .change_context(IngestorEntityDraftError::MaxBodySize)?;
        Ok(Some(limit))
    }

    fn build_upgrade_headers(
        &self,
    ) -> error_stack::Result<Vec<WebsocketsUpgradeHeader>, IngestorEntityDraftError> {
        WebsocketsUpgradeHeaders::parse(&self.upgrade_headers)
            .change_context(IngestorEntityDraftError::UpgradeHeaders)?;
        Ok(self.upgrade_headers.clone())
    }

    fn nats_stream_mode(
        &self,
    ) -> error_stack::Result<NatsStreamIngestMode, IngestorEntityDraftError> {
        match self.delivery {
            Some(IngestDeliveryKind::AckSequential) => Ok(NatsStreamIngestMode::AckSequential {
                timeout: self.ack_timeout()?,
                retry_policy: self.retry_policy()?,
            }),
            Some(IngestDeliveryKind::AckParallel) => Ok(NatsStreamIngestMode::AckParallel {
                max: self.ack_max()?,
                batch_timeout: self
                    .required(&self.batch_timeout, IngestorEntityDraftError::BatchTimeout)?,
                timeout: self.ack_timeout()?,
                retry_policy: self.retry_policy()?,
            }),
            Some(IngestDeliveryKind::NoAck | IngestDeliveryKind::AckRequest) | None => {
                Err(Report::new(IngestorEntityDraftError::Mode))
            }
        }
    }

    fn rabbitmq_mode(&self) -> error_stack::Result<RabbitMqIngestMode, IngestorEntityDraftError> {
        match self.delivery {
            Some(IngestDeliveryKind::NoAck) => Ok(RabbitMqIngestMode::NoAck),
            Some(IngestDeliveryKind::AckSequential) => Ok(RabbitMqIngestMode::AckSequential {
                timeout: self.ack_timeout()?,
                retry_policy: self.retry_policy()?,
            }),
            Some(IngestDeliveryKind::AckParallel) => {
                let max = self
                    .ack_max
                    .trim()
                    .parse::<NonZeroU16>()
                    .change_context(IngestorEntityDraftError::AckMax)?;
                Ok(RabbitMqIngestMode::AckParallel {
                    max,
                    batch_timeout: self
                        .required(&self.batch_timeout, IngestorEntityDraftError::BatchTimeout)?,
                    timeout: self.ack_timeout()?,
                    retry_policy: self.retry_policy()?,
                })
            }
            Some(IngestDeliveryKind::AckRequest) | None => {
                Err(Report::new(IngestorEntityDraftError::Mode))
            }
        }
    }

    fn sqs_mode(&self) -> error_stack::Result<SqsIngestMode, IngestorEntityDraftError> {
        match self.delivery {
            Some(IngestDeliveryKind::AckSequential) => Ok(SqsIngestMode::AckSequential {
                timeout: self.ack_timeout()?,
                retry_policy: self.retry_policy()?,
            }),
            Some(IngestDeliveryKind::AckParallel) => {
                let max = SqsReceiveMax::try_from(self.ack_max()?.get())
                    .change_context(IngestorEntityDraftError::AckMax)?;
                Ok(SqsIngestMode::AckParallel {
                    max,
                    batch_timeout: self
                        .required(&self.batch_timeout, IngestorEntityDraftError::BatchTimeout)?,
                    timeout: self.ack_timeout()?,
                    retry_policy: self.retry_policy()?,
                })
            }
            Some(IngestDeliveryKind::NoAck | IngestDeliveryKind::AckRequest) | None => {
                Err(Report::new(IngestorEntityDraftError::Mode))
            }
        }
    }

    /// The session the draft chooses, which every MQTT TOPIC statement writes.
    fn mqtt_session(&self) -> error_stack::Result<MqttSession, IngestorEntityDraftError> {
        self.mqtt_session
            .ok_or_else(|| Report::new(IngestorEntityDraftError::MqttSession))
    }

    /// The quality of service the draft chooses, which every MQTT TOPIC statement writes.
    fn mqtt_qos(&self) -> error_stack::Result<MqttQos, IngestorEntityDraftError> {
        self.mqtt_qos
            .ok_or_else(|| Report::new(IngestorEntityDraftError::MqttQos))
    }

    fn mqtt_mode(&self) -> error_stack::Result<MqttIngestMode, IngestorEntityDraftError> {
        match self.delivery {
            Some(IngestDeliveryKind::NoAck) => Ok(MqttIngestMode::NoAck),
            Some(IngestDeliveryKind::AckSequential | IngestDeliveryKind::AckParallel) => {
                if self.delivery == Some(IngestDeliveryKind::AckSequential) {
                    Ok(MqttIngestMode::AckSequential {
                        timeout: self.ack_timeout()?,
                        retry_policy: self.retry_policy()?,
                    })
                } else {
                    Ok(MqttIngestMode::AckParallel {
                        max: self.ack_max()?,
                        batch_timeout: self.required(
                            &self.batch_timeout,
                            IngestorEntityDraftError::BatchTimeout,
                        )?,
                        timeout: self.ack_timeout()?,
                        retry_policy: self.retry_policy()?,
                    })
                }
            }
            Some(IngestDeliveryKind::AckRequest) | None => {
                Err(Report::new(IngestorEntityDraftError::Mode))
            }
        }
    }

    pub(super) fn build_quiesce(
        &self,
    ) -> error_stack::Result<IngestQuiesceMode, IngestorEntityDraftError> {
        let choice = self
            .quiesce
            .ok_or_else(|| Report::new(IngestorEntityDraftError::Quiesce))?;
        if !self.quiesce_enabled(choice) {
            return Err(Report::new(IngestorEntityDraftError::UnsupportedQuiesce));
        }
        match choice {
            IngestQuiesceKind::Suspend => Ok(IngestQuiesceMode::Suspend),
            IngestQuiesceKind::Drop => Ok(IngestQuiesceMode::Drop),
            IngestQuiesceKind::Reject => Ok(IngestQuiesceMode::Reject {
                retry_after: self
                    .required(&self.retry_after, IngestorEntityDraftError::RetryAfter)?,
            }),
            IngestQuiesceKind::EndpointBufferImmediate
            | IngestQuiesceKind::EndpointBufferAfterResume => {
                Ok(IngestQuiesceMode::EndpointBuffer {
                    max_size: self
                        .required(&self.buffer_size, IngestorEntityDraftError::BufferSize)?,
                    response: choice
                        .endpoint_response()
                        .assured("an endpoint's buffer choice states when to respond"),
                })
            }
            IngestQuiesceKind::Buffer => Ok(IngestQuiesceMode::Buffer {
                max_size: self.required(&self.buffer_size, IngestorEntityDraftError::BufferSize)?,
                overflow: self
                    .overflow
                    .ok_or_else(|| Report::new(IngestorEntityDraftError::Overflow))?,
            }),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub(super) enum IngestorEntityDraftError {
    #[error("Choose an ingestor entity type")]
    Kind,
    #[error("A client ingestor reads the batches applications publish and is created in Plexus")]
    ClientInput,
    #[error("Choose an ingestor client or endpoint")]
    Reference,
    #[error("The selected ingestor input belongs to a changed context; select it again")]
    ReferenceChanged,
    #[error("Enter a valid topic or topic filter")]
    Topic,
    #[error("Enter a valid queue")]
    Queue,
    #[error("Enter a valid channel")]
    Channel,
    #[error("Enter a valid channel pattern")]
    Pattern,
    #[error("Enter a channel or a channel pattern, not both")]
    ChannelAndPattern,
    #[error("Enter a valid subject")]
    Subject,
    #[error("Enter a valid queue group")]
    QueueGroup,
    #[error("Enter a valid stream")]
    Stream,
    #[error("Enter a valid consumer")]
    Consumer,
    #[error("Enter a valid subscription")]
    Subscription,
    #[error("Choose whether the ingestor owns the subscription or an operator provisioned it")]
    SubscriptionOwnership,
    #[error("Choose the subscription's TYPE")]
    SubscriptionType,
    #[error("Enter a Prometheus query")]
    Query,
    #[error("Enter an HTTP request method")]
    Method,
    #[error("MAX BODY SIZE must be a positive supported byte size")]
    MaxBodySize,
    #[error("{0}")]
    ResponseArms(ResponseArmsDraftError),
    #[error("Enter valid literal upgrade headers")]
    UpgradeHeaders,
    #[error("EVERY must be a positive domain-clock duration")]
    Every,
    #[error("INSTANCES must be a positive 64-bit count, or PER TRANSPORT PARTITION where offered")]
    Instances,
    #[error("Choose Kafka offset ownership")]
    Offset,
    #[error("Enter a valid consumer group")]
    ConsumerGroup,
    #[error("Choose a supported ingestor delivery mode")]
    Mode,
    #[error("ACK MAX must be a positive integer")]
    AckMax,
    #[error("Enter BATCH TIMEOUT")]
    BatchTimeout,
    #[error("Enter ACK TIMEOUT")]
    AckTimeout,
    #[error("Enter RETRY POLICY BACKOFF")]
    RetryBackoff,
    #[error("Enter RETRY POLICY MAX")]
    RetryMax,
    #[error("Choose MQTT SESSION")]
    MqttSession,
    #[error("Choose MQTT QOS")]
    MqttQos,
    #[error("The selected mode requires {}", requirement.phrase())]
    OptionRequirement { requirement: ChoiceRequirement },
    #[error("INSTANCES {instances} requires {}", requirement.phrase())]
    InstancingRequirement {
        instances: nervix_models::IngestorInstances,
        requirement: ChoiceRequirement,
    },
    #[error("Choose an ON QUIESCE mode")]
    Quiesce,
    #[error("This ingestor cannot use the selected ON QUIESCE mode")]
    UnsupportedQuiesce,
    #[error("BUFFER MAX SIZE must be positive")]
    BufferSize,
    #[error("Choose ON OVERFLOW DROP OLDEST or DROP NEWEST")]
    Overflow,
    #[error("Enter REJECT RETRY AFTER")]
    RetryAfter,
    #[error("{0}")]
    RateLimitRefused(RateLimitRefusal),
    #[error("RATE LIMIT {clause}: enter a positive count or byte size")]
    RateLimitCount { clause: usize },
    #[error("RATE LIMIT {clause}: enter a valid OF measure expression, or leave it empty")]
    RateLimitMeasure { clause: usize },
    #[error("RATE LIMIT {clause}: PER must be a duration longer than 0")]
    RateLimitPeriod { clause: usize },
    #[error("RATE LIMIT {clause}: enter a positive BURST count or byte size")]
    RateLimitBurst { clause: usize },
    #[error("RATE LIMIT {clause}: choose PAUSE or SKIP")]
    RateLimitBehavior { clause: usize },
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::num::NonZeroU64;

    use meticulous::{OptionExt as _, ResultExt as _};
    use nervix_models::{
        CodecName, CreateStatement, HttpIngestorEntity, HttpRequestHeader, HttpRequestHeaderValue,
        IngestDeliveryKind, IngestQuiesceKind, IngestQuiesceOverflow, IngestStartPosition,
        IngestorEntity, IngestorEntityCapabilities, IngestorEntityKind, KafkaIngestor,
        KafkaIngestorEntity, KafkaOffsetMode, Model, ModelKind, ModelName, MqttIngestMode,
        MqttIngestor, MqttIngestorEntity, MqttQos, MqttSession, NatsIngestorEntity, NodeRef,
        PulsarIngestor, PulsarIngestorEntity, PulsarSubscriptionOwnership, RedisIngestorEntity,
        RequestedResourceVersion, Statement, WebsocketsIngestorEntity,
    };
    use nervix_plexus::statement::parse_statement;
    use strum::IntoEnumIterator as _;

    use super::{IngestorEntityDraft, IngestorEntityDraftError, OffsetChoice, RequestHeaderDraft};
    use crate::create_dialog::{
        SelectedReference,
        ingestor_draft::{IngestorDraft, TimestampDraft},
        ingestor_route_draft::{FlushDraft, InheritDraft},
        response_arms::ResponseArmsDraft,
    };

    #[test]
    fn offered_modes_follow_each_entity_declaration_in_declared_order() {
        for kind in IngestorEntityKind::modeled() {
            let mut draft = IngestorEntityDraft::default();
            draft.choose_kind(kind);
            let offered = draft
                .available_modes()
                .iter()
                .map(|mode| mode.phrase())
                .collect::<Vec<_>>();
            let declared = IngestorEntityCapabilities::of(kind)
                .delivery
                .iter()
                .map(|delivery| delivery.kind.phrase())
                .collect::<Vec<_>>();
            assert_eq!(offered, declared, "{}", kind.phrase());
        }
    }

    #[test]
    fn declared_option_choices_bind_to_the_selected_semantic_value() {
        for kind in IngestorEntityKind::modeled() {
            let mut draft = IngestorEntityDraft::default();
            draft.choose_kind(kind);
            for option in IngestorEntityCapabilities::of(kind).options {
                if let nervix_models::OptionForm::Choice(choices) = option.form {
                    for choice in choices {
                        draft.choose_option(option.keywords, choice.name);
                        assert_eq!(
                            draft.chosen_option(option.keywords),
                            Some(choice.name),
                            "{} {}",
                            kind.phrase(),
                            option.keywords
                        );
                    }
                }
            }
        }
    }

    fn filled_from(source: &IngestorEntity) -> IngestorEntityDraft {
        use nervix_models::*;
        let kind = source.kind();
        let mut draft = IngestorEntityDraft::default();
        draft.choose_kind(kind);
        draft.select_reference(&NodeRef::new(
            IngestorEntityCapabilities::of(kind).reference.model_kind(),
            source.reference().name().clone(),
        ));
        draft.delivery = Some(source.acknowledgement().kind());
        match source.acknowledgement() {
            IngestAcknowledgement::Unacknowledged => {}
            IngestAcknowledgement::Request { max, timeout } => {
                draft.ack_max = max.to_string();
                draft.ack_timeout = timeout.to_owned();
            }
            IngestAcknowledgement::Sequential { timeout, retry } => {
                draft.ack_timeout = timeout.to_owned();
                draft.retry_backoff = retry.backoff.clone();
                draft.retry_max = retry.max_backoff.clone();
            }
            IngestAcknowledgement::Parallel {
                max,
                batch_timeout,
                timeout,
                retry,
            } => {
                draft.ack_max = max.to_string();
                draft.batch_timeout = batch_timeout.to_owned();
                draft.ack_timeout = timeout.to_owned();
                draft.retry_backoff = retry.backoff.clone();
                draft.retry_max = retry.max_backoff.clone();
            }
        }
        for clause in source.rate_limits().clauses() {
            let measure = match &clause.measure {
                Some(measure) => {
                    nervix_models::expression_to_plexus(measure).assured("a measure renders")
                }
                None => String::new(),
            };
            draft.rate_limits.push(super::RateLimitDraft {
                count: clause.count.as_str().to_owned(),
                measure,
                period: clause.period.clone(),
                burst: clause.burst.as_str().to_owned(),
                behavior: Some(clause.behavior),
            });
        }
        draft.quiesce = Some(source.quiesce().kind());
        match source.quiesce() {
            IngestQuiesceMode::Suspend | IngestQuiesceMode::Drop => {}
            IngestQuiesceMode::Reject { retry_after } => draft.retry_after = retry_after.clone(),
            IngestQuiesceMode::EndpointBuffer { max_size, .. } => {
                draft.buffer_size = max_size.clone()
            }
            IngestQuiesceMode::Buffer { max_size, overflow } => {
                draft.buffer_size = max_size.clone();
                draft.overflow = Some(*overflow);
            }
        }
        match source {
            IngestorEntity::Http(HttpIngestor::Request(entity)) => {
                draft.method = entity.method.clone();
                draft.request_headers = entity
                    .headers
                    .iter()
                    .map(RequestHeaderDraft::from)
                    .collect();
                draft.max_body_size = entity
                    .max_body_size
                    .map(|limit| limit.to_string())
                    .unwrap_or_default();
                draft.responses = ResponseArmsDraft::from(&entity.responses);
                draft.every = entity.every.to_string();
            }
            IngestorEntity::Websockets(WebsocketsIngestor::Connection(entity)) => {
                draft.upgrade_headers = entity.headers.clone();
            }
            IngestorEntity::Http(HttpIngestor::Endpoint(_))
            | IngestorEntity::Websockets(WebsocketsIngestor::Endpoint(_))
            | IngestorEntity::ZeroMq(_)
            | IngestorEntity::Syslog(_) => {}
            IngestorEntity::Kafka(KafkaIngestor::Topic(entity)) => {
                draft.topic = entity.topic.to_string();
                draft.instances = entity.instances.to_string();
                match &entity.offset_mode {
                    KafkaOffsetMode::Domain => draft.offset = Some(OffsetChoice::Domain),
                    KafkaOffsetMode::ConsumerGroup { group, start_at } => {
                        draft.offset = Some(OffsetChoice::ConsumerGroup(*start_at));
                        draft.consumer_group = group.to_string();
                    }
                }
            }
            IngestorEntity::Pulsar(PulsarIngestor::Topic(entity)) => {
                draft.topic = entity.topic.to_string();
                draft.instances = entity.instances.to_string();
                draft.subscription = entity.subscription.name.to_string();
                draft.subscription_ownership = Some(entity.subscription.ownership);
                draft.subscription_type = Some(entity.subscription.kind);
            }
            IngestorEntity::Mqtt(MqttIngestor::Topic(entity)) => {
                draft.topic = entity.topic.to_string();
                draft.instances = entity.instances.to_string();
                draft.mqtt_session = Some(entity.session);
                draft.mqtt_qos = Some(entity.qos);
            }
            IngestorEntity::Nats(NatsIngestor::Subject(entity)) => {
                draft.subject = entity.subject.to_string();
                draft.queue_group = entity.queue_group.to_string();
                draft.instances = entity.instances.to_string();
            }
            IngestorEntity::Nats(NatsIngestor::Stream(entity)) => {
                draft.stream = entity.stream.to_string();
                draft.consumer = entity.consumer.to_string();
            }
            IngestorEntity::RabbitMq(RabbitMqIngestor::Queue(entity)) => {
                draft.queue = entity.queue.to_string();
                draft.instances = entity.instances.to_string();
            }
            IngestorEntity::Redis(RedisIngestor::PubSub(entity)) => match &entity.subscription {
                RedisSubscriptionTarget::Channel(channel) => draft.channel = channel.to_string(),
                RedisSubscriptionTarget::Pattern(pattern) => draft.pattern = pattern.to_string(),
            },
            IngestorEntity::Sqs(SqsIngestor::Queue(entity)) => {
                draft.queue = entity.queue.to_string();
                draft.instances = entity.instances.to_string();
            }
            IngestorEntity::Prometheus(PrometheusIngestor::Query(entity)) => {
                draft.query = entity.query.clone();
                draft.max_body_size = match entity.max_body_size {
                    Some(limit) => limit.to_string(),
                    None => String::new(),
                };
                draft.every = entity.every.to_string();
            }
        }
        draft
    }

    #[test]
    fn a_request_header_row_is_a_literal_until_it_reads_a_client_secret() {
        let mut row = RequestHeaderDraft {
            name: "authorization".to_string(),
            value: "secret.api_token".to_string(),
            client_secret: false,
        };
        assert_eq!(
            HttpRequestHeader::from(&row).value,
            HttpRequestHeaderValue::Literal("secret.api_token".to_string())
        );
        row.client_secret = true;
        let header = HttpRequestHeader::from(&row);
        assert_eq!(
            header.value,
            HttpRequestHeaderValue::ClientSecret("secret.api_token".to_string())
        );
        assert_eq!(RequestHeaderDraft::from(&header), row);
    }

    #[test]
    fn bolero_ingestor_source_drafts_preserve_every_declared_entity_configuration() {
        use nervix_arbitrary::{Arbitrary, Domain};
        bolero::check!()
            .with_iterations(128)
            .with_max_len(2048)
            .for_each(|bytes: &[u8]| {
                for kind in IngestorEntityKind::modeled() {
                    let mut arbitrary = Arbitrary::new(bytes, Domain::Plexus);
                    let mut source = arbitrary
                        .ingest_source_of(kind)
                        .assured("a modeled source has a transport");
                    // A completed form has required query text with no surrounding whitespace.
                    // Its interior still spans arbitrary text, including quotes and Unicode.
                    if let nervix_models::IngestorEntity::Prometheus(
                        nervix_models::PrometheusIngestor::Query(entity),
                    ) = &mut source
                    {
                        entity.query = format!("query({})", entity.query);
                    }
                    let draft = filled_from(&source);
                    assert_eq!(
                        draft
                            .build()
                            .assured("every generated declaration-valid source is editable"),
                        source
                    );
                }
            });
    }

    #[test]
    fn rate_limit_rows_write_their_clauses_in_order_as_their_author_wrote_them() {
        let mut draft = complete(IngestorEntityKind::Pulsar(PulsarIngestorEntity::Topic));
        assert!(draft.offers_rate_limits());
        assert!(draft.rate_limits_enabled());
        draft.rate_limits = vec![
            super::RateLimitDraft {
                count: "16MiB".into(),
                measure: "payload.bytes".into(),
                period: "1s".into(),
                burst: "64MiB".into(),
                behavior: Some(nervix_models::RateLimitBehavior::Skip),
            },
            super::RateLimitDraft {
                count: "60".into(),
                measure: String::new(),
                period: "1m".into(),
                burst: "3".into(),
                behavior: Some(nervix_models::RateLimitBehavior::Pause),
            },
        ];
        let source = draft.build().assured("both rows are complete clauses");
        let written = source
            .rate_limits()
            .to_canonical_plexus()
            .assured("the clauses render");
        assert_eq!(
            written,
            "RATE LIMIT 16MiB OF payload.bytes PER 1s BURST 64MiB SKIP RATE LIMIT 60 PER 1m BURST \
             3 PAUSE"
        );
    }

    #[test]
    fn a_rate_limit_row_names_the_part_it_is_missing() {
        let mut draft = complete(IngestorEntityKind::Pulsar(PulsarIngestorEntity::Topic));
        let row = super::RateLimitDraft {
            count: "10".into(),
            measure: String::new(),
            period: "1s".into(),
            burst: "10".into(),
            behavior: Some(nervix_models::RateLimitBehavior::Pause),
        };
        for (broken, expected) in [
            (
                super::RateLimitDraft {
                    burst: String::new(),
                    ..row.clone()
                },
                "RATE LIMIT 2: enter a positive BURST count or byte size",
            ),
            (
                super::RateLimitDraft {
                    count: "0".into(),
                    ..row.clone()
                },
                "RATE LIMIT 2: enter a positive count or byte size",
            ),
            (
                super::RateLimitDraft {
                    period: "0s".into(),
                    ..row.clone()
                },
                "RATE LIMIT 2: PER must be a duration longer than 0",
            ),
            (
                super::RateLimitDraft {
                    measure: "payload.bytes +".into(),
                    ..row.clone()
                },
                "RATE LIMIT 2: enter a valid OF measure expression, or leave it empty",
            ),
            (
                super::RateLimitDraft {
                    behavior: None,
                    ..row.clone()
                },
                "RATE LIMIT 2: choose PAUSE or SKIP",
            ),
        ] {
            draft.rate_limits = vec![row.clone(), broken];
            let error = draft.build().expect_err("the second row is incomplete");
            assert_eq!(error.current_context().to_string(), expected);
        }
    }

    #[test]
    fn rate_limit_rows_follow_the_entity_and_delivery_declaration() {
        use nervix_models::RateLimitBehavior;

        let mut nats = complete(IngestorEntityKind::Nats(NatsIngestorEntity::Subject));
        assert!(nats.offers_rate_limits());
        assert!(nats.rate_limits_enabled());
        assert_eq!(
            nats.available_rate_limit_behaviors(),
            &[RateLimitBehavior::Skip]
        );
        let skip_clause = super::RateLimitDraft {
            count: "10".into(),
            measure: String::new(),
            period: "1s".into(),
            burst: "10".into(),
            behavior: Some(RateLimitBehavior::Skip),
        };
        let pause_clause = super::RateLimitDraft {
            behavior: Some(RateLimitBehavior::Pause),
            ..skip_clause.clone()
        };
        nats.rate_limits = vec![skip_clause.clone()];
        nats.build()
            .assured("a NATS SUBJECT accepts SKIP rate limits");
        nats.rate_limits = vec![pause_clause.clone()];
        let error = nats
            .build()
            .expect_err("a NATS SUBJECT refuses PAUSE rate limits");
        assert!(
            error
                .current_context()
                .to_string()
                .contains("The server pushes every message and keeps none"),
            "{error:?}"
        );

        let mut rabbitmq = complete(IngestorEntityKind::RabbitMq(
            nervix_models::RabbitMqIngestorEntity::Queue,
        ));
        rabbitmq.delivery = Some(IngestDeliveryKind::NoAck);
        assert!(rabbitmq.offers_rate_limits());
        assert!(rabbitmq.rate_limits_enabled());
        assert!(rabbitmq.rate_limit_behavior_enabled(RateLimitBehavior::Skip, false));
        assert!(!rabbitmq.rate_limit_behavior_enabled(RateLimitBehavior::Pause, false));
        rabbitmq.rate_limits = vec![skip_clause];
        rabbitmq
            .build()
            .assured("a RABBITMQ QUEUE in NO ACK accepts SKIP");
        rabbitmq.rate_limits = vec![pause_clause.clone()];
        let error = rabbitmq
            .build()
            .expect_err("a RABBITMQ QUEUE in NO ACK refuses PAUSE");
        assert!(
            error.current_context().to_string().contains(
                "In NO ACK the broker deletes a delivery when it sends it, so it cannot take one \
                 back"
            ),
            "{error:?}"
        );
        rabbitmq.delivery = Some(IngestDeliveryKind::AckSequential);
        assert!(rabbitmq.rate_limits_enabled());
        assert!(rabbitmq.rate_limit_behavior_enabled(RateLimitBehavior::Pause, false));
        assert!(rabbitmq.rate_limit_behavior_enabled(RateLimitBehavior::Pause, true));
        rabbitmq
            .build()
            .assured("a RABBITMQ QUEUE in ACK SEQUENTIAL accepts counting PAUSE");
        rabbitmq.rate_limits = vec![super::RateLimitDraft {
            measure: "payload.bytes".into(),
            ..pause_clause
        }];
        rabbitmq
            .build()
            .assured("a RABBITMQ QUEUE in ACK SEQUENTIAL accepts measured PAUSE");
    }

    #[test]
    fn a_redis_form_subscribes_by_its_pattern_or_its_channel_but_never_both() {
        use nervix_models::{RedisChannelPattern, RedisIngestor, RedisSubscriptionTarget};
        let mut draft = complete(IngestorEntityKind::Redis(RedisIngestorEntity::PubSub));
        draft.channel.clear();
        draft.pattern = "orders.*".into();
        let IngestorEntity::Redis(RedisIngestor::PubSub(source)) = draft
            .build()
            .assured("a pattern written alone is a subscription")
        else {
            panic!("the Redis Pub/Sub form builds a Redis Pub/Sub source");
        };
        assert_eq!(
            source.subscription,
            RedisSubscriptionTarget::Pattern(
                RedisChannelPattern::parse("orders.*").assured("the pattern is within the bound")
            )
        );
        draft.channel = "orders".into();
        let error = draft
            .build()
            .expect_err("a channel and a pattern name two subscriptions");
        assert_eq!(
            error.current_context(),
            &super::IngestorEntityDraftError::ChannelAndPattern
        );
    }

    #[test]
    fn an_instance_draft_preserves_the_full_positive_64_bit_count() {
        for count in [1, 65_536, u64::from(u32::MAX) + 1, u64::MAX] {
            let mut draft = complete(IngestorEntityKind::Kafka(KafkaIngestorEntity::Topic));
            draft.instances = count.to_string();
            assert_eq!(
                draft
                    .instances()
                    .assured("the complete positive count is accepted"),
                nervix_models::IngestorInstances::Count(
                    NonZeroU64::new(count).assured("each boundary is positive")
                )
            );
            let entity = draft
                .build()
                .assured("the complete form preserves the count");
            assert_eq!(filled_from(&entity).instances, count.to_string());
        }
    }

    #[test]
    fn an_instance_draft_follows_transport_partitions_only_where_the_entity_offers_it() {
        let declared = nervix_models::IngestorInstances::PerTransportPartition;
        for kind in IngestorEntityKind::modeled() {
            let capabilities = IngestorEntityCapabilities::of(kind);
            if capabilities.option("INSTANCES").is_none() {
                continue;
            }
            let mut draft = complete(kind);
            draft.instances = super::TRANSPORT_PARTITION_INSTANCES.to_owned();
            if capabilities.instancing.permits(declared) {
                assert_eq!(
                    draft
                        .instances()
                        .assured("the entity offers the transport-partition form"),
                    declared,
                    "{}",
                    kind.phrase()
                );
            } else {
                let error = draft
                    .instances()
                    .expect_err("an entity whose transport keeps no partitions takes a count");
                assert_eq!(
                    error.current_context(),
                    &IngestorEntityDraftError::Instances,
                    "{}",
                    kind.phrase()
                );
            }
        }
    }

    /// The form offers `INSTANCES PER TRANSPORT PARTITION` only beside the choices the entity
    /// declares the form requires, and refuses a draft that keeps the form once those choices
    /// change, naming the requirement. A Kafka topic needs the domain's offsets, since each
    /// instance owns the offsets of the partitions dealt to it; a Pulsar topic needs nothing.
    #[test]
    fn the_transport_partition_choice_needs_the_choices_its_entity_requires() {
        let mut kafka = complete(IngestorEntityKind::Kafka(KafkaIngestorEntity::Topic));
        kafka.consumer_group = "readers".into();
        kafka.choose_option("INSTANCES", super::TRANSPORT_PARTITION_INSTANCES);
        assert!(kafka.choice_enabled("INSTANCES", super::TRANSPORT_PARTITION_INSTANCES));
        let built = kafka
            .build()
            .assured("domain offsets keep the transport-partition form");
        assert_eq!(
            built.instances(),
            Some(nervix_models::IngestorInstances::PerTransportPartition)
        );
        for start_at in [IngestStartPosition::Earliest, IngestStartPosition::Latest] {
            kafka.choose_option("OFFSET BY", OffsetChoice::ConsumerGroup(start_at).name());
            assert!(!kafka.choice_enabled("INSTANCES", super::TRANSPORT_PARTITION_INSTANCES));
            assert!(kafka.choice_enabled("INSTANCES", "<count>"));
            assert!(kafka.choice_enabled("OFFSET BY", KafkaOffsetMode::DOMAIN_CHOICE));
            let Err(refused) = kafka.build() else {
                panic!("a consumer group's offsets leave the transport-partition form unmet");
            };
            assert_eq!(
                refused.current_context().to_string(),
                "INSTANCES PER TRANSPORT PARTITION requires OFFSET BY DOMAIN"
            );
        }
        kafka.choose_option("INSTANCES", "<count>");
        let built = kafka
            .build()
            .assured("a consumer group's offsets take a count");
        assert_eq!(
            built.instances(),
            Some(nervix_models::IngestorInstances::ONE)
        );

        let mut pulsar = complete(IngestorEntityKind::Pulsar(PulsarIngestorEntity::Topic));
        pulsar.choose_option("INSTANCES", super::TRANSPORT_PARTITION_INSTANCES);
        assert!(pulsar.choice_enabled("INSTANCES", super::TRANSPORT_PARTITION_INSTANCES));
        assert!(pulsar.build().is_ok());
    }

    /// A count above one makes instances that compete for the whole source, so the form refuses it
    /// beside choices its entity does not accept for it, naming the requirement, and builds one
    /// instance and the transport-partition form beside every choice. A Pulsar subscription that
    /// more than one consumer reads takes any count; one that reads through one consumer takes one
    /// instance or the transport-partition form, and the form keeps offering both choices.
    #[test]
    fn a_count_above_one_needs_the_choices_its_entity_requires() {
        let three = NonZeroU64::MIN.saturating_add(2);
        let mut pulsar = complete(IngestorEntityKind::Pulsar(PulsarIngestorEntity::Topic));
        for kind in nervix_models::PulsarSubscriptionType::iter() {
            pulsar.choose_option("TYPE", kind.keyword());
            pulsar.choose_option("INSTANCES", "<count>");
            pulsar.instances = "3".into();
            assert!(pulsar.choice_enabled("INSTANCES", "<count>"));
            assert!(pulsar.choice_enabled("INSTANCES", super::TRANSPORT_PARTITION_INSTANCES));
            match kind {
                nervix_models::PulsarSubscriptionType::Shared
                | nervix_models::PulsarSubscriptionType::KeyShared => {
                    let built = pulsar
                        .build()
                        .assured("a type more than one consumer reads takes any count");
                    assert_eq!(
                        built.instances(),
                        Some(nervix_models::IngestorInstances::Count(three))
                    );
                }
                nervix_models::PulsarSubscriptionType::Failover
                | nervix_models::PulsarSubscriptionType::Exclusive => {
                    let Err(refused) = pulsar.build() else {
                        panic!("TYPE {kind} reads through one consumer, which refuses INSTANCES 3");
                    };
                    assert_eq!(
                        refused.current_context().to_string(),
                        "INSTANCES 3 requires TYPE SHARED or KEY_SHARED"
                    );
                }
            }
            pulsar.instances = "1".into();
            let built = pulsar.build().assured("one instance fits every type");
            assert_eq!(
                built.instances(),
                Some(nervix_models::IngestorInstances::ONE)
            );
            pulsar.choose_option("INSTANCES", super::TRANSPORT_PARTITION_INSTANCES);
            let built = pulsar
                .build()
                .assured("the transport-partition form fits every type");
            assert_eq!(
                built.instances(),
                Some(nervix_models::IngestorInstances::PerTransportPartition)
            );
        }
    }

    fn complete(kind: IngestorEntityKind) -> IngestorEntityDraft {
        let mut draft = IngestorEntityDraft::default();
        draft.choose_kind(kind);
        let reference_kind = IngestorEntityCapabilities::of(kind).reference.model_kind();
        draft.select_reference(&NodeRef::new(
            reference_kind,
            ModelName::parse("source").assured("valid source name"),
        ));
        draft.topic = "events".into();
        draft.queue = "events".into();
        draft.channel = "events".into();
        draft.subject = "events".into();
        draft.queue_group = "workers".into();
        draft.stream = "events".into();
        draft.consumer = "workers".into();
        draft.subscription = "workers".into();
        draft.subscription_ownership = Some(PulsarSubscriptionOwnership::Provisioned);
        draft.subscription_type = Some(nervix_models::PulsarSubscriptionType::Shared);
        draft.query = "up".into();
        draft.method = "GET".into();
        draft.every = "1s".into();
        draft.instances = "1".into();
        draft.offset = Some(OffsetChoice::Domain);
        draft.delivery = Some(match kind {
            IngestorEntityKind::Kafka(KafkaIngestorEntity::Topic)
            | IngestorEntityKind::Pulsar(PulsarIngestorEntity::Topic)
            | IngestorEntityKind::Mqtt(MqttIngestorEntity::Topic) => IngestDeliveryKind::NoAck,
            _ => IngestorEntityCapabilities::of(kind).delivery[0].kind,
        });
        draft.ack_max = "2".into();
        draft.batch_timeout = "1s".into();
        draft.ack_timeout = "30s".into();
        draft.retry_backoff = "200ms".into();
        draft.retry_max = "5s".into();
        draft.mqtt_session = Some(MqttSession::Clean);
        draft.mqtt_qos = Some(MqttQos::Qos0);
        draft.quiesce = Some(match kind {
            IngestorEntityKind::Http(HttpIngestorEntity::Endpoint)
            | IngestorEntityKind::Websockets(WebsocketsIngestorEntity::Endpoint) => {
                IngestQuiesceKind::Reject
            }
            IngestorEntityKind::Nats(NatsIngestorEntity::Subject)
            | IngestorEntityKind::Redis(RedisIngestorEntity::PubSub)
            | IngestorEntityKind::Websockets(WebsocketsIngestorEntity::Connection) => {
                IngestQuiesceKind::Drop
            }
            IngestorEntityKind::Mqtt(MqttIngestorEntity::Topic) => IngestQuiesceKind::Buffer,
            _ => IngestQuiesceKind::Suspend,
        });
        draft.buffer_size = "1MiB".into();
        draft.overflow = Some(IngestQuiesceOverflow::DropOldest);
        draft.retry_after = "5s".into();
        draft
    }

    #[test]
    fn every_offered_source_builds_its_current_variant_with_its_required_contract() {
        for kind in IngestorEntityKind::modeled() {
            let draft = complete(kind);
            assert_eq!(
                draft.build().assured("complete source draft builds").kind(),
                kind,
                "{}",
                kind.form_label(),
            );
            let mut ingestor = IngestorDraft {
                name: "source_in".into(),
                source: draft,
                codec: Some(SelectedReference::chosen(
                    CodecName::parse("decode").assured("valid codec"),
                )),
                timestamp: TimestampDraft::Now,
                ..Default::default()
            };
            ingestor.routes[0].select_relay(&NodeRef::new(
                ModelKind::Relay,
                ModelName::parse("out").assured("valid relay"),
            ));
            ingestor.routes[0].inherit = InheritDraft::All;
            ingestor.routes[0].parametrization.choose_unparametrized();
            ingestor.routes[0].flush = FlushDraft::Immediate;
            let statement = Statement::Create(CreateStatement::new(
                Box::new(Model::<RequestedResourceVersion>::Ingestor(
                    ingestor.build().assured("complete ingestor builds"),
                )),
                false,
            ));
            let canonical = statement.to_canonical_plexus().assured("ingestor renders");
            assert_eq!(
                parse_statement(&canonical).assured("canonical ingestor parses"),
                statement,
                "{} canonical round trip",
                kind.form_label(),
            );
        }
    }

    #[test]
    fn acknowledged_mqtt_and_quiesce_require_matching_session_and_qos() {
        let mut draft = complete(IngestorEntityKind::Mqtt(MqttIngestorEntity::Topic));
        draft.delivery = Some(IngestDeliveryKind::AckParallel);
        draft.quiesce = Some(IngestQuiesceKind::Suspend);
        let Err(refused) = draft.build() else {
            panic!("an acknowledged mode needs a persistent session at QoS 1 or 2");
        };
        assert_eq!(
            refused.current_context().to_string(),
            "The selected mode requires SESSION PERSISTENT"
        );
        draft.mqtt_session = Some(MqttSession::Persistent);
        let Err(refused) = draft.build() else {
            panic!("an acknowledged mode needs QoS 1 or 2");
        };
        assert_eq!(
            refused.current_context().to_string(),
            "The selected mode requires QOS 1 or 2"
        );
        for qos in [MqttQos::Qos1, MqttQos::Qos2] {
            draft.mqtt_qos = Some(qos);
            assert!(draft.build().is_ok(), "{qos:?}");
        }
        draft.delivery = Some(IngestDeliveryKind::NoAck);
        draft.mqtt_session = Some(MqttSession::Clean);
        assert!(draft.build().is_err());
    }

    #[test]
    fn an_mqtt_draft_writes_the_session_and_quality_of_service_it_chose() {
        let mut draft = complete(IngestorEntityKind::Mqtt(MqttIngestorEntity::Topic));
        draft.mqtt_session = None;
        let Err(refused) = draft.build() else {
            panic!("every MQTT TOPIC statement writes its session");
        };
        assert!(matches!(
            refused.current_context(),
            IngestorEntityDraftError::MqttSession
        ));
        draft.mqtt_session = Some(MqttSession::Clean);
        draft.mqtt_qos = None;
        let Err(refused) = draft.build() else {
            panic!("every MQTT TOPIC statement writes its quality of service");
        };
        assert!(matches!(
            refused.current_context(),
            IngestorEntityDraftError::MqttQos
        ));
        draft.mqtt_qos = Some(MqttQos::Qos2);
        let Ok(IngestorEntity::Mqtt(MqttIngestor::Topic(entity))) = draft.build() else {
            panic!("a complete MQTT draft builds its topic source");
        };
        assert_eq!(entity.session, MqttSession::Clean);
        assert_eq!(entity.qos, MqttQos::Qos2);
        assert_eq!(entity.mode, MqttIngestMode::NoAck);
    }

    #[test]
    fn every_source_quiesce_choice_builds_only_when_its_contract_is_met() {
        for kind in IngestorEntityKind::modeled() {
            let draft = complete(kind);
            for choice in draft.available_quiesce().iter() {
                let mut candidate = draft.clone();
                candidate.quiesce = Some(*choice);
                let capabilities = IngestorEntityCapabilities::of(kind);
                if capabilities.reference.endpoint_type().is_some() {
                    let quiesce = capabilities
                        .declared_quiesce(*choice)
                        .assured("the offered choice is declared");
                    for delivery in draft.available_modes() {
                        candidate.delivery = Some(delivery);
                        assert_eq!(
                            candidate.build().is_ok(),
                            quiesce.allows_delivery(delivery),
                            "{} {} {}",
                            kind.form_label(),
                            delivery.form_key(),
                            choice.keyword(),
                        );
                    }
                    continue;
                }
                if kind == IngestorEntityKind::Mqtt(MqttIngestorEntity::Topic)
                    && *choice == IngestQuiesceKind::Suspend
                {
                    candidate.mqtt_session = Some(MqttSession::Persistent);
                    candidate.mqtt_qos = Some(MqttQos::Qos1);
                }
                assert!(
                    candidate.build().is_ok(),
                    "{} {}",
                    kind.form_label(),
                    choice.keyword()
                );
            }
        }
        let mut kafka = complete(IngestorEntityKind::Kafka(KafkaIngestorEntity::Topic));
        kafka.quiesce = Some(IngestQuiesceKind::Buffer);
        assert!(kafka.build().is_err());
        let mut endpoint = complete(IngestorEntityKind::Http(HttpIngestorEntity::Endpoint));
        endpoint.quiesce = Some(IngestQuiesceKind::Drop);
        assert!(endpoint.build().is_err());
    }

    #[test]
    fn a_pulsar_source_builds_only_once_its_subscription_ownership_is_chosen() {
        let mut draft = complete(IngestorEntityKind::Pulsar(PulsarIngestorEntity::Topic));
        draft.subscription_ownership = None;
        let error = draft
            .build()
            .expect_err("a Pulsar source declares who owns its subscription");
        assert_eq!(
            error.current_context(),
            &super::IngestorEntityDraftError::SubscriptionOwnership
        );
        for ownership in PulsarSubscriptionOwnership::CHOICES {
            draft.choose_option("SUBSCRIPTION", ownership.keywords());
            let IngestorEntity::Pulsar(PulsarIngestor::Topic(source)) =
                draft.build().assured("a complete Pulsar draft builds")
            else {
                panic!("a Pulsar draft builds a Pulsar topic source");
            };
            assert_eq!(source.subscription.ownership, ownership);
            assert_eq!(source.subscription.name.as_str(), "workers");
        }
    }

    #[test]
    fn a_pulsar_source_builds_only_once_its_subscription_type_is_chosen() {
        let mut draft = complete(IngestorEntityKind::Pulsar(PulsarIngestorEntity::Topic));
        draft.subscription_type = None;
        let error = draft
            .build()
            .expect_err("a Pulsar source declares its subscription's type");
        assert_eq!(
            error.current_context(),
            &super::IngestorEntityDraftError::SubscriptionType
        );
        for kind in nervix_models::PulsarSubscriptionType::iter() {
            draft.choose_option("TYPE", kind.keyword());
            assert_eq!(draft.chosen_option("TYPE"), Some(kind.keyword()));
            let IngestorEntity::Pulsar(PulsarIngestor::Topic(source)) =
                draft.build().assured("a complete Pulsar draft builds")
            else {
                panic!("a Pulsar draft builds a Pulsar topic source");
            };
            assert_eq!(source.subscription.kind, kind);
        }
    }

    #[test]
    fn a_kafka_draft_builds_each_offset_choice_the_declaration_offers() {
        let kind = IngestorEntityKind::Kafka(KafkaIngestorEntity::Topic);
        let mut draft = complete(kind);
        draft.consumer_group = "readers".into();
        let capabilities = IngestorEntityCapabilities::of(kind);
        let offsets = capabilities
            .options
            .iter()
            .find(|option| option.keywords == "OFFSET BY")
            .assured("a Kafka topic ingestor declares OFFSET BY");
        let nervix_models::OptionForm::Choice(choices) = offsets.form else {
            panic!("OFFSET BY is a choice");
        };

        for choice in choices {
            draft.choose_option("OFFSET BY", choice.name);
            assert_eq!(draft.chosen_option("OFFSET BY"), Some(choice.name));
            draft
                .build()
                .assured("a complete Kafka draft builds with every declared choice");
        }
    }

    #[test]
    fn a_kafka_draft_keeps_the_start_position_of_its_consumer_group() {
        let mut draft = complete(IngestorEntityKind::Kafka(KafkaIngestorEntity::Topic));
        draft.consumer_group = "readers".into();

        for (choice, position) in [
            (
                "CONSUMER GROUP START AT EARLIEST",
                IngestStartPosition::Earliest,
            ),
            (
                "CONSUMER GROUP START AT LATEST",
                IngestStartPosition::Latest,
            ),
        ] {
            draft.choose_option("OFFSET BY", choice);
            let source = draft.build().assured("a complete Kafka draft builds");
            let IngestorEntity::Kafka(KafkaIngestor::Topic(source)) = source else {
                panic!("a Kafka draft builds a Kafka topic source");
            };
            let KafkaOffsetMode::ConsumerGroup { group, start_at } = source.offset_mode else {
                panic!("the draft names a consumer group");
            };
            assert_eq!(group.as_str(), "readers");
            assert_eq!(start_at, position);
        }
    }

    #[test]
    fn source_switch_clears_fields_and_stale_reference_cannot_build() {
        let mut draft = complete(IngestorEntityKind::Kafka(KafkaIngestorEntity::Topic));
        draft.invalidate_references();
        assert!(draft.build().is_err());
        draft.choose_kind(IngestorEntityKind::Http(HttpIngestorEntity::Endpoint));
        assert!(draft.reference.is_none());
        assert!(draft.topic.is_empty());
        assert!(draft.quiesce.is_none());
    }
}
