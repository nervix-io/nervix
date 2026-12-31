//! Decides the complete specification for starting one scheduled ingestor.
//!
//! Layer: decisions.
//!
//! - **Owns.** Resolving an ingestor and the input it reads into one typed start plan, validating
//!   its ingestor name, ingestor kind, client, codec and route identities together, and deciding a
//!   client ingestor's acknowledgement window, timeouts and endpoint contract.
//! - **Depends on.** Validated schedule Models, the entrypoint route planner and vocabulary
//!   values.
//! - **Must not know.** Tokio, locks, shared maps, connector I/O, node-local resources, or task
//!   spawning.

#![cfg_attr(
    nervix_lint,
    nervix::layer(decisions, reason = "owns the decisions boundary declared above")
)]

use std::{
    collections::BTreeSet,
    num::{NonZeroU16, NonZeroU64, NonZeroUsize},
    time::Duration,
};

use arch_into::ArchInto as _;
use error_stack::{Report, ResultExt as _};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    AckWindow, ClientConfig, ClientConfigBlock, ClientConfigEntry, ClientEndpointContract,
    ClientName, ClientProducerIngestor, ClientProducerPolicy, ClientResourceMount, ClusterNodeName,
    CodecName, CreateClientKafka, CreateClientMqtt, CreateClientNats, CreateClientPulsar,
    CreateClientWebsockets, CreateIngestor, CreateSchema, DomainName, EndpointIngestMode,
    EndpointName, FieldName, FieldScope, FlushPolicy, HttpEndpointIngestor, HttpIngestor,
    HttpRequestIngestor, IngestQuiesceKind, IngestQuiesceMode, IngestTimestampSource,
    IngestorEntity, IngestorEntityKind, IngestorInput, IngestorName, KafkaIngestor,
    KafkaOffsetMode, KafkaTopicIngestor, MessageErrorOperation, Model, ModelName, MqttIngestor,
    MqttTopicIngestor, NatsIngestor, NatsStreamIngestor, NatsSubjectIngestor, NodePlacement,
    PrometheusIngestor, PulsarIngestor, PulsarTopicIngestor, RabbitMqIngestor,
    RabbitMqQueueIngestor, RedisIngestor, RedisPubSubIngestor, ResolvedParametrization,
    SchemaField, SchemaName, SqsIngestor, SqsQueueIngestor, SyslogIngestor, SyslogListenerIngestor,
    Unit, WebsocketsConnectionIngestor, WebsocketsEndpointIngestor, WebsocketsIngestor,
    ZeroMqIngestor, ZeroMqPullIngestor, parse_duration_text,
};
use nervix_primitives::sync::Arc;

use super::{
    domain_activation_plan::{DomainActivationPlan, PlannedCodec, PlannedSignalingProtocol},
    entrypoint_plan::{
        EntrypointOwner, EntrypointPlanError, EntrypointRouteContext, LoweredFilter,
        PlannedEntryRoute,
    },
    ingestor_delivery::{BrokerAcknowledgement, IngestorDelivery},
};
use crate::runtime_schema::CompiledSchema;

/// The input an ingestor declares, asked for its entity kind and the quiesce modes it honors.
///
/// Both come from the entity vocabulary, which is the one declaration of what an input carries
/// and which quiesce modes it supports.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DeclaredIngestorInput {
    entity: IngestorEntityKind,
    quiesce: IngestQuiesceMode,
    allowed_quiesce: Vec<IngestQuiesceKind>,
}

impl DeclaredIngestorInput {
    /// The entity kind of the input, which decides whether its messages carry headers and
    /// which metadata they expose to the ingestor's programs.
    pub(crate) fn entity_kind(&self) -> IngestorEntityKind {
        self.entity
    }

    pub(crate) fn quiesce_mode(&self) -> &IngestQuiesceMode {
        &self.quiesce
    }

    pub(crate) fn supports_quiesce(&self, mode: &IngestQuiesceMode) -> bool {
        self.allowed_quiesce.contains(&mode.kind())
    }
}

/// The ingestor itself: what it filters and routes, independent of the input it reads.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct IngestorSpec {
    pub(crate) domain: DomainName,
    pub(crate) name: IngestorName,
    pub(crate) unit: Unit,
    /// Every output route in declared order, which is never empty.
    pub(crate) routes: Vec<PlannedEntryRoute>,
    pub(crate) timestamp_source: Option<IngestTimestampSource>,
    pub(crate) filter_where: Option<LoweredFilter>,
    /// The allowances of its `RATE LIMIT` clauses and the charge a payload pays in each, in the
    /// order its body writes them; empty for an ingestor that writes none.
    pub(crate) rate_limit: crate::registry::IngestorRateLimitPlan,
    pub(crate) declared_input: DeclaredIngestorInput,
    /// The metadata fields the ingestor's error arms read, its own and its routes', which every
    /// ingest group builds beside the fields its programs read.
    pub(crate) error_arm_metadata_reads: BTreeSet<FieldName>,
}

impl IngestorSpec {
    /// Whether the ingestor's programs may read the transport headers of its messages.
    pub(crate) fn reads_headers(&self) -> bool {
        nervix_models::IngestorEntityCapabilities::of(self.declared_input.entity_kind())
            .reads_headers()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct IngestorClientSpec {
    pub(crate) mount: Option<ClientResourceMount>,
    pub(crate) config: Vec<ClientConfigEntry>,
}

impl IngestorClientSpec {
    /// The client an ingestor reads through, once the client it resolved to is the one its statement
    /// names.
    fn resolved(
        ingestor: &IngestorName,
        expected: &ClientName,
        resolved: &ClientName,
        mount: Option<&ClientResourceMount>,
        config: &ClientConfig,
    ) -> Result<Self, Report<EntrypointPlanError>> {
        if expected != resolved {
            return Err(Report::new(EntrypointPlanError::InputIdentityMismatch {
                ingestor: ingestor.clone(),
                expected: ModelName::from(expected),
                resolved: ModelName::from(resolved),
            }));
        }
        Ok(Self {
            mount: mount.cloned(),
            config: config.entries_for(ClientConfigBlock::Ingestor).into_owned(),
        })
    }
}

/// The plan of an ingestor that reads through a client.
pub(crate) trait ClientIngestorPlan {
    /// The client it reads through, as its statement and its client declare it.
    fn client(&self) -> &IngestorClientSpec;
}

macro_rules! client_plan {
    ($name:ident { $($field:ident: $type:ty),* $(,)? }) => {
        #[derive(Debug, Clone, PartialEq, Eq)]
        pub(crate) struct $name {
            pub(crate) client: IngestorClientSpec,
            $(pub(crate) $field: $type,)*
        }

        impl ClientIngestorPlan for $name {
            fn client(&self) -> &IngestorClientSpec {
                &self.client
            }
        }
    };
}

client_plan!(HttpRequestIngestorStartPlan {
    method: String,
    headers: Vec<nervix_models::HttpRequestHeader>,
    response: nervix_models::HttpBodyReading,
    responses: nervix_models::HttpResponseRules,
    every: nervix_models::DomainClockPeriod,
});

/// Where a Kafka ingestor keeps the offsets it resumes from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum KafkaOffsetPlan {
    /// The broker keeps them for this consumer group, which starts a partition without a usable
    /// committed offset at `start_at`.
    ConsumerGroup {
        group: nervix_models::KafkaConsumerGroupName,
        start_at: nervix_models::IngestStartPosition,
    },
    /// The domain keeps them as node-owned state, originated by the scheduled primary.
    Domain(KafkaDomainOffsetPlacement),
}

impl KafkaOffsetPlan {
    fn decide(mode: &KafkaOffsetMode, primary_node: Option<&ClusterNodeName>) -> Self {
        match mode {
            KafkaOffsetMode::ConsumerGroup { group, start_at } => Self::ConsumerGroup {
                group: group.clone(),
                start_at: *start_at,
            },
            KafkaOffsetMode::Domain => Self::Domain(KafkaDomainOffsetPlacement {
                primary_node: primary_node.cloned(),
            }),
        }
    }
}

/// The cluster node that originates a Kafka ingestor's domain offsets. An ingestor planned without
/// a placement, as a graph is before the cluster schedules it, has no originating node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct KafkaDomainOffsetPlacement {
    pub(crate) primary_node: Option<ClusterNodeName>,
}

client_plan!(KafkaTopicIngestorStartPlan {
    committed_partitions: Option<nervix_models::ExternalPartitionSet>,
    topic: nervix_models::KafkaTopicName,
    offsets: KafkaOffsetPlan,
    instances: NonZeroU64,
    acknowledgement: Option<BrokerAcknowledgement>,
});
client_plan!(PulsarTopicIngestorStartPlan {
    assignment: Option<nervix_models::ExternalPartitionRead>,
    topic: nervix_models::PulsarTopicName,
    subscription: nervix_models::PulsarSubscription,
    instances: NonZeroU64,
    acknowledgement: Option<BrokerAcknowledgement>,
});
client_plan!(MqttTopicIngestorStartPlan {
    topic: nervix_models::MqttTopicFilter,
    instances: NonZeroU64,
    session: nervix_models::MqttSession,
    qos: nervix_models::MqttQos,
    acknowledgement: Option<BrokerAcknowledgement>,
});
client_plan!(NatsSubjectIngestorStartPlan {
    subject: nervix_models::NatsSubjectName,
    queue_group: nervix_models::NatsQueueGroupName,
    instances: NonZeroU64,
});
client_plan!(NatsStreamIngestorStartPlan {
    stream: nervix_models::NatsStreamName,
    consumer: nervix_models::NatsConsumerName,
    acknowledgement: BrokerAcknowledgement,
});
client_plan!(RabbitMqQueueIngestorStartPlan {
    queue: nervix_models::RabbitMqQueueName,
    instances: NonZeroU64,
    acknowledgement: Option<BrokerAcknowledgement<NonZeroU16>>,
});
client_plan!(RedisPubSubIngestorStartPlan {
    subscription: nervix_models::RedisSubscriptionTarget,
});
client_plan!(PrometheusQueryIngestorStartPlan {
    query: String,
    max_body_size: nervix_models::PayloadSizeLimit,
    every: nervix_models::DomainClockPeriod,
});
client_plan!(ZeroMqPullIngestorStartPlan {});
client_plan!(SqsQueueIngestorStartPlan {
    queue: nervix_models::SqsQueueName,
    instances: NonZeroU64,
    acknowledgement: BrokerAcknowledgement,
});
client_plan!(WebsocketsConnectionIngestorStartPlan {
    headers: nervix_models::WebsocketsUpgradeHeaders,
    signaling_protocol: Option<Arc<PlannedSignalingProtocol>>,
});
client_plan!(SyslogListenerIngestorStartPlan {});

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct EndpointIntakeStartPlan {
    pub(crate) endpoint: EndpointName,
    pub(crate) mode: EndpointRequestPlan,
}

impl EndpointIntakeStartPlan {
    fn decide(
        ingestor: &IngestorName,
        expected: &EndpointName,
        resolved: &nervix_models::CreateEndpoint,
        mode: &EndpointIngestMode,
        quiesce: &IngestQuiesceMode,
    ) -> Result<Self, Report<EntrypointPlanError>> {
        if expected != &resolved.name {
            return Err(Report::new(EntrypointPlanError::InputIdentityMismatch {
                ingestor: ingestor.clone(),
                expected: ModelName::from(expected),
                resolved: ModelName::from(&resolved.name),
            }));
        }
        if matches!(mode, EndpointIngestMode::Ack { .. })
            && resolved.kind.endpoint_type() == nervix_models::EndpointType::Websockets
            && resolved.kind.signaling_protocol().is_none()
        {
            return Err(Report::new(
                EntrypointPlanError::MissingEndpointAckProtocol {
                    ingestor: ingestor.clone(),
                    endpoint: resolved.name.clone(),
                },
            ));
        }
        Ok(Self {
            endpoint: resolved.name.clone(),
            mode: EndpointRequestPlan::decide(ingestor, mode, quiesce)?,
        })
    }
}

/// A request policy already checked and converted at the decision boundary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum EndpointRequestPlan {
    NoAck,
    Ack {
        max: NonZeroUsize,
        timeout: Duration,
        retry_after: Option<Duration>,
    },
}

impl EndpointRequestPlan {
    fn buffer_acknowledgements(&self) -> Option<u64> {
        match self {
            Self::NoAck => None,
            Self::Ack { max, .. } => {
                Some(u64::try_from(max.get()).verified("a checked endpoint request limit fits u64"))
            }
        }
    }

    fn decide(
        ingestor: &IngestorName,
        mode: &EndpointIngestMode,
        quiesce: &IngestQuiesceMode,
    ) -> Result<Self, Report<EntrypointPlanError>> {
        match mode {
            EndpointIngestMode::NoAck => Ok(Self::NoAck),
            EndpointIngestMode::Ack { max, timeout } => {
                let invalid = EntrypointPlanError::InvalidEndpointDuration {
                    ingestor: ingestor.clone(),
                    clause: "ACK TIMEOUT",
                    value: timeout.clone(),
                };
                let timeout =
                    parse_duration_text(timeout).change_context_lazy(|| invalid.clone())?;
                if timeout.is_zero() || timeout > nervix_models::ClientDeadline::LONGEST {
                    return Err(Report::new(invalid));
                }
                let retry_after = match quiesce {
                    IngestQuiesceMode::Reject { retry_after } => {
                        Some(Self::retry_delay(ingestor, retry_after)?)
                    }
                    IngestQuiesceMode::EndpointBuffer {
                        response: nervix_models::EndpointPauseResponse::AfterResume,
                        ..
                    } => None,
                    _ => {
                        return Err(Report::new(
                            EntrypointPlanError::UnsupportedEndpointAckQuiesce {
                                ingestor: ingestor.clone(),
                                quiesce: quiesce.kind(),
                            },
                        ));
                    }
                };
                let max = NonZeroUsize::new(usize::from(max.get()))
                    .assured("a positive u16 fits every supported native usize");
                Ok(Self::Ack {
                    max,
                    timeout,
                    retry_after,
                })
            }
        }
    }

    fn retry_delay(
        ingestor: &IngestorName,
        written: &str,
    ) -> Result<Duration, Report<EntrypointPlanError>> {
        let invalid = || EntrypointPlanError::InvalidEndpointDuration {
            ingestor: ingestor.clone(),
            clause: "ON QUIESCE REJECT RETRY AFTER",
            value: written.to_string(),
        };
        let delay = parse_duration_text(written).change_context_lazy(invalid)?;
        if delay > nervix_models::ClientDeadline::LONGEST {
            return Err(Report::new(invalid()));
        }
        Ok(delay)
    }
}

/// Everything the host needs to start one ingestor: the ingestor itself and the plan of the input
/// it reads.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct IngestorStartPlan {
    pub(crate) ingestor: IngestorSpec,
    pub(crate) input: IngestorInputPlan,
    /// Whether this revision must retain the intake without opening its connector.
    pub(crate) suspended: bool,
}

/// The plan of what one ingestor reads. A transport's payloads are decoded by its codec; a client
/// ingestor's batches already carry its input schema, so it names none.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum IngestorInputPlan {
    Transport(TransportInputPlan),
    Client(ClientIngestorStartPlan),
}

/// A transport ingestor and the codec that decodes its payloads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TransportInputPlan {
    pub(crate) codec: CodecName,
    pub(crate) source: IngestorConnectorPlan,
}

/// A client ingestor: the schema every submitted batch matches, the policy its producers submit
/// under, and the contract they attach to.
#[derive(Debug, Clone)]
pub(crate) struct ClientIngestorStartPlan {
    pub(crate) schema_name: SchemaName,
    /// The declared fields in order, with their optionality and sensitivity, as producers are told
    /// them.
    pub(crate) fields: Vec<SchemaField>,
    pub(crate) schema: Arc<CompiledSchema>,
    pub(crate) policy: ClientProducerPolicy,
    pub(crate) contract: ClientEndpointContract,
}

impl ClientIngestorStartPlan {
    /// How many submitted batches may await their acknowledgement across every producer.
    pub(crate) fn window_size(&self) -> NonZeroUsize {
        let declared = match self.policy.window {
            AckWindow::Sequential => NonZeroU64::MIN,
            AckWindow::Parallel { max } => max,
        };
        NonZeroUsize::new(declared.get().arch_into())
            .assured("a non-zero declared window is still non-zero at this target's pointer width")
    }
}

/// Plans compare by what they decide; the compiled schema is derived from `fields`.
impl PartialEq for ClientIngestorStartPlan {
    fn eq(&self, other: &Self) -> bool {
        self.schema_name == other.schema_name
            && self.fields == other.fields
            && self.policy == other.policy
            && self.contract == other.contract
    }
}

/// The plan of one ingestor's connector entity, mapped to its concrete implementation by the
/// composition root.
/// The topic entity planned for Kafka execution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum KafkaIngestorStartPlan {
    Topic(KafkaTopicIngestorStartPlan),
}

/// The topic entity planned for Pulsar execution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PulsarIngestorStartPlan {
    Topic(PulsarTopicIngestorStartPlan),
}

/// The queue entity planned for RabbitMq execution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RabbitMqIngestorStartPlan {
    Queue(RabbitMqQueueIngestorStartPlan),
}

/// The pubsub entity planned for Redis execution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RedisIngestorStartPlan {
    PubSub(RedisPubSubIngestorStartPlan),
}

/// The topic entity planned for Mqtt execution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum MqttIngestorStartPlan {
    Topic(MqttTopicIngestorStartPlan),
}

/// The subject and stream entities planned for Nats execution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum NatsIngestorStartPlan {
    Subject(NatsSubjectIngestorStartPlan),
    Stream(NatsStreamIngestorStartPlan),
}

/// The pull entity planned for ZeroMq execution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ZeroMqIngestorStartPlan {
    Pull(ZeroMqPullIngestorStartPlan),
}

/// The queue entity planned for Sqs execution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SqsIngestorStartPlan {
    Queue(SqsQueueIngestorStartPlan),
}

/// The query entity planned for Prometheus execution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PrometheusIngestorStartPlan {
    Query(PrometheusQueryIngestorStartPlan),
}

/// The listener entity planned for Syslog execution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SyslogIngestorStartPlan {
    Listener(SyslogListenerIngestorStartPlan),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct HttpEndpointIngestorStartPlan(pub(crate) EndpointIntakeStartPlan);
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WebsocketsEndpointIngestorStartPlan(pub(crate) EndpointIntakeStartPlan);
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum HttpIngestorStartPlan {
    Request(HttpRequestIngestorStartPlan),
    Endpoint(HttpEndpointIngestorStartPlan),
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum WebsocketsIngestorStartPlan {
    Connection(WebsocketsConnectionIngestorStartPlan),
    Endpoint(WebsocketsEndpointIngestorStartPlan),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum IngestorConnectorPlan {
    Http(HttpIngestorStartPlan),
    Kafka(KafkaIngestorStartPlan),
    Pulsar(PulsarIngestorStartPlan),
    Mqtt(MqttIngestorStartPlan),
    Nats(NatsIngestorStartPlan),
    RabbitMq(RabbitMqIngestorStartPlan),
    Redis(RedisIngestorStartPlan),
    Prometheus(PrometheusIngestorStartPlan),
    ZeroMq(ZeroMqIngestorStartPlan),
    Sqs(SqsIngestorStartPlan),
    Websockets(WebsocketsIngestorStartPlan),
    Syslog(SyslogIngestorStartPlan),
}

impl IngestorConnectorPlan {
    /// The client settings a buffer declaration may refer to.
    pub(crate) fn buffer_client(&self) -> Option<&IngestorClientSpec> {
        Some(match self {
            Self::Http(HttpIngestorStartPlan::Request(plan)) => &plan.client,
            Self::Kafka(KafkaIngestorStartPlan::Topic(plan)) => &plan.client,
            Self::Pulsar(PulsarIngestorStartPlan::Topic(plan)) => &plan.client,
            Self::Mqtt(MqttIngestorStartPlan::Topic(plan)) => &plan.client,
            Self::Nats(NatsIngestorStartPlan::Subject(plan)) => &plan.client,
            Self::Nats(NatsIngestorStartPlan::Stream(plan)) => &plan.client,
            Self::RabbitMq(RabbitMqIngestorStartPlan::Queue(plan)) => &plan.client,
            Self::Redis(RedisIngestorStartPlan::PubSub(plan)) => &plan.client,
            Self::Prometheus(PrometheusIngestorStartPlan::Query(plan)) => &plan.client,
            Self::ZeroMq(ZeroMqIngestorStartPlan::Pull(plan)) => &plan.client,
            Self::Sqs(SqsIngestorStartPlan::Queue(plan)) => &plan.client,
            Self::Websockets(WebsocketsIngestorStartPlan::Connection(plan)) => &plan.client,
            Self::Syslog(SyslogIngestorStartPlan::Listener(plan)) => &plan.client,
            Self::Http(HttpIngestorStartPlan::Endpoint(_))
            | Self::Websockets(WebsocketsIngestorStartPlan::Endpoint(_)) => return None,
        })
    }

    /// How many unsettled deliveries the checked plan permits.
    pub(crate) fn buffer_acknowledgements(&self) -> Option<u64> {
        let broker = match self {
            Self::Kafka(KafkaIngestorStartPlan::Topic(plan)) => plan.acknowledgement.as_ref(),
            Self::Pulsar(PulsarIngestorStartPlan::Topic(plan)) => plan.acknowledgement.as_ref(),
            Self::Mqtt(MqttIngestorStartPlan::Topic(plan)) => plan.acknowledgement.as_ref(),
            Self::Nats(NatsIngestorStartPlan::Stream(plan)) => Some(&plan.acknowledgement),
            Self::Sqs(SqsIngestorStartPlan::Queue(plan)) => Some(&plan.acknowledgement),
            Self::RabbitMq(RabbitMqIngestorStartPlan::Queue(plan)) => {
                return plan.acknowledgement.as_ref().map(|mode| match mode {
                    BrokerAcknowledgement::Sequential { .. } => 1,
                    BrokerAcknowledgement::Parallel { max, .. } => u64::from(max.get()),
                });
            }
            Self::Http(HttpIngestorStartPlan::Endpoint(plan)) => {
                return plan.0.mode.buffer_acknowledgements();
            }
            Self::Websockets(WebsocketsIngestorStartPlan::Endpoint(plan)) => {
                return plan.0.mode.buffer_acknowledgements();
            }
            _ => return None,
        };
        broker.map(|mode| match mode {
            BrokerAcknowledgement::Sequential { .. } => 1,
            BrokerAcknowledgement::Parallel { max, .. } => max.get(),
        })
    }
}

impl IngestorStartPlan {
    pub(in crate::registry) fn for_unit(&self, unit: Unit, placement: &NodePlacement) -> Self {
        let mut plan = self.clone();
        plan.ingestor.unit = unit;
        if let IngestorInputPlan::Transport(transport) = &mut plan.input
            && let IngestorConnectorPlan::Kafka(KafkaIngestorStartPlan::Topic(source)) =
                &mut transport.source
            && let KafkaOffsetPlan::Domain(offsets) = &mut source.offsets
        {
            offsets.primary_node = placement
                .unit(unit)
                .and_then(|placed| placed.primary_node.clone());
        }
        plan
    }

    /// The endpoint whose requests this ingestor takes, for one that reads a server endpoint.
    pub(in crate::registry) fn endpoint(&self) -> Option<&EndpointName> {
        let IngestorInputPlan::Transport(input) = &self.input else {
            return None;
        };
        match &input.source {
            IngestorConnectorPlan::Http(HttpIngestorStartPlan::Endpoint(
                HttpEndpointIngestorStartPlan(intake),
            ))
            | IngestorConnectorPlan::Websockets(WebsocketsIngestorStartPlan::Endpoint(
                WebsocketsEndpointIngestorStartPlan(intake),
            )) => Some(&intake.endpoint),
            _ => None,
        }
    }

    /// Whether replacing this input retires external state that outlives its execution.
    /// Routes and codecs do not identify the MQTT session, so changing them alone retains it.
    /// A changed owned Pulsar ingestor needs a resolved subscription comparison at composition;
    /// an absent replacement removes the owned subscription after its ingestor tasks stop.
    pub(crate) fn requires_entity_retirement(&self, replacement: Option<&Self>) -> bool {
        let IngestorInputPlan::Transport(input) = &self.input else {
            return false;
        };
        match &input.source {
            IngestorConnectorPlan::Mqtt(MqttIngestorStartPlan::Topic(source)) => {
                if let Some(replacement) = replacement
                    && let IngestorInputPlan::Transport(input) = &replacement.input
                    && let IngestorConnectorPlan::Mqtt(MqttIngestorStartPlan::Topic(replacement)) =
                        &input.source
                {
                    return source != replacement;
                }
                true
            }
            IngestorConnectorPlan::Pulsar(PulsarIngestorStartPlan::Topic(source)) => {
                let owned = source.subscription.ownership.is_owned();
                if !owned {
                    return false;
                }
                if let Some(replacement) = replacement
                    && let IngestorInputPlan::Transport(input) = &replacement.input
                    && let IngestorConnectorPlan::Pulsar(PulsarIngestorStartPlan::Topic(
                        replacement,
                    )) = &input.source
                {
                    return source != replacement;
                }
                true
            }
            IngestorConnectorPlan::Http(HttpIngestorStartPlan::Endpoint(_))
            | IngestorConnectorPlan::Websockets(WebsocketsIngestorStartPlan::Endpoint(_)) => {
                replacement.is_none_or(|replacement| {
                    replacement.ingestor.declared_input.entity_kind()
                        != self.ingestor.declared_input.entity_kind()
                })
            }
            IngestorConnectorPlan::Http(HttpIngestorStartPlan::Request(_))
            | IngestorConnectorPlan::Kafka(KafkaIngestorStartPlan::Topic(_))
            | IngestorConnectorPlan::Nats(NatsIngestorStartPlan::Subject(_))
            | IngestorConnectorPlan::Nats(NatsIngestorStartPlan::Stream(_))
            | IngestorConnectorPlan::RabbitMq(RabbitMqIngestorStartPlan::Queue(_))
            | IngestorConnectorPlan::Redis(RedisIngestorStartPlan::PubSub(_))
            | IngestorConnectorPlan::Prometheus(PrometheusIngestorStartPlan::Query(_))
            | IngestorConnectorPlan::ZeroMq(ZeroMqIngestorStartPlan::Pull(_))
            | IngestorConnectorPlan::Sqs(SqsIngestorStartPlan::Queue(_))
            | IngestorConnectorPlan::Websockets(WebsocketsIngestorStartPlan::Connection(_))
            | IngestorConnectorPlan::Syslog(SyslogIngestorStartPlan::Listener(_)) => false,
        }
    }

    /// Decides the start plan of one scheduled ingestor from the node its input resolved to: the
    /// client or endpoint a transport reads through, or the schema a client ingestor's batches
    /// carry.
    pub(in crate::registry) fn decide(
        domain: &DomainName,
        placement: &NodePlacement,
        unit: Unit,
        ingestor: &CreateIngestor,
        source_model: &Model,
        routes: &EntrypointRouteContext<'_>,
    ) -> Result<Self, Report<EntrypointPlanError>> {
        let valid_units = match ingestor.input.instances() {
            None => placement.units.len() == 1 && placement.units.contains_key(&Unit::SINGLE),
            Some(nervix_models::IngestorInstances::Count(count)) => {
                u64::try_from(placement.units.len()).ok() == Some(count.get())
                    && (0..count.get()).all(|index| {
                        placement.units.contains_key(
                            &Unit::try_instance(index).assured(
                                "the validated allocation layout bounds the instance index",
                            ),
                        )
                    })
            }
            Some(nervix_models::IngestorInstances::PerTransportPartition) => {
                !placement.units.is_empty()
                    && placement.units.len() <= usize::from(u16::MAX)
                    && (0..placement.units.len()).all(|index| {
                        placement.units.contains_key(
                            &Unit::try_instance(
                                u64::try_from(index).assured("an allocated unit count fits u64"),
                            )
                            .assured("the validated allocation layout bounds the instance index"),
                        )
                    })
            }
        };
        if !valid_units || !placement.units.contains_key(&unit) {
            return Err(Report::new(EntrypointPlanError::InvalidUnitDeclaration {
                ingestor: ingestor.name.clone(),
            }));
        }
        let DecidedInput {
            plan: input,
            schema: input_schema,
        } = IngestorInputPlan::decide(
            domain,
            ingestor,
            source_model,
            placement,
            unit,
            routes.activation(),
        )?;
        let identifier = ModelName::from(&ingestor.name);
        let owner = EntrypointOwner::ingestor(&identifier);
        let input_arrow_schema = input_schema.arrow_schema();
        let routes = routes.plan_routes(
            &owner,
            ingestor.output_routes.outputs(),
            &input_arrow_schema,
        )?;
        let filter_where = match ingestor.filter_where.as_ref() {
            Some(filter) => Some(LoweredFilter::planned(
                &owner,
                filter,
                MessageErrorOperation::FilterWhere,
            )?),
            None => None,
        };
        let rate_limit = crate::registry::IngestorRateLimitPlan::decide(&ingestor.input)
            .change_context_lazy(|| EntrypointPlanError::InvalidRateLimit {
                ingestor: ingestor.name.clone(),
            })?;
        let mut error_arm_metadata_reads = ingestor.error_arms.fields_read(&FieldScope::Metadata);
        for output in ingestor.output_routes.outputs() {
            error_arm_metadata_reads.extend(output.error_arms.fields_read(&FieldScope::Metadata));
        }
        let ingestor = IngestorSpec {
            error_arm_metadata_reads,
            domain: domain.clone(),
            name: ingestor.name.clone(),
            unit,
            routes,
            timestamp_source: ingestor.timestamp_source.clone(),
            filter_where,
            rate_limit,
            declared_input: DeclaredIngestorInput {
                entity: ingestor.input.entity_kind(),
                quiesce: ingestor.input.quiesce().clone(),
                allowed_quiesce: nervix_models::IngestorEntityCapabilities::of(
                    ingestor.input.entity_kind(),
                )
                .quiesce
                .iter()
                .map(|declared| declared.kind)
                .filter(|kind| ingestor.input.supports_quiesce_kind(*kind))
                .collect(),
            },
        };
        Ok(Self {
            ingestor,
            input,
            suspended: false,
        })
    }
}

/// An ingestor's input plan together with the compiled schema its programs read.
struct DecidedInput {
    plan: IngestorInputPlan,
    schema: Arc<CompiledSchema>,
}

impl IngestorInputPlan {
    fn decide(
        domain: &DomainName,
        ingestor: &CreateIngestor,
        source_model: &Model,
        placement: &NodePlacement,
        unit: Unit,
        activation: &DomainActivationPlan,
    ) -> Result<DecidedInput, Report<EntrypointPlanError>> {
        match &ingestor.input {
            IngestorInput::Transport(transport) => {
                let Some(codec) = activation.codecs.get(&transport.codec) else {
                    return Err(Report::new(EntrypointPlanError::MissingCodec {
                        ingestor: ingestor.name.clone(),
                        codec: transport.codec.clone(),
                    }));
                };
                let source = IngestorConnectorPlan::decide(
                    &IngestorDelivery {
                        domain,
                        name: &ingestor.name,
                    },
                    &transport.source,
                    source_model,
                    placement,
                    unit,
                    activation,
                    codec,
                )?;
                Ok(DecidedInput {
                    plan: Self::Transport(TransportInputPlan {
                        codec: transport.codec.clone(),
                        source,
                    }),
                    schema: codec.schema.clone(),
                })
            }
            IngestorInput::Client(client) => {
                let plan =
                    ClientIngestorStartPlan::decide(ingestor, client, source_model, activation)?;
                let schema = plan.schema.clone();
                Ok(DecidedInput {
                    plan: Self::Client(plan),
                    schema,
                })
            }
        }
    }
}

impl ClientIngestorStartPlan {
    fn decide(
        ingestor: &CreateIngestor,
        client: &ClientProducerIngestor,
        source_model: &Model,
        activation: &DomainActivationPlan,
    ) -> Result<Self, Report<EntrypointPlanError>> {
        let Model::Schema(schema_model) = source_model else {
            return Err(Report::new(EntrypointPlanError::InputKindMismatch {
                ingestor: ingestor.name.clone(),
                resolved: source_model.kind(),
            }));
        };
        if schema_model.name != client.schema {
            return Err(Report::new(EntrypointPlanError::InputIdentityMismatch {
                ingestor: ingestor.name.clone(),
                expected: ModelName::from(&client.schema),
                resolved: ModelName::from(&schema_model.name),
            }));
        }
        let Some(schema) = activation.schemas.get(&client.schema) else {
            return Err(Report::new(EntrypointPlanError::MissingClientSchema {
                ingestor: ingestor.name.clone(),
                schema: client.schema.clone(),
            }));
        };
        let name = &ingestor.name;
        let mode = &client.mode;
        let policy = ClientProducerPolicy {
            window: mode.window,
            ack_timeout: Self::duration(name, "ACK TIMEOUT", &mode.ack_timeout)?,
            retry_backoff: Self::duration(
                name,
                "RETRY POLICY BACKOFF",
                &mode.retry_policy.backoff,
            )?,
            retry_max_backoff: Self::duration(
                name,
                "RETRY POLICY MAX",
                &mode.retry_policy.max_backoff,
            )?,
        };
        let contract = client_endpoint_contract(ingestor, schema_model, activation)?;
        Ok(Self {
            schema_name: client.schema.clone(),
            fields: schema_model.fields.clone(),
            schema: schema.clone(),
            policy,
            contract,
        })
    }
}

impl ClientIngestorStartPlan {
    /// One policy duration of a client ingestor. Validation admitted only positive durations, so a
    /// value that does not read as one here is a model the registry did not validate.
    fn duration(
        ingestor: &IngestorName,
        clause: &'static str,
        value: &str,
    ) -> Result<Duration, Report<EntrypointPlanError>> {
        let invalid = EntrypointPlanError::InvalidClientDuration {
            ingestor: ingestor.clone(),
            clause,
            value: value.to_string(),
        };
        let parsed = parse_duration_text(value).change_context_lazy(|| invalid.clone())?;
        if parsed.is_zero() {
            return Err(Report::new(invalid));
        }
        Ok(parsed)
    }
}

/// The identity of a client ingestor's endpoint contract: the ingestor as producers see it, its
/// input schema, and the parametrizations its routes construct. Flush cadence is left out, so
/// a change that only retunes flushing keeps every producer attached. Neither descriptive labels on
/// the ingestor and its schemas nor the memory the ingestor is planned with participate in the
/// endpoint contract.
/// Non-security BLAKE3: detects endpoint contract changes; authentication/admission are separate.
fn client_endpoint_contract(
    ingestor: &CreateIngestor,
    schema: &CreateSchema,
    activation: &DomainActivationPlan,
) -> Result<ClientEndpointContract, Report<EntrypointPlanError>> {
    let unrenderable = || EntrypointPlanError::UnrenderableClientContract {
        ingestor: ingestor.name.clone(),
    };
    let mut contract_ingestor = ingestor.clone();
    contract_ingestor.memory_request = None;
    for route in &mut contract_ingestor.output_routes.routes {
        route.flush_policy = Some(FlushPolicy::Immediate);
    }
    let mut hasher = blake3::Hasher::new();
    let mut add = |part: &str| {
        let length: u64 = part.len().arch_into();
        hasher.update(&length.to_le_bytes());
        hasher.update(part.as_bytes());
    };
    add(&contract_ingestor
        .configuration_to_canonical_plexus()
        .change_context_lazy(unrenderable)?);
    add(&schema
        .definition()
        .to_canonical_plexus()
        .change_context_lazy(unrenderable)?);
    for route in ingestor.output_routes.outputs() {
        add(route.relay.as_str());
        let parametrization = activation
            .relays
            .get(&route.relay)
            .map(|relay| &relay.parametrization);
        match parametrization {
            Some(
                ResolvedParametrization::Parametrized {
                    parametrizer,
                    schema,
                    ..
                }
                | ResolvedParametrization::AwaitingTopology {
                    parametrizer,
                    schema,
                },
            ) => {
                add(parametrizer.as_str());
                add(&schema
                    .to_canonical_plexus()
                    .change_context_lazy(unrenderable)?);
            }
            Some(ResolvedParametrization::Unparametrized) | None => add("UNPARAMETRIZED"),
        }
    }
    Ok(ClientEndpointContract::from_digest(
        *hasher.finalize().as_bytes(),
    ))
}

impl KafkaTopicIngestorStartPlan {
    fn decide(
        delivery: &IngestorDelivery<'_>,
        source: &KafkaTopicIngestor,
        client: &CreateClientKafka,
        primary: Option<&ClusterNodeName>,
        instances: NonZeroU64,
    ) -> Result<Self, Report<EntrypointPlanError>> {
        let offsets = KafkaOffsetPlan::decide(&source.offset_mode, primary);
        Ok(Self {
            committed_partitions: None,
            client: IngestorClientSpec::resolved(
                delivery.name,
                &source.client,
                &client.name,
                client.mount.as_ref(),
                &client.config,
            )?,
            topic: source.topic.clone(),
            offsets,
            instances,
            acknowledgement: delivery.broker(source.mode.acknowledgement())?,
        })
    }
}

impl PulsarTopicIngestorStartPlan {
    fn decide(
        delivery: &IngestorDelivery<'_>,
        source: &PulsarTopicIngestor,
        client: &CreateClientPulsar,
        instances: NonZeroU64,
    ) -> Result<Self, Report<EntrypointPlanError>> {
        Ok(Self {
            assignment: None,
            client: IngestorClientSpec::resolved(
                delivery.name,
                &source.client,
                &client.name,
                client.mount.as_ref(),
                &client.config,
            )?,
            topic: source.topic.clone(),
            subscription: source.subscription.clone(),
            instances,
            acknowledgement: delivery.broker(source.mode.acknowledgement())?,
        })
    }
}

impl MqttTopicIngestorStartPlan {
    fn decide(
        delivery: &IngestorDelivery<'_>,
        source: &MqttTopicIngestor,
        client: &CreateClientMqtt,
        instances: NonZeroU64,
    ) -> Result<Self, Report<EntrypointPlanError>> {
        Ok(Self {
            client: IngestorClientSpec::resolved(
                delivery.name,
                &source.client,
                &client.name,
                client.mount.as_ref(),
                &client.config,
            )?,
            topic: source.topic.clone(),
            instances,
            session: source.session,
            qos: source.qos,
            acknowledgement: delivery.broker(source.mode.acknowledgement())?,
        })
    }
}

impl NatsIngestorStartPlan {
    /// The declared NATS entity's plan, resolved through the NATS client `client`.
    fn decide(
        delivery: &IngestorDelivery<'_>,
        source: &NatsIngestor,
        client: &CreateClientNats,
        instance_count: NonZeroU64,
    ) -> Result<Self, Report<EntrypointPlanError>> {
        let name = delivery.name;
        match source {
            NatsIngestor::Subject(NatsSubjectIngestor {
                client: expected,
                subject,
                queue_group,
                ..
            }) => Ok(Self::Subject(NatsSubjectIngestorStartPlan {
                client: IngestorClientSpec::resolved(
                    name,
                    expected,
                    &client.name,
                    client.mount.as_ref(),
                    &client.config,
                )?,
                subject: subject.clone(),
                queue_group: queue_group.clone(),
                instances: instance_count,
            })),
            NatsIngestor::Stream(NatsStreamIngestor {
                client: expected,
                stream,
                consumer,
                mode,
                ..
            }) => Ok(Self::Stream(NatsStreamIngestorStartPlan {
                client: IngestorClientSpec::resolved(
                    name,
                    expected,
                    &client.name,
                    client.mount.as_ref(),
                    &client.config,
                )?,
                stream: stream.clone(),
                consumer: consumer.clone(),
                acknowledgement: delivery.confirmed(mode.acknowledgement())?,
            })),
        }
    }
}

impl WebsocketsConnectionIngestorStartPlan {
    /// The declared connection's plan, which carries the signaling protocol its client names as the
    /// domain's activation decided it.
    fn decide(
        name: &IngestorName,
        source: &WebsocketsConnectionIngestor,
        client: &CreateClientWebsockets,
        activation: &DomainActivationPlan,
    ) -> Result<Self, Report<EntrypointPlanError>> {
        let signaling_protocol = match &client.signaling_protocol {
            None => None,
            Some(protocol) => {
                let Some(planned) = activation.signaling_protocols.get(protocol) else {
                    return Err(Report::new(EntrypointPlanError::MissingSignalingProtocol {
                        ingestor: name.clone(),
                        protocol: protocol.clone(),
                    }));
                };
                Some(planned.clone())
            }
        };
        Ok(Self {
            headers: nervix_models::WebsocketsUpgradeHeaders::parse(&source.headers)
                .change_context(EntrypointPlanError::InvalidWebsocketsUpgradeHeaders {
                    ingestor: name.clone(),
                })?,
            client: IngestorClientSpec::resolved(
                name,
                &source.client,
                &client.name,
                client.mount.as_ref(),
                &client.config,
            )?,
            signaling_protocol,
        })
    }
}

impl IngestorConnectorPlan {
    /// The plan of `source`, whose payloads `codec` decodes.
    fn decide(
        delivery: &IngestorDelivery<'_>,
        source: &IngestorEntity,
        source_model: &Model,
        placement: &NodePlacement,
        unit: Unit,
        activation: &DomainActivationPlan,
        codec: &PlannedCodec,
    ) -> Result<Self, Report<EntrypointPlanError>> {
        let name = delivery.name;
        let instance_count = NonZeroU64::new(placement.units.len().arch_into())
            .assured("a scheduled ingestor has at least one unit");
        match (source, source_model) {
            (
                IngestorEntity::Http(HttpIngestor::Request(
                    polled @ HttpRequestIngestor {
                        client: expected,
                        method,
                        headers,
                        responses,
                        every,
                        ..
                    },
                )),
                Model::ClientHttp(resolved),
            ) => Ok(Self::Http(HttpIngestorStartPlan::Request(
                HttpRequestIngestorStartPlan {
                    client: IngestorClientSpec::resolved(
                        name,
                        expected,
                        &resolved.name,
                        resolved.mount.as_ref(),
                        &resolved.config,
                    )?,
                    method: method.clone(),
                    headers: headers.clone(),
                    response: nervix_models::HttpBodyReading::of(
                        polled.max_body_size_in_effect(),
                        responses,
                        codec.decodes_value_by_value(),
                    ),
                    responses: responses.clone(),
                    every: *every,
                },
            ))),
            (IngestorEntity::Kafka(KafkaIngestor::Topic(source)), Model::ClientKafka(resolved)) => {
                let primary = placement
                    .unit(unit)
                    .and_then(|placed| placed.primary_node.as_ref());
                KafkaTopicIngestorStartPlan::decide(
                    delivery,
                    source,
                    resolved,
                    primary,
                    instance_count,
                )
                .map(|plan| Self::Kafka(KafkaIngestorStartPlan::Topic(plan)))
            }
            (
                IngestorEntity::Pulsar(PulsarIngestor::Topic(source)),
                Model::ClientPulsar(resolved),
            ) => PulsarTopicIngestorStartPlan::decide(delivery, source, resolved, instance_count)
                .map(|plan| Self::Pulsar(PulsarIngestorStartPlan::Topic(plan))),
            (IngestorEntity::Mqtt(MqttIngestor::Topic(source)), Model::ClientMqtt(resolved)) => {
                MqttTopicIngestorStartPlan::decide(delivery, source, resolved, instance_count)
                    .map(|plan| Self::Mqtt(MqttIngestorStartPlan::Topic(plan)))
            }
            (IngestorEntity::Nats(source), Model::ClientNats(resolved)) => {
                NatsIngestorStartPlan::decide(delivery, source, resolved, instance_count)
                    .map(Self::Nats)
            }
            (
                IngestorEntity::RabbitMq(RabbitMqIngestor::Queue(RabbitMqQueueIngestor {
                    client: expected,
                    queue,
                    mode,
                    ..
                })),
                Model::ClientRabbitMq(resolved),
            ) => Ok(Self::RabbitMq(RabbitMqIngestorStartPlan::Queue(
                RabbitMqQueueIngestorStartPlan {
                    client: IngestorClientSpec::resolved(
                        name,
                        expected,
                        &resolved.name,
                        resolved.mount.as_ref(),
                        &resolved.config,
                    )?,
                    queue: queue.clone(),
                    instances: instance_count,
                    acknowledgement: delivery.broker(mode.acknowledgement())?,
                },
            ))),
            (
                IngestorEntity::Redis(RedisIngestor::PubSub(RedisPubSubIngestor {
                    client: expected,
                    subscription,
                    ..
                })),
                Model::ClientRedis(resolved),
            ) => Ok(Self::Redis(RedisIngestorStartPlan::PubSub(
                RedisPubSubIngestorStartPlan {
                    client: IngestorClientSpec::resolved(
                        name,
                        expected,
                        &resolved.name,
                        resolved.mount.as_ref(),
                        &resolved.config,
                    )?,
                    subscription: subscription.clone(),
                },
            ))),
            (
                IngestorEntity::Prometheus(PrometheusIngestor::Query(source)),
                Model::ClientPrometheus(resolved),
            ) => Ok(Self::Prometheus(PrometheusIngestorStartPlan::Query(
                PrometheusQueryIngestorStartPlan {
                    client: IngestorClientSpec::resolved(
                        name,
                        &source.client,
                        &resolved.name,
                        resolved.mount.as_ref(),
                        &resolved.config,
                    )?,
                    query: source.query.clone(),
                    max_body_size: source.max_body_size_in_effect(),
                    every: source.every,
                },
            ))),
            (
                IngestorEntity::ZeroMq(ZeroMqIngestor::Pull(ZeroMqPullIngestor {
                    client: expected,
                    ..
                })),
                Model::ClientZeroMq(resolved),
            ) => Ok(Self::ZeroMq(ZeroMqIngestorStartPlan::Pull(
                ZeroMqPullIngestorStartPlan {
                    client: IngestorClientSpec::resolved(
                        name,
                        expected,
                        &resolved.name,
                        resolved.mount.as_ref(),
                        &resolved.config,
                    )?,
                },
            ))),
            (
                IngestorEntity::Sqs(SqsIngestor::Queue(SqsQueueIngestor {
                    client: expected,
                    queue,
                    mode,
                    ..
                })),
                Model::ClientSqs(resolved),
            ) => Ok(Self::Sqs(SqsIngestorStartPlan::Queue(
                SqsQueueIngestorStartPlan {
                    client: IngestorClientSpec::resolved(
                        name,
                        expected,
                        &resolved.name,
                        resolved.mount.as_ref(),
                        &resolved.config,
                    )?,
                    queue: queue.clone(),
                    instances: instance_count,
                    acknowledgement: delivery.confirmed(mode.acknowledgement())?,
                },
            ))),
            (
                IngestorEntity::Http(HttpIngestor::Endpoint(HttpEndpointIngestor {
                    endpoint: expected,
                    mode,
                    quiesce,
                    ..
                })),
                Model::Endpoint(resolved),
            ) => {
                let intake =
                    EndpointIntakeStartPlan::decide(name, expected, resolved, mode, quiesce)?;
                Ok(Self::Http(HttpIngestorStartPlan::Endpoint(
                    HttpEndpointIngestorStartPlan(intake),
                )))
            }
            (
                IngestorEntity::Websockets(WebsocketsIngestor::Endpoint(
                    WebsocketsEndpointIngestor {
                        endpoint: expected,
                        mode,
                        quiesce,
                        ..
                    },
                )),
                Model::Endpoint(resolved),
            ) => {
                let intake =
                    EndpointIntakeStartPlan::decide(name, expected, resolved, mode, quiesce)?;
                Ok(Self::Websockets(WebsocketsIngestorStartPlan::Endpoint(
                    WebsocketsEndpointIngestorStartPlan(intake),
                )))
            }
            (
                IngestorEntity::Websockets(WebsocketsIngestor::Connection(source)),
                Model::ClientWebsockets(resolved),
            ) => Ok(Self::Websockets(WebsocketsIngestorStartPlan::Connection(
                WebsocketsConnectionIngestorStartPlan::decide(name, source, resolved, activation)?,
            ))),
            (
                IngestorEntity::Syslog(SyslogIngestor::Listener(SyslogListenerIngestor {
                    client: expected,
                    ..
                })),
                Model::ClientSyslog(resolved),
            ) => Ok(Self::Syslog(SyslogIngestorStartPlan::Listener(
                SyslogListenerIngestorStartPlan {
                    client: IngestorClientSpec::resolved(
                        name,
                        expected,
                        &resolved.name,
                        resolved.mount.as_ref(),
                        &resolved.config,
                    )?,
                },
            ))),
            _ => Err(Report::new(EntrypointPlanError::InputKindMismatch {
                ingestor: name.clone(),
                resolved: source_model.kind(),
            })),
        }
    }
}

#[cfg(test)]
mod tests {
    use nervix_connector::ParsedRetryPolicy;
    use nervix_models::{
        ClientPoolBounds, CreateClientHttp, CreateClientKafka, CreateClientMqtt, CreateClientNats,
        CreateClientPrometheus, CreateClientPulsar, CreateClientRabbitMq, CreateClientRedis,
        CreateClientSqs, CreateClientSyslog, CreateClientWebsockets, CreateClientZeroMq,
        CreateEndpoint, FlushPolicy, IngestorName, KafkaIngestMode, ModelKind, MqttIngestMode,
        MqttQos, MqttSession, NodeRef, NodeUnitRef, ProcessorOutputs, PrometheusQueryIngestor,
        PulsarIngestMode, PulsarSubscriptionOwnership, RabbitMqIngestMode, RouteParametrization,
        ScheduledDomain, SqsIngestMode,
    };
    use nonzero_ext::nonzero;
    use rstest::rstest;

    use super::*;
    use crate::registry::{
        EntrypointPlans,
        error::{ConnectorDeclarationIssue, ConnectorDurationSetting, RegistryError},
        test_fixtures::{
            codec, named, planned_entrypoints, relay, schema, signaling_protocol,
            unlowerable_predicate, unplaced_schedule, vhost, wire_schema, with_inherit_all,
        },
    };

    /// Pool bounds for the client fixtures, whose subject is the ingestor start plan rather than
    /// the declared capacity.
    fn pool_bounds() -> ClientPoolBounds {
        ClientPoolBounds::new(1, nonzero!(4u32)).assured("one does not exceed four")
    }

    fn ingestor_model(source: IngestorEntity) -> Model {
        Model::Ingestor(CreateIngestor {
            labels: Default::default(),
            memory_request: None,
            name: named("source"),
            output_routes: with_inherit_all(ProcessorOutputs::single(named("events")))
                .with_flush_policy(FlushPolicy::Immediate)
                .with_parametrization(RouteParametrization::Unparametrized),
            input: nervix_models::IngestorInput::Transport(nervix_models::TransportIngestorInput {
                source,
                codec: named("json"),
            }),
            timestamp_source: None,
            filter_where: None,
            error_arms: nervix_models::ErrorArms::NONE,
        })
    }

    /// The domain one ingestor reads from `source_model` in: its schema, codec, relay and the
    /// VHOST an endpoint ingestor publishes on.
    fn domain_models(source: IngestorEntity, source_model: Model) -> Vec<Model> {
        vec![
            schema("payload"),
            wire_schema("event_wire"),
            codec("json", "payload"),
            relay("events", "payload"),
            vhost("public", &["events.example.com"]),
            source_model,
            ingestor_model(source),
        ]
    }

    fn start_plan(plans: &EntrypointPlans) -> &IngestorStartPlan {
        plans
            .ingestors()
            .find(|plan| plan.ingestor.name == named::<IngestorName>("source"))
            .assured("the fixture schedules the ingestor named source")
    }

    /// The transport input of a fixture ingestor, which always reads a transport.
    fn transport_plan(plan: &IngestorStartPlan) -> &TransportInputPlan {
        let IngestorInputPlan::Transport(transport) = &plan.input else {
            panic!(
                "the fixture ingestor reads a transport, planned as {:?}",
                plan.input
            );
        };
        transport
    }

    fn cadence() -> nervix_models::DomainClockPeriod {
        "1s".parse()
            .assured("the fixture cadence is a positive duration")
    }

    fn retry_policy() -> nervix_models::RetryPolicy {
        nervix_models::RetryPolicy {
            backoff: "100ms".to_string(),
            max_backoff: "1s".to_string(),
        }
    }

    fn planned_retry_policy() -> ParsedRetryPolicy {
        ParsedRetryPolicy {
            backoff: Duration::from_millis(100),
            max_backoff: Duration::from_secs(1),
        }
    }

    /// The client every client-backed fixture resolves to.
    fn client() -> IngestorClientSpec {
        IngestorClientSpec {
            mount: None,
            config: Vec::new(),
        }
    }

    #[test]
    fn an_ingestor_plan_receives_only_its_block_and_shared_settings() {
        let key = |name: &str, value: &str| ClientConfigEntry {
            key: name.to_string(),
            value: value.to_string(),
        };
        let shared = key("bootstrap.servers", "127.0.0.1:9092");
        let consumer_setting = key("allow.auto.create.topics", "false");
        let config = ClientConfig {
            global: vec![shared.clone()],
            ingestor: Some(vec![consumer_setting.clone()]),
            emitter: Some(vec![key("compression.type", "gzip")]),
            ..ClientConfig::default()
        };
        let client = named("broker");
        let planned =
            IngestorClientSpec::resolved(&named("reader"), &client, &client, None, &config)
                .expect("the ingestor binds to the named client");
        assert_eq!(planned.config, [shared, consumer_setting]);
    }

    /// The subscription the Pulsar fixture reads, which its ingestor owns.
    fn pulsar_subscription() -> nervix_models::PulsarSubscription {
        nervix_models::PulsarSubscription {
            name: named("nervix"),
            ownership: PulsarSubscriptionOwnership::Ingestor {
                start_at: nervix_models::IngestStartPosition::Earliest,
            },
            kind: nervix_models::PulsarSubscriptionType::Shared,
        }
    }

    /// One ingestor statement, the model it resolves to, and the ingestor plan and header access they
    /// decide.
    struct IngestorCase {
        source: IngestorEntity,
        source_model: Model,
        plan: IngestorConnectorPlan,
        reads_headers: bool,
    }

    fn http_case() -> IngestorCase {
        IngestorCase {
            source: IngestorEntity::Http(HttpIngestor::Request(HttpRequestIngestor {
                client: named("upstream"),
                method: "GET".to_owned(),
                headers: Vec::new(),
                max_body_size: None,
                responses: nervix_models::HttpResponseRules::every_status(
                    nervix_models::HttpResponseOutcome::Retry,
                ),
                every: cadence(),
                mode: nervix_models::HttpRequestIngestMode::NoAck,
                quiesce: IngestQuiesceMode::Suspend,
            })),
            source_model: Model::ClientHttp(CreateClientHttp {
                labels: Default::default(),
                max_requests: None,
                name: named("upstream"),
                mount: None,
                config: Default::default(),
            }),
            plan: IngestorConnectorPlan::Http(HttpIngestorStartPlan::Request(
                HttpRequestIngestorStartPlan {
                    client: client(),
                    method: "GET".to_owned(),
                    headers: Vec::new(),
                    response: nervix_models::HttpBodyReading::Whole {
                        max_body_size: nervix_models::HTTP_DEFAULT_MAX_BODY_SIZE,
                    },
                    responses: nervix_models::HttpResponseRules::every_status(
                        nervix_models::HttpResponseOutcome::Retry,
                    ),
                    every: cadence(),
                },
            )),
            reads_headers: true,
        }
    }

    fn kafka_case() -> IngestorCase {
        IngestorCase {
            source: IngestorEntity::Kafka(KafkaIngestor::Topic(KafkaTopicIngestor {
                client: named("upstream"),
                topic: named("events"),
                offset_mode: KafkaOffsetMode::ConsumerGroup {
                    group: named("nervix"),
                    start_at: nervix_models::IngestStartPosition::Earliest,
                },
                instances: nervix_models::IngestorInstances::Count(nonzero!(1u64)),
                mode: KafkaIngestMode::NoAck,
                rate_limits: nervix_models::RateLimits::NONE,
                quiesce: IngestQuiesceMode::Suspend,
            })),
            source_model: Model::ClientKafka(CreateClientKafka {
                labels: Default::default(),
                name: named("upstream"),
                mount: None,
                config: Default::default(),
            }),
            plan: IngestorConnectorPlan::Kafka(KafkaIngestorStartPlan::Topic(
                KafkaTopicIngestorStartPlan {
                    committed_partitions: None,
                    client: client(),
                    topic: named("events"),
                    offsets: KafkaOffsetPlan::ConsumerGroup {
                        group: named("nervix"),
                        start_at: nervix_models::IngestStartPosition::Earliest,
                    },
                    instances: nonzero!(1u64),
                    acknowledgement: None,
                },
            )),
            reads_headers: true,
        }
    }

    fn pulsar_case() -> IngestorCase {
        IngestorCase {
            source: IngestorEntity::Pulsar(PulsarIngestor::Topic(PulsarTopicIngestor {
                client: named("upstream"),
                topic: named("events"),
                subscription: pulsar_subscription(),
                instances: nervix_models::IngestorInstances::Count(nonzero!(1u64)),
                mode: PulsarIngestMode::NoAck,
                rate_limits: nervix_models::RateLimits::NONE,
                quiesce: IngestQuiesceMode::Suspend,
            })),
            source_model: Model::ClientPulsar(CreateClientPulsar {
                labels: Default::default(),
                name: named("upstream"),
                mount: None,
                config: Default::default(),
            }),
            plan: IngestorConnectorPlan::Pulsar(PulsarIngestorStartPlan::Topic(
                PulsarTopicIngestorStartPlan {
                    client: client(),
                    topic: named("events"),
                    subscription: pulsar_subscription(),
                    assignment: None,
                    instances: nonzero!(1u64),
                    acknowledgement: None,
                },
            )),
            reads_headers: true,
        }
    }

    fn mqtt_case() -> IngestorCase {
        IngestorCase {
            source: IngestorEntity::Mqtt(MqttIngestor::Topic(MqttTopicIngestor {
                client: named("upstream"),
                topic: nervix_models::MqttTopicFilter::parse("events/#")
                    .expect("valid topic filter"),
                instances: nervix_models::IngestorInstances::Count(nonzero!(1u64)),
                session: MqttSession::Clean,
                qos: MqttQos::Qos0,
                mode: MqttIngestMode::NoAck,
                rate_limits: nervix_models::RateLimits::NONE,
                quiesce: IngestQuiesceMode::Drop,
            })),
            source_model: Model::ClientMqtt(CreateClientMqtt {
                labels: Default::default(),
                name: named("upstream"),
                mount: None,
                config: Default::default(),
            }),
            plan: IngestorConnectorPlan::Mqtt(MqttIngestorStartPlan::Topic(
                MqttTopicIngestorStartPlan {
                    client: client(),
                    topic: nervix_models::MqttTopicFilter::parse("events/#")
                        .expect("valid topic filter"),
                    instances: nonzero!(1u64),
                    session: MqttSession::Clean,
                    qos: MqttQos::Qos0,
                    acknowledgement: None,
                },
            )),
            reads_headers: true,
        }
    }

    fn nats_case() -> IngestorCase {
        IngestorCase {
            source: IngestorEntity::Nats(NatsIngestor::Subject(NatsSubjectIngestor {
                client: named("upstream"),
                subject: named("events"),
                queue_group: named("nervix"),
                instances: nervix_models::IngestorInstances::Count(nonzero!(1u64)),
                mode: nervix_models::NatsIngestMode::NoAck,
                rate_limits: nervix_models::RateLimits::NONE,
                quiesce: IngestQuiesceMode::Drop,
            })),
            source_model: Model::ClientNats(CreateClientNats {
                labels: Default::default(),
                name: named("upstream"),
                mount: None,
                config: Default::default(),
            }),
            plan: IngestorConnectorPlan::Nats(NatsIngestorStartPlan::Subject(
                NatsSubjectIngestorStartPlan {
                    client: client(),
                    subject: named("events"),
                    queue_group: named("nervix"),
                    instances: nonzero!(1u64),
                },
            )),
            reads_headers: true,
        }
    }

    fn rabbitmq_mode() -> RabbitMqIngestMode {
        RabbitMqIngestMode::AckSequential {
            timeout: "5s".to_string(),
            retry_policy: retry_policy(),
        }
    }

    fn rabbitmq_case() -> IngestorCase {
        IngestorCase {
            source: IngestorEntity::RabbitMq(RabbitMqIngestor::Queue(RabbitMqQueueIngestor {
                client: named("upstream"),
                queue: named("events"),
                instances: nervix_models::IngestorInstances::Count(nonzero!(1u64)),
                mode: rabbitmq_mode(),
                rate_limits: nervix_models::RateLimits::NONE,
                quiesce: IngestQuiesceMode::Suspend,
            })),
            source_model: Model::ClientRabbitMq(CreateClientRabbitMq {
                labels: Default::default(),
                name: named("upstream"),
                mount: None,
                config: Default::default(),
            }),
            plan: IngestorConnectorPlan::RabbitMq(RabbitMqIngestorStartPlan::Queue(
                RabbitMqQueueIngestorStartPlan {
                    client: client(),
                    queue: named("events"),
                    instances: nonzero!(1u64),
                    acknowledgement: Some(BrokerAcknowledgement::Sequential {
                        timeout: Duration::from_secs(5),
                        retry: planned_retry_policy(),
                    }),
                },
            )),
            reads_headers: true,
        }
    }

    fn redis_pubsub_case() -> IngestorCase {
        IngestorCase {
            source: IngestorEntity::Redis(RedisIngestor::PubSub(RedisPubSubIngestor {
                client: named("upstream"),
                subscription: nervix_models::RedisSubscriptionTarget::Channel(named("events")),
                mode: nervix_models::RedisPubSubIngestMode::NoAck,
                rate_limits: nervix_models::RateLimits::NONE,
                quiesce: IngestQuiesceMode::Drop,
            })),
            source_model: Model::ClientRedis(CreateClientRedis {
                labels: Default::default(),
                name: named("upstream"),
                pool: pool_bounds(),
                mount: None,
                config: Default::default(),
            }),
            plan: IngestorConnectorPlan::Redis(RedisIngestorStartPlan::PubSub(
                RedisPubSubIngestorStartPlan {
                    client: client(),
                    subscription: nervix_models::RedisSubscriptionTarget::Channel(named("events")),
                },
            )),
            reads_headers: false,
        }
    }

    fn prometheus_case() -> IngestorCase {
        IngestorCase {
            source: IngestorEntity::Prometheus(PrometheusIngestor::Query(
                PrometheusQueryIngestor {
                    client: named("upstream"),
                    query: "up".to_string(),
                    max_body_size: None,
                    every: cadence(),
                    mode: nervix_models::PrometheusIngestMode::NoAck,
                    quiesce: IngestQuiesceMode::Suspend,
                },
            )),
            source_model: Model::ClientPrometheus(CreateClientPrometheus {
                labels: Default::default(),
                name: named("upstream"),
                mount: None,
                config: Default::default(),
            }),
            plan: IngestorConnectorPlan::Prometheus(PrometheusIngestorStartPlan::Query(
                PrometheusQueryIngestorStartPlan {
                    client: client(),
                    query: "up".to_string(),
                    max_body_size: nervix_models::PROMETHEUS_DEFAULT_MAX_BODY_SIZE,
                    every: cadence(),
                },
            )),
            reads_headers: false,
        }
    }

    fn zeromq_case() -> IngestorCase {
        IngestorCase {
            source: IngestorEntity::ZeroMq(ZeroMqIngestor::Pull(ZeroMqPullIngestor {
                client: named("upstream"),
                mode: nervix_models::ZeroMqIngestMode::NoAck,
                rate_limits: nervix_models::RateLimits::NONE,
                quiesce: IngestQuiesceMode::Suspend,
            })),
            source_model: Model::ClientZeroMq(CreateClientZeroMq {
                labels: Default::default(),
                name: named("upstream"),
                mount: None,
                config: Default::default(),
            }),
            plan: IngestorConnectorPlan::ZeroMq(ZeroMqIngestorStartPlan::Pull(
                ZeroMqPullIngestorStartPlan { client: client() },
            )),
            reads_headers: false,
        }
    }

    fn sqs_mode() -> SqsIngestMode {
        SqsIngestMode::AckSequential {
            timeout: "5s".to_string(),
            retry_policy: retry_policy(),
        }
    }

    fn sqs_case() -> IngestorCase {
        IngestorCase {
            source: IngestorEntity::Sqs(SqsIngestor::Queue(SqsQueueIngestor {
                client: named("upstream"),
                queue: named("events"),
                instances: nervix_models::IngestorInstances::Count(nonzero!(1u64)),
                mode: sqs_mode(),
                rate_limits: nervix_models::RateLimits::NONE,
                quiesce: IngestQuiesceMode::Suspend,
            })),
            source_model: Model::ClientSqs(CreateClientSqs {
                labels: Default::default(),
                name: named("upstream"),
                mount: None,
                config: Default::default(),
            }),
            plan: IngestorConnectorPlan::Sqs(SqsIngestorStartPlan::Queue(
                SqsQueueIngestorStartPlan {
                    client: client(),
                    queue: named("events"),
                    instances: nonzero!(1u64),
                    acknowledgement: BrokerAcknowledgement::Sequential {
                        timeout: Duration::from_secs(5),
                        retry: planned_retry_policy(),
                    },
                },
            )),
            reads_headers: true,
        }
    }

    fn endpoint_case() -> IngestorCase {
        IngestorCase {
            source: IngestorEntity::Http(HttpIngestor::Endpoint(HttpEndpointIngestor {
                endpoint: named("upstream"),
                mode: nervix_models::EndpointIngestMode::NoAck,
                quiesce: IngestQuiesceMode::EndpointBuffer {
                    max_size: "1MiB".to_string(),
                    response: nervix_models::EndpointPauseResponse::Immediate,
                },
            })),
            source_model: Model::Endpoint(CreateEndpoint {
                labels: Default::default(),
                name: named("upstream"),
                on_vhost: named("public"),
                path: "/events".to_string(),
                kind: nervix_models::EndpointKind::Http,
            }),
            plan: IngestorConnectorPlan::Http(HttpIngestorStartPlan::Endpoint(
                HttpEndpointIngestorStartPlan(EndpointIntakeStartPlan {
                    endpoint: named("upstream"),
                    mode: EndpointRequestPlan::NoAck,
                }),
            )),
            reads_headers: true,
        }
    }

    fn websockets_case() -> IngestorCase {
        IngestorCase {
            source: IngestorEntity::Websockets(WebsocketsIngestor::Connection(
                WebsocketsConnectionIngestor {
                    client: named("upstream"),
                    headers: Vec::new(),
                    mode: nervix_models::WebsocketsIngestMode::NoAck,
                    rate_limits: nervix_models::RateLimits::NONE,
                    quiesce: IngestQuiesceMode::Drop,
                },
            )),
            source_model: Model::ClientWebsockets(CreateClientWebsockets {
                labels: Default::default(),
                name: named("upstream"),
                mount: None,
                signaling_protocol: None,
                config: Default::default(),
            }),
            plan: IngestorConnectorPlan::Websockets(WebsocketsIngestorStartPlan::Connection(
                WebsocketsConnectionIngestorStartPlan {
                    headers: nervix_models::WebsocketsUpgradeHeaders::default(),
                    client: client(),
                    signaling_protocol: None,
                },
            )),
            reads_headers: true,
        }
    }

    fn syslog_case() -> IngestorCase {
        IngestorCase {
            source: IngestorEntity::Syslog(SyslogIngestor::Listener(SyslogListenerIngestor {
                client: named("upstream"),
                mode: nervix_models::SyslogIngestMode::NoAck,
                rate_limits: nervix_models::RateLimits::NONE,
                quiesce: IngestQuiesceMode::Suspend,
            })),
            source_model: Model::ClientSyslog(CreateClientSyslog {
                labels: Default::default(),
                name: named("upstream"),
                mount: None,
                config: Default::default(),
            }),
            plan: IngestorConnectorPlan::Syslog(SyslogIngestorStartPlan::Listener(
                SyslogListenerIngestorStartPlan { client: client() },
            )),
            reads_headers: false,
        }
    }

    #[rstest]
    #[case::http(http_case())]
    #[case::kafka(kafka_case())]
    #[case::pulsar(pulsar_case())]
    #[case::mqtt(mqtt_case())]
    #[case::nats(nats_case())]
    #[case::rabbitmq(rabbitmq_case())]
    #[case::redis_pubsub(redis_pubsub_case())]
    #[case::prometheus(prometheus_case())]
    #[case::zeromq(zeromq_case())]
    #[case::sqs(sqs_case())]
    #[case::endpoint(endpoint_case())]
    #[case::websockets(websockets_case())]
    #[case::syslog(syslog_case())]
    fn decides_the_source_plan_of_each_source_kind(#[case] case: IngestorCase) {
        let IngestorCase {
            source,
            source_model,
            plan: expected_plan,
            reads_headers,
        } = case;
        let declared = source.clone();

        let plans = planned_entrypoints(domain_models(source, source_model))
            .assured("a matching source and ingestor produce a plan");
        let plan = start_plan(&plans);

        let transport = transport_plan(plan);
        assert_eq!(transport.source, expected_plan);
        assert_eq!(transport.codec, named("json"));
        assert_eq!(plan.ingestor.name, named("source"));
        assert_eq!(plan.ingestor.routes[0].relay, named("events"));
        assert_eq!(plan.ingestor.declared_input.entity_kind(), declared.kind());
        assert_eq!(plan.ingestor.reads_headers(), reads_headers);
        assert_eq!(
            plan.ingestor.declared_input.quiesce_mode(),
            declared.quiesce()
        );
    }

    /// A WebSockets connection whose client names the signaling protocol `handshake`.
    fn signaled_connection_models() -> Vec<Model> {
        let case = websockets_case();
        let client = Model::ClientWebsockets(CreateClientWebsockets {
            labels: Default::default(),
            name: named("upstream"),
            mount: None,
            signaling_protocol: Some(named("handshake")),
            config: Default::default(),
        });
        domain_models(case.source, client)
    }

    #[test]
    fn a_websockets_connection_plans_the_handshake_its_client_names() {
        let declared = signaling_protocol(
            nervix_models::SignalingWireFormat::Json,
            &["{op: \"subscribe\"}"],
            &[".ready"],
            &[".error"],
        );
        let mut models = signaled_connection_models();
        models.push(Model::SignalingProtocol(declared.clone()));

        let plans = planned_entrypoints(models).assured("the client names a declared protocol");

        let IngestorConnectorPlan::Websockets(WebsocketsIngestorStartPlan::Connection(plan)) =
            &transport_plan(start_plan(&plans)).source
        else {
            panic!("a WebSockets connection plans its own entity");
        };
        let planned = PlannedSignalingProtocol::decide(&declared)
            .assured("the declared handshake is a decision");
        assert_eq!(plan.signaling_protocol, Some(Arc::new(planned)));
    }

    #[test]
    fn a_websockets_connection_is_not_planned_without_the_protocol_its_client_names() {
        let error = planned_entrypoints(signaled_connection_models())
            .expect_err("the client's signaling protocol must be part of the domain");

        assert_eq!(
            error.current_context(),
            &EntrypointPlanError::MissingSignalingProtocol {
                ingestor: named("source"),
                protocol: named("handshake"),
            }
        );
    }

    #[test]
    fn endpoint_ack_plan_converts_its_declared_window_and_durations_once() {
        for max in [1, 8, u16::MAX] {
            let mode = EndpointIngestMode::Ack {
                max: std::num::NonZeroU16::new(max).assured("the declared boundaries are positive"),
                timeout: "250ms".to_owned(),
            };
            let plan = EndpointRequestPlan::decide(
                &named("source"),
                &mode,
                &IngestQuiesceMode::Reject {
                    retry_after: "1500ms".to_owned(),
                },
            )
            .assured("a bounded acknowledged endpoint has a request plan");
            assert_eq!(
                plan,
                EndpointRequestPlan::Ack {
                    max: NonZeroUsize::new(usize::from(max)).assured("a positive u16 fits usize"),
                    timeout: Duration::from_millis(250),
                    retry_after: Some(Duration::from_millis(1500)),
                }
            );
        }
    }

    #[rstest]
    #[case("0s")]
    #[case("not-a-duration")]
    #[case("1000000years")]
    fn endpoint_ack_plan_refuses_an_unusable_deadline(#[case] timeout: &str) {
        let mode = EndpointIngestMode::Ack {
            max: nonzero!(8u16),
            timeout: timeout.to_owned(),
        };
        let error = EndpointRequestPlan::decide(
            &named("source"),
            &mode,
            &IngestQuiesceMode::Reject {
                retry_after: "1s".to_owned(),
            },
        )
        .expect_err("the deadline must be positive and representable by the physical timer");
        assert!(
            matches!(error.current_context(), EntrypointPlanError::InvalidEndpointDuration {
            ingestor, clause: "ACK TIMEOUT", ..
        } if ingestor == &named::<IngestorName>("source"))
        );
    }

    #[test]
    fn endpoint_ack_plan_refuses_quiesce_buffering_at_the_model_boundary() {
        let mode = EndpointIngestMode::Ack {
            max: nonzero!(8u16),
            timeout: "5s".to_owned(),
        };
        let error = EndpointRequestPlan::decide(
            &named("source"),
            &mode,
            &IngestQuiesceMode::EndpointBuffer {
                max_size: "1MiB".to_owned(),
                response: nervix_models::EndpointPauseResponse::Immediate,
            },
        )
        .expect_err("request acknowledgement requires sender-owned retries");
        assert!(matches!(
            error.current_context(),
            EntrypointPlanError::UnsupportedEndpointAckQuiesce { .. }
        ));
    }

    #[test]
    fn an_acknowledged_websocket_endpoint_requires_its_declared_wire_protocol() {
        let source =
            IngestorEntity::Websockets(WebsocketsIngestor::Endpoint(WebsocketsEndpointIngestor {
                endpoint: named("upstream"),
                mode: EndpointIngestMode::Ack {
                    max: nonzero!(8u16),
                    timeout: "5s".to_owned(),
                },
                quiesce: IngestQuiesceMode::Reject {
                    retry_after: "1s".to_owned(),
                },
            }));
        let endpoint = Model::Endpoint(CreateEndpoint {
            labels: Default::default(),
            name: named("upstream"),
            on_vhost: named("public"),
            path: "/events".to_owned(),
            kind: nervix_models::EndpointKind::Websockets {
                signaling_protocol: None,
            },
        });
        let error = planned_entrypoints(domain_models(source, endpoint))
            .expect_err("there is no implicit wire protocol for acknowledged frames");
        assert!(error.contains::<EntrypointPlanError>());
        assert!(format!("{error:#}").contains("requires a signaling protocol"));
    }

    #[test]
    fn inherited_intake_suspension_belongs_to_its_decided_revision() {
        let case = kafka_case();
        let ScheduledDomain {
            schedule,
            placement,
        } = unplaced_schedule(domain_models(case.source, case.source_model));
        let domain = named::<DomainName>("sales");
        let activation =
            crate::registry::DomainActivationPlan::from_scheduled_nodes(&domain, &schedule.nodes)
                .assured("the fixture surfaces resolve");
        let mut topology = nervix_models::PartitionTopology::default();
        topology.suspended.insert(named("source"));
        let waiting = EntrypointPlans::from_scheduled_nodes(
            &domain,
            &schedule.nodes,
            &placement,
            &activation,
            &topology,
            &std::collections::BTreeMap::new(),
        )
        .assured("a waiting intake retains its decided input");
        topology.suspended.clear();
        let ready = EntrypointPlans::from_scheduled_nodes(
            &domain,
            &schedule.nodes,
            &placement,
            &activation,
            &topology,
            &std::collections::BTreeMap::new(),
        )
        .assured("a coherent topology releases intake in its next revision");
        assert!(start_plan(&waiting).suspended);
        assert!(!start_plan(&ready).suspended);
        assert_eq!(start_plan(&waiting).input, start_plan(&ready).input);
        assert_eq!(start_plan(&waiting).ingestor, start_plan(&ready).ingestor);
    }

    #[test]
    fn plans_kafka_domain_offsets_for_the_scheduled_primary() {
        let source = IngestorEntity::Kafka(KafkaIngestor::Topic(KafkaTopicIngestor {
            client: named("upstream"),
            topic: named("events"),
            offset_mode: KafkaOffsetMode::Domain,
            instances: nervix_models::IngestorInstances::Count(nonzero!(2u64)),
            mode: KafkaIngestMode::NoAck,
            rate_limits: nervix_models::RateLimits::NONE,
            quiesce: IngestQuiesceMode::Suspend,
        }));
        let domain = named::<DomainName>("sales");
        let ScheduledDomain {
            schedule,
            mut placement,
        } = unplaced_schedule(domain_models(source, kafka_case().source_model));
        let ingestor = NodeRef::new(
            nervix_models::ModelKind::Ingestor,
            named::<ModelName>("source"),
        );
        placement
            .unit_mut(&NodeUnitRef::new(ingestor, Unit::FIRST_INSTANCE))
            .assured("the first declared instance exists")
            .primary_node = Some(named("node-a"));
        let activation =
            crate::registry::DomainActivationPlan::from_scheduled_nodes(&domain, &schedule.nodes)
                .assured("the fixture surfaces resolve");
        let plans = EntrypointPlans::from_scheduled_nodes(
            &domain,
            &schedule.nodes,
            &placement,
            &activation,
            &nervix_models::PartitionTopology::default(),
            &std::collections::BTreeMap::new(),
        )
        .assured("a domain-offset Kafka ingestor produces a plan");
        let plan = start_plan(&plans);

        let domain_offsets = KafkaOffsetPlan::Domain(KafkaDomainOffsetPlacement {
            primary_node: Some(named("node-a")),
        });
        assert!(matches!(
            &transport_plan(plan).source,
            IngestorConnectorPlan::Kafka(KafkaIngestorStartPlan::Topic(source)) if source.offsets == domain_offsets
        ));
    }

    #[test]
    fn retirement_follows_the_mqtt_input_and_preserves_codec_only_changes() {
        let case = mqtt_case();
        let plans = planned_entrypoints(domain_models(case.source, case.source_model))
            .assured("a matching source and ingestor produce a plan");
        let previous = start_plan(&plans);
        assert!(previous.requires_entity_retirement(None));
        assert!(!previous.requires_entity_retirement(Some(previous)));

        let mut input = transport_plan(previous).clone();
        input.codec = named("alternate_json");
        let mut replacement = previous.clone();
        replacement.input = IngestorInputPlan::Transport(input.clone());
        assert!(!previous.requires_entity_retirement(Some(&replacement)));

        let IngestorConnectorPlan::Mqtt(MqttIngestorStartPlan::Topic(source)) = &mut input.source
        else {
            panic!("the MQTT fixture produces a typed MQTT source");
        };
        source.topic = nervix_models::MqttTopicFilter::parse("replacement/#")
            .assured("the replacement topic filter is valid");
        replacement.input = IngestorInputPlan::Transport(input.clone());
        assert!(previous.requires_entity_retirement(Some(&replacement)));

        input.source = http_case().plan;
        replacement.input = IngestorInputPlan::Transport(input);
        assert!(previous.requires_entity_retirement(Some(&replacement)));
        assert!(!replacement.requires_entity_retirement(None));
    }

    #[test]
    fn retirement_checks_changed_owned_pulsar_inputs_and_keeps_unchanged_inputs() {
        let case = pulsar_case();
        let plans = planned_entrypoints(domain_models(case.source, case.source_model))
            .assured("a matching source and ingestor produce a plan");
        let owned = start_plan(&plans);
        assert!(owned.requires_entity_retirement(None));
        assert!(!owned.requires_entity_retirement(Some(owned)));

        // Codec and route changes do not change the ingestor that reads the subscription.
        let mut replacement = owned.clone();
        let mut input = transport_plan(owned).clone();
        input.codec = named("alternate_json");
        replacement.input = IngestorInputPlan::Transport(input);
        assert!(!owned.requires_entity_retirement(Some(&replacement)));

        let mut input = transport_plan(owned).clone();
        let IngestorConnectorPlan::Pulsar(PulsarIngestorStartPlan::Topic(source)) =
            &mut input.source
        else {
            panic!("the Pulsar fixture produces a typed Pulsar source");
        };
        source.subscription.ownership = PulsarSubscriptionOwnership::Ingestor {
            start_at: nervix_models::IngestStartPosition::Latest,
        };
        let mut latest = owned.clone();
        latest.input = IngestorInputPlan::Transport(input);
        assert!(latest.requires_entity_retirement(None));
        assert!(!latest.requires_entity_retirement(Some(&latest)));

        // Changed ingestors require the composition root to compare their resolved subscriptions.
        let mut input = transport_plan(owned).clone();
        let IngestorConnectorPlan::Pulsar(PulsarIngestorStartPlan::Topic(source)) =
            &mut input.source
        else {
            panic!("the Pulsar fixture produces a typed Pulsar source");
        };
        source.subscription.name = named("replacement");
        let mut replacement = owned.clone();
        replacement.input = IngestorInputPlan::Transport(input.clone());
        assert!(owned.requires_entity_retirement(Some(&replacement)));
        input.source = http_case().plan;
        replacement.input = IngestorInputPlan::Transport(input);
        assert!(owned.requires_entity_retirement(Some(&replacement)));

        // A provisioned subscription is the operator's, so even a drop keeps it.
        let mut provisioned = owned.clone();
        let mut input = transport_plan(owned).clone();
        let IngestorConnectorPlan::Pulsar(PulsarIngestorStartPlan::Topic(source)) =
            &mut input.source
        else {
            panic!("the Pulsar fixture produces a typed Pulsar source");
        };
        source.subscription.ownership = PulsarSubscriptionOwnership::Provisioned;
        provisioned.input = IngestorInputPlan::Transport(input);
        assert!(!provisioned.requires_entity_retirement(None));
    }

    #[test]
    fn answers_quiesce_support_from_the_source_vocabulary() {
        let case = mqtt_case();
        let plans = planned_entrypoints(domain_models(case.source, case.source_model))
            .assured("a matching source and ingestor produce a plan");
        let plan = start_plan(&plans);

        // A clean, at-most-once MQTT session has nothing the broker would hold for it, so the
        // vocabulary declares that it cannot suspend while it may still drop.
        assert!(
            !plan
                .ingestor
                .declared_input
                .supports_quiesce(&IngestQuiesceMode::Suspend)
        );
        assert!(
            plan.ingestor
                .declared_input
                .supports_quiesce(&IngestQuiesceMode::Drop)
        );
    }

    #[rstest::rstest]
    #[case::client(
        http_case(),
        Model::ClientHttp(CreateClientHttp { labels: Default::default(),
            max_requests: None,
            name: named("different"),
            mount: None,
            config: Default::default(),
        })
    )]
    #[case::endpoint(
        endpoint_case(),
        Model::Endpoint(CreateEndpoint { labels: Default::default(),
            name: named("different"),
            on_vhost: named("public"),
            path: "/events".to_string(),
            kind: nervix_models::EndpointKind::Http,
        })
    )]
    fn rejects_a_resolved_source_with_the_wrong_identity(
        #[case] case: IngestorCase,
        #[case] different: Model,
    ) {
        let ScheduledDomain { schedule, .. } = unplaced_schedule(domain_models(
            case.source.clone(),
            case.source_model.clone(),
        ));
        let activation =
            DomainActivationPlan::from_scheduled_nodes(&schedule.domain, &schedule.nodes)
                .expect("the fixture surfaces resolve");
        let codec = activation
            .codecs
            .get(&named::<nervix_models::CodecName>("json"))
            .expect("the fixture domain declares the codec its ingestor decodes with");
        let error = IngestorConnectorPlan::decide(
            &IngestorDelivery {
                domain: &named("validation"),
                name: &named("source"),
            },
            &case.source,
            &different,
            &nervix_models::NodeSchedule::new(
                ingestor_model(case.source.clone()),
                nervix_models::SchemaFingerprint::from_digest([1; 32]),
            )
            .placement,
            Unit::SINGLE,
            &activation,
            codec,
        )
        .expect_err("a differently named source must not be planned");

        assert_eq!(
            error.current_context(),
            &EntrypointPlanError::InputIdentityMismatch {
                ingestor: named("source"),
                expected: named("upstream"),
                resolved: named("different"),
            }
        );
    }

    /// A client ingestor reading batches of `payload` into `events`, under the policy durations
    /// its statement declares.
    fn client_ingestor_model(ack_timeout: &str, backoff: &str, max_backoff: &str) -> Model {
        Model::Ingestor(CreateIngestor {
            labels: Default::default(),
            memory_request: None,
            name: named("source"),
            output_routes: with_inherit_all(ProcessorOutputs::single(named("events")))
                .with_flush_policy(FlushPolicy::Immediate)
                .with_parametrization(RouteParametrization::Unparametrized),
            input: nervix_models::IngestorInput::Client(nervix_models::ClientProducerIngestor {
                schema: named("payload"),
                mode: nervix_models::ClientIngestMode {
                    window: AckWindow::Parallel {
                        max: nonzero!(4u64),
                    },
                    ack_timeout: ack_timeout.to_string(),
                    retry_policy: nervix_models::RetryPolicy {
                        backoff: backoff.to_string(),
                        max_backoff: max_backoff.to_string(),
                    },
                },
                rate_limits: nervix_models::RateLimits::NONE,
            }),
            timestamp_source: None,
            filter_where: None,
            error_arms: nervix_models::ErrorArms::NONE,
        })
    }

    /// The client input of a fixture ingestor that reads client batches.
    fn client_plan(plan: &IngestorStartPlan) -> &ClientIngestorStartPlan {
        let IngestorInputPlan::Client(client) = &plan.input else {
            panic!(
                "the fixture ingestor reads client batches, planned as {:?}",
                plan.input
            );
        };
        client
    }

    #[test]
    fn plans_a_client_ingestor_with_its_schema_policy_and_window() {
        let models = vec![
            schema("payload"),
            relay("events", "payload"),
            client_ingestor_model("30s", "100ms", "1s"),
        ];

        let plans = planned_entrypoints(models).assured("a validated client ingestor plans");
        let plan = client_plan(start_plan(&plans));

        assert_eq!(plan.schema_name, named("payload"));
        assert_eq!(
            plan.policy,
            ClientProducerPolicy {
                window: AckWindow::Parallel {
                    max: nonzero!(4u64),
                },
                ack_timeout: Duration::from_secs(30),
                retry_backoff: Duration::from_millis(100),
                retry_max_backoff: Duration::from_secs(1),
            }
        );
        assert_eq!(plan.window_size().get(), 4);
        assert_eq!(plan, &plan.clone(), "plans compare by what they decide");
    }

    #[test]
    fn client_endpoint_contract_ignores_labels_and_flush_edits_but_tracks_input_policy() {
        let mut models = vec![
            schema("payload"),
            relay("events", "payload"),
            client_ingestor_model("30s", "100ms", "1s"),
        ];
        let baseline = planned_entrypoints(models.clone()).assured("the fixture plans");
        let contract = client_plan(start_plan(&baseline)).contract;
        for value in ["Platform", "Operations"] {
            for model in &mut models {
                *model.labels_mut() = serde_json::from_value(serde_json::json!({"owner": value}))
                    .assured("the fixture has one valid label");
            }
            let Model::Ingestor(ingestor) = &mut models[2] else {
                unreachable!("the third fixture Model is the client ingestor");
            };
            for route in &mut ingestor.output_routes.routes {
                route.flush_policy = Some(FlushPolicy::Each {
                    interval: "10ms".to_owned(),
                    max_batch_size: "1MiB".to_owned(),
                });
            }
            let changed = planned_entrypoints(models.clone()).assured("the edited fixture plans");
            assert_eq!(client_plan(start_plan(&changed)).contract, contract);
        }
        let Model::Ingestor(ingestor) = &mut models[2] else {
            unreachable!("the third fixture Model is the client ingestor");
        };
        let nervix_models::IngestorInput::Client(input) = &mut ingestor.input else {
            unreachable!("the fixture ingestor accepts client batches");
        };
        input.mode.ack_timeout = "31s".to_owned();
        let changed = planned_entrypoints(models).assured("the input policy edit plans");
        assert_ne!(client_plan(start_plan(&changed)).contract, contract);
    }

    #[rstest]
    #[case::unparsable_timeout("soon", "100ms", "1s", "ACK TIMEOUT", "soon")]
    #[case::too_long_timeout(
        "18446744073709551615s 1000000000ns",
        "100ms",
        "1s",
        "ACK TIMEOUT",
        "18446744073709551615s 1000000000ns"
    )]
    #[case::zero_timeout("0s", "100ms", "1s", "ACK TIMEOUT", "0s")]
    #[case::zero_backoff("30s", "0ms", "1s", "RETRY POLICY BACKOFF", "0ms")]
    #[case::unparsable_maximum("30s", "100ms", "later", "RETRY POLICY MAX", "later")]
    fn rejects_a_client_policy_duration_that_is_not_positive(
        #[case] ack_timeout: &str,
        #[case] backoff: &str,
        #[case] max_backoff: &str,
        #[case] clause: &'static str,
        #[case] value: &str,
    ) {
        let models = vec![
            schema("payload"),
            relay("events", "payload"),
            client_ingestor_model(ack_timeout, backoff, max_backoff),
        ];

        let error = planned_entrypoints(models).expect_err("the registry admits no such duration");

        assert_eq!(
            error.current_context(),
            &EntrypointPlanError::InvalidClientDuration {
                ingestor: named("source"),
                clause,
                value: value.to_string(),
            }
        );
    }

    #[test]
    fn rejects_an_invalid_mqtt_ack_timeout_while_planning() {
        let IngestorCase {
            mut source,
            source_model,
            ..
        } = mqtt_case();
        let IngestorEntity::Mqtt(MqttIngestor::Topic(topic)) = &mut source else {
            unreachable!("the fixture declares an MQTT topic");
        };
        topic.session = MqttSession::Persistent;
        topic.qos = MqttQos::Qos1;
        topic.mode = MqttIngestMode::AckSequential {
            timeout: "oops".to_string(),
            retry_policy: nervix_models::RetryPolicy {
                backoff: "100ms".to_string(),
                max_backoff: "200ms".to_string(),
            },
        };

        let error = planned_entrypoints(domain_models(source, source_model))
            .expect_err("an unreadable acknowledgement timeout cannot become an execution plan");
        let ingestor = named::<IngestorName>("source");
        assert_eq!(
            error.current_context(),
            &EntrypointPlanError::InvalidTransportDelivery {
                ingestor: ingestor.clone(),
            }
        );
        assert!(matches!(
            error.downcast_ref::<RegistryError>(),
            Some(RegistryError::InvalidConnectorDeclaration {
                node,
                issue: ConnectorDeclarationIssue::InvalidDuration {
                    setting: ConnectorDurationSetting::AckTimeout,
                    value,
                },
                ..
            }) if node == &NodeRef::new(ModelKind::Ingestor, ModelName::from(&ingestor))
                && value == "oops"
        ));
        assert!(error.contains::<nervix_models::DurationTextError>());
    }

    #[test]
    fn rejects_a_resolved_source_of_another_kind() {
        let mut models = domain_models(http_case().source, http_case().source_model);
        // The HTTP ingestor names the client `upstream`; schedule a Kafka client under that name.
        models.retain(|model| !matches!(model, Model::ClientHttp(_)));
        models.push(kafka_case().source_model);

        let error =
            planned_entrypoints(models).expect_err("a Kafka client cannot serve an HTTP source");

        assert_eq!(
            error.current_context(),
            &EntrypointPlanError::InputKindMismatch {
                ingestor: named("source"),
                resolved: nervix_models::ModelKind::Client,
            }
        );
    }

    #[test]
    fn rejects_an_ingestor_whose_source_is_not_scheduled() {
        let mut models = domain_models(http_case().source, http_case().source_model);
        models.retain(|model| !matches!(model, Model::ClientHttp(_)));

        let error = planned_entrypoints(models).expect_err("the source is required");

        assert_eq!(
            error.current_context(),
            &EntrypointPlanError::MissingReference {
                ingestor: named("source"),
                kind: nervix_models::ModelKind::Client,
                reference: named("upstream"),
            }
        );
    }

    #[test]
    fn rejects_a_node_filter_that_does_not_lower() {
        let mut models = domain_models(http_case().source, http_case().source_model);
        for model in &mut models {
            if let Model::Ingestor(ingestor) = model {
                ingestor.filter_where = Some(unlowerable_predicate());
            }
        }

        let error = planned_entrypoints(models).expect_err("the filter does not lower");

        assert_eq!(
            error.current_context(),
            &EntrypointPlanError::InvalidFilter {
                kind: nervix_models::ModelKind::Ingestor,
                node: named("source"),
                operation: MessageErrorOperation::FilterWhere,
            }
        );
    }

    #[test]
    fn rejects_an_ingestor_whose_codec_is_not_scheduled() {
        let mut models = domain_models(http_case().source, http_case().source_model);
        models.retain(|model| !matches!(model, Model::Codec(_)));

        let error = planned_entrypoints(models).expect_err("the codec is required");

        assert_eq!(
            error.current_context(),
            &EntrypointPlanError::MissingCodec {
                ingestor: named("source"),
                codec: named("json"),
            }
        );
    }
}
