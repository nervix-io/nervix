//! The ingestor composition root, and the one start path every ingestor takes.
//!
//! Layer: data plane.
//!
//! - **Owns.** Starting an ingestor: preparing its quiescence, refusing a second start, compiling
//!   its dependencies, and handing its input plan to the composition path that opens its connector.
//! - **Depends on.** Ingestor start plans, the composition path and the host ingestor launcher.
//! - **Must not know.** Plexus parsing, registry validation, or placement computation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "ingestor installation and intake withdrawal bind one exact connector lifetime"
    )
)]

use super::{
    client_ingestor::ClientProducerConnectorPlan, ingestor_start::RetiringIngestorInput, *,
};

mod client;
mod composition;
#[cfg(test)]
mod composition_fixture;
#[cfg(all(test, feature = "shuttle"))]
mod composition_shuttle_tests;
#[cfg(test)]
mod composition_tests;
pub(in crate::runtime) mod connector;
mod connector_host;
mod domain_offsets;
pub(in crate::runtime) mod endpoint;
#[cfg(all(test, feature = "shuttle"))]
mod enforced_stop_shuttle_tests;
pub(in crate::runtime) mod http;
#[cfg(all(test, feature = "shuttle"))]
mod intake_drain_shuttle_tests;
pub(in crate::runtime) mod kafka;
#[cfg(all(test, feature = "shuttle"))]
mod kept_payload_shuttle_tests;
#[cfg(test)]
mod kept_payload_tests;
pub(in crate::runtime) mod mqtt;
pub(in crate::runtime) mod nats;
pub(in crate::runtime) mod prometheus;
pub(in crate::runtime) mod pulsar;
pub(in crate::runtime) mod rabbitmq;
pub(in crate::runtime) mod redis;
pub(in crate::runtime) mod sqs;
pub(in crate::runtime) mod syslog;
pub(in crate::runtime) mod websockets;
pub(in crate::runtime) mod zeromq;

/// Why this node could not start an ingestor.
///
/// Every failure names the ingestor, or the domain and codec it binds. A failure to initialize the
/// ingestor's connector is [`IngestorStartError::Initialize`], with the cause beneath it: a
/// [`IngestorConnectorStartError`], or the report of the client configuration, connector plan, ingestor
/// instance or domain cadence that failed.
#[derive(Debug, Error)]
pub(crate) enum IngestorStartError {
    #[error("ingestor '{ingestor}' in domain '{domain}'{suffix} is already running", suffix = .unit.label_suffix())]
    AlreadyRunning {
        domain: DomainName,
        ingestor: IngestorName,
        unit: Unit,
    },
    #[error(
        "the execution of domain '{domain}' is not installed while starting ingestor '{ingestor}'"
    )]
    DomainExecutionUnavailable {
        domain: DomainName,
        ingestor: IngestorName,
    },
    #[error("codec '{codec}' in domain '{domain}' is not instantiated")]
    CodecNotInstantiated {
        domain: DomainName,
        codec: CodecName,
    },
    /// The ingestor's programs or routes did not bind; the binding failure is the cause beneath.
    #[error("failed to bind an ingestor or reingestor of domain '{domain}'")]
    Bind { domain: DomainName },
    #[error("failed to initialize ingestor '{ingestor}' in domain '{domain}'")]
    Initialize {
        domain: DomainName,
        ingestor: IngestorName,
    },
}

/// Why an ingestor's client configuration could not resolve or its connector could not be composed
/// or opened on this node. Startup wraps it in [`IngestorStartError::Initialize`]; retirement
/// wraps it in [`RuntimeError::RetireIngestorEntity`].
#[derive(Debug, Error)]
pub(crate) enum IngestorConnectorStartError {
    #[error("failed to resolve the ingestor's client configuration")]
    ClientConfiguration,
    #[error("the node DNS resolver is not installed")]
    NodeDnsUnavailable,
    #[error("endpoint '{endpoint}' is not instantiated")]
    EndpointNotInstantiated { endpoint: EndpointName },
    #[error("endpoint '{endpoint}' requires a signaling protocol for MODE ACK")]
    EndpointAcknowledgementProtocolMissing { endpoint: EndpointName },
    #[error("endpoint '{endpoint}' cannot encode its acknowledgement in the signaling wire format")]
    EndpointAcknowledgementEncoding { endpoint: EndpointName },
    #[error("{connector} DOMAIN offsets are not authoritative on this node")]
    DomainOffsetsNotAuthoritative {
        connector: nervix_models::ConnectorKind,
    },
}

/// How a parked broker listener from a retiring graph copy relates to the next copy of the same
/// ingestor unit on this node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum ListenerReplacementCompatibility {
    /// The next copy opens the exact same broker connection and subscription identity, so it can
    /// inherit the parked live connector directly.
    Reuse,
    /// The next copy subscribes to the exact same MQTT shared subscription under a different
    /// default client identifier (`INSTANCES 1 <-> N` without an explicit `client_id`), so the
    /// parked listener stays subscribed until the next copy completes `SUBACK`, then drains and
    /// unsubscribes before closing.
    OverlapHandover,
    /// The subscription or transport changed; close the previous listener before starting.
    Incompatible,
}

impl IngestorConnectorPlan {
    /// A live push listener remains useful to a new graph copy with the same input plan.
    pub(super) fn retains_listener_during_replacement(&self) -> bool {
        match self {
            Self::Nats(NatsIngestorStartPlan::Subject(_))
            | Self::Redis(RedisIngestorStartPlan::PubSub(_))
            | Self::Syslog(SyslogIngestorStartPlan::Listener(_))
            | Self::Websockets(WebsocketsIngestorStartPlan::Connection(_))
            | Self::ZeroMq(ZeroMqIngestorStartPlan::Pull(_)) => true,
            Self::Mqtt(MqttIngestorStartPlan::Topic(plan)) => {
                plan.session == nervix_models::MqttSession::Clean
                    || plan.qos == nervix_models::MqttQos::Qos0
            }
            _ => false,
        }
    }

    /// Compares this source plan (from the retiring copy) with `next` (from the starting copy of
    /// the same unit) to decide whether the parked listener can be reused directly, handed over
    /// with overlap, or closed before starting.
    pub(in crate::runtime) fn listener_replacement_compatibility(
        &self,
        next: &Self,
    ) -> ListenerReplacementCompatibility {
        if !self.retains_listener_during_replacement()
            || !next.retains_listener_during_replacement()
        {
            return ListenerReplacementCompatibility::Incompatible;
        }
        match (self, next) {
            (
                Self::Nats(NatsIngestorStartPlan::Subject(before)),
                Self::Nats(NatsIngestorStartPlan::Subject(after)),
            ) => {
                if before.client == after.client
                    && before.subject == after.subject
                    && before.queue_group == after.queue_group
                {
                    ListenerReplacementCompatibility::Reuse
                } else {
                    ListenerReplacementCompatibility::Incompatible
                }
            }
            (
                Self::Mqtt(MqttIngestorStartPlan::Topic(before)),
                Self::Mqtt(MqttIngestorStartPlan::Topic(after)),
            ) => {
                if before.client != after.client
                    || before.topic != after.topic
                    || before.session != after.session
                    || before.qos != after.qos
                    || before.acknowledgement != after.acknowledgement
                {
                    return ListenerReplacementCompatibility::Incompatible;
                }
                let explicit_client_id = before
                    .client
                    .config
                    .iter()
                    .any(|entry| entry.key == "client_id" && !entry.value.trim().is_empty());
                if explicit_client_id
                    || (before.instances.get() == 1) == (after.instances.get() == 1)
                {
                    ListenerReplacementCompatibility::Reuse
                } else {
                    ListenerReplacementCompatibility::OverlapHandover
                }
            }
            _ => {
                if self == next {
                    ListenerReplacementCompatibility::Reuse
                } else {
                    ListenerReplacementCompatibility::Incompatible
                }
            }
        }
    }
}

impl RetiringIngestorInput {
    /// The MQTT topic input that is retired, absent when the retired input reads none.
    pub(super) fn mqtt_previous(&self) -> Option<&MqttTopicIngestorStartPlan> {
        let IngestorInputPlan::Transport(input) = &self.previous.input else {
            return None;
        };
        let IngestorConnectorPlan::Mqtt(MqttIngestorStartPlan::Topic(source)) = &input.source
        else {
            return None;
        };
        Some(source)
    }

    /// The Pulsar topic input that is retired, absent when the retired input reads none.
    pub(super) fn pulsar_previous(&self) -> Option<&PulsarTopicIngestorStartPlan> {
        let IngestorInputPlan::Transport(input) = &self.previous.input else {
            return None;
        };
        let IngestorConnectorPlan::Pulsar(PulsarIngestorStartPlan::Topic(source)) = &input.source
        else {
            return None;
        };
        Some(source)
    }

    /// The MQTT topic input the replacement reads, absent when it reads none.
    fn mqtt_replacement(&self) -> Option<&MqttTopicIngestorStartPlan> {
        let IngestorInputPlan::Transport(input) = &self.replacement.as_deref()?.input else {
            return None;
        };
        let IngestorConnectorPlan::Mqtt(MqttIngestorStartPlan::Topic(source)) = &input.source
        else {
            return None;
        };
        Some(source)
    }

    /// The Pulsar topic input the replacement reads, absent when it reads none.
    fn pulsar_replacement(&self) -> Option<&PulsarTopicIngestorStartPlan> {
        let IngestorInputPlan::Transport(input) = &self.replacement.as_deref()?.input else {
            return None;
        };
        let IngestorConnectorPlan::Pulsar(PulsarIngestorStartPlan::Topic(source)) = &input.source
        else {
            return None;
        };
        Some(source)
    }
}

impl Runtime {
    /// Retires, best-effort, what an input keeps at its broker once nothing puts it back, as when a
    /// change removes the input, and reports every failure. A broker that does not answer never
    /// fails the change. A rebuild retires what an MQTT replacement leaves behind through
    /// [`Runtime::retire_rebuilt_mqtt_inputs`] instead, which also records which of the
    /// replacement's sessions this node retired.
    pub(super) async fn retire_ingestor_input(&self, retirement: RetiringIngestorInput) {
        let IngestorInputPlan::Transport(input) = &retirement.previous.input else {
            return;
        };
        match &input.source {
            IngestorConnectorPlan::Mqtt(MqttIngestorStartPlan::Topic(source)) => {
                source
                    .retire_obsolete(
                        self,
                        &retirement.previous.ingestor,
                        &retirement.units,
                        retirement.mqtt_replacement(),
                    )
                    .await;
            }
            IngestorConnectorPlan::Pulsar(PulsarIngestorStartPlan::Topic(_)) => {
                self.retire_pulsar_inputs(&[&retirement]).await;
            }
            IngestorConnectorPlan::Http(HttpIngestorStartPlan::Endpoint(_))
            | IngestorConnectorPlan::Websockets(WebsocketsIngestorStartPlan::Endpoint(_)) => {
                self.retire_endpoint_input(&retirement);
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
            | IngestorConnectorPlan::Syslog(SyslogIngestorStartPlan::Listener(_)) => {}
        }
    }

    /// Retires what the inputs a rebuild replaces keep at their brokers, once the domain's
    /// ingestors have stopped and before the previous execution is removed. Nothing puts that
    /// execution back, so a broker that does not answer never fails the rebuild: every failure is
    /// reported, and an MQTT session it leaves holding a preceding subscription stays owed to the
    /// instance that starts next, as the cluster committed with the change.
    ///
    /// The inputs retire at once. The previous execution still runs meanwhile, and the cluster ends
    /// the domain's pause when this takes longer than it waits for this node to apply the change,
    /// so brokers that do not answer must not add up.
    pub(in crate::runtime) async fn retire_rebuilt_ingestor_inputs(
        &self,
        desired: Option<&ExecutionRevision>,
        retiring: BTreeMap<IngestorName, RetiringIngestorInput>,
    ) {
        let mut retiring_mqtt = BTreeMap::new();
        let mut retiring_pulsar = Vec::new();
        for (name, retirement) in retiring {
            nervix_primitives::task::consume_budget().await;
            if retirement.mqtt_previous().is_some() {
                retiring_mqtt.insert(name, retirement);
            } else if retirement.pulsar_previous().is_some() {
                retiring_pulsar.push(retirement);
            } else {
                Box::pin(self.retire_ingestor_input(retirement)).await;
            }
        }
        let retiring_pulsar = retiring_pulsar.iter().collect::<Vec<_>>();
        let mqtt = self.retire_rebuilt_mqtt_inputs(desired, retiring_mqtt);
        let pulsar = self.retire_pulsar_inputs(&retiring_pulsar);
        futures_util::future::join(Box::pin(mqtt), Box::pin(pulsar)).await;
    }

    /// Prepares the replacement of a retiring input while the swap that replaces it can still be
    /// undone. It touches nothing the previous input keeps at its broker, so a failed swap starts
    /// the previous ingestor again on everything it left there: only an MQTT replacement's changed
    /// sessions at a broker session the previous input never connects start clean. The first
    /// failure fails the swap.
    pub(super) async fn prepare_ingestor_replacement(
        &self,
        retirement: &RetiringIngestorInput,
    ) -> error_stack::Result<(), RuntimeError> {
        let IngestorInputPlan::Transport(input) = &retirement.previous.input else {
            return Ok(());
        };
        let IngestorConnectorPlan::Mqtt(MqttIngestorStartPlan::Topic(source)) = &input.source
        else {
            return Ok(());
        };
        source
            .prepare_replacement(
                self,
                &retirement.previous.ingestor,
                &retirement.units,
                retirement.mqtt_replacement(),
            )
            .await
    }

    /// Retires what a replaced input kept at its broker once the swap that replaced it can no
    /// longer be undone, before its replacement starts. Nothing puts the previous input back any
    /// more, so every failure is reported. An MQTT replacement's instance whose session this
    /// retired only records that before it first subscribes.
    pub(super) async fn retire_replaced_ingestor_input(&self, retirement: RetiringIngestorInput) {
        let IngestorInputPlan::Transport(input) = &retirement.previous.input else {
            return;
        };
        match &input.source {
            IngestorConnectorPlan::Mqtt(MqttIngestorStartPlan::Topic(source)) => {
                let ingestor = &retirement.previous.ingestor;
                let clean = source
                    .retire_after_swap(
                        self,
                        ingestor,
                        &retirement.units,
                        retirement.mqtt_replacement(),
                    )
                    .await;
                self.record_retired_mqtt_sessions(&ingestor.domain, &ingestor.name, &clean);
            }
            IngestorConnectorPlan::Pulsar(PulsarIngestorStartPlan::Topic(_)) => {
                self.retire_pulsar_inputs(&[&retirement]).await;
            }
            IngestorConnectorPlan::Http(HttpIngestorStartPlan::Endpoint(_))
            | IngestorConnectorPlan::Websockets(WebsocketsIngestorStartPlan::Endpoint(_)) => {
                self.retire_endpoint_input(&retirement);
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
            | IngestorConnectorPlan::Syslog(SyslogIngestorStartPlan::Listener(_)) => {}
        }
    }

    /// Retires, once the swap of `domain` from `previous` to `desired` can no longer be undone and
    /// before that revision publishes and its ingestors start, what each ingestor among `entities`
    /// that `retiring` holds kept at its broker.
    pub(super) async fn retire_swapped_ingestor_inputs(
        &self,
        entities: &[NodeRef],
        retiring: &mut BTreeMap<IngestorName, RetiringIngestorInput>,
    ) {
        for entity in entities {
            nervix_primitives::task::consume_budget().await;
            if entity.kind != ModelKind::Ingestor {
                continue;
            }
            let name = IngestorName::from(&entity.identifier);
            let Some(retirement) = retiring.remove(&name) else {
                continue;
            };
            Box::pin(self.retire_replaced_ingestor_input(retirement)).await;
        }
    }

    /// Ends the quiescence an endpoint input's ending units kept.
    fn retire_endpoint_input(&self, retirement: &RetiringIngestorInput) {
        let ingestor = &retirement.previous.ingestor;
        for unit in &retirement.units {
            drop(self.remove_ingestor_quiescence(
                &ingestor.domain,
                &ingestor.name,
                *unit,
                IngestorQuiesceEnd::InputRetired,
            ));
        }
    }

    /// Starts one ingestor. Every ingestor takes this path.
    ///
    /// Everything that can fail comes first: the ingestor's dependencies compile and its connector
    /// plan composes into opened connector instances. Only then does the host register the ingestor
    /// and start its tasks, so an ingestor that cannot start leaves nothing running behind it.
    pub(in crate::runtime) async fn start_ingestor(
        &self,
        plan: &IngestorStartPlan,
    ) -> error_stack::Result<(), IngestorStartError> {
        let IngestorStartPlan {
            ingestor,
            input,
            suspended,
        } = plan;
        if self.inner.ingestors.contains_key(&ingestor.runtime_key()) {
            return Err(Report::new(IngestorStartError::AlreadyRunning {
                domain: ingestor.domain.clone(),
                ingestor: ingestor.name.clone(),
                unit: ingestor.unit,
            }));
        }
        let replacement_source = match (input, *suspended) {
            (IngestorInputPlan::Transport(input), false) => Some(&input.source),
            _ => None,
        };
        if let Some(previous) =
            self.ingestor_quiesce_control(&ingestor.domain, &ingestor.name, ingestor.unit)
            && previous
                .listener_replacement
                .close_if_changed(replacement_source)
                .await
        {
            self.inner.ingestor_statuses.remove(&ingestor.runtime_key());
        }
        let quiesce = self.prepare_ingestor_quiescence(&ingestor.domain, ingestor);

        if *suspended {
            self.prepare_ingestor_readiness(&ingestor.domain, &ingestor.name, ingestor.unit);
            self.record_ingestor_transient_error(
                &ingestor.domain,
                &ingestor.name,
                ingestor.unit,
                "waiting for a coherent external partition topology",
            );
            let (shutdown, _) = watch::channel(false);
            self.inner.ingestors.insert(
                ingestor.runtime_key(),
                IngestorRuntime {
                    shutdown: StdArc::new(shutdown),
                    cut: CancellationToken::new(),
                    parametrized: Vec::new(),
                    tasks: Vec::new(),
                    endpoint_intake: None,
                    domain_offsets: None,
                },
            );
            self.inner.ingestor_starts.send_replace(());
            return Ok(());
        }
        let BoundIngestor {
            input,
            dependencies,
        } = self.ingestor_dependencies(ingestor, input).await?;
        match input {
            BoundIngestorInput::Transport { codec, source } => {
                let listener_source = source
                    .retains_listener_during_replacement()
                    .then(|| source.clone());
                let connector = self.compose_transport(source, ingestor).await?;
                self.host_ingestor(ingestor, quiesce, dependencies, connector, |host| {
                    connector::RuntimeIngestorHost::new(host, codec)
                        .with_listener_source(listener_source)
                });
            }
            BoundIngestorInput::Client { plan, generation } => {
                let plan = ClientProducerConnectorPlan { plan, generation };
                let connector = self.compose_ingestor(plan, ingestor).await?;
                self.host_ingestor(
                    ingestor,
                    quiesce,
                    dependencies,
                    connector,
                    std::convert::identity,
                );
                // An opener woken by this announcement finds the installed execution.
                self.inner.client_endpoint_starts.send_replace(());
            }
        }
        Ok(())
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use nervix_models::{
        ClientPoolBounds, CreateClientMqtt, CreateClientPulsar, CreateClientRedis, CreateClientSqs,
        CreateClientWebsockets, CreateClientZeroMq, HttpIngestor, HttpRequestIngestor,
        MqttIngestMode, MqttIngestor, MqttQos, MqttSession, MqttTopicIngestor, PrometheusIngestor,
        PrometheusQueryIngestor, PulsarIngestMode, PulsarIngestor, PulsarSubscription,
        PulsarSubscriptionOwnership, PulsarSubscriptionType, PulsarTopicIngestor,
        RabbitMqIngestMode, RabbitMqIngestor, RabbitMqQueueIngestor, RedisIngestor,
        RedisPubSubIngestMode, RedisPubSubIngestor, SqsIngestMode, SqsIngestor, SqsQueueIngestor,
        WebsocketsConnectionIngestor, WebsocketsIngestMode, WebsocketsIngestor, ZeroMqIngestMode,
        ZeroMqIngestor, ZeroMqPullIngestor,
    };

    use super::*;
    use crate::{registry::EntrypointPlans, runtime::resources::RuntimeResourceError};

    fn named<T>(value: &str) -> T
    where
        T: TryFrom<String>,
        <T as TryFrom<String>>::Error: std::fmt::Debug,
    {
        T::try_from(value.to_string()).assured("the fixture name is valid")
    }

    /// The entrypoint plans of a domain whose ingestor `orders_ingestor` reads `entity` through
    /// `client_model` with a JSON codec into the relay `events`.
    fn planned_transport_ingestor(
        domain: &DomainName,
        entity: IngestorEntity,
        client_model: Model,
    ) -> EntrypointPlans {
        planned_entrypoints_for_test(domain, transport_ingestor_models(entity, client_model))
    }

    /// The models of a domain whose ingestor `orders_ingestor` reads `entity` through
    /// `client_model` with a JSON codec into the relay `events`.
    pub(super) fn transport_ingestor_models(
        entity: IngestorEntity,
        client_model: Model,
    ) -> Vec<Model> {
        let ingestor = CreateIngestor {
            labels: Default::default(),
            memory_request: None,
            name: named("orders_ingestor"),
            output_routes: with_inherit_all(nervix_models::ProcessorOutputs::single(named(
                "events",
            )))
            .with_flush_policy(FlushPolicy::Immediate)
            .with_parametrization(RouteParametrization::Unparametrized),
            input: nervix_models::IngestorInput::Transport(nervix_models::TransportIngestorInput {
                source: entity,
                codec: named("json"),
            }),
            timestamp_source: None,
            error_arms: nervix_models::ErrorArms::NONE,
            filter_where: None,
        };
        vec![
            Model::Schema(nervix_models::CreateSchema {
                labels: Default::default(),
                name: named("payload"),
                fields: vec![nervix_models::SchemaField {
                    name: named("value"),
                    ty: ParseAsType::String,
                    optional: false,
                    sensitive: false,
                }],
            }),
            Model::WireJsonSchema(nervix_models::CreateJsonWireSchema {
                labels: Default::default(),
                name: named("payload_wire"),
                strictness: Default::default(),
                fields: vec![nervix_models::WireSchemaField {
                    name: named("value"),
                    ty: nervix_models::JsonType::String,
                    optional: false,
                }],
            }),
            Model::Codec(nervix_models::CreateCodec {
                labels: Default::default(),
                name: named("json"),
                wire_format: nervix_models::CodecWireFormat::Json {
                    wire_schema: named("payload_wire"),
                },
                schema: named("payload"),
                encoding_rules: Vec::new(),
            }),
            Model::Relay(CreateRelay {
                labels: Default::default(),
                memory_request: None,
                name: named("events"),
                schema: named("payload"),
                buffer: nonzero_ext::nonzero!(2usize),
                parametrization: nervix_models::RelayParametrization::unparametrized(),
                materialized_state: None,
            }),
            client_model,
            Model::Ingestor(ingestor),
        ]
    }

    /// One MQTT ingestor `orders_ingestor`: what it reads through a persistent session at QoS 1
    /// unless stated, the client it reads through, and the node each of its instances executes on,
    /// in instance order. It reads no topic where there is none.
    struct MqttIngestorFixture<'fixture> {
        topic: Option<&'fixture str>,
        session: MqttSession,
        client_config: Vec<nervix_models::ClientConfigEntry>,
        owners: Vec<&'fixture str>,
    }

    impl<'fixture> MqttIngestorFixture<'fixture> {
        fn reading(topic: &'fixture str, owners: &[&'fixture str]) -> Self {
            Self {
                topic: Some(topic),
                session: MqttSession::Persistent,
                client_config: Vec::new(),
                owners: owners.to_vec(),
            }
        }

        fn connecting_through(self, entries: &[(&str, &str)]) -> Self {
            let mut client_config = Vec::new();
            for (key, value) in entries {
                client_config.push(nervix_models::ClientConfigEntry {
                    key: (*key).to_string(),
                    value: (*value).to_string(),
                });
            }
            Self {
                client_config,
                ..self
            }
        }
    }

    /// The revision of `domain` whose ingestor `orders_ingestor` is `fixture`.
    fn mqtt_revision_of(
        domain: &DomainName,
        fixture: MqttIngestorFixture<'_>,
    ) -> Arc<ExecutionRevision> {
        let MqttIngestorFixture {
            topic,
            session,
            client_config,
            owners,
        } = fixture;
        let client_name: ClientName = named("broker");
        let client = Model::ClientMqtt(CreateClientMqtt {
            labels: Default::default(),
            name: client_name.clone(),
            mount: None,
            config: client_config.into(),
        });
        let entity = IngestorEntity::Mqtt(MqttIngestor::Topic(MqttTopicIngestor {
            client: client_name,
            topic: nervix_models::MqttTopicFilter::parse(topic.unwrap_or("unread"))
                .expect("valid topic filter"),
            instances: nervix_models::IngestorInstances::Count(
                std::num::NonZeroU64::new(
                    owners
                        .len()
                        .try_into()
                        .expect("the fixture has few instances"),
                )
                .expect("the fixture has at least one instance"),
            ),
            session,
            qos: MqttQos::Qos1,
            mode: MqttIngestMode::NoAck,
            rate_limits: nervix_models::RateLimits::NONE,
            quiesce: IngestQuiesceMode::Drop,
        }));
        let mut nodes = Vec::new();
        for model in transport_ingestor_models(entity, client) {
            let mut node = scheduled_model(model);
            if node.identity().kind == ModelKind::Ingestor {
                if topic.is_none() {
                    continue;
                }
                for (index, owner) in (0_u64..).zip(&owners) {
                    let unit = Unit::try_instance(index)
                        .assured("the fixture index fits the execution-unit range");
                    let scheduled = node
                        .placement
                        .units
                        .get_mut(&unit)
                        .expect("the fixture schedules both instances");
                    scheduled.primary_node = Some(named(owner));
                    scheduled.assigned_nodes = vec![named(owner)];
                }
            }
            nodes.push(node);
        }
        test_execution_revision(domain, nodes)
    }

    #[nervix_primitives::test]
    async fn a_broker_that_refuses_the_connection_leaves_the_session_to_the_instance_that_starts() {
        let runtime = runtime_with_dns().await;
        let domain = named("sessions");
        let name = named("orders_ingestor");
        // A connection to this port is refused at once, as a broker that does not answer would be.
        let client = [("addr", "mqtt://127.0.0.1:1")];
        let previous = mqtt_revision_of(
            &domain,
            MqttIngestorFixture::reading("events", &["node-1", "node-1"])
                .connecting_through(&client),
        );
        let desired = mqtt_revision_of(
            &domain,
            MqttIngestorFixture::reading("orders", &["node-1", "node-1"])
                .connecting_through(&client),
        );
        let plan_of = |revision: &ExecutionRevision| {
            revision
                .entrypoints
                .ingestor(&name, Unit::FIRST_INSTANCE)
                .expect("the revision plans the ingestor")
                .clone()
        };
        let second = Unit::try_instance(1).expect("the fixture has a second instance");
        // The cluster committed, with the change, that both instances owe their sessions.
        let node = NodeRef::new(ModelKind::Ingestor, ModelName::from(&name));
        let generation = nervix_models::RecordGeneration::FIRST.next();
        let owed: nervix_models::OwedSessionRetirements = [
            (
                NodeUnitRef::new(node.clone(), Unit::FIRST_INSTANCE),
                generation,
            ),
            (NodeUnitRef::new(node, second), generation),
        ]
        .into_iter()
        .collect();
        runtime.sync_mqtt_session_retirements(&BTreeMap::from([(domain.clone(), owed)]));
        let retiring = BTreeMap::from([(
            name.clone(),
            RetiringIngestorInput {
                previous: plan_of(&previous),
                replacement: Some(plan_of(&desired)),
                units: vec![Unit::FIRST_INSTANCE, second],
            },
        )]);
        // Nothing fails, and nothing was retired here: the instances that start retire their
        // sessions themselves, as the cluster committed they owe.
        runtime
            .retire_rebuilt_mqtt_inputs(Some(&desired), retiring)
            .await;
        for instance in [0, 1] {
            assert_eq!(
                runtime.mqtt_session_settlement(&domain, &name, instance),
                Some(mqtt::OwedSettlement::Unretired),
                "an instance whose session this node could not retire retires it as it starts"
            );
        }
    }

    #[nervix_primitives::test]
    async fn a_rebuild_waits_once_for_the_brokers_of_every_ingestor_it_replaces() {
        let runtime = runtime_with_dns().await;
        let domain = named("sessions");
        let name = named("orders_ingestor");
        let broker = nervix_primitives::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("the silent broker binds");
        let addr = format!(
            "mqtt://{}",
            broker
                .local_addr()
                .expect("the silent broker has an address")
        );
        let previous = mqtt_revision_of(
            &domain,
            MqttIngestorFixture::reading("events", &["node-1"])
                .connecting_through(&[("addr", addr.as_str())]),
        );
        let plan = previous
            .entrypoints
            .ingestor(&name, Unit::FIRST_INSTANCE)
            .expect("the revision plans the ingestor");
        // Two ingestors the rebuild removes, whose sessions are cleaned at the same broker.
        let mut retiring = BTreeMap::new();
        for retired in [named("orders_ingestor"), named("invoices_ingestor")] {
            retiring.insert(
                retired,
                RetiringIngestorInput {
                    previous: plan.clone(),
                    replacement: None,
                    units: vec![Unit::FIRST_INSTANCE],
                },
            );
        }
        // The broker accepts and never answers. Both cleanups reach it before either has run out
        // of its budget, and the broker that hangs up then ends both.
        let connected = async {
            let first = broker.accept().await.expect("the first cleanup connects");
            let second = broker.accept().await.expect("the second cleanup connects");
            drop((first, second));
        };
        let rebuild = runtime.retire_rebuilt_mqtt_inputs(None, retiring);
        nervix_primitives::time::timeout(Duration::from_secs(4), async {
            tokio::join!(connected, rebuild)
        })
        .await
        .expect("both cleanups run at once, within the budget of one connection");
    }

    /// One input a change retires, of an ingestor that owns the subscription `subscription` of
    /// `topic` at the broker `addr`, which no replacement reads.
    fn retiring_pulsar_input(
        domain: &DomainName,
        topic: &str,
        subscription: &str,
        addr: &str,
    ) -> RetiringIngestorInput {
        let client_name: ClientName = named("broker");
        let client = Model::ClientPulsar(CreateClientPulsar {
            labels: Default::default(),
            name: client_name.clone(),
            mount: None,
            config: vec![
                nervix_models::ClientConfigEntry {
                    key: "addr".to_string(),
                    value: addr.to_string(),
                },
                nervix_models::ClientConfigEntry {
                    key: nervix_models::defined_names(nervix_models::ConnectorKind::Pulsar)
                        .client_schema(nervix_models::ConnectorKind::Pulsar)
                        .assured("Pulsar declares a client schema")
                        .key("max_message_size")
                        .assured("Pulsar declares 'max_message_size'")
                        .name
                        .to_string(),
                    value: "5242880".to_string(),
                },
            ]
            .into(),
        });
        let entity = IngestorEntity::Pulsar(PulsarIngestor::Topic(PulsarTopicIngestor {
            client: client_name,
            topic: named(topic),
            subscription: PulsarSubscription {
                name: named(subscription),
                ownership: PulsarSubscriptionOwnership::Ingestor {
                    start_at: nervix_models::IngestStartPosition::Earliest,
                },
                kind: PulsarSubscriptionType::Shared,
            },
            instances: nervix_models::IngestorInstances::ONE,
            mode: PulsarIngestMode::NoAck,
            rate_limits: nervix_models::RateLimits::NONE,
            quiesce: IngestQuiesceMode::Suspend,
        }));
        let plan = planned_transport_ingestor(domain, entity, client)
            .ingestors()
            .find(|plan| plan.ingestor.name == named::<IngestorName>("orders_ingestor"))
            .assured("the fixture plans the ingestor named orders_ingestor")
            .clone();
        RetiringIngestorInput {
            previous: plan,
            replacement: None,
            units: vec![Unit::SINGLE],
        }
    }

    #[nervix_primitives::test]
    async fn a_rebuild_waits_once_for_the_brokers_of_every_pulsar_ingestor_it_retires() {
        let runtime = runtime_with_dns().await;
        let domain: DomainName = named("subscriptions");
        let broker = nervix_primitives::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("the silent broker binds");
        let addr = format!(
            "pulsar://{}",
            broker
                .local_addr()
                .expect("the silent broker has an address")
        );
        // Two owned subscriptions, whose removals reach the same broker.
        let first = retiring_pulsar_input(&domain, "orders", "first", &addr);
        let second = retiring_pulsar_input(&domain, "orders", "second", &addr);
        // The broker accepts and never answers. Both removals reach it before either has run out of
        // its budget, and the broker that hangs up then ends both.
        let connected = async {
            let first = broker.accept().await.expect("the first removal connects");
            let second = broker.accept().await.expect("the second removal connects");
            drop((first, second));
        };
        let retiring = [&first, &second];
        let retired = runtime.retire_pulsar_inputs(&retiring);
        nervix_primitives::time::timeout(Duration::from_secs(4), async {
            tokio::join!(connected, retired)
        })
        .await
        .expect("both removals run at once, within the budget of one removal");
    }

    #[nervix_primitives::test]
    async fn an_ingestor_without_its_domain_execution_names_the_missing_execution() {
        let runtime = Runtime::default();
        let domain: DomainName = named("sales");
        let client_name: ClientName = named("upstream");
        let plans = planned_transport_ingestor(
            &domain,
            IngestorEntity::Http(HttpIngestor::Request(HttpRequestIngestor {
                client: client_name.clone(),
                method: "GET".to_owned(),
                headers: Vec::new(),
                max_body_size: None,
                responses: nervix_models::HttpResponseRules::every_status(
                    nervix_models::HttpResponseOutcome::Retry,
                ),
                every: "1s"
                    .parse()
                    .assured("the fixture cadence is a positive duration"),
                mode: nervix_models::HttpRequestIngestMode::NoAck,
                quiesce: IngestQuiesceMode::Suspend,
            })),
            Model::ClientHttp(CreateClientHttp {
                labels: Default::default(),
                max_requests: None,
                name: client_name,
                mount: None,
                config: Default::default(),
            }),
        );
        let plan = plans
            .ingestors()
            .find(|plan| plan.ingestor.name == named::<IngestorName>("orders_ingestor"))
            .assured("the fixture schedules the ingestor named orders_ingestor");

        let report = runtime
            .start_ingestor(plan)
            .await
            .expect_err("an ingestor binds its dependencies from its domain's execution");

        assert!(
            matches!(
                report.current_context(),
                IngestorStartError::DomainExecutionUnavailable { domain: failed, ingestor }
                    if *failed == domain && ingestor.as_str() == "orders_ingestor"
            ),
            "{report:?}"
        );
        let message = "the execution of domain 'sales' is not installed while starting ingestor \
                       'orders_ingestor'";
        assert_eq!(format!("{report:#}"), message);
    }

    #[test]
    fn ingestor_start_failures_keep_their_diagnostic_text() {
        let domain: DomainName = named("sales");
        let ingestor: IngestorName = named("orders_ingestor");
        let initialize = || IngestorStartError::Initialize {
            domain: domain.clone(),
            ingestor: ingestor.clone(),
        };
        let cases = [
            (
                Report::new(IngestorStartError::AlreadyRunning {
                    domain: domain.clone(),
                    ingestor: ingestor.clone(),
                    unit: Unit::try_instance(2)
                        .assured("the fixture index fits the execution-unit range"),
                }),
                "ingestor 'orders_ingestor' in domain 'sales' instance 2 is already running",
            ),
            (
                Report::new(IngestorStartError::CodecNotInstantiated {
                    domain: domain.clone(),
                    codec: named("json"),
                }),
                "codec 'json' in domain 'sales' is not instantiated",
            ),
            (
                Report::new(IngestorStartError::Bind {
                    domain: domain.clone(),
                }),
                "failed to bind an ingestor or reingestor of domain 'sales'",
            ),
            (
                Report::new(IngestorConnectorStartError::EndpointNotInstantiated {
                    endpoint: named("events_endpoint"),
                })
                .change_context(initialize()),
                "failed to initialize ingestor 'orders_ingestor' in domain 'sales': endpoint \
                 'events_endpoint' is not instantiated",
            ),
            (
                Report::new(IngestorConnectorStartError::DomainOffsetsNotAuthoritative {
                    connector: nervix_models::ConnectorKind::Kafka,
                })
                .change_context(initialize()),
                "failed to initialize ingestor 'orders_ingestor' in domain 'sales': KAFKA DOMAIN \
                 offsets are not authoritative on this node",
            ),
        ];
        for (report, message) in cases {
            assert_eq!(format!("{report:#}"), message);
        }
    }

    #[nervix_primitives::test]
    async fn ingestors_that_resolve_names_report_missing_node_dns_as_start_failure() {
        let runtime = Runtime::default();
        let domain: DomainName = named("sales");
        let client_name: ClientName = named("upstream");
        let cadence: nervix_models::DomainClockPeriod = "1s"
            .parse()
            .assured("the fixture cadence is a positive duration");
        let cases = [
            (
                IngestorEntity::Http(HttpIngestor::Request(HttpRequestIngestor {
                    client: client_name.clone(),
                    method: "GET".to_owned(),
                    headers: Vec::new(),
                    max_body_size: None,
                    responses: nervix_models::HttpResponseRules::every_status(
                        nervix_models::HttpResponseOutcome::Retry,
                    ),
                    every: cadence,
                    mode: nervix_models::HttpRequestIngestMode::NoAck,
                    quiesce: IngestQuiesceMode::Suspend,
                })),
                Model::ClientHttp(CreateClientHttp {
                    labels: Default::default(),
                    max_requests: None,
                    name: client_name.clone(),
                    mount: None,
                    config: Default::default(),
                }),
            ),
            (
                IngestorEntity::Prometheus(PrometheusIngestor::Query(PrometheusQueryIngestor {
                    client: client_name.clone(),
                    query: "up".to_string(),
                    max_body_size: None,
                    every: cadence,
                    mode: nervix_models::PrometheusIngestMode::NoAck,
                    quiesce: IngestQuiesceMode::Suspend,
                })),
                Model::ClientPrometheus(CreateClientPrometheus {
                    labels: Default::default(),
                    name: client_name.clone(),
                    mount: None,
                    config: Default::default(),
                }),
            ),
            (
                IngestorEntity::RabbitMq(RabbitMqIngestor::Queue(RabbitMqQueueIngestor {
                    client: client_name.clone(),
                    queue: named("events"),
                    instances: nervix_models::IngestorInstances::ONE,
                    mode: RabbitMqIngestMode::AckSequential {
                        timeout: "5s".to_string(),
                        retry_policy: nervix_models::RetryPolicy {
                            backoff: "100ms".to_string(),
                            max_backoff: "1s".to_string(),
                        },
                    },
                    rate_limits: nervix_models::RateLimits::NONE,
                    quiesce: IngestQuiesceMode::Suspend,
                })),
                Model::ClientRabbitMq(CreateClientRabbitMq {
                    labels: Default::default(),
                    name: client_name.clone(),
                    mount: None,
                    config: Default::default(),
                }),
            ),
            (
                IngestorEntity::Sqs(SqsIngestor::Queue(SqsQueueIngestor {
                    client: client_name.clone(),
                    queue: named("events"),
                    instances: nervix_models::IngestorInstances::ONE,
                    mode: SqsIngestMode::AckSequential {
                        timeout: "5s".to_string(),
                        retry_policy: nervix_models::RetryPolicy {
                            backoff: "100ms".to_string(),
                            max_backoff: "1s".to_string(),
                        },
                    },
                    rate_limits: nervix_models::RateLimits::NONE,
                    quiesce: IngestQuiesceMode::Suspend,
                })),
                Model::ClientSqs(CreateClientSqs {
                    labels: Default::default(),
                    name: client_name.clone(),
                    mount: None,
                    config: Default::default(),
                }),
            ),
            (
                IngestorEntity::Redis(RedisIngestor::PubSub(RedisPubSubIngestor {
                    client: client_name.clone(),
                    subscription: nervix_models::RedisSubscriptionTarget::Channel(named("events")),
                    mode: RedisPubSubIngestMode::NoAck,
                    rate_limits: nervix_models::RateLimits::NONE,
                    quiesce: IngestQuiesceMode::Drop,
                })),
                Model::ClientRedis(CreateClientRedis {
                    labels: Default::default(),
                    name: client_name.clone(),
                    pool: ClientPoolBounds::new(0, nonzero_ext::nonzero!(1u32))
                        .assured("zero is below one"),
                    mount: None,
                    config: Default::default(),
                }),
            ),
            (
                IngestorEntity::Mqtt(MqttIngestor::Topic(MqttTopicIngestor {
                    client: client_name.clone(),
                    topic: nervix_models::MqttTopicFilter::parse("events")
                        .expect("valid topic filter"),
                    instances: nervix_models::IngestorInstances::ONE,
                    session: MqttSession::Clean,
                    qos: MqttQos::Qos0,
                    mode: MqttIngestMode::NoAck,
                    rate_limits: nervix_models::RateLimits::NONE,
                    quiesce: IngestQuiesceMode::Drop,
                })),
                Model::ClientMqtt(CreateClientMqtt {
                    labels: Default::default(),
                    name: client_name.clone(),
                    mount: None,
                    config: Default::default(),
                }),
            ),
            (
                IngestorEntity::Websockets(WebsocketsIngestor::Connection(
                    WebsocketsConnectionIngestor {
                        client: client_name.clone(),
                        headers: Vec::new(),
                        mode: WebsocketsIngestMode::NoAck,
                        rate_limits: nervix_models::RateLimits::NONE,
                        quiesce: IngestQuiesceMode::Drop,
                    },
                )),
                Model::ClientWebsockets(CreateClientWebsockets {
                    labels: Default::default(),
                    name: client_name.clone(),
                    mount: None,
                    signaling_protocol: None,
                    config: Default::default(),
                }),
            ),
        ];
        // Every ingestor whose declaration requires the node resolver is a case here, so an entity
        // that starts resolving names cannot be left out.
        let covered = cases
            .iter()
            .map(|(source, _)| source.kind().phrase())
            .collect::<std::collections::BTreeSet<_>>();
        let mut resolving = std::collections::BTreeSet::new();
        for kind in nervix_models::IngestorEntityKind::all() {
            if nervix_models::IngestorEntityCapabilities::of(kind)
                .host
                .resolver
                .is_required()
            {
                resolving.insert(kind.phrase());
            }
        }
        assert_eq!(covered, resolving);
        for (source, client_model) in cases {
            let plans = planned_transport_ingestor(&domain, source, client_model);
            let plan = plans
                .ingestors()
                .find(|plan| plan.ingestor.name == named::<IngestorName>("orders_ingestor"))
                .assured("the fixture schedules the ingestor named orders_ingestor");
            let IngestorInputPlan::Transport(transport) = &plan.input else {
                panic!("the fixture ingestor reads a transport");
            };
            let result = runtime
                .compose_transport(transport.source.clone(), &plan.ingestor)
                .await;
            let Err(report) = result else {
                panic!(
                    "an ingestor that resolves names must fail without node DNS before it opens"
                );
            };
            let IngestorStartError::Initialize { domain, ingestor } = report.current_context()
            else {
                panic!("the failure must name the ingestor that could not start: {report:?}");
            };
            assert_eq!(domain.as_str(), "sales");
            assert_eq!(ingestor.as_str(), "orders_ingestor");
            assert!(
                matches!(
                    report.downcast_ref::<IngestorConnectorStartError>(),
                    Some(IngestorConnectorStartError::NodeDnsUnavailable)
                ),
                "the missing resolver must be the typed cause: {report:?}"
            );
            assert_eq!(
                format!("{report:#}"),
                "failed to initialize ingestor 'orders_ingestor' in domain 'sales': the node DNS \
                 resolver is not installed"
            );
        }
    }

    /// The ZeroMQ client `upstream`, reading `addr` with the optional resource mount.
    fn zeromq_client(mount: Option<ClientResourceMount>, addr: &str) -> CreateClientZeroMq {
        CreateClientZeroMq {
            labels: Default::default(),
            name: named("upstream"),
            mount,
            config: vec![ClientConfigEntry {
                key: "addr".to_string(),
                value: addr.to_string(),
            }]
            .into(),
        }
    }

    /// Composes the ZeroMQ ingestor `ingestor` of domain `sales`, which reads `client`.
    async fn compose_zeromq_ingestor(
        runtime: &Runtime,
        client: CreateClientZeroMq,
    ) -> error_stack::Result<connector::IngestorStart, IngestorStartError> {
        let domain: DomainName = named("sales");
        let pull = IngestorEntity::ZeroMq(ZeroMqIngestor::Pull(ZeroMqPullIngestor {
            client: client.name.clone(),
            mode: ZeroMqIngestMode::NoAck,
            rate_limits: nervix_models::RateLimits::NONE,
            quiesce: IngestQuiesceMode::Suspend,
        }));
        let plans = planned_transport_ingestor(&domain, pull, Model::ClientZeroMq(client));
        let plan = plans
            .ingestors()
            .find(|plan| plan.ingestor.name == named::<IngestorName>("orders_ingestor"))
            .assured("the fixture schedules the ingestor named orders_ingestor");
        let IngestorInputPlan::Transport(transport) = &plan.input else {
            panic!("the fixture ingestor reads a transport");
        };
        runtime
            .compose_transport(transport.source.clone(), &plan.ingestor)
            .await
    }

    #[nervix_primitives::test]
    async fn a_zeromq_ingestor_resolves_its_client_configuration_before_it_opens() {
        let runtime = Runtime::default();
        let feed = ClientResourceMount {
            resource: named("feed"),
            version: 1,
        };
        let cases = [
            (
                zeromq_client(None, "ipc://{{ feed }}/ingest.sock"),
                concat!(
                    "client configuration entry 'addr' has an invalid template: ",
                    "failed to render client config template for key 'addr': ",
                    "render error: not found in this scope",
                ),
            ),
            (
                zeromq_client(Some(feed), "ipc://{{ feed }}/ingest.sock"),
                "client resource 'feed' in domain 'sales' requires a resource store",
            ),
        ];
        for (client, cause) in cases {
            let Err(report) = compose_zeromq_ingestor(&runtime, client).await else {
                panic!("a ZeroMQ ingestor must resolve its client configuration before it opens");
            };
            assert!(
                matches!(
                    report.current_context(),
                    IngestorStartError::Initialize { domain, ingestor }
                        if domain.as_str() == "sales" && ingestor.as_str() == "orders_ingestor"
                ),
                "the failure must name the ingestor that could not start: {report:?}"
            );
            assert!(
                report.contains::<RuntimeResourceError>(),
                "the client configuration failure must be the typed cause: {report:?}"
            );
            assert_eq!(
                format!("{report:#}"),
                format!(
                    "failed to initialize ingestor 'orders_ingestor' in domain 'sales': {cause}"
                )
            );
        }
    }

    #[nervix_primitives::test]
    async fn a_zeromq_ingestor_renders_its_address_over_a_mount_it_keeps() {
        let store_root = tempfile::tempdir().expect("resource store tempdir");
        let content_root = tempfile::tempdir().expect("resource content tempdir");
        std::fs::write(content_root.path().join("feed.txt"), "feed")
            .expect("resource file should be written");
        let store = ResourceStore::open(store_root.path(), Executor::default())
            .expect("resource store should open");
        store
            .install_from_directory(
                ResourceId::new(named("sales"), named("feed"), 1),
                content_root.path(),
                named("node-1"),
                Timestamp::from_unix_nanos(0),
            )
            .await
            .expect("resource version should install");
        let runtime = Runtime::default();
        runtime.attach_resource_store(StdArc::new(store));
        let feed = ClientResourceMount {
            resource: named("feed"),
            version: 1,
        };

        let composed = compose_zeromq_ingestor(
            &runtime,
            zeromq_client(Some(feed), "ipc://{{ feed }}/ingest.sock"),
        )
        .await;

        let start = match composed {
            Ok(start) => start,
            Err(report) => panic!("a ZeroMQ source over an installed mount composes: {report:?}"),
        };
        assert!(
            start.client_mounts.is_some(),
            "the source keeps its client mount for as long as its instance runs"
        );
    }

    #[test]
    fn listener_replacement_compatibility_across_instance_changes() {
        let client = |config: Vec<ClientConfigEntry>| crate::registry::IngestorClientSpec {
            mount: None,
            config,
        };
        let nats = |instances: u64, subject: &str| {
            IngestorConnectorPlan::Nats(NatsIngestorStartPlan::Subject(
                NatsSubjectIngestorStartPlan {
                    client: client(vec![]),
                    subject: named(subject),
                    queue_group: named("q"),
                    instances: NonZeroU64::new(instances).assured("nonzero"),
                },
            ))
        };
        assert_eq!(
            nats(2, "orders").listener_replacement_compatibility(&nats(1, "orders")),
            ListenerReplacementCompatibility::Reuse
        );
        assert_eq!(
            nats(1, "orders").listener_replacement_compatibility(&nats(3, "orders")),
            ListenerReplacementCompatibility::Reuse
        );
        assert_eq!(
            nats(2, "orders").listener_replacement_compatibility(&nats(2, "other")),
            ListenerReplacementCompatibility::Incompatible
        );

        let mqtt = |instances: u64, session: MqttSession, qos: MqttQos, explicit_id: bool| {
            let entries = if explicit_id {
                vec![ClientConfigEntry {
                    key: "client_id".to_string(),
                    value: "fixed-{{instance}}".to_string(),
                }]
            } else {
                vec![]
            };
            IngestorConnectorPlan::Mqtt(MqttIngestorStartPlan::Topic(MqttTopicIngestorStartPlan {
                client: client(entries),
                topic: named("sensors/#"),
                instances: NonZeroU64::new(instances).assured("nonzero"),
                session,
                qos,
                acknowledgement: None,
            }))
        };
        assert_eq!(
            mqtt(3, MqttSession::Clean, MqttQos::Qos0, false).listener_replacement_compatibility(
                &mqtt(2, MqttSession::Clean, MqttQos::Qos0, false)
            ),
            ListenerReplacementCompatibility::Reuse
        );
        assert_eq!(
            mqtt(2, MqttSession::Clean, MqttQos::Qos0, false).listener_replacement_compatibility(
                &mqtt(1, MqttSession::Clean, MqttQos::Qos0, false)
            ),
            ListenerReplacementCompatibility::OverlapHandover
        );
        assert_eq!(
            mqtt(1, MqttSession::Clean, MqttQos::Qos0, false).listener_replacement_compatibility(
                &mqtt(2, MqttSession::Clean, MqttQos::Qos0, false)
            ),
            ListenerReplacementCompatibility::OverlapHandover
        );
        assert_eq!(
            mqtt(2, MqttSession::Clean, MqttQos::Qos0, true).listener_replacement_compatibility(
                &mqtt(1, MqttSession::Clean, MqttQos::Qos0, true)
            ),
            ListenerReplacementCompatibility::Reuse
        );
        assert_eq!(
            mqtt(2, MqttSession::Persistent, MqttQos::Qos1, false)
                .listener_replacement_compatibility(&mqtt(
                    1,
                    MqttSession::Persistent,
                    MqttQos::Qos1,
                    false
                )),
            ListenerReplacementCompatibility::Incompatible
        );
    }
}
