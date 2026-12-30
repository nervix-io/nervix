//! The one path that composes an ingestor unit from its start plan.
//!
//! Layer: data plane.
//!
//! - **Owns.** The steps every unit is composed in, and their order: parsing the acknowledgement
//!   its delivery mode declares, refusing a node without the resolver its entity requires,
//!   rendering the client its connector reads through, preparing what its connector reaches on
//!   this node, converting its start plan to its connector's plan, opening the connector, and
//!   pairing the opened connector with the host loop and the intake its entity declares.
//! - **Depends on.** The connector ingestor contract, the host policy each entity declares, the
//!   host loops, and the conversion each start plan supplies.
//! - **Must not know.** Any one connector, its driver or its configuration, how a loop drives an
//!   instance, Plexus parsing, registry validation, or placement computation.
//!
//! How the host runs an ingestor is declared once, with the entity in the vocabulary. The path
//! reads that declaration through the kind of the connector it opens, so a start plan states none
//! of it, and a plan paired with a loop its entity does not declare does not compile.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        lifecycle,
        reason = "a unit is composed once, before its connector admits anything"
    )
)]

use std::{
    any::Any,
    future::{self, Future},
};

use error_stack::ResultExt as _;
use nervix_connector::{
    BrokerIngestorConnector, ClientResourceMounts, IngestorAckPolicy, IngestorConnector,
    IngestorHost, IngestorPlan, PacedIngestorConnector, ResolvedClientConfig,
};
use nervix_models::{DeclaredPolls, DomainClockPeriod, IngestorDrive};

use super::{
    super::*,
    IngestorConnectorStartError, IngestorStartError,
    connector::{
        BrokerIngestorInstance, BrokerIngestorPolicy, IngestorInstance, IngestorIntakePolicy,
        IngestorStart, PacedIngestorInstance, RuntimeIngestorHost, cadence::IngestorRetryCadence,
    },
    connector_host::IngestorEntityServices,
    domain_offsets::UnitDomainOffsets,
};
use crate::registry::BrokerAcknowledgement;

/// One entity's start plan, as the composition path starts a unit of it.
///
/// A plan supplies only what its statement decided and what is particular to its connector: the
/// client it reads through, the services it reaches beyond the ones every connector shares, and the
/// conversion to its connector's own plan.
pub(super) trait IngestorComposition<Host = RuntimeIngestorHost>:
    Sized + Send + Sync
{
    /// The connector that serves the entity.
    type Connector: IngestorConnector;
    /// The host loop that drives the connector.
    type Loop: IngestorLoop<Self, Host>;
    /// The client the connector reads through, as this node renders it for a unit.
    type Client: IngestorClient<Self>;

    /// How many units the statement runs.
    fn instances(&self) -> NonZeroU64 {
        NonZeroU64::MIN
    }

    /// The acknowledgement the statement's delivery mode declares for what the host loop takes in.
    fn acknowledgement(&self) -> IngestorAckPolicy {
        IngestorAckPolicy::None
    }

    /// The most bytes one value of a payload may take while the host decodes it, which a
    /// statement whose codec reads its payloads value by value declares.
    fn value_limit(&self) -> Option<ValueLimit> {
        None
    }

    /// What this node prepares for the unit's connector beyond the services every connector shares.
    fn services(
        &self,
        _unit: &ComposedUnit<'_>,
    ) -> impl Future<Output = error_stack::Result<UnitServices, IngestorStartError>> + Send {
        future::ready(Ok(UnitServices::default()))
    }

    /// Converts this start plan to the plan its connector opens, which its connector may prepare
    /// through the unit's `host`.
    fn connector_plan(
        self,
        unit: &ComposedUnit<'_>,
        client: Self::Client,
        host: &IngestorHost,
    ) -> impl Future<
        Output = error_stack::Result<
            <Self::Connector as IngestorConnector>::Plan,
            IngestorStartError,
        >,
    > + Send;
}

impl<Maximum: Into<NonZeroU64>> BrokerAcknowledgement<Maximum> {
    /// The parsed broker policy uses an addressable window when the host runs it.
    pub(super) fn host_policy(self) -> IngestorAckPolicy {
        match self {
            Self::Sequential { timeout, retry } => IngestorAckPolicy::Sequential { timeout, retry },
            Self::Parallel {
                max,
                batch_timeout,
                timeout,
                retry,
            } => IngestorAckPolicy::Parallel {
                max_in_flight: addressable_count(max.into()),
                batch_timeout,
                timeout,
                retry,
            },
        }
    }

    /// The most deliveries an instance holds unacknowledged under this policy, which is also the
    /// most one of its reads takes: `ACK PARALLEL`'s `MAX`, or one under `ACK SEQUENTIAL`.
    pub(super) fn window(self) -> NonZeroUsize {
        match self {
            Self::Sequential { .. } => NonZeroUsize::MIN,
            Self::Parallel { max, .. } => addressable_count(max.into()),
        }
    }
}

/// The unit a start plan is composed for.
pub(super) struct ComposedUnit<'a> {
    pub(super) runtime: &'a Runtime,
    pub(super) ingestor: &'a IngestorSpec,
    /// The acknowledgement its delivery mode declares, parsed into the policy its loop runs.
    pub(super) acknowledgement: IngestorAckPolicy,
}

/// What a unit's start plan prepared on this node beyond the services every connector shares.
#[derive(Default)]
pub(super) struct UnitServices {
    /// The offsets a unit that keeps its positions in its domain reads and commits, which the
    /// connector reaches through its handle.
    pub(super) domain_offsets: Option<UnitDomainOffsets>,
    /// The signaling protocol the domain compiled for a unit that names one, as the shared value
    /// its connector reads through its handle.
    pub(super) signaling_protocol: Option<Box<dyn Any + Send + Sync>>,
    /// The retirement the unit's instance owes its broker session, which its connector takes
    /// through its handle.
    pub(super) session_retirement: Option<nervix_connector::SessionRetirement>,
}

/// The client a unit's connector reads through, as this node renders it.
pub(super) trait IngestorClient<P>: Sized + Send {
    /// Renders the client `plan` declares for the unit of `ingestor`.
    fn render(
        plan: &P,
        runtime: &Runtime,
        ingestor: &IngestorSpec,
    ) -> impl Future<Output = error_stack::Result<Self, IngestorStartError>> + Send;

    /// The resource mounts the unit's configuration reads its files from, held for as long as the
    /// unit runs.
    fn mounts(&self, ingestor: &IngestorSpec) -> Option<Arc<ClientResourceMounts>>;
}

/// A client whose configuration is rendered for the unit that connects.
impl<P> IngestorClient<P> for ResolvedClientConfig
where
    P: IngestorComposition + ClientIngestorPlan,
{
    async fn render(
        plan: &P,
        runtime: &Runtime,
        ingestor: &IngestorSpec,
    ) -> error_stack::Result<Self, IngestorStartError> {
        let client = plan.client();
        runtime
            .resolve_connector_client_config(
                &ingestor.domain,
                P::Connector::KIND.connector(),
                client.mount.as_ref(),
                &client.config,
                ingestor.instance_index(),
            )
            .change_context_lazy(|| ingestor.initialize_failure())
    }

    fn mounts(&self, _ingestor: &IngestorSpec) -> Option<Arc<ClientResourceMounts>> {
        self.mounts.clone()
    }
}

/// The client of an entity that reads through none, because this node's own listeners hand it its
/// input.
pub(super) struct NoClient;

impl<P> IngestorClient<P> for NoClient
where
    P: Sync,
{
    async fn render(
        _plan: &P,
        _runtime: &Runtime,
        _ingestor: &IngestorSpec,
    ) -> error_stack::Result<Self, IngestorStartError> {
        Ok(Self)
    }

    fn mounts(&self, _ingestor: &IngestorSpec) -> Option<Arc<ClientResourceMounts>> {
        None
    }
}

/// The host loop that drives the connectors of one family.
pub(super) trait IngestorLoop<P, Host = RuntimeIngestorHost>: Sized + Send
where
    P: IngestorComposition<Host>,
{
    /// The loop of one unit of `plan`, as the entity of `P` declares it. Pairing a loop with an
    /// entity that declares another one fails to compile.
    fn of(plan: &P) -> Self;

    /// Pairs the opened `connector` with this loop, for the host to start.
    fn instance(
        self,
        connector: P::Connector,
        unit: &ComposedUnit<'_>,
    ) -> error_stack::Result<Box<dyn IngestorInstance<Host>>, IngestorStartError>;
}

/// Proves at compile time that a composed ingestor connector exposes the exact same declaration
/// that the vocabulary reaches through its `ConnectorKind`.
const fn assert_ingestor_declarations<C: IngestorConnector>() {
    assert!(
        C::DEFINED_NAMES.const_eq(&nervix_models::defined_names(C::KIND.connector())),
        "composed ingestor connector declarations must match the vocabulary declaration for its \
         connector"
    );
}

/// The loop that reads one batch after another.
pub(super) struct BrokerLoop;

impl<P> IngestorLoop<P> for BrokerLoop
where
    P: IngestorComposition,
    P::Connector: BrokerIngestorConnector,
{
    fn of(_plan: &P) -> Self {
        const {
            assert!(
                matches!(
                    nervix_models::IngestorEntityCapabilities::of(P::Connector::KIND)
                        .host
                        .drive,
                    IngestorDrive::Reads { .. }
                ),
                "the broker loop runs an entity whose declared policy has the host read it"
            );
        }
        Self
    }

    fn instance(
        self,
        connector: P::Connector,
        unit: &ComposedUnit<'_>,
    ) -> error_stack::Result<Box<dyn IngestorInstance>, IngestorStartError> {
        let capabilities = nervix_models::IngestorEntityCapabilities::of(P::Connector::KIND);
        let delivery = match unit.acknowledgement {
            IngestorAckPolicy::None => nervix_models::IngestDeliveryKind::NoAck,
            IngestorAckPolicy::Sequential { .. } => {
                nervix_models::IngestDeliveryKind::AckSequential
            }
            IngestorAckPolicy::Parallel { .. } => nervix_models::IngestDeliveryKind::AckParallel,
        };
        let policy = BrokerIngestorPolicy::new(
            unit.acknowledgement,
            capabilities.position_class,
            unit.runtime.inner.data_plane,
        )
        .with_rate_limit_return(capabilities.rate_limit.supports_return(delivery));
        Ok(Box::new(BrokerIngestorInstance { connector, policy }))
    }
}

/// A start plan whose statement names the domain cadence the host polls on.
pub(super) trait PolledIngestor {
    /// The period of the cadence, as the statement's `EVERY` writes it.
    fn every(&self) -> DomainClockPeriod;
}

/// The loop that polls once for each occurrence of a domain cadence.
pub(super) struct PacedLoop {
    every: DomainClockPeriod,
    declared: DeclaredPolls,
}

impl<P> IngestorLoop<P> for PacedLoop
where
    P: IngestorComposition + PolledIngestor,
    P::Connector: PacedIngestorConnector,
{
    fn of(plan: &P) -> Self {
        let declared = const {
            match nervix_models::IngestorEntityCapabilities::of(P::Connector::KIND)
                .host
                .drive
            {
                IngestorDrive::Polls(polls) => {
                    assert!(
                        polls.batch.most_messages(u64::MAX) > 0,
                        "an intake batch of an entity the host polls holds a message"
                    );
                    polls
                }
                IngestorDrive::Reads { .. } | IngestorDrive::Requests | IngestorDrive::Sessions => {
                    panic!(
                        "the paced loop runs an entity whose declared policy has the host poll it"
                    )
                }
            }
        };
        Self {
            every: plan.every(),
            declared,
        }
    }

    fn instance(
        self,
        connector: P::Connector,
        unit: &ComposedUnit<'_>,
    ) -> error_stack::Result<Box<dyn IngestorInstance>, IngestorStartError> {
        let Self { every, declared } = self;
        let cadence = unit
            .runtime
            .bind_domain_cadence(
                &unit.ingestor.domain,
                every,
                DomainCadenceStart::from(declared.first),
            )
            .change_context_lazy(|| unit.ingestor.initialize_failure())?;
        let group = unit.runtime.inner.data_plane.ingest_group_max_rows();
        let intake_batch = NonZeroUsize::new(declared.batch.most_messages(group).arch_into())
            .assured(
                "an entity declares a positive intake batch and a node's ingest group holds rows",
            );
        Ok(Box::new(PacedIngestorInstance {
            connector,
            cadence,
            intake_batch,
        }))
    }
}

/// The loop of an entity whose requests arrive through the node's listeners or client sessions.
pub(super) struct RequestLoop;

impl<P, Host: 'static> IngestorLoop<P, Host> for RequestLoop
where
    P: IngestorComposition<Host>,
    P::Connector: IngestorInstance<Host>,
{
    fn of(_plan: &P) -> Self {
        const {
            assert!(
                matches!(
                    nervix_models::IngestorEntityCapabilities::of(P::Connector::KIND)
                        .host
                        .drive,
                    IngestorDrive::Requests | IngestorDrive::Sessions
                ),
                "the request loop runs an entity fed by listeners or client sessions"
            );
        }
        Self
    }

    fn instance(
        self,
        connector: P::Connector,
        _unit: &ComposedUnit<'_>,
    ) -> error_stack::Result<Box<dyn IngestorInstance<Host>>, IngestorStartError> {
        Ok(Box::new(connector))
    }
}

impl Runtime {
    /// Composes the unit of `ingestor` that `plan` starts, and opens its connector.
    ///
    /// Nothing is registered here, so a unit that cannot start leaves nothing running behind it.
    pub(super) async fn compose_ingestor<P, Host>(
        &self,
        plan: P,
        ingestor: &IngestorSpec,
    ) -> error_stack::Result<IngestorStart<Host>, IngestorStartError>
    where
        P: IngestorComposition<Host>,
    {
        const {
            assert_ingestor_declarations::<P::Connector>();
        }
        let declared = nervix_models::IngestorEntityCapabilities::of(P::Connector::KIND);
        let acknowledgement = plan.acknowledgement();
        let unit = ComposedUnit {
            runtime: self,
            ingestor,
            acknowledgement,
        };
        // The connector takes the resolver from its handle when it dials; a node without one
        // refuses the start here, before anything of the connector runs.
        if declared.host.resolver.is_required() && self.dns().is_none() {
            return Err(
                ingestor.connector_start_failure(IngestorConnectorStartError::NodeDnsUnavailable)
            );
        }
        let client = P::Client::render(&plan, self, ingestor).await?;
        let client_mounts = client.mounts(ingestor);
        let UnitServices {
            domain_offsets,
            signaling_protocol,
            session_retirement,
        } = plan.services(&unit).await?;
        let (offset_service, offset_originator) = match domain_offsets {
            Some(UnitDomainOffsets {
                service,
                originator,
            }) => (Some(service), Some(originator)),
            None => (None, None),
        };
        let connector_host = self.ingestor_connector_host(
            ingestor,
            IngestorEntityServices {
                domain_offsets: offset_service,
                signaling_protocol,
                session_retirement,
            },
        );
        let host_loop = P::Loop::of(&plan);
        let instances = plan.instances();
        let value_limit = plan.value_limit();
        let plan = IngestorPlan {
            connector: plan
                .connector_plan(&unit, client, connector_host.handle())
                .await?,
            capabilities: ingestor.ingestor_capabilities(instances, acknowledgement.support()),
            acknowledgement,
        };
        let connector = P::Connector::open(
            plan.connector,
            connector_host.handle(),
            ingestor.instance_index(),
        )
        .await
        .change_context_lazy(|| ingestor.initialize_failure())?;
        let instance = host_loop.instance(connector, &unit)?;
        Ok(IngestorStart {
            instance,
            intake: IngestorIntakePolicy::declared(declared, acknowledgement)
                .bounding_values(value_limit),
            retry: IngestorRetryCadence::policy(acknowledgement, self.inner.data_plane),
            client_mounts,
            domain_offsets: offset_originator,
            connector_host,
        })
    }

    /// Composes the unit of `ingestor` that the transport plan `plan` starts. An input plan's kind
    /// selects a connector here alone.
    pub(super) async fn compose_transport(
        &self,
        plan: IngestorConnectorPlan,
        ingestor: &IngestorSpec,
    ) -> error_stack::Result<IngestorStart, IngestorStartError> {
        match plan {
            IngestorConnectorPlan::Http(HttpIngestorStartPlan::Request(plan)) => {
                self.compose_ingestor(plan, ingestor).await
            }
            IngestorConnectorPlan::Http(HttpIngestorStartPlan::Endpoint(plan)) => {
                self.compose_ingestor(plan, ingestor).await
            }
            IngestorConnectorPlan::Kafka(KafkaIngestorStartPlan::Topic(plan)) => {
                self.compose_ingestor(plan, ingestor).await
            }
            IngestorConnectorPlan::Pulsar(PulsarIngestorStartPlan::Topic(plan)) => {
                self.compose_ingestor(plan, ingestor).await
            }
            IngestorConnectorPlan::Mqtt(MqttIngestorStartPlan::Topic(plan)) => {
                self.compose_ingestor(plan, ingestor).await
            }
            IngestorConnectorPlan::Nats(NatsIngestorStartPlan::Subject(plan)) => {
                self.compose_ingestor(plan, ingestor).await
            }
            IngestorConnectorPlan::Nats(NatsIngestorStartPlan::Stream(plan)) => {
                self.compose_ingestor(plan, ingestor).await
            }
            IngestorConnectorPlan::RabbitMq(RabbitMqIngestorStartPlan::Queue(plan)) => {
                self.compose_ingestor(plan, ingestor).await
            }
            IngestorConnectorPlan::Redis(RedisIngestorStartPlan::PubSub(plan)) => {
                self.compose_ingestor(plan, ingestor).await
            }
            IngestorConnectorPlan::Prometheus(PrometheusIngestorStartPlan::Query(plan)) => {
                self.compose_ingestor(plan, ingestor).await
            }
            IngestorConnectorPlan::ZeroMq(ZeroMqIngestorStartPlan::Pull(plan)) => {
                self.compose_ingestor(plan, ingestor).await
            }
            IngestorConnectorPlan::Sqs(SqsIngestorStartPlan::Queue(plan)) => {
                self.compose_ingestor(plan, ingestor).await
            }
            IngestorConnectorPlan::Websockets(WebsocketsIngestorStartPlan::Connection(plan)) => {
                self.compose_ingestor(plan, ingestor).await
            }
            IngestorConnectorPlan::Websockets(WebsocketsIngestorStartPlan::Endpoint(plan)) => {
                self.compose_ingestor(plan, ingestor).await
            }
            IngestorConnectorPlan::Syslog(SyslogIngestorStartPlan::Listener(plan)) => {
                self.compose_ingestor(plan, ingestor).await
            }
        }
    }
}
