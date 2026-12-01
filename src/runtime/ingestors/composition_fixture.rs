//! A node that composes scripted ingestors through the production path and hosts them.
//!
//! Layer: test harness.
//! - **Owns.** One installed domain whose ingestor's routes end at a channel, the start plans that
//!   open a scripted connector of a declared entity, and the production host a composed unit runs
//!   under.
//! - **Depends on.** The production composition path, host and quiesce control, the entrypoint
//!   fixture that plans and binds an ingestor's routes, and the scripted connectors.
//! - **Must not know.** Broker drivers, relays, or a cluster.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::marker::PhantomData;

use nervix_connector::{IngestorConnector, IngestorHost};
use nervix_connector_fake::{
    FakeEntityIngestor, FakeIngestor, FakeIngestorEntity, FakeIngestorPlan, FakeMessage,
};
use nervix_models::{
    CreateClientZeroMq, DomainClockPeriod, IngestAcknowledgement, IngestQuiesceMode,
    ProcessorOutputs, RetryPolicy, ZeroMqIngestMode, ZeroMqIngestor, ZeroMqPullIngestor,
};

use super::{
    super::*,
    IngestorStartError,
    composition::{
        BrokerLoop, ComposedUnit, IngestorComposition, NoClient, PacedLoop, PolledIngestor,
    },
    connector::{
        IngestorStart, RuntimeIngestorHost, RuntimeIngestorHostSpec, cadence::IngestorRetryCadence,
    },
};

/// The one field of the relay the fixture's ingestor feeds.
const FIELDS: &[(&str, ParseAsType)] = &[("value", ParseAsType::I64)];

/// The delivery mode a scripted start plan declares.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FakeMode {
    NoAck,
    AckSequential,
}

/// A start plan that opens the scripted ingestor of the entity `E` under the host loop `L`.
pub(super) struct FakeStartPlan<E, L> {
    connector: FakeIngestorPlan,
    instances: NonZeroU64,
    mode: FakeMode,
    retry: RetryPolicy,
    every: DomainClockPeriod,
    composed: PhantomData<(E, fn() -> L)>,
}

impl<E, L> FakeStartPlan<E, L> {
    /// A plan whose unit opens `ingestor`.
    pub(super) fn opening(ingestor: FakeIngestor) -> Self {
        Self::opening_instance(0, NonZeroU64::MIN, ingestor)
    }

    /// A plan of `instances` units, of which the unit `index` opens `ingestor`.
    pub(super) fn opening_instance(
        index: u64,
        instances: NonZeroU64,
        ingestor: FakeIngestor,
    ) -> Self {
        Self {
            connector: FakeIngestorPlan::new(BTreeMap::from([(index, Ok(ingestor))])),
            instances,
            mode: FakeMode::NoAck,
            retry: RetryPolicy {
                backoff: "10ms".to_string(),
                max_backoff: "100ms".to_string(),
            },
            every: "1s"
                .parse()
                .assured("the fixture cadence is a positive duration"),
            composed: PhantomData,
        }
    }

    pub(super) fn in_mode(mut self, mode: FakeMode) -> Self {
        self.mode = mode;
        self
    }

    pub(super) fn polled_every(mut self, every: DomainClockPeriod) -> Self {
        self.every = every;
        self
    }
}

impl<E> IngestorComposition for FakeStartPlan<E, BrokerLoop>
where
    E: FakeIngestorEntity,
{
    type Connector = FakeEntityIngestor<E>;
    type Loop = BrokerLoop;
    type Client = NoClient;

    fn instances(&self) -> NonZeroU64 {
        self.instances
    }

    fn acknowledgement(&self) -> IngestAcknowledgement<'_> {
        match self.mode {
            FakeMode::NoAck => IngestAcknowledgement::Unacknowledged,
            FakeMode::AckSequential => IngestAcknowledgement::Sequential {
                timeout: "30s",
                retry: &self.retry,
            },
        }
    }

    async fn connector_plan(
        self,
        _unit: &ComposedUnit<'_>,
        _client: NoClient,
        _host: &IngestorHost,
    ) -> error_stack::Result<FakeIngestorPlan, IngestorStartError> {
        Ok(self.connector)
    }
}

impl<E> PolledIngestor for FakeStartPlan<E, PacedLoop> {
    fn every(&self) -> DomainClockPeriod {
        self.every
    }
}

impl<E> IngestorComposition for FakeStartPlan<E, PacedLoop>
where
    E: FakeIngestorEntity,
{
    type Connector = FakeEntityIngestor<E>;
    type Loop = PacedLoop;
    type Client = NoClient;

    async fn connector_plan(
        self,
        _unit: &ComposedUnit<'_>,
        _client: NoClient,
        _host: &IngestorHost,
    ) -> error_stack::Result<FakeIngestorPlan, IngestorStartError> {
        Ok(self.connector)
    }
}

/// The transport message a scripted ingestor reads as the row whose `value` is `value`.
pub(super) fn message(value: u64) -> FakeMessage {
    FakeMessage::new(value, payload(value))
}

/// The payload the fixture's codec decodes into the row whose `value` is `value`.
pub(super) fn payload(value: u64) -> Vec<u8> {
    format!(r#"{{"value":{value}}}"#).into_bytes()
}

/// A node with one installed domain, whose planned ingestor `source` decodes JSON payloads into
/// rows its one route hands to a channel.
pub(super) struct ComposingNode {
    pub(super) runtime: Runtime,
    pub(super) domain: DomainName,
    plan: Arc<IngestorStartPlan>,
    routes: Arc<BoundIngestorRoutes>,
    codec: Arc<CompiledCodec>,
    entry: mpsc::Sender<EntrypointInput>,
    delivered: mpsc::Receiver<EntrypointInput>,
}

impl ComposingNode {
    /// A node whose resolver is installed, as every node that starts ingestors has one.
    pub(super) async fn resolving() -> Self {
        let dns = nervix_dns::DnsResolver::load(
            nervix_dns::DnsConfiguration::system(),
            nervix_dns::DnsSettings::default(),
        )
        .await
        .assured("the host's resolver configuration loads");
        let environment = RuntimeEnvironment {
            dns: Some(dns),
            ..RuntimeEnvironment::transient(Executor::default())
        };
        Self::installed(
            Runtime::with_environment(environment, RuntimeSettings::default())
                .assured("a runtime without persistence builds"),
        )
    }

    /// A node that runs without a resolver.
    pub(super) fn without_resolver() -> Self {
        Self::installed(Runtime::default())
    }

    fn installed(runtime: Runtime) -> Self {
        let domain = domain("composing");
        let relay = named::<RelayName>("events");
        let fixture = EntrypointTestDomain {
            relays: &["events"],
            fields: FIELDS,
            branch_fields: &[],
        };
        let plan = fixture
            .plan(
                &domain,
                vec![
                    Model::ClientZeroMq(CreateClientZeroMq {
                        labels: Default::default(),
                        name: named("upstream"),
                        mount: None,
                        config: Vec::new(),
                    }),
                    Model::Ingestor(CreateIngestor {
                        labels: Default::default(),
                        name: named("source"),
                        output_routes: with_inherit_all(ProcessorOutputs::single(relay.clone()))
                            .with_flush_policy(FlushPolicy::Immediate)
                            .with_parametrization(RouteParametrization::Unparametrized),
                        input: nervix_models::IngestorInput::Transport(
                            nervix_models::TransportIngestorInput {
                                source: IngestorEntity::ZeroMq(ZeroMqIngestor::Pull(
                                    ZeroMqPullIngestor {
                                        client: named("upstream"),
                                        mode: ZeroMqIngestMode::NoAck,
                                        rate_limits: nervix_models::RateLimits::NONE,
                                        quiesce: IngestQuiesceMode::Suspend,
                                    },
                                )),
                                codec: named("payload_codec"),
                            },
                        ),
                        timestamp_source: None,
                        general_error_policy: GeneralErrorPolicy::Log,
                        filter_where: None,
                    }),
                ],
            )
            .ingestor(&named("source"), Unit::SINGLE)
            .cloned()
            .assured("the fixture schedules the ingestor");
        let codec = fixture.codec();
        let relay_schemas = HashMap::from_iter([(relay.clone(), fixture.relay_schema())]);
        let relay_parametrizations =
            HashMap::from_iter([(relay, ResolvedParametrization::unparametrized())]);
        let routing = DomainRoutingSnapshot {
            relay_schemas,
            relay_parametrizations,
            ..DomainRoutingSnapshot::default()
        };
        let routes =
            ExecutionBuildDeps::from_routing(&domain, &routing, nervix_vm::VmSettings::default())
                .bind_ingestor(&plan.ingestor, &codec.schema())
                .assured("the fixture's route binds")
                .routes;
        runtime.sync_domains(&BTreeMap::from([(
            domain.clone(),
            unpaced_domain_state(domain.as_str()),
        )]));
        runtime
            .inner
            .domain_routings
            .insert(domain.clone(), StdArc::new(ArcSwap::from_pointee(routing)));
        // Wide enough that no scripted input of a check waits for the check to take its rows.
        let (entry, delivered) = mpsc::channel(64);
        Self {
            runtime,
            domain,
            plan,
            routes,
            codec,
            entry,
            delivered,
        }
    }

    /// The unit every start plan of this node is composed for.
    pub(super) fn ingestor(&self) -> &IngestorSpec {
        &self.plan.ingestor
    }

    /// A quiesce control of the fixture's ingestor whose declared mode is `mode`.
    pub(super) fn quiesce(&self, mode: IngestQuiesceMode) -> Arc<IngestorQuiesceControl> {
        test_ingestor_quiesce_control(&self.runtime, &self.domain, &self.ingestor().name, mode)
    }

    /// Composes `plan` for the fixture's unit, as a node that starts it does.
    pub(super) async fn compose<P>(&self, plan: P) -> IngestorStart
    where
        P: IngestorComposition,
    {
        let composed = self.runtime.compose_ingestor(plan, self.ingestor()).await;
        match composed {
            Ok(start) => start,
            Err(report) => panic!("the scripted unit composes: {report:#}"),
        }
    }

    /// The production host the unit composed as `start` runs under, taking in what it reads through
    /// `quiesce` until `shutdown` turns true, and the instance it runs.
    pub(super) fn host<P>(
        &self,
        start: IngestorStart,
        quiesce: Arc<IngestorQuiesceControl>,
        shutdown: watch::Receiver<bool>,
    ) -> HostedUnit
    where
        P: IngestorComposition,
    {
        let IngestorStart {
            instance,
            intake,
            retry,
            connector_host,
            ..
        } = start;
        let ingestor = self.ingestor();
        let host = RuntimeIngestorHost::new(RuntimeIngestorHostSpec {
            kind: P::Connector::KIND,
            handles: self
                .runtime
                .ingest_task_handles(&self.domain, &ingestor.name, ingestor.unit)
                .assured("the fixture installs its domain's clock"),
            runtime: self.runtime.clone(),
            domain: self.domain.clone(),
            ingestor: ingestor.name.clone(),
            timestamp_source: None,
            output_routes: self.routes.clone(),
            filter_where: None,
            codec: self.codec.clone(),
            metrics: self
                .runtime
                .inner
                .metrics
                .resolve_unit_node_message_metrics(
                    &self.domain,
                    ModelKind::Ingestor,
                    &ModelName::from(&ingestor.name),
                    ingestor.unit,
                    None,
                    "received",
                ),
            parametrized_senders: HashMap::from_iter([(named("events"), self.entry.clone())]),
            quiesce,
            shutdown,
            unit: ingestor.unit,
            readiness: self.runtime.prepare_ingestor_readiness(
                &self.domain,
                &ingestor.name,
                ingestor.unit,
            ),
            intake,
            retry: IngestorRetryCadence::new(
                retry,
                nervix_connector::RetryBackoffSettings::default(),
            ),
            general_error_policy: GeneralErrorPolicy::Log,
            rate_limit: None,
            connector_host,
        });
        HostedUnit { instance, host }
    }

    /// The `value` of every row delivered so far, whose acknowledgements succeed.
    pub(super) fn delivered_now(&mut self) -> Vec<i64> {
        let mut values = Vec::new();
        while let Ok(batch) = self.delivered.try_recv() {
            take_values(batch, &mut values);
        }
        values
    }

    /// The `value` of every delivered row until `rows` have arrived, whose acknowledgements
    /// succeed.
    pub(super) async fn delivered(&mut self, rows: usize) -> Vec<i64> {
        let mut values = Vec::with_capacity(rows);
        while values.len() < rows {
            nervix_primitives::task::consume_budget().await;
            let batch = self
                .delivered
                .recv()
                .await
                .assured("the fixture keeps the sender its hosts deliver through");
            take_values(batch, &mut values);
        }
        values
    }
}

/// Adds the `value` of every row of `batch` to `values`, and acknowledges its rows.
fn take_values(batch: EntrypointInput, values: &mut Vec<i64>) {
    for row in 0..batch.batch.batch().num_rows() {
        let value = batch
            .batch
            .value(row, "value")
            .assured("a delivered row reads its own field");
        match value {
            Some(RuntimeValue::I64(value)) => values.push(value),
            other => panic!("the relay's `value` is a required I64: {other:?}"),
        }
    }
    for ack in &batch.acks {
        ack.ack_success();
    }
}

/// A composed unit and the production host it runs under.
pub(super) struct HostedUnit {
    pub(super) instance: Box<dyn super::connector::IngestorInstance>,
    pub(super) host: RuntimeIngestorHost,
}
