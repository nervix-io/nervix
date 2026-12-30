//! A node that composes scripted ingestors through the production path and hosts them.
//!
//! Layer: test harness.
//! - **Owns.** One installed domain whose ingestor's routes end at a channel, the start plans that
//!   open a scripted connector of a declared entity, the domain offsets such a plan keeps its unit's
//!   positions in, the production host a composed unit runs under, and the copies of the unit that a
//!   change stops and starts under its hold.
//! - **Depends on.** The production composition path, host and quiesce control, the stop of a unit,
//!   the holds of the entity gate, the replicated offset state, the entrypoint fixture that plans and
//!   binds an ingestor's routes, and the scripted connectors.
//! - **Must not know.** Broker drivers, relays, or a cluster.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{convert::Infallible, marker::PhantomData};

use nervix_connector::{IngestorAckPolicy, IngestorConnector, IngestorHost, ParsedRetryPolicy};
use nervix_connector_fake::{
    FakeEntityIngestor, FakeIngestor, FakeIngestorEntity, FakeIngestorPlan, FakeMessage,
};
use nervix_models::{
    CheckpointLineage, ClusterSchedule, CodecJaqFormat, CodecJaqTransformations, CodecWireFormat,
    CreateClientZeroMq, CreateCodec, DomainClockPeriod, IngestQuiesceMode, IngestQuiesceOverflow,
    IngestorPayloadField, ProcessorOutputs, RateLimitBehavior, ResolvedCodecWireFormat,
    ZeroMqIngestMode, ZeroMqIngestor, ZeroMqPullIngestor,
};
use nervix_rate_limit::Quota;

use super::{
    super::{domain_stop::StopTeardown, *},
    IngestorStartError,
    composition::{
        BrokerLoop, ComposedUnit, IngestorComposition, NoClient, PacedLoop, PolledIngestor,
        UnitServices,
    },
    connector::{
        IngestorStart, RuntimeIngestorHost, RuntimeIngestorHostSpec, StartedIngestor,
        cadence::IngestorRetryCadence,
    },
    domain_offsets::{KeptOffsets, UnitDomainOffsets},
};
use crate::{
    registry::{PlannedClusterRevision, RateLimitCharge, RateLimitClausePlan},
    runtime::test_fixtures::leave_test_units_unowned,
};

/// The one field of the relay the fixture's ingestor feeds.
const FIELDS: &[(&str, ParseAsType)] = &[("value", ParseAsType::I64)];

/// The topic a scripted unit that keeps its positions in its domain reads.
pub(super) const OFFSET_TOPIC: &str = "events";

/// The node every fixture runs as, where a check binds domain offsets.
pub(super) const LOCAL_NODE: &str = "node-1";

/// How long a hold lasts that its check ends. Shuttle completes a sleep of less than a year at once,
/// and a hold that lasts longer reaches its deadline in no check.
pub(super) const UNTIL_RELEASED: Duration = Duration::from_secs(2 * 366 * 24 * 60 * 60);

/// The delivery mode a scripted start plan declares.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FakeMode {
    NoAck,
    AckSequential,
    #[cfg(feature = "shuttle")]
    AckParallel {
        max: NonZeroUsize,
    },
}

/// Where a scripted start plan keeps its unit's positions.
#[derive(Debug)]
enum FakeOffsets {
    /// On the transport alone.
    Transport,
    /// In its domain, whose offsets the schedule has this node originate.
    Placed(Option<ClusterNodeName>),
    /// In its domain, whose offsets the check bound, so the unit needs no cluster to start on them.
    Bound(KafkaOffsetStateOriginator),
}

/// A start plan that opens the scripted ingestor of the entity `E` under the host loop `L`.
pub(super) struct FakeStartPlan<E, L> {
    connector: FakeIngestorPlan,
    instances: NonZeroU64,
    mode: FakeMode,
    offsets: FakeOffsets,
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
            offsets: FakeOffsets::Transport,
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

    /// Keeps the unit's positions in its domain, whose offsets the schedule has `node` originate.
    pub(super) fn keeping_offsets_on(mut self, node: Option<ClusterNodeName>) -> Self {
        self.offsets = FakeOffsets::Placed(node);
        self
    }

    /// Keeps the unit's positions in its domain, which the unit commits through `originator`.
    pub(super) fn committing_through(mut self, originator: KafkaOffsetStateOriginator) -> Self {
        self.offsets = FakeOffsets::Bound(originator);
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

    fn acknowledgement(&self) -> IngestorAckPolicy {
        match self.mode {
            FakeMode::NoAck => IngestorAckPolicy::None,
            FakeMode::AckSequential => IngestorAckPolicy::Sequential {
                timeout: Duration::from_secs(30),
                retry: ParsedRetryPolicy {
                    backoff: Duration::from_millis(10),
                    max_backoff: Duration::from_millis(100),
                },
            },
            #[cfg(feature = "shuttle")]
            FakeMode::AckParallel { max } => IngestorAckPolicy::Parallel {
                max_in_flight: max,
                batch_timeout: Duration::from_secs(30),
                timeout: Duration::from_secs(30),
                retry: ParsedRetryPolicy {
                    backoff: Duration::from_millis(10),
                    max_backoff: Duration::from_millis(100),
                },
            },
        }
    }

    async fn services(
        &self,
        unit: &ComposedUnit<'_>,
    ) -> error_stack::Result<UnitServices, IngestorStartError> {
        let kept = KeptOffsets {
            topic: OFFSET_TOPIC,
            instances: self.instances,
            originating_node: match &self.offsets {
                FakeOffsets::Placed(node) => node.as_ref(),
                FakeOffsets::Transport | FakeOffsets::Bound(_) => None,
            },
        };
        let domain_offsets = match &self.offsets {
            FakeOffsets::Transport => None,
            FakeOffsets::Placed(_) => Some(UnitDomainOffsets::prepare(unit, kept)?),
            FakeOffsets::Bound(originator) => Some(UnitDomainOffsets::originated(
                unit,
                kept,
                originator.clone(),
            )?),
        };
        Ok(UnitServices {
            domain_offsets,
            signaling_protocol: None,
            session_retirement: None,
        })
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

/// Gives a broker host a counting `SKIP` allowance that admits `burst` messages and skips every
/// excess message during a test.
#[cfg(feature = "shuttle")]
pub(super) fn counting_skip_allowance(burst: u32) -> Arc<BoundRateLimit> {
    let quota = Quota::new(1, Duration::from_secs(3_600), burst.into())
        .assured("the fixture declares a small positive burst and a one-hour rate period");
    let clause = RateLimitClausePlan {
        quota,
        charge: RateLimitCharge::Payload,
        behavior: RateLimitBehavior::Skip,
    };
    let Ok(bound) = BoundRateLimit::bind(
        &[clause],
        None,
        |_measure| -> Result<CompiledProgramWithMaterializedInterest, Infallible> {
            panic!("a counting clause runs no program")
        },
    );
    Arc::new(bound)
}

/// Gives a broker host a measured allowance whose refill cannot admit a second payload during a
/// test.
pub(super) fn byte_allowance(burst: usize) -> Arc<BoundRateLimit> {
    let quota = Quota::new(1, Duration::from_secs(3_600), burst.arch_into())
        .assured("the fixture declares a small positive burst and a one-hour rate period");
    let clause = RateLimitClausePlan {
        quota,
        charge: RateLimitCharge::PayloadFact(IngestorPayloadField::Bytes),
        behavior: RateLimitBehavior::Skip,
    };
    let Ok(bound) = BoundRateLimit::bind(
        &[clause],
        None,
        |_measure| -> Result<CompiledProgramWithMaterializedInterest, Infallible> {
            panic!("a clause that charges the payload's bytes runs no program")
        },
    );
    Arc::new(bound)
}

/// A node with one installed domain, whose planned ingestor `source` decodes JSON payloads into
/// rows its one route hands to a channel.
pub(super) struct ComposingNode {
    pub(super) runtime: Runtime,
    pub(super) domain: DomainName,
    pub(super) rate_limit: Option<Arc<BoundRateLimit>>,
    plan: Arc<IngestorStartPlan>,
    routes: Arc<BoundIngestorRoutes>,
    codec: Arc<CompiledCodec>,
    entry: mpsc::Sender<EntrypointInput>,
    delivered: mpsc::Receiver<EntrypointInput>,
    retain_listener: bool,
    /// Ends what the unit this node hosts has in hand, as an enforced stop of its domain does.
    cut: CancellationToken,
}

impl ComposingNode {
    /// A node whose resolver is installed, as every node that starts ingestors has one.
    pub(super) async fn resolving() -> Self {
        Self::declaring(IngestQuiesceMode::Suspend, Executor::default()).await
    }

    /// A node as [`Self::resolving`] whose ingestor keeps what arrives during a pause, and which runs
    /// its CPU work on `executor`.
    pub(super) async fn buffering(executor: Executor) -> Self {
        let quiesce = IngestQuiesceMode::Buffer {
            max_size: "1MiB".to_string(),
            overflow: IngestQuiesceOverflow::DropOldest,
        };
        Self::declaring(quiesce, executor).await
    }

    #[cfg(feature = "shuttle")]
    pub(super) fn retaining_listener(mut self) -> Self {
        self.retain_listener = true;
        self
    }

    /// A node as [`Self::resolving`] whose ingestor declares `quiesce` and which runs its CPU work
    /// on `executor`.
    async fn declaring(quiesce: IngestQuiesceMode, executor: Executor) -> Self {
        let dns = nervix_dns::DnsResolver::load(
            nervix_dns::DnsConfiguration::system(),
            nervix_dns::DnsSettings::default(),
        )
        .await
        .assured("the host's resolver configuration loads");
        let environment = RuntimeEnvironment {
            dns: Some(dns),
            ..RuntimeEnvironment::transient(executor)
        };
        Self::installed(
            Runtime::with_environment(environment, RuntimeSettings::default())
                .assured("a runtime without persistence builds"),
            quiesce,
        )
    }

    /// A node that runs without a resolver.
    pub(super) fn without_resolver() -> Self {
        Self::installed(Runtime::default(), IngestQuiesceMode::Suspend)
    }

    fn installed(runtime: Runtime, quiesce: IngestQuiesceMode) -> Self {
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
                        config: Default::default(),
                    }),
                    Model::Ingestor(CreateIngestor {
                        labels: Default::default(),
                        memory_request: None,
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
                                        quiesce,
                                    },
                                )),
                                codec: named("payload_codec"),
                            },
                        ),
                        timestamp_source: None,
                        error_arms: nervix_models::ErrorArms::NONE,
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
            rate_limit: None,
            plan,
            routes,
            codec,
            entry,
            delivered,
            retain_listener: false,
            cut: CancellationToken::new(),
        }
    }

    /// Has the copies started from now on decode through a transformation, which waits for a permit
    /// of the data path for every payload. It passes the payload through as it is.
    pub(super) fn unfolding(mut self) -> Self {
        let transformations = CodecJaqTransformations {
            on_ingestion: Some(".".to_string()),
            on_emitting: None,
            on_emitting_batch: None,
        };
        let codec = CreateCodec {
            labels: Default::default(),
            name: named("payload_codec"),
            wire_format: CodecWireFormat::JaqNative {
                format: CodecJaqFormat::Json,
                transformations: transformations.clone(),
            },
            schema: named("entrypoint_payload"),
            encoding_rules: Vec::new(),
        };
        let wire_format = ResolvedCodecWireFormat::JaqNative {
            format: CodecJaqFormat::Json,
            transformations: &transformations,
        };
        self.codec = crate::runtime_schema::compile_codec(&codec, self.codec.schema(), wire_format)
            .assured("the fixture's transforming codec compiles");
        self
    }

    /// The unit every start plan of this node is composed for.
    pub(super) fn ingestor(&self) -> &IngestorSpec {
        &self.plan.ingestor
    }

    /// The domain offsets of the fixture's unit.
    pub(super) fn offsets(&self) -> UnitOffsets {
        UnitOffsets {
            runtime: self.runtime.clone(),
            placement: self.ingestor().domain_offset_placement(),
        }
    }

    /// Registers the unit composed as `start` as running here, as hosting it does, so a rebind of
    /// its domain offsets finds it.
    pub(super) fn run(&self, start: &IngestorStart) {
        let (shutdown, _) = watch::channel(false);
        self.runtime.inner.ingestors.insert(
            self.ingestor().runtime_key(),
            IngestorRuntime {
                shutdown: StdArc::new(shutdown),
                cut: self.cut.clone(),
                parametrized: Vec::new(),
                tasks: Vec::new(),
                endpoint_intake: None,
                domain_offsets: start.domain_offsets.clone(),
            },
        );
    }

    /// Starts a copy of the fixture's unit that opens `plan`, as a node that starts it does: the
    /// copy takes over the quiesce its unit has here, or gets a new one, before anything of it is
    /// composed, and it is registered as running last. Returns that quiesce.
    pub(super) async fn start_copy<P>(&self, plan: P) -> Arc<IngestorQuiesceControl>
    where
        P: IngestorComposition,
    {
        let quiesce = self
            .runtime
            .prepare_ingestor_quiescence(&self.domain, self.ingestor());
        let start = self.compose(plan).await;
        self.run_hosted::<P>(start, quiesce.clone());
        quiesce
    }

    /// Stops the running copy of the fixture's unit, which finishes the work in its hands.
    pub(super) async fn stop_copy(&self) {
        let ingestor = self.ingestor();
        let stopped = self
            .runtime
            .stop_ingestor_unit(
                &self.domain,
                &ingestor.name,
                ingestor.unit,
                RouteStop::Finish,
            )
            .await;
        if let Err(report) = stopped {
            panic!("the running copy stops: {report:#}");
        }
    }

    /// Drops the fixture's ingestor, ending its running copy without waiting for state replicas.
    pub(super) async fn drop_copy(&self) {
        self.runtime
            .end_dropped_ingestor(&self.domain, &self.ingestor().name)
            .await;
    }

    /// Holds the running copy's intake for at most `period`, as a change of its ingestor does before
    /// it stops that copy.
    pub(super) async fn hold(&self, period: Duration) -> UnitHold {
        let unit = self.ingestor().runtime_key();
        let hold = UnitHold {
            runtime: self.runtime.clone(),
            domain: self.domain.clone(),
            held_for: GateOperation::Coordination(CoordinationIdentity::new(
                named("coordinator"),
                1,
                1,
            )),
        };
        let deadline = Instant::now()
            .checked_add(period)
            .assured("the monotonic clock represents the fixture's instants");
        let held = self
            .runtime
            .engage_entity_gate_operation(
                &hold.held_for,
                &hold.domain,
                &[],
                &EntityGateTargets::Units(vec![NodeUnitRef::new(unit.entity.node, unit.unit)]),
                EntityGatePurpose::ModelAlteration,
                EntityGateLease {
                    deadline,
                    reason: "the check changes the ingestor",
                },
            )
            .await;
        if let Err(report) = held {
            panic!("the node holds the unit: {report:#}");
        }
        hold
    }

    /// Runs the unit composed as `start` under the production host on a task of its own, taking in
    /// what it reads through `quiesce`, and registers it as hosting it does, with that task, its
    /// stop signal and its cut, so a teardown of its domain's ingestors ends it.
    pub(super) fn run_hosted<P>(&self, start: IngestorStart, quiesce: Arc<IngestorQuiesceControl>)
    where
        P: IngestorComposition,
    {
        let domain_offsets = start.domain_offsets.clone();
        let (shutdown, signal) = watch::channel(false);
        let HostedUnit { instance, host } = self.host::<P>(start, quiesce, signal.clone());
        let host = if self.retain_listener {
            let IngestorInputPlan::Transport(input) = &self.plan.input else {
                unreachable!("the fixture declares a transport listener");
            };
            host.with_listener_source(Some(input.source.clone()))
        } else {
            host
        };
        let StartedIngestor {
            run,
            endpoint_intake,
        } = instance.start(host, signal);
        self.runtime.inner.ingestors.insert(
            self.ingestor().runtime_key(),
            IngestorRuntime {
                shutdown: StdArc::new(shutdown),
                cut: self.cut.clone(),
                parametrized: Vec::new(),
                tasks: vec![nervix_primitives::task::spawn(run)],
                endpoint_intake,
                domain_offsets,
            },
        );
    }

    /// Has the next teardown of the fixture's domain be that of the enforced stop that just ended
    /// it. The domain's clock runs on here, although the ending stops it, so that a payload which
    /// reads the clock later meets the stop itself instead of being refused for want of a clock.
    pub(super) fn end_by_an_enforced_stop(&self) {
        let mut domain = self
            .runtime
            .inner
            .domains
            .get_mut(&self.domain)
            .assured("the fixture installs its domain");
        domain.stop_teardown = Some(StopTeardown {
            start_version: domain.start_version,
            enforced: true,
        });
        domain.stop_enforced = true;
    }

    /// Marks the fixture's domain as having already ended by an enforced stop whose report was
    /// committed, as a returning node observes it when it reconnects.
    pub(super) fn end_by_an_enforced_stop_after_report(&self) {
        let mut domain = self
            .runtime
            .inner
            .domains
            .get_mut(&self.domain)
            .assured("the fixture installs its domain");
        domain.stop_teardown = None;
        domain.stop_enforced = true;
    }

    /// Takes every free place of the route's channel, so the route takes no row until the places
    /// are dropped.
    #[cfg(feature = "shuttle")]
    pub(super) fn occupy_route(&self) -> Vec<mpsc::OwnedPermit<EntrypointInput>> {
        let mut places = Vec::new();
        while let Ok(place) = self.entry.clone().try_reserve_owned() {
            places.push(place);
        }
        places
    }

    /// Withdraws the running unit, as stopping it does before it ends its tasks.
    pub(super) fn stop(&self) {
        let stopped = self
            .runtime
            .inner
            .ingestors
            .remove(&self.ingestor().runtime_key());
        assert!(
            stopped.is_some(),
            "the check registered the unit as running"
        );
    }

    /// A quiesce control of the fixture's ingestor whose declared mode is `mode`.
    pub(super) fn quiesce(&self, mode: IngestQuiesceMode) -> Arc<IngestorQuiesceControl> {
        test_ingestor_quiesce_control(&self.runtime, &self.domain, &self.ingestor().name, mode)
    }

    /// Registers `quiesce` as the control of the fixture's unit, as preparing the unit does, so a
    /// pause or a stop of its domain engages it.
    #[cfg(feature = "shuttle")]
    pub(super) fn register_quiesce(&self, quiesce: &Arc<IngestorQuiesceControl>) {
        self.runtime
            .inner
            .ingestor_quiescence
            .insert(self.ingestor().runtime_key(), quiesce.clone());
    }

    /// Holds the domain's clock at the instant it reads now, and returns that instant. From then on
    /// the clock reads only the instants [`Self::hold_clock_at`] holds it at, so a busy host can
    /// delay a unit's cadence but never move the instant one of its beats falls due.
    pub(super) fn hold_clock(&self) -> Timestamp {
        let clock = self.clock();
        let now = clock
            .execution_snapshot()
            .assured("the fixture installs its domain's clock")
            .now();
        clock.hold(now);
        now
    }

    /// Holds the domain's clock at `instant`, which wakes every task waiting on it.
    pub(super) fn hold_clock_at(&self, instant: Timestamp) {
        self.clock().hold(instant);
    }

    /// Waits until a task waits for the domain's held clock to reach an instant it has not reached,
    /// as a paced unit's cadence waits for its next beat. Nothing else of the fixture waits on the
    /// clock, so its one waiter shows that the unit polled every beat the clock reached, which a
    /// window of silence cannot show.
    pub(super) async fn clock_waiter(&self) {
        let clock = self.clock();
        nervix_primitives::time::timeout(Duration::from_secs(10), async {
            while clock.notification_receivers() != 1 {
                nervix_primitives::task::consume_budget().await;
                nervix_primitives::task::yield_now().await;
            }
        })
        .await
        .expect("a unit waits for a beat its held clock has not reached");
    }

    fn clock(&self) -> DomainClockLifecycle {
        self.runtime
            .domain_clock_lifecycle(&self.domain)
            .assured("the fixture installs its domain")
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
        let spec = RuntimeIngestorHostSpec {
            kind: P::Connector::KIND,
            routing: self
                .runtime
                .domain_routing(&self.domain)
                .assured("the fixture publishes its domain's routing when it installs the domain"),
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
            shutdown_sender: nervix_primitives::sync::StdWeak::new(),
            cut: self.cut.clone(),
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
            rate_limit: self.rate_limit.clone(),
            connector_host,
        };
        let host = RuntimeIngestorHost::new(spec, self.codec.clone());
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

    /// One delivery whose acknowledgement the check settles itself.
    #[cfg(feature = "shuttle")]
    pub(super) async fn next_delivery(&mut self) -> EntrypointInput {
        self.delivered
            .recv()
            .await
            .assured("the fixture retains the sender its hosts deliver through")
    }
}

/// A change's hold of a fixture's unit. The pause of the unit's intake ends with it.
pub(super) struct UnitHold {
    runtime: Runtime,
    domain: DomainName,
    held_for: GateOperation,
}

impl UnitHold {
    /// Ends the hold before its deadline, as its change does once it is done.
    pub(super) async fn end(self) {
        let ended = self
            .runtime
            .release_entity_gate_operation(&self.held_for, &self.domain)
            .await;
        if let Err(report) = ended {
            panic!("the node ends the hold: {report:#}");
        }
    }
}

/// The domain offsets of a fixture's unit on [`LOCAL_NODE`].
#[derive(Clone)]
pub(super) struct UnitOffsets {
    runtime: Runtime,
    placement: RuntimeStatePlacement,
}

impl UnitOffsets {
    /// Binds the offsets to the node `owner` that originates them and the node `replica` that
    /// replicates them, as an applied schedule does, and returns the originator the binding issues
    /// [`LOCAL_NODE`]. A commit waits for no replica.
    pub(super) fn bind(&self, owner: &str, replica: &str) -> Option<KafkaOffsetStateOriginator> {
        self.bind_requiring(owner, replica, 0)
    }

    /// Binds the offsets as [`Self::bind`] does, to [`LOCAL_NODE`] as their owner. A commit waits
    /// until the node `replica` confirms it.
    pub(super) fn bind_confirmed_by(&self, replica: &str) -> KafkaOffsetStateOriginator {
        self.bind_requiring(LOCAL_NODE, replica, 1)
            .assured("the node originates the offsets it is bound as the primary of")
    }

    fn bind_requiring(
        &self,
        owner: &str,
        replica: &str,
        required_replica_acks: usize,
    ) -> Option<KafkaOffsetStateOriginator> {
        self.runtime
            .replicated_kafka_offset_state(
                self.placement.clone(),
                Some(named(owner)),
                vec![named(replica)],
                required_replica_acks,
                Some(&named(LOCAL_NODE)),
            )
            .assured("a node without persistence starts from no offsets")
            .originator
    }

    /// Makes [`LOCAL_NODE`] learn that `history` of the offsets' unit began at another node. The
    /// first history a node learns is also the one its own run of the unit is in.
    pub(super) fn learn_history(&self, history: CheckpointLineage) {
        let elsewhere = PlannedClusterRevision::of(&ClusterSchedule::default())
            .assured("a schedule without a domain is complete");
        self.runtime.install_checkpoint_lineages(
            &BTreeMap::from([(self.placement.unit_ref(), history)]),
            &elsewhere,
            &named(LOCAL_NODE),
        );
    }

    /// Makes [`LOCAL_NODE`] forget every history of the offsets' unit, as happens when a schedule
    /// no longer declares a dropped ingestor.
    pub(super) fn forget_history(&self) {
        let elsewhere = PlannedClusterRevision::of(&ClusterSchedule::default())
            .assured("a schedule without a domain is complete");
        self.runtime
            .install_checkpoint_lineages(&BTreeMap::new(), &elsewhere, &named(LOCAL_NODE));
    }

    /// Makes [`LOCAL_NODE`] learn of a schedule that keeps the offsets' unit and has no node for it.
    pub(super) fn learn_no_owner(&self) {
        let unit = self.placement.unit_ref();
        let domain = &unit.entity.domain;
        let without_models = ScheduledDomain::new(domain.clone(), Vec::new(), Vec::new());
        let mut unowned = PlannedClusterRevision::of(&ClusterSchedule::from_iter([without_models]))
            .assured("a domain without a model is complete");
        let planned = unowned
            .domains
            .get_mut(domain)
            .assured("the schedule names the domain");
        leave_test_units_unowned(&mut planned.revision, &unit.entity.node, [unit.unit]);
        self.runtime
            .install_checkpoint_lineages(&BTreeMap::new(), &unowned, &named(LOCAL_NODE));
    }

    /// Has the node `replica` report that it holds the offsets up to revision `lsm`.
    pub(super) fn confirm(&self, replica: &str, lsm: u64) {
        let state = self
            .runtime
            .inner
            .replicated_kafka_offset_states
            .get(&self.placement)
            .assured("the check bound the offsets before their replica confirms them");
        state.replication().record(&named(replica), lsm);
    }

    /// The next offset the domain records of partition 0 of [`OFFSET_TOPIC`].
    pub(super) fn recorded(&self) -> Option<i64> {
        let state = self
            .runtime
            .inner
            .replicated_kafka_offset_states
            .get(&self.placement)?;
        ReplicatedKafkaOffsetState::read(state.value()).next_offset(OFFSET_TOPIC, 0)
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
