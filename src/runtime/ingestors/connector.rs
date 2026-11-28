//! The host side of every ingestor: the one registration a composed ingestor goes through, the loop
//! of each ingestor family, and the runtime intake adapter those loops drive.
//!
//! Layer: data plane.
//!
//! - **Owns.** Opening broker and paced instances through the handle their connector reaches its
//!   node by, registering a composed ingestor with its branch runtimes, readiness and tasks, the
//!   acknowledgement policy a declared delivery mode parses into, the broker, paced and
//!   request-scoped loops with their quiesce and readiness handling, handing every resume and read
//!   the instance's handle, grouping policy, runtime decoding and dispatch, acknowledgement
//!   waiting, retry cadence, and connector error reporting.
//! - **Depends on.** The connector ingestor contract, declared delivery modes, and pre-resolved
//!   runtime execution handles.
//! - **Must not know.** A broker driver, connector-specific configuration, Plexus parsing, registry
//!   validation, or placement computation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]

use std::{pin::pin, time::Duration};

use async_trait::async_trait;
use error_stack::{FrameKind, Report, ResultExt as _};
use nervix_connector::{
    BackoffHint, BrokerIngestorConnector, ClientResourceMounts, IngestMetadataRow,
    IngestorAckPolicy, IngestorAcknowledgementOutcome, IngestorAcknowledgementSupport,
    IngestorBatch, IngestorBatchAcknowledgement, IngestorBatchRequest, IngestorCapabilities,
    IngestorConnector, IngestorError, IngestorHost, IngestorIntakeError, IngestorIntakeMessage,
    IngestorIntakeResult, IngestorLoopHost, IngestorLoopServices, IngestorMessage, IngestorPlan,
    IngestorPoll, IngestorReadBudget, IngestorReadHold, IngestorReadOutcome, IngestorResume,
    IngestorResumeOutcome, IngestorSettlement, IngestorSettlementOperation,
    IngestorSettlementOutcome, IngestorSuspendCause, PacedIngestorConnector, ParsedRetryPolicy,
    next_retry_delay, physical_time::actual_utc_now,
};
use nervix_models::{DomainClockPeriod, IngestAcknowledgement, PositionClass};
use nervix_primitives::sync::CancellationToken;

use super::{
    super::{
        domain_clock::{DomainCadence, DomainClockWaitResult},
        *,
    },
    IngestorConnectorStartError, IngestorStartError,
    connector_host::IngestorConnectorHost,
};
use crate::{
    metrics::{IngestorInteractionMetrics, TaskFailureBinding},
    runtime::ingestor_quiesce::{IngestorQuiesceObservation, LiveDeliveryEnd},
};

#[path = "connector_acknowledgement.rs"]
mod acknowledgement;
use acknowledgement::{BatchRoots, RuntimeBatchAcknowledgement};

#[path = "individual_settlement.rs"]
mod individual_settlement;
use individual_settlement::IndividualBatch;

#[path = "connector_read.rs"]
mod read;
use read::{
    AllowanceHoldEnd, ReadOutcome, hold_for_allowance, maintain_held_transport, read_batch,
    reborrow_maintenance, wait_for_flush,
};

#[path = "connector_poll.rs"]
mod poll;

impl IngestorSpec {
    /// The identity this ingestor's running ingestor is registered under.
    pub(in crate::runtime) fn runtime_key(&self) -> DomainNodeUnitRef {
        DomainNodeUnitRef::new(
            DomainNodeRef::node_in(self.domain.clone(), ModelKind::Ingestor, self.name.clone()),
            self.unit,
        )
    }

    pub(in crate::runtime) fn instance_index(&self) -> u64 {
        match self.unit.kind() {
            nervix_models::UnitKind::Single => 0,
            nervix_models::UnitKind::Instance(index) => index,
            nervix_models::UnitKind::Partition(_) => {
                unreachable!("an ingestor plan declares Single or Instance units")
            }
        }
    }

    /// The context every failure to initialize this ingestor's connector is reported under.
    pub(super) fn initialize_failure(&self) -> IngestorStartError {
        IngestorStartError::Initialize {
            domain: self.domain.clone(),
            ingestor: self.name.clone(),
        }
    }

    /// This ingestor's connector failing to start because of `cause`.
    pub(super) fn connector_start_failure(
        &self,
        cause: IngestorConnectorStartError,
    ) -> Report<IngestorStartError> {
        Report::new(cause).change_context(self.initialize_failure())
    }

    /// The metadata fields this ingestor's messages expose to its programs, which the entity its
    /// ingestor reads declares.
    pub(in crate::runtime) fn metadata_declaration(&self) -> IngestorMetadataDeclaration {
        self.declared_input.entity_kind().capabilities().metadata
    }

    pub(in crate::runtime) fn payload_declaration(
        &self,
    ) -> nervix_models::IngestorPayloadDeclaration {
        self.declared_input.entity_kind().capabilities().payload
    }

    /// The capabilities this ingestor's connector runs with, derived from the ingestor vocabulary.
    pub(super) fn ingestor_capabilities(
        &self,
        instances: NonZeroU64,
        acknowledgement: IngestorAcknowledgementSupport,
    ) -> IngestorCapabilities {
        IngestorCapabilities::new(
            self.reads_headers(),
            self.declared_input
                .supports_quiesce(self.declared_input.quiesce_mode()),
            instances,
            acknowledgement,
            self.declared_input
                .entity_kind()
                .capabilities()
                .position_class,
        )
    }
}

/// One opened ingestor instance, which the host starts under the loop of its ingestor family.
pub(super) trait IngestorInstance: Send + 'static {
    /// Attaches the instance to its host and returns the loop that runs it until shutdown.
    ///
    /// The host calls this before the ingestor's start returns, so whatever the instance attaches
    /// here is in place by the time the ingestor counts as started.
    fn start(
        self: Box<Self>,
        host: RuntimeIngestorHost,
        shutdown: watch::Receiver<bool>,
    ) -> BoxFuture<'static, ()>;
}

/// One ingestor unit composed from its plan: its opened connector and how the host runs it.
pub(super) struct IngestorStart {
    /// The exact instance selected by this unit plan.
    pub(super) instance: Box<dyn IngestorInstance>,
    /// Whether what the ingestor reads while quiesced passes through the quiesce control, which may
    /// buffer or drop it.
    pub(super) buffered_intake: bool,
    /// Whether every accepted batch flushes its ingest group at once.
    pub(super) flush_each_intake: bool,
    /// The resource mounts the connector's resolved configuration reads its files from, held for
    /// as long as an instance runs.
    pub(super) client_mounts: Vec<Arc<ClientResourceMounts>>,
    /// The connector's name in the instance lifecycle log.
    pub(super) connector_label: String,
    /// The originator a domain-offset Kafka ingestor commits through, which schedule application
    /// replaces while the ingestor keeps running here; absent for every other ingestor.
    pub(super) domain_offsets: Option<StdArc<KafkaOffsetOriginatorSlot>>,
    /// The handle the instance was opened with, which its loop hands to every resume and read and
    /// whose instance ends when the loop lets it go.
    pub(super) connector_host: IngestorConnectorHost,
}

/// One broker ingestor ready to open: its connector plan and the host settings it runs under.
pub(super) struct BrokerIngestorStart<'a, P> {
    pub(super) connector: P,
    /// The handle the unit's connector reaches its node through, which its composer built before
    /// anything of the connector ran.
    pub(super) host: IngestorConnectorHost,
    pub(super) instances: NonZeroU64,
    pub(super) acknowledgement: IngestAcknowledgement<'a>,
    pub(super) buffered_intake: bool,
    pub(super) flush_each_intake: bool,
    pub(super) client_mounts: Vec<Arc<ClientResourceMounts>>,
}

impl<P> BrokerIngestorStart<'_, P> {
    /// Resolves acknowledgement policy and opens this unit's selected global instance.
    ///
    /// Nothing is registered here, so a mode that fails to parse or an instance that fails to open
    /// leaves no running ingestor behind.
    pub(super) async fn open<C>(
        self,
        runtime: &Runtime,
        ingestor: &IngestorSpec,
    ) -> error_stack::Result<IngestorStart, IngestorStartError>
    where
        C: BrokerIngestorConnector<Plan = P>,
    {
        let Self {
            connector,
            host,
            instances,
            acknowledgement,
            buffered_intake,
            flush_each_intake,
            client_mounts,
        } = self;
        let acknowledgement = Runtime::parse_ingest_acknowledgement(
            &ingestor.domain,
            &ingestor.name,
            acknowledgement,
        )?;
        let plan = IngestorPlan {
            connector,
            capabilities: ingestor.ingestor_capabilities(instances, acknowledgement.support()),
            acknowledgement,
        };
        let connector = C::open(&plan.connector, host.handle(), ingestor.instance_index())
            .await
            .change_context_lazy(|| ingestor.initialize_failure())?;
        let instance = Box::new(BrokerIngestorInstance {
            connector,
            policy: BrokerIngestorPolicy::new(
                plan.acknowledgement,
                plan.capabilities.position_class(),
                runtime.inner.data_plane,
            ),
        });
        Ok(IngestorStart {
            instance,
            buffered_intake,
            flush_each_intake,
            client_mounts,
            connector_label: C::KIND.connector().keyword().to_ascii_lowercase(),
            domain_offsets: None,
            connector_host: host,
        })
    }
}

/// One broker ingestor instance, which the host runs under the broker loop.
pub(super) struct BrokerIngestorInstance<C> {
    pub(super) connector: C,
    pub(super) policy: BrokerIngestorPolicy,
}

/// How the host drives one broker ingestor instance.
#[derive(Debug, Clone, Copy)]
pub(super) struct BrokerIngestorPolicy {
    pub(super) error_retry: Duration,
    pub(super) unacknowledged_poll_batch: NonZeroUsize,
    /// How its messages are grouped and how long their acknowledgement trees are waited on.
    pub(super) acknowledgement: IngestorAckPolicy,
    /// How the host backs off after a failed resume, batch or rejection.
    pub(super) retry: ParsedRetryPolicy,
    /// What its positions mean once the connection that delivered them is gone, which decides
    /// what the host does with a rejection the ingestor could not complete.
    pub(super) position_class: PositionClass,
}

impl BrokerIngestorPolicy {
    /// How the host drives a broker ingestor whose declared delivery mode is `acknowledgement` and
    /// whose positions are of `position_class`: an acknowledged mode retries by its declared
    /// policy, and an ingestor without one reopens on the host's reconnect cadence.
    pub(super) fn new(
        acknowledgement: IngestorAckPolicy,
        position_class: PositionClass,
        settings: nervix_models::DataPlaneSettings,
    ) -> Self {
        let retry = match acknowledgement {
            IngestorAckPolicy::None => super::super::reconnect_backoff::reconnect_policy(settings),
            IngestorAckPolicy::Sequential { retry, .. }
            | IngestorAckPolicy::Parallel { retry, .. } => retry,
        };
        Self {
            error_retry: settings.ingestor_error_retry(),
            unacknowledged_poll_batch: NonZeroUsize::new(
                settings.unacknowledged_poll_batch().arch_into(),
            )
            .assured("the configured poll bound is positive"),
            acknowledgement,
            retry,
            position_class,
        }
    }
}

impl<C> IngestorInstance for BrokerIngestorInstance<C>
where
    C: BrokerIngestorConnector,
{
    fn start(
        self: Box<Self>,
        host: RuntimeIngestorHost,
        shutdown: watch::Receiver<bool>,
    ) -> BoxFuture<'static, ()> {
        let Self { connector, policy } = *self;
        let retry_settings = host.runtime.inner.connector_host.retry;
        Box::pin(run_ingestor_instance_with_retry(
            connector,
            IngestorLoopHost::new(host),
            policy,
            shutdown,
            retry_settings,
        ))
    }
}

/// One paced ingestor ready to open: its connector plan and the domain cadence the host polls it on.
pub(super) struct PacedIngestorStart<P> {
    pub(super) connector: P,
    /// The handle the unit's connector reaches its node through, which its composer built before
    /// anything of the connector ran.
    pub(super) host: IngestorConnectorHost,
    pub(super) every: DomainClockPeriod,
    /// Whether the first poll is due as soon as the cadence binds or one period later.
    pub(super) cadence_start: DomainCadenceStart,
    /// The most messages of one poll the host takes in as one intake batch, which it executes as
    /// an ingest group of its own, as the ingestor's entity declares.
    pub(super) intake_batch: NonZeroUsize,
    pub(super) client_mounts: Vec<Arc<ClientResourceMounts>>,
}

impl<P> PacedIngestorStart<P> {
    /// Opens the ingestor's one instance and binds the domain cadence the host polls it on.
    pub(super) async fn open<C>(
        self,
        runtime: &Runtime,
        ingestor: &IngestorSpec,
    ) -> error_stack::Result<IngestorStart, IngestorStartError>
    where
        C: PacedIngestorConnector<Plan = P>,
    {
        let Self {
            connector,
            host,
            every,
            cadence_start,
            intake_batch,
            client_mounts,
        } = self;
        let acknowledgement = IngestorAckPolicy::None;
        let plan = IngestorPlan {
            connector,
            capabilities: ingestor
                .ingestor_capabilities(NonZeroU64::MIN, acknowledgement.support()),
            acknowledgement,
        };
        let connector = C::open(&plan.connector, host.handle(), 0)
            .await
            .change_context_lazy(|| ingestor.initialize_failure())?;
        let cadence = runtime
            .bind_domain_cadence(&ingestor.domain, every, cadence_start)
            .change_context_lazy(|| ingestor.initialize_failure())?;
        let instance: Box<dyn IngestorInstance> = Box::new(PacedIngestorInstance {
            connector,
            cadence,
            intake_batch,
        });
        Ok(IngestorStart {
            instance,
            buffered_intake: false,
            flush_each_intake: false,
            client_mounts,
            connector_label: C::KIND.connector().keyword().to_ascii_lowercase(),
            domain_offsets: None,
            connector_host: host,
        })
    }
}

/// One paced ingestor instance, which the host polls on its bound domain cadence.
struct PacedIngestorInstance<C> {
    connector: C,
    cadence: DomainCadence,
    intake_batch: NonZeroUsize,
}

impl<C> IngestorInstance for PacedIngestorInstance<C>
where
    C: PacedIngestorConnector,
{
    fn start(
        self: Box<Self>,
        host: RuntimeIngestorHost,
        shutdown: watch::Receiver<bool>,
    ) -> BoxFuture<'static, ()> {
        let Self {
            connector,
            cadence,
            intake_batch,
        } = *self;
        let error_retry = host.runtime.inner.data_plane.ingestor_error_retry();
        Box::pin(run_paced_ingestor(
            connector,
            host,
            cadence,
            intake_batch,
            shutdown,
            error_retry,
        ))
    }
}

impl Runtime {
    /// Registers a composed ingestor and starts it: the branch runtimes its routes feed, its
    /// readiness and its ingestor task, and the running unit that
    /// stopping it removes.
    ///
    /// Nothing here can fail, so an ingestor is registered only once everything that could stop it
    /// from starting has succeeded.
    pub(super) fn host_ingestor(
        &self,
        ingestor: &IngestorSpec,
        quiesce: Arc<IngestorQuiesceControl>,
        dependencies: IngestorDependencies,
        codec: Arc<CompiledCodec>,
        connector: IngestorStart,
    ) {
        let IngestorStart {
            instance,
            buffered_intake,
            flush_each_intake,
            client_mounts,
            connector_label,
            domain_offsets,
            connector_host,
        } = connector;
        let IngestorDependencies {
            handles,
            output_routes,
            filter_where,
            rate_limit,
            branched_templates,
            metrics,
        } = dependencies;
        let domain = &ingestor.domain;
        let branched_runtime = self.start_branched_entrypoint_runtimes(
            domain,
            &ModelName::from(&ingestor.name),
            branched_templates,
        );
        let instance_index = ingestor.instance_index();
        let readiness = self.prepare_ingestor_readiness(domain, &ingestor.name, ingestor.unit);
        let (shutdown_tx, _) = watch::channel(false);
        let mut tasks = Vec::new();
        let host = RuntimeIngestorHost::new(RuntimeIngestorHostSpec {
            kind: ingestor.declared_input.entity_kind(),
            handles: handles.clone(),
            runtime: self.clone(),
            domain: domain.clone(),
            ingestor: ingestor.name.clone(),
            unit: ingestor.unit,
            timestamp_source: ingestor.timestamp_source.clone(),
            output_routes: output_routes.clone(),
            filter_where: filter_where.clone(),
            codec: codec.clone(),
            metrics: metrics.clone(),
            branched_senders: branched_runtime.senders.clone(),
            quiesce: quiesce.clone(),
            shutdown: shutdown_tx.subscribe(),
            readiness,
            buffered_intake,
            flush_each_intake,
            general_error_policy: ingestor.general_error_policy.clone(),
            rate_limit,
            connector_host,
        });
        let run = instance.start(host, shutdown_tx.subscribe());
        let task_domain = domain.clone();
        let task_ingestor = ingestor.name.clone();
        let task_client_mounts = client_mounts.clone();
        let connector_label = connector_label.clone();
        tasks.push(nervix_primitives::task::spawn(async move {
            let _client_mounts = task_client_mounts;
            info!(
                domain = task_domain.as_str(),
                ingestor = task_ingestor.as_str(),
                connector = connector_label,
                instance = instance_index,
                "started ingestor instance"
            );
            run.await;
            info!(
                domain = task_domain.as_str(),
                ingestor = task_ingestor.as_str(),
                connector = connector_label,
                instance = instance_index,
                "stopped ingestor instance"
            );
        }));

        self.inner.ingestors.insert(
            ingestor.runtime_key(),
            IngestorRuntime {
                shutdown: shutdown_tx,
                branched: branched_runtime.runtimes,
                tasks,
                domain_offsets,
            },
        );
    }
}

/// What an ingestor failure says to an operator: the most specific cause beneath it.
///
/// The contract's own context names only the operation that failed, such as a resume. The cause a
/// connector reports beneath it, such as a refused connection or a conflicting client identity, is
/// what the ingestor's transient status shows.
fn ingestor_failure_reason(error: &Report<IngestorError>) -> String {
    let mut cause = None;
    for frame in error.frames() {
        if let FrameKind::Context(context) = frame.kind() {
            cause = Some(context);
        }
    }
    match cause {
        Some(cause) => cause.to_string(),
        None => error.to_string(),
    }
}

pub(super) struct RuntimeIngestorHostSpec {
    pub(super) kind: nervix_models::IngestorEntityKind,
    pub(super) handles: IngestTaskHandles,
    pub(super) runtime: Runtime,
    pub(super) domain: DomainName,
    pub(super) ingestor: IngestorName,
    pub(super) timestamp_source: Option<IngestTimestampSource>,
    pub(super) output_routes: Arc<BoundIngestorRoutes>,
    pub(super) filter_where: Option<CompiledProgramWithMaterializedInterest>,
    pub(super) codec: Arc<CompiledCodec>,
    pub(super) metrics: MessageMetricsHandle,
    pub(super) branched_senders: HashMap<RelayName, mpsc::Sender<BranchedEntrypointInput>>,
    pub(super) quiesce: Arc<IngestorQuiesceControl>,
    pub(super) shutdown: watch::Receiver<bool>,
    pub(super) unit: Unit,
    pub(super) readiness: ingestor_quiesce::IngestorInstanceReadiness,
    pub(super) buffered_intake: bool,
    pub(super) flush_each_intake: bool,
    /// The ingestor's `ON GENERAL ERROR` policy, which reports the payloads its codec refuses.
    pub(super) general_error_policy: GeneralErrorPolicy,
    /// The ingestor's `RATE LIMIT` clauses, from which this unit's allowance starts full.
    pub(super) rate_limit: Option<Arc<BoundRateLimit>>,
    /// The handle the unit's connector was opened with.
    pub(super) connector_host: IngestorConnectorHost,
}

pub(super) struct RuntimeIngestorHost {
    handles: IngestTaskHandles,
    status: Arc<IngestorStatus>,
    runtime: Runtime,
    domain: DomainName,
    ingestor: IngestorName,
    timestamp_source: Option<IngestTimestampSource>,
    output_routes: Arc<BoundIngestorRoutes>,
    filter_where: Option<CompiledProgramWithMaterializedInterest>,
    codec: Arc<CompiledCodec>,
    metrics: MessageMetricsHandle,
    branched_senders: HashMap<RelayName, mpsc::Sender<BranchedEntrypointInput>>,
    quiesce: Arc<IngestorQuiesceControl>,
    quiesce_observation: IngestorQuiesceObservation,
    ack_root_trackers: IngestorAckRootTrackers,
    shutdown: watch::Receiver<bool>,
    /// Watches the same stop as `shutdown`, for the waits of live payloads alone: a wait marks the
    /// stop as seen on the receiver it watches, and the acknowledgements this host hands on clone
    /// `shutdown`.
    delivery_stop: watch::Receiver<bool>,
    instance_index: u64,
    readiness: ingestor_quiesce::IngestorInstanceReadiness,
    collector: IngestRouteCollector,
    buffered_intake: bool,
    flush_each_intake: bool,
    /// The work counters of this ingestor's execution unit. A payload the host holds while it
    /// waits for a place on the node's extension workers counts there as work the unit admitted,
    /// so a drain, an ownership handoff and a graceful stop wait for it rather than cutting it.
    work: Arc<NodeQuiesceCounters>,
    /// Retained ingestor host counters, also handed to endpoint bindings where needed.
    interactions: IngestorInteractionMetrics,
    /// Consumes the payloads the ingestor's codec refuses, for this host and the endpoint bindings
    /// it hands out, and the messages a paced poll of its connector could not decode.
    decode_rejections: DecodeRejections,
    /// The connector the ingestor reads through, which a decode rejection of a message a poll could
    /// not decode names.
    connector: nervix_models::ConnectorKind,
    /// The `RATE LIMIT` allowance of this execution unit, which admits every payload it reads
    /// before decoding. Absent for an ingestor that writes no `RATE LIMIT`.
    allowance: Option<UnitAllowance>,
    /// How long a scenario makes this host wait between learning that a batch was acknowledged
    /// through the graph and letting its ingestor confirm the batch, as a slow transport would.
    confirmation_delay: Option<Duration>,
    /// Publishes this task's transient status as the unit's transient-failure gauge until the
    /// host ends.
    _failure_observation: TaskFailureBinding,
    /// The handle the unit's connector was opened with, which the loop hands to every resume and
    /// read. The loop owns this host, so the instance ends for its connector when the loop ends or
    /// its task is aborted.
    connector_host: IngestorConnectorHost,
}

impl RuntimeIngestorHost {
    pub(super) fn new(spec: RuntimeIngestorHostSpec) -> Self {
        let status_key = DomainNodeUnitRef::new(
            DomainNodeRef::node_in(
                spec.domain.clone(),
                ModelKind::Ingestor,
                spec.ingestor.clone(),
            ),
            spec.unit,
        );
        let status = spec.runtime.ingestor_status(&status_key);
        let ack_root_trackers =
            spec.runtime
                .ingestor_ack_root_trackers(&spec.domain, &spec.ingestor, spec.unit);
        let collector = IngestRouteCollector::new(
            spec.output_routes.metadata.clone(),
            spec.runtime
                .inner
                .data_plane
                .ingest_group_max_rows()
                .arch_into(),
            spec.metrics.clone(),
            spec.runtime.inner.data_plane.ingest_group_idle_flush(),
        );
        let quiesce_observation = spec.quiesce.observation();
        let dispatcher = spec.runtime.inner.remote_dispatcher.load();
        let (interactions, decode_rejections_counter) =
            spec.runtime.inner.metrics.register_ingestor_interactions(
                &spec.domain,
                &spec.ingestor,
                spec.unit,
                dispatcher.as_deref().map(RemoteDispatcher::local_node_id),
                spec.kind,
            );
        // The unit's allowance starts full when the unit starts, and its counters exist at zero
        // from then on.
        // Every rejection the intake consumes counts under the ingestor's error counters.
        let message_errors = spec.runtime.inner.metrics.node_message_errors(
            &spec.domain,
            &NodeRef::new(ModelKind::Ingestor, spec.ingestor.clone()),
        );
        let allowance = match spec.rate_limit {
            Some(bound) => {
                let counters = spec.runtime.inner.metrics.ingestor_rate_limit_counters(
                    &spec.domain,
                    &spec.ingestor,
                    spec.unit,
                    dispatcher.as_deref().map(RemoteDispatcher::local_node_id),
                    spec.kind,
                );
                Some(UnitAllowance::start(
                    bound,
                    RateLimitReporting {
                        runtime: spec.runtime.clone(),
                        domain: spec.domain.clone(),
                        ingestor: spec.ingestor.clone(),
                        policy: spec.general_error_policy.clone(),
                        counters,
                        errors: message_errors.clone(),
                    },
                ))
            }
            None => None,
        };
        let decode_rejections = DecodeRejections::new(
            spec.general_error_policy,
            decode_rejections_counter,
            status.clone(),
            message_errors,
        );
        let failure_status = status.clone();
        let failure_observation = interactions
            .acknowledgements
            .bind_failure_source(move || failure_status.connection.failures().is_some());
        let delivery_stop = spec.shutdown.clone();
        let work = spec.runtime.unit_quiesce_counters(
            &spec.domain,
            NodeUnitRef::new(NodeRef::new(ModelKind::Ingestor, &spec.ingestor), spec.unit),
        );
        let confirmation_delay = spec
            .runtime
            .inner
            .fault_injection
            .ingestor_confirmation_delay(&status_key.entity);
        Self {
            handles: spec.handles,
            status,
            runtime: spec.runtime,
            domain: spec.domain,
            ingestor: spec.ingestor,
            timestamp_source: spec.timestamp_source,
            output_routes: spec.output_routes,
            filter_where: spec.filter_where,
            codec: spec.codec,
            metrics: spec.metrics,
            branched_senders: spec.branched_senders,
            quiesce: spec.quiesce,
            quiesce_observation,
            ack_root_trackers,
            shutdown: spec.shutdown,
            delivery_stop,
            instance_index: match spec.unit.kind() {
                nervix_models::UnitKind::Single => 0,
                nervix_models::UnitKind::Instance(index) => index,
                nervix_models::UnitKind::Partition(_) => {
                    unreachable!("ingestor hosts run ingestor units")
                }
            },
            readiness: spec.readiness,
            collector,
            buffered_intake: spec.buffered_intake,
            flush_each_intake: spec.flush_each_intake,
            work,
            interactions,
            decode_rejections,
            connector: spec.kind.connector(),
            allowance,
            confirmation_delay,
            _failure_observation: failure_observation,
            connector_host: spec.connector_host,
        }
    }

    /// The intake a request-scoped ingestor binds its routes to.
    ///
    /// Every request that arrives on those routes is admitted through this host's quiesce control
    /// and dispatched as its own ingest group through the same outputs, codec and branch senders
    /// the host holds, on the request path rather than in the ingestor loop.
    pub(super) fn request_intake(&self, plan: &EndpointRequestPlan) -> EndpointIngestBinding {
        EndpointIngestBinding {
            request: self.quiesce.endpoint_request_policy(plan),
            handles: self.handles.clone(),
            quiesce: self.quiesce.clone(),
            domain: self.domain.clone(),
            ingestor: self.ingestor.clone(),
            timestamp_source: self.timestamp_source.clone(),
            output_routes: self.output_routes.clone(),
            filter_where: self.filter_where.clone(),
            codec: self.codec.clone(),
            metrics: self.metrics.clone(),
            branched_senders: self.branched_senders.clone(),
            decode_rejections: self.decode_rejections.clone(),
            header_values_dropped: self.interactions.header_values_dropped.clone(),
            unfolding_refused: self.interactions.unfolding_refused.clone(),
            requests: self.interactions.reads.endpoint_requests().assured(
                "only an endpoint ingestor binds request intake, and its unit's entity reads an \
                 endpoint, which registers the unit's request children",
            ),
            work: self.work.clone(),
        }
    }

    /// Publishes a failed poll's `reason`, with the back-off hint its answer stated, which defers
    /// the next poll and inspection shows.
    fn record_poll_error(&self, reason: String, hint: Option<BackoffHint>) {
        self.status
            .connection
            .record_error_hinted(reason.clone(), hint);
        self.report_error(reason);
    }

    /// Consumes the payload `refusal` names as a decode rejection, as the ingestor took it in at
    /// `ingested_at`.
    fn consume_refused(
        &self,
        refusal: &RefusedEntry<IngestMetadataRow<'_>>,
        ingested_at: Timestamp,
    ) {
        let rejection =
            DecodeRejection::new(&self.codec, &refusal.entry, &refusal.report, ingested_at);
        self.decode_rejections
            .consume(&self.runtime, &self.domain, &self.ingestor, rejection);
    }
}

/// What a unit's allowance decided on one payload it costs.
enum PayloadAdmission {
    /// The allowance admitted the payload, which the host takes in.
    Admitted,
    /// The payload was consumed as a rate-limit rejection.
    Rejected,
    /// The allowance has no room for the payload before this instant.
    HoldUntil(Instant),
}

/// The transport of an ingestor whose payload waits for a place on the node's extension workers,
/// which the host keeps serviced for as long as the payload waits, with what it needs to report a
/// failure of that service.
struct WaitingTransport<'h> {
    maintenance: Option<&'h mut dyn IngestorReadHold>,
    runtime: &'h Runtime,
    domain: &'h DomainName,
    ingestor: &'h IngestorName,
}

impl WaitingTransport<'_> {
    /// Runs `delivery`, a payload's unfolding waiting for its place, to its end while servicing
    /// the transport. A failure the connector reports while servicing judged nothing of the
    /// payload: it is reported as an ingestor error, and the service starts again after the
    /// ingestor's error retry. Only the delivery ends the wait.
    async fn serve<T>(&mut self, delivery: impl Future<Output = T>) -> T {
        let mut delivery = pin!(delivery);
        let mut retry_after = None;
        loop {
            nervix_primitives::task::consume_budget().await;
            let transport = reborrow_maintenance(&mut self.maintenance);
            let servicing = async move {
                if let Some(delay) = retry_after {
                    sleep(delay).await;
                }
                maintain_held_transport(transport, None).await
            };
            nervix_primitives::select! {
                biased;
                output = &mut delivery => return output,
                failure = servicing => {
                    self.runtime.events().report_error(format!(
                        "ingestor error for ingestor '{}' in domain '{}': {failure:#}",
                        self.ingestor.as_str(),
                        self.domain.as_str(),
                    ));
                    retry_after = Some(self.runtime.inner.data_plane.ingestor_error_retry());
                }
            }
        }
    }
}

/// The metadata rows of `messages`, which a `RATE LIMIT` allowance costs them by.
fn metadata_rows<'a>(messages: &[IngestorIntakeMessage<'a>]) -> Vec<IngestMetadataRow<'a>> {
    messages.iter().map(|message| message.metadata).collect()
}

/// Joins the acknowledgement of a run the host took in to the acknowledgement of the runs of the
/// same batch before it.
fn join_run(
    acknowledgement: &mut Option<RuntimeBatchAcknowledgement>,
    run: RuntimeBatchAcknowledgement,
) {
    match acknowledgement {
        Some(earlier) => earlier.join(run),
        None => *acknowledgement = Some(run),
    }
}

impl RuntimeIngestorHost {
    /// Takes in an unacknowledged run of payloads under the quiesce decision in force now, with
    /// `maintenance` servicing the transport for as long as a payload waits.
    async fn take_in_unacknowledged(
        &mut self,
        messages: Vec<IngestorIntakeMessage<'_>>,
        maintenance: Option<&mut dyn IngestorReadHold>,
    ) -> IngestorIntakeResult<()> {
        // The decision the batch is taken in under. A batch that waits for the node's extension
        // workers is decided again once a newer one arrives.
        let decided = self.quiesce.observation();
        if self.buffered_intake && decided.is_quiesced() {
            return self.retain_unacknowledged(messages, maintenance).await;
        }
        self.dispatch_unacknowledged(messages, decided, maintenance)
            .await
    }

    /// Takes in an acknowledged run of payloads under the quiesce decision in force now, with
    /// `maintenance` servicing the transport for as long as a payload waits, and returns the
    /// acknowledgement of what it dispatched.
    async fn take_in_acknowledged(
        &mut self,
        messages: Vec<IngestorIntakeMessage<'_>>,
        maintenance: Option<&mut dyn IngestorReadHold>,
    ) -> IngestorIntakeResult<RuntimeBatchAcknowledgement> {
        // The decision the batch is taken in under, as for an unacknowledged batch.
        let decided = self.quiesce.observation();
        if self.buffered_intake && decided.is_quiesced() {
            return self.retain_acknowledged(messages, maintenance).await;
        }
        self.dispatch_acknowledged(messages, decided, maintenance)
            .await
    }

    /// The charges of a payload `cost` describes, or `None` once the payload it names by `metadata`
    /// was consumed as a rate-limit rejection.
    fn charges_or_reject(
        &self,
        cost: PayloadCost,
        metadata: &IngestMetadataRow<'_>,
    ) -> Option<Vec<nervix_rate_limit::Charge>> {
        match cost {
            PayloadCost::Charges(charges) => Some(charges),
            PayloadCost::Rejected { clause, cause } => {
                self.reject_rate_limited(clause, cause, metadata);
                None
            }
        }
    }

    /// Admits the payload `metadata` names, which costs `charges`, through this unit's allowance.
    fn admit_or_reject(
        &mut self,
        charges: &[nervix_rate_limit::Charge],
        metadata: &IngestMetadataRow<'_>,
    ) -> IngestorIntakeResult<PayloadAdmission> {
        let allowance = self
            .allowance
            .as_mut()
            .verified("only an ingestor with a RATE LIMIT allowance costs its payloads");
        let decision = allowance
            .admit(charges)
            .change_context(IngestorIntakeError::RateLimit)?;
        match decision {
            AllowanceDecision::Admitted => Ok(PayloadAdmission::Admitted),
            AllowanceDecision::WaitUntil(until) => Ok(PayloadAdmission::HoldUntil(until)),
            AllowanceDecision::AboveBurst {
                clause,
                cost,
                burst,
            } => {
                self.reject_rate_limited(
                    clause,
                    RateLimitRejectionCause::AboveBurst { cost, burst },
                    metadata,
                );
                Ok(PayloadAdmission::Rejected)
            }
        }
    }

    /// Consumes the payload `metadata` names as the rejection of the clause at `clause`, from 1.
    fn reject_rate_limited(
        &self,
        clause: usize,
        cause: RateLimitRejectionCause,
        metadata: &IngestMetadataRow<'_>,
    ) {
        let allowance = self
            .allowance
            .as_ref()
            .verified("only an ingestor with a RATE LIMIT allowance costs its payloads");
        allowance.reject(&RateLimitRejection::new(
            clause,
            cause,
            metadata,
            actual_utc_now(),
        ));
    }

    /// Holds this intake back until `until`, when the unit's allowance has room for the payload
    /// it holds back again, and counts the hold. The open ingest group is flushed whenever its
    /// cadence falls due meanwhile. A stop ends the hold and the intake: nothing the host had not
    /// yet taken in is dispatched.
    async fn hold_intake(
        &mut self,
        until: Instant,
        mut maintenance: Option<&mut dyn IngestorReadHold>,
    ) -> IngestorIntakeResult<()> {
        enum HoldWake {
            FlushOrStopChanged,
            Stopped,
            TransportFailed(Report<IngestorError>),
        }

        let started = Instant::now();
        if let Some(allowance) = &self.allowance {
            allowance.record_hold_started();
        }
        let mut retry_after = None;
        let ended = 'hold: loop {
            let transport = reborrow_maintenance(&mut maintenance);
            let mut servicing = pin!(async move {
                if let Some(delay) = retry_after {
                    sleep(delay).await;
                }
                maintain_held_transport(transport, Some(until)).await
            });
            loop {
                nervix_primitives::task::consume_budget().await;
                // A stop an earlier wait already saw on this receiver changes it no more.
                if *self.delivery_stop.borrow() {
                    break 'hold Err(Report::new(IngestorIntakeError::Stopped));
                }
                let next_flush = self.collector.next_flush();
                let delivery_stop = &mut self.delivery_stop;
                let interrupted = async {
                    nervix_primitives::select! {
                        changed = delivery_stop.changed() => {
                            if changed.is_err() {
                                HoldWake::Stopped
                            } else {
                                HoldWake::FlushOrStopChanged
                            }
                        }
                        () = wait_for_flush(next_flush) => HoldWake::FlushOrStopChanged,
                        error = &mut servicing => HoldWake::TransportFailed(error),
                    }
                };
                // The deadline is the boundary's timer. Once it passes, the caller asks the
                // allowance again.
                let Ok(wake) = timeout_at(until, interrupted).await else {
                    break 'hold Ok(());
                };
                match wake {
                    HoldWake::Stopped => {
                        break 'hold Err(Report::new(IngestorIntakeError::Stopped));
                    }
                    HoldWake::FlushOrStopChanged => {}
                    HoldWake::TransportFailed(error) => {
                        // A control failure judged none of this batch's records. Retry the
                        // control work while the records keep their ordinary allowance and
                        // settlement.
                        self.report_error(format!("{error:#}"));
                        retry_after = Some(self.runtime.inner.data_plane.ingestor_error_retry());
                        break;
                    }
                }
                // The stop signal changed, which the next turn reads, or a flush fell due.
                if self
                    .collector
                    .next_flush()
                    .is_some_and(|due| due <= Instant::now())
                    && let Err(error) = self.flush().await
                {
                    break 'hold Err(error);
                }
            }
        };
        if let Some(allowance) = &self.allowance {
            allowance.record_hold_ended(started.elapsed());
        }
        ended
    }

    /// Unacknowledged input the quiesce control decides on as one payload, which it buffers,
    /// drops, or lets dispatch: input read while the ingestor is quiesced, or a batch whose
    /// decision changed while it waited for the node's extension workers.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "the ingestor host routes admitted payloads and tracks their acknowledgements"
        )
    )]
    async fn retain_unacknowledged(
        &mut self,
        messages: Vec<IngestorIntakeMessage<'_>>,
        maintenance: Option<&mut dyn IngestorReadHold>,
    ) -> IngestorIntakeResult<()> {
        let mut entries = Vec::with_capacity(messages.len());
        for message in messages {
            nervix_primitives::task::consume_budget().await;
            let metadata = BufferedIngestMetadata::retain(&message.metadata);
            entries.push((message.payload.to_vec(), metadata));
        }
        let payload = BufferedIngestPayload::batch(entries, actual_utc_now());
        self.intake_unacknowledged_payload(payload, maintenance)
            .await?;
        Ok(())
    }

    /// Acknowledged input read while the ingestor is quiesced, with `maintenance` servicing the
    /// transport for as long as the messages the quiesce control lets dispatch wait.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "the ingestor host routes admitted payloads and tracks their acknowledgements"
        )
    )]
    async fn retain_acknowledged(
        &mut self,
        messages: Vec<IngestorIntakeMessage<'_>>,
        maintenance: Option<&mut dyn IngestorReadHold>,
    ) -> IngestorIntakeResult<RuntimeBatchAcknowledgement> {
        // Observed before the decisions are taken, so a newer one is never missed.
        let decided = self.quiesce.observation();
        let admitted = self.admit_acknowledged(messages).await;
        self.dispatch_acknowledged(admitted, decided, maintenance)
            .await
    }

    /// The messages of an acknowledged run that the quiesce control lets dispatch, deciding on
    /// each on its own as on input read while quiesced.
    ///
    /// A message it admits is dispatched with its acknowledgement root as it would be unquiesced.
    /// One it buffers or drops adds nothing for the batch to wait on, because the buffer or the drop
    /// policy has taken it over from the ingestor, so its position is settled with the rest of the
    /// batch.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "the ingestor host routes admitted payloads and tracks their acknowledgements"
        )
    )]
    async fn admit_acknowledged<'m>(
        &self,
        messages: Vec<IngestorIntakeMessage<'m>>,
    ) -> Vec<IngestorIntakeMessage<'m>> {
        let mut admitted = Vec::with_capacity(messages.len());
        for message in messages {
            nervix_primitives::task::consume_budget().await;
            let metadata = BufferedIngestMetadata::retain(&message.metadata);
            let retained = BufferedIngestPayload::new(message.payload, metadata, actual_utc_now());
            match self.quiesce.intake(retained, false) {
                IngestorQuiesceIntake::Dispatch(_) => admitted.push(message),
                IngestorQuiesceIntake::Buffered
                | IngestorQuiesceIntake::Dropped
                | IngestorQuiesceIntake::Rejected => {}
            }
        }
        admitted
    }

    /// Decodes an acknowledged batch into an ingest group of its own and dispatches it, returning
    /// the acknowledgement the batch's ingestor waits on.
    ///
    /// A payload its codec refuses is consumed as a decode rejection: its root resolves at once, so
    /// the batch's positions are acknowledged once the graph acknowledged the rest. When the node's
    /// extension workers have no room for the batch's unfolding, the batch waits for a place and
    /// is never refused: its ingestor takes nothing further from its transport, `maintenance`
    /// keeps the transport serviced, and the waiting batch counts as work its unit admitted. Its
    /// `ACK TIMEOUT` starts only once it is dispatched. The wait ends when the ingestor stops, which
    /// leaves the batch's positions unconfirmed for its transport to present again, or when a
    /// quiesce decision newer than `decided` arrives: the quiesce control then decides on each of
    /// its messages as on input read while quiesced, unless the ingestor's input bypasses the
    /// control, in which case the batch waits again.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "the ingestor host routes admitted payloads and tracks their acknowledgements"
        )
    )]
    async fn dispatch_acknowledged(
        &mut self,
        mut messages: Vec<IngestorIntakeMessage<'_>>,
        mut decided: IngestorQuiesceObservation,
        mut maintenance: Option<&mut dyn IngestorReadHold>,
    ) -> IngestorIntakeResult<RuntimeBatchAcknowledgement> {
        let _held = NodeQuiesceWorkGuard::begin(self.work.clone());
        let (mut collector, payloads) = loop {
            nervix_primitives::task::consume_budget().await;
            if messages.is_empty() {
                let roots = BatchRoots::new(&self.ack_root_trackers, 0);
                return Ok(self.batch_acknowledgement(roots));
            }
            let mut collector = IngestRouteCollector::new(
                self.collector.projection.clone(),
                messages.len(),
                self.metrics.clone(),
                self.runtime.inner.data_plane.ingest_group_idle_flush(),
            );
            let decode = self.runtime.decode_raw_ingest_payload(
                &mut collector,
                &self.codec,
                messages.iter().map(batch_payload),
            );
            let mut transport = WaitingTransport {
                maintenance: reborrow_maintenance(&mut maintenance),
                runtime: &self.runtime,
                domain: &self.domain,
                ingestor: &self.ingestor,
            };
            let delivery = self
                .quiesce
                .run_until_redecided(
                    &mut decided,
                    &mut self.delivery_stop,
                    transport.serve(decode),
                )
                .await;
            match delivery {
                LiveDeliveryEnd::Completed(Ok(payloads)) => break (collector, payloads),
                LiveDeliveryEnd::Completed(Err(refusal)) => {
                    // A wait for a place ends in a refusal only once the node's executor admits no
                    // more work, which happens only as the node stops.
                    return Err(refusal.change_context(IngestorIntakeError::Stopped));
                }
                LiveDeliveryEnd::Stopped => {
                    return Err(Report::new(IngestorIntakeError::Stopped));
                }
                LiveDeliveryEnd::Redecide => {
                    // An ingestor whose input bypasses the quiesce control dispatches what it
                    // already read whatever the decision, so its batch waits again.
                    if self.buffered_intake {
                        decided = self.quiesce.observation();
                        messages = self.admit_acknowledged(messages).await;
                    }
                }
            }
        };

        let ingested_at = actual_utc_now();
        let mut roots = BatchRoots::new(&self.ack_root_trackers, messages.len());
        for refusal in &payloads.refused {
            nervix_primitives::task::consume_budget().await;
            self.consume_refused(refusal, ingested_at);
            roots.consumed();
        }
        let metadata = payloads.decoded;
        if metadata.is_empty() {
            return Ok(self.batch_acknowledgement(roots));
        }

        let mut dispatched = Vec::with_capacity(metadata.len());
        let mut acks = Vec::with_capacity(metadata.len());
        for _ in &metadata {
            nervix_primitives::task::consume_budget().await;
            let root = roots.dispatched();
            if self.branched_senders.is_empty() {
                acks.push(root.clone());
            } else {
                acks.push(root.attached());
            }
            dispatched.push(root);
        }

        self.runtime
            .dispatch_ingested_records(IngestGroupDispatch {
                handles: &self.handles,
                collector: &mut collector,
                domain: &self.domain,
                ingestor: &self.ingestor,
                timestamp_source: self.timestamp_source.as_ref(),
                output_routes: &self.output_routes,
                filter_where: self.filter_where.as_ref(),
                metadata: &metadata,
                ingested_at,
                acks,
            })
            .await
            .change_context(IngestorIntakeError::Dispatch)?;
        self.runtime
            .flush_ingest_collector(
                &self.domain,
                &self.ingestor,
                &self.branched_senders,
                &mut collector,
            )
            .await
            .change_context(IngestorIntakeError::Flush)?;

        for root in dispatched {
            root.ack_success();
        }
        Ok(self.batch_acknowledgement(roots))
    }

    /// The acknowledgement of a batch that waits on `roots`. They are confirmed roots, which the
    /// batch keeps outstanding until its ingestor has settled the batch on its transport.
    fn batch_acknowledgement(&self, roots: BatchRoots<'_>) -> RuntimeBatchAcknowledgement {
        roots.acknowledgement(self.shutdown.clone(), self.confirmation_delay)
    }

    /// Decodes an unacknowledged batch read while the ingestor was not quiesced into the instance's
    /// open ingest group, and accepts it there.
    ///
    /// Its ingestor cannot present the batch again, so when the node's extension workers have no
    /// room for its unfolding, the batch waits for a place and is never refused: its ingestor takes
    /// nothing further from its transport, `maintenance` keeps the transport serviced, and the
    /// waiting batch counts as work its unit admitted. The wait ends when the ingestor stops, which
    /// leaves the batch's positions unconfirmed for a transport that keeps them to present again,
    /// or when a quiesce decision newer than `decided` arrives: the quiesce control then decides on
    /// the batch as on input read while quiesced, unless the ingestor's input bypasses the control,
    /// in which case the batch waits again.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "the ingestor host routes admitted payloads and tracks their acknowledgements"
        )
    )]
    async fn dispatch_unacknowledged(
        &mut self,
        messages: Vec<IngestorIntakeMessage<'_>>,
        mut decided: IngestorQuiesceObservation,
        mut maintenance: Option<&mut dyn IngestorReadHold>,
    ) -> IngestorIntakeResult<()> {
        let held = NodeQuiesceWorkGuard::begin(self.work.clone());
        let payloads = loop {
            nervix_primitives::task::consume_budget().await;
            let decode = self.runtime.decode_raw_ingest_payload(
                &mut self.collector,
                &self.codec,
                messages.iter().map(batch_payload),
            );
            let mut transport = WaitingTransport {
                maintenance: reborrow_maintenance(&mut maintenance),
                runtime: &self.runtime,
                domain: &self.domain,
                ingestor: &self.ingestor,
            };
            let delivery = self
                .quiesce
                .run_until_redecided(
                    &mut decided,
                    &mut self.delivery_stop,
                    transport.serve(decode),
                )
                .await;
            match delivery {
                LiveDeliveryEnd::Completed(Ok(payloads)) => break payloads,
                LiveDeliveryEnd::Completed(Err(refusal)) => {
                    // A wait for a place ends in a refusal only once the node's executor admits no
                    // more work, which happens only as the node stops.
                    return Err(refusal.change_context(IngestorIntakeError::Stopped));
                }
                LiveDeliveryEnd::Stopped => {
                    self.collector.discard_undispatched_payloads();
                    self.report_stopped_delivery();
                    return Err(Report::new(IngestorIntakeError::Stopped));
                }
                LiveDeliveryEnd::Redecide => {
                    self.collector.discard_undispatched_payloads();
                    // An ingestor whose input bypasses the quiesce control dispatches what it
                    // already read whatever the decision, so its batch waits again.
                    if !self.buffered_intake {
                        continue;
                    }
                    // The quiesce control takes the batch over, and counts what it keeps itself.
                    drop(held);
                    return self.retain_unacknowledged(messages, maintenance).await;
                }
            }
        };

        let ingested_at = actual_utc_now();
        let metadata = self.consume_refused_payloads(payloads, ingested_at).await;
        if metadata.is_empty() {
            return Ok(());
        }
        let acks = vec![AckSet::empty(); metadata.len()];
        self.runtime
            .dispatch_ingested_records(IngestGroupDispatch {
                handles: &self.handles,
                collector: &mut self.collector,
                domain: &self.domain,
                ingestor: &self.ingestor,
                timestamp_source: self.timestamp_source.as_ref(),
                output_routes: &self.output_routes,
                filter_where: self.filter_where.as_ref(),
                metadata: &metadata,
                ingested_at,
                acks,
            })
            .await
            .change_context(IngestorIntakeError::Dispatch)?;
        if self.flush_each_intake
            || self.collector.len()
                >= self
                    .runtime
                    .inner
                    .data_plane
                    .ingest_group_max_rows()
                    .arch_into()
        {
            self.flush().await?;
        }
        Ok(())
    }

    /// Hands an unacknowledged payload this instance read to the quiesce control, and delivers it
    /// when the control lets it dispatch, with `maintenance` servicing the transport for as long as
    /// it waits. Answers whether its messages entered the ingest group.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "the ingestor host routes admitted payloads and tracks their acknowledgements"
        )
    )]
    async fn intake_unacknowledged_payload(
        &mut self,
        payload: BufferedIngestPayload,
        maintenance: Option<&mut dyn IngestorReadHold>,
    ) -> IngestorIntakeResult<bool> {
        // Observed before the decision is taken, so a newer one is never missed.
        let decided = self.quiesce.observation();
        match self.quiesce.intake(payload, false) {
            IngestorQuiesceIntake::Dispatch(payload) => {
                self.deliver_unacknowledged(payload, decided, maintenance)
                    .await
            }
            IngestorQuiesceIntake::Buffered
            | IngestorQuiesceIntake::Dropped
            | IngestorQuiesceIntake::Rejected => Ok(false),
        }
    }

    /// Delivers an unacknowledged payload the quiesce control let dispatch under `decided`, and
    /// answers whether its messages entered the ingest group.
    ///
    /// When the node's extension workers have no room for its unfolding, the payload waits for a
    /// place and is never refused: its ingestor takes nothing further from its transport,
    /// `maintenance` keeps the transport serviced, and the waiting payload counts as work its unit
    /// admitted. The wait ends when the ingestor stops, which leaves the payload undelivered, or
    /// when a newer quiesce decision arrives, under which the control decides on the payload again:
    /// a buffer retains it, a drop policy drops and counts it, and a suspension lets it dispatch,
    /// so it waits on.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "the ingestor host routes admitted payloads and tracks their acknowledgements"
        )
    )]
    async fn deliver_unacknowledged(
        &mut self,
        mut payload: BufferedIngestPayload,
        mut decided: IngestorQuiesceObservation,
        mut maintenance: Option<&mut dyn IngestorReadHold>,
    ) -> IngestorIntakeResult<bool> {
        let _held = NodeQuiesceWorkGuard::begin(self.work.clone());
        let decoded = loop {
            nervix_primitives::task::consume_budget().await;
            let decode = self.runtime.decode_raw_ingest_payload(
                &mut self.collector,
                &self.codec,
                payload.indexed_payloads(),
            );
            let mut transport = WaitingTransport {
                maintenance: reborrow_maintenance(&mut maintenance),
                runtime: &self.runtime,
                domain: &self.domain,
                ingestor: &self.ingestor,
            };
            let delivery = self
                .quiesce
                .run_until_redecided(
                    &mut decided,
                    &mut self.delivery_stop,
                    transport.serve(decode),
                )
                .await;
            match delivery {
                LiveDeliveryEnd::Completed(Ok(payloads)) => break payloads,
                LiveDeliveryEnd::Completed(Err(refusal)) => {
                    // A wait for a place ends in a refusal only once the node's executor admits no
                    // more work, which happens only as the node stops.
                    return Err(refusal.change_context(IngestorIntakeError::Stopped));
                }
                LiveDeliveryEnd::Stopped => {
                    self.collector.discard_undispatched_payloads();
                    self.report_stopped_delivery();
                    return Err(Report::new(IngestorIntakeError::Stopped));
                }
                LiveDeliveryEnd::Redecide => {
                    self.collector.discard_undispatched_payloads();
                    decided = self.quiesce.observation();
                    match self.quiesce.intake(payload, false) {
                        IngestorQuiesceIntake::Dispatch(returned) => payload = returned,
                        IngestorQuiesceIntake::Buffered
                        | IngestorQuiesceIntake::Dropped
                        | IngestorQuiesceIntake::Rejected => return Ok(false),
                    }
                }
            }
        };

        let payloads = decoded.map(|index| payload.metadata_row(index));
        let metadata = self
            .consume_refused_payloads(payloads, payload.observed_at())
            .await;
        if metadata.is_empty() {
            return Ok(false);
        }
        self.runtime
            .accept_raw_ingest_payload(RawIngestAcceptance {
                handles: &self.handles,
                domain: &self.domain,
                ingestor: &self.ingestor,
                timestamp_source: self.timestamp_source.as_ref(),
                output_routes: &self.output_routes,
                filter_where: self.filter_where.as_ref(),
                metadata: &metadata,
                ingested_at: payload.observed_at(),
                collector: &mut self.collector,
            })
            .await
            .change_context(IngestorIntakeError::Dispatch)?;
        if self.flush_each_intake
            || self.collector.len()
                >= self
                    .runtime
                    .inner
                    .data_plane
                    .ingest_group_max_rows()
                    .arch_into()
        {
            self.flush().await?;
        }
        Ok(true)
    }

    /// Consumes every payload of an unacknowledged or retained batch its codec refused, as the
    /// ingestor took the batch in at `ingested_at`, and returns the metadata rows of the payloads
    /// that decoded.
    async fn consume_refused_payloads<'m>(
        &self,
        payloads: SplitPayloads<IngestMetadataRow<'m>>,
        ingested_at: Timestamp,
    ) -> Vec<IngestMetadataRow<'m>> {
        for refusal in &payloads.refused {
            nervix_primitives::task::consume_budget().await;
            self.consume_refused(refusal, ingested_at);
        }
        payloads.decoded
    }

    /// Records that the ingestor stopped while a payload it took waited for the node's extension
    /// workers. The payload never entered its ingest group, and its positions stay unconfirmed, so
    /// a transport that keeps them presents it again.
    fn report_stopped_delivery(&self) {
        debug!(
            domain = self.domain.as_str(),
            ingestor = self.ingestor.as_str(),
            "the ingestor stopped while a payload it took waited for the node's extension workers"
        );
    }
}

/// The payload bytes one ingestor message lends to its ingest group, with the metadata row that stays
/// with them whatever their codec decides.
fn batch_payload<'a>(
    message: &IngestorIntakeMessage<'a>,
) -> BatchPayload<'a, IngestMetadataRow<'a>> {
    BatchPayload {
        payload: message.payload,
        entry: message.metadata,
    }
}

#[async_trait]
impl IngestorLoopServices for RuntimeIngestorHost {
    fn connector_host(&self) -> IngestorHost {
        self.connector_host.handle().clone()
    }

    fn record_read(&self, outcome: IngestorReadOutcome) {
        self.interactions.reads.read(outcome);
    }

    fn record_read_payloads(&self, payloads: usize, bytes: u64) {
        self.interactions.reads.payloads(payloads, bytes);
    }

    async fn intake_unacknowledged(
        &mut self,
        messages: Vec<IngestorIntakeMessage<'_>>,
        mut maintenance: Option<&mut dyn IngestorReadHold>,
    ) -> IngestorIntakeResult<()> {
        let costs = match &self.allowance {
            Some(allowance) => {
                let run = ProgramRun {
                    executor: self.runtime.executor(),
                    now: actual_utc_now(),
                    ack_timing: self.handles.remote_ack_timing(),
                };
                allowance
                    .costs(run, &metadata_rows(&messages), None)
                    .await
                    .change_context(IngestorIntakeError::RateLimit)?
            }
            None => return self.take_in_unacknowledged(messages, maintenance).await,
        };
        let mut run = Vec::with_capacity(messages.len());
        for (message, cost) in messages.into_iter().zip(costs) {
            nervix_primitives::task::consume_budget().await;
            let Some(charges) = self.charges_or_reject(cost, &message.metadata) else {
                continue;
            };
            loop {
                nervix_primitives::task::consume_budget().await;
                match self.admit_or_reject(&charges, &message.metadata)? {
                    PayloadAdmission::Admitted => {
                        run.push(message);
                        break;
                    }
                    PayloadAdmission::Rejected => break,
                    PayloadAdmission::HoldUntil(until) => {
                        // What the allowance admitted goes on before the hold, so a payload never
                        // waits for the allowance of the payloads behind it.
                        if !run.is_empty() {
                            self.take_in_unacknowledged(
                                std::mem::take(&mut run),
                                reborrow_maintenance(&mut maintenance),
                            )
                            .await?;
                        }
                        self.hold_intake(until, reborrow_maintenance(&mut maintenance))
                            .await?;
                    }
                }
            }
        }
        if run.is_empty() {
            return Ok(());
        }
        self.take_in_unacknowledged(run, maintenance).await
    }

    async fn intake_acknowledged(
        &mut self,
        messages: Vec<IngestorIntakeMessage<'_>>,
        mut maintenance: Option<&mut dyn IngestorReadHold>,
    ) -> IngestorIntakeResult<IngestorBatchAcknowledgement> {
        let costs = match &self.allowance {
            Some(allowance) => {
                let run = ProgramRun {
                    executor: self.runtime.executor(),
                    now: actual_utc_now(),
                    ack_timing: self.handles.remote_ack_timing(),
                };
                allowance
                    .costs(run, &metadata_rows(&messages), None)
                    .await
                    .change_context(IngestorIntakeError::RateLimit)?
            }
            None => {
                let acknowledgement = self.take_in_acknowledged(messages, maintenance).await?;
                return Ok(IngestorBatchAcknowledgement::new(acknowledgement));
            }
        };
        let mut acknowledgement: Option<RuntimeBatchAcknowledgement> = None;
        let mut run = Vec::with_capacity(messages.len());
        for (message, cost) in messages.into_iter().zip(costs) {
            nervix_primitives::task::consume_budget().await;
            let Some(charges) = self.charges_or_reject(cost, &message.metadata) else {
                continue;
            };
            loop {
                nervix_primitives::task::consume_budget().await;
                match self.admit_or_reject(&charges, &message.metadata)? {
                    PayloadAdmission::Admitted => {
                        run.push(message);
                        break;
                    }
                    PayloadAdmission::Rejected => break,
                    PayloadAdmission::HoldUntil(until) => {
                        // What the allowance admitted is dispatched before the hold, and its roots
                        // join the batch's acknowledgement, which arms its ACK TIMEOUT only once
                        // the last payload was admitted and taken in.
                        if !run.is_empty() {
                            let taken = self
                                .take_in_acknowledged(
                                    std::mem::take(&mut run),
                                    reborrow_maintenance(&mut maintenance),
                                )
                                .await?;
                            join_run(&mut acknowledgement, taken);
                        }
                        self.hold_intake(until, reborrow_maintenance(&mut maintenance))
                            .await?;
                    }
                }
            }
        }
        if !run.is_empty() {
            let taken = self.take_in_acknowledged(run, maintenance).await?;
            join_run(&mut acknowledgement, taken);
        }
        let acknowledgement = match acknowledgement {
            Some(acknowledgement) => acknowledgement,
            None => self.batch_acknowledgement(BatchRoots::new(&self.ack_root_trackers, 0)),
        };
        Ok(IngestorBatchAcknowledgement::new(acknowledgement))
    }

    async fn flush(&mut self) -> IngestorIntakeResult<()> {
        self.runtime
            .flush_ingest_collector(
                &self.domain,
                &self.ingestor,
                &self.branched_senders,
                &mut self.collector,
            )
            .await
            .change_context(IngestorIntakeError::Flush)
    }

    async fn replay_buffered(&mut self) -> IngestorIntakeResult<bool> {
        self.deliver_retained().await
    }

    fn next_flush(&self) -> Option<Instant> {
        self.collector.next_flush()
    }

    fn should_suspend_intake(&self) -> bool {
        self.quiesce.should_suspend_intake()
    }

    async fn wait_for_quiesce_change(&mut self) {
        self.quiesce
            .wait_for_change_since(&mut self.quiesce_observation)
            .await;
    }

    async fn wait_until_not_suspended(&mut self) {
        self.quiesce.wait_until_not_suspended().await;
    }

    async fn wait_until_active(&mut self) -> bool {
        loop {
            nervix_primitives::task::consume_budget().await;
            if !self
                .runtime
                .inner
                .fault_injection
                .ingestor_is_failed(&self.ingestor)
            {
                return true;
            }
            if self
                .runtime
                .wait_if_ingestor_faulted(
                    &self.status.connection,
                    &self.ingestor,
                    &mut self.shutdown,
                )
                .await
            {
                return false;
            }
        }
    }

    fn mark_ready(&self) {
        self.readiness.mark_ready();
    }

    fn mark_unready(&self) {
        self.readiness.mark_unready();
    }

    fn record_transient_error(&self, reason: String, retry_after: Duration) {
        self.status.connection.fail(
            reason,
            Some(RuntimeReconnectStatus {
                backoff: retry_after,
                retry_at: Instant::now() + retry_after,
            }),
        );
    }

    fn clear_transient_error(&self) {
        self.status.connection.clear();
    }

    fn report_error(&self, message: String) {
        self.runtime.events().report_error(format!(
            "ingestor error for ingestor '{}' in domain '{}': {message}",
            self.ingestor.as_str(),
            self.domain.as_str(),
        ));
    }

    fn record_acknowledgement(&self, outcome: &IngestorAcknowledgementOutcome) {
        self.interactions.acknowledgements.acknowledgement(outcome);
        match outcome {
            IngestorAcknowledgementOutcome::Acknowledged
            | IngestorAcknowledgementOutcome::Shutdown => {}
            IngestorAcknowledgementOutcome::Failed { reason } => {
                self.runtime.events().report_error(format!(
                    "ingestor ACK chain failed for ingestor '{}' in domain '{}': {reason}",
                    self.ingestor.as_str(),
                    self.domain.as_str(),
                ));
            }
            IngestorAcknowledgementOutcome::TimedOut { silence } => {
                self.runtime.events().report_error(format!(
                    "ingestor ACK chain for ingestor '{}' in domain '{}' timed out: no \
                     acknowledgement progress within ACK TIMEOUT {}",
                    self.ingestor.as_str(),
                    self.domain.as_str(),
                    humantime::format_duration(*silence),
                ));
            }
        }
    }

    fn record_transport_settlement(
        &self,
        operation: IngestorSettlementOperation,
        outcome: IngestorSettlementOutcome,
        elapsed: Duration,
    ) {
        self.interactions
            .acknowledgements
            .transport_settlement(operation, outcome, elapsed);
    }

    fn record_resume(&self, outcome: IngestorResumeOutcome) {
        self.interactions.acknowledgements.resume(outcome);
    }

    fn record_suspend(&self, cause: IngestorSuspendCause) {
        self.interactions.acknowledgements.suspend(cause);
    }

    fn record_transport_redeliveries(&self, positions: usize) {
        debug!(
            domain = self.domain.as_str(),
            ingestor = self.ingestor.as_str(),
            positions,
            "discarded positions of a lost connection that the broker redelivers"
        );
        self.interactions
            .transport_redeliveries
            .inc_by(positions.arch_into());
    }

    fn record_oversized_payloads(&self, payloads: NonZeroUsize) {
        self.interactions
            .oversized_payloads
            .inc_by(payloads.get().arch_into());
    }

    fn read_budget(&mut self, window: NonZeroUsize) -> IngestorReadBudget {
        match &self.allowance {
            Some(allowance) => allowance.read_budget(window),
            None => IngestorReadBudget::Take(window),
        }
    }

    fn record_rate_limit_hold_started(&self) {
        if let Some(allowance) = &self.allowance {
            allowance.record_hold_started();
        }
    }

    fn record_rate_limit_hold_ended(&self, held: Duration) {
        if let Some(allowance) = &self.allowance {
            allowance.record_hold_ended(held);
        }
    }

    fn record_unconfirmed_stop(&self, positions: usize) {
        self.interactions
            .acknowledgements
            .unconfirmed_stop(positions);
        info!(
            domain = self.domain.as_str(),
            ingestor = self.ingestor.as_str(),
            instance = self.instance_index,
            positions,
            "ingestor instance stopped before its transport confirmed positions it read; the \
             transport presents them again"
        );
    }
}

impl RuntimeIngestorHost {
    /// Delivers the oldest payload this instance's quiesce buffer retained, and answers whether it
    /// delivered one.
    ///
    /// Its sender gave the buffer ownership of a retained payload. Its unfolding waits for a place
    /// on the node's extension
    /// workers rather than being refused, and the payload stays retained, counted with its bytes,
    /// until its messages are accepted into the ingest group. A shutdown or a new quiesce ends
    /// that wait and leaves the payload at the front of the buffer, so it is delivered first when
    /// the buffer drains again. A payload its codec refuses leaves the buffer as a decode
    /// rejection.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "the ingestor host delivers one retained payload on each loop turn while its \
                      buffer drains"
        )
    )]
    async fn deliver_retained(&mut self) -> IngestorIntakeResult<bool> {
        let Some(retained) = self.quiesce.take_buffered() else {
            return Ok(false);
        };
        let decode = self.runtime.decode_raw_ingest_payload(
            &mut self.collector,
            &self.codec,
            retained.payload().indexed_payloads(),
        );
        let decoded = retained.run_until_interrupted(&self.shutdown, decode).await;
        let Some(decoded) = decoded else {
            // Dropping returns the payload to the front or removes an abandoned request. In the
            // latter case the host can continue draining under the same pause decision.
            self.collector.discard_undispatched_payloads();
            return Ok(retained
                .reply()
                .is_some_and(endpoint_pause::EndpointPauseReply::abandoned));
        };
        let payloads = match decoded {
            Ok(payloads) => payloads,
            Err(refusal) => {
                // A job that waits for a place is refused only by an executor that no longer
                // admits work. The refusal judged nothing, so the payload stays retained.
                debug!(
                    domain = self.domain.as_str(),
                    ingestor = self.ingestor.as_str(),
                    error = ?refusal,
                    "the node could not take a retained payload's unfolding"
                );
                return Ok(false);
            }
        };
        if retained.is_endpoint() {
            if self.quiesce.is_quiesced() {
                self.collector.discard_undispatched_payloads();
                return Ok(false);
            }
            if retained.reply().is_some_and(|reply| !reply.admit()) {
                self.collector.discard_undispatched_payloads();
                if let Some(reply) = retained.refuse_endpoint() {
                    reply.answer(endpoint_pause::EndpointPauseOutcome::Finished(
                        EndpointRequestOutcome::NotAdmitted(
                            endpoint_acknowledgement::EndpointAdmissionRefusal::PauseExpired,
                        ),
                    ));
                }
                return Ok(true);
            }
            let mut delivery = retained.into_endpoint(&self.quiesce);
            if let Some(reply) = delivery.reply.take() {
                self.deliver_waiting_endpoint(&delivery.payload, payloads, reply)
                    .await?;
            } else {
                self.dispatch_retained_payload(&delivery.payload, payloads)
                    .await?;
            }
            return Ok(true);
        }
        // What its codec refused is consumed, and the payload's other messages are in the group, so
        // it leaves the buffer before the group accepts them.
        let payload = retained.finish();
        self.dispatch_retained_payload(&payload, payloads).await?;
        Ok(true)
    }

    async fn dispatch_retained_payload(
        &mut self,
        payload: &BufferedIngestPayload,
        payloads: SplitPayloads<usize>,
    ) -> IngestorIntakeResult<()> {
        let payloads = payloads.map(|index| payload.metadata_row(index));
        let metadata = self
            .consume_refused_payloads(payloads, payload.observed_at())
            .await;
        if metadata.is_empty() {
            return Ok(());
        }
        self.runtime
            .accept_raw_ingest_payload(RawIngestAcceptance {
                handles: &self.handles,
                domain: &self.domain,
                ingestor: &self.ingestor,
                timestamp_source: self.timestamp_source.as_ref(),
                output_routes: &self.output_routes,
                filter_where: self.filter_where.as_ref(),
                metadata: &metadata,
                ingested_at: payload.observed_at(),
                collector: &mut self.collector,
            })
            .await
            .change_context(IngestorIntakeError::Dispatch)?;
        if self.flush_each_intake
            || self.collector.len()
                >= self
                    .runtime
                    .inner
                    .data_plane
                    .ingest_group_max_rows()
                    .arch_into()
        {
            self.flush().await?;
        }
        Ok(())
    }

    /// Admits one retained endpoint body in order and hands its reply to the waiting request.
    /// The request waits for the root after the replay task has moved on to the next body.
    async fn deliver_waiting_endpoint(
        &mut self,
        payload: &BufferedIngestPayload,
        decoded: SplitPayloads<usize>,
        reply: endpoint_pause::EndpointPauseReply,
    ) -> IngestorIntakeResult<()> {
        use endpoint_acknowledgement::EndpointInputRefusal;
        use endpoint_pause::EndpointPauseOutcome;

        let decoded = decoded.map(|index| payload.metadata_row(index));
        let metadata = self
            .consume_refused_payloads(decoded, payload.observed_at())
            .await;
        if metadata.is_empty() {
            reply.answer(EndpointPauseOutcome::Finished(
                EndpointRequestOutcome::Refused(EndpointInputRefusal::Codec),
            ));
            return Ok(());
        }
        let response_root = if reply.acknowledged() {
            Some(self.handles.tracked_root())
        } else {
            None
        };
        let routed_ack = match &response_root {
            Some((root, _)) if self.branched_senders.is_empty() => root.clone(),
            Some((root, _)) => root.attached(),
            None => AckSet::empty(),
        };
        let dispatch = self
            .runtime
            .dispatch_ingested_records(IngestGroupDispatch {
                handles: &self.handles,
                collector: &mut self.collector,
                domain: &self.domain,
                ingestor: &self.ingestor,
                timestamp_source: self.timestamp_source.as_ref(),
                output_routes: &self.output_routes,
                filter_where: self.filter_where.as_ref(),
                metadata: &metadata,
                ingested_at: payload.observed_at(),
                acks: vec![routed_ack],
            })
            .await
            .change_context(IngestorIntakeError::Dispatch);
        let flush = self.flush().await;
        let completion = match response_root {
            Some((root, completion)) => {
                root.ack_success();
                Some(completion)
            }
            None => None,
        };
        if let Err(error) = dispatch.and(flush) {
            reply.answer(EndpointPauseOutcome::Finished(
                EndpointRequestOutcome::ProcessingFailed(
                    nervix_models::ClientProcessingFailure::Rejected,
                ),
            ));
            return Err(error);
        }
        let outcome = match completion {
            Some(_) if self.collector.input_refused() => EndpointPauseOutcome::Finished(
                EndpointRequestOutcome::Refused(EndpointInputRefusal::Route),
            ),
            Some(completion) => EndpointPauseOutcome::Acknowledging {
                completion,
                intake_ending: self.shutdown.clone(),
            },
            None => EndpointPauseOutcome::Finished(EndpointRequestOutcome::Completed),
        };
        reply.answer(outcome);
        Ok(())
    }
}

#[async_trait]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "the retained paced ingestor host handles every poll and acknowledgement"
    )
)]
trait PacedIngestorLoopServices: IngestorLoopServices {
    fn record_poll(&self, outcome: IngestorReadOutcome, elapsed: Duration);
    /// Takes in the messages `poll` returned, in intake batches of at most `intake_batch`
    /// messages, each an ingest group of its own.
    async fn intake_poll(
        &mut self,
        poll: IngestorPoll,
        intake_batch: NonZeroUsize,
    ) -> IngestorIntakeResult<bool>;
    fn should_skip_poll(&self) -> bool;
    /// Publishes a failed poll's or resume's `reason`, with the back-off hint a poll's answer
    /// stated.
    fn record_poll_error(&self, reason: String, hint: Option<BackoffHint>);
}

#[async_trait]
impl PacedIngestorLoopServices for RuntimeIngestorHost {
    fn record_poll(&self, outcome: IngestorReadOutcome, elapsed: Duration) {
        self.interactions.reads.poll(outcome, elapsed);
    }

    async fn intake_poll(
        &mut self,
        poll: IngestorPoll,
        intake_batch: NonZeroUsize,
    ) -> IngestorIntakeResult<bool> {
        RuntimeIngestorHost::intake_poll(self, poll, intake_batch).await
    }

    fn should_skip_poll(&self) -> bool {
        self.quiesce.should_skip_poll()
    }

    fn record_poll_error(&self, reason: String, hint: Option<BackoffHint>) {
        RuntimeIngestorHost::record_poll_error(self, reason, hint);
    }
}

#[async_trait]
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "the retained cadence selects each paced ingestor poll"
    )
)]
trait PacedIngestorCadence: Send + 'static {
    async fn next(&mut self, cancellation: &CancellationToken) -> DomainClockWaitResult<Timestamp>;
}

#[async_trait]
impl PacedIngestorCadence for DomainCadence {
    async fn next(&mut self, cancellation: &CancellationToken) -> DomainClockWaitResult<Timestamp> {
        let occurrence = DomainCadence::next(self, cancellation).await?;
        Ok(occurrence.due_at())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PacedIngestorAction {
    Poll,
    Restart,
    Stop,
}

/// What the wait of a poll its predecessor's answer asked to defer ended with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DeferredPoll {
    /// Poll the beat due at this instant.
    Poll(Timestamp),
    Restart,
    Stop,
}

/// The instant a failed poll's answer asked the next poll to wait for: the wait its back-off hint
/// names, from now. A failure without a hint, and a wait no instant represents, defer nothing.
fn paced_poll_deferral(hint: Option<BackoffHint>) -> Option<Instant> {
    let hint = hint?;
    Instant::now().checked_add(hint.delay())
}

/// Defers the poll of the beat due at `due_at` to `until`, the physical instant the failed poll
/// before it was asked to wait for, by at most one beat: when the cadence's next beat comes first,
/// the deferred beat is dropped and that next beat is polled instead. A poll with no such instant,
/// or one that has already passed, is not deferred at all. The deferred poll keeps its own beat as
/// its scheduled instant.
async fn defer_paced_poll<H, D>(
    host: &mut H,
    cadence: &mut D,
    cancellation: &CancellationToken,
    shutdown: &mut watch::Receiver<bool>,
    until: Option<Instant>,
    due_at: Timestamp,
) -> DeferredPoll
where
    H: PacedIngestorLoopServices,
    D: PacedIngestorCadence,
{
    let Some(until) = until else {
        return DeferredPoll::Poll(due_at);
    };
    let remaining = until.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return DeferredPoll::Poll(due_at);
    }
    nervix_primitives::select! {
        changed = shutdown.changed() => {
            if changed.is_err() || *shutdown.borrow() {
                DeferredPoll::Stop
            } else {
                DeferredPoll::Restart
            }
        }
        _ = host.wait_for_quiesce_change() => DeferredPoll::Restart,
        () = sleep(remaining) => DeferredPoll::Poll(due_at),
        next = cadence.next(cancellation) => match next {
            Ok(next) => DeferredPoll::Poll(next),
            Err(error) => {
                host.report_error(format!("could not advance ingestor cadence: {error:#}"));
                DeferredPoll::Stop
            }
        },
    }
}

async fn prepare_paced_ingestor<C, H>(
    connector: &mut C,
    host: &mut H,
    connector_host: &IngestorHost,
    ready: &mut bool,
    failed_poll: &mut bool,
    shutdown: &mut watch::Receiver<bool>,
    error_retry: Duration,
) -> PacedIngestorAction
where
    C: IngestorConnector,
    H: PacedIngestorLoopServices,
{
    if !host.wait_until_active().await {
        return PacedIngestorAction::Stop;
    }
    if host.should_suspend_intake() {
        flush_paced_ingestor(host).await;
        if *ready {
            host.record_suspend(IngestorSuspendCause::Quiesce);
            if let Err(error) = connector.suspend().await {
                host.report_error(format!("{error:#}"));
            }
            *ready = false;
            host.mark_unready();
        }
        let keep_running = nervix_primitives::select! {
            changed = shutdown.changed() => !(changed.is_err() || *shutdown.borrow()),
            _ = host.wait_until_not_suspended() => true,
        };
        return if keep_running {
            PacedIngestorAction::Restart
        } else {
            PacedIngestorAction::Stop
        };
    }

    if !*ready || connector.needs_resume() {
        if *ready && *failed_poll {
            // The failed poll left the ready connector needing a resume.
            host.record_suspend(IngestorSuspendCause::ReadFailure);
        }
        *failed_poll = false;
        flush_paced_ingestor(host).await;
        let resumed = connector.resume(connector_host).await;
        host.record_resume(IngestorResumeOutcome::from(&resumed));
        match resumed {
            Ok(IngestorResume::Ready) => {
                *ready = true;
                host.mark_ready();
                host.clear_transient_error();
            }
            Ok(IngestorResume::Waiting { retry_after }) => {
                *ready = false;
                host.mark_unready();
                return if wait_for_paced_retry(host, shutdown, retry_after).await {
                    PacedIngestorAction::Restart
                } else {
                    PacedIngestorAction::Stop
                };
            }
            Err(error) => {
                *ready = false;
                host.mark_unready();
                host.record_poll_error(format!("{error:#}"), None);
                return if wait_for_paced_retry(host, shutdown, error_retry).await {
                    PacedIngestorAction::Restart
                } else {
                    PacedIngestorAction::Stop
                };
            }
        }
    }

    PacedIngestorAction::Poll
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "the retained paced ingestor handles every poll, retry and acknowledgement"
    )
)]
async fn run_paced_ingestor<C, H, D>(
    mut connector: C,
    mut host: H,
    mut cadence: D,
    intake_batch: NonZeroUsize,
    mut shutdown: watch::Receiver<bool>,
    error_retry: Duration,
) where
    C: PacedIngestorConnector,
    H: PacedIngestorLoopServices,
    D: PacedIngestorCadence,
{
    let cadence_cancellation = CancellationToken::new();
    let connector_host = nervix_primitives::expect_lint!(
        nervix::lifecycle_call,
        "the paced loop takes its connector's handle once, before its first resume; every resume \
         and poll reuses it",
        host.connector_host()
    );
    let mut ready = false;
    let mut failed_poll = false;
    // The instant the last failed poll's answer asked the next poll to wait for, until that next
    // poll's beat takes it.
    let mut deferral: Option<Instant> = None;

    loop {
        nervix_primitives::task::consume_budget().await;
        let preparation = prepare_paced_ingestor(
            &mut connector,
            &mut host,
            &connector_host,
            &mut ready,
            &mut failed_poll,
            &mut shutdown,
            error_retry,
        )
        .await;
        match preparation {
            PacedIngestorAction::Poll => {}
            PacedIngestorAction::Restart => continue,
            PacedIngestorAction::Stop => break,
        }

        match host.replay_buffered().await {
            Ok(true) => {
                flush_paced_ingestor(&mut host).await;
                continue;
            }
            Ok(false) => {}
            Err(error) => host.report_error(format!("{error:#}")),
        }

        let due_at = nervix_primitives::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
                continue;
            }
            _ = host.wait_for_quiesce_change() => {
                continue;
            }
            due_at = cadence.next(&cadence_cancellation) => due_at,
        };
        let due_at = match due_at {
            Ok(due_at) => due_at,
            Err(error) => {
                host.report_error(format!("could not advance ingestor cadence: {error:#}"));
                break;
            }
        };
        let deferred = defer_paced_poll(
            &mut host,
            &mut cadence,
            &cadence_cancellation,
            &mut shutdown,
            deferral.take(),
            due_at,
        )
        .await;
        let due_at = match deferred {
            DeferredPoll::Poll(due_at) => due_at,
            DeferredPoll::Restart => continue,
            DeferredPoll::Stop => break,
        };
        if host.should_skip_poll() {
            continue;
        }

        let started_at = Instant::now();
        let poll = nervix_primitives::select! {
            changed = shutdown.changed() => {
                host.record_poll(IngestorReadOutcome::Interrupted, started_at.elapsed());
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
                continue;
            }
            _ = host.wait_for_quiesce_change() => {
                host.record_poll(IngestorReadOutcome::Interrupted, started_at.elapsed());
                continue;
            }
            poll = connector.poll(&connector_host, due_at) => poll,
        };
        let elapsed = started_at.elapsed();
        let poll = match poll {
            Ok(poll) => {
                let outcome = if poll.messages.is_empty() {
                    IngestorReadOutcome::Empty
                } else {
                    IngestorReadOutcome::Delivered
                };
                host.record_poll(outcome, elapsed);
                failed_poll = false;
                poll
            }
            Err(error) => {
                host.record_poll(IngestorReadOutcome::Failed, elapsed);
                // An answer asking to slow down defers the next poll to the instant it named, and
                // inspection shows the wait and its source until a poll succeeds.
                let hint = error.downcast_ref::<BackoffHint>().copied();
                deferral = paced_poll_deferral(hint);
                host.record_poll_error(format!("{error:#}"), hint);
                failed_poll = true;
                continue;
            }
        };
        host.clear_transient_error();
        match host.intake_poll(poll, intake_batch).await {
            Ok(true) => flush_paced_ingestor(&mut host).await,
            Ok(false) => {}
            // The ingestor stopped while the poll waited, which is no failure; the loop sees the
            // stop at its next turn.
            Err(error) if error.current_context().stopped() => {}
            Err(error) => host.report_error(format!("{error:#}")),
        }
    }

    flush_paced_ingestor(&mut host).await;
    if let Err(error) = nervix_primitives::expect_lint!(
        nervix::lifecycle_call,
        "terminal ingestor teardown closes its exact connector instance after the polling loop \
         ends",
        connector.close()
    )
    .await
    {
        host.report_error(format!("{error:#}"));
    }
    host.mark_unready();
}

async fn flush_paced_ingestor<H>(host: &mut H)
where
    H: IngestorLoopServices,
{
    if let Err(error) = host.flush().await {
        host.report_error(format!("{error:#}"));
    }
}

async fn wait_for_paced_retry<H>(
    host: &mut H,
    shutdown: &mut watch::Receiver<bool>,
    delay: Duration,
) -> bool
where
    H: IngestorLoopServices,
{
    nervix_primitives::select! {
        changed = shutdown.changed() => !(changed.is_err() || *shutdown.borrow()),
        _ = host.wait_for_quiesce_change() => true,
        _ = sleep(delay) => true,
    }
}

/// Runs a request-scoped ingestor until shutdown.
///
/// Its requests are admitted and dispatched on the request path through the intake the ingestor
/// bound, so the loop reads nothing from the ingestor. It replays what a quiesce buffer retained for
/// those requests once the buffer is released, and closes the ingestor at shutdown so its routes stop
/// receiving requests.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "the retained request ingestor handles every admitted request and acknowledgement"
    )
)]
pub(super) async fn run_request_ingestor<C>(
    mut connector: C,
    mut host: IngestorLoopHost,
    mut shutdown: watch::Receiver<bool>,
) where
    C: IngestorConnector,
{
    loop {
        nervix_primitives::task::consume_budget().await;
        match host.replay_buffered().await {
            Ok(true) => continue,
            Ok(false) => {}
            Err(error) => {
                host.report_error(format!("{error:#}"));
                continue;
            }
        }
        nervix_primitives::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
            }
            _ = host.wait_for_quiesce_change() => {}
        }
    }

    if let Err(error) = nervix_primitives::expect_lint!(
        nervix::lifecycle_call,
        "terminal ingestor teardown closes its exact connector instance after the polling loop \
         ends",
        connector.close()
    )
    .await
    {
        host.report_error(format!("{error:#}"));
    }
    host.mark_unready();
}

enum BatchDisposition<P> {
    Accepted,
    Retry,
    RetryRejection(Vec<P>),
    Shutdown,
}

/// How the loop settles the positions of one batch on the transport.
#[derive(Debug, Clone, Copy)]
struct BatchSettlement {
    position_class: PositionClass,
    /// How long the loop waits before it retries the batch, which the transient status of a
    /// confirmation or a rejection that failed states.
    retry_after: Duration,
}

#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "the retained ingestor handles every poll, retry and acknowledgement"
    )
)]
pub(super) async fn run_ingestor_instance_with_retry<C>(
    mut connector: C,
    mut host: IngestorLoopHost,
    policy: BrokerIngestorPolicy,
    mut shutdown: watch::Receiver<bool>,
    retry_settings: nervix_connector::RetryBackoffSettings,
) where
    C: BrokerIngestorConnector,
{
    let BrokerIngestorPolicy {
        error_retry,
        unacknowledged_poll_batch,
        acknowledgement,
        retry: retry_policy,
        position_class,
    } = policy;
    let connector_host = nervix_primitives::expect_lint!(
        nervix::lifecycle_call,
        "the broker loop takes its connector's handle once, before its first resume; every resume \
         and read reuses it",
        host.connector_host()
    );
    let mut retry_delay = retry_policy.backoff;
    let mut ready = false;
    // Whether the latest read failed, which suspends a connector that then needs a resume.
    let mut read_failed = false;
    let mut pending_rejection: Option<Vec<C::Position>> = None;

    loop {
        nervix_primitives::task::consume_budget().await;
        if !host.wait_until_active().await {
            break;
        }
        match host.replay_buffered().await {
            Ok(true) => continue,
            Ok(false) => {}
            Err(error) => host.report_error(format!("{error:#}")),
        }
        if host.should_suspend_intake() {
            flush_for_lifecycle(&mut host).await;
            if ready {
                host.record_suspend(IngestorSuspendCause::Quiesce);
                if let Err(error) = connector.suspend().await {
                    host.report_error(format!("{error:#}"));
                }
                ready = false;
                host.mark_unready();
            }
            nervix_primitives::select! {
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        break;
                    }
                }
                _ = host.wait_until_not_suspended() => {}
            }
            continue;
        }

        if !ready || connector.needs_resume() {
            if ready && read_failed {
                // The failed read left the ready connector needing a resume.
                host.record_suspend(IngestorSuspendCause::ReadFailure);
            }
            read_failed = false;
            flush_for_lifecycle(&mut host).await;
            let resumed = nervix_primitives::select! {
                biased;
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        break;
                    }
                    continue;
                }
                _ = host.wait_for_quiesce_change() => continue,
                resumed = connector.resume(&connector_host) => resumed,
            };
            host.record_resume(IngestorResumeOutcome::from(&resumed));
            match resumed {
                Ok(IngestorResume::Ready) => {
                    ready = true;
                    if position_class == PositionClass::BrokerRedelivered
                        && let Some(positions) = pending_rejection.take()
                    {
                        // The connection that delivered these positions is gone, and the broker
                        // redelivers everything it did not acknowledge. Rejecting them on the new
                        // connection could only fail again, so they are counted and dropped.
                        host.record_transport_redeliveries(positions.len());
                    }
                    if pending_rejection.is_none() {
                        host.mark_ready();
                    }
                    // A quiesce released while the ingestor was resuming was not waited on by
                    // anything, so the iteration starts over and replays what it buffered
                    // before the loop blocks on the next batch.
                    continue;
                }
                Ok(IngestorResume::Waiting { retry_after }) => {
                    ready = false;
                    host.mark_unready();
                    if !wait_for_retry(&mut host, &mut shutdown, retry_after).await {
                        break;
                    }
                    continue;
                }
                Err(error) => {
                    ready = false;
                    host.mark_unready();
                    let delay = ingestor_retry_delay(retry_delay, error_retry);
                    host.record_transient_error(ingestor_failure_reason(&error), delay);
                    host.report_error(format!("{error:#}"));
                    if !wait_for_retry(&mut host, &mut shutdown, delay).await {
                        break;
                    }
                    retry_delay = next_retry_delay(retry_delay, retry_policy, retry_settings);
                    continue;
                }
            }
        }

        // A failed rewind of a replayable ingestor leaves the connector's cursor beyond an
        // unacknowledged message. Reestablish its assignment and retry that same rewind before
        // reading another batch: acknowledging a later Kafka offset would otherwise commit past the
        // missing record. Only a replayable ingestor still holds a pending rejection here, because a
        // resume discards a broker-redelivered one and an ingestor without positions never keeps one.
        if let Some(positions) = pending_rejection.take() {
            let started_at = Instant::now();
            let rejected = connector.reject(&positions).await;
            host.record_transport_settlement(
                IngestorSettlementOperation::Reject,
                IngestorSettlementOutcome::from(&rejected),
                started_at.elapsed(),
            );
            if let Err(error) = rejected {
                let delay = ingestor_retry_delay(retry_delay, error_retry);
                host.record_transient_error(ingestor_failure_reason(&error), delay);
                host.report_error(format!("{error:#}"));
                pending_rejection = Some(positions);
                host.record_suspend(IngestorSuspendCause::Rejection);
                if let Err(error) = connector.suspend().await {
                    host.report_error(format!("{error:#}"));
                }
                ready = false;
                host.mark_unready();
                if !wait_for_retry(&mut host, &mut shutdown, delay).await {
                    break;
                }
                retry_delay = next_retry_delay(retry_delay, retry_policy, retry_settings);
                continue;
            }
            host.mark_ready();
        }

        // The read takes no more than the unit's RATE LIMIT allowance admits now, and none while
        // it admits nothing, so the transport keeps what the allowance cannot admit yet.
        let window = batch_request(acknowledgement, unacknowledged_poll_batch);
        let request = match host.read_budget(window.max_messages) {
            IngestorReadBudget::Take(max_messages) => IngestorBatchRequest {
                max_messages,
                ..window
            },
            IngestorReadBudget::WaitUntil(until) => {
                let maintenance = connector.hold_maintenance();
                match hold_for_allowance(&mut host, &mut shutdown, until, maintenance).await {
                    AllowanceHoldEnd::Returned | AllowanceHoldEnd::Restarting => continue,
                    AllowanceHoldEnd::Stopping => break,
                    AllowanceHoldEnd::Failed(error) => {
                        let delay = ingestor_retry_delay(retry_delay, error_retry);
                        host.record_transient_error(ingestor_failure_reason(&error), delay);
                        host.report_error(format!("{error:#}"));
                        if !wait_for_retry(&mut host, &mut shutdown, delay).await {
                            break;
                        }
                        retry_delay = next_retry_delay(retry_delay, retry_policy, retry_settings);
                        continue;
                    }
                }
            }
        };
        let read = read_batch(
            &mut connector,
            &mut host,
            &connector_host,
            &mut shutdown,
            request,
        )
        .await;
        let end = read.end;
        let messages = match read.into_outcome(&host) {
            ReadOutcome::TakeIn(messages) => {
                read_failed = false;
                messages
            }
            ReadOutcome::ResumeRequired => {
                ready = false;
                host.mark_unready();
                let delay = ingestor_retry_delay(retry_delay, error_retry);
                if !end.wait_for_retry(&mut host, &mut shutdown, delay).await {
                    break;
                }
                retry_delay = next_retry_delay(retry_delay, retry_policy, retry_settings);
                continue;
            }
            ReadOutcome::Closed => break,
            ReadOutcome::Failed(error) => {
                read_failed = true;
                let delay = ingestor_retry_delay(retry_delay, error_retry);
                host.record_transient_error(ingestor_failure_reason(&error), delay);
                host.report_error(format!("{error:#}"));
                if !end.wait_for_retry(&mut host, &mut shutdown, delay).await {
                    break;
                }
                retry_delay = next_retry_delay(retry_delay, retry_policy, retry_settings);
                continue;
            }
        };

        // What a cancelled read returns is taken in before the loop acts on the quiesce change or
        // the stop that cancelled it.
        if !messages.is_empty() {
            let retry_after = ingestor_retry_delay(retry_delay, error_retry);
            match handle_batch(&mut connector, &mut host, policy, retry_after, messages).await {
                BatchDisposition::Accepted => {
                    retry_delay = retry_policy.backoff;
                }
                BatchDisposition::Retry => {
                    let delay = ingestor_retry_delay(retry_delay, error_retry);
                    if !end.wait_for_retry(&mut host, &mut shutdown, delay).await {
                        break;
                    }
                    retry_delay = next_retry_delay(retry_delay, retry_policy, retry_settings);
                }
                BatchDisposition::RetryRejection(positions) => {
                    pending_rejection = Some(positions);
                    host.record_suspend(IngestorSuspendCause::Rejection);
                    if let Err(error) = connector.suspend().await {
                        host.report_error(format!("{error:#}"));
                    }
                    ready = false;
                    host.mark_unready();
                    let delay = ingestor_retry_delay(retry_delay, error_retry);
                    if !end.wait_for_retry(&mut host, &mut shutdown, delay).await {
                        break;
                    }
                    retry_delay = next_retry_delay(retry_delay, retry_policy, retry_settings);
                }
                BatchDisposition::Shutdown => break,
            }
        }
        if end.stops() {
            break;
        }
    }

    flush_for_lifecycle(&mut host).await;
    if let Err(error) = nervix_primitives::expect_lint!(
        nervix::lifecycle_call,
        "terminal ingestor teardown closes its exact connector instance after the polling loop \
         ends",
        connector.close()
    )
    .await
    {
        host.report_error(format!("{error:#}"));
    }
    host.mark_unready();
}

fn batch_request(
    acknowledgement: IngestorAckPolicy,
    unacknowledged_batch: NonZeroUsize,
) -> IngestorBatchRequest {
    match acknowledgement {
        IngestorAckPolicy::None => IngestorBatchRequest {
            max_messages: unacknowledged_batch,
            batch_timeout: None,
        },
        IngestorAckPolicy::Sequential { .. } => IngestorBatchRequest {
            max_messages: NonZeroUsize::MIN,
            batch_timeout: None,
        },
        IngestorAckPolicy::Parallel {
            max_in_flight,
            batch_timeout,
            ..
        } => IngestorBatchRequest {
            max_messages: max_in_flight,
            batch_timeout: Some(batch_timeout),
        },
    }
}

#[cfg_attr(
    nervix_lint,
    nervix::dispatch(
        reason = "the ingestor driver owns position cloning while this admitted batch retains its \
                  acknowledgement list"
    )
)]
async fn handle_batch<C>(
    connector: &mut C,
    host: &mut IngestorLoopHost,
    policy: BrokerIngestorPolicy,
    retry_after: Duration,
    messages: Vec<C::Message>,
) -> BatchDisposition<C::Position>
where
    C: BrokerIngestorConnector,
{
    let bytes = raw_payload_bytes(messages.iter().map(|message| message.payload()));
    host.record_read_payloads(messages.len(), bytes);
    let settlement = BatchSettlement {
        position_class: policy.position_class,
        retry_after,
    };
    if let (IngestorSettlement::Individual, IngestorAckPolicy::Parallel { timeout, .. }) =
        (C::SETTLEMENT, policy.acknowledgement)
    {
        return IndividualBatch::intake(host, messages, timeout, connector.hold_maintenance())
            .await
            .settle(connector, host, settlement)
            .await;
    }
    let positions = messages
        .iter()
        .map(|message| message.position().clone())
        .collect::<Vec<_>>();
    let intake_messages = messages
        .iter()
        .map(|message| IngestorIntakeMessage {
            payload: message.payload(),
            metadata: message.metadata(),
        })
        .collect();
    match policy.acknowledgement {
        IngestorAckPolicy::None => {
            let intake = host
                .intake_unacknowledged(intake_messages, connector.hold_maintenance())
                .await;
            if let Err(error) = intake {
                if error.current_context().stopped() {
                    host.record_unconfirmed_stop(positions.len());
                    return BatchDisposition::Shutdown;
                }
                host.report_error(format!("{error:#}"));
                return BatchDisposition::Accepted;
            }
            confirm_batch(connector, host, settlement, positions).await
        }
        IngestorAckPolicy::Sequential { timeout, .. }
        | IngestorAckPolicy::Parallel { timeout, .. } => {
            let intake = host
                .intake_acknowledged(intake_messages, connector.hold_maintenance())
                .await;
            let acknowledgement = match intake {
                Ok(acknowledgement) => acknowledgement,
                Err(error) => {
                    if error.current_context().stopped() {
                        host.record_unconfirmed_stop(positions.len());
                        return BatchDisposition::Shutdown;
                    }
                    host.report_error(format!("{error:#}"));
                    return reject_batch(connector, host, settlement, positions).await;
                }
            };
            settle_acknowledged_batch(
                connector,
                host,
                settlement,
                acknowledgement,
                timeout,
                positions,
            )
            .await
        }
    }
}

/// Waits for an acknowledged batch's acknowledgement trees, then confirms or rejects its
/// positions on the transport.
///
/// The batch's work stays outstanding for drains and ownership handoffs until `acknowledgement`
/// drops, so it drops only once the ingestor has settled the positions. A stop that arrives before
/// every tree resolved leaves the positions unconfirmed, which the host reports.
async fn settle_acknowledged_batch<C>(
    connector: &mut C,
    host: &mut IngestorLoopHost,
    settlement: BatchSettlement,
    mut acknowledgement: IngestorBatchAcknowledgement,
    timeout: Duration,
    positions: Vec<C::Position>,
) -> BatchDisposition<C::Position>
where
    C: BrokerIngestorConnector,
{
    let outcome = acknowledgement.wait(timeout).await;
    host.record_acknowledgement(&outcome);
    let disposition = match outcome {
        IngestorAcknowledgementOutcome::Acknowledged => {
            confirm_batch(connector, host, settlement, positions).await
        }
        IngestorAcknowledgementOutcome::Failed { .. }
        | IngestorAcknowledgementOutcome::TimedOut { .. } => {
            reject_batch(connector, host, settlement, positions).await
        }
        IngestorAcknowledgementOutcome::Shutdown => {
            host.record_unconfirmed_stop(positions.len());
            BatchDisposition::Shutdown
        }
    };
    drop(acknowledgement);
    disposition
}

/// Confirms `positions` on the transport, which is the progress the host reports.
///
/// A confirmation that fails is the ingestor's transient status until a later one succeeds, and
/// the positions are rejected for their position class to handle.
async fn confirm_batch<C>(
    connector: &mut C,
    host: &mut IngestorLoopHost,
    settlement: BatchSettlement,
    positions: Vec<C::Position>,
) -> BatchDisposition<C::Position>
where
    C: BrokerIngestorConnector,
{
    let started_at = Instant::now();
    let confirmed = connector.acknowledge(&positions).await;
    host.record_transport_settlement(
        IngestorSettlementOperation::Acknowledge,
        IngestorSettlementOutcome::from(&confirmed),
        started_at.elapsed(),
    );
    let Err(error) = confirmed else {
        host.clear_transient_error();
        return BatchDisposition::Accepted;
    };
    host.record_transient_error(ingestor_failure_reason(&error), settlement.retry_after);
    host.report_error(format!("{error:#}"));
    reject_batch(connector, host, settlement, positions).await
}

/// Rejects `positions` so the ingestor presents them again, and decides by the ingestor's position
/// class what a rejection that failed leaves pending.
///
/// A rejection that fails is the ingestor's transient status, as a confirmation that fails is,
/// until a later confirmation succeeds.
async fn reject_batch<C>(
    connector: &mut C,
    host: &mut IngestorLoopHost,
    settlement: BatchSettlement,
    positions: Vec<C::Position>,
) -> BatchDisposition<C::Position>
where
    C: BrokerIngestorConnector,
{
    let started_at = Instant::now();
    let rejected = connector.reject(&positions).await;
    host.record_transport_settlement(
        IngestorSettlementOperation::Reject,
        IngestorSettlementOutcome::from(&rejected),
        started_at.elapsed(),
    );
    let Err(error) = rejected else {
        return BatchDisposition::Retry;
    };
    host.record_transient_error(ingestor_failure_reason(&error), settlement.retry_after);
    host.report_error(format!("{error:#}"));
    match settlement.position_class {
        PositionClass::Replayable | PositionClass::BrokerRedelivered => {
            BatchDisposition::RetryRejection(positions)
        }
        // An ingestor without positions has nothing a later rejection could name.
        PositionClass::None => BatchDisposition::Retry,
    }
}

async fn flush_for_lifecycle(host: &mut IngestorLoopHost) {
    if let Err(error) = host.flush().await {
        host.report_error(format!("{error:#}"));
    }
}

fn ingestor_retry_delay(delay: Duration, minimum: Duration) -> Duration {
    delay.max(minimum)
}

async fn wait_for_retry(
    host: &mut IngestorLoopHost,
    shutdown: &mut watch::Receiver<bool>,
    delay: Duration,
) -> bool {
    nervix_primitives::select! {
        changed = shutdown.changed() => !(changed.is_err() || *shutdown.borrow()),
        _ = host.wait_for_quiesce_change() => true,
        _ = sleep(delay) => true,
    }
}

#[cfg(test)]
#[path = "connector_tests.rs"]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "connector_shuttle_tests.rs"]
mod shuttle_tests;

#[cfg(test)]
#[path = "connector_extension_tests.rs"]
mod extension_tests;

#[cfg(test)]
#[path = "connector_observation_tests.rs"]
mod observation_tests;

#[cfg(test)]
#[path = "connector_decode_tests.rs"]
mod decode_tests;

#[cfg(test)]
#[path = "connector_reconnect_tests.rs"]
mod reconnect_tests;

#[cfg(test)]
#[path = "connector_host_tests.rs"]
mod host_tests;

#[cfg(test)]
#[path = "connector_confirmation_tests.rs"]
mod confirmation_tests;

#[cfg(test)]
#[path = "connector_read_tests.rs"]
mod read_tests;

#[cfg(test)]
#[path = "connector_metadata_tests.rs"]
mod metadata_tests;

#[cfg(test)]
#[path = "connector_poll_tests.rs"]
mod poll_tests;

impl Drop for RuntimeIngestorHost {
    fn drop(&mut self) {
        self.readiness.retire();
    }
}

#[cfg_attr(
    nervix_lint,
    nervix::dispatch(reason = "host-owned bounded payload iteration")
)]
fn raw_payload_bytes<'a>(payloads: impl Iterator<Item = &'a [u8]>) -> u64 {
    let mut bytes = 0_u64;
    for payload in payloads {
        bytes = bytes
            .checked_add(payload.len().arch_into())
            .assured("the payload buffers of one transport batch fit the host address space");
    }
    bytes
}
