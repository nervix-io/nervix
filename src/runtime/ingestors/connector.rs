//! The host side of every ingestor: the one registration a composed ingestor goes through, the loop
//! of each ingestor family, and the runtime intake adapter those loops drive.
//!
//! Layer: data plane.
//!
//! - **Owns.** Registering a composed ingestor with its branch runtimes, readiness and tasks, the
//!   intake policy its entity declares, the broker, paced and request-scoped loops with their
//!   quiesce and readiness handling, handing every resume and read the instance's handle, grouping
//!   policy, runtime decoding and dispatch, acknowledgement waiting, waiting out the instance's
//!   retry cadence, and connector error reporting.
//! - **Depends on.** The connector ingestor contract, the host policy an entity declares, and
//!   pre-resolved runtime execution handles.
//! - **Must not know.** A broker driver, connector-specific configuration, Plexus parsing, registry
//!   validation, or placement computation.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::host_services(
        cancellation,
        status,
        reason = "the host watches a connector's terminal client fault and reports its status"
    )
)]

use std::{
    pin::{Pin, pin},
    time::Duration,
};

use async_trait::async_trait;
use error_stack::{FrameKind, Report, ResultExt as _};
use nervix_connector::{
    BackoffHint, BrokerIngestorConnector, ClientConfigError, ClientResourceMounts,
    EntityVerificationError, HostAnnouncement, IngestMetadataRow, IngestorAckPolicy,
    IngestorAcknowledgementOutcome, IngestorAcknowledgementSupport, IngestorBatch,
    IngestorBatchAcknowledgement, IngestorBatchRequest, IngestorCapabilities, IngestorConnector,
    IngestorError, IngestorHost, IngestorIntakeError, IngestorIntakeMessage, IngestorIntakeResult,
    IngestorLoopHost, IngestorLoopServices, IngestorMessage, IngestorPoll, IngestorRateLimitSplit,
    IngestorReadBudget, IngestorReadHold, IngestorReadOutcome, IngestorResult, IngestorResume,
    IngestorResumeOutcome, IngestorSettlement, IngestorSettlementOperation,
    IngestorSettlementOutcome, IngestorSuspendCause, PacedIngestorConnector, ParsedRetryPolicy,
    SplitAcknowledgedIntake, physical_time::actual_utc_now,
};
use nervix_models::{
    ConnectorOutcome, IngestorEntityCapabilities, MessageErrorClass, PositionClass, QuiescedIntake,
};
use nervix_primitives::sync::{CancellationToken, StdWeak};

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
    runtime::{
        endpoint::EndpointGraphIntake,
        ingestor_quiesce::{IngestorLoopRead, IngestorQuiesceObservation, LiveDeliveryEnd},
    },
};

#[path = "connector_acknowledgement.rs"]
mod acknowledgement;
use acknowledgement::{AcknowledgedPayloads, BatchRoots, RuntimeBatchAcknowledgement};

#[path = "connector_cadence.rs"]
pub(super) mod cadence;
use cadence::{IngestorRetryCadence, IngestorRetryWait};

#[path = "individual_settlement.rs"]
mod individual_settlement;
use individual_settlement::IndividualBatch;

#[path = "connector_batch_settlement.rs"]
mod batch_settlement;
use batch_settlement::{confirm_batch, handle_batch, reject_batch};

#[path = "connector_read.rs"]
mod read;
use read::{
    AllowanceHoldEnd, ReadOutcome, hold_for_allowance, maintain_held_transport, read_batch,
    reborrow_maintenance, wait_for_flush,
};

#[path = "connector_replacement.rs"]
mod replacement;
pub(in crate::runtime) use replacement::BrokerListenerReplacement;

#[path = "connector_rate_limit.rs"]
mod rate_limit;

#[path = "connector_poll.rs"]
mod poll;
use poll::PollIntake;

#[path = "connector_arriving.rs"]
mod arriving;
use arriving::ArrivingAnswerEnd;

#[path = "connector_retained.rs"]
mod retained;

#[path = "connector_paced.rs"]
mod paced;
#[cfg(test)]
use paced::{PacedIngestorAction, prepare_paced_ingestor};
use paced::{PacedIngestorLoopServices, run_paced_ingestor};

#[path = "connector_paced_wait.rs"]
mod paced_wait;
use paced_wait::{
    DeferredPoll, PacedIngestorCadence, defer_paced_poll, paced_poll_deferral,
    wait_for_paced_announcement, wait_for_paced_retry,
};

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
        nervix_models::IngestorEntityCapabilities::of(self.declared_input.entity_kind()).metadata
    }

    pub(in crate::runtime) fn payload_declaration(
        &self,
    ) -> nervix_models::IngestorPayloadDeclaration {
        nervix_models::IngestorEntityCapabilities::of(self.declared_input.entity_kind()).payload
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
            nervix_models::IngestorEntityCapabilities::of(self.declared_input.entity_kind())
                .position_class,
        )
    }
}

/// One opened ingestor instance, which the host starts under the loop of its ingestor family.
pub(in crate::runtime) trait IngestorInstance<Host = RuntimeIngestorHost>:
    Send + 'static
{
    /// Attaches the instance to its host and returns its loop and any bound request intake.
    ///
    /// The host calls this before the ingestor's start returns, so whatever the instance attaches
    /// here is in place by the time the ingestor counts as started.
    fn start(self: Box<Self>, host: Host, shutdown: watch::Receiver<bool>) -> StartedIngestor;
}

pub(in crate::runtime) struct StartedIngestor {
    pub(in crate::runtime) run: BoxFuture<'static, ()>,
    pub(in crate::runtime) endpoint_intake: Option<EndpointBinding<EndpointIngestBinding>>,
}

/// How the host takes in what one ingestor unit reads, as the entity it reads declares it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct IngestorIntakePolicy {
    /// What becomes of input the host's loop takes in while the ingestor is quiesced.
    pub(super) quiesced: QuiescedIntake,
    /// Whether the host flushes its ingest group after every intake nothing is acknowledged for.
    pub(super) flushes_each: bool,
    /// Whether the host flushes its ingest group after every payload a quiesce retained, once it
    /// is replayed.
    pub(super) flushes_each_replay: bool,
    /// The most bytes one value of a payload may take, when the statement's codec reads its
    /// payloads value by value and the statement bounds each value.
    pub(super) value_limit: Option<ValueLimit>,
}

impl IngestorIntakePolicy {
    /// The intake an entity declaring `declared` takes in what it reads by, in a delivery mode that
    /// runs as `acknowledgement`.
    pub(super) const fn declared(
        declared: IngestorEntityCapabilities,
        acknowledgement: IngestorAckPolicy,
    ) -> Self {
        let acknowledged = match acknowledgement {
            IngestorAckPolicy::None => false,
            IngestorAckPolicy::Sequential { .. } | IngestorAckPolicy::Parallel { .. } => true,
        };
        Self {
            quiesced: declared.quiesced_intake(),
            flushes_each: declared.host.drive.flushes_each_intake(acknowledged),
            flushes_each_replay: declared.host.drive.flushes_each_replay(acknowledged),
            value_limit: None,
        }
    }

    /// Bounds every value of a payload the codec reads value by value by `limit`.
    pub(super) const fn bounding_values(mut self, limit: Option<ValueLimit>) -> Self {
        self.value_limit = limit;
        self
    }
}

/// One ingestor unit composed from its plan: its opened connector and how the host runs it.
pub(super) struct IngestorStart<Host = RuntimeIngestorHost> {
    /// The exact instance selected by this unit plan.
    pub(super) instance: Box<dyn IngestorInstance<Host>>,
    /// How the host takes in what the instance reads.
    pub(super) intake: IngestorIntakePolicy,
    /// The policy the unit tries its transport again by.
    pub(super) retry: ParsedRetryPolicy,
    /// The resource mounts the connector's resolved configuration reads its files from, held for
    /// as long as an instance runs.
    pub(super) client_mounts: Option<Arc<ClientResourceMounts>>,
    /// The originator the unit commits its domain offsets through, which a rebind of the offsets
    /// replaces while the unit keeps running here; absent for a unit that keeps none.
    pub(super) domain_offsets: Option<StdArc<UnitOffsetOriginator>>,
    /// The handle the instance was opened with, which its loop hands to every resume and read and
    /// whose instance ends when the loop lets it go.
    pub(super) connector_host: IngestorConnectorHost,
}

/// One broker ingestor instance, which the host runs under the broker loop.
pub(super) struct BrokerIngestorInstance<C> {
    pub(super) connector: C,
    pub(super) policy: BrokerIngestorPolicy,
}

/// How the host drives one broker ingestor instance.
#[derive(Debug, Clone, Copy)]
pub(super) struct BrokerIngestorPolicy {
    pub(super) unacknowledged_poll_batch: NonZeroUsize,
    /// How its messages are grouped and how long their acknowledgement trees are waited on.
    pub(super) acknowledgement: IngestorAckPolicy,
    /// The policy the host tries the transport again by after any of its failures.
    pub(super) retry: ParsedRetryPolicy,
    /// What its positions mean once the connection that delivered them is gone, which decides
    /// what the host does with a rejection the ingestor could not complete.
    pub(super) position_class: PositionClass,
    /// Whether this entity returns read messages unconsumed on `RATE LIMIT … PAUSE` instead of
    /// budgeting reads before taking messages from its transport.
    pub(super) supports_rate_limit_return: bool,
}

impl BrokerIngestorPolicy {
    /// How the host drives a broker ingestor whose declared delivery mode is `acknowledgement` and
    /// whose positions are of `position_class`.
    pub(super) fn new(
        acknowledgement: IngestorAckPolicy,
        position_class: PositionClass,
        settings: nervix_models::DataPlaneSettings,
    ) -> Self {
        Self {
            unacknowledged_poll_batch: NonZeroUsize::new(
                settings.unacknowledged_poll_batch().arch_into(),
            )
            .assured("the configured poll bound is positive"),
            acknowledgement,
            retry: IngestorRetryCadence::policy(acknowledgement, settings),
            position_class,
            supports_rate_limit_return: false,
        }
    }

    pub(super) const fn with_rate_limit_return(mut self, supports: bool) -> Self {
        self.supports_rate_limit_return = supports;
        self
    }
}

impl<C> IngestorInstance for BrokerIngestorInstance<C>
where
    C: BrokerIngestorConnector,
{
    fn start(
        self: Box<Self>,
        mut host: RuntimeIngestorHost,
        shutdown: watch::Receiver<bool>,
    ) -> StartedIngestor {
        let Self { connector, policy } = *self;
        let retry_settings = host.runtime.inner.connector_host.retry;
        if let Some(source) = host.listener_source.take() {
            return StartedIngestor {
                run: Box::pin(replacement::run_broker_with_replacement(
                    connector,
                    host,
                    source,
                    policy,
                    shutdown,
                    retry_settings,
                )),
                endpoint_intake: None,
            };
        }
        StartedIngestor {
            run: Box::pin(run_ingestor_instance_with_retry(
                connector,
                IngestorLoopHost::new(host),
                policy,
                shutdown,
                retry_settings,
            )),
            endpoint_intake: None,
        }
    }
}

/// One paced ingestor instance, which the host polls on its bound domain cadence.
pub(super) struct PacedIngestorInstance<C> {
    pub(super) connector: C,
    pub(super) cadence: DomainCadence,
    /// The most messages of one poll the host takes in as one intake batch, which it executes as an
    /// ingest group of its own.
    pub(super) intake_batch: NonZeroUsize,
}

impl<C> IngestorInstance for PacedIngestorInstance<C>
where
    C: PacedIngestorConnector,
{
    fn start(
        self: Box<Self>,
        host: RuntimeIngestorHost,
        shutdown: watch::Receiver<bool>,
    ) -> StartedIngestor {
        let Self {
            connector,
            cadence,
            intake_batch,
        } = *self;
        let retry = host.retry.clone();
        StartedIngestor {
            run: Box::pin(run_paced_ingestor(
                connector,
                host,
                cadence,
                intake_batch,
                shutdown,
                retry,
            )),
            endpoint_intake: None,
        }
    }
}

impl Runtime {
    /// Registers a composed ingestor and starts it: the branch runtimes its routes feed, its
    /// readiness and its ingestor task, and the running unit that
    /// stopping it removes.
    ///
    /// Nothing here can fail, so an ingestor is registered only once everything that could stop it
    /// from starting has succeeded.
    pub(super) fn host_ingestor<Host: 'static>(
        &self,
        ingestor: &IngestorSpec,
        quiesce: Arc<IngestorQuiesceControl>,
        dependencies: IngestorDependencies,
        connector: IngestorStart<Host>,
        build_host: impl FnOnce(RuntimeIngestorHostSpec) -> Host,
    ) {
        let IngestorStart {
            instance,
            intake,
            retry,
            client_mounts,
            domain_offsets,
            connector_host,
        } = connector;
        let IngestorDependencies {
            routing,
            handles,
            output_routes,
            filter_where,
            rate_limit,
            parametrized_templates,
            metrics,
        } = dependencies;
        let domain = &ingestor.domain;
        let kind = ingestor.declared_input.entity_kind();
        let parametrized_runtime = self.start_parametrized_entrypoint_runtimes(
            domain,
            &ModelName::from(&ingestor.name),
            parametrized_templates,
        );
        let instance_index = ingestor.instance_index();
        let readiness = self.prepare_ingestor_readiness(domain, &ingestor.name, ingestor.unit);
        let (shutdown_tx, _) = watch::channel(false);
        let shutdown_tx = StdArc::new(shutdown_tx);
        let cut = CancellationToken::new();
        let mut tasks = Vec::new();
        let connector_host = connector_host.with_mounts(client_mounts);
        let connector_handle = connector_host.handle().clone();
        let host = build_host(RuntimeIngestorHostSpec {
            kind,
            routing,
            handles,
            runtime: self.clone(),
            domain: domain.clone(),
            ingestor: ingestor.name.clone(),
            unit: ingestor.unit,
            timestamp_source: ingestor.timestamp_source.clone(),
            output_routes,
            filter_where,
            metrics,
            parametrized_senders: parametrized_runtime.senders,
            quiesce,
            shutdown: shutdown_tx.subscribe(),
            shutdown_sender: StdArc::downgrade(&shutdown_tx),
            cut: cut.clone(),
            readiness,
            intake,
            retry: IngestorRetryCadence::new(retry, self.inner.connector_host.retry),
            rate_limit,
            connector_host,
        });
        let client_stop = connector_handle.client_receive_stop();
        let shutdown = StdArc::downgrade(&shutdown_tx);
        let StartedIngestor {
            mut run,
            endpoint_intake,
        } = instance.start(host, shutdown_tx.subscribe());
        let task_domain = domain.clone();
        let task_ingestor = ingestor.name.clone();
        let connector = kind.connector();
        tasks.push(nervix_primitives::task::spawn(async move {
            info!(
                domain = task_domain.as_str(),
                ingestor = task_ingestor.as_str(),
                connector = connector.keyword().to_ascii_lowercase(),
                instance = instance_index,
                "started ingestor instance"
            );
            nervix_primitives::select! {
                biased;
                failure = client_stop.wait() => {
                    connector_handle.report_error(failure.to_string());
                    // Send the usual stop signal so the loop closes its connector and settles
                    // the work it was keeping. Do not keep the registry's shutdown sender alive.
                    if let Some(shutdown) = shutdown.upgrade() {
                        shutdown.send_replace(true);
                    }
                    run.await;
                }
                () = &mut run => {}
            }
            info!(
                domain = task_domain.as_str(),
                ingestor = task_ingestor.as_str(),
                connector = connector.keyword().to_ascii_lowercase(),
                instance = instance_index,
                "stopped ingestor instance"
            );
        }));

        self.inner.ingestors.insert(
            ingestor.runtime_key(),
            IngestorRuntime {
                shutdown: shutdown_tx,
                cut,
                parametrized: parametrized_runtime.runtimes,
                tasks,
                endpoint_intake,
                domain_offsets,
            },
        );
    }
}

impl IngestorStatus {
    /// Publishes `error`, a failure of the ingestor's transport, with the wait before the host's
    /// next attempt, which starts now.
    fn fail_transport(&self, error: &Report<IngestorError>, retry_after: Duration) {
        self.connection.fail(
            ingestor_failure_reason(error),
            Some(IngestorRetryStatus::new(
                retry_after,
                error.current_context().outcome(),
            )),
        );
    }
}

/// What an ingestor failure says to an operator: the most specific cause beneath it.
///
/// The contract's own context names only the operation that failed, such as a resume. The cause a
/// connector reports beneath it, such as a refused connection or a conflicting client identity, is
/// what the ingestor's transient status shows. The most specific cause of a TLS file the node could
/// not read names no file, so that status shows the file with it, as it does for a damaged one.
fn ingestor_failure_reason(error: &Report<IngestorError>) -> String {
    if let Some(verification) = EntityVerificationError::description(error) {
        return verification;
    }
    if let Some(unusable) = ClientConfigError::unusable_tls_file(error) {
        return unusable;
    }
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

pub(in crate::runtime) struct RuntimeIngestorHostSpec {
    pub(super) kind: nervix_models::IngestorEntityKind,
    /// The routing publication of the domain execution the ingestor belongs to.
    pub(super) routing: SharedDomainRouting,
    pub(in crate::runtime) handles: IngestTaskHandles,
    pub(in crate::runtime) runtime: Runtime,
    pub(in crate::runtime) domain: DomainName,
    pub(in crate::runtime) ingestor: IngestorName,
    pub(in crate::runtime) timestamp_source: Option<IngestTimestampSource>,
    pub(in crate::runtime) output_routes: Arc<BoundIngestorRoutes>,
    pub(in crate::runtime) filter_where: Option<CompiledProgramWithMaterializedInterest>,
    pub(in crate::runtime) metrics: MessageMetricsHandle,
    pub(in crate::runtime) parametrized_senders: HashMap<RelayName, mpsc::Sender<EntrypointInput>>,
    pub(in crate::runtime) quiesce: Arc<IngestorQuiesceControl>,
    pub(super) shutdown: watch::Receiver<bool>,
    pub(super) shutdown_sender: StdWeak<watch::Sender<bool>>,
    /// The unit's [`IngestorRuntime::cut`].
    pub(in crate::runtime) cut: CancellationToken,
    pub(in crate::runtime) unit: Unit,
    pub(in crate::runtime) readiness: ingestor_quiesce::IngestorInstanceReadiness,
    pub(super) intake: IngestorIntakePolicy,
    /// The cadence the unit tries its transport again on, at its start.
    pub(super) retry: IngestorRetryCadence,
    /// The ingestor's `RATE LIMIT` clauses, from which this unit's allowance starts full.
    pub(super) rate_limit: Option<Arc<BoundRateLimit>>,
    /// The handle the unit's connector was opened with.
    pub(in crate::runtime) connector_host: IngestorConnectorHost,
}

impl RuntimeIngestorHostSpec {
    /// Starts this execution's allowance full, with its counters registered at zero.
    pub(in crate::runtime) fn start_allowance(&mut self) -> Option<UnitAllowance> {
        let bound = self.rate_limit.take()?;
        let dispatcher = self.runtime.inner.remote_dispatcher.load();
        let counters = self.runtime.inner.metrics.ingestor_rate_limit_counters(
            &self.domain,
            &self.ingestor,
            self.unit,
            dispatcher.as_deref().map(RemoteDispatcher::local_node_id),
            self.kind,
        );
        Some(UnitAllowance::start(
            bound,
            RateLimitReporting {
                runtime: self.runtime.clone(),
                domain: self.domain.clone(),
                ingestor: self.ingestor.clone(),
                routing: self.routing.clone(),
                metadata: self.output_routes.metadata.clone(),
                counters,
            },
        ))
    }
}

pub(in crate::runtime) struct RuntimeIngestorHost {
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
    parametrized_senders: HashMap<RelayName, mpsc::Sender<EntrypointInput>>,
    quiesce: Arc<IngestorQuiesceControl>,
    quiesce_observation: IngestorQuiesceObservation,
    /// The read the loop has underway, which every operation that suspends the ingestor waits for.
    loop_read: IngestorLoopRead,
    ack_root_trackers: IngestorAckRootTrackers,
    shutdown: watch::Receiver<bool>,
    /// Watches the same stop as `shutdown`, for the waits of live payloads alone: a wait marks the
    /// stop as seen on the receiver it watches, and the acknowledgements this host hands on clone
    /// `shutdown`.
    delivery_stop: watch::Receiver<bool>,
    /// The unit's [`IngestorRuntime::cut`], which ends every intake, delivery and flush the loop has
    /// under way: the loop enters each of them through its [`IngestorLoopServices`], and they end
    /// there as a whole.
    cut: CancellationToken,
    instance_index: u64,
    readiness: ingestor_quiesce::IngestorInstanceReadiness,
    collector: IngestRouteCollector,
    intake: IngestorIntakePolicy,
    /// The cadence this unit tries its transport again on, at its start. A wait that holds the
    /// transport services it again on a copy, which grows for as long as that wait lasts.
    retry: IngestorRetryCadence,
    /// The work counters of this ingestor's execution unit. Input the host took counts there as
    /// work the unit admitted, from [its intake](Self::count_in_hand) until its rows left the open
    /// ingest group for their routes, so a drain, an ownership handoff and a graceful stop wait for
    /// it rather than cutting it.
    work: Arc<NodeQuiesceCounters>,
    /// Retained ingestor host counters, also handed to endpoint bindings where needed.
    interactions: IngestorInteractionMetrics,
    /// The node's line for ingest, which the raw payloads this host reads count in until they are
    /// decoded. Resolved when the host was built.
    held_payloads: nervix_execution::HeldLine,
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
    connector_owner: Option<IngestorConnectorHost>,
    connector_handle: IngestorHost,
    shutdown_sender: StdWeak<watch::Sender<bool>>,
    /// A source whose transport can stay with the installed ingestor across graph copies.
    listener_source: Option<IngestorConnectorPlan>,
}

impl RuntimeIngestorHost {
    pub(super) fn new(mut spec: RuntimeIngestorHostSpec, codec: Arc<CompiledCodec>) -> Self {
        let allowance = spec.start_allowance();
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
        )
        .held_in(spec.runtime.executor());
        let quiesce_observation = spec.quiesce.observation();
        let loop_read = IngestorLoopRead::none_underway(spec.quiesce.clone());
        let dispatcher = spec.runtime.inner.remote_dispatcher.load();
        let (interactions, decode_rejections_counter) =
            spec.runtime.inner.metrics.register_ingestor_interactions(
                &spec.domain,
                &spec.ingestor,
                spec.unit,
                dispatcher.as_deref().map(RemoteDispatcher::local_node_id),
                spec.kind,
            );
        let decode_rejections = DecodeRejections::new(
            spec.routing.clone(),
            spec.output_routes.metadata.clone(),
            decode_rejections_counter,
            status.clone(),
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
        let held_payloads = spec
            .runtime
            .executor()
            .held_memory()
            .line(nervix_models::HeldMemoryHolder::Ingest);
        Self {
            held_payloads,
            handles: spec.handles,
            status,
            runtime: spec.runtime,
            domain: spec.domain,
            ingestor: spec.ingestor,
            timestamp_source: spec.timestamp_source,
            output_routes: spec.output_routes,
            filter_where: spec.filter_where,
            codec,
            metrics: spec.metrics,
            parametrized_senders: spec.parametrized_senders,
            quiesce: spec.quiesce,
            quiesce_observation,
            loop_read,
            ack_root_trackers,
            shutdown: spec.shutdown,
            delivery_stop,
            cut: spec.cut,
            instance_index: match spec.unit.kind() {
                nervix_models::UnitKind::Single => 0,
                nervix_models::UnitKind::Instance(index) => index,
                nervix_models::UnitKind::Partition(_) => {
                    unreachable!("ingestor hosts run ingestor units")
                }
            },
            readiness: spec.readiness,
            collector,
            intake: spec.intake,
            retry: spec.retry,
            work,
            interactions,
            decode_rejections,
            connector: spec.kind.connector(),
            allowance,
            confirmation_delay,
            _failure_observation: failure_observation,
            connector_handle: spec.connector_host.handle().clone(),
            connector_owner: Some(spec.connector_host),
            shutdown_sender: spec.shutdown_sender,
            listener_source: None,
        }
    }

    pub(super) fn with_listener_source(mut self, source: Option<IngestorConnectorPlan>) -> Self {
        self.listener_source = source;
        self
    }

    fn take_connector_owner(&mut self) -> IngestorConnectorHost {
        self.connector_owner
            .take()
            .assured("the broker copy transfers its connector lifetime once")
    }

    /// The intake a request-scoped ingestor binds its routes to.
    ///
    /// Every request that arrives on those routes is admitted through this host's quiesce control
    /// and dispatched as its own ingest group through the same outputs, codec and branch senders
    /// the host holds, on the request path rather than in the ingestor loop.
    pub(super) fn request_intake(&self, plan: &EndpointRequestPlan) -> EndpointIngestBinding {
        EndpointIngestBinding {
            request: self.quiesce.endpoint_request_policy(plan),
            quiesce: self.quiesce.clone(),
            header_values_dropped: self.interactions.header_values_dropped.clone(),
            requests: self.interactions.reads.endpoint_requests().assured(
                "only an endpoint ingestor binds request intake, and its unit's entity reads an \
                 endpoint, which registers the unit's request children",
            ),
            graph: Some(EndpointGraphIntake {
                intake: RequestIntake {
                    context: IngestGroupContext {
                        handles: self.handles.clone(),
                        domain: self.domain.clone(),
                        ingestor: self.ingestor.clone(),
                        timestamp_source: self.timestamp_source.clone(),
                        output_routes: self.output_routes.clone(),
                        filter_where: self.filter_where.clone(),
                    },
                    quiesce: self.quiesce.clone(),
                    metrics: self.metrics.clone(),
                    parametrized_senders: self.parametrized_senders.clone(),
                    work: self.work.clone(),
                },
                codec: self.codec.clone(),
                decode_rejections: self.decode_rejections.clone(),
                unfolding_refused: self.interactions.unfolding_refused.clone(),
            }),
        }
    }

    /// Publishes a failed poll's `reason`, with the back-off hint its answer stated, which defers
    /// the next poll and inspection shows.
    fn record_poll_error(&self, reason: String, hint: Option<BackoffHint>) {
        let status = &self.status.connection;
        if status.snapshot().is_some_and(|failure| {
            failure
                .retry
                .as_ref()
                .is_some_and(|retry| retry.outcome == ConnectorOutcome::Misconfiguration)
        }) {
            status.fail_hinted(reason.clone(), None, hint);
        } else {
            status.record_error_hinted(reason.clone(), hint);
        }
        self.report_error(reason);
    }

    /// Consumes the payload whose metadata row is `metadata`, which its codec refused as `report`
    /// says, as a decode rejection, as the ingestor took it in at `ingested_at`, once the
    /// ingestor's own arms have handled it with the payload's `bytes`, which it keeps only where
    /// an arm reads them: `acks` resolves once what they send of it is accepted.
    async fn consume_refused(
        &self,
        metadata: &IngestMetadataRow<'_>,
        report: &Report<CodecError>,
        ingested_at: Timestamp,
        bytes: Option<bytes::Bytes>,
        acks: AckSet,
    ) {
        let rejection = DecodeRejection::new(&self.codec, metadata, report, ingested_at);
        self.decode_rejections
            .consume(
                &self.runtime,
                &self.domain,
                &self.ingestor,
                rejection,
                RefusedPayload {
                    bytes,
                    metadata: Some(metadata),
                    acks,
                },
            )
            .await;
    }

    /// Whether the payloads the ingestor's codec refuses keep their bytes for its own arms.
    fn refused_bytes(&self) -> RefusedPayloadBytes {
        self.decode_rejections.refused_bytes(&self.ingestor)
    }

    /// Counts the input the host is about to take in as work its unit admitted, until the count is
    /// dropped or [left with the open group](IngestRouteCollector::count_until_flushed) the input's
    /// rows entered.
    ///
    /// The host counts input before it reads the quiesce decision the input is taken in under, and
    /// a drain publishes its decision before it reads the count. A drain that finds nothing in hand
    /// therefore leaves the input to a decision the host has yet to read.
    fn count_in_hand(&self) -> NodeQuiesceWorkGuard {
        NodeQuiesceWorkGuard::begin(self.work.clone())
    }

    /// Where a test holds what the loop read before the host takes any of it in, while nothing but
    /// the loop knows of it.
    pub(super) async fn pause_before_intake_if_armed(&self) {
        self.runtime
            .inner
            .fault_injection
            .pause_ingestor_intake_if_armed(&self.domain, &self.ingestor)
            .await;
    }

    /// The rows at which an ingest group of this instance is executed and routed.
    fn group_row_bound(&self) -> usize {
        self.runtime
            .inner
            .data_plane
            .ingest_group_max_rows()
            .arch_into()
    }
}

/// The transport of an ingestor whose payload waits for a data-path permit, which the host keeps
/// serviced for as long as the payload waits, with what it needs to report a failure of that
/// service.
struct WaitingTransport<'h> {
    maintenance: Option<&'h mut dyn IngestorReadHold>,
    runtime: &'h Runtime,
    domain: &'h DomainName,
    ingestor: &'h IngestorName,
    status: &'h IngestorStatus,
    /// The cadence a failed service starts again on, which grows for as long as the payload waits.
    retry: IngestorRetryCadence,
}

impl WaitingTransport<'_> {
    /// Runs `delivery`, a payload's unfolding waiting for its place, to its end while servicing
    /// the transport. A failure the connector reports while servicing judged nothing of the
    /// payload: it is reported as an ingestor error and shown with the wait before the next
    /// service, which the ingestor's retry cadence gives. Only the delivery ends the wait.
    async fn serve<T>(&mut self, delivery: impl Future<Output = T>) -> T {
        let mut delivery = pin!(delivery);
        let mut retry_after = None;
        loop {
            nervix_primitives::task::consume_budget().await;
            let transport = reborrow_maintenance(&mut self.maintenance);
            let servicing = async move {
                if let Some(delay) = retry_after {
                    nervix_primitives::declare_timer!(retry, "Re-service a held transport after a failure", setting = "RETRY POLICY BACKOFF, MAX or connector-reconnect-initial-delay, connector-reconnect-max-delay" => sleep(delay)).await;
                }
                maintain_held_transport(transport, None).await
            };
            nervix_primitives::select! {
                biased;
                output = &mut delivery => return output,
                failure = servicing => {
                    let delay = self.retry.take_wait().after(&failure);
                    self.status.fail_transport(&failure, delay);
                    self.runtime.events().report_error(format!(
                        "ingestor error for ingestor '{}' in domain '{}': {failure:#}",
                        self.ingestor.as_str(),
                        self.domain.as_str(),
                    ));
                    retry_after = Some(delay);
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
    /// `maintenance` servicing the transport for as long as a payload waits. `in_hand` counts the
    /// run, and stays with the open group for the rows the run leaves there.
    async fn take_in_unacknowledged(
        &mut self,
        messages: Vec<IngestorIntakeMessage<'_>>,
        maintenance: Option<&mut dyn IngestorReadHold>,
        in_hand: NodeQuiesceWorkGuard,
    ) -> IngestorIntakeResult<()> {
        // The decision the batch is taken in under. A batch that waits for a permit of the node's
        // data-path semaphore is decided again once a newer one arrives.
        let decided = self.quiesce.observation();
        let behind_a_pause = decided.is_quiesced() || self.quiesce.retains_payloads();
        let taken = if self.intake.quiesced.is_decided() && behind_a_pause {
            self.retain_unacknowledged(messages, maintenance).await
        } else {
            self.dispatch_unacknowledged(messages, decided, maintenance)
                .await
        };
        self.collector.count_until_flushed(in_hand);
        taken
    }

    /// Takes in an acknowledged run of payloads under the quiesce decision in force now, with
    /// `maintenance` servicing the transport for as long as a payload waits, and returns the
    /// acknowledgement of what it dispatched. `in_hand` counts the run until its groups were handed
    /// to their routes, after which its acknowledgement roots stand for it.
    async fn take_in_acknowledged(
        &mut self,
        messages: Vec<IngestorIntakeMessage<'_>>,
        maintenance: Option<&mut dyn IngestorReadHold>,
        in_hand: NodeQuiesceWorkGuard,
    ) -> IngestorIntakeResult<RuntimeBatchAcknowledgement> {
        let taken = self.dispatch_acknowledged(messages, maintenance).await;
        drop(in_hand);
        taken
    }

    /// Unacknowledged input the quiesce control decides on as one payload, which it buffers,
    /// drops, or lets dispatch: input read while the ingestor is quiesced or still retains what a
    /// pause left, or a batch whose decision changed while it waited for a data-path permit.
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
        let payload = Self::owned_batch(messages).await;
        self.intake_unacknowledged_payload(payload, maintenance)
            .await?;
        Ok(())
    }

    /// An unacknowledged batch as the quiesce control retains it: one payload that owns a copy of
    /// what the transport lent.
    async fn owned_batch(messages: Vec<IngestorIntakeMessage<'_>>) -> BufferedIngestPayload {
        let mut entries = Vec::with_capacity(messages.len());
        for message in messages {
            nervix_primitives::task::consume_budget().await;
            let metadata = BufferedIngestMetadata::retain(&message.metadata);
            entries.push((message.payload.to_vec(), metadata));
        }
        BufferedIngestPayload::batch(entries, actual_utc_now())
    }

    /// One transport message with the metadata and time its replay uses.
    fn owned_message(message: &IngestorIntakeMessage<'_>) -> BufferedIngestPayload {
        let metadata = BufferedIngestMetadata::retain(&message.metadata);
        BufferedIngestPayload::new(message.payload, metadata, actual_utc_now())
    }

    /// The messages of an acknowledged run that `decided`, which quiesces the ingestor, lets
    /// dispatch. The quiesce control takes over each of the others on its own.
    ///
    /// One decision takes in the whole run, although a newer one may arrive meanwhile, so that no
    /// message is dispatched ahead of one the control retained before it.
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
        decided: &IngestorQuiesceObservation,
    ) -> Vec<IngestorIntakeMessage<'m>> {
        let mut admitted = Vec::with_capacity(messages.len());
        for message in messages {
            nervix_primitives::task::consume_budget().await;
            let retained = Self::owned_message(&message);
            match self.quiesce.intake_under(decided, retained, false) {
                IngestorQuiesceIntake::Dispatch(_) => admitted.push(message),
                IngestorQuiesceIntake::Buffered
                | IngestorQuiesceIntake::Dropped
                | IngestorQuiesceIntake::Rejected => {}
            }
        }
        admitted
    }

    /// Decodes the messages of an acknowledged batch that the quiesce lets dispatch into ingest
    /// groups of their own and dispatches them, returning the acknowledgement the batch's ingestor
    /// waits on.
    ///
    /// When every data-path permit is held, or the node's total has no room for a payload's next
    /// piece, the batch waits and is never refused: its ingestor takes nothing further from its
    /// transport, `maintenance` keeps the transport serviced, and its caller counts the batch as
    /// work its unit admitted. Its `ACK TIMEOUT` starts only once it is dispatched. Until its first
    /// run of messages is decoded, the wait ends when the ingestor stops, which leaves the batch's
    /// positions unconfirmed for its transport to present again, or when a newer quiesce decision
    /// arrives: the quiesce control then decides on each of its messages again, unless the
    /// ingestor's input bypasses the control, in which case the batch waits again.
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
        mut maintenance: Option<&mut dyn IngestorReadHold>,
    ) -> IngestorIntakeResult<RuntimeBatchAcknowledgement> {
        let row_bound = self.group_row_bound();
        loop {
            nervix_primitives::task::consume_budget().await;
            // The decision the batch is taken in under, until a newer one arrives while it waits.
            let mut decided = self
                .decide_behind_retained(reborrow_maintenance(&mut maintenance))
                .await?;
            if self.intake.quiesced.is_decided() && decided.is_quiesced() {
                messages = self.admit_acknowledged(messages, &decided).await;
            }
            if messages.is_empty() {
                let roots = BatchRoots::new(&self.ack_root_trackers, 0);
                return Ok(self.batch_acknowledgement(roots));
            }
            if *self.shutdown.borrow() {
                return Err(Report::new(IngestorIntakeError::Stopped));
            }
            // The batch never joins the open group, where what the loop replayed may still wait.
            self.flush_replayed().await;
            let mut collector = IngestRouteCollector::new(
                self.collector.projection.clone(),
                messages.len(),
                self.metrics.clone(),
                self.runtime.inner.data_plane.ingest_group_idle_flush(),
            )
            .held_in(self.runtime.executor());
            let payloads = messages
                .iter()
                .map(|message| BatchPayload::Lent(message.payload));
            let mut decoding =
                BatchDecoding::new(&self.codec, payloads, row_bound, self.refused_bytes())
                    .with_value_limit(self.intake.value_limit);
            let mut decoded = Vec::new();
            let redecided = loop {
                nervix_primitives::task::consume_budget().await;
                let next = decoding.next(&self.runtime, &mut collector);
                let mut transport = WaitingTransport {
                    maintenance: reborrow_maintenance(&mut maintenance),
                    runtime: &self.runtime,
                    domain: &self.domain,
                    ingestor: &self.ingestor,
                    status: &self.status,
                    retry: self.retry.clone(),
                };
                let delivery = self
                    .quiesce
                    .run_until_redecided(
                        &mut decided,
                        &mut self.delivery_stop,
                        transport.serve(next),
                    )
                    .await;
                match delivery {
                    LiveDeliveryEnd::Completed(Ok(event)) => {
                        let starts = decoding.in_motion_after(&event);
                        decoded.push(event);
                        if starts {
                            break false;
                        }
                    }
                    LiveDeliveryEnd::Completed(Err(refusal)) => {
                        // A wait for a place ends in a refusal only once the node's executor
                        // admits no more work, which happens only as the node stops.
                        return Err(refusal.change_context(IngestorIntakeError::Stopped));
                    }
                    LiveDeliveryEnd::Stopped => {
                        return Err(Report::new(IngestorIntakeError::Stopped));
                    }
                    LiveDeliveryEnd::Redecide => break true,
                }
            };
            if !redecided {
                return self
                    .finish_acknowledged(&messages, decoding, collector, decoded, maintenance)
                    .await;
            }
        }
    }

    /// Accepts and dispatches an acknowledged batch once its first run of messages was decoded,
    /// starting from the events `decoded` holds, and returns the acknowledgement the batch's
    /// ingestor waits on.
    ///
    /// From its first run on the batch is work in motion: a newer quiesce decision no longer decides
    /// it, and only the instance's stop ends it, which leaves the batch's positions unconfirmed for
    /// its transport to present again. A group that reaches its row bound is executed and routed
    /// at once. Every run takes a share of its payload's root, and a payload's own share resolves
    /// once the group that holds its last run was dispatched; a payload without any message
    /// resolves its root at once. A payload its codec refused is consumed as a decode rejection
    /// after the messages before the failure, and its root also waits for what the ingestor's own
    /// arms send of it.
    async fn finish_acknowledged(
        &mut self,
        messages: &[IngestorIntakeMessage<'_>],
        mut decoding: BatchDecoding<'_>,
        mut collector: IngestRouteCollector,
        decoded: Vec<DecodeEvent>,
        mut maintenance: Option<&mut dyn IngestorReadHold>,
    ) -> IngestorIntakeResult<RuntimeBatchAcknowledgement> {
        let ingested_at = actual_utc_now();
        let mut payloads = AcknowledgedPayloads::new(&self.ack_root_trackers, messages.len());
        let mut runs = Vec::new();
        let mut decoded = VecDeque::from(decoded);
        loop {
            nervix_primitives::task::consume_budget().await;
            let event = match decoded.pop_front() {
                Some(event) => event,
                None => {
                    let next = decoding.next(&self.runtime, &mut collector);
                    let mut transport = WaitingTransport {
                        maintenance: reborrow_maintenance(&mut maintenance),
                        runtime: &self.runtime,
                        domain: &self.domain,
                        ingestor: &self.ingestor,
                        status: &self.status,
                        retry: self.retry.clone(),
                    };
                    match until_stopped(&mut self.delivery_stop, transport.serve(next)).await {
                        Some(Ok(event)) => event,
                        Some(Err(refusal)) => {
                            return Err(refusal.change_context(IngestorIntakeError::Stopped));
                        }
                        None => return Err(Report::new(IngestorIntakeError::Stopped)),
                    }
                }
            };
            match event {
                DecodeEvent::Run {
                    payload,
                    messages: count,
                    ..
                } => {
                    let message = messages
                        .get(payload)
                        .verified("a batch decodes only its own payloads");
                    let acks = payloads.run(payload, self.parametrized_senders.is_empty());
                    runs.push(IngestRun {
                        metadata: message.metadata,
                        acks,
                        messages: count,
                    });
                }
                DecodeEvent::Ended { payload, .. } => payloads.ended(payload),
                DecodeEvent::Failed {
                    payload,
                    report,
                    bytes,
                    ..
                } => {
                    let message = messages
                        .get(payload)
                        .verified("a batch decodes only its own payloads");
                    let acks = payloads.refusal(payload);
                    self.consume_refused(&message.metadata, &report, ingested_at, bytes, acks)
                        .await;
                    payloads.ended(payload);
                }
                DecodeEvent::GroupFull | DecodeEvent::Finished => {
                    let finished = matches!(event, DecodeEvent::Finished);
                    if !runs.is_empty() {
                        self.runtime
                            .dispatch_ingested_records(IngestGroupDispatch {
                                handles: &self.handles,
                                collector: &mut collector,
                                domain: &self.domain,
                                ingestor: &self.ingestor,
                                timestamp_source: self.timestamp_source.as_ref(),
                                output_routes: &self.output_routes,
                                filter_where: self.filter_where.as_ref(),
                                runs: std::mem::take(&mut runs),
                                ingested_at,
                            })
                            .await
                            .change_context(IngestorIntakeError::Dispatch)?;
                    }
                    self.runtime
                        .flush_ingest_collector(
                            &self.domain,
                            &self.ingestor,
                            &self.parametrized_senders,
                            &mut collector,
                        )
                        .await
                        .change_context(IngestorIntakeError::Flush)?;
                    payloads.flushed();
                    if finished {
                        return Ok(self.batch_acknowledgement(payloads.into_roots()));
                    }
                }
            }
        }
    }

    /// The acknowledgement of a batch that waits on `roots`. They are confirmed roots, which the
    /// batch keeps outstanding until its ingestor has settled the batch on its transport.
    fn batch_acknowledgement(&self, roots: BatchRoots<'_>) -> RuntimeBatchAcknowledgement {
        roots.acknowledgement(self.shutdown.clone(), self.confirmation_delay)
    }

    /// Decodes an unacknowledged batch read while the ingestor was not quiesced into the instance's
    /// open ingest group, and accepts it there.
    ///
    /// Its ingestor cannot present the batch again, so when every data-path permit is held, or the
    /// node's total has no room for a payload's next piece, the batch waits and is never refused:
    /// its ingestor takes nothing further from its transport, `maintenance` keeps the transport
    /// serviced, and the waiting batch counts as work its unit admitted. Until its first run of
    /// messages is decoded, the wait ends when the ingestor stops, which [leaves the batch to the
    /// unit's next copy](Self::leave_to_next_copy), or when a quiesce decision newer than `decided`
    /// arrives: the quiesce control then decides on the batch as on input read while quiesced,
    /// unless the ingestor's input bypasses the control, in which case the batch waits again.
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
        let row_bound = self.group_row_bound();
        loop {
            nervix_primitives::task::consume_budget().await;
            if *self.shutdown.borrow() {
                let payload = Self::owned_batch(messages).await;
                let stopped = Report::new(IngestorIntakeError::Stopped);
                return self.leave_to_next_copy(payload, stopped);
            }
            let payloads = messages
                .iter()
                .map(|message| BatchPayload::Lent(message.payload));
            let mut decoding =
                BatchDecoding::new(&self.codec, payloads, row_bound, self.refused_bytes())
                    .with_value_limit(self.intake.value_limit);
            let mut decoded = Vec::new();
            let redecided = loop {
                nervix_primitives::task::consume_budget().await;
                let next = decoding.next(&self.runtime, &mut self.collector);
                let mut transport = WaitingTransport {
                    maintenance: reborrow_maintenance(&mut maintenance),
                    runtime: &self.runtime,
                    domain: &self.domain,
                    ingestor: &self.ingestor,
                    status: &self.status,
                    retry: self.retry.clone(),
                };
                let delivery = self
                    .quiesce
                    .run_until_redecided(
                        &mut decided,
                        &mut self.delivery_stop,
                        transport.serve(next),
                    )
                    .await;
                match delivery {
                    LiveDeliveryEnd::Completed(Ok(event)) => {
                        let starts = decoding.in_motion_after(&event);
                        decoded.push(event);
                        if starts {
                            break false;
                        }
                    }
                    LiveDeliveryEnd::Completed(Err(refusal)) => {
                        // A wait for a place ends in a refusal only once the node's executor
                        // admits no more work, which happens only as the node stops.
                        self.collector.discard_unaccepted();
                        return Err(refusal.change_context(IngestorIntakeError::Stopped));
                    }
                    LiveDeliveryEnd::Stopped => {
                        self.collector.discard_unaccepted();
                        drop(decoding);
                        let payload = Self::owned_batch(messages).await;
                        let stopped = Report::new(IngestorIntakeError::Stopped);
                        return self.leave_to_next_copy(payload, stopped);
                    }
                    LiveDeliveryEnd::Redecide => break true,
                }
            };
            if !redecided {
                let metadata = metadata_rows(&messages);
                self.finish_unacknowledged(
                    BatchOrigin::Transport,
                    decoding,
                    &metadata,
                    decoded,
                    actual_utc_now(),
                    maintenance,
                )
                .await?;
                return Ok(());
            }
            self.collector.discard_unaccepted();
            drop(decoding);
            // An ingestor whose input bypasses the quiesce control dispatches what it already
            // read whatever the decision, so its batch waits again.
            if !self.intake.quiesced.is_decided() {
                continue;
            }
            // The quiesce control takes the batch over, and counts what it keeps itself.
            return self.retain_unacknowledged(messages, maintenance).await;
        }
    }

    /// Accepts the rest of an unacknowledged batch into the instance's open ingest group once its
    /// first run of messages was decoded, starting from the events `decoded` holds, as the batch
    /// was taken in at `ingested_at`. `metadata` holds the metadata row of each payload, by its
    /// place in the batch. Answers whether any message entered the group.
    ///
    /// From its first run on the batch is work in motion, and the instance accepts all of it, also
    /// once it is told to stop: no transport is sure to present the rest again, and the unit's next
    /// copy could not tell what is missing. Only an enforced stop's cut ends it sooner. A group
    /// that reaches its row bound is executed and routed at once, and `origin` says whether the
    /// group leaves with the end of the batch too. A payload its codec refused is consumed as a
    /// decode rejection after the messages before the failure.
    async fn finish_unacknowledged(
        &mut self,
        origin: BatchOrigin,
        mut decoding: BatchDecoding<'_>,
        metadata: &[IngestMetadataRow<'_>],
        decoded: Vec<DecodeEvent>,
        ingested_at: Timestamp,
        mut maintenance: Option<&mut dyn IngestorReadHold>,
    ) -> IngestorIntakeResult<bool> {
        let mut runs = Vec::new();
        let mut entered = false;
        let mut decoded = VecDeque::from(decoded);
        loop {
            nervix_primitives::task::consume_budget().await;
            let event = match decoded.pop_front() {
                Some(event) => event,
                None => {
                    let next = decoding.next(&self.runtime, &mut self.collector);
                    let mut transport = WaitingTransport {
                        maintenance: reborrow_maintenance(&mut maintenance),
                        runtime: &self.runtime,
                        domain: &self.domain,
                        ingestor: &self.ingestor,
                        status: &self.status,
                        retry: self.retry.clone(),
                    };
                    match transport.serve(next).await {
                        Ok(event) => event,
                        Err(refusal) => {
                            self.collector.discard_unaccepted();
                            return Err(refusal.change_context(IngestorIntakeError::Stopped));
                        }
                    }
                }
            };
            match event {
                DecodeEvent::Run {
                    payload, messages, ..
                } => {
                    let row = metadata
                        .get(payload)
                        .verified("a batch decodes only its own payloads");
                    runs.push(IngestRun {
                        metadata: *row,
                        acks: AckSet::empty(),
                        messages,
                    });
                }
                DecodeEvent::Ended { .. } => {}
                DecodeEvent::Failed {
                    payload,
                    report,
                    bytes,
                    ..
                } => {
                    let row = metadata
                        .get(payload)
                        .verified("a batch decodes only its own payloads");
                    // Nothing waits on an unacknowledged payload, so nothing waits on its arms.
                    self.consume_refused(row, &report, ingested_at, bytes, AckSet::empty())
                        .await;
                }
                DecodeEvent::GroupFull => {
                    let accepted = std::mem::take(&mut runs);
                    entered |= self.accept_unacknowledged(accepted, ingested_at).await?;
                    self.flush().await?;
                }
                DecodeEvent::Finished => {
                    let accepted = std::mem::take(&mut runs);
                    entered |= self.accept_unacknowledged(accepted, ingested_at).await?;
                    let flushes = match origin {
                        BatchOrigin::Transport => self.intake.flushes_each,
                        BatchOrigin::PauseBuffer => self.intake.flushes_each_replay,
                    };
                    if flushes || self.collector.len() >= self.group_row_bound() {
                        self.flush().await?;
                    }
                    return Ok(entered);
                }
            }
        }
    }

    /// Accepts `runs` of unacknowledged messages into the instance's open ingest group, as their
    /// payloads were taken in at `ingested_at`, and answers whether any message entered it.
    async fn accept_unacknowledged(
        &mut self,
        runs: Vec<IngestRun<'_>>,
        ingested_at: Timestamp,
    ) -> IngestorIntakeResult<bool> {
        if runs.is_empty() {
            return Ok(false);
        }
        self.runtime
            .dispatch_ingested_records(IngestGroupDispatch {
                handles: &self.handles,
                collector: &mut self.collector,
                domain: &self.domain,
                ingestor: &self.ingestor,
                timestamp_source: self.timestamp_source.as_ref(),
                output_routes: &self.output_routes,
                filter_where: self.filter_where.as_ref(),
                runs,
                ingested_at,
            })
            .await
            .change_context(IngestorIntakeError::Dispatch)?;
        Ok(true)
    }

    /// Hands an unacknowledged payload this instance read, which its caller counts in hand, to the
    /// quiesce control behind everything the control still retains, and delivers it when the
    /// control lets it dispatch. Answers whether its messages entered the ingest group.
    ///
    /// When every data-path permit is held, or the relay class has no room for a piece of it, the
    /// payload waits and is never refused: its ingestor takes nothing further from its transport,
    /// `maintenance` keeps the transport serviced, and the waiting payload counts as work its unit
    /// admitted. Until its first run of messages is decoded, the wait ends when the ingestor stops,
    /// which [leaves the payload to the unit's next copy](Self::leave_to_next_copy), or when a
    /// newer quiesce decision arrives, under which the control decides on the payload again: a
    /// buffer retains it, a drop policy drops and counts it, and a suspension lets it dispatch, so
    /// it waits on.
    #[cfg_attr(
        nervix_lint,
        nervix::context(
            recurring,
            reason = "the ingestor host routes admitted payloads and tracks their acknowledgements"
        )
    )]
    async fn intake_unacknowledged_payload(
        &mut self,
        mut payload: BufferedIngestPayload,
        mut maintenance: Option<&mut dyn IngestorReadHold>,
    ) -> IngestorIntakeResult<bool> {
        let row_bound = self.group_row_bound();
        loop {
            nervix_primitives::task::consume_budget().await;
            // The decision the payload is taken in under, until a newer one arrives while it waits.
            let decision = self
                .decide_behind_retained(reborrow_maintenance(&mut maintenance))
                .await;
            let mut decided = match decision {
                Ok(decided) => decided,
                Err(stopped) => {
                    self.leave_to_next_copy(payload, stopped)?;
                    return Ok(false);
                }
            };
            payload = match self.quiesce.intake_under(&decided, payload, false) {
                IngestorQuiesceIntake::Dispatch(payload) => payload,
                IngestorQuiesceIntake::Buffered
                | IngestorQuiesceIntake::Dropped
                | IngestorQuiesceIntake::Rejected => return Ok(false),
            };
            if *self.shutdown.borrow() {
                let stopped = Report::new(IngestorIntakeError::Stopped);
                self.leave_to_next_copy(payload, stopped)?;
                return Ok(false);
            }
            let mut decoding = BatchDecoding::new(
                &self.codec,
                payload.kept_payloads(),
                row_bound,
                self.refused_bytes(),
            )
            .with_value_limit(self.intake.value_limit);
            let mut decoded = Vec::new();
            let redecided = loop {
                nervix_primitives::task::consume_budget().await;
                let next = decoding.next(&self.runtime, &mut self.collector);
                let mut transport = WaitingTransport {
                    maintenance: reborrow_maintenance(&mut maintenance),
                    runtime: &self.runtime,
                    domain: &self.domain,
                    ingestor: &self.ingestor,
                    status: &self.status,
                    retry: self.retry.clone(),
                };
                let delivery = self
                    .quiesce
                    .run_until_redecided(
                        &mut decided,
                        &mut self.delivery_stop,
                        transport.serve(next),
                    )
                    .await;
                match delivery {
                    LiveDeliveryEnd::Completed(Ok(event)) => {
                        let starts = decoding.in_motion_after(&event);
                        decoded.push(event);
                        if starts {
                            break false;
                        }
                    }
                    LiveDeliveryEnd::Completed(Err(refusal)) => {
                        // A wait for a place ends in a refusal only once the node's executor
                        // admits no more work, which happens only as the node stops.
                        self.collector.discard_unaccepted();
                        return Err(refusal.change_context(IngestorIntakeError::Stopped));
                    }
                    LiveDeliveryEnd::Stopped => {
                        self.collector.discard_unaccepted();
                        drop(decoding);
                        let stopped = Report::new(IngestorIntakeError::Stopped);
                        self.leave_to_next_copy(payload, stopped)?;
                        return Ok(false);
                    }
                    LiveDeliveryEnd::Redecide => break true,
                }
            };
            if !redecided {
                let metadata = payload.metadata_rows();
                return self
                    .finish_unacknowledged(
                        BatchOrigin::Transport,
                        decoding,
                        &metadata,
                        decoded,
                        payload.observed_at(),
                        maintenance,
                    )
                    .await;
            }
            self.collector.discard_unaccepted();
        }
    }

    /// Records that the ingestor stopped while a payload it took waited for a permit of the node's
    /// data-path semaphore, or behind what a pause retained. The payload never entered its ingest
    /// group, and its positions stay unconfirmed, so a transport that keeps them presents it again.
    fn report_stopped_delivery(&self) {
        debug!(
            domain = self.domain.as_str(),
            ingestor = self.ingestor.as_str(),
            "the ingestor stopped while a payload it took waited for a data-path permit"
        );
    }
}

/// Where an unacknowledged batch comes from, which decides when its rows leave the open ingest
/// group.
#[derive(Debug, Clone, Copy)]
enum BatchOrigin {
    /// The transport handed it over, so its rows leave as the unit declares it for an intake.
    Transport,
    /// The pause buffer kept it, so its rows leave as the unit declares it for a replay.
    PauseBuffer,
}

/// Runs `delivery`, the rest of a batch that its source hands over again unless all of it is taken
/// in, until it completes or `stop` turns true. A newer quiesce decision no longer decides the
/// batch: what it accepted is work in motion, which finishes.
pub(in crate::runtime) async fn until_stopped<T>(
    stop: &mut watch::Receiver<bool>,
    delivery: impl Future<Output = T>,
) -> Option<T> {
    nervix_primitives::select! {
        biased;
        output = delivery => Some(output),
        _ = stop.wait_for(|stop| *stop) => None,
    }
}

/// Runs `work`, which a unit's source has in hand, until it completes or an enforced stop gives the
/// unit's `cut`, which ends the work wherever it is.
///
/// The work stays where its caller pinned it. Every call that takes a future by value stores it once
/// more, and the future of an intake holds everything the intake does on its way to the routes.
async fn unless_cut<T>(
    cut: CancellationToken,
    work: Pin<&mut impl Future<Output = IngestorIntakeResult<T>>>,
) -> IngestorIntakeResult<T> {
    match cut.run_until_cancelled_owned(work).await {
        Some(result) => result,
        None => Err(Report::new(IngestorIntakeError::Stopped)),
    }
}

impl RuntimeIngestorHost {
    /// Takes in a batch as [`IngestorLoopServices::intake_unacknowledged`] does, each payload once
    /// the unit's allowance admits it. An excess payload is refused before decoding.
    async fn admit_and_take_in_unacknowledged(
        &mut self,
        messages: Vec<IngestorIntakeMessage<'_>>,
        maintenance: Option<&mut dyn IngestorReadHold>,
    ) -> IngestorIntakeResult<()> {
        self.pause_before_intake_if_armed().await;
        let in_hand = self.count_in_hand();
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
                return self
                    .take_in_unacknowledged(messages, maintenance, in_hand)
                    .await;
            }
        };
        let mut run = Vec::with_capacity(messages.len());
        for (message, cost) in messages.into_iter().zip(costs) {
            nervix_primitives::task::consume_budget().await;
            if let Some(rejection) = self.admit_payload(cost, &message.metadata)? {
                self.reject_rate_limited(&rejection, &message, AckSet::empty())
                    .await;
            } else {
                run.push(message);
            }
        }
        if run.is_empty() {
            return Ok(());
        }
        self.take_in_unacknowledged(run, maintenance, in_hand).await
    }

    /// Takes in a batch as [`IngestorLoopServices::intake_acknowledged`] does, each payload once
    /// the unit's allowance admits it. An excess payload is refused before decoding.
    async fn admit_and_take_in_acknowledged(
        &mut self,
        messages: Vec<IngestorIntakeMessage<'_>>,
        maintenance: Option<&mut dyn IngestorReadHold>,
    ) -> IngestorIntakeResult<IngestorBatchAcknowledgement> {
        self.pause_before_intake_if_armed().await;
        let in_hand = self.count_in_hand();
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
                let acknowledgement = self
                    .take_in_acknowledged(messages, maintenance, in_hand)
                    .await?;
                return Ok(IngestorBatchAcknowledgement::new(acknowledgement));
            }
        };
        let mut acknowledgement: Option<RuntimeBatchAcknowledgement> = None;
        let mut run = Vec::with_capacity(messages.len());
        for (message, cost) in messages.into_iter().zip(costs) {
            nervix_primitives::task::consume_budget().await;
            if let Some(rejection) = self.admit_payload(cost, &message.metadata)? {
                self.reject_acknowledged(&rejection, &message, &mut acknowledgement)
                    .await;
            } else {
                run.push(message);
            }
        }
        if !run.is_empty() {
            let taken = self.take_in_acknowledged(run, maintenance, in_hand).await?;
            join_run(&mut acknowledgement, taken);
        }
        let acknowledgement = match acknowledgement {
            Some(acknowledgement) => acknowledgement,
            None => self.batch_acknowledgement(BatchRoots::new(&self.ack_root_trackers, 0)),
        };
        Ok(IngestorBatchAcknowledgement::new(acknowledgement))
    }

    /// Takes in an unacknowledged batch on a returning transport, judging each payload in order
    /// via `split_batch` and stopping at the first `PAUSE` refusal.
    async fn admit_and_take_in_unacknowledged_splitting(
        &mut self,
        messages: Vec<IngestorIntakeMessage<'_>>,
        maintenance: Option<&mut dyn IngestorReadHold>,
    ) -> IngestorIntakeResult<IngestorRateLimitSplit> {
        self.pause_before_intake_if_armed().await;
        let in_hand = self.count_in_hand();
        let total = messages.len();
        let metadata = metadata_rows(&messages);
        let costs = match &self.allowance {
            Some(allowance) => {
                let run = ProgramRun {
                    executor: self.runtime.executor(),
                    now: actual_utc_now(),
                    ack_timing: self.handles.remote_ack_timing(),
                };
                allowance
                    .costs(run, &metadata, None)
                    .await
                    .change_context(IngestorIntakeError::RateLimit)?
            }
            None => {
                self.take_in_unacknowledged(messages, maintenance, in_hand)
                    .await?;
                return Ok(IngestorRateLimitSplit {
                    consumed: total,
                    pause_until: None,
                });
            }
        };
        let split = self
            .allowance
            .as_mut()
            .verified("allowance was checked above")
            .split_batch(costs, &metadata, actual_utc_now())
            .change_context(IngestorIntakeError::RateLimit)?;
        let consumed = split.prefix_len();
        let pause_until = split.returned.map(|suffix| suffix.pause);
        let mut slots: Vec<Option<IngestorIntakeMessage<'_>>> =
            messages.into_iter().map(Some).collect();
        for skipped in &split.skipped {
            nervix_primitives::task::consume_budget().await;
            let message = slots
                .get(skipped.index)
                .and_then(Option::as_ref)
                .verified("split_read skipped index is within the batch");
            self.reject_rate_limited(&skipped.refusal, message, AckSet::empty())
                .await;
        }
        let mut run = Vec::with_capacity(split.accepted.len());
        for index in split.accepted {
            let message = slots
                .get_mut(index)
                .and_then(Option::take)
                .verified("split_read accepted index is unique and within the batch");
            run.push(message);
        }
        if !run.is_empty() {
            self.take_in_unacknowledged(run, maintenance, in_hand)
                .await?;
        }
        Ok(IngestorRateLimitSplit {
            consumed,
            pause_until,
        })
    }

    /// Takes in an acknowledged batch on a returning transport, judging each payload in order via
    /// `split_batch` and stopping at the first `PAUSE` refusal.
    async fn admit_and_take_in_acknowledged_splitting(
        &mut self,
        messages: Vec<IngestorIntakeMessage<'_>>,
        maintenance: Option<&mut dyn IngestorReadHold>,
    ) -> IngestorIntakeResult<SplitAcknowledgedIntake> {
        self.pause_before_intake_if_armed().await;
        let in_hand = self.count_in_hand();
        let total = messages.len();
        let metadata = metadata_rows(&messages);
        let costs = match &self.allowance {
            Some(allowance) => {
                let run = ProgramRun {
                    executor: self.runtime.executor(),
                    now: actual_utc_now(),
                    ack_timing: self.handles.remote_ack_timing(),
                };
                allowance
                    .costs(run, &metadata, None)
                    .await
                    .change_context(IngestorIntakeError::RateLimit)?
            }
            None => {
                let acknowledgement = self
                    .take_in_acknowledged(messages, maintenance, in_hand)
                    .await?;
                return Ok(SplitAcknowledgedIntake {
                    split: IngestorRateLimitSplit {
                        consumed: total,
                        pause_until: None,
                    },
                    acknowledgement: Some(IngestorBatchAcknowledgement::new(acknowledgement)),
                });
            }
        };
        let split = self
            .allowance
            .as_mut()
            .verified("allowance was checked above")
            .split_batch(costs, &metadata, actual_utc_now())
            .change_context(IngestorIntakeError::RateLimit)?;
        let consumed = split.prefix_len();
        let pause_until = split.returned.map(|suffix| suffix.pause);
        if consumed == 0 {
            return Ok(SplitAcknowledgedIntake {
                split: IngestorRateLimitSplit {
                    consumed: 0,
                    pause_until,
                },
                acknowledgement: None,
            });
        }
        let mut acknowledgement: Option<RuntimeBatchAcknowledgement> = None;
        let mut slots: Vec<Option<IngestorIntakeMessage<'_>>> =
            messages.into_iter().map(Some).collect();
        for skipped in &split.skipped {
            nervix_primitives::task::consume_budget().await;
            let message = slots
                .get(skipped.index)
                .and_then(Option::as_ref)
                .verified("split_read skipped index is within the batch");
            self.reject_acknowledged(&skipped.refusal, message, &mut acknowledgement)
                .await;
        }
        let mut run = Vec::with_capacity(split.accepted.len());
        for index in split.accepted {
            let message = slots
                .get_mut(index)
                .and_then(Option::take)
                .verified("split_read accepted index is unique and within the batch");
            run.push(message);
        }
        if !run.is_empty() {
            let taken = self.take_in_acknowledged(run, maintenance, in_hand).await?;
            join_run(&mut acknowledgement, taken);
        }
        let acknowledgement = match acknowledgement {
            Some(acknowledgement) => acknowledgement,
            None => self.batch_acknowledgement(BatchRoots::new(&self.ack_root_trackers, 0)),
        };
        Ok(SplitAcknowledgedIntake {
            split: IngestorRateLimitSplit {
                consumed,
                pause_until,
            },
            acknowledgement: Some(IngestorBatchAcknowledgement::new(acknowledgement)),
        })
    }

    /// Flushes the open ingest group from inside an intake or a delivery, so an enforced stop ends
    /// the flush with the whole of them. It is boxed, which keeps it out of their own futures.
    fn flush(&mut self) -> BoxFuture<'_, IngestorIntakeResult<()>> {
        Box::pin(self.flush_open_group())
    }

    /// Hands the rows of the open ingest group on to their routes.
    async fn flush_open_group(&mut self) -> IngestorIntakeResult<()> {
        self.runtime
            .flush_ingest_collector(
                &self.domain,
                &self.ingestor,
                &self.parametrized_senders,
                &mut self.collector,
            )
            .await
            .change_context(IngestorIntakeError::Flush)
    }
}

#[async_trait]
impl IngestorLoopServices for RuntimeIngestorHost {
    fn connector_host(&self) -> IngestorHost {
        self.connector_handle.clone()
    }

    fn record_read(&self, outcome: IngestorReadOutcome) {
        self.interactions.reads.read(outcome);
    }

    fn record_read_payloads(&self, payloads: usize, bytes: u64) {
        self.interactions.reads.payloads(payloads, bytes);
    }

    fn hold_read_payloads(&self, bytes: u64) -> Option<nervix_execution::HeldBytes> {
        Some(self.held_payloads.hold(bytes))
    }

    async fn intake_unacknowledged(
        &mut self,
        messages: Vec<IngestorIntakeMessage<'_>>,
        maintenance: Option<&mut dyn IngestorReadHold>,
    ) -> IngestorIntakeResult<()> {
        let cut = self.cut.clone();
        let intake = self.admit_and_take_in_unacknowledged(messages, maintenance);
        unless_cut(cut, pin!(intake)).await
    }

    async fn intake_acknowledged(
        &mut self,
        messages: Vec<IngestorIntakeMessage<'_>>,
        maintenance: Option<&mut dyn IngestorReadHold>,
    ) -> IngestorIntakeResult<IngestorBatchAcknowledgement> {
        let cut = self.cut.clone();
        let intake = self.admit_and_take_in_acknowledged(messages, maintenance);
        unless_cut(cut, pin!(intake)).await
    }

    async fn intake_unacknowledged_splitting(
        &mut self,
        messages: Vec<IngestorIntakeMessage<'_>>,
        maintenance: Option<&mut dyn IngestorReadHold>,
    ) -> IngestorIntakeResult<IngestorRateLimitSplit> {
        let cut = self.cut.clone();
        let intake = self.admit_and_take_in_unacknowledged_splitting(messages, maintenance);
        unless_cut(cut, pin!(intake)).await
    }

    async fn intake_acknowledged_splitting(
        &mut self,
        messages: Vec<IngestorIntakeMessage<'_>>,
        maintenance: Option<&mut dyn IngestorReadHold>,
    ) -> IngestorIntakeResult<SplitAcknowledgedIntake> {
        let cut = self.cut.clone();
        let intake = self.admit_and_take_in_acknowledged_splitting(messages, maintenance);
        unless_cut(cut, pin!(intake)).await
    }

    async fn flush(&mut self) -> IngestorIntakeResult<()> {
        let cut = self.cut.clone();
        unless_cut(cut, pin!(self.flush_open_group())).await
    }

    async fn replay_buffered(&mut self) -> IngestorIntakeResult<bool> {
        // Every loop turn asks, so a unit that retains nothing answers without the cut's lock.
        if !self.quiesce.retains_payloads() {
            return Ok(false);
        }
        let cut = self.cut.clone();
        unless_cut(cut, pin!(self.deliver_retained())).await
    }

    fn next_flush(&self) -> Option<Instant> {
        let due = self.collector.next_flush()?;
        // A drain waits for the open group, so a quiesced unit gathers no more rows into it.
        if self.quiesce.is_quiesced() {
            return Some(Instant::now());
        }
        Some(due)
    }

    fn should_suspend_intake(&self) -> bool {
        self.quiesce.should_suspend_intake()
    }

    fn begin_read(&mut self) -> bool {
        self.loop_read.begin()
    }

    fn end_read(&mut self) {
        self.loop_read.end();
    }

    async fn wait_for_quiesce_change(&mut self) {
        self.quiesce
            .wait_for_change_or_delivery(&mut self.quiesce_observation)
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
            // A drain waits for the open group, whose rows do not wait for the fault to clear.
            if let Err(error) = IngestorLoopServices::flush(self).await
                && !error.current_context().stopped()
            {
                self.report_error(format!("{error:#}"));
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

    fn record_transport_failure(&self, error: &Report<IngestorError>, retry_after: Duration) {
        self.status.fail_transport(error, retry_after);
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

    fn report_oversized_rejection(&self, error: &Report<IngestorError>) {
        // The skipped delivery never became a row, so no arm handles it and it is always reported.
        self.runtime.handle_batch_failure_for_acks(
            &self.domain,
            &NodeRef::new(ModelKind::Ingestor, &self.ingestor),
            std::iter::empty(),
            MessageErrorClass::LIMIT,
            error,
        );
    }

    fn read_budget(&mut self, window: NonZeroUsize) -> IngestorReadBudget {
        match &self.allowance {
            Some(allowance) => allowance.read_budget(window),
            None => IngestorReadBudget::Take(window),
        }
    }

    fn record_rate_limit_hold_started(&self) {
        if let Some(allowance) = &self.allowance {
            allowance.record_pause_started();
        }
    }

    fn record_rate_limit_hold_ended(&self, held: Duration) {
        if let Some(allowance) = &self.allowance {
            allowance.record_pause_ended(held);
        }
    }

    fn record_rate_limit_returned(&self, messages: usize) {
        if let Some(allowance) = &self.allowance {
            allowance.record_returned(messages);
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
    /// Its sender gave the buffer ownership of a retained payload. Its decoding waits for a permit
    /// of the node's data-path semaphore, and for room in the node's total, rather than being
    /// refused, and the payload stays retained, counted with its bytes, until its first run of
    /// messages is decoded. A shutdown or a new quiesce before then ends that wait and leaves the
    /// payload at the front of the buffer, so it is delivered first when this copy of the unit, or
    /// its next one, drains the buffer again.
    /// From its first run on the payload leaves the buffer and is work in motion: nothing else holds
    /// it, so a stop waits until all of it is delivered, and only an enforced stop's cut ends it. A
    /// payload its codec refused leaves the buffer as a decode rejection, after the messages before
    /// the failure.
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
        let row_bound = self.group_row_bound();
        let mut decoding = BatchDecoding::new(
            &self.codec,
            retained.payload().kept_payloads(),
            row_bound,
            self.refused_bytes(),
        )
        .with_value_limit(self.intake.value_limit);
        let mut decoded = Vec::new();
        loop {
            nervix_primitives::task::consume_budget().await;
            let next = decoding.next(&self.runtime, &mut self.collector);
            let Some(event) = retained.run_until_interrupted(&self.shutdown, next).await else {
                // Dropping returns the payload to the front or removes an abandoned request. In the
                // latter case the host can continue draining under the same pause decision.
                self.collector.discard_unaccepted();
                return Ok(retained
                    .reply()
                    .is_some_and(endpoint_pause::EndpointPauseReply::abandoned));
            };
            let event = match event {
                Ok(event) => event,
                Err(refusal) => {
                    // A wait for a place ends in a refusal only once the node's executor admits no
                    // more work, which happens only as the node stops. The refusal judged nothing,
                    // so the payload stays retained.
                    self.collector.discard_unaccepted();
                    return Err(refusal.change_context(IngestorIntakeError::Stopped));
                }
            };
            let starts = decoding.in_motion_after(&event);
            decoded.push(event);
            if starts {
                break;
            }
        }
        // From here on the payload is work in motion. A quiesce published before it was counted may
        // have found nothing in hand, so the payload stays retained for that quiesce.
        let in_hand = self.count_in_hand();
        if self.quiesce.is_quiesced() {
            self.collector.discard_unaccepted();
            return Ok(false);
        }
        if retained.is_endpoint() {
            if retained.reply().is_some_and(|reply| !reply.admit()) {
                self.collector.discard_unaccepted();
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
            let delivered = if let Some(reply) = delivery.reply.take() {
                self.deliver_waiting_endpoint(&delivery.payload, decoding, decoded, reply)
                    .await
            } else {
                self.dispatch_retained_payload(&delivery.payload, decoding, decoded)
                    .await
            };
            self.collector.count_until_flushed(in_hand);
            delivered?;
            return Ok(true);
        }
        // The payload's first run is decoded, so it leaves the buffer before the group accepts
        // its messages.
        let payload = retained.finish();
        let delivered = self
            .dispatch_retained_payload(&payload, decoding, decoded)
            .await;
        self.collector.count_until_flushed(in_hand);
        delivered?;
        Ok(true)
    }

    /// Accepts the rest of a retained payload whose first run of messages `decoded` holds into the
    /// instance's open ingest group.
    async fn dispatch_retained_payload(
        &mut self,
        payload: &BufferedIngestPayload,
        decoding: BatchDecoding<'_>,
        decoded: Vec<DecodeEvent>,
    ) -> IngestorIntakeResult<()> {
        let metadata = payload.metadata_rows();
        self.finish_unacknowledged(
            BatchOrigin::PauseBuffer,
            decoding,
            &metadata,
            decoded,
            payload.observed_at(),
            None,
        )
        .await?;
        Ok(())
    }

    /// Admits one retained endpoint body in order, whose first run of messages `decoded` holds, and
    /// hands its reply to the waiting request. The request waits for the root after the replay
    /// task has moved on to the next body.
    ///
    /// Every run of the body's messages takes a share of the request's root, which resolves once
    /// they all did. A body its codec refused partway answers its request with the refusal once
    /// the messages before the failure were acknowledged, and one refused before any message
    /// answers at once.
    async fn deliver_waiting_endpoint(
        &mut self,
        payload: &BufferedIngestPayload,
        mut decoding: BatchDecoding<'_>,
        decoded: Vec<DecodeEvent>,
        reply: endpoint_pause::EndpointPauseReply,
    ) -> IngestorIntakeResult<()> {
        use endpoint_acknowledgement::EndpointInputRefusal;
        use endpoint_pause::EndpointPauseOutcome;

        let ingested_at = payload.observed_at();
        let metadata = payload.metadata_rows();
        let acknowledged = reply.acknowledged();
        let mut response = None::<(PayloadRoot, AckCompletion)>;
        let mut refused = None;
        let mut runs = Vec::new();
        let mut decoded = VecDeque::from(decoded);
        loop {
            nervix_primitives::task::consume_budget().await;
            let event = match decoded.pop_front() {
                Some(event) => event,
                None => {
                    match decoding.next(&self.runtime, &mut self.collector).await {
                        Ok(event) => event,
                        Err(refusal) => {
                            // Dropping the reply tells the request the intake was interrupted.
                            self.collector.discard_unaccepted();
                            return Err(refusal.change_context(IngestorIntakeError::Stopped));
                        }
                    }
                }
            };
            match event {
                DecodeEvent::Run {
                    payload: index,
                    messages,
                    ..
                } => {
                    let row = metadata
                        .get(index)
                        .verified("a batch decodes only its own payloads");
                    let acks = if acknowledged {
                        let (root, _) = response.get_or_insert_with(|| {
                            let (root, completion) = self.handles.tracked_root();
                            (PayloadRoot::new(root), completion)
                        });
                        root.next_run(self.parametrized_senders.is_empty())
                    } else {
                        AckSet::empty()
                    };
                    runs.push(IngestRun {
                        metadata: *row,
                        acks,
                        messages,
                    });
                }
                DecodeEvent::Ended { .. } => {}
                DecodeEvent::Failed {
                    payload: index,
                    report,
                    bytes,
                    ..
                } => {
                    let row = metadata
                        .get(index)
                        .verified("a batch decodes only its own payloads");
                    // The request is answered with the refusal, which what the arms send does not
                    // hold back.
                    self.consume_refused(row, &report, ingested_at, bytes, AckSet::empty())
                        .await;
                    refused = Some(EndpointInputRefusal::Codec);
                }
                DecodeEvent::GroupFull | DecodeEvent::Finished => {
                    let finished = matches!(event, DecodeEvent::Finished);
                    let dispatch = if runs.is_empty() {
                        Ok(())
                    } else {
                        self.runtime
                            .dispatch_ingested_records(IngestGroupDispatch {
                                handles: &self.handles,
                                collector: &mut self.collector,
                                domain: &self.domain,
                                ingestor: &self.ingestor,
                                timestamp_source: self.timestamp_source.as_ref(),
                                output_routes: &self.output_routes,
                                filter_where: self.filter_where.as_ref(),
                                runs: std::mem::take(&mut runs),
                                ingested_at,
                            })
                            .await
                            .change_context(IngestorIntakeError::Dispatch)
                    };
                    let flush = self.flush().await;
                    if let Err(error) = dispatch.and(flush) {
                        if let Some((root, _)) = response.take() {
                            root.into_root().ack_success();
                        }
                        reply.answer(EndpointPauseOutcome::Finished(
                            EndpointRequestOutcome::ProcessingFailed(
                                nervix_models::ClientProcessingFailure::Rejected,
                            ),
                        ));
                        return Err(error);
                    }
                    if finished {
                        break;
                    }
                }
            }
        }
        let outcome = match response {
            Some((root, completion)) => {
                root.into_root().ack_success();
                if self.collector.input_refused() {
                    EndpointPauseOutcome::Finished(EndpointRequestOutcome::Refused(
                        EndpointInputRefusal::Route,
                    ))
                } else {
                    EndpointPauseOutcome::Acknowledging {
                        completion,
                        cut: self.cut.clone(),
                        refused,
                    }
                }
            }
            None => match refused {
                Some(refusal) => {
                    EndpointPauseOutcome::Finished(EndpointRequestOutcome::Refused(refusal))
                }
                None => EndpointPauseOutcome::Finished(EndpointRequestOutcome::Completed),
            },
        };
        reply.answer(outcome);
        Ok(())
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
            // An enforced stop, or the end of the node's executor, cut the delivery, which is no
            // failure. What the payload delivered before is flushed as after a failure, and the loop
            // ends: the next delivery would only be cut again.
            Err(error) if error.current_context().stopped() => {
                flush_for_lifecycle(&mut host).await;
                break;
            }
            Err(error) => {
                host.report_error(format!("{error:#}"));
                // Nothing else in this loop flushes what the payload delivered before it failed.
                flush_for_lifecycle(&mut host).await;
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
    /// The batch stopped at a `RATE LIMIT … PAUSE` refusal, settled its prefix and returned its
    /// suffix; wait until this instant before reading again.
    PauseUntil(Instant),
    Retry(BatchRetry<P>),
    Shutdown,
}

struct BatchRetry<P> {
    pending_rejection: Option<Vec<P>>,
    /// Positions whose `return_positions` call failed on a replayable transport, retried after
    /// reconnect before reading another batch.
    pending_return: Option<Vec<P>>,
    /// The failure of the transport the batch is retried after, absent when only the graph failed
    /// the batch.
    failure: Option<Report<IngestorError>>,
}

impl<P> BatchRetry<P> {
    /// Keeps `error` as the failure the batch is retried after. A misconfiguration takes the place
    /// of a transient failure kept before it, because it decides the wait; any other failure
    /// leaves the one kept before it in place.
    fn keep_failure(&mut self, error: Report<IngestorError>) {
        let decides = match &self.failure {
            Some(kept) => {
                kept.current_context().outcome() != ConnectorOutcome::Misconfiguration
                    && error.current_context().outcome() == ConnectorOutcome::Misconfiguration
            }
            None => true,
        };
        if decides {
            self.failure = Some(error);
        }
    }
}

/// How the loop settles the positions of one batch on the transport.
#[derive(Debug, Clone, Copy)]
struct BatchSettlement {
    position_class: PositionClass,
    /// The wait before the loop retries the batch, which the transient status of a confirmation or
    /// a rejection that failed states until that wait starts.
    retry: IngestorRetryWait,
}

impl BatchSettlement {
    fn record_failure(self, host: &IngestorLoopHost, error: &Report<IngestorError>) {
        host.record_transport_failure(error, self.retry.after(error));
        host.report_error(format!("{error:#}"));
    }

    /// Reports that the stop left `positions` of the batch unconfirmed. A transport that keeps no
    /// position presents nothing again, so nothing is reported for it.
    fn record_unconfirmed_stop(self, host: &IngestorLoopHost, positions: usize) {
        if self.position_class != PositionClass::None {
            host.record_unconfirmed_stop(positions);
        }
    }
}

/// A transport can be ready before the external entity it addresses has been verified.
async fn resume_ingestor<C: IngestorConnector>(
    connector: &mut C,
    host: &IngestorHost,
) -> IngestorResult<IngestorResume> {
    let resumed = connector.resume(host).await?;
    if let IngestorResume::Ready = resumed
        && let Some(verification) = connector.verify_entity(host)
        && let Err(error) = verification.await
    {
        let connector = C::KIND.connector().keyword();
        let context = if let ConnectorOutcome::Misconfiguration = error.current_context().outcome()
        {
            IngestorError::Misconfigured { connector }
        } else {
            IngestorError::Resume { connector }
        };
        return Err(error.change_context(context));
    }
    Ok(resumed)
}

pub(super) async fn run_ingestor_instance_with_retry<C>(
    mut connector: C,
    mut host: IngestorLoopHost,
    policy: BrokerIngestorPolicy,
    mut shutdown: watch::Receiver<bool>,
    retry_settings: nervix_connector::RetryBackoffSettings,
) where
    C: BrokerIngestorConnector,
{
    run_broker_copy(
        &mut connector,
        &mut host,
        policy,
        &mut shutdown,
        retry_settings,
        false,
    )
    .await;
    if let Err(error) = connector.close().await {
        host.report_error(format!("{error:#}"));
    }
    host.mark_unready();
}

/// Drives a graph copy until its execution ends, leaving its transport to the caller.
#[cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "the retained ingestor handles every poll, retry and acknowledgement"
    )
)]
async fn run_broker_copy<C>(
    connector: &mut C,
    host: &mut IngestorLoopHost,
    policy: BrokerIngestorPolicy,
    shutdown: &mut watch::Receiver<bool>,
    retry_settings: nervix_connector::RetryBackoffSettings,
    mut ready: bool,
) -> bool
where
    C: BrokerIngestorConnector,
{
    let BrokerIngestorPolicy {
        unacknowledged_poll_batch,
        acknowledgement,
        retry,
        position_class,
        supports_rate_limit_return,
    } = policy;
    let connector_host = nervix_primitives::expect_lint!(
        nervix::lifecycle_call,
        "the broker loop takes its connector's handle once, before its first resume; every resume \
         and read reuses it",
        host.connector_host()
    );
    let mut cadence = IngestorRetryCadence::new(retry, retry_settings);
    // Whether the latest read failed, which suspends a connector that then needs a resume.
    let mut read_failed = false;
    let mut clear_resume_error = false;
    let mut pending_rejection: Option<Vec<C::Position>> = None;
    let mut pending_return: Option<Vec<C::Position>> = None;

    loop {
        nervix_primitives::task::consume_budget().await;
        if !host.wait_until_active().await {
            break;
        }
        match host.replay_buffered().await {
            Ok(true) => continue,
            Ok(false) => {}
            // An enforced stop, or the end of the node's executor, cut the delivery, which is no
            // failure, and it ends the loop.
            Err(error) if error.current_context().stopped() => break,
            Err(error) => host.report_error(format!("{error:#}")),
        }
        if host.should_suspend_intake() {
            flush_for_lifecycle(host).await;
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
            flush_for_lifecycle(host).await;
            let resumed = nervix_primitives::select! {
                biased;
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        break;
                    }
                    continue;
                }
                _ = host.wait_for_quiesce_change() => continue,
                resumed = resume_ingestor(connector, &connector_host) => resumed,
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
                    if pending_rejection.is_none() && pending_return.is_none() {
                        host.mark_ready();
                        if clear_resume_error {
                            host.clear_transient_error();
                        }
                    }
                    clear_resume_error = false;
                    // A quiesce released while the ingestor was resuming was not waited on by
                    // anything, so the iteration starts over and replays what it buffered
                    // before the loop blocks on the next batch.
                    continue;
                }
                Ok(IngestorResume::Waiting { until }) => {
                    ready = false;
                    host.mark_unready();
                    if !wait_for_announcement(host, shutdown, until).await {
                        break;
                    }
                    continue;
                }
                Err(error) => {
                    ready = false;
                    host.mark_unready();
                    clear_resume_error = error.current_context().outcome()
                        == ConnectorOutcome::Misconfiguration
                        || error.contains::<EntityVerificationError>();
                    let delay = cadence.take_wait().after(&error);
                    host.record_transport_failure(&error, delay);
                    host.report_error(format!("{error:#}"));
                    if !nervix_primitives::declare_timer!(
                        retry,
                        "Spaces resume attempts after a broker ingestor failure",
                        setting = "RETRY POLICY BACKOFF, MAX or connector-reconnect-initial-delay, connector-reconnect-max-delay" => wait_for_retry(host, shutdown, delay)
                    )
                    .await
                    {
                        break;
                    }
                    continue;
                }
            }
        }

        // A failed return of a replayable ingestor leaves the transport ahead of a returned
        // record. Retry the return before any pending rejection (so an earlier rejected prefix
        // overrides a later returned suffix on the same partition) and before reading another
        // batch.
        if let Some(positions) = pending_return.take() {
            let count = positions.len();
            if let Err(error) = connector.return_positions(&positions).await {
                let delay = cadence.take_wait().after(&error);
                host.record_transport_failure(&error, delay);
                host.report_error(format!("{error:#}"));
                pending_return = Some(positions);
                host.record_suspend(IngestorSuspendCause::Rejection);
                if let Err(error) = connector.suspend().await {
                    host.report_error(format!("{error:#}"));
                }
                ready = false;
                host.mark_unready();
                host.record_transport_failure(&error, delay);
                if !nervix_primitives::declare_timer!(
                    retry,
                    "Spaces retries after failing to return paused broker positions",
                    setting = "RETRY POLICY BACKOFF, MAX or connector-reconnect-initial-delay, connector-reconnect-max-delay" => wait_for_retry(host, shutdown, delay)
                )
                .await
                {
                    break;
                }
                continue;
            }
            host.record_rate_limit_returned(count);
            if pending_rejection.is_none() {
                host.mark_ready();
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
                let delay = cadence.take_wait().after(&error);
                host.record_transport_failure(&error, delay);
                host.report_error(format!("{error:#}"));
                pending_rejection = Some(positions);
                host.record_suspend(IngestorSuspendCause::Rejection);
                if let Err(error) = connector.suspend().await {
                    host.report_error(format!("{error:#}"));
                }
                ready = false;
                host.mark_unready();
                // The suspension took time of its own, so the wait it precedes is shown from now.
                host.record_transport_failure(&error, delay);
                if !nervix_primitives::declare_timer!(
                    retry,
                    "Spaces retries after failing to rewind the broker cursor",
                    setting = "RETRY POLICY BACKOFF, MAX or connector-reconnect-initial-delay, connector-reconnect-max-delay" => wait_for_retry(host, shutdown, delay)
                )
                .await
                {
                    break;
                }
                continue;
            }
            host.mark_ready();
        }

        // Entities that declare return support read their delivery mode's full window and return
        // excess records on PAUSE; other entities keep the transitional pre-read budget.
        let window = batch_request(acknowledgement, unacknowledged_poll_batch);
        let request = if supports_rate_limit_return {
            window
        } else {
            match host.read_budget(window.max_messages) {
                IngestorReadBudget::Take(max_messages) => IngestorBatchRequest {
                    max_messages,
                    ..window
                },
                IngestorReadBudget::WaitUntil(until) => {
                    let maintenance = connector.hold_maintenance();
                    match hold_for_allowance(host, shutdown, until, maintenance).await {
                        AllowanceHoldEnd::Returned | AllowanceHoldEnd::Restarting => continue,
                        AllowanceHoldEnd::Stopping => break,
                        AllowanceHoldEnd::Failed(error) => {
                            let delay = cadence.take_wait().after(&error);
                            host.record_transport_failure(&error, delay);
                            host.report_error(format!("{error:#}"));
                            if !nervix_primitives::declare_timer!(
                                retry,
                                "Spaces retries after the held broker transport fails",
                                setting = "RETRY POLICY BACKOFF, MAX or connector-reconnect-initial-delay, connector-reconnect-max-delay" => wait_for_retry(host, shutdown, delay)
                            )
                            .await
                            {
                                break;
                            }
                            continue;
                        }
                    }
                }
            }
        };
        if !host.begin_read() {
            // Suspended since the loop last looked, which its next turn acts on.
            continue;
        }
        let read = read_batch(connector, host, &connector_host, shutdown, request).await;
        let end = read.end;
        let messages = match read.into_outcome(host) {
            ReadOutcome::TakeIn(messages) => {
                read_failed = false;
                messages
            }
            ReadOutcome::ResumeRequired => {
                ready = false;
                host.mark_unready();
                let error = Report::new(IngestorError::ResumeRequired {
                    connector: C::KIND.connector().keyword(),
                });
                let delay = cadence.take_wait().after(&error);
                host.record_transport_failure(&error, delay);
                if !end.wait_for_retry(host, shutdown, delay).await {
                    break;
                }
                continue;
            }
            ReadOutcome::Closed => break,
            ReadOutcome::Failed(error) => {
                read_failed = true;
                let delay = cadence.take_wait().after(&error);
                host.record_transport_failure(&error, delay);
                host.report_error(format!("{error:#}"));
                if !end.wait_for_retry(host, shutdown, delay).await {
                    break;
                }
                continue;
            }
        };

        // What a cancelled read returns is taken in before the loop acts on the quiesce change or
        // the stop that cancelled it.
        if !messages.is_empty() {
            match handle_batch(connector, host, policy, cadence.wait(), messages).await {
                BatchDisposition::Accepted => cadence.reset(),
                BatchDisposition::PauseUntil(until) => {
                    cadence.reset();
                    if end.stops() || *shutdown.borrow_and_update() {
                        break;
                    }
                    if host.should_suspend_intake() {
                        continue;
                    }
                    let maintenance = connector.hold_maintenance();
                    match hold_for_allowance(host, shutdown, until, maintenance).await {
                        AllowanceHoldEnd::Returned | AllowanceHoldEnd::Restarting => continue,
                        AllowanceHoldEnd::Stopping => break,
                        AllowanceHoldEnd::Failed(error) => {
                            let delay = cadence.take_wait().after(&error);
                            host.record_transport_failure(&error, delay);
                            host.report_error(format!("{error:#}"));
                            if !nervix_primitives::declare_timer!(
                                retry,
                                "Spaces retries after the held broker transport fails",
                                setting = "RETRY POLICY BACKOFF, MAX or connector-reconnect-initial-delay, connector-reconnect-max-delay" => wait_for_retry(host, shutdown, delay)
                            )
                            .await
                            {
                                break;
                            }
                            continue;
                        }
                    }
                }
                BatchDisposition::Retry(retry) => {
                    let needs_suspend =
                        retry.pending_rejection.is_some() || retry.pending_return.is_some();
                    if let Some(positions) = retry.pending_rejection {
                        pending_rejection = Some(positions);
                    }
                    if let Some(positions) = retry.pending_return {
                        pending_return = Some(positions);
                    }
                    if needs_suspend {
                        host.record_suspend(IngestorSuspendCause::Rejection);
                        if let Err(error) = connector.suspend().await {
                            host.report_error(format!("{error:#}"));
                        }
                        ready = false;
                        host.mark_unready();
                    }
                    let wait = cadence.take_wait();
                    let delay = match retry.failure {
                        Some(error) => {
                            // Settling the rest of the batch took time of its own, and another of
                            // its positions may have cleared the failure. Publish the failure of
                            // the work the batch still needs to retry, with the wait that starts
                            // now.
                            let delay = wait.after(&error);
                            host.record_transport_failure(&error, delay);
                            delay
                        }
                        None => wait.after_failed_batch(),
                    };
                    if !end.wait_for_retry(host, shutdown, delay).await {
                        break;
                    }
                }
                BatchDisposition::Shutdown => break,
            }
        }
        if end.stops() {
            break;
        }
    }

    flush_for_lifecycle(host).await;
    ready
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

/// Hands the open group's rows on. A flush the stop ended is no failure to report.
async fn flush_for_lifecycle(host: &mut IngestorLoopHost) {
    if let Err(error) = host.flush().await
        && !error.current_context().stopped()
    {
        host.report_error(format!("{error:#}"));
    }
}

#[cfg_attr(
    nervix_lint,
    nervix::timer(
        caller,
        reason = "The ingestor caller supplies why it will resume or retry"
    )
)]
async fn wait_for_retry(
    host: &mut IngestorLoopHost,
    shutdown: &mut watch::Receiver<bool>,
    delay: Duration,
) -> bool {
    // The rows already taken in do not wait for the transport, and a drain waits for them.
    flush_for_lifecycle(host).await;
    nervix_primitives::select! {
        changed = shutdown.changed() => !(changed.is_err() || *shutdown.borrow()),
        _ = host.wait_for_quiesce_change() => true,
        _ = sleep(delay) => true,
    }
}

/// Waits until the announcement a waiting resume registered for arrives, a quiesce change or the
/// stop, and answers whether the ingestor keeps running. No timer ends it.
async fn wait_for_announcement(
    host: &mut IngestorLoopHost,
    shutdown: &mut watch::Receiver<bool>,
    until: HostAnnouncement,
) -> bool {
    nervix_primitives::select! {
        changed = shutdown.changed() => !(changed.is_err() || *shutdown.borrow()),
        _ = host.wait_for_quiesce_change() => true,
        () = until.arrived() => true,
    }
}

#[cfg(test)]
#[path = "connector_tests.rs"]
mod tests;

#[cfg(all(test, feature = "shuttle"))]
#[path = "connector_shuttle_tests.rs"]
mod shuttle_tests;

#[cfg(test)]
#[path = "connector_data_path_tests.rs"]
mod data_path_tests;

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

#[cfg(test)]
#[path = "connector_retained_tests.rs"]
mod retained_tests;

#[cfg(test)]
#[path = "connector_cadence_tests.rs"]
mod cadence_tests;

#[cfg(test)]
#[path = "connector_stop_tests.rs"]
mod stop_tests;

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
